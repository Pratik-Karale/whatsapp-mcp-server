/**
 * WhatsApp connection via Baileys.
 *
 * SAFETY INVARIANT: application code never sends messages or mutates message
 * content. It only calls `makeWASocket`, subscribes to events, reads
 * `sock.user`, fetches the latest WA Web version, and requests an app-state
 * resync (`resyncAppState`). Do not add `sock.sendMessage`, read receipts
 * (`sock.readMessages`), reactions, edits, deletes, or any other outbound
 * message API here or anywhere else in this codebase.
 *
 * Baileys itself still sends protocol-level acks/delivery receipts for
 * incoming messages and a presence update on connect. Those are not message
 * sends or read receipts. See README.md "No-send guarantee".
 */
import fs from "node:fs";
import path from "node:path";
import {
  makeWASocket,
  useMultiFileAuthState,
  fetchLatestBaileysVersion,
  DisconnectReason,
  type WASocket,
  type WAMessage,
  type Chat,
  type Contact,
  normalizeMessageContent,
} from "baileys";
import { Boom } from "@hapi/boom";
import QRCode from "qrcode";
import pino from "pino";
import { AUTH_DIR, DATA_DIR } from "../common/paths.js";
import {
  applyContact,
  contactStats,
  insertMessage,
  listContactNames,
  upsertChat,
} from "./db.js";
import type { LinkStatus } from "../common/ipcProtocol.js";

// Baileys' history-sync Conversation carries newer display-name and
// LID/phone-number alias fields that its 6.7.x Contact mapping drops from
// the `contacts` array, but keeps on `chats`. Read them directly.
type HistoryChat = Partial<Chat> & {
  displayName?: string | null;
  pnJid?: string | null;
  lidJid?: string | null;
};
type ContactWithAliases = Partial<Contact> & { phoneNumber?: string | null };

const logger = pino({ level: process.env.LOG_LEVEL ?? "info" });
// Baileys logs at info/debug with full protocol nodes (registration keys,
// QR codes, JIDs, message keys, retry/error payloads). Keep that out of the
// persistent journal; the QR is only written to the owner-only PNG file.
const baileysLogger = pino({ level: "silent" });

export class WhatsAppClient {
  private sock: WASocket | null = null;
  private state: LinkStatus["state"] = "unknown";
  private qrPending = false;
  private lastConnectedAt: number | null = null;
  private selfJid: string | null = null;
  private contactNames = new Map<string, string>();
  private starting = false;

  async start(): Promise<void> {
    if (this.starting) return;
    this.starting = true;
    this.loadKnownContacts();
    fs.mkdirSync(AUTH_DIR, { recursive: true });
    await this.connect();
  }

  private loadKnownContacts(): void {
    for (const { jid, name } of listContactNames()) {
      this.contactNames.set(jid, name);
    }
  }

  private async connect(): Promise<void> {
    const { state, saveCreds } = await useMultiFileAuthState(AUTH_DIR);
    // The library's baked-in default WA Web version goes stale as WhatsApp
    // rolls out server-side changes, and pairing against a stale version is
    // a common cause of "Couldn't link device, try again later" even when
    // the QR scan itself succeeds. This performs the only non-WhatsApp
    // request: an unauthenticated GET of the Baileys version JSON from
    // raw.githubusercontent.com (falls back to the bundled default on error).
    const { version, isLatest } = await fetchLatestBaileysVersion();
    logger.info({ version, isLatest }, "Using WA Web version");

    const sock = makeWASocket({
      auth: state,
      version,
      logger: baileysLogger,
      // Don't advertise as online while the reader is connected. Baileys
      // still sends an "unavailable" presence update and automatic delivery/
      // history-sync receipts at the protocol level; app code never marks
      // chats/messages as read (no readMessages calls anywhere).
      markOnlineOnConnect: false,
      syncFullHistory: false,
      // Baileys defaults this to `() => !!syncFullHistory`, which with the
      // line above skips *every* history-sync notification (logged as
      // `process:false`), so the store only ever saw live messages. Accept
      // the recent/bootstrap batches the phone pushes after pairing.
      shouldSyncHistoryMessage: () => true,
    });
    this.sock = sock;
    this.state = "connecting";

    sock.ev.on("creds.update", saveCreds);

    sock.ev.on("connection.update", (update) => {
      const { connection, lastDisconnect, qr } = update;

      if (qr) {
        this.qrPending = true;
        const qrPngPath = path.join(DATA_DIR, "latest-qr.png");
        QRCode.toFile(qrPngPath, qr, { width: 512 }).catch((err) => {
          logger.warn({ err }, "Failed to write QR PNG");
        });
      }

      if (connection === "open") {
        this.state = "open";
        this.qrPending = false;
        this.lastConnectedAt = Date.now();
        this.selfJid = sock.user?.id ?? null;
        logger.info("WhatsApp connection open");
        // The address-book collection is normally pulled by Baileys' init
        // queries, but those time out on this account, leaving @lid DMs
        // unnamed. Ask for it explicitly; it only reads app state.
        sock
          .resyncAppState(["critical_unblock_low"], true)
          .then(() => logger.info(contactStats(), "Resynced contacts app-state"))
          .catch((err) => logger.warn({ err }, "Contacts app-state resync failed"));
      } else if (connection === "close") {
        this.state = "close";
        const statusCode = (lastDisconnect?.error as Boom | undefined)?.output?.statusCode;
        const loggedOut = statusCode === DisconnectReason.loggedOut;
        if (loggedOut) {
          this.state = "logged_out";
          logger.warn("Logged out. Delete data/auth and re-run to pair again.");
        } else {
          logger.warn({ statusCode }, "Connection closed, reconnecting...");
          this.starting = false;
          setTimeout(() => {
            this.start().catch((err) => logger.error({ err }, "Reconnect failed"));
          }, 2000);
        }
      }
    });

    sock.ev.on("messaging-history.set", ({ chats, contacts, messages, syncType, isLatest }) => {
      for (const c of contacts) this.rememberContact(c);
      for (const c of chats) this.storeChatMeta(c);
      for (const m of messages) this.storeMessage(m);
      logger.info(
        {
          syncType,
          isLatest: !!isLatest,
          chats: chats.length,
          contacts: contacts.length,
          messages: messages.length,
          ...contactStats(),
        },
        "Ingested history sync batch"
      );
    });

    sock.ev.on("chats.upsert", (chats) => {
      for (const c of chats) this.storeChatMeta(c);
    });

    sock.ev.on("chats.update", (updates) => {
      for (const u of updates) this.storeChatMeta(u as Chat);
    });

    sock.ev.on("contacts.upsert", (contacts) => {
      for (const c of contacts) this.rememberContact(c);
    });

    sock.ev.on("contacts.update", (contacts) => {
      for (const c of contacts) this.rememberContact(c as ContactWithAliases);
    });

    // WhatsApp reports the LID <-> phone-number pairing for a chat when it
    // learns/refreshes that mapping. Link both IDs and carry over whichever
    // side already has a name.
    sock.ev.on("chats.phoneNumberShare", ({ lid, jid }) => {
      const existing =
        this.contactNames.get(lid) ?? this.contactNames.get(jid) ?? null;
      this.applyContactIds([lid, jid], existing);
      logger.info(contactStats(), "Received phone-number/LID mapping");
    });

    sock.ev.on("messages.upsert", ({ messages }) => {
      for (const m of messages) this.storeMessage(m);
    });
  }

  private applyContactIds(ids: string[], preferredName: string | null): void {
    const cleanIds = ids.filter((jid) => typeof jid === "string" && jid.length > 0);
    if (!cleanIds.length) return;
    const applied = applyContact(cleanIds, preferredName);
    if (applied.name) {
      for (const jid of applied.jids) this.contactNames.set(jid, applied.name);
    }
  }

  private rememberContact(c: ContactWithAliases): void {
    // Baileys Contact has both `lid` and `jid` (phone-number JID). Accept
    // `phoneNumber` too for compatibility with older payload shapes.
    const ids = [c.id, c.lid, c.jid, c.phoneNumber].filter(
      (jid): jid is string => typeof jid === "string" && jid.length > 0
    );
    if (!ids.length) return;
    const name = firstNonEmpty(c.name, c.notify, c.verifiedName);
    this.applyContactIds(ids, name);
  }

  private setName(jid: string, name: string): void {
    if (!jid || !name) return;
    if (this.contactNames.get(jid) === name) return;
    this.applyContactIds([jid], name);
  }

  private storeChatMeta(c: Partial<Chat>): void {
    if (!c.id) return;
    const chat = c as HistoryChat;
    // History-sync conversations carry displayName for DMs (where `name` is
    // often empty) and pnJid/lidJid for identity linking. chats.upsert and
    // chats.update keep these fields, so capture them here.
    const aliasIds = [c.id, chat.lidJid, chat.pnJid].filter(
      (jid): jid is string => typeof jid === "string" && jid.length > 0
    );
    const name = firstNonEmpty(chat.name, chat.displayName);

    let resolvedName = name;
    if (name || aliasIds.length > 1) {
      const applied = applyContact(aliasIds.length ? aliasIds : [c.id], name);
      if (applied.name) {
        for (const jid of applied.jids) this.contactNames.set(jid, applied.name);
      }
      resolvedName = applied.name ?? name;
    }
    resolvedName = resolvedName ?? this.contactNames.get(c.id) ?? null;

    upsertChat({
      id: c.id,
      name: resolvedName,
      isGroup: c.id.endsWith("@g.us"),
      lastMessageTs: typeof c.conversationTimestamp === "number" ? c.conversationTimestamp : null,
    });
  }

  private storeMessage(m: WAMessage): void {
    if (!m.key?.remoteJid || !m.key?.id) return;
    // protocolMessage covers Baileys-internal signaling (history-sync
    // notifications, app-state key shares, etc.) addressed to our own JID.
    // It is never user-visible chat content, so storing it only pollutes
    // the message store with empty-text, fromMe entries at connect time.
    if (m.message?.protocolMessage) return;
    const chatId = m.key.remoteJid;
    // Reactions carry no readable content and would show up as blank rows.
    if (m.message?.reactionMessage) return;
    // pushName is the sender's own display name; the only name source for
    // many @lid contacts. Skip our own pushName for fromMe messages.
    if (m.pushName && !m.key.fromMe) {
      this.setName(m.key.participant ?? m.participant ?? chatId, m.pushName);
    }
    const text = extractText(m);
    // Group-system events and other contentless stubs would be blank rows.
    if (text === null) {
      logger.debug({ keys: Object.keys(m.message ?? {}), stub: m.messageStubType }, "skipping contentless message");
      return;
    }
    const timestamp = toUnixSeconds(m.messageTimestamp);
    const isGroup = chatId.endsWith("@g.us");
    // In groups the sender is the participant; if WhatsApp didn't give us
    // one, store null rather than the group id (which looks like a sender).
    const sender = m.key.fromMe
      ? this.selfJid
      : m.key.participant ?? m.participant ?? (isGroup ? null : chatId);
    if (isGroup && !m.key.fromMe && !sender) {
      logger.debug({ key: m.key, participant: m.participant }, "group message without participant");
    }
    const senderName = sender ? this.contactNames.get(sender) ?? null : null;

    // Ensure the chat row exists even if we haven't seen chat metadata yet.
    upsertChat({
      id: chatId,
      name: this.contactNames.get(chatId) ?? null,
      isGroup: chatId.endsWith("@g.us"),
      lastMessageTs: timestamp,
    });

    insertMessage({
      id: m.key.id,
      chatId,
      sender,
      senderName,
      fromMe: !!m.key.fromMe,
      timestamp,
      text,
    });
  }

  getLinkStatus(): LinkStatus {
    return {
      connected: this.state === "open",
      state: this.state,
      qrPending: this.qrPending,
      lastConnectedAt: this.lastConnectedAt,
      selfJid: this.selfJid,
    };
  }
}

function firstNonEmpty(...values: Array<string | null | undefined>): string | null {
  for (const value of values) {
    if (typeof value === "string" && value.trim()) return value.trim();
  }
  return null;
}

function toUnixSeconds(ts: unknown): number {
  if (typeof ts === "number") return ts;
  if (typeof ts === "string") return parseInt(ts, 10);
  if (ts && typeof ts === "object" && "toNumber" in (ts as any)) {
    return (ts as any).toNumber();
  }
  return Math.floor(Date.now() / 1000);
}

function extractText(m: WAMessage): string | null {
  // Unwraps ephemeral / view-once / edited / document-with-caption wrappers.
  const msg = normalizeMessageContent(m.message);
  if (!msg) return null;
  const text =
    msg.conversation ||
    msg.extendedTextMessage?.text ||
    msg.imageMessage?.caption ||
    msg.videoMessage?.caption ||
    msg.documentMessage?.caption ||
    msg.buttonsResponseMessage?.selectedDisplayText ||
    msg.listResponseMessage?.title ||
    msg.templateButtonReplyMessage?.selectedDisplayText ||
    null;
  if (text) return text;

  // No text: label the media so the row isn't an unexplained blank.
  const label =
    msg.imageMessage ? "image"
    : msg.videoMessage ? (msg.videoMessage.gifPlayback ? "gif" : "video")
    : msg.audioMessage ? (msg.audioMessage.ptt ? "voice message" : "audio")
    : msg.stickerMessage ? "sticker"
    : msg.documentMessage ? `document${msg.documentMessage.fileName ? ": " + msg.documentMessage.fileName : ""}`
    : msg.contactMessage || msg.contactsArrayMessage ? "contact"
    : msg.locationMessage || msg.liveLocationMessage ? "location"
    : msg.pollCreationMessage || msg.pollCreationMessageV2 || msg.pollCreationMessageV3 ? `poll: ${(msg.pollCreationMessage ?? msg.pollCreationMessageV2 ?? msg.pollCreationMessageV3)?.name ?? ""}`
    : null;
  return label ? `[${label}]` : null;
}
