/**
 * WhatsApp connection via Baileys.
 *
 * SAFETY INVARIANT: application code never sends messages or mutates message
 * content. It calls `makeWASocket`, subscribes to events, reads `sock.user`,
 * fetches the latest WA Web version, requests app-state resyncs
 * (`resyncAppState`), writes chat Lists / labels through the app-state patch
 * API (`appPatch`, `addChatLabel`, `removeChatLabel`), and saves contact names
 * through the contact app-state action (`addOrEditContact`). List membership
 * and contact-name writes are categorisation/address-book metadata only; no
 * code path sends, edits, deletes, reacts to, or marks messages read. Do not
 * add `sock.sendMessage`, read receipts (`sock.readMessages`), reactions,
 * message edits/deletes, or any other outbound message API here or anywhere
 * else in this codebase.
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
  proto,
  type WASocket,
  type WAMessage,
  type Chat,
  type Contact,
  type GroupMetadata,
  type WAPatchCreate,
} from "baileys";
import { Boom } from "@hapi/boom";
import QRCode from "qrcode";
import pino from "pino";
import { AUTH_DIR, DATA_DIR } from "../common/paths.js";
import {
  applyContact,
  applyGroupMetadata,
  applyLabelAssociation,
  applyLabelEdit,
  chatExists,
  contactStats,
  getGroup as getStoredGroup,
  getLidAlias,
  getListById,
  getPhoneAlias,
  insertMessage,
  isChatInList,
  listContactNames,
  listGroups as listStoredGroups,
  listStats,
  nextListId,
  nextListOrderIndex,
  resolveListChatId,
  upsertChat,
} from "./db.js";
import {
  LIST_TYPE_CUSTOM,
  type ChatListSummary,
  type GroupParticipantSummary,
  type GroupSummary,
  type LinkStatus,
  type SavedContact,
} from "../common/ipcProtocol.js";
import { parseMessage } from "./messageParser.js";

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
  private refreshTimer: NodeJS.Timeout | null = null;
  private firstRefreshTimer: NodeJS.Timeout | null = null;
  private refreshInFlight: Promise<void> | null = null;
  private groupSyncInFlight: Promise<void> | null = null;
  private groupRefreshTimers = new Map<string, NodeJS.Timeout>();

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

  private clearRefreshTimers(): void {
    if (this.firstRefreshTimer) {
      clearTimeout(this.firstRefreshTimer);
      this.firstRefreshTimer = null;
    }
    if (this.refreshTimer) {
      clearInterval(this.refreshTimer);
      this.refreshTimer = null;
    }
  }

  private clearGroupRefreshTimers(): void {
    for (const timer of this.groupRefreshTimers.values()) clearTimeout(timer);
    this.groupRefreshTimers.clear();
  }

  private startRefreshLoop(sock: WASocket): void {
    this.clearRefreshTimers();
    // Let Baileys finish its own initial history/offline sync first, then do
    // a full pull of contacts + Lists app-state.
    this.firstRefreshTimer = setTimeout(() => {
      this.firstRefreshTimer = null;
      void this.refreshAppState(sock, ["critical_unblock_low", "regular"], true, "connect").then(
        () => this.syncAllGroups(sock)
      );
    }, 2000);
    this.firstRefreshTimer.unref?.();

    // Live `server_sync` notifications are handled by Baileys itself, but a
    // periodic resync catches missed notifications (e.g. while offline) and
    // newly added phone contacts without requiring a daemon restart.
    this.refreshTimer = setInterval(() => {
      void this.refreshAppState(sock, ["critical_unblock_low", "regular"], false, "periodic");
    }, refreshIntervalMs());
    this.refreshTimer.unref?.();
  }

  private async refreshAppState(
    sock: WASocket,
    collections: Array<"critical_unblock_low" | "regular">,
    isInitialSync: boolean,
    reason: "connect" | "periodic"
  ): Promise<void> {
    if (this.refreshInFlight) return this.refreshInFlight;
    const run = (async () => {
      try {
        for (const collection of collections) {
          await sock.resyncAppState([collection], isInitialSync);
        }
      } catch (err) {
        logger.warn({ err }, "App-state refresh failed");
      } finally {
        // resyncAppState is a createBufferedFunction wrapper: contacts.upsert/
        // update events emitted during the pull stay buffered until flushed.
        // (labels.edit / labels.association are not bufferable and emit eagerly.)
        try {
          (sock.ev as unknown as { flush?: () => boolean }).flush?.();
        } catch (err) {
          logger.debug({ err }, "Event buffer flush after app-state refresh failed");
        }
      }
      if (reason === "connect") {
        logger.info(
          { ...contactStats(), ...listStats() },
          "Refreshed contacts and lists app-state"
        );
      } else {
        logger.debug({ ...contactStats(), ...listStats() }, "Periodic app-state refresh complete");
      }
    })();
    this.refreshInFlight = run;
    try {
      await run;
    } finally {
      if (this.refreshInFlight === run) this.refreshInFlight = null;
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
        // unnamed; Lists (labels) are not pulled by init queries at all.
        // Pull both explicitly, then keep them refreshed periodically.
        this.startRefreshLoop(sock);
      } else if (connection === "close") {
        this.clearRefreshTimers();
        this.clearGroupRefreshTimers();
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

    // WhatsApp Lists are label app-state records: `label_edit` (list
    // metadata) and `label_jid` (chat membership). Mirror both locally so MCP
    // reads never need a live round-trip. Message labels (`label_message`)
    // are not part of chat Lists and are ignored.
    sock.ev.on("labels.edit", (label) => {
      const l = label as unknown as {
        id?: string;
        name?: string;
        color?: number;
        deleted?: boolean;
        predefinedId?: string;
        type?: number;
        orderIndex?: number;
        isActive?: boolean;
        isImmutable?: boolean;
      };
      if (!l?.id) return;
      applyLabelEdit({
        id: l.id,
        name: l.name ?? null,
        color: typeof l.color === "number" ? l.color : null,
        type: typeof l.type === "number" ? l.type : null,
        orderIndex: typeof l.orderIndex === "number" ? l.orderIndex : null,
        isActive: typeof l.isActive === "boolean" ? l.isActive : null,
        isImmutable: typeof l.isImmutable === "boolean" ? l.isImmutable : null,
        predefinedId: l.predefinedId ?? null,
        deleted: !!l.deleted,
      });
    });

    sock.ev.on("labels.association", ({ type, association }) => {
      if (!association || String(association.type) !== "label_jid") return;
      if (type === "add" || type === "remove") {
        applyLabelAssociation(type, association.labelId, association.chatId);
      }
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

    // Group metadata mirror (read-only): Baileys group events + on-demand /
    // connect-time groupMetadata pulls. No group mutations are performed.
    sock.ev.on("groups.upsert", (groups) => {
      for (const g of groups) this.storeGroupMetadata(g);
    });

    sock.ev.on("groups.update", (updates) => {
      for (const update of updates) {
        if (!update?.id) continue;
        const existing = getStoredGroup(update.id);
        if (Array.isArray(update.participants) || existing) {
          this.storeGroupMetadata(update);
        } else {
          this.scheduleGroupRefresh(update.id);
        }
      }
    });

    sock.ev.on("group-participants.update", (event) => {
      if (event?.id) this.scheduleGroupRefresh(event.id);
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
    // Parsed locally from the already-decrypted message object: plain text
    // becomes the preview; non-text / non-derivable content keeps a
    // structured fallback. Non-user protocol plumbing is skipped.
    const parsed = parseMessage(m);
    if (!parsed) {
      logger.debug({ keys: Object.keys(m.message ?? {}), stub: m.messageStubType }, "skipping non-content message");
      return;
    }
    const chatId = m.key.remoteJid;
    // pushName is the sender's own display name; the only name source for
    // many @lid contacts. Skip our own pushName for fromMe messages.
    if (m.pushName && !m.key.fromMe) {
      this.setName(m.key.participant ?? m.participant ?? chatId, m.pushName);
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
      text: parsed.preview,
      kind: parsed.kind,
      content: parsed.content,
    });
  }

  // --- Group metadata (read-only mirror) --------------------------------

  private mapGroupMetadata(
    meta: Partial<GroupMetadata>,
    existing: GroupSummary | null
  ): GroupSummary {
    const id =
      typeof meta.id === "string" && meta.id ? meta.id : existing?.id ?? "";
    if (!id) throw new Error("group metadata is missing id");

    let participants: GroupParticipantSummary[];
    if (Array.isArray(meta.participants)) {
      participants = meta.participants
        .map((p): GroupParticipantSummary | null => {
          const raw = p as unknown as {
            id?: string | null;
            jid?: string | null;
            lid?: string | null;
            admin?: string | null;
            isAdmin?: boolean | null;
            isSuperAdmin?: boolean | null;
          };
          const rawId = typeof raw.id === "string" && raw.id ? raw.id : null;
          const jid =
            (typeof raw.jid === "string" && raw.jid ? raw.jid : null) ??
            (rawId?.endsWith("@s.whatsapp.net") ? rawId : null);
          const lid =
            (typeof raw.lid === "string" && raw.lid ? raw.lid : null) ??
            (rawId?.endsWith("@lid") ? rawId : null);
          const participantId = rawId ?? jid ?? lid;
          if (!participantId) return null;
          const admin =
            raw.admin === "admin" || raw.admin === "superadmin" ? raw.admin : null;
          return {
            id: participantId,
            jid,
            lid,
            admin,
            isAdmin: !!raw.isAdmin || admin !== null,
            isSuperAdmin: !!raw.isSuperAdmin || admin === "superadmin",
          };
        })
        .filter((p): p is GroupParticipantSummary => p !== null);
    } else {
      participants = existing?.participants ?? [];
    }

    const str = (value: unknown, fallback: string | null): string | null =>
      typeof value === "string" ? value : fallback;
    const nullableNum = (value: unknown, fallback: number | null): number | null =>
      typeof value === "number" && Number.isFinite(value) ? value : fallback;
    const nullableBool = (value: unknown, fallback: boolean | null): boolean | null =>
      typeof value === "boolean" ? value : fallback;
    const m = meta as Record<string, unknown>;

    return {
      id,
      subject: str(m.subject, existing?.subject ?? null),
      participants,
      desc: str(m.desc, existing?.desc ?? null),
      owner: str(m.owner, existing?.owner ?? null),
      ownerJid: str(m.ownerJid, existing?.ownerJid ?? null),
      creation: nullableNum(m.creation, existing?.creation ?? null),
      subjectTime: nullableNum(m.subjectTime, existing?.subjectTime ?? null),
      restrict: nullableBool(m.restrict, existing?.restrict ?? null),
      announce: nullableBool(m.announce, existing?.announce ?? null),
      linkedParent: str(m.linkedParent, existing?.linkedParent ?? null),
      isCommunity: typeof m.isCommunity === "boolean" ? m.isCommunity : !!existing?.isCommunity,
      isCommunityAnnounce:
        typeof m.isCommunityAnnounce === "boolean"
          ? m.isCommunityAnnounce
          : !!existing?.isCommunityAnnounce,
      size:
        typeof m.size === "number" && Number.isFinite(m.size)
          ? m.size
          : existing?.size ?? participants.length,
      addressingMode: str(m.addressingMode, existing?.addressingMode ?? null),
      updatedAt: Date.now(),
    };
  }

  private storeGroupMetadata(meta: Partial<GroupMetadata>): void {
    try {
      if (!meta?.id) return;
      const existing = getStoredGroup(meta.id);
      applyGroupMetadata(this.mapGroupMetadata(meta, existing));
    } catch (err) {
      logger.debug({ err: err instanceof Error ? err.message : "invalid group metadata" }, "Ignoring group metadata update");
    }
  }

  private scheduleGroupRefresh(groupId: string): void {
    if (!groupId || this.groupRefreshTimers.has(groupId)) return;
    const timer = setTimeout(() => {
      this.groupRefreshTimers.delete(groupId);
      const sock = this.sock;
      if (!sock || this.state !== "open") return;
      void sock
        .groupMetadata(groupId)
        .then((meta) => this.storeGroupMetadata(meta))
        .catch(() => logger.debug("Group metadata refresh failed"));
    }, 150);
    timer.unref?.();
    this.groupRefreshTimers.set(groupId, timer);
  }

  private async syncAllGroups(sock: WASocket): Promise<void> {
    if (this.groupSyncInFlight) return this.groupSyncInFlight;
    this.groupSyncInFlight = this.fetchAllGroupMetadata(sock).finally(() => {
      this.groupSyncInFlight = null;
    });
    return this.groupSyncInFlight;
  }

  private async fetchAllGroupMetadata(sock: WASocket): Promise<void> {
    try {
      if (this.sock !== sock || this.state !== "open") return;
      const all = await sock.groupFetchAllParticipating();
      for (const meta of Object.values(all)) this.storeGroupMetadata(meta);
      logger.info({ groupsKnown: listStoredGroups().length }, "Synced group metadata");
    } catch {
      logger.warn("Group metadata sync failed");
    }
  }

  /** Cached group metadata; fetches once (read-only) if unknown and connected. */
  async getGroup(groupId: string): Promise<GroupSummary | null> {
    if (!groupId) return null;
    const existing = getStoredGroup(groupId);
    if (existing) return existing;
    const sock = this.sock;
    if (!sock || this.state !== "open") return null;
    try {
      const meta = await sock.groupMetadata(groupId);
      this.storeGroupMetadata(meta);
    } catch {
      logger.debug("Group metadata fetch failed");
    }
    return getStoredGroup(groupId);
  }

  /** Return the locally mirrored group metadata (no network round-trip). */
  listGroups(): GroupSummary[] {
    return listStoredGroups();
  }

  private requireOpenSocket(): WASocket {
    if (!this.sock || this.state !== "open") {
      throw new Error("WhatsApp is not connected; changes require a live connection");
    }
    return this.sock;
  }

  private requireEditableList(listId: unknown): ChatListSummary {
    if (typeof listId !== "string" || !listId) throw new Error("listId (string) is required");
    const existing = getListById(listId);
    if (!existing) throw new Error(`Unknown listId: ${listId}`);
    if (existing.isImmutable) {
      throw new Error(`List ${listId} is immutable and cannot be changed`);
    }
    return existing;
  }

  async createList(input: {
    name: string;
    color?: number;
    chatIds?: string[];
  }): Promise<ChatListSummary> {
    const name = normalizeListName(input.name);
    const color = normalizeListColor(input.color ?? 0);
    const rawChatIds = Array.isArray(input.chatIds) ? input.chatIds : [];
    const resolvedChatIds = [
      ...new Set(
        rawChatIds.map((chatId) => resolveListChatId(requireListMemberId(chatId, "chatIds")))
      ),
    ];
    const sock = this.requireOpenSocket();
    const id = nextListId();
    const orderIndex = nextListOrderIndex();
    const edit = {
      id,
      name,
      color,
      type: LIST_TYPE_CUSTOM,
      orderIndex,
      isActive: true,
      isImmutable: false,
    };
    await sock.appPatch(buildLabelEditPatch(edit));
    // Idempotent cache write; normally already applied via labels.edit.
    applyLabelEdit(edit);
    for (const chatId of resolvedChatIds) {
      await sock.addChatLabel(chatId, id);
      applyLabelAssociation("add", id, chatId);
    }
    return getListById(id)!;
  }

  async updateList(
    listId: string,
    input: { name?: string; color?: number; orderIndex?: number }
  ): Promise<ChatListSummary> {
    const existing = this.requireEditableList(listId);
    const hasName = input.name !== undefined;
    const hasColor = input.color !== undefined;
    const hasOrderIndex = input.orderIndex !== undefined;
    if (!hasName && !hasColor && !hasOrderIndex) {
      throw new Error("Provide at least one of name, color, or orderIndex");
    }
    const name = hasName ? normalizeListName(input.name) : existing.name;
    const color = hasColor ? normalizeListColor(input.color) : existing.color ?? 0;
    const orderIndex = hasOrderIndex
      ? normalizeListOrderIndex(input.orderIndex)
      : existing.orderIndex;
    const sock = this.requireOpenSocket();
    const edit = {
      id: existing.id,
      name,
      color,
      predefinedId: existing.predefinedId,
      type: existing.type ?? LIST_TYPE_CUSTOM,
      orderIndex,
      isActive: existing.isActive,
      isImmutable: existing.isImmutable,
    };
    await sock.appPatch(buildLabelEditPatch(edit));
    applyLabelEdit(edit);
    return getListById(existing.id)!;
  }

  async deleteList(listId: string): Promise<{ id: string; deleted: true }> {
    const existing = this.requireEditableList(listId);
    if (!isUserLabelType(existing.type)) {
      throw new Error(`Built-in list ${listId} cannot be deleted`);
    }
    const sock = this.requireOpenSocket();
    await sock.appPatch(
      buildLabelEditPatch({
        id: existing.id,
        name: existing.name,
        color: existing.color ?? 0,
        deleted: true,
      })
    );
    applyLabelEdit({ id: existing.id, deleted: true });
    return { id: existing.id, deleted: true };
  }

  async addChatToList(listId: string, chatId: string): Promise<ChatListSummary> {
    const existing = this.requireEditableList(listId);
    if (!isUserLabelType(existing.type)) {
      throw new Error(`Chats cannot be added to built-in list ${listId}`);
    }
    const resolved = resolveListChatId(requireListMemberId(chatId, "chatId"));
    if (isChatInList(existing.id, resolved)) return existing;
    const sock = this.requireOpenSocket();
    await sock.addChatLabel(resolved, existing.id);
    applyLabelAssociation("add", existing.id, resolved);
    return getListById(existing.id)!;
  }

  async removeChatFromList(listId: string, chatId: string): Promise<ChatListSummary> {
    const existing = this.requireEditableList(listId);
    if (!isUserLabelType(existing.type)) {
      throw new Error(`Chats cannot be removed from built-in list ${listId}`);
    }
    if (typeof chatId !== "string" || !chatId) throw new Error("chatId (string) is required");
    const resolved = resolveListChatId(chatId);
    if (!isChatInList(existing.id, resolved)) return existing;
    const sock = this.requireOpenSocket();
    await sock.removeChatLabel(resolved, existing.id);
    applyLabelAssociation("remove", existing.id, resolved);
    return getListById(existing.id)!;
  }

  async saveContact(input: {
    chatId: string;
    name: string;
    phoneJid?: string;
  }): Promise<SavedContact> {
    const chatId = normalizeContactJid(input.chatId, "chatId");
    const name = normalizeContactName(input.name);
    const suppliedPhone = input.phoneJid
      ? normalizeContactJid(input.phoneJid, "phoneJid")
      : null;
    if (suppliedPhone && !suppliedPhone.endsWith("@s.whatsapp.net")) {
      throw new Error("phoneJid must be a phone-number JID (...@s.whatsapp.net)");
    }

    let phoneJid: string | null;
    let lidJid: string | null;
    if (chatId.endsWith("@s.whatsapp.net")) {
      phoneJid = chatId;
      lidJid = getLidAlias(chatId);
    } else {
      lidJid = chatId;
      phoneJid = suppliedPhone ?? getPhoneAlias(chatId);
    }
    if (suppliedPhone && phoneJid !== suppliedPhone) {
      phoneJid = suppliedPhone;
    }
    if (!phoneJid) {
      throw new Error(
        "A phone-number JID is required to save a contact reliably (raw LID writes do not take effect); pass phoneJid or sync the contact's LID/phone alias first"
      );
    }

    const sock = this.requireOpenSocket();
    // WhatsApp's contact app-state must be addressed by the phone-number JID;
    // raw @lid keys are known not to take effect. lidJid links the address-book
    // entry back to the LID chat, and saveOnPrimaryAddressbook asks WhatsApp
    // to persist the same name in the primary phone's address book.
    await sock.addOrEditContact(phoneJid, {
      fullName: name,
      firstName: name,
      lidJid: lidJid ?? undefined,
      saveOnPrimaryAddressbook: true,
    });

    const applied = applyContact(
      [lidJid, phoneJid].filter((jid): jid is string => !!jid),
      name
    );
    for (const jid of applied.jids) this.contactNames.set(jid, name);
    logger.info(contactStats(), "Saved contact name");

    return {
      saved: true,
      chatId,
      name,
      phoneJid,
      lidJid,
      saveOnPrimaryAddressbook: true,
    };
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

function normalizeContactJid(raw: unknown, field: string): string {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new Error(`${field} (non-empty string) is required`);
  }
  const jid = raw.trim();
  if (!/^\d+@(?:lid|s\.whatsapp\.net)$/.test(jid)) {
    throw new Error(`${field} must be a 1:1 user JID (...@lid or ...@s.whatsapp.net)`);
  }
  return jid;
}

function normalizeContactName(raw: unknown): string {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new Error("name (non-empty string) is required");
  }
  const name = raw.trim();
  if (name.length > 256) throw new Error("name must be at most 256 characters");
  return name;
}

/**
 * A List can contain chats that were never messaged and therefore have no row
 * in the local `chats` table (e.g. group classmates added from live group
 * metadata). Accept any JID already in `chats`, or a well-formed WhatsApp user
 * / group JID such as `123@lid`, `919...@s.whatsapp.net`, `...@g.us`.
 */
function requireListMemberId(raw: unknown, field: string): string {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new Error(`${field} must contain non-empty chat id strings`);
  }
  const chatId = raw.trim();
  if (chatExists(chatId)) return chatId;
  if (/^\d+@(?:lid|s\.whatsapp\.net|newsletter)$/.test(chatId)) return chatId;
  if (/^\d+(?:-\d+)?@g\.us$/.test(chatId)) return chatId;
  throw new Error(`Invalid chatId: ${chatId}`);
}

function normalizeListName(raw: unknown): string {
  if (typeof raw !== "string" || !raw.trim()) {
    throw new Error("List name must be a non-empty string");
  }
  return raw.trim();
}

const MAX_LIST_COLOR = 19;

function normalizeListColor(raw: unknown): number {
  if (typeof raw !== "number" || !Number.isInteger(raw) || raw < 0 || raw > MAX_LIST_COLOR) {
    throw new Error(`List color must be an integer between 0 and ${MAX_LIST_COLOR}`);
  }
  return raw;
}

const MAX_LIST_ORDER_INDEX = 100000;

function normalizeListOrderIndex(raw: unknown): number {
  if (
    typeof raw !== "number" ||
    !Number.isInteger(raw) ||
    raw < 0 ||
    raw > MAX_LIST_ORDER_INDEX
  ) {
    throw new Error(`List orderIndex must be an integer between 0 and ${MAX_LIST_ORDER_INDEX}`);
  }
  return raw;
}

/**
 * LabelEditAction.ListType values that represent user labels/lists: legacy
 * labels (0/null), Business templates (4), custom lists (5) and newer
 * lead lists (16). Built-in chips (Unread/Groups/Favorites/etc.) are not
 * user-editable memberships.
 */
function isUserLabelType(type: number | null): boolean {
  return type == null || type === 0 || type === 4 || type === 5 || type === 16;
}

function refreshIntervalMs(): number {
  const raw = Number(process.env.WHATSAPP_MCP_REFRESH_MS ?? 300_000);
  const ms = Number.isFinite(raw) ? Math.floor(raw) : 300_000;
  return Math.max(15_000, ms);
}

/**
 * Build a `label_edit` app-state patch. New lists default to ListType.CUSTOM
 * with isActive=true, matching what WhatsApp Web's list editor writes. On
 * delete we mirror WhatsApp's tombstone shape (deleted=true, no type/isActive).
 */
function buildLabelEditPatch(input: {
  id: string;
  name?: string;
  color?: number;
  deleted?: boolean;
  predefinedId?: string | null;
  type?: number | null;
  orderIndex?: number | null;
  isActive?: boolean | null;
  isImmutable?: boolean | null;
}): WAPatchCreate {
  const action: Record<string, unknown> = {
    name: input.name ?? "",
    color: input.color ?? 0,
    deleted: !!input.deleted,
  };
  if (!input.deleted) {
    action.type = input.type ?? LIST_TYPE_CUSTOM;
    action.isActive = input.isActive ?? true;
    action.isImmutable = input.isImmutable ?? false;
    if (input.orderIndex != null) action.orderIndex = input.orderIndex;
  }
  if (input.predefinedId != null && input.predefinedId !== "") {
    const predefined = Number(input.predefinedId);
    if (Number.isFinite(predefined)) action.predefinedId = predefined;
  }
  return {
    syncAction: {
      timestamp: Date.now(),
      labelEditAction: action,
    },
    index: ["label_edit", input.id],
    type: "regular",
    apiVersion: 3,
    operation: proto.SyncdMutation.SyncdOperation.SET,
  } as unknown as WAPatchCreate;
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
