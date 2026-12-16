/**
 * Read-only local message parser.
 *
 * Turns a Baileys `WAMessage` (already decrypted locally when received) into a
 * notification-style preview plus, for non-plain-text / non-derivable content,
 * a structured JSON fallback. This module only reads the in-memory message
 * object: it never downloads media, calls WhatsApp, sends receipts, or marks
 * anything read.
 */
import { normalizeMessageContent, proto, type WAMessage } from "baileys";

export interface ParsedMessage {
  /** text, image, video, document, audio, sticker, poll, location, contact, reaction, revoked, poll_update, unsupported */
  kind: string;
  /** Plain-text preview (or human-readable placeholder label for non-text). */
  preview: string;
  /** Structured fallback for non-plain-text content; null when preview is the full plain text. */
  content: Record<string, unknown> | null;
}

type AnyRecord = Record<string, any>;

function nonEmpty(value: unknown): string | null {
  return typeof value === "string" && value.trim() ? value : null;
}

function toNumber(value: unknown): number | null {
  if (typeof value === "number" && Number.isFinite(value)) return value;
  if (typeof value === "string" && value.trim() && Number.isFinite(Number(value))) return Number(value);
  if (value && typeof value === "object" && "toNumber" in (value as AnyRecord)) {
    try {
      const n = (value as AnyRecord).toNumber();
      if (typeof n === "number" && Number.isFinite(n)) return n;
    } catch {
      return null;
    }
  }
  return null;
}

function toPlain(value: unknown, depth = 0): unknown {
  if (value == null) return value;
  if (typeof value === "string" || typeof value === "boolean") return value;
  if (typeof value === "number") return Number.isFinite(value) ? value : null;
  if (value instanceof Uint8Array) return { bytes: value.byteLength };
  if (Array.isArray(value)) {
    if (depth >= 4) return `[array:${value.length}]`;
    return value.slice(0, 50).map((item) => toPlain(item, depth + 1));
  }
  if (typeof value === "object") {
    if (typeof (value as AnyRecord).toNumber === "function") {
      try {
        const n = (value as AnyRecord).toNumber();
        if (typeof n === "number" && Number.isFinite(n)) return n;
      } catch {
        /* fall through to plain object conversion */
      }
    }
    if (depth >= 4) return "[object]";
    const out: Record<string, unknown> = {};
    for (const [key, val] of Object.entries(value as AnyRecord)) {
      if (typeof val === "function") continue;
      if (val === undefined) continue;
      out[key] = toPlain(val, depth + 1);
    }
    return out;
  }
  return String(value);
}

const CONTEXT_KEYS = [
  "extendedTextMessage",
  "imageMessage",
  "videoMessage",
  "documentMessage",
  "audioMessage",
  "stickerMessage",
  "contactMessage",
  "contactsArrayMessage",
  "locationMessage",
  "liveLocationMessage",
  "pollCreationMessage",
  "pollCreationMessageV2",
  "pollCreationMessageV3",
  "buttonsResponseMessage",
  "listResponseMessage",
  "templateButtonReplyMessage",
  "interactiveResponseMessage",
];

function getContextInfo(msg: AnyRecord): AnyRecord | null {
  for (const key of CONTEXT_KEYS) {
    const ctx = msg[key]?.contextInfo;
    if (ctx && typeof ctx === "object") return ctx;
  }
  return null;
}

function previewOfContent(content: AnyRecord | undefined): string | null {
  if (!content) return null;
  const text =
    nonEmpty(content.conversation) ??
    nonEmpty(content.extendedTextMessage?.text) ??
    nonEmpty(content.imageMessage?.caption) ??
    nonEmpty(content.videoMessage?.caption) ??
    nonEmpty(content.documentMessage?.caption);
  if (text) return text;
  if (content.imageMessage) return "[image]";
  if (content.videoMessage) return content.videoMessage.gifPlayback ? "[gif]" : "[video]";
  if (content.audioMessage) return content.audioMessage.ptt ? "[voice message]" : "[audio]";
  if (content.stickerMessage) return "[sticker]";
  if (content.documentMessage) {
    const name = nonEmpty(content.documentMessage.fileName);
    return name ? `[document: ${name}]` : "[document]";
  }
  if (content.contactMessage || content.contactsArrayMessage) return "[contact]";
  if (content.locationMessage || content.liveLocationMessage) return "[location]";
  const poll =
    content.pollCreationMessageV3 ?? content.pollCreationMessageV2 ?? content.pollCreationMessage;
  if (poll) return `[poll${poll.name ? `: ${poll.name}` : ""}]`;
  if (content.reactionMessage) return "[reaction]";
  if (content.protocolMessage) return "[protocol message]";
  return null;
}

/** Context/reply metadata for the fallback content object. */
function contextSummary(msg: AnyRecord): Record<string, unknown> | null {
  const ctx = getContextInfo(msg);
  if (!ctx) return null;
  const summary: Record<string, unknown> = {};
  if (nonEmpty(ctx.stanzaId)) summary.quotedMessageId = ctx.stanzaId;
  if (nonEmpty(ctx.participant)) summary.quotedSender = ctx.participant;
  if (ctx.quotedMessage) {
    summary.quotedPreview = previewOfContent(normalizeMessageContent(ctx.quotedMessage) as AnyRecord);
  }
  if (Array.isArray(ctx.mentionedJid) && ctx.mentionedJid.length) {
    summary.mentionedJids = ctx.mentionedJid.slice(0, 100);
  }
  if (ctx.isForwarded) summary.forwarded = true;
  if (typeof ctx.expiration === "number") summary.expirationSeconds = ctx.expiration;
  return Object.keys(summary).length ? summary : null;
}

function withMeta(
  content: Record<string, unknown>,
  flags: { edited: boolean; viewOnce: boolean; ephemeral: boolean },
  msg: AnyRecord
): Record<string, unknown> {
  const out: Record<string, unknown> = { ...content };
  if (flags.edited) out.edited = true;
  if (flags.viewOnce) out.viewOnce = true;
  if (flags.ephemeral) out.ephemeral = true;
  const context = contextSummary(msg);
  if (context) out.context = context;
  return out;
}

function mediaContent(msg: AnyRecord, flags: { edited: boolean; viewOnce: boolean; ephemeral: boolean }): ParsedMessage | null {
  const image = msg.imageMessage;
  if (image) {
    const caption = nonEmpty(image.caption);
    return {
      kind: "image",
      preview: caption ?? "[image]",
      content: withMeta(
        {
          caption,
          mimetype: image.mimetype ?? null,
          fileLength: toNumber(image.fileLength),
          width: image.width ?? null,
          height: image.height ?? null,
          hasMedia: true,
        },
        flags,
        msg
      ),
    };
  }

  const video = msg.videoMessage;
  if (video) {
    const caption = nonEmpty(video.caption);
    const kind = video.gifPlayback ? "gif" : "video";
    return {
      kind,
      preview: caption ?? (kind === "gif" ? "[gif]" : "[video]"),
      content: withMeta(
        {
          caption,
          mimetype: video.mimetype ?? null,
          fileLength: toNumber(video.fileLength),
          width: video.width ?? null,
          height: video.height ?? null,
          seconds: video.seconds ?? null,
          gifPlayback: !!video.gifPlayback,
          hasMedia: true,
        },
        flags,
        msg
      ),
    };
  }

  const doc = msg.documentMessage;
  if (doc) {
    const caption = nonEmpty(doc.caption);
    const fileName = nonEmpty(doc.fileName);
    return {
      kind: "document",
      preview: caption ?? (fileName ? `[document: ${fileName}]` : "[document]"),
      content: withMeta(
        {
          caption,
          fileName,
          title: doc.title ?? null,
          mimetype: doc.mimetype ?? null,
          fileLength: toNumber(doc.fileLength),
          pageCount: doc.pageCount ?? null,
          hasMedia: true,
        },
        flags,
        msg
      ),
    };
  }

  const audio = msg.audioMessage;
  if (audio) {
    const voice = !!audio.ptt;
    return {
      kind: "audio",
      preview: voice ? "[voice message]" : "[audio]",
      content: withMeta(
        {
          mimetype: audio.mimetype ?? null,
          fileLength: toNumber(audio.fileLength),
          seconds: audio.seconds ?? null,
          ptt: voice,
          hasMedia: true,
        },
        flags,
        msg
      ),
    };
  }

  const sticker = msg.stickerMessage;
  if (sticker) {
    return {
      kind: "sticker",
      preview: "[sticker]",
      content: withMeta(
        {
          mimetype: sticker.mimetype ?? null,
          fileLength: toNumber(sticker.fileLength),
          width: sticker.width ?? null,
          height: sticker.height ?? null,
          isAnimated: !!sticker.isAnimated,
          hasMedia: true,
        },
        flags,
        msg
      ),
    };
  }

  return null;
}

function structuredContent(msg: AnyRecord, flags: { edited: boolean; viewOnce: boolean; ephemeral: boolean }): ParsedMessage | null {
  const contact = msg.contactMessage;
  if (contact) {
    const displayName = nonEmpty(contact.displayName);
    return {
      kind: "contact",
      preview: displayName ? `[contact: ${displayName}]` : "[contact]",
      content: withMeta(
        { displayName, vcard: contact.vcard ?? null, type: "contact" },
        flags,
        msg
      ),
    };
  }

  const contacts = msg.contactsArrayMessage;
  if (contacts) {
    const list = Array.isArray(contacts.contacts)
      ? contacts.contacts.map((c: AnyRecord) => ({
          displayName: c?.displayName ?? null,
          vcard: c?.vcard ?? null,
        }))
      : [];
    const displayName = nonEmpty(contacts.displayName);
    return {
      kind: "contact",
      preview: displayName
        ? `[contacts: ${displayName}${list.length ? ` (${list.length})` : ""}]`
        : "[contacts]",
      content: withMeta({ displayName, contacts: list, count: list.length }, flags, msg),
    };
  }

  const location = msg.locationMessage;
  if (location) {
    const name = nonEmpty(location.name);
    const address = nonEmpty(location.address);
    return {
      kind: "location",
      preview: `[location${name ? `: ${name}` : address ? `: ${address}` : ""}]`,
      content: withMeta(
        {
          latitude: location.degreesLatitude ?? null,
          longitude: location.degreesLongitude ?? null,
          name,
          address,
          url: location.url ?? null,
          isLive: !!location.isLive,
          accuracyInMeters: location.accuracyInMeters ?? null,
          speedInMps: location.speedInMps ?? null,
          comment: location.comment ?? null,
        },
        flags,
        msg
      ),
    };
  }

  const live = msg.liveLocationMessage;
  if (live) {
    const caption = nonEmpty(live.caption);
    return {
      kind: "location",
      preview: caption ? `[live location: ${caption}]` : "[live location]",
      content: withMeta(
        {
          latitude: live.degreesLatitude ?? null,
          longitude: live.degreesLongitude ?? null,
          accuracyInMeters: live.accuracyInMeters ?? null,
          speedInMps: live.speedInMps ?? null,
          caption,
          sequenceNumber: toNumber(live.sequenceNumber),
          timeOffset: live.timeOffset ?? null,
          isLive: true,
        },
        flags,
        msg
      ),
    };
  }

  const poll = msg.pollCreationMessageV3 ?? msg.pollCreationMessageV2 ?? msg.pollCreationMessage;
  if (poll) {
    const options = Array.isArray(poll.options)
      ? poll.options.map((o: AnyRecord) => o?.optionName ?? null).filter((x: unknown) => x != null)
      : [];
    return {
      kind: "poll",
      preview: `[poll${poll.name ? `: ${poll.name}` : ""}]`,
      content: withMeta(
        {
          name: poll.name ?? null,
          options,
          selectableOptionsCount: poll.selectableOptionsCount ?? null,
          pollType: poll.pollType ?? null,
          correctAnswer: poll.correctAnswer?.optionName ?? null,
        },
        flags,
        msg
      ),
    };
  }

  const pollUpdate = msg.pollUpdateMessage;
  if (pollUpdate) {
    return {
      kind: "poll_update",
      preview: "[poll vote]",
      content: withMeta(
        {
          pollMessageId: pollUpdate.pollCreationMessageKey?.id ?? null,
          pollChatId: pollUpdate.pollCreationMessageKey?.remoteJid ?? null,
          senderTimestampMs: toNumber(pollUpdate.senderTimestampMs),
        },
        flags,
        msg
      ),
    };
  }

  const reaction = msg.reactionMessage;
  if (reaction) {
    const emoji = nonEmpty(reaction.text);
    return {
      kind: "reaction",
      preview: emoji ? `[reaction: ${emoji}]` : "[reaction removed]",
      content: withMeta(
        {
          emoji,
          removed: !emoji,
          targetMessageId: reaction.key?.id ?? null,
          targetChatId: reaction.key?.remoteJid ?? null,
          senderTimestampMs: toNumber(reaction.senderTimestampMs),
        },
        flags,
        msg
      ),
    };
  }

  // Encrypted reactions cannot be decoded without the message secret, but the
  // event itself is still part of the read-only feed.
  if (msg.encReactionMessage) {
    return {
      kind: "reaction",
      preview: "[reaction]",
      content: withMeta({ encrypted: true }, flags, msg),
    };
  }

  return null;
}

function richTextPreview(msg: AnyRecord): string | null {
  const b = msg.buttonsResponseMessage;
  if (b) return nonEmpty(b.selectedDisplayText) ?? nonEmpty(b.selectedButtonId);
  const l = msg.listResponseMessage;
  if (l) return nonEmpty(l.title) ?? nonEmpty(l.description);
  const t = msg.templateButtonReplyMessage;
  if (t) return nonEmpty(t.selectedDisplayText) ?? nonEmpty(t.selectedId);
  const ir = msg.interactiveResponseMessage;
  if (ir) return nonEmpty(ir.body?.text) ?? nonEmpty(ir.nativeFlowResponseMessage?.paramsJson);
  const btn = msg.buttonsMessage;
  if (btn) return nonEmpty(btn.contentText) ?? nonEmpty(btn.text) ?? nonEmpty(btn.footerText);
  const list = msg.listMessage;
  if (list) return nonEmpty(list.title) ?? nonEmpty(list.description);
  const interactive = msg.interactiveMessage;
  if (interactive) return nonEmpty(interactive.body?.text) ?? nonEmpty(interactive.header?.title);
  const template = msg.templateMessage;
  if (template) {
    return (
      nonEmpty(template.hydratedTemplate?.hydratedContentText) ??
      nonEmpty(template.hydratedFourRowTemplate?.hydratedContentText) ??
      nonEmpty(template.fourRowTemplate?.content?.text) ??
      null
    );
  }
  return null;
}

/**
 * Parse one message. Returns null only for non-content protocol / key-sharing /
 * stub messages that should not appear in the feed.
 */
export function parseMessage(m: WAMessage): ParsedMessage | null {
  const raw = m.message as AnyRecord | null | undefined;
  if (!raw) return null;

  const top = raw as AnyRecord;
  const flags = {
    edited: !!(top.editedMessage || top.protocolMessage?.type === proto.Message.ProtocolMessage.Type.MESSAGE_EDIT),
    viewOnce: !!(
      top.viewOnceMessage ||
      top.viewOnceMessageV2 ||
      top.viewOnceMessageV2Extension
    ),
    ephemeral: !!top.ephemeralMessage,
  };

  const msg = normalizeMessageContent(m.message) as AnyRecord | undefined;
  if (!msg) return null;

  // User-visible protocol actions: revoke and edit. Everything else
  // (history-sync notifications, key shares, etc.) is protocol plumbing.
  const pm = msg.protocolMessage;
  if (pm) {
    if (pm.type === proto.Message.ProtocolMessage.Type.REVOKE) {
      return {
        kind: "revoked",
        preview: "[message deleted]",
        content: withMeta(
          {
            targetMessageId: pm.key?.id ?? null,
            targetChatId: pm.key?.remoteJid ?? null,
            protocolType: pm.type,
          },
          flags,
          msg
        ),
      };
    }
    if (
      pm.type === proto.Message.ProtocolMessage.Type.MESSAGE_EDIT &&
      pm.editedMessage
    ) {
      flags.edited = true;
      const inner = normalizeMessageContent(pm.editedMessage) as AnyRecord | undefined;
      if (!inner) return null;
      return parseNormalized(inner, { ...flags, edited: true });
    }
    return null;
  }

  return parseNormalized(msg, flags);
}

function parseNormalized(
  msg: AnyRecord,
  flags: { edited: boolean; viewOnce: boolean; ephemeral: boolean }
): ParsedMessage | null {
  // Plain text first.
  const text =
    nonEmpty(msg.conversation) ??
    nonEmpty(msg.extendedTextMessage?.text) ??
    richTextPreview(msg);
  if (text) {
    const context = contextSummary(msg);
    return {
      kind: text === msg.conversation || text === msg.extendedTextMessage?.text ? "text" : "rich_text",
      preview: text,
      content:
        flags.edited || flags.viewOnce || flags.ephemeral || context
          ? withMeta({ text }, flags, msg)
          : null,
    };
  }

  const media = mediaContent(msg, flags);
  if (media) return media;

  const structured = structuredContent(msg, flags);
  if (structured) return structured;

  // Unknown/non-derivable content: preserve a sanitized structured fallback.
  const keys = Object.keys(msg).filter(
    (k) => k !== "messageContextInfo" && k !== "senderKeyDistributionMessage"
  );
  if (!keys.length) return null;
  const type = keys[0];
  const payload = msg[type];
  return {
    kind: "unsupported",
    preview: `[unsupported message: ${type}]`,
    content: withMeta(
      {
        type,
        fields: payload && typeof payload === "object" ? toPlain(payload) : toPlain(payload),
      },
      flags,
      msg
    ),
  };
}
