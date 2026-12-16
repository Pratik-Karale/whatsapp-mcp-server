import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";
import { DATA_DIR, DB_PATH } from "../common/paths.js";
import type {
  ChatKind,
  ChatListSummary,
  ChatSummary,
  ContactSummary,
  EventRecord,
  GroupParticipantSummary,
  GroupSummary,
  StoredMessage,
} from "../common/ipcProtocol.js";
import { publishLiveEvent } from "./eventHub.js";
import { isScope, isValidTopicPattern, type Scope } from "../common/topics.js";

// Sensitive data (WhatsApp credentials and plaintext message history) lives
// under data/. Create it owner-only and inherit 0600 for all files written by
// the daemon (auth state, SQLite DB/WAL, QR image).
process.umask(0o077);
fs.mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 });
fs.chmodSync(DATA_DIR, 0o700);

export const db = new Database(DB_PATH);
db.pragma("journal_mode = WAL");

db.exec(`
  CREATE TABLE IF NOT EXISTS chats (
    id TEXT PRIMARY KEY,
    name TEXT,
    is_group INTEGER NOT NULL DEFAULT 0,
    last_message_ts INTEGER
  );

  CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    chat_id TEXT NOT NULL,
    sender TEXT,
    sender_name TEXT,
    from_me INTEGER NOT NULL DEFAULT 0,
    timestamp INTEGER NOT NULL,
    text TEXT,
    FOREIGN KEY (chat_id) REFERENCES chats(id)
  );

  CREATE TABLE IF NOT EXISTS contacts (
    jid TEXT PRIMARY KEY,
    name TEXT NOT NULL
  );

  -- Links alternate identifiers for the same person (@lid and
  -- @s.whatsapp.net). Both directions are stored so a name learned under
  -- either identifier resolves for all of that person's identifiers.
  CREATE TABLE IF NOT EXISTS contact_aliases (
    jid TEXT NOT NULL,
    alias TEXT NOT NULL,
    PRIMARY KEY (jid, alias)
  );

  -- WhatsApp Lists (also called labels) mirrored from label app-state:
  -- label_edit rows (lists) and label_jid rows (chat membership).
  CREATE TABLE IF NOT EXISTS lists (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    color INTEGER,
    type INTEGER,
    order_index INTEGER,
    is_active INTEGER NOT NULL DEFAULT 1,
    is_immutable INTEGER NOT NULL DEFAULT 0,
    predefined_id TEXT,
    updated_at INTEGER
  );

  CREATE TABLE IF NOT EXISTS list_chats (
    list_id TEXT NOT NULL,
    chat_id TEXT NOT NULL,
    PRIMARY KEY (list_id, chat_id)
  );

  -- Group metadata mirror (populated from Baileys group events and on-demand
  -- read-only groupMetadata fetches).
  CREATE TABLE IF NOT EXISTS groups (
    id TEXT PRIMARY KEY,
    subject TEXT,
    data_json TEXT NOT NULL,
    updated_at INTEGER
  );

  -- Durable log for state-entity changes (lists/contacts/groups). Message
  -- events are replayable from messages.local_seq instead of being duplicated
  -- here; both use the same global monotonically increasing sequence counter.
  CREATE TABLE IF NOT EXISTS change_log (
    seq INTEGER PRIMARY KEY,
    kind TEXT NOT NULL,
    entity_id TEXT,
    event_type TEXT NOT NULL,
    topics_json TEXT NOT NULL,
    ts INTEGER NOT NULL,
    payload_json TEXT
  );

  CREATE TABLE IF NOT EXISTS meta (
    key TEXT PRIMARY KEY,
    value INTEGER NOT NULL
  );

  -- Read-only app tokens for local services. Only SHA-256 hashes are stored;
  -- the raw token is printed once by the token-management CLI.
  CREATE TABLE IF NOT EXISTS app_tokens (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    label TEXT NOT NULL,
    token_hash TEXT NOT NULL UNIQUE,
    scopes_json TEXT NOT NULL,
    allowed_topics_json TEXT,
    created_at INTEGER NOT NULL,
    revoked_at INTEGER
  );

  CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages (chat_id, timestamp);
  CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages (timestamp);
  CREATE INDEX IF NOT EXISTS idx_list_chats_chat ON list_chats (chat_id);
  CREATE INDEX IF NOT EXISTS idx_change_log_kind_entity ON change_log (kind, entity_id);

  CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5 (
    text,
    content='messages',
    content_rowid='rowid'
  );

  CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, text) VALUES (new.rowid, new.text);
  END;

  CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text) VALUES('delete', old.rowid, old.text);
  END;

  CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, text) VALUES('delete', old.rowid, old.text);
    INSERT INTO messages_fts(rowid, text) VALUES (new.rowid, new.text);
  END;
`);

// --- Schema migrations for existing databases -------------------------
// Add structured-message + sequence columns without losing old rows.
{
  const cols = db.prepare(`PRAGMA table_info(messages)`).all() as Array<{ name: string }>;
  const names = new Set(cols.map((c) => c.name));
  if (!names.has("local_seq")) db.exec(`ALTER TABLE messages ADD COLUMN local_seq INTEGER`);
  if (!names.has("kind")) db.exec(`ALTER TABLE messages ADD COLUMN kind TEXT`);
  if (!names.has("content_json")) db.exec(`ALTER TABLE messages ADD COLUMN content_json TEXT`);
  db.exec(`CREATE UNIQUE INDEX IF NOT EXISTS idx_messages_local_seq ON messages(local_seq)`);

  const metaRow = db.prepare(`SELECT value FROM meta WHERE key = 'seq'`).get() as
    | { value: number }
    | undefined;
  const maxLocal = (
    db.prepare(`SELECT COALESCE(MAX(local_seq), 0) AS n FROM messages`).get() as { n: number }
  ).n;
  const maxLog = (
    db.prepare(`SELECT COALESCE(MAX(seq), 0) AS n FROM change_log`).get() as { n: number }
  ).n;
  let seq = Math.max(metaRow?.value ?? 0, maxLocal, maxLog);

  const unsequenced = db
    .prepare(`SELECT rowid AS rid FROM messages WHERE local_seq IS NULL ORDER BY rowid ASC`)
    .all() as Array<{ rid: number }>;
  if (unsequenced.length) {
    const upd = db.prepare(`UPDATE messages SET local_seq = @seq WHERE rowid = @rid`);
    db.transaction(() => {
      for (const row of unsequenced) {
        seq += 1;
        upd.run({ seq, rid: row.rid });
      }
    })();
  }
  db.prepare(
    `INSERT INTO meta (key, value) VALUES ('seq', @value)
     ON CONFLICT(key) DO UPDATE SET value = MAX(value, excluded.value)`
  ).run({ value: seq });
}

// --- Global sequence counter + durable entity change log -------------

const bumpSeqStmt = db.prepare(
  `INSERT INTO meta (key, value) VALUES ('seq', 1)
   ON CONFLICT(key) DO UPDATE SET value = value + 1`
);
const getSeqStmt = db.prepare(`SELECT value FROM meta WHERE key = 'seq'`);

function nextSeq(): number {
  bumpSeqStmt.run();
  return (getSeqStmt.get() as { value: number }).value;
}

export function latestSeq(): number {
  return (getSeqStmt.get() as { value: number } | undefined)?.value ?? 0;
}

const insertChangeLogStmt = db.prepare(`
  INSERT INTO change_log (seq, kind, entity_id, event_type, topics_json, ts, payload_json)
  VALUES (@seq, @kind, @entityId, @eventType, @topicsJson, @ts, @payloadJson)
`);
const listChangeLogSinceStmt = db.prepare(
  `SELECT seq, kind, entity_id, event_type, topics_json, ts, payload_json
   FROM change_log WHERE seq > ? ORDER BY seq ASC`
);

/** Must be called inside an open transaction (or as a standalone write). */
function recordEntityEvent(input: {
  kind: "list" | "contact" | "group";
  entityId: string;
  eventType: string;
  topics: string[];
  data: unknown;
}): EventRecord {
  const seq = nextSeq();
  const ts = Date.now();
  const topics = [...new Set(input.topics)];
  insertChangeLogStmt.run({
    seq,
    kind: input.kind,
    entityId: input.entityId,
    eventType: input.eventType,
    topicsJson: JSON.stringify(topics),
    ts,
    payloadJson: JSON.stringify(input.data ?? null),
  });
  return { seq, kind: input.kind, eventType: input.eventType, topics, ts, data: input.data };
}

export function listEntityEventsSince(since: number): EventRecord[] {
  const rows = listChangeLogSinceStmt.all(since) as Array<{
    seq: number;
    kind: "list" | "contact" | "group";
    entity_id: string | null;
    event_type: string;
    topics_json: string;
    ts: number;
    payload_json: string | null;
  }>;
  return rows.map((r) => ({
    seq: r.seq,
    kind: r.kind,
    eventType: r.event_type,
    topics: JSON.parse(r.topics_json) as string[],
    ts: r.ts,
    data: r.payload_json ? JSON.parse(r.payload_json) : null,
  }));
}

/** Highest state-event sequence that has been pruned out of change_log. */
export function stateLogFloor(): number {
  const row = db.prepare(`SELECT value FROM meta WHERE key = 'state_log_floor'`).get() as
    | { value: number }
    | undefined;
  return row?.value ?? 0;
}

/**
 * Bound the entity change_log by row count (messages are NOT stored here and
 * are never pruned here). State subscriptions always send a fresh snapshot
 * first, so pruning only limits how many historical state transitions replay.
 */
export function pruneStateLog(keepRows = 20000): { kept: number; floor: number } {
  const keep = Math.max(1, Math.floor(keepRows));
  const row = db
    .prepare(`SELECT seq FROM change_log ORDER BY seq DESC LIMIT 1 OFFSET ?`)
    .get(keep) as { seq: number } | undefined;
  if (!row) return { kept: (db.prepare(`SELECT COUNT(*) AS n FROM change_log`).get() as { n: number }).n, floor: stateLogFloor() };
  const cutoff = row.seq;
  db.prepare(`DELETE FROM change_log WHERE seq <= ?`).run(cutoff);
  const floor = Math.max(stateLogFloor(), cutoff);
  db.prepare(
    `INSERT INTO meta (key, value) VALUES ('state_log_floor', @value)
     ON CONFLICT(key) DO UPDATE SET value = MAX(value, excluded.value)`
  ).run({ value: floor });
  const kept = (db.prepare(`SELECT COUNT(*) AS n FROM change_log`).get() as { n: number }).n;
  return { kept, floor };
}

// --- Ingest (daemon-internal only; not exposed over IPC) ---------------

const upsertChatStmt = db.prepare(`
  INSERT INTO chats (id, name, is_group, last_message_ts)
  VALUES (@id, @name, @isGroup, @lastMessageTs)
  ON CONFLICT(id) DO UPDATE SET
    name = COALESCE(excluded.name, chats.name),
    is_group = excluded.is_group,
    last_message_ts = MAX(COALESCE(chats.last_message_ts, 0), COALESCE(excluded.last_message_ts, 0))
`);

export function upsertChat(input: {
  id: string;
  name: string | null;
  isGroup: boolean;
  lastMessageTs?: number | null;
}): void {
  upsertChatStmt.run({
    id: input.id,
    name: input.name,
    isGroup: input.isGroup ? 1 : 0,
    lastMessageTs: input.lastMessageTs ?? null,
  });
}

const upsertContactStmt = db.prepare(`
  INSERT INTO contacts (jid, name) VALUES (@jid, @name)
  ON CONFLICT(jid) DO UPDATE SET name = excluded.name
`);
const getContactStmt = db.prepare(`SELECT name FROM contacts WHERE jid = ?`);
const insertContactAliasStmt = db.prepare(
  `INSERT OR IGNORE INTO contact_aliases (jid, alias) VALUES (?, ?)`
);
const listContactAliasesStmt = db.prepare(
  `SELECT alias FROM contact_aliases WHERE jid = ?`
);
const allContactsStmt = db.prepare(`SELECT jid, name FROM contacts`);

interface ContactApplyResult {
  jids: string[];
  name: string | null;
  changed: boolean;
  event: EventRecord | null;
}

const listAliasPairsStmt = db.prepare(
  `SELECT jid, alias FROM contact_aliases WHERE jid = ? OR alias = ?`
);
const allContactRowsStmt = db.prepare(`SELECT jid, name FROM contacts`);
const contactNameStmt = db.prepare(`SELECT name FROM contacts WHERE jid = ? LIMIT 1`);

/** Resolve alias-connected identifiers and current name for one contact. */
function contactView(rawJid: string): ContactSummary {
  const jids = new Set<string>();
  if (rawJid) jids.add(rawJid);
  const queue = rawJid ? [rawJid] : [];
  while (queue.length) {
    const cur = queue.pop()!;
    const pairs = listAliasPairsStmt.all(cur, cur) as Array<{ jid: string; alias: string }>;
    for (const p of pairs) {
      for (const j of [p.jid, p.alias]) {
        if (j && !jids.has(j)) {
          jids.add(j);
          queue.push(j);
        }
      }
    }
  }
  const all = [...jids];
  let name: string | null = null;
  for (const jid of all) {
    const row = contactNameStmt.get(jid) as { name: string } | undefined;
    if (row?.name) {
      name = row.name;
      break;
    }
  }
  const phoneJid = all.find((j) => j.endsWith("@s.whatsapp.net")) ?? null;
  const lidJid = all.find((j) => j.endsWith("@lid")) ?? null;
  return {
    jid: lidJid ?? phoneJid ?? rawJid,
    name,
    phoneJid,
    lidJid,
    jids: all.sort(),
  };
}

export function getContact(jid: string): ContactSummary | null {
  const clean = typeof jid === "string" ? jid.trim() : "";
  if (!clean) return null;
  const view = contactView(clean);
  if (view.jids.length === 1 && view.jids[0] === clean && !view.name) {
    const aliasRow = db
      .prepare(`SELECT 1 AS ok FROM contact_aliases WHERE jid = ? OR alias = ? LIMIT 1`)
      .get(clean, clean);
    if (!aliasRow) return null;
  }
  return view;
}

export function listContacts(): ContactSummary[] {
  const rows = allContactRowsStmt.all() as Array<{ jid: string; name: string }>;
  const seen = new Set<string>();
  const out: ContactSummary[] = [];
  for (const row of rows) {
    const view = contactView(row.jid);
    const key = view.jids.join("|") || row.jid;
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(view);
  }
  return out;
}

const applyContactTx = db.transaction(
  (rawJids: string[], preferredName: string | null): ContactApplyResult => {
    const ids = [...new Set(rawJids.filter((j) => typeof j === "string" && j.length > 0))];
    if (!ids.length) return { jids: [], name: null, changed: false, event: null };

    let changed = false;
    const hadContactBefore = ids.some((jid) => !!getContactStmt.get(jid));

    // Record every known pair of identifiers for this contact.
    for (const a of ids) {
      for (const b of ids) {
        if (a !== b) {
          const info = insertContactAliasStmt.run(a, b);
          if (info.changes > 0) changed = true;
        }
      }
    }

    // Walk alias links (transitively) so a name attached to one identifier
    // is propagated to every known alternate identifier.
    const group = new Set<string>(ids);
    const queue = [...ids];
    while (queue.length) {
      const jid = queue.pop()!;
      for (const row of listContactAliasesStmt.all(jid) as Array<{ alias: string }>) {
        if (!group.has(row.alias)) {
          group.add(row.alias);
          queue.push(row.alias);
        }
      }
    }

    let name = preferredName;
    if (!name) {
      for (const jid of group) {
        const row = getContactStmt.get(jid) as { name: string } | undefined;
        if (row?.name) {
          name = row.name;
          break;
        }
      }
    }
    if (name) {
      for (const jid of group) {
        const existing = getContactStmt.get(jid) as { name: string } | undefined;
        if (existing?.name !== name) {
          upsertContactStmt.run({ jid, name });
          changed = true;
        }
      }
    }

    const jids = [...group];
    let event: EventRecord | null = null;
    if (changed) {
      const view = contactView(ids[0]);
      event = recordEntityEvent({
        kind: "contact",
        entityId: view.jid,
        eventType: hadContactBefore ? "contact.updated" : "contact.created",
        topics: ["contacts", ...view.jids.map((j) => `contact:${j}`)],
        data: view,
      });
    }
    return { jids, name: name ?? null, changed, event };
  }
);

/**
 * Record a display name and/or identifier links for one or more JIDs.
 * If `preferredName` is null, an existing name on any linked identifier is
 * propagated instead. Returns the full alias group and resolved name.
 */
export function applyContact(
  jids: string[],
  preferredName: string | null = null
): { jids: string[]; name: string | null } {
  const result = applyContactTx(jids, preferredName);
  if (result.event) publishLiveEvent(result.event);
  return { jids: result.jids, name: result.name };
}

export function listContactNames(): Array<{ jid: string; name: string }> {
  return allContactsStmt.all() as Array<{ jid: string; name: string }>;
}

/** Safe aggregate counters for contact-sync diagnostics (no PII). */
export function contactStats(): {
  contactsKnown: number;
  directChatsTotal: number;
  directChatsNamed: number;
} {
  const isDirectSql = `id NOT LIKE '%@g.us' AND id NOT LIKE '%@newsletter'`;
  const contactsKnown = (
    db
      .prepare(
        `SELECT COUNT(*) AS n FROM contacts WHERE jid NOT LIKE '%@g.us' AND jid NOT LIKE '%@newsletter'`
      )
      .get() as { n: number }
  ).n;
  const directChatsTotal = (
    db.prepare(`SELECT COUNT(*) AS n FROM chats WHERE ${isDirectSql}`).get() as { n: number }
  ).n;
  const directChatsNamed = (
    db
      .prepare(
        `SELECT COUNT(*) AS n FROM chats c
         LEFT JOIN contacts ct ON ct.jid = c.id
         WHERE c.id NOT LIKE '%@g.us' AND c.id NOT LIKE '%@newsletter'
           AND COALESCE(ct.name, c.name) IS NOT NULL`
      )
      .get() as { n: number }
  ).n;
  return { contactsKnown, directChatsTotal, directChatsNamed };
}

const messageExistsStmt = db.prepare(`SELECT 1 AS ok FROM messages WHERE id = ?`);
const insertMessageStmt = db.prepare(`
  INSERT INTO messages (id, chat_id, sender, sender_name, from_me, timestamp, text, local_seq, kind, content_json)
  VALUES (@id, @chatId, @sender, @senderName, @fromMe, @timestamp, @text, @localSeq, @kind, @contentJson)
  ON CONFLICT(id) DO NOTHING
`);

const bumpChatLastMessageStmt = db.prepare(`
  UPDATE chats SET last_message_ts = MAX(COALESCE(last_message_ts, 0), @ts) WHERE id = @chatId
`);

function messageTopicsForChat(chatId: string): string[] {
  if (chatId.endsWith("@g.us")) return [`group:${chatId}:messages`];
  if (chatId.endsWith("@newsletter")) return [`newsletter:${chatId}:messages`];
  const view = contactView(chatId);
  const ids = view.jids.length ? view.jids : [chatId];
  return ids.map((jid) => `contact:${jid}:messages`);
}

function chatDisplayName(chatId: string): string | null {
  const row = db
    .prepare(
      `SELECT COALESCE(ct.name, c.name) AS name
       FROM chats c LEFT JOIN contacts ct ON ct.jid = c.id
       WHERE c.id = ? LIMIT 1`
    )
    .get(chatId) as { name: string | null } | undefined;
  if (row?.name) return row.name;
  return contactView(chatId).name;
}

export interface InsertMessageInput {
  id: string;
  chatId: string;
  sender: string | null;
  senderName: string | null;
  fromMe: boolean;
  timestamp: number;
  text: string | null;
  kind?: string | null;
  content?: unknown;
}

const insertMessageTx = db.transaction((input: InsertMessageInput): EventRecord | null => {
  if (messageExistsStmt.get(input.id)) return null;
  const seq = nextSeq();
  const kind = input.kind ?? "text";
  const contentJson = input.content == null ? null : JSON.stringify(input.content);
  insertMessageStmt.run({
    id: input.id,
    chatId: input.chatId,
    sender: input.sender,
    senderName: input.senderName,
    fromMe: input.fromMe ? 1 : 0,
    timestamp: input.timestamp,
    text: input.text,
    localSeq: seq,
    kind,
    contentJson,
  });
  bumpChatLastMessageStmt.run({ chatId: input.chatId, ts: input.timestamp });
  const topics = messageTopicsForChat(input.chatId);
  return {
    seq,
    kind: "message",
    eventType: "message.received",
    topics,
    ts: Date.now(),
    data: {
      messageId: input.id,
      chatId: input.chatId,
      chatName: chatDisplayName(input.chatId),
      sender: input.sender,
      senderName: input.senderName,
      fromMe: input.fromMe,
      timestamp: input.timestamp,
      kind,
      preview: input.text,
      content: input.content ?? null,
      localSeq: seq,
    },
  };
});

export function insertMessage(input: InsertMessageInput): { inserted: boolean; seq: number | null } {
  const event = insertMessageTx(input);
  if (event) publishLiveEvent(event);
  return { inserted: !!event, seq: event?.seq ?? null };
}

export function countChats(): number {
  return (db.prepare(`SELECT COUNT(*) AS n FROM chats`).get() as { n: number }).n;
}

export function countMessages(): number {
  return (db.prepare(`SELECT COUNT(*) AS n FROM messages`).get() as { n: number }).n;
}

// --- Read-only query helpers (used by IPC handlers) ---------------------

export const CHAT_KIND_SQL = `CASE
  WHEN c.id LIKE '%@g.us' THEN 'group'
  WHEN c.id LIKE '%@newsletter' THEN 'newsletter'
  ELSE 'dm'
END`;

function normalizeChatKind(kind: unknown): ChatKind | "all" {
  return kind === "dm" || kind === "group" || kind === "newsletter" ? kind : "all";
}

// --- Lists (mirror of WhatsApp label app-state; daemon-internal ingest) ---

export interface LabelEditInput {
  id: string;
  name?: string | null;
  color?: number | null;
  type?: number | null;
  orderIndex?: number | null;
  isActive?: boolean | null;
  isImmutable?: boolean | null;
  predefinedId?: string | number | null;
  deleted?: boolean | null;
}

interface ListRow {
  id: string;
  name: string;
  color: number | null;
  type: number | null;
  order_index: number | null;
  is_active: number;
  is_immutable: number;
  predefined_id: string | null;
  chatCount: number;
}

const LIST_SELECT = `
  SELECT l.id AS id, l.name AS name, l.color AS color, l.type AS type,
         l.order_index AS order_index, l.is_active AS is_active,
         l.is_immutable AS is_immutable, l.predefined_id AS predefined_id,
         (SELECT COUNT(*) FROM list_chats lc WHERE lc.list_id = l.id) AS chatCount
  FROM lists l
`;
const LIST_ORDER = `ORDER BY CASE WHEN l.order_index IS NULL THEN 1 ELSE 0 END,
  l.order_index ASC, CAST(l.id AS INTEGER) ASC, l.id ASC`;

const getListRowStmt = db.prepare(`${LIST_SELECT} WHERE l.id = ?`);
const allListsStmt = db.prepare(`${LIST_SELECT} ${LIST_ORDER}`);
const upsertListStmt = db.prepare(`
  INSERT INTO lists (id, name, color, type, order_index, is_active, is_immutable, predefined_id, updated_at)
  VALUES (@id, @name, @color, @type, @orderIndex, @isActive, @isImmutable, @predefinedId, @updatedAt)
  ON CONFLICT(id) DO UPDATE SET
    name = excluded.name,
    color = excluded.color,
    type = excluded.type,
    order_index = excluded.order_index,
    is_active = excluded.is_active,
    is_immutable = excluded.is_immutable,
    predefined_id = excluded.predefined_id,
    updated_at = excluded.updated_at
`);
const insertListChatStmt = db.prepare(
  `INSERT OR IGNORE INTO list_chats (list_id, chat_id) VALUES (?, ?)`
);
// Removal also clears an alias spelling of the same 1:1 chat so a PN/LID
// mismatch between phone-synced associations and local chat ids cannot leave
// a ghost membership behind.
const deleteListChatAliasStmt = db.prepare(
  `DELETE FROM list_chats
   WHERE list_id = @listId
     AND (chat_id = @chatId
       OR chat_id IN (SELECT alias FROM contact_aliases WHERE jid = @chatId)
       OR chat_id IN (SELECT jid FROM contact_aliases WHERE alias = @chatId))`
);
const lidAliasStmt = db.prepare(
  `SELECT alias FROM contact_aliases WHERE jid = ? AND alias LIKE '%@lid' LIMIT 1`
);
const pnAliasStmt = db.prepare(
  `SELECT alias FROM contact_aliases WHERE jid = ? AND alias LIKE '%@s.whatsapp.net' LIMIT 1`
);
const deleteListStmt = db.prepare(`DELETE FROM lists WHERE id = ?`);
const deleteListChatsStmt = db.prepare(`DELETE FROM list_chats WHERE list_id = ?`);
const chatExistsStmt = db.prepare(`SELECT 1 AS ok FROM chats WHERE id = ?`);
const listExistsStmt = db.prepare(`SELECT 1 AS ok FROM lists WHERE id = ?`);
const maxOrderStmt = db.prepare(`SELECT MAX(order_index) AS maxOrder FROM lists`);
const allListIdsStmt = db.prepare(`SELECT id FROM lists`);

function rowToList(r: ListRow): ChatListSummary {
  return {
    id: r.id,
    name: r.name,
    color: r.color,
    type: r.type,
    orderIndex: r.order_index,
    isActive: !!r.is_active,
    isImmutable: !!r.is_immutable,
    predefinedId: r.predefined_id,
    chatCount: r.chatCount,
  };
}

const applyLabelEditTx = db.transaction((label: LabelEditInput): EventRecord | null => {
  if (!label?.id) return null;
  const existing = getListRowStmt.get(label.id) as ListRow | undefined;
  if (label.deleted) {
    if (!existing) return null;
    deleteListChatsStmt.run(label.id);
    deleteListStmt.run(label.id);
    return recordEntityEvent({
      kind: "list",
      entityId: label.id,
      eventType: "list.deleted",
      topics: ["lists", `list:${label.id}`],
      data: { id: label.id, deleted: true },
    });
  }
  const incomingName =
    typeof label.name === "string" && label.name.trim() ? label.name.trim() : null;
  // An update may omit fields (older payloads); keep the cached values then.
  const name = incomingName ?? existing?.name ?? null;
  if (!name) return null;
  const color = label.color ?? existing?.color ?? null;
  const type = label.type ?? existing?.type ?? null;
  const orderIndex = label.orderIndex ?? existing?.order_index ?? null;
  const isActive = label.isActive ?? (existing ? !!existing.is_active : true);
  const isImmutable = label.isImmutable ?? (existing ? !!existing.is_immutable : false);
  const incomingPredefined =
    label.predefinedId != null && String(label.predefinedId) !== ""
      ? String(label.predefinedId)
      : null;
  const predefinedId = incomingPredefined ?? existing?.predefined_id ?? null;

  const changed =
    !existing ||
    existing.name !== name ||
    existing.color !== color ||
    existing.type !== type ||
    existing.order_index !== orderIndex ||
    !!existing.is_active !== isActive ||
    !!existing.is_immutable !== isImmutable ||
    (existing.predefined_id ?? null) !== predefinedId;
  if (!changed) return null;

  upsertListStmt.run({
    id: label.id,
    name,
    color,
    type,
    orderIndex,
    isActive: isActive ? 1 : 0,
    isImmutable: isImmutable ? 1 : 0,
    predefinedId,
    updatedAt: Date.now(),
  });
  const updated = getListRowStmt.get(label.id) as ListRow;
  return recordEntityEvent({
    kind: "list",
    entityId: label.id,
    eventType: existing ? "list.updated" : "list.created",
    topics: ["lists", `list:${label.id}`],
    data: rowToList(updated),
  });
});

/** Apply a `labels.edit` app-state mutation to the local Lists mirror. */
export function applyLabelEdit(label: LabelEditInput): void {
  publishLiveEvent(applyLabelEditTx(label));
}

const applyLabelAssociationTx = db.transaction(
  (
    action: "add" | "remove",
    listId: string,
    chatId: string
  ): EventRecord | null => {
    if (!listId || !chatId) return null;
    const changed =
      action === "add"
        ? insertListChatStmt.run(listId, chatId).changes > 0
        : deleteListChatAliasStmt.run({ listId, chatId }).changes > 0;
    if (!changed) return null;
    const list = getListById(listId);
    return recordEntityEvent({
      kind: "list",
      entityId: listId,
      eventType: action === "add" ? "list.membership.added" : "list.membership.removed",
      topics: ["lists", `list:${listId}`],
      data: { listId, chatId, action, list },
    });
  }
);

/** Apply a `labels.association` app-state mutation for a chat membership. */
export function applyLabelAssociation(
  action: "add" | "remove",
  listId: string,
  chatId: string
): void {
  publishLiveEvent(applyLabelAssociationTx(action, listId, chatId));
}

export function listLists(): ChatListSummary[] {
  return (allListsStmt.all() as ListRow[]).map(rowToList);
}

/** Safe aggregate counters for list-sync diagnostics (no names/JIDs). */
export function listStats(): { listsKnown: number; listChatLinks: number } {
  const listsKnown = (db.prepare(`SELECT COUNT(*) AS n FROM lists`).get() as { n: number }).n;
  const listChatLinks = (
    db
      .prepare(
        `SELECT COUNT(*) AS n FROM list_chats lc JOIN lists l ON l.id = lc.list_id`
      )
      .get() as { n: number }
  ).n;
  return { listsKnown, listChatLinks };
}

export function getListById(id: string): ChatListSummary | null {
  const row = getListRowStmt.get(id) as ListRow | undefined;
  return row ? rowToList(row) : null;
}

export function listExists(id: string): boolean {
  return !!listExistsStmt.get(id);
}

export function chatExists(id: string): boolean {
  return !!chatExistsStmt.get(id);
}

/**
 * WhatsApp's Lists app-state addresses 1:1 chats by LID when a LID/PN alias
 * is known. Groups/newsletters and unlinked PN chats are left unchanged.
 */
export function resolveListChatId(chatId: string): string {
  if (!chatId.endsWith("@s.whatsapp.net")) return chatId;
  const row = lidAliasStmt.get(chatId) as { alias: string } | undefined;
  return row?.alias ?? chatId;
}

/** Known LID alias for a phone-number JID, if any. */
export function getLidAlias(jid: string): string | null {
  const row = lidAliasStmt.get(jid) as { alias: string } | undefined;
  return row?.alias ?? null;
}

/** Known phone-number alias for a LID, if any. */
export function getPhoneAlias(jid: string): string | null {
  const row = pnAliasStmt.get(jid) as { alias: string } | undefined;
  return row?.alias ?? null;
}

export function nextListId(): string {
  const rows = allListIdsStmt.all() as Array<{ id: string }>;
  let max = 0;
  for (const r of rows) {
    if (/^\d+$/.test(r.id)) max = Math.max(max, parseInt(r.id, 10));
  }
  return String(max + 1);
}

export function nextListOrderIndex(): number {
  const row = maxOrderStmt.get() as { maxOrder: number | null };
  return row.maxOrder == null ? 0 : row.maxOrder + 1;
}

/** Whether `chatId` is on `listId`, matching either JID side of an alias. */
export function isChatInList(listId: string, chatId: string): boolean {
  const row = db
    .prepare(
      `SELECT 1 AS ok FROM list_chats lc
       WHERE lc.list_id = ?
         AND (lc.chat_id = ? OR EXISTS (
           SELECT 1 FROM contact_aliases ca
           WHERE (ca.jid = lc.chat_id AND ca.alias = ?)
              OR (ca.alias = lc.chat_id AND ca.jid = ?)
         ))
       LIMIT 1`
    )
    .get(listId, chatId, chatId, chatId);
  return !!row;
}

export function listChats(
  limit = 200,
  kind: unknown = "all",
  listId: string | null = null
): ChatSummary[] {
  const limitN = Math.min(Math.max(limit, 1), 500);
  const requestedKind = normalizeChatKind(kind);
  const requestedList = typeof listId === "string" && listId ? listId : null;
  if (requestedList && !listExists(requestedList)) {
    throw new Error(`Unknown listId: ${requestedList}`);
  }

  let rows: Array<{
    id: string;
    name: string | null;
    kind: ChatKind;
    isGroup: number;
    lastMessageTimestamp: number | null;
  }>;

  if (requestedList) {
    rows = db
      .prepare(
        `WITH matches AS (
           SELECT c.id AS id, COALESCE(ct.name, c.name) AS name, c.is_group AS isGroup,
                  ${CHAT_KIND_SQL} AS kind, c.last_message_ts AS lastMessageTimestamp
           FROM chats c
           LEFT JOIN contacts ct ON ct.jid = c.id
           WHERE EXISTS (
             SELECT 1 FROM list_chats lc
             WHERE lc.list_id = @listId
               AND (lc.chat_id = c.id OR EXISTS (
                 SELECT 1 FROM contact_aliases ca
                 WHERE (ca.jid = lc.chat_id AND ca.alias = c.id)
                    OR (ca.alias = lc.chat_id AND ca.jid = c.id)
               ))
           )
         ),
         member_only AS (
           SELECT lc.chat_id AS id,
             COALESCE(
               (SELECT name FROM contacts WHERE jid = lc.chat_id),
               (SELECT ct.name FROM contact_aliases ca JOIN contacts ct ON ct.jid = ca.alias
                WHERE ca.jid = lc.chat_id LIMIT 1),
               (SELECT ct.name FROM contact_aliases ca JOIN contacts ct ON ct.jid = ca.jid
                WHERE ca.alias = lc.chat_id LIMIT 1)
             ) AS name,
             CASE WHEN lc.chat_id LIKE '%@g.us' THEN 1 ELSE 0 END AS isGroup,
             CASE
               WHEN lc.chat_id LIKE '%@g.us' THEN 'group'
               WHEN lc.chat_id LIKE '%@newsletter' THEN 'newsletter'
               ELSE 'dm'
             END AS kind,
             NULL AS lastMessageTimestamp
           FROM list_chats lc
           WHERE lc.list_id = @listId
             AND NOT EXISTS (SELECT 1 FROM matches m WHERE m.id = lc.chat_id)
             AND NOT EXISTS (
               SELECT 1 FROM chats c
               WHERE EXISTS (
                 SELECT 1 FROM contact_aliases ca
                 WHERE (ca.jid = lc.chat_id AND ca.alias = c.id)
                    OR (ca.alias = lc.chat_id AND ca.jid = c.id)
               )
             )
         ),
         all_matches AS (
           SELECT * FROM matches
           UNION ALL
           SELECT * FROM member_only
         )
         SELECT * FROM all_matches
         WHERE (@kind = 'all' OR kind = @kind)
         ORDER BY CASE WHEN lastMessageTimestamp IS NULL THEN 1 ELSE 0 END,
                  COALESCE(lastMessageTimestamp, 0) DESC, name COLLATE NOCASE ASC
         LIMIT @limit`
      )
      .all({ limit: limitN, kind: requestedKind, listId: requestedList }) as typeof rows;
  } else {
    rows = db
      .prepare(
        `SELECT c.id AS id, COALESCE(ct.name, c.name) AS name, c.is_group AS isGroup,
                ${CHAT_KIND_SQL} AS kind, c.last_message_ts AS lastMessageTimestamp
         FROM chats c
         LEFT JOIN contacts ct ON ct.jid = c.id
         WHERE (@kind = 'all' OR ${CHAT_KIND_SQL} = @kind)
         ORDER BY COALESCE(c.last_message_ts, 0) DESC
         LIMIT @limit`
      )
      .all({ limit: limitN, kind: requestedKind }) as typeof rows;
  }

  return rows.map((r) => ({
    id: r.id,
    name: r.name,
    kind: r.kind,
    isGroup: !!r.isGroup,
    lastMessageTimestamp: r.lastMessageTimestamp,
  }));
}

function parseContentJson(raw: unknown): unknown {
  if (typeof raw !== "string" || !raw) return null;
  try {
    return JSON.parse(raw);
  } catch {
    return null;
  }
}

function rowToMessage(r: any): StoredMessage {
  return {
    id: r.id,
    chatId: r.chatId,
    chatName: r.chatName,
    sender: r.sender,
    senderName: r.senderName,
    fromMe: !!r.fromMe,
    timestamp: r.timestamp,
    text: r.text,
    kind: r.kind ?? null,
    content: parseContentJson(r.content_json),
    localSeq: typeof r.local_seq === "number" ? r.local_seq : null,
  };
}

function rowToMessageEvent(r: any, seq: number): EventRecord {
  const chatId = String(r.chatId);
  const kind = (r.kind as string | null) ?? "text";
  return {
    seq,
    kind: "message",
    eventType: "message.received",
    topics: messageTopicsForChat(chatId),
    ts: Math.floor(Date.now()),
    data: {
      messageId: r.id,
      chatId,
      chatName: r.chatName ?? null,
      sender: r.sender ?? null,
      senderName: r.senderName ?? null,
      fromMe: !!r.fromMe,
      timestamp: r.timestamp,
      kind,
      preview: r.text ?? null,
      content: parseContentJson(r.content_json),
      localSeq: seq,
    },
  };
}

const MESSAGE_SELECT_SQL = `
  SELECT m.id AS id, m.chat_id AS chatId, COALESCE(cct.name, c.name) AS chatName, m.sender AS sender,
         COALESCE(sct.name, m.sender_name) AS senderName, m.from_me AS fromMe,
         m.timestamp AS timestamp, m.text AS text, m.kind AS kind,
         m.content_json AS content_json, m.local_seq AS local_seq
  FROM messages m
  LEFT JOIN chats c ON c.id = m.chat_id
  LEFT JOIN contacts cct ON cct.jid = m.chat_id
  LEFT JOIN contacts sct ON sct.jid = m.sender
`;

export function getMessageById(id: string): StoredMessage | null {
  if (!id) return null;
  const row = db
    .prepare(`${MESSAGE_SELECT_SQL} WHERE m.id = @id LIMIT 1`)
    .get({ id }) as any;
  return row ? rowToMessage(row) : null;
}

/**
 * Replay durable message events for the given chat ids after a sequence
 * cursor. Uses messages.local_seq, so catch-up does not depend on the bounded
 * entity change_log.
 */
export function listMessageEventsSince(
  chatIds: string[],
  since: number,
  limit?: number
): EventRecord[] {
  const ids = [...new Set(chatIds.filter(Boolean))];
  if (!ids.length) return [];
  const max = limit == null ? -1 : Math.min(Math.max(limit, 1), 1000);
  const placeholders = ids.map(() => "?").join(",");
  const sql = `${MESSAGE_SELECT_SQL}
    WHERE m.local_seq IS NOT NULL AND m.local_seq > ? AND m.chat_id IN (${placeholders})
    ORDER BY m.local_seq ASC
    ${max >= 0 ? "LIMIT ?" : ""}`;
  const params: unknown[] = [since, ...ids];
  if (max >= 0) params.push(max);
  const rows = db.prepare(sql).all(...params) as any[];
  return rows.map((r) => rowToMessageEvent(r, r.local_seq));
}

export function getMessages(params: {
  chatId: string;
  limit?: number;
  before?: number | null;
  after?: number | null;
  sinceDate?: string | null;
  untilDate?: string | null;
}): StoredMessage[] {
  const limit = Math.min(Math.max(params.limit ?? 50, 1), 500);
  const clauses: string[] = ["m.chat_id = @chatId"];
  const bind: Record<string, unknown> = { chatId: params.chatId, limit };

  if (params.before != null) {
    clauses.push("m.timestamp < @before");
    bind.before = params.before;
  }
  if (params.after != null) {
    clauses.push("m.timestamp > @after");
    bind.after = params.after;
  }
  if (params.sinceDate) {
    bind.sinceTs = Math.floor(new Date(params.sinceDate).getTime() / 1000);
    clauses.push("m.timestamp >= @sinceTs");
  }
  if (params.untilDate) {
    bind.untilTs = Math.floor(new Date(params.untilDate).getTime() / 1000);
    clauses.push("m.timestamp <= @untilTs");
  }

  const sql = `
    ${MESSAGE_SELECT_SQL}
    WHERE ${clauses.join(" AND ")}
    ORDER BY m.timestamp DESC
    LIMIT @limit
  `;

  const rows = db.prepare(sql).all(bind) as any[];
  return rows.map(rowToMessage);
}

export function searchMessages(params: {
  query: string;
  chatId?: string | null;
  sender?: string | null;
  limit?: number;
}): StoredMessage[] {
  const limit = Math.min(Math.max(params.limit ?? 50, 1), 500);

  const ftsClauses: string[] = ["messages_fts MATCH @query"];
  const ftsBind: Record<string, unknown> = { query: sanitizeFtsQuery(params.query), limit };
  applyFilters(ftsClauses, ftsBind, params);

  const ftsSql = `
    SELECT m.id AS id, m.chat_id AS chatId, COALESCE(cct.name, c.name) AS chatName, m.sender AS sender,
           COALESCE(sct.name, m.sender_name) AS senderName, m.from_me AS fromMe, m.timestamp AS timestamp, m.text AS text,
           m.kind AS kind, m.content_json AS content_json, m.local_seq AS local_seq
    FROM messages_fts
    JOIN messages m ON m.rowid = messages_fts.rowid
    LEFT JOIN chats c ON c.id = m.chat_id
    LEFT JOIN contacts cct ON cct.jid = m.chat_id
    LEFT JOIN contacts sct ON sct.jid = m.sender
    WHERE ${ftsClauses.join(" AND ")}
    ORDER BY m.timestamp DESC
    LIMIT @limit
  `;

  const rows = db.prepare(ftsSql).all(ftsBind) as any[];
  if (rows.length > 0) return rows.map(rowToMessage);

  // FTS5's default tokenizer does exact-token matching: it has no concept of
  // Hebrew prefixes (ה-/ו-/ב-/ל-/מ-) or verb conjugation, so a query like
  // "עץ" or "לכרות" will not match text containing "העץ" or "שכרת". Fall
  // back to a plain substring scan so those common misses still surface.
  const likeClauses: string[] = ["m.text LIKE @likeQuery"];
  const likeBind: Record<string, unknown> = { likeQuery: `%${params.query.trim()}%`, limit };
  applyFilters(likeClauses, likeBind, params);

  const likeSql = `
    ${MESSAGE_SELECT_SQL}
    WHERE ${likeClauses.join(" AND ")}
    ORDER BY m.timestamp DESC
    LIMIT @limit
  `;

  const likeRows = db.prepare(likeSql).all(likeBind) as any[];
  return likeRows.map(rowToMessage);
}

function applyFilters(
  clauses: string[],
  bind: Record<string, unknown>,
  params: { chatId?: string | null; sender?: string | null }
): void {
  if (params.chatId) {
    clauses.push("m.chat_id = @chatId");
    bind.chatId = params.chatId;
  }
  if (params.sender) {
    clauses.push("(m.sender = @sender OR m.sender_name LIKE @senderLike)");
    bind.sender = params.sender;
    bind.senderLike = `%${params.sender}%`;
  }
}

// FTS5 query syntax treats certain characters specially; quote the whole
// phrase per token to let users search arbitrary free text safely.
function sanitizeFtsQuery(raw: string): string {
  const trimmed = raw.trim();
  if (!trimmed) return '""';
  const tokens = trimmed.split(/\s+/).map((t) => `"${t.replace(/"/g, '""')}"`);
  return tokens.join(" ");
}

// --- Groups metadata mirror + durable events ---------------------------

const getGroupRowStmt = db.prepare(
  `SELECT id, subject, data_json, updated_at FROM groups WHERE id = ?`
);
const allGroupsStmt = db.prepare(
  `SELECT id, subject, data_json, updated_at FROM groups ORDER BY COALESCE(subject, id) COLLATE NOCASE ASC`
);
const upsertGroupStmt = db.prepare(`
  INSERT INTO groups (id, subject, data_json, updated_at)
  VALUES (@id, @subject, @dataJson, @updatedAt)
  ON CONFLICT(id) DO UPDATE SET
    subject = excluded.subject,
    data_json = excluded.data_json,
    updated_at = excluded.updated_at
`);

function groupRowToSummary(row: {
  id: string;
  subject: string | null;
  data_json: string;
  updated_at: number | null;
}): GroupSummary {
  let data: Partial<GroupSummary> = {};
  try {
    data = JSON.parse(row.data_json) as Partial<GroupSummary>;
  } catch {
    data = {};
  }
  const participants = Array.isArray(data.participants)
    ? (data.participants as GroupParticipantSummary[])
    : [];
  return {
    id: row.id,
    subject: row.subject ?? data.subject ?? null,
    participants,
    desc: data.desc ?? null,
    owner: data.owner ?? null,
    ownerJid: data.ownerJid ?? null,
    creation: data.creation ?? null,
    subjectTime: data.subjectTime ?? null,
    restrict: data.restrict ?? null,
    announce: data.announce ?? null,
    linkedParent: data.linkedParent ?? null,
    isCommunity: !!data.isCommunity,
    isCommunityAnnounce: !!data.isCommunityAnnounce,
    size: typeof data.size === "number" ? data.size : participants.length,
    addressingMode: data.addressingMode ?? null,
    updatedAt: row.updated_at ?? 0,
  };
}

export function getGroup(id: string): GroupSummary | null {
  if (!id) return null;
  const row = getGroupRowStmt.get(id) as
    | { id: string; subject: string | null; data_json: string; updated_at: number | null }
    | undefined;
  return row ? groupRowToSummary(row) : null;
}

export function listGroups(): GroupSummary[] {
  return (
    allGroupsStmt.all() as Array<{
      id: string;
      subject: string | null;
      data_json: string;
      updated_at: number | null;
    }>
  ).map(groupRowToSummary);
}

const applyGroupUpdateTx = db.transaction((view: GroupSummary): EventRecord | null => {
  if (!view?.id) return null;
  const existing = getGroupStmtSafe(view.id);
  const updatedAt = view.updatedAt || Date.now();
  const normalized: GroupSummary = { ...view, updatedAt };

  const comparable = (g: GroupSummary | null) => {
    if (!g) return "";
    const { updatedAt: _ignored, ...rest } = g;
    return JSON.stringify(rest);
  };
  if (existing && comparable(existing) === comparable(normalized)) return null;

  const dataJson = JSON.stringify(normalized);
  upsertGroupStmt.run({
    id: normalized.id,
    subject: normalized.subject,
    dataJson,
    updatedAt,
  });
  // Keep an existing chat row's group title in sync (do not create a new chat
  // row merely because group metadata was fetched).
  if (normalized.subject) {
    db.prepare(`UPDATE chats SET name = ? WHERE id = ? AND is_group = 1`).run(
      normalized.subject,
      normalized.id
    );
  }
  return recordEntityEvent({
    kind: "group",
    entityId: normalized.id,
    eventType: existing ? "group.updated" : "group.created",
    topics: ["groups", `group:${normalized.id}`],
    data: normalized,
  });
});

function getGroupStmtSafe(id: string): GroupSummary | null {
  const row = getGroupRowStmt.get(id) as
    | { id: string; subject: string | null; data_json: string; updated_at: number | null }
    | undefined;
  return row ? groupRowToSummary(row) : null;
}

/** Store merged group metadata and emit a group event if it changed. */
export function applyGroupMetadata(view: GroupSummary): GroupSummary {
  const event = applyGroupUpdateTx(view);
  if (event) publishLiveEvent(event);
  return getGroup(view.id)!;
}

/** Snapshot helper used by subscription topics. */
export function getSnapshotsForTopics(
  topics: string[]
): Array<{ topic: string; data: unknown }> {
  const out: Array<{ topic: string; data: unknown }> = [];
  for (const raw of topics) {
    const topic = raw.trim();
    if (!topic) continue;
    if (topic === "lists") {
      out.push({ topic, data: listLists() });
    } else if (topic === "contacts") {
      out.push({ topic, data: listContacts() });
    } else if (topic === "groups") {
      out.push({ topic, data: listGroups() });
    } else if (/^list:[^:]+$/.test(topic)) {
      out.push({ topic, data: getListById(topic.slice("list:".length)) });
    } else if (/^contact:[^:]+$/.test(topic)) {
      out.push({ topic, data: getContact(topic.slice("contact:".length)) });
    } else if (/^group:[^:]+$/.test(topic)) {
      out.push({ topic, data: getGroup(topic.slice("group:".length)) });
    }
  }
  return out;
}

/** Resolve chat ids covered by subscription message topics. */
export function messageChatIdsForTopics(topics: string[]): string[] {
  const ids = new Set<string>();
  for (const raw of topics) {
    const topic = raw.trim();
    if (!topic.endsWith(":messages")) continue;
    if (topic.startsWith("group:")) {
      ids.add(topic.slice("group:".length, -":messages".length));
    } else if (topic.startsWith("contact:")) {
      const jid = topic.slice("contact:".length, -":messages".length);
      if (!jid) continue;
      ids.add(jid);
      const view = contactView(jid);
      for (const j of view.jids) ids.add(j);
      for (const j of view.jids) {
        if (j.endsWith("@s.whatsapp.net")) {
          const lid = getLidAlias(j);
          if (lid) ids.add(lid);
        }
        if (j.endsWith("@lid")) {
          const pn = getPhoneAlias(j);
          if (pn) ids.add(pn);
        }
      }
    }
  }
  return [...ids];
}

// --- Read-only app tokens + scoped topic access -------------------------

export interface AppTokenRecord {
  id: number;
  label: string;
  scopes: Scope[];
  allowedTopics: string[] | null;
  createdAt: number;
  revokedAt: number | null;
}

interface AppTokenRow {
  id: number;
  label: string;
  token_hash: string;
  scopes_json: string;
  allowed_topics_json: string | null;
  created_at: number;
  revoked_at: number | null;
}

export interface AppTokenPrincipal {
  master: boolean;
  appId: number | null;
  label: string;
  scopes: string[];
  allowedTopics: string[] | null;
}

function rowToAppToken(r: AppTokenRow): AppTokenRecord {
  let scopes: Scope[] = [];
  try {
    const raw = JSON.parse(r.scopes_json);
    if (Array.isArray(raw)) scopes = raw.filter(isScope);
  } catch {
    scopes = [];
  }
  let allowedTopics: string[] | null = null;
  if (r.allowed_topics_json) {
    try {
      const raw = JSON.parse(r.allowed_topics_json);
      if (Array.isArray(raw)) allowedTopics = raw.filter((t): t is string => typeof t === "string");
    } catch {
      allowedTopics = [];
    }
  }
  return {
    id: r.id,
    label: r.label,
    scopes,
    allowedTopics,
    createdAt: r.created_at,
    revokedAt: r.revoked_at,
  };
}

const insertAppTokenStmt = db.prepare(`
  INSERT INTO app_tokens (label, token_hash, scopes_json, allowed_topics_json, created_at)
  VALUES (@label, @tokenHash, @scopesJson, @allowedTopicsJson, @createdAt)
`);
const listAppTokensStmt = db.prepare(`
  SELECT id, label, token_hash, scopes_json, allowed_topics_json, created_at, revoked_at
  FROM app_tokens ORDER BY id ASC
`);
const getAppTokenByHashStmt = db.prepare(`
  SELECT id, label, token_hash, scopes_json, allowed_topics_json, created_at, revoked_at
  FROM app_tokens WHERE token_hash = ? LIMIT 1
`);
const revokeAppTokenStmt = db.prepare(`UPDATE app_tokens SET revoked_at = ? WHERE id = ? AND revoked_at IS NULL`);

export function createAppToken(input: {
  label: string;
  scopes: string[];
  allowedTopics?: string[] | null;
  tokenHash: string;
}): AppTokenRecord {
  const label = typeof input.label === "string" ? input.label.trim() : "";
  if (!label || label.length > 128) {
    throw new Error("label (1-128 characters) is required");
  }
  const scopes = [...new Set(input.scopes ?? [])];
  if (!scopes.length || scopes.some((s) => !isScope(s))) {
    throw new Error("scopes must be a non-empty array of valid read scopes");
  }
  let allowed: string[] | null = null;
  if (input.allowedTopics != null) {
    const topics = [...new Set(input.allowedTopics)];
    if (topics.some((p) => !isValidTopicPattern(p))) {
      throw new Error("allowedTopics contains an invalid topic pattern");
    }
    allowed = topics.length ? topics : null;
  }
  if (typeof input.tokenHash !== "string" || !/^[0-9a-f]{64}$/.test(input.tokenHash)) {
    throw new Error("tokenHash must be a SHA-256 hex digest");
  }
  const info = insertAppTokenStmt.run({
    label,
    tokenHash: input.tokenHash,
    scopesJson: JSON.stringify(scopes),
    allowedTopicsJson: allowed ? JSON.stringify(allowed) : null,
    createdAt: Date.now(),
  });
  const row = db
    .prepare(
      `SELECT id, label, token_hash, scopes_json, allowed_topics_json, created_at, revoked_at
       FROM app_tokens WHERE id = ?`
    )
    .get(Number(info.lastInsertRowid)) as AppTokenRow;
  return rowToAppToken(row);
}

export function listAppTokens(): AppTokenRecord[] {
  return (listAppTokensStmt.all() as AppTokenRow[]).map(rowToAppToken);
}

export function revokeAppToken(id: number): boolean {
  if (!Number.isInteger(id) || id <= 0) return false;
  return revokeAppTokenStmt.run(Date.now(), id).changes > 0;
}

export function findActiveAppTokenByHash(tokenHash: string): AppTokenPrincipal | null {
  const row = getAppTokenByHashStmt.get(tokenHash) as AppTokenRow | undefined;
  if (!row || row.revoked_at != null) return null;
  const record = rowToAppToken(row);
  return {
    master: false,
    appId: record.id,
    label: record.label,
    scopes: record.scopes,
    allowedTopics: record.allowedTopics,
  };
}
