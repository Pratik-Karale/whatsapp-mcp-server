import fs from "node:fs";
import path from "node:path";
import Database from "better-sqlite3";
import { DATA_DIR, DB_PATH } from "../common/paths.js";
import type { ChatKind, ChatListSummary, ChatSummary, StoredMessage } from "../common/ipcProtocol.js";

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

  CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages (chat_id, timestamp);
  CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages (timestamp);
  CREATE INDEX IF NOT EXISTS idx_list_chats_chat ON list_chats (chat_id);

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

const applyContactTx = db.transaction(
  (rawJids: string[], preferredName: string | null): { jids: string[]; name: string | null } => {
    const ids = [...new Set(rawJids.filter((j) => typeof j === "string" && j.length > 0))];
    if (!ids.length) return { jids: [], name: null };

    // Record every known pair of identifiers for this contact.
    for (const a of ids) {
      for (const b of ids) {
        if (a !== b) insertContactAliasStmt.run(a, b);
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
      for (const jid of group) upsertContactStmt.run({ jid, name });
    }
    return { jids: [...group], name: name ?? null };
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
  return applyContactTx(jids, preferredName);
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

const insertMessageStmt = db.prepare(`
  INSERT INTO messages (id, chat_id, sender, sender_name, from_me, timestamp, text)
  VALUES (@id, @chatId, @sender, @senderName, @fromMe, @timestamp, @text)
  ON CONFLICT(id) DO NOTHING
`);

const bumpChatLastMessageStmt = db.prepare(`
  UPDATE chats SET last_message_ts = MAX(COALESCE(last_message_ts, 0), @ts) WHERE id = @chatId
`);

export function insertMessage(input: {
  id: string;
  chatId: string;
  sender: string | null;
  senderName: string | null;
  fromMe: boolean;
  timestamp: number;
  text: string | null;
}): void {
  insertMessageStmt.run({
    id: input.id,
    chatId: input.chatId,
    sender: input.sender,
    senderName: input.senderName,
    fromMe: input.fromMe ? 1 : 0,
    timestamp: input.timestamp,
    text: input.text,
  });
  bumpChatLastMessageStmt.run({ chatId: input.chatId, ts: input.timestamp });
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

const applyLabelEditTx = db.transaction((label: LabelEditInput): void => {
  if (!label?.id) return;
  if (label.deleted) {
    deleteListChatsStmt.run(label.id);
    deleteListStmt.run(label.id);
    return;
  }
  const existing = getListRowStmt.get(label.id) as ListRow | undefined;
  const incomingName =
    typeof label.name === "string" && label.name.trim() ? label.name.trim() : null;
  // An update may omit fields (older payloads); keep the cached values then.
  const name = incomingName ?? existing?.name ?? null;
  if (!name) return;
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
});

/** Apply a `labels.edit` app-state mutation to the local Lists mirror. */
export function applyLabelEdit(label: LabelEditInput): void {
  applyLabelEditTx(label);
}

/** Apply a `labels.association` app-state mutation for a chat membership. */
export function applyLabelAssociation(
  action: "add" | "remove",
  listId: string,
  chatId: string
): void {
  if (!listId || !chatId) return;
  if (action === "add") insertListChatStmt.run(listId, chatId);
  else deleteListChatAliasStmt.run({ listId, chatId });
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
  };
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
    SELECT m.id AS id, m.chat_id AS chatId, COALESCE(cct.name, c.name) AS chatName, m.sender AS sender,
           COALESCE(sct.name, m.sender_name) AS senderName, m.from_me AS fromMe, m.timestamp AS timestamp, m.text AS text
    FROM messages m
    LEFT JOIN chats c ON c.id = m.chat_id
    LEFT JOIN contacts cct ON cct.jid = m.chat_id
    LEFT JOIN contacts sct ON sct.jid = m.sender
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
           COALESCE(sct.name, m.sender_name) AS senderName, m.from_me AS fromMe, m.timestamp AS timestamp, m.text AS text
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
    SELECT m.id AS id, m.chat_id AS chatId, COALESCE(cct.name, c.name) AS chatName, m.sender AS sender,
           COALESCE(sct.name, m.sender_name) AS senderName, m.from_me AS fromMe, m.timestamp AS timestamp, m.text AS text
    FROM messages m
    LEFT JOIN chats c ON c.id = m.chat_id
    LEFT JOIN contacts cct ON cct.jid = m.chat_id
    LEFT JOIN contacts sct ON sct.jid = m.sender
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
