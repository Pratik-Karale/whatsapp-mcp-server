/**
 * Local loopback IPC server. Listens on a Unix domain socket under ./data
 * (not reachable off-host) and additionally requires a random per-run token
 * (./data/daemon.token, mode 0600) on every request as defense in depth.
 * Local services can also use a read-only app token with scopes/topic limits.
 *
 * SAFETY INVARIANT: `handlers` below is the complete, closed set of RPC
 * methods this server will ever execute. Message access is read-only:
 * queries hit SQLite or report connection status, and `sync_now` only
 * checkpoints WAL / reports counts. Group/contact reads, event catch-up
 * (`poll_events`), and the long-lived read-only event stream (`subscribe`)
 * never mutate WhatsApp state or mark messages read. The list CRUD handlers
 * write only WhatsApp Lists (label app-state metadata and chat membership) and
 * `save_contact` writes only a contact name in contact app-state, never
 * messages. There is no `send_message`, `delete_message`, or similar handler,
 * and the request router rejects any method not in this closed object — so
 * even a malformed or malicious client cannot reach a write capability that
 * does not exist in this process to begin with.
 */
import fs from "node:fs";
import net from "node:net";
import crypto from "node:crypto";
import {
  SOCKET_PATH,
  TOKEN_PATH,
  DATA_DIR,
  IPC_MODE,
  IPC_TCP_HOST,
  IPC_TCP_PORT,
} from "../common/paths.js";
import type {
  IpcMethod,
  IpcRequest,
  IpcResponse,
} from "../common/ipcProtocol.js";
import {
  getContact,
  getMessageById,
  getMessages,
  listChats,
  listContacts,
  listGroups,
  listLists,
  searchMessages,
  countChats,
  countMessages,
  db,
} from "./db.js";
import {
  authenticateToken,
  canCallMethod,
  canReadListScopedChats,
  canUseTopic,
  type Principal,
} from "./auth.js";
import {
  parseSince,
  parseTopics,
  pollEvents,
  startSubscription,
} from "./subscriptions.js";
import type { WhatsAppClient } from "./whatsapp.js";

export function ensureToken(): string {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  if (fs.existsSync(TOKEN_PATH)) {
    return fs.readFileSync(TOKEN_PATH, "utf8").trim();
  }
  const token = crypto.randomBytes(32).toString("hex");
  fs.writeFileSync(TOKEN_PATH, token, { mode: 0o600 });
  return token;
}

type Handler = (params: Record<string, unknown>, principal: Principal) => unknown | Promise<unknown>;

function requireString(params: Record<string, unknown>, key: string): string {
  const value = params[key];
  if (typeof value !== "string" || !value.trim()) {
    throw new Error(`${key} (non-empty string) is required`);
  }
  return value.trim();
}

function optionalColor(params: Record<string, unknown>): number | undefined {
  if (params.color === undefined) return undefined;
  if (typeof params.color !== "number") {
    throw new Error("color must be an integer between 0 and 19");
  }
  return params.color;
}

function optionalOrderIndex(params: Record<string, unknown>): number | undefined {
  if (params.orderIndex === undefined) return undefined;
  if (
    typeof params.orderIndex !== "number" ||
    !Number.isInteger(params.orderIndex) ||
    params.orderIndex < 0 ||
    params.orderIndex > 100000
  ) {
    throw new Error("orderIndex must be an integer between 0 and 100000");
  }
  return params.orderIndex;
}

function optionalChatIds(params: Record<string, unknown>): string[] | undefined {
  if (params.chatIds === undefined) return undefined;
  if (
    !Array.isArray(params.chatIds) ||
    params.chatIds.some((id) => typeof id !== "string" || !id.trim())
  ) {
    throw new Error("chatIds must be an array of non-empty chat id strings");
  }
  return (params.chatIds as string[]).map((id) => id.trim());
}

function buildHandlers(wa: WhatsAppClient): Record<IpcMethod, Handler> {
  return {
    list_chats: (params, principal) => {
      const listId = typeof params.listId === "string" && params.listId ? params.listId : null;
      if (listId && !canReadListScopedChats(principal)) {
        throw new Error("forbidden: lists:read scope is required to filter chats by listId");
      }
      return listChats(
        typeof params.limit === "number" ? params.limit : undefined,
        typeof params.kind === "string" ? params.kind : "all",
        listId
      );
    },

    get_messages: (params) => {
      const chatId = params.chatId;
      if (typeof chatId !== "string" || !chatId) {
        throw new Error("chatId (string) is required");
      }
      return getMessages({
        chatId,
        limit: typeof params.limit === "number" ? params.limit : undefined,
        before: typeof params.before === "number" ? params.before : null,
        after: typeof params.after === "number" ? params.after : null,
        sinceDate: typeof params.sinceDate === "string" ? params.sinceDate : null,
        untilDate: typeof params.untilDate === "string" ? params.untilDate : null,
      });
    },

    search_messages: (params) => {
      const query = params.query;
      if (typeof query !== "string" || !query.trim()) {
        throw new Error("query (non-empty string) is required");
      }
      return searchMessages({
        query,
        chatId: typeof params.chatId === "string" ? params.chatId : null,
        sender: typeof params.sender === "string" ? params.sender : null,
        limit: typeof params.limit === "number" ? params.limit : undefined,
      });
    },

    link_status: () => wa.getLinkStatus(),

    // Read-only "sync": checkpoints the WAL to disk and reports current
    // totals. Baileys delivers messages continuously via the open
    // WebSocket (messages.upsert / messaging-history.set); there is no
    // on-demand "fetch now" write-capable call involved here.
    sync_now: () => {
      db.pragma("wal_checkpoint(PASSIVE)");
      return {
        triggered: true,
        chatsKnown: countChats(),
        messagesStored: countMessages(),
      };
    },

    list_lists: () => listLists(),

    create_list: (params) =>
      wa.createList({
        name: requireString(params, "name"),
        color: optionalColor(params),
        chatIds: optionalChatIds(params),
      }),

    update_list: (params) => {
      const listId = requireString(params, "listId");
      const name =
        params.name === undefined ? undefined : requireString(params, "name");
      const color = optionalColor(params);
      const orderIndex = optionalOrderIndex(params);
      return wa.updateList(listId, { name, color, orderIndex });
    },

    delete_list: (params) => wa.deleteList(requireString(params, "listId")),

    add_chat_to_list: (params) =>
      wa.addChatToList(requireString(params, "listId"), requireString(params, "chatId")),

    remove_chat_from_list: (params) =>
      wa.removeChatFromList(requireString(params, "listId"), requireString(params, "chatId")),

    save_contact: (params) =>
      wa.saveContact({
        chatId: requireString(params, "chatId"),
        name: requireString(params, "name"),
        phoneJid:
          typeof params.phoneJid === "string" && params.phoneJid.trim()
            ? params.phoneJid.trim()
            : undefined,
      }),

    list_contacts: () => listContacts(),

    get_contact: (params) => getContact(requireString(params, "jid")),

    list_groups: () => wa.listGroups(),

    get_group: (params) => wa.getGroup(requireString(params, "groupId")),

    get_message: (params) => getMessageById(requireString(params, "messageId")),

    poll_events: (params, principal) => {
      const topics = parseTopics(params.topics);
      const since = parseSince(params.since);
      if (since === undefined) {
        throw new Error("since (non-negative integer sequence cursor) is required");
      }
      return pollEvents({
        topics,
        since,
        limit: typeof params.limit === "number" ? params.limit : undefined,
        principal,
      });
    },

    // Long-lived; intercepted in handleLine before handler dispatch.
    subscribe: () => {
      throw new Error("subscribe is handled as a streaming request");
    },
  };
}

export function startIpcServer(wa: WhatsAppClient): net.Server {
  const token = ensureToken();
  const handlers = buildHandlers(wa);
  const methods: ReadonlySet<string> = new Set(Object.keys(handlers));

  const server = net.createServer((socket) => {
    let buffer = "";
    const connection = { streaming: false };
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      if (buffer.length > 2_000_000) {
        socket.destroy();
        return;
      }
      let idx: number;
      while ((idx = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 1);
        if (!line.trim()) continue;
        if (connection.streaming) continue;
        void handleLine(socket, line, token, handlers, methods, connection, wa);
      }
    });
    socket.on("error", () => {
      /* client disconnects are not errors we need to log */
    });
  });

  if (IPC_MODE === "tcp") {
    if (IPC_TCP_HOST === "0.0.0.0" || IPC_TCP_HOST === "::") {
      console.warn(
        `WARNING: WHATSAPP_MCP_DAEMON_HOST=${IPC_TCP_HOST} binds every interface. ` +
          "Bind to an internal-only address (loopback or a private/docker-internal IP) — this port has no transport encryption, only the token."
      );
    }
    server.listen(IPC_TCP_PORT, IPC_TCP_HOST, () => {
      console.log(`IPC listening on tcp://${IPC_TCP_HOST}:${IPC_TCP_PORT} (token: ${TOKEN_PATH})`);
    });
  } else {
    if (fs.existsSync(SOCKET_PATH)) {
      fs.rmSync(SOCKET_PATH);
    }
    server.listen(SOCKET_PATH, () => {
      fs.chmodSync(SOCKET_PATH, 0o600);
    });
  }

  return server;
}

async function handleLine(
  socket: net.Socket,
  line: string,
  masterToken: string,
  handlers: Record<IpcMethod, Handler>,
  methods: ReadonlySet<string>,
  connection: { streaming: boolean },
  wa: WhatsAppClient
): Promise<void> {
  let req: Partial<IpcRequest>;
  try {
    req = JSON.parse(line) as Partial<IpcRequest>;
  } catch {
    return; // ignore unparsable input
  }
  if (!req || typeof req !== "object") return;
  if (typeof req.id !== "string" || !req.id) return;

  const reply = (res: IpcResponse) => {
    if (!socket.destroyed && socket.writable) {
      try {
        socket.write(JSON.stringify(res) + "\n");
      } catch {
        /* client went away */
      }
    }
  };

  const principal = authenticateToken(req.token, masterToken);
  if (!principal) {
    reply({ id: req.id, ok: false, error: "unauthorized" });
    return;
  }

  const method = req.method;
  if (typeof method !== "string" || !methods.has(method)) {
    reply({ id: req.id, ok: false, error: `unknown method: ${String(method)}` });
    return;
  }

  if (!canCallMethod(principal, method as IpcMethod)) {
    reply({ id: req.id, ok: false, error: `forbidden: token lacks permission for ${method}` });
    return;
  }

  const params =
    req.params && typeof req.params === "object" && !Array.isArray(req.params)
      ? req.params
      : {};

  if (method === "subscribe") {
    let topics: string[];
    let since: number | undefined;
    try {
      topics = parseTopics(params.topics);
      since = parseSince(params.since);
      for (const topic of topics) {
        if (!canUseTopic(principal, topic)) throw new Error(`forbidden topic: ${topic}`);
      }
    } catch (err) {
      reply({ id: req.id, ok: false, error: err instanceof Error ? err.message : String(err) });
      return;
    }
    // Reserve this connection as a stream before any async metadata prefetch
    // so a pipelined second request line cannot race the subscription.
    connection.streaming = true;
    // Populate missing group metadata for one-group state snapshots using the
    // daemon's read-only groupMetadata query.
    for (const topic of topics) {
      const m = /^group:([^:]+)$/.exec(topic);
      if (m) {
        try {
          await wa.getGroup(m[1]);
        } catch {
          /* snapshot will contain null if metadata is unavailable */
        }
      }
    }
    try {
      await startSubscription({
        socket,
        requestId: req.id,
        topics,
        since,
        principal,
      });
    } catch (err) {
      connection.streaming = false;
      reply({ id: req.id, ok: false, error: err instanceof Error ? err.message : String(err) });
    }
    return;
  }

  try {
    const result = await handlers[method as IpcMethod](params, principal);
    reply({ id: req.id, ok: true, result });
  } catch (err) {
    reply({ id: req.id, ok: false, error: err instanceof Error ? err.message : String(err) });
  }
}
