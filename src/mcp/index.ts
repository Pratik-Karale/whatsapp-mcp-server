/**
 * MCP server — the only surface an MCP client ever talks to.
 *
 * SAFETY INVARIANT: every message/status/contact/group/event read tool
 * (list_chats, get_messages, search_messages, get_message, poll_events,
 * list_contacts, get_contact, list_groups, get_group, link_status, sync_now)
 * is read-only; sync_now only checkpoints local storage, and event reads
 * never mark messages read or send receipts. The Lists tools (list_lists,
 * create_list, update_list, delete_list, add_chat_to_list,
 * remove_chat_from_list) manage WhatsApp List/label categorisation only —
 * list metadata and chat membership — and `save_contact` writes only a
 * contact name in contact app-state. None of them touch message content.
 * Each handler does nothing but call `callDaemon(...)`, which can only invoke
 * the closed method set in ../common/ipcProtocol.ts. No tool accepts
 * parameters that could send, edit, delete, react to, or mark read a
 * WhatsApp message — those capabilities do not exist anywhere in this
 * codebase. The long-lived `subscribe` stream is a raw daemon-socket
 * protocol, not an MCP tool. See README.md. This invariant holds the same way
 * regardless of transport (stdio or http, below) — the transport only decides
 * how bytes reach this process, not what either side is allowed to ask of it.
 */
import crypto from "node:crypto";
import http from "node:http";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StdioServerTransport } from "@modelcontextprotocol/sdk/server/stdio.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { z } from "zod";
import { callDaemon } from "./daemonClient.js";
import { MCP_TRANSPORT, MCP_HTTP_PORT, MCP_HTTP_TOKEN } from "../common/paths.js";

function textResult(data: unknown) {
  return {
    content: [{ type: "text" as const, text: JSON.stringify(data, null, 2) }],
  };
}

function errorResult(err: unknown) {
  return {
    isError: true,
    content: [
      { type: "text" as const, text: err instanceof Error ? err.message : String(err) },
    ],
  };
}

function registerTools(server: McpServer): void {
  server.registerTool(
    "list_chats",
    {
      description:
        "List known WhatsApp chats/conversations (id, name, kind: 'dm' | 'group' | 'newsletter', whether it's a group, last message time). Read-only.",
      inputSchema: {
        limit: z
          .number()
          .int()
          .min(1)
          .max(500)
          .optional()
          .describe("Max number of chats to return (default 200)."),
        kind: z
          .enum(["all", "dm", "group", "newsletter"])
          .optional()
          .describe(
            "Filter chats by kind: 'dm' for 1:1 chats, 'group' for group chats, 'newsletter' for channels, or 'all' (default)."
          ),
        listId: z
          .string()
          .optional()
          .describe("Only return chats belonging to this WhatsApp List id (see list_lists)."),
      },
    },
    async ({ limit, kind, listId }) => {
      try {
        const chats = await callDaemon("list_chats", { limit, kind, listId });
        return textResult(chats);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "get_messages",
    {
      description:
        "Get stored messages from a specific chat, newest first, with pagination and optional date range. Read-only.",
      inputSchema: {
        chatId: z.string().describe("The WhatsApp chat id (e.g. '123456789@s.whatsapp.net' or '...@g.us')."),
        limit: z.number().int().min(1).max(500).optional().describe("Max messages to return (default 50)."),
        before: z
          .number()
          .int()
          .optional()
          .describe("Only return messages with a unix timestamp strictly before this value (for pagination)."),
        after: z
          .number()
          .int()
          .optional()
          .describe("Only return messages with a unix timestamp strictly after this value."),
        sinceDate: z.string().optional().describe("ISO date/time lower bound, inclusive."),
        untilDate: z.string().optional().describe("ISO date/time upper bound, inclusive."),
      },
    },
    async (args) => {
      try {
        const messages = await callDaemon("get_messages", args);
        return textResult(messages);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "search_messages",
    {
      description:
        "Full-text search across all stored messages, optionally filtered by chat and/or sender. Read-only.",
      inputSchema: {
        query: z.string().min(1).describe("Search text (full-text match over message content)."),
        chatId: z.string().optional().describe("Restrict results to this chat id."),
        sender: z
          .string()
          .optional()
          .describe("Restrict results to this sender (jid exact match, or substring of sender display name)."),
        limit: z.number().int().min(1).max(500).optional().describe("Max results to return (default 50)."),
      },
    },
    async (args) => {
      try {
        const results = await callDaemon("search_messages", args);
        return textResult(results);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "link_status",
    {
      description:
        "Report whether the daemon is currently paired/connected to WhatsApp, and whether a QR pairing is pending. Read-only.",
      inputSchema: {},
    },
    async () => {
      try {
        const status = await callDaemon("link_status", {});
        return textResult(status);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "sync_now",
    {
      description:
        "Trigger an on-demand local flush/checkpoint of the message store and report current chat/message counts. Does not contact WhatsApp on demand (the daemon maintains a persistent connection already); this only flushes buffered local writes. Read-only with respect to WhatsApp.",
      inputSchema: {},
    },
    async () => {
      try {
        const result = await callDaemon("sync_now", {});
        return textResult(result);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "list_lists",
    {
      description:
        "List WhatsApp chat Lists (custom lists and built-in list chips) mirrored from WhatsApp. Returns id, name, color (0-19), type (5 = custom list, 4 = predefined/business template, 0/null = legacy label, 1-3 etc. = built-in lists), orderIndex, isActive, isImmutable, predefinedId, and chatCount. Read-only.",
      inputSchema: {},
    },
    async () => {
      try {
        const lists = await callDaemon("list_lists", {});
        return textResult(lists);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "create_list",
    {
      description:
        "Create a custom WhatsApp List (like Family, Work, Neighbors) and sync it to your phone. Optionally add initial chats by id and pick a color (0-19). Writes only WhatsApp List/label metadata; never sends or edits messages.",
      inputSchema: {
        name: z.string().min(1).describe("Name of the new list."),
        color: z
          .number()
          .int()
          .min(0)
          .max(19)
          .optional()
          .describe("Color id from 0 to 19 (default 0)."),
        chatIds: z
          .array(z.string().min(1))
          .optional()
          .describe("Optional chat ids (from list_chats) to add to the new list immediately."),
      },
    },
    async (args) => {
      try {
        const list = await callDaemon("create_list", args);
        return textResult(list);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "update_list",
    {
      description:
        "Rename, recolor, and/or reorder an existing WhatsApp List. Writes only List/label metadata; never sends or edits messages.",
      inputSchema: {
        listId: z.string().min(1).describe("List id (from list_lists or create_list)."),
        name: z.string().min(1).optional().describe("New list name."),
        color: z
          .number()
          .int()
          .min(0)
          .max(19)
          .optional()
          .describe("New color id from 0 to 19."),
        orderIndex: z
          .number()
          .int()
          .min(0)
          .max(100000)
          .optional()
          .describe("New sort position (ascending orderIndex; lower appears first)."),
      },
    },
    async (args) => {
      try {
        const list = await callDaemon("update_list", args);
        return textResult(list);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "delete_list",
    {
      description:
        "Delete a custom WhatsApp List (and its chat memberships) from your account. Built-in/immutable lists cannot be deleted. Writes only List/label metadata; never deletes messages.",
      inputSchema: {
        listId: z.string().min(1).describe("List id to delete."),
      },
    },
    async ({ listId }) => {
      try {
        const result = await callDaemon("delete_list", { listId });
        return textResult(result);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "add_chat_to_list",
    {
      description:
        "Add an existing chat (1:1 chat or group) to a custom WhatsApp List. Get chat ids from list_chats and list ids from list_lists. Writes only List/label membership; never sends or edits messages.",
      inputSchema: {
        listId: z.string().min(1).describe("Target List id."),
        chatId: z.string().min(1).describe("Chat id to add (e.g. '...@lid', '...@s.whatsapp.net' or '...@g.us')."),
      },
    },
    async (args) => {
      try {
        const list = await callDaemon("add_chat_to_list", args);
        return textResult(list);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "remove_chat_from_list",
    {
      description:
        "Remove a chat from a custom WhatsApp List. Writes only List/label membership; never sends, edits, or deletes messages.",
      inputSchema: {
        listId: z.string().min(1).describe("List id."),
        chatId: z.string().min(1).describe("Chat id to remove."),
      },
    },
    async (args) => {
      try {
        const list = await callDaemon("remove_chat_from_list", args);
        return textResult(list);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "save_contact",
    {
      description:
        "Save or rename a 1:1 WhatsApp contact and sync the name via WhatsApp contact app-state (including the primary phone address book). Provide a phone-number JID, or pass phoneJid when starting from an @lid chat. Writes only contact name metadata; never sends or edits messages.",
      inputSchema: {
        chatId: z
          .string()
          .min(1)
          .describe("1:1 contact id from list_chats (...@lid or ...@s.whatsapp.net)."),
        name: z.string().min(1).max(256).describe("Display name to save for the contact."),
        phoneJid: z
          .string()
          .optional()
          .describe(
            "Phone-number JID (...@s.whatsapp.net) for a LID chat whose phone number is not yet linked locally. WhatsApp contact writes must be keyed by phone number."
          ),
      },
    },
    async (args) => {
      try {
        const saved = await callDaemon("save_contact", args);
        return textResult(saved);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "list_contacts",
    {
      description:
        "List mirrored WhatsApp contacts with resolved display name and linked phone/LID identifiers (jid, name, phoneJid, lidJid, jids). Read-only.",
      inputSchema: {},
    },
    async () => {
      try {
        const contacts = await callDaemon("list_contacts", {});
        return textResult(contacts);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "get_contact",
    {
      description:
        "Resolve one contact by any of its identifiers (...@lid or ...@s.whatsapp.net), returning name and linked identifiers. Read-only.",
      inputSchema: {
        jid: z.string().min(1).describe("A LID or phone-number JID of the contact."),
      },
    },
    async ({ jid }) => {
      try {
        const contact = await callDaemon("get_contact", { jid });
        return textResult(contact);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "list_groups",
    {
      description:
        "List locally mirrored WhatsApp group metadata (subject, description, owner, participants with admin flags, settings). Read-only and served from the local mirror; use get_group to fetch an unknown group from WhatsApp.",
      inputSchema: {},
    },
    async () => {
      try {
        const groups = await callDaemon("list_groups", {});
        return textResult(groups);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "get_group",
    {
      description:
        "Get metadata for one WhatsApp group (subject, participants, admins, settings). Returns the cached mirror if present, otherwise fetches read-only group metadata from WhatsApp when connected. Read-only.",
      inputSchema: {
        groupId: z.string().min(1).describe("Group JID (...@g.us)."),
      },
    },
    async ({ groupId }) => {
      try {
        const group = await callDaemon("get_group", { groupId });
        return textResult(group);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "get_message",
    {
      description:
        "Get one stored message by id, including kind and the structured content fallback for non-plain-text messages (media metadata/caption, poll, location, contact, reaction, etc.). Read-only; never downloads media or marks messages read.",
      inputSchema: {
        messageId: z.string().min(1).describe("WhatsApp message id."),
      },
    },
    async ({ messageId }) => {
      try {
        const message = await callDaemon("get_message", { messageId });
        return textResult(message);
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "poll_events",
    {
      description:
        "Cursor-based read-only catch-up for local services: return events for subscribed topics after `since` (exclusive) in global sequence order. Use the returned nextCursor on the next call. For push-style live delivery use the daemon Unix-socket `subscribe` protocol. Topic examples: 'lists', 'list:12', 'contacts', 'contact:<jid>', 'groups', 'group:<gid>', 'group:<gid>:messages', 'contact:<jid>:messages'. Read-only; never marks messages read.",
      inputSchema: {
        topics: z
          .array(z.string().min(1))
          .min(1)
          .max(200)
          .describe("Topics to poll (same syntax as the subscribe protocol)."),
        since: z
          .number()
          .int()
          .min(0)
          .describe("Return events with seq strictly greater than this cursor (0 = from start)."),
        limit: z
          .number()
          .int()
          .min(1)
          .max(500)
          .optional()
          .describe("Max events to return (default 100)."),
      },
    },
    async (args) => {
      try {
        const result = await callDaemon("poll_events", args);
        return textResult(result);
      } catch (err) {
        return errorResult(err);
      }
    }
  );
}

// Built fresh wherever a server instance is needed. The Streamable HTTP
// transport (see runHttp below) requires a new transport object per
// request in stateless mode, and pairing each with its own McpServer
// avoids one request's response ever being routed through another
// request's transport. Tool registration (and the SAFETY INVARIANT above)
// is identical regardless of transport.
function createServer(): McpServer {
  const server = new McpServer({
    name: "whatsapp-mcp",
    version: "0.1.0",
  });
  registerTools(server);
  return server;
}

function sendJsonRpcError(res: http.ServerResponse, status: number, code: number, message: string): void {
  res.writeHead(status, { "Content-Type": "application/json" }).end(
    JSON.stringify({ jsonrpc: "2.0", error: { code, message }, id: null })
  );
}

// This check is the *only* access control on the HTTP transport: unlike
// stdio (where the client is a local parent process that spawned us),
// anyone who can reach this port over the network can otherwise call
// list_chats/get_messages/search_messages and read the owner's entire
// WhatsApp message history. It must run before any request is handed to
// the MCP transport below.
function isAuthorized(req: http.IncomingMessage, token: string): boolean {
  const header = req.headers.authorization;
  if (typeof header !== "string" || !header.startsWith("Bearer ")) return false;
  const provided = Buffer.from(header.slice("Bearer ".length));
  const expected = Buffer.from(token);
  return provided.length === expected.length && crypto.timingSafeEqual(provided, expected);
}

async function handleHttpRequest(
  req: http.IncomingMessage,
  res: http.ServerResponse,
  token: string
): Promise<void> {
  if (!isAuthorized(req, token)) {
    sendJsonRpcError(res, 401, -32001, "Unauthorized: missing or invalid bearer token");
    return;
  }

  try {
    const transport = new StreamableHTTPServerTransport({
      // Stateless: no Mcp-Session-Id bookkeeping. Each HTTP request is one
      // self-contained JSON-RPC call/response, which is all these tools ever
      // need.
      sessionIdGenerator: undefined,
    });
    const server = createServer();
    await server.connect(transport);
    res.on("close", () => {
      void transport.close();
      void server.close();
    });
    await transport.handleRequest(req, res);
  } catch (err) {
    console.error("Error handling whatsapp-mcp HTTP request:", err);
    if (!res.headersSent) {
      sendJsonRpcError(res, 500, -32603, "Internal server error");
    }
  }
}

async function runHttp(): Promise<void> {
  // Fail fast: refuse to listen on a network port at all if there is no
  // token to protect it, rather than silently exposing read access to the
  // owner's WhatsApp message history. See isAuthorized() above and
  // MCP_HTTP_TOKEN in ../common/paths.ts.
  if (!MCP_HTTP_TOKEN) {
    throw new Error(
      "WHATSAPP_MCP_HTTP_TOKEN is required when WHATSAPP_MCP_TRANSPORT=http. Refusing to " +
        "start an unauthenticated network listener that can read WhatsApp message history."
    );
  }
  const token = MCP_HTTP_TOKEN;

  const httpServer = http.createServer((req, res) => {
    void handleHttpRequest(req, res, token);
  });

  await new Promise<void>((resolve) => {
    // Bind on all interfaces: this process is meant to run in its own
    // container, reached from a separate agent container. That's fine —
    // the bearer token is the auth boundary, and actual network exposure
    // is controlled by the docker run/compose port mapping, not by this
    // bind address (unlike the daemon's internal-only IPC port).
    httpServer.listen(MCP_HTTP_PORT, "0.0.0.0", resolve);
  });
  console.error(`whatsapp-mcp MCP server (http transport) listening on 0.0.0.0:${MCP_HTTP_PORT}`);
}

async function main(): Promise<void> {
  if (MCP_TRANSPORT === "http") {
    await runHttp();
    return;
  }
  const server = createServer();
  const transport = new StdioServerTransport();
  await server.connect(transport);
}

main().catch((err) => {
  console.error("whatsapp-mcp MCP server failed to start:", err);
  process.exit(1);
});
