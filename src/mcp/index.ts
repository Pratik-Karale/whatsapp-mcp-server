/**
 * MCP server — slim AI-facing surface (4 tools).
 *
 * SAFETY INVARIANT: list_chats, get_messages, and search_messages are
 * read-only; they query the local SQLite mirror and never mark messages read
 * or send receipts. `lists` with action="list" is read-only; create/update/
 * delete/add_chat/remove_chat write only WhatsApp List/label metadata and chat
 * membership. No MCP tool can send, edit, delete, react to, or mark read a
 * message. The daemon retains a larger closed IPC API for local services
 * (contacts/groups/message-by-id/poll_events/subscribe/save_contact), but
 * those methods are intentionally not registered as MCP tools to keep the
 * model-facing context small. `subscribe` is raw daemon-socket IPC; use
 * scripts/whatsapp-watch.mjs for project automations. Each handler only calls
 * callDaemon(...), whose method set is closed in ../common/ipcProtocol.ts.
 * See README.md. Works the same over stdio or HTTP transport below.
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
      description: "List chats. Read-only.",
      inputSchema: {
        limit: z.number().int().min(1).max(500).optional().describe("Default 200."),
        kind: z.enum(["all", "dm", "group", "newsletter"]).optional(),
        listId: z.string().optional().describe("List id from lists action=list."),
      },
    },
    async (args) => {
      try {
        return textResult(await callDaemon("list_chats", args));
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "get_messages",
    {
      description: "Read stored messages from a chat, newest first. Read-only.",
      inputSchema: {
        chatId: z.string(),
        limit: z.number().int().min(1).max(500).optional().describe("Default 50."),
        before: z.number().int().optional().describe("Unix seconds, exclusive."),
        after: z.number().int().optional().describe("Unix seconds, exclusive."),
        sinceDate: z.string().optional().describe("ISO date/time, inclusive."),
        untilDate: z.string().optional().describe("ISO date/time, inclusive."),
      },
    },
    async (args) => {
      try {
        return textResult(await callDaemon("get_messages", args));
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "search_messages",
    {
      description: "Full-text search stored messages. Read-only.",
      inputSchema: {
        query: z.string().min(1),
        chatId: z.string().optional(),
        sender: z.string().optional().describe("JID or display-name substring."),
        limit: z.number().int().min(1).max(500).optional().describe("Default 50."),
      },
    },
    async (args) => {
      try {
        return textResult(await callDaemon("search_messages", args));
      } catch (err) {
        return errorResult(err);
      }
    }
  );

  server.registerTool(
    "lists",
    {
      description:
        "Read or modify WhatsApp Lists. action=list is read-only; create/update/delete/add_chat/remove_chat change only list metadata/membership, never messages.",
      inputSchema: {
        action: z.enum(["list", "create", "update", "delete", "add_chat", "remove_chat"]),
        listId: z.string().optional().describe("Required except list/create."),
        name: z.string().optional().describe("List name for create/update."),
        color: z.number().int().min(0).max(19).optional(),
        orderIndex: z.number().int().min(0).max(100000).optional(),
        chatIds: z.array(z.string().min(1)).optional().describe("Initial chat ids for create."),
        chatId: z.string().optional().describe("Chat id for add_chat/remove_chat."),
      },
    },
    async ({ action, listId, name, color, orderIndex, chatIds, chatId }) => {
      try {
        switch (action) {
          case "list":
            return textResult(await callDaemon("list_lists", {}));
          case "create":
            return textResult(await callDaemon("create_list", { name, color, chatIds }));
          case "update":
            return textResult(await callDaemon("update_list", { listId, name, color, orderIndex }));
          case "delete":
            return textResult(await callDaemon("delete_list", { listId }));
          case "add_chat":
            return textResult(await callDaemon("add_chat_to_list", { listId, chatId }));
          case "remove_chat":
            return textResult(await callDaemon("remove_chat_from_list", { listId, chatId }));
        }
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
