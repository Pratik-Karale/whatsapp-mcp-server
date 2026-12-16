#!/usr/bin/env node
// Persistent local watcher for read-only WhatsApp events.
//
// Connects to the daemon Unix socket, sends the read-only `subscribe` request,
// persists its cursor for downtime catch-up, and handles each `event` frame
// either by appending a markdown summary to an output file or by invoking a
// local handler script with the event JSON on stdin.
//
// This process is intentionally independent of any AI/MCP session so events
// can be handled while no agent session is active. Logs contain only aggregate
// counts/codes, never topics, chat ids, names, tokens, or message content.
import fs from "node:fs";
import net from "node:net";
import path from "node:path";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, "..");
const defaultSocket = process.env.WHATSAPP_MCP_DATA_DIR
  ? path.join(path.resolve(process.env.WHATSAPP_MCP_DATA_DIR), "daemon.sock")
  : path.join(repoRoot, "data", "daemon.sock");

function usage() {
  process.stdout.write(`Usage: whatsapp-watch.mjs --topics <topic,topic,...> [options]

Required:
  --topics <csv>         Subscription topics (e.g. group:<gid>:messages)
                         or WHATSAPP_WATCH_TOPICS.
  --token-file <path>    File containing a read-only app token (raw token or
                         app-token JSON), or WHATSAPP_WATCH_TOKEN env var.

Options:
  --socket <path>        Daemon Unix socket (default: repo data/daemon.sock or
                         WHATSAPP_WATCH_SOCKET).
  --state-file <path>    Cursor state file (default: .whatsapp-watch-state.json
                         or WHATSAPP_WATCH_STATE_FILE).
  --output <path>        Markdown output when no handler (default:
                         whatsapp-events.md or WHATSAPP_WATCH_OUTPUT).
  --handler <path>       Run this script for each event with event JSON on
                         stdin instead of the default markdown output
                         (WHATSAPP_WATCH_HANDLER). .js/.mjs/.cjs runs with node;
                         other executables run directly (never via a shell).
  --from <seq>           Initial cursor when no state file exists yet
                         (WHATSAPP_WATCH_FROM). Default: start from current
                         sequence (no historical replay).
  --once                 Exit after the first caught_up frame (backlog catch-up
                         / testing).
  --help                 Show this help.

Environment:
  WHATSAPP_WATCH_TOPICS, WHATSAPP_WATCH_TOKEN_FILE, WHATSAPP_WATCH_TOKEN,
  WHATSAPP_WATCH_SOCKET, WHATSAPP_WATCH_STATE_FILE, WHATSAPP_WATCH_OUTPUT,
  WHATSAPP_WATCH_HANDLER, WHATSAPP_WATCH_FROM,
  WHATSAPP_WATCH_HANDLER_TIMEOUT_MS (default 30000).

Event handler contract: receives {seq, kind, eventType, topics, ts, data} as
JSON on stdin, runs with the current working directory, and must exit 0. The
cursor is saved only after a successful exit, so delivery is at-least-once;
make handlers idempotent (dedupe by seq / data.messageId). Treat message
content as untrusted input; never execute it as shell commands.
`);
}

function parseArgs(argv) {
  const opts = {
    topics: process.env.WHATSAPP_WATCH_TOPICS ?? "",
    tokenFile: process.env.WHATSAPP_WATCH_TOKEN_FILE ?? "",
    socket: process.env.WHATSAPP_WATCH_SOCKET ?? defaultSocket,
    stateFile: process.env.WHATSAPP_WATCH_STATE_FILE ?? ".whatsapp-watch-state.json",
    output: process.env.WHATSAPP_WATCH_OUTPUT ?? "whatsapp-events.md",
    handler: process.env.WHATSAPP_WATCH_HANDLER ?? "",
    from: process.env.WHATSAPP_WATCH_FROM ?? "",
    once: false,
    help: false,
  };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    const eq = arg.indexOf("=");
    const flag = eq >= 0 ? arg.slice(0, eq) : arg;
    const inline = eq >= 0 ? arg.slice(eq + 1) : null;
    const take = () => {
      if (inline !== null) {
        if (!inline) throw new Error(`${flag} requires a value`);
        return inline;
      }
      const value = argv[++i];
      if (value === undefined || value.startsWith("--")) {
        throw new Error(`${flag} requires a value`);
      }
      return value;
    };
    switch (flag) {
      case "--topics":
        opts.topics = take();
        break;
      case "--token-file":
        opts.tokenFile = take();
        break;
      case "--socket":
        opts.socket = take();
        break;
      case "--state-file":
        opts.stateFile = take();
        break;
      case "--output":
        opts.output = take();
        break;
      case "--handler":
        opts.handler = take();
        break;
      case "--from":
        opts.from = take();
        break;
      case "--once":
        opts.once = true;
        break;
      case "--help":
      case "-h":
        opts.help = true;
        break;
      default:
        throw new Error(`Unknown option: ${flag}`);
    }
  }
  return opts;
}

function readToken(opts) {
  if (opts.tokenFile) {
    const raw = fs.readFileSync(path.resolve(opts.tokenFile), "utf8").trim();
    if (!raw) throw new Error("Token file is empty");
    try {
      const parsed = JSON.parse(raw);
      if (parsed && typeof parsed.token === "string" && parsed.token.trim()) {
        return parsed.token.trim();
      }
    } catch {
      /* raw token file */
    }
    return raw;
  }
  const envToken = process.env.WHATSAPP_WATCH_TOKEN;
  if (envToken && envToken.trim()) return envToken.trim();
  throw new Error("Provide --token-file / WHATSAPP_WATCH_TOKEN_FILE or WHATSAPP_WATCH_TOKEN");
}

function readCursor(stateFile, fromRaw) {
  if (fs.existsSync(stateFile)) {
    let parsed;
    try {
      parsed = JSON.parse(fs.readFileSync(stateFile, "utf8"));
    } catch {
      throw new Error("State file is not valid JSON");
    }
    if (Number.isInteger(parsed?.cursor) && parsed.cursor >= 0) return parsed.cursor;
    throw new Error("State file does not contain a valid cursor");
  }
  if (fromRaw !== "" && fromRaw != null) {
    const cursor = Number(fromRaw);
    if (!Number.isInteger(cursor) || cursor < 0) {
      throw new Error("--from must be a non-negative integer");
    }
    return cursor;
  }
  return null;
}

function saveCursor(stateFile, cursor) {
  const dir = path.dirname(stateFile);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = `${stateFile}.tmp-${process.pid}`;
  fs.writeFileSync(
    tmp,
    JSON.stringify({ cursor, updatedAt: new Date().toISOString() }, null, 2) + "\n",
    { mode: 0o600 }
  );
  fs.renameSync(tmp, stateFile);
  try {
    fs.chmodSync(stateFile, 0o600);
  } catch {
    /* best effort */
  }
}

function oneLine(value, maxLength) {
  return String(value ?? "")
    .replace(/[\r\n\t]+/g, " ")
    .replace(/\s+/g, " ")
    .trim()
    .slice(0, maxLength);
}

function quoted(value, maxLength) {
  return JSON.stringify(oneLine(value, maxLength));
}

function formatEvent(event) {
  const data = event.data && typeof event.data === "object" ? event.data : {};
  const unixSeconds =
    typeof data.timestamp === "number"
      ? data.timestamp
      : typeof event.ts === "number"
        ? Math.floor(event.ts / 1000)
        : Math.floor(Date.now() / 1000);
  const when = new Date(unixSeconds * 1000).toISOString();
  const fields = [];
  const chat = data.chatName ?? data.chatId;
  if (chat != null && String(chat).trim()) fields.push(`chat=${quoted(chat, 160)}`);
  const sender = data.senderName ?? data.sender;
  if (sender != null && String(sender).trim()) fields.push(`from=${quoted(sender, 160)}`);
  if (data.kind != null && String(data.kind).trim()) fields.push(`kind=${quoted(data.kind, 32)}`);
  if (typeof data.preview === "string" && data.preview.trim()) {
    fields.push(`preview=${quoted(data.preview, 500)}`);
  } else if (fields.length === 0 && Object.keys(data).length > 0) {
    fields.push(`data=${quoted(JSON.stringify(data).slice(0, 300), 320)}`);
  }
  return `- ${when} seq=${event.seq ?? "?"} ${oneLine(event.eventType ?? event.kind ?? "event", 64)}${fields.length ? " " + fields.join(" ") : ""}\n`;
}

function writeOutputLine(outputPath, line) {
  try {
    const resolved = path.resolve(outputPath);
    fs.mkdirSync(path.dirname(resolved), { recursive: true });
    fs.appendFileSync(resolved, line, { mode: 0o600 });
  } catch {
    throw new Error("output_write_failed");
  }
}

function runHandler(handlerPath, event, timeoutMs) {
  return new Promise((resolve, reject) => {
    const resolved = path.resolve(handlerPath);
    const nodeScript = /\.(?:[cm]?js)$/i.test(resolved);
    const command = nodeScript ? process.execPath : resolved;
    const args = nodeScript ? [resolved] : [];
    const { WHATSAPP_WATCH_TOKEN: _token, ...handlerEnv } = process.env;
    let child;
    try {
      child = spawn(command, args, {
        cwd: process.cwd(),
        env: {
          ...handlerEnv,
          WHATSAPP_WATCH_EVENT_SEQ: String(event.seq ?? ""),
          WHATSAPP_WATCH_EVENT_TYPE: String(event.eventType ?? ""),
        },
        stdio: ["pipe", "ignore", "pipe"],
      });
    } catch {
      reject(new Error("handler_spawn_failed"));
      return;
    }
    let settled = false;
    const finish = (fn, value) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      fn(value);
    };
    const timer = setTimeout(() => {
      try {
        child.kill("SIGKILL");
      } catch {
        /* ignore */
      }
      finish(reject, new Error("handler_timeout"));
    }, timeoutMs);
    timer.unref?.();
    // Drain/discard handler stderr so message content printed by a handler
    // cannot leak into the service journal.
    child.stderr.on("data", () => {});
    child.on("error", () => finish(reject, new Error("handler_spawn_failed")));
    child.on("close", (code, signal) => {
      if (code === 0) finish(resolve);
      else finish(reject, new Error(`handler_exit_${code ?? signal ?? "unknown"}`));
    });
    child.stdin.on("error", () => {});
    child.stdin.end(JSON.stringify(event) + "\n");
  });
}

function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (opts.help) {
    usage();
    return;
  }
  const topics = opts.topics
    .split(",")
    .map((t) => t.trim())
    .filter(Boolean);
  if (!topics.length) {
    throw new Error("Provide --topics / WHATSAPP_WATCH_TOPICS (comma-separated)");
  }
  const token = readToken(opts);
  const stateFile = path.resolve(opts.stateFile);
  let cursor = readCursor(stateFile, opts.from);
  const handlerTimeoutRaw = Number(process.env.WHATSAPP_WATCH_HANDLER_TIMEOUT_MS ?? 30000);
  const handlerTimeoutMs =
    Number.isFinite(handlerTimeoutRaw) && handlerTimeoutRaw >= 1000
      ? Math.floor(handlerTimeoutRaw)
      : 30000;

  let socket = null;
  let stopped = false;
  let shuttingDown = false;
  let reconnectTimer = null;
  let reconnectDelay = 1000;
  let processed = 0;
  let processing = Promise.resolve();

  const log = (fields) => {
    process.stdout.write(JSON.stringify({ ts: new Date().toISOString(), ...fields }) + "\n");
  };

  const shutdown = (code) => {
    if (shuttingDown) return;
    shuttingDown = true;
    stopped = true;
    if (reconnectTimer) {
      clearTimeout(reconnectTimer);
      reconnectTimer = null;
    }
    if (socket && !socket.destroyed) socket.destroy();
    process.exitCode = code;
  };

  process.on("SIGINT", () => shutdown(0));
  process.on("SIGTERM", () => shutdown(0));

  const handleFrame = async (frame) => {
    if (!frame || typeof frame !== "object") return;

    // Subscribe acknowledgement (RPC-style response with id + ok).
    if (!("type" in frame) && "ok" in frame) {
      if (frame.ok === false) {
        const error = typeof frame.error === "string" ? frame.error : "";
        const reason = error === "unauthorized"
          ? "unauthorized"
          : error.startsWith("forbidden")
            ? "forbidden"
            : "subscribe_rejected";
        throw new Error(reason);
      }
      log({ msg: "subscribed", topics: topics.length, since: cursor });
      return;
    }

    if (frame.type === "snapshot") return;

    if (frame.type === "event") {
      if (typeof frame.seq === "number" && cursor !== null && frame.seq <= cursor) return;
      if (opts.handler) {
        await runHandler(opts.handler, frame, handlerTimeoutMs);
      } else {
        writeOutputLine(opts.output, formatEvent(frame));
      }
      processed++;
      if (typeof frame.seq === "number" && (cursor === null || frame.seq > cursor)) {
        cursor = frame.seq;
        saveCursor(stateFile, cursor);
      }
      return;
    }

    if (frame.type === "caught_up") {
      const next = typeof frame.cursor === "number" ? frame.cursor : frame.seq;
      if (typeof next === "number") {
        // Also accepts a lower cursor if the daemon database was reset.
        cursor = next;
        saveCursor(stateFile, cursor);
      }
      reconnectDelay = 1000;
      log({ msg: "caught_up", cursor, processed });
      if (opts.once) shutdown(0);
      return;
    }

    if (frame.type === "error") {
      throw new Error(frame.error === "slow_consumer" ? "slow_consumer" : "stream_error");
    }
  };

  const connect = () => {
    if (stopped) return;
    log({ msg: "connecting", topics: topics.length, since: cursor });
    const current = net.createConnection(opts.socket);
    socket = current;
    let buffer = "";

    current.setEncoding("utf8");
    current.on("connect", () => {
      const params = { topics };
      if (cursor !== null) params.since = cursor;
      current.write(
        JSON.stringify({
          id: `watch-${process.pid}`,
          token,
          method: "subscribe",
          params,
        }) + "\n"
      );
    });

    current.on("data", (chunk) => {
      buffer += chunk;
      if (buffer.length > 5_000_000) {
        buffer = "";
        current.destroy();
        return;
      }
      let idx;
      while ((idx = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 1);
        if (!line.trim()) continue;
        let frame;
        try {
          frame = JSON.parse(line);
        } catch {
          continue;
        }
        processing = processing.then(() => handleFrame(frame)).catch((err) => {
          log({ msg: "stopped", reason: err instanceof Error ? err.message : "error" });
          shutdown(1);
        });
      }
    });

    current.on("error", () => {
      /* close event follows; details stay out of logs */
    });

    current.on("close", () => {
      if (socket === current) socket = null;
      if (stopped) return;
      log({ msg: "disconnected", retryMs: reconnectDelay });
      reconnectTimer = setTimeout(() => {
        reconnectTimer = null;
        reconnectDelay = Math.min(reconnectDelay * 2, 30000);
        connect();
      }, reconnectDelay);
    });
  };

  connect();
}

try {
  main();
} catch (err) {
  process.stderr.write(`${err instanceof Error ? err.message : String(err)}\n`);
  process.exit(1);
}
