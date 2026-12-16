/**
 * Thin client used by the MCP stdio shim to talk to the resident daemon
 * over the local Unix socket, auto-starting the daemon if it isn't already
 * running. This file only ever issues the closed IPC methods defined in
 * ../common/ipcProtocol.ts (read-only message/status methods, Lists metadata
 * CRUD, and contact-name saves) — see that file and ipcServer.ts for the
 * no-send invariant.
 */
import fs from "node:fs";
import net from "node:net";
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  DATA_DIR,
  SOCKET_PATH,
  TOKEN_PATH,
  DAEMON_LOG_PATH,
  REPO_ROOT,
  IPC_MODE,
  IPC_TCP_HOST,
  IPC_TCP_PORT,
} from "../common/paths.js";
import type { IpcMethod, IpcRequest, IpcResponse } from "../common/ipcProtocol.js";

const here = path.dirname(fileURLToPath(import.meta.url));

function connectToDaemon(): net.Socket {
  return IPC_MODE === "tcp"
    ? net.createConnection(IPC_TCP_PORT, IPC_TCP_HOST)
    : net.createConnection(SOCKET_PATH);
}

function readToken(): string | null {
  // In "tcp" mode the daemon is a separate container/host — its token file
  // isn't on this filesystem, so the token must be injected via env
  // (set as the MCP server's `env` when registering this shim).
  if (process.env.WHATSAPP_MCP_DAEMON_TOKEN) {
    return process.env.WHATSAPP_MCP_DAEMON_TOKEN;
  }
  try {
    return fs.readFileSync(TOKEN_PATH, "utf8").trim();
  } catch {
    return null;
  }
}

async function daemonIsAlive(): Promise<boolean> {
  if (IPC_MODE === "unix" && !fs.existsSync(SOCKET_PATH)) return false;
  return new Promise((resolve) => {
    const sock = connectToDaemon();
    sock.once("connect", () => {
      sock.end();
      resolve(true);
    });
    sock.once("error", () => resolve(false));
    setTimeout(() => {
      sock.destroy();
      resolve(false);
    }, 500);
  });
}

function spawnDaemon(): void {
  fs.mkdirSync(DATA_DIR, { recursive: true, mode: 0o700 });
  const daemonEntry = path.resolve(here, "..", "daemon", "index.js");
  const logFd = fs.openSync(DAEMON_LOG_PATH, "a", 0o600);
  const child = spawn(process.execPath, [daemonEntry], {
    cwd: REPO_ROOT,
    detached: true,
    stdio: ["ignore", logFd, logFd],
  });
  child.unref();
}

async function waitForDaemon(timeoutMs: number): Promise<boolean> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    if (await daemonIsAlive()) return true;
    await new Promise((r) => setTimeout(r, 300));
  }
  return false;
}

export async function ensureDaemonRunning(): Promise<void> {
  if (await daemonIsAlive()) return;

  if (IPC_MODE === "tcp") {
    // The daemon lives in another container/host; we cannot spawn it here.
    throw new Error(
      `Cannot reach whatsapp-mcp daemon at tcp://${IPC_TCP_HOST}:${IPC_TCP_PORT}. ` +
        "It runs in a separate container in this deployment mode — start it there, " +
        "or check WHATSAPP_MCP_DAEMON_HOST/PORT."
    );
  }

  spawnDaemon();
  const ok = await waitForDaemon(15_000);
  if (!ok) {
    throw new Error(
      "Timed out waiting for whatsapp-mcp daemon to start. Check data/daemon.log."
    );
  }
}

export async function callDaemon<T = unknown>(
  method: IpcMethod,
  params: Record<string, unknown> = {}
): Promise<T> {
  await ensureDaemonRunning();
  const token = readToken();
  if (!token) {
    throw new Error("Daemon has no auth token yet (data/daemon.token missing). Try again shortly.");
  }

  return new Promise<T>((resolve, reject) => {
    const sock = connectToDaemon();
    const id = crypto.randomUUID();
    let buffer = "";

    const timer = setTimeout(() => {
      sock.destroy();
      reject(new Error("Timed out waiting for daemon response"));
    }, 10_000);

    sock.on("connect", () => {
      const req: IpcRequest = { id, token, method, params };
      sock.write(JSON.stringify(req) + "\n");
    });

    sock.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      const idx = buffer.indexOf("\n");
      if (idx === -1) return;
      const line = buffer.slice(0, idx);
      clearTimeout(timer);
      sock.end();
      try {
        const res: IpcResponse = JSON.parse(line);
        if (res.id !== id) {
          reject(new Error("Mismatched response id from daemon"));
        } else if (res.ok) {
          resolve(res.result as T);
        } else {
          reject(new Error(res.error));
        }
      } catch (err) {
        reject(err instanceof Error ? err : new Error(String(err)));
      }
    });

    sock.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
  });
}
