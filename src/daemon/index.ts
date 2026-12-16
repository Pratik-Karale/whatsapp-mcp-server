import fs from "node:fs";
import { DATA_DIR, DAEMON_PID_PATH } from "../common/paths.js";
import { pruneStateLog } from "./db.js";
import { WhatsAppClient } from "./whatsapp.js";
import { startIpcServer } from "./ipcServer.js";

function stateLogLimit(): number {
  const raw = Number(process.env.WHATSAPP_MCP_EVENT_LOG_LIMIT ?? 20000);
  return Number.isFinite(raw) ? Math.max(100, Math.floor(raw)) : 20000;
}

async function main(): Promise<void> {
  fs.mkdirSync(DATA_DIR, { recursive: true });
  fs.writeFileSync(DAEMON_PID_PATH, String(process.pid));

  // Bound only the entity change_log. Message history (messages table) is
  // never pruned here and remains replayable via messages.local_seq.
  pruneStateLog(stateLogLimit());
  const pruneTimer = setInterval(() => {
    try {
      pruneStateLog(stateLogLimit());
    } catch {
      /* pruning is best-effort */
    }
  }, 6 * 60 * 60 * 1000);
  pruneTimer.unref?.();

  const wa = new WhatsAppClient();
  startIpcServer(wa);
  await wa.start();

  console.log(
    "whatsapp-mcp daemon running (read-only messages; Lists sync/CRUD enabled). IPC socket + WhatsApp connection active."
  );
}

process.on("SIGINT", () => process.exit(0));
process.on("SIGTERM", () => process.exit(0));

main().catch((err) => {
  console.error("Daemon failed to start:", err);
  process.exit(1);
});
