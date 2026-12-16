#!/usr/bin/env node
// Idempotent patches for the exact pinned baileys@6.7.24 build.
//
// 1. Utils/chat-utils.js: emit full label fields (type, orderIndex, isActive,
//    isImmutable), because WhatsApp's personal "Lists" live in label app-state.
// 2. Socket/messages-recv.js: catch a rejected retry-mutex promise. Baileys
//    fires it without awaiting/catching; a transient `bad-request` from the
//    placeholder-resend request would otherwise crash the whole daemon as an
//    unhandled rejection and restart the WhatsApp session. The catch only logs
//    at debug level and does not add any new protocol capability.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const baileysRoot = path.join(root, "node_modules", "baileys", "lib");

if (!fs.existsSync(baileysRoot)) {
  console.warn(`patch-baileys: ${baileysRoot} not found; skipping`);
  process.exit(0);
}

function patchLabelFields() {
  const target = path.join(baileysRoot, "Utils", "chat-utils.js");
  const marker = "/* whatsapp-mcp: full label fields */";
  let source = fs.readFileSync(target, "utf8");
  if (source.includes(marker)) return false;

  const oldBlock = `    else if (action?.labelEditAction) {
        const { name, color, deleted, predefinedId } = action.labelEditAction;
        ev.emit('labels.edit', {
            id: id,
            name: name,
            color: color,
            deleted: deleted,
            predefinedId: predefinedId ? String(predefinedId) : undefined
        });
    }`;

  const newBlock = `    else if (action?.labelEditAction) {
        ${marker}
        const { name, color, deleted, predefinedId, orderIndex, isActive, type, isImmutable } = action.labelEditAction;
        ev.emit('labels.edit', {
            id: id,
            name: name,
            color: color,
            deleted: deleted,
            predefinedId: predefinedId ? String(predefinedId) : undefined,
            orderIndex: orderIndex ?? undefined,
            isActive: isActive ?? undefined,
            type: type ?? undefined,
            isImmutable: isImmutable ?? undefined
        });
    }`;

  if (!source.includes(oldBlock)) {
    throw new Error(
      "patch-baileys: expected labelEditAction block not found. " +
        "baileys must stay pinned to 6.7.24 or scripts/patch-baileys.mjs must be updated."
    );
  }
  source = source.replace(oldBlock, newBlock);
  fs.writeFileSync(target, source);
  return true;
}

function patchRetryMutexCatch() {
  const target = path.join(baileysRoot, "Socket", "messages-recv.js");
  const marker = "/* whatsapp-mcp: catch retry mutex rejection */";
  let source = fs.readFileSync(target, "utf8");
  if (source.includes(marker)) return false;

  const oldBlock = `                        retryMutex.mutex(async () => {
                            if (ws.isOpen) {
                                if (getBinaryNodeChild(node, 'unavailable')) {
                                    return;
                                }
                                const encNode = getBinaryNodeChild(node, 'enc');
                                await sendRetryRequest(node, !encNode);
                                if (retryRequestDelayMs) {
                                    await delay(retryRequestDelayMs);
                                }
                            }
                            else {
                                logger.debug({ node }, 'connection closed, ignoring retry req');
                            }
                        });`;

  const newBlock = `                        retryMutex.mutex(async () => {
                            if (ws.isOpen) {
                                if (getBinaryNodeChild(node, 'unavailable')) {
                                    return;
                                }
                                const encNode = getBinaryNodeChild(node, 'enc');
                                await sendRetryRequest(node, !encNode);
                                if (retryRequestDelayMs) {
                                    await delay(retryRequestDelayMs);
                                }
                            }
                            else {
                                logger.debug({ node }, 'connection closed, ignoring retry req');
                            }
                        }).catch((err) => {
                            ${marker}
                            logger.debug({ err: err?.message }, 'retry request failed (ignored)');
                        });`;

  if (!source.includes(oldBlock)) {
    throw new Error(
      "patch-baileys: expected retryMutex block not found. " +
        "baileys must stay pinned to 6.7.24 or scripts/patch-baileys.mjs must be updated."
    );
  }
  source = source.replace(oldBlock, newBlock);
  fs.writeFileSync(target, source);
  return true;
}

const changed = [patchLabelFields(), patchRetryMutexCatch()].filter(Boolean).length;
if (changed) console.log(`patch-baileys: applied ${changed} patch(es)`);
