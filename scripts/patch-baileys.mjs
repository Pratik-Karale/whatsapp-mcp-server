#!/usr/bin/env node
// Baileys 6.7.24 emits `labels.edit` with only name/color/deleted/predefinedId,
// dropping the other LabelEditAction fields (type, orderIndex, isActive,
// isImmutable). WhatsApp's personal "Lists" are stored in the same label
// app-state entries and rely on those fields, so extend the emitted payload.
// The patch is idempotent and tied to the exact pinned baileys version.
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const target = path.join(root, "node_modules", "baileys", "lib", "Utils", "chat-utils.js");
const marker = "/* whatsapp-mcp: full label fields */";

if (!fs.existsSync(target)) {
  console.warn(`patch-baileys: ${target} not found; skipping`);
  process.exit(0);
}

let source = fs.readFileSync(target, "utf8");
if (source.includes(marker)) {
  process.exit(0);
}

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
console.log("patch-baileys: applied full label fields patch");
