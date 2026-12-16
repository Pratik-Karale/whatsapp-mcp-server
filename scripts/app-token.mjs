#!/usr/bin/env node
// Manage read-only app tokens for local subscription services.
// Usage:
//   npm run app-token -- create --label my-service --scopes lists:read,contacts:read,groups:read,messages:read [--topics 'group:*,list:12']
//   npm run app-token -- list
//   npm run app-token -- revoke --id 3
//
// The raw token is printed once on create and only its SHA-256 hash is stored
// in data/messages.db (app_tokens table). Requires `npm run build` first.
import crypto from "node:crypto";
import { createAppToken, listAppTokens, revokeAppToken } from "../dist/daemon/db.js";
import { ALL_SCOPES } from "../dist/common/topics.js";

function usage() {
  console.error(`Usage:
  app-token create --label <name> --scopes <scope,scope,...> [--topics <pattern,pattern,...>]
  app-token list
  app-token revoke --id <numeric id>

Scopes: ${ALL_SCOPES.join(", ")}
Topic patterns are exact topics or glob patterns using '*' (e.g. 'group:*', 'list:12', 'group:*:messages').`);
}

function argValue(args, name) {
  const idx = args.indexOf(name);
  if (idx === -1) return null;
  const value = args[idx + 1];
  if (!value || value.startsWith("--")) throw new Error(`${name} requires a value`);
  return value;
}

function splitCsv(raw) {
  if (!raw) return [];
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
}

function main() {
  const [command, ...args] = process.argv.slice(2);
  if (!command || command === "help" || command === "--help") {
    usage();
    process.exit(command ? 0 : 2);
  }

  if (command === "create") {
    const label = argValue(args, "--label");
    const scopes = splitCsv(argValue(args, "--scopes"));
    const topicsRaw = argValue(args, "--topics");
    const allowedTopics = topicsRaw == null ? null : splitCsv(topicsRaw);
    if (!label) throw new Error("--label is required");
    const token = crypto.randomBytes(32).toString("hex");
    const tokenHash = crypto.createHash("sha256").update(token).digest("hex");
    const record = createAppToken({ label, scopes, allowedTopics, tokenHash });
    console.log(JSON.stringify({ token, ...record }, null, 2));
    console.error("Store this token now; only its hash is saved. It will not be shown again.");
    return;
  }

  if (command === "list") {
    console.log(JSON.stringify(listAppTokens(), null, 2));
    return;
  }

  if (command === "revoke") {
    const idRaw = argValue(args, "--id");
    const id = Number(idRaw);
    if (!Number.isInteger(id) || id <= 0) throw new Error("--id must be a positive integer");
    const revoked = revokeAppToken(id);
    console.log(JSON.stringify({ id, revoked }));
    if (!revoked) process.exitCode = 1;
    return;
  }

  usage();
  throw new Error(`Unknown command: ${command}`);
}

try {
  main();
} catch (err) {
  console.error(err instanceof Error ? err.message : String(err));
  usage();
  process.exit(1);
}
