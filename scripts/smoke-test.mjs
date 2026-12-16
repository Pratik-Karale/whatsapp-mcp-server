#!/usr/bin/env node
// Rudimentary isolated smoke test for structured parsing, read-only subscriptions,
// downtime catch-up, polling, and app-token scopes.
//
// Runs entirely against a temporary data dir via WHATSAPP_MCP_DATA_DIR and a
// fake WhatsAppClient; it never touches data/messages.db or WhatsApp.
import assert from "node:assert/strict";
import fs from "node:fs";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import crypto from "node:crypto";
import { spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const root = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const tmpDir = fs.mkdtempSync(path.join(os.tmpdir(), "whatsapp-mcp-smoke-"));
process.env.WHATSAPP_MCP_DATA_DIR = tmpDir;
process.env.WHATSAPP_MCP_IPC_MODE = "unix";

const { proto } = await import("baileys");
const { parseMessage } = await import("../dist/daemon/messageParser.js");
const db = await import("../dist/daemon/db.js");
const { startIpcServer } = await import("../dist/daemon/ipcServer.js");
const { SOCKET_PATH, TOKEN_PATH } = await import("../dist/common/paths.js");

const GROUP_ID = "120363000000000001@g.us";
const LIST_ID = "50";
const LID = "111@lid";
const PHONE = "919999999991@s.whatsapp.net";

const sha256 = (s) => crypto.createHash("sha256").update(s).digest("hex");

// ---------------------------------------------------------------- parser ---
function testParser() {
  const base = (message) => ({ key: { remoteJid: GROUP_ID, id: "x" }, message });
  let p = parseMessage(base({ conversation: "hello world" }));
  assert.deepEqual(p, { kind: "text", preview: "hello world", content: null });

  p = parseMessage(base({ imageMessage: { caption: "look", mimetype: "image/jpeg", fileLength: 12, width: 10, height: 20 } }));
  assert.equal(p.kind, "image");
  assert.equal(p.preview, "look");
  assert.equal(p.content.mimetype, "image/jpeg");
  assert.equal(p.content.hasMedia, true);

  p = parseMessage(base({ imageMessage: { mimetype: "image/png" } }));
  assert.equal(p.preview, "[image]");
  assert.equal(p.content.caption, null);

  p = parseMessage(base({ documentMessage: { fileName: "a.pdf", mimetype: "application/pdf" } }));
  assert.equal(p.kind, "document");
  assert.equal(p.preview, "[document: a.pdf]");

  p = parseMessage(base({ audioMessage: { ptt: true, seconds: 4 } }));
  assert.equal(p.kind, "audio");
  assert.equal(p.preview, "[voice message]");
  assert.equal(p.content.ptt, true);

  p = parseMessage(base({ pollCreationMessageV3: { name: "Lunch?", options: [{ optionName: "Yes" }, { optionName: "No" }], selectableOptionsCount: 1 } }));
  assert.equal(p.kind, "poll");
  assert.equal(p.preview, "[poll: Lunch?]");
  assert.deepEqual(p.content.options, ["Yes", "No"]);

  p = parseMessage(base({ locationMessage: { degreesLatitude: 1.5, degreesLongitude: 2.5, name: "Home" } }));
  assert.equal(p.kind, "location");
  assert.equal(p.preview, "[location: Home]");
  assert.equal(p.content.latitude, 1.5);

  p = parseMessage(base({ contactMessage: { displayName: "Bob", vcard: "BEGIN:VCARD" } }));
  assert.equal(p.kind, "contact");
  assert.equal(p.preview, "[contact: Bob]");
  assert.equal(p.content.vcard, "BEGIN:VCARD");

  p = parseMessage(base({ reactionMessage: { text: "👍", key: { id: "target1", remoteJid: GROUP_ID } } }));
  assert.equal(p.kind, "reaction");
  assert.equal(p.preview, "[reaction: 👍]");
  assert.equal(p.content.targetMessageId, "target1");

  p = parseMessage(base({ protocolMessage: { type: proto.Message.ProtocolMessage.Type.REVOKE, key: { id: "gone" } } }));
  assert.equal(p.kind, "revoked");
  assert.equal(p.content.targetMessageId, "gone");

  assert.equal(
    parseMessage(base({ protocolMessage: { type: proto.Message.ProtocolMessage.Type.HISTORY_SYNC_NOTIFICATION } })),
    null
  );

  p = parseMessage(
    base({
      ephemeralMessage: { message: { extendedTextMessage: { text: "secret", contextInfo: { stanzaId: "q1", participant: LID, quotedMessage: { conversation: "orig" } } } } },
    })
  );
  assert.equal(p.kind, "text");
  assert.equal(p.preview, "secret");
  assert.equal(p.content.ephemeral, true);
  assert.equal(p.content.context.quotedPreview, "orig");

  p = parseMessage(base({ someFutureMessage: { foo: "bar" } }));
  assert.equal(p.kind, "unsupported");
  assert.equal(p.content.type, "someFutureMessage");
  assert.equal(p.content.fields.foo, "bar");

  assert.equal(parseMessage(base({ senderKeyDistributionMessage: { groupId: "x" } })), null);
  console.log("ok parser");
}

// --------------------------------------------------------------- socket ---
function openConn() {
  return new Promise((resolve, reject) => {
    const socket = net.createConnection(SOCKET_PATH);
    const frames = [];
    const waiters = [];
    let buffer = "";
    let closed = false;
    const failWaiters = (err) => {
      while (waiters.length) {
        const w = waiters.shift();
        clearTimeout(w.timer);
        w.reject(err);
      }
    };
    socket.on("connect", () => {
      resolve({
        send(frame) {
          socket.write(JSON.stringify(frame) + "\n");
        },
        next(timeoutMs = 3000) {
          if (frames.length) return Promise.resolve(frames.shift());
          if (closed) return Promise.reject(new Error("socket closed"));
          return new Promise((res, rej) => {
            const waiter = { resolve: res, reject: rej, timer: null };
            waiter.timer = setTimeout(() => {
              const idx = waiters.indexOf(waiter);
              if (idx >= 0) waiters.splice(idx, 1);
              rej(new Error("timeout waiting for frame"));
            }, timeoutMs);
            waiters.push(waiter);
          });
        },
        close() {
          closed = true;
          socket.destroy();
          failWaiters(new Error("socket closed"));
        },
        socket,
      });
    });
    socket.on("data", (chunk) => {
      buffer += chunk.toString("utf8");
      let idx;
      while ((idx = buffer.indexOf("\n")) >= 0) {
        const line = buffer.slice(0, idx);
        buffer = buffer.slice(idx + 1);
        if (!line.trim()) continue;
        const frame = JSON.parse(line);
        const waiter = waiters.shift();
        if (waiter) {
          clearTimeout(waiter.timer);
          waiter.resolve(frame);
        } else {
          frames.push(frame);
        }
      }
    });
    socket.on("error", (err) => {
      if (!closed) reject(err);
      closed = true;
      failWaiters(err);
    });
    socket.on("close", () => {
      closed = true;
      failWaiters(new Error("socket closed"));
    });
  });
}

async function rpc(method, params, token) {
  const conn = await openConn();
  const id = crypto.randomUUID();
  conn.send({ id, token, method, params });
  const res = await conn.next();
  conn.close();
  return res;
}

async function startStream(token, topics, since) {
  const conn = await openConn();
  conn.send({
    id: crypto.randomUUID(),
    token,
    method: "subscribe",
    params: since === undefined ? { topics } : { topics, since },
  });
  const ack = await conn.next();
  return { conn, ack };
}

async function readUntilCaughtUp(conn) {
  const snapshots = [];
  const events = [];
  let caughtUp = null;
  for (;;) {
    const frame = await conn.next();
    if (frame.type === "snapshot") snapshots.push(frame);
    else if (frame.type === "event") events.push(frame);
    else if (frame.type === "caught_up") {
      caughtUp = frame;
      break;
    } else {
      throw new Error(`unexpected frame while catching up: ${JSON.stringify(frame)}`);
    }
  }
  return { snapshots, events, caughtUp };
}

function addMessage(id, chatId, preview, opts = {}) {
  return db.insertMessage({
    id,
    chatId,
    sender: opts.sender ?? (chatId.endsWith("@g.us") ? LID : chatId),
    senderName: opts.senderName ?? null,
    fromMe: false,
    timestamp: opts.timestamp ?? Math.floor(Date.now() / 1000),
    text: preview,
    kind: opts.kind ?? "text",
    content: opts.content ?? null,
  });
}

function spawnNode(args, options = {}) {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, args, {
      stdio: ["ignore", "pipe", "pipe"],
      ...options,
    });
    let stdout = "";
    let stderr = "";
    child.stdout.on("data", (d) => {
      stdout += d.toString();
    });
    child.stderr.on("data", (d) => {
      stderr += d.toString();
    });
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error("child process timed out"));
    }, 15000);
    child.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on("close", (code, signal) => {
      clearTimeout(timer);
      resolve({ code, signal, stdout, stderr });
    });
  });
}

function listMcpTools() {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [path.join(root, "dist", "mcp", "index.js")], {
      cwd: root,
      env: { ...process.env, WHATSAPP_MCP_DATA_DIR: tmpDir },
      stdio: ["pipe", "pipe", "pipe"],
    });
    let buf = "";
    let stderr = "";
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(new Error("MCP tools/list timed out"));
    }, 8000);
    const send = (o) => child.stdin.write(JSON.stringify(o) + "\n");
    child.stderr.on("data", (d) => {
      stderr += d.toString();
    });
    child.stdout.on("data", (d) => {
      buf += d.toString();
      let idx;
      while ((idx = buf.indexOf("\n")) >= 0) {
        const line = buf.slice(0, idx);
        buf = buf.slice(idx + 1);
        if (!line.trim()) continue;
        let msg;
        try {
          msg = JSON.parse(line);
        } catch {
          continue;
        }
        if (msg.id === 2) {
          clearTimeout(timer);
          child.kill();
          resolve((msg.result?.tools ?? []).map((t) => t.name));
          return;
        }
      }
    });
    child.on("error", (err) => {
      clearTimeout(timer);
      reject(err);
    });
    child.on("close", (code) => {
      if (code !== 0 && code !== null) {
        clearTimeout(timer);
        reject(new Error(`MCP shim exited ${code}: ${stderr}`));
      }
    });
    send({
      jsonrpc: "2.0",
      id: 1,
      method: "initialize",
      params: {
        protocolVersion: "2025-03-26",
        capabilities: {},
        clientInfo: { name: "smoke", version: "1" },
      },
    });
    setTimeout(() => send({ jsonrpc: "2.0", method: "notifications/initialized" }), 100);
    setTimeout(() => send({ jsonrpc: "2.0", id: 2, method: "tools/list", params: {} }), 250);
  });
}

// ------------------------------------------------------------------ main ---
async function main() {
  testParser();

  db.applyContact([LID, PHONE], "Alice");
  db.applyLabelEdit({ id: LIST_ID, name: "Test List", color: 1, type: 5, orderIndex: 0, isActive: true, isImmutable: false });
  db.applyLabelEdit({ id: "51", name: "Other List", color: 2, type: 5, orderIndex: 1, isActive: true, isImmutable: false });
  db.upsertChat({ id: GROUP_ID, name: "Test Group", isGroup: true, lastMessageTs: null });
  db.upsertChat({ id: LID, name: "Alice", isGroup: false, lastMessageTs: null });
  db.applyGroupMetadata({
    id: GROUP_ID,
    subject: "Test Group",
    participants: [
      { id: LID, jid: null, lid: LID, admin: "admin", isAdmin: true, isSuperAdmin: false },
    ],
    desc: "desc",
    owner: null,
    ownerJid: null,
    creation: null,
    subjectTime: null,
    restrict: false,
    announce: false,
    linkedParent: null,
    isCommunity: false,
    isCommunityAnnounce: false,
    size: 1,
    addressingMode: "lid",
    updatedAt: Date.now(),
  });

  const fakeWa = {
    getLinkStatus: () => ({ connected: true, state: "open", qrPending: false, lastConnectedAt: Date.now(), selfJid: null }),
    createList: async () => { throw new Error("not used"); },
    updateList: async () => { throw new Error("not used"); },
    deleteList: async () => { throw new Error("not used"); },
    addChatToList: async () => { throw new Error("not used"); },
    removeChatFromList: async () => { throw new Error("not used"); },
    saveContact: async () => { throw new Error("not used"); },
    listGroups: () => db.listGroups(),
    getGroup: async (id) => db.getGroup(id),
  };
  const server = startIpcServer(fakeWa);
  await new Promise((resolve, reject) => {
    if (server.listening) return resolve();
    server.once("listening", resolve);
    server.once("error", reject);
  });
  const masterToken = fs.readFileSync(TOKEN_PATH, "utf8").trim();
  assert.ok(masterToken.length >= 32);

  // --- snapshot + live -----------------------------------------------------
  const startSeq = db.latestSeq();
  const { conn: liveConn, ack: liveAck } = await startStream(masterToken, [
    "lists",
    `list:${LIST_ID}`,
    "contacts",
    `contact:${LID}`,
    "groups",
    `group:${GROUP_ID}`,
    `group:${GROUP_ID}:messages`,
    `contact:${LID}:messages`,
  ], startSeq);
  assert.equal(liveAck.ok, true);
  const initial = await readUntilCaughtUp(liveConn);
  assert.equal(initial.snapshots.length, 6);
  assert.ok(initial.snapshots.some((s) => s.topic === "lists" && Array.isArray(s.data)));
  assert.ok(initial.snapshots.some((s) => s.topic === `list:${LIST_ID}` && s.data.name === "Test List"));
  assert.ok(initial.snapshots.some((s) => s.topic === `contact:${LID}` && s.data.name === "Alice"));
  assert.ok(initial.snapshots.some((s) => s.topic === `group:${GROUP_ID}` && s.data.subject === "Test Group"));
  assert.equal(initial.events.length, 0);
  assert.equal(initial.caughtUp.seq, startSeq);

  const liveText = addMessage("live-text-1", GROUP_ID, "hello live");
  assert.equal(liveText.inserted, true);
  const liveFrame = await liveConn.next();
  assert.equal(liveFrame.type, "event");
  assert.equal(liveFrame.eventType, "message.received");
  assert.ok(liveFrame.topics.includes(`group:${GROUP_ID}:messages`));
  assert.equal(liveFrame.data.messageId, "live-text-1");
  assert.equal(liveFrame.data.preview, "hello live");
  assert.equal(liveFrame.data.kind, "text");
  assert.equal(liveFrame.data.content, null);
  let cursor = liveFrame.seq;

  addMessage("live-image-1", GROUP_ID, "[image]", {
    kind: "image",
    content: { caption: null, mimetype: "image/jpeg", hasMedia: true },
  });
  const imageFrame = await liveConn.next();
  assert.equal(imageFrame.data.kind, "image");
  assert.equal(imageFrame.data.content.mimetype, "image/jpeg");
  cursor = imageFrame.seq;

  addMessage("live-dm-1", LID, "dm hello");
  const dmFrame = await liveConn.next();
  assert.ok(dmFrame.topics.includes(`contact:${LID}:messages`));
  assert.ok(dmFrame.topics.includes(`contact:${PHONE}:messages`));
  assert.equal(dmFrame.data.preview, "dm hello");
  cursor = dmFrame.seq;
  liveConn.close();

  // --- downtime catch-up ---------------------------------------------------
  addMessage("down-1", GROUP_ID, "missed one", { timestamp: 1700000001 });
  db.applyLabelEdit({ id: LIST_ID, name: "Test List Renamed", color: 3, type: 5, orderIndex: 0, isActive: true, isImmutable: false });
  addMessage("down-2", GROUP_ID, "missed two", { timestamp: 1700000002 });

  const { conn: catchConn, ack: catchAck } = await startStream(
    masterToken,
    [`list:${LIST_ID}`, `group:${GROUP_ID}:messages`],
    cursor
  );
  assert.equal(catchAck.ok, true);
  const caught = await readUntilCaughtUp(catchConn);
  assert.equal(caught.snapshots.length, 1);
  assert.equal(caught.snapshots[0].data.name, "Test List Renamed");
  assert.deepEqual(
    caught.events.map((e) => e.data.messageId ?? e.eventType),
    ["down-1", "list.updated", "down-2"]
  );
  const seqs = caught.events.map((e) => e.seq);
  assert.deepEqual(seqs, [...seqs].sort((a, b) => a - b));
  assert.ok(seqs.every((s) => s > cursor));
  assert.ok(caught.caughtUp.cursor >= seqs[seqs.length - 1]);
  const catchUpCursor = caught.caughtUp.cursor;

  addMessage("live-after-catchup", GROUP_ID, "live again");
  const afterCatch = await catchConn.next();
  assert.equal(afterCatch.type, "event");
  assert.equal(afterCatch.data.messageId, "live-after-catchup");
  catchConn.close();

  // --- alias-aware backlog for a DM subscribed by phone JID ----------------
  const { conn: aliasConn, ack: aliasAck } = await startStream(
    masterToken,
    [`contact:${PHONE}:messages`],
    0
  );
  assert.equal(aliasAck.ok, true);
  const aliasCatch = await readUntilCaughtUp(aliasConn);
  assert.equal(aliasCatch.snapshots.length, 0);
  assert.ok(aliasCatch.events.some((e) => e.data.messageId === "live-dm-1"));
  aliasConn.close();

  // --- poll_events pagination + get_message ---------------------------------
  let poll = await rpc("poll_events", { topics: [`group:${GROUP_ID}:messages`], since: cursor, limit: 1 }, masterToken);
  assert.equal(poll.ok, true);
  assert.equal(poll.result.events.length, 1);
  assert.equal(poll.result.events[0].data.messageId, "down-1");
  assert.equal(poll.result.hasMore, true);
  const poll2 = await rpc(
    "poll_events",
    { topics: [`group:${GROUP_ID}:messages`], since: poll.result.nextCursor, limit: 50 },
    masterToken
  );
  assert.equal(poll2.ok, true);
  const polledIds = poll2.result.events.map((e) => e.data.messageId);
  assert.ok(polledIds.includes("down-2"));
  assert.ok(polledIds.includes("live-after-catchup"));
  assert.equal(poll2.result.caughtUp, true);

  const msg = await rpc("get_message", { messageId: "live-image-1" }, masterToken);
  assert.equal(msg.ok, true);
  assert.equal(msg.result.kind, "image");
  assert.equal(msg.result.content.mimetype, "image/jpeg");
  assert.equal(typeof msg.result.localSeq, "number");

  const contacts = await rpc("list_contacts", {}, masterToken);
  assert.equal(contacts.ok, true);
  assert.ok(contacts.result.some((c) => c.name === "Alice" && c.phoneJid === PHONE && c.lidJid === LID));
  const contact = await rpc("get_contact", { jid: PHONE }, masterToken);
  assert.equal(contact.result.lidJid, LID);
  const groups = await rpc("list_groups", {}, masterToken);
  assert.equal(groups.result.length, 1);
  assert.equal(groups.result[0].participants[0].isAdmin, true);
  const group = await rpc("get_group", { groupId: GROUP_ID }, masterToken);
  assert.equal(group.result.subject, "Test Group");

  // --- auth + app-token scopes/topics ---------------------------------------
  const bad = await rpc("list_lists", {}, "not-a-token");
  assert.equal(bad.ok, false);
  assert.equal(bad.error, "unauthorized");
  const badSub = await startStream("not-a-token", ["lists"], 0);
  assert.equal(badSub.ack.ok, false);
  badSub.conn.close();

  const tokenA = crypto.randomBytes(32).toString("hex");
  const recA = db.createAppToken({
    label: "lists-service",
    scopes: ["lists:read"],
    allowedTopics: ["lists", `list:${LIST_ID}`],
    tokenHash: sha256(tokenA),
  });
  const allowedLists = await rpc("list_lists", {}, tokenA);
  assert.equal(allowedLists.ok, true);
  const deniedMessages = await rpc("get_messages", { chatId: GROUP_ID }, tokenA);
  assert.equal(deniedMessages.ok, false);
  assert.match(deniedMessages.error, /forbidden/);
  const deniedWrite = await rpc("create_list", { name: "Nope" }, tokenA);
  assert.equal(deniedWrite.ok, false);
  assert.match(deniedWrite.error, /forbidden/);
  const deniedStatus = await rpc("link_status", {}, tokenA);
  assert.equal(deniedStatus.ok, false);

  const okStream = await startStream(tokenA, ["lists", `list:${LIST_ID}`], db.latestSeq());
  assert.equal(okStream.ack.ok, true);
  const okCatch = await readUntilCaughtUp(okStream.conn);
  assert.equal(okCatch.snapshots.length, 2);
  okStream.conn.close();

  const deniedTopic = await startStream(tokenA, ["list:51"], db.latestSeq());
  assert.equal(deniedTopic.ack.ok, false);
  assert.match(deniedTopic.ack.error, /forbidden topic/);
  deniedTopic.conn.close();

  const deniedScope = await startStream(tokenA, ["contacts"], db.latestSeq());
  assert.equal(deniedScope.ack.ok, false);
  assert.match(deniedScope.ack.error, /forbidden topic/);
  deniedScope.conn.close();

  const pollDenied = await rpc("poll_events", { topics: ["list:51"], since: 0 }, tokenA);
  assert.equal(pollDenied.ok, false);
  const pollAllowed = await rpc("poll_events", { topics: [`list:${LIST_ID}`], since: 0 }, tokenA);
  assert.equal(pollAllowed.ok, true);

  const tokenB = crypto.randomBytes(32).toString("hex");
  db.createAppToken({
    label: "group-messages-service",
    scopes: ["messages:read"],
    allowedTopics: ["group:*"],
    tokenHash: sha256(tokenB),
  });
  const listChatsDenied = await rpc("list_chats", { listId: LIST_ID }, tokenB);
  assert.equal(listChatsDenied.ok, false);
  assert.match(listChatsDenied.error, /lists:read/);
  const plainChats = await rpc("list_chats", { limit: 10 }, tokenB);
  assert.equal(plainChats.ok, true);
  const groupStream = await startStream(tokenB, [`group:${GROUP_ID}:messages`], catchUpCursor);
  assert.equal(groupStream.ack.ok, true);
  const groupCatch = await readUntilCaughtUp(groupStream.conn);
  assert.ok(groupCatch.events.every((e) => e.data.chatId === GROUP_ID));
  groupStream.conn.close();
  const dmTopicDenied = await startStream(tokenB, [`contact:${LID}:messages`], 0);
  assert.equal(dmTopicDenied.ack.ok, false);
  dmTopicDenied.conn.close();

  db.revokeAppToken(recA.id);
  const revoked = await rpc("list_lists", {}, tokenA);
  assert.equal(revoked.ok, false);
  assert.equal(revoked.error, "unauthorized");

  // --- MCP slim tool surface ------------------------------------------------
  const mcpTools = await listMcpTools();
  assert.deepEqual([...mcpTools].sort(), ["get_messages", "list_chats", "lists", "search_messages"]);

  // --- project watcher (markdown output + handler mode) --------------------
  const projectDir = path.join(tmpDir, "project");
  fs.mkdirSync(projectDir, { recursive: true });
  const watcherToken = crypto.randomBytes(32).toString("hex");
  db.createAppToken({
    label: "project-watcher",
    scopes: ["messages:read"],
    allowedTopics: [`group:${GROUP_ID}:messages`],
    tokenHash: sha256(watcherToken),
  });
  const watchTokenFile = path.join(projectDir, "token.json");
  fs.writeFileSync(watchTokenFile, JSON.stringify({ token: watcherToken }), { mode: 0o600 });
  const watcherScript = path.join(root, "scripts", "whatsapp-watch.mjs");

  const mdStateFile = path.join(projectDir, "watch-state.json");
  const mdOutputFile = path.join(projectDir, "events.md");
  const mdRun = await spawnNode(
    [
      watcherScript,
      "--socket", SOCKET_PATH,
      "--topics", `group:${GROUP_ID}:messages`,
      "--token-file", watchTokenFile,
      "--state-file", mdStateFile,
      "--output", mdOutputFile,
      "--from", "0",
      "--once",
    ],
    { cwd: projectDir }
  );
  assert.equal(mdRun.code, 0, `watcher markdown run failed: ${mdRun.stderr}`);
  const md = fs.readFileSync(mdOutputFile, "utf8");
  assert.ok(md.includes("hello live"));
  assert.ok(md.includes("missed one"));
  assert.ok(md.includes("missed two"));
  assert.ok(md.includes("live again"));
  assert.ok(!mdRun.stdout.includes(GROUP_ID));
  assert.ok(!mdRun.stdout.includes("hello live"));
  assert.ok(!mdRun.stderr.includes("hello live"));
  const mdState = JSON.parse(fs.readFileSync(mdStateFile, "utf8"));
  assert.equal(mdState.cursor, db.latestSeq());

  const handlerFile = path.join(projectDir, "handler.mjs");
  fs.writeFileSync(
    handlerFile,
    'import fs from "node:fs";\nlet raw = "";\nprocess.stdin.setEncoding("utf8");\nfor await (const chunk of process.stdin) raw += chunk;\nconst event = JSON.parse(raw);\nfs.appendFileSync("handled.txt", String(event.data?.messageId ?? event.eventType ?? "unknown") + "\\n");\n'
  );
  const handlerStateFile = path.join(projectDir, "handler-state.json");
  const handlerRun = await spawnNode(
    [
      watcherScript,
      "--socket", SOCKET_PATH,
      "--topics", `group:${GROUP_ID}:messages`,
      "--token-file", watchTokenFile,
      "--state-file", handlerStateFile,
      "--handler", handlerFile,
      "--from", "0",
      "--once",
    ],
    { cwd: projectDir }
  );
  assert.equal(handlerRun.code, 0, `watcher handler run failed: ${handlerRun.stderr}`);
  const handled = fs.readFileSync(path.join(projectDir, "handled.txt"), "utf8").trim().split("\n");
  assert.ok(handled.includes("live-text-1"));
  assert.ok(handled.includes("down-1"));
  assert.ok(handled.includes("live-after-catchup"));
  const handlerState = JSON.parse(fs.readFileSync(handlerStateFile, "utf8"));
  assert.equal(handlerState.cursor, db.latestSeq());

  // --- state-log pruning flag (messages are never pruned here) -------------
  const prune = db.pruneStateLog(1);
  assert.ok(prune.floor > 0);
  const truncatedPoll = await rpc("poll_events", { topics: ["lists"], since: 0 }, masterToken);
  assert.equal(truncatedPoll.result.stateHistoryTruncated, true);
  const { conn: truncConn, ack: truncAck } = await startStream(masterToken, [`list:${LIST_ID}`], 0);
  assert.equal(truncAck.ok, true);
  const truncCatch = await readUntilCaughtUp(truncConn);
  assert.equal(truncCatch.caughtUp.stateHistoryTruncated, true);
  assert.equal(truncCatch.snapshots[0].data.id, LIST_ID);
  truncConn.close();

  const finalPoll = await rpc("poll_events", { topics: [`group:${GROUP_ID}:messages`], since: 0 }, masterToken);
  assert.equal(finalPoll.result.stateHistoryTruncated, false);
  assert.ok(finalPoll.result.events.some((e) => e.data.messageId === "live-text-1"));

  console.log("ok subscriptions/catch-up/polling/auth/mcp-surface/watcher");
  server.close();
  db.db.close();
  fs.rmSync(tmpDir, { recursive: true, force: true });
}

main().catch((err) => {
  console.error(err);
  try {
    db.db.close();
  } catch {}
  try {
    fs.rmSync(tmpDir, { recursive: true, force: true });
  } catch {}
  process.exit(1);
});
