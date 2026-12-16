# whatsapp-mcp (read-only messages, Lists sync/CRUD, contact names, local event subscriptions)

A local MCP (Model Context Protocol) server that lets an AI agent **search and
read** your own WhatsApp message history, manage your WhatsApp **Lists**
(chat lists/labels), and save contact names. Local services can also subscribe
over the daemon Unix socket to read-only list/contact/group/message events with
durable cursor catch-up after downtime. Application code never sends messages,
deletes, edits, reacts to, marks messages read, or sends read receipts. The
only outbound writes are WhatsApp List metadata, chat-to-list membership, and
contact names, which are kept in sync with your phone.

## No-send guarantee

This is a structural guarantee about application code, not a prompt-level
restriction:

- Application code only calls `makeWASocket(...)`, `useMultiFileAuthState`,
  `fetchLatestBaileysVersion`, `sock.ev.on(...)` (subscribing to incoming
  events), reads `sock.user`, requests app-state resyncs via
  `sock.resyncAppState(...)`, writes List metadata/membership through
  `sock.appPatch(...)` (only `label_edit` patches) and
  `sock.addChatLabel`/`sock.removeChatLabel` (`label_jid` associations), and
  saves contact names through `sock.addOrEditContact` (contact app-state).
  Group metadata is read through Baileys group events and read-only
  `groupMetadata` / `groupFetchAllParticipating` queries; no group mutation
  method is called. See [`src/daemon/whatsapp.ts`](src/daemon/whatsapp.ts).
- There is no call to `sock.sendMessage`, `sendPresenceUpdate`,
  `readMessages`/receipts, reactions, message edits, message deletes, message
  labels (`label_message`), group mutations, or any other outbound message or
  content-mutating Baileys method, anywhere in `src/`. Nothing imports or wires
  up such a call.
- Baileys itself still sends protocol-level acknowledgements/delivery receipts
  for incoming messages and an `unavailable` presence update on connect
  (`markOnlineOnConnect` is disabled). Those are not message sends or read
  receipts; no `readMessages` call is made, so chats are not marked read.
- The MCP server exposes a deliberately small four-tool surface: three
  **read-only** tools (`list_chats`, `get_messages`, `search_messages`) and
  `lists` (`action=list` is read-only; `create`/`update`/`delete`/`add_chat`/
  `remove_chat` write only WhatsApp List/label metadata and chat membership).
  See [`src/mcp/index.ts`](src/mcp/index.ts).
- The daemon keeps a larger closed allow-list of nineteen IPC methods
  ([`src/common/ipcProtocol.ts`](src/common/ipcProtocol.ts) and
  [`src/daemon/ipcServer.ts`](src/daemon/ipcServer.ts)): twelve read-only
  methods + five Lists writes + one contact-name write + `subscribe`.
  Contact/group reads, `get_message`, `poll_events`, and `subscribe` are
  intentionally daemon-only for local scripts/services, not MCP tools, to keep
  the model-facing context small. None marks messages read. Read-only app
  tokens can only reach read methods and their scoped topics. See
  [Local event subscriptions](#local-event-subscriptions-read-only).
- Message event delivery (`messages.upsert` / `messaging-history.set`) only
  reads the already-decrypted Baileys message object and stores a preview /
  structured fallback locally. Subscribing, replaying, polling, or fetching a
  stored message by id never calls `readMessages`, sends a receipt, updates
  presence, or downloads media automatically.

Because the capability doesn't exist in the code at all, no prompt, tool
description, or malicious MCP client input can make this server send a
WhatsApp message. You can verify this yourself at any time:

```bash
grep -rniE "sendMessage|sendReaction|deleteMessage|readMessages|sendReceipt|sendPresenceUpdate|chatModify|groupAdd|groupParticipantsUpdate|relayMessage|label_message|removeContact" src/
```

This should only ever match comments describing the invariant, never a
function call. `appPatch` appears only for `label_edit` patches,
`addChatLabel`/`removeChatLabel` only in the Lists CRUD methods, and
`addOrEditContact` only in `saveContact` (contact-name metadata, never
messages).

## Network access and logging

- The daemon talks to WhatsApp servers over a TLS WebSocket. It does not
  download message media binaries (subscriptions carry parsed metadata/captions
  only) and does not run a listening TCP port in the default Unix-socket mode.
- Group metadata is fetched read-only from WhatsApp shortly after connecting
  (`groupFetchAllParticipating`), on `get_group` for an unknown group, and on
  group participant/update events; group titles/descriptions/participants are
  mirrored locally.
- On startup and reconnect, `fetchLatestBaileysVersion()` makes one
  unauthenticated HTTPS `GET` to
  `https://raw.githubusercontent.com/WhiskeySockets/Baileys/master/src/Defaults/baileys-version.json`
  (GitHub) to read the current WhatsApp Web version, falling back to the
  bundled default if that fails. No account, message, or usage data is sent
  in that request; it is the only non-WhatsApp destination.
- The MCP shim makes no network connections; it only talks to the daemon over
  the local IPC socket (or configured TCP IPC host) and to its MCP client over
  stdio.
- Baileys' own logger is silenced because at info/debug level it writes full
  protocol nodes (registration keys, QR codes, JIDs, message keys, and error
  payloads) to logs. The pairing QR is written only to `data/latest-qr.png`
  (mode `0600`) and is not printed to the terminal or journal. Application
  logs contain connection status and counts only (including aggregate counts
  like `listsKnown`/`listChatLinks`/`groupsKnown`; never list names, chat ids,
  contact names, group subjects, or message content).

## Architecture

WhatsApp (via Baileys) requires a persistent WebSocket connection to receive
messages, but MCP clients spawn the MCP server on demand over stdio. So this
project is split into two processes:

- **Daemon** (`src/daemon`) — a long-running resident process that holds the
  Baileys WebSocket connection, writes incoming messages, synced Lists,
  contacts, and group metadata to a local SQLite database, and exposes an RPC +
  read-only subscription API over IPC (Unix domain socket or TCP, see below),
  guarded by a random per-install token (`data/daemon.token`, mode `0600`) or
  read-only scoped app tokens. Message/contact/group/event RPCs are read-only;
  the only write RPCs manage WhatsApp Lists and save contact names.
- **MCP shim** (`src/mcp`) — a thin stdio MCP server. Each tool call connects
  to the daemon over IPC, issues one RPC call, and returns the result. In the
  default same-container setup the shim auto-starts the daemon
  (`npm run daemon` equivalent) if it isn't already running and waits for the
  socket to come up.

```
MCP client (Claude, etc.) --stdio--> mcp shim --ipc + master token--> daemon --websocket--> WhatsApp
                                                                         ^  |
local services --Unix socket + read-only app token (subscribe/poll/RPC)---+  v
                                                                       SQLite (data/messages.db)
```

### IPC transport modes

By default the daemon and the MCP shim run in the same container and talk
over a Unix domain socket (`data/daemon.sock`, mode `0600`). They can instead
run in **separate containers**, with the MCP shim reaching the daemon over
TCP:

| Env var | Where | Purpose |
| --- | --- | --- |
| `WHATSAPP_MCP_IPC_MODE` | both | `"unix"` (default) or `"tcp"`. |
| `WHATSAPP_MCP_DAEMON_HOST` | both (tcp mode) | Host the daemon binds/the shim connects to. Must be an internal-only address (loopback or a private/docker-internal IP) — never a public interface. |
| `WHATSAPP_MCP_DAEMON_PORT` | both (tcp mode) | Port (default `8787`). |
| `WHATSAPP_MCP_DAEMON_TOKEN` | shim (tcp mode) | The daemon's auth token, injected directly since `data/daemon.token` won't be on the shim's filesystem in this mode. Read it from the daemon container's `data/daemon.token` and pass it as an env var when registering the MCP server. |

In TCP mode the shim will not try to spawn the daemon itself (there's
nowhere local to spawn it) — it fails with a clear error if the daemon isn't
reachable, instead of auto-starting one. The auth token is the only guard on
this port (no transport encryption), so treat it like a credential and keep
it bound to an internal-only address.

### MCP client transport modes

By default an MCP client spawns this project's MCP server as a local child
process and talks to it over stdio — this only works when the client and
server run in the same container. To run the MCP server in its own
container (separate from the agent container that calls it), switch it to
an HTTP transport instead:

| Env var | Where | Purpose |
| --- | --- | --- |
| `WHATSAPP_MCP_TRANSPORT` | mcp server | `"stdio"` (default) or `"http"`. |
| `WHATSAPP_MCP_HTTP_PORT` | mcp server (http mode) | Port to listen on (default `8788`). Bound on `0.0.0.0` — this is expected; see below. |
| `WHATSAPP_MCP_HTTP_TOKEN` | mcp server (http mode) | Required bearer token. The server refuses to start in http mode without it. |

In http mode, every request must send `Authorization: Bearer <token>`; a
missing or wrong token gets a 401. This token is the *only* access control
on this port — once this process listens on a network port instead of
being spawned locally, anyone who can reach it could otherwise call
`list_chats`/`search_messages`/`get_messages` and read the owner's WhatsApp
message history with no auth at all (still read-only — no send capability
exists — but it would leak message contents to anyone on the network
path). Treat `WHATSAPP_MCP_HTTP_TOKEN` like a credential, the same way as
`WHATSAPP_MCP_DAEMON_TOKEN` above — they guard two different links and are
not interchangeable. Binding on `0.0.0.0` is fine here: this port's whole
job is to be reached from another container, and actual network exposure
is controlled by the `docker run`/compose port mapping, not by the bind
address.

## Setup

```bash
npm install
npm run build
```

### First-run pairing (do this once)

1. Start the daemon:
   ```bash
   npm run daemon
   ```
2. While waiting for pairing, the current QR code is written to
   `data/latest-qr.png` (mode `0600`, directory `0700`) and refreshed
   automatically. Open the image and scan it with WhatsApp on your phone →
   **Settings/Linked devices → Link a device**. The QR is not printed to the
   terminal or written to logs.
3. Once linked, the daemon logs that the connection is open and begins
   syncing chat/message history into `data/messages.db`. The session is
   persisted under `data/auth/` (gitignored) so you won't need to re-scan on
   future restarts — just run `npm run daemon` again.
4. Leave the daemon running in the background (e.g. under `systemd`, `pm2`,
   `tmux`, or similar) so it stays connected and keeps syncing. The MCP shim
   will also auto-start it if it finds it isn't running, but a message can
   only be searched after it has synced in while the daemon was connected.

### Registering as a local MCP server

Point your MCP client at the compiled shim's stdio entrypoint:

- **Command**: `node`
- **Args**: `["/absolute/path/to/whatsapp-mcp/dist/mcp/index.js"]`

Example config block (adjust to your client's config format):

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "node",
      "args": ["/absolute/path/to/whatsapp-mcp/dist/mcp/index.js"]
    }
  }
}
```

The shim will auto-start the daemon on first tool call if it isn't already
running.

## Running in Docker

A single multi-stage `Dockerfile` at the repo root builds both processes;
which one runs is just which command you launch the container with.

### Docker Compose (recommended for redeploys)

`docker-compose.yml` wires up both containers (daemon + mcp-server) with the
same settings as the manual `docker run` commands below:

```bash
cp .env.example .env
# Fill in WHATSAPP_MCP_DAEMON_TOKEN (cat data/daemon.token, once the daemon
# has run at least once) and WHATSAPP_MCP_HTTP_TOKEN (whatever value is
# registered as this server's MCP client credential — keep it unchanged
# across redeploys or every registered client breaks).
docker compose up -d --build
docker compose logs -f whatsapp-daemon   # connection status
# First run only: scan data/latest-qr.png while the daemon waits for pairing.
```

`.env` is gitignored — real tokens never get committed. `./data` is bind-
mounted into the daemon only, same as in the manual setup, so the paired
WhatsApp session and message history survive `docker compose up -d --build`
redeploys. `docker compose restart whatsapp-mcp-server` picks up code
changes without touching the daemon or its WhatsApp session at all.

### Manual `docker run` (what Compose automates above)

Build once, run it twice with different commands/env:

```bash
docker build -t whatsapp-mcp .

# A private user-defined network so the two containers can reach each
# other by name without publishing the daemon's IPC port to the host.
docker network create whatsapp-net

# Daemon container — holds the WhatsApp connection, owns data/.
docker run -d --name whatsapp-daemon \
  --network whatsapp-net \
  -v "$(pwd)/data:/app/data" \
  -e WHATSAPP_MCP_IPC_MODE=tcp \
  -e WHATSAPP_MCP_DAEMON_HOST=0.0.0.0 \
  whatsapp-mcp
  # CMD defaults to: node dist/daemon/index.js
  # WHATSAPP_MCP_DAEMON_HOST=0.0.0.0 makes the daemon log its usual
  # "binds every interface" warning (see ipcServer.ts) — expected here:
  # no -p was passed, so the port isn't reachable off whatsapp-net at all,
  # and the per-request token still guards it either way.

# MCP-server container — separate container, talks to the daemon over TCP
# and to its own MCP client over HTTP.
docker run -d --name whatsapp-mcp-server \
  --network whatsapp-net \
  -p 8788:8788 \
  -e WHATSAPP_MCP_IPC_MODE=tcp \
  -e WHATSAPP_MCP_DAEMON_HOST=whatsapp-daemon \
  -e WHATSAPP_MCP_DAEMON_PORT=8787 \
  -e WHATSAPP_MCP_DAEMON_TOKEN="$(cat data/daemon.token)" \
  -e WHATSAPP_MCP_TRANSPORT=http \
  -e WHATSAPP_MCP_HTTP_TOKEN=<choose-a-token> \
  whatsapp-mcp node dist/mcp/index.js
  # overrides CMD to run the mcp shim instead of the daemon
```

Notes:

- `data/` (auth session, `messages.db`, `daemon.token`) must be a mounted
  volume — the image never bakes it in (it's gitignored and
  dockerignored). Only the daemon container needs it mounted; the
  mcp-server container reaches the daemon over the network and never
  touches the filesystem under `data/`.
- Put the agent container that calls the mcp-server on `whatsapp-net` too
  (or any network that can reach it) so it can register this as a remote
  MCP server at `http://whatsapp-mcp-server:8788` with the
  `WHATSAPP_MCP_HTTP_TOKEN` value as its bearer token. The `-p 8788:8788`
  above is only needed if something outside Docker needs to reach it.
- See "IPC transport modes" above for the daemon-link env vars
  (`WHATSAPP_MCP_IPC_MODE`, `WHATSAPP_MCP_DAEMON_HOST`/`PORT`/`TOKEN`) and
  "MCP client transport modes" above for the mcp-server's own HTTP env
  vars (`WHATSAPP_MCP_TRANSPORT`, `WHATSAPP_MCP_HTTP_PORT`,
  `WHATSAPP_MCP_HTTP_TOKEN`).
- First-run pairing (the QR code step) uses the daemon's `data/latest-qr.png`
  on the host bind mount (`./data/latest-qr.png`). The QR is refreshed while
  pairing is pending and is never written to container logs.

## Local event subscriptions (read-only)

Local services on the same machine can receive read-only state changes and
message events from the daemon over its existing Unix domain socket. No
webhook, broker, HTTP server, WebSocket, or second WhatsApp connection is
involved.

### Topics

| Topic | What it delivers | Required scope |
| --- | --- | --- |
| `lists` | Any list created/updated/deleted or membership changed | `lists:read` |
| `list:{listId}` | Changes for one WhatsApp List | `lists:read` |
| `contacts` | Any contact name/alias change | `contacts:read` |
| `contact:{jid}` | One contact (either `@lid` or `@s.whatsapp.net`; aliases resolve to the same entity) | `contacts:read` |
| `groups` | Any group metadata/participant change | `groups:read` |
| `group:{groupId}` | One group's subject, description, owner, participants/admins, settings | `groups:read` |
| `group:{groupId}:messages` | Read-only message events for one group | `messages:read` |
| `contact:{jid}:messages` | Read-only message events for one DM (alias-aware) | `messages:read` |

Subscribe/poll requests are rejected for unknown topics or topics outside an
app token's scopes/topic allow-list.

### Unix-socket subscribe protocol

Connect to `data/daemon.sock` (mode `0600`) and send newline-delimited JSON.
Regular RPC calls remain one request / one response. A connection that sends
`subscribe` becomes a long-lived event stream:

```json
{"id":"sub-1","token":"<daemon token or read-only app token>","method":"subscribe","params":{"topics":["list:12","contact:1584...@lid","group:1203...@g.us","group:1203...@g.us:messages"],"since":412}}
```

The daemon first replies with the normal acknowledgement:

```json
{"id":"sub-1","ok":true,"result":{"subscribed":true,"topics":["list:12","contact:1584...@lid","group:1203...@g.us","group:1203...@g.us:messages"],"since":412}}
```

Then it sends frames as JSON lines:

1. `{"type":"snapshot","topic":"list:12","data":{...}}` — one current snapshot for each state topic (`lists`, `list:*`, `contacts`, `contact:*`, `groups`, `group:*`). Message topics have no snapshot.
2. `{"type":"event","seq":413,"kind":"message","eventType":"message.received","topics":["group:1203...@g.us:messages"],"ts":1790000000,"data":{...}}` — backlog events with `seq > since`, in global sequence order.
3. `{"type":"caught_up","seq":512,"cursor":512}` — replay is complete; `cursor` is the handoff point to live events. `stateHistoryTruncated: true` is included if the cursor predates the retained entity `change_log` window (snapshots are still current; message history is not pruned).
4. Live `event` frames from `seq > 512` until disconnect, plus occasional `{"type":"error","error":"..."}` frames.

Omit `since` for snapshots + live events only. Send `since` from the last
processed `seq` (or `caught_up.cursor`) to replay everything missed while the
service was down. Delivery is **at-least-once**; dedupe by `seq` (or
`messageId`) and preserve order. A slow consumer is disconnected with a
`slow_consumer` error after 5000 buffered events; it reconnects with its last
saved cursor and catches up from SQLite. There is no webhook or push into a
disconnected service — the service pulls its backlog on reconnect.

`poll_events` is the same read-only catch-up available as a daemon RPC
(not an MCP tool) for clients that prefer polling instead of a long-lived
stream:

```json
{"topics":["group:1203...@g.us:messages"],"since":412,"limit":100}
```

It returns `{events, nextCursor, latestSeq, hasMore, caughtUp,
stateHistoryTruncated}`. Call again with `since: nextCursor` until
`caughtUp` is true.

### Read-only message events

Message events are built from the already-decrypted Baileys message object
locally. Plain text becomes the notification-style preview; non-plain-text or
non-derivable content keeps a structured fallback:

```json
{
  "seq": 513,
  "kind": "message",
  "eventType": "message.received",
  "topics": ["group:1203...@g.us:messages"],
  "ts": 1790000000,
  "data": {
    "messageId": "ABCD...",
    "chatId": "1203...@g.us",
    "chatName": "Some group",
    "sender": "9198...@s.whatsapp.net",
    "senderName": "Someone",
    "fromMe": false,
    "timestamp": 1790000000,
    "kind": "image",
    "preview": "Placement drive tomorrow at 10am",
    "content": {"caption": "Placement drive tomorrow at 10am", "mimetype": "image/jpeg", "hasMedia": true},
    "localSeq": 513
  }
}
```

- Plain text: `kind: "text"` and `preview` contains the full text (`content` is
  `null` unless the message has reply/mention/edited/ephemeral metadata).
- Media: kinds `image`, `video`, `gif`, `document`, `audio`, `sticker`; preview
  is the caption when present, otherwise a label such as `[image]` or
  `[document: file.pdf]`; `content` holds caption, filename, mimetype, size,
  dimensions/duration, etc. Media binaries are never downloaded automatically.
- Other structured kinds: `poll`, `poll_update`, `location` (including live
  location), `contact`/contacts array, `reaction`, `revoked`, `rich_text`, and
  `unsupported` (sanitized structured fields for unknown future message
  types). Reply/quote context is included when present.
- For full stored content by id, call the daemon `get_message` RPC.
- **Never** does parsing, delivery, replay, polling, `subscribe`, or
  `get_message` call `readMessages`, send a receipt, mark a chat read, update
  presence, or send anything to WhatsApp.

### Downtime and guarantees

- **Subscriber service down, daemon running:** messages and state changes keep
  being stored in SQLite with monotonically increasing global `seq` values.
  On reconnect `subscribe`/`poll_events` replays everything after the saved
  cursor from `messages.local_seq` (messages) and `change_log` (entity
  changes).
- **Daemon/host down:** on restart Baileys reconnects with the saved auth
  session; WhatsApp delivers any pending offline messages/history to the
  linked device and they are stored with new `seq` values. Subscribers then
  catch up normally. **Honest limit:** WhatsApp does not guarantee unlimited
  offline history, so messages it never delivers after a long daemon outage
  cannot be recovered. While the daemon is running, message history is kept in
  `messages` (not pruned by this feature), so subscriber downtime is covered
  within local retention.
- Entity `change_log` is bounded to `WHATSAPP_MCP_EVENT_LOG_LIMIT` rows
  (default 20000, minimum 100) at startup and every 6 hours. Message events are
  replayed from `messages.local_seq`, not from `change_log`, and are unaffected
  by this pruning.
- Cursors are global `seq` integers. A cursor larger than the daemon's latest
  `seq` (e.g. after a database reset) is treated as a fresh subscriber:
  snapshots + live, with `caught_up.cursor` reset to the current sequence.

### Read-only app tokens and scopes

The MCP shim uses the master token (`data/daemon.token`, full access). For
other local services, create scoped read-only tokens; only their SHA-256 hash
is stored in `app_tokens` and the raw token is printed once:

```bash
npm run build
npm run app-token -- create --label notifications-service \
  --scopes lists:read,contacts:read,groups:read,messages:read \
  --topics 'lists,group:1203...@g.us:messages,contact:*:messages'
npm run app-token -- list
npm run app-token -- revoke --id 3
```

Scopes are `lists:read`, `contacts:read`, `groups:read`, and `messages:read`.
`--topics` is optional; when present it is an allow-list of exact topics or
`*` glob patterns (for example `group:*`, `list:12`, `group:*:messages`). App
tokens can call only read RPCs covered by their scopes and can never call List
writes, `save_contact`, `sync_now`, or `link_status`. Revoking a token takes
effect immediately for new requests/streams (existing streams continue until
they disconnect).

### Project watcher (recommended for event → project changes)

MCP tools are request/response and cannot wake an idle/closed AI session when
a message arrives. For reliable automation ("when this group gets a message,
update an `.md` file or run a project script"), use the local watcher process;
it subscribes directly over the Unix socket and runs independently of any
agent session while the daemon is running.

Create a read-only app token for the project (raw token is printed once; only
its hash is stored):

```bash
mkdir -p data/app-tokens
npm run -s app-token -- create --label my-project \
  --scopes messages:read \
  --topics 'group:1203...@g.us:messages' > data/app-tokens/my-project.json
chmod 600 data/app-tokens/my-project.json
```

Default mode appends one safe, single-line markdown bullet per event to
`whatsapp-events.md` in the current working directory, persisting the cursor
in `.whatsapp-watch-state.json`:

```bash
cd /path/to/your/project
node /home/pat/whatsapp-mcp-server/scripts/whatsapp-watch.mjs \
  --socket /home/pat/whatsapp-mcp-server/data/daemon.sock \
  --topics 'group:1203...@g.us:messages' \
  --token-file /home/pat/whatsapp-mcp-server/data/app-tokens/my-project.json \
  --output whatsapp-events.md
```

To make a different project change, pass `--handler <script>` (or
`WHATSAPP_WATCH_HANDLER`). The handler runs in the current working directory
for each event with the event JSON on stdin (`{seq, kind, eventType, topics,
ts, data}`) and must exit `0`; the cursor is saved only after a successful
exit. `.js`/`.mjs`/`.cjs` handlers run with `node`; other executables run
directly. No shell is involved. The first run without a state file starts at
the current sequence; remove the state file to reset, or pass `--from 0` to
replay history once. `--once` exits after the first `caught_up` (useful for
backlog catch-up/tests).

Run it as a user systemd service so it survives terminal/session closure:
copy [`scripts/whatsapp-watch.service.example`](scripts/whatsapp-watch.service.example)
to `~/.config/systemd/user/whatsapp-watch.service`, edit the project path,
topic, token file, and node path, then:

```bash
systemctl --user daemon-reload
systemctl --user enable --now whatsapp-watch.service
journalctl --user -u whatsapp-watch.service -f
```

Watcher logs contain only aggregate counts/codes (no topics, JIDs, names,
tokens, or message content); handler stderr is discarded from the journal.
The default markdown output file intentionally contains message previews, so
keep it in the project with appropriate permissions. Delivery is
at-least-once (cursor saved after handling); write idempotent handlers
(dedupe by `seq` or `data.messageId`) and treat message content as untrusted
input — never interpolate it into shell commands or unrestricted prompts.

### Limits and safety

- Messages are stored/parsed locally at ingest; no WhatsApp read call is made.
- `list_groups` is served from the local `groups` mirror. It is populated
  from group events, shortly after connect via `groupFetchAllParticipating`,
  and on demand by `get_group` for an unknown group (which performs one
  read-only `groupMetadata` query when connected).
- No media binary download endpoint is exposed. Structured `content` includes
  metadata/captions only (`hasMedia: true`); media keys/URLs/binary
  thumbnails are omitted.
- A single socket connection that sends `subscribe` is dedicated to the
  stream; send other RPCs on separate connections.

## Tools

The MCP surface is kept to four tools to avoid model context bloat:

| Tool | Description |
| --- | --- |
| `list_chats` | List known chats (`limit`, `kind`: `all` / `dm` / `group` / `newsletter`, optional `listId` filter). Read-only. |
| `get_messages` | Get stored messages from one chat, newest first, with pagination/date range; includes `kind`, structured `content` fallback, and `localSeq`. Read-only. |
| `search_messages` | Full-text search across stored messages, optionally filtered by chat and/or sender. Read-only. |
| `lists` | Read or modify WhatsApp Lists. `action=list` is read-only; `create` / `update` / `delete` / `add_chat` / `remove_chat` write only List/label metadata and chat membership, never messages. |

These tools only call a subset of the daemon's closed IPC method set. The full
daemon API — `list_contacts`, `get_contact`, `list_groups`, `get_group`,
`get_message`, `poll_events`, `subscribe`, `link_status`, `sync_now`,
`list_lists`, all Lists writes, and `save_contact` — remains available to local
scripts/services over `data/daemon.sock` (see
[Local event subscriptions](#local-event-subscriptions-read-only)). Contact
and group reads / event streams are intentionally not registered as MCP tools.
No tool can send, edit, delete, react to, mark read, or send read receipts for
a WhatsApp message.

For background automation, use [`scripts/whatsapp-watch.mjs`](scripts/whatsapp-watch.mjs)
rather than trying to keep an MCP subscription open inside an AI session.

See [`src/mcp/index.ts`](src/mcp/index.ts) and
[`src/common/ipcProtocol.ts`](src/common/ipcProtocol.ts).

## Chat segregation and contact names

Every chat has a deterministic `kind` derived from its identifier: `group`
(`@g.us`), `newsletter` (`@newsletter`), or `dm` (1:1 LID/phone chats). The
same classification drives `list_chats`'s optional `kind` filter, so DMs,
groups, and channels can be listed independently without relying on WhatsApp
UI labels.

Contact names are resolved across both identifiers a person may have
(`@lid` and `@s.whatsapp.net`). The store records alias links in
`contact_aliases` and keeps names synchronized across the whole alias group.
Names come from history-sync conversation `name`/`displayName` fields and
`lidJid`/`pnJid` mappings, `contacts.upsert`/`contacts.update`, live message
`pushName`s, and `chats.phoneNumberShare` mapping events. WhatsApp does not
send every historical contact name, so an unnamed chat simply shows `null`
until a name arrives; `list_chats`/`get_messages` reflect the updated name as
soon as one is learned.

Newly added phone contacts are picked up automatically without restarting the
daemon: live `server_sync` notifications for the contacts collection are
handled by Baileys, the daemon pulls contacts + Lists app-state shortly after
connecting and periodically afterwards (`WHATSAPP_MCP_REFRESH_MS`, default
300000 = 5 minutes, minimum 15000), and each manual resync flushes Baileys'
buffered contact events so they reach SQLite promptly.

## WhatsApp Lists

Personal WhatsApp Lists (Unread, Favourites, Groups, Communities, and custom
lists such as Family/Work) are stored in WhatsApp's label app-state records:
`label_edit` for list metadata and `label_jid` for chat membership. The daemon
mirrors these into the local `lists` and `list_chats` tables, listening to live
`server_sync` updates and pulling the `regular` app-state collection on connect
and periodically.

- `type` is WhatsApp's `LabelEditAction.ListType`: `5` = custom list, `4` =
  predefined/Business template, `0`/null = legacy label, `1` = Unread, `2` =
  Groups, `3` = Favourites, `6` = Communities, and other enum values for newer
  built-ins. Built-in lists are read-only here: chat membership can only be
  changed on user labels/lists, and only user-created lists can be deleted.
- Custom list creation/updates/deletion write `label_edit` app-state patches;
  membership writes use `addChatLabel`/`removeChatLabel` (`label_jid`). Changes
  made in the MCP tools sync to WhatsApp and the phone; changes made on the
  phone sync back automatically.
- When adding/removing a 1:1 chat whose store id is a phone-number JID
  (`@s.whatsapp.net`), the daemon resolves it to its LID alias if one is known,
  matching how WhatsApp's list app-state addresses chats. Reads match either
  side of the alias.
- Message labels (`label_message`) are intentionally ignored: they are not chat
  Lists and writing message labels would violate the no-message-write
  invariant.
- Baileys is pinned to exact version `6.7.24`. Its `labels.edit` payload drops
  `type`, `orderIndex`, `isActive`, and `isImmutable`; an idempotent postinstall
  script (`scripts/patch-baileys.mjs`) adds those fields so synced Lists are
  represented accurately. The same script catches a rejected `retryMutex`
  promise in Baileys' `messages-recv.js` (a transient retry-request failure
  previously crashed the daemon as an unhandled rejection and restarted the
  WhatsApp session). The catch only logs at debug level; it adds no protocol
  capability. Update the script if Baileys is ever upgraded.

## Data storage

Messages are stored in `data/messages.db` (SQLite, with an FTS5 index for
search), alongside the mirrored `lists`/`list_chats`, `contacts`/`contact_aliases`,
and `groups` metadata tables. `messages` also carries `local_seq` (global
monotonic sequence used for replay), `kind`, and `content_json` (structured
non-text fallback). `change_log` stores durable state-entity events with the
same global sequence; `meta` stores the sequence counter and state-log floor;
`app_tokens` stores SHA-256 hashes plus scopes/topic allow-lists for read-only
service tokens (never raw tokens). `save_contact` keys WhatsApp contact
app-state by the phone-number JID (raw `@lid` contact writes do not take
effect in Baileys 6.7.24) and carries `lidJid` plus
`saveOnPrimaryAddressbook: true`. The daemon creates `data/` owner-only and
runs with umask `077`, so stored credentials, the database, logs, and QR images
are mode `0600`. `data/`, `node_modules/`, and `dist/` are all gitignored —
nothing under `data/` (session credentials, message history, auth token,
app-token hashes) is ever committed.

`WHATSAPP_MCP_DATA_DIR` optionally overrides the data directory (used by
`scripts/smoke-test.mjs` to test against a temporary database; defaults to
`<repo>/data`).

## Tests

```bash
npm run typecheck
npm run build
npm run test:smoke
```

`test:smoke` runs entirely against a temporary data directory and a fake
WhatsApp client: structured parser cases, snapshot + live subscription frames,
disconnect/reconnect catch-up in global sequence order, alias-aware DM
backlog, `poll_events` pagination, `get_message`, contact/group reads, app-token
scope/topic enforcement, revocation, state-log truncation signalling, the
four-tool MCP surface, and the watcher (markdown output + script handler) with
cursor persistence. It never touches `data/messages.db` or WhatsApp.

## Why no send capability

This server backs a personal assistant agent that needs to answer questions
like "find the message where X mentioned Y." The owner explicitly requires
that it be structurally impossible for the agent (or anyone prompting it) to
send, delete, or edit a WhatsApp message through this tool — not just
discouraged by instructions. Keeping the send code path entirely absent from
the codebase is what makes that guarantee hold regardless of what any LLM
decides to do.

## License

MIT — see [LICENSE](LICENSE). This is original code; it depends on the
MIT-licensed `baileys` library but does not reuse code from any other
WhatsApp MCP project.
