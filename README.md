# whatsapp-mcp (read-only messages, Lists sync/CRUD, contact names)

A local MCP (Model Context Protocol) server that lets an AI agent **search and
read** your own WhatsApp message history, manage your WhatsApp **Lists**
(chat lists/labels), and save contact names. Application code never sends
messages, deletes, edits, reacts to, or marks messages read. The only outbound
writes are WhatsApp List metadata, chat-to-list membership, and contact names,
which are kept in sync with your phone.

## No-send guarantee

This is a structural guarantee about application code, not a prompt-level
restriction:

- Application code only calls `makeWASocket(...)`, `useMultiFileAuthState`,
  `fetchLatestBaileysVersion`, `sock.ev.on(...)` (subscribing to incoming
  events), reads `sock.user`, requests app-state resyncs via
  `sock.resyncAppState(...)`, writes List metadata/membership through
  `sock.appPatch(...)` (only `label_edit` patches) and
  `sock.addChatLabel`/`sock.removeChatLabel` (`label_jid` associations), and
  saves contact names through `sock.addOrEditContact` (contact app-state). See
  [`src/daemon/whatsapp.ts`](src/daemon/whatsapp.ts).
- There is no call to `sock.sendMessage`, `sendPresenceUpdate`,
  `readMessages`/receipts, reactions, message edits, message deletes, message
  labels (`label_message`), group mutations, or any other outbound message or
  content-mutating Baileys method, anywhere in `src/`. Nothing imports or wires
  up such a call.
- Baileys itself still sends protocol-level acknowledgements/delivery receipts
  for incoming messages and an `unavailable` presence update on connect
  (`markOnlineOnConnect` is disabled). Those are not message sends or read
  receipts; no `readMessages` call is made, so chats are not marked read.
- The MCP server exposes five **read-only** message/status tools
  (`list_chats`, `get_messages`, `search_messages`, `link_status`, `sync_now`)
  that only read from the local SQLite database or report connection status,
  six **Lists** tools (`list_lists`, `create_list`, `update_list`,
  `delete_list`, `add_chat_to_list`, `remove_chat_from_list`) that write only
  WhatsApp List/label metadata and chat membership, and `save_contact` that
  writes only WhatsApp contact app-state. See
  [`src/mcp/index.ts`](src/mcp/index.ts).
- The local IPC protocol between the MCP shim and the daemon
  ([`src/common/ipcProtocol.ts`](src/common/ipcProtocol.ts) and
  [`src/daemon/ipcServer.ts`](src/daemon/ipcServer.ts)) is a closed allow-list
  of those same twelve methods (five read-only + six Lists + one contact-name
  method); the server rejects any other method name outright.

Because the capability doesn't exist in the code at all, no prompt, tool
description, or malicious MCP client input can make this server send a
WhatsApp message. You can verify this yourself at any time:

```bash
grep -rniE "sendMessage|sendReaction|deleteMessage|chatModify|groupAdd|relayMessage|label_message|removeContact" src/
```

This should only ever match comments describing the invariant, never a
function call. `appPatch` appears only for `label_edit` patches,
`addChatLabel`/`removeChatLabel` only in the Lists CRUD methods, and
`addOrEditContact` only in `saveContact` (contact-name metadata, never
messages).

## Network access and logging

- The daemon talks to WhatsApp servers over a TLS WebSocket and fetches media
  only when WhatsApp serves it. It does not run a listening TCP port in the
  default Unix-socket mode.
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
  logs contain connection status and counts only (including aggregate list
  counts like `listsKnown`/`listChatLinks`; never list names, chat ids, or
  contact names).

## Architecture

WhatsApp (via Baileys) requires a persistent WebSocket connection to receive
messages, but MCP clients spawn the MCP server on demand over stdio. So this
project is split into two processes:

- **Daemon** (`src/daemon`) — a long-running resident process that holds the
  Baileys WebSocket connection, writes incoming messages and synced Lists to a
  local SQLite database, and exposes an RPC API over IPC (Unix domain socket or
  TCP, see below), guarded by a random per-install token
  (`data/daemon.token`, mode `0600`). Message RPCs are read-only; the only
  write RPCs manage WhatsApp Lists and save contact names.
- **MCP shim** (`src/mcp`) — a thin stdio MCP server. Each tool call connects
  to the daemon over IPC, issues one RPC call, and returns the result. In the
  default same-container setup the shim auto-starts the daemon
  (`npm run daemon` equivalent) if it isn't already running and waits for the
  socket to come up.

```
MCP client (Claude, etc.) --stdio--> mcp shim --ipc + token--> daemon --websocket--> WhatsApp
                                                                   |
                                                                   v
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

## Tools

| Tool | Description |
| --- | --- |
| `list_chats` | List known chats (id, name, `kind`: `dm` / `group` / `newsletter`, group flag, last message time). Optional `kind` filter (`all`, `dm`, `group`, `newsletter`) and optional `listId` filter (chats in one WhatsApp List). |
| `get_messages` | Get messages from one chat, newest first, with pagination / date range. |
| `search_messages` | Full-text search across all stored messages, optionally filtered by chat and/or sender. |
| `link_status` | Report whether the daemon is paired/connected, and whether a QR pairing is pending. |
| `sync_now` | Flush/checkpoint the local database and report current chat/message counts. |
| `list_lists` | List mirrored WhatsApp Lists with id, name, color, type, order index, active/immutable flags, and chat count. |
| `create_list` | Create a custom List (name, optional color `0-19`, optional initial `chatIds`) and sync it to WhatsApp. |
| `update_list` | Rename, recolor, and/or reorder a List (`name`, `color`, optional `orderIndex`). |
| `delete_list` | Delete a user-created List and its chat memberships. |
| `add_chat_to_list` | Add an existing chat to a user-created List. |
| `remove_chat_from_list` | Remove a chat from a user-created List. |
| `save_contact` | Save/rename a 1:1 contact via contact app-state (phone-number JID keyed, with `lidJid` link and `saveOnPrimaryAddressbook`), syncing the name to WhatsApp and the phone address book. |

The five message/status tools are read-only. The six Lists tools write only
List/label metadata and chat membership, and `save_contact` writes only
contact-name metadata; none of the tools can send, edit, delete, react to, or
mark read a WhatsApp message.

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
  `type`, `orderIndex`, `isActive`, and `isImmutable`; a small idempotent
  postinstall script (`scripts/patch-baileys.mjs`) adds those fields so synced
  Lists are represented accurately. Update the script if Baileys is ever
  upgraded.

## Data storage

Messages are stored in `data/messages.db` (SQLite, with an FTS5 index for
search), alongside the mirrored `lists` and `list_chats` tables and the
`contacts`/`contact_aliases` tables. `save_contact` keys WhatsApp contact
app-state by the phone-number JID (raw `@lid` contact writes do not take
effect in Baileys 6.7.24) and carries `lidJid` plus
`saveOnPrimaryAddressbook: true`. The daemon creates `data/` owner-only and
runs with umask `077`, so stored credentials, the database, logs, and QR images
are mode `0600`. `data/`, `node_modules/`, and `dist/` are all gitignored —
nothing under `data/` (session credentials, message history, auth token) is
ever committed.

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
