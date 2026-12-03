# Twelve architecture

One page: what lives where, the message contract, how to add a
platform, and what is still unfinished.

## Layer diagram

```
                  +---------------------------+
                  |  app: src/app/server.mjs  |  composition root
                  |  config, HTTP API, wiring |
                  +-------------+-------------+
                                | imports + starts
              +-----------------+-----------------+
              |                 |                 |
   transports/            core/               hooks/
   <platform>/            message.mjs         discord_bridge_
   adapter.mjs            transport.mjs       pending.sh
   (+ discord/            queue.mjs           (read-only wake
    gateway.mjs,          settings.mjs         check on the
    separate process)                          queue)
```

Dependencies point one way: `app` → `transports` → `core`.
Core never imports a transport or the app; a transport never
imports another transport. The queue and the agent worker never
see a platform-native shape — only canonical Messages.

## What lives where

| Area | Files | Owns |
| ---- | ----- | ---- |
| Core: messages | `src/core/message.mjs` | Canonical `Message` / `Place`, `normalizeMessage`, `placeForMessage`, `isDm`, `idStr` / `safeIdEqual`. No imports. |
| Core: transports | `src/core/transport.mjs` | The `Transport` interface contract and the registry (`registerTransport`, `createTransport`, `listTransports`, `hasTransport`, `TransportNotImplemented`). No platform code. |
| Core: queue | `src/core/queue.mjs` | SQLite queue (`messages` + `sends` + `meta` tables, WAL), `insertRecord` / `claimPending` / `getRecordById` / `updateRecord`, `queueCounts` / `queueDbInfo`, `compactQueue`, `loadState` / `saveState` compat shims, `state.json` first-start migration. `messages.platform` defaults to `'discord'`. |
| Core: settings | `src/core/settings.mjs` | Per-place settings (`defaults` / `dms` / `server:<id>` / `channel:<guild>:<channel>`), `loadSettings` (fresh from disk, no cache), `resolveSettings`, `decideEnqueue`, CLI for owner-only edits. |
| Transports | `src/transports/<platform>/adapter.mjs` | One adapter per platform: native ↔ canonical mapping + connection + send/reply/openDm. Each self-registers in the core registry. `memory` is a test fake (outbox + `injectMessage`). |
| App | `src/app/server.mjs` | Composition root: config loading, queue open, startup compact, transport startup, `onMessage` → `enqueueMessage` wiring, HTTP API under `/<bridge_token>/`. Exports `createServer()` for tests. |
| Hook | `hooks/discord_bridge_pending.sh` | Pure-bash wake check: read-only `sqlite3` `SELECT` on pending rows, emits a wake payload or stays silent. No HTTP, no token, never writes. |

## The canonical Message contract

Every transport converts its native message into this shape before
it enters the queue, and converts a canonical `Place` back into a
native destination when sending:

```js
{
  platform: "discord",            // 'telegram' | 'line' | 'wechat' | ...
  platform_message_id: "15779…", // native id, ALWAYS a string
  channel_id: "1354053893012848694",
  server_id: "1354053893012848691", // guild/group id, null for DMs
  is_dm: false,
  sender_id: "607091249920475157",
  sender_name: "jokernov",
  sender_display_name: "Joker",
  text: "hello Twelve",
  mentioned: false,               // Twelve was mentioned / addressed
  reply_to: null,                 // { message_id, sender_id, sender_name, text }
  attachments: [],                // [{ id, filename, content_type, size, url, local_path, downloaded }]
  timestamp: "2026-12-03T05:00:00.000Z",
}
```

Queue records are this Message plus queue fields (`id`,
`message_id`, `guild_id`, `status`, `claimed_at`, `replied_at`,
`acked_at`, `reply_text`, `created_at`, `updated_at`,
`platform`). **All ids are digit strings, never `Number()`**:
Discord snowflakes exceed the JS safe integer (2^53 − 1), so
`Number()` silently loses precision. Use `idStr` /
`safeIdEqual` from `message.mjs`.

A `Place` is `{ kind: 'dm' | 'guild' | 'channel', server_id,
channel_id }` — where a message came from and where a reply goes
back to (`placeForMessage`).

## Ingress → queue → reply flow

1. A transport receives a native message and maps it to a
   canonical Message (`map<Platform>MessageToCanonical`).
2. It calls its `onMessage` handler, which `server.mjs` wired to
   `enqueueMessage()`.
3. `enqueueMessage()` drops the bot's own messages (discord:
   `sender_id === bot_id`) and any other bot sender's messages
   (`sender_is_bot`, Discord `author.bot` — item 1, 2026-12-03),
   dedupes on `(message_id, platform)`, loads settings fresh,
   resolves them for the message's place, and applies
   `decideEnqueue` (`who.replies`, plus the DM policy
   `who.dms_from` against the owner id and the seen-in-guild set
   kept in the queue DB's `meta` table). A bot's @ never counts as
   addressed either (item 2): `mentioned` is only derived from a
   human sender. Skipped messages are never queued.
4. Accepted messages are inserted as `pending` and archived
   (JSONL, inbound) next to the DB.
5. The wake hook sees the pending row and wakes the worker. The
   worker claims it (`GET /pending`, 900s lease, expired claims
   reclaimed first) and replies (`POST /reply`), which routes by
   the record's `platform` through the registry, marks the record
   `replied`, and archives the outbound message. The duplicate-send
   gate (sha256 fingerprint, 120s window, `409`) sits in front of
   every send.

## How to add a platform (5 steps)

1. **Implement the Transport** in
   `src/transports/<name>/adapter.mjs`:
   `create<Name>Transport(config)` returning `{ platform,
   connect, disconnect, send, reply, openDm, onMessage,
   isConnected }` per `src/core/transport.mjs`. Until the
   platform is real, `connect()` / `send()` / `reply()` /
   `openDm()` throw `Error('not implemented yet')`.
2. **Add the mapping**: pure functions between the platform's
   native message and the canonical `Message` (and the send-side
   builder), keeping all ids as digit strings.
3. **Register it**: self-register in the adapter module (dynamic
   `registerTransport` import, as the existing adapters do), add
   the platform to the `transports` section of
   `config.example.json`, and to the `PLATFORMS` list in
   `src/app/server.mjs`.
4. **Add adapter tests** in `tests/test-<name>.mjs` (mapping,
   send/reply over a mock, stub errors) and run `npm test`.
5. **Document its ingress/auth**: how messages arrive (Gateway
   socket, long-poll, webhook), where its token lives, and any
   platform limits — in `README.md` and here.

## Known limits / follow-ups

- **Full-table `loadState()` still exists in the Discord legacy
  Gateway path.** `src/transports/discord/gateway.mjs` keeps its
  own internal queue/settings and a full-table `loadState()` /
  `saveState()` shim, and its `/pending` / `/reply` / `/ack`
  handlers still use it (bounded in practice by
  `terminal_cap` + retention, but still a full-table load).
  `server.mjs` avoids it entirely — all of its queue access is
  targeted SQL via `claimPending` / `getRecordById` /
  `updateRecord` / `queueCounts` (see the comment at the top of
  `server.mjs`). Next extraction step: move Gateway ingress onto
  the core queue (`enqueueMessage` + `deliverCanonical`) and
  delete the duplicate queue/settings code in `gateway.mjs`.
- **Discord ingress still runs via `gateway.mjs` as a separate
  process** (Gateway WebSocket). `server.mjs` owns the REST side
  and the HTTP API only.
- **Telegram / LINE / WeChat are stubs** (mapping done, transport
  methods throw `not implemented yet`).
- **Snowflake ids as strings** — see the contract above.
- **Settings keys not all consumed yet**: `who.replies` and
  `who.dms_from` gate enqueueing; `limits` / `proactive` /
  `privacy` / `media` / `style` are stored and resolved but not
  yet enforced by reply logic.
