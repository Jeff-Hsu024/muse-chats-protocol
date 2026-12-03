# Wake behaviour

How a Discord message becomes a worker wake-up, what the worker
sees, and the filters that keep the loop quiet. This is the
operator-facing contract for the path:

```
MESSAGE_CREATE → enqueue gate → queue (pending) → wake hook → worker
                                                    ↑ 5s poll
```

## The poll

- The wake hook (`hooks/discord_bridge_pending.sh`) polls the
  queue DB **every 5 seconds** (the hooks runtime minimum; the
  `wake.poll_interval_secs` config value documents the intent and
  is clamped to 5–3600 by `loadWakeConfig`).
- The hook is **read-only on the queue**: one `SELECT … FROM
  messages WHERE status='pending' ORDER BY id LIMIT n` over a
  `mode=ro` connection. It never claims, never writes the DB, and
  never sees the bridge token. Its only writes are small state
  files under `~/hooks/state/` (gateway supervisor bookkeeping and
  the channel cooldown below).
- A missing / unreadable / corrupt `queue.db` is silent, never an
  error wake.
- The same poll also supervises the server process: if
  `src/app/server.mjs` is down, the hook restarts it via
  `scripts/recover.sh` (at most one attempt per 60s; only 5 failed
  starts in a row wake a human). A dry run never starts anything.

## The wake payload

When pending rows exist (and survive the cooldown), the hook wakes
the worker with one payload carrying every pending row it may
claim:

```json
{ "count": 3, "ids": [5, 9, 12],
  "records": [{ "id": 5, "platform": "discord",
                "channel_id": "1354053893012848694",
                "guild_id": "1354053893012848691",
                "is_dm": 0, "sender_id": "607091249920475157",
                "mentioned_bot": 0 }, …],
  "by_channel": { "1354053893012848694": 2, … },
  "by_platform": { "discord": 3 },
  "dm_count": 1, "guild_count": 2,
  "cooldown_channels": ["1354053893012848699"] }
```

- `count` is capped by `queue.hook_wake_limit` (config, default
  100, clamped 1–1000). Rows beyond the cap stay pending and ride
  the next wake.
- `records` carries place + platform per row so the worker knows
  where each message lives without a second lookup. Platform-native
  ids (`channel_id`, `guild_id`, `sender_id`, `cooldown_channels`)
  are JSON **strings** — Discord snowflakes exceed the JS safe
  integer, so a bare JSON number would round on `JSON.parse` and
  could target the wrong channel. Local SQLite record ids (`id`,
  `ids`) and counts stay numeric. `guild_id` is `null` for DMs.
  Compatibility: this is a breaking change from the earlier
  numeric shape — consumers must read these fields as strings
  and never pass them through `Number()`.
- `cooldown_channels` appears only when some channels were
  suppressed by the cooldown (below) while others woke.

## Claiming: the 900s lease

- The worker claims with `GET /<bridge_token>/pending` (optional
  `limit`, `channel_id`, `is_dm`, `platform` filters). Claiming
  flips rows to `processing` with `claimed_at = now` — a **900
  second lease**. Only the claimer replies; everyone else sees the
  row as taken.
- Before each claim, expired leases are reclaimed: a `processing`
  row whose `claimed_at` is older than 900s (or null) returns to
  `pending`, so a crashed worker never strands a message.
- `GET /pending?channel_id=<id>&idle_only=1` claims only when no
  row in that channel is currently `processing` — the "one
  conversation at a time per channel" mode. `idle_only=1` without
  `channel_id` is a 400.
- A reply (`POST /reply`) marks the row `replied`; `POST /ack`
  marks it `acked` without sending. Terminal rows are compacted
  away by retention (see `queue` config), never while pending or
  processing.

## What never reaches the queue (enqueue gate)

`decideEnqueue` (src/core/settings.mjs) plus the server's own
checks drop, in a fixed precedence (issue #5 — deterministic
metadata first, word-list inference last):

1. The bot's own messages, and **any bot sender** (Discord
   `author.bot`, incl. webhooks) — item 1. Bot messages never
   enqueue in any mode.
2. `who.replies = off` drops everything.
3. DM access (`who.dms_from`): an unauthorised DM sender is
   dropped. A permitted DM is addressed to this bot by
   definition, so it enqueues — greeting suppression never
   applies in a DM.
4. Addressing (guild, human senders): a message that @s this
   bot, @s everyone, or replies to one of this bot's messages
   is addressed to us and is retained per the configured mode;
   a message that @s only someone else, or replies to someone
   else's message without @-ing this bot, is addressed to them,
   not us — dropped.
5. **Greeting suppression** (item 3, Phase 2; `greeting.suppress_unaddressed`,
   default `true`): only for guild messages that are NOT
   addressed to us and carry no attachments — a message whose
   entire content is a greeting or acknowledgement — 「你好」,
   「收到，謝謝」, "hello", "thank you", "👍", an unaddressed
   bare ping — is acked by silence: it never enters the queue,
   so it never wakes anyone. Anything with substance (a
   question, a request, an attachment, even a bare link)
   defeats the short-circuit; bare answers ("yes" / "no")
   are never treated as greetings. The matcher
   (`isGreetingOnly`) is a closed word list across zh/en/ja/ko
   and fails open toward waking. Assumption, per the proposal's
   "只 ack、不喚醒": ingress has no separate ack channel, so not
   queueing is the ack-equivalent — the same treatment bot
   senders get. Set `greeting.suppress_unaddressed` to `false`
   per place to turn the suppression off.
6. `who.replies`: `when-addressed` admits guild messages only
   when addressed (above); `conversational` admits everything
   left; DM senders are filtered by `who.dms_from`.

## Greeting suppression vs acknowledgement / approval

Greeting suppression is about **unaddressed chatter**, not
about confirmations. A human replying "OK" / "好的" /
"沒問題" to a bot question, a bare `@agent` or `@everyone`
roll call, or any permitted DM greeting is an
acknowledgement/approval addressed to this bot — it enqueues
and wakes the worker (one record), so a coordinator waiting
for a human confirmation is never left hanging. Only a
greeting that nobody addressed to this bot — a bare "早安"
in a channel, an unaddressed "收到，謝謝" — is suppressed.
Bot greetings are always blocked (rule 1), and `who.replies =
off` still drops everything, including confirmations.

## Addressing and @everyone (roll call)

- A human message counts as **addressed** when it @s this bot
  (`<@id>` / mentions array), replies to one of this bot's
  messages, or **@s everyone/@here** (`mention_everyone`). A roll
  call is addressed to everyone, including this bot, so it passes
  `when-addressed` and is never caught by the "@ someone else"
  filter.
- A **bot's** @ — including a bot's @everyone — never counts as
  addressed (item 2); bot senders are dropped by rule 1 anyway.
- In `conversational` mode every non-filtered human message
  enqueues, addressed or not; in `when-addressed` mode only
  addressed ones do. DMs always count as addressed (subject to
  `who.dms_from`).

## Channel cooldown (merged wake, item 4)

All pending rows of a channel already ride in a single wake
payload, so "merging" is inherent; the cooldown stops the same
unclaimed rows from re-waking the worker every 5 seconds.

- After a wake includes a guild channel, that channel is not
  woken again for `queue.hook_cooldown_secs` (config, default
  **120**, clamped 0–3600; `0` disables the cooldown) while every
  pending row in it was already carried by the earlier wake.
- A **newer pending row** in the channel breaks the cooldown
  immediately — new content always wakes.
- **DM channels are exempt**, and so is any channel holding a
  pending message from the **owner** (`owner_user_id` in config):
  the owner's messages never wait out a cooldown.
- If every pending channel is suppressed, the hook stays silent
  (`discord pending in cooldown`). Suppressed channels are named
  in `cooldown_channels` when a wake does fire for others.
- State is one small file per (gateway home, channel) under
  `~/hooks/state/discord-bridge-cooldown/` (override the root with
  `TWELVE_HOOK_STATE_DIR`), containing the last wake epoch and the
  max queue id it carried. Dry runs neither read-apply nor write
  cooldown state — they report the unfiltered pending set.

## Typing indicator

`POST /<bridge_token>/typing { channel_id, platform? }` asks the
transport to show "typing…" in that channel (Discord:
`POST /channels/{id}/typing`, ~10s or until a message lands), so a
long multi-chunk reply does not look stalled. It answers 200
`{ ok: true }`, 400 without `channel_id`, 503 when the platform
is not connected or has no typing concept. Typing is cosmetic:
a failure never blocks a reply (the endpoint reports 502 and the
worker decides).

## Reply observability

`POST /reply` and `POST /send` answer with the **full chunk
list**: `message_id` is the first chunk's id (backwards
compatible) and `message_ids` carries every chunk's id in send
order, so a multi-chunk reply can be confirmed complete. The
outbound archive entry records the same `message_ids` array.
