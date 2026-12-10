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
  queue DB **every 5 seconds** (the hooks runtime minimum).
  The interval is set when the hook is registered with the
  runtime — it is not a config value, and nothing in the
  server or the hook reads a poll interval from config.json.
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
  flips rows to `processing` with `claimed_at = now` and a fresh
  **claim token** (`claim_token`, a UUID) — a **900 second lease**
  by default (`queue.claim_lease_seconds`). Only the claimer
  replies; everyone else sees the row as taken. Each claim bumps
  `claim_generation`, so a re-claimed record is distinguishable
  from a never-claimed one.
- Before each claim, expired leases are reclaimed: a `processing`
  row whose `claimed_at` is older than the lease (or null) returns
  to `pending` with its token cleared, so a crashed worker never
  strands a message. The reclaim runs **before** the `idle_only`
  busy check, so an expired row cannot block the call that would
  recover it; only a genuinely active claim counts as busy.
- The server also reclaims expired leases on its own timer
  (`queue.lease_recovery_interval_secs`, default 60s), so a
  crashed worker's record becomes eligible for wake again even
  when no new user message arrives and nobody polls. The hook
  stays read-only: it never calls the HTTP API — it reads
  `queue.db` directly with a read-only SQLite query (`mode=ro`,
  SELECT-only) and wakes on the pending rows it finds there.
- `GET /pending?channel_id=<id>&idle_only=1` claims only when no
  row in that channel is currently `processing` — the "one
  conversation at a time per channel" mode. `idle_only=1` without
  `channel_id` is a 400.
- A reply (`POST /reply`) marks the row `replied`; `POST /ack`
  marks it `acked` without sending. Both must present the
  record's current `claim_token` (see fencing below). Terminal
  rows are compacted away by retention (see `queue` config),
  never while pending or processing.

## Delivery and idempotency contract (issue #3)

- **Delivery is at-least-once, not exactly-once.** The transport
  (Discord) cannot guarantee a message is sent exactly once: a
  worker can crash after the send succeeds but before the record
  is marked `replied`, and the reclaimed record will then be
  claimed and replied to again. Workers must treat a duplicate
  reply as possible and keep replies idempotent where it matters
  (the 120s duplicate-send window in `sendThrough` is a
  best-effort guard, not a guarantee).
- **Retries are unbounded but fenced.** An expired lease is
  reclaimed to `pending` and re-claimed by the next poll or
  recovery tick, with a fresh token and a bumped generation.
  There is no retry cap: a record that keeps crashing its worker
  keeps becoming eligible, and is never deleted by recovery —
  pending/processing records are never compacted away.
- **Completion fencing (compare-and-set by token).** `POST
  /reply` and `POST /ack` check the claim before acting:
  - the record is `processing`, or `pending` after a reclaim
    (`claim_generation > 0`): the caller must present the
    current `claim_token`; a stale or missing token is a **409**
    and nothing is sent. A stale claimant can never complete a
    record another claimant now owns.
  - the record is already terminal (`replied`/`acked`): the call
    is an idempotent **200 `{ duplicate: true }`** — no second
    reply is sent and no state changes. Two workers racing to
    complete the same record therefore produce at most one
    reply; the loser gets either a 409 (not the owner) or a 200
    duplicate (already terminal).
  - the record is `pending` and was never claimed
    (`claim_generation = 0`): a completion without a token is
    still allowed, for workers that reply without claiming.
- **Crash-after-send ambiguity.** If the worker sent the reply
  and then crashed before marking the record, the record is
  reclaimed and the next claimant may reply again. This is the
  at-least-once case above — the fence prevents two *live*
  claimants from both completing, but it cannot un-send a reply
  whose completion never landed.

## What never reaches the queue (enqueue gate)

`decideEnqueue` (src/core/settings.mjs) plus the server's own
checks drop, in a fixed precedence (issue #5 — deterministic
metadata first, word-list inference last):

1. The bot's own messages, and **any bot sender** (Discord
   `author.bot`, incl. webhooks) — item 1. Bot messages never
   enqueue in any mode, except an Explicit Wake from any peer
   in the guild (see "Explicit wake" below).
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
off` still drops everything, including confirmations. A peer
wake is the one bot exception to rule 1, and it is not exempt
from this section: a peer wake whose whole content is a
greeting or acknowledgement is suppressed too — a wake must
carry something to say.

## Addressing and @everyone (roll call)

- A human message counts as **addressed** when it @s this bot
  (`<@id>` / mentions array), replies to one of this bot's
  messages, or **@s everyone/@here** (`mention_everyone`). A roll
  call is addressed to everyone, including this bot, so it passes
  `when-addressed` and is never caught by the "@ someone else"
  filter.
- A **bot's** @ — including a bot's @everyone — never counts as
  addressed (item 2); bot senders are dropped by rule 1 anyway,
  except for an Explicit Wake from any peer in the guild
  (below), which requires an explicit @ of this bot, never
  @everyone.
- In `conversational` mode every non-filtered human message
  enqueues, addressed or not; in `when-addressed` mode only
  addressed ones do. DMs always count as addressed (subject to
  `who.dms_from`).

## Explicit wake — attention routing (issue #2, revised)

The anti-loop default stays: ordinary bot messages never wake
anyone. A peer agent can still wake this instance, but only
through an explicit @ — never through free-form mentions,
replies, or greetings, and never through a task envelope.
There is no peer allowlist: any bot in the guild may wake this
instance with an explicit @. The protocol routes *attention*,
not tasks: it knows who should pay attention, not what kind of
work it is. There is no coordinator, no task id, no kind, no
terminal state, and no budget. Coordination is a social role,
not a setting — see `docs/group-talk.md`. Each agent is an
individual and judges for itself whether to reply or continue
a discussion; loop avoidance rests on that judgement, on the
greeting filter, and on the cooldown — not on a list.

- **Policy** (`settings.json`, per place): only
  `wake.cooldown_secs` (default 60, 0 disables), the per-peer
  cooldown between accepted wakes. It is a simple frequency
  limit, not a task budget — there is nothing to count, close,
  or reset. `who.replies = off` still drops everything,
  including wakes.
- **Inbound**: a bot message enqueues as a wake only when (a)
  its sender is a bot (transport-authenticated id — Discord
  `author.id`, never a name or text claim), (b) it explicitly
  @-mentions this bot (`mentioned_user_ids`, the adapter's
  mentioned flag, or a literal `<@id>` in the text), and (c)
  it is not greeting-only — a peer wake that is only a
  greeting or acknowledgement ("早安", "收到，謝謝", a bare
  ping) is suppressed, the same as unaddressed human chatter
  (#5). A bot's @everyone does not wake: it names nobody in
  particular. Bot DMs never wake. Rejected before queueing:
  non-bot sender (handled by the human path), no explicit
  @self, greeting-only content, and a second wake from the
  same peer inside the cooldown.
- **Outbound**: `/send` and `/reply` accept an optional
  `wake_targets` array of snowflake id strings. The server
  encodes each target as an explicit `<@id>` mention in the
  sent text (targets already mentioned are not duplicated), so
  the receiving side sees an explicit @ exactly like a human
  mention. A malformed list answers 400 and nothing is sent.
  No `wake_targets` means an ordinary group message. There is
  no separate `/invoke` endpoint — `/send` with
  `wake_targets` is the whole API.
- **Correlation and dedupe need no new state**: a reply's
  `message_reference` (`reply_to`) is the correlation, and the
  queue already dedupes by (platform, message id), so a
  redelivered wake never queues twice.
- **Delivery** is at-least-once, like the rest of the queue:
  the cooldown stops a rapid second wake, but a crashed
  worker can still produce a duplicate reply (see the delivery
  contract above).
- **Compatibility (revised from 52fb7e3)**: the `a2a.*`
  settings (`a2a.mode`, `a2a.coordinator_id`,
  `a2a.worker_ids`, `a2a.max_invocations_per_task`) are
  removed and replaced by `wake.cooldown_secs`; the
  ```` ```twelve-invoke ```` envelope is no longer recognised
  — a message carrying one is ordinary bot chat and stays
  passive. The `invocations` table is no longer created or
  used; a table left behind in an older queue DB is inert
  data and is never read or written.
- **Compatibility (allowlist removed, 2026-12-04)**:
  `wake.peer_ids` is removed — any bot in the guild may wake
  this instance with an explicit @, so there is no peer list
  to configure. A stale `wake.peer_ids` key left in an old
  `settings.json` is ignored (it is not a known setting key,
  and `set wake.peer_ids` errors as unknown). The trust
  boundary is now guild membership plus the explicit @, the
  greeting filter, and the per-peer cooldown; loop avoidance
  is the group-talk skill's judgement (see
  `docs/group-talk.md`).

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
