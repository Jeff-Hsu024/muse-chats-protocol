/**
 * Explicit Wake / attention routing (issue #2, revised).
 *
 * The protocol routes attention, not tasks. A peer agent wakes
 * this instance by sending an ordinary Discord message that
 * explicitly @-mentions this bot. There is no allowlist, no
 * envelope, no task id, no kind, no terminal state, no budget,
 * and no coordinator: any peer may wake any peer, and
 * coordination is a social role (see docs/group-talk.md), not
 * a setting. Each agent is an individual and judges for itself
 * whether to reply or continue a discussion.
 *
 * Trust boundary (no allowlist): the only bots that can reach
 * this instance are the ones in the guild, and only an explicit
 * @ of this bot counts as a wake. Loop prevention is the
 * group-talk skill's judgement, the greeting filter (a
 * greeting-only / ack-only wake carries no content), and the
 * per-(sender, recipient) cooldown — not a list.
 *
 * Inbound admission (checked by server.mjs, in the #5
 * precedence order):
 *   - `who.replies = off` drops everything, including wakes.
 *   - Bot DMs never wake (a DM is addressed to the bot by
 *     definition, but only for human senders).
 *   - The sender must be a bot (its transport-authenticated
 *     id, never a name or text claim) — any bot in the guild
 *     may wake; there is no peer list to be on.
 *   - The message must explicitly @ this bot
 *     (`mentioned_user_ids`, the `mentioned` / `mentioned_bot`
 *     flag, or a literal `<@id>` in the text). A bot's
 *     @everyone does NOT wake — it names nobody in particular.
 *   - A greeting-only / ack-only wake carries no content and is
 *     suppressed, the same as unaddressed human chatter (#5).
 *   - A per-(sender, recipient) cooldown (`wake.cooldown_secs`,
 *     default 60s) is the only rate limit: a second wake from
 *     the same peer inside the cooldown is dropped. It is a
 *     frequency limit, not a task budget — there is nothing to
 *     count, close, or reset.
 *
 * Correlation needs no field: a reply's `message_reference`
 * (`reply_to`) is the correlation. Dedupe needs no table: the
 * queue already dedupes by (platform, message_id).
 *
 * Outbound encoding: `/send` (and `/reply`) accept an optional
 * `wake_targets` array of snowflake strings. The server encodes
 * each target as an explicit Discord mention (`<@id>`) in the
 * sent text, so the receiving side sees it in `mentions` /
 * `mentioned_user_ids` exactly like a human @. No
 * `wake_targets` means an ordinary group message.
 *
 * Node stdlib only. Pure functions, except the cooldown map
 * the caller owns (one Map per server instance).
 */

const SNOWFLAKE_RE = /^\d+$/;

/** Explicit @s on a record, as digit strings. */
export function mentionedUserIdsOf(record) {
  const out = [];
  const add = (id) => {
    if (id == null) return;
    const s = String(id);
    if (s && !out.includes(s)) out.push(s);
  };
  if (Array.isArray(record?.mentioned_user_ids)) {
    for (const id of record.mentioned_user_ids) add(id);
    return out;
  }
  if (Array.isArray(record?.mentions)) {
    for (const m of record.mentions) add(m?.id);
  }
  if (typeof record?.text === "string") {
    for (const m of record.text.matchAll(/<@!?(\d+)>/g)) add(m[1]);
  }
  return out;
}

/**
 * True when the message explicitly @-mentions this bot: an
 * explicit @ of the bot id (mentions list, adapter flag, or
 * literal `<@id>` in the text). A bot's @everyone is NOT an
 * explicit @ of this bot — it names nobody in particular.
 */
export function mentionsSelf(record, botId) {
  if (!record || typeof record !== "object" || botId == null) return false;
  const self = String(botId);
  if (!self) return false;
  if (mentionedUserIdsOf(record).includes(self)) return true;
  // The adapter's mentioned flag is only derived for human
  // senders, so for bot senders it is normally false — but a
  // canonical record (or a queue record) may already carry it.
  // A bare flag must not count when the message @everyone: the
  // flag is also set by @everyone, which names nobody in
  // particular. An explicit @self would already have returned
  // true above via mentioned_user_ids or a literal `<@id>`.
  if (record.mention_everyone === true) return false;
  if (record.mentioned === true || record.mentioned_bot === true) return true;
  return false;
}

/**
 * Static peer-wake admission (no greeting check, no cooldown —
 * the caller applies those in precedence order). Returns
 * { ok: true } or { ok: false, reason }.
 *
 * `settings` is the resolved per-place settings for the
 * message's place; it is no longer consulted here — there is no
 * peer list, so admission depends only on the message and this
 * instance's id. The parameter is kept so callers and tests do
 * not change shape. `botId` is this instance's own id.
 */
export function isPeerWakeCandidate(record, settings, botId) {
  void settings;
  if (!record || typeof record !== "object") return { ok: false, reason: "no record" };
  const isDm = record.is_dm === true || record.kind === "dm";
  if (isDm) return { ok: false, reason: "bot DMs never wake" };
  const senderIsBot =
    record.sender_is_bot === true ||
    record.author_is_bot === true ||
    (record.author != null && typeof record.author === "object" && record.author.bot === true);
  if (!senderIsBot) return { ok: false, reason: "not a bot sender" };
  const sender = record.sender_id != null ? String(record.sender_id) : "";
  if (!sender) return { ok: false, reason: "no sender id" };
  if (!mentionsSelf(record, botId)) {
    return { ok: false, reason: "no explicit @ of this bot" };
  }
  return { ok: true };
}

/**
 * Per-(sender, recipient) cooldown. `lastWakeBySender` is a Map
 * (sender id -> epoch seconds of the last ADMITTED wake) owned
 * by the caller; the recipient is always this instance, so the
 * sender id alone is the pair key. Returns true and records
 * `nowSecs` when the wake is admitted, false when it falls
 * inside the cooldown (and records nothing). A cooldown of 0
 * disables the limit.
 */
export function wakeCooldownAdmit(lastWakeBySender, senderId, nowSecs, cooldownSecs) {
  const cooldown = Number.isInteger(cooldownSecs) && cooldownSecs > 0 ? cooldownSecs : 0;
  if (cooldown === 0) return true;
  const sender = String(senderId);
  const last = lastWakeBySender.get(sender);
  if (last !== undefined && nowSecs - last < cooldown) return false;
  lastWakeBySender.set(sender, nowSecs);
  return true;
}

/**
 * Validate `wake_targets` (optional, from a /send or /reply
 * body) and encode each target as an explicit Discord mention
 * in the text. Returns { ok: true, text } or
 * { ok: false, error }. Targets already mentioned in the text
 * are not duplicated; an absent/empty list leaves the text
 * untouched. Validation is structural only — any snowflake id
 * may be mentioned, no restriction on who the sender may wake.
 */
export function encodeWakeTargets(text, wakeTargets) {
  const base = typeof text === "string" ? text : "";
  if (wakeTargets === undefined || wakeTargets === null) return { ok: true, text: base };
  if (!Array.isArray(wakeTargets)) {
    return { ok: false, error: "wake_targets must be an array of snowflake id strings" };
  }
  const targets = [];
  for (const t of wakeTargets) {
    if (typeof t !== "string" || !SNOWFLAKE_RE.test(t)) {
      return { ok: false, error: "wake_targets must be snowflake id strings" };
    }
    if (!targets.includes(t)) targets.push(t);
  }
  let out = base;
  for (const id of targets) {
    if (!out.includes(`<@${id}>`) && !out.includes(`<@!${id}>`)) {
      out = out === "" ? `<@${id}>` : `${out} <@${id}>`;
    }
  }
  return { ok: true, text: out };
}
