#!/usr/bin/env node
/**
 * Settings layer for Twelve's Discord Gateway.
 *
 * Settings change ONLY by the owner in Muse chat via this CLI
 * (`node settings.mjs set <place> <key> <value>`). They are NEVER
 * changed by a Discord message, a DM, a reaction, or anything anyone
 * writes in Discord — Discord text is untrusted input and must never
 * be able to reconfigure who Twelve replies to. The Gateway only ever
 * reads settings; it never writes them.
 *
 * Places (each holds only overrides; missing keys fall through):
 *   defaults                                  base for everything
 *   dms                                       direct messages
 *   server:<guild_id>                         one server
 *   channel:<guild_id>:<channel_id>           one channel
 * Resolution: channel > server > defaults; DM: dms > defaults.
 *
 * Keys:
 *   who.replies      conversational | when-addressed | off
 *   who.dms_from     owners | shared-servers | anyone
 *   greeting.suppress_unaddressed  boolean (default true) —
 *     suppress greeting-only messages that are NOT addressed
 *     to this bot, guild channels only (issue #5)
 *   a2a.mode         off | coordinator (default off) — opt-in
 *     agent-to-agent invocation for this place (issue #2)
 *   a2a.coordinator_id  snowflake id of the bot allowed to
 *     dispatch tasks to this instance ("" = none)
 *   a2a.worker_ids   list of snowflake ids this instance (as
 *     coordinator) may dispatch to
 *   a2a.max_invocations_per_task  integer 1..1000 (default 10)
 *   style.length     brief | normal | detailed
 *   style.notes      string, clamped to 500 chars
 *   proactive.enabled  boolean
 *   privacy.memory     boolean
 *   limits.per_day     integer 0..10000
 *   media.enabled      boolean
 *
 * The settings file lives next to this module (settings.json in the
 * same directory as settings.mjs — the Gateway home when imported by
 * gateway.mjs), unless TWELVE_SETTINGS_PATH / SETTINGS_PATH points
 * elsewhere. loadSettings() reads the file fresh on every call (no
 * caching), so the Gateway sees edits without a restart. A missing or
 * invalid file fails safe to the built-in defaults with loaded:false.
 *
 * Importing this module has no side effects: it reads nothing and
 * prints nothing until loadSettings()/resolveSettings() is called or
 * the CLI runs (only when executed directly).
 *
 * Node stdlib only.
 */

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { safeIdEqual } from "./message.mjs";

export const GUILD_ID = "1354053893012848691";
export const CHANNEL_ID = "1354053893012848694"; // #一般 in jokernov discord
export const OWNER_USER_ID = "607091249920475157";

export const DEFAULT_PLACE = {
  who: { replies: "conversational", dms_from: "shared-servers" },
  greeting: { suppress_unaddressed: true },
  a2a: {
    mode: "off",
    coordinator_id: "",
    worker_ids: [],
    max_invocations_per_task: 10,
  },
  style: { length: "normal", notes: "" },
  proactive: { enabled: false },
  privacy: { memory: true },
  limits: { per_day: 200 },
  media: { enabled: true },
};

const PLACE_RE = /^(defaults|dms|server:\d+|channel:\d+:\d+)$/;

// key -> validator. validate returns { ok, value, error }.
const SCHEMA = {
  "who.replies": {
    kind: "enum",
    values: ["conversational", "when-addressed", "off"],
  },
  "who.dms_from": {
    kind: "enum",
    values: ["owners", "shared-servers", "anyone"],
  },
  "greeting.suppress_unaddressed": { kind: "boolean" },
  // Agent-to-agent invocation (issue #2): opt-in per place,
  // default off. mode=coordinator enables the structured
  // invocation envelope for this place; coordinator_id is the one
  // bot allowed to dispatch tasks to this instance, worker_ids
  // are the bots this instance (as coordinator) may dispatch to,
  // and max_invocations_per_task bounds one task's whole tree.
  "a2a.mode": { kind: "enum", values: ["off", "coordinator"] },
  "a2a.coordinator_id": { kind: "snowflake" },
  "a2a.worker_ids": { kind: "id_list" },
  "a2a.max_invocations_per_task": { kind: "int", min: 1, max: 1000 },
  "style.length": { kind: "enum", values: ["brief", "normal", "detailed"] },
  "style.notes": { kind: "string", max: 500 },
  "proactive.enabled": { kind: "boolean" },
  "privacy.memory": { kind: "boolean" },
  "limits.per_day": { kind: "int", min: 0, max: 10000 },
  "media.enabled": { kind: "boolean" },
};

export const SETTING_KEYS = Object.keys(SCHEMA);

function clone(obj) {
  return JSON.parse(JSON.stringify(obj));
}

function getPath(obj, dotted) {
  return dotted.split(".").reduce((o, k) => (o == null ? undefined : o[k]), obj);
}

function setPath(obj, dotted, value) {
  const parts = dotted.split(".");
  let cur = obj;
  for (let i = 0; i < parts.length - 1; i++) {
    if (typeof cur[parts[i]] !== "object" || cur[parts[i]] === null) cur[parts[i]] = {};
    cur = cur[parts[i]];
  }
  cur[parts[parts.length - 1]] = value;
}

/** Default settings file location: settings.json next to this module. */
export function settingsPath(explicit) {
  if (explicit) return explicit;
  const env = process.env.TWELVE_SETTINGS_PATH || process.env.SETTINGS_PATH;
  if (env) return env;
  return path.join(path.dirname(fileURLToPath(import.meta.url)), "settings.json");
}

export function isValidPlace(place) {
  return typeof place === "string" && PLACE_RE.test(place);
}

/** Parse a place string into { kind, guildId, channelId } or null. */
export function parsePlace(place) {
  if (!isValidPlace(place)) return null;
  if (place === "defaults") return { kind: "defaults", guildId: null, channelId: null };
  if (place === "dms") return { kind: "dms", guildId: null, channelId: null };
  if (place.startsWith("server:")) {
    return { kind: "server", guildId: place.slice("server:".length), channelId: null };
  }
  const [, guildId, channelId] = place.split(":");
  return { kind: "channel", guildId, channelId };
}

/** Canonical place string for a record-ish place descriptor. */
export function placeForRecord(record) {
  if (!record || typeof record !== "object") return "defaults";
  if (record.is_dm === true || record.kind === "dm") return "dms";
  const guildId = record.guild_id != null ? String(record.guild_id) : null;
  const channelId = record.channel_id != null ? String(record.channel_id) : null;
  if (guildId && channelId) return `channel:${guildId}:${channelId}`;
  if (guildId) return `server:${guildId}`;
  return "defaults";
}

/**
 * Validate / coerce one setting value.
 * `raw` may be a typed JSON value (from the file) or a CLI string.
 * Returns { ok: true, value } or { ok: false, error }.
 * style.notes is clamped to 500 chars instead of rejected.
 */
export function validateSetting(key, raw) {
  const rule = SCHEMA[key];
  if (!rule) return { ok: false, error: `unknown setting key: ${key}` };
  if (rule.kind === "enum") {
    const v = String(raw);
    if (!rule.values.includes(v)) {
      return { ok: false, error: `${key} must be one of: ${rule.values.join(", ")} (got ${JSON.stringify(raw)})` };
    }
    return { ok: true, value: v };
  }
  if (rule.kind === "boolean") {
    if (typeof raw === "boolean") return { ok: true, value: raw };
    if (raw === "true") return { ok: true, value: true };
    if (raw === "false") return { ok: true, value: false };
    return { ok: false, error: `${key} must be true or false (got ${JSON.stringify(raw)})` };
  }
  if (rule.kind === "int") {
    const n = typeof raw === "number" ? raw : Number(raw);
    if (!Number.isInteger(n)) {
      return { ok: false, error: `${key} must be an integer (got ${JSON.stringify(raw)})` };
    }
    if (n < rule.min || n > rule.max) {
      return { ok: false, error: `${key} must be between ${rule.min} and ${rule.max} (got ${n})` };
    }
    return { ok: true, value: n };
  }
  if (rule.kind === "string") {
    if (typeof raw !== "string") {
      return { ok: false, error: `${key} must be a string (got ${JSON.stringify(raw)})` };
    }
    return { ok: true, value: raw.slice(0, rule.max) };
  }
  if (rule.kind === "snowflake") {
    // A single Discord snowflake id, or "" for unset. Never Number().
    if (typeof raw !== "string" || (raw !== "" && !/^\d+$/.test(raw))) {
      return { ok: false, error: `${key} must be a digit-string snowflake id or "" (got ${JSON.stringify(raw)})` };
    }
    return { ok: true, value: raw };
  }
  if (rule.kind === "id_list") {
    // A list of snowflake ids: a JSON array, or a comma-separated
    // string from the CLI. Invalid entries are dropped; an empty
    // list is valid (no workers).
    const items = Array.isArray(raw)
      ? raw
      : typeof raw === "string"
        ? raw.split(",")
        : null;
    if (items === null) {
      return { ok: false, error: `${key} must be an array of snowflake ids (got ${JSON.stringify(raw)})` };
    }
    const ids = [...new Set(items.map((v) => String(v).trim()).filter((v) => /^\d+$/.test(v)))];
    return { ok: true, value: ids };
  }
  return { ok: false, error: `unknown rule for ${key}` };
}

function validatePlaceOverrides(place, raw) {
  // Returns a clean overrides object: only known keys with valid values.
  const out = {};
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return out;
  for (const key of SETTING_KEYS) {
    const v = getPath(raw, key);
    if (v === undefined) continue;
    const checked = validateSetting(key, v);
    if (checked.ok) setPath(out, key, checked.value);
  }
  return out;
}

function emptyPlaces() {
  return { defaults: clone(DEFAULT_PLACE), dms: {} };
}

/**
 * Load settings fresh from disk. No caching, no side effects.
 * Returns { loaded: boolean, places, path, error } where `places` maps place
 * strings to override objects (defaults is always fully populated).
 * Missing/unreadable/invalid file -> built-in defaults, loaded:false,
 * error set to the reason. A parseable file with some invalid entries
 * -> loaded:true, error:null, the bad entries are dropped and the rest apply.
 */
export function loadSettings(filePath) {
  const file = settingsPath(filePath);
  let raw;
  try {
    raw = JSON.parse(fs.readFileSync(file, "utf-8"));
  } catch (err) {
    return { loaded: false, places: emptyPlaces(), path: file, error: err?.message ?? "unreadable settings file" };
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    return { loaded: false, places: emptyPlaces(), path: file, error: "settings.json is not an object" };
  }
  const places = emptyPlaces();
  if (raw.defaults && typeof raw.defaults === "object") {
    const merged = clone(DEFAULT_PLACE);
    const overrides = validatePlaceOverrides("defaults", raw.defaults);
    for (const key of SETTING_KEYS) {
      const v = getPath(overrides, key);
      if (v !== undefined) setPath(merged, key, v);
    }
    places.defaults = merged;
  }
  for (const [place, overrides] of Object.entries(raw)) {
    if (place === "defaults") continue;
    if (!isValidPlace(place)) continue;
    places[place] = validatePlaceOverrides(place, overrides);
  }
  return { loaded: true, places, path: file, error: null };
}

/**
 * Resolve the effective settings for a place, fresh from disk.
 * `place` may be a place string ("defaults" | "dms" |
 * "server:<id>" | "channel:<guild>:<channel>"), a record-like object
 * ({ is_dm, guild_id, channel_id }), or omitted (defaults).
 * A second argument may be a loadSettings() result to reuse.
 * Resolution: channel > server > defaults; DM: dms > defaults.
 */
export function resolveSettings(place, loaded) {
  const data = loaded || loadSettings();
  const places = data.places || emptyPlaces();
  let chain;
  if (place && typeof place === "object") {
    const p = placeForRecord(place);
    chain = chainForPlace(p);
  } else if (typeof place === "string" && place) {
    if (!isValidPlace(place)) throw new Error(`unknown place: ${place}`);
    chain = chainForPlace(place);
  } else {
    chain = ["defaults"];
  }
  const resolved = clone(DEFAULT_PLACE);
  // Apply in low-to-high precedence order so later entries win.
  for (const p of chain) {
    const overrides = p === "defaults" ? places.defaults : places[p];
    if (!overrides) continue;
    for (const key of SETTING_KEYS) {
      const v = getPath(overrides, key);
      if (v !== undefined) setPath(resolved, key, v);
    }
  }
  return resolved;
}

function chainForPlace(place) {
  const parsed = parsePlace(place);
  if (!parsed) return ["defaults"];
  if (parsed.kind === "channel") {
    return ["defaults", `server:${parsed.guildId}`, place];
  }
  if (parsed.kind === "server") return ["defaults", place];
  if (parsed.kind === "dms") return ["defaults", "dms"];
  return ["defaults"];
}

/**
 * Explicit user mentions on a record, as digit strings. Prefers the
 * transport's `mentioned_user_ids` list; falls back to a raw
 * `mentions` array or literal `<@id>` / `<@!id>` pings in the text.
 * Empty when nobody was @-ed (or the info was never captured).
 */
function mentionedUserIdsOf(record) {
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
 * Greeting / acknowledgement words for the item-3 short-circuit.
 * A message counts as greeting-only when, after stripping mentions,
 * emoji, punctuation and whitespace, its remaining text segments
 * ENTIRELY into these words (any mix, any of the covered languages).
 * The lists are deliberately small and closed: any word outside the
 * set makes the message substantive, so a greeting followed by a
 * question or a request is never short-circuited. Bare answers
 * ("yes" / "no" / 「對」) are NOT in the set — they can be real
 * answers to a question and must keep waking the worker.
 */
const GREETING_WORDS = [
  // English (segmented on the space-free string, longest first)
  "greetings", "hello", "heyy", "hiya", "hey", "hi", "yo",
  "good", "morning", "afternoon", "evening", "night",
  "thanks", "thank", "you", "thx", "ty",
  "ok", "okay", "kk", "got", "it", "noted", "ack",
  "bye", "goodbye", "cya", "see", "ya",
  "there", "everyone", "all", "guys", "folks", "team", "welcome",
  // 繁體中文 / 简体中文
  "您好", "你好", "哈囉", "哈啰", "嗨", "嘿",
  "大家好", "大家", "早安", "午安", "晚安", "安安",
  "收到", "好的", "好喔", "好啊",
  "謝謝", "谢谢", "感謝", "感谢", "多謝", "多谢", "辛苦了",
  "掰掰", "再見", "再见", "拜拜",
  "了解", "知道了", "明白", "沒問題", "没问题",
  "嗯嗯", "嗯", "喔", "哦", "哈", "哈哈",
  "你", "您", "啦", "囉", "呀",
  // 日本語
  "こんにちは", "おはよう", "こんばんは",
  "ありがとう", "ございます", "おつかれさま", "お疲れ様です", "お疲れ様", "よろしく",
  // 한국어
  "안녕하세요", "안녕", "감사합니다", "고마워요", "수고하셨습니다", "반갑습니다",
];
const GREETING_SEGMENTS = [...new Set(GREETING_WORDS)].sort(
  (a, b) => b.length - a.length,
);
const GREETING_MAX_CHARS = 24;

/**
 * True when a message's text carries no substantive content: it is
 * empty, only mentions / emoji / punctuation, or composed solely of
 * greeting & acknowledgement words (「你好」「早安」「收到，謝謝」
 * "hello", "good morning", "thank you", "@Twelve 嗨"). Anything
 * with a question, a request, or any other word returns false —
 * the matcher fails open toward waking, never toward silence.
 * Attachments are the caller's concern (decideEnqueue checks them);
 * this function judges text only.
 * @param {string} text
 * @returns {boolean}
 */
export function isGreetingOnly(text) {
  if (typeof text !== "string") return false;
  let s = text
    .replace(/<a?:[a-zA-Z0-9_]+:\d+>/g, " ") // custom emoji markup
    .replace(/<@!?\d+>/g, " ") // user mentions
    .replace(/<#[0-9]+>/g, " ") // channel mentions
    .replace(/@(everyone|here)\b/g, " ")
    .toLowerCase();
  // Keep only letters / numbers / whitespace: emoji, punctuation
  // and symbols carry no substance on their own.
  s = s.replace(/[^\p{L}\p{N}\s]+/gu, " ").replace(/\s+/g, " ").trim();
  if (!s) return true; // mentions / emoji / punctuation only
  const core = s.replace(/\s+/g, "");
  if ([...core].length > GREETING_MAX_CHARS) return false;
  // Greedy longest-first segmentation: the whole string must be
  // consumed by greeting words, with nothing left over.
  let rest = core;
  let matched = 0;
  while (rest.length > 0) {
    const hit = GREETING_SEGMENTS.find((w) => rest.startsWith(w));
    if (!hit) return false;
    matched++;
    rest = rest.slice(hit.length);
  }
  return matched > 0;
}

/**
 * Pure enqueue decision for one queued record against already-resolved
 * settings. Returns true to enqueue, false to skip.
 *
 * Precedence (issue #5, explicit — deterministic metadata first,
 * word-list inference last):
 *   1. Hard bot-source policy: bot senders never enqueue (item 1).
 *   2. `who.replies = off` drops everything.
 *   3. DM access (`who.dms_from`): an unauthorised DM sender is
 *      dropped. A permitted DM is addressed to this bot by
 *      definition, so it enqueues — greeting suppression never
 *      applies in a DM, and a human "OK" / "好的" / "沒問題" there
 *      is a confirmation, not chatter to drop.
 *   4. Guild addressing (deterministic metadata): a message that
 *      @s this bot, @s everyone, or replies to one of this bot's
 *      messages is addressed to us and is retained per the
 *      configured mode — a bare @agent or @everyone roll call, and
 *      a human replying "OK" to a bot question, all enqueue.
 *      A message that @s only someone else, or replies to someone
 *      else's message without @-ing us, is addressed to them — dropped.
 *   5. Greeting suppression (optional, `greeting.suppress_unaddressed`,
 *      default true): only for guild messages that are NOT addressed
 *      to us and carry no attachments. A greeting-only message
 *      ("早安", "收到，謝謝") in unaddressed channel chatter is
 *      acked by silence and never queued. It never overrides an
 *      addressed confirmation, a DM, or an attachment.
 *   6. `who.replies`: when-addressed admits guild messages only
 *      when addressed; conversational admits everything left.
 *
 * `record` fields used: is_dm (or kind === "dm"), mentioned_bot,
 * sender_id, sender_is_bot (or author_is_bot / author.bot — a bot
 * sender never enqueues, item 1). `seenInGuild` is a boolean supplied
 * by the Gateway. Records without is_dm are treated as guild messages.
 *
 * Item 1+2 (2026-12-03, Chieh confirmed): bot senders never enqueue,
 * and a bot's @ never counts as addressed — the when-addressed check
 * below only ever sees human-authored records, because bot records
 * are rejected up front.
 *
 * Addressing filters (2026-12-03, Chieh confirmed, record 59):
 * the bot's own identity is known at setup and passed in as `botId`
 * (config.bot_id, confirmed via GET /users/@me on connect), and the
 * harness — this function — applies it to human guild messages.
 * Only "@ me" (@self, @everyone, or a reply to one of my messages)
 * passes. A plain message with no @ and no reply is untouched
 * (conversational mode still enqueues it, unless it is
 * greeting-only and suppression is on). DMs are exempt: a DM is
 * addressed to this bot by definition, so replying to your own
 * message in a DM still enqueues. When `botId` is unknown the
 * filters cannot tell who "me" is and fail open (no filtering).
 */
export function decideEnqueue(record, settings, ownerId, seenInGuild, botId) {
  if (!record || typeof record !== "object") return false;
  // 1. Hard bot-source policy: drop bot senders (other agents'
  // bots, webhook authors — Discord sets author.bot on both).
  // Checked before every other rule so no mode (conversational /
  // when-addressed / any DM policy) can admit a bot message.
  const senderIsBot =
    record.sender_is_bot === true ||
    record.author_is_bot === true ||
    (record.author != null &&
      typeof record.author === "object" &&
      record.author.bot === true);
  if (senderIsBot) return false;
  const s = settings && typeof settings === "object" ? settings : clone(DEFAULT_PLACE);
  const replies = getPath(s, "who.replies") || "conversational";
  // 2. Settings off drops everything, including confirmations.
  if (replies === "off") return false;
  const isDm = record.is_dm === true || record.kind === "dm";
  // 3. DM access restrictions, then a permitted DM always enqueues:
  // a DM is addressed to this bot by definition, so greeting
  // suppression (step 5) never applies here.
  if (isDm) {
    const dmsFrom = getPath(s, "who.dms_from") || "shared-servers";
    const sender = record.sender_id != null ? String(record.sender_id) : null;
    const owner = ownerId != null ? String(ownerId) : null;
    if (dmsFrom === "owners") {
      if (sender === null || owner === null || sender !== owner) return false;
    } else if (dmsFrom === "shared-servers") {
      if (sender !== owner && seenInGuild !== true) return false;
    } else if (dmsFrom !== "anyone") {
      return false;
    }
    // A DM counts as addressed, so when-addressed passes here.
    return true;
  }
  // 4. Guild addressing from deterministic metadata (botId known).
  // addressedToSelf is true when the message @s this bot, @s
  // everyone, replies to one of this bot's messages, or carries
  // the adapter's mentioned flag for this bot.
  let addressedToSelf = false;
  if (botId != null) {
    const selfId = String(botId);
    const mentionedIds = mentionedUserIdsOf(record);
    const mentionEveryone = record.mention_everyone === true;
    const replyToSender =
      record.reply_to?.sender_id != null ? String(record.reply_to.sender_id) : null;
    addressedToSelf =
      mentionEveryone ||
      mentionedIds.includes(selfId) ||
      replyToSender === selfId ||
      record.mentioned === true ||
      record.mentioned_bot === true;
    // @ someone else (and nobody else addressed to us).
    if (mentionedIds.length > 0 && !mentionedIds.includes(selfId) && !addressedToSelf) {
      return false;
    }
    // Reply to someone else's message (and not addressed to us).
    if (replyToSender !== null && replyToSender !== selfId && !addressedToSelf) {
      return false;
    }
  }
  // 5. Greeting suppression — ONLY for unaddressed guild chatter
  // with no attachments. An addressed confirmation ("OK" as a
  // reply to a bot question, a bare @agent / @everyone roll call)
  // never reaches this check. Item 3 (greeting short-circuit,
  // Zero's proposal item 3, Phase 2): a message whose whole
  // content is a greeting or acknowledgement has nothing to act
  // on. It is acked by silence — never queued, so it never wakes
  // the worker. (Ingress has no separate ack channel; not
  // queueing is the ack-equivalent, exactly like the bot-sender
  // skip above.) Any substantive content — a question, a request,
  // an attachment — defeats the short-circuit; see isGreetingOnly.
  // Disabled per place with greeting.suppress_unaddressed=false.
  const suppressGreeting = getPath(s, "greeting.suppress_unaddressed");
  const hasAttachments =
    Array.isArray(record.attachments) && record.attachments.length > 0;
  if (
    suppressGreeting !== false &&
    !addressedToSelf &&
    !hasAttachments &&
    isGreetingOnly(record.text)
  ) {
    return false;
  }
  // 6. Configured reply mode. when-addressed admits only messages
  // addressed to this bot (deterministic metadata above, or the
  // adapter's mentioned flag when botId is unknown).
  if (replies === "when-addressed") return addressedToSelf || record.mentioned_bot === true;
  return true;
}

// ---------------------------------------------------------------------------
// CLI: node settings.mjs get <place> [key] | list | set <place> <key> <value>
// Settings change ONLY by the owner in Muse chat via this CLI, never by
// a Discord message. The CLI writes settings.json atomically.
// ---------------------------------------------------------------------------

function placeLabel(place) {
  if (place === "defaults") return "Defaults";
  if (place === "dms") return "DMs";
  if (place.startsWith("server:")) return `Server ${place.slice("server:".length)}`;
  if (place.startsWith("channel:")) {
    const [, guildId, channelId] = place.split(":");
    const name = channelId === CHANNEL_ID ? " #一般" : "";
    return `Channel${name} ${guildId}:${channelId}`;
  }
  return place;
}

function plainSummary(place, key, value) {
  const label = placeLabel(place);
  switch (key) {
    case "who.replies":
      if (value === "conversational") return `${label} will reply to ordinary conversation.`;
      if (value === "when-addressed") return `${label} will only reply when addressed (mentioned or replied to).`;
      return `${label} will not reply at all.`;
    case "who.dms_from":
      if (value === "owners") return `${label} will only accept DMs from the owner.`;
      if (value === "shared-servers") return `${label} will accept DMs from people who share a server with Twelve.`;
      return `${label} will accept DMs from anyone.`;
    case "greeting.suppress_unaddressed":
      return value
        ? `${label} greeting-only messages that are not addressed to Twelve are suppressed.`
        : `${label} greeting-only messages are no longer suppressed.`;
    case "a2a.mode":
      return value === "coordinator"
        ? `${label} agent-to-agent invocation is on (coordinator mode).`
        : `${label} agent-to-agent invocation is off.`;
    case "a2a.coordinator_id":
      return value
        ? `${label} will accept dispatched tasks from bot ${value}.`
        : `${label} has no coordinator bot configured.`;
    case "a2a.worker_ids":
      return `${label} may dispatch tasks to ${Array.isArray(value) ? value.length : 0} worker bot(s).`;
    case "a2a.max_invocations_per_task":
      return `${label} allows at most ${value} invocations per task.`;
    case "style.length":
      return `${label} replies will be ${value} in length.`;
    case "style.notes":
      return `${label} note saved (${String(value).length} characters).`;
    case "proactive.enabled":
      return value ? `${label} proactive messages are now on.` : `${label} proactive messages are now off.`;
    case "privacy.memory":
      return value ? `${label} Twelve may remember things from here.` : `${label} Twelve will not remember things from here.`;
    case "limits.per_day":
      return `${label} will handle at most ${value} messages per day.`;
    case "media.enabled":
      return value ? `${label} media (images/files) is now on.` : `${label} media (images/files) is now off.`;
    default:
      return `${label} ${key} is now ${JSON.stringify(value)}.`;
  }
}

function saveSettingsAtomic(file, places) {
  const tmp = `${file}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(places, null, 1) + "\n", "utf-8");
  fs.renameSync(tmp, file);
}

function cliUsage() {
  return [
    "Usage:",
    "  node settings.mjs get <place> [key]   print resolved settings (JSON)",
    "  node settings.mjs list                print stored per-place overrides (JSON)",
    "  node settings.mjs set <place> <key> <value>",
    "Places: defaults | dms | server:<guild_id> | channel:<guild_id>:<channel_id>",
    `Keys: ${SETTING_KEYS.join(", ")}`,
    "Settings change ONLY by the owner in Muse chat via this CLI, never by a Discord message.",
  ].join("\n");
}

function cli(argv) {
  const [cmd, ...rest] = argv;
  if (cmd === "get") {
    const [place, key] = rest;
    if (!place || !isValidPlace(place)) {
      console.error(`error: unknown place: ${place || "(missing)"}`);
      console.error(cliUsage());
      return 1;
    }
    if (key && !SCHEMA[key]) {
      console.error(`error: unknown setting key: ${key}`);
      return 1;
    }
    const resolved = resolveSettings(place);
    console.log(JSON.stringify(key ? getPath(resolved, key) : resolved, null, 2));
    return 0;
  }
  if (cmd === "list") {
    const { places } = loadSettings();
    console.log(JSON.stringify(places, null, 2));
    return 0;
  }
  if (cmd === "set") {
    const [place, key, ...valueParts] = rest;
    if (!place || !isValidPlace(place)) {
      console.error(`error: unknown place: ${place || "(missing)"}`);
      console.error(cliUsage());
      return 1;
    }
    if (!key || !SCHEMA[key]) {
      console.error(`error: unknown setting key: ${key || "(missing)"}`);
      return 1;
    }
    if (valueParts.length === 0) {
      console.error(`error: missing value for ${key}`);
      return 1;
    }
    const rawValue = valueParts.join(" ");
    const checked = validateSetting(key, rawValue);
    if (!checked.ok) {
      console.error(`error: ${checked.error}`);
      return 1;
    }
    const file = settingsPath();
    const { places } = loadSettings(file);
    if (!places[place]) places[place] = {};
    setPath(places[place], key, checked.value);
    // Keep defaults fully populated on disk.
    if (!places.defaults) places.defaults = clone(DEFAULT_PLACE);
    saveSettingsAtomic(file, places);
    console.log(`${plainSummary(place, key, checked.value)} (${key} is now ${JSON.stringify(checked.value)}.)`);
    if (key === "style.notes" && rawValue.length > 500) {
      console.log(`Note: style.notes was clamped from ${rawValue.length} to 500 characters.`);
    }
    return 0;
  }
  console.error(cliUsage());
  return 1;
}

const isMain =
  process.argv[1] &&
  path.resolve(process.argv[1]) === fileURLToPath(import.meta.url);
if (isMain) {
  process.exitCode = cli(process.argv.slice(2));
}
