#!/usr/bin/env node
/**
 * LEGACY Discord transport implementation — copied verbatim from
 * ~/workspace/goals/twelve-discord-bot-in-jokernov-discord/gateway-staging/gateway.mjs
 * (2026-12-03 rebuild), with ONLY this header comment added.
 *
 * It is the Discord Gateway WebSocket + REST client with its own internal
 * queue (SQLite) and settings (settings.mjs/settings.json) — kept intact
 * so Discord behaviour is identical to the live gateway.
 *
 * EXTRACTION DONE (2026-12-03): the Gateway WebSocket ingress now
 * lives in src/transports/discord/ingress.mjs (WebSocket client +
 * session lifecycle) and is wired into src/transports/discord/
 * adapter.mjs, which maps MESSAGE_CREATE to canonical Messages and
 * hands them to src/app/server.mjs's enqueueMessage via the
 * adapter's deliverCanonical(). server.mjs is now the single live
 * process (REST + ingress + HTTP API). This file is kept only as a
 * reference for the extraction — do not run it, and do not edit the
 * code below.
 *
 * FROZEN (2026-12-10): this file's decideEnqueue is an older copy
 * of the enqueue gate — it lacks the greeting short-circuit and
 * the addressing filters that the live gate has. The live gate is
 * src/core/settings.mjs decideEnqueue (tested in
 * tests/test-transport.mjs); this copy is kept only for the legacy
 * main() path inside this file and is no longer exported.
 */
/**
 * Discord Gateway client for Twelve — long-lived, push-based, OpenClaw-style.
 *
 * Replaces the REST-polling bridge (bridge.py): instead of polling
 * GET /channels/{id}/messages every 10s, this process holds one
 * Discord Gateway WebSocket open (wss://gateway.discord.gg) and
 * Discord pushes MESSAGE_CREATE events to it. REST is used only for
 * sending messages, reading identity, and fetching gateway info —
 * never for receiving.
 *
 * Adapted from OpenClaw (openclaw-ref):
 * - extensions/discord/src/internal/gateway.ts — Hello / heartbeat /
 *   Identify / Resume / InvalidSession / Reconnect / MESSAGE_CREATE
 *   as the durable-ingress boundary, exponential-backoff reconnect
 *   (max 50 attempts), fatal close-code handling.
 * - extensions/discord/src/monitor/gateway-plugin.ts — intents and
 *   GET /gateway/bot before opening the socket.
 *
 * Kept from bridge.py (API-compatible):
 * - Fetch-and-claim queue (900s lease), per-channel JSONL archive,
 *   duplicate-send gate (sha256, 120s, 409), token-guarded HTTP API
 *   on port 29302 under /<bridge_token>/: GET /pending, GET /status,
 *   GET /archive/<channel>, POST /reply, POST /send, POST /ack.
 *   Uniform 404 otherwise.
 *
 * Queue storage is SQLite (Node stdlib node:sqlite, WAL mode):
 * queue.db in the gateway home. loadState()/saveState() remain as a
 * shim over the DB so existing callers keep working. On first start,
 * if queue.db does not exist and state.json does, state.json is
 * migrated into the DB and renamed state.json.migrated-<YYYYMMDD-HHMM>
 * (never deleted). See compactQueue() for the pruning policy and
 * `node gateway.mjs --compact[-dry-run]` for the CLI.
 *
 * Wake + queue configuration lives in config.json (see
 * config.example.json): `wake.poll_interval_secs` is the hook poll
 * interval the hooks runtime should use (floor 5s — the runtime
 * rejects anything below 5, so 1s is not achievable), and
 * `queue.*` is the purge policy (terminal retention/cap, sends
 * retention, full-VACUUM thresholds, hook wake limit, archive
 * retention). loadQueueConfig() reads it fresh on every
 * compactQueue() call, so purge changes need no restart; missing,
 * corrupt, or invalid values fall back to the defaults below.
 * /status no longer loads the whole table: queue counts come from
 * COUNT(*) queries (queueCounts()) and identity from meta.
 *
 * Attachments: MESSAGE_CREATE attachments are captured on the queue
 * record + archive and downloaded to attachments/ (10 MB cap).
 * POST /send and POST /reply accept file_path/files (gateway-home
 * only, 25 MB cap) sent via hand-built multipart/form-data; outbound
 * text is split into <=1900-char code-point-safe chunks, files ride
 * on chunk 1, each chunk is archived.
 *
 * DMs: records carry guild_id (null for DMs) and is_dm; GET /pending
 * supports ?is_dm=1/0; POST /<token>/dm opens a DM channel.
 *
 * Settings: settings.json in the gateway home (owned by settings.mjs,
 * which this file does NOT provide — this file only loads + enforces
 * it). loadSettings() reads it fresh on every enqueue/status/
 * settings request, so edits take effect without a restart.
 * GET /<token>/settings returns the resolved per-place settings.
 *
 * Token: (1) bot_token.txt mode 600 next to gateway.mjs, (2) the
 * DISCORD_BOT_TOKEN env var. A leading "Bot " prefix is stripped on
 * read and added back only in the REST Authorization header. While
 * no token is present the process waits, re-checking every 60s.
 * The token value is never logged, printed, or returned.
 *
 * Node built-ins only, no npm dependencies (Node v24). The WebSocket
 * client is hand-rolled on node:http / node:tls because Node's global
 * WebSocket ignores the egress proxy in this VM (direct wss closes
 * with 1006); when HTTPS_PROXY is set it CONNECT-tunnels through the
 * proxy, otherwise it connects directly. Proxy credentials are never
 * logged.
 *
 * Importing this module does NOT start the server or open the DB:
 * the server starts only when run as the main module, and the DB is
 * opened lazily on first use. Tests may point it at a scratch home
 * with GATEWAY_HOME (or BRIDGE_HOME) and GATEWAY_DB_PATH.
 *
 * Env: GATEWAY_HOME (preferred) or BRIDGE_HOME, default
 * /opt/discord-gateway. Config: config.json in that home.
 * GATEWAY_DB_PATH overrides the queue.db path (tests).
 */

import http from "node:http";
import https from "node:https";
import net from "node:net";
import tls from "node:tls";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { URL } from "node:url";
import { pathToFileURL } from "node:url";
import { DatabaseSync } from "node:sqlite";

const HOME = process.env.GATEWAY_HOME || process.env.BRIDGE_HOME || "/opt/discord-gateway";
const CONFIG_PATH = path.join(HOME, "config.json");
const STATE_PATH = path.join(HOME, "state.json");
const DB_PATH = process.env.GATEWAY_DB_PATH || path.join(HOME, "queue.db");
const SETTINGS_PATH = path.join(HOME, "settings.json");
const BOT_TOKEN_PATH = path.join(HOME, "bot_token.txt");
const ARCHIVE_DIR = path.join(HOME, "archive");
const ATTACHMENTS_DIR = path.join(HOME, "attachments");

const DISCORD_API = "https://discord.com/api/v10";
const DEFAULT_GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json";

const DEFAULT_BOT_ID = "1577877116727590912";
const DEFAULT_GUILD_ID = "1354053893012848691";
const DEFAULT_CHANNEL_ID = "1354053893012848694"; // #一般

// Intents: Guilds (1) | GuildMessages (512) | GuildMessageReactions (1024)
//        | DirectMessages (4096) | MessageContent (32768) = 38401
const INTENTS = 1 | 512 | 1024 | 4096 | 32768;

const CLAIM_LEASE_SECONDS = 900;
const SEND_GATE_WINDOW = 120;
const MAX_RECONNECT_ATTEMPTS = 50;
const RESUME_FAILURE_THRESHOLD = 3;

// Attachments / outbound files.
const MAX_ATTACHMENT_BYTES = 10 * 1024 * 1024; // 10 MB download cap
const MAX_SEND_FILE_BYTES = 25 * 1024 * 1024; // 25 MB per sent file
const MAX_CHUNK_CHARS = 1900; // code points per outbound chunk
const MAX_FILENAME_CHARS = 100;

// SQLite compaction policy — defaults only. The effective policy
// comes from config.json `queue.*` via loadQueueConfig() (read fresh
// on every compactQueue() call); these values are the fallback when
// the config section is missing, corrupt, or invalid.
const DEFAULT_QUEUE_CONFIG = {
  terminal_retention_days: 7, // terminal > 7 days
  terminal_cap: 1000, // max terminal records kept
  sends_retention_secs: 600,
  full_vacuum_deleted_threshold: 100,
  full_vacuum_size_mb: 10, // 10 MB
  hook_wake_limit: 100, // max pending rows the hook reports per wake
  archive_retention_days: 0, // 0 = keep archive JSONL forever
};
// Wake config — defaults only. poll_interval_secs is consumed by the
// hooks runtime, not by this process. The runtime floor is 5s: any
// value below 5 is clamped to 5, so a 1s poll is not achievable.
const DEFAULT_WAKE_CONFIG = { poll_interval_secs: 5 };

function clampInt(value, min, max, fallback) {
  // Only real numbers and numeric strings coerce; null/boolean/
  // arrays/objects and non-numeric strings fall back to the default.
  let n;
  if (typeof value === "number") n = value;
  else if (typeof value === "string" && value.trim() !== "") n = Number(value);
  else return fallback;
  if (!Number.isFinite(n)) return fallback;
  const i = Math.trunc(n);
  if (i < min) return min;
  if (i > max) return max;
  return i;
}

function isPlainObject(v) {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

// Read the `queue` section of config.json (fresh on every call),
// validating/coercing each value. Non-numeric or non-object input
// falls back to the default for that key; finite out-of-range
// values are clamped to the stated range.
function loadQueueConfig(cfg) {
  const d = DEFAULT_QUEUE_CONFIG;
  const q = isPlainObject(cfg) && isPlainObject(cfg.queue) ? cfg.queue : {};
  return {
    terminal_retention_days: clampInt(q.terminal_retention_days, 0, 365, d.terminal_retention_days),
    terminal_cap: clampInt(q.terminal_cap, 0, 100000, d.terminal_cap),
    sends_retention_secs: clampInt(q.sends_retention_secs, 0, 86400, d.sends_retention_secs),
    full_vacuum_deleted_threshold: clampInt(q.full_vacuum_deleted_threshold, 0, 100000, d.full_vacuum_deleted_threshold),
    full_vacuum_size_mb: clampInt(q.full_vacuum_size_mb, 1, 1024, d.full_vacuum_size_mb),
    hook_wake_limit: clampInt(q.hook_wake_limit, 1, 1000, d.hook_wake_limit),
    archive_retention_days: clampInt(q.archive_retention_days, 0, 3650, d.archive_retention_days),
  };
}

// Read the `wake` section of config.json. The hooks runtime enforces
// a 5s minimum poll interval; anything lower is clamped to 5.
function loadWakeConfig(cfg) {
  const d = DEFAULT_WAKE_CONFIG;
  const w = isPlainObject(cfg) && isPlainObject(cfg.wake) ? cfg.wake : {};
  return {
    poll_interval_secs: clampInt(w.poll_interval_secs, 5, 3600, d.poll_interval_secs),
  };
}

// Discord Gateway opcodes
const OP = { Dispatch: 0, Heartbeat: 1, Identify: 2, PresenceUpdate: 3, Resume: 6, Reconnect: 7, InvalidSession: 9, Hello: 10, HeartbeatAck: 11 };
// Close codes that must never be retried (auth / config errors).
const FATAL_CLOSE_CODES = new Set([4004, 4010, 4011, 4012, 4013, 4014]);

function log(msg) {
  console.log(`[gateway] ${msg}`);
}

function loadJson(file, fallback) {
  try {
    return JSON.parse(fs.readFileSync(file, "utf-8"));
  } catch {
    return fallback;
  }
}

function saveJsonAtomic(file, data) {
  const tmp = `${file}.tmp`;
  fs.writeFileSync(tmp, JSON.stringify(data, null, 1), "utf-8");
  fs.renameSync(tmp, file);
}

function loadConfig() {
  return loadJson(CONFIG_PATH, {});
}

function stripBotPrefix(token) {
  return token.replace(/^Bot\s+/i, "");
}

function readBotToken() {
  try {
    const fromFile = fs.readFileSync(BOT_TOKEN_PATH, "utf-8").trim();
    if (fromFile) return stripBotPrefix(fromFile);
  } catch { /* absent */ }
  const fromEnv = (process.env.DISCORD_BOT_TOKEN || "").trim();
  if (fromEnv) return stripBotPrefix(fromEnv);
  return null;
}

function channelId(cfg) {
  return String(cfg.channel_id || DEFAULT_CHANNEL_ID);
}
function botId(cfg) {
  return String(cfg.bot_id || DEFAULT_BOT_ID);
}

function sleep(ms) {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function toUnixSeconds(value) {
  if (value === null || value === undefined) return null;
  if (typeof value === "number" && Number.isFinite(value)) return Math.floor(value);
  if (typeof value === "string") {
    const ms = Date.parse(value);
    if (Number.isFinite(ms)) return Math.floor(ms / 1000);
  }
  return null;
}

function parseJsonOrNull(text) {
  if (text === null || text === undefined) return null;
  if (typeof text !== "string") return text;
  try { return JSON.parse(text); } catch { return null; }
}

// ---------------------------------------------------------------------------
// Settings (settings.json is owned by settings.mjs; this file only loads
// it and enforces it — see README.md for the documented shape).
// loadSettings() reads the file fresh on every call, so edits take
// effect without a restart. Missing/corrupt file -> built-in defaults
// with loaded:false.
// ---------------------------------------------------------------------------

const SETTING_KEYS = [
  "who.replies", "who.dms_from", "style.length", "style.notes",
  "proactive.enabled", "privacy.memory", "limits.per_day", "media.enabled",
];
const SETTINGS_SECTIONS = ["who", "style", "proactive", "privacy", "limits", "media"];

// Canonical built-in defaults — identical to settings.mjs DEFAULT_PLACE.
// Places map form (what loadSettings returns as .settings/.places):
// { defaults: <full scope>, dms: <overrides>,
//   "server:<guild_id>": <overrides>,
//   "channel:<guild_id>:<channel_id>": <overrides> }
const DEFAULT_PLACE = {
  who: { replies: "conversational", dms_from: "shared-servers" },
  style: { length: "normal", notes: "" },
  proactive: { enabled: false },
  privacy: { memory: true },
  limits: { per_day: 200 },
  media: { enabled: true },
};

const DEFAULT_SETTINGS = {
  defaults: structuredClone(DEFAULT_PLACE),
  dms: {},
};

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

/** Validate / coerce one setting value. Returns { ok, value, error }. */
function validateSetting(key, raw) {
  if (key === "who.replies") {
    let v = String(raw);
    if (v === "always" || v === "all") v = "conversational";
    if (v === "mentioned" || v === "addressed") v = "when-addressed";
    if (v === "none" || v === "never") v = "off";
    if (!["conversational", "when-addressed", "off"].includes(v)) {
      return { ok: false, error: `${key} must be one of: conversational, when-addressed, off (got ${JSON.stringify(raw)})` };
    }
    return { ok: true, value: v };
  }
  if (key === "who.dms_from") {
    let v = String(raw);
    if (v === "owner") v = "owners";
    if (!["owners", "shared-servers", "anyone"].includes(v)) {
      return { ok: false, error: `${key} must be one of: owners, shared-servers, anyone (got ${JSON.stringify(raw)})` };
    }
    return { ok: true, value: v };
  }
  if (key === "style.length") {
    const v = String(raw);
    if (!["brief", "normal", "detailed"].includes(v)) {
      return { ok: false, error: `${key} must be one of: brief, normal, detailed (got ${JSON.stringify(raw)})` };
    }
    return { ok: true, value: v };
  }
  if (key === "style.notes") {
    if (typeof raw !== "string") return { ok: false, error: `${key} must be a string` };
    return { ok: true, value: raw.slice(0, 500) };
  }
  if (key === "proactive.enabled" || key === "privacy.memory" || key === "media.enabled") {
    if (typeof raw === "boolean") return { ok: true, value: raw };
    if (raw === "true") return { ok: true, value: true };
    if (raw === "false") return { ok: true, value: false };
    return { ok: false, error: `${key} must be true or false (got ${JSON.stringify(raw)})` };
  }
  if (key === "limits.per_day") {
    const n = typeof raw === "number" ? raw : Number(raw);
    if (!Number.isInteger(n)) return { ok: false, error: `${key} must be an integer (got ${JSON.stringify(raw)})` };
    if (n < 0 || n > 10000) return { ok: false, error: `${key} must be between 0 and 10000 (got ${n})` };
    return { ok: true, value: n };
  }
  return { ok: false, error: `unknown setting key: ${key}` };
}

function validatePlaceOverrides(raw) {
  // Clean overrides object: only known keys with valid values.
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

const PLACE_RE = /^(defaults|dms|server:\d+|channel:\d+:\d+|channel:\d+)$/;

function isValidPlace(place) {
  return typeof place === "string" && PLACE_RE.test(place);
}

function emptyPlaces() {
  return { defaults: structuredClone(DEFAULT_PLACE), dms: {} };
}

function normalizeRawPlaces(raw) {
  if (raw && typeof raw === "object" && raw.places && typeof raw.places === "object") {
    return normalizeRawPlaces(raw.places);
  }
  const places = emptyPlaces();
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) return places;
  if (raw.defaults && typeof raw.defaults === "object") {
    const merged = structuredClone(DEFAULT_PLACE);
    const overrides = validatePlaceOverrides(raw.defaults);
    for (const key of SETTING_KEYS) {
      const v = getPath(overrides, key);
      if (v !== undefined) setPath(merged, key, v);
    }
    places.defaults = merged;
  }
  if (raw.dms && typeof raw.dms === "object") {
    places.dms = validatePlaceOverrides(raw.dms);
  }
  for (const [place, overrides] of Object.entries(raw)) {
    if (place === "defaults" || place === "dms") continue;
    if (isValidPlace(place)) {
      places[place] = validatePlaceOverrides(overrides);
      continue;
    }
    // Legacy nested maps: server: { <guild_id>: overrides },
    // channel: { <channel_id>: overrides }.
    if (place === "server" && overrides && typeof overrides === "object") {
      for (const [guildId, scope] of Object.entries(overrides)) {
        if (/^\d+$/.test(guildId)) places[`server:${guildId}`] = validatePlaceOverrides(scope);
      }
    }
    if (place === "channel" && overrides && typeof overrides === "object") {
      for (const [channelId, scope] of Object.entries(overrides)) {
        if (/^\d+$/.test(channelId)) places[`channel:${channelId}`] = validatePlaceOverrides(scope);
      }
    }
  }
  return places;
}

function loadSettings(settingsPath = SETTINGS_PATH) {
  let raw;
  try {
    raw = JSON.parse(fs.readFileSync(settingsPath, "utf-8"));
  } catch (err) {
    const places = emptyPlaces();
    return {
      settings: places,
      places,
      loaded: false,
      error: err?.code === "ENOENT" ? "settings file not found" : `settings file unreadable: ${err.message}`,
      path: settingsPath,
    };
  }
  if (!raw || typeof raw !== "object" || Array.isArray(raw)) {
    const places = emptyPlaces();
    return { settings: places, places, loaded: false, error: "settings file is not a JSON object", path: settingsPath };
  }
  const places = normalizeRawPlaces(raw);
  return { settings: places, places, loaded: true, error: null, path: settingsPath };
}

function mergeScope(base, overlay) {
  const out = {};
  for (const section of SETTINGS_SECTIONS) {
    out[section] = { ...(base?.[section] || {}), ...(overlay?.[section] || {}) };
  }
  return out;
}

/** Canonical place string for a record-ish place descriptor. */
function placeForRecord(record) {
  if (!record || typeof record !== "object") return "defaults";
  if (record.is_dm === true || record.kind === "dm" || record.kind === "dms") return "dms";
  const guildId = record.guild_id != null ? String(record.guild_id) : null;
  const channelId = record.channel_id != null ? String(record.channel_id) : null;
  if (guildId && channelId) return `channel:${guildId}:${channelId}`;
  if (guildId) return `server:${guildId}`;
  return "defaults";
}

function parsePlace(place) {
  if (!place) return { kind: "defaults" };
  if (typeof place === "string") {
    if (place === "defaults") return { kind: "defaults" };
    if (place === "dm" || place === "dms") return { kind: "dm" };
    if (place.startsWith("server:")) {
      const guildId = place.slice("server:".length);
      if (/^\d+$/.test(guildId)) return { kind: "guild", guild_id: guildId, channel_id: null };
      return null;
    }
    if (place.startsWith("guild:")) {
      const guildId = place.slice("guild:".length);
      if (/^\d+$/.test(guildId)) return { kind: "guild", guild_id: guildId, channel_id: null };
      return null;
    }
    if (place.startsWith("channel:")) {
      const rest = place.slice("channel:".length).split(":");
      if (rest.length === 2 && /^\d+$/.test(rest[0]) && /^\d+$/.test(rest[1])) {
        return { kind: "channel", guild_id: rest[0], channel_id: rest[1] };
      }
      if (rest.length === 1 && /^\d+$/.test(rest[0])) {
        return { kind: "channel", guild_id: null, channel_id: rest[0] };
      }
      return null;
    }
    return null;
  }
  if (typeof place === "object") {
    if (place.kind === "dm" || place.kind === "dms") return { kind: "dm" };
    if (place.kind === "guild" || place.kind === "server") {
      return { kind: "guild", guild_id: place.guild_id != null ? String(place.guild_id) : null, channel_id: place.channel_id != null ? String(place.channel_id) : null };
    }
    if (place.kind === "channel") {
      return { kind: "channel", guild_id: place.guild_id != null ? String(place.guild_id) : null, channel_id: place.channel_id != null ? String(place.channel_id) : null };
    }
    if (place.kind === "defaults") return { kind: "defaults" };
    // Record-like object: derive the place from its ids.
    if ("is_dm" in place || "guild_id" in place || "channel_id" in place) {
      const str = placeForRecord(place);
      return parsePlace(str);
    }
    return null;
  }
  return null;
}

function chainForPlace(placeStr) {
  if (placeStr === "dms") return ["defaults", "dms"];
  if (placeStr.startsWith("server:")) return ["defaults", placeStr];
  if (placeStr.startsWith("channel:")) {
    const [, guildId] = placeStr.split(":");
    return ["defaults", `server:${guildId}`, placeStr];
  }
  return ["defaults"];
}

/**
 * Resolve the effective settings for a place. `raw` may be a
 * loadSettings() result, a places map, or an already-resolved scope.
 * `place` may be a place string ("defaults" | "dms" |
 * "server:<guild_id>" | "channel:<guild_id>:<channel_id>"), a
 * { kind, guild_id, channel_id } descriptor, or a record-like
 * object ({ is_dm, guild_id, channel_id }). Resolution:
 * channel > server > defaults; DM: dms > defaults.
 * Throws on an unknown place string (mirrors settings.mjs).
 */
function resolveSettings(raw, place = { kind: "defaults" }) {
  const base = raw && typeof raw === "object" ? raw : {};
  // Already-resolved scope (has who, no place maps): merge over defaults.
  if (base.who && !base.defaults && !base.dms && !base.places
    && !Object.keys(base).some((k) => k.startsWith("server:") || k.startsWith("channel:"))) {
    return mergeScope(DEFAULT_PLACE, base);
  }
  const places = normalizeRawPlaces(base);
  let placeStr;
  if (typeof place === "string" && place) {
    if (!isValidPlace(place)) throw new Error(`unknown place: ${place}`);
    placeStr = place;
  } else if (place && typeof place === "object") {
    if (place.kind === "dm" || place.kind === "dms") {
      placeStr = "dms";
    } else if (place.kind === "defaults") {
      placeStr = "defaults";
    } else if (place.kind === "channel") {
      placeStr = place.guild_id != null && place.channel_id != null
        ? `channel:${place.guild_id}:${place.channel_id}`
        : place.channel_id != null ? `channel:${place.channel_id}` : "defaults";
    } else if (place.kind === "guild" || place.kind === "server") {
      // A guild message in a channel resolves to that channel's place
      // (channel overrides beat server overrides).
      placeStr = place.guild_id != null && place.channel_id != null
        ? `channel:${place.guild_id}:${place.channel_id}`
        : place.guild_id != null ? `server:${place.guild_id}` : "defaults";
    } else {
      placeStr = placeForRecord(place);
    }
  } else {
    placeStr = "defaults";
  }
  const resolved = structuredClone(DEFAULT_PLACE);
  for (const p of chainForPlace(placeStr)) {
    const overrides = p === "defaults" ? places.defaults : places[p];
    if (!overrides) continue;
    for (const key of SETTING_KEYS) {
      const v = getPath(overrides, key);
      if (v !== undefined) setPath(resolved, key, v);
    }
  }
  // Legacy single-id channel key fallback: channel:<channel_id>.
  if (placeStr.startsWith("channel:") && !places[placeStr]) {
    const channelId = placeStr.split(":").pop();
    const legacy = places[`channel:${channelId}`];
    if (legacy) {
      for (const key of SETTING_KEYS) {
        const v = getPath(legacy, key);
        if (v !== undefined) setPath(resolved, key, v);
      }
    }
  }
  return resolved;
}

/**
 * True when the sender of a record / raw MESSAGE_CREATE payload is a
 * bot. Accepts the canonical flag (sender_is_bot / author_is_bot) and
 * the raw Discord form (author.bot === true, which also covers
 * webhook messages, whose author is a bot user).
 */
function senderIsBot(input) {
  if (!input || typeof input !== "object") return false;
  if (input.sender_is_bot === true || input.author_is_bot === true) return true;
  const author = input.author;
  return author != null && typeof author === "object" && author.bot === true;
}

/**
 * Pure enqueue decision. Two calling conventions are supported:
 *
 * 1. decideEnqueue(input, opts) -> { enqueue, reason } where input
 *    is a queue record ({sender_id, is_dm, mentioned_bot, guild_id,
 *    channel_id}) or a raw Discord MESSAGE_CREATE payload, and opts
 *    is { settings, owner_user_id (or ownerId), seen_in_guild
 *    (Set/array/boolean of senders previously seen in a guild
 *    channel), bot_id }. settings may be a raw places map, a
 *    loadSettings() result, or an already-resolved scope.
 * 2. decideEnqueue(record, resolvedSettings, ownerId, seenInGuild)
 *    -> boolean, mirroring settings.mjs (seenInGuild is a boolean).
 *
 * Rules: who.replies=off -> never; when-addressed -> guild only if
 * mentioned_bot (a DM always counts as addressed); conversational
 * -> enqueue. DM + who.dms_from: owners -> owner only;
 * shared-servers -> owner or a sender seen in a guild channel;
 * anyone -> all. Own messages never queue (convention 1, bot_id).
 *
 * Item 1+2 (2026-12-03, Chieh confirmed): a bot sender never
 * enqueues (reason "bot-sender"), and a bot's @ of Twelve never
 * counts as addressed — `mentioned` is only derived from a human
 * sender's content / reply-to. Own messages are checked first so
 * the "own-message" reason is preserved (Twelve's own author.bot
 * is true).
 */
function decideEnqueue(input, a, b, c) {
  // Convention 2: (record, resolvedSettings, ownerId, seenInGuild).
  if (a && typeof a === "object" && "who" in a
    && (b === undefined || b === null || typeof b === "string")
    && (c === undefined || typeof c === "boolean")) {
    // Item 1: bot senders never enqueue, in any mode.
    if (senderIsBot(input)) return false;
    const s = a;
    const replies = getPath(s, "who.replies") || "conversational";
    if (replies === "off") return false;
    const isDm = input?.is_dm === true || input?.kind === "dm";
    if (isDm) {
      const dmsFrom = getPath(s, "who.dms_from") || "shared-servers";
      const sender = input?.sender_id != null ? String(input.sender_id) : null;
      const owner = b != null ? String(b) : null;
      if (dmsFrom === "owners") {
        if (sender === null || owner === null || sender !== owner) return false;
      } else if (dmsFrom === "shared-servers") {
        if (sender !== owner && c !== true) return false;
      } else if (dmsFrom !== "anyone") {
        return false;
      }
      return true;
    }
    // Item 2: only a human's mention counts as addressed; bot
    // records are rejected above, so this only ever sees humans.
    if (replies === "when-addressed") return input?.mentioned_bot === true;
    return true;
  }
  // Convention 1: (input, opts) -> { enqueue, reason }.
  const opts = a && typeof a === "object" ? a : {};
  const settingsOpt = opts.settings ?? opts;
  const settings = settingsOpt && typeof settingsOpt === "object"
    && ("defaults" in settingsOpt || "dms" in settingsOpt || "who" in settingsOpt || "places" in settingsOpt)
    ? settingsOpt
    : DEFAULT_SETTINGS;
  const botIdValue = opts.bot_id ? String(opts.bot_id) : null;
  const senderId = input?.sender_id != null
    ? String(input.sender_id)
    : input?.author?.id != null ? String(input.author.id) : null;
  if (botIdValue && senderId !== null && senderId === botIdValue) {
    return { enqueue: false, reason: "own-message" };
  }
  const botSender = senderIsBot(input);
  let mentioned = Boolean(input?.mentioned_bot);
  // Item 2: derive "addressed" only from a human sender. A bot's
  // <@botId> ping or reply to Twelve's message never counts.
  if (!botSender) {
    if (!mentioned && botIdValue && typeof input?.content === "string") {
      mentioned = input.content.includes(`<@${botIdValue}>`) || input.content.includes(`<@!${botIdValue}>`);
    }
    if (!mentioned && botIdValue && input?.referenced_message?.author?.id != null) {
      mentioned = String(input.referenced_message.author.id) === botIdValue;
    }
  }
  // Item 1: bot senders never enqueue, in any mode.
  if (botSender) {
    return { enqueue: false, reason: "bot-sender" };
  }
  const isDm = typeof input?.is_dm === "boolean"
    ? input.is_dm
    : (input?.guild_id == null);
  const place = isDm
    ? { kind: "dm" }
    : { kind: "guild", guild_id: input?.guild_id != null ? String(input.guild_id) : null, channel_id: input?.channel_id != null ? String(input.channel_id) : null };
  const resolved = resolveSettings(settings, place);
  const who = resolved.who || {};
  const replies = who.replies ?? "conversational";
  if (replies === "off") return { enqueue: false, reason: "replies-off" };
  if (replies === "when-addressed" && !mentioned && !isDm) {
    return { enqueue: false, reason: "not-addressed" };
  }
  if (isDm) {
    const policy = who.dms_from ?? "shared-servers";
    const ownerId = opts.owner_user_id != null ? String(opts.owner_user_id)
      : opts.ownerId != null ? String(opts.ownerId) : null;
    if (policy === "owners") {
      if (!ownerId || senderId !== ownerId) return { enqueue: false, reason: "dm-not-owner" };
    } else if (policy === "shared-servers") {
      const seenRaw = opts.seen_in_guild ?? opts.seenSenderIds ?? opts.guild_sender_ids ?? [];
      const seen = typeof seenRaw === "boolean"
        ? seenRaw
        : seenRaw instanceof Set ? seenRaw.has(senderId) : new Set(seenRaw).has(senderId);
      if (senderId !== ownerId && !seen) {
        return { enqueue: false, reason: "dm-not-shared-server" };
      }
    } else if (policy !== "anyone") {
      return { enqueue: false, reason: "dm-policy-unknown" };
    }
    // "anyone" admits every DM.
  }
  return { enqueue: true, reason: "ok" };
}

// ---------------------------------------------------------------------------
// SQLite queue (node:sqlite stdlib, WAL). loadState()/saveState() are a
// shim over the DB so existing callers keep working. The DB is opened
// lazily on first use; importing this module never opens it.
// ---------------------------------------------------------------------------

const MESSAGE_COLUMNS = [
  "id", "message_id", "channel_id", "guild_id", "is_dm",
  "sender_id", "sender_name", "sender_display_name", "text",
  "mentioned_bot", "reply_to", "attachments", "timestamp", "status",
  "claimed_at", "replied_at", "acked_at", "reply_text",
  "created_at", "updated_at",
];

let dbInstance = null;
let dbPathUsed = null;

function ensureSchema(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS messages (
      id INTEGER PRIMARY KEY,
      message_id TEXT UNIQUE NOT NULL,
      channel_id TEXT,
      guild_id TEXT,
      is_dm INTEGER NOT NULL DEFAULT 0,
      sender_id TEXT,
      sender_name TEXT,
      sender_display_name TEXT,
      text TEXT,
      mentioned_bot INTEGER NOT NULL DEFAULT 0,
      reply_to TEXT,
      attachments TEXT,
      timestamp TEXT,
      status TEXT NOT NULL DEFAULT 'pending',
      claimed_at INTEGER,
      replied_at INTEGER,
      acked_at INTEGER,
      reply_text TEXT,
      created_at INTEGER,
      updated_at INTEGER
    );
    CREATE TABLE IF NOT EXISTS sends (
      fp TEXT PRIMARY KEY,
      channel_id TEXT,
      record_id INTEGER,
      at INTEGER
    );
    CREATE TABLE IF NOT EXISTS meta (
      key TEXT PRIMARY KEY,
      value TEXT
    );
    CREATE INDEX IF NOT EXISTS idx_messages_status_created ON messages(status, created_at);
    CREATE INDEX IF NOT EXISTS idx_messages_channel_status ON messages(channel_id, status);
    CREATE INDEX IF NOT EXISTS idx_messages_pending_id ON messages(id) WHERE status = 'pending';
  `);
}

function getMeta(db, key) {
  const row = db.prepare("SELECT value FROM meta WHERE key = ?").get(key);
  return row ? row.value : null;
}

function setMeta(db, key, value) {
  db.prepare("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)").run(key, value === null || value === undefined ? null : String(value));
}

function migrationStamp(date = new Date()) {
  const p = (n) => String(n).padStart(2, "0");
  return `${date.getFullYear()}${p(date.getMonth() + 1)}${p(date.getDate())}-${p(date.getHours())}${p(date.getMinutes())}`;
}

/**
 * First-start migration: only when queue.db did not exist before this
 * open and state.json exists. Preserves ids/statuses/claimed/replied/
 * acked times, then renames state.json to
 * state.json.migrated-<YYYYMMDD-HHMM> (never deletes it).
 */
function migrateStateJson(db) {
  let st;
  try {
    st = JSON.parse(fs.readFileSync(STATE_PATH, "utf-8"));
  } catch {
    return { migrated: false, count: 0 };
  }
  if (!st || !Array.isArray(st.queue)) return { migrated: false, count: 0 };
  const insert = db.prepare(
    `INSERT OR REPLACE INTO messages (${MESSAGE_COLUMNS.join(", ")}) ` +
    `VALUES (${MESSAGE_COLUMNS.map((c) => "$" + c).join(", ")})`,
  );
  db.exec("BEGIN");
  try {
    for (const rec of st.queue) insert.run(recordToRow(rec));
    if (st.bot_username != null) setMeta(db, "bot_username", st.bot_username);
    if (st.bot_id != null) setMeta(db, "bot_id", String(st.bot_id));
    if (st.next_id != null) setMeta(db, "next_id", String(st.next_id));
    if (st.last_message_id != null) setMeta(db, "last_message_id", String(st.last_message_id));
    const sendInsert = db.prepare("INSERT OR REPLACE INTO sends(fp, channel_id, record_id, at) VALUES($fp, $channel_id, $record_id, $at)");
    for (const s of st.recent_sends || []) {
      if (s?.fp) sendInsert.run({ $fp: s.fp, $channel_id: s.channel_id ?? null, $record_id: s.record_id ?? null, $at: s.at ?? null });
    }
    db.exec("COMMIT");
  } catch (err) {
    try { db.exec("ROLLBACK"); } catch { /* ignore */ }
    throw err;
  }
  const target = `${STATE_PATH}.migrated-${migrationStamp()}`;
  fs.renameSync(STATE_PATH, target);
  log(`migrated state.json -> queue.db (${st.queue.length} records); state.json renamed to ${path.basename(target)}`);
  return { migrated: true, count: st.queue.length };
}

function openDb(explicitPath, opts = {}) {
  const dbPath = explicitPath || DB_PATH;
  if (dbInstance && dbPathUsed === dbPath) return dbInstance;
  if (dbInstance) {
    try { dbInstance.close(); } catch { /* ignore */ }
    dbInstance = null;
    dbPathUsed = null;
  }
  const existed = fs.existsSync(dbPath);
  fs.mkdirSync(path.dirname(dbPath), { recursive: true });
  const db = new DatabaseSync(dbPath);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;");
  ensureSchema(db);
  if (!existed && opts.migrate !== false) migrateStateJson(db);
  dbInstance = db;
  dbPathUsed = dbPath;
  return db;
}

function recordToRow(rec) {
  const created = toUnixSeconds(rec.timestamp) ?? rec.created_at ?? Math.floor(Date.now() / 1000);
  const updated = rec.updated_at
    ?? Math.max(created, rec.replied_at || 0, rec.acked_at || 0, rec.claimed_at || 0);
  return {
    $id: rec.id ?? null,
    $message_id: rec.message_id != null ? String(rec.message_id) : null,
    $channel_id: rec.channel_id != null ? String(rec.channel_id) : null,
    $guild_id: rec.guild_id != null ? String(rec.guild_id) : null,
    $is_dm: rec.is_dm ? 1 : 0,
    $sender_id: rec.sender_id != null ? String(rec.sender_id) : null,
    $sender_name: rec.sender_name ?? null,
    $sender_display_name: rec.sender_display_name ?? null,
    $text: rec.text ?? null,
    $mentioned_bot: rec.mentioned_bot ? 1 : 0,
    $reply_to: rec.reply_to ? JSON.stringify(rec.reply_to) : null,
    $attachments: rec.attachments ? JSON.stringify(rec.attachments) : null,
    $timestamp: rec.timestamp ?? null,
    $status: rec.status || "pending",
    $claimed_at: rec.claimed_at ?? null,
    $replied_at: rec.replied_at ?? null,
    $acked_at: rec.acked_at ?? null,
    $reply_text: rec.reply_text ?? null,
    $created_at: created,
    $updated_at: updated,
  };
}

function rowToRecord(row) {
  return {
    id: row.id,
    channel_id: row.channel_id,
    message_id: row.message_id,
    guild_id: row.guild_id ?? null,
    is_dm: row.is_dm === 1,
    sender_id: row.sender_id,
    sender_name: row.sender_name,
    sender_display_name: row.sender_display_name,
    text: row.text,
    mentioned_bot: row.mentioned_bot === 1,
    reply_to: parseJsonOrNull(row.reply_to),
    attachments: parseJsonOrNull(row.attachments),
    timestamp: row.timestamp ?? (row.created_at ? new Date(row.created_at * 1000).toISOString() : null),
    status: row.status,
    claimed_at: row.claimed_at ?? undefined,
    replied_at: row.replied_at ?? undefined,
    acked_at: row.acked_at ?? undefined,
    reply_text: row.reply_text ?? undefined,
    created_at: row.created_at,
    updated_at: row.updated_at,
  };
}

function loadState() {
  const db = openDb();
  const rows = db.prepare("SELECT * FROM messages ORDER BY id ASC").all();
  const sends = db.prepare("SELECT fp, channel_id, record_id, at FROM sends ORDER BY at ASC").all();
  const nextMeta = getMeta(db, "next_id");
  const nextId = nextMeta !== null
    ? Number(nextMeta)
    : (rows.length ? rows[rows.length - 1].id + 1 : 1);
  return {
    bot_username: getMeta(db, "bot_username"),
    bot_id: getMeta(db, "bot_id"),
    next_id: nextId,
    queue: rows.map(rowToRecord),
    recent_sends: sends,
    last_message_id: getMeta(db, "last_message_id"),
  };
}

function saveState(st) {
  const db = openDb();
  const insert = db.prepare(
    `INSERT OR REPLACE INTO messages (${MESSAGE_COLUMNS.join(", ")}) ` +
    `VALUES (${MESSAGE_COLUMNS.map((c) => "$" + c).join(", ")})`,
  );
  db.exec("BEGIN");
  try {
    db.prepare("DELETE FROM messages").run();
    let maxId = 0;
    for (const rec of st.queue || []) {
      const info = insert.run(recordToRow(rec));
      if (rec.id == null) rec.id = Number(info.lastInsertRowid);
      if (rec.id > maxId) maxId = rec.id;
    }
    const nextId = st.next_id ?? (maxId + 1);
    setMeta(db, "bot_username", st.bot_username ?? null);
    setMeta(db, "bot_id", st.bot_id != null ? String(st.bot_id) : null);
    setMeta(db, "next_id", String(nextId));
    setMeta(db, "last_message_id", st.last_message_id != null ? String(st.last_message_id) : null);
    db.prepare("DELETE FROM sends").run();
    const sendInsert = db.prepare("INSERT OR REPLACE INTO sends(fp, channel_id, record_id, at) VALUES($fp, $channel_id, $record_id, $at)");
    for (const s of st.recent_sends || []) {
      if (s?.fp) sendInsert.run({ $fp: s.fp, $channel_id: s.channel_id ?? null, $record_id: s.record_id ?? null, $at: s.at ?? null });
    }
    db.exec("COMMIT");
  } catch (err) {
    try { db.exec("ROLLBACK"); } catch { /* ignore */ }
    throw err;
  }
  return st;
}

function getSeenGuildSenders(db = openDb()) {
  try {
    const raw = getMeta(db, "seen_guild_senders");
    const arr = raw ? JSON.parse(raw) : [];
    return new Set(Array.isArray(arr) ? arr.map(String) : []);
  } catch {
    return new Set();
  }
}

function addSeenGuildSender(senderId, db = openDb()) {
  const seen = getSeenGuildSenders(db);
  seen.add(String(senderId));
  const arr = [...seen].slice(-5000);
  setMeta(db, "seen_guild_senders", JSON.stringify(arr));
  return seen;
}

function queueDbInfo() {
  const db = openDb();
  const present = fs.existsSync(DB_PATH);
  let sizeBytes = null;
  try { sizeBytes = fs.statSync(DB_PATH).size; } catch { /* absent */ }
  const pageCount = db.prepare("PRAGMA page_count").get()?.page_count ?? null;
  const freelistCount = db.prepare("PRAGMA freelist_count").get()?.freelist_count ?? null;
  const journalMode = db.prepare("PRAGMA journal_mode").get()?.journal_mode ?? null;
  const total = db.prepare("SELECT COUNT(*) AS n FROM messages").get()?.n ?? 0;
  const pending = db.prepare("SELECT COUNT(*) AS n FROM messages WHERE status = 'pending'").get()?.n ?? 0;
  const terminal = db.prepare("SELECT COUNT(*) AS n FROM messages WHERE status IN ('replied', 'acked')").get()?.n ?? 0;
  return {
    present,
    path: DB_PATH,
    size_bytes: sizeBytes,
    page_count: pageCount,
    freelist_count: freelistCount,
    wal_mode: journalMode === "wal",
    messages_total: total,
    messages_pending: pending,
    messages_terminal: terminal,
  };
}

function queueCounts(db = openDb()) {
  const count = (where, params = []) => db.prepare(`SELECT COUNT(*) AS n FROM messages WHERE ${where}`).get(...params)?.n ?? 0;
  const total = db.prepare("SELECT COUNT(*) AS n FROM messages").get()?.n ?? 0;
  return {
    total,
    pending: count("status = 'pending'"),
    processing: count("status = 'processing'"),
    dm_total: count("is_dm = 1"),
    dm_pending: count("is_dm = 1 AND status = 'pending'"),
    guild_pending: count("is_dm = 0 AND status = 'pending'"),
  };
}

function deleteLocalAttachmentFiles(rows, db = openDb()) {
  let deleted = 0;
  for (const row of rows) {
    const atts = parseJsonOrNull(row.attachments);
    if (!Array.isArray(atts)) continue;
    for (const att of atts) {
      if (!att?.local_path) continue;
      const abs = path.resolve(String(att.local_path));
      if (abs !== ATTACHMENTS_DIR && !abs.startsWith(ATTACHMENTS_DIR + path.sep)) continue;
      try {
        if (fs.existsSync(abs)) { fs.unlinkSync(abs); deleted += 1; }
      } catch { /* already gone / unreadable */ }
    }
  }
  return deleted;
}

/**
 * Prune archive JSONL files. Deletes entries older than
 * retentionDays (0 = keep forever). Lines without a parseable `ts`
 * are kept. Best-effort per file: a failure never fails compact.
 * Returns the number of lines removed.
 */
function pruneArchive(retentionDays, nowSeconds) {
  if (!retentionDays || retentionDays <= 0) return 0;
  const cutoffMs = (nowSeconds - retentionDays * 24 * 3600) * 1000;
  let removed = 0;
  let files = [];
  try { files = fs.readdirSync(ARCHIVE_DIR).filter((f) => f.endsWith(".jsonl")); } catch { return 0; }
  for (const file of files) {
    const filePath = path.join(ARCHIVE_DIR, file);
    try {
      const lines = fs.readFileSync(filePath, "utf-8").split("\n").filter(Boolean);
      const kept = [];
      let dropped = 0;
      for (const line of lines) {
        let ts = null;
        try { ts = JSON.parse(line)?.ts ?? null; } catch { /* keep unparseable lines */ }
        const ms = ts ? Date.parse(ts) : NaN;
        if (Number.isFinite(ms) && ms < cutoffMs) { dropped += 1; continue; }
        kept.push(line);
      }
      if (dropped > 0) {
        const tmp = `${filePath}.tmp`;
        fs.writeFileSync(tmp, kept.length ? kept.join("\n") + "\n" : "", "utf-8");
        fs.renameSync(tmp, filePath);
        removed += dropped;
      }
    } catch { /* best-effort: leave the file alone */ }
  }
  return removed;
}

/**
 * Prune the queue using the effective queue config from config.json
 * (loadQueueConfig, read fresh on every call — no restart needed).
 * Deletes terminal (replied/acked) messages older than
 * terminal_retention_days, caps terminal records at terminal_cap
 * (oldest first), prunes duplicate-send gate entries older than
 * sends_retention_secs, prunes archive lines older than
 * archive_retention_days (0 = keep forever), and deletes local
 * attachment files of pruned messages. Pending/processing are NEVER
 * deleted. Then incremental_vacuum(1000); a full VACUUM runs only
 * when more than full_vacuum_deleted_threshold rows were deleted or
 * the DB file is larger than full_vacuum_size_mb, followed by a
 * best-effort PRAGMA wal_checkpoint(TRUNCATE).
 * dryRun computes the counts without changing anything.
 * The terminal SELECT fetches only id/updated_at/created_at/
 * attachments, never full text rows.
 */
function compactQueue(opts = {}) {
  const db = openDb(opts.dbPath, { migrate: opts.migrate });
  const dryRun = Boolean(opts.dryRun);
  const qc = loadQueueConfig(loadConfig());
  const now = Math.floor(Date.now() / 1000);
  const cutoff = now - qc.terminal_retention_days * 24 * 3600;
  const terminal = db.prepare(
    "SELECT id, updated_at, created_at, attachments FROM messages WHERE status IN ('replied', 'acked') ORDER BY updated_at ASC, id ASC",
  ).all();
  const ageVictims = terminal.filter((r) => (r.updated_at ?? r.created_at ?? now) < cutoff);
  const ageIds = new Set(ageVictims.map((r) => r.id));
  const remaining = terminal.filter((r) => !ageIds.has(r.id));
  const excess = remaining.length - qc.terminal_cap;
  const capVictims = excess > 0 ? remaining.slice(0, excess) : [];
  const victims = [...ageVictims, ...capVictims];
  const victimIds = victims.map((r) => r.id);
  const oldSends = db.prepare("SELECT COUNT(*) AS n FROM sends WHERE at < ?").get(now - qc.sends_retention_secs)?.n ?? 0;
  const deletedFiles = dryRun ? countLocalAttachmentFiles(victims) : 0;
  if (dryRun) {
    return {
      dry_run: true,
      deleted_messages: victims.length,
      deleted_sends: oldSends,
      deleted_files: deletedFiles,
      would_delete_message_ids: victimIds,
      vacuumed: false,
      db_size_bytes: safeDbSize(),
      queue_config: qc,
    };
  }
  let deletedMessages = 0;
  let deletedSends = 0;
  let removedFiles = 0;
  if (victimIds.length) {
    removedFiles = deleteLocalAttachmentFiles(victims, db);
    const placeholders = victimIds.map(() => "?").join(", ");
    deletedMessages = db.prepare(`DELETE FROM messages WHERE id IN (${placeholders})`).run(...victimIds).changes;
  }
  deletedSends = db.prepare("DELETE FROM sends WHERE at < ?").run(now - qc.sends_retention_secs).changes;
  const archiveDeleted = pruneArchive(qc.archive_retention_days, now);
  db.exec("PRAGMA incremental_vacuum(1000)");
  const deletedRows = deletedMessages + deletedSends;
  const sizeAfter = safeDbSize();
  let vacuumed = false;
  if (deletedRows > qc.full_vacuum_deleted_threshold || (sizeAfter !== null && sizeAfter > qc.full_vacuum_size_mb * 1024 * 1024)) {
    db.exec("VACUUM");
    vacuumed = true;
    try { db.exec("PRAGMA wal_checkpoint(TRUNCATE)"); } catch { /* best-effort only */ }
  }
  return {
    dry_run: false,
    deleted_messages: deletedMessages,
    deleted_sends: deletedSends,
    deleted_files: removedFiles,
    archive_deleted_lines: archiveDeleted,
    vacuumed,
    db_size_bytes: safeDbSize(),
    queue_config: qc,
  };
}

function countLocalAttachmentFiles(rows) {
  let count = 0;
  for (const row of rows) {
    const atts = parseJsonOrNull(row.attachments);
    if (!Array.isArray(atts)) continue;
    for (const att of atts) {
      if (!att?.local_path) continue;
      const abs = path.resolve(String(att.local_path));
      if ((abs === ATTACHMENTS_DIR || abs.startsWith(ATTACHMENTS_DIR + path.sep)) && fs.existsSync(abs)) count += 1;
    }
  }
  return count;
}

function safeDbSize() {
  try { return fs.statSync(DB_PATH).size; } catch { return null; }
}

// ---------------------------------------------------------------------------
// Discord REST (sends + identity only; never used for receiving)
// ---------------------------------------------------------------------------

async function discordRequest(token, method, reqPath, params = undefined, timeoutMs = 30000) {
  const url = DISCORD_API + reqPath;
  const headers = {
    Authorization: `Bot ${token}`,
    "User-Agent": "DiscordBot (Twelve gateway, 1.0)",
    Accept: "application/json",
  };
  const init = { method, headers, signal: AbortSignal.timeout(timeoutMs) };
  if (params !== undefined) {
    init.body = JSON.stringify(params);
    headers["Content-Type"] = "application/json";
  }
  let resp;
  try {
    resp = await fetch(url, init);
  } catch (err) {
    return { status: null, payload: null, error: String(err?.message || err) };
  }
  let payload = null;
  try {
    const text = await resp.text();
    payload = text ? JSON.parse(text) : null;
  } catch { /* non-JSON body */ }
  if (resp.status === 429) {
    const retryAfter = Math.min(Math.max(Number(resp.headers.get("Retry-After") || 1), 0.5), 10);
    await sleep(retryAfter * 1000);
    try {
      const retry = await fetch(url, { ...init, signal: AbortSignal.timeout(timeoutMs) });
      let retryPayload = null;
      try {
        const t = await retry.text();
        retryPayload = t ? JSON.parse(t) : null;
      } catch { /* ignore */ }
      return { status: retry.status, payload: retryPayload, error: retry.status === 200 ? null : `HTTP ${retry.status}` };
    } catch (err) {
      return { status: null, payload: null, error: String(err?.message || err) };
    }
  }
  const error = resp.ok ? null : (payload?.message || `HTTP ${resp.status}`);
  return { status: resp.status, payload, error };
}

function guessContentType(filename) {
  const ext = path.extname(String(filename || "")).toLowerCase();
  const map = {
    ".png": "image/png", ".jpg": "image/jpeg", ".jpeg": "image/jpeg",
    ".gif": "image/gif", ".webp": "image/webp", ".txt": "text/plain",
    ".md": "text/markdown", ".json": "application/json", ".pdf": "application/pdf",
    ".mp3": "audio/mpeg", ".mp4": "video/mp4", ".mov": "video/quicktime",
    ".zip": "application/zip",
  };
  return map[ext] || "application/octet-stream";
}

function buildMultipartBody(payloadJson, files) {
  const boundary = "----TwelveForm" + crypto.randomBytes(16).toString("hex");
  const parts = [];
  const push = (buf) => parts.push(Buffer.isBuffer(buf) ? buf : Buffer.from(buf, "utf-8"));
  push(`--${boundary}\r\n`);
  push(`Content-Disposition: form-data; name="payload_json"\r\n`);
  push("Content-Type: application/json\r\n\r\n");
  push(JSON.stringify(payloadJson));
  push("\r\n");
  files.forEach((file, i) => {
    const safeName = String(file.name || "file").replace(/["\r\n]/g, "_");
    push(`--${boundary}\r\n`);
    push(`Content-Disposition: form-data; name="files[${i}]"; filename="${safeName}"\r\n`);
    push(`Content-Type: ${file.contentType || "application/octet-stream"}\r\n\r\n`);
    push(file.data);
    push("\r\n");
  });
  push(`--${boundary}--\r\n`);
  return { body: Buffer.concat(parts), boundary };
}

async function discordMultipart(token, reqPath, payloadJson, files, timeoutMs = 60000) {
  const { body, boundary } = buildMultipartBody(payloadJson, files);
  const headers = {
    Authorization: `Bot ${token}`,
    "User-Agent": "DiscordBot (Twelve gateway, 1.0)",
    Accept: "application/json",
    "Content-Type": `multipart/form-data; boundary=${boundary}`,
  };
  let resp;
  try {
    resp = await fetch(DISCORD_API + reqPath, {
      method: "POST", headers, body, signal: AbortSignal.timeout(timeoutMs),
    });
  } catch (err) {
    return { status: null, payload: null, error: String(err?.message || err) };
  }
  let payload = null;
  try {
    const text = await resp.text();
    payload = text ? JSON.parse(text) : null;
  } catch { /* non-JSON body */ }
  if (resp.status === 429) {
    const retryAfter = Math.min(Math.max(Number(resp.headers.get("Retry-After") || 1), 0.5), 10);
    await sleep(retryAfter * 1000);
    return discordMultipart(token, reqPath, payloadJson, files, timeoutMs);
  }
  const error = resp.ok ? null : (payload?.message || `HTTP ${resp.status}`);
  return { status: resp.status, payload, error };
}

// ---------------------------------------------------------------------------
// Duplicate-send gate + queue / archive (same design as bridge.py)
// ---------------------------------------------------------------------------

function sendFingerprint(kind, channel, payload) {
  const h = crypto.createHash("sha256");
  h.update(kind, "utf-8");
  h.update("\0");
  h.update(String(channel), "utf-8");
  h.update("\0");
  h.update(payload, "utf-8");
  return h.digest("hex");
}

function gateReserve(st, fp, channel, recordId) {
  const now = Math.floor(Date.now() / 1000);
  const sendsRetention = loadQueueConfig(loadConfig()).sends_retention_secs;
  const sends = (st.recent_sends || []).filter((s) => now - (s.at || 0) < sendsRetention);
  for (const s of sends) {
    if (s.fp === fp && now - (s.at || 0) < SEND_GATE_WINDOW) {
      st.recent_sends = sends;
      return false;
    }
  }
  sends.push({ fp, channel_id: channel, record_id: recordId, at: now });
  st.recent_sends = sends;
  return true;
}

function gateRelease(st, fp) {
  st.recent_sends = (st.recent_sends || []).filter((s) => s.fp !== fp);
}

function reclaimExpiredClaims(st, now) {
  let count = 0;
  for (const rec of st.queue) {
    if (rec.status === "processing" && now - (rec.claimed_at || 0) > CLAIM_LEASE_SECONDS) {
      rec.status = "pending";
      delete rec.claimed_at;
      count += 1;
    }
  }
  return count;
}

function findRecord(st, ref) {
  for (const rec of st.queue) if (rec.id === ref) return rec;
  for (const rec of st.queue) if (String(rec.message_id) === String(ref)) return rec;
  return null;
}

function archiveAppend(channel, entry) {
  if (!channel) return;
  try {
    fs.mkdirSync(ARCHIVE_DIR, { recursive: true });
    fs.appendFileSync(path.join(ARCHIVE_DIR, `${channel}.jsonl`), JSON.stringify(entry) + "\n", "utf-8");
  } catch (err) {
    log(`archive write failed: channel=${channel} error=${err.message}`);
  }
}

function archiveReadTail(channel, limit) {
  try {
    const lines = fs.readFileSync(path.join(ARCHIVE_DIR, `${channel}.jsonl`), "utf-8").split("\n").filter(Boolean);
    const out = [];
    for (const line of lines.slice(-limit)) {
      try { out.push(JSON.parse(line)); } catch { /* skip bad line */ }
    }
    return out;
  } catch {
    return [];
  }
}

// ---------------------------------------------------------------------------
// Attachments: capture, sanitize, download (10 MB cap), local files
// ---------------------------------------------------------------------------

function sanitizeFilename(name) {
  const cleaned = String(name || "file")
    .replace(/[/\\?%*:|"<>]/g, "_")
    .replace(/[\x00-\x1f\x7f]/g, "_")
    .replace(/^\.+/, "_")
    .trim() || "file";
  return cleaned.slice(0, MAX_FILENAME_CHARS);
}

function captureAttachments(msg) {
  if (!Array.isArray(msg.attachments)) return [];
  return msg.attachments.map((a) => ({
    id: a.id != null ? String(a.id) : null,
    filename: a.filename || "file",
    content_type: a.content_type || null,
    size: a.size ?? null,
    url: a.url || null,
    message_id: String(msg.id),
    local_path: null,
    downloaded: false,
  }));
}

async function downloadAttachment(att) {
  if (!att.url) { att.note = "download_error"; return att; }
  if (att.size != null && att.size > MAX_ATTACHMENT_BYTES) {
    att.note = "attachment_skipped_over_limit";
    return att;
  }
  try {
    const resp = await fetch(att.url, { signal: AbortSignal.timeout(60000) });
    if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
    const contentLength = resp.headers.get("content-length");
    if (contentLength !== null && Number(contentLength) > MAX_ATTACHMENT_BYTES) {
      att.note = "attachment_skipped_over_limit";
      return att;
    }
    const buf = Buffer.from(await resp.arrayBuffer());
    if (buf.length > MAX_ATTACHMENT_BYTES) {
      att.note = "attachment_skipped_over_limit";
      return att;
    }
    fs.mkdirSync(ATTACHMENTS_DIR, { recursive: true });
    const localPath = path.join(ATTACHMENTS_DIR, `${att.message_id}_${sanitizeFilename(att.filename)}`);
    fs.writeFileSync(localPath, buf);
    att.local_path = localPath;
    att.downloaded = true;
  } catch (err) {
    att.note = "download_error";
    att.downloaded = false;
    log(`attachment download failed: message=${att.message_id} file=${att.filename} error=${err.message}`);
  }
  return att;
}

// ---------------------------------------------------------------------------
// Outbound sends: chunking, file validation, typing, multipart
// ---------------------------------------------------------------------------

function splitText(text, maxChars = MAX_CHUNK_CHARS) {
  const chars = Array.from(text ?? "");
  if (chars.length === 0) return [""];
  const chunks = [];
  for (let i = 0; i < chars.length; i += maxChars) {
    chunks.push(chars.slice(i, i + maxChars).join(""));
  }
  return chunks;
}

/**
 * Resolve a send file to a path inside the gateway home. Rejects ".."
 * escapes and absolute paths outside HOME. Returns
 * {ok, path, name, size, contentType} or {ok:false, error}.
 */
function resolveLocalFile(p) {
  if (p === null || p === undefined || (typeof p === "string" && p.trim() === "")) {
    return { ok: false, error: "file_path is required" };
  }
  if (typeof p !== "string") return { ok: false, error: "file_path must be a string" };
  const abs = path.isAbsolute(p) ? path.normalize(p) : path.normalize(path.join(HOME, p));
  if (abs !== HOME && !abs.startsWith(HOME + path.sep)) {
    return { ok: false, error: "file path outside gateway home" };
  }
  let stat;
  try {
    stat = fs.statSync(abs);
  } catch {
    return { ok: false, error: "file not found" };
  }
  if (!stat.isFile()) return { ok: false, error: "file path is not a file" };
  if (stat.size > MAX_SEND_FILE_BYTES) return { ok: false, error: "file exceeds 25 MB" };
  return { ok: true, path: abs, name: path.basename(abs), size: stat.size, contentType: guessContentType(abs) };
}

function normalizeSendFiles(body) {
  if (!body || typeof body !== "object") return [];
  const raw = body.files ?? (body.file_path !== undefined ? [body.file_path] : []);
  const list = Array.isArray(raw) ? raw : [raw];
  return list.map((f) => (typeof f === "string" ? f : f?.path ?? f?.file_path ?? "")).filter((f) => f !== "");
}

async function sendTyping(channel) {
  const token = readBotToken();
  if (!token) return;
  try {
    await discordRequest(token, "POST", `/channels/${channel}/typing`);
  } catch { /* best-effort only */ }
}

async function sendToDiscord(channel, text, replyMessageId = null, opts = {}) {
  const token = readBotToken();
  if (!token) return [503, { ok: false, error: "bot token not configured yet" }];
  const filePaths = normalizeSendFiles(opts.body ?? opts);
  const files = [];
  for (const fp of filePaths) {
    const resolved = resolveLocalFile(fp);
    if (!resolved.ok) return [400, { ok: false, error: resolved.error }];
    files.push({ ...resolved, data: fs.readFileSync(resolved.path) });
  }
  const hasText = typeof text === "string" && text.length > 0;
  if (!hasText && files.length === 0) {
    return [400, { ok: false, error: "text or files are required" }];
  }
  const chunks = splitText(text || "");
  // One gate entry covers the whole chunk set.
  const fp = sendFingerprint("msg", channel, JSON.stringify({
    text: text || "",
    reply_to: replyMessageId != null ? String(replyMessageId) : null,
    files: files.map((f) => ({ name: f.name, size: f.size })),
  }));
  let st = loadState();
  if (!gateReserve(st, fp, channel, opts.recordId ?? null)) {
    saveState(st);
    log(`duplicate send blocked: channel=${channel}`);
    return [409, { ok: false, error: "duplicate send blocked" }];
  }
  saveState(st);
  await sendTyping(channel);
  const messageIds = [];
  let firstPayload = null;
  for (let i = 0; i < chunks.length; i++) {
    const isFirst = i === 0;
    const params = {};
    if (chunks[i]) params.content = chunks[i];
    if (isFirst && replyMessageId) params.message_reference = { message_id: String(replyMessageId) };
    let result;
    if (isFirst && files.length) {
      result = await discordMultipart(token, `/channels/${channel}/messages`, params, files);
    } else {
      result = await discordRequest(token, "POST", `/channels/${channel}/messages`, params);
    }
    if (result.status === null || result.status < 200 || result.status >= 300) {
      const st2 = loadState();
      gateRelease(st2, fp);
      saveState(st2);
      log(`send failed: channel=${channel} chunk=${i + 1}/${chunks.length} error=${result.error || `HTTP ${result.status}`}`);
      return [502, {
        ok: false,
        error: result.error || `HTTP ${result.status}`,
        chunks_sent: i,
        ...(i > 0 ? { note: "partial send; earlier chunks were delivered" } : {}),
      }];
    }
    messageIds.push(result.payload?.id ?? null);
    if (isFirst) firstPayload = result.payload;
    const st3 = loadState();
    archiveAppend(channel, {
      ts: null,
      direction: "out",
      channel_id: channel,
      record_id: opts.recordId ?? null,
      message_id: result.payload?.id || null,
      sender_id: st3.bot_id,
      sender_name: st3.bot_username,
      text: chunks[i],
      mentioned_bot: false,
      reply_to: replyMessageId ? { message_id: String(replyMessageId) } : null,
      chunk: `${i + 1}/${chunks.length}`,
    });
  }
  return [200, { ok: true, discord: firstPayload, chunks: chunks.length, message_ids: messageIds }];
}

// ---------------------------------------------------------------------------
// Proxy-aware WebSocket client (stdlib only)
// ---------------------------------------------------------------------------
// Node's global WebSocket ignores the egress proxy in this VM, so a
// direct wss:// connection dies with close 1006. This client speaks
// the WebSocket protocol over a raw socket: when HTTPS_PROXY /
// https_proxy is set it CONNECT-tunnels through that proxy first,
// otherwise it connects directly with TLS. Proxy credentials from the
// proxy URL are used for Proxy-Authorization and are never logged.

function proxyFor(host) {
  const proxyUrl = process.env.HTTPS_PROXY || process.env.https_proxy || process.env.HTTP_PROXY || process.env.http_proxy;
  if (!proxyUrl) return null;
  const noProxy = (process.env.NO_PROXY || process.env.no_proxy || "").split(",").map((s) => s.trim()).filter(Boolean);
  if (noProxy.some((entry) => host === entry || host.endsWith(entry.replace(/^\./, ".")))) return null;
  try {
    return new URL(proxyUrl);
  } catch {
    return null;
  }
}

function connectTunnel(proxy, targetHost, targetPort) {
  return new Promise((resolve, reject) => {
    const sock = net.connect({ host: proxy.hostname, port: Number(proxy.port || 80) });
    const onError = (err) => reject(err);
    sock.once("error", onError);
    sock.once("connect", () => {
      const headers = [
        `CONNECT ${targetHost}:${targetPort} HTTP/1.1`,
        `Host: ${targetHost}:${targetPort}`,
      ];
      if (proxy.username || proxy.password) {
        const creds = Buffer.from(`${decodeURIComponent(proxy.username)}:${decodeURIComponent(proxy.password)}`).toString("base64");
        headers.push(`Proxy-Authorization: Basic ${creds}`);
      }
      headers.push("", "");
      sock.write(headers.join("\r\n"));
      let buf = Buffer.alloc(0);
      const onData = (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        const end = buf.indexOf("\r\n\r\n");
        if (end === -1) return;
        const head = buf.slice(0, end).toString("utf-8");
        const status = Number((head.split("\r\n")[0].match(/HTTP\/\S+ (\d+)/) || [])[1]);
        sock.off("data", onData);
        sock.off("error", onError);
        if (status === 200) {
          const rest = buf.slice(end + 4);
          if (rest.length) sock.unshift(rest);
          resolve(sock);
        } else {
          sock.destroy();
          reject(new Error(`proxy CONNECT rejected with HTTP ${status}`));
        }
      };
      sock.on("data", onData);
    });
  });
}

class RawWebSocket {
  constructor(url) {
    this.url = new URL(url);
    this.socket = null;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.handlers = { open: [], message: [], close: [], error: [] };
    this.closed = false;
  }

  on(event, fn) {
    this.handlers[event].push(fn);
  }
  emit(event, ...args) {
    for (const fn of this.handlers[event] || []) {
      try { fn(...args); } catch (err) { log(`ws handler error: ${err.message}`); }
    }
  }

  async connect() {
    const host = this.url.hostname;
    const port = Number(this.url.port || 443);
    const proxy = proxyFor(host);
    let raw;
    if (proxy) {
      raw = await connectTunnel(proxy, host, port);
    } else {
      raw = net.connect({ host, port });
      await new Promise((resolve, reject) => {
        raw.once("connect", resolve);
        raw.once("error", reject);
      });
    }
    this.socket = tls.connect({ socket: raw, servername: host });
    await new Promise((resolve, reject) => {
      this.socket.once("secureConnect", resolve);
      this.socket.once("error", reject);
    });
    // WebSocket handshake.
    const key = crypto.randomBytes(16).toString("base64");
    const reqPath = `${this.url.pathname}${this.url.search}`;
    this.socket.write(
      [
        `GET ${reqPath} HTTP/1.1`,
        `Host: ${host}`,
        "Upgrade: websocket",
        "Connection: Upgrade",
        `Sec-WebSocket-Key: ${key}`,
        "Sec-WebSocket-Version: 13",
        "",
        "",
      ].join("\r\n"),
    );
    await new Promise((resolve, reject) => {
      let buf = Buffer.alloc(0);
      const onData = (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        const end = buf.indexOf("\r\n\r\n");
        if (end === -1) return;
        const head = buf.slice(0, end).toString("utf-8");
        const status = Number((head.split("\r\n")[0].match(/HTTP\/\S+ (\d+)/) || [])[1]);
        this.socket.off("data", onData);
        if (status === 101) {
          const rest = buf.slice(end + 4);
          if (rest.length) this.buffer = Buffer.concat([this.buffer, rest]);
          resolve();
        } else {
          reject(new Error(`websocket handshake rejected with HTTP ${status}`));
        }
      };
      this.socket.on("data", onData);
      this.socket.once("error", reject);
    });
    this.socket.on("data", (chunk) => this.onData(chunk));
    this.socket.on("close", () => this.emitClose(1006, ""));
    this.socket.on("error", (err) => this.emit("error", err));
    this.emit("open");
  }

  onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      if (this.buffer.length < 2) return;
      const b0 = this.buffer[0];
      const b1 = this.buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (this.buffer.length < 4) return;
        len = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (this.buffer.length < 10) return;
        len = Number(this.buffer.readBigUInt64BE(2));
        offset = 10;
      }
      // Server frames are unmasked; if masked, skip the 4-byte key.
      const masked = (b1 & 0x80) !== 0;
      if (masked) offset += 4;
      if (this.buffer.length < offset + len) return;
      let payload = this.buffer.slice(offset, offset + len);
      if (masked) {
        const key = this.buffer.slice(offset - 4, offset);
        const unmasked = Buffer.from(payload);
        for (let i = 0; i < unmasked.length; i++) unmasked[i] ^= key[i % 4];
        payload = unmasked;
      }
      this.buffer = this.buffer.slice(offset + len);
      if (opcode === 9) {
        // Ping -> Pong.
        this.sendFrame(10, payload);
      } else if (opcode === 8) {
        const code = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
        const reason = payload.length > 2 ? payload.slice(2).toString("utf-8") : "";
        this.emitClose(code, reason);
        return;
      } else if (opcode === 0) {
        this.fragments.push(payload);
        if (fin) {
          const msg = Buffer.concat(this.fragments).toString("utf-8");
          this.fragments = [];
          this.emit("message", msg);
        }
      } else if (opcode === 1) {
        if (fin) {
          this.emit("message", payload.toString("utf-8"));
        } else {
          this.fragments = [payload];
        }
      }
      // Opcode 2 (binary) is not used by the Discord Gateway; ignore it.
    }
  }

  sendFrame(opcode, payload) {
    if (!this.socket || this.socket.destroyed) return;
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.from([0x80 | opcode, 0x80 | len]);
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i % 4];
    this.socket.write(Buffer.concat([header, mask, masked]));
  }

  sendText(text) {
    this.sendFrame(1, Buffer.from(text, "utf-8"));
  }

  emitClose(code, reason) {
    if (this.closed) return;
    this.closed = true;
    this.emit("close", code, reason);
  }

  close(code = 1000, reason = "") {
    if (!this.socket || this.socket.destroyed) return;
    try {
      const payload = Buffer.alloc(2 + Buffer.byteLength(reason));
      payload.writeUInt16BE(code, 0);
      payload.write(reason, 2, "utf-8");
      this.sendFrame(8, payload);
    } catch { /* already closing */ }
    this.socket.destroy();
  }
}

// ---------------------------------------------------------------------------
// Gateway client (OpenClaw gateway.ts lifecycle)
// ---------------------------------------------------------------------------

const gw = {
  ws: null,
  seq: null,
  sessionId: null,
  resumeGatewayUrl: null,
  heartbeatTimer: null,
  firstHeartbeatTimer: null,
  lastHeartbeatAck: true,
  isConnected: false,
  isConnecting: false,
  shouldReconnect: true,
  reconnectAttempts: 0,
  consecutiveResumeFailures: 0,
  reconnectTimer: null,
  token: null,
  gatewayUrl: DEFAULT_GATEWAY_URL,
  fatal: false,
};

function stopHeartbeat() {
  clearTimeout(gw.heartbeatTimer);
  clearTimeout(gw.firstHeartbeatTimer);
  gw.heartbeatTimer = null;
  gw.firstHeartbeatTimer = null;
}

function stopReconnectTimer() {
  clearTimeout(gw.reconnectTimer);
  gw.reconnectTimer = null;
}

function gwSend(payload) {
  if (!gw.ws) throw new Error("gateway socket is not open");
  const text = JSON.stringify(payload);
  if (Buffer.byteLength(text, "utf-8") > 4096) throw new Error("gateway payload exceeds 4096 bytes");
  gw.ws.sendText(text);
}

function sendHeartbeat() {
  if (!gw.ws) return;
  gw.lastHeartbeatAck = false;
  try {
    gwSend({ op: OP.Heartbeat, d: gw.seq });
  } catch (err) {
    log(`heartbeat send failed: ${err.message}`);
  }
}

function scheduleHeartbeatCycle(intervalMs) {
  gw.heartbeatTimer = setTimeout(() => {
    gw.heartbeatTimer = null;
    if (!gw.lastHeartbeatAck) {
      log("heartbeat ACK timeout; reconnecting (zombie)");
      scheduleReconnect({ reason: "zombie", preferResume: true });
      return;
    }
    sendHeartbeat();
    scheduleHeartbeatCycle(intervalMs);
  }, intervalMs);
  gw.heartbeatTimer.unref?.();
}

function resetSessionState() {
  gw.sessionId = null;
  gw.resumeGatewayUrl = null;
  gw.seq = null;
  gw.consecutiveResumeFailures = 0;
}

function getResumeState() {
  return gw.sessionId && gw.seq !== null ? { sessionId: gw.sessionId, sequence: gw.seq } : null;
}

function scheduleReconnect({ reason, preferResume, closeCode, minDelayMs = 0 }) {
  if (!gw.shouldReconnect) return;
  stopHeartbeat();
  stopReconnectTimer();
  try { gw.ws?.close(); } catch { /* ignore */ }
  gw.ws = null;
  gw.isConnecting = false;
  gw.isConnected = false;
  gw.reconnectAttempts += 1;
  if (gw.reconnectAttempts > MAX_RECONNECT_ATTEMPTS) {
    log(`max reconnect attempts (${MAX_RECONNECT_ATTEMPTS}) reached; giving up until token changes`);
    gw.fatal = true;
    return;
  }
  let shouldResume = preferResume && getResumeState() !== null;
  if (shouldResume && gw.consecutiveResumeFailures >= RESUME_FAILURE_THRESHOLD) {
    resetSessionState();
    shouldResume = false;
    log(`forcing fresh IDENTIFY after ${RESUME_FAILURE_THRESHOLD} failed resume attempts`);
  }
  if (shouldResume) gw.consecutiveResumeFailures += 1;
  else gw.consecutiveResumeFailures = 0;
  const delay = Math.max(minDelayMs, Math.min(30000, 1000 * 2 ** Math.min(gw.reconnectAttempts, 5)));
  log(`gateway reconnect in ${delay}ms (reason=${reason}, resume=${shouldResume})`);
  gw.reconnectTimer = setTimeout(() => {
    gw.reconnectTimer = null;
    connectGateway(shouldResume);
  }, delay);
  gw.reconnectTimer.unref?.();
}

async function connectGateway(resume = false) {
  stopReconnectTimer();
  stopHeartbeat();
  if (gw.isConnecting) return;
  gw.isConnecting = true;
  gw.lastHeartbeatAck = true;
  const baseUrl = resume && gw.resumeGatewayUrl ? gw.resumeGatewayUrl : gw.gatewayUrl;
  const url = baseUrl.includes("?") ? baseUrl : `${baseUrl}?v=10&encoding=json`;
  const ws = new RawWebSocket(url);
  gw.ws = ws;
  gw.isConnected = false;

  ws.on("open", () => {
    if (ws !== gw.ws) return;
    gw.isConnecting = false;
    log("gateway websocket opened");
  });

  ws.on("message", (text) => {
    if (ws !== gw.ws) return;
    let payload;
    try {
      payload = JSON.parse(text);
    } catch {
      log("invalid gateway payload; ignoring");
      return;
    }
    if (payload.s !== null && payload.s !== undefined) gw.seq = payload.s;
    switch (payload.op) {
      case OP.Hello: {
        const intervalMs = Number(payload.d?.heartbeat_interval) || 45000;
        stopHeartbeat();
        gw.firstHeartbeatTimer = setTimeout(() => {
          gw.firstHeartbeatTimer = null;
          sendHeartbeat();
          scheduleHeartbeatCycle(intervalMs);
        }, Math.max(0, intervalMs * Math.random()));
        gw.firstHeartbeatTimer.unref?.();
        const resumeState = resume ? getResumeState() : null;
        if (resumeState) {
          try {
            gwSend({ op: OP.Resume, d: { token: gw.token, session_id: resumeState.sessionId, seq: resumeState.sequence } });
          } catch (err) {
            log(`resume send failed: ${err.message}`);
          }
        } else {
          try {
            gwSend({
              op: OP.Identify,
              d: {
                token: gw.token,
                intents: INTENTS,
                properties: { os: process.platform, browser: "twelve", device: "twelve" },
              },
            });
          } catch (err) {
            log(`identify send failed: ${err.message}`);
            scheduleReconnect({ reason: "identify", preferResume: false });
          }
        }
        break;
      }
      case OP.HeartbeatAck:
        gw.lastHeartbeatAck = true;
        break;
      case OP.Heartbeat:
        sendHeartbeat();
        break;
      case OP.Dispatch:
        handleDispatch(payload);
        break;
      case OP.InvalidSession:
        if (!payload.d) resetSessionState();
        scheduleReconnect({
          reason: "invalid-session",
          preferResume: Boolean(payload.d),
          minDelayMs: 1000 + Math.floor(Math.random() * 4000),
        });
        break;
      case OP.Reconnect:
        scheduleReconnect({ reason: "reconnect-opcode", preferResume: true });
        break;
      default:
        break;
    }
  });

  ws.on("close", (code, reason) => {
    if (ws !== gw.ws) return;
    stopHeartbeat();
    gw.isConnecting = false;
    gw.isConnected = false;
    log(`gateway websocket closed: code=${code}${reason ? ` reason=${String(reason).slice(0, 120)}` : ""}`);
    if (!gw.shouldReconnect) return;
    if (FATAL_CLOSE_CODES.has(code)) {
      gw.shouldReconnect = false;
      gw.fatal = true;
      log(`fatal gateway close code ${code}; not reconnecting until token changes`);
      return;
    }
    const canResume = code !== 4007;
    if (!canResume) resetSessionState();
    scheduleReconnect({ reason: "close", preferResume: canResume, closeCode: code });
  });

  ws.on("error", (err) => {
    if (ws !== gw.ws) return;
    log(`gateway websocket error: ${err?.message || err}`);
  });

  try {
    await ws.connect();
  } catch (err) {
    if (ws !== gw.ws) return;
    gw.isConnecting = false;
    log(`gateway connect failed: ${err?.message || err}`);
    scheduleReconnect({ reason: "close", preferResume: Boolean(getResumeState()) });
  }
}

function disconnectGateway() {
  gw.shouldReconnect = false;
  stopReconnectTimer();
  stopHeartbeat();
  try { gw.ws?.close(1000, "Client disconnect"); } catch { /* ignore */ }
  gw.ws = null;
  gw.isConnecting = false;
  gw.isConnected = false;
  gw.reconnectAttempts = 0;
  gw.consecutiveResumeFailures = 0;
  gw.fatal = false;
}

function handleDispatch(payload) {
  const event = payload.t;
  const data = payload.d || {};
  if (event === "READY") {
    gw.sessionId = data.session_id || null;
    gw.resumeGatewayUrl = data.resume_gateway_url || null;
    gw.reconnectAttempts = 0;
    gw.consecutiveResumeFailures = 0;
    gw.isConnected = true;
    const user = data.user || {};
    log(`gateway READY: @${user.username || "?"} (id ${user.id || "?"}) session=${gw.sessionId ? "set" : "none"}`);
    // Presence: show online, like OpenClaw's PresenceUpdate after READY.
    try {
      gwSend({ op: OP.PresenceUpdate, d: { since: null, activities: [{ name: "in jokernov discord", type: 0 }], status: "online", afk: false } });
    } catch (err) {
      log(`presence update failed: ${err.message}`);
    }
    return;
  }
  if (event === "RESUMED") {
    gw.reconnectAttempts = 0;
    gw.consecutiveResumeFailures = 0;
    gw.isConnected = true;
    log("gateway RESUMED");
    return;
  }
  if (event !== "MESSAGE_CREATE") return;
  enqueueMessage(data).catch((err) => log(`enqueue failed: ${err.message}`));
}

// ---------------------------------------------------------------------------
// MESSAGE_CREATE ingress: settings enforcement, DM/guild tagging,
// attachment capture, SQLite insert, then attachment downloads.
// The record is saved/archived BEFORE any download starts, so a slow
// download never blocks enqueueing.
// ---------------------------------------------------------------------------

async function enqueueMessage(msg) {
  const cfg = loadConfig();
  const bid = botId(cfg);
  const author = msg.author || {};
  const authorId = author.id != null ? String(author.id) : null;
  if (authorId !== null && authorId === bid) return null; // never queue our own messages
  const guildId = msg.guild_id != null ? String(msg.guild_id) : null;
  const isDm = guildId === null;
  const channel = String(msg.channel_id);
  const messageId = String(msg.id);
  // Item 1 (2026-12-03): never queue another bot's messages — this is
  // the cut that breaks the bot-to-bot greeting loop at ingress.
  // Discord sets author.bot on bot users and on webhook authors.
  if (author.bot === true) {
    log(`MESSAGE_CREATE skipped: msg=${messageId} channel=${channel} sender=${author.username || "?"} reason=bot-sender`);
    return null;
  }

  const db = openDb();
  const existing = db.prepare("SELECT * FROM messages WHERE message_id = ?").get(messageId);
  if (existing) {
    log(`MESSAGE_CREATE duplicate ignored: msg=${messageId} id=${existing.id}`);
    return rowToRecord(existing);
  }

  const content = msg.content || "";
  // Item 2: bot authors are rejected above, so `mentioned` here only
  // ever reflects a human's @ / reply-to — a bot pinging Twelve never
  // counts as addressed.
  let mentioned = false;
  if (content.includes(`<@${bid}>`) || content.includes(`<@!${bid}>`)) mentioned = true;
  const refMsg = msg.referenced_message || null;
  let replyTo = null;
  if (refMsg) {
    const refAuthorId = refMsg.author?.id != null ? String(refMsg.author.id) : null;
    if (refAuthorId === bid) mentioned = true;
    replyTo = {
      message_id: refMsg.id,
      sender_id: refAuthorId,
      sender_name: refMsg.author?.username,
      text: (refMsg.content || "").slice(0, 200),
    };
  }

  // Settings enforcement (fresh load every time; no restart needed).
  const { settings, loaded, error: settingsError } = loadSettings();
  const place = isDm ? { kind: "dm" } : { kind: "guild", guild_id: guildId, channel_id: channel };
  const resolved = resolveSettings(settings, place);
  const decision = decideEnqueue(
    { sender_id: authorId, is_dm: isDm, mentioned_bot: mentioned, guild_id: guildId, channel_id: channel },
    { settings: resolved, owner_user_id: cfg.owner_user_id, seen_in_guild: isDm ? getSeenGuildSenders(db) : undefined, bot_id: bid },
  );
  if (!decision.enqueue) {
    log(`MESSAGE_CREATE skipped: msg=${messageId} channel=${channel} sender=${author.username || "?"} reason=${decision.reason} settings_loaded=${loaded}${settingsError ? ` settings_error=${settingsError}` : ""}`);
    return null;
  }

  const attachments = captureAttachments(msg);
  const st = loadState();
  const record = {
    id: st.next_id,
    channel_id: channel,
    message_id: messageId,
    guild_id: guildId,
    is_dm: isDm,
    sender_id: authorId,
    sender_name: author.username,
    sender_display_name: author.global_name,
    text: content,
    mentioned_bot: mentioned,
    reply_to: replyTo,
    attachments,
    timestamp: msg.timestamp,
    status: "pending",
  };
  const insert = db.prepare(
    `INSERT INTO messages (${MESSAGE_COLUMNS.join(", ")}) ` +
    `VALUES (${MESSAGE_COLUMNS.map((c) => "$" + c).join(", ")})`,
  );
  insert.run(recordToRow(record));
  setMeta(db, "next_id", String(st.next_id + 1));
  try {
    if (st.last_message_id === null || BigInt(record.message_id) > BigInt(st.last_message_id)) {
      setMeta(db, "last_message_id", record.message_id);
    }
  } catch { setMeta(db, "last_message_id", record.message_id); }
  if (!isDm && authorId) addSeenGuildSender(authorId, db);
  archiveAppend(record.channel_id, {
    ts: record.timestamp,
    direction: "in",
    channel_id: record.channel_id,
    guild_id: record.guild_id,
    is_dm: record.is_dm,
    record_id: record.id,
    message_id: record.message_id,
    sender_id: record.sender_id,
    sender_name: record.sender_name,
    text: record.text,
    mentioned_bot: record.mentioned_bot,
    reply_to: record.reply_to,
    attachments: record.attachments,
  });
  log(`MESSAGE_CREATE queued: id=${record.id} msg=${record.message_id} channel=${record.channel_id} guild=${isDm ? "DM" : guildId} sender=${record.sender_name || "?"} mentioned=${mentioned}`);
  // Downloads happen after the sync insert + archive, and never block
  // the caller from seeing the record in the queue.
  if (attachments.length) {
    for (const att of attachments) await downloadAttachment(att);
    db.prepare("UPDATE messages SET attachments = ?, updated_at = ? WHERE id = ?").run(
      JSON.stringify(attachments), Math.floor(Date.now() / 1000), record.id,
    );
  }
  return record;
}

// ---------------------------------------------------------------------------
// HTTP API (same surface as bridge.py, plus /dm and /settings)
// ---------------------------------------------------------------------------

const KNOWN_ENDPOINTS = new Set(["pending", "reply", "send", "ack", "status", "archive", "dm", "settings"]);

function pathShape(urlPath) {
  const parts = urlPath.split("/").filter(Boolean);
  if (!parts.length) return "/";
  return "/" + parts.map((p, i) => (i > 0 && KNOWN_ENDPOINTS.has(p) ? p : "<seg>")).join("/");
}

function routeRequest(req) {
  const token = loadConfig().bridge_token || "";
  if (!token) return [null, null];
  const url = new URL(req.url, "http://localhost");
  const parts = url.pathname.split("/").filter(Boolean);
  if (parts.length !== 2 && parts.length !== 3) return [null, null];
  const tokenBuf = Buffer.from(parts[0]);
  const wantBuf = Buffer.from(token);
  if (tokenBuf.length !== wantBuf.length || !crypto.timingSafeEqual(tokenBuf, wantBuf)) return [null, null];
  if (parts.length === 3) {
    if (parts[1] === "archive") return ["archive", parts[2]];
    if (parts[1] === "settings") {
      try { return ["settings", decodeURIComponent(parts[2])]; } catch { return ["settings", parts[2]]; }
    }
    return [null, null];
  }
  if (!KNOWN_ENDPOINTS.has(parts[1])) return [null, null];
  return [parts[1], null];
}

function sendJson(res, code, obj) {
  const body = Buffer.from(JSON.stringify(obj), "utf-8");
  res.writeHead(code, { "Content-Type": "application/json; charset=utf-8", "Content-Length": body.length });
  res.end(body);
}

function send404(req, res) {
  log(`request rejected: method=${req.method} path=${pathShape(new URL(req.url, "http://localhost").pathname)}`);
  const body = Buffer.from("not found", "utf-8");
  res.writeHead(404, { "Content-Type": "text/plain; charset=utf-8", "Content-Length": body.length });
  res.end(body);
}

function readBodyJson(req) {
  return new Promise((resolve, reject) => {
    const chunks = [];
    let total = 0;
    req.on("data", (chunk) => {
      total += chunk.length;
      if (total > 1024 * 1024) reject(new Error("body too large"));
      chunks.push(chunk);
    });
    req.on("end", () => {
      const raw = Buffer.concat(chunks).toString("utf-8");
      if (!raw) return resolve({});
      try { resolve(JSON.parse(raw)); } catch { reject(new Error("invalid json")); }
    });
    req.on("error", reject);
  });
}

async function handleRequest(req, res) {
  const url = new URL(req.url, "http://localhost");
  const [endpoint, arg] = routeRequest(req);
  if (endpoint === null) { send404(req, res); return; }

  if (req.method === "GET" && endpoint === "status") {
    const cfg = loadConfig();
    // Counts come from COUNT(*) queries (queueCounts), never from a
    // full-table loadState(); identity comes from meta.
    const counts = queueCounts();
    const dbForMeta = openDb();
    const botIdMeta = getMeta(dbForMeta, "bot_id");
    const botUsernameMeta = getMeta(dbForMeta, "bot_username");
    const lastMessageId = getMeta(dbForMeta, "last_message_id");
    const { loaded: settingsLoaded, error: settingsError } = loadSettings();
    sendJson(res, 200, {
      bound: Boolean(cfg.guild_id && cfg.channel_id),
      guild_id: cfg.guild_id || DEFAULT_GUILD_ID,
      channel_id: cfg.channel_id || DEFAULT_CHANNEL_ID,
      bot_id: botIdMeta || cfg.bot_id || DEFAULT_BOT_ID,
      bot_username: botUsernameMeta,
      discord_active: gw.isConnected,
      gateway_connected: gw.isConnected,
      gateway_fatal: gw.fatal,
      token_present: readBotToken() !== null,
      queue_total: counts.total,
      queue_pending: counts.pending,
      queue_processing: counts.processing,
      queue_dm_total: counts.dm_total,
      queue_dm_pending: counts.dm_pending,
      queue_guild_pending: counts.guild_pending,
      settings_loaded: settingsLoaded,
      settings_error: settingsError,
      queue_db: queueDbInfo(),
      queue_config: loadQueueConfig(cfg),
      last_message_id: lastMessageId,
    });
    return;
  }

  if (req.method === "GET" && endpoint === "settings") {
    const { settings, loaded, error } = loadSettings();
    const placeParam = url.searchParams.get("place") ?? (arg ?? null);
    if (placeParam === null) {
      const server = {};
      const channel = {};
      for (const key of Object.keys(settings || {})) {
        if (key.startsWith("server:")) server[key] = resolveSettings(settings, key);
        if (key.startsWith("channel:")) channel[key] = resolveSettings(settings, key);
      }
      sendJson(res, 200, {
        ok: true,
        loaded,
        error,
        defaults: resolveSettings(settings, { kind: "defaults" }),
        dms: resolveSettings(settings, { kind: "dm" }),
        server,
        channel,
      });
      return;
    }
    const place = parsePlace(placeParam);
    if (place === null) {
      sendJson(res, 400, { ok: false, error: "place must be defaults, dms, server:<guild_id> or channel:<guild_id>:<channel_id>" });
      return;
    }
    sendJson(res, 200, { ok: true, loaded, error, place: placeParam, settings: resolveSettings(settings, place) });
    return;
  }

  if (req.method === "GET" && endpoint === "archive") {
    const tail = Math.max(1, Math.min(Number(url.searchParams.get("tail") || 200) || 200, 5000));
    sendJson(res, 200, archiveReadTail(arg, tail));
    return;
  }

  if (req.method === "GET" && endpoint === "pending") {
    const rawChannel = url.searchParams.has("channel_id") ? url.searchParams.get("channel_id") : null;
    const filterActive = rawChannel !== null;
    const channelFilter = rawChannel || null;
    const idleOnly = url.searchParams.get("idle_only") || "0";
    if ((idleOnly !== "0" && idleOnly !== "1") || (idleOnly === "1" && channelFilter === null)) {
      sendJson(res, 400, { ok: false, error: "idle_only requires a valid channel_id" });
      return;
    }
    let limit = null;
    if (url.searchParams.has("limit")) {
      limit = Number(url.searchParams.get("limit"));
      if (!Number.isInteger(limit) || limit < 1 || limit > 1000) {
        sendJson(res, 400, { ok: false, error: "limit must be between 1 and 1000" });
        return;
      }
    }
    let dmFilter = null;
    if (url.searchParams.has("is_dm")) {
      const raw = url.searchParams.get("is_dm");
      if (raw === "1") dmFilter = true;
      else if (raw === "0") dmFilter = false;
      else { sendJson(res, 400, { ok: false, error: "is_dm must be 0 or 1" }); return; }
    }
    const now = Math.floor(Date.now() / 1000);
    const st = loadState();
    const reclaimed = reclaimExpiredClaims(st, now);
    const claimed = [];
    const busy = idleOnly === "1" && st.queue.some((r) => r.channel_id === channelFilter && r.status === "processing");
    if (!busy) {
      for (const rec of st.queue) {
        if (rec.status !== "pending") continue;
        if (filterActive && rec.channel_id !== channelFilter) continue;
        // Records predating is_dm count as guild.
        if (dmFilter === true && !rec.is_dm) continue;
        if (dmFilter === false && rec.is_dm) continue;
        rec.status = "processing";
        rec.claimed_at = now;
        claimed.push(rec);
        if (limit !== null && claimed.length >= limit) break;
      }
    }
    if (claimed.length || reclaimed) saveState(st);
    sendJson(res, 200, claimed);
    return;
  }

  if (req.method === "POST" && endpoint === "dm") {
    let body;
    try {
      body = await readBodyJson(req);
    } catch {
      sendJson(res, 400, { ok: false, error: "invalid json" });
      return;
    }
    if (body.user_id === undefined || body.user_id === null || String(body.user_id) === "") {
      sendJson(res, 400, { ok: false, error: "user_id is required" });
      return;
    }
    const token = readBotToken();
    if (!token) { sendJson(res, 503, { ok: false, error: "bot token not configured yet" }); return; }
    const { status, payload, error } = await discordRequest(token, "POST", "/users/@me/channels", { recipient_id: String(body.user_id) });
    if (status === null || status < 200 || status >= 300) {
      sendJson(res, 502, { ok: false, error: error || `HTTP ${status}` });
      return;
    }
    sendJson(res, 200, { ok: true, channel_id: payload?.id || null });
    return;
  }

  if (req.method === "POST" && ["reply", "send", "ack"].includes(endpoint)) {
    let body;
    try {
      body = await readBodyJson(req);
    } catch {
      sendJson(res, 400, { ok: false, error: "invalid json" });
      return;
    }
    if (endpoint === "ack") {
      if (body.id === undefined || body.id === null) { sendJson(res, 400, { ok: false, error: "id is required" }); return; }
      const st = loadState();
      const rec = findRecord(st, body.id);
      if (!rec) { sendJson(res, 404, { ok: false, error: "message not found" }); return; }
      rec.status = "acked";
      rec.acked_at = Math.floor(Date.now() / 1000);
      rec.updated_at = rec.acked_at;
      saveState(st);
      sendJson(res, 200, { ok: true, id: rec.id });
      return;
    }
    if (endpoint === "send") {
      const channel = String(body.channel_id || channelId(loadConfig()));
      const files = normalizeSendFiles(body);
      if ((typeof body.text !== "string" || !body.text) && files.length === 0) {
        sendJson(res, 400, { ok: false, error: "channel_id and text are required" });
        return;
      }
      const [code, payload] = await sendToDiscord(channel, body.text || "", null, { body });
      sendJson(res, code, payload);
      return;
    }
    // reply
    const replyFiles = normalizeSendFiles(body);
    if (body.in_reply_to === undefined || body.in_reply_to === null || (!body.text && replyFiles.length === 0)) {
      sendJson(res, 400, { ok: false, error: "in_reply_to and text are required" });
      return;
    }
    let st = loadState();
    const rec = findRecord(st, body.in_reply_to);
    if (!rec) { sendJson(res, 404, { ok: false, error: "message not found" }); return; }
    const [code, payload] = await sendToDiscord(rec.channel_id, body.text || "", rec.message_id, { body, recordId: rec.id });
    if (code !== 200) { sendJson(res, code, payload); return; }
    st = loadState();
    const rec2 = findRecord(st, rec.id);
    if (rec2) {
      rec2.status = "replied";
      rec2.replied_at = Math.floor(Date.now() / 1000);
      rec2.updated_at = rec2.replied_at;
      rec2.reply_text = body.text || "";
      saveState(st);
    }
    sendJson(res, 200, { ok: true, id: rec.id, discord: payload.discord, chunks: payload.chunks, message_ids: payload.message_ids });
    return;
  }

  send404(req, res);
}

// ---------------------------------------------------------------------------
// Token / gateway loop
// ---------------------------------------------------------------------------

async function fetchGatewayInfo(token) {
  const { status, payload } = await discordRequest(token, "GET", "/gateway/bot");
  if (status === 200 && payload?.url) {
    gw.gatewayUrl = payload.url;
    log(`gateway info: url=${payload.url} shards=${payload.shards ?? 1}`);
    return true;
  }
  log(`GET /gateway/bot returned HTTP ${status}; using default gateway URL`);
  return false;
}

async function verifyToken(token) {
  const { status, payload } = await discordRequest(token, "GET", "/users/@me");
  if (status === 200 && payload) {
    const st = loadState();
    st.bot_username = payload.username;
    st.bot_id = String(payload.id);
    saveState(st);
    log(`bot identity: @${payload.username} (id ${payload.id})`);
    return true;
  }
  if (status === 401) {
    log("GET /users/@me rejected (HTTP 401); token may be invalid — Gateway will confirm on Identify");
  } else {
    log(`GET /users/@me returned HTTP ${status}; Gateway will confirm on Identify`);
  }
  return false;
}

async function gatewayLoop() {
  let announcedWaiting = false;
  for (;;) {
    const token = readBotToken();
    if (!token) {
      gw.token = null;
      if (!announcedWaiting) {
        log("bot_token.txt not present; waiting (re-check every 60s)");
        announcedWaiting = true;
      }
      await sleep(60000);
      continue;
    }
    announcedWaiting = false;
    gw.token = token;
    gw.shouldReconnect = true;
    gw.fatal = false;
    gw.reconnectAttempts = 0;
    gw.consecutiveResumeFailures = 0;
    await verifyToken(token);
    await fetchGatewayInfo(token);
    // Connect and stay connected until the token changes, is removed,
    // or a fatal close code stops reconnecting.
    connectGateway(false);
    for (;;) {
      await sleep(10000);
      const current = readBotToken();
      if (current !== token) {
        log("bot token changed/removed; returning to wait loop");
        disconnectGateway();
        break;
      }
      if (gw.fatal) {
        log("gateway stopped (fatal); waiting 60s before re-checking token");
        disconnectGateway();
        await sleep(60000);
        break;
      }
    }
  }
}

function main() {
  const args = process.argv.slice(2);
  if (args.includes("--compact") || args.includes("--compact-dry-run")) {
    const dryRun = args.includes("--compact-dry-run");
    // A dry run must change nothing, so it must not trigger a
    // first-start state.json migration either.
    const result = compactQueue({ dryRun, migrate: !dryRun });
    console.log(JSON.stringify(result, null, 1));
    process.exit(0);
  }
  fs.mkdirSync(HOME, { recursive: true });
  fs.mkdirSync(ARCHIVE_DIR, { recursive: true });
  fs.mkdirSync(ATTACHMENTS_DIR, { recursive: true });
  // First start: open the DB (migrates state.json if queue.db is new)
  // and run the cheap opportunistic compact (full VACUUM only when
  // the compact thresholds are met).
  try {
    openDb();
    const c = compactQueue();
    if (c.deleted_messages || c.deleted_sends) {
      log(`startup compact: deleted_messages=${c.deleted_messages} deleted_sends=${c.deleted_sends} vacuumed=${c.vacuumed}`);
    }
  } catch (err) {
    log(`startup queue init/compact failed: ${err.message}`);
  }
  const cfg = loadConfig();
  if (!cfg.bridge_token) {
    log("config.json missing bridge_token; cannot start API");
    process.exit(1);
  }
  const port = Number(cfg.api_port || 29302);
  const server = http.createServer((req, res) => {
    handleRequest(req, res).catch((err) => {
      log(`http handler error: ${err.message}`);
      try { sendJson(res, 500, { ok: false, error: "internal error" }); } catch { /* socket gone */ }
    });
  });
  server.listen(port, "0.0.0.0", () => {
    log(`HTTP API listening on 0.0.0.0:${port}`);
  });
  gatewayLoop().catch((err) => {
    log(`gateway loop error: ${err.message}; retrying in 10s`);
    setTimeout(() => gatewayLoop().catch(() => {}), 10000);
  });
}

// Only start the server when run directly; importing the module (tests,
// settings tooling) must not start anything or open the DB.
const isMain = Boolean(process.argv[1]) && import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isMain) main();

export {
  openDb,
  loadState,
  saveState,
  loadConfig,
  loadQueueConfig,
  loadWakeConfig,
  queueCounts,
  loadSettings,
  resolveSettings,
  enqueueMessage,
  compactQueue,
  queueDbInfo,
  recordToRow,
  rowToRecord,
  sanitizeFilename,
  splitText,
  resolveLocalFile,
  buildMultipartBody,
  sendFingerprint,
  getSeenGuildSenders,
  DEFAULT_SETTINGS,
  DEFAULT_PLACE,
  HOME,
  DB_PATH,
  SETTINGS_PATH,
};
