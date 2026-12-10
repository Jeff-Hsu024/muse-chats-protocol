/**
 * Platform-neutral SQLite queue for Twelve.
 *
 * Clean re-implementation of the live Discord Gateway queue
 * (gateway.mjs, SQLite edition): same tables, same behaviour, plus a
 * `platform` column on messages (default 'discord') so other
 * transports share one queue. loadState()/saveState() are compat
 * shims over the DB with the same shape as live:
 *   { bot_username, bot_id, next_id, queue, recent_sends, last_message_id }
 *
 * Rules carried over from live:
 * - WAL mode (journal_mode=WAL, synchronous=NORMAL).
 * - First open of a fresh DB with a state.json next to the DB path
 *   migrates it (ids/statuses/times preserved, state.json renamed to
 *   state.json.migrated-<stamp>, never deleted).
 * - compactQueue() deletes terminal (replied/acked) messages older
 *   than retention and caps terminal at terminal_cap (oldest first);
 *   pending/processing are NEVER deleted. Sends older than
 *   sends_retention_secs are pruned. Full VACUUM only when more than
 *   full_vacuum_deleted_threshold rows were deleted or the DB file is
 *   larger than full_vacuum_size_mb.
 * - All ids are digit STRINGS; queue `id` is the only integer id.
 *
 * Node stdlib only (node:sqlite, node:fs, node:path).
 */

import { randomUUID } from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { DatabaseSync } from "node:sqlite";

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

export const DEFAULT_QUEUE_CONFIG = {
  terminal_retention_days: 7,
  terminal_cap: 1000,
  sends_retention_secs: 600,
  full_vacuum_deleted_threshold: 100,
  full_vacuum_size_mb: 10,
  hook_wake_limit: 100,
  // Channel-cooldown seconds for the wake hook (queue.hook_cooldown_secs):
  // after a wake includes a guild channel, that channel is not woken
  // again for this long while its pending rows are unchanged.
  // Default 120, clamped 0-3600, 0 = off. The hook reads the same key
  // from config.json directly (with its own clamp).
  hook_cooldown_secs: 120,
  archive_retention_days: 0, // 0 = keep archive JSONL forever
  // Claim lease (issue #3): a worker that claims a record owns it
  // for this many seconds; after expiry the server reclaims it.
  claim_lease_seconds: 900,
  // How often the server's periodic lease recovery runs.
  lease_recovery_interval_secs: 60,
};

export const DEFAULT_WAKE_CONFIG = { poll_interval_secs: 5 };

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

/**
 * Read the `queue` section of a config object, validating/coercing
 * each value. Non-numeric or non-object input falls back to the
 * default for that key; finite out-of-range values are clamped.
 * Ranges: retention 0-365, cap 0-100000, sends 0-86400, vacuum
 * threshold 0-100000, size MB 1-1024, wake limit 1-1000, cooldown
 * 0-3600, archive 0-3650.
 * @param {Object} [cfg]
 * @returns {Object} effective queue config
 */
export function loadQueueConfig(cfg) {
  const d = DEFAULT_QUEUE_CONFIG;
  const q = isPlainObject(cfg) && isPlainObject(cfg.queue) ? cfg.queue : {};
  return {
    terminal_retention_days: clampInt(q.terminal_retention_days, 0, 365, d.terminal_retention_days),
    terminal_cap: clampInt(q.terminal_cap, 0, 100000, d.terminal_cap),
    sends_retention_secs: clampInt(q.sends_retention_secs, 0, 86400, d.sends_retention_secs),
    full_vacuum_deleted_threshold: clampInt(q.full_vacuum_deleted_threshold, 0, 100000, d.full_vacuum_deleted_threshold),
    full_vacuum_size_mb: clampInt(q.full_vacuum_size_mb, 1, 1024, d.full_vacuum_size_mb),
    hook_wake_limit: clampInt(q.hook_wake_limit, 1, 1000, d.hook_wake_limit),
    hook_cooldown_secs: clampInt(q.hook_cooldown_secs, 0, 3600, d.hook_cooldown_secs),
    archive_retention_days: clampInt(q.archive_retention_days, 0, 3650, d.archive_retention_days),
    claim_lease_seconds: clampInt(q.claim_lease_seconds, 1, 86400, d.claim_lease_seconds),
    lease_recovery_interval_secs: clampInt(
      q.lease_recovery_interval_secs,
      1,
      3600,
      d.lease_recovery_interval_secs,
    ),
  };
}

/**
 * Read the `wake` section of a config object. The hooks runtime
 * enforces a 5s minimum poll interval; anything lower is clamped
 * to 5, max 3600.
 * @param {Object} [cfg]
 * @returns {{ poll_interval_secs: number }}
 */
export function loadWakeConfig(cfg) {
  const d = DEFAULT_WAKE_CONFIG;
  const w = isPlainObject(cfg) && isPlainObject(cfg.wake) ? cfg.wake : {};
  return {
    poll_interval_secs: clampInt(w.poll_interval_secs, 5, 3600, d.poll_interval_secs),
  };
}

// ---------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------

export const MESSAGE_COLUMNS = [
  "id",
  "message_id",
  "channel_id",
  "guild_id",
  "is_dm",
  "sender_id",
  "sender_name",
  "sender_display_name",
  "text",
  "mentioned_bot",
  "reply_to",
  "attachments",
  "timestamp",
  "status",
  "claimed_at",
  "claim_token",
  "claim_generation",
  "replied_at",
  "acked_at",
  "reply_text",
  "created_at",
  "updated_at",
  "platform",
];

/**
 * Create the queue tables / indexes if missing. On a pre-existing DB
 * created without the `platform` column (e.g. the live Gateway DB),
 * the column is added in place.
 * @param {DatabaseSync} db
 */
export function ensureSchema(db) {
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
      claim_token TEXT,
      claim_generation INTEGER NOT NULL DEFAULT 0,
      replied_at INTEGER,
      acked_at INTEGER,
      reply_text TEXT,
      created_at INTEGER,
      updated_at INTEGER,
      platform TEXT NOT NULL DEFAULT 'discord'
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
  // Upgrade path for DBs created by the live Gateway (no platform col).
  const cols = db.prepare("PRAGMA table_info(messages)").all().map((r) => r.name);
  if (!cols.includes("platform")) {
    db.exec("ALTER TABLE messages ADD COLUMN platform TEXT NOT NULL DEFAULT 'discord'");
  }
  // Upgrade path for DBs created before issue #3 (no claim fencing).
  if (!cols.includes("claim_token")) {
    db.exec("ALTER TABLE messages ADD COLUMN claim_token TEXT");
  }
  if (!cols.includes("claim_generation")) {
    db.exec("ALTER TABLE messages ADD COLUMN claim_generation INTEGER NOT NULL DEFAULT 0");
  }
}

function getMeta(db, key) {
  const row = db.prepare("SELECT value FROM meta WHERE key = ?").get(key);
  return row ? row.value : null;
}

function setMeta(db, key, value) {
  db.prepare("INSERT OR REPLACE INTO meta(key, value) VALUES(?, ?)").run(
    key,
    value === null || value === undefined ? null : String(value),
  );
}

// ---------------------------------------------------------------------------
// Open / migration
// ---------------------------------------------------------------------------

/** @type {Map<DatabaseSync, string>} db instance -> path it was opened with */
const dbPaths = new Map();
/**
 * One open handle per DB path: the same path returns the same
 * instance (never two handles to one file), but different paths
 * may be open at once — multi-instance tests run several servers
 * in one process (issue #2). `dbInstance` is the most recently
 * opened handle, used only by closeDb() with no argument.
 * @type {Map<string, DatabaseSync>} path -> instance
 */
const dbInstances = new Map();
let dbInstance = null;
let dbPathUsed = null;

/**
 * Resolve the DB path: explicit arg, else TWELVE_DB_PATH /
 * GATEWAY_DB_PATH, else <gateway home>/queue.db, where the home is
 * TWELVE_HOME / GATEWAY_HOME (same convention as server.mjs) and
 * falls back to the working directory. The result is always
 * absolute (path.resolve), so the same file spelled two ways —
 * "./queue.db" vs "/abs/cwd/queue.db", or a path with ".." — maps
 * to one cache key in openDb() instead of opening two handles.
 */
export function resolveDbPath(explicitPath) {
  if (explicitPath) return path.resolve(explicitPath);
  const envPath = process.env.TWELVE_DB_PATH || process.env.GATEWAY_DB_PATH;
  if (envPath) return path.resolve(envPath);
  const home = process.env.TWELVE_HOME || process.env.GATEWAY_HOME || process.cwd();
  return path.resolve(home, "queue.db");
}

function migrationStamp(date = new Date()) {
  const p = (n) => String(n).padStart(2, "0");
  return `${date.getFullYear()}${p(date.getMonth() + 1)}${p(date.getDate())}-${p(date.getHours())}${p(date.getMinutes())}`;
}

/**
 * First-start migration: only when queue.db did not exist before this
 * open and a state.json sits next to the DB path. Preserves
 * ids/statuses/claimed/replied/acked times, then renames state.json
 * to state.json.migrated-<YYYYMMDD-HHMM> (never deletes it).
 * @param {DatabaseSync} db
 * @param {string} dbPath
 * @returns {{ migrated: boolean, count: number }}
 */
export function migrateStateJson(db, dbPath) {
  const statePath = path.join(path.dirname(path.resolve(dbPath)), "state.json");
  let st;
  try {
    st = JSON.parse(fs.readFileSync(statePath, "utf-8"));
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
    const sendInsert = db.prepare(
      "INSERT OR REPLACE INTO sends(fp, channel_id, record_id, at) VALUES($fp, $channel_id, $record_id, $at)",
    );
    for (const s of st.recent_sends || []) {
      if (s?.fp) {
        sendInsert.run({
          $fp: s.fp,
          $channel_id: s.channel_id ?? null,
          $record_id: s.record_id ?? null,
          $at: s.at ?? null,
        });
      }
    }
    db.exec("COMMIT");
  } catch (err) {
    try {
      db.exec("ROLLBACK");
    } catch {
      /* ignore */
    }
    throw err;
  }
  const target = `${statePath}.migrated-${migrationStamp()}`;
  fs.renameSync(statePath, target);
  return { migrated: true, count: st.queue.length };
}

/**
 * Open (or reuse) the queue DB. Same path returns the same instance.
 * First open of a fresh DB migrates a neighbouring state.json unless
 * opts.migrate === false.
 * @param {string} [dbPath] — explicit path, else env TWELVE_DB_PATH /
 *   GATEWAY_DB_PATH, else <gateway home>/queue.db (see resolveDbPath).
 *   Any spelling is resolved to an absolute path first, so the same
 *   file always returns the same cached handle.
 * @param {{ migrate?: boolean }} [opts]
 * @returns {DatabaseSync}
 */
export function openDb(dbPath, opts = {}) {
  const resolved = resolveDbPath(dbPath);
  const cached = dbInstances.get(resolved);
  if (cached) {
    dbInstance = cached;
    dbPathUsed = resolved;
    return cached;
  }
  const existed = fs.existsSync(resolved);
  fs.mkdirSync(path.dirname(path.resolve(resolved)), { recursive: true });
  const db = new DatabaseSync(resolved);
  db.exec("PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA foreign_keys=ON;");
  ensureSchema(db);
  if (!existed && opts.migrate !== false) migrateStateJson(db, resolved);
  dbPaths.set(db, resolved);
  dbInstances.set(resolved, db);
  dbInstance = db;
  dbPathUsed = resolved;
  return db;
}

/**
 * Close a DB opened by openDb() (or the cached instance when called
 * with no argument) and drop it from the cache, so a later openDb()
 * re-opens the file fresh. Safe to call on an already-closed db.
 * @param {DatabaseSync} [db]
 */
export function closeDb(db) {
  const target = db || dbInstance;
  if (!target) return;
  try {
    target.close();
  } catch {
    /* already closed */
  }
  dbPaths.delete(target);
  for (const [p, inst] of dbInstances) {
    if (inst === target) dbInstances.delete(p);
  }
  if (target === dbInstance) {
    dbInstance = null;
    dbPathUsed = null;
  }
}

/** Path a db instance was opened with, or null when unknown. */
export function dbPathOf(db) {
  return dbPaths.get(db) ?? null;
}

// ---------------------------------------------------------------------------
// Row <-> record conversion
// ---------------------------------------------------------------------------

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
  try {
    return JSON.parse(text);
  } catch {
    return null;
  }
}

/**
 * Convert a queue record (canonical Message + queue fields) to a
 * DB row object with $-prefixed keys, matching MESSAGE_COLUMNS.
 * `message_id` falls back to `platform_message_id`; `guild_id` falls
 * back to `server_id`; `mentioned` falls back to `mentioned_bot`.
 * @param {Object} rec
 * @returns {Object}
 */
export function recordToRow(rec) {
  const created =
    toUnixSeconds(rec.timestamp) ?? rec.created_at ?? Math.floor(Date.now() / 1000);
  const updated =
    rec.updated_at ??
    Math.max(created, rec.replied_at || 0, rec.acked_at || 0, rec.claimed_at || 0);
  const messageId =
    rec.message_id != null
      ? String(rec.message_id)
      : rec.platform_message_id != null
        ? String(rec.platform_message_id)
        : null;
  const guildId =
    rec.guild_id != null
      ? String(rec.guild_id)
      : rec.server_id != null
        ? String(rec.server_id)
        : null;
  return {
    $id: rec.id ?? null,
    $message_id: messageId,
    $channel_id: rec.channel_id != null ? String(rec.channel_id) : null,
    $guild_id: guildId,
    $is_dm: rec.is_dm ? 1 : 0,
    $sender_id: rec.sender_id != null ? String(rec.sender_id) : null,
    $sender_name: rec.sender_name ?? null,
    $sender_display_name: rec.sender_display_name ?? null,
    $text: rec.text ?? null,
    $mentioned_bot: rec.mentioned_bot ?? rec.mentioned ? 1 : 0,
    $reply_to: rec.reply_to ? JSON.stringify(rec.reply_to) : null,
    $attachments: rec.attachments ? JSON.stringify(rec.attachments) : null,
    $timestamp: rec.timestamp ?? null,
    $status: rec.status || "pending",
    $claimed_at: rec.claimed_at ?? null,
    $claim_token: rec.claim_token ?? null,
    $claim_generation: rec.claim_generation ?? 0,
    $replied_at: rec.replied_at ?? null,
    $acked_at: rec.acked_at ?? null,
    $reply_text: rec.reply_text ?? null,
    $created_at: created,
    $updated_at: updated,
    $platform: rec.platform ?? "discord",
  };
}

/**
 * Convert a DB row to a queue record: canonical Message + queue
 * fields. attachments defaults to [] (canonical shape), reply_to to
 * null, platform to 'discord'.
 * @param {Object} row
 * @returns {Object}
 */
export function rowToRecord(row) {
  return {
    id: row.id,
    platform: row.platform ?? "discord",
    channel_id: row.channel_id,
    message_id: row.message_id,
    platform_message_id: row.message_id,
    guild_id: row.guild_id ?? null,
    server_id: row.guild_id ?? null,
    is_dm: row.is_dm === 1,
    sender_id: row.sender_id,
    sender_name: row.sender_name,
    sender_display_name: row.sender_display_name,
    text: row.text,
    mentioned: row.mentioned_bot === 1,
    mentioned_bot: row.mentioned_bot === 1,
    reply_to: parseJsonOrNull(row.reply_to),
    attachments: parseJsonOrNull(row.attachments) ?? [],
    timestamp:
      row.timestamp ?? (row.created_at ? new Date(row.created_at * 1000).toISOString() : null),
    status: row.status,
    claimed_at: row.claimed_at ?? undefined,
    claim_token: row.claim_token ?? null,
    claim_generation: row.claim_generation ?? 0,
    replied_at: row.replied_at ?? undefined,
    acked_at: row.acked_at ?? undefined,
    reply_text: row.reply_text ?? undefined,
    created_at: row.created_at,
    updated_at: row.updated_at,
  };
}

// ---------------------------------------------------------------------------
// Queue operations
// ---------------------------------------------------------------------------

/**
 * Insert one record. Throws on a duplicate message_id (UNIQUE).
 * @param {DatabaseSync} db
 * @param {Object} rec — canonical Message + queue fields; id optional
 * @returns {Object} the record, with its queue `id` assigned
 */
export function insertRecord(db, rec) {
  const row = recordToRow(rec);
  const cols = Object.keys(row).map((k) => k.slice(1));
  const info = db
    .prepare(
      `INSERT INTO messages (${cols.join(", ")}) VALUES (${cols.map((c) => "$" + c).join(", ")})`,
    )
    .run(row);
  return { ...rec, id: rec.id ?? Number(info.lastInsertRowid) };
}

/**
 * Fetch one record by queue id.
 * @param {DatabaseSync} db
 * @param {number} id
 * @returns {Object|null}
 */
export function getRecordById(db, id) {
  const row = db.prepare("SELECT * FROM messages WHERE id = ?").get(id);
  return row ? rowToRecord(row) : null;
}

/**
 * Replace a record's stored fields (matched by rec.id). updated_at
 * defaults to now when not given.
 * @param {DatabaseSync} db
 * @param {Object} rec
 * @returns {Object|null} the updated record, or null when no such id
 */
export function updateRecord(db, rec) {
  if (rec.id === null || rec.id === undefined) {
    throw new Error("updateRecord: rec.id is required");
  }
  const row = recordToRow(rec);
  row.$updated_at = rec.updated_at ?? Math.floor(Date.now() / 1000);
  const cols = Object.keys(row).filter((k) => k !== "$id");
  db.prepare(
    `UPDATE messages SET ${cols.map((k) => `${k.slice(1)} = ${k}`).join(", ")} WHERE id = $id`,
  ).run(row);
  return getRecordById(db, rec.id);
}

/**
 * Claim up to `limit` pending records (oldest first): mark them
 * 'processing' with claimed_at = now, a fresh claim_token, and an
 * incremented claim_generation, and return them. A record claimed
 * here is owned by the caller until it is replied/acked — the
 * claim_token is the fencing token the caller must present on
 * completion (issue #3); a token from an earlier claim is stale
 * once the record is reclaimed and re-claimed. `opts.now` (unix
 * seconds) overrides the clock, for tests with fake time.
 * @param {DatabaseSync} db
 * @param {{ limit?: number, channel_id?: string, is_dm?: boolean, platform?: string, now?: number }} [opts]
 * @returns {Object[]} claimed records
 */
export function claimPending(db, opts = {}) {
  const limit = opts.limit ?? 100;
  const now = opts.now ?? Math.floor(Date.now() / 1000);
  const where = ["status = 'pending'"];
  const params = [];
  if (opts.channel_id != null) {
    where.push("channel_id = ?");
    params.push(String(opts.channel_id));
  }
  if (opts.is_dm !== undefined && opts.is_dm !== null) {
    where.push("is_dm = ?");
    params.push(opts.is_dm ? 1 : 0);
  }
  if (opts.platform != null) {
    where.push("platform = ?");
    params.push(String(opts.platform));
  }
  const rows = db
    .prepare(`SELECT * FROM messages WHERE ${where.join(" AND ")} ORDER BY id ASC LIMIT ?`)
    .all(...params, limit);
  const claim = db.prepare(
    "UPDATE messages SET status = 'processing', claimed_at = ?, claim_token = ?, " +
      "claim_generation = COALESCE(claim_generation, 0) + 1 " +
      "WHERE id = ? AND status = 'pending'",
  );
  const claimed = [];
  for (const row of rows) {
    const token = randomUUID();
    const info = claim.run(now, token, row.id);
    if (info.changes > 0) {
      claimed.push(
        rowToRecord({
          ...row,
          status: "processing",
          claimed_at: now,
          claim_token: token,
          claim_generation: (row.claim_generation ?? 0) + 1,
        }),
      );
    }
  }
  return claimed;
}

/**
 * Reclaim expired processing leases (issue #3): records whose
 * claim is older than `leaseSeconds` (or never stamped) return to
 * 'pending' with claimed_at and claim_token cleared, so the next
 * poll (or the periodic recovery timer) can claim them again.
 * claim_generation is kept — it counts how many times the record
 * was claimed, and lets completion fencing tell a reclaimed
 * record (generation > 0, token NULL) from a never-claimed one.
 * Terminal records are never touched; pending/processing records
 * are never deleted. Returns how many records were reclaimed.
 * @param {DatabaseSync} db
 * @param {number} now — unix seconds
 * @param {number} [leaseSeconds] — default 900
 * @returns {number}
 */
export function reclaimExpiredClaims(db, now, leaseSeconds = 900) {
  const info = db
    .prepare(
      "UPDATE messages SET status = 'pending', claimed_at = NULL, claim_token = NULL " +
        "WHERE status = 'processing' AND (claimed_at IS NULL OR claimed_at < ?)",
    )
    .run(now - leaseSeconds);
  return info.changes;
}

// ---------------------------------------------------------------------------
// loadState / saveState compat shims (same shape as live)
// ---------------------------------------------------------------------------

/**
 * Load the whole queue as the legacy state object.
 * @param {DatabaseSync} [db] — defaults to openDb()
 * @returns {{ bot_username: string|null, bot_id: string|null, next_id: number, queue: Object[], recent_sends: Object[], last_message_id: string|null }}
 */
export function loadState(db) {
  const d = db || openDb();
  const rows = d.prepare("SELECT * FROM messages ORDER BY id ASC").all();
  const sends = d.prepare("SELECT fp, channel_id, record_id, at FROM sends ORDER BY at ASC").all();
  const nextMeta = getMeta(d, "next_id");
  const nextId =
    nextMeta !== null ? Number(nextMeta) : rows.length ? rows[rows.length - 1].id + 1 : 1;
  return {
    bot_username: getMeta(d, "bot_username"),
    bot_id: getMeta(d, "bot_id"),
    next_id: nextId,
    queue: rows.map(rowToRecord),
    recent_sends: sends,
    last_message_id: getMeta(d, "last_message_id"),
  };
}

/**
 * Replace the whole queue from a legacy state object (round-trips
 * with loadState). Meta (bot_username/bot_id/next_id/
 * last_message_id) and recent_sends are replaced too.
 * @param {Object} st
 * @param {DatabaseSync} [db] — defaults to openDb()
 * @returns {Object} the state passed in
 */
export function saveState(st, db) {
  const d = db || openDb();
  const insert = d.prepare(
    `INSERT OR REPLACE INTO messages (${MESSAGE_COLUMNS.join(", ")}) ` +
      `VALUES (${MESSAGE_COLUMNS.map((c) => "$" + c).join(", ")})`,
  );
  d.exec("BEGIN");
  try {
    d.prepare("DELETE FROM messages").run();
    let maxId = 0;
    for (const rec of st.queue || []) {
      const info = insert.run(recordToRow(rec));
      if (rec.id == null) rec.id = Number(info.lastInsertRowid);
      if (rec.id > maxId) maxId = rec.id;
    }
    const nextId = st.next_id ?? maxId + 1;
    setMeta(d, "bot_username", st.bot_username ?? null);
    setMeta(d, "bot_id", st.bot_id != null ? String(st.bot_id) : null);
    setMeta(d, "next_id", String(nextId));
    setMeta(d, "last_message_id", st.last_message_id != null ? String(st.last_message_id) : null);
    d.prepare("DELETE FROM sends").run();
    const sendInsert = d.prepare(
      "INSERT OR REPLACE INTO sends(fp, channel_id, record_id, at) VALUES($fp, $channel_id, $record_id, $at)",
    );
    for (const s of st.recent_sends || []) {
      if (s?.fp) {
        sendInsert.run({
          $fp: s.fp,
          $channel_id: s.channel_id ?? null,
          $record_id: s.record_id ?? null,
          $at: s.at ?? null,
        });
      }
    }
    d.exec("COMMIT");
  } catch (err) {
    try {
      d.exec("ROLLBACK");
    } catch {
      /* ignore */
    }
    throw err;
  }
  return st;
}

// ---------------------------------------------------------------------------
// Info / counts
// ---------------------------------------------------------------------------

function safeDbSize(dbPath) {
  try {
    return fs.statSync(dbPath).size;
  } catch {
    return null;
  }
}

/**
 * Live DB info (same shape as live queueDbInfo).
 * @param {DatabaseSync} [db] — defaults to openDb()
 * @returns {Object}
 */
export function queueDbInfo(db) {
  const d = db || openDb();
  const dbPath = dbPathOf(d) ?? resolveDbPath();
  const present = fs.existsSync(dbPath);
  const pageCount = d.prepare("PRAGMA page_count").get()?.page_count ?? null;
  const freelistCount = d.prepare("PRAGMA freelist_count").get()?.freelist_count ?? null;
  const journalMode = d.prepare("PRAGMA journal_mode").get()?.journal_mode ?? null;
  const total = d.prepare("SELECT COUNT(*) AS n FROM messages").get()?.n ?? 0;
  const pending = d.prepare("SELECT COUNT(*) AS n FROM messages WHERE status = 'pending'").get()?.n ?? 0;
  const terminal =
    d.prepare("SELECT COUNT(*) AS n FROM messages WHERE status IN ('replied', 'acked')").get()?.n ?? 0;
  return {
    present,
    path: dbPath,
    size_bytes: safeDbSize(dbPath),
    page_count: pageCount,
    freelist_count: freelistCount,
    wal_mode: journalMode === "wal",
    messages_total: total,
    messages_pending: pending,
    messages_terminal: terminal,
  };
}

/**
 * Cheap COUNT(*)s for /status-style reporting — never loads the table.
 * @param {DatabaseSync} [db] — defaults to openDb()
 * @returns {{ total: number, pending: number, processing: number, dm_total: number, dm_pending: number, guild_pending: number }}
 */
export function queueCounts(db) {
  const d = db || openDb();
  const count = (where, params = []) =>
    d.prepare(`SELECT COUNT(*) AS n FROM messages WHERE ${where}`).get(...params)?.n ?? 0;
  const total = d.prepare("SELECT COUNT(*) AS n FROM messages").get()?.n ?? 0;
  return {
    total,
    pending: count("status = 'pending'"),
    processing: count("status = 'processing'"),
    dm_total: count("is_dm = 1"),
    dm_pending: count("is_dm = 1 AND status = 'pending'"),
    guild_pending: count("is_dm = 0 AND status = 'pending'"),
  };
}

// ---------------------------------------------------------------------------
// Compaction
// ---------------------------------------------------------------------------

function countLocalAttachmentFiles(rows, attachmentsDir) {
  if (!attachmentsDir) return 0;
  let count = 0;
  for (const row of rows) {
    const atts = parseJsonOrNull(row.attachments);
    if (!Array.isArray(atts)) continue;
    for (const att of atts) {
      if (!att?.local_path) continue;
      const abs = path.resolve(String(att.local_path));
      if (
        (abs === attachmentsDir || abs.startsWith(attachmentsDir + path.sep)) &&
        fs.existsSync(abs)
      ) {
        count += 1;
      }
    }
  }
  return count;
}

function deleteLocalAttachmentFiles(rows, attachmentsDir) {
  if (!attachmentsDir) return 0;
  let deleted = 0;
  for (const row of rows) {
    const atts = parseJsonOrNull(row.attachments);
    if (!Array.isArray(atts)) continue;
    for (const att of atts) {
      if (!att?.local_path) continue;
      const abs = path.resolve(String(att.local_path));
      if (abs !== attachmentsDir && !abs.startsWith(attachmentsDir + path.sep)) continue;
      try {
        if (fs.existsSync(abs)) {
          fs.unlinkSync(abs);
          deleted += 1;
        }
      } catch {
        /* already gone / unreadable */
      }
    }
  }
  return deleted;
}

/**
 * Prune archive JSONL files in `archiveDir`. Deletes entries older
 * than retentionDays (0 = keep forever). Lines without a parseable
 * `ts` are kept. Best-effort; a failure never fails compact. No
 * archiveDir given -> nothing pruned.
 * @returns {number} lines removed
 */
export function pruneArchive(archiveDir, retentionDays, nowSeconds) {
  if (!archiveDir || !retentionDays || retentionDays <= 0) return 0;
  const cutoffMs = (nowSeconds - retentionDays * 24 * 3600) * 1000;
  let removed = 0;
  let files = [];
  try {
    files = fs.readdirSync(archiveDir).filter((f) => f.endsWith(".jsonl"));
  } catch {
    return 0;
  }
  for (const file of files) {
    const filePath = path.join(archiveDir, file);
    try {
      const lines = fs.readFileSync(filePath, "utf-8").split("\n").filter(Boolean);
      const kept = [];
      let dropped = 0;
      for (const line of lines) {
        let ts = null;
        try {
          ts = JSON.parse(line)?.ts ?? null;
        } catch {
          /* keep unparseable lines */
        }
        const ms = ts ? Date.parse(ts) : NaN;
        if (Number.isFinite(ms) && ms < cutoffMs) {
          dropped += 1;
          continue;
        }
        kept.push(line);
      }
      if (dropped > 0) {
        const tmp = `${filePath}.tmp`;
        fs.writeFileSync(tmp, kept.length ? kept.join("\n") + "\n" : "", "utf-8");
        fs.renameSync(tmp, filePath);
        removed += dropped;
      }
    } catch {
      /* best-effort: leave the file alone */
    }
  }
  return removed;
}

/**
 * Resolve the effective queue config for a compact call. opts.config
 * may be a whole config object ({ queue: {...} }) or a bare queue
 * section ({ terminal_cap, ... }); opts.configPath may point at a
 * config.json file. Otherwise defaults apply.
 */
function resolveCompactConfig(opts) {
  if (opts.config !== undefined && opts.config !== null) {
    if (isPlainObject(opts.config) && isPlainObject(opts.config.queue)) {
      return loadQueueConfig(opts.config);
    }
    if (isPlainObject(opts.config)) {
      return loadQueueConfig({ queue: opts.config });
    }
    return loadQueueConfig(opts.config);
  }
  if (opts.configPath) {
    try {
      return loadQueueConfig(JSON.parse(fs.readFileSync(opts.configPath, "utf-8")));
    } catch {
      return loadQueueConfig({});
    }
  }
  return loadQueueConfig({});
}

/**
 * Prune the queue with the effective queue config. Deletes terminal
 * (replied/acked) messages older than terminal_retention_days, caps
 * terminal records at terminal_cap (oldest first), prunes
 * duplicate-send gate entries older than sends_retention_secs, and
 * deletes local attachment files of pruned messages — but only
 * inside opts.attachmentsDir (default null = skip file deletion).
 * Pending/processing are NEVER deleted. Then
 * incremental_vacuum(1000); a full VACUUM runs only when more than
 * full_vacuum_deleted_threshold rows were deleted or the DB file is
 * larger than full_vacuum_size_mb, followed by a best-effort
 * PRAGMA wal_checkpoint(TRUNCATE). dryRun computes the counts
 * without changing anything.
 *
 * @param {{ db?: DatabaseSync, dbPath?: string, dryRun?: boolean, config?: Object, configPath?: string, attachmentsDir?: string|null, archiveDir?: string|null, migrate?: boolean }} [opts]
 * @returns {{ dry_run: boolean, deleted_messages: number, deleted_sends: number, deleted_files: number, vacuumed: boolean, db_size_bytes: number|null, queue_config: Object }}
 */
export function compactQueue(opts = {}) {
  const db = opts.db || openDb(opts.dbPath, { migrate: opts.migrate });
  const dryRun = Boolean(opts.dryRun);
  const qc = resolveCompactConfig(opts);
  const attachmentsDir = opts.attachmentsDir
    ? path.resolve(opts.attachmentsDir)
    : null;
  const now = Math.floor(Date.now() / 1000);
  const cutoff = now - qc.terminal_retention_days * 24 * 3600;
  const terminal = db
    .prepare(
      "SELECT id, updated_at, created_at, attachments FROM messages WHERE status IN ('replied', 'acked') ORDER BY updated_at ASC, id ASC",
    )
    .all();
  const ageVictims = terminal.filter((r) => (r.updated_at ?? r.created_at ?? now) < cutoff);
  const ageIds = new Set(ageVictims.map((r) => r.id));
  const remaining = terminal.filter((r) => !ageIds.has(r.id));
  const excess = remaining.length - qc.terminal_cap;
  const capVictims = excess > 0 ? remaining.slice(0, excess) : [];
  const victims = [...ageVictims, ...capVictims];
  const victimIds = victims.map((r) => r.id);
  const oldSends =
    db.prepare("SELECT COUNT(*) AS n FROM sends WHERE at < ?").get(now - qc.sends_retention_secs)?.n ?? 0;
  const dbPath = dbPathOf(db) ?? resolveDbPath(opts.dbPath);
  if (dryRun) {
    return {
      dry_run: true,
      deleted_messages: victims.length,
      deleted_sends: oldSends,
      deleted_files: countLocalAttachmentFiles(victims, attachmentsDir),
      would_delete_message_ids: victimIds,
      vacuumed: false,
      db_size_bytes: safeDbSize(dbPath),
      queue_config: qc,
    };
  }
  let deletedMessages = 0;
  let deletedSends = 0;
  let removedFiles = 0;
  if (victimIds.length) {
    removedFiles = deleteLocalAttachmentFiles(victims, attachmentsDir);
    const placeholders = victimIds.map(() => "?").join(", ");
    deletedMessages = db
      .prepare(`DELETE FROM messages WHERE id IN (${placeholders})`)
      .run(...victimIds).changes;
  }
  deletedSends = db
    .prepare("DELETE FROM sends WHERE at < ?")
    .run(now - qc.sends_retention_secs).changes;
  const archiveDeleted = pruneArchive(opts.archiveDir ?? null, qc.archive_retention_days, now);
  db.exec("PRAGMA incremental_vacuum(1000)");
  const deletedRows = deletedMessages + deletedSends;
  const sizeAfter = safeDbSize(dbPath);
  let vacuumed = false;
  if (
    deletedRows > qc.full_vacuum_deleted_threshold ||
    (sizeAfter !== null && sizeAfter > qc.full_vacuum_size_mb * 1024 * 1024)
  ) {
    db.exec("VACUUM");
    vacuumed = true;
    try {
      db.exec("PRAGMA wal_checkpoint(TRUNCATE)");
    } catch {
      /* best-effort only */
    }
  }
  return {
    dry_run: false,
    deleted_messages: deletedMessages,
    deleted_sends: deletedSends,
    deleted_files: removedFiles,
    archive_deleted_lines: archiveDeleted,
    vacuumed,
    db_size_bytes: safeDbSize(dbPath),
    queue_config: qc,
  };
}

// Re-exported for callers that need raw meta access.
export { getMeta, setMeta };
