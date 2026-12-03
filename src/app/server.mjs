#!/usr/bin/env node
/**
 * Twelve HTTP API server — the transport-agnostic composition root.
 *
 * Wires the platform-neutral core (queue, settings, transport
 * registry) to the platform adapters and exposes the same HTTP API
 * the live Discord Gateway exposes, under /<bridge_token>/:
 *   GET  /pending   — claim pending queue records (900s lease,
 *                      claim_token per claim; issue #3)
 *   GET  /status    — counts, identity, queue/settings state,
 *                      plus version / commit (see version.mjs)
 *   GET  /settings  — resolved per-place settings
 *   GET  /archive/<channel>?tail=N
 *   POST /reply     — { in_reply_to, text, files?, claim_token? }
 *   POST /send      — { channel_id, text, files?, platform? }
 *   POST /ack       — { id, claim_token? }
 *   POST /dm        — { user_id, platform? }
 *   POST /typing    — { channel_id, platform? }
 * /reply and /send answer with the full chunk list
 * (message_id = first chunk, message_ids = every chunk) so a
 * multi-chunk send can be confirmed complete.
 * Claiming returns a claim_token per record; /reply and /ack on a
 * claimed (or reclaimed) record must present it — a stale token
 * is a 409, and a retried terminal completion is an idempotent
 * 200 { duplicate: true } that sends nothing (issue #3; see
 * docs/wake-behavior.md "Delivery and idempotency contract").
 * Anything else (including a missing/wrong bridge token) is a
 * uniform 404 — never 401, never a hint about which endpoint exists.
 *
 * Routing by platform: every queue record carries `platform`
 * (default 'discord'). /reply routes through the registry by
 * record.platform; /send and /dm route by the request's `platform`
 * field (default 'discord'). A platform whose transport is not
 * started (disabled in config, or connect() failed) answers 503.
 *
 * Ingress: each started transport's onMessage handler feeds
 * enqueueMessage(), which first archives the message when it is
 * in a configured collaboration channel (observation, issue #1 —
 * peer bot proposals and human instructions to another agent
 * stay observable without waking this bot), then applies the
 * settings layer (decideEnqueue) and the seen-in-guild set kept
 * in the queue DB's meta table, exactly like the live Gateway.
 * Own messages from the bot itself are never queued (discord
 * only: sender_id === bot_id).
 *
 * Agent-to-agent invocation (issue #2, opt-in): when the
 * per-place `a2a.mode` is "coordinator", a bot message carrying
 * a ```twelve-invoke envelope from the configured coordinator,
 * addressed to this bot, can enqueue — everything else from a
 * bot sender is still dropped, so the default stays zero wake
 * for bot messages. Outbound envelopes in /send and /reply are
 * fenced before sending (only the coordinator dispatches, only
 * to configured workers; results must correlate to an
 * outstanding dispatch). Dedupe, terminal state and the
 * per-task budget live in the `invocations` table in the queue
 * DB; see src/core/invocation.mjs and docs/wake-behavior.md.
 *
 * Queue access here uses TARGETED SQL via the queue.mjs helpers
 * (claimPending / getRecordById / updateRecord / queueCounts /
 * queueDbInfo) plus small targeted prepared statements for
 * dedupe, lookup-by-message_id, claim reclaim and the sends gate.
 * It never calls loadState()/saveState() and never loads the full
 * table — the legacy full-table loadState still exists in the
 * Discord Gateway path (src/transports/discord/gateway.mjs); see
 * docs/architecture.md for the follow-up that extracts it.
 *
 * Config: config.json in TWELVE_HOME, else GATEWAY_HOME, else the
 * current directory. Missing config.json -> exit 1 with a clear
 * message; one is never created. DB path: config.db_path, else
 * TWELVE_DB_PATH / GATEWAY_DB_PATH, else ./queue.db. Discord token:
 * bot_token.txt next to config.json, else DISCORD_BOT_TOKEN; a
 * missing token for an enabled discord transport logs a warning
 * and the server continues without that transport — it never
 * exits for it. The token value is never logged, printed, or
 * returned.
 *
 * Importing this module starts nothing and opens no DB: the server
 * starts only when run as the main module. Tests use the exported
 * createServer() helper.
 *
 * Node stdlib only.
 */

import http from "node:http";
import fs from "node:fs";
import path from "node:path";
import crypto from "node:crypto";
import { fileURLToPath, pathToFileURL } from "node:url";

import {
  openDb,
  closeDb,
  loadQueueConfig,
  compactQueue,
  queueCounts,
  queueDbInfo,
  insertRecord,
  claimPending,
  reclaimExpiredClaims,
  getRecordById,
  updateRecord,
  rowToRecord,
  getMeta,
  setMeta,
} from "../core/queue.mjs";
import {
  loadSettings,
  resolveSettings,
  decideEnqueue,
  placeForRecord,
  parsePlace,
} from "../core/settings.mjs";
import { createTransport, listTransports } from "../core/transport.mjs";
import { normalizeMessage, safeIdEqual } from "../core/message.mjs";
import {
  parseInvocationEnvelope,
  validateInboundEnvelope,
  validateOutboundEnvelope,
  checkInboundInvocation,
  checkOutboundInvocation,
  commitInboundInvocation,
  commitOutboundInvocation,
  ensureInvocationSchema,
} from "../core/invocation.mjs";
import { getVersionInfo } from "./version.mjs";

// Adapter imports register each platform in the core registry
// (each adapter self-registers on load) and give us the factories.
import { createDiscordTransport } from "../transports/discord/adapter.mjs";
import { createTelegramTransport } from "../transports/telegram/adapter.mjs";
import { createLineTransport } from "../transports/line/adapter.mjs";
import { createWechatTransport } from "../transports/wechat/adapter.mjs";
import { createMemoryTransport } from "../transports/memory/adapter.mjs";

// Referenced so the imports are not dead code under linters; the
// registry itself is what createTransport() consults.
void createDiscordTransport;
void createTelegramTransport;
void createLineTransport;
void createWechatTransport;
void createMemoryTransport;

export const CLAIM_LEASE_SECONDS = 900;
export const SEND_GATE_WINDOW = 120;
export const DEFAULT_BOT_ID = "1577877116727590912";
export const DEFAULT_API_PORT = 29302;
const MAX_BODY_BYTES = 1024 * 1024;
const MAX_SEND_FILE_BYTES = 25 * 1024 * 1024;
const MAX_ATTACHMENT_BYTES = 10 * 1024 * 1024; // 10 MB download cap, same as live
const MAX_FILENAME_CHARS = 100;
const SEEN_GUILD_SENDERS_CAP = 5000;

const KNOWN_ENDPOINTS = new Set([
  "pending",
  "reply",
  "send",
  "ack",
  "status",
  "archive",
  "dm",
  "settings",
  "typing",
]);

// Platforms the server knows how to start, in start order. A
// platform starts only when config.transports.<platform>.enabled
// is true.
const PLATFORMS = ["discord", "telegram", "line", "wechat", "memory"];

function log(message) {
  console.log(`[twelve ${new Date().toISOString()}] ${message}`);
}

/** Home dir: TWELVE_HOME, else GATEWAY_HOME, else the cwd. */
export function resolveHome(explicit) {
  if (explicit) return path.resolve(explicit);
  return path.resolve(
    process.env.TWELVE_HOME || process.env.GATEWAY_HOME || process.cwd(),
  );
}

/**
 * Load config.json from `home`. Throws a clear Error when the file
 * is missing or unparseable — the caller (main) turns that into
 * exit 1. A config file is never created here.
 */
export function loadConfigFile(home) {
  const configPath = path.join(home, "config.json");
  let raw;
  try {
    raw = fs.readFileSync(configPath, "utf-8");
  } catch {
    throw new Error(
      `config.json not found at ${configPath} — copy config.example.json to config.json and fill in your values`,
    );
  }
  try {
    return JSON.parse(raw);
  } catch (err) {
    throw new Error(`config.json at ${configPath} is not valid JSON: ${err.message}`);
  }
}

function stripBotPrefix(token) {
  return String(token).replace(/^Bot\s+/i, "");
}

/**
 * Discord bot token: bot_token.txt next to config.json, else the
 * DISCORD_BOT_TOKEN env var. A leading "Bot " prefix is stripped
 * on read and added back only in the REST Authorization header.
 * Returns null when no token is configured.
 */
export function readBotToken(home) {
  try {
    const fromFile = fs.readFileSync(path.join(home, "bot_token.txt"), "utf-8").trim();
    if (fromFile) return stripBotPrefix(fromFile);
  } catch {
    /* absent */
  }
  const fromEnv = (process.env.DISCORD_BOT_TOKEN || "").trim();
  if (fromEnv) return stripBotPrefix(fromEnv);
  return null;
}

function sendFingerprint(kind, channel, payload) {
  const h = crypto.createHash("sha256");
  h.update(kind, "utf-8");
  h.update("\0");
  h.update(String(channel), "utf-8");
  h.update("\0");
  h.update(payload, "utf-8");
  return h.digest("hex");
}

// ---------------------------------------------------------------------------
// Seen-in-guild senders (meta table, like the live Gateway)
// ---------------------------------------------------------------------------

function getSeenGuildSenders(db) {
  try {
    const raw = getMeta(db, "seen_guild_senders");
    const arr = raw ? JSON.parse(raw) : [];
    return new Set(Array.isArray(arr) ? arr.map(String) : []);
  } catch {
    return new Set();
  }
}

function addSeenGuildSender(db, senderId) {
  const seen = getSeenGuildSenders(db);
  seen.add(String(senderId));
  setMeta(db, "seen_guild_senders", JSON.stringify([...seen].slice(-SEEN_GUILD_SENDERS_CAP)));
  return seen;
}

// ---------------------------------------------------------------------------
// Archive (JSONL per channel, next to the DB)
// ---------------------------------------------------------------------------

function archiveAppend(archiveDir, channel, entry) {
  if (!channel) return;
  try {
    fs.mkdirSync(archiveDir, { recursive: true });
    fs.appendFileSync(
      path.join(archiveDir, `${channel}.jsonl`),
      JSON.stringify(entry) + "\n",
      "utf-8",
    );
  } catch (err) {
    log(`archive write failed: channel=${channel} error=${err.message}`);
  }
}

/**
 * Read every message_id already archived for one channel.
 * Used to seed the observation dedupe set (issue #1) so a
 * redelivered message is never archived twice, even across
 * restarts. Bad lines are skipped; a missing file means none.
 */
function archiveMessageIds(archiveDir, channel) {
  const ids = new Set();
  try {
    const raw = fs.readFileSync(path.join(archiveDir, `${channel}.jsonl`), "utf-8");
    for (const line of raw.split("\n")) {
      if (!line.trim()) continue;
      try {
        const e = JSON.parse(line);
        if (e?.message_id != null && e?.platform != null) {
          ids.add(`${e.platform}:${e.message_id}`);
        } else if (e?.message_id != null) {
          ids.add(`discord:${e.message_id}`);
        }
      } catch {
        /* skip bad line */
      }
    }
  } catch {
    /* no archive file yet */
  }
  return ids;
}

function archiveReadTail(archiveDir, channel, limit) {
  try {
    const lines = fs
      .readFileSync(path.join(archiveDir, `${channel}.jsonl`), "utf-8")
      .split("\n")
      .filter(Boolean);
    const out = [];
    for (const line of lines.slice(-limit)) {
      try {
        out.push(JSON.parse(line));
      } catch {
        /* skip bad line */
      }
    }
    return out;
  } catch {
    return [];
  }
}

// ---------------------------------------------------------------------------
// Inbound attachments: download after the queue insert (legacy
// ordering — the record is visible before any download finishes),
// then update the stored attachments in place. Same 10 MB cap and
// 60s timeout as the legacy gateway.
// ---------------------------------------------------------------------------

function sanitizeFilename(name) {
  const cleaned = String(name || "file")
    .replace(/[/\\?%*:|"<>]/g, "_")
    .replace(/[\x00-\x1f\x7f]/g, "_")
    .replace(/^\.+/, "_")
    .trim() || "file";
  return cleaned.slice(0, MAX_FILENAME_CHARS);
}

async function downloadAttachment(att, messageId, attachmentsDir) {
  if (!att.url) {
    att.note = "download_error";
    return att;
  }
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
    fs.mkdirSync(attachmentsDir, { recursive: true });
    const localPath = path.join(
      attachmentsDir,
      `${messageId}_${sanitizeFilename(att.filename)}`,
    );
    fs.writeFileSync(localPath, buf);
    att.local_path = localPath;
    att.downloaded = true;
  } catch (err) {
    att.note = "download_error";
    att.downloaded = false;
    log(`attachment download failed: message=${messageId} file=${att.filename} error=${err.message}`);
  }
  return att;
}

async function downloadAttachments(db, record, attachmentsDir) {
  const atts = Array.isArray(record.attachments) ? record.attachments : [];
  if (!atts.length) return record;
  for (const att of atts) {
    await downloadAttachment(att, record.message_id, attachmentsDir);
  }
  return updateRecord(db, {
    ...record,
    attachments: atts,
    updated_at: Math.floor(Date.now() / 1000),
  });
}

// ---------------------------------------------------------------------------
// Send files: resolve to paths inside the home dir only
// ---------------------------------------------------------------------------

function normalizeSendFiles(body) {
  if (!body || typeof body !== "object") return [];
  const raw = body.files ?? (body.file_path !== undefined ? [body.file_path] : []);
  const list = Array.isArray(raw) ? raw : [raw];
  return list
    .map((f) => (typeof f === "string" ? f : (f?.path ?? f?.file_path ?? "")))
    .filter((f) => f !== "");
}

function resolveLocalFile(home, p) {
  if (typeof p !== "string" || p.trim() === "") {
    return { ok: false, error: "file_path is required" };
  }
  const abs = path.isAbsolute(p) ? path.normalize(p) : path.normalize(path.join(home, p));
  if (abs !== home && !abs.startsWith(home + path.sep)) {
    return { ok: false, error: "file path outside home" };
  }
  let stat;
  try {
    stat = fs.statSync(abs);
  } catch {
    return { ok: false, error: "file not found" };
  }
  if (!stat.isFile()) return { ok: false, error: "file path is not a file" };
  if (stat.size > MAX_SEND_FILE_BYTES) return { ok: false, error: "file exceeds 25 MB" };
  return { ok: true, path: abs, name: path.basename(abs), size: stat.size };
}

// ---------------------------------------------------------------------------
// Duplicate-send gate (sends table, 120s window)
// ---------------------------------------------------------------------------

function gateReserve(db, fp, channel, recordId, retentionSecs) {
  const now = Math.floor(Date.now() / 1000);
  db.prepare("DELETE FROM sends WHERE at < ?").run(now - retentionSecs);
  const hit = db.prepare("SELECT fp FROM sends WHERE fp = ?").get(fp);
  if (hit) return false;
  db.prepare("INSERT INTO sends(fp, channel_id, record_id, at) VALUES(?, ?, ?, ?)").run(
    fp,
    channel,
    recordId ?? null,
    now,
  );
  return true;
}

function gateRelease(db, fp) {
  db.prepare("DELETE FROM sends WHERE fp = ?").run(fp);
}

// ---------------------------------------------------------------------------
// Record lookup (targeted SQL; never a full-table load)
// ---------------------------------------------------------------------------

function findRecord(db, ref) {
  if (ref === null || ref === undefined) return null;
  // A short digit string may be a queue id; a long one is a snowflake
  // message_id. Try the queue id first, then message_id.
  if (typeof ref === "number" && Number.isInteger(ref)) {
    const rec = getRecordById(db, ref);
    if (rec) return rec;
  }
  if (typeof ref === "string" && /^\d+$/.test(ref) && ref.length <= 10) {
    const rec = getRecordById(db, Number(ref));
    if (rec) return rec;
  }
  const row = db.prepare("SELECT * FROM messages WHERE message_id = ?").get(String(ref));
  return row ? rowToRecord(row) : null;
}

/**
 * Completion fencing (issue #3). Returns null when the caller may
 * complete the record, or a [status, body] pair to send instead.
 * - Terminal (replied/acked): idempotent success — a retried
 *   completion returns 200 { ok: true, duplicate: true } and must
 *   NOT emit another reply or change state.
 * - Processing, or pending after a reclaim (claim_generation > 0):
 *   the caller must present the current claim_token; a stale or
 *   missing token is a 409 — the record was reclaimed and belongs
 *   to another claimant (or to nobody yet).
 * - Pending and never claimed (generation 0): legacy direct
 *   completion without a claim is allowed.
 */
function checkCompletionFence(rec, body) {
  if (rec.status === "replied" || rec.status === "acked") {
    return [200, { ok: true, id: rec.id, duplicate: true }];
  }
  const needsToken = rec.status === "processing" || (rec.claim_generation ?? 0) > 0;
  if (needsToken) {
    const token = body?.claim_token;
    if (typeof token !== "string" || !token || token !== rec.claim_token) {
      return [
        409,
        { ok: false, error: "stale claim: claim_token does not match the active claim" },
      ];
    }
  }
  return null;
}

// ---------------------------------------------------------------------------
// Server factory
// ---------------------------------------------------------------------------

/**
 * Build the server (but do not listen yet — the caller listens).
 * Options: { home, config, db } — `db` and `config` may be injected
 * by tests; otherwise they are loaded from `home`. Transports whose
 * config.transports.<platform>.enabled is true are created and
 * connected; a transport that fails to start logs a warning and is
 * skipped, never aborting the server. Returns the context object.
 */
export async function createServer(options = {}) {
  const home = resolveHome(options.home);
  const config = options.config || loadConfigFile(home);
  const bridgeToken = config.bridge_token || "";
  const dbPath = config.db_path
    ? path.resolve(home, config.db_path)
    : path.resolve(
        process.env.TWELVE_DB_PATH ||
          process.env.GATEWAY_DB_PATH ||
          path.join(home, "queue.db"),
      );
  const db = options.db || openDb(dbPath);
  // Issue #2: invocation store lives in the same DB; create it at
  // startup so the table exists before any invocation arrives.
  ensureInvocationSchema(db);
  const settingsPath = path.join(home, "settings.json");
  const dbDir = path.dirname(path.resolve(dbPath));
  const archiveDir = path.join(dbDir, "archive");
  const attachmentsDir = path.join(dbDir, "attachments");
  const ownerId = config.owner_user_id || null;
  // Own bot identity, known at setup: config.bot_id first, then
  // confirmed by the Discord transport's GET /users/@me in
  // connect() below (the harness reads this same variable, so the
  // addressing filters always use the confirmed identity).
  let botId = config.bot_id ? String(config.bot_id) : DEFAULT_BOT_ID;
  const queueConfig = loadQueueConfig(config);
  // Claim lease (issue #3): a worker owns a claimed record for
  // queueConfig.claim_lease_seconds (default 900s). The server
  // reclaims expired leases on its own timer, so a crashed worker's
  // record becomes eligible for wake again without any new user
  // message — the hook stays read-only and only ever polls
  // /pending. The timer is unref'd (it never keeps the process
  // alive on its own) and is stopped by close().
  const claimLeaseSeconds = queueConfig.claim_lease_seconds;
  const leaseRecoveryTimer = setInterval(
    () => {
      try {
        const reclaimed = reclaimExpiredClaims(
          db,
          Math.floor(Date.now() / 1000),
          claimLeaseSeconds,
        );
        if (reclaimed > 0) log(`lease recovery: reclaimed ${reclaimed} expired claim(s)`);
      } catch (err) {
        log(`lease recovery failed: ${err.message}`);
      }
    },
    queueConfig.lease_recovery_interval_secs * 1000,
  );
  leaseRecoveryTimer.unref();
  // Collaboration channels (issue #1): guild channels whose
  // messages are OBSERVED (archived) even when they never wake
  // this bot — peer bot proposals, human instructions addressed
  // to another agent. Opt-in only, from config.json
  // `collaboration_channels` (array of channel-id strings); an
  // unconfigured channel is never newly archived, and DMs are
  // never observed. Default: none.
  const collaborationChannels = new Set(
    (Array.isArray(config.collaboration_channels) ? config.collaboration_channels : [])
      .map((c) => (c != null ? String(c) : ""))
      .filter((c) => /^\d+$/.test(c)),
  );
  // Observation dedupe (issue #1): platform + native message id,
  // per channel, seeded from the archive file on first use so a
  // redelivery is never archived twice, even across restarts.
  const observedByChannel = new Map();
  function archiveInbound(entry) {
    if (!entry?.channel_id || entry?.message_id == null) return false;
    const platform = entry.platform || "discord";
    const key = `${platform}:${entry.message_id}`;
    let seen = observedByChannel.get(entry.channel_id);
    if (!seen) {
      seen = archiveMessageIds(archiveDir, entry.channel_id);
      observedByChannel.set(entry.channel_id, seen);
    }
    if (seen.has(key)) return false;
    seen.add(key);
    archiveAppend(archiveDir, entry.channel_id, entry);
    return true;
  }
  // Version/commit for the startup log and /status; never fatal when
  // unavailable (live copies have no .git — see version.mjs).
  const versionInfo = getVersionInfo(home);

  // Startup compact (log what it deleted; never fatal).
  try {
    const c = compactQueue({ db, config, attachmentsDir, archiveDir });
    if (c.deleted_messages || c.deleted_sends || c.deleted_files) {
      log(
        `startup compact: deleted_messages=${c.deleted_messages} deleted_sends=${c.deleted_sends} deleted_files=${c.deleted_files} vacuumed=${c.vacuumed}`,
      );
    }
  } catch (err) {
    log(`startup compact failed: ${err.message}`);
  }

  const transports = new Map();

  // Issue #2 — inbound agent-to-agent gate. Returns null to drop
  // the message, or { envelope, dispatch } to enqueue it. The
  // default stays zero wake for bot messages: only a valid
  // structured envelope under an enabled a2a policy reaches the
  // queue. All rejections are silent drops (logged, never queued)
  // — ordinary bot chat, greetings, mentions and replies stay
  // passive. `resolved` is the per-place settings for the message.
  function checkBotInvocation(msg, resolved) {
    const a2a = (resolved && resolved.a2a) || {};
    if (a2a.mode !== "coordinator") return null;
    if (resolved?.who?.replies === "off") return null;
    const parsed = parseInvocationEnvelope(msg.text);
    if (!parsed.ok) {
      // No envelope block: ordinary bot chat. A malformed block is
      // worth one log line — it is never queued either way.
      if (parsed.error !== "no envelope") log(`a2a: dropped malformed envelope: ${parsed.error}`);
      return null;
    }
    const envelope = parsed.envelope;
    const staticCheck = validateInboundEnvelope(envelope, {
      botId,
      senderId: msg.sender_id,
      senderIsBot: true,
      coordinatorId: a2a.coordinator_id || "",
      mode: a2a.mode,
    });
    if (!staticCheck.ok) {
      log(`a2a: dropped inbound ${envelope.kind}: ${staticCheck.error}`);
      return null;
    }
    const max = Number.isInteger(a2a.max_invocations_per_task)
      ? a2a.max_invocations_per_task
      : 10;
    const checked = checkInboundInvocation(db, envelope, {
      senderId: msg.sender_id,
      coordinatorId: a2a.coordinator_id || "",
      maxInvocationsPerTask: max,
    });
    if (!checked.ok) {
      log(`a2a: dropped inbound ${envelope.kind} ${envelope.invocation_id}: ${checked.error}`);
      return null;
    }
    return { envelope, dispatch: checked.dispatch };
  }

  // Issue #2 — outbound envelope gate, shared by /send and /reply.
  // Returns null when the text carries no envelope, { envelope,
  // dispatch } when it carries a valid one to commit after a
  // successful send, or { error } to reject with 409 before
  // anything is sent. `place` is the settings place string.
  function prepareOutboundEnvelope(text, place) {
    const parsed = parseInvocationEnvelope(text);
    if (!parsed.ok) return parsed.error === "no envelope" ? null : { error: parsed.error };
    const envelope = parsed.envelope;
    const loaded = loadSettings(settingsPath);
    const resolved = resolveSettings(place, loaded);
    const a2a = (resolved && resolved.a2a) || {};
    const staticCheck = validateOutboundEnvelope(envelope, {
      botId,
      senderId: botId,
      coordinatorId: a2a.coordinator_id || "",
      workerIds: Array.isArray(a2a.worker_ids) ? a2a.worker_ids : [],
      mode: a2a.mode,
    });
    if (!staticCheck.ok) return { error: staticCheck.error };
    const max = Number.isInteger(a2a.max_invocations_per_task)
      ? a2a.max_invocations_per_task
      : 10;
    const checked = checkOutboundInvocation(db, envelope, {
      senderId: botId,
      coordinatorId: a2a.coordinator_id || "",
      maxInvocationsPerTask: max,
    });
    if (!checked.ok) return { error: checked.error };
    return { envelope, dispatch: checked.dispatch };
  }

  function commitOutbound(envelope, dispatch) {
    try {
      const res = commitOutboundInvocation(db, envelope, {
        senderId: botId,
        recipientId: envelope.to,
        dispatch,
      });
      if (!res.ok) log(`a2a: outbound commit failed: ${res.error}`);
    } catch (err) {
      log(`a2a: outbound commit failed: ${err.message}`);
    }
  }

  // -- Ingress: canonical message -> queue, with settings gating. --
  function enqueueMessage(canonical) {
    const msg = normalizeMessage(canonical || {});
    const platform = msg.platform || "discord";
    const messageId = msg.platform_message_id;
    // Issue #1 — observation BEFORE wake eligibility: in a
    // configured collaboration channel, archive the message first
    // so peer bot proposals and human instructions addressed to
    // another agent stay observable (collect-proposals) without
    // entering the pending queue or waking this bot. Own messages
    // are never observed (they are outbound echoes, archived as
    // "out" when sent), DMs and unconfigured channels are never
    // newly archived. Dedupe is by platform + native message id.
    const isOwn = platform === "discord" && botId && safeIdEqual(msg.sender_id, botId);
    if (
      !msg.is_dm &&
      msg.channel_id != null &&
      collaborationChannels.has(String(msg.channel_id)) &&
      !isOwn &&
      messageId
    ) {
      archiveInbound({
        ts: msg.timestamp,
        direction: "in",
        channel_id: msg.channel_id,
        guild_id: msg.server_id,
        platform,
        is_dm: false,
        record_id: null,
        message_id: messageId,
        sender_id: msg.sender_id,
        sender_name: msg.sender_name,
        text: msg.text,
        mentioned_bot: msg.mentioned === true,
        mentioned_user_ids: msg.mentioned_user_ids ?? [],
        mention_everyone: msg.mention_everyone === true,
        reply_to: msg.reply_to,
        attachments: msg.attachments,
        sender_is_bot: msg.sender_is_bot === true,
        observed: true,
      });
    }
    // Never queue the bot's own messages (discord only).
    if (isOwn) {
      return null;
    }
    if (messageId) {
      const dup = db
        .prepare("SELECT * FROM messages WHERE message_id = ? AND platform = ?")
        .get(messageId, platform);
      if (dup) return rowToRecord(dup);
    }
    const record = {
      ...msg,
      guild_id: msg.server_id,
      message_id: messageId,
      mentioned_bot: msg.mentioned === true,
      status: "pending",
    };
    // Settings enforcement, fresh from disk every time. The bot's
    // own identity (config.bot_id, confirmed via GET /users/@me at
    // setup) is handed to the harness so the addressing filters in
    // decideEnqueue can tell "@ me" from "@ another bot" and a
    // reply to me from a reply to someone else.
    const loaded = loadSettings(settingsPath);
    const resolved = resolveSettings(placeForRecord(record), loaded);
    const seenSet = getSeenGuildSenders(db);
    const seenInGuild = msg.sender_id != null && seenSet.has(String(msg.sender_id));
    // Item 1: never queue another bot's messages — EXCEPT a valid
    // agent-to-agent invocation envelope under an enabled a2a
    // policy (issue #2). The default (a2a off) still produces
    // zero wake for every bot message; decideEnqueue itself still
    // hard-rejects bot senders for the human path.
    let invocation = null;
    if (msg.sender_is_bot === true) {
      invocation = checkBotInvocation(msg, resolved);
      if (!invocation) return null;
    } else if (!decideEnqueue(record, resolved, ownerId, seenInGuild, botId)) {
      return null;
    }
    const inserted = insertRecord(db, record);
    // Track the newest message id (snowflake compare, string-safe).
    try {
      const last = getMeta(db, "last_message_id");
      if (messageId && (last === null || BigInt(messageId) > BigInt(last))) {
        setMeta(db, "last_message_id", messageId);
      }
    } catch {
      if (messageId) setMeta(db, "last_message_id", messageId);
    }
    if (!msg.is_dm && msg.sender_id) addSeenGuildSender(db, msg.sender_id);
    // Queued messages are archived through the same dedupe as
    // observation (issue #1): a message already observed in a
    // collaboration channel is not archived a second time.
    archiveInbound({
      ts: record.timestamp,
      direction: "in",
      channel_id: record.channel_id,
      guild_id: record.guild_id,
      platform,
      is_dm: record.is_dm,
      record_id: inserted.id,
      message_id: record.message_id,
      sender_id: record.sender_id,
      sender_name: record.sender_name,
      text: record.text,
      mentioned_bot: record.mentioned_bot,
      mentioned_user_ids: msg.mentioned_user_ids ?? [],
      mention_everyone: msg.mention_everyone === true,
      reply_to: record.reply_to,
      attachments: record.attachments,
      sender_is_bot: msg.sender_is_bot === true,
    });
    // Attachments download after the insert (legacy ordering), then
    // the stored attachments are updated in place. Fire-and-forget:
    // a slow download never blocks enqueueing or the HTTP API.
    if (Array.isArray(inserted.attachments) && inserted.attachments.length) {
      downloadAttachments(db, inserted, attachmentsDir).catch((err) => {
        log(`attachment download failed: record=${inserted.id} error=${err.message}`);
      });
    }
    // Issue #2: persist the accepted invocation (dedupe + terminal
    // state) and, for a result, mark the outstanding dispatch
    // completed. A commit failure is logged, never fatal — the
    // queue row is already in, and the invocation_id dedupe will
    // catch a redelivery.
    if (invocation) {
      try {
        const res = commitInboundInvocation(db, invocation.envelope, {
          senderId: msg.sender_id,
          recipientId: botId,
          dispatch: invocation.dispatch,
        });
        if (!res.ok) log(`a2a: inbound commit failed: ${res.error}`);
      } catch (err) {
        log(`a2a: inbound commit failed: ${err.message}`);
      }
    }
    return inserted;
  }

  // -- Start enabled transports. --
  const enabled = config.transports && typeof config.transports === "object" ? config.transports : {};
  for (const platform of PLATFORMS) {
    if (!enabled[platform]?.enabled) continue;
    let transportConfig = { ...(enabled[platform] || {}) };
    delete transportConfig.enabled;
    if (platform === "discord") {
      // Pass the token when present plus a provider that re-reads
      // bot_token.txt: the transport waits while no token is
      // configured and restarts the Gateway session on rotation,
      // the legacy gatewayLoop behaviour. Never skip the transport
      // for a missing token — the HTTP API must come up regardless.
      transportConfig = {
        token: readBotToken(home),
        tokenProvider: () => readBotToken(home),
        bot_id: botId,
        ...transportConfig,
      };
    }
    let transport;
    try {
      transport = createTransport(platform, transportConfig);
    } catch (err) {
      log(`transport ${platform} could not be created: ${err.message}; continuing without it`);
      continue;
    }
    transport.onMessage((msg) => {
      try {
        enqueueMessage(msg);
      } catch (err) {
        log(`enqueue failed (${platform}): ${err.message}`);
      }
    });
    try {
      const me = await transport.connect();
      // Confirm our own identity at setup: the transport returns
      // GET /users/@me (Discord) when it has one, and the harness
      // uses the confirmed id from then on.
      if (platform === "discord" && me?.id != null) botId = String(me.id);
    } catch (err) {
      log(`transport ${platform} failed to connect: ${err.message}; continuing without it`);
      continue;
    }
    transports.set(platform, transport);
    log(`transport ${platform} connected`);
  }

  // -- HTTP helpers. --
  function sendJson(res, code, obj) {
    const body = Buffer.from(JSON.stringify(obj), "utf-8");
    res.writeHead(code, { "Content-Type": "application/json; charset=utf-8", "Content-Length": body.length });
    res.end(body);
  }

  function send404(req, res) {
    const shape = (() => {
      try {
        const parts = new URL(req.url, "http://localhost").pathname.split("/").filter(Boolean);
        return "/" + parts.map((p, i) => (i > 0 && KNOWN_ENDPOINTS.has(p) ? p : "<seg>")).join("/");
      } catch {
        return "/";
      }
    })();
    log(`request rejected: method=${req.method} path=${shape}`);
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
        if (total > MAX_BODY_BYTES) reject(new Error("body too large"));
        chunks.push(chunk);
      });
      req.on("end", () => {
        const raw = Buffer.concat(chunks).toString("utf-8");
        if (!raw) return resolve({});
        try {
          resolve(JSON.parse(raw));
        } catch {
          reject(new Error("invalid json"));
        }
      });
      req.on("error", reject);
    });
  }

  function routeRequest(req) {
    if (!bridgeToken) return [null, null];
    const url = new URL(req.url, "http://localhost");
    const parts = url.pathname.split("/").filter(Boolean);
    if (parts.length !== 2 && parts.length !== 3) return [null, null];
    const tokenBuf = Buffer.from(parts[0]);
    const wantBuf = Buffer.from(bridgeToken);
    if (tokenBuf.length !== wantBuf.length || !crypto.timingSafeEqual(tokenBuf, wantBuf)) {
      return [null, null];
    }
    if (parts.length === 3) {
      if (parts[1] === "archive") return ["archive", parts[2]];
      if (parts[1] === "settings") {
        try {
          return ["settings", decodeURIComponent(parts[2])];
        } catch {
          return ["settings", parts[2]];
        }
      }
      return [null, null];
    }
    if (!KNOWN_ENDPOINTS.has(parts[1])) return [null, null];
    return [parts[1], null];
  }

  /**
   * Send text through one transport, with the duplicate-send gate.
   * Returns [httpCode, payload]. The gate entry is released when
   * the send fails, so a retry is not blocked.
   */
  async function sendThrough(platform, channelId, text, opts = {}) {
    const transport = transports.get(platform);
    if (!transport) {
      return [503, { ok: false, error: `transport not connected: ${platform}` }];
    }
    const files = opts.files || [];
    const fp = sendFingerprint(
      "msg",
      channelId,
      JSON.stringify({
        text: text || "",
        reply_to: opts.replyToMessageId != null ? String(opts.replyToMessageId) : null,
        files: files.map((f) => ({ name: path.basename(f), size: fs.statSync(f).size })),
      }),
    );
    if (!gateReserve(db, fp, channelId, opts.recordId ?? null, queueConfig.sends_retention_secs)) {
      log(`duplicate send blocked: channel=${channelId}`);
      return [409, { ok: false, error: "duplicate send blocked" }];
    }
    // Prefer the detailed send surface (sendAll / replyAll) so the
    // caller learns EVERY chunk's message id; transports without
    // it fall back to the first-id-only send/reply.
    let sentIds = [];
    try {
      if (opts.replyToMessageId != null && opts.record) {
        sentIds =
          typeof transport.replyAll === "function"
            ? await transport.replyAll(opts.record, text, { files })
            : [await transport.reply(opts.record, text, { files })];
      } else if (typeof transport.sendAll === "function") {
        sentIds = await transport.sendAll(
          { channel_id: channelId },
          text,
          { files, ...(opts.replyToMessageId != null ? { reply_to_message_id: opts.replyToMessageId } : {}) },
        );
      } else {
        sentIds = [
          await transport.send(
            { channel_id: channelId },
            text,
            { files, ...(opts.replyToMessageId != null ? { reply_to_message_id: opts.replyToMessageId } : {}) },
          ),
        ];
      }
    } catch (err) {
      gateRelease(db, fp);
      log(`send failed: platform=${platform} channel=${channelId} error=${err.message}`);
      return [502, { ok: false, error: err.message || "send failed" }];
    }
    sentIds = (Array.isArray(sentIds) ? sentIds : [sentIds])
      .filter((id) => id != null)
      .map(String);
    const sentId = sentIds.length > 0 ? sentIds[0] : null;
    archiveAppend(archiveDir, channelId, {
      ts: new Date().toISOString(),
      direction: "out",
      channel_id: channelId,
      platform,
      record_id: opts.recordId ?? null,
      message_id: sentId,
      message_ids: sentIds,
      sender_id: botId,
      text,
      mentioned_bot: false,
      reply_to: opts.replyToMessageId ? { message_id: String(opts.replyToMessageId) } : null,
    });
    return [200, { ok: true, platform, message_id: sentId, message_ids: sentIds }];
  }

  async function handleRequest(req, res) {
    const url = new URL(req.url, "http://localhost");
    const [endpoint, arg] = routeRequest(req);
    if (endpoint === null) {
      send404(req, res);
      return;
    }

    if (req.method === "GET" && endpoint === "status") {
      const counts = queueCounts(db);
      const loaded = loadSettings(settingsPath);
      // Gateway liveness is the WebSocket READY state when the
      // transport reports it (Discord), else the generic connected
      // flag. Legacy /status fields are kept verbatim.
      const gatewayState = (t) => {
        try {
          if (typeof t.isGatewayConnected === "function") return t.isGatewayConnected();
          return t.isConnected();
        } catch {
          return false;
        }
      };
      const gatewayConnected = [...transports.values()].some(gatewayState);
      const discord = transports.get("discord");
      const gatewayFatal = (() => {
        try {
          return discord && typeof discord.isGatewayFatal === "function"
            ? discord.isGatewayFatal()
            : false;
        } catch {
          return false;
        }
      })();
      sendJson(res, 200, {
        version: versionInfo.version,
        commit: versionInfo.commit,
        bound: Boolean(config.guild_id && config.channel_id),
        guild_id: config.guild_id || null,
        channel_id: config.channel_id || null,
        bot_id: getMeta(db, "bot_id") || botId,
        bot_username: getMeta(db, "bot_username"),
        discord_active: discord ? gatewayState(discord) : false,
        gateway_connected: gatewayConnected,
        gateway_fatal: gatewayFatal,
        token_present: readBotToken(home) !== null,
        queue_total: counts.total,
        queue_pending: counts.pending,
        queue_processing: counts.processing,
        queue_dm_total: counts.dm_total,
        queue_dm_pending: counts.dm_pending,
        queue_guild_pending: counts.guild_pending,
        settings_loaded: loaded.loaded,
        settings_error: loaded.error ?? null,
        queue_db: queueDbInfo(db),
        queue_config: queueConfig,
        last_message_id: getMeta(db, "last_message_id"),
      });
      return;
    }

    if (req.method === "GET" && endpoint === "settings") {
      const loaded = loadSettings(settingsPath);
      const placeParam = url.searchParams.get("place") ?? (arg ?? null);
      if (placeParam === null) {
        const server = {};
        const channel = {};
        for (const key of Object.keys(loaded.places || {})) {
          if (key.startsWith("server:")) server[key] = resolveSettings(key, loaded);
          if (key.startsWith("channel:")) channel[key] = resolveSettings(key, loaded);
        }
        sendJson(res, 200, {
          ok: true,
          loaded: loaded.loaded,
          error: loaded.error ?? null,
          defaults: resolveSettings("defaults", loaded),
          dms: resolveSettings("dms", loaded),
          server,
          channel,
        });
        return;
      }
      if (!parsePlace(placeParam)) {
        sendJson(res, 400, {
          ok: false,
          error: "place must be defaults, dms, server:<guild_id> or channel:<guild_id>:<channel_id>",
        });
        return;
      }
      sendJson(res, 200, {
        ok: true,
        loaded: loaded.loaded,
        error: loaded.error ?? null,
        place: placeParam,
        settings: resolveSettings(placeParam, loaded),
      });
      return;
    }

    if (req.method === "GET" && endpoint === "archive") {
      if (!arg || arg.includes("/") || arg.includes("\\") || arg.includes("..")) {
        send404(req, res);
        return;
      }
      const tail = Math.max(1, Math.min(Number(url.searchParams.get("tail") || 200) || 200, 5000));
      sendJson(res, 200, archiveReadTail(archiveDir, arg, tail));
      return;
    }

    if (req.method === "GET" && endpoint === "pending") {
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
        else {
          sendJson(res, 400, { ok: false, error: "is_dm must be 0 or 1" });
          return;
        }
      }
      let platformFilter = null;
      if (url.searchParams.has("platform")) {
        platformFilter = url.searchParams.get("platform");
        if (!listTransports().includes(platformFilter)) {
          sendJson(res, 400, { ok: false, error: `unknown platform: ${platformFilter}` });
          return;
        }
      }
      const channelFilter = url.searchParams.has("channel_id")
        ? url.searchParams.get("channel_id")
        : null;
      // Legacy parity: idle_only=1 claims only when no record in
      // the channel is currently processing (requires channel_id).
      // Reclaim expired leases FIRST (issue #3): an expired
      // processing row must not block the very call that would
      // recover it — after reclaim, only genuinely active claims
      // count as busy.
      const idleOnly = url.searchParams.get("idle_only") || "0";
      if ((idleOnly !== "0" && idleOnly !== "1") || (idleOnly === "1" && channelFilter === null)) {
        sendJson(res, 400, { ok: false, error: "idle_only requires a valid channel_id" });
        return;
      }
      const now = Math.floor(Date.now() / 1000);
      reclaimExpiredClaims(db, now, claimLeaseSeconds);
      if (idleOnly === "1") {
        const busy = db
          .prepare("SELECT 1 FROM messages WHERE channel_id = ? AND status = 'processing' LIMIT 1")
          .get(channelFilter);
        if (busy) {
          sendJson(res, 200, []);
          return;
        }
      }
      // Claim pending — targeted SQL, never a full-table load.
      const claimed = claimPending(db, {
        limit: limit ?? 1000,
        channel_id: channelFilter,
        is_dm: dmFilter,
        platform: platformFilter,
        now,
      });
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
      const platform = body.platform || "discord";
      const transport = transports.get(platform);
      if (!transport) {
        sendJson(res, 503, { ok: false, error: `transport not connected: ${platform}` });
        return;
      }
      try {
        const channelId = await transport.openDm(String(body.user_id));
        sendJson(res, 200, { ok: true, platform, channel_id: channelId });
      } catch (err) {
        sendJson(res, 502, { ok: false, error: err.message || "openDm failed" });
      }
      return;
    }

    if (req.method === "POST" && endpoint === "typing") {
      let body;
      try {
        body = await readBodyJson(req);
      } catch {
        sendJson(res, 400, { ok: false, error: "invalid json" });
        return;
      }
      if (body.channel_id === undefined || body.channel_id === null || String(body.channel_id) === "") {
        sendJson(res, 400, { ok: false, error: "channel_id is required" });
        return;
      }
      const platform = body.platform || "discord";
      const transport = transports.get(platform);
      if (!transport) {
        sendJson(res, 503, { ok: false, error: `transport not connected: ${platform}` });
        return;
      }
      if (typeof transport.typing !== "function") {
        sendJson(res, 503, { ok: false, error: `typing not supported: ${platform}` });
        return;
      }
      try {
        await transport.typing(String(body.channel_id));
        sendJson(res, 200, { ok: true, platform, channel_id: String(body.channel_id) });
      } catch (err) {
        sendJson(res, 502, { ok: false, error: err.message || "typing failed" });
      }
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
        if (body.id === undefined || body.id === null) {
          sendJson(res, 400, { ok: false, error: "id is required" });
          return;
        }
        const rec = findRecord(db, body.id);
        if (!rec) {
          sendJson(res, 404, { ok: false, error: "message not found" });
          return;
        }
        // Issue #3: fence the completion — a stale claimant (token
        // from a reclaimed claim) gets 409; a retried terminal
        // completion is an idempotent 200, not a second ack.
        const fence = checkCompletionFence(rec, body);
        if (fence) {
          sendJson(res, fence[0], fence[1]);
          return;
        }
        const now = Math.floor(Date.now() / 1000);
        updateRecord(db, { ...rec, status: "acked", acked_at: now, updated_at: now, claim_token: null });
        sendJson(res, 200, { ok: true, id: rec.id });
        return;
      }
      if (endpoint === "send") {
        const filePaths = normalizeSendFiles(body);
        const files = [];
        for (const fp of filePaths) {
          const resolved = resolveLocalFile(home, fp);
          if (!resolved.ok) {
            sendJson(res, 400, { ok: false, error: resolved.error });
            return;
          }
          files.push(resolved.path);
        }
        if ((typeof body.text !== "string" || !body.text) && files.length === 0) {
          sendJson(res, 400, { ok: false, error: "channel_id and text are required" });
          return;
        }
        const channel = String(body.channel_id || config.channel_id || "");
        if (!channel) {
          sendJson(res, 400, { ok: false, error: "channel_id and text are required" });
          return;
        }
        const platform = body.platform || "discord";
        // Issue #2: an outbound invocation envelope is validated
        // and fenced BEFORE sending — a rejected envelope (not the
        // coordinator, unknown worker, duplicate, stale result,
        // terminal task, exhausted budget) never leaves this
        // server. The place is the target channel's.
        const guildForPlace = config.guild_id ? String(config.guild_id) : null;
        const sendPlace =
          guildForPlace && channel
            ? `channel:${guildForPlace}:${channel}`
            : guildForPlace
              ? `server:${guildForPlace}`
              : "defaults";
        const outbound = prepareOutboundEnvelope(body.text || "", sendPlace);
        if (outbound && outbound.error) {
          sendJson(res, 409, { ok: false, error: outbound.error });
          return;
        }
        const [code, payload] = await sendThrough(platform, channel, body.text || "", { files });
        if (code === 200 && outbound) commitOutbound(outbound.envelope, outbound.dispatch);
        sendJson(res, code, code === 200 ? { ...payload, channel_id: channel } : payload);
        return;
      }
      // reply
      const replyFiles = normalizeSendFiles(body);
      const files = [];
      for (const fp of replyFiles) {
        const resolved = resolveLocalFile(home, fp);
        if (!resolved.ok) {
          sendJson(res, 400, { ok: false, error: resolved.error });
          return;
        }
        files.push(resolved.path);
      }
      if (body.in_reply_to === undefined || body.in_reply_to === null || (!body.text && files.length === 0)) {
        sendJson(res, 400, { ok: false, error: "in_reply_to and text are required" });
        return;
      }
      const rec = findRecord(db, body.in_reply_to);
      if (!rec) {
        sendJson(res, 404, { ok: false, error: "message not found" });
        return;
      }
      // Issue #3: fence BEFORE sending — a stale claimant must not
      // emit a reply for a record another claimant now owns, and a
      // retried terminal completion must not send twice.
      const fence = checkCompletionFence(rec, body);
      if (fence) {
        sendJson(res, fence[0], fence[1]);
        return;
      }
      const platform = rec.platform || "discord";
      // Issue #2: an outbound invocation envelope (a worker's
      // result, usually sent as a reply to the task) is fenced
      // BEFORE sending, same as /send.
      const replyOutbound = prepareOutboundEnvelope(body.text || "", placeForRecord(rec));
      if (replyOutbound && replyOutbound.error) {
        sendJson(res, 409, { ok: false, error: replyOutbound.error });
        return;
      }
      const [code, payload] = await sendThrough(platform, rec.channel_id, body.text || "", {
        files,
        record: rec,
        recordId: rec.id,
        replyToMessageId: rec.message_id ?? rec.platform_message_id ?? null,
      });
      if (code !== 200) {
        sendJson(res, code, payload);
        return;
      }
      const now = Math.floor(Date.now() / 1000);
      updateRecord(db, {
        ...rec,
        status: "replied",
        replied_at: now,
        updated_at: now,
        reply_text: body.text || "",
        claim_token: null,
      });
      if (replyOutbound) commitOutbound(replyOutbound.envelope, replyOutbound.dispatch);
      sendJson(res, 200, { ok: true, id: rec.id, ...payload });
      return;
    }

    send404(req, res);
  }

  const httpServer = http.createServer((req, res) => {
    handleRequest(req, res).catch((err) => {
      log(`http handler error: ${err.message}`);
      try {
        sendJson(res, 500, { ok: false, error: "internal error" });
      } catch {
        /* socket gone */
      }
    });
  });

  function close() {
    try {
      clearInterval(leaseRecoveryTimer);
    } catch {
      /* ignore */
    }
    for (const t of transports.values()) {
      try {
        t.disconnect();
      } catch {
        /* ignore */
      }
    }
    try {
      httpServer.close();
    } catch {
      /* ignore */
    }
    closeDb(db);
  }

  return {
    httpServer,
    server: httpServer,
    transports,
    db,
    config,
    home,
    dbPath,
    settingsPath,
    archiveDir,
    versionInfo,
    collaborationChannels: [...collaborationChannels],
    enqueueMessage,
    close,
  };
}

// ---------------------------------------------------------------------------
// main(): only when run directly
// ---------------------------------------------------------------------------

async function main() {
  const home = resolveHome();
  let config;
  try {
    config = loadConfigFile(home);
  } catch (err) {
    console.error(`twelve: ${err.message}`);
    process.exit(1);
  }
  if (!config.bridge_token) {
    console.error("twelve: config.json missing bridge_token; cannot start API");
    process.exit(1);
  }
  const ctx = await createServer({ home, config });
  log(
    `version=${ctx.versionInfo.version ?? "unknown"} commit=${ctx.versionInfo.commit ? ctx.versionInfo.commit.slice(0, 7) : "unknown"}`,
  );
  const port = Number(config.api_port || DEFAULT_API_PORT);
  ctx.httpServer.listen(port, "0.0.0.0", () => {
    log(`HTTP API listening on 0.0.0.0:${port} (home=${home})`);
  });
}

const isMain =
  Boolean(process.argv[1]) &&
  import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isMain) {
  main().catch((err) => {
    console.error(`twelve: ${err.message}`);
    process.exit(1);
  });
}
