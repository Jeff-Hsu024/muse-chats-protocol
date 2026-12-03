/**
 * Lease recovery + claim fencing tests (issue #3) — Node stdlib only,
 * node:test. Uses a short configured lease (2s) and a short recovery
 * interval (1s); no 900s sleeps. The queue-level fake-time test uses
 * injected `now` values and never sleeps at all.
 *
 * Covers: expired claim reclaimed by /pending and re-claimed with a
 * fresh token; server-owned periodic recovery with no /pending poll;
 * idle_only recovering expired rows but not an active claim; stale
 * claimant fenced out of ack/reply after reclaim; retried terminal
 * completion idempotent with no second reply; legacy direct ack of a
 * never-claimed record still allowed.
 *
 * Temp homes + the real server on a random port; the Discord
 * transport is disabled, so no gateway and no live queue.db are
 * involved.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { createServer } from "../src/app/server.mjs";
import { openDb, ensureSchema, claimPending, reclaimExpiredClaims, insertRecord } from "../src/core/queue.mjs";

process.env.NO_PROXY = [
  ...(process.env.NO_PROXY || "").split(",").filter(Boolean),
  "127.0.0.1",
  "localhost",
].join(",");

const BOT_ID = "1577877116727590912";
const OWNER_ID = "607091249920475157";
const GUILD_ID = "1354053893012848691";
const CHANNEL_ID = "1354053893012848694";
const BRIDGE_TOKEN = "test-bridge-token-123";

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

async function waitFor(fn, timeoutMs = 10000, intervalMs = 100) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error("waitFor timed out");
    await sleep(intervalMs);
  }
}

function tempHome() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "twelve-lease-"));
}

function writeConfig(home, leaseSeconds = 2, intervalSeconds = 1) {
  const config = {
    api_port: 29303,
    bridge_token: BRIDGE_TOKEN,
    bot_id: BOT_ID,
    owner_user_id: OWNER_ID,
    guild_id: GUILD_ID,
    channel_id: CHANNEL_ID,
    authorized_ids: [OWNER_ID],
    wake: { poll_interval_secs: 5 },
    queue: {
      terminal_retention_days: 7,
      terminal_cap: 1000,
      sends_retention_secs: 600,
      full_vacuum_deleted_threshold: 100,
      full_vacuum_size_mb: 10,
      hook_wake_limit: 100,
      archive_retention_days: 0,
      claim_lease_seconds: leaseSeconds,
      lease_recovery_interval_secs: intervalSeconds,
    },
    transports: { discord: { enabled: false } },
  };
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify(config, null, 1));
  return config;
}

function writeLiveSettings(home) {
  fs.writeFileSync(
    path.join(home, "settings.json"),
    JSON.stringify({
      defaults: {
        who: { replies: "conversational", dms_from: "shared-servers" },
        style: { length: "normal", notes: "" },
        proactive: { enabled: false },
        privacy: { memory: true },
        limits: { per_day: 200 },
        media: { enabled: true },
      },
      dms: {},
    }),
  );
}

async function apiGet(port, endpoint) {
  const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/${endpoint}`);
  return res.json();
}

async function apiPost(port, endpoint, body) {
  const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/${endpoint}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body),
  });
  return { status: res.status, body: await res.json() };
}

let seq = 0;
function enqueueRecord(ctx, overrides = {}) {
  return ctx.enqueueMessage({
    platform: "discord",
    platform_message_id: `1577907410948072${String(seq++).padStart(3, "0")}`,
    channel_id: CHANNEL_ID,
    server_id: GUILD_ID,
    is_dm: false,
    sender_id: OWNER_ID,
    sender_name: "jokernov",
    mentioned: true,
    timestamp: new Date().toISOString(),
    text: "please check the deploy",
    ...overrides,
  });
}

async function startServer(leaseSeconds = 2, intervalSeconds = 1) {
  const home = tempHome();
  writeLiveSettings(home);
  writeConfig(home, leaseSeconds, intervalSeconds);
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  return { ctx, port: ctx.httpServer.address().port };
}

test("lease: expired claim is reclaimed by /pending and re-claimed with a fresh token", async () => {
  const { ctx, port } = await startServer();
  try {
    const rec = enqueueRecord(ctx);
    assert.ok(rec && rec.status === "pending");
    // Worker 1 claims it, then crashes — no new message arrives.
    const first = await apiGet(port, "pending?limit=100");
    assert.equal(first.length, 1);
    const tokenA = first[0].claim_token;
    assert.ok(typeof tokenA === "string" && tokenA.length > 0, "claim carries a token");
    assert.equal(first[0].claim_generation, 1);
    // While the lease is active, nothing is pending.
    assert.equal((await apiGet(port, "pending?limit=100")).length, 0);
    // After lease expiry the same record is claimable again, with a
    // fresh token and a bumped generation.
    const second = await waitFor(async () => {
      const rows = await apiGet(port, "pending?limit=100");
      return rows.length === 1 ? rows : null;
    });
    assert.notEqual(second[0].claim_token, tokenA, "re-claim rotates the token");
    assert.equal(second[0].claim_generation, 2);
    assert.equal(second[0].id, first[0].id, "same record, not a duplicate");
  } finally {
    ctx.close();
  }
});

test("lease: periodic recovery runs with no /pending poll", async () => {
  const { ctx, port } = await startServer();
  try {
    enqueueRecord(ctx);
    const claimed = await apiGet(port, "pending?limit=100");
    assert.equal(claimed.length, 1);
    // Nobody polls /pending again. The server's own timer must
    // return the record to pending on its own.
    await waitFor(() => {
      const row = ctx.db.prepare("SELECT status, claim_token FROM messages WHERE id = ?").get(claimed[0].id);
      return row && row.status === "pending" && row.claim_token === null ? row : null;
    });
  } finally {
    ctx.close();
  }
});

test("lease: idle_only recovers expired rows but not an active claim", async () => {
  const { ctx, port } = await startServer();
  try {
    enqueueRecord(ctx);
    const claimed = await apiGet(port, "pending?limit=100");
    assert.equal(claimed.length, 1);
    // Active claim: idle_only sees a busy channel and returns [].
    assert.deepEqual(await apiGet(port, `pending?idle_only=1&channel_id=${CHANNEL_ID}`), []);
    // After expiry the same idle_only call recovers the row and
    // claims it — the expired row no longer blocks recovery.
    const recovered = await waitFor(async () => {
      const rows = await apiGet(port, `pending?idle_only=1&channel_id=${CHANNEL_ID}`);
      return rows.length === 1 ? rows : null;
    });
    assert.equal(recovered[0].id, claimed[0].id);
    assert.notEqual(recovered[0].claim_token, claimed[0].claim_token);
  } finally {
    ctx.close();
  }
});

test("lease: stale claimant cannot ack/reply after reclaim", async () => {
  const { ctx, port } = await startServer();
  try {
    const rec = enqueueRecord(ctx);
    const first = await apiGet(port, "pending?limit=100");
    const tokenA = first[0].claim_token;
    // Ack with no token while processing is rejected.
    assert.equal((await apiPost(port, "ack", { id: rec.id })).status, 409);
    // The crashed worker's claim expires; another worker claims it.
    const second = await waitFor(async () => {
      const rows = await apiGet(port, "pending?limit=100");
      return rows.length === 1 ? rows : null;
    });
    const tokenB = second[0].claim_token;
    assert.notEqual(tokenB, tokenA);
    // The stale claimant's token is now useless for both ack and
    // reply — reply is fenced BEFORE any send is attempted.
    assert.equal((await apiPost(port, "ack", { id: rec.id, claim_token: tokenA })).status, 409);
    const staleReply = await apiPost(port, "reply", {
      in_reply_to: rec.id,
      text: "stale reply",
      claim_token: tokenA,
    });
    assert.equal(staleReply.status, 409);
    // The current claimant completes normally.
    const ack = await apiPost(port, "ack", { id: rec.id, claim_token: tokenB });
    assert.equal(ack.status, 200);
    assert.equal(ack.body.ok, true);
  } finally {
    ctx.close();
  }
});

test("lease: retried terminal completion is idempotent and sends nothing", async () => {
  const { ctx, port } = await startServer();
  try {
    const rec = enqueueRecord(ctx);
    const claimed = await apiGet(port, "pending?limit=100");
    const token = claimed[0].claim_token;
    assert.equal((await apiPost(port, "ack", { id: rec.id, claim_token: token })).status, 200);
    // Retry the ack: idempotent 200, still acked, no state change.
    const retryAck = await apiPost(port, "ack", { id: rec.id, claim_token: token });
    assert.equal(retryAck.status, 200);
    assert.equal(retryAck.body.duplicate, true);
    // A reply to the already-acked record must not send: the
    // Discord transport is disabled here, so an unfenced reply
    // would fail with 503 — a 200 duplicate proves the fence
    // short-circuits before sendThrough.
    const retryReply = await apiPost(port, "reply", {
      in_reply_to: rec.id,
      text: "second reply",
      claim_token: token,
    });
    assert.equal(retryReply.status, 200);
    assert.equal(retryReply.body.duplicate, true);
    const row = ctx.db.prepare("SELECT status, reply_text FROM messages WHERE id = ?").get(rec.id);
    assert.equal(row.status, "acked");
    assert.ok(row.reply_text === null || row.reply_text === "");
  } finally {
    ctx.close();
  }
});

test("lease: never-claimed record can still be acked without a token (legacy)", async () => {
  const { ctx, port } = await startServer();
  try {
    const rec = enqueueRecord(ctx);
    const res = await apiPost(port, "ack", { id: rec.id });
    assert.equal(res.status, 200);
    assert.equal(res.body.ok, true);
  } finally {
    ctx.close();
  }
});

test("lease: claim/reclaim with fake time (queue level, no sleeps)", () => {
  const home = tempHome();
  const dbPath = path.join(home, "queue.db");
  const db = openDb(dbPath);
  try {
    ensureSchema(db);
    const rec = insertRecord(db, {
      platform: "discord",
      message_id: "1577907410948071999",
      platform_message_id: "1577907410948071999",
      channel_id: CHANNEL_ID,
      server_id: GUILD_ID,
      is_dm: false,
      sender_id: OWNER_ID,
      sender_name: "jokernov",
      text: "fake time check",
      mentioned: true,
      timestamp: "2026-12-03T09:00:00.000Z",
      status: "pending",
    });
    const claimed = claimPending(db, { now: 1000 });
    assert.equal(claimed.length, 1);
    assert.equal(claimed[0].id, rec.id);
    assert.equal(claimed[0].claimed_at, 1000);
    assert.ok(claimed[0].claim_token);
    assert.equal(claimed[0].claim_generation, 1);
    // Still inside the 900s lease: nothing reclaimed.
    assert.equal(reclaimExpiredClaims(db, 1000 + 899, 900), 0);
    // Past the lease: reclaimed, token cleared, generation kept.
    assert.equal(reclaimExpiredClaims(db, 1000 + 901, 900), 1);
    const row = db.prepare("SELECT status, claimed_at, claim_token, claim_generation FROM messages WHERE id = ?").get(rec.id);
    assert.equal(row.status, "pending");
    assert.equal(row.claimed_at, null);
    assert.equal(row.claim_token, null);
    assert.equal(row.claim_generation, 1);
    // Re-claim rotates the token and bumps the generation.
    const again = claimPending(db, { now: 2000 });
    assert.equal(again.length, 1);
    assert.notEqual(again[0].claim_token, claimed[0].claim_token);
    assert.equal(again[0].claim_generation, 2);
  } finally {
    db.close();
  }
});
