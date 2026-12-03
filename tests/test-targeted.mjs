#!/usr/bin/env node
/**
 * Targeted-SQL audit guards (Phase 2, item 1).
 *
 * The Phase 2 audit of the hot paths — GET /pending, POST /reply,
 * POST /ack, POST /send, GET /status in src/app/server.mjs, backed
 * by src/core/queue.mjs — found them already targeted: every queue
 * read/write goes through claimPending / getRecordById /
 * updateRecord / queueCounts / queueDbInfo or a prepared statement
 * with a WHERE clause, and the schema carries indexes for exactly
 * those access patterns (idx_messages_status_created,
 * idx_messages_channel_status, and the partial
 * idx_messages_pending_id). The full-table loadState()/saveState()
 * survive ONLY as compat shims in queue.mjs (kept for legacy
 * state-shaped callers) and inside the legacy standalone
 * gateway.mjs, which is no longer the live process.
 *
 * These checks keep that true:
 *   T1 server.mjs never imports or calls loadState/saveState
 *      (comments stripped before scanning).
 *   T2 the shims still exist in queue.mjs (compat surface kept).
 *   T3 EXPLAIN QUERY PLAN: the claim query (status='pending'
 *      ORDER BY id LIMIT) uses an index, not a table scan.
 *   T4 EXPLAIN QUERY PLAN: the wake hook's pending SELECT uses an
 *      index too.
 *   T5 behaviour: with a large terminal backlog, claimPending
 *      returns exactly the pending rows, and queueCounts /
 *      getRecordById / updateRecord stay correct.
 *
 * Run: node tests/test-targeted.mjs (from the repo root).
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  openDb,
  closeDb,
  insertRecord,
  claimPending,
  getRecordById,
  updateRecord,
  queueCounts,
  loadState,
  saveState,
} from "../src/core/queue.mjs";

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");

let pass = 0;
let fail = 0;
const failures = [];
function check(name, cond, detail = "") {
  if (cond) {
    pass++;
    console.log(`  PASS ${name}`);
  } else {
    fail++;
    failures.push(name);
    console.log(`  FAIL ${name}${detail ? ` — ${detail}` : ""}`);
  }
}

console.log("Targeted-SQL audit tests (5)");

// T1: server.mjs (comments stripped) has no loadState/saveState use.
{
  const src = fs.readFileSync(path.join(REPO, "src", "app", "server.mjs"), "utf-8");
  const code = src.replace(/\/\*[\s\S]*?\*\//g, "").replace(/^\s*\/\/.*$/gm, "");
  check(
    "T1 server.mjs never imports or calls loadState/saveState",
    !/\bloadState\b/.test(code) && !/\bsaveState\b/.test(code),
  );
}

// T2: the compat shims are still exported from queue.mjs.
check(
  "T2 queue.mjs keeps the loadState/saveState compat shims",
  typeof loadState === "function" && typeof saveState === "function",
);

// T3–T5 share one scratch DB with a realistic backlog.
const ROOT = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-targeted-"));
const db = openDb(path.join(ROOT, "queue.db"));
{
  const now = Math.floor(Date.now() / 1000);
  db.exec("BEGIN");
  for (let i = 1; i <= 1500; i++) {
    insertRecord(db, {
      platform: "discord",
      platform_message_id: `1700000000000${String(i).padStart(6, "0")}`,
      channel_id: "1354053893012848694",
      server_id: "1354053893012848691",
      is_dm: false,
      sender_id: "607091249920475157",
      sender_name: "jokernov",
      text: `backlog ${i}`,
      status: i <= 1497 ? "replied" : "pending",
      created_at: now - 10000 + i,
      timestamp: new Date((now - 10000 + i) * 1000).toISOString(),
    });
  }
  db.exec("COMMIT");

  const planOf = (sql, ...params) =>
    db.prepare(`EXPLAIN QUERY PLAN ${sql}`).all(...params).map((r) => r.detail).join(" | ");

  // T3: claim-shaped query is indexed.
  const claimPlan = planOf(
    "SELECT * FROM messages WHERE status = 'pending' ORDER BY id ASC LIMIT ?",
    100,
  );
  check(
    "T3 claim query uses an index (no full scan)",
    /USING (COVERING )?INDEX/.test(claimPlan) && !/^SCAN messages\b/.test(claimPlan),
    claimPlan,
  );

  // T4: the wake hook's SELECT shape is indexed too.
  const hookPlan = planOf(
    "SELECT id, platform, channel_id, guild_id, is_dm, sender_id, mentioned_bot FROM messages WHERE status='pending' ORDER BY id LIMIT ?",
    100,
  );
  check(
    "T4 hook pending SELECT uses an index (no full scan)",
    /USING (COVERING )?INDEX/.test(hookPlan) && !/^SCAN messages\b/.test(hookPlan),
    hookPlan,
  );

  // T5: behaviour over the backlog.
  const counts = queueCounts(db);
  const claimed = claimPending(db, { limit: 100 });
  const one = getRecordById(db, claimed[0].id);
  const updated = updateRecord(db, { ...one, status: "acked", acked_at: now });
  check(
    "T5 claim/counts/lookup/update stay exact over a 1500-row backlog",
    counts.total === 1500 &&
      counts.pending === 3 &&
      claimed.length === 3 &&
      claimed.every((r) => r.status === "processing") &&
      one.id === claimed[0].id &&
      updated.status === "acked",
    JSON.stringify({ counts, claimed: claimed.length }),
  );
}
closeDb(db);

console.log(`\ntest-targeted: PASS ${pass}/5  FAIL ${fail}`);
if (failures.length) console.log(`failures: ${failures.join("; ")}`);
process.exitCode = fail === 0 ? 0 : 1;
