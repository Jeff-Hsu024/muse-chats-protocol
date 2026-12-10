// test-sqlite.mjs — port of the staging test-sqlite.mjs checks that
// apply to src/core/queue.mjs, plus the new record API
// (insertRecord / claimPending / getRecordById / updateRecord).
// The staging CLI flags (--compact / --compact-dry-run) do not exist
// in this repo: dry-run / real compact are exercised through
// compactQueue({ db, dryRun }) directly. Config is passed via
// compactQueue({ db, config }) instead of a config.json on disk.
// Run: node tests/test-sqlite.mjs  (from the repo root)
// Scratch temp dirs only, fake tokens only, no network.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

const BOT_ID = "1577877116727590912";
const OWNER = "607091249920475157";
const GUILD = "1354053893012848691";
const CHANNEL = "1354053893012848694";

const home = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-sqlite-"));
const dbPath = path.join(home, "queue.db");
// Self-contained migration fixture (records 1-5), written into the
// temp home as state.json. It used to be copied from a hard-coded
// path on the author's machine (gateway-staging/state.json), which
// does not exist anywhere else and made this test always fail.
// The fixture satisfies every migration assertion below: ids 1-5,
// statuses acked/replied/replied/replied/replied, record 2 with
// claimed/replied times and reply text, a last_message_id, and one
// recent send fingerprint.
const T0 = 1764500000; // fixed epoch base, so times are deterministic
const originalState = {
  bot_username: "Ruler",
  bot_id: BOT_ID,
  next_id: 6,
  last_message_id: "157790000000000005",
  queue: [
    {
      id: 1, message_id: "157790000000000001", channel_id: CHANNEL, guild_id: GUILD,
      is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "first message",
      mentioned_bot: false, status: "acked", acked_at: T0 + 10,
      created_at: T0, updated_at: T0 + 10,
    },
    {
      id: 2, message_id: "157790000000000002", channel_id: CHANNEL, guild_id: GUILD,
      is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "second message",
      mentioned_bot: false, status: "replied", claimed_at: T0 + 20, replied_at: T0 + 30,
      reply_text: "got it", created_at: T0 + 15, updated_at: T0 + 30,
    },
    {
      id: 3, message_id: "157790000000000003", channel_id: CHANNEL, guild_id: GUILD,
      is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "third message",
      mentioned_bot: false, status: "replied", claimed_at: T0 + 40, replied_at: T0 + 50,
      reply_text: "noted", created_at: T0 + 35, updated_at: T0 + 50,
    },
    {
      id: 4, message_id: "157790000000000004", channel_id: CHANNEL, guild_id: GUILD,
      is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "fourth message",
      mentioned_bot: false, status: "replied", claimed_at: T0 + 60, replied_at: T0 + 70,
      reply_text: "ok", created_at: T0 + 55, updated_at: T0 + 70,
    },
    {
      id: 5, message_id: "157790000000000005", channel_id: CHANNEL, guild_id: GUILD,
      is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "fifth message",
      mentioned_bot: false, status: "replied", claimed_at: T0 + 80, replied_at: T0 + 90,
      reply_text: "done", created_at: T0 + 75, updated_at: T0 + 90,
    },
  ],
  recent_sends: [
    { fp: "fixture-fp-1", channel_id: CHANNEL, record_id: 2, at: T0 + 30 },
  ],
};
fs.writeFileSync(
  path.join(home, "state.json"),
  JSON.stringify(originalState, null, 1),
  "utf-8",
);

const q = await import("../src/core/queue.mjs");

let pass = 0;
let fail = 0;
function check(name, ok, detail = "") {
  if (ok) {
    pass += 1;
    console.log(`PASS ${name}`);
  } else {
    fail += 1;
    console.log(`FAIL ${name} ${detail}`);
  }
}
const now = Math.floor(Date.now() / 1000);

// Open triggers the first-start migration from state.json.
const db = q.openDb(dbPath);

// 1-3. Migration preserves ids/statuses/times.
const st = q.loadState(db);
check(
  "1 migration preserves ids 1-5",
  st.queue.map((r) => r.id).join(",") === "1,2,3,4,5",
  `got ${st.queue.map((r) => r.id).join(",")}`,
);
check(
  "2 migration preserves statuses",
  st.queue.map((r) => r.status).join(",") === "acked,replied,replied,replied,replied",
  `got ${st.queue.map((r) => r.status).join(",")}`,
);
const rec2 = st.queue.find((r) => r.id === 2);
const orig2 = originalState.queue.find((r) => r.id === 2);
check(
  "3 migration preserves claimed/replied times",
  rec2.claimed_at === orig2.claimed_at &&
    rec2.replied_at === orig2.replied_at &&
    rec2.reply_text === orig2.reply_text,
  JSON.stringify({ claimed_at: rec2.claimed_at, replied_at: rec2.replied_at }),
);

// 4. state.json renamed to state.json.migrated-*, original gone.
const migrated = fs.readdirSync(home).filter((f) => f.startsWith("state.json.migrated-"));
check(
  "4 state.json renamed, not deleted",
  migrated.length === 1 && !fs.existsSync(path.join(home, "state.json")),
  `found: ${migrated.join(",")}`,
);

// 5. WAL mode.
const journal = db.prepare("PRAGMA journal_mode").get()?.journal_mode;
check("5 WAL mode", journal === "wal", `got ${journal}`);

// 6. Unique message_id enforced.
let uniqueOk = false;
try {
  q.insertRecord(db, {
    id: 999,
    channel_id: CHANNEL,
    message_id: st.queue[0].message_id,
    status: "pending",
  });
} catch {
  uniqueOk = true;
}
check("6 unique message_id", uniqueOk, "duplicate insert did not throw");

// 7. loadState shim round-trip preserves the queue.
const before = q.loadState(db);
q.saveState(before, db);
const after = q.loadState(db);
check(
  "7 loadState/saveState round-trip",
  after.queue.length === before.queue.length &&
    after.queue.map((r) => r.id).join(",") === before.queue.map((r) => r.id).join(",") &&
    after.next_id === before.next_id &&
    after.recent_sends.some((s) => s.fp === originalState.recent_sends[0].fp),
  `before=${before.queue.length} after=${after.queue.length} sends=${JSON.stringify(after.recent_sends)}`,
);

// Helpers to seed rows directly.
const insertRow = (rec) => {
  const row = q.recordToRow(rec);
  const cols = Object.keys(row).map((k) => k.slice(1));
  db.prepare(
    `INSERT OR REPLACE INTO messages (${cols.join(", ")}) VALUES (${cols.map((c) => "$" + c).join(", ")})`,
  ).run(row);
};
const OLD = now - 8 * 24 * 3600; // 8 days ago

// 8. Compact deletes terminal messages older than 7 days.
insertRow({
  id: 200, channel_id: CHANNEL, message_id: "940000000000000200", guild_id: GUILD,
  is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "old terminal",
  mentioned_bot: false, status: "replied", replied_at: OLD, created_at: OLD, updated_at: OLD,
});
let c = q.compactQueue({ db });
check(
  "8 compact deletes 8-day-old terminal",
  c.deleted_messages >= 1 && q.loadState(db).queue.every((r) => r.id !== 200),
  JSON.stringify(c),
);

// 9. Compact caps terminal records at 1000.
for (let i = 0; i < 1005; i++) {
  insertRow({
    id: 1000 + i, channel_id: CHANNEL, message_id: `94000000000000${3000 + i}`,
    guild_id: GUILD, is_dm: false, sender_id: OWNER, sender_name: "jokernov",
    text: `bulk ${i}`, mentioned_bot: false, status: "acked",
    acked_at: now, created_at: now, updated_at: now,
  });
}
c = q.compactQueue({ db });
const terminalAfter = q.loadState(db).queue.filter((r) => r.status === "replied" || r.status === "acked").length;
check(
  "9 compact caps terminal at 1000",
  terminalAfter === 1000,
  `terminal=${terminalAfter} deleted=${c.deleted_messages}`,
);

// 10. Sends older than 600s are pruned.
db.prepare("INSERT OR REPLACE INTO sends(fp, channel_id, record_id, at) VALUES('oldfp', ?, NULL, ?)").run(CHANNEL, now - 700);
db.prepare("INSERT OR REPLACE INTO sends(fp, channel_id, record_id, at) VALUES('newfp', ?, NULL, ?)").run(CHANNEL, now);
c = q.compactQueue({ db });
const sendsLeft = db.prepare("SELECT fp FROM sends").all().map((r) => r.fp);
check(
  "10 sends prune (old gone, new kept)",
  c.deleted_sends >= 1 && !sendsLeft.includes("oldfp") && sendsLeft.includes("newfp"),
  JSON.stringify({ c, sendsLeft }),
);

// 11. Pending (even 8 days old) is NEVER deleted.
insertRow({
  id: 300, channel_id: CHANNEL, message_id: "940000000000000300", guild_id: GUILD,
  is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "old pending",
  mentioned_bot: false, status: "pending", created_at: OLD, updated_at: OLD,
});
c = q.compactQueue({ db });
check(
  "11 pending never deleted",
  q.loadState(db).queue.some((r) => r.id === 300),
  JSON.stringify(c),
);

// 12. compactQueue({ dryRun: true }) changes nothing.
insertRow({
  id: 301, channel_id: CHANNEL, message_id: "940000000000000301", guild_id: GUILD,
  is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "dry old",
  mentioned_bot: false, status: "acked", acked_at: OLD, created_at: OLD, updated_at: OLD,
});
const countBefore = q.loadState(db).queue.length;
const dry = q.compactQueue({ db, dryRun: true });
const countAfter = q.loadState(db).queue.length;
check(
  "12 compact dry-run changes nothing",
  dry.dry_run === true &&
    dry.deleted_messages >= 1 &&
    countAfter === countBefore &&
    q.loadState(db).queue.some((r) => r.id === 301),
  `dry=${JSON.stringify(dry)} counts=${countBefore}/${countAfter}`,
);

// 13. Real compact deletes as expected.
const comp = q.compactQueue({ db });
check(
  "13 compact deletes as expected",
  comp.dry_run === false &&
    comp.deleted_messages >= 1 &&
    !q.loadState(db).queue.some((r) => r.id === 301),
  JSON.stringify(comp),
);

// 14. queueDbInfo reports the live DB.
const info = q.queueDbInfo(db);
check(
  "14 queueDbInfo present + counts",
  info.present === true &&
    info.wal_mode === true &&
    info.messages_total === q.loadState(db).queue.length &&
    info.path.endsWith("queue.db"),
  JSON.stringify(info),
);

// 15. last_message_id preserved; fresh sends survive compaction.
const st2 = q.loadState(db);
check(
  "15 last_message_id preserved + fresh send kept",
  st2.last_message_id === originalState.last_message_id &&
    st2.recent_sends.some((s) => s.fp === "newfp"),
  JSON.stringify({ last: st2.last_message_id, sends: st2.recent_sends }),
);

// 16. loadQueueConfig: defaults, clamping, invalid fallback; loadWakeConfig floor 5.
{
  const dflt = {
    terminal_retention_days: 7, terminal_cap: 1000, sends_retention_secs: 600,
    full_vacuum_deleted_threshold: 100, full_vacuum_size_mb: 10,
    hook_wake_limit: 100, hook_cooldown_secs: 120, archive_retention_days: 0,
    claim_lease_seconds: 900, lease_recovery_interval_secs: 60,
  };
  const eq = (a, b) => JSON.stringify(a) === JSON.stringify(b);
  const clamped = q.loadQueueConfig({
    queue: {
      terminal_cap: 2, terminal_retention_days: 0, sends_retention_secs: 70000,
      full_vacuum_size_mb: 0, hook_wake_limit: 0, hook_cooldown_secs: 4000,
      archive_retention_days: -1,
      claim_lease_seconds: 0, lease_recovery_interval_secs: 4000,
    },
  });
  const invalid = q.loadQueueConfig({
    queue: { terminal_cap: "abc", terminal_retention_days: "x", hook_wake_limit: null, hook_cooldown_secs: "x" },
  });
  check(
    "16 loadQueueConfig defaults/clamp/fallback + loadWakeConfig floor",
    eq(q.loadQueueConfig({}), dflt) &&
      eq(q.loadQueueConfig({ queue: "nope" }), dflt) &&
      clamped.terminal_cap === 2 &&
      clamped.terminal_retention_days === 0 &&
      clamped.sends_retention_secs === 70000 &&
      clamped.full_vacuum_size_mb === 1 &&
      clamped.hook_wake_limit === 1 &&
      clamped.hook_cooldown_secs === 3600 &&
      clamped.archive_retention_days === 0 &&
      clamped.claim_lease_seconds === 1 &&
      clamped.lease_recovery_interval_secs === 3600 &&
      invalid.terminal_cap === 1000 &&
      invalid.terminal_retention_days === 7 &&
      invalid.hook_wake_limit === 100 &&
      invalid.hook_cooldown_secs === 120 &&
      invalid.claim_lease_seconds === 900 &&
      invalid.lease_recovery_interval_secs === 60 &&
      q.loadWakeConfig({}).poll_interval_secs === 5 &&
      q.loadWakeConfig({ wake: { poll_interval_secs: 1 } }).poll_interval_secs === 5 &&
      q.loadWakeConfig({ wake: { poll_interval_secs: 30 } }).poll_interval_secs === 30 &&
      q.loadWakeConfig({ wake: { poll_interval_secs: "x" } }).poll_interval_secs === 5 &&
      q.loadWakeConfig({ wake: { poll_interval_secs: 99999 } }).poll_interval_secs === 3600,
    JSON.stringify({ clamped, invalid }),
  );
}

// 17. compact honours a config passed in opts (cap 2; retention 0
// deletes an explicitly old row). Retention 0 + same-second
// timestamps is timing-dependent (updated_at == cutoff is not <
// cutoff), so retention 0 is tested with an explicitly old row.
{
  const c17 = q.compactQueue({ db, config: { queue: { terminal_cap: 2, terminal_retention_days: 7 } } });
  const terminal17 = db.prepare("SELECT COUNT(*) AS n FROM messages WHERE status IN ('replied','acked')").get()?.n ?? -1;
  const capOk =
    c17.queue_config?.terminal_cap === 2 &&
    c17.queue_config?.terminal_retention_days === 7 &&
    terminal17 === 2 &&
    q.loadState(db).queue.some((r) => r.id === 300);
  insertRow({
    id: 400, channel_id: CHANNEL, message_id: "940000000000000400", guild_id: GUILD,
    is_dm: false, sender_id: OWNER, sender_name: "jokernov", text: "retention-0 victim",
    mentioned_bot: false, status: "acked", acked_at: now - 5, created_at: now - 5, updated_at: now - 5,
  });
  const c17b = q.compactQueue({ db, config: { queue: { terminal_cap: 1000, terminal_retention_days: 0 } } });
  const retentionOk =
    c17b.queue_config?.terminal_retention_days === 0 &&
    !q.loadState(db).queue.some((r) => r.id === 400);
  check(
    "17 compact honours opts config (cap 2; retention 0 deletes old)",
    capOk && retentionOk,
    JSON.stringify({ c: c17, terminal17, c17b }),
  );
}

// 18. No config passed -> compact uses defaults.
{
  const c18 = q.compactQueue({ db });
  check(
    "18 no config -> defaults in compact",
    c18?.queue_config?.terminal_cap === 1000 &&
      c18?.queue_config?.terminal_retention_days === 7 &&
      c18?.queue_config?.hook_wake_limit === 100 &&
      c18?.queue_config?.archive_retention_days === 0,
    JSON.stringify(c18),
  );
}

// 19. Corrupt/invalid config values fall back / clamp.
{
  const qc19 = q.loadQueueConfig({
    queue: {
      terminal_cap: "abc", terminal_retention_days: -5,
      full_vacuum_size_mb: 99999, hook_wake_limit: "x",
    },
  });
  check(
    "19 corrupt/invalid config values fall back / clamp",
    qc19.terminal_cap === 1000 &&
      qc19.terminal_retention_days === 0 &&
      qc19.full_vacuum_size_mb === 1024 &&
      qc19.hook_wake_limit === 100,
    JSON.stringify(qc19),
  );
}

// 20. Partial index for the hook query exists after openDb.
{
  const idx = db
    .prepare("SELECT name FROM sqlite_master WHERE type = 'index' AND name = 'idx_messages_pending_id'")
    .get();
  check(
    "20 partial index idx_messages_pending_id exists",
    idx?.name === "idx_messages_pending_id",
    JSON.stringify({ idx }),
  );
}

// 21. queueCounts() matches direct COUNT queries.
{
  const counts = q.queueCounts(db);
  const n = (sql) => db.prepare(sql).get()?.n ?? -1;
  check(
    "21 queueCounts matches COUNT(*)",
    counts.total === n("SELECT COUNT(*) AS n FROM messages") &&
      counts.pending === n("SELECT COUNT(*) AS n FROM messages WHERE status = 'pending'") &&
      counts.processing === n("SELECT COUNT(*) AS n FROM messages WHERE status = 'processing'") &&
      counts.dm_total === n("SELECT COUNT(*) AS n FROM messages WHERE is_dm = 1") &&
      counts.dm_pending === n("SELECT COUNT(*) AS n FROM messages WHERE is_dm = 1 AND status = 'pending'") &&
      counts.guild_pending === n("SELECT COUNT(*) AS n FROM messages WHERE is_dm = 0 AND status = 'pending'"),
    JSON.stringify(counts),
  );
}

// 22. insertRecord / getRecordById round-trip; platform defaults to 'discord'.
let inserted = null;
{
  inserted = q.insertRecord(db, {
    platform_message_id: "940000000000000500",
    channel_id: CHANNEL,
    guild_id: GUILD,
    is_dm: false,
    sender_id: OWNER,
    sender_name: "jokernov",
    text: "new record",
    mentioned: false,
    status: "pending",
  });
  const fetched = q.getRecordById(db, inserted.id);
  check(
    "22 insertRecord/getRecordById + platform default",
    typeof inserted.id === "number" &&
      fetched !== null &&
      fetched.message_id === "940000000000000500" &&
      fetched.platform === "discord" &&
      fetched.status === "pending" &&
      Array.isArray(fetched.attachments) &&
      fetched.attachments.length === 0,
    JSON.stringify({ inserted, fetched }),
  );
}

// 23. claimPending claims only pending rows; updateRecord persists.
{
  const claimed = q.claimPending(db, { limit: 10 });
  const claimedIds = claimed.map((r) => r.id);
  const again = q.claimPending(db, { limit: 10 });
  const updated = q.updateRecord(db, {
    ...q.getRecordById(db, inserted.id),
    status: "replied",
    replied_at: now,
    reply_text: "got it",
  });
  const counts = q.queueCounts(db);
  check(
    "23 claimPending + updateRecord",
    claimedIds.includes(inserted.id) &&
      claimed.every((r) => r.status === "processing" && typeof r.claimed_at === "number") &&
      !again.some((r) => r.id === inserted.id) &&
      updated.status === "replied" &&
      updated.reply_text === "got it" &&
      counts.processing === claimed.length - 1,
    JSON.stringify({ claimedIds, againIds: again.map((r) => r.id), updated, counts }),
  );
}

// 24. openDb caches per path; closeDb drops the cache.
{
  const same = q.openDb(dbPath);
  q.closeDb(db);
  const reopened = q.openDb(dbPath);
  const countsOk = q.queueCounts(reopened).total === q.loadState(reopened).queue.length;
  check(
    "24 openDb caches, closeDb re-opens",
    same === db && reopened !== db && countsOk,
    JSON.stringify({ sameIsDb: same === db, countsOk }),
  );
  q.closeDb(reopened);
}

// 25. openDb normalizes the path: two spellings of the same file
// (a ".." segment, a relative path) return ONE handle, never two.
// And resolveDbPath() is absolute and home-based: with
// GATEWAY_HOME set the default is <gateway-home>/queue.db, not
// a CWD-relative "./queue.db".
{
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-queue-norm-"));
  const sub = path.join(dir, "sub");
  fs.mkdirSync(sub, { recursive: true });
  const a = q.openDb(path.join(dir, "queue.db"), { migrate: false });
  const b = q.openDb(path.join(sub, "..", "queue.db"), { migrate: false });
  const sameHandle = a === b;
  q.closeDb(a);

  const saved = {};
  for (const k of ["TWELVE_DB_PATH", "GATEWAY_DB_PATH", "TWELVE_HOME", "GATEWAY_HOME"]) {
    saved[k] = process.env[k];
    delete process.env[k];
  }
  const defaultNoEnv = q.resolveDbPath();
  const defaultIsCwd = defaultNoEnv === path.resolve(process.cwd(), "queue.db");
  process.env.GATEWAY_HOME = dir;
  const defaultWithHome = q.resolveDbPath();
  const defaultIsHome = defaultWithHome === path.join(dir, "queue.db");
  for (const k of ["TWELVE_DB_PATH", "GATEWAY_DB_PATH", "TWELVE_HOME", "GATEWAY_HOME"]) {
    if (saved[k] === undefined) delete process.env[k];
    else process.env[k] = saved[k];
  }
  check(
    "25 openDb normalizes path spellings; resolveDbPath default is absolute + home-based",
    sameHandle && path.isAbsolute(defaultNoEnv) && defaultIsCwd && defaultIsHome,
    JSON.stringify({ sameHandle, defaultNoEnv, defaultWithHome }),
  );
  fs.rmSync(dir, { recursive: true, force: true });
}

console.log(`\ntest-sqlite: ${pass}/25 PASS, ${fail} FAIL (home=${home})`);
process.exit(fail ? 1 : 0);
