#!/usr/bin/env node
/**
 * Tests for the Twelve wake hook (hooks/discord_bridge_pending.sh).
 *
 * Port of the staging test-hook.mjs checks, adapted to the repo
 * hook: the wake payload now also carries `platform` per record
 * and a `by_platform` count map.
 *
 * 20 checks against scratch queue.db files built with the sqlite3 CLI:
 *   H1  pending 0 -> silent
 *   H2  pending 3 (guild + DM + telegram row) -> wake with count 3
 *       and correct ids
 *   H3  only processing/replied -> silent
 *   H4  missing queue.db -> silent
 *   H5  corrupt queue.db -> silent
 *   H6  hook never writes (db hash/mtime unchanged, no -wal/-shm)
 *   H7  no token string anywhere in script output
 *   H8  bash -n passes
 *   H9  dry-run (HATCH_HOOK_DRY_RUN=1) pending 0 -> silent, same as live
 *   H10 dry-run pending 2 -> wake with count 2, same as live
 *   H11 wake payload carries place + platform info: records with
 *       platform / channel_id / guild_id / is_dm / sender_id /
 *       mentioned_bot, by_channel + by_platform counts,
 *       dm_count / guild_count
 *   H12 guild-only wake -> dm_count 0, guild_count = count
 *   H13 config.json queue.hook_wake_limit caps the wake (limit 2
 *       with 3 pending -> count 2); no config.json -> default 100
 *   H14 channel cooldown: a guild channel wakes once, then stays
 *       silent while the same rows are still pending
 *   H15 a NEWER pending row in the cooled channel breaks the
 *       cooldown -> wake again with every id
 *   H16 DM channels are exempt: DM pending wakes on every run
 *   H17 owner exemption: a channel holding an owner row wakes
 *       despite a fresh cooldown state; a non-owner channel with
 *       the same state stays suppressed and is named in
 *       cooldown_channels
 *   H18 dry-run writes no cooldown state and is never suppressed;
 *       the following live runs wake, then suppress
 *   H19 an expired cooldown state (old timestamp) wakes again
 *   H20 queue.hook_cooldown_secs = 0 disables the cooldown
 *   H21 snowflake round-trip: a snowflake beyond the JS safe
 *       integer (1577935859003424850) survives the actual shell
 *       hook output and Node JSON.parse with strict string
 *       equality — channel_id / guild_id / sender_id are JSON
 *       strings, never bare numbers (issue #4).
 *   H22 dry-run writes no supervisor state (no state dir, no
 *       failures file), even while the gateway is running — the
 *       old code rewrote failures on every poll and mkdir -p'd
 *       the state dir unconditionally.
 *   H23 no GATEWAY_HOME and no discord_bridge_pending.home file
 *       next to the script -> silent "not configured", never a
 *       guess at someone else's gateway path.
 *   H24 the .home file next to the script resolves the gateway
 *       home when no env is set (proven with a copied script in
 *       a temp dir, so the repo never gains a .home file).
 *   H25 dry-run never adopts a pidfile: a running server with
 *       no gateway.pid stays pidfile-less after a dry run, while
 *       a live run adopts it (positive control).
 *   H26 no HATCH_HOOK_RUNTIME at all -> the plain-printing
 *       stubs still produce exactly one terminal line, so the
 *       script can be run and tested by hand.
 *
 * Uses a minimal HATCH_HOOK_RUNTIME stub providing silent/wake/log
 * that print one parseable line each. Fake tokens only; the hook
 * takes no token at all. Run: node tests/test-hook.mjs (from the
 * repo root). Exit 0 when nothing fails; exit 1 on any failure.
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import crypto from "node:crypto";
import { spawnSync, execFileSync, spawn } from "node:child_process";
import { fileURLToPath } from "node:url";

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const HOOK = path.join(REPO, "hooks", "discord_bridge_pending.sh");
const GUILD = "1354053893012848691";
const GUILD_CHANNEL = "1354053893012848694";
const DM_CHANNEL = "1577935677788524575"; // true DM channel (guild_id null)
const TELEGRAM_CHAT = "987654321";
const OWNER = "607091249920475157";
const SENTINEL_TOKEN = "TEST-BRIDGE-TOKEN-XYZ-12345";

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

const ROOT = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-test-"));

// Minimal hook-runtime stub: silent/wake/log print one line each.
const STUB = path.join(ROOT, "hook-runtime-stub.sh");
fs.writeFileSync(
  STUB,
  [
    "#!/usr/bin/env bash",
    "silent() { printf 'HOOK_SILENT|%s|%s\\n' \"$1\" \"$2\"; }",
    "wake() { printf 'HOOK_WAKE|%s|%s\\n' \"$1\" \"$2\"; }",
    "log() { printf 'HOOK_LOG|%s|%s\\n' \"$1\" \"$2\"; }",
    "hook_state_get() { printf '{}'; }",
    "hook_state_set() { :; }",
    "",
  ].join("\n"),
  "utf-8",
);

function makeHome(tag) {
  const home = path.join(ROOT, tag);
  fs.mkdirSync(home, { recursive: true });
  return home;
}

function makeDb(home, rows) {
  // rows: [[id, platform, channel_id, guild_id|null, is_dm, sender_id, mentioned_bot, status], ...]
  const db = path.join(home, "queue.db");
  const sql = [
    "CREATE TABLE messages (id INTEGER PRIMARY KEY, platform TEXT, channel_id TEXT, guild_id TEXT, is_dm INTEGER, sender_id TEXT, mentioned_bot INTEGER, message_id TEXT, text TEXT, status TEXT);",
    ...rows.map(
      ([id, platform, channel, guild, isDm, sender, mentioned, status]) =>
        `INSERT INTO messages (id, platform, channel_id, guild_id, is_dm, sender_id, mentioned_bot, message_id, text, status) VALUES (${id}, '${platform}', '${channel}', ${guild === null ? "NULL" : `'${guild}'`}, ${isDm}, '${sender}', ${mentioned}, 'msg${id}', 'test ${id}', '${status}');`,
    ),
  ].join("\n");
  execFileSync("sqlite3", [db, sql], { encoding: "utf-8" });
  return db;
}

// Guild row helper: [id, platform, channel, status, mentioned=0]; DM row helper.
const guildRow = (id, status, mentioned = 0) => [id, "discord", GUILD_CHANNEL, GUILD, 0, OWNER, mentioned, status];
const dmRow = (id, status, mentioned = 0) => [id, "discord", DM_CHANNEL, null, 1, OWNER, mentioned, status];
const telegramRow = (id, status, mentioned = 0) => [id, "telegram", TELEGRAM_CHAT, TELEGRAM_CHAT, 0, "123456789", mentioned, status];

function runHook(home, extraEnv = {}) {
  return spawnSync("bash", [HOOK], {
    env: {
      ...process.env,
      HATCH_HOOK_RUNTIME: STUB,
      GATEWAY_HOME: home,
      BRIDGE_TOKEN: SENTINEL_TOKEN,
      ...extraEnv,
    },
    encoding: "utf-8",
  });
}

function decision(result) {
  const lines = (result.stdout || "").split("\n").filter(Boolean);
  const terminal = lines.filter((l) => l.startsWith("HOOK_SILENT|") || l.startsWith("HOOK_WAKE|"));
  if (terminal.length !== 1) return { kind: "BAD-COUNT", count: terminal.length, lines, result };
  const [kind, message, payload] = terminal[0].split("|");
  let parsed = null;
  try {
    parsed = JSON.parse(payload);
  } catch {
    parsed = null;
  }
  return { kind: kind === "HOOK_SILENT" ? "silent" : "wake", message, payload: parsed, raw: terminal[0], result };
}

function sha256(file) {
  return crypto.createHash("sha256").update(fs.readFileSync(file)).digest("hex");
}

console.log("Hook tests (26)");

// H1: pending 0 -> silent.
{
  const home = makeHome("empty");
  makeDb(home, [guildRow(1, "replied"), dmRow(2, "acked")]);
  const d = decision(runHook(home));
  check("H1 pending 0 -> silent", d.kind === "silent" && /queue empty/i.test(d.message || ""), JSON.stringify(d.raw));
}

// H2: pending 3 (guild + DM + telegram) -> wake with count 3 and correct ids.
{
  const home = makeHome("three");
  makeDb(home, [guildRow(5, "pending"), guildRow(7, "replied"), dmRow(9, "pending", 1), telegramRow(12, "pending")]);
  const d = decision(runHook(home));
  check(
    "H2 pending 3 (guild+DM+telegram) -> wake count 3 ids [5,9,12]",
    d.kind === "wake" && d.payload?.count === 3 && JSON.stringify(d.payload?.ids) === JSON.stringify([5, 9, 12]),
    JSON.stringify(d.raw),
  );
}

// H3: only processing/replied -> silent.
{
  const home = makeHome("nonpending");
  makeDb(home, [guildRow(1, "processing"), dmRow(2, "replied"), telegramRow(3, "acked")]);
  const d = decision(runHook(home));
  check("H3 only processing/replied -> silent", d.kind === "silent", JSON.stringify(d.raw));
}

// H4: missing queue.db -> silent, exit 0.
{
  const home = makeHome("missing");
  const r = runHook(home);
  const d = decision(r);
  check("H4 missing queue.db -> silent, exit 0", d.kind === "silent" && r.status === 0, `exit=${r.status} ${JSON.stringify(d.raw)}`);
}

// H5: corrupt queue.db -> silent, exit 0.
{
  const home = makeHome("corrupt");
  fs.writeFileSync(path.join(home, "queue.db"), "this is not a sqlite database at all, just garbage bytes\n".repeat(4), "utf-8");
  const r = runHook(home);
  const d = decision(r);
  check("H5 corrupt queue.db -> silent, exit 0", d.kind === "silent" && r.status === 0, `exit=${r.status} ${JSON.stringify(d.raw)}`);
}

// H6: hook never writes (hash/mtime unchanged, no -wal/-shm).
{
  const home = makeHome("nowrite");
  const db = makeDb(home, [guildRow(4, "pending"), dmRow(6, "pending")]);
  const hashBefore = sha256(db);
  const mtimeBefore = fs.statSync(db).mtimeMs;
  const filesBefore = fs.readdirSync(home).sort().join(",");
  const d1 = decision(runHook(home));
  const d2 = decision(runHook(home));
  const hashAfter = sha256(db);
  const mtimeAfter = fs.statSync(db).mtimeMs;
  const filesAfter = fs.readdirSync(home).sort().join(",");
  check(
    "H6 hook never writes (hash/mtime unchanged, no -wal/-shm, wake both runs)",
    hashBefore === hashAfter &&
      mtimeBefore === mtimeAfter &&
      filesBefore === filesAfter &&
      d1.kind === "wake" &&
      d2.kind === "wake",
    `hash ${hashBefore === hashAfter} mtime ${mtimeBefore === mtimeAfter} files ${filesBefore} -> ${filesAfter}`,
  );
}

// H7: no token string anywhere in script output.
{
  const home = makeHome("notoken");
  makeDb(home, [guildRow(8, "pending")]);
  const r = runHook(home);
  const out = `${r.stdout || ""}${r.stderr || ""}`;
  const script = fs.readFileSync(HOOK, "utf-8");
  check(
    "H7 no token string in script output (no sentinel, no 'Bot ' prefix)",
    !out.includes(SENTINEL_TOKEN) && !out.includes("Bot ") && !script.includes(SENTINEL_TOKEN) && !/Bot\s+[A-Za-z0-9._-]{10,}/.test(script),
    `stdout=${JSON.stringify(r.stdout)} stderr=${JSON.stringify(r.stderr)}`,
  );
}

// H8: bash -n passes.
{
  const r = spawnSync("bash", ["-n", HOOK], { encoding: "utf-8" });
  check("H8 bash -n passes", r.status === 0, `exit=${r.status} ${r.stderr || ""}`);
}

// H9: dry-run pending 0 -> silent, same as live.
{
  const home = makeHome("dryempty");
  makeDb(home, [guildRow(1, "replied")]);
  const live = decision(runHook(home));
  const dry = decision(runHook(home, { HATCH_HOOK_DRY_RUN: "1" }));
  check(
    "H9 dry-run pending 0 -> silent, same as live",
    live.kind === "silent" && dry.kind === "silent" && live.message === dry.message,
    `live=${JSON.stringify(live.raw)} dry=${JSON.stringify(dry.raw)}`,
  );
}

// H10: dry-run pending 2 -> wake count 2, same as live.
{
  const home = makeHome("drywake");
  makeDb(home, [guildRow(11, "pending"), dmRow(13, "pending"), guildRow(14, "acked")]);
  const live = decision(runHook(home));
  const dry = decision(runHook(home, { HATCH_HOOK_DRY_RUN: "1" }));
  check(
    "H10 dry-run pending 2 -> wake count 2, same as live",
    live.kind === "wake" &&
      dry.kind === "wake" &&
      live.payload?.count === 2 &&
      dry.payload?.count === 2 &&
      JSON.stringify(live.payload?.ids) === JSON.stringify([11, 13]) &&
      JSON.stringify(dry.payload?.ids) === JSON.stringify([11, 13]),
    `live=${JSON.stringify(live.raw)} dry=${JSON.stringify(dry.raw)}`,
  );
}

// H11: wake payload carries place + platform info (records, by_channel, by_platform, dm/guild counts).
{
  const home = makeHome("placeinfo");
  makeDb(home, [guildRow(5, "pending"), guildRow(7, "replied"), dmRow(9, "pending", 1), telegramRow(12, "pending")]);
  const d11 = decision(runHook(home));
  const recs = d11.payload?.records;
  check(
    "H11 wake payload has records + by_channel + by_platform + dm/guild counts",
    d11.kind === "wake" &&
      d11.payload?.count === 3 &&
      Array.isArray(recs) && recs.length === 3 &&
      recs[0].id === 5 && recs[0].platform === "discord" && recs[0].channel_id === GUILD_CHANNEL && recs[0].guild_id === GUILD &&
      recs[0].is_dm === 0 && recs[0].sender_id === OWNER && recs[0].mentioned_bot === 0 &&
      recs[1].id === 9 && recs[1].platform === "discord" && recs[1].channel_id === DM_CHANNEL && recs[1].guild_id === null &&
      recs[1].is_dm === 1 && recs[1].sender_id === OWNER && recs[1].mentioned_bot === 1 &&
      recs[2].id === 12 && recs[2].platform === "telegram" && recs[2].channel_id === TELEGRAM_CHAT &&
      recs[2].guild_id === TELEGRAM_CHAT && recs[2].is_dm === 0 &&
      d11.payload?.by_channel?.[GUILD_CHANNEL] === 1 &&
      d11.payload?.by_channel?.[DM_CHANNEL] === 1 &&
      d11.payload?.by_channel?.[TELEGRAM_CHAT] === 1 &&
      d11.payload?.by_platform?.discord === 2 &&
      d11.payload?.by_platform?.telegram === 1 &&
      d11.payload?.dm_count === 1 && d11.payload?.guild_count === 2,
    JSON.stringify(d11.raw),
  );
}

// H12: guild-only wake -> dm_count 0, guild_count = count.
{
  const home = makeHome("guildonly");
  makeDb(home, [guildRow(21, "pending"), guildRow(22, "pending", 1)]);
  const d12 = decision(runHook(home));
  check(
    "H12 guild-only wake dm_count 0 guild_count 2",
    d12.kind === "wake" && d12.payload?.count === 2 &&
      d12.payload?.dm_count === 0 && d12.payload?.guild_count === 2 &&
      d12.payload?.by_platform?.discord === 2 &&
      d12.payload?.records?.every((r) => r.is_dm === 0 && r.guild_id === GUILD && r.platform === "discord"),
    JSON.stringify(d12.raw),
  );
}

// H13: config.json queue.hook_wake_limit caps the wake; absent -> default 100.
{
  const home = makeHome("limitcfg");
  makeDb(home, [guildRow(31, "pending"), dmRow(32, "pending"), guildRow(33, "pending")]);
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify({ queue: { hook_wake_limit: 2 } }), "utf-8");
  const d13 = decision(runHook(home));
  const home2 = makeHome("nolimitcfg");
  makeDb(home2, [guildRow(41, "pending"), dmRow(42, "pending")]);
  const d13b = decision(runHook(home2));
  check(
    "H13 hook_wake_limit 2 caps wake at 2; no config -> default (2 pending wake)",
    d13.kind === "wake" && d13.payload?.count === 2 &&
      JSON.stringify(d13.payload?.ids) === JSON.stringify([31, 32]) &&
      d13b.kind === "wake" && d13b.payload?.count === 2,
    `limited=${JSON.stringify(d13.raw)} default=${JSON.stringify(d13b.raw)}`,
  );
}

// --- Cooldown helpers -------------------------------------------------------

function slotFor(home) {
  // The hook keys cooldown state by `cksum` of the gateway-home path.
  return execFileSync("cksum", [], { input: home, encoding: "utf-8" }).trim().split(/\s+/)[0];
}

function seedCooldown(stateRoot, home, channel, epoch, maxId) {
  const dir = path.join(stateRoot, slotFor(home));
  fs.mkdirSync(dir, { recursive: true });
  fs.writeFileSync(path.join(dir, String(channel)), `${epoch} ${maxId}\n`, "utf-8");
}

function countFiles(dir) {
  if (!fs.existsSync(dir)) return 0;
  let n = 0;
  for (const e of fs.readdirSync(dir, { withFileTypes: true })) {
    n += e.isDirectory() ? countFiles(path.join(dir, e.name)) : 1;
  }
  return n;
}

const OTHER_CHANNEL = "1354053893012848699";
const OTHER_SENDER = "123456789012345678";

// H14: guild channel wakes once, then the same pending rows are suppressed.
{
  const home = makeHome("coolbasic");
  const state = path.join(ROOT, "coolbasic-state");
  makeDb(home, [guildRow(1, "pending"), guildRow(2, "pending")]);
  const env = { TWELVE_HOOK_STATE_DIR: state };
  const d1 = decision(runHook(home, env));
  const d2 = decision(runHook(home, env));
  check(
    "H14 cooldown: second run with same pending rows -> silent (cooldown)",
    d1.kind === "wake" && d1.payload?.count === 2 &&
      d2.kind === "silent" && /cooldown/i.test(d2.message || ""),
    `first=${JSON.stringify(d1.raw)} second=${JSON.stringify(d2.raw)}`,
  );
}

// H15: a newer pending row breaks the cooldown.
{
  const home = makeHome("coolnew");
  const state = path.join(ROOT, "coolnew-state");
  const db = makeDb(home, [guildRow(1, "pending")]);
  const env = { TWELVE_HOOK_STATE_DIR: state };
  const d1 = decision(runHook(home, env));
  execFileSync("sqlite3", [db, `INSERT INTO messages (id, platform, channel_id, guild_id, is_dm, sender_id, mentioned_bot, message_id, text, status) VALUES (2, 'discord', '${GUILD_CHANNEL}', '${GUILD}', 0, '${OWNER}', 0, 'msg2', 'newer', 'pending');`]);
  const d2 = decision(runHook(home, env));
  check(
    "H15 cooldown: newer pending row wakes again with all ids",
    d1.kind === "wake" && d2.kind === "wake" &&
      JSON.stringify(d2.payload?.ids) === JSON.stringify([1, 2]),
    `first=${JSON.stringify(d1.raw)} second=${JSON.stringify(d2.raw)}`,
  );
}

// H16: DM channels are exempt from the cooldown.
{
  const home = makeHome("cooldm");
  const state = path.join(ROOT, "cooldm-state");
  makeDb(home, [dmRow(1, "pending")]);
  const env = { TWELVE_HOOK_STATE_DIR: state };
  const d1 = decision(runHook(home, env));
  const d2 = decision(runHook(home, env));
  check(
    "H16 cooldown: DM pending wakes on every run",
    d1.kind === "wake" && d2.kind === "wake" && d2.payload?.count === 1,
    `first=${JSON.stringify(d1.raw)} second=${JSON.stringify(d2.raw)}`,
  );
}

// H17: owner rows defeat the cooldown; other channels stay suppressed.
{
  const home = makeHome("coolowner");
  const state = path.join(ROOT, "coolowner-state");
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify({ owner_user_id: OWNER }), "utf-8");
  makeDb(home, [
    guildRow(1, "pending"),
    [2, "discord", OTHER_CHANNEL, GUILD, 0, OTHER_SENDER, 0, "pending"],
  ]);
  const now = Math.floor(Date.now() / 1000);
  seedCooldown(state, home, GUILD_CHANNEL, now, 9999);
  seedCooldown(state, home, OTHER_CHANNEL, now, 9999);
  const d = decision(runHook(home, { TWELVE_HOOK_STATE_DIR: state }));
  check(
    "H17 cooldown: owner channel wakes, non-owner channel suppressed + named",
    d.kind === "wake" &&
      JSON.stringify(d.payload?.ids) === JSON.stringify([1]) &&
      JSON.stringify(d.payload?.cooldown_channels) === JSON.stringify([OTHER_CHANNEL]),
    JSON.stringify(d.raw),
  );
}

// H18: dry-run writes no state and is never suppressed.
{
  const home = makeHome("cooldry");
  const state = path.join(ROOT, "cooldry-state");
  makeDb(home, [guildRow(1, "pending")]);
  const env = { TWELVE_HOOK_STATE_DIR: state };
  const dry = decision(runHook(home, { ...env, HATCH_HOOK_DRY_RUN: "1" }));
  const filesAfterDry = countFiles(state);
  const live1 = decision(runHook(home, env));
  const live2 = decision(runHook(home, env));
  check(
    "H18 cooldown: dry-run wakes + writes nothing; live wakes then suppresses",
    dry.kind === "wake" && filesAfterDry === 0 &&
      live1.kind === "wake" && live2.kind === "silent",
    `dry=${JSON.stringify(dry.raw)} files=${filesAfterDry} live1=${JSON.stringify(live1.raw)} live2=${JSON.stringify(live2.raw)}`,
  );
}

// H19: an expired cooldown state does not suppress.
{
  const home = makeHome("coolexpired");
  const state = path.join(ROOT, "coolexpired-state");
  makeDb(home, [guildRow(1, "pending")]);
  seedCooldown(state, home, GUILD_CHANNEL, Math.floor(Date.now() / 1000) - 10000, 9999);
  const d = decision(runHook(home, { TWELVE_HOOK_STATE_DIR: state }));
  check(
    "H19 cooldown: expired state -> wake",
    d.kind === "wake" && d.payload?.count === 1,
    JSON.stringify(d.raw),
  );
}

// H20: hook_cooldown_secs = 0 disables the cooldown.
{
  const home = makeHome("cooloff");
  const state = path.join(ROOT, "cooloff-state");
  makeDb(home, [guildRow(1, "pending")]);
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify({ queue: { hook_cooldown_secs: 0 } }), "utf-8");
  const env = { TWELVE_HOOK_STATE_DIR: state };
  const d1 = decision(runHook(home, env));
  const d2 = decision(runHook(home, env));
  check(
    "H20 cooldown: hook_cooldown_secs 0 -> every run wakes",
    d1.kind === "wake" && d2.kind === "wake",
    `first=${JSON.stringify(d1.raw)} second=${JSON.stringify(d2.raw)}`,
  );
}

// H21: snowflake round-trip (issue #4). 1577935859003424850 is
// beyond the JS safe integer (2^53-1): as a bare JSON number it
// would parse to 1577935859003424768. It must come back as the
// exact string through the actual shell hook output.
{
  const BIG = "1577935859003424850";
  const home = makeHome("snowflake");
  makeDb(home, [[1, "discord", BIG, BIG, 0, BIG, 0, "pending"]]);
  const r = runHook(home);
  const d = decision(r);
  const raw = d.raw || "";
  check(
    "H21 snowflake round-trip: 1577935859003424850 stays an exact string",
    d.kind === "wake" &&
      d.payload?.records?.[0]?.channel_id === BIG &&
      d.payload?.records?.[0]?.guild_id === BIG &&
      d.payload?.records?.[0]?.sender_id === BIG &&
      typeof d.payload?.records?.[0]?.channel_id === "string" &&
      // The raw shell output must quote it, never emit it bare.
      raw.includes(`"channel_id": "${BIG}"`) &&
      !raw.includes(`"channel_id": ${BIG}`) &&
      // Local record ids and counts stay numeric.
      d.payload?.records?.[0]?.id === 1 &&
      d.payload?.count === 1,
    JSON.stringify(d.raw),
  );
}

// H22: dry-run writes no supervisor state, even while the
// gateway is running. (The old code rewrote the failures file on
// every poll and mkdir -p'd the state dir unconditionally,
// contradicting the "dry run never writes state" promise.)
{
  const home = makeHome("drysupervisor");
  makeDb(home, [guildRow(1, "pending")]);
  const fakeHome = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-fakehome-"));
  const fakeGw = path.join(fakeHome, "src", "app");
  fs.mkdirSync(fakeGw, { recursive: true });
  fs.writeFileSync(path.join(fakeGw, "server.mjs"), "setInterval(() => {}, 1000);\n", "utf-8");
  const dummy = spawn("node", [path.join(fakeGw, "server.mjs")], { stdio: "ignore" });
  try {
    fs.writeFileSync(path.join(home, "gateway.pid"), String(dummy.pid), "utf-8");
    const d = decision(runHook(home, { HOME: fakeHome, HATCH_HOOK_DRY_RUN: "1" }));
    const hooksDir = path.join(fakeHome, "hooks");
    const stateDir = path.join(hooksDir, "state", "discord-gateway");
    check(
      "H22 dry-run with gateway running: no supervisor state written",
      d.kind === "wake" && !fs.existsSync(stateDir) && !fs.existsSync(hooksDir),
      `kind=${d.kind} stateDir=${fs.existsSync(stateDir)} hooksDir=${fs.existsSync(hooksDir)}`,
    );
  } finally {
    dummy.kill();
  }
}

// H23: no GATEWAY_HOME / BRIDGE_HOME and no .home file next to
// the script -> silent "not configured", never a guess at
// someone else's gateway path. The repo must not contain a
// .home file (it is per-setup state, written at setup time).
{
  const home = makeHome("nohome");
  makeDb(home, [guildRow(1, "pending")]);
  const homeFile = path.join(REPO, "hooks", "discord_bridge_pending.home");
  const env = { ...process.env, HATCH_HOOK_RUNTIME: STUB, HOME: fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-nohome-")) };
  delete env.GATEWAY_HOME;
  delete env.BRIDGE_HOME;
  const r = spawnSync("bash", [HOOK], { env, encoding: "utf-8" });
  const d = decision(r);
  check(
    "H23 no gateway home configured -> silent 'not configured', no guess",
    !fs.existsSync(homeFile) && d.kind === "silent" && /not configured/i.test(d.message || ""),
    `homeFile=${fs.existsSync(homeFile)} kind=${d.kind} msg=${d.message}`,
  );
}

// H24: the .home file next to the script resolves the gateway
// home when no env is set. Proven with a copy of the script in
// a temp dir (never in the repo), so the repo stays clean.
{
  const home = makeHome("homefile");
  makeDb(home, [guildRow(3, "pending")]);
  const scriptDir = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-script-"));
  const hookCopy = path.join(scriptDir, "discord_bridge_pending.sh");
  fs.copyFileSync(HOOK, hookCopy);
  fs.writeFileSync(path.join(scriptDir, "discord_bridge_pending.home"), `${home}\n`, "utf-8");
  const fakeHome = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-homefile-"));
  const env = { ...process.env, HATCH_HOOK_RUNTIME: STUB, HOME: fakeHome };
  delete env.GATEWAY_HOME;
  delete env.BRIDGE_HOME;
  const r = spawnSync("bash", [hookCopy], { env, encoding: "utf-8" });
  const d = decision(r);
  check(
    "H24 .home file resolves gateway home without env -> wake count 1",
    d.kind === "wake" && d.payload?.count === 1 && JSON.stringify(d.payload?.ids) === "[3]",
    JSON.stringify(d.raw),
  );
}

// H25: dry-run never adopts a pidfile. A running server with no
// gateway.pid stays pidfile-less after a dry run; a live run
// adopts it (positive control that adoption still works).
{
  const home = makeHome("adopt");
  makeDb(home, [guildRow(1, "pending")]);
  const gwDir = path.join(home, "src", "app");
  fs.mkdirSync(gwDir, { recursive: true });
  fs.writeFileSync(path.join(gwDir, "server.mjs"), "setInterval(() => {}, 1000);\n", "utf-8");
  const dummy = spawn("node", [path.join(gwDir, "server.mjs")], { stdio: "ignore" });
  const fakeHome = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-adopt-"));
  try {
    const pidFile = path.join(home, "gateway.pid");
    const dry = decision(runHook(home, { HOME: fakeHome, HATCH_HOOK_DRY_RUN: "1" }));
    const dryNoPid = !fs.existsSync(pidFile);
    const live = decision(runHook(home, { HOME: fakeHome }));
    const livePid = fs.existsSync(pidFile) && fs.readFileSync(pidFile, "utf-8").trim() === String(dummy.pid);
    check(
      "H25 dry-run does not adopt pidfile; live run does",
      dry.kind === "wake" && dryNoPid && live.kind === "wake" && livePid,
      `dry=${dry.kind} dryNoPid=${dryNoPid} live=${live.kind} livePid=${livePid}`,
    );
  } finally {
    dummy.kill();
  }
}

// H26: no HATCH_HOOK_RUNTIME at all -> the plain-printing stubs
// still produce exactly one terminal line, so the script can be
// run and tested by hand outside the hooks runtime.
{
  const home = makeHome("noruntime");
  makeDb(home, [guildRow(1, "replied")]);
  const fakeHome = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-hook-noruntime-"));
  const env = { ...process.env, HOME: fakeHome, GATEWAY_HOME: home };
  delete env.HATCH_HOOK_RUNTIME;
  const r = spawnSync("bash", [HOOK], { env, encoding: "utf-8" });
  const d = decision(r);
  check(
    "H26 no HATCH_HOOK_RUNTIME -> stub still yields exactly one silent line",
    d.kind === "silent" && r.status === 0,
    `kind=${d.kind} exit=${r.status} lines=${JSON.stringify((r.stdout || "").split("\n").filter(Boolean))}`,
  );
}

console.log(`\ntest-hook: PASS ${pass}/26  FAIL ${fail}`);
if (failures.length) console.log(`failures: ${failures.join("; ")}`);
process.exitCode = fail === 0 ? 0 : 1;
