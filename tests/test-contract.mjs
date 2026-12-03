// test-contract.mjs — hook / queue schema contract.
//
// The wake hook (hooks/discord_bridge_pending.sh) reads the queue
// with a raw sqlite3 SELECT. If the core queue schema ever drops
// or renames a column the hook reads (as happened with the missing
// `platform` column on the live Gateway DB), the hook silently
// stops waking anyone. This test parses the SELECT the hook
// actually runs and asserts every column it touches exists in the
// real schema built by src/core/queue.mjs (openDb on a temp DB).
// A SELECT that cannot be parsed is a FAIL, never a pass.
// Run: node tests/test-contract.mjs (from the repo root).
// Scratch temp dirs only, no network.
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

const q = await import("../src/core/queue.mjs");

const REPO = path.join(path.dirname(fileURLToPath(import.meta.url)), "..");
const HOOK = path.join(REPO, "hooks", "discord_bridge_pending.sh");
const home = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-contract-"));
const dbPath = path.join(home, "queue.db");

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

// 1. The hook script exists and contains exactly one SELECT from
// messages, ending at its semicolon. (More than one, or none,
// means the parser below may be looking at the wrong query — fail
// instead of guessing. The statement is parsed from the SELECT
// itself, not from the whole file: the header comment also
// contains the word "where".)
const hook = fs.readFileSync(HOOK, "utf-8");
const selects = [
  ...hook.matchAll(/SELECT\s+([\s\S]*?)\s+FROM\s+messages\s+([\s\S]*?);/gi),
];
check(
  "1 hook has exactly one SELECT from messages",
  selects.length === 1,
  `found ${selects.length}`,
);

// 2. The SELECT column list parses into plain identifiers.
let selectCols = [];
let whereCols = [];
if (selects.length === 1) {
  selectCols = selects[0][1]
    .split(",")
    .map((c) => c.trim().toLowerCase())
    .filter(Boolean);
  const okCols =
    selectCols.length > 0 &&
    selectCols.every((c) => /^[a-z][a-z0-9_]*$/.test(c));
  check(
    "2 SELECT columns parse to plain identifiers",
    okCols,
    JSON.stringify(selectCols),
  );
  // Columns the WHERE clause filters on (identifiers before `=`),
  // taken from the statement tail, not the whole file.
  const whereMatch = selects[0][2].match(/WHERE\s+([\s\S]*?)(?:ORDER\s+BY|$)/i);
  if (whereMatch) {
    whereCols = [...whereMatch[1].matchAll(/([a-z][a-z0-9_]*)\s*=/gi)].map((m) =>
      m[1].toLowerCase(),
    );
  }
  check(
    "3 WHERE clause yields at least one filter column",
    whereCols.length > 0,
    JSON.stringify(whereCols),
  );
} else {
  check("2 SELECT columns parse to plain identifiers", false, "no SELECT to parse");
  check("3 WHERE clause yields at least one filter column", false, "no SELECT to parse");
}

// 4. Every column the hook touches exists in the real queue schema.
const db = q.openDb(dbPath);
const schemaCols = new Set(
  db.prepare("PRAGMA table_info(messages)").all().map((r) => r.name),
);
const touched = [...new Set([...selectCols, ...whereCols])];
const missing = touched.filter((c) => !schemaCols.has(c));
check(
  "4 all hook-touched columns exist in the queue schema",
  touched.length > 0 && missing.length === 0,
  `touched=${JSON.stringify(touched)} missing=${JSON.stringify(missing)}`,
);

// 5. The platform column specifically exists (the regression that
// motivated this contract: the live DB once lacked it).
check(
  "5 platform column exists (prior regression)",
  schemaCols.has("platform"),
  `schema=${JSON.stringify([...schemaCols].sort())}`,
);

// 6. Wake payload emits platform-native ids as JSON strings
// (issue #4): the record fragment must quote channel_id,
// guild_id and sender_id, and cooldown_channels must be a quoted
// array — a bare number would round snowflakes on JSON.parse.
// Local record ids (`"id": $id`) stay numeric.
const frag = hook.match(/row_frags\+=\(\"\{[^"]*channel_id[^"]*\"\)/)?.[0] ?? "";
check(
  "6 wake payload quotes channel_id/guild_id/sender_id as strings",
  hook.includes('\\"channel_id\\": \\"$channel\\"') &&
    hook.includes('guild_json="\\"$guild\\""') &&
    hook.includes('\\"sender_id\\": \\"$sender\\"') &&
    hook.includes('cooled_arr="$cooled_arr\\"$c\\""'),
  `frag=${JSON.stringify(frag)}`,
);

q.closeDb(db);

console.log(`\ntest-contract: ${pass}/6 PASS, ${fail} FAIL`);
process.exit(fail ? 1 : 0);
