#!/usr/bin/env node
/**
 * Tests for scripts/install-token.sh.
 *
 * The script verifies a Discord bot token against the bot_id in
 * <gateway-home>/config.json (the token's first segment is the
 * base64 of the bot id) — no bot id is ever hardcoded in it.
 * Fake bot id 123456789012345678 -> first segment
 * "MTIzNDU2Nzg5MDEyMzQ1Njc4". Fake tokens only; nothing here is
 * a real token. Run: node tests/test-install-token.mjs (from the
 * repo root). Exit 0 when nothing fails; exit 1 on any failure.
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SCRIPT = path.join(REPO, "scripts", "install-token.sh");
const FAKE_BOT_ID = "123456789012345678";
const FAKE_FIRST = "MTIzNDU2Nzg5MDEyMzQ1Njc4"; // base64("123456789012345678")
const FAKE_TOKEN = `${FAKE_FIRST}.abcdef.ghijkl`;

let pass = 0;
let fail = 0;
const failures = [];
function check(name, ok, detail = "") {
  if (ok) {
    pass += 1;
    console.log(`  PASS ${name}`);
  } else {
    fail += 1;
    failures.push(name);
    console.log(`  FAIL ${name}${detail ? ` — ${detail}` : ""}`);
  }
}

function cleanEnv(extra = {}) {
  const env = { ...process.env, ...extra };
  delete env.GATEWAY_HOME;
  delete env.BRIDGE_HOME;
  return env;
}

function makeHome(withConfig = true) {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-install-token-"));
  if (withConfig) {
    fs.writeFileSync(path.join(home, "config.json"), JSON.stringify({ bot_id: FAKE_BOT_ID }), "utf-8");
  }
  return home;
}

function writeTokenFile(dir, content) {
  const f = path.join(dir, "token.txt");
  fs.writeFileSync(f, content, "utf-8");
  return f;
}

function run(args, env) {
  return spawnSync("bash", [SCRIPT, ...args], { env: cleanEnv(env), encoding: "utf-8" });
}

console.log("Install-token tests (7)");

// 1. Installs a matching token: bot_token.txt mode 600, source deleted.
{
  const home = makeHome();
  const src = writeTokenFile(home, `${FAKE_TOKEN}\n`);
  const r = run([src, home]);
  const dest = path.join(home, "bot_token.txt");
  check(
    "1 matching token installs (mode 600, content kept, source deleted)",
    r.status === 0 &&
      fs.existsSync(dest) &&
      (fs.statSync(dest).mode & 0o777) === 0o600 &&
      fs.readFileSync(dest, "utf-8") === FAKE_TOKEN &&
      !fs.existsSync(src),
    `exit=${r.status} stderr=${r.stderr}`,
  );
}

// 2. A token for a different bot id is rejected; source kept.
{
  const home = makeHome();
  const other = "MTU3Nzg3NzExNjcyNzU5MDkxMg.abcdef.ghijkl"; // another bot's first segment
  const src = writeTokenFile(home, `${other}\n`);
  const r = run([src, home]);
  check(
    "2 token for another bot id is rejected, source kept",
    r.status === 1 &&
      /does not match the bot_id/.test(r.stderr) &&
      !fs.existsSync(path.join(home, "bot_token.txt")) &&
      fs.existsSync(src),
    `exit=${r.status} stderr=${r.stderr}`,
  );
}

// 3. Multi-line token file is rejected.
{
  const home = makeHome();
  const src = writeTokenFile(home, `${FAKE_TOKEN}\nsecond line\n`);
  const r = run([src, home]);
  check(
    "3 multi-line token file is rejected",
    r.status === 1 && /exactly one non-empty line/.test(r.stderr),
    `exit=${r.status} stderr=${r.stderr}`,
  );
}

// 4. No gateway home (no arg, no env) -> exit 2, refuses to guess.
{
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-install-token-"));
  const src = writeTokenFile(dir, `${FAKE_TOKEN}\n`);
  const r = run([src]);
  check(
    "4 no gateway home -> exit 2, refuses to guess",
    r.status === 2 && /gateway home not given/.test(r.stderr),
    `exit=${r.status} stderr=${r.stderr}`,
  );
}

// 5. No config.json: structural check installs a well-formed token
// (with a warning), rejects garbage.
{
  const home = makeHome(false);
  const src = writeTokenFile(home, `${FAKE_TOKEN}\n`);
  const r = run([src, home]);
  check(
    "5a no config.json: well-formed token installs on structural check",
    r.status === 0 && /no bot_id in .* to verify/.test(r.stderr) && fs.existsSync(path.join(home, "bot_token.txt")),
    `exit=${r.status} stderr=${r.stderr}`,
  );
  const home2 = makeHome(false);
  const bad = writeTokenFile(home2, "not-a-token\n");
  const r2 = run([bad, home2]);
  check(
    "5b no config.json: garbage token is rejected",
    r2.status === 1 && /does not look like a Discord bot token/.test(r2.stderr),
    `exit=${r2.status} stderr=${r2.stderr}`,
  );
}

// 6. A leading "Bot " prefix is stripped on install.
{
  const home = makeHome();
  const src = writeTokenFile(home, `Bot ${FAKE_TOKEN}\n`);
  const r = run([src, home]);
  const dest = path.join(home, "bot_token.txt");
  check(
    "6 leading 'Bot ' prefix is stripped on install",
    r.status === 0 && fs.existsSync(dest) && fs.readFileSync(dest, "utf-8") === FAKE_TOKEN,
    `exit=${r.status} stderr=${r.stderr}`,
  );
}

// 7. The script never hardcodes a bot id: no MTU3 anywhere in it.
{
  const script = fs.readFileSync(SCRIPT, "utf-8");
  check(
    "7 no hardcoded bot id in the script (no MTU3)",
    !script.includes("MTU3") && !script.includes("Twelve's bot id"),
    "script still mentions a specific bot",
  );
}

console.log(`\ntest-install-token: PASS ${pass}/7  FAIL ${fail}`);
if (failures.length) console.log(`failures: ${failures.join("; ")}`);
process.exitCode = fail === 0 ? 0 : 1;
