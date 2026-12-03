/**
 * Version tests for Twelve — getVersionInfo() resolution and the
 * /status version/commit fields (Node stdlib only, node:test).
 *
 * Resolution order (see src/app/version.mjs): $TWELVE_COMMIT, then
 * commit.txt next to src/ or in the home, then `git rev-parse HEAD`.
 * A live copy has no .git, so the commit must never be required
 * for startup — missing commit is null, not an error.
 *
 * Never a real token, never the real gateway: the server test uses
 * a temp home with Discord disabled and an ephemeral port.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import { execFileSync } from "node:child_process";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { getVersionInfo } from "../src/app/version.mjs";
import { createServer } from "../src/app/server.mjs";

const REPO = path.resolve(path.dirname(new URL(import.meta.url).pathname), "..");
const BRIDGE_TOKEN = "test-bridge-token-version";
const HEX40 = /^[0-9a-f]{40}$/;

function tempHome() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "twelve-version-"));
}

function gitHead() {
  return execFileSync("git", ["rev-parse", "HEAD"], {
    cwd: REPO,
    encoding: "utf-8",
  }).trim();
}

function writeConfig(home) {
  fs.writeFileSync(
    path.join(home, "config.json"),
    JSON.stringify({
      api_port: 29303,
      bridge_token: BRIDGE_TOKEN,
      bot_id: "1577877116727590912",
      owner_user_id: "607091249920475157",
      guild_id: "1354053893012848691",
      channel_id: "1354053893012848694",
      transports: { discord: { enabled: false } },
    }),
  );
}

test("version: repo checkout reports package.json version + git HEAD", () => {
  const pkg = JSON.parse(fs.readFileSync(path.join(REPO, "package.json"), "utf-8"));
  const info = getVersionInfo(tempHome());
  assert.equal(info.version, pkg.version);
  assert.match(info.commit, HEX40);
  assert.equal(info.commit, gitHead());
});

test("version: $TWELVE_COMMIT wins over git", () => {
  const fake = "0123456789abcdef0123456789abcdef01234567";
  const saved = process.env.TWELVE_COMMIT;
  process.env.TWELVE_COMMIT = fake;
  try {
    assert.equal(getVersionInfo(tempHome()).commit, fake);
  } finally {
    if (saved === undefined) delete process.env.TWELVE_COMMIT;
    else process.env.TWELVE_COMMIT = saved;
  }
});

test("version: commit.txt in the home wins over git", () => {
  const fake = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
  const home = tempHome();
  fs.writeFileSync(path.join(home, "commit.txt"), `${fake}\n`);
  assert.equal(getVersionInfo(home).commit, fake);
});

test("version: invalid commit.txt falls through to git", () => {
  const home = tempHome();
  fs.writeFileSync(path.join(home, "commit.txt"), "not-a-commit\n");
  const info = getVersionInfo(home);
  assert.match(info.commit, HEX40);
  assert.equal(info.commit, gitHead());
});

test("version: invalid $TWELVE_COMMIT falls through to git", () => {
  const saved = process.env.TWELVE_COMMIT;
  process.env.TWELVE_COMMIT = "nope";
  try {
    const info = getVersionInfo(tempHome());
    assert.match(info.commit, HEX40);
    assert.equal(info.commit, gitHead());
  } finally {
    if (saved === undefined) delete process.env.TWELVE_COMMIT;
    else process.env.TWELVE_COMMIT = saved;
  }
});

test("version: /status exposes version and commit", async () => {
  const home = tempHome();
  writeConfig(home);
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/status`);
    assert.equal(res.status, 200);
    const status = await res.json();
    const pkg = JSON.parse(fs.readFileSync(path.join(REPO, "package.json"), "utf-8"));
    assert.equal(status.version, pkg.version);
    assert.match(status.commit, HEX40);
    assert.equal(status.commit, gitHead());
    assert.equal(ctx.versionInfo.version, pkg.version);
  } finally {
    ctx.close();
  }
});
