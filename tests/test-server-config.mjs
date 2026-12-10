#!/usr/bin/env node
/**
 * Tests for fresh-setup server behaviour (src/app/server.mjs):
 * config ids fail fast, and /send cannot be tricked into reading
 * files outside the gateway home through a symlink.
 *
 * Uses the memory transport only — no Discord, no network beyond
 * localhost HTTP. Run: node tests/test-server-config.mjs (from the
 * repo root). Exit 0 when nothing fails; exit 1 on any failure.
 */

import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";
import { fileURLToPath } from "node:url";

import { createServer } from "../src/app/server.mjs";

const BOT_ID = "123456789012345678";
const OWNER_ID = "987654321098765432";
const GUILD_ID = "111222333444555666";
const CHANNEL_ID = "777888999000111222";
const BRIDGE = "test-bridge-token";

function tempHome() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "twelve-server-config-"));
}

function writeConfig(home, overrides = {}) {
  const config = {
    api_port: 0,
    bridge_token: BRIDGE,
    bot_id: BOT_ID,
    owner_user_id: OWNER_ID,
    guild_id: GUILD_ID,
    channel_id: CHANNEL_ID,
    authorized_ids: [OWNER_ID],
    identity: { name: "TestBot" },
    transports: { memory: { enabled: true } },
    ...overrides,
  };
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify(config), "utf-8");
  return config;
}

async function startServer(home, config) {
  const ctx = await createServer({ home, config });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  return { ctx, port: ctx.httpServer.address().port };
}

test("server config: a leftover placeholder bot_id fails fast at startup", async () => {
  const home = tempHome();
  const config = writeConfig(home, { bot_id: "YOUR_BOT_ID" });
  await assert.rejects(() => createServer({ home, config }), /must be a Discord snowflake id/);
});

test("server config: a leftover placeholder guild_id fails fast at startup", async () => {
  const home = tempHome();
  const config = writeConfig(home, { guild_id: "YOUR_GUILD_ID" });
  await assert.rejects(() => createServer({ home, config }), /config\.guild_id must be a Discord snowflake id/);
});

test("server config: no bot_id starts, and /status reports bot_id null until connect confirms it", async () => {
  const home = tempHome();
  const config = writeConfig(home);
  delete config.bot_id;
  const { ctx, port } = await startServer(home, config);
  try {
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE}/status`);
    const body = await res.json();
    assert.equal(res.status, 200);
    assert.equal(body.bot_id, null);
    assert.equal(body.identity_name, "TestBot");
  } finally {
    ctx.close();
  }
});

test("server config: /send rejects a symlink inside home pointing outside it", async () => {
  const home = tempHome();
  const outside = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-server-config-outside-"));
  const realFile = path.join(outside, "secret.txt");
  fs.writeFileSync(realFile, "outside the home", "utf-8");
  fs.symlinkSync(realFile, path.join(home, "link.txt"));
  const config = writeConfig(home);
  const { ctx, port } = await startServer(home, config);
  try {
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE}/send`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel_id: CHANNEL_ID, text: "hi", files: ["link.txt"], platform: "memory" }),
    });
    const body = await res.json();
    assert.equal(res.status, 400);
    assert.equal(body.error, "file path outside home");
  } finally {
    ctx.close();
  }
});

test("server config: /send accepts a real file inside home", async () => {
  const home = tempHome();
  fs.writeFileSync(path.join(home, "hello.txt"), "inside the home", "utf-8");
  const config = writeConfig(home);
  const { ctx, port } = await startServer(home, config);
  try {
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE}/send`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel_id: CHANNEL_ID, text: "hi", files: ["hello.txt"], platform: "memory" }),
    });
    const body = await res.json();
    assert.equal(res.status, 200);
    assert.deepEqual(body.message_ids, ["memory-1"]);
  } finally {
    ctx.close();
  }
});

test("server config: a send that dies part-way reports chunks_sent", async () => {
  const home = tempHome();
  const config = writeConfig(home);
  const { ctx, port } = await startServer(home, config);
  try {
    // Swap the memory transport for one whose sendAll dies after
    // one chunk, carrying the landed ids on the error.
    ctx.transports.set("memory", {
      sendAll: async () => {
        const err = new Error("boom");
        err.sentIds = ["m-1"];
        throw err;
      },
    });
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE}/send`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ channel_id: CHANNEL_ID, text: "hi", platform: "memory" }),
    });
    const body = await res.json();
    assert.equal(res.status, 502);
    assert.equal(body.chunks_sent, 1);
  } finally {
    ctx.close();
  }
});
