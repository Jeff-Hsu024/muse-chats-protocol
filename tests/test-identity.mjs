/**
 * Identity tests — the bot's name comes from config, never hardcoded.
 *
 * Covers: resolveIdentityName() (configured / unset / invalid),
 * discordUserAgent(), the Discord adapter's REST User-Agent, the
 * Gateway Identify properties (browser/device), and /status
 * reporting identity_name. Node stdlib only (node:test).
 *
 * The mock gateway here is a minimal WebSocket server (HTTP upgrade
 * + frame encode/decode, stdlib only), like the one in
 * test-ingress.mjs but cut down to Hello -> Identify -> READY.
 * Nothing here touches the real Discord gateway or a real token.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  DEFAULT_IDENTITY_NAME,
  resolveIdentityName,
  discordUserAgent,
} from "../src/core/identity.mjs";
import { createDiscordTransport } from "../src/transports/discord/adapter.mjs";
import { createGatewayClient } from "../src/transports/discord/ingress.mjs";
import { createServer } from "../src/app/server.mjs";

// The mock gateway lives on 127.0.0.1; make sure no egress proxy
// intercepts it even when the shell sets one.
process.env.NO_PROXY = [
  ...(process.env.NO_PROXY || "").split(",").filter(Boolean),
  "127.0.0.1",
  "localhost",
].join(",");

const BOT_ID = "1577877116727590912";
const OWNER_ID = "607091249920475157";
const BRIDGE_TOKEN = "test-bridge-token";
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function encodeFrame(opcode, payload) {
  const len = payload.length;
  let header;
  if (len < 126) {
    header = Buffer.from([0x80 | opcode, len]);
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }
  return Buffer.concat([header, payload]);
}

/** Minimal mock gateway: upgrade, Hello, capture frames, READY on Identify. */
class TinyGateway {
  constructor() {
    this.received = [];
    this.server = http.createServer();
    this.server.on("upgrade", (req, socket) => {
      const key = req.headers["sec-websocket-key"] || "";
      const accept = crypto
        .createHash("sha1")
        .update(key + WS_GUID)
        .digest("base64");
      socket.write(
        "HTTP/1.1 101 Switching Protocols\r\n" +
          "Upgrade: websocket\r\n" +
          "Connection: Upgrade\r\n" +
          `Sec-WebSocket-Accept: ${accept}\r\n\r\n`,
      );
      this.socket = socket;
      this.buffer = Buffer.alloc(0);
      socket.on("data", (chunk) => this.parse(chunk));
      this.send({ op: 10, d: { heartbeat_interval: 45000 }, s: null, t: null });
    });
  }

  async listen() {
    await new Promise((resolve) => this.server.listen(0, "127.0.0.1", resolve));
    this.port = this.server.address().port;
    return this.port;
  }

  get url() {
    return `ws://127.0.0.1:${this.port}`;
  }

  async close() {
    try {
      this.socket?.destroy();
    } catch {
      /* ignore */
    }
    await new Promise((resolve) => this.server.close(resolve));
  }

  send(obj) {
    this.socket.write(encodeFrame(1, Buffer.from(JSON.stringify(obj), "utf-8")));
  }

  parse(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      if (this.buffer.length < 2) return;
      const b0 = this.buffer[0];
      const b1 = this.buffer[1];
      const opcode = b0 & 0x0f;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (this.buffer.length < 4) return;
        len = this.buffer.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (this.buffer.length < 10) return;
        len = Number(this.buffer.readBigUInt64BE(2));
        offset = 10;
      }
      const masked = (b1 & 0x80) !== 0;
      if (masked) offset += 4;
      if (this.buffer.length < offset + len) return;
      let payload = this.buffer.slice(offset, offset + len);
      if (masked) {
        const key = this.buffer.slice(offset - 4, offset);
        const unmasked = Buffer.from(payload);
        for (let i = 0; i < unmasked.length; i++) unmasked[i] ^= key[i % 4];
        payload = unmasked;
      }
      this.buffer = this.buffer.slice(offset + len);
      if (opcode === 1) {
        const obj = JSON.parse(payload.toString("utf-8"));
        this.received.push(obj);
        if (obj.op === 2) {
          this.send({
            op: 0,
            s: 1,
            t: "READY",
            d: { session_id: "mock-session-1", resume_gateway_url: null, user: { id: BOT_ID, username: "TestBot" } },
          });
        } else if (obj.op === 1) {
          this.send({ op: 11, d: null });
        }
      } else if (opcode === 9) {
        this.socket.write(encodeFrame(10, payload));
      }
    }
  }
}

async function waitFor(fn, timeoutMs = 5000, intervalMs = 25) {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const v = await fn();
    if (v) return v;
    if (Date.now() > deadline) throw new Error("waitFor timed out");
    await new Promise((r) => setTimeout(r, intervalMs));
  }
}

function mockRest() {
  const calls = [];
  const fetchImpl = async (url, init = {}) => {
    calls.push({ url, init });
    return {
      ok: true,
      status: 200,
      json: async () => ({ id: BOT_ID, username: "TestBot", bot: true }),
      text: async () => "",
    };
  };
  return { fetchImpl, calls };
}

// ---------------------------------------------------------------------------
// resolveIdentityName / discordUserAgent
// ---------------------------------------------------------------------------

test("identity: configured name is used, trimmed", () => {
  assert.equal(resolveIdentityName({ identity: { name: "  Twelve  " } }), "Twelve");
  assert.equal(resolveIdentityName({ identity: { name: "Zero" } }), "Zero");
});

test("identity: unset falls back to the neutral name, never Twelve", () => {
  assert.equal(resolveIdentityName({}), DEFAULT_IDENTITY_NAME);
  assert.equal(resolveIdentityName({ identity: null }), DEFAULT_IDENTITY_NAME);
  assert.equal(resolveIdentityName({ identity: {} }), DEFAULT_IDENTITY_NAME);
  assert.equal(resolveIdentityName(), DEFAULT_IDENTITY_NAME);
  assert.notEqual(DEFAULT_IDENTITY_NAME, "Twelve");
});

test("identity: present-but-invalid throws so a typo fails fast", () => {
  assert.throws(() => resolveIdentityName({ identity: { name: "" } }), /non-empty string/);
  assert.throws(() => resolveIdentityName({ identity: { name: "   " } }), /non-empty string/);
  assert.throws(() => resolveIdentityName({ identity: { name: 42 } }), /non-empty string/);
  assert.throws(() => resolveIdentityName({ identity: "Twelve" }), /must be an object/);
  assert.throws(() => resolveIdentityName({ identity: ["Twelve"] }), /must be an object/);
});

test("identity: discordUserAgent carries the configured name", () => {
  assert.equal(discordUserAgent("Twelve"), "DiscordBot (Twelve gateway, 1.0)");
  assert.equal(discordUserAgent("muse-chats"), "DiscordBot (muse-chats gateway, 1.0)");
});

// ---------------------------------------------------------------------------
// Adapter REST User-Agent
// ---------------------------------------------------------------------------

test("identity: adapter REST calls carry the configured name in User-Agent", async () => {
  const { fetchImpl, calls } = mockRest();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    identity: { name: "TestBot" },
    fetch: fetchImpl,
    ingress: false,
  });
  await t.connect();
  t.disconnect();
  const me = calls.find((c) => c.url.endsWith("/users/@me"));
  assert.ok(me, "identity check was made");
  assert.equal(me.init.headers["User-Agent"], "DiscordBot (TestBot gateway, 1.0)");
});

test("identity: adapter without identity uses the neutral fallback User-Agent", async () => {
  const { fetchImpl, calls } = mockRest();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    ingress: false,
  });
  await t.connect();
  t.disconnect();
  const me = calls.find((c) => c.url.endsWith("/users/@me"));
  assert.ok(me, "identity check was made");
  assert.equal(me.init.headers["User-Agent"], `DiscordBot (${DEFAULT_IDENTITY_NAME} gateway, 1.0)`);
});

// ---------------------------------------------------------------------------
// Gateway Identify properties
// ---------------------------------------------------------------------------

test("identity: Identify properties carry the configured name", async () => {
  const gw = new TinyGateway();
  await gw.listen();
  const client = createGatewayClient({
    getToken: () => "fake-token",
    gatewayUrl: gw.url,
    identity: { name: "TestBot" },
    log: () => {},
  });
  client.start();
  try {
    const identify = await waitFor(() => gw.received.find((p) => p.op === 2));
    assert.equal(identify.d.properties.browser, "TestBot");
    assert.equal(identify.d.properties.device, "TestBot");
  } finally {
    client.stop();
    await gw.close();
  }
});

test("identity: Identify properties fall back to the neutral name when unset", async () => {
  const gw = new TinyGateway();
  await gw.listen();
  const client = createGatewayClient({
    getToken: () => "fake-token",
    gatewayUrl: gw.url,
    log: () => {},
  });
  client.start();
  try {
    const identify = await waitFor(() => gw.received.find((p) => p.op === 2));
    assert.equal(identify.d.properties.browser, DEFAULT_IDENTITY_NAME);
    assert.equal(identify.d.properties.device, DEFAULT_IDENTITY_NAME);
  } finally {
    client.stop();
    await gw.close();
  }
});

// ---------------------------------------------------------------------------
// /status reports identity_name
// ---------------------------------------------------------------------------

test("identity: /status reports the configured identity_name", async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "identity-status-"));
  const config = {
    api_port: 29303,
    bridge_token: BRIDGE_TOKEN,
    bot_id: BOT_ID,
    owner_user_id: OWNER_ID,
    guild_id: "1354053893012848691",
    channel_id: "1354053893012848694",
    authorized_ids: [OWNER_ID],
    identity: { name: "TestBot" },
    transports: {},
  };
  const ctx = await createServer({ home, config });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/status`);
    const status = await res.json();
    assert.equal(status.identity_name, "TestBot");
  } finally {
    await ctx.close();
  }
});

test("identity: /status falls back to the neutral name when unset", async () => {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "identity-status-"));
  const config = {
    api_port: 29303,
    bridge_token: BRIDGE_TOKEN,
    bot_id: BOT_ID,
    owner_user_id: OWNER_ID,
    guild_id: "1354053893012848691",
    channel_id: "1354053893012848694",
    authorized_ids: [OWNER_ID],
    transports: {},
  };
  const ctx = await createServer({ home, config });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/status`);
    const status = await res.json();
    assert.equal(status.identity_name, DEFAULT_IDENTITY_NAME);
  } finally {
    await ctx.close();
  }
});
