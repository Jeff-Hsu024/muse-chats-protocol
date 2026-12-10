/**
 * Ingress tests for Twelve — Discord Gateway WebSocket against a
 * local mock gateway (Node stdlib only, node:test).
 *
 * Covers: Hello -> Identify -> READY -> MESSAGE_CREATE delivery as
 * canonical messages, heartbeat, 4004 fatal with no reconnect storm,
 * dropped-socket Resume, server-level MESSAGE_CREATE -> queue flow
 * (human @, bot sender blocked, human-only @), no-token start,
 * fake-token 4004 at the server level, /status legacy field parity,
 * attachment download, and /pending idle_only.
 *
 * The mock gateway is a minimal WebSocket server (HTTP upgrade +
 * frame encode/decode, stdlib only). The client under test is the
 * real ingress client (src/transports/discord/ingress.mjs) via the
 * Discord adapter, pointed at ws://127.0.0.1:<port> — never the
 * real Discord gateway, never a real token.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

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

const BOT_ID = "1577877116727590912"; // Twelve (string snowflake)
const OWNER_ID = "607091249920475157";
const GUILD_ID = "1354053893012848691";
const CHANNEL_ID = "1354053893012848694";
const BRIDGE_TOKEN = "test-bridge-token-123";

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

/** Minimal mock Discord Gateway (WebSocket server). */
class MockGateway {
  constructor({ heartbeatInterval = 45000, sendHello = true } = {}) {
    this.heartbeatInterval = heartbeatInterval;
    this.sendHello = sendHello;
    this.connections = [];
    this.nextSeq = 1;
    this.server = http.createServer();
    this.server.on("upgrade", (req, socket) => this.handleUpgrade(req, socket));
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
    for (const c of this.connections) {
      try {
        c.socket.destroy();
      } catch {
        /* ignore */
      }
    }
    await new Promise((resolve) => this.server.close(resolve));
  }

  handleUpgrade(req, socket) {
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
    const conn = { socket, buffer: Buffer.alloc(0), fragments: [], received: [], closedCode: null };
    this.connections.push(conn);
    socket.on("data", (chunk) => this.parseFrames(conn, chunk));
    socket.on("close", () => {
      conn.closed = true;
    });
    // Say Hello as soon as the socket opens, like Discord — unless
    // the test wants a gateway that never says Hello (hello-timeout).
    if (this.sendHello) {
      this.sendJson(conn, { op: 10, d: { heartbeat_interval: this.heartbeatInterval }, s: null, t: null });
    }
  }

  parseFrames(conn, chunk) {
    conn.buffer = Buffer.concat([conn.buffer, chunk]);
    for (;;) {
      if (conn.buffer.length < 2) return;
      const b0 = conn.buffer[0];
      const b1 = conn.buffer[1];
      const fin = (b0 & 0x80) !== 0;
      const opcode = b0 & 0x0f;
      let len = b1 & 0x7f;
      let offset = 2;
      if (len === 126) {
        if (conn.buffer.length < 4) return;
        len = conn.buffer.readUInt16BE(2);
        offset = 4;
      } else if (len === 127) {
        if (conn.buffer.length < 10) return;
        len = Number(conn.buffer.readBigUInt64BE(2));
        offset = 10;
      }
      const masked = (b1 & 0x80) !== 0;
      if (masked) offset += 4;
      if (conn.buffer.length < offset + len) return;
      let payload = conn.buffer.slice(offset, offset + len);
      if (masked) {
        const key = conn.buffer.slice(offset - 4, offset);
        const unmasked = Buffer.from(payload);
        for (let i = 0; i < unmasked.length; i++) unmasked[i] ^= key[i % 4];
        payload = unmasked;
      }
      conn.buffer = conn.buffer.slice(offset + len);
      if (opcode === 9) {
        conn.socket.write(encodeFrame(10, payload));
      } else if (opcode === 8) {
        conn.closedCode = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
      } else if (opcode === 0) {
        conn.fragments.push(payload);
        if (fin) {
          this.handleText(conn, Buffer.concat(conn.fragments).toString("utf-8"));
          conn.fragments = [];
        }
      } else if (opcode === 1) {
        if (fin) this.handleText(conn, payload.toString("utf-8"));
        else conn.fragments = [payload];
      }
    }
  }

  handleText(conn, text) {
    const obj = JSON.parse(text);
    conn.received.push(obj);
    if (obj.op === 1) {
      // Heartbeat -> ack, like Discord.
      this.sendJson(conn, { op: 11, d: null });
    } else if (obj.op === 2) {
      // Identify -> READY.
      this.sendJson(conn, {
        op: 0,
        s: this.nextSeq++,
        t: "READY",
        d: {
          session_id: "mock-session-1",
          resume_gateway_url: null,
          user: { id: BOT_ID, username: "Twelve" },
        },
      });
    } else if (obj.op === 6) {
      // Resume -> RESUMED.
      this.sendJson(conn, { op: 0, s: this.nextSeq++, t: "RESUMED", d: {} });
    }
  }

  sendJson(conn, obj) {
    conn.socket.write(encodeFrame(1, Buffer.from(JSON.stringify(obj), "utf-8")));
  }

  dispatch(conn, event, data) {
    this.sendJson(conn, { op: 0, s: this.nextSeq++, t: event, d: data });
  }

  closeWith(conn, code) {
    const payload = Buffer.alloc(2);
    payload.writeUInt16BE(code, 0);
    conn.socket.write(encodeFrame(8, payload));
    setTimeout(() => {
      try {
        conn.socket.destroy();
      } catch {
        /* ignore */
      }
    }, 50);
  }

  drop(conn) {
    try {
      conn.socket.destroy();
    } catch {
      /* ignore */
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
    if (url.endsWith("/users/@me")) {
      return {
        ok: true,
        status: 200,
        json: async () => ({ id: BOT_ID, username: "Twelve", bot: true }),
        text: async () => "",
      };
    }
    return {
      ok: true,
      status: 200,
      json: async () => ({}),
      text: async () => "",
    };
  };
  return { fetchImpl, calls };
}

function guildMessage(overrides = {}) {
  return {
    id: "1577907410948071536",
    channel_id: CHANNEL_ID,
    guild_id: GUILD_ID,
    content: "hello <@1577877116727590912>",
    timestamp: "2026-12-03T09:00:00.000Z",
    author: { id: OWNER_ID, username: "jokernov", bot: false },
    attachments: [],
    ...overrides,
  };
}

function tempHome() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "twelve-ingress-"));
}

function writeStagingConfig(home, overrides = {}) {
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
    },
    transports: { discord: { enabled: true } },
    ...overrides,
  };
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify(config, null, 1));
  return config;
}

function writeLiveSettings(home) {
  // Same defaults as the live settings.json (who.replies conversational).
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

// ---------------------------------------------------------------------------
// Adapter-level ingress
// ---------------------------------------------------------------------------

test("ingress: Hello -> Identify -> READY -> MESSAGE_CREATE reaches the handler", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const { fetchImpl } = mockRest();
  const seen = [];
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    gateway_url: gw.url,
  });
  t.onMessage((msg) => seen.push(msg));
  await t.connect();
  try {
    await waitFor(() => t.isGatewayConnected());
    const conn = gw.connections[0];
    const identify = conn.received.find((p) => p.op === 2);
    assert.ok(identify, "client sent Identify");
    assert.equal(identify.d.token, "fake-token");
    assert.equal(identify.d.intents, 38401);
    // No identity configured: the neutral fallback, never a hardcoded name.
    assert.equal(identify.d.properties.browser, "muse-chats");
    assert.equal(identify.d.properties.device, "muse-chats");
    const presence = conn.received.find((p) => p.op === 3);
    assert.ok(presence, "client sent PresenceUpdate after READY");
    assert.equal(presence.d.status, "online");

    gw.dispatch(conn, "MESSAGE_CREATE", guildMessage());
    await waitFor(() => seen.length === 1);
    const m = seen[0];
    assert.equal(m.platform, "discord");
    assert.equal(m.platform_message_id, "1577907410948071536");
    assert.equal(m.channel_id, CHANNEL_ID);
    assert.equal(m.server_id, GUILD_ID);
    assert.equal(m.is_dm, false);
    assert.equal(m.sender_id, OWNER_ID);
    assert.equal(m.sender_is_bot, false);
    assert.equal(m.mentioned, true);
    assert.equal(m.text, "hello <@1577877116727590912>");
  } finally {
    t.disconnect();
    await gw.close();
  }
});

test("ingress: a bot author's @ does not count as mentioned", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const { fetchImpl } = mockRest();
  const seen = [];
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    gateway_url: gw.url,
  });
  t.onMessage((msg) => seen.push(msg));
  await t.connect();
  try {
    await waitFor(() => t.isGatewayConnected());
    const conn = gw.connections[0];
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({
        id: "1577907410948071537",
        author: { id: "111222333444555666", username: "Zero", bot: true },
      }),
    );
    await waitFor(() => seen.length === 1);
    assert.equal(seen[0].sender_is_bot, true);
    assert.equal(seen[0].mentioned, false);
  } finally {
    t.disconnect();
    await gw.close();
  }
});

test("ingress: heartbeat is sent and acked, no zombie reconnect", async () => {
  const gw = new MockGateway({ heartbeatInterval: 200 });
  await gw.listen();
  const { fetchImpl } = mockRest();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    gateway_url: gw.url,
  });
  await t.connect();
  try {
    await waitFor(() => t.isGatewayConnected());
    const conn = gw.connections[0];
    await waitFor(
      () => conn.received.some((p) => p.op === 1),
      3000,
    );
    assert.equal(gw.connections.length, 1, "no reconnect after heartbeat ack");
    assert.equal(t.isGatewayConnected(), true);
  } finally {
    t.disconnect();
    await gw.close();
  }
});

test("ingress: no Hello within the timeout closes and reconnects (hello-timeout)", async () => {
  const gw = new MockGateway({ sendHello: false });
  await gw.listen();
  const logs = [];
  const client = createGatewayClient({
    gatewayUrl: gw.url,
    getToken: () => "fake-token",
    helloTimeoutMs: 150,
    log: (m) => logs.push(m),
    onMessageCreate: () => {},
  });
  client.start();
  try {
    // The first connection must be closed by the client once the
    // timeout fires (the mock records the client's close frame in
    // closedCode), and a second connection must arrive through the
    // normal reconnect path (first backoff is 2000ms).
    await waitFor(() => gw.connections.length >= 2 && gw.connections[0].closedCode !== null, 8000);
    assert.ok(
      logs.some((l) => l.includes("no Hello within 150ms")),
      `expected a hello-timeout log, got: ${logs.join(" | ")}`,
    );
    assert.equal(client.isConnected(), false);
  } finally {
    client.stop();
    await gw.close();
  }
});

test("ingress: 4004 fatal — no reconnect storm", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const { fetchImpl } = mockRest();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    gateway_url: gw.url,
  });
  await t.connect();
  try {
    const conn = await waitFor(() => gw.connections[0] || null, 5000);
    // Close with 4004 right after Identify, like Discord on a bad token.
    await waitFor(() => conn.received.some((p) => p.op === 2));
    gw.closeWith(conn, 4004);
    await waitFor(() => t.isGatewayFatal(), 5000);
    assert.equal(t.isGatewayConnected(), false);
    await new Promise((r) => setTimeout(r, 3000));
    assert.equal(gw.connections.length, 1, "no reconnect after fatal 4004");
  } finally {
    t.disconnect();
    await gw.close();
  }
});

test("ingress: dropped socket resumes with session id + sequence", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const { fetchImpl } = mockRest();
  const t = createDiscordTransport({
    token: "fake-token",
    bot_id: BOT_ID,
    fetch: fetchImpl,
    gateway_url: gw.url,
  });
  await t.connect();
  try {
    await waitFor(() => t.isGatewayConnected());
    const first = gw.connections[0];
    gw.drop(first);
    await waitFor(() => gw.connections.length === 2, 10000);
    const second = gw.connections[1];
    const resume = await waitFor(
      () => second.received.find((p) => p.op === 6) || null,
      5000,
    );
    assert.equal(resume.d.session_id, "mock-session-1");
    assert.equal(typeof resume.d.seq, "number");
    await waitFor(() => t.isGatewayConnected(), 5000);
  } finally {
    t.disconnect();
    await gw.close();
  }
});

// ---------------------------------------------------------------------------
// Server-level ingress (createServer + mock gateway)
// ---------------------------------------------------------------------------

test("server: MESSAGE_CREATE flows to the queue; bot senders blocked", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeLiveSettings(home);
  writeStagingConfig(home, {
    transports: { discord: { enabled: true, gateway_url: gw.url } },
  });
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const discord = ctx.transports.get("discord");
    await waitFor(() => discord.isGatewayConnected(), 5000);

    const conn = gw.connections[0];
    // Human @ -> queued, mentioned. (Substantive text: the bare
    // greeting in the default fixture is short-circuited by the
    // item-3 greeting filter — covered by its own test below.)
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({ content: "hello <@1577877116727590912>, is the queue working?" }),
    );
    let pending = await waitFor(async () => {
      const rows = await apiGet(port, "pending?limit=100");
      return rows.length === 1 ? rows : null;
    });
    assert.equal(pending[0].mentioned, true);
    assert.equal(pending[0].mentioned_bot, true);
    assert.equal(pending[0].platform, "discord");
    assert.equal(pending[0].is_dm, false);
    assert.equal(pending[0].sender_id, OWNER_ID);
    // Claim it away so the next checks start clean.
    assert.equal(pending[0].status, "processing");

    // Bot author -> never queued.
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({
        id: "1577907410948071538",
        content: "hey <@1577877116727590912>",
        author: { id: "111222333444555666", username: "Zero", bot: true },
      }),
    );
    await new Promise((r) => setTimeout(r, 500));
    pending = await apiGet(port, "pending?limit=100");
    assert.equal(pending.length, 0, "bot message must not enqueue");

    // Human, no @ -> queued, not mentioned.
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({ id: "1577907410948071539", content: "just chatting" }),
    );
    pending = await waitFor(async () => {
      const rows = await apiGet(port, "pending?limit=100");
      return rows.length === 1 ? rows : null;
    });
    assert.equal(pending[0].mentioned, false);
    assert.equal(pending[0].text, "just chatting");

    const status = await apiGet(port, "status");
    assert.equal(status.gateway_connected, true);
    assert.equal(status.gateway_fatal, false);
    assert.equal(status.token_present, true);
    assert.equal(status.settings_loaded, true);
    assert.equal(status.queue_pending, 0); // claimed above
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
    await gw.close();
  }
});

test("server: addressing filters — @ another bot / reply to someone else never queue (record 59)", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeLiveSettings(home);
  writeStagingConfig(home, {
    transports: { discord: { enabled: true, gateway_url: gw.url } },
  });
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  const ZERO_ID = "1466464950602957036";
  try {
    const discord = ctx.transports.get("discord");
    await waitFor(() => discord.isGatewayConnected(), 5000);
    const conn = gw.connections[0];

    // Human @s another bot only -> not queued.
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({
        id: "1577907410948071540",
        content: `hey <@${ZERO_ID}> what do you think?`,
        mentions: [{ id: ZERO_ID, username: "Zero", bot: true }],
      }),
    );
    await new Promise((r) => setTimeout(r, 500));
    let pending = await apiGet(port, "pending?limit=100");
    assert.equal(pending.length, 0, "@ another bot must not enqueue");

    // Human replies to another bot's message -> not queued.
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({
        id: "1577907410948071541",
        content: "agreed",
        referenced_message: {
          id: "1577885684600143995",
          author: { id: ZERO_ID, username: "Zero" },
          content: "hi",
        },
      }),
    );
    await new Promise((r) => setTimeout(r, 500));
    pending = await apiGet(port, "pending?limit=100");
    assert.equal(pending.length, 0, "reply to someone else must not enqueue");

    // Human @s this bot -> queued (control: the filters did not break @ me).
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({
        id: "1577907410948071542",
        content: `hey <@${BOT_ID}> seen?`,
        mentions: [{ id: BOT_ID, username: "Twelve", bot: true }],
      }),
    );
    pending = await waitFor(async () => {
      const rows = await apiGet(port, "pending?limit=100");
      return rows.length === 1 ? rows : null;
    });
    assert.equal(pending[0].mentioned, true);
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
    await gw.close();
  }
});

test("server: observation archives peer bot proposals without queueing (issue #1)", async () => {
  const DISCUSSION = "1577963915579756554";
  const ZERO_ID = "1466464950602957036";
  const RULER_ID = "1577952098929348719";
  const gw = new MockGateway();
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeLiveSettings(home);
  writeStagingConfig(home, {
    transports: { discord: { enabled: true, gateway_url: gw.url } },
    collaboration_channels: [DISCUSSION],
  });
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const discord = ctx.transports.get("discord");
    await waitFor(() => discord.isGatewayConnected(), 5000);
    const conn = gw.connections[0];
    const botProposal = (id, authorId, name, text) =>
      guildMessage({
        id,
        channel_id: DISCUSSION,
        content: text,
        author: { id: authorId, username: name, bot: true },
        mentions: [],
      });

    // Two peer bot proposals in the configured channel.
    gw.dispatch(conn, "MESSAGE_CREATE", botProposal(
      "1577907410948071550", ZERO_ID, "Zero",
      "問題：喚醒延遲。做法：縮短 worker 啟動。驗收：回覆在 10 秒內。",
    ));
    gw.dispatch(conn, "MESSAGE_CREATE", botProposal(
      "1577907410948071551", RULER_ID, "Ruler",
      "問題：回覆可觀測性。做法：回傳全部 chunk id。驗收：多段回覆可確認發完。",
    ));
    // Human instruction addressed to another agent (owner @ Ruler).
    gw.dispatch(conn, "MESSAGE_CREATE", guildMessage({
      id: "1577907410948071552",
      channel_id: DISCUSSION,
      content: `<@${RULER_ID}> 請彙整以上提案：問題是喚醒延遲與可觀測性，做法如各提案所寫，驗收後一次確認。`,
      mentions: [{ id: RULER_ID, username: "Ruler", bot: true }],
    }));
    // Duplicate delivery of Zero's proposal + own outbound echo.
    gw.dispatch(conn, "MESSAGE_CREATE", botProposal(
      "1577907410948071550", ZERO_ID, "Zero",
      "問題：喚醒延遲。做法：縮短 worker 啟動。驗收：回覆在 10 秒內。",
    ));
    gw.dispatch(conn, "MESSAGE_CREATE", guildMessage({
      id: "1577907410948071553",
      channel_id: DISCUSSION,
      content: "問題：我的提案。做法：如此。驗收：如彼。",
      author: { id: BOT_ID, username: "Twelve", bot: true },
    }));
    // Peer bot proposal in an UNCONFIGURED channel: not observed.
    gw.dispatch(conn, "MESSAGE_CREATE", guildMessage({
      id: "1577907410948071554",
      channel_id: CHANNEL_ID,
      content: "問題：不應被看到的提案。做法：無。驗收：無。",
      author: { id: ZERO_ID, username: "Zero", bot: true },
      mentions: [],
    }));
    await new Promise((r) => setTimeout(r, 800));

    // Zero pending rows / wakes from any of them.
    const pending = await apiGet(port, "pending?limit=100");
    assert.deepEqual(pending, [], "observed messages must not queue");

    // Archive: exactly the two bot proposals + the human instruction,
    // no duplicate, no own echo.
    const archiveFile = path.join(home, "archive", `${DISCUSSION}.jsonl`);
    const entries = fs
      .readFileSync(archiveFile, "utf-8")
      .split("\n")
      .filter(Boolean)
      .map((l) => JSON.parse(l));
    assert.equal(entries.length, 3, JSON.stringify(entries.map((e) => e.message_id)));
    assert.deepEqual(
      entries.map((e) => e.message_id).sort(),
      ["1577907410948071550", "1577907410948071551", "1577907410948071552"],
    );
    assert.ok(entries.every((e) => e.direction === "in" && e.observed === true));
    assert.equal(entries.find((e) => e.message_id === "1577907410948071550").sender_is_bot, true);
    assert.equal(entries.find((e) => e.message_id === "1577907410948071552").sender_is_bot, false);
    // Unconfigured channel: no archive file at all.
    assert.equal(fs.existsSync(path.join(home, "archive", `${CHANNEL_ID}.jsonl`)), false);

    // End-to-end: ingress -> archive -> collector shows both proposals.
    const repo = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
    const col = spawnSync(
      "node",
      [
        path.join(repo, "scripts", "collect-proposals.mjs"),
        "--channel", DISCUSSION,
        "--archive-dir", path.join(home, "archive"),
        "--owner-id", OWNER_ID,
      ],
      { encoding: "utf-8" },
    );
    assert.equal(col.status, 0, col.stderr);
    assert.ok(col.stdout.includes("喚醒延遲"), col.stdout);
    assert.ok(col.stdout.includes("回覆可觀測性"), col.stdout);
    assert.ok(col.stdout.includes("Owner 指示／確認"), col.stdout);
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
    await gw.close();
  }
});

test("server: no token — API up, discord waits", async () => {
  const home = tempHome();
  writeStagingConfig(home, { transports: { discord: { enabled: true } } });
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const status = await apiGet(port, "status");
    assert.equal(status.token_present, false);
    assert.equal(status.gateway_connected, false);
    assert.equal(status.gateway_fatal, false);
    assert.equal(status.queue_pending, 0);
    const pending = await apiGet(port, "pending?limit=100");
    assert.deepEqual(pending, []);
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
  }
});

test("server: fake token -> 4004 fatal, no tight loop", async () => {
  const gw = new MockGateway();
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeStagingConfig(home, {
    transports: { discord: { enabled: true, gateway_url: gw.url } },
  });
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const conn = await waitFor(() => gw.connections[0] || null, 5000);
    await waitFor(() => conn.received.some((p) => p.op === 2));
    gw.closeWith(conn, 4004);
    const status = await waitFor(async () => {
      const s = await apiGet(port, "status");
      return s.gateway_fatal === true ? s : null;
    }, 5000);
    assert.equal(status.gateway_connected, false);
    await new Promise((r) => setTimeout(r, 3000));
    assert.equal(gw.connections.length, 1, "no reconnect after fatal 4004");
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
    await gw.close();
  }
});

test("server: /status has the full legacy field set", async () => {
  const home = tempHome();
  writeLiveSettings(home);
  writeStagingConfig(home, { transports: { discord: { enabled: false } } });
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const status = await apiGet(port, "status");
    const expected = [
      "bound",
      "guild_id",
      "channel_id",
      "bot_id",
      "bot_username",
      "discord_active",
      "gateway_connected",
      "gateway_fatal",
      "token_present",
      "queue_total",
      "queue_pending",
      "queue_processing",
      "queue_dm_total",
      "queue_dm_pending",
      "queue_guild_pending",
      "settings_loaded",
      "settings_error",
      "queue_db",
      "queue_config",
      "last_message_id",
    ];
    for (const key of expected) {
      assert.ok(key in status, `status missing ${key}`);
    }
    assert.equal(status.settings_loaded, true);
    assert.equal(status.settings_error, null);
    assert.equal(status.guild_id, GUILD_ID);
    assert.equal(status.channel_id, CHANNEL_ID);
    assert.deepEqual(Object.keys(status.queue_db).sort(), [
      "freelist_count",
      "messages_pending",
      "messages_terminal",
      "messages_total",
      "page_count",
      "path",
      "present",
      "size_bytes",
      "wal_mode",
    ]);
    assert.equal(status.queue_db.wal_mode, true);
    assert.deepEqual(Object.keys(status.queue_config).sort(), [
      "archive_retention_days",
      "claim_lease_seconds",
      "full_vacuum_deleted_threshold",
      "full_vacuum_size_mb",
      "hook_cooldown_secs",
      "hook_wake_limit",
      "lease_recovery_interval_secs",
      "sends_retention_secs",
      "terminal_cap",
      "terminal_retention_days",
    ]);
  } finally {
    ctx.close();
  }
});

test("server: attachment download lands in attachments/", async () => {
  const fileBytes = Buffer.from("hello-attachment");
  const fileServer = http.createServer((req, res) => {
    res.writeHead(200, {
      "Content-Type": "text/plain",
      "Content-Length": fileBytes.length,
    });
    res.end(fileBytes);
  });
  await new Promise((r) => fileServer.listen(0, "127.0.0.1", r));
  const filePort = fileServer.address().port;

  const gw = new MockGateway();
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeLiveSettings(home);
  writeStagingConfig(home, {
    transports: { discord: { enabled: true, gateway_url: gw.url } },
  });
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    const discord = ctx.transports.get("discord");
    await waitFor(() => discord.isGatewayConnected(), 5000);
    const conn = gw.connections[0];
    gw.dispatch(
      conn,
      "MESSAGE_CREATE",
      guildMessage({
        id: "1577907410948071540",
        content: "with a file",
        attachments: [
          {
            id: "1",
            filename: "hello.txt",
            content_type: "text/plain",
            size: fileBytes.length,
            url: `http://127.0.0.1:${filePort}/hello.txt`,
          },
        ],
      }),
    );
    const rec = await waitFor(async () => {
      const rows = await apiGet(port, "pending?limit=100");
      const row = rows[0];
      if (row && row.attachments?.[0]?.downloaded === true) return row;
      return null;
    }, 5000);
    assert.equal(rec.attachments[0].filename, "hello.txt");
    assert.ok(rec.attachments[0].local_path);
    const saved = fs.readFileSync(rec.attachments[0].local_path);
    assert.deepEqual(saved, fileBytes);
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
    await gw.close();
    await new Promise((r) => fileServer.close(r));
  }
});

test("server: /pending idle_only blocks while a record is processing", async () => {
  const home = tempHome();
  writeStagingConfig(home, { transports: { discord: { enabled: false } } });
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    ctx.enqueueMessage({
      platform: "discord",
      platform_message_id: "1577907410948071541",
      channel_id: CHANNEL_ID,
      server_id: GUILD_ID,
      is_dm: false,
      sender_id: OWNER_ID,
      sender_name: "jokernov",
      text: "one",
      mentioned: false,
      timestamp: new Date().toISOString(),
    });
    ctx.enqueueMessage({
      platform: "discord",
      platform_message_id: "1577907410948071542",
      channel_id: CHANNEL_ID,
      server_id: GUILD_ID,
      is_dm: false,
      sender_id: OWNER_ID,
      sender_name: "jokernov",
      text: "two",
      mentioned: false,
      timestamp: new Date().toISOString(),
    });
    // Claim the first -> processing; idle_only must return [].
    const claimed = await apiGet(port, "pending?limit=1");
    assert.equal(claimed.length, 1);
    const idle = await apiGet(port, `pending?channel_id=${CHANNEL_ID}&idle_only=1`);
    assert.deepEqual(idle, []);
    // After acking, idle_only returns the remaining pending record.
    // (Issue #3: acking a claimed record presents its claim token.)
    const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/ack`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ id: claimed[0].id, claim_token: claimed[0].claim_token }),
    });
    assert.equal(res.status, 200);
    const idle2 = await apiGet(port, `pending?channel_id=${CHANNEL_ID}&idle_only=1`);
    assert.equal(idle2.length, 1);
    assert.equal(idle2[0].text, "two");
  } finally {
    ctx.close();
  }
});

test("server: @everyone roll call counts as addressed in when-addressed mode", async () => {
  const home = tempHome();
  // when-addressed: only addressed guild messages may queue.
  fs.writeFileSync(
    path.join(home, "settings.json"),
    JSON.stringify({
      defaults: { who: { replies: "when-addressed", dms_from: "shared-servers" } },
      dms: {},
    }),
  );
  writeStagingConfig(home, { transports: { discord: { enabled: false } } });
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  let seq = 100;
  const enqueue = (overrides = {}) =>
    ctx.enqueueMessage({
      platform: "discord",
      platform_message_id: `1577907410948073${String(seq++).padStart(3, "0")}`,
      channel_id: CHANNEL_ID,
      server_id: GUILD_ID,
      is_dm: false,
      sender_id: OWNER_ID,
      sender_name: "jokernov",
      mentioned: false,
      timestamp: new Date().toISOString(),
      ...overrides,
    });
  try {
    // A human roll call (@everyone) is addressed to everyone,
    // including this bot -> queues even in when-addressed mode.
    const rollCall = enqueue({
      text: "@everyone roll call: please report your status",
      mentioned: true,
      mention_everyone: true,
    });
    assert.ok(rollCall && rollCall.status === "pending");
    // A plain unaddressed message does not queue in this mode.
    assert.equal(enqueue({ text: "just thinking out loud here" }), null);
    // A bot's @everyone never counts (bot senders never queue).
    assert.equal(
      enqueue({
        text: "@everyone roll call from a bot",
        mentioned: true,
        mention_everyone: true,
        sender_id: "111222333444555666",
        sender_is_bot: true,
      }),
      null,
    );
    // An @everyone PURE GREETING is a roll call, not chatter:
    // addressing wins over greeting suppression (issue #5), so
    // it queues too.
    const rollCallGreeting = enqueue({ text: "@everyone 早安", mentioned: true, mention_everyone: true });
    assert.ok(rollCallGreeting && rollCallGreeting.status === "pending");
    const pending = await apiGet(port, "pending?limit=100");
    assert.equal(pending.length, 2);
    assert.equal(pending[0].text, "@everyone roll call: please report your status");
  } finally {
    ctx.close();
  }
});

// ---------------------------------------------------------------------------
// Phase 2: greeting short-circuit, full chunk ids, typing
// ---------------------------------------------------------------------------

async function apiPost(port, endpoint, body) {
  const res = await fetch(`http://127.0.0.1:${port}/${BRIDGE_TOKEN}/${endpoint}`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body ?? {}),
  });
  return { status: res.status, body: await res.json().catch(() => null) };
}

test("server: pure greetings are short-circuited at enqueue (item 3, context-aware — issue #5)", async () => {
  const home = tempHome();
  writeLiveSettings(home);
  writeStagingConfig(home, { transports: { discord: { enabled: false } } });
  const ctx = await createServer({ home });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  let seq = 0;
  const enqueue = (overrides = {}) =>
    ctx.enqueueMessage({
      platform: "discord",
      platform_message_id: `1577907410948072${String(seq++).padStart(3, "0")}`,
      channel_id: CHANNEL_ID,
      server_id: GUILD_ID,
      is_dm: false,
      sender_id: OWNER_ID,
      sender_name: "jokernov",
      mentioned: false,
      timestamp: new Date().toISOString(),
      ...overrides,
    });
  try {
    // Pure UNADDRESSED greetings / acks never reach the queue.
    assert.equal(enqueue({ text: "你好" }), null);
    assert.equal(enqueue({ text: "收到，謝謝" }), null);
    assert.equal(enqueue({ text: "👍" }), null);
    // …but addressed confirmations do: a human replying "OK" to a
    // bot question, a bare @agent greeting, and a DM "OK" all queue.
    const replyOk = enqueue({
      text: "OK",
      reply_to: { message_id: "1577885684600143995", sender_id: BOT_ID, sender_name: "Twelve", text: "要繼續嗎？" },
    });
    assert.ok(replyOk && replyOk.status === "pending", "reply-to-bot OK queues");
    const atGreeting = enqueue({
      text: "hello <@1577877116727590912>",
      mentioned: true,
      mentioned_user_ids: [BOT_ID],
    });
    assert.ok(atGreeting && atGreeting.status === "pending", "bare @agent greeting queues");
    const dmOk = enqueue({
      text: "好的",
      is_dm: true,
      channel_id: "1577875344449605793",
      server_id: null,
    });
    assert.ok(dmOk && dmOk.status === "pending", "DM confirmation queues");
    // Greeting + substance queues normally.
    const withQuestion = enqueue({ text: "你好，請問部署好了嗎？" });
    assert.ok(withQuestion && withQuestion.status === "pending");
    // A greeting carrying an attachment queues too (content wins).
    const withFile = enqueue({
      text: "早安",
      attachments: [{ id: "1", filename: "report.txt", url: null, size: 3 }],
    });
    assert.ok(withFile && withFile.status === "pending");
    const pending = await apiGet(port, "pending?limit=100");
    assert.equal(pending.length, 5);
  } finally {
    ctx.close();
  }
});

test("server: /send and /reply return every chunk id; /typing posts through", async () => {
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeLiveSettings(home);
  let seq = 0;
  const restCalls = [];
  const fetchImpl = async (url, init = {}) => {
    restCalls.push({ url, init });
    if (url.endsWith("/users/@me")) {
      return { ok: true, status: 200, json: async () => ({ id: BOT_ID, username: "Twelve", bot: true }), text: async () => "" };
    }
    if (url.endsWith("/gateway/bot")) {
      return { ok: true, status: 200, json: async () => ({ url: "wss://gateway.example" }), text: async () => "" };
    }
    if (url.endsWith("/typing")) {
      return { ok: true, status: 204, json: async () => ({}), text: async () => "" };
    }
    seq += 1;
    return { ok: true, status: 200, json: async () => ({ id: `sent-${seq}` }), text: async () => "" };
  };
  // fetch is a function, so it cannot ride in config.json — inject
  // the whole config object through createServer's options instead.
  const fileConfig = writeStagingConfig(home, {
    transports: { discord: { enabled: true, ingress: false } },
  });
  const config = {
    ...fileConfig,
    transports: { discord: { enabled: true, ingress: false, fetch: fetchImpl } },
  };
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const ctx = await createServer({ home, config });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  try {
    // /send with a 3-chunk text: message_id is the first chunk,
    // message_ids carries all three, in order.
    const sent = await apiPost(port, "send", { channel_id: CHANNEL_ID, text: "x".repeat(4000) });
    assert.equal(sent.status, 200);
    assert.equal(sent.body.message_id, "sent-1");
    assert.deepEqual(sent.body.message_ids, ["sent-1", "sent-2", "sent-3"]);

    // /reply to a queued record: same full-chunk contract.
    const rec = ctx.enqueueMessage({
      platform: "discord",
      platform_message_id: "1577907410948072999",
      channel_id: CHANNEL_ID,
      server_id: GUILD_ID,
      is_dm: false,
      sender_id: OWNER_ID,
      sender_name: "jokernov",
      text: "please reply with the long report",
      mentioned: true,
      timestamp: new Date().toISOString(),
    });
    assert.ok(rec);
    const replied = await apiPost(port, "reply", {
      in_reply_to: rec.id,
      text: "y".repeat(2000), // 2 chunks
    });
    assert.equal(replied.status, 200);
    assert.equal(replied.body.id, rec.id);
    assert.equal(replied.body.message_id, "sent-4");
    assert.deepEqual(replied.body.message_ids, ["sent-4", "sent-5"]);

    // /typing reaches the transport; a missing channel_id is a 400.
    const typing = await apiPost(port, "typing", { channel_id: CHANNEL_ID });
    assert.equal(typing.status, 200);
    assert.equal(typing.body.ok, true);
    assert.ok(restCalls.some((c) => c.url.endsWith(`/channels/${CHANNEL_ID}/typing`) && c.init.method === "POST"));
    const badTyping = await apiPost(port, "typing", {});
    assert.equal(badTyping.status, 400);
  } finally {
    ctx.close();
    if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
    else process.env.DISCORD_BOT_TOKEN = savedEnv;
  }
});
