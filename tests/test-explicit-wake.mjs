/**
 * Explicit Wake / attention routing tests (issue #2, revised) —
 * Node stdlib only, node:test. Replaces test-invocation.mjs and
 * test-a2a.mjs: the task orchestrator is gone, so there is no
 * envelope to parse, no invocation store, and no coordinator.
 *
 * Unit tests cover the pure wake helpers (src/core/wake.mjs);
 * server tests run live server instances behind mock Discord
 * gateways with a mock REST fetch, so no real Discord, no live
 * queue.db, no port 29302.
 *
 * Covers: any bot with an explicit @self enqueues (no peer
 * list — a stranger bot wakes exactly like a known peer); a bot
 * without @self blocked; a bot @everyone does not wake;
 * duplicate message id deduped; per-pair cooldown drops a rapid
 * second wake and admits one after it (short configured
 * cooldown, real clock, no long sleeps); greeting-only peer wake
 * suppressed; human @ and DM routing intact; bot DMs blocked;
 * /send wake_targets encodes as an explicit mention (and a
 * malformed list is a 400); a multi-instance peer-to-peer
 * exchange (wake -> reply waking back -> ordinary reply wakes
 * nobody, and a rapid second wake is cooled down).
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { createServer } from "../src/app/server.mjs";
import {
  mentionsSelf,
  isPeerWakeCandidate,
  wakeCooldownAdmit,
  encodeWakeTargets,
} from "../src/core/wake.mjs";

process.env.NO_PROXY = [
  ...(process.env.NO_PROXY || "").split(",").filter(Boolean),
  "127.0.0.1",
  "localhost",
].join(",");

const PEER_A = "1577877116727590912"; // Twelve
const PEER_B = "1577952098929348719"; // Ruler
const STRANGER = "111222333444555666";
const OWNER_ID = "607091249920475157";
const GUILD_ID = "1354053893012848691";
const CHANNEL_ID = "1354053893012848694";
const DM_CHANNEL_ID = "157790000000000001";
const BRIDGE_TOKEN = "test-bridge-token-123";
const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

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

/** Minimal mock Discord Gateway (WebSocket server), parameterized by bot id. */
class MockGateway {
  constructor({ botId, heartbeatInterval = 45000 } = {}) {
    this.botId = botId;
    this.heartbeatInterval = heartbeatInterval;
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
    const accept = crypto.createHash("sha1").update(key + WS_GUID).digest("base64");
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
    this.sendJson(conn, { op: 10, d: { heartbeat_interval: this.heartbeatInterval }, s: null, t: null });
  }

  parseFrames(conn, chunk) {
    conn.buffer = Buffer.concat([conn.buffer, chunk]);
    for (;;) {
      if (conn.buffer.length < 2) return;
      const fin = (conn.buffer[0] & 0x80) !== 0;
      const opcode = conn.buffer[0] & 0x0f;
      let len = conn.buffer[1] & 0x7f;
      let off = 2;
      if (len === 126) {
        if (conn.buffer.length < 4) return;
        len = conn.buffer.readUInt16BE(2);
        off = 4;
      } else if (len === 127) {
        if (conn.buffer.length < 10) return;
        len = Number(conn.buffer.readBigUInt64BE(2));
        off = 10;
      }
      const masked = (conn.buffer[1] & 0x80) !== 0;
      if (masked) off += 4;
      if (conn.buffer.length < off + len) return;
      let payload = conn.buffer.subarray(off, off + len);
      if (masked) {
        const mask = conn.buffer.subarray(off - 4, off);
        payload = Buffer.from(payload);
        for (let i = 0; i < payload.length; i++) payload[i] ^= mask[i % 4];
      }
      conn.buffer = conn.buffer.subarray(off + len);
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
      this.sendJson(conn, { op: 11, d: null });
    } else if (obj.op === 2) {
      this.sendJson(conn, {
        op: 0,
        s: this.nextSeq++,
        t: "READY",
        d: {
          session_id: "mock-session-1",
          resume_gateway_url: null,
          user: { id: this.botId, username: "Bot" },
        },
      });
    } else if (obj.op === 6) {
      this.sendJson(conn, { op: 0, s: this.nextSeq++, t: "RESUMED", d: {} });
    }
  }

  sendJson(conn, obj) {
    conn.socket.write(encodeFrame(1, Buffer.from(JSON.stringify(obj), "utf-8")));
  }

  dispatch(conn, event, data) {
    this.sendJson(conn, { op: 0, s: this.nextSeq++, t: event, d: data });
  }
}

function tempHome() {
  return fs.mkdtempSync(path.join(os.tmpdir(), "twelve-wake-"));
}

function writeSettings(home, wake) {
  fs.writeFileSync(
    path.join(home, "settings.json"),
    JSON.stringify({
      defaults: {
        who: { replies: "conversational", dms_from: "shared-servers" },
        greeting: { suppress_unaddressed: true },
        wake,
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

async function startInstance({ botId, wake }) {
  const gw = new MockGateway({ botId });
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeSettings(home, wake);
  const sent = [];
  let seq = 0;
  const fetchImpl = async (url, init = {}) => {
    if (url.endsWith("/users/@me")) {
      return { ok: true, status: 200, json: async () => ({ id: botId, username: "Bot", bot: true }), text: async () => "" };
    }
    if (url.endsWith("/gateway/bot")) {
      return { ok: true, status: 200, json: async () => ({ url: gw.url }), text: async () => "" };
    }
    if (url.includes("/channels/") && url.endsWith("/messages") && init.method === "POST") {
      const body = typeof init.body === "string" ? JSON.parse(init.body) : {};
      seq += 1;
      sent.push({ content: body.content ?? "", message_reference: body.message_reference ?? null });
      return { ok: true, status: 200, json: async () => ({ id: `sent-${seq}` }), text: async () => "" };
    }
    return { ok: true, status: 200, json: async () => ({}), text: async () => "" };
  };
  const fileConfig = {
    api_port: 29303,
    bridge_token: BRIDGE_TOKEN,
    bot_id: botId,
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
    transports: { discord: { enabled: true, gateway_url: gw.url } },
  };
  fs.writeFileSync(path.join(home, "config.json"), JSON.stringify(fileConfig, null, 1));
  const savedEnv = process.env.DISCORD_BOT_TOKEN;
  delete process.env.DISCORD_BOT_TOKEN;
  const config = {
    ...fileConfig,
    transports: { discord: { enabled: true, gateway_url: gw.url, fetch: fetchImpl } },
  };
  const ctx = await createServer({ home, config });
  await new Promise((r) => ctx.httpServer.listen(0, "127.0.0.1", r));
  const port = ctx.httpServer.address().port;
  const discord = ctx.transports.get("discord");
  await waitFor(() => discord.isGatewayConnected(), 5000);
  return {
    ctx,
    port,
    gw,
    sent,
    home,
    close: async () => {
      ctx.close();
      await gw.close();
      if (savedEnv === undefined) delete process.env.DISCORD_BOT_TOKEN;
      else process.env.DISCORD_BOT_TOKEN = savedEnv;
    },
  };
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

function rowCount(inst, status = null) {
  const where = status ? "WHERE status = ?" : "";
  const args = status ? [status] : [];
  return inst.ctx.db.prepare(`SELECT COUNT(*) AS n FROM messages ${where}`).get(...args).n;
}

let msgSeq = 0;
function guildMessage({ id, authorId, bot, content, mentions, mentionEveryone, guildId, channelId, replyTo }) {
  msgSeq += 1;
  return {
    id: id ?? `15779074109480${String(7000 + msgSeq).padStart(4, "0")}`,
    channel_id: channelId ?? CHANNEL_ID,
    guild_id: guildId === undefined ? GUILD_ID : guildId,
    content,
    timestamp: new Date().toISOString(),
    author: { id: authorId, username: "Bot", bot: Boolean(bot) },
    attachments: [],
    ...(mentions ? { mentions } : {}),
    ...(mentionEveryone ? { mention_everyone: true } : {}),
    ...(replyTo ? { referenced_message: replyTo } : {}),
  };
}

function deliver(inst, message) {
  inst.gw.dispatch(inst.gw.connections[0], "MESSAGE_CREATE", message);
}

// ---------------------------------------------------------------------------
// Pure helpers
// ---------------------------------------------------------------------------

test("wake: mentionsSelf needs an explicit @ of this bot, never @everyone", () => {
  assert.equal(mentionsSelf({ mentioned_user_ids: [PEER_A], text: "hi" }, PEER_A), true);
  assert.equal(mentionsSelf({ text: `hey <@${PEER_A}>, look` }, PEER_A), true);
  assert.equal(mentionsSelf({ text: `hey <@!${PEER_A}>, look` }, PEER_A), true);
  assert.equal(mentionsSelf({ mentioned_bot: true, text: "hi" }, PEER_A), true);
  assert.equal(mentionsSelf({ mention_everyone: true, text: "@everyone hi" }, PEER_A), false);
  // A bare mentioned flag set by @everyone must not count as
  // an explicit @self, even when a canonical record carries
  // the flag (the adapter sets it for @everyone too).
  assert.equal(
    mentionsSelf({ mentioned: true, mention_everyone: true, mentioned_user_ids: [], text: "@everyone hi" }, PEER_A),
    false,
  );
  assert.equal(
    mentionsSelf({ mentioned_bot: true, mention_everyone: true, mentioned_user_ids: [PEER_B], text: "@everyone hi" }, PEER_A),
    false,
  );
  // But an explicit @self alongside @everyone still counts.
  assert.equal(
    mentionsSelf({ mentioned: true, mention_everyone: true, mentioned_user_ids: [PEER_A], text: "@everyone hi" }, PEER_A),
    true,
  );
  assert.equal(mentionsSelf({ mentioned_user_ids: [PEER_B], text: "hi" }, PEER_A), false);
  assert.equal(mentionsSelf({ text: "hi" }, PEER_A), false);
  assert.equal(mentionsSelf(null, PEER_A), false);
});

test("wake: any bot sender with an explicit @self is a candidate — no peer list", () => {
  const settings = { wake: { cooldown_secs: 60 } };
  const base = { is_dm: false, sender_is_bot: true, sender_id: PEER_B, text: `<@${PEER_A}> check this`, mentioned_user_ids: [PEER_A] };
  assert.equal(isPeerWakeCandidate(base, settings, PEER_A).ok, true);
  // A bot this instance has never met wakes exactly like a
  // known peer: there is no allowlist to be on.
  assert.equal(isPeerWakeCandidate({ ...base, sender_id: STRANGER }, settings, PEER_A).ok, true);
  assert.equal(isPeerWakeCandidate({ ...base, mentioned_user_ids: [PEER_B] }, settings, PEER_A).ok, false);
  assert.equal(isPeerWakeCandidate({ ...base, mention_everyone: true, mentioned_user_ids: [] }, settings, PEER_A).ok, false);
  assert.equal(isPeerWakeCandidate({ ...base, is_dm: true }, settings, PEER_A).ok, false);
  assert.equal(isPeerWakeCandidate({ ...base, sender_is_bot: false }, settings, PEER_A).ok, false);
  assert.equal(isPeerWakeCandidate({ ...base, sender_id: "" }, settings, PEER_A).ok, false);
  // The settings argument is no longer consulted at all.
  assert.equal(isPeerWakeCandidate(base, undefined, PEER_A).ok, true);
  assert.equal(isPeerWakeCandidate(base, { wake: { peer_ids: [PEER_B] } }, PEER_A).ok, true);
});

test("wake: cooldown admits once, drops inside the window, admits after it", () => {
  const map = new Map();
  assert.equal(wakeCooldownAdmit(map, PEER_B, 1000, 60), true);
  assert.equal(wakeCooldownAdmit(map, PEER_B, 1010, 60), false);
  assert.equal(wakeCooldownAdmit(map, PEER_B, 1059, 60), false);
  assert.equal(wakeCooldownAdmit(map, PEER_B, 1060, 60), true);
  // A different peer has its own window.
  assert.equal(wakeCooldownAdmit(map, STRANGER, 1060, 60), true);
  // Cooldown 0 disables the limit.
  const open = new Map();
  assert.equal(wakeCooldownAdmit(open, PEER_B, 1, 0), true);
  assert.equal(wakeCooldownAdmit(open, PEER_B, 1, 0), true);
});

test("wake: encodeWakeTargets appends explicit mentions, validates ids", () => {
  assert.deepEqual(encodeWakeTargets("hello", [PEER_B]), { ok: true, text: `hello <@${PEER_B}>` });
  assert.deepEqual(encodeWakeTargets("", [PEER_B]), { ok: true, text: `<@${PEER_B}>` });
  assert.deepEqual(encodeWakeTargets("hi", []), { ok: true, text: "hi" });
  assert.deepEqual(encodeWakeTargets("hi", undefined), { ok: true, text: "hi" });
  // Already mentioned: not duplicated.
  assert.deepEqual(encodeWakeTargets(`hi <@${PEER_B}>`, [PEER_B]), { ok: true, text: `hi <@${PEER_B}>` });
  // Multiple targets, deduped.
  assert.deepEqual(
    encodeWakeTargets("hi", [PEER_B, PEER_A, PEER_B]),
    { ok: true, text: `hi <@${PEER_B}> <@${PEER_A}>` },
  );
  assert.equal(encodeWakeTargets("hi", "not-an-array").ok, false);
  assert.equal(encodeWakeTargets("hi", [123]).ok, false);
  assert.equal(encodeWakeTargets("hi", ["not-an-id"]).ok, false);
});

// ---------------------------------------------------------------------------
// Server: inbound gate
// ---------------------------------------------------------------------------

test("wake: any bot @self enqueues; no-@, @everyone, duplicate, greeting-only do not", async () => {
  const inst = await startInstance({ botId: PEER_A, wake: { cooldown_secs: 60 } });
  try {
    // 1. Peer wake with explicit @self enqueues (mentions array).
    deliver(inst, guildMessage({
      id: "157790741094807101",
      authorId: PEER_B,
      bot: true,
      content: `<@${PEER_A}> 你對這個方案有什麼看法？`,
      mentions: [{ id: PEER_A }],
    }));
    await waitFor(() => (rowCount(inst, "pending") === 1 ? true : null));
    assert.equal(rowCount(inst, "pending"), 1);

    // 2. Duplicate message id: no second row (queue dedupe).
    deliver(inst, guildMessage({
      id: "157790741094807101",
      authorId: PEER_B,
      bot: true,
      content: `<@${PEER_A}> 你對這個方案有什麼看法？`,
      mentions: [{ id: PEER_A }],
    }));
    await sleep(300);
    assert.equal(rowCount(inst), 1, "duplicate message id did not queue twice");

    // 3. A bot this instance has never met, with an explicit
    // @self: wakes exactly like a known peer — no allowlist.
    deliver(inst, guildMessage({ authorId: STRANGER, bot: true, content: `<@${PEER_A}> hey, check this` }));
    await waitFor(() => (rowCount(inst, "pending") === 2 ? true : null));
    assert.equal(rowCount(inst, "pending"), 2);
    // 4. Peer bot without an explicit @self: blocked.
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: "just chatting in the channel" }));
    // 5. Peer bot @everyone (no @self): does not wake.
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: "@everyone hello all", mentionEveryone: true }));
    // 6. Greeting-only peer wake: suppressed, no content to act on.
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: `<@${PEER_A}> 早安` }));
    await sleep(300);
    assert.equal(rowCount(inst), 2, "rejected peer messages did not queue");
  } finally {
    await inst.close();
  }
});

test("wake: per-pair cooldown drops a rapid second wake and admits one after it", async () => {
  const inst = await startInstance({ botId: PEER_A, wake: { cooldown_secs: 2 } });
  try {
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: `<@${PEER_A}> first question?` }));
    await waitFor(() => (rowCount(inst, "pending") === 1 ? true : null));
    // A second wake inside the 2s cooldown is dropped.
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: `<@${PEER_A}> second question?` }));
    await sleep(300);
    assert.equal(rowCount(inst), 1, "second wake inside cooldown did not queue");
    // After the cooldown, a new wake is admitted.
    await sleep(2200);
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: `<@${PEER_A}> third question?` }));
    await waitFor(() => (rowCount(inst, "pending") === 2 ? true : null));
    assert.equal(rowCount(inst, "pending"), 2);
  } finally {
    await inst.close();
  }
});

test("wake: no peer list at all — any bot @self wakes; human @ and DM routing intact; bot DMs blocked", async () => {
  const inst = await startInstance({ botId: PEER_A, wake: { cooldown_secs: 60 } });
  try {
    // A peer bot @-ing us enqueues with no list configured.
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: `<@${PEER_A}> are you there?` }));
    await waitFor(() => (rowCount(inst, "pending") === 1 ? true : null));
    // A bot without an explicit @self still does not wake.
    deliver(inst, guildMessage({ authorId: PEER_B, bot: true, content: "hello" }));
    await sleep(300);
    assert.equal(rowCount(inst), 1, "bot without @self did not wake");
    // A human @ still queues exactly once.
    deliver(inst, guildMessage({ authorId: OWNER_ID, bot: false, content: `hello <@${PEER_A}>, is the queue working?` }));
    await waitFor(() => (rowCount(inst, "pending") === 2 ? true : null));
    // A human DM still queues.
    deliver(inst, guildMessage({
      authorId: OWNER_ID,
      bot: false,
      content: "hi in DM",
      guildId: null,
      channelId: DM_CHANNEL_ID,
    }));
    await waitFor(() => (rowCount(inst, "pending") === 3 ? true : null));
    // A bot DM never wakes, even from a peer.
    deliver(inst, guildMessage({
      authorId: PEER_B,
      bot: true,
      content: `<@${PEER_A}> dm wake?`,
      guildId: null,
      channelId: DM_CHANNEL_ID,
    }));
    await sleep(300);
    assert.equal(rowCount(inst), 3, "bot DM did not wake");
  } finally {
    await inst.close();
  }
});

// ---------------------------------------------------------------------------
// Server: outbound encoding
// ---------------------------------------------------------------------------

test("wake: /send wake_targets encodes as an explicit mention; malformed list is a 400", async () => {
  const inst = await startInstance({ botId: PEER_A, wake: { cooldown_secs: 60 } });
  try {
    const res = await apiPost(inst.port, "send", {
      channel_id: CHANNEL_ID,
      text: "Ruler，你對這個方案有什麼看法？",
      wake_targets: [PEER_B],
    });
    assert.equal(res.status, 200, JSON.stringify(res.body));
    assert.equal(inst.sent.length, 1);
    assert.equal(inst.sent[0].content, `Ruler，你對這個方案有什麼看法？ <@${PEER_B}>`);
    // No wake_targets: ordinary group message, untouched.
    const plain = await apiPost(inst.port, "send", { channel_id: CHANNEL_ID, text: "just thinking out loud" });
    assert.equal(plain.status, 200);
    assert.equal(inst.sent[1].content, "just thinking out loud");
    // Already mentioned in the text: not duplicated.
    const dup = await apiPost(inst.port, "send", {
      channel_id: CHANNEL_ID,
      text: `hey <@${PEER_B}>`,
      wake_targets: [PEER_B],
    });
    assert.equal(dup.status, 200);
    assert.equal(inst.sent[2].content, `hey <@${PEER_B}>`);
    // Malformed wake_targets: 400, nothing sent.
    const bad = await apiPost(inst.port, "send", {
      channel_id: CHANNEL_ID,
      text: "hello",
      wake_targets: ["not-an-id"],
    });
    assert.equal(bad.status, 400, JSON.stringify(bad.body));
    const bad2 = await apiPost(inst.port, "send", {
      channel_id: CHANNEL_ID,
      text: "hello",
      wake_targets: PEER_B,
    });
    assert.equal(bad2.status, 400, JSON.stringify(bad2.body));
    assert.equal(inst.sent.length, 3, "rejected sends left nothing");
  } finally {
    await inst.close();
  }
});

// ---------------------------------------------------------------------------
// Multi-instance: peer-to-peer exchange
// ---------------------------------------------------------------------------

test("wake: peer-to-peer exchange across two instances — wake, reply waking back, then silence", async () => {
  const instA = await startInstance({ botId: PEER_A, wake: { cooldown_secs: 60 } });
  const instB = await startInstance({ botId: PEER_B, wake: { cooldown_secs: 60 } });
  try {
    // 1. A wakes B through /send wake_targets.
    const send = await apiPost(instA.port, "send", {
      channel_id: CHANNEL_ID,
      text: "Ruler，你對這個方案有什麼看法？",
      wake_targets: [PEER_B],
    });
    assert.equal(send.status, 200, JSON.stringify(send.body));
    assert.match(instA.sent[0].content, new RegExp(`<@${PEER_B}>`));
    // Discord delivers A's message to B; only B enqueues.
    deliver(instB, guildMessage({ authorId: PEER_A, bot: true, content: instA.sent[0].content }));
    await waitFor(() => (rowCount(instB, "pending") === 1 ? true : null));
    assert.equal(rowCount(instA), 0, "the sender does not wake itself");
    assert.equal(rowCount(instB, "pending"), 1);

    // 2. B claims it and replies, waking A back.
    const claimed = await apiGet(instB.port, "pending?limit=100");
    assert.equal(claimed.length, 1);
    const reply = await apiPost(instB.port, "reply", {
      in_reply_to: claimed[0].id,
      text: "主要問題是 Profile Restore，我覺得 Ruler 的經驗也有參考價值。",
      wake_targets: [PEER_A],
      claim_token: claimed[0].claim_token,
    });
    assert.equal(reply.status, 200, JSON.stringify(reply.body));
    assert.match(instB.sent[0].content, new RegExp(`<@${PEER_A}>`));
    deliver(instA, guildMessage({
      authorId: PEER_B,
      bot: true,
      content: instB.sent[0].content,
      replyTo: { id: "157790741094807301", author: { id: PEER_A }, content: instA.sent[0].content },
    }));
    await waitFor(() => (rowCount(instA, "pending") === 1 ? true : null));
    assert.equal(rowCount(instA, "pending"), 1, "B's reply woke A once");

    // 3. A answers with an ordinary reply (no wake_targets, no
    // @): B does not wake — a reply alone is correlation, not a
    // wake. And a rapid second wake from B is cooled down.
    const claimedA = await apiGet(instA.port, "pending?limit=100");
    assert.equal(claimedA.length, 1);
    const plain = await apiPost(instA.port, "reply", {
      in_reply_to: claimedA[0].id,
      text: "同意，先處理 Profile Restore。",
      claim_token: claimedA[0].claim_token,
    });
    assert.equal(plain.status, 200);
    assert.equal(instA.sent[1].content, "同意，先處理 Profile Restore。");
    deliver(instB, guildMessage({ authorId: PEER_A, bot: true, content: instA.sent[1].content }));
    deliver(instA, guildMessage({ authorId: PEER_B, bot: true, content: `<@${PEER_A}> 還有一個問題？` }));
    await sleep(300);
    assert.equal(rowCount(instB, "pending"), 0, "ordinary reply did not wake B");
    assert.equal(rowCount(instA, "pending"), 0, "rapid second wake from B was cooled down");
  } finally {
    await instA.close();
    await instB.close();
  }
});
