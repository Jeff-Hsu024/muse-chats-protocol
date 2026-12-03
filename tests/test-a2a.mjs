/**
 * Agent-to-agent invocation integration test (issue #2) — Node
 * stdlib only, node:test. Three live server instances (coordinator
 * Zero, worker A Twelve, worker B Ruler) behind mock Discord
 * gateways with a mock REST fetch, so no real Discord, no live
 * queue.db, no port 29302.
 *
 * Covers dispatch -> execution result -> terminal silence end to
 * end: coordinator sends an explicit task to worker A; only A gets
 * one eligible queue item; worker B stays idle; a correlated
 * result wakes the coordinator once; the coordinator's ordinary
 * final announcement wakes no bot. Rejects unauthorized sender,
 * wrong recipient, malformed envelope, duplicate invocation
 * (including a new Discord message ID), stale result, and
 * exhausted budget before queueing. Also covers the default (a2a
 * off): zero wake for bot messages, human @ routing intact.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import http from "node:http";
import crypto from "node:crypto";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { createServer } from "../src/app/server.mjs";

process.env.NO_PROXY = [
  ...(process.env.NO_PROXY || "").split(",").filter(Boolean),
  "127.0.0.1",
  "localhost",
].join(",");

const COORD = "1466464950602957036"; // Zero (coordinator)
const WORKER_A = "1577877116727590912"; // Twelve
const WORKER_B = "1577952098929348719"; // Ruler
const OWNER_ID = "607091249920475157";
const GUILD_ID = "1354053893012848691";
const CHANNEL_ID = "1354053893012848694";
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
  return fs.mkdtempSync(path.join(os.tmpdir(), "twelve-a2a-"));
}

function writeSettings(home, a2a) {
  fs.writeFileSync(
    path.join(home, "settings.json"),
    JSON.stringify({
      defaults: {
        who: { replies: "conversational", dms_from: "shared-servers" },
        greeting: { suppress_unaddressed: true },
        a2a,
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

const A2A_ON = {
  mode: "coordinator",
  coordinator_id: COORD,
  worker_ids: [WORKER_A, WORKER_B],
  max_invocations_per_task: 10,
};

async function startInstance({ botId, a2a }) {
  const gw = new MockGateway({ botId });
  await gw.listen();
  const home = tempHome();
  fs.writeFileSync(path.join(home, "bot_token.txt"), "fake-token");
  writeSettings(home, a2a);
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

function invCount(inst, taskId = null) {
  if (taskId) return inst.ctx.db.prepare("SELECT COUNT(*) AS n FROM invocations WHERE task_id = ?").get(taskId).n;
  return inst.ctx.db.prepare("SELECT COUNT(*) AS n FROM invocations").get().n;
}

let msgSeq = 0;
function guildMessage({ id, authorId, bot, content }) {
  msgSeq += 1;
  return {
    id: id ?? `15779074109480${String(7000 + msgSeq).padStart(4, "0")}`,
    channel_id: CHANNEL_ID,
    guild_id: GUILD_ID,
    content,
    timestamp: new Date().toISOString(),
    author: { id: authorId, username: "Bot", bot: Boolean(bot) },
    attachments: [],
  };
}

function deliver(inst, message) {
  inst.gw.dispatch(inst.gw.connections[0], "MESSAGE_CREATE", message);
}

function envelope(kind, overrides = {}) {
  const obj = {
    kind,
    to: WORKER_A,
    task_id: "task-1",
    invocation_id: "inv-1",
    parent_id: null,
    correlation_id: null,
    terminal: false,
    payload: { text: "review the deploy plan" },
    ...overrides,
  };
  return `\`\`\`twelve-invoke\n${JSON.stringify(obj)}\n\`\`\``;
}

test("a2a: dispatch -> result -> terminal silence across three instances", async () => {
  const coord = await startInstance({ botId: COORD, a2a: A2A_ON });
  const workerA = await startInstance({ botId: WORKER_A, a2a: A2A_ON });
  const workerB = await startInstance({ botId: WORKER_B, a2a: A2A_ON });
  try {
    // 1. Coordinator dispatches a task to worker A.
    const dispatchText = envelope("task");
    const send = await apiPost(coord.port, "send", { channel_id: CHANNEL_ID, text: dispatchText });
    assert.equal(send.status, 200, JSON.stringify(send.body));
    assert.equal(coord.sent.length, 1);
    assert.equal(coord.sent[0].content, dispatchText);
    assert.equal(invCount(coord, "task-1"), 1, "coordinator recorded the dispatch");

    // 2. Discord delivers it to both workers; only A enqueues.
    const taskMsg = guildMessage({ id: "157790741094807101", authorId: COORD, bot: true, content: dispatchText });
    deliver(workerA, taskMsg);
    deliver(workerB, taskMsg);
    await waitFor(() => (rowCount(workerA, "pending") === 1 ? true : null));
    assert.equal(rowCount(workerA, "pending"), 1);
    assert.equal(rowCount(workerB), 0, "worker B stays idle");
    assert.equal(invCount(workerA, "task-1"), 1);

    // 2b. Duplicates are rejected before queueing: same Discord
    // message again, and a NEW message id with the same
    // invocation_id.
    deliver(workerA, taskMsg);
    deliver(workerA, guildMessage({ id: "157790741094807102", authorId: COORD, bot: true, content: dispatchText }));
    await sleep(300);
    assert.equal(rowCount(workerA), 1, "duplicate invocation did not queue twice");

    // 2c. Rejections: wrong recipient, unauthorized sender,
    // malformed envelope, ordinary bot greeting — none queue.
    deliver(workerA, guildMessage({ authorId: COORD, bot: true, content: envelope("task", { to: WORKER_B, invocation_id: "inv-wrong" }) }));
    deliver(workerA, guildMessage({ authorId: "111222333444555666", bot: true, content: envelope("task", { invocation_id: "inv-stranger" }) }));
    deliver(workerA, guildMessage({ authorId: COORD, bot: true, content: "```twelve-invoke\n{not json\n```" }));
    deliver(workerA, guildMessage({ authorId: COORD, bot: true, content: "hello workers" }));
    await sleep(300);
    assert.equal(rowCount(workerA), 1, "rejected envelopes did not queue");

    // 3. Worker A claims the task and sends a correlated result.
    const claimed = await apiGet(workerA.port, "pending?limit=100");
    assert.equal(claimed.length, 1);
    const resultText = envelope("result", {
      to: COORD,
      invocation_id: "inv-2",
      correlation_id: "inv-1",
      terminal: true,
      payload: { ok: true, summary: "plan looks good" },
    });
    const reply = await apiPost(workerA.port, "reply", {
      in_reply_to: claimed[0].id,
      text: resultText,
      claim_token: claimed[0].claim_token,
    });
    assert.equal(reply.status, 200, JSON.stringify(reply.body));
    assert.equal(workerA.sent.length, 1);
    assert.equal(workerA.sent[0].content, resultText);
    assert.equal(rowCount(workerA, "replied"), 1);

    // 4. Discord delivers the result to the coordinator: one wake.
    const resultMsg = guildMessage({ id: "157790741094807201", authorId: WORKER_A, bot: true, content: resultText });
    deliver(coord, resultMsg);
    await waitFor(() => (rowCount(coord, "pending") === 1 ? true : null));
    assert.equal(rowCount(coord, "pending"), 1, "correlated result wakes coordinator once");
    assert.equal(invCount(coord, "task-1"), 2);

    // 4b. Duplicate result (new message id, same invocation_id)
    // and a stale result (unknown correlation) do not wake again.
    deliver(coord, guildMessage({ id: "157790741094807202", authorId: WORKER_A, bot: true, content: resultText }));
    deliver(coord, guildMessage({
      authorId: WORKER_A,
      bot: true,
      content: envelope("result", { to: COORD, invocation_id: "inv-9", correlation_id: "inv-nope", terminal: true }),
    }));
    await sleep(300);
    assert.equal(rowCount(coord), 1, "duplicate/stale results did not wake again");

    // 5. Terminal silence: the coordinator's ordinary final
    // announcement wakes no bot, and a further result for the
    // terminal task is rejected.
    const announce = await apiPost(coord.port, "send", { channel_id: CHANNEL_ID, text: "@everyone plan approved, thanks all" });
    assert.equal(announce.status, 200);
    const announceText = coord.sent[coord.sent.length - 1].content;
    assert.equal(announceText, "@everyone plan approved, thanks all");
    deliver(workerA, guildMessage({ authorId: COORD, bot: true, content: announceText }));
    deliver(workerB, guildMessage({ authorId: COORD, bot: true, content: announceText }));
    deliver(coord, guildMessage({
      authorId: WORKER_A,
      bot: true,
      content: envelope("result", { to: COORD, invocation_id: "inv-10", correlation_id: "inv-1", terminal: true }),
    }));
    await sleep(300);
    assert.equal(rowCount(workerA), 1, "announcement did not wake worker A");
    assert.equal(rowCount(workerB), 0, "announcement did not wake worker B");
    assert.equal(rowCount(coord), 1, "late result for terminal task did not wake coordinator");

    // 6. Budget: with max 2 per task, a follow-up dispatch after
    // dispatch + result is rejected by the coordinator before
    // sending, and dropped by the worker if delivered anyway.
    writeSettings(coord.home, { ...A2A_ON, max_invocations_per_task: 2 });
    writeSettings(workerA.home, { ...A2A_ON, max_invocations_per_task: 2 });
    const task2 = envelope("task", { task_id: "task-2", invocation_id: "inv-21", payload: { text: "second job" } });
    assert.equal((await apiPost(coord.port, "send", { channel_id: CHANNEL_ID, text: task2 })).status, 200);
    deliver(workerA, guildMessage({ authorId: COORD, bot: true, content: task2 }));
    await waitFor(() => (rowCount(workerA, "pending") === 1 ? true : null));
    const claimed2 = await apiGet(workerA.port, "pending?limit=100");
    assert.equal(claimed2.length, 1);
    const result2 = envelope("result", {
      to: COORD,
      task_id: "task-2",
      invocation_id: "inv-22",
      correlation_id: "inv-21",
      terminal: false,
      payload: { partial: true },
    });
    assert.equal(
      (await apiPost(workerA.port, "reply", { in_reply_to: claimed2[0].id, text: result2, claim_token: claimed2[0].claim_token })).status,
      200,
    );
    deliver(coord, guildMessage({ authorId: WORKER_A, bot: true, content: result2 }));
    await waitFor(() => (invCount(coord, "task-2") === 2 ? true : null));
    // Third invocation for task-2: coordinator refuses to send.
    const followUp = envelope("task", { task_id: "task-2", invocation_id: "inv-23", parent_id: "inv-21", payload: { text: "follow-up" } });
    const over = await apiPost(coord.port, "send", { channel_id: CHANNEL_ID, text: followUp });
    assert.equal(over.status, 409, JSON.stringify(over.body));
    assert.match(over.body.error, /budget/);
    // …and worker A drops it even if it arrives.
    deliver(workerA, guildMessage({ authorId: COORD, bot: true, content: followUp }));
    await sleep(300);
    assert.equal(rowCount(workerA, "pending"), 0, "budget-exhausted dispatch did not queue");
  } finally {
    await coord.close();
    await workerA.close();
    await workerB.close();
  }
});

test("a2a: default mode (off) produces zero wake for bot messages; human @ still routes", async () => {
  const inst = await startInstance({ botId: WORKER_A, a2a: { mode: "off", coordinator_id: "", worker_ids: [], max_invocations_per_task: 10 } });
  try {
    // A bot task envelope and a bot greeting: nothing queues.
    deliver(inst, guildMessage({ authorId: COORD, bot: true, content: envelope("task") }));
    deliver(inst, guildMessage({ authorId: COORD, bot: true, content: "hello" }));
    await sleep(300);
    assert.equal(rowCount(inst), 0);
    assert.equal(invCount(inst), 0);
    // A human @ still queues exactly once.
    deliver(inst, guildMessage({ authorId: OWNER_ID, bot: false, content: `hello <@${WORKER_A}>, is the queue working?` }));
    await waitFor(() => (rowCount(inst, "pending") === 1 ? true : null));
    assert.equal(rowCount(inst, "pending"), 1);
  } finally {
    await inst.close();
  }
});
