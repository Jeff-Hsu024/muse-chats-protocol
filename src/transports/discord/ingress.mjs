/**
 * Discord Gateway ingress — WebSocket client + session
 * lifecycle, extracted from the legacy standalone gateway.mjs.
 *
 * This is the ingress half of the Discord transport: it holds one
 * Discord Gateway WebSocket open and pushes MESSAGE_CREATE events to
 * the adapter, which maps them to canonical Messages and hands them
 * to server.mjs's enqueueMessage. REST (identity, sending, DMs)
 * stays in ./adapter.mjs.
 *
 * Behaviour carried over from the legacy gateway (OpenClaw-style):
 * - Hello / heartbeat / Identify / Resume / InvalidSession /
 *   Reconnect, PresenceUpdate online after READY.
 * - Exponential-backoff reconnect (max 50 attempts), resume with
 *   session id + sequence, fresh Identify after 3 failed resumes.
 * - Fatal close codes (4004, 4010-4014) stop reconnecting; the
 *   outer loop retries with a fresh Identify 60s later, so a bad
 *   token never causes a tight loop.
 * - Token wait: with no token the loop waits, re-checking every
 *   60s; a changed token restarts the session.
 * - Own-message skip, dedup, settings gating and the queue itself
 *   are NOT here — server.mjs owns enqueueing.
 *
 * The WebSocket client is hand-rolled on node:http / node:tls /
 * node:net because Node's global WebSocket ignores the egress proxy
 * in this VM (direct wss closes with 1006); when HTTPS_PROXY is set
 * it CONNECT-tunnels through the proxy, otherwise it connects
 * directly. Proxy credentials are never logged. `ws:` URLs connect
 * without TLS (used by tests against a local mock gateway);
 * `wss:` URLs use TLS.
 *
 * Node stdlib only. Importing this module starts nothing.
 */

import http from "node:http";
import net from "node:net";
import tls from "node:tls";
import crypto from "node:crypto";
import { URL } from "node:url";

import { resolveIdentityName } from "../../core/identity.mjs";

export const DEFAULT_GATEWAY_URL = "wss://gateway.discord.gg/?v=10&encoding=json";

// Intents: Guilds (1) | GuildMessages (512) | GuildMessageReactions
// (1024) | DirectMessages (4096) | MessageContent (32768) = 38401
// MessageContent is a PRIVILEGED intent: it must be switched on in
// the Developer Portal (application → Bot → Privileged Gateway
// Intents → Message Content Intent), or the bot receives message
// events with empty text and can never reply to anything.
export const DEFAULT_INTENTS = 1 | 512 | 1024 | 4096 | 32768;

export const MAX_RECONNECT_ATTEMPTS = 50;
export const RESUME_FAILURE_THRESHOLD = 3;

const OP = {
  Dispatch: 0,
  Heartbeat: 1,
  Identify: 2,
  PresenceUpdate: 3,
  Resume: 6,
  Reconnect: 7,
  InvalidSession: 9,
  Hello: 10,
  HeartbeatAck: 11,
};

const FATAL_CLOSE_CODES = new Set([4004, 4010, 4011, 4012, 4013, 4014]);
const CONNECT_TIMEOUT_MS = 15000;
// Bound on waiting for Hello after the WebSocket opens: if
// Discord accepts the connection but never sends Hello, no
// heartbeat ever starts and the client would sit silently
// forever, dropping every message until an external restart.
const HELLO_TIMEOUT_MS = 15000;

// ---------------------------------------------------------------------------
// Proxy-aware WebSocket client (stdlib only)
// ---------------------------------------------------------------------------

function proxyFor(host) {
  const proxyUrl =
    process.env.HTTPS_PROXY ||
    process.env.https_proxy ||
    process.env.HTTP_PROXY ||
    process.env.http_proxy;
  if (!proxyUrl) return null;
  const noProxy = (process.env.NO_PROXY || process.env.no_proxy || "")
    .split(",")
    .map((s) => s.trim())
    .filter(Boolean);
  if (noProxy.some((entry) => host === entry || host.endsWith(entry.replace(/^\./, ".")))) {
    return null;
  }
  try {
    return new URL(proxyUrl);
  } catch {
    return null;
  }
}

function connectTunnel(proxy, targetHost, targetPort) {
  return new Promise((resolve, reject) => {
    const sock = net.connect({ host: proxy.hostname, port: Number(proxy.port || 80) });
    const onError = (err) => reject(err);
    sock.once("error", onError);
    sock.once("connect", () => {
      const headers = [
        `CONNECT ${targetHost}:${targetPort} HTTP/1.1`,
        `Host: ${targetHost}:${targetPort}`,
      ];
      if (proxy.username || proxy.password) {
        const creds = Buffer.from(
          `${decodeURIComponent(proxy.username)}:${decodeURIComponent(proxy.password)}`,
        ).toString("base64");
        headers.push(`Proxy-Authorization: Basic ${creds}`);
      }
      headers.push("", "");
      sock.write(headers.join("\r\n"));
      let buf = Buffer.alloc(0);
      const onData = (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        const end = buf.indexOf("\r\n\r\n");
        if (end === -1) return;
        const head = buf.slice(0, end).toString("utf-8");
        const status = Number((head.split("\r\n")[0].match(/HTTP\/\S+ (\d+)/) || [])[1]);
        sock.off("data", onData);
        sock.off("error", onError);
        if (status === 200) {
          const rest = buf.slice(end + 4);
          if (rest.length) sock.unshift(rest);
          resolve(sock);
        } else {
          sock.destroy();
          reject(new Error(`proxy CONNECT rejected with HTTP ${status}`));
        }
      };
      sock.on("data", onData);
    });
  });
}

class RawWebSocket {
  constructor(url, log) {
    this.url = new URL(url);
    this.log = log;
    this.socket = null;
    this.buffer = Buffer.alloc(0);
    this.fragments = [];
    this.handlers = { open: [], message: [], close: [], error: [] };
    this.closed = false;
  }

  on(event, fn) {
    this.handlers[event].push(fn);
  }
  emit(event, ...args) {
    for (const fn of this.handlers[event] || []) {
      try {
        fn(...args);
      } catch (err) {
        this.log(`ws handler error: ${err.message}`);
      }
    }
  }

  async connect() {
    const host = this.url.hostname;
    const isTls = this.url.protocol !== "ws:";
    const port = Number(this.url.port || (isTls ? 443 : 80));
    const proxy = proxyFor(host);
    let raw;
    if (proxy) {
      raw = await connectTunnel(proxy, host, port);
    } else {
      raw = net.connect({ host, port });
      await new Promise((resolve, reject) => {
        raw.once("connect", resolve);
        raw.once("error", reject);
      });
    }
    // TLS handshake (wss only), bounded so a hung handshake cannot
    // stall the reconnect loop forever.
    if (isTls) {
      let settled = false;
      const sock = tls.connect({ socket: raw, servername: host });
      this.socket = sock;
      await new Promise((resolve, reject) => {
        const timer = setTimeout(() => {
          if (settled) return;
          settled = true;
          try {
            sock.destroy();
          } catch {
            /* ignore */
          }
          reject(new Error("tls handshake timed out"));
        }, CONNECT_TIMEOUT_MS);
        timer.unref?.();
        sock.once("secureConnect", () => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          resolve();
        });
        sock.once("error", (err) => {
          if (settled) return;
          settled = true;
          clearTimeout(timer);
          reject(err);
        });
      });
    } else {
      this.socket = raw;
    }
    // WebSocket handshake.
    const key = crypto.randomBytes(16).toString("base64");
    const reqPath = `${this.url.pathname}${this.url.search}`;
    this.socket.write(
      [
        `GET ${reqPath} HTTP/1.1`,
        `Host: ${host}`,
        "Upgrade: websocket",
        "Connection: Upgrade",
        `Sec-WebSocket-Key: ${key}`,
        "Sec-WebSocket-Version: 13",
        "",
        "",
      ].join("\r\n"),
    );
    await new Promise((resolve, reject) => {
      let buf = Buffer.alloc(0);
      const onData = (chunk) => {
        buf = Buffer.concat([buf, chunk]);
        const end = buf.indexOf("\r\n\r\n");
        if (end === -1) return;
        const head = buf.slice(0, end).toString("utf-8");
        const status = Number((head.split("\r\n")[0].match(/HTTP\/\S+ (\d+)/) || [])[1]);
        this.socket.off("data", onData);
        if (status === 101) {
          const rest = buf.slice(end + 4);
          if (rest.length) this.buffer = Buffer.concat([this.buffer, rest]);
          resolve();
        } else {
          reject(new Error(`websocket handshake rejected with HTTP ${status}`));
        }
      };
      this.socket.on("data", onData);
      this.socket.once("error", reject);
    });
    this.socket.on("data", (chunk) => this.onData(chunk));
    this.socket.on("close", () => this.emitClose(1006, ""));
    this.socket.on("error", (err) => this.emit("error", err));
    // A frame (typically Hello) can arrive in the same TCP chunk as
    // the 101 response and was buffered during the handshake; drain
    // it now instead of waiting for the next chunk. (The legacy
    // gateway shared this latent race — real Discord sends the two
    // in separate segments, so it never bit in production — but a
    // fast local server coalesces them and the client would sit
    // forever waiting for a Hello it already holds.)
    if (this.buffer.length) this.onData(Buffer.alloc(0));
    this.emit("open");
  }

  onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    for (;;) {
      if (this.buffer.length < 2) return;
      const b0 = this.buffer[0];
      const b1 = this.buffer[1];
      const fin = (b0 & 0x80) !== 0;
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
      // Server frames are unmasked; if masked, skip the 4-byte key.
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
      if (opcode === 9) {
        // Ping -> Pong.
        this.sendFrame(10, payload);
      } else if (opcode === 8) {
        const code = payload.length >= 2 ? payload.readUInt16BE(0) : 1005;
        const reason = payload.length > 2 ? payload.slice(2).toString("utf-8") : "";
        this.emitClose(code, reason);
        return;
      } else if (opcode === 0) {
        this.fragments.push(payload);
        if (fin) {
          const msg = Buffer.concat(this.fragments).toString("utf-8");
          this.fragments = [];
          this.emit("message", msg);
        }
      } else if (opcode === 1) {
        if (fin) {
          this.emit("message", payload.toString("utf-8"));
        } else {
          this.fragments = [payload];
        }
      }
      // Opcode 2 (binary) is not used by the Discord Gateway; ignore it.
    }
  }

  sendFrame(opcode, payload) {
    if (!this.socket || this.socket.destroyed) return;
    const mask = crypto.randomBytes(4);
    const len = payload.length;
    let header;
    if (len < 126) {
      header = Buffer.from([0x80 | opcode, 0x80 | len]);
    } else if (len < 65536) {
      header = Buffer.alloc(4);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 126;
      header.writeUInt16BE(len, 2);
    } else {
      header = Buffer.alloc(10);
      header[0] = 0x80 | opcode;
      header[1] = 0x80 | 127;
      header.writeBigUInt64BE(BigInt(len), 2);
    }
    const masked = Buffer.from(payload);
    for (let i = 0; i < masked.length; i++) masked[i] ^= mask[i % 4];
    this.socket.write(Buffer.concat([header, mask, masked]));
  }

  sendText(text) {
    this.sendFrame(1, Buffer.from(text, "utf-8"));
  }

  emitClose(code, reason) {
    if (this.closed) return;
    this.closed = true;
    this.emit("close", code, reason);
  }

  close(code = 1000, reason = "") {
    if (!this.socket || this.socket.destroyed) return;
    try {
      const payload = Buffer.alloc(2 + Buffer.byteLength(reason));
      payload.writeUInt16BE(code, 0);
      payload.write(reason, 2, "utf-8");
      this.sendFrame(8, payload);
    } catch {
      /* already closing */
    }
    this.socket.destroy();
  }
}

// ---------------------------------------------------------------------------
// Gateway session lifecycle
// ---------------------------------------------------------------------------

/**
 * Create a Discord Gateway ingress client.
 *
 * @param {Object} options
 * @param {() => string|null} options.getToken — current bot token
 *   (without the "Bot " prefix), or null while none is configured.
 *   Called on every loop iteration, so a rotated token is picked up
 *   without a restart.
 * @param {string} [options.gatewayUrl] — gateway base URL (default
 *   wss://gateway.discord.gg/?v=10&encoding=json). Tests point it
 *   at a local mock gateway (ws://).
 * @param {number} [options.intents] — gateway intents (default 38401).
 * @param {number} [options.helloTimeoutMs] — how long to wait for
 *   Hello after the WebSocket opens before reconnecting (default
 *   15000). Tests pass a short value.
 * @param {(msg: string) => void} [options.log] — log sink.
 * @param {(data: Object) => void} options.onMessageCreate — raw
 *   MESSAGE_CREATE event data (`d`).
 * @param {(info: { sessionId: string|null, user: Object }) => void}
 *   [options.onReady] — READY dispatch.
 * @param {() => void} [options.onResumed] — RESUMED dispatch.
 * @param {(code: number) => void} [options.onFatal] — a fatal close
 *   code (or max reconnect attempts) stopped reconnecting.
 * @returns {{ start: () => void, stop: () => void,
 *   isConnected: () => boolean, isFatal: () => boolean }}
 */
export function createGatewayClient(options = {}) {
  const getToken =
    typeof options.getToken === "function" ? options.getToken : () => options.token ?? null;
  const gatewayUrl = options.gatewayUrl || DEFAULT_GATEWAY_URL;
  const intents = options.intents ?? DEFAULT_INTENTS;
  // The name this setup calls itself (config.identity.name); used
  // for the Gateway Identify properties. Never hardcoded — a setup
  // that copies this repo must not inherit another bot's name.
  const identityName = resolveIdentityName(options);
  const helloTimeoutMs = options.helloTimeoutMs ?? HELLO_TIMEOUT_MS;
  const log =
    typeof options.log === "function"
      ? options.log
      : (msg) => console.log(`[discord-gateway] ${msg}`);
  const onMessageCreate =
    typeof options.onMessageCreate === "function" ? options.onMessageCreate : () => {};
  const onReady = typeof options.onReady === "function" ? options.onReady : () => {};
  const onResumed = typeof options.onResumed === "function" ? options.onResumed : () => {};
  const onFatal = typeof options.onFatal === "function" ? options.onFatal : () => {};

  const state = {
    ws: null,
    seq: null,
    sessionId: null,
    resumeGatewayUrl: null,
    heartbeatTimer: null,
    firstHeartbeatTimer: null,
    helloTimer: null,
    lastHeartbeatAck: true,
    isConnected: false,
    isConnecting: false,
    shouldReconnect: true,
    reconnectAttempts: 0,
    consecutiveResumeFailures: 0,
    reconnectTimer: null,
    token: null,
    fatal: false,
    running: false,
  };

  // Interruptible sleeps: stop() resolves every pending sleep at
  // once, so the outer loop exits promptly instead of waiting out
  // a 60s token-wait.
  const sleepers = new Set();
  function sleep(ms) {
    return new Promise((resolve) => {
      const entry = { resolve, timer: null };
      entry.timer = setTimeout(() => {
        sleepers.delete(entry);
        resolve();
      }, ms);
      entry.timer.unref?.();
      sleepers.add(entry);
    });
  }
  function wakeSleepers() {
    for (const entry of sleepers) {
      clearTimeout(entry.timer);
      entry.resolve();
    }
    sleepers.clear();
  }

  function stopHeartbeat() {
    clearTimeout(state.heartbeatTimer);
    clearTimeout(state.firstHeartbeatTimer);
    state.heartbeatTimer = null;
    state.firstHeartbeatTimer = null;
  }

  function stopHelloTimer() {
    clearTimeout(state.helloTimer);
    state.helloTimer = null;
  }

  function stopReconnectTimer() {
    clearTimeout(state.reconnectTimer);
    state.reconnectTimer = null;
  }

  function closeSocket() {
    try {
      state.ws?.close();
    } catch {
      /* ignore */
    }
    state.ws = null;
    state.isConnecting = false;
    state.isConnected = false;
  }

  function gwSend(payload) {
    if (!state.ws) throw new Error("gateway socket is not open");
    const text = JSON.stringify(payload);
    if (Buffer.byteLength(text, "utf-8") > 4096) {
      throw new Error("gateway payload exceeds 4096 bytes");
    }
    state.ws.sendText(text);
  }

  function sendHeartbeat() {
    if (!state.ws) return;
    state.lastHeartbeatAck = false;
    try {
      gwSend({ op: OP.Heartbeat, d: state.seq });
    } catch (err) {
      log(`heartbeat send failed: ${err.message}`);
    }
  }

  function scheduleHeartbeatCycle(intervalMs) {
    state.heartbeatTimer = setTimeout(() => {
      state.heartbeatTimer = null;
      if (!state.lastHeartbeatAck) {
        log("heartbeat ACK timeout; reconnecting (zombie)");
        scheduleReconnect({ reason: "zombie", preferResume: true });
        return;
      }
      sendHeartbeat();
      scheduleHeartbeatCycle(intervalMs);
    }, intervalMs);
    state.heartbeatTimer.unref?.();
  }

  function resetSessionState() {
    state.sessionId = null;
    state.resumeGatewayUrl = null;
    state.seq = null;
    state.consecutiveResumeFailures = 0;
  }

  function getResumeState() {
    return state.sessionId && state.seq !== null
      ? { sessionId: state.sessionId, sequence: state.seq }
      : null;
  }

  function markFatal(code) {
    if (state.fatal) return;
    state.fatal = true;
    try {
      onFatal(code);
    } catch (err) {
      log(`onFatal handler error: ${err.message}`);
    }
  }

  function scheduleReconnect({ reason, preferResume, closeCode, minDelayMs = 0 }) {
    if (!state.shouldReconnect) return;
    stopHeartbeat();
    stopHelloTimer();
    stopReconnectTimer();
    closeSocket();
    state.reconnectAttempts += 1;
    if (state.reconnectAttempts > MAX_RECONNECT_ATTEMPTS) {
      log(`max reconnect attempts (${MAX_RECONNECT_ATTEMPTS}) reached; giving up until token changes`);
      markFatal(0);
      return;
    }
    let shouldResume = preferResume && getResumeState() !== null;
    if (shouldResume && state.consecutiveResumeFailures >= RESUME_FAILURE_THRESHOLD) {
      resetSessionState();
      shouldResume = false;
      log(`forcing fresh IDENTIFY after ${RESUME_FAILURE_THRESHOLD} failed resume attempts`);
    }
    if (shouldResume) state.consecutiveResumeFailures += 1;
    else state.consecutiveResumeFailures = 0;
    const delay = Math.max(
      minDelayMs,
      Math.min(30000, 1000 * 2 ** Math.min(state.reconnectAttempts, 5)),
    );
    log(`gateway reconnect in ${delay}ms (reason=${reason}, resume=${shouldResume})`);
    state.reconnectTimer = setTimeout(() => {
      state.reconnectTimer = null;
      connectGateway(shouldResume);
    }, delay);
    state.reconnectTimer.unref?.();
  }

  function handleDispatch(payload) {
    const event = payload.t;
    const data = payload.d || {};
    if (event === "READY") {
      state.sessionId = data.session_id || null;
      state.resumeGatewayUrl = data.resume_gateway_url || null;
      state.reconnectAttempts = 0;
      state.consecutiveResumeFailures = 0;
      state.isConnected = true;
      const user = data.user || {};
      log(`gateway READY: @${user.username || "?"} (id ${user.id || "?"}) session=${state.sessionId ? "set" : "none"}`);
      try {
        gwSend({
          op: OP.PresenceUpdate,
          d: {
            since: null,
            activities: [{ name: "in jokernov discord", type: 0 }],
            status: "online",
            afk: false,
          },
        });
      } catch (err) {
        log(`presence update failed: ${err.message}`);
      }
      try {
        onReady({ sessionId: state.sessionId, user });
      } catch (err) {
        log(`onReady handler error: ${err.message}`);
      }
      return;
    }
    if (event === "RESUMED") {
      state.reconnectAttempts = 0;
      state.consecutiveResumeFailures = 0;
      state.isConnected = true;
      log("gateway RESUMED");
      try {
        onResumed();
      } catch (err) {
        log(`onResumed handler error: ${err.message}`);
      }
      return;
    }
    if (event !== "MESSAGE_CREATE") return;
    try {
      onMessageCreate(data);
    } catch (err) {
      log(`message handler error: ${err.message}`);
    }
  }

  async function connectGateway(resume = false) {
    stopReconnectTimer();
    stopHeartbeat();
    stopHelloTimer();
    if (state.isConnecting) return;
    state.isConnecting = true;
    state.lastHeartbeatAck = true;
    // Per-connection flag: Hello can already have arrived (and
    // been handled) before connect() returns, when the frame rode
    // in the same TCP chunk as the 101 response — see the
    // handshake-buffer drain in RawWebSocket.connect(). The
    // Hello timeout below must not fire for a Hello we already
    // hold.
    let helloSeen = false;
    const baseUrl = resume && state.resumeGatewayUrl ? state.resumeGatewayUrl : gatewayUrl;
    const url = baseUrl.includes("?") ? baseUrl : `${baseUrl}?v=10&encoding=json`;
    const ws = new RawWebSocket(url, log);
    state.ws = ws;
    state.isConnected = false;

    ws.on("open", () => {
      if (ws !== state.ws) return;
      state.isConnecting = false;
      log("gateway websocket opened");
    });

    ws.on("message", (text) => {
      if (ws !== state.ws) return;
      let payload;
      try {
        payload = JSON.parse(text);
      } catch {
        log("invalid gateway payload; ignoring");
        return;
      }
      if (payload.s !== null && payload.s !== undefined) state.seq = payload.s;
      switch (payload.op) {
        case OP.Hello: {
          helloSeen = true;
          stopHelloTimer();
          const intervalMs = Number(payload.d?.heartbeat_interval) || 45000;
          stopHeartbeat();
          state.firstHeartbeatTimer = setTimeout(() => {
            state.firstHeartbeatTimer = null;
            sendHeartbeat();
            scheduleHeartbeatCycle(intervalMs);
          }, Math.max(0, intervalMs * Math.random()));
          state.firstHeartbeatTimer.unref?.();
          const resumeState = resume ? getResumeState() : null;
          if (resumeState) {
            try {
              gwSend({
                op: OP.Resume,
                d: {
                  token: state.token,
                  session_id: resumeState.sessionId,
                  seq: resumeState.sequence,
                },
              });
            } catch (err) {
              log(`resume send failed: ${err.message}`);
            }
          } else {
            try {
              gwSend({
                op: OP.Identify,
                d: {
                  token: state.token,
                  intents,
                  properties: { os: process.platform, browser: identityName, device: identityName },
                },
              });
            } catch (err) {
              log(`identify send failed: ${err.message}`);
              scheduleReconnect({ reason: "identify", preferResume: false });
            }
          }
          break;
        }
        case OP.HeartbeatAck:
          state.lastHeartbeatAck = true;
          break;
        case OP.Heartbeat:
          sendHeartbeat();
          break;
        case OP.Dispatch:
          handleDispatch(payload);
          break;
        case OP.InvalidSession:
          if (!payload.d) resetSessionState();
          scheduleReconnect({
            reason: "invalid-session",
            preferResume: Boolean(payload.d),
            minDelayMs: 1000 + Math.floor(Math.random() * 4000),
          });
          break;
        case OP.Reconnect:
          scheduleReconnect({ reason: "reconnect-opcode", preferResume: true });
          break;
        default:
          break;
      }
    });

    ws.on("close", (code, reason) => {
      if (ws !== state.ws) return;
      stopHeartbeat();
      stopHelloTimer();
      state.isConnecting = false;
      state.isConnected = false;
      log(`gateway websocket closed: code=${code}${reason ? ` reason=${String(reason).slice(0, 120)}` : ""}`);
      if (!state.shouldReconnect) return;
      if (FATAL_CLOSE_CODES.has(code)) {
        state.shouldReconnect = false;
        state.fatal = true;
        log(`fatal gateway close code ${code}; not reconnecting until token changes`);
        markFatal(code);
        return;
      }
      const canResume = code !== 4007;
      if (!canResume) resetSessionState();
      scheduleReconnect({ reason: "close", preferResume: canResume, closeCode: code });
    });

    ws.on("error", (err) => {
      if (ws !== state.ws) return;
      log(`gateway websocket error: ${err?.message || err}`);
    });

    try {
      await ws.connect();
      // The socket is open. If Hello never arrives, the heartbeat
      // cycle above never starts and the heartbeat-ACK timeout
      // cannot save us either — bound the wait and reconnect
      // through the normal path. (helloSeen covers a Hello that
      // arrived with the 101 response and was already handled.)
      if (!helloSeen) {
        state.helloTimer = setTimeout(() => {
          state.helloTimer = null;
          if (ws !== state.ws || helloSeen) return;
          log(`no Hello within ${helloTimeoutMs}ms; reconnecting`);
          scheduleReconnect({ reason: "hello-timeout", preferResume: Boolean(getResumeState()) });
        }, helloTimeoutMs);
        state.helloTimer.unref?.();
      }
    } catch (err) {
      if (ws !== state.ws) return;
      state.isConnecting = false;
      log(`gateway connect failed: ${err?.message || err}`);
      scheduleReconnect({ reason: "close", preferResume: Boolean(getResumeState()) });
    }
  }

  // Outer loop (legacy gatewayLoop): wait for a token, connect, and
  // watch for token changes or a fatal stop, then retry fresh.
  async function runLoop() {
    let announcedWaiting = false;
    while (state.running) {
      const token = getToken();
      if (!token) {
        state.token = null;
        if (!announcedWaiting) {
          log("no bot token present; waiting (re-check every 60s)");
          announcedWaiting = true;
        }
        await sleep(60000);
        continue;
      }
      announcedWaiting = false;
      state.token = token;
      state.shouldReconnect = true;
      state.fatal = false;
      state.reconnectAttempts = 0;
      state.consecutiveResumeFailures = 0;
      connectGateway(false);
      for (;;) {
        await sleep(10000);
        if (!state.running) return;
        const current = getToken();
        if (current !== token) {
          log("bot token changed/removed; returning to wait loop");
          closeSocket();
          break;
        }
        if (state.fatal) {
          log("gateway stopped (fatal); waiting 60s before re-checking token");
          closeSocket();
          await sleep(60000);
          break;
        }
      }
    }
  }

  function start() {
    if (state.running) return;
    state.running = true;
    runLoop().catch((err) => {
      log(`gateway loop error: ${err.message}`);
    });
  }

  function stop() {
    state.running = false;
    state.shouldReconnect = false;
    wakeSleepers();
    stopReconnectTimer();
    stopHeartbeat();
    stopHelloTimer();
    closeSocket();
    state.reconnectAttempts = 0;
    state.consecutiveResumeFailures = 0;
    state.fatal = false;
  }

  return {
    start,
    stop,
    isConnected: () => state.isConnected,
    isFatal: () => state.fatal,
  };
}
