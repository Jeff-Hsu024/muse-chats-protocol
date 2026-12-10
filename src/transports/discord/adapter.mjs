import { readFileSync, statSync } from "node:fs";
import path from "node:path";

import { discordUserAgent, resolveIdentityName } from "../../core/identity.mjs";
import {
  createGatewayClient,
  DEFAULT_GATEWAY_URL,
  DEFAULT_INTENTS,
} from "./ingress.mjs";

/**
 * Discord transport adapter — connects this agent to Discord.
 *
 * Implements the shared transport interface:
 *   { platform, connect(), disconnect(), send(destination, text, opts),
 *     reply(message, text, opts), openDm(userId), onMessage(handler),
 *     isConnected(), isGatewayConnected(), isGatewayFatal() }
 * plus the optional detailed-send surface (sendAll / replyAll,
 * resolving to every chunk's message id) and typing(channelId).
 *
 * Ingress is owned here via ./ingress.mjs: connect() starts the
 * Discord Gateway WebSocket (MESSAGE_CREATE -> mapDiscordMessageToCanonical
 * -> the onMessage handler). This adapter also owns the REST side
 * (identity check, sending, opening DMs) and the raw-Discord <->
 * canonical-Message mapping.
 *
 * Canonical Message shape (see task contract):
 *   { platform, platform_message_id, channel_id, server_id, is_dm,
 *     sender_id, sender_name, sender_display_name, sender_is_bot,
 *     text, mentioned, mentioned_user_ids, mention_everyone,
 *     reply_to, attachments, timestamp }
 * All ids are STRINGS — Discord snowflakes exceed the JS safe integer,
 * so never Number() them.
 *
 * config: { token, tokenProvider, bot_id, identity?, api_base?, fetch?,
 *           gateway_url?, ingress?, log? }
 *   token         Bot token WITHOUT the "Bot " prefix (added at send time).
 *   tokenProvider () => current token (or null). When given, the
 *                 Gateway loop re-reads the token, waits while none
 *                 is configured, and restarts on rotation — the
 *                 legacy gatewayLoop behaviour.
 *   bot_id        Bot user id string (for the mention check); filled in from
 *                 GET /users/@me on connect() when not supplied.
 *   identity      { name } — this setup's name (config.identity.name).
 *                 Used for the Discord User-Agent and the Gateway
 *                 Identify properties; when absent the neutral
 *                 fallback from src/core/identity.mjs is used.
 *   api_base      Default https://discord.com/api/v10
 *   fetch         Optional fetch implementation override (used by tests).
 *   gateway_url   Gateway WebSocket URL override (default
 *                 wss://gateway.discord.gg/?v=10&encoding=json).
 *                 Tests point it at a local mock gateway (ws://).
 *   ingress       Set false to skip the Gateway WebSocket (REST-only
 *                 transport, e.g. unit tests of the send path).
 *   log           Optional log sink.
 */

// Registration with the shared core registry (src/core/transport.mjs).
// Each adapter self-registers on load via a dynamic import, so the
// registry itself is what createTransport() consults.
try {
  const { registerTransport } = await import("../../core/transport.mjs");
  registerTransport("discord", createDiscordTransport);
} catch {
  // Registry not present — adapter remains usable directly.
}

export const DISCORD_API_BASE = "https://discord.com/api/v10";
export const MAX_CHUNK_CHARS = 1900;
export const MAX_SEND_FILE_BYTES = 25 * 1024 * 1024; // 25 MB, same cap as the server's send path

/** Code-point-safe split (first chunk carries files). */
export function splitText(text, maxChars = MAX_CHUNK_CHARS) {
  const chars = Array.from(text ?? "");
  if (chars.length === 0) return [""];
  const chunks = [];
  for (let i = 0; i < chars.length; i += maxChars) {
    chunks.push(chars.slice(i, i + maxChars).join(""));
  }
  return chunks;
}

/**
 * Map a raw Discord MESSAGE_CREATE object to a canonical Message.
 * @param {object} msg Raw Discord message (gateway event `d`).
 * @param {string|number} botId Bot user id, for the mention check.
 */
export function mapDiscordMessageToCanonical(msg, botId) {
  const botIdStr = botId == null ? null : String(botId);
  const author = msg.author ?? {};
  const content = msg.content ?? "";
  const referenced = msg.referenced_message ?? null;
  // Item 1+2: Discord marks bot authors (including webhook authors)
  // with author.bot. A bot's @ of this bot never counts as addressed,
  // so `mentioned` is only derived for human senders.
  const senderIsBot = author.bot === true;

  // Mentioned if the content pings the bot (<@id> / <@!id>), if the
  // mentions array lists the bot, if the message @-everyone, or if
  // this message replies to one of the bot's own messages — and only
  // when a human sent it.
  // Explicit mentions are also carried verbatim (mentioned_user_ids)
  // so the harness can tell "@ me" from "@ another bot": a human
  // message that @s only someone else is addressed to them, not us.
  const mentionedUserIds = [];
  const addMentioned = (id) => {
    if (id == null) return;
    const s = String(id);
    if (s && !mentionedUserIds.includes(s)) mentionedUserIds.push(s);
  };
  if (Array.isArray(msg.mentions)) {
    for (const m of msg.mentions) addMentioned(m?.id);
  }
  for (const m of content.matchAll(/<@!?(\d+)>/g)) addMentioned(m[1]);
  const mentionEveryone = msg.mention_everyone === true;
  let mentioned = false;
  if (botIdStr && !senderIsBot) {
    if (
      content.includes(`<@${botIdStr}>`) ||
      content.includes(`<@!${botIdStr}>`)
    ) {
      mentioned = true;
    }
    if (Array.isArray(msg.mentions)) {
      if (msg.mentions.some((m) => String(m.id) === botIdStr)) mentioned = true;
    }
    if (mentionEveryone) mentioned = true;
    if (referenced?.author && String(referenced.author.id) === botIdStr) {
      mentioned = true;
    }
  }

  return {
    platform: "discord",
    platform_message_id: String(msg.id),
    channel_id: String(msg.channel_id),
    server_id: msg.guild_id == null ? null : String(msg.guild_id),
    is_dm: msg.guild_id == null,
    sender_id: String(author.id),
    sender_name: author.username ?? null,
    sender_display_name:
      author.global_name ?? author.display_name ?? author.username ?? null,
    sender_is_bot: senderIsBot,
    text: content,
    mentioned,
    mentioned_user_ids: mentionedUserIds,
    mention_everyone: mentionEveryone,
    reply_to: referenced
      ? {
          message_id: String(referenced.id),
          sender_id: String(referenced.author?.id),
          sender_name: referenced.author?.username ?? null,
          text: referenced.content ?? "",
        }
      : null,
    attachments: (msg.attachments ?? []).map((a) => ({
      id: String(a.id),
      filename: a.filename,
      content_type: a.content_type ?? null,
      size: a.size,
      url: a.url,
      local_path: null,
      downloaded: false,
    })),
    timestamp: msg.timestamp ?? null,
  };
}

/**
 * Pure builder for a Discord send payload from a canonical Message.
 * Builds a *reply* to that message: message_reference points at the
 * canonical message's platform id. Pass opts.reply_to_message_id to
 * override, or opts.reply_to_message_id = null to send a plain
 * (non-reply) message to the same channel.
 * Returns { channel_id, content, message_reference } where
 * message_reference is { message_id } or null.
 */
export function buildReplyPayload(message, text, opts = {}) {
  const replyTo =
    opts.reply_to_message_id !== undefined
      ? opts.reply_to_message_id
      : message?.platform_message_id ?? null;
  return {
    channel_id: String(message.channel_id),
    content: text,
    message_reference:
      replyTo == null ? null : { message_id: String(replyTo) },
  };
}

/**
 * Map a canonical Message + new text to the Discord REST send payload.
 * Same shape as buildReplyPayload: a reply to the canonical message
 * in its channel ({ channel_id, content, message_reference }).
 */
export function mapCanonicalToDiscordSend(message, text) {
  return buildReplyPayload(message, text);
}

export function createDiscordTransport(config = {}) {
  const fixedToken = config.token ?? null;
  const tokenProvider =
    typeof config.tokenProvider === "function" ? config.tokenProvider : null;
  const apiBase = (config.api_base ?? DISCORD_API_BASE).replace(/\/$/, "");
  // This setup's name (config.identity.name); drives the Discord
  // User-Agent and the Gateway Identify properties. Never hardcoded.
  const identityName = resolveIdentityName(config);
  const userAgent = discordUserAgent(identityName);
  const fetchImpl =
    config.fetch ?? (typeof fetch === "function" ? fetch : null);
  const log =
    typeof config.log === "function"
      ? config.log
      : (msg) => console.log(`[discord] ${msg}`);
  let botId = config.bot_id == null ? null : String(config.bot_id);
  let connected = false;
  let handler = null;
  let gatewayClient = null;

  /** Current token: fixed config value, else the provider (rotation-aware). */
  function currentToken() {
    return fixedToken ?? tokenProvider?.() ?? null;
  }

  function requireFetch() {
    if (!fetchImpl) throw new Error("Discord transport: no fetch available");
    return fetchImpl;
  }

  /**
   * One request with a single retry on Discord 429 (rate limit):
   * wait out Retry-After (capped at 10s) and try once more. A 429
   * means the request was rejected, not processed, so the retry
   * cannot duplicate a message. Other failures throw immediately.
   */
  async function requestWithRetry(makeRequest) {
    let res = await makeRequest();
    if (res?.status === 429) {
      let waitMs = 1000;
      try {
        const raw = res.headers?.get?.("retry-after");
        const retryAfter = raw == null ? NaN : Number(raw);
        if (Number.isFinite(retryAfter) && retryAfter >= 0) {
          waitMs = Math.min(retryAfter * 1000, 10000);
        }
      } catch {
        /* fall through with the 1s default */
      }
      await new Promise((r) => setTimeout(r, waitMs));
      res = await makeRequest();
    }
    return res;
  }

  async function api(path, { method = "GET", body, signal } = {}) {
    const t = currentToken();
    if (!t) throw new Error("Discord transport: token missing");
    const res = await requestWithRetry(() =>
      requireFetch()(`${apiBase}${path}`, {
        method,
        headers: {
          Authorization: `Bot ${t}`,
          "User-Agent": userAgent,
          ...(body !== undefined ? { "Content-Type": "application/json" } : {}),
        },
        ...(body !== undefined ? { body: JSON.stringify(body) } : {}),
        ...(signal ? { signal } : {}),
      }),
    );
    if (!res.ok) {
      const detail = await res.text().catch(() => "");
      throw new Error(
        `Discord API ${method} ${path} failed: ${res.status}${detail ? ` ${detail}` : ""}`,
      );
    }
    return res.json();
  }

  async function sendJson(channelId, content, replyToMessageId) {
    const body = { content };
    if (replyToMessageId != null) {
      body.message_reference = { message_id: String(replyToMessageId) };
    }
    return api(`/channels/${channelId}/messages`, {
      method: "POST",
      body,
    });
  }

  async function sendMultipart(channelId, content, replyToMessageId, files) {
    // Files ride on the first chunk only (live gateway behaviour).
    // Node 24 provides global FormData/Blob; file bytes are read here.
    const form = new FormData();
    const payload = { content };
    if (replyToMessageId != null) {
      payload.message_reference = { message_id: String(replyToMessageId) };
    }
    form.append("payload_json", JSON.stringify(payload));
    files.forEach((filePath, i) => {
      const stat = statSync(filePath);
      if (stat.size > MAX_SEND_FILE_BYTES) {
        throw new Error(`file exceeds 25 MB: ${filePath}`);
      }
      form.append(
        `files[${i}]`,
        new Blob([readFileSync(filePath)]),
        path.basename(filePath),
      );
    });
    const res = await requestWithRetry(() =>
      requireFetch()(`${apiBase}/channels/${channelId}/messages`, {
        method: "POST",
        headers: { Authorization: `Bot ${currentToken()}`, "User-Agent": userAgent },
        body: form,
      }),
    );
    if (!res.ok) {
      const detail = await res.text().catch(() => "");
      throw new Error(
        `Discord API POST /channels/${channelId}/messages failed: ${res.status}${detail ? ` ${detail}` : ""}`,
      );
    }
    return res.json();
  }

  const transport = {
    platform: "discord",

    /**
     * Start the transport: verify identity over REST (best-effort —
     * a 401 here does not throw, the Gateway confirms the token on
     * Identify, like the legacy gatewayLoop), fetch the Gateway URL
     * (best-effort, default on failure), then start the Gateway
     * WebSocket ingress loop in the background and resolve. The loop
     * waits when no token is configured yet (tokenProvider) and
     * restarts on token rotation; connect() itself never blocks on
     * READY, so the HTTP API comes up even while Discord is still
     * connecting. Throws only when no token source exists at all.
     */
    async connect() {
      if (!currentToken() && !tokenProvider) {
        throw new Error("Discord transport: token missing");
      }
      let me = null;
      if (currentToken()) {
        try {
          me = await api("/users/@me", { signal: AbortSignal.timeout(15000) });
          if (me?.id != null) botId = String(me.id);
        } catch (err) {
          log(`discord identity check failed: ${err.message}; gateway will confirm on Identify`);
        }
      }
      let gatewayUrl = config.gateway_url || DEFAULT_GATEWAY_URL;
      if (currentToken()) {
        try {
          const info = await api("/gateway/bot", { signal: AbortSignal.timeout(15000) });
          if (info?.url) gatewayUrl = info.url;
        } catch {
          log("GET /gateway/bot failed; using default gateway URL");
        }
      }
      if (config.ingress !== false) {
        gatewayClient = createGatewayClient({
          getToken: () => currentToken(),
          gatewayUrl,
          intents: config.intents ?? DEFAULT_INTENTS,
          identity: config.identity,
          log,
          onMessageCreate: (msg) => {
            transport.deliverCanonical(msg);
          },
          onReady: ({ user } = {}) => {
            if (user?.id != null && !botId) botId = String(user.id);
          },
        });
        gatewayClient.start();
      }
      connected = true;
      return me;
    },

    disconnect() {
      try {
        gatewayClient?.stop();
      } catch {
        /* ignore */
      }
      gatewayClient = null;
      connected = false;
    },

    isConnected() {
      return connected;
    },

    /** True once the Gateway WebSocket is READY/RESUMED. */
    isGatewayConnected() {
      return gatewayClient ? gatewayClient.isConnected() : false;
    },

    /** True after a fatal close code (e.g. 4004) stopped reconnecting. */
    isGatewayFatal() {
      return gatewayClient ? gatewayClient.isFatal() : false;
    },

    onMessage(nextHandler) {
      handler = nextHandler;
    },

    /**
     * Deliver an already-canonical Message to the registered handler.
     * This is the wiring point for the Gateway ingress (ingress.mjs):
     * the Gateway maps each MESSAGE_CREATE to canonical form
     * (mapDiscordMessageToCanonical) and calls deliverCanonical(canonical).
     * For convenience it also accepts a raw Discord message object
     * (one with author/content and no `platform` field) and maps it
     * first. Returns whatever the handler returns, or undefined when
     * no handler is set.
     */
    deliverCanonical(msg) {
      if (!handler) return undefined;
      const canonical =
        msg && msg.platform === "discord"
          ? msg
          : mapDiscordMessageToCanonical(msg, botId);
      return handler(canonical);
    },

    /**
     * Send text to a Place ({channel_id}) or {channel_id}, chunk by
     * chunk. Text >1900 chars is split code-point-safe (first chunk
     * carries opts.files, if any). opts.reply_to_message_id turns
     * the first chunk into a reply. opts.files is an array of local
     * file paths; any file >25 MB is rejected before anything is
     * sent. Resolves to the created message ids (string|null per
     * chunk, in send order) — the full chunk list, so callers can
     * confirm a multi-chunk send landed completely.
     */
    async sendAll(destination, text, opts = {}) {
      const channelId = destination?.channel_id;
      if (!channelId) {
        throw new Error("Discord transport send: destination.channel_id missing");
      }
      if (!currentToken()) throw new Error("Discord transport: token missing");
      const files = opts.files ?? [];
      if (files.length > 0) {
        // Fail fast on oversize files before sending chunk 1.
        for (const filePath of files) {
          if (statSync(filePath).size > MAX_SEND_FILE_BYTES) {
            throw new Error(`file exceeds 25 MB: ${filePath}`);
          }
        }
      }
      const chunks = splitText(text ?? "");
      const ids = [];
      for (let i = 0; i < chunks.length; i++) {
        const replyTo = i === 0 ? (opts.reply_to_message_id ?? null) : null;
        let created;
        try {
          if (i === 0 && files.length > 0) {
            created = await sendMultipart(channelId, chunks[i], replyTo, files);
          } else {
            created = await sendJson(channelId, chunks[i], replyTo);
          }
        } catch (err) {
          // A multi-chunk send that died part-way: attach the ids
          // that already landed so the caller can report (and a
          // retry can account for) the chunks already sent.
          err.sentIds = [...ids];
          throw err;
        }
        ids.push(created?.id != null ? String(created.id) : null);
      }
      return ids;
    },

    /**
     * Send text, resolving to the first chunk's message id only.
     * Backwards-compatible surface: existing callers keep getting
     * exactly the id they got before sendAll existed.
     */
    async send(destination, text, opts = {}) {
      const ids = await transport.sendAll(destination, text, opts);
      return ids.length > 0 ? ids[0] : null;
    },

    /**
     * Reply to a canonical Message in its channel, resolving to
     * every chunk's message id (see sendAll).
     */
    async replyAll(message, text, opts = {}) {
      return transport.sendAll(
        { channel_id: message.channel_id },
        text,
        { ...opts, reply_to_message_id: message.platform_message_id },
      );
    },

    /**
     * Reply to a canonical Message in its channel (first chunk id).
     */
    async reply(message, text, opts = {}) {
      const ids = await transport.replyAll(message, text, opts);
      return ids.length > 0 ? ids[0] : null;
    },

    /**
     * Trigger the "typing…" indicator in a channel
     * (POST /channels/{id}/typing). Discord shows it for ~10s or
     * until a message lands. The endpoint answers 204 with no
     * body, so success is judged on the status alone. Resolves
     * true; throws on a missing token / channel or an API error.
     */
    async typing(channelId) {
      if (!channelId) {
        throw new Error("Discord transport typing: channel_id missing");
      }
      const t = currentToken();
      if (!t) throw new Error("Discord transport: token missing");
      const res = await requireFetch()(`${apiBase}/channels/${channelId}/typing`, {
        method: "POST",
        headers: { Authorization: `Bot ${t}`, "User-Agent": userAgent },
      });
      if (!res.ok) {
        const detail = await res.text().catch(() => "");
        throw new Error(
          `Discord API POST /channels/${channelId}/typing failed: ${res.status}${detail ? ` ${detail}` : ""}`,
        );
      }
      return true;
    },

    /** Open (or fetch) a DM channel with a user; returns channel id string. */
    async openDm(userId) {
      if (!currentToken()) throw new Error("Discord transport: token missing");
      const channel = await api("/users/@me/channels", {
        method: "POST",
        body: { recipient_id: String(userId) },
      });
      return String(channel.id);
    },
  };

  return transport;
}
