/**
 * LINE transport adapter for Twelve — STUB (mapping only).
 *
 * LINE ingress: webhook events. LINE POSTs message events to our
 * webhook endpoint; each event carries a replyToken that is
 * SINGLE-USE and expires quickly (about a minute) — a reply must
 * use it promptly, or fall back to the push API (which needs the
 * user/group/room id and a channel access token). There is no
 * long-poll / Gateway equivalent; the webhook is the only ingress.
 * The replyToken is NOT part of the canonical Message (the contract
 * has no field for it), so the real transport must keep it alongside
 * the queued canonical message until the reply is sent.
 *
 * Until that is built, connect()/send()/reply()/openDm() throw.
 * mapLineEventToCanonical is pure and ready to use.
 *
 * config: { channelAccessToken?, channelSecret? } (unused while stubbed).
 */

// Best-effort registration with the shared core registry
// (src/core/transport.mjs); see the discord adapter for why this is
// a dynamic import instead of a static one.
try {
  const { registerTransport } = await import("../../core/transport.mjs");
  registerTransport("line", createLineTransport);
} catch {
  // Registry not present yet — adapter remains usable directly.
}

const NOT_IMPLEMENTED = "LINE transport not implemented yet — see README";

/**
 * Map a LINE message event to a canonical Message.
 * Sample input: { type: 'message', replyToken, source: { type,
 * userId, groupId?, roomId? }, message: { type: 'text', id?, text },
 * timestamp (unix ms) }.
 * source.type 'user' => is_dm true (1:1 chat), server_id null,
 * channel_id = userId. 'group'/'room' => server_id and channel_id
 * are the groupId/roomId. mentioned is true when the text includes
 * '@bot' or the event is in a 1:1 chat. LINE events carry no sender
 * display name — that needs a separate profile API call, so
 * sender_display_name is null and sender_name is the userId.
 */
export function mapLineEventToCanonical(event) {
  const source = event.source ?? {};
  const message = event.message ?? {};
  const isDm = source.type === "user";
  const serverId = isDm
    ? null
    : (source.groupId ?? source.roomId ?? null);
  const channelId = isDm
    ? source.userId
    : (source.groupId ?? source.roomId ?? source.userId);
  const text = message.type === "text" ? (message.text ?? "") : "";
  const mentioned = isDm || text.includes("@bot");

  return {
    platform: "line",
    platform_message_id:
      message.id != null
        ? String(message.id)
        : `line-${event.timestamp ?? Date.now()}-${source.userId ?? "unknown"}`,
    channel_id: channelId == null ? null : String(channelId),
    server_id: serverId == null ? null : String(serverId),
    is_dm: isDm,
    sender_id: source.userId == null ? null : String(source.userId),
    sender_name: source.userId ?? null,
    sender_display_name: null,
    text,
    mentioned,
    // LINE message events carry no reply-to; replyToken is held
    // outside the canonical message (see header comment).
    reply_to: null,
    attachments: [],
    timestamp:
      event.timestamp != null
        ? new Date(event.timestamp).toISOString()
        : null,
  };
}

export function createLineTransport(config = {}) {
  let connected = false;
  let handler = null;

  return {
    platform: "line",

    async connect() {
      throw new Error(NOT_IMPLEMENTED);
    },

    disconnect() {
      connected = false;
    },

    isConnected() {
      return connected;
    },

    onMessage(nextHandler) {
      handler = nextHandler;
    },

    /** Wiring point for later: deliver a canonical Message to the handler. */
    deliverCanonical(msg) {
      if (!handler) return undefined;
      const canonical =
        msg && msg.platform === "line" ? msg : mapLineEventToCanonical(msg);
      return handler(canonical);
    },

    async send() {
      throw new Error(NOT_IMPLEMENTED);
    },

    async reply() {
      throw new Error(NOT_IMPLEMENTED);
    },

    async openDm() {
      throw new Error(NOT_IMPLEMENTED);
    },
  };
}
