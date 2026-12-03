/**
 * WeChat transport adapter for Twelve — STUB (mapping only).
 *
 * WeChat ingress: Official Account webhook (messages from followers
 * POSTed as XML to our server) or Work WeChat (enterprise) callbacks.
 * There is NO public bot API for personal WeChat accounts — a
 * personal-account bot would need unofficial automation and is out
 * of scope. Only the Official Account / Work WeChat webhook routes
 * are viable, and outbound replies go through their respective
 * reply / customer-service-message APIs.
 *
 * Until that is built, connect()/send()/reply()/openDm() throw.
 * mapWechatMessageToCanonical is pure and ready to use.
 *
 * config: { token?, appId?, appSecret? } (unused while stubbed).
 */

// Best-effort registration with the shared core registry
// (src/core/transport.mjs); see the discord adapter for why this is
// a dynamic import instead of a static one.
try {
  const { registerTransport } = await import("../../core/transport.mjs");
  registerTransport("wechat", createWechatTransport);
} catch {
  // Registry not present yet — adapter remains usable directly.
}

const NOT_IMPLEMENTED = "WeChat transport not implemented yet — see README";

/**
 * Map a WeChat XML-parsed message object to a canonical Message.
 * Sample input: { MsgType: 'text', FromUserName, ToUserName,
 * Content, CreateTime (unix seconds), MsgId }.
 * Official Account messages are 1:1 with the follower, so is_dm
 * is always true, server_id is null, and channel_id is the sender's
 * OpenID (FromUserName). mentioned is true (a direct message to the
 * account is addressed to the bot).
 */
export function mapWechatMessageToCanonical(msg) {
  return {
    platform: "wechat",
    platform_message_id: String(msg.MsgId),
    channel_id: String(msg.FromUserName),
    server_id: null,
    is_dm: true,
    sender_id: String(msg.FromUserName),
    sender_name: String(msg.FromUserName),
    sender_display_name: null,
    text: msg.MsgType === "text" ? (msg.Content ?? "") : "",
    mentioned: true,
    reply_to: null,
    attachments: [],
    timestamp:
      msg.CreateTime != null
        ? new Date(msg.CreateTime * 1000).toISOString()
        : null,
  };
}

export function createWechatTransport(config = {}) {
  let connected = false;
  let handler = null;

  return {
    platform: "wechat",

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
        msg && msg.platform === "wechat"
          ? msg
          : mapWechatMessageToCanonical(msg);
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
