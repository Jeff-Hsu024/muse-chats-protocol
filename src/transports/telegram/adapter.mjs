/**
 * Telegram transport adapter for Twelve — STUB (mapping only).
 *
 * Telegram ingress (for the real implementation):
 * - grammY Bot, getUpdates long-poll: a worker thread holds the
 *   long-poll request open; the server holds it until an update
 *   arrives, so delivery is immediate, not interval polling.
 *   Spool each update to the durable queue BEFORE acknowledging it
 *   (spool-before-ack), so a crash never loses a message.
 * - Or a webhook: Telegram POSTs updates to our endpoint; same
 *   spool-before-ack rule applies.
 * Outbound is REST (sendMessage / sendDocument) with the bot token.
 * No public bot API exists for personal accounts — this is the
 * official Bot API route only.
 *
 * Until that is built, connect()/send()/reply()/openDm() throw.
 * mapTelegramMessageToCanonical is pure and ready to use.
 *
 * config: { token?, botUsername? } — botUsername (without '@') is
 * used for the mention check.
 */

// Best-effort registration with the shared core registry
// (src/core/transport.mjs); see the discord adapter for why this is
// a dynamic import instead of a static one.
try {
  const { registerTransport } = await import("../../core/transport.mjs");
  registerTransport("telegram", createTelegramTransport);
} catch {
  // Registry not present yet — adapter remains usable directly.
}

const NOT_IMPLEMENTED = "Telegram transport not implemented yet — see README";

/**
 * Map a Telegram message object to a canonical Message.
 * Sample input: { message_id, chat: { id, type }, from: { id,
 * username, first_name, last_name?, is_bot? }, text?, caption?,
 * date (unix seconds), reply_to_message? }.
 * chat.type 'private' => is_dm true, server_id null. Group /
 * supergroup / channel chats use the chat id as both server_id
 * and channel_id. mentioned is true when the text includes
 * '@<botUsername>' or the message replies to the bot.
 */
export function mapTelegramMessageToCanonical(msg, botUsername = null) {
  const chat = msg.chat ?? {};
  const from = msg.from ?? {};
  const isDm = chat.type === "private";
  const text = msg.text ?? msg.caption ?? "";
  const replyTo = msg.reply_to_message ?? null;

  let mentioned = false;
  if (botUsername) {
    if (text.includes(`@${botUsername}`)) mentioned = true;
    const replyFrom = replyTo?.from;
    if (
      replyFrom &&
      (replyFrom.username === botUsername || replyFrom.is_bot === true)
    ) {
      mentioned = true;
    }
  }

  return {
    platform: "telegram",
    platform_message_id: String(msg.message_id),
    channel_id: String(chat.id),
    server_id: isDm ? null : String(chat.id),
    is_dm: isDm,
    sender_id: String(from.id),
    sender_name: from.username ?? null,
    sender_display_name:
      [from.first_name, from.last_name].filter(Boolean).join(" ") ||
      from.username ||
      null,
    text,
    mentioned,
    reply_to: replyTo
      ? {
          message_id: String(replyTo.message_id),
          sender_id: String(replyTo.from?.id),
          sender_name: replyTo.from?.username ?? null,
          text: replyTo.text ?? replyTo.caption ?? "",
        }
      : null,
    // Attachments (photo/document/etc.) are not mapped yet; the
    // real transport will fill these from the Telegram objects.
    attachments: [],
    timestamp:
      msg.date != null ? new Date(msg.date * 1000).toISOString() : null,
  };
}

export function createTelegramTransport(config = {}) {
  const botUsername = config.botUsername ?? config.bot_username ?? null;
  let connected = false;
  let handler = null;

  return {
    platform: "telegram",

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
        msg && msg.platform === "telegram"
          ? msg
          : mapTelegramMessageToCanonical(msg, botUsername);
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
