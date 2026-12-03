/**
 * Canonical message types for Twelve — platform-neutral.
 *
 * Every transport (Discord, Telegram, Line, WeChat, ...) converts its
 * native message into a canonical Message before it enters the queue,
 * and converts a canonical Place back into a native destination when
 * sending. All ids are digit STRINGS, never Number(): Discord
 * snowflakes exceed the JS safe integer (2^53-1), so Number() loses
 * precision. See the test for '1577935859003424850'.
 *
 * Node stdlib only; no imports.
 */

/**
 * @typedef {Object} Attachment
 * @property {string|null} id
 * @property {string|null} filename
 * @property {string|null} content_type
 * @property {number|null} size — bytes
 * @property {string|null} url — remote URL to download from
 * @property {string|null} local_path — path after download, if any
 * @property {boolean} downloaded
 */

/**
 * @typedef {Object} ReplyTo
 * @property {string} message_id
 * @property {string|null} sender_id
 * @property {string|null} sender_name
 * @property {string|null} text
 */

/**
 * @typedef {Object} Message — canonical message, the only shape the
 * queue and the agent core ever see.
 * @property {string} platform — e.g. 'discord' (default), 'telegram'
 * @property {string|null} platform_message_id — native id, as a string
 * @property {string|null} channel_id
 * @property {string|null} server_id — guild / group id, null for DMs
 * @property {boolean} is_dm
 * @property {string|null} sender_id
 * @property {string|null} sender_name
 * @property {string|null} sender_display_name
 * @property {boolean} [sender_is_bot] — true when the sender is a bot
 *   (Discord author.bot, also set on webhook authors). Bot senders
 *   never enqueue (item 1) and their @ never counts as addressed
 *   (item 2); defaults to false when absent.
 * @property {boolean} [mentioned_other_bot] — a human sender
 *   explicitly @-mentioned a bot other than self (Discord mentions
 *   entry with bot:true and an id != bot_id). A message that
 *   addresses another bot is not for self; defaults to false.
 * @property {boolean} [bot_addressed] — a bot sender @-mentioned
 *   self or replied to one of self's messages. Only meaningful for
 *   bot senders; bot senders never enqueue at all (item 1), so this
 *   is an ingress-time signal only. For human senders, the item-3
 *   greeting short-circuit lives in isGreetingOnly (settings.mjs).
 *   Defaults to false.
 * @property {string} text
 * @property {boolean} mentioned — Twelve was mentioned / addressed
 * @property {string[]} [mentioned_user_ids] — explicit user mentions
 *   in the message (Discord `mentions` + literal `<@id>`s), as digit
 *   strings. Empty when nobody was @-ed. The harness uses this to
 *   tell "@ me" from "@ another bot" — see decideEnqueue.
 * @property {boolean} [mention_everyone] — true when the message
 *   @-everyone / @-here; that counts as addressed to everyone,
 *   including this bot, so it never triggers the "@ someone else"
 *   filter.
 * @property {ReplyTo|null} reply_to
 * @property {Attachment[]} attachments
 * @property {string|null} timestamp — ISO 8601, if the platform gives one
 */

/**
 * @typedef {Object} Place — where to send a message.
 * @property {'dm'|'guild'|'channel'} kind
 * @property {string|null} server_id
 * @property {string|null} channel_id
 */

/**
 * Coerce an id to its canonical digit-string form.
 * @param {string|number|bigint} id
 * @returns {string}
 * @throws {Error} on null/undefined — an id must always be present.
 */
export function idStr(id) {
  if (id === null || id === undefined) {
    throw new Error("idStr: id is required (got null/undefined)");
  }
  return String(id);
}

/**
 * Compare two ids as digit strings. Safe for snowflakes: never goes
 * through Number(). Returns false when either side is null/undefined.
 * @param {string|number|null|undefined} a
 * @param {string|number|null|undefined} b
 * @returns {boolean}
 */
export function safeIdEqual(a, b) {
  if (a === null || a === undefined || b === null || b === undefined) return false;
  return String(a) === String(b);
}

/**
 * True when the message is a direct message.
 * Accepts canonical Messages (is_dm) and queue records (is_dm or
 * kind === 'dm').
 * @param {Object} msg
 * @returns {boolean}
 */
export function isDm(msg) {
  if (!msg || typeof msg !== "object") return false;
  return msg.is_dm === true || msg.kind === "dm";
}

/**
 * True when Twelve was mentioned / addressed in this message.
 * Accepts `mentioned` (canonical) and `mentioned_bot` (queue-record /
 * Discord form). When `botId` is given, a literal `<@botId>` /
 * `<@!botId>` mention in the text also counts.
 * @param {Object} msg
 * @param {string|number} [botId]
 * @returns {boolean}
 */
export function isMentioned(msg, botId) {
  if (!msg || typeof msg !== "object") return false;
  // Item 2: a bot's @ never counts as addressed — not the flag, not a
  // literal <@botId> in a bot's text. Bot senders are dropped at
  // enqueue time; this guard keeps the rule true for any caller that
  // reads a raw / hand-built message.
  if (
    msg.sender_is_bot === true ||
    msg.author_is_bot === true ||
    (msg.author != null && typeof msg.author === "object" && msg.author.bot === true)
  ) {
    return false;
  }
  if (msg.mentioned === true || msg.mentioned_bot === true) return true;
  if (botId != null && typeof msg.text === "string") {
    const id = String(botId);
    if (msg.text.includes(`<@${id}>`) || msg.text.includes(`<@!${id}>`)) return true;
  }
  return false;
}

/**
 * The Place a message came from (and the Place a reply goes back to).
 * DM -> { kind: 'dm', server_id: null, channel_id }; guild message ->
 * { kind: 'guild', server_id, channel_id }; channel-only (no server
 * id known) -> { kind: 'channel', server_id: null, channel_id }.
 * @param {Object} msg — canonical Message or queue record
 * @returns {Place}
 */
export function placeForMessage(msg) {
  if (!msg || typeof msg !== "object") {
    return { kind: "channel", server_id: null, channel_id: null };
  }
  const channelId = msg.channel_id != null ? String(msg.channel_id) : null;
  if (isDm(msg)) {
    return { kind: "dm", server_id: null, channel_id: channelId };
  }
  const serverId =
    msg.server_id != null
      ? String(msg.server_id)
      : msg.guild_id != null
        ? String(msg.guild_id)
        : null;
  if (serverId !== null) {
    return { kind: "guild", server_id: serverId, channel_id: channelId };
  }
  return { kind: "channel", server_id: null, channel_id: channelId };
}

/**
 * Normalize one attachment to the canonical shape.
 * @param {Object} att
 * @returns {Attachment}
 */
export function normalizeAttachment(att) {
  if (!att || typeof att !== "object") {
    return {
      id: null,
      filename: null,
      content_type: null,
      size: null,
      url: null,
      local_path: null,
      downloaded: false,
    };
  }
  return {
    id: att.id != null ? String(att.id) : null,
    filename: att.filename ?? null,
    content_type: att.content_type ?? null,
    size: att.size ?? null,
    url: att.url ?? null,
    local_path: att.local_path ?? null,
    downloaded: att.downloaded === true,
  };
}

/**
 * Fill a partial / platform-native message into a canonical Message.
 * Defaults: platform 'discord', attachments [], mentioned false,
 * reply_to null, is_dm false, text ''. Ids are kept as strings.
 * @param {Object} [partial={}]
 * @returns {Message}
 */
export function normalizeMessage(partial = {}) {
  const p = partial && typeof partial === "object" ? partial : {};
  const platformMessageId =
    p.platform_message_id != null
      ? String(p.platform_message_id)
      : p.message_id != null
        ? String(p.message_id)
        : null;
  const replyTo = p.reply_to && typeof p.reply_to === "object" ? p.reply_to : null;
  // Explicit user mentions: keep the transport's list when present,
  // else derive it from a raw `mentions` array (Discord shape).
  let mentionedUserIds = [];
  if (Array.isArray(p.mentioned_user_ids)) {
    mentionedUserIds = [...new Set(p.mentioned_user_ids.map((id) => String(id)))];
  } else if (Array.isArray(p.mentions)) {
    mentionedUserIds = [
      ...new Set(
        p.mentions.map((m) => (m != null && m.id != null ? String(m.id) : null)).filter(Boolean),
      ),
    ];
  }
  return {
    platform: p.platform ?? "discord",
    platform_message_id: platformMessageId,
    channel_id: p.channel_id != null ? String(p.channel_id) : null,
    server_id:
      p.server_id != null
        ? String(p.server_id)
        : p.guild_id != null
          ? String(p.guild_id)
          : null,
    is_dm: p.is_dm === true,
    sender_id: p.sender_id != null ? String(p.sender_id) : null,
    sender_name: p.sender_name ?? null,
    sender_display_name: p.sender_display_name ?? null,
    sender_is_bot:
      p.sender_is_bot === true ||
      p.author_is_bot === true ||
      (p.author != null && typeof p.author === "object" && p.author.bot === true),
    text: p.text ?? "",
    mentioned: p.mentioned ?? p.mentioned_bot ?? false,
    // Harness addressee signals (2026-12-03, Chieh confirmed):
    // which bot a human addressed, and whether a bot addressed self.
    // Both default to false; the enqueue gate reads them, and the
    // queue DB does not persist them (they are ingress-time signals).
    mentioned_other_bot: p.mentioned_other_bot === true,
    bot_addressed: p.bot_addressed === true,
    mentioned_user_ids: mentionedUserIds,
    mention_everyone: p.mention_everyone === true,
    reply_to: replyTo
      ? {
          message_id: replyTo.message_id != null ? String(replyTo.message_id) : null,
          sender_id: replyTo.sender_id != null ? String(replyTo.sender_id) : null,
          sender_name: replyTo.sender_name ?? null,
          text: replyTo.text ?? null,
        }
      : null,
    attachments: Array.isArray(p.attachments)
      ? p.attachments.map(normalizeAttachment)
      : [],
    timestamp: p.timestamp ?? null,
  };
}
