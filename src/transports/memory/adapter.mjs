/**
 * In-memory fake transport for Twelve — for tests only.
 *
 * Implements the shared transport interface with no network and no
 * tokens. Outbound messages land in `outbox`; inbound messages are
 * delivered with injectMessage(). The outbox array is exposed live
 * (same reference) so tests can inspect it; clearOutbox() empties
 * it in place.
 *
 * config: {} (accepted for interface compatibility; ignored).
 */

// Best-effort registration with the shared core registry
// (src/core/transport.mjs); see the discord adapter for why this is
// a dynamic import instead of a static one.
try {
  const { registerTransport } = await import("../../core/transport.mjs");
  registerTransport("memory", createMemoryTransport);
} catch {
  // Registry not present yet — adapter remains usable directly.
}

export function createMemoryTransport(config = {}) {
  let connected = false;
  let handler = null;
  const outbox = [];
  const typingLog = [];
  let counter = 0;

  const transport = {
    platform: "memory",

    /** The live outbox: appended entries are { destination, text, opts, at }. */
    outbox,

    /** The live typing log: appended entries are { channel_id, at }. */
    typingLog,

    async connect() {
      connected = true;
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

    /**
     * Deliver a canonical Message to the registered handler, as if
     * it had arrived from the platform. Returns the message.
     * No-ops (returns the message) when no handler is registered.
     */
    injectMessage(canonicalMessage) {
      if (handler) handler(canonicalMessage);
      return canonicalMessage;
    },

    /**
     * Append { destination, text, opts, at } to outbox and return a
     * fake message id string (`memory-<n>`).
     */
    async send(destination, text, opts = {}) {
      counter += 1;
      outbox.push({
        destination,
        text,
        opts,
        at: new Date().toISOString(),
      });
      return `memory-${counter}`;
    },

    /**
     * Detailed send: the memory transport never chunks, so this is
     * send() wrapped in a one-element id array (interface parity
     * with the Discord adapter's sendAll).
     */
    async sendAll(destination, text, opts = {}) {
      return [await transport.send(destination, text, opts)];
    },

    /**
     * Reply to a canonical Message: sends to its channel with a
     * reply reference to its platform id.
     */
    async reply(message, text, opts = {}) {
      return transport.send(
        { channel_id: message.channel_id },
        text,
        { ...opts, reply_to_message_id: message.platform_message_id },
      );
    },

    /** Detailed reply: one-element id array (see sendAll). */
    async replyAll(message, text, opts = {}) {
      return [await transport.reply(message, text, opts)];
    },

    /** Record a typing indicator for the channel; resolves true. */
    async typing(channelId) {
      typingLog.push({ channel_id: String(channelId), at: new Date().toISOString() });
      return true;
    },

    /** Fake DM channel id for a user. */
    async openDm(userId) {
      return `dm:${userId}`;
    },

    /** Empty the outbox in place (the exposed array keeps its identity). */
    clearOutbox() {
      outbox.length = 0;
    },
  };

  return transport;
}
