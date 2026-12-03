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
  let counter = 0;

  const transport = {
    platform: "memory",

    /** The live outbox: appended entries are { destination, text, opts, at }. */
    outbox,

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
