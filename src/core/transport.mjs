/**
 * Transport interface for Twelve — platform-neutral.
 *
 * A Transport connects Twelve to one platform (Discord, Telegram,
 * Line, WeChat, ...). It owns the platform connection and translates
 * between native platform objects and the canonical Message / Place
 * shapes in ./message.mjs. The agent core and the queue never see
 * platform-native shapes.
 *
 * No platform-specific code lives here — only the interface contract
 * and the registry transports register into.
 *
 * Node stdlib only; no imports.
 */

/**
 * @typedef {import('./message.mjs').Message} Message
 * @typedef {import('./message.mjs').Place} Place
 */

/**
 * @typedef {Object} Transport
 * @property {string} platform — e.g. 'discord', 'telegram'
 * @property {() => Promise<void>} connect — open the platform
 *   connection; resolves when ingress can flow. On a platform whose
 *   transport is not implemented yet, connect() throws
 *   Error('not implemented yet').
 * @property {() => Promise<void>} disconnect — close the connection.
 * @property {(destination: Place|{channel_id: string}, text: string, opts?: Object) => Promise<string|null>} send —
 *   send `text` to a destination Place (or a bare { channel_id });
 *   resolves to the sent platform message id (string) or null when
 *   the platform does not return one. On an unimplemented platform
 *   throws Error('not implemented yet').
 * @property {(message: Message, text: string, opts?: Object) => Promise<string|null>} reply —
 *   reply to a canonical Message (in its channel, or as a DM when
 *   the message is a DM); resolves like send().
 * @property {(destination: Place|{channel_id: string}, text: string, opts?: Object) => Promise<Array<string|null>>} [sendAll] —
 *   optional detailed send: like send(), but resolves to EVERY
 *   chunk's message id in send order, so callers can confirm a
 *   multi-chunk send landed completely. send() remains the
 *   first-id-only surface.
 * @property {(message: Message, text: string, opts?: Object) => Promise<Array<string|null>>} [replyAll] —
 *   optional detailed reply: like reply(), resolving to every
 *   chunk's message id.
 * @property {(channelId: string) => Promise<boolean>} [typing] —
 *   optional typing indicator for a channel; resolves true when
 *   the platform accepted it. Platforms without a typing concept
 *   simply omit it.
 * @property {(userId: string) => Promise<string>} openDm — open (or
 *   find) a DM channel with `userId`; resolves to the channel_id
 *   string.
 * @property {(handler: (message: Message) => void) => void} onMessage —
 *   register the ingress handler; the transport calls it with each
 *   canonical Message it receives. Registering replaces any previous
 *   handler (single-consumer queue).
 * @property {() => boolean} isConnected — true while the platform
 *   connection is live.
 */

/**
 * Error thrown by a stub transport (platform registered but not yet
 * implemented) and by createTransport() for an unknown platform's
 * connect()/send() path. Message is exactly 'not implemented yet'
 * for stub transports, per the shared contract.
 */
export class TransportNotImplemented extends Error {
  /**
   * @param {string} platform
   * @param {string} [method]
   */
  constructor(platform, method) {
    super("not implemented yet");
    this.name = "TransportNotImplemented";
    this.platform = platform;
    if (method) this.method = method;
  }
}

/** @type {Map<string, (config?: Object) => Transport>} */
const registry = new Map();

/**
 * Register a transport factory for a platform.
 * @param {string} platform — e.g. 'discord'
 * @param {(config?: Object) => Transport} factory — called by
 *   createTransport(platform, config); must return a Transport.
 * @throws {Error} when platform is not a non-empty string or factory
 *   is not a function.
 */
export function registerTransport(platform, factory) {
  if (typeof platform !== "string" || platform.trim() === "") {
    throw new Error("registerTransport: platform must be a non-empty string");
  }
  if (typeof factory !== "function") {
    throw new Error("registerTransport: factory must be a function");
  }
  registry.set(platform, factory);
}

/**
 * Build a transport for a platform.
 * @param {string} platform
 * @param {Object} [config={}]
 * @returns {Transport}
 * @throws {Error} `unknown transport platform: <platform>` when
 *   nothing is registered for it.
 */
export function createTransport(platform, config = {}) {
  const factory = registry.get(platform);
  if (!factory) {
    throw new Error(`unknown transport platform: ${platform}`);
  }
  return factory(config);
}

/**
 * True when a transport is registered for the platform.
 * @param {string} platform
 * @returns {boolean}
 */
export function hasTransport(platform) {
  return registry.has(platform);
}

/**
 * Registered platform names, in registration order.
 * @returns {string[]}
 */
export function listTransports() {
  return [...registry.keys()];
}
