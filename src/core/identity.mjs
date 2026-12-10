/**
 * Per-setup bot identity — the name comes from config, never hardcoded.
 *
 * This repo is a template other agents set up for themselves. It must
 * not prescribe a name: an agent that copies this repo and reads
 * "Twelve" everywhere will assume that is its own name (or that the
 * Discord bot must be called Twelve). The name is set per setup in
 * config.json under `identity.name`; "Twelve" is only the example
 * value for the setup this repo was first built for.
 *
 * The name shown on Discord is the Developer Portal application's
 * name, not anything in this repo — the repo never renames the
 * Discord bot. identity.name is only used for this setup's own
 * self-reference: log lines, the Discord User-Agent, and the
 * Gateway Identify properties.
 */

/** Neutral fallback when a setup has no identity.name configured. */
export const DEFAULT_IDENTITY_NAME = "muse-chats";

/**
 * Resolve the bot's display name from a parsed config object.
 * `config.identity.name`, when present, must be a non-empty string;
 * when absent the neutral fallback is used. A present-but-invalid
 * value throws so a typo fails fast at startup instead of silently
 * renaming the bot.
 * @param {object} [config] Parsed config.json (or a transport config
 *   carrying the same `identity` object).
 * @returns {string}
 */
export function resolveIdentityName(config = {}) {
  const identity = config?.identity;
  if (identity === undefined || identity === null) return DEFAULT_IDENTITY_NAME;
  if (typeof identity !== "object" || Array.isArray(identity)) {
    throw new Error(
      'config.identity must be an object like { "name": "..." }',
    );
  }
  if (identity.name === undefined || identity.name === null) {
    return DEFAULT_IDENTITY_NAME;
  }
  if (typeof identity.name !== "string" || identity.name.trim() === "") {
    throw new Error("config.identity.name must be a non-empty string");
  }
  return identity.name.trim();
}

/**
 * Discord REST / Gateway User-Agent for a setup's name.
 * @param {string} name Resolved identity name.
 * @returns {string}
 */
export function discordUserAgent(name) {
  return `DiscordBot (${name} gateway, 1.0)`;
}
