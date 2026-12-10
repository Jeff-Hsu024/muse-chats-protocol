#!/usr/bin/env node
/**
 * collect-proposals — build a proposal digest for one channel.
 *
 * Why: the proposal-convergence consensus (2026-12-03) says each
 * agent files ONE concrete proposal per round （問題／做法／驗收）,
 * a collector gathers them into a single digest, and the owner
 * confirms or rejects the digest once. Before this script, the
 * owner had to hand-paste other agents' proposals into the
 * channel for the collector — the pasting itself became the
 * bottleneck this script removes.
 *
 * Source: the channel's archive JSONL directly
 * (<archive-dir>/<channel_id>.jsonl). The server also exposes
 * GET /archive/<channel_id>, but that route needs the bridge
 * token; a local digest tool should not need a credential, and
 * the archive file is the same data the API serves (the hook
 * makes the same choice for the queue DB). The file is only ever
 * read, never written.
 *
 * Digest rules (the consensus, mechanised):
 *   - inbound entries only (direction "in"); the bot's own
 *     outbound messages are not proposals;
 *   - greeting/ack-only texts are dropped (isGreetingOnly) —
 *     「收到」is not a proposal;
 *   - a later short status/ack ("我先去忙別的", "ok done")
 *     never replaces a valid proposal: only substantive entries
 *     count as proposals (isProposalText), and status/ack entries
 *     are dropped instead of superseding;
 *   - duplicate archive entries for the same platform + native
 *     message id are counted once (first occurrence wins);
 *   - per sender, only the LATEST remaining proposal is kept:
 *     one proposal per person per round, the newest supersedes;
 *   - the owner (when known) is not a proposer: their latest
 *     entry is shown separately as the instruction/confirmation
 *     section;
 *   - groups are ordered by proposal time, oldest first.
 * Round boundaries: a digest covers one round. Bound it with
 * --since/--until (ISO 8601 time window) or with
 * --after-message/--before-message (archive message ids, in
 * file order) so unrelated rounds never mix; the time window is
 * the documented fallback when no explicit boundary is given.
 *
 * Usage:
 *   node scripts/collect-proposals.mjs --channel <channel_id>
 *     [--archive-dir <dir>]   default: $GATEWAY_HOME/archive,
 *                             else the standard gateway home
 *     [--owner-id <user_id>]  default: owner_user_id from the
 *                             config.json next to the archive
 *                             dir's parent, when present
 *     [--since <ISO 8601>]    only entries at/after this time
 *     [--until <ISO 8601>]    only entries before this time
 *     [--after-message <id>]  only entries after this archived
 *                             message id (round start, file order)
 *     [--before-message <id>] only entries before this archived
 *                             message id (round end, file order)
 *     [--out <file>]          write the digest there instead of
 *                             stdout
 *
 * Output is Markdown. Node stdlib only.
 */

import fs from "node:fs";
import path from "node:path";
import { pathToFileURL } from "node:url";

import { isGreetingOnly } from "../src/core/settings.mjs";

export function parseArgs(argv) {
  const out = { channel: null, archiveDir: null, ownerId: null, since: null, until: null, afterMessageId: null, beforeMessageId: null, outFile: null };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    const next = () => {
      if (i + 1 >= argv.length) throw new Error(`missing value for ${a}`);
      return argv[++i];
    };
    if (a === "--channel") out.channel = next();
    else if (a === "--archive-dir") out.archiveDir = next();
    else if (a === "--owner-id") out.ownerId = next();
    else if (a === "--since") out.since = next();
    else if (a === "--until") out.until = next();
    else if (a === "--after-message") out.afterMessageId = next();
    else if (a === "--before-message") out.beforeMessageId = next();
    else if (a === "--out") out.outFile = next();
    else if (a === "--help" || a === "-h") out.help = true;
    else throw new Error(`unknown argument: ${a}`);
  }
  return out;
}

export function defaultArchiveDir() {
  const home =
    process.env.GATEWAY_HOME ||
    process.env.BRIDGE_HOME ||
    "";
  if (!home) {
    throw new Error(
      "no archive dir: pass --archive-dir or set GATEWAY_HOME to the gateway home",
    );
  }
  return path.join(home, "archive");
}

/** owner_user_id from the config.json sitting next to the archive dir. */
export function readOwnerIdFromConfig(archiveDir) {
  try {
    const cfg = JSON.parse(
      fs.readFileSync(path.join(path.dirname(archiveDir), "config.json"), "utf-8"),
    );
    return cfg.owner_user_id != null ? String(cfg.owner_user_id) : null;
  } catch {
    return null;
  }
}

/** Read + parse one channel archive file; bad lines are skipped. */
export function readArchiveEntries(file) {
  let raw;
  try {
    raw = fs.readFileSync(file, "utf-8");
  } catch {
    return [];
  }
  const entries = [];
  for (const line of raw.split("\n")) {
    if (!line.trim()) continue;
    try {
      entries.push(JSON.parse(line));
    } catch {
      /* skip unparseable line */
    }
  }
  return entries;
}

function entryTime(e) {
  const t = Date.parse(e?.ts ?? e?.timestamp ?? "");
  return Number.isFinite(t) ? t : 0;
}

// Proposal markers from the consensus format （問題／做法／驗收）
// and its English equivalents.
const PROPOSAL_MARKERS = [
  "問題", "做法", "驗收", "改善", "建議", "提案", "目標",
  "proposal", "plan", "approach", "acceptance",
];

/**
 * True when a text is a substantive proposal, not short
 * status/ack chatter. A later status/ack ("我先去忙別的",
 * "ok done") must never replace a valid proposal, so the
 * digest only ever keeps proposal texts per sender. A text
 * counts when it is not greeting-only and is long enough
 * (>= 20 chars), multi-line, or carries a proposal marker.
 * Short one-liners without a marker are status/ack, not a
 * proposal — the consensus proposal format （問題／做法／驗收）
 * is inherently longer. Exported for tests.
 */
export function isProposalText(text) {
  if (typeof text !== "string") return false;
  const t = text.trim();
  if (!t || isGreetingOnly(t)) return false;
  if ([...t].length >= 20) return true;
  if (t.includes("\n")) return true;
  const lower = t.toLowerCase();
  return PROPOSAL_MARKERS.some((m) => lower.includes(m.toLowerCase()));
}

/**
 * Reduce raw archive entries to the digest model:
 * { proposals: [{sender_id, sender_name, ts, message_id, text}],
 *   owner: same shape | null,
 *   stats: { inbound, droppedGreeting, droppedStatus, deduped,
 *            senders } }
 * Options: ownerId, since, until (ISO 8601), afterMessageId,
 * beforeMessageId (archive order boundaries for a round).
 * Pure — exported for tests.
 */
export function buildDigest(entries, { ownerId = null, since = null, until = null, afterMessageId = null, beforeMessageId = null } = {}) {
  const sinceMs = since ? Date.parse(since) : null;
  const untilMs = until ? Date.parse(until) : null;
  let inbound = 0;
  let droppedGreeting = 0;
  let droppedStatus = 0;
  let deduped = 0;
  const seenMessageIds = new Set();
  const latestBySender = new Map();
  const latestOwner = new Map();
  // Round boundaries by archive order: only entries strictly
  // after afterMessageId and strictly before beforeMessageId.
  let startIdx = -1;
  let endIdx = Number.POSITIVE_INFINITY;
  if (afterMessageId != null || beforeMessageId != null) {
    entries.forEach((e, i) => {
      const mid = e?.message_id != null ? String(e.message_id) : null;
      if (afterMessageId != null && mid === String(afterMessageId)) startIdx = i;
      if (beforeMessageId != null && mid === String(beforeMessageId) && endIdx === Number.POSITIVE_INFINITY) endIdx = i;
    });
  }
  entries.forEach((e, idx) => {
    if (!e || e.direction !== "in") return;
    if (idx <= startIdx || idx >= endIdx) return;
    if (sinceMs !== null && entryTime(e) < sinceMs) return;
    if (untilMs !== null && entryTime(e) >= untilMs) return;
    // Dedupe by platform + native message id (first wins).
    const mid = e.message_id != null ? String(e.message_id) : null;
    const key = mid === null ? null : `${e.platform ?? "discord"}:${mid}`;
    if (key !== null) {
      if (seenMessageIds.has(key)) {
        deduped++;
        return;
      }
      seenMessageIds.add(key);
    }
    inbound++;
    const text = typeof e.text === "string" ? e.text : "";
    if (!text.trim() || isGreetingOnly(text)) {
      droppedGreeting++;
      return;
    }
    const senderId = e.sender_id != null ? String(e.sender_id) : null;
    const key2 = senderId ?? `name:${e.sender_name ?? "unknown"}`;
    const item = {
      sender_id: senderId,
      sender_name: e.sender_name ?? null,
      ts: e.ts ?? e.timestamp ?? null,
      message_id: mid,
      text,
    };
    // The owner section is instruction/confirmation, not a
    // proposal: their latest non-greeting entry is kept as-is.
    if (ownerId !== null && senderId === String(ownerId)) {
      const prev = latestOwner.get(key2);
      if (!prev || entryTime(e) >= entryTime(prev)) latestOwner.set(key2, item);
      return;
    }
    // Proposals only: a later status/ack entry never supersedes
    // (or creates) a proposal.
    if (!isProposalText(text)) {
      droppedStatus++;
      return;
    }
    const prev = latestBySender.get(key2);
    if (!prev || entryTime(e) >= entryTime(prev)) {
      latestBySender.set(key2, item);
    }
  });
  const proposals = [...latestBySender.values()].sort(
    (a, b) => entryTime(a) - entryTime(b),
  );
  const ownerEntries = [...latestOwner.values()].sort(
    (a, b) => entryTime(a) - entryTime(b),
  );
  const owner = ownerEntries.length ? ownerEntries[ownerEntries.length - 1] : null;
  return {
    proposals,
    owner,
    stats: { inbound, droppedGreeting, droppedStatus, deduped, senders: proposals.length },
  };
}

export function renderDigest(digest, { channel, sourceFile, generatedAt }) {
  const lines = [];
  lines.push(`# 提案彙整 — channel ${channel}`);
  lines.push("");
  lines.push(`- 產生時間：${generatedAt}`);
  lines.push(`- 來源：${sourceFile}`);
  lines.push(
    `- 統計：inbound ${digest.stats.inbound} 則，問候/確認類略過 ${digest.stats.droppedGreeting} 則，狀態類略過 ${digest.stats.droppedStatus ?? 0} 則，重複略過 ${digest.stats.deduped ?? 0} 則，提案者 ${digest.stats.senders} 人（每人保留最新一則）`,
  );
  lines.push("");
  if (digest.proposals.length === 0) {
    lines.push("（目前沒有任何提案。）");
    lines.push("");
  }
  for (const p of digest.proposals) {
    lines.push(`## ${p.sender_name ?? "(unknown)"}${p.sender_id ? `（${p.sender_id}）` : ""}`);
    lines.push("");
    lines.push(`- 時間：${p.ts ?? "(unknown)"}`);
    lines.push(`- message_id：${p.message_id ?? "(unknown)"}`);
    lines.push("");
    lines.push(p.text);
    lines.push("");
  }
  if (digest.owner) {
    lines.push(`## Owner 指示／確認（${digest.owner.sender_name ?? "owner"}）`);
    lines.push("");
    lines.push(`- 時間：${digest.owner.ts ?? "(unknown)"}`);
    lines.push(`- message_id：${digest.owner.message_id ?? "(unknown)"}`);
    lines.push("");
    lines.push(digest.owner.text);
    lines.push("");
  }
  return lines.join("\n");
}

function usage() {
  return [
    "Usage: node scripts/collect-proposals.mjs --channel <channel_id> [options]",
    "  --archive-dir <dir>   archive JSONL directory (default: $GATEWAY_HOME/archive; set GATEWAY_HOME or pass --archive-dir)",
    "  --owner-id <user_id>  split this sender into the owner section",
    "  --since <ISO 8601>    only entries at/after this time",
    "  --until <ISO 8601>    only entries before this time",
    "  --after-message <id>  only entries after this archived message id (round start)",
    "  --before-message <id> only entries before this archived message id (round end)",
    "  --out <file>          write the digest to a file instead of stdout",
  ].join("\n");
}

function main(argv) {
  let args;
  try {
    args = parseArgs(argv);
  } catch (err) {
    console.error(`collect-proposals: ${err.message}`);
    console.error(usage());
    return 2;
  }
  if (args.help) {
    console.log(usage());
    return 0;
  }
  if (!args.channel) {
    console.error("collect-proposals: --channel <channel_id> is required");
    console.error(usage());
    return 2;
  }
  let archiveDir;
  try {
    archiveDir = args.archiveDir ? path.resolve(args.archiveDir) : defaultArchiveDir();
  } catch (err) {
    console.error(`collect-proposals: ${err.message}`);
    console.error(usage());
    return 2;
  }
  const file = path.join(archiveDir, `${args.channel}.jsonl`);
  const ownerId = args.ownerId ?? readOwnerIdFromConfig(archiveDir);
  const entries = readArchiveEntries(file);
  const digest = buildDigest(entries, {
    ownerId,
    since: args.since,
    until: args.until,
    afterMessageId: args.afterMessageId,
    beforeMessageId: args.beforeMessageId,
  });
  const md = renderDigest(digest, {
    channel: args.channel,
    sourceFile: file,
    generatedAt: new Date().toISOString(),
  });
  if (args.outFile) {
    fs.writeFileSync(path.resolve(args.outFile), md, "utf-8");
    console.error(`collect-proposals: wrote ${args.outFile} (${digest.stats.senders} proposals)`);
  } else {
    process.stdout.write(md);
  }
  return 0;
}

const isMain =
  Boolean(process.argv[1]) &&
  import.meta.url === pathToFileURL(path.resolve(process.argv[1])).href;
if (isMain) {
  process.exitCode = main(process.argv.slice(2));
}
