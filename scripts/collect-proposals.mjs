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
 *   - per sender, only the LATEST remaining entry is kept: one
 *     proposal per person per round, the newest supersedes;
 *   - the owner (when known) is not a proposer: their latest
 *     entry is shown separately as the instruction/confirmation
 *     section;
 *   - groups are ordered by proposal time, oldest first.
 *
 * Usage:
 *   node scripts/collect-proposals.mjs --channel <channel_id>
 *     [--archive-dir <dir>]   default: $GATEWAY_HOME/archive,
 *                             else the standard gateway home
 *     [--owner-id <user_id>]  default: owner_user_id from the
 *                             config.json next to the archive
 *                             dir's parent, when present
 *     [--since <ISO 8601>]    only entries at/after this time
 *     [--out <file>]          write the digest there instead of
 *                             stdout
 *
 * Output is Markdown. Node stdlib only.
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { pathToFileURL } from "node:url";

import { isGreetingOnly } from "../src/core/settings.mjs";

export function parseArgs(argv) {
  const out = { channel: null, archiveDir: null, ownerId: null, since: null, outFile: null };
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
    path.join(
      os.homedir(),
      "workspace/goals/twelve-discord-bot-in-jokernov-discord/gateway",
    );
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

/**
 * Reduce raw archive entries to the digest model:
 * { proposals: [{sender_id, sender_name, ts, message_id, text}],
 *   owner: same shape | null,
 *   stats: { inbound, droppedGreeting, senders } }
 * Pure — exported for tests.
 */
export function buildDigest(entries, { ownerId = null, since = null } = {}) {
  const sinceMs = since ? Date.parse(since) : null;
  let inbound = 0;
  let droppedGreeting = 0;
  const latestBySender = new Map();
  for (const e of entries) {
    if (!e || e.direction !== "in") continue;
    if (sinceMs !== null && entryTime(e) < sinceMs) continue;
    inbound++;
    const text = typeof e.text === "string" ? e.text : "";
    if (!text.trim() || isGreetingOnly(text)) {
      droppedGreeting++;
      continue;
    }
    const senderId = e.sender_id != null ? String(e.sender_id) : null;
    const key = senderId ?? `name:${e.sender_name ?? "unknown"}`;
    const prev = latestBySender.get(key);
    if (!prev || entryTime(e) >= entryTime(prev)) {
      latestBySender.set(key, {
        sender_id: senderId,
        sender_name: e.sender_name ?? null,
        ts: e.ts ?? e.timestamp ?? null,
        message_id: e.message_id != null ? String(e.message_id) : null,
        text,
      });
    }
  }
  const all = [...latestBySender.values()].sort(
    (a, b) => entryTime(a) - entryTime(b),
  );
  let owner = null;
  const proposals = [];
  for (const p of all) {
    if (ownerId !== null && p.sender_id === String(ownerId)) owner = p;
    else proposals.push(p);
  }
  return {
    proposals,
    owner,
    stats: { inbound, droppedGreeting, senders: proposals.length },
  };
}

export function renderDigest(digest, { channel, sourceFile, generatedAt }) {
  const lines = [];
  lines.push(`# 提案彙整 — channel ${channel}`);
  lines.push("");
  lines.push(`- 產生時間：${generatedAt}`);
  lines.push(`- 來源：${sourceFile}`);
  lines.push(
    `- 統計：inbound ${digest.stats.inbound} 則，問候/確認類略過 ${digest.stats.droppedGreeting} 則，提案者 ${digest.stats.senders} 人（每人保留最新一則）`,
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
    "  --archive-dir <dir>   archive JSONL directory (default: $GATEWAY_HOME/archive)",
    "  --owner-id <user_id>  split this sender into the owner section",
    "  --since <ISO 8601>    only entries at/after this time",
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
  const archiveDir = args.archiveDir ? path.resolve(args.archiveDir) : defaultArchiveDir();
  const file = path.join(archiveDir, `${args.channel}.jsonl`);
  const ownerId = args.ownerId ?? readOwnerIdFromConfig(archiveDir);
  const entries = readArchiveEntries(file);
  const digest = buildDigest(entries, { ownerId, since: args.since });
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
