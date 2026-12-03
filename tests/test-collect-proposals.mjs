#!/usr/bin/env node
/**
 * Tests for scripts/collect-proposals.mjs (Phase 4).
 *
 * Fixture archive with two agent senders, an owner, a
 * greeting-only sender, outbound noise and one corrupt line:
 *   P1 per sender only the LATEST substantive entry is kept
 *      (an older proposal from the same sender is superseded)
 *   P2 greeting/ack-only entries are dropped — including when a
 *      greeting is a sender's latest entry (the earlier real
 *      proposal still wins)
 *   P3 a sender with ONLY greeting entries vanishes entirely
 *   P4 outbound entries are ignored; a corrupt line is skipped
 *   P5 the owner is split into the owner section, not proposals
 *   P6 --since filters older entries out
 *   P7 --out writes the digest to a file; stdout stays clean
 *   P8 buildDigest unit shape: stats count inbound + dropped
 *   P9 a later status/ack entry never replaces a valid proposal;
 *      duplicate message ids are counted once (first wins)
 *   P10 round boundaries: --until and --after-message keep
 *       unrelated rounds apart
 *
 * Run: node tests/test-collect-proposals.mjs (from the repo root).
 */

import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";

import { buildDigest, isProposalText } from "../scripts/collect-proposals.mjs";

const REPO = path.resolve(path.dirname(fileURLToPath(import.meta.url)), "..");
const SCRIPT = path.join(REPO, "scripts", "collect-proposals.mjs");
const CHANNEL = "424242424242424242";
const OWNER = "607091249920475157";
const ALICE = "111111111111111111"; // an agent
const BOB = "222222222222222222"; // another agent
const CAROL = "333333333333333333"; // only ever greets

let pass = 0;
let fail = 0;
const failures = [];
function check(name, cond, detail = "") {
  if (cond) {
    pass++;
    console.log(`  PASS ${name}`);
  } else {
    fail++;
    failures.push(name);
    console.log(`  FAIL ${name}${detail ? ` — ${detail}` : ""}`);
  }
}

const entry = (ts, sender_id, sender_name, text, message_id, direction = "in") =>
  JSON.stringify({
    ts,
    direction,
    channel_id: CHANNEL,
    guild_id: "1354053893012848691",
    is_dm: false,
    record_id: null,
    message_id,
    sender_id,
    sender_name,
    text,
    mentioned_bot: false,
    reply_to: null,
    attachments: [],
  });

const LINES = [
  entry("2026-12-03T01:00:00.000Z", ALICE, "Alice", "問題：舊提案。做法：先這樣。驗收：那樣。", "1001"),
  entry("2026-12-03T01:05:00.000Z", BOB, "Bob", "問題：Bob 的提案。做法：如此。驗收：如彼。", "1002"),
  entry("2026-12-03T01:10:00.000Z", OWNER, "jokernov", "請大家針對第一點各提一則提案", "1003"),
  entry("2026-12-03T01:15:00.000Z", ALICE, "Alice", "問題：新提案（取代舊的）。做法：改這樣。驗收：改那樣。", "1004"),
  // Alice's latest entry overall is a pure greeting — it must NOT
  // supersede her real proposal.
  entry("2026-12-03T01:20:00.000Z", ALICE, "Alice", "收到，謝謝", "1005"),
  entry("2026-12-03T01:25:00.000Z", CAROL, "Carol", "大家早安", "1006"),
  entry("2026-12-03T01:30:00.000Z", BOB, "Bob", "我先去忙別的，提案就那一則", "1007", "out"),
  "{ this is not json",
  entry("2026-12-03T01:35:00.000Z", OWNER, "jokernov", "彙整後我一次確認", "1008"),
];

const ROOT = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-proposals-"));
const archiveDir = path.join(ROOT, "archive");
fs.mkdirSync(archiveDir, { recursive: true });
fs.writeFileSync(path.join(archiveDir, `${CHANNEL}.jsonl`), LINES.join("\n") + "\n", "utf-8");

function runCollector(extraArgs = []) {
  return spawnSync(
    "node",
    [SCRIPT, "--channel", CHANNEL, "--archive-dir", archiveDir, "--owner-id", OWNER, ...extraArgs],
    { encoding: "utf-8" },
  );
}

console.log("collect-proposals tests (12)");

const r = runCollector();
const out = r.stdout || "";
check("P1 latest proposal per sender wins (Alice's newer proposal kept, older gone)",
  r.status === 0 && out.includes("新提案（取代舊的）") && !out.includes("問題：舊提案"),
  `exit=${r.status} stderr=${r.stderr}`);
check("P2 greeting entries dropped; Alice's greeting does not supersede her proposal",
  out.includes("問題：新提案（取代舊的）") && !out.includes("收到，謝謝"));
check("P3 greeting-only sender absent from the digest",
  !out.includes("Carol") && !out.includes("大家早安"));
check("P4 outbound ignored + corrupt line skipped (exit 0, Bob proposal present)",
  r.status === 0 && out.includes("Bob 的提案") && !out.includes("我先去忙別的"));
check("P5 owner split into the owner section with their latest entry",
  out.includes("Owner 指示／確認") && out.includes("彙整後我一次確認") &&
    out.indexOf("Owner 指示／確認") > out.indexOf("Bob 的提案"),
  out.slice(0, 200));

// P6: --since cuts everything before 01:12 — Alice's 01:15 proposal
// and the owner's 01:35 line survive; Bob (01:05) drops out.
{
  const r6 = runCollector(["--since", "2026-12-03T01:12:00.000Z"]);
  const o6 = r6.stdout || "";
  check("P6 --since filters older proposals out",
    r6.status === 0 && o6.includes("新提案（取代舊的）") && !o6.includes("Bob 的提案") && o6.includes("彙整後我一次確認"),
    `exit=${r6.status}`);
}

// P7: --out writes the file.
{
  const outFile = path.join(ROOT, "digest.md");
  const r7 = runCollector(["--out", outFile]);
  const written = fs.existsSync(outFile) ? fs.readFileSync(outFile, "utf-8") : "";
  check("P7 --out writes the digest file; stdout carries no digest",
    r7.status === 0 && written.includes("提案彙整") && written.includes("Bob 的提案") && !(r7.stdout || "").includes("提案彙整"),
    `exit=${r7.status} stderr=${r7.stderr}`);
}

// P8: buildDigest unit shape over the same fixture (parsed).
{
  const entries = LINES.map((l) => {
    try { return JSON.parse(l); } catch { return null; }
  });
  const d = buildDigest(entries, { ownerId: OWNER });
  check("P8 buildDigest stats + grouping",
    d.stats.inbound === 7 && d.stats.droppedGreeting === 2 &&
      d.proposals.length === 2 && d.owner?.message_id === "1008" &&
      d.proposals[0].sender_name === "Bob" && d.proposals[1].sender_name === "Alice",
    JSON.stringify(d.stats));
}

// P9: a later status/ack never replaces a valid proposal, and a
// duplicate message id is counted once.
{
  const entries = [
    JSON.parse(entry("2026-12-03T02:00:00.000Z", ALICE, "Alice", "問題：Alice 的提案。做法：這樣。驗收：那樣。", "2001")),
    JSON.parse(entry("2026-12-03T02:05:00.000Z", BOB, "Bob", "問題：Bob 的提案。做法：如此。驗收：如彼。", "2002")),
    // Alice's later status chatter (short, no proposal marker).
    JSON.parse(entry("2026-12-03T02:10:00.000Z", ALICE, "Alice", "我先去忙別的", "2003")),
    // Duplicate redelivery of Alice's proposal (same message id).
    JSON.parse(entry("2026-12-03T02:12:00.000Z", ALICE, "Alice", "問題：Alice 的提案。做法：這樣。驗收：那樣。", "2001")),
    // A sender with only status chatter contributes nothing.
    JSON.parse(entry("2026-12-03T02:15:00.000Z", CAROL, "Carol", "我先去忙別的", "2004")),
  ];
  const d = buildDigest(entries, { ownerId: OWNER });
  check("P9 later status/ack does not replace a proposal; duplicates counted once",
    d.proposals.length === 2 &&
      d.proposals.some((p) => p.sender_name === "Alice" && p.message_id === "2001" && p.text.includes("Alice 的提案")) &&
      d.proposals.some((p) => p.sender_name === "Bob") &&
      !d.proposals.some((p) => p.sender_name === "Carol") &&
      d.stats.droppedStatus === 2 && d.stats.deduped === 1,
    JSON.stringify(d.stats));
  check("P9b isProposalText: substantive vs status/ack",
    isProposalText("問題：改。做法：如此。驗收：如彼。") === true &&
      isProposalText("改用 targeted SQL 取代 loadState") === true &&
      isProposalText("我先去忙別的") === false &&
      isProposalText("收到，謝謝") === false &&
      isProposalText("") === false);
}

// P10: round boundaries keep unrelated rounds apart.
{
  // --until 01:12 keeps Bob (01:05) + Alice's old proposal (01:00)
  // + owner's 01:10 instruction; Alice's 01:15 proposal is out.
  const rUntil = runCollector(["--until", "2026-12-03T01:12:00.000Z"]);
  const oUntil = rUntil.stdout || "";
  check("P10a --until bounds the round (later proposal excluded)",
    rUntil.status === 0 && oUntil.includes("Bob 的提案") && oUntil.includes("問題：舊提案") && !oUntil.includes("新提案（取代舊的）"),
    `exit=${rUntil.status}`);
  // --after-message 1004 (Alice's new proposal): only entries after
  // it remain — no proposals, owner still shows their 01:35 line.
  const rAfter = runCollector(["--after-message", "1004"]);
  const oAfter = rAfter.stdout || "";
  check("P10b --after-message bounds the round (earlier proposals excluded)",
    rAfter.status === 0 && !oAfter.includes("Bob 的提案") && !oAfter.includes("新提案") && oAfter.includes("彙整後我一次確認"),
    `exit=${rAfter.status}`);
}

console.log(`\ntest-collect-proposals: PASS ${pass}/12  FAIL ${fail}`);
if (failures.length) console.log(`failures: ${failures.join("; ")}`);
process.exitCode = fail === 0 ? 0 : 1;
