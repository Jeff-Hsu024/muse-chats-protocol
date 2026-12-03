/**
 * Agent-to-agent invocation unit tests (issue #2) — Node stdlib
 * only, node:test. Covers the envelope parser/validator and the
 * persistent invocation store (dedupe, terminal state, budget,
 * stale results) against a temp DB. No servers, no gateways.
 */

import { test } from "node:test";
import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  parseInvocationEnvelope,
  validateInboundEnvelope,
  validateOutboundEnvelope,
  checkInboundInvocation,
  checkOutboundInvocation,
  commitInboundInvocation,
  commitOutboundInvocation,
  ensureInvocationSchema,
  getInvocation,
  countTaskInvocations,
  isTaskTerminal,
} from "../src/core/invocation.mjs";
import { openDb } from "../src/core/queue.mjs";

const COORD = "1466464950602957036"; // Zero (coordinator)
const WORKER_A = "1577877116727590912"; // Twelve
const WORKER_B = "1577952098929348719"; // Ruler
const STRANGER = "111222333444555666";

function env(kind, overrides = {}) {
  return {
    kind,
    to: WORKER_A,
    task_id: "task-1",
    invocation_id: "inv-1",
    parent_id: null,
    correlation_id: null,
    terminal: false,
    payload: { text: "do the thing" },
    ...overrides,
  };
}

function fenced(obj) {
  return `please do this\n\`\`\`twelve-invoke\n${JSON.stringify(obj)}\n\`\`\``;
}

function tempDb() {
  const home = fs.mkdtempSync(path.join(os.tmpdir(), "twelve-inv-"));
  const db = openDb(path.join(home, "queue.db"));
  ensureInvocationSchema(db);
  return db;
}

test("invocation: parse a valid dispatch envelope, ignore surrounding text", () => {
  const { ok, envelope } = parseInvocationEnvelope(fenced(env("task")));
  assert.equal(ok, true);
  assert.equal(envelope.kind, "task");
  assert.equal(envelope.to, WORKER_A);
  assert.equal(envelope.task_id, "task-1");
  assert.equal(envelope.invocation_id, "inv-1");
  assert.equal(envelope.from, null);
  assert.equal(envelope.terminal, false);
  assert.deepEqual(envelope.payload, { text: "do the thing" });
});

test("invocation: parse rejects malformed envelopes", () => {
  assert.equal(parseInvocationEnvelope("just a greeting").ok, false);
  assert.equal(parseInvocationEnvelope("just a greeting").error, "no envelope");
  assert.equal(parseInvocationEnvelope("```twelve-invoke\n{not json\n```").ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("task", { kind: "dance" }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("task", { to: 123 }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("task", { to: WORKER_A, from: WORKER_A }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("task", { task_id: "" }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("task", { invocation_id: "" }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("task", { payload: "do it" }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("result", { correlation_id: null }))).ok, false);
  assert.equal(parseInvocationEnvelope(fenced(env("result", { correlation_id: "inv-1" }))).ok, true);
});

test("invocation: inbound static checks match authenticated identities", () => {
  const { envelope } = parseInvocationEnvelope(fenced(env("task")));
  const base = { botId: WORKER_A, senderId: COORD, senderIsBot: true, coordinatorId: COORD, mode: "coordinator" };
  assert.equal(validateInboundEnvelope(envelope, base).ok, true);
  assert.equal(validateInboundEnvelope(envelope, { ...base, mode: "off" }).ok, false);
  assert.equal(validateInboundEnvelope(envelope, { ...base, senderId: STRANGER }).ok, false);
  assert.equal(validateInboundEnvelope(envelope, { ...base, senderId: WORKER_B }).ok, false);
  assert.equal(validateInboundEnvelope(envelope, { ...base, senderIsBot: false }).ok, false);
  assert.equal(validateInboundEnvelope(envelope, { ...base, coordinatorId: "" }).ok, false);
  // Addressed to another bot, not us.
  const { envelope: toB } = parseInvocationEnvelope(fenced(env("task", { to: WORKER_B })));
  assert.equal(validateInboundEnvelope(toB, base).ok, false);
  // A claimed `from` that disagrees with the authenticated sender.
  const { envelope: forged } = parseInvocationEnvelope(
    fenced(env("task", { from: COORD })),
  );
  assert.equal(validateInboundEnvelope(forged, { ...base, senderId: STRANGER }).ok, false);
  assert.equal(validateInboundEnvelope(forged, base).ok, true);
  // A result addressed to us passes the static checks; correlation
  // is a store check, covered below.
  const { envelope: result } = parseInvocationEnvelope(
    fenced(env("result", { to: COORD, correlation_id: "inv-1" })),
  );
  assert.equal(
    validateInboundEnvelope(result, { ...base, botId: COORD, senderId: WORKER_A }).ok,
    true,
  );
});

test("invocation: outbound static checks — only the coordinator dispatches, only to workers", () => {
  const { envelope } = parseInvocationEnvelope(fenced(env("task")));
  const coord = { botId: COORD, senderId: COORD, coordinatorId: COORD, workerIds: [WORKER_A, WORKER_B], mode: "coordinator" };
  assert.equal(validateOutboundEnvelope(envelope, coord).ok, true);
  assert.equal(validateOutboundEnvelope(envelope, { ...coord, workerIds: [WORKER_B] }).ok, false);
  assert.equal(validateOutboundEnvelope(envelope, { ...coord, botId: WORKER_A, senderId: WORKER_A }).ok, false);
  assert.equal(validateOutboundEnvelope(envelope, { ...coord, mode: "off" }).ok, false);
  const { envelope: toSelf } = parseInvocationEnvelope(fenced(env("task", { to: COORD })));
  assert.equal(validateOutboundEnvelope(toSelf, coord).ok, false);
  const { envelope: result } = parseInvocationEnvelope(
    fenced(env("result", { to: COORD, correlation_id: "inv-1" })),
  );
  assert.equal(validateOutboundEnvelope(result, { ...coord, botId: WORKER_A, senderId: WORKER_A }).ok, true);
  assert.equal(validateOutboundEnvelope(result, { ...coord, botId: WORKER_A, senderId: WORKER_A }).ok, true);
  const { envelope: resultWrong } = parseInvocationEnvelope(
    fenced(env("result", { to: WORKER_B, correlation_id: "inv-1" })),
  );
  assert.equal(validateOutboundEnvelope(resultWrong, { ...coord, botId: WORKER_A, senderId: WORKER_A }).ok, false);
});

test("invocation: store dedupes, budgets, and goes terminal", () => {
  const db = tempDb();
  try {
    const max = 3;
    const dispatch = parseInvocationEnvelope(fenced(env("task"))).envelope;
    // Inbound dispatch accepted and committed.
    assert.equal(checkInboundInvocation(db, dispatch, { senderId: COORD, coordinatorId: COORD, maxInvocationsPerTask: max }).ok, true);
    assert.equal(
      commitInboundInvocation(db, dispatch, { senderId: COORD, recipientId: WORKER_A, dispatch: null }).ok,
      true,
    );
    assert.equal(countTaskInvocations(db, "task-1"), 1);
    // Same invocation again — duplicate, even with a new message id
    // (the store keys on invocation_id, not the Discord message).
    assert.match(
      checkInboundInvocation(db, dispatch, { senderId: COORD, coordinatorId: COORD, maxInvocationsPerTask: max }).error,
      /duplicate/,
    );
    // A stale result: correlation points at nothing outstanding.
    const stale = parseInvocationEnvelope(
      fenced(env("result", { to: COORD, invocation_id: "inv-9", correlation_id: "inv-nope", terminal: true })),
    ).envelope;
    assert.match(
      checkInboundInvocation(db, stale, { senderId: WORKER_A, coordinatorId: COORD, maxInvocationsPerTask: max }).error,
      /stale result/,
    );
    // The real result correlates, marks the dispatch completed, and
    // closes the task (terminal:true).
    const result = parseInvocationEnvelope(
      fenced(env("result", { to: COORD, invocation_id: "inv-2", correlation_id: "inv-1", terminal: true, payload: { ok: true } })),
    ).envelope;
    const checked = checkInboundInvocation(db, result, { senderId: WORKER_A, coordinatorId: COORD, maxInvocationsPerTask: max });
    assert.equal(checked.ok, true);
    assert.equal(checked.dispatch.invocation_id, "inv-1");
    assert.equal(
      commitInboundInvocation(db, result, { senderId: WORKER_A, recipientId: COORD, dispatch: checked.dispatch }).ok,
      true,
    );
    assert.equal(getInvocation(db, "inv-1").status, "completed");
    assert.equal(isTaskTerminal(db, "task-1"), true);
    assert.equal(countTaskInvocations(db, "task-1"), 2);
    // A second result for the same task is now rejected (terminal
    // is checked before correlation — the task is closed).
    const late = parseInvocationEnvelope(
      fenced(env("result", { to: COORD, invocation_id: "inv-3", correlation_id: "inv-1", terminal: true })),
    ).envelope;
    assert.match(
      checkInboundInvocation(db, late, { senderId: WORKER_A, coordinatorId: COORD, maxInvocationsPerTask: max }).error,
      /terminal/,
    );
    // A new dispatch for the same (terminal) task is rejected too.
    const again = parseInvocationEnvelope(fenced(env("task", { invocation_id: "inv-4" }))).envelope;
    assert.match(
      checkInboundInvocation(db, again, { senderId: COORD, coordinatorId: COORD, maxInvocationsPerTask: max }).error,
      /terminal/,
    );
  } finally {
    db.close();
  }
});

test("invocation: budget is per task and counts dispatches + results", () => {
  const db = tempDb();
  try {
    const max = 2;
    const ctx = { senderId: COORD, coordinatorId: COORD, maxInvocationsPerTask: max };
    const d1 = parseInvocationEnvelope(fenced(env("task", { task_id: "t-budget", invocation_id: "b-1" }))).envelope;
    assert.equal(checkInboundInvocation(db, d1, ctx).ok, true);
    commitInboundInvocation(db, d1, { senderId: COORD, recipientId: WORKER_A, dispatch: null });
    // A non-terminal result is the second invocation; the task is
    // still open afterwards.
    const r1 = parseInvocationEnvelope(
      fenced(env("result", { to: COORD, task_id: "t-budget", invocation_id: "b-2", correlation_id: "b-1", terminal: false, payload: { partial: true } })),
    ).envelope;
    const checked = checkInboundInvocation(db, r1, { senderId: WORKER_A, coordinatorId: COORD, maxInvocationsPerTask: max });
    assert.equal(checked.ok, true);
    commitInboundInvocation(db, r1, { senderId: WORKER_A, recipientId: COORD, dispatch: checked.dispatch });
    assert.equal(isTaskTerminal(db, "t-budget"), false);
    assert.equal(countTaskInvocations(db, "t-budget"), 2);
    // Budget exhausted: a third invocation for this task is
    // rejected before queueing.
    const d2 = parseInvocationEnvelope(fenced(env("task", { task_id: "t-budget", invocation_id: "b-3" }))).envelope;
    assert.match(checkInboundInvocation(db, d2, ctx).error, /budget/);
    // A different task_id starts a fresh budget.
    const other = parseInvocationEnvelope(fenced(env("task", { task_id: "t-other", invocation_id: "b-9" }))).envelope;
    assert.equal(checkInboundInvocation(db, other, ctx).ok, true);
  } finally {
    db.close();
  }
});

test("invocation: outbound gate correlates results to received dispatches", () => {
  const db = tempDb();
  try {
    const max = 10;
    // Worker A received dispatch inv-1 from the coordinator.
    const dispatch = parseInvocationEnvelope(fenced(env("task"))).envelope;
    commitInboundInvocation(db, dispatch, { senderId: COORD, recipientId: WORKER_A, dispatch: null });
    // Sending its result is allowed and marks the dispatch done.
    const result = parseInvocationEnvelope(
      fenced(env("result", { to: COORD, invocation_id: "inv-2", correlation_id: "inv-1", terminal: true, payload: { ok: true } })),
    ).envelope;
    const outCtx = { senderId: WORKER_A, coordinatorId: COORD, maxInvocationsPerTask: max };
    const checked = checkOutboundInvocation(db, result, outCtx);
    assert.equal(checked.ok, true);
    assert.equal(
      commitOutboundInvocation(db, result, { senderId: WORKER_A, recipientId: COORD, dispatch: checked.dispatch }).ok,
      true,
    );
    assert.equal(getInvocation(db, "inv-1").status, "completed");
    // The same result re-sent is a duplicate, not a second send.
    assert.match(checkOutboundInvocation(db, result, outCtx).error, /duplicate/);
    // A result for a task this bot never received is stale (a
    // fresh task_id, so the terminal check does not fire first).
    const foreign = parseInvocationEnvelope(
      fenced(env("result", { to: COORD, task_id: "task-foreign", invocation_id: "inv-3", correlation_id: "inv-nope", terminal: true })),
    ).envelope;
    assert.match(checkOutboundInvocation(db, foreign, outCtx).error, /stale result/);
  } finally {
    db.close();
  }
});
