/**
 * Agent-to-agent invocation (issue #2) — structured envelope +
 * persistent invocation store.
 *
 * A coordinator bot invokes a worker by sending a Discord message
 * whose text carries a fenced envelope block:
 *
 *   ```twelve-invoke
 *   {"kind":"task","to":"1577877116727590912","task_id":"t-1",
 *    "invocation_id":"inv-1","parent_id":null,"correlation_id":null,
 *    "terminal":false,"payload":{"text":"..."}}
 *   ```
 *
 * Kinds: task / ask / review are dispatches (coordinator -> worker);
 * result / blocked are outcomes (worker -> coordinator). Identity is
 * always matched against transport-authenticated ids (Discord
 * author.id for inbound, the bot's own id for outbound) — never
 * against names or text claims. `from`, when present, must equal
 * the authenticated sender; when absent it defaults to the sender.
 *
 * The store lives in the queue DB (`invocations` table):
 * - invocation_id is the primary key: the same invocation sent
 *   twice — even as two different Discord messages — is a
 *   duplicate and is rejected before queueing.
 * - A dispatch row is 'dispatched' while outstanding; an accepted
 *   result marks it 'completed' (or 'blocked').
 * - A task is terminal once a terminal result (kind result with
 *   terminal:true, or kind blocked) was accepted for it; further
 *   envelopes for that task_id are stale.
 * - Budget: at most max_invocations_per_task rows per task_id
 *   (dispatches + results share one budget for the whole task
 *   tree); a new task_id starts a fresh budget.
 *
 * Delivery is at-least-once like the rest of the queue (see
 * docs/wake-behavior.md): the envelope rides in the message text,
 * so a reclaimed record can be replied to twice. The fence here
 * stops two *live* claimants from both acting, and stops
 * duplicates, stale results and budget overruns before queueing.
 *
 * Node stdlib only.
 */

export const INVOCATION_KINDS = ["task", "ask", "review", "result", "blocked"];
export const DISPATCH_KINDS = ["task", "ask", "review"];
export const RESULT_KINDS = ["result", "blocked"];

const ENVELOPE_FENCE = "```twelve-invoke";
const SNOWFLAKE_RE = /^\d+$/;

function isPlainObject(v) {
  return v !== null && typeof v === "object" && !Array.isArray(v);
}

/** Extract the raw JSON string of the first ```twelve-invoke block, or null. */
export function extractEnvelopeBlock(text) {
  if (typeof text !== "string") return null;
  const start = text.indexOf(ENVELOPE_FENCE);
  if (start < 0) return null;
  const after = text.slice(start + ENVELOPE_FENCE.length);
  const end = after.indexOf("```");
  if (end < 0) return null;
  return after.slice(0, end).trim();
}

/**
 * Parse + structurally validate an envelope from message text.
 * Returns { ok: true, envelope } with a normalized envelope, or
 * { ok: false, error }. A message with no envelope block returns
 * { ok: false, error: "no envelope" } — ordinary chat, not an error.
 */
export function parseInvocationEnvelope(text) {
  const raw = extractEnvelopeBlock(text);
  if (raw === null) return { ok: false, error: "no envelope" };
  let obj;
  try {
    obj = JSON.parse(raw);
  } catch {
    return { ok: false, error: "envelope is not valid JSON" };
  }
  if (!isPlainObject(obj)) return { ok: false, error: "envelope must be a JSON object" };
  if (!INVOCATION_KINDS.includes(obj.kind)) {
    return { ok: false, error: `unknown invocation kind: ${JSON.stringify(obj.kind)}` };
  }
  if (typeof obj.to !== "string" || !SNOWFLAKE_RE.test(obj.to)) {
    return { ok: false, error: "envelope.to must be a snowflake id string" };
  }
  if (obj.from !== undefined && obj.from !== null && (typeof obj.from !== "string" || !SNOWFLAKE_RE.test(obj.from))) {
    return { ok: false, error: "envelope.from must be a snowflake id string" };
  }
  if (typeof obj.task_id !== "string" || obj.task_id === "") {
    return { ok: false, error: "envelope.task_id must be a non-empty string" };
  }
  if (typeof obj.invocation_id !== "string" || obj.invocation_id === "") {
    return { ok: false, error: "envelope.invocation_id must be a non-empty string" };
  }
  if (obj.parent_id !== undefined && obj.parent_id !== null && (typeof obj.parent_id !== "string" || obj.parent_id === "")) {
    return { ok: false, error: "envelope.parent_id must be a string or null" };
  }
  if (obj.correlation_id !== undefined && obj.correlation_id !== null && (typeof obj.correlation_id !== "string" || obj.correlation_id === "")) {
    return { ok: false, error: "envelope.correlation_id must be a string or null" };
  }
  if (obj.terminal !== undefined && typeof obj.terminal !== "boolean") {
    return { ok: false, error: "envelope.terminal must be a boolean" };
  }
  if (!isPlainObject(obj.payload)) {
    return { ok: false, error: "envelope.payload must be an object" };
  }
  if (RESULT_KINDS.includes(obj.kind) && (obj.correlation_id === undefined || obj.correlation_id === null)) {
    return { ok: false, error: "result/blocked envelopes must carry correlation_id" };
  }
  const envelope = {
    kind: obj.kind,
    to: obj.to,
    from: obj.from ?? null,
    task_id: obj.task_id,
    invocation_id: obj.invocation_id,
    parent_id: obj.parent_id ?? null,
    correlation_id: obj.correlation_id ?? null,
    terminal: obj.terminal === true,
    payload: obj.payload,
  };
  if (envelope.to === envelope.from) {
    return { ok: false, error: "envelope.to must differ from envelope.from" };
  }
  return { ok: true, envelope };
}

/**
 * Static inbound checks (no DB): the envelope must be addressed to
 * this bot, from the authenticated sender, and the sender must be
 * the configured coordinator for dispatches. `ctx`:
 * { botId, senderId, senderIsBot, coordinatorId, mode }.
 * Returns { ok: true } or { ok: false, error }.
 */
export function validateInboundEnvelope(envelope, ctx) {
  if (!ctx || ctx.mode !== "coordinator") return { ok: false, error: "a2a is off for this place" };
  if (ctx.senderIsBot !== true) return { ok: false, error: "invocations only come from bot senders" };
  if (!ctx.coordinatorId) return { ok: false, error: "no coordinator configured for this place" };
  const sender = ctx.senderId != null ? String(ctx.senderId) : "";
  if (envelope.from !== null && envelope.from !== sender) {
    return { ok: false, error: "envelope.from does not match the authenticated sender" };
  }
  if (envelope.to !== String(ctx.botId)) {
    return { ok: false, error: "envelope is addressed to a different bot" };
  }
  if (DISPATCH_KINDS.includes(envelope.kind) && sender !== String(ctx.coordinatorId)) {
    return { ok: false, error: "only the coordinator can dispatch" };
  }
  return { ok: true };
}

// ---------------------------------------------------------------------------
// Store (invocations table in the queue DB)
// ---------------------------------------------------------------------------

export function ensureInvocationSchema(db) {
  db.exec(`
    CREATE TABLE IF NOT EXISTS invocations (
      invocation_id TEXT PRIMARY KEY,
      task_id TEXT NOT NULL,
      kind TEXT NOT NULL,
      sender_id TEXT NOT NULL,
      recipient_id TEXT NOT NULL,
      parent_id TEXT,
      correlation_id TEXT,
      terminal INTEGER NOT NULL DEFAULT 0,
      status TEXT NOT NULL DEFAULT 'dispatched',
      created_at INTEGER,
      updated_at INTEGER
    );
    CREATE INDEX IF NOT EXISTS idx_invocations_task ON invocations(task_id);
    CREATE INDEX IF NOT EXISTS idx_invocations_status ON invocations(status);
  `);
}

export function getInvocation(db, invocationId) {
  if (invocationId === null || invocationId === undefined) return null;
  return db.prepare("SELECT * FROM invocations WHERE invocation_id = ?").get(String(invocationId)) || null;
}

export function countTaskInvocations(db, taskId) {
  const row = db.prepare("SELECT COUNT(*) AS n FROM invocations WHERE task_id = ?").get(String(taskId));
  return row ? row.n : 0;
}

/** True once a terminal result/blocked was accepted for this task. */
export function isTaskTerminal(db, taskId) {
  const row = db
    .prepare(
      "SELECT 1 FROM invocations WHERE task_id = ? AND terminal = 1 AND status IN ('completed', 'blocked') LIMIT 1",
    )
    .get(String(taskId));
  return Boolean(row);
}

/**
 * Insert an invocation row. Returns { ok: true } or
 * { ok: false, error: "duplicate invocation" } when the
 * invocation_id already exists (same invocation re-sent, even as a
 * new Discord message).
 */
export function recordInvocation(db, envelope, { senderId, recipientId, status }) {
  const now = Math.floor(Date.now() / 1000);
  try {
    db.prepare(
      "INSERT INTO invocations " +
        "(invocation_id, task_id, kind, sender_id, recipient_id, parent_id, correlation_id, terminal, status, created_at, updated_at) " +
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
    ).run(
      envelope.invocation_id,
      envelope.task_id,
      envelope.kind,
      String(senderId),
      String(recipientId),
      envelope.parent_id,
      envelope.correlation_id,
      envelope.terminal ? 1 : 0,
      status,
      now,
      now,
    );
  } catch (err) {
    if (String(err?.message || "").includes("UNIQUE constraint failed")) {
      return { ok: false, error: "duplicate invocation" };
    }
    throw err;
  }
  return { ok: true };
}

/**
 * Mark a dispatched invocation completed/blocked, but only while it
 * is still 'dispatched' (compare-and-set: a second completion is a
 * no-op). Returns true when the row changed.
 */
export function completeDispatch(db, invocationId, status) {
  const info = db
    .prepare("UPDATE invocations SET status = ?, updated_at = ? WHERE invocation_id = ? AND status = 'dispatched'")
    .run(status, Math.floor(Date.now() / 1000), String(invocationId));
  return info.changes > 0;
}

/**
 * Full inbound gate (store checks, after the static ones): dedupe,
 * terminal task, budget, and — for results — correlation to an
 * outstanding dispatch from this coordinator. Returns
 * { ok: true, dispatch } (dispatch is the outstanding row for
 * results, null for dispatches) or { ok: false, error }.
 */
export function checkInboundInvocation(db, envelope, { senderId, coordinatorId, maxInvocationsPerTask }) {
  ensureInvocationSchema(db);
  if (getInvocation(db, envelope.invocation_id)) {
    return { ok: false, error: "duplicate invocation" };
  }
  if (isTaskTerminal(db, envelope.task_id)) {
    return { ok: false, error: "task is terminal" };
  }
  if (countTaskInvocations(db, envelope.task_id) >= maxInvocationsPerTask) {
    return { ok: false, error: "invocation budget exhausted for this task" };
  }
  if (RESULT_KINDS.includes(envelope.kind)) {
    const dispatch = getInvocation(db, envelope.correlation_id);
    if (!dispatch || !DISPATCH_KINDS.includes(dispatch.kind) || dispatch.status !== "dispatched") {
      return { ok: false, error: "stale result: no outstanding task for this correlation" };
    }
    if (dispatch.task_id !== envelope.task_id) {
      return { ok: false, error: "stale result: correlation task does not match" };
    }
    if (coordinatorId && String(dispatch.sender_id) !== String(coordinatorId)) {
      return { ok: false, error: "stale result: task was not dispatched by this coordinator" };
    }
    if (String(dispatch.recipient_id) !== String(senderId)) {
      return { ok: false, error: "stale result: sender is not the dispatched worker" };
    }
    return { ok: true, dispatch };
  }
  return { ok: true, dispatch: null };
}

/**
 * Commit an accepted inbound invocation after the queue insert:
 * record the row (dispatches as 'dispatched', results as
 * 'completed'/'blocked'), and for results mark the outstanding
 * dispatch completed/blocked.
 */
export function commitInboundInvocation(db, envelope, { senderId, recipientId, dispatch }) {
  ensureInvocationSchema(db);
  const isResult = RESULT_KINDS.includes(envelope.kind);
  const status = isResult ? (envelope.kind === "blocked" ? "blocked" : "completed") : "dispatched";
  const recorded = recordInvocation(db, envelope, { senderId, recipientId, status });
  if (!recorded.ok) return recorded;
  if (isResult && dispatch) {
    completeDispatch(db, dispatch.invocation_id, status);
  }
  return { ok: true };
}

/**
 * Static outbound checks (no writes): only the coordinator may
 * dispatch, and only to a configured worker; results must
 * correlate to a dispatch this bot actually received. `ctx`:
 * { botId, senderId, coordinatorId, workerIds, mode }.
 * Returns { ok: true } or { ok: false, error }.
 */
export function validateOutboundEnvelope(envelope, ctx) {
  if (!ctx || ctx.mode !== "coordinator") return { ok: false, error: "a2a is off for this place" };
  if (!ctx.coordinatorId) return { ok: false, error: "no coordinator configured for this place" };
  const sender = ctx.senderId != null ? String(ctx.senderId) : String(ctx.botId);
  if (envelope.from !== null && envelope.from !== sender) {
    return { ok: false, error: "envelope.from does not match the sender" };
  }
  if (DISPATCH_KINDS.includes(envelope.kind)) {
    if (sender !== String(ctx.coordinatorId) || String(ctx.botId) !== String(ctx.coordinatorId)) {
      return { ok: false, error: "only the coordinator can dispatch" };
    }
    const workers = Array.isArray(ctx.workerIds) ? ctx.workerIds.map(String) : [];
    if (!workers.includes(envelope.to)) {
      return { ok: false, error: "envelope.to is not a configured worker" };
    }
    if (envelope.to === String(ctx.botId)) {
      return { ok: false, error: "coordinator cannot dispatch to itself" };
    }
  }
  if (RESULT_KINDS.includes(envelope.kind)) {
    if (envelope.to !== String(ctx.coordinatorId)) {
      return { ok: false, error: "results must be addressed to the coordinator" };
    }
  }
  return { ok: true };
}

/**
 * Full outbound gate (store checks, after the static ones).
 * Returns { ok: true, dispatch } or { ok: false, error }.
 * For results, dispatch is the received dispatch being answered.
 */
export function checkOutboundInvocation(db, envelope, { senderId, coordinatorId, maxInvocationsPerTask }) {
  ensureInvocationSchema(db);
  if (getInvocation(db, envelope.invocation_id)) {
    return { ok: false, error: "duplicate invocation" };
  }
  if (isTaskTerminal(db, envelope.task_id)) {
    return { ok: false, error: "task is terminal" };
  }
  if (countTaskInvocations(db, envelope.task_id) >= maxInvocationsPerTask) {
    return { ok: false, error: "invocation budget exhausted for this task" };
  }
  if (RESULT_KINDS.includes(envelope.kind)) {
    const dispatch = getInvocation(db, envelope.correlation_id);
    if (!dispatch || !DISPATCH_KINDS.includes(dispatch.kind) || dispatch.status !== "dispatched") {
      return { ok: false, error: "stale result: no outstanding task for this correlation" };
    }
    if (dispatch.task_id !== envelope.task_id) {
      return { ok: false, error: "stale result: correlation task does not match" };
    }
    if (coordinatorId && String(dispatch.sender_id) !== String(coordinatorId)) {
      return { ok: false, error: "stale result: task was not dispatched by this coordinator" };
    }
    if (String(dispatch.recipient_id) !== String(senderId)) {
      return { ok: false, error: "stale result: this bot was not dispatched this task" };
    }
    return { ok: true, dispatch };
  }
  return { ok: true, dispatch: null };
}

/**
 * Commit an outbound invocation after the send succeeds: record
 * the row and, for results, mark the answered dispatch
 * completed/blocked.
 */
export function commitOutboundInvocation(db, envelope, { senderId, recipientId, dispatch }) {
  ensureInvocationSchema(db);
  const isResult = RESULT_KINDS.includes(envelope.kind);
  const status = isResult ? (envelope.kind === "blocked" ? "blocked" : "completed") : "dispatched";
  const recorded = recordInvocation(db, envelope, { senderId, recipientId, status });
  if (!recorded.ok) return recorded;
  if (isResult && dispatch) {
    completeDispatch(db, dispatch.invocation_id, status);
  }
  return { ok: true };
}
