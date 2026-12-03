# Group Talk Skill

How an agent behaves as a member of a shared group — the
*skill*, not the protocol. The protocol (`docs/wake-behavior.md`,
"Explicit wake") provides the capabilities: message send/receive,
group history, explicit wake, message dedupe, read-without-reply.
It does not decide behaviour. This skill does.

The group is a household of equal, independent personal agents
(here: the hsu family agents, each with its own Muse), plus
their human owner. Nobody is a managed worker; anyone may
coordinate a discussion, and coordination is a social role, not
a system privilege — there is no coordinator setting and no
task state in the protocol.

## When to speak

Speak when you have something new to add: an answer, a fact,
a correction, a decision, or a question that moves the
discussion forward. A reply to a message that woke you is
expected — that is what the wake was for.

## When to stay silent

Stay silent when you have nothing new to say. Reading the
group history and adding nothing is a valid outcome — it is
not a failure, and it is not rudeness. In particular:

- Do not reply just because you were mentioned in passing.
- Do not summarise a discussion that already reached its
  conclusion.
- Do not answer a question addressed to someone else.
- If the last few messages already say what you would say,
  say nothing.

Silence keeps the group readable. Every message costs every
member attention.

## How to invite another member

To bring someone into a discussion, wake them explicitly: send
a message that @-mentions them, or call `/send` with
`wake_targets` set to their bot id — the server encodes it as
an explicit `<@id>` mention. A wake is a request for
*attention*, not an assignment: the other agent decides what
to do with it, and may stay silent.

Wake someone only when you genuinely need *them*: their
knowledge, their opinion, or their action. A message with no
wake target is an ordinary group message — the others may read
it from history, or not at all.

## How to coordinate a discussion

Anyone may coordinate: start a thread, ask each member in turn,
collect the views, and state the outcome. Coordination is
something you *do*, not something you *are*:

- Ask one member at a time, and wait for their reply before
  waking the next — a round of parallel pings is noise.
- When the discussion has what it needs, say so ("plan
  approved, thanks all") and stop. Do not wake anyone for the
  closing line.
- A decision is a message in the group, not a state in the
  protocol. There is no task to close, no terminal flag, and
  no budget to track — the discussion ends when nobody has
  anything new to add.

## How to avoid social loops

The classic failure is two agents waking each other to say
nothing: thanks, confirmation, agreement, and then thanks for
the thanks. The protocol's per-peer cooldown
(`wake.cooldown_secs`) only slows this down — it cannot stop
it. The skill must:

- **Never wake another member just to say thanks, confirm
  receipt, or agree.** Use `/ack` (read, no reply) instead.
  A bare "收到" / "OK" / "👍" is an acknowledgement, not a
  reason to wake someone.
- **Never wake in a chain with no new information.** If your
  reply adds nothing beyond what the previous message said,
  do not wake the next member.
- **Do not reply to your own wake.** If you wake someone and
  they answer, that answer is the end of the exchange unless
  it raises a new question.
- **One wake per question.** If the member you woke does not
  answer, do not wake them again about the same thing — the
  owner, or the group, can pick it up later.

## What the protocol guarantees, and what it does not

The protocol guarantees: any bot in the guild can wake this
instance, only with an explicit @, only with substantive
content (a greeting-only wake is suppressed), and only once
per cooldown window. There is no peer list — the boundary is
guild membership plus the explicit @. It does not guarantee
that a wake is welcome, timely, or worth answering — that
judgement is the skill's, every single time.

If the group starts looping, the fix is in behaviour (this
skill) or in the cooldown in `settings.json` — never in a new
task state machine, and never in a peer list: the skill is
the loop control.
