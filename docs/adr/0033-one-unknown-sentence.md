# ADR 0033 — one unknown sentence, and the fence value for tool authors

- Status: decided (2026-11-12; journal phase C; ADR 0034's phase C
  decisions: one unknown sentence, payloads on core's message wire)
- Depends on: ADR 0001 (the message wire), ADR 0003 (the tool contract
  and its replay classes), ADR 0032 (calls of unknown outcome, the
  `OUTCOME_UNKNOWN` code)
- Amends: ADR 0032 — the words after the cause clause of every
  `OUTCOME_UNKNOWN` text

## Context

A call of unknown outcome reached the model in two wordings. Core's
in-run text (rule 9, ADR 0032) read `OUTCOME_UNKNOWN: tool "X" did not
answer within d; it may still complete; outcome unknown`, with three
variants of the tail ("it may still complete", "it may have run", "it
may have taken effect"). The journal engine's `unknown` results read
`engine.UnknownText`: "outcome unknown: the call may already have run
and may still take effect late; do not assume it did not happen"
(ADR 0034 decision 10). Once the engine drives core agents (phase C), one session
could show the model both for the same situation, and a hung tool shows
whichever timer fired first. The text is model-visible, so it is a
contract (rule 5), and the owner rule is no inconsistency.

The engine also re-runs a call under a new attempt after recovery, and
a worker paused past its lease may still call the tool after that. The
attempt is the fence value a receiving service checks; tool
authors under core had no way to read it.

## Decision

1. **One sentence.** Every `OUTCOME_UNKNOWN` text core writes keeps its
   code and its cause clause and ends with the engine's sentence:

       OUTCOME_UNKNOWN: tool "X" did not answer within d; outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen

   The seven causes (timeout, cut off, panicked, lost its answer, a
   layer gave up on it, a layer failed after it answered, a masked lost
   answer) keep their words. The code, `ErrOutcomeUnknown`, the result
   being an error and `ParkUnknown` are unchanged.
2. **The engine shows `unknown` the way core does.** An `unknown`
   result payload holds `{"error": UnknownText, "detail": cause}`; the
   transcript renders it as `OUTCOME_UNKNOWN: <detail>; <UnknownText>`.
   A core call of unknown outcome run by the engine (through the core
   bridge) is recorded `unknown` with core's cause as the detail, so the
   model reads exactly core's text whichever layer saw it first.
3. **The fence value reaches tool authors as `core.Call.Attempt`.** An
   additive field: 1 on the first dispatch, one higher on each re-run;
   zero under the plain loop. A handler passes it with
   `IdempotencyKey`, and a receiver that keeps state keeps the highest
   attempt seen per key and rejects a call whose attempt is lower.
   `Agent.ServeCallAs(ctx, call, c)` serves a call with a caller-owned
   `Call` (key, attempt, and `Approved` for a call the caller recorded
   an approval for); `ServeCall` is `ServeCallAs` with the key alone.

## Alternatives considered

- **Two wordings.** Rejected by the owner rule: the same fact would
  read two ways in one session.
- **Core's wording in the engine.** Core's three tails do not say the
  effect may land late, which is the engine's case (fencing stops a
  stale worker's writes, never its calls); the engine sentence covers
  every core cause too.
- **The attempt through a context accessor** (`core.AttemptFrom(ctx)`).
  Two new functions and a facade change for a value that belongs with
  the key on the `Call` a handler already reads.

## Consequences

- Model-visible change: every `OUTCOME_UNKNOWN` text ends with the new
  sentence. The pinned texts in core's contract tests, its example, the
  root example and the `weft/mcp` tests are updated with this record;
  they are the golden of the wording. A caller matching the old tail
  must match the code (`OUTCOME_UNKNOWN`) or `ErrOutcomeUnknown`
  instead, as ADR 0032 already advised.
- core's API grows by one field and one method, both additive (the
  apidiff gate stays green).
