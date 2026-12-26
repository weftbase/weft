# Life of a step, life of a tool call

Where each thing sits, in order. The first part is core's loop (a plain
`Generate` or `Stream`); the last part, [under `weft/thread`](#under-weftthread-the-journal-engine),
is what the journal engine adds around each model step and each call of a
session. **Phases are documentation; seams are
code.** A named phase here never becomes a hook — behaviour attaches at
the two middleware seams (ADR 0006), observation at the tap (ADR 0004)
and in the loop's own spans and log lines (ADR 0016).

## A step

```
loop builds ModelRequest
  system  = Instructions
  tools   = ToolSource() if set, else the static list
  thinking, SequentialTools
        │
        ▼
PrepareStep (the one loop knob): rewrite the request per step —
  messages, tools, system; what it returns is what the step both
  advertises and dispatches against (nils/duplicates fail the run);
  PromptSnippets compose after it, from the tools it returned
        │
        ▼
system = Instructions + PromptSnippets of the (prepared) tools
        │
        ▼
┌─ `chat` span begins (ADR 0016): it wraps the whole chain, so one
│  span per step measures the chain's outcome; spans an adapter starts
│  for its own HTTP calls parent under it
│  — and the chain's context carries the reporter (weft.ReportFromContext):
│  mw.Retry/mw.Fallback (and any adapter that opts in) report each attempt,
│  an `attempt` span under `chat`; reporting, not a seam (ADR 0016)
model middleware chain (WrapModel; first listed = outermost)
  mw.Log ─── observation: request summary, finish, duration
  mw.Files ─ shaping: open each file reference as a fresh link or its bytes
  mw.Retry ─ alternative dispatch: retry a call that failed before any event
  mw.Fallback ─ alternative dispatch: another model on failure
  mw.RepairJSON ─ shaping: fix truncated tool-call arguments once
        │
        ▼
adapter (weft/openai, weft/anthropic, weft/google) → vendor SDK → HTTP
        │  ModelTextDelta / ModelReasoningDelta / ModelToolCallDelta /
        │  ModelToolCall … ModelFinish
        ▼
contract enforcement (ErrModelContract: exactly one finish, nothing after it)
        │
        ▼
└─ `chat` span ends: usage, finish reason, tool-call count — or the
   error status when the stream failed
        │
        ▼
transcript: one assistant message (reasoning parts, text, tool calls)
        │
        ├─ max_tokens with calls → every call fails without executing
        │                          (ADR 0002 "fail truncated calls")
        └─ calls → life of a tool call (below), then one tool message
        │
        ▼
StepFinish → pending approvals? (parked) → StopWhen? (its condition's
        │  name: StepCountIs(1) on a text step reports step_count_is:1)
        │  → steering drain (a delivery redirects into one more step)
        │  → no calls? (final_answer) → RunFinish
        │  (a run-ending step succeeds even if it overshot a budget)
        ▼
the continuation point: budgets (MaxModelRetries, UsageLimit, DetectLoops;
  first breach wins) → the next step (MaxSteps bounds it)
```

## A tool call

```
approval boundary: RequireApproval or a park rule (ParkOn, ParkAllExcept,
                   ParkSource), not approved by the resume's decision →
                   ToolApprovalRequested (Seq, in call order) instead of
                   ToolStart; the call waits on RunFinish.ToolApprovals —
                   no slot, no middleware, nothing below runs
        │
        ▼
slot acquisition (Parallelism(n); Parallelism(1) = one at a time;
                  a Sequential tool = barrier: wait, run alone, resume)
        │
        ▼
ToolStart (Seq assigned under the ordering lock)
        │
        ▼
Call.IdempotencyKey set (the run-scoped key)
        │
        ▼
── containment boundary: panics and Timeout are handled here, outside ──
        │
        ▼
┌─ `execute_tool` span begins on the call's ctx (ADR 0016): a span the
│  handler starts — an HTTP client's, a child run's invoke_agent — is
│  its child
agent WrapTools chain (first listed = outermost)
  mw.Audit ──── observation: run, step, call, duration, error + cause
  AuthUser ──── decoration: verified data onto ctx (ExampleWrapTools_context)
  mw.MapErrors ─ shaping: plain errors → coded ToolErrors (after next)
        │
        ▼
per-tool WrapTools chain (Tool(..., weft.WrapTools(...)))
        │
        ▼
base
  resolve name ─────────── unknown → NO_SUCH_TOOL
  look-alike keys ───────── a key written twice, or a declared key in
                            another case, or data after the arguments →
                            INVALID_INPUT naming the key. The loop and a
                            session look before the rule is asked, so
                            nobody judges such a call
  approval rule? ───────── not Call.Approved: the tool's rule is asked
                            (core/seam's CallTool, ServeCallAs: no run to
                            park; the loop asked it above): AutoApprove runs it Approved,
                            AutoDeny → "DENIED: <reason>", AskApprover /
                            RequireApproval → ErrApprovalRequired
  dispatch gate ─────────── a host's (core/seam's ServeCallGated) only:
                            refused → ErrNotDispatched; the handler
                            never runs
  handler middleware ────── WrapHandler (first listed = outermost): the
                            handler's side — reached only by a call
                            allowed to start; may answer instead of
                            the handler
  decode (StrictInput) ──── failure → INVALID_INPUT naming the field
  handler ───────────────── string verbatim / JSON; error or *ToolError
        │
        ▼
── containment boundary ── panic → "tool X panicked"; Timeout → "timed out"
                           (not Idempotent and the handler started: a
                           panic, a Timeout or a cancel → OUTCOME_UNKNOWN;
                           so does a middleware's failure, panic or park
                           after a handler that answered with no error
                           or still runs, and a result that cannot be
                           encoded as JSON (a NaN) — ADR 0032's 2026-11-05
                           amendment)
        │
        ▼
render: *ToolError → "CODE: message"; other error → its text
cap: MaxResultBytes (per tool, else per agent) + visible marker —
     over an edited call's EDITED line too (EditToolCall), and over a
     person's own answer (ResolveToolCall, a session's Resolve: its
     record holds the text whole, the model is shown the capped one)
        │
        ▼
└─ `execute_tool` span ends before ToolFinish (result bytes, pending,
   or Error status + error.type — never the result text)
        │
        ▼
ToolFinish (Seq) → ToolResultPart, in call order, on the step's tool message
```

**The idempotency key and the gate** (ADR 0031, the dispatch seam).
Every call the core loop executes carries `Call.IdempotencyKey` (read it
with `weft.CallFromContext`): pass it to an API that deduplicates (a
payment provider's `Idempotency-Key`) so a call executed twice takes
effect once. In a plain run it is run-scoped (32 hex digits of the
SHA-256 of the run id, the step's index — or `resume` for a call a
resume runs — and the call id, stable for one run and never shared by
two of its calls).
`Call.Attempt` is zero in a plain run. A plain run has no dispatch
gate: the gate is a host's, one that records each call before it runs
it (weft/thread's journal engine serves every call through
`core/seam`'s `ServeCallGated`, under the key its intent stored). It
sits after every middleware and the approval check, right before the
handler: a call held at the approval boundary never reaches it, and a
refusal is an error wrapping `ErrNotDispatched`. A `CallTool` from
inside a handler is keyed (from the dispatching call's key and its
position) and passes the gate its dispatching call was served under,
`Call.Outer` naming the dispatching call. A park of such a call is the handler's to
read (`ErrApprovalRequired` from `CallTool`); returned by the handler it
fails the dispatching call, never parks it. An `ErrApprovalRequired` any
tool layer or handler returns is an ordinary error: approval is the
tool's rule's. A `CallTool` from a
`WrapTools` middleware, before the call's handler started, is no
handler's inner call: it runs under a key of its own, never the
handler's. The handler's `CallTool` resolves against the run's
`OnlyTools` narrowing. A run started on a call's context (a
`Subagent`'s child) inherits none of the call's scope: not the gate,
the park rule (`ParkAllExcept` excepted: default-deny only tightens on
the way down) or the narrowing.

**A call answered from outside** (`core/seam`'s `AnswerCall`). A test
run of an agent must run no real tool, so its host serves each call with
an answer function. Everything outside the chain stays as drawn: the
events, the span, the containment, the unknown-outcome texts, the cap. Of
the chain only the base runs: resolve the name, refuse look-alike keys,
decode; then the answer, where the handler would start. Both `WrapTools`
levels, `WrapHandler`, the approval rule, the park rule and the handler
are left out. The decode still runs an input type's own `UnmarshalJSON`,
and a `RawTool`'s arguments reach the answer unchecked, for its handler
checks them. A `CallTool` on the answer's context is refused
(`ErrNotDispatched`) before the inner tool's chain. The host enforces the
deadline, as under `ServeCallGated`. A new layer that runs a tool's or an
agent's code on a call belongs in `chain`, not in `chainBase`: the base
is what an answered call runs too.

Where a **subagent's child run** sits: inside the handler line above.
The `Subagent` handler calls the child agent's `execute` on the call's
ctx, so the child occupies the slot like any tool; its events are
wrapped (`Nested`, Seq from this run's counter, under this step's
ordering lock) between the delegating call's `ToolStart` and
`ToolFinish`, and its usage is recorded per call before the finish:
nothing of the child crosses the finish (the late-event rule, ADR 0014).
The child of a `thread.Subagent` is not a run inside a handler: it is a child
session the engine creates (below).

## The two conventions

- **Context decoration.** Middleware that verifies something (a user, a
  tenant, a quota) puts it on ctx before `next`; the handler reads it
  through a typed accessor, exactly like `weft.CallFromContext`.
  Decorate only with what the middleware verified; derive business
  values in the handler after decode.
- **Error shaping.** Handlers return `*weft.ToolError` when the model
  should branch on a code; `mw.MapErrors` codes everything else
  centrally. The cause (`ToolError.Err`) is for `Audit` and
  `errors.As`, never for the model.

## Resuming an approval

```
Generate(res.Resume(ApproveToolCall(id), DenyToolCall(id2, reason), …))
        │
        ▼
exactly one decision per waiting call, every edit one its tool
decodes? else ErrUndecided / ErrInvalidDecision, before anything runs
        │
        ▼
repair, exempting the last assistant message's unresolved calls
        │
        ▼
ToolApprovalDecided per call, in call order
        │
        ▼
approved / edited → the tool-call chain above, Call.Approved = true
                    (edited: on the person's arguments, EDITED line)
denied            → DENIED: <reason>
resolved          → the person's text, verbatim (an error for
                    ResolveToolCallError); the handler never runs
        │
        ▼
results complete the earlier tool message → first model call of this run
```

Under `weft/thread` nobody resumes by hand: a decision is an inbox row
and the next wake applies it (below).

## Under `weft/thread`: the journal engine

A session runs its turns on the format-8 engine (ADR 0034). The engine
drives core one model step at a time and dispatches the calls itself, so
every effect is written down before it can happen. The stored bytes are in
[journal-format.md](journal-format.md); what the engine does not do is in
[limits.md](limits.md); the decisions in
[ADR 0034](adr/0034-journal-format-8.md).

### A wake

```
Send / an approval's answer / Steer / Cancel / a child's answer / a late tool answer
        │  an inbox row (unfenced, no lease), committed with the session's wake time
        ▼
a wake: a Worker (Run, or Wake from a queue or Due)
        │
        ▼
Claim: a new epoch and lease on the store's clock (refused while one is live)
        │
        ▼
read the inbox → plan one action (pure: journal + inbox + store's now)
        │  answers, then rows that apply to nothing and session records,
        │  then a cancel, then decisions, then messages
        ▼
execute: one append per decision point (rows it consumed ride the same append)
        │  … read the inbox again before any intent, model call, expiry or
        │  turn end that follows an append (before a call held back starts:
        │  look for a stop alone); plan; execute …
        ▼
Release with the next wake (a deadline, or now while work remains);
refused while a row is unconsumed, so the loop drains it first
```

The lease is per wake (the Storage's `thread.LeaseTTL`, default 30 s), renewed in the
background while a model call or a tool runs; the worker treats it as lost
at 90% of the TTL on its own monotonic timer. A worker that loses it stops
dispatching and cancels every running tool's context; the store refuses its
writes. Fencing stops writes, never calls.

### A model step

```
plan: the open turn needs a model answer
        │  (the agent's MaxSteps, UsageLimit, DetectLoops and MaxModelRetries,
        │   then the session's MaxRestarts, are judged here, per turn, from
        │   the turn's records)
        ▼
one append: a `model` intent (non-critical, no head) under a fresh step id
        │
        ▼
the compaction trigger; a compaction it writes is one append (at most
ModelTimeout; not once two asks of the step were cut off)
        │
        ▼
one core run over the transcript (corebridge): the agent's WrapModel chain,
its retries, its spans; seam.ReturnCalls() so the run executes no tool
        │
        ▼
one append: the model result (provider stamp, usage, hashes of the system
text, tool list and params it was shown)
        │  (a max_tokens answer with calls: + an intent and a "not executed"
        │   result per call, in this append; the model is asked again)
        ▼
one append: one intent per call
        │
        ▼
dispatch (below), then one append per result as each call answers
```

Each model step is one core run, so `OnRunEnd` and `Tap`'s run events fire
per step, with no waiting call on them (L28). An answer that does not fit the segment, a model error and a
model timeout all end the turn `model_error`. A call that leaves no recorded answer
(the wake crashed, was killed, or failed the append after the answer)
leaves its intent alone on the records; the next wake asks again under a
new step id. Model intents since the turn's last model result are one call
and its restarts: past `thread.MaxRestarts` (default 5) the turn ends
`restart_limit` without asking (L8). The re-ask after a context overflow
(the step compacts, reason `overflow`, and is asked again) is not a
restart: the overflowed call was answered, with the overflow.

### Intent before dispatch

Every call gets a `tool` intent (a `child` intent for a child call),
written with its siblings in one append before any call starts. The intent freezes what recovery needs:

- `key`: the idempotency key, minted once from the session's salt, the
  step id and the revision (`k1:…`), never recomputed. The handler
  reads it as `Call.IdempotencyKey`; an MCP call sends it in `_meta` as
  `ai.weftbase/idempotency_key`.
- `class`: the tool's replay class at dispatch (`never`, `safe`, `keyed`).
  A later deploy that changes the class cannot re-run an old in-flight call
  under the new one.
- `schema`, `authz` (the decisions or grants that allowed
  the call), and `holder`, an assignment id minted with the intent: only an
  answer from the holder is applied.
- `ttl_ms`: the call's deadline, from the append: its own timeout,
  `seam.CallTimeout` (the tool's `Timeout`, else the agent's, else
  the engine's 5 minutes), plus the time the calls dispatched ahead of it may take (see
  Dispatch order). A call nothing holds back freezes its own timeout.
Every tool intent gets a `started` record naming its attempt before its
handler starts (below). An intent with no result means *maybe started*,
unless no `started` record names it: then it never ran. A step's intents land in
one append, so a refused append starts no call at all.

### The started mark

Calls that start together, a dispatch group, get one non-critical
`started` record naming each (step, attempt), durable before any of their
handlers runs. When the whole batch starts at once (one call, or
no `Sequential` tool and no more calls than `Parallelism`, with nothing
else running), the mark rides in the intents' own append: no extra commit,
and nothing but a crash comes between that append and the dispatch.
Otherwise each release of the queue (`Sequential`, `Parallelism`, an
approval decided later) writes its own mark in its own append just before
it dispatches; if that append fails, none of the group starts. A call
whose deadline has already passed is left out (it is `canceled`, unrun).
An older reader skips the record and treats every intent as maybe started.

### Attempt

`attempt` counts dispatches of the same request: 1 for the first, one more
for each re-run (recovery, a `Reconcile` "not found"). It is not part of
the key: a re-run keeps its key. The handler reads it as `Call.Attempt`,
and an MCP call sends it in `_meta` as `ai.weftbase/attempt`. It is the
fence value: a receiving service that keeps the highest attempt per key and
rejects a lower one refuses a stale worker's call (ADR 0033). A
result names the attempt it answers; an answer for an older attempt is
stored as `late` and never applied.

### Dispatch order

Calls start as core's loop starts a step's calls: in call order,
while fewer than the agent's `Parallelism` run (`Parallelism(1)`: one at a
time), and a call to a `Sequential` tool only when no other call runs,
alone. The first call that cannot start holds back every later one, so no
call overtakes another. Child calls are not gated: a child session is not a
call the wake runs. Under push (`thread.WakeBudget`), a batch starts only if its
calls, timed by their timeouts under these rules, fit the budget left.

Waiting in the queue never uses a call's own timeout. Each
intent's `ttl_ms` is where the call's timeout ends when every call is laid
out under these rules, each taking its whole timeout: in call order, at
most `Parallelism` at once, a `Sequential` call once every earlier one has
finished. Three calls with a 500 ms timeout under `Parallelism(1)` freeze
500, 1000 and 1500 ms; under `Parallelism(2)`, 500, 500 and 1000 ms. A
call whose intent is written while this wake still runs or holds gated
calls (an approval decided mid-step) starts after them, and its deadline
also covers their time left.

### The deadline: `canceled`, `unknown`, and the late answer

```
call's deadline = intent sent + ttl_ms
handler's window = until min(its start + its own timeout, the call's deadline)
        │
        ├─ the append (or the calls ahead) took the whole deadline: the
        │      call is not dispatched → `canceled` (it never ran)
        ├─ the handler answers in time → `ok` or `error` (a ModelRetry error
        │      carries "retry": true and counts toward MaxModelRetries)
        └─ the window ends first: the handler's ctx is canceled
               ├─ Safe → `error`, final
               └─ any other class → `unknown`; the engine keeps watching the
                  handler. If it answers later, that answer (its output or
                  its own error) is offered to the inbox from the attempt's
                  holder and applied over `unknown` with no model call.
                  The model sees it in place of `unknown` if it did not read
                  that yet, else as a message after it
                  (journal-format.md, "A late answer")
```

A person can close a call that reads `unknown` too ("it was done", "it was
not done"). That answer is final: an answer of the tool that comes later is
kept as a note, and the model is told when the two do not agree
(journal-format.md, "A person's answer").

A late answer is taken also when the wake failed before it recorded the
`unknown`. If it comes before the next wake it is the call's ordinary
result; otherwise that wake recovers the call by its class (below) first.
If the store does not confirm such an answer, a warning on `slog.Default`
names the session, the step and the tool.

Through the core bridge a handler that returns its own error after its ctx
ended is core's `OUTCOME_UNKNOWN` (core rule 1), so it stays `unknown`
(L6).

### Recovery: a step found started with no answer

A wake that claims a session whose last writer died finds intents with no
result. A call no `started` record names for any of its intents never
ran: whatever its class, it is
dispatched again under a new attempt (the same key), its `ttl_ms` what is
left of the deadline its first intent froze, or it ends `canceled` once
that deadline has passed (as a call the queue held past its deadline does
in a live wake). Any other call may have started, so the class frozen in
the intent decides: one whose latest intent has a mark, and also one
whose latest attempt never ran after an earlier attempt that did (with a
mark) — that earlier attempt may have taken effect:

| Class | Recovery |
|---|---|
| `safe` | run again: a new attempt, the same key |
| `keyed` | run again under the same key (a key never expires) |
| `never` (or unknown) | ask the tool's `Reconcile`, if it has one (below); otherwise `unknown` |

Automatic re-runs of one call, counted together across restarts from the
journal, stop at `engine.MaxAutoRetries` (3); past it a call that may have
started ends `unknown`, one that never started under any attempt
`canceled` ("dispatched N times and it never started", N its attempts).
So `unknown` is recorded only for a call with a started mark on some
attempt (or a fork's copy, the origin's call); a crash or a lost lease
between a mark's commit and its handler's start is the one case where such a call did not in fact run
(L3). A call
cut off this way is recorded and the turn continues; a person closes it
later (`UnknownCallHandle.Done`, `NotDone`; L2).

**Reconcile** (`weft.Reconcile`) is an engine recovery step before
`unknown`. The engine asks the tool's function with the stored key (and the
attempt) whether the maybe-started call took effect; the handler does not
run.

- *Found*: the reconciled result is written as an ordinary `ok` result for
  that attempt; the tool does not run.
- *Not found*: acted on only once the old attempt can no longer land: its
  intent's `at`, plus its `ttl_ms` (which covers the calls ahead of it, so
  each call of a crashed sequence lands by its own deadline), plus the
  lease TTL, is past on the
  store's clock. A "not found" asked before that moment settles nothing,
  and the function is asked again then. Past it, the call runs again under
  the same key as a new attempt, while the automatic re-runs last.
- An error, a panic, an answer over the inline cap, no answer within the
  tool's timeout, or spent re-runs leave the call `unknown`, its payload
  saying why.

A handler that may still be running is never reconciled (the system of
record could answer "not found" for an effect about to land); a `keyed`
call is run again under its key instead; a `safe` one never needs it.
The function may be called concurrently for different keys.

### The unknown text

An `unknown` result's payload is `{"error": UnknownText, "detail": cause}`.
The model reads it the way core's in-run text reads (ADR 0033):

```
OUTCOME_UNKNOWN: <detail>; outcome unknown: the call may already have run and may still take effect late; do not assume it did not happen
```

The detail names the cause: the deadline, a cancel, a crash ("it was not
run again; a person must decide"), spent re-runs, a Reconcile failure, a
child canceled while it ran. `Entry.Status` reads `unknown`, and a later
tool result of the same call is the late answer (its head marks it
`late`, in the session's export). Tell the person who sees an
`unknown` step that the call may still take effect late (L4).

### Park and approval

```
a call to a tool with an approval rule (ApprovalRule, RequireApproval)
        │  (a call the agent's ParkSource names skips the chain: it parks)
        ▼
arguments with look-alike keys → an `error` result, INVALID_INPUT; no
grant, rule or person is asked
        │
        ▼
decision chain, in order: session deny grants → the tool's rule (asked
for all of a step's calls at once, inside the wake; its verdict a
`decision` Via `rule` in the call's first append) → session allow
grants, for a call the rule left to a person, of a tool that permits
them (`weft.AllowAlways`); a deny grant refuses every
call it matches, whether or not its tool asks for approval
        │  deny wins; under a quorum above one only signed approvals count, so an
        │  approval from the rule lets it park, and an allow grant decides none
        │  (records before 0.27 also hold the Approver's decisions, Via
        │  `approver`, and middleware parks, source `middleware`: still read)
        ▼
no verdict → a `wait` record: a new wait id per request, a deadline
(ApprovalExpiry, default 24 h, 1 ms to 90 days), the commitment over the
arguments shown, the tool's class and schema, the quorum, the source
        │  OnApproval is told; Session.ToolApprovals shows it, its ID names it
        ▼
Storage.ToolApproval(id).Approve / Deny / Edit / Resolve / Submit → a decision row
in the inbox → the next wake
        │
        ├─ approve → a `decision` and the call's intent in one append,
        │      authz naming the decision; then dispatch as above
        ├─ deny → `decision` (payload {"reason"}); the model reads
        │      "DENIED: <reason>", or "DENIED" without a reason
        ├─ edit → closes the wait and opens a new one at rev + 1 (new wait
        │      id, new commitment, new key); the editor's edit counts as
        │      their approval of the new wait
        ├─ resolve / resolve_error → the decision's payload is the result;
        │      the handler never runs and no intent is written
        └─ the deadline passes with no decision → `decision` expired,
               via `deadline`; the model reads "DENIED: expired: no decision before <deadline>"
```

- A decision is on time if its inbox row's `at` is before the deadline;
  expiry is judged by the store's clock at the wake.
- Every answer is bound to the approval it answers: the approval id
  carries the step, the wait id, the revision and the commitment. An
  approval already closed (another answer, an edit, the lapse) is
  `ErrApprovalClosed`, a lapsed one `ErrApprovalExpired`; an id the
  session never opened is `ErrNotFound`.
- **Quorum.** The quorum is the tool's (`weft.RequireApprovers(n)`),
  written on each wait. A wait with `quorum` > 1 resolves once it holds that many
  approvals from distinct approvers still in force: one key is one approver,
  and only signed approvals count. One deny decides at once; resolve and
  resolve_error decide at once. `ApproveAlways` on a quorum wait is refused
  (`ErrAlwaysUnderQuorum`).
- **Signed decisions.** `ApproverKey.Sign` makes, with no store, a MAC
  over the namespace, session, wait id, step, rev and commitment (all
  from the approval id), the call as shown (tool, arguments, how many
  approvers it needs), the outcome, the payload hash and the `always`
  flag (journal-format.md §12); `Submit` offers it.
  The wake verifies it when it applies the decision, and again over the call
  it is about to run.
  The signature is stored in the decision head, so a host holding the
  keyring can check the approval later: it is authenticated to the
  host, not proof to a third party, since every process holding the
  keyring can sign. On a `RequireSignedDecisions` session an unsigned decision is
  kept as evidence and never applied.
- **ApproveAlways** needs `weft.AllowAlways` on the tool, in the wait and in
  the Worker's definition; else it is refused (`ErrAlwaysNotAllowed`) and the
  approval stays open. It writes a `grant` in the same append as the decision; its
  uses are counted from the intents whose `authz` names it.
- **Under push**, an approval whose call does not fit the time left is
  written alone (phase `approved`); a later invocation writes the intent once
  it fits, after re-checking `not_after`.

### Redelivery

A decision may be delivered more than once (a retried HTTP call, a second
approver's client). The rules:

- **Signed**: a decision whose signature the session already
  records skips the wait checks and is deduplicated: the same sender gets
  the first row back, another sender's row is kept as evidence. Nothing is
  applied twice.
- **Unsigned**: the identity is the approval, the Actor and the answer.
  The same Actor's same answer again returns nil and writes nothing new;
  a different answer to an approval whose close is recorded is
  `ErrApprovalClosed`. Two answers offered before a wake reads either
  both return nil: the first the wake reads applies, the other is kept
  as evidence (`WaitApplied` reports it as `ErrApprovalClosed`).

### Cancel

A cancel is an inbox row: `Turn.Cancel` (of a queued turn it is a drop:
the record carries `drop`; of a child's turn, a cancel of that child),
or a parent's cancel reaching a child. Running tools finish
and are recorded first: a handler that may hang needs a `weft.Timeout`,
or the cancel waits for it. Then calls never dispatched and open waits end `canceled`
(a call found on resume none of whose attempts has a started mark included);
a maybe-started call found on resume ends `canceled` if `safe` and
`unknown` otherwise (a `keyed` call is not retried under
cancel); a child step ends `unknown` until the child answers (or
`canceled` if the child was never created); the turn ends `canceled`. The
inbox is read before a step's calls are written, not once per call: calls
that start together with that write all run when the cancel is stored after
that read. A call held back until later (`Parallelism`, `Sequential`,
`MaxSubagents`) does not run once the cancel is stored: the wake looks for
a stop right before it starts, after the results of the finished calls are
stored. (If exactly this read fails, the call starts, and the stop is
taken at the next read. Nor does the wake look before it creates a child
while a call already marked started has yet to be dispatched.) It looks
once more after a compaction, before the model call that comes next. A cancel or steer for a turn not started yet waits for it. A `BusyInterrupt` or `BusyRollback` send writes no cancel
record: the felled turn's end and the new turn's start share one append,
and its open calls settle as above. A Worker's shutdown writes nothing:
when `ShutdownGrace` ends first it abandons the running wake, and the next
wake recovers.

### Child calls

A subagent call (`thread.Subagent`; a delegation, `Session.Delegate` from
code, starts the same kind of child without a call) runs as a child
session, depth 1:

```
decision chain as any call, judged in the parent (the child's own calls
are the child's: the parent's session grants never reach a child)
        │
        ▼
`child` intent: child_session (an HMAC of the parent session and the step
under the parent's salt, so it is stable across retries and not guessable),
key, authz, deadline_ms (the tool's timeout when it is shorter, else
DefaultChildTimeout, 24 h: at most 24 h), async; payload: the call plus the frozen child `input`
        │  under MaxSubagents a child call waits, with nothing written, until a
        │  running child settles (judged from the journals); an Async call returns its
        │  receipt at once and only the creation waits
        │  with nothing left of the turn's UsageLimit no child is created:
        │  `child` result error, `USAGE_LIMIT: …`
        ▼
child session created: lineage {parent_session, parent_step, root_session},
the parent's namespace and flags, its own key_ref (salt derived from the
parent's), header ext `agent` naming the definition and `limit`, what the turn
has left of its UsageLimit; its first turn's input is
the frozen `input`, so every process offers the same text
        │
        ▼
the child runs its own turns on its own lease, woken by the parent's host
loop or a Worker
        │
        ▼
its answer is offered to the parent's inbox under a reserved sender
(`weft:` prefix) no host id can take → `child` result (ok, or error
{error, step, canceled}); child results join in call order
```

A parent cancel forwards a cancel to the child; a child step past its
deadline forwards one too and frees its `MaxSubagents` slot once the child
has ended; a child never
created by its deadline ends `error`. A child cannot start a child
(`thread.ErrSubagentDepth`; a child runs its definition without its
subagents). Erasing or deleting the parent reaches its children
(not its forks).

See ADR 0006 (seams), ADR 0007 (approval), ADR 0002 (errors), ADR 0004
(events), ADR 0034 (journal format 8).
