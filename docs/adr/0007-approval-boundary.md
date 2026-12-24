# ADR 0007 — The approval boundary

- Status: decided (2026-09-14, TODO §4.4); amended 2026-09-22
  (externally-computed results, TODO §2a.5), 2026-11-04 (edited
  calls), 2026-12-15 (decisions and verdicts) and 2026-12-18 (approval
  rules live on the tool) and 2026-12-20 (one boundary, before the slot) —
  the amendments at the end
- Depends on: ADR 0001 (transcript repair), ADR 0002 (tool errors have
  codes), ADR 0006 (the tool seam)

## Context

Human-in-the-loop has to work over any transport and need no
persistence in the core: a CLI prompt, an HTTP round trip, a queue with
a signed decision hours later. The AI SDK's run boundary, Pydantic AI's
`DeferredToolRequests`, and Deer-flow's HITL-as-turn-end converge on
the same shape: the run *ends*, the pending calls ride on the result,
and a later run resumes with the transcript plus the decisions. Crush
adds the lesson that a dangling call must never lock a session — which
transcript repair (ADR 0001) already handles.

## Decision

**A pending call ends the run successfully; the decision is a run
option on the next run.**

1. A tool built with `RequireApproval()` — or any call for which the
   tool chain returns an error wrapping `ErrApprovalRequired` — is
   **not executed**. The step's other calls run normally. The check
   sits at the base of the chain, so `Allow` can still deny first and
   `Audit` sees the attempt.
2. After the step's other tools finish, the run ends **successfully**
   with the parked calls on `RunResult.Pending` and `RunFinish.Pending`
   — unless the run's context was canceled, in which case cancellation
   wins, as it does everywhere else: the run fails with the ctx error
   and the parked calls ride on `RunError.Result.Pending`, so the
   transcript stays resumable. The transcript carries a tool message
   with the executed results only (none when every call is pending):
   it is intentionally dangling. A parked call has its `ToolStart` and
   **no `ToolFinish`** (ADR 0004 amendment): the model asked, the
   dispatcher handed it to the chain, and nothing finished.
3. Resume = `agt.Generate(ctx, Messages(res.Messages...), Approve(id),
   Deny(id, reason), …)`. When any decision is supplied, the calls of
   the last assistant message that have no result are exempt from
   repair and resolved before the first model call: approved calls run
   through the ordinary chain with `Call.Approved` set; denied ones get
   the result `DENIED: <reason>`; calls with **no decision** get
   `DENIED: no decision`. The results complete the earlier step's tool
   message in call order (inserted after the assistant message even
   when a new `Prompt` follows), and the loop continues. A transcript
   fed back **without** any decision is repaired as before: `no result
   recorded: the call was interrupted`.
4. Decisions are recorded in the transcript only through the resulting
   tool message — no new part types. Resumed calls emit
   `ToolStart`/`ToolFinish` into the new run and are not a
   `StepRecord` (there was no model call); `thread` (ADR 0021) adds signed
   decisions, persistence, and workflows on top.
5. `Agent.CallTool` on a `RequireApproval` tool returns an error
   wrapping `ErrApprovalRequired`; middleware that defers calls reads
   `Call.Approved` from `CallFromContext` to let an approved resume
   through.

The denial code `DENIED` is shared with `mw.Allow`: to the model, a
refused call is a refused call, whoever refused it.

## Not a security boundary

Approval is a policy and UX seam. Per-call prompts do not contain a
compromised prompt or a malicious tool; the boundary that does is
OS-level sandboxing (§14 `SandboxFS`). Input trust — gating auto-loaded
configuration, extensions, skills — is consumer-side policy, not part
of this seam.

## Alternatives considered

- **Blocking the run on a channel/callback** until a decision arrives:
  ties the decision to the process lifetime and one transport. Rejected.
- **Approval parts in the transcript**: a new part type every provider
  adapter must skip; the tool message already records the outcome.
- **Denying undecided calls silently** or leaving them dangling: the
  model must see why a call did not happen; "no decision" is visible
  and pinned.

## Consequences

- `RunFinish` gained a slice field and is no longer `==`-comparable
  (acknowledged in `.apidiff-allow`).
- A canceled run with parked calls fails with the cancellation error
  (`RunError.Result.Pending` keeps the calls resumable) — the approval
  boundary is the one place a run could otherwise have swallowed a
  cancellation by ending "successfully".
- Resumed calls report `Step: 0` in their `Call`: the original step
  index is not recoverable from the transcript and there is no
  `StepRecord` for them. Audit lines should key on the `CallID`.
- Stop conditions do not see resumed calls (no `StepRecord`); a stop
  keyed on an approval-gated tool fires on the step that *issued* the
  call if it uses `HasToolCall`, or never if it needs the result.
  Documented; revisit if a consumer needs it.
- Model-visible strings pinned by tests: `DENIED: <reason>`,
  `DENIED: no decision`.

## Amendment (2026-09-22 — externally-computed results, TODO §2a.5)

The decision set grows a third kind: **resolve**. `weft.Resolve(callID,
content)` and `weft.ResolveError(callID, content)` resume a pending
call with a result computed outside the process — the "human as tool
executor" pattern (run the query in prod, paste what happened; Pydantic
AI's `DeferredToolResults`, LangGraph's `Command(resume=…)`). The
handler never runs; the content becomes the `ToolResultPart` verbatim
(`ResolveError` sets `IsError`), the tool message is completed in call
order, and the loop continues. `MaxResultBytes` applies to resolved
content as to any result — the cap is a transcript rule, not an
execution rule. Resolves compose with `Approve`/`Deny` in one resuming
call; the last option for an id wins; undecided calls keep
`DENIED: no decision`. A resolved call follows the denied path, not the
executed path: a result in the tool message, no `execute_tool` span,
no `ToolStart`/`ToolFinish`, and `Call.Approved` is never set —
nothing ran.

**`Resolve` on a call not in the resumed transcript's pending set is a
loud run error at step 0** — a deliberate asymmetry with
`Approve`/`Deny`, which ignore unknown ids (documented on `Approve`
since this ADR's first pass). Those are idempotent yes/no marks over an
id set, and a stale id in a resume list is harmless to ignore;
`Resolve` carries a payload the caller expects the model to see, and
dropping it silently is exactly the silent-skip behaviour the error
model forbids. No new sentinel: this is a programming error the caller
fixes, reported in the error's text.

`Resolve` is a *decision about* a parked call, not an execution
channel: `Call.Approved` stays the middleware-parking contract, and
`mcp.Serve` still refuses `RequireApproval` tools — MCP has no resolve
verb either.

## Amendment (2026-11-04 — an edited call says what ran)

`core.ApproveEdited(callID, args, by)` approves a parked call on the
arguments its decider edited. The call runs through the ordinary chain
on those arguments; the model's own call stays in the transcript as it
wrote it, and the call's result — model-visible — starts with the
pinned line `EDITED: the call ran with the arguments <args>` and a
newline, so the model knows which arguments took effect. weft/thread
drives it from an edit's revision request (ADR 0021's 2026-11-04
amendment). The prefix is unexported, like the other pinned texts
(`DENIED: …`); its bytes are pinned by `TestApproveEditedPinnedPrefix`.

## Amendment (2026-12-15 — decisions and verdicts are separate types)

A person's answer to a waiting call is a `core.Decision`
(`ApproveToolCall`, `DenyToolCall`, `EditToolCall`, `ResolveToolCall`,
`ResolveToolCallError`); a rule's answer is a `core.Verdict`
(`AutoApprove`, `AutoDeny`, `AskApprover`). Neither type converts to
the other, so a rule cannot pass for a person nor a person's answer
for "ask someone". The parked run's result lists its waiting calls on
`RunResult.ToolApprovals` (and `RunFinish.ToolApprovals`), and
`res.Resume(ds...)` is the resume: the transcript, the park rule, the
link to the parked run and the decisions. Point 3 above changes: every
waiting call needs exactly one decision, checked before any model
call — a missing one is `ErrUndecided` and the `DENIED: no decision`
result is gone; a decision naming no waiting call, or a second one for
a call, or an edit the call's tool would not decode (checked as its
dispatch decodes, before anything runs: a person's bad edit is the
person's to correct, never a result the model reads), is
`ErrInvalidDecision` (the asymmetry of the 2026-09-22
amendment, where `Approve` and `Deny` ignored an unknown id, is gone
with it). A gated call is held back before its slot and its
middleware: it emits `ToolApprovalRequested` instead of `ToolStart`
(point 2's "a `ToolStart` and no `ToolFinish`" now holds only for a
call a middleware parks, which emits `ToolApprovalRequested` in place
of its `ToolFinish`), and the resume emits `ToolApprovalDecided` per
call before any call runs. A quorum (`RequireApprovals(n)`, n > 1)
needs a session: without one the run is refused with
`ErrQuorumNeedsSession`. `ApproveEdited` is `EditToolCall`; its pinned
prefix is unchanged (`TestEditToolCallPinnedPrefix`).

## Amendment (2026-12-18 — approval rules live on the tool)

A tool's approval rule (`ApprovalRule(fn)`, its `Verdict`) decides a
call before it reaches the boundary; `RequireApproval()` is the rule
that always asks, and a tool has one. The rule's refusal is
model-visible and pinned: `DENIED: <reason>`, or `DENIED` for an empty
reason — the same text a person's denial reads. A rule's verdict asks
nobody, so no `ToolApprovalRequested` is emitted for it. Middleware no
longer parks: an `ErrApprovalRequired` returned by a tool layer, a
dispatch gate or a handler is the call's ordinary error, and
`PendingMiddleware` is no longer produced (kept to read older records).
Every dispatch path outside a run (`CallTool`, `ServeCall`,
`ServeCallAs`, weft/mcp's `Serve`) asks the rule too: a call it leaves
to a person returns `ErrApprovalRequired`.

## Amendment (2026-12-20 — 0.27: one boundary, before the slot)

The names in the amendment above changed with the engine seams
(core/seam): the dispatch paths outside a run are `seam.CallTool`,
`seam.ServeCallAs`, `seam.ServeCallGated` and weft/mcp's `AddAgent`
(`ServeCall` is removed; `Serve` is `AddAgent`). Each asks the tool's
rule; a call it leaves to a person returns `ErrApprovalRequired`, and a
served agent answers it `SUBAGENT_PENDING`. `ToolDef.Invoke` (and
`seam.InvokeAs`) is the raw handler call: no rule, no policy, no
middleware.

**A call is held at one place only.** `BeforeDispatch`, `AfterDispatch`,
`IdempotencyKeys` and `ParkUnknown` are removed, and with them every
park after a call starts: a call waits only at the approval boundary,
before its slot, its middleware and its `ToolStart`, and a decided call
never waits again on its resume. A call of unknown outcome always reads
`OUTCOME_UNKNOWN`. A `ReturnCalls` run lists the calls it hands back on
the `ToolApprovals` of the result its caller gets, and nowhere else: not
on `RunFinish`, its record, the span or `OnRunEnd`'s result (nobody is
asked).

**The quorum is `RequireApprovers(n)`** (was `RequireApprovals`):
1 ≤ n ≤ `MaxApprovals`, n below 1 panics (it meant one), and
`RequireApprovers(1)` is `RequireApproval()`. Combined with
`ApprovalRule` both hold. Above one it needs a session
(`ErrQuorumNeedsSession`).

Why: one place where a call waits keeps the record of a run simple (a
waiting call has no `ToolStart` and no slot), and a hook that could park
a call mid-flight had no engine left that needed it.

## Amendment (2026-12-24 — 0.29: every tool says if it needs approval)

A tool without an approval option ran without asking anybody, and nothing
told its author. Now every tool makes the choice in code: `NoApproval()`,
or one of `RequireApproval()`, `ApprovalRule(fn)`, `RequireApprovers(n)`.
There is no default and no switch to turn the check off. The check is where
a tool enters an agent, not where it is built, so `ToolDef.With` can add
the choice, and one refusal (`ErrNoApprovalChoice`) names every such tool:

| Way in | Without a choice |
|---|---|
| `New`, `Subagent` tools included | panics |
| `PrepareStep`, `ToolSource` | the run fails before the model call; a session's wake fails before its lease, writes nothing, and is tried again once per lease TTL |
| `thread.Subagent` | `Define` refuses; the choice is in `ToolPolicy` |
| `mcp.Tools` | an error before the server is asked; the choice is in `Policy`, for the whole server |
| `mcp.AddTools` | panics; it serves only `NoApproval` tools |
| weft's own tools (`Output`, a subagent's controls, `mcp.AddAgent`) | no choice needed |

`NoApproval` with one of the others in one call panics; in `With` the later
choice replaces the earlier. The choice is no part of what a journal stores
of a tool (its name and input schema), so open sessions go on.

Rejected: running by default (a forgotten payment tool is found by the
payment), and asking by default (a first program ends without an answer, a
subagent has nobody to ask, and people click through questions about reads).
