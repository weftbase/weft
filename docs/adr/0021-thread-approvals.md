# ADR 0021 — Approvals in sessions: durable, signed, granted, audited

*(Amended by [ADR 0039](0039-thread-definition-and-worker.md), 2026-12-20: refusal note codes, the sender of every write, helpers' approvals reported by the parent, grants; the amendment at the end.)*

*(Superseded in part by [ADR 0034](0034-journal-format-8.md), 2026-11-13: approval entries and audit entries are replaced by format-8 `wait`, `decision`, `grant` and `grant_revoked` records folded from the journal; signatures are stored in the decision (J14); a use-limited grant is revoked in a fork; app-wide grants are a host policy (`GrantStore`), never use-limited; recovery requests are gone. `Decide` (replaced in 0.27: see the note below), grants, signing and quorum stand on the engine; the quorum is the tool's (`core.RequireApprovals(n)`), no longer the session option `Quorum(n)`.)*

*(Superseded: the grant store was removed in 0.27; grants are session grants only.)*

*(Amended 2026-12-18, 0.27: an approval is a `thread.ToolApproval` record answered through its handle `Storage.ToolApproval(id)` (`Approve`, `ApproveAlways`, `Deny`, `Edit`, `Resolve`, `ResolveError`, `Submit`), and `ApproverKey.Sign` signs a decision with no store; they replace `Decide`, `DecideSigned`, `Request`, `ErrNotPending` and `ErrExpired` (now `ErrApprovalClosed` and `ErrApprovalExpired`). Grants, signing and quorum stand. See the amendment "the approval handle and store-less signing" at the end.)*

- Status: decided (2026-09-28, TODO §14 "Approval workflows"; ships in
  `weft/thread` v0.2, plan §4)
- Depends on: ADR 0007 (the approval boundary: `Pending`, `Approve`,
  `Deny`, `Resolve`, `ResolveError`; "`DENIED: no decision`"), ADR 0011
  (sessions, entries, versioning), ADR 0014 (subagents — nested
  propagation is ADR 0022's)

## Context

The core parks a call and ends the run successfully with `res.Pending`;
the caller resumes with a decision per call (ADR 0007). The core keeps
nothing: a restart loses the parked calls, a decision is whatever the
caller passes, and every application rebuilds "always allow" by hand.
ADR 0007 point 4 leaves "signed decisions, persistence and workflows" to
this tier.

What the field taught:

- **Vercel AI SDK**: approvals travel over a network, so a decision is an
  HMAC over tool name + call id + input, verified fail-closed with a
  typed error.
- **Crush #497**: grants were in-memory and tool-wide; users wanted them
  persisted and scoped to a command. A hook that pre-approves must still
  leave an audit trail.
- **Vercel AI SDK dive**: pick one approval model — two (run-boundary and
  live-prompt) confuse users. weft keeps the run boundary and offers the
  live prompt as a policy on top of it.
- Approval is a policy and UX seam, **not a security boundary**; the
  boundary is OS-level isolation plus `thread/sandbox` (ADR 0023).

## Decision

### 1. One model: the run boundary, made durable

Every parked call becomes an `approval_request` entry (call id, tool,
arguments and their SHA-256, run id, time, the reason, an optional
expiry) written in the same `Append` as the turn's messages. Reopening
the session after a restart lists them: `s.Pending()`.

Decisions are entries too (`approval_decision`: approve | deny(reason) |
resolve(content) | resolve_error(content), who, when, via, key id, the
request entry answered).
`s.Decide(ctx, decisions...)` records them; when every pending call of
the run has a decision the session resumes with the core's
`Approve`/`Deny`/`Resolve`/`ResolveError` (`AutoResume`, default on), or
the caller calls `s.Resume(ctx)` — undecided calls are then denied with
the core's "no decision" text. A decision for a call that is not pending
is `ErrNotPending` (the core's rule, raised before any run starts); a
batch naming one call twice, or holding a decision with no outcome, is
`ErrInvalidDecision`, and nothing of it is recorded.

A request entry's id names one **occurrence** of a call. Call ids repeat
across turns (ADR 0007); the entry id never does, and neither does the
run that parked it. Decisions belong to an occurrence, never to a call
id, and a decision is **spent** by the resume that applies it: it
resolves its call on that resume's line of the tree only. A `Branch`
back to a decided boundary — or a `Fork` of one — shows the call
pending again and takes a new decision; an approved call never runs
twice on one approval.

### 2. The decision chain

Before a request parks, the session asks, in order:

1. **Grants** (§4) — a matching live grant approves at once.
2. **An `Approver`** — `func(ctx, Request) (Decision, bool)`, optional;
   the "ask now" path for a terminal or a UI already connected. It
   returns `false` to decline to decide (a pipe, no TTY), never blocks
   forever: `WithApprover(a, timeout)` takes the time it is given, and
   the timeout must be positive — a session that is not interactive
   sets no Approver at all.
3. **Park** — the request is persisted and the turn ends with
   `Pending`; any transport can decide later, hours later.

Each step writes an audit entry, including automatic approvals. A call
the chain leaves open always parks with its request entry — also when
a step decided and the decision alone does not resolve the call (one
approval under `Quorum`): the request is what carries the expiry, the
notification and the challenge the remaining decisions answer.

### 3. Signed decisions

For decisions that cross a process boundary (a web UI, a chat
integration, email):

- `s.Request(callID)` returns a `Request` with a **challenge**: session
  id, the request entry's id and the run that parked the call (the
  occurrence — a signature for run t1's `call_1` says nothing about the
  `call_1` a later run parks), call id, tool, `args_sha256`, expiry,
  nonce, key id — HMAC-SHA256 under the session's `Keyring`. The nonce
  carries a tag only a ring key can compute for that request, so the
  session recognises the challenges it minted without storing them.
- The client returns a `SignedDecision` over the challenge plus the
  outcome (`Keyring.Sign`, or `Key.Sign` for an approver holding one
  key). `s.DecideSigned(ctx, sd)` verifies **fail-closed** before any
  decision is recorded: `ErrBadSignature` (the MAC, an empty or
  unissued nonce, an expiry or tool that is not the request's — and an
  unknown key id, in the same words: the verifier never says which key
  ids exist), `ErrReplay` (nonce already used — nonces are entries, so
  replay protection survives restarts), `ErrExpired` (the *request's*
  expiry against the session's clock; the signature cannot choose its
  own), `ErrNotPending` (no such pending call, or another occurrence
  of it), `ErrArgsChanged` (the arguments hash no longer matches).
  `ErrUnknownKey` is what `Keyring.Sign` tells the ring's holder.
- A refused signature is audited (step `signed`, the reason, no
  decision), within bounds: nothing for an unverifiable signature that
  names no pending call, and at most 16 per request.
- `Keyring` holds several keys by id; at most one is active — the key
  new challenges are minted under — and all verify: rotation without
  invalidating requests in flight. A ring with no active key is
  verify-only. Keys never touch the session file; only key ids do.
- Unsigned `Decide` stays available for in-process callers; a session
  under `RequireSigned()` rejects it. The rule is the session's:
  `Create` writes it into the header (`weft.require_signed`), every
  `Open` enforces it, a `Fork` takes it from its origin (with the
  origin's keyring, unless given its own), and nothing loosens it.
  `RequireSigned` without a keyring that can mint a challenge fails at
  `Create`/`Open`. The session's own paths — grants, the Approver,
  expiry, an interrupt's denial, a pool delegation's resolution — are
  not the unsigned door and record under it.

### 4. Grants

A grant approves future requests without asking:

- **Match**: a tool name, plus optional argument predicates — equality
  on a JSON pointer, a path prefix, a command prefix/glob — so "allow
  `run_command` for `go test …`" is expressible, not just "allow
  `run_command`".
- **Scope**: this session, or a `GrantStore` shared by many sessions
  (application-wide); session grants are entries, shared grants live
  behind the interface. *(Superseded: the grant store was removed in
  0.27.)*
- **Limits**: expiry, maximum uses; revocable (`s.Revoke(id)`), and a
  revocation is an entry.
- Created explicitly or from a decision ("approve and always allow this
  command"). *(Amended 2026-12-24, 0.29: an allow grant, from either way,
  decides only calls of a tool built with `weft.AllowAlways`, as the Worker
  has it at the call; without it `ApproveAlways` is refused. Why: whether a
  tool may run unasked is the tool author's decision, not the approver's.)*
  The grant belongs to the verdict, not the decision: it is
  minted only when the call's effective verdict is approve — with the
  approval that completes a quorum, never beside a denial.
- Uses are counted from the audit entries' `grant_id` field — audit
  prose is never parsed — and within one turn too: two matching calls
  in one step spend a one-use grant once.
- A deny-grant exists too (always deny, with the reason the model sees).

### 5. Workflow features

- **Expiry**: a request past its expiry takes no decision — `Decide`
  and `DecideSigned` refuse one with `ErrExpired` — and is denied with
  a stated reason the next time the session looks at the boundary:
  every path that records a decision or arms a resume sweeps first
  (`Decide`, `DecideSigned`, `Resume`, a `Send`, the runner's own
  pickup). Nothing fires on a timer.
- **Quorum** *(now set per tool with `core.RequireApprovals(n)`, not
  per session; see ADR 0034)*: `Quorum(n)` requires n approvals from
  distinct approver identities before a call resolves; conflicting decisions resolve to
  deny. A **signed** approval's identity is its key id — one key, one
  approver, whatever `Who` it carries. An **unsigned** approval's
  identity is its `Who`, which is a declaration nobody verifies: one
  caller can write two names. A quorum that must hold against the
  deciding process needs `RequireSigned` and a key per approver;
  without it `Quorum` is a workflow rule among trusted callers. A
  grant's approval is one identity of its own. The session's own
  denials (expiry, interrupt) resolve with their stated reason even
  beside an approval — they are not one side of a split verdict.
- **Notifications**: `OnRequest(func(Request))` fires when a request
  parks, so an application can push it anywhere; the session never does
  I/O of its own for this. It runs synchronously on the runner.
- **Audit**: `s.Audit()` iterates every request, chain step, decision,
  grant, revocation and expiry with its entry id and time, plus the
  turn entry of each resume (how it ended). The trail is an **index of
  the log, not tamper-evident evidence**: entries are plain appended
  lines, unsigned and unchained; whoever can write the storage can
  rewrite them. Tamper-evidence belongs to the storage.
- **Interrupt and busy rules**: a `Send` while approvals are pending is
  queued (follow-up) by default; an interrupt denies the pending calls
  with a stated reason (decision via `interrupt`) before starting over,
  and fails the `Send` — nothing queued — when the denial cannot be
  recorded.

### 6. What is not here

- **Nested subagent approvals** — a child run's parked call today fails
  the parent's call loudly (`SUBAGENT_PENDING`, ADR 0014). Carrying it up
  and resuming the child under its lineage id needs the pool's child
  bookkeeping: ADR 0022.
- **MCP elicitation → a parked call** — belongs with `weft/mcp`, built on
  this ADR's `Request`/`Decision` types.

## Consequences

- New entry kinds (`approval_request`, `approval_decision`, `grant`,
  `grant_revoked`, `approval_audit`) carry `"v":2` (ADR 0011 §6); a
  v0.1 reader fails loudly on a session that used approvals.
- The core stays unchanged: everything maps to the existing options.
- Model-visible text for expiry, quorum denial and deny-grants is pinned
  by golden tests (standing rule: model-visible bytes need an ADR).

## Rejected

- **A live, in-run prompt as a second model** (pi RPC / AI SDK
  `PromptControl`) — offered instead as the `Approver` step of the one
  run-boundary model.
- **Keys in the session file** — a leaked file must not forge decisions.
- **Grants that match on tool name only** — Crush #497.

## Amendment (2026-09-29 — the boundary holds the tail raw)

An open approval boundary holds the compaction trigger: a parked
tail's dangling calls are exactly what the resume's decisions resolve,
and a compaction that summarized them would orphan every decision.
While a boundary is open no automatic compaction runs and a manual
`Compact` refuses, naming the pending approvals; the trigger re-arms
on the turn that resolves the boundary (the resume's own post-turn
site). The rule was implemented and pinned from the start
(`compaction.go` cites "ADR 0021 §1's raw-transcript rule") but stated
in no ADR — the 2026-09-29 release review asked for it to be decided,
not drifted; this is that decision. A shared grant's matches are also
namespaced in the audit detail ("shared grant …"), so a store id that
collides with a session grant's entry id can never inflate the
session grant's use count — audit prose is not a data channel between
the two scopes (§4).

## Amendment (2026-10-07 — a resume runs on the parked turn's context values)

A resume armed by `Decide`, `Resume`, a `Send` or `Continue` ran on
the arming call's context alone, so a rule that rode the parked turn's
*context* — a `weft.ParkAllExcept` list a delegating run handed down
to a `thread/pool` child — was gone for the resumed steps, whoever
decided. The resume now runs on the arming call's context for
cancellation and deadline and takes the parked turn's context values
for every key the arming context lacks (the parked turn's run options
already rode along, §1). After a restart the parked turn's context is
gone, like its options — except what of them is data: the settings
the parked run ran under (`core.SettingsOf` over its options and
context — the park rule, its own or inherited; the `OnlyTools`
narrowing; a lowered `MaxSteps` or `Parallelism`; the
`Instructions`, `Thinking`, `ToolChoice` and `Params` overrides; the
caller metadata, the context's included) are recorded on the
boundary's request entries (`ApprovalRequestEntry.Run`) and put back
on a resume that lost the parked turn, so a resume after a restart
never runs unasked what the parked run would have parked, never
offers a tool it narrowed away, never spends past its budget and
keeps its tenant's tags. A send queued behind the boundary keeps its
own the same way (`ReceiptEntry.Run`). A restored narrowing is never
dropped to let the run start: one the reopening agent cannot honour
(a tool it no longer registers, a budget above its own) fails the
resume with `ErrInvalidRunOption` before any model call, and the
boundary stays open. `UseModel` and `OnMessages` are code, not data:
a resume after a restart runs on the agent's own model (2026-11-03).

## Amendment (2026-10-01 — the approvals hardening)

A review of the shipped subsystem found the decision above under-kept
in places; this amendment is the decision restated where the code now
differs, folded into §1–§5 above. What changed, and why:

- **Occurrence binding (§1, §3).** A challenge covered the call id but
  not the run or the request entry, and call ids repeat: a signature
  minted for one turn's `call_1` approved the next turn's. The request
  entry id and run id are now signed and checked against the pending
  request; the challenge domain moved to `weft/approval-challenge/v2`,
  so no v1 signature verifies. An empty nonce is a bad signature.
- **"Allowed outcomes" is gone (§3).** The challenge listed every
  outcome, always — a claim that restricted nothing. It is removed
  rather than pretended; a request that allows a subset is a future
  decision with its own domain string.
- **Expiry on every path (§5).** The sweep ran only in `Resume`, so
  `Decide(Approve)` on a lapsed request ran the tool. It now runs
  wherever a decision is recorded or a resume armed.
- **Decisions are spent (§1).** Branching back to a decision entry
  re-ran the approved call. The resume's audit entry now lists the
  decisions it applied (`decisions`), and a decision whose resume is
  on another line of the tree is not in force.
- **Quorum identity (§5).** Distinct `Who` strings satisfied a quorum,
  signed or not; one key could sign as two names.
- **`RequireSigned` is durable and does not wedge the session (§3).**
  It was a process flag, lost on reopen, and it blocked the session's
  own denial on interrupt and the pool's wrapper resolution.
- **Wire.** All additive under `"v":2`: `request_id` and `always` on
  decisions; `grant_id`, `grant_shared`, `key_id` and `decisions` on
  audit entries; the header metadata key `weft.require_signed`. An
  older reader skips them and behaves as it always did. Model-visible
  text is unchanged; one reachable case moved — an expired or
  interrupted request that already held an approval is denied with the
  expiry or interrupt reason, not "conflicting decisions".

## Amendment (2026-10-19 — the boundary reported: records and provenance)

The approval subsystem's facts now leave the session as observability
(U12.1, audit O14; UX-B-14), beside — never instead of — the log this
ADR made durable. Two things were added; neither changes a decision,
the wire format above or any model-visible byte.

- **The state log as records.** Every approval fact a Session writes
  is also one OTel log record of kind `thread` through the agent's
  `LoggerProvider` (record contract §4): `weft.thread.approval.request`,
  `approval.decision` (`outcome`, `via` — `user`, `signed`, `grant`,
  `approver`, `expiry`, `interrupt`, `child`, `parent`, `quorum` —
  `key_id`, `request_entry`, `always`, the deciding `grant_id`),
  `approval.refused` (a refused signed decision and why), and the
  grants' `grant.mint`, `grant.use`, `grant.revoke`, `grant.expire`.
  Each is filed under the run it concerns (the parking run of a
  request or decision), ids, enums and counts always, who decided and
  why only where content is on. **The exported records are an index,
  not evidence** — this amendment's rule, the same one §5 states for
  `s.Audit()`: the session file is the record, a reader that needs the
  trail reads `Audit`, and a destination that drops a record changes
  nothing the session decides. Observation only: a panicking or
  refusing logger changes nothing.
- **An approved call names its provenance.** The core gained
  `ApproveBy(id, by, grantID)` — `Approve` with reporting attached,
  never a different decision: the resumed call's `execute_tool` span
  carries `weft.tool.approved_by` and `weft.grant.id`. `thread` passes
  `user` (`Decide`, `DecideSigned`), `grant` (a standing grant matched,
  with its entry id), `approver` (the `WithApprover` step), `quorum`
  (a `Quorum(n > 1)`) or `policy` (another session path) on every
  resume it runs, and stamps `weft.approval.actor` (each decision's
  signing key id, else its `Who`) as metadata on the resume turn. Ids
  and enums on the span; who by name rides the `thread` record's
  content alone.

## Amendment (2026-11-03 — decided days later, from elsewhere)

A request may wait for days and be decided from a page another
service renders, on a tenant's behalf. These rules hold for that
case; none changes a model-visible byte.

- **A decision can name what it was shown.** `Decision.RequestID` (the
  occurrence, `Request.ID`) and `Decision.ArgsSHA256` (the arguments,
  `Request.ArgsSHA256`) are optional; when set, the session refuses a
  decision whose occurrence is not the pending one (`ErrNotPending`)
  or whose arguments are not the request's (`ErrArgsChanged`, the
  signed path's error), before anything is recorded. Call ids repeat
  across turns, so a page left open on an earlier occurrence could
  otherwise approve a later call that reuses the id. The hash the
  decider saw is recorded on the decision entry
  (`ApprovalDecisionEntry.ArgsSHA256`); `DecideSigned` fills both from
  its verified challenge, which already binds them into the MAC.
- **A grant names its grantor.** `Grant.Who` is who made the grant (a
  declaration, like `Decision.Who`); the grant entry records it and
  the door it came through (`GrantEntry.Via`: `user` for
  `Session.Grant`, the minting decision's own for an `ApproveAlways`,
  whose `Who` — or signing key id — becomes the grant's). Every
  decision a grant makes, approval or refusal, is recorded `Via`
  `grant` with the grantor as its `Who`, so an automatic approval is
  attributable to the person who made the standing rule. A deny-grant's
  decision was recorded with no `Via` before; it now reads `grant`.
- **An approval is for the tool the call parked under.** The request
  records the hash of its tool's input schema
  (`ApprovalRequestEntry.SchemaSHA256`, for a tool of the agent's
  static set). A resume — typically on another build, after a deploy
  or a restart — whose agent no longer has a tool of that name, or has
  one with another input schema, does not run the call on its
  approval: the call is denied with a model-visible reason (`DENIED:
  tool "refund" is no longer available; the approved call was not run`,
  or `… changed its input since this call was approved; the call was
  not run — call it again if it is still wanted`) and an audit entry
  (`resume`, outcome `drift`) names it before the run starts. Before,
  a removed or renamed tool read `NO_SUCH_TOOL` with nothing in the
  trail, and a changed schema the old arguments still decoded into
  ran the call. A change to the tool's approval mark alone is not
  drift: an approved call runs once, a denied one never. A tool only a
  `ToolSource` supplies is not checked; a static tool that moved to a
  `ToolSource` reads as gone.
- **A quorum binds the request it parked.** *(The quorum is now set
  per tool with `core.RequireApprovals(n)`; see ADR 0034.)* `Quorum(n)` is a session
  option, given per `Create` or `Open`; a request parked under it now
  records n (`ApprovalRequestEntry.Quorum`, `Request.Quorum`), and the
  stricter of the recorded and the session's quorum decides the call.
  Before, a process reopening the session without the option resolved
  a call parked under `Quorum(2)` on one approval. A mirrored pool
  request carries the child's quorum and records the parent's.
- **A decider's context hides nothing the parked turn ran under.** The
  resume takes the parked turn's context values only for keys the
  arming context lacks (2026-10-07), and the metadata and the
  `ParkAllExcept` list are one key each: an inbox handler that tagged
  its own request context with `WithMetadata` and called `Decide`
  stripped the parked turn's tenant from the resumed run. The settings
  the requests recorded (`ApprovalRequestEntry.Run`) now ride every
  resume as run options, not only one after a restart: the parked
  metadata wins per key with the decider's merged under it, and the
  parked park rule only adds up with whatever the decider's context
  carries.

## Amendment (2026-11-04 — the recovery request; ADR 0032)

`RecoverTurn` parks a call a crash or a shutdown cut off as a
**recovery request** (`ApprovalRequestEntry.Recovery`, `"v":6`) under
the run that was cut off. It takes approve (retry the call as it ran,
same idempotency key) or deny / resolve (skip it); an edit and
`ApproveAlways` are refused with `ErrInvalidDecision`. The session's
own retry of a cut-off `ReplayKeyed` or `ReplaySafe` call is a decision
with Via `recovery` and Who `thread`, preceded by an audit entry of the
new step `recover` (Outcome `retry`, Detail the replay class); it
resolves alone under any quorum, and the call's span reads
`weft.tool.approved_by = recovery`. The step `recover` without a call
id records RecoverTurn's handling of a run (Outcome `continued` — Detail
the continuation's run id —, `parked`, `resumed`, `closed`).

## Amendment (2026-11-04 — bound and idempotent deciding; G3, G4, WR-12)

`Decide` takes only bound decisions: each names the request occurrence
it answers and the arguments it was shown (`RequestID`, `ArgsSHA256`,
set by `Decision.Bind`); an unbound one is `ErrInvalidDecision`. With
the binding, deciding is idempotent: a decision equal to one recorded
for the same request (outcome, reason, content, Who, arguments, Always,
key) is a no-op — nil, no entry. `DecideSigned` treats the same signed
bytes again (the nonce already recorded on a decision whose MAC-covered
fields are equal) as applied: nil, no entry, no `signed` audit; a
different decision under that nonce stays `ErrReplay`. A decision with
no request id can never take the no-op path, so a retry is never
applied to a later occurrence of the call (G4).

## Amendment (2026-11-04 — an edit is a revision; cosigners; D1, D2, G1, G2)

**Edit (D1, G1).** `thread.Edit(callID, args)` (`OutcomeEdit`) corrects
a parked call's arguments. In one append it records the edit decision
over the request shown (`edited_args` in canonical JSON — keys sorted,
no insignificant space, no HTML escaping — and `edited_args_sha256`,
beside `args_sha256`, the arguments shown), a **revision**: a new
request for the same call on the edited arguments (`revision_of` the old
request; same run, expiry, quorum and settings), and the editor's
approval of the revision. A new request starts the call's decisions
afresh, so approvals of the old arguments never count: under
`Quorum(n)` the revision needs n distinct approvers, the editor one of
them; with no quorum the edit resolves it at once. The resume runs the
call on the revision's arguments (`core.ApproveEdited`, ADR 0007's
amendment) only while they hash to what the revision recorded, under
an idempotency key that also covers them (ADR 0031). The canonical form
is what is hashed, signed (`SignedDecision.EditedArgs`, MAC-covered),
recorded and run, so escaping on a wire or in a file never breaks the
hash. Refused with `ErrInvalidDecision`: an edit of a recovery request
(ADR 0032 rule D), of a delegated pool child's request (an edit is not
forwarded to a child), an edit with `Always`, edited arguments that are
not a JSON object. An Approver that answers with an edit declines.
Re-checking policy against the edited arguments is the decider's.

**Old readers (G2).** The edit decision and the revision are written
with `"v":6`; a 0.21 reader refuses such a session (`ErrNewerFormat`) —
checked against the v0.21.0 reader itself — instead of folding `edit`
as no decision and running the model's original arguments.

**Cosigners (D2).** `Decision.Cosigners` (and `SignedDecision.Cosigners`,
covered by the MAC when present) names every decider a remote authority
counted before it forwarded one decision — an external approval
service that counts its own quorum, separation of duties and
eligibility, and forwards once. The decision entry records them
(`cosigners`, additive); weft never counts them toward its own
`Quorum`. A session whose approvers are counted elsewhere runs without
weft's `Quorum`.

## Amendment (2026-12-16 — OnApproval, ApprovalAudit, checked edits)

**OnApproval replaces OnRequest.** `thread.OnApproval(fn(ctx,
ToolApproval))` is a Storage option, not a definition's: hooks run in
the process that runs the Worker. It is told every change a wake wrote
to an approval a person is or was asked about: an open, a counted
approval under a quorum, a close (with how it closed), a pool child's
with `Parent` set. An approval one wake both opened and closed waited
for nobody and is not told. The discipline of §5 stays: it runs after
the wake released the lease, so delivery is at most once. A crash
between the durable change and the hook, or a failed post-wake read,
loses that call, and no wake repeats it, since nothing records that a
change was told; otherwise each change is told once, by the wake that
wrote it, also across Workers. Order is not guaranteed across wakes:
serialising the hooks of two wakes would hold the later one's slot.
Recovery is a read: `ToolApprovals` and `ApprovalAudit`. `OnRequest` is
gone.

**ApprovalAudit replaces Audit.** `s.ApprovalAudit(ctx)` is an iterator
of `AuditEntry` values with a kind of their own (`requested`,
`decision`, `closed`, `grant`, `revoke`, `grant_use`): every open,
every answer (applied, counted, or kept as evidence with the reason),
every close with its outcome, actor and channel. It is one read of the
session; an erased session yields what remains, then `ErrErased`.

**Edits are checked.** The waking worker checks edited arguments against
the tool's input, the same check core applies to a resumed edit. An
edit the tool does not take is evidence: the approval stays open, and
`WaitApplied` reports `ErrInvalidDecision`. Re-checking policy against
the edited arguments stays the decider's.

## Amendment (2026-12-18 — the rule replaces the Approver)

The decision chain is session deny grants, the tool's approval rule,
session allow grants (only for a call the rule leaves to a person),
then the park. The session-wide Approver (`WithApprover`, its timeout,
its share of a `WakeBudget`) is removed: the rule is the tool's and
comes with the agent. It runs in the wake that writes the call's first
records, once per call; its verdict is recorded in that append as a
decision `Via` `rule`, its Actor the tool's name, and its silence
(`AskApprover`, a panic, no answer within its bound) as evidence
beside the wait. Its bound is its own (`ApprovalRuleTimeout`, the
tool's over the agent's, default `DefaultApprovalRuleTimeout`), the same
in a run and in a session, and the wake renews its lease while it
waits; under a `WakeBudget` a batch is reserved its longest rule bound
(its rules run in parallel). Its refusal
reads `DENIED: <reason>` (ADR 0007). A child session runs its own
definition's options; a child with none runs its parent definition's
options less its approval settings. Records written before (decisions
`Via` `approver`, waits of source `middleware`) still read, fold, audit
and are answered: a removed writer leaves its read path in place.

## Amendment (2026-12-18 — the approval handle and store-less signing)

The body's `Decide`, `DecideSigned`, `Request`, `Pending`, `Keyring.Sign`
and `ErrExpired` are replaced; what they decided (who may answer,
expiry, signatures verified fail-closed, quorum, grants) stands.

**An approval is a record with a handle.** A call waiting for a person
is a `thread.ToolApproval{ID, Session, Parent, Turn, Call, Approvers,
Approved, ExpiresAt, State, DecidedBy}`, plain data. Its `ID` names one
occurrence of one call at one argument revision; it is opaque, stable
across processes and not secret. `st.ToolApproval(id)` is its handle:
no I/O when made, no cached state, usable from any process. `Info`
reads it open or closed; each answer (`Approve`, `ApproveAlways`,
`Deny`, `Edit`, `Resolve`, `ResolveError`, `Submit`) is one inbox row,
taking `thread.Actor(id)` and `thread.WaitApplied()`. An answer to a
closed approval is `ErrApprovalClosed`; one past its expiry
`ErrApprovalExpired`, which wraps it. `Session.ToolApprovals` and
`pool.Pending` list the open ones.

**Signing needs no store.** `ApproverKey{ID, Secret}.Sign(a, d)` and
`SignApproveAlways(a)` read only the approval's `ID` and `Call.ID`, so
an approver service holds a key and no Storage. The `SignedDecision`
is offered with the handle's `Submit`, which verifies it under the
Storage's `ApproverKeys` before anything is offered. `Keyring` only
verifies.

**Grants have ids at once.** `s.Grant(ctx, g, thread.IdempotencyKey(k))`
returns the grant's id, derived from its inbox row; the key is
required.

## Amendment (2026-12-20 — 0.27: why an answer did not apply, helpers' approvals, grants)

**One classifier says why an answer was kept as evidence.** The worker,
`WaitApplied`, `AuditEntry.Refused` and the `approval.decision` record
judge by one rule. The worker writes the reason as a non-critical
`inbox` note beside the kept decision, in the same append, a fixed code
(`closed`, `other_wait`, `malformed`, `bad_signature`,
`signature_required`, `counted`, `always_under_quorum`, `always_not_allowed`, `expired`,
`not_after`, `edit_args`); readers read it first and derive it for
older records. `weft.ErrInvalidDecision` means the answer itself is
invalid; a reason the records cannot tell, or an approver counted
already, is `thread.ErrNotApplied`. Why: a reason derived at read time
could change with the reader's keys; a stored code cannot.

**Who sent a command is kept.** Every write takes an optional
`thread.Actor`, else the Storage's (`Erase` takes it positionally). The
envelope's `actor` of a turn start, queued input, steer and cancel, and
of the note of any refused or dropped command, is the write's actor
(not authenticated: the host verified it). A `decision` or `grant` row
from a `weft:` sender is evidence only (ADR 0038).

**A parent reports its helpers' approvals.** A turn whose unsettled
calls all wait on an approval or on a sync helper child that awaits
approval is `TurnAwaitingApproval`, derived at read time;
`Result.ToolApprovals` and `Session.ToolApprovals` list the turn's or
session's own approvals, then its children's (`Session` the child,
`Parent` the parent), answered in the child through their handles.
`Status.OpenToolApprovals` counts unfinished helper children's, not a
delegation's (a delegation never blocks the parent's turn). This
replaces `pool.Pending` in the amendment above. A helper call's own
policy (`thread.ToolPolicy`) is judged in the parent session by the
decision chain every call meets.

**Grants.** A grant's id derives from its inbox row, so `Grant`
returns it before any wake, and a retry is the same grant; `Grant`
requires an `IdempotencyKey`. `Revoke` takes a grant offered and not
yet applied. A deny grant refuses a matching call to any tool, also one
that never asks; an allow grant decides only a call the rule leaves to
one person. A grant no tool of the applying wake can use is applied
with a note beside it (`GrantState.Inert`).

## Amendment (2026-12-23 — in doubt, a deny grant matches)

"In doubt, no match" protects an allow grant and defeats a deny grant: a
banned tool ran when the model wrote a key twice, wrote `PATH` for
`path`, or when a deploy added a field to the tool. So the two are read
apart.

- A deny grant with no predicate matches every call of its tool. Its
  pointers find keys whatever their case, as encoding/json does, and
  arguments that are not one JSON object, or hold a key twice, satisfy
  every predicate. `null` reads as `{}`. Arguments that are no JSON the
  tool can decode read `INVALID_INPUT` and spend no use: nothing could run.
- A schema change ends an allow grant and never a deny grant. When a
  deny predicate's pointer names nothing the new schema declares, the
  grant refuses every call of the tool until it is revoked. Where the
  schema allows undeclared fields in words, the name may still occur, so
  the predicate goes on as written; a field renamed there needs a new
  deny grant, the price of not refusing every call. An allow
  grant so ended reads `Inert` once a recorded call shows the new schema.
- A session's deny grants hold for the calls made inside its calls: a
  `Subagent`'s tools at any depth, and a handler's `CallTool`. A
  Helper's child is a session with its own grants. A use inside a call
  has no record of its own and is not counted against `MaxUses`.

Arguments with look-alike keys never reach the chain (ADR 0002's
amendment of this date).
