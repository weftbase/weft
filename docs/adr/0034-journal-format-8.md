# ADR 0034 — Journal format 8: the durable step journal

*(Amended 2026-12-23: `ToolResultHead` carries an optional `usage` and `TurnEndHead` an optional `causes`; additive, format 8 and `min_reader` unchanged; the amendment at the end.)*

*(Amended by [ADR 0039](0039-thread-definition-and-worker.md), 2026-12-20: what weft 0.27 writes on format 8, and corrections; the amendment at the end.)*

*(Amended by [ADR 0037](0037-message-turn-id.md), 2026-12-14: `SteerHead` and `NoteHead` carry an optional `message_turn_id`, the turn id of the message row they consume; additive, format 8 and `min_reader` unchanged.)*

- Status: decided (2026-11-12, amended through 2026-11-13; built in
  journal phases A, B and C). This ADR is the decision record of
  format 8.
- Depends on: ADR 0001 (the message wire: turn input and model result
  payloads), ADR 0003 (the replay classes frozen in an intent), ADR 0007
  (the approval boundary), ADR 0014 (subagents as tools), ADR 0016 (the
  loop's spans), ADR 0027 (the two modules), ADR 0033 (the unknown
  sentence, the fence value)
- Supersedes: ADR 0011 (sessions as an entry tree, format 1–7), ADR 0026
  (thread storage backends), ADR 0032 (thread recovery). Supersedes in
  part: ADRs 0016, 0017, 0019, 0020, 0021, 0022, 0028, 0030, 0031 (the table at
  the end says which parts)
- References: the format, byte for byte: [`docs/journal-format.md`](../journal-format.md);
  one call in order: [`docs/life-of-a-call.md`](../life-of-a-call.md);
  every documented limit: [`docs/limits.md`](../limits.md)

## Context

`weft/thread` stored a session as a tree of typed entries (format 1–7,
ADR 0011), written by the one `Session` that held the session's lease
from its first write until `Close`. Recovery after a crash read the
entries back and walked them (ADR 0032). Three reviews and a spike
(November 2026) found the shape could not carry a distributed host:

- Idempotency keys were recomputed from entry ids on each use, and step
  identity was a position, so a restore, a failover or a
  delete-then-recreate reused keys with other content.
- Turn ids came from the writer (`turnSeq++`), so nobody without the
  lease could accept a message; a decision, a steer or a late tool answer
  needed the writer too.
- The lease holder was a Go pointer; `Close` yielded the lease while a
  handler could still run, and its answer was then refused.
- Stores parsed entries; an unknown entry kind failed every load; the
  header said format 1 forever, so a worker learned it could not read a
  session in mid-file.
- "Unknown outcome" was read from result text; the replay class of an
  in-flight call was whatever the current deploy said.
- A signature was checked and dropped; forks inherited grants with their
  use counts; Gemini reasoning signatures reached Anthropic after a model
  switch.

Research into durable execution and a spike (973 crash-and-restart
runs on SQLite, no invariant broken) led to the decisions below.

## Decision

**This ADR is the format's decision record.** It states the one-way
doors and the decisions weft applied, with their numbers, which the
code and the other docs cite (J1–J16, decision n). The stored bytes
are documented in `docs/journal-format.md`, and where that page and the
code disagree, the code is right. The hard limits are in
`docs/limits.md`.

### The sixteen doors

One-way doors: each is in the bytes from the first format-8 record and
cannot be added later.

| Door | Rule |
|---|---|
| J1 | Ids and keys are stored, never recomputed. An intent stores its key and `key_scheme`; a child intent stores the child session id. |
| J2 | Step ids are minted: a random model step id, `{model step}.{escaped call id}` below it, an ordinal for a repeated call id. `rev` (edits, part of the key), `attempt` (retries, not part of the key) and `n` (inner `CallTool`) are separate numbers. No tool or agent name in an id. |
| J3 | Ids that outside parties hold name one occurrence: turn ids are minted at ingress, unique per session; a wait id per request; a decision binds wait id, step, rev and commitment, and is written with the approved call's intent in one append. |
| J4 | Every header carries a `namespace` and a `key_ref`; the session key is `(namespace, id)`; the salt goes into every key and commitment. |
| J5 | Envelope, head and payload are three layers; the store reads the envelope only; payloads can be erased without touching the chain. |
| J6 | One order (`seq`, dense, store-assigned), one clock (the store's), unique record ids, the writer's epoch on every record, head times as durations from the stored `at`. |
| J7 | Canonical bytes ("weft canonical" JSON), tagged hashes, keyed commitments, and a `prev` chain over stored bytes: a corruption and ordering check, not tamper evidence. |
| J8 | A `critical` flag per record and a session `min_reader`: a reader fails on a critical record it does not know and skips the rest. |
| J9 | Every dispatch has an intent, written before the call; results never overwrite; every result has an intent or a wait. An intent without a result means maybe started, unless no `started` mark names it: then it never ran. A call never started only if no attempt of it may have. |
| J10 | An unfenced inbox beside the journal for everyone but the writer; offers deduplicate; the writer drains the inbox before it acts and may release only on an empty inbox; only the holder's answer applies. |
| J11 | The store mints the epoch; the queue only wakes (`Wake(session)`, `Due`). |
| J12 | A session is the unit of placement, lease, transaction and erasure. A child is its own session with `lineage`; a fork is a copy with `fork_of` and `origin`. |
| J13 | Version stamps per turn (`loop_proto`, `agent_rev`, `build`) and a provider stamp per model step; a turn changes version only through an `adopt` record. |
| J14 | Decisions carry their signature over a length-prefixed tuple; every record has an actor slot; an intent names the decisions or grants that allowed it. |
| J15 | Two authority scopes, only the session scope built; refs name their journal (`{journal, seq}`). |
| J16 | Published caps, size-driven segments (deferred), one export form (canonical jsonl) that every store imports byte for byte. |

### The owner decisions

The decisions of 2026-11-12 and the later owner answers, as weft
applies them:

- **No migration** (decision 5). Format 8 refuses a format-7 session with
  a typed error; open format-7 work is finished on weft 0.25.
- **Phases A/B/C, one release** (decision 2, owner rule). Phase A built
  the journal and the stores, phase B the engine, phase C ported every
  public feature onto it and deleted the old paths. No release ships two
  engines.
- **Namespace journal deferred** (decision 3): grants live in one
  session; a use-limited grant is revoked in a fork; erasure records live
  in the session journal.
- **The chain stays, with no verifier** (decision 4).
- **Version rules** (decision 6): in phase A one integer scale for
  `loop_proto` and `min_reader`, hashes of what each model step was shown
  (system text, tools, params), history sent to the model as recorded
  whatever the tool list became, open store schemas (no enum
  constraints), and a deadline on every wait, judged on the store's
  clock; in phase B `adopt` as the only way to change version mid-turn,
  with a narrow check (each open step's tool present, with the same
  schema hash and class); writing `hold`, settle, the operator verbs and
  golden journals at the format freeze.
- **Stores**: memory and SQLite (decision 7: no jsonl store; jsonl is
  the export form); `Store.Import` is a byte-preserving create; the
  header gains `ext`; an inbox head is canonical JSON; `List` gains a
  lineage filter; the envelope gains the append-boundary flag `end`.
  Postgres comes with the weftbase Postgres store.
- **Lease during long calls** (decision 8): a local monotonic timer and a
  background renew; no cross-worker heartbeat yet, so a tool call has a
  fixed deadline.
- **Who answers through the inbox** (decision 9): weft's API stamps the
  sender; the host verifies remote callers; weft builds no auth.
- **Late effects after `unknown`** (decision 10): the unknown text warns;
  tool authors pass `Call.Attempt`; no other mechanism (ADR 0033).
- **Durable Subagent deferred** (decision 11): a Subagent stays one effect
  at its parent; marking one Safe over tools that are not Safe is refused.
- **Fork with an unsettled step** (decision 13): the fork pins it
  `unknown` and never runs it.
- **`ParkSource` kept** (decision 14), with `core.PendingCall.Source` as
  an additive core field (read as `thread.Request.Source`).
- **Restore gap** (decision 17): documented, fixed with Postgres.
- **Push**: an approval that does not fit the budget is written alone and
  its intent later.
- **Caps**: the values in `journal/caps.go`.
- **Without `Keys` the salt is derived**: zero-config default,
  documented as not secret; `Keys` is the production setting.
- **Phase C**: the layout below; new record kinds for the session tree,
  grants and compaction; payloads on core's message wire; pool children
  at depth 1; app-wide grants as a host policy, never use-limited
  (superseded: the grant store was removed in 0.27); old
  storage open options removed; list filters removed; Reconcile as an
  engine recovery step before `unknown`; one unknown sentence (ADR 0033);
  `AutoResume(false)` and `Session.Resume` removed; the pool's
  concurrency limit kept as a queue.
- **Segment room** (2026-11-13): a full session refuses offers at once
  (`Send`, `Decide` and the rest fail with the `segment_records` cap
  error, storing nothing), so no wake loops on a row it cannot consume.
  The writer declares the room its journal holds for what it started
  (`Batch.Reserve`: the open turn's close, each queued input's turn) and
  the store judges every offer and every append against it beside the
  head and the rows waiting, so no sequence of accepted rows can leave an
  open turn unable to close; the segment's last record is kept for a
  cancel of the open turn, which the writer names beside the reserve
  (`Batch.OpenTurn`; `journal/room.go`, limits L7). The reserve
  computation is part of format 8: changing it needs a `min_reader` or
  format bump (pinned by `TestReserveGolden`).
- **Send request id** (2026-11-13): `thread.RequestID(id)` names a
  `Send`; the message row's dedupe key and the turn id derive from the
  session, the sender and the id, so a retry from any process returns the
  original turn and the same id with another message is `ErrConflict`
  (limits L19). Without an id nothing changes.
- **Restart bound** (2026-11-13): before each model call a wake appends a
  non-critical `model` intent; model intents since the turn's last model
  result count one call and its restarts, and past `MaxRestarts` (default
  5) the turn ends `restart_limit` before the model is asked again
  (limits L8). The re-ask after a context overflow is not a restart: its
  `overflow` compaction leaves that call out.
- **Open-children cap** (2026-11-13): a session holds at most
  `journal.MaxOpenChildren` (64) synchronous child calls with no result;
  a call over it settles without creating its child.
- **Quorum per tool** (2026-11-14): the quorum is an option of the
  tool's approval rule (`core.RequireApprovals(n)`; `RequireApproval()`
  is one), not a session option, so it travels with the tool's
  definition like `RequireApproval` itself. The wait records its quorum
  as before; the format is unchanged.
- **Every tool intent gets its `started` mark** (2026-11-14): the
  intent's `start_mark` promise is gone. A writer writes a `started`
  record naming every tool intent's attempt before its handler runs, so
  an intent no mark names (not a fork's copy, not a child intent) never
  ran.
- **No reserved slots** (2026-11-14): the model result's `agent`,
  `prefix`, `provider_ref`, `ext_refs` and the intent's `key_window_ms`
  are removed; nothing is reserved for durable waits or streamed
  progress. Each comes as a new head field or record kind when it is
  built (see Planned field names).

### Package layout

| Package | Module | Role |
|---|---|---|
| `weft/journal` | root | The stored-bytes contract: `Header`, `Record`, the heads, caps, canonical encoding, tagged hashes, id and key minting, the `Store` interface, the export form, the typed errors, and the rules every store applies the same way (`storerules.go`). Public, so a third-party store needs nothing else. |
| `weft/journal/journaltest` | root | `Suite` (the conformance rows) and `Kill` (the engine's kill-at-every-boundary suite), as non-test code a store's own tests run. |
| `weft/journal/memstore` | root | The in-process transactional store. |
| `weft/journal/sqlitestore` | root | The SQLite store (WAL, `synchronous=FULL`, `secure_delete`). |
| `weft/internal/engine` | root | The engine: `Fold`, `Plan` (pure), the `Worker` that executes, the `Inbox` API, the decision chain, child sessions, compaction, fork, erasure, the OTel state log. Internal: `thread` drives it. |
| `weft/internal/engine/corebridge` | root | Runs a core agent under the engine: one core run per model step, each call through `Agent.ServeCallGated`. |
| `weft/thread`, `weft/thread/pool` | root | The public session API, on the engine. |

`core` gains only additive API, plus the behaviour changes the CHANGELOG
lists for the core tag. A `make extstore` step builds a store from
outside the module against the public packages alone.

### The engine

The engine is `plan(journal, inbox, now) → actions` plus an executor, so
the crash-point tests enumerate actions. A wake claims the
lease, reads the inbox, plans one action at a time, appends, and
releases with the next wake. A Worker runs the wakes: `Run` in
process, or a distributed host drives the same wakes from `Due` and
`Wake`. `docs/life-of-a-call.md` walks one call through it.

### What was removed, and why

| Removed | Why |
|---|---|
| Format 1–7 reader and writer, the typed entry structs, `UnmarshalEntry`, `NewEntryID`, `FormatVersion` | One format; no migration (decision 5). |
| `thread/jsonl`, `thread/sqlite`, `thread/backend`, `thread/threadtest` | Replaced by `journal/memstore`, `journal/sqlitestore` and `journal/journaltest`; no jsonl store (decision 7). |
| Storage open options (`Salvage`, `FsyncOnFlush`, `FsyncEveryAppend`, `NoLock`, `OpenLogger`) and `LoadReport` | Every commit is a durable transaction; damage fails loudly (J8). |
| `thread.Query`, `Page` (title and metadata filters, totals) | `Store.List` pages by namespace and id; a host keeps its own index. |
| The lease held from first write to `Close`, `Claim`, `ErrLocked`, `ErrStale`, the `Leaser`/`Fencer`/`Flusher`/`Releaser`/`Watcher` capabilities | The lease is per wake, minted by the store (J11). |
| `AutoResume`, `Session.Resume`, `OnReady`, `Ready` | A decided wait resumes at the next wake; a host that wants to decide now and resume later holds back the wake. |
| `RecoverTurn`, `ErrRecoveryRequired`, recovery requests, the abandoned-handler registry, the still-running gate, `ErrStillRunning`, the dispatch gate's `dispatch` audit entries | Recovery by the class frozen in the intent, Reconcile, and `unknown` (J9). |
| `thread.IdempotencyKey`, key inheritance after an unknown outcome, fork key records | Keys are minted once and stored in the intent (J1). |
| Mirrored pool requests, `InheritApprovals`, `ResolveDelegation`, `pool.Recover`, `pool.Register`, `pool.Close`, `MaxDepth`, `Descendants`, `ErrMixedPools`, `ErrNestedDelegation` | A child is its own session at depth 1, decided under its parent's settings and woken by the parent's loop or a host (J12). |
| `thread.RunOptions` and the per-run option allowlist | Run options that are Go values cannot be journaled; another model is another agent at `Open`, recorded by `adopt`. |
| `QueuedSteer` | A queued input is a queued turn (`QueuedTurn`). |
| The 25 walks over entries per call, the in-process send queue, per-step persistence | The fold over records replaces them. |

### Planned field names (not reserved)

Names a later release may add to a head, so a design can refer to them.
Nothing is written or validated for them today; a reader accepts head
fields it does not know and ignores them (the engine decodes every head
leniently), so each is an additive change when it is built.

| Head | Field | Purpose |
|---|---|---|
| model result | `agent` | the agent that answered, when it is not the turn's |
| model result | `prefix` | the hash of the prompt-cache prefix the step was sent |
| model result | `provider_ref` | the provider's own response id |
| model result | `ext_refs` | payloads stored outside the journal that the step depends on |

## Consequences

- One engine and one approval, fork and recovery path. Every write is a
  durable transaction; a session can be served by any process that can
  reach the store, one wake at a time.
- A session written by weft 0.25 cannot be opened. Hosts finish open work
  on 0.25 and start new sessions on format 8.
- The format is not frozen. Until the format freeze, a release may change
  the bytes; after it two rules bind: a format-8 session stays readable
  by every later reader of format 8, and a writer writes nothing a reader
  one release older cannot read (the two-release write rule).
- weftbase and weft-arena break on this version until ported: they read
  format-7 entries and the OTel records' format-7 fields
  (`docs/record-contract.md` §4 lists the changes).
- Known limits are documented once in `docs/limits.md`; deferred features
  reserve nothing: they add head fields or record kinds when built.

## The ADRs this one replaces

Each carries a header note pointing here. Their text is history.

| ADR | Relation | What no longer holds |
|---|---|---|
| [0011](0011-thread-sessions.md) sessions as an entry tree | superseded | The entry format and its versions, the lease until `Close`, T1–T5, the storage contract. The tree (branch, label, pin, info, custom) survives as format-8 records. |
| [0026](0026-thread-storage-backends.md) storage backends | superseded | The writer rule, `Leaser`/`Fencer`, listing filters, the write hook. Replaced by `journal.Store` (`docs/journal-format.md` §13). |
| [0032](0032-thread-recovery.md) thread recovery | superseded | Cut-off turns, recovery requests, `RecoverTurn`, the still-running gate, key inheritance. Replaced by recovery by frozen class, Reconcile and `unknown`. The `OUTCOME_UNKNOWN` code and core's rule 9 stand, worded per ADR 0033. |
| [0021](0021-thread-approvals.md) approvals | in part | The entry kinds and the audit entries. Decisions are records folded from the journal; signatures are stored (J14); a use-limited grant is revoked in a fork; app-wide grants are a host policy (superseded: the grant store was removed in 0.27). `Decide`, grants, signing and quorum stand on the engine (amended 2026-12-18, 0.27: the approval handle `Storage.ToolApproval(id)` and store-less `ApproverKey.Sign` replace `Decide`, `DecideSigned`, `Request` and `ErrExpired`; grants, signing and quorum stand; ADR 0021's last amendment). |
| [0022](0022-thread-pool.md) the pool | in part | Receipts as parent entries, mirrored approvals, depth guards, `Recover`, `Register`. A child is a session at depth 1; the `pool.New(max)` limit is a queue. |
| [0020](0020-thread-compaction.md) compaction | in part | The compaction entry. The algorithm stands; the record is `compaction`. |
| [0019](0019-steering-hook.md) steering | in part | Receipt entries and `thread.RunOptions`. Core's steering hook stands; a session steer is a `steer` record from the inbox. |
| [0031](0031-the-dispatch-seam.md) the dispatch seam | in part | `thread.IdempotencyKey` and thread's dispatch gate. Core's `IdempotencyKeys` and `BeforeDispatch` stood for core-only runs until 0.27 removed them (0031's note of 2026-12-19). |
| [0030](0030-a-dynamic-park-source.md) park source | in part | How thread records a park: the wait head's `source` (`core.PendingCall.Source`, `thread.Request.Source`). Core's `ParkSource` stands. |
| [0016](0016-observability.md) observability | in part | `thread`'s use of `core.ResumeOf` and the cancel causes `thread.interrupted` and `thread.closed`. The loop's spans and records stand. |
| [0028](0028-the-request-record.md) the request record | in part | Its `thread` sections (run metadata from `RunOptions`, the session's held records). |
| [0017](0017-testing-conventions.md) testing conventions | in part | The fuzz gate's `thread` and `thread/jsonl` targets (`make fuzz-thread`); `docs/testing.md` lists today's targets. |

## Amendment (2026-12-20 — what weft 0.27 writes)

Format 8 is unchanged. weft 0.27 adds values that older readers ignore,
and one reader level; `docs/journal-format.md` states the bytes.

- **Header `ext`:** `created_at` (the creation time on the writer's
  clock) and `created_by` (the actor the creating call named, or
  `weft:<parent>` for a helper call's child). Informational; a missing
  or malformed value reads as not set.
- **Reader level 2.** A `child` intent head may carry `deliver` (beside
  `async`); the append that writes it raises `min_reader` to 2. The
  delivery is an ordinary `steer` or `turn` start from `weft:<child>`,
  and a note with reason `child_undelivered` when it cannot be
  delivered. A session that never writes `deliver` stays at level 1.
  0.26 checks `min_reader` only when it claims, so it reads and sends
  to a level-2 session and refuses to wake it; 0.27 refuses every read
  and write of a session above its level.
- **Envelope `actor`** on turn starts, queued inputs, steers, cancels
  and the notes of refused or dropped commands: the write's sender.
- **A refused answer's note** carries a reason code (ADR 0021's
  2026-12-20 amendment); steer and refusal notes carry
  `message_turn_id` (ADR 0037).
- **Derived ids:** a grant's (from its inbox row), a branch's `leaf`
  record (from its row), a follow-up turn's (from the steer's key,
  sender and turn). Readers keep treating ids as opaque.
- **One stored value changes meaning for one case:** a manual
  compaction whose `Before` hook replaced the plan is recorded
  `manual` (was `hook`); only `manual` is exempt from the
  automatic-compaction caps.
- **A read rule:** an `info` record's empty metadata value removes the
  key.

Corrections to this ADR's text: `thread/pool` is removed (ADR 0039);
the engine runs each call through `seam.ServeCallGated` (core/seam);
`thread.IdempotencyKey`, listed above as removed, is back in 0.27 with
another meaning: the caller's key of a command (the inbox row's `req:`
digest), never a call's stored key; "another model is another agent at
`Open`" is now another definition.

Why additive: format 8 is not frozen, but a rolling deploy of 0.26 and
0.27 Workers on the same sessions had to keep working, so every change
is one an older reader ignores, except `deliver`, which raises the
reader level because an older reader would drop the delivery.

## Amendment (2026-12-23 — what a call's subagents spent)

`ToolResultHead` gains an optional `usage`, the shape of a model
result's: what the child runs the attempt started (`core.Subagent`) had
spent when the result was recorded, the runs under them included. It is
written only when that is not zero, so every other result keeps its
bytes. Before it, a session counted that spend nowhere, while a run
counts it in `RunResult.Usage` and `UsageLimit`.

- **The head, not the payload:** the numbers survive `Erase`, as a model
  step's do.
- **No `min_reader` raise:** 0.27.0 ignores the field and counts the
  turn's model steps alone, as it always did.
- **Every attempt's result counts**, a late one too: the tokens are
  spent.
- **A child session's usage is never here:** its own journal holds it
  (`Delegated`).
- **The inbox row of a handed-over answer has no such field**, so what
  that attempt spent is not recorded (docs/limits.md L27).

## Amendment (2026-12-23 — why a turn failed)

`TurnEndHead` gains an optional `causes`, beside `reason` `model_error`:
one fixed code for each of weft's named errors the failure matched, so the
error a reader builds from the record matches them again (`errors.Is`).
Before it, the end held the failure's text alone.

- **Codes only,** from a closed list (docs/journal-format.md §4), never a
  provider's text or a Go type name. A code keeps its meaning for good; a
  reader passes over one it does not know.
- **The head, not the payload:** a code is no content, so it stays after
  an `Erase`, as `reason` does.
- **No `min_reader` raise:** 0.27.0 ignores the field and matches nothing,
  as it always did.
- **A context's errors are left out:** from `Turn.Wait` they would read as
  the caller's own context ending. The errors of a budget are left out
  too: `reason` names them.
