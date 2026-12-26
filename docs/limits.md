# Documented limits of journal format 8

What `weft/thread` and the format-8 journal do **not** do, or do only
under a condition, as of the first release that writes format 8. Each
limit is stated once: what happens, why it is so, and what a host does
about it. The format itself is in [journal-format.md](journal-format.md),
the decisions in [ADR 0034](adr/0034-journal-format-8.md), the path of one
call in [life-of-a-call.md](life-of-a-call.md).

A limit is not a bug: each one is either a deliberate trade, or a feature
deferred until a real need triggers it (the list at the end). Deferred features
reserve nothing in the format and leave no half-built code: each comes as
a new head field or record kind when it is built.

Contents: [recovery and effects](#recovery-and-effects) ·
[leases and clocks](#leases-and-clocks) · [keys and trust](#keys-and-trust) ·
[erasure, delete and forks](#erasure-delete-and-forks) ·
[sends, sessions and handles](#sends-sessions-and-handles) ·
[child sessions](#child-sessions) ·
[agents and budgets](#agents-and-budgets) · [observability](#observability) ·
[evals](#evals) ·
[removed features](#removed-features) · [deferred features](#deferred-features)

## Recovery and effects

### L1. Restore from a backup can repeat a call

- **What happens.** A store restored from a backup taken before an intent
  was recorded has no record that the call started. The next wake plans
  the step again and can run the call a second time (a second charge).
- **Why.** The journal is the only record of what started; a backup is an
  older journal. An `IdempotentByKey` tool is no sure protection:
  where the backup is older than the model's answer, the model is asked
  again and its call gets a new idempotency key, so the provider sees two
  payments. The fix (restore counters beside the header) is designed with the Postgres store and needs no format change.
- **Host.** After any restore, list the sessions with in-flight steps
  (an intent with no result) at the backup's time and check each effect in
  the system of record before letting the sessions wake.

### L2. A cut-off call that is not Idempotent ends `unknown` until a person closes it

- **What happens.** A call of a tool with neither class (`weft.Idempotent`,
  `weft.IdempotentByKey`) that a crash, a lost lease or its
  deadline cut off is recorded `unknown` (after `Reconcile`, if the tool
  has one) and the turn continues: the model reads the unknown text and
  decides. Since weft 0.29 a person who looked in the outside system closes
  it: `Session.UnknownCalls` lists such calls, `Storage.UnknownCall(id)`
  takes `Done` or `NotDone` ([thread-operations.md](thread-operations.md)
  §10). weft cannot check what the person says, and an answer is final: a
  wrong one is corrected by a message to the agent. Nothing tells the
  person: no hook fires when a call ends `unknown`, and `Session.Status` does
  not count such calls. `Done` and `NotDone` are not signed, also under
  `RequireSignedDecisions`. A session imported from another store does not
  know its original: its calls have `Copied` false and `NotDone` is taken,
  though the original may still run the call.
- **Why.** Nobody knows whether the call ran; re-running it could do the
  effect twice. The operator verbs (`adopt`, `settle`, `fork`,
  `release` as inbox records) wait for the format freeze.
- **Host.** Give tools that must settle automatically a `weft.Reconcile`
  function, or make them `IdempotentByKey` with a receiver that deduplicates on
  the key. Show the open `UnknownCalls` to a person, and check who may
  answer. Before `NotDone` in an imported session, look at the original too.

### L3. Solved: a call that never started is dispatched again, not `unknown`

- **What happens.** Before this release a crash after a step's intents were
  written made a call of a tool with no class that had not started yet settle
  `unknown`, like a started one. Now each dispatch group writes a
  non-critical `started` record before its handlers run (in the intents'
  own append when the whole batch starts at once; one per release of a
  Parallelism or Sequential queue). On recovery a call none of whose
  attempts has a mark never ran: it is dispatched again, whatever its
  class, within the deadline it froze, or ends `canceled` once that
  deadline has passed. A call whose latest attempt never ran after an
  earlier attempt that did (a mark) recovers by its class (re-run,
  `Reconcile`, or `unknown`): that earlier attempt may have taken effect.
  What remains is the instant between a mark's commit and its handlers'
  start: a crash or a lost lease there still settles a call with no class `unknown`
  (the mark says "may have started"). A lease is also lost while its own
  process is alive: a wake cut off by a shutdown renews it no more, so a
  handler that ignores its canceled context can run beside the next
  attempt of its call (L5).
- **Why.** The mark must be durable before a handler starts, or it would
  prove nothing; no write can follow the start and still be before it.
- **Host.** Nothing for calls that never started. For the remaining
  window, as L2.

### L4. A late effect can still land after `unknown`

- **What happens.** A call recorded `unknown` may still take effect once,
  late: a stale worker (its lease lost, its machine suspended) may already
  be calling the tool. The model and the person are told so by the unknown
  text. This stays so after a person said that the call was not done: weft
  takes that answer only after the call's deadline and one lease time (of
  the worker that reads the answer), which makes a late effect unlikely, not
  impossible. A handler may ignore its canceled context, a machine may
  sleep, a service may book the payment later. If the model then calls
  again, the effect can happen twice; if the tool reports the first one, the
  session keeps both answers, the model is told that they do not agree, and
  the same call, if it was chosen and has not started, is denied. A fork
  takes these reports along when it is made; one that reaches the origin
  later does not reach the fork, whose model may still make the call again.
- **Why.** Fencing stops a stale writer's records, never its calls.
  Only a receiver that checks the attempt can refuse a stale call
  (ADR 0033).
- **Host.** Tool authors pass `Call.Attempt` (with `Call.IdempotencyKey`)
  to the receiving service; MCP calls carry it in `_meta` as
  `ai.weftbase/attempt`. A receiver keeps the highest attempt per key and
  rejects a lower one. This works for `IdempotentByKey` tools whose receiver
  does it; weft has no other mechanism. Before a person says "not done",
  have them look in the system that did the work, not only in the session.
  When a tool reports success after a "not done", look at the session's
  forks too.

### L5. A handler that ignores its context can land after Reconcile's window

- **What happens.** `Reconcile`'s "not found" re-runs a call only once the
  old attempt can no longer land: its intent's time plus its frozen
  deadline (`ttl_ms`) plus the lease TTL. A handler that ignores ctx
  cancellation can keep running past that moment and land after the
  re-run.
  A shutdown shows it sooner. Once `ShutdownGrace` is over, or the `ctx` of
  a `Wake` ended, the wake cancels its handlers and waits for them, and
  renews its lease no more. A handler that ignores the cancel for longer
  than the lease TTL is then still running when another Worker takes the
  session. A call of an `Idempotent` or `IdempotentByKey` tool runs again
  there, beside the first; a call of any other tool ends `unknown`, or as
  its `Reconcile` says.
- **Why.** Go cannot stop a goroutine; the window assumes handlers honour
  ctx (core rule 9). weft does not hold the session for such a handler: one
  that never returns would hold it for as long as its process lives.
- **Host.** Handlers must return when ctx ends: pass it to every call they
  make. For work that cannot stop, give `ShutdownGrace` more than the
  longest call takes, and the process more than that before it is killed.
  The receiver of an `IdempotentByKey` tool must be right when one key
  arrives twice at the same moment, not only one after the other. A tool
  whose handler cannot return must not have a `Reconcile` that answers "not
  found" for in-flight work.

### L6. Through core, a handler's own error after its deadline reads `unknown`

- **What happens.** A non-Safe handler that returns its own error after its
  deadline passed (its ctx ended) is recorded `unknown`, not `error`.
- **Why.** Core rule 1: once a non-Safe handler's ctx ended, its answer is
  not trusted as the outcome. The engine applies a late answer from the
  holder over `unknown`, but through the core bridge an error after ctx end
  is already core's `OUTCOME_UNKNOWN`.
- **Host.** Give a tool a timeout it can meet; return results, not errors,
  for work that did complete.

### L7. A full segment stops a session from growing

- **What happens.** A session holds at most 50,000 records
  (`journal.MaxSegmentRecords`). The writer holds room for what the
  journal started (`Stat.Reserve`, ADR 0034): the open turn's close from
  where it stands (a cancel, the end, and what settling each pending call
  takes) and a turn's start and close for each queued input. A model
  answer with n calls is recorded only if the segment has room for
  1 + (2 + 2n) + n records (the answer, a first record and a result per
  call, a cancel and the turn's end, and up to one `started` mark per
  call), plus the most decision records any call may take (4 each,
  whatever the worker's tools and their approval rules, so the room held
  is the same under every worker; a rule's chain writes at most 3); a model call needs room for 4 (its
  `model` intent, its answer, a cancel and the turn's end); a compaction
  needs room for its record and that model call. Each of these also
  leaves the segment's last record free (`journal.CancelRoom`, one more).
  The store takes an offer only with room left to
  consume it (`journal.CheckOfferRoom`, one arithmetic with the engine's
  in `journal/room.go`) beyond the head, the reserve and what the other
  unconsumed rows hold: a message or a steer needs 4 (a queued record,
  then a turn's start, a cancel and its end); a decision 7 (the decision,
  an "always" grant, the call's intent, its `started` mark, a cancel, its
  result and the turn's end); a branch 2; a cancel, a late tool answer
  and every other kind 1 (a grant row's 1 is its grant record: the note
  of a grant no tool of the wake can use takes a free record, and with
  none left the grant is recorded without it; a decision kept as
  evidence writes 2 of its 7, the decision and the note saying why). Every row but a cancel of the open turn (the
  turn the writer names with the reserve, `Stat.OpenTurn`) also needs the
  segment's last record left: it is kept for that cancel, which writes
  into the reserve, so a cancel of the open turn is taken however many
  rows filled the segment, and ends it. A cancel of a turn not started
  yet (`Turn.Cancel` of a queued turn writes those) needs room like any
  row: the store knows only the open turn the writer names, not the
  turns a message row or a queued input holds room for. With one record
  left it is refused: `Turn.Cancel` returns the `ErrCap`, and the turn
  runs (with that little room it usually ends `model_error` before
  asking the model). Short of that
  room `Send`,
  `Steer`, an approval's answer (`ToolApprovalHandle` verbs, a child's
  approval included), `Cancel` and a child turn's `Steer` and `Cancel`
  (`Delegate` offers to a new, empty child) fail at once with the
  `segment_records` `ErrCap` and store nothing, so no wake loops on a row
  it cannot consume. Near the cap a turn with no room to run ends
  `model_error` naming the cap without asking the model; a call found on
  resume is run again only with room for its new attempt, otherwise it
  settles as recovery settles one it does not run again (`unknown`, or
  `canceled` for one that never started); a turn a new deployment would adopt
  with no room for the adopt record ends `model_error` naming the cap.
  The store judges offers by the reserve and open turn the writer last
  declared, and `Import` takes them from the export as given: an export
  `Export` did not write may carry wrong ones. A wake that finds them not
  matching its records first appends a `reserve` record carrying its own;
  when rows taken in the meantime leave no room for it, every wake fails
  with the `segment_records` `ErrCap`, and the session needs replacing.
  A row offered while a wake grows the turn (between its inbox read and
  its append) makes the store refuse the append; the wake reads the
  inbox again and takes the same no-room paths (a paid model answer is
  judged once more, and recorded only if it still fits; refused again,
  the turn ends `model_error` and the model is not asked again) instead
  of failing.
  Answers are not exempt: a late tool answer, a handler's answer handed
  off at shutdown, or a child's answer to a parent with no room left
  is refused like any row. The call keeps the outcome the parent already
  recorded (`unknown` for a call cut off), and a child's step ends at its
  deadline as for any lost answer; the child's wake logs a warning on
  `slog.Default` and goes on.
  A `NotifyWhenDone` subagent's answer holds room for its note only; the
  notice to the model needs 1 record more (a steer of the open turn) or
  3 (a turn's start, a cancel and its end, at rest). Without them the
  answer is kept as its note with reason `child_undelivered` and the
  model is not told: read it through `Session.Children` or the model's
  `<subagent>_result`.
- **Why.** Segment rollover (a `carry` record) is deferred until a
  measured session needs it.
- **Cost at the cap.** A wake reads and folds a session once, after its
  claim. The first read of a session in a process folds the whole
  session; later wakes and reads through the same Storage read only the
  new records, but only while the Storage's cache holds the session
  (`thread.CacheBytes`, default 64 MiB). The cache counts about 2.5 KiB
  per record of an ordinary turn (the record, its payload twice and a
  fixed cost), so the default holds a session of at most about 26,000
  such records. A larger one is never kept: every wake reads it whole,
  and so does a read of it such as `Status`. Measured on SQLite, a session of about 49,900
  records (11-record turns, mean payload 786 B), AMD Ryzen 7 7800X3D,
  NVMe SSD (ext4), load average 2 to 4, 2026-12-20, median of the p50s
  of 3 runs of 5 (`internal/measure` `TestV5Resume` and `TestResume`,
  `JOURNAL_MEASURE=1`):

  | | default cache (64 MiB) | `CacheBytes(1 << 30)` |
  |---|---|---|
  | Wake in a new process (one text turn) | 0.65 s, 502 MiB allocated | 0.60 s, 502 MiB allocated |
  | Wake by the same Worker, next turn | 0.63 s (not kept) | 58 ms, 57 MiB allocated |
  | `Session.Status` on that Storage, nothing changed | 0.53 s | 1 ms |

  The engine's own resume (Claim, Read of 49,995 records with every
  envelope's canonical form checked, the fold) is p50 520 ms (Read
  345 ms, fold 168 ms); copying the cached fold for a wake
  (`State.Clone`) is 2 ms and 14 MiB.
- **Why snapshots are deferred.** A stored snapshot of the fold would
  make the new-process wake cheaper, but the fold carries the payloads,
  so a snapshot of a full session is tens of MB and would save perhaps
  half of the 0.5 to 0.6 s (estimated, not measured); taking one every
  2,000 records writes about 0.5 GB per full session against a 75 MiB
  journal; key-value stores would need the blob store, which is not
  built. A process that keeps the session in its cache already pays
  57 ms a wake at the cap. They wait until a measured problem needs
  them (L31).
- **Host.** Watch `Stat.HeadSeq`; past about 40,000 records start a new
  session (fork the useful context, or summarize and create a new one).
  A Worker, or a front end reading sessions, that serves sessions past
  about 26,000 records sets `thread.CacheBytes` to at least about
  2.5 KiB times the records of the sessions it keeps busy at once (a
  full session about 125 MiB): each wake of such a session then costs
  tens of milliseconds instead of a whole read, about 0.6 s at the cap.
  In a new process the first wake still reads the session whole. A
  session too large for the budget is logged once per session per
  Storage at Warn, naming the session and `thread.CacheBytes`.

### L7a. A full inbox refuses a cancel too

- **What happens.** A session's inbox holds at most 1,024 rows that no wake
  has read (`journal.MaxInboxDepth`) and takes at most 50,000 rows over the
  session's life. Past either, every write that offers a row is refused
  with `ErrCap`, `Turn.Cancel` included: the room L7 keeps for a cancel is
  room for records, not for rows.
- **Why.** The bound is the store's, so that a caller in a loop cannot fill
  it. No row kind is exempt.
- **Host.** 1,024 unread rows mean that no Worker serves the session, or
  that one step takes long while something keeps writing: the next wake
  reads them all, and the cancel, tried again, is taken. Until then stop
  the Worker's process to stop a call that runs. A session past its 50,000th
  row takes no more writes: `Fork` it.

### L8. A wake that fails after the model answered asks the model again, up to a bound

- **What happens.** If a wake dies after the model answered and before the
  model result was appended, the next wake asks the model again, and pays
  for the call again. Each re-ask is a restart: before every model call a
  wake appends a non-critical `model` intent, and model intents since the
  turn's last model result are one call and its restarts (a worker that
  crashed or was killed mid-call, or in the compaction before the call,
  counts the same way; a step cut off twice in a row is asked without
  compacting). The re-ask after a
  context overflow is not a restart: the step's `overflow` compaction
  record shows the call was answered, so it leaves that intent out. A
  turn that has restarted `thread.MaxRestarts` times (default 5) ends
  `restart_limit` (`ErrRestartLimit`) instead of asking again; a recorded
  answer resets the count. So a poison turn pays for at most MaxRestarts + 1
  unrecorded calls.
  A process that dies counts a restart for every turn whose model call it was
  making. So that a turn that kills its process does not end healthy ones with
  it, `Worker.Run` asks a turn that two more cut calls would end one at a time,
  beside its other work: a turn whose call was cut off four times in a row by
  default, `MaxRestarts - 1` times in general, and once or twice under
  `MaxRestarts(1)` or `(2)`. Turns cut less often run together. The count
  does not tell a crash from a deploy whose `ShutdownGrace` ended before the
  model answered: both leave a call with no answer. So four such deploys in a
  row put the turns they cut in the line: 200 turns with a 100 ms call then
  took 20 s, and 0.1 s after one, two or three. What the line cannot stop: a
  turn that is in it already has two calls left, and another turn that begins
  to kill the process beside it can use them up. Each worker process has its
  own line. A host that calls `Worker.Wake` itself for many sessions in one
  process has none.
- **Why.** An unrecorded answer did not happen as far as the journal knows:
  it cannot be replayed, only asked for again. The intent costs one more
  append per model call.
- **Host.** Alert on `restart_limit` ends and on repeated wake failures for
  one session; lower `MaxRestarts` where a model call is expensive. Give
  `ShutdownGrace` at least the time of a model call. Set
  `thread.ModelTimeout`: the line is as slow as its slowest call, and one
  that hangs holds it.

## Leases and clocks

### L9. Lease TTL: one value for every worker of a session

- **What happens.** Each wake holds the session's lease for
  `thread.LeaseTTL` (default 30 s), renewed in the background. Recovery of a
  dead worker's session waits for its lease to lapse. `Reconcile`'s landing
  moment adds the reconciling worker's own TTL, so a worker with a shorter
  TTL than the one that started a call can re-run it while the old attempt
  can still land. A person's "not done" is judged the same way, by the TTL
  of the worker that reads it: a shorter one takes the answer while the
  call can still act (L4).
- **Why.** The store records the lease's expiry, not the TTL each worker
  chose; the landing rule needs one value.
- **Host.** Open every process's Storage with the same `LeaseTTL`.
  Shorter means faster recovery and more renew traffic; it must be well
  above the store's write latency and any GC pause.

### L10. A suspended machine cannot see its lease run out

- **What happens.** The worker treats its lease as lost on a local
  monotonic timer. A monotonic clock that stops while the machine is
  suspended cannot see the suspend, so a resumed worker may dispatch a call
  on a lease it lost.
- **Why.** Go has no portable boot-time clock. The store still refuses the
  worker's writes, and a receiver that checks the attempt refuses its call
  (L4).
- **Host.** Same remedy as L4.

### L11. The store's clock is the only deadline clock

- **What happens.** Every deadline (lease, wait expiry, grant expiry,
  child deadline) is judged on the store's clock. A `Worker`'s `Run`
  schedules its sweeps by comparing the store's wake time with the local
  clock, so a skewed local clock wakes early (an empty wake) or
  late (a deadline acted on late); it never decides a deadline.
- **Why.** One clock for every rule; the local clock only schedules.
- **Host.** Keep hosts NTP-synced. A `Worker`'s `Due` lists a session by
  the Storage's clock, the store's for `Memory` and `SQLite`: the store
  interface has no read of the store's own clock, so under `NewStorage`
  the skew shows. A Storage clock d behind the store's serves every wake
  time d late (an approval expires, a child's deadline passes, a dead
  writer's lease is taken over d late) and sweeps a row offered through
  another process d after it lands; a row offered through the Storage
  `Run` listens on is woken at once. A Storage clock d ahead makes a
  waiting session's wake claim it up to d early and write nothing, and
  `Run` then rests it until the wake time its release set, for at most a
  second: up to one empty claim per second of skew before each wake
  time.

### L12. Nothing runs a session but a Worker

- **What happens.** `Session.Start` and every write offer rows and
  return; a wait deadline or a queued turn is acted on only when a
  `Worker` wakes the session.
- **Why.** A session is a reference (the queue only wakes); the
  process that writes need not be the one that runs.
- **Host.** Run a `Worker` over the store: `Run`, or `Due` and `Wake`.

### L12a. A decision written by a store-only process waits for a sweep

- **What happens.** An answer offered through a Storage whose process
  runs no Worker on it (`thread.ExternalWorkers()`, a front end, a
  signing service) is durable at once but applied only when a Worker
  wakes the session. Nothing tells the Worker's process: a `Run` in it
  finds the session through its sweep of `Due`, within one sweep
  interval (100 ms after a wake that wrote, backing off to 1 s while
  idle), and wakes it. A row offered through the Storage `Run` itself
  listens on is woken at once. There is no `OnDue` hook.
- **Why.** The store has no cross-process notification; the wake time
  it keeps is the one signal every store has, and a hook would only
  move the poll into the host.
- **Host.** Under `Run`, expect up to a second from a store-only
  decision to its wake. A queue-fed fleet (`Due` and `Wake`, no `Run`)
  calls `Due` periodically and enqueues what it lists, or has the
  deciding process enqueue the session's key after its answer; the
  decision then waits at most one such period.

### L12b. OnApproval tells each change at most once, in no set order

- **What happens.** `thread.OnApproval` is called by the wake that wrote
  the change (an open, a counted approval, a close of an approval a
  person was asked about), after it released the lease. A wake that
  dies after the change is durable and before its hook ran never tells
  it, and the wake that recovers the session does not either; a wake
  whose post-wake read of the session fails tells none of its changes
  (one Warn line). Otherwise each change is told once, across any
  number of Workers, by the one whose wake wrote it. The calls of two
  wakes can arrive out of record order, also for one session in one
  process: their post-wake work may run at once.
- **Why.** Telling a change at least once would need the hook to run
  under the lease (and hold the session while a push service answers)
  or a stored "told" marker, which the format does not have. Ordering
  the calls of two wakes would make the later wake wait for the earlier
  hook, holding its Concurrency slot longer.
- **Host.** Treat a call as a hint, not as the record: keep, per
  approval ID, the furthest `(State, len(Approved))` seen. After a
  restart or a suspected loss, list `Session.ToolApprovals` for what is
  open now and range `Session.ApprovalAudit` for what closed meanwhile.

### L12c. Answers kept as evidence are not capped per approval

- **What happens.** Any inbox writer can append refused answers to an
  approval (on a signed session any key holder, and unsigned rows too):
  each is an evidence record, without a per-approval limit, until the
  session's record cap (`journal.MaxSegmentRecords`, L7).
- **Why.** An answer is judged by the wake that reads it; refusing it at
  the write would need the wake's own state.
- **Host.** Authorize writers before they reach weft (L13).

### L12d. A cancel from another process can take half a lease TTL

- **What happens.** `Turn.Cancel` of a turn whose model call runs in
  another process stops that call at its Worker's next lease renewal:
  within half the lease TTL, 15 s at the default of 30 s. Through the
  Storage the Worker runs on it is stopped at once, unless the call was just
  starting. An answer that comes before the stop is noticed is recorded and its
  usage counted; the turn still ends canceled.
- **Why.** As L12a: the store tells other processes nothing.
- **Host.** Cancel in the Worker's process where speed counts, or lower
  `thread.LeaseTTL` (L9).

### L12e. An answer to an approval does not wait for the messages before it

- **What happens.** A wake applies a person's answer before a waiting
  message, whichever came first, and a message steered into the turn is
  shown to the model only at its next call, after the approved call ran. A
  customer writes "make it 40" while a person approves 50: 50 is paid.
- **Why.** A message never answers an approval, and only the model could
  tell that it changes the call.
- **Host.** Show the approver what came in since, before you send the yes,
  or send such a message with `thread.BusyInterrupt`
  ([thread-operations.md](thread-operations.md), section 7, "Messages while
  an approval waits").

## Keys and trust

### L13. No authentication in weft

- **What happens.** `thread` stamps every inbox row with the sender it is
  given (`Actor`, a Storage's or an answer's) and trusts it. Anyone who
  can call `Send`, answer an approval or `Steer` in the process can act
  as any sender. An approval's id names it; it does not authorise an
  answer: who may answer is the host's check.
  `journal.Store.Offer` is public and stamps whatever sender it is given:
  never expose a store to an unverified caller.
- **Why.** weft builds no auth system (ADR 0034). Signed decisions
  (`ApproverKey.Sign`, `Submit`, `RequireSignedDecisions`) authenticate an approval to the host:
  it was signed with a key the keyring holds, for approvals only; the
  answers to an unknown call (`Done`, `NotDone`) are taken unsigned. The
  MAC is HMAC, a symmetric key, so every process holding the keyring can
  sign under any key in it; a signature is no proof to a third party.
  A signed per-assignment token for remote tool results is deferred
  (L31).
- **Who can write to the store.** For a call that needs signed approvals
  (`RequireSignedDecisions` on the definition the Worker serves, or a tool
  that needs more than one approver), somebody who can write to the store but
  holds no approver key and no session secret cannot make a call run that the
  approvers did not see and sign: not another tool, not other arguments, not
  with fewer approvers. In an unsigned session there is no such promise: that
  person can write an approval. The promise covers that
  call and nothing else. A session's header, its results and messages, what a
  child session reads after its start, calls that need no approval, and the
  order and the number of the records are not signed: keep write access to
  the store to your Workers and to the people who run it, and keep backups.
  Set `RequireSignedDecisions` on each definition with a tool that needs it,
  not on one of them only. The chain of hashes finds corruption; it is not a
  signature. Under
  `InsecureDerivedKeys` whoever can read the store has the session secret
  (L14), so the promise does not hold there.
- **Sign the arguments as you got them.** Arguments that hold the replacement
  character U+FFFD are signed byte for byte. A signer that parses the approval
  and prints it again gets `ErrBadSignature`, for a deny too: pass the
  arguments on unchanged, or cancel the turn.
- **Host.** Verify remote callers before calling weft; pass a verified,
  opaque id as the sender. Use `RequireSignedDecisions`, on every definition
  a Worker serves, where only holders of a key may approve, and give the
  keyring only to the processes that verify or sign.

### L14. Without `Keys`, the session secret can be derived by anyone who can read the store

- **What happens.** A Storage outside memory needs `thread.Keys(src)` or
  `thread.InsecureDerivedKeys()`: without either, `SQLite` and
  `NewStorage` refuse it with `ErrKeyMismatch`. Under
  `InsecureDerivedKeys` (and in `thread.Memory()` without `Keys`, where
  nothing outside the process holds it) the
  session secret is derived from the header's `key_ref`, which is random
  per session but stored. Anyone who can read the store can compute the
  secret, and so the payload commitments, the `k1` idempotency keys and
  the child session ids. Destroying key material then erases nothing.
- **Why.** An explicit opt-in for tests and demos. The commitments and
  the chain are corruption checks, not tamper evidence, and no verifier
  is built: the check a wake makes of a call it decides on or runs from the
  store finds damage and simple changes, it is no proof against somebody who
  can write the store (L13 says what signed decisions add); forged child answers are blocked separately (the reserved
  `weft:` sender).
- **Host.** In production pass `Keys` backed by a key service that
  implements `thread.KeyDestroyer`: `Erase` then destroys the secret
  under the session's `key_ref`. On a persistent Storage under
  `InsecureDerivedKeys` `Erase` returns an error wrapping
  `ErrKeyNotDestroyed`; on `thread.Memory()` without `Keys` no secret
  exists to destroy, and it returns nil.

## Erasure, delete and forks

### L15. Erase through `Session.Erase`

- **What happens.** `s.Erase(ctx, thread.Actor(by))` erases a session and
  every child session it started (their records' payloads, the inbox
  bodies), records who erased it, destroys the session's secret when the
  `KeySource` implements `KeyDestroyer`, and on SQLite checkpoints until
  the write-ahead log is clean or `ctx` ends. `journal.Store.Erase`
  called directly erases one session only and skips the children and the
  secret; `sqlitestore`'s checkpoints once.
- **Why.** Erasure is per session; the cascade along lineage is the
  engine's.
- **Host.** Call `Session.Erase`. Keep the reason (a request id, a legal
  basis) in your own audit log: the erasure record has no content field.
  An error wrapping `ErrKeyNotDestroyed` means the content is erased but
  the secret is not (L14): when it also wraps the source's error,
  `Destroy` failed and `Erase` called again tries it again; else the
  source cannot destroy, and you destroy or rotate the master key in the
  key service; one
  wrapping `ErrErasureIncomplete` means a reader held SQLite's
  write-ahead log until `ctx` ended, so erased bytes may still be in it:
  call `Erase` again once the reader is gone. Both can come joined in one
  error; nil means all of it is done. On SQLite nil still leaves one
  thing: pieces of the content can stay in unused space of the database
  file, which no query reads, until you run `VACUUM` and then
  `PRAGMA wal_checkpoint(TRUNCATE)` at a quiet moment (thread-operations
  §11). Erasing a child on its own
  does not scrub the answer it gave its parent, a record of the parent:
  erase the parent to erase both.
- **Work that still runs.** `Session.Erase` and `Session.Delete` cancel the
  session's and its children's work in this process, on this Storage, and
  return when it has ended: nothing of the content goes to telemetry or a tap
  after that. Work that ignores its cancel for 10 seconds (or until `ctx` ends)
  is `ErrStillRunning`. A Worker in another process, or on another Storage,
  notices at its next lease renewal: up to half of `thread.LeaseTTL` later (15 seconds by default) its
  model call still runs and its telemetry still holds content. A tool that
  ignores its cancel, a goroutine a tool started, and a batch processor that
  holds records longer are the host's (thread-operations §11).
- **Cached copies.** `Session.Erase` and `Session.Delete` go through the
  Storage's cache, so this process drops the session's cached content
  before the call returns. Another process holding the session in its
  own Storage's cache never serves it again and drops it at its next
  access to the session, or once it has been idle there for
  `thread.CacheIdleTTL` (default 5 minutes); `thread.CacheBytes` bounds
  that cache.

### L16. Erasing an origin does not reach its forks

- **What happens.** A fork is its own session with copies of the origin's
  records. `Erase` and `Delete` of the origin leave every fork as it is.
- **Why.** Fork by copy: a fork must stay readable when its origin is
  gone. The store keeps no fork index.
- **Host.** Keep your own index of forks (every fork's header names its
  origin in `fork_of`) and erase them too.

### L17. Solved: a read of an erased session says so

- **What happens.** Every read of a session takes a ctx and returns its
  error: `ErrErased` for an erased session, `ErrNotFound` for a deleted
  one, `ErrClosed`, ctx's error, or the store's, and never an empty
  answer with a nil error. A bounded read (`Messages`, `Info`, `Usage`,
  …) of an erased session is `ErrErased`; an iterator (`Entries`,
  `Watch`) yields the records that remain, their payloads erased (a
  label's `Label` is ""), the erasure record last, then `ErrErased`.
- **Why.** An empty answer cannot be told from an empty session, and a
  caller that acted on it (a `Branch` to the root, a decision on no
  request) acted on the wrong state.
- **Host.** Handle the error of each read.

### L18. A fork keeps its origin's namespace and flags, and refuses some inputs

- **What happens.** `Fork` creates the fork under a fresh id in the
  origin's namespace with the origin's flags (`require_signed` included)
  and definition, no lineage and no public id. Its title and metadata
  are the origin's at the fork point, with its own `Title` and
  `Metadata` over them, written in the store call that creates it. Under
  an `IdempotencyKey` the fork's id is derived from the origin and the
  key, so it is not time-ordered like other session ids (lists are in
  id order), and a keyed fork made again after that fork was deleted
  gets the same id and key reference. It refuses an origin whose
  payloads are stored as blobs.
- **Why.** Flags only tighten, so a fork may not drop them; a fork in
  another namespace would cross a boundary weft does not interpret. No blob
  store is built, so a blob payload cannot be copied.
- **Host.** To move a conversation elsewhere, create a new session and
  seed it.

## Sends, sessions and handles

### L18a. Session metadata is held to a call's metadata limits

- **What happens.** `thread.Metadata` (at `Start`, `Fork`, `SetInfo`)
  refuses, with `ErrBadInput` and before anything is written:

  | Limit | Value |
  |---|---|
  | key | 1 to 128 bytes, valid UTF-8, not under `weft.` (`ErrReservedKey`) |
  | value | at most 1024 bytes, valid UTF-8 |
  | one call's title and metadata | one record: at most 2 MiB as JSON |
  | keys on one call | 64 in all, the session's identity keys (8, the public id included) counted: past them a call keeps the `weft.` keys, then the rest in sorted order, and counts the others in `weft.metadata.dropped`; only live keys count (a key removed with `""` is gone); the store keeps every live key |

  A pair stored before these limits (by weft before 0.27) is kept and
  read back by `Info`; a call drops it from its metadata and counts it
  in `weft.metadata.dropped`.
- **Why.** The stored metadata is what every call and telemetry record
  of the session carries (core's run metadata limits), so a pair that
  could never ride is refused when written instead of dropped on every
  call.
- **Host.** Keep large or many values in your own data, keyed by the
  session; keep personal data out of metadata: telemetry already
  exported keeps it after `Erase`.

### L18b. A write that reads nothing else reads one Stat

- **What happens.** Every write refuses a session this build cannot read
  (`ErrSessionTooNew`: a newer build raised its `min_reader`) before it
  writes. A write that reads the session anyway (`Steer`, `Cancel`,
  `Label`, `Pin`, `Branch`, `AddMessage`, an approval's answer, …) checks
  that read. `Send`, `SetInfo`, `AddRecord` and `Grant` read nothing
  else, so each reads one `Stat` before its `Offer`: one store call more
  than before weft 0.27 (`Send` under `BusyReject` reads the session
  anyway and pays nothing more).
- **Why.** The store's `Offer` does not compare the session's
  `min_reader` with the writer's reader, and a row offered into a
  session this build cannot read would be applied only by a newer
  build, under rules this one does not know.
- **Host.** Nothing; a `Stat` is one point read.

### L18c. One message holds at most 2 MiB, about 1.5 MiB of files

- **What happens.** `Send`, `Steer`, `Delegate` and every other write
  refuse a message above 2 MiB as JSON with `ErrCap` (`over a journal cap
  inline_bytes`), and write nothing. A file in it (`weft.FilePart.Data`) is
  base64 there, so about 1.5 MiB of files fit, all of a message's
  together. The values sent with a message, and those a delegation or a
  subagent's call copies (`thread.Values`), count toward the size of its
  record. weft 0.25 had no such limit, and a run outside a session has
  none.
- **Why.** The journal holds each message whole, and every wake in a new
  process reads all of them: large files would make each one slow.
- **Host.** Upload the file to your own storage and send a reference,
  `weft.FilePart{MediaType: "image/jpeg", URL: "s3://bucket/a.jpg"}`. The
  model middleware `mw.Files` turns it into a fresh signed link, or the
  bytes, at every model call. The session keeps the reference, so nothing
  in it expires. weft itself stores or logs the link nowhere; a model that
  repeats it in its answer puts it into the session, like any text it
  writes:

  ```go
  weft.WrapModel(mw.Retry(), mw.Files(func(ctx context.Context, f weft.FilePart) (weft.FilePart, error) {
      link, err := sign(ctx, f.URL) // your storage's presigner
      f.URL = link
      return f, err
  }))
  ```

  - With `mw.Fallback`, list `mw.Files` before it, so the backup model gets
    the opened file too.
  - **Erasing a session does not delete the file.** Delete it in your
    storage yourself.
  - **weft does not check whose file it is.** The function opens every
    reference it is given with your service's own rights: before you send
    the message, check that this user may read the file.
  - **A new file gets a new name.** A reference must always open to the
    same bytes: every step sends the file again, and Claude compares
    what it reads with what it saw.
  - A file that cannot be opened fails the model call. The error names the
    message and the media type, never the link.
  - A summary does not open the file: it reads the reference as text. A
    message the summary covers is gone from later requests, its file too.
  - References that start with `weft-file:` are reserved for weft.

  Or send an id in the text and give the model a tool that reads the file,
  or make the image smaller first.

### L18d. A prompt's text is stored with every run

- **What happens.** A run of a definition with a prompt file
  (`thread.Instructions`) stores its rendered text in its start record, and
  a wake in a process that has not read the session reads them all.
  Measured on SQLite with 300 runs in one session: a 20 KB text makes the
  store 7.2 MB and that wake 62 ms, a 100 KB one 31.7 MB and 277 ms.
- **Why.** The run keeps the text it started with whatever is deployed, and
  an erase removes it with the run's values.
- **Host.** Keep prompts short. Put reference material, such as a price
  list or a manual, behind a tool that the agent calls when it needs it.

### L19. A write is idempotent only with an IdempotencyKey (solved when a key is passed)

- **What happens.** A write that carries `thread.IdempotencyKey(k)` is
  applied once: a retry with the same key, from any process and after a
  restart, before or after a wake applied it, writes nothing new and
  returns what the first call returned (a `Send` the original turn's
  handle, a `Grant` the same id, a `Delegate` the same child, a `Fork`
  the same fork); the same key with other content is `ErrConflict`. A
  write without one is a write of its own each time, so a client that
  retries it after a lost reply sends twice (a second turn, record,
  grant, …), except `Turn.Cancel` and `Revoke`: their row derives from
  the turn or grant they end. A command that checks the session before
  it offers (`Turn.Steer` of an ended turn, `Branch`, `AddMessage`,
  `ApplyCompaction`, `Uncompact`, `Worker.Compact`) checks it on a retry
  too, so a retry after the first applied may report that refusal
  (`ErrTurnEnded`, `ErrBusy`, `ErrNothingToCompact`, `ErrNoEntry`, or
  `ErrConflict` for a recomputed plan that differs) instead of the
  first result; it never applies twice. `ErrBusy` means retry with the
  same key once the turn ended; any other refusal is final and does not
  say whether the first write applied (thread-operations, "Retries",
  names the read per verb). A keyed `Branch` with `SummarizeAbandoned`
  is recognised before its summarizer runs, so a retry returns nil and
  keeps the first summary. A key names a write within (session, verb,
  Actor): the same key under another Actor is another write.
- **Why.** The row's dedupe key (and a message's turn id) derive from
  the session (namespace and id), the sender, the kind and the key;
  without a key the row key is random. The store keeps the key in the
  session's inbox for the session's life there (through every
  compaction); an export does not carry the inbox. After `Export`
  and `Import` a retry of an applied write is found in the records, whose
  ids derive from the key: `Send`, `Grant` and `Branch` return the first
  result, `Turn.Steer`, `Label`, `Pin`, `SetInfo`, `AddRecord` and
  `AddMessage` return nil, and none applies again (one of the last six that
  a build before 0.29 applied does). `Worker.Compact` plans again, and may
  compact what was added since. `Delegate` and `Fork` return the same
  id and create that child or fork in the new store when it holds none
  (thread-operations, "How long a key holds"). A fork has its own session id, so
  a key reused in a fork is a new write there. After an export and
  import (no inbox travels) a `Send` retry finds its turn in the records
  and settles from it. One consequence of the missing inbox: the body of
  a message that started a turn is not stored after an import, so the
  same key with a different message settles from the original turn
  instead of returning `ErrConflict`. A message `BusyReject` refused or
  `BusySteer` steered into another turn has no turn of its own, only the
  record that settled it: the inbox note naming its turn id
  (`message_turn_id`, ADR 0037) or the steer. A retry under the same key
  and policy reports that outcome (`ErrBusy` at `Wait`, or
  `TurnSteered`) and starts nothing, also after an import, and a wake
  drops a row for a turn id the records settled (refused as busy or as
  unreadable input, or steered) instead of starting it. Under
  `BusyReject` the same key is `ErrConflict`, also after an import, when
  the settling record holds another message or is not a busy refusal
  (the key was steered, or sent under another policy). A grant's id
  derives from its row; after an import a retried `Grant` offers its row
  again and the wake keeps it as evidence beside the grant the records
  hold: one grant.
- **Host.** Pass the client's request key (a UUID or ULID: 1 to 128
  bytes of `[A-Za-z0-9._:-]`) to every write a client may retry; `Grant`
  and `Delegate` require one. A retry under the same key reports what
  the original came to, so retry a message `BusyReject` refused under a
  new key.

### L19a. Solved for `Delegate`: a retried delegation is the same child

- **What happens.** `Session.Delegate` requires an `IdempotencyKey`, and
  the child's id comes from the parent and the key: a retry after a lost
  reply or a crash returns a Turn on the same child and starts nothing
  new.
- **Why.** The child's id is minted under the parent's secret from the
  key.
- **Host.** Delegate from code with `Session.Delegate` and a key the
  work already has (a job id).

### L20. Token deltas stay in the Worker's process

- **What happens.** A `Turn` handle reads the store, so `Wait`, `State`
  and `Events` work in any process (a change through another Storage is
  found by the session's Stat poll). `Events` rebuilds the turn's events
  from its records; the model's token deltas (text, reasoning,
  arguments) reach only the readers on the Storage whose Worker runs
  the model call (one joining mid-call gets the text and reasoning so
  far, then the rest). Every other reader, in another process or on
  another Storage, gets a model step's text whole, as one `TextDelta`
  once the step's answer is recorded, and no reasoning at all. The events
  of a `weft.Subagent`'s run, inside `weft.Nested`, are live in the same
  way: to the readers of that moment on that Storage, and to `Tap`; the
  journal holds only the call and its result. A sync
  subagent shows only its `RunFinish`, inside `weft.Nested`: not the
  child's `ToolApprovalRequested` or `ToolApprovalDecided` (the parent's
  `Wait`, `State` and `ToolApprovals` do report a subagent's approval).
- **Why.** Deltas are runtime data, not journal records: they live in
  the Storage's in-process hub, and no store pushes them across
  processes yet. The hub holds one copy of the text and reasoning of
  each model call in flight in the process, freed when the call
  returns. The journal holds each step's answer and each call's
  result, and the subagent's own records are in its child session's
  journal, with no place in the parent's order.
- **Host.** Stream `turn.Events(ctx, thread.After(lastSeq))` to a front
  end, `lastSeq` the last `Seq` above 0, and show text by the one
  client rule (a `StepStart` drops what was shown for its step); to
  stream tokens, read on the
  Storage whose Worker runs the session, or wake it in the front end's
  process right after `Send`; read a subagent's steps, its approvals
  included, from its child session (`ChildInfo.Turn`'s `Events`). To give a front end in another process the token deltas,
  forward them over the application's own bus: the front end announces
  the turn id `Send` returned, and the Worker's process ranges that
  turn's `Events` on its own Storage and publishes each event under the
  turn id (`ExampleTurn_Events_forward`). No hook tells the Worker's
  process that a turn started. Only the process that runs the model
  call yields live events: several worker processes each forwarding
  into one topic send the front end every recorded event once per
  forwarder and a `StepStart` from each, which by the client rule wipes
  the text shown; recorded events (`Seq` above 0) can be de-duplicated
  by `Seq`, live ones (`Seq` 0) cannot. So run one worker process,
  route a session's wakes to one process, or give each forwarder its
  own topic and follow the one that carries live events. A late
  subscriber does not catch up by reading `Events` in its own process
  (that read follows the turn to its end, recorded events only): it
  asks the worker process for a new `Events` read on its own topic,
  which yields the turn from its start, then the model call's text so
  far, then the rest live.

### L20a. A parked read polls the store

- **What happens.** `Turn.Wait`, `Turn.Events` and `Session.Watch`
  parked on a session poll it with one `Stat`, shared by every read of
  that session on the Storage: 100 ms after the read parks or after a
  change, the interval doubling to one second while nothing changes. At
  rest that is about one `Stat` per second per followed session, so
  1,000 parked streams on 1,000 sessions cost about 1,000 `Stat`s a
  second. The poll runs on every Storage, the Worker's included: there
  a write through the same Storage wakes the read at once, without
  waiting for the poll, but the poll still runs while the session
  rests (a turn awaiting approval). A `Turn.Wait` on a turn blocked on
  sync subagent calls follows each of their children too: one more key in
  the same shared poll per blocked child. Measured on SQLite (the L7
  machine, 2026-12-19, 5 windows of 5 s, `TestV5IdleCPU`): 1, 100 and
  1,000 parked `Turn.Wait`s on as many sessions cost 1, 100 and 999
  `Stat`s a second and 0.03 %, 1.2 % and 7.6 % of one core, with one
  goroutine per wait and none per session besides. An idle
  `Worker.Run` costs one `Due` a second and 0.03 % of one core, the
  same over 0 or 1,000 sessions at rest, and one goroutine.
- **Why.** The store interface has no change feed; a change made
  through another Storage is found only by reading.
- **Host.** Keep the number of parked reads in proportion to the
  sessions a person is looking at; a read on a session that will rest
  for long (awaiting approval) can stop and resume with `After`.

### L21. Every Worker of a session must serve the same definition

- **What happens.** A session's header records its definition's name
  (and `RequireSignedDecisions`); the rest of the definition's options
  (`ApprovalExpiry`, the `CompactionConfig`, subagent bindings) and the
  Storage's settings (`ApproverKeys`, `LeaseTTL`, `WithClock`) are not stored.
  Two processes that serve one name with different options wake it differently:
  one whose Storage has no `ApproverKeys` cannot verify signed decisions, and
  one with another `ApprovalExpiry` gives new requests another deadline. The
  quorum is not among them: it travels with the tool's definition
  (`weft.RequireApprovers`), like its approval rule (`ApprovalRule`,
  `RequireApproval`), and the
  agent's tools enter its `agent_rev`. A request already written keeps
  the quorum and deadline it was written with. A run keeps the
  instructions a prompt file gave it (`thread.Instructions`); a new run
  gets those of the process that starts it.
- **Why.** Options that are Go values cannot be journaled.
- **Host.** Build each definition in one place and serve the same one
  from every process, and open every process's Storage with the same
  settings. A fork runs under its origin's definition.
- **A child runs under the definition that resolves it.** A `Worker`
  wakes a child under the definition its header's agent name selects
  (a subagent's definition, `thread.Subagent`, runs under its own options,
  never its parent's, and without its own subagents). Give a subagent's
  definition the options its calls need. Only values cross: a child whose
  definition has a prompt gets those it declares from its parent's run, as
  they were when the call was made. A value sent to the parent later does
  not reach a child that exists; `Send` it to the child's session.

### L22. Delegations and a child's turn verbs only write

- **What happens.** `Session.Delegate`, a child turn's `Steer` and
  `Cancel`, and the answer to a child's approval record their rows;
  nothing runs until a `Worker` wakes the session.
- **Why.** A Worker owns every wake.
- **Host.** Run a `Worker` (`Run`, or `Due` and `Wake`). A child turn's
  `Wait` blocks until a Worker's wake runs it: with none, it returns
  only when its ctx ends.

## Child sessions

### L23. Children are depth 1, woken by a Worker

- **What happens.** A child session cannot start a child of its own
  (`thread.ErrSubagentDepth`: `Define` refuses a subagent whose definition
  has subagents, and `Session.Delegate` such a definition or a child
  session's handle; a child runs its definition without its subagents). A child
  is woken by a `Worker`, like any session. Erasing or deleting a child on its
  own (`Session.Erase`, `Session.Delete`) answers its parent through the
  parent's inbox, which makes the parent due on the store; a `Worker`'s `Run`
  wakes it at its next sweep, `Due` lists it. Until then a sync call that waits
  for the child stays open, and a child `MaxSubagents` deferred is not created.
  `Session.Children` reads the child gone (`ChildInfo.Gone`:
  `thread.ChildGoneErased`, `thread.ChildGoneNotFound`) at once, from
  the records.
  `Session.Children` reads every child the session ever started,
  finished ones included: one `Stat` per child, so its cost grows with
  a long-lived session's history. `Session.ToolApprovals` reads only
  the children that have not answered: one `List` and one `Stat` per
  such child. `Session.Status` counts what the session's own turn waits
  on: its own open approvals and those of its subagent calls' children
  that have not answered, never a delegation's (one more status read
  per such child).
- **Why.** Nested subagents are deferred (L31). The store has no
  per-parent index of children, so listing them reads each one.
- **Host.** Run a `Worker` over the store while children run. For a
  session with a long history of children, call `Children` when a
  person looks, not in a loop.

### L24. `MaxSubagents` bounds subagent calls only

- **What happens.** `thread.MaxSubagents(n)` bounds the subagent calls the
  parent's model starts (the parent's Worker judges them under the
  parent's lease). Delegations (`Session.Delegate`) neither count toward
  it nor wait for it. A subagent call waiting for a slot has no child
  session yet: `Session.Children` lists it `TurnQueued`, and the child
  turn's `State`, `Wait`, `Steer` and `Cancel` return `ErrNotFound`.
  Cancelling the parent's turn settles a waiting sync call; a waiting
  `Async` call cannot be canceled before it starts (L25).
  `MaxSubagents(0)` is no bound. A subagent holds a slot as long as it may
  still run: until its run has ended, also when no Worker runs it. None is
  held by a subagent that was never given its task and whose call is over, nor
  by one that is erased or cannot be read, although a newer weft may still
  run that one. The parent is woken by a subagent's answer. A slot that
  becomes free without one (the subagent's agent was removed before it
  reported, the subagent cannot be read) does not wake it, so a waiting call
  starts only when something else does. With the parent's turn open that is
  at the latest the deadline of one of its calls, the tool's `Timeout` or
  24 h, and a call that reaches its own deadline there ends without having
  started. For a waiting `Async` call of a session at rest it can be never.
- **Why.** `MaxSubagents` is the definition's and is not stored, so a
  process that delegates may not know it, and holding a delegation back
  in the parent's Worker would need the task stored in the parent. A
  handle on a child not created yet holds only the child's key and the
  turn id, both one-way digests of the parent and the call, and the
  child has no header naming its parent: reaching the parent from it
  would need the handle to carry the parent (two handles of one turn
  would then answer differently) or a scan of the namespace.
- **Host.** Bound delegations in the application (a job queue's own
  concurrency) before calling `Delegate`. When a call waits although no
  subagent runs, erase or delete the subagent that ended without an answer, or
  send the parent a message: either wakes it.

### L24b. An `Async` subagent call's or a delegation's end tells the parent's model nothing, unless `NotifyWhenDone`

- **What happens.** An `Async` subagent call returns its receipt at once.
  When its child ends, or a delegation's child ends, no new turn starts
  in the parent and the parent's model is not told. The answer is
  readable through `Session.Children` (`State`, `Result`) and by
  waiting on the child's turn.
- **Why.** A turn is started by a message someone sends; a child's
  answer is kept in the parent's journal, not sent as one.
- **Host.** To tell the model, `Send` the parent a message yourself
  (for example once `Wait` on the child's turn returns), or give the
  subagent `thread.ModelControls` so the model checks and reads its tasks
  itself (`<subagent>_status`, `<subagent>_result`); it is not woken when a
  task ends. Or give the subagent `thread.NotifyWhenDone()` (L25b): the
  model is told when the child ends. A delegation is never delivered:
  code holds its handle.

### L24a. A parent's tool middleware wraps the start of a subagent call

- **What happens.** A subagent call (`thread.Subagent`) passes the parent
  agent's tool middleware at least once, when its wake is about to create the
  child (after the call's intent is recorded and a slot is free). The
  middleware wraps the START of the call: it can refuse or answer the
  call; it does not see or change the child's answer. A layer's `next`
  returns `thread.CodeSubagentStarted` (`SUBAGENT_STARTED`), and what the layer returns after `next`
  is discarded (the call's result is the child's answer). A layer that
  answers the call itself leaves no child, and the call reads ended
  with that answer (`Session.Children`). A wake that dies after the
  middleware ran and before the child exists runs it again on the next
  wake, as a tool handler cut off before its result runs again.
- **Why.** A layer that spanned the child's life would hold a
  goroutine and the parent's lease for it; one run when the answer
  arrives would let a gate act after the child ran.
- **Host.** Put result handling in the child's definition. Keep tool
  middleware repeat-safe (logging, auditing, refusing), as for any
  tool.

### L25. Canceling a queued Async child that was not created yet is not built

- **What happens.** An `Async` subagent call held back by `MaxSubagents`
  returns its receipt at once; until the child session exists, its
  turn's `Cancel` and `Steer` return `ErrNotFound`, and the parent's
  turn has ended, so canceling it reaches nothing. The model's
  `<subagent>_cancel` and `<subagent>_steer` controls (`ModelControls`) read
  that the task has not started, and offer nothing.
- **Why.** There is no child turn to offer the cancel to yet, and no
  row of format 8 means "settle this queued call": reusing the cancel
  row for it would give an existing row a second meaning, which a fleet
  running mixed versions would read two ways.
- **Host.** Cancel the child's turn once the child exists (it is
  created when a slot frees); a model calls its cancel control then.

### L25a. A model steers a task at most once per model step

- **What happens.** `<subagent>_steer` (`ModelControls`) offers at most
  one steer per task per model step of the parent: a second steer call
  of the same step to the same task, with another message, offers
  nothing and reads "one message per step reaches a task; send the next
  at a later step". So a turn steers one task at most `MaxSteps` times.
- **Why.** The steer is keyed by the model step that made it, so a
  re-run after a crash offers the same row, and the child's inbox is
  bounded by the parent's steps, not by how many calls one answer holds.
- **Host.** Ask the model to put everything for a task in one message
  per step.

### L25b. Turns that `NotifyWhenDone` deliveries start are bounded in a row

- **What happens.** A delivery that finds the parent at rest starts a
  turn; there the model may call the subagent again, whose answer starts
  the next turn, with no person in between. `MaxSteps`, a usage limit
  and loop detection bound each turn, not the chain. The chain is bounded
  by `thread.MaxDeliveredTurns(n)` (default 8): counted from the turn
  starts, the turns deliveries started since the last turn a person's or
  code's input started (a `Send`, a follow-up, a child's task). A
  delivery that would start turn n+1 starts none: the answer is kept as
  its note with reason `child_undelivered`, the model is not told, and
  the answer stays readable through `<subagent>_result` and
  `Session.Children`. A delivery that steers an open turn does not
  count. Other delivery edges, each by design: a delivery steer at once
  followed by the turn's end by a guard (`MaxSteps`, a usage limit)
  leaves the notice in that ended turn, so the model reads it in the
  next turn's history; a session exported before a child's answer
  arrived never gets the notice in the copy (the inbox does not
  travel): read the answer with `<subagent>_result` or `Children`; a fork
  keeps the origin's reader level, 2 after a delivering call and 3 after
  a run that stored a prompt's text, even when its fork point is before
  the record that raised it (the store keeps one level per session); a
  delivery's turn start is applied in arrival order with a person's
  queued turns.
- **Why.** The count is derived from the records, so it needs no stored
  state and holds across processes, compactions and forks; a steer adds
  to a turn already bounded.
- **Host.** Raise `MaxDeliveredTurns` for a workflow that chains
  subagents on purpose; `Send` the session to start a new chain.

## Agents and budgets

### L26. Agents with `PrepareStep` are refused; model middleware is not checked

- **What happens.** `Define` and every wake refuse an agent that
  sets `PrepareStep` with `thread.ErrUnsupportedAgent`. Model middleware
  installed with `core.WrapModel` is allowed and runs after the request is
  hashed: a middleware that rewrites the request's tools or system text
  sends the model something other than what the model result's request
  hashes and `agent_rev` record. Nothing detects it.
- **Why.** `PrepareStep` can show the model tools the engine did not record
  or hash, and so could not dispatch. A model middleware can do
  the same, but the reference set (`mw.Retry`, `Fallback`, `Log`,
  `RepairJSON`, `Files`) only resends, observes, repairs the answer or
  opens a message's files, and a
  middleware cannot be told apart from those by its type.
- **Host.** A step of a session cannot have tools of its own. A
  `ToolSource` is read once per wake: every step of the wake shows and runs
  what it returned then, and a change counts from the next wake on. Else
  put what changes per step in what a tool returns, or use a different
  agent per session, and express changes of the instructions per run as values of
  a prompt file (`thread.Instructions`, `thread.Values`; [prompts.md](prompts.md)). Keep model middleware to resending and observing: do
  not add, remove or rewrite tools or system text in it.

### L27. `UsageLimit` counts a subagent only once it has answered

- **What happens.** An agent's `UsageLimit` bounds the usage of one turn:
  its own model steps, what its `weft.Subagent` calls spent, as in a run,
  and what its `thread.Subagent` calls reported. The second kind has a
  session, and only it is meant by "subagent" below. It reports with its
  answer what the run the call started there spent: model steps, `weft.Subagent`
  calls, summaries. The limit counts it from the next model step on, for a late or
  background answer too while the turn that made the call is open; once
  that turn has ended it counts for no turn. Not in the limit:
  - what a subagent spends before it answers (below);
  - the session's own summaries (`Usage(ctx)`'s `Summaries`). A subagent's
    summaries are in its report;
  - a session started with `Delegate`;
  - a subagent that answered under weft 0.28 or older, or whose answer such a
    worker recorded; one erased while it could not be read; the model call
    that was running when a subagent was erased.

  A subagent is given what is left. When its session is created, not when the
  call is made, it gets per kind (input, output) the limit minus what the
  turn that made the call has spent with its subagents that ended, whether or
  not their report has arrived. What a subagent spent that cannot be read
  before it reported is unknown and not counted. The subagent ends the
  run its parent started at the smaller of that and its own agent's limit,
  checked between its steps as any limit. With nothing left of a kind the
  subagent does not start: the call reads `USAGE_LIMIT: subagent "research" was
  not started: …`, a background call as its answer. A subagent that exists
  keeps what it was given, also after a crash. Subagents that run at the same
  time are each given the whole rest, so together they can pass the limit.
  The bound is: the limit, plus (subagents at once − 1) × the rest, plus one
  step each; and once more the rest if the parent works on beside
  background subagents. `thread.MaxSubagents(1)` leaves one at a time.

  `Usage(ctx)`'s `Turns` and the turn's `Result.Run.Usage` are without the
  subagents: those are in `Delegated`, so a turn can end with
  `ErrUsageLimit` while its own usage is below the limit. The error names
  the counted sum. Some of what a `weft.Subagent` spends is recorded nowhere in the
  session (its own run record in OpenTelemetry has it):
  - one that had not returned when its call reached its `Timeout`
    or the session's default deadline, as in a run. One that returned
    before, in the same call, is counted;
  - an attempt whose process died, or whose worker lost its lease or shut
    down before it recorded the result, also when the answer itself
    arrives later through the inbox;
  - one that a tool middleware ran before it let the sync call of a
    `thread.Subagent` through, when a later wake records the child's answer;
  - calls recorded by weft 0.27.0 or older.
- **Why.** A `weft.Subagent`'s spend is written on the call's result record.
  A tool's answer handed over through the inbox has no field for it. A
  `thread.Subagent` is a session of its own: its parent learns of it by its
  answer.
- **Host.** Set a `UsageLimit` and `MaxSteps` on the subagent's own agent:
  the parent's limit is checked only after the call. Set `MaxSubagents` when
  a limit must hold closely, and give child agents their own `UsageLimit`
  when each should get less than the rest; read the parent's
  `Usage(ctx)`'s `Delegated` for the total of all children. For a subagent
  that is erased or deleted it holds what the subagent reported, not later
  runs in its session. A `Delegate` child that is gone drops out of it:
  record its usage when it ends if the total must survive its deletion.

### L28. `OnRunEnd` and `Tap` run events fire per model step

- **What happens.** The engine makes each model step one core run, so an
  agent's `OnRunEnd`, and `Tap`'s `RunStart` and `RunFinish`, fire once per
  model step, not once per turn. `RunFinish.ToolApprovals` and the
  result's are empty there: the step's calls are judged after its run
  ended. A step with calls reads `StoppedBy` `calls_returned`.
- **Why.** The engine dispatches tools itself (core `ReturnCalls`); a core
  run ends at each step that has calls.
- **Host.** For per-turn hooks read the turn's outcome (`Turn.Wait`) or the
  `turn` end record; for the calls that wait for a person, `OnApproval`,
  `Session.ToolApprovals` or `Turn.Events`.

### L28a. A steer that arrives in the last step keeps the turn going

- **What happens.** A turn ends on a final text, a valid `Output` answer or
  a met `StopWhen`. A steer recorded after that step's answer and before the
  turn's end cancels the end: the model is asked again and shown the steer.
  With `Output` the turn then needs another valid answer or a final text,
  and `StopWhen` is asked again at the next step with calls. A run
  (`weft.Steering`) ends on an `Output` answer or a met `StopWhen` whatever
  was steered.
- **Why.** `Turn.Steer` returned nil, so the message must reach the model.
- **Host.** Do not steer a turn after its result matters; `Send` a new turn
  instead. A steer sent after the end returns `ErrTurnEnded`.

### L28b. A session does not keep the provider's stop word

- **What happens.** `StepRecord.RawStopReason` is empty in a session's
  result. A refusal with no text is an answered turn with an empty text.
- **Host.** Treat an empty answer as no answer. The model span and the
  request's telemetry carry the word.

## Observability

### L29. Records of an append just before a wake died are never emitted

- **What happens.** The OTel state-log records (`weft.thread.*`) are derived
  as a wake commits. If the process dies after a commit and before the
  emitter sends them, those records are lost; the next wake does not
  re-emit them.
- **Why.** The records are an index; the journal is the record.
- **Host.** Read the journal (`Watch`, `Entries`) for an exact history.

## Evals

What package `eval` does not do. The guide is [evals.md](evals.md).

### L32. An eval holds back the tools, and nothing else

- **What happens.** The model and its middleware, approval rules, a
  `ToolSource`, hooks (`Tap`, `OnRunEnd`) and your own fakes run for real. So
  does the listing of an MCP server's tools when the agent is defined.
- **Why.** They decide what the agent does, which is what is tested.
- **Host.** Run evals without production passwords.

### L33. `MaxTokens` is looked at between turns

- **What happens.** Turns that are being played are finished, so a run goes
  over `Suite.MaxTokens` by up to two of them, subagents included. A model that
  reports no usage is not limited at all; `Result.Why` says so.
- **Why.** Usage is known once a model call ended, and a turn cut in the
  middle cannot be judged.
- **Host.** Set `weft.UsageLimit` on the agent and on each subagent (L27).

### L34. `WEFT_MODEL_REQUESTS=deny` holds back only weft's model packages

- **What happens.** A model of your own still answers under `deny`, also as
  the fallback of one that was refused. So does an adapter given a client you
  built (`Client(c)`). An eval with such a model goes on.
- **Why.** The switch is read by the adapters of weft, for the clients they
  build. weft cannot see into another one.
- **Host.** Read the variable in your own model too, or give the job no key.

### L35. What a case cannot say

- **What happens.** A case cannot check the order of calls, name a tool that
  a `ToolSource` adds after the suite was read, look inside a
  `weft.Subagent` (it is answered as one tool), or play a crash, a restart
  or an approval that expires. It has no model that judges an answer.
- **Host.** Write a Go check (`Trial.Check`) for the order. Give the agent
  with `thread.Subagent` to see its calls. Test restarts and expiry with a scripted
  model ([testing-your-agent.md](testing-your-agent.md)).

## Removed features

Each was a format-7 feature with no format-8 counterpart.

### L30. Old storage options, list filters and the resume switch are gone

- **Storage open options** (salvaging a damaged file, fsync knobs, the
  per-process writer lock, the open logger): format-8 reads fail loudly on
  damage and every commit is a durable transaction. Restore a damaged
  session from a backup (with L1's check).
- **List filters** (title, metadata): `Storage.Sessions` takes a
  `SessionQuery` and pages by namespace and id only, and returns no
  total. A host that searches sessions keeps its own index, fed from
  `Watch` or from its own writes.
- **The decide-now-resume-later switch and the ready callback**: a decided
  wait resumes at the next wake. A host that wants to decide now and resume
  later holds back the wake (no `Run` serving the session, then
  `Worker.Wake` when ready).

## Deferred features

Each starts when its trigger happens; until then the format holds
nothing for it but the payload's `key_ref` and `blob` slots (no blob
store is built).

### L31. Deferred, with triggers

| Feature | What a host gets today | Starts when |
|---|---|---|
| Postgres store, cross-worker heartbeat (`Liveness()`), a host wake queue | SQLite and memory stores; a tool call has a fixed deadline (its timeout), and a person cannot approve its retry before the deadline passes | the weftbase Postgres store |
| Namespace journal, grants shared across sessions or forks | grants live in one session; a use-limited grant is revoked in a fork | a tenant needs one budget across sessions or forks |
| Durable `weft.Subagent` (a child session) | a Subagent call is one effect at its parent: after a crash its progress is lost (default class: `unknown`; Safe: re-run from the start); marking a Subagent Safe over tools that are not Safe is refused | a user cannot use `thread.Subagent` where a delegated run must survive a crash |
| Nested subagents (depth > 1) | L23 | a user needs a child session that delegates |
| Segments, snapshots, blobs | L7; the first read of a session in a process (or after its cache dropped it: `CacheIdleTTL`, `CacheBytes`; a session over the cache budget is never kept) folds the whole session, later wakes read only the new records; payloads inline (2 MiB cap) | a measured problem needs them |
| Setting `hold` (`on_change`), settle, the operator verbs, golden journals, the two-release write rule | weft writes only `adopt` (the planner honours a stored `hold`: it holds the turn while the worker's `agent_rev` differs); L2 | the format freeze |
| Restore fix | L1 | the first hosted backup and restore |
| Opt-in kill of a stale worker's host process | L4, L10 | someone asks for it |
| Signed per-assignment token helper for remote tool results | L13 | a host asks for it |
