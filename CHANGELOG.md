# Changelog

Notable changes to weft, newest first. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.0.0/); the project
is pre-1.0. A release is one tag for the framework, `vX.Y.Z`, plus
`core/vX.Y.Z` for the loop module (ADR 0027).

This repository starts at 0.29.0. The code before it, its releases and
their entries are not here.

## 0.29.2 — 2026-12-26

Bug fixes. Nothing to change in your code: no public name and no default
changed, and the stored format is the same.

### Fixed

**Compaction**

- **A summary works on Claude 4.6 and later.** The summary request mostly
  ended with the model's own answer, and those models refuse that with a 400,
  so `Worker.Compact`, automatic compaction and the one after a context
  overflow failed. The request now ends with a user message that asks for the
  summary, for every model. Tool calls and results in the summarized part are
  sent as text, because the request declares no tools and a vendor may refuse
  tool calls without them. Two user messages in a row are sent as one. A
  `Summarizer` of your own and the function of `SummarizeAbandoned` get the
  same input as before; their docs now say what a model call over it needs. A
  recorded exchange (`wefttest.Replay`) of a summary request has to be
  recorded again.
- **A stop stored while a compaction runs is applied before the model is
  asked.** After `Turn.Cancel`, `BusyInterrupt` or `BusyRollback` during an
  automatic compaction, or the one after a context overflow, the turn's own
  model call was still made, and a quick answer was recorded in the canceled
  turn. The turn now ends `canceled` once the compaction has ended. Price: one
  more read of the inbox after a compaction; a step without one reads as often
  as before.

**Models**

- openai: `Usage.CacheWriteTokens` is filled from the server's
  `prompt_tokens_details.cache_write_tokens` (OpenAI from GPT-5.6 on,
  OpenRouter, Kimi). It was dropped, so a cost computed from the usage was too
  low: cache writes cost more than other input. The count is a part of
  `InputTokens`, as before.

## 0.29.1 — 2026-12-25

Bug fixes, and less memory and time for long sessions, many waiting messages
and exports. Nothing to change in your code: no public name and no default
changed. The stored format is the same, sessions need no migration, and
Workers of 0.29.0 and 0.29.1 can run side by side.

### Fixed

**Stop and approvals**

- **No held back call starts once a stop is stored.** After `Turn.Cancel`,
  `BusyInterrupt` or `BusyRollback`, calls held back by `Sequential`,
  `Parallelism` or `MaxSubagents` still started one after another. They now
  end `canceled`. Calls that already run finish as before, and calls that
  start together still all start. Price: one more read of the inbox before
  each held back start and before a subagent starts; if that read fails, the
  call starts as in 0.29.0.
- An edit of an approval that makes the tool's own decoder panic no longer
  stops the session at every wake. It is refused like any edit the tool does
  not take, and the approval stays open.
- With `weft.Content(false)`, the log line of a refused edit has the error's
  length and code instead of its text, which could quote a value.
- An open run that gets its first prompt under `weft.Instructions` no longer
  fails, with its approved call not made, when the prompt declares a value the
  run's own message had set with another type. An earlier value of the right
  type is used, else the default.
- `Submit` with `WaitApplied` of a signed decision another sender submitted
  too returns how the first one fared, not always nil.
- An approval or a call folded into a step of an ended turn, which only an
  imported session can hold, no longer shows in the cached session when its
  append was refused.

**Workers**

- **A wake over many waiting inbox rows costs in line with their number.**
  Before, each row it took made it read and decode all the others again: 1,024
  waiting steers and `BusySteer` messages took about two minutes of CPU, now
  about 0.1 s. Records and their order are unchanged.
- A wake whose `WakeBudget` was used up by a slow claim no longer returns
  `ErrWakeBudgetTooSmall`, which told a queue host to give up a healthy
  session. It returns `again` and logs one warning, and `Run` rests the session
  for a second. The error now means that a step needs the whole budget or more,
  and it names the step also when that is a tool's `Reconcile`. A wake that
  only waits until a `Reconcile` may be asked again no longer returns it
  either.
- A session whose stored count of unread messages is too high no longer keeps
  a Worker busy for ever. Each wake does its work and ends with `ErrDamaged`.

**Stores**

- `journaltest`: `Suite` and `Kill` accept a store whose `InboxRow.Seq` has
  gaps. `Kill` refuses wrong seqs, and fails instead of hanging when it cannot
  read.

**Models and JSON**

- openai, anthropic, google: a stream cut by a proxy's HTML error page in the
  middle of an event, before a finish reason has arrived, now counts as a cut
  stream, so `mw.Retry` asks again if nothing was yielded yet. When it is
  unclear that a page cut the event, it does not.
- anthropic: extra top-level schema keywords of a tool are sent in a fixed
  order. The order changed from request to request, which could miss the
  provider's prompt cache.
- The zero values of `SessionInfo`, `ChildInfo`, `ToolApproval` and
  `UnknownCall`, which a failed read returns, encode to JSON. The empty key is
  left out.

### Performance

No record is written differently for it: the same steps store the same bytes.

- Turns in long sessions copy only the open turn, and build only the part of
  the conversation the model is shown.
- Opening, forking, exporting and importing a long session, and sessions with
  many compactions, trims or approvals, take much less memory and time.
- A run converts its tools once. Records, tool arguments and telemetry are
  built with fewer copies.
- `sqlitestore` lists a session's children by an index it already had.

### Documented

- What `Worker.Wake` returns when its lease ran out, and what `Import` does
  not find in an export.
- A tool handler that ignores a shutdown for longer than the lease TTL can run
  beside the next attempt of its call (limits L3, L5).
- SQLite: while another connection reads the file (a backup, a viewer),
  `Delete`, `Erase` and `Checkpoint` hold up every session of the process for
  up to 30 s. Give the call a short deadline and repeat it.
- A session reads a `ToolSource` once per wake, not once per step (limits
  L26).
- An answer to an approval is applied before waiting messages: a waiting "make
  it 40" does not stop an approval of 50 (limits L12e).

## 0.29.0 — 2026-12-24

Prompt files, evals, bug fixes, and signed approvals that hold what the approver saw (Sessions,
the first entries). The signature changed: **every decision signed by an older
weft must be signed again**, one that waits in a session's inbox too. Update
signers, the processes that submit and the Workers together. The journal
format is still 8 and stored sessions need no migration. But a session that
uses a prompt file, is part of an eval run, has a call closed by a person or is
a subagent's under a `UsageLimit` asks for a newer reader (`min_reader` 3 to 5),
and an older weft refuses it. A signed approval that was open when an older
weft forked the session can no longer be answered in the fork.

### How to update from 0.28

In this order:

1. **Say for every tool, subagent and MCP server if it needs approval**
   (`weft.NoApproval()`, `weft.RequireApproval()`, …). A program that does not
   say it does not start; "Changed" below has the details.
2. **Let waiting approvals finish before the update.** Three kinds cannot go on
   after it: an approval that needs several approvers and has only some of
   them, a signed call with `IdempotentByKey` that a stop cut off, and an
   approval that was open when 0.28 forked its session. Complete them
   first. Else cancel the turn afterwards (for the half-approved one a signed deny works
   too). A turn with such a cut-off call reads "running" until then, and one
   log line says why.
3. **Stop every old Worker.** One that still runs takes a decision signed with
   0.29 and cannot apply it. One that hangs in a tool call can still pay after
   a person answered `NotDone`, and the call then does not show it: 0.28 cannot
   write to that session any more.
4. **Start the new Workers.**
5. **Then sign with 0.29, and sign again what waits.** A click that waited
   during the update is not applied if it has an old signature, or says
   "always" for a tool without `weft.AllowAlways()`. The approval stays open,
   and the Worker logs a warning with the approval's id and the reason.

In a run that is open at the update, of an agent with `ModelControls` or
`NotifyWhenDone`, every call that the model chose and that was not recorded yet
is denied ("the tool list changed since the model chose this call"). It did not
run, and the model can make it again.

**Going back to 0.28.1** works for sessions as they are, with these exceptions.
A session with a prompt file, and a subagent started under a `UsageLimit`, wait
until 0.29 is back (`ErrSessionTooNew`); the subagent's caller waits with it. So
does a session in which a person closed a call (`UnknownCall.Done` or
`NotDone`), and a session of an eval run. A decision signed with 0.29 that was
not applied yet must be signed again.

### Fixed

#### MCP

- mcp: a call the server received is never reported as a plain failure
  because the session ended right after it. A server that answered with the
  code -32004, followed at once by the program's own `Close`, read as "not
  sent", and the model could do a payment again; it is `OUTCOME_UNKNOWN`
  now. A call on a session that was over before stays a plain failure. A
  call made in the same instant as `Close` is unknown too: the SDK does not
  say whether it was sent (ADR 0032, amendment of 2026-12-24). Before each
  call weft asks the session whether it is over with a
  `notifications/progress` that is never sent: a sending middleware on your
  SDK client sees it fail, so a tracing one shows it.

#### Adapters

- `google`: a stream that is cut inside an event, or a proxy's page in its
  place, is an error wrapping `io.ErrUnexpectedEOF`, which `mw.Retry`
  retries, as `openai` and `anthropic` do. It read as broken JSON, so the
  run failed at the first cut. An answer that arrived whole and is
  malformed, and the provider's own error, read as before.
- `openai`: `Params.MaxTokens` reaches z.ai, bigmodel.cn and DeepSeek as
  `max_tokens`, the only name their docs give. weft sent
  `max_completion_tokens`, which a server that does not know it may ignore,
  so an answer could run past the limit. OpenAI, Kimi and every other server
  get `max_completion_tokens` as before.

#### Sessions

- **Security.** A signed approval now holds the call: the tool, the
  arguments and the number of approvers. What weft promises from now on, for a call that needs signed
  approvals (`RequireSignedDecisions`, or more than one approver): whoever can
  write to the store but holds no approver key and no session secret cannot
  make a call run that the approvers did not see and sign: not another tool,
  not other arguments, not with fewer approvers. The Worker checks every
  signature again right before the call runs, also after a crash. For
  **unsigned** sessions there is no such promise: who can write to the store
  can write an approval. docs/limits.md L13 says what stays open.
- **Breaking.** The signature scheme is now 2 (`SignedDecision.Scheme`, in JSON
  `scheme`). A decision signed by an older weft fails with `ErrBadSignature`
  ("it was signed by another weft version: sign the approval again"); one that
  waits in the inbox is not applied, and the approval stays open. An older
  Worker does not apply a decision of scheme 2 either: stop the old Workers
  before anybody signs with 0.29, or submit the decision again afterwards.
- A signed decision is not lost any more when a Worker takes it that cannot
  verify it, because it does not have a new approver's key yet or runs an older
  weft. Before, the turn waited for ever: submitting or signing again returned
  no error and did nothing. Now `Submit` offers the same decision again, and
  the Worker logs a warning with the key id when it could not verify one. For a
  new approver key: update the Workers first, then the signer.
  The same holds when the Worker could not verify an approval counted before
  it: the last approver's decision can be submitted again.
- Code of yours that ends its goroutine in a wake (`runtime.Goexit`, a test's
  `FailNow`) no longer costs `Worker.Run` one of its `Concurrency` slots for
  ever. The wake counts as failed, the log names the session, and it is tried
  again. The other approvals of the wake still reach `OnApproval`.
- `GrantState.Inert` is true for an "always" of a signed session whose
  signature does not verify any more: such a grant decides nothing.
- **Breaking.** `ApproverKey.Sign` and `SignApproveAlways` need the approval as
  `Info` or `Result.ToolApprovals` returned it. An approval with only the ids
  is `ErrBadInput`. A service in between may parse and print it again, but must
  keep the arguments' values: a number above 2^53 does not survive JavaScript.
- **Breaking.** `RequireSignedDecisions` on the definition a Worker serves now
  counts for every session it serves, also one started before you added the
  option. An unsigned answer to such a session is not applied.
- **Breaking.** The number of approvers a tool asks for in the Worker's
  definition counts when it is higher than the stored one. An approval opened
  before you raised it cannot be approved any more: deny it, or cancel the turn.
- **Breaking.** "Always allow" works only for a tool that permits it, with the
  new option `weft.AllowAlways()`. Without it `ApproveAlways` and a signed
  approve-always fail with the new `thread.ErrAlwaysNotAllowed` (the approval
  stays open), and an allow `Grant` decides no call of the tool, **also one
  given before the update**: the call asks a person. Deny grants work as
  before. What to do: add `weft.AllowAlways()` to each tool that may run on a
  standing yes, beside `RequireApproval` or `ApprovalRule`; leave it out of
  tools that pay, send or delete. A call that a grant let run and that has not
  started at the update is denied; the model may call again. Approvals that
  wait during the update take
  `Approve`, not `ApproveAlways`. Update all Workers together: an older one
  still takes "always".
- **Breaking.** On a signed session, removing an approver's key now also ends
  the approvals it gave to calls that did not run yet, and an `ApproveAlways`
  is not carried into a fork: the fork asks a person again.
- A signature holds for one session, also when the session is deleted and
  another is created under the same id: a decision signed for the first does
  not count in the second. An import keeps its signed decisions.
- **Breaking.** An approval that was open when a session was forked is asked
  under the fork's own secret. In a fork made by an older weft such an approval
  can no longer be answered (`ErrDamaged`): cancel the turn, or fork again.
- An unsigned approve or edit of a call whose tool asks for more approvers since
  no longer crashes the wake. It is not applied (`ErrNotApplied`, with the
  reason); a deny or a cancel ends the call.
- **Privacy.** `Session.Erase` and `Session.Delete` end the work that still
  has the content in this process: the model calls, tools and compactions of
  the session and of its child sessions. They return when it has stopped, and
  nothing of the content goes to telemetry or a `Tap` after that. Before, a
  model call went on for up to half a lease, and its text went to your
  telemetry after the erasure was reported done. Work that ignores its cancel
  for 10 seconds is the new error `ErrStillRunning`: call again. A Worker in
  another process still notices up to half a lease later (docs/limits.md L15).
- `Turn.Steer`, `Label`, `Pin`, `SetInfo`, `AddRecord` and `AddMessage`,
  repeated with the same `IdempotencyKey` after `Export` and `Import`, are not
  applied a second time. The model saw such a steer twice. The same key with
  other content is `ErrConflict` there too. A write that an older weft applied
  before the export is still applied again.
- An answer to a waiting call (approve, edit, deny, resolve), a call found
  without a result after a crash, and a model answer whose calls were not
  recorded yet are checked against what was recorded. If the store was changed
  the wake fails with `ErrDamaged` and the call does not run. In an unsigned
  session this finds damage and simple changes, no more.
- A tool's answer after its deadline is applied also when the wake that
  ran the call failed before it recorded `unknown` (its lease was lost, the
  store was away). The session dropped such an answer without a word and
  kept `unknown`: a payment had landed and its receipt was lost. If the
  store does not confirm a late answer, a warning on `slog` names the
  session, the step and the tool.
- What a model has read of a session never changes when a tool or a subagent
  answers late. A call whose outcome was unknown shows the answer in its
  place only if no model call, summary or trim read the `unknown` before.
  Else the old result stays, and the answer follows as one user message
  that starts with `[weft] News about an earlier call whose outcome was
  unknown` and quotes the answer as data. Before, the old result was
  replaced: the provider's prompt cache was lost, the model was not told
  that anything changed, and after a summary the answer never reached it.
  The message starts no run and keeps none alive. Code (`Result`, `Wait`,
  `StopWhen`) reads the answer as the call's result, as before. A session
  that already holds such an answer looks different to its model once after
  the update, which costs its prompt cache once, and the signed thinking
  blocks after the changed place that a provider then refuses or drops. A
  session where weft 0.28 or before wrote another summary after the answer
  still never tells its model: that summary was made without it. While older and newer
  Workers serve the same session, each shows its own history: update them
  together. A late answer is no longer cut by the tool's result limit a
  second time after edited arguments.
- A session can hold a person's answer to a call whose outcome was unknown:
  "it was done" or "it was not done", with their words. It is final. If the
  tool answers later and does not agree, both answers stay, the model is told
  so in a message, and the same call is denied if the model chose it before
  it could know. "Not done" is taken only once the call can no longer be
  running, and never for a call a fork copied. The answer raises the
  session's `min_reader` to 5: an older weft refuses the session from then
  on (`ErrSessionTooNew`); a session without one stays open to it.
  docs/journal-format.md, "A person's answer". Telemetry has
  `weft.thread.call.resolve`.
- thread: a person closes a call whose outcome is unknown, in any process.
  `Session.UnknownCalls` lists them (`UnknownCall`: the tool, its arguments
  and payment key, when it started, the state, who answered; also those of
  subagents), and `Storage.UnknownCall(id)` gives the handle: `Done(ctx,
  result)` says it took effect, `NotDone(ctx, reason)` that it did not,
  both with `Actor` and `WaitApplied` as for an approval, and `Info` reads
  it. An applied answer is final (`ErrUnknownCallClosed`); of the answers
  that wait for the same wake, persons' and the tool's own, one that says
  the call took effect goes first. `NotDone` is
  refused before `UnknownCall.NotDoneFrom` (`ErrTooEarly`, `TooEarlyError`)
  and can lead to a new payment without a question: read
  docs/thread-operations.md §10 first. Also new: `ErrNotUnknown`,
  `ErrTookEffect`, `ErrCopied`.
- **Breaking.** A run's `UsageLimit` counts what its `thread.Subagent` calls
  spent, so a run can end now that did not before. Such a subagent reports the
  cost of the run the call started (model steps, `weft.Subagent` calls,
  summaries) with
  its answer, also a late or a background one, and the run that made the
  call ends with `ErrUsageLimit` at its next model step when the sum is over
  the limit. Before, a subagent could spend any amount beside a limit. A run
  that kept within its limit only because its subagents were not counted now
  ends: raise the limit where that is wanted. The session's own summaries are
  still not counted (docs/limits.md L27). `Usage`'s `Turns` and a run's own usage are as
  before.
- A subagent gets what is left of the `UsageLimit` of the run that calls it,
  taken when its session is created, also when it waited for a `MaxSubagents`
  slot; what a subagent that ended spent is gone also before its report
  arrives. It stops at the smaller of that and its own agent's limit. With
  nothing left it does not start, and the model reads `USAGE_LIMIT: subagent
  "…" was not started: …`. Subagents that run at the same time each get the
  whole rest, so together they can still pass the limit; docs/limits.md L27
  has the bound. A session of `Delegate` gets no limit. The subagent's session
  (header `ext.limit`) needs reader level 5: an older weft refuses it with
  `ErrSessionTooNew`; its parent's stays open. Update all Workers together.
- `Usage`'s `Delegated` keeps the cost of a subagent that is erased or
  deleted, as the subagent reported it; it dropped out before. It also counts
  the summaries of a child session, which no total held. A child of
  `Delegate` that is gone still drops out. The stored field is `child_usage`
  (docs/journal-format.md, "What a subagent spent"); it raises no
  `min_reader`. An older Worker does not write it: update all Workers
  together.
- An `Actor` that reads like weft's own (`WEFT:x`, ` weft:x`) or holds a
  control character is refused with `ErrBadInput`. Only the exact prefix
  `weft:` was.
- A subagent call that is canceled while its session runs no longer promises
  the model that the subagent's answer "replaces this": it says "if it still
  answers, you will be told".
- A session whose row in the store is older than its records (a restore put
  one table back) is `ErrDamaged` for `Export`, `Fork`, a wake and every
  read of its records. `Export` wrote the records up to the old row and
  returned nil: a backup that lost the rest. It now writes nothing.
- `Fork` of a session that is deleted and created again while it is copied
  fails with `ErrNotFound`. The copy could hold records of both.
- A wake that refuses a damaged session (`ErrDamaged`) gives its lease up.
  It kept it for a lease TTL: until then a second `Wake` returned nil, as if
  the work were done, and `Due` did not list the session. `Run` still wakes
  such a session once per lease TTL.
- SQLite: a process no longer starves beside another one that writes the
  same file without a pause. Its writes, lease renewals too, waited for
  seconds between commits of milliseconds, and a session could lose its
  lease. Beside one such process a renewal now waits 0.06 s in the median
  (0.9 s at worst, as measured). Update every process that shares the
  file: an older one leaves the others no gap.
- SQLite: a write that waits for the file ends when its `ctx` does. It
  waited up to 30 s.

### Documented

- docs/thread-operations.md section 2 says what processes that share a
  SQLite file can expect. It said "any number".

### Added

#### Core

- Telemetry: a run whose instructions were rendered from a prompt file
  carries `weft.prompt.name` and `weft.prompt.version_id` on its
  `invoke_agent` span and its `run_start` record, and no hash of the
  rendered text: the text holds personal values, and a plain hash of it
  lets a reader test guesses for one. An id stands in its place in
  `weft.instructions.hash`, `weft.system.hash`, `weft.override.hash` and
  the records' `system_hash`, whose form stays the same
  (`docs/record-contract.md` §4, "Hashes"). A host asks for it with
  `seam.PromptInstructions`; every other run's telemetry is unchanged.

- `weft.AllowAlways()`, a tool option and `CallPolicy` (so also for
  `thread.ToolPolicy` and `mcp.Policy`): a person may answer "always" and allow
  grants count. It panics on a tool that never asks for approval or needs more
  than one approver. The manifest shows it as `allow_always`.
  `ToolApproval.AllowAlways` and `ToolApprovalRequested.AllowAlways` (JSON
  `allow_always`) tell a screen if it can show an "always" button.

- core/seam: `WithDeny` carries a host's standing refusals into the runs and
  calls that a served call starts. `weft/thread` passed a session's deny
  grants there under an unnamed context key; nothing else changes.

#### Prompt files

- prompt: a new package reads an agent's instructions from a Markdown file
  with declared values. `prompt.Load` and `prompt.Parse` check the whole
  file and name the file, the line and the reason: an undeclared name, a
  wrong default, a comparison of two types, a loop, a function or a model
  setting is refused before anything runs. `Prompt.Render` puts the values
  in exactly as they are, refuses a missing, unknown or wrongly typed one,
  and never prints a value in an error. `Prompt.Version` is an id of the
  text and the declared values (`p1:…`), the same for the same content.
  `Prompt.Values` lists the declarations and `Value.Check` looks at one
  value. Pass the text on with `weft.Instructions`. `docs/prompts.md` is
  the guide.
- thread: `thread.Instructions(p)` makes the instructions of a
  definition's sessions from a prompt file, and `thread.Values` sets its
  values with a message. The values stay set, so the next message sends
  only what changes. The text is made once, when a run starts, and stored
  with it: a deploy in the middle of a run changes nothing for that run,
  and the next one gets the new file. `Result` has the `PromptName`,
  the `PromptVersion` and the `Values` of a run (the JSON of a `Result`
  leaves the values out); `Entry` has the first two. A program without a
  prompt logs the names of values it was sent and does not use.
- thread: a subagent whose definition has a prompt gets the values it
  declares, by name, from the run that calls it, recorded with the call; so
  does the child of `Session.Delegate`, from the session's newest run. A
  value of a type the subagent's prompt does not take counts as not set.
  `Define` refuses a subagent that requires a value its parent's prompt does
  not declare; `Delegate` returns `ErrPrompt`, with `ErrBadInput`, for a
  required value the session has not, and creates nothing.
- thread: `ErrPrompt` is a run whose text could not be made (a required
  value is missing): it ends failed before any model call, with a Warn log
  line, and its `Result` and its end record name the prompt and the
  version. `Send` returns
  it, with `ErrBadInput`, for values it can tell are wrong, and stores
  nothing. No head or hash, and no error or log line of weft's own, holds
  a value or gives one away; a provider's error may quote the text, also
  with content off.

#### Sessions

- Telemetry: the end of a session's run is a record,
  `weft.thread.turn.end`: the run, its state in the words of
  `thread.TurnState`, the end reason and the cause codes, no content and
  no error text. Before, a run that stopped at a limit looked in the
  traces as if it hung. A run canceled before it started has one too; a
  wait for an approval has none. It is sent once, after the end is
  stored, and is lost if the process dies in between (docs/limits.md L29,
  `docs/record-contract.md` §4).

#### Evals

New package `eval`: test what your agent does, with your real model and
without running a tool. The guide is `docs/evals.md`, the example to copy
`examples/evals` (a refund agent with 21 cases), the decision ADR 0041.

- A case is a JSON file, `evals/<suite>/<case>.json`: the messages, what the
  tools answer, a person's decisions, and what must have happened.
- `eval.Test` in a plain `go test` calls no model. It checks the files and
  reports every mistake at once with file, line, field and reason: an unknown
  field, a tool or an argument the agent does not have, a value the prompt
  does not take, a check that could never hold.
- With `WEFT_EVAL=live` it plays each case three times (`Suite.Repeats`), two
  trials at a time. The case file or a Go fake (`Trial.Fake`) answers each
  call. `Suite.MaxTokens` is required. The test is red when a `must` case
  failed, when fewer trials passed than `Suite.PassRate` asks, or when a trial
  could not be judged. `eval.Run` does the same for a program, and always
  plays.
- A Go check (`Trial.Check`) reads what the agent did in the trial's own
  session (`Trial.Session`).
- The result names each prompt that ran and its version, subagents' included. A
  run with two versions of one prompt is `incomplete`.
- With `WEFT_EVAL_OUT=<folder>` a run writes its `eval.Result` as
  `<suite>.result.json`, whole or not at all, and the session of each failed
  trial, which `Storage.Import` reads.
- `Result.Verdict` is `VerdictPass`, `VerdictFail`, `VerdictIncomplete` or
  `VerdictNoLimit`, and `TrialResult.State` is `TrialPassed`, `TrialFailed`,
  `TrialBroken` or `TrialNotPlayed`.
- `Result.Why` says when a model reported no tokens, so that
  `Suite.MaxTokens` could not limit it. The verdict stays.

#### Files

- mw: `mw.Files(open)` opens the files of a request at every model call. A
  message holds a reference to your own storage (`s3://bucket/a.jpg`), and
  `open` turns it into a fresh signed link or the bytes, so a session that
  waits two days no longer sends a dead link. The transcript, the journal
  and the request record keep the reference. The link reaches the provider
  alone: weft cuts it, and a signature quoted without it, out of errors,
  log lines, attempt spans and recorded wire bodies. A link the model itself
  repeats in its answer is stored like the rest of the answer. A file that cannot be
  opened fails the call with an error that names the message and the media
  type. Erasing a session does not delete the file, and your app checks who
  may read it (docs/limits.md L18c).

#### Moving to prompt files

- From `weft.Instructions("…")` in a session: put the string into
  `prompts/support.md`, load it with `prompt.Load`, remove
  `weft.Instructions` and pass `thread.Instructions(p)` to `Define`. Give
  each value a default at first: your sessions have none set.
- Update every worker, and every process that opens the store, before the
  first prompt. An older weft refuses a session once a run in it used a
  prompt (`ErrSessionTooNew`), and an older worker that takes a message
  first ignores its values and runs under its own instructions.
- `PrepareStep` stays refused in sessions (docs/limits.md L26). For
  instructions that change per run, use values.
- The steps: `docs/prompts.md`, "Move an existing agent to a prompt file".

### Changed

- **Breaking.** Every tool says if it needs approval, or the program does not
  start. A tool without an approval option ran without asking anybody, so one
  forgotten line was enough for a payment nobody saw. `weft.New` now panics on
  such tools and names them all; `thread.Define` (subagents) and `mcp.Tools`
  return an error, `mcp.AddTools` panics, and a tool that a `ToolSource` or
  `PrepareStep` brings fails the run with the new `weft.ErrNoApprovalChoice`.
  In a session such a tool fails the wake: the turn stays open, and the Worker
  tries again until a program with the choice is deployed.
  The manifest shows `no_approval`, so manifest hashes change. Stored sessions
  do not change; open ones go on.
  To move: add `weft.NoApproval()` to each tool and `weft.Subagent` that may
  run without asking, `mcp.Policy(weft.NoApproval())` to such an `mcp.Tools`,
  and `thread.ToolPolicy(weft.NoApproval())` to such a subagent. Give each tool
  that pays, sends or deletes `weft.RequireApproval()` or `weft.ApprovalRule`.
- **Breaking.** thread: helper is subagent now. One idea had several names. A
  subagent is an agent you give to another agent; a child session is one run
  of it with its own history. Nothing else changes, and stored sessions go on.

  | 0.28 | 0.29 |
  |---|---|
  | `thread.Helper` | `thread.Subagent` |
  | `thread.HelperOption` | `thread.SubagentOption` |
  | `thread.ErrHelperDepth` | `thread.ErrSubagentDepth` |
  | `thread.MaxChildren` | `thread.MaxSubagents` |
  | `ChildInfo.Helper`, JSON `helper` | `ChildInfo.Subagent`, JSON `subagent` |
  | record `weft.thread.helper.call` | `weft.thread.subagent.call` |
  | record `weft.thread.helper.result` | `weft.thread.subagent.result` |
  | the model reads `[weft] Helper "x" (session …)`, and "helper" in the controls' `id` field | `[weft] Subagent "x" (session …)`, and "subagent" |

  `weft.Subagent` is as before: it runs inside the call and keeps no session.
  `thread.Subagent` runs as a child session, survives a crash and can wait for
  a person. Change dashboards and queries that name the two records; records
  already exported keep the old names. The messages of errors and evals say
  "subagent".
  Stored notices keep their words. A control's call (`research_result`) that
  had started when you update is not run again: it reads `unknown`, and the
  model can call it again (docs/thread-operations.md section 9).
- The root module requires `go.yaml.in/yaml/v4` v4.0.0 directly, for the
  header of a prompt file. It was an indirect dependency at v4.0.0-rc.2.
  `core` does not have it.
