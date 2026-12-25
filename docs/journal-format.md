# Journal format 8: the stored bytes

What a format-8 session journal holds, byte for byte, stated so that a
store implementer or a reader of an export can work without the engine's
source. The decisions and their reasons are in
[ADR 0034](adr/0034-journal-format-8.md), the format's decision record;
the hard limits a host meets are in
[limits.md](limits.md); what happens to one call, in order, is in
[life-of-a-call.md](life-of-a-call.md).

**The code is the authority.** Every field name below is the JSON name of
a Go struct field in package `github.com/weftbase/weft/journal`
(`types.go`, `head.go`, `store.go`) or of a payload struct in the engine
(`internal/engine`). Where this page and the code disagree, the code is
right and this page is a bug.

The format is not frozen. Until the format freeze a weft
release may change these bytes, and the CHANGELOG says so. weft never
migrates an older format: a format-7 (weft 0.25) session is refused with
a typed error and its open work is finished on 0.25.

Contents: [layers](#1-four-layers) · [header](#2-the-header) ·
[envelope](#3-the-envelope) · [kinds, phases and heads](#4-kinds-phases-and-heads) ·
[payloads](#5-payloads) · [ids and keys](#6-ids-and-keys) ·
[canonical JSON](#7-canonical-json) · [hashes and the chain](#8-hashes-and-the-chain) ·
[caps](#9-caps) · [the inbox](#10-the-inbox) · [the lease](#11-the-lease) ·
[the decision MAC](#12-the-decision-mac) · [the store](#13-the-store) ·
[the export form](#14-the-export-form) · [errors](#15-errors)

## 1. Four layers

A session is one **header** and a dense sequence of **records**, plus an
unfenced **inbox** beside them (§10). A record has three layers:

| Layer | Who reads it | Survives erasure | In the chain |
|---|---|---|---|
| Envelope (`journal.Record`'s plain fields) | the store | yes | yes |
| Head (`Record.Head`, a JSON object) | the engine; the store keeps it as bytes | yes | yes (it is inside the envelope bytes) |
| Payload (`Record.Payload`, a `PayloadRef`) | the engine only | no: erasure drops its bytes | no |

The head holds plain facts with no content: ids, keys, classes, states,
counts, durations. Content (messages, tool arguments and results, reasons,
summaries) is payload. A store parses the envelope and nothing else.

## 2. The header

`journal.Header`, stored once by `Session.Start` (or `Import`) and never changed.
Every field is optional on the wire; a zero value is omitted.

| Field | Meaning |
|---|---|
| `format` | `8`. A reader refuses any other value with `*FormatError`. A header with no `format` key (a weft 0.25 thread header) reads as `Got: 0`. |
| `id` | The session id, chosen by the caller or minted by `thread.NewSessionID`. 1–128 bytes of `[A-Za-z0-9._:-]`, first byte alphanumeric. Stored and logged in the clear: no personal data. |
| `gen` | Random per create; an import keeps the exported value. Not a fence (the lease token carries the store's own nonce). |
| `namespace` | A label weft never interprets. The session key is `(namespace, id)`. Empty is legal. Same charset as `id`, at most 128 bytes. |
| `key_ref` | Names the session's key material (the salt). Required. The salt itself is never stored; the host resolves `key_ref` (`thread.Keys`). |
| `id_scheme` | `"i1"`: the id grammar of §6. |
| `lineage` | `{parent_session, parent_step, root_session}` on a child session the engine created for a child call (depth 1). |
| `fork_of` | `{session, seq, id, hash}` on a fork: the origin, the fork point's seq and record id, and the `h1` hash of the origin's stored envelope at that seq. After its copies a fork writes only `unknown` results (calls the origin started) and `grant_revoked` records (use-limited grants, later origin revocations), its own info records, and copies of the origin's later `resolved_conflict` notes about the calls it holds as `not_done` (at the fork point's `epoch` and `at`). Its records read no clock: an open wait is copied open even past its deadline, and the fork's first wake expires it on the store's clock (the fork's header records its own creation time, `ext.created_at`). |
| `flags` | Rules that only tighten. Today: `require_signed: "true"`. |
| `ext` | Additive fields, each value canonical JSON, inside the hash. Every header weft writes (`Session.Start`, a fork, a child session) carries `agent` and `key_check`, `created_at` unless the writer's clock read the zero time, and `created_by` when the creating call names an actor or the session is a subagent call's child, below; a session of a test run carries `eval` too. A header key outside `ext` that a build does not know is refused; an `ext` member a build does not know is kept, canonical and hashed, and not read: `created_at` and `created_by` were added this way in weft 0.27 without a format or `min_reader` change. An `ext` key that drives behaviour (`agent`, `key_check`, `eval`) is refused when missing or malformed (each row below says how); an informational one (`created_at`, `created_by`) that is missing or malformed reads as not set. |
| `ext.agent` | The name of the agent the session runs, a JSON string: 1–64 bytes of `[A-Za-z0-9._:-]`, first byte alphanumeric (`journal.ValidAgentName`). `Session.Start` writes the definition's name (`thread.Define` refuses an invalid one with `journal.ErrBadID`); a child records the definition its host resolves it by (the subagent's, or `Session.Delegate`'s); a fork records its origin's. A header without it (or whose value is not a string) is damaged: `Session.Start` and `Worker.Wake` refuse it with `ErrDamaged`, and a fork of it fails with `ErrBadFork` and `ErrDamaged`. |
| `ext.key_check` | `"m1:"` + hex of HMAC-SHA256(salt, `"weft.key_check.v1"` 0x00 `key_ref`): the session's own salt over its own `key_ref`. A top-level session's salt is what the host resolves for its `key_ref`; a child's is derived, never resolved (§6, "Child salt"). It lets a reader holding key material tell whether it is the material the session was written under: `Session.Start`, `Session.Fork` and every wake check it and refuse a mismatch (`thread.ErrKeyMismatch`); a header without one is damaged. |
| `ext.created_at` | When the session was created: a JSON string in the one timestamp form records use for `at`, RFC 3339 UTC with exactly three fraction digits (`"2026-11-11T09:00:00.123Z"`), truncated below the millisecond, so an instant has exactly one encoding. Written once, by the header's writer, on the clock it reads: `Session.Start` (the Storage's clock, `thread.WithClock`: the store's for Memory and SQLite), a fork (its own creation, not its origin's), a child session (the clock of the wake or the `Session.Delegate` that creates it). An import keeps the exported header as it is, so the source's time. Informational: no rule orders or expires anything by it. A writer whose clock reads the zero time writes no key: an absent key is the one stored form of "not set". A header without it (every session created before weft 0.27) or with a value in any other form is whole: `SessionInfo.CreatedAt` reads the zero time. A reader that does not know the key ignores it, as it ignores any `ext` member it does not know (the canonical vector `header_ext` pins this; `header_created_at` pins the key's bytes). |
| `ext.created_by` | Who created the session: a JSON string, an actor id in the form a record's `actor.id` takes (valid UTF-8). Written once, with the header, by the creating call: a named actor writes that actor (`Session.Start`, `Session.Fork` and `Session.Delegate`: the `thread.Actor` the call named, else the one the Storage's `Actor` option named); a subagent call's child always writes `"weft:"` + the parent's session id (the parent's reserved sender), whatever the actor; otherwise (no actor named: the unnamed default) no key is written, so such a session has the header bytes a build before 0.27 wrote. A Start that attaches to an existing session and a keyed Fork retried with another actor write nothing; an import keeps the exported header. Informational: no rule authorizes or orders anything by it; a header without it (every session created before weft 0.27) or with a value that is not a string reads as `""` (`SessionInfo.CreatedBy`). Like a record's actor it is envelope-class data and survives erasure (the header is hashed and never rewritten): write an opaque id, not a name or an address. A reader that does not know the key ignores it (`header_created_by` pins the key's bytes). |
| `ext.eval` | Marks a session of a test run (since weft 0.29): `{"case":…,"replay":…,"run":…,"suite":…,"trial":…}`, five JSON strings of 1–1024 bytes, no other member. `trial` counts from `"1"`; `replay` is `"0"`, or `"1"` or `"2"` when a broken trial is played again. Written once, with the header; a child session and a fork copy the member as it is. An app cannot set it. The tools of such a session must not run, so a Worker refuses it (`ErrNotServable`) before it claims the lease, whatever the value is; only the Worker of a test run wakes it, and that one refuses a session without the key, and (`ErrDamaged`) one whose value has another form. The session has reader level 4 from its creation (§4), so an older weft refuses it too. A session of no test run has no such key and the same bytes as before. The header survives erasure: never put a customer's name in a mark. |
| `ext.limit` | What the child session of a subagent call may spend in the run its parent started (since weft 0.29): `{"input":…,"output":…}`, whole numbers of at least 1, tokens. A kind that is missing has no limit; with no kind limited the member is absent. It is what the turn that made the call had left of its `UsageLimit` when the child was created: per kind, the limit minus what `UsageLimit` counts (§4, "What a subagent spent") and minus what that turn's subagents that ended and whose report is not in the records yet spent, read from their journals. With nothing left of a kind no child is created, and the call reads an `error` that starts `USAGE_LIMIT:` (as its result, or, after an `Async` call's receipt, as its child's answer): 0 is never written. The child ends that run at the smaller of this and its own agent's limit; later runs there do not look at it. Written once, with the header: a repeat of the creation finds the session and changes nothing. A fork does not copy it, and a session delegated by code has none. 0, a negative number, another member, an empty object or another type is damage. |

Restore counters and the session status live beside the header in the
store, never in it: the header's bytes anchor the chain.

## 3. The envelope

`journal.Record`. The store sets `seq`, `epoch`, `at`, `prev` and `end`;
the writer sets the rest.

| Field | Set by | Meaning |
|---|---|---|
| `seq` | store | Dense from 1 per session, never restarts, assigned inside the append transaction. |
| `epoch` | store | The epoch of the lease the append was made under (an erasure: `ErasureEpoch`). |
| `id` | writer | Unique per session (§6). |
| `at` | store | The store's clock at commit, millisecond precision. Every record of one append shares it. Head durations count from it. |
| `actor` | writer | `{kind, id}`, who caused the record (an approver, a grantor, an operator; since weft 0.27 also the sender of a message, steer or cancel on the `turn` start or `queued` record, the `steer`, the `cancel`, and the `inbox` note of any command row (a message, steer, cancel, decision, grant, revocation, branch, label, info, custom record or message, pin or compaction, and since 0.29 a person's answer to an `unknown` call) that applied to nothing, refused or dropped (the note of a tool answer or of a row of an unknown kind carries none); a child session's are its parent, the reserved sender `weft:` and the parent's id). The host's verified sender, not authenticated by weft: only a signed decision is. Missing means unknown. |
| `kind` | writer | Open set (§4). |
| `v` | writer | Version of the kind. |
| `flags` | writer | Bit 0 is **critical**: a reader that does not know the kind or the version must fail rather than skip the record. Only a reader of the records sees the flag: a writer that raises no `min_reader` for such a record leaves the header and `Stat` unchanged, so a verb that reads only those (thread's `Start`, `Send`, `Sessions`) accepts the session until something reads its records. |
| `step` | writer | The stored step id, or empty. |
| `phase` | writer | Open set, grammar `[a-z0-9_-]*`. |
| `rev` | writer | Argument revision of the step (an edit increments it). Part of the idempotency key. |
| `attempt` | writer | Retry counter of the step. Fences late results; not part of the key. |
| `prev` | store | `h1:` hash of the previous record's stored envelope bytes, or of the stored header for seq 1. |
| `commit` | writer | `m1:` keyed hash of the payload bytes as written. |
| `end` | store | `true` on the last record of every append (and on an erasure record), on no other. A fork point is a record carrying it. |
| `head` | writer | A JSON object, canonical, at most 64 KiB (§4). |
| `ext` | writer | Additive fields, inside the canonical form. |
| `payload` | writer | Outside the envelope bytes and outside the chain: `{state, codec, key_ref, size, inline, blob}`. `state` is `present` or `erased`, `codec` is `json`. `key_ref` and `blob` are reserved slots (no blob store is built). |

## 4. Kinds, phases and heads

All head fields are optional (a missing field reads as the stated zero
value). Head times are durations in milliseconds from the record's `at`;
the only absolute time in a head is a decision's `not_after`, because an
outside party signs it.

| Kind / phase | Critical | Step | Head (`journal.*Head`) |
|---|---|---|---|
| `turn` / `start` | yes | — | `TurnStartHead`: `turn_id` (minted at ingress from the message row's digest, unique per session; §10), `input_id`, `loop_proto`, `agent_rev`, `build` (weft's `version.Version` for `thread`), `on_change` (`adopt` or `hold`; missing means `adopt`), `prompt` (since weft 0.29: `{name, version}` of the prompt the turn's instructions were made from; the payload then stores the text, §5; the append that writes it raises `min_reader` to 3, below; missing: the turn runs under the program's instructions) |
| `turn` / `queued` | yes | — | the start head with only `turn_id` and `input_id`: a message consumed while a turn was open. The turn start with the same `input_id` closes it. |
| `turn` / `end` | yes | — | `TurnEndHead`: `turn_id`, `reason` (open set; empty: the model answered; `canceled`, `model_error`, `max_steps`, `usage_limit`, `loop_detected`, `model_retries_exceeded`, `restart_limit`), `causes` (beside `model_error` only, since 0.28.0: the named errors the failure matched, as a list of fixed codes, below; omitted when it matched none), `prompt` (`{name, version}`, with the cause `prompt` only, since 0.29.0: the prompt the run's text could not be made from) |
| `turn` / `adopt` | yes | — | `TurnAdoptHead`: `turn_id`, `from` and `to` stamps, `cause` (`deploy` when the stamps' `build` differs, `config` when only the agent changed; `operator`, `rollback`), `checks` (each open step: `step`, `rev`, `result` such as `ok`, `tool_missing`, `schema_changed`, `class_changed`, `reason`), `prompt` (since weft 0.29, as a start's: the turn began without a stored text and gets one here, §5) |
| `model` / `intent` | no | model step | no head fields; the payload is `{}`. Record id `{step}/intent/0/1`, attempt 1. Written alone, in its own append, before each model call, and before the automatic compaction the step may need first; the step's `model` / `result` follows under the same step id when the answer is recorded. A reader that does not know it skips it. Model intents since the open turn's last model result are one call and its restarts, less one for each `overflow` compaction since (the overflow re-ask is not a restart): past `thread.MaxRestarts` (default 5) the turn ends `restart_limit` before the model is asked again. |
| `model` / `result` | yes | model step | `ModelResultHead`: `provider`, `api`, `model`, `usage` (`input`, `output`, `cache_read`, `cache_write`, `reasoning`), `req` (`sys`, `tools`, `cfg`: tagged hashes of what the step was shown). A model that answered nothing is recorded with a message with no content, which the model is not shown again. A `max_tokens` answer with tool calls is followed, in the same append, by an intent and an `error` result for each call: none of them runs. A call's arguments that are not JSON are held as a JSON string of the text, empty ones as `{}`. |
| `tool` / `intent` | yes | tool step | `ToolIntentHead`: `key`, `key_scheme` (`k1`; a key never expires), `class` (`never`, `safe`, `keyed`; missing means `never`), `schema` (`h1:` hash of the input schema), `holder` (the assignment id), `ttl_ms` (the call's deadline from the record's `at`: its own timeout, plus the time the calls dispatched ahead of it under Parallelism and Sequential may take, each taking its whole timeout; required and above 0, a tool intent without one is refused with `ErrBadRecord`), `authz` (`[{journal, seq}]`: the decisions or grants that allowed it), `origin` (on a fork's copy), `n`. A `started` record names every tool intent's attempt before its handler starts. |
| `tool` / `result` | yes | tool step | `ToolResultHead`: `status` (`ok`, `error`, `unknown`, `denied`, `canceled`, `input_required`; open set), `late` (answers an older attempt: stored, never applied; or the current one that read `unknown`: applied), `input_id` (the answer came through the inbox), `resolved` (a person's answer to a call that read `unknown`: `done` or `not_done`, since weft 0.29; §4, "A person's answer"; the append that writes it raises `min_reader` to 5), `usage` (as a model result's: what the child runs the attempt started, `core.Subagent`, had spent when it was recorded, the runs under them included; omitted when nothing is known to be spent, and never a child session's; written since 0.28.0), `child_usage` (on a `child` result only, in the form of `usage`: what the child session reported it spent, since weft 0.29; §4, "What a subagent spent") |
| `child` / `intent` | yes | tool step | `ChildIntentHead`: `child_session` (stored, never recomputed), `key`, `authz`, `deadline_ms` (required, at most the open-turn cap), `async`, `deliver` (beside `async` only: the parent delivers the child's answer to its model, below; the append that writes it raises `min_reader` to 2, §4), `origin` |
| `child` / `result` | yes | tool step | `ToolResultHead`, as a tool result |
| `wait` (no phase) | yes | tool step | `WaitHead`: `wait_id` (one per request), `deadline_ms` (required, at most the open-turn cap), `step` and `rev` (must equal the envelope's), `commitment` (`m1:` over the request), `class` and `schema` of the parked tool, `quorum` (the parked tool's, `core.RequireApprovers`, at most `core.MaxApprovals`, 64; missing means 1), `source` (`approval`, `park_source`; `middleware` on records written before 0.27 only), `always` (the tool allows a standing approval, `core.AllowAlways`; missing means it does not; never beside a `quorum` above 1; the worker asks its own tool besides; since 0.29, raises no `min_reader`) |
| `decision` (no phase) | if it decides | tool step | `DecisionHead`: `wait_id`, `commitment`, `outcome` (`approve`, `deny`, `edit`, `resolve`, `resolve_error`, `expired`; open set), `via`, `not_after`, `sig` (`{alg, key_id, value}`), `input_id`, `always`. A non-critical decision is evidence (a redelivery, an unsigned decision on a `require_signed` session, a declined or failed chain step) and is never applied. |
| `decision` / `approved` | yes | tool step | as `decision`: under push only, an approval written before its intent because the call did not fit the time left; a later invocation writes the intent and names it in `authz`. |
| `steer` | yes | — | `SteerHead`: `turn_id` (the open or queued turn it steers), `input_id`, `message_turn_id` (for a message the `BusySteer` policy steered into `turn_id`: the turn id minted for the message, from the row's head, so the message's own id finds what became of it; omitted for a steer row). The steer text is the payload. |
| `cancel` | yes | — | `CancelHead`: `turn_id`, `input_id`, `drop` (the cancel dropped a turn not started yet from the queue; omitted otherwise) |
| `inbox` / `note` | no | maybe | `NoteHead`: `input_id`, `reason` (why a message row started no turn: `busy`, `input`; `child`: a child session's answer, from the step's holder, that met its child step settled already — an Async call's receipt — which marks the step answered so its child is never created again; `child_undelivered`: the same, for an intent with `deliver` whose delivery did not fit the segment (the note alone was written; the step is answered and no notice reaches the model); `resolve_refused`: a person's answer to a call that could not apply; `resolved_conflict`: a tool's answer that came after a person's and does not agree with it (§4, "A person's answer"); omitted for any other row, and for a message row whose turn the records already hold: its sender's handle settles from that turn), `message_turn_id` (beside `busy` or `input`: the turn id the message row's head names, so the message's own id finds why it started no turn; omitted otherwise, and when the head names none), `child_usage` (beside `child` or `child_undelivered`: as on a `child` result). A consumed row that applies to nothing. The payload is the row's. Also, with no reason, right after a `grant` record in the same append and naming the same row's `input_id`: the grant was recorded and can decide no call under the tools the writing wake had (no such tool, or an allow grant on a tool that asks no person, needs more than one approver or, since 0.29, does not allow a standing approval); it is written only when the segment has a record free. Also, with a reason, right after a `decision` record of a person's answer in the same append and naming the same `input_id`: the writer kept that decision as evidence, and the reason says why, a fixed code: `closed`, `other_wait`, `malformed`, `bad_signature`, `old_signature` (signed by a weft before 0.29), `quorum` (the tool needs more signed approvals now), `quorum_unverified` (the worker could not verify an approval counted before), `signature_required`, `counted`, `always_under_quorum`, `always_not_allowed`, `expired`, `not_after`, `edit_args` (stable; a reader meets others and treats them as a reason it does not know). The decision row's offer holds room for an applied decision (7 records), so the evidence and its note always fit. A decision kept as evidence with no note beside it (written before weft 0.27) derives its reason from the records. |
| `grant` | yes | — | `GrantHead`: `tool`, `deny`, `schema`, `expiry_ms` (0: never), `max_uses` (0: unlimited), `via`, `input_id`. The record id is the grant id. |
| `grant_revoked` | yes | — | `GrantRevokedHead`: `grant`, `input_id` |
| `leaf` | yes | — | `LeafHead`: `target` (empty: the root), `abandoned` (the settlement of a send that never ran, not a navigation), `input_id` |
| `branch_summary` | yes | — | `BranchSummaryHead`: `from`. Written with its `leaf` in one append. |
| `label` | no | — | `LabelHead`: `target`, `input_id` |
| `info` | no | — | `InputHead`: `input_id` |
| `custom` | no | — | `CustomHead`: `kind` (the `weft/` prefix is reserved), `input_id` |
| `custom_message` | yes | — | `CustomHead` |
| `pin` | yes | — | `PinHead`: `target`, `input_id` |
| `compaction` | yes | — | `CompactionHead`: `reason` (`manual`, `threshold`, `trim`, `hook`, `overflow`; `hook` is the trigger's plan a `CompactionConfig.Before` hook replaced: a manual compaction stays `manual` and the overflow re-run always writes `overflow` whatever the hook returned, since the automatic-compaction caps and the restart count read them), `first_kept`, `pinned`, `tokens_before`, `provider`, `model`, `usage`, `input_id` |
| `erasure` | yes | — | no head fields, no payload. Written only by `Store.Erase`; always the session's last record. |
| `reserve` | no | — | no head fields; payload `{}`. Written alone, as a wake's first append, when the store's `Stat.Reserve` or `Stat.OpenTurn` does not match the wake's fold (§10), so the append carries the fold's values. Changes no state. |
| `started` | no | — | `StartedHead`: `calls` (`[{step, attempt}]`: the tool calls one dispatch group starts, in dispatch order). Durable before any of their handlers runs: in the intents' own append when the whole batch starts at once, else in an append of its own at each release of the queue. Payload `{}`. Non-critical: a reader that does not know the kind treats every intent as maybe started, the safe side; a reader that applies the never-ran rule below must read every `started` record. |

**`via` values.** A `decision` or `grant` head's `via` names the channel
(an open set): `rule` (the tool's approval rule decided, or left the
call to a person: then the decision is evidence with outcome `declined`,
`timeout` or `panic`), `deadline` (the engine expired the wait), `user`
(a grant offered through the inbox, or the grant an `ApproveAlways`
writes). A decision offered through the inbox writes no `via`; a reader
reads it as `user`. Records written before weft 0.27 may hold
`approver`, `grant_store` and the evidence outcome `error`.

**Rules a reader relies on.**

- Every tool or child result has an intent, or a `wait`, for the same step
  at a lower seq. A denied, expired or canceled parked call has only
  its `wait` (and its decision). A resolved call (`resolve`,
  `resolve_error`) has its `wait` and the decision, no intent and no
  result: the decision's payload is the result.
- An intent with no result means *maybe started*, unless no `started`
  record names its (step, attempt): then it never ran. A fork's copy (a
  head with `origin`) is the origin's call and may have started there; a
  child intent has no mark (its child session is the effect). A call
  never started only if every attempt of it never ran: one earlier
  attempt with a mark may have taken effect, so the call recovers by its
  class even when its latest attempt never ran.
- A reader accepts head fields it does not know and ignores them, so a
  later writer can add a field to a head without a new kind, and with
  no `min_reader` raise. `message_turn_id` on `steer` and `inbox` notes
  is such an optional field: a reader that does not know it reads those
  records as it reads any other. A record written without it names no
  message turn, and the message's id alone finds nothing for it
  (`thread`: `ErrNotFound`). `usage` on a `tool` or `child` result is
  another: a reader that does not know it counts the turn's model steps
  alone, for `UsageLimit` too. What a turn spent is the usage of its
  model results plus that of every result of its tool steps, each
  attempt's, `late` ones included.
- `causes` on a turn's end is such a field too. The payload holds the
  failure's text; a code says which of weft's named errors it matched, so
  the error a reader builds from the record matches it again
  (`errors.Is`). The codes are a closed list, never text from a provider
  or a Go type name, in this order when there are several:

  | Code | Error |
  |---|---|
  | `context_overflow` | `core.ErrContextOverflow` |
  | `stream_idle` | `core.ErrStreamIdle` |
  | `unsupported` | `core.ErrUnsupported` |
  | `model_contract` | `core.ErrModelContract` |
  | `run_panicked` | `core.ErrRunPanicked` |
  | `model_requests_denied` | `core.ErrModelRequestsDenied` |
  | `retry_after_too_long` | `core/mw.ErrRetryAfterTooLong` |
  | `prompt` | the run's instructions could not be made or stored (since weft 0.29, §5) |

  A code keeps its meaning for good; a later weft may add one, and a
  reader passes over a code it does not know. An end without the field
  (written by 0.27.0 or before, or a failure that matched none) reads by
  its text alone. A code is no content: like `reason`, it stays after an
  erase.
- A `model` intent with no `model` result for its step is a model call
  that left no recorded answer; a re-ask runs under a new step id. A
  `compaction` with reason `overflow` after it says that call was
  answered, with a context overflow: its re-ask is not a restart.
- An `edit` decision closes its wait and, in the same append, writes a new
  `wait` for the same step at `rev + 1` with a new `wait_id`.
- Effect records are found by `seq` over the whole session, not along the
  current branch.
- A record's tree parent is the leaf when it was appended (no parent field
  is stored); a `leaf` record moves the leaf. A record that belongs to a
  step or a turn (a result, a decision, a steer before its turn starts) is
  shown because its owner is on the path, wherever it sits.
- **A late answer** (a result with `late` that settles a step whose
  current attempt reads `unknown`) is shown to the model by a reading rule;
  nothing is stored for it, and no level guards it. U is the `unknown`
  result, L the answer. A *read* is a `model` intent, a `model` result, a
  `compaction` (a trim too) or a `branch_summary`. Judge it on the line
  from the root to the leaf looked at, by `seq`; L may sit on another line:
  - The call's model step is on the line and no read on the line lies
    between U and L: L stands in the place of U.
  - A read lies between: U stays for ever, and one user message tells L at
    the place of L's `seq`: before the first message of the line whose
    record is newer, never between a call and its result.
  - The call's model step is not on the line: nothing is shown, unless a
    `branch_summary` on the line tells of the call and is older than L.
    Then the message stands at L's `seq`. A summary tells of the line that
    ends at the parent of the `leaf` record right before it (its `from` is
    the point both lines share), and of what the summaries on that line
    tell of. With no `leaf` right before it, it tells of nothing.
  - After a summary compaction, the message of a pinned call that lies
    before the first kept record follows that call's results. The same
    holds for a pinned `branch_summary` that tells of the call and is older
    than L: the message comes after it, in record order.

  The message has no record id, so no compaction, trim or pin names it: an
  empty `first_kept` of a summary, or an empty `record` of a stub, is
  damage. Its text is fixed: the tool, the arguments it ran with (over
  1,024 bytes: cut, and the cut text as one JSON string), the call id, and
  the answer as one JSON string, never cut again. What code reads (a result, a step's record) is always L. Weft
  before 0.29 shows L in the place of U whatever read U.
- **A person's answer** (weft 0.29) closes a `tool` call whose current
  attempt reads `unknown`. It comes as a `resolve` row (§10) and becomes
  one late result under a random record id, in the append that consumes the
  row: `resolved` `done` with `status` `ok`, or `not_done` with `error`;
  `late` true; `input_id`; the `actor` is the person (kind `user`); the
  payload is the row's bytes, `{"text": …}`. A `tool` result with another
  `resolved`, without `late` or an actor, or with a `status` that does not
  fit, is damage, and so is a `child` result with `resolved`.
  - It applies only if the named attempt is the current one and reads
    `unknown`. `not_done` also needs that no attempt has an `ok` result, that
    the call is no copy a fork took (its session may still run it), and that
    the row's `at` is after the last moment an attempt that may have started
    can act: its intent's `at`, plus `ttl_ms`, plus the worker's lease time.
    Of the answers to one attempt that wait together, one that says it took
    effect is taken first: the tool's `ok`, then the first `done` that
    applies, then the tool's other answer, then `not_done`. What is left is
    then a later answer. Any other `resolve` row is a note with the reason
    `resolve_refused`: the row's sender as actor, its payload, step and
    attempt.
  - It is final: no later answer replaces it. Each later answer of the
    call's holder is a note under the step and the attempt. Its reason is
    `resolved_conflict` when, after `not_done`, any attempt says `ok`, or,
    after `done`, the answered attempt says neither `ok` nor `unknown`;
    otherwise it has none.
  - The model reads it as a late answer, by the rule above, in fixed
    sentences that say a person checked the call and quote their text as
    data. The first conflict of a call is told too, as a user message at the
    note's `seq` by the same rule, also when the person's answer stands in
    the place of U.
  - A call with the same tool and the same arguments (compared as JSON
    values) that the model asked for before a conflict after `not_done`, and
    that did not start, gets a `denied` result, unless every decision or
    grant that lets it run was given after the conflict. "After" is both a
    higher `seq` and a higher inbox row (`input_id`): a worker
    can take a tool's answer before rows that came earlier. If one of the two
    names no row (an approval rule's decision, a grant minted by an "always"), the
    call is denied. One that waits for a person keeps
    waiting.
  - `done` never ends a run through a tool that gives the run's answer
    (`core.Answer`): the person's words are not the tool's output, so the
    model is asked again.
- **What a subagent spent** (weft 0.29). `child_usage`, in the form of a
  model result's `usage`, stands in the head of a child session's
  `tool_result` row (§10), and the worker copies it onto the `child` result
  or the `inbox` note the row becomes. It is what the run its parent
  started spent, from that run's first record to its last: model results,
  `usage` of tool results, compactions, all from the heads. An erase or
  delete of the child sums the same before it answers for the child, and
  leaves the field out when it cannot read the child. Nothing spent: no
  field.
  - A field below 0 or above 2^40, or a value of another type in the row, counts as no
    report; the answer it came with stands.
  - Of one step's records only the first with a report counts: a child
    copied by an import answers again, and that report is a second note.
  - It counts for the `UsageLimit` of the turn that made the call, a copied
    one in a fork's open turn too, and never as the turn's own usage.
    `Usage`'s `Delegated` takes it only for a child that cannot be read,
    and not for a call a fork copied.
  - No `min_reader` raise: an older worker drops the number, and the limit
    then counts too little, as it did. On any other row or record the field
    means nothing: the answer to a session delegated by code is a note with
    no reason and has none.
- `min_reader` (on the store, §13) is raised to the engine's level in
  the append that first needs it; the store keeps the highest. The
  levels:

  | Level | Raised by the append that writes | A reader below it |
  |---|---|---|
  | 1 (`loop_proto` 1) | the first turn start | cannot run the session's turns |
  | 2 | a `child` intent whose head has `deliver` (weft 0.27) | would consume the child's answer as a plain note and never deliver it |
  | 3 | a `turn` start or adopt whose head has `prompt` (weft 0.29) | would run the turn under its own instructions in place of the stored text |
  | 4 | the creation of a session with `ext.eval`, its child or its fork (weft 0.29) | does not know the marks and would run the tools of a test run for real |
  | 5 | a `tool` result whose head has `resolved` (weft 0.29) | would show the model a person's words as the tool's own result, and let a later answer replace them |
  | 5 | the creation of a subagent's session with `ext.limit` (weft 0.29); its parent stays where it is | would let the subagent spend without that limit |

  A worker claims with the range 1..its top level (the 0.26 line: 1..1,
  weft 0.27: 1..2, weft 0.29: 1..5) and is refused a session above it
  (`ErrSessionTooNew`); a session that never wrote `deliver`, `prompt`
  or `resolved`, is of no test run and has no `ext.limit` stays at 1, open to a 0.26 worker. `values` on a message (§5) raise
  nothing: a program with no prompt has no use for them. Nor does `prompt`
  on a `turn` end: it changes nothing of how the session is run, and a
  reader before 0.29 ignores the member, as any it does not know, and folds
  the same failed end (checked with 0.28.1: it reads, exports, imports,
  forks and goes on with such a session). Those on a
  `child` intent raise nothing either: only a run whose start or adopt has
  `prompt` in its head has any to give, so its session is at 3 already, and
  an older worker, which would offer the child its input without them,
  never reads the intent. The child's own session starts at 0 like any
  other (at 4 in a test run, at 5 with `ext.limit`); a worker with no prompt that takes its first message leaves the
  values unused, so update every worker before a subagent gets a prompt.
- Delivery (`deliver`): when a wake consumes the child's answer row for
  a step whose current intent has `deliver` and `async`, is on the
  current branch, was not copied by a fork (no `origin`), and whose turn
  did not end canceled, it writes in one append, consuming the row: the
  `inbox` note (reason `child`), then a `steer` of the open turn
  (`input_id` the row's) or, with no turn open, a `turn` start whose id is
  `"t:" hex32(SHA-256("weft.inbox.v1" 0x00 "message" 0x00 "weft:" child
  0x00 "deliver" 0x00))` (derived from the child session id, so a
  repeat names the same turn). The steer's or start's payload is the
  notice, a user-role message with ids only (never child output), and
  its actor is the child's reserved sender (`"weft:"` + the child's
  session id), never a decision or a grant. Without room for the notice
  beyond the note the row held (a steer: 1 record; a turn: its start and
  its close, 3) the note alone is written, reason `child_undelivered`;
  so too at rest when the turns at the end of the session's turns are
  already the bound's number of turns deliveries started (`thread.MaxDeliveredTurns`:
  a turn start is a delivery's when its actor is `"weft:"` + a child id
  and its `turn_id` is the one derived from that child, above). The
  bound is the writer's, read from the records: no stored field. Any other such answer is the
  plain `child` note.

## 5. Payloads

Payload bytes are written once and never canonicalised. Every JSON payload,
inbox body and `ext` value weft writes, in every module (core's message
parts included), is encoded **without HTML escaping**: `<`, `>` and `&` are
written literally (`journal.Marshal`). A record with nothing to carry
stores `{}`.

| Record | Payload |
|---|---|
| `turn` start, `turn` queued | the turn's input: one user message on core's message wire (ADR 0001); `values` beside it when the message sent some, and on a start with a prompt `values`, `defaults` and `system` (below) |
| `model` result | `{message, usage, stop_reason}`: the assistant message on core's wire (text, tool calls, reasoning with its provider signature), core's usage (omitted when zero) and stop reason. The head's `usage` is the plain copy that survives erasure. |
| `tool` intent, `wait` | `{model, call, name, args}`: the model step id, the model's call id, the tool name and the arguments, so no reader re-derives them from the step id |
| `child` intent | the tool intent's payload plus `input`: the text the child session is offered, frozen when the intent is written (always present), and `values`, last, when the child's prompt declares values the run has (since weft 0.29, below) |
| `tool` result `ok` | the handler's result |
| `tool` result `error` | `{"error": text}`; with `"retry": true` when the handler's error asked the model to retry (`core.ModelRetry`). The marker is a payload convention, not a head field: the turn's `MaxModelRetries` counts it per tool per turn. |
| `tool` result `unknown` | `{"error": UnknownText, "detail": cause}` (§ "the unknown text" in [life-of-a-call.md](life-of-a-call.md)) |
| `tool` result with `resolved`, a `resolve` row | `{"text": text}`: the person's words, 1 to 4,096 bytes of UTF-8, not only white space; refused above it, never cut |
| `child` result `error` | `{"error": text}`: the child's `error` answer as the parent's model reads it — `SUBAGENT_FAILED` with its step and cause, `SUBAGENT_CANCELED`, or `SUBAGENT_GONE` for a child erased or deleted |
| a child's `tool_result` inbox row, `inbox` note `child` | the child's answer as it offered it: the final text, or the JSON its agent's `Output` tool was given (0.27.0 and before offered the text there too), as a JSON string (`ok`), or `{error, step, canceled}` (`error`: the end's cause, the model steps the turn recorded, whether it was canceled). An erase or delete of the child offers, from the child's sender before the child goes, `{error, step, gone}` with `gone: true` (`error` names how: `the child session was erased` or `deleted`; `step` 0). |
| `decision` deny | `{"reason": text}` (shown as `DENIED: <reason>`) |
| `decision` edit | the corrected arguments, a JSON object |
| `decision` resolve, resolve_error | the call's result, verbatim |
| `turn` adopt | `{}`; with `prompt` in its head `values`, `defaults` and `system`, as a start's (below) |
| `steer` | the steer message, with `values` when it sent some |
| `grant` | the argument predicates and the reason |
| `info` | `{title, meta}`: the current title is the last `info`'s, `meta` is every `info`'s merged in order, a key whose value is `""` removed (since weft 0.27; the bytes are what earlier builds wrote, so a reader before 0.27 shows the key with `""`, and a record written before 0.27 now removes its key too); keys under `weft.` are refused but `weft.session.public_id`, the session's public id, which `Session.Start` writes in an `info` record of its own among the session's first records (a fork drops the one it copies) |
| `custom` | the host's data |
| `custom_message` | one message on core's wire |
| `branch_summary` | the summary text |
| `label` | the name |
| `compaction` | the summary, `files_read` and, on a trim, the stubs `{record, call_id, content, is_error}` |

**A run's prompt and values** (since weft 0.29, ADR 0040; guide: [prompts.md](prompts.md)). A message may
carry `values` for the session's prompt: an object whose members are text,
numbers, `true`, `false` or `null`. They are a member of the message's
payload, beside `role` and `content`; a message, start or adopt with any of
the members below has its members in name order, one without is written as
before. A `child` intent's stay in the order `model`, `call`, `name`,
`args`, `input`, `values`. The names `values`, `defaults` and `system`
beside a message are reserved for this: core's message format never uses
them for a field of its own. The names inside `values` and `defaults` are
sorted everywhere.

| Member | On | What |
|---|---|---|
| `values` | a `message` row, `turn` queued, `steer`, and a `turn` start with no `prompt` in its head | what this one message sent; `null` clears the name. Omitted: none |
| `values` | a start or adopt with `prompt` in its head | all the values set for the run, its message's among them, whether or not its prompt could use them: one it does not declare, and one it declares with another type, are here too. No `null`. Omitted: none is set |
| `defaults` | a start or adopt with `prompt` | the prompt's defaults the text used; omitted when none. A name may be in `values` too (the value there has another type than the prompt declares): the default is what the text used and wins for this run; `values` is what carries on. No default is carried to the next run |
| `system` | a start or adopt with `prompt` | the text sent as the instructions with every model call of the run, always present, empty too |
| `values` | a `child` intent | what the child gets: of the names its prompt declares, those the open run has, from its `defaults` first, then its `values`, less those of a type the child's prompt does not take. No `null`. Omitted: none, always so for a run with no `prompt` and a child with none |

A name is any JSON string but the empty one. (A prompt's own names are
narrower; a name none declares is stored all the same.) weft refuses at the
send a value of another shape, a name or value that is not valid UTF-8, and
a message whose values are over the cap below.

**A reader and malformed `values`.** The head says how strict to be:

- on a start or adopt with `prompt` in the head, an empty name, a value that is `null`, a list or
  an object, `values` or `defaults` that is no object, or a missing `system`
  is damage. The reader level keeps an older reader away from any later
  shape;
- without it, nothing in `values` is damage, for a later weft's front end may
  have sent it and no level guards a message. A value of an unknown shape, one
  under the empty name, and `values` that is no object are read as not sent,
  the message's other values as sent. A writer with a prompt ends the run of
  such a message failed (below) and leaves them out of its start.

On a `child` intent, `values` that is no object is damage: the fold fails.
What its members hold is not looked at there; it goes into the child's
message as it is and is read as that message's.

In all cases `"values": null` and an empty object mean none, and so does
`"defaults": null`.

A start with a prompt, head and payload:

```
{"agent_rev":"h1:…","build":"v0.29.0","input_id":"1","loop_proto":1,"prompt":{"name":"support","version":"p1:9f…"},"turn_id":"t:…"}
{"content":[{"type":"text","text":"Where is my order?"}],"defaults":{"tone":"friendly"},"role":"user","system":"You help Acme. …","values":{"customer":"Acme","vip":true}}
```

- **A subagent gets values by name.** The `child` intent's `values` are
  written in the append that records the call and never made again.
  Whichever worker creates the child offers it, under the call's step as
  the key, the message `{"content":…,"role":"user","values":…}` with
  exactly these: they are what that message sent, and the child's run
  judges them. A name the run has no value for is not there, so the child's
  own default counts, or its run fails. So is one whose value has a type
  the child's prompt does not take: it counts as not set, no older value
  comes in its place, and the worker logs its name. A run that failed for
  its prompt stored no `defaults`, so there are none to copy from it.
  Values and defaults together may be
  over the cap below: the child's run then fails for it. Such an intent's
  payload:

  ```
  {"model":"m…","call":"toolu_1","name":"research","args":{"prompt":"look"},"input":"look","values":{"customer":"Acme","tone":"friendly"}}
  ```

  A child that code started (`Session.Delegate`) has no intent: its first
  message alone holds its `values`, copied by the same rule from the newest
  run on the parent's branch: the values set at its start and its
  `defaults`. Here a run with no `prompt` gives too what its messages set,
  where a subagent's call in such a run gets none. A
  repeat with the same key is told from that message, in the child's inbox
  or its records: the same task is the same call, whatever values it has.
- The text is made once, when the run starts, by the worker that writes
  the start. Any worker that goes on with the run sends the stored text,
  whatever its own program holds.
- **A run that began with no stored text** (its start has no `prompt`) and
  is open when the program has a prompt gets one before it goes on, once:
  an `adopt` with `prompt` in its head and `system`, `values` and `defaults`
  as its payload, made from the values set when the run started. No `adopt`
  brings a second text to a run. A run that is canceled, about to be by a
  row in the inbox, held by `on_change`, or that has only its end left to
  write (its answer is recorded, or a limit ends it) gets none. When the text cannot be made, the run ends as
  below, with no `adopt`: its open calls are settled as a cancel settles
  them, none is run again, and one that may have started reads `unknown`.
- **The values set for the next run** are those of the newest run on the
  current branch that has a prompt, or none, and over them, in record order,
  what each start without `prompt` and each steer after that run's start
  sent; the run's own message comes last. An adopt's `values` count at the
  position of its run's start, in the place of what that start sent: a steer
  between the start and the adopt goes over them. A queued message counts when its
  run starts. Each message goes over the set in two steps: its `null`s clear,
  always; then its other values replace, all of them or, when the set would
  then be over the cap, none.
- **What a prompt does not take.** Only the writer knows the types its prompt
  declares, so it judges them when it starts a run, and the start it writes
  holds the result. A value of another type, steered or in a start without
  `prompt`, is left out when what it would replace is of the declared type:
  that one stays. Any other set value of another type counts as not set for
  the run and stays in `values`: an older version of the prompt finds it
  again. A reader without the program can not tell. It may show a value the
  next run will not use, and in its view alone such a value can take the set
  over the cap and so keep a later message's values out.
- **A text that cannot be made or stored** ends the run at its start: a
  start with no `prompt`, and in the same append its end, reason
  `model_error`, cause `prompt`. No model is called. The end's payload names
  values and holds none. Its head names the prompt and the version that
  failed, and the start names none, since it stores no text; the end of an
  open run that could not get its text does the same. The end's head:

  ```
  {"causes":["prompt"],"prompt":{"name":"support","version":"p1:9f…"},"reason":"model_error","turn_id":"t:…"}
  ```

  The start's payload is the message as sent, less the
  values that never enter the set: one of another type than the prompt
  declares or of an unknown shape, and, when the set would be over its cap,
  all but the `null`s.
- **A message canceled before its run started** (dropped from the queue) has a
  start with no `prompt` too, whatever the program has, and an end `canceled`:
  no text was made. A `leaf` record after it takes it off the branch, so its
  values never count.
- Sizes: the text at most 256 KiB (262,144 bytes of UTF-8); the values set
  for a run at most 64 KiB, and those of one message too. That is 65,536
  bytes of the `values` object alone, its braces included, as compact JSON
  with no HTML escaping, the members that are `null` removed first; the rest
  of the message is not counted. The whole start fits a record like any
  other (§9).
- A value and the text are in payloads alone, so an erase removes them. No
  head, end or hash holds one: `agent_rev` and the request's `sys` are made
  from the prompt's version (§8).

An erased payload has `state: erased` and no bytes; its `commit` stays, so
the record still proves what was there without revealing it.

## 6. Ids and keys

Every id and key is minted once, stored where it is first written, and read
back as a string. No reader recomputes one.

| Value | Form |
|---|---|
| Model step id | `m` + 26 lowercase base32 characters (16 random bytes) |
| Tool step id | `{model step id}.{escaped call id}`; the n-th repeat of a call id in one response gets `~n` (n ≥ 2). Bytes outside `[A-Za-z0-9_-]` are escaped `%XX`; an escaped id over 64 bytes becomes `~h` + 32 hex of SHA-256 of the raw call id. An empty call id falls back to its position in the response. At most 128 bytes, charset `[A-Za-z0-9_.%~-]`. |
| Step record id | `{step}/{phase}/{rev}/{attempt}`: tool and child intents, the first result of an attempt, model results |
| Random record id | `r` + 26 base32: turn records, waits, decisions, notes, cancels, steers and session records with no row (a delivery notice, a new session's info), later results (a late answer after `unknown`, an older attempt's answer). A steer and a session record that an inbox row became have a row record id instead (below) |
| Wait id | `w` + 26 base32, one per request |
| Grant id | the grant record's id. From a `grant` row, or the `decision` row of an approval that grants "always": `g` + the first 32 lowercase hex of SHA-256(`"weft.grant.v1"` 0x00 dedupe_key 0x00), so the API that offers the row returns it before any wake, and a repeated offer names the same grant. A grant with no row (an Approver's "always"), and a grant written before ids were derived, has a random record id. Readers treat it as opaque. A second row naming a grant the records hold (a retried offer after an import) is consumed as evidence. |
| Branch leaf id | the id of the `leaf` record a `branch` row becomes: `r` + 26 lowercase base32 characters of SHA-256(`"weft.leaf.v1"` 0x00 dedupe_key 0x00), the form of a random record id, so the API that offers the row can tell from the records that it applied (a retry, also after an import, which carries no inbox). A `branch` row whose leaf record the records hold already is consumed as evidence. A leaf written before ids were derived has a random record id. Readers treat it as opaque. |
| Row record id | the id of the record that a `steer`, `message` (steered into an open turn), `label`, `info`, `custom`, `custom_message` or `pin` row becomes, and of the `branch_summary` beside a branch's leaf: `r` + 26 lowercase base32 characters of SHA-256(`"weft.row.v1"` 0x00 dedupe_key 0x00), the form of a random record id. A row whose record the records hold already (a retried offer after an import) is consumed as evidence. A record written before weft 0.29 has a random id. Readers treat it as opaque. |
| Turn id | minted at ingress by the API that accepts the message (`thread.Send`), unique per session. A follow-up turn (a steer row whose turn had ended when it applied) gets `t:` + the first 32 lowercase hex of SHA-256(`"weft.followup.v1"` 0x00 dedupe digest 0x00 the steered turn id 0x00), so the API finds it from the steer's key, sender and turn; before weft 0.27 it was `t:` + the dedupe digest (the API still finds such a turn, by the order of the turn it follows: the row's target is not stored). Readers treat it as opaque. |
| Idempotency key | `k1:` + the first 32 hex of HMAC-SHA256(salt, `"key"` 0x00 step 0x00 decimal rev). The attempt is not an input: a retry keeps its key; an edit (new rev) gets a new one. An unknown `key_scheme` is returned untouched. |
| Child session id | HMAC of the parent session and the step under the parent's salt: stable across retries, not guessable. The child's `key_ref` is the parent's plus `/` and the child id; its salt derives from the parent's (below), so destroying the parent's key material destroys the children's. |
| Record ids | at most 256 bytes, charset `[A-Za-z0-9_.%~/-]`. A phase holds no `/`, so step record ids never collide. |

**Child salt.** A session with a `lineage` has no salt of its own to
resolve. Its `key_ref` is `P + "/" + id`, where `id` is its header's `id`
and `P` the parent's `key_ref`; a child `key_ref` without that suffix is a
damaged header. Its salt is

    child_salt = HMAC-SHA256(parent_salt, "child-salt" 0x00 id 0x00)

where `parent_salt` is the salt the host resolves for `P` (`thread.Keys`,
or the default below). `thread.Keys` is only ever asked for top-level
`key_ref`s (headers with no `lineage`), never for a child's: an entry the
host holds under a child's `key_ref` is never read, so a child has exactly
one salt. Its `ext.key_check` is taken under `child_salt` over its own
(full) `key_ref`.

Without `thread.Keys` (in memory, or under `thread.InsecureDerivedKeys`)
the salt is derived from `key_ref`, which is random per session but
stored: anyone who can read the store can compute the salt. See
[limits.md](limits.md).

## 7. Canonical JSON

"weft canonical" JSON, for header, envelope, head and `ext`;
never for payloads:

- No insignificant whitespace. Object keys sorted by their UTF-8 bytes.
  Duplicate keys are refused.
- Numbers are integers only, in [-2^63, 2^64-1], minimal decimal (`-0` is
  `0`). A fraction or an exponent is refused. (Not I-JSON safe above 2^53.)
- Strings are valid UTF-8 with no lone surrogate, written with the minimal
  escapes of RFC 8785: `\"` `\\` `\b` `\f` `\n` `\r` `\t`, other code points
  below U+0020 as `\u00xx`, everything else literal (so `<`, `>`, `&` are
  literal here too). Invalid UTF-8 is refused, never replaced.
- Timestamps are RFC 3339 UTC with exactly three fraction digits
  (`2026-11-13T09:00:00.000Z`).
- In the header and the envelope a zero field is omitted. An unknown
  top-level envelope or header field is refused; additive fields go in
  `ext`.
- Nesting is bounded (64 levels).

A store keeps the bytes as written and never re-encodes them. Read paths
(`Read`, `List`, the fold) check the format and that the bytes are
canonical, nothing more, so a record an older or newer writer stored stays
readable.

## 8. Hashes and the chain

Every hash is written `tag:hex` with lowercase hex.

| Tag | What | Used for |
|---|---|---|
| `h1` | SHA-256 of stored bytes (`journal.ChainHash`) | `prev`, `fork_of.hash`, `origin.hash`, tool schema hashes, `agent_rev`, the request hashes, the decision payload hash |
| `m1` | HMAC-SHA256(salt, `"weft.journal.commit.v1"` 0x00 ‖ payload bytes as written) (`journal.Commit`) | `commit`, a wait's `commitment` |

An untagged hash is `ErrUntaggedHash`, an unknown tag `ErrUnknownHashTag`,
a digest of the wrong form `ErrBadHash`.

**A run with a prompt** (`prompt` in its start's head) has no hash of its
text anywhere: the text holds the run's values, and a short text could be
guessed from a plain hash. Two ids stand in for it:

- `agent_rev` is made as for any run, with `"prompt":{"name","version"}`
  in the place of `"sys"`, the hash of the program's instructions. An open
  run is compared with the worker under the run's own prompt version, so a
  new version of the prompt alone writes no `adopt`.
- `req.sys` on a `model` result is `h1` of
  `{"prompt":<version>,"run":<turn id>,"snippets":[…]}`, the prompt texts
  the tools add to the instructions, in tool order (`snippets` omitted when
  none adds one). Within one session, two steps with one id were sent the
  same text; a fork may give a run of the same id another one, when it was
  made before the run stored its text.

**The chain.** Record 1's `prev` is `h1` of the stored header bytes; every
later record's `prev` is `h1` of the previous record's stored envelope
bytes (head included, payload excluded). The store computes it at commit
from the bytes it keeps. The chain is a corruption and ordering check, not
tamper evidence: the hash is unkeyed, so whoever can write the store can
rewrite it. No verifier is built (ADR 0034). Because payloads are outside
the chain, erasing one leaves the chain intact.

**The commitment** is keyed, so low-entropy content (a yes/no, a card
number) stays unguessable once erasure destroys the salt.

Ordinary reads do not check payload commitments. A store holds no salt,
so `Read`, `Export` and `Import` take payloads as stored, and a wake
reads them the same way, with two exceptions. For a call that waits it
recomputes, before a decision applies and before the call runs, the
commitments of the call's `wait` (the record's, over the
payload, and the head's, over the arguments as the payload holds them;
one written before 0.28.1 may be over the same arguments with U+2028 and
U+2029 unescaped, or in canonical form). For a call without a result it
recomputes the commitment of the call's latest intent, and for calls with no
record yet that of the model's answer, before it runs them. It refuses the
session with `ErrDamaged` on a mismatch. `Fork` checks every payload: it recomputes each
copied payload's commitment under the origin's salt and refuses the fork
with `ErrDamaged` on a mismatch (wrong key material, or the payload
changed) and for a present payload with no commitment, before it commits
the copy again under the fork's own salt. It does the same with the
commitment in a copied `wait`'s head and in the head of each decision on
that wait, so a wait's commitment is always of the session that holds it.

## 9. Caps

The published hard caps are constants in `journal/caps.go`. Raising a
cap later is safe; lowering one breaks stored sessions. A host should warn
at about 80% of a cap. Count caps are checked before the write.

| Cap | Value |
|---|---|
| session id, namespace, step id | 128 bytes each |
| agent name (`ext.agent`) | 64 bytes; over it is `journal.ErrBadID`, never written |
| record id | 256 bytes |
| envelope (canonical, head and `ext` included) | 256 KiB |
| head, header | 64 KiB |
| inline payload, offered payload | 2 MiB |
| offered head | 8 KiB (head / 8) |
| each offered string field; each payload string field | 1 KiB |
| records per segment (a session is one segment today) | 50,000 |
| tool calls per model step | 128 |
| open waits | 64 |
| open intents | 256 |
| open children | 64 |
| lineage depth | 16 |
| unconsumed inbox rows | 1,024 |
| inbox rows offered over the session's life | 50,000 |
| one wait's or child's deadline, from its own record (`open_turn_age_ms`; a turn that waits several times in a row can stay open longer) | 90 days |
| dedupe window (a promise, not a cap) | 7 days; stores keep keys for the session's life |

A value over a cap is a `*journal.CapError` matching `journal.ErrCap`
(`thread.ErrCap` matches it too); nothing is written. The count caps on a
model step's calls (tool calls per step, open waits, open intents, open
children) never fail the wake: a call that would pass one is not run and
gets an `error` result the model reads, `call N of this step is over the
L <cap> cap; it was not run`, beside its first record. Open children are
the synchronous child calls with no result yet: an Async call is settled
by its receipt line, and a `Session.Delegate` is no call of the parent.

## 10. The inbox

Everyone but the lease holder talks to a session through its inbox: a
message, a decision, a steer, a cancel, a grant or revocation, a session
record (branch, label, info, custom, custom message, pin, compaction), a
child's answer, a late tool answer, a person's answer to an `unknown`
call. An offer needs no lease.

**Row shape** (`journal.InboxRow`): `seq` (store-assigned, monotonic per
session, gaps allowed), `kind` (`message`, `decision`, `cancel`, `steer`,
`tool_result`, `grant`, `grant_revoke`, `branch`, `label`, `info`,
`custom`, `custom_message`, `pin`, `compaction`, `resolve`), `dedupe_key`
(required), `from` (the sender weft's own API stamped; never taken from the
caller), `target` (a step, a turn id, or empty), `attempt` (the attempt a
tool answer is for), `head` (canonical JSON when set), `payload`, `at`
(the store's clock at the offer) and `consumed_by`.

**Rules.**

- `Offer` commits the row and the session's wake time in one transaction.
- A repeated dedupe key returns the first row as stored (its sender,
  `target`, `attempt`, head, payload, seq, time and consumer, whatever
  the repeat carried); the same key with another head or payload is
  `ErrConflict`, a message with other `values` among them. weft's API also refuses a key whose first row names
  another `target` or `attempt` (`ErrConflict`, nothing offered); a
  store need not compare them, but must return them. weft's API builds the key
  from the kind, the sender and the caller's key, so keys are per sender
  and per kind:
  `kind ":" hex32(SHA-256("weft.inbox.v1" 0x00 kind 0x00 from 0x00 key 0x00))`,
  where `hex32` is the first 32 lowercase hex digits.
- The caller's key of a command (a message, steer, cancel, grant,
  revocation, session record or compaction) is one of three forms. With
  the caller's own key (`thread.IdempotencyKey`, any command), the
  `req:` digest
  `"req:" hex32(SHA-256("weft.request.v1" 0x00 namespace 0x00 session 0x00 key 0x00))`,
  so the row derives from (session, sender, kind, key) and a retry, from
  any process, is the first row. Without one, two commands derive their
  key from the fact they end: a cancel `"cancel:" turn_id` and a
  revocation `"revoke:" grant_id`, so cancelling a turn twice, or
  revoking a grant twice, is one row per sender. Every other command
  without one gets a random key (a fresh session id), one row per call.
  The caller's key itself is never stored. It is 1 to 128 bytes of
  `[A-Za-z0-9._:-]` starting with `[A-Za-z0-9]`. A row never applies
  twice; a command that checks the session before it offers (a steer of
  an ended turn, a branch, a compaction) may refuse a retry the first
  row's effect made invalid, and offers nothing then.
- A `resolve` row (weft 0.29) names the tool step as `target` and the
  `unknown` attempt as `attempt`; its head is `{"resolved": "done"}` or
  `{"resolved": "not_done"}`. Its key is `step "/" attempt "/" n`, where n
  is how many `inbox` notes the session holds for that step and attempt,
  plus, while the call reads `unknown`, the `resolve` rows that wait and can
  only become one (for a `done` also the sender's own `not_done`): a repeat
  is the first row, and a row that a worker kept as a note (one before weft
  0.29 keeps each) does not block the next.
- A `branch` row is found again from the `leaf` record it became, whose
  id derives from the row's dedupe key (§6). A leaf a build before weft
  0.27 wrote has a random id: a summarized retry of a row such a build
  applied is not found, so it runs the summarizer once and is refused as
  the key with other content, and after an import such a branch applies
  again.
- A `message` row's turn id is minted from the same digest:
  `"t:" hex32(…)`, so a repeat names the same turn. A fork copies its
  origin's turns but has its own session id, so the same caller's key in
  the fork is a new message there and never mints the origin's turn id.
  A message row whose turn id the records already hold (a retry after an
  export and import, which carries no inbox) is consumed as evidence and
  the `Send` settles from that turn.
- Offer caps are smaller than a record's (§9), so one row cannot wedge a
  session. A row over them, with invalid UTF-8 or with a non-canonical head
  is refused (`ErrBadOffer`, `*CapError`).
- The writer holds room for what its journal started (ADR 0034): each
  append carries `Batch.Reserve`, the records it may still append with no
  new row — the open turn's close from where it stands (a cancel record
  and the end; the result of a model intent with none yet; each call's
  first record, `started` mark, result and decision-chain records while
  it has none; for an approval with no intent yet, its intent, mark and
  result (3); a decision and a result for an open wait (2); a mark and a
  result for a tool intent with no mark (2); a result for any other
  pending call) and a turn's start and close (3) for each queued input.
  Beside it the append carries `Batch.OpenTurn`, the id of the turn it
  leaves open (`""` for none). The store keeps the last of each with the
  session (`Stat.Reserve`, `Stat.OpenTurn`, the export's create line).
  How a writer computes them is part of format 8: a store judges offers
  by the stored values and an import or fork carries them, so a change
  to the computation needs a `min_reader` (or format) bump. A store
  cannot fold the records, so `Import` trusts the export's `reserve` and
  `open_turn`: they must come from `Export`. A wake compares the stored
  values with its own fold and, on a mismatch, before anything else
  appends a `reserve` record alone, carrying its own values; with no room
  left for that append (rows taken under the stored values fill the
  segment) the wake fails with the `segment_records` `*CapError` and
  writes nothing, since no append could close the open turn either.
- A new row is taken only with room left in the segment to consume it
  (`journal.CheckOfferRoom`): every unconsumed row holds
  `journal.OfferRoom(kind)` records — `message` and `steer` 4 (a queued
  record, then a turn's start, a cancel and its end), `decision` 7 (the
  decision, an "always" grant, the call's intent, its `started` mark, a
  cancel, its result and the turn's end), `branch` 2 (a leaf and a branch
  summary), any other kind 1 — and a new row is refused with a
  `segment_records` `*CapError`, storing nothing, unless the room left,
  `MaxSegmentRecords − head seq − reserve − held`, is at least
  `OfferRoom(kind)`, and one record more for any row but a cancel of the
  open turn (a `cancel` whose target is the stored open turn): the
  segment's last record is kept for that cancel (`journal.CancelRoom`),
  which writes into the reserve and frees it again. A cancel naming
  another turn, or none, is consumed into a record the reserve does not
  hold, so it needs room like any row. A repeated dedupe key adds
  no row and is not judged. An append that raises `head seq + reserve +
  held` (held once its rows are consumed) past `MaxSegmentRecords` is
  refused the same way (`journal.CheckBatchRoom`): only a writer growing
  its journal into a row offered while it did not see it meets it; one
  that spends the reserve or a consumed row's room never does. Every store
  applies these rules (the conformance rows `offer_room` and `reserve`), so
  no wake loops on a row it cannot consume, a cancel of the open turn is
  always taken (and ends it), and a session at the cap takes no other
  row. The sender prefix `weft:` is
  reserved for the engine (a child's answer, a parent's input, steer or
  cancel of its child); the API refuses it from anyone else. A
  `decision` or `grant` row from a `weft:` sender applies to nothing: it
  is consumed as an `inbox` note with no reason (no engine path offers
  one; a model never decides an approval).
- The writer drains the inbox before it acts: at the claim, and again
  before any plan that dispatches, calls the model, expires a wait or ends a
  turn when an append came since the last read. Rows are judged one per
  plan, in this order: answers first (a known outcome is never overwritten
  by `canceled`), then rows that apply to nothing, grants and revocations,
  and session records, in row order; then a cancel of the open turn (before
  decisions, so a canceled wait is never approved); then decisions; then
  messages.
- Every row is consumed into the journal in the same append that records
  its effect (`Batch.Consume`), matched or not. A message during an open
  turn becomes a `turn` queued record; a row that applies to nothing becomes
  an `inbox` note; a cancel or steer for a turn not yet started is recorded
  and applies when that turn starts; an unusable row is consumed as evidence
  and never makes the writer fail. So the inbox can always be drained.
- A tool answer for `(step, attempt)` is applied only if the row's `from`
  equals that attempt's `holder`; otherwise it is evidence.
- `Release` succeeds only on an empty inbox, so a row offered after the
  writer's last read is never stranded.
- Erasure drops the head and payload of every inbox row the session keeps.

## 11. The lease

One writer per session at a time, fenced by the store.

- `Claim(session, holder, ttl, reader range)` mints a new epoch and returns
  an opaque token (a store nonce minted per create or import, plus the
  epoch), the head seq and hash, the store's `now`, the header and the
  session's incarnation (as `Stat` reports it). It is refused while
  any lease is live, for every holder including the same one, until the
  lease expires (`ErrLeaseHeld`); when `min_reader` is above the reader
  range's top (`ErrSessionTooNew`); and on an erased session. An empty
  holder or a ttl under 1 ms is `ErrBadClaim`.
- `Append(session, {token, after}, batch)` checks, in order: a repeat (same
  ids, same writer-side envelope and head, one earlier batch in the same
  order: returns the stored seqs), a conflict (some ids stored, or other
  content: `ErrConflict`), an erased session, the token (`ErrFenced` for an
  older epoch, another create, a released or an expired lease, even with
  no new claim), then `after` (`ErrStaleSeq`), then the room rule (§10,
  `journal.CheckBatchRoom`). All or nothing; the store keeps the batch's
  reserve and open turn.
- `Renew(token, ttl)` extends the lease on the store's clock; `Release(token,
  next wake)` ends it and sets the next wake (only on an empty inbox).
- The worker runs a local monotonic timer from each Claim or Renew, treats
  the lease as lost at `ttl × (1 − 0.1)`, and renews in the background before
  half of it is gone, also while a model call or tool runs. A Renew that has
  not returned by the lost point self-fences the worker: it cancels every
  running tool's context and stops dispatching.
- Fencing stops a stale writer's records, never its calls. A handler's
  answer after self-fencing goes through the inbox as a late answer.
- An append whose outcome is unknown (the store did not answer) stops the
  writer without Release; recovery waits for the lease to lapse.
- `Due(before)` (the `Wakes()` index, which `thread.NewWorker` needs) returns sessions whose wake
  time has passed and whose lease is not live, so a session whose writer
  died is woken once its lease lapses.

Every time rule (lease expiry, wait deadline, grant expiry)
uses the store's clock, never the worker's.

## 12. The decision MAC

A signed decision stores `sig {alg, key_id, value}` in its head. `alg` is an
open set; the only value built is `hmac-sha256-2` (`hmac-sha256`, the scheme
before weft 0.29, did not hold the call and is refused). The MAC is
HMAC-SHA256(key, input), hex-encoded, where the input is these fields in
order, each written as its decimal byte length, `:`, its bytes and `;`:

1. the tuple tag `weft.decision.v5`
2. namespace
3. session id
4. wait id
5. target step
6. rev, in decimal
7. commitment (the wait's)
8. outcome
9. `not_after` in the canonical timestamp form (quoted, as JSON writes it),
   or empty
10. the `h1` hash of the decision payload, or empty when there is none
11. `always` when the approval also grants the tool for the future, or empty
12. the approver class the decision was offered under, or empty
    (`thread` signs none: its decisions leave 9 and 12 empty)
13. the name of the tool, as shown to the approver
14. the `h1` hash of the arguments as shown, in the form below
15. how many approvers the call needs, in decimal

Fields 13 to 15 are not stored: the verifier takes them from the call it is
about to decide on or run, so a signature over another call does not verify.
The form of the arguments keeps every value and drops what a program that
parses and prints JSON may change: members sorted by name, no space, an object or
list written with its count, a string or number with its byte length, a
number by its exact value (`7.50`, `7.5` and `75e-1` are one). Arguments that
are no JSON, name a member twice or hold U+FFFD are taken byte for byte
(`plainArgs` in `internal/engine/shown.go`).

A wake verifies a decision when it applies it, and the recorded approvals of a
call again before the call runs. On a session that takes signed decisions
only, a decision an approval rule made carries as its payload `{"mac"}`, a MAC
over the same call under the session's secret.

So an edit's arguments, a resolve's result, a deny's reason and a
grant-creating approval are signed too, and a one-time approval cannot be
replayed as `always` or under another approver class. Length prefixes mean
no two tuples share an input. The MAC authenticates a decision to the
host that holds the key; the key is symmetric, so any process holding it
can sign, and a signature is no proof to a third party. A decision is bound to one request: the wait
id is per request, and the commitment covers the arguments the decider was
shown. The commitment is keyed with the session's secret, so it also binds the
decision to this session and not to another one created later under the same
id: a worker counts a signed decision only when its signed commitment is the
one the session's secret makes of the waiting call's arguments.

## 13. The store

`journal.Store` (the method docs in `journal/store.go` are
the reference). Every argument is plain data. A store keeps envelope and
header bytes as written, acknowledges a write only when it is durable
(SQLite: WAL with `synchronous=FULL`), and assigns `seq` inside the append
transaction.

| Method | Contract, in short |
|---|---|
| `Create(header)` | Validates and stores the header; `(namespace, id)` taken is `ErrExists`. |
| `Import(export)` | Creates a session from an export, keeping `seq`, `epoch`, `at`, `prev` and bytes exactly, with the export's reserve and open turn; checks format first, then canonical form, dense seq, unique ids, non-decreasing epochs, the chain (which cannot show a change of the last record, §14) and the caps (the reserve beside the records within `MaxSegmentRecords`, the open turn id within `MaxOfferFieldBytes`). All or nothing. |
| `Stat(session)` | Head seq and hash, epoch, `gen`, `min_reader`, status (`open`, `erased`), holder, lease expiry, wake time, reserve, open turn, incarnation, inbox seq. The incarnation names one life of the key and is opaque, a value readers only compare. Its contract (conformance row `incarnation`): non-empty; new at every Create and Import whatever `gen` the header names, and never one the key had before, so a delete and re-import of other payload bytes is told apart; the same for that life through Offer, Claim, Renew, Append, Release and Erase, from every handle and process on the store; equal on `Stat` and on a claimed lease; revealing nothing of the lease token (it contains neither the token nor the session's nonce). A store that keeps the session's nonce (minted at Create and at Import) meets it with `journal.IncarnationOf`, as memstore and sqlitestore do; a store with its own id for a life may use that. The inbox seq is the newest inbox row's seq, so two offers in one millisecond differ. Both are store state, not stored bytes: no envelope, header or export field. |
| `Read(session, after, limit)` | Records in seq order, envelopes exactly as stored. |
| `Claim`, `Renew`, `Append`, `Release` | §11. |
| `Offer`, `Inbox` | §10. |
| `Erase(session, record)` | Appends the erasure record, marks every earlier payload erased, drops inbox bodies, ends the lease. Unfenced. |
| `Delete(session)` | Removes the session; a missing one is not an error; a recreate gets a new nonce, so old tokens stay fenced. |
| `List(query)` | One namespace, in id order, paged by id, optionally by lineage parent; an entry `{key, format, header}` for every session, readable or not; no total count. |
| `Wakes()` | The `Due` index, or nil: the format does not need it, `thread.NewWorker` does. |

Every method that reads a stored header (Stat, Read, Claim, Offer) refuses
one that is not format 8 with `*FormatError`. weft ships two stores:
`journal/memstore` (in-process, transactional) and `journal/sqlitestore`.
A third-party store proves itself with `journaltest.Suite` (the conformance
rows) and `journaltest.Kill` (the engine's kill-at-every-boundary suite);
`make extstore` builds one from outside the module.

## 14. The export form

Canonical jsonl, one line per item, read back by `Store.Import` byte for
byte:

```
{"header":{…},"min_reader":1,"op":"create","open_turn":"t:…","reserve":4}
{"envelope":{…},"op":"record","payload":{…}}
```

The envelope bytes are spliced in as stored; the payload sits beside them,
outside the hashed envelope. `min_reader` and `reserve` are omitted when
0, `open_turn` when empty. The export carries `min_reader`, the reserve
and the open turn but not the
inbox, the lease or the wake: an imported session is released, with no wake
and an empty inbox. An export that ends in an erasure record imports
erased.

The export does not name its head (no head seq, no head hash). `Import`
checks each record's envelope through the next record's `prev`, so a
changed envelope of the last record, and whole records missing at the end,
are not found; nor is a changed payload (§8), and `min_reader`, `reserve`
and `open_turn` are taken as given. A host that needs to know keeps a
checksum of the file beside it, or the head seq and hash (`Stat`), which
cover no payload.

## 15. Errors

Store and record errors are sentinels in package `journal`, matched with
`errors.Is` (`*FormatError` and `*CapError` with `errors.As` too):
`ErrExists`, `ErrNotFound`, `ErrFenced`, `ErrStaleSeq`, `ErrConflict`,
`ErrEmptyBatch`, `ErrLeaseHeld`, `ErrInboxNotEmpty`, `ErrBadOffer`,
`ErrBadClaim`, `ErrSessionTooNew`, `ErrCorrupt`, `ErrErased`, `ErrFormat`,
`ErrCap`, `ErrBadRecord`, `ErrNoDeadline`, `ErrNotCanonical`,
`ErrUntaggedHash`, `ErrUnknownHashTag`, `ErrBadHash`, `ErrNoSalt`,
`ErrBadID`. Their messages start with `journal:`. `thread` re-exports the
ones a host meets under its own `thread:` text, and each matches the
journal sentinel both ways.

`*FormatError` names the format it found. A weft 0.25 SQLite file opened by
`thread.SQLite` is refused with `sqlitestore.ErrLayout` wrapping
`*FormatError{Got: 7}`; a header with no `format` key reads as `Got: 0`.
Either message says to finish open work on weft 0.25.
