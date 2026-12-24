# ADR 0036 — Turn handles: one wait, one state, a steer and a cancel per turn

*(Amended by [ADR 0037](0037-message-turn-id.md), 2026-12-14: the `steer` and `inbox` note records name the consumed message's turn id (`message_turn_id`), so decision 1 has no exception: `Session.Turn(id)` of a steered or refused message reads what the handle `Send` returned reads.)*

- Status: decided (2026-12-14); amends ADR 0019 (`weft/thread`'s
  steering policies) and ADR 0022 (`thread/pool`'s delegation states).

## Context

Under format 8 (ADR 0034) every write is an inbox row and a turn's
state is in the session's records. The 0.26 handle still carried
in-process state of its own: `Wait`, `WaitContext`, `Done`, `Next` and
`Session.WaitIdle` each waited a different way, a handle was settled
by the Session that made it (and failed with `ErrClosed` when that
Session closed), the cancel of a turn was the end of `Send`'s context,
and a turn's state had two types (`thread.TurnOutcome`, `pool.State`).

## Decision

1. A `*thread.Turn` is the session and the turn id. Every verb reads or
   writes the storage, so a handle works in any process;
   `Session.Turn(id)` makes one with no I/O. The one exception is a
   message consumed into no turn of its own (`BusySteer`, a
   `BusyReject` refusal): the record that consumes it names its inbox
   row, so only the handle `Send` returned reads it `TurnSteered` or
   `ErrBusy`; a handle from the id reads `ErrNotFound`.
2. `Turn.Wait(ctx)` is the only wait. It returns a `thread.Result`
   (`State`, `Run`, `ToolApprovals`) once the turn is at rest: ended,
   or awaiting approval with no decision or cancel recorded and not yet
   applied. It runs on the caller's goroutine and wakes on the
   session's changes (`Views.Follow`). A Session's `Close` does not end
   it.
3. `thread.TurnState` is the one state type, of a session's turns and
   of a pool child's turn (`pool.Receipt.State`); a child session gone
   is `Receipt.Gone`, a `thread.ChildGone`.
4. `Send`'s context bounds the write only. `Turn.Cancel` cancels, under
   a row key derived from the turn (`"cancel:"` and its id), so a retry
   from any process is one fact; a queued turn is dropped.
5. The busy policy is per `Send` (`thread.BusyQueue`, … each a
   `SendOption`); there is no session default.
6. `Turn.Steer` of a turn that has ended is `ErrTurnEnded` and offers
   nothing (ADR 0019 deferred it into a follow-up turn). A steer that
   races the end (offered while the turn was open, found ended by the
   wake) still becomes a follow-up turn on a top-level session; a pool
   child keeps it as evidence. `Session.ClearQueue` is gone: cancel
   each queued turn.
7. A settled delegation's `pool.Cancel` or `Forward` is an error
   wrapping `thread.ErrTurnEnded`; `*pool.StateError` is gone.

## Consequences

- No goroutine runs per Session or per handle: the wake times of a
  Storage's sessions are one heap with one timer per clock.
- A host or a client in another process waits on a turn by its id.
- Turn events (`Turn.Events`) are read from the turn's records, in any
  process; token deltas reach only the readers on the Storage whose
  Worker runs the turn (amended in 0.27: see thread-operations.md).
