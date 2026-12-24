# ADR 0037 — A steered or refused message's record names its turn

- Status: decided (2026-12-14); amends ADR 0034 (the `steer` and
  `inbox` note heads of format 8) and ADR 0036 (decision 1, the one
  exception to interchangeable turn handles).

## Context

`Send` mints a turn id for each message and puts it in the message
row's head (`turn_id`). A message the `BusySteer` policy delivers into
the open turn, or one the writer refuses (`BusyReject` after a race, a
row that does not decode), starts no turn of its own: the record that
consumes its row is a `steer` (whose `turn_id` is the open turn) or an
`inbox` note, and each named the row by its store-assigned seq
(`input_id`) only. So only the handle `Send` returned, which knew its
row's seq, could tell what became of the message; `Session.Turn(id)`,
in this process or another, read `ErrNotFound`. A handle that caches
nothing cannot know the seq.

## Decision

1. `SteerHead` and `NoteHead` carry one more optional key,
   `message_turn_id`: the turn id the consumed message row's head names.
   The writer sets it on a steer that consumes a message row (a steer
   row mints no turn and carries none) and on a note whose `reason`
   refuses a message (`busy`, `input`); it is omitted everywhere else.
   The inbox row is unchanged: its head already holds the minted id.
2. `thread` reads a message consumed into no turn of its own from the
   record naming its turn id: `TurnSteered`, or `TurnFailed` with
   `ErrBusy` or `ErrBadInput` by the note's reason. A `*Turn` holds the
   session and the turn id only; the handle `Send` returns and
   `Session.Turn(id)`'s are interchangeable.
3. The format stays 8 and `min_reader` is not raised: every head
   decoder accepts keys it does not know (format rule, §4 of
   `docs/journal-format.md`), so a reader built before the key reads
   these records as before.

## Consequences

- A record written before the key names no message turn: a handle from
  the message's id reads `ErrNotFound` for it. Nothing is guessed from
  the row seq.
- Export, Import and Fork copy heads byte for byte, so the key travels
  with its record: a fork holds it for a message consumed at or before
  its fork point, and holds nothing of a message sent after it.
- No fold state is added: the read scans the records of a view, as it
  did by row seq.
