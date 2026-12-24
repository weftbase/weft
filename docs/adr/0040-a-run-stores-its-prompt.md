# ADR 0040 — A run stores its prompt: text and values at its start

- Status: decided (2026-12-24). Amends ADR 0034 (journal format 8: reader
  level 3, new members of the turn records).
- Depends on: ADR 0034 (the envelope and payload split, `min_reader`,
  `adopt`), ADR 0036 (turn handles).

## Context

The instructions of a run came from the program: every model call was sent
`Worker.System`. That is one text for every session. Instructions with
values in them (the customer's name, a plan) differ per session and per
run, and a run can be long: it waits for an approval, is killed and goes
on elsewhere, or outlives a deploy. A text made again at each wake would
change in the middle of a run, and nobody could say later what the model
was sent.

## Decision

1. **Made once, stored, then used.** When a run starts, the worker makes
   its text and writes it in the turn start's payload (`system`) with the
   values it was made from (`values`) and the defaults used (`defaults`).
   Every model call of the run, on any worker, is sent the stored text.
   The start's head names the prompt and its version (`prompt`), nothing
   else.
2. **Values travel on messages.** `values` is a member of the message's
   payload, from the inbox row to the record. A start with a prompt holds
   all the values set for the run, so the fold finds the current ones on
   the current branch and nothing else stores them: a rollback, a branch
   or a fork needs no rule of its own.
3. **One place starts a run.** A message, a queued message, an interrupt
   or rollback and a subagent's report all go through one function, so none
   can forget the prompt.
4. **A failure is a run that ended.** When the text cannot be made or does
   not fit, the start and its end (`model_error`, cause `prompt`) are one
   append. A start alone would be asked for its text again on every wake.
   The failed start names no prompt, since it stores no text, and keeps the
   message's good values. No value can fail a later run for good: one the
   prompt does not take never replaces a good one, a clear (`null`) always
   counts, and the set never grows over its cap.
5. **Reader level 3.** An older worker would send its own instructions
   with the run's next call. A record with `prompt` in its head raises
   `min_reader` in its own append. A session with no prompt stays where it
   was, and its records keep their bytes.
6. **No hash of the text.** A plain hash of a short text with a name in it
   can be guessed, and it would survive an erase. `agent_rev` takes the
   prompt's name and version; a model result's `req.sys` takes the version,
   the run id and the tools' prompt texts.
7. **A run is compared under its own version.** The stamp Plan compares an
   open run with is made from the run's stored prompt, not the program's.
   A new version of the prompt counts from the next run and writes no
   `adopt`; a changed tool still does.
8. **An open run with no stored text gets one with an adopt.** It began
   under plain instructions, and the program now has a prompt. The text is
   made once, from the values set when the run started, and stored in the
   `adopt` record with the prompt's name and version. If it cannot be made
   the run ends failed as at a start, with no `adopt`, and its open calls
   are closed as a cancel closes them. A run that is canceled, held or
   already answered is left alone: it sends no text any more.

9. **Strict only behind the reader level.** `values` on a message, a steer
   or a start with no prompt may come from a later weft; an unknown shape
   there fails its run and never the read of the session. A start or
   adopt with `prompt` is guarded by level 3 and read strictly.
10. **A value the version cannot use is kept.** `values` carries it on and
   `defaults` says what the text used, so going back to the older version
   finds it.

11. **A child's values are its parent's, frozen.** A subagent call's `child`
   intent holds the values the subagent's prompt declares, copied by name from
   the run's stored defaults and values, less those of a type that prompt
   does not take (they count as not set, as in the session's own runs), so
   the child is the same whichever program creates it. No level is raised
   for it: a run that has values to give raised it at its start. A delegation by code has no record in the
   parent, so the child's first message is the one record of its values, and
   a repeat of the call is judged by its task alone.
12. **A failed run names its prompt on its end.** Its start stores no text and
   names none. The end's head has the name and the version, at no reader
   level: it is for reading, and an older reader ignores it.

## Consequences

- An erase removes the values and the text with the other payloads.
- A session that ran one prompt is closed to weft before 0.29, also after
  the program stops using a prompt; so is a fork of it.
- A start's payload is larger by the text, at most 256 KiB, read back with
  the session.
- A message near the 2 MiB record cap leaves no room for a text: its run
  ends failed and the session goes on.

## Rejected

- **Storing the values and making the text again.** Another build, or a
  prompt file no longer deployed, would make another text.
- **A record of its own for the prompt.** Two records to keep in step, and
  one more critical kind, for what always belongs to one start.
- **A keyed hash of the text.** It says only that two texts are equal, which
  the version, the run id and the tools already say.
