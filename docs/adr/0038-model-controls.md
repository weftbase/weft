# ADR 0038 — Model controls over a helper's tasks; a model never decides an approval

- Status: decided (2026-12-19). Model-visible texts (AGENTS.md rule 5).

## Context

An `Async` helper call answers with a receipt naming its child session
and the child runs on. Its model could do nothing more with that task:
read its state, take its answer, redirect it or stop it. Host code had
to write such tools itself. Whatever the model is given, it must never
be able to approve a call: a child's approvals belong to a person.

## Decision

1. `thread.ModelControls(...Control)` on an `Async` helper adds one tool
   per control beside the helper: `<helper>_status`, `<helper>_result`,
   `<helper>_steer`, `<helper>_cancel`. `Control` is a closed set of
   those four; no value decides an approval. Each takes `{"id"}`, the
   child session id, which is the id the receipt line names (the 0.26 line's
   receipts too); steer also `{"message"}`.
2. A control is an ordinary tool call of the parent's wake: the parent
   records its intent and its result, no other record. Status and result
   read the child through the Storage's views (`ReplaySafe`). Steer and
   cancel offer a row to the child from the parent's reserved sender
   (`ReplayKeyed`): steer keyed by the parent's model step that made the
   control call, so one steer per child per model step reaches the child
   (a second one of the same step with another message offers nothing
   and says so); cancel under the child step's cancel key (the row a
   cancel of the parent's turn forwards). A re-run after a crash offers
   the same row.
3. A control reaches only the children of this session's own calls of
   that helper whose header's lineage names that call. Every other id
   reads `SUBAGENT_UNKNOWN`; the text tells nothing of where the id
   came from, except on a fork, where a task the origin started (a
   receipt the fork copied) says it belongs to the origin session. The
   lineage is read only after the id matched a call of the session's
   own, so an id of another session costs the same reads as one never
   minted.
4. A `decision` or `grant` row whose sender is a reserved `weft:` sender
   (a session the engine speaks for, so anything a model's tool could
   cause) is evidence only: consumed as an `inbox` note with no reason,
   applied to nothing, counted by nothing. No new cause code: no engine
   path offers such a row, so there is no reason to tell a reader beyond
   the row itself.
5. A task whose child does not hold the parent's input yet (waiting
   for a `MaxChildren` slot, or created and its input not offered yet)
   cannot be steered or canceled: both say it has not started and offer
   nothing. No row of format 8 means "settle this queued call"; reusing
   the cancel row for it would give an existing row a second meaning,
   which a fleet running mixed versions would read two ways. The task
   starts when a slot frees, and can be canceled then.

## The texts

| Text | When |
|---|---|
| `task <id>: queued: it waits for a free slot and starts when another task ends` | status: the child is not created yet, or holds no input yet |
| `task <id>: queued: it has not started yet` | status: the child exists, its turn not begun |
| `task <id>: running` | status |
| `task <id>: awaiting_approval: it waits for a person to approve one of its tool calls` | status |
| `task <id>: finished[; read its answer with <helper>_result]` | status (the clause when the helper has the result control) |
| `task <id>: failed: <cause>` / `canceled` / `gone: it was erased or deleted` | status |
| `<status line>; it has no result yet` | result before the task ended |
| the child's final text | result once finished, every time |
| `SUBAGENT_FAILED: …` / `SUBAGENT_CANCELED: …` / `SUBAGENT_GONE: …` | result once failed, canceled or gone: the text a sync call reads |
| `message offered to task <id>: it reads it at its next step, unless it ends first` | steer offered; the child reads `[from the parent agent] <message>` |
| `task <id> has a message from this step already: one message per step reaches a task; send the next at a later step` | a second steer of the same model step with another message: nothing offered |
| `cancel requested for task <id>: it stops once its running tool calls finish` | cancel offered |
| `SUBAGENT_ENDED: task <id> has ended (finished\|failed\|canceled); the message was not delivered` / `…; there is nothing to cancel` | steer, cancel of an ended turn (error) |
| `SUBAGENT_GONE: task <id> was erased or deleted` | steer, cancel of a gone task (error) |
| `task <id> has not started: it waits for a free slot; the message was not delivered: send it once the task runs` | steer of a task not created yet (error) |
| `task <id> has not started: it waits for a free slot and cannot be canceled before it starts; cancel it once it runs` | cancel of a task not created yet (error) |
| `SUBAGENT_UNKNOWN: no task "<id>" was started by <helper> in this conversation` | any control, an id of no own call of the helper (error) |
| `SUBAGENT_UNKNOWN: task "<id>" was started before the fork; it belongs to the origin session` | any control on a fork, a task its origin started (error) |

Pinned by `thread`'s `TestModelControls*` tests and, for decision 4,
`internal/engine`'s `TestModelIssuedDecisionNeverApproves` and
`TestModelIssuedGrantNeverApproves`.

## Consequences

The model polls with status; nothing wakes it when a task ends. Its
polling is bounded by `MaxSteps`, `UsageLimit` and `DetectLoops` like
any tool loop. Its steers are bounded per child: at most one per model
step of the parent, so at most `MaxSteps` per turn. A steer that meets the end of the child's turn before the
child reads it is kept as evidence in the child; the model was told
"unless it ends first".
