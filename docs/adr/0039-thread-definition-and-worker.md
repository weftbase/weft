# ADR 0039 — Thread definition and worker: one door to sessions, one runner

- Status: decided (2026-12-20; built in weft 0.27). Amends ADR 0011
  (the session API), ADR 0021 (where approvals are answered and told),
  ADR 0022 (children) and ADR 0034 (the doors the API opens on format 8).
- Depends on: ADR 0034 (format 8: the inbox, the per-wake lease, `Due`
  and `Wake`), ADR 0036 (turn handles).

## Context

Under format 8 every write is an inbox row and only a wake writes the
journal, yet the 0.26 API still had the shape of the format-7 one. A
session was opened with its agent and every runtime option
(`thread.Create`, `thread.Open`, `Continue`, `Close`), so a front end
that only sends and reads had to rebuild the agent and repeat every
option, and a process that forgot one ran without it. Two runners
existed: a Session's own goroutine and `Host`, which served one
top-level agent and took its options again (`HostSession`). Children
were started by a separate package (`thread/pool`) that kept a state of
its own. Session options were split across the session, the host and
the store (keys, keyring, lease TTL and clock were per session). A
queue-fed or serverless deployment had to learn which of these to call
in which process.

## Decision

1. **Three kinds of types.** A *value* is plain data with no I/O
   (`Definition`, `SessionInfo`, `Result`, `ToolApproval`, `ChildInfo`).
   A *handle* is an id plus the Storage: no I/O when made, no cached
   state, every verb takes a ctx (`Session`, `Turn`,
   `ToolApprovalHandle`). A *runner* executes: `*weft.Agent` in process,
   `*thread.Worker` durably. A value never acts, a handle never caches,
   only a runner runs.
2. **A definition is a named, validated value.**
   `thread.Define(name, agent, opts...) (*Definition, error)` takes no
   ctx and no store and checks the name and every option at once
   (`ErrBadInput`). It holds every session option: approvals,
   compaction, helpers, limits, `ModelTimeout`. Options are not stored:
   a session's header records only the definition's name (`ext.agent`)
   and the flags that only tighten (`require_signed`). Every process
   serves the same definition; `Aliases` lets a renamed definition, or
   a 0.26 session named by its agent's `core.Name`, resolve.
3. **The Storage holds what every session on it shares:** the journal
   store, one cache, the key material (`Keys`, or
   `InsecureDerivedKeys` outside memory), the approver keys, the lease
   TTL, the clock, the default `Actor` and `OnApproval`. No session has
   a keyring, lease or clock of its own. The Storage's one method that
   writes a session is `Import` (it copies an export's bytes); every
   other write is a Session's or a Worker's.
4. **One door.** `store.Session(key)` is a reference. Creating is a
   verb on it: `Start(ctx, def) (created bool, err error)` writes the
   header in one store call, attaches (`false, nil`) to a session of
   the same definition or an alias, and refuses another
   (`ErrDefinitionMismatch`). Every other verb of a session never
   started is `ErrNotFound` (`Delete` succeeds). Delete, erase and export are session
   verbs; the Storage lists (`Sessions`) and imports.
5. **The Worker is the one runner.** `NewWorker(store, defs...)` serves
   the definitions given and their helpers' (the tree, one name each);
   a session runs the definition its header names. `Run` serves every
   due session (in-process offers at once, a `Due` sweep on the
   Storage's clock as the backstop); `Wake(ctx, key)` runs one wake for
   a queue or a push trigger and returns `again` when its
   `WakeBudget` ran out with work left; `Due` lists what is due. There
   is no `OnDue` push: a queue-fed fleet calls `Due` periodically.
   `Host`, a Session's goroutine, `Continue`, `Close` and `ManualWake`
   are removed.
6. **A turn's outcome does not depend on the worker.** What changes a
   turn's result is the definition's (`ModelTimeout` included); what is
   the worker's is how it is served (`Concurrency`, `ShutdownGrace`,
   `WakeBudget`). A `WakeBudget` needs every served definition's
   `ModelTimeout` to fit it.
7. **Not servable is one class.** A session a Worker cannot serve
   (unknown definition, other keys, no approver keys for a signed
   session, a budget too small, damaged, too new, another format) is
   refused with an error matching `ErrNotServable`, before any claim
   when its header shows the cause (else once the wake reads the
   records, as for damaged ones); a queue dead-letters it. Every other wake error is transient.
8. **A write nobody can run fails.** A write through a Storage on which
   no Worker was built fails with `ErrNoWorker` before any store call,
   unless the Storage says the Workers live elsewhere
   (`ExternalWorkers()`). The check is per Storage, not per definition:
   checking the definition would cost a read before every write.
9. **Children are the session's.** A helper (`thread.Helper`) binds a
   child definition as a tool of the parent's model; code delegates
   with `Session.Delegate(ctx, def, task, IdempotencyKey(k))`; both
   start child sessions at depth 1, listed by `Session.Children` and
   driven by their `Turn`. Orchestration keeps no durable state of its
   own: it reads sessions through the Storage's views only
   (`make layering` holds this). `thread/pool` is removed.

## Consequences

- A front end starts, sends, reads and answers with no goroutine and no
  agent; any process with the Storage can do it. Workers can be one
  process, a fleet with `Run`, or queue consumers with `Wake`, with the
  same definitions and no other change.
- A session's behaviour comes from its definition alone, so a restart
  cannot drop an option, and a change to a definition meets an open
  turn as an `adopt` record (ADR 0034, J13).
- Hooks (`OnApproval`, approval rules, compaction hooks) and manual
  compaction (`Worker.Compact`) run where a Worker runs, never in a
  front end.
- A wake reads one header and every session option comes from code,
  so serving a definition from two processes that disagree is the
  host's bug; weft cannot detect it (docs/limits.md).

## Rejected

- **Storing the options with the session.** Most options are Go values
  (models, hooks, rules); storing some and not others would make a
  session's behaviour depend on which were stored.
- **`MustBeNew` on `Start`.** `created` answers "was it new"; a request
  that must create once is keyed by its `Send`.
- **A runner per Session.** It made a session's liveness depend on the
  process that opened it, and a front end on goroutines it did not
  need.
- **`OnDue`, a push of due keys.** The store has no change feed; a
  hook in one process could not see offers written by another. `Due`
  is the one source; `Run` sweeps it.
