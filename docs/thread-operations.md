# Running `weft/thread`: the operator's and host's guide

What a person who deploys, hosts, backs up, restarts and debugs sessions
needs to know. The godoc is the API reference
(`go doc github.com/weftbase/weft/thread`,
`…/journal`). [ADR 0034](adr/0034-journal-format-8.md) is the design
record of format 8, the step journal every session is written in. The
[documented limits](limits.md) list what format 8 does not do yet; this
page points at them and does not repeat them.

`weft/thread` and `weft/journal` are pre-1.0 and **not frozen**: the API
and the stored format may change between minor versions, and the
CHANGELOG says how. What holds today is how a reader behaves when it
meets something it does not understand: it refuses (§13), it never
guesses.

## 1. The model in one paragraph

A session is a journal of records in a **Storage**. Every write a
program makes (`Send`, an approval's answer, `Grant`, `Steer`, `SetInfo`, …) is a
row offered to the session's **inbox**: durable when the call returns,
needing no lease. The work happens in a **wake**: claim the session's
lease, read and fold its records, run what they call for (model steps,
tool calls, approvals, the busy policy, compaction), append what
happened, and release the lease with the session's next **wake time**.
A wake after a crash recovers from the records alone: there is no
separate recovery call. Any process may wake any session at any
moment; the lease makes a second wake a no-op. A process keeps nothing
it cannot rebuild from the storage, so a restarted worker is just a new
process.

**Definitions.** `thread.Define(name, agent, opts...)` builds a
`*thread.Definition`: a named, immutable session blueprint (the agent,
`ApprovalExpiry`, `RequireSignedDecisions` and the session options),
checked at once and with no I/O. The name is a
durable identifier, like a table name: a session's header records it
(`ext.agent`), and the definition whose name or `Aliases` entry equals
it serves the session. A session created by the 0.26 line (unreleased: `main` between v0.25.0
and v0.27.0) recorded its
agent's `core.Name` there: define it under that name or list the name
in `Aliases`. Two applications sharing one store need distinct names.
Every option of a session is the definition's:
the approval and grant options, `Compaction` (one `CompactionConfig`),
`Subagent`, `MaxRestarts`. Given twice, the last one wins
(subagents add up).

**Sessions.** `st.Session(key)` is a reference to one session: no I/O,
nothing cached, so any number of references to one key, in any process,
are interchangeable. `s.Start(ctx, def, opts...)` creates the session
from `def` in one store call (its header, recording `def`'s name and,
under `RequireSignedDecisions`, that only signed decisions decide, and
its `Title`, `Metadata` and `PublicID` as its first records) and reports
`true`; when the session exists under `def`'s name or one of its
`Aliases` it attaches and reports `false`, and under another definition
it fails with `ErrDefinitionMismatch`. Of two racing Starts exactly one
reports created; a retry of a Start that created reports `false`, so a
host seeds a new session with a `Send` that carries an `IdempotencyKey`, never
on `created`. Every other verb of a session never started fails with
`ErrNotFound`. A `Worker` (section 5) runs a session under the
definition its header names.

## 2. Stores

| | `thread.Memory()` (`journal/memstore`) | `thread.SQLite(path)` (`journal/sqlitestore`) |
|---|---|---|
| Where | the process's memory; gone when it exits | one SQLite database file holding every session |
| For | tests and single-process programs that need no durability | production |
| Processes | one | a few, on one machine, sharing the file (see below) |
| Due | yes (`Wakes()`) | yes (`Wakes()`, an index on `wake_at`) |

**SQLite.** The driver is `modernc.org/sqlite` (pure Go, no cgo). The
file runs in WAL mode with `synchronous=FULL`, so a write is
acknowledged only once it is durable, and `secure_delete` is on (§11).
Beside `<file>` live `<file>-wal` and `<file>-shm`. Every write is one
`BEGIN IMMEDIATE` transaction; a writer that finds the file locked waits
up to 30 s (the busy timeout) or until its `ctx` ends, instead of failing
at once. weft sets no file
mode: the file is created with the process's umask, so set the umask or
the directory's mode yourself. The tables are `meta`, `sessions`,
`records` and `inbox`; `meta` names the schema version, and a file of
another layout (another schema version, a foreign database) is refused
with `sqlitestore.ErrLayout` and left unchanged. There are no
migrations: a schema change ships with a format change, in the
CHANGELOG. A weft 0.25 thread file is refused with a `*FormatError`.

**Several processes on one file.** SQLite takes one writer at a time, for
the whole file, and its lock is no queue. All processes together commit
at most what one alone would (100 to 350 writes a second on the disk we measured,
one fsync each), so another process adds isolation, not speed. Within a
Storage the writes queue. Between processes a waiting writer asks for the
lock every 1 to 2 ms, and a process that writes without a pause leaves the
file free for 2 ms every 100 ms, so the others get their turn. Measured
beside a process that never stops writing (commits of 3 to 9 ms), a lease
renewal waited 0.06 s in the median and 0.9 s at worst; between two such
processes, 0.1 s and 2.1 s. Before weft 0.29 it waited 3 s and more, and
could lose its lease: update every process that shares a file, for an
older one leaves no gap. Each further process that is always writing makes
the wait longer, so keep them few, and leave `LeaseTTL` at its default of
30 s or above: a wake has 0.4 of it to renew.

A `*thread.Storage` is opaque: it holds the journal store, the one
cache every Session, Worker, child and fork on it reads sessions through,
the key material and the clock. Its one method that writes a session is
`Import`, which copies an exported session in; every other write goes
through the engine. `thread.SQLite` returns one the
caller closes (`Close` closes the database; it is idempotent). No store
call starts once `Close` has run: a call in flight either completes or
fails with `ErrClosed`, and every later one fails so. A wake running a
tool when `Close` runs lets the handler finish, writes nothing of its
result, and a `Wait` on that Storage returns an error wrapping
`ErrClosed`; the turn stays open in the session, and a Worker on a
Storage over the same store resumes it once the lease has lapsed. Several
Storages, in one process or several, may open the same file.

**Keys.** Every session's keys and commitments derive from a secret
named by its header's `key_ref`. `thread.Keys(src)` names the
`thread.KeySource` (`Secret(ctx, keyRef)`, a key service) that holds
them; an error from it fails the call that needed the secret, and an
empty secret is refused with `ErrKeyMismatch`. Every header records a
key check of the session's secret (`ext.key_check`): `Start`, `Fork` and
every wake compare it with the Storage's secret for the session's
`key_ref` and refuse a mismatch with `ErrKeyMismatch` naming the
`key_ref`, before anything is written. Outside
memory a Storage without `Keys` is refused with `ErrKeyMismatch`
unless `thread.InsecureDerivedKeys()` is given: the secret is then
derived from the `key_ref`, which the header stores, so whoever reads
the store can derive it (limits L14). `thread.Memory()` needs neither.

<!-- compile -->
```go
st, err := thread.SQLite("app.db", thread.Keys(kms))   // kms implements thread.KeySource
dev, err := thread.SQLite("dev.db", thread.InsecureDerivedKeys())
```

**Clocks.** Every time rule (lease expiry, wake time, approval expiry,
grant expiry) runs on the **store's clock**. `thread.WithClock(c)` (a
`thread.Clock`: `Now` and `TimerAt`) on `Memory` or `SQLite` sets
it, and the engine's clock too: the local clock every Worker on the
Storage times its lease, tool deadlines, approval rules' bounds under a
`WakeBudget` and wake timer
with, and the cache's idle sweep. It is the only
clock: a session has none of its own. With `NewStorage` the store keeps
its own clock and `WithClock` sets the engine's only. Tests inject a
clock moved by hand; two processes with different clocks are two
Storages over one store; production leaves the wall clock. See the
limits page on the store clock being the only deadline clock.

**The cache.** A Storage reads sessions through one cache of their
folded records, checked against the store at every read, so a write
from another process is seen at the next read: an unchanged session
costs one `Stat`, one written since a `Read` of the new records and two
`Stat`s. `thread.CacheBytes(n)` bounds its memory (default 64 MiB),
counting each session's records and a fixed cost of about 2 KiB per
session, so it bounds the number of sessions cached too;
`thread.CacheIdleTTL(d)` drops a session no reader has used for `d`
(default 5 minutes). A session larger than the whole budget is served
and not kept, so every wake and read loads it whole; the Storage logs
that once per session at Warn, naming `thread.CacheBytes`.

**A third-party store** implements `journal.Store` (and `journal.Wakes`,
without which `NewWorker` refuses it), proves itself with `journal/journaltest`
([testing.md §11](testing.md#11-a-third-party-store-journaltestsuite-and-kill)),
and becomes a Storage with `thread.NewStorage(js, opts...)`: the store
keeps its own clock (`WithClock` sets the engine's only), and `Close`
leaves `js` to its owner. Postgres is deferred ([limits.md](limits.md)).

**Listing.** `st.Sessions(ctx, thread.SessionQuery{Namespace, After,
Limit})` yields one namespace's sessions in id order, from their
headers alone (`SessionInfo`: `Key`, `Definition`,
`RequireSignedDecisions`, `Parent`, `ForkOf`, `CreatedAt`; no records
are read, so `PublicID`, `Title` and `Metadata` stay empty:
`Session.Info` reads them). It costs one `List` per page of up to 100
and one `Stat` per session listed; the next page starts `After` the
last id seen. The iterator holds nothing between
values, and ranging it again starts a new listing of the same query. There are no title, metadata or parent filters:
a host that lists by title or metadata keeps its own index, fed from
`SetInfo` calls or from the records (`docs/record-contract.md`), and
`Session.Children` lists a parent's children. A session this build cannot
read is still yielded, with `SessionInfo.Unreadable` set (an error
wrapping `ErrSessionTooNew` or `ErrFormat`), so it can be found, exported
and deleted; the iteration goes on past it.

**Session keys as text.** A `SessionKey`'s text form is one URL-safe
token: the id alone, or `namespace~id` (`key.String()`,
`thread.ParseSessionKey(s)`, which refuses any other text with
`ErrBadInput`). It is a JSON string too (`MarshalText`,
`UnmarshalText`), so a queue message or a URL carries it. The tilde is
outside the id and namespace grammar (`[A-Za-z0-9._:-]`, alphanumeric
first), so `Start` refuses an id or namespace holding it and every
stored key has a text form.

**Moving a session.** `s.Export(ctx, w)` writes a session in the
canonical export form ([journal-format.md](journal-format.md)): its
header and every record as stored, erasure marks included.
`st.Import(ctx, r)` stores it whole in a Storage and returns its key
(the same head hash; a key the Storage holds already is `ErrExists`).
`Import` finds a file that ends in the middle of a line, and a record that
is missing, moved or has a changed envelope when another record follows it:
each record holds the hash of the one before. It does not find a changed
envelope of the last record, whole records missing at the end, or a changed
payload, since the export holds nothing to compare them with. To be sure
that a file is complete and unchanged, store a checksum of it when `Export`
returns, somewhere else than the file, and compare it before `Import`. A
host with the `journal.Store` at hand can keep the head seq and hash of its
`Stat` instead and compare them after the import; they do not cover
payloads.
Running the imported session needs the keys it was created under. A
session exported with work left is left due: a turn open (running, or
waiting on an approval or a child), a message queued, an `Async` subagent
call whose child may not exist yet, or, for a child session, an answer
its parent may not have. `Import` claims its lease and releases it at
once with the store's now as the wake time, so a Worker's next sweep
wakes it and its approval's expiry or child's deadline fires on the new
store. An export holds one session, not its children: import the child
sessions and their parent before a Worker runs on the new store. A
Worker that finds the child of a subagent call missing creates it anew and
runs the task again.

**Reading a session.** Every read takes a ctx and returns its error,
never an empty answer for a read that failed (`ErrNotFound` for a
deleted session, `ErrErased`, `ErrClosed`, ctx's error, the store's):
`s.Info(ctx)`, `s.Messages(ctx)`, `s.Usage(ctx)`, `s.Customs(ctx)`,
`s.Grants(ctx)`, `s.ToolApprovals(ctx)`, `s.UnknownCalls(ctx)`, `s.Path(ctx, id)`, `s.Status(ctx)`,
`s.Queue(ctx)`. Each reads through the Storage's cache: one `Stat` of an
unchanged session, and the records after the last one read when it
changed. `for c, err := range s.Children(ctx)` lists its child sessions
(section 9): one `Stat` of the session, one `List`, one `Stat` per child. `for e, err := range s.Entries(ctx)` yields every record as an
`Entry` (`Seq`, `ID`, `Parent`, `At`, `Kind`, `Phase`, `Step`, `Turn`,
`Actor`, `ActorKind`, `Status`, `Target`, `Label`; `Kind` and `Phase`
match `thread.KindTurn`, `thread.PhaseEnd`, …; heads and payloads are in
`s.Export`): `Parent` is the entry it follows in the session's tree,
`Target` the entry a leaf, label or pin record points at, `Label` a
label's name, and `Status(ctx).Leaf` the branch tip, so a reader
rebuilds the tree and the labels from `Entries` and `Status` alone.
`thread.After(seq)` resumes it after an entry;
`s.Watch(ctx, thread.After(seq))` follows one from any process, with
no lease: it yields the entries after `seq` (the `Seq` of the last
entry a reader saw; `After` past the session's head is `ErrBadInput`;
no `After` reads from the first record), then the new ones whenever
the session changes. It waits as `turn.Wait` and `turn.Events` do: at
once for a write through the same Storage, and through a `Stat` poll of
the session, within about a second, for a write through another Storage
over the same store, in another process or in this one (100 ms after
the last change, backing off to 1 s while the session is quiet; every
watcher and waiter of a session on one Storage shares one poll, and a
change of the lease alone, a wake claiming or releasing it, reads
nothing). It ends with its ctx's error when its ctx ends, and with
`ErrClosed` when the Storage closes. A reader needs no agent and no
Worker: `st.Session(key).Watch(ctx)` is enough. A watch follows one life of
the session: it ends with `ErrNotFound` once the session is deleted, or
deleted and created or imported again (even from an older export of
the same Gen), with `ErrDamaged` when a batch it reads does not chain
from the records it yielded, and with `ErrErased` after the records of
an erased session. The record kinds and their heads are
in [docs/journal-format.md](journal-format.md) and ADR 0034.

## 3. Durability and backups

A row is durable when the inbox call returns; a record is durable when
the append that wrote it returns. Nothing is rewritten in place except
by erasure (§11), which replaces payloads and keeps the records.

**Backups.** Two ways:

- **The SQLite file.** Copy it with SQLite's online backup
  (`sqlite3 sessions.db ".backup backup.db"`, or `VACUUM INTO`), never
  with `cp` while a process has it open: the WAL holds recent commits.
- **Per session.** `journal.Export(ctx, st, key, w)` writes the
  canonical export form (one JSON line per record, header first);
  `Store.Import` reads it back byte for byte (`journal.ReadExport`
  first). An export is also the format a third-party tool reads.

**Restore.** A store restored from a backup taken before a call's
intent was recorded can run that call again (a second charge). After a
restore, check the steps that were in flight when the backup was taken.
This is a documented limit (the restore gap).

## 4. Leases, TTL and wake times

**One writer at a time, per wake.** A wake claims the session's lease
for its own duration and releases it at the end; nothing holds a lease
between wakes. A `Session` holds no lease at all. Two Sessions, two
processes or two hosts may write the same session: their rows go to the
inbox, and whichever wake holds the lease applies them. A wake that
finds the lease held writes nothing and returns nil. A write by a wake
whose lease another wake has taken fails with `journal.ErrFenced` and
changes nothing; `Worker.Wake` acknowledges it with nil and the next
wake recovers.

**TTL.** `thread.LeaseTTL(d)`, a Storage option, sets the lease of
every wake of the Storage's sessions; the default is
`thread.DefaultLeaseTTL`, 30 s, and a TTL under a millisecond is
refused when the Storage is built (`ErrBadInput`; `Memory` panics). A wake counts its lease from the moment
it sent the Claim or Renew, on its own monotonic clock. It renews in the
background once half the TTL is gone, also while a model call or a tool
runs, so a model call longer than the TTL is fine. It treats the lease
as lost at 0.9 × TTL: it cancels its handlers' and model call's
contexts with `ErrLeaseLost`, writes nothing more, returns that error
(`Worker.Wake` passes it on: retry), and the next wake recovers. A host
that was suspended may learn it from the store instead, whose clock went
on: its write is refused, and `Wake` returns `ErrLeaseLost` too unless
another wake has claimed the session. (A wake that stopped on its own
timer does not look: it returns `ErrLeaseLost` in any case.) Choosing a TTL:

- A writer that dies holding the lease leaves the session idle until
  the lease lapses: the TTL is the worst-case takeover delay. A wake
  its host cut off (`ShutdownGrace`, a `Wake` whose `ctx` ended) ends
  its lease instead.
- The TTL must leave room for a store round trip well inside 0.1 × TTL,
  or a slow renew self-fences the wake. Tens of milliseconds are for
  tests on an idle machine only.
- Every worker of one session must use the same TTL (limits page).

**Wake time.** Each release states the session's next wake: now while
work remains, else the earliest deadline (an approval's expiry, a
child's answer due), else none. An inbox offer sets it to the store's
now. `Due` lists the sessions whose wake time has come and whose lease
is not live, so a session whose writer died becomes due once its lease
lapses.

## 5. Wake, Worker and Due

**One way to run sessions.** A `thread.Worker` is the only thing that
wakes sessions; a Session is a reference and runs nothing. A write a
wake applies (`Send`, an approval's answer, `Turn.Steer`, `Turn.Cancel`, `Grant`,
`SetInfo`, the records, …) through a Storage no Worker was built on
fails with `ErrNoWorker` before it writes anything: nothing in that
process would run it. `NewWorker` registers the Worker with its Storage
for the Storage's life, whether the process calls `Run` or only `Wake`.
A front end whose Workers live elsewhere (a queue consumer, another
service, a function invocation) builds its Storage with
`thread.ExternalWorkers()`; it then starts sessions, sends and reads
with no Worker and no goroutine. The check is per Storage: a Worker on
another Storage over the same store, in this process or another, does
not count. A Worker serves definitions: it runs a session under the
definition whose name or alias its header records (`ext.agent`), with
that definition's options (approvals, grants, compaction, run metadata,
subagents), and the sessions of every subagent definition of its tree. The keys,
the approver keys, the lease TTL, the clock and the `OnApproval` hook are the
Storage's. One Worker with `Run` is the pull shape, for a server; `Due` and
`Wake` are the push shape, for a queue consumer or a function invocation; both
may run against one store at once.

**Three ways to deploy.** Pick one per host; each has a compiled
example in package `thread`.

1. **One process: a front end and `Run`.** The process that starts and
   sends builds a Worker on the same Storage and calls `Run`. A reader
   of a turn there gets the model's text as it streams (token deltas,
   `Seq` 0) and its reasoning. Examples: `ExampleWorker_Run`,
   `ExampleTurn_Events_serverSentEvents`.
2. **A front end and worker processes that `Run`.** The front end
   builds its Storage with `thread.ExternalWorkers()` and no Worker;
   each worker process opens the same database and calls `Run`, whose
   `Due` sweep finds what the front end wrote. A reader in the front
   end (any process but the one whose Worker runs the turn) gets each
   step's text whole from its record, with a `Seq`: no token deltas,
   no reasoning. Example: `ExampleExternalWorkers`.
3. **Queue-fed or serverless: `Wake` and no `Run`.** The front end
   pushes a key to a queue after each `Send`; a consumer (or a
   function invocation) calls `w.Wake(ctx, key)` and acks, nacks or
   requeues by its result. Such a host also needs a periodic job that
   calls `w.Due(ctx)` and enqueues every key it lists, and it is
   required, not a safety net: nothing else wakes a child session, a
   child's answer to its parent, an approval's expiry or any other
   wake time, a session whose worker died mid-wake, or a delivery the
   queue dropped. Each parent-child hop then costs up to one
   interval of the job. Example: `ExampleWorker_Wake_queue` (its
   consumer runs the job; without it a child never finishes).

**Start once, then Send.** `Start` on a session that exists still reads
it to check the definition: a listing, a `Stat` and one call to the key
source, every time. Call `Start` once when the session is created (a
new conversation) and only `Send` on later requests; `Send` of a
session never started fails with `ErrNotFound`.

**Who sends.** One rule: every write takes an optional
`thread.Actor(id)`, else the Storage's (`thread.Actor(id)` as a
StorageOption, default `"thread"`); the exceptions are
`s.Erase(ctx, by)`, whose Actor is required and positional, and
`Delegate`, which refuses one (`ErrBadInput`): its task is recorded as
sent by the parent session. The writes
that take it: `Start` (its info records), `Send`, a `CommandOption`
verb (`Turn.Steer`, `Turn.Cancel`, `Grant`, `Revoke`, `Label`, `Pin`,
`AddRecord`, `AddMessage`, `ApplyCompaction`, `Uncompact`), `SetInfo`,
`Branch`, `Fork` (its own info records), an approval's answer and
`Worker.Compact`. One Storage serves
every user of a process: name the user on each write. An actor id is
the same across the retries of one write (the row's dedupe digest
includes it).

**Retries.** `thread.IdempotencyKey(key)` names a write within
(session, verb, Actor): the same key under another Actor, or through a
Storage whose default Actor differs, is another write (for `Send`, a
second turn). `Fork` and `Delegate` ignore the Actor when they recognise
a retry (the first call's creator is kept). It is 1 to 128
bytes of `[A-Za-z0-9._:-]` starting with `[A-Za-z0-9]` (a UUID or ULID;
`ErrBadInput` otherwise, before anything is written); only digests of it
are stored. `Start` takes none (the session key is the identity), nor
does an approval's answer (its approval, Actor and answer are). One rule
for every write:

1. Every write is one inbox row; the call returns once the row is
   durable, not once a Worker applied it.
2. With a key, a repeat from any process, before or after the row was
   applied, returns what the first call returned and adds nothing. The
   same key with other content or another target is `ErrConflict`,
   reading `thread: <verb> of "key": the IdempotencyKey was used before
   for a <verb> with other content`, and writes nothing.
3. Without a key each call is a new row, except `Turn.Cancel` and
   `Revoke`, named by the turn or grant they end. `Grant` and `Delegate`
   require a key.
4. A verb that checks the session first checks again on a retry and
   writes nothing when the check refuses. `ErrBusy` means retry with the
   same key once the turn ended. Any other refusal is final and does not
   say whether the first write applied; once the session is at rest
   (`turn.Wait`, `s.Status`), read: for `Turn.Steer` (`ErrTurnEnded`),
   `turn.FollowUp(ctx, <the steer's options>)` for the follow-up turn a
   steer that raced the end started, else the `steer` record in
   `s.Entries`; for `ApplyCompaction` and `Worker.Compact`
   (`ErrNothingToCompact`, `ErrInvalidCompaction`), the `compaction`
   record; for `Uncompact` (`ErrNoEntry`), the `leaf` record the undo
   wrote. A keyed `Branch` with `SummarizeAbandoned` is recognised before
   the summarizer runs: the retry returns nil, the first summary stands,
   and the summarizer is not called again. `Turn.Cancel` of a turn that
   has ended returns nil and writes nothing, whatever the key.
5. Keys live in the store's inbox: for the session's life there,
   through every compaction. `Export` does not carry it; most verbs find
   the first write in the records instead (below).

**How long a key holds.** The store keeps it in the session's inbox for
the session's life there, through every compaction. An export does not
carry the inbox, so after `Export` and `Import` a retry of a write
applied before the export:

| Verb | A retry after the import |
|---|---|
| `Send`, `Grant`, `Branch` | returns the first result and writes nothing: the turn, grant and leaf record ids derive from the key and the records hold them (a leaf a build before 0.27 wrote has a random id: that `Branch` applies again) |
| `Turn.Steer` (the turn still open), `Label`, `Pin`, `SetInfo`, `AddRecord`, `AddMessage` | nil and not applied again: the record's id derives from the key (a record a build before 0.29 wrote has a random id: that write applies again). The same key with other content is `ErrConflict`, as before the export |
| `Turn.Cancel`, `Revoke` | nil and nothing written, the turn having ended or the grant being revoked |
| `Turn.Steer` (the turn ended), `ApplyCompaction`, `Uncompact` | meets its session check: `ErrTurnEnded`, `ErrInvalidCompaction` or `ErrNothingToCompact`, `ErrNoEntry`; an `Uncompact` that finds an earlier compaction returns nil and undoes nothing |
| `Worker.Compact` | plans again: `ErrNothingToCompact`, or, if enough was added since, a new compaction |
| `Delegate`, `Fork` | returns the same child or fork id, and creates that child or fork in the new store when it holds none |

| Verb | Row key with `IdempotencyKey(k)` | without | A retry with `k` returns |
|---|---|---|---|
| `Send` | `req:` digest of `k` | random | the first turn's handle (the same turn id); a refused message stays refused |
| `Turn.Steer` | `req:` digest | random | nil; `ErrTurnEnded` once the turn has ended (nothing delivered twice; `turn.FollowUp` finds the follow-up turn of a steer that raced the end) |
| `Turn.Cancel` | `req:` digest | `cancel:` turn id | nil |
| `Grant` | `req:` digest | (required) | the same grant id |
| `Revoke` | `req:` digest | `revoke:` grant id | nil |
| `Delegate` | child id from the session and `k` | (required) | a handle on the same child turn |
| `Fork` | fork id from the session and `k` | random id | the same fork; the key at another record or with another `Title` or `Metadata` is `ErrConflict` |
| `Label`, `Pin`, `SetInfo`, `AddRecord` | `req:` digest | random | nil |
| `AddMessage` | `req:` digest | random | nil; `ErrBusy` while a turn is open |
| `Branch` | `req:` digest | random | nil; `ErrBusy` while a turn is open; with `SummarizeAbandoned`, nil whatever the session's state, the first summary kept and the summarizer not called again (a row a build before 0.27 applied is not recognised: the summarizer runs once and the retry is `ErrConflict`) |
| `ApplyCompaction` | `req:` digest | random | nil; once applied, the plan no longer fits (`ErrNothingToCompact`, `ErrInvalidCompaction`) |
| `Uncompact` | `req:` digest | random | nil; once applied, `ErrNoEntry` (no compaction left on the path) or `ErrConflict` (an earlier one is: it never undoes a second) |
| `Worker.Compact` | `req:` digest | random | the same plan when it computes the same plan; otherwise `ErrConflict` (another summary) or `ErrNothingToCompact` (the first applied) |

An `Actor` that starts with `weft:` is the engine's own: every write,
and a Storage given one as its default, refuses it (`ErrBadInput`)
before any store call. So is one that only reads like it (`WEFT:`, or
spaces before it), and one with a control character is refused too.

Where it is kept (and kept after `Erase`, §11: the header and the
record envelopes are hashed and never rewritten; use an opaque id, never
a name or an address):

| Write | The Actor is on |
|---|---|
| `Start` | the new session's header, as its creator (`SessionInfo.CreatedBy`: only an Actor named by the call or the Storage's `Actor` option; the unnamed default `thread` is recorded as no one), and its info records, the ones its `Title`, `Metadata` and `PublicID` write. A `Start` that attaches to an existing session writes nothing: the first creator stays |
| `Grant`, `Revoke`, `Label`, `Pin`, `SetInfo`, `AddRecord`, `AddMessage`, `Branch`, `ApplyCompaction`, `Uncompact`, `Worker.Compact`, `Erase` | the records the write becomes (`Entry.Actor`) |
| an approval's answer | its decision record (and `ApproveAlways`'s grant); a signed one's key id is what `ToolApproval.DecidedBy`, `Approved` and `AuditEntry.Actor` name |
| an unknown call's answer (`Done`, `NotDone`) | the call's result, or the note of one that did not count (`UnknownCallAnswer.By`) |
| `Send`, `Turn.Steer`, `Turn.Cancel` | their inbox row, then the records a wake writes for them (`Entry.Actor`): a message's `queued` record and its turn's start, a `steer`, a `cancel`, or the note of one refused or dropped. On a child's turn too: code steering or cancelling a delegation is recorded under its own Actor; what the parent session writes there itself (a child's first turn, a delegation's task included, and a cancel it forwards) names the parent (`weft:` and the parent's id). Records written before weft 0.27 carry none |
| `Fork` | the fork's header, as its creator (`SessionInfo.CreatedBy`; a keyed retry keeps the first call's), and its own info records, the ones its `Title` and `Metadata` write. The records it copies keep their actors |
| `Delete`, `Storage.Import` | nowhere: they record no actor of their own (`Import` keeps the copied records' actors) |
| `Delegate` | the child's header, as its creator (`SessionInfo.CreatedBy`; a retry keeps the first call's); the task itself is recorded as sent by the parent session (`weft:` and the parent's id). A subagent call's child is created by its parent: its creator is `weft:` and the parent's id |

**`Memory` is for development.** `thread.Memory()` keeps every session
in the process and lists by scanning every session (`Due`,
`Sessions`); use `SQLite` or a store of your own in production.

<!-- compile -->
```go
research, err := thread.Define("researcher", researcher)
if err != nil { … }
support, err := thread.Define("support", agent,
    thread.ApprovalExpiry(4*time.Hour))
if err != nil { … }
w, err := thread.NewWorker(st, support, research)
if err != nil { … }

go func() { _ = w.Run(ctx, thread.Concurrency(32)) }() // pull: run everything

keys, err := w.Due(ctx) // or push: a sweeper for lost pushes
for _, k := range keys {
    queue.Push(k)       // a consumer calls w.Wake(ctx, k)
}
```

- `Worker.Run(ctx, opts...)` runs every session the Worker serves as
  work arrives: a write through the same Storage reaches it at once, and
  a sweep of `Due` on the Storage's clock (100 ms after a wake that
  wrote something, backing off to 1 s while idle) finds what other
  processes wrote; a wake that wrote brings the next sweep forward,
  never back. Before claiming, `Run` reads the session's Stat and claims
  only one with a wake time set and no lease live: a row the running
  wake itself consumed, or a session another Worker served or holds,
  costs one Stat and no claim. Only `Run` keeps keys out of its sweeps: a
  wake that claimed a session and wrote nothing rests it until the wake
  time its release set, for at most 1 s; one that had no time left for a
  step under a `WakeBudget`, for 1 s; one that failed, for a lease
  TTL. It runs at most `Concurrency` wakes at once (default 64). When
  `ctx` ends it stops claiming, lets the running wakes finish for
  `ShutdownGrace` (default 30 s, on the Storage's clock; Kubernetes kills
  a pod after 30 s too, so set `terminationGracePeriodSeconds` at least
  10 s above it), then cancels
  them with a shutdown cause (a `weft.CancelCause` of kind
  `thread.ShutdownKind`, which a handler reads from
  `context.Cause(ctx)`); a wake cut off waits for its canceled
  tool handlers, offers their answers and ends its lease (each store
  call within 5 s: a release, or a 1 ms renew while rows are unread),
  so the session is due at once for the next Worker instead of after
  the lease TTL. A cut-off wake renews its lease no more: a handler that
  ignores its canceled context for longer than the lease TTL can still
  run when the next Worker takes the session, and a call of an
  `Idempotent` or `IdempotentByKey` tool then runs twice at the same time
  ([limits L5](limits.md#l5-a-handler-that-ignores-its-context-can-land-after-reconciles-window)).
  `Run` returns nil. A second `Run` of one Worker at a time
  fails with `ErrBadInput`, and so does a `WakeBudget` when a definition
  the Worker serves (a subagent's included) sets no `ModelTimeout` from
  1 ns to the budget.
- `again, err := Worker.Wake(ctx, k, opts...)` runs one wake. Any
  process may call it for any session at any moment. A nil error is an
  acknowledgement, so duplicate or late deliveries from a queue are
  harmless:

  | The wake finds | Wake returns |
  |---|---|
  | a session missing (never started, or deleted) | nil; nothing written |
  | an erased session | nil; nothing written |
  | the lease held by another wake | nil; its claim fails, nothing written |
  | a write fenced mid-wake (the store let another wake claim the lease, and this wake's local timer had not run out) | nil; what it wrote before stays, the other wake goes on |
  | its own lease lost mid-wake on its local timer (no renewal within 0.9 × `LeaseTTL`), also when another wake has claimed the session since | an error wrapping `ErrLeaseLost`: retry once the lease lapses (a retry that finds the work done, or another wake at it, returns nil) |
  | its own lease expired on the store's clock mid-wake and claimed by no other wake | an error wrapping `ErrLeaseLost`: the same |
  | the session created again under its key since the header read | nil, `again` true; the lease it took is ended, the session stays due |
  | nothing to do, or the work done | nil |

  `again` is true when a `WakeBudget` ran out with work left, and when
  the wake met a life created again under its key (that life's own
  push may have found the lease this wake held): requeue the key. A wake
  that lost its budget before its first step (a slow claim, a busy
  database) wrote nothing and says `again` too, with one Warn line that
  names the step and the times. `Wake` cannot tell a slow moment from a
  store that is always this slow, or a budget with too little to spare: a
  host that wakes a key again at once would then go round for as long as
  that lasts, so limit how often it does so in a row, or wait in between
  (`Run` rests the key for 1 s). Once the lease is released, `Wake` calls `OnApproval`
  for each approval change the wake wrote and waits for the wake's
  records to reach the log provider, for at most a lease TTL. It reads
  the session back for that only when the Storage has an `OnApproval`
  hook and the wake wrote, for at most a lease TTL; a failed read is
  logged at Warn (the changes are not told; `ToolApprovals` and `Info`
  show them) and `Wake` returns the wake's own result. A `Wake` whose `ctx` ends ends its
  lease as `Run`'s cut-off wakes do.
- `errors.Is(err, thread.ErrNotServable)` marks a session this Worker
  can never run: `ErrUnknownDefinition` (its header names no definition
  or alias the Worker serves), `ErrKeyMismatch`, `ErrNoKeyring` (it
  requires signed decisions and the Storage has no `ApproverKeys`),
  `ErrWakeBudgetTooSmall`, `ErrDamaged`, `ErrSessionTooNew` and
  `ErrFormat` (a session of an older format:
  finish it on the weft that wrote it). Dead-letter such a key. `Wake`
  keeps and logs nothing of it, no lease either: the caller has the error,
  the next `Wake` gives it again, and `Due` still lists the key. `Run` logs it once per life of the session
  (`ErrUnknownDefinition` at Debug, as another Worker may serve it; the
  rest at Warn) and leaves it out for a lease TTL at a time; past it
  `Run` reads its header once more and serves a new life of the session
  under the same key. A refused key `Due` no longer lists is forgotten.
  Any other error is transient: retry with backoff.
- `Worker.Due(ctx)` lists the sessions whose wake time has come by the
  Storage's clock and whose lease the store does not hold live, across
  every namespace. For `Memory` and `SQLite` the Storage's clock is the
  store's; a `NewStorage` whose clock runs ahead of its store's lists a
  waiting session early, and its wake claims it and writes nothing.
  `NewWorker` needs a store with `Wakes()` (both shipped stores have
  one; without it, `ErrBadInput`).
- A Worker holds nothing between calls. Nothing of a definition but
  its name (and `RequireSignedDecisions`, in the header) is stored, so
  every process that runs a session serves it with the same options
  (limits page).
- A session runs the definition its header's agent name (`ext.agent`)
  names, or whose alias it is. A child session resolves the same way,
  through every served definition's tree (a subagent's definition
  included), and runs under its own definition's options, never
  offering that definition's subagents (depth 1). A child nothing names
  is refused (`ErrUnknownDefinition`, matching `ErrNotServable`: the
  Worker claims nothing, logs it once and reads its header again once
  per lease TTL: one `Stat` and one `List` per such session per lease
  TTL, no hot loop; it stays listed by `Due`), and its parent's sync call
  ends `unknown` at the call's deadline (its `Timeout`, else 24 h). A
  child the 0.26 line started runs once a served definition, or one of its
  subagents' definitions, bears the agent name its header records
  (`Info.Definition`; the 0.26 line recorded the agent's `core.Name`). `Start` of a child from a definition its header does not
  name fails with `ErrDefinitionMismatch`.
- `OnApproval` is told each approval change at most once, in the
  process whose wake wrote it, after that wake released the lease (the
  delivery table is in section 7). It must return promptly: `Run` frees
  the session for its next wake before calling it, but it holds the
  wake's `Concurrency` slot until it returns. The wake's flush of its
  records runs after it, bounded by a lease TTL, so a stuck log
  provider holds a slot for that long at most.
- Wake times (an approval's expiry, a child's deadline, a dead
  writer's lease) are served by `Run`'s sweep of `Due`, not by an exact
  timer: within one sweep interval after they come (100 ms after a
  wake that wrote, backing off to 1 s while idle).

**Deciding now, resuming later.** A host that wants a decision recorded
now and the turn resumed later holds back `Wake`: with no `Run` serving
the session, an approval's answer records the decision and runs nothing until a
`Wake`.

**Push (FaaS).** Pass `thread.WakeBudget(d)` to `Wake` (or `Run`),
with `d` the time one invocation may take. Each wake then takes at
most that long and leaves the rest to the next wake (the wake time
stays now, so `Due` lists the session again, and `Wake` returns
`again`):

- A batch's approval rules (§7) are asked before it, all at once, each
  within its own bound (`weft.ApprovalRuleTimeout`, default
  `weft.DefaultApprovalRuleTimeout`): the batch starts only if its
  longest rule bound plus its timeout fit the time left, else it is left
  for the next wake. A rule still deciding at its bound gives no verdict
  (evidence `timeout`) and its call waits for a person. A tool whose
  rule bound plus timeout exceed the budget fails the wake with
  `thread.ErrWakeBudgetTooSmall`. The default 10 s bound counts against
  the budget for every call a rule is asked about (not for a call a
  person approved): set `weft.ApprovalRuleTimeout` lower for a small
  budget.
- A batch no invocation can fit (each tool fits alone, but its
  `Sequential` calls one after another, with the rules' bound before
  them, do not) is never started: the wake fails with
  `ErrWakeBudgetTooSmall` naming the model step and the time its calls
  need, and the turn stays open until a Worker with a larger budget (or
  none) serves it, or the bounds are lowered.
- The definition's `thread.ModelTimeout` (a `DefineOption`) and every
  tool's timeout must be set and fit
  the budget; otherwise the wake fails with
  `ErrWakeBudgetTooSmall`, which
  is not servable. A step starts only if its timeout fits the budget
  that is left. A parallel batch is one step, timed as
  `core.Parallelism` and `core.Sequential` dispatch its calls.
- Keep the budget above the largest step by more than a slow claim takes.
  A step that fits the budget, but not the time a slow claim left of it,
  is no error: the wake says `again`. `ErrWakeBudgetTooSmall` means that
  the step needs the whole budget or more, whatever the wake's luck.
- A running step is never interrupted: its tools finish and are
  recorded.
- An automatic compaction (its hooks, every summarizer it asks) gets the
  time left less the model call after it, and `ModelTimeout` at most.
  Past that it fails (`Failed`), and the model step is asked without it.
  So keep the budget above `ModelTimeout` plus what a summary takes:
  with a budget of just `ModelTimeout` nothing compacts before a step,
  only after a context overflow. That compaction may use all the time
  left; cut short, it is tried again by the next wake, which counts as a
  restart (`thread.MaxRestarts`).
- An approval decision may be appended on its own, with the call's
  intent left to a later wake, when the call's timeout does not fit
  what is left of the budget.
- `Worker.Wake` hands the wake's observability records to the provider
  before it returns (bounded by `ctx`), so the process may be frozen as
  soon as `Wake` returns.

## 6. Turns, steering and the queue

`s.Send(ctx, msg[, thread.BusySteer, thread.IdempotencyKey(k)])` offers a
user message and returns a `*Turn` at once; the row is durable when
`Send` returns, and `ctx` bounds that write only. The turn runs at the
next wake, whichever process runs it. A `*Turn` holds the session and
the turn id and caches no state: `s.Turn(id)` makes a handle in any
process, with no read (an id the session does not hold is `ErrNotFound`
on first use), and reads what the handle `Send` returned reads: the two
are interchangeable. That holds for a message consumed into no turn of
its own too: the record that consumes it (a `steer`, or an inbox note)
names the turn id `Send` minted (`message_turn_id`), so every handle
reads it `TurnSteered`, or `TurnFailed` with `ErrBusy` (the
`BusyReject` policy refused it) or `ErrBadInput` (it did not decode).
A steer or note record written without that key (before 0.27.0, or by
a worker of an earlier build during a rolling deploy) names no message
turn: every handle of that message, the one `Send` returned included,
reads `ErrNotFound`. Run 0.27.0 or later on every worker before callers
rely on `TurnSteered` or `ErrBusy` for such a message.
`turn.Events(ctx)` reads the turn's events from its records, so any
handle, in any process, yields the same recorded events with the same
`Seq`; the model's token deltas reach only the readers on the Storage
whose Worker runs the turn (below).

**Values.** A definition with a prompt file (`thread.Instructions`) makes
each run's instructions from the file and the values that messages set
(`thread.Values`). What counts when, which mistakes `Send` finds and which
only the run, subagents, deploys and personal data are in
[prompts.md](prompts.md). What an operator needs besides:

- The text is stored with the run. Update every process that opens the
  store to weft 0.29 before the first prompt: an older weft refuses a
  session once a run in it used one (`ErrSessionTooNew`)
  ([prompts.md](prompts.md#move-an-existing-agent-to-a-prompt-file)).
- A run whose text could not be made ends failed with `ErrPrompt`. One Warn
  line gives the session, the turn, the prompt, its version and the reason,
  and the run's end record keeps the prompt and the version.
- Values that a run did not use are logged by name, one line for a run and
  reason: undeclared ones, those of another type than the prompt declares
  (they count as not set; a steered one leaves an earlier value that fits
  in place), and all of them in a program without a prompt.
- The checks cost a `Send` no more than its one `Stat` and one offer, but
  for one read of the session's header with `Values`, and for the first
  message of a session on a Storage that serves a prompt with a required
  value. A keyed repeat the prompt would refuse now may also read the
  session and its inbox, to find the first send.

`turn.Wait(ctx)` is the one wait. It runs on the caller's goroutine and
reads the records at each change of the session's records or inbox
(through the Storage's one shared wait per session, which a change of
the lease alone does not wake): at once
for a change made through the same Storage, and within the Stat poll,
about a second at most, for a change made through another Storage over
the same store, in another process or in this one (100 ms after the
last change, backing off to 1 s). It returns once the turn is at rest:
ended (`TurnAnswered`, `TurnFailed`, `TurnCanceled`, `TurnDropped`,
`TurnSteered`), or `TurnAwaitingApproval` with no decision for its open
requests, no cancel of it and no message that interrupts it
(`BusyInterrupt`, `BusyRollback`: it cancels the open turn) recorded and
not yet applied. A turn
waits for approval also through its sync subagents: when every call it
has not settled waits on an approval or on a sync subagent's child whose
turn awaits approval, it is `TurnAwaitingApproval`, and `Wait` follows
those children beside the session (a child parks without a record in
the parent), at one more `Stat` and read per child. A subagent call
waiting for a `MaxSubagents` slot is judged by the children holding the
slots (an earlier turn's `Async` children included): the turn awaits
approval when each of them does, and their approvals are listed too. It reads
the inbox before the records, so a decision offered before the read is
seen either as a row or as its records: a `Wait` after an answer returns
what the decision led to, whichever process decided. Its `Result` holds
the `State`, the `Run`, the prompt with its version and values, and the
open `ToolApprovals`; a failed, canceled
or dropped turn returns its error beside it (the subagents' approvals
after the turn's own, `Session` the child). When `ctx` ends first the
error wraps `ctx`'s and says where the turn stands: its state, whether
a wake holds the lease and since when the session has been due with
none holding it. A read of the store that fails returns its error: a
`Wait` again starts over from the records. `turn.State(ctx)` reads
without blocking; `s.Status(ctx)` reads the open turn, the queue
length, the open approvals (`OpenToolApprovals`), the head seq and
since when the session has been due. `Status` counts what the session's
own turn is waiting on: its own open approvals and those of its subagent
calls' children that have not answered (`Async` ones included). It does
not count approvals inside delegations: a delegation never blocks the
parent's turn, and `s.ToolApprovals(ctx)` lists everything, delegations'
approvals too. So a turn blocked only through a sync subagent's child that
awaits approval reads `TurnAwaitingApproval`, `Status` counts the
child's approvals and `ToolApprovals` lists them. Each subagent call's
child that has not answered adds one status read of that child.

`turn.Events(ctx, opts...)` yields `TurnEvent{Seq, Event}`: the turn's
events rebuilt from its records, from its first record or after
`thread.After(seq)`, then followed as `Wait` is,
until the turn ends (a turn awaiting approval is followed through its
decision). The turn is one run whose `RunID` is the turn id: `RunStart`;
per model call `StepStart`; per answered step its whole text as one
`TextDelta` (unless the reader got it as it streamed, below) and
`StepFinish`; `ToolStart` at a call's first record (its
intent or its approval wait) and `ToolFinish` at the call's first
result, with the content the model reads of it (a late result that
follows an `unknown` one, a child answering past its deadline, changes
what the model is shown next, not the event); a sync subagent's child whose turn
ended, answered, failed or canceled, also yields inside `weft.Nested` the
child's `RunFinish` (its `RunID` the child's turn id, with no usage
and no steps); `Steered` per steer; `RunFinish` at the end with the
steps and their usage. A turn dropped from the queue yields nothing.
`ToolApprovalRequested` when a call waits for a person, and
`ToolApprovalDecided` when that approval closes. Not yielded: a child's
own steps.

A client shows a turn's text by one rule: **on a `StepStart` it drops
what it showed for that step (its `Index`); a step's text is the
`TextDelta`s after its last `StepStart`, whatever their `Seq`.** Every
read keeps the rule true: whenever it is about to yield text of a step
whose `StepStart` it did not yield in this read (it resumed with
`After` inside the step, re-read on another Storage or in another
process), or after text of that step it yielded and that is now void,
it first yields that `StepStart` again, with `Seq` 0 and the step's
`Index`. So a reader is never shown a step's text twice, nor half of it.

Token deltas are not recorded; they come from the Storage's in-process
event hub. On a Storage with a `Worker` (`Run` or `Wake`) every model
call streams, whether or not anyone reads, and what it streams
(`TextDelta` per token, `ReasoningDelta`, `ToolArgsDelta`; the live
kinds) reaches the readers of the turn on that Storage as it arrives,
with `Seq` 0, after the call's `StepStart` and before its answer's
events. A reader listening when the call starts gets every delta; one
that joins while the call is under way (it began late, or resumed with
`After`) gets the call's text and reasoning so far as one `TextDelta`
and one `ReasoningDelta`, after a `StepStart`, then the rest live.
Neither gets the whole text again. Tool-argument deltas streamed before
a reader joined are not repeated: the call's `ToolStart` carries its
arguments. A reader in another process, or on another Storage over the
same store in this one, gets the recorded events alone: each step's
text whole, with a `Seq`, before its `StepFinish`, no reasoning
(reasoning is live only, to readers on the Worker's Storage), and no
error. A call a later wake asks again after a crash starts with a new
recorded `StepStart` of the same `Index`, which voids what the step
streamed before it.

A tool call's progress (`weft.ReportProgress` in its handler) is a live
event too: a `ToolProgress` with `Seq` 0 and the turn's `RunID`, after
the call's `ToolStart` and before its `ToolFinish`, to the readers on
the Storage whose Worker runs the call that are reading at the moment
of each report. It is never stored, never replayed to a reader that
joins later or resumes with `After`, and never seen on another Storage
or in another process; a reader that falls behind drops it with the
other live events, and it is not given again on resync. Data longer
than the call's result cap (`MaxResultBytes`, 64 KiB by default) is
dropped and counted (`DroppedBytes`). A subagent's progress is its own
turn's, in its child session, never the parent's. `weft/otel` does not
record it.

The hub starts no goroutine, and neither the model nor a reader ever
waits for the other. It holds one copy of the text and reasoning of
each model call in flight in the process, freed when the call returns
(answered, failed, or its wake cut off), plus at most 1,024 unread live
events per reader. A reader that leaves more unread drops them; when it
reads again it is given the call's output so far (or, once the call is
answered, the step's text whole) after a `StepStart`, and goes on, with
no error. A front end in a process with no Worker streams no token
until a store can push them across processes; it may wake the session
itself right after `Send` (`go worker.Wake(...)`) to stream them.

A recorded event's `Seq` encodes the record's position and the event's
index in it: it is opaque, above 0, the same in every process and every
read, and only passed back to `After`, which resumes with no gap and no
repeat (an SSE id). A live event's `Seq` is 0, and so is a `StepStart` a read yields
again: no place to resume from (an SSE event with no id). An
`After` whose record lies outside the turn's records (another turn's,
past the session's last record) ends the loop with `ErrBadInput`; one
inside the turn that names no event resumes after its position. Errors
end the loop as its last element: an unknown turn `ErrNotFound`, an
erased session `ErrErased`, a closed Storage `ErrClosed`, `ctx`'s
error, a failed read's error (call again with `After`). A reader that
falls behind the live events is resynced, never failed. A turn the records hold costs no inbox read.

`turn.Cancel(ctx)` cancels the turn durably. A model call in flight is
stopped and its answer is not recorded: a wake awaiting it through the
same Storage is told at once, one in another process at its next lease
renewal (every half lease TTL), as is a wake that was just starting the
call. An answer that comes before the wake has learned of the stop is
recorded and its usage counted; the turn ends canceled all the same, and
none of the answer's tool calls starts. Stopping cancels the call's context: a
model adapter that ignores its context holds the wake until the call
returns. `ModelTimeout` does not help there: it cancels the same context
and waits for the call too. Such an adapter has to heed its context, or
bound its call itself; weft's own do. An automatic compaction that runs
when the stop is stored is not cut off: its hooks and summary call end
first (`ModelTimeout` bounds them), then the turn ends canceled and its
model is not asked. The stopped call
records no answer, and its usage is not counted (`Usage`,
`UsageLimit`), though the provider may still bill it. The turn ran:
`Wait` reports `ErrCanceled`, not `ErrNotRun`. Tool calls in flight
finish and are recorded first; a handler that may hang needs a
`weft.Timeout`, below.
Without a key its row is keyed by the
turn (`"cancel:"` and its id), so a retry from any process is the same
fact; a turn that has ended is left as it is (nil); a turn not started
yet is dropped (`TurnDropped`, `ErrDropped`) when it would start. Near
the segment cap a cancel of a turn that has not started needs room like
any row (limits L7): when it is refused, `Cancel` returns the refusal
and the turn runs. `Send` takes no run options: another model is
another definition.

**Retries.** With `thread.IdempotencyKey(k)` the row's dedupe key and
the turn id derive from the session, its sender and the key, so a
retried `Send` with the same key, from this Session, another process or
after a restart, returns a handle on the original turn and never starts
a second one. The same key with another message (or another busy
policy) is `ErrConflict`, nothing offered. Under `BusyReject` a retry is
never busy with its own turn, and a retry of a message the wake refused
returns its handle (`ErrBusy` at `Wait`) and starts nothing, also after
an import. Without a key each `Send` is a new turn (limits page, L19).
`turn.Steer` takes a key the same way; `turn.Cancel` needs none (the
table under "Retries" in section 5 lists every verb).

**The busy policy** applies when a turn is open. It is a `SendOption`
of each `Send` (`thread.BusySteer`, …); a `Send` without one queues,
whichever process sends. The message row carries the policy, so the
wake applies it whoever sent it.

| Policy | What happens |
|---|---|
| `BusyQueue` (zero value, default) | a turn of its own after the open one, in acceptance order |
| `BusyReject` | `ErrBusy` at `Send`, nothing offered. Two `Send`s that race on an idle session can both be offered: the wake starts the first row's turn and keeps the other as an inbox note (reason `busy`); that `Send`'s `Wait` returns `ErrBusy` (`TurnFailed`) |
| `BusySteer` | delivered into the open turn: its next model call is shown it; with no turn open the message starts its own turn |
| `BusyInterrupt` | the open turn is canceled (a model call in flight is stopped, as by `turn.Cancel`; running tools finish and are recorded; open waits and calls not started end `canceled`) and the message runs next |
| `BusyRollback` | a `BusyInterrupt` that also moves the leaf back before the canceled turn; a turn that started a call that is not Safe runs as an Interrupt (no effect is hidden) |

`turn.Steer(ctx, msg)` delivers into the turn while it is open, or,
for a queued turn, when the turn starts. A turn that has ended is
`ErrTurnEnded`, nothing offered. A steer that races the end (offered
while the turn was open, found ended by the wake that applies it)
starts a follow-up turn on a top-level session; on a child session
it is kept as evidence: a child never starts a follow-up. A keyed
steer's follow-up is found with `turn.FollowUp(ctx,
thread.IdempotencyKey(k))` (and the steer's `Actor`, if it had one):
a handle on that turn, or `ErrNotFound` while the steer started none
(also on any turn but the one the steer named: the follow-up's id
derives from the key, the actor and the steered turn). It does not
wait: before a Worker applied the steer it is `ErrNotFound` at once, so
call it once the turn is at rest and the next wake ran, or follow
`s.Watch` for the next turn start. An unkeyed steer's follow-up has no
id a caller can compute: read the latest turn start in `s.Entries` or
`Status.OpenTurn`. A follow-up a build before weft 0.27 started has an
id without the steered turn: when the new id is not held, `FollowUp`
reads the session once more for the old one and returns it when it can
follow the turn (that turn ended, not canceled, before it started; the
steer row's target is not stored, so the order is all it checks). An
older build has no `FollowUp`; its readers see a follow-up this build
started as an ordinary turn.
`s.Queue(ctx)` lists the accepted turns not yet started
(`QueuedTurn{Turn, Message}`); to drop them, cancel each
(`s.Turn(q.Turn).Cancel(ctx)`): its `Wait` returns `ErrDropped`.

**No cancel ends a running handler's context.** `turn.Cancel` (of a
child's turn too), a `BusyInterrupt` or `BusyRollback` send and a
parent's cancel forwarded to its child are all inbox rows. A wake waits
for its running handlers and reads the inbox again only before its next
plan, so the cancel is judged after the handlers returned: each
finishes, or reaches its own deadline, and its real result is recorded.
No call starts after that: one held back behind them (`Parallelism`,
`weft.Sequential`, `MaxSubagents`) ends `canceled` and never runs. Calls
that start together start after one read of the inbox, made before their
approval rules are asked and their intents are written, so a cancel stored
after it stops none of them.
A handler's context ends only at its deadline, a lost lease or `Close`
(its shutdown cause): bound a handler that may hang with `weft.Timeout`, or
the turn's cancel waits for it.

A turn ends with a reason the records hold: the model answered,
`canceled`, `model_error` (every model failure: an error, a timeout, a
panic core contained, an answer over a cap — over the inline payload
cap the cause reads `the model answered N bytes, over the
2097152-byte inline_bytes cap; the answer was not recorded`; retries
belong in the model, `mw.Retry`),
`max_steps`, `usage_limit`, `loop_detected`, `model_retries_exceeded`
or `restart_limit` (the model step restarted past `thread.MaxRestarts`,
default 5, with no recorded answer: `ErrRestartLimit`).

The error `Turn.Wait` returns for a failed turn is read from the records,
in any process and after a restart. It has the failure's text, and it
matches with `errors.Is` what a plain run's error matches of this list:
`weft.ErrContextOverflow`, `weft.ErrStreamIdle`, `weft.ErrUnsupported`,
`weft.ErrModelContract`, `weft.ErrRunPanicked`,
`weft.ErrModelRequestsDenied` and `mw.ErrRetryAfterTooLong`, beside the
error of the budget that ended it (`weft.ErrMaxSteps`,
`weft.ErrUsageLimit`, …). It matches no other cause: the provider's own
error type, a `*weft.PanicError` and an error of your own are text only,
and so is a context's error: a failed turn never matches
`context.DeadlineExceeded`, which from `Wait` would read as your own
ctx's end. A turn that failed under weft 0.27.0 or before matches none of
the seven.

## 7. Approvals

Every tool says in its code if it needs approval: `weft.NoApproval()`,
or `weft.RequireApproval()`, `weft.ApprovalRule(fn)` or
`weft.RequireApprovers(n)`. A tool that does not say is never run.
`weft.New` and `thread.Define` refuse it, so the program does not start.
A tool that only a `weft.ToolSource` brings fails the wake with
`weft.ErrNoApprovalChoice` before it takes the lease: nothing is written,
no restart is counted, `Worker.Run` logs the tool's name and tries again
once per lease TTL. The session waits, and goes on when the program with
the choice is deployed. Adding the choice to a tool changes nothing in a
stored session: an open one goes on.

The whole flow, in one place: the rule on the tool decides what it
can, a call it leaves to a person waits as a tool approval, and any
process answers it by its ID.

<!-- compile -->
```go
type refundIn struct {
    Order string `json:"order"`
    Cents int    `json:"cents"`
}
runTests := weft.Tool("run_tests", "Run the tests.",
    func(ctx context.Context, _ struct{}) (string, error) { return "ok", nil },
    weft.RequireApproval(), weft.AllowAlways()) // a standing yes may run it; refund has no such option
refund := weft.Tool("refund", "Refund an order.",
    func(ctx context.Context, in refundIn) (string, error) { return "refunded " + in.Order, nil },
    weft.ApprovalRule(func(ctx context.Context, call weft.ToolCallPart) weft.Verdict {
        var in refundIn
        if json.Unmarshal(call.Args, &in) == nil && in.Cents <= 5000 {
            return weft.AutoApprove() // runs at once; a decision Via rule
        }
        return weft.AskApprover() // a person decides
    }))
key := thread.ApproverKey{ID: "k1", Secret: secret}
ring, _ := thread.NewKeyring(key)
st := thread.Memory(thread.ApproverKeys(ring),
    thread.OnApproval(func(ctx context.Context, a thread.ToolApproval) {
        // a.State == thread.ToolApprovalOpen: ask a person; any other state: withdraw the request
    }))
def, _ := thread.Define("refunds", weft.New(model, refund, runTests))
w, _ := thread.NewWorker(st, def) // go w.Run(ctx): this process runs the turns
s := st.Session(thread.SessionKey{ID: "order-42"})
_, _ = s.Start(ctx, def)
turn, _ := s.Send(ctx, weft.User("Refund order 42 in full."))
res, _ := turn.Wait(ctx) // TurnAwaitingApproval
a := res.ToolApprovals[0] // with its ID; res.Run.ToolApprovals carries none
_ = st.ToolApproval(a.ID).Approve(ctx, thread.Actor("user:1"), thread.WaitApplied())
res, _ = turn.Wait(ctx) // the turn's answer
_, _ = s.Grant(ctx, thread.Grant{Tool: "run_tests"}, thread.IdempotencyKey("tests-ok")) // the next ones run unasked
for e, err := range s.ApprovalAudit(ctx) { … } // every open, answer, close, grant and grant use

// Instead of Approve: a signer that holds a key and no store.
sd, _ := key.Sign(a, weft.ApproveToolCall(a.Call.ID))
_ = st.ToolApproval(sd.ApprovalID).Submit(ctx, sd, thread.WaitApplied())
```

A call goes through the **decision chain** before it runs or parks,
in this order:

| step | decides | recorded |
|---|---|---|
| session deny grants | every call a deny grant matches, whether or not its tool asks for approval: refused | the intent naming the grant, a `denied` result |
| the tool's approval rule (`weft.ApprovalRule`) | `AutoApprove`: runs, `Call.Approved` set; `AutoDeny(reason)`: refused, the model reads `DENIED: <reason>`; `AskApprover`, a panic, or no answer in its bound: next step | a wait, then a decision `Via` `rule` (`Actor` the tool's name) and the intent or `denied` result, in one append; for no verdict, evidence beside the wait (`declined`: the rule asked a person; `panic`; `timeout`) |
| session allow grants | a call that would ask one person, of a tool with `weft.AllowAlways`, unless its rule panicked or did not answer in time: runs | the intent naming the grant |
| a person | the call parks as a tool approval | the wait |

The rules of one step's calls are judged at once and know nothing of each
other: five refunds of 200 each pass a rule that allows 500. Keep a limit
over several calls in the tool or the system behind it.

An approval and a grant are bound to the tool's name, its input schema and
(an approval, or a grant's predicates) the arguments. They are not bound to
the tool's description, its code or where it comes from: a deploy, or an
MCP server that offers a tool of the same name and schema, runs on them.
Prefix the names of tools of servers you do not control, and pin what such
a server may offer.

`weft.RequireApproval()` is the rule that always asks; an agent's
`ParkSource` parks a call for a person without a rule. Any deny beats
any allow. A call whose arguments hold a key twice, a key that differs
only by case from one the tool's schema declares, or data after the JSON
never enters the chain: the model reads `INVALID_INPUT` naming the key and
can call again. So the grants, the rule, the person and the tool all read
the same arguments. The rule runs in the wake (the Worker's process), all the
calls of a model step at once, once per call: again only when the wake
ended before the append that records its verdict; after a person
decides it is never asked again, nor about an edit's arguments. A rule
decision asks nobody: no `ToolApprovalRequested`, no `OnApproval`. An
`ErrApprovalRequired` returned by a tool middleware, gate or handler
is an ordinary `error` result. Records written before weft 0.27 keep
what they hold: decisions `Via` `approver` (the session-wide Approver,
removed), and approvals whose source is `middleware` (a call a tool
middleware parked, no longer produced); they read, fold, audit and are
answered as before. The chain runs once, before the call parks: a deny
grant added after a call parked decides future calls, not that one, and
its open request is decided by its own decisions (a later approve
still runs it). A call no
step decides parks as a **tool approval**: `s.ToolApprovals(ctx)` lists
the open ones (each a `thread.ToolApproval`: `ID`, `Session`, `Parent`,
`Turn`, `Call`, `Approvers`, `Approved`, `AllowAlways`, `ExpiresAt`, `State`,
`DecidedBy`), `Turn.Wait` returns them in `Result.ToolApprovals`, and
the Storage option `thread.OnApproval(fn)` tells each change of one
(below).

**Answering.** The approval's `ID` is all a decider needs: any process
with a Storage over the store answers through
`st.ToolApproval(id)`, a handle that does no I/O when made and caches
nothing. Its verbs are `Approve`, `ApproveAlways`, `Deny(reason)`,
`Edit(args)`, `Resolve(result)`, `ResolveError(message)` and
`Submit(signed)`, plus `Info` to read it open or closed. Each answer is
one inbox row, the same with or without a Worker in the process
(`thread.ExternalWorkers`); it carries its `thread.Actor` (an option,
else the Storage's). The id binds the answer to the occurrence and the
arguments it was shown: an id that names no approval of the store's
sessions is `ErrNotFound`, a malformed one `ErrBadInput` (alone: not
`weft.ErrInvalidDecision`; its error reads `thread: approve of approval
"<id>": not an approval ID: <why>`). An answer to an approval whose
close is recorded is `ErrApprovalClosed`. Without `thread.WaitApplied()`
nil means the answer is durable, not that it won: two people answering
at once both get nil and the first the worker reads applies. With it the
verb returns once a wake read the row, with `ErrApprovalClosed` when
another answer was applied first; when ctx ends first, give the same
verb again to wait again. It waits for this answer only: follow the
turn (`Turn.Wait`) or read the approval (`Info`) to wait for someone
else's. A retry (the same Actor's same answer again, or the same signed
decision) writes nothing new and returns by one rule, with or without
`WaitApplied`: nil when the answer applied (closed the approval or was
counted toward its quorum), `ErrApprovalClosed` when another answer
closed it, every time. One exception: a signed decision that a Worker could
not verify is offered again (see Signed decisions). Answer the approvals the session reports
(`s.ToolApprovals`, `Result.ToolApprovals` of the turn), not the core
run's `Result.Run.ToolApprovals`, which carry the calls and no approval
ID. `Sign`
signs the call the approval's ID names, not the arguments a relay
showed: show the approver the `ToolApproval` that `Info` or the turn
returned, over a channel you trust. An edit closes the approval
(`edited`) and opens a new one over the corrected arguments, its editor
counted as the first approver.

**Messages while an approval waits.** An answer to an approval is applied
before a waiting message, whichever was sent first, and no message
answers or changes an approval. A `BusySteer` message or a `turn.Steer` joins
the open turn, and the model reads it at its next call, which is after
the approved call ran; a queued message starts a turn of its own later.
So when a customer writes "make it 40" while a person looks at a payment
of 50, a yes pays 50. A host has two ways to avoid it:

- Read what came in just before you send the yes, and show it to the
  approver. `s.Queue(ctx)` lists the messages no turn has taken yet, a
  `BusySteer` one only until a wake takes it. After that a steer is in
  the turn: `s.Messages(ctx)` ends with it, and `s.Entries(ctx)` has it as
  a `thread.KindSteer` entry. A `turn.Steer` that no wake has taken yet is in
  neither. A message can still come in between the read and the yes.
- Send the customer's change with `thread.BusyInterrupt`. It cancels the
  turn with its open approvals, also when a yes waits beside it unapplied,
  and the message runs next. A call that already runs finishes.

**Edits are checked.** The waking worker checks an edit's arguments
against the tool's input as the wake runs the tool (its typed input
under the agent's `StrictInput`; a `RawTool` and an MCP tool take any
JSON object without look-alike keys). Arguments the tool does not take are
evidence only: the approval stays open under the same ID, `Info` shows
it open, the model never sees them, and a later valid answer closes it.
With `WaitApplied` the edit returns an error matching
`weft.ErrInvalidDecision` and `ErrBadInput` that names the tool; the
cause is in the worker's log (one Warn line through the agent's
`Logger`), not in the error, as the records keep no cause; under
`weft.Content(false)` the line has the cause's length and code
(`err_bytes`, `code`), since its text can quote the arguments. An input
type whose own decoder panics on the arguments does not take them. A tool the
wake no longer has is not checked. A child session's tools are checked
the same way.

**Expiry.** Every wait has a deadline: the definition's
`thread.ApprovalExpiry(d)`, 24 h
by default, from 1 ms to the open-turn cap (90 days). It is judged on
the store's clock by the time the store gives the answer's row: an answer
at or after it fails with `ErrApprovalExpired` (an
`ErrApprovalClosed`), is kept as evidence, and the wake records the
call denied as expired (`DENIED: expired: no decision before
2026-12-24T09:00:00Z`). The store's wake
time brings the session back at the deadline.

**Quorum.** A tool built with `weft.RequireApprovers(n)` needs n
approvals from distinct approvers (n at most `weft.MaxApprovals`, 64;
above it `RequireApprovers` panics); the quorum travels with the tool's
definition, and each request records its own. The higher of the two counts:
once you raise it, an approval opened before cannot be approved any more (deny
it, or cancel the turn).
Above one, only **signed** approvals count (one key, one approver), so
grants and an approval rule cannot satisfy a quorum: they
let the call park for signed approvers, and `NewWorker` refuses such a
tool on a Storage without `ApproverKeys` (`ErrNoKeyring`). `ToolApproval.Approved` lists
the keys counted so far, and once approved every key that met the
quorum, the closing one last (in a fork, an approval copied from the
origin is not listed: it counts toward none of the fork's quorums). One
approval counts only while its signature verifies: if you remove a key, its
approvals of calls that did not run yet no longer count. One
deny decides at once (signed, on a session that requires signed
decisions). `ApproveAlways` on a quorum wait fails with
`ErrAlwaysUnderQuorum`.

**"Always allow".** Off by default: the tool's code permits it with
`weft.AllowAlways()`, beside `weft.RequireApproval()` or
`weft.ApprovalRule(fn)`. Without it `ApproveAlways`, signed or not, fails
with `ErrAlwaysNotAllowed` and the approval stays open for `Approve`, and an
allow grant decides no call of the tool. `ToolApproval.AllowAlways` (JSON
`allow_always`) says which it is, so a screen shows its "always" button only
where it works. It is what the tool said when the call began to wait; an
approval opened by weft 0.28 or older reads false. The Worker also asks its
own tool, at each answer and at each call. Once a deploy removes the option:
an "always" on an approval still open is not taken (`WaitApplied` returns
`ErrAlwaysNotAllowed`, and the approval reads false from then on); grants
made before decide nothing; a granted call that had started finishes, a
subagent's too; one that had not started is denied, and the model reads that it
may call again; the next call asks a person. Signed sessions do the same.
Deny grants do not need the option.
The same holds for MCP tools (`mcp.Policy(weft.RequireApproval(),
weft.AllowAlways())`), a `ToolSource`'s tools and subagents (`ToolPolicy`).
While Workers of 0.28 still run, they take "always" as before; update all.

**Signed decisions.** An approver holds a `thread.ApproverKey{ID,
Secret}` and signs with `key.Sign(approval, weft.ApproveToolCall(id))`
(or `DenyToolCall`, `EditToolCall`, `ResolveToolCall`,
`ResolveToolCallError`; `key.SignApproveAlways(approval)`): a pure call
that reads the approval and no store, so a service with the key alone signs.
Give it the whole approval as `Info` or `Result.ToolApprovals` returned it: it
signs the call it shows. The deciding side offers the
`thread.SignedDecision` with `st.ToolApproval(sd.ApprovalID).Submit(ctx,
sd)`. `thread.NewKeyring(keys...)` + `thread.ApproverKeys(ring)`, a
Storage option, make every session on the Storage verify signed
decisions: without it, under a key the ring does not hold
(`ErrUnknownKey`) or with a signature that does not match, `Submit` is
`ErrBadSignature`, nothing offered. The signature covers what the
approval id names (the session, the wait, the step, its revision and the
commitment over the arguments), the call as shown (the tool, the arguments,
how many approvers it needs), the outcome and its payload, and `Always`;
the Actor that submits it is not covered. The waking
worker verifies again with its own Storage's keyring, so every process
that decides or wakes the session needs the same keys.

- **A new approver key: Workers first, then the signer.** Give the key to
  every process that wakes sessions or submits, and only then to the person or
  service that signs with it.
- **The update to 0.29:** stop the Workers of older versions before anybody
  signs with 0.29.
- **If it went the other way,** a Worker took a decision that it could not
  verify, or that would complete a quorum with an approval it could not
  verify. Nothing is applied and the approval stays open. The Worker logs a
  warning with the session, the approval id, the reason and the key id, `WaitApplied` returns
  `ErrBadSignature` (`ErrNotApplied` for the quorum), and the audit shows the refusal. Submit the same decision
  again once every Worker is right; the person need not sign again. It is
  offered once per refusal, however often you submit it, and an approver still
  counts once. Every other refusal is final for that signature.

For a call that needs signed approvals the promise is: whoever can write to the
store, but holds no approver key and no session secret, cannot make a call run
that the approvers did not see and sign: not another tool, not other arguments,
not with fewer approvers. The Worker verifies the signatures again, over the
call it is about to run, right before it runs it, after a crash too. If they do
not verify, the wake fails with `ErrDamaged`, which names the call, and
`Turn.Cancel` ends the turn. In a session that takes unsigned decisions there
is no such promise: who can write to the store can write an approval. What such
a person can still do to a signed session is in [limits.md](limits.md) (L13).
Keep the store writable by your own services only.

In every session, before an answer to a waiting call applies and before a
recorded call runs, the wake also compares the call with what was recorded when
the model asked for it. If it changed, the wake fails with `ErrDamaged`:
nothing runs, and an answer stays in the inbox, so it applies once the right
record is back. This finds damage and simple changes.

`thread.RequireSignedDecisions()` is a header flag, written by `Start`
and read from the header at every point a decision is accepted or
applied (`SessionInfo.RequireSignedDecisions` reads it). Flags are not compared
when `Start` attaches, and dropping the option relaxes no session started
with it.

| Point, on a session whose header carries the flag | Result |
|---|---|
| An unsigned answer (`Approve`, `ApproveAlways`, `Deny`, `Edit`, `Resolve`, `ResolveError`; deny included, a child's too), `Grant` | `ErrSignatureRequired`, nothing offered |
| `Submit` | `ErrBadSignature` unless the writing Storage's `ApproverKeys` verify it |
| Wake on a Storage with no `ApproverKeys` | `ErrNoKeyring` (an `ErrNotServable`) before the claim: nothing read, nothing applied; `Worker.Compact` and `PreviewCompaction` refuse it too |
| Wake with `ApproverKeys`, an unsigned decision or grant row in the inbox (offered by a process that ignored the flag) | kept as evidence, never applied, whatever definition the Worker serves |
| Wake with `ApproverKeys`, a signed row | applied if it verifies under that Storage's keys, else evidence |
| An allow grant in the records | decides only while the signed `ApproveAlways` that minted it verifies under that Storage's keys: a grant written into the store or an export without one, or whose key has left the ring, decides nothing and the call asks a person (so does one a fork copied) |
| The tools' approval rules and the definition's expiry | still decide: they are not decisions offered to the session |
| `Fork`, `Storage.Import`, a child session | keep the flag; no call changes it |

A definition with the option also counts by itself: a Worker that serves it
(or a definition whose subagent has it) applies no unsigned decision, whatever
the session's header says. So set it on the definition of every Worker: the
header is only a field in the store. On a session started before the option was
added an unsigned answer is offered, and the Worker keeps it as evidence
(`ErrSignatureRequired` from `WaitApplied`).

**Grants.** `id, err := s.Grant(ctx, thread.Grant{Tool, Args, Deny,
Reason, Expiry, MaxUses}, thread.IdempotencyKey(key))` offers a session
grant and returns its id at once, before any wake: the id is derived
from the grant's inbox row, so a process with `thread.ExternalWorkers()`
gets it too, and a retry with the same key and Actor offers no second
row and returns the same id. A grant with no `IdempotencyKey` fails with
`ErrBadInput`; so do a negative `Expiry` or `MaxUses` (0 is none). Errors
read `thread: grant of "<session>": <cause>`. The grant decides calls
from the wake that applies its row on. `s.Revoke(ctx, id)` ends a grant,
also one offered and not yet applied (the revoke applies after it, in
inbox order); a revoke again is a no-op, and an id the session holds in
neither its records nor its inbox fails with `ErrNoEntry` (`thread:
revoke of "<session>": <cause>`). `s.Grants(ctx)` lists the applied
grants in record order with their use counts, which come from the records, so a restart
keeps them; a grant offered and not yet applied is not listed. `Expiry`
counts on the store's clock from the grant's record. Argument predicates
are `thread.ArgEquals`, `ArgPrefix` and `ArgGlob`; one that could never
match fails with `ErrGrantPredicate`.

The worker that applies a grant checks its tool against the tools the
definition serves at that wake. A deny grant refuses every call it
matches, whether or not its tool asks for approval, and in doubt it
matches: its pointers find keys whatever their case, and arguments that
are not one JSON object, or hold a key twice, pass its every predicate
(`null` reads as `{}`; arguments that are no JSON the tool can decode read
`INVALID_INPUT` instead and spend no `MaxUses`).
It also refuses the calls made inside a call of the session (the tools of
a `weft.Subagent`'s agent, at any depth; not a child
session, which has its own grants), as it stood when that call started. A
deploy that changes the tool's input schema never ends a deny grant; if a
predicate's pointer names nothing the new schema declares, the grant
refuses every call of the tool until you revoke it. Where the schema
allows undeclared fields (`"additionalProperties": true` or a schema) it
keeps judging by the old name: rename a field there and you need a new
deny grant. An allow grant is
exact: its pointers match the case, and it ends when the tool's input
schema changes (`GrantState.Inert` shows it from the tool's next call on;
grant it again). An allow grant decides a call only
where the call would ask a person: a tool that needs approval of one
approver and permits it (`weft.AllowAlways`). A grant that can decide no call
there (a tool the wake does not have, an allow grant on a tool that never
asks, needs more than one approver or does not permit it) is applied all the same, with a note beside its
record: `GrantState.Inert` reads it, and an allow grant's follows the later
calls of its tool: a deploy that adds or removes `weft.AllowAlways` shows with
the next one. In a session that requires signed decisions an "always" whose
signature does not verify under the reader's `ApproverKeys` is `Inert` too. Near the record cap the note is not
written. The check is the worker's, never the caller's: a process with
no Worker cannot see the tools and refuses no name. An `ApproveAlways`
grant's id is derived from its decision's row the same way; a grant the
session-wide Approver of the 0.26 line made "always", and grants of sessions written before ids were
derived, have random ids, listed and revoked the same way.

**OnApproval.** `thread.OnApproval(fn)`, a Storage option, is called
with the `ToolApproval` as it stood after each change a wake of the
Worker on that Storage wrote to an approval a person is or was asked
about: the open (`open`, nothing counted), each counted approval under
a quorum (`open`, one more in `Approved`), and the close (`approved`,
`denied`, `edited`, `resolved`, `expired`, `canceled`). An approval one
wake both opened and closed waited for nobody and is not told: a call
its approval rule decided, an edit's new approval its editor's approval met
at once, a call canceled or expired before its wake ended; its history
stays in `ApprovalAudit`. An edit is told as the edited approval's
close, then, when the new approval stays open (a quorum to meet), its
open with its editor counted. A child's changes (a subagent's, a
delegation's) are told with `Session` naming the child
and `Parent` the parent. It runs after the
wake released the lease, on the wake's goroutine, with the wake's
context detached from its cancel; a panic is contained and logged. An
answer that is kept as evidence (an edit the tool does not take, an
unsigned answer on a signed session) is no change and is not told. To
answer from inside the hook, answer without `WaitApplied`: under `Wake`
alone or `Concurrency(1)` no wake reads the answer while the hook
waits.

| Change | One process | A crash | Several Workers |
|---|---|---|---|
| open | once, unless the post-wake read fails | at most once: a wake that dies after the wait is durable and before its hook ran never tells it, and the wake that recovers does not either | once, by the Worker whose wake opened it |
| counted approval | once, as open | at most once, as open | once, by the Worker whose wake applied it |
| close | once, as open | at most once, as open | once, by the Worker whose wake closed it |

Delivery is at most once: telling a change at least once would need a
stored "told" marker, and the format stores none. A post-wake read that
fails is logged at Warn and tells none of that wake's changes. Order is
not guaranteed across wakes, also of one session in one process (the
post-wake work of two wakes may run at once); within one wake the calls
follow the records. For one approval `(ID, State, len(Approved))` only
moves forward, so a consumer keeps the furthest it saw. Recovery, after
a restart or a suspected loss: list `s.ToolApprovals(ctx)` for what is
open now, and range `s.ApprovalAudit(ctx)` for what closed meanwhile.
Hooks run in the process that runs the Worker: on a Storage with
`thread.ExternalWorkers()`, where no Worker runs, the hook never fires.

**Subagents.** A child's call waits in the child: its approval's
`Session` is the child and `Parent` the parent, wherever it is listed.
The parent lists it too. `s.ToolApprovals(ctx)` lists the session's own
open approvals, then each child's (`Children`' order: subagent calls,
sync or `Async`, then delegations); `Status.OpenToolApprovals` counts
the same set without the delegations'. A child whose answer the
session's records hold has no open approval and is not read: the read
costs one `Stat` of the session, one `List` of its children and one
`Stat` per child that has not answered. A parent turn blocked on sync subagent
calls whose children all await approval (with its own other calls, if
any, awaiting approval too) is `TurnAwaitingApproval`, and its
`Result.ToolApprovals` lists its own and those children's; while one
of those children runs, it is `TurnRunning`. An `Async` subagent or a
delegation never blocks the parent's turn: its approvals are in
`s.ToolApprovals` and `Children`, not in the turn's `Result`. Answer
any of them by ID from any process: the child's next wake applies it,
and the child's answer then reaches the parent. `OnApproval` tells a
child's changes from the child's wake (`Session` the child), and the
child's `ApprovalAudit` holds their history. The subagent call's own
approval (`ToolPolicy`) is the parent's (`Session` the parent). The
parent's `turn.Events` yields a subagent's `RunFinish` in `weft.Nested`,
not the child's `ToolApprovalRequested` and `ToolApprovalDecided`: the
parent's records hold nothing of a child's approval; follow the child's
own turn (`ChildInfo.Turn`) for them.

**ApprovalAudit.** `s.ApprovalAudit(ctx)` ranges over the session's
approval history from its records, in record order, as `AuditEntry`
values: each approval opened (`requested`), each answer (`decision`:
applied, counted, or kept as evidence with `Refused` saying why, the
error `WaitApplied` would have returned), each close (`closed`, with
its outcome, `Actor` and `Via`: `ViaUser`, `ViaRule`, `ViaGrant`,
`ViaDeadline`, `ViaCancel`, or `tool_changed` when a deploy changed or
removed the call's tool while it waited; `approver` on records written before weft
0.27; sessions written while there was a grant store may also hold
`"grant_store"`, its evidence with outcome `"error"`), each grant,
revocation and grant use. It
reads the session once through the Storage's views. On an erased
session it reads the header and the records that remain, yields the
entries they hold, then `ErrErased`. `Refused` is judged with the
reader's approver keys: a signed answer whose key they do not hold
reads that the reason cannot be determined without it
(`thread.ErrNotApplied`), not a bad signature; an unapplied edit
names the tool only when no other cause the records show explains it,
and reads "the worker did not apply it" when the worker wrote evidence
of its own beside it (sessions written while a grant store could fail).
A fork's history holds the origin's records it copied.

**Who decides.** weft builds no authentication: `thread.Actor(id)`, a
Storage option, names the verified actor stamped on every row offered
through that Storage (default `thread`); given to an answer, it names
that answer's decider instead. The host verifies who is sending before
it calls weft (limits page).

## 8. The tree: branch, fork, compaction

**Branch.** `s.Branch(ctx, id[, opts...])` moves the leaf to a record (a
`leaf` record, never a rewrite). Its options (`BranchOption`):
`thread.SummarizeAbandoned(fn)` adds a summary of the branch being left;
`Actor` names who branched; `IdempotencyKey` makes a retry the first
write (a retry whose summary text differs is `ErrConflict`, the first
kept). Between turns only (`ErrBusy`). Branching back never reopens a
settled call. `Label`, `Pin`, `SetInfo`, `AddRecord` and `AddMessage`
are session records too; a repeat of `AddRecord` or `AddMessage` adds a
second record.

**Title and metadata.** A session's title and metadata are stored, in
`info` records, and read with `s.Info(ctx)` (`SessionInfo.Title`,
`Metadata`). `thread.Title(t)` and `thread.Metadata(m)` set them, the
same two options at `Start` (the new session's), `Fork` (the fork's) and
`s.SetInfo(ctx, opts...)` (from then on; `InfoOption`: `Title`,
`Metadata`, `Actor`, `IdempotencyKey`):

- a `Title` or `Metadata` not given leaves that part as it is; `""` is no
  title (a title is never removed); a `SetInfo` that sets neither is
  `ErrBadInput`;
- each call's pairs are merged over the session's: a key given with a
  value takes it, a key not given keeps its value;
- **to remove a key**, give it `""`:
  `s.SetInfo(ctx, thread.Metadata(map[string]string{"tier": ""}))`. The
  key is gone for every reader: `Info`, the calls' run metadata,
  telemetry, a fork made after the removal (a fork made at a point
  before it keeps the key), an export and its import, and every
  compaction. Setting it again brings it back. Removing a key the
  session does not have is accepted and changes nothing, so a retry is
  harmless; a `SetInfo` of removals alone is legal. Only live keys count
  against a call's 64-key cap. `Title` is not under this rule:
  `Title("")` means "not given". A session written before weft 0.27 that
  holds a key with an empty value now reads without that key; a build
  before 0.27 reading a session where a key was removed shows the key
  with `""`, as it always did;
- a key under `weft.` is weft's own: `ErrReservedKey` (also
  `ErrBadInput`); the one stored is `weft.session.public_id`, which
  `thread.PublicID(id)` writes at `Start` only and `Info` returns as
  `SessionInfo.PublicID`, not in `Metadata`;
- a pair is held to the limits of one entry of a call's metadata
  (`weft.Metadata`), so every stored pair can ride a call: a key of 1 to
  128 bytes, a value of at most 1024 bytes; the number of keys is not
  limited when they are written; one call's title and metadata are one record:
  valid UTF-8 and at most the record payload cap as JSON (limits page);
  else `ErrBadInput`, before anything is written;
- the session's metadata, its public id and its identity keys
  (`weft.session.id`, `weft.session.namespace`, `weft.turn`,
  `weft.session.title`, `weft.session.forked_from`, `weft.session.parent`,
  `weft.session.parent_call`) ride every model and tool call of its turns
  (`weft.MetadataFromContext` reads them) and every record a Worker
  emits for it, as they stand when the call starts; a call carries at
  most 64 keys in all, the `weft.` keys first and then the rest in
  sorted order: the later keys are dropped from that call and counted in
  its span attribute `weft.metadata.dropped`, which is not a metadata
  key; a session
  whose turn runs inside another session's tool call (a `Wake` there)
  carries its own pairs only, never the enclosing session's;
- the metadata is not sent to the model provider: no model adapter
  (`anthropic`, `openai`, `google`) and no MCP tool call puts it in a
  request, only your own code can (a tool that reads
  `weft.MetadataFromContext`); it is in every telemetry record and span,
  so keep personal data out of it, as out of a `PublicID` or an
  `IdempotencyKey`: `Erase` removes it from the session's records, never
  from telemetry already exported;
- `Sessions` reads headers only, so its `SessionInfo` has no title,
  metadata or public id, and there is no metadata filter; `Info` reads
  them from the session's fold (cached by the Storage's `Views`).

**Fork.** `s.Fork(ctx, id[, opts...])` copies the
session up to record `id`, which must end an append, into a new session
under an id the engine mints in the same storage and namespace, and
returns its reference. Its options (`ForkOption`): `Title`, `Metadata`,
`Actor`, `IdempotencyKey`. With a key the id comes from the origin and the
key (under the origin's secret): a retry, from any process with the
origin's `Keys`, returns the same fork and copies nothing again, and the
same key at another record, or with another `Title` or `Metadata` (or
one where the first had none), is `ErrConflict`; without one each `Fork` is
a new fork. A keyed fork's id is derived from the key, so it is not
time-ordered like other session ids (`Sessions` lists in id order), and
a keyed fork made again after that fork was deleted gets the same id
and the same key reference.

- the fork's title and metadata are its origin's at the fork point; a
  `Title` given replaces the title and a `Metadata` given is merged over
  the pairs (`""` removing a key), written as `info` records in the same store call that
  creates the fork, so a fork exists with them or not at all. Those
  records carry the `Actor` (else the Storage's), which the fork's
  header also records as its creator (`SessionInfo.CreatedBy`; only a
  named Actor), given alone or with info;
- the fork gets its own key material (its own `key_ref`, its secret
  from the Storage's `Keys`), the origin's flags and no lineage; `fork_of` in its header names the record;
- each copied payload is checked against its stored commitment under the
  origin's key material: a payload changed in the store fails the fork
  with `ErrDamaged` and nothing is created;
- an open approval is asked again under the fork's own secret: sign what the
  fork's `Info` shows, a decision signed for the origin does not count there;
- the fork records the origin's definition, so a Worker runs it under
  the same definition (its tools' approval rules and `ApprovalExpiry`
  included; the keyring is the Storage's): a tool's quorum holds
  in the fork; it has no
  `PublicID` (the origin's is not copied as the fork's);
- a call the origin had started and not finished at the fork point is
  recorded `unknown` in the fork and never run there;
- open waits are copied open, even one already past its deadline: `Fork`
  reads no clock, and the fork's first wake expires such a wait once its
  deadline has passed on the store's clock; a fork with a turn open
  (running, or waiting on an approval or a child) or a message queued is
  left due, as
  `Import` leaves a session, so that wake happens; copied decisions are
  evidence and never count toward the fork's quorum;
- a use-limited grant is revoked in the fork; a grant the origin
  revoked is revoked in the fork too.

Erasing an origin does not reach its forks, and a fork refuses records
whose payload is a blob (limits page).

**Compaction.** A definition's compaction is one option taking one
struct, `thread.Compaction(thread.CompactionConfig{...})`; the zero
struct is the default, and given twice the last wins whole. Every
numeric field takes 0 as its default; `Define` refuses a negative one,
a negative `ClearOldToolResults`, a `Summarizer` beside `SummaryModel`,
and a `Window` that cannot hold `Reserve` and
`KeepRecent` (for the base window and every `ModelWindows` /
`ModelReserves` model), each with `ErrCompactConfig` naming the field.

| Field | Default | What it does |
|---|---|---|
| `Window` | 0: no window, the trigger is off | the window the trigger budgets against, in tokens; must hold `Reserve` and `KeepRecent` |
| `ModelWindows` | none | per-model windows in place of `Window` (0: the trigger off for that model) |
| `ModelReserves` | none | per-model reserves in place of `Reserve` |
| `Reserve` | 16384 | the trigger's headroom below the window; sizes the summary cap |
| `KeepRecent` | 20000 | roughly how many tokens of the tail stay raw past a summary |
| `Trigger` | the built-in condition | replaces the trigger's condition |
| `MinTurnsBetween` | 0: no limit | at most one automatic compaction per n turns started since the latest automatic one (a manual compaction counts for nothing) |
| `MaxPerSession` | 0: no cap | at most n automatic compactions on the path (every reason but `manual`) |
| `Estimator` | a quarter of the wire bytes | the token estimate |
| `NoReRunOnOverflow` | false: an overflowing step compacts and is asked again once | true: the overflow ends the turn |
| `SummaryModel` | the agent's model | the model summaries are asked of |
| `SummaryPrompt` | the built-in prompt | replaces the summary prompt |
| `SummaryInstructions` | none | appended to every summary prompt, before a call's own `SummaryInstructions` |
| `SummaryMaxTokens` | 80% of the reserve | the summary's output cap |
| `Summarizer` | the summary model | replaces text production; it is given the range alone, without the closing request weft adds to its own (below) |
| `Trimmer` | none | the trigger's cheap pre-pass; `thread.ClearOldToolResults(n)` is the built-in one |
| `Before` | none | sees every planned summary compaction: `KeepPlan()` (with its edits), `SkipCompaction()`, or `ReplacePlan(p)` (no summarizer is asked; the trigger's plan replaced is recorded `hook`, a manual one stays `manual`, the overflow re-run's `overflow`) |
| `After` | none | runs once a compaction record is appended |
| `Failed` | none | runs when a compaction that was to be written is not |
| `CheckSummary` | none | validates each summary (one retry, then the compaction fails) |

One planner computes every compaction: the trigger before a model step
(reason `threshold`, or `trim` when the trimmer's stubs suffice), the
overflow re-run (`overflow`), and the manual calls (`manual`, whatever
`Before` returned: a manual compaction never counts toward
`MaxPerSession` or `MinTurnsBetween`), under the same configuration.
The summary model is sent the summary prompt, the previous summary, the
range, and last a user message that asks for the summary, since some
models refuse a request that ends with their own answer. Tool calls and
results in the range are sent as text, no tools are declared, and
messages of one role in a row are sent as one, since some models refuse
two user messages in a row (a message of nothing but thinking or empty
text is left out). A `Summarizer` of yours, and the function of
`SummarizeAbandoned`, get the messages without these changes: one that
calls a model does the same itself.
With no window (`Window` and `ModelWindows` unset; no model or adapter
supplies one) the trigger and the trimmer are off, and `NewWorker` logs
one Warn line per definition that says so (`ModelWindows` with 0 for the
model: meant, no line). `worker.PreviewCompaction(ctx, key[,
SummaryInstructions])` returns the plan (`CompactionPlan`: the summary,
the first record kept raw, the pins, the estimated tokens it replaces,
the files read) and writes nothing: it reads the session once, asks
`Before` and the summarizer (a preview pays for one summary, its
`Usage`), never `After` or `Failed`, takes no lease and does not refuse
an open turn. `worker.Compact(ctx, key[, SummaryInstructions, Actor,
IdempotencyKey])` plans the same way and offers the plan, which the
next wake writes, the same record `s.ApplyCompaction(ctx, plan)` writes;
both need the definition's configuration, so a Worker serving the
session computes them. Compact plans again and pays for a summary
again: to apply a previewed plan, call `s.ApplyCompaction(ctx,
preview)` (a preview gone stale, the leaf moved, is
`ErrInvalidCompaction`); the spend of a preview never applied is in its
`Usage` alone. `s.Uncompact` undoes the latest compaction on the path
only; an older one is undone with `Branch` to its parent, which also
takes every turn after that compaction off the path (they stay in the
session, reachable by `Branch`). Compact, `s.ApplyCompaction` and `s.Uncompact`
run between turns only (`ErrBusy`). Nothing to do is an error saying
why: `ErrNothingToCompact` (the tail fits inside `KeepRecent`),
`ErrCompactionSkipped` (`Before` skipped it). A compaction is a record
that changes what the model is shown, never the records. An automatic
compaction takes `thread.ModelTimeout` at most, its hooks and summarizers
together (under a `WakeBudget` less, §5): past it the compaction fails, no
other runs in that wake, and the step is asked. With no `ModelTimeout` it
has no bound. A wake's compaction that fails is one Warn line, `thread:
automatic compaction failed`, with the session, the reason and the cause.
A wake that dies in it counts as a restart, and a step cut
off twice in a row is asked without compacting. After a compaction,
written or failed, the wake reads the inbox once more: a `Turn.Cancel` or
an interrupting `Send` stored meanwhile ends the turn before the model
call (§6). A model step
that overflows the window compacts and asks again once in the same
turn, which `thread.MaxRestarts` does not count as a restart.

## 9. Child sessions: subagents and delegations

The words, one meaning each:

- a **subagent** is an agent you give to another agent, as a tool of its
  model (`thread.Subagent`);
- a **child session**, or child, is one run of it with its own history.
  Each call of the subagent (a **subagent call**) creates one;
- a **delegation** is a child session that code starts (`Session.Delegate`).
  `Session.Children` lists both kinds.

There are two ways to give a subagent:

| | `weft.Subagent` | `thread.Subagent` |
|---|---|---|
| Runs | inside the call | as a child session |
| Keeps a session | no | yes, with its own history |
| After a crash | its progress is lost | it goes on |
| Waits for a person | no: `SUBAGENT_PENDING` | yes |

On this page "subagent" alone means `thread.Subagent`. The error results of
both start with a `SUBAGENT_*` code.

Weft 0.28 said "helper" to the model, in the notice of `NotifyWhenDone` and in
the `id` field of the controls. A stored notice keeps its words and is sent as
stored. The field's words are part of the tool list, so a run with
`ModelControls` or `NotifyWhenDone` that is open at the update goes on under an
adopt record: a control's call that had started is not run again and settles
`unknown`, and calls the model chose that were not yet recorded are denied. The
model can make them again.

**Subagents.** `thread.Subagent(name, description, def, opts...)` binds a
child definition to a parent definition as a tool of the parent's
model. Its input is `{"prompt": "<the task>"}`; each call creates a
child session of the calling session (same namespace, lineage naming
the parent and the call's step) that runs `def` with the prompt as its
first message.

```go
rd, _ := thread.Define("researcher", researcher)
support, err := thread.Define("support", agent,
	thread.Subagent("research", "Research a question and report findings.", rd,
		thread.ToolPolicy(weft.RequireApproval(), weft.Timeout(2*time.Hour))))
w, _ := thread.NewWorker(st, support) // serves support's and researcher's sessions
```

| Subagent option | What it does |
|---|---|
| `ToolPolicy` alone | sync: the call's result is the child's final text, or the JSON it submitted when its agent has an `Output` (as `weft.Subagent`); `SUBAGENT_CANCELED` / `SUBAGENT_GONE` when the child was canceled, or erased or deleted, first |
| `Async()` | the call's result is at once `background task accepted; receipt <child id>`; the parent's turn goes on, and a cancel of it does not reach the child. When the child ends, no turn starts in the parent and its model is not told, unless `NotifyWhenDone` (below) |
| `NotifyWhenDone()` | needs `Async`: when the child ends, the parent's model is told with a notice and reads the answer with `<subagent>_result`, which the option always adds (below). Sessions that use it need weft 0.27 to run |
| `ToolPolicy(policies...)` | the call's policy, from the sealed `weft.CallPolicy` set. **Required:** it says if starting the subagent needs approval, with `NoApproval` (the model starts it without asking) or an option that asks: `RequireApproval`, `RequireApprovers(n)`, `ApprovalRule(fn)`, `AllowAlways`, `ApprovalRuleTimeout(d)`, `Timeout(d)` |
| `ModelControls(controls...)` | needs `Async`: tools of the parent's model over its own calls' tasks, `<subagent>_status`, `_result`, `_steer`, `_cancel` (below) |

- **The call is the parent's.** Its rule sees the parent model's call
  (`Name` the subagent's, `Args` `{"prompt": …}`) in the parent's wake,
  before any child exists, through the same chain as every tool (deny
  grants, the rule, allow grants, a person); its approval is the parent
  session's (`Session` = parent), answered through `st.ToolApproval(id)`
  in any process, and audited there. The parent agent's `ParkSource`
  and session grants apply by the subagent's name. They cover the subagent
  call only, never the child's own tool calls: the child's definition
  is the unit of policy there.
- **Middleware wraps the start.** A parent's tool middleware
  (`weft.WrapTools`) wraps the START of a subagent call, at least once,
  when the child is about to be created (after a `MaxSubagents` slot is
  free; a wake that dies before the child exists runs it again):
  it can refuse or answer the call; it does not see or change the
  child's answer. Put result handling in the child's definition. A
  layer that answers the call itself (an error, or a result without
  calling `next`) is the call's result, no child is created, and the
  call reads ended: `Session.Children` lists it `TurnAnswered` with
  that text as `Result` (or `TurnFailed` with the error), its child
  never created. A layer that calls `next` gets
  `thread.CodeSubagentStarted` (`SUBAGENT_STARTED`) from it (an audit layer logs a start, not an empty
  result); what it returns after `next` is discarded.
- **Tool names.** A subagent's name is a tool of the parent's agent in
  every wake. A `weft.ToolSource` that adds a tool of the same name
  fails every wake of the session with `duplicate tool name from tool
  source` (`weft.ErrDuplicateTool`): the turn stays queued, one WARN
  per lease. Rename the source's tool or the subagent.
- **What the parent learns from an `Async` child.** The call returns
  its receipt at once. Without `NotifyWhenDone`, when the child ends no
  new turn starts in the parent and the parent's model is not told: the
  answer is readable through `Session.Children` (`State`, `Result`)
  and by waiting on the child's turn (`st.Session(c.Key).Turn(c.Turn).Wait`).
  To tell the model, `Send` the parent a message yourself.
- **`NotifyWhenDone`.** When the child's answer reaches the parent, the
  parent's wake writes, in the one append that consumes the answer, the
  answer's note and a notice to the model, a user-role message with ids
  only, never the child's output:

  `[weft] Subagent "research" (session <child id>) has finished. Call research_result with id "<child id>" to read its answer.`

  (a child that failed, was canceled, deleted or erased, or hit its
  limits: `has ended without an answer. Call research_result with id
  "<child id>" to read why.`). The model reads the answer by calling
  `<subagent>_result`, as often as it likes; the notice is written once.
  With a turn open (running, or parked at an approval) the notice is a
  steer of that turn: the model reads it at its next call, and it
  approves, denies or grants nothing; at rest it starts a turn, whose id
  is derived from the child (so a retry names the same turn) and whose
  sender is the child (`Entry.Actor` `weft:<child id>`). Nothing polls:
  the answer's row wakes the parent, in whatever process serves it. Not
  delivered (the answer is kept as the plain note, readable as without
  the option): a call whose turn was canceled; a call no longer on the
  session's branch; a call a fork copied (the origin is told, the fork
  never); an answer that settles the call itself (the parent's wake
  died before the receipt: it is the call's result); and near the
  segment cap, when the notice does not fit (the note's reason is
  `child_undelivered`); and at rest after `MaxDeliveredTurns(n)`
  (default 8) turns that deliveries started in a row: a model that
  calls the subagent again in each delivered turn is stopped there, the
  answer kept as a `child_undelivered` note (the count is read from the
  turn starts since the last turn a person's or code's input started,
  so it holds across processes, compactions and forks; a delivery that
  steers an open turn does not count; limits L25b). While a task runs,
  its `<subagent>_status` line adds `; you will be notified when it
  finishes`, so the model has no reason to poll. Several children
  ending together are delivered once each, in the order their answers
  arrive, one per append, and a delivery's turn start takes its place
  in arrival order with a person's queued turns. Edges: a delivery
  steer followed at once by the turn's end by a guard (`MaxSteps`, a
  usage limit) leaves the notice in that ended turn, and the model
  reads it in the next turn's history; a session exported before the
  answer arrived never gets the notice in the copy (the inbox does not
  travel): read the answer with `<subagent>_result` or `Children`; a fork
  keeps the origin's reader level (2 after a delivering call, 3 after a
  run that stored a prompt's text) even when its fork point is before
  the record that raised it. The OTel `subagent.result` record of a delivered
  answer names the child's state (`answered`, `failed`, `canceled`,
  `gone`) and how it was delivered. The
  option is recorded on the call (the child intent's `deliver`), so a
  later definition without it does not change a call already made. The
  append that records such a call raises the session's `min_reader` to
  2: the 0.26 line refuses to wake it (`ErrSessionTooNew`), so no turn of
  it runs there (0.26 still reads, exports and forks it); sessions that
  never use the option stay at 1, runnable by 0.26. `Define`
  refuses `NotifyWhenDone` without `Async`.
- **Model controls.** `ModelControls(ControlStatus, ControlResult,
  ControlSteer, ControlCancel)` (any of them; the set is closed and has
  no control that decides an approval) adds one tool per control beside
  the subagent. Each takes `{"id": …}`, the child session id the receipt
  names (receipts the 0.26 line wrote name the same id); steer also takes
  `{"message": …}`. What the model reads:

  | Control | Reads |
  |---|---|
  | `<subagent>_status` | `task <id>: <state>`: `queued` (waiting for a slot, or not begun), `running`, `awaiting_approval` (each of these three followed by `; you will be notified when it finishes` on a `NotifyWhenDone` subagent), `finished` (naming `<subagent>_result` when the subagent has it), `failed: <cause>`, `canceled`, `gone` (erased or deleted), `unreadable: <cause>` (a child this build cannot read) |
  | `<subagent>_result` | finished: the child's final text (or submitted JSON), every time, as a sync call reads it (same trust, same result cap); failed, canceled or gone: the error a sync call reads (`SUBAGENT_FAILED`, `SUBAGENT_CANCELED`, `SUBAGENT_GONE`); before: the status line and `; it has no result yet` |
  | `<subagent>_steer` | offers `[from the parent agent] <message>` to the child's turn from the parent session: `message offered to task <id>: …`; the child reads it at its next model call. One steer per task per model step of the parent: a second one of the same step with another message reads `task <id> has a message from this step already: …` and offers nothing. An ended turn: `SUBAGENT_ENDED` (error), nothing offered; a steer that meets the turn's end first is kept as evidence in the child (no follow-up turn) |
  | `<subagent>_cancel` | offers a cancel of the child's turn (the same row a cancel of the parent's turn forwards): `cancel requested for task <id>: …`. An ended turn: `SUBAGENT_ENDED` (error) |

  An id that names no call of this session's own of that subagent (another
  session's child, another subagent's, a delegation, a typo), or a session
  under the id whose lineage does not name that call, reads
  `SUBAGENT_UNKNOWN` (error), alike, so a model cannot probe other
  sessions; the one variant: on a fork, a task its origin started reads
  `SUBAGENT_UNKNOWN` saying it belongs to the origin session. An erased or deleted task reads `SUBAGENT_GONE` on steer and
  cancel. A task whose child does not hold its input yet (waiting for a
  `MaxSubagents` slot, or created an instant before its input) cannot be
  steered or canceled (both say it has not started; nothing is created
  or offered); cancel it once it runs. Each control is an ordinary tool
  call of the parent's wake: its intent and its result are what the
  parent records. Status and result are `Idempotent`; steer and cancel
  are `IdempotentByKey`: a steer is keyed by the parent's model step, a
  cancel by the task's call, so a wake that dies between the offer and
  the result offers the same row again: the child reads one steer, one
  cancel. A turn steers one task at most `MaxSteps` times. The controls pass the
  parent agent's tool middleware, grants and `ParkSource` apply by their
  names, and they count toward `MaxSteps` and `DetectLoops`; they have no
  approval rule. Adding one changes the tools the model is shown, so the
  session's next turn hashes a new `agent_rev`. `Define` refuses
  `ModelControls` without `Async`, with no control, with the zero
  `Control`, and a control tool name outside the grammar or taken by an
  agent tool, a subagent or another control; a `weft.ToolSource` that adds
  one fails the wake as for a subagent's name.
- **A model never decides an approval.** No control approves, denies,
  edits or grants. A decision or grant row offered by a session (a
  reserved `weft:` sender: anything a model's tool could cause) is
  consumed as an inbox note with no reason and applies to nothing, in
  every path; a child's approvals are answered by a person through
  `st.ToolApproval(id)`, and `Actor("weft:…")` is refused there.
- **Deadline.** A sync call waits for its child up to its `Timeout`
  (default and longest 24 h; the parent agent's default tool `Timeout`
  does not apply): past it the call ends `unknown`, the child is
  canceled. The child's answer then settles the call, and the parent's
  model is told of it in a message (§10, "Late answers").
- **The child's options are its own.** A child runs its definition's
  options (approval expiry, compaction, restarts, its tools and their
  rules), never the parent's. Its header's flags are the parent's or
  its definition's: a child of a parent that requires signed decisions
  requires them, and so does one whose definition does.
- **What `Define` refuses** (an error matching `ErrBadInput`, naming the
  subagent): an empty tool name or one outside 1–64 ASCII letters,
  digits, `_`, `-`; a name another subagent or one of the agent's tools
  (its Output tool included) has; a nil definition or one `Define` did
  not build; a definition with subagents of its own (`ErrSubagentDepth`:
  one level deep); a name or alias two definitions of the tree answer
  to; a `Timeout` with `Async`, negative, or above 24 h (a negative
  `ApprovalRuleTimeout` panics where it is built, as on a tool). Two approval rules among
  a subagent's `ToolPolicy` options panic in `Subagent`, as on a tool.
- **The agent stays pure.** The parent agent's `Generate` outside a session
  offers no `research` tool.
- **`MaxSubagents(n)`** on the parent's definition bounds the subagent
  calls its model starts: a subagent call made while `n` of the session's
  subagent calls run (their child created, its turn not ended) waits, its
  child not created, until one ends; an `Async` call's receipt still
  comes at once. The session's Worker judges it from the journals under
  the session's lease. Delegations (`Session.Delegate`) neither count
  toward it nor wait for it. A subagent call waiting for a slot lists in
  `Session.Children` as `TurnQueued`, with no `Definition` and no
  session under its `Key`: its child does not exist yet, so the child
  turn's `State`, `Wait`, `Steer` and `Cancel` return `ErrNotFound`.
  Cancel the parent's turn to settle a waiting sync call (it reads
  canceled, its child never created); a waiting `Async` call cannot be
  canceled before it starts (the parent's turn has moved on): it starts
  when a slot frees, and its child's turn can be canceled then.
  `MaxSubagents(0)` is no bound.
- **A subagent the definition no longer has.** A subagent call still
  waiting for a slot whose subagent the serving definition no longer
  binds is settled at once, its result saying the subagent is no longer
  available and the call was not run; no child is created. Sessions
  the 0.26 line recorded are settled the same way.

**Delegations: children started by code.** `s.Delegate(ctx, def, task,
thread.IdempotencyKey(k))` starts a child session of `s` running `def`
and returns the `*Turn` the task starts there: `Wait`, `State`,
`Events`, `Steer` and `Cancel` are the turn verbs, in the child.

```go
turn, err := s.Delegate(ctx, rd, "survey vendors", thread.IdempotencyKey("job-42"))
res, err := turn.Wait(ctx) // the child's answer: res.Run.Text()
```

- **The key is required** (`ErrBadInput` before any write without it).
  The child's id comes from the parent and the key, under the parent's
  secret: a retry with the same key, from any process with the parent's
  `Keys`, returns a Turn on the same child and creates nothing new, also
  after a crash between its writes or a lost reply. The same key with
  another definition or another task is `ErrConflict`. The promise
  lasts while the child exists: after `Delete` of the child, a
  `Delegate` with the same key creates a fresh child and runs the task
  again.
- **Values.** A definition with a prompt file gets the values it declares
  from the session's newest run on its branch, open or ended
  ([prompts.md](prompts.md#subagents-and-delegate)). One of another type
  counts as not set. When a required one is not set, the call fails with
  `ErrPrompt` and `ErrBadInput` and creates nothing. A
  retry of a call whose task was stored is that call, with the values it
  had then, also when the session's have changed or are gone. When the
  first call died before that, the retry takes the session's values of now.
- **Who wrote it.** The task is recorded as sent by the parent session
  (`weft:` and the parent's id); the `Actor` named (else the Storage's
  named one) is the child's creator, in its header
  (`SessionInfo.CreatedBy`; none for neither).
- **No `MaxSubagents`.** A delegation neither counts toward the parent's
  `MaxSubagents` nor waits for it: its child exists when `Delegate`
  returns. Bound delegations in the application (a job queue's own
  concurrency).
- **No permission list.** Code is trusted: any definition may be
  delegated to, and the model can never call `Delegate`. It needs no
  definition on the handle and no Worker in the process
  (`ExternalWorkers()` works). A child no Worker serves fails its wake
  with `ErrUnknownDefinition` (not servable: `Run` reports it once) and
  its turn stays queued; serve its definition (`NewWorker(st, lead,
  rd)`, or bind it as a subagent).
- **Depth 1.** `Delegate` on a child session's handle fails with
  `ErrSubagentDepth` (read from its header, so no definition is needed),
  and so does a definition with subagents of its own (also `ErrBadInput`).
- **The answer.** Once its turn ends the child answers its parent, one
  inbox row of the parent's life (`journal.MaxConsumedOffers`): a parent
  at that cap fails `Delegate` under a new key with the
  `consumed_offers` `*CapError` (a retry whose child exists still
  returns its Turn), and a child whose answer meets it drops the answer
  with a warning.
- **Steer and cancel by code** go through the turn: `turn.Steer` of an
  ended turn is `ErrTurnEnded` and offers nothing; a steer that meets
  the turn ended starts no follow-up turn, in the child or the parent.
  `turn.Cancel` lets the child's running tools finish (§6). Each record
  carries the write's `Actor`.
- **What the parent learns.** As for an `Async` subagent call without
  `NotifyWhenDone`: when the child ends, no turn starts in the parent
  and its model is not told; read the answer from the returned `Turn`
  or from `Session.Children`, and `Send` the parent what its model
  should know.
- **Its usage** is in the parent's `Usage.Delegated` while the child
  exists, and never in the parent's `UsageLimit`, of which it is given no
  part; `Session.Children` lists the child.

**Listing children.** `s.Children(ctx)` yields one `ChildInfo` per
child, subagent calls and delegations alike, as an iterator (delegations
are uncapped):

```go
for child, err := range s.Children(ctx) {
	if err != nil {
		return err
	}
	kid := st.Session(child.Key) // the child's handle, no I/O
	_ = kid
}
```

| Field | What it holds |
|---|---|
| `Key` | the child session, in the parent's namespace |
| `Subagent`, `CallID` | the subagent and the model's call id, joining the child to the model's call; `""` for a delegation. A call id can repeat across turns with providers that reuse call ids |
| `Definition` | the definition the child's header records; `""` while it has none to read (not created yet, deleted, unreadable) |
| `Turn` | the turn the parent started there (`st.Session(Key).Turn(Turn)`); the unique key of a delegation. For a subagent call waiting for a `MaxSubagents` slot the handle answers `ErrNotFound` (above) |
| `State` | that turn's `TurnState`; `TurnQueued` for a subagent call waiting for a `MaxSubagents` slot; a subagent call settled with no child (refused by a deny grant, answered by middleware, its subagent gone, canceled before its child started) reads its end; a delegation canceled before it started reads `TurnDropped`; `TurnUnknown` when `Gone` is set. A call stopped at its approval is not listed (below) |
| `Gone` | `ChildGoneErased` (erased alone or with its parent), `ChildGoneNotFound` (a subagent call's child deleted before it answered), `ChildGoneTooNew` (this build cannot read it) |
| `Result` | the final text once answered (the submitted JSON when the child's agent has an `Output`), the cause once failed or canceled, why an unreadable child cannot be read |
| `StopReason` | why the child turn's last model answer stopped (`core.StopReason`), once the turn ended; empty when it ended with none |
| `Usage` | what the child's model answers used so far |
| `ToolApprovals` | the open approvals of the child's turn, answered in the child (`st.ToolApproval(a.ID)`); the parent's `s.ToolApprovals` lists them too |

- **Order.** Subagent calls in the order the parent recorded them, then
  delegations in child-id order (a delegation writes no record in
  the parent that would order it).
- **Gone.** A delegation whose child was deleted is not listed:
  the parent records no child id for it, the child's lineage alone names
  the parent, so once deleted nothing names it; an erased one, whose
  session remains, stays listed as gone. An erased parent yields its children as its
  records still name them, each erased, then `ErrErased`.
- **Forks.** A fork lists none of its origin's children: the origin
  started them, and their lineage names it.
- **Old children.** Children the 0.26 line started from code (random ids)
  and from its wrapped tools' calls are listed like delegations and
  subagent calls; their turns, approvals and verbs are every child's. A
  child whose header names an agent no served definition bears is not
  run (Who runs children, below); a queued call whose tool the serving
  definition no longer has is settled as not run (above).
- **Cost.** `Children` reads every child the session ever started,
  finished ones included. Through the Storage's cache: one `Stat` of
  the parent, one `List` of its lineage children, one `Stat` per child; the
  first subagent call found with no child adds one read of the parent's inbox
  and one `Stat` of the parent. On a warm cache (every view cached and
  unchanged) `n` children cost `n+1` `Stat`s and one `List`, no record
  read. A view not cached (a new Storage, a session evicted or changed)
  reads the session's header (one `List`: the store has no other header
  read), all its records and one more `Stat`: a cold read of `n`
  children is `2(n+1)` `Stat`s, `n+2` `List`s and `n+1` record reads.
  It waits for nothing.

**A child's turn.** A child is a session like any other, reached by
its key (`st.Session(c.Key)`), and the turn its parent started there by
`c.Turn`: `Wait` follows it, `Steer` delivers into it (an ended turn is
`ErrTurnEnded`), `Cancel` ends the child's work durably (the parent reads
`TurnCanceled`; a sync call reads `SUBAGENT_CANCELED`). A subagent call
whose child is not created yet has no turn to reach (`ErrNotFound`):
cancel the parent's turn instead. `Children` lists a subagent call once
weft recorded it as a child call: one refused by a deny grant, answered
by the parent's middleware, whose subagent is gone, or canceled before its
child started is listed with its end (`TurnFailed`, `TurnCanceled` or
`TurnAnswered` with the result's text), and never gets a child. A call
stopped at its approval before that (a rule denied it, a person denied
it, the approval expired, the turn was canceled while it waited) is not
listed: it is in the turn's tool results. A delegation canceled before
it started reads `TurnDropped`, in `Children` as from its handle. A child step has a deadline: the
call's `Timeout`, at most 24 h.

- **Depth 1.** A child cannot start a child: `Delegate` refuses a
  definition with subagents and a child session's handle
  (`ErrSubagentDepth`), a child runs its definition without its subagents,
  and the engine refuses to wake a child session whose worker would
  offer a child tool. A child recorded by the 0.26 line still reads its
  `SUBAGENT_DEPTH` result as it was recorded.
- **`MaxSubagents` is a queue.** `thread.MaxSubagents(n)` on the parent's
  definition bounds the subagent calls of one parent running at once,
  counted from the journals. A sync subagent call beyond it waits with
  its child not created; an `Async` call returns its receipt at once
  and only the child's creation waits. Delegations are outside it.
- **Who runs children.** A Worker, like any session: a child's header
  names its definition, which a Worker resolves through the definitions
  it serves and their subagents'. `Run` wakes a child as soon as a
  parent's wake offers it work; `Due` lists it like any session.
- **Host reads go through the views.** `Session.Children`,
  `Session.ToolApprovals`, `Usage` and every read of a delegation go
  through the Storage's views (the fold cache checked against the
  store), never a record read of their own, and the host keeps no
  ledger: the journals are it, so any process reads the same children
  (`make layering` holds this).
- **Approvals of a child** are decided in the child, never mirrored to
  the parent: `ChildInfo.ToolApprovals` holds them (each
  `ToolApproval.Session` names the child, its `Parent` the parent), and
  their handles (`st.ToolApproval(a.ID)`) answer them in the child; the
  parent holds no approval for the call. A child's flags are its
  parent's or its own definition's (they only tighten); its approvals
  take its own tools' quorums; parent grants never reach a child.
- **Usage.** A child's usage is in `ChildInfo.Usage` and in the
  parent's `Usage.Delegated`, never in the parent run's usage. A subagent
  reports what it spent with its answer, and the parent's `UsageLimit`
  counts that (limits L27). When a subagent's session is created it is given
  what the turn has left of that limit, less what subagents that ended and
  did not report yet spent; with nothing left it does not
  start, and the call reads `USAGE_LIMIT: …`. `Delegated` reads each child, its summaries
  included; for a subagent that is erased or deleted it takes the reported
  number, which is the spend of the run the call started and not of later
  runs in that session. A child of `Delegate` that is gone drops out:
  budget code that must survive its deletion records its usage when it
  ends.

## 10. Recovery

A wake that finds a call cut off (an intent with no result: the worker
died, its lease lapsed, it shut down) first asks whether it started.
Calls that start together get one `started` record before their
handlers run; a call none of whose attempts has such a mark never ran.
Otherwise (including a latest attempt that never ran after an earlier
one that may have) it decides by the call's replay class, frozen in the
intent when it was written:

| Class | Never started (no started mark) | Cut off by a crash (started mark, no result) |
|---|---|---|
| `Idempotent` | dispatched again as a new attempt within its frozen deadline; `canceled` past it | run again as a new attempt |
| `IdempotentByKey` | dispatched again under the same key within its frozen deadline; `canceled` past it | run again under the same idempotency key, as a new attempt |
| neither (the default) | dispatched again as a new attempt within its frozen deadline; `canceled` past it | asked through the tool's `weft.Reconcile` when it has one; otherwise recorded `unknown` and the turn goes on |

- **Reconcile.** Found: the result is recorded as the call's, and the
  tool does not run. Not found: the call runs again under the same key,
  but only once the old attempt can no longer land (its intent's time
  plus its frozen deadline (`ttl_ms`) plus the lease TTL, on the store's
  clock);
  before that the call stays `unknown`. An error, a panic or no answer
  within the tool's timeout leave it `unknown`.
- **Re-run cap.** At most 3 automatic re-runs per call, counted from its
  intents, Safe, Keyed and Reconcile re-runs together, so a handler that
  takes the worker down every time cannot loop across restarts. Past it
  the call ends `unknown` (`canceled` if it never started).
- **Keys never expire.** A Keyed call is re-run under its stored key
  inside the cap.
- **`unknown`.** The model reads `OUTCOME_UNKNOWN: <detail>; outcome
  unknown: the call may already have run and may still take effect late;
  do not assume it did not happen` (ADR 0033). Where weft cannot run a
  call again (its class is `never`, the re-run cap, no room left), the
  stored text the model reads ends "a person must decide": that person
  closes the call as described below, "When a payment's outcome is
  unknown". Only a call with
  a started mark and no result settles `unknown`; a crash or a
  lost lease between the mark's commit and the handler's start is the one
  case where such a call did not run (limits page, L3).
- **`canceled`.** A call never dispatched (a cancel, an interrupt, its
  deadline passed before it started, before or after a crash) ends
  `canceled`: it did not run. A re-run never dispatched ends `unknown`
  instead when an earlier attempt may have run and the tool is not
  `Idempotent`.
- **Late answers.** Past a non-Safe call's deadline the handler's
  context is canceled and the call reads `unknown`; if the handler
  answers anyway, its answer is offered as a late answer from the
  holder and applied over `unknown` with no new model call. Code reads the
  answer from then on. A model that did not read the `unknown` yet sees the
  answer in its place; one that did keeps what it read, and the answer
  follows as a user message that starts with `[weft] News about an earlier
  call` and quotes the answer as data. The message starts no run and keeps
  none alive: the next message you send brings it along. A Safe
  call's deadline error is final. An answer for an older attempt is
  stored (`Entry.Late`) and never applied.
- **Stale workers.** Fencing stops a stale worker's writes, not its
  calls. Handlers get `Call.Attempt` (MCP calls carry it in the
  `ai.weftbase/attempt` `_meta` key beside the idempotency key): a
  receiving service that keeps the highest attempt per key rejects a
  stale call. That is the only defence against a paused worker's late
  call; see the limits page.

### When a payment's outcome is unknown

The agent asked for a refund, the connection was cut, and nobody knows
whether the money went out. The run went on: the model was told so. Now a
person must look.

1. **Find it.** `s.UnknownCalls(ctx)` lists the session's calls whose
   outcome is or was unknown, then its subagents' and delegations', each
   with its own `Session`. `State` is `open`, `waiting` (an answer is stored, no
   Worker has applied it yet), `closed` or `conflict`.
2. **Look in the outside system**, not only in the session: the payment
   service or the bank. The call has the tool, its arguments,
   `StartedAt`, and the `IdempotencyKey` the tool was given: search by
   that key where the service was sent it.
3. **It is there: `Done`**, with what the model should read. At any time.

   ```go
   h := st.UnknownCall(call.ID) // any process, as for an approval
   err := h.Done(ctx, "refund re_123, 40 EUR", thread.Actor(leaID))
   ```
4. **It is not there: wait until `NotDoneFrom`, look again, then
   `NotDone`.** Before that moment the old call may still pay, and weft
   refuses: `ErrTooEarly`, whose `*thread.TooEarlyError` has the time.

   ```go
   err = h.NotDone(ctx, "no refund at the bank", thread.Actor(leaID))
   ```
5. **The agent reads it** at its next step, or with the next message when
   no run is open. The answer starts no run: send a message when the agent
   is to go on at once.

**`NotDone` can lead to a new payment without a question.** The model reads
that it may make the call again. The new call has a new idempotency key, so
the payment service does not see that it is the same payment. A person is
asked first only when the tool needs an approval that no rule and no
"always" answer gives. An "always" counts only for a tool with
`weft.AllowAlways`: leave that option off for payments.

**`NotDoneFrom` is "not before", not a promise.** It is the start of the
call plus its time limit plus this Storage's `LeaseTTL`. The old call can
still pay after it when the tool ignores its canceled context, when the
machine slept, when the payment service books late, or when the Workers run
with another `LeaseTTL` than the process that answers. Only a key that the
service checks, or a person who looks late enough, protects.

**An applied answer is final.** Until then `Done` beats `NotDone`, because
the other way could pay twice.

| What happens | Result |
|---|---|
| the same person gives the same answer again, also with other words | nil; the first words stay |
| anybody gives another answer, once one is applied or a `Done` waits | `ErrUnknownCallClosed`: who answered, when and which answer, never the words |
| `NotDone` waits, and anybody says `Done` | `Done` is taken and counts; the `NotDone` is kept as a note. `thread.WaitApplied()` tells its sender (`ErrUnknownCallClosed`), and so does `h.Info(ctx)` |
| `Done` arrives in the milliseconds in which a Worker applies a `NotDone` | the `NotDone` counts, and the model may make the call again. `Done` returns nil without `thread.WaitApplied()`, and `ErrUnknownCallClosed` with it: then stop the agent (`Turn.Cancel`) and tell it by a message |
| two people give the same answer at the same moment | the first one stored counts. Both calls can return nil; `thread.WaitApplied()` or `h.Info(ctx)` tells who was first |
| the tool itself answers late, and a Worker applies it before a person answers | the call is closed with the tool's answer (`Answer.By` is `""`); the person gets `ErrUnknownCallClosed` |
| `Done` waits, and the tool reports an error or a denial of that attempt, before or after the click | `Done` closes the call, and the tool's answer is a `conflict` |
| `Done` waits, and the tool reports success | the tool closes the call as done; the person's answer is kept as a note |
| `NotDone` waits, and the tool reports success | the tool closes the call as done; the person's answer is kept as a note. The model never read "not done" |
| `NotDone` waits, and the tool reports an error | the tool closes the call as failed; the person's answer is kept as a note |
| the tool answers after a Worker applied the person's answer, and says otherwise | `State` is `conflict`, the tool's answer is in `Conflicts`, and the model is told. After `NotDone` this can mean that money moved twice: look at the bank |
| no Worker runs | the answer waits (`waiting`); the next Worker applies it |
| a Worker of weft 0.28 or before reads the answer | the call stays open: update the Workers, then answer again |
| an earlier attempt of the call reported success | `NotDone` is `ErrTookEffect`: say `Done` |
| the call was copied by a fork (`Copied`) | `Done` works in the fork alone; `NotDone` is `ErrCopied`: say it in the original (`CopiedFrom`), which may still run the call |

In short: of the answers that wait for the same wake, a person's or the
tool's, one that says the call took effect goes first. So nil means "stored", not
"it closed the call". **A screen that shows "saved" should pass
`thread.WaitApplied()`**: it returns once a Worker has applied the answer,
or says what closed the call instead.

A wrong answer is not taken back: tell the agent by a message. Who may
answer is your application's check, as for approvals; `Done` and `NotDone`
are never signed, also under `RequireSignedDecisions`. An **imported**
session's calls have `Copied` false, and `NotDone` is taken there though the
original may still run the call: look at the original too. A subagent's **call**
is not in the list; the payment inside the subagent is. When the subagent has
already reported, its parent is not told of the answer: send the parent a
message. `Erase` removes the words and the arguments; who, when and which
answer stay.

## 11. Erasure and deletion

| | `s.Erase(ctx, thread.Actor(by))` | `s.Delete(ctx)` |
|---|---|---|
| Purpose | remove content, keep proof it was removed | retention: remove the session |
| Records | kept; every earlier payload replaced by its erased form; an erasure record appended (actor `operator`, `by`) | removed |
| Inbox rows | heads and payloads dropped | removed |
| Afterwards | listed; history shows what happened, without content; closed for writes (`ErrErased`) | gone; the id may be created again |
| Children | erased too (lineage cascade) | deleted too |
| Secret | destroyed when the `KeySource` can (`KeyDestroyer`) | kept |
| Forks | not reached (find them through `SessionInfo.ForkOf`) | not reached |
| Repeat | safe: an erased session is skipped, `Destroy` is called again | safe: a missing session succeeds |

**Actors survive erasure.** Every record's `Actor` and a session's
`created_by` (`SessionInfo.CreatedBy`) are kept after `Erase`: the
record envelopes and the header that hold them are hashed and never
rewritten. Use an opaque id, never a name or an address.

`by` is required and names who erased it. The erasure record holds no
reason: keep the reason (a request id, a legal basis) in your own audit
log under the session key. An open `Session` of an erased or deleted
session fails its writes, reads and handles with `ErrErased` /
`ErrNotFound`; an erased session's `Entries` and `Watch` first yield the
records that remain (their payloads erased, a label's name with them),
the erasure record last.

**What `Erase` does, in order.**

1. **The content.** It erases the session and every child session it
   started (subagent calls and delegations) (the erasure record, every payload,
   every inbox body). A child whose header this build cannot read is not erased:
   its error is returned; call `Erase` again once it can be read.
2. **The secret.** Once the session's own content is erased, it always
   calls the `KeySource`'s `Destroy(ctx, keyRef)`, with the caller's
   `ctx`, even when a child failed or `ctx` has ended, when the source
   implements `thread.KeyDestroyer`, for the key
   reference the session's header names. A child's secret derives from
   its parent's, so one `Destroy` covers the subtree. `Erase` never
   reads the secret: a session whose secret is gone, or is not the
   Storage's, is still erased. On `Memory` without `Keys` no secret
   exists outside the process: there is nothing to destroy, and `Erase`
   returns nil. Once the secret is destroyed, `Start` and every write
   of the session still fail with `ErrErased`, and a Worker's wake
   acknowledges it.
3. **The bytes (SQLite).** It checkpoints the database until its
   write-ahead log holds none of the erased bytes, or until `ctx` ends.
   Pieces can stay in the main file until you run `VACUUM` (below).

The error says what is left, every part joined: `ErrErasureIncomplete`
while the log may hold erased bytes, `ErrKeyNotDestroyed` while the
secret exists, both when both are left, `ErrStillRunning` while canceled work
of the session has not stopped (below), and the error of a session that
was not erased; it is nil only when all of it is done. A repeat
finishes whatever is left. The two errors below leave the content
erased and say what the operator still owes:

| Error | Means | Do |
|---|---|---|
| `ErrKeyNotDestroyed` and the source's error | `Destroy` returned an error: the secret was not destroyed | call `Erase` again: it calls `Destroy` again |
| `ErrKeyNotDestroyed` alone | the secret cannot be destroyed here: the `KeySource` has no `Destroy` (a key service that derives every secret from one master key), the Storage is persistent and on `InsecureDerivedKeys` (the secrets derive from the header), or the session is a child erased on its own (its secret is its parent's) | destroy or rotate the master key in the key service, or erase the parent; until then whoever holds the secret can check a guess of the erased content against its stored commitments |
| `ErrErasureIncomplete` | `ctx` ended while a reader held SQLite's write-ahead log, which may still hold erased bytes | call `Erase` again once the reader is gone, or close every connection to the database (the last one checkpoints it) |

Erasing a child session on its own does not scrub the answer it gave
its parent: that answer is a record of the parent. Erase the parent to
erase both.

**Work that still runs.** Once the content is gone from the store, both
verbs end the work that has it in this process, on this Storage: every wake
of the session and of its children (the model call, tools, `weft.Subagent`
runs, automatic compaction), and a `Compact`, `PreviewCompaction` or
summarized `Branch`. Its context is canceled, and the call returns when all of
it has ended and its telemetry is with your provider. After that weft sends
nothing of the content any more: no delta, no message, no span, no event to a
`Tap`, no log line. The wake returns nil. The limits:

- Work that ignores its cancel: after 10 seconds, or once `ctx` ends, the
  error is `ErrStillRunning`. The session is erased or deleted (`Erase` has
  destroyed the secret before it waits); what still runs can send content until
  it stops. Call the verb again. The same holds for a log provider that hangs on a record of the
  session. The records queued behind it are dropped, and a provider that hangs
  on another session's record holds nothing up.
- A Worker in **another process**, or on another Storage: it notices at its
  next lease renewal, so its model call and its telemetry can go on for up to
  half of `thread.LeaseTTL` (15 seconds by default). A tool that ignores its
  cancel goes on longer. Stop those Workers first if that is too long.
- A tool, a hook or `OnApproval` that erases or deletes its own session: the
  call cannot wait for its caller. It ends the wake last and returns; a tool
  should then return no content. Pass it the `ctx` the tool or hook was given:
  that is how the call knows its caller. With another context it waits for the
  tool that waits for it, and ends with `ErrStillRunning` after 10 seconds.
- **A tool that was paying** when its session was erased: it is canceled, and
  the payment may have happened although no record says so. After you erase a
  child alone, its parent's model reads `SUBAGENT_GONE`, which does not say
  whether the child's tools did their work. Look in the payment system, by the
  call's idempotency key, before anyone pays again. The records of the session
  are gone, so your tool must keep that key with the order on your side.
- What left weft before: an OpenTelemetry batch processor sends what it was
  given later, and your provider keeps what it has. A tool that started its own
  goroutine must stop it itself.

**Cached content.** `Erase` and `Delete` go through the Storage's
cache: in this process the session's cached content is dropped before
the call returns, for every Session, Worker, child and fork on that
Storage. Another process holding the session in its own Storage's cache
never serves it again and drops it at its next access to the session,
or once the session has been idle there for `thread.CacheIdleTTL`
(default 5 minutes); `thread.CacheBytes` bounds that cache meanwhile.

**SQLite.** A nil return means the content is gone from every row and no
removed byte is left in the WAL: `secure_delete` zeroes freed and
overwritten cells, and a truncating checkpoint after the commit copies
the zeroed pages into the main file and empties the log. The checkpoint
cannot finish while another connection reads the log; each try waits up
to the busy timeout (30 s) or `ctx`'s deadline, whichever comes first (a
`ctx` canceled without a deadline waits the 30 s out), so give `ctx` a
deadline to bound the call. **All other calls of the Store wait meanwhile**,
lease renewals too: a wait of 12 s or more can cost a session its lease, and
a tool call that runs then can end `unknown`. So erase and delete when no
backup or viewer reads the file, or with a deadline of a few seconds, and
repeat the call. `Erase` and `Delete` try again, on a real
timer, until the log is clean or `ctx` ends; then the session is erased
or deleted and the error wraps `ErrErasureIncomplete`: call it again
once the reader is gone (a repeat checkpoints even though the session
is gone), or close the last connection, which checkpoints. This holds
through a wrapper around a `sqlitestore.Store` too (a tracing store). A
store of your own says in its own docs what it leaves in its files.
Backups, copies and the filesystem's own blocks are the operator's.

**Pieces in the main file: run `VACUUM`.** A nil return does not promise a
clean main file. When SQLite moves rows between pages, it leaves the old
copy in the page's unused space. No query reads it and no later delete
zeroes it, but someone who reads the raw file can find pieces of a removed
message there. Only rewriting the file clears them, and weft never does
that by itself. If your erasure duty covers the raw file, run this after
your removals:

```sh
sqlite3 sessions.db "VACUUM; PRAGMA wal_checkpoint(TRUNCATE);"
```

- One run covers every removal before it: once a night, say, not once per
  `Erase`.
- `VACUUM` blocks every writer while it runs: about 4 s per GB on a memory
  disk, longer on a real one. A write waits 30 s at most, and a Worker that
  cannot renew its lease in time loses it. Pick a quiet moment, or stop the
  Workers for a large file.
- It needs about twice the file's size free on the disk.
- The checkpoint prints `0|0|0` when it is done. A first number of 1 means
  a reader held the log: run the `PRAGMA` again.

## 12. What the agent must satisfy

- **Hashes.** Each turn records the agent it runs under (`agent_rev`):
  the system text core sent, each tool's name, description, prompt
  snippet, schema and replay class, the request settings (`Params`,
  `Thinking`, `ToolChoice`, sequential tools) and the agent a child
  tool runs. The model name and provider are not in it (each model
  result records who answered). A different `agent_rev` met by an open
  turn writes an adopt record (cause `deploy` or `config`) with a check
  per open step; a started call whose tool vanished or changed its
  schema or class is never re-run and settles `unknown`. For a run with a
  prompt (`thread.Instructions`) the prompt's version id stands in for the
  system text, so no hash gives a value away, and the version is the run's
  own: a changed prompt file alone writes no adopt record for an open run.
- **`PrepareStep` is refused.** `Define` and every wake fail
  with `ErrUnsupportedAgent`: it rewrites each request after the
  session recorded what the step is shown. Shape the request with the
  agent's options, and the instructions of a run with a prompt file and
  values (`thread.Instructions`, `thread.Values`).
- **A `weft.ToolSource` is read once per wake**, where a run of the agent
  alone reads it at every step. All steps of the wake show and run what it
  returned; a tool that appears or goes counts from the next wake on.
- **Guards per turn.** `MaxSteps`, `UsageLimit` (the turn's model
  steps, its `weft.Subagent` calls and what its subagents reported when
  they ended; limits L27), `DetectLoops` and
  `MaxModelRetries` are judged per turn from the records, in core's
  order.
- **Dispatch order.** Core's batch rules: calls start in call order, at
  most `Parallelism` at once, a `Sequential` tool alone. All intents of
  a model step are written in one append before any call runs.
- **Deadlines.** A call runs under `seam.CallTimeout`: the tool's
  `Timeout`, else the agent's default `Timeout`, else 5 minutes outside
  push. The deadline is frozen in the intent, and the handler's `ctx`
  carries it (`ctx.Deadline()`). Under push every tool needs a timeout.
- **Observers.** `OnRunEnd` and `Tap` run events fire per model step,
  not per turn (limits page).
- **Options are not stored.** A session's header records its
  definition's name; every Worker that serves the name runs it under
  its own definition's options (approvals, compaction, run metadata,
  subagents): define it the same in every process.

## 13. Errors

`thread` exports 52 errors: 49 values and 3 types (`FormatError`,
`CapError`, `TooEarlyError`), one row each below. Every error a call returns reads
`thread: <verb> of "key": <cause>` (a turn's `… of turn "id" of "key"`,
an approval's `… of approval "id"`, an unknown call's `… of unknown
call "id"`, a wake's `thread: wake of "key":
…`), says `thread:` once, and reads each cause in this table's words
(`session not found`, `no such entry`, `bad input`, …) without repeating
the key; the texts stored in records are not these and do not change.
One kind of error has another shape: a turn that ended failed, canceled
or dropped is a result, not a failed call, so `Turn.Wait` returns the
turn's own outcome with `Result.State` set (a failed turn's
`*weft.RunError`, reading as a bare run's; `thread: turn canceled`,
`thread: turn canceled: turn never ran`, `thread: message dropped`; a
refused message's `ErrBusy` or `ErrBadInput`).

An error matches, with `errors.Is`, its row's error and everything in
its **Also matches** column (the journal error it stands for matches it
back); an error type matches with `errors.As`. Nothing else matches:
`TestErrorPairs` pins the relation over every exported error of
`thread`, `journal`, its stores and `weft`. The **Class** column says
what to do, one class per row, so error handling can be written from it
alone:

- **retry**: transient; call again later, the same call.
- **fix the call**: wrong as written (the `ErrBadInput` class, and the
  errors of a decision or option that cannot work); a retry fails alike.
- **fix the setup**: the Storage, Worker or key service is not set up
  for the call (no Worker, a closed Storage, a key that cannot be
  destroyed, a summary model with too little room); fix it, then retry.
- **not found**: the key, record or turn named does not exist.
- **conflict**: the state moved under the call (a key used before, a
  closed approval, an ended turn, a definition or plan that no longer
  fits): read it again, then decide.
- **gone**: the session was erased; nothing reopens it.
- **not servable**: the `ErrNotServable` class (`ErrUnknownDefinition`,
  `ErrKeyMismatch`, `ErrNoKeyring`, `ErrWakeBudgetTooSmall`, `ErrDamaged`,
  `ErrSessionTooNew`, `ErrFormat`): this worker can never serve the
  session; dead-letter the key or leave it to a worker that serves it.
- **turn outcome**: how a turn ended, from `Turn.Wait`; read the
  `Result` and send again if it still matters.
- **no-op**: nothing was done and nothing needs doing.

Two rows sit in a class whose usual fix differs: `ErrKeyMismatch` from
`SQLite` or `NewStorage` given no `Keys` is **not servable** like a key
check that fails at a wake, though the fix is to pass `Keys`;
`ErrKeyNotDestroyed` is **fix the setup** when the `KeySource` cannot
destroy (no `Destroy`, `InsecureDerivedKeys`, a child), and a **retry**
of `Erase` when it also wraps the source's `Destroy` error.
`ErrSubagentDepth` and `ErrUnsupportedAgent` are also `ErrBadInput` where
`Define` or `Delegate` refuses them; at a wake they are the error alone.

| Error | Class | Also matches | Returned by, and when | Do |
|---|---|---|---|---|
| `ErrNotFound` | not found | `journal.ErrNotFound` | every verb of a session the Storage does not hold (never started, or deleted; `Delete` succeeds); a turn handle on the child of a subagent call still waiting for a `MaxSubagents` slot; an approval id the session never opened; `Turn.FollowUp` of a steer that started no follow-up turn | check the key (namespace + id), or `Start` it; for a waiting subagent call, cancel the parent's turn |
| `ErrExists` | conflict | `journal.ErrExists` | `Storage.Import` of a session the Storage holds | delete it first, or keep it |
| `ErrConflict` | conflict | `journal.ErrConflict` | a write that does not follow the journal; an `IdempotencyKey` used before for that verb with other content ("the IdempotencyKey was used before for a <verb> with other content"): a `Delegate` key with another definition or task, a `Fork` key at another record | use a new key for a new write; otherwise a bug in the caller or a store: investigate |
| `ErrFormat` | not servable | `ErrNotServable`, `journal.ErrFormat` | `Start`, the reads and a wake of a session of another format (weft 0.25 or earlier) | finish its open work on weft 0.25; it is not migrated |
| `FormatError` | not servable | `journal.ErrFormat` | the same, as a type: `Got` is the header's format | as `ErrFormat` |
| `ErrSessionTooNew` | not servable | `ErrNotServable`, `journal.ErrSessionTooNew` | `Start`, every read (`Info`, `Messages`, `Status`, `Usage`, `Entries`, `Watch`, `Turn.Wait`, `Turn.Events`, `Children`, `ToolApprovals`, …), every write (`Send`, `Steer`, `Cancel`, `SetInfo`, `AddRecord`, `AddMessage`, `Label`, `Pin`, `Grant`, `Revoke`, `Delegate`, `Branch`, `Fork`, `ApplyCompaction`, `Uncompact`, `Worker.Compact`, every answer of an approval) and a wake of a session whose `min_reader` is above this build's reader, or that holds a critical record kind it does not know: a reader below `min_reader` may misread it. Refused before any write, from one Stat, no record read (a write that reads the session anyway checks that read; `Send`, `SetInfo`, `AddRecord` and `Grant` read one Stat for it). `Export`, `Delete` and `Erase` still work (they copy or remove the stored bytes without reading them as records), and so does `Storage.Import` of its export (it copies the bytes; reads and writes of the imported session then refuse it); `Storage.Sessions` lists it with `Unreadable` set. A critical record this build does not know, in a session whose `min_reader` was not raised, is found only by a verb that reads the records (every read, a wake, and a write that reads the session): `Start`, `Send`, `SetInfo`, `AddRecord`, `Grant` and `Sessions` read the header and one Stat, not the records, and accept it | upgrade this worker |
| `ErrErased` | gone | `journal.ErrErased` | every write and bounded read of an erased session, `Start` included (a Worker's wake acknowledges it: `Wake` returns nil); an iterator over it (`Entries`, `Watch`, `ApprovalAudit`, `Children`) yields what remains first | none: it is closed for writes |
| `ErrCap` | fix the call | `journal.ErrCap` | a write over a journal cap; near `MaxSegmentRecords` a `Send`, `Steer` or an approval's answer (and the delegations that offer) the session has no room to consume is refused at once and stores nothing (limits L7) | start a new session or write less; a `Cancel` of the open turn is still taken: the segment's last record is kept for it (a cancel of a turn not started yet needs room like any row; one a `Send`'s ended `ctx` offers is logged when refused, and the turn runs); see the limits page |
| `CapError` | fix the call | `journal.ErrCap` | the same, as a type: `Cap`, `Limit`, `Got` | as `ErrCap` |
| `ErrClosed` | fix the setup | | every call that reaches the store of a closed `Storage`, a wait on it included | open the Storage again |
| `ErrBusy` | retry | | `Send` with `BusyReject` while a turn is open or queued; `Branch`, `AddMessage`, `Uncompact`, `Worker.Compact` while a turn is open | retry later |
| `ErrDamaged` | not servable | `ErrNotServable`, `journal.ErrCorrupt` | `Start`, the bounded reads and a wake of a journal that breaks a rule every writer keeps, or whose bytes the store cannot read back (`journal.ErrCorrupt`); a wake of a session whose stored count of unread inbox rows is above the rows there are (a partial restore: each wake does the work it finds, then fails, as no release can succeed; under `Run` a message sent through the Worker's own Storage is still served at once, one from another process within a lease TTL); an `Export` of a session that misses a record; an `Import` of an export in which a record before the last is missing, moved or has a changed envelope. A changed envelope of the last record, and records missing at the end, are not found: an export does not name its head (§2, "Moving a session"). A changed payload is not found by `Export`, `Import` or a read, which take payloads as stored: only a fork, and a wake for the calls it decides on or runs, check them. An iterator yields what it read before the damage, then it; `Watch` of a journal damaged past what it yielded goes on until `ctx` ends; `Export` and `Delete` still work | stop and investigate; restore from a backup |
| `ErrLeaseLost` | retry | | `Worker.Wake` whose lease ran out on its local timer (no renewal within 0.9 × `LeaseTTL`), or on the store's clock with no other wake having claimed the session: it stopped writing. It is not `journal.ErrFenced`, which `Wake` acknowledges with nil | retry the wake once the lease lapses (`Run` does, a lease TTL later); if frequent, raise `LeaseTTL` or fix store latency |
| `ErrWakeBudgetTooSmall` | not servable | `ErrNotServable` | a wake whose `WakeBudget` cannot fit a step | set `ModelTimeout`, tool timeouts and approval rule bounds (`weft.ApprovalRuleTimeout`) that fit `WakeBudget` (§5, §7) |
| `ErrBadInput` | fix the call | | a call refused as written, before anything is offered: an option out of its range, a malformed key, `IdempotencyKey` ("idempotency key …: ' ' at byte 1: an idempotency key is 1 to 128 bytes of A-Z a-z 0-9 . _ : -, starting with a letter or a digit") or approval id ("not an approval ID: …"), a missing required `IdempotencyKey` (`Turn.FollowUp` needs the steer's), an option the verb does not take, a reserved actor, a message that is not a user message, `SetInfo` naming neither a title nor metadata (`Title("")` counts as not given) | fix the call |
| `ErrReservedKey` | fix the call | `ErrBadInput` | metadata under `weft.` (`Start`, `Fork`, `SetInfo`), a record kind under `weft/` (`AddRecord`, `AddMessage`) | rename the key |
| `ErrNoEntry` | not found | | `Branch`, `Label`, `Pin`, `Fork`, `Path` of a record the session does not hold (`no such entry: record "<id>"`); `Revoke` of a grant neither recorded nor offered (`no such entry: grant "<id>"`); `Uncompact` with no compaction on the leaf's path | read the entries again |
| `ErrNotPinnable` | fix the call | | `Pin` of a record that carries no message | pin a message's record |
| `ErrSignatureRequired` | fix the call | | an unsigned answer on a session that requires signed decisions, or an unsigned approve, edit or resolve of an approval that needs more than one approver | `Submit` a decision signed with a key of the Storage's keyring (`ApproverKeys`) |
| `ErrAlwaysUnderQuorum` | fix the call | | `ApproveAlways` (or a signed approve-always) of an approval that needs more than one approver | answer with `Approve` |
| `ErrAlwaysNotAllowed` | fix the call | | `ApproveAlways` (or a signed approve-always) of an approval whose tool has no `weft.AllowAlways`, as the approval says or as the Worker has the tool now | answer with `Approve`, or build the tool with `weft.AllowAlways` for its later approvals |
| `ErrGrantPredicate` | fix the call | `ErrBadInput` | `Grant` whose predicate could never match | fix the grant's predicates |
| `ErrPrompt` | turn outcome | | the error `Turn.Wait` returns for a run whose instructions could not be made from the definition's prompt (`Instructions`); from `Send`, with `ErrBadInput`: `Values` it refused, nothing stored; from `Delegate`, with `ErrBadInput`: the session's newest run has no value the definition requires, nothing created | send the values the prompt declares; the good ones of the failed message stay set |
| `ErrRestartLimit` | turn outcome | | the error `Turn.Wait` returns for a turn whose model step restarted `MaxRestarts` times in a row with no recorded answer | find what kills the process mid-step; send again |
| `ErrSubagentDepth` | fix the call | | `Define` of a subagent whose definition has subagents, `Delegate` of such a definition (both also `ErrBadInput`), `Delegate` on a child session | delegate from the top-level session; subagents are one level deep |
| `ErrNothingToCompact` | no-op | | `Worker.Compact`, `Worker.PreviewCompaction`, `ApplyCompaction` of a session with nothing to summarize | none |
| `ErrCompactionSkipped` | no-op | | `Worker.Compact` or `Worker.PreviewCompaction` of a session whose `CompactionConfig.Before` hook returned `SkipCompaction` ("compaction skipped by CompactionConfig.Before") | none: the hook decided |
| `ErrSummaryTruncated` | fix the setup | | a compaction whose summary the model cut off at its output cap | give the summary model more output room, or ask for less |
| `ErrInvalidCompaction` | conflict | | `ApplyCompaction` of a plan that does not fit the session | preview a new plan |
| `ErrCompactConfig` | fix the call | `ErrBadInput` | `Define` with a `CompactionConfig` that cannot work (a negative number, a negative `ClearOldToolResults`, a `Summarizer` beside `SummaryModel`, a `Window` that cannot hold `Reserve` and `KeepRecent`), naming the field | fix the field |
| `ErrKeyMismatch` | not servable | `ErrNotServable` | `SQLite` or `NewStorage` outside memory given neither `Keys` nor `InsecureDerivedKeys`; an empty secret from the `KeySource`; a session whose key check does not match the Storage's secret for its `key_ref` (`Start`, `Fork`, a wake) | pass `thread.Keys(src)`; open the session on a Storage with the keys it was created under |
| `ErrKeyNotDestroyed` | fix the setup | | `Erase` that erased the content but not the secret it was written under | `Destroy` failed (its error is wrapped too): call `Erase` again; the source cannot destroy: destroy or rotate the master key in the key service (§11) |
| `ErrErasureIncomplete` | retry | | `Erase` or `Delete` on SQLite while a reader held the write-ahead log until `ctx` ended: removed bytes may still be in it (the value is `sqlitestore.ErrErasureIncomplete`) | call `Erase` again once the reader is gone (§11) |
| `ErrStillRunning` | retry | | `Erase` or `Delete` that is done with the store, while a model call, a tool or a telemetry provider of the session ignores its cancel in this process, after 10 seconds or once `ctx` ended | call it again: nil once nothing runs (§11) |
| `ErrUnknownDefinition` | not servable | `ErrNotServable` | a wake of a session whose definition the Worker does not serve, a delegated child's among them; nothing is written | serve its definition, or bind the child's definition to the parent's with `thread.Subagent` |
| `ErrDefinitionMismatch` | conflict | | `Start` of a session that runs another definition | start it from its own definition |
| `ErrNoKeyring` | not servable | `ErrNotServable` | a wake of a session requiring signed decisions, or `NewWorker` over a definition with a tool that needs more than one approver, on a Storage with no approver keys | give the Storage `ApproverKeys` |
| `ErrNoWorker` | fix the setup | | a write a wake applies through a Storage no Worker was built on and not built with `ExternalWorkers()` | build a Worker on the Storage, or pass `ExternalWorkers()` |
| `ErrNotServable` | not servable | | the class of the errors above marked with it; alone, a wake of a session of a test run (its header has `ext.eval`), whose tools must not run | dead-letter the key, or leave it to a worker that serves it |
| `ErrUnsupportedAgent` | fix the call | | `Define` (also `ErrBadInput`) or a wake of an agent that uses `PrepareStep` | remove it |
| `ErrTurnEnded` | conflict | | `Turn.Steer` of a turn that has ended (a child's turn included: nothing is offered, no follow-up starts) | read the turn's `Result`; send a new message |
| `ErrApprovalClosed` | conflict | | an answer to an approval already closed (another answer applied first, an edit, the turn canceled) | read it (`Info`) or the open ones (`ToolApprovals`) and answer those |
| `ErrApprovalExpired` | conflict | `ErrApprovalClosed` | an answer to an approval past its `ApprovalExpiry` | as `ErrApprovalClosed` |
| `ErrUnknownCallClosed` | conflict | | `Done` or `NotDone` of an unknown call that has another answer, recorded or waiting (a waiting `NotDone` does not refuse a `Done`); it names who, when and which answer | read the call (`Info`) |
| `ErrNotUnknown` | conflict | | a verb of `UnknownCallHandle` on a call whose outcome is known | read the open ones (`UnknownCalls`) |
| `ErrTooEarly` | retry | | `NotDone` while the call may still take effect | look in the outside system and call again after the time it names (§10) |
| `TooEarlyError` | retry | `ErrTooEarly` | the same, as a type: `NotBefore` | as `ErrTooEarly` |
| `ErrTookEffect` | fix the call | | `NotDone` of a call an earlier attempt of which reported success | say `Done` |
| `ErrCopied` | fix the call | | `NotDone` in a fork, of a call it copied | say it in the original session (`UnknownCall.CopiedFrom`) |
| `ErrNotApplied` | conflict | | `WaitApplied` or `AuditEntry.Refused` of an answer the worker kept as evidence for a reason no other error names: its approver was counted already, the call needs more signed approvals than this approval can give, or the reader cannot tell why (a signed answer whose key its `ApproverKeys` lack, its content erased, the worker's own evidence beside it); the answer itself may be valid | read the approval (`Info`) and `ApprovalAudit`; answer it again if it is still open |
| `ErrNotRun` | turn outcome | | with `ErrCanceled`, the error `Turn.Wait` returns for a turn canceled after it started and before its first model call started (a turn whose model call a cancel stopped in flight ran: `ErrCanceled` alone) | send again if it still matters |
| `ErrDropped` | turn outcome | | the error `Turn.Wait` returns for a turn canceled before it started: no model saw its message | send again if it still matters |
| `ErrCanceled` | turn outcome | | the error `Turn.Wait` returns for a turn that ended canceled (`Turn.Cancel`, a `BusyInterrupt` or `BusyRollback` send) | read the records |
| `ErrBadSignature` | fix the call | | `Submit` of a signed decision whose signature does not verify (another key, another call than the stored one, a decision signed by another weft version), or on a Storage with no `ApproverKeys` | sign the approval again, as `Info` returns it, with a key of the Storage's keyring; from `WaitApplied`, when a Worker without the key or of an older version took it: submit it again once every Worker is right |
| `ErrUnknownKey` | fix the call | `ErrBadSignature` | `Submit` of a decision signed under a key id the keyring does not hold | add the key to `ApproverKeys`, or sign with one it holds |
| `weft.ErrInvalidDecision` | fix the call | | a decision that is invalid itself: one for another call or approval, an edit that is not a JSON object, and, from `Edit(…, WaitApplied())` naming the tool, edited arguments the tool does not take (the approval stays open under its ID; the cause is one Warn line in the worker's log); the call's error is also `ErrBadInput` | fix the answer |

Near-duplicates, told apart:

- `ErrDropped`, `ErrNotRun`, `ErrCanceled`: all a canceled turn. Dropped:
  canceled before it started, its message reached no model. Not run
  (always with `ErrCanceled`): it started, and was canceled before its
  first model call started. Canceled alone: canceled once a model call
  had started, between steps or with the call in flight (stopped);
  `Result.Run` holds the model steps that answered (nil when the first
  call was the one stopped).
- `ErrNoEntry`, `ErrNotFound`: no such record in a session that exists,
  against no such session (or turn, or approval).
- `ErrFormat`, `ErrSessionTooNew`: a session written by an older weft
  (format 7 or earlier, finish it there), against one a newer weft wrote
  (upgrade this one).

Errors from other packages that reach you:

- `journal.ErrFenced`: a write by a wake whose lease another wake took.
  `Worker.Wake` acknowledges it (returns nil); it reaches code that
  calls a `journal.Store` itself. It matches no thread error, and
  `ErrLeaseLost` (retry) does not match it.
- `journal.ErrNotCanonical`: stored bytes with no canonical form (a store
  or a hand edit wrote them), from a store's read. Treat it as
  `ErrDamaged` (**not servable**: stop and investigate); it does not
  match `ErrDamaged`.
- `weft.ErrInvalidDecision`: the row above.
- `sqlitestore.ErrLayout`: `SQLite` of a file that is not a journal file
  of this layout: point at the right file (**fix the setup**).
- `context.Canceled`, `context.DeadlineExceeded`: the call's own `ctx`
  ended; the error wraps it and says where things stood (a `Turn.Wait`:
  the turn's state and the lease). A Worker's `Run` cuts a wake off at
  the end of `ShutdownGrace` with the cause `weft.CancelCause` of kind
  `thread.ShutdownKind` (`"thread.shutdown"`): a tool handler reads it
  from `context.Cause(ctx)` and matches it with
  `errors.Is(cause, weft.CancelCause(thread.ShutdownKind))`.
- A `KeySource`'s own errors: wrapped as they are (`Start`, `Fork`, a
  wake, and `ErrKeyNotDestroyed` from `Erase`); an empty secret is
  `ErrKeyMismatch`.

A wake that panicked in its own goroutine (an engine or storage fault,
contained) returns an error reading `thread: wake of "key": wake
panicked: …`: it does not release its lease or end the turn; report it,
the first wake after the lease TTL recovers. A model or tool handler
panic is not one: core contains it (the model's ends the turn
`model_error`; a handler's is the call's `error` if Safe, else
`unknown`).

## 14. Observability

A wake derives the session's state facts from the records it commits
(approval requests and decisions, grants, subagent calls, navigations,
labels, pins, receipts, interrupts, compactions, forks) and emits them
as OTel log records through the agent's `LoggerProvider`, each filed
under a turn: `weft.run.id` is the turn id, beside the session's
identity (`weft.session.id`, `weft.session.namespace`,
`weft.session.public_id` with `thread.PublicID`, the fork origin and the
parent session of a child). The kinds and their bodies are in
[docs/record-contract.md §4](record-contract.md). The journal is the
record; these are an index of it, and a destination that drops one
changes nothing the session does. Emission runs off the wake's
goroutine, so a slow exporter never eats the lease. `Close` and
`Worker.Wake` hand the records to the provider before they return,
bounded by their context. Records of an append committed just before a
wake died are not emitted again (limits page).

One turn is one trace, whichever wakes and Workers ran it: its id follows
from the turn's id, and nothing is stored for it. A span of your own around
`Worker.Wake` or `Worker.Run` stays in your trace; each model step's
`invoke_agent` span links to it (record-contract.md, "Format 8 changes").

The model and tool calls of a wake are ordinary core runs: their spans
and records carry the session's stored metadata (`Metadata`, section 8)
and its identity keys.

## 15. Hooks: where your code runs

Every function of yours that weft calls, in a wake and in the calls
that need one (`Branch`, `Erase`, `Start`, `Fork`), with what it can
count on. "Under the lease" means the wake holds the session: nothing
else writes it meanwhile, and a hook that blocks keeps it held (the
lease is renewed while the wake lives) and holds one `Concurrency` slot
of `Worker.Run`; `Run`'s shutdown waits for the wake. Every hook runs in
the process whose Worker runs the wake (on a queue, whichever process
took the key), never in the process that called `Send` or answered.

A panic in a hook below is contained, logged once, and fails only the
operation the hook belongs to, as an error from that hook would. The
log line is one Warn `thread: hook panicked` with `hook=` and
`session=`, through the definition agent's logger (`core.Logger`); a
call no definition is in (`Branch`, `Erase`, `Fork`) logs through
`slog.Default`. There are two exceptions. The tool handlers and the
model are contained by core, as a tool or model failure (the table
says the outcome). A panic in the `LoggerProvider` drops the record
with one Debug line `thread: session record dropped`: the provider
cannot report its own failure through itself.

| Hook | When, which goroutine | How often | ctx | Panic | Blocking | Error |
|---|---|---|---|---|---|---|
| Tool handler, tool middleware (`WrapTools`) | under the lease, one goroutine per call (at most `Parallelism`) | at most once per attempt. Found on resume: a call with no `started` mark on any attempt never ran and is dispatched again, whatever its class, within its frozen deadline (else `canceled`); one cut off after a mark runs again if `Idempotent`, again under its stored key if `IdempotentByKey`; any other asks the tool's `Reconcile` when it has one ("found": its result; "not found": runs again once the old attempt can no longer land; an error, panic or no answer: `unknown`), else ends `unknown`; at most 3 automatic re-runs per call | the wake's, carrying `SessionFromContext` and run metadata, ended at the call's deadline (the tool's `Timeout`, else the agent's `Timeout`, else 5 min), at the lease's loss and at shutdown | contained by core: a Safe call's result is an error naming the panic, any other is `unknown` | abandoned at its deadline; the wake goes on. An `Idempotent` call reads "timed out"; any other reads `unknown`, and an answer of its own after the deadline is recorded late over it | the model reads it as the tool's error; `ErrOutcomeUnknown` is `unknown` (an `Idempotent` call's is an ordinary error); `ErrApprovalRequired` is an ordinary error |
| Model, model middleware (`WrapModel`) | under the lease, a goroutine of its own per model call | at least once per step: a wake that dies before recording the answer asks again (bounded, limits page) | the wake's, with `ModelTimeout` | contained by core: the turn ends `model_error` | `ModelTimeout` cancels it, then the wake waits for it to return: a model that ignores its context holds the wake | core's retries, then the turn ends `model_error` |
| `StopWhen` condition | under the lease, the wake's goroutine | each time a model step's calls settle | none | logged; the turn ends `model_error` with the panic | holds the wake | n/a: a met condition ends the turn |
| Tool `Reconcile` | under the lease, a goroutine of its own | at each recovery of a call that may have started and is neither `Idempotent` nor `IdempotentByKey` | the wake's | logged; as its error | abandoned at the tool's timeout: the call stays `unknown` | the call stays `unknown` |
| `seam.ParkSource` | under the lease, the wake's goroutine, before a model step's calls are written | once per tool per model step; core reads it again for each call it serves | the wake's | logged; the call parks (its set is unknown: fail closed). A panic in core's read is core's own Warn line `park source panicked`, with the same outcome | holds the wake | n/a: it returns no error |
| `weft.ApprovalRule` (a tool's) | under the lease, before the call's first records, one goroutine per call of a model step it judges, all at once | once per call; again only after a crash before the call's first records | its own bound (`weft.ApprovalRuleTimeout`, default 10s) on the Storage's clock, the lease renewed while it runs; under a `WakeBudget` the batch is reserved its longest bound | logged once (hook `ApprovalRule`); evidence `panic`, the call waits | abandoned at its bound (its late answer dropped); evidence `timeout`, the call waits | n/a: `AskApprover` leaves the call to a person (evidence `declined`) |
| `OnApproval` | after the wake released the lease, on the wake's goroutine | at most once per open, counted approval and close of an approval a person was asked about (a wake that dies, or whose post-wake read fails, tells nothing); not in order across wakes | the wake's, without its cancel | logged; nothing else | the session is free (a decision and another wake go on), but `Wake` does not return and the `Concurrency` slot is held until it returns; `Run`'s shutdown waits for it | n/a |
| `CompactionConfig.Estimator` | as the compaction hooks below, wherever the trigger or a cut needs an estimate | each estimate, until one fails: the wake asks it no more | the wake's; manual: the caller's | reported once per wake, through `Failed` and one log line; automatic compaction is off for the rest of the wake and the turn goes on; `Compact` and `PreviewCompaction` return the error | holds the wake or the call | n/a: it returns no error (see the field's godoc) |
| `CompactionConfig`'s `Trigger`, `Before`, `Summarizer` (and the summary model), `CheckSummary`, `Trimmer` | automatic compaction: under the lease, the wake's goroutine (the compaction's own goroutine for the plan), between turns and before a model call; manual: on the caller of `Worker.Compact` or `PreviewCompaction` | until a compaction is recorded; again after a crash | the wake's, and `ModelTimeout` for all of them together (§8); manual: the caller's | logged (`hook=` names the field; the summary model's: `CompactionConfig.SummaryModel`, the agent's model's: `Agent.Model`); the compaction fails (`Failed`; `Compact` and `PreviewCompaction` return the error) and the turn goes on, except on the overflow re-run, whose failure ends the turn with it stored in the turn's end, naming the hook in plain words ("the before hook", "the summarizer panicked: …"), never a Go identifier; a panicking trigger fires nothing | holds the wake or the call | the compaction fails, the turn goes on |
| `CompactionConfig`'s `After`, `Failed` | under the lease, the wake's goroutine, after the compaction's append (or its failure) | at most once | the wake's | logged; nothing else | holds the wake | n/a |
| `Keys` (`KeySource.Secret`) | before the claim, on the wake's goroutine; also in `Start`, `Fork` and `Delegate`, on the caller's | every wake, never cached | the `Wake` caller's | logged; as its error ("the KeySource panicked") | holds the wake before its claim | the call fails; a wake's failure is transient (retry); an empty or wrong secret is `ErrKeyMismatch`, not servable |
| `KeyDestroyer.Destroy` | in `Erase`, on its caller's goroutine, once the content is erased | once per `Erase` | `Erase`'s | logged; as its error | holds `Erase` | `Erase` wraps it in `ErrKeyNotDestroyed`; the content stays erased and the checkpoint still runs; call `Erase` again (§11) |
| `SummarizeAbandoned` | in `Branch`, on its caller's goroutine, before the row is offered | once per `Branch` | `Branch`'s | logged; as its error | holds `Branch` | `Branch` fails and writes nothing |
| The agent's `LoggerProvider` (session records, section 14) | off the wake, on an emitter goroutine, after each append | at most once (records of an append before a crash are not emitted) | none | contained, logged at Debug, the record dropped | never holds the wake; `Wake` waits for the records at most a lease TTL after the release. Until the provider takes them, later wakes of the definition queue behind them (at most 10,000 records, the rest dropped with a Warn line), so a dead backend holds one emitter goroutine per wake that was running, not one per wake | n/a |
