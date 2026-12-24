package thread

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// Storage is where sessions live: a format-8 journal store (Memory in
// process, SQLite in one database file, or a store of the caller's
// through NewStorage), the one cache every Session reference and Worker
// on it reads the sessions through, the key material every session's
// keys and commitments derive from, the approver keys signed decisions
// are verified under, the lease TTL of every wake, the clock, and the
// Actor its writes are stamped with. Every session on a Storage runs
// under its settings. Any number of Workers and processes may share one
// store: the lease per wake keeps one writer at a time, and the cache is
// checked against the store at every read, so a write from another
// process is seen at the next read.
//
// What the model calls of a Storage's Workers stream (token deltas) is
// not stored: it reaches the Turn.Events readers on the same Storage
// alone, through its in-process event hub, never another Storage, in
// this process or another. On a Storage with a Worker every model call
// streams, and the hub keeps one copy of the text and reasoning of each
// call in flight, freed when the call returns, so a reader joining
// mid-call gets the answer so far.
//
// Session returns the reference to one session, whose verbs read and
// write it (Delete, Erase and Export among them). A Storage has no
// method that appends to a session: every write goes through the engine
// (a Session's verbs, a Worker's wakes). The Storage's own verbs are
// Sessions, which lists the sessions, Import, which stores a whole
// exported session, and Close: close it when done.
type Storage struct {
	js    journal.Store
	views *engine.Views
	keys  KeySource // nil: the secret derives from the key_ref (InsecureDerivedKeys, or Memory)
	clock Clock     // nil: the system's
	// approvers verifies signed decisions (ApproverKeys); nil: none
	// verifies.
	approvers *Keyring
	ttl       time.Duration // every wake's lease (LeaseTTL)
	actor     Actor         // the sender of every write (Actor)
	// actorNamed: the Actor option named actor; else it is defaultActor,
	// which no header records as a session's creator (creator).
	actorNamed bool
	// memory: js is a memstore.Store, so no secret exists outside the
	// process unless keys is set.
	memory bool
	// close closes what the Storage opened itself (SQLite's database);
	// nil when it opened nothing.
	close func() error

	// gate is held for reading by every store call (gated) and for
	// writing by Close, so Close returns once the calls in flight have,
	// and closed is set under it.
	gate   sync.RWMutex
	closed bool

	// offers tells the running Workers (Worker.Run) of every row offered
	// through the Storage, by session key.
	offers offerFanout

	// onApproval is the OnApproval hook; nil: none.
	onApproval func(context.Context, ToolApproval)

	// external: the Storage's sessions run in Workers elsewhere
	// (ExternalWorkers), so a write needs no Worker built on it.
	external bool
	// worker is set by the first NewWorker on the Storage, and stays set.
	worker atomic.Bool
	// serving are the Workers built on the Storage and still in use: Send
	// checks values against their definitions' prompts.
	serving workerList
	// hub hands what this Storage's Workers' model calls stream to the
	// readers of the turns' events on it (Turn.Events).
	hub hub
	// running is what Erase and Delete end.
	running running
}

// offerFanout is a Storage's in-process fan-out of offered rows: each
// listener is called with the key of every session a row was offered
// to through the Storage, after the store accepted it, on the offering
// goroutine. A row offered through another Storage or process is not
// heard: Worker.Run sweeps Due for those.
type offerFanout struct {
	mu   sync.Mutex
	next int
	fns  map[int]func(SessionKey)
}

// listen adds fn and returns the function that removes it.
func (f *offerFanout) listen(fn func(SessionKey)) (stop func()) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.fns == nil {
		f.fns = map[int]func(SessionKey){}
	}
	id := f.next
	f.next++
	f.fns[id] = fn
	return func() {
		f.mu.Lock()
		defer f.mu.Unlock()
		delete(f.fns, id)
	}
}

// watch returns a channel told of each row offered to k through the
// Storage (a pending tell is not repeated) and the stop that ends it:
// a wake awaiting a model call listens on it (engine.Worker.Offers).
func (f *offerFanout) watch(k journal.SessionKey) (<-chan struct{}, func()) {
	c := make(chan struct{}, 1)
	stop := f.listen(func(o SessionKey) {
		if o == k {
			select {
			case c <- struct{}{}:
			default:
			}
		}
	})
	return c, stop
}

// offered calls every listener with k, holding no lock.
func (f *offerFanout) offered(k SessionKey) {
	f.mu.Lock()
	fns := make([]func(SessionKey), 0, len(f.fns))
	for _, fn := range f.fns {
		fns = append(fns, fn)
	}
	f.mu.Unlock()
	for _, fn := range fns {
		fn(k)
	}
}

// A KeySource holds the secret each session's keys and commitments
// derive from, one per key reference: a session's header names its key
// reference, minted at random when the session is created. A child session's secret derives from its parent's, so a
// source is asked only for the key references of sessions that are not
// child sessions. A key service (a KMS) implements it.
type KeySource interface {
	// Secret returns the secret keyRef names. The same keyRef must
	// always return the same bytes: a session started or woken under
	// another secret is refused with an error wrapping ErrKeyMismatch,
	// as is an empty secret. An error fails the call that needed the
	// secret, wrapped. The Storage never caches a secret: Secret is
	// called at each Session.Start, each wake, each Fork and each
	// Delegate, so a source behind a network call (a KMS)
	// caches what it may itself.
	//
	// In a wake it runs before the claim, on the wake's goroutine, with
	// the Wake caller's ctx; elsewhere on the caller's goroutine. A
	// panic is its error. An error fails the call that needed the
	// secret: a wake as a transient error, no lease taken.
	Secret(ctx context.Context, keyRef string) ([]byte, error)
}

// A KeyDestroyer is a KeySource that can destroy a secret: one that
// stores a secret per key reference implements it. Session.Erase calls
// Destroy for the key reference of the session it erased, once its
// content is erased; a source without it makes Erase return an error
// wrapping ErrKeyNotDestroyed.
type KeyDestroyer interface {
	// Destroy destroys the secret keyRef names, for good: Secret never
	// returns it again. Destroying a secret destroyed already, or one
	// the source never held, returns nil, so a repeated Erase succeeds.
	// It runs on Erase's goroutine, with Erase's ctx. A panic is its
	// error, reported once (one Warn "thread: hook panicked" line
	// through slog.Default). An error fails Erase with
	// ErrKeyNotDestroyed, wrapped with it; the content stays erased.
	Destroy(ctx context.Context, keyRef string) error
}

// StorageOption configures a Storage: Memory, SQLite or NewStorage.
type StorageOption interface{ applyStorage(*storageConfig) }

type storageOption func(*storageConfig)

func (o storageOption) applyStorage(c *storageConfig) { o(c) }

type storageConfig struct {
	keys       KeySource
	insecure   bool
	clock      Clock
	approvers  *Keyring
	ttl        time.Duration
	cacheBytes int64
	cacheTTL   time.Duration
	actor      Actor
	// actorNamed: the Actor option named the default (a session's
	// creator is recorded only for a named actor).
	actorNamed bool
	external   bool
	onApproval func(context.Context, ToolApproval)
	bad        error // an option thread does not declare (each)
}

func foldStorage(opts []StorageOption) storageConfig {
	c := storageConfig{ttl: DefaultLeaseTTL, actor: defaultActor}
	c.bad = each(opts, func(o StorageOption) { o.applyStorage(&c) })
	return c
}

// check refuses an option value out of its range, naming the option
// and the range: a lease TTL under the store's millisecond, a negative
// cache bound or idle TTL. It matches ErrBadInput.
func (c storageConfig) check() error {
	if c.bad != nil {
		return c.bad
	}
	if err := c.actor.check(); err != nil {
		return err
	}
	switch {
	case c.ttl < time.Millisecond:
		return fmt.Errorf("%w: LeaseTTL(%v): out of range: 0 (the default, %v) or at least 1ms", ErrBadInput, c.ttl, DefaultLeaseTTL)
	case c.cacheBytes < 0:
		return fmt.Errorf("%w: CacheBytes(%d): out of range: 0 (the default, 64 MiB) or above", ErrBadInput, c.cacheBytes)
	case c.cacheTTL < 0:
		return fmt.Errorf("%w: CacheIdleTTL(%v): out of range: 0 (the default, 5m) or above", ErrBadInput, c.cacheTTL)
	}
	return nil
}

// Keys returns the StorageOption naming where every session's secret
// comes from (KeySource). A Storage outside memory needs it, or
// InsecureDerivedKeys. A nil src is not a source: as if Keys were not
// given.
func Keys(src KeySource) StorageOption {
	return storageOption(func(c *storageConfig) { c.keys = src })
}

// InsecureDerivedKeys returns the StorageOption that lets a Storage
// outside memory run without Keys: each session's secret is then
// derived from its key reference, which the session's header stores. The
// keys still differ per session, but whoever reads the store can derive
// them, and destroying key material erases nothing. For tests, demos and
// stores whose content is not sensitive. With Keys given too, Keys is
// used.
func InsecureDerivedKeys() StorageOption {
	return storageOption(func(c *storageConfig) { c.insecure = true })
}

// WithClock returns the StorageOption making c the Storage's clock. For
// Memory and SQLite it is the store's clock, which every time rule
// (lease, wake, approval deadline, grant expiry) reads, and the engine's:
// the local clock of every Worker on the Storage (the lease timer, the
// tool deadlines and approval rules' bounds, Run's sweeps of Due) and the clock of the
// cache's idle sweep. With NewStorage the store
// keeps its own clock and c is the engine's only; Worker.Due, and the
// check before a wake's claim of whether a lease is live, still judge by
// c, so a c behind the store's clock serves wake times late by the skew
// and a c ahead claims early (Worker.Due says how). The default, and a nil
// c, is the system's clock. A test passes a clock it moves by hand, so
// no rule depends on the wall clock; two processes on one store are two
// Storages, each with its own clock. Erase's wait for a reader of
// SQLite's log is not a time rule: it runs on a real timer.
func WithClock(c Clock) StorageOption {
	return storageOption(func(cf *storageConfig) { cf.clock = c })
}

// LeaseTTL returns the StorageOption setting the lease of every wake of
// the Storage's sessions (0: the default, DefaultLeaseTTL): a writer
// that dies holding it leaves the session to the next wake this long
// after its last renew, and a wake renews it once half of it is gone.
// Every worker of a session should use the same TTL. A negative d, or
// one under a millisecond, which no store holds, is refused when the
// Storage is built: SQLite and NewStorage return an error matching
// ErrBadInput, and Memory panics with one.
func LeaseTTL(d time.Duration) StorageOption {
	return storageOption(func(c *storageConfig) {
		if d != 0 {
			c.ttl = d
		}
	})
}

// ApproverKeys returns the StorageOption naming the keyring signed
// decisions are verified under (ToolApprovalHandle.Submit, and every
// wake that applies one): one keyring for every session on the Storage,
// whoever opened it, so every process that submits a signed decision or
// wakes a session needs the same keys: give a new approver's key to the
// Workers first and to the signer last. Without it, and with a nil r, no
// signed decision verifies: Submit fails with ErrBadSignature.
func ApproverKeys(r *Keyring) StorageOption {
	return storageOption(func(c *storageConfig) { c.approvers = r })
}

// CacheBytes returns the StorageOption bounding the memory the Storage's
// cache of session folds takes, as estimated from the records it holds
// (their bytes, their payloads twice, and a fixed cost each) plus a
// fixed cost per session of about 2 KiB, so it bounds the number of
// sessions cached too: past it, the least recently read sessions are
// dropped, and a session larger than the whole budget is served but not
// cached. 0 is the default, 64 MiB; a negative n is refused when the
// Storage is built, as an out-of-range LeaseTTL is.
func CacheBytes(n int64) StorageOption {
	return storageOption(func(c *storageConfig) { c.cacheBytes = n })
}

// CacheIdleTTL returns the StorageOption setting how long the Storage's
// cache keeps a session's fold no reader has used. It bounds how long
// the content of a session erased or deleted by another process stays
// in this one's memory: such a fold is never served again, and is
// dropped at its next read or once it has been idle this long. 0 is
// the default, 5 minutes; a negative d is refused when the Storage is
// built, as an out-of-range LeaseTTL is.
func CacheIdleTTL(d time.Duration) StorageOption {
	return storageOption(func(c *storageConfig) { c.cacheTTL = d })
}

// ExternalWorkers returns the StorageOption of a process that builds no
// Worker: a front end whose sessions run in Workers elsewhere (a queue
// consumer, another service, a function invocation). Without it, a write
// a wake applies (Send, Turn.Steer, Turn.Cancel, an approval's answer,
// Grant, Revoke, Label, Pin, Branch, SetInfo, AddRecord, AddMessage,
// ApplyCompaction, Uncompact) through a Storage no Worker was built on
// (NewWorker) fails with ErrNoWorker before it calls the store, since
// nothing would ever run it. A process that builds a Worker, even one
// that only calls Wake, needs no ExternalWorkers. An OnApproval hook on
// such a Storage never fires: it runs where a Worker writes.
func ExternalWorkers() StorageOption {
	return storageOption(func(c *storageConfig) { c.external = true })
}

// OnApproval returns the StorageOption setting fn, the hook told of the
// changes of the approvals a person is or was asked about, as a Worker
// built on this Storage writes them: an approval opened (a call started
// waiting for a person; an edit's new approval, with its editor
// counted), an approver counted toward its quorum, and its close
// (approved, denied, edited, resolved, expired, canceled). An approval
// one wake both opened and closed waited for nobody and is not told: a
// call its tool's approval rule decided, an edit's new approval that its editor's
// approval met at once (the edited approval's close is told), a call
// canceled or expired before its wake ended. Its history stays in
// Session.ApprovalAudit. fn gets the approval as it stood at that
// change: State, Approved and DecidedBy say which. It fires for every
// session the Worker wakes, child sessions included (the approval's
// Session is the child, its Parent the session that started it). A nil
// fn sets no hook.
//
// It runs in the process whose Worker ran the wake that wrote the
// change (Run or Wake), never in a process that only answered it: on a
// Storage built with ExternalWorkers, where no Worker runs, it never
// fires. It runs once the change is durable and the wake has released
// the session's lease, on the goroutine of that wake, in record order
// within that wake, after one read of the session (bounded by a lease
// TTL). Its ctx carries the wake's values and is never canceled. A
// panic is contained and logged once; the wake and the other changes
// are unaffected.
//
// Delivery is at most once per change: a process that dies after the
// change is durable and before fn returns has not told it, and no other
// wake tells it again (nothing records what fn was told); a post-wake
// read that fails is logged and tells none of that wake's changes.
// Otherwise each change is told once, by the one wake that wrote it, so
// several Workers on one store never tell the same change twice. Order
// is not guaranteed across wakes, even of one session in one process:
// the post-wake work of two wakes may run at once. Over one approval's
// life (ID, State, len(Approved)) only moves forward: keep the furthest
// seen. To recover after a restart or a suspected loss, list the
// records, which are the truth: Session.ToolApprovals for the open
// approvals (or ToolApprovalHandle.Info for one), and
// Session.ApprovalAudit for what closed meanwhile.
//
// fn must return promptly: hand the approval to a queue or a channel.
// The session is not held while it runs, so a row reaching the session
// wakes it again at once, but fn holds the wake's Concurrency slot of
// Worker.Run (and Worker.Wake does not return) until it returns; a fn
// that blocks for good holds the slot for good, and Run's shutdown
// waits for it as for a tool handler that ignores its context. To
// answer an approval from fn, answer without WaitApplied: under Wake
// alone, or Run with Concurrency(1), no wake can read the answer while
// fn waits. A nil fn is no hook, the default.
func OnApproval(fn func(ctx context.Context, a ToolApproval)) StorageOption {
	return storageOption(func(c *storageConfig) { c.onApproval = fn })
}

// An Actor names who a write comes from: the verified sender an inbox
// row is stamped with. The host verified who is sending; weft builds no
// auth. An actor id holds no personal data, and is the same across the
// retries of one write (the row's dedupe digest includes it).
//
// The rule: every write takes an optional Actor, else the Storage's;
// the one exception is Session.Erase, which takes it as a required,
// positional argument. An Actor is itself an option: as a StorageOption
// it is the default of every write through the Storage (default
// "thread"; "" keeps it); as a StartOption, a SendOption, a
// CommandOption, a BranchOption, an InfoOption, a ForkOption, a
// DecideOption or a CompactOption the actor of that one write, so one
// Storage serves every user of a process. "" keeps the default.
//
// An Actor that starts with "weft:" is the engine's own (it speaks for
// a session under it): every write given one, and a Storage given one
// as its default, refuses it with an error matching ErrBadInput before
// any store call.
//
// Where it is kept, per verb (Entry.Actor reads it):
//   - Start: in the new session's header as its creator
//     (SessionInfo.CreatedBy; only an Actor named, by the call or by
//     the Storage's option: the unnamed default "thread" is recorded
//     as no one) and on its info records, the ones its
//     Title, Metadata and PublicID write. A Start that attaches to an
//     existing session writes nothing and keeps the first creator.
//   - Fork: in the fork's header as its creator and on its own info
//     records, the ones its Title and Metadata write. The records a Fork
//     copies keep their actors.
//   - Session.Delegate: in the child's header as its creator; the
//     child's task is recorded as sent by the parent session. A subagent
//     call's child is created by its parent: "weft:" and the parent's id.
//   - Grant, Revoke, Label, Pin, SetInfo, AddRecord, AddMessage, Branch,
//     ApplyCompaction, Uncompact, Worker.Compact and Erase: on the
//     records the write becomes.
//   - an approval's answer: on the decision record, and ApproveAlways's
//     grant; AuditEntry.Actor names the key of a signed one, which
//     ToolApproval.DecidedBy and Approved name too.
//   - Send, Turn.Steer and Turn.Cancel: on the records a wake writes for
//     them: a message's queued record and its turn's start, the steer,
//     the cancel.
//   - a write a wake refuses or drops (a message the busy policy
//     refused, a steer of a canceled turn, a second revocation, a
//     compaction whose leaf moved, …): on the inbox note it becomes.
//   - Delete and Storage.Import record no actor of their own.
//
// Records written before weft 0.27 carry none.
//
// An Actor, and a session's creator (SessionInfo.CreatedBy), is kept
// after Erase: the record envelopes and the header that hold it are
// hashed and never rewritten. Use an opaque id, never a name or an
// address.
//
// An Actor is who the host says sent the write: weft does not
// authenticate it. Only a signed decision (ApproverKey.Sign) proves who
// decided.
type Actor string

// check refuses an Actor of the reserved kind ("weft:", also in other
// letters or after spaces: the engine speaks for sessions under it) or with
// a control character (engine.CheckSender). It matches ErrBadInput.
func (a Actor) check() error {
	if err := engine.CheckSender(string(a)); err != nil {
		return fmt.Errorf("Actor %q: %w", string(a), err)
	}
	return nil
}

// defaultActor is a Storage's Actor when none is given.
const defaultActor Actor = "thread"

// creator is the creator a new session's header records
// (ext.created_by): a, when the call named it (named), else the
// Storage's Actor when its option named one, else none (""): the
// unnamed default is no one's name.
func (st *Storage) creator(a Actor, named bool) string {
	switch {
	case named:
		return string(a)
	case st.actorNamed:
		return string(st.actor)
	}
	return ""
}

func (a Actor) applyStorage(c *storageConfig) {
	if a != "" {
		c.actor, c.actorNamed = a, true
	}
}

func (a Actor) startOption(c *startConfig) {
	if a != "" {
		c.actor, c.actorNamed = a, true
	}
}

func (a Actor) applySend(c *sendConfig) {
	if a != "" {
		c.actor = a
	}
}

func (a Actor) applyCommand(c *commandConfig) {
	if a != "" {
		c.actor, c.actorNamed = a, true
	}
}

func (a Actor) applyBranch(c *branchCall) { a.applyCommand(&c.cmd) }

func (a Actor) applyInfo(c *infoCall) { a.applyCommand(&c.cmd) }

func (a Actor) applyFork(c *forkCall) {
	if a != "" {
		c.actor = a
	}
}

// CommandOption configures one write of a session or a turn: Steer,
// Cancel, Grant, Revoke, Delegate, Label, Pin, AddRecord, AddMessage,
// ApplyCompaction, Uncompact. Actor and IdempotencyKey are the
// members; the set is closed. Of two options of one kind the last wins.
type CommandOption interface{ applyCommand(*commandConfig) }

type commandConfig struct {
	actor Actor
	// actorNamed: an option named actor (Delegate records it as the
	// child's creator; Storage.creator).
	actorNamed bool
	key        string
	keySet     bool
	// bad: an option thread does not declare (each).
	bad error
}

// check refuses a write's options before anything is read or written:
// an option thread does not declare, then the Actor (Actor.check).
func (c commandConfig) check() error {
	if c.bad != nil {
		return c.bad
	}
	return c.actor.check()
}

// IdempotencyKeyOption is IdempotencyKey's option: a SendOption, a
// CommandOption, a BranchOption, an InfoOption, a ForkOption and a
// CompactOption.
type IdempotencyKeyOption interface {
	SendOption
	CommandOption
	BranchOption
	InfoOption
	ForkOption
	CompactOption
}

// idempotencyKey is the option IdempotencyKey returns.
type idempotencyKey string

func (k idempotencyKey) applySend(c *sendConfig)       { c.key, c.keySet = string(k), true }
func (k idempotencyKey) applyCommand(c *commandConfig) { c.key, c.keySet = string(k), true }
func (k idempotencyKey) applyBranch(c *branchCall)     { k.applyCommand(&c.cmd) }
func (k idempotencyKey) applyInfo(c *infoCall)         { k.applyCommand(&c.cmd) }
func (k idempotencyKey) applyFork(c *forkCall)         { c.key, c.keySet = string(k), true }
func (k idempotencyKey) applyCompact(c *compactCall)   { c.key, c.keySet = string(k), true }

// IdempotencyKey returns the option naming the caller's key for one
// write: Send, Turn.Steer, Turn.Cancel, Grant, Revoke, Delegate, Label,
// Pin, SetInfo, AddRecord, AddMessage, Branch, Fork, ApplyCompaction,
// Uncompact and Worker.Compact take it. A key names one write within
// (session, verb, Actor): the same key under another Actor, or through a
// Storage whose default Actor differs, is another write (for Send, a
// second turn); Fork and Delegate ignore the Actor when they recognise
// a retry (the first call's creator is kept).
//
// The rule, for every write:
//
//   - Every write is one inbox row; the call returns once the row is
//     durable, not once a Worker applied it.
//   - With a key, a repeat from any process, before or after the row was
//     applied, returns what the first call returned (the same Turn,
//     grant id, child or fork) and adds nothing. The same key with other
//     content or another target (another message, turn, grant, record,
//     task, …) is ErrConflict, reading "the IdempotencyKey was used
//     before for a <verb> with other content", and writes nothing.
//   - Without a key each call is a new row, except Turn.Cancel and
//     Revoke, named by the turn or grant they end: cancelling a turn
//     twice, or revoking a grant twice, is one write. Grant and Delegate
//     require a key (ErrBadInput without one).
//   - A verb that checks the session first (Turn.Steer, AddMessage,
//     Branch, ApplyCompaction, Uncompact, Worker.Compact) checks again on
//     a retry and writes nothing when the check refuses. ErrBusy means
//     retry with the same key once the turn ended. Any other refusal is
//     final, and does not say whether the first write applied: read the
//     session once it is at rest (Turn.Wait, Session.Status). For
//     Turn.Steer, ErrTurnEnded: Turn.FollowUp returns the follow-up turn
//     a steer that raced the end started, else Session.Entries holds the
//     steer record of the turn. For ApplyCompaction and Worker.Compact,
//     ErrNothingToCompact or ErrInvalidCompaction (ErrConflict for a
//     recomputed summary that differs): Session.Entries holds the
//     compaction record. For Uncompact, ErrNoEntry or ErrConflict:
//     Session.Entries holds the leaf record the undo wrote. A keyed
//     Branch with SummarizeAbandoned is recognised before its summarizer
//     runs: a retry returns nil, the first summary stands and the
//     summarizer is not called again; a row a build before weft 0.27
//     applied is not recognised: the retry runs the summarizer once and
//     returns ErrConflict. Turn.Cancel of a turn that has ended returns
//     nil and writes nothing, whatever the key.
//   - Keys live in the store's inbox: for the session's life in that
//     store, through every compaction, not across Export and Import.
//     After an import, a retry of a write applied before the export
//     returns the first result and writes nothing for Send, Grant and
//     Branch (their turn, grant and leaf record ids derive from the key
//     and the records hold them; a leaf a build before 0.27 wrote has a
//     random id, so that Branch applies again), and for Turn.Cancel and Revoke of a
//     turn that has ended or a grant revoked; it applies again for Label,
//     Pin, SetInfo, AddRecord and AddMessage; Turn.Steer,
//     ApplyCompaction, Worker.Compact and Uncompact meet their session
//     check (ErrTurnEnded, ErrNothingToCompact, ErrNoEntry); Delegate and
//     Fork return the same child or fork id and create that child or
//     fork in the new store when it holds none.
//
// A key is 1 to 128 bytes of [A-Za-z0-9._:-] starting with [A-Za-z0-9]
// (a UUID or ULID fits); anything else is ErrBadInput, before anything
// is written. The key itself is not stored, only digests over it; keep
// it free of personal data all the same.
func IdempotencyKey(key string) IdempotencyKeyOption { return idempotencyKey(key) }

// keyReused is the conflict of a write whose IdempotencyKey an earlier
// write of the same verb used with other content.
type keyReused struct{ verb string }

func (e keyReused) Error() string {
	return "the IdempotencyKey was used before for a " + e.verb + " with other content"
}

func (e keyReused) Unwrap() error { return ErrConflict }

// reused is err, the failure of the write verb names under an
// IdempotencyKey when keyed: a conflict of the key reads as keyReused.
func reused(verb string, keyed bool, err error) error {
	if keyed && errors.Is(err, journal.ErrConflict) {
		return keyReused{verb}
	}
	return err
}

// command folds opts over the Storage's Actor.
func (s *Session) command(opts []CommandOption) commandConfig {
	c := commandConfig{actor: s.st.actor}
	c.bad = each(opts, func(o CommandOption) { o.applyCommand(&c) })
	return c
}

// rowKey is the inbox key of a write under the caller's key (set): the
// digest of the key in the session (engine.RequestKey), else a fresh
// random key.
func (s *Session) rowKey(key string, set bool) (string, error) {
	if !set {
		return NewSessionID(), nil
	}
	if err := checkKey(key); err != nil {
		return "", err
	}
	return engine.RequestKey(s.key, key)
}

// checkKey refuses an IdempotencyKey outside its grammar: 1 to
// engine.MaxIdempotencyKeyBytes bytes of [A-Za-z0-9._:-], starting with
// a letter or a digit. The refusal is in ErrBadInput alone and names the
// rule and the first character that breaks it.
func checkKey(key string) error {
	rule := fmt.Sprintf("an idempotency key is 1 to %d bytes of A-Z a-z 0-9 . _ : -, starting with a letter or a digit", engine.MaxIdempotencyKeyBytes)
	switch {
	case key == "":
		return fmt.Errorf("%w: empty idempotency key: %s", ErrBadInput, rule)
	case len(key) > engine.MaxIdempotencyKeyBytes:
		return fmt.Errorf("%w: idempotency key of %d bytes: %s", ErrBadInput, len(key), rule)
	}
	for i, r := range key {
		ok := r < utf8.RuneSelf && (unicode.IsLetter(r) || unicode.IsDigit(r) || i > 0 && strings.ContainsRune("._:-", r))
		if !ok {
			return fmt.Errorf("%w: idempotency key %q: %q at byte %d: %s", ErrBadInput, key, r, i, rule)
		}
	}
	return nil
}

// Memory returns an in-process Storage: sessions in memory, gone when
// the process ends. It needs no Keys: without them each session's
// secret derives from its key reference, as under InsecureDerivedKeys.
// An option out of its range (LeaseTTL, CacheBytes, CacheIdleTTL) or
// an Actor of the reserved kind ("weft:") panics with an error matching
// ErrBadInput: Memory returns no error, so the refusal every other
// constructor returns is its panic (NewStorage over memstore returns it
// as an error). Its Sessions scans every
// session it holds: Memory is for development and tests.
func Memory(opts ...StorageOption) *Storage {
	c := foldStorage(opts)
	if err := c.check(); err != nil {
		panic(errorf("thread: memory: %w", err))
	}
	now := time.Now
	if c.clock != nil {
		now = c.clock.Now
	}
	return newStorage(memstore.New(now), c, nil)
}

// SQLite opens (creating it if needed) the SQLite database file at path
// as a Storage. The caller owes it a Close, which closes the database.
// Without Keys it is refused with an error wrapping ErrKeyMismatch,
// unless InsecureDerivedKeys is given. "" (an unset variable, say) and
// ":memory:" name no file and are ErrBadInput: Memory keeps sessions in
// memory. A file of another layout is
// refused with an error wrapping sqlitestore.ErrLayout
// (weft/journal/sqlitestore) and left unchanged; a weft 0.25 thread
// file is refused with a *FormatError (finish its open work on weft
// 0.25).
func SQLite(path string, opts ...StorageOption) (*Storage, error) {
	c := foldStorage(opts)
	if err := c.checkKeys(); err != nil {
		return nil, errorf("thread: sqlite %q: %w", path, err)
	}
	if err := c.check(); err != nil {
		return nil, errorf("thread: sqlite %q: %w", path, err)
	}
	now := time.Now
	if c.clock != nil {
		now = c.clock.Now
	}
	if path == "" || path == ":memory:" {
		return nil, errorf("thread: sqlite %q: %w: it names no file, so nothing would be kept: give a file path, or use thread.Memory", path, ErrBadInput)
	}
	s, err := sqlitestore.Open(path, now)
	if err != nil {
		return nil, errorf("thread: %w", err)
	}
	return newStorage(s, c, s.Close), nil
}

// NewStorage returns a Storage over js, a journal store of the caller's
// (journal.Store; journaltest.Suite checks one). js keeps its own clock:
// WithClock sets the engine's only. Close does not close js: the caller
// opened it and closes it once the Storage is closed. Unless js is a
// memstore.Store, a Storage without Keys is refused with an error
// wrapping ErrKeyMismatch, unless InsecureDerivedKeys is given.
func NewStorage(js journal.Store, opts ...StorageOption) (*Storage, error) {
	if js == nil {
		return nil, errors.New("thread: new storage: nil store")
	}
	c := foldStorage(opts)
	if err := c.check(); err != nil {
		return nil, errorf("thread: new storage: %w", err)
	}
	st := newStorage(js, c, nil)
	if !st.memory {
		if err := c.checkKeys(); err != nil {
			return nil, errorf("thread: new storage: %w", err)
		}
	}
	return st, nil
}

// checkKeys refuses a Storage outside memory with no key material.
func (c storageConfig) checkKeys() error {
	if c.keys == nil && !c.insecure {
		return noKeys{}
	}
	return nil
}

// noKeys is the refusal of a Storage outside memory given no key
// material. It matches ErrKeyMismatch.
type noKeys struct{}

func (noKeys) Error() string {
	return "no key material: a Storage outside memory needs Keys, or InsecureDerivedKeys to derive each session's secret from its key reference"
}

func (noKeys) Is(target error) bool { return target == ErrKeyMismatch }

func newStorage(js journal.Store, c storageConfig, closeFn func() error) *Storage {
	vo := []engine.ViewsOption{engine.CacheBytes(c.cacheBytes), engine.IdleTTL(c.cacheTTL)}
	if c.clock != nil {
		vo = append(vo, engine.ViewsClock(engineClock{c.clock}))
	}
	_, mem := js.(*memstore.Store)
	st := &Storage{js: js, keys: c.keys, clock: c.clock, approvers: c.approvers, ttl: c.ttl, actor: c.actor, actorNamed: c.actorNamed, memory: mem, close: closeFn, external: c.external,
		onApproval: c.onApproval}
	st.views = engine.NewViews(gated{st}, vo...)
	return st
}

// runnable refuses a write a wake applies when no Worker could run it:
// none was built on the Storage and it was not built with
// ExternalWorkers. It reads no store.
func (st *Storage) runnable() error {
	if st.external || st.worker.Load() {
		return nil
	}
	return errNoWorker
}

// errNoWorker is runnable's refusal. It matches ErrNoWorker.
var errNoWorker error = noWorker{}

type noWorker struct{}

func (noWorker) Error() string {
	return "no Worker runs the sessions of this Storage: build a Worker on this Storage or pass ExternalWorkers()"
}

func (noWorker) Is(target error) bool { return target == ErrNoWorker }

// localClock is the Storage's clock (WithClock), else the system's.
func (st *Storage) localClock() Clock {
	if st.clock != nil {
		return st.clock
	}
	return systemClock{}
}

// decisionKeys is the engine form of the Storage's keyring
// (ApproverKeys), nil when it has none.
func (st *Storage) decisionKeys() engine.Keyring {
	if st.approvers == nil {
		return nil
	}
	return st.approvers.engine()
}

// Close releases the Storage: it waits for the store calls in flight to
// return, the cache drops every session fold it holds and stops its idle
// sweep, and SQLite's database is closed. No store call starts after
// Close: every call on the Storage, or on a Session, Turn or Worker over
// it, that is in flight when Close runs either completes or fails with an
// error wrapping ErrClosed, and every later one fails so. A wake running
// a tool when Close runs lets the handler finish and writes nothing of
// its result; a Wait on the turn through the Storage returns ErrClosed,
// and the session holds the turn open, and a Worker on a Storage opened
// on the same store again resumes it, once the lease has lapsed, as it
// resumes one after a crash: the call cut off comes back of unknown
// outcome, for a person to decide, unless its tool is Idempotent, which
// runs again. Close waits without bound for a store call in flight and
// does not cancel it: a store that hangs hangs Close. Close is
// idempotent: a later Close returns nil.
//
// A Worker's Run on the Storage ends with an error wrapping ErrClosed:
// stop the Runs first, so their wakes finish.
func (st *Storage) Close() error {
	st.gate.Lock()
	already := st.closed
	st.closed = true
	st.gate.Unlock()
	if already {
		return nil
	}
	st.views.Close()
	if st.close != nil {
		if err := st.close(); err != nil {
			return errorf("thread: close storage: %w", err)
		}
	}
	return nil
}

// use is the pre-check of a Storage method: an error for a nil Storage,
// and one wrapping ErrClosed once Close has run, so a closed Storage
// asks its KeySource for nothing. The guard of each store call is the
// gate (enter), which a call that passed use may still meet closed.
func (st *Storage) use() error {
	if st == nil {
		return errors.New("nil storage: pass a Storage that Memory, SQLite or NewStorage returned")
	}
	st.gate.RLock()
	defer st.gate.RUnlock()
	if st.closed {
		return errClosed
	}
	return nil
}

// follow is engine.Views.Follow on the Storage's Views: every reader
// that follows sessions (Turn.Wait, Turn.Events, Session.Watch) runs on
// it. A Views closed under it reads as the Storage closed (errClosed),
// and a closed Storage as ctx's error once ctx has ended (ctxOverClosed);
// any other end is Follow's, a step's done or error included.
func (st *Storage) follow(ctx context.Context, keys []journal.SessionKey, pin bool, step func([]journal.Stat) (bool, error)) error {
	return st.followKicked(ctx, keys, pin, nil, step)
}

// followKicked is follow that also runs step each time kick receives
// (engine.Views.FollowKicked).
func (st *Storage) followKicked(ctx context.Context, keys []journal.SessionKey, pin bool, kick <-chan struct{}, step func([]journal.Stat) (bool, error)) error {
	err := ctxOverClosed(ctx, st.views.FollowKicked(ctx, keys, pin, kick, func(stats []journal.Stat) (bool, error) {
		for _, s := range stats {
			if err := engine.Readable(s); err != nil {
				// A follow reads no session this build may misread, as
				// every read (engine.Views) refuses it.
				return true, err
			}
		}
		return step(stats)
	}))
	if errors.Is(err, engine.ErrClosed) {
		return errClosed
	}
	return err
}

// ctxOverClosed is ctx's error when err is a closed Storage's (ErrClosed)
// and ctx has ended, err otherwise: a reader whose ctx has ended and
// whose Storage closed reports its ctx; any other error stands.
func ctxOverClosed(ctx context.Context, err error) error {
	if errors.Is(err, ErrClosed) && ctx.Err() != nil {
		return ctx.Err()
	}
	return err
}

// errClosed is the error of every call on a closed Storage.
var errClosed error = closedStorage{}

// closedStorage is the error of a call on a closed Storage. It matches
// ErrClosed.
type closedStorage struct{}

func (closedStorage) Error() string { return "the Storage is closed" }

func (closedStorage) Is(target error) bool { return errors.Is(ErrClosed, target) }

// enter starts a store call: it holds the gate for reading until done,
// or fails with errClosed once Close has run.
func (st *Storage) enter() error {
	st.gate.RLock()
	if st.closed {
		st.gate.RUnlock()
		return errClosed
	}
	return nil
}

// done ends a store call enter started.
func (st *Storage) done() { st.gate.RUnlock() }

// secret is the secret keyRef names: the KeySource's, or derived from
// keyRef without one. An empty secret is refused with ErrKeyMismatch. A
// KeySource panic is the call's error and is reported once, as session
// k's, through log (hookPanicked).
func (st *Storage) secret(ctx context.Context, keyRef string, log *slog.Logger, k SessionKey) ([]byte, error) {
	if st.keys == nil {
		sum := sha256.Sum256([]byte("weft.thread.salt.v1\x00" + keyRef))
		return sum[:], nil
	}
	b, err := secretOf(ctx, st.keys, keyRef, hookPanickedTo(log, k))
	if err != nil {
		return nil, errorf("key material of %q: %w", keyRef, err)
	}
	if len(b) == 0 {
		return nil, fmt.Errorf("%w: key_ref %q: the KeySource returned an empty secret", ErrKeyMismatch, keyRef)
	}
	return b, nil
}

// checkKeys refuses session h when ring, the keys a wake or open of it
// got from the Storage (Session.keyring), is not the key material h was
// written under (engine.KeysMatch): an error wrapping ErrKeyMismatch
// naming h's key_ref.
func checkKeys(ring map[string][]byte, h journal.Header) error {
	ok, err := engine.KeysMatch(ring, h)
	if err != nil {
		return err
	}
	if !ok {
		return fmt.Errorf("%w: session %s, key_ref %q: the Storage's secret is not the one the session was created under; open it on a Storage with those Keys", ErrKeyMismatch, quoted(SessionKey{Namespace: h.Namespace, ID: h.ID}), h.KeyRef)
	}
	return nil
}

// secretOf asks src for keyRef's secret, a panic in it contained as its
// error and reported to panicked: the call that needed the secret fails
// as on an error.
func secretOf(ctx context.Context, src KeySource, keyRef string, panicked func(hook string, p any)) (b []byte, err error) {
	defer func() {
		if p := recover(); p != nil {
			panicked("KeySource", p)
			b, err = nil, fmt.Errorf("the KeySource panicked: %v", p)
		}
	}()
	return src.Secret(ctx, keyRef)
}
