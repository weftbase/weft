package thread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// BusyPolicy is what a Send does when the session already has a turn
// open (ADR 0011 §4). The message row carries it, so the writer applies
// it when it reads the row, whoever sent it. Each constant is itself a
// SendOption: Send(ctx, msg, thread.BusyInterrupt). A Send that passes
// none queues.
type BusyPolicy int

const (
	// BusyQueue holds the message for a turn of its own after the open
	// one, in acceptance order. The zero value and the default.
	BusyQueue BusyPolicy = iota
	// BusyReject fails the Send with ErrBusy while a turn is open or
	// another message waits to start one. Two Sends that race on an idle
	// session can both pass that check and both be offered: the wake
	// starts the turn of the row it reaches first, keeps the other as an
	// inbox note (reason busy), and that Send's turn ends TurnFailed,
	// its Wait wrapping ErrBusy. A refusal is final: a retry under the
	// same IdempotencyKey reports it and starts nothing.
	BusyReject
	// BusySteer delivers the message into the open turn: its next model
	// call is shown it (ADR 0019), and the Send's turn ends TurnSteered.
	// On a session with no open turn the message starts its own turn.
	BusySteer
	// BusyInterrupt cancels the open turn (its running tools finish and
	// are recorded; open waits and calls not started end canceled) and
	// runs the message next.
	BusyInterrupt
	// BusyRollback is a BusyInterrupt that also moves the leaf back to
	// before the canceled turn, so the next context leaves it out; a turn
	// that started a call that is not Safe runs as a BusyInterrupt (no
	// effect is ever hidden).
	BusyRollback
)

var busyNames = [...]string{BusyQueue: "queue", BusyReject: "reject", BusySteer: "steer", BusyInterrupt: "interrupt", BusyRollback: "rollback"}

// String returns the policy's name: "queue", "reject", "steer",
// "interrupt" or "rollback".
func (p BusyPolicy) String() string {
	if p < 0 || int(p) >= len(busyNames) {
		return fmt.Sprintf("BusyPolicy(%d)", int(p))
	}
	return busyNames[p]
}

func (p BusyPolicy) applySend(c *sendConfig) { c.policy = p }

// busy is the engine policy of p.
func (p BusyPolicy) busy() engine.Busy {
	switch p {
	case BusyReject:
		return engine.BusyReject
	case BusySteer:
		return engine.BusySteer
	case BusyInterrupt:
		return engine.BusyInterrupt
	case BusyRollback:
		return engine.BusyRollback
	}
	return engine.BusyQueue
}

// SendOption configures one Send: a BusyPolicy constant,
// IdempotencyKey, an Actor or Values. The set is closed: only this
// package implements it. Of two options of one kind in one Send (two
// policies, two keys, two actors) the last wins; two Values merge name by
// name, the later over the earlier.
type SendOption interface {
	applySend(*sendConfig)
}

type sendConfig struct {
	actor  Actor
	policy BusyPolicy
	key    string
	keySet bool
	values map[string]any // Values, merged by name
}

// Send offers msg (a user message) to the session's inbox under the busy
// policy its options name (BusyQueue when none does; a BusyPolicy value
// that is none of the constants is ErrBadInput) and returns the turn's
// handle at once. ctx bounds the offer only: once Send returns, the row
// is durable and the turn runs at the session's next wake, by whichever
// Worker serves it, whatever becomes of ctx: a Worker's Run on the
// Storage hears the offer, and a Worker's Due lists the session for any
// other. Turn.Cancel cancels it.
//
// The turn id derives from the row's key: with IdempotencyKey a retry,
// from any process, before or after a restart, returns a handle on the
// first turn and never starts a second one; the same key with another
// message or another busy policy is ErrConflict. A retry reports what
// the first came to and starts nothing, also after an Export and
// Import, which carry no inbox: a message the BusyReject policy refused
// stays refused (ErrBusy at Wait), and one BusySteer steered into
// another turn stays steered (TurnSteered); retry a refusal under a new
// key. A BusyReject retry of a key whose message the records settled
// otherwise (steered) is ErrConflict. Without IdempotencyKey each Send
// mints its own turn id, and the same message sent twice runs two turns.
//
// Under BusyReject a busy session fails with ErrBusy and offers
// nothing, unless the IdempotencyKey names this Send's own earlier
// turn. A session never started, or deleted, is ErrNotFound; an erased
// one ErrErased; one this build cannot read (a newer build raised its
// min_reader) ErrSessionTooNew, and nothing is offered. A Send costs one
// Stat (that check) and one Offer; under BusyReject also the session
// read the busy check makes, which then stands for the Stat. Checking
// Values reads the session's header too, where a prompt requires a value
// also for a first message without any, and a keyed repeat it would
// refuse may read the session and its inbox. Through a Storage no Worker
// was built on, and not built with ExternalWorkers, Send fails with
// ErrNoWorker before any store call:
// nothing would run the turn. Every error reads "thread: send of "key": …".
func (s *Session) Send(ctx context.Context, msg core.Message, opts ...SendOption) (*Turn, error) {
	if err := s.write(); err != nil {
		return nil, s.fail("send", err)
	}
	if s.testHookAfterWrite != nil {
		s.testHookAfterWrite()
	}
	sc := sendConfig{actor: s.st.actor}
	if err := each(opts, func(o SendOption) { o.applySend(&sc) }); err != nil {
		return nil, s.fail("send", err)
	}
	if err := sc.actor.check(); err != nil {
		return nil, s.fail("send", err)
	}
	if sc.policy < BusyQueue || sc.policy > BusyRollback {
		return nil, s.fail("send", fmt.Errorf("%w: busy policy %d is none of the BusyPolicy constants", ErrBadInput, int(sc.policy)))
	}
	key, err := s.rowKey(sc.key, sc.keySet)
	if err != nil {
		return nil, s.fail("send", err)
	}
	values, err := encodeValues(sc.values)
	if err != nil {
		return nil, s.fail("send", err)
	}
	from, in := engine.Verified(string(sc.actor)), s.inbox()
	if in.Stat, err = s.checkValues(ctx, sc.values, from, key, sc.keySet); err != nil {
		return nil, s.fail("send", err)
	}
	turnID, _, err := in.SendValues(ctx, s.key, from, key, msg, values, sc.policy.busy())
	if err != nil {
		return nil, s.fail("send", reused("send", sc.keySet, err))
	}
	return &Turn{s: s, id: turnID}, nil
}

// A Turn is a handle on one turn of a session: the session and the
// turn's id. It caches no state: every verb reads or writes the storage,
// so a Turn works in any process that holds the Storage. Session.Turn
// makes one with no I/O; Send returns one. The
// handle Send returned and Session.Turn's of the same id, in this
// process or another, are interchangeable: every verb answers the same,
// for a message steered into another turn (TurnSteered) or refused
// (TurnFailed) too, since the record that consumes such a message names
// its turn id. Every verb's error reads
// `thread: <verb> of turn "id" of "key": <cause>` and wraps its cause.
type Turn struct {
	s  *Session
	id string
}

// Turn returns the handle of turn id of the session. It does no I/O: a
// verb on a turn the session does not hold returns an error wrapping
// ErrNotFound.
func (s *Session) Turn(id string) *Turn { return &Turn{s: s, id: id} }

// ID returns the turn's id: minted at ingress from the sender and the
// row's key, the id Session.Turn and QueuedTurn.Turn name, and the
// weft.run.id every thread record of the turn carries (the core runs of
// its model steps keep their own run ids).
func (t *Turn) ID() string { return t.id }

// fail is err, the failure of the turn verb named verb ("wait", "steer",
// …), under the one prefix every verb of a Turn reads its errors in:
// `thread: <verb> of turn "id" of "key": <cause>`. Nil for nil.
func (t *Turn) fail(verb string, err error) error {
	if err == nil {
		return nil
	}
	return verbError(`thread: `+verb+` of turn `+strconv.Quote(t.id)+` of `+quoted(t.s.key), &t.s.key, err)
}

// State reads where the turn stands now, without waiting: TurnQueued,
// TurnRunning, TurnAwaitingApproval (also while it waits on sync subagent
// calls whose children await approval: one more Stat and read per
// child), or how it ended. It reads what the records say: a decision,
// cancel or interrupting message offered and not yet applied does not
// change it (Wait waits for the wake that applies one). A turn that ended
// in an error still reads its state with a nil error: Wait returns the
// turn's error. A turn the session does not hold is an error wrapping
// ErrNotFound; a session erased ErrErased, deleted ErrNotFound. It reads
// the store on every call: the records through the Storage's cache, and
// the inbox only for a turn the records do not hold yet.
func (t *Turn) State(ctx context.Context) (TurnState, error) {
	r, err := t.read(ctx, nil, nil, false)
	if err != nil {
		return TurnUnknown, t.fail("state", err)
	}
	return r.state, nil
}

// Wait blocks until the turn is at rest and returns its Result: ended
// (TurnAnswered, TurnFailed, TurnCanceled, TurnDropped, TurnSteered), or
// TurnAwaitingApproval with no decision for its open requests, no
// cancel of it and no message that interrupts it (BusyInterrupt,
// BusyRollback) recorded and not yet applied. So a Wait after a
// decision, a cancel or an interrupting Send waits for the wake that
// applies it, whichever process wrote it and whichever wakes the
// session. The turn's own error comes beside a
// Result whose State says how it ended:
//
//   - TurnAnswered, TurnAwaitingApproval, TurnSteered: nil.
//   - TurnCanceled: ErrCanceled; also ErrNotRun when no model call
//     started (a call a cancel stopped in flight counts as run).
//   - TurnDropped: ErrDropped (canceled before it started).
//   - TurnFailed: the run's error (a *core.RunError: ErrMaxSteps,
//     ErrUsageLimit, …), ErrPrompt for instructions that could not be
//     made (Instructions), ErrBusy for a message the BusyReject policy
//     refused, ErrBadInput for one that does not decode.
//
// Result.Run holds the turn's model steps (their messages and usage)
// whenever one ran, whatever the state; it is nil for a turn no model
// step ran for (TurnSteered, TurnDropped, a refused message), and
// core.RunResult's read accessors read a nil one as empty.
//
// A turn waiting on sync subagent calls is at rest awaiting approval once
// the child of each is (Result.ToolApprovals then lists the children's
// approvals), and running while one of them runs: a child parks without
// a record in the session, so Wait reads and follows those children
// too, one more Stat and read per child, and an answer recorded in a
// child and not yet applied keeps it waiting as one in the session does.
// A subagent call waiting for a MaxSubagents slot is judged by the children
// holding the slots (an earlier turn's Async children included): the
// turn awaits approval when each of them does, and their approvals are
// listed too; Wait follows those children as well.
//
// Wait runs on the caller's goroutine and reads the storage at each
// change of the session's records or inbox, or of a child's it waits on
// (at once for a
// change through this Storage; a shared Stat poll for a change through
// another Storage, in any process), so it starts no goroutine and needs
// no Session of its own.
// While parked, the read costs the Storage's poll of the session: one
// Stat, shared by every read of the session on the Storage, 100 ms
// after it parks or after a change, the interval doubling to one second
// while nothing changes, so about one Stat per second per followed
// session at rest (1,000 parked reads of 1,000 sessions: about 1,000
// Stats a second). The poll runs on every Storage, a Worker's included:
// there a write through the Storage wakes the read at once, and the
// poll costs the same while the session rests (docs/limits.md L20a).
// A read that finds the turn at rest returns its
// Result, even when ctx ended during that read. When ctx ends first it
// returns an error wrapping ctx's error that says where the turn stands:
// its state as last read, and, from one Stat read then, whether a wake
// holds the session's lease and since when the session has been due
// with none holding it. A
// session erased is ErrErased, deleted ErrNotFound, a closed Storage
// ErrClosed. A read of the storage that fails (a store error that may
// pass) ends the Wait with that error and a Result whose State is
// TurnUnknown: the turn is untouched and goes on, and the caller may
// call Wait again.
//
// Two kinds of error, two shapes. A failed call (a read that failed,
// ctx's end, a closed Storage, an unknown turn) reads
// `thread: wait of turn "<id>" of "<key>": <cause>`. A turn that ended
// failed, canceled or dropped is a result, not a failed call: Wait
// returns the turn's own outcome with Result.State set, as a bare run
// returns its own: a failed turn's *weft.RunError (reading as the bare
// run's), ErrCanceled ("thread: turn canceled", with ErrNotRun when no
// model call started), ErrDropped ("thread: message dropped"), or the
// refusal of a message that started no turn (ErrBusy, ErrBadInput).
//
// A failed turn's error is read from the records, so of its cause it has
// the text and matches, with errors.Is, the error of the budget that
// ended the turn (weft.ErrMaxSteps, …, ErrRestartLimit), or those a model
// failure matched of weft.ErrContextOverflow, ErrStreamIdle,
// ErrUnsupported, ErrModelContract, ErrRunPanicked and
// ErrModelRequestsDenied, and mw.ErrRetryAfterTooLong. Nothing else of
// the cause is kept (a provider's error type, a *weft.PanicError, a
// context's error), and a turn that failed under weft 0.27.0 or before
// matches none of these seven.
func (t *Turn) Wait(ctx context.Context) (Result, error) {
	s := t.s
	var (
		res  Result
		rerr error
		last *turnRead
		at   journal.Stat
	)
	if err := validKey(s.key); err != nil {
		return Result{}, t.fail("wait", err)
	}
	keys := []journal.SessionKey{s.key}
	for {
		var (
			done bool
			next []journal.SessionKey
		)
		err := s.st.follow(ctx, keys, false, func(sts []journal.Stat) (bool, error) {
			at = sts[0]
			kidAt := make(map[journal.SessionKey]journal.Stat, len(keys)-1)
			for i, k := range keys[1:] {
				kidAt[k] = sts[i+1]
			}
			r, err := t.read(ctx, &at, kidAt, true)
			if err != nil {
				return false, err
			}
			if r.rest {
				res, rerr, done = r.res, r.err, true
				return true, nil
			}
			last = &r
			if next = followed(s.key, r.kids, r.slots); !slices.Equal(next, keys) {
				return true, nil // follow the children the turn waits on now
			}
			s.waiting()
			return false, nil
		})
		switch {
		case err == nil && done:
			return res, rerr // the turn's outcome, not a failed call
		case err == nil:
			keys = next
			continue
		case ctx.Err() != nil:
			return Result{}, t.diagnose(ctx, last, at)
		}
		return Result{}, t.fail("wait", err)
	}
}

// followed is what a Wait on a turn of session k follows: k, then the
// child sessions of the sync subagent calls the turn waits on (kids), then
// those of the Async calls whose children may hold the MaxSubagents
// slots a kid not created yet waits for (slots), each once.
func followed(k journal.SessionKey, kids, slots []childWait) []journal.SessionKey {
	out := []journal.SessionKey{k}
	for _, c := range slices.Concat(kids, slots) {
		if !slices.Contains(out, c.key) {
			out = append(out, c.key)
		}
	}
	return out
}

// Steer delivers msg into the turn (ADR 0019): its next model call is
// shown it, after everything recorded so far, and a turn about to end (on
// a final answer, an Output answer or a met StopWhen) makes that call
// instead of ending; a turn queued and not
// started yet is shown it when it starts. A turn that has ended is
// ErrTurnEnded, and nothing is offered. A steer that races the end (its
// row offered while the turn was open, the turn ended before a wake
// applied it) is not lost on a top-level session: it starts a follow-up
// turn of its own (ADR 0019's deferred steer). On a child session (a
// subagent's or a delegation's, Session.Children) such a steer is kept as
// evidence and starts no turn, in the child or its parent: a follow-up
// there would be a turn whose answer no parent reads. The steer record
// carries the write's Actor, on a child's turn too.
// A turn the session does not hold is ErrNotFound. With IdempotencyKey
// a retry is the first steer and returns nil, while the turn is open; a
// retry after the turn ended reports ErrTurnEnded and offers nothing,
// so msg is never delivered twice; the same key with another message
// or another turn is ErrConflict. ErrTurnEnded on a retry does not tell
// where the first steer went: FollowUp, given the steer's options,
// returns the follow-up turn it started when it raced the end (Wait on
// that turn); otherwise Session.Entries holds a steer record of the turn
// when it was delivered. Do not send msg again before you know: the
// model would see it twice. Without a key each call offers a steer of
// its own, so a retry after an unknown outcome may deliver msg twice,
// and a follow-up cannot be found. A Worker serving the session applies
// it.
func (t *Turn) Steer(ctx context.Context, msg core.Message, opts ...CommandOption) error {
	s := t.s
	if err := s.write(); err != nil {
		return t.fail("steer", err)
	}
	c := s.command(opts)
	if err := c.check(); err != nil {
		return t.fail("steer", err)
	}
	key, err := s.rowKey(c.key, c.keySet)
	if err != nil {
		return t.fail("steer", err)
	}
	r, err := t.readOwn(ctx, nil, false)
	if err != nil {
		return t.fail("steer", err)
	}
	if r.state.Final() {
		return t.fail("steer", recordedError{"the turn has ended: it is " + r.state.String(), ErrTurnEnded})
	}
	in := s.inboxRead()
	in.Keyed = c.keySet
	if _, err := in.Steer(ctx, s.key, engine.Verified(string(c.actor)), key, t.id, msg); err != nil {
		return t.fail("steer", reused("steer", c.keySet, err))
	}
	return nil
}

// FollowUp returns the turn a keyed steer of t started because it
// reached t after t ended (a follow-up turn: on a top-level session a
// steer that races its turn's end runs as a turn of its own). Give it
// the options the Steer was given: the IdempotencyKey (required,
// ErrBadInput without one) and the Actor, which name the steer. The
// follow-up's id derives from the key, the Actor and the steered turn,
// so FollowUp costs one read of the session (the follow-up's state),
// and on any turn but the one the steer named it finds nothing. It is
// ErrNotFound while the steer started no turn: delivered into t,
// refused, steered at another turn, never offered under that key, or
// not applied yet. FollowUp does not wait: before a Worker applied the
// steer it returns ErrNotFound at once. Call it once t is at rest
// (Turn.Wait) and the session's wake that followed ran (Session.Status
// reads no queued input), or follow Session.Watch for the next turn
// start. Use it when a Steer, or its retry, cannot tell where the
// message went: Turn.Wait on t shows the steer when it was delivered,
// and on the turn FollowUp returns otherwise. An unkeyed steer's
// follow-up cannot be found this way (its row key is random): read the
// session's turns instead, the latest turn start in Session.Entries or
// Session.Status's OpenTurn.
//
// A follow-up a build before weft 0.27 applied has the id that build
// minted, without the steered turn in it: when the id above is not
// held, FollowUp reads the session once more for that one, and returns
// it when it can follow t (t ended, not canceled, before it started);
// the steer row's target is not stored, so that order is all it checks.
// The other way round needs nothing: an older build has no FollowUp,
// and its readers see a follow-up this build started as a turn.
func (t *Turn) FollowUp(ctx context.Context, opts ...CommandOption) (*Turn, error) {
	s := t.s
	if err := s.use(); err != nil {
		return nil, t.fail("follow up", err)
	}
	c := s.command(opts)
	if err := c.check(); err != nil {
		return nil, t.fail("follow up", err)
	}
	if !c.keySet {
		return nil, t.fail("follow up", fmt.Errorf("%w: FollowUp needs the steer's IdempotencyKey", ErrBadInput))
	}
	key, err := s.rowKey(c.key, true)
	if err != nil {
		return nil, t.fail("follow up", err)
	}
	id, err := engine.FollowUpTurnID(engine.Verified(string(c.actor)), key, t.id)
	if err != nil {
		return nil, t.fail("follow up", err)
	}
	f := s.Turn(id)
	_, err = f.State(ctx)
	if errors.Is(err, ErrNotFound) {
		// A follow-up an older build applied has the id it minted: one
		// more read, on this miss path only.
		var ok bool
		if verr := s.view(ctx, func(v *engine.View) (lerr error) {
			id, ok, lerr = engine.LegacyFollowUp(v.State, engine.Verified(string(c.actor)), key, t.id)
			return lerr
		}); verr != nil {
			return nil, t.fail("follow up", verr)
		}
		if !ok {
			return nil, t.fail("follow up", recordedError{"the steer started no follow-up turn", ErrNotFound})
		}
		return s.Turn(id), nil
	}
	if err != nil {
		return nil, t.fail("follow up", err)
	}
	return f, nil
}

// Cancel ends the turn (a durable cancel): a model call in flight is
// stopped (its answer is not recorded); tool calls in flight finish and
// are recorded (bound a handler that may hang with weft.Timeout); open
// approval requests and calls not started, those held back by
// Parallelism, Sequential or MaxSubagents included, end canceled, and the
// turn ends TurnCanceled (calls that start together start after one read
// of the inbox, made before their approval rules are asked: a cancel
// stored after it stops none of them); a
// turn not started yet ends TurnDropped
// when it would start, before any model call. Without IdempotencyKey its
// row's key derives from the turn ("cancel:" and the turn id), so a
// retry, from any process under the same Actor, is the same row:
// cancelling twice is one fact. With one the key is the row's, as for
// every command, and the same key naming another turn is ErrConflict.
// A turn that has already ended is left as it is and Cancel returns nil,
// so a retry after the cancel took effect succeeds too. Cancel does not
// wait for the wake that applies it; Wait does. A turn the session does
// not hold is ErrNotFound. Near the segment cap a cancel of a turn not
// started yet can be refused for room (limits L7): the error wraps
// ErrCap. On a child session the cancel ends the delegation: the
// parent's ChildInfo reads TurnCanceled. A subagent call still waiting for
// a MaxSubagents slot has no child session yet, so a handle on its child
// finds no turn (ErrNotFound): cancel the parent's turn instead. The
// cancel record carries the write's Actor. A Worker serving the session
// applies it: a wake awaiting the turn's model call through the same
// Storage is told at once, one in another process at its next lease
// renewal (every half lease TTL), as is a wake that was just starting the
// call; an answer that comes before the wake has learned of the stop is
// recorded and its usage counted, and the turn ends canceled all the same.
// A Send with BusyInterrupt or
// BusyRollback stops a model call in flight the same way. Stopping
// cancels the call's context: a model adapter that ignores its context
// holds the wake until the call returns (ModelTimeout cancels the same
// context, so it does not bound such an adapter). An automatic compaction
// that runs meanwhile ends first; the model call it was for is not made.
// The stopped call records no answer: its output is
// dropped and its usage is not counted (Usage, UsageLimit), though the
// provider may still bill it. The turn ran: Wait reports ErrCanceled,
// not ErrNotRun.
func (t *Turn) Cancel(ctx context.Context, opts ...CommandOption) error {
	s := t.s
	if err := s.write(); err != nil {
		return t.fail("cancel", err)
	}
	c := s.command(opts)
	if err := c.check(); err != nil {
		return t.fail("cancel", err)
	}
	key := "cancel:" + t.id
	if c.keySet {
		k, err := s.rowKey(c.key, true)
		if err != nil {
			return t.fail("cancel", err)
		}
		key = k
	}
	r, err := t.readOwn(ctx, nil, false)
	if err != nil {
		return t.fail("cancel", err)
	}
	if r.state.Final() {
		return nil
	}
	from := engine.Verified(string(c.actor))
	offer := func(drop bool) error {
		if drop {
			_, err := s.inboxRead().Drop(ctx, s.key, from, key, t.id)
			return err
		}
		_, err := s.inboxRead().Cancel(ctx, s.key, from, key, t.id)
		return err
	}
	drop := r.state == TurnQueued
	err = offer(drop)
	if errors.Is(err, journal.ErrConflict) {
		// The key holds a cancel with the other drop flag: this turn's,
		// when the turn started between the two reads (one cancel is the
		// whole fact), so the other flag is that first row; another
		// turn's under the same IdempotencyKey stays a conflict.
		err = offer(!drop)
	}
	return t.fail("cancel", reused("cancel", c.keySet, err))
}

// turnRead is what one read of the session tells of a turn.
type turnRead struct {
	state TurnState
	// res and err are the turn's Result and its own error (failed,
	// canceled, dropped, refused), set by a full read of a turn at rest.
	res Result
	err error
	// rest reports a turn Wait returns: ended, or awaiting approval with
	// no decision, cancel or interrupt of it recorded and not yet applied
	// (a full read tells the latter).
	rest bool
	// applying reports a decision, cancel or interrupt recorded and not
	// yet applied (a full read).
	applying bool
	// kids are the sync subagent calls the turn waits on when it waits on
	// nothing else but approvals: Wait follows their children beside the
	// session, since a child parking changes none of the session's
	// records.
	kids []childWait
	// slots are the session's Async subagent calls whose child may hold a
	// MaxSubagents slot (engine.OpenAsync), read only when a kid's child
	// is not created yet (it waits for a slot).
	slots []childWait
}

// childWait is a sync subagent call a turn waits on: its child session
// and the turn the call started there.
type childWait struct {
	key  journal.SessionKey
	turn string
}

// read judges the turn from the session's records, read at stat at when
// it is set (else at a Stat read now), and from its inbox when the
// records alone do not tell: for a turn they do not hold, and for a turn
// parked on approvals when full (Wait's read: whether a decision waits
// to be applied). The inbox is read after the records and the records
// again after it: a row a wake consumes between the two reads is in the
// second read's records (an append consumes its rows in the same write),
// so no row is missed. A full read builds the Result and the error of a
// turn at rest. A turn that waits on sync subagent calls (and otherwise on
// approvals only) is read with its children (readKids), each at its Stat
// in kidAt when it holds one, else at a Stat read now. Its errors are
// causes, unprefixed: each verb names itself once.
func (t *Turn) read(ctx context.Context, at *journal.Stat, kidAt map[journal.SessionKey]journal.Stat, full bool) (turnRead, error) {
	r, err := t.readOwn(ctx, at, full)
	if err != nil || len(r.kids) == 0 {
		return r, err
	}
	return t.readKids(ctx, r, at, kidAt, full)
}

// readKids completes r, the read of a turn that waits on others only,
// read at the session's Stat at (nil: none), from the turns its sync
// subagent calls started in their children: the turn awaits approval when
// each of them does (the child of each call parked on approvals,
// Children's TurnAwaitingApproval), and is running otherwise, as it is
// while one of them runs, has answered and its answer is not applied
// yet, or is gone (erased, deleted, unreadable: the call ends at its
// deadline). A call whose child is not created yet waits for a
// MaxSubagents slot when the session is not due and no wake holds it
// (waitsForSlot): it is judged by the children that hold the slots, the
// turn's other calls' and the session's Async calls' (r.slots), and the
// turn awaits approval when each of those that runs does. A full read is
// at rest only when no child holds a decision, cancel or interrupt recorded and not
// applied, and lists the turn's own open approvals, then each child's,
// in call order, then those of the children holding the slots.
func (t *Turn) readKids(ctx context.Context, r turnRead, at *journal.Stat, kidAt map[journal.SessionKey]journal.Stat, full bool) (turnRead, error) {
	running := turnRead{state: TurnRunning, kids: r.kids, slots: r.slots}
	queued, parked := 0, 0
	for _, c := range r.kids {
		cr, found, err := t.readKid(ctx, c, kidAt, full)
		switch {
		case err != nil:
			return turnRead{}, err
		case !found && !cr.gone:
			queued++
			continue
		case !found, cr.state != TurnAwaitingApproval:
			return running, nil
		case cr.applying:
			r.rest, r.applying, r.res = false, true, Result{}
		case r.rest:
			r.res.ToolApprovals = append(r.res.ToolApprovals, cr.res.ToolApprovals...)
		}
		parked++
	}
	if queued == 0 {
		return r, nil
	}
	if ok, err := t.waitsForSlot(ctx, at); err != nil || !ok {
		return running, err
	}
	for _, c := range r.slots {
		cr, found, err := t.readKid(ctx, c, kidAt, full)
		switch {
		case err != nil:
			return turnRead{}, err
		case !found && !cr.gone:
			continue // not created: it holds no slot
		case !found, cr.state != TurnAwaitingApproval:
			return running, nil
		case cr.applying:
			r.rest, r.applying, r.res = false, true, Result{}
		case r.rest:
			r.res.ToolApprovals = append(r.res.ToolApprovals, cr.res.ToolApprovals...)
		}
		parked++
	}
	if parked == 0 {
		return running, nil
	}
	return r, nil
}

// kidRead is a child turn's read, and whether its child session is gone
// (erased, unreadable) rather than not created yet.
type kidRead struct {
	turnRead
	gone bool
}

// readKid reads child turn c, at its Stat in kidAt when it holds one.
// found is false for a child not created yet (or deleted) and for one
// gone (erased, unreadable: gone set).
func (t *Turn) readKid(ctx context.Context, c childWait, kidAt map[journal.SessionKey]journal.Stat, full bool) (kidRead, bool, error) {
	var at *journal.Stat
	if st, ok := kidAt[c.key]; ok {
		at = &st
	}
	kid := &Turn{s: t.s.st.Session(c.key), id: c.turn}
	cr, err := kid.readOwn(ctx, at, full)
	switch {
	case err != nil && (errors.Is(err, ErrErased) || engine.Unreadable(err)):
		return kidRead{gone: true}, false, nil
	case err != nil && errors.Is(err, ErrNotFound):
		return kidRead{}, false, nil
	case err != nil:
		return kidRead{}, false, err
	}
	return kidRead{turnRead: cr}, true, nil
}

// waitsForSlot reports whether the session, at its Stat at (read now
// when nil), waits for nothing of its own: no wake holds its lease and
// it is not due, so a call of it whose child is not created waits for a
// MaxSubagents slot (a call whose child is still to be created keeps its
// session due).
func (t *Turn) waitsForSlot(ctx context.Context, at *journal.Stat) (bool, error) {
	st := journal.Stat{}
	if at != nil {
		st = *at
	} else {
		var err error
		if st, err = t.s.st.views.Stat(ctx, t.s.key); err != nil {
			return false, err
		}
	}
	return st.Holder == "" && (st.WakeAt.IsZero() || st.WakeAt.After(t.s.now())), nil
}

// readOwn is read from the session's own records and inbox alone: a turn
// that waits on sync subagent calls reads TurnAwaitingApproval, its kids
// set, and read completes it.
func (t *Turn) readOwn(ctx context.Context, at *journal.Stat, full bool) (turnRead, error) {
	s := t.s
	if err := s.use(); err != nil {
		return turnRead{}, err
	}
	var (
		r           turnRead
		found, need bool
		rows        []journal.InboxRow
	)
	judging := func(v *engine.View) error {
		r, found, need = judge(s.key, v, rows, t.id, full)
		return nil
	}
	var err error
	if at != nil {
		err = s.viewAt(ctx, *at, judging)
	} else {
		err = s.view(ctx, judging)
	}
	if err == nil && need {
		if rows, err = s.st.views.Inbox(ctx, s.key, 0); err == nil {
			if rows == nil {
				rows = []journal.InboxRow{}
			}
			err = s.view(ctx, judging)
		}
	}
	if err != nil {
		return turnRead{}, err
	}
	if !found {
		return turnRead{}, errNoSuchTurn
	}
	return r, nil
}

// childWaits is calls, child calls of session k, as the child turns
// they started; ok is false when a call's turn id cannot be made.
func childWaits(k journal.SessionKey, calls []engine.ChildCall) ([]childWait, bool) {
	var out []childWait
	for _, c := range calls {
		turn, err := engine.ChildTurnID(k.ID, c.Step)
		if err != nil {
			return nil, false
		}
		out = append(out, childWait{key: journal.SessionKey{Namespace: k.Namespace, ID: c.Child}, turn: turn})
	}
	return out, true
}

// judge is turn id's state in session k's view v, given the inbox rows
// read before v (nil when none were read). found is false when neither
// holds the turn; need reports that rows is nil and the judgement needs
// them: the records do not hold the turn, or (full) it waits on others
// only. A full judgement also builds the Result and the error of a turn
// at rest. A turn that waits on sync subagent calls reads
// TurnAwaitingApproval with its kids set: its children's turns decide
// (Turn.readKids).
func judge(k journal.SessionKey, v *engine.View, rows []journal.InboxRow, id string, full bool) (r turnRead, found, need bool) {
	st := v.State
	if t := findTurn(st, id); t != nil {
		if t.Ended {
			out := endState(st, t)
			r = turnRead{state: out, rest: true}
			if full {
				var run *core.RunResult
				run, r.err = endOf(st, t)
				r.res = Result{State: out, Run: run}
				r.res.setPrompt(t)
			}
			return r, true, false
		}
		calls, waiting := engine.Awaiting(st, t)
		if !waiting {
			return turnRead{state: TurnRunning}, true, false
		}
		kids, ok := childWaits(k, calls)
		if !ok {
			return turnRead{state: TurnRunning}, true, false // no child turn to read: the call ends at its deadline
		}
		var slots []childWait
		if len(kids) > 0 {
			if slots, ok = childWaits(k, engine.OpenAsync(st)); !ok {
				return turnRead{state: TurnRunning}, true, false
			}
		}
		switch {
		case !full:
			return turnRead{state: TurnAwaitingApproval, kids: kids, slots: slots}, true, false
		case rows == nil:
			return turnRead{}, true, true
		}
		applying := applyingTo(st, t, rows)
		r = turnRead{state: TurnAwaitingApproval, rest: !applying, applying: applying, kids: kids, slots: slots}
		if r.rest {
			r.res = Result{State: TurnAwaitingApproval, Run: turnResult(st, t), ToolApprovals: turnApprovals(v, t)}
			r.res.setPrompt(t)
		}
		return r, true, false
	}
	for _, q := range st.Queued {
		if q.TurnID == id {
			return turnRead{state: TurnQueued}, true, false
		}
	}
	if r, ok := consumed(v.Records, id); ok {
		return r, true, false
	}
	if rows == nil {
		return turnRead{}, false, true
	}
	for _, row := range rows {
		if row.Kind == engine.RowMessage && messageTurn(row) == id {
			return turnRead{state: TurnQueued}, true, false
		}
	}
	return turnRead{}, false, false
}

// consumed is what became of the message whose turn id is id when its
// row was consumed into no turn of its own: the steer record or the
// inbox note that consumed it names id (journal.SteerHead and
// journal.NoteHead MessageTurnID). found is false when no record names
// it, as in a journal written before records named it.
func consumed(recs []journal.StoredRecord, id string) (r turnRead, found bool) {
	if id == "" {
		return turnRead{}, false
	}
	for _, rec := range recs {
		switch {
		case rec.Kind == journal.KindSteer:
			var h journal.SteerHead
			if decodeHead(rec.Head, &h) == nil && h.MessageTurnID == id {
				return turnRead{state: TurnSteered, res: Result{State: TurnSteered}, rest: true}, true
			}
		case rec.Kind == journal.KindInbox && rec.Phase == journal.PhaseNote:
			var h journal.NoteHead
			if decodeHead(rec.Head, &h) == nil && h.MessageTurnID == id {
				err := refusal(h.Reason)
				return turnRead{state: TurnFailed, res: Result{State: TurnFailed}, err: err, rest: true}, true
			}
		}
	}
	return turnRead{}, false
}

// applyingTo reports a row among rows, not yet consumed, that changes
// parked turn t: a decision on one of its open approval waits (not one
// a session offered: engine.FromSession, evidence only), a cancel of
// it, or a message that interrupts the open turn (BusyInterrupt,
// BusyRollback): t, the session's open turn, is about to end canceled.
func applyingTo(st *engine.State, t *engine.Turn, rows []journal.InboxRow) bool {
	open := map[string]bool{}
	for _, m := range t.Models {
		for _, id := range m.Tools {
			if ts := st.Steps[id]; ts != nil && ts.Open() {
				open[id] = true
			}
		}
	}
	for _, r := range rows {
		switch {
		case r.Kind == engine.RowDecision && open[r.Target] && !engine.FromSession(r):
			return true
		case r.Kind == engine.RowCancel && r.Target == t.ID:
			return true
		case engine.Interrupts(r):
			return true
		}
	}
	return false
}

// messageTurn is the turn id a message row's head names, "" when it
// names none.
func messageTurn(r journal.InboxRow) string {
	var h struct {
		TurnID string `json:"turn_id"`
	}
	if decodeHead(r.Head, &h) != nil {
		return ""
	}
	return h.TurnID
}

// decodeHead reads a record or row head into v.
func decodeHead(b []byte, v any) error { return json.Unmarshal(b, v) }

// diagnose is the error of a Wait whose ctx ended: ctx's error wrapped,
// where the turn stood at the last read (last, nil when none finished:
// a turn Wait reads not at rest is queued, running, or awaiting a
// decision recorded and not applied), and what the session's Stat says
// of its lease and wake time now. Wait's last Stat, st, can be older
// than the lease (a change of the lease alone wakes no Wait), so it
// reads one Stat, bounded by engine.PollMax and free of ctx; st stands
// in when that read fails.
func (t *Turn) diagnose(ctx context.Context, last *turnRead, st journal.Stat) error {
	cause := ctx.Err()
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), engine.PollMax)
	defer cancel()
	if now, err := t.s.st.views.Stat(sctx, t.s.key); err == nil {
		st = now
	}
	where := "its state was not read"
	if last != nil {
		where = "it is " + last.state.String()
		if last.applying {
			where += ", with a decision, cancel or interrupt recorded that no wake has applied yet"
		}
	}
	lease := "no wake holds the session's lease and none is due"
	switch {
	case st.Holder != "":
		lease = fmt.Sprintf("a wake (holder %q) holds the session's lease until %s", st.Holder, st.LeaseUntil.UTC().Format(timeLayout))
	case !st.WakeAt.IsZero() && st.WakeAt.After(t.s.now()):
		lease = fmt.Sprintf("no wake holds the session's lease, and the session is due at %s", st.WakeAt.UTC().Format(timeLayout))
	case !st.WakeAt.IsZero():
		lease = fmt.Sprintf("no wake holds the session's lease, and the session has been due since %s: is a host waking it?", st.WakeAt.UTC().Format(timeLayout))
	}
	return t.fail("wait", fmt.Errorf("%w: %s; %s", cause, where, lease))
}

// errNoSuchTurn is a turn id the session holds neither in its records
// nor in its inbox.
var errNoSuchTurn error = recordedError{"no such turn", ErrNotFound}

// timeLayout is how a diagnosis prints a store time.
const timeLayout = "2006-01-02T15:04:05.000Z"
