package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// Executor rows (engine shape, self-fencing):
// one test each, on scenario A unless named otherwise.

// countStore counts the Inbox calls a wake makes.
type countStore struct {
	journal.Store
	mu    sync.Mutex
	inbox int
}

func (c *countStore) Inbox(cx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.mu.Lock()
	c.inbox++
	c.mu.Unlock()
	return c.Store.Inbox(cx, k, limit)
}

// The inbox is read at the claim, after each
// consume, and before a plan that would call the model, write intents,
// expire a wait or end the turn when an append came since the last read,
// and before each model answer is appended (its room counts the rows
// that landed while the model ran); once for calls that start together.
// Scenario A's wake reads it seven times: at the claim, after consuming
// the message, before the first answer, before its intents, before the
// second model call, before the second answer, and before the turn end.
func TestInboxReadBeforeDispatchDecisionsAndAfterConsume(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	cs := &countStore{Store: e.store}
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = cs
	e.wake(w)
	if !e.turn().Ended {
		t.Fatal("turn not ended")
	}
	if cs.inbox != 7 {
		t.Fatalf("Inbox read %d times in one wake, want 7", cs.inbox)
	}
}

// Self-fencing: lease loss is judged from the lease token and the store's
// fencing errors, never from the header's Gen. The session is deleted and
// recreated with the same Gen, and an intruder claims it under this
// worker's holder name (epoch 1 again): Gen, epoch and holder all match
// the zombie's, yet its token is fenced, so its ErrConflict is a lost
// lease and the held answer is handed off, not dropped as a real conflict.
func TestConflictAfterRecreateIsLostLease(t *testing.T) {
	e := newEnv(t)
	gen := e.stat().Gen
	recreate := func(cx context.Context, s journal.Store, k journal.SessionKey) error {
		if err := s.Delete(cx, k); err != nil {
			return err
		}
		if _, err := s.Create(cx, journal.Header{Format: journal.Format, ID: k.ID, Namespace: k.Namespace, Gen: gen,
			KeyRef: "key1", IDScheme: journal.IDSchemeI1}); err != nil {
			return err
		}
		_, err := s.Claim(cx, k, "w1", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
		return err
	}
	err := runFailing(t, e, &conflictStore{err: journal.Errorf(journal.ErrConflict, "injected"), before: recreate})
	if !errors.Is(err, journal.ErrConflict) {
		t.Fatal(err)
	}
	if st := e.stat(); st.Gen != gen || st.Epoch != 1 || st.Holder != "w1" {
		t.Fatalf("test setup: stat %+v should match the zombie's lease", st)
	}
	found := false
	for _, row := range e.inbox() {
		found = found || row.Kind == RowToolResult
	}
	if !found {
		t.Fatal("the held answer was not handed off: the lost lease was taken for a real conflict")
	}
}

// A real ErrConflict (a writer bug; this worker still holds the
// lease) stops the wake without hand-off. The held email answer is lost:
// the next writer finds email's intent with no result and, email being
// Never, settles it `unknown`; email ran once.
func TestRealConflictLosesHeldAnswer(t *testing.T) {
	e := newEnv(t)
	err := runFailing(t, e, &conflictStore{err: journal.Errorf(journal.ErrConflict, "injected")})
	if !errors.Is(err, journal.ErrConflict) {
		t.Fatal(err)
	}
	if in := e.inbox(); len(in) != 0 {
		t.Fatalf("real conflict handed off: %+v", in)
	}
	if st := e.stat(); st.Holder != "w1" {
		t.Fatalf("stat %+v", st)
	}
	e.clk.Add(ttl + time.Second)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	if got := settledStatus(t, s, ToolEmail); got != journal.ToolUnknown || !s.Turn().Ended {
		t.Fatalf("email %s, turn %+v", got, s.Turn())
	}
	if n := sum(e.world.Snapshot().Never); n != 1 {
		t.Fatalf("email ran %d times", n)
	}
	e.wellFormed()
}

// The inbox is read before the intents of calls that start together, not
// before each dispatch. A
// cancel that lands while the first of three committed sibling intents is
// being dispatched does not stop the other two: all three run once and
// are recorded, then the turn ends `canceled` with no second model call.
func TestCancelMidBatchDispatchesSiblings(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	offered := false
	hook := func(b Boundary) bool {
		if b.Kind == BToolBefore && !offered {
			offered = true
			e.cancel("c1")
		}
		return false
	}
	e.wake(e.worker(ScenarioATools(e.world), hook))
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndCanceled || len(s.Turn().Models) != 1 {
		t.Fatalf("turn %+v", s.Turn())
	}
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolOK {
			t.Fatalf("%s %s, want ok: a committed sibling was not dispatched", name, got)
		}
	}
	if l := e.world.Snapshot(); sum(l.Safe) != 1 || len(l.KeyedCalls) != 1 || sum(l.Never) != 1 || sum(l.ModelCalls) != 1 {
		t.Fatalf("world %+v", l)
	}
	e.wellFormed()
}

// A Keyed step found on resume when a cancel
// applies ends `unknown`; it is not retried
// under its stored key. Safe ends `canceled` (no effect), Never
// `unknown`. Nothing runs after the cancel.
func TestCancelAfterKillKeyed(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	e.cancel("c1")
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	charge := stepByName(t, s, ToolCharge)
	if a, b, c := settledStatus(t, s, ToolLookup), settledStatus(t, s, ToolCharge), settledStatus(t, s, ToolEmail); a != journal.ToolCanceled ||
		b != journal.ToolUnknown || c != journal.ToolUnknown {
		t.Fatalf("statuses %s %s %s", a, b, c)
	}
	if len(charge.Intents) != 1 || s.Turn().Reason != EndCanceled {
		t.Fatalf("keyed retried under cancel: %+v, turn %+v", charge.Intents, s.Turn())
	}
	if l := e.world.Snapshot(); sum(l.Safe)+sum(l.Never)+len(l.KeyedCalls) != 0 || sum(l.ModelCalls) != 1 {
		t.Fatalf("ran after the cancel: %+v", l)
	}
	e.wellFormed()
}

// due reports whether Due returns the session at the store's now.
func (e *env) due() bool {
	e.t.Helper()
	ks, err := e.store.Wakes().Due(ctx, e.clk.Now())
	if err != nil {
		e.t.Fatal(err)
	}
	return len(ks) > 0
}

// A worker that meets an open turn stamped above LoopProto
// releases without writing, and states a next wake: now + the lease TTL
// (a backoff, so a newer worker gets the session), or an open wait's
// deadline if that comes first, so the wait still expires.
func TestYieldKeepsAWake(t *testing.T) {
	t.Run("backoff", func(t *testing.T) {
		e := newEnv(t)
		recs, _, _, _ := e.emailCall(LoopProto + 1)
		e.write(e.clk.Now(), recs[0])
		head := e.stat().HeadSeq
		rec := &recorder{e: e}
		e.wake(e.worker(ScenarioATools(e.world), rec.hook))
		st := e.stat()
		if st.HeadSeq != head || st.Holder != "" || rec.count(BAppendBefore) != 0 || sum(e.world.Snapshot().ModelCalls) != 0 {
			t.Fatalf("yield wrote or acted: %+v %v", st, rec.seen)
		}
		if want := e.clk.Now().Add(ttl); !st.WakeAt.Equal(want) {
			t.Fatalf("wake at %v, want %v", st.WakeAt, want)
		}
		e.clk.Add(ttl - time.Millisecond)
		if e.due() {
			t.Fatal("due before the backoff")
		}
		e.clk.Add(time.Millisecond)
		if !e.due() {
			t.Fatal("the session is never due again after a yield")
		}
	})
	t.Run("parked wait", func(t *testing.T) {
		e := newEnv(t)
		const d = 10 * time.Second // before the backoff
		recs, step, args, cm := e.emailCall(LoopProto + 1)
		e.write(e.clk.Now(), append(recs, e.emailWait(step, args, cm, 0, d))...)
		e.wake(e.workerB(nil))
		want := et0.Add(d)
		if st := e.stat(); !st.WakeAt.Equal(want) || st.Holder != "" {
			t.Fatalf("stat %+v, want wake at the wait deadline %v", st, want)
		}
		e.clk.Add(d)
		if !e.due() {
			t.Fatal("not due at the wait's deadline")
		}
	})
}

// pushWorker is a push (FaaS) worker: a 10 s budget, 6 s model calls,
// lookup 1 s, charge 3 s, email 1 s unless tools say otherwise. Each model
// call moves the store clock 5 s; each tool 1 s. Its own clock stands
// still: these steps take store time only, so no tool deadline or lease
// timer fires under them.
func (e *env) pushWorker(tools []Tool, hook func(Boundary) bool) Worker {
	for i := range tools {
		if tools[i].Timeout == 0 {
			tools[i].Timeout = time.Second
		}
		if tools[i].Name == ToolCharge {
			tools[i].Timeout = 3 * time.Second
		}
	}
	w := e.worker(tools, func(b Boundary) bool {
		switch b.Kind {
		case BModelAfter:
			e.clk.Add(5 * time.Second)
		case BToolAfter:
			e.clk.Add(time.Second)
		}
		return hook != nil && hook(b)
	})
	w.Budget, w.ModelTimeout = 10*time.Second, 6*time.Second
	w.Clock = NewManualClock(et0)
	return w
}

// Push budget: a step starts only if its timeout fits the time left in
// the invocation, on the store's clock. Charge declares 6 s here: after
// the first model call (5 s of a 10 s budget) its batch does not fit, so
// the invocation releases with the model result and no intent, and is
// due again at once. The next invocation writes the batch, runs it (3 s),
// still fits a model call (6 s of the 7 s left) and ends the turn. No
// invocation runs past its budget.
func TestPushBudget(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tools := ScenarioATools(e.world)
	var start time.Time
	var over []string
	w := func() Worker {
		w := e.pushWorker(tools, func(b Boundary) bool {
			switch b.Kind {
			case BClaimAfter:
				start = e.clk.Now()
			case BReleaseAfter:
				if d := e.clk.Now().Sub(start); d > 10*time.Second {
					over = append(over, d.String())
				}
			}
			return false
		})
		for i := range w.Tools {
			if w.Tools[i].Name == ToolCharge {
				w.Tools[i].Timeout = 6 * time.Second
			}
		}
		return w
	}
	e.wake(w())
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent model/result" {
		t.Fatalf("first invocation journal %s, want the model result and no intent", got)
	}
	if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(e.clk.Now()) {
		t.Fatalf("first invocation: stat %+v, want released and due now", st)
	}
	e.wake(w())
	s := e.fold()
	if !s.Turn().Ended || len(s.Turn().Models) != 2 {
		t.Fatalf("turn %+v", s.Turn())
	}
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolOK {
			t.Fatalf("%s %s", name, got)
		}
	}
	if len(over) > 0 {
		t.Fatalf("invocations ran past the budget: %v", over)
	}
	e.wellFormed()
}

// Under push a tool with no timeout is not dispatchable, and a budget
// that cannot fit a step never makes progress. Wake refuses both before it
// claims (ErrPushConfig).
func TestPushConfigRefused(t *testing.T) {
	for name, edit := range map[string]func(*Worker){
		"tool with no timeout":          func(w *Worker) { w.Tools[0].Timeout = 0 },
		"no model timeout":              func(w *Worker) { w.ModelTimeout = 0 },
		"model call longer than budget": func(w *Worker) { w.ModelTimeout = w.Budget + time.Second },
		"tool longer than budget":       func(w *Worker) { w.Tools[1].Timeout = w.Budget + time.Second },
	} {
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "refund order 7")
			w := e.pushWorker(ScenarioATools(e.world), nil)
			edit(&w)
			if err := w.Wake(ctx, e.k); !errors.Is(err, ErrPushConfig) {
				t.Fatalf("Wake() = %v, want ErrPushConfig", err)
			}
			if st := e.stat(); st.Epoch != 0 {
				t.Fatalf("claimed: %+v", st)
			}
		})
	}
}

// tickClock is a ManualClock that moves 1 µs at every reading, as a real
// clock does between two readings.
type tickClock struct{ *ManualClock }

func (c tickClock) Now() time.Time {
	c.Add(time.Microsecond)
	return c.ManualClock.Now()
}

// A worker whose model timeout equals the budget is
// accepted, but on a clock that moves the time left is always under the
// budget, so no model call ever fits. The first invocation starts
// the turn and releases; the next appends nothing and returns
// ErrPushConfig instead of releasing silently forever. The session is
// released and due all the same: a worker with a larger budget takes it.
func TestPushTimeoutEqualToBudget(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	w := e.pushWorker(ScenarioATools(e.world), nil)
	w.Budget, w.ModelTimeout = 3*time.Second, 3*time.Second
	w.Clock = tickClock{NewManualClock(et0)}
	if err := w.Wake(ctx, e.k); err != nil {
		t.Fatalf("first Wake() = %v", err)
	}
	if err := w.Wake(ctx, e.k); !errors.Is(err, ErrPushConfig) {
		t.Fatalf("second Wake() = %v, want ErrPushConfig", err)
	} else if !strings.Contains(err.Error(), "no step fits the budget: a model call needs 3s") {
		t.Fatalf("second Wake() = %v, want the step named", err)
	}
	if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(e.clk.Now()) {
		t.Fatalf("stat %+v, want released and due now", st)
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start" {
		t.Fatalf("journal %s", got)
	}
	if n := sum(e.world.Snapshot().ModelCalls); n != 0 {
		t.Fatalf("%d model calls", n)
	}
}

// A push invocation that lost its time before a step the budget fits is
// no error, whatever it wrote: it reports again, and Late when it wrote
// nothing, and the session stays due. Each inbox read takes 5 s of a 10 s
// budget here, so a 6 s model call does not fit while the store is that
// slow; once it is not, the next invocation goes on.
func TestPushLostItsTime(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	w := e.pushWorker(ScenarioATools(e.world), nil)
	w.Store = slowInboxStore{Store: e.store, local: w.Clock.(*ManualClock), d: 5 * time.Second}
	if rep, err := w.WakeReport(ctx, e.k); err != nil || !rep.Again || rep.Late != "" || !rep.Wrote {
		t.Fatalf("first Wake() = %+v, %v, want again after the turn start", rep, err)
	}
	for range 3 {
		rep, err := w.WakeReport(ctx, e.k)
		if err != nil || !rep.Again || rep.Wrote || rep.Late != "a model call needs 6s, 5s left of 10s when the invocation planned" {
			t.Fatalf("a slow Wake() = %+v, %v, want again and what did not fit", rep, err)
		}
		if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(e.clk.Now()) {
			t.Fatalf("stat %+v, want released and due now", st)
		}
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start" {
		t.Fatalf("journal %s", got)
	}
	w.Store = e.store
	if rep, err := w.WakeReport(ctx, e.k); err != nil || !rep.Wrote || rep.Late != "" {
		t.Fatalf("Wake() on the store as it is = %+v, %v, want the model asked", rep, err)
	}
	if n := sum(e.world.Snapshot().ModelCalls); n != 1 {
		t.Fatalf("%d model calls, want 1", n)
	}
}

// A recovery intent freezes the current tool's timeout, the value
// the push budget judged it by. A non-push worker writes the batch with
// DefaultToolTimeout (5 min) and dies before dispatch; a push invocation
// (10 s budget, lookup 1 s, charge 3 s) re-runs lookup and charge, each
// under its own timeout, not the 5 min frozen in attempt 1.
func TestRecoveryIntentTakesCurrentTimeout(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	e.wake(e.pushWorker(ScenarioATools(e.world), nil))
	s := e.fold()
	for name, want := range map[string]time.Duration{ToolLookup: time.Second, ToolCharge: 3 * time.Second} {
		ts := stepByName(t, s, name)
		if cur := ts.Current(); cur.Attempt != 2 || cur.Head.TTLMs != want.Milliseconds() {
			t.Errorf("%s attempt %d ttl_ms %d, want attempt 2 ttl_ms %d", name, cur.Attempt, cur.Head.TTLMs, want.Milliseconds())
		}
	}
}

// slowInboxStore moves the worker's local clock by d on every Inbox read:
// time the wake spends between store calls that set the store's now.
type slowInboxStore struct {
	journal.Store
	local *ManualClock
	d     time.Duration
}

func (s slowInboxStore) Inbox(cx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	s.local.Add(s.d)
	return s.Store.Inbox(cx, k, limit)
}

// The time left counts the worker-clock time since the store call
// that gave the store's now. With ModelTimeout == Budget the model call
// fits only a step started with nothing spent; an inbox read that takes
// 1 ms after the turn start leaves it short, so the invocation releases
// with no model call.
func TestPushRemainingCountsLocalTime(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	w := e.pushWorker(ScenarioATools(e.world), nil)
	w.Budget, w.ModelTimeout = 3*time.Second, 3*time.Second
	w.Store = slowInboxStore{Store: e.store, local: w.Clock.(*ManualClock), d: time.Millisecond}
	if err := w.Wake(ctx, e.k); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start" {
		t.Fatalf("journal %s, want turn/start and no model call", got)
	}
	if n := sum(e.world.Snapshot().ModelCalls); n != 0 {
		t.Fatalf("%d model calls, want 0", n)
	}
}

// offerFailStore fails every Offer with errOffer.
type offerFailStore struct{ journal.Store }

var errOffer = errors.New("offer refused")

func (offerFailStore) Offer(context.Context, journal.SessionKey, journal.InboxMsg) (journal.InboxRow, error) {
	return journal.InboxRow{}, errOffer
}

// Hand-off error path: an Offer that fails while handing off ends the
// wake with both errors, matchable with errors.Is; nothing is written.
func TestHandOffOfferFails(t *testing.T) {
	e := newEnv(t)
	hiccup := errors.New("disk hiccup")
	cs := &conflictStore{err: hiccup}
	cs.Store, cs.e = offerFailStore{e.store}, e
	e.offer("msg1", "refund order 7")
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = cs
	err := w.Wake(ctx, e.k)
	if !errors.Is(err, hiccup) || !errors.Is(err, errOffer) {
		t.Fatalf("Wake() = %v, want the append error and the offer error", err)
	}
	if len(e.inbox()) != 0 {
		t.Fatalf("inbox %+v", e.inbox())
	}
}

// firstOfferFails refuses the first Offer with a cap error and passes the
// rest to the store.
type firstOfferFails struct {
	journal.Store
	n atomic.Int32
}

func (s *firstOfferFails) Offer(cx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if s.n.Add(1) == 1 {
		return journal.InboxRow{}, journal.Errorf(journal.ErrCap, "injected")
	}
	return s.Store.Offer(cx, k, m)
}

// A failed Offer does not end the hand-off: every other held
// answer is still offered, and the wake returns all the errors joined.
// Lookup and charge are held back until email's result append fails, so
// all three answers are held; the first offer hits a cap, the other two
// land.
func TestHandOffContinuesPastFailedOffer(t *testing.T) {
	e := newEnv(t)
	hiccup := errors.New("disk hiccup")
	lookup, charge := e.world.Block(ToolLookup), e.world.Block(ToolCharge)
	cs := &conflictStore{err: hiccup, before: func(context.Context, journal.Store, journal.SessionKey) error {
		lookup.Release()
		charge.Release()
		return nil
	}}
	cs.Store, cs.e = &firstOfferFails{Store: e.store}, e
	e.offer("msg1", "refund order 7")
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = cs
	err := w.Wake(ctx, e.k)
	if !errors.Is(err, hiccup) || !errors.Is(err, journal.ErrCap) {
		t.Fatalf("Wake() = %v, want the append error and the offer error", err)
	}
	if n := len(e.inbox()); n != 2 {
		t.Fatalf("%d of 3 held answers handed off, want 2 (all but the refused one)", n)
	}
}

// shutdownStore cancels the host's context at the first tool result
// append, which fails as a store's call does under a canceled context:
// the host shuts down with an answer held.
type shutdownStore struct {
	journal.Store
	cancel context.CancelFunc
	step   string // the step of the refused result
}

func (s *shutdownStore) Append(cx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	for _, r := range b.Records {
		if r.Kind == journal.KindTool && r.Phase == journal.PhaseResult && s.step == "" {
			s.step = r.Step
			s.cancel()
			return nil, time.Time{}, context.Canceled
		}
	}
	return s.Store.Append(cx, k, c, b)
}

// The hand-off offers under the host's context without its
// cancellation, bounded by a timeout of its own: on host shutdown a
// completed answer is still offered, not dropped to `unknown`.
func TestHandOffOnHostShutdown(t *testing.T) {
	for _, backend := range backends {
		t.Run(backend, func(t *testing.T) {
			e := newEnvOn(t, backend)
			e.offer("msg1", "refund order 7")
			hctx, cancel := context.WithCancel(ctx)
			defer cancel()
			ss := &shutdownStore{Store: e.store, cancel: cancel}
			w := e.worker(ScenarioATools(e.world), nil)
			w.Store = ss
			if err := w.Wake(hctx, e.k); !errors.Is(err, context.Canceled) {
				t.Fatalf("Wake() = %v, want context.Canceled", err)
			}
			for _, r := range e.inbox() {
				if r.Kind == RowToolResult && r.Target == ss.step {
					return
				}
			}
			t.Fatalf("the held answer of %q was not handed off: inbox %+v", ss.step, e.inbox())
		})
	}
}

// ctxOfferStore offers with a context of its own, so a hand-off still
// lands after the wake's context is canceled, and cancels that context
// after its first offer.
type ctxOfferStore struct {
	journal.Store
	cancel context.CancelFunc
}

func (s ctxOfferStore) Offer(_ context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	row, err := s.Store.Offer(context.Background(), k, m)
	s.cancel()
	return row, err
}

// Hand-off error path: the wake's context ends while a handler that does
// not honour cancellation still runs. The hand-off stops waiting for it
// and returns the wake's error; the answers it held are offered; the
// wake returns once the handler does, and nothing of it runs on.
func TestHandOffStopsOnContextDone(t *testing.T) {
	e := newEnv(t)
	cx, cancel := context.WithCancel(ctx)
	defer cancel()
	hiccup := errors.New("disk hiccup")
	free, started := make(chan struct{}), make(chan struct{})
	tools := ScenarioATools(e.world)
	tools[0].Run = func(context.Context, ToolCall) (json.RawMessage, error) {
		close(started)
		<-free // ignores its context
		return json.RawMessage(`{"found":"late"}`), nil
	}
	cs := &conflictStore{err: hiccup, before: func(context.Context, journal.Store, journal.SessionKey) error {
		_, err := recvErr(started, "lookup's start")
		return err
	}}
	cs.Store, cs.e = ctxOfferStore{Store: e.store, cancel: cancel}, e
	e.offer("msg1", "refund order 7")
	w := e.worker(tools, nil)
	w.Store = cs
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(cx, e.k) }()
	recv(t, cx.Done(), "the hand-off") // email's answer is handed off; lookup still runs
	close(free)
	if err := recv(t, errc, "the wake"); !errors.Is(err, hiccup) {
		t.Fatalf("Wake() = %v, want the append error", err)
	}
	email := stepByName(t, e.fold(), ToolEmail)
	found := false
	for _, row := range e.inbox() {
		found = found || row.Target == email.Step
	}
	if !found {
		t.Fatalf("email's answer not handed off: %+v", e.inbox())
	}
}

// Yield error path: a yield whose release is refused because a row is
// waiting leaves the lease to lapse; the wake returns nil having written
// nothing and consumed nothing.
func TestYieldReleaseRefused(t *testing.T) {
	e := newEnv(t)
	recs, _, _, _ := e.emailCall(LoopProto + 1)
	e.write(e.clk.Now(), recs[0])
	e.offer("msg2", "and order 8")
	head := e.stat().HeadSeq
	w := e.worker(ScenarioATools(e.world), nil)
	if err := w.Wake(ctx, e.k); err != nil {
		t.Fatalf("Wake() = %v", err)
	}
	st := e.stat()
	if st.HeadSeq != head || st.Holder != w.Holder || len(e.inbox()) != 1 {
		t.Fatalf("stat %+v inbox %d: want the lease left to lapse and the row unconsumed", st, len(e.inbox()))
	}
}

// Recovery of a frozen Safe call whose tool no longer exists: the adopt
// check fails, so the started call is never re-run; it settles
// `unknown` naming the missing tool, and the turn goes on.
func TestRecoveryOfRemovedTool(t *testing.T) {
	e := newEnv(t)
	killAtFirstDispatch(t, e)
	tools := ScenarioATools(e.world)[1:] // lookup is gone
	e.wake(e.worker(tools, nil))
	s := e.fold()
	lookup := stepByName(t, s, ToolLookup)
	r, ok := lookup.Settled()
	if !ok || r.Status != journal.ToolUnknown || r.Attempt != 1 || !strings.Contains(string(r.Payload), `tool \"lookup\" is no longer available`) {
		t.Fatalf("lookup %+v", r)
	}
	if !s.Turn().Ended {
		t.Fatalf("turn %+v", s.Turn())
	}
}

// Under push, an approval whose call does not fit the time
// left is recorded alone, consuming its row, and the call's intent waits
// for an invocation it fits: an intent written but not dispatched would
// read as maybe started, and a Never call would end `unknown`. Budget
// 10 s, email 4 s: the batch fits at t=5; the approval lands while lookup
// runs; at t=7 the wake parks, its release is refused, it reads the
// inbox and finds 3 s left.
// pushWorkerB is a scenario B push worker whose email takes 4 s.
func (e *env) pushWorkerB() Worker {
	w := e.pushWorker(ScenarioBTools(e.world), nil)
	for i := range w.Tools {
		if w.Tools[i].Name == ToolEmail {
			w.Tools[i].Timeout = 4 * time.Second
		}
	}
	w.Model = ScriptedModel{World: e.world, Script: ScenarioB}
	w.DecisionKeys, w.RequestExpiry = map[string][]byte{"dk1": decKey}, deadline
	return w
}

// deferApproval runs scenario B's first push invocation; the approval
// sign returns lands while lookup runs and is deferred.
func deferApproval(t *testing.T, e *env, decide func(w *Wait) Decision) {
	t.Helper()
	e.offer("msg1", "refund order 7")
	g := e.world.Block(ToolLookup)
	errc := make(chan error, 1)
	go func() { errc <- e.pushWorkerB().Wake(ctx, e.k) }()
	recv(t, g.Entered, "lookup's start")
	w := stepByName(t, e.fold(), ToolEmail).Wait
	if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", decide(w), SigningKey{ID: "dk1", Key: decKey}); err != nil {
		t.Fatal(err)
	}
	g.Release()
	if err := recv(t, errc, "the wake"); err != nil {
		t.Fatal(err)
	}
}

func TestPushApprovalDeferredIntent(t *testing.T) {
	e := newEnv(t)
	worker := e.pushWorkerB
	deferApproval(t, e, func(w *Wait) Decision { return DecisionFor(w, OutcomeApprove) })
	email := stepByName(t, e.fold(), ToolEmail)
	if len(email.Intents) != 0 || email.Approved == 0 || sum(e.world.Snapshot().Never) != 0 {
		t.Fatalf("first invocation: email %+v, want the approval recorded and no intent", email)
	}
	if st := e.stat(); st.Holder != "" || !st.WakeAt.Equal(e.clk.Now()) || len(e.inbox()) != 0 {
		t.Fatalf("first invocation: stat %+v inbox %d, want released, due now, row consumed", st, len(e.inbox()))
	}
	e.wake(worker())
	s := e.fold()
	email = stepByName(t, s, ToolEmail)
	if got := settledStatus(t, s, ToolEmail); got != journal.ToolOK || len(email.Intents) != 1 || sum(e.world.Snapshot().Never) != 1 {
		t.Fatalf("email %s, intents %d, ran %d", got, len(email.Intents), sum(e.world.Snapshot().Never))
	}
	if a := email.Intents[0].Head.Authz; len(a) != 1 || a[0].Seq != email.Approved {
		t.Fatalf("intent authz %+v, want the decision at seq %d", a, email.Approved)
	}
	if !s.Turn().Ended {
		t.Fatalf("turn %+v", s.Turn())
	}
	e.wellFormed()
}

// Outside push the approval and its intent stay one append (J3).
func TestApprovalAndIntentOneAppend(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	e.decide("d1", w, OutcomeApprove)
	e.wake(e.workerB(nil))
	rs := e.read()
	if rs[9].Kind != journal.KindDecision || rs[9].Phase != "" || rs[10].Kind != journal.KindTool || rs[10].Phase != journal.PhaseIntent ||
		rs[9].Epoch != rs[10].Epoch || !rs[9].At.Equal(rs[10].At) {
		t.Fatalf("journal %v", shape(rs))
	}
}

// A deferred approval is still bound by its signed not_after
// (stale approvals): an invocation that would write the intent past it
// closes the wait the way an expired one is closed instead, a `denied`
// result that says why, and the call never runs.
func TestPushDeferredApprovalPastNotAfter(t *testing.T) {
	e := newEnv(t)
	var notAfter time.Time
	deferApproval(t, e, func(w *Wait) Decision {
		notAfter = e.clk.Now().Add(time.Minute)
		d := DecisionFor(w, OutcomeApprove)
		d.NotAfter = notAfter
		return d
	})
	if email := stepByName(t, e.fold(), ToolEmail); email.Approved == 0 || len(email.Intents) != 0 {
		t.Fatalf("test setup: email %+v, want a deferred approval", email)
	}
	e.clk.Add(notAfter.Sub(e.clk.Now()) + time.Millisecond)
	e.wake(e.pushWorkerB())
	s := e.fold()
	email := stepByName(t, s, ToolEmail)
	r, ok := email.Settled()
	if !ok || r.Status != journal.ToolDenied || len(email.Intents) != 0 || !strings.Contains(string(r.Payload), "DENIED: expired: the approval was valid until "+notAfter.UTC().Format(time.RFC3339)+" and the call had not started") {
		t.Fatalf("email %+v result %+v", email, r)
	}
	if sum(e.world.Snapshot().Never) != 0 || !s.Turn().Ended {
		t.Fatalf("email ran %d times, turn %+v", sum(e.world.Snapshot().Never), s.Turn())
	}
	e.wellFormed()
}

// textModel answers every ask with text.
func textModel(w *World) ScriptedModel {
	return ScriptedModel{World: w, Script: func(int, int) Response { return Say("ok") }}
}

// approvalOnly: one call, to the email tool, which waits for approval.
func approvalOnly(pos, _ int) Response {
	if pos > 0 {
		return Say("done")
	}
	return CallTools(Call{ID: "c1", Name: ToolEmail, Args: json.RawMessage(`{"to":"a@example.com"}`)})
}

// The wait's deadline counts from its stored At, not from the claim
// or the last renew; an early wake writes nothing and re-arms the wake at
// the stored deadline.
func TestDeadlineFromStoredAt(t *testing.T) {
	const skew = 20 * time.Second
	for _, kill := range []bool{false, true} {
		name := "clean"
		if kill {
			name = "killed after the wait's append"
		}
		t.Run(name, func(t *testing.T) {
			e := newEnv(t)
			e.offer("msg1", "send it")
			modelSeen := false
			hook := func(b Boundary) bool {
				switch b.Kind {
				case BModelAfter:
					modelSeen = true
				case BAppendBefore:
					if modelSeen && b.Step == "" {
						modelSeen = false
						e.clk.Add(skew) // between the model result's append and the wait's
					}
				case BAppendAfter:
					return kill && len(e.fold().Steps) > 0
				}
				return false
			}
			w := e.workerB(hook)
			w.Model = ScriptedModel{World: e.world, Script: approvalOnly}
			err := w.Wake(ctx, e.k)
			if kill != errors.Is(err, ErrKilled) || (!kill && err != nil) {
				t.Fatal(err)
			}
			email := stepByName(t, e.fold(), ToolEmail)
			want := et0.Add(skew).Add(deadline)
			if !email.Wait.At.Equal(et0.Add(skew)) {
				t.Fatalf("wait at %v", email.Wait.At)
			}
			due := func() bool {
				ks, err := e.store.Wakes().Due(ctx, e.clk.Now())
				if err != nil {
					t.Fatal(err)
				}
				return len(ks) > 0
			}
			if !kill {
				if st := e.stat(); !st.WakeAt.Equal(want) {
					t.Fatalf("wake at %v, want the stored deadline %v", st.WakeAt, want)
				}
			} else {
				// The killed writer's batch carried an early deadline. An
				// early wake writes nothing and re-arms it.
				e.clk.Add(et0.Add(deadline).Sub(e.clk.Now())) // the early deadline, before the stored one
				if !due() {
					t.Fatal("expected an early wake to be due")
				}
				head := e.stat().HeadSeq
				e.wake(e.workerB(nil))
				if st := e.stat(); st.HeadSeq != head || !st.WakeAt.Equal(want) || due() {
					t.Fatalf("early wake: head %d (was %d), wake %v, want %v, due %v", st.HeadSeq, head, st.WakeAt, want, due())
				}
			}
			e.clk.Add(want.Sub(e.clk.Now()) - time.Millisecond)
			if due() {
				t.Fatal("due before the stored deadline")
			}
			e.clk.Add(time.Millisecond)
			if !due() {
				t.Fatal("not due at the stored deadline")
			}
			e.wake(e.workerB(nil))
			if got := settledStatus(t, e.fold(), ToolEmail); got != journal.ToolDenied {
				t.Fatalf("email %s after the deadline", got)
			}
		})
	}
}

// conflictStore fails the Append that records email's result with
// ErrConflict or another error; before failing, it runs before, if set,
// on the underlying store (another worker takes the session).
type conflictStore struct {
	journal.Store
	e      *env
	err    error
	before func(context.Context, journal.Store, journal.SessionKey) error
	mu     sync.Mutex
	fired  bool
}

// takeOver moves the clock past the lease and claims for an intruder,
// under its own context: the wake's watchdog has cut off the wake's.
func (e *env) takeOver(_ context.Context, s journal.Store, k journal.SessionKey) error {
	e.clk.Add(ttl + time.Second)
	_, err := s.Claim(ctx, k, "intruder", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
	return err
}

func (c *conflictStore) Append(cx context.Context, k journal.SessionKey, ac journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	c.mu.Lock()
	hit := !c.fired && len(b.Records) == 1 && b.Records[0].Phase == journal.PhaseResult && strings.HasSuffix(b.Records[0].Step, ".c3")
	c.fired = c.fired || hit
	c.mu.Unlock()
	if !hit {
		return c.Store.Append(cx, k, ac, b)
	}
	if c.before != nil {
		if err := c.before(cx, c.Store, k); err != nil {
			return nil, time.Time{}, err
		}
	}
	return nil, time.Time{}, c.err
}

// runFailing runs scenario A through a conflictStore. The email tool (Never)
// has finished when its result's Append fails.
func runFailing(t *testing.T, e *env, cs *conflictStore) error {
	t.Helper()
	cs.Store, cs.e = e.store, e
	e.offer("msg1", "refund order 7")
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = cs
	return w.Wake(ctx, e.k)
}

// afterHandOff: the next writer applies the handed-off email answer; no
// `unknown`, email ran once. When email answered before lookup or charge
// (scheduling decides, e.g. under -cpu 1), their held answers are handed
// off too: one row per such step, each from its attempt's holder.
func afterHandOff(t *testing.T, e *env) {
	t.Helper()
	s0 := e.fold()
	email := stepByName(t, s0, ToolEmail)
	in := e.inbox()
	found := false
	for _, row := range in {
		ts := s0.Steps[row.Target]
		if row.Kind != RowToolResult || ts == nil || row.From != ts.Current().Head.Holder {
			t.Fatalf("inbox %+v", in)
		}
		if _, settled := ts.Settled(); settled {
			t.Fatalf("handed off an answer already recorded: %+v", row)
		}
		found = found || row.Target == email.Step
	}
	if !found {
		t.Fatalf("email's answer not handed off: inbox %+v", in)
	}
	e.clk.Add(ttl + time.Second)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolOK || !s.Turn().Ended {
			t.Fatalf("%s %s, turn %+v", name, got, s.Turn())
		}
	}
	if n := e.world.Snapshot().Never[email.Step]; n != 1 {
		t.Fatalf("email ran %d times", n)
	}
	e.wellFormed()
}

// F4 + unguarded rule: ErrConflict after another worker claimed is a lost
// lease: the held answer is handed off.
func TestConflictLostLeaseHandsOff(t *testing.T) {
	e := newEnv(t)
	err := runFailing(t, e, &conflictStore{err: journal.Errorf(journal.ErrConflict, "injected"), before: e.takeOver})
	if !errors.Is(err, journal.ErrConflict) {
		t.Fatal(err)
	}
	afterHandOff(t, e)
}

// F7: a transient Append error after a Never tool finished hands its answer
// off; the next writer applies it (no `unknown`).
func TestTransientAppendErrorHandsOff(t *testing.T) {
	e := newEnv(t)
	hiccup := errors.New("disk hiccup")
	if err := runFailing(t, e, &conflictStore{err: hiccup}); !errors.Is(err, hiccup) {
		t.Fatal(err)
	}
	afterHandOff(t, e)
}

// F6: under push, a message that arrives while a tool runs is queued
// before the next model call; the invocation, its budget spent by the
// model call, releases after its tool batch, and the message becomes the
// next turn.
func TestMessageDuringRunningTurnPush(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	g := e.world.Block(ToolLookup)
	m := &queueModel{ScriptedModel: ScriptedModel{World: e.world, Script: ScenarioA}}
	var mu sync.Mutex
	var cur []string
	invocations := 0
	for i := 0; i < 20; i++ {
		mu.Lock()
		cur = nil
		mu.Unlock()
		w := e.pushWorker(ScenarioATools(e.world), func(b Boundary) bool {
			mu.Lock()
			cur = append(cur, b.Kind)
			mu.Unlock()
			return false
		})
		w.Model = m
		errc := make(chan error, 1)
		go func() { errc <- w.Wake(ctx, e.k) }()
		select {
		case <-g.Entered: // lookup is running: a message arrives mid-turn
			e.offer("msg2", "second")
			g.Release()
		case err := <-errc:
			errc <- err
		case <-time.After(testWait):
			t.Fatal("timed out waiting for lookup's start or the wake")
		}
		if err := recv(t, errc, "the wake"); err != nil {
			t.Fatal(err)
		}
		invocations++
		mu.Lock()
		tool := false
		for _, k := range cur {
			if k == BToolBefore {
				tool = true
			}
			if k == BModelBefore && tool {
				t.Fatalf("invocation %d asked the model after its tool batch: %v", i, cur)
			}
		}
		mu.Unlock()
		if st := e.stat(); st.WakeAt.IsZero() {
			break
		}
	}
	s := e.fold()
	if len(s.Turns) != 2 || !s.Turns[1].Ended || s.Turns[1].ID != turnOf("msg2") {
		t.Fatalf("turns %+v after %d invocations", s.Turns, invocations)
	}
	e.wellFormed()
}

// A handler canceled by the worker's exit hands off `unknown`: no answer.
// The next writer keeps the row as evidence and recovers the step by its
// class (a Safe call runs again) instead of settling it `unknown`.
func TestUnknownHandOffNotApplied(t *testing.T) {
	e := newEnv(t)
	g := e.world.Block(ToolLookup) // lookup holds until its context is canceled
	hiccup := errors.New("disk hiccup")
	if err := runFailing(t, e, &conflictStore{err: hiccup}); !errors.Is(err, hiccup) {
		t.Fatal(err)
	}
	g.Release()
	e.clk.Add(ttl + time.Second)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	for _, name := range []string{ToolLookup, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolOK || !s.Turn().Ended {
			t.Fatalf("%s %s, turn %+v", name, got, s.Turn())
		}
	}
	if n := len(stepByName(t, s, ToolLookup).Intents); n != 2 {
		t.Fatalf("lookup has %d intents, want a second attempt", n)
	}
	e.wellFormed()
}

// A handler answer over MaxInlineBytes is recorded as an `error`
// result naming the cap, in the same wake: the tool runs once and the
// turn goes on. A model answer over the cap ends the turn with reason
// EndModelError and the cap in the end record's payload; the model is
// asked once.
func TestOverCapAnswers(t *testing.T) {
	t.Run("tool", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "fetch it")
		var runs atomic.Int32
		big := Tool{Name: "big", Class: journal.ClassNever, Run: func(context.Context, ToolCall) (json.RawMessage, error) {
			runs.Add(1)
			return json.RawMessage(`"` + strings.Repeat("x", journal.MaxInlineBytes) + `"`), nil
		}}
		w := e.worker([]Tool{big}, nil)
		w.Model = ScriptedModel{World: e.world, Script: func(pos, _ int) Response {
			if pos > 0 {
				return Say("done")
			}
			return CallTools(Call{ID: "c1", Name: "big", Args: json.RawMessage(`{}`)})
		}}
		for range 3 {
			_ = e.wakeBounded(w)
			e.clk.Add(ttl)
		}
		if n := runs.Load(); n != 1 {
			t.Fatalf("the tool ran %d times", n)
		}
		s := e.fold()
		ts := stepByName(t, s, "big")
		res, ok := ts.Settled()
		if !ok || res.Status != journal.ToolError || !bytes.Contains(res.Payload, []byte("inline_bytes")) {
			t.Fatalf("result %+v %s", res, res.Payload)
		}
		if !s.Turn().Ended || s.Turn().Reason != "" {
			t.Fatalf("turn %+v", s.Turn())
		}
		e.wellFormed()
	})
	t.Run("model", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "say a lot")
		var asks atomic.Int32
		w := e.worker(nil, nil)
		w.Model = modelFunc(func(context.Context, Request) (Response, error) {
			asks.Add(1)
			return Say(strings.Repeat("x", journal.MaxInlineBytes)), nil
		})
		for range 3 {
			_ = e.wakeBounded(w)
			e.clk.Add(ttl)
		}
		if n := asks.Load(); n != 1 {
			t.Fatalf("the model was asked %d times", n)
		}
		s := e.fold()
		if !s.Turn().Ended || s.Turn().Reason != EndModelError || len(s.Turn().Models) != 0 {
			t.Fatalf("turn %+v", s.Turn())
		}
		rs := recsOf(e.read(), journal.KindTurn)
		if end := rs[len(rs)-1]; !bytes.Contains(end.Payload.Inline, []byte("inline_bytes")) {
			t.Fatalf("end payload %s", end.Payload.Inline)
		}
		if st := e.stat(); st.Holder != "" {
			t.Fatalf("not released: %+v", st)
		}
	})
}

// fill appends n inbox notes (non-critical, foldable) under a claim of
// its own: they use up the segment's room, so the test lowers the cap
// (smallSegment).
func (e *env) fill(n int) {
	e.t.Helper()
	atSmallSegment(e.t)
	recs := make([]journal.Record, n)
	for i := range recs {
		recs[i] = e.rec(journal.KindInbox, journal.PhaseNote, "", 0, journal.InputHead{InputID: strconv.Itoa(i + 1)}, `{}`)
		recs[i].ID, recs[i].Flags, recs[i].Attempt = "fill-"+strconv.Itoa(i+1), 0, 0
	}
	e.write(time.Time{}, recs...)
}

// counted wraps m, counting its asks.
func counted(m Model, asks *atomic.Int32) Model {
	return modelFunc(func(cx context.Context, req Request) (Response, error) {
		asks.Add(1)
		return m.Respond(cx, req)
	})
}

// refusedAnswer checks a turn the model was asked once for, whose answer
// was not recorded: it ended EndModelError naming c, and the session was
// released.
func refusedAnswer(t *testing.T, e *env, asks int32, got *atomic.Int32, c journal.Cap) {
	t.Helper()
	if n := got.Load(); n != asks {
		t.Fatalf("the model was asked %d times, want %d", n, asks)
	}
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndModelError || len(s.Turn().Models) != 0 || len(s.Steps) != 0 {
		t.Fatalf("turn %+v, steps %d", s.Turn(), len(s.Steps))
	}
	rs := recsOf(e.read(), journal.KindTurn)
	if end := rs[len(rs)-1]; !bytes.Contains(end.Payload.Inline, []byte(c.String())) {
		t.Fatalf("end payload %s, want the %s cap", end.Payload.Inline, c)
	}
	if st := e.stat(); st.Holder != "" {
		t.Fatalf("not released: %+v", st)
	}
}

// A model answer is recorded only if everything it leads to can be
// appended: its calls' first records within the record caps, and the
// result plus the turn's close (a cancel writing those first records and
// a result each) within the segment's room. Otherwise the turn ends
// EndModelError with the reason and the answer is not recorded, so no
// later wake fails on it.
func TestUnusableModelAnswer(t *testing.T) {
	smallSegment(t)
	// An intent's payload holds one call of the model result's
	// message and less framing, so an answer within the inline cap
	// always has intents within it: it is recorded and its call runs.
	t.Run("intents of an answer at inline_bytes fit", func(t *testing.T) {
		t.Parallel()
		e := newEnvOn(t, "memory")
		e.offer("msg1", "fetch it")
		resp := func(pad int) Response {
			return CallTools(Call{ID: "c1", Name: ToolLookup, Args: json.RawMessage(`"` + strings.Repeat("x", pad) + `"`)})
		}
		base, _ := json.Marshal(resp(0))
		big := resp(journal.MaxInlineBytes - 2 - len(base))
		if b, _ := json.Marshal(big); len(b) != journal.MaxInlineBytes-2 {
			t.Fatalf("model payload %d bytes", len(b))
		}
		var asks atomic.Int32
		w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
		w.Model = counted(modelFunc(func(_ context.Context, req Request) (Response, error) {
			if len(req.Transcript) > 1 {
				return Say("done"), nil
			}
			return big, nil
		}), &asks)
		e.wakeOK(w)
		s := e.fold()
		if tu := s.Turn(); !tu.Ended || tu.Reason != "" || len(tu.Models) != 2 || sum(e.world.Snapshot().Safe) != 1 {
			t.Fatalf("turn %+v, %d calls ran", tu, sum(e.world.Snapshot().Safe))
		}
	})
	t.Run("batch over segment_records", func(t *testing.T) {
		t.Parallel()
		e := newEnvOn(t, "memory")
		e.offer("msg1", "look up everything")
		var asks atomic.Int32
		w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
		w.Model = counted(ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, segmentRecords*3/5)}, &asks)
		for range 3 {
			if err := e.wakeBounded(w); err != nil {
				t.Fatal(err)
			}
			e.clk.Add(ttl)
		}
		refusedAnswer(t, e, 1, &asks, journal.CapSegmentRecords)
	})
	t.Run("session full", func(t *testing.T) {
		t.Parallel()
		e := newEnvOn(t, "memory")
		// The message takes the last five records: its turn start leaves
		// room for 4, one short of a model step and the record kept for a
		// cancel (journal.CancelRoom).
		e.fill(segmentRecords - int(journal.OfferRoom(journal.OfferMessage)+journal.CancelRoom))
		e.offer("msg1", "hello")
		var asks atomic.Int32
		w := e.worker(nil, nil)
		w.Model = counted(ScriptedModel{World: e.world, Script: ScenarioA}, &asks)
		for range 3 {
			if err := e.wakeBounded(w); err != nil {
				t.Fatal(err)
			}
			e.clk.Add(ttl)
		}
		refusedAnswer(t, e, 0, &asks, journal.CapSegmentRecords)
	})
}

// A cancel always closes a turn whose answer was recorded. With room for
// the model intent, the result and the cancel of n calls (their first
// records, a result each, the cancel record and the turn end), a started
// mark and the decision chain's records per call (the calls, run one
// group at a time, may take them: 1 + 4 each) and the record kept for a
// cancel row (journal.CancelRoom), an answer of n calls is recorded, the
// cancel is taken and fills the segment but for what it never writes
// and the kept record; an answer of n+1 calls is refused, so the cancel
// finds no open turn. The push budget defers the calls' batch, so the
// cancel writes their first records.
func TestCancelFitsRecordedAnswer(t *testing.T) {
	smallSegment(t)
	const n = 3
	for _, calls := range []int{n, n + 1} {
		t.Run(strconv.Itoa(calls), func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, "memory")
			room := 2 + 2 + 7*n + 1 // the model intent and result, then cancel + end + 2 per call, a mark and 4 chain records per call, and the record kept for a cancel
			e.fill(segmentRecords - room - 1)
			e.offer("msg1", "look up everything")
			slow := e.world.SafeTool(ToolLookup)
			slow.Timeout = 6 * time.Second // does not fit after the model call
			w := e.pushWorker([]Tool{slow}, nil)
			w.Model = ScriptedModel{World: e.world, Script: manyCalls(ToolLookup, calls)}
			e.wake(w)
			e.cancel("cancel1")
			e.wake(w)
			s := e.fold()
			if calls > n {
				if !s.Turn().Ended || s.Turn().Reason != EndModelError || len(s.Turn().Models) != 0 {
					t.Fatalf("turn %+v", s.Turn())
				}
				return
			}
			if !s.Turn().Ended || s.Turn().Reason != EndCanceled {
				t.Fatalf("turn %+v", s.Turn())
			}
			if st := e.stat(); st.HeadSeq != segmentRecords-5*n-1 {
				t.Fatalf("head seq %d, want the segment full but for the %d calls' marks and chain records and the kept record", st.HeadSeq, n)
			}
			e.wellFormed()
		})
	}
}

// A model error ends the turn EndModelError with the error's text
// as the end record's payload, and the wake releases: the model is asked
// once, never again on later wakes (retries belong inside the Model). A
// host context that ends is not a model error: the wake ends without
// writing.
func TestModelError(t *testing.T) {
	t.Run("error", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "hello")
		var asks atomic.Int32
		w := e.worker(nil, nil)
		w.Model = counted(modelFunc(func(context.Context, Request) (Response, error) {
			return Response{}, errors.New("400 bad request: messages too long")
		}), &asks)
		for range 4 {
			if err := e.wakeBounded(w); err != nil {
				t.Fatal(err)
			}
			e.clk.Add(ttl)
		}
		if n := asks.Load(); n != 1 {
			t.Fatalf("the model was asked %d times", n)
		}
		s := e.fold()
		if !s.Turn().Ended || s.Turn().Reason != EndModelError {
			t.Fatalf("turn %+v", s.Turn())
		}
		rs := recsOf(e.read(), journal.KindTurn)
		if end := rs[len(rs)-1]; !bytes.Contains(end.Payload.Inline, []byte("400 bad request: messages too long")) {
			t.Fatalf("end payload %s", end.Payload.Inline)
		}
		if st := e.stat(); st.Holder != "" {
			t.Fatalf("not released: %+v", st)
		}
	})
	t.Run("host cancel", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "hello")
		hctx, cancel := context.WithCancel(ctx)
		w := e.worker(nil, nil)
		w.Model = modelFunc(func(cx context.Context, _ Request) (Response, error) {
			cancel()
			<-cx.Done()
			return Response{}, cx.Err()
		})
		if err := w.Wake(hctx, e.k); !errors.Is(err, context.Canceled) {
			t.Fatalf("Wake() = %v, want context.Canceled", err)
		}
		if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent" {
			t.Fatalf("journal %s, want nothing written after the model intent", got)
		}
	})
}

// A yield whose open wait's deadline has already passed backs off
// by the lease TTL instead of naming that past deadline: the session is
// not due again at once (a hot spin between workers that cannot write).
func TestYieldPastWaitDeadline(t *testing.T) {
	e := newEnv(t)
	const d = 10 * time.Second
	recs, step, args, cm := e.emailCall(LoopProto + 1)
	e.write(e.clk.Now(), append(recs, e.emailWait(step, args, cm, 0, d))...)
	e.clk.Add(2 * d) // the clock stands still from here
	e.wake(e.workerB(nil))
	want := e.clk.Now().Add(ttl)
	if st := e.stat(); !st.WakeAt.Equal(want) || st.Holder != "" {
		t.Fatalf("stat %+v, want wake at %v", st, want)
	}
	if e.due() {
		t.Fatal("due again at once after a yield")
	}
	e.clk.Add(ttl - time.Millisecond)
	if e.due() {
		t.Fatal("due before now + TTL")
	}
	e.clk.Add(time.Millisecond)
	if !e.due() {
		t.Fatal("never due again")
	}
}

// ModelTimeout bounds a model call on the worker's clock, counted
// from its send. Past it the call's context is canceled, no partial
// answer is recorded, and the turn ends EndModelError naming the timeout.
func TestModelTimeout(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "think hard")
	const d = 6 * time.Second
	entered, stop := make(chan struct{}), make(chan struct{})
	t.Cleanup(func() { close(stop) })
	w := e.worker(nil, nil)
	w.ModelTimeout = d
	w.Model = modelFunc(func(cx context.Context, _ Request) (Response, error) {
		close(entered)
		select {
		case <-cx.Done():
			return Say("partial"), cx.Err()
		case <-stop:
			return Say("too late"), nil
		}
	})
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	recv(t, entered, "the model call")
	e.clk.Add(d)
	if err := recv(t, errc, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if !s.Turn().Ended || s.Turn().Reason != EndModelError || len(s.Turn().Models) != 0 {
		t.Fatalf("turn %+v", s.Turn())
	}
	rs := recsOf(e.read(), journal.KindTurn)
	if end := rs[len(rs)-1]; !bytes.Contains(end.Payload.Inline, []byte("did not answer within 6s")) {
		t.Fatalf("end payload %s", end.Payload.Inline)
	}
}

// A call whose fixed deadline passes before its handler is dispatched (a
// slow intent append; decision 8: the deadline counts from the append's
// send) never starts: its context would be canceled at once, so the
// handler is not run at all, and the call ends `canceled` — it is known
// not to have run, whatever its class.
func TestPastDeadlineNeverDispatches(t *testing.T) {
	e := newEnvOn(t, "memory")
	e.offer("msg1", "pay")
	var ran atomic.Int32
	tool := Tool{Name: "pay", Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`), Timeout: time.Second,
		Run: func(context.Context, ToolCall) (json.RawMessage, error) {
			ran.Add(1)
			return json.RawMessage(`"paid"`), nil
		}}
	w := e.worker([]Tool{tool}, func(b Boundary) bool {
		if b.Kind == BToolBefore {
			e.clk.Add(2 * time.Second) // the append took past the deadline
		}
		return false
	})
	w.Model = ScriptedModel{World: e.world, Script: func(pos, _ int) Response {
		if pos == 0 {
			return CallTools(Call{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)})
		}
		return Say("done")
	}}
	e.wake(w)
	if n := ran.Load(); n != 0 {
		t.Fatalf("the handler ran %d times past its deadline", n)
	}
	r, ok := stepByName(t, e.fold(), "pay").Settled()
	if !ok || r.Status != journal.ToolCanceled || !bytes.Contains(r.Payload, []byte("was not started")) {
		t.Fatalf("pay %+v", r)
	}
}

// A handler that outlives its deadline (J10): the live wake records
// the call `unknown` at the deadline and the turn goes on; the answer the
// handler gives later is offered from the attempt's holder
// (Worker.LateAnswer tells the host), and the next wake settles the call
// with it, with no model call: news to the model that read the `unknown`. A handler that gives no answer of its
// own (it returns its context's error) leaves the `unknown`; a Safe
// call's deadline error is never replaced.
func TestLateAnswerReplacesATimeoutUnknown(t *testing.T) {
	cases := []struct {
		name, class string
		out         error // the handler's late error; nil: it answers "paid"
		want        string
		wantStatus  string
	}{
		{"answer", journal.ClassNever, nil, "paid", journal.ToolOK},
		{"own error", journal.ClassKeyed, errors.New("card declined"), "card declined", journal.ToolError},
		{"safe", journal.ClassSafe, nil, "", journal.ToolError},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			e := newEnvOn(t, "memory")
			e.offer("msg1", "pay")
			entered, unstick := make(chan struct{}), make(chan struct{})
			returned := make(chan struct{})
			tool := Tool{Name: "pay", Class: c.class, Schema: []byte(`{"type":"object"}`), Timeout: time.Second,
				Run: func(context.Context, ToolCall) (json.RawMessage, error) {
					defer close(returned)
					close(entered)
					<-unstick // ignores its context
					if c.out != nil {
						return nil, c.out
					}
					return json.RawMessage(`"paid"`), nil
				}}
			var models atomic.Int32
			w := e.worker([]Tool{tool}, nil)
			w.Model = modelFunc(func(context.Context, Request) (Response, error) {
				if models.Add(1) == 1 {
					return CallTools(Call{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}), nil
				}
				return Say("done"), nil
			})
			offered := make(chan struct{}, 1)
			w.LateAnswer = func() { offered <- struct{}{} }
			errc := make(chan error, 1)
			go func() { errc <- w.Wake(ctx, e.k) }()
			recv(t, entered, "the handler")
			e.clk.Add(time.Second)
			if err := recv(t, errc, "the wake"); err != nil {
				t.Fatal(err)
			}
			if r, ok := stepByName(t, e.fold(), "pay").Settled(); !ok || r.Status == journal.ToolOK {
				t.Fatalf("at the deadline pay %+v", r)
			}
			close(unstick)
			recv(t, returned, "the handler's return")
			if c.want != "" {
				recv(t, offered, "the late answer")
			}
			e.wake(e.worker([]Tool{tool}, nil))
			s := e.fold()
			r, _ := stepByName(t, s, "pay").Settled()
			if r.Status != c.wantStatus {
				t.Fatalf("pay %+v, want status %s", r, c.wantStatus)
			}
			if c.want != "" {
				// The model read the `unknown`: the answer follows as news.
				got := Transcript(s)
				if last := got[len(got)-1]; last.Role != core.RoleUser || !strings.HasSuffix(last.Text(), `: "`+c.want+`"`) {
					t.Fatalf("shown %+v, want the news of %q at the end", got, c.want)
				}
			}
			if models.Load() != 2 || !s.Turn().Ended {
				t.Fatalf("%d model calls, turn %+v", models.Load(), s.Turn())
			}
		})
	}
}

// What a handler's return after its deadline offers: its output or its
// own error; nothing for its context's error, an unknown outcome or a
// park — those are no answer of its own.
func TestLateResult(t *testing.T) {
	cases := []struct {
		out    []byte
		err    error
		status string
		ok     bool
	}{
		{[]byte(`"paid"`), nil, journal.ToolOK, true},
		{nil, errors.New("card declined"), journal.ToolError, true},
		{nil, fmt.Errorf("wrapped: %w", context.Canceled), "", false},
		{nil, context.DeadlineExceeded, "", false},
		{nil, fmt.Errorf("%w: lost", ErrOutcomeUnknown), "", false},
	}
	for _, c := range cases {
		if status, _, ok := LateResult(c.out, c.err); status != c.status || ok != c.ok {
			t.Errorf("%s, %v: %q, %v; want %q, %v", c.out, c.err, status, ok, c.status, c.ok)
		}
	}
}

// A call past its deadline records what its child runs had told by then;
// what they tell later, and the late answer, add nothing.
func TestSpentUntilTheDeadlineIsRecorded(t *testing.T) {
	e := newEnvOn(t, "memory")
	e.offer("msg1", "pay")
	entered, unstick := make(chan struct{}), make(chan struct{})
	tool := Tool{Name: "pay", Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`), Timeout: time.Second,
		Run: func(_ context.Context, c ToolCall) (json.RawMessage, error) {
			c.Spent(core.Usage{OutputTokens: 3})
			c.Spent(core.Usage{OutputTokens: 4})
			close(entered)
			<-unstick
			c.Spent(core.Usage{OutputTokens: 100})
			return json.RawMessage(`"paid"`), nil
		}}
	w := e.worker([]Tool{tool}, nil)
	w.Model = modelFunc(func(_ context.Context, r Request) (Response, error) {
		if len(r.Transcript) == 1 {
			return CallTools(Call{ID: "c1", Name: "pay", Args: json.RawMessage(`{}`)}), nil
		}
		return Say("done"), nil
	})
	offered := make(chan struct{}, 1)
	w.LateAnswer = func() { offered <- struct{}{} }
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	recv(t, entered, "the handler")
	e.clk.Add(time.Second)
	if err := recv(t, errc, "the wake"); err != nil {
		t.Fatal(err)
	}
	close(unstick)
	recv(t, offered, "the late answer")
	e.wake(e.worker([]Tool{tool}, nil))
	s := e.fold()
	rs := stepByName(t, s, "pay").Results
	if len(rs) != 2 || rs[0].Status != journal.ToolUnknown || rs[0].Usage.OutputTokens != 7 || !rs[1].Late || rs[1].Usage != (core.Usage{}) {
		t.Fatalf("results %+v, want an unknown with 7 output tokens, then the late answer with none", rs)
	}
}
