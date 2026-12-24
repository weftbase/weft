package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// Lease discipline (lease during long calls, decision 8): a local
// monotonic timer from each Claim or Renew send, the lease lost at
// ttl·(1−LeaseEpsilon), a background renew once half the TTL is gone, no
// Renew per call; and the fixed tool deadline. The env's ManualClock is
// both the store's clock and the worker's: one Add moves both.

// leaseStore counts Renew calls, reports each that succeeded on renewed
// (the store's now), can refuse them, and can delay Claim's reply.
type leaseStore struct {
	journal.Store
	clk        *ManualClock
	claimReply time.Duration // the Claim reply arrives this long after the store answered
	renewErr   error         // returned instead of renewing, when set
	renewBlock bool          // Renew blocks until its context ends
	renewReply time.Duration // a Renew reply arrives this long after the store answered
	renewed    chan time.Time
	entered    chan struct{} // a Renew was sent

	mu     sync.Mutex
	renews int
}

func newLeaseStore(e *env) *leaseStore {
	return &leaseStore{Store: e.store, clk: e.clk, renewed: make(chan time.Time, 16), entered: make(chan struct{}, 16)}
}

func (s *leaseStore) Claim(cx context.Context, k journal.SessionKey, holder string, ttl time.Duration, rr journal.ReaderRange) (journal.Lease, error) {
	l, err := s.Store.Claim(cx, k, holder, ttl, rr)
	s.clk.Add(s.claimReply)
	return l, err
}

func (s *leaseStore) Renew(cx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	s.mu.Lock()
	s.renews++
	s.mu.Unlock()
	s.entered <- struct{}{}
	if s.renewBlock {
		<-cx.Done()
		return time.Time{}, time.Time{}, cx.Err()
	}
	if s.renewErr != nil {
		return time.Time{}, time.Time{}, s.renewErr
	}
	now, until, err := s.Store.Renew(cx, k, token, ttl)
	if err == nil {
		s.clk.Add(s.renewReply)
		s.renewed <- now
	}
	return now, until, err
}

func (s *leaseStore) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.renews
}

// testWait bounds every wait of these tests: a broken lease timer fails
// a test instead of hanging it. It is never part of an assertion's timing.
// It stays far above the slowest wake a passing test makes under -race.
const testWait = time.Minute

// recv waits for c on the test goroutine, failing the test after testWait.
func recv[T any](t *testing.T, c <-chan T, what string) T {
	t.Helper()
	v, err := recvErr(c, what)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// recvErr waits for c, with an error after testWait: for goroutines other
// than the test's (a model call), which return it.
func recvErr[T any](c <-chan T, what string) (T, error) {
	select {
	case v := <-c:
		return v, nil
	case <-time.After(testWait):
		var zero T
		return zero, errors.New("timed out waiting for " + what)
	}
}

// wakeBounded runs w's wake, failing the test after testWait instead of
// hanging.
func (e *env) wakeBounded(w Worker) error {
	e.t.Helper()
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	return recv(e.t, errc, "the wake")
}

// wakeOK is wakeBounded that fails the test on an error.
func (e *env) wakeOK(w Worker) {
	e.t.Helper()
	if err := e.wakeBounded(w); err != nil {
		e.t.Fatal(err)
	}
}

// modelFunc is a Model from a function.
type modelFunc func(ctx context.Context, req Request) (Response, error)

func (f modelFunc) Respond(ctx context.Context, req Request) (Response, error) {
	return f(ctx, req)
}

// firstCallSlow wraps m: fn runs inside the first model call, before m
// answers it.
func firstCallSlow(m Model, fn func(ctx context.Context) error) Model {
	var once sync.Once
	return modelFunc(func(cx context.Context, req Request) (Response, error) {
		var err error
		once.Do(func() { err = fn(cx) })
		if err != nil {
			return Response{}, err
		}
		return m.Respond(cx, req)
	})
}

// Livelock: the first model call takes two TTLs. The background renew
// keeps the lease while it runs, so its answer is appended and the turn
// ends in one wake, with no re-ask. Before decision 8 the append after the
// call was fenced, the answer handed nowhere, and every wake asked again.
func TestLongModelCallKeepsLease(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	w.Model = firstCallSlow(w.Model, func(context.Context) error {
		for range 4 {
			e.clk.Add(ttl/2 + time.Millisecond)
			if _, err := recvErr(ls.renewed, "a renew"); err != nil {
				return err
			}
		}
		return nil
	})
	e.wakeOK(w)
	if !e.turn().Ended {
		t.Fatal("turn not ended after a model call longer than the TTL")
	}
	if n := sum(e.world.Snapshot().ModelCalls); n != 2 {
		t.Fatalf("model asked %d times, want 2 (no re-ask)", n)
	}
	if n := ls.count(); n != 4 {
		t.Fatalf("%d renews during 2 TTLs, want 4 (one per half TTL)", n)
	}
	e.wellFormed()
}

// No Renew per call: a scenario A wake that never runs past half its TTL
// renews not once (the spike renewed before each of its 5 calls). Each
// intent's ttl_ms is its tool's fixed deadline: DefaultToolTimeout when
// the tool declares none.
func TestNoRenewPerCall(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	e.wakeOK(w)
	if !e.turn().Ended {
		t.Fatal("turn not ended")
	}
	if n := ls.count(); n != 0 {
		t.Fatalf("%d renews in a wake shorter than half its TTL, want 0", n)
	}
	for _, ts := range e.fold().Steps {
		if got := ts.Current().Head.TTLMs; got != DefaultToolTimeout.Milliseconds() {
			t.Fatalf("%s ttl_ms %d, want %d", ts.Current().Name, got, DefaultToolTimeout.Milliseconds())
		}
	}
}

// The lease is lost at ttl·(1−LeaseEpsilon) after the Claim was sent,
// even while the store would still accept it. A model call during which
// the clock jumps to just before that point is renewed and goes on; one
// that jumps to it self-fences: the model call is canceled, nothing more
// is written, and the lease is not released (recovery waits a TTL).
func TestLeaseLostAtEpsilon(t *testing.T) {
	lostAt := time.Duration(float64(ttl) * (1 - LeaseEpsilon))
	t.Run("just before", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		ls := newLeaseStore(e)
		w := e.worker(ScenarioATools(e.world), nil)
		w.Store = ls
		w.Model = firstCallSlow(w.Model, func(context.Context) error {
			e.clk.Add(lostAt - time.Millisecond)
			_, err := recvErr(ls.renewed, "a renew")
			return err
		})
		e.wakeOK(w)
		if !e.turn().Ended || ls.count() != 1 {
			t.Fatalf("turn ended %v, renews %d", e.turn().Ended, ls.count())
		}
	})
	t.Run("at", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		ls := newLeaseStore(e)
		w := e.worker(ScenarioATools(e.world), nil)
		w.Store = ls
		canceled := false
		w.Model = firstCallSlow(w.Model, func(cx context.Context) error {
			e.clk.Add(lostAt)
			if _, err := recvErr(cx.Done(), "the model call's cancel"); err != nil {
				return err
			}
			canceled = true
			return cx.Err()
		})
		err := e.wakeBounded(w)
		if !errors.Is(err, ErrLeaseLost) || !errors.Is(err, journal.ErrFenced) {
			t.Fatalf("want ErrLeaseLost (an ErrFenced), got %v", err)
		}
		if !canceled {
			t.Fatal("the model call was not canceled")
		}
		if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent" {
			t.Fatalf("journal %s, want turn/start model/intent", got)
		}
		if st := e.stat(); st.Holder != "w1" || ls.count() != 0 {
			t.Fatalf("stat %+v renews %d: want no release and no renew", st, ls.count())
		}
	})
}

// The timer starts when Claim is sent, not when its reply arrives: a
// reply 10 s late leaves 5 s to the renew, not 15 s.
func TestLeaseTimerFromSend(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	ls.claimReply = 10 * time.Second
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	var at time.Time
	w.Model = firstCallSlow(w.Model, func(context.Context) error {
		e.clk.Add(5 * time.Second)
		var err error
		at, err = recvErr(ls.renewed, "the renew")
		return err
	})
	e.wakeOK(w)
	if want := et0.Add(ttl / 2); !at.Equal(want) {
		t.Fatalf("renewed at %v, want %v (half the TTL after the Claim send)", at, want)
	}
}

// A failed background renew while tools run self-fences: every running
// handler's context is canceled, nothing more is written, and each
// answer is handed off.
func TestFailedBackgroundRenewCancelsTools(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	ls.renewErr = journal.Errorf(journal.ErrFenced, "injected")
	gates := map[string]*Gate{}
	for _, n := range []string{ToolLookup, ToolCharge, ToolEmail} {
		gates[n] = e.world.Block(n)
	}
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	for name, g := range gates {
		recv(t, g.Entered, name+"'s start")
	}
	e.clk.Add(ttl / 2)
	if err := recv(t, errc, "the wake"); !errors.Is(err, journal.ErrFenced) {
		t.Fatalf("want ErrFenced, got %v", err)
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent model/result tool/intent tool/intent tool/intent started/" {
		t.Fatalf("journal %s", got)
	}
	if in := e.inbox(); len(in) != 3 {
		t.Fatalf("handed off %d answers, want 3: %+v", len(in), in)
	}
}

// The fixed tool deadline (decision 8): a call runs under its tool's
// Timeout, frozen as its intent's ttl_ms and counted from the intent's
// send. Past it the handler's context is canceled and the call is
// recorded by its frozen class: Safe `error`, Keyed and Never `unknown`.
func TestToolDeadline(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	const d = 2 * time.Second
	tools := ScenarioATools(e.world)
	gates := map[string]*Gate{}
	for i := range tools {
		tools[i].Timeout = d
		gates[tools[i].Name] = e.world.Block(tools[i].Name)
	}
	w := e.worker(tools, nil)
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	for name, g := range gates {
		recv(t, g.Entered, name+"'s start")
	}
	e.clk.Add(d)
	if err := recv(t, errc, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	for name, want := range map[string]string{ToolLookup: journal.ToolError, ToolCharge: journal.ToolUnknown, ToolEmail: journal.ToolUnknown} {
		ts := stepByName(t, s, name)
		if got := settledStatus(t, s, name); got != want {
			t.Errorf("%s %s, want %s", name, got, want)
		}
		if ts.Current().Head.TTLMs != d.Milliseconds() {
			t.Errorf("%s ttl_ms %d, want %d", name, ts.Current().Head.TTLMs, d.Milliseconds())
		}
	}
	if !s.Turn().Ended {
		t.Fatal("turn not ended")
	}
	e.wellFormed()
}

// A declared timeout under a millisecond is frozen rounded up, never
// as ttl_ms 0, and its instant handlers answer `ok`.
func TestSubMillisecondToolTimeout(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tools := ScenarioATools(e.world)
	for i := range tools {
		tools[i].Timeout = 500 * time.Microsecond
	}
	e.wakeOK(e.worker(tools, nil))
	s := e.fold()
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		if got := settledStatus(t, s, name); got != journal.ToolOK {
			t.Errorf("%s %s, want ok", name, got)
		}
		if ms := stepByName(t, s, name).Current().Head.TTLMs; ms != 1 {
			t.Errorf("%s ttl_ms %d, want 1", name, ms)
		}
	}
}

// A background Renew that hangs is cut off at the lost point: its
// context is canceled by the local timer at ttl·(1−LeaseEpsilon), the
// wake self-fences (the model call is canceled), writes nothing more and
// does not release.
func TestHungRenewLosesLeaseAtLostPoint(t *testing.T) {
	lostAt := time.Duration(float64(ttl) * (1 - LeaseEpsilon))
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	ls.renewBlock = true
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	canceled := make(chan struct{})
	w.Model = firstCallSlow(w.Model, func(cx context.Context) error {
		e.clk.Add(ttl / 2)
		if _, err := recvErr(ls.entered, "the renew"); err != nil {
			return err
		}
		e.clk.Add(lostAt - ttl/2)
		if _, err := recvErr(cx.Done(), "the model call's cancel"); err != nil {
			return err
		}
		close(canceled)
		return cx.Err()
	})
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	if err := recv(t, errc, "the wake"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("want ErrLeaseLost, got %v", err)
	}
	recv(t, canceled, "the model call's cancel")
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent" {
		t.Fatalf("journal %s, want turn/start model/intent", got)
	}
	if st := e.stat(); st.Holder != "w1" {
		t.Fatalf("stat %+v: want no release", st)
	}
}

// The timer restarts at each Renew SEND, not its reply. Each renew
// reply comes 10 s late; the second renew is due half a TTL after the
// first was sent (store time 30 s), not after its reply arrived (40 s).
func TestLeaseTimerFromRenewSend(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	ls.renewReply = 10 * time.Second
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	var at []time.Time
	w.Model = firstCallSlow(w.Model, func(context.Context) error {
		for _, d := range []time.Duration{ttl / 2, 5 * time.Second} { // to 15 s; the reply moves it to 25 s; then to 30 s
			e.clk.Add(d)
			a, err := recvErr(ls.renewed, "a renew")
			if err != nil {
				return err
			}
			at = append(at, a)
		}
		return nil
	})
	e.wakeOK(w)
	if want := []time.Time{et0.Add(ttl / 2), et0.Add(ttl)}; len(at) != 2 || !at[0].Equal(want[0]) || !at[1].Equal(want[1]) {
		t.Fatalf("renewed at %v, want %v", at, want)
	}
}

// A renew that fails with an ordinary store error (not a fencing
// one) loses the lease all the same: the wake self-fences, writes nothing
// more and does not release, so no worker claims before the store TTL
// runs out; the next claim after it finishes the turn.
func TestRenewErrorLosesLease(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	ls := newLeaseStore(e)
	hiccup := errors.New("network hiccup")
	ls.renewErr = hiccup
	w := e.worker(ScenarioATools(e.world), nil)
	w.Store = ls
	w.Model = firstCallSlow(w.Model, func(cx context.Context) error {
		e.clk.Add(ttl / 2)
		_, err := recvErr(cx.Done(), "the model call's cancel")
		if err != nil {
			return err
		}
		return cx.Err()
	})
	if err := e.wakeBounded(w); !errors.Is(err, hiccup) {
		t.Fatalf("want the renew's error, got %v", err)
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent" {
		t.Fatalf("journal %s, want turn/start model/intent", got)
	}
	if st := e.stat(); st.Holder != "w1" || !st.LeaseUntil.Equal(et0.Add(ttl)) {
		t.Fatalf("stat %+v: want the lease left to run out at the claim's TTL", st)
	}
	if err := e.wakeBounded(e.worker(ScenarioATools(e.world), nil)); !errors.Is(err, ErrClaimLost) { // before the TTL: the claim is refused
		t.Fatalf("a wake before the TTL: %v, want ErrClaimLost", err)
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent" {
		t.Fatalf("a worker wrote before the TTL ran out: %s", got)
	}
	e.clk.Add(ttl / 2)
	e.wakeOK(e.worker(ScenarioATools(e.world), nil))
	if !e.turn().Ended {
		t.Fatal("turn not ended after the TTL")
	}
}

// hangStore hangs, once armed, every Append that holds a tool result, or
// every Inbox read, until its context ends (SQLite busy, a Postgres lock);
// entered signals that a call hangs.
type hangStore struct {
	journal.Store
	appends atomic.Bool // hang Appends holding a tool result
	inbox   atomic.Bool // hang Inbox reads
	entered chan struct{}
}

func (s *hangStore) hang(cx context.Context) error {
	s.entered <- struct{}{}
	<-cx.Done()
	return cx.Err()
}

func (s *hangStore) Append(cx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if s.appends.Load() {
		for _, r := range b.Records {
			if r.Kind == journal.KindTool && r.Phase == journal.PhaseResult {
				return nil, time.Time{}, s.hang(cx)
			}
		}
	}
	return s.Store.Append(cx, k, c, b)
}

func (s *hangStore) Inbox(cx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	if s.inbox.Load() {
		return nil, s.hang(cx)
	}
	return s.Store.Inbox(cx, k, limit)
}

// blocker is a tool handler that signals its start, then answers once
// released, or records that its context was canceled.
type blocker struct {
	started, release, canceled chan struct{}
}

func newBlocker() *blocker {
	return &blocker{started: make(chan struct{}), release: make(chan struct{}), canceled: make(chan struct{})}
}

// block makes t's handler b's.
func (b *blocker) block(t *Tool) {
	t.Run = func(cx context.Context, _ ToolCall) (json.RawMessage, error) {
		close(b.started)
		select {
		case <-b.release:
			return json.RawMessage(`{"ok":true}`), nil
		case <-cx.Done():
			close(b.canceled)
			return nil, cx.Err()
		}
	}
}

// An Append that hangs while handlers run is cut off at the lost
// point by the wake's watchdog: the handlers' contexts are canceled, the
// wake returns ErrLeaseLost and nothing more is written.
func TestHungAppendLosesLeaseAtLostPoint(t *testing.T) {
	lostAt := time.Duration(float64(ttl) * (1 - LeaseEpsilon))
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tools := ScenarioATools(e.world)
	charge, email := newBlocker(), newBlocker()
	charge.block(&tools[1])
	email.block(&tools[2])
	hs := &hangStore{Store: e.store, entered: make(chan struct{}, 4)}
	hs.appends.Store(true)
	w := e.worker(tools, nil)
	w.Store = hs
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	recv(t, charge.started, "charge's start")
	recv(t, email.started, "email's start")
	recv(t, hs.entered, "the hung append of lookup's result")
	e.clk.Add(lostAt)
	if err := recv(t, errc, "the wake"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("want ErrLeaseLost, got %v", err)
	}
	recv(t, charge.canceled, "charge's cancel")
	recv(t, email.canceled, "email's cancel")
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent model/result tool/intent tool/intent tool/intent started/" {
		t.Fatalf("journal %s", got)
	}
}

// An Inbox read that hangs while a handler runs is cut off at the
// lost point the same way. Lookup answers once the email wait has
// expired; recording it marks the inbox stale before the expiry, and that
// read hangs while charge runs.
func TestHungInboxLosesLeaseAtLostPoint(t *testing.T) {
	lostAt := time.Duration(float64(ttl) * (1 - LeaseEpsilon))
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tools := ScenarioBTools(e.world)
	lookup, charge := newBlocker(), newBlocker()
	lookup.block(&tools[0])
	charge.block(&tools[1])
	hs := &hangStore{Store: e.store, entered: make(chan struct{}, 4)}
	w := e.worker(tools, nil)
	w.Store, w.Model, w.RequestExpiry = hs, ScriptedModel{World: e.world, Script: ScenarioB}, time.Second
	errc := make(chan error, 1)
	go func() { errc <- w.Wake(ctx, e.k) }()
	recv(t, lookup.started, "lookup's start")
	recv(t, charge.started, "charge's start")
	hs.inbox.Store(true)
	e.clk.Add(2 * time.Second)
	close(lookup.release)
	recv(t, hs.entered, "the hung inbox read")
	e.clk.Add(lostAt - 2*time.Second)
	if err := recv(t, errc, "the wake"); !errors.Is(err, ErrLeaseLost) {
		t.Fatalf("want ErrLeaseLost, got %v", err)
	}
	recv(t, charge.canceled, "charge's cancel")
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent model/result tool/intent tool/intent wait/ started/ tool/result" {
		t.Fatalf("journal %s", got)
	}
}

// A host that cancels its context is not a lost lease: the wake's
// next lease check returns context.Canceled, not ErrLeaseLost (an
// ErrFenced), as await does.
func TestHostCancelIsNotFenced(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	hctx, cancel := context.WithCancel(ctx)
	defer cancel()
	w := e.worker(ScenarioATools(e.world), func(b Boundary) bool {
		if b.Kind == BModelBefore {
			cancel()
		}
		return false
	})
	err := w.Wake(hctx, e.k)
	if !errors.Is(err, context.Canceled) || errors.Is(err, journal.ErrFenced) {
		t.Fatalf("Wake() = %v, want context.Canceled and not ErrFenced", err)
	}
	if n := sum(e.world.Snapshot().ModelCalls); n != 0 {
		t.Fatalf("%d model calls", n)
	}
}
