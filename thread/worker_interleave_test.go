package thread_test

import (
	"context"
	"fmt"
	"iter"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// heldModel asks for a refund after a user message and answers "done"
// after anything else. Each call waits for a token (release), for free
// to close, or for its context to end.
type heldModel struct {
	tokens chan struct{}
	free   chan struct{}
	n      atomic.Int64
}

func (m *heldModel) Info() core.ModelInfo { return core.InfoOf(wefttest.Script()) }

func (m *heldModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	select {
	case <-m.tokens:
	case <-m.free:
	case <-ctx.Done():
		return func(yield func(core.ModelEvent, error) bool) { yield(nil, ctx.Err()) }
	}
	turn := wefttest.Say("done")
	if n := len(req.Messages); n > 0 && req.Messages[n-1].Role == core.RoleUser {
		turn = wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: fmt.Sprintf("c%d", m.n.Add(1))})
	}
	return wefttest.Script(turn).Stream(ctx, req)
}

// release lets one waiting or later call through.
func (m *heldModel) release() {
	select {
	case m.tokens <- struct{}{}:
	default:
	}
}

// effects counts a tool's runs by session and call.
type effects struct {
	mu  sync.Mutex
	ran map[string]int
}

func (e *effects) add(ctx context.Context) {
	c, _ := core.CallFromContext(ctx)
	k := thread.SessionFromContext(ctx).Key().String() + "/" + c.CallID
	e.mu.Lock()
	e.ran[k]++
	e.mu.Unlock()
}

// Seeded random interleavings of a Worker's Run: sends, steers, cancels
// and decisions offered through either of two Storages, sweeps, clock
// moves, model calls let through one at a time, and one Run stopped (its
// wakes cut off at once) and started again while a second Worker runs
// throughout. Once everything is let through, every turn has ended, no
// refund ran twice, no call is in a transcript twice, neither Run holds
// a key, and no goroutine of either is left once they return. A failure
// names its seed.
func TestWorkerInterleavings(t *testing.T) {
	for seed := range uint64(200) {
		t.Run(fmt.Sprintf("seed=%d", seed), func(t *testing.T) { interleave(t, seed) })
		if t.Failed() {
			t.Fatalf("seed %d failed", seed)
		}
	}
}

func interleave(t *testing.T, seed uint64) {
	ctx := context.Background()
	rng := rand.New(rand.NewPCG(seed, 0))
	clock := newFakeClock()
	js := memstore.New(clock.Now)
	opts := []thread.StorageOption{thread.WithClock(clock), thread.LeaseTTL(time.Hour)}
	a, b := over(t, js, opts...), over(t, js, opts...)
	model := &heldModel{tokens: make(chan struct{}, 64), free: make(chan struct{})}
	ran := &effects{ran: map[string]int{}}
	refund := core.Tool("refund", "refunds", func(ctx context.Context, _ struct{}) (string, error) {
		ran.add(ctx)
		return "refunded", nil
	}, core.RequireApproval())
	def := mustDefine(t, core.New(model, refund, core.Name("support")), thread.ApprovalExpiry(time.Minute))
	wa, wb := mustWorker(t, a, def), mustWorker(t, b, def)
	runA, stopA := context.WithCancel(ctx)
	waitA := thread.RunWorker(runA, wa, thread.ShutdownGrace(0))
	runB, stopB := context.WithCancel(ctx)
	waitB := thread.RunWorker(runB, wb)
	t.Cleanup(func() { stopA(); stopB() })
	aRuns := true

	var keys []thread.SessionKey
	for range 3 {
		s := a.Session(thread.SessionKey{ID: thread.NewSessionID()})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		keys = append(keys, s.Key())
	}
	type sent struct {
		key thread.SessionKey
		id  string
	}
	var turns []sent
	storage := func() *thread.Storage {
		if rng.IntN(2) == 0 {
			return a
		}
		return b
	}
	session := func() *thread.Session { return storage().Session(keys[rng.IntN(len(keys))]) }
	pick := func() (*thread.Turn, bool) {
		if len(turns) == 0 {
			return nil, false
		}
		tr := turns[rng.IntN(len(turns))]
		return storage().Session(tr.key).Turn(tr.id), true
	}
	decideAll := func(s *thread.Session) {
		reqs, err := s.ToolApprovals(ctx)
		if err != nil {
			return
		}
		for _, r := range reqs {
			_, _ = decideAll(ctx, s, approveCall(r.Call.ID).Bind(r))
		}
	}
	sweep := func(w *thread.Worker) {
		if err := thread.SweepWorker(ctx, w); err != nil {
			t.Fatalf("seed %d: sweep: %v", seed, err)
		}
	}

	for range 25 {
		switch op := rng.IntN(9); op {
		case 0, 1:
			s := session()
			turn, err := s.Send(ctx, core.User("refund it"))
			if err != nil {
				t.Fatalf("seed %d: send: %v", seed, err)
			}
			turns = append(turns, sent{s.Key(), turn.ID()})
		case 2:
			if turn, ok := pick(); ok {
				_ = turn.Cancel(ctx)
			}
		case 3:
			if turn, ok := pick(); ok {
				_ = turn.Steer(ctx, core.User("and quickly"))
			}
		case 4:
			decideAll(session())
		case 5:
			if aRuns {
				sweep(wa)
			}
			sweep(wb)
		case 6:
			clock.Advance(time.Duration(1+rng.IntN(70)) * time.Second)
		case 7:
			model.release()
		case 8:
			if aRuns {
				stopA()
				if err := waitA(); err != nil {
					t.Fatalf("seed %d: run a: %v", seed, err)
				}
			} else {
				runA, stopA = context.WithCancel(ctx)
				waitA = thread.RunWorker(runA, wa, thread.ShutdownGrace(0))
			}
			aRuns = !aRuns
		}
	}

	close(model.free)
	if !aRuns {
		runA, stopA = context.WithCancel(ctx)
		waitA = thread.RunWorker(runA, wa, thread.ShutdownGrace(0))
	}
	settled := func() bool {
		for _, tr := range turns {
			st, err := a.Session(tr.key).Turn(tr.id).State(ctx)
			if err != nil || !st.Final() {
				return false
			}
		}
		return true
	}
	for round := 0; ; round++ {
		for _, k := range keys {
			decideAll(a.Session(k))
		}
		for _, w := range []*thread.Worker{wa, wb} {
			sweep(w)
			if err := thread.WorkerQuiet(ctx, w); err != nil {
				t.Fatal(err)
			}
		}
		if settled() {
			break
		}
		if round == 20 {
			var open []string
			for _, tr := range turns {
				st, err := a.Session(tr.key).Turn(tr.id).State(ctx)
				status, _ := a.Session(tr.key).Status(ctx)
				stat, _ := js.Stat(ctx, tr.key)
				open = append(open, fmt.Sprintf("%s %v %v %+v %+v", tr.id, st, err, status, stat))
			}
			t.Fatalf("seed %d: turns still open after %d rounds: %v", seed, round, open)
		}
		clock.Advance(2 * time.Minute)
	}
	for _, w := range []*thread.Worker{wa, wb} {
		sweep(w)
		if err := thread.WorkerQuiet(ctx, w); err != nil {
			t.Fatal(err)
		}
		if quiet, state := thread.WorkerKeys(w); quiet != 0 || state != 0 {
			t.Fatalf("seed %d: a quiet Run holds %d quiet and %d queued keys, want none", seed, quiet, state)
		}
	}
	for k, n := range ran.ran {
		if n != 1 {
			t.Fatalf("seed %d: refund %s ran %d times", seed, k, n)
		}
	}
	for _, k := range keys {
		calls, results := map[string]int{}, map[string]int{}
		for _, m := range messagesOf(a.Session(k)) {
			for _, p := range m.Content {
				switch p := p.(type) {
				case core.ToolCallPart:
					calls[p.ID]++
				case core.ToolResultPart:
					results[p.CallID]++
				}
			}
		}
		for id, n := range calls {
			if n != 1 || results[id] > 1 {
				t.Fatalf("seed %d: session %s holds call %s %d times with %d results", seed, k.String(), id, n, results[id])
			}
		}
	}
	stopA()
	stopB()
	for _, wait := range []func() error{waitA, waitB} {
		if err := wait(); err != nil {
			t.Fatal(err)
		}
	}
	if n := workerGoroutines(); n != 0 {
		t.Fatalf("seed %d: %d goroutines of the Workers after their Runs returned", seed, n)
	}
}
