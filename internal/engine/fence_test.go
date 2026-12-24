package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// nameOf is the tool name of a step id, "" for a model step.
func (e *env) nameOf(step string) string {
	if ts := e.fold().Steps[step]; ts != nil {
		return ts.Current().Name
	}
	return ""
}

func (e *env) inbox() []journal.InboxRow {
	e.t.Helper()
	in, err := e.store.Inbox(ctx, e.k, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	return in
}

// TestFailedRenewCancelsRunningTools: lookup is running when the lease
// runs out on the local timer before charge's dispatch (the worker paused
// past it).
// The worker cancels lookup's context, dispatches neither charge nor
// email, and offers lookup's answer to the inbox; the next writer applies
// it as lookup's result.
func TestFailedRenewCancelsRunningTools(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	started, canceled := make(chan struct{}), make(chan struct{})
	tools := ScenarioATools(e.world)
	tools[0] = Tool{Name: ToolLookup, Class: journal.ClassSafe, Schema: tools[0].Schema,
		Run: func(ctx context.Context, c ToolCall) (json.RawMessage, error) {
			close(started)
			<-ctx.Done()
			close(canceled)
			return json.RawMessage(`{"partial":true}`), nil
		}}
	hook := func(b Boundary) bool {
		if b.Kind == BToolBefore && e.nameOf(b.Step) == ToolCharge {
			recv(t, started, "lookup's start")
			e.clk.Add(ttl + time.Second)
		}
		return false
	}
	w := e.worker(tools, hook)
	if err := w.Wake(ctx, e.k); !errors.Is(err, journal.ErrFenced) {
		t.Fatalf("want ErrFenced, got %v", err)
	}
	select {
	case <-canceled:
	default:
		t.Fatal("running handler not canceled")
	}
	if l := e.world.Snapshot(); len(l.KeyedCalls) != 0 || sum(l.Never) != 0 {
		t.Fatalf("dispatched after the failed renew: %+v", l)
	}
	want := "turn/start model/intent model/result tool/intent tool/intent tool/intent started/"
	if got := strings.Join(shape(e.read()), " "); got != want {
		t.Fatalf("journal %s, want %s", got, want)
	}
	lookup := stepByName(t, e.fold(), ToolLookup)
	in := e.inbox()
	if len(in) != 1 || in[0].Kind != RowToolResult || in[0].Target != lookup.Step || in[0].Attempt != 1 ||
		in[0].From != lookup.Current().Head.Holder || string(in[0].Payload) != `{"partial":true}` {
		t.Fatalf("inbox %+v", in)
	}

	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	lookup = stepByName(t, s, ToolLookup)
	if res, ok := lookup.Settled(); !ok || res.Status != journal.ToolOK || res.Attempt != 1 || string(res.Payload) != `{"partial":true}` {
		t.Fatalf("lookup %+v", res)
	}
	if len(e.inbox()) != 0 || !e.turn().Ended {
		t.Fatal("late answer not applied or turn not ended")
	}
	if l := e.world.Snapshot(); l.Safe[lookup.Step] != 0 {
		t.Fatalf("lookup re-run although its answer was in the inbox: %+v", l)
	}
}

// TestPauseBeforeDispatchFenced: worker A pauses at its first tool.before;
// the store clock passes the TTL and worker B runs the turn to its end.
// When A resumes, its local lease timer has run out: no handler of A
// starts.
func TestPauseBeforeDispatchFenced(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	var mu sync.Mutex
	var a, b []string // handler starts per worker
	tools := func(log *[]string) []Tool {
		ts := ScenarioATools(e.world)
		for i := range ts {
			run, name := ts[i].Run, ts[i].Name
			ts[i].Run = func(c context.Context, tc ToolCall) (json.RawMessage, error) {
				mu.Lock()
				*log = append(*log, name)
				mu.Unlock()
				return run(c, tc)
			}
		}
		return ts
	}
	var errB error
	paused := false
	hook := func(bd Boundary) bool {
		if bd.Kind == BToolBefore && !paused {
			paused = true
			e.clk.Add(ttl + time.Second)
			errB = e.worker(tools(&b), nil).Wake(ctx, e.k)
		}
		return false
	}
	errA := e.worker(tools(&a), hook).Wake(ctx, e.k)
	if errB != nil {
		t.Fatalf("B: %v", errB)
	}
	if !errors.Is(errA, journal.ErrFenced) {
		t.Fatalf("A: want ErrFenced, got %v", errA)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(a) != 0 {
		t.Fatalf("A started handlers after its lease lapsed: %v", a)
	}
	if len(b) != 2 || !e.turn().Ended { // lookup and charge again; email is unknown
		t.Fatalf("B handlers %v, turn ended %v", b, e.turn().Ended)
	}
	if len(e.inbox()) != 0 {
		t.Fatalf("A offered answers it never had: %+v", e.inbox())
	}
}

// TestPauseBeforeModelCallFenced: a worker paused at model.before past its
// lease does not ask the model.
func TestPauseBeforeModelCallFenced(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	hook := func(b Boundary) bool {
		if b.Kind == BModelBefore {
			e.clk.Add(ttl + time.Second)
		}
		return false
	}
	if err := e.worker(ScenarioATools(e.world), hook).Wake(ctx, e.k); !errors.Is(err, journal.ErrFenced) {
		t.Fatalf("want ErrFenced, got %v", err)
	}
	if n := sum(e.world.Snapshot().ModelCalls); n != 0 {
		t.Fatalf("model asked %d times after the lease lapsed", n)
	}
	if got := strings.Join(shape(e.read()), " "); got != "turn/start model/intent" {
		t.Fatalf("journal %s", got)
	}
}

// skewedClock is a worker clock whose time of day is off from the store's
// by skew; its elapsed time and timers are the store clock's (a timer's
// time is read on the skewed clock).
type skewedClock struct {
	*ManualClock
	skew time.Duration
}

func (c skewedClock) Now() time.Time { return c.ManualClock.Now().Add(c.skew) }

func (c skewedClock) TimerAt(at time.Time) Timer { return c.ManualClock.TimerAt(at.Add(-c.skew)) }

// TestClockSkewEngine (conformance row 8 with the engine): the worker's
// clock reads an hour ahead of or behind the store's. The engine takes
// only elapsed time from it, so lease expiry, renew and the approval
// deadline follow the store's clock.
func TestClockSkewEngine(t *testing.T) {
	for _, skew := range []time.Duration{time.Hour, -time.Hour} {
		t.Run(skew.String(), func(t *testing.T) {
			e := newEnv(t)
			workerNow := skewedClock{e.clk, skew}.Now
			e.offer("msg1", "refund order 7")

			// Renew: half the TTL passes before the model call; the renew
			// that follows sets the store expiry to store now + TTL,
			// whatever the worker clock says.
			var errs []string
			renews, moved := 0, false
			hook := func(b Boundary) bool {
				switch b.Kind {
				case BModelBefore:
					if !moved {
						moved = true
						e.clk.Add(ttl / 2)
					}
				case BRenewAfter:
					renews++
					if st := e.stat(); !st.LeaseUntil.Equal(e.clk.Now().Add(ttl)) {
						errs = append(errs, "lease until "+st.LeaseUntil.String()+", store now "+e.clk.Now().String()+
							", worker now "+workerNow().String())
					}
				}
				return false
			}
			w := e.workerB(hook)
			w.Clock = skewedClock{e.clk, skew}
			e.wakeOK(w) // parks on the email approval
			if len(errs) > 0 || renews != 1 {
				t.Fatalf("renews %d: %v", renews, errs)
			}

			// Approval deadline: from the wait's store-set At, on the store
			// clock. A worker clock an hour ahead would call it passed now.
			email := stepByName(t, e.fold(), ToolEmail)
			due := email.Wait.At.Add(deadline)
			e.clk.Add(due.Sub(e.clk.Now()) - time.Millisecond)
			if skew > 0 && !workerNow().After(due) {
				t.Fatal("test setup: the worker clock should be past the deadline")
			}
			w = e.workerB(nil)
			w.Clock = skewedClock{e.clk, skew}
			e.wakeOK(w)
			if !stepByName(t, e.fold(), ToolEmail).Open() {
				t.Fatal("wait expired before the store deadline")
			}
			e.clk.Add(time.Millisecond)
			if skew < 0 && workerNow().After(due) {
				t.Fatal("test setup: the worker clock should be before the deadline")
			}
			w = e.workerB(nil)
			w.Clock = skewedClock{e.clk, skew}
			e.wakeOK(w)
			if r, ok := stepByName(t, e.fold(), ToolEmail).Settled(); !ok || r.Status != journal.ToolDenied {
				t.Fatalf("wait not expired at the store deadline: %+v", r)
			}

			// Lease expiry: the TTL passing before the model call loses the
			// lease, even when the worker clock's time of day says an hour
			// is left (skew < 0).
			e.offer("msg2", "and order 8")
			expire := func(b Boundary) bool {
				if b.Kind == BModelBefore {
					e.clk.Add(ttl)
				}
				return false
			}
			w = e.workerB(expire)
			w.Clock = skewedClock{e.clk, skew}
			if err := e.wakeBounded(w); !errors.Is(err, ErrLeaseLost) {
				t.Fatalf("want ErrLeaseLost at the TTL, got %v (worker now %v)", err, workerNow())
			}
		})
	}
}
