package thread_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
	"github.com/weftbase/weft/wefttest"
)

// stopRig is a session of one turn whose model asks for calls c1..cN of
// the tool "slow". A handler tells its call on started and returns when
// release is closed. back is the Worker's Storage, front another one over
// the same store, as another process has it.
type stopRig struct {
	js                journal.Store
	clock             *threadtest.Clock
	back, front       *thread.Storage
	w                 *thread.Worker
	def               *thread.Definition
	k                 thread.SessionKey
	turn              *thread.Turn
	started           chan string
	release           chan struct{}
	running, startedN atomic.Int32
}

func newStopRig(t *testing.T, js journal.Store, clock *threadtest.Clock, calls int, topts []core.ToolOption, aopts ...core.Option) *stopRig {
	t.Helper()
	ctx := t.Context()
	r := &stopRig{js: js, clock: clock, k: thread.SessionKey{ID: "stop"}, started: make(chan string, calls), release: make(chan struct{})}
	r.back = over(t, js, thread.WithClock(clock))
	r.front = over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
	slow := core.Tool("slow", "Take a while.", func(ctx context.Context, _ struct{}) (string, error) {
		r.running.Add(1)
		defer r.running.Add(-1)
		r.startedN.Add(1)
		c, _ := core.CallFromContext(ctx)
		r.started <- c.CallID
		<-r.release
		return "done", nil
	}, append([]core.ToolOption{core.NoApproval()}, topts...)...)
	step := make([]wefttest.Call, calls)
	for i := range step {
		step[i] = wefttest.Call{Name: "slow", ID: fmt.Sprintf("c%d", i+1), Args: `{}`}
	}
	def := mustDefine(t, core.New(wefttest.Script(wefttest.ToolCalls(step...), wefttest.Say("next")),
		append([]core.Option{core.Name("stopped"), slow}, aopts...)...))
	r.w = mustWorker(t, r.back, def)
	if _, err := r.back.Session(r.k).Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	turn, err := r.back.Session(r.k).Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	r.turn = turn
	return r
}

// wake runs one wake; the channel gives its error.
func (r *stopRig) wake(ctx context.Context) <-chan error {
	woke := make(chan error, 1)
	go func() {
		_, err := r.w.Wake(ctx, r.k)
		woke <- err
	}()
	return woke
}

// A stop stored while a call runs starts none of the calls held back
// behind it (Sequential, or more calls than Parallelism): the running
// ones finish and are recorded, the others end canceled unrun. It is so
// for a cancel and for a message that interrupts the turn, given through
// the Worker's own Storage (which tells the wake at once) and through
// another one (which the wake reads at its next plan), before and after a
// lease renewal.
func TestNoCallStartsAfterAStop(t *testing.T) {
	cancel := func(ctx context.Context, s *thread.Session, turn string) error { return s.Turn(turn).Cancel(ctx) }
	busy := func(o thread.SendOption) func(context.Context, *thread.Session, string) error {
		return func(ctx context.Context, s *thread.Session, _ string) error {
			_, err := s.Send(ctx, core.User("stop"), o)
			return err
		}
	}
	type stop struct {
		name         string
		other, renew bool
		row          string
		do           func(context.Context, *thread.Session, string) error
	}
	stops := []stop{
		{"cancel", false, false, journal.OfferCancel, cancel},
		{"cancel from another storage", true, false, journal.OfferCancel, cancel},
		{"cancel from another storage, a renewal later", true, true, journal.OfferCancel, cancel},
		{"interrupt", false, false, journal.OfferMessage, busy(thread.BusyInterrupt)},
		{"interrupt from another storage", true, false, journal.OfferMessage, busy(thread.BusyInterrupt)},
		{"rollback", false, false, journal.OfferMessage, busy(thread.BusyRollback)},
	}
	for _, shape := range []struct {
		name       string
		calls, ran int
		topts      []core.ToolOption
		aopts      []core.Option
	}{
		{"Sequential", 3, 1, []core.ToolOption{core.Sequential()}, nil},
		{"Parallelism(1)", 3, 1, nil, []core.Option{core.Parallelism(1)}},
		{"Parallelism(2)", 5, 2, nil, []core.Option{core.Parallelism(2)}},
	} {
		for _, stop := range stops {
			t.Run(shape.name+"/"+stop.name, func(t *testing.T) {
				eachJournal(t, func(t *testing.T, open openJournal) {
					ctx := t.Context()
					clock := newFakeClock()
					r := newStopRig(t, open(t, clock.Now), clock, shape.calls, shape.topts, shape.aopts...)
					woke := r.wake(ctx)
					for range shape.ran {
						<-r.started
					}
					via := r.back
					if stop.other {
						via = r.front
					}
					if err := stop.do(ctx, via.Session(r.k), r.turn.ID()); err != nil {
						t.Fatal(err)
					}
					if stop.renew {
						at := clock.Now().Add(thread.DefaultLeaseTTL / 2)
						waitTimer(t, clock, at)
						clock.Advance(thread.DefaultLeaseTTL/2 + time.Second)
						waitTimer(t, clock, clock.Now().Add(thread.DefaultLeaseTTL/2))
					}
					rows, err := r.js.Inbox(ctx, r.k, 0)
					if err != nil || len(rows) != 1 || rows[0].Kind != stop.row || int(r.running.Load()) != shape.ran {
						t.Fatalf("with the stop stored the inbox is %+v (%v) and %d calls run; want one %s row and %d", rows, err, r.running.Load(), stop.row, shape.ran)
					}
					close(r.release)
					if err := <-woke; err != nil {
						t.Fatalf("Wake = %v", err)
					}
					if _, err := r.turn.Wait(ctx); !errors.Is(err, thread.ErrCanceled) {
						t.Fatalf("Wait = %v, want ErrCanceled", err)
					}
					if n := int(r.startedN.Load()); n != shape.ran {
						t.Fatalf("%d calls started, want %d: a call held back started after the stop", n, shape.ran)
					}
					res := results(t, r.back.Session(r.k))
					for i := range shape.calls {
						id, want := fmt.Sprintf("c%d", i+1), journal.ToolOK
						if i >= shape.ran {
							want = journal.ToolCanceled
						}
						if got := res[id]; len(got) != 1 || got[0].Status != want {
							t.Fatalf("%s = %+v, want one %s result", id, got, want)
						}
					}
				})
			})
		}
	}
}

// A subagent call held back by MaxSubagents gets no child after a stop:
// the slot it waited for is free, the cancel is stored, and an ordinary
// call of the same step still runs.
func TestNoChildStartsAfterAStop(t *testing.T) {
	for _, other := range []bool{false, true} {
		t.Run(fmt.Sprintf("other=%v", other), func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				clock := newFakeClock()
				js := open(t, clock.Now)
				var running atomic.Bool
				started, release := make(chan struct{}, 1), make(chan struct{})
				slow := core.Tool("slow", "Take a while.", func(context.Context, struct{}) (string, error) {
					running.Store(true)
					defer running.Store(false)
					started <- struct{}{}
					<-release
					return "done", nil
				}, core.NoApproval())
				parent := core.New(wefttest.Script(wefttest.ToolCalls(
					wefttest.Call{ID: "c1", Name: "slow", Args: `{}`},
					wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
					wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`}), wefttest.Say("never")), slow)
				child := mustDefineAs(t, "researcher", core.New(wefttest.Script(wefttest.Say("found"), wefttest.Say("found")), core.Name("researcher")))
				r := newSubagentRig(t, js, clock, parent, child, nil, []thread.DefineOption{thread.MaxSubagents(1)})
				turn, err := r.s.Send(r.ctx, core.User("go"))
				if err != nil {
					t.Fatal(err)
				}
				<-started
				kinds := func() (out []string) {
					rows, err := js.Inbox(r.ctx, r.s.Key(), 0)
					if err != nil {
						t.Fatal(err)
					}
					for _, row := range rows {
						out = append(out, row.Kind)
					}
					return out
				}
				for deadline := time.Now().Add(time.Minute); !slices.Contains(kinds(), engine.RowToolResult); time.Sleep(time.Millisecond) {
					if time.Now().After(deadline) {
						t.Fatal("the first child did not answer")
					}
				}
				st := r.st
				if other {
					st = over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
				}
				if err := st.Session(r.s.Key()).Turn(turn.ID()).Cancel(r.ctx); err != nil {
					t.Fatal(err)
				}
				if got := kinds(); !running.Load() || !slices.Contains(got, journal.OfferCancel) {
					t.Fatalf("with the cancel stored the inbox is %v, the call running: %v", got, running.Load())
				}
				close(release)
				threadtest.WaitIdle(t, r.worker)
				cs := mustChildren(t, r.ctx, r.s)
				if len(cs) != 2 || cs[1].CallID != "h2" {
					t.Fatalf("children = %+v", cs)
				}
				if _, err := r.st.Session(cs[1].Key).Info(r.ctx); !errors.Is(err, thread.ErrNotFound) {
					t.Fatalf("the held back call's child: %v, want it never created", err)
				}
				if res := results(t, r.s)["c1"]; len(res) != 1 || res[0].Status != journal.ToolOK || cs[0].State != thread.TurnAnswered || cs[1].State != thread.TurnCanceled {
					t.Fatalf("the ordinary call = %+v, the children %+v", res, cs)
				}
			})
		})
	}
}

// What looking for a stop costs: one inbox read before each start of a
// call that was held back, none for calls that start together with their
// intents. The wake's seven other reads are those of its messages, its two
// answers and its turn's end.
func TestInboxReadsPerRound(t *testing.T) {
	for _, c := range []struct {
		name  string
		topts []core.ToolOption
		aopts []core.Option
		want  int
	}{
		{"ten in a row", []core.ToolOption{core.Sequential()}, nil, 7 + 10},
		{"ten at once", nil, []core.Option{core.Parallelism(10)}, 7},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := newFakeClock()
			cs := &callCount{Store: newMemJournal()}
			r := newStopRig(t, cs, clock, 10, c.topts, c.aopts...)
			close(r.release)
			cs.snapshot()
			if err := <-r.wake(t.Context()); err != nil {
				t.Fatal(err)
			}
			if got := cs.snapshot()[3]; got != c.want || r.startedN.Load() != 10 {
				t.Fatalf("%d inbox reads for %d calls, want %d", got, r.startedN.Load(), c.want)
			}
		})
	}
}
