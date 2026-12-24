package thread_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// settleWithin waits for turn's settlement, failing the test when it has
// not settled within d (a bound that turns a hang into a failure; nothing
// waits for it to pass).
func settleWithin(t *testing.T, turn *thread.Turn, d time.Duration) (*core.RunResult, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), d)
	defer cancel()
	res, err := runOf(turn.Wait(ctx))
	if ctx.Err() != nil {
		t.Fatalf("turn %s did not settle within %v", turn.ID(), d)
	}
	return res, err
}

// A process whose Run stops while a Send offers loses nothing: the row is
// durable, and the next process's wake runs it; the handle Send
// returned reads its answer.
func TestSendRacingCloseIsDurable(t *testing.T) {
	for _, manual := range []bool{true, false} {
		t.Run(map[bool]string{true: "manual", false: "run"}[manual], func(t *testing.T) {
			ctx := context.Background()
			st := thread.Memory()
			agent := core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent"))
			var s *thread.Session
			if manual {
				s = mustCreateManual(t, ctx, st, agent)
			} else {
				s = mustCreate(t, ctx, st, agent)
			}
			thread.SetTestHookAfterWrite(s, func() {
				if err := closeSession(ctx, s); err != nil {
					t.Errorf("stopping the Run: %v", err)
				}
			})
			turn, err := s.Send(ctx, core.User("late"))
			if err != nil {
				t.Fatalf("Send = %v", err)
			}
			again, err := attach(ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent")))
			if err != nil {
				t.Fatal(err)
			}
			if err := wakeOnce(ctx, again); err != nil {
				t.Fatal(err)
			}
			if res, err := settleWithin(t, turn, 5*time.Second); err != nil || res.Text() != "ok" {
				t.Errorf("Wait = %v, %v; want the answer of the session opened again", res, err)
			}
		})
	}
}

// A Turn sent through process A while process B (another Storage over
// the same store) holds the lease runs in B's wakes; A's handle settles
// as soon as the records end the turn, not a lease TTL later.
func TestSendWhileOtherHolderHoldsLeaseSettlesPromptly(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		ttl := time.Minute // far past the settle bound below
		st := open(thread.LeaseTTL(ttl))
		tool, rel := blockingTool()
		agent := func() *core.Agent {
			return core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "wait", Args: wefttest.Args(struct{}{})}),
				wefttest.Say("b done"),
				wefttest.Say("a answer"),
			), tool, core.Name("test-agent"))
		}
		b := mustCreate(t, ctx, st, agent())
		a, err := attachAuto(t, ctx, open(thread.LeaseTTL(ttl)), b.Key().ID, agent())
		if err != nil {
			t.Fatalf("Start: %v", err)
		}
		t.Cleanup(func() { _ = closeSession(context.Background(), a) })
		bt, err := b.Send(ctx, core.User("b"))
		if err != nil {
			t.Fatal(err)
		}
		<-rel.entered // B's wake holds the lease
		at, err := a.Send(ctx, core.User("a"))
		if err != nil {
			t.Fatal(err)
		}
		if err := waitIdle(ctx, a); err != nil { // A's wake lost the claim
			t.Fatal(err)
		}
		rel.open()
		if _, err := wait(t, bt); err != nil {
			t.Fatalf("B's turn = %v", err)
		}
		res, err := settleWithin(t, at, 5*time.Second)
		if err != nil {
			t.Fatalf("A's turn = %v", err)
		}
		if res.Text() != "a answer" {
			t.Errorf("A's turn answered %q", res.Text())
		}
	})
}

// A wake elsewhere that takes and runs a handle's row, racing the
// handle's Wait, does not make the turn read as failed: Wait judges from
// an inbox read made before its read of the records, and returns the
// answer the other wake recorded.
func TestWaitRacingAnotherWake(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	b := mustCreateManual(t, ctx, over(t, js), core.New(wefttest.Script(wefttest.Say("a answer")), core.Name("test-agent")))
	a, err := attach(ctx, over(t, js), b.Key().ID, core.New(wefttest.Script(), core.Name("test-agent")))
	if err != nil {
		t.Fatal(err)
	}
	at, err := a.Send(ctx, core.User("a"))
	if err != nil {
		t.Fatal(err)
	}
	var once sync.Once
	thread.SetTestHookWaiting(a, func() {
		once.Do(func() {
			if err := wakeOnce(ctx, b); err != nil {
				t.Errorf("B's wake: %v", err)
			}
		})
	})
	res, err := wait(t, at)
	if err != nil || res.Text() != "a answer" {
		t.Fatalf("A's turn = %v, %v; want B's answer", res, err)
	}
}

// Stopping a process's Run is bounded by its ctx even when a running
// tool ignores its own context: the stop returns ctx's error without
// waiting for the wake (the lease self-fences; the next wake recovers).
func TestRunStopBoundedByCtxWithStuckTool(t *testing.T) {
	ctx := context.Background()
	entered, unstick := make(chan struct{}), make(chan struct{})
	stuck := core.Tool("stuck", "ignores its context", func(context.Context, struct{}) (string, error) {
		close(entered)
		<-unstick
		return "late", nil
	}, core.Idempotent(), core.NoApproval())
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "stuck", Args: wefttest.Args(struct{}{})}),
		wefttest.Say("done"),
	), stuck, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	t.Cleanup(func() { close(unstick) })
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	closed := make(chan error, 1)
	go func() { closed <- closeSession(cctx, s) }()
	select {
	case err := <-closed:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("stopping the Run = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("stopping the Run did not return after its ctx ended")
	}
	if st := stateNow(turn); st.Final() {
		t.Errorf("the turn ended while its tool is stuck: %v", st)
	}
}

// A Send whose offer lands after its process's Run stopped succeeds,
// and its turn waits queued for the next wake: nothing in the stopped
// process runs it.
func TestSendAfterTheRunStoppedStaysQueued(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent")))
	thread.SetTestHookAfterWrite(s, func() {
		if err := closeSession(ctx, s); err != nil {
			t.Errorf("stopping the Run: %v", err)
		}
	})
	turn, err := s.Send(ctx, core.User("late"))
	if err != nil {
		t.Fatalf("Send = %v", err)
	}
	if st := stateNow(turn); st != thread.TurnQueued {
		t.Fatalf("a turn sent after the Run stopped is %v, want queued", st)
	}
}

// Customs returns a type the package names.
func TestCustomsType(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(), core.Name("test-agent")))
	if err := s.AddRecord(ctx, "app/x", []byte(`{"a":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := wakeOnce(ctx, s); err != nil {
		t.Fatal(err)
	}
	cs := mustCustoms(t, s)
	nameable := func([]thread.CustomRecord) {}
	nameable(cs)
	if len(cs) != 1 || cs[0].Kind != "app/x" {
		t.Errorf("Customs = %+v", cs)
	}
}
