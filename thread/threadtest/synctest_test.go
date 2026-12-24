package threadtest_test

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	weft "github.com/weftbase/weft"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
	"github.com/weftbase/weft/wefttest"
)

// The first choice for a test whose every dependency is in the process
// (a memory or SQLite store, a scripted model) is a testing/synctest
// bubble, with no kit and no WithClock: the Storage's real clock is the
// bubble's fake one, time.Sleep moves it at once, and synctest.Wait
// returns once every goroutine of the bubble, the Worker's included, is
// blocked. These tests are docs/testing-your-agent.md's examples.

// runInBubble runs w's Run until the bubble's test ends, and waits for
// Run to return at the end.
func runInBubble(t *testing.T, w *thread.Worker, opts ...thread.WorkerOption) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, opts...) }()
	t.Cleanup(func() {
		cancel()
		if err := <-done; err != nil {
			t.Errorf("Run: %v", err)
		}
	})
}

// An approval that waits past its expiry, in a bubble, on a memory and
// on a SQLite store: time.Sleep passes the expiry, synctest.Wait lets the
// Worker expire it.
func TestSynctestApprovalExpiry(t *testing.T) {
	stores := map[string]func(t *testing.T) *thread.Storage{
		"memory": func(*testing.T) *thread.Storage { return thread.Memory() },
		"sqlite": func(t *testing.T) *thread.Storage {
			st, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.InsecureDerivedKeys())
			if err != nil {
				t.Fatal(err)
			}
			return st
		},
	}
	for name, open := range stores {
		t.Run(name, func(t *testing.T) { synctestApprovalExpiry(t, open(t)) })
	}
}

func synctestApprovalExpiry(t *testing.T, store *thread.Storage) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		deploy := weft.Tool("deploy", "Deploy.", func(context.Context, struct{}) (string, error) { return "ok", nil }, weft.RequireApproval())
		model := wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "deploy", Args: `{}`}),
			wefttest.Say("not deployed"),
		)
		def, err := thread.Define("deployer", weft.New(model, deploy, weft.Name("deployer")), thread.ApprovalExpiry(time.Minute))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = store.Close() })
		w, err := thread.NewWorker(store, def)
		if err != nil {
			t.Fatal(err)
		}
		runInBubble(t, w)
		s := store.Session(thread.SessionKey{ID: "t1"})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, weft.User("deploy"))
		if err != nil {
			t.Fatal(err)
		}
		if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAwaitingApproval {
			t.Fatalf("Wait = %v, %v; want awaiting approval", res.State, err)
		}

		time.Sleep(2 * time.Minute) // past the expiry, at once
		synctest.Wait()             // the Worker expired the request; the turn went on

		if st, err := turn.State(ctx); err != nil || st != thread.TurnAnswered {
			t.Fatalf("turn = %v, %v; want answered once the approval expired", st, err)
		}
	})
}

// A model that never answers, in a bubble: the Worker's ModelTimeout
// fires on the bubble's clock as soon as every goroutine waits, so
// turn.Wait returns the failed turn with no wall-clock wait.
func TestSynctestModelTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		def, err := thread.Define("hangs", weft.New(wefttest.Script(wefttest.Hang()), weft.Name("hangs"), quiet), thread.ModelTimeout(30*time.Second))
		if err != nil {
			t.Fatal(err)
		}
		store := thread.Memory()
		t.Cleanup(func() { _ = store.Close() })
		w, err := thread.NewWorker(store, def)
		if err != nil {
			t.Fatal(err)
		}
		runInBubble(t, w)
		s := store.Session(thread.SessionKey{ID: "t1"})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, weft.User("hello"))
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		res, err := turn.Wait(ctx)
		if err == nil || res.State != thread.TurnFailed {
			t.Fatalf("Wait = %v, %v; want the turn failed by the model timeout", res.State, err)
		}
		if waited := time.Since(start); waited < 30*time.Second {
			t.Errorf("the turn failed after %v on the bubble's clock, before the timeout", waited)
		}
	})
}

// The kit inside a bubble fails the test with one message naming what
// to use there; it does not panic.
func TestKitInABubbleFailsClearly(t *testing.T) {
	const want = "threadtest cannot be used inside a synctest bubble: inside a bubble use time.Sleep and synctest.Wait"
	store := thread.Memory()
	t.Cleanup(func() { _ = store.Close() })
	def, err := thread.Define("a", weft.New(wefttest.Script(), weft.Name("a")))
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(store, def)
	if err != nil {
		t.Fatal(err)
	}
	for name, call := range map[string]func(testing.TB){
		"RunWorker": func(tb testing.TB) { threadtest.RunWorker(tb, w) },
		"WaitIdle":  func(tb testing.TB) { threadtest.WaitIdle(tb, w) },
	} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				tb := &recordTB{TB: t}
				tb.on(call)
				if got := tb.report(); !strings.Contains(got, want) {
					t.Fatalf("%s in a bubble reported %q, want %q", name, got, want)
				}
			})
		})
	}
}
