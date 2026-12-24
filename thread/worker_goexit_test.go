package thread_test

import (
	"bytes"
	"context"
	"iter"
	"log/slog"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// lockedLog is a log that many goroutines write.
type lockedLog struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (l *lockedLog) Write(b []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.Write(b)
}

func (l *lockedLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.b.String()
}

// exitingKeys ends the goroutine that asks for a secret while armed.
type exitingKeys struct {
	*kms
	exit func(string)
}

func (k exitingKeys) Secret(ctx context.Context, ref string) ([]byte, error) {
	k.exit("KeySource")
	return k.kms.Secret(ctx, ref)
}

// exitingModel ends its goroutine in place of an answer.
type exitingModel struct {
	core.Model
	exit func(string)
}

func (m exitingModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.exit("WrapModel")
	return m.Model.Stream(ctx, req)
}

// The caller's code ends its goroutine in a wake (runtime.Goexit), once,
// wherever a wake runs any: the Run has one slot, and goes on serving. The
// session it happened in is named in the log, and answered in the end.
func TestRunGoesOnAfterGoexit(t *testing.T) {
	for _, where := range []string{"ToolSource", "KeySource", "OnApproval", "WrapModel", "WrapTool"} {
		t.Run(where, func(t *testing.T) {
			var armed atomic.Bool
			exit := func(here string) {
				if here == where && armed.CompareAndSwap(true, false) {
					runtime.Goexit()
				}
			}
			var told atomic.Int32
			log := &lockedLog{}
			st := thread.Memory(thread.ExternalWorkers(), thread.LeaseTTL(time.Second), thread.Keys(exitingKeys{newKMS(), exit}),
				thread.OnApproval(func(context.Context, thread.ToolApproval) { exit("OnApproval"); told.Add(1) }))
			t.Cleanup(func() { _ = st.Close() })
			script := []wefttest.Step{wefttest.ToolCalls(
				wefttest.Call{Name: "look", ID: "l1", Args: `{}`},
				wefttest.Call{Name: "pay", ID: "p1", Args: `{}`},
				wefttest.Call{Name: "pay", ID: "p2", Args: `{}`}), wefttest.Say("done")}
			none := func(context.Context, struct{}) (string, error) { return "ok", nil }
			define := func(name string, exits bool) *thread.Definition {
				hit := func(here string) {
					if exits {
						exit(here)
					}
				}
				opts := []core.Option{core.Name(name), core.Logger(slog.New(slog.NewTextHandler(log, nil))),
					core.ToolSource(func() []*core.ToolDef {
						hit("ToolSource")
						return []*core.ToolDef{core.Tool("look", "Look.", none, core.NoApproval()), core.Tool("pay", "Pay.", none, core.RequireApproval())}
					}),
					core.WrapModel(func(m core.Model) core.Model { return exitingModel{m, hit} }),
					core.WrapTools(func(next core.ToolCaller) core.ToolCaller {
						return func(ctx context.Context, call core.ToolCallPart) (string, error) {
							hit("WrapTool")
							return next(ctx, call)
						}
					})}
				return mustDefineAs(t, name, core.New(wefttest.Script(script...), opts...))
			}
			bad, good := define("bad", true), define("good", false)
			w := mustWorker(t, st, bad, good)
			start := func(def *thread.Definition) *thread.Session {
				s := st.Session(thread.SessionKey{ID: "the-" + def.Name()})
				if _, err := s.Start(t.Context(), def); err != nil {
					t.Fatal(err)
				}
				mustSend(t, s, "hello")
				return s
			}
			b := start(bad)
			armed.Store(true)
			ctx, stop := context.WithCancel(t.Context())
			ended := make(chan error, 1)
			go func() { ended <- w.Run(ctx, thread.Concurrency(1)) }()
			for armed.Load() {
				time.Sleep(time.Millisecond)
				if t.Context().Err() != nil {
					t.Fatal("nothing ended a goroutine")
				}
			}
			g := start(good)
			waits := func(s *thread.Session, n int) {
				t.Helper()
				for end := time.Now().Add(20 * time.Second); ; time.Sleep(5 * time.Millisecond) {
					as, err := s.ToolApprovals(t.Context())
					if err != nil {
						t.Fatal(err)
					}
					if len(as) == n {
						return
					}
					if time.Now().After(end) {
						t.Fatalf("session %s waits for %d approvals, want %d: its slot is gone\n%s", s.Key(), len(as), n, log)
					}
				}
			}
			waits(g, 2)
			if where == "WrapModel" { // the model's failure is the turn's
				stop()
			} else {
				waits(b, 2)
				for end := time.Now().Add(20 * time.Second); where == "OnApproval" && told.Load() != 3; time.Sleep(5 * time.Millisecond) {
					if time.Now().After(end) {
						t.Fatalf("OnApproval told %d approvals, want the other 3", told.Load())
					}
				}
				stop()
			}
			select {
			case err := <-ended:
				if err != nil {
					t.Error(err)
				}
			case <-time.After(20 * time.Second):
				t.Fatal("Run does not return")
			}
			if where != "WrapModel" && where != "WrapTool" {
				named := false
				for l := range strings.Lines(log.String()) {
					named = named || strings.Contains(l, "Goexit") && strings.Contains(l, "session=the-bad")
				}
				if !named {
					t.Errorf("no log line names the session: %s", log)
				}
			}
		})
	}
}

// exitingClock calls exit at each reading.
type exitingClock struct{ exit func() }

func (c exitingClock) Now() time.Time { c.exit(); return time.Now() }
func (c exitingClock) TimerAt(at time.Time) thread.Timer {
	return realTimer{time.NewTimer(time.Until(at))}
}

type realTimer struct{ *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.Timer.C }

// The Clock ends the goroutine after a wake, while the wake is settled: the
// wake still counts as over, so the session can be erased.
func TestGoexitWhileSettlingEndsTheRun(t *testing.T) {
	var armed atomic.Bool
	exit := func() {
		stack := make([]byte, 32<<10)
		if armed.Load() && strings.Contains(string(stack[:runtime.Stack(stack, false)]), ").settle(") && armed.CompareAndSwap(true, false) {
			runtime.Goexit()
		}
	}
	st := thread.Memory(thread.ExternalWorkers(), thread.LeaseTTL(300*time.Millisecond), thread.WithClock(exitingClock{exit}))
	t.Cleanup(func() { _ = st.Close() })
	def := mustDefineAs(t, "a", core.New(wefttest.Script(wefttest.Say("done")), core.Name("a")))
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(t.Context(), def); err != nil {
		t.Fatal(err)
	}
	mustSend(t, s, "hello")
	armed.Store(true)
	ctx, stop := context.WithCancel(t.Context())
	ended := make(chan error, 1)
	w := mustWorker(t, st, def)
	go func() { ended <- w.Run(ctx, thread.Concurrency(1)) }()
	for armed.Load() {
		time.Sleep(time.Millisecond)
		if t.Context().Err() != nil {
			t.Fatal("the Clock was not read while a wake was settled")
		}
	}
	stop()
	if err := <-ended; err != nil {
		t.Error(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	if err := s.Erase(ctx, thread.Actor("dpo")); err != nil {
		t.Errorf("Erase after the wake: %v", err)
	}
}
