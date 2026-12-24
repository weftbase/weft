package thread_test

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The crash-loop bound. Before each model call a wake appends a
// non-critical model intent; model intents in a row with no model result
// are restarts, and past MaxRestarts (default 5) the turn ends
// restart_limit before the model is asked again, judged from the records
// whichever process wakes the session.

// crashingAgent is an agent whose model takes process p down each time it
// is asked: the answer never reaches the storage.
func crashingAgent(p *proc, asked *atomic.Int32) *core.Agent {
	return core.New(spyModel{Model: wefttest.Script(wefttest.Say("lost")), fn: func(context.Context) {
		asked.Add(1)
		p.crash()
	}}, core.Name("test-agent"))
}

// modelIntents returns the session's model intent records, in seq order.
func modelIntents(t *testing.T, s *thread.Session) []journal.StoredRecord {
	t.Helper()
	recs, err := thread.JournalOf(thread.StorageOf(s)).Read(context.Background(), s.Key(), 0, 0)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	var out []journal.StoredRecord
	for _, r := range recs {
		if r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent {
			out = append(out, r)
		}
	}
	return out
}

// restartLimitText is the end cause of a turn past MaxRestarts(n).
func restartLimitText(n int) string {
	return fmt.Sprintf("restart limit reached: %d model calls in a row left no recorded answer, past MaxRestarts(%d)", n+1, n)
}

// checkRestartLimit checks that tu ended restart_limit past MaxRestarts(n),
// as its handle and its end record say.
func checkRestartLimit(t *testing.T, s *thread.Session, tu *thread.Turn, n int) {
	t.Helper()
	_, err := wait(t, tu)
	var re *core.RunError
	if !errors.Is(err, thread.ErrRestartLimit) || !errors.As(err, &re) || stateNow(tu) != thread.TurnFailed {
		t.Fatalf("turn: %v (outcome %v), want ErrRestartLimit", err, stateNow(tu))
	}
	if re.Err.Error() != restartLimitText(n) {
		t.Errorf("cause %q, want %q", re.Err.Error(), restartLimitText(n))
	}
	ends := turnHeads[journal.TurnEndHead](t, s, journal.PhaseEnd)
	if len(ends) != 1 || ends[0].Reason != "restart_limit" {
		t.Fatalf("turn ends %+v, want restart_limit", ends)
	}
}

// A model that takes the wake down every time is asked once, then
// restarted exactly DefaultMaxRestarts times; the next wake ends the
// turn restart_limit and asks no model. The wakes run in a new process
// each, from a Worker's Run or its Due and Wake.
func TestRestartLimitEndsACrashLoop(t *testing.T) {
	for _, mode := range []string{"manual", "worker"} {
		t.Run(mode, func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				ctx := context.Background()
				var final atomic.Int32
				owner := core.New(spyModel{Model: wefttest.Script(wefttest.Say("late")), fn: func(context.Context) { final.Add(1) }}, core.Name("test-agent"))
				a := w.create(w.proc(), owner)
				tu, err := a.Send(ctx, core.User("go"))
				if err != nil {
					t.Fatal(err)
				}
				var asked atomic.Int32
				for i := range 1 + thread.DefaultMaxRestarts {
					p := w.proc()
					if mode == "worker" {
						h := mustWorker(t, p.st, mustDefine(t, crashingAgent(p, &asked)))
						due, err := h.Due(ctx)
						if err != nil || len(due) != 1 || due[0].ID != w.id {
							t.Fatalf("wake %d: Due = %v, %v", i, due, err)
						}
						if _, err := h.Wake(ctx, due[0]); err == nil || !p.crashed() {
							t.Fatalf("wake %d: %v, crashed %v", i, err, p.crashed())
						}
					} else {
						crashWake(t, w.openIn(p, crashingAgent(p, &asked)), p)
					}
					w.lapse()
				}
				if mode == "worker" {
					h := mustWorker(t, w.st, mustDefine(t, owner))
					due, err := h.Due(ctx)
					if err != nil || len(due) != 1 {
						t.Fatalf("Due = %v, %v", due, err)
					}
					if _, err := h.Wake(ctx, due[0]); err != nil {
						t.Fatal(err)
					}
				}
				wakeOK(t, a)
				if n := asked.Load(); n != 1+thread.DefaultMaxRestarts {
					t.Fatalf("the model was asked %d times, want %d (one call and %d restarts)", n, 1+thread.DefaultMaxRestarts, thread.DefaultMaxRestarts)
				}
				if final.Load() != 0 {
					t.Fatalf("the model was asked %d times past the limit", final.Load())
				}
				checkRestartLimit(t, a, tu, thread.DefaultMaxRestarts)
				ins := modelIntents(t, a)
				if len(ins) != 1+thread.DefaultMaxRestarts {
					t.Fatalf("%d model intents, want %d", len(ins), 1+thread.DefaultMaxRestarts)
				}
				for _, r := range ins {
					id, err := journal.StepRecordID(r.Step, journal.PhaseIntent, 0, 1)
					if err != nil || r.ID != id || r.Flags != 0 || r.Attempt != 1 || len(r.Head) != 0 || string(r.Payload.Inline) != `{}` {
						t.Errorf("model intent %+v: want non-critical, id %s, attempt 1, no head, payload {}", r.Record, id)
					}
				}
				if due, err := mustWorker(t, w.st, mustDefine(t, owner)).Due(ctx); err != nil || len(due) != 0 {
					t.Errorf("Due after the end = %v, %v", due, err)
				}
			})
		})
	}
}

// MaxRestarts sets the bound; a successful model result resets the count:
// two crashed calls in one turn, each followed by an answer, stay under
// MaxRestarts(1).
func TestRestartCountResetsOnAModelResult(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		var mu sync.Mutex
		var cur *proc
		var asks int
		// Asks 1 and 3 take their process down; 2 calls lookup, 4 answers.
		model := spyModel{Model: wefttest.Script(wefttest.Say("lost"), wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}),
			wefttest.Say("lost"), wefttest.Say("done")), fn: func(context.Context) {
			mu.Lock()
			defer mu.Unlock()
			if asks++; asks == 1 || asks == 3 {
				cur.crash()
			}
		}}
		agent := core.New(model, lookupTool(), core.Name("test-agent"))
		opts := []any{thread.MaxRestarts(1)}
		a := w.create(w.proc(), agent, opts...)
		tu, err := a.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			p := w.proc()
			mu.Lock()
			cur = p
			mu.Unlock()
			crashWake(t, w.openIn(p, agent, opts...), p)
			w.lapse()
		}
		wakeOK(t, a)
		if r, err := wait(t, tu); err != nil || r.Text() != "done" {
			t.Fatalf("turn: %v, %v; want answered", r, err)
		}
		if asks != 4 || len(modelIntents(t, a)) != 4 {
			t.Fatalf("%d asks, %d model intents; want 4 each", asks, len(modelIntents(t, a)))
		}
	})
}

// failResults fails every append that carries a model result while fail
// is set: the model answered and the wake could not record it (L8).
type failResults struct {
	journal.Store
	fail atomic.Bool
}

var errResultLost = errors.New("test: the model result's append failed")

func (f *failResults) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if f.fail.Load() && hasRecord(b, journal.KindModel, journal.PhaseResult) {
		return nil, time.Time{}, errResultLost
	}
	return f.Store.Append(ctx, k, c, b)
}

// A wake whose append after the model answered fails asks the model again
// at the next wake, and that re-ask is a restart: under MaxRestarts(1)
// the third wake ends the turn without asking.
func TestFailedResultAppendCountsAsARestart(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		st := &failResults{Store: thread.JournalOf(w.st)}
		st.fail.Store(true)
		var asked atomic.Int32
		agent := core.New(spyModel{Model: wefttest.Script(wefttest.Say("a"), wefttest.Say("b"), wefttest.Say("c")),
			fn: func(context.Context) { asked.Add(1) }}, core.Name("test-agent"))
		s := mustCreateManual(t, ctx, over(t, st, w.settings()...), agent, thread.MaxRestarts(1))
		tu, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		for i := range 2 {
			if err := wakeOnce(ctx, s); !errors.Is(err, errResultLost) {
				t.Fatalf("wake %d: %v, want the failed append", i, err)
			}
			w.lapse()
		}
		wakeOK(t, s)
		if asked.Load() != 2 {
			t.Fatalf("the model was asked %d times, want 2", asked.Load())
		}
		checkRestartLimit(t, s, tu, 1)
	})
}
