package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// The engine dispatches a model step's calls as core's loop runs
// a step's batch — in call order, at most Worker.Parallelism at once, a
// Sequential tool alone — while their intents are still written in one
// batch (J9).

// trace logs, in order, each dispatch (the wake's tool.before boundary,
// on the wake's goroutine) and each handler's start and end, and the most
// handlers that ran at once.
type trace struct {
	mu     sync.Mutex
	log    []string
	active int
	most   int
	// pair holds the first two calls until both run (a two-party
	// barrier), so that two calls dispatched together are seen to overlap.
	pair     bool
	arrived  int
	together chan struct{}
}

func newTrace(pair bool) *trace { return &trace{pair: pair, together: make(chan struct{})} }

func (tr *trace) add(s string) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	tr.log = append(tr.log, s)
}

func (tr *trace) hook(b Boundary) bool {
	if b.Kind == BToolBefore {
		tr.add("dispatch " + callOf(b.Step))
	}
	return false
}

// callOf is the call id of a tool step id (model step "." call id).
func callOf(step string) string { return step[strings.LastIndexByte(step, '.')+1:] }

// tools are three Safe tools under scenario A's names, logging into tr;
// seq names the ones that are Sequential.
func (tr *trace) tools(seq ...string) []Tool {
	var out []Tool
	for _, name := range []string{ToolLookup, ToolCharge, ToolEmail} {
		out = append(out, Tool{Name: name, Class: journal.ClassSafe, Sequential: slices.Contains(seq, name), Schema: []byte(`{"type":"object"}`),
			Run: func(ctx context.Context, c ToolCall) (json.RawMessage, error) {
				tr.mu.Lock()
				tr.log = append(tr.log, "start "+c.CallID)
				tr.active++
				tr.most = max(tr.most, tr.active)
				tr.arrived++
				wait := tr.pair && tr.arrived <= 2
				if tr.pair && tr.arrived == 2 {
					close(tr.together)
				}
				tr.mu.Unlock()
				if wait {
					select {
					case <-tr.together:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				tr.mu.Lock()
				tr.active--
				tr.log = append(tr.log, "end "+c.CallID)
				tr.mu.Unlock()
				return json.RawMessage(`{"ok":true}`), nil
			}})
	}
	return out
}

func (tr *trace) snapshot() ([]string, int) {
	tr.mu.Lock()
	defer tr.mu.Unlock()
	return slices.Clone(tr.log), tr.most
}

// before reports that a precedes b in log.
func before(log []string, a, b string) bool {
	i, j := slices.Index(log, a), slices.Index(log, b)
	return i >= 0 && j >= 0 && i < j
}

func gateWorker(e *env, tr *trace, parallelism int, seq ...string) Worker {
	w := e.worker(tr.tools(seq...), tr.hook)
	w.Parallelism = parallelism
	return w
}

// Parallelism 1 runs the calls one at a time, in call order: each is
// dispatched only once the one before it has answered.
func TestParallelismOneRunsCallsInOrder(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tr := newTrace(false)
	e.wakeOK(gateWorker(e, tr, 1))
	log, most := tr.snapshot()
	want := []string{"dispatch c1", "start c1", "end c1", "dispatch c2", "start c2", "end c2", "dispatch c3", "start c3", "end c3"}
	if !slices.Equal(log, want) || most != 1 {
		t.Fatalf("log %v (most %d at once), want %v", log, most, want)
	}
	if s := e.fold(); !s.Turn().Ended || len(s.Steps) != 3 {
		t.Fatalf("turn %+v", s.Turn())
	}
}

// Parallelism n bounds how many calls run at once: the first two run
// together (each waits for the other), the third only once one of them
// has answered.
func TestParallelismBoundsConcurrency(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tr := newTrace(true)
	e.wakeOK(gateWorker(e, tr, 2))
	log, most := tr.snapshot()
	if most != 2 {
		t.Fatalf("%d calls ran at once, want 2: %v", most, log)
	}
	if !before(log, "end c1", "dispatch c3") && !before(log, "end c2", "dispatch c3") {
		t.Fatalf("c3 dispatched before a slot freed: %v", log)
	}
}

// A Sequential tool never overlaps another call: it starts once every
// call before it has answered, and the calls after it start once it has.
// The other tools keep their parallelism.
func TestSequentialToolRunsAlone(t *testing.T) {
	t.Run("last", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		tr := newTrace(true) // c1 and c2 run together
		e.wakeOK(gateWorker(e, tr, 0, ToolEmail))
		log, most := tr.snapshot()
		if most != 2 || !before(log, "end c1", "dispatch c3") || !before(log, "end c2", "dispatch c3") {
			t.Fatalf("log %v (most %d at once)", log, most)
		}
	})
	t.Run("middle", func(t *testing.T) {
		e := newEnv(t)
		e.offer("msg1", "refund order 7")
		tr := newTrace(false)
		e.wakeOK(gateWorker(e, tr, 0, ToolCharge))
		log, _ := tr.snapshot()
		want := []string{"dispatch c1", "start c1", "end c1", "dispatch c2", "start c2", "end c2", "dispatch c3", "start c3", "end c3"}
		if !slices.Equal(log, want) {
			t.Fatalf("log %v, want %v", log, want)
		}
	})
}

// The intents of a step are written in one batch however the calls are
// dispatched (J9), and a crash part way resumes in call order: the calls
// not yet run are maybe started, run again (Safe) under new intents, one
// at a time in call order.
func TestGatedDispatchResumesInOrder(t *testing.T) {
	e := newEnv(t)
	e.offer("msg1", "refund order 7")
	tr := newTrace(false)
	w := gateWorker(e, tr, 1)
	w.Hook = func(b Boundary) bool {
		tr.hook(b)
		return b.Kind == BToolBefore && callOf(b.Step) == "c2"
	}
	if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("first wake: %v", err)
	}
	s := e.fold()
	if len(s.Steps) != 3 {
		t.Fatalf("%d intents written before c2 was dispatched, want the step's three (one batch)", len(s.Steps))
	}
	if log, _ := tr.snapshot(); !slices.Equal(log, []string{"dispatch c1", "start c1", "end c1", "dispatch c2"}) {
		t.Fatalf("first wake log %v", log)
	}
	e.clk.Add(ttl)
	tr2 := newTrace(false)
	e.wakeOK(gateWorker(e, tr2, 1))
	log, most := tr2.snapshot()
	want := []string{"dispatch c2", "start c2", "end c2", "dispatch c3", "start c3", "end c3"}
	if !slices.Equal(log, want) || most != 1 {
		t.Fatalf("resumed log %v (most %d), want %v", log, most, want)
	}
	s = e.fold()
	for _, id := range []string{"c2", "c3"} {
		var ts *ToolStep
		for sid, st := range s.Steps {
			if callOf(sid) == id {
				ts = st
			}
		}
		if ts == nil || len(ts.Intents) != 2 {
			t.Fatalf("%s: %+v, want a second intent", id, ts)
		}
	}
	if !s.Turn().Ended {
		t.Fatalf("turn %+v", s.Turn())
	}
}
