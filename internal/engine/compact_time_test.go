package engine_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/journal"
)

// hungSum is a summarizer that answers nothing: each call moves the clock
// by d and waits for its context.
type hungSum struct {
	clk *ManualClock
	d   time.Duration
	n   int
}

func (h *hungSum) Summarize(ctx context.Context, _ SummaryInput) (Summary, error) {
	h.n++
	h.clk.Add(h.d)
	<-ctx.Done()
	return Summary{}, ctx.Err()
}

// overThreshold sets e so that its next turn's first step compacts, and
// returns where the compaction's failures go.
func overThreshold(e *compactEnv) *[]error {
	e.m.answer = measuredSay(1600)
	e.cfg.Window, e.cfg.Reserve = 2000, 500
	e.turn("m1", "one")
	failed := new([]error)
	e.cfg.Failed = func(_ context.Context, _ string, err error) { *failed = append(*failed, err) }
	return failed
}

// An automatic compaction, every summarizer it asks together, takes one
// model call's time at most (ModelTimeout), and under a budget leaves the
// model call after it its own time. Past that it fails, once, and the
// step is asked in the same wake.
func TestCompactionLeavesTimeForItsStep(t *testing.T) {
	for _, c := range []struct {
		name          string
		model, budget time.Duration
		hang          time.Duration // the clock moves this much in the summarizer
		sums          int
	}{
		{"no budget", 4 * time.Second, 0, 4 * time.Second, 1},
		{"a budget with room for both", 4 * time.Second, 10 * time.Second, 4 * time.Second, 1},
		{"a budget that cuts the summary short", 4 * time.Second, 6 * time.Second, 2 * time.Second, 1},
		{"a budget for the model call alone", 4 * time.Second, 4 * time.Second, 0, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newCompactEnv(t)
			failed := overThreshold(e)
			hung := &hungSum{clk: e.clk, d: c.hang}
			e.cfg.Summarizers = []CompactSummarizer{hung, hung}
			e.offer("m2", "two")
			w := e.worker()
			w.ModelTimeout, w.Budget, w.TTL = c.model, c.budget, time.Minute
			e.wake(w)
			if tu := turnOfState(e.fold()); !tu.Ended || tu.Reason != "" || len(tu.Models) != 1 {
				t.Fatalf("turn %+v, want it answered in this wake", tu)
			}
			if hung.n != c.sums || len(*failed) != 1 || !strings.Contains((*failed)[0].Error(), "no time left") || len(e.compactions()) != 0 {
				t.Fatalf("summaries %d (want %d), failures %v, compactions %d", hung.n, c.sums, *failed, len(e.compactions()))
			}
		})
	}
}

// Worker.Compact keeps its own meaning: the caller's context alone bounds
// a manual compaction.
func TestManualCompactionHasNoModelTimeout(t *testing.T) {
	e := newCompactEnv(t)
	e.turn("m1", "one")
	e.turn("m2", "two")
	hung := &hungSum{clk: e.clk, d: time.Hour}
	e.cfg.Summarizers = []CompactSummarizer{hung}
	cctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
	defer cancel()
	if _, _, err := e.in.Compact(cctx, e.k, user, "c1", e.cfg); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Compact: %v, want the caller's deadline", err)
	}
}

// A host that ends each invocation inside the summary call: the step is
// asked with no compaction once two asks in a row were cut off, so the
// turn goes on, and a summary is not paid for without end.
func TestCompactionCutOffEachWakeMakesProgress(t *testing.T) {
	e := newCompactEnv(t)
	overThreshold(e)
	e.offer("m2", "two")
	wakes := 0
	for !turnOfState(e.fold()).Ended || len(e.fold().Turns) < 2 {
		if wakes++; wakes > 5 {
			t.Fatalf("no progress after 5 wakes, %d summaries", e.sum.calls())
		}
		w := e.worker()
		w.Hook = func(b Boundary) bool { return b.Kind == BCompactAfter }
		if err := w.Wake(ctx, e.k); err != nil && !errors.Is(err, ErrKilled) {
			t.Fatal(err)
		}
		e.clk.Add(2 * ttl)
	}
	if tu := turnOfState(e.fold()); tu.Reason != "" || e.sum.calls() != 2 || wakes != 3 {
		t.Fatalf("turn %+v after %d wakes and %d summaries, want it answered in the third after two", tu, wakes, e.sum.calls())
	}
}

// The compaction after a context overflow, under a budget: one the time
// left cuts short is left to the next invocation, one that has its whole
// ModelTimeout and is not done ends the turn, and a model call that no
// longer fits after it is the next invocation's.
func TestOverflowCompactionUnderABudget(t *testing.T) {
	overflow := func(e *compactEnv, spend time.Duration, times int) {
		e.turn("m1", "one")
		e.turn("m2", "two")
		seen := 0
		e.m.answer = func(int, Request) (Response, error) {
			if seen++; seen <= times {
				e.clk.Add(spend)
				return Response{}, fmt.Errorf("provider: %w", core.ErrContextOverflow)
			}
			return Say("done"), nil
		}
		e.offer("m3", "three")
	}
	worker := func(e *compactEnv) Worker {
		w := e.worker()
		w.ModelTimeout, w.Budget, w.TTL = 4*time.Second, 6*time.Second, time.Minute
		return w
	}
	t.Run("cut short, then done", func(t *testing.T) {
		e := newCompactEnv(t)
		overflow(e, 3*time.Second, 1)
		good := e.cfg.Summarizers
		hung := &hungSum{clk: e.clk, d: 3 * time.Second}
		e.cfg.Summarizers = []CompactSummarizer{hung}
		e.wake(worker(e))
		if tu := turnOfState(e.fold()); tu.Ended || tu.Asks != 1 || hung.n != 1 {
			t.Fatalf("turn %+v, summaries %d, want it open with one ask cut off", tu, hung.n)
		}
		e.cfg.Summarizers = good
		e.wake(worker(e))
		if tu := turnOfState(e.fold()); !tu.Ended || tu.Reason != "" {
			t.Fatalf("turn %+v", tu)
		}
	})
	t.Run("never done", func(t *testing.T) {
		e := newCompactEnv(t)
		overflow(e, 3*time.Second, 100)
		e.cfg.Summarizers = []CompactSummarizer{&hungSum{clk: e.clk, d: 3 * time.Second}}
		wakes := 0
		for ; !turnOfState(e.fold()).Ended || len(e.fold().Turns) < 3; wakes++ {
			if wakes > 2*DefaultMaxRestarts {
				t.Fatal("the turn never ends")
			}
			e.wake(worker(e))
		}
		if tu := turnOfState(e.fold()); tu.Reason != EndRestartLimit {
			t.Fatalf("turn %+v after %d wakes, want restart_limit", tu, wakes)
		}
	})
	t.Run("its whole time", func(t *testing.T) {
		e := newCompactEnv(t)
		overflow(e, time.Second, 1)
		e.cfg.Summarizers = []CompactSummarizer{&hungSum{clk: e.clk, d: 4 * time.Second}}
		e.wake(worker(e))
		if tu := turnOfState(e.fold()); tu.Reason != EndModelError || !strings.Contains(string(tu.EndPayload), "no time left") {
			t.Fatalf("turn %+v %s, want model_error", tu, tu.EndPayload)
		}
	})
	t.Run("the call after it waits", func(t *testing.T) {
		e := newCompactEnv(t)
		overflow(e, 3*time.Second, 1)
		e.wake(worker(e))
		hs := e.compactions()
		if tu := turnOfState(e.fold()); tu.Ended || tu.Asks != 0 || len(hs) != 1 || hs[0].Reason != journal.CompactOverflow {
			t.Fatalf("turn %+v, compactions %+v, want it open and compacted", tu, hs)
		}
		e.wake(worker(e))
		if tu := turnOfState(e.fold()); !tu.Ended || tu.Reason != "" {
			t.Fatalf("turn %+v", tu)
		}
	})
}
