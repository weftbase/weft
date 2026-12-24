package thread_test

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The deadline tests of gated dispatch. A step's
// intents are written in one append (J9) and each call's fixed deadline
// counts from it (decision 8), so a call held back by Parallelism or
// Sequential would spend its own timeout waiting. Each intent therefore
// freezes, as ttl_ms, a deadline that also covers the calls ahead of it
// in the gated schedule, and a handler runs until the earlier of its
// start plus its own timeout and that frozen deadline: waiting in the
// queue never uses a call's own timeout.
//
// The handlers take their time on the test clock (the session's local
// and store clock): each advances it, so no test sleeps.

// clockedTool is a tool whose run takes took on the world's clock, then
// answers ok; it waits for every name in with first, so calls meant to
// run together do.
func clockedTool(w *world, name string, took time.Duration, with *sync.WaitGroup, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool(name, name, func(ctx context.Context, _ struct{}) (string, error) {
		w.clock.Advance(took)
		if with != nil {
			with.Done()
			with.Wait()
		}
		return name + " ok", ctx.Err()
	}, core.NoApproval()).With(append([]core.ToolOption{core.Timeout(500 * time.Millisecond)}, opts...)...)
}

// intentTTLs returns the ttl_ms frozen in each call's first intent, by
// call id.
func intentTTLs(t *testing.T, s *thread.Session) map[string]int64 {
	t.Helper()
	return attemptTTLs(t, s, 1)
}

// attemptTTLs returns the ttl_ms frozen in each call's intent of attempt,
// by call id.
func attemptTTLs(t *testing.T, s *thread.Session, attempt uint32) map[string]int64 {
	t.Helper()
	calls := callIDs(t, s)
	out := map[string]int64{}
	for _, e := range records(t, s) {
		if e.Kind != journal.KindTool || e.Phase != journal.PhaseIntent || e.Attempt != attempt {
			continue
		}
		var h journal.ToolIntentHead
		if err := json.Unmarshal(e.Head, &h); err != nil {
			t.Fatal(err)
		}
		out[calls[e.Step]] = h.TTLMs
	}
	return out
}

// runTurn sends a message and runs the turn to its end in one wake.
func runTurn(t *testing.T, s *thread.Session) {
	t.Helper()
	tu, err := s.Send(context.Background(), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if _, err := wait(t, tu); err != nil {
		t.Fatal(err)
	}
}

// wantOK fails unless every call in ids has one result, ok.
func wantOK(t *testing.T, s *thread.Session, ids ...string) {
	t.Helper()
	rs := results(t, s)
	for _, id := range ids {
		if r := rs[id]; len(r) != 1 || r[0].Status != journal.ToolOK {
			t.Errorf("%s results = %+v, want one ok", id, r)
		}
	}
}

// wantTTLs fails unless the calls' intents froze want.
func wantTTLs(t *testing.T, s *thread.Session, want map[string]int64) {
	t.Helper()
	got := intentTTLs(t, s)
	for id, ms := range want {
		if got[id] != ms {
			t.Errorf("%s ttl_ms = %d, want %d (all: %v)", id, got[id], ms, got)
		}
	}
}

// Under core.Sequential each call gets its own Timeout, as core's
// loop gives it. Three calls, each taking 300ms of a 500ms timeout, all
// end ok; the intents freeze 500, 1000 and 1500ms.
func TestSequentialCallsEachGetTheirOwnTimeout(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		s := w.create(w.proc(), core.New(threeCalls(),
			clockedTool(w, "a", 300*time.Millisecond, nil), clockedTool(w, "b", 300*time.Millisecond, nil), clockedTool(w, "c", 300*time.Millisecond, nil),
			core.Parallelism(1), core.Name("test-agent")))
		runTurn(t, s)
		wantOK(t, s, "c1", "c2", "c3")
		wantTTLs(t, s, map[string]int64{"c1": 500, "c2": 1000, "c3": 1500})
	})
}

// Under Parallelism 2 the third call waits for a slot: its deadline
// covers the first two, and it ends ok after the pair took 300ms on the
// clock together (a and b run at once: only a moves the clock). c takes
// 150ms, so the clock never reaches a's or b's own 500ms while either
// answer is still being recorded.
func TestParallelismHeldCallKeepsItsTimeout(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		var pair sync.WaitGroup
		pair.Add(2)
		s := w.create(w.proc(), core.New(threeCalls(),
			clockedTool(w, "a", 300*time.Millisecond, &pair), clockedTool(w, "b", 0, &pair), clockedTool(w, "c", 150*time.Millisecond, nil),
			core.Parallelism(2), core.Name("test-agent")))
		runTurn(t, s)
		wantOK(t, s, "c1", "c2", "c3")
		wantTTLs(t, s, map[string]int64{"c1": 500, "c2": 500, "c3": 1000})
	})
}

// A Sequential tool in the middle of an unbounded step runs alone: it
// waits for the first call, the third waits for it, and each keeps its
// own timeout.
func TestSequentialToolInTheMiddleKeepsEachTimeout(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		s := w.create(w.proc(), core.New(threeCalls(),
			clockedTool(w, "a", 300*time.Millisecond, nil), clockedTool(w, "b", 300*time.Millisecond, nil, core.Sequential()), clockedTool(w, "c", 300*time.Millisecond, nil), core.Name("test-agent")))
		runTurn(t, s)
		wantOK(t, s, "c1", "c2", "c3")
		wantTTLs(t, s, map[string]int64{"c1": 500, "c2": 1000, "c3": 1500})
	})
}

// A held-back call whose own timeout passes still ends unknown at its own
// timeout, not at the later frozen deadline that covers the calls ahead
// of it.
func TestHeldCallPastItsOwnTimeoutEndsUnknown(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		stuck := core.Tool("b", "never answers", func(ctx context.Context, _ struct{}) (string, error) {
			w.clock.Advance(20 * time.Millisecond) // its own timeout passes
			<-ctx.Done()
			return "", ctx.Err()
		}, core.Timeout(20*time.Millisecond), core.NoApproval())
		fast := func(name string) *core.ToolDef {
			return core.Tool(name, name, func(context.Context, struct{}) (string, error) { return name + " ok", nil }, core.Timeout(time.Hour), core.NoApproval())
		}
		s := w.create(w.proc(), core.New(threeCalls(), fast("a"), stuck, fast("c"), core.Parallelism(1), core.Name("test-agent")))
		runTurn(t, s)
		wantOK(t, s, "c1", "c3")
		if rs := results(t, s)["c2"]; len(rs) != 1 || rs[0].Status != journal.ToolUnknown || !strings.Contains(rs[0].Payload, "within 20ms") {
			t.Fatalf("b results = %+v, want one unknown after its own 20ms", rs)
		}
		wantTTLs(t, s, map[string]int64{"c1": 3600000, "c2": 3600020, "c3": 7200020})
	})
}

// A crash once c2's started mark lands, before c2's handler runs: the
// next process finds c2 maybe started and asks its
// Reconcile; a "not found" settles it only past its landing moment, its
// frozen deadline (which covers c1 ahead of it) plus the lease TTL, when
// it runs again. c3 has no mark, so it never started: by then its frozen
// deadline has passed, so it ends canceled and never runs.
func TestCrashMidSequenceRecoversEachCallByItsDeadline(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		var ran runs
		tool := func(name string) *core.ToolDef {
			return core.Tool(name, name, func(ctx context.Context, _ struct{}) (string, error) {
				ran.add(ctx)
				w.clock.Advance(300 * time.Millisecond)
				return name + " ok", nil
			}, core.Timeout(500*time.Millisecond), core.Reconcile(func(context.Context, string) (bool, string, error) { return false, "", nil }), core.NoApproval())
		}
		agent := func(m core.Model) *core.Agent {
			return core.New(m, tool("a"), tool("b"), tool("c"), core.Parallelism(1), core.Name("test-agent"))
		}
		p := w.proc()
		marks := 0
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindStarted, "") {
				if marks++; marks == 2 {
					return crashAfter // c2's mark lands, then the process is gone
				}
			}
			return live
		}
		a := w.create(p, agent(threeCalls()))
		if _, err := a.Send(context.Background(), core.User("go")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		var at time.Time // the intents' At, as the storage holds them: the crashed process reads nothing
		for _, e := range mustEntries(t, w.open(agent(wefttest.Script()))) {
			if e.Kind == journal.KindTool && e.Phase == journal.PhaseIntent {
				at = e.At
			}
		}
		if ran.n() != 1 {
			t.Fatalf("%d calls ran before the crash, want 1", ran.n())
		}

		// Past c2's landing (At + 1s + the lease TTL).
		w.clock.Advance(at.Add(time.Second + recTTL + 100*time.Millisecond).Sub(w.clock.Now()))
		b := w.open(agent(wefttest.Script(wefttest.Say("done"))))
		wakeOK(t, b)
		rs := results(t, b)
		if len(rs["c2"]) != 1 || rs["c2"][0].Status != journal.ToolOK || rs["c2"][0].Attempt != 2 {
			t.Fatalf("c2 results = %+v, want ok at attempt 2", rs["c2"])
		}
		if len(rs["c3"]) != 1 || rs["c3"][0].Status != journal.ToolCanceled || rs["c3"][0].Attempt != 1 {
			t.Fatalf("c3 results = %+v, want canceled at attempt 1 (never started, past its deadline)", rs["c3"])
		}
		if ran.n() != 2 || turnEnds(b) != 1 {
			t.Fatalf("%d runs, %d turn ends; want 2, 1", ran.n(), turnEnds(b))
		}
	})
}

// A crash after c1's result lands, with frozen deadlines that outlast the
// lease (L3): c2 and c3 have no started mark, so they never
// started. The next process dispatches each again, Never as they are,
// under a new attempt and within the deadline its first intent froze; no
// Reconcile is asked and nothing ends unknown.
func TestCrashMidSequenceRedispatchesCallsThatNeverStarted(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		var ran runs
		var asked atomic.Int32
		tool := func(name string) *core.ToolDef {
			return core.Tool(name, name, func(ctx context.Context, _ struct{}) (string, error) {
				ran.add(ctx)
				return name + " ok", nil
			}, core.Timeout(time.Hour), core.Reconcile(func(context.Context, string) (bool, string, error) {
				asked.Add(1)
				return false, "", nil
			}), core.NoApproval())
		}
		agent := func(m core.Model) *core.Agent {
			return core.New(m, tool("a"), tool("b"), tool("c"), core.Parallelism(1), core.Name("test-agent"))
		}
		p := w.proc()
		p.kill = func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindTool, journal.PhaseResult) {
				return crashAfter // c1's result lands, then the process is gone
			}
			return live
		}
		a := w.create(p, agent(threeCalls()))
		if _, err := a.Send(context.Background(), core.User("go")); err != nil {
			t.Fatal(err)
		}
		crashWake(t, a, p)
		before := intentTTLs(t, w.open(agent(wefttest.Script()))) // the crashed process reads nothing
		w.lapse()
		b := w.open(agent(wefttest.Script(wefttest.Say("done"))))
		wakeOK(t, b)
		rs := results(t, b)
		for _, id := range []string{"c2", "c3"} {
			if len(rs[id]) != 1 || rs[id][0].Status != journal.ToolOK || rs[id][0].Attempt != 2 {
				t.Fatalf("%s results = %+v, want ok at attempt 2", id, rs[id])
			}
		}
		if ran.n() != 3 || asked.Load() != 0 || turnEnds(b) != 1 {
			t.Fatalf("%d runs, %d reconcile asks, %d turn ends; want 3, 0, 1", ran.n(), asked.Load(), turnEnds(b))
		}
		after := attemptTTLs(t, b, 2)
		lapsed := (recTTL + time.Second).Milliseconds()
		for _, id := range []string{"c2", "c3"} {
			if after[id] > before[id]-lapsed {
				t.Fatalf("%s re-dispatch ttl_ms %d, want within the frozen deadline (%d - %d lapsed)", id, after[id], before[id], lapsed)
			}
		}
	})
}
