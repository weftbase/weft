package thread_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// loopTurns is a parent model's script that calls the subagent in every
// turn (the reviewer's loop): n turns of a subagent call, then "started".
func loopTurns(n int) []func(core.ModelRequest) wefttest.Step {
	var out []func(core.ModelRequest) wefttest.Step
	for range n {
		out = append(out, calls(subagentCall("h1")), say("started"))
	}
	return out
}

// boundRig is newControlRig on one clock for the store and the Storage,
// so a child's answer makes its parent due on the clock WaitIdle reads.
func boundRig(t *testing.T, m core.Model, child *thread.Definition, hopts []thread.SubagentOption, dopts ...thread.DefineOption) (*controlRig, journal.Store, *threadtest.Clock) {
	t.Helper()
	clk := newFakeClock()
	js := memstore.New(clk.Now)
	r := &controlRig{ctx: t.Context(), st: over(t, js, thread.WithClock(clk))}
	r.def = mustDefineAs(t, "lead", core.New(m), append([]thread.DefineOption{thread.Subagent("research", "Research a question.", child, hopts...)}, dopts...)...)
	r.worker = mustWorker(t, r.st, r.def)
	threadtest.RunWorker(t, r.worker)
	r.s = r.start(t, "s1")
	return r, js, clk
}

// gatedChildren is a subagent definition whose every child asks a person
// to approve one refund, then answers: each child ends when the test
// approves it, so it answers a parent at rest, never mid-turn.
func gatedChildren(t *testing.T, n int) *thread.Definition {
	t.Helper()
	var script []wefttest.Step
	for range n {
		script = append(script, wefttest.ToolCalls(wefttest.Call{ID: "r1", Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("final"))
	}
	return mustDefineAs(t, "researcher", core.New(wefttest.Script(script...), quorumRefundTool(&ranLog{}, 1)))
}

// approveAll approves the children's approvals one by one, each time
// letting the parent run, until none is open; it returns how many.
func approveAll(t *testing.T, r *controlRig, w ...*thread.Worker) int {
	t.Helper()
	n := 0
	for range 40 {
		got := approveChildren(t, r, r.s)
		for _, x := range w {
			threadtest.WaitIdle(t, x)
		}
		if got == 0 {
			return n
		}
		n += got
	}
	t.Fatal("approvals never ran out")
	return n
}

// noteReasons counts the inbox notes of k in js by reason.
func noteReasons(t *testing.T, js journal.Store, k thread.SessionKey) map[string]int {
	t.Helper()
	recs, err := js.Read(context.Background(), k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]int{}
	for _, r := range recs {
		var h journal.NoteHead
		if r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && json.Unmarshal(r.Head, &h) == nil {
			out[h.Reason]++
		}
	}
	return out
}

// A model that calls its NotifyWhenDone subagent again in every turn a
// delivery starts is stopped by MaxDeliveredTurns: one person's Send
// starts the first turn and deliveries start the next n; the answer
// that would start turn n+2 is kept as a child_undelivered note, and no
// turn starts. The default bound is 8. A person's Send resets the count.
func TestNotifyWhenDoneLoopIsBounded(t *testing.T) {
	for _, c := range []struct {
		name string
		opts []thread.DefineOption
		n    int
	}{{"default", nil, thread.DefaultMaxDeliveredTurns}, {"MaxDeliveredTurns(2)", []thread.DefineOption{thread.MaxDeliveredTurns(2)}, 2}} {
		t.Run(c.name, func(t *testing.T) {
			m := play(loopTurns(40)...)
			r, js, _ := boundRig(t, m, gatedChildren(t, 40), notify, c.opts...)
			r.send(t, r.s, "start")
			approveAll(t, r)
			if got := turnsOf(t, r.s); got != c.n+1 {
				t.Fatalf("turns %d, want %d: one sent, %d delivered", got, c.n+1, c.n)
			}
			if got := noteReasons(t, js, r.s.Key())["child_undelivered"]; got != 1 {
				t.Fatalf("child_undelivered notes %d, want 1", got)
			}
			r.send(t, r.s, "again")
			approveAll(t, r)
			if got := turnsOf(t, r.s); got != 2*(c.n+1) {
				t.Fatalf("after a person's Send: turns %d, want %d", got, 2*(c.n+1))
			}
			if got := noteReasons(t, js, r.s.Key())["child_undelivered"]; got != 2 {
				t.Fatalf("after a person's Send: child_undelivered notes %d, want 2", got)
			}
		})
	}
}

// At the bound nothing is sent: the answer kept as child_undelivered
// asks the model nothing, so the model saw exactly the n delivered
// notices, each as the input of its turn, and no request after the last
// delivered turn's answer.
func TestDeliveryBoundSendsNothing(t *testing.T) {
	const n = 2
	m := play(loopTurns(10)...)
	r, js, _ := boundRig(t, m, gatedChildren(t, 10), notify, thread.MaxDeliveredTurns(n))
	r.send(t, r.s, "start")
	approveAll(t, r)
	if got := noteReasons(t, js, r.s.Key())["child_undelivered"]; got != 1 {
		t.Fatalf("child_undelivered notes %d, want 1", got)
	}
	reqs := m.requests()
	if len(reqs) != 2*(n+1) {
		t.Fatalf("model requests %d, want %d: two per turn, none for the undelivered answer", len(reqs), 2*(n+1))
	}
	notices := 0
	for _, req := range reqs {
		last := req.Messages[len(req.Messages)-1]
		if last.Role == core.RoleUser && strings.HasPrefix(last.Text(), "[weft] Subagent ") {
			notices++
		}
	}
	if notices != n {
		t.Fatalf("requests ending on a notice %d, want %d", notices, n)
	}
}

// The count is read from the records: two Workers in two processes on
// one store stop the loop at the same bound.
func TestNotifyWhenDoneLoopTwoWorkers(t *testing.T) {
	m := play(loopTurns(20)...)
	r, js, clk := boundRig(t, m, gatedChildren(t, 20), notify, thread.MaxDeliveredTurns(3))
	other := mustWorker(t, over(t, js, thread.WithClock(clk)), r.def)
	threadtest.RunWorker(t, other)
	r.send(t, r.s, "start")
	threadtest.WaitIdle(t, other)
	approveAll(t, r, other)
	if got := turnsOf(t, r.s); got != 4 {
		t.Fatalf("turns %d, want 4", got)
	}
	if got := noteReasons(t, js, r.s.Key())["child_undelivered"]; got != 1 {
		t.Fatalf("child_undelivered notes %d, want 1", got)
	}
}

// A compaction between delivered turns changes nothing of the count:
// it is derived from the turn starts, which a compaction keeps.
func TestNotifyWhenDoneLoopAcrossCompaction(t *testing.T) {
	m := play(loopTurns(10)...)
	r, js, _ := boundRig(t, m, gatedChildren(t, 5), notify, thread.MaxDeliveredTurns(2), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	r.send(t, r.s, "start")
	if n := approveChildren(t, r, r.s); n != 1 {
		t.Fatalf("approved %d, want 1", n)
	}
	if got := turnsOf(t, r.s); got != 2 {
		t.Fatalf("turns %d, want 2 (one delivered)", got)
	}
	plan, err := r.worker.Compact(r.ctx, r.s.Key())
	if err != nil || plan.Summary == "" {
		t.Fatalf("Compact = %+v, %v; want a compaction", plan, err)
	}
	approveChildren(t, r, r.s)
	if got := turnsOf(t, r.s); got != 3 {
		t.Fatalf("turns %d, want 3 (two delivered)", got)
	}
	approveChildren(t, r, r.s)
	if got := turnsOf(t, r.s); got != 3 {
		t.Fatalf("turns %d, want 3: the third delivery is past the bound", got)
	}
	if got := noteReasons(t, js, r.s.Key())["child_undelivered"]; got != 1 {
		t.Fatalf("child_undelivered notes %d, want 1", got)
	}
}

// Define refuses a negative MaxDeliveredTurns.
func TestMaxDeliveredTurnsRange(t *testing.T) {
	if _, err := thread.Define("lead", core.New(wefttest.Script()), thread.MaxDeliveredTurns(-1)); err == nil {
		t.Fatal("Define with MaxDeliveredTurns(-1) passed")
	}
}

// The status control of a NotifyWhenDone subagent's running task tells the
// model it will be notified; a plain Async subagent's reads as before.
func TestNotifyWhenDoneStatusSaysNotified(t *testing.T) {
	for _, n := range []bool{false, true} {
		child, _, _ := gatedChild(t)
		m := play(calls(subagentCall("h1")), calls(control("s1", "research_status", lastReceipt, "")), say("ok"))
		opts := []thread.SubagentOption{thread.Async(), thread.ModelControls(thread.ControlStatus), thread.ToolPolicy(core.NoApproval())}
		if n {
			opts = append(opts, thread.NotifyWhenDone())
		}
		r := newControlRig(t, memstore.New(time.Now), m, child, opts)
		r.send(t, r.s, "start")
		got, ok := resultOf(r.s, "s1")
		if !ok {
			t.Fatal("no status result")
		}
		says := strings.Contains(got.Content, "; you will be notified when it finishes")
		if says != n {
			t.Errorf("NotifyWhenDone %v: status %q", n, got.Content)
		}
	}
}
