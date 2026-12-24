package core_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// progressEvents runs agt on a prompt and returns every event it yielded.
func progressEvents(t *testing.T, agt *core.Agent) []core.Event {
	t.Helper()
	var evs []core.Event
	for ev, err := range agt.Stream(context.Background(), core.Prompt("go")).Events() {
		if err != nil {
			t.Fatal(err)
		}
		evs = append(evs, ev)
	}
	return evs
}

// ReportProgress emits one ToolProgress per report, from the handler or
// a goroutine of it, between the call's ToolStart and ToolFinish, in
// Seq order with the run's other events; a report after the call ended,
// one outside a call, one of an inner call (seam.CallTool) and one whose
// data does not encode emit nothing.
func TestReportProgress(t *testing.T) {
	var late atomic.Pointer[context.Context]
	inner := core.New(wefttest.Script(), core.Tool("x", "", func(ctx context.Context, _ struct{}) (string, error) {
		core.ReportProgress(ctx, "inner")
		return "", nil
	}, core.NoApproval()))
	work := core.Tool("work", "", func(ctx context.Context, _ struct{}) (string, error) {
		core.ReportProgress(ctx, map[string]int{"done": 1, "of": 2})
		done := make(chan struct{})
		go func() { core.ReportProgress(ctx, "from a goroutine"); close(done) }()
		<-done
		core.ReportProgress(ctx, func() {}) // does not encode: dropped
		if _, err := seam.CallTool(ctx, inner, core.ToolCallPart{ID: "i1", Name: "x", Args: json.RawMessage(`{}`)}); err != nil {
			return "", err
		}
		late.Store(&ctx)
		return "ok", nil
	}, core.NoApproval())
	// A report on the call's context once its ToolFinish is out (here
	// from a Tap that sees the finish, while the run goes on) is dropped.
	tap := core.Tap(func(_ context.Context, ev core.Event) {
		if f, ok := ev.(core.ToolFinish); ok && f.CallID == "c1" {
			core.ReportProgress(*late.Load(), "after the call")
		}
	})
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "work"}), wefttest.Say("done")), work, tap)
	evs := progressEvents(t, agt)
	core.ReportProgress(context.Background(), "outside")
	core.ReportProgress(nil, "nil ctx") //nolint:staticcheck // a nil ctx is a no-op too

	var got []string
	var start, finish, last int64
	for _, ev := range evs {
		switch e := ev.(type) {
		case core.ToolStart:
			start = e.Seq
		case core.ToolFinish:
			finish = e.Seq
		case core.ToolProgress:
			if e.CallID != "c1" || e.Name != "work" || e.Seq <= last {
				t.Errorf("progress %+v (last seq %d)", e, last)
			}
			last = e.Seq
			got = append(got, string(e.Data))
		}
	}
	want := []string{`{"done":1,"of":2}`, `"from a goroutine"`}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("progress = %q, want %q", got, want)
	}
	if start >= last || last >= finish {
		t.Errorf("progress at seq %d, outside the call's ToolStart %d and ToolFinish %d", last, start, finish)
	}
}

// A Subagent's child reports reach the parent's stream inside Nested.
func TestReportProgressFromASubagent(t *testing.T) {
	child := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "k1", Name: "step"}), wefttest.Say("child done")),
		core.Tool("step", "", func(ctx context.Context, _ struct{}) (string, error) {
			core.ReportProgress(ctx, 50)
			return "ok", nil
		}, core.NoApproval()))
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "delegate", Args: `{"prompt":"go"}`}), wefttest.Say("done")),
		core.Subagent("delegate", "Delegate.", child, core.NoApproval()))
	var nested int
	for _, ev := range progressEvents(t, agt) {
		if n, ok := ev.(core.Nested); ok {
			if p, ok := n.Event.(core.ToolProgress); ok && string(p.Data) == "50" && n.CallID == "c1" {
				nested++
			}
		}
	}
	if nested != 1 {
		t.Errorf("nested progress events = %d, want 1", nested)
	}
}

// ToolProgress round-trips the wire like every event, and StripContent
// empties its data.
func TestToolProgressWire(t *testing.T) {
	ev := core.ToolProgress{RunID: "r", Seq: 3, CallID: "c", Name: "n", Data: json.RawMessage(`{"pct":10}`)}
	b, err := json.Marshal(ev)
	if err != nil {
		t.Fatal(err)
	}
	if string(b) != `{"type":"tool_progress","run_id":"r","seq":3,"call_id":"c","name":"n","data":{"pct":10}}` {
		t.Errorf("wire = %s", b)
	}
	back, err := core.UnmarshalEvent(b)
	if p, ok := back.(core.ToolProgress); err != nil || !ok || p.Seq != 3 || string(p.Data) != `{"pct":10}` {
		t.Errorf("UnmarshalEvent = %#v, %v", back, err)
	}
	if s := core.StripContent(ev).(core.ToolProgress); s.Data != nil || s.CallID != "c" || s.Seq != 3 {
		t.Errorf("StripContent = %+v", s)
	}
}

// Data longer than the call's result cap (MaxResultBytes, the agent's
// default 64 KiB) is dropped, counted: the event carries no Data and
// DroppedBytes its encoded length. JSON cut short would not be JSON.
func TestReportProgressOverTheCap(t *testing.T) {
	work := core.Tool("work", "", func(ctx context.Context, _ struct{}) (string, error) {
		core.ReportProgress(ctx, "0123456789")   // 12 bytes encoded: kept
		core.ReportProgress(ctx, "0123456789ab") // 14 bytes: over 12
		return "ok", nil
	}, core.MaxResultBytes(12), core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "work"}), wefttest.Say("done")), work)
	var got []core.ToolProgress
	for _, ev := range progressEvents(t, agt) {
		if p, ok := ev.(core.ToolProgress); ok {
			got = append(got, p)
		}
	}
	if len(got) != 2 || string(got[0].Data) != `"0123456789"` || got[0].DroppedBytes != 0 ||
		got[1].Data != nil || got[1].DroppedBytes != 14 {
		t.Fatalf("progress = %+v, want the first kept and the second dropped (14 bytes)", got)
	}
	b, _ := json.Marshal(got[1])
	if string(b) != `{"type":"tool_progress","run_id":"`+got[1].RunID+`","seq":`+fmt.Sprint(got[1].Seq)+`,"call_id":"c1","name":"work","data":null,"dropped_bytes":14}` {
		t.Errorf("wire = %s", b)
	}
}

// A host serving a call itself (seam.ServeCallGated, as weft/thread
// does) receives the call's progress through seam.WithProgress: with
// Seq 0 and the RunID of the Call, until the served call returns, and
// never an inner call's (the sink is not inherited by a call the
// handler dispatches).
func TestReportProgressServed(t *testing.T) {
	var late atomic.Pointer[context.Context]
	inner := core.New(wefttest.Script(), core.Tool("x", "", func(ctx context.Context, _ struct{}) (string, error) {
		core.ReportProgress(ctx, "inner")
		return "", nil
	}, core.NoApproval()))
	agt := core.New(wefttest.Script(), core.Tool("work", "", func(ctx context.Context, _ struct{}) (string, error) {
		core.ReportProgress(ctx, 1)
		if _, err := seam.ServeCallAs(ctx, inner, core.ToolCallPart{ID: "i1", Name: "x", Args: json.RawMessage(`{}`)}, core.Call{IdempotencyKey: "k-inner"}); err != nil {
			return "", err
		}
		core.ReportProgress(ctx, 2)
		late.Store(&ctx)
		return "ok", nil
	}, core.MaxResultBytes(64), core.NoApproval()))
	var got []core.ToolProgress
	ctx := seam.WithProgress(context.Background(), func(p core.ToolProgress) { got = append(got, p) })
	set, err := seam.ReadTools(agt)
	if err != nil {
		t.Fatal(err)
	}
	out, err := seam.ServeCallGated(ctx, agt, set, core.ToolCallPart{ID: "c1", Name: "work", Args: json.RawMessage(`{}`)},
		core.Call{RunID: "turn-1", IdempotencyKey: "k"}, nil)
	if err != nil || out != "ok" {
		t.Fatalf("served = %q, %v", out, err)
	}
	core.ReportProgress(*late.Load(), 3) // the call returned: dropped
	if len(got) != 2 {
		t.Fatalf("progress = %+v, want two (1 and 2)", got)
	}
	for i, p := range got {
		if p.RunID != "turn-1" || p.Seq != 0 || p.CallID != "c1" || p.Name != "work" || string(p.Data) != fmt.Sprint(i+1) {
			t.Errorf("progress %d = %+v", i, p)
		}
	}
	// Without WithProgress a served call's report goes nowhere.
	if _, err := seam.ServeCallAs(context.Background(), agt, core.ToolCallPart{ID: "c2", Name: "work", Args: json.RawMessage(`{}`)}, core.Call{IdempotencyKey: "k2"}); err != nil {
		t.Fatal(err)
	}
}

// A host serving a Subagent call under a run id receives the child run's
// events through seam.WithNested, as the taps do; the sink is not the
// child's own calls', and a call with no run id is silent.
func TestSubagentEventsServed(t *testing.T) {
	grand := core.New(wefttest.Script(wefttest.Say("deep"), wefttest.Say("deep")), core.Name("grand"))
	kid := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "deeper", ID: "k1", Args: `{"prompt":"p"}`}), wefttest.Say("found"),
		wefttest.ToolCalls(wefttest.Call{Name: "deeper", ID: "k1", Args: `{"prompt":"p"}`}), wefttest.Say("found")),
		core.Subagent("deeper", "", grand, core.NoApproval()), core.Name("kid"))
	tapped := 0
	agt := core.New(wefttest.Script(), core.Subagent("ask", "", kid, core.NoApproval()), core.Tap(func(_ context.Context, ev core.Event) {
		if _, ok := ev.(core.Nested); ok {
			tapped++
		}
	}))
	call := core.ToolCallPart{ID: "c1", Name: "ask", Args: json.RawMessage(`{"prompt":"x"}`)}
	var got []core.Nested
	ctx := seam.WithNested(context.Background(), func(n core.Nested) { got = append(got, n) })
	if out, err := seam.ServeCallAs(ctx, agt, call, core.Call{RunID: "step-1"}); err != nil || out != "found" {
		t.Fatalf("served = %q, %v", out, err)
	}
	deeper := 0
	for _, n := range got {
		if n.RunID != "step-1" || n.CallID != "c1" || n.Seq != 0 {
			t.Fatalf("nested %+v", n)
		}
		if in, ok := n.Event.(core.Nested); ok && in.CallID == "k1" {
			deeper++
		}
	}
	if _, ok := got[len(got)-1].Event.(core.RunFinish); !ok || deeper == 0 || tapped != len(got) {
		t.Fatalf("%d nested events, %d of the grandchild, %d tapped, the last %+v", len(got), deeper, tapped, got[len(got)-1])
	}
	n := len(got)
	if _, err := seam.ServeCallAs(ctx, agt, call, core.Call{}); err != nil || len(got) != n || tapped != n {
		t.Fatalf("a silent call told %d events, %d tapped (%v)", len(got)-n, tapped-n, err)
	}
}

// A host that serves a call is told, once per child run, what the runs
// its handler and its middleware start spend, the runs under them
// included, whether or not the call names a run; a child that returns
// after the call did is not told. Served inside a run, the call counts in
// that run too, once.
func TestServedCallTellsItsUsage(t *testing.T) {
	spends := func(n int64, opts ...core.Option) *core.Agent {
		step := wefttest.Respond(func(r wefttest.Request) wefttest.Step {
			if r.HasTool("deeper") && len(r.Messages) == 1 {
				return wefttest.ToolCalls(wefttest.Call{Name: "deeper", ID: "k1", Args: `{"prompt":"p"}`}).WithUsage(core.Usage{InputTokens: n})
			}
			return wefttest.Say("found").WithUsage(core.Usage{InputTokens: n})
		})
		return core.New(wefttest.Script(slices.Repeat([]wefttest.Step{step}, 8)...), opts...)
	}
	args := json.RawMessage(`{"prompt":"x"}`)
	quick := core.Subagent("quick", "", spends(1000), core.NoApproval())
	layer := func(next core.ToolCaller) core.ToolCaller {
		return func(ctx context.Context, call core.ToolCallPart) (string, error) {
			if _, err := quick.Invoke(ctx, args); err != nil {
				return "", err
			}
			return next(ctx, call)
		}
	}
	release, returned := make(chan struct{}), make(chan struct{})
	agt := core.New(wefttest.Script(),
		core.Subagent("ask", "", spends(10, core.Subagent("deeper", "", spends(1), core.NoApproval())), core.WrapTools(layer), core.NoApproval()),
		core.Tool("late", "", func(ctx context.Context, _ struct{}) (string, error) {
			defer close(returned)
			<-release // the call has timed out
			return quick.Invoke(context.WithoutCancel(ctx), args)
		}, core.Timeout(200*time.Millisecond), core.NoApproval()))
	call := core.ToolCallPart{ID: "c1", Name: "ask", Args: args}
	for _, runID := range []string{"step-1", ""} {
		var got []int64
		ctx := seam.WithUsage(context.Background(), func(u core.Usage) { got = append(got, u.InputTokens) })
		if out, err := seam.ServeCallAs(ctx, agt, call, core.Call{RunID: runID}); err != nil || out != "found" {
			t.Fatalf("served = %q, %v", out, err)
		}
		if !slices.Equal(got, []int64{1000, 21}) {
			t.Fatalf("run id %q: told %v, want the middleware's 1000, then the child's 21", runID, got)
		}
	}

	var told atomic.Int64
	ctx := seam.WithUsage(context.Background(), func(core.Usage) { told.Add(1) })
	if _, err := seam.ServeCallAs(ctx, agt, core.ToolCallPart{ID: "c2", Name: "late", Args: json.RawMessage(`{}`)}, core.Call{RunID: "step-2"}); err == nil {
		t.Fatal("the late call answered before its Timeout")
	}
	close(release)
	<-returned
	if n := told.Load(); n != 0 {
		t.Fatalf("told %d times of a child that returned after the call", n)
	}

	var host int64
	outer := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "serve", ID: "o1", Args: `{}`}), wefttest.Say("ok")),
		core.Tool("serve", "", func(ctx context.Context, _ struct{}) (string, error) {
			return seam.ServeCallAs(seam.WithUsage(ctx, func(u core.Usage) { host += u.InputTokens }), agt, call, core.Call{RunID: "step-3"})
		}, core.NoApproval()))
	res, err := outer.Generate(context.Background(), core.Prompt("go"))
	if err != nil {
		t.Fatal(err)
	}
	if sub := res.Steps[0].SubagentUsage["o1"].InputTokens; host != 1021 || sub != 1021 {
		t.Fatalf("the host was told %d, the run counts %d, want 1021 each", host, sub)
	}
}
