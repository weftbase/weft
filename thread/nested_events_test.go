package thread_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// The run a Subagent call starts in a session is told live, as a plain
// run tells it: each of its events in a Nested with Seq 0, between the
// call's ToolStart and ToolFinish, to the agent's taps and to the
// readers of the turn's events. Nothing of it is stored: a read that
// begins later gets none.
func TestSubagentEventsAreLive(t *testing.T) {
	ctx := context.Background()
	kid := core.New(wefttest.Script(wefttest.Say("found")), core.Name("kid"))
	var tapped []core.Event
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "ask", ID: "c1", Args: `{"prompt":"look"}`}), wefttest.Say("done")),
		core.Subagent("ask", "Asks.", kid, core.NoApproval()), core.Name("test-agent"),
		core.Tap(func(_ context.Context, ev core.Event) { tapped = append(tapped, ev) })))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	live, done := follow(turn.Events(ctx))
	threadtest.WaitListening(t, turn)
	wakeOK(t, s)
	read := collectEvents(t, live, done)

	child := []string{"RunStart", "StepStart", "TextDelta", "StepFinish", "RunFinish"}
	nested := func(evs []core.Event, run func(core.Nested) bool) (in []string, around bool) {
		var started, finished bool
		around = true
		for _, ev := range evs {
			switch e := ev.(type) {
			case core.ToolStart:
				started = true
			case core.ToolFinish:
				finished = true
			case core.Nested:
				around = around && started && !finished && e.Seq == 0 && e.CallID == "c1" && run(e)
				in = append(in, reflect.TypeOf(e.Event).Name())
			}
		}
		return in, around
	}
	if in, ok := nested(tapped, func(core.Nested) bool { return true }); !ok || !reflect.DeepEqual(in, child) {
		t.Errorf("Tap got %v (in place: %v), want %v inside the call", in, ok, child)
	}
	var evs []core.Event
	for _, ev := range read {
		if _, ok := ev.Event.(core.Nested); ok && ev.Seq != 0 {
			t.Errorf("a live event has Seq %d", ev.Seq)
		}
		evs = append(evs, ev.Event)
	}
	if in, ok := nested(evs, func(n core.Nested) bool { return n.RunID == turn.ID() }); !ok || !reflect.DeepEqual(in, child) {
		t.Errorf("Turn.Events yielded %v (in place: %v), want %v inside the call, of the turn's run", in, ok, child)
	}
	for ev, err := range turn.Events(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := ev.Event.(core.Nested); ok {
			t.Fatalf("a later read got %+v", ev.Event)
		}
	}
}
