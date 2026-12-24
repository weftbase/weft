package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// wantTurnEnd checks that turn has exactly one weft.thread.turn.end
// among rs, that its state is the one Wait and State read, and that it
// holds the reason and the cause codes and no text.
func wantTurnEnd(t *testing.T, rs []threadRecord, turn *thread.Turn, state thread.TurnState, reason string, causes ...string) {
	t.Helper()
	var ends []threadRecord
	for _, r := range ofKind(rs, "turn.end") {
		if r.run == turn.ID() {
			ends = append(ends, r)
		}
	}
	if len(ends) != 1 {
		t.Fatalf("%d turn.end records of the turn, want 1 (kinds %v)", len(ends), kinds(rs))
	}
	r := ends[0]
	if got := stateNow(turn); got != state || r.str("state") != got.String() || r.str("reason") != reason {
		t.Errorf("record %v; want state %s (the turn reads %s) and reason %q", r.body, state, got, reason)
	}
	var got []string
	cs, _ := r.body["causes"].([]any)
	for _, c := range cs {
		got = append(got, fmt.Sprint(c))
	}
	if !slices.Equal(got, causes) {
		t.Errorf("causes %v, want %v", got, causes)
	}
	if b, _ := json.Marshal(r.body); r.body["content"] != nil || strings.Contains(string(b), "SECRET") {
		t.Errorf("the record holds content: %s", b)
	}
}

// Every way a turn ends is one weft.thread.turn.end on every destination,
// with content or without, in the state the turn itself reads.
func TestThreadRecordsTurnEnd(t *testing.T) {
	failing := func(err error) core.Model { return wefttest.Script(wefttest.Fail(err)) }
	type row struct {
		name   string
		model  core.Model
		opts   []core.Option
		state  thread.TurnState
		reason string
		causes []string
	}
	rows := []row{
		{name: "answered", model: wefttest.Script(wefttest.Say("SECRET answer")), state: thread.TurnAnswered},
		{name: "model error", model: failing(errors.New("provider: SECRET")), state: thread.TurnFailed, reason: "model_error"},
		{name: "named model error", model: failing(fmt.Errorf("SECRET: %w", core.ErrContextOverflow)), state: thread.TurnFailed,
			reason: "model_error", causes: []string{"context_overflow"}},
		{name: "a StopWhen panic", model: wefttest.Script(lookups(0, 2)...), state: thread.TurnFailed, reason: "model_error", causes: []string{"run_panicked"},
			opts: []core.Option{lookupTool(), core.StopWhen(core.StopFunc(func([]core.StepRecord) bool { panic("SECRET") }))}},
		{name: "max steps", model: wefttest.Script(lookups(0, 20)...), opts: []core.Option{lookupTool(), core.MaxSteps(2)}, state: thread.TurnFailed, reason: "max_steps"},
	}
	for _, g := range guardCases {
		rows = append(rows, row{name: g.name, model: wefttest.Script(lookups(0, 20)...), opts: []core.Option{g.toolOf(), g.opt}, state: thread.TurnFailed, reason: g.reason})
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			ctx := context.Background()
			rp := newRecPipe(t)
			s := mustCreate(t, ctx, thread.Memory(), rp.agent(r.model, r.opts...))
			turn, err := s.Send(ctx, core.User("SECRET question"))
			if err != nil {
				t.Fatal(err)
			}
			_, _ = wait(t, turn)
			idle(t, ctx, s)
			rp.shutdown(t, s)
			for _, c := range []*recCapture{rp.local, rp.on, rp.off} {
				wantTurnEnd(t, c.records(t), turn, r.state, r.reason, r.causes...)
			}
		})
	}
}

// A running turn that is canceled and a queued one that is dropped before
// it starts end with one record each, in the words TurnState has for them.
func TestThreadRecordsTurnEndCanceled(t *testing.T) {
	ctx := context.Background()
	rp := newRecPipe(t)
	tool, r := blockingTool()
	s := mustCreate(t, ctx, thread.Memory(), rp.agent(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"})), tool))
	running, err := s.Send(ctx, core.User("long"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	queued, err := s.Send(ctx, core.User("later"))
	if err != nil {
		t.Fatal(err)
	}
	for _, turn := range []*thread.Turn{queued, running} {
		if err := turn.Cancel(ctx); err != nil {
			t.Fatal(err)
		}
	}
	r.open()
	_, _ = wait(t, running)
	_, _ = wait(t, queued)
	idle(t, ctx, s)
	rp.shutdown(t, s)
	rs := rp.local.records(t)
	wantTurnEnd(t, rs, running, thread.TurnCanceled, "canceled")
	wantTurnEnd(t, rs, queued, thread.TurnDropped, "canceled")
}
