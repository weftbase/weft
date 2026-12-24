package seam_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// seam.CallTool reaches the agent's tool through core's registered
// implementation: its result, and an unknown tool's error.
func TestCallTool(t *testing.T) {
	echo := core.Tool("echo", "Echo.", func(_ context.Context, in struct {
		Msg string `json:"msg"`
	}) (string, error) {
		return "echo: " + in.Msg, nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(), echo)

	out, err := seam.CallTool(context.Background(), agt, core.ToolCallPart{ID: "c1", Name: "echo", Args: []byte(`{"msg":"hi"}`)})
	if err != nil || out != "echo: hi" {
		t.Fatalf("CallTool = %q, %v; want %q, nil", out, err, "echo: hi")
	}
	got, gotErr := seam.CallTool(context.Background(), agt, core.ToolCallPart{ID: "c2", Name: "missing", Args: []byte(`{}`)})
	if !errors.Is(gotErr, core.ErrNoSuchTool) || got != "" {
		t.Fatalf("CallTool(missing) = %q, %v; want \"\", an error matching ErrNoSuchTool", got, gotErr)
	}
}

// seam.DecisionOf reads back every field of each Decision constructor,
// and an edit's arguments as a copy.
func TestDecisionOf(t *testing.T) {
	args := []byte(`{"a":1}`)
	cases := []struct {
		d       core.Decision
		outcome core.Outcome
		text    string
		args    string
	}{
		{core.ApproveToolCall("c1"), core.OutcomeApprove, "", ""},
		{core.DenyToolCall("c1", "no"), core.OutcomeDeny, "no", ""},
		{core.EditToolCall("c1", args), core.OutcomeEdit, "", `{"a":1}`},
		{core.ResolveToolCall("c1", "done"), core.OutcomeResolve, "done", ""},
		{core.ResolveToolCallError("c1", "bad"), core.OutcomeResolveError, "bad", ""},
	}
	for _, tc := range cases {
		id, outcome, text, got := seam.DecisionOf(tc.d)
		if id != "c1" || outcome != tc.outcome || text != tc.text || string(got) != tc.args {
			t.Errorf("DecisionOf(%s) = %q, %q, %q, %s", tc.outcome, id, outcome, text, got)
		}
		if tc.outcome == core.OutcomeEdit {
			got[0] = 'X'
			if _, _, _, again := seam.DecisionOf(tc.d); string(again) != `{"a":1}` {
				t.Errorf("an edit's arguments are not a copy: %s", again)
			}
		}
	}
	if id, outcome, _, _ := seam.DecisionOf(core.Decision{}); id != "" || outcome != "" {
		t.Errorf("the zero Decision = %q, %q", id, outcome)
	}
}

// seam.CheckToolInput decodes as dispatch does: a typed tool refuses
// arguments of the wrong type (ErrInvalidToolInput naming the field),
// the agent's StrictInput refuses an undeclared field, and a RawTool
// takes any arguments.
func TestCheckToolInput(t *testing.T) {
	type in struct {
		OrderID string `json:"order_id"`
	}
	typed := core.Tool("lookup", "Look up.", func(context.Context, in) (string, error) { return "", nil }, core.NoApproval())
	raw := core.RawTool("raw", "Raw.", &core.Schema{Type: "object"}, func(context.Context, json.RawMessage) (string, error) { return "", nil }, core.NoApproval())
	agt := core.New(wefttest.Script(), typed, raw)
	strict := core.New(wefttest.Script(), typed, core.StrictInput())

	if err := seam.CheckToolInput(agt, typed, []byte(`{"order_id":"7"}`)); err != nil {
		t.Fatalf("valid arguments: %v", err)
	}
	err := seam.CheckToolInput(agt, typed, []byte(`{"order_id":5}`))
	if !errors.Is(err, core.ErrInvalidToolInput) || !strings.Contains(err.Error(), "order_id") {
		t.Fatalf("a number for a string field = %v; want ErrInvalidToolInput naming order_id", err)
	}
	if err := seam.CheckToolInput(agt, typed, []byte(`{"order_id":"7","x":1}`)); err != nil {
		t.Fatalf("an undeclared field without StrictInput: %v", err)
	}
	if err := seam.CheckToolInput(strict, typed, []byte(`{"order_id":"7","x":1}`)); !errors.Is(err, core.ErrInvalidToolInput) {
		t.Fatalf("an undeclared field under the agent's StrictInput = %v; want ErrInvalidToolInput", err)
	}
	if err := seam.CheckToolInput(agt, raw, []byte(`{"anything":[1,2]}`)); err != nil {
		t.Fatalf("a RawTool: %v", err)
	}
}

// A host told of the goroutines of a call (seam.WithRunning) can wait for a
// handler its call left behind at the tool's Timeout.
func TestWithRunning(t *testing.T) {
	goOn := make(chan struct{})
	slow := core.Tool("slow", "Slow.", func(context.Context, struct{}) (string, error) {
		<-goOn
		return "late", nil
	}, core.Timeout(100*time.Millisecond), core.NoApproval())
	var started int
	ended := make(chan struct{}, 1)
	ctx := seam.WithRunning(context.Background(), func() func() {
		started++
		return func() { ended <- struct{}{} }
	})
	agt := core.New(wefttest.Script(), slow)
	if out, err := seam.ServeCallAs(ctx, agt, core.ToolCallPart{ID: "c1", Name: "slow", Args: []byte(`{}`)}, core.Call{RunID: "r1"}); err == nil {
		t.Fatalf("ServeCallAs = %q, want the timeout's error", out)
	}
	if started != 1 || len(ended) != 0 {
		t.Fatalf("after the call: %d goroutines started, %d ended; want 1, 0", started, len(ended))
	}
	close(goOn)
	<-ended
	seam.Running(context.Background())() // no host: nothing
}
