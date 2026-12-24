package wefttest

import (
	"context"
	"testing"

	"github.com/weftbase/weft/core"
)

// SteerAt delivers its messages at its step's drain point only: a run
// whose step 0 calls a tool and whose step 1 answers sees the steer in
// step 1's request and nowhere else.
func TestSteerAtDeliversAtItsStepOnly(t *testing.T) {
	noop := core.Tool("noop", "", func(_ context.Context, _ struct{}) (string, error) { return "", nil }, core.NoApproval())
	for _, tc := range []struct {
		step int
		want int // messages in the second request
	}{
		{step: 0, want: 4}, // prompt, assistant call, tool result, steer
		{step: 1, want: 3}, // step 1 is final: a delivery there would redirect; none at step 0
		{step: 2, want: 3},
	} {
		model := Script(ToolCalls(Call{Name: "noop"}), Say("done"), Say("redirected"))
		res, err := core.New(model, noop).Generate(context.Background(), core.Prompt("x"), SteerAt(tc.step, core.User("metric")))
		if err != nil {
			t.Fatalf("step %d: %v", tc.step, err)
		}
		reqs := model.Requests()
		if got := len(reqs[1].Messages); got != tc.want {
			t.Errorf("SteerAt(%d): second request has %d messages, want %d", tc.step, got, tc.want)
		}
		if tc.step == 1 {
			// A steer at the final step redirects the run into one more.
			if len(reqs) != 3 || res.Text() != "redirected" {
				t.Errorf("SteerAt(1): %d requests, text %q; want the final-step steer to redirect", len(reqs), res.Text())
			}
		}
	}
}

// SteerAt copies the caller's messages: rewriting the slice after the
// call changes nothing the run receives, and a delivery is a fresh copy
// for every run.
func TestSteerAtCopies(t *testing.T) {
	msgs := []core.Message{core.User("left")}
	opt := SteerAt(0, msgs...)
	msgs[0] = core.User("right")
	noop := core.Tool("noop", "", func(_ context.Context, _ struct{}) (string, error) { return "", nil }, core.NoApproval())
	for run := range 2 {
		model := Script(ToolCalls(Call{Name: "noop"}), Say("done"))
		res, err := core.New(model, noop).Generate(context.Background(), core.Prompt("x"), opt)
		if err != nil {
			t.Fatal(err)
		}
		if m := res.Messages[3]; m.Role != core.RoleUser || m.Text() != "left" {
			t.Fatalf("run %d: message 3 = %+v, want the steer as registered", run, m)
		}
		res.Messages[3].Content = nil // must not reach the next run
	}
}

// SteerAt wires into a run end to end: a step-0 steer reaches the next
// model request's transcript, after the tool message.
func TestSteerAtSteersARun(t *testing.T) {
	model := Script(ToolCalls(Call{Name: "noop"}), Say("done"))
	noop := core.Tool("noop", "", func(_ context.Context, _ struct{}) (string, error) { return "", nil }, core.NoApproval())
	res, err := core.New(model, noop).Generate(context.Background(), core.Prompt("x"), SteerAt(0, core.User("switch to metric units")))
	if err != nil {
		t.Fatal(err)
	}
	if n := len(res.Messages); n != 5 {
		t.Fatalf("transcript = %d messages, want 5 (steer included)", n)
	}
	if m := res.Messages[3]; m.Role != core.RoleUser || m.Text() != "switch to metric units" {
		t.Errorf("message 3 = %+v, want the steer after the tool message", m)
	}
	if reqs := model.Requests(); len(reqs) != 2 {
		t.Errorf("model called %d times, want the drain to spend another step", len(reqs))
	}
}
