package wefttest_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// A tool must read the same argument bytes from a replay as from the
// model, JSON or not.
func TestReplayKeepsArgumentBytes(t *testing.T) {
	for _, args := range []string{
		`{"q":"a < b & c > d"}`,
		`{"b":1, "a":[1,  2],"n":12345678901234567890}`,
		"{\n  \"q\": \"x\"\n}",
		`{"q":"\u003c \u2028"}`,
		"{\"q\":\"\u2028\"}",
		`{"q":`,
		`not json`,
		``,
	} {
		t.Run(args, func(t *testing.T) {
			dir := t.TempDir()
			step := func() wefttest.Step {
				return wefttest.Raw(core.ModelToolCall{ID: "c1", Name: "look", Args: json.RawMessage(args)}, core.ModelFinish{Reason: core.StopToolCalls})
			}
			req := core.ModelRequest{Messages: []core.Message{core.User("hi")}}
			if _, err := streamAll(t, wefttest.Record(t, dir, wefttest.Script(step())), req); err != nil {
				t.Fatalf("record: %v", err)
			}
			evs, err := streamAll(t, wefttest.Replay(t, dir), req)
			if err != nil || len(evs) != 2 {
				t.Fatalf("replay: %v, %v", evs, err)
			}
			if got := string(evs[0].(core.ModelToolCall).Args); got != args {
				t.Errorf("replayed arguments %q, want %q", got, args)
			}
		})
	}
}

// A run whose model sent broken arguments records and replays whole: the
// next request, which carries the call back, has a fixture too.
func TestRecordARunWithBrokenArguments(t *testing.T) {
	dir := t.TempDir()
	run := func(m core.Model) string {
		t.Helper()
		res, err := core.New(m, replayEcho).Generate(context.Background(), core.Prompt("hi"))
		if err != nil {
			t.Fatal(err)
		}
		return res.Text()
	}
	run(wefttest.Record(t, dir, wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "echo", Args: `{"msg":`}), wefttest.Say("done"))))
	if got := run(wefttest.Replay(t, dir)); got != "done" {
		t.Errorf("replay said %q", got)
	}
}

// Two recorded models of one test keep each other's fixtures.
func TestRecordTwoModelsInOneTest(t *testing.T) {
	dir := t.TempDir()
	ask := func(m core.Model, text string) string {
		t.Helper()
		evs, err := streamAll(t, m, core.ModelRequest{Messages: []core.Message{core.User(text)}})
		if err != nil {
			t.Fatal(err)
		}
		return textOf(evs)
	}
	a := wefttest.Record(t, dir, wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2")))
	b := wefttest.Record(t, dir, wefttest.Script(wefttest.Say("b1")))
	ask(a, "one")
	ask(b, "two")
	ask(a, "three")
	if n := len(fixtureFiles(t, dir)); n != 3 {
		t.Fatalf("%d fixtures, want 3", n)
	}
	m := wefttest.Replay(t, dir)
	if got := ask(m, "one") + ask(m, "two") + ask(m, "three"); got != "a1b1a2" {
		t.Errorf("replayed %s", got)
	}
}

// Code that tells errors apart decides the same on a replay.
func TestReplayKeepsWhatAnErrorIs(t *testing.T) {
	for _, sentinel := range []error{
		core.ErrContextOverflow, core.ErrModelRequestsDenied, core.ErrStreamIdle, core.ErrNoApprovalChoice,
		context.DeadlineExceeded, context.Canceled, io.ErrUnexpectedEOF,
	} {
		for _, err := range []error{sentinel, fmt.Errorf("vendor: status 400: %w (request r1)", sentinel)} {
			t.Run(err.Error(), func(t *testing.T) {
				dir := t.TempDir()
				req := core.ModelRequest{Messages: []core.Message{core.User("hi")}}
				_, _ = streamAll(t, wefttest.Record(t, dir, wefttest.Script(wefttest.Fail(err))), req)
				_, got := streamAll(t, wefttest.Replay(t, dir), req)
				if got == nil || !errors.Is(got, sentinel) || got.Error() != err.Error() {
					t.Errorf("replayed %v, want %v", got, err)
				}
			})
		}
	}
}

// Think before Hang: the reasoning arrives, then the call hangs.
func TestThinkThenHang(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var thought string
	var end error
	for ev, err := range wefttest.Script(wefttest.Think("plan", wefttest.Hang())).Stream(ctx, core.ModelRequest{}) {
		if err != nil {
			end = err
			break
		}
		thought += ev.(core.ModelReasoningDelta).Text
		cancel()
	}
	if thought != "plan" || !errors.Is(end, context.Canceled) {
		t.Errorf("reasoning %q, end %v; want \"plan\", then the context's error", thought, end)
	}
}
