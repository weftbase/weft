package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Define refuses subagents that do not say if starting them needs approval,
// names them all, and takes each choice; the controls need none.
func TestDefineRefusesASubagentWithoutAnApprovalChoice(t *testing.T) {
	kid, err := thread.Define("kid", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	define := func(opts ...thread.DefineOption) error {
		_, err := thread.Define("bot", core.New(wefttest.Script()), opts...)
		return err
	}
	open := thread.ToolPolicy(core.NoApproval())
	err = define(thread.Subagent("research", "", kid), thread.Subagent("write", "", kid, open), thread.Subagent("pay", "", kid, thread.Async()))
	if !errors.Is(err, core.ErrNoApprovalChoice) || !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("err = %v, want ErrNoApprovalChoice and ErrBadInput", err)
	}
	for _, s := range []string{`"research"`, `"pay"`, "NoApproval()", "RequireApproval()", "thread.ToolPolicy"} {
		if !strings.Contains(err.Error(), s) {
			t.Errorf("the refusal does not name %s: %v", s, err)
		}
	}
	if strings.Contains(err.Error(), `"write"`) {
		t.Errorf("the refusal names a subagent that chose: %v", err)
	}
	for _, p := range []core.CallPolicy{core.NoApproval(), core.RequireApproval(), core.RequireApprovers(2)} {
		if err := define(thread.Subagent("research", "", kid, thread.ToolPolicy(p), thread.Async(), thread.NotifyWhenDone(),
			thread.ModelControls(thread.ControlStatus, thread.ControlResult, thread.ControlSteer, thread.ControlCancel))); err != nil {
			t.Errorf("a subagent that chose is refused: %v", err)
		}
	}
	if err := define(thread.Subagent("research", "", kid, thread.ToolPolicy(core.NoApproval(), core.RequireApproval()))); err == nil {
		t.Error("a subagent with NoApproval and RequireApproval is taken")
	}
}

// A ToolSource that brings a tool without a choice fails the wake before
// it claims the session: the tool does not run, nothing is written and no
// restart is counted, and the message is answered once the source is
// repaired. A Run logs the refusal and stays alive.
func TestWakeRefusesAToolWithoutAnApprovalChoice(t *testing.T) {
	ran, chosen := 0, false
	refund := func(opts ...core.ToolOption) *core.ToolDef {
		return core.RawTool("refund", "", nil, func(context.Context, json.RawMessage) (string, error) { ran++; return "paid", nil }, opts...)
	}
	var log bytes.Buffer
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "refund", Args: `{}`}), wefttest.Say("done"))
	d, err := thread.Define("bot", core.New(model, core.Logger(slog.New(slog.NewTextHandler(&log, nil))), core.ToolSource(func() []*core.ToolDef {
		if chosen {
			return []*core.ToolDef{refund(core.NoApproval())}
		}
		return []*core.ToolDef{refund()}
	})))
	if err != nil {
		t.Fatal(err)
	}
	st := thread.Memory()
	defer func() { _ = st.Close() }()
	w, err := thread.NewWorker(st, d)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(t.Context(), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	head := func() uint64 {
		t.Helper()
		status, err := s.Status(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		return uint64(status.Head)
	}
	before := head()
	for range 6 { // more than MaxRestarts allows
		if again, err := w.Wake(t.Context(), s.Key()); again || !errors.Is(err, core.ErrNoApprovalChoice) || !strings.Contains(err.Error(), `"refund"`) {
			t.Fatalf("Wake = %v, %v; want ErrNoApprovalChoice naming the tool, and no wake again at once", again, err)
		}
	}
	if after := head(); after != before || ran != 0 || len(model.Requests()) != 0 {
		t.Fatalf("the refused wakes wrote %d records, ran the tool %d times, asked the model %d times", after-before, ran, len(model.Requests()))
	}
	chosen = true
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	res, err := turn.Wait(t.Context())
	if err != nil || res.State != thread.TurnAnswered || ran != 1 {
		t.Fatalf("after the repair: %+v, %v, ran %d; want answered, one run", res, err, ran)
	}
}

// A session whose call waits for a person when the program is updated
// goes on: the tool now also says its choice, and its schema is the same.
func TestAnOpenSessionGoesOnAfterToolsStateTheirChoice(t *testing.T) {
	ran := map[string]int{}
	tool := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.RawTool(name, "", nil, func(context.Context, json.RawMessage) (string, error) { ran[name]++; return "ok", nil }, opts...)
	}
	st := thread.Memory()
	defer func() { _ = st.Close() }()
	worker := func(steps []wefttest.Step, look ...core.ToolOption) (*thread.Worker, *thread.Definition) {
		d, err := thread.Define("bot", core.New(wefttest.Script(steps...), tool("pay", core.RequireApproval()), tool("look", look...)))
		if err != nil {
			t.Fatal(err)
		}
		w, err := thread.NewWorker(st, d)
		if err != nil {
			t.Fatal(err)
		}
		return w, d
	}
	yes := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AutoApprove() })
	w, d := worker([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "pay", Args: `{}`})}, yes)
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(t.Context(), core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	a := mustPending(t, s)[0]
	w, _ = worker([]wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "c2", Name: "look", Args: `{}`}), wefttest.Say("done")}, core.NoApproval())
	if err := st.ToolApproval(a.ID).Approve(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	if res, err := turn.Wait(t.Context()); err != nil || res.State != thread.TurnAnswered || ran["pay"] != 1 || ran["look"] != 1 {
		t.Fatalf("turn = %+v, %v, ran %v; want answered, each tool once", res, err, ran)
	}
}
