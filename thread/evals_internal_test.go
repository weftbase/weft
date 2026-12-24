package thread

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/evalhook"
	"github.com/weftbase/weft/journal"
)

// engineToolFuncs says, for each function the engine can call of a tool,
// what becomes of it on a Worker that runs no tool (evalWorker.block). A
// function that is new here can start code of the user's: decide whether
// block must replace it, and test it below, before it is listed.
var engineToolFuncs = map[string]string{
	"Run":       "replaced: the answer function, or weft's own answer",
	"Reconcile": "not set",
	"Admit":     "replaced: the subagent starts, no middleware runs",

	"Rule":       "runs: an approval rule judges a trial's calls as any call",
	"Park":       "runs: the agent's ParkSource",
	"Check":      "runs: core's decode of a person's edit",
	"Unreadable": "runs: Check",
	"Refuse":     "runs: core's look-alike keys, nothing of the tool's",
	"input":      "runs: thread's subagentPrompt",

	"prompt.Takes": "runs: the values of a subagent's prompt",
	"prompt.Make":  "runs: the text of a subagent's prompt",
}

// funcFields adds to out the path of each function that a value of t
// holds, structs and pointers to them followed.
func funcFields(t reflect.Type, path string, out map[string]bool) {
	for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice || t.Kind() == reflect.Map {
		t = t.Elem()
	}
	switch t.Kind() {
	case reflect.Func, reflect.Interface, reflect.Chan:
		out[path] = true
	case reflect.Struct:
		for i := range t.NumField() {
			f := t.Field(i)
			funcFields(f.Type, strings.TrimPrefix(path+"."+f.Name, "."), out)
		}
	}
}

func TestEvalKnowsEveryFunctionOfATool(t *testing.T) {
	got := map[string]bool{}
	funcFields(reflect.TypeFor[engine.Tool](), "", got)
	for f := range got {
		if engineToolFuncs[f] == "" {
			t.Errorf("engine.Tool.%s: nobody decided what a Worker that runs no tool does with it (evalWorker.block, engineToolFuncs)", f)
		}
	}
	for f := range engineToolFuncs {
		if !got[f] {
			t.Errorf("engine.Tool.%s is gone: take it off engineToolFuncs", f)
		}
	}
}

// Every tool of a blocked wake, of every kind, for a session and for a
// child of it: what the engine would call runs nothing of the user's.
func TestEvalBlocksEveryTool(t *testing.T) {
	var ran []string
	wrap := func(what string) core.ToolMiddleware {
		return func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, c core.ToolCallPart) (string, error) {
				ran = append(ran, what+" around "+c.Name)
				return next(ctx, c)
			}
		}
	}
	tool := func(name string, opts ...core.ToolOption) *core.ToolDef {
		return core.Tool(name, "A tool.", func(context.Context, struct{}) (string, error) {
			ran = append(ran, name)
			return "", nil
		}, core.NoApproval()).With(append(opts, core.WrapTools(wrap("the tool's")), core.WrapHandler(wrap("the handler's")))...)
	}
	reconcile := core.Reconcile(func(context.Context, string) (bool, string, error) {
		ran = append(ran, "Reconcile")
		return true, "", nil
	})
	raw := core.RawTool("raw", "Raw.", nil, func(context.Context, json.RawMessage) (string, error) {
		ran = append(ran, "raw")
		return "", nil
	}, reconcile, core.NoApproval())
	inner := core.New(wefttest.Script(wefttest.Say("x")), tool("inner"))
	tools := []core.Option{tool("plain", reconcile), tool("safe", core.Idempotent()), tool("keyed", core.IdempotentByKey()),
		tool("gated", core.RequireApproval()), tool("alone", core.Sequential(), core.Timeout(time.Second)), raw, core.Subagent("sub", "Asks.", inner, core.NoApproval())}
	subagent, err := Define("subagent", core.New(wefttest.Script(), append(tools, core.Output[struct{}](), core.WrapTools(wrap("the agent's")))...))
	if err != nil {
		t.Fatal(err)
	}
	lead, err := Define("lead", core.New(wefttest.Script(), append(tools, core.Output[struct{}](), core.WrapTools(wrap("the agent's")))...),
		Subagent("sync", "Helps.", subagent, ToolPolicy(core.NoApproval())), Subagent("async", "Helps.", subagent, Async(), ModelControls(ControlStatus, ControlResult, ControlSteer, ControlCancel), ToolPolicy(core.NoApproval())))
	if err != nil {
		t.Fatal(err)
	}
	var asked []string
	st := Memory()
	w, err := newEvalWorker(func(_ context.Context, c evalhook.Call) (string, error) {
		if !c.Starts {
			asked = append(asked, c.Tool)
		}
		return "answered", nil
	}, st, lead)
	if err != nil {
		t.Fatal(err)
	}
	s := st.Session(SessionKey{ID: "lead"})
	if _, err := s.Start(t.Context(), lead, evalMarks(evalhook.Marks{Run: "r", Suite: "s", Case: "c", Trial: "1", Replay: "0"})); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Delegate(t.Context(), subagent, "help", IdempotencyKey("k"))
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		def   *Definition
		s     *Session
		tools int
		kinds string
	}{
		{lead, s, 14, "map[control:4 output:1 subagent:2 tool:7]"},
		{subagent, turn.s, 8, "map[output:1 tool:7]"},
	} {
		hdr, err := journal.ReadHeader(t.Context(), st.views, tc.s.key)
		if err != nil {
			t.Fatal(err)
		}
		if child := hdr.Lineage != nil; child != (tc.def == subagent) {
			t.Fatalf("%s: a child: %v", tc.def.name, child)
		}
		ew, err := (&wakeCore{st: st, hdr: hdr, agent: tc.def.agent, cfg: tc.def.run, handle: tc.s, evals: w.evals}).worker(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		subagents := tc.def.subagents
		kinds := map[evalhook.Kind]int{}
		for _, et := range ew.Tools {
			ran, asked = nil, nil
			kind, _ := kindOf(subagents, et)
			kinds[kind]++
			call := engine.ToolCall{Step: "m.c", CallID: "c", Attempt: 1, Key: "k", Args: json.RawMessage(`{}`), Approved: true}
			if et.Reconcile != nil {
				t.Errorf("%s: Reconcile is set", et.Name)
			}
			if et.Child {
				if ok, out, err := et.Admit(t.Context(), call); !ok {
					t.Errorf("%s: the subagent does not start: %s, %v", et.Name, out, err)
				}
			}
			if et.Run != nil {
				_, _ = et.Run(t.Context(), call)
			} else if !et.Child {
				t.Errorf("%s: no Run", et.Name)
			}
			if len(ran) > 0 {
				t.Errorf("%s: ran %q", et.Name, ran)
			}
			if want := kind == evalhook.KindTool; want != (len(asked) == 1 && asked[0] == et.Name) || !want && len(asked) > 0 {
				t.Errorf("%s, a %s: asked about %q", et.Name, kind, asked)
			}
		}
		if len(ew.Tools) != tc.tools || fmt.Sprint(kinds) != tc.kinds {
			t.Errorf("%s: %d tools, %v; want %d, %s", tc.def.name, len(ew.Tools), kinds, tc.tools, tc.kinds)
		}
	}
}

// No Worker the public API makes has the block.
func TestEvalOnlyThroughTheHook(t *testing.T) {
	def, err := Define("lead", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	w, err := NewWorker(Memory(), def)
	if err != nil {
		t.Fatal(err)
	}
	if w.evals != nil {
		t.Error("NewWorker made a Worker that runs no tool")
	}
}

// A call whose answer stopped the Worker is held until its context ends,
// and so is one asked after it, which reaches no answer function: a result
// that came before the wake was canceled would let it ask the model again.
func TestEvalStopHoldsTheCall(t *testing.T) {
	asked := 0
	def, err := Define("lead", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	w, err := newEvalWorker(func(context.Context, evalhook.Call) (string, error) {
		asked++
		return "paid", evalhook.ErrStop
	}, Memory(), def)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() {
			_, err := w.evals.ask(ctx, evalhook.Call{})
			done <- err
		}()
		<-w.evals.stopped.Done()
		select {
		case err := <-done:
			t.Error("the call returned before its wake was canceled")
			done <- err
		case <-time.After(30 * time.Millisecond):
		}
		cancel()
		if err := <-done; !errors.Is(err, evalhook.ErrStop) {
			t.Errorf("the call returned %v", err)
		}
	}
	if asked != 1 {
		t.Errorf("asked %d times", asked)
	}
}
