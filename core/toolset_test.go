package core_test

// ToolSet and UseTools: one read of an agent's tools, which a run and a
// served call resolve against instead of reading a ToolSource again,
// and StepRecord.SystemHash, the hash of the system text a
// step was sent.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// readCounting is an agent whose ToolSource answers differently on every
// read: read n offers one tool, "lookup", described "read n", whose
// handler answers "ran read n".
func readCounting(model core.Model, opts ...core.Option) (*core.Agent, *atomic.Int64) {
	var reads atomic.Int64
	src := func() []*core.ToolDef {
		n := reads.Add(1)
		return []*core.ToolDef{core.Tool("lookup", fmt.Sprintf("read %d", n), func(context.Context, struct{}) (string, error) {
			return fmt.Sprintf("ran read %d", n), nil
		}, core.NoApproval())}
	}
	return core.New(model, append(opts, core.ToolSource(src))...), &reads
}

// A run under UseTools reads no ToolSource: every step advertises and
// dispatches the set's tools, OnlyTools narrowing them, so the model is
// shown, and the call runs, exactly the read the caller kept.
func TestUseToolsPinsTheRunToOneRead(t *testing.T) {
	ctx := context.Background()
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("done"))
	a, reads := readCounting(model)
	set, err := seam.ReadTools(a)
	if err != nil || reads.Load() != 1 {
		t.Fatalf("ReadTools: %v, %d reads", err, reads.Load())
	}
	res, err := a.Generate(ctx, core.Prompt("go"), seam.UseTools(set), seam.OnlyTools("lookup"))
	if err != nil {
		t.Fatal(err)
	}
	if n := reads.Load(); n != 1 {
		t.Fatalf("the run read the source %d more times", n-1)
	}
	for i, req := range model.Requests() {
		if len(req.Tools) != 1 || req.Tools[0].Description != "read 1" {
			t.Fatalf("request %d shows %+v, want the set's tool", i, req.Tools)
		}
	}
	if got := res.Steps[0].Results[0].Content; got != "ran read 1" {
		t.Fatalf("the call ran %q, want the set's tool", got)
	}
	if ts := set.Tools(); len(ts) != 1 || ts[0].Description != "read 1" {
		t.Fatalf("Tools() = %+v", ts)
	}
}

// A set read from another agent, or the zero ToolSet, fails the run
// before any model call and a served call before its handler.
func TestUseToolsRefusesAnotherAgentsSet(t *testing.T) {
	ctx := context.Background()
	other, _ := readCounting(wefttest.Script())
	set, err := seam.ReadTools(other)
	if err != nil {
		t.Fatal(err)
	}
	model := wefttest.Script(wefttest.Say("never"))
	a, reads := readCounting(model)
	for name, s := range map[string]seam.ToolSet{"other agent": set, "zero": {}} {
		if _, err := a.Generate(ctx, core.Prompt("go"), seam.UseTools(s)); !errors.Is(err, core.ErrInvalidRunOption) {
			t.Errorf("%s: run = %v, want ErrInvalidRunOption", name, err)
		}
		call := core.ToolCallPart{ID: "c1", Name: "lookup", Args: json.RawMessage(`{}`)}
		if _, err := seam.ServeCallGated(ctx, a, s, call, core.Call{}, nil); !errors.Is(err, core.ErrInvalidRunOption) {
			t.Errorf("%s: served call = %v, want ErrInvalidRunOption", name, err)
		}
	}
	if len(model.Requests()) != 0 || reads.Load() != 0 {
		t.Fatalf("%d model calls, %d source reads", len(model.Requests()), reads.Load())
	}
}

// ServeCallGated runs the call under the tool of its name in the set,
// never reading the source again.
func TestServeCallGatedRunsTheSetsTool(t *testing.T) {
	a, reads := readCounting(wefttest.Script())
	set, err := seam.ReadTools(a)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = seam.ReadTools(a) // the source moves on
	call := core.ToolCallPart{ID: "c1", Name: "lookup", Args: json.RawMessage(`{}`)}
	out, err := seam.ServeCallGated(context.Background(), a, set, call, core.Call{}, nil)
	if err != nil || out != "ran read 1" || reads.Load() != 2 {
		t.Fatalf("served %q, %v after %d reads; want read 1's tool", out, err, reads.Load())
	}
}

// A ToolSource that panics is ReadTools' error, not a crash.
func TestReadToolsContainsASourcePanic(t *testing.T) {
	a := core.New(wefttest.Script(), core.ToolSource(func() []*core.ToolDef { panic("registry down") }))
	if _, err := seam.ReadTools(a); err == nil {
		t.Fatal("ReadTools of a panicking source: no error")
	}
}

// StepRecord.SystemHash is the hash of the system text the step was
// sent: the instructions (a run's override included) with the
// advertised tools' PromptSnippets composed in; "" for none.
func TestStepRecordSystemHash(t *testing.T) {
	ctx := context.Background()
	snippet := core.Tool("lookup", "looks up", func(context.Context, struct{}) (string, error) { return "", nil },
		core.PromptSnippet("Use lookup for orders."), core.NoApproval())
	for _, c := range []struct {
		name string
		opts []core.Option
		run  []core.RunOption
		want string
	}{
		{"none", nil, nil, ""},
		{"instructions", []core.Option{core.Instructions("be useful")}, nil, sha("be useful")},
		{"snippets", []core.Option{core.Instructions("be useful"), snippet}, nil, sha("be useful\n\nUse lookup for orders.")},
		{"run override", []core.Option{core.Instructions("be useful"), snippet}, []core.RunOption{core.Instructions("be brief")},
			sha("be brief\n\nUse lookup for orders.")},
	} {
		t.Run(c.name, func(t *testing.T) {
			model := wefttest.Script(wefttest.Say("ok"))
			res, err := core.New(model, c.opts...).Generate(ctx, append([]core.RunOption{core.Prompt("go")}, c.run...)...)
			if err != nil {
				t.Fatal(err)
			}
			if got := res.Steps[0].SystemHash; got != c.want {
				t.Fatalf("SystemHash %q, want %q", got, c.want)
			}
			if sent := model.Requests()[0].System; c.want != "" && sha(sent) != c.want {
				t.Fatalf("sent %q, which hashes otherwise", sent)
			}
		})
	}
}
