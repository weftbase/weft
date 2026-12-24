package core_test

// ParkSource — a dynamic park set the agent reads once per run (ADR
// 0030): the playground runtime's debugger breakpoints reaching the
// runs the app starts itself. The ParkOn tests are the model: what a
// source answers parks exactly as ParkOn(names...) would.

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// The source's names join the run's ParkOn names: both park. Several
// sources add up; a nil fn is ignored.
func TestParkSourceMergesWithParkOn(t *testing.T) {
	var a, b, c atomic.Int64
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(
			wefttest.Call{Name: "a", ID: "c1"},
			wefttest.Call{Name: "b", ID: "c2"},
			wefttest.Call{Name: "c", ID: "c3"},
		),
	), countedTool("a", &a), countedTool("b", &b), countedTool("c", &c),
		seam.ParkSource(func(context.Context) []string { return []string{"a"} }),
		seam.ParkSource(nil),
		seam.ParkSource(func(context.Context) []string { return []string{"b"} }))
	if n := len(seam.ParkSources(agt)); n != 2 {
		t.Errorf("ParkSources() = %d, want 2 (the nil fn ignored)", n)
	}
	res, err := agt.Generate(context.Background(), core.Prompt("x"), seam.ParkOn("c"))
	if err != nil {
		t.Fatal(err)
	}
	if a.Load()+b.Load()+c.Load() != 0 || len(res.ToolApprovals) != 3 {
		t.Errorf("ran a=%d b=%d c=%d, pending %v; want all three parked", a.Load(), b.Load(), c.Load(), res.ToolApprovals)
	}
}

// stepTimings matches StepFinish's wall-clock fields in an event's wire JSON.
var stepTimings = regexp.MustCompile(`"(latency_ms|ttft_ms)":\d+`)

// A nil answer and an empty one park nothing and leave the run as it
// is without a source: events, transcript and span attributes
// byte-equal. A panicking source is TestParkSourcePanicParksEveryCall's.
func TestParkSourceNothingChangesNothing(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	script := func() core.Model {
		return wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}),
			wefttest.Say("refunded"),
		)
	}
	run := func(id string, opts ...core.Option) (string, map[string]string) {
		t.Helper()
		tp := newRecProvider()
		var ran atomic.Int64
		var toolMD map[string]string
		// The handler's metadata, not only RunStart's: what the run
		// passes on past the source's read (handlers, child runs).
		refund := core.Tool("refund", "refund.", func(ctx context.Context, _ struct{}) (string, error) {
			ran.Add(1)
			toolMD = core.MetadataFromContext(ctx)
			return "refund done", nil
		}, core.NoApproval())
		all := append([]core.Option{core.Name("demo"), core.TracerProvider(tp), core.Logger(logger), refund}, opts...)
		agt := core.New(script(), all...)
		var evs []string
		for ev, err := range agt.Stream(context.Background(), core.RunID(id), core.Prompt("x"),
			core.Metadata(map[string]string{"tenant": "acme"})).Events() {
			if err != nil {
				t.Fatal(err)
			}
			b, _ := json.Marshal(ev)
			// Wall-clock timings are the scheduler's, not the source's:
			// compared as present, never by value.
			evs = append(evs, stepTimings.ReplaceAllString(string(b), `"$1":N`))
		}
		if ran.Load() != 1 {
			t.Errorf("%s: refund ran %d times, want 1", id, ran.Load())
		}
		b, _ := json.Marshal(toolMD)
		evs = append(evs, "tool metadata "+string(b))
		return strings.Join(evs, "\n"), spanAttrsByID(t, tp, id)
	}
	base, baseAttrs := run("r")
	for name, src := range map[string]func(context.Context) []string{
		"nil":   func(context.Context) []string { return nil },
		"empty": func(context.Context) []string { return []string{} },
	} {
		got, attrs := run("r", seam.ParkSource(src))
		if got != base {
			t.Errorf("%s source: events differ\n got %s\nwant %s", name, got, base)
		}
		for k, v := range baseAttrs {
			if attrs[k] != v {
				t.Errorf("%s source: span attr %s = %q, want %q", name, k, attrs[k], v)
			}
		}
		if len(attrs) != len(baseAttrs) {
			t.Errorf("%s source: %d span attrs, want %d", name, len(attrs), len(baseAttrs))
		}
	}
}

// A configured source is behaviour, not an override: the run carries no
// weft.override.* attribute for it.
func TestParkSourceIsNotAnOverride(t *testing.T) {
	tp := newRecProvider()
	agt := core.New(wefttest.Script(wefttest.Say("ok")), core.Name("demo"), core.TracerProvider(tp), lookupTool(),
		seam.ParkSource(func(context.Context) []string { return []string{"lookup"} }))
	if _, err := agt.Generate(context.Background(), core.RunID("p"), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	for k := range spanAttrsByID(t, tp, "p") {
		if strings.HasPrefix(k, "weft.override.") {
			t.Errorf("a park source wrote %s", k)
		}
	}
}

// A tool only a ToolSource supplies parks by name; the source receives
// the run's context (its metadata placed).
func TestParkSourceParksToolSourceTools(t *testing.T) {
	var wired atomic.Int64
	reg := []*core.ToolDef{countedTool("wire_money", &wired)}
	var tenant string
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "wire_money", ID: "c1"}),
	), core.ToolSource(func() []*core.ToolDef { return reg }),
		seam.ParkSource(func(ctx context.Context) []string {
			tenant = core.MetadataFromContext(ctx)["tenant"]
			return []string{"wire_money"}
		}))
	res, err := agt.Generate(context.Background(), core.Prompt("x"), core.Metadata(map[string]string{"tenant": "acme"}))
	if err != nil {
		t.Fatal(err)
	}
	if wired.Load() != 0 || len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.ID != "c1" {
		t.Errorf("ran %d, pending %v; want the ToolSource tool parked", wired.Load(), res.ToolApprovals)
	}
	if tenant != "acme" {
		t.Errorf("source saw metadata tenant %q, want acme", tenant)
	}
}

// A Subagent tool's call parks before its child runs; and, like ParkOn,
// a parent's source does not reach the child's run — a child built with
// its own source parks its own tool (SUBAGENT_PENDING to the parent).
func TestParkSourceAndSubagents(t *testing.T) {
	var wired atomic.Int64
	child := func(opts ...core.Option) *core.Agent {
		return core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "wire_money", ID: "k1"}),
			wefttest.Say("wired"),
		), append([]core.Option{countedTool("wire_money", &wired)}, opts...)...)
	}
	parent := func(c *core.Agent, park string) *core.Agent {
		return core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "treasury", Args: `{"prompt":"pay"}`, ID: "c1"}),
			wefttest.Say("done"),
		), core.Subagent("treasury", "Moves money.", c, core.NoApproval()),
			seam.ParkSource(func(context.Context) []string { return []string{park} }))
	}
	// The delegating call itself parks.
	res, err := parent(child(), "treasury").Generate(context.Background(), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	if wired.Load() != 0 || len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.Name != "treasury" {
		t.Fatalf("ran %d, pending %v; want the treasury call parked", wired.Load(), res.ToolApprovals)
	}
	// The parent's source names the child's tool: the child does not read it.
	if _, err := parent(child(), "wire_money").Generate(context.Background(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	if wired.Load() != 1 {
		t.Fatalf("child tool ran %d times, want 1 (a parent's source covers its own run)", wired.Load())
	}
	// A child built with its own source parks its own call.
	res, err = parent(child(seam.ParkSource(func(context.Context) []string { return []string{"wire_money"} })), "none").
		Generate(context.Background(), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	got := res.Steps[0].Results[0]
	if wired.Load() != 1 || !got.IsError || !strings.HasPrefix(got.Content, core.CodeSubagentPending) {
		t.Errorf("ran %d, delegating result %+v; want the child's call parked (%s)", wired.Load(), got, core.CodeSubagentPending)
	}
}

// A panicking source fails safe. Its set is unknown, so the run
// parks every call (reported park_source) but its own Output answer,
// and says so in one Warn line; a later run reads the source again.
func TestParkSourcePanicParksEveryCall(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelWarn}))
	var a, b atomic.Int64
	tp := newRecProvider()
	fail := atomic.Bool{}
	fail.Store(true)
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "a", ID: "c1"}, wefttest.Call{Name: "b", ID: "c2"}),
		wefttest.Say("done"),
	), core.TracerProvider(tp), core.Logger(logger), countedTool("a", &a), countedTool("b", &b),
		seam.ParkSource(func(context.Context) []string {
			if fail.Load() {
				panic("breakpoints unavailable")
			}
			return nil
		}))
	res, err := agt.Generate(context.Background(), core.RunID("p"), core.Prompt("x"))
	if err != nil {
		t.Fatal(err)
	}
	if a.Load()+b.Load() != 0 || len(res.ToolApprovals) != 2 {
		t.Fatalf("ran a=%d b=%d, pending %v; want both parked", a.Load(), b.Load(), res.ToolApprovals)
	}
	for _, s := range tp.spansNamed("execute_tool") {
		if got := s.attrsMap()["weft.tool.pending.source"]; got != "park_source" {
			t.Errorf("pending source = %q, want park_source", got)
		}
	}
	if n := strings.Count(logs.String(), "park source panicked"); n != 1 || !strings.Contains(logs.String(), "level=WARN") {
		t.Errorf("want one Warn 'park source panicked' line:\n%s", logs.String())
	}
	// The source answers again: the resume runs what it approves.
	fail.Store(false)
	if _, err := agt.Generate(context.Background(), res.Resume(core.ApproveToolCall("c1"), core.ApproveToolCall("c2"))); err != nil {
		t.Fatal(err)
	}
	if a.Load() != 1 || b.Load() != 1 {
		t.Errorf("after approval ran a=%d b=%d, want 1 each", a.Load(), b.Load())
	}
}

// The default-deny of a failed source lets the run's own Output
// answer through, as ParkAllExcept does — it is the answer, not an effect.
func TestParkSourcePanicLetsTheAnswerThrough(t *testing.T) {
	type verdict struct {
		OK bool `json:"ok"`
	}
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "submit_output", ID: "o1", Args: `{"ok":true}`}),
	), core.Output[verdict](), seam.ParkSource(func(context.Context) []string { panic("x") }))
	v, res, err := core.GenerateAs[verdict](context.Background(), agt, core.Prompt("x"))
	if err != nil || !v.OK || len(res.ToolApprovals) != 0 {
		t.Fatalf("GenerateAs = %+v, pending %v, %v; want the answer through", v, res.ToolApprovals, err)
	}
}
