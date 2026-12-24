package seam_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/attribute"
	otellog "go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
)

// The examples in this file are for a host that drives the loop itself —
// a durable engine that records every call before it runs it (weft's
// journal engine) or a runtime that runs a delegation elsewhere
// (weft/thread's subagents). Everyday code runs Generate and needs none of
// it.

// ToolFacts reads what a tool's options declared. SubagentOf names the
// agent a Subagent tool delegates to, so a host that runs the delegation
// elsewhere reads it from the tool, never by name.
func ExampleToolFacts() {
	researcher := core.New(wefttest.Script(wefttest.Say("findings")), core.Name("researcher"))
	agt := core.New(wefttest.Script(), core.Subagent("research", "Research a topic.", researcher, core.NoApproval()))
	set, err := seam.ReadTools(agt)
	if err != nil {
		return
	}
	fmt.Println(seam.ToolFacts(set.Tools()[0]).SubagentOf.Name())
	// Output: researcher
}

// Per-run configuration (ADR 0024 D5): one
// run of an immutable agent, changed without rebuilding it. OnlyTools
// narrows to registered tools.
func ExampleOnlyTools() {
	lookup := core.Tool("lookup", "Look up an order.", func(ctx context.Context, in struct {
		ID string `json:"id"`
	}) (string, error) {
		return `{"status":"shipped"}`, nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.Say("order shipped")),
		core.Name("support"), lookup)
	_, _ = agt.Generate(context.Background(),
		core.Prompt("where is order 4411?"),
		seam.OnlyTools("lookup"),                       // narrowing; unknown name → ErrInvalidRunOption
		core.Instructions("Answer in one short line."), // this run's prompt
	)
	// Output:
}

// ParkOn parks the named tool's calls at the approval boundary, exactly
// as RequireApproval would — the breakpoint that reaches a run without
// touching the immutable agent. Resume continues it.
func ExampleParkOn() {
	reindex := core.Tool("reindex", "Rebuild the search index.", func(ctx context.Context, in struct{}) (string, error) {
		return "rebuilt", nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "reindex", ID: "c1"}),
		wefttest.Say("rebuilt"),
	), reindex)
	res, err := agt.Generate(context.Background(),
		core.Prompt("rebuild the index"), seam.ParkOn("reindex"))
	if err != nil {
		return
	}
	fmt.Println("pending:", len(res.ToolApprovals))
	// A human decides; the next run resumes:
	_, _ = agt.Generate(context.Background(),
		res.Resume(core.ApproveToolCall("c1")))
	// Output:
	// pending: 1
}

// ParkAllExcept is the default-deny park rule: the caller names what may
// run, and every other tool call parks — including a tool only a
// ToolSource supplies, which no list built from Agent.Tools could name.
func ExampleParkAllExcept() {
	lookup := core.Tool("lookup", "Look up an order.", func(context.Context, struct{}) (string, error) {
		return "shipped", nil
	}, core.NoApproval())
	reindex := core.Tool("reindex", "Rebuild the search index.", func(context.Context, struct{}) (string, error) {
		return "rebuilt", nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(
			wefttest.Call{Name: "lookup", ID: "c1"},
			wefttest.Call{Name: "reindex", ID: "c2"},
		),
		wefttest.Say("rebuilt"),
	), core.ToolSource(func() []*core.ToolDef { return []*core.ToolDef{lookup, reindex} }))
	res, err := agt.Generate(context.Background(),
		core.Prompt("rebuild the index"), seam.ParkAllExcept("lookup"))
	if err != nil {
		return
	}
	fmt.Println("ran:", res.Steps[0].Results[0].Name)
	fmt.Println("pending:", res.ToolApprovals[0].Call.Name)
	// A human decides; the next run resumes under the same rule:
	_, _ = agt.Generate(context.Background(),
		res.Resume(core.ApproveToolCall("c2")), seam.ParkAllExcept("lookup"))
	// Output:
	// ran: lookup
	// pending: reindex
}

// WithCaller links the runs started on a context to a caller in another
// process — here the run and tool call an upstream service named in its
// request. Each such run records weft.caller.run.id /
// weft.caller.call.id and weft.caller.remote (a link, not parenthood;
// readers keep the run top-level); a Caller's Span adds an
// OpenTelemetry link. weft/mcp's AddAgent does this for an MCP client's
// _meta.
func ExampleWithCaller() {
	agt := core.New(wefttest.Script(wefttest.Say("done")), core.Name("worker"))
	handle := func(ctx context.Context, callerRun, callerCall, prompt string) (string, error) {
		res, err := agt.Generate(seam.WithCaller(ctx, seam.Caller{RunID: callerRun, CallID: callerCall}), core.Prompt(prompt))
		if err != nil {
			return "", err
		}
		return res.Text(), nil
	}
	out, _ := handle(context.Background(), "lead-run-7", "call_3", "summarise the incident")
	fmt.Println(out)
	// Output:
	// done
}

// ParkSource gives the agent a park set read once per run, at its
// start — a debugger's breakpoints the app's own runs honour. The
// source must answer promptly from a cached set.
func ExampleParkSource() {
	var mu sync.Mutex
	breakpoints := []string{"reindex"} // set elsewhere, e.g. by a debugger
	reindex := core.Tool("reindex", "Rebuild the search index.", func(ctx context.Context, in struct{}) (string, error) {
		return "rebuilt", nil
	}, core.NoApproval())
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "reindex", ID: "c1"}),
		wefttest.Say("rebuilt"),
	), reindex, seam.ParkSource(func(context.Context) []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(breakpoints)
	}))
	res, err := agt.Generate(context.Background(), core.Prompt("rebuild the index"))
	if err != nil {
		return
	}
	fmt.Println("pending:", res.ToolApprovals[0].Call.Name)
	res, _ = agt.Generate(context.Background(), res.Resume(core.ApproveToolCall("c1")))
	fmt.Println(res.Text())
	// Output:
	// pending: reindex
	// rebuilt
}

// ReturnCalls ends the run at the first step with tool calls and hands
// them back unrun, for the caller to record and dispatch itself:
// ServeCallAs runs one under the identity the caller recorded (its key,
// its attempt), and a call to a tool the agent does not have is
// answered with NoSuchTool, the text the loop would have sent.
func ExampleReturnCalls() {
	note := core.Tool("add_note", "Add a note to an order.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		return fmt.Sprintf("noted (key %s, attempt %d)", c.IdempotencyKey, c.Attempt), nil
	}, core.IdempotentByKey(), core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.ToolCalls(
		wefttest.Call{Name: "add_note", ID: "c1"},
		wefttest.Call{Name: "refund", ID: "c2"},
	)), note)
	ctx := context.Background()
	res, err := agt.Generate(ctx, core.Prompt("note order 4411"), seam.ReturnCalls())
	if err != nil {
		return
	}
	for _, p := range res.ToolApprovals {
		// A real engine records p.Call here, before it runs anything.
		out, err := seam.ServeCallAs(ctx, agt, p.Call, core.Call{IdempotencyKey: "order-4411/" + p.Call.ID, Attempt: 1})
		if errors.Is(err, core.ErrNoSuchTool) {
			err = core.NoSuchTool(p.Call.Name)
		}
		fmt.Printf("%s: %q %v\n", p.Call.Name, out, err)
	}
	// Output:
	// add_note: "noted (key order-4411/c1, attempt 1)" <nil>
	// refund: "" NO_SUCH_TOOL: no tool named "refund"
}

// ReadTools reads the agent's tools once. A host that shows the model a
// tool list in one place and runs its calls in another passes the one
// ToolSet to both — UseTools for the run, ServeCallGated for each call —
// so a ToolSource that answers differently between them cannot make the
// model see one tool and the call run another. The gate decides which
// calls may start an effect; ServeCallGated leaves the deadline to the
// caller, who ends ctx when it chooses. StepRecord.SystemHash is the
// system text the step was shown, for the host's record.
func ExampleUseTools() {
	version := 0
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"})),
		core.Instructions("Answer from the order system."),
		core.ToolSource(func() []*core.ToolDef {
			version++
			v := version
			return []*core.ToolDef{core.Tool("lookup", fmt.Sprintf("Look up an order (v%d).", v),
				func(context.Context, struct{}) (string, error) { return fmt.Sprintf("shipped (v%d)", v), nil }, core.NoApproval())}
		}))
	ctx := context.Background()
	set, err := seam.ReadTools(agt)
	if err != nil {
		return
	}
	res, err := agt.Generate(ctx, core.Prompt("where is 4411?"), seam.UseTools(set), seam.ReturnCalls())
	if err != nil {
		return
	}
	fmt.Println("shown:", set.Tools()[0].Description, len(res.Steps[0].SystemHash) == 64)

	gate := func(_ context.Context, c core.Call, _ *core.ToolDef) error {
		if c.Outer != "" {
			return errors.New("inner calls start no effect here")
		}
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second) // the host's own deadline
	defer cancel()
	out, err := seam.ServeCallGated(ctx, agt, set, res.ToolApprovals[0].Call, core.Call{IdempotencyKey: "k1", Attempt: 1}, gate)
	fmt.Println("ran:", out, err)
	// Output:
	// shown: Look up an order (v1). true
	// ran: shipped (v1) <nil>
}

// Stopped is the loop's StopWhen check for a host that drives the steps
// itself: after a step's calls have their results, it asks whether the
// run should end, and which condition said so.
func ExampleStopped() {
	agt := core.New(wefttest.Script(), core.StopWhen(core.HasToolCall("submit")))
	steps := []core.StepRecord{{ToolCalls: []core.ToolCallPart{{ID: "c1", Name: "lookup"}}}}
	by, stopped := seam.Stopped(agt, steps)
	fmt.Printf("%v %q\n", stopped, by)
	steps = append(steps, core.StepRecord{ToolCalls: []core.ToolCallPart{{ID: "c2", Name: "submit"}}})
	by, stopped = seam.Stopped(agt, steps)
	fmt.Printf("%v %q\n", stopped, by)
	// Output:
	// false ""
	// true "has_tool_call:submit"
}

// A host that runs an agent's steps and calls itself reads the agent's
// settings back rather than re-deriving them from the options: the
// deadline each call runs under (the tool's own Timeout, else the
// agent's), the tool width and per-tool barriers, the budgets and
// guards, and the agent's own instructions.
func ExampleCallTimeout() {
	noop := func(context.Context, struct{}) (string, error) { return "", nil }
	lookup := core.Tool("lookup", "", noop, core.NoApproval())
	pay := core.Tool("pay", "", noop, core.RequireApproval(), core.Timeout(2*time.Second), core.Sequential())
	agt := core.New(wefttest.Script(), lookup, pay,
		core.Instructions("You are a support agent."),
		core.Timeout(10*time.Second),
		core.Parallelism(2),
		core.MaxSteps(6),
		core.UsageLimit(core.Usage{OutputTokens: 50_000}),
		core.DetectLoops(4),
		core.MaxModelRetries(2),
	)
	fmt.Println(seam.CallTimeout(agt, lookup), seam.CallTimeout(agt, pay), seam.ToolFacts(pay).Sequential)
	fmt.Println(agt.Parallelism(), agt.MaxSteps(), agt.UsageLimit().OutputTokens, agt.DetectLoops(), agt.MaxModelRetries())
	fmt.Println(agt.Instructions(), seam.HasPrepareStep(agt))
	// Output:
	// 10s 2s true
	// 2 6 50000 4 2
	// You are a support agent. false
}

// ContentCapture is one of the two accessors a satellite
// reporting beside the runs reads: the providers the runs report
// through, and whether the agent's Content option decided the content
// question (weft/thread's session records ask both).
func ExampleContentCapture() {
	lp := newRecords()
	agt := core.New(wefttest.Script(), core.LoggerProvider(lp), core.Content(false))
	capture, set := seam.ContentCapture(agt)
	fmt.Println("records through the option's provider:", agt.LoggerProvider() == lp)
	fmt.Println("tracer provider resolved:", agt.TracerProvider() != nil)
	fmt.Println("content decided by the option:", set, "capture:", capture)
	// Output:
	// records through the option's provider: true
	// tracer provider resolved: true
	// content decided by the option: true capture: false
}

// OriginDetail: a tool imported from a named server records the
// server, transport, prefix and its remote name beside its Origin — the
// tools record's source_detail — and the importer's skipped tools once,
// in skipped[]. None of it is model-visible or in the catalog hash.
func ExampleOriginDetail() {
	lp := newRecords()
	remote := core.RawTool("svc_get_invoice", "Status of an invoice.", nil,
		func(context.Context, json.RawMessage) (string, error) { return "ok", nil },
		core.Origin("mcp:billing"),
		seam.OriginDetail(seam.SourceDetail{
			Server: "billing", Transport: "stdio", Prefix: "svc_", RemoteName: "get_invoice",
			Skipped: []seam.SkippedImport{{Name: "odd", Reason: "schema too deep"}},
		}), core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.Say("ok")), remote, core.LoggerProvider(lp))
	if _, err := agt.Generate(context.Background(), core.Prompt("hi")); err != nil {
		return
	}
	lp.mu.Lock()
	defer lp.mu.Unlock()
	for _, r := range lp.records {
		if r.attr("weft.record") == "tools" {
			var body struct {
				Tools []struct {
					Source       string            `json:"source"`
					SourceDetail map[string]string `json:"source_detail"`
				} `json:"tools"`
				Skipped []struct{ Name, Reason, Source string } `json:"skipped"`
			}
			_ = json.Unmarshal([]byte(r.body), &body)
			d := body.Tools[0].SourceDetail
			fmt.Println(body.Tools[0].Source, d["server"], d["transport"], d["prefix"], d["remote_name"])
			fmt.Println("skipped:", body.Skipped[0].Name, "·", body.Skipped[0].Reason, "·", body.Skipped[0].Source)
		}
	}
	// Output:
	// mcp:billing billing stdio svc_ get_invoice
	// skipped: odd · schema too deep · mcp:billing
}

// SkippedImports: a source none of whose tools could be
// imported still names them in the tools record (weft/mcp's
// ImportError.Option builds this).
func ExampleSkippedImports() {
	lp := newRecords()
	local := core.RawTool("lookup", "Look up an order.", nil,
		func(context.Context, json.RawMessage) (string, error) { return "ok", nil }, core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.Say("ok")), local, core.LoggerProvider(lp),
		seam.SkippedImports("mcp:ledger", seam.SkippedImport{Name: "balance", Reason: "schema root is not an object"}))
	if _, err := agt.Generate(context.Background(), core.Prompt("hi")); err != nil {
		return
	}
	lp.mu.Lock()
	defer lp.mu.Unlock()
	for _, r := range lp.records {
		if r.attr("weft.record") == "tools" {
			var body struct {
				Skipped []struct{ Name, Reason, Source string } `json:"skipped"`
			}
			_ = json.Unmarshal([]byte(r.body), &body)
			fmt.Println(body.Skipped[0].Source, body.Skipped[0].Name, "·", body.Skipped[0].Reason)
		}
	}
	// Output: mcp:ledger balance · schema root is not an object
}

// ServeCallAs serves one tool call from outside any run — a
// request a server received, with the client's own idempotency key —
// under the tool's Timeout and result cap, as the loop would run it.
func ExampleServeCallAs() {
	note := core.Tool("add_note", "Add a note to an order.", func(ctx context.Context, _ struct{}) (string, error) {
		c, _ := core.CallFromContext(ctx)
		return "noted under key " + c.IdempotencyKey, nil // pass the key to the notes service
	}, core.Timeout(5*time.Second), core.IdempotentByKey(), core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.Say("unused")), note)
	out, err := seam.ServeCallAs(context.Background(), agt,
		core.ToolCallPart{ID: "req-7", Name: "add_note", Args: json.RawMessage(`{}`)}, core.Call{IdempotencyKey: "client-key-7"})

	fmt.Println(out, err)
	// Output: noted under key client-key-7 <nil>
}

// records is the smallest OpenTelemetry LoggerProvider the examples
// read the tools record from.
type records struct {
	embedded.LoggerProvider
	mu      sync.Mutex
	records []record
}

type record struct {
	attrs map[string]string
	body  string
}

func (r record) attr(k string) string { return r.attrs[k] }

func newRecords() *records { return &records{} }

func (p *records) Logger(string, ...otellog.LoggerOption) otellog.Logger { return recordsLogger{p: p} }

type recordsLogger struct {
	embedded.Logger
	p *records
}

func (recordsLogger) Enabled(context.Context, otellog.EnabledParameters) bool { return true }

func (l recordsLogger) Emit(_ context.Context, r otellog.Record) {
	rec := record{attrs: map[string]string{}, body: r.Body().AsString()}
	r.WalkAttributes(func(kv attribute.KeyValue) bool {
		rec.attrs[string(kv.Key)] = kv.Value.AsString()
		return true
	})
	l.p.mu.Lock()
	l.p.records = append(l.p.records, rec)
	l.p.mu.Unlock()
}
