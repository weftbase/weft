// Package corebridge runs a core agent under the journal engine: Model is
// an engine.Model that makes each model step one core run, through the
// agent's WrapModel chain, with its events, spans and retries; Tools turns
// the agent's tools into engine tools that run each call through
// seam.ServeCallGated, under the agent's WrapTools chain, timeouts,
// result caps and panic containment. The core rules a run keeps (1, 3,
// 7–11) hold for a turn the engine drives.
//
// One read of the agent's tools (seam.ReadTools) per worker feeds
// all three uses: the engine tools Tools builds (what the engine hashes
// and records), the tool list Model's runs show the model
// (seam.UseTools) and the tool each call runs under (ServeCallGated). A
// ToolSource is read once per worker, so it cannot show the model one
// tool, hash another and run a third.
//
// Errors: every error this package builds says "corebridge:" once, at the
// start; a cause is wrapped with %w at the end.
package corebridge

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"

	"go.opentelemetry.io/otel/trace"
)

// Model is the engine.Model of a core agent. Each Respond is one run of
// the agent over the request's transcript, with the request's system text
// (core.Instructions), over Tools (seam.UseTools: the worker's one read of
// the agent's tools, the read its engine tools came from) narrowed to the
// tools the request shows (seam.OnlyTools), under seam.ReturnCalls() so
// the run executes no
// tool: it ends at the first step with calls, every call returned before
// the agent's WrapTools chain, and the engine records and dispatches
// them, so the chain runs once per call, at that dispatch (Tools). The
// run is one step: Respond returns the assistant message that step added,
// with its usage and stop reason. A model that says nothing gives a
// message with no content, never one the transcript already held. A
// max_tokens step with calls is returned as it is: the engine records it
// and runs none of its calls (rule 11, engine.cutCalls).
//
// The provider stamp (J13) is the model that answered the recorded step
// (core.StepRecord.Answered: under mw.Fallback a backup's answer names the
// backup): Provider and Name; API is not known to core and stays empty. A
// reasoning or tool-call signature the adapter left untagged is tagged
// with that provider before it is recorded, so it is sent back only to
// its issuer.
//
// The host sets the worker's System to the agent's instructions
// (core.Agent.Instructions), so they enter agent_rev (J13) and the
// request hashes; with System empty the agent's own instructions apply
// all the same (core.Instructions is not passed). A run with a prompt
// (engine.Request.Prompt) is sent its stored text by
// seam.PromptInstructions instead, so core's telemetry names the prompt
// and hashes the run's id for the text, never the text. The system text the
// run actually sent — the tools' PromptSnippets composed in — is returned
// as Response.SystemHash (core.StepRecord.SystemHash), so the model
// result's req.sys covers it as sent. It sets the worker's Config to
// Config(agent), the params core sends on every step, so they enter
// agent_rev and the request hashes too. An agent with a PrepareStep
// function is not run here (its host refuses it, seam.HasPrepareStep): it
// would rewrite the request after the engine recorded what it shows. No
// run option reaches the step from outside the request: what the model
// is shown and sent is the agent's, under the hashes each model step
// records (J13).
type Model struct {
	Agent *core.Agent
	Tools seam.ToolSet // the worker's read of Agent's tools (seam.ReadTools), as given to Tools
}

// Info is the agent's model (core.InfoOf): the worker resolves the
// compaction window and reserve for it (engine.CompactConfig.Resolve).
func (m Model) Info() core.ModelInfo { return core.InfoOf(m.Agent.Model()) }

// Respond implements engine.Model. A run error (a model failure, a broken
// stream, a request whose tools the agent does not have) is returned as
// it is; the engine ends the turn with it. With req.Live set the run is
// streamed (stream); else it is a Generate, which opens no stream.
func (m Model) Respond(ctx context.Context, req engine.Request) (engine.Response, error) {
	names := make([]string, 0, len(req.Tools))
	for _, t := range req.Tools {
		names = append(names, t.Name)
	}
	if n := len(m.Tools.Tools()); len(names) == 0 && n > 0 {
		// OnlyTools with no names keeps every tool: the model would be
		// shown tools the request's hashes do not cover.
		return engine.Response{}, fmt.Errorf("the request shows no tools and the agent has %d", n)
	}
	opts := []core.RunOption{core.Messages(req.Transcript...), seam.UseTools(m.Tools), seam.OnlyTools(names...)}
	switch p := req.Prompt; {
	case p != nil: // an empty text too, never the agent's own in its place
		opts = append(opts, seam.PromptInstructions(req.System, seam.PromptRef{Name: p.Name, VersionID: p.Version, InstructionsID: req.InstructionsID}))
	case req.System != "":
		opts = append(opts, core.Instructions(req.System))
	}
	msg := core.Message{Role: core.RoleAssistant} // what the step adds; an empty answer adds nothing
	var span trace.SpanContext
	opts = append(opts, seam.ReturnCalls(), seam.FirstStep(req.Index), core.OnMessages(func(ctx context.Context, _ int, msgs []core.Message) {
		span = trace.SpanContextFromContext(ctx)
		for _, m := range msgs {
			if m.Role == core.RoleAssistant {
				msg = m
			}
		}
	}))
	var res *core.RunResult
	var err error
	if req.Live != nil {
		res, err = m.stream(ctx, req.Live, opts)
	} else {
		res, err = m.Agent.Generate(ctx, opts...)
	}
	if err != nil {
		return engine.Response{}, err
	}
	// The step the recorded message came from is the run's last; its
	// Answered names who answered it — a backup under mw.Fallback.
	info, sys := core.InfoOf(m.Agent.Model()), ""
	if n := len(res.Steps); n > 0 {
		info = res.Steps[n-1].Answered
		if h := res.Steps[n-1].SystemHash; h != "" {
			sys = journal.TagH1 + ":" + h // h1 is sha256 hex: journal.ChainHash of the text
		}
	}
	return engine.Response{Message: tagged(msg, info.Provider), Usage: res.Usage, StopReason: res.StopReason,
		Provider: engine.ProviderStamp{Provider: info.Provider, Model: info.Name}, SystemHash: sys, Span: span}, nil
}

// stream is the run Generate makes, run with Agent.Stream so that what
// the model streams reaches live as it arrives: each TextDelta,
// ReasoningDelta and ToolArgsDelta. The events are taken as they come, so
// the run is never held back.
func (m Model) stream(ctx context.Context, live func(core.Event), opts []core.RunOption) (*core.RunResult, error) {
	run := m.Agent.Stream(ctx, opts...)
	for ev, err := range run.Events() {
		if err != nil {
			break // Wait returns it
		}
		switch ev.(type) {
		case core.TextDelta, core.ReasoningDelta, core.ToolArgsDelta:
			live(ev)
		}
	}
	return run.Wait()
}

// Config is the engine's Worker.Config of a core agent: the model params
// every model step of its turns is sent (J13) — the agent's Params,
// Thinking and ToolChoice, and the sequential-batches ask its Parallelism
// of 1 puts on each request (core.ModelRequest.SequentialTools). It is a
// struct marshalled in field order with no HTML escaping, so the same
// params give the same bytes on every worker: agent_rev and each model
// result's cfg hash are taken over them as given (Worker.Config). A
// Params value JSON cannot hold (a NaN or infinite float) fails.
func Config(a *core.Agent) (json.RawMessage, error) {
	type params struct {
		Temperature *float64 `json:"temperature,omitempty"`
		TopP        *float64 `json:"top_p,omitempty"`
		MaxTokens   *int     `json:"max_tokens,omitempty"`
		Stop        []string `json:"stop,omitempty"`
		Seed        *int64   `json:"seed,omitempty"`
	}
	type thinking struct {
		Level  int   `json:"level,omitempty"`
		Budget int64 `json:"budget,omitempty"`
	}
	type toolChoice struct {
		Mode string `json:"mode,omitempty"`
		Name string `json:"name,omitempty"`
	}
	p, th, tc := a.Params(), a.Thinking(), a.ToolChoice()
	cfg := struct {
		Params     params     `json:"params"`
		Thinking   thinking   `json:"thinking"`
		ToolChoice toolChoice `json:"tool_choice"`
		Sequential bool       `json:"sequential,omitempty"`
	}{
		Params:     params{Temperature: p.Temperature, TopP: p.TopP, MaxTokens: p.MaxTokens, Stop: p.Stop, Seed: p.Seed},
		Thinking:   thinking{Level: int(th.Level), Budget: th.Budget},
		ToolChoice: toolChoice{Mode: string(tc.Mode), Name: tc.Name},
		Sequential: a.Parallelism() == 1,
	}
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(cfg); err != nil {
		return nil, fmt.Errorf("model params: %w", err)
	}
	return bytes.TrimSuffix(b.Bytes(), []byte("\n")), nil
}

// Stop is the engine's Worker.Stop of a core agent: its StopWhen
// conditions (seam.Stopped), asked with the turn's steps after each
// model step's calls have their results, as core's loop asks them after a
// step's tool batch. Each Respond is a run of its own that ends at the
// step's calls (seam.ReturnCalls), before any condition could see their
// results: the engine asks here instead.
func Stop(a *core.Agent) func(steps []core.StepRecord) bool {
	return func(steps []core.StepRecord) bool {
		_, ok := seam.Stopped(a, steps)
		return ok
	}
}

// tagged returns msg with every untagged signature tagged with provider
// (J13): a signature means something to its issuer only.
func tagged(msg core.Message, provider string) core.Message {
	if provider == "" {
		return msg
	}
	parts := make([]core.Part, len(msg.Content))
	for i, p := range msg.Content {
		switch v := p.(type) {
		case core.ReasoningPart:
			if v.Signature != "" && v.Provider == "" {
				v.Provider = provider
			}
			p = v
		case core.ToolCallPart:
			if v.Signature != "" && v.Provider == "" {
				v.Provider = provider
			}
			p = v
		}
		parts[i] = p
	}
	return core.Message{Role: msg.Role, Content: parts}
}

// Tools returns set, one read of the agent's tools (seam.ReadTools; the
// same set goes to Model.Tools), as engine tools. Each keeps its name,
// description, PromptSnippet (Tool.Prompt), input schema, replay policy
// as its class, core.Sequential (Tool.Sequential), RequireApproval as an
// engine wait (J3) and the deadline a call to it runs under
// (seam.CallTimeout: its own Timeout, else the agent's Timeout
// Option) as the call's fixed deadline, which the engine enforces
// and the push budget judges (none: engine.DefaultToolTimeout). Its Run
// serves the call with seam.ServeCallGated under the tool of its name in
// set: the handler's core.Call carries the intent's key as IdempotencyKey,
// its attempt as Attempt (the fence value), the call's step id as RunID
// and Approved when its intent cites a decision. With that RunID the
// call is reported as the loop reports its own (rule 3): a ToolStart,
// its ToolFinish and an execute_tool span.
//
// A call the agent's ParkSource names when the model step's calls are
// recorded waits for a decision as a RequireApproval call does
// (engine.Tool.Park), its wait's source park_source. The agent's Output
// submission (core.Output, Agent.OutputTool) is the engine's Answer
// tool: served once like any call, a valid one (result `ok`) ends the
// turn, an invalid one is an `error` the model repairs; the host reads
// the typed output from the session's transcript with
// core.OutputFromTranscript. A tool built with core.Reconcile gets the
// engine's Reconcile: recovery asks it with the intent's key
// before it records a maybe-started call `unknown`, and a "not found"
// runs the call again once the old attempt can no longer land
// (engine.Tool.Reconcile). The answer is recorded as core gives it: a
// result's text, a failure's text as an `error`, an unknown outcome
// (core's OUTCOME_UNKNOWN) as `unknown`, its cause as the detail.
// Each tool's Check is core's own decode of its input
// (seam.CheckToolInput): a person's edit is checked as the call's
// dispatch would decode it, a panic of the input type's own decoder a
// refusal (contained). Its Refuse is core's refusal of look-alike
// keys, made before a grant, a rule or a person judges the call.
func Tools(a *core.Agent, set seam.ToolSet) ([]engine.Tool, error) {
	defs := set.Tools()
	out := make([]engine.Tool, 0, len(defs))
	for _, def := range defs {
		var schema []byte
		if def.InputSchema != nil {
			var err error
			if schema, err = journal.Marshal(def.InputSchema); err != nil {
				return nil, fmt.Errorf("tool %q schema: %w", def.Name, err)
			}
		}
		// Approvals is at most core.MaxApprovals (RequireApprovers), so
		// it fits the uint32 a wait's quorum is recorded as.
		f := seam.ToolFacts(def)
		t := engine.Tool{Name: def.Name, Description: def.Description, Prompt: f.PromptSnippet, Class: f.ReplayClass, Schema: schema,
			Approval: f.RequiresApproval, Quorum: uint32(f.Approvals), Always: f.AllowAlways, Park: parks(a, def.Name), Answer: def.Name == a.OutputTool(),
			Timeout: seam.CallTimeout(a, def), Sequential: f.Sequential, Run: serve(def.Name, f.ReplayClass == seam.ClassSafe, func(ctx context.Context, p core.ToolCallPart, c core.Call, _ engine.ToolCall) (string, error) {
				return seam.ServeCallGated(ctx, a, set, p, c, effects())
			})}
		if fn := f.ApprovalRule; fn != nil {
			t.Rule, t.RuleTimeout = rule(fn), seam.ApprovalRuleTimeout(a, def)
		}
		if fn := f.Reconciler; fn != nil {
			t.Reconcile = reconcile(fn)
		}
		t.Unreadable = func(args json.RawMessage) error { return seam.CheckToolInput(a, def, args) }
		t.Check = contained(t.Unreadable)
		// The input check of a tool with the schema and no decoder of its
		// own: what core refuses of every tool (look-alike keys) alone.
		keys := core.RawTool(def.Name, "", def.InputSchema, func(context.Context, json.RawMessage) (string, error) { return "", nil })
		t.Refuse = func(args json.RawMessage) error { return seam.CheckToolInput(a, keys, args) }
		out = append(out, t)
	}
	return out, nil
}

// contained is check with a panic of the tool's input type (its
// UnmarshalJSON or UnmarshalText) as an error. It names the panic's type
// alone, as the panic may hold the value.
func contained(check func(json.RawMessage) error) func(json.RawMessage) error {
	return func(args json.RawMessage) (err error) {
		defer func() {
			if p := recover(); p != nil {
				err = fmt.Errorf("decoding them ended in a panic of type %T", p)
			}
		}()
		return check(args)
	}
}

// reconcile is the engine's Reconcile of a tool built with
// core.Reconcile: the call's key asked of the system of record, a found
// result recorded as the call's text.
func reconcile(fn core.ReconcileFunc) func(context.Context, engine.ToolCall) (bool, json.RawMessage, error) {
	return func(ctx context.Context, c engine.ToolCall) (bool, json.RawMessage, error) {
		found, result, err := fn(ctx, c.Key)
		if err != nil || !found {
			return false, nil, err
		}
		b, err := journal.Marshal(result)
		return err == nil, b, err
	}
}

// rule is the engine Rule of a tool built with core.ApprovalRule: its
// Verdict read as the engine's outcome (OutcomeApprove, OutcomeDeny with
// the refusal's reason, "" for AskApprover).
func rule(fn func(context.Context, core.ToolCallPart) core.Verdict) func(context.Context, core.ToolCallPart) (string, string) {
	return func(ctx context.Context, call core.ToolCallPart) (string, string) {
		switch o, reason := seam.VerdictOf(fn(ctx, call)); o {
		case core.OutcomeApprove:
			return engine.OutcomeApprove, ""
		case core.OutcomeDeny:
			return engine.OutcomeDeny, reason
		}
		return "", ""
	}
}

// ResultCap is the engine's Worker.ResultCap of a: the cap of the tool of
// that name in set (seam.ResultCap), the agent's for one it does not have.
func ResultCap(a *core.Agent, set seam.ToolSet) func(tool string) int {
	caps, other := map[string]int{}, seam.ResultCap(a, nil)
	for _, def := range set.Tools() {
		caps[def.Name] = seam.ResultCap(a, def)
	}
	return func(tool string) int {
		if n, ok := caps[tool]; ok {
			return n
		}
		return other
	}
}

// parks is the engine Park rule of one tool: the agent's ParkSources
// (seam.ParkSource, a debugger's breakpoints), read when a model step's
// calls are recorded, name it — journal.ParkSource. Each source is read,
// also after one that panicked and names nothing. A source's panic
// reaches the engine, which contains and reports it and parks the call
// (failing closed, as a core run does); nil when the agent has no source.
func parks(a *core.Agent, name string) func(context.Context) string {
	sources := seam.ParkSources(a)
	if len(sources) == 0 {
		return nil
	}
	return func(ctx context.Context) string {
		var failed any
		names := func(fn func(context.Context) []string) bool {
			defer func() {
				if p := recover(); p != nil {
					failed = p
				}
			}()
			return slices.Contains(fn(ctx), name)
		}
		if slices.ContainsFunc(sources, names) {
			return journal.ParkSource
		}
		if failed != nil {
			panic(failed)
		}
		return ""
	}
}

// Answered is the Run of t, a tool Tools made from set, for a worker that
// runs no tool: the call is served as Tools' Run serves it, answer in the
// place of the tool and of all middleware (seam.AnswerCall).
func Answered(a *core.Agent, set seam.ToolSet, t engine.Tool, answer func(context.Context, engine.ToolCall) (string, error)) func(context.Context, engine.ToolCall) (json.RawMessage, error) {
	return serve(t.Name, t.Class == seam.ClassSafe, func(ctx context.Context, p core.ToolCallPart, c core.Call, ec engine.ToolCall) (string, error) {
		return seam.AnswerCall(ctx, a, set, p, c, func(ctx context.Context, _ core.ToolCallPart) (string, error) {
			return answer(ctx, ec)
		})
	})
}

// serve is the Run of one tool: the call served by dispatch, which runs
// it through the agent under the tool of its name in the worker's set,
// Approved when its intent cites a decision, under the effect gate
// (effects), or has it answered from outside (Answered). safe says that the tool is
// Idempotent: its lost answer is an ordinary failure, as in a run (the
// call may run again), never an unknown outcome. Every call reaching it was
// judged by the decision chain, so it runs Approved when its intent cites
// a decision or a grant; an error a layer returns (ErrApprovalRequired
// included) is the call's `error` result.
func serve(name string, safe bool, dispatch func(context.Context, core.ToolCallPart, core.Call, engine.ToolCall) (string, error)) func(context.Context, engine.ToolCall) (json.RawMessage, error) {
	return func(ctx context.Context, c engine.ToolCall) (json.RawMessage, error) {
		if c.Live != nil {
			// The handler's ReportProgress: live only (engine.Live's Tool).
			live := c.Live
			// So are the events of a Subagent's child run.
			ctx = seam.WithNested(seam.WithProgress(ctx, func(p core.ToolProgress) { live(p) }), func(n core.Nested) { live(n) })
		}
		out, err := dispatch(seam.WithUsage(ctx, c.Spent), core.ToolCallPart{ID: c.CallID, Name: name, Args: c.Args},
			core.Call{RunID: c.Step, Step: c.Index, IdempotencyKey: c.Key, Attempt: c.Attempt, Approved: c.Approved}, c)
		if !safe && errors.Is(err, core.ErrOutcomeUnknown) {
			return nil, fmt.Errorf("%w: %s", engine.ErrOutcomeUnknown, unknownCause(err.Error()))
		}
		if err != nil {
			return nil, err
		}
		return journal.Marshal(out)
	}
}

// effects is the dispatch gate of one served call: a call that is not
// Idempotent starts only as the served call itself (the engine recorded
// its intent) or as an inner call (seam.CallTool from a handler)
// whose dispatching call is one this gate let start that way, at any
// depth. An Idempotent call may run again on recovery, so its handler
// starts no effect: an inner call of it that is not Idempotent is
// refused, and the handler reads an error wrapping core.ErrNotDispatched.
func effects() seam.DispatchFunc {
	var mu sync.Mutex
	started := map[string]bool{}
	return func(_ context.Context, c core.Call, def *core.ToolDef) error {
		if def == nil || seam.ToolFacts(def).ReplayClass == seam.ClassSafe {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if c.Outer != "" && !started[c.Outer] {
			return fmt.Errorf("call %q of tool %q is dispatched from call %q, which starts no effect (an Idempotent call may run again on recovery)", c.CallID, c.Name, c.Outer)
		}
		started[c.CallID] = true
		return nil
	}
}

// unknownCause is the clause of core's OUTCOME_UNKNOWN text that says why,
// between the code and the one unknown sentence; the engine shows it back
// in the same place, so the model reads core's text (ADR 0033). A text the
// result cap cut keeps whatever follows the code.
func unknownCause(text string) string {
	text = strings.TrimPrefix(text, core.CodeOutcomeUnknown+": ")
	return strings.TrimSuffix(text, "; "+engine.UnknownText)
}
