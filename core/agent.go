package core

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"sync"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/trace"
)

const (
	defaultMaxSteps        = 10
	defaultParallelism     = 4
	defaultMaxModelRetries = 3
	// defaultResultCap bounds a single tool result's text so a runaway
	// tool cannot silently fill the context window. 64 KiB.
	defaultResultCap = 64 << 10
)

// Option configures an Agent at construction. Options are small values
// returned by this package's option constructors — Name, Instructions,
// MaxSteps, StopWhen, WrapModel, WrapTools, Tap, ToolSource and the rest
// of the functions that return Option or one of its dual types (an
// InstructionsOption, MaxStepsOption, … is a RunOption too), the
// PolicyOptions (MaxResultBytes, Timeout, StrictInput) — and by the tool
// constructors: a *ToolDef is an Option. Options composes several into
// one.
type Option interface {
	apply(*Agent)
}

type optionsOption []Option

func (o optionsOption) apply(a *Agent) {
	for _, opt := range o {
		if opt != nil {
			opt.apply(a)
		}
	}
}

// Options composes several options into one, applied in order — a
// family of tools and policy closed over its dependencies as a single
// value. A plugin is `func(deps) core.Option`, and dependencies are
// parameters, never globals; nothing registers itself, so there is no
// registry, no scopes, no dedup. Nil entries are ignored; duplicate
// tool names still panic at New. Nesting composes by construction.
func Options(opts ...Option) Option { return optionsOption(opts) }

// InstructionsOption is accepted by both New and Stream/Generate (the
// ThinkingOption shape): the system prompt is as per-question as
// reasoning depth. On an agent it is every run's default; on a run it
// replaces that default for the run alone.
type InstructionsOption interface {
	Option
	RunOption
}

type instructionsOption struct{ text string }

func (o instructionsOption) apply(a *Agent) { a.system = o.text }
func (o instructionsOption) applyRun(c *runConfig) {
	c.system, c.systemSet, c.prompt = o.text, true, nil
}

// Instructions sets the agent's system prompt. As an Option it is every
// run's default; as a RunOption it replaces the prompt for one run —
// the playground's prompt experiment, one run wide, no second agent
// built (ADR 0024 D5). Manifest keeps reporting the
// agent's construction-time prompt.
func Instructions(text string) InstructionsOption { return instructionsOption{text} }

// MaxStepsOption is accepted by both New and Stream/Generate (the
// ThinkingOption shape), with one rule on the run side: a run may only
// lower the agent's budget.
type MaxStepsOption interface {
	Option
	RunOption
}

type maxStepsOption struct{ n int }

func (o maxStepsOption) apply(a *Agent) {
	if err := checkMaxSteps(o.n); err != nil {
		refuse(err)
	}
	if o.n > 0 {
		a.maxSteps = o.n
	}
}

func (o maxStepsOption) applyRun(c *runConfig) {
	if err := checkMaxSteps(o.n); err != nil {
		c.refuseRun(err)
		return
	}
	if o.n > 0 {
		c.maxSteps, c.maxStepsSet = o.n, true
	}
}

// MaxSteps is the safety budget: the most model calls a run may make
// (default 10). Exceeding it fails the run with ErrMaxSteps — a runaway
// loop is a failure to surface, never a quiet success. Use StopWhen for
// the intended end of a run. As an Option it bounds every run; as a
// RunOption it may only LOWER the agent's value for the run — a raise
// fails the run with ErrInvalidRunOption before any model call, because
// a per-run raise is not a budget, it is the budget escaping
// (ADR 0024 D5). 0 means the default; a negative n panics at New and
// fails a run with ErrInvalidRunOption.
func MaxSteps(n int) MaxStepsOption { return maxStepsOption{n} }

type usageLimitOption struct{ max Usage }

func (o usageLimitOption) apply(a *Agent) { a.usageLimit = o.max }

// UsageLimit bounds a run's total token usage — the run's own model
// calls plus every subagent's (RunResult.Usage). A field left zero is
// unlimited. The limit is checked after each step, before the loop
// makes another model call: a step that ends the run — final answer,
// StopWhen, pending approvals — may overshoot and still succeed,
// because a budget's job is to stop further spend, not to discard
// finished work. Exceeding it fails the run with ErrUsageLimit and the
// partial transcript on RunError.Result. There is no default limit:
// the right value is workload-specific, and MaxSteps is the default
// budget. Usage.Total() is not a separate limit — a caller who wants a
// total sets both fields. A Subagent child's usage is counted when the
// child run returns; a child the loop abandoned — its call's Timeout
// passed, or the run was canceled under it — is not counted at all:
// what it spent (its goroutine runs on until it honours its context)
// is reported on its own run's record but reaches neither
// RunResult.Usage nor this limit.
// Give delegations a Timeout their child honours, and a UsageLimit of
// their own on the child agent. In a session (weft/thread) the limit
// bounds one turn, a Subagent child's usage counted as in a run; what
// the child session of a thread.Subagent spent counts once it answered.
// A negative field panics, and so does CachedInputTokens,
// CacheWriteTokens or ReasoningTokens when set: only InputTokens and
// OutputTokens are limits, and each contains its parts.
func UsageLimit(max Usage) Option {
	if max.InputTokens < 0 || max.OutputTokens < 0 || max.CachedInputTokens < 0 || max.CacheWriteTokens < 0 || max.ReasoningTokens < 0 {
		refuseValue("UsageLimit(%+v): a limit cannot be negative; a zero field is unlimited", max)
	}
	if max.CachedInputTokens > 0 || max.CacheWriteTokens > 0 || max.ReasoningTokens > 0 {
		refuseValue("UsageLimit(%+v): only InputTokens and OutputTokens can be limited", max)
	}
	return usageLimitOption{max}
}

type maxModelRetriesOption struct{ n int }

func (o maxModelRetriesOption) apply(a *Agent) {
	if o.n > 0 {
		a.maxModelRetries = o.n
	}
}

type detectLoopsOption struct{ repeats int }

func (o detectLoopsOption) apply(a *Agent) {
	if o.repeats > 0 {
		a.detectLoops = o.repeats
	}
}

// prepareFunc is the PrepareStep signature.
type prepareFunc = func(ctx context.Context, step int, req ModelRequest) (ModelRequest, error)

type prepareStepOption struct{ fn prepareFunc }

func (o prepareStepOption) apply(a *Agent) {
	if o.fn != nil {
		a.prepare = append(a.prepare, o.fn)
	}
}

// PrepareStep installs a function the loop calls before every model
// call, with the request it built for step: the agent's instructions,
// the transcript so far, the step's tool snapshot, the run's thinking
// level. The function returns the request the step uses — trimmed
// messages, a subset of tools, a rewritten system — or an error that
// fails the run. What it returns is what the step advertises and
// dispatches against: a tool it removes cannot be called that step, and
// a ToolDef it adds can. PromptSnippets are composed after it, from the
// tools it returns, so removing a tool removes its snippet without the
// function having to know snippets exist. The request is a copy the
// function may mutate freely: message parts, argument bytes, tool
// definitions, and the values behind Params' pointers and its Stop
// slice are cloned before the chain runs, so in-place writes reach
// neither the transcript, the agent's frozen registry, nor the
// agent's (or a run option's) Params — every step starts from the
// values as set. The
// transcript in RunResult is never affected; only the request is. It
// runs before the model seam, so WrapModel middleware sees the
// prepared request. Several PrepareStep options run in order, each
// receiving the previous one's result. A nil function is ignored. A
// panic in it fails the run with a *RunError wrapping ErrRunPanicked,
// under Generate and Stream alike. Like ToolSource, it is one of the
// two knobs that can break a
// prompt-cache prefix — trim deliberately.
func PrepareStep(fn func(ctx context.Context, step int, req ModelRequest) (ModelRequest, error)) Option {
	return prepareStepOption{fn}
}

// DetectLoops fails a run with ErrLoopDetected when repeats consecutive
// steps request the same set of tool calls — the same names with the
// same arguments, byte for byte as the model wrote them ({"a":1} and
// {"a": 1} differ), in any order. When several limits are passed at once
// the first of these is the error: MaxModelRetries, UsageLimit,
// DetectLoops, MaxSteps. Varying arguments are not a loop: a
// corrected retry has a different signature. Results are not part of
// the signature: a tool whose output carries a timestamp must not hide
// a loop, and a result-inclusive hash would miss it. Off by default
// (DetectLoops(0)); the CLI scaffold writes DetectLoops(5). repeats of
// 1 (every step a loop) or below 0 panics.
func DetectLoops(repeats int) Option {
	if repeats < 0 || repeats == 1 {
		refuseValue("DetectLoops(%d): a loop is 2 or more repeats; 0 means off (the default)", repeats)
	}
	return detectLoopsOption{repeats}
}

// MaxModelRetries sets how many consecutive RETRY results (see
// ModelRetry) one tool may produce in a run before the run fails with
// ErrModelRetriesExceeded (default 3). The count is per tool name — two
// parallel calls to the same tool both retrying count as two — and a
// successful result for the tool resets it. Calls a resume approves
// do not feed the counter: they run before step 0 and belong to no
// step (ADR 0007). 0 means the default; a negative n panics.
func MaxModelRetries(n int) Option {
	if n < 0 {
		refuseValue("MaxModelRetries(%d): a retry bound cannot be negative; 0 means the default (%d)", n, defaultMaxModelRetries)
	}
	return maxModelRetriesOption{n}
}

// ParallelismOption is accepted by both New and Stream/Generate (the
// ThinkingOption shape), with the MaxStepsOption rule: a run may only
// lower the agent's width.
type ParallelismOption interface {
	Option
	RunOption
}

type parallelismOption struct{ n int }

func (o parallelismOption) apply(a *Agent) {
	if err := checkParallelism(o.n); err != nil {
		refuse(err)
	}
	if o.n > 0 {
		a.parallelism = o.n
	}
}

func (o parallelismOption) applyRun(c *runConfig) {
	if err := checkParallelism(o.n); err != nil {
		c.refuseRun(err)
		return
	}
	if o.n > 0 {
		c.parallelism, c.parallelismSet = o.n, true
	}
}

// Parallelism sets the maximum number of a step's tool calls executing at
// once (default 4). As an Option it bounds every run; as a RunOption it
// may only LOWER the agent's value for the run — a raise fails with
// ErrInvalidRunOption before any model call (the MaxSteps rule; the
// per-run knob is for safety, not for escape). 0 means the default; a
// negative n panics at New and fails a run with ErrInvalidRunOption.
// Parallelism(1) runs a step's calls one at a time, in call
// order, each finishing before the next starts (the setting for tools
// with shared state), and sets ModelRequest.SequentialTools, so
// adapters ask the provider not to emit parallel batches in the first
// place. A tool that must run alone among parallel ones takes
// Sequential.
func Parallelism(n int) ParallelismOption { return parallelismOption{n} }

type sequentialOption struct{}

func (sequentialOption) applyTool(t *ToolDef) { t.sequential = true }

// Sequential makes the tool a barrier in its step: the dispatcher lets
// every in-flight call of the step finish, runs this call alone, then
// resumes the step's parallelism for the calls after it. The step's
// other tools keep running in parallel; only this one is serialized.
// Tools start in call order under any parallelism. For an agent whose
// calls all run one at a time, use Parallelism(1).
func Sequential() ToolOption { return sequentialOption{} }

// ModelMiddleware wraps a Model, the chi shape: it sees every
// ModelRequest the loop builds and every event the inner model yields,
// and may retry, substitute, log, or rewrite. Implementations should
// forward Info (see InfoOf) so RunStart.Model and the manifest still
// name the underlying model, and declare the model they wrap with
// Unwrap (see the Unwrap helper) so a caller can walk the chain one
// middleware at a time.
type ModelMiddleware func(next Model) Model

type wrapModelOption []ModelMiddleware

func (o wrapModelOption) apply(a *Agent) {
	for _, m := range o {
		if m != nil {
			a.modelMW = append(a.modelMW, m)
		}
	}
}

// WrapModel installs model middleware around the agent's model. The
// first middleware listed is the outermost — WrapModel(a, b) calls
// a(b(model)) — and successive WrapModel options append inward. The
// chain is built once, at New, and sees each step's ModelRequest as the
// loop built it. The reference set is in package mw: Retry, Fallback,
// Log, RepairJSON. Nil entries are ignored.
func WrapModel(mw ...ModelMiddleware) Option { return wrapModelOption(mw) }

// InfoOf reports m's ModelInfo when it implements the optional
//
//	interface{ Info() ModelInfo }
//
// and the zero ModelInfo otherwise. Model middleware forwards identity
// with it: func (w *wrapper) Info() core.ModelInfo { return core.InfoOf(w.next) }.
func InfoOf(m Model) ModelInfo {
	if m, ok := m.(interface{ Info() ModelInfo }); ok {
		return m.Info()
	}
	return ModelInfo{}
}

// Unwrap reports the Model one level inside m — the model a middleware
// wrapper wraps — or nil when m does not implement the optional
//
//	interface{ Unwrap() Model }
//
// convention (the same shape as InfoOf's). Model middleware declares
// its inner model with it — func (w *wrapper) Unwrap() core.Model
// { return w.next } — so a caller walks a chain one middleware at a
// time, without knowing the wrapper types:
//
//	for m := agt.Model(); m != nil; m = core.Unwrap(m) { … }
//
// The walk ends at the first non-wrapper, which is the model New was
// given unless user middleware wrapped something of its own.
func Unwrap(m Model) Model {
	if m, ok := m.(interface{ Unwrap() Model }); ok {
		return m.Unwrap()
	}
	return nil
}

// ThinkingOption is accepted by both New and Stream/Generate: reasoning
// depth is a per-question concern, not a per-agent one. On an agent it
// is the default for every run; on a run it overrides that default.
type ThinkingOption interface {
	Option
	RunOption
}

type thinkingOption struct{ cfg ThinkingConfig }

func (o thinkingOption) apply(a *Agent) {
	if err := checkThinking(o.cfg); err != nil {
		refuse(err)
	}
	a.thinking = o.cfg
}

func (o thinkingOption) applyRun(c *runConfig) {
	if err := checkThinking(o.cfg); err != nil {
		c.refuseRun(err)
		return
	}
	c.thinking, c.thinkingSet = o.cfg, true
}

// Thinking sets the reasoning level for the agent's model calls. As an
// Option it is every run's default; as a RunOption it overrides that
// default for one run — the quick-ask shape: fast by default, think on
// demand, without rebuilding the agent.
//
//	agt := core.New(m, core.Thinking(core.ThinkingConfig{Level: core.ThinkOff}))
//	agt.Generate(ctx, core.Thinking(core.ThinkingConfig{Level: core.ThinkHigh}), core.Prompt(q))
//
// The zero Level keeps the provider default; adapters map what the
// provider can express and document what they drop. A run-level
// Thinking merges with the agent's field by field, as Params does: a
// Level the run sets (not ThinkUnset) wins, a positive Budget wins, the
// rest stays the agent's. A run's ThinkOff over an agent's Budget sends
// both, and Off wins over the Budget at the adapter. A Budget its
// provider refuses beside the request's Params (one at or above
// MaxTokens on anthropic) is sent as is: see Params. A Level outside
// ThinkUnset..ThinkHigh or a negative Budget panics at New and fails a
// run with ErrInvalidRunOption.
func Thinking(cfg ThinkingConfig) ThinkingOption { return thinkingOption{cfg} }

// ToolChoiceOption is accepted by both New and Stream/Generate: which
// tool calls a step must make is a per-question concern as much as a
// per-agent one (the ThinkingOption shape).
type ToolChoiceOption interface {
	Option
	RunOption
}

type toolChoiceOption struct{ cfg ToolChoiceConfig }

func (o toolChoiceOption) apply(a *Agent) {
	if err := checkToolChoiceShape(o.cfg); err != nil {
		refuse(err)
	}
	a.toolChoice = o.cfg
}

func (o toolChoiceOption) applyRun(c *runConfig) {
	if err := checkToolChoiceShape(o.cfg); err != nil {
		c.refuseRun(err)
		return
	}
	c.toolChoice, c.toolChoiceSet = o.cfg, true
}

// ToolChoice forces the agent's model calls to include (or forbear
// from) tool calls. As an Option it is every run's default; as a
// RunOption it overrides that default for one run:
//
//	// a router: the first step must call classify
//	agt := core.New(m, classify, core.ToolChoice(core.ToolChoiceConfig{Mode: core.ToolChoiceNamed, Name: "classify"}))
//	// a final step that must answer in text, cache prefix intact
//	agt.Generate(ctx, core.ToolChoice(core.ToolChoiceConfig{Mode: core.ToolChoiceNone}), core.Prompt(q))
//
// Modes: Any (some tool must be called), Named (Name must be — the
// router and eval-harness shape), None (no call may be made; the
// catalogue stays advertised, so a prompt-cache prefix on the tool
// definitions survives), Auto (the zero value: provider default,
// nothing sent). A PrepareStep function can rewrite the request's
// ToolChoice per step — force classify on step 0, then auto — the same
// way it rewrites tools. An unknown mode, a Name under a mode other
// than Named, or Named without a Name panics at New and fails a run
// with ErrInvalidRunOption; a choice the step's tool snapshot cannot
// satisfy (no tools, a name not advertised) fails the run with a
// descriptive error.
func ToolChoice(cfg ToolChoiceConfig) ToolChoiceOption { return toolChoiceOption{cfg} }

// ParamsOption is accepted by both New and Stream/Generate: sampling
// knobs are as per-question as a forced choice (the ThinkingOption
// shape).
type ParamsOption interface {
	Option
	RunOption
}

type paramsOption struct{ p RequestParams }

func (o paramsOption) apply(a *Agent) {
	if err := validateParams(o.p); err != nil {
		refuse(err)
	}
	a.params = o.p
}

func (o paramsOption) applyRun(c *runConfig) {
	if err := validateParams(o.p); err != nil {
		c.refuseRun(err)
		return
	}
	c.params, c.paramsSet = o.p, true
}

// Params sets the agent's default sampling knobs — Temperature, TopP,
// MaxTokens, Stop, Seed — for every run's model calls; as a RunOption
// it overrides that default for one run:
//
//	agt := core.New(m, core.Params(core.RequestParams{Temperature: ptr(0.2)}))
//	agt.Generate(ctx, core.Params(core.RequestParams{Temperature: ptr(0.9)}), core.Prompt(q))
//
// It is the one place these knobs are set: the first-party adapters
// take none at construction. A nil or empty field sends nothing for
// that knob (the provider's default applies). A run-level Params
// merges with the agent's field by field: a field the run sets wins
// (a pointer to 0 is set: Temperature 0 is sent), a field it leaves
// unset — a nil pointer, an empty Stop, a MaxTokens of 0 (0 means the
// default) — keeps the agent's value. So
// an agent with Temperature 0.2 and a run with MaxTokens 100 sends
// both. A run cannot unset a knob the agent set. A PrepareStep
// function can edit the request's Params per step ("cold for
// classification steps, creative for drafting" is a two-line
// function). Adapters drop knobs their provider lacks, and the
// provider's own limits apply (google narrows Seed to int32). weft
// checks no provider rule: a combination the provider refuses (a
// thinking budget at or above MaxTokens, a temperature beside
// thinking) is sent as given, and the provider's 400 fails the run —
// a *RunError carrying the SDK's error (mw.HTTPStatus 400), error.type
// model_error, not retried by mw.Retry. Each adapter's package doc
// says the same. A negative MaxTokens, a negative or NaN Temperature,
// or a TopP outside [0, 1] panics at New and fails a run with
// ErrInvalidRunOption.
func Params(p RequestParams) ParamsOption { return paramsOption{p} }

type maxResultBytesOption struct{ n int }

func (o maxResultBytesOption) apply(a *Agent) { a.resultCap = o.n }

func (o maxResultBytesOption) applyTool(t *ToolDef) {
	t.resultCap = o.n
	t.capSet = true
}

type nameOption struct{ name string }

func (o nameOption) apply(a *Agent) {
	if o.name != "" {
		a.name = o.name
	}
}

// Name names the agent: it appears on RunStart.Agent and in the
// manifest, which requires it (core.Manifest errors on unnamed agents).
// A name is 1 to 64 bytes of [A-Za-z0-9._:-], starting with a letter or
// digit (a session's agent-name grammar); "" means the default (no
// name), and any other name panics.
func Name(name string) Option {
	if err := checkAgentName(name); err != nil {
		refuse(err)
	}
	return nameOption{name}
}

type tapOption struct{ fn func(context.Context, Event) }

func (o tapOption) apply(a *Agent) {
	if o.fn != nil {
		a.taps = append(a.taps, o.fn)
	}
}

// Tap registers an observer that sees every event of every run,
// including runs made with Generate, synchronously and in emission order
// on the emitting goroutine. It must be fast and must not block: it runs
// under the event-ordering lock, so a slow tap delays every tool event
// of its step and blocks the emitting tool goroutines — the same
// consumer-speed coupling Run.Events documents. Slow observation (a
// database write, a network sink) must not happen inside the tap: hand
// each event to a queue and drain it on your own goroutine;
// ExampleTap_async is the tested pattern. Taps run in registration
// order; a panic in one is recovered, counted (the run's weft.tap.panics), and
// dropped, so a broken observer cannot break a run. Taps observe and
// cannot change anything — behaviour attaches at the two middleware
// seams. ctx is the run's context, which carries the run's span, so a
// tap that starts its own spans parents them under it for free.
func Tap(fn func(ctx context.Context, ev Event)) Option { return tapOption{fn} }

type onRunEndOption struct {
	fn func(context.Context, *RunResult, error)
}

func (o onRunEndOption) apply(a *Agent) {
	if o.fn != nil {
		a.onRunEnd = append(a.onRunEnd, o.fn)
	}
}

// OnRunEnd registers an observer the loop calls exactly once per run,
// after RunFinish is delivered or the RunError is built and before Run
// returns — the outcome signal a tap cannot carry: a failed run emits
// no event after its last delivered one (ADR 0004), so failure is
// invisible to Tap, and neither middleware seam wraps the run. res is
// the run's result and err its error: on success err is nil and res is
// complete; on failure err is the *RunError and res its partial
// transcript (ADR 0002) — the same value RunError.Result holds; on
// cancellation err is the RunError wrapping the ctx error. For a
// Subagent's child run it fires inside the parent's tool call, like
// the child's events, and res.ID names the child. A run that fails
// with a contained panic (ErrRunPanicked: a PrepareStep function is
// arbitrary user code) fires it like any other failure.
// Like Tap it observes and cannot change anything (ADR 0006's note:
// not a third seam — a seam wraps a call, this observes an outcome);
// a panic in it is contained as a Tap's is, but not counted: the run's span has ended.
// Several OnRunEnd options run in registration order. ctx is the run's
// span-carrying context. A recorder of its own pairs it with Tap: Tap
// for the event stream, OnRunEnd for the result and the failure.
func OnRunEnd(fn func(ctx context.Context, res *RunResult, err error)) Option {
	return onRunEndOption{fn}
}

type tracerProviderOption struct{ tp trace.TracerProvider }

func (o tracerProviderOption) apply(a *Agent) {
	if o.tp != nil {
		a.tracerProvider = o.tp
	}
}

// TracerProvider sets the OpenTelemetry tracer provider the agent's
// runs report spans to. Without it, runs use the global provider
// (otel.GetTracerProvider), which is a no-op until an SDK registers
// one — so a program that sets up an SDK gets weft's spans with no
// option at all. Tests and dependency-injected programs pass their
// own provider here instead of touching the global. Every run reports
// one invoke_agent span, one chat span per model call, and one
// execute_tool span per executed tool call, with the GenAI semantic
// attributes (ADR 0016); no message or tool-argument content is ever
// put on a span.
func TracerProvider(tp trace.TracerProvider) Option { return tracerProviderOption{tp} }

type loggerOption struct{ l *slog.Logger }

func (o loggerOption) apply(a *Agent) { a.logger = o.l }

// Logger sets the logger the agent's runs report to, at Debug level:
// one line when a run starts and ends, one per model call, one per tool
// call — run and call ids, the model, durations, usage, stop reasons
// and outcomes; never message text, tool arguments or tool results.
// Error text is the one exception: a failed run, model call or tool
// call logs the error it returned, because a log is the caller's. Two
// lines are warnings: an approval rule that panicked, and a Subagent child
// refused for a tool without an approval choice. nil (the
// default) means slog.Default, which is silent until its handler
// enables Debug, so weft logs only warnings in a program that did not ask;
// slog.New(slog.DiscardHandler) turns the lines off outright. The
// lines carry the span-carrying context, so a handler that bridges to
// OTel correlates them with the spans for free. mw.Log and mw.Audit
// are separate: middleware the caller places, at the level the caller
// chooses.
func Logger(l *slog.Logger) Option { return loggerOption{l} }

// MaxResultBytes sets the maximum size of one tool result's text, in
// bytes (default 64 KiB). The loop caps longer results — successes,
// failures, and panics alike — cutting on a rune boundary and appending a
// marker the model can see, so it knows the output is partial.
// MaxResultBytes(0) removes the cap; a negative n panics. On a
// tool it overrides the agent's cap for that tool alone — a per-tool
// MaxResultBytes(0) lifts the cap for a tool whose output must arrive
// whole. The cap is run policy: ToolDef.Invoke returns uncapped
// output.
func MaxResultBytes(n int) PolicyOption {
	if n < 0 {
		refuseValue("MaxResultBytes(%d): a cap cannot be negative; 0 removes the cap", n)
	}
	return maxResultBytesOption{n}
}

// StopCondition decides, after a step's tool calls have run, whether the
// run is complete. It sees every step so far; the last element is the step
// just finished. Returning true ends the run successfully without another
// model call. The built-ins — HasToolCall, StepCountIs — also implement
// fmt.Stringer so the manifest (ADR 0012) can name them; adapt an
// ordinary function with StopFunc.
type StopCondition interface {
	Stop(steps []StepRecord) bool
}

// StopFunc adapts an ordinary function to a StopCondition, the
// http.HandlerFunc shape.
type StopFunc func(steps []StepRecord) bool

// Stop ends the run when f says so.
func (f StopFunc) Stop(steps []StepRecord) bool { return f(steps) }

type stopWhenOption []StopCondition

func (o stopWhenOption) apply(a *Agent) {
	for _, c := range o {
		if f, ok := c.(StopFunc); c != nil && (!ok || f != nil) {
			a.stops = append(a.stops, c)
		}
	}
}

// StopWhen adds stop conditions; the run ends when any one is met. Without
// StopWhen a run ends when the model replies without requesting tools.
// Compose the built-ins — HasToolCall, StepCountIs — or write your own:
//
//	core.StopWhen(core.HasToolCall("submit_answer"))
//	core.StopWhen(core.StopFunc(func(steps []core.StepRecord) bool { ... }))
//
// Stop conditions are the intended end of a run; MaxSteps is the safety
// budget behind them. Nil entries, a nil StopFunc among them, are ignored.
func StopWhen(conds ...StopCondition) Option { return stopWhenOption(conds) }

// HasToolCall stops the run once the step just finished called any of
// the named tools — the "final answer tool" pattern.
func HasToolCall(names ...string) StopCondition {
	return hasToolCall{names: names}
}

type hasToolCall struct{ names []string }

func (h hasToolCall) Stop(steps []StepRecord) bool {
	if len(steps) == 0 {
		return false
	}
	last := steps[len(steps)-1]
	for _, c := range last.ToolCalls {
		if slices.Contains(h.names, c.Name) {
			return true
		}
	}
	return false
}

func (h hasToolCall) String() string { return "has_tool_call:" + strings.Join(h.names, ",") }

// StepCountIs stops the run after exactly n steps, successfully — unlike
// MaxSteps, which treats reaching the budget as a failure. n below 1
// panics: no run stops before its first step.
func StepCountIs(n int) StopCondition {
	if n < 1 {
		refuseValue("StepCountIs(%d): a run stops after 1 step or more", n)
	}
	return stepCountIs{n: n}
}

type stepCountIs struct{ n int }

func (s stepCountIs) Stop(steps []StepRecord) bool { return len(steps) >= s.n }

func (s stepCountIs) String() string { return fmt.Sprintf("step_count_is:%d", s.n) }

// Agent is an immutable, reusable value: a model, a system instruction, a
// tool set, and an execution policy. Build it once with New; run it many
// times, concurrently if you like — runs share no state, and the
// registered tool set is frozen at construction (see ToolDef).
type Agent struct {
	model           Model
	system          string
	tools           map[string]*ToolDef
	toolList        []*ToolDef
	toolSource      func() []*ToolDef
	parkSources     []func(context.Context) []string
	stops           []StopCondition
	maxSteps        int
	usageLimit      Usage
	maxModelRetries int
	detectLoops     int
	prepare         []func(context.Context, int, ModelRequest) (ModelRequest, error)
	parallelism     int
	resultCap       int
	toolTimeout     time.Duration
	ruleTimeout     time.Duration // ApprovalRuleTimeout on the agent: every rule's bound its tool does not set
	strict          bool
	taps            []func(context.Context, Event)
	onRunEnd        []func(context.Context, *RunResult, error)
	name            string
	thinking        ThinkingConfig
	toolChoice      ToolChoiceConfig
	params          RequestParams
	modelMW         []ModelMiddleware
	toolMW          []ToolMiddleware
	// skipped are SkippedImports' entries: the tools record's skipped[]
	// beside the ones the offered tools carry.
	skipped        []skippedEntry
	tracerProvider trace.TracerProvider
	loggerProvider log.LoggerProvider
	// records is the provider resolved at New (the option's, else the
	// global one), what LoggerProvider returns.
	records log.LoggerProvider
	// traces is the tracer provider resolved at New, the same way —
	// what TracerProvider returns.
	traces trace.TracerProvider
	logger *slog.Logger
	// content is the Content option's override of the capture question:
	// nil means "as the logger in force says", resolved at each emission.
	content *bool
	// obs is the loop's own reporting at the run's phases (ADR 0016):
	// spans to the tracer, lines to the logger. Built once, below.
	obs observer
	// manifestHash is sha256(Manifest(this agent)) computed once at New
	// for a named agent — "which version of this agent ran", on every
	// run's invoke_agent span and run_start record (ADR 0024). "" when
	// the agent is unnamed (the manifest requires a name).
	manifestHash string
	// treeHash is the same hash for any agent, named or not: sha256 of
	// its one-agent manifest document. A Subagent tool delegating to
	// this agent carries it into its own agent's manifest, so a parent's
	// hash covers its whole delegation tree. Agents are immutable after
	// New and a child exists before any Subagent names it, so the
	// pinning has no cycle to follow: each agent hashes its children's
	// finished hashes, never their trees again.
	treeHash string
	// instructionsHash is hashText(system), computed once at New: a run
	// that does not override Instructions reports it as is (ADR 0028
	// §4), so the common run hashes nothing.
	instructionsHash string
	// hasOutput records that Output was applied: a Subagent delegating
	// to this agent returns the submitted JSON, not the final text.
	hasOutput bool
	// outputType is Output's type name (outputTypeName): the run's
	// weft.output.type and the manifest's output_type.
	outputType string
	// output is that type, its pointers removed; nil without Output.
	output reflect.Type
	// base is the model New was given, before WrapModel: the manifest's
	// walk of the chain stops there, and the development detail level's
	// chain (detailModel) is built over it.
	base Model
	// detailOnce builds detailed, the WrapModel chain with a layer span
	// boundary outside each layer, the first time a run under the
	// development detail level asks (layers.go).
	detailOnce sync.Once
	detailed   Model
}

// New builds an Agent. Nil models panic — including typed nils such as
// var m *someModel; New(m), which would otherwise crash much later inside
// a run goroutine. Tools that do not say if they need approval
// (NoApproval, RequireApproval, ApprovalRule, RequireApprovers) panic too,
// with an ErrNoApprovalChoice that names them all. Everything else has a
// working default.
func New(m Model, opts ...Option) *Agent {
	if isNilModel(m) {
		panic("weft: New called with a nil Model")
	}
	a := &Agent{
		model:           m,
		tools:           map[string]*ToolDef{},
		maxSteps:        defaultMaxSteps,
		maxModelRetries: defaultMaxModelRetries,
		parallelism:     defaultParallelism,
		resultCap:       defaultResultCap,
	}
	for _, o := range opts {
		if o != nil {
			o.apply(a)
		}
	}
	if err := checkChoice(a.toolList); err != nil {
		panic(err)
	}
	// The tracer and the record logger are resolved once, here: the
	// option's provider, or the global one — which delegates, so an SDK
	// registered after New is still picked up and zero-config
	// instrumentation holds. The logger is the Logs API's; capture is
	// still resolved per emission, on the logger in force (ADR 0024).
	tp := otel.GetTracerProvider()
	if a.tracerProvider != nil {
		tp = a.tracerProvider
	}
	lp := otel.GetLoggerProvider()
	if a.loggerProvider != nil {
		lp = a.loggerProvider
	}
	a.records = lp
	a.traces = tp
	a.obs = observer{
		log: a.logger,
		lp:  lp,
		// No LoggerProvider option: the raw marker is read off the
		// global provider in force at each ask (raw.go), since the one
		// resolved here may be the delegating placeholder an SDK
		// registered later replaces.
		globalLP: a.loggerProvider == nil,
	}
	// A provider that panics handing out core's tracer or logger leaves
	// the agent a no-op one (providerpanic.go).
	a.obs.tracer = a.obs.resolveTracer(tp)
	a.obs.elog = a.obs.resolveLogger(lp)
	a.instructionsHash = hashText(a.system)
	// The model chain is built once, here: first registered = outermost.
	a.base = a.model
	// The development detail level known now (a LoggerProvider option
	// carrying the marker, ADR 0016's 2026-10-26 amendment): the layer
	// boundaries are built into the one chain, so no second chain is
	// ever made (detailModel). With the global provider it is not known
	// yet — it may be registered later — and a run builds it.
	detailAtNew := len(a.modelMW) > 0 && a.loggerProvider != nil && a.obs.devDetailMarked()
	for i := len(a.modelMW) - 1; i >= 0; i-- {
		a.model = a.modelMW[i](a.model)
		if isNilModel(a.model) {
			panic("weft: model middleware returned a nil Model")
		}
		if detailAtNew {
			a.model = &layerModel{next: a.model, name: describeModel(a.model).Name, index: i}
		}
	}
	if detailAtNew {
		a.detailOnce.Do(func() { a.detailed = a.model })
	}
	// The manifest hash is computed once, here, for the named agent,
	// after the model chain is built: Manifest(a) reads the model's Info
	// through the chain, so the hash is the one every later Manifest(a)
	// hashes to — weftbase/runtime's registration included — even when a
	// middleware does not forward Info. The agent is immutable after
	// this, so one hash serves every run (ADR 0024 moves it onto the
	// emitter).
	if b, err := manifestBytes(manifestDoc{Version: 1, Agents: []manifestAgent{a.manifestEntry()}}); err == nil {
		sum := sha256.Sum256(b)
		a.treeHash = hex.EncodeToString(sum[:])
		if a.name != "" {
			a.manifestHash = a.treeHash // the bytes Manifest(a) writes
		}
	}
	return a
}

// isNilModel reports whether m is nil or a nil pointer stored in the
// interface. A typed nil passes a plain m == nil check and panics when
// the loop first calls Stream — far from the caller's bug.
func isNilModel(m Model) bool {
	if m == nil {
		return true
	}
	switch v := reflect.ValueOf(m); v.Kind() {
	case reflect.Pointer, reflect.Map, reflect.Slice, reflect.Func, reflect.Chan, reflect.UnsafePointer:
		return v.IsNil()
	default:
		return false
	}
}

// ToolSource replaces the tool set the loop advertises and dispatches
// against with the given function's return value, fetched fresh exactly
// once per step: the step's
// advertisement and its dispatch both resolve against that one
// snapshot, so what the model was shown is exactly what runs. The seam
// is for registries that change while the agent runs (plugins
// installed mid-run, MCP servers polled per step); a tool registered
// mid-step becomes callable on the next step's fetch. A session
// (weft/thread) fetches it once per wake instead, for every step of that
// wake: a tool that appears or goes counts from the session's next wake
// on. The Agent stays
// immutable: the source is a value; synchronization and freshness of
// the list belong to the source's owner. A snapshot with a duplicate
// name fails the run with ErrDuplicateTool and one with a nil entry
// with ErrNilTool (the runtime analogues of New's duplicate-name
// panic) rather than silently dropping the second tool or advertising a
// dereference. A tool in it that does not say if it needs approval
// (NoApproval, RequireApproval, …) fails the run with
// ErrNoApprovalChoice before the model sees it. A panic in the function fails a run with ErrRunPanicked.
// A nil
// function (the default) keeps the static
// construction-time list — Tool/option registration is then the only
// source of tools, byte-identical to an agent without a source.
// Manifest and Agent.Tools still report the static construction-time
// set: a manifest describes the code, not the registry behind a source.
func ToolSource(fn func() []*ToolDef) Option { return toolSourceOption{fn} }

type toolSourceOption struct{ fn func() []*ToolDef }

func (o toolSourceOption) apply(a *Agent) { a.toolSource = o.fn }

// effectiveTools returns the tools to advertise this step: the source's
// list when one is set, the static list otherwise.
func (a *Agent) effectiveTools() []*ToolDef {
	if a.toolSource == nil {
		return a.toolList
	}
	return a.toolSource()
}

// dispatchTools fetches and validates the snapshot one consultation
// resolves against: the step's snapshot inside the loop, a fresh fetch
// per manual dispatch (core/seam's CallTool). Static agents skip validation — New
// already panicked on duplicates — so the check costs nothing there.
// A nil entry or a duplicate name is a malformed snapshot and fails
// the consultation with its sentinel rather than shipping a tool list
// the adapters could only crash on.
func (a *Agent) dispatchTools() ([]*ToolDef, error) {
	tools := a.effectiveTools()
	if a.toolSource == nil {
		return tools, nil
	}
	return tools, validateSnapshot(tools)
}

// validateSnapshot rejects a tool list with a nil entry, a duplicate
// name or a tool that does not say if it needs approval (checkChoice) —
// the runtime analogue of New's construction-time panics. A
// PrepareStep function's returned list is validated by the same rule.
func validateSnapshot(tools []*ToolDef) error {
	seen := make(map[string]bool, len(tools))
	for i, t := range tools {
		if t == nil {
			return fmt.Errorf("%w: entry %d", ErrNilTool, i)
		}
		if seen[t.Name] {
			return fmt.Errorf("%w: %q", ErrDuplicateTool, t.Name)
		}
		seen[t.Name] = true
	}
	return checkChoice(tools)
}

// validateToolChoice rejects a forced choice the step's tool snapshot
// cannot satisfy: every provider rejects a tool_choice without a
// catalogue, a named choice must name an advertised tool, and a Name
// under any other mode is a malformed config. Same stance as the
// snapshot validations it sits beside — a programming error, reported
// in the text, no sentinel (ADR 0013's 2026-09-22 amendment).
func validateToolChoice(cfg ToolChoiceConfig, tools []*ToolDef) error {
	switch cfg.Mode {
	case ToolChoiceAuto:
		if cfg.Name != "" {
			return fmt.Errorf("tool_choice: Name %q set under mode %q; Name belongs to mode %q",
				cfg.Name, ToolChoiceAuto, ToolChoiceNamed)
		}
	case ToolChoiceNamed:
		if cfg.Name == "" {
			return fmt.Errorf("tool_choice: mode %q requires a Name", ToolChoiceNamed)
		}
		if !slices.ContainsFunc(tools, func(t *ToolDef) bool { return t.Name == cfg.Name }) {
			return fmt.Errorf("tool_choice names %q but the step advertises no such tool", cfg.Name)
		}
	case ToolChoiceAny, ToolChoiceNone:
		if cfg.Name != "" {
			return fmt.Errorf("tool_choice: Name %q set under mode %q; Name belongs to mode %q",
				cfg.Name, cfg.Mode, ToolChoiceNamed)
		}
		if len(tools) == 0 {
			return fmt.Errorf("tool_choice mode %q with an empty tool list; the provider rejects a forced choice without a catalogue", cfg.Mode)
		}
	default:
		return fmt.Errorf("tool_choice: unknown mode %q", cfg.Mode)
	}
	return nil
}

// findTool resolves a name against a fetched snapshot; first match
// wins, the rule registration order already implies for static lists.
// Snapshots are validated by dispatchTools, so no nil guard here.
func findTool(tools []*ToolDef, name string) (*ToolDef, bool) {
	for _, t := range tools {
		if t.Name == name {
			return t, true
		}
	}
	return nil, false
}

// Tools returns copies of the registered tool definitions, in
// registration order. Mutating them — fields or schema trees — does not
// affect the agent; the registered set is frozen at New.
func (a *Agent) Tools() []*ToolDef {
	out := make([]*ToolDef, len(a.toolList))
	for i, t := range a.toolList {
		out[i] = t.clone()
	}
	return out
}

// Name returns the agent's name as set by the Name option; empty when
// the agent is unnamed. Manifest requires a name; AddAgent (weft/mcp)
// names the tool it exposes after the agent through this accessor.
func (a *Agent) Name() string { return a.name }

// Instructions returns the agent's instructions as set by the
// Instructions option, before PrepareStep and PromptSnippets; empty when
// none were set. The session layer (thread) stamps them into a turn's
// agent revision, so a prompt change is a new revision.
func (a *Agent) Instructions() string { return a.system }

// Model returns the model as the loop calls it: the New model with
// WrapModel middleware applied, outermost first, exactly the chain
// every run's model calls go through. The session layer (thread)
// summarizes with the session agent's own model through it (ADR 0020
// §2) and walks the middleware with Unwrap to find provider-native
// compaction (ADR 0020 §7). The value is the agent's own; middleware
// cannot be added or removed after New.
func (a *Agent) Model() Model { return a.model }

// Logger returns the logger the agent's runs report their lines to —
// the Logger option's value, or slog.Default when none was set (the
// same resolution the run's own lines use, made here once for callers
// that need the same sink). Observation satellites (the store's
// Record) log their own errors through it, so everything a run
// produced — the loop's lines and the observer's — lands in one place.
func (a *Agent) Logger() *slog.Logger {
	if a.logger != nil {
		return a.logger
	}
	return slog.Default()
}

// LoggerProvider returns the OpenTelemetry logger provider the agent's
// runs emit their records through: the LoggerProvider option's value,
// or the global provider resolved at New (which delegates, so an SDK
// registered later is still reached). A satellite whose own records
// must land beside the runs' — weft/thread's session compaction marker
// (ADR 0028 §8) — emits through it, as Logger serves the same purpose
// for log lines.
func (a *Agent) LoggerProvider() log.LoggerProvider { return a.records }

// TracerProvider returns the OpenTelemetry tracer provider the agent's
// runs open their spans on: the TracerProvider option's value, or the
// global provider resolved at New (which delegates, as LoggerProvider's
// does). A satellite whose own spans must land beside the runs' (a
// summarizer's model calls, say) opens them through it.
func (a *Agent) TracerProvider() trace.TracerProvider { return a.traces }

// Params returns the agent's default sampling knobs — the Params
// option's value, the zero value (every knob the adapter's own) when
// none was set. The result is a copy: its pointers and Stop slice are
// fresh, so changing them does not reach the agent. A run that
// overrides one knob passes only that knob: a run-level Params merges
// with these field by field.
func (a *Agent) Params() RequestParams {
	p := a.params
	p.Temperature = clonePtr(p.Temperature)
	p.TopP = clonePtr(p.TopP)
	p.MaxTokens = clonePtr(p.MaxTokens)
	p.Seed = clonePtr(p.Seed)
	p.Stop = slices.Clone(p.Stop)
	return p
}

// Thinking returns the agent's default reasoning configuration — the
// Thinking option's value; the zero value (ThinkUnset) is the
// provider default.
func (a *Agent) Thinking() ThinkingConfig { return a.thinking }

// ToolChoice returns the agent's default tool choice — the ToolChoice
// option's value; the zero value is ToolChoiceAuto.
func (a *Agent) ToolChoice() ToolChoiceConfig { return a.toolChoice }

// Parallelism returns the agent's tool width — the Parallelism option's
// value, 4 by default. At 1 every model request asks
// for no parallel tool-call batches (ModelRequest.SequentialTools), so
// the session layer (thread) counts it among the model params a turn's
// agent revision covers.
func (a *Agent) Parallelism() int { return a.parallelism }

// UsageLimit returns the agent's usage bound (the UsageLimit option);
// zero fields are unlimited. The session layer (thread) bounds a turn's
// own model usage by it, as the loop bounds a run's.
func (a *Agent) UsageLimit() Usage { return a.usageLimit }

// DetectLoops returns the agent's loop bound (the DetectLoops option): how
// many consecutive steps with the same tool calls fail a run; 0 when off.
// The session layer (thread) bounds a turn's model steps by it, as the
// loop bounds a run's.
func (a *Agent) DetectLoops() int { return a.detectLoops }

// MaxModelRetries returns the agent's retry bound (the MaxModelRetries
// option, 3 by default): how many consecutive RETRY results one tool may
// produce before a run fails with ErrModelRetriesExceeded. The session
// layer (thread) bounds a turn by it, as the loop bounds a run.
func (a *Agent) MaxModelRetries() int { return a.maxModelRetries }

// MaxSteps returns the agent's step budget — the MaxSteps option's value,
// 10 by default: the most model calls a run makes. The session layer
// (thread) bounds a turn's model steps by it, as the loop bounds a run's.
func (a *Agent) MaxSteps() int { return a.maxSteps }

// clonePtr returns a fresh pointer to *p's value, nil for nil.
func clonePtr[T any](p *T) *T {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// narrowTools keeps the named subset of a snapshot, in the snapshot's
// own order (registration order for static agents). Duplicates in names
// are harmless — a definition is kept once. The caller has already
// validated every name against the run's first snapshot.
func narrowTools(tools []*ToolDef, names []string) []*ToolDef {
	keep := make([]*ToolDef, 0, len(tools))
	for _, t := range tools {
		for _, n := range names {
			if t.Name == n {
				keep = append(keep, t)
				break
			}
		}
	}
	return keep
}
