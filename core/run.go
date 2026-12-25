package core

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"

	"go.opentelemetry.io/otel/attribute"
)

// RunOption configures a single run.
type RunOption interface {
	applyRun(*runConfig)
}

type runConfig struct {
	// invalid holds the refusals of the run's option values (the one
	// rule, optionvalues.go): the run fails with ErrInvalidRunOption
	// before any model call.
	invalid       []error
	id            string
	messages      []Message
	toolParts     bool // a Messages option holds tool calls or results
	thinking      ThinkingConfig
	thinkingSet   bool // a run-level Thinking option was applied
	toolChoice    ToolChoiceConfig
	toolChoiceSet bool // a run-level ToolChoice option was applied
	params        RequestParams
	paramsSet     bool // a run-level Params option was applied
	// decided holds the run's decisions on the calls an earlier run
	// left waiting (Resume), in the order given;
	// execute checks them against the waiting calls (decideCalls).
	decided []decision
	// resuming is set by Resume: the run settles the waiting calls of
	// its input before its first model call, even with no decision (a
	// waiting call then fails the run with ErrUndecided).
	resuming bool
	// resumedFrom is the run Resume continues: the parked run this
	// one resumes, stamped as weft.resumed_from on the invoke_agent
	// span and the run_start record. "" for a run that resumes none.
	resumedFrom string
	// steer is the run's steering source, installed by Steering; nil on
	// an ordinary run, and never inherited by a Subagent's child runs.
	steer SteerFunc
	// onMessages holds the run's transcript observers, installed by
	// OnMessages; the loop calls them as messages join the transcript.
	// Empty on an ordinary run, and never inherited by a child.
	onMessages []func(context.Context, int, []Message)
	// metadata is the run's own caller pairs, merged across its Metadata
	// options (later key winning); execute overlays it on the context's
	// inherited metadata before any span starts (metadata.go).
	metadata map[string]string
	// The dual options' run-side values (Instructions, MaxSteps,
	// Parallelism): a *Set flag per knob, the Thinking shape. execute
	// validates the lower-only rules (a raise is ErrInvalidRunOption,
	// before any model call) and resolves the effective values.
	system         string
	systemSet      bool
	prompt         *promptRun // set when system came from a prompt file (seam.PromptInstructions)
	maxSteps       int
	maxStepsSet    bool
	parallelism    int
	parallelismSet bool
	// onlyTools narrows the run to the named tools among the agent's
	// registered ones (narrowing only; an unknown name fails the run
	// before any model call). nil keeps the full set.
	onlyTools []string
	// parkOn parks calls to the named tools at the approval boundary,
	// exactly as RequireApproval would (ADR 0007 applied per run).
	parkOn []string
	// parkAll is ParkAllExcept: every call parks unless its tool is in
	// parkExcept — the names every ParkAllExcept option of the run lists
	// (non-nil once set, possibly empty).
	parkAll    bool
	parkExcept map[string]bool
	// parkSourced is what the agent's ParkSources answered for this run
	// (ADR 0030), read once in execute: parked like parkOn, recorded
	// apart from it (weft.tool.pending.source park_source) and never an
	// override.
	parkSourced []string
	// parkSourceFailed: a ParkSource panicked for this run — its set is
	// unknown, so every call parks (fail safe), reported as
	// park_source.
	parkSourceFailed bool
	// returnCalls is ReturnCalls: the run executes no tool call; it ends
	// at the first step with calls, every call returned on ToolApprovals.
	returnCalls bool
	// firstStep is the index of the run's first step (seam.FirstStep).
	firstStep int
	// toolSet is UseTools' read of the agent's tools: every step
	// resolves against it in place of a fresh fetch. nil: fetch per step.
	toolSet *toolSet
}

// editedPrefix is the line an edited call's result starts with
// (EditToolCall), before the edited arguments and a newline.
const editedPrefix = "EDITED: the call ran with the arguments "

type runIDOption string

func (o runIDOption) applyRun(c *runConfig) { c.id = string(o) }

// RunID sets the run's identifier instead of generating one — for
// replays, idempotent retries, and correlating with an outer system's own
// ids. "" means the default, a generated id. A call's IdempotencyKey is
// built from it, so give two runs one id only when the second repeats the
// first.
func RunID(id string) RunOption { return runIDOption(id) }

type onlyToolsOption struct{ names []string }

func (o onlyToolsOption) applyRun(c *runConfig) {
	if len(o.names) > 0 {
		c.onlyTools = append(c.onlyTools, o.names...)
	}
}

type parkOnOption struct{ names []string }

func (o parkOnOption) applyRun(c *runConfig) {
	if len(o.names) > 0 {
		c.parkOn = append(c.parkOn, o.names...)
	}
}

type parkAllExceptOption struct{ names []string }

func (o parkAllExceptOption) applyRun(c *runConfig) {
	// Every option is its own "park all but these" rule and the rules
	// add up toward parking, so a second option keeps only the names
	// the first one also let through.
	keep := make(map[string]bool, len(o.names))
	for _, name := range o.names {
		if !c.parkAll || c.parkExcept[name] {
			keep[name] = true
		}
	}
	c.parkAll, c.parkExcept = true, keep
}

// firstStepOption is seam.FirstStep.
type firstStepOption int

func (o firstStepOption) applyRun(c *runConfig) { c.firstStep = max(int(o), 0) }

type returnCallsOption struct{}

func (returnCallsOption) applyRun(c *runConfig) { c.returnCalls = true }

type parkSourceOption struct {
	fn func(context.Context) []string
}

func (o parkSourceOption) apply(a *Agent) {
	if o.fn != nil {
		a.parkSources = append(a.parkSources, o.fn)
	}
}

// readParkSources reads the agent's park sources for one run, each
// under its own containment. failed reports a source that panicked: its
// set is unknown, and the run parks every call — a breakpoint
// set that cannot be read is not an empty one.
func (a *Agent) readParkSources(ctx context.Context, runID string) (names []string, failed bool) {
	for _, fn := range a.parkSources {
		got, ok := a.safeParkSource(ctx, runID, fn)
		names = append(names, got...)
		failed = failed || !ok
	}
	return names, failed
}

func (a *Agent) safeParkSource(ctx context.Context, runID string, fn func(context.Context) []string) (names []string, ok bool) {
	defer func() {
		if p := recover(); p != nil {
			names, ok = nil, false
			if l := a.obs.logger(); l.Enabled(ctx, slog.LevelWarn) {
				l.LogAttrs(ctx, slog.LevelWarn, "park source panicked: every call of the run parks",
					slog.String(logRun, runID), slog.String(logErr, fmt.Sprint(p)))
			}
		}
	}()
	return fn(ctx), true
}

// parkRule is a run's park rule, resolved once in execute: the ParkOn
// names, and — when a ParkAllExcept is in force, the run's own or one
// inherited from the run it was started inside — the names that may
// still run. nil parks nothing.
type parkRule struct {
	on     map[string]bool
	all    bool
	except map[string]bool
	// sourced holds the names only a ParkSource put in on (none of the
	// run's own ParkOn options named them): their parks read
	// park_source, not park_on.
	sourced map[string]bool
	// sourceFailed: a ParkSource panicked, so the run parks every call
	// but its own Output answer (park_source).
	sourceFailed bool
}

// The park sources: why a call waits, as the weft.tool.pending.source
// attribute of its execute_tool span carries them. Stored and exported bytes, never renamed; package
// core/seam names them (seam.PendingSource).
const (
	parkByApproval = "approval"
	parkByParkOn   = "park_on"
	parkBySource   = "park_source"
	parkByParkAll  = "park_all_except"
)

// parkedBy names why the rule parks a call to the named tool, "" when
// it does not: park_on before park_source (a name both list is the
// run's own choice), then the default-deny half.
func (p *parkRule) parkedBy(name string, answer bool) string {
	switch {
	case p == nil:
		return ""
	case p.on[name] && p.sourced[name]:
		return parkBySource
	case p.on[name]:
		return parkByParkOn
	case p.sourceFailed && !answer:
		return parkBySource
	case p.all && !answer && !p.except[name]:
		return parkByParkAll
	}
	return ""
}

// parks reports whether a call to the named tool parks under the rule.
// answer marks the running agent's own Output submission, which the
// default-deny half lets through: it is the run's answer, not a side
// effect. ParkOn naming it still parks it.
func (p *parkRule) parks(name string, answer bool) bool {
	if p == nil {
		return false
	}
	return p.on[name] || (p.sourceFailed && !answer) || (p.all && !answer && !p.except[name])
}

// parkExceptKey is the context key for the ParkAllExcept list in force:
// execute places it so the runs started inside this one inherit it. The
// map is never mutated after it is placed; a present, empty map parks
// everything.
type parkExceptKey struct{}

// resolvePark builds the run's park rule from its own options and the
// except-list inherited on ctx, and returns the context the run's tool
// calls — and so its child runs — carry the list on. A child's own
// list intersects the inherited one: default-deny only tightens on the
// way down.
func (c *runConfig) resolvePark(ctx context.Context) (context.Context, *parkRule) {
	inherited, inForce := ctx.Value(parkExceptKey{}).(map[string]bool)
	except := inherited
	if c.parkAll {
		except = c.parkExcept
		if inForce {
			except = make(map[string]bool, len(c.parkExcept))
			for name := range c.parkExcept {
				if inherited[name] {
					except[name] = true
				}
			}
		}
		ctx = context.WithValue(ctx, parkExceptKey{}, except)
		inForce = true
	}
	if len(c.parkOn) == 0 && len(c.parkSourced) == 0 && !inForce && !c.parkSourceFailed {
		return ctx, nil
	}
	rule := &parkRule{all: inForce, except: except, sourceFailed: c.parkSourceFailed}
	if len(c.parkOn)+len(c.parkSourced) > 0 {
		rule.on = make(map[string]bool, len(c.parkOn)+len(c.parkSourced))
		for _, name := range c.parkOn {
			rule.on[name] = true
		}
		for _, name := range c.parkSourced {
			if !rule.on[name] {
				if rule.sourced == nil {
					rule.sourced = map[string]bool{}
				}
				rule.sourced[name] = true
			}
		}
		for name := range rule.sourced {
			rule.on[name] = true
		}
	}
	return ctx, rule
}

// parkData is a run's park rule as data: the tools the run's ParkOn
// named, and, when All, the default-deny half — every call parks except
// one to a tool AllExcept names. Names are sorted. A resume puts it
// back on the resuming run (RunResult.Resume).
type parkData struct {
	On        []string `json:"on,omitempty"`
	All       bool     `json:"all,omitempty"`
	AllExcept []string `json:"all_except,omitempty"`
}

// options returns the run options that put the rule back on a run:
// ParkOn for On, and ParkAllExcept for the default-deny half. A nil
// rule returns none.
func (p *parkData) options() []RunOption {
	if p == nil {
		return nil
	}
	var opts []RunOption
	if len(p.On) > 0 {
		opts = append(opts, parkOnOption{p.On})
	}
	if p.All {
		opts = append(opts, parkAllExceptOption{p.AllExcept})
	}
	return opts
}

// export returns the rule as data for the run's result: the run's own
// ParkOn names (not the ones a ParkSource supplied) and the
// default-deny half. nil when neither is in force.
func (p *parkRule) export() *parkData {
	if p == nil {
		return nil
	}
	out := &parkData{All: p.all}
	for name := range p.on {
		if !p.sourced[name] {
			out.On = append(out.On, name)
		}
	}
	if p.all {
		for name := range p.except {
			out.AllExcept = append(out.AllExcept, name)
		}
	}
	if len(out.On) == 0 && !out.All {
		return nil
	}
	slices.Sort(out.On)
	slices.Sort(out.AllExcept)
	return out
}

type onMessagesOption struct {
	fn func(context.Context, int, []Message)
}

func (o onMessagesOption) applyRun(c *runConfig) {
	if o.fn != nil {
		c.onMessages = append(c.onMessages, o.fn)
	}
}

// OnMessages returns the RunOption registering an observer the loop
// calls whenever messages join the run's transcript: the assistant
// message a step produced (reasoning, text and calls in their final
// shape, signatures included), the tool message that follows its calls,
// and the messages a steering drain delivered. msgs is exactly what
// joined, in transcript order, as a deep copy — retaining or mutating
// it changes nothing the run sees — and step is the step the messages
// belong to (a steer's messages name the step whose drain delivered
// them). The calls are synchronous on the run's goroutine, in transcript
// order, so a consumer that appends each batch to durable storage
// persists a mid-run crash's worth of exact transcript; like Tap an
// observer must be fast and must not block (the run waits for it), and
// like Tap a panic in one is contained and counted (the run's
// weft.tap.panics), never
// breaking the run. Observers cannot change anything — the transcript
// is the run's; behaviour attaches at the two seams. Several OnMessages
// options run in registration order. A Subagent's child run does not
// inherit them: a child's transcript belongs to whoever runs the child
// (the same rule as Steering). It is the answer to "reconstruct
// messages from events (lossy: signatures, block
// boundaries) or wait for the run to end": the exact bytes, as they
// join.
func OnMessages(fn func(ctx context.Context, step int, msgs []Message)) RunOption {
	return onMessagesOption{fn}
}

// dispatchFunc is a dispatch gate: core/seam's DispatchFunc, given to
// ServeCallGated.
type dispatchFunc func(ctx context.Context, c Call, def *ToolDef) error

type dispatchKey struct{}

func withDispatch(ctx context.Context, fn dispatchFunc) context.Context {
	return context.WithValue(ctx, dispatchKey{}, fn)
}

func dispatchFrom(ctx context.Context) dispatchFunc {
	fn, _ := ctx.Value(dispatchKey{}).(dispatchFunc)
	return fn
}

// innerKey is the key of the n-th (1-based) call a handler dispatches
// with CallTool, derived from its outer call's key (Call.IdempotencyKey
// documents the format).
func innerKey(outer string, n int64) string {
	h := sha256.Sum256([]byte(outer + "\x00" + strconv.FormatInt(n, 10)))
	return hex.EncodeToString(h[:16])
}

// middlewareKey is the key of the n-th (1-based) call a WrapTools
// middleware dispatches with CallTool under a loop call: innerKey's derivation with a "wrap" field between the
// outer key and the position, so it never equals the key of a call the
// handler dispatches (Call.IdempotencyKey documents the format).
func middlewareKey(outer string, n int64) string {
	h := sha256.Sum256([]byte(outer + "\x00wrap\x00" + strconv.FormatInt(n, 10)))
	return hex.EncodeToString(h[:16])
}

// innerDispatch is what a handler's CallTool inherits from the call it
// serves: that call's key and id, the dispatch gate it was served under
// (ServeCallGated), and the count of calls it has dispatched so far
// (their positions).
type innerDispatch struct {
	outer Call
	gate  dispatchFunc
	n     atomic.Int64
	// early marks the scope the loop installs on the call's context
	// before its tool chain runs: a CallTool there comes from a
	// WrapTools middleware, not from the call's handler (CallTool).
	early bool
	// answered marks the scope of an answer function (AnswerCall): a
	// CallTool there is refused before any chain runs.
	answered bool
	// mark is the outer call's: once the loop settled that call, an
	// inner CallTool is refused (ErrNotDispatched). Nil on the early
	// scope.
	mark *handlerMark
}

type innerKeyCtx struct{}

func withInner(ctx context.Context, in *innerDispatch) context.Context {
	return context.WithValue(ctx, innerKeyCtx{}, in)
}

func innerFrom(ctx context.Context) *innerDispatch {
	in, _ := ctx.Value(innerKeyCtx{}).(*innerDispatch)
	return in
}

// onlyToolsKey carries a run's OnlyTools narrowing on its tool calls'
// contexts, so a CallTool from a handler resolves against the tools the
// run was narrowed to, as the loop's own calls do.
type onlyToolsKey struct{}

func withOnlyTools(ctx context.Context, names []string) context.Context {
	return context.WithValue(ctx, onlyToolsKey{}, names)
}

func onlyToolsFrom(ctx context.Context) []string {
	names, _ := ctx.Value(onlyToolsKey{}).([]string)
	return names
}

// clearCallScope drops what a tool call's context carries for that
// call's own handler and the CallTool calls it makes — the dispatch
// gate, the park rule, the OnlyTools narrowing,
// the inner-dispatch keying — so a run started on it inherits none of
// them (the options' "a Subagent's child run does not inherit it",
// ADR 0031 §4). Each is replaced only when present: the common path
// allocates nothing.
func clearCallScope(ctx context.Context) context.Context {
	if dispatchFrom(ctx) != nil {
		ctx = withDispatch(ctx, nil)
	}
	if parkRuleFrom(ctx) != nil {
		ctx = context.WithValue(ctx, parkRuleKey{}, (*parkRule)(nil))
	}
	if onlyToolsFrom(ctx) != nil {
		ctx = withOnlyTools(ctx, nil)
	}
	if innerFrom(ctx) != nil {
		ctx = withInner(ctx, nil)
	}
	return ctx
}

// defaultIdempotencyKey is the key a loop call carries
// (Call.IdempotencyKey documents the format). The place is in it because
// a call id is unique within one step only.
func defaultIdempotencyKey(c Call) string {
	h := sha256.Sum256([]byte(c.RunID + "\x00" + c.place() + "\x00" + c.CallID))
	return hex.EncodeToString(h[:16])
}

// newRunID returns a random 128-bit hex identifier.
func newRunID() string {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		panic("weft: crypto/rand unavailable: " + err.Error())
	}
	return hex.EncodeToString(b[:])
}

func (c *runConfig) finish() {
	if c.id == "" {
		c.id = newRunID()
	}
	if c.resuming && c.toolParts {
		c.refuseRun(errors.New("Messages beside Resume holds tool calls or results: Resume already carries the run's transcript"))
	}
}

// effectiveThinking resolves the run's reasoning request: a run-level
// Thinking option merges with the agent's default field by field
// (mergeThinking); neither set keeps the provider default (the zero
// ThinkingConfig).
func (c *runConfig) effectiveThinking(agentDefault ThinkingConfig) ThinkingConfig {
	if c.thinkingSet {
		return mergeThinking(agentDefault, c.thinking)
	}
	return agentDefault
}

// mergeThinking lays a run's ThinkingConfig over the agent's: a Level
// the run sets (anything but ThinkUnset) wins, a positive Budget wins;
// what the run leaves unset stays the agent's. Off over an agent's
// Budget is sent as both, and the adapter's rule "Off wins over a
// Budget" applies.
func mergeThinking(agent, run ThinkingConfig) ThinkingConfig {
	if run.Level != ThinkUnset {
		agent.Level = run.Level
	}
	if run.Budget > 0 {
		agent.Budget = run.Budget
	}
	return agent
}

// effectiveToolChoice resolves the run's tool-choice request the same
// way: a run-level ToolChoice option overrides the agent's default;
// neither set keeps the provider default (the zero ToolChoiceConfig).
func (c *runConfig) effectiveToolChoice(agentDefault ToolChoiceConfig) ToolChoiceConfig {
	if c.toolChoiceSet {
		return c.toolChoice
	}
	return agentDefault
}

// effectiveParams resolves the run's sampling request: a run-level
// Params option merges with the agent's default field by field
// (mergeParams); neither set sends no knob (the zero RequestParams).
func (c *runConfig) effectiveParams(agentDefault RequestParams) RequestParams {
	if c.paramsSet {
		return mergeParams(agentDefault, c.params)
	}
	return agentDefault
}

// mergeParams lays a run's RequestParams over the agent's, field by
// field: a field the run sets — a non-nil pointer (a pointer to 0 is a
// value: Temperature 0 and Seed 0 are sent), a non-empty Stop — wins; a
// field it leaves unset keeps the agent's value. MaxTokens is unset
// when nil or 0 (0 means the default, RequestParams), so a run's 0
// keeps the agent's cap.
func mergeParams(agent, run RequestParams) RequestParams {
	if run.Temperature != nil {
		agent.Temperature = run.Temperature
	}
	if run.TopP != nil {
		agent.TopP = run.TopP
	}
	if run.MaxTokens != nil && *run.MaxTokens != 0 {
		agent.MaxTokens = run.MaxTokens
	}
	if len(run.Stop) > 0 {
		agent.Stop = run.Stop
	}
	if run.Seed != nil {
		agent.Seed = run.Seed
	}
	return agent
}

// effectiveSystem resolves the run's system prompt: a run-level
// Instructions option replaces the agent's; neither set keeps the
// agent's (the Thinking rule).
func (c *runConfig) effectiveSystem(agentDefault string) string {
	if c.systemSet {
		return c.system
	}
	return agentDefault
}

// effectiveMaxSteps resolves the run's step budget. The caller has
// already validated the lower-only rule; this only picks the value.
func (c *runConfig) effectiveMaxSteps(agentDefault int) int {
	if c.maxStepsSet {
		return c.maxSteps
	}
	return agentDefault
}

// effectiveParallelism resolves the run's tool width, the same rule.
func (c *runConfig) effectiveParallelism(agentDefault int) int {
	if c.parallelismSet {
		return c.parallelism
	}
	return agentDefault
}

type promptOption string

func (o promptOption) applyRun(c *runConfig) {
	c.messages = append(c.messages, User(string(o)))
}

// Prompt adds a user message to the run's input. A run needs none: with
// no input at all the model is still called, on the system prompt alone,
// which some providers refuse.
func Prompt(text string) RunOption { return promptOption(text) }

type messagesOption []Message

// transcriptRoom is the room Messages leaves behind a transcript for what
// the run adds, so that the first message does not copy it whole again.
const transcriptRoom = 8

func (o messagesOption) applyRun(c *runConfig) {
	if len(o) == 0 {
		return
	}
	// The run's own copy: it goes on to be RunResult.Messages.
	c.messages = append(slices.Grow(c.messages, len(o)+transcriptRoom), o...)
	for _, m := range o {
		c.toolParts = c.toolParts || slices.ContainsFunc(m.Content, func(p Part) bool {
			switch p.(type) {
			case ToolCallPart, ToolResultPart:
				return true
			}
			return false
		})
	}
}

// Messages adds existing messages (a session transcript, few-shot examples)
// to the run's input. Beside RunResult.Resume, which carries its run's
// transcript, it takes new messages only: one with a tool call or a tool
// result fails the run with ErrInvalidRunOption before anything runs.
func Messages(msgs ...Message) RunOption { return messagesOption(msgs) }

// StepRecord captures everything one model step produced: its text, the
// tool calls it requested, and the results of executing them in call order.
type StepRecord struct {
	Index int
	// StopReason is the mapped reason (stop, tool_calls, max_tokens);
	// RawStopReason is the provider's own value when the mapping was
	// approximated ("refusal", "content_filter", ...) — see
	// ModelFinish.Raw.
	StopReason    StopReason
	RawStopReason string
	Usage         Usage
	Text          string
	ToolCalls     []ToolCallPart
	Results       []ToolResultPart
	// Answered is the model that answered the step's model call: the last
	// attempt the chain reported as a success (mw.Retry, mw.Fallback, a
	// reporting adapter; AttemptInfo), else the model the call asked for
	// (the run's model, through its WrapModel chain's Info). Under
	// mw.Fallback a backup's answer names the backup, so a caller that
	// stamps who issued a step's signatures stamps the issuer.
	Answered ModelInfo
	// SystemHash is the sha256 (lowercase hex) of the system text the
	// step's model call was sent: the instructions after PrepareStep and
	// with the advertised tools' PromptSnippets composed in — the
	// request record's system_hash, computed whether or not anything
	// records. "" when the step was sent no system text. For instructions
	// a session rendered from a prompt file it is taken over an id in
	// their place, never over their text. A durable engine records it as
	// what the step was shown.
	SystemHash string
	// SubagentUsage is the usage of each child run this step started,
	// keyed by the parent's call id — including a failed child's partial
	// usage. It is already included in RunResult.Usage; Usage above is
	// the step's own model call only. Nil when the step ran no subagent.
	SubagentUsage map[string]Usage
}

// RunResult is the outcome of a completed run: its id, the full transcript
// (including the input messages), one record per step, and summed usage.
type RunResult struct {
	ID string
	// StopReason is the last step's finish reason. StopMaxTokens here
	// means the final reply was cut off by the output-token limit — the
	// run still succeeds, and the caller decides what truncated text
	// means.
	StopReason StopReason
	Messages   []Message
	Steps      []StepRecord
	Usage      Usage
	// ToolApprovals lists every call the run stopped on, in call order:
	// calls waiting for a person, which were announced (a tool whose
	// approval rule asked a person — AskApprover, RequireApproval — or
	// a park rule: core/seam's ParkOn, ParkAllExcept, ParkSource), and,
	// on the result Generate returns alone (not on the one OnRunEnd
	// sees), calls returned to the caller that asked for them with
	// seam.ReturnCalls. The run ended successfully
	// without running them and the transcript carries no result for
	// them; continue it with Resume, one Decision per call. nil when
	// nothing waits.
	ToolApprovals []ToolApproval
	storedPark
	// output is the agent's Output type, which OutputOf checks; nil when
	// it has none, and on a result that did not come from a run.
	output reflect.Type
}

// storedPark holds what a stored result needs beside its public fields:
// ParkRule, the rule the run ran under — its own ParkOn and ParkAllExcept
// (core/seam), and a ParkAllExcept it inherited from the run it was
// started inside — nil when no rule was in force. Resume puts it back on
// the resuming run, so the resume parks what this run would have parked.
//
// It is kept by Resume and by encoding/json, which writes the exported
// fields of an embedded struct as the outer one's; gob does not send it.
// It is embedded, not a field of RunResult's own, because it is no API:
// leave it alone. The names an agent's ParkSource (a function) supplied
// are not in it: the resuming run reads its agent's sources again.
type storedPark struct {
	ParkRule *parkData `json:",omitempty"`
}

// Text returns the final assistant text — the text parts of the last
// assistant message; "" for a nil RunResult (a thread turn no model step
// ran for).
func (r *RunResult) Text() string {
	if r == nil {
		return ""
	}
	for i := len(r.Messages) - 1; i >= 0; i-- {
		if r.Messages[i].Role == RoleAssistant {
			return r.Messages[i].Text()
		}
	}
	return ""
}

// Run is a handle to one streaming execution. Create it with Agent.Stream,
// then either range over Events (exactly once) or call Wait, which runs the
// agent to completion and reports the final result.
type Run struct {
	agent   *Agent
	ctx     context.Context
	cancel  context.CancelFunc
	cfg     runConfig
	mu      sync.Mutex
	started bool
	result  *RunResult
	err     error
	done    chan struct{}
	// closed is closed by Close: the run was abandoned, and an event
	// in flight to a consumer that will not take it is dropped.
	closed    chan struct{}
	closeOnce sync.Once
}

// Stream starts a run and returns its handle. The run is lazy: nothing
// executes until Events is consumed. Canceling ctx aborts the model call
// and any in-flight tools.
func (a *Agent) Stream(ctx context.Context, opts ...RunOption) *Run {
	cfg := runConfig{}
	for _, o := range opts {
		if o != nil {
			o.applyRun(&cfg)
		}
	}
	cfg.finish()
	ctx, cancel := context.WithCancel(ctx)
	return &Run{agent: a, ctx: ctx, cancel: cancel, cfg: cfg, done: make(chan struct{}), closed: make(chan struct{})}
}

// ID returns the run's identifier. It is fixed at Stream time, so it can be
// logged or handed to a client before the first event is consumed.
func (r *Run) ID() string { return r.cfg.id }

// Events returns the run's event stream. It is single-use; a second call
// yields only ErrRunConsumed.
//
// Events arrive in emission order (see ToolStart for the concurrent-tool
// ordering rule). Delivery is a direct hand-off over an unbuffered
// channel, and tool events are emitted while holding the step's
// event-ordering lock — so a slow consumer does not merely receive late:
// it delays event emission and gates the start of the step's subsequent
// tools. For latency-sensitive parallel tools, consume promptly (range
// over Events in a dedicated goroutine that buffers) or use Generate,
// which needs no consumer.
//
// A failed run delivers its error exactly once as the final
// element; a successful run ends with RunFinish. Breaking out of the range
// cancels the run.
func (r *Run) Events() iter.Seq2[Event, error] {
	return func(yield func(Event, error) bool) {
		r.mu.Lock()
		if r.started {
			r.mu.Unlock()
			yield(nil, ErrRunConsumed)
			return
		}
		r.started = true
		r.mu.Unlock()

		ch := make(chan Event)
		// gone is closed when the consumer leaves the range — it broke
		// out, its loop body panicked, or its goroutine exited — and
		// the run is canceled with it, so the producer never stays
		// parked on an event nobody will take.
		gone := make(chan struct{})
		defer func() {
			close(gone)
			r.cancel()
		}()
		go func() {
			// Defers run LIFO: close(ch) ends the consumer's range, then
			// close(done) unblocks Wait, then the run's context is
			// released.
			defer r.cancel()
			defer close(r.done)
			defer close(ch)
			emit := func(ev Event) {
				// The post-cancellation drop lives in execute's emit
				// wrapper (one home for the rule): an event that passed
				// it was seen by the taps and the record, so a consumer
				// still ranging receives it — a cancellation landing
				// while the send waits must not lose a successful run's
				// RunFinish. The select only prevents blocking when the
				// consumer has gone or the run was closed.
				select {
				case ch <- ev:
				case <-gone:
				case <-r.closed:
				}
			}
			// A hook that ends this goroutine (runtime.Goexit) skips the
			// two lines after execute: the run failed, and says so.
			var res *RunResult
			var err error = &RunError{Err: errRunExited, Result: &RunResult{ID: r.cfg.id}}
			defer func() {
				r.mu.Lock()
				r.result, r.err = res, err
				r.mu.Unlock()
			}()
			res, err = r.agent.execute(r.ctx, r.cfg, emit)
		}()

		for ev := range ch {
			if !yield(ev, nil) {
				return // consumer stopped early; the defer unblocks the producer
			}
		}
		<-r.done
		r.mu.Lock()
		err := r.err
		r.mu.Unlock()
		if err != nil {
			yield(nil, err)
		}
	}
}

// errRunExited is a streamed run whose goroutine user code ended.
var errRunExited = errors.New("weft: a hook or the model ended the run's goroutine (runtime.Goexit)")

// Close releases the run's resources, canceling it if still running.
// It is for abandoned runs: a run you will consume needs no Close —
// Events and Wait release everything themselves. Safe to call any
// number of times, before or after consumption.
func (r *Run) Close() {
	r.closeOnce.Do(func() { close(r.closed) })
	r.cancel()
}

// Wait blocks until the run finishes and returns its result. If Events has
// not been consumed, Wait runs the agent itself, discarding events; it is
// safe to call after ranging over Events, or from another goroutine while
// ranging over them. Never call it inside the range, on the ranging
// goroutine: the run goes on only as its events are taken, so there Wait
// waits for itself for ever. Call it after the range, or read the result
// from the RunFinish event.
func (r *Run) Wait() (*RunResult, error) {
	r.mu.Lock()
	started := r.started
	r.mu.Unlock()
	if !started {
		for range r.Events() {
		}
	}
	<-r.done
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.result, r.err
}

// Generate runs the agent to completion and returns the final result.
// Internally it is Stream with the events folded away; errors are returned
// as *RunError, with the partial transcript attached.
func (a *Agent) Generate(ctx context.Context, opts ...RunOption) (*RunResult, error) {
	cfg := runConfig{}
	for _, o := range opts {
		if o != nil {
			o.applyRun(&cfg)
		}
	}
	cfg.finish()
	return a.execute(ctx, cfg, func(Event) {})
}

// The weft.override.* span attributes (ADR 0024 S1.2): one per knob a
// RunOption changed, plus the hash over their
// canonical JSON — an experiment's fingerprint, so two sibling runs
// with equal changes carry equal hashes and a plain run carries none.
const (
	attrOverrideHash         = "weft.override.hash"
	attrOverrideInstructions = "weft.override.instructions"
	attrOverrideTools        = "weft.override.tools"
	attrOverrideParkOn       = "weft.override.park_on"
	attrOverrideParkExcept   = "weft.override.park_all_except"
	attrOverrideThinking     = "weft.override.thinking"
	attrOverrideToolChoice   = "weft.override.tool_choice"
	attrOverrideParams       = "weft.override.params"
	attrOverrideMaxSteps     = "weft.override.max_steps"
	attrOverrideParallelism  = "weft.override.parallelism"
)

// overrideAttrs renders the run's weft.override.* attributes: present
// only when a RunOption changed the agent's configuration, absent on a
// plain run. "Changed" means a run-level option was applied — the value
// may coincide with the agent's own; the fingerprint records what the
// run carried, not a diff. The instructions text itself is content: the
// attribute says only that it was replaced (true), and spans carry no
// text (ADR 0016 O7). The text is recorded under the content policy by
// the prompt record (ADR 0028, which reversed the earlier stance that
// no record carries it). The hash covers every
// changed value, text included (a prompt's by its stand-in,
// hashedInstructions), as sha256 over the canonical JSON of a
// map (encoding/json sorts map keys, so equal changes hash equal); the
// tool subset and the parked tools enter it as sets (nameSet).
func (c *runConfig) overrideAttrs() []attribute.KeyValue {
	values := map[string]any{}
	var attrs []attribute.KeyValue
	add := func(name string, attrValue any, kv attribute.KeyValue) {
		values[name] = attrValue
		attrs = append(attrs, kv)
	}
	if c.systemSet {
		add("instructions", c.hashedInstructions(), attribute.Bool(attrOverrideInstructions, true))
	}
	if len(c.onlyTools) > 0 {
		names := nameSet(c.onlyTools)
		add("tools", names, attribute.String(attrOverrideTools, strings.Join(names, ",")))
	}
	if c.thinkingSet {
		add("thinking", thinkingOverride(c.thinking), attribute.String(attrOverrideThinking, thinkingOverride(c.thinking)))
	}
	if c.toolChoiceSet {
		tc := c.toolChoice
		value := string(tc.Mode)
		switch tc.Mode {
		case ToolChoiceAuto:
			// The zero mode is auto: spelled out, so an auto override
			// over a forcing default reads "auto", never "".
			value = "auto"
		case ToolChoiceNamed:
			value = string(ToolChoiceNamed) + ":" + tc.Name
		}
		add("tool_choice", value, attribute.String(attrOverrideToolChoice, value))
	}
	if c.paramsSet {
		// The knobs the run set, by the request record's lower-case
		// names: a Params option merges with the agent's field by field
		// (effectiveParams), so a knob it leaves unset keeps the
		// agent's value and is not part of the override. The hash takes
		// the same set knobs, so equal overrides hash equal whatever the
		// agent's defaults.
		set, err := json.Marshal(paramsBody{
			Temperature: c.params.Temperature,
			TopP:        c.params.TopP,
			MaxTokens:   c.params.MaxTokens,
			Stop:        c.params.Stop,
			Seed:        c.params.Seed,
		})
		if err != nil {
			set = []byte("{}")
		}
		add("params", json.RawMessage(set), attribute.String(attrOverrideParams, string(set)))
	}
	if c.maxStepsSet {
		add("max_steps", c.maxSteps, attribute.Int(attrOverrideMaxSteps, c.maxSteps))
	}
	if c.parallelismSet {
		add("parallelism", c.parallelism, attribute.Int(attrOverrideParallelism, c.parallelism))
	}
	if len(c.parkOn) > 0 {
		names := nameSet(c.parkOn)
		add("park_on", names, attribute.String(attrOverrideParkOn, strings.Join(names, ",")))
	}
	if c.parkAll {
		// The run's own except-list — a set, on its own attribute, so
		// park_on keeps meaning ParkOn. Present and empty when the run
		// parks everything.
		names := slices.Sorted(maps.Keys(c.parkExcept))
		add("park_all_except", names, attribute.String(attrOverrideParkExcept, strings.Join(names, ",")))
	}
	if len(values) == 0 {
		return nil
	}
	b, err := json.Marshal(values)
	if err != nil {
		return attrs // unhashable overrides still name themselves
	}
	sum := sha256.Sum256(b)
	return append([]attribute.KeyValue{attribute.String(attrOverrideHash, hex.EncodeToString(sum[:]))}, attrs...)
}

// nameSet renders an option's accumulated tool names as the set they
// are — sorted, each once — so the fingerprint and its attribute do not
// depend on the order the names were given in, or on a name several
// options repeated.
func nameSet(names []string) []string {
	out := slices.Clone(names)
	slices.Sort(out)
	return slices.Compact(out)
}

// thinkingOverride renders a ThinkingConfig for weft.override.thinking:
// the level by name, the budget beside it when set.
func thinkingOverride(cfg ThinkingConfig) string {
	level := thinkingLevelName(cfg.Level)
	if cfg.Budget > 0 {
		return level + "/" + strconv.FormatInt(cfg.Budget, 10)
	}
	return level
}
