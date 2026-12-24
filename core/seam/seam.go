// Package seam holds the engine seams of package core: the functions
// and types through which weft's own journal engine and session layer
// (weft/thread), package mcp, the model adapters and the Weftbase
// platform drive an agent past its public API — serving one tool call
// outside a model step, returning a step's calls unrun for a durable
// engine to dispatch, parking calls for a debugger, reading what a tool
// was built with.
//
// It is not for application code. An application builds and runs
// agents through github.com/weftbase/weft (or package core); nothing a
// program needs to define tools, run an agent, approve its calls or
// read its results is here, and the framework's facade does not
// re-export this package.
//
// A model adapter is one of its intended users, weft's own and third
// parties' alike: an adapter that builds its provider client itself
// reads ModelRequestsAllowed before every request, so WEFT_MODEL_REQUESTS=deny
// keeps a test suite off the network.
//
// A seam that acts on an agent is a function taking the *core.Agent;
// one that reads a tool takes the *core.ToolDef. Package core registers
// the implementations when it initialises, so a seam reaches core's
// unexported state without core exporting it. The package is part of
// the core module and keeps that module's compatibility rules: core's
// API gate covers it like the rest of core, and before 1.0 a change to
// it is a breaking change listed in the CHANGELOG with its migration.
package seam

import (
	"context"
	"encoding/json"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/internal/seamhook"
)

// The implementations core registered (seamhook.Hooks); a registration
// of another type panics here, when the package initialises.
var (
	callTool            = seamhook.Hooks.CallTool.(func(context.Context, *core.Agent, core.ToolCallPart) (string, error))
	serveCall           = seamhook.Hooks.ServeCall.(func(context.Context, *core.Agent, core.ToolCallPart, core.Call) (string, error))
	invokeAs            = seamhook.Hooks.InvokeAs.(func(context.Context, *core.ToolDef, json.RawMessage, core.Call) (string, error))
	serveCallGated      = seamhook.Hooks.ServeCallGated.(func(context.Context, *core.Agent, any, core.ToolCallPart, core.Call, func(context.Context, core.Call, *core.ToolDef) error) (string, error))
	answerCall          = seamhook.Hooks.AnswerCall.(func(context.Context, *core.Agent, any, core.ToolCallPart, core.Call, core.ToolCaller) (string, error))
	callTimeout         = seamhook.Hooks.CallTimeout.(func(*core.Agent, *core.ToolDef) time.Duration)
	resultCap           = seamhook.Hooks.ResultCap.(func(*core.Agent, *core.ToolDef) int)
	contentCapture      = seamhook.Hooks.ContentCapture.(func(*core.Agent) (bool, bool))
	hasPrepareStep      = seamhook.Hooks.HasPrepareStep.(func(*core.Agent) bool)
	stoppedBy           = seamhook.Hooks.Stopped.(func(*core.Agent, []core.StepRecord) (string, bool))
	parkSources         = seamhook.Hooks.ParkSources.(func(*core.Agent) []func(context.Context) []string)
	decisionOf          = seamhook.Hooks.DecisionOf.(func(core.Decision) (string, core.Outcome, string, json.RawMessage))
	checkToolInput      = seamhook.Hooks.CheckToolInput.(func(*core.Agent, *core.ToolDef, json.RawMessage) error)
	verdictOf           = seamhook.Hooks.VerdictOf.(func(core.Verdict) (core.Outcome, string))
	approvalRuleTimeout = seamhook.Hooks.ApprovalRuleTimeout.(func(*core.Agent, *core.ToolDef) time.Duration)
	policyTimeout       = seamhook.Hooks.PolicyTimeout.(func(core.CallPolicy) (time.Duration, bool))
)

// CallTool dispatches one tool call by name the way the loop does —
// through agent's WrapTools chain and the tool's own — and returns the
// result text the model would see. It is the seam for manual
// dispatchers. Unlike the loop it does not contain failures or apply
// run policy: an unknown name returns an error wrapping
// core.ErrNoSuchTool, undecodable arguments one wrapping
// core.ErrInvalidToolInput, a call whose tool's approval rule asks a
// person (core.AskApprover, core.RequireApproval) one wrapping
// core.ErrApprovalRequired, one the rule refuses (core.AutoDeny) its
// "DENIED: <reason>" error, and handler errors, middleware errors, and
// panics propagate. A tool source whose snapshot carries a duplicate
// name returns an error wrapping core.ErrDuplicateTool. Timeouts and
// result caps are not applied; StrictInput is, at both levels, as in
// the loop. No span or log line is produced: manual dispatchers own
// their context and their own reporting (ADR 0016). Outside a run it
// therefore leaves no trace in the record at all — no run, no event, no
// span.
//
// Called from a tool handler, the dispatched call is its own:
// core.CallFromContext in its handler reports its id and name (the run
// and step stay the dispatching call's), and an approval the
// dispatching call ran under does not carry over — the inner call's
// tool's approval rule judges it, and an AskApprover returns
// core.ErrApprovalRequired, as does a tool the run's park rule names
// (ParkOn, ParkAllExcept, an agent ParkSource): the run parks it for the
// loop, and it parks it for the handler too. That park is the handler's
// to read, not its call's: returned by the handler (wrapped or not), it
// fails the dispatching call — the model reads that the inner tool
// requires approval and did not run — instead of parking it, for an
// approval of the dispatching call would not carry to the inner one and
// its rerun would park again. It is a call with effects like the loop's
// own: it carries an IdempotencyKey derived from the dispatching call's
// key and its position among that handler's CallTool calls (the same on
// a retry that dispatches in the same order), passes a ServeCallGated
// gate the dispatching call was served under (core.Call.Outer names the
// dispatching call; a refusal is an error wrapping
// core.ErrNotDispatched), and a handler of a tool that is not
// core.Idempotent cut off by the run's cancellation before it answered
// returns an error wrapping core.ErrOutcomeUnknown — return it, and the
// dispatching call's outcome is unknown too. Inner calls start only
// while their outer call is open: once the loop has settled the
// dispatching call — answered it as timed out or OUTCOME_UNKNOWN at its
// Timeout or the run's cancellation, or read its handler's return — a
// CallTool from that handler (still running past its deadline, or a
// goroutine it left behind) is refused with an error wrapping
// core.ErrNotDispatched and the inner handler never runs, so no effect
// starts behind an answer the model has already read. It resolves
// against the run's tools: a tool the run's OnlyTools narrowed away is
// unknown (core.ErrNoSuchTool).
//
// Called from a WrapTools middleware — before the call it wraps has
// reached its handler — it is not a handler's inner call. In a loop
// call (a run has no gate) it runs keyed from the outer call's key,
// apart from the handler's (core.Call.IdempotencyKey). In a call served
// by ServeCallGated it goes to that call's gate as a call of its own:
// the gate sees core.Call.Outer naming the served call and no
// IdempotencyKey, and decides — a refusal is an error wrapping
// core.ErrNotDispatched and the inner handler never runs; a gate that
// lets it through runs it unkeyed. A run started on a call's context —
// a Subagent's child — inherits none of this: its calls answer to its
// own options.
func CallTool(ctx context.Context, agent *core.Agent, call core.ToolCallPart) (string, error) {
	return callTool(ctx, agent, call)
}

// ServeCallAs executes one tool call the way the loop executes a call
// it dispatches, for a host that drives the loop itself and runs calls
// outside any run, owning their identity and approval: the calls a
// ReturnCalls run handed back, run later under the host's own key
// (ExampleReturnCalls). weft's own hosts use the other two doors:
// weft/mcp's server InvokeAs, the journal engine ServeCallGated. It runs
// the call through agent's WrapTools chain and the tool's own, under the
// tool's Timeout (else the agent's), with the result cap applied last to
// every outcome (the tool's MaxResultBytes, else the agent's), panics
// contained — the run policy CallTool leaves to its caller.
//
// The handler's core.CallFromContext reports c, with call's id and
// name in place of c's; its core.AgentFromContext reports the agent,
// so a Subagent it runs refuses a delegation back to it
// (SUBAGENT_CYCLE), as in a run. c.IdempotencyKey is the client's own
// identity for the call — the one a retried request carries again — so
// a deduplicating handler applies a retry once; leave it empty when
// the client sent none (never a random key: a key that changes on a
// retry dedupes nothing, and one shared by two distinct calls loses the
// second). c.Attempt is the fence value (see core.Call.Attempt).
//
// The returned error's text is the result the loop's model would read:
// a handler error, a contained panic, "tool X timed out after d", the
// result cap's marker on a long error. A tool that is not
// core.Idempotent whose handler started and gave no answer of its own —
// its Timeout passed, ctx ended under it, it panicked — answers with
// the pinned "OUTCOME_UNKNOWN: …" text and an error matching
// core.ErrOutcomeUnknown (ADR 0032). c.Approved says the caller
// recorded an approval for this call: a tool with an approval rule, or
// one a park rule or ParkSource names, then runs, as an approved call
// does in a run, and its rule is not asked. Without it a tool with an
// approval rule is judged by it first: core.AutoApprove runs the call
// with core.Call.Approved set, core.AutoDeny returns the refusal
// ("DENIED: <reason>") as the call's error, and core.AskApprover —
// always, for core.RequireApproval — returns an error wrapping
// core.ErrApprovalRequired: there is no run to park, so the call does
// not run. So does a tool the agent's ParkSource names (read once per
// served call, as a run reads it once at its start; a source that
// panicked parks every call but the agent's Output answer, failing
// closed as in a run — ADR 0030). An ErrApprovalRequired a middleware
// or the handler returns of its own is an ordinary failure, its text
// the result. A ToolSource that panics is the call's error, never a
// crash of the serving process.
//
// A c with a RunID names the run the caller files the call under (the
// journal engine passes the call's step id), and the call is reported
// as the loop reports its own: a core.ToolStart (Seq 1) to the agent's
// taps before the chain runs, the events of a Subagent's child run in
// core.Nested (Seq 0; WithNested sends them to the host too), an execute_tool span around it carrying
// c's run id, and once it has answered its core.ToolFinish (Seq 2) with
// the result text the call returns — none for a call that did not run
// for want of an approval, whose span reads pending, as a parked call's
// does in a run. Nothing is reported once ctx has ended. With no RunID
// the call is silent: no span, event or log line.
func ServeCallAs(ctx context.Context, agent *core.Agent, call core.ToolCallPart, c core.Call) (string, error) {
	return serveCall(ctx, agent, call, c)
}

// InvokeAs is core.ToolDef.Invoke for a caller that serves one tool
// outside any agent (weft/mcp's AddTools): the handler's
// core.CallFromContext reports c, its Name the tool's. Like Invoke it
// applies the tool's StrictInput and nothing of an agent's: no
// middleware chain, approval rule, Timeout or result cap, no
// containment of a panic, and no span, event or log line.
func InvokeAs(ctx context.Context, tool *core.ToolDef, args json.RawMessage, c core.Call) (string, error) {
	return invokeAs(ctx, tool, args, c)
}

// DispatchFunc is a dispatch gate (ServeCallGated): called right before
// a tool call's handler runs, with the Call the handler will see (its
// IdempotencyKey set) and the tool's definition. It answers one
// question — may this call start now? — and does nothing else the loop
// knows of: nil lets the call run; a non-nil error stops it, the
// handler never runs, and the caller sees an error wrapping
// core.ErrNotDispatched and the gate's error.
type DispatchFunc func(ctx context.Context, c core.Call, def *core.ToolDef) error

// ServeCallGated is ServeCallAs under a dispatch gate, for a caller
// that decides which calls may start an effect (the journal engine
// refuses an effect under an core.Idempotent call, which recovery may
// run again). gate is called right before the served call's handler
// runs, past its middleware and the approval boundary, and again for
// every call that handler dispatches with CallTool, at any depth, as an
// inner call (core.Call.Outer names the dispatching call). A non-nil
// error stops that call — its handler never runs — and is returned
// wrapping core.ErrNotDispatched: to the caller for the served call, to
// the dispatching handler for an inner one. The caller owns the call's
// deadline: the tool's Timeout is reported on the call's span but not
// enforced here, so the handler's own return — however late — comes
// back to the caller, which ends ctx at the deadline it keeps (the
// journal engine: its intent's frozen deadline, after which a late
// answer replaces the call's unknown outcome). The call runs under the
// tool of its name in set, one read of agent's tools (ReadTools): the
// ToolSource is not read again, so the tool that runs is the one the
// caller showed the model from the same read. A set read from another
// agent is an error wrapping core.ErrInvalidRunOption. Otherwise it is
// ServeCallAs; a nil gate gates nothing.
func ServeCallGated(ctx context.Context, agent *core.Agent, set ToolSet, call core.ToolCallPart, c core.Call, gate DispatchFunc) (string, error) {
	return serveCallGated(ctx, agent, set.set, call, c, gate)
}

// AnswerCall is ServeCallGated with answer in the handler's place, for a
// host that must run no tool (a test run of an agent). The call reads as
// a served one: an unknown tool and arguments the tool does not take are
// refused with the same text before answer is asked, and answer's
// context, result, error or panic is treated as the handler's. No
// WrapTools middleware, WrapHandler, approval rule, ParkSource or handler
// runs, c.Approved or not. The agent's Taps and tracer still run, and so
// does an UnmarshalJSON of the tool's input type. A core.RawTool checks
// its arguments in its handler, so answer gets them unchecked; arguments
// that a WrapTools middleware would have repaired are refused.
//
// CallTool on answer's context is an error wrapping core.ErrNotDispatched;
// nothing else that answer starts is held back. A nil answer is one
// wrapping core.ErrInvalidRunOption.
func AnswerCall(ctx context.Context, agent *core.Agent, set ToolSet, call core.ToolCallPart, c core.Call, answer core.ToolCaller) (string, error) {
	return answerCall(ctx, agent, set.set, call, c, answer)
}

// CallTimeout is the deadline a call to tool runs under on agent: the
// tool's own Timeout when it was built with one (core.Timeout(0) lifts
// the agent's default), else the agent's default, its Timeout Option; 0
// means none. A host that bounds a call itself rather than through
// ServeCallAs (the journal engine) reads it, so the agent's default
// binds there too.
func CallTimeout(agent *core.Agent, tool *core.ToolDef) time.Duration {
	return callTimeout(agent, tool)
}

// ResultCap is the cap on the text of a result of tool on agent, in bytes:
// the tool's own MaxResultBytes when it was built with one, else the
// agent's (nil, a tool the agent does not have: the agent's); 0 means
// none. ServeCallAs applies it to what a call answers; a host that writes a
// result itself (the journal engine: a person's answer in place of a call)
// reads it, so the model reads no more than in a run.
func ResultCap(agent *core.Agent, tool *core.ToolDef) int { return resultCap(agent, tool) }

// ContentCapture reports agent's Content option: set is false when none
// was given (capture is then "as the logger says", resolved per
// emission), and capture is the option's value when it was. A satellite
// emitting its own records beside the runs' — weft/thread's session
// records — asks it, so Content(false) keeps their content out exactly
// as it keeps the runs'.
func ContentCapture(agent *core.Agent) (capture, set bool) { return contentCapture(agent) }

// HasPrepareStep reports whether agent has a PrepareStep function. The
// session layer (weft/thread) refuses such an agent: the function
// rewrites each request after the journal recorded what the step is
// shown, and a tool it adds could be advertised but never dispatched.
func HasPrepareStep(agent *core.Agent) bool { return hasPrepareStep(agent) }

// Stopped reports whether one of agent's StopWhen conditions is met by
// steps, the steps of a run so far (the last is the step just finished,
// its tool calls answered), and, when one is, the first in StopWhen
// order that fired, by its manifest name (the run's
// weft.run.stopped_by). It is the loop's own check, for a caller that
// drives the steps itself — the journal engine, which runs each model
// step as a run of its own and asks after the step's calls have their
// results. A condition is user code: a panic in it reaches the caller.
func Stopped(agent *core.Agent, steps []core.StepRecord) (by string, stopped bool) {
	return stoppedBy(agent, steps)
}

// ParkSources returns agent's ParkSource functions in the order they
// were given — a fresh slice, empty when none was set. A satellite that
// installed one reads it back to know the agent carries it (the
// playground runtime reports breakpoints-on-own-runs at registration).
func ParkSources(agent *core.Agent) []func(ctx context.Context) []string {
	return parkSources(agent)
}

// DecisionOf reads a person's answer to a waiting tool call: the call it
// answers, its outcome (core.OutcomeApprove, OutcomeDeny, OutcomeEdit,
// OutcomeResolve or OutcomeResolveError; "" for the zero Decision), the
// text it carries (a deny's reason, a resolve's result or error
// message) and an edit's arguments (a copy; nil for any other outcome).
// A session layer that records a Decision durably reads it through this
// seam.
func DecisionOf(d core.Decision) (callID string, outcome core.Outcome, text string, args json.RawMessage) {
	return decisionOf(d)
}

// CheckToolInput reports whether tool, one of agent's, would take args:
// it decodes them as a call agent dispatches to tool would be decoded
// (the agent's or the tool's StrictInput) and runs nothing. An error
// wraps core.ErrInvalidToolInput and names the field, as the call's
// result would; a tool with no input type of its own (core.RawTool, an
// imported MCP tool) takes any arguments. It is the check a resume
// (core.RunResult.Resume) makes of an edit's arguments, for a session
// layer that applies edits itself.
func CheckToolInput(agent *core.Agent, tool *core.ToolDef, args json.RawMessage) error {
	return checkToolInput(agent, tool, args)
}

// ApprovalRuleTimeout is how long agent gives tool's approval rule to
// answer one call: the tool's core.ApprovalRuleTimeout, else the
// agent's, else core.DefaultApprovalRuleTimeout. A session layer that
// asks the rule itself (ToolFacts' ApprovalRule) bounds it by this, as
// a run does.
func ApprovalRuleTimeout(agent *core.Agent, tool *core.ToolDef) time.Duration {
	return approvalRuleTimeout(agent, tool)
}

// VerdictOf reads an approval rule's answer: core.OutcomeApprove
// (core.AutoApprove), core.OutcomeDeny with the reason
// (core.AutoDeny), or "" for core.AskApprover, the zero Verdict.
func VerdictOf(v core.Verdict) (outcome core.Outcome, reason string) {
	return verdictOf(v)
}

// PolicyTimeout reports the duration p carries when p is a
// core.Timeout, as given (a negative one included, which a tool
// ignores), and true; 0 and false for any other policy. A session layer
// that takes call policies of its own (weft/thread's ToolPolicy)
// refuses a negative Timeout through it.
func PolicyTimeout(p core.CallPolicy) (time.Duration, bool) { return policyTimeout(p) }
