package seam

import (
	"context"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/internal/seamhook"
)

var (
	onlyTools     = seamhook.Hooks.OnlyTools.(func(...string) core.RunOption)
	parkOn        = seamhook.Hooks.ParkOn.(func(...string) core.RunOption)
	parkAllExcept = seamhook.Hooks.ParkAllExcept.(func(...string) core.RunOption)
	returnCalls   = seamhook.Hooks.ReturnCalls.(func() core.RunOption)
	firstStep     = seamhook.Hooks.FirstStep.(func(int) core.RunOption)
	promptInstr   = seamhook.Hooks.PromptInstructions.(func(string, struct{ Name, VersionID, InstructionsID string }) core.RunOption)
	parkSource    = seamhook.Hooks.ParkSource.(func(func(context.Context) []string) core.Option)
)

// OnlyTools narrows this run to the named tools among the agent's
// registered ones — the ToolSource snapshot when one exists, fetched
// fresh per step as ever. Narrowing only: the playground cannot add a
// tool, because a new tool is code. A name the agent does not have
// fails the run with core.ErrInvalidRunOption before any model call.
// The step's advertisement and its dispatch resolve against the same
// narrowed snapshot, so what the model was shown is exactly what runs;
// calls to a tool a PrepareStep function dropped fail as unknown, as
// today. Manifest and Agent.Tools keep reporting the static set: they
// describe the code, not one run's experiment (ADR 0024 D5). With no
// names, the run keeps the agent's full set. Several OnlyTools options
// add up: the run keeps every tool any of them names. The narrowing
// holds for a CallTool from inside the run's tool handlers too: a
// narrowed-away tool is unknown there (core.ErrNoSuchTool), as it is to
// the loop. A Subagent's child run does not inherit it.
//
// On an agent built with core.Output the submit_output tool is one of
// the registered tools: OnlyTools narrows it away unless it is named
// (OnlyTools("lookup", "submit_output")), and the run can then not end
// on a valid output. ParkAllExcept, by contrast, never parks it. A call
// to a narrowed-away tool still passes through the agent's WrapTools
// middleware before it is answered as unknown (the chain runs for
// unknown tools, so a middleware such as mw.Audit sees the attempt).
func OnlyTools(names ...string) core.RunOption { return onlyTools(names...) }

// ParkOn parks a call to any of the named tools at the approval
// boundary (ADR 0007), exactly as if the tool had been built with
// core.RequireApproval: the call emits core.ToolApprovalRequested (no
// ToolStart), the run ends successfully with the call on
// RunResult.ToolApprovals, and the resume's core.Decision decides it
// (core.RunResult.Resume). This is how a breakpoint or side-effect
// parking reaches a runtime-started run without touching the agent,
// which is immutable after core.New (ADR 0024 D7). With no names,
// nothing parks. Names are not validated — a name no tool carries parks
// nothing — and the set covers this run only: a Subagent's child run
// does not inherit it. ParkAllExcept is the default-deny form, for when
// the tools to park cannot all be named.
func ParkOn(tools ...string) core.RunOption { return parkOn(tools...) }

// ParkAllExcept parks, at the approval boundary (ADR 0007), every tool
// call of the run whose tool is not named — ParkOn turned around: the
// caller lists what may run, and everything else waits for a decision.
// It is the rule for a run that must not fire a side effect nobody
// vouched for (a playground re-run; ADR 0024 D7), where a list of tools
// to park cannot be complete:
//
//   - The rule is applied by name to the tool each call resolves to in
//     its step's dispatch snapshot, so a tool only a ToolSource supplies
//     — absent from Agent.Tools and the manifest — parks like any other.
//   - It reaches the runs started inside this run: a Subagent's child
//     run (any run on a tool call's context) applies the same rule to
//     its own tools, where ParkOn stops at the run it was given to. A
//     child that parks ends as a child approval boundary always has —
//     the delegating call's result is SUBAGENT_PENDING (ADR 0014); the
//     parent does not park. Names are matched in parent and child
//     alike, so name a tool only if every tool of that name down the
//     delegation may run. A child run's own ParkAllExcept can narrow
//     the inherited list, never widen it.
//
// A parked call is ParkOn's parked call: its ToolApprovalRequested, the
// run ending successfully with it on RunResult.ToolApprovals, the
// resume's Decision deciding it — an approved call runs once even when
// the resume carries the rule again, and the next call to the tool
// parks again. The rules only add up toward parking: a tool ParkOn
// names or built with RequireApproval parks whether or not it is named
// here, and several ParkAllExcept options let through only the names
// all of them list. OnlyTools is independent — it decides what is
// offered, this decides what of it runs unasked. A name no tool carries
// is not an error (a ToolSource's names are not known up front) and
// with no names every call parks — except an agent's own Output
// submission (submit_output on an agent built with Output, in this run
// or a child's): it is the run's answer, not a side effect, so it never
// needs naming; ParkOn can still park it.
func ParkAllExcept(names ...string) core.RunOption { return parkAllExcept(names...) }

// ReturnCalls makes the run execute no tool call, for a caller that
// records each call before it runs it and dispatches it itself (a
// durable engine, through ServeCallAs): the run ends at the first step
// whose answer has tool calls, successfully, with every call of that
// step on RunResult.ToolApprovals in call order and no result for any.
// Nobody is asked about a returned call, so only the caller sees it
// there: the result an OnRunEnd observer gets and RunFinish.ToolApprovals
// do not list it, the span counts none waiting, there is no
// ToolApprovalRequested, and RunFinish.StoppedBy is "calls_returned". It reaches nothing of the tool
// chain: no WrapTools middleware, no park rule, no ToolStart or
// ToolFinish, no execute_tool span. So the caller's dispatch is the one
// place the chain runs, once per call. Every call is returned: one to a
// tool the agent does not have (the caller answers it, as the loop
// would, with NO_SUCH_TOOL) and the agent's own Output submission (the
// caller runs it, and a valid one is the answer). Only the calls of a
// max_tokens step are not returned: they must not run, so the run ends
// with each answered "not executed" in the transcript and in the step's
// Results, ToolApprovals nil and StopReason StopMaxTokens; whether the
// model is asked again is the caller's decision. A run that resumes
// waiting calls (RunResult.Resume) settles them, so ReturnCalls with a decision fails the run with
// core.ErrInvalidRunOption before any model call.
func ReturnCalls() core.RunOption { return returnCalls() }

// FirstStep numbers the run's steps from n on instead of 0, for a host
// that runs one step of a longer turn per run (a durable engine, with
// ReturnCalls): every index the run reports (its events, spans, records,
// StepRecord.Index, RunError.Step) is then the step's place in the turn.
// The step budget still counts from the run's own first step. A negative n
// is 0.
func FirstStep(n int) core.RunOption { return firstStep(n) }

// PromptRef says which prompt file a run's instructions were rendered
// from (PromptInstructions).
type PromptRef struct {
	// Name and VersionID are the prompt's name and the id of its
	// version: weft.prompt.name and weft.prompt.version_id on the run's
	// invoke_agent span and run_start record.
	Name, VersionID string
	// InstructionsID stands for the rendered text in every hash the run
	// reports. It must not be made from the text or from a value in it:
	// weft's engine hashes the version id and its turn's id.
	InstructionsID string
}

// PromptInstructions is core.Instructions for a text rendered from a
// prompt file: the model is sent text, and the run says which prompt it
// came from. The text holds personal values, and a plain hash of it
// would let a reader of the telemetry test guesses for one. So every
// hash that covers the run's instructions takes p.InstructionsID in the
// text's place: weft.instructions.hash, RunStart.InstructionsHash,
// weft.override.hash, and, together with the prompt snippets of the
// step's tools, weft.system.hash, the records' system_hash and
// core.StepRecord.SystemHash. They keep their form (64 lowercase hex
// digits) and their use: in one run two steps sent the same system text
// have the same hash, and two sent other texts have other hashes. The
// text itself is recorded where content is on, as any instructions are.
//
// One way out stays open: a provider's error may quote the request, and
// so the text. weft's rule for error texts applies to it as to any run,
// with content off too: the error is on the failed run's and model
// call's spans and in log lines (ADR 0016).
//
// Give the rendered text here only, an empty one too: an agent's own
// Instructions are in its manifest and so in weft.manifest.hash, and a
// run given no instructions falls back to them.
//
// Two model steps run as two runs share their hashes when they share an
// InstructionsID, so give one id to one text. The text is fixed for the
// run: an agent with a core.PrepareStep, which may rewrite it, fails the
// run with core.ErrInvalidRunOption before any model call, and so does a
// field left empty. The last
// of this option and core.Instructions wins, whole. A Subagent's child
// run does not inherit it.
func PromptInstructions(text string, p PromptRef) core.RunOption { return promptInstr(text, p) }

// ParkSource gives the agent a dynamic park set (ADR 0030): fn is read
// once per run, at the run's start — after its run options apply,
// before its first model call — and the names it returns are merged
// into the run's park set exactly as a ParkOn(names...) run option
// would be: a call to a named tool parks at the approval boundary (ADR
// 0007), its ToolApprovalRequested, the run ending successfully with
// the call on RunResult.ToolApprovals, the resume's Decision deciding
// it. Names match the tool each call resolves to in its step's dispatch
// snapshot, so a tool only a ToolSource supplies parks like any other,
// and a Subagent tool's call parks before its child runs. Like ParkOn,
// the set covers the run it was read for: a Subagent's child run reads
// its own agent's sources, not this one's. ServeCallAs reads them too,
// once per served call: a call they name (any call, when one panicked)
// is refused with core.ErrApprovalRequired and does not run. It is how
// a platform's debugger breakpoints can reach the runs the app starts
// itself (Weftbase's runtime supplies one); weft/thread reads it once
// per tool per model step.
//
// fn receives the run's context (its metadata placed) and must return
// promptly — it runs on the loop's goroutine before the first model
// call; read a cached set, never the network. A nil or empty answer
// parks nothing. A panic is contained and fails safe: the set it would
// have named is unknown, so the run parks every call (PendingParkSource)
// but its own Output answer — a breakpoint set that cannot be read is
// not an empty one — and it is reported as one Warn line; the next run
// reads the source again. Several ParkSource options add up; a nil fn
// is ignored. The answer is behaviour, not configuration the run
// carries: it is not an override (no weft.override.* attribute) and a
// source that answers nothing leaves the run byte-identical to one
// without it.
func ParkSource(fn func(ctx context.Context) []string) core.Option { return parkSource(fn) }

// PendingSource names why a call waits: the weft.tool.pending.source
// attribute of its execute_tool span. Its values are stored and exported bytes, never
// renamed.
type PendingSource string

// The park sources, in the order the park rule decides them.
const (
	// PendingApproval: the tool's approval rule left the call to a
	// person (core.AskApprover; core.RequireApproval always does).
	PendingApproval PendingSource = "approval"
	// PendingParkOn: the run's ParkOn.
	PendingParkOn PendingSource = "park_on"
	// PendingParkSource: an agent ParkSource (a breakpoint), or every
	// call when a ParkSource panicked.
	PendingParkSource PendingSource = "park_source"
	// PendingParkAllExcept: ParkAllExcept, the run's or inherited.
	PendingParkAllExcept PendingSource = "park_all_except"
	// PendingMiddleware: a call a tool middleware, the dispatch gate or
	// the handler parked by returning core.ErrApprovalRequired, in a run
	// recorded before weft 0.27. Nothing parks a call so any more (such
	// an error is the call's ordinary failure); the value stays for the
	// records and spans that carry it.
	PendingMiddleware PendingSource = "middleware"
)
