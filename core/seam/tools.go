package seam

import (
	"context"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/internal/seamhook"
)

var (
	readTools           = seamhook.Hooks.ReadTools.(func(*core.Agent) (any, error))
	toolSetTools        = seamhook.Hooks.ToolSetTools.(func(any) []*core.ToolDef)
	useTools            = seamhook.Hooks.UseTools.(func(any) core.RunOption)
	withTools           = seamhook.Hooks.WithTools.(func(any, ...*core.ToolDef) (any, error))
	toolFacts           = seamhook.Hooks.ToolFacts.(func(*core.ToolDef) toolFactsData)
	checkApprovalChoice = seamhook.Hooks.CheckApprovalChoice.(func(...*core.ToolDef) error)
	ownTool             = seamhook.Hooks.OwnTool.(func() core.ToolOption)
)

// ToolSet is one read of an agent's tools (ReadTools), kept so that
// several consultations resolve against that one read: a run under
// UseTools advertises it at every step, and ServeCallGated runs a call
// under the tool of its name in it. A caller that shows a model a tool
// list in one place and runs the model's calls in another (a durable
// engine that records the list it showed before it dispatches) passes
// one ToolSet to both, so a ToolSource answering differently between
// them cannot make the model see one tool and the call run another. It
// belongs to the agent that read it; the zero ToolSet belongs to none.
type ToolSet struct {
	set any // core's read; nil in the zero ToolSet
}

// ReadTools reads agent's tools once: the ToolSource's answer when the
// agent has one, validated as a step's snapshot is (core.ErrNilTool,
// core.ErrDuplicateTool), and the registered set otherwise. A source
// that panics is an error naming the panic, never a crash of the
// caller.
func ReadTools(agent *core.Agent) (ToolSet, error) {
	set, err := readTools(agent)
	if err != nil {
		return ToolSet{}, err
	}
	return ToolSet{set: set}, nil
}

// Tools returns copies of the set's tools, in the order the read gave
// them: for inspection (name, description, schema, ToolFacts), never to
// run — a copy run through Invoke skips the agent's policy.
func (s ToolSet) Tools() []*core.ToolDef { return toolSetTools(s.set) }

// UseTools makes every step of the run resolve against s, one read of
// the running agent's tools (ReadTools), in place of a fresh fetch per
// step: the ToolSource is not read by the run. Advertising and dispatch
// both resolve against s, OnlyTools narrows it, and a PrepareStep chain
// sees it, as they would a step's own fetch. A set read from another
// agent (or the zero ToolSet) fails the run with
// core.ErrInvalidRunOption before any model call. The tools are the
// agent's own, so the run changes no setting: it is no override and
// RunSettings does not carry it. A CallTool from inside the run fetches
// afresh, as ever.
func UseTools(s ToolSet) core.RunOption { return useTools(s.set) }

// WithTools returns set, one read of an agent's tools (ReadTools), with
// tools added after its own, still the agent's: a run under UseTools of
// it shows the model the added tools too, and ServeCallGated serves
// their calls through the agent's WrapTools chain. The agent itself
// does not change. A nil tool is core.ErrNilTool, a name the set
// already has core.ErrDuplicateTool, one that does not say if it needs
// approval core.ErrNoApprovalChoice. A session layer uses it to offer
// tools it adds to an agent's own (thread.Subagent's).
func WithTools(set ToolSet, tools ...*core.ToolDef) (ToolSet, error) {
	s, err := withTools(set.set, tools...)
	if err != nil {
		return ToolSet{}, err
	}
	return ToolSet{set: s}, nil
}

// Facts is what a tool was built with beyond what core.ToolDef shows
// (ToolFacts) — the facts the engine (weft/thread's journal engine) and
// weft/mcp read to judge, bound, order and recover a call of it.
type Facts struct {
	// ApprovalRule is the tool's own approval rule (core.ApprovalRule):
	// nil when it has none, or has the rule that always asks
	// (core.RequireApproval, core.RequireApprovers), which needs no
	// asking. A session layer that judges calls itself asks it where
	// the call would run, once per call, bounded by
	// ApprovalRuleTimeout, and reads the answer with VerdictOf.
	ApprovalRule func(ctx context.Context, call core.ToolCallPart) core.Verdict
	// RequiresApproval reports whether the tool has an approval rule
	// (core.ApprovalRule, core.RequireApproval, core.RequireApprovers):
	// every call of it is judged before it runs. weft/mcp's AddTools
	// refuses such a tool at registration, because MCP has no approval
	// channel and running it unjudged would bypass the rule.
	RequiresApproval bool
	// Approvals is how many approvals from distinct approvers a call of
	// the tool needs once its rule asks a person: 0 when it has no
	// approval rule, 1 for core.ApprovalRule and core.RequireApproval,
	// n for core.RequireApprovers(n).
	Approvals int
	// AllowAlways reports a tool built with core.AllowAlways: a session
	// layer lets a standing approval decide its calls.
	AllowAlways bool
	// ReplayClass is the tool's side-effect class as a durable session
	// stores it in the call's intent: ClassSafe for core.Idempotent,
	// ClassKeyed for core.IdempotentByKey, ClassNever for a tool with
	// neither.
	ReplayClass string
	// Reconciler is the tool's core.Reconcile function, nil when it has
	// none.
	Reconciler core.ReconcileFunc
	// Sequential reports whether the tool was built with
	// core.Sequential: a barrier in its step's batch, run alone once
	// every earlier call has finished.
	Sequential bool
	// Timeout and HasTimeout are the tool's own core.Timeout: its
	// deadline and true when the tool was built with one —
	// core.Timeout(0), the lift of the agent's default, included — else
	// 0 and false, and the agent's applies (CallTimeout merges the two).
	// A package wrapping a tool's handler reads them to tell "no
	// deadline was asked for" from "the deadline was lifted on purpose"
	// (weft/mcp's default call bound applies to the first only).
	Timeout    time.Duration
	HasTimeout bool
	// PromptSnippet is the tool's core.PromptSnippet text; empty when
	// unset.
	PromptSnippet string
	// SubagentOf is the agent a core.Subagent tool delegates to, nil for
	// any other tool. Clones keep it (ToolSet.Tools hands out clones), so
	// a host that runs a delegation another way than the tool's own
	// handler (as a child session, say) reads the agent from the tool it
	// was given, not from a lookup by name.
	SubagentOf *core.Agent
	// Own reports a tool that weft builds itself (OwnTool, core.Output's).
	Own bool
}

// toolFactsData is Facts' shape as core's hook passes it (field
// names and types must stay equal: a difference stops the package's
// initialisation).
type toolFactsData = struct {
	ApprovalRule     func(context.Context, core.ToolCallPart) core.Verdict
	RequiresApproval bool
	Approvals        int
	AllowAlways      bool
	ReplayClass      string
	Reconciler       core.ReconcileFunc
	Sequential       bool
	Timeout          time.Duration
	HasTimeout       bool
	PromptSnippet    string
	SubagentOf       *core.Agent
	Own              bool
}

// The replay classes Facts.ReplayClass reports: the stored values of a
// durable session's tool intent (weft/journal's ClassNever, ClassSafe,
// ClassKeyed), never renamed.
const (
	ClassNever = "never"
	ClassSafe  = "safe"
	ClassKeyed = "keyed"
)

// ToolFacts reads what tool was built with. tool must not be nil.
func ToolFacts(tool *core.ToolDef) Facts { return Facts(toolFacts(tool)) }

// CheckApprovalChoice is an error wrapping core.ErrNoApprovalChoice that
// names each of tools that does not say if it needs approval
// (core.NoApproval, core.RequireApproval, core.ApprovalRule,
// core.RequireApprovers), nil when all do: core.New's check, for a layer
// that takes tools without an agent (weft/thread's subagents, weft/mcp).
func CheckApprovalChoice(tools ...*core.ToolDef) error { return checkApprovalChoice(tools...) }

// OwnTool marks a tool that weft builds itself (weft/thread's model
// controls, as core.Output's): nobody has to say if it needs approval,
// and its calls run without asking. Never for a tool whose handler is the
// user's.
func OwnTool() core.ToolOption { return ownTool() }
