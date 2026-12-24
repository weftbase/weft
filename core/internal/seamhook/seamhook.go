// Package seamhook holds the hook table through which package core
// hands its engine seams to package core/seam. Core cannot import
// core/seam (seam imports core), and seam cannot reach core's
// unexported state, so core fills Hooks when it initialises and seam
// reads it. A hook's signature names core's types, which this package
// cannot import, so each field holds a func value whose exact type
// core/seam asserts when it initialises: a hook core registered with
// another type stops every program that imports core/seam at start-up.
//
// Data crosses the table in core's exported types, in unnamed struct
// types that core/seam's own types convert to and from field for field
// (Caller, PromptRef, SourceDetail, ToolFacts), or, for a tool set,
// as core's unexported value in an any that only core reads.
package seamhook

// Table lists the seams core registers. Every field is set by core's
// initialisation; a nil field is a seam core does not provide.
type Table struct {
	// CallTool is func(context.Context, *core.Agent, core.ToolCallPart) (string, error).
	CallTool any
	// ServeCall is func(context.Context, *core.Agent, core.ToolCallPart, core.Call) (string, error).
	ServeCall any
	// InvokeAs is func(context.Context, *core.ToolDef, json.RawMessage, core.Call) (string, error).
	InvokeAs any
	// ServeCallGated is func(context.Context, *core.Agent, any, core.ToolCallPart, core.Call, func(context.Context, core.Call, *core.ToolDef) error) (string, error);
	// the any is a tool set ReadTools returned.
	ServeCallGated any
	// AnswerCall is func(context.Context, *core.Agent, any, core.ToolCallPart, core.Call, core.ToolCaller) (string, error);
	// the any is a tool set ReadTools returned.
	AnswerCall any
	// CallTimeout is func(*core.Agent, *core.ToolDef) time.Duration.
	CallTimeout any
	// ResultCap is func(*core.Agent, *core.ToolDef) int.
	ResultCap any
	// ContentCapture is func(*core.Agent) (capture, set bool).
	ContentCapture any
	// HasPrepareStep is func(*core.Agent) bool.
	HasPrepareStep any
	// Stopped is func(*core.Agent, []core.StepRecord) (by string, stopped bool).
	Stopped any
	// ParkSources is func(*core.Agent) []func(context.Context) []string.
	ParkSources any
	// ReadTools is func(*core.Agent) (any, error): the any is the tool set.
	ReadTools any
	// ToolSetTools is func(any) []*core.ToolDef.
	ToolSetTools any
	// UseTools is func(any) core.RunOption.
	UseTools any
	// WithTools is func(any, ...*core.ToolDef) (any, error).
	WithTools any
	// ToolFacts is func(*core.ToolDef) struct{...}, the struct being
	// seam.ToolFacts' fields.
	ToolFacts any
	// CheckApprovalChoice is func(...*core.ToolDef) error.
	CheckApprovalChoice any
	// OwnTool is func() core.ToolOption.
	OwnTool any
	// DecisionOf is func(core.Decision) (callID string, outcome core.Outcome, text string, args json.RawMessage).
	DecisionOf any
	// CheckToolInput is func(*core.Agent, *core.ToolDef, json.RawMessage) error.
	CheckToolInput any
	// VerdictOf is func(core.Verdict) (outcome core.Outcome, reason string).
	VerdictOf any
	// ApprovalRuleTimeout is func(*core.Agent, *core.ToolDef) time.Duration.
	ApprovalRuleTimeout any
	// PolicyTimeout is func(core.CallPolicy) (time.Duration, bool).
	PolicyTimeout any
	// OnlyTools is func(names ...string) core.RunOption.
	OnlyTools any
	// ParkOn is func(names ...string) core.RunOption.
	ParkOn any
	// ParkAllExcept is func(names ...string) core.RunOption.
	ParkAllExcept any
	// ReturnCalls is func() core.RunOption.
	ReturnCalls any
	// FirstStep is func(int) core.RunOption.
	FirstStep any
	// PromptInstructions is func(text string, struct{Name, VersionID, InstructionsID string}) core.RunOption.
	PromptInstructions any
	// ParkSource is func(func(context.Context) []string) core.Option.
	ParkSource any
	// WithCaller is func(context.Context, struct{RunID, CallID string; Span trace.SpanContext}) context.Context.
	WithCaller any
	// WithProgress is func(context.Context, func(core.ToolProgress)) context.Context.
	WithProgress any
	// WithNested is func(context.Context, func(core.Nested)) context.Context.
	WithNested any
	// WithHostSpan is func(context.Context, trace.SpanContext) context.Context.
	WithHostSpan any
	// WithUsage is func(context.Context, func(core.Usage)) context.Context.
	WithUsage any
	// WithRunning is func(context.Context, func() func()) context.Context.
	WithRunning any
	// Running is func(context.Context) func().
	Running any
	// WithDeny is func(context.Context, func(*core.ToolDef, json.RawMessage) (string, bool)) context.Context.
	WithDeny any
	// SkippedImports is func(source string, skipped ...struct{Name, Reason string}) core.Option.
	SkippedImports any
	// OriginDetail is func(struct{Server, Transport, Prefix, RemoteName string; Skipped []struct{Name, Reason string}}) core.ToolOption.
	OriginDetail any
}

// Hooks is the table core fills when it initialises.
var Hooks Table
