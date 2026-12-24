package core

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/weftbase/weft/core/internal/seamhook"
)

// toolFacts is what core/seam's ToolFacts reads of a tool, field for
// field the shape its hook passes.
type toolFacts = struct {
	ApprovalRule     func(context.Context, ToolCallPart) Verdict
	RequiresApproval bool
	Approvals        int
	AllowAlways      bool
	ReplayClass      string
	Reconciler       ReconcileFunc
	Sequential       bool
	Timeout          time.Duration
	HasTimeout       bool
	PromptSnippet    string
	SubagentOf       *Agent
	Own              bool
}

// The engine seams package core/seam exposes, registered when core
// initialises (seam imports core, so they are in place before any seam
// function can run). A tool set crosses the table as its core value in
// an any (seam.ToolSet holds it); everything else as core's own types.
func init() {
	seamhook.Hooks = seamhook.Table{
		CallTool: func(ctx context.Context, a *Agent, call ToolCallPart) (string, error) {
			return a.callByName(ctx, call)
		},
		ServeCall: func(ctx context.Context, a *Agent, call ToolCallPart, c Call) (string, error) {
			return a.serveCall(ctx, nil, call, c, nil, false, nil)
		},
		InvokeAs: func(ctx context.Context, t *ToolDef, args json.RawMessage, c Call) (string, error) {
			c.Name = t.Name
			return t.Invoke(withCall(ctx, c), args)
		},
		ServeCallGated: func(ctx context.Context, a *Agent, set any, call ToolCallPart, c Call, gate func(context.Context, Call, *ToolDef) error) (string, error) {
			s, _ := set.(toolSet)
			tools, err := s.of(a)
			if err != nil {
				return "", err
			}
			return a.serveCall(ctx, tools, call, c, gate, true, nil)
		},
		AnswerCall: func(ctx context.Context, a *Agent, set any, call ToolCallPart, c Call, answer ToolCaller) (string, error) {
			s, _ := set.(toolSet)
			tools, err := s.of(a)
			if err != nil {
				return "", err
			}
			if answer == nil { // never the tool instead
				return "", fmt.Errorf("%w: AnswerCall with a nil answer function", ErrInvalidRunOption)
			}
			return a.serveCall(ctx, tools, call, c, nil, true, answer)
		},
		CallTimeout: func(a *Agent, def *ToolDef) time.Duration {
			return a.callTimeout(def)
		},
		ResultCap: func(a *Agent, def *ToolDef) int {
			return a.callCap(def)
		},
		ContentCapture: func(a *Agent) (capture, set bool) {
			if a.content == nil {
				return false, false
			}
			return *a.content, true
		},
		HasPrepareStep: func(a *Agent) bool { return len(a.prepare) > 0 },
		Stopped: func(a *Agent, steps []StepRecord) (string, bool) {
			return a.stopped(steps)
		},
		ParkSources: func(a *Agent) []func(context.Context) []string {
			return slices.Clone(a.parkSources)
		},
		ReadTools: func(a *Agent) (any, error) {
			s, err := a.readTools()
			if err != nil {
				return nil, err
			}
			return s, nil
		},
		ToolSetTools: func(set any) []*ToolDef {
			s, _ := set.(toolSet)
			return s.copies()
		},
		UseTools: func(set any) RunOption {
			s, _ := set.(toolSet)
			return useToolsOption{s}
		},
		WithTools: func(set any, extra ...*ToolDef) (any, error) {
			s, _ := set.(toolSet)
			tools := slices.Clone(s.tools)
			for _, t := range extra {
				if t == nil {
					return nil, ErrNilTool
				}
				if _, dup := findTool(tools, t.Name); dup {
					return nil, fmt.Errorf("%w: %q", ErrDuplicateTool, t.Name)
				}
				tools = append(tools, t.clone())
			}
			if err := checkChoice(tools); err != nil {
				return nil, err
			}
			return toolSet{agent: s.agent, tools: tools}, nil
		},
		ToolFacts: func(t *ToolDef) toolFacts {
			return toolFacts{
				ApprovalRule:     t.rule,
				RequiresApproval: t.approval,
				Approvals:        t.approvals,
				AllowAlways:      t.always,
				ReplayClass:      string(t.replayPolicy()),
				Reconciler:       t.reconcile,
				Sequential:       t.sequential,
				Timeout:          t.timeout,
				HasTimeout:       t.timeoutSet,
				PromptSnippet:    t.snippet,
				SubagentOf:       t.child,
				Own:              t.own,
			}
		},
		CheckApprovalChoice: func(tools ...*ToolDef) error { return checkChoice(tools) },
		OwnTool:             func() ToolOption { return ownOption{} },
		DecisionOf: func(d Decision) (string, Outcome, string, json.RawMessage) {
			return d.callID, d.outcome, d.text, slices.Clone(d.args)
		},
		CheckToolInput: func(a *Agent, def *ToolDef, args json.RawMessage) error {
			return a.checkInput(def, args)
		},
		VerdictOf: func(v Verdict) (Outcome, string) {
			return v.outcome, v.reason
		},
		ApprovalRuleTimeout: func(a *Agent, def *ToolDef) time.Duration {
			return a.ruleBound(def)
		},
		PolicyTimeout: func(p CallPolicy) (time.Duration, bool) {
			o, ok := p.(timeoutOption)
			return o.d, ok
		},
		OnlyTools:     func(names ...string) RunOption { return onlyToolsOption{names} },
		ParkOn:        func(names ...string) RunOption { return parkOnOption{names} },
		ParkAllExcept: func(names ...string) RunOption { return parkAllExceptOption{names} },
		FirstStep:     func(n int) RunOption { return firstStepOption(n) },
		PromptInstructions: func(text string, p promptRef) RunOption {
			return promptInstructionsOption{text, p}
		},
		ReturnCalls: func() RunOption { return returnCallsOption{} },
		ParkSource: func(fn func(context.Context) []string) Option {
			return parkSourceOption{fn}
		},
		WithCaller: func(ctx context.Context, c caller) context.Context {
			return withCaller(ctx, c)
		},
		WithProgress: withProgressHost,
		WithNested:   withNested,
		WithHostSpan: withHostSpan,
		WithUsage:    withUsage,
		WithRunning:  withRunning,
		Running:      running,
		WithDeny:     withHostDeny,
		SkippedImports: func(source string, skipped ...skippedImport) Option {
			return skippedImportsOption{source: source, skipped: slices.Clone(skipped)}
		},
		OriginDetail: func(d sourceDetail) ToolOption {
			d.Skipped = slices.Clone(d.Skipped)
			return originDetailOption{&d}
		},
	}
}

// ownOption is core/seam's OwnTool.
type ownOption struct{}

func (ownOption) applyTool(t *ToolDef) { t.own = true }
