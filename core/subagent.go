package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
	"strings"
	"sync/atomic"
)

// Codes the Subagent tool renders its failures with — model-visible
// contract, pinned by tests (ADR 0002's table; ADR 0014). Exported like
// the loop's own codes so policy middleware can branch on them.
const (
	// CodeSubagentFailed marks a child run that failed. The message the
	// model sees carries the child's step and cause; the *RunError
	// itself stays on ToolError.Err, reachable through errors.As, so
	// middleware can branch on it without parsing that text.
	CodeSubagentFailed = "SUBAGENT_FAILED"
	// CodeSubagentPending marks a child run that ended awaiting an
	// approval decision. Approvals belong in the orchestrator, not in a
	// child: the parent's transcript has nowhere to carry the child's
	// pending call, so the delegation is refused loudly instead of
	// silently (ADR 0014). To let a child park for approval and resume
	// on a decision, bind it with thread.Subagent (weft/thread): the
	// child is a session of its own.
	CodeSubagentPending = "SUBAGENT_PENDING"
	// CodeSubagentCycle marks a delegation to an agent already running
	// in this call chain — refused before any model call.
	CodeSubagentCycle = "SUBAGENT_CYCLE"
)

// nest is how a dispatched tool call reports child-run events and usage
// to the run that dispatched it (ADR 0014). execTools puts one on every
// call's context — subagent or not — so the dispatcher stays ignorant of
// what a subagent is. emit wraps one child event in a Nested event
// numbered from the parent run's counter, under the parent's
// event-ordering lock; usage records into the step's per-call usage map.
// closed is the late-event rule (ADR 0004): set under the same lock as
// the call's ToolFinish, so no Nested event for the call is ever
// delivered after its finish — a replayed stream must not show a call
// continuing past its own completion. A nil nest — a handler invoked
// outside the loop — discards everything: the child simply runs, as any
// tool does.
type nest struct {
	emit   func(Event)
	usage  func(Usage)
	closed atomic.Bool
	// pending names a child that ended parked: its pending calls'
	// tool names, comma-joined (weft.subagent.pending on the call's
	// execute_tool span). Written by the handler, read by the span's
	// end — on another goroutine when the call timed out.
	pending atomic.Pointer[string]
	// callID is the call this nest belongs to: ToolReportFromContext
	// answers only for it. deniedBy and masked are what a tool layer
	// reported (ToolReporter, layers.go) — weft.tool.denied_by and
	// weft.tool.error_masked on the call's execute_tool span. Written by
	// the chain, read by the span's end.
	callID   string
	deniedBy atomic.Pointer[string]
	masked   atomic.Pointer[string]
	// progress emits the call's ToolProgress (ReportProgress), under
	// the same lock and closed rule as emit; progressCap is the call's
	// result cap, which its Data may not pass (0: none).
	progress    func(data json.RawMessage, dropped int)
	progressCap int
}

// layerNotes returns what the call's tool layers reported, "" for none.
// Nil-safe.
func (n *nest) layerNotes() (deniedBy, masked string) {
	if n == nil {
		return "", ""
	}
	if p := n.deniedBy.Load(); p != nil {
		deniedBy = *p
	}
	if p := n.masked.Load(); p != nil {
		masked = *p
	}
	return deniedBy, masked
}

// notePending records the parked child's waiting calls by tool name.
func (n *nest) notePending(calls []ToolApproval) {
	if n == nil || len(calls) == 0 {
		return
	}
	names := make([]string, len(calls))
	for i, c := range calls {
		names[i] = c.Call.Name
	}
	s := strings.Join(names, ",")
	n.pending.Store(&s)
}

// pendingNames is what notePending recorded, "" for none.
func (n *nest) pendingNames() string {
	if n == nil {
		return ""
	}
	if p := n.pending.Load(); p != nil {
		return *p
	}
	return ""
}

// sink returns the event sink a child run reports through. A nil nest
// (a handler invoked outside the loop) discards.
func (n *nest) sink() func(Event) {
	if n == nil {
		return func(Event) {}
	}
	return n.emit
}

// record adds u to the dispatching step's per-call usage. A nil nest
// drops it.
func (n *nest) record(u Usage) {
	if n != nil {
		n.usage(u)
	}
}

type nestKey struct{}

func withNest(ctx context.Context, n *nest) context.Context {
	return context.WithValue(ctx, nestKey{}, n)
}

// nestFromContext returns the nest on ctx, or nil outside the loop;
// sink and record are nil-safe, so there is no ok to check.
func nestFromContext(ctx context.Context) *nest {
	n, _ := ctx.Value(nestKey{}).(*nest)
	return n
}

// ancestry carries the agents running above a context, root first.
// execute pushes itself on before running, so a Subagent handler can
// refuse a delegation that would recurse. Unexported, no accessor: the
// cycle guard is its one consumer.
type ancestryKey struct{}

func withAncestry(ctx context.Context, chain []*Agent) context.Context {
	return context.WithValue(ctx, ancestryKey{}, chain)
}

func ancestryOf(ctx context.Context) []*Agent {
	chain, _ := ctx.Value(ancestryKey{}).([]*Agent)
	return chain
}

// AgentFromContext returns the agent running on ctx — the head of the
// ancestry chain: the agent whose run is producing the events a Tap or
// OnRunEnd observer receives, and that a tool handler is running for.
// For a subagent's child run it is the child (the chain grows by one
// per nesting level, ADR 0014). Nil outside a run — a call dispatched
// by hand, a handler invoked directly — so observers
// must not depend on it. Only the head is exposed, read-only: an Agent
// is immutable after New, so nothing can be changed through it. The
// consumer it ships for is the store's Record (ADR 0010), which
// describes the run by the agent that ran it (manifest hash, logger).
func AgentFromContext(ctx context.Context) *Agent {
	if chain := ancestryOf(ctx); len(chain) > 0 {
		return chain[len(chain)-1]
	}
	return nil
}

// childRunID derives a child run's id from the parent call that owns
// it: <parent>/<step>/<callID> for a call dispatched by a step, and
// <parent>/resume/<callID> for one a resume runs (Call.place).
// A call a handler or a middleware dispatched with CallTool has an id
// its dispatcher chose, so its key, which nothing else in the run has,
// follows the id: <parent>/<step>/<callID>.<key>. Deterministic and
// self-describing, so a child run's records are addressable under a
// stable key. Outside the loop there is no parent: the empty id makes
// runConfig.finish generate a fresh one.
func childRunID(c Call) string {
	if c.RunID == "" {
		return ""
	}
	id := c.RunID + "/" + c.place() + "/" + c.CallID
	if c.Outer != "" && c.IdempotencyKey != "" {
		id += "." + c.IdempotencyKey
	}
	return id
}

// subagentKey marks the context Subagent hands its child run with the
// call it serves: the run started on it is that call's subagent
// — weft.parent.run.id / weft.parent.call.id. Any other run started on
// a tool call's context (another agent's Generate inside a handler)
// carries the call, not this mark,
// and records weft.caller.run.id / weft.caller.call.id instead: a link,
// not parenthood (runLinkAttrs). The mark holds the Call itself, so a
// run nested under the child's own tool calls — a new Call on ctx —
// never reads as the subagent.
type subagentKey struct{}

func withSubagentCall(ctx context.Context, c Call) context.Context {
	return context.WithValue(ctx, subagentKey{}, c)
}

// runCallKey holds the call a run was started on (enterRun), as that
// run's own: runLinkAttrs gives a run started on the same call — from
// inside the enclosing run's model chain, PrepareStep, taps or
// OnRunEnd, before any of its steps dispatched a call — no link.
type runCallKey struct{}

// enterRun marks the call ctx carries (if any) as the one the run
// starting on ctx serves. CallFromContext still answers it there (a
// child's tap reads its parent call), but no run started inside the
// run reads it as its caller.
func enterRun(ctx context.Context) context.Context {
	if ctx.Value(remoteCallerKey{}) != nil {
		// WithCaller's link is this run's alone: no run started inside
		// it (its model chain, its tools' handlers) reads it.
		ctx = context.WithValue(ctx, remoteCallerKey{}, nil)
	}
	c, ok := CallFromContext(ctx)
	if !ok {
		if ctx.Value(runCallKey{}) == nil {
			return ctx
		}
		return context.WithValue(ctx, runCallKey{}, nil)
	}
	return context.WithValue(ctx, runCallKey{}, c)
}

// ownCallOf reports whether c is the call the enclosing run was itself
// started on (enterRun).
func ownCallOf(ctx context.Context, c Call) bool {
	m, ok := ctx.Value(runCallKey{}).(Call)
	return ok && m == c
}

// subagentOf reports whether the run started on ctx is a Subagent's
// child: the call ctx carries is the one Subagent marked.
func subagentOf(ctx context.Context, c Call) bool {
	m, ok := ctx.Value(subagentKey{}).(Call)
	return ok && m == c
}

// usageOf returns a finished (or failed) run's total usage: the partial
// usage of a failed child counts toward its parent's bill, so the
// RunError's result is consulted when the run returned no result.
func usageOf(res *RunResult, err error) Usage {
	if res != nil {
		return res.Usage
	}
	var re *RunError
	if errors.As(err, &re) && re.Result != nil {
		return re.Result.Usage
	}
	return Usage{}
}

// rollUp adds one dispatch's subagent usage to a run's total: the
// per-call map a step records on its StepRecord — or, for calls
// a resume approved, no map at all — always sums into the run's
// bill (ADR 0014).
func rollUp(total Usage, sub map[string]Usage) Usage {
	for _, u := range sub {
		total = total.Add(u)
	}
	return total
}

// submittedJSON returns the raw arguments of the last valid submit_output
// call — exactly the bytes OutputOf would decode, unre-marshalled, so a
// parent sees the child model's own bytes. Empty arguments are a valid
// submission (decodeInput reads them as {}): the bytes are then empty,
// as OutputOf would decode them. ok is false only when the run never
// submitted; the caller falls back to the child's final text.
func submittedJSON(res *RunResult) (json.RawMessage, bool) {
	call, ok := lastSubmitted(res)
	if !ok {
		return nil, false
	}
	return call.Args, true
}

// subagentInput is the argument schema of every Subagent tool: one
// prompt, stated in full, because the child sees nothing of the parent's
// conversation. The tool's description is the parent model's entire
// routing surface.
type subagentInput struct {
	Prompt string `json:"prompt" jsonschema:"The task, stated in full: the agent sees only this prompt, not the conversation."`
}

// Subagent defines a tool that delegates to another agent. The child
// runs inside the parent's call and keeps no session: a crash loses its
// progress, and it cannot wait for a person. In a durable session,
// [github.com/weftbase/weft/thread.Subagent] is the other kind: it runs
// as a child session with its own history, survives a crash and can wait
// for a person.
//
// The model calls it with one argument, prompt; the child runs on a
// fresh transcript holding only that prompt, on the parent call's context,
// and the tool's result is the child's final text (or, for a child
// built with Output, the submitted JSON). The child's events arrive in
// the parent's stream wrapped in Nested; its usage is added to the
// parent's RunResult.Usage and recorded on StepRecord.SubagentUsage
// when the child run returns. A child abandoned at its Timeout or at
// the parent's cancellation runs on until it honours its context, and
// none of its usage reaches the parent's usage or UsageLimit: it is on
// its own run's record only. The child inherits none of the
// parent run's per-call options: ParkOn, OnlyTools (core/seam), a
// ServeCallGated gate (ParkAllExcept and Metadata it does inherit).
//
// A subagent is an ordinary tool: it says if the delegation needs
// approval (NoApproval, RequireApproval, …), Timeout bounds the child run,
// MaxResultBytes caps its answer, RequireApproval gates the delegation,
// Sequential makes it a barrier, WrapTools wraps the delegation once
// (the child's own seams govern inside it), and the manifest lists it.
//
// A child run that fails is a tool error the parent model sees
// (SUBAGENT_FAILED), never a parent run error. One that failed because a
// tool of its ToolSource does not say if it needs approval
// (ErrNoApprovalChoice) is also logged as a warning to the child's Logger,
// since the parent's model cannot repair it. A child that ends
// awaiting approval is SUBAGENT_PENDING (the child of a thread.Subagent
// parks there instead, and its ToolApproval handle decides, ADR 0034); in
// a durable session the session's deny grants refuse the child's calls
// too; a child that is already running above this call is refused with
// SUBAGENT_CYCLE. Subagent
// panics if child is nil, and when opts mark it IdempotentByKey: its
// child run's calls carry run-scoped keys, so a retried delegation
// would not be deduplicated. It panics with ErrUnsafeSubagent when opts
// mark it Idempotent and child holds a tool that is not Idempotent or
// takes its tools from a ToolSource: an idempotent delegation is run
// again from the start, every call under it included.
func Subagent(name, description string, child *Agent, opts ...ToolOption) *ToolDef {
	if child == nil {
		panic(fmt.Sprintf("weft: Subagent %q called with a nil agent", name))
	}
	t := Tool(name, description, func(ctx context.Context, in subagentInput) (string, error) {
		if slices.Contains(ancestryOf(ctx), child) {
			return "", &ToolError{Code: CodeSubagentCycle,
				Message: fmt.Sprintf("agent %q is already running in this call chain", name)}
		}
		call, _ := CallFromContext(ctx)
		n := nestFromContext(ctx)
		cfg := runConfig{id: childRunID(call), messages: []Message{User(in.Prompt)}}
		cfg.finish()
		res, err := child.execute(withSubagentCall(ctx, call), cfg, n.sink())
		n.record(usageOf(res, err))
		switch {
		case err != nil:
			if errors.Is(err, ErrNoApprovalChoice) {
				child.obs.logger().LogAttrs(ctx, slog.LevelWarn, "subagent refused",
					slog.String(logRun, cfg.id), slog.String(logAgent, child.name), slog.String(logErr, err.Error()))
			}
			return "", SubagentFailed(name, err)
		case len(res.ToolApprovals) > 0:
			n.notePending(res.ToolApprovals)
			return "", &ToolError{Code: CodeSubagentPending,
				Message: fmt.Sprintf("agent %q ended awaiting approval of %d call(s)", name, len(res.ToolApprovals))}
		case child.hasOutput:
			if b, ok := submittedJSON(res); ok {
				return string(b), nil
			}
		}
		return res.Text(), nil
	}, opts...)
	// Tool recorded this frame as the source; the manifest should name
	// Subagent's caller, where the child is chosen (Output does the
	// same for its schema type).
	if file, line, fn := callerSource(); file != "" {
		t.sourceFile, t.sourceLine, t.sourceFunc = file, line, fn
	}
	t.subagent, t.subagentHash, t.child = child.name, child.treeHash, child
	checkSubagentClass(t)
	if t.origin == "" {
		t.origin = toolSourceSubagent
	}
	return t
}

// checkSubagentClass panics when t, a Subagent tool, carries a class its
// child cannot honour: IdempotentByKey, because the child run's calls
// carry run-scoped keys, so a retry of the delegation asks the child's
// model again and issues new calls under new keys that nothing
// deduplicates; Idempotent over a child whose tools are not all
// Idempotent (ErrUnsafeSubagent), because an idempotent delegation is
// run again from the start, every call under it included.
func checkSubagentClass(t *ToolDef) {
	switch t.replay {
	case replayKeyed:
		panic(fmt.Sprintf("weft: Subagent %q cannot be IdempotentByKey: its child run's calls carry run-scoped keys, so a retried delegation is not deduplicated", t.Name))
	case replaySafe:
		if err := t.child.safeTree(); err != nil {
			panic(fmt.Errorf("%w: Subagent %q: %w", ErrUnsafeSubagent, t.Name, err))
		}
	}
}

// SubagentFailed is the SUBAGENT_FAILED error a delegation named name
// reads when its child run failed with err: the step and cause of the
// *RunError in err (step 0 and err itself when it holds none), with err
// kept on ToolError.Err. Subagent renders a failed child with it; a
// runtime that runs the child elsewhere (weft/thread's child sessions)
// renders it with the same words, so a parent model reads a
// failed child the same wherever it ran.
func SubagentFailed(name string, err error) *ToolError {
	re := &RunError{Err: err}
	errors.As(err, &re)
	return &ToolError{Code: CodeSubagentFailed,
		Message: fmt.Sprintf("agent %q failed at step %d: %v", name, re.Step, re.Err),
		Err:     err}
}

// safeTree reports why the agent's tools cannot all run again from the
// start (ErrUnsafeSubagent): its first tool, in listed order, that is not
// Idempotent, or a ToolSource, whose tools are known only per run. nil
// when every tool is Idempotent.
func (a *Agent) safeTree() error {
	if a.toolSource != nil {
		return errors.New("its tools come from a ToolSource, which nobody can vouch for at construction")
	}
	for _, t := range a.toolList {
		if t.replayPolicy() != replaySafe {
			return fmt.Errorf("tool %q is not Idempotent", t.Name)
		}
	}
	return nil
}
