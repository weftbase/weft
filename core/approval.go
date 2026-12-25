package core

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"slices"
)

// The approval sentinels. A resume (RunResult.Resume) is checked before
// its run calls the model or runs a tool; a breach fails the run with a
// *RunError at step 0 wrapping one of them.
var (
	// ErrUndecided: a call the resumed run left waiting has no decision.
	// Every waiting call needs exactly one (ApproveToolCall,
	// DenyToolCall, EditToolCall, ResolveToolCall, ResolveToolCallError).
	ErrUndecided = errors.New("weft: a waiting tool call has no decision")

	// ErrInvalidDecision: a decision names no call, names a call that is
	// not waiting, decides a call a second time, or edits a call with
	// arguments that are not a JSON object or that the call's tool would
	// not decode (it then also wraps ErrInvalidToolInput, naming the
	// field).
	ErrInvalidDecision = errors.New("weft: invalid decision")

	// ErrQuorumNeedsSession: a run offers a tool built with
	// RequireApprovers(n), n above one, and the run has no session to
	// count approvers in. A run without a session stops and resumes; it
	// keeps nothing between the two, so it cannot gather n approvals.
	// The run fails before its first model call, and a resume before it
	// runs any call; weft/thread runs such tools.
	ErrQuorumNeedsSession = errors.New("weft: a quorum of approvers needs a session")
)

// Verdict is what an approval rule (ApprovalRule) answers for one tool
// call, by itself, with no person: run it (AutoApprove), refuse it
// (AutoDeny), or wait for a person (AskApprover, the zero value). A
// person's answer is a Decision, a different type: a rule cannot return
// one, and a person cannot answer "ask".
type Verdict struct {
	outcome Outcome // "" asks a person
	reason  string  // AutoDeny's
}

// AutoApprove is the verdict that runs the call without asking anyone.
func AutoApprove() Verdict { return Verdict{outcome: OutcomeApprove} }

// AutoDeny is the verdict that refuses the call without asking anyone:
// it never runs, and the model reads "DENIED: <reason>", or "DENIED"
// when reason is empty, in a run and in a durable session alike.
func AutoDeny(reason string) Verdict { return Verdict{outcome: OutcomeDeny, reason: reason} }

// AskApprover is the verdict that leaves the call to a person: the call
// waits for a Decision. It is the zero Verdict.
func AskApprover() Verdict { return Verdict{} }

// Outcome names a decision on a waiting tool call, as
// ToolApprovalDecided reports it. Its values are text, stable on the
// wire.
type Outcome string

// The decision outcomes.
const (
	// OutcomeApprove: the call runs on the model's arguments
	// (ApproveToolCall).
	OutcomeApprove Outcome = "approve"
	// OutcomeDeny: the call does not run; the model reads
	// "DENIED: <reason>" (DenyToolCall).
	OutcomeDeny Outcome = "deny"
	// OutcomeEdit: the call runs on arguments the person wrote
	// (EditToolCall).
	OutcomeEdit Outcome = "edit"
	// OutcomeResolve: the call does not run; the person's text is its
	// result (ResolveToolCall).
	OutcomeResolve Outcome = "resolve"
	// OutcomeResolveError: the call does not run; the person's text is
	// its error result (ResolveToolCallError).
	OutcomeResolveError Outcome = "resolve_error"
	// OutcomeExpired: nobody decided before the approval's deadline; the
	// call does not run. A session produces it, never a bare run.
	OutcomeExpired Outcome = "expired"
	// OutcomeCanceled: the turn holding the approval was canceled; the
	// call does not run. A session produces it, never a bare run.
	OutcomeCanceled Outcome = "canceled"
)

// Decision is a person's answer to one waiting tool call: approve it,
// deny it, run it on edited arguments, or supply its result. Pass one
// per waiting call to RunResult.Resume. A rule's answer is a Verdict, a
// different type.
type Decision struct {
	callID  string
	outcome Outcome
	text    string          // a deny's reason, a resolve's result
	args    json.RawMessage // an edit's arguments
}

// ApproveToolCall approves the waiting call callID: the resume runs it,
// through the tool chain, with Call.Approved set, before its first model
// call.
func ApproveToolCall(callID string) Decision {
	return Decision{callID: callID, outcome: OutcomeApprove}
}

// DenyToolCall refuses the waiting call callID: it never runs, and the
// model reads an error result "DENIED: <reason>".
func DenyToolCall(callID, reason string) Decision {
	return Decision{callID: callID, outcome: OutcomeDeny, text: reason}
}

// EditToolCall approves the waiting call callID on args instead of the
// arguments the model wrote. args must be a JSON object the call's tool
// decodes, as its dispatch would (StrictInput included): the resume
// checks every edit before anything runs, and one the tool would refuse
// fails it with ErrInvalidDecision wrapping ErrInvalidToolInput, so the
// person corrects it and resumes again. A RawTool (an MCP import is one)
// validates its own bytes and takes any JSON object without look-alike keys. The model's result starts with
// the pinned line "EDITED: the call ran with the arguments <args>", and
// the transcript keeps the model's call as it wrote it.
func EditToolCall(callID string, args json.RawMessage) Decision {
	return Decision{callID: callID, outcome: OutcomeEdit, args: slices.Clone(args)}
}

// ResolveToolCall answers the waiting call callID with result, computed
// outside the run: the tool never runs, and result becomes the call's
// result verbatim (under the result cap). No ToolStart, ToolFinish or
// execute_tool span is emitted, and Call.Approved is never set.
func ResolveToolCall(callID, result string) Decision {
	return Decision{callID: callID, outcome: OutcomeResolve, text: result}
}

// ResolveToolCallError is ResolveToolCall with the result marked as an
// error: the model reads message as a failed call's result.
func ResolveToolCallError(callID, message string) Decision {
	return Decision{callID: callID, outcome: OutcomeResolveError, text: message}
}

// runs reports whether the decision runs the call.
func (d Decision) runs() bool { return d.outcome == OutcomeApprove || d.outcome == OutcomeEdit }

// ToolApproval is a tool call a run left waiting for a person
// (RunResult.ToolApprovals, RunFinish.ToolApprovals): the model's call
// as it wrote it.
type ToolApproval struct {
	Call ToolCallPart `json:"call"`
}

// toolApprovals is the waiting calls as ToolApprovals; nil when none.
func toolApprovals(calls []ToolCallPart) []ToolApproval {
	if len(calls) == 0 {
		return nil
	}
	out := make([]ToolApproval, len(calls))
	for i, c := range calls {
		out[i] = ToolApproval{Call: c}
	}
	return out
}

// snapshotApprovals deep-copies the waiting calls carried on RunFinish:
// the event travels to its consumer, and its Args bytes must not alias
// the transcript's.
func snapshotApprovals(as []ToolApproval) []ToolApproval {
	if as == nil {
		return nil
	}
	out := slices.Clone(as)
	for i := range out {
		out[i].Call.Args = cloneRaw(out[i].Call.Args)
	}
	return out
}

type resumeOption struct {
	messages []Message
	park     []RunOption
	runID    string
	ds       []Decision
}

func (o resumeOption) applyRun(c *runConfig) {
	if c.resuming {
		c.refuseRun(errors.New("Resume is given twice: a run continues one result"))
	}
	c.messages = append(c.messages, o.messages...)
	for _, p := range o.park {
		p.applyRun(c)
	}
	if o.runID != "" {
		c.resumedFrom = o.runID
	}
	c.resuming = true
	for _, d := range o.ds {
		c.decided = append(c.decided, decision{Decision: d})
	}
}

// Resume returns the run option that continues r: its transcript, the
// park rule it ran under, the link to it (weft.resumed_from) and
// ds, one decision per waiting call (ToolApprovals). It runs nothing;
// pass it to Generate or Stream:
//
//	res, err = agent.Generate(ctx, res.Resume(weft.ApproveToolCall(id)))
//
// The resumed run settles the waiting calls before its first model
// call: approved and edited calls run through the tool chain, denied
// and resolved ones get their result without running, and the results
// complete the tool message the waiting run left open. The run fails at
// step 0, before any model call or tool, with ErrUndecided when a
// waiting call has no decision, and with ErrInvalidDecision when a
// decision names no call, a call that is not waiting, or a call
// decided already, or edits with arguments that are not a JSON object or
// that its tool would not decode. It fails the same way, with
// ErrInvalidRunOption, when Messages beside Resume repeats a transcript
// (its tool calls or results), or when Resume is given twice; new
// messages (Prompt) follow the settled calls. A refused set changes nothing: r
// resumes again with a corrected one.
//
// A result with no waiting call is no error: the run goes on from its
// transcript with a model call, so check ToolApprovals first.
//
// A result is resumed once. Resuming the same result again, after a
// resume that ran, starts from the same transcript: its approved and
// edited calls run again.
//
// A result may be stored as JSON and resumed by another process: the
// transcript, the waiting calls and the park rule are all in it. Other
// encodings, such as gob, lose the park rule.
//
// A call that waits again in the resumed run (its approval rule, a park
// rule) is on its ToolApprovals as the model wrote it.
func (r *RunResult) Resume(ds ...Decision) RunOption {
	return resumeOption{messages: slices.Clone(r.Messages), park: r.ParkRule.options(), runID: r.ID, ds: slices.Clone(ds)}
}

// decision is a Decision as a run holds it; by names what decided it
// when that was not a person's resume ("rule": the tool's approval
// rule answered AutoApprove), the execute_tool span's
// weft.tool.approved_by. Reporting only.
type decision struct {
	Decision
	by string
}

// decideCalls checks a resuming run's decisions against the calls the
// resumed run left waiting (in call order) and returns them by call id:
// every waiting call decided exactly once, by a decision that is valid.
func decideCalls(waiting []ToolCallPart, decided []decision) (map[string]decision, error) {
	waits := make(map[string]bool, len(waiting))
	for _, c := range waiting {
		if waits[c.ID] {
			return nil, fmt.Errorf("%w: two waiting calls share the id %q, so no decision can name one of them", ErrInvalidDecision, c.ID)
		}
		waits[c.ID] = true
	}
	out := make(map[string]decision, len(decided))
	for _, d := range decided {
		if d.callID == "" {
			return nil, fmt.Errorf("%w: a decision names no call", ErrInvalidDecision)
		}
		if !waits[d.callID] {
			return nil, fmt.Errorf("%w: call %q is not waiting in this run's transcript", ErrInvalidDecision, d.callID)
		}
		if _, twice := out[d.callID]; twice {
			return nil, fmt.Errorf("%w: call %q is decided twice", ErrInvalidDecision, d.callID)
		}
		if d.outcome == OutcomeEdit && !jsonObject(d.args) {
			return nil, fmt.Errorf("%w: edit of call %q: the arguments are not a JSON object", ErrInvalidDecision, d.callID)
		}
		out[d.callID] = d
	}
	for _, c := range waiting {
		if _, ok := out[c.ID]; !ok {
			return nil, fmt.Errorf("%w: call %q (tool %q)", ErrUndecided, c.ID, c.Name)
		}
	}
	return out, nil
}

// jsonObject reports whether b is one valid JSON object.
func jsonObject(b json.RawMessage) bool {
	var m map[string]json.RawMessage
	return json.Unmarshal(b, &m) == nil && m != nil
}

// quorumNeedsSession refuses a tool set that holds a tool needing more
// than one approver (RequireApprovers): a run cannot count them.
func quorumNeedsSession(tools []*ToolDef) error {
	for _, t := range tools {
		if t.approvals > 1 {
			return fmt.Errorf("%w: tool %q needs %d approvers", ErrQuorumNeedsSession, t.Name, t.approvals)
		}
	}
	return nil
}

// askRules asks the approval rule of each call's tool (defs, by call)
// that has one of its own (ApprovalRule), at once, each on its own
// goroutine, under ctx bounded by the rule's own bound (ruleBound); a
// call skip names, or whose tool has no rule (none, or
// RequireApproval's, which always asks), is not asked and stays
// AskApprover. A rule that panics (logged at Warn), or has not answered
// by its bound or by the end of ctx, answers AskApprover: its late
// answer is dropped, and a rule still running then is not waited for.
func (a *Agent) askRules(ctx context.Context, runID string, defs []*ToolDef, calls []ToolCallPart, skip func(i int) bool) []Verdict {
	out := make([]Verdict, len(calls))
	if !slices.ContainsFunc(defs, func(def *ToolDef) bool { return def != nil && def.rule != nil }) {
		return out
	}
	type reply struct {
		i int
		v Verdict
	}
	// Each rule sends once, its answer or its bound's passing, whichever
	// comes first; the first per call counts.
	ch := make(chan reply, 2*len(calls))
	asked := 0
	for i, call := range calls {
		def := defs[i]
		if def == nil || def.rule == nil || (skip != nil && skip(i)) {
			continue
		}
		asked++
		call.Args = cloneRaw(call.Args) // the rule reads a copy: the transcript's bytes stay its own
		rctx, cancel := context.WithTimeout(ctx, a.ruleBound(def))
		go func() {
			<-rctx.Done()
			ch <- reply{i, Verdict{}}
		}()
		ended := running(ctx)
		go func() {
			defer ended()
			defer cancel()
			var v Verdict
			defer func() {
				if p := recover(); p != nil {
					v = Verdict{}
					if l := a.obs.logger(); l.Enabled(ctx, slog.LevelWarn) {
						l.LogAttrs(ctx, slog.LevelWarn, "approval rule panicked: the call waits for a person",
							slog.String(logRun, runID), slog.String(logTool, call.Name), slog.String(logCall, call.ID), slog.String(logErr, fmt.Sprint(p)))
					}
				}
				if rctx.Err() != nil {
					v = Verdict{} // late: its bound or the run's end came first
				}
				ch <- reply{i, v}
			}()
			v = def.rule(rctx, call)
		}()
	}
	seen := make(map[int]bool, asked)
	for len(seen) < asked {
		select {
		case r := <-ch:
			if !seen[r.i] {
				seen[r.i], out[r.i] = true, r.v
			}
		case <-ctx.Done():
			for i := range out {
				out[i] = Verdict{}
			}
			return out
		}
	}
	return out
}
