package thread

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// TurnState is where a turn of a session stands: its lifecycle, nothing
// of the session's (an erased session is the error ErrErased, a deleted
// one ErrNotFound). Turn.State reads it; Result.State is the state Wait
// returned at. The zero value is TurnUnknown.
type TurnState int

const (
	// TurnUnknown is the zero value: no state was read.
	TurnUnknown TurnState = iota
	// TurnQueued: the session accepted the turn's message and the turn
	// has not started (another turn is open, or no wake has read it
	// yet).
	TurnQueued
	// TurnRunning: the turn is open and not waiting on approvals only.
	TurnRunning
	// TurnAwaitingApproval: the turn is open and waits for people only:
	// every call it has not settled waits on an approval request, or is
	// a sync subagent call whose child's turn is itself
	// TurnAwaitingApproval. A subagent call waiting for a MaxSubagents slot
	// is judged by the children holding the slots (an earlier turn's
	// Async children included): the turn awaits approval when each of
	// them does, and their approvals are listed too.
	// Result.ToolApprovals lists them all, the subagents' with Session the
	// child. A decision continues it.
	TurnAwaitingApproval
	// TurnAnswered: the turn ended with the model's answer.
	TurnAnswered
	// TurnFailed: the turn ended with an error (a model failure, a
	// budget, a message the BusyReject policy refused).
	TurnFailed
	// TurnCanceled: the turn ended canceled (Turn.Cancel, or a
	// BusyInterrupt or BusyRollback send).
	TurnCanceled
	// TurnDropped: the turn was canceled before it started (Turn.Cancel
	// of a queued turn), so its message reached no model.
	TurnDropped
	// TurnSteered: the message was delivered into the open turn (the
	// BusySteer policy), so it has no turn of its own.
	TurnSteered
)

// turnStateNames are the states' text forms.
var turnStateNames = [...]string{TurnUnknown: "unknown", TurnQueued: "queued", TurnRunning: "running",
	TurnAwaitingApproval: "awaiting_approval", TurnAnswered: "answered", TurnFailed: "failed", TurnCanceled: "canceled",
	TurnDropped: "dropped", TurnSteered: "steered"}

// String returns the state's text form: "unknown", "queued", "running",
// "awaiting_approval", "answered", "failed", "canceled", "dropped" or
// "steered".
func (s TurnState) String() string {
	if s < 0 || int(s) >= len(turnStateNames) {
		return fmt.Sprintf("TurnState(%d)", int(s))
	}
	return turnStateNames[s]
}

// MarshalText returns the state's text form (String); a value outside the
// constants is an error wrapping ErrBadInput.
func (s TurnState) MarshalText() ([]byte, error) {
	if s < 0 || int(s) >= len(turnStateNames) {
		return nil, fmt.Errorf("%w: turn state %d", ErrBadInput, int(s))
	}
	return []byte(turnStateNames[s]), nil
}

// UnmarshalText sets the state its text form names; any other text is an
// error wrapping ErrBadInput, and leaves the state as it was.
func (s *TurnState) UnmarshalText(b []byte) error {
	for i, n := range turnStateNames {
		if n == string(b) {
			*s = TurnState(i)
			return nil
		}
	}
	return fmt.Errorf("%w: turn state %q", ErrBadInput, b)
}

// Final reports whether the turn has ended: TurnAnswered, TurnFailed,
// TurnCanceled, TurnDropped or TurnSteered. A turn awaiting approval has
// not.
func (s TurnState) Final() bool {
	switch s {
	case TurnAnswered, TurnFailed, TurnCanceled, TurnDropped, TurnSteered:
		return true
	}
	return false
}

// Result is what Turn.Wait returns: a value, read from the session's
// records.
type Result struct {
	// State is the state the turn was at rest in.
	State TurnState `json:"state"`
	// Run is the run result of the turn's model steps (text, messages,
	// steps, usage — a weft.Subagent's included, a child session's not — and the
	// calls it waits on): the turn's own messages, not
	// the conversation before it (Session.Messages); set whenever at least one
	// model step ran, whatever the state, so the usage of a canceled or
	// failed turn's steps is kept. Nil for a turn no model step ran
	// (TurnSteered, TurnDropped, a message refused): RunResult's Text
	// reads a nil one as empty, so res.Run.Text() is "" there.
	//
	// It is for reading. Do not continue a turn that awaits approval with
	// Run.Resume and Agent.Generate: that is a run outside the session. It
	// asks for no signature where the session requires one
	// (RequireSignedDecisions), the session records nothing of it, and its
	// call still waits there: approved there too, it runs twice. Answer
	// ToolApprovals instead.
	Run *core.RunResult `json:"run,omitempty"`
	// PromptName and PromptVersion name the prompt the run's instructions were
	// made from (Instructions; prompt.Prompt's Name and Version), or could
	// not be made from (ErrPrompt); "" for a run without one. For a run that
	// began without a prompt and got its text in the middle they name the
	// prompt it went on with: its Entry of phase "adopt" shows the change.
	PromptName    string `json:"prompt_name,omitempty"`
	PromptVersion string `json:"prompt_version,omitempty"`
	// Values are the values set for the run, with the defaults used: each a
	// string, a float64 or a bool. One the prompt does not declare is among
	// them. They may be personal data, so the JSON of a Result, which apps
	// pass on, leaves them out. Nil without a prompt.
	Values map[string]any `json:"-"`
	// ToolApprovals are what the turn waits on, set when State is
	// TurnAwaitingApproval: its own open approvals, in record order, then
	// those of the children of the sync subagent calls it waits on, in call
	// order, then those of the children holding the MaxSubagents slots a
	// call of it waits for (Session the child, Parent the turn's
	// session): never empty then, and answering them all moves the turn.
	// A subagent call waiting for a MaxSubagents slot is judged by the
	// children holding the slots (an earlier turn's Async children
	// included): the turn awaits approval when each of them does, and
	// their approvals are listed too. Answer each
	// through Storage.ToolApproval(a.ID). These, with their IDs, are what
	// to answer: Run.ToolApprovals is the core run's list, which carries
	// the calls (the turn's own only) and no approval ID.
	ToolApprovals []ToolApproval `json:"tool_approvals,omitempty"`
}

// findTurn is the turn id of st, or nil.
func findTurn(st *engine.State, id string) *engine.Turn {
	for i := len(st.Turns) - 1; i >= 0; i-- {
		if st.Turns[i].ID == id {
			return &st.Turns[i]
		}
	}
	return nil
}

// refusal is why a message started no turn, as the reason of the inbox
// note that consumed it says (journal.NoteHead): the busy policy refused
// it (ErrBusy: a retry may succeed), or it did not decode (ErrBadInput).
// Any other reason reads as ErrBusy.
func refusal(reason string) error {
	if reason == journal.NoteInput {
		return fmt.Errorf("%w: the message does not decode", ErrBadInput)
	}
	return ErrBusy
}

// endState is how ended turn t ended. A turn canceled before its first
// model call by a drop cancel (Turn.Cancel of a queued turn, from any
// Session) was dropped, as its records say (engine.State.Dropped).
func endState(st *engine.State, t *engine.Turn) TurnState {
	switch t.Reason {
	case "":
		return TurnAnswered
	case engine.EndCanceled:
		if st.Dropped[t.ID] && !t.Called {
			return TurnDropped
		}
		return TurnCanceled
	}
	return TurnFailed
}

// endOf is the run result and the error of ended turn t, in the state
// endState names. The run result is the turn's model steps (their
// messages and usage); nil when no model step ran.
func endOf(st *engine.State, t *engine.Turn) (*core.RunResult, error) {
	var run *core.RunResult
	if t.Reason == "" || len(t.Models) > 0 {
		run = turnResult(st, t)
	}
	switch t.Reason {
	case "":
		return run, nil
	case engine.EndCanceled:
		// A turn whose model call started ran, answered or not: a cancel
		// that stopped its first call in flight reads as one between
		// steps.
		switch {
		case st.Dropped[t.ID] && !t.Called:
			return nil, ErrDropped
		case !t.Called:
			return nil, errorf("thread: %w: %w", ErrCanceled, ErrNotRun)
		}
		return run, ErrCanceled
	case engine.EndMaxSteps:
		return run, &core.RunError{Step: len(t.Models), Err: core.ErrMaxSteps, Result: turnResult(st, t)}
	case engine.EndUsageLimit:
		return run, &core.RunError{Step: len(t.Models) - 1, Err: recordedError{endCause(t), core.ErrUsageLimit}, Result: turnResult(st, t)}
	case engine.EndLoopDetected:
		return run, &core.RunError{Step: len(t.Models) - 1, Err: recordedError{endCause(t), core.ErrLoopDetected}, Result: turnResult(st, t)}
	case engine.EndModelRetries:
		return run, &core.RunError{Step: len(t.Models) - 1, Err: recordedError{endCause(t), core.ErrModelRetriesExceeded}, Result: turnResult(st, t)}
	case engine.EndRestartLimit:
		return run, &core.RunError{Step: len(t.Models), Err: recordedError{endCause(t), ErrRestartLimit}, Result: turnResult(st, t)}
	}
	cause := errors.New(endCause(t))
	if err := t.Cause(); err != nil {
		cause = recordedError{cause.Error(), err}
	}
	return run, &core.RunError{Step: len(t.Models), Err: cause, Result: turnResult(st, t)}
}

// recordedError is an error that reads as text and matches err: a core
// guard's error read back from a turn's end record (the text core's loop
// gives, the counts included), the named errors a failed model step's end
// holds codes for (engine.Turn.Cause), or a cause whose sentinel's own text
// would repeat the verb's prefix.
type recordedError struct {
	text string
	err  error
}

func (e recordedError) Error() string { return e.text }
func (e recordedError) Unwrap() error { return e.err }

// endCause is the recorded cause of a turn that ended in an error.
func endCause(t *engine.Turn) string {
	var p struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(t.EndPayload, &p) == nil && p.Error != "" {
		return p.Error
	}
	return "turn ended " + t.Reason
}

// turnResult is the run result of turn t as the records hold it: its
// messages on the path, its model steps (engine.StepRecords), its usage
// and stop reason, and the calls it waits on.
func turnResult(st *engine.State, t *engine.Turn) *core.RunResult {
	res := &core.RunResult{ID: t.ID, Steps: engine.StepRecords(st, t), Usage: engine.TurnUsage(st, t)}
	for _, m := range t.Models {
		res.StopReason = m.Response.StopReason
	}
	if ms := engine.TurnMessages(*st, t); ms != nil {
		res.Messages = engine.CloneMessages(ms)
	}
	for _, m := range t.Models {
		for _, id := range m.Tools {
			ts := st.Steps[id]
			if !ts.Open() {
				continue
			}
			w := ts.Wait
			res.ToolApprovals = append(res.ToolApprovals, core.ToolApproval{Call: core.ToolCallPart{ID: w.Call, Name: w.Name, Args: bytes.Clone(w.Args)}})
		}
	}
	return res
}

// ChildGone says how a child session is gone (ChildInfo.Gone): a
// session fact, beside the state of the child's turn.
// The empty value is a child that is not gone. Its values are text, so
// a value holding it survives a JSON round trip.
type ChildGone string

const (
	// ChildGoneErased: the child session was erased (Session.Erase of
	// the child alone, or of its parent).
	ChildGoneErased ChildGone = "erased"
	// ChildGoneNotFound: the child session was deleted before it
	// answered.
	ChildGoneNotFound ChildGone = "not_found"
	// ChildGoneTooNew: this build cannot read the child session (another
	// format, a newer critical record, a journal that does not fold).
	ChildGoneTooNew ChildGone = "too_new"
)
