package thread

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// A Control is one tool ModelControls gives the parent's model over the
// children of an Async subagent's calls. The set is closed: ControlStatus,
// ControlResult, ControlSteer and ControlCancel, and no other value can
// be made. No control decides an approval: a child's approvals are a
// person's to answer (Storage.ToolApproval), and a decision or a grant
// a session offers (anything a model's tool could cause) is kept as
// evidence, never applied.
type Control struct{ name string }

// The controls. Each is a tool named after the subagent ("research"
// gives research_status, research_result, research_steer and
// research_cancel) whose input names the task by its id: the child
// session's id, the one the subagent call's receipt line names.
var (
	// ControlStatus reads how the task stands: queued, running,
	// awaiting_approval, finished, failed, canceled or gone.
	ControlStatus = Control{"status"}
	// ControlResult reads the task's answer once it finished: the
	// child's final text (the JSON it submitted when its agent has an
	// Output), as a sync call of the subagent reads it, or its
	// SUBAGENT_FAILED, SUBAGENT_CANCELED or SUBAGENT_GONE line.
	ControlResult = Control{"result"}
	// ControlSteer offers the running task a message, framed
	// "[from the parent agent] …".
	ControlSteer = Control{"steer"}
	// ControlCancel cancels the task's turn.
	ControlCancel = Control{"cancel"}
)

// controlOrder is every Control, in the order their tools are offered.
var controlOrder = []Control{ControlStatus, ControlResult, ControlSteer, ControlCancel}

// The codes of the model-visible texts a control reads beside the
// subagent call's own (CodeSubagentCanceled, CodeSubagentGone,
// core.CodeSubagentFailed), each at the start of an error result
// ("CODE: …").
const (
	// CodeSubagentUnknown: the id names no task the subagent started in
	// this session: never one of its own subagent calls' children, the
	// child of another session or subagent, a delegation by code, or a
	// task a fork copied from its origin.
	CodeSubagentUnknown = "SUBAGENT_UNKNOWN"
	// CodeSubagentEnded: the task's turn has ended, so a steer is not
	// delivered and a cancel has nothing to stop.
	CodeSubagentEnded = "SUBAGENT_ENDED"
)

// ModelControls returns the SubagentOption giving the parent's model the
// controls over the children of the subagent's calls: one tool per
// control, named "<subagent>_status", "<subagent>_result",
// "<subagent>_steer" and "<subagent>_cancel", offered beside the subagent
// (only where the subagent is, never by the agent alone). Each takes
// {"id": "<task id>"} (steer also {"message": "<text>"}): the child
// session's id, which the call's receipt line names ("background task
// accepted; receipt <id>"), and a receipt written by an older weft
// names the same id.
//
// A control reaches only the children of this session's own calls of
// this subagent: an id of another session's child, of another subagent's
// call, of a delegation by code (Session.Delegate) or of a task a fork
// copied from its origin reads SUBAGENT_UNKNOWN, as an id never minted
// does, so the model cannot probe other sessions. Every control runs as
// an ordinary tool call of the parent's wake: the parent records its
// intent and its result, and nothing else; it reads the child through
// the Storage's views and writes only to the child's inbox. What each
// reads (an error result where noted):
//
//   - status: "task <id>: <state>[: …]", the state one of queued (its
//     child waits for a MaxSubagents slot, or has not begun), running,
//     awaiting_approval, finished (naming the result control when the
//     subagent has it), failed (with the cause), canceled, gone (erased
//     or deleted) or unreadable (with why).
//   - result: once the task finished, its answer, as a sync call
//     of the subagent reads it, at the trust
//     level and under the result cap of any tool result, and the same
//     on every call; once it failed, was canceled or is gone, the error
//     a sync call of the subagent reads (SUBAGENT_FAILED,
//     SUBAGENT_CANCELED, SUBAGENT_GONE); before, its status line ending
//     "it has no result yet".
//   - steer: the message, framed "[from the parent agent] <message>",
//     offered to the task's turn from the parent session (the child
//     reads it at its next model call, or when its turn begins); then
//     "message offered to task <id>: …". A turn that ended reads
//     SUBAGENT_ENDED (error) and nothing is offered; a steer that meets
//     the turn's end before the child reads it is kept as evidence (a
//     child starts no follow-up turn).
//   - cancel: a cancel of the task's turn offered from the parent
//     session, the same one a cancel of the parent's turn forwards;
//     then "cancel requested for task <id>: …"; the turn ends canceled
//     once its running tool calls finish. A turn that ended reads
//     SUBAGENT_ENDED (error).
//
// A task whose child is not created yet (it waits for a MaxSubagents
// slot) cannot be steered or canceled: both read an error saying it has
// not started, and nothing is offered; cancel it once it runs. A task
// erased or deleted reads SUBAGENT_GONE (error) on steer and cancel.
// One steer per task per model step of the parent reaches the child: a
// second steer of the same step with another message reads "task <id>
// has a message from this step already: …" and offers nothing, so a
// turn steers a task at most MaxSteps times. A steer is keyed by the
// parent's model step and a cancel by the task's call, so a wake that
// dies between the offer and the result, and runs the call again,
// offers the same row: the child reads one steer and one cancel.
//
// The child's own approvals and grants gate everything it does; no
// control approves, denies or edits a call, and a decision or grant a
// session offers is evidence only. The controls are tools of the
// parent's agent like any other: its tool middleware wraps them, grants
// and ParkSource apply by their names, and they count toward the turn's
// MaxSteps and DetectLoops. They have no approval rule of their own.
// Adding or removing a control changes the tools the model is shown,
// so a session's next turn hashes a new agent_rev (an open turn meets
// it as an adopt record).
//
// Define refuses, naming the subagent: ModelControls without Async (a
// sync call's child ends before the model could use a control); none
// given; the zero Control; and a control tool name that is not 1 to 64
// ASCII letters, digits, '_' and '-' or that one of the agent's tools,
// another subagent or another control has. A control given twice counts
// once; options add up across ModelControls calls.
func ModelControls(controls ...Control) SubagentOption {
	controls = slices.Clone(controls)
	return subagentFunc(func(h *subagentBinding) {
		h.modelControls = true
		h.controls = append(h.controls, controls...)
	})
}

// checkControls is why Define refuses h's ModelControls, "" when it
// does not.
func (h *subagentBinding) checkControls() string {
	switch {
	case h.notify && !h.async:
		return fmt.Sprintf("Subagent %q: NotifyWhenDone without Async: a sync call's answer is its result already", h.name)
	case !h.modelControls:
		return ""
	case len(h.controls) == 0:
		return fmt.Sprintf("Subagent %q: ModelControls names no control", h.name)
	case slices.Contains(h.controls, Control{}):
		return fmt.Sprintf("Subagent %q: ModelControls: the zero Control is none of ControlStatus, ControlResult, ControlSteer and ControlCancel", h.name)
	case !h.async:
		return fmt.Sprintf("Subagent %q: ModelControls without Async: a sync call's child ends before the model could use a control", h.name)
	}
	return ""
}

// controlInput is a control's input: the task's id.
type controlInput struct {
	ID string `json:"id" jsonschema:"The task's id: the receipt id the subagent's result named."`
}

// steerInput is the steer control's input.
type steerInput struct {
	ID      string `json:"id" jsonschema:"The task's id: the receipt id the subagent's result named."`
	Message string `json:"message" jsonschema:"The message for the task, stated in full."`
}

// steerFrame starts every message a steer control offers a child.
const steerFrame = "[from the parent agent] "

// controlTools is the tool of each distinct control among controls, in
// controlOrder, for subagent name. A status and a result read only: their
// calls run again after a crash (Idempotent). A steer and a cancel
// offer a row under a key their call fixes (the model step, the task's
// call): a re-run offers the same row (IdempotentByKey). They are weft's
// own tools: the author chose them by name (ModelControls).
func controlTools(name string, controls []Control, notify bool) []*core.ToolDef {
	b := controlBinding{subagent: name, hasResult: slices.Contains(controls, ControlResult), notify: notify}
	var out []*core.ToolDef
	for _, c := range controlOrder {
		if !slices.Contains(controls, c) {
			continue
		}
		tool := name + "_" + c.name
		switch c {
		case ControlStatus:
			out = append(out, core.Tool(tool, fmt.Sprintf("Check a background task started with %s: whether it is queued, running, waiting for approval, finished, failed, canceled or gone.", name),
				b.status, core.Idempotent(), seam.OwnTool()))
		case ControlResult:
			out = append(out, core.Tool(tool, fmt.Sprintf("Read the final answer of a background task started with %s, once it has finished.", name),
				b.result, core.Idempotent(), seam.OwnTool()))
		case ControlSteer:
			out = append(out, core.Tool(tool, fmt.Sprintf("Send a message to a running background task started with %s; it reads the message at its next step.", name),
				b.steer, core.IdempotentByKey(), seam.OwnTool()))
		case ControlCancel:
			out = append(out, core.Tool(tool, fmt.Sprintf("Cancel a background task started with %s; it stops once its running tool calls finish.", name),
				b.cancel, core.IdempotentByKey(), seam.OwnTool()))
		}
	}
	return out
}

// controlBinding is what a subagent's control tools know of it: its name,
// whether it has the result control (a status line names it), and
// whether its calls are delivered (NotifyWhenDone: a status line of a
// task not ended says the model will be told).
type controlBinding struct {
	subagent  string
	hasResult bool
	notify    bool
}

// task reads the task id names: a child of the calls of b's subagent made
// by the session whose wake runs the control (SessionFromContext). An id
// no call of its own names is the SUBAGENT_UNKNOWN error result.
func (b controlBinding) task(ctx context.Context, id string) (*Session, engine.SubagentChild, error) {
	s := SessionFromContext(ctx)
	if s == nil {
		return nil, engine.SubagentChild{}, errors.New("thread: a model control runs only in a session's turn")
	}
	c, err := engine.Delegator{Store: s.st.views}.SubagentChild(ctx, s.key, b.subagent, id)
	switch {
	case err != nil:
		return nil, c, err
	case c.Copied && !c.Known:
		return nil, c, &core.ToolError{Code: CodeSubagentUnknown, Message: fmt.Sprintf("task %q was started before the fork; it belongs to the origin session", id)}
	case !c.Known:
		return nil, c, &core.ToolError{Code: CodeSubagentUnknown, Message: fmt.Sprintf("no task %q was started by %s in this conversation", id, b.subagent)}
	}
	return s, c, nil
}

// notified is what a status line of a task not ended adds on a binding
// whose calls are delivered (design 2.11: "Status on a binding with
// NotifyWhenDone adds "you will be notified when it finishes", so a
// model has no reason to poll").
const notified = "; you will be notified when it finishes"

// line is the status line of task id read as c.
func (b controlBinding) line(id string, c engine.SubagentChild) string {
	l := b.state(id, c)
	switch c.State {
	case engine.ChildAccepted, engine.ChildRunning, engine.ChildParked:
		if b.notify {
			l += notified
		}
	}
	return l
}

// state is the status line of task id read as c, before notified.
func (b controlBinding) state(id string, c engine.SubagentChild) string {
	switch c.State {
	case engine.ChildAccepted:
		if !c.Created {
			return fmt.Sprintf("task %s: queued: it waits for a free slot and starts when another task ends", id)
		}
		return fmt.Sprintf("task %s: queued: it has not started yet", id)
	case engine.ChildRunning:
		return fmt.Sprintf("task %s: running", id)
	case engine.ChildParked:
		return fmt.Sprintf("task %s: awaiting_approval: it waits for a person to approve one of its tool calls", id)
	case engine.ChildDone:
		if b.hasResult {
			return fmt.Sprintf("task %s: finished; read its answer with %s_result", id, b.subagent)
		}
		return fmt.Sprintf("task %s: finished", id)
	case engine.ChildFailed:
		return fmt.Sprintf("task %s: failed: %s", id, c.Stop)
	case engine.ChildCanceled, engine.ChildDropped:
		return fmt.Sprintf("task %s: canceled", id)
	case engine.ChildErased, engine.ChildDeleted:
		return fmt.Sprintf("task %s: gone: it was erased or deleted", id)
	}
	return fmt.Sprintf("task %s: unreadable: %s", id, c.Stop)
}

// endedError is the SUBAGENT_ENDED or SUBAGENT_GONE error result of a steer
// or cancel (what: what it would have done) of task id read as c, or of
// one this build cannot read; nil while its turn is open.
func endedError(id string, c engine.SubagentChild, what string) error {
	switch c.State {
	case engine.ChildDone:
		return &core.ToolError{Code: CodeSubagentEnded, Message: fmt.Sprintf("task %s has ended (finished); %s", id, what)}
	case engine.ChildFailed:
		return &core.ToolError{Code: CodeSubagentEnded, Message: fmt.Sprintf("task %s has ended (failed); %s", id, what)}
	case engine.ChildCanceled, engine.ChildDropped:
		return &core.ToolError{Code: CodeSubagentEnded, Message: fmt.Sprintf("task %s has ended (canceled); %s", id, what)}
	case engine.ChildErased, engine.ChildDeleted:
		return goneError(id)
	case engine.ChildUnreadable:
		return fmt.Errorf("task %s cannot be read: %s", id, c.Stop)
	}
	return nil
}

// goneError is the SUBAGENT_GONE error result of a steer or cancel of task
// id, erased or deleted.
func goneError(id string) error {
	return &core.ToolError{Code: CodeSubagentGone, Message: fmt.Sprintf("task %s was erased or deleted", id)}
}

// offerError maps the error of an offer to task id: a child deleted or
// erased since it was read is gone.
func offerError(id string, err error) error {
	if errors.Is(err, journal.ErrNotFound) || errors.Is(err, journal.ErrErased) {
		return goneError(id)
	}
	return err
}

// status is the status control's handler.
func (b controlBinding) status(ctx context.Context, in controlInput) (string, error) {
	_, c, err := b.task(ctx, in.ID)
	if err != nil {
		return "", err
	}
	return b.line(in.ID, c), nil
}

// result is the result control's handler.
func (b controlBinding) result(ctx context.Context, in controlInput) (string, error) {
	_, c, err := b.task(ctx, in.ID)
	switch {
	case err != nil:
		return "", err
	case !c.Settled():
		return b.line(in.ID, c) + "; it has no result yet", nil
	case c.Err != nil:
		return "", c.Err
	}
	return c.Text, nil
}

// steer is the steer control's handler.
func (b controlBinding) steer(ctx context.Context, in steerInput) (string, error) {
	s, c, err := b.task(ctx, in.ID)
	switch {
	case err != nil:
		return "", err
	case in.Message == "":
		return "", errors.New("the message is empty; nothing was offered")
	}
	if err := endedError(in.ID, c, "the message was not delivered"); err != nil {
		return "", err
	}
	if !c.Created {
		return "", fmt.Errorf("task %s has not started: it waits for a free slot; the message was not delivered: send it once the task runs", in.ID)
	}
	call, _ := core.CallFromContext(ctx) // RunID: the call's own tool step
	err = engine.Delegator{Store: s.st.views}.SteerSubagentChild(ctx, s.key, c.Step, in.ID, call.RunID, core.User(steerFrame+in.Message))
	switch {
	case errors.Is(err, journal.ErrConflict):
		return fmt.Sprintf("task %s has a message from this step already: one message per step reaches a task; send the next at a later step", in.ID), nil
	case err != nil:
		return "", offerError(in.ID, err)
	}
	return fmt.Sprintf("message offered to task %s: it reads it at its next step, unless it ends first", in.ID), nil
}

// cancel is the cancel control's handler.
func (b controlBinding) cancel(ctx context.Context, in controlInput) (string, error) {
	s, c, err := b.task(ctx, in.ID)
	if err != nil {
		return "", err
	}
	if err := endedError(in.ID, c, "there is nothing to cancel"); err != nil {
		return "", err
	}
	if !c.Created {
		return "", fmt.Errorf("task %s has not started: it waits for a free slot and cannot be canceled before it starts; cancel it once it runs", in.ID)
	}
	if err := (engine.Delegator{Store: s.st.views}).CancelSubagentChild(ctx, s.key, c.Step, in.ID); err != nil {
		return "", offerError(in.ID, err)
	}
	return fmt.Sprintf("cancel requested for task %s: it stops once its running tool calls finish", in.ID), nil
}
