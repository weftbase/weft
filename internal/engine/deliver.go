package engine

import (
	"encoding/json"
	"fmt"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// Delivery (J4, J5): the answer of an Async call's child, for a call
// whose intent asks it (journal.ChildIntentHead.Deliver), reaches the
// parent's model without the model asking. The parent's wake consumes
// the child's answer row, as for any Async call, into the step's
// NoteChild note, and in the same append writes a notice: a steer of
// the open turn, or the start of a turn when none is open. The notice
// holds engine-minted ids and the code-defined tool name only, never
// child output: the model reads the answer by calling the result
// control, as a tool result of a call it made.

// NoteChildUndelivered is the reason of the note that keeps a child's
// answer meeting its settled step (as NoteChild does) when the answer
// was to be delivered and the session had no room for the notice: the
// step is answered, the model is not told.
const NoteChildUndelivered = "child_undelivered"

// childNote reports a note reason that keeps a child's answer on its
// settled step: NoteChild or NoteChildUndelivered.
func childNote(reason string) bool { return reason == NoteChild || reason == NoteChildUndelivered }

// DeliveryNotice is the message a delivery shows the parent's model for
// the child session child of a call to the tool name, whose answer row
// had status (journal.ToolOK or "" for an answer, any other for an
// error): a user-role message, the one form every adapter sends as plain
// user content. It names the tool and the child session id and the
// result control the model calls to read the answer; it holds no child
// output. Its length is bounded by those two names (a tool name is at
// most 64 bytes, a child id is fixed), so it is never truncated.
func DeliveryNotice(name, child, status string) core.Message {
	what, read := "has finished", "to read its answer"
	if status != "" && status != journal.ToolOK {
		what, read = "has ended without an answer", "to read why"
	}
	return core.User(fmt.Sprintf("[weft] Subagent %q (session %s) %s. Call %s_result with id %q %s.", name, child, what, name, child, read))
}

// DeliveryTurnID is the id of the turn a delivery of child's answer
// starts in its parent when no turn is open: derived from the child, so
// every retry of the delivery names the same turn.
func DeliveryTurnID(child string) (string, error) {
	d, err := digest(RowMessage, sessionSender(child), "deliver")
	if err != nil {
		return "", err
	}
	return "t:" + d, nil
}

// deliveredStart reports a turn start whose actor is a child's reserved
// sender and whose id is the one DeliveryTurnID derives from that child:
// a turn a delivery started. No other writer names that id: the digest
// refuses a reserved sender for a caller's row.
func deliveredStart(a *journal.Actor, turnID string) bool {
	if a == nil || !strings.HasPrefix(a.ID, ReservedSenderPrefix) {
		return false
	}
	id, err := DeliveryTurnID(strings.TrimPrefix(a.ID, ReservedSenderPrefix))
	return err == nil && id == turnID
}

// DeliveredRun is the number of turns, at the end of s's turns, that
// deliveries started one after another: since the last turn a person's
// or code's input started (a message, a follow-up, a child's task). It is
// read from the turn starts, so it holds across wakes, processes,
// compactions and forks, with nothing stored for it.
func (s *State) DeliveredRun() int {
	n := 0
	for i := len(s.Turns) - 1; i >= 0 && s.Turns[i].Delivered; i-- {
		n++
	}
	return n
}

// noteChild keeps the state of row, a child's answer to its step, for
// the subagent.result record of the note this wake writes for it
// (wake.childState, childState).
func (x *wake) noteChild(row journal.InboxRow) {
	if x.childState == nil {
		x.childState = map[string]string{}
	}
	x.childState[row.Target] = childState(row)
}

// childState is the state of the child whose answer is row, in the words
// a child's turn state reads (thread.TurnState): "answered" for an
// answer, "canceled" for a canceled child, "failed" for one that failed
// or hit a limit, and "gone" for one erased or deleted (ChildInfo.Gone);
// another status as it is.
func childState(row journal.InboxRow) string {
	var h ResultRowHead
	_ = decodeHead(row.Head, &h) // a head that does not decode reads ok, as planAnswer reads it
	switch h.Status {
	case "", journal.ToolOK:
		return "answered"
	case journal.ToolCanceled:
		return "canceled"
	case journal.ToolError:
		var e childEnd
		switch {
		case json.Unmarshal(row.Payload, &e) != nil:
		case e.Gone:
			return "gone"
		case e.Canceled:
			return "canceled"
		}
		return "failed"
	}
	return h.Status
}

// planDeliver is the action for a child's answer that met its Async step
// ts settled (evidence, a NoteChild note): ActDeliver when the step's
// intent asks delivery, has no answer of its child recorded yet (an
// imported child offers its answer again), was not copied by a fork, is on the session's
// current path, and the turn that made the call did not end canceled;
// else evidence itself. t is the open turn, nil for none.
func planDeliver(s *State, t *Turn, ts *ToolStep, evidence Action) Action {
	cur := ts.Current()
	if evidence.Note != NoteChild || ts.ChildAnswered || !cur.Deliver || !cur.Async || cur.Copied || !s.line(s.Leaf).has(cur.Seq) {
		return evidence
	}
	if pos, ok := s.models[cur.Model]; ok && pos[0] < len(s.Turns) {
		if made := &s.Turns[pos[0]]; made.Ended && made.Reason == EndCanceled {
			return evidence
		}
	}
	return Action{Kind: ActDeliver, Row: evidence.Row, Step: evidence.Row.Target}
}

// deliver consumes a's row, the child's answer to the Async step a.Step,
// into the step's NoteChild note and, in the same append, the notice
// (DeliveryNotice) as a steer of the open turn or, when none is open, as
// the start of the turn DeliveryTurnID names, under the worker's stamp.
// Both carry the row's sender, the child (a session the engine speaks
// for: never a person). The row held room for the note alone
// (journal.OfferRoom); the steer needs one record more, a start its
// close beside it (journal.TurnRecords). Without that room, or at rest
// when deliveries started Worker.MaxDeliveredTurns turns in a row
// already (DeliveredRun), it writes the note alone under
// NoteChildUndelivered. The row is consumed once, in
// this one append, so the notice is written at most once; an append
// that fails leaves the row, and the next wake plans it again.
func (x *wake) deliver(a Action) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	row := a.Row
	ts := x.st.Steps[a.Step]
	cur := ts.Current()
	open := x.st.open()
	need := journal.TurnRecords()
	if open != nil {
		need = 1
	}
	if x.free() < need || open == nil && x.st.DeliveredRun() >= x.w.maxDeliveredTurns() {
		return x.evidence(row, NoteChildUndelivered)
	}
	var h ResultRowHead
	if err := decodeHead(row.Head, &h); err != nil {
		return err
	}
	note, err := x.randomRecord(journal.KindInbox, journal.PhaseNote, a.Step, row.Attempt, false,
		journal.NoteHead{InputID: inputID(row), Reason: NoteChild, ChildUsage: childReport(row)}, row.Payload)
	if err != nil {
		return err
	}
	x.noteChild(row)
	payload, err := journal.Marshal(DeliveryNotice(cur.Name, cur.Child, h.Status))
	if err != nil {
		return err
	}
	recs := []journal.Record{note}
	if open != nil {
		r, err := x.randomRecord(journal.KindSteer, "", "", 0, true, journal.SteerHead{TurnID: open.ID, InputID: inputID(row)}, payload)
		if err != nil {
			return err
		}
		r.Actor = rowActor(row)
		recs = append(recs, r)
	} else {
		id, err := DeliveryTurnID(cur.Child)
		if err != nil {
			return err
		}
		start, err := x.startRecords(Queued{TurnID: id, InputID: inputID(row), Input: payload, Actor: rowActor(row)}, x.st.Leaf)
		if err != nil {
			return err
		}
		recs = append(recs, start...)
	}
	return x.append(journal.Batch{Records: recs, Consume: []uint64{row.Seq}}, a.Step)
}
