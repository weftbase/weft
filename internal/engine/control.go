package engine

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// The parent's side of a subagent's model controls (thread.ModelControls):
// what a control call reads of the child of one of the parent's own
// subagent calls, and what it offers that child. A control runs as an
// ordinary tool call of the parent's wake, so what the parent records
// of it is its intent and its result; the child is read through the
// Views and written to through its inbox only, as every orchestration
// read here (make layering checks this file).

// SubagentChild is the child of a subagent call as a control reads it.
type SubagentChild struct {
	// Known is set when a `child` intent of the parent's own (not one a
	// fork copied) for the subagent's tool names the child. Copied is set
	// when only a copied one does: the child is the fork's origin's.
	Known, Copied bool
	// Created is set when the child session was read and holds the
	// parent's input (queued, or in its inbox): until then its turn has
	// not started, and a steer or a cancel of it would apply to nothing.
	Created bool
	// Receipt is the call's delegation (State, Stop): ChildAccepted for
	// a call whose child is not created yet (waiting for a MaxSubagents
	// slot) or created and its turn not begun.
	Receipt
	// Text is the call's result once its child's turn ended, as a sync
	// call of the subagent reads it: the child's final text (ChildDone);
	// Err is set instead for any other end: the SUBAGENT_FAILED,
	// SUBAGENT_CANCELED or SUBAGENT_GONE line, or, for a call settled
	// with no child, the text it was settled with.
	Text string
	Err  error
}

// SubagentChild reads the child session id of a subagent call of parent
// made through tool (the subagent's tool name): the parent's records
// through its view, then the child's through its own (readChild), and,
// for a call whose child is not found, the parent's inbox (childlessEnds).
// A child that no `child` intent of parent's own for tool names (another
// session's child, a delegation by code, another subagent's call, an id
// never minted) reads not Known; nothing tells them apart. Only once an
// intent matched is the child read, and a session there whose header's
// lineage does not name that call (parent, step) reads not Known too.
func (p Delegator) SubagentChild(ctx context.Context, parent journal.SessionKey, tool, id string) (SubagentChild, error) {
	var c SubagentChild
	var ref childRef
	err := viewsOf(p.Store).View(ctx, parent, func(v *View) error {
		for _, rec := range v.Records {
			if rec.Kind != journal.KindChild || rec.Phase != journal.PhaseIntent {
				continue
			}
			var h journal.ChildIntentHead
			var pl intentPayload
			if decodeHead(rec.Head, &h) != nil || h.ChildSession != id || json.Unmarshal(rec.Payload.Inline, &pl) != nil || pl.Name != tool {
				continue
			}
			if h.Origin != nil {
				c.Copied = true
				continue
			}
			c.Known, ref = true, childRef{id: id, step: rec.Step, call: pl.Call, tool: pl.Name}
		}
		return nil
	})
	if err != nil || !c.Known {
		return c, err
	}
	// answer is the child's answer to the call, read in its view.
	type answer struct {
		read, ended, queued bool
		ours                bool // its lineage names parent's call
		head                uint64
		status              string
		payload             []byte
		err                 error
	}
	var d Delegation[answer]
	delegations(ctx, p, parent, []childRef{ref}, false, func(v *View, turn string) answer {
		l := v.Header.Lineage
		a := answer{read: true, queued: v.State.queued(turn), head: v.Head,
			ours: l != nil && l.ParentSession == parent.ID && l.ParentStep == ref.step}
		for i := range v.State.Turns {
			if t := &v.State.Turns[i]; t.ID == turn && t.Ended {
				a.ended = true
				a.status, a.payload, a.err = childAnswer(v.State, t)
			}
		}
		return a
	}, func(got Delegation[answer], gerr error) bool {
		d, err = got, gerr
		return false
	})
	if err == nil {
		err = d.Seen.err
	}
	if err != nil {
		return SubagentChild{}, err
	}
	if d.Seen.read && !d.Seen.ours {
		// a session under the child's id that is not the call's child
		// (created or imported there by someone else): not Known
		return SubagentChild{Copied: c.Copied}, nil
	}
	c.Receipt, c.Created = d.Receipt, d.Seen.read
	if c.Created && c.State == ChildAccepted {
		// created, the parent's input not offered yet: its turn is in
		// neither its inbox nor its queue, so a steer or a cancel of it
		// would be evidence. It has not started, as MaxSubagents counts.
		ck := journal.SessionKey{Namespace: parent.Namespace, ID: id}
		if c.Created, err = p.inputOffered(ctx, ck, parent, ref, d.Seen.queued, d.Seen.head); err != nil {
			return SubagentChild{}, err
		}
	}
	switch c.State {
	case ChildDone:
		c.Text = c.Stop
	case ChildFailed:
		c.Err = errors.New(c.Stop)
		if d.Seen.ended && d.Seen.status == journal.ToolError {
			c.Err = errors.New(errorText(childErrorPayload(tool, d.Seen.payload)))
		}
	case ChildCanceled, ChildDropped:
		c.Err = errors.New(canceledText(tool))
	case ChildErased, ChildDeleted:
		c.Err = errors.New(goneText(tool))
	case ChildUnreadable:
		c.Err = errors.New(c.Stop)
	}
	return c, nil
}

// SteerSubagentChild offers child, the child of parent's subagent call at
// step, msg for the turn parent started there (ChildTurnID), from the
// parent's reserved-kind sender, keyed by the model step of callStep
// (the control call's own tool step, "{model step}.{call}"): one steer
// per child per model step of the parent. A repeat of the call (a wake
// re-run after a crash) is the first row; another steer of the same
// step with another message is journal.ErrConflict and offers nothing.
// The child records it while that turn is open (a turn not begun yet
// is shown it when it starts); once the turn has ended it is kept as
// evidence: a child starts no follow-up. A child deleted or erased is
// the store's journal.ErrNotFound or journal.ErrErased.
func (p Delegator) SteerSubagentChild(ctx context.Context, parent journal.SessionKey, step, child, callStep string, msg core.Message) error {
	turn, err := ChildTurnID(parent.ID, step)
	if err != nil {
		return err
	}
	model, _, ok := strings.Cut(callStep, ".")
	if !ok || model == "" {
		return fmt.Errorf("steer of child %q: %q is no tool step", child, callStep)
	}
	_, err = Inbox{Store: p.Store}.Steer(ctx, journal.SessionKey{Namespace: parent.Namespace, ID: child}, sessionSender(parent.ID), model, turn, msg)
	return err
}

// CancelSubagentChild offers child, the child of parent's subagent call at
// step, a cancel of the turn parent started there, from the parent's
// reserved-kind sender under the step's cancel key: the row a cancel of
// the parent's turn forwards (forwardCancel), so the child holds one
// cancel however often it is asked. A child deleted or erased is the
// store's journal.ErrNotFound or journal.ErrErased.
func (p Delegator) CancelSubagentChild(ctx context.Context, parent journal.SessionKey, step, child string) error {
	turn, err := ChildTurnID(parent.ID, step)
	if err != nil {
		return err
	}
	_, err = Inbox{Store: p.Store}.Cancel(ctx, journal.SessionKey{Namespace: parent.Namespace, ID: child}, sessionSender(parent.ID), childCancelKey(step), turn)
	return err
}
