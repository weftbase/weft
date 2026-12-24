package eval

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// playedApproval is an approval that a decision of the case closed.
type playedApproval struct {
	thread.ToolApproval // as it was asked for, but with how it closed
	decision            decision
}

// approverKeys are the people of one trial: as many as the largest quorum
// needs, with keys nobody else has.
func approverKeys() ([]thread.ApproverKey, *thread.Keyring, error) {
	keys := make([]thread.ApproverKey, core.MaxApprovals)
	for i := range keys {
		keys[i] = thread.ApproverKey{ID: fmt.Sprintf("case-%d", i+1), Secret: []byte(rand.Text())}
	}
	ring, err := thread.NewKeyring(keys...)
	return keys, ring, err
}

// decide waits until the session is at rest and gives the decisions of
// turn n to the approvals it then waits for, subagents' included, again and
// again until it waits for none of them. It returns those the case has no
// decision for.
func (p *played) decide(ctx context.Context, n int, t turn) (waits []thread.ToolApproval, err error) {
	var given []playedApproval
	for {
		if waits, err = atRest(p.w, ctx, p.session); err != nil {
			return nil, err
		}
		for _, a := range given {
			if a.ToolApproval, err = p.st.ToolApproval(a.ID).Info(ctx); err != nil {
				return nil, err
			}
			switch a.State {
			case thread.ToolApprovalApproved, thread.ToolApprovalDenied: // as signed: nobody else has a key
				p.turns[n].approvals = append(p.turns[n].approvals, a)
			case thread.ToolApprovalCanceled: // the agent stopped the subagent that asked
			default:
				return nil, fmt.Errorf("the approval of %s is %s after the case's decision", a.Call.Name, a.State)
			}
		}
		given = nil
		for _, a := range waits {
			if d, ok := t.approvals[a.Call.Name]; ok {
				if err := p.sign(ctx, a, d); err != nil {
					return nil, err
				}
				given = append(given, playedApproval{a, d})
			}
		}
		if len(given) == 0 {
			return waits, nil
		}
	}
}

// sign answers a with d: a denial by one person, an approval by as many as
// the tool needs.
func (p *played) sign(ctx context.Context, a thread.ToolApproval, d decision) error {
	answer, people := core.DenyToolCall(a.Call.ID, d.reason), 1
	if d.approve {
		answer, people = core.ApproveToolCall(a.Call.ID), a.Approvers
	}
	for _, key := range p.keys[:people] {
		signed, err := key.Sign(a, answer)
		if err != nil {
			return err
		}
		if err := p.st.ToolApproval(a.ID).Submit(ctx, signed); err != nil && !errors.Is(err, thread.ErrApprovalClosed) {
			return err
		}
	}
	return nil
}
