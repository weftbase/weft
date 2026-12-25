package thread

import (
	"context"
	"iter"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
)

// ChildInfo is one child session of a session, as Session.Children
// lists it: plain data with a JSON round trip. A child is started by a
// subagent call of the session's model (Subagent) or by code (Delegate), and
// its handle is Storage.Session(Key), as every session's is.
type ChildInfo struct {
	// Key names the child session, in its parent's namespace. A subagent
	// call whose child is not created yet (it waits for a MaxSubagents
	// slot) or never was (the call was refused, canceled, or answered by
	// the parent agent's tool middleware) names the key its child has or
	// would have had: no session is stored under it.
	Key SessionKey `json:"key,omitzero"`
	// Subagent is the name of the subagent whose call started the child; ""
	// for a delegation by code, and for a call of an erased parent (its
	// records hold no call any more).
	Subagent string `json:"subagent,omitempty"`
	// Definition is the definition the child runs, as its header records
	// it; "" while there is no header to read (not created yet, deleted,
	// unreadable by this build).
	Definition string `json:"definition,omitempty"`
	// CallID is the model's call id of a subagent call, joining the child
	// to the model's call; "" for a delegation by code, and for a call of
	// an erased parent. It can repeat across turns with a provider that
	// reuses call ids: Turn is the unique key.
	CallID string `json:"call_id,omitempty"`
	// Turn is the id of the turn the parent started in the child session
	// (Storage.Session(Key).Turn(Turn)): for a delegation, the turn
	// Delegate returns; for a subagent call, the turn whose answer is the
	// call's result. It is the unique key of a child, subagent call and
	// delegation alike. For a subagent call still waiting for a MaxSubagents
	// slot the child does not exist yet: State is TurnQueued while the
	// handle's State, Wait, Steer and Cancel return ErrNotFound. Cancel
	// the parent's turn to settle such a call; an Async subagent call
	// cannot be canceled while it waits (its parent's turn has ended): it
	// starts when a slot frees.
	Turn string `json:"turn,omitempty"`
	// State is how that turn stands: TurnQueued (its child not created
	// yet, or created and its turn not begun), TurnRunning,
	// TurnAwaitingApproval, then TurnAnswered, TurnFailed, TurnCanceled
	// or TurnDropped (its turn canceled before it started), as the child
	// turn's own State reads. A subagent call settled with no child reads its
	// end: TurnAnswered for one the parent agent's tool middleware answered
	// itself, TurnFailed for one refused (a deny grant, a count cap, a
	// middleware's error, its tool no longer served: it settles at the
	// parent's next wake),
	// TurnCanceled for one canceled before its child
	// existed; Result says what. TurnUnknown when Gone is set.
	State TurnState `json:"state"`
	// Gone is set when the child session is gone: ChildGoneErased (erased
	// alone, or with its parent: every child of an erased parent reads
	// erased), ChildGoneNotFound (a subagent call's child deleted before
	// it answered; one deleted after reads its answer, which the parent
	// holds; a code delegation's child deleted is not listed: the
	// parent records no child id for it, the child's lineage alone names
	// the parent, so once deleted nothing names it; an erased one, whose
	// session remains, stays listed as gone),
	// ChildGoneTooNew (this build cannot read it;
	// Result holds why).
	Gone ChildGone `json:"gone,omitempty"`
	// Result is the turn's final text once answered (the JSON it
	// submitted when the child's agent has an Output), the cause once it
	// failed or was canceled, why this build cannot read the child
	// (ChildGoneTooNew); "" otherwise.
	Result string `json:"result,omitempty"`
	// StopReason is why the child turn's last model answer stopped
	// (core.StopEndTurn, core.StopMaxTokens, ...), read from the child's
	// records once the turn ended; "" when it ended with no model answer
	// (canceled before one, or a call settled with no child).
	StopReason core.StopReason `json:"stop_reason,omitempty"`
	// Usage is what the child's turns used so far (its Usage.Turns),
	// settled or not; zero for a child gone.
	Usage core.Usage `json:"usage"`
	// ToolApprovals are the open approvals of the child's turn, in
	// record order, each with Session the child and Parent the parent:
	// the ones the parent's Session.ToolApprovals lists for this child.
	// Answer each through Storage.ToolApproval(ID), in any process: the
	// child's next wake applies it, and the child's answer then reaches
	// the parent.
	ToolApprovals []ToolApproval `json:"tool_approvals,omitempty"`
}

// Children lists the session's child sessions: first the children of
// its model's subagent calls, in the order the session recorded the calls,
// then its delegations by code (Delegate) in child-id order (a
// delegation writes no record in the session that would order it). A
// subagent call is listed once its child is named (the call passed its
// approval): a call that ended at its approval (a rule's or a person's
// deny, an expiry, a cancel while it waited) never named a child and is
// not listed. A fork lists none of its origin's children: the origin
// started them.
// Code delegations are not capped, hence an iterator; it follows the
// iterator rule: it ends with no error at its end or when the caller
// breaks, and every other end yields one last element whose error says
// why (ErrNotFound, ErrClosed, ctx's error, checked before each child).
// An erased session yields its children as its records still name them,
// each erased with it, then ErrErased. Ranging again reads again.
//
// It reads the session through the Storage's cache, one List of the
// sessions whose lineage names it, and per child one Stat and that
// child's view at it; the first subagent call found with no child adds one
// read of the session's inbox. On a warm cache (every view cached and
// unchanged) n children cost n+1 Stats and one List, no record read. A
// view not cached (a new Storage, a session evicted or changed) reads
// the session's header (one List: the store has no other header read),
// all its records and one more Stat, so a cold read of n children is
// 2(n+1) Stats, n+2 Lists and n+1 record reads. It waits for nothing.
// Every error reads "thread: children of "key": …".
func (s *Session) Children(ctx context.Context) iter.Seq2[ChildInfo, error] {
	return func(yield func(ChildInfo, error) bool) {
		for c, err := range s.children(ctx, nil) {
			if err != nil {
				yield(ChildInfo{}, s.readError(ctx, "children", err))
				return
			}
			if !yield(c, nil) {
				return
			}
		}
	}
}

// children is Children with its errors unprefixed: the one read of a
// session's children, Children's and ToolApprovals'. cc, when set, is
// the session's subagent calls from a read of its fold the caller made
// (engine.CallChildrenOf), so the session is not read again.
func (s *Session) children(ctx context.Context, cc *engine.CallChildren) iter.Seq2[ChildInfo, error] {
	return func(yield func(ChildInfo, error) bool) {
		err := ctx.Err()
		if err == nil {
			err = s.use()
		}
		if err != nil {
			yield(ChildInfo{}, err)
			return
		}
		p := engine.Delegator{Store: s.st.views}
		ds := engine.Delegations(ctx, p, s.key, turnApprovalsIn)
		if cc != nil {
			ds = engine.DelegationsFrom(ctx, p, s.key, *cc, turnApprovalsIn)
		}
		for d, err := range ds {
			if err != nil {
				yield(ChildInfo{}, err)
				return
			}
			if !yield(childInfo(s.key, d), nil) {
				return
			}
		}
	}
}

// turnApprovalsIn is the open approvals of turn in the child's view v;
// none when v holds no such turn.
func turnApprovalsIn(v *engine.View, turn string) []ToolApproval {
	if t := findTurn(v.State, turn); t != nil {
		return turnApprovals(v, t)
	}
	return nil
}

// childInfo is delegation d of parent as a ChildInfo, with the open
// approvals of its turn (d.Seen).
func childInfo(parent SessionKey, d engine.Delegation[[]ToolApproval]) ChildInfo {
	state, gone := childState(d.State)
	return ChildInfo{Key: SessionKey{Namespace: parent.Namespace, ID: d.Child}, Subagent: d.Tool, Definition: d.Agent,
		CallID: d.Call, Turn: d.Turn, State: state, Gone: gone, Result: d.Stop, StopReason: d.StopReason, Usage: d.Usage, ToolApprovals: d.Seen}
}

// childState is engine state s as the state of the child's turn, or,
// for a child session that is gone, how it went (State TurnUnknown).
func childState(s engine.ChildState) (TurnState, ChildGone) {
	switch s {
	case engine.ChildAccepted:
		return TurnQueued, ""
	case engine.ChildRunning:
		return TurnRunning, ""
	case engine.ChildParked:
		return TurnAwaitingApproval, ""
	case engine.ChildDone:
		return TurnAnswered, ""
	case engine.ChildFailed:
		return TurnFailed, ""
	case engine.ChildCanceled:
		return TurnCanceled, ""
	case engine.ChildDropped:
		return TurnDropped, ""
	case engine.ChildErased:
		return TurnUnknown, ChildGoneErased
	case engine.ChildDeleted:
		return TurnUnknown, ChildGoneNotFound
	}
	return TurnUnknown, ChildGoneTooNew
}
