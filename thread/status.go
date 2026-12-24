package thread

import (
	"bytes"
	"context"
	"slices"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// Status is what a session is doing now, as Session.Status read it: a
// value, stale as soon as it is read. It is a read of the session's own
// records and inbox, and of its subagent calls' children that have not
// answered: a turn blocked only through a sync subagent's child that
// awaits approval shows here as OpenTurn with that child's approvals in
// OpenToolApprovals, as Turn.State reads it TurnAwaitingApproval and
// Session.ToolApprovals lists them.
type Status struct {
	// OpenTurn is the id of the turn open now (Session.Turn(OpenTurn));
	// "" when none is.
	OpenTurn string `json:"open_turn,omitempty"`
	// QueueLen is how many turns the session has accepted and not
	// started (Queue's length).
	QueueLen int `json:"queue_len"`
	// OpenToolApprovals is how many approval requests wait for a
	// decision: the session's own open ones and those of its subagent
	// calls' unfinished children (an Async child is counted also after the turn
	// that started it ended). A code delegation's (Session.Delegate) are
	// not counted:
	// finding them takes a List of the store; Session.ToolApprovals lists
	// them.
	OpenToolApprovals int `json:"open_tool_approvals"`
	// Head is the seq of the session's last record: the Seq of its last
	// entry, which Session.Watch's After takes to follow the session from
	// now on. (Turn.Events' After takes a TurnEvent's Seq, another
	// number.)
	Head uint64 `json:"head"`
	// Leaf is the id of the current branch tip: the entry the next
	// record follows (its Parent) and the end of the branch the model is
	// shown; "" for an empty session or after a Branch to the root.
	Leaf string `json:"leaf,omitempty"`
	// DueSince is the session's wake time when it has come on the local
	// clock and no wake holds the session's lease: since then the
	// session has waited for a host to wake it. Zero otherwise.
	DueSince time.Time `json:"due_since,omitzero"`
}

// Status reads what the session is doing now, from its own records and
// inbox: its open turn, its queue, its open approval requests and those
// of its subagent calls' unfinished children, its head, its branch tip and
// whether it waits for a wake. A session whose subagent calls have all
// answered (or that has none) costs one Stat and one inbox read through
// the Storage's cache; each child of a subagent call not answered adds one
// Stat (and its view, cached).
// A failed read returns its error (ErrNotFound for a session deleted,
// ErrErased, ErrClosed, ctx's error, ErrDamaged), prefixed "thread:
// status of", and the zero Status.
func (s *Session) Status(ctx context.Context) (Status, error) {
	var (
		out Status
		cc  engine.CallChildren
	)
	st, q, err := s.queued(ctx, "status", func(v *engine.View) {
		if t := v.State.Turn(); t != nil && !t.Ended {
			out.OpenTurn = t.ID
		}
		out.OpenToolApprovals = len(openApprovals(v))
		out.Head = v.Head
		out.Leaf = v.State.Leaf
		cc = engine.CallChildrenOf(v).Open()
	})
	if err != nil {
		return Status{}, err
	}
	kids, err := engine.CallsSeen(ctx, engine.Delegator{Store: s.st.views}, s.key, cc, turnApprovalsIn)
	if err != nil {
		return Status{}, s.readError(ctx, "status", err)
	}
	for _, as := range kids {
		out.OpenToolApprovals += len(as)
	}
	out.QueueLen = len(q)
	if st.Holder == "" && !st.WakeAt.IsZero() && !st.WakeAt.After(s.now()) {
		out.DueSince = st.WakeAt
	}
	return out, nil
}

// queued reads the session for the public read named verb: its Stat, its
// fold at that Stat, on which fn runs as a view's fn does, then its
// inbox; it returns the Stat and the session's queue (engine.QueueOf).
// Its error is read's.
func (s *Session) queued(ctx context.Context, verb string, fn func(*engine.View)) (journal.Stat, []engine.Queued, error) {
	var (
		st   journal.Stat
		q    []engine.Queued
		rows []journal.InboxRow
	)
	err := ctx.Err()
	if err == nil {
		err = s.use()
	}
	if err == nil {
		st, err = s.st.views.Stat(ctx, s.key)
	}
	if err == nil {
		err = s.viewAt(ctx, st, func(v *engine.View) error {
			fn(v)
			q = slices.Clone(v.State.Queued)
			for i := range q {
				q[i].Input = bytes.Clone(q[i].Input)
			}
			return nil
		})
	}
	if err == nil {
		rows, err = s.st.views.Inbox(ctx, s.key, 0)
	}
	if err != nil {
		return journal.Stat{}, nil, s.readError(ctx, verb, err)
	}
	return st, engine.QueueOf(q, rows), nil
}
