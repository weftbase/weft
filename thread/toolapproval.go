package thread

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// ToolApproval is a tool call waiting for a person, or one that did: a
// record, plain data with no verb. Session.ToolApprovals and
// Result.ToolApprovals list the open ones; ToolApprovalHandle.Info reads
// one by its ID, open or closed. A person answers it through the handle
// Storage.ToolApproval(ID) returns, in any process.
//
// It encodes to JSON as a front end or an approver service is sent it:
// an approver that holds an ApproverKey and no Storage signs a decision
// over it (ApproverKey.Sign) from its ID and Call alone.
type ToolApproval struct {
	// ID names the approval: all an outside system needs to carry. It
	// is opaque (parse nothing out of it) but not secret: it decodes to
	// the session's key, the call's step and the commitment over its
	// arguments. It is stable: the same in every read and every process.
	// It is URL- and log-safe ("a1." and base64url) and at most 2,048
	// bytes. It identifies the approval; it does not authorise a
	// decision (who may decide is the application's check, or a
	// signature's). An edit closes the approval and opens a new one, with
	// a new ID.
	ID string `json:"id"`
	// Session is the session whose call waits: for a child's call (a
	// subagent's or a delegation's), the child session. Parent is the
	// session that started that child; zero for a call of a session that
	// is not a child. A parent's lists (Session.ToolApprovals,
	// Result.ToolApprovals) carry its children's approvals this way.
	Session SessionKey `json:"session,omitzero"`
	Parent  SessionKey `json:"parent,omitzero"`
	// Turn is the id of the turn the call belongs to (Session.Turn).
	Turn string `json:"turn,omitempty"`
	// Call is the model's call as it waits: an edit's new approval shows
	// the edited arguments.
	Call core.ToolCallPart `json:"call"`
	// Approvers is how many distinct approvers must approve the call
	// (weft.RequireApprovers; at least 1). Approved lists the approvers
	// counted toward it, in record order: while open, those counted so
	// far; once approved, every one that met the quorum, the approver
	// whose answer closed it last. A signed approval is named by its key
	// id, an unsigned one by its Actor; under a quorum only signed
	// approvals count, one per key. In a fork, an approval copied from
	// the origin is not listed: it counts toward none of the fork's
	// quorums. An edit's new approval lists its editor first. Over one
	// approval's life (ID, State, len(Approved)) only moves forward: a
	// key to deduplicate notifications on.
	Approvers int     `json:"approvers"`
	Approved  []Actor `json:"approved,omitempty"`
	// AllowAlways says that ApproveAlways is possible: the tool permitted
	// it when the call began to wait (weft.AllowAlways). False: a screen
	// shows no "always" button, and ApproveAlways fails with
	// ErrAlwaysNotAllowed. The Worker that applies the answer asks its own
	// tool again: when a deploy removed the option since, it does not take
	// the answer (WaitApplied returns the error) and this becomes false.
	AllowAlways bool `json:"allow_always"`
	// ExpiresAt is when the approval lapses, on the store's clock
	// (ApprovalExpiry): at it the call is denied as expired.
	ExpiresAt time.Time `json:"expires_at"`
	// State is ToolApprovalOpen while the call waits, else how the
	// approval closed.
	State ToolApprovalState `json:"state"`
	// DecidedBy is the approver whose decision closed the approval: the
	// key id of a signed decision, else the Actor of the write; "" while
	// open, and for an approval that expired or whose turn was canceled.
	DecidedBy Actor `json:"decided_by,omitempty"`
}

// ToolApprovalState is where an approval stands. Its values are text,
// stable on the wire.
type ToolApprovalState string

// The approval states.
const (
	// ToolApprovalOpen: the call waits for a decision.
	ToolApprovalOpen ToolApprovalState = "open"
	// ToolApprovalApproved: approved (by the last approver of its
	// quorum); the call runs.
	ToolApprovalApproved ToolApprovalState = "approved"
	// ToolApprovalDenied: denied; the call does not run, the model reads
	// the reason. DecidedBy is "" when no person denied it: a deploy
	// changed or removed the call's tool while it waited.
	ToolApprovalDenied ToolApprovalState = "denied"
	// ToolApprovalEdited: closed by an edit, which opened a new approval
	// over the edited arguments (with its editor counted).
	ToolApprovalEdited ToolApprovalState = "edited"
	// ToolApprovalResolved: a person supplied the call's result
	// (Resolve, ResolveError); the call does not run.
	ToolApprovalResolved ToolApprovalState = "resolved"
	// ToolApprovalExpired: nobody decided before ExpiresAt; the call is
	// denied as expired.
	ToolApprovalExpired ToolApprovalState = "expired"
	// ToolApprovalCanceled: the turn holding the call was canceled, by
	// Turn.Cancel or by a message under BusyInterrupt or BusyRollback. An
	// answer the worker reads with that message no longer counts.
	ToolApprovalCanceled ToolApprovalState = "canceled"
)

// stateOf is the state of an approval engine.ApprovalInfo reports closed
// with outcome ("" open).
func stateOf(outcome string) ToolApprovalState {
	switch outcome {
	case "":
		return ToolApprovalOpen
	case engine.OutcomeApprove:
		return ToolApprovalApproved
	case engine.OutcomeDeny:
		return ToolApprovalDenied
	case engine.OutcomeEdit:
		return ToolApprovalEdited
	case engine.OutcomeResolve, engine.OutcomeResolveError:
		return ToolApprovalResolved
	case engine.OutcomeExpired:
		return ToolApprovalExpired
	}
	return ToolApprovalCanceled
}

// toolApprovalOf is the record of approval a of the session v folds.
func toolApprovalOf(v *engine.View, a engine.ApprovalInfo) ToolApproval {
	out := ToolApproval{ID: a.Ref.ID(), Session: a.Ref.Session, Turn: a.Turn,
		Call:      core.ToolCallPart{ID: a.Wait.Call, Name: a.Wait.Name, Args: bytes.Clone(a.Wait.Args)},
		Approvers: a.Wait.Head.Approvals(), AllowAlways: a.Wait.Head.Always, ExpiresAt: a.ExpiresAt(), State: stateOf(a.Outcome), DecidedBy: Actor(a.DecidedBy)}
	for _, who := range a.Approved {
		out.Approved = append(out.Approved, Actor(who))
	}
	if p := v.Header.ParentSession(); p != "" {
		out.Parent = SessionKey{Namespace: v.Header.Namespace, ID: p}
	}
	return out
}

// openApprovals is the open approvals of the latest turn of the session
// v folds, in record order.
func openApprovals(v *engine.View) []ToolApproval {
	t := v.State.Turn()
	if t == nil {
		return nil
	}
	return turnApprovals(v, t)
}

// turnApprovals is the open approvals of turn t of the session v folds.
func turnApprovals(v *engine.View, t *engine.Turn) []ToolApproval {
	var out []ToolApproval
	k := SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}
	for _, ts := range engine.OpenApprovals(v.State, t) {
		out = append(out, toolApprovalOf(v, engine.OpenApproval(k, v.State, ts)))
	}
	return out
}

// ToolApprovals reads the open approvals of the session and of its
// subagents: first its own, the calls of its latest turn that wait for a
// person, in record order; then its children's, child by child in
// Children's order (subagent calls, sync or Async, then delegations by
// code), each child's as ChildInfo.ToolApprovals lists it, with Session
// the child and Parent this session. Answer any of them through
// Storage.ToolApproval(ID). A child gone (erased, deleted, unreadable)
// lists none, and so does a child whose answer the session's records
// hold (a settled turn has no open approval): it is not read.
//
// On an unchanged session it costs one Stat of the session, one List of
// its children and one Stat per child not answered (the children's
// records through the Storage's cache); a subagent call found with no
// child adds what Children's does. A failed read returns its error (ErrNotFound, ErrErased,
// ErrClosed, ctx's error, ErrDamaged), prefixed "thread: tool approvals
// of", and no approvals.
func (s *Session) ToolApprovals(ctx context.Context) ([]ToolApproval, error) {
	var (
		out []ToolApproval
		cc  engine.CallChildren
	)
	if err := s.read(ctx, "tool approvals", func(v *engine.View) error {
		out, cc = openApprovals(v), engine.CallChildrenOf(v)
		return nil
	}); err != nil {
		return nil, err
	}
	cc = cc.Open()
	for c, err := range s.children(ctx, &cc) {
		if err != nil {
			return nil, s.readError(ctx, "tool approvals", err)
		}
		out = append(out, c.ToolApprovals...)
	}
	return out, nil
}

// ToolApprovalHandle is a reference to one approval by its ID
// (Storage.ToolApproval): it does no I/O when made and caches nothing;
// each verb reads or writes the store. Any process holding a Storage
// over the session's store may answer through it; a Worker serving the
// session applies the answer at its next wake.
//
// Each answer verb (Approve, ApproveAlways, Deny, Edit, Resolve,
// ResolveError, Submit) offers one inbox row and returns once it is
// durable: nil when recorded. Without WaitApplied nil means the answer
// is accepted, not that it won: two people answering at once both get
// nil, the first one the worker reads applies, and the other is kept as
// evidence. An approval whose close is recorded already refuses another
// answer with ErrApprovalClosed (one past its expiry:
// ErrApprovalExpired), and nothing is offered, except a late answer to
// an approval past its expiry, which is kept as evidence.
//
// A retry (the same Actor's same answer again; for Submit, the same
// signed decision) writes nothing new, and returns by one rule,
// whichever way its first try went, with WaitApplied or without: the
// retry of an answer that applied (it closed the approval, or was
// counted toward its quorum) is nil; the retry of an answer that lost
// (another answer closed the approval) is ErrApprovalClosed, every time.
//
// Its errors read `thread: <verb> of approval "<id>": <cause>`. A
// malformed ID wraps ErrBadInput alone (not weft.ErrInvalidDecision); an ID that
// names no approval of the Storage's sessions (another Storage's, a
// session deleted) wraps ErrNotFound. A write through a Storage that no
// Worker runs from is ErrNoWorker, as for Send.
type ToolApprovalHandle struct {
	st *Storage
	id string
}

// ToolApproval returns the handle of the approval id names
// (ToolApproval.ID). It does no I/O: an id that names nothing fails at
// the handle's first verb.
func (st *Storage) ToolApproval(id string) *ToolApprovalHandle {
	return &ToolApprovalHandle{st: st, id: id}
}

// A DecideOption configures one answer of a ToolApprovalHandle or an
// UnknownCallHandle: Actor (who answers; the Storage's Actor when none)
// and WaitApplied.
type DecideOption interface{ applyDecide(*decideConfig) }

type decideConfig struct {
	actor Actor
	wait  bool
}

func (a Actor) applyDecide(c *decideConfig) {
	if a != "" {
		c.actor = a
	}
}

type waitApplied struct{}

func (waitApplied) applyDecide(c *decideConfig) { c.wait = true }

// WaitApplied returns the DecideOption that makes an answer verb wait
// until a Worker has read the answer, and say how it fared: nil when it
// closed the approval or was counted toward its quorum (for Submit, also
// when the same signed decision from another sender did);
// ErrApprovalClosed when another answer was applied first
// (ErrApprovalExpired when the approval expired first); ErrBadSignature
// when the worker did not verify a signed one; ErrSignatureRequired
// when the session requires signed decisions; an error wrapping
// weft.ErrInvalidDecision and ErrBadInput when the answer itself was
// invalid (an edit the tool refused); else ErrNotApplied. These are
// AuditEntry.Refused's, by the one judgment the worker applied. It
// reads the session as Turn.Wait does. The reason is judged from the
// records with this Storage's approver keys (ApproverKeys): for a signed
// answer whose key they do not hold it reads that the reason cannot be
// determined without that key (ErrNotApplied), never a bad signature.
//
// Inside an OnApproval hook, answer without WaitApplied: the hook runs
// in the wake's post-wake work, so under Worker.Wake alone, or under
// Run with Concurrency(1), no other wake can read the answer while the
// hook waits, and WaitApplied blocks until ctx ends.
//
// ctx's end returns ctx's error, and the answer stays recorded for the
// worker to apply: to wait again, give the same verb again with the same
// Actor and WaitApplied (a retry, which writes nothing new). It waits
// for this answer only: to wait for someone else's, follow the turn
// (Turn.Wait) or read the approval (Info). Answer the approvals the
// session reports (Session.ToolApprovals, the turn's
// Result.ToolApprovals), not the core run's (Result.Run.ToolApprovals),
// which carry the calls and no approval ID.
func WaitApplied() DecideOption { return waitApplied{} }

// decideOptions folds opts over the Storage's defaults.
func (st *Storage) decideOptions(opts []DecideOption) (decideConfig, error) {
	c := decideConfig{actor: st.actor}
	if err := each(opts, func(o DecideOption) { o.applyDecide(&c) }); err != nil {
		return c, err
	}
	return c, c.actor.check()
}

// fail is err under the prefix of the handle's verb named verb.
func (h *ToolApprovalHandle) fail(verb string, err error) error {
	if err == nil {
		return nil
	}
	return verbError(`thread: `+verb+` of approval `+strconv.Quote(h.id), nil, err)
}

// ref reads the handle's id: malformed, an error matching ErrBadInput
// (parseApprovalID).
func (h *ToolApprovalHandle) ref() (engine.ApprovalRef, error) { return parseApprovalID(h.id) }

// parseApprovalID reads approval id id (ToolApproval.ID): one that is
// not one is "not an approval ID: <why>", an error matching ErrBadInput
// alone: the id is not a decision, so not weft.ErrInvalidDecision; never
// ErrNotFound.
func parseApprovalID(id string) (engine.ApprovalRef, error) {
	r, err := engine.ParseApprovalID(id)
	if err != nil {
		return engine.ApprovalRef{}, badApprovalID{err}
	}
	return r, nil
}

// badApprovalID is a malformed approval id's error: why, and
// ErrBadInput.
type badApprovalID struct{ err error }

func (e badApprovalID) Error() string   { return "not an approval ID: " + e.err.Error() }
func (e badApprovalID) Unwrap() []error { return []error{e.err, ErrBadInput} }

// invalidDecision is err made to match weft.ErrInvalidDecision and
// ErrBadInput too.
func invalidDecision(err error) error {
	if errors.Is(err, core.ErrInvalidDecision) && errors.Is(err, ErrBadInput) {
		return err
	}
	return invalidDecisionError{err}
}

type invalidDecisionError struct{ err error }

func (e invalidDecisionError) Error() string { return e.err.Error() }

func (e invalidDecisionError) Unwrap() []error {
	return []error{e.err, core.ErrInvalidDecision, ErrBadInput}
}

// errUnknownApproval is the cause of an id that names no approval of a
// session the Storage holds.
var errUnknownApproval = journal.Errorf(journal.ErrNotFound, "no such approval")

// Info reads the approval: open, or how it closed. An id that names no
// approval wraps ErrNotFound; a session erased ErrErased.
func (h *ToolApprovalHandle) Info(ctx context.Context) (ToolApproval, error) {
	r, err := h.ref()
	if err != nil {
		return ToolApproval{}, h.fail("info", err)
	}
	var out ToolApproval
	err = h.view(ctx, r, func(v *engine.View, a engine.ApprovalInfo) error {
		out = toolApprovalOf(v, a)
		return nil
	})
	if err != nil {
		return ToolApproval{}, h.fail("info", err)
	}
	return out, nil
}

// view runs fn on the approval r names, read from its session: an
// approval the session does not hold is errUnknownApproval.
func (h *ToolApprovalHandle) view(ctx context.Context, r engine.ApprovalRef, fn func(*engine.View, engine.ApprovalInfo) error) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := h.st.Session(r.Session)
	if err := s.use(); err != nil {
		return err
	}
	err := s.view(ctx, func(v *engine.View) error {
		a, ok := engine.ApprovalOf(v, r)
		if !ok {
			return errUnknownApproval
		}
		return fn(v, a)
	})
	return ctxOverClosed(ctx, err)
}

// Approve approves the call: it runs once its quorum is met (one
// approval suffices unless the tool needs more: weft.RequireApprovers,
// where only signed approvals count, so an unsigned Approve is
// ErrSignatureRequired; use Submit).
func (h *ToolApprovalHandle) Approve(ctx context.Context, opts ...DecideOption) error {
	return h.fail("approve", h.answer(ctx, engine.OutcomeApprove, "", nil, false, opts))
}

// ApproveAlways approves the call and grants its tool with these exact
// arguments for the session's later calls (a session grant). The tool must
// permit it (weft.AllowAlways, ToolApproval.AllowAlways): else it is
// ErrAlwaysNotAllowed, and the approval stays open for Approve. On an
// approval that needs more than one approver it is ErrAlwaysUnderQuorum:
// the grant could never apply.
func (h *ToolApprovalHandle) ApproveAlways(ctx context.Context, opts ...DecideOption) error {
	return h.fail("approve always", h.answer(ctx, engine.OutcomeApprove, "", nil, true, opts))
}

// Deny refuses the call: it does not run, and the model reads
// "DENIED: <reason>", or "DENIED" when reason is empty. One deny closes an approval whatever its quorum: unsigned
// included, except on a session that requires signed decisions
// (RequireSignedDecisions), where an unsigned Deny is
// ErrSignatureRequired and nothing is offered; there, submit a signed
// deny (ApproverKey.Sign with weft.DenyToolCall, then Submit).
func (h *ToolApprovalHandle) Deny(ctx context.Context, reason string, opts ...DecideOption) error {
	return h.fail("deny", h.answer(ctx, engine.OutcomeDeny, reason, nil, false, opts))
}

// Edit corrects the call's arguments: args must be a JSON object with no
// key twice, else an error wrapping weft.ErrInvalidDecision and
// ErrBadInput, before anything is offered. The tool reads its numbers as
// written (7.50 stays 7.50), but for -0: among whole numbers alone it
// reaches the tool as 0 (docs/journal-format.md section 7). The approval
// closes (ToolApprovalEdited) and a new one opens over args, with the editor counted as its first
// approver: where one approval suffices the call runs on args at once.
func (h *ToolApprovalHandle) Edit(ctx context.Context, args json.RawMessage, opts ...DecideOption) error {
	return h.fail("edit", h.answer(ctx, engine.OutcomeEdit, "", args, false, opts))
}

// Resolve answers the call with result, computed outside the session:
// the tool never runs, and the model reads result as the call's result,
// cut at the tool's weft.MaxResultBytes; the records keep it whole.
func (h *ToolApprovalHandle) Resolve(ctx context.Context, result string, opts ...DecideOption) error {
	return h.fail("resolve", h.answer(ctx, engine.OutcomeResolve, result, nil, false, opts))
}

// ResolveError is Resolve with the result an error: the model reads
// message as the call's failed result.
func (h *ToolApprovalHandle) ResolveError(ctx context.Context, message string, opts ...DecideOption) error {
	return h.fail("resolve error", h.answer(ctx, engine.OutcomeResolveError, message, nil, false, opts))
}

// answer offers the unsigned answer outcome over the handle's approval.
func (h *ToolApprovalHandle) answer(ctx context.Context, outcome, text string, args json.RawMessage, always bool, opts []DecideOption) error {
	c, err := h.st.decideOptions(opts)
	if err != nil {
		return err
	}
	r, err := h.ref()
	if err != nil {
		return err
	}
	d, err := engineDecision(r, core.Outcome(outcome), text, args)
	if err != nil {
		return err
	}
	d.Always = always
	s := h.st.Session(r.Session)
	if err := s.write(); err != nil {
		return err
	}
	from := engine.Verified(string(c.actor))
	var (
		a     engine.ApprovalInfo
		head  uint64
		retry *error
	)
	if err := h.view(ctx, r, func(v *engine.View, ai engine.ApprovalInfo) error {
		a, head = ai, v.Head
		if rec, ok := engine.Answered(v, from, d); ok {
			err := h.retried(s, v, ai, rec, c)
			retry = &err
		}
		return nil
	}); err != nil {
		return err
	}
	if retry != nil {
		return *retry
	}
	if err := closedRefusal(a); err != nil {
		return err
	}
	key, err := decisionKey(d)
	if err != nil {
		return err
	}
	row, err := s.inbox().Decide(ctx, r.Session, from, key, d, engine.SigningKey{})
	if err != nil {
		return inboxError(err)
	}
	return h.after(ctx, s, a, row, head, c)
}

// retried is what an answer returns that the session records already as
// rec (a retry), offering nothing: nil when rec applied (it closed
// approval a or was counted toward its quorum); when another answer
// closed a, ErrApprovalClosed (ErrApprovalExpired for an expiry), every
// time; while a stays open with rec kept as evidence, with WaitApplied
// why the worker kept it, else nil, as the first try returned.
func (h *ToolApprovalHandle) retried(s *Session, v *engine.View, a engine.ApprovalInfo, rec journal.StoredRecord, c decideConfig) error {
	switch {
	case a.Counted(rec.Seq):
		return nil
	case a.Outcome != "":
		return closedError(a)
	case !c.wait:
		return nil
	}
	return h.judge(s, v, rec, time.Time{})
}

// closedRefusal refuses a first answer to approval a once its close is
// recorded: ErrApprovalClosed, except for one that expired, whose late
// answer is still offered as evidence (nil; after reports the expiry).
func closedRefusal(a engine.ApprovalInfo) error {
	if a.Outcome == "" || a.Outcome == engine.OutcomeExpired {
		return nil
	}
	return closedError(a)
}

// closedError is the refusal of an answer to approval a, closed.
func closedError(a engine.ApprovalInfo) error {
	if a.Outcome == engine.OutcomeExpired {
		return ErrApprovalExpired
	}
	why := "it is " + string(stateOf(a.Outcome))
	if a.DecidedBy != "" {
		why += " by " + strconv.Quote(a.DecidedBy)
	}
	return fmt.Errorf("%w: %s", ErrApprovalClosed, why)
}

// inboxError is the inbox's refusal of a decision as this package
// reports it: a wait whose arguments moved on (an edit opened a new
// approval between the read and the offer) is ErrApprovalClosed.
func inboxError(err error) error {
	if errors.Is(err, engine.ErrArgsChanged) {
		return fmt.Errorf("%w: an edit closed it", ErrApprovalClosed)
	}
	return err
}

// after is what an answer offered as row returns: ErrApprovalExpired
// when the row came at or after the approval's expiry on the store's
// clock (the worker records the lapse, which decides it all the same);
// with WaitApplied, how the worker applied it; else nil.
// head is the session's head when the answer was read, before the
// offer: the record row becomes follows it.
func (h *ToolApprovalHandle) after(ctx context.Context, s *Session, a engine.ApprovalInfo, row journal.InboxRow, head uint64, c decideConfig) error {
	if !row.At.Before(a.ExpiresAt()) {
		return ErrApprovalExpired
	}
	if !c.wait {
		return nil
	}
	return h.applied(ctx, s, row, head)
}

// applied waits until a wake has read the decision row and reports how
// it fared (WaitApplied).
func (h *ToolApprovalHandle) applied(ctx context.Context, s *Session, row journal.InboxRow, head uint64) error {
	return s.rowRead(ctx, row.Seq, head, func(v *engine.View, recs []journal.StoredRecord) (bool, error) {
		rec, ok := engine.DecisionOfRow(recs, row.Seq)
		if !ok {
			return false, nil
		}
		return true, h.judge(s, v, rec, row.At)
	}, invalidDecision(errors.New("the worker consumed the decision and recorded none")))
}

// rowRead waits until a wake has read the inbox row row and returns what
// judge says of the record it became, following the session as Turn.Wait
// does; lost, when the row is gone and judge finds no record. judge is
// given the records past head only. The inbox is read after the records
// and the records again after it, so a row a wake consumes between the
// two reads is in the second read's records.
func (s *Session) rowRead(ctx context.Context, row, head uint64, judge func(v *engine.View, recs []journal.StoredRecord) (bool, error), lost error) error {
	var out error
	err := s.st.follow(ctx, []journal.SessionKey{s.key}, false, func(sts []journal.Stat) (bool, error) {
		found := false
		judging := func(v *engine.View) error {
			found, out = judge(v, v.Records[min(head, uint64(len(v.Records))):])
			return nil
		}
		if err := s.viewAt(ctx, sts[0], judging); err != nil || found {
			return found, err
		}
		rows, err := s.st.views.Inbox(ctx, s.key, 0)
		if err != nil {
			return false, err
		}
		if err := s.view(ctx, judging); err != nil || found {
			return found, err
		}
		if !slices.ContainsFunc(rows, func(r journal.InboxRow) bool { return r.Seq == row }) {
			out = lost
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		return ctxOverClosed(ctx, err)
	}
	return out
}

// judge reports how the decision record rec, offered at at (its inbox
// row's time; zero when unknown), fared: nil when it closed its
// approval or was counted toward its quorum, or when the same signed
// decision, offered by another sender, did; else why the worker kept it
// as evidence (engine.JudgeAnswer, refusalError), for a repeat of a signed
// decision why it kept the first.
func (h *ToolApprovalHandle) judge(s *Session, v *engine.View, rec journal.StoredRecord, at time.Time) error {
	a, applied, why, ok := engine.JudgeAnswer(v, rec, at, h.st.decisionKeys())
	switch {
	case !ok:
		return invalidDecision(errors.New("the decision names no approval of the session"))
	case applied:
		return nil
	}
	// The same signed decision from another sender's row: it fared as the
	// first one did, as a Submit after both is told (retried).
	if sd, ok := engine.SignedOf(s.key, rec); ok {
		first, ok := engine.AnsweredSigned(v, sd, h.st.decisionKeys())
		switch {
		case ok && a.Counted(first.Seq):
			return nil
		case ok && first.Seq < rec.Seq:
			return h.retried(s, v, a, first, decideConfig{wait: true})
		}
	}
	return refusalError(a, rec, why)
}

// refusalError is the error an answer rec to approval a returns when it
// was kept as evidence for why (engine.Refusal): the error WaitApplied
// returns and AuditEntry.Refused holds. nil for a repeat of a signed
// decision recorded before (a redelivery). ErrApprovalClosed (another
// answer closed the approval first), ErrApprovalExpired (it came at or
// after the approval's expiry, or after its own signed not_after),
// ErrBadSignature, ErrSignatureRequired, ErrAlwaysUnderQuorum,
// ErrAlwaysNotAllowed; an error
// matching weft.ErrInvalidDecision and ErrBadInput when the answer
// itself is invalid (it binds other arguments, its content is not in
// its outcome's form, the tool does not take an edit's arguments); else
// ErrNotApplied (its approver was counted already, a signed answer
// whose key this Storage's ApproverKeys do not hold, the worker's own
// evidence beside it, its content erased, or a reason the records do
// not name).
func refusalError(a engine.ApprovalInfo, rec journal.StoredRecord, why engine.Refusal) error {
	var dh journal.DecisionHead
	_ = json.Unmarshal(rec.Head, &dh)
	keyID := ""
	if dh.Sig != nil {
		keyID = dh.Sig.KeyID
	}
	switch why {
	case "", engine.RefusedRepeat:
		return nil
	case engine.RefusedClosed:
		return closedError(a)
	case engine.RefusedExpired:
		return ErrApprovalExpired
	case engine.RefusedNotAfter:
		return fmt.Errorf("%w: it came after its own signed not_after", ErrApprovalExpired)
	case engine.RefusedBadSignature:
		return fmt.Errorf("%w: the Worker that took it could not verify it under the approver key %q: submit it again once every Worker has the approver keys and the weft version of the signer", ErrBadSignature, keyID)
	case engine.RefusedOldSignature:
		return errOldSignature
	case engine.RefusedQuorum:
		return fmt.Errorf("%w: the call needs more signed approvals than this approval can give (the tool asks for more approvers now): deny it or cancel the turn", ErrNotApplied)
	case engine.RefusedQuorumUnverified:
		return fmt.Errorf("%w: an approval counted before does not verify under the approver keys of the Worker that took this one: submit it again once every Worker holds the keys of all approvers; if a key was removed, deny it or cancel the turn", ErrNotApplied)
	case engine.RefusedSignatureRequired:
		if q := a.Wait.Head.Approvals(); q > 1 && dh.Outcome != engine.OutcomeDeny {
			return fmt.Errorf("%w: the approval needs %d signed approvals", ErrSignatureRequired, q)
		}
		return fmt.Errorf("%w: the session requires signed decisions", ErrSignatureRequired)
	case engine.RefusedAlwaysUnderQuorum:
		return fmt.Errorf("%w: the approval needs %d approvers", ErrAlwaysUnderQuorum, a.Wait.Head.Approvals())
	case engine.RefusedAlwaysNotAllowed:
		return fmt.Errorf("%w: "+engine.AlwaysNotAllowed, ErrAlwaysNotAllowed, a.Wait.Name)
	case engine.RefusedOtherWait:
		return invalidDecision(errors.New("it binds other arguments than the approval's"))
	case engine.RefusedMalformed:
		return invalidDecision(errors.New("its content is not in the form its outcome takes"))
	case engine.RefusedEditArgs:
		return invalidDecision(fmt.Errorf("the worker refused the edited arguments: the tool %q does not take them (its log says why)", a.Wait.Name))
	case engine.RefusedCounted:
		return fmt.Errorf("%w: the approver %q was counted already", ErrNotApplied, engine.ApproverID(rec))
	case engine.RefusedUnverifiable:
		return fmt.Errorf("%w: the reason cannot be determined without the approver key %q, which this Storage's ApproverKeys do not hold", ErrNotApplied, keyID)
	case engine.RefusedErased:
		return fmt.Errorf("%w: its content was erased, so the reason cannot be determined", ErrNotApplied)
	case engine.RefusedWorker:
		return fmt.Errorf("%w: the worker did not apply it (its log says why)", ErrNotApplied)
	}
	return fmt.Errorf("%w: the worker kept the decision as evidence", ErrNotApplied)
}

// engineDecision is the engine decision with outcome over the wait r
// names: a deny's reason, a resolve's result (an error result's for
// resolve_error) and an edit's arguments, a JSON object. Anything else
// is an error matching weft.ErrInvalidDecision and ErrBadInput.
func engineDecision(r engine.ApprovalRef, outcome core.Outcome, text string, args json.RawMessage) (engine.Decision, error) {
	d := r.DecisionAt(string(outcome))
	switch outcome {
	case core.OutcomeApprove:
	case core.OutcomeDeny:
		d.Reason = text
	case core.OutcomeResolve, core.OutcomeResolveError:
		var v any = text
		if outcome == core.OutcomeResolveError {
			v = struct {
				Error string `json:"error"`
			}{text} // an error result's payload, as a tool's error reads
		}
		b, err := journal.Marshal(v)
		if err != nil {
			return engine.Decision{}, invalidDecision(err)
		}
		d.Result = b
	case core.OutcomeEdit:
		var m map[string]json.RawMessage
		if json.Unmarshal(args, &m) != nil || m == nil {
			return engine.Decision{}, invalidDecision(errors.New("the edited arguments are not a JSON object"))
		}
		if _, err := engine.EditArgs(args); err != nil {
			return engine.Decision{}, invalidDecision(err) // a key twice, invalid UTF-8
		}
		d.Args = slices.Clone(args)
	default:
		return engine.Decision{}, invalidDecision(fmt.Errorf("outcome %q", outcome))
	}
	return d, nil
}

// decisionKey is the inbox key of decision d: a digest of what it
// decides, so the same decision offered again (a retry) is the same row,
// its sender's (the inbox keys rows per sender).
func decisionKey(d engine.Decision) (string, error) {
	b, err := journal.Marshal(d)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(b)
	return "decision:" + hex.EncodeToString(sum[:16]), nil
}
