package thread

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"iter"
	"slices"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// The channels a decision or a grant came through (AuditEntry.Via), and
// the actor kinds of the decision chain's own records
// (Entry.ActorKind). An open set on read.
const (
	// ViaUser is a decision or grant offered through the session (a
	// ToolApprovalHandle verb, Grant).
	ViaUser = engine.ViaUser
	// ViaGrant is a call a session grant decided (an audit use row).
	ViaGrant = engine.ViaGrant
	// ViaRule is a call its tool's approval rule (weft.ApprovalRule)
	// decided, and the evidence of a rule that left it to a person.
	// Records written before weft 0.27 hold "approver" in its place, for
	// the session-wide Approver the rule replaced; both read the same.
	ViaRule = engine.ViaRule
	// ViaDeadline is an approval the session expired
	// (weft.OutcomeExpired).
	ViaDeadline = engine.ViaDeadline
)

// AuditKind is what an AuditEntry records. Its values are text, stable
// on the wire.
type AuditKind string

// The kinds of AuditEntry.
const (
	// AuditRequested: a call started waiting for a person; the approval
	// opened (an edit's new approval included).
	AuditRequested AuditKind = "requested"
	// AuditDecision: an answer to an approval, applied (Applied: it was
	// counted toward the quorum, or decided the call) or kept as evidence
	// (Refused says why); also a tool approval rule's verdict, and its
	// evidence when it gave none (Via ViaRule).
	AuditDecision AuditKind = "decision"
	// AuditClosed: the approval closed (Outcome how, Actor who, Via
	// through what), at the record that closed it: an AuditDecision of
	// the same Seq comes first when an answer closed it.
	AuditClosed AuditKind = "closed"
	// AuditGrant: a session grant was minted.
	AuditGrant AuditKind = "grant"
	// AuditRevoke: a session grant was revoked.
	AuditRevoke AuditKind = "revoke"
	// AuditGrantUse: a call a session grant decided, without waiting.
	AuditGrantUse AuditKind = "grant_use"
)

// ViaCancel is the channel of an approval closed because its turn was
// canceled (AuditEntry.Via of an AuditClosed entry).
const ViaCancel = engine.ViaCancel

// AuditEntry is one entry of a session's approval history
// (Session.ApprovalAudit), rebuilt from its records.
type AuditEntry struct {
	// Seq is the position of the record the entry reads (Entry.Seq); an
	// AuditClosed entry shares it with the AuditDecision that closed the
	// approval, and follows it.
	Seq  uint64
	At   time.Time // the store's clock at the record's commit
	Kind AuditKind
	// ApprovalID is the approval an AuditRequested, AuditDecision or
	// AuditClosed entry is about (ToolApproval.ID); "" for a grant's
	// entries and for a decision that names no approval.
	ApprovalID string
	// Tool is the waiting call's tool, or a grant's; "" once the session
	// is erased (a call's name is in its payload).
	Tool string
	// Outcome is a decision's outcome, how an approval closed
	// (weft.OutcomeApprove, OutcomeDeny, OutcomeEdit, OutcomeResolve,
	// OutcomeResolveError, OutcomeExpired, OutcomeCanceled), or what a
	// grant use decided (OutcomeApprove, or OutcomeDeny for a deny
	// grant). The evidence of a tool's approval rule that gave no verdict
	// holds a value no weft.Outcome constant names: "declined" (the
	// rule asked a person: it answered weft.AskApprover), "timeout" (it did not answer before its
	// context ended), "panic" (it panicked); records written before weft
	// 0.27 may hold the same values from the session-wide Approver, and
	// sessions written while there was a grant store may hold "error"
	// (the store failed).
	Outcome core.Outcome
	// Via is the channel: ViaUser for an answer offered through a
	// ToolApprovalHandle, a Grant or a Revoke, ViaRule for a tool's approval rule's
	// verdict or evidence ("approver" on records written before weft 0.27,
	// for the session-wide Approver), ViaDeadline for an expiry, ViaGrant
	// for a grant use, ViaCancel for an approval its turn's cancel closed,
	// "tool_changed" for one closed (OutcomeDeny) because a deploy changed
	// or removed the call's tool.
	// Sessions written while there was a grant store may hold
	// "grant_store" (the store's evidence).
	Via string
	// Actor is who: a decision's approver (a signed one's key id, else
	// the Actor of the write), the approver whose decision closed an
	// approval (ToolApproval.DecidedBy), or who minted or revoked a
	// grant; "" when unknown, and for an expiry or a cancel.
	Actor Actor
	// Signed reports a decision whose Actor is its signature's key id.
	Signed bool
	// GrantID is the grant of a grant, a revocation or a grant use; Deny
	// is that grant's.
	GrantID string
	Deny    bool
	// Applied reports an entry that acted: a decision counted toward the
	// quorum or deciding its call (an expiry included), every closed,
	// grant, revocation and grant use. false for an approval opened, and
	// for a decision kept as evidence.
	Applied bool
	// Refused is why a person's answer (Via ViaUser) was kept as evidence,
	// the error its WaitApplied returns, by the one judgment the worker
	// applied: ErrApprovalClosed (it came after another answer closed the
	// approval), ErrApprovalExpired (after its expiry, or its own signed
	// not_after), ErrBadSignature (the worker that took it could not
	// verify it; the same decision may be submitted again),
	// ErrSignatureRequired (unsigned on a session that requires signed
	// decisions, or under a quorum), ErrAlwaysUnderQuorum,
	// ErrAlwaysNotAllowed, an error
	// matching weft.ErrInvalidDecision when the answer itself is invalid
	// (it binds another approval's arguments, its content is not in its
	// outcome's form, the tool does not take an edit's arguments), else
	// ErrNotApplied (its approver was counted already, a signed answer
	// whose key the reader's approver keys (ApproverKeys) do not hold, its
	// content erased, or, in sessions written while a grant store could
	// fail, the worker's own evidence beside it). A signed answer whose
	// key the reader does not hold is never ErrBadSignature. nil for any
	// other entry, and for a repeat of a signed decision recorded before.
	Refused error
}

// ApprovalAudit reads the session's approval history from its records,
// in record order: each approval opened, each answer (counted toward a
// quorum, deciding its call, or kept as evidence and why), each close
// with its outcome, approver and channel, and each grant, revocation
// and grant use. A fork's records copied from its origin are the
// origin's history, read as Info reads them: a copied approval counts
// toward none of the fork's quorums. It costs one read of the session
// through the Storage's cache, whatever the number of entries; on an
// erased session, a read of its header and one of its records.
//
// The iterator follows the package's one rule: it ends without an error
// only at the end of the history or when the caller stops; otherwise
// its last element carries the error, prefixed "thread: approval audit
// of": ErrNotFound, ErrClosed, ctx's error (checked before each entry),
// ErrDamaged. An erased session's records remain with their payloads
// erased: the entries they hold are yielded (Tool "", and a signed
// answer's signature can no longer be checked), then ErrErased. Ranging
// again reads again.
func (s *Session) ApprovalAudit(ctx context.Context) iter.Seq2[AuditEntry, error] {
	return func(yield func(AuditEntry, error) bool) {
		var out []AuditEntry
		err := s.read(ctx, "approval audit", func(v *engine.View) error {
			var err error
			out, err = s.audit(v.Header, v.Records)
			return err
		})
		if errors.Is(err, ErrErased) {
			out, err = s.erasedAudit(ctx)
		}
		for _, e := range out {
			if cerr := ctx.Err(); cerr != nil {
				yield(AuditEntry{}, s.readError(ctx, "approval audit", cerr))
				return
			}
			if !yield(e, nil) {
				return
			}
		}
		if err != nil {
			yield(AuditEntry{}, err)
		}
	}
}

// erasedAudit is the history of the session, erased: read from its
// header and the records that remain, then ErrErased.
func (s *Session) erasedAudit(ctx context.Context) ([]AuditEntry, error) {
	hdr, err := journal.ReadHeader(ctx, s.st.views, s.key)
	if err != nil {
		return nil, s.readError(ctx, "approval audit", err)
	}
	recs, err := s.st.views.Remains(ctx, s.key, 0)
	if err != nil {
		return nil, s.readError(ctx, "approval audit", err)
	}
	out, err := s.audit(hdr, recs)
	if err != nil {
		return out, s.readError(ctx, "approval audit", err)
	}
	return out, s.readError(ctx, "approval audit", ErrErased)
}

// audit is the approval history of the session hdr heads from its
// records recs.
func (s *Session) audit(hdr journal.Header, recs []journal.StoredRecord) ([]AuditEntry, error) {
	es, err := engine.Audit(hdr.ID, forkPoint(hdr), recs)
	if err != nil {
		return nil, err
	}
	approvals := engine.ApprovalsOf(hdr, recs)
	byWait := make(map[[2]string]engine.ApprovalInfo, len(approvals)) // step, wait id
	closes := make([]engine.ApprovalInfo, 0, len(approvals))
	for _, a := range approvals {
		if _, dup := byWait[[2]string{a.Ref.Step, a.Ref.WaitID}]; !dup || a.Wait.Seq < byWait[[2]string{a.Ref.Step, a.Ref.WaitID}].Wait.Seq {
			byWait[[2]string{a.Ref.Step, a.Ref.WaitID}] = a // the first, as WaitOf finds it
		}
		if a.ClosedAt != 0 {
			closes = append(closes, a)
		}
	}
	slices.SortFunc(closes, func(a, b engine.ApprovalInfo) int { return cmp.Compare(a.ClosedAt, b.ClosedAt) })
	var out []AuditEntry
	closedTo := func(seq uint64) {
		for len(closes) > 0 && closes[0].ClosedAt <= seq {
			a := closes[0]
			closes = closes[1:]
			out = append(out, AuditEntry{Seq: a.ClosedAt, At: recs[a.ClosedAt-1].At, Kind: AuditClosed, ApprovalID: a.Ref.ID(),
				Tool: a.Wait.Name, Outcome: core.Outcome(a.Outcome), Via: engine.ClosedVia(recs, a), Actor: Actor(a.DecidedBy), Applied: true})
		}
	}
	for _, e := range es {
		closedTo(e.Seq - 1)
		ae := AuditEntry{Seq: e.Seq, At: e.At, Outcome: core.Outcome(e.Outcome), Via: e.Via, Actor: Actor(e.Approver),
			Signed: e.Signed, GrantID: e.Grant, Tool: e.Tool, Deny: e.Deny, Applied: e.Applied}
		switch e.Kind {
		case journal.KindWait:
			a := approvals[e.Seq]
			ae.Kind, ae.ApprovalID, ae.Tool = AuditRequested, a.Ref.ID(), a.Wait.Name
		case journal.KindDecision:
			ae.Kind = AuditDecision
			rec := recs[e.Seq-1]
			var dh journal.DecisionHead
			_ = json.Unmarshal(rec.Head, &dh) // engine.Audit decoded it
			if a, ok := byWait[[2]string{rec.Step, dh.WaitID}]; ok {
				ae.ApprovalID, ae.Tool = a.Ref.ID(), a.Wait.Name
				if !ae.Applied && e.Via == engine.ViaUser {
					ae.Refused = refusalError(a, rec, engine.RefusalOf(hdr, recs, a, rec, time.Time{}, s.st.decisionKeys()))
				}
			}
		case journal.KindGrant:
			ae.Kind = AuditGrant
		case journal.KindGrantRevoked:
			ae.Kind = AuditRevoke
		default:
			ae.Kind = AuditGrantUse
		}
		out = append(out, ae)
		closedTo(e.Seq)
	}
	closedTo(uint64(len(recs)))
	return out, nil
}

// forkPoint is the seq a fork copied its origin up to; 0 for a session
// that is not a fork.
func forkPoint(h journal.Header) uint64 {
	if h.ForkOf == nil {
		return 0
	}
	return h.ForkOf.Seq
}
