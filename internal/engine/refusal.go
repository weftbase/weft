package engine

import (
	"bytes"
	"encoding/json"
	"slices"
	"time"

	"github.com/weftbase/weft/journal"
)

// Refusal names why a person's answer to an approval was kept as
// evidence instead of applied: the one classification the worker's
// judgment (planDecision, decide) and every reader of the records
// (JudgeAnswer) share. Its values are stable lowercase text: the worker
// stores the reason it kept a decision for in the inbox note of the same
// row right after the decision (decide; the reasons from RefusedClosed
// to RefusedEditArgs), and a reader reads it there first
// (refusalNoted). RefusedRepeat and the reasons after RefusedEditArgs
// are a reader's alone, for records with no note.
type Refusal string

// The refusals, in the order JudgeAnswer tells them apart.
const (
	// RefusedClosed: another answer, an expiry or the turn's cancel
	// closed the approval before it.
	RefusedClosed Refusal = "closed"
	// RefusedOtherWait: it binds another wait than the approval's (its
	// wait id or commitment: other arguments).
	RefusedOtherWait Refusal = "other_wait"
	// RefusedMalformed: its content is not in the form its outcome takes
	// (an edit's arguments not a JSON object as EditArgs writes one, a
	// resolve's result not JSON, a deny's reason not as offered), or its
	// outcome is one no answer takes.
	RefusedMalformed Refusal = "malformed"
	// RefusedRepeat: the same signed answer, recorded before (a
	// redelivery), and not because its signature did not verify.
	RefusedRepeat Refusal = "repeat"
	// RefusedUnverifiable: signed with a key the reader does not hold,
	// so whether it verifies cannot be told (a reader's verdict only;
	// the worker held its own keys).
	RefusedUnverifiable Refusal = "unverifiable"
	// RefusedBadSignature: its signature does not verify.
	RefusedBadSignature Refusal = "bad_signature"
	// RefusedOldSignature: signed by a weft before 0.29 (SigAlgScheme1),
	// over a tuple without the call: it must be signed again.
	RefusedOldSignature Refusal = "old_signature"
	// RefusedQuorum: an approve or edit that leaves the call short of
	// signed approvals: the tool needs more approvers now than the approval
	// asked for.
	RefusedQuorum Refusal = "quorum"
	// RefusedQuorumUnverified: an approve that would complete the quorum,
	// but the worker could not verify an approval counted before it: it
	// does not hold that approver's key.
	RefusedQuorumUnverified Refusal = "quorum_unverified"
	// RefusedSignatureRequired: unsigned where only signed answers apply
	// (a session that requires them; an approve, edit or resolve under a
	// quorum above one).
	RefusedSignatureRequired Refusal = "signature_required"
	// RefusedCounted: its approver was counted toward the quorum
	// already.
	RefusedCounted Refusal = "counted"
	// RefusedAlwaysUnderQuorum: an approve asking Always on an approval
	// that needs more than one approver.
	RefusedAlwaysUnderQuorum Refusal = "always_under_quorum"
	// RefusedAlwaysNotAllowed: an approve asking Always of a tool that
	// does not permit it, by the approval or by the worker's own tool.
	RefusedAlwaysNotAllowed Refusal = "always_not_allowed"
	// RefusedExpired: offered at or after the approval's expiry.
	RefusedExpired Refusal = "expired"
	// RefusedNotAfter: offered after its own signed not_after.
	RefusedNotAfter Refusal = "not_after"
	// RefusedEditArgs: the tool the worker runs does not take an edit's
	// arguments.
	RefusedEditArgs Refusal = "edit_args"
	// RefusedErased: its content was erased, so why cannot be told.
	RefusedErased Refusal = "erased"
	// RefusedWorker: the worker wrote evidence of its own beside it (a
	// check that failed while it was judged: a grant store, in sessions
	// written while there was one).
	RefusedWorker Refusal = "worker"
	// RefusedUnknown: the records name no reason.
	RefusedUnknown Refusal = "unknown"
)

// fit is why an answer (head h, content payload, offered at at by
// approver who) cannot apply to the open wait w (waited at waitAt), ""
// when it can, as far as the answer and the fold tell: it binds w (J3),
// its content is in its outcome's form, an unsigned answer is not
// counted under a quorum above one (J14), an approve's approver was not
// counted already (counted) nor asks Always under a quorum, and it came
// in time. The one judgment planDecision applies and RefusalOf reads
// back; the signature, the tool's own check of an edit and the wait's
// being open are judged beside it.
func fit(h journal.DecisionHead, payload []byte, w journal.WaitHead, waitAt time.Time, who string, counted bool, at time.Time) Refusal {
	quorum := w.Approvals()
	switch {
	case h.WaitID != w.WaitID || h.Commitment != w.Commitment:
		return RefusedOtherWait
	case !wellFormed(h.Outcome, payload):
		return RefusedMalformed
	case h.Outcome != OutcomeDeny && !quorumCounts(who, quorum):
		return RefusedSignatureRequired
	case h.Outcome == OutcomeApprove && counted:
		return RefusedCounted
	case h.Outcome == OutcomeApprove && h.Always && quorum > 1:
		return RefusedAlwaysUnderQuorum
	case journal.Expired(waitAt, w.DeadlineMs, at):
		return RefusedExpired
	case !h.NotAfter.IsZero() && at.After(h.NotAfter.Time):
		return RefusedNotAfter
	}
	return ""
}

// wellFormed reports whether payload is in the form an answer of
// outcome takes: an edit's arguments a JSON object as EditArgs writes it, a
// resolve's result JSON, a deny's reason as offered; an approve takes
// any. Any other outcome takes none.
func wellFormed(outcome string, payload []byte) bool {
	switch outcome {
	case OutcomeApprove:
		return true
	case OutcomeEdit:
		args, err := EditArgs(payload)
		return err == nil && bytes.Equal(args, payload)
	case OutcomeResolve, OutcomeResolveError:
		return json.Valid(payload)
	case OutcomeDeny:
		_, ok := denyReason(payload)
		return ok
	}
	return false
}

// JudgeAnswer is how the person's answer recorded as rec fared against
// the approval it names in v's session: applied (it closed the approval
// or was counted toward its quorum), else why it was kept as evidence.
// at is when it was offered (its inbox row's time), zero when unknown (a
// reader of the records alone: the record's own time bounds it from
// above). keys are the reader's approver keys (nil: none). The worker's
// note beside rec says why when there is one; else (records written
// before weft 0.27) the reason is derived: the judgment the worker
// applied (fit), after what the reader alone can tell (a close before
// it, its content erased, its signature). Derived with at unknown, an
// answer recorded past the approval's expiry (or its not_after) and
// refused for no other reason reads expired (not_after). ok is false
// when rec names no approval of the session.
func JudgeAnswer(v *View, rec journal.StoredRecord, at time.Time, keys Keyring) (a ApprovalInfo, applied bool, why Refusal, ok bool) {
	k := journal.SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}
	r, ok := WaitOf(k, v.Records, rec)
	if !ok {
		return ApprovalInfo{}, false, "", false
	}
	a, _ = ApprovalOf(v, r)
	if a.Counted(rec.Seq) {
		return a, true, "", true
	}
	return a, false, RefusalOf(v.Header, v.Records, a, rec, at, keys), true
}

// RefusalOf is why rec, an answer to approval a (as ApprovalOf or
// ApprovalsOf read it from recs, the records of the session hdr heads)
// that did not apply (not a.Counted), was kept as evidence: JudgeAnswer's
// judgment for a reader of the records alone.
func RefusalOf(hdr journal.Header, recs []journal.StoredRecord, a ApprovalInfo, rec journal.StoredRecord, at time.Time, keys Keyring) Refusal {
	if a.ClosedAt != 0 && a.ClosedAt < rec.Seq {
		return RefusedClosed
	}
	var h journal.DecisionHead
	if decodeHead(rec.Head, &h) != nil {
		return RefusedMalformed
	}
	if h.Sig != nil && signedBefore(recs[:min(rec.Seq-1, uint64(len(recs)))], h.Sig.Value) {
		return RefusedRepeat
	}
	if why := refusalNoted(recs, rec, h); why != "" {
		return why
	}
	// Records written before the note, or a decision kept as evidence by
	// an older writer: the reason is derived.
	if rec.Payload.State == journal.PayloadErased {
		return RefusedErased
	}
	k := journal.SessionKey{Namespace: hdr.Namespace, ID: hdr.ID}
	switch {
	case h.Sig != nil && h.Sig.Alg == SigAlgScheme1:
		return RefusedOldSignature
	case h.Sig != nil && keys[h.Sig.KeyID] == nil:
		return RefusedUnverifiable
	case h.Sig != nil:
		sd, ok := SignedOf(k, rec)
		sd.Shown = shownOf(&a.Wait, a.Wait.Head.Approvals())
		if !ok || !VerifyDecision(keys, sd) {
			return RefusedBadSignature
		}
	case RequiresSigned(hdr):
		return RefusedSignatureRequired
	}
	when := at
	if when.IsZero() {
		when = rec.At // the latest it was offered: in time by it, in time
	}
	who := approverOf(h, rec.Actor)
	if why := fit(h, rec.Payload.Inline, a.Wait.Head, a.Wait.At, who, slices.Contains(a.Approved, ApproverID(rec)), when); why != "" {
		return why
	}
	switch {
	case h.Outcome == OutcomeEdit && engineEvidenceBeside(recs, rec):
		return RefusedWorker
	case h.Outcome == OutcomeEdit:
		return RefusedEditArgs
	}
	return RefusedUnknown
}

// refusalNoted is the reason the worker noted for keeping decision rec
// (head h) as evidence: the inbox note of the same row right after it
// (decide writes the two in one append), "" when there is none.
func refusalNoted(recs []journal.StoredRecord, rec journal.StoredRecord, h journal.DecisionHead) Refusal {
	if rec.Seq >= uint64(len(recs)) {
		return ""
	}
	return notedBy(recs[rec.Seq], h) // seq rec.Seq+1
}

// notedBy is the reason next, the record after a decision with head h,
// notes for it, "" when it is not that decision's note.
func notedBy(next journal.StoredRecord, h journal.DecisionHead) Refusal {
	var n journal.NoteHead
	if h.InputID == "" || next.Kind != journal.KindInbox || next.Phase != journal.PhaseNote || decodeHead(next.Head, &n) != nil ||
		n.InputID != h.InputID || n.MessageTurnID != "" {
		return ""
	}
	return Refusal(n.Reason)
}

// unverified reports whether the worker noted that it kept recs[i], a
// signed decision with head h, because it could not verify the signature,
// or one counted before it toward the quorum: it did not hold the key, or
// runs a weft with another scheme. That says
// what this worker knew and is no answer to the decision, which may be
// offered again (Inbox.DecideSigned). Every other reason is final.
func unverified(recs []journal.StoredRecord, i int, h journal.DecisionHead) bool {
	if i+1 >= len(recs) {
		return false
	}
	why := notedBy(recs[i+1], h)
	return why == RefusedBadSignature || why == RefusedOldSignature || why == RefusedQuorumUnverified
}

// signedBefore reports whether a decision of recs carries signature sig
// and answered it for good (unverified).
func signedBefore(recs []journal.StoredRecord, sig string) bool {
	for i, r := range recs {
		var h journal.DecisionHead
		if r.Kind == journal.KindDecision && decodeHead(r.Head, &h) == nil && h.Sig != nil && h.Sig.Value == sig && !unverified(recs, i, h) {
			return true
		}
	}
	return false
}

// engineEvidenceBeside reports whether the record after rec is a
// decision of the same step that no inbox row offered (no input id):
// one the worker wrote beside rec in its append (sessions written while
// a grant store could fail).
func engineEvidenceBeside(recs []journal.StoredRecord, rec journal.StoredRecord) bool {
	if rec.Seq >= uint64(len(recs)) {
		return false
	}
	next := recs[rec.Seq] // seq rec.Seq+1
	if next.Kind != journal.KindDecision || next.Step != rec.Step {
		return false
	}
	var h journal.DecisionHead
	return decodeHead(next.Head, &h) == nil && h.InputID == ""
}
