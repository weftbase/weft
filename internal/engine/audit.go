package engine

import (
	"fmt"
	"slices"
	"time"

	"github.com/weftbase/weft/journal"
)

// AuditEntry is one row of a session's approval trail (Audit): a call
// that parked (a wait record), a decision over it, a session grant, its
// revocation, or a call a session grant decided (its first intent naming
// the grant).
type AuditEntry struct {
	Seq uint64
	At  time.Time // store clock at commit
	// Kind is the record's kind: journal.KindWait, journal.KindDecision,
	// journal.KindGrant, journal.KindGrantRevoked, or journal.KindTool
	// (journal.KindChild for a child call) for a grant use.
	Kind   string
	Step   string // the call's step id; "" on a grant or a revocation
	Rev    uint32 // the call's rev: 0, or the edit it follows
	WaitID string
	// Source is a wait's park source (journal.Park*, Pending.Source);
	// "": unknown, or not a wait.
	Source string
	// Quorum is a wait's distinct approvals needed (at least 1); 0 on any
	// other row.
	Quorum int
	// Outcome is a decision's outcome, or what a grant use decided
	// (OutcomeApprove, or OutcomeDeny for a deny grant). Via is a
	// decision's, a grant's or a revocation's channel (ViaUser for an
	// inbox decision or a revocation, which record none; ViaGrant on a
	// use). Approver is
	// who made a decision (the signature's key id, else the Actor's id;
	// whether it counts toward a quorum is approverOf's), or a grant's or
	// a revocation's Actor id; "": unknown.
	Outcome  string
	Via      string
	Approver string
	// Signed reports which kind of identity a decision's Approver is
	// (J14): true, its signature's key id (approverOf's "key:"; under a
	// quorum above one only these count); false, its sender's (Actor)
	// id ("from:"). false on any other row.
	Signed bool
	// Grant is the grant id of a grant, a revocation or a grant use; Tool
	// and Deny are that grant's.
	Grant string
	Tool  string
	Deny  bool
	// Applied reports a row that acted: a decision that counted toward
	// the quorum, approved, denied, edited, resolved or expired its call;
	// every grant, revocation and grant use. false: a decision kept as
	// evidence (it bound no open wait, did not verify, came late, or
	// repeated an approver), the chain's evidence of a step that gave no
	// verdict beside the wait (Outcome OutcomeDeclined, OutcomeTimedOut or
	// OutcomePanicked via ViaRule; "approver" on records written before
	// weft 0.27), and a wait.
	Applied bool
}

// Audit returns the approval trail of session id from its records, in
// seq order: each wait, decision, grant and grant_revoked record,
// and each step's first intent whose authz names a session grant (a
// grant use). An authz ref names a record of the session when it names
// id, or when its intent is at or below fork, the seq a fork copied its
// origin up to (0: not a fork): a copied intent names the journal it was
// written in, and the fork holds that record at the same seq. It is
// read-only and pure, like Fold, and needs no fold: a
// decision acted when it is critical (applied on the fold), when an
// intent's authz names it, or when the record after it in its append is
// its step's `denied` result. A head or payload that does not decode is
// ErrDamaged.
func Audit(id string, fork uint64, records []journal.StoredRecord) ([]AuditEntry, error) {
	authz := map[uint64]bool{}
	for _, r := range records {
		if r.Kind != journal.KindTool && r.Kind != journal.KindChild || r.Phase != journal.PhaseIntent {
			continue
		}
		var h journal.ToolIntentHead // a child intent's authz reads the same
		if err := decodeHead(r.Head, &h); err != nil {
			return nil, fmt.Errorf("%w: seq %d %s/%s: %w", ErrDamaged, r.Seq, r.Kind, r.Phase, err)
		}
		for _, ref := range h.Authz {
			if ref.Journal == id || r.Seq <= fork {
				authz[ref.Seq] = true
			}
		}
	}
	grants := map[uint64]AuditEntry{} // grant rows by seq
	used := map[string]bool{}         // grant id + step: a use already listed
	var out []AuditEntry
	for i, r := range records {
		e := AuditEntry{Seq: r.Seq, At: r.At, Kind: r.Kind, Step: r.Step, Rev: r.Rev}
		bad := func(err error) error {
			return fmt.Errorf("%w: seq %d %s/%s: %w", ErrDamaged, r.Seq, r.Kind, r.Phase, err)
		}
		switch r.Kind {
		case journal.KindWait:
			var h journal.WaitHead
			if err := decodeHead(r.Head, &h); err != nil {
				return nil, bad(err)
			}
			e.WaitID, e.Source, e.Quorum = h.WaitID, h.Source, h.Approvals()
		case journal.KindDecision:
			var h journal.DecisionHead
			if err := decodeHead(r.Head, &h); err != nil {
				return nil, bad(err)
			}
			e.WaitID, e.Outcome, e.Via, e.Approver, e.Signed = h.WaitID, h.Outcome, h.Via, decisionWho(h, r.Actor), h.Sig != nil
			if e.Via == "" { // an inbox decision records no channel: the user's, as on a grant
				e.Via = ViaUser
			}
			e.Applied = r.Flags&journal.FlagCritical != 0 || authz[r.Seq] || deniedNext(records, i)
		case journal.KindGrant:
			var h journal.GrantHead
			if err := decodeHead(r.Head, &h); err != nil {
				return nil, bad(err)
			}
			e.Grant, e.Tool, e.Deny, e.Via, e.Approver, e.Applied = r.ID, h.Tool, h.Deny, h.Via, actorID(r.Actor), true
			grants[r.Seq] = e
		case journal.KindGrantRevoked:
			var h journal.GrantRevokedHead
			if err := decodeHead(r.Head, &h); err != nil {
				return nil, bad(err)
			}
			// A revocation records no channel: it came through the inbox,
			// the user's, as a grant records it.
			e.Grant, e.Via, e.Approver, e.Applied = h.Grant, ViaUser, actorID(r.Actor), true
		case journal.KindTool, journal.KindChild:
			if r.Phase != journal.PhaseIntent {
				continue
			}
			var h journal.ToolIntentHead
			if err := decodeHead(r.Head, &h); err != nil {
				return nil, bad(err)
			}
			g, ok := grantRef(grants, id, h.Authz)
			if !ok || used[g.Grant+"\x00"+r.Step] {
				continue
			}
			used[g.Grant+"\x00"+r.Step] = true
			e.Grant, e.Tool, e.Deny, e.Via, e.Applied = g.Grant, g.Tool, g.Deny, ViaGrant, true
			e.Outcome = OutcomeApprove
			if g.Deny {
				e.Outcome = OutcomeDeny
			}
		default:
			continue
		}
		out = append(out, e)
	}
	return out, nil
}

// grantRef returns the grant row an intent's authz names in journal id,
// if any.
func grantRef(grants map[uint64]AuditEntry, id string, authz []journal.Ref) (AuditEntry, bool) {
	for _, ref := range authz {
		if g, ok := grants[ref.Seq]; ok && ref.Journal == id {
			return g, true
		}
	}
	return AuditEntry{}, false
}

// actorID is an Actor's id, "" when unknown.
// decisionWho is a decision's Approver in the audit: its signature's
// key id, else its actor's id.
func decisionWho(h journal.DecisionHead, a *journal.Actor) string {
	if h.Sig != nil {
		return h.Sig.KeyID
	}
	return actorID(a)
}

func actorID(a *journal.Actor) string {
	if a == nil {
		return ""
	}
	return a.ID
}

// deniedNext reports that the record after records[i], in the same
// append (the next seq), is a `denied` result of its step: what an
// applied deny or expiry writes beside the decision.
func deniedNext(records []journal.StoredRecord, i int) bool {
	if i+1 >= len(records) {
		return false
	}
	d, n := records[i], records[i+1]
	if n.Seq != d.Seq+1 || n.Kind != journal.KindTool || n.Phase != journal.PhaseResult || n.Step != d.Step {
		return false
	}
	var h journal.ToolResultHead
	return decodeHead(n.Head, &h) == nil && h.Status == journal.ToolDenied
}

// ViaCancel is the channel of an approval its turn's cancel closed
// (ClosedVia): no decision record names it.
const ViaCancel = "cancel"

// viaToolChanged is the channel of an approval closed because a deploy
// changed or removed the tool of its call (planAdopt): the call is denied.
const viaToolChanged = "tool_changed"

// ApprovalsOf reads every approval of the session h heads from its
// records recs alone, as ApprovalOf reads a closed one, keyed by the seq
// of its wait record. Their Turn is not set.
func ApprovalsOf(h journal.Header, recs []journal.StoredRecord) map[uint64]ApprovalInfo {
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	out := map[uint64]ApprovalInfo{}
	steps := map[string][]int{} // the records of each step with a wait, from its first wait on
	var waits []int
	for i := range recs {
		wait := recs[i].Kind == journal.KindWait
		if wait {
			waits = append(waits, i)
		} else if len(waits) == 0 {
			continue
		}
		if of, ok := steps[recs[i].Step]; ok || wait {
			steps[recs[i].Step] = append(of, i)
		}
	}
	for _, i := range waits {
		var wh journal.WaitHead
		if decodeHead(recs[i].Head, &wh) != nil {
			continue
		}
		of := steps[recs[i].Step]
		past, _ := slices.BinarySearch(of, i+1)
		out[recs[i].Seq] = approvalAt(k, recs, i, of[past:], wh, forkSeq(h))
	}
	return out
}

// ClosedVia is the channel through which approval a, closed, was closed,
// as the record that closed it shows: a decision's own (ViaUser for one
// offered through the inbox, which records none; ViaDeadline for an
// expiry; ViaRule for a tool's approval rule's, "approver" on records
// written before weft 0.27 for the live Approver's); for one the call's
// intent closed, that of the last approval counted; ViaCancel for one
// its turn's cancel closed, viaToolChanged for one a deploy did. "" for an approval still open.
func ClosedVia(recs []journal.StoredRecord, a ApprovalInfo) string {
	if a.ClosedAt == 0 || a.ClosedAt > uint64(len(recs)) {
		return ""
	}
	via := func(seq uint64) string {
		var h journal.DecisionHead
		if r := recs[seq-1]; r.Kind == journal.KindDecision && decodeHead(r.Head, &h) == nil && h.Via != "" {
			return h.Via
		}
		return ViaUser
	}
	r := recs[a.ClosedAt-1]
	switch {
	case r.Kind == journal.KindDecision:
		return via(r.Seq)
	case r.Phase == journal.PhaseIntent && len(a.counted) > 0:
		return via(a.counted[len(a.counted)-1])
	case r.Phase == journal.PhaseResult && a.Outcome == OutcomeDeny:
		return viaToolChanged
	case r.Phase == journal.PhaseResult:
		return ViaCancel
	}
	return ViaUser
}
