package engine

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"

	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// SigAlgHMAC is the decision signature this engine makes and verifies:
// HMAC-SHA256, under a shared key named by key_id, over scheme 2 of the
// signed tuple, which holds the call as it was shown. `alg` stays an open
// set (J14), and names the scheme too, so a worker that knows scheme 1
// alone takes no scheme 2 signature for one of its own.
const SigAlgHMAC = "hmac-sha256-2"

// SigAlgScheme1 is the signature weft made before 0.29, over a tuple
// without the call. It is not accepted any more: the approver signs again
// (RefusedOldSignature).
const SigAlgScheme1 = "hmac-sha256"

// decisionTuple is the version tag of the signed tuple (J14). v2 added
// the payload hash, v3 always and approved_by, v4 the length-prefixed
// field encoding (a v3 MAC never verifies as v4), v5 the call as shown and
// its quorum (Shown).
const decisionTuple = "weft.decision.v5"

// ErrArgsChanged is a decision refused at the inbox because the wait it
// answers no longer holds the arguments it was shown: the step's current
// wait has another rev or commitment (an edit opened a new rev). Nothing
// is offered. Match with errors.Is.
var ErrArgsChanged = sentinel.New("the call's arguments are not the ones decided")

// ErrSignatureRequired is an unsigned decision refused at the inbox
// (Inbox.Decide with the zero SigningKey) because the session's header
// carries FlagRequireSigned, or because it approves, edits or resolves a
// wait that needs a quorum above one, where only signed approvals count
// (J14): the worker would never apply it. Nothing is offered. Match with
// errors.Is.
var ErrSignatureRequired = sentinel.New("a signed decision is required")

// ErrAlwaysUnderQuorum is an "approve always" refused at the inbox
// because the wait it answers needs a quorum above one: a session
// allow grant never decides a call under a quorum (it is unsigned,
// J14), so the exact-args grant would never apply. Nothing is offered;
// such a row offered past the inbox is evidence. Match with errors.Is.
var ErrAlwaysUnderQuorum = sentinel.New("approve always on a quorum wait")

// ErrAlwaysNotAllowed is an "approve always" refused at the inbox because
// the wait it answers says that its tool permits no standing approval
// (WaitHead.Always; missing on a wait an older weft wrote). Nothing is
// offered; such a row offered past the inbox is evidence. Match with
// errors.Is.
var ErrAlwaysNotAllowed = sentinel.New("approve always on a tool that does not allow it")

// AlwaysNotAllowed is what to do about ErrAlwaysNotAllowed, for a tool's
// name.
const AlwaysNotAllowed = "this approval of %q was opened without weft.AllowAlways, or the tool lost it since: answer with Approve; later approvals take always once the tool is built with weft.AllowAlways"

// FlagRequireSigned is the session header flag (journal.Header.Flags,
// value "true") that makes the session refuse unsigned decisions: on a
// session that carries it, Inbox.Decide refuses an unsigned decision
// (ErrSignatureRequired), and a decision row with no signature offered
// past it is kept as evidence and never applied. No weft changes a header, but
// it is a field in the store: Worker.RequireSigned does not depend on it.
const FlagRequireSigned = "require_signed"

// RequireSigned returns h, for Store.Create, with FlagRequireSigned set;
// h's other flags are kept, its map is not modified.
func RequireSigned(h journal.Header) journal.Header {
	f := maps.Clone(h.Flags)
	if f == nil {
		f = map[string]string{}
	}
	f[FlagRequireSigned] = "true"
	h.Flags = f
	return h
}

// RequiresSigned reports whether a session with header h refuses unsigned
// decisions (FlagRequireSigned).
func RequiresSigned(h journal.Header) bool { return h.Flags[FlagRequireSigned] == "true" }

// SignedDecision is a decision with its signature (J14), as it crosses a
// process boundary: built by SignDecision where the key is, offered by
// Inbox.DecideSigned where none need be, verified by the worker against
// the wait. Every field but Sig is in the signed tuple. Payload is the
// decision row's payload exactly (an edit's canonical arguments, a
// resolve's result, a deny's {"reason"}); it is base64 in JSON, so no
// encoder can alter the signed bytes.
type SignedDecision struct {
	Namespace  string       `json:"namespace,omitempty"`
	Session    string       `json:"session"`
	Step       string       `json:"step"`
	WaitID     string       `json:"wait_id"`
	Rev        uint32       `json:"rev,omitempty"`
	Commitment string       `json:"commitment"`
	Outcome    string       `json:"outcome"`
	NotAfter   journal.Time `json:"not_after,omitzero"`
	// Always is the approval's ApproveAlways (Decision.Always).
	Always bool `json:"always,omitempty"`
	// ApprovedBy is the approval class the decision was offered under
	// (rows offered before weft 0.27; none is set now), the Kind of the
	// decision record's Actor.
	ApprovedBy string       `json:"approved_by,omitempty"`
	Payload    []byte       `json:"payload,omitempty"`
	Sig        *journal.Sig `json:"sig,omitempty"`
	// Shown is the call the signer was shown. It is in the signed tuple and
	// not in the JSON: who verifies fills it with the call it is about to
	// apply the decision to, never with what the decision claims.
	Shown Shown `json:"-"`
}

// head is the decision row head sd is offered as.
func (sd SignedDecision) head() decisionRow {
	return decisionRow{DecisionHead: journal.DecisionHead{WaitID: sd.WaitID, Commitment: sd.Commitment, Outcome: sd.Outcome,
		NotAfter: sd.NotAfter, Sig: sd.Sig, Always: sd.Always}, ApprovedBy: sd.ApprovedBy}
}

// RecordedIn reports whether recs hold a decision record for sd's step
// carrying sd's signature that answers sd for good: it was applied, or
// kept as evidence for another reason than its signature (unverified). An
// unsigned sd is never recorded.
func (sd SignedDecision) RecordedIn(recs []journal.StoredRecord) bool {
	_, _, ok := sd.recordIn(recs)
	return ok
}

// recordIn is the first decision record of recs for sd's step that
// carries sd's signature and answers it for good (RecordedIn). again is the
// seq of the last one before it, or of all when there is none, that a worker
// kept because it could not verify the signature (unverified), 0 without
// one: the row sd is offered as is the one after it, also when that row was
// applied since the caller looked.
func (sd SignedDecision) recordIn(recs []journal.StoredRecord) (rec journal.StoredRecord, again uint64, ok bool) {
	if sd.Sig == nil {
		return journal.StoredRecord{}, 0, false
	}
	for i, r := range recs {
		if r.Kind != journal.KindDecision || r.Step != sd.Step {
			continue
		}
		var h journal.DecisionHead
		if decodeHead(r.Head, &h) == nil && h.Sig != nil && h.Sig.Value == sd.Sig.Value {
			if !unverified(recs, i, h) {
				return r, again, true
			}
			again = r.Seq
		}
	}
	return journal.StoredRecord{}, again, false
}

// recordedFrom reports whether recs hold the decision record of an
// unsigned sd offered by from before (recordFrom).
func (sd SignedDecision) recordedFrom(recs []journal.StoredRecord, from Sender) bool {
	_, ok := sd.recordFrom(recs, from)
	return ok
}

// recordFrom is the first decision record of recs of an unsigned sd
// offered by from before: a decision record for sd's step at sd's rev,
// unsigned, from from under sd's actor class, with sd's wait,
// commitment, outcome, not_after, always and payload (a record keeps an
// empty payload as {}). An unsigned decision has no signature to name
// it, so what it decides and who sent it do: the same sender offering
// the same decision again is a redelivery, whatever its key.
func (sd SignedDecision) recordFrom(recs []journal.StoredRecord, from Sender) (journal.StoredRecord, bool) {
	if sd.Sig != nil {
		return journal.StoredRecord{}, false
	}
	actor := actorOf(from.id, sd.ApprovedBy)
	payload := sd.Payload
	if len(payload) == 0 {
		payload = []byte(`{}`)
	}
	for _, r := range recs {
		if r.Kind != journal.KindDecision || r.Step != sd.Step || r.Rev != sd.Rev || r.Actor == nil || *r.Actor != *actor {
			continue
		}
		var h journal.DecisionHead
		if decodeHead(r.Head, &h) == nil && h.Sig == nil && h.WaitID == sd.WaitID && h.Commitment == sd.Commitment &&
			h.Outcome == sd.Outcome && h.NotAfter.Equal(sd.NotAfter.Time) && h.Always == sd.Always && bytes.Equal(r.Payload.Inline, payload) {
			return r, true
		}
	}
	return journal.StoredRecord{}, false
}

// OwnRecords is v's records past its fork point: the session's own. A
// fork's records up to fork_of.seq are copies of its origin's, evidence
// of what the origin decided (J14), never an answer given to the fork.
func OwnRecords(v *View) []journal.StoredRecord {
	if f := v.Header.ForkOf; f != nil {
		return v.Records[min(f.Seq, uint64(len(v.Records))):]
	}
	return v.Records
}

// Answered is the decision record of v's session (OwnRecords) that
// holds d, unsigned, as offered by from before (recordFrom): the same
// answer from the same sender, applied or kept as evidence. false when
// none does, and for a d that does not build (Decide would refuse it).
func Answered(v *View, from Sender, d Decision) (journal.StoredRecord, bool) {
	sd, err := unsigned(context.Background(), journal.SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}, d)
	if err != nil {
		return journal.StoredRecord{}, false
	}
	return sd.recordFrom(OwnRecords(v), from)
}

// AnsweredSigned is the decision record of v's session (OwnRecords)
// carrying sd's signature: sd offered before and applied, or kept as
// evidence for good (RecordedIn). false when none does. One kept because an
// approval counted before it did not verify where it was judged
// (RefusedQuorumUnverified) counts as answered while it does not verify
// with keys either: offered again it could not decide.
func AnsweredSigned(v *View, sd SignedDecision, keys Keyring) (journal.StoredRecord, bool) {
	rec, again, ok := sd.recordIn(OwnRecords(v))
	if ok || again == 0 {
		return rec, ok
	}
	last := v.Records[again-1]
	var h journal.DecisionHead
	if decodeHead(last.Head, &h) == nil && refusalNoted(v.Records, last, h) == RefusedQuorumUnverified && !completes(v, sd, keys) {
		return last, true
	}
	return journal.StoredRecord{}, false
}

// completes reports whether sd, which verifies with keys, meets the quorum
// of the wait open at its step together with the recorded approvals that
// verify with keys now.
func completes(v *View, sd SignedDecision, keys Keyring) bool {
	ts := v.State.Steps[sd.Step]
	if ts == nil || !ts.Open() {
		return false
	}
	w := ts.Wait
	need := w.Head.Approvals()
	k := journal.SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}
	have := signersOf(ts, k, w.Head.Rev, shownOf(w, need), keys, nil)
	have[sd.Sig.KeyID] = true
	return len(have) >= need
}

// SignedOf is the signed decision decision record rec of session k
// carries, as the worker that recorded it judged it (signedOK): its
// step, rev, wait, commitment, outcome, not_after, always and signature
// from the record (what it was shown is the caller's to fill), its approved_by the class of the record's actor
// (none for ViaUser), its payload the record's (an approve's or a
// reason-less deny's `{}` is none). false for an unsigned record, and
// for one whose payload is erased: it can no longer be verified.
func SignedOf(k journal.SessionKey, rec journal.StoredRecord) (SignedDecision, bool) {
	var h journal.DecisionHead
	if rec.Kind != journal.KindDecision || decodeHead(rec.Head, &h) != nil || h.Sig == nil || rec.Payload.State == journal.PayloadErased {
		return SignedDecision{}, false
	}
	sd := SignedDecision{Namespace: k.Namespace, Session: k.ID, Step: rec.Step, WaitID: h.WaitID, Rev: rec.Rev,
		Commitment: h.Commitment, Outcome: h.Outcome, NotAfter: h.NotAfter, Always: h.Always, Sig: h.Sig,
		Payload: slices.Clone(rec.Payload.Inline)}
	if rec.Actor != nil && rec.Actor.Kind != ViaUser {
		sd.ApprovedBy = rec.Actor.Kind
	}
	if h.Outcome != OutcomeEdit && h.Outcome != OutcomeResolve && h.Outcome != OutcomeResolveError && string(sd.Payload) == "{}" {
		sd.Payload = nil
	}
	return sd, true
}

// SigningKey is the HMAC key a decision is signed with (J14); ID is the
// key_id a worker's DecisionKeys maps to it.
type SigningKey struct {
	ID  string
	Key []byte
}

// Keyring maps key ids to HMAC-SHA256 secrets (J14). A worker verifies
// decisions with its DecisionKeys ring; rotation is a ring that holds the
// old keys and the new, the signer signing with the current one
// (SignDecision) while decisions signed with an older one still
// verify. Removing a key from the ring stops its decisions applying, and
// the approvals it gave to calls that did not run yet (wake.signers).
type Keyring map[string][]byte

// ErrBadKeyring is a Keyring with an empty key id or an empty secret
// (Keyring.Validate). Match with errors.Is.
var ErrBadKeyring = errors.New("bad keyring")

// Validate reports a key id that is empty or a secret that is empty
// (ErrBadKeyring, naming the id). An empty ring is valid: it verifies
// nothing. VerifyDecision checks it, and Worker.Wake
// refuses DecisionKeys that fail it, so a missing secret is a setup
// error, never a decision that quietly does not verify.
func (r Keyring) Validate() error {
	for _, id := range slices.Sorted(maps.Keys(r)) {
		switch {
		case id == "":
			return fmt.Errorf("%w: an empty key id", ErrBadKeyring)
		case len(r[id]) == 0:
			return fmt.Errorf("%w: key %q has an empty secret", ErrBadKeyring, id)
		}
	}
	return nil
}

// SignDecision signs d for session k with sk: the signer's half of a
// decision whose holder of the key is not the process that offers it
// (Inbox.DecideSigned). A step that is not a valid step id, an incomplete key, or
// a d that Decide would refuse (its payload rules, Always on another
// outcome) is ErrInboxInput.
func SignDecision(ctx context.Context, sk SigningKey, k journal.SessionKey, d Decision) (SignedDecision, error) {
	if sk.ID == "" || len(sk.Key) == 0 {
		return SignedDecision{}, fmt.Errorf("%w: no signing key", ErrInboxInput)
	}
	sd, err := unsigned(ctx, k, d)
	if err != nil {
		return SignedDecision{}, err
	}
	sd.Sig = &journal.Sig{Alg: SigAlgHMAC, KeyID: sk.ID, Value: DecisionMAC(sk.Key, sd)}
	return sd, nil
}

// unsigned is d for session k with no signature, after Decide's checks.
func unsigned(ctx context.Context, k journal.SessionKey, d Decision) (SignedDecision, error) {
	if d.Step == "" {
		return SignedDecision{}, fmt.Errorf("%w: decision names no step", ErrInboxInput)
	}
	if err := journal.ValidStepID(d.Step); err != nil {
		return SignedDecision{}, fmt.Errorf("%w: decision step: %w", ErrInboxInput, err)
	}
	if d.Always && d.Outcome != OutcomeApprove {
		return SignedDecision{}, fmt.Errorf("%w: a %q decision cannot grant always", ErrInboxInput, d.Outcome)
	}
	payload, err := decisionPayload(d)
	if err != nil {
		return SignedDecision{}, err
	}
	return SignedDecision{Namespace: k.Namespace, Session: k.ID, Step: d.Step, WaitID: d.WaitID, Rev: d.Rev,
		Commitment: d.Commitment, Outcome: d.Outcome, NotAfter: journal.Time{Time: d.NotAfter},
		Always: d.Always, Payload: payload, Shown: d.Shown}, nil
}

// DecisionMAC is the MAC of sd's signed tuple (J14), sd.Sig aside:
// namespace, session, wait id, target step, rev, commitment, outcome,
// not_after, the tagged hash of the payload (journal.ChainHash; "" when
// there is none), always, approved_by and the call as shown (Shown: the
// tool, its arguments, the quorum), under the decisionTuple tag,
// each field written as its decimal byte length, ':', its bytes and ';'
// (J14: length-prefixed, so no two tuples share an input). So an edit's
// arguments, a resolve's result and a deny's reason are signed, the
// decision holds for the call the approver saw and no other, and neither a one-time approval turned into ApproveAlways nor another
// actor class verifies.
func DecisionMAC(key []byte, sd SignedDecision) string {
	na := ""
	if !sd.NotAfter.IsZero() {
		b, _ := sd.NotAfter.MarshalJSON()
		na = string(b)
	}
	ph := ""
	if len(sd.Payload) > 0 {
		ph = journal.ChainHash(sd.Payload)
	}
	always := ""
	if sd.Always {
		always = "always"
	}
	m := hmac.New(sha256.New, key)
	for _, f := range append([]string{decisionTuple, sd.Namespace, sd.Session, sd.WaitID, sd.Step, strconv.FormatUint(uint64(sd.Rev), 10),
		sd.Commitment, sd.Outcome, na, ph, always, sd.ApprovedBy}, sd.Shown.fields()...) {
		// "<len>:<bytes>;": no field can borrow bytes from the next.
		// hash.Hash.Write never fails.
		_, _ = fmt.Fprintf(m, "%d:%s;", len(f), f)
	}
	return hex.EncodeToString(m.Sum(nil))
}

// VerifyDecision checks sd.Sig with the key its key_id names in keys, over
// the call sd.Shown holds. No signature, an unknown alg, an unknown key or a ring that fails
// Keyring.Validate (which Worker.Wake refuses up front) does not verify.
func VerifyDecision(keys Keyring, sd SignedDecision) bool {
	if sd.Sig == nil || sd.Sig.Alg != SigAlgHMAC || keys.Validate() != nil {
		return false
	}
	key, ok := keys[sd.Sig.KeyID]
	if !ok {
		return false
	}
	return hmac.Equal([]byte(sd.Sig.Value), []byte(DecisionMAC(key, sd)))
}
