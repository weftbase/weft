package engine

import (
	"cmp"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// ApprovalRef names one approval wait: the session, the call's step, the
// wait's id, the argument revision it shows and the commitment over
// those arguments. It is everything a signed decision binds of the wait
// (DecisionMAC), so a decision can be built and signed from a ref alone,
// with no read of the session.
type ApprovalRef struct {
	Session    journal.SessionKey
	Step       string
	WaitID     string
	Rev        uint32
	Commitment string
}

// approvalIDPrefix starts every approval id: the codec's version.
const approvalIDPrefix = "a1."

// MaxApprovalIDBytes caps an approval id ParseApprovalID reads.
const MaxApprovalIDBytes = 2048

// RefOf is the ref of wait w of session k.
func RefOf(k journal.SessionKey, w journal.WaitHead) ApprovalRef {
	return ApprovalRef{Session: k, Step: w.Step, WaitID: w.WaitID, Rev: w.Rev, Commitment: w.Commitment}
}

// ID is r's opaque, URL-safe text form (packID) of the fields namespace,
// session id, step, wait id, rev (decimal), commitment. ParseApprovalID
// reads it back.
func (r ApprovalRef) ID() string {
	return packID(approvalIDPrefix, r.Session.Namespace, r.Session.ID, r.Step, r.WaitID, strconv.FormatUint(uint64(r.Rev), 10), r.Commitment)
}

// packID is an opaque, URL-safe id: prefix (the codec's version), then the
// unpadded base64url of fields, each its length as a uvarint and its
// bytes. unpackID reads it back.
func packID(prefix string, fields ...string) string {
	var b []byte
	for _, f := range fields {
		b = binary.AppendUvarint(b, uint64(len(f)))
		b = append(b, f...)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(b)
}

// unpackID reads the n fields of an id packID made under prefix. Its
// error says why id is none, in words a caller understands.
func unpackID(id, prefix string, n int) ([]string, error) {
	if len(id) > MaxApprovalIDBytes {
		return nil, fmt.Errorf("it is %d bytes long, over %d", len(id), MaxApprovalIDBytes)
	}
	body, ok := strings.CutPrefix(id, prefix)
	if !ok {
		return nil, errors.New("it does not start with " + strconv.Quote(prefix))
	}
	b, err := base64.RawURLEncoding.DecodeString(body)
	if err != nil {
		return nil, errors.New("it is not unpadded base64url after " + strconv.Quote(prefix))
	}
	var fs []string
	for len(b) > 0 && len(fs) < n {
		l, k := binary.Uvarint(b)
		if k <= 0 || l > uint64(len(b)-k) {
			return nil, errors.New("it is cut short")
		}
		fs = append(fs, string(b[k:k+int(l)]))
		b = b[k+int(l):]
	}
	if len(fs) != n || len(b) > 0 {
		return nil, fmt.Errorf("it does not hold the %d fields of one", n)
	}
	return fs, nil
}

// checkIDTarget refuses a session key no session can be stored under, and
// a step that is none.
func checkIDTarget(k journal.SessionKey, step string) error {
	if _, err := k.MarshalText(); err != nil {
		return fmt.Errorf("its session key is not valid: %w", err)
	}
	if err := journal.ValidStepID(step); err != nil {
		return fmt.Errorf("its step is not valid: %w", err)
	}
	return nil
}

// ParseApprovalID reads an approval id (ApprovalRef.ID). Anything that
// is not one, byte for byte as ID writes it, naming a session key a
// session can be stored under and a valid step, is an error saying why
// in words a caller understands (it names no error class: the caller
// gives it its own).
func ParseApprovalID(id string) (ApprovalRef, error) {
	fs, err := unpackID(id, approvalIDPrefix, 6)
	if err != nil {
		return ApprovalRef{}, err
	}
	rev, err := strconv.ParseUint(fs[4], 10, 32)
	if err != nil {
		return ApprovalRef{}, errors.New("its revision is not a number")
	}
	r := ApprovalRef{Session: journal.SessionKey{Namespace: fs[0], ID: fs[1]}, Step: fs[2], WaitID: fs[3], Rev: uint32(rev), Commitment: fs[5]}
	if err := checkIDTarget(r.Session, r.Step); err != nil {
		return ApprovalRef{}, err
	}
	if r.WaitID == "" || r.Commitment == "" || r.ID() != id {
		return ApprovalRef{}, errors.New("it is not in the form an approval's ID takes")
	}
	return r, nil
}

// DecisionAt is the Decision with outcome that answers the wait r names.
func (r ApprovalRef) DecisionAt(outcome string) Decision {
	return Decision{Step: r.Step, WaitID: r.WaitID, Rev: r.Rev, Commitment: r.Commitment, Outcome: outcome}
}

// ApprovalCanceled is the outcome ApprovalInfo reports for a wait its
// turn's cancel settled: no decision record names it.
const ApprovalCanceled = string(core.OutcomeCanceled)

// ApprovalInfo is one approval wait as a session's records hold it:
// derived from the wait record, the decisions that name it, and the
// records of its call that follow, with no stored field of its own.
type ApprovalInfo struct {
	Ref  ApprovalRef
	Turn string // the turn whose model step made the call; "": unknown
	// Wait is the wait as recorded: its seq, time, attempt, head and the
	// call (empty once the session is erased).
	Wait Wait
	// Approved are the approvers counted toward the wait's quorum, in
	// record order: a signed decision's key id, else its sender's id.
	Approved []string
	// Outcome is "" while the wait is open; else what closed it:
	// OutcomeApprove, OutcomeDeny, OutcomeEdit, OutcomeResolve,
	// OutcomeResolveError, OutcomeExpired or ApprovalCanceled.
	Outcome string
	// DecidedBy is the approver whose decision closed the wait (as
	// Approved names one); "" for an expiry, a cancel, or one unknown.
	DecidedBy string
	// ClosedAt is the seq of the record that closed the wait; 0 while
	// open.
	ClosedAt uint64
	// counted are the seqs of the decision records counted in Approved.
	counted []uint64
}

// Counted reports whether the decision record at seq closed the wait or
// was counted toward its quorum: the decision applied.
func (a ApprovalInfo) Counted(seq uint64) bool {
	return seq != 0 && (a.ClosedAt == seq || slices.Contains(a.counted, seq))
}

// ExpiresAt is the instant the wait lapses on the store's clock.
func (a ApprovalInfo) ExpiresAt() time.Time {
	return a.Wait.At.Add(time.Duration(a.Wait.Head.DeadlineMs) * time.Millisecond)
}

// ApprovalOf reads the wait r names from v: false when v's session holds
// no wait record with r's step, rev, wait id and commitment (another
// session's id, a tampered one, or one of another life of the key).
// An open wait is the fold's (ToolStep.Open, its counted Approvals); a
// closed one is read from the records after its wait record.
func ApprovalOf(v *View, r ApprovalRef) (ApprovalInfo, bool) {
	if v.Header.Namespace != r.Session.Namespace || v.Header.ID != r.Session.ID {
		return ApprovalInfo{}, false
	}
	i, h, ok := findWait(v.Records, r)
	if !ok {
		return ApprovalInfo{}, false
	}
	rec := v.Records[i]
	if ts := v.State.Steps[r.Step]; ts != nil && ts.Wait != nil && ts.Wait.Seq == rec.Seq && ts.Open() {
		return OpenApproval(r.Session, v.State, ts), true
	}
	a := approvalAt(r.Session, v.Records, i, stepAfter(v.Records, i), h, forkSeq(v.Header))
	a.Turn = turnOfModel(v.State, a.Wait.Model)
	return a, true
}

// forkSeq is the fork point of the session h heads (ForkOf.Seq); 0 for
// a session that is no fork.
func forkSeq(h journal.Header) uint64 {
	if h.ForkOf != nil {
		return h.ForkOf.Seq
	}
	return 0
}

// approvalAt is the approval of the wait record recs[i] of session k,
// whose head is h, read from the records alone (scan) as they stand in
// recs: a prefix of the records is the approval as it stood at the
// prefix's last record. of are the indexes in recs of the wait's step's
// records after it (stepAfter). fork is the session's fork point. Its Turn is
// not set: that is the fold's.
func approvalAt(k journal.SessionKey, recs []journal.StoredRecord, i int, of []int, h journal.WaitHead, fork uint64) ApprovalInfo {
	rec := recs[i]
	a := ApprovalInfo{Ref: RefOf(k, h), Wait: Wait{Seq: rec.Seq, At: rec.At, Attempt: rec.Attempt, Head: h}}
	var p intentPayload
	if decodeHead(rec.Payload.Inline, &p) == nil {
		a.Wait.Model, a.Wait.Call, a.Wait.Name, a.Wait.Args = p.Model, p.Call, p.Name, p.Args
	}
	a.scan(recs, i, of, fork)
	return a
}

// stepAfter is the indexes in recs of the records after recs[i] of its
// step, in order.
func stepAfter(recs []journal.StoredRecord, i int) []int {
	var of []int
	for j := i + 1; j < len(recs); j++ {
		if recs[j].Step == recs[i].Step {
			of = append(of, j)
		}
	}
	return of
}

// ApprovalChange is one change of an approval a wake recorded
// (ApprovalChanges): at Seq it opened (its wait record), an approver was
// counted toward its quorum, or it closed. Approval is the approval as it
// stood at Seq.
type ApprovalChange struct {
	Seq      uint64
	Approval ApprovalInfo
}

// ApprovalChanges lists the approval changes recorded in v's records
// after seq from up to seq to, in record order: each wait record (the
// approval opened; an edit's new approval with its editor counted),
// each decision counted toward a quorum that did not close it, and each
// close (ApprovalInfo.ClosedAt: approved, denied, edited, resolved,
// expired, canceled). An approval both opened and closed in that range
// waited for nobody (a call its approval rule decided, an edit's revision its
// editor's approval met at once) and is not listed. It reads the waits of the steps the records in
// that range touch, each from the records alone, as ApprovalOf reads a
// closed one; nothing past to is read, so a later wake's records do not
// change what it lists.
func ApprovalChanges(v *View, from, to uint64) []ApprovalChange {
	recs := v.Records[:min(to, uint64(len(v.Records)))]
	if from >= uint64(len(recs)) {
		return nil
	}
	touched := map[string]bool{}
	for _, r := range recs[from:] {
		if r.Step != "" {
			touched[r.Step] = true
		}
	}
	var waits []int
	steps := map[string][]int{} // the records of each touched step with a wait, from its first wait on
	for i := range recs {
		step := recs[i].Step
		if recs[i].Kind == journal.KindWait && touched[step] {
			waits = append(waits, i)
			steps[step] = append(steps[step], i)
		} else if len(waits) > 0 && step != "" {
			if of, ok := steps[step]; ok {
				steps[step] = append(of, i)
			}
		}
	}
	k := journal.SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}
	fork := forkSeq(v.Header)
	in := func(seq uint64) bool { return seq > from && seq <= to }
	var out []ApprovalChange
	for _, i := range waits {
		r := recs[i]
		var h journal.WaitHead
		if decodeHead(r.Head, &h) != nil {
			continue
		}
		of := steps[r.Step]
		past, _ := slices.BinarySearch(of, i+1)
		at := func(seq uint64) ApprovalInfo {
			n, _ := slices.BinarySearch(of, int(seq))
			a := approvalAt(k, recs[:seq], i, of[past:n], h, fork)
			a.Turn = turnOfModel(v.State, a.Wait.Model)
			return a
		}
		last := at(uint64(len(recs)))
		if in(r.Seq) && in(last.ClosedAt) {
			continue // opened and closed in the range: nobody was asked
		}
		if in(r.Seq) {
			out = append(out, ApprovalChange{Seq: r.Seq, Approval: at(r.Seq)})
		}
		for _, c := range last.counted {
			if c > r.Seq && c != last.ClosedAt && in(c) {
				out = append(out, ApprovalChange{Seq: c, Approval: at(c)})
			}
		}
		if in(last.ClosedAt) {
			out = append(out, ApprovalChange{Seq: last.ClosedAt, Approval: last})
		}
	}
	slices.SortStableFunc(out, func(a, b ApprovalChange) int { return cmp.Compare(a.Seq, b.Seq) })
	return out
}

// OpenApproval is the open wait of tool step ts of session k, as the
// fold st holds it (ToolStep.Open): its approvals counted so far (a
// fork's copies of its origin's are evidence, and not among them).
func OpenApproval(k journal.SessionKey, st *State, ts *ToolStep) ApprovalInfo {
	a := ApprovalInfo{Ref: RefOf(k, ts.Wait.Head), Wait: *ts.Wait, Turn: turnOfModel(st, ts.Wait.Model)}
	a.approvers(ts.Approvals, ts.evidence)
	return a
}

// findWait is the index and head of the wait record r names in recs.
func findWait(recs []journal.StoredRecord, r ApprovalRef) (int, journal.WaitHead, bool) {
	for i, rec := range recs {
		if rec.Kind != journal.KindWait || rec.Step != r.Step || rec.Rev != r.Rev {
			continue
		}
		var h journal.WaitHead
		if decodeHead(rec.Head, &h) == nil && h.WaitID == r.WaitID && h.Commitment == r.Commitment {
			return i, h, true
		}
	}
	return 0, journal.WaitHead{}, false
}

// WaitOf is the ref of the wait a decision record names (its step and
// its head's wait id), as recs hold it; false when none does.
func WaitOf(k journal.SessionKey, recs []journal.StoredRecord, dec journal.StoredRecord) (ApprovalRef, bool) {
	var dh journal.DecisionHead
	if dec.Kind != journal.KindDecision || decodeHead(dec.Head, &dh) != nil {
		return ApprovalRef{}, false
	}
	for _, rec := range recs {
		if rec.Kind != journal.KindWait || rec.Step != dec.Step {
			continue
		}
		var h journal.WaitHead
		if decodeHead(rec.Head, &h) == nil && h.WaitID == dh.WaitID {
			return RefOf(k, h), true
		}
	}
	return ApprovalRef{}, false
}

// DecisionOfRow is the decision record the inbox row at seq row became
// (its head's input_id), false while no record names it. recs must start
// after the session's head when the row was offered: an inbox numbers
// its rows afresh, so a record copied by a fork or carried by an import
// may name a row of the same seq of another inbox.
func DecisionOfRow(recs []journal.StoredRecord, row uint64) (journal.StoredRecord, bool) {
	id := strconv.FormatUint(row, 10)
	for i := len(recs) - 1; i >= 0; i-- {
		r := recs[i]
		if r.Kind != journal.KindDecision {
			continue
		}
		var h journal.DecisionHead
		if decodeHead(r.Head, &h) == nil && h.InputID == id {
			return r, true
		}
	}
	return journal.StoredRecord{}, false
}

// ApproverID is who decision record r names as its approver: its
// signature's key id, else its sender's id; "" when unknown.
func ApproverID(r journal.StoredRecord) string {
	var h journal.DecisionHead
	if decodeHead(r.Head, &h) != nil {
		return ""
	}
	return decisionWho(h, r.Actor)
}

// turnOfModel is the id of the turn whose model step is model, "" when
// no turn of st holds it.
func turnOfModel(st *State, model string) string {
	if model == "" {
		return ""
	}
	for _, t := range st.Turns {
		for _, m := range t.Models {
			if m.Step == model {
				return t.ID
			}
		}
	}
	return ""
}

// approvers sets Approved (and counted) from as, the approvals of the
// wait in record order: those that count toward its quorum
// (countsToward: past evidence, a fork's fork point, and of an identity
// the quorum counts). The one rule for an open wait (OpenApproval, from
// the fold's approvals) and a closed one (scan, from the records), so
// the two never differ.
func (a *ApprovalInfo) approvers(as []Approval, evidence uint64) {
	a.Approved, a.counted = nil, nil
	for _, ap := range as {
		if countsToward(ap, a.Wait.Head.Approvals(), evidence) {
			a.counted = append(a.counted, ap.Seq)
			a.Approved = append(a.Approved, bareApprover(ap.Approver))
		}
	}
}

// close closes the wait at record seq with outcome, decided by who.
func (a *ApprovalInfo) close(seq uint64, outcome, who string) {
	a.ClosedAt, a.Outcome, a.DecidedBy = seq, outcome, who
}

// bareApprover is an approverOf identity without its kind prefix.
func bareApprover(s string) string {
	if k, ok := strings.CutPrefix(s, approverKey); ok {
		return k
	}
	s, _ = strings.CutPrefix(s, approverFrom)
	return s
}

// scan reads how the wait at recs[i] fared from the records of its step
// that follow it, as the worker wrote them: an applied decision that
// names it (an approval recorded approved, or named by the call's
// intent; a counted approval under a quorum, critical; a deny or an
// expiry beside its `denied` result; an edit, resolve or resolve_error,
// critical), the call's intent at the wait's rev (an edit's own wait,
// approved on the editor's behalf), a result of the attempt it gates
// with no decision (`denied`: the call's tool changed; else a cancel), or a later rev's wait (an edit). An edit
// that opened the wait counts as its editor's approval, and the approval
// that closed it counts as its approver's. fork is the session's fork
// point (0: none): as the fold does (ToolStep.evidence), an approval at
// or below it is the origin's copy and counts toward no quorum closed
// past it, nor toward one still open.
func (a *ApprovalInfo) scan(recs []journal.StoredRecord, i int, of []int, fork uint64) {
	w := recs[i]
	var as []Approval
	if a.Ref.Rev > 0 && i > 0 {
		if p := recs[i-1]; p.Kind == journal.KindDecision && p.Step == w.Step && p.Flags&journal.FlagCritical != 0 {
			var h journal.DecisionHead
			if decodeHead(p.Head, &h) == nil && h.Outcome == OutcomeEdit {
				as = append(as, Approval{Seq: p.Seq, Approver: approverOf(h, p.Actor)})
			}
		}
	}
	authz := map[uint64]bool{}
	for _, j := range of {
		r := recs[j]
		if r.Phase != journal.PhaseIntent || r.Rev != w.Rev || (r.Kind != journal.KindTool && r.Kind != journal.KindChild) {
			continue
		}
		var h journal.ToolIntentHead
		if decodeHead(r.Head, &h) == nil {
			for _, ref := range h.Authz {
				authz[ref.Seq] = true
			}
		}
	}
	byLast := false // closed by the call's intent: decided by the last approver counted
	for _, j := range of {
		if a.ClosedAt != 0 {
			break
		}
		r := recs[j]
		switch {
		case r.Kind == journal.KindDecision:
			var h journal.DecisionHead
			if decodeHead(r.Head, &h) != nil || h.WaitID != a.Ref.WaitID {
				continue
			}
			ap := Approval{Seq: r.Seq, Approver: approverOf(h, r.Actor)}
			who := bareApprover(ap.Approver)
			critical := r.Flags&journal.FlagCritical != 0
			switch h.Outcome {
			case OutcomeApprove:
				switch {
				case r.Phase == journal.PhaseApproved, !critical && authz[r.Seq]:
					as = append(as, ap)
					a.close(r.Seq, OutcomeApprove, who)
				case critical:
					as = append(as, ap)
				}
			case OutcomeDeny:
				if deniedNext(recs, j) {
					a.close(r.Seq, OutcomeDeny, who)
				}
			case OutcomeExpired:
				if deniedNext(recs, j) {
					a.close(r.Seq, OutcomeExpired, "")
				}
			case OutcomeEdit:
				switch {
				case critical:
					a.close(r.Seq, OutcomeEdit, who)
				case deniedNext(recs, j): // a deny grant refused the edited arguments
					a.close(r.Seq, OutcomeDeny, who)
				}
			case OutcomeResolve, OutcomeResolveError:
				if critical {
					a.close(r.Seq, h.Outcome, who)
				}
			}
		case (r.Kind == journal.KindTool || r.Kind == journal.KindChild) && r.Phase == journal.PhaseIntent && r.Rev == w.Rev:
			a.close(r.Seq, OutcomeApprove, "")
			byLast = true
		case (r.Kind == journal.KindTool || r.Kind == journal.KindChild) && r.Phase == journal.PhaseResult && r.Attempt == w.Attempt:
			var h journal.ToolResultHead
			if decodeHead(r.Head, &h) == nil && h.Status == journal.ToolDenied {
				a.close(r.Seq, OutcomeDeny, "") // the tool changed while the call waited (planAdopt)
			} else {
				a.close(r.Seq, ApprovalCanceled, "")
			}
		case r.Kind == journal.KindWait && r.Rev > w.Rev:
			a.close(r.Seq, OutcomeEdit, "")
		}
	}
	evidence := fork
	if a.ClosedAt != 0 && a.ClosedAt <= fork {
		evidence = 0 // closed in the origin, before the fork: as the origin counted it
	}
	a.approvers(as, evidence)
	if n := len(a.Approved); byLast && n > 0 {
		a.DecidedBy = a.Approved[n-1]
	}
}

// OpenApprovals is the open approval waits of turn t of st, in record
// order, as the fold holds them.
func OpenApprovals(st *State, t *Turn) []*ToolStep {
	var out []*ToolStep
	for _, m := range t.Models {
		for _, id := range m.Tools {
			if ts := st.Steps[id]; ts != nil && ts.Open() {
				out = append(out, ts)
			}
		}
	}
	return out
}
