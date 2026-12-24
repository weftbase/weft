package engine

import (
	"cmp"
	"errors"
	"slices"
	"strconv"
	"time"

	"github.com/weftbase/weft/journal"
)

// The calls whose outcome is, or was, unknown, as a person reads them: a
// view of the records and of the rows that wait, with no stored field of
// its own.

// UnknownRef names one attempt of a tool call that read `unknown`.
type UnknownRef struct {
	Session journal.SessionKey
	Step    string
	Attempt uint32
}

// unknownIDPrefix starts every id of an unknown call: the codec's version.
const unknownIDPrefix = "u1."

// ID is r's opaque, URL-safe text form (packID). It holds no argument of
// the call.
func (r UnknownRef) ID() string {
	return packID(unknownIDPrefix, r.Session.Namespace, r.Session.ID, r.Step, strconv.FormatUint(uint64(r.Attempt), 10))
}

// ParseUnknownID reads an id UnknownRef.ID wrote; its error is as
// ParseApprovalID's.
func ParseUnknownID(id string) (UnknownRef, error) {
	fs, err := unpackID(id, unknownIDPrefix, 4)
	if err != nil {
		return UnknownRef{}, err
	}
	n, err := strconv.ParseUint(fs[3], 10, 32)
	if err != nil {
		return UnknownRef{}, errors.New("its attempt is not a number")
	}
	r := UnknownRef{Session: journal.SessionKey{Namespace: fs[0], ID: fs[1]}, Step: fs[2], Attempt: uint32(n)}
	if err := checkIDTarget(r.Session, r.Step); err != nil {
		return UnknownRef{}, err
	}
	if r.Attempt == 0 || r.ID() != id {
		return UnknownRef{}, errors.New("it is not in the form an unknown call's ID takes")
	}
	return r, nil
}

// UnknownFailed is the Outcome of a tool that reported anything but
// success.
const UnknownFailed = "failed"

// UnknownAnswer is one answer to a call that read `unknown`.
type UnknownAnswer struct {
	// Outcome is journal.ResolvedDone (a person's, or a tool's success),
	// journal.ResolvedNotDone (a person's) or UnknownFailed (a tool's).
	Outcome string
	By      string // the person; "": the tool itself
	At      time.Time
	Text    string
	Row     uint64 // the inbox row that waits; 0: recorded
}

// UnknownInfo is one call whose current attempt read `unknown`.
type UnknownInfo struct {
	Ref  UnknownRef
	Turn string
	Call Intent
	// Origin names the call in the session this one was copied from; nil:
	// not copied, or it is not known. Copied says which.
	Copied bool
	Origin *UnknownRef
	// TookEffect: an attempt of the call reported success, recorded or
	// waiting.
	TookEffect bool
	// NotDoneAfter is ToolStep.NotDoneAfter.
	NotDoneAfter time.Time
	// Answer is the answer that closed the call, or the one among the
	// waiting rows that the next wake applies; nil: none.
	Answer *UnknownAnswer
	// Conflicts are the tool's answers that do not agree with a person's.
	Conflicts []UnknownAnswer

	seq uint64 // the record that said `unknown`
}

// Refuses is why a person's answer resolved, given at at, cannot apply:
// JudgeResolve, with what waits in the inbox. "": it can.
func (u UnknownInfo) Refuses(resolved string, at time.Time) ResolveRefusal {
	switch a := u.Answer; {
	case a != nil && a.Row != 0 && a.Outcome != journal.ResolvedDone && resolved == journal.ResolvedDone:
		return "" // it goes before the one that waits (planAnswers, planInbox)
	case a != nil:
		return ResolveAnswered
	case resolved != journal.ResolvedNotDone:
		return ""
	case u.Copied:
		return ResolveCopied
	case u.TookEffect:
		return ResolveTookEffect
	case !at.After(u.NotDoneAfter):
		return ResolveTooEarly
	}
	return ""
}

// wasUnknown reports a tool call whose current attempt read `unknown`,
// answered since or not. No subagent's call: the effect is inside the child.
func (t *ToolStep) wasUnknown() (unknown Result, ok bool) {
	unknown, _, ok = t.settle()
	return unknown, ok && unknown.Status == journal.ToolUnknown && t.Current().Child == ""
}

// UnknownCalls lists the calls of v that read `unknown`, or did, in the
// order they came to. rows are the inbox, read before v: read after it, a
// row that a wake consumed in between would be in neither. lease is a
// worker's lease time.
func UnknownCalls(v *View, rows []journal.InboxRow, lease time.Duration) []UnknownInfo {
	var out []UnknownInfo
	for _, ts := range v.State.Steps {
		if u, ok := unknownInfo(v, ts, rows, lease); ok {
			out = append(out, u)
		}
	}
	slices.SortFunc(out, func(a, b UnknownInfo) int { return cmp.Compare(a.seq, b.seq) })
	return out
}

// UnknownCallOf is the call r names, as UnknownCalls lists it. step is
// false when v holds no such call, ok when it does not read `unknown` and
// never did.
func UnknownCallOf(v *View, r UnknownRef, rows []journal.InboxRow, lease time.Duration) (u UnknownInfo, step, ok bool) {
	ts := v.State.Steps[r.Step]
	if ts == nil || v.Header.Namespace != r.Session.Namespace || v.Header.ID != r.Session.ID {
		return UnknownInfo{}, false, false
	}
	u, ok = unknownInfo(v, ts, rows, lease)
	return u, true, ok && u.Ref.Attempt == r.Attempt
}

func unknownInfo(v *View, ts *ToolStep, rows []journal.InboxRow, lease time.Duration) (UnknownInfo, bool) {
	unknown, ok := ts.wasUnknown()
	if !ok {
		return UnknownInfo{}, false
	}
	cur := ts.Current()
	k := journal.SessionKey{Namespace: v.Header.Namespace, ID: v.Header.ID}
	u := UnknownInfo{
		Ref: UnknownRef{Session: k, Step: ts.Step, Attempt: cur.Attempt}, Turn: turnOfModel(v.State, cur.Model), Call: cur,
		Copied: ts.Copied(), NotDoneAfter: ts.NotDoneAfter(lease), seq: unknown.Seq,
		TookEffect: slices.ContainsFunc(ts.Results, func(r Result) bool { return r.Status == journal.ToolOK && r.Resolved == "" }),
	}
	if u.Copied {
		origin := ""
		if v.Header.ForkOf != nil {
			origin = v.Header.ForkOf.Session
		}
		if cur.Head.Origin != nil && cur.Head.Origin.Session != "" {
			origin = cur.Head.Origin.Session
		}
		if origin != "" {
			u.Origin = &UnknownRef{Session: journal.SessionKey{Namespace: k.Namespace, ID: origin}, Step: ts.Step, Attempt: cur.Attempt}
		}
	}
	if r, _ := ts.Settled(); r.Late {
		a := recordedAnswer(v, cur, r)
		u.Answer = &a
	} else {
		a, took := waitingAnswer(v.State, ts, rows, lease)
		u.Answer, u.TookEffect = a, u.TookEffect || took
	}
	for _, r := range ts.Conflicts {
		u.Conflicts = append(u.Conflicts, recordedAnswer(v, cur, r))
	}
	return u, true
}

// recordedAnswer is result r of the call cur as an answer.
func recordedAnswer(v *View, cur Intent, r Result) UnknownAnswer {
	rec := v.Records[r.Seq-1]
	if r.Resolved == "" {
		return toolAnswer(cur, r, rec.At)
	}
	a := UnknownAnswer{Outcome: r.Resolved, At: rec.At}
	a.Text, _ = personWords(r.Payload)
	if rec.Actor != nil {
		a.By = rec.Actor.ID
	}
	return a
}

// toolAnswer is the tool's own late result r of the call cur.
func toolAnswer(cur Intent, r Result, at time.Time) UnknownAnswer {
	a := UnknownAnswer{Outcome: UnknownFailed, At: at, Text: resultPart(cur.Call, cur.Name, r).Content}
	if r.Status == journal.ToolOK {
		a.Outcome = journal.ResolvedDone
	}
	return a
}

// waitingAnswer is the answer among rows that the next wake applies to ts,
// which reads `unknown`; nil: none. It takes them in the worker's order
// (planAnswers) and leaves out a row that can only become a note. took: an
// older attempt's success waits.
func waitingAnswer(s *State, ts *ToolStep, rows []journal.InboxRow, lease time.Duration) (a *UnknownAnswer, took bool) {
	cur, x := ts.Current(), Exec{LeaseTTL: lease}
	for _, r := range rows {
		if r.Kind != RowToolResult || r.Target != ts.Step {
			continue
		}
		act := planAnswer(s, nil, r)
		switch d, before := doneBefore(s, x, act, rows); {
		case act.Kind != ActLateResult:
		case act.Attempt != cur.Attempt:
			took = took || act.Status == journal.ToolOK
		case a != nil:
		case before:
			a = personAnswer(d)
		default:
			t := toolAnswer(cur, Result{Status: act.Status, Payload: act.Payload}, r.At)
			t.Row = r.Seq
			a = &t
		}
	}
	if a != nil {
		return a, took
	}
	if d, ok := waitingDone(s, x, ts.Step, cur.Attempt, rows); ok {
		return personAnswer(d), took
	}
	for _, r := range rows {
		if r.Kind != RowResolve || r.Target != ts.Step {
			continue
		}
		act := planResolve(s, x, r)
		if act.Kind != ActResolve || took && act.Resolved == journal.ResolvedNotDone {
			continue
		}
		return personAnswer(act), took
	}
	return nil, took
}

// personAnswer is the person's answer that act (ActResolve) will record.
func personAnswer(act Action) *UnknownAnswer {
	r := act.Row
	text, _ := personWords(r.Payload)
	return &UnknownAnswer{Outcome: act.Resolved, By: r.From, At: r.At, Text: text, Row: r.Seq}
}

// ResolveOfRow is how the person's answer that waited as inbox row row was
// recorded in recs: applied, or kept as a note with reason. ok is false
// when neither is there.
func ResolveOfRow(recs []journal.StoredRecord, row uint64) (applied bool, reason string, ok bool) {
	id := strconv.FormatUint(row, 10)
	for i := len(recs) - 1; i >= 0; i-- {
		switch r := recs[i]; {
		case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult:
			var h journal.ToolResultHead
			if decodeHead(r.Head, &h) == nil && h.InputID == id {
				return true, "", true
			}
		case r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote:
			var h journal.NoteHead
			if decodeHead(r.Head, &h) == nil && h.InputID == id {
				return false, h.Reason, true
			}
		}
	}
	return false, "", false
}
