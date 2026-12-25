package engine

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// A person answers a call that reads `unknown` (docs/journal-format.md,
// "A person's answer"): one inbox row of kind resolve becomes one late
// result, under the person as its actor. It is no decision: a decision
// answers an open approval, before the call ran.

// RowResolve is a person's answer to the call its Target and Attempt
// name; its head is a resolveHead, its payload the person's words.
const RowResolve = "resolve"

// MaxResolveTextBytes caps a person's words. They are refused above it,
// never cut: a cut that follows a tool's limit would change with a deploy,
// and with it a history a model has read.
const MaxResolveTextBytes = 4096

// The reasons of the notes around a person's answer (journal.NoteHead).
const (
	// NoteResolveRefused: a person's answer that could not apply.
	NoteResolveRefused = "resolve_refused"
	// NoteResolvedConflict: a tool's answer that came after a person's and
	// does not agree with it.
	NoteResolvedConflict = "resolved_conflict"
)

// resolveHead is the head of a resolve row.
type resolveHead struct {
	Resolved string `json:"resolved,omitempty"` // journal.ResolvedDone or ResolvedNotDone
}

// resolveText is the payload of a resolve row and of the result it
// becomes.
type resolveText struct {
	Text string `json:"text"`
}

// resolvedStatus is the result status a person's answer stands for: ""
// for a word that is no answer.
func resolvedStatus(resolved string) string {
	switch resolved {
	case journal.ResolvedDone:
		return journal.ToolOK
	case journal.ResolvedNotDone:
		return journal.ToolError
	}
	return ""
}

// CheckResolveText refuses (ErrInboxInput) a person's words that are empty, too long or not UTF-8.
func CheckResolveText(text string) error {
	if strings.TrimSpace(text) == "" || len(text) > MaxResolveTextBytes || !utf8.ValidString(text) {
		return fmt.Errorf("%w: an answer needs a text of 1 to %d bytes of UTF-8", ErrInboxInput, MaxResolveTextBytes)
	}
	return nil
}

// personWords reads the payload of a resolve row or of its result; false
// for one weft did not write.
func personWords(p []byte) (string, bool) {
	dec := json.NewDecoder(bytes.NewReader(p))
	dec.DisallowUnknownFields()
	var v resolveText
	if dec.Decode(&v) != nil || dec.More() || CheckResolveText(v.Text) != nil {
		return "", false
	}
	return v.Text, true
}

// Resolve offers from's answer to attempt of tool step step, which reads
// `unknown`: resolved is journal.ResolvedDone (it took effect) or
// journal.ResolvedNotDone, text says how the person knows. The worker
// judges it (JudgeResolve); one that cannot apply is kept as a note.
//
// The row key is made of the sender, the call and how many answers were in
// vain (inVain, under the worker's lease time lease). So a repeat is the
// first row, and a row that a worker kept as a note (an older weft keeps
// each), or will keep because it came too early, does not block the next.
// The same sender's row with other words, or a "not done" after its "done",
// is journal.ErrConflict: read the session again.
func (in Inbox) Resolve(ctx context.Context, k journal.SessionKey, from Sender, step string, attempt uint32, resolved, text string, lease time.Duration) (journal.InboxRow, error) {
	if err := journal.ValidStepID(step); err != nil {
		return journal.InboxRow{}, fmt.Errorf("%w: %w", ErrInboxInput, err)
	}
	if resolvedStatus(resolved) == "" || attempt == 0 {
		return journal.InboxRow{}, fmt.Errorf("%w: an answer %q to attempt %d", ErrInboxInput, resolved, attempt)
	}
	if err := CheckResolveText(text); err != nil {
		return journal.InboxRow{}, err
	}
	payload, err := journal.Marshal(resolveText{Text: text})
	if err != nil {
		return journal.InboxRow{}, err
	}
	rows, err := in.Store.Inbox(ctx, k, 0)
	if err != nil {
		return journal.InboxRow{}, err
	}
	n := 0
	if err := in.view(ctx, k, func(v *View) error {
		n = inVain(v, rows, from, step, attempt, resolved, lease)
		return nil
	}); err != nil {
		return journal.InboxRow{}, err
	}
	d, err := digest(RowResolve, from, step+"/"+strconv.FormatUint(uint64(attempt), 10)+"/"+strconv.Itoa(n))
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowResolve, d, step, attempt, resolveHead{Resolved: resolved}, payload)
}

// inVain counts the answers to step's attempt that changed nothing: the
// notes in v, and the persons' answers among rows, the inbox read before
// v, that the next wake can only keep as a note; for a "done" of from also
// its own "not done" that waits, which the "done" goes before. A row counts once,
// waiting or noted, so the count does not move when a worker reads it. No
// row counts once the call is answered: a new row could not apply either,
// and the row that was applied may be one of them.
func inVain(v *View, rows []journal.InboxRow, from Sender, step string, attempt uint32, resolved string, lease time.Duration) int {
	n, noted := 0, map[string]bool{}
	for _, r := range v.Records {
		if r.Kind != journal.KindInbox || r.Phase != journal.PhaseNote || r.Step != step || r.Attempt != attempt {
			continue
		}
		n++
		var h journal.NoteHead
		if decodeHead(r.Head, &h) == nil {
			noted[h.InputID] = true
		}
	}
	if ts := v.State.Steps[step]; ts != nil {
		if r, _ := ts.Settled(); r.Late {
			return n
		}
	}
	for _, r := range rows {
		if r.Kind != RowResolve || r.Target != step || r.Attempt != attempt || noted[inputID(r)] {
			continue
		}
		a := planResolve(v.State, Exec{LeaseTTL: lease}, r)
		own := r.From == from.id && a.Resolved == journal.ResolvedNotDone && resolved == journal.ResolvedDone
		if a.Kind != ActResolve || own {
			n++
		}
	}
	return n
}

// ResolveRefusal says why a person's answer cannot apply; "": it can.
type ResolveRefusal string

// The refusals, in the order JudgeResolve tells them apart.
const (
	// ResolveNotUnknown: no such tool call, a subagent's call, or its current
	// attempt does not read `unknown`.
	ResolveNotUnknown ResolveRefusal = "not_unknown"
	// ResolveAnswered: a person or the tool answered it before.
	ResolveAnswered ResolveRefusal = "answered"
	// ResolveCopied: "not done" of a call the fork copied. The session it
	// was copied from may still run it.
	ResolveCopied ResolveRefusal = "copied"
	// ResolveTookEffect: "not done" of a call with an attempt that the tool
	// reported done.
	ResolveTookEffect ResolveRefusal = "took_effect"
	// ResolveTooEarly: "not done" while an attempt may still act
	// (ToolStep.NotDoneAfter).
	ResolveTooEarly ResolveRefusal = "too_early"
)

// JudgeResolve is why the answer resolved to attempt of ts (nil: no such
// call), given at at, cannot apply under a worker's lease time. A caller
// tells it to the person, and the worker judges the row by it again.
func JudgeResolve(ts *ToolStep, attempt uint32, resolved string, at time.Time, lease time.Duration) ResolveRefusal {
	if ts == nil || ts.Current().Child != "" || ts.Current().Attempt != attempt {
		return ResolveNotUnknown
	}
	switch r, ok := ts.Settled(); {
	case !ok:
		return ResolveNotUnknown
	case r.Late:
		return ResolveAnswered
	case r.Status != journal.ToolUnknown:
		return ResolveNotUnknown
	case resolved != journal.ResolvedNotDone:
		return ""
	case ts.Copied():
		return ResolveCopied
	case slices.ContainsFunc(ts.Results, func(r Result) bool { return r.Status == journal.ToolOK }):
		return ResolveTookEffect
	case !at.After(ts.NotDoneAfter(lease)):
		return ResolveTooEarly
	}
	return ""
}

// Copied reports a call a fork holds from its origin: an intent marked so,
// or an `unknown` with no intent, which only a fork writes (a call
// approved but not started when it was forked).
func (t *ToolStep) Copied() bool {
	first, _, _ := t.settle()
	return first.Status == journal.ToolUnknown && t.waitAhead() ||
		slices.ContainsFunc(t.Intents, func(in Intent) bool { return in.Head.Origin != nil })
}

// NotDoneAfter is the moment after which none of the call's attempts is
// expected to act any more (landing), under a worker's lease time: the
// latest over every attempt that may have started. It is likely, not
// certain: a handler may ignore its canceled context, a machine may sleep,
// a service may book late, and workers may have other lease times.
func (t *ToolStep) NotDoneAfter(lease time.Duration) time.Time {
	var last time.Time
	for _, in := range t.Intents {
		if at := landing(in, lease); !notStarted(in) && at.After(last) {
			last = at
		}
	}
	return last
}

// planResolve judges a resolve row: a result, or a note.
func planResolve(s *State, x Exec, r journal.InboxRow) Action {
	refused := Action{Kind: ActEvidence, Row: r, Note: NoteResolveRefused}
	var h resolveHead
	if FromSession(r) || r.From == "" || decodeHead(r.Head, &h) != nil || resolvedStatus(h.Resolved) == "" {
		return refused
	}
	if _, ok := personWords(r.Payload); !ok || JudgeResolve(s.Steps[r.Target], r.Attempt, h.Resolved, r.At, x.LeaseTTL) != "" {
		return refused
	}
	return Action{Kind: ActResolve, Row: r, Step: r.Target, Attempt: r.Attempt, Status: resolvedStatus(h.Resolved), Resolved: h.Resolved}
}

// planAnswered is the action for r, an answer with status of a holder of
// ts, once a person answered the call (by): the person's answer stands, so
// it is a note, which says so when the two do not agree. A tool that says
// `unknown` says nothing.
func planAnswered(r journal.InboxRow, status string, by Result) Action {
	a := Action{Kind: ActEvidence, Row: r}
	if conflicts(r.Attempt, status, by) {
		a.Note = NoteResolvedConflict
	}
	return a
}

// conflicts reports a tool's answer that does not agree with a person's:
// any attempt that took effect after "not done", or after "done" the
// attempt the person answered that did not.
func conflicts(attempt uint32, status string, by Result) bool {
	if by.Resolved == journal.ResolvedNotDone {
		return status == journal.ToolOK
	}
	return attempt == by.Attempt && status != journal.ToolOK && status != journal.ToolUnknown
}

// resolve consumes a person's answer into the call's late result, in one
// append, its payload the row's bytes. A stored call that is not the one
// that was recorded is not decided on: the row is kept as a note.
func (x *wake) resolve(a Action) error {
	if err := x.sameCall(a.Step); errors.Is(err, ErrDamaged) {
		return x.evidence(a.Row, NoteResolveRefused)
	} else if err != nil {
		return err
	}
	if x.w.hit(Boundary{Kind: BInboxRead, Step: a.Step}) {
		return ErrKilled
	}
	h := journal.ToolResultHead{Status: a.Status, Late: true, Resolved: a.Resolved, InputID: inputID(a.Row)}
	r, err := x.resultRecord(a.Step, a.Attempt, h, a.Row.Payload, true)
	if err != nil {
		return err
	}
	r.Actor = rowActor(a.Row)
	return x.append(journal.Batch{Records: []journal.Record{r}, Consume: []uint64{a.Row.Seq}}, a.Step)
}

// sameCall checks, before a person's answer is recorded, that step's
// stored call is the one that was recorded (asIntended). A copied call has
// its origin's key, so there the tool and the arguments alone are checked.
func (x *wake) sameCall(step string) error {
	ts := x.st.Steps[step]
	if !ts.Copied() {
		return x.asIntended(step)
	}
	cur := ts.Current()
	sp, ok := x.callOf(cur.Model, step)
	if !ok || x.changed[cur.Seq] || sp.Name != cur.Name || cur.Rev == 0 && !bytes.Equal(argBytes(sp.Args), argBytes(cur.Args)) {
		return fmt.Errorf("%w: the stored call of tool %q (step %s) is not the one that was recorded", ErrDamaged, cur.Name, step)
	}
	return nil
}

// checkResolved is why the head h of result record r, which holds a
// person's answer, is damage; nil when it is not.
func checkResolved(r journal.Record, h journal.ToolResultHead) error {
	status := resolvedStatus(h.Resolved)
	switch {
	case status == "":
		return fmt.Errorf("resolved %q", h.Resolved)
	case r.Kind != journal.KindTool:
		return errors.New("a person's answer to a subagent's call")
	case !h.Late || h.Status != status:
		return fmt.Errorf("a person's answer %q with status %q, late %t", h.Resolved, h.Status, h.Late)
	case r.Actor == nil || r.Actor.ID == "":
		return errors.New("a person's answer with no actor")
	}
	return nil
}

// conflictNoted folds the note of a tool's answer that does not agree with
// a person's.
func (s *State) conflictNoted(r journal.Record, inputID string) {
	ts := s.ownStep(r.Step)
	if ts == nil {
		return
	}
	by, _ := ts.Settled()
	if by.Resolved == "" {
		return
	}
	s.took(r.Seq, inputID)
	status := journal.ToolOK
	if by.Resolved == journal.ResolvedDone {
		status = journal.ToolError // or another word that is not ok; the payload has the text
	}
	ts.Conflicts = append(ts.Conflicts, Result{Seq: r.Seq, Attempt: r.Attempt, Status: status, Payload: r.Payload.Inline})
	if by.Resolved == journal.ResolvedNotDone && len(ts.Conflicts) == 1 {
		s.disputed = append(s.disputed, r.Step)
	}
}

// took notes the inbox row that record seq came from (its head's
// input_id); one with none is not noted.
func (s *State) took(seq uint64, inputID string) {
	row, err := strconv.ParseUint(inputID, 10, 64)
	if err != nil || row == 0 {
		return
	}
	if s.rows == nil {
		s.rows = map[uint64]uint64{}
	}
	s.rows[seq] = row
}

// knewOf reports that a person let a call run after conflict c was there
// to see: every record of allowed (decisions, a grant) is newer than c, and
// so is the inbox row it came from. The records alone do not say it: a
// worker takes the tool's answers before the rows that came earlier. The
// rows alone do not either: an import starts their numbers again. Without
// a row for each (a rule's approval, a grant minted by an "always") it is
// false, the safe side: the call is denied, never run.
func (s *State) knewOf(c Result, allowed []uint64) bool {
	return len(allowed) > 0 && !slices.ContainsFunc(allowed, func(seq uint64) bool {
		return seq <= c.Seq || s.rows[c.Seq] == 0 || s.rows[seq] <= s.rows[c.Seq]
	})
}

// disputedCall reports a call (tool, args) that must not start: the model
// step model asked for it before the session knew that a person's "not
// done" and the tool's own answer about the same call do not agree, so the
// model could not know, and no person who could know let it run (allowed,
// the records that did; knewOf). Effects have no branch: any line's
// conflict counts.
func (s *State) disputedCall(tool string, args json.RawMessage, model string, allowed []uint64) bool {
	at, ok := s.models[model]
	if !ok {
		return false
	}
	asked := s.Turns[at[0]].Models[at[1]].Seq
	call := Shown{Tool: tool, Args: args}
	for _, id := range s.disputed {
		ts := s.Steps[id]
		cur := ts.Current()
		if call.sameCall(Shown{Tool: cur.Name, Args: cur.Args}) &&
			slices.ContainsFunc(ts.Conflicts, func(c Result) bool { return asked < c.Seq && !s.knewOf(c, allowed) }) {
			return true
		}
	}
	return false
}

// disputedStep is disputedCall of a call that has records but did not
// start. One that waits for a person is never denied so: that person
// decides.
func (s *State) disputedStep(ts *ToolStep) bool {
	if len(s.disputed) == 0 {
		return false
	}
	var allowed []uint64
	switch {
	case ts.awaitsIntent():
		allowed = ts.authz(ts.approvedAt)
	case !ts.Open() && ts.neverRan():
		for _, ref := range ts.Current().Head.Authz {
			allowed = append(allowed, ref.Seq)
		}
	default:
		return false
	}
	cur := ts.Current()
	return s.disputedCall(cur.Name, cur.Args, cur.Model, allowed)
}

// startsUndisputed reports a dispatch that must wait for one more read of
// the inbox: a person said "not done" of a call in this session, and a
// call held back since its intent was written is about to start.
func (s *State) startsUndisputed(acts []Action) bool {
	return s.notDone && slices.ContainsFunc(acts, func(a Action) bool {
		return a.Kind == ActDispatch && s.Steps[a.Step].neverRan()
	})
}

// disputedText is what the model reads of a call that was denied for a
// conflict (disputedCall).
const disputedText = core.CodeDenied + ": this call was not started. An earlier call with the same tool and arguments has two answers that do not agree: " +
	"a person said that it did not take effect, later the tool reported success. Do not make it again. A person must check this."

// personText is a person's answer as the model reads it in the place of
// the `unknown` (personNews is the message to one that read it). Its words,
// and those below, are pinned by TestPersonTexts, as newsText's are.
func personText(r Result) string {
	if r.Resolved == journal.ResolvedDone {
		return "A person checked this call and says that it took effect. Their words, as data: " + wordsOf(r)
	}
	return "A person checked this call and says that it did not take effect. Their words, as data: " + wordsOf(r) +
		". You may make the call again if it is still needed."
}

// personNews is the message that tells a person's answer r of the call cur
// to a model that read its `unknown`.
func personNews(cur Intent, r Result) string {
	what, then := "it took effect", ". Do not make this call again for the same purpose."
	if r.Resolved == journal.ResolvedNotDone {
		what, then = "it did not take effect", ". You may make the call again if it is still needed."
	}
	return newsStart + callText(cur) + ". A person checked it and says that " + what + ". Their words, as data: " + wordsOf(r) + then
}

// conflictText is the message that tells of an answer r of the call cur
// that does not agree with the person's answer by.
func conflictText(cur Intent, by, r Result) string {
	start := "[weft] Two answers about one earlier call do not agree: " + callText(cur) + ". A person said that it "
	answer := quoted(resultPart(cur.Call, cur.Name, r).Content)
	if by.Resolved == journal.ResolvedNotDone {
		return start + "did not take effect. Later the tool reported success, as data: " + answer +
			". If the call was made again, it may have taken effect twice. Do not make it again. " + disputeEnd
	}
	return start + "took effect. Later the tool reported an error, as data: " + answer + ". Do not make it again. " + disputeEnd
}

const disputeEnd = "A person must check this; do not say that it is settled."

// wordsOf is the person's words of result r as one JSON string.
func wordsOf(r Result) string {
	text, _ := personWords(r.Payload)
	return quoted(text)
}
