package engine

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Child sessions (J12). A call to a Tool marked Child runs as a
// child session: its own journal, lease and inbox. The parent's step
// writes a `child` intent naming the child session id (minted from the
// parent session and step, so a retried intent names the same child),
// then the parent's wake creates the child with its lineage in the header
// and offers it the call's arguments as its input. The child is woken by
// Due like any session; once its first turn has ended it offers its
// answer to the parent's inbox as a tool answer for the step from its own
// reserved-kind sender (sessionSender), the holder the parent's fold reads
// off the intent: a session id is not secret, and no host-verified
// caller can take that sender (ErrReservedSender). The
// parent applies it as the step's `child` result. A parent woken with a
// child intent and no result re-finds its child by the stored id: the
// create and the input offer are both repeat-safe. A cancel of the
// parent's turn is forwarded to its children (cancelChildren). Depth 1
// only: a child session never starts a child of its own.

// Child boundaries: the crash points around the creation of a child.
const (
	BChildBefore = "child.before" // the child intent committed; the child is not created yet
	BChildAfter  = "child.after"  // the child exists and its input is offered
)

// DefaultChildTimeout is how long a parent waits for a child's answer
// (the child intent's deadline_ms), or the child tool's Timeout when that
// is set and smaller. It is within MaxOpenTurnAge. Past it the child step
// ends `unknown`, the parent's turn moves on and a cancel is forwarded to
// the child (expireChild); the child's answer, when it comes, settles the
// step (J10), and the model is told (late.go).
const DefaultChildTimeout = 24 * time.Hour

// childTimeout is the deadline of a call to child tool t
// (DefaultChildTimeout).
func childTimeout(t Tool) time.Duration {
	if t.Timeout > 0 && t.Timeout < DefaultChildTimeout {
		return t.Timeout
	}
	return DefaultChildTimeout
}

// childExpiredPayload is the `unknown` payload of a child step whose
// child did not answer by its deadline.
func childExpiredPayload(d time.Duration) []byte {
	return unknownPayload(fmt.Sprintf("the child session did not answer within %v and was canceled; if it still answers, you will be told", d))
}

// ErrChildDepth is a delegation from a child session: a child session
// cannot start a child of its own (depth 1). Delegator.Delegate from a
// child returns it.
var ErrChildDepth = sentinel.New("a child session cannot start a child session (depth 1)")

// The codes of the model-visible texts a child call reads beside core's
// SUBAGENT_FAILED (core.SubagentFailed): ADR 0022's table, pinned by
// tests (ADR 0014). Package thread exports them.
const (
	// CodeSubagentCanceled marks a child session whose turn was
	// canceled before it finished: a cancel of the child's turn, a
	// cancel of the parent's turn forwarded to it, or the child step's
	// deadline.
	CodeSubagentCanceled = "SUBAGENT_CANCELED"
	// CodeSubagentGone marks a child session erased or deleted before it
	// answered (Erase, Delete of the child alone).
	CodeSubagentGone = "SUBAGENT_GONE"
)

// NoteChild is the reason of the inbox note that keeps a child's answer
// meeting its step settled (planAnswer): the step's child has existed
// and answered, or was erased or deleted, so it is never created again.
const NoteChild = "child"

// canceledText is the error a child step whose child was canceled reads
// (CodeSubagentCanceled): the pinned SUBAGENT_CANCELED line.
func canceledText(name string) string {
	return (&core.ToolError{Code: CodeSubagentCanceled, Message: fmt.Sprintf("agent %q was canceled before it finished", name)}).Error()
}

// goneText is the error a child step whose child was erased or deleted
// before it answered reads (CodeSubagentGone): one line for both, so the
// parent's model reads them the same.
func goneText(name string) string {
	return (&core.ToolError{Code: CodeSubagentGone, Message: fmt.Sprintf("agent %q was erased or deleted before it answered", name)}).Error()
}

// childEnd is the `error` payload a child session answers its parent
// with when the turn the parent started there did not end on the model's
// answer: the end's cause, the number of model steps the turn recorded
// (the step it failed at) and whether it was canceled; or, offered by
// Erase or Delete of the child (kickParent), that the child is gone. The
// parent records it as its model reads it (childErrorPayload).
type childEnd struct {
	Error    string `json:"error"`
	Step     int    `json:"step"`
	Canceled bool   `json:"canceled,omitempty"`
	Gone     bool   `json:"gone,omitempty"`
}

// childErrorPayload is the `error` result payload of child step name
// whose child answered with payload, a childEnd: SUBAGENT_GONE for a
// child erased or deleted, SUBAGENT_CANCELED for a canceled child, else
// core's SUBAGENT_FAILED with the child's step and cause, so a parent
// model reads a failed child as core.Subagent renders it. A payload that
// is no childEnd is kept as it is.
func childErrorPayload(name string, payload []byte) []byte {
	var e childEnd
	if json.Unmarshal(payload, &e) != nil || e.Error == "" {
		return payload
	}
	var text string
	switch {
	case e.Gone:
		text = goneText(name)
	case e.Canceled:
		text = canceledText(name)
	default:
		text = core.SubagentFailed(name, &core.RunError{Step: e.Step, Err: errors.New(e.Error)}).Error()
	}
	b, _ := journal.Marshal(map[string]string{"error": text})
	return b
}

// ChildSessionID mints the id of the child session that step of session
// parent starts: "c" and 32 hex of an HMAC under the parent's salt (J1).
// It is deterministic, so a retried intent names the same child, and
// keyed, so no caller without the salt can derive it and create that
// session first (J2: minted, never derived from the step id alone). It
// is stored in the child intent and read from there; it is computed again
// only to check the stored one (asIntended).
func ChildSessionID(salt []byte, parent, step string) (string, error) {
	if len(salt) == 0 {
		return "", fmt.Errorf("child session id: %w", journal.ErrNoSalt)
	}
	m := hmac.New(sha256.New, salt)
	for _, f := range []string{"child", parent, step} {
		m.Write([]byte(f))
		m.Write([]byte{0})
	}
	return "c" + hex.EncodeToString(m.Sum(nil))[:32], nil
}

// ChildKeyRef mints the key_ref of child session child of a parent whose
// key_ref is parent: the parent's, a slash and the child id. It is the
// child's own, yet no keyring is asked for it: the child's salt always
// derives from the salt of parent (childSalt, saltIn). Destroying the
// parent's key material at erasure so destroys its children's too.
func ChildKeyRef(parent, child string) string { return parent + "/" + child }

// childSalt derives the salt of child session child from its parent's:
// HMAC-SHA256(parent, "child-salt" 0x00 child 0x00), apart from
// ChildSessionID's (journal-format.md §6).
func childSalt(parent []byte, child string) []byte {
	m := hmac.New(sha256.New, parent)
	for _, f := range []string{"child-salt", child} {
		m.Write([]byte(f))
		m.Write([]byte{0})
	}
	return m.Sum(nil)
}

// saltOf is the salt of the session with header h under the worker's
// Keyring (saltIn).
func (w *Worker) saltOf(h journal.Header) []byte { return saltIn(w.Keyring, h) }

// saltIn is the salt of the session with header h in ring: for a
// top-level session (no lineage), ring's entry under its key_ref; for a
// child session, whose key_ref is ChildKeyRef(p, id), the salt derived
// from ring's entry under p (childSalt), never an entry under the
// child's own key_ref, so a child has one salt only. ring is only ever
// read under top-level key_refs. nil: none (a child key_ref without its
// "/"+id suffix included).
func saltIn(ring map[string][]byte, h journal.Header) []byte {
	if h.Lineage == nil {
		if s := ring[h.KeyRef]; len(s) > 0 {
			return s
		}
		return nil
	}
	p, ok := strings.CutSuffix(h.KeyRef, "/"+h.ID)
	if !ok || len(ring[p]) == 0 {
		return nil
	}
	return childSalt(ring[p], h.ID)
}

// Erase erases session k with its child sessions (erasure):
// Store.Erase of k with r, the erasure record, then of every session
// whose lineage names k as its parent, a call's child or a delegated one
// alike, found by List's Parent filter (every child is created with its
// lineage; a fork's copied child intents name the origin's children,
// whose lineage does not name k), each with r (record ids are per
// session). Erasing k first closes it for writes, so no child is created
// after the List but by a dead parent wake or a late Delegate, and such a
// child is given no input and deleted (startChild). It is repeat-safe: a session erased
// already (ErrErased) is skipped, so a call after an error goes on where
// it stopped. A child whose header cannot be read is an
// ErrUnreadableChild, never skipped. Every session is tried; own is the
// error of k itself (its parent's kick, or the store's Erase of k: nil
// once k is erased, by this call or an earlier one), children the
// errors.Join of one error per child whose erasure failed and of the
// List of k's children, nil when there is none. A store whose Erase
// commits and then reports more (sqlitestore's incomplete checkpoint)
// returns an error the host tells apart by its sentinel. The host
// destroys k's key material once k is erased; a child's salt derives
// from it (ChildKeyRef).
//
// When k is itself a child session (its header's lineage), Erase kicks
// its parent before it erases k (kickParent): the parent may hold a
// child deferred by its MaxSubagents bound, created only on the parent's next
// wake. Kicking first means a parent wake that runs between the two
// already holds the kick, so it never takes k for a child not created
// yet. A kick that fails stops Erase before k is erased (a repeat goes
// on); a crash after the kick leaves the parent answered and k present,
// and a repeat erases k, its kick a repeat of the first.
func Erase(ctx context.Context, s journal.Store, k journal.SessionKey, r journal.Record) (own, children error) {
	if h, err := journal.ReadHeader(ctx, s, k); err == nil {
		own = kickParent(ctx, s, k, h, "erased")
	}
	if own == nil {
		if _, _, err := s.Erase(ctx, k, r); err != nil && !errors.Is(err, journal.ErrErased) {
			own = err
		}
	}
	return own, eachChild(ctx, s, k, func(e journal.ListEntry) error {
		if e.Header == nil {
			return unreadableHeader(e, k.ID)
		}
		_, _, err := s.Erase(ctx, e.Key, r)
		if errors.Is(err, journal.ErrErased) || errors.Is(err, journal.ErrNotFound) {
			return nil
		}
		return err
	})
}

// Delete deletes session k with its child sessions, as Erase erases
// them: Store.Delete of k, then of every session whose lineage names k
// as its parent (List's Parent filter), a child whose header this build
// cannot read included (Delete reads no header). Deleting k first makes
// its next write fail, so no child is created after the List but by a
// dead parent wake or a late Delegate, and such a child is given no input
// and deleted (startChild). A missing session is not an error, so it is
// repeat-safe. Every session is tried; own and children are as Erase's:
// the error of k itself, and the errors.Join of one error per child and
// of the List. When k is a child session whose header Delete can read
// first, its parent is kicked before k is deleted, as Erase kicks it: a
// kick that fails stops Delete before k is deleted, and a crash after
// the kick leaves the parent answered and k present, which a repeat
// deletes.
func Delete(ctx context.Context, s journal.Store, k journal.SessionKey) (own, children error) {
	if h, err := journal.ReadHeader(ctx, s, k); err == nil {
		own = kickParent(ctx, s, k, h, "deleted")
	}
	if own == nil {
		own = s.Delete(ctx, k)
	}
	return own, eachChild(ctx, s, k, func(e journal.ListEntry) error {
		return s.Delete(ctx, e.Key)
	})
}

// kickParent answers the parent of child session k, whose header is h,
// for k, which is about to be erased or deleted (how): k will never
// answer itself (an answer it gives after the kick meets this one and is
// dropped, answerParent).
// The answer is an `error` for k's parent step from k's own sender, the
// step's holder, a childEnd marked gone, so the parent judges the step
// as it judges any answer of k (planAnswer): a sync step that awaits k
// settles on it, once, reading SUBAGENT_GONE (childErrorPayload); an
// Async step, settled by its receipt, keeps it as a NoteChild note, so
// its child is never created again (planDeferred). Erased and deleted
// read the same. The answer carries what the parent's run had spent in k
// so far (parentTurnSpent), or no number when k cannot be read. The row
// also wakes the parent: Offer sets its wake, so any worker sees it, and a
// child its MaxSubagents bound deferred is created on that wake. An answer k
// gave already is k's one answer (journal.ErrConflict), and a parent
// erased or deleted has no inbox: either is no error. A session that is
// not a child is not kicked.
func kickParent(ctx context.Context, s journal.Store, k journal.SessionKey, h journal.Header, how string) error {
	l := h.Lineage
	if l == nil {
		return nil
	}
	pk := journal.SessionKey{Namespace: k.Namespace, ID: l.ParentSession}
	payload, err := journal.Marshal(childEnd{Error: "the child session was " + how, Gone: true})
	if err != nil {
		return err
	}
	var spent *journal.Usage
	_ = viewsOf(s).View(ctx, k, func(v *View) error { // k that cannot be read is erased or deleted all the same
		spent = parentTurnSpent(v.Header, v.State)
		return nil
	})
	_, err = Inbox{Store: s}.answer(ctx, pk, sessionSender(k.ID), l.ParentStep, 1, journal.ToolError, payload, spent)
	if errors.Is(err, journal.ErrConflict) || errors.Is(err, journal.ErrErased) || errors.Is(err, journal.ErrNotFound) {
		return nil
	}
	return err
}

// eachChild runs fn for every child session of k (lineageChildren), and
// returns the List error and fn's errors, joined, once every child has
// been tried.
func eachChild(ctx context.Context, s journal.Store, k journal.SessionKey, fn func(journal.ListEntry) error) error {
	kids, err := lineageChildren(ctx, s, k)
	errs := []error{err}
	for _, e := range kids {
		errs = append(errs, fn(e))
	}
	return errors.Join(errs...)
}

// awaitsChild reports a child step with no applied result: it waits for
// its child's answer, as an open wait waits for a decision.
func (t *ToolStep) awaitsChild() bool {
	if len(t.Intents) == 0 || t.Current().Child == "" {
		return false
	}
	_, ok := t.Settled()
	return !ok
}

// ChildCall is a sync child call a turn waits on (Awaiting): its step
// and the child session its intent names.
type ChildCall struct {
	Step, Child string
}

// Awaiting reports an open turn t that waits on others only: every
// call of it not settled waits on an open approval or, for a sync child
// call, on its child's answer, and there is at least one. calls are the
// child calls among them, in call order (none: t waits on approvals
// only, turnParked). An async child call waits on nothing (its receipt
// settles it), nor does a call a fork copied (its child is the
// origin's).
func Awaiting(st *State, t *Turn) (calls []ChildCall, ok bool) {
	n := 0
	for _, m := range t.Models {
		for _, id := range m.Tools {
			ts := st.Steps[id]
			if _, settled := ts.Settled(); settled {
				continue
			}
			switch cur := ts.Current(); {
			case ts.Open():
			case ts.awaitsChild() && !cur.Async && !cur.Copied:
				calls = append(calls, ChildCall{Step: id, Child: cur.Child})
			default:
				return nil, false
			}
			n++
		}
	}
	return calls, n > 0
}

// OpenAsync is the Async child calls of st whose child may hold a
// MaxSubagents slot: settled by their receipt, their child's answer not
// kept on them yet (ChildAnswered), and not copied by a fork; in step
// order.
func OpenAsync(st *State) []ChildCall {
	var out []ChildCall
	for id, ts := range st.Steps {
		if len(ts.Intents) == 0 {
			continue
		}
		cur := ts.Current()
		if res, ok := ts.Settled(); ok && cur.Async && !cur.Copied && cur.Child != "" && !ts.ChildAnswered && res.Status == journal.ToolOK {
			out = append(out, ChildCall{Step: id, Child: cur.Child})
		}
	}
	slices.SortFunc(out, func(a, b ChildCall) int { return strings.Compare(a.Step, b.Step) })
	return out
}

// turnParked reports an open turn t whose every unsettled call waits on an
// open approval, at least one: it waits for decisions only.
func turnParked(st *State, t *Turn) bool {
	calls, ok := Awaiting(st, t)
	return ok && len(calls) == 0
}

// childIntent folds a `child` intent: the step's one intent, its holder
// the child session's reserved-kind sender (sessionSender): the child
// answers as itself, under an id no host-verified caller can take. The
// grants its authz names are used, as by a tool intent.
func (s *State) childIntent(r journal.Record) error {
	var h journal.ChildIntentHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var p childPayload
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
		return err
	}
	if h.ChildSession == "" {
		return errors.New("child intent names no child session")
	}
	if h.DeadlineMs <= 0 || journal.CapOpenTurnAgeMillis.Check(h.DeadlineMs) != nil {
		return fmt.Errorf("child intent deadline_ms %d is not within the open-turn cap", h.DeadlineMs)
	}
	ts, err := s.step(r.Step, p.Model)
	if err != nil {
		return err
	}
	if len(ts.Intents) > 0 {
		return errors.New("a second intent for a child step")
	}
	s.grantUses(r.Step, h.Authz)
	ts.Intents = append(ts.Intents, Intent{Seq: r.Seq, Rev: r.Rev, Attempt: r.Attempt, At: r.At,
		Head: journal.ToolIntentHead{Key: h.Key, Holder: sessionSender(h.ChildSession).id, Authz: h.Authz, Origin: h.Origin}, Child: h.ChildSession, DeadlineMs: h.DeadlineMs, Async: h.Async, Deliver: h.Async && h.Deliver, Input: p.Input, Values: p.Values, Copied: h.Origin != nil,
		Model: p.Model, Call: p.Call, Name: p.Name, Args: p.Args})
	if h.Async {
		s.async = append(s.async, r.Step)
	}
	return nil
}

// childCall reports a call this wake runs as a child session: a Child
// tool, in a session that is not itself a child (depth 1).
func (x *wake) childCall(name string) bool {
	t, ok := x.w.tool(name)
	return ok && t.Child && x.hdr.Lineage == nil
}

// childIntentRecord builds the `child` intent of a call: the child
// session id minted from the step, the key minted from the step and rev,
// the deadline (childTimeout), the tool's mode (Async, frozen here: J9),
// and the decisions that approved it (sp.Approvals) in authz, under the
// step's deterministic intent id, so a retried append is the same
// record. Its payload is the call, as a tool intent's, and the child's
// input (childPayload): the arguments as text, or what the tool's
// ChildInput makes of them, and the open run's values for the tool's
// ChildPrompt, all frozen here.
func (x *wake) childIntentRecord(sp IntentSpec) (journal.Record, error) {
	child, err := ChildSessionID(x.salt, x.k.ID, sp.Step)
	if err != nil {
		return journal.Record{}, err
	}
	key, err := journal.MintKey(x.salt, sp.Step, sp.Rev)
	if err != nil {
		return journal.Record{}, err
	}
	t, _ := x.w.tool(sp.Name)
	input := t.childInput(sp.Args)
	// Only a run with a prompt has values to give: its start raised the
	// session to PromptProto, so no reader that would drop them from the
	// child's message reads this intent.
	var values Values
	if run := x.st.open(); t.prompt != nil && run != nil && run.Prompt != nil {
		var other []string
		if values, other = childValues(t.prompt, run.Values, run.Defaults); len(other) > 0 {
			x.leftOut[sp.Step] = leftOut{t.prompt.Name, other}
		}
	}
	payload, err := journal.Marshal(childPayload{intentPayload{Model: sp.Model, Call: sp.Call, Name: sp.Name, Args: sp.Args}, input, values})
	if err != nil {
		return journal.Record{}, err
	}
	id, err := journal.StepRecordID(sp.Step, journal.PhaseIntent, sp.Rev, sp.Attempt)
	if err != nil {
		return journal.Record{}, err
	}
	var authz []journal.Ref
	for _, seq := range sp.Approvals {
		authz = append(authz, journal.Ref{Journal: x.k.ID, Seq: seq})
	}
	deadline := childTimeout(t).Milliseconds()
	r, err := x.record(id, journal.KindChild, journal.PhaseIntent, sp.Step, sp.Attempt, true, journal.ChildIntentHead{ChildSession: child, Key: key, Authz: authz, DeadlineMs: deadline, Async: t.Async, Deliver: t.Async && t.Deliver}, payload)
	r.Rev = sp.Rev
	return r, err
}

// childInput is the input t's child session gets for a call with args:
// what ChildInput makes of them, else the arguments as text.
func (t Tool) childInput(args json.RawMessage) string {
	if t.input == nil {
		return string(args)
	}
	return t.input(bytes.Clone(args))
}

// leftOut is what a call's child is not given for its type: the child's
// prompt and the values' names (childValues).
type leftOut struct {
	prompt string
	names  []string
}

// tellLeftOut tells the host what the child intents in recs, just stored,
// leave out: here and not where an intent is built, which is also done to
// judge an answer's size.
func (x *wake) tellLeftOut(recs []journal.Record) {
	for _, r := range recs {
		if r.Kind != journal.KindChild || r.Phase != journal.PhaseIntent {
			continue
		}
		if l, ok := x.leftOut[r.Step]; ok && x.w.PromptUnused != nil {
			x.w.PromptUnused(l.prompt, UnusedType, l.names)
		}
		delete(x.leftOut, r.Step)
	}
}

// resultKind is the kind of a step's result records: `child` for a child
// step, else `tool`.
func (x *wake) resultKind(step string) string {
	if ts := x.st.Steps[step]; ts != nil && len(ts.Intents) > 0 && ts.Current().Child != "" {
		return journal.KindChild
	}
	return journal.KindTool
}

// findChild creates the child session of a child step, or re-finds it,
// and offers it the input its intent froze (startChild; childPayload), then
// marks the step found in this wake. A call to a tool under MaxSubagents
// whose child does not exist yet waits while that many child sessions
// of this session run (unreported): nothing is created, the step is
// marked waiting in this wake, and the session is not kept due for it; a
// child that settles answers this session's inbox, whose wake plans the
// step again. An Async call (as its intent froze it, never as the tool
// reads now) is settled with its receipt (acceptAsync) once its child
// exists, or at once when its child must wait: the turn goes on, and
// only the child's creation waits. Such a deferred child is
// planned again on every wake (planDeferred) and created once a slot is
// free; one whose child exists and has begun its journal is found with
// one Stat. A call whose child does not exist and whose tool this
// worker does not have (a definition that dropped it since the call was
// made, a session a removed package delegated from) is settled with the
// missing-tool reason (notCreated): its child is never created. So is one
// that only a standing approval allowed, once the tool takes none
// (withdrawn), and, with an `error`, one whose turn has nothing left of
// its usage limit when the child would be created (rest); else the child
// is given what is left.
func (x *wake) findChild(a Action) error {
	ts := x.st.Steps[a.Step]
	cur := ts.Current()
	if err := x.asIntended(a.Step); err != nil {
		return err
	}
	if err := x.allowed(a.Step); err != nil {
		return err
	}
	_, deferred := ts.Settled() // an Async call whose receipt is recorded
	missing := deferred
	if deferred {
		st, err := x.w.Store.Stat(x.ctx, journal.SessionKey{Namespace: x.k.Namespace, ID: cur.Child})
		switch {
		case err == nil && (st.HeadSeq > 0 || st.Status == journal.StatusErased):
			x.exec.Local[a.Step] = Local{Attempt: a.Attempt, Phase: LocalChild}
			return nil // created, and its input taken
		case err == nil:
			missing = false // created, its input not offered yet
		case !errors.Is(err, journal.ErrNotFound):
			return x.lease.fenced(err)
		}
	}
	t, ok := x.w.tool(cur.Name)
	gone := ""
	switch {
	case !ok || !t.Child:
		_, gone = narrowCheck(nil, cur.Name, "", "")
		gone += "; the call was not run"
	case withdrawn(&x.st, x.exec, ts):
		gone = withdrawnReason(cur.Name)
	}
	if gone != "" {
		if !deferred {
			exists, err := x.childExists(a.Step)
			if err != nil {
				return err
			}
			missing = !exists
		}
		if missing {
			return x.notCreated(a, deferred, journal.ToolDenied, gone)
		}
	}
	if x.w.hit(Boundary{Kind: BChildBefore, Step: a.Step}) {
		return ErrKilled
	}
	if err := x.lease.keep(); err != nil {
		return err // a wake past its lease creates nothing: a cancel may have settled the step
	}
	// Admit runs once per call: when its child is about to be created,
	// or, for an Async call that must wait for a slot, before its
	// receipt settles the step (a deferred call was admitted then). A
	// sync call that waits for a slot is admitted once it has one.
	admitted := deferred || t.Admit == nil
	absent := false // the child was found missing in this call: nobody asks again
	var rest core.Usage
	if t.maxSubagents > 0 || x.exec.limited() {
		exists, err := x.childExists(a.Step)
		if err != nil {
			return err
		}
		absent = !exists
	}
	// One that exists never waits, never is refused, and keeps the limit it
	// was given. The rest is taken for it too: it may be deleted by the time
	// startChild looks, and is then created again.
	if absent || x.exec.limited() {
		slots, spent, err := x.unreported(a.Step)
		if err != nil {
			return err
		}
		if absent && t.maxSubagents > 0 && slots >= t.maxSubagents {
			if cur.Async && !deferred {
				if done, err := x.admit(a, t, absent); done || err != nil {
					return err
				}
				if err := x.acceptAsync(a.Step); err != nil {
					return err
				}
			}
			x.exec.Local[a.Step] = Local{Attempt: a.Attempt, Phase: LocalChildWaits}
			return nil
		}
		var none string
		if rest, none = x.rest(cur, spent); absent && none != "" {
			return x.notCreated(a, deferred, journal.ToolError, none)
		}
	}
	if !admitted {
		if done, err := x.admit(a, t, absent); done || err != nil {
			return err
		}
	}
	input, err := childInput(cur.Input, cur.Values)
	if err != nil {
		return err
	}
	if err := startChild(x.ctx, x.w.Store, x.w.Keyring, x.k, x.hdr, a.Step, cur.Child, t.agent, nil, t.signedChild, rest, input, x.lease.clock.Now(), sessionSender(x.k.ID).id); err != nil {
		return x.lease.fenced(err)
	}
	if x.w.hit(Boundary{Kind: BChildAfter, Step: a.Step}) {
		return ErrKilled
	}
	x.exec.Local[a.Step] = Local{Attempt: a.Attempt, Phase: LocalChild, Usage: x.exec.Local[a.Step].Usage}
	if cur.Async && !deferred {
		return x.acceptAsync(a.Step)
	}
	return nil
}

// notCreated settles child step a.Step, whose child does not exist and
// must not be created, with reason: this worker has no child tool of the
// call's name (the reason an open call whose tool is gone reads,
// narrowCheck: "tool "<name>" is no longer available; the call was not
// run"), the call was withdrawn, or its turn has nothing left of its limit.
// A call without a receipt gets a result with status, `denied` or `error`.
// With deferred, the call is settled already by its receipt, so its child's
// answer is what keeps it from being created (ChildAnswered,
// planDeferred): an `error` answer with the reason is offered to this
// session's inbox from the child's own sender, as kickParent does for a
// child that is gone, and the next wake keeps it on the step.
func (x *wake) notCreated(a Action, deferred bool, status, reason string) error {
	cur := x.st.Steps[a.Step].Current()
	if deferred {
		payload, err := journal.Marshal(childEnd{Error: reason})
		if err != nil {
			return err
		}
		if _, err := (Inbox{Store: x.w.Store}).Answer(x.ctx, x.k, sessionSender(cur.Child), a.Step, cur.Attempt, journal.ToolError, payload); err != nil && !errors.Is(err, journal.ErrConflict) {
			return x.lease.fenced(err)
		}
		x.exec.Local[a.Step] = Local{Attempt: a.Attempt, Phase: LocalChild}
		return nil
	}
	payload := deniedPayload(a.Step, reason)
	if status == journal.ToolError {
		payload = errorPayload(errors.New(reason))
	}
	res, err := x.resultRecord(a.Step, cur.Attempt, journal.ToolResultHead{Status: status}, payload, false)
	if err != nil {
		return err
	}
	if err := x.append(journal.Batch{Records: []journal.Record{res}}, a.Step); err != nil {
		return err
	}
	delete(x.exec.Local, a.Step)
	return nil
}

// admit asks the call's Admit (the host's tool chain) of child step
// a.Step whose child does not exist yet; one that exists was admitted
// by an earlier wake. A chain that answered the call itself has its
// answer recorded as the step's result, and done is true: no child is
// created for the step. What the chain's own child runs spent waits in
// Local for the result this wake records of the step. absent: the caller
// has just found the child missing, so it is not asked of
// the store again; only this wake, under its lease, creates it.
func (x *wake) admit(a Action, t Tool, absent bool) (done bool, err error) {
	if t.Admit == nil {
		return false, nil
	}
	if !absent {
		exists, err := x.childExists(a.Step)
		if err != nil || exists {
			return false, err
		}
	}
	cur := x.st.Steps[a.Step].Current()
	call := ToolCall{Step: a.Step, CallID: cur.Call, Attempt: cur.Attempt, Key: cur.Head.Key, Args: bytes.Clone(cur.Args), Approved: len(cur.Head.Authz) > 0}
	spent := new(meter)
	call.Spent = spent.add
	admitted, out, aerr := t.Admit(x.stepCtx(x.ctx, cur.Model), call)
	x.exec.Local[a.Step] = Local{Attempt: cur.Attempt, Usage: spent.total()}
	if admitted {
		return false, nil
	}
	status, payload := journal.ToolOK, []byte(out)
	if aerr != nil {
		status, payload = journal.ToolError, toolErrorPayload(aerr)
	}
	res, err := x.resultRecord(a.Step, cur.Attempt, journal.ToolResultHead{Status: status}, payload, false)
	if err != nil {
		return false, err
	}
	if err := x.append(journal.Batch{Records: []journal.Record{res}}, a.Step); err != nil {
		return false, err
	}
	delete(x.exec.Local, a.Step)
	return true, nil
}

// receiptLine is the result payload of an Async call to child: the
// receipt line as a JSON string.
func receiptLine(child string) ([]byte, error) {
	return journal.Marshal(fmt.Sprintf(asyncReceiptLine, child))
}

// planDeferred plans the Async child steps whose child may not exist
// yet (findChild): settled by their receipt line, not copied by a fork,
// and not found or waiting in this wake; in the order of their intents.
// A step settled any other way (a cancel or an expiry before its child
// existed, or the child's own answer), or whose child's answer is kept
// on it (ChildAnswered: the child answered, or was erased or deleted,
// which a Stat cannot tell from not created yet), is never planned:
// nothing is to be created for it.
func planDeferred(s *State, x Exec) []Action {
	var acts []Action
	for _, id := range s.async {
		ts := s.Steps[id]
		cur := ts.Current()
		res, ok := ts.Settled()
		if !ok || cur.Copied || cur.Child == "" || res.Status != journal.ToolOK || ts.ChildAnswered {
			continue
		}
		if l, found := x.Local[id]; found && l.Attempt == cur.Attempt && (l.Phase == LocalChild || l.Phase == LocalChildWaits) {
			continue
		}
		if line, err := receiptLine(cur.Child); err != nil || !bytes.Equal(res.Payload, line) {
			continue
		}
		acts = append(acts, Action{Kind: ActChild, Step: ts.Step, Attempt: cur.Attempt})
	}
	return acts
}

// childInput is the payload of a child's first message: text, with the
// values its parent's run gave it. Their size is not checked: a set over
// MaxValuesBytes (a run's values and its prompt's defaults together) ends
// the child's run with ErrPrompt, which its parent is told, where a
// refused offer would fail each wake of the parent.
func childInput(text string, values Values) ([]byte, error) {
	p, err := inputPayload(core.User(text))
	if err != nil || len(values) == 0 {
		return p, err
	}
	return withMembers(p, map[string]any{"values": values})
}

// startChild creates child session child for step of session pk, whose
// header is ph, or re-finds it, and offers it input (childInput). The header names
// pk's namespace, a key_ref of its own (ChildKeyRef), pk's flags with
// FlagRequireSigned added when signed (the child's own definition
// requires it: flags only tighten, so a parent that requires signed
// decisions has a child that does too), the lineage (pk, the step, pk as root: depth 1) and
// HeaderExt of agent, the agent the child runs, of the child's own
// salt, derived from pk's under ring (saltIn), of created, the
// child's creation time, and of by, who created it (ExtCreatedBy: a
// subagent call's child names pk's reserved sender, a delegation the
// caller's actor), pk's marks of a test run, if any (ExtEval), and limit,
// unless it is zero (ExtLimit). With an agent name outside journal.ValidAgentName's
// grammar, or a ring with no salt for the child, a child that exists is
// re-found and one that does not is refused with journal.ErrBadID or
// journal.ErrNoSalt, before anything is written. Create
// refuses a taken id (ErrExists): that is the child an earlier call
// created, since no caller without the salt can mint its id. With names
// (a delegation by code, whose id comes from the caller's key), a child
// found that way must be that delegation's: its header's lineage names
// pk and step, and its agent is one of names, else journal.ErrConflict
// and nothing is offered (the same key reused for another definition);
// its input offered again with another task is journal.ErrConflict too,
// in those words. The input comes from pk's reserved-kind sender under the step as key, so a repeat
// is the first row. An erasure or a deletion of pk (Erase, Delete) may
// have run meanwhile and found no child yet, so pk is read again once the
// child exists and before the input is offered: the child of a pk that is
// gone is deleted, and the error matches journal.ErrErased or
// journal.ErrNotFound. A call that dies in between leaves a child with no
// input, which no wake runs. A pk erased or deleted after that read finds
// the child by its lineage and closes it, before its input or with it.
func startChild(ctx context.Context, s journal.Store, ring map[string][]byte, pk journal.SessionKey, ph journal.Header, step, child, agent string, names []string, signed bool, limit core.Usage, input []byte, created time.Time, by string) error {
	h := journal.Header{Format: journal.Format, ID: child, Namespace: pk.Namespace, KeyRef: ChildKeyRef(ph.KeyRef, child), IDScheme: journal.IDSchemeI1,
		Flags: maps.Clone(ph.Flags), Lineage: &journal.Lineage{ParentSession: pk.ID, ParentStep: step, RootSession: pk.ID}}
	if signed {
		h = RequireSigned(h)
	}
	ck := journal.SessionKey{Namespace: pk.Namespace, ID: child}
	if ext, err := HeaderExt(agent, saltIn(ring, h), h.KeyRef, created, by); err != nil {
		// re-found only: a worker without the tool's agent or salt creates no child
		if _, serr := s.Stat(ctx, ck); errors.Is(serr, journal.ErrNotFound) {
			return fmt.Errorf("child session %q of %q: %w", child, pk.ID, err)
		} else if serr != nil {
			return serr
		}
	} else {
		h.Ext = ext
		inheritEval(h.Ext, ph)
		if limit != (core.Usage{}) {
			h.Ext[ExtLimit] = limitExt(limit)
		}
		err := createChild(ctx, s, h)
		switch {
		case errors.Is(err, journal.ErrExists) && names != nil:
			if err := sameChild(ctx, s, ck, pk.ID, step, names); err != nil {
				return err
			}
		case err != nil && !errors.Is(err, journal.ErrExists):
			return err
		}
	}
	st, err := s.Stat(ctx, pk)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		err = journal.Errorf(journal.ErrNotFound, "session %q deleted while it created child %q", pk.ID, child)
	case err != nil:
		return err
	case st.Status == journal.StatusErased:
		err = journal.Errorf(journal.ErrErased, "session %q erased while it created child %q", pk.ID, child)
	default:
		_, _, err := Inbox{Store: s}.sendPayload(ctx, ck, sessionSender(pk.ID), childInputKey(step), input, BusyQueue)
		if errors.Is(err, journal.ErrConflict) && names != nil {
			return otherTask(ck)
		}
		return err
	}
	if derr := s.Delete(ctx, ck); derr != nil {
		err = errors.Join(err, derr)
	}
	return err
}

// createChild creates the session of header h, which has no record yet. A
// Create leaves its min_reader at 0, so one that needs a higher one from
// the start is imported instead.
func createChild(ctx context.Context, s journal.Store, h journal.Header) error {
	reader := headerReader(h)
	if reader == 0 {
		_, err := s.Create(ctx, h)
		return err
	}
	x, err := journal.Copy(h, reader, nil)
	if err != nil {
		return err
	}
	_, err = s.Import(ctx, x)
	return err
}

// otherTask is the refusal of a delegation's key used before for another
// task.
func otherTask(ck journal.SessionKey) error {
	return journal.Errorf(journal.ErrConflict, "the key's child session %q was given another task", ck.ID)
}

// sameChild checks that session ck, found under the id a delegation
// minted, is that delegation's child: a child of parent for step that
// runs one of names. Anything else is journal.ErrConflict.
func sameChild(ctx context.Context, s journal.Store, ck journal.SessionKey, parent, step string, names []string) error {
	h, err := journal.ReadHeader(ctx, s, ck)
	if err != nil {
		return err
	}
	if l := h.Lineage; l == nil || l.ParentSession != parent || l.ParentStep != step {
		return journal.Errorf(journal.ErrConflict, "session %q is not this delegation's child", ck.ID)
	}
	if agent := HeaderAgent(h); !slices.Contains(names, agent) {
		return journal.Errorf(journal.ErrConflict, "the key's child session %q runs definition %q, not %q", ck.ID, agent, names[0])
	}
	return nil
}

// childToFind reports a child step this wake has not found yet (its
// intent committed, its child maybe not created): the session must stay
// due until a wake has found it.
func (x *wake) childToFind() bool {
	for _, id := range x.st.Pending() {
		ts := x.st.Steps[id]
		if l, ok := x.exec.Local[id]; ts.awaitsChild() && (!ok || l.Phase != LocalChild && l.Phase != LocalChildWaits) {
			return true
		}
	}
	return false
}

// childInputKey is the key the parent offers its child's input under,
// from its reserved-kind sender: the step, so a repeat is the first row.
func childInputKey(step string) string { return step }

// childCancelKey is the key the parent offers a cancel of its child's
// turn under, from its reserved-kind sender: the step, so the engine's
// forwarded cancels of one step are one row.
func childCancelKey(step string) string { return "cancel:" + step }

// parentTurnID is the id of the turn the parent started in its child
// session (findChild): the turn id Inbox.Send mints for the parent's
// reserved-kind sender and the input key. Another sender's message can
// never mint it.
func parentTurnID(l *journal.Lineage) (string, error) {
	d, err := digest(RowMessage, sessionSender(l.ParentSession), childInputKey(l.ParentStep))
	if err != nil {
		return "", err
	}
	return "t:" + d, nil
}

// ChildTurnID is the id of the turn parent's child step step starts in
// its child session (parentTurnID): the child's first turn, the one
// whose answer is the step's result.
func ChildTurnID(parent, step string) (string, error) {
	return parentTurnID(&journal.Lineage{ParentSession: parent, ParentStep: step})
}

// parentTurn is the turn the parent started in this child session, nil
// when there is none yet (or this session is no child).
func (x *wake) parentTurn() *Turn { return turnFromParent(x.hdr, &x.st) }

// turnFromParent is parentTurn of the session whose header is h and
// whose fold is s.
func turnFromParent(h journal.Header, s *State) *Turn {
	if h.Lineage == nil {
		return nil
	}
	id, err := parentTurnID(h.Lineage)
	if err != nil {
		return nil
	}
	for i := range s.Turns {
		if s.Turns[i].ID == id {
			return &s.Turns[i]
		}
	}
	return nil
}

// OwesChildren reports that session v holds work toward its children or
// its parent that only a wake does and that shows neither in its open
// turn nor in its queue: an Async call whose child may not exist yet
// (planDeferred), or, in a child session, the answer of the turn its
// parent started, which no record says was offered (answerParent). In the
// store that ran the session the lease and the rows see to both; in one
// it was copied to (an Import) nothing does until it is woken.
func OwesChildren(v *View) bool {
	if len(planDeferred(v.State, Exec{})) > 0 {
		return true
	}
	t := turnFromParent(v.Header, v.State)
	return t != nil && t.Ended
}

// owesAnswer reports a child session whose parent's turn has ended and
// whose answer this wake has not offered to the parent yet: the session
// stays due until a wake has offered it.
func (x *wake) owesAnswer() bool {
	if x.hdr.Lineage == nil || x.answered {
		return false
	}
	t := x.parentTurn()
	return t != nil && t.Ended
}

// answerParent offers a child session's answer to its parent, once the
// turn the parent started has ended (parentTurn: never another sender's
// turn), before the wake releases: a tool answer for the parent step,
// attempt 1, from this session's reserved-kind sender. The answer is read
// from the records, so every wake offers the same row and a repeat is the
// first one: the turn's answer (answerText) as a JSON string when it ended
// on one, else an `error` with the end's cause; beside it, what the turn
// spent (parentTurnSpent). A parent erased
// or deleted since has no inbox to answer: nothing is offered, and the
// child is not woken again for it. A parent that holds another answer
// from this sender for the step (journal.ErrConflict: an Erase or Delete
// of this session answered for it before erasing or deleting it,
// kickParent, while this wake ran) has its one answer: this one is
// dropped. A parent whose segment has no room left for the answer
// (a segment_records cap error, limits L7), or that has taken the last
// inbox row of its life (consumed_offers), refuses it for good: it is
// dropped with a warning on slog.Default, the child's wake goes on and
// releases, and the parent's step ends as for any lost answer, at its
// deadline. A full inbox (inbox_depth) drains, so that refusal is the
// wake's error and the answer is offered again.
func (x *wake) answerParent() error {
	if !x.owesAnswer() {
		return nil
	}
	l := x.hdr.Lineage
	status, payload, err := childAnswer(&x.st, x.parentTurn())
	if err != nil {
		return err
	}
	pk := journal.SessionKey{Namespace: x.k.Namespace, ID: l.ParentSession}
	_, err = Inbox{Store: x.w.Store}.answer(x.ctx, pk, sessionSender(x.k.ID), l.ParentStep, 1, status, payload, parentTurnSpent(x.hdr, &x.st))
	var ce *journal.CapError
	switch {
	case errors.As(err, &ce) && (ce.Cap == journal.CapSegmentRecords || ce.Cap == journal.CapConsumedOffers):
		slog.Default().Warn("weft: a child session's answer was dropped: its parent's journal is full",
			"parent", l.ParentSession, "step", l.ParentStep, "child", x.k.ID, "err", err)
	case err != nil && !errors.Is(err, journal.ErrErased) && !errors.Is(err, journal.ErrNotFound) && !errors.Is(err, journal.ErrConflict):
		return err
	}
	x.answered = true
	return nil
}

// answerText is what t, a turn of s that ended on an answer, gives whoever
// delegated it, as core.Subagent gives a parent its child's: the JSON it
// submitted when its agent has an Output, else its final text. It reads
// the records alone, so the parent's stored result and every later read
// of the child (Children, a result control) agree.
func answerText(s *State, t *Turn) string {
	if out, err := core.OutputOf[json.RawMessage](&core.RunResult{Steps: StepRecords(s, t)}); err == nil {
		return string(out)
	}
	if n := len(t.Models); n > 0 {
		return t.Models[n-1].Response.Message.Text()
	}
	return ""
}

// childAnswer is the answer of t, an ended turn of the child session s:
// its answerText as a JSON string when it ended on an answer, else an
// `error`, a childEnd with the end's cause.
func childAnswer(s *State, t *Turn) (status string, payload []byte, err error) {
	e := childEnd{Error: errorText(t.EndPayload), Step: len(t.Models)}
	switch t.Reason {
	case "":
		b, err := journal.Marshal(answerText(s, t))
		return journal.ToolOK, b, err
	case EndCanceled:
		e = childEnd{Error: "the child session's turn was canceled", Step: len(t.Models), Canceled: true}
	}
	b, err := journal.Marshal(e)
	return journal.ToolError, b, err
}

// cancelChildren resolves the child steps a cancel settles (planCancel)
// before its append: a child step not found in this wake is looked up in
// the store, and ends `canceled` if its child does not exist (the
// parent died between the intent and the create: nothing ran). One whose
// child exists stays `unknown`, and the cancel is forwarded to the child
// (forwardCancel), so it stops; its answer, a canceled error or the real
// one, then settles the step (late.go). Forwarding before the append keeps it
// from being lost to a crash: a repeat is the first row. It returns
// settle with those results, as a new slice.
func (x *wake) cancelChildren(settle []Action) ([]Action, error) {
	out := make([]Action, len(settle))
	copy(out, settle)
	for i, a := range out {
		ts := x.st.Steps[a.Step]
		if ts == nil || len(ts.Intents) == 0 || a.Status != journal.ToolUnknown {
			continue
		}
		cur := ts.Current()
		if cur.Child == "" {
			continue
		}
		exists, err := x.childExists(a.Step)
		if err != nil {
			return nil, err
		}
		if !exists {
			out[i].Status, out[i].Payload = journal.ToolCanceled, canceledPayload
			continue
		}
		ck := journal.SessionKey{Namespace: x.k.Namespace, ID: cur.Child}
		if err := x.forwardCancel(ck, a.Step); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// childExists reports whether the child of child step exists: known when
// this wake found it, else asked of the store (Stat).
func (x *wake) childExists(step string) (bool, error) {
	cur := x.st.Steps[step].Current()
	if l, ok := x.exec.Local[step]; ok && l.Attempt == cur.Attempt && l.Phase == LocalChild {
		return true, nil
	}
	_, err := x.w.Store.Stat(x.ctx, journal.SessionKey{Namespace: x.k.Namespace, ID: cur.Child})
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return false, nil
	case err != nil:
		return false, x.lease.fenced(err)
	}
	return true, nil
}

// forwardCancel offers the child session ck of step a cancel of the turn
// this session started there (parentTurnID), from this session's
// reserved-kind sender, keyed by the step: a repeat is the first row. A
// child erased or deleted since has nothing to stop.
func (x *wake) forwardCancel(ck journal.SessionKey, step string) error {
	turn, err := ChildTurnID(x.k.ID, step)
	if err != nil {
		return err
	}
	_, err = Inbox{Store: x.w.Store}.Cancel(x.ctx, ck, sessionSender(x.k.ID), childCancelKey(step), turn)
	if err != nil && !errors.Is(err, journal.ErrErased) && !errors.Is(err, journal.ErrNotFound) {
		return x.lease.fenced(err)
	}
	return nil
}

// expireChild records the result of a child step past its deadline
// (planTurn): `unknown`, so the parent's turn moves on, with a cancel
// forwarded to the child first (forwardCancel, as cancelChildren does),
// so the child stops and frees its MaxSubagents slot; its answer, a
// canceled error or the real one, then settles the step, and the model
// that read the `unknown` is told (late.go). Or
// `error` when the child was never created (the parent died between the
// intent and the create, and the deadline passed before a wake found
// it): nothing ran.
func (x *wake) expireChild(step string) error {
	cur := x.st.Steps[step].Current()
	d := time.Duration(cur.DeadlineMs) * time.Millisecond
	exists, err := x.childExists(step)
	if err != nil {
		return err
	}
	status, payload := journal.ToolUnknown, childExpiredPayload(d)
	if !exists {
		status, payload = journal.ToolError, errorPayload(fmt.Errorf("the child session was not started within its %v deadline; it did not run", d))
	} else if err := x.forwardCancel(journal.SessionKey{Namespace: x.k.Namespace, ID: cur.Child}, step); err != nil {
		return err
	}
	res, err := x.resultRecord(step, cur.Attempt, journal.ToolResultHead{Status: status}, payload, false)
	if err != nil {
		return err
	}
	if err := x.append(journal.Batch{Records: []journal.Record{res}}, step); err != nil {
		return err
	}
	delete(x.exec.Local, step)
	return nil
}

// asyncReceiptLine is an Async call's result, the model-visible bytes of
// the receipt line (ADR 0022 §2): the child session id.
const asyncReceiptLine = "background task accepted; receipt %s"

// A ChildOption configures a tool ChildTool returns.
type ChildOption func(*Tool)

// Async makes the child tool's result the receipt line naming the child
// session, in place of the child's answer (ADR 0022 D1, Tool.Async):
// recorded once the child exists, or at once when MaxSubagents makes the
// child's creation wait. A parent that crashed between the child's
// creation and the receipt and finds the child's answer already in its
// inbox records that answer as the call's result instead.
func Async() ChildOption { return func(t *Tool) { t.Async = true } }

// Deliver, with Async, delivers each call's child answer to the parent's
// model when it comes (Tool.Deliver, deliver): frozen in the call's
// child intent, whose append raises the session's min_reader to
// DeliverProto. Without Async it does nothing.
func Deliver() ChildOption { return func(t *Tool) { t.Deliver = true } }

// RunsAgent names the definition the child tool's child sessions run:
// recorded in each child's header (ExtAgent), as Delegate records its
// definition, so any host resolves it by name. A child tool needs one: a
// call whose child would record no name, or one outside
// journal.ValidAgentName's grammar, creates no child and fails the wake
// (startChild).
func RunsAgent(name string) ChildOption { return func(t *Tool) { t.agent = name } }

// SignedChild makes every child session of the tool require signed
// decisions (FlagRequireSigned in its header), whether or not its parent
// does: a child's flags are its parent's or its own definition's, so
// they only tighten.
func SignedChild() ChildOption { return func(t *Tool) { t.signedChild = true } }

// ChildInput makes the child tool's child input fn(args) of each call's
// arguments, in place of the arguments as text. The call's child intent
// freezes the input when it is written, so a process that builds the
// tool otherwise, or not at all, offers the child the same input.
func ChildInput(fn func(args json.RawMessage) string) ChildOption {
	return func(t *Tool) { t.input = fn }
}

// ChildPrompt is the prompt p of the child tool's child sessions (nil: none). Each
// call's child intent freezes what the parent's run has for the values p
// declares (childValues) when it is written, and the child's first message
// carries it: the child's text is made with it, whatever program finds the
// child. It enters no agent_rev: the model is not shown it.
func ChildPrompt(p *RunPrompt) ChildOption {
	return func(t *Tool) { t.prompt = p }
}

// MaxSubagents, above 0, is how many child sessions of one parent's
// child calls run at once, created and may still run, as the journals tell
// (unreported; a delegation by code is not counted): a call beyond it
// waits, its child not created, and the parent's wake starts it, in step
// order, once a running child has settled (the child's answer wakes the
// parent); nothing is held in a process. An Async call beyond it is
// answered with its receipt at once; only its child's creation waits.
// 0: no limit.
func MaxSubagents(n int) ChildOption { return func(t *Tool) { t.maxSubagents = n } }

// ChildTool returns the tool through which the parent's model
// delegates: a Child tool named name with schema, whose every call runs
// as a child session; with Async, the call does not wait for it. The
// host gives a child session its worker as it gives any session one; the
// child's lineage names the parent step, whose intent names the tool.
func ChildTool(name string, schema []byte, opts ...ChildOption) Tool {
	t := Tool{Name: name, Schema: schema, Child: true}
	for _, o := range opts {
		o(&t)
	}
	return t
}

// unreported is what the child sessions of this session's subagent calls but
// step but's (the one to be created, just looked for) do whose answer x.st
// does not hold (childReportDue), each read once, through
// the Views (readChild): slots is how many of them may still run, and spent
// is, by step, what the turn started there spent, of each whose turn has
// ended. Once its answer is recorded, the report in it counts in its place
// (childSpent), so never both. A child holds no slot and counts nothing that
//   - does not exist, or was never offered its input while its call is over:
//     nobody offers it any more, so it never runs;
//   - is erased or cannot be read: what it spent is unknown.
//
// A delegation by code never counts (MaxSubagents bounds the model's calls
// only), so no List is made.
func (x *wake) unreported(but string) (slots int, spent map[string]core.Usage, err error) {
	d := Delegator{Store: x.w.Store}
	spent = map[string]core.Usage{}
	for _, ts := range x.st.Steps {
		if ts.Step == but || len(ts.Intents) == 0 || !ts.childReportDue() {
			continue
		}
		cur := ts.Current()
		ref := childRef{id: cur.Child, step: ts.Step, call: cur.Call}
		turn, err := parentTurnID(&journal.Lineage{ParentSession: x.k.ID, ParentStep: ts.Step})
		if err != nil {
			return 0, nil, err
		}
		var used core.Usage
		var queued bool
		var head uint64
		r, read, err := d.readChild(x.ctx, x.k, ref, func(v *View) {
			used = coreUsage(usable(parentTurnSpent(v.Header, v.State)))
			queued, head = v.State.queued(turn), v.Head
		})
		if err != nil {
			return 0, nil, x.lease.fenced(err)
		}
		if !read {
			continue
		}
		if r.Settled() {
			spent[ts.Step] = used
			continue
		}
		if res, over := ts.Settled(); over && res.Status == journal.ToolUnknown && r.State == ChildAccepted {
			ck := journal.SessionKey{Namespace: x.k.Namespace, ID: cur.Child}
			offered, err := d.inputOffered(x.ctx, ck, x.k, ref, queued, head)
			if err != nil {
				return 0, nil, x.lease.fenced(err)
			}
			if !offered {
				continue
			}
		}
		slots++
	}
	return slots, spent, nil
}

// childReportDue reports that the step's call has a child session whose
// answer the records do not hold: a call open or `unknown`, or an Async one
// settled by its receipt line alone. A copied call's child is its origin's.
func (t *ToolStep) childReportDue() bool {
	cur := t.Current()
	if cur.Child == "" || cur.Copied || t.ChildAnswered {
		return false
	}
	res, ok := t.Settled()
	if !ok || res.Status == journal.ToolUnknown {
		return true
	}
	line, err := receiptLine(cur.Child)
	return cur.Async && err == nil && bytes.Equal(res.Payload, line)
}

// unwait forgets this wake's waits for MaxSubagents (LocalChildWaits)
// after an append: a child may have settled since, so the next plan asks
// again.
func (x *wake) unwait() {
	for id, l := range x.exec.Local {
		if l.Phase == LocalChildWaits {
			delete(x.exec.Local, id)
		}
	}
}

// acceptAsync records the result of a call to an Async tool once its
// child exists, or at once when MaxSubagents defers its creation
// (findChild): `ok`, the receipt line naming the child, so the turn goes
// on without it. The child's answer, when it comes, meets a settled step
// and is kept as an inbox note on it.
func (x *wake) acceptAsync(step string) error {
	cur := x.st.Steps[step].Current()
	line, err := receiptLine(cur.Child)
	if err != nil {
		return err
	}
	res, err := x.resultRecord(step, cur.Attempt, journal.ToolResultHead{Status: journal.ToolOK}, line, false)
	if err != nil {
		return err
	}
	if err := x.append(journal.Batch{Records: []journal.Record{res}}, step); err != nil {
		return err
	}
	delete(x.exec.Local, step)
	return nil
}
