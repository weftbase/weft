package thread

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// UnknownCall is a tool call whose outcome weft could not learn: it
// started, and a crash, a lost lease or its deadline cut it off. The
// payment may have gone out or not. The model reads that the outcome is
// unknown, and the run goes on. It is a record, plain data with no verb:
// Session.UnknownCalls lists them, and a person who looked in the outside
// system (the payment service, the bank) closes one through the handle
// Storage.UnknownCall(ID) returns, in any process.
type UnknownCall struct {
	// ID names the call: all an outside system needs to carry. It is
	// opaque (parse nothing out of it) but not secret: it decodes to the
	// session's key, the call's step and its attempt, never to the call's
	// arguments. It is stable, URL- and log-safe ("u1." and base64url) and
	// at most 2,048 bytes. It identifies the call; who may close it is the
	// application's check.
	ID string `json:"id"`
	// Session is the session the call ran in: for a subagent's call, the
	// child session. Parent is the session that started that child; zero
	// for a call of a session that is not a child.
	Session SessionKey `json:"session,omitzero"`
	Parent  SessionKey `json:"parent,omitzero"`
	// Turn is the id of the turn the call belongs to (Session.Turn).
	Turn string `json:"turn,omitempty"`
	// Call is the model's call as it ran (with an approver's edits).
	Call core.ToolCallPart `json:"call"`
	// IdempotencyKey is the key the tool was given (weft.Call): look the
	// call up by it where the outside system was sent it. "" for a call
	// a fork copied before it started.
	IdempotencyKey string `json:"idempotency_key,omitempty"`
	// StartedAt is when the call's last attempt was started, on the
	// store's clock.
	StartedAt time.Time `json:"started_at"`
	// NotDoneFrom is the first moment NotDone is taken: when no attempt of
	// the call is expected to act any more (its start, its time limit and
	// this Storage's LeaseTTL). Zero when NotDone is never taken: Copied, or
	// an earlier attempt took effect.
	//
	// It is "not before", not a promise. The call can still take effect
	// after it when the tool ignores its canceled context, when the machine
	// slept, when the outside service books late, or when the Workers run
	// with another LeaseTTL than this Storage's.
	NotDoneFrom time.Time `json:"not_done_from,omitzero"`
	// Copied: a fork has this call from its origin, which may still run
	// it. NotDone is refused here (ErrCopied); a list over many sessions
	// counts the call once by leaving the copied ones out. CopiedFrom is
	// the ID of the call in the origin, "" when it is not known. An
	// imported session's calls are not marked.
	Copied     bool   `json:"copied,omitempty"`
	CopiedFrom string `json:"copied_from,omitempty"`
	// State is where the call stands.
	State UnknownCallState `json:"state"`
	// Answer is the answer that closed the call, or that waits to be
	// applied; nil while State is UnknownCallOpen.
	Answer *UnknownCallAnswer `json:"answer,omitempty"`
	// Conflicts are the answers the tool itself gave after a person's that
	// do not agree with it, oldest first (UnknownCallConflict).
	Conflicts []UnknownCallAnswer `json:"conflicts,omitempty"`
}

// UnknownCallState is where an unknown call stands. Its values are text,
// stable on the wire.
type UnknownCallState string

// The states of an unknown call.
const (
	// UnknownCallOpen: nobody has said yet what happened.
	UnknownCallOpen UnknownCallState = "open"
	// UnknownCallWaiting: an answer is stored and waits for a Worker to
	// apply it. Another answer is refused, but for a Done while no other
	// Done waits.
	UnknownCallWaiting UnknownCallState = "waiting"
	// UnknownCallClosed: a person closed it, or the tool answered late.
	UnknownCallClosed UnknownCallState = "closed"
	// UnknownCallConflict: a person closed it, and later the tool itself
	// said otherwise. After NotDone money may have moved twice: a person
	// must look. The person's answer stands and the state stays.
	UnknownCallConflict UnknownCallState = "conflict"
)

// UnknownCallAnswer says what happened to an unknown call.
type UnknownCallAnswer struct {
	Outcome UnknownCallOutcome `json:"outcome"`
	// By is the person (the Actor of Done or NotDone); "" for the tool's
	// own answer.
	By Actor `json:"by,omitempty"`
	// At is when it was recorded, or stored while it waits.
	At time.Time `json:"at"`
	// Text is the person's words, or what the tool returned. Session.Erase
	// removes it.
	Text string `json:"text,omitempty"`
}

// UnknownCallOutcome is what an answer says. Its values are text, stable
// on the wire.
type UnknownCallOutcome string

// The outcomes of an unknown call.
const (
	// UnknownCallDone: it took effect.
	UnknownCallDone UnknownCallOutcome = journal.ResolvedDone
	// UnknownCallNotDone: it did not, says a person.
	UnknownCallNotDone UnknownCallOutcome = journal.ResolvedNotDone
	// UnknownCallFailed: the tool itself reported an error.
	UnknownCallFailed UnknownCallOutcome = engine.UnknownFailed
)

// unknownCallOf is u, a call of the session v folds, as its record.
func unknownCallOf(v *engine.View, u engine.UnknownInfo) UnknownCall {
	out := UnknownCall{ID: u.Ref.ID(), Session: u.Ref.Session, Turn: u.Turn,
		Call:           core.ToolCallPart{ID: u.Call.Call, Name: u.Call.Name, Args: bytes.Clone(u.Call.Args)},
		IdempotencyKey: u.Call.Head.Key, StartedAt: u.Call.At, Copied: u.Copied, State: UnknownCallOpen}
	if p := v.Header.ParentSession(); p != "" {
		out.Parent = SessionKey{Namespace: v.Header.Namespace, ID: p}
	}
	if u.Origin != nil {
		out.CopiedFrom = u.Origin.ID()
	}
	if !u.Copied && !u.TookEffect {
		out.NotDoneFrom = notDoneFrom(u)
	}
	if a := u.Answer; a != nil {
		at := unknownAnswerOf(*a)
		out.Answer, out.State = &at, UnknownCallClosed
		if a.Row != 0 {
			out.State = UnknownCallWaiting
		}
	}
	for _, a := range u.Conflicts {
		out.Conflicts, out.State = append(out.Conflicts, unknownAnswerOf(a)), UnknownCallConflict
	}
	return out
}

// notDoneFrom is the first moment after u.NotDoneAfter on a store's clock,
// which counts milliseconds.
func notDoneFrom(u engine.UnknownInfo) time.Time {
	return u.NotDoneAfter.Truncate(time.Millisecond).Add(time.Millisecond)
}

func unknownAnswerOf(a engine.UnknownAnswer) UnknownCallAnswer {
	return UnknownCallAnswer{Outcome: UnknownCallOutcome(a.Outcome), By: Actor(a.By), At: a.At, Text: a.Text}
}

// UnknownCalls reads the session's calls whose outcome is or was unknown
// (UnknownCall): the open ones, those with an answer that waits, the
// closed ones and those in conflict; State tells them apart. First the
// session's own, on whatever branch, in the order they became unknown;
// then its children's, child by child in Children's order, each with
// Session the child and Parent this session, also of a child that has
// finished. A child gone (erased, deleted, unreadable) lists none. Close
// any of them through Storage.UnknownCall(ID).
//
// It costs one Stat of the session, one List of its children and one Stat
// per child, and for each session with an open call one inbox read and one
// Stat more. A failed read returns its error (ErrNotFound, ErrErased,
// ErrClosed, ctx's error, ErrDamaged), prefixed "thread: unknown calls
// of", and no calls.
func (s *Session) UnknownCalls(ctx context.Context) ([]UnknownCall, error) {
	const verb = "unknown calls"
	var (
		out []UnknownCall
		cc  engine.CallChildren
	)
	if err := s.read(ctx, verb, func(v *engine.View) error {
		out, cc = s.st.unknownCalls(v, nil), engine.CallChildrenOf(v)
		return nil
	}); err != nil {
		return nil, err
	}
	out, err := s.withWaiting(ctx, out)
	if err != nil {
		return nil, s.readError(ctx, verb, err)
	}
	see := func(v *engine.View, _ string) []UnknownCall { return s.st.unknownCalls(v, nil) }
	for d, err := range engine.DelegationsFrom(ctx, engine.Delegator{Store: s.st.views}, s.key, cc, see) {
		if err != nil {
			return nil, s.readError(ctx, verb, err)
		}
		c := s.st.Session(SessionKey{Namespace: s.key.Namespace, ID: d.Child})
		calls, err := c.withWaiting(ctx, d.Seen)
		switch {
		case errors.Is(err, ErrErased) || errors.Is(err, ErrNotFound): // gone since it was read
		case err != nil:
			return nil, s.readError(ctx, verb, err)
		default:
			out = append(out, calls...)
		}
	}
	return out, nil
}

func (st *Storage) unknownCalls(v *engine.View, rows []journal.InboxRow) []UnknownCall {
	var out []UnknownCall
	for _, u := range engine.UnknownCalls(v, rows, st.ttl) {
		out = append(out, unknownCallOf(v, u))
	}
	return out
}

// withWaiting is calls, the session's as its records alone tell them, with
// the answers that wait in its inbox: read again when one is open.
func (s *Session) withWaiting(ctx context.Context, calls []UnknownCall) ([]UnknownCall, error) {
	for _, c := range calls {
		if c.State != UnknownCallOpen {
			continue
		}
		rows, err := s.st.views.Inbox(ctx, s.key, 0)
		if err != nil {
			return nil, err
		}
		err = s.view(ctx, func(v *engine.View) error {
			calls = s.st.unknownCalls(v, rows)
			return nil
		})
		return calls, err
	}
	return calls, nil
}

// UnknownCallHandle is a reference to one unknown call by its ID
// (Storage.UnknownCall): it does no I/O when made and caches nothing; each
// verb reads or writes the store, in any process that holds a Storage over
// the session's store.
//
// Done and NotDone are a person's answer. Look in the outside system
// first: weft cannot check what you say. Any Actor the application lets
// through may give it, but never a session, a subagent or a model (the
// actors under "weft:" are refused). Each stores one inbox row and
// returns nil once it is durable; a Worker applies it at its next wake,
// and until then the call reads UnknownCallWaiting. The model then reads the
// answer, with the words as data: in place of the unknown outcome when it
// has not read that, else as a message. Neither verb starts a run: send a
// message when the agent is to go on at once.
//
// They are never signed, also where RequireSignedDecisions is set: who may
// answer is the application's check.
//
// An applied answer is final. Until then Done beats NotDone, because the
// other way could pay twice: a Done is taken while a NotDone waits, also
// the same Actor's, and the NotDone is kept as a note. Between equal
// answers the first one stored counts. The same Actor's same answer again
// is nil, also with other words (the first words stay), and writes nothing.
// Any other answer is ErrUnknownCallClosed, which names who answered, when
// and which answer. So an answer that got nil can still lose: WaitApplied
// says so, and Info tells later which one counts. To correct a wrong
// answer, tell the agent by a message; the record does not change.
//
// The tool itself may still answer, late. When its answer and a person's
// wait for the same wake, again the one that says the call took effect
// goes first, whichever came first:
//
//   - Done, and the tool reports an error or a denial of that attempt: Done
//     closes the call, and the tool's answer makes it UnknownCallConflict.
//     So Done is also taken while such an answer of the tool waits.
//   - Done or NotDone, and the tool reports success: the tool closes the
//     call as done, and the person's answer is kept as a note.
//   - NotDone, and the tool reports an error: the tool closes it as failed,
//     and the person's answer is kept as a note.
//
// So nil says that the answer is stored, not that it closed the call: a
// screen that shows "saved" should pass WaitApplied. An answer of the tool
// that comes after a wake applied the person's never replaces it: the state
// becomes UnknownCallConflict when the two do not agree.
//
// Its errors read `thread: <verb> of unknown call "<id>": <cause>` and
// never hold the words. A malformed ID wraps ErrBadInput; one that names
// no call of the Storage's sessions, ErrNotFound. A write through a
// Storage that no Worker runs from is ErrNoWorker, as for Send.
type UnknownCallHandle struct {
	st *Storage
	id string
}

// UnknownCall returns the handle of the call id names (UnknownCall.ID). It
// does no I/O: an id that names nothing fails at the handle's first verb.
func (st *Storage) UnknownCall(id string) *UnknownCallHandle {
	return &UnknownCallHandle{st: st, id: id}
}

// Info reads the call: open, waiting, closed or in conflict. A call whose
// outcome is known is ErrNotUnknown; a session erased ErrErased.
func (h *UnknownCallHandle) Info(ctx context.Context) (UnknownCall, error) {
	r, err := h.ref()
	if err != nil {
		return UnknownCall{}, h.fail("info", err)
	}
	var out UnknownCall
	if _, err = h.read(ctx, r, func(v *engine.View, u engine.UnknownInfo) { out = unknownCallOf(v, u) }); err != nil {
		return UnknownCall{}, h.fail("info", err)
	}
	return out, nil
}

// Done says that the call took effect. result is what the model reads of
// it ("refund re_123, 40 EUR"), 1 to 4,096 bytes; it is refused above
// that, never cut. It is taken at any time.
func (h *UnknownCallHandle) Done(ctx context.Context, result string, opts ...DecideOption) error {
	return h.fail("done", h.answer(ctx, journal.ResolvedDone, result, opts))
}

// NotDone says that the call did not take effect. reason says how you know
// ("no refund at the bank"), as Done's result.
//
// It can lead to a new payment without a question. The model reads that it
// may make the call again if it is still needed. That new call has a new
// IdempotencyKey, so the payment service does not see that it is the same
// payment; and it asks no person when the tool needs no approval, when an
// approval rule approves it, or when an "always" answer covers it (which
// only a tool with weft.AllowAlways takes).
//
// So it is refused before UnknownCall.NotDoneFrom, while the call may still
// take effect (ErrTooEarly, a *TooEarlyError with the time). Look in the
// outside system after that time, not only before it. Even then it is only
// likely that the call is over, never certain: NotDoneFrom says why. When
// the tool reports success after all, the call reads UnknownCallConflict.
//
// It is also refused for a call an earlier attempt of which took effect
// (ErrTookEffect) and for one a fork copied (ErrCopied). An imported
// session (Storage.Import) is no fork: its calls have Copied false and
// NotDone is taken, though the original, in the store it was exported
// from, may still run the call or have its own answer. Look there too.
func (h *UnknownCallHandle) NotDone(ctx context.Context, reason string, opts ...DecideOption) error {
	return h.fail("not done", h.answer(ctx, journal.ResolvedNotDone, reason, opts))
}

func (h *UnknownCallHandle) fail(verb string, err error) error {
	if err == nil {
		return nil
	}
	return verbError(`thread: `+verb+` of unknown call `+strconv.Quote(h.id), nil, err)
}

func (h *UnknownCallHandle) ref() (engine.UnknownRef, error) {
	r, err := engine.ParseUnknownID(h.id)
	if err != nil {
		return r, fmt.Errorf("%w: not an unknown call's ID: %w", ErrBadInput, err)
	}
	return r, nil
}

// errNoUnknownCall is the cause of an id that names no call of a session
// the Storage holds.
var errNoUnknownCall = journal.Errorf(journal.ErrNotFound, "no such call")

// read runs fn on the call r names: the waiting rows are read first, then
// the records, so that a row a wake applies in between is in the records.
// It returns the session's head.
func (h *UnknownCallHandle) read(ctx context.Context, r engine.UnknownRef, fn func(*engine.View, engine.UnknownInfo)) (head uint64, err error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	s := h.st.Session(r.Session)
	if err := s.use(); err != nil {
		return 0, err
	}
	rows, err := h.st.views.Inbox(ctx, s.key, 0)
	if err == nil {
		err = s.view(ctx, func(v *engine.View) error {
			u, step, ok := engine.UnknownCallOf(v, r, rows, h.st.ttl)
			switch {
			case !step:
				return errNoUnknownCall
			case !ok:
				return ErrNotUnknown
			}
			head = v.Head
			fn(v, u)
			return nil
		})
	}
	return head, ctxOverClosed(ctx, err)
}

// answerTries is how often answer reads the call again when it changed
// under it.
const answerTries = 3

// answer offers the person's answer outcome.
func (h *UnknownCallHandle) answer(ctx context.Context, outcome, text string, opts []DecideOption) error {
	c, err := h.st.decideOptions(opts)
	if err != nil {
		return err
	}
	r, err := h.ref()
	if err != nil {
		return err
	}
	if err := engine.CheckResolveText(text); err != nil {
		return err
	}
	s := h.st.Session(r.Session)
	if err := s.write(); err != nil {
		return err
	}
	for range answerTries {
		var u engine.UnknownInfo
		head, err := h.read(ctx, r, func(_ *engine.View, got engine.UnknownInfo) { u = got })
		if err != nil {
			return err
		}
		if a := u.Answer; a != nil && sameAnswer(*a, c.actor, outcome) {
			if a.Row == 0 || !c.wait {
				return nil
			}
			return h.applied(ctx, s, r, a.Row, a.At, head, outcome, c.actor)
		}
		if err := refusedAnswer(u, outcome, s.now().Truncate(time.Millisecond)); err != nil {
			return err
		}
		row, err := s.inboxRead().Resolve(ctx, r.Session, engine.Verified(string(c.actor)), r.Step, r.Attempt, outcome, text, h.st.ttl)
		switch {
		case errors.Is(err, journal.ErrConflict), err == nil && row.ConsumedBy != 0:
			continue // the rows changed since they were read, or a wake read this one
		case err != nil:
			return err
		}
		if err := refusedAnswer(u, outcome, row.At); err != nil {
			return err // the store's clock is behind this one: a worker will not take it
		}
		if !c.wait {
			return nil
		}
		return h.applied(ctx, s, r, row.Seq, row.At, head, outcome, c.actor)
	}
	return fmt.Errorf("%w: the call's answers changed while this one was given: try again", ErrConflict)
}

// sameAnswer reports that a is actor's answer outcome.
func sameAnswer(a engine.UnknownAnswer, actor Actor, outcome string) bool {
	return a.By != "" && a.By == string(actor) && a.Outcome == outcome
}

// refusedAnswer is why outcome, given at at, does not close u; nil when it
// does.
func refusedAnswer(u engine.UnknownInfo, outcome string, at time.Time) error {
	switch u.Refuses(outcome, at) {
	case engine.ResolveAnswered:
		return closedUnknown(*u.Answer)
	case engine.ResolveCopied:
		return fmt.Errorf("%w: say it in that session", ErrCopied)
	case engine.ResolveTookEffect:
		return ErrTookEffect
	case engine.ResolveTooEarly:
		return &TooEarlyError{NotBefore: notDoneFrom(u)}
	}
	return nil
}

// closedUnknown is the refusal of an answer to a call that has answer a:
// who, which and when, never the words.
func closedUnknown(a engine.UnknownAnswer) error {
	who, what := "the tool itself", "failed"
	if a.By != "" {
		who = strconv.Quote(a.By)
	}
	switch a.Outcome {
	case journal.ResolvedDone:
		what = "done"
	case journal.ResolvedNotDone:
		what = "not done"
	}
	waits := ""
	if a.Row != 0 {
		waits = " (a Worker has not applied it yet)"
	}
	return fmt.Errorf("%w: %s said %q at %s%s", ErrUnknownCallClosed, who, what, answerTime(a.At), waits)
}

// answerTime is t as the errors of this file write it: a store's clock
// counts milliseconds.
func answerTime(t time.Time) string { return t.UTC().Format("2006-01-02T15:04:05.000Z07:00") }

// applied waits until a wake has read the row of actor's answer outcome,
// offered at at, and says whether it closed the call (WaitApplied).
func (h *UnknownCallHandle) applied(ctx context.Context, s *Session, r engine.UnknownRef, row uint64, at time.Time, head uint64, outcome string, actor Actor) error {
	return s.rowRead(ctx, row, head, func(v *engine.View, recs []journal.StoredRecord) (bool, error) {
		applied, reason, ok := engine.ResolveOfRow(recs, row)
		if !ok || applied {
			return ok, nil
		}
		u, _, ok := engine.UnknownCallOf(v, r, nil, h.st.ttl)
		switch {
		case !ok:
			return true, ErrNotUnknown
		case u.Answer != nil && sameAnswer(*u.Answer, actor, outcome):
			return true, nil
		case u.Answer == nil && reason != engine.NoteResolveRefused:
			return true, fmt.Errorf("%w: a Worker of an older weft read it: update the Workers, then answer again", ErrNotApplied)
		}
		if err := refusedAnswer(u, outcome, at); err != nil {
			return true, err
		}
		return true, fmt.Errorf("%w: the Worker refused it (its LeaseTTL may be longer than this Storage's): read the call and answer again", ErrNotApplied)
	}, fmt.Errorf("%w: the Worker recorded nothing of it", ErrNotApplied))
}
