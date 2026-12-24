package engine

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
	"strings"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// The host side of delegation: what runs outside a session's lease to
// start a child session (Delegate) and to read a parent's children
// (Delegations, Usage). A delegation is a child session with a lineage
// naming its parent; everything read here comes from the journals, so
// nothing is lost with a process and nothing is kept between calls. A
// child is started by the parent's model calling a child tool
// (ChildTool, sync or Async; the parent's wake creates it, child.go) or
// by code (Delegate). A child answers its parent's inbox; the parent's
// journal keeps the answer as the call's `child` result or, for an Async
// call or a delegation by code, which no step awaits, as an inbox note
// on the step.
//
// This file reads sessions only through the Views (View, ViewAt,
// Follow, Remains) and the store's Stat, List and Inbox: never a record
// read or a fold of its own. make layering checks it
// (scripts/check-layering.sh).
//
// Depth 1: a child session never delegates, so there are no
// descendants beyond a parent's children and no nested approvals to
// mirror up to the parent (a child's approval is decided in the child's
// own inbox, Inbox.Decide). A Delegate from a child is ErrChildDepth.

// Delegator starts child sessions of the parents in Store and reads
// them. It holds no state of its own: a Delegator value is
// configuration, and any number of them, in any process, read and write
// the same delegations.
type Delegator struct {
	// Store is the sessions' store; a *Views (NewViews) keeps the folds
	// read between calls, any other store is read whole at each.
	Store journal.Store
	// Keyring resolves a parent's key_ref to its salt, as the worker's
	// does: Delegate mints a child session id with it (DelegatedChild).
	Keyring map[string][]byte
	// Clock gives a child session's creation time, recorded in the
	// header Delegate creates (ExtCreatedAt). Nil: the system's.
	Clock Clock
	// PromptUnused, when set, is told what Delegate leaves out for its type
	// of the values it gives a child, as Worker.PromptUnused is.
	PromptUnused func(prompt, why string, names []string)
}

// ChildState is where a delegation is, read from the child's journal:
// accepted → running ⇄ parked → one of done, failed, canceled, erased,
// deleted, unreadable.
type ChildState string

// The delegation states.
const (
	// ChildAccepted: the child is named (a child intent, or a delegation
	// by code) and the turn its parent started there has not begun.
	ChildAccepted ChildState = "accepted"
	// ChildRunning: the parent's turn in the child is open.
	ChildRunning ChildState = "running"
	// ChildParked: that turn waits for approval decisions only: every
	// call of it not settled waits on an open approval (turnParked).
	ChildParked ChildState = "parked"
	// ChildDone: the turn ended on the model's answer, or the host's
	// tool chain answered the call itself before its child existed
	// (Tool.Admit): Stop holds that answer, and no child exists.
	ChildDone ChildState = "done"
	// ChildFailed: the turn ended on an error, or the parent refused the
	// call before its child existed (over a count cap such as
	// journal.MaxOpenChildren, or a deny grant): Stop holds why.
	ChildFailed ChildState = "failed"
	// ChildCanceled: the turn was canceled, or the call was canceled
	// before its child existed.
	ChildCanceled ChildState = "canceled"
	// ChildDropped: the turn was canceled before it started: no model
	// step ran (the turn's own state reads the same).
	ChildDropped ChildState = "dropped"
	// ChildErased: the child session was erased (Store.Erase of the
	// child alone, or Erase of its parent): its records hold no answer
	// any more, and it never runs again. Its usage reads zero.
	ChildErased ChildState = "erased"
	// ChildDeleted: the child session was deleted (Store.Delete of the
	// child alone) before it answered, as its parent's records tell
	// (kickParent's gone answer: an inbox row, its note on an Async step,
	// or a sync step's SUBAGENT_GONE result): it never runs again. Its
	// usage reads zero.
	ChildDeleted ChildState = "deleted"
	// ChildUnreadable: this build cannot read the child session (a
	// header of another format, a newer critical record, a journal that
	// does not fold): how its delegation ended cannot be told, so it
	// counts as settled and holds no slot under MaxSubagents; Stop holds the
	// reason. A build that reads it reports its real state.
	ChildUnreadable ChildState = "unreadable"
)

// Settled reports whether the state is final: done, failed, canceled,
// erased, deleted or unreadable.
func (s ChildState) Settled() bool {
	switch s {
	case ChildDone, ChildFailed, ChildCanceled, ChildDropped, ChildErased, ChildDeleted, ChildUnreadable:
		return true
	}
	return false
}

// Receipt is what the journals hold of one delegation: the child session
// (the handle), the parent step that started it (a child call's step, or
// a delegation's), the model's call id for a call ("" for a delegation
// by code),
// its state, its stop text once settled (the answer when done, the cause
// otherwise), the stop reason of the child turn's last model answer once
// it ended ("" when the turn ended with none, or no child turn exists),
// and the usage of every model answer in the child.
type Receipt struct {
	Child      string
	Step       string
	Call       string
	State      ChildState
	Stop       string
	StopReason core.StopReason
	Usage      core.Usage
}

// Settled reports whether the receipt reached a final state.
func (r Receipt) Settled() bool { return r.State.Settled() }

// SessionUsage is a session's cost: its own turns, their model answers
// and the child runs their tool calls started (Turns, TurnUsage), its
// compaction summaries (Summaries), and its child sessions' (Delegated),
// never mixed; a fork's counts neither what it copied nor its origin's
// children (Usage) (AGENTS.md rule 13: a budget that must cover
// delegated work reads Delegated). Delegated counts what a child spent
// so far, settled or not, its summaries included: the tokens are spent.
type SessionUsage struct {
	Turns core.Usage
	// Summaries is the summarizers' usage of the compaction records on
	// every branch. Only a written compaction carries its usage: a
	// summary attempt that failed, was rejected or truncated and asked
	// again, or a provider-native attempt that fell back, is not
	// recorded and is not counted here.
	Summaries core.Usage
	Delegated core.Usage
}

// delegateStep is the parent step a delegation by code under key names: "s" and
// 32 hex of the key's SHA-256. No record carries it in the parent; it
// is the child's lineage step and the target of the child's answer, and
// no model step id starts with "s".
func delegateStep(key string) string {
	sum := sha256.Sum256([]byte("submit\x00" + key)) // the ids children already carry
	return "s" + hex.EncodeToString(sum[:])[:32]
}

// DelegatedChild is the id of the child session Delegate creates for a
// delegation under key from parent, whose salt is salt: an HMAC under
// the salt of the parent's id and the key's step (ChildSessionID), so a
// retry under the key, from any process with the parent's key
// material, names the same child, and no caller without the salt can
// create that session first.
func DelegatedChild(salt []byte, parent, key string) (string, error) {
	return ChildSessionID(salt, parent, delegateStep(key))
}

// Delegate hands task to a child session of parent and returns at once
// with the child's id and its lineage step: the child is created with its lineage, its id minted from the
// parent's salt and the delegation's step (delegateStep(key);
// DelegatedChild), and offered task from the parent's reserved-kind
// sender (startChild). The host's next wake of the child runs it; once
// its turn ends it answers the parent's inbox. key is the caller's: a
// repeat, from any process, finds the child the first call created
// (that call may have died between its writes) and offers the same row,
// so it creates nothing new; the same key with another task, or with a
// child that runs none of names, is journal.ErrConflict. names[0] is the
// definition the child runs, recorded in its header (ExtAgent), the
// others the names a child created earlier may record (its aliases); a
// first name outside journal.ValidAgentName's grammar ("" included) is
// journal.ErrBadID, and nothing is created. signed makes the child
// require signed decisions whatever its parent does (its flags only
// tighten). by is the caller's actor, the child's header's ExtCreatedBy
// ("" none); a repeat whose child exists keeps the first call's.
//
// prompt is the prompt of the definition, nil for none. The child's first
// message carries the values it declares, copied from parent's newest run
// on the current branch (State.valuesFor), one more read of parent; when a
// run could not start from them (a required one missing or of another
// type, over MaxValuesBytes) the error matches ErrPrompt and ErrInboxInput and
// nothing is written. No record keeps the copy but that message, so a
// repeat that finds it (inputHeld) takes it for its own, whatever
// parent's values are by then. With no prompt, or one that declares no
// value, parent is not read, and the message is looked for only when the
// store refused the offer as another one.
//
// Refused before any write: an empty key (ErrInboxInput); a parent that
// is itself a child session (ErrChildDepth: read from its header's
// lineage, so it needs no definition); a parent with no salt in Keyring
// (journal.ErrNoSalt); an erased parent (journal.ErrErased); a parent
// this build cannot read (Readable: journal.ErrSessionTooNew); and, for a
// child not created yet, a parent that has taken the last inbox row of
// its life (journal.MaxConsumedOffers), which could not take the child's
// answer: the consumed_offers *journal.CapError. A repeat whose child
// exists is not refused for it and returns that child (an answer that
// meets the cap later is dropped, answerParent). MaxSubagents never
// holds a delegation back, and its child does not count toward the
// bound.
func (p Delegator) Delegate(ctx context.Context, parent journal.SessionKey, key, task string, names []string, signed bool, by string, prompt *RunPrompt) (child, step string, err error) {
	if key == "" {
		return "", "", fmt.Errorf("%w: a delegation names no key", ErrInboxInput)
	}
	if len(names) == 0 {
		names = []string{""}
	}
	if err := journal.ValidAgentName(names[0]); err != nil {
		return "", "", fmt.Errorf("delegate from session %q: %w", parent.ID, err)
	}
	h, err := journal.ReadHeader(ctx, p.Store, parent)
	if err != nil {
		return "", "", err
	}
	if h.Lineage != nil {
		return "", "", fmt.Errorf("%w: session %q is a child of %q", ErrChildDepth, parent.ID, h.Lineage.ParentSession)
	}
	st, err := p.Store.Stat(ctx, parent)
	if err != nil {
		return "", "", err
	}
	if st.Status == journal.StatusErased {
		return "", "", fmt.Errorf("delegate from session %q: %w", parent.ID, journal.ErrErased)
	}
	if err := Readable(st); err != nil {
		return "", "", err
	}
	step = delegateStep(key)
	child, err = DelegatedChild(p.Keyring[h.KeyRef], parent.ID, key)
	if err != nil {
		return "", "", err
	}
	ck := journal.SessionKey{Namespace: parent.Namespace, ID: child}
	_, err = journal.ReadHeader(ctx, p.Store, ck)
	created := !errors.Is(err, journal.ErrNotFound)
	if err != nil && created {
		return "", "", err
	}
	if prompt != nil && len(prompt.Declares) == 0 {
		prompt = nil
	}
	if created && prompt != nil {
		if held, err := p.inputHeld(ctx, ck, parent.ID, step, task, names); held || err != nil {
			return child, step, err
		}
	}
	var values Values
	var other []string // left out of them
	if prompt != nil {
		if err := viewsOf(p.Store).ViewAt(ctx, parent, st, func(v *View) error {
			values, other = v.State.valuesFor(prompt)
			return nil
		}); err != nil {
			return "", "", err
		}
		if err := prompt.refuses(values, other); err != nil {
			return "", "", err
		}
	}
	input, err := inputPayload(core.User(task))
	if err == nil {
		input, err = valuesPayload(input, values)
	}
	if err != nil {
		return "", "", err
	}
	// The caps refuse only a child still to be created: a repeat returns
	// the child its first call created.
	if !created {
		if err := journal.CapConsumedOffers.Check(int64(st.InboxSeq) + 1); err != nil {
			return "", "", fmt.Errorf("delegate from session %q: its inbox could not take the child's answer: %w", parent.ID, err)
		}
		// Offer would refuse it too, but only once the child exists.
		if err := journal.CapInlineBytes.Check(int64(len(input))); err != nil {
			what := "the task"
			if len(values) > 0 {
				what = "the task with its values"
			}
			return "", "", fmt.Errorf("delegate from session %q: %s: %w", parent.ID, what, err)
		}
	}
	err = startChild(ctx, p.Store, p.Keyring, parent, h, step, child, names[0], names, signed, core.Usage{}, input, clockOr(p.Clock).Now(), by)
	if errors.Is(err, journal.ErrConflict) {
		// The same task with other values: a call at the same time read
		// parent before or after its values changed, or the definition had
		// a prompt when the first call came.
		if held, herr := p.inputHeld(ctx, ck, parent.ID, step, task, names); held && herr == nil {
			return child, step, nil
		}
	}
	if err != nil {
		return "", "", err
	}
	if len(other) > 0 && p.PromptUnused != nil {
		p.PromptUnused(prompt.Name, UnusedType, other)
	}
	return child, step, nil
}

// inputHeld reports whether ck, the child of a delegation from parent
// under step that exists, holds the delegation's message: in its inbox, or
// in its records, which are read after it, so that a row consumed
// meanwhile is found. One with another task than task, and a child that is
// not this delegation's (sameChild), is journal.ErrConflict.
func (p Delegator) inputHeld(ctx context.Context, ck journal.SessionKey, parent, step, task string, names []string) (bool, error) {
	if err := sameChild(ctx, p.Store, ck, parent, step, names); err != nil {
		return false, err
	}
	turn, err := ChildTurnID(parent, step)
	if err != nil {
		return false, err
	}
	rows, err := p.Store.Inbox(ctx, ck, 0)
	if err != nil {
		return false, err
	}
	var held *core.Message
	queued := func(qs []Queued) error {
		for _, q := range qs {
			if q.TurnID == turn {
				m, err := decodeInput(q.Input)
				if err != nil {
					return err
				}
				held = &m
			}
		}
		return nil
	}
	if err := queued(QueueOf(nil, rows)); err != nil {
		return false, err
	}
	if held == nil {
		if err := viewsOf(p.Store).View(ctx, ck, func(v *View) error {
			for _, t := range v.State.Turns {
				if t.ID == turn {
					held = &t.Input
				}
			}
			return queued(v.State.Queued)
		}); err != nil {
			return false, err
		}
	}
	if held == nil {
		return false, nil
	}
	was, err := inputPayload(*held)
	if err != nil {
		return false, err
	}
	if now, err := inputPayload(core.User(task)); err != nil {
		return false, err
	} else if !bytes.Equal(was, now) {
		return false, otherTask(ck)
	}
	return true, nil
}

// Delegation is one child of a parent as the journals hold it
// (Delegations): its receipt; Tool, the tool whose model call started it
// ("" for a delegation by code, and for a call whose parent's payloads
// are erased); Agent, the definition the child's header records (""
// when there is no header to read: not created yet, deleted, unreadable);
// Turn, the id of the turn the parent started in the child ("" for a
// child whose header cannot be read); and Seen, what Delegations' see
// returned in the child's view (zero when it read none).
type Delegation[T any] struct {
	Receipt
	Tool, Agent, Turn string
	Seen              T
}

// Delegations yields every child of parent through p, in Children's
// order, each as the journals hold it now: a child erased is
// ChildErased, one deleted ChildDeleted (a call's child; a delegation by
// code deleted is no child any more), one this build cannot read
// ChildUnreadable with the reason as Stop, a call settled with no child
// (refused, canceled, answered by the host's tool chain) as its step's
// result tells, and a call whose child is not created yet (waiting for a
// slot under MaxSubagents) ChildAccepted. see, when set, runs inside each
// child's view that is read, with the delegation's turn id; what it returns
// is the delegation's Seen, read in the same fold as its receipt.
//
// It reads parent's records through its view (an erased parent's as
// they remain, every child then reading erased, and ends with
// journal.ErrErased after the last), one List of its lineage children,
// and per child one Stat and the child's view at that Stat (a view not
// cached reads the child's header, one List, then its records and one
// more Stat); the first call child not found adds one read of parent's
// inbox and of its view. It checks ctx before each child, ending with
// ctx's error.
func Delegations[T any](ctx context.Context, p Delegator, parent journal.SessionKey, see func(v *View, turn string) T) iter.Seq2[Delegation[T], error] {
	return func(yield func(Delegation[T], error) bool) {
		refs, erased, err := p.delegationRefs(ctx, parent)
		if err != nil {
			yield(Delegation[T]{}, err)
			return
		}
		delegations(ctx, p, parent, refs, erased, see, yield)
	}
}

// CallChildren is the children a session's `child` intents name, as one
// read of its view holds them (CallChildrenOf): what DelegationsFrom
// lists beside the ones delegated by code; and the steps whose child's
// answer that read holds (answered).
type CallChildren struct {
	refs     []childRef
	answered map[string]bool
	open     bool
}

// CallChildrenOf is the children v's `child` intents name, with the
// steps v shows answered: a sync call settled other than `unknown` (its
// child's answer, or an end with no child), an Async call whose child's
// answer is kept on its step (ChildAnswered), and the step of a
// delegation by code whose child's answer v keeps as an inbox note (a
// note on a step no call of v holds). A turn whose answer is recorded
// has no open approval. It does no I/O.
func CallChildrenOf(v *View) CallChildren {
	cc := CallChildren{refs: childIntents(v.Records), answered: map[string]bool{}}
	for _, ref := range cc.refs {
		ts := v.State.Steps[ref.step]
		if ts == nil || len(ts.Intents) == 0 {
			continue
		}
		res, ok := ts.Settled()
		if ok && (ts.ChildAnswered || !ts.Current().Async && res.Status != journal.ToolUnknown) {
			cc.answered[ref.step] = true
		}
	}
	for _, rec := range v.Records {
		if rec.Kind == journal.KindInbox && rec.Phase == journal.PhaseNote && rec.Step != "" && v.State.Steps[rec.Step] == nil {
			cc.answered[rec.Step] = true
		}
	}
	return cc
}

// Open is cc without the children whose answer the read holds: a reader
// of open approvals (Session.ToolApprovals, Status) reads no settled
// child. DelegationsFrom on it leaves out the delegations by code
// answered too.
func (cc CallChildren) Open() CallChildren {
	out := CallChildren{answered: cc.answered, open: true}
	for _, ref := range cc.refs {
		if !cc.answered[ref.step] {
			out.refs = append(out.refs, ref)
		}
	}
	return out
}

// DelegationsFrom is Delegations of a parent whose records were read
// already, cc from that read (a parent not erased): it reads no view of
// parent for its calls, so a reader of the parent's own fold lists its
// children at no further Stat of it. With cc Open, a delegation by code
// whose answer the read holds is left out, and its child is not read.
func DelegationsFrom[T any](ctx context.Context, p Delegator, parent journal.SessionKey, cc CallChildren, see func(v *View, turn string) T) iter.Seq2[Delegation[T], error] {
	return func(yield func(Delegation[T], error) bool) {
		refs, err := p.delegated(ctx, parent, slices.Clone(cc.refs))
		if err != nil {
			yield(Delegation[T]{}, err)
			return
		}
		if cc.open {
			refs = slices.DeleteFunc(refs, func(r childRef) bool { return r.sub && cc.answered[r.step] })
		}
		delegations(ctx, p, parent, refs, false, see, yield)
	}
}

// CallsSeen runs see in the view of each child of cc's calls (no
// delegation by code: it makes no List) whose turn is read, and returns
// what it returned, in cc's order: one Stat per child, and the child's
// view at it (none for a child not created, gone or unreadable).
func CallsSeen[T any](ctx context.Context, p Delegator, parent journal.SessionKey, cc CallChildren, see func(v *View, turn string) T) ([]T, error) {
	var out []T
	for _, ref := range cc.refs {
		turn, err := ChildTurnID(parent.ID, ref.step)
		if err != nil {
			return nil, err
		}
		if _, _, err := p.readChild(ctx, parent, ref, func(v *View) { out = append(out, see(v, turn)) }); err != nil {
			return nil, err
		}
	}
	return out, nil
}

// delegations yields the delegation of each of refs, parent's children
// in Children's order (erased: parent erased, its refs read from the
// records that remain), then ErrErased for an erased parent.
func delegations[T any](ctx context.Context, p Delegator, parent journal.SessionKey, refs []childRef, erased bool, see func(v *View, turn string) T, yield func(Delegation[T], error) bool) {
	var err error
	var ends map[string]childEndState // the calls the parent settled with no child, read once
	for _, ref := range refs {
		if err := ctx.Err(); err != nil {
			yield(Delegation[T]{}, err)
			return
		}
		d := Delegation[T]{Tool: ref.tool, Agent: ref.agent}
		if ref.bad == "" {
			if d.Turn, err = ChildTurnID(parent.ID, ref.step); err != nil {
				yield(Delegation[T]{}, err)
				return
			}
		}
		var read bool
		d.Receipt, read, err = p.readChild(ctx, parent, ref, func(v *View) {
			if see != nil {
				d.Seen = see(v, d.Turn)
			}
		})
		if err != nil {
			yield(Delegation[T]{}, err)
			return
		}
		switch {
		case read || d.State != ChildAccepted:
		case erased:
			d.State = ChildErased // its parent's erasure ended it: no wake will create it
		case ref.sub:
			d.State = ChildDeleted
		default:
			if ends == nil {
				if ends, err = p.childlessEnds(ctx, parent, refs); err != nil {
					yield(Delegation[T]{}, err)
					return
				}
			}
			if e, ok := ends[ref.step]; ok {
				d.State, d.Stop = e.state, e.stop
			}
		}
		if !yield(d, nil) {
			return
		}
	}
	if erased {
		yield(Delegation[T]{}, journal.Errorf(journal.ErrErased, "session %q", parent.ID))
	}
}

// delegationRefs is parent's children in Children's order, each with the
// tool of its call and the agent its header records; erased reports a
// parent erased, whose records were read as they remain (Views.Remains).
func (p Delegator) delegationRefs(ctx context.Context, parent journal.SessionKey) (refs []childRef, erased bool, err error) {
	refs, err = p.callChildren(ctx, parent)
	if errors.Is(err, journal.ErrErased) {
		var recs []journal.StoredRecord
		if recs, err = viewsOf(p.Store).Remains(ctx, parent, 0); err != nil {
			return nil, false, err
		}
		refs, erased = childIntents(recs), true
	}
	if err != nil {
		return nil, false, err
	}
	refs, err = p.delegated(ctx, parent, refs)
	return refs, erased, err
}

// childEndState is how parent settled a call with no child.
type childEndState struct {
	state ChildState
	stop  string
}

// childlessEnds is, by step, how parent settled the calls among refs
// whose child is not found: a call's child deleted (goneAnswered), or a
// call settled without ever creating its child (refusedCall). A Stat
// cannot tell a call's child deleted, never to be created, or not created
// yet; the parent's records can. It reads parent's inbox, then its
// records (its view), once each: a row consumed after the inbox read is
// in the records read next.
func (p Delegator) childlessEnds(ctx context.Context, parent journal.SessionKey, refs []childRef) (map[string]childEndState, error) {
	rows, err := p.Store.Inbox(ctx, parent, 0)
	if err != nil {
		return nil, err
	}
	out := map[string]childEndState{}
	err = viewsOf(p.Store).View(ctx, parent, func(v *View) error {
		for _, ref := range refs {
			if ref.sub {
				continue
			}
			if goneAnswered(rows, v.Records, ref) {
				out[ref.step] = childEndState{state: ChildDeleted}
			} else if stop, ok := childlessAnswer(v.Records, ref); ok {
				out[ref.step] = childEndState{ChildFailed, stop}
			} else if state, stop := refusedCall(v.Records, ref); state != "" {
				out[ref.step] = childEndState{state, stop}
			}
		}
		return nil
	})
	return out, err
}

// A session's Usage is its cost: the usage of its own turns (their model
// answers and their tool calls' child runs), of
// its compaction summaries, and of its child sessions' (Delegated). A
// fork's is its own work only: Turns and Summaries leave out the records
// it copied from its origin (seq at or below the fork point), as
// Delegated leaves out the origin's children; the origin's Usage counts
// them. A reader takes UsageOf inside its view of the session, then
// UsageFrom.

// UsageView is what a session's Usage reads of its own fold: its own usage
// and the children its child intents name.
type UsageView struct {
	own   SessionUsage
	calls []childRef
	// answered are the steps whose child's answer the records hold.
	answered map[string]bool
}

// UsageOf reads the Usage part of view v: its own turns' (Turns)
// and compaction summaries (Summaries), a fork's copied records left
// out, and the children its child intents name. It does no I/O: a
// View's fn may call it.
func UsageOf(v *View) UsageView {
	var (
		u      SessionUsage
		copied uint64
	)
	if v.Header.ForkOf != nil {
		copied = v.Header.ForkOf.Seq
	}
	u.Turns = turnsUsage(v.State, copied)
	u.Summaries = summariesUsage(v.State, copied, 0)
	cc := CallChildrenOf(v)
	for i, ref := range cc.refs {
		if ts := v.State.Steps[ref.step]; ts != nil {
			cc.refs[i].spent = ts.childSpent
		}
	}
	return UsageView{own: u, calls: cc.refs, answered: cc.answered}
}

// UsageFrom is session k's Usage from uv, its own fold's part (UsageOf):
// it adds what k's children spent so far, settled or not: a child's own
// turns and summaries where it can be read, else (it is gone, or not
// created yet) what it reported with its answer to its call
// (ToolStep.childSpent), never both. A child delegated by code is no
// call: gone, it counts nothing. It reads one
// List of k's delegated children and, per child, its Stat and fold
// (ViewAt: no second Stat); a child not found costs its Stat alone, and
// the first one whose answer the records do not hold a read of k's inbox
// and view. Its store calls are O(children).
func (p Delegator) UsageFrom(ctx context.Context, k journal.SessionKey, uv UsageView) (SessionUsage, error) {
	refs, err := p.delegated(ctx, k, uv.calls)
	if err != nil {
		return SessionUsage{}, err
	}
	u := uv.own
	var waiting map[string]core.Usage // reports the records did not hold, read once
	for _, ref := range refs {
		var summaries core.Usage
		r, read, err := p.readChild(ctx, k, ref, func(v *View) { summaries = summariesUsage(v.State, 0, 0) })
		if err != nil {
			return SessionUsage{}, err
		}
		spent := r.Usage.Add(summaries)
		if !read {
			spent = ref.spent
			if !ref.sub && !uv.answered[ref.step] {
				if waiting == nil {
					if waiting, err = p.waitingReports(ctx, k, uv.calls); err != nil {
						return SessionUsage{}, err
					}
				}
				spent = waiting[ref.step]
			}
		}
		u.Delegated = u.Delegated.Add(spent)
	}
	return u, nil
}

// turnsUsage sums what every turn in st spent (turnUsage) in the records
// after seq copied (a fork's copied records; 0: none).
func turnsUsage(st *State, copied uint64) core.Usage {
	var u core.Usage
	for i := range st.Turns {
		u = u.Add(turnUsage(st, &st.Turns[i], copied))
	}
	return u
}

// childRef is one child session of a parent: its id, the parent step
// that started it, the model's call id and the call's tool ("" for a
// delegation by code), and the agent its header records ("" when
// unread).
type childRef struct {
	id, step, call, tool, agent string
	// bad is why the child's header cannot be read (List names it with
	// no header); "": readable.
	bad string
	// sub: a delegation by code, found by its header, so it existed
	// (Delegate creates the child before it returns): not found is
	// deleted.
	sub bool
	// spent is what the child reported it spent, in the records of its
	// step (UsageOf).
	spent core.Usage
}

// ErrUnreadableChild is returned by Erase for a child session of a
// parent (List's Parent filter names it) whose header this build cannot
// read: Erase cannot erase it. Stat gives the reason. Delegations reports
// such a child in state ChildUnreadable.
var ErrUnreadableChild = errors.New("a child session's header cannot be read")

// lineageChildren returns the entries of the sessions whose lineage names
// k as their parent, by List's Parent filter (no scan of the namespace):
// each with its header, or with none when this build cannot read it
// (unreadableHeader).
func lineageChildren(ctx context.Context, s journal.Store, k journal.SessionKey) ([]journal.ListEntry, error) {
	es, err := s.List(ctx, journal.ListQuery{Namespace: k.Namespace, Parent: k.ID})
	if err != nil {
		return nil, err
	}
	out := es[:0]
	for _, e := range es {
		if h := e.Header; h == nil || h.Lineage != nil && h.Lineage.ParentSession == k.ID {
			out = append(out, e)
		}
	}
	return out, nil
}

// unreadableHeader is the ErrUnreadableChild of entry e, a child of
// parent whose header List could not decode.
func unreadableHeader(e journal.ListEntry, parent string) error {
	return fmt.Errorf("%w: session %q (format %d) of parent %q", ErrUnreadableChild, e.Key.ID, e.Format, parent)
}

// childIntents returns the children the `child` intents among recs
// name, in seq order, except an intent a fork copied (its origin set):
// that child is the origin's (Fork).
func childIntents(recs []journal.StoredRecord) []childRef {
	var out []childRef
	for _, rec := range recs {
		if rec.Kind != journal.KindChild || rec.Phase != journal.PhaseIntent {
			continue
		}
		var h journal.ChildIntentHead
		if err := decodeHead(rec.Head, &h); err != nil || h.ChildSession == "" || h.Origin != nil {
			continue
		}
		var p intentPayload
		_ = json.Unmarshal(rec.Payload.Inline, &p) // the call id only; an erased payload has none
		out = append(out, childRef{id: h.ChildSession, step: rec.Step, call: p.Call, tool: p.Name})
	}
	return out
}

// callChildren returns the children parent's `child` intents name
// (childIntents), read from parent's view.
func (p Delegator) callChildren(ctx context.Context, parent journal.SessionKey) ([]childRef, error) {
	var out []childRef
	err := viewsOf(p.Store).View(ctx, parent, func(v *View) error {
		out = childIntents(v.Records)
		return nil
	})
	return out, err
}

// delegated is out, the children parent's child intents name, followed
// by the children delegated from parent by code (lineage), by id: the
// order Delegations yields. A delegation by code writes no record in the
// parent, so no journal orders it against the calls or the other
// delegations: the id order is stable, not the order of acceptance.
func (p Delegator) delegated(ctx context.Context, parent journal.SessionKey, out []childRef) ([]childRef, error) {
	es, err := lineageChildren(ctx, p.Store, parent)
	if err != nil {
		return nil, err
	}
	var subs []childRef
	for _, e := range es {
		i := slices.IndexFunc(out, func(r childRef) bool { return r.id == e.Key.ID })
		switch {
		case i >= 0 && e.Header != nil:
			out[i].agent = HeaderAgent(*e.Header)
		case i >= 0:
		case e.Header == nil:
			subs = append(subs, childRef{id: e.Key.ID, bad: unreadableHeader(e, parent.ID).Error(), sub: true})
		default:
			subs = append(subs, childRef{id: e.Key.ID, step: e.Header.Lineage.ParentStep, agent: HeaderAgent(*e.Header), sub: true})
		}
	}
	slices.SortFunc(subs, func(a, b childRef) int { return strings.Compare(a.id, b.id) })
	return append(out, subs...), nil
}

// refusedCall is the settled state of a call's delegation ref that the
// parent, whose records are recs, settled with no child: its step's
// applied result `error` or `denied` (ChildFailed) or `canceled`
// (ChildCanceled), with the result's text; an `ok` result other than
// the call's receipt line (the host's tool chain answered the call
// itself, Tool.Admit) ChildDone, with the result as stop; "" for no
// such result (none yet, or the receipt line: an Async call's receipt
// can come before its child exists).
func refusedCall(recs []journal.StoredRecord, ref childRef) (ChildState, string) {
	for _, rec := range recs {
		if rec.Step != ref.step || rec.Phase != journal.PhaseResult {
			continue
		}
		var h journal.ToolResultHead
		if decodeHead(rec.Head, &h) != nil || h.Late {
			continue
		}
		switch h.Status {
		case journal.ToolError, journal.ToolDenied:
			return ChildFailed, errorText(rec.Payload.Inline)
		case journal.ToolCanceled:
			return ChildCanceled, errorText(rec.Payload.Inline)
		case journal.ToolOK:
			if line, err := receiptLine(ref.id); err == nil && !bytes.Equal(rec.Payload.Inline, line) {
				return ChildDone, resultText(rec.Payload.Inline)
			}
		}
	}
	return "", ""
}

// resultText is the text of an `ok` result payload: a JSON string's
// value, any other payload as it is.
func resultText(payload []byte) string {
	var s string
	if json.Unmarshal(payload, &s) == nil {
		return s
	}
	return string(payload)
}

// goneAnswered reports whether the parent, whose inbox rows and records
// are rows and recs (the rows read first), holds the gone answer
// kickParent offered for the delegation ref: unconsumed in its inbox (a
// tool_result row from the child's reserved-kind sender for the step, a
// childEnd marked gone), kept as the step's NoteChild note (an Async
// step), or applied as the step's SUBAGENT_GONE result (a sync step).
// Only the step's holder can be the sender of that row, and only the
// writer writes the note and the result, after checking it.
func goneAnswered(rows []journal.InboxRow, recs []journal.StoredRecord, ref childRef) bool {
	from := sessionSender(ref.id).id
	for _, r := range rows {
		if r.Kind == RowToolResult && r.From == from && r.Target == ref.step && goneEnd(r.Payload) {
			return true
		}
	}
	for _, rec := range recs {
		if rec.Step != ref.step {
			continue
		}
		switch {
		case rec.Kind == journal.KindInbox && rec.Phase == journal.PhaseNote:
			var h journal.NoteHead
			if decodeHead(rec.Head, &h) == nil && childNote(h.Reason) && goneEnd(rec.Payload.Inline) {
				return true
			}
		case rec.Phase == journal.PhaseResult && goneResult(rec.Payload.Inline):
			return true
		}
	}
	return false
}

// childlessAnswer is the `error` answer kept on the Async call ref,
// whose child does not exist, as its step's NoteChild note (toolGone's:
// the call's tool was gone before its child was created), with its
// text; ok is false for none.
func childlessAnswer(recs []journal.StoredRecord, ref childRef) (stop string, ok bool) {
	for _, rec := range recs {
		if rec.Step != ref.step || rec.Kind != journal.KindInbox || rec.Phase != journal.PhaseNote {
			continue
		}
		var h journal.NoteHead
		var e childEnd
		if decodeHead(rec.Head, &h) == nil && childNote(h.Reason) && json.Unmarshal(rec.Payload.Inline, &e) == nil && e.Error != "" && !e.Gone {
			return e.Error, true
		}
	}
	return "", false
}

// goneEnd reports a childEnd marked gone (kickParent's payload).
func goneEnd(payload []byte) bool {
	var e childEnd
	return json.Unmarshal(payload, &e) == nil && e.Gone
}

// goneResult reports a child step's result payload that reads
// SUBAGENT_GONE (childErrorPayload of a gone answer).
func goneResult(payload []byte) bool {
	var e struct {
		Error string `json:"error"`
	}
	return json.Unmarshal(payload, &e) == nil && strings.HasPrefix(e.Error, CodeSubagentGone+":")
}

// Unreadable reports an error that comes from a session's own bytes, not
// from the store: a header of another format, a min_reader above this
// build, a corrupt or non-canonical record, a journal that does not fold
// (ErrDamaged) or holds a newer critical record (ErrUnsupported).
func Unreadable(err error) bool {
	for _, e := range []error{journal.ErrFormat, journal.ErrSessionTooNew, journal.ErrCorrupt, journal.ErrNotCanonical, ErrDamaged, ErrUnsupported} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// readChild reads the delegation ref of parent from the child's view
// (Stat first): its receipt, and read set when the child's fold was
// read; see, when set, runs inside that view. A child not created
// yet (not found) is accepted, not read; an erased one is ChildErased;
// one whose header or journal this build cannot read (unreadable) is
// ChildUnreadable with the reason as Stop: neither fails the read, so
// one such child never stops a reader or its parent's wake. Only the store's own errors (ErrSessionReplaced among them: the
// child changed life on every try) are returned.
func (p Delegator) readChild(ctx context.Context, parent journal.SessionKey, ref childRef, see func(*View)) (r Receipt, read bool, err error) {
	base := Receipt{Child: ref.id, Step: ref.step, Call: ref.call, State: ChildAccepted}
	settled := func(state ChildState, why string) (Receipt, bool, error) {
		r := base
		r.State, r.Stop = state, why
		return r, false, nil
	}
	if ref.bad != "" {
		return settled(ChildUnreadable, ref.bad)
	}
	ck := journal.SessionKey{Namespace: parent.Namespace, ID: ref.id}
	erased := func() bool {
		st, err := p.Store.Stat(ctx, ck)
		return err == nil && st.Status == journal.StatusErased
	}
	st, err := p.Store.Stat(ctx, ck)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return base, false, nil
	case err != nil && Unreadable(err):
		return settled(ChildUnreadable, err.Error())
	case err != nil:
		return Receipt{}, false, err
	case st.Status == journal.StatusErased:
		return settled(ChildErased, "")
	}
	r = base
	var rerr error // the receipt does not read: the child is unreadable
	err = viewsOf(p.Store).ViewAt(ctx, ck, st, func(v *View) error {
		if r, rerr = receiptOf(v.State, parent, ref); rerr != nil {
			return nil
		}
		if see != nil {
			see(v)
		}
		return nil
	})
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return base, false, nil // deleted since the Stat
	case errors.Is(err, journal.ErrErased):
		return settled(ChildErased, "")
	case err != nil && !Unreadable(err):
		return Receipt{}, false, err
	case err == nil:
		err = rerr
	}
	switch {
	case err != nil && erased(): // erased between the Stat and the read
		return settled(ChildErased, "")
	case err != nil:
		return settled(ChildUnreadable, err.Error())
	}
	return r, true, nil
}

// inputOffered reports whether child session ck of parent, read at head,
// holds the parent's input for delegation ref: queued in its fold
// (queued), or unconsumed in its inbox. A row consumed after the records
// were read shows as a head moved past head (Stat), and counts.
func (p Delegator) inputOffered(ctx context.Context, ck, parent journal.SessionKey, ref childRef, queued bool, head uint64) (bool, error) {
	turn, err := parentTurnID(&journal.Lineage{ParentSession: parent.ID, ParentStep: ref.step})
	if err != nil {
		return false, err
	}
	if queued {
		return true, nil
	}
	rows, err := p.Store.Inbox(ctx, ck, 0)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	key := RowMessage + ":" + strings.TrimPrefix(turn, "t:")
	if slices.ContainsFunc(rows, func(r journal.InboxRow) bool { return r.DedupeKey == key }) {
		return true, nil
	}
	st, err := p.Store.Stat(ctx, ck)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return false, nil
	case err != nil:
		return false, err
	}
	return st.HeadSeq > head, nil
}

// receiptOf is the receipt of delegation ref of parent read from st, the
// child's fold. A stop text that does not decode is ErrDamaged.
func receiptOf(st *State, parent journal.SessionKey, ref childRef) (Receipt, error) {
	r := Receipt{Child: ref.id, Step: ref.step, Call: ref.call, State: ChildAccepted}
	r.Usage = turnsUsage(st, 0) // a child is never a fork
	id, err := parentTurnID(&journal.Lineage{ParentSession: parent.ID, ParentStep: ref.step})
	if err != nil {
		return Receipt{}, err
	}
	var t *Turn
	for i := range st.Turns {
		if st.Turns[i].ID == id {
			t = &st.Turns[i]
		}
	}
	switch {
	case t == nil:
		return r, nil
	case !t.Ended:
		r.State = ChildRunning
		if turnParked(st, t) {
			r.State = ChildParked
		}
		return r, nil
	}
	_, payload, err := childAnswer(st, t)
	if err != nil {
		return Receipt{}, fmt.Errorf("%w: child %q answer: %w", ErrDamaged, ref.id, err)
	}
	if n := len(t.Models); n > 0 {
		r.StopReason = t.Models[n-1].Response.StopReason
	}
	switch t.Reason {
	case "":
		r.State = ChildDone
		if err := json.Unmarshal(payload, &r.Stop); err != nil {
			return Receipt{}, fmt.Errorf("%w: child %q answer: %w", ErrDamaged, ref.id, err)
		}
	case EndCanceled:
		r.State, r.Stop = ChildCanceled, errorText(payload)
		if st.Dropped[t.ID] && len(t.Models) == 0 {
			r.State = ChildDropped
		}
	default:
		r.State, r.Stop = ChildFailed, errorText(payload)
	}
	return r, nil
}

// errorText is the message of an `error` payload ({"error": ...}), or
// the payload itself when it holds none.
func errorText(payload []byte) string {
	var e struct {
		Error string `json:"error"`
	}
	if json.Unmarshal(payload, &e) == nil && e.Error != "" {
		return e.Error
	}
	return string(payload)
}
