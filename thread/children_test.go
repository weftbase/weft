package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// childrenAll ranges s.Children to its end and returns what it yielded
// and the error it ended with.
func childrenAll(ctx context.Context, s *thread.Session) ([]thread.ChildInfo, error) {
	var out []thread.ChildInfo
	for c, err := range s.Children(ctx) {
		if err != nil {
			return out, err
		}
		out = append(out, c)
	}
	return out, nil
}

// mustChildren is childrenAll that fails the test on an error.
func mustChildren(t *testing.T, ctx context.Context, s *thread.Session) []thread.ChildInfo {
	t.Helper()
	out, err := childrenAll(ctx, s)
	if err != nil {
		t.Fatalf("Children: %v", err)
	}
	return out
}

// childrenRig serves "lead", whose model calls the sync subagent
// "research" (bound to "answerer", whose second child parks on an
// approval-gated tool) in its first two turns, and "payer",
// whose model calls an approval-gated tool, on a Storage over js.
type childrenRig struct {
	*subagentRig
	js              journal.Store
	answerer, payer *thread.Definition
}

func newChildrenRig(t *testing.T, js journal.Store, clock *threadtest.Clock) *childrenRig {
	t.Helper()
	call := func(id string) wefttest.Step {
		return wefttest.ToolCalls(wefttest.Call{ID: id, Name: "research", Args: `{"prompt":"when?"}`})
	}
	pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
	answerer, err := thread.Define("answerer", core.New(wefttest.Script(
		wefttest.Say("monday"), payCall(), wefttest.Say("done-a"), wefttest.Say("done-c"), wefttest.Say("done-t"), wefttest.Say("done-d")), pay))
	if err != nil {
		t.Fatal(err)
	}
	payer, err := thread.Define("payer", core.New(wefttest.Script(payCall()), pay))
	if err != nil {
		t.Fatal(err)
	}
	lead, err := thread.Define("lead", core.New(wefttest.Script(call("h1"), wefttest.Say("ok1"), call("h2"), wefttest.Say("ok2"))),
		thread.Subagent("research", "Research a question.", answerer, thread.ToolPolicy(core.NoApproval())))
	if err != nil {
		t.Fatal(err)
	}
	st := over(t, js, thread.WithClock(clock))
	w, err := thread.NewWorker(st, lead, payer)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(t.Context(), lead); err != nil {
		t.Fatal(err)
	}
	return &childrenRig{subagentRig: &subagentRig{ctx: t.Context(), clock: clock, st: st, worker: w, s: s}, js: js, answerer: answerer, payer: payer}
}

// delegation is a delegation's turn and its child session.
type delegation struct {
	turn  *thread.Turn
	child *thread.Session
}

// delegate delegates task to def under key, waits until the Worker is
// idle, and returns the turn and the child the delegation created.
func (r *childrenRig) delegate(t *testing.T, def *thread.Definition, key string) delegation {
	t.Helper()
	before := childrenOf(t, r.ctx, r.s)
	turn, err := r.s.Delegate(r.ctx, def, "task "+key, thread.IdempotencyKey(key))
	if err != nil {
		t.Fatalf("Delegate %s: %v", key, err)
	}
	threadtest.WaitIdle(t, r.worker)
	for _, id := range childrenOf(t, r.ctx, r.s) {
		if !slices.Contains(before, id) {
			return delegation{turn, r.st.Session(thread.SessionKey{Namespace: r.s.Key().Namespace, ID: id})}
		}
	}
	t.Fatalf("Delegate %s created no child", key)
	return delegation{}
}

// Children lists every child of a session, as one ChildInfo each: the
// model's subagent calls in the order the session recorded them, then the
// delegations by code in child-id order. Each says how its turn stands
// and, for a child session gone, how it went: erased, deleted (a subagent
// call's child deleted before it answered; a delegation's deleted child
// is no child any more), or
// unreadable by this build. A second process reading the same store
// with no Worker lists the same, and each value survives JSON.
func TestChildrenListsEveryChild(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		r := newChildrenRig(t, js, clock)
		r.send(t, "one")
		r.send(t, "two")
		calls := mustChildren(t, r.ctx, r.s)
		if len(calls) != 2 || calls[0].CallID != "h1" || calls[1].CallID != "h2" || calls[1].State != thread.TurnAwaitingApproval {
			t.Fatalf("children after two subagent calls = %+v, want the second awaiting its approval", calls)
		}
		if err := r.st.Session(calls[1].Key).Delete(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		del := map[string]delegation{}
		for _, c := range []struct {
			key string
			def *thread.Definition
		}{{"job-a", r.answerer}, {"job-b", r.payer}, {"job-c", r.answerer}, {"job-t", r.answerer}, {"job-d", r.answerer}} {
			del[c.key] = r.delegate(t, c.def, c.key)
		}
		if err := del["job-c"].child.Erase(r.ctx, thread.Actor("operator")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Fatalf("Erase: %v", err)
		}
		appendRaw(t, r.st, del["job-t"].child.Key().ID, 0, journal.Record{Kind: "future", Flags: journal.FlagCritical})
		if err := del["job-d"].child.Delete(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)

		got := mustChildren(t, r.ctx, r.s)
		byKey := map[string]thread.ChildInfo{}
		for _, c := range got {
			byKey[c.Key.ID] = c
		}
		if len(got) != 6 || len(byKey) != 6 {
			t.Fatalf("children = %+v, want six: two subagent calls and four delegations (the deleted one is no child any more)", got)
		}
		if got[0].CallID != "h1" || got[1].CallID != "h2" {
			t.Fatalf("order = %+v: want the subagent calls first, in record order", got)
		}
		ids := []string{got[2].Key.ID, got[3].Key.ID, got[4].Key.ID, got[5].Key.ID}
		if !slices.IsSorted(ids) {
			t.Fatalf("delegations in order %v, want child-id order", ids)
		}
		check := func(name string, c thread.ChildInfo, subagent, def, call string, state thread.TurnState, gone thread.ChildGone, stop string) {
			t.Helper()
			if c.Subagent != subagent || c.Definition != def || c.CallID != call || c.State != state || c.Gone != gone || c.Result != stop {
				t.Errorf("%s = %+v; want subagent %q, definition %q, call %q, state %s, gone %q, stop %q", name, c, subagent, def, call, state, gone, stop)
			}
			if c.Key.Namespace != r.s.Key().Namespace || c.Turn == "" {
				t.Errorf("%s = %+v; want the parent's namespace and a turn", name, c)
			}
		}
		check("h1", got[0], "research", "answerer", "h1", thread.TurnAnswered, "", "monday")
		check("h2 (deleted)", got[1], "research", "", "h2", thread.TurnUnknown, thread.ChildGoneNotFound, "")
		for key, want := range map[string]struct {
			def   string
			state thread.TurnState
			gone  thread.ChildGone
			stop  string
		}{
			"job-a": {"answerer", thread.TurnAnswered, "", "done-a"},
			"job-b": {"payer", thread.TurnAwaitingApproval, "", ""},
			"job-c": {"answerer", thread.TurnUnknown, thread.ChildGoneErased, ""},
			"job-t": {"answerer", thread.TurnUnknown, thread.ChildGoneTooNew, ""},
		} {
			c, ok := byKey[del[key].child.Key().ID]
			if !ok {
				t.Fatalf("%s not listed: %+v", key, got)
			}
			stop := want.stop
			if want.gone == thread.ChildGoneTooNew {
				stop = c.Result // the reason this build cannot read it
				if stop == "" {
					t.Errorf("%s: an unreadable child names no reason", key)
				}
			}
			check(key, c, "", want.def, "", want.state, want.gone, stop)
			if c.Turn != del[key].turn.ID() {
				t.Errorf("%s turn = %q, want the Delegate turn %q", key, c.Turn, del[key].turn.ID())
			}
		}
		if _, ok := byKey[del["job-d"].child.Key().ID]; ok {
			t.Errorf("a deleted delegation is listed: %+v", got)
		}
		b := byKey[del["job-b"].child.Key().ID]
		if len(b.ToolApprovals) != 1 || b.ToolApprovals[0].Call.Name != "pay" || b.ToolApprovals[0].Session != b.Key || b.ToolApprovals[0].Parent != r.s.Key() {
			t.Errorf("job-b approvals = %+v, want its one open approval", b.ToolApprovals)
		}
		a := byKey[del["job-a"].child.Key().ID]
		u, err := del["job-a"].child.Usage(r.ctx)
		if err != nil || a.Usage != u.Turns {
			t.Errorf("job-a usage = %+v, want the child's own %+v (%v)", a.Usage, u.Turns, err)
		}
		for _, c := range got {
			b, err := json.Marshal(c)
			if err != nil {
				t.Fatal(err)
			}
			var back thread.ChildInfo
			if err := json.Unmarshal(b, &back); err != nil || !reflect.DeepEqual(back, c) {
				t.Errorf("JSON round trip of %s = %+v, %v; want %+v", b, back, err, c)
			}
		}
		front := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		if other := mustChildren(t, r.ctx, front.Session(r.s.Key())); !reflect.DeepEqual(other, got) {
			t.Errorf("a second process lists %+v, want %+v", other, got)
		}
	})
}

// Children follows the iterator rule: a break stops it, a ctx ended
// before or during it ends it with one last element carrying ctx's
// error, a session never started is ErrNotFound, and ranging again reads
// again.
func TestChildrenIteratorRule(t *testing.T) {
	clock := newFakeClock()
	r := newChildrenRig(t, newMemJournal(), clock)
	r.send(t, "one")
	r.delegate(t, r.answerer, "job-a")
	n := 0
	for _, err := range r.s.Children(r.ctx) {
		if err != nil {
			t.Fatal(err)
		}
		n++
		break
	}
	if n != 1 {
		t.Fatalf("a break after the first yielded %d", n)
	}
	ctx, cancel := context.WithCancel(r.ctx)
	cancel()
	var errs []error
	for c, err := range r.s.Children(ctx) {
		if err == nil {
			t.Fatalf("a canceled ctx yielded %+v", c)
		}
		errs = append(errs, err)
	}
	if len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
		t.Fatalf("a canceled ctx ended with %v, want one context.Canceled", errs)
	}
	ctx, cancel = context.WithCancel(r.ctx)
	var seen int
	var last error
	for _, err := range r.s.Children(ctx) {
		if err != nil {
			last = err
			continue
		}
		seen++
		cancel()
	}
	cancel()
	if seen != 1 || !errors.Is(last, context.Canceled) {
		t.Fatalf("a ctx canceled after the first: %d yielded, then %v; want one, then context.Canceled", seen, last)
	}
	if _, err := childrenAll(r.ctx, r.st.Session(thread.SessionKey{ID: "nobody"})); !errors.Is(err, thread.ErrNotFound) || !strings.Contains(err.Error(), `thread: children of "nobody"`) {
		t.Fatalf("a session never started: %v, want ErrNotFound under the verb's prefix", err)
	}
	if a, b := mustChildren(t, r.ctx, r.s), mustChildren(t, r.ctx, r.s); len(a) != 2 || !reflect.DeepEqual(a, b) {
		t.Fatalf("ranging twice: %+v then %+v", a, b)
	}
}

// An erased parent yields what its records still hold of its children
// (each child erased with it), then ErrErased. A fork lists no child:
// the children of the session it was forked from were started by that
// session, and their lineage names it.
func TestChildrenOfErasedParentAndFork(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		r := newChildrenRig(t, open(t, clock.Now), clock)
		r.send(t, "one")
		r.delegate(t, r.answerer, "job-a")
		es := mustEntries(t, r.s)
		fork, err := r.s.Fork(r.ctx, es[len(es)-1].ID)
		if err != nil {
			t.Fatal(err)
		}
		if got := mustChildren(t, r.ctx, fork); len(got) != 0 {
			t.Fatalf("the fork lists %+v, want none", got)
		}
		if err := r.s.Erase(r.ctx, thread.Actor("operator")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Fatal(err)
		}
		got, err := childrenAll(r.ctx, r.s)
		if !errors.Is(err, thread.ErrErased) {
			t.Fatalf("an erased parent ended with %v, want ErrErased", err)
		}
		if len(got) != 2 {
			t.Fatalf("an erased parent yielded %+v, want its two children", got)
		}
		for _, c := range got {
			if c.Gone != thread.ChildGoneErased || c.State != thread.TurnUnknown || c.Turn == "" {
				t.Errorf("child of an erased parent = %+v, want erased", c)
			}
		}
	})
}

// A subagent call waiting for a MaxSubagents slot is listed queued, its
// child not created yet (no definition read, no approvals). Its child's
// turn cannot be cancelled through a handle on the child (the session
// does not exist: ErrNotFound); a cancel of the parent's turn settles
// the call canceled and its child is never created.
func TestChildrenQueuedForASlot(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		two := wefttest.ToolCalls(
			wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
			wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`})
		parent := core.New(wefttest.Script(two, wefttest.Say("never")))
		child := payingDef(t, payCall())
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, child, nil, []thread.DefineOption{thread.MaxSubagents(1)})
		turn := r.send(t, "start two")
		got := mustChildren(t, r.ctx, r.s)
		if len(got) != 2 {
			t.Fatalf("children = %+v, want both calls", got)
		}
		if c := got[0]; c.CallID != "h1" || c.State != thread.TurnAwaitingApproval || c.Definition != "researcher" || len(c.ToolApprovals) != 1 {
			t.Fatalf("first = %+v, want it running, awaiting its approval", c)
		}
		q := got[1]
		if q.CallID != "h2" || q.State != thread.TurnQueued || q.Gone != "" || q.Definition != "" || q.Turn == "" || len(q.ToolApprovals) != 0 {
			t.Fatalf("second = %+v, want it queued for a slot", q)
		}
		if _, err := r.st.Session(q.Key).Info(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("the queued call's child: %v, want it not created", err)
		}
		qt := r.st.Session(q.Key).Turn(q.Turn)
		if _, err := qt.State(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("State through the uncreated child: %v, want ErrNotFound", err)
		}
		if _, err := qt.Wait(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("Wait through the uncreated child: %v, want ErrNotFound", err)
		}
		if err := qt.Steer(r.ctx, core.User("hurry")); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("Steer through the uncreated child: %v, want ErrNotFound", err)
		}
		if err := qt.Cancel(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("Cancel through the uncreated child: %v, want ErrNotFound", err)
		}
		if err := turn.Cancel(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		got = mustChildren(t, r.ctx, r.s)
		if len(got) != 2 || got[1].State != thread.TurnCanceled || got[0].State != thread.TurnCanceled {
			t.Fatalf("after the parent's cancel = %+v, want both canceled", got)
		}
		if _, err := r.st.Session(q.Key).Info(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("the canceled call's child: %v, want it never created", err)
		}
	})
}

// A child a pool submitted under weft 0.27's predecessor (the agents-era
// fixture) is listed as a delegation by code.
func TestChildrenOfAgentsEraParent(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	lead := importFixture(t, ctx, st, "testdata/agents-era-lead.jsonl")
	ck := importFixture(t, ctx, st, "testdata/agents-era-child.jsonl")
	got := mustChildren(t, ctx, st.Session(lead))
	if len(got) != 1 {
		t.Fatalf("children = %+v, want the submitted one", got)
	}
	if c := got[0]; c.Key != ck || c.Subagent != "" || c.CallID != "" || c.Definition != "fixture-researcher" || c.State != thread.TurnAwaitingApproval || len(c.ToolApprovals) != 1 || c.Turn == "" {
		t.Fatalf("child = %+v", c)
	}
}

// callCount is a store that counts its read calls of every session.
type callCount struct {
	journal.Store
	mu                           sync.Mutex
	stats, reads, lists, inboxes int
}

func (c *callCount) count(n *int) {
	c.mu.Lock()
	*n++
	c.mu.Unlock()
}

func (c *callCount) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.count(&c.stats)
	return c.Store.Stat(ctx, k)
}

func (c *callCount) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.count(&c.reads)
	return c.Store.Read(ctx, k, after, limit)
}

func (c *callCount) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	c.count(&c.lists)
	return c.Store.List(ctx, q)
}

func (c *callCount) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.count(&c.inboxes)
	return c.Store.Inbox(ctx, k, limit)
}

// snapshot returns the counts and zeroes them.
func (c *callCount) snapshot() [4]int {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := [4]int{c.stats, c.reads, c.lists, c.inboxes}
	c.stats, c.reads, c.lists, c.inboxes = 0, 0, 0, 0
	return out
}

// Children of an unchanged session costs, through the Storage's cache,
// one Stat of the parent, one List of its lineage children and one Stat
// per child, no record read; a subagent call with no child adds one read
// of the parent's inbox and one Stat of the parent (its records again,
// cached), whatever the number of such calls. It polls nothing.
func TestChildrenCost(t *testing.T) {
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	clock := newFakeClock()
	cs := &callCount{Store: newMemJournal()}
	r := newChildrenRig(t, cs, clock)
	r.send(t, "one")
	for _, key := range []string{"job-a", "job-c", "job-t"} {
		r.delegate(t, r.answerer, key)
	}
	_ = mustChildren(t, r.ctx, r.s) // warm the cache
	cs.snapshot()
	if got := mustChildren(t, r.ctx, r.s); len(got) != 4 {
		t.Fatalf("children = %+v", got)
	}
	if got, want := cs.snapshot(), [4]int{1 + 4, 0, 1, 0}; got != want {
		t.Fatalf("Children of 4 children: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
	// Cold (a Storage that read nothing yet): the parent's and each
	// child's view reads its header (one List), its records and one more
	// Stat.
	cold := over(t, cs, thread.WithClock(clock)).Session(r.s.Key())
	cs.snapshot()
	if got := mustChildren(t, r.ctx, cold); len(got) != 4 {
		t.Fatalf("cold children = %+v", got)
	}
	if got, want := cs.snapshot(), [4]int{2 * (1 + 4), 1 + 4, 1 + (1 + 4), 0}; got != want {
		t.Fatalf("Children of 4 children, cold: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}

	two := wefttest.ToolCalls(
		wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"one"}`},
		wefttest.Call{ID: "h2", Name: "research", Args: `{"prompt":"two"}`},
		wefttest.Call{ID: "h3", Name: "research", Args: `{"prompt":"three"}`})
	qc := &callCount{Store: newMemJournal()}
	q := newSubagentRig(t, qc, clock, core.New(wefttest.Script(two)), payingDef(t, payCall()), nil, []thread.DefineOption{thread.MaxSubagents(1)})
	q.send(t, "start three")
	_ = mustChildren(t, q.ctx, q.s)
	qc.snapshot()
	if got := mustChildren(t, q.ctx, q.s); len(got) != 3 || got[1].State != thread.TurnQueued || got[2].State != thread.TurnQueued {
		t.Fatalf("children = %+v", got)
	}
	if got, want := qc.snapshot(), [4]int{1 + 3 + 1, 0, 1, 1}; got != want {
		t.Fatalf("Children of 1 child and 2 calls waiting for a slot: [Stats Reads Lists Inboxes] = %v, want %v", got, want)
	}
}

// kindEntries lists the entries of kind (and phase, when set) of s.
func kindEntries(t *testing.T, s *thread.Session, kind, phase string) []thread.Entry {
	t.Helper()
	var out []thread.Entry
	for _, e := range mustEntries(t, s) {
		if e.Kind == kind && (phase == "" || e.Phase == phase) {
			out = append(out, e)
		}
	}
	return out
}

// Code steers and cancels a child's turn through the turn the delegation
// returned: the records carry the write's Actor (the person), while the
// turn's start carries the parent session as its actor. A steer of an
// ended child turn is ErrTurnEnded and offers nothing; a steer offered
// while the turn was open that meets it ended starts no follow-up turn,
// in the child or in the parent.
func TestChildTurnSteerAndCancelByCode(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		r := newChildrenRig(t, js, clock)
		d := r.delegate(t, r.payer, "job-b")
		if err := d.turn.Steer(r.ctx, core.User("pay in euros"), thread.Actor("alice"), thread.IdempotencyKey("st1")); err != nil {
			t.Fatalf("Steer: %v", err)
		}
		threadtest.WaitIdle(t, r.worker)
		start := kindEntries(t, d.child, thread.KindTurn, thread.PhaseStart)
		steers := kindEntries(t, d.child, thread.KindSteer, "")
		if len(start) != 1 || start[0].Actor != "weft:s1" || len(steers) != 1 || steers[0].Actor != "alice" {
			t.Fatalf("turn start %+v, steers %+v: want the start from the parent, the steer from alice", start, steers)
		}
		// A front end with no Worker cancels, then steers, while the turn
		// is open: the cancel applies first, and the steer meets the turn
		// ended.
		front := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		turn := front.Session(d.child.Key()).Turn(d.turn.ID())
		if err := turn.Cancel(r.ctx, thread.Actor("bob")); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		if err := turn.Steer(r.ctx, core.User("too late"), thread.Actor("carol")); err != nil {
			t.Fatalf("Steer of the open turn: %v", err)
		}
		threadtest.WaitIdle(t, r.worker)
		if st, err := d.turn.State(r.ctx); err != nil || st != thread.TurnCanceled {
			t.Fatalf("State = %v, %v; want canceled", st, err)
		}
		cancels := kindEntries(t, d.child, thread.KindCancel, "")
		if len(cancels) == 0 || cancels[0].Actor != "bob" {
			t.Fatalf("cancels = %+v, want bob's", cancels)
		}
		if err := d.turn.Steer(r.ctx, core.User("after the end"), thread.Actor("dave")); !errors.Is(err, thread.ErrTurnEnded) {
			t.Fatalf("Steer of the ended turn: %v, want ErrTurnEnded", err)
		}
		threadtest.WaitIdle(t, r.worker)
		if n := len(kindEntries(t, d.child, thread.KindTurn, thread.PhaseStart)); n != 1 {
			t.Fatalf("the child holds %d turns, want its one: no follow-up", n)
		}
		if n := len(kindEntries(t, r.s, thread.KindTurn, thread.PhaseStart)); n != 0 {
			t.Fatalf("the parent holds %d turns, want none", n)
		}
		for _, e := range mustEntries(t, d.child) {
			if e.Actor == "dave" {
				t.Fatalf("the refused steer left %+v", e)
			}
		}
	})
}

// One turn, one state: a delegation canceled before any wake started
// its turn reads TurnDropped from its handle and from ChildInfo.
func TestDelegationDroppedReadsDropped(t *testing.T) {
	clock := newFakeClock()
	js := newMemJournal()
	r := newChildrenRig(t, js, clock)
	front := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
	turn, err := front.Session(r.s.Key()).Delegate(r.ctx, r.payer, "pay", thread.IdempotencyKey("job-x"))
	if err != nil {
		t.Fatal(err)
	}
	if err := turn.Cancel(r.ctx); err != nil {
		t.Fatal(err)
	}
	ck := thread.SessionKey{ID: mustChildren(t, r.ctx, r.s)[0].Key.ID}
	if _, err := r.worker.Wake(r.ctx, ck); err != nil {
		t.Fatal(err)
	}
	st, err := turn.State(r.ctx)
	if err != nil || st != thread.TurnDropped {
		t.Fatalf("the handle's State = %v, %v; want dropped", st, err)
	}
	for _, c := range mustChildren(t, r.ctx, r.s) {
		if c.Turn == turn.ID() && c.State != st {
			t.Fatalf("ChildInfo = %+v, want the handle's state %v", c, st)
		}
	}
}

// A subagent call whose child intent is recorded and that ends without a
// child is listed in Children, its child never created, with how it
// ended: refused by a deny grant, or answered by the parent agent's tool
// middleware (a queued call whose tool is gone: TestQueuedCallWhoseToolIsGone,
// TestPoolEraQueuedCallWhoseToolIsGone). A call that ends at its
// approval (a rule's or a person's deny, an expiry, a cancel while it
// waits) has no child intent, and nothing in the parent's records tells
// it was a subagent's: Children does not list it.
func TestChildrenListsSubagentCallsEndedWithoutAChild(t *testing.T) {
	answer := func(next core.ToolCaller) core.ToolCaller {
		return func(context.Context, core.ToolCallPart) (string, error) { return "from the cache", nil }
	}
	cases := []struct {
		row    string
		hopts  []thread.SubagentOption
		dopts  []thread.DefineOption
		agent  []core.Option
		grant  bool
		decide func(t *testing.T, r *subagentRig, a thread.ToolApproval, turn *thread.Turn)
		state  thread.TurnState
		stop   string
	}{
		{row: "grant denied", grant: true, state: thread.TurnFailed, stop: "no research"},
		{row: "middleware answered", agent: []core.Option{core.WrapTools(answer)}, state: thread.TurnAnswered, stop: "from the cache"},
	}
	for _, c := range cases {
		t.Run(c.row, func(t *testing.T) {
			clock := newFakeClock()
			parent := core.New(wefttest.Script(researchCall("ship date"), wefttest.Say("done")), c.agent...)
			r := newSubagentRig(t, newMemJournal(), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("found")}), c.hopts, c.dopts)
			if c.grant {
				if _, err := r.s.Grant(r.ctx, thread.Grant{Tool: "research", Deny: true, Reason: "no research"}, thread.IdempotencyKey("g1")); err != nil {
					t.Fatal(err)
				}
			}
			turn := r.send(t, "when?")
			if c.decide != nil {
				res, err := turn.Wait(r.ctx)
				if err != nil || len(res.ToolApprovals) != 1 {
					t.Fatalf("turn = %+v, %v; want the call's approval", res, err)
				}
				c.decide(t, r, res.ToolApprovals[0], turn)
				threadtest.WaitIdle(t, r.worker)
			}
			got := mustChildren(t, r.ctx, r.s)
			if len(got) != 1 || got[0].Subagent != "research" || got[0].CallID != "h1" || got[0].State != c.state || !strings.Contains(got[0].Result, c.stop) || got[0].StopReason != "" {
				t.Fatalf("children = %+v, want the call %v (%q)", got, c.state, c.stop)
			}
			if _, err := r.st.Session(got[0].Key).Info(r.ctx); !errors.Is(err, thread.ErrNotFound) {
				t.Fatalf("the call's child = %v, want never created", err)
			}
		})
	}
}
