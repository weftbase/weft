package thread_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// delegateRig is one process serving "lead" (the parent) and
// "researcher" (the definition code delegates to) on a Storage over the
// test's store, with session "s1" of lead started.
type delegateRig struct {
	ctx        context.Context
	js         journal.Store
	st         *thread.Storage
	worker     *thread.Worker
	s          *thread.Session
	lead, kid  *thread.Definition
	researcher *wefttest.Model
}

// newDelegateRig serves lead and a researcher answering answers on a
// Storage over js, and starts "s1".
func newDelegateRig(t *testing.T, js journal.Store, answers ...wefttest.Step) *delegateRig {
	t.Helper()
	ctx := t.Context()
	st := over(t, js)
	lead, err := thread.Define("lead", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	model := wefttest.Script(answers...)
	kid, err := thread.Define("researcher", core.New(model))
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, lead, kid)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, lead); err != nil {
		t.Fatal(err)
	}
	return &delegateRig{ctx: ctx, js: js, st: st, worker: w, s: s, lead: lead, kid: kid, researcher: model}
}

// childrenOf lists the parent's child sessions.
func childrenOf(t *testing.T, ctx context.Context, s *thread.Session) []string {
	t.Helper()
	var ids []string
	for c, err := range s.Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		ids = append(ids, c.Key.ID)
	}
	return ids
}

// A delegation is a turn in a child session: Delegate returns its Turn,
// whose Wait reads the child's answer. The child id comes from the
// parent and the key: a retry with the same key, from this process or
// from another with no definition and no Worker, returns a Turn on the
// same child and creates nothing new; the same key with another
// definition or another task is ErrConflict.
func TestDelegateRetryIsTheSameChild(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		js := open(t, time.Now)
		r := newDelegateRig(t, js, wefttest.Say("found"))
		turn, err := r.s.Delegate(r.ctx, r.kid, "survey vendors", thread.IdempotencyKey("job-42"))
		if err != nil {
			t.Fatalf("Delegate: %v", err)
		}
		res, err := turn.Wait(r.ctx)
		if err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "found" {
			t.Fatalf("Wait = %+v, %v; want the child's answer", res, err)
		}
		kids := childrenOf(t, r.ctx, r.s)
		if len(kids) != 1 {
			t.Fatalf("children = %v, want one", kids)
		}
		info, err := r.st.Session(thread.SessionKey{ID: kids[0]}).Info(r.ctx)
		if err != nil || info.Definition != "researcher" || info.Parent.ID != "s1" {
			t.Fatalf("child info = %+v, %v", info, err)
		}
		// Another process: no Worker, no definition on the handle.
		front := over(t, js, thread.ExternalWorkers())
		again, err := front.Session(thread.SessionKey{ID: "s1"}).Delegate(r.ctx, r.kid, "survey vendors", thread.IdempotencyKey("job-42"))
		if err != nil {
			t.Fatalf("retried Delegate: %v", err)
		}
		if again.ID() != turn.ID() {
			t.Fatalf("retry turn %q, want %q", again.ID(), turn.ID())
		}
		if res, err := again.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "found" {
			t.Fatalf("retried Wait = %+v, %v", res, err)
		}
		threadtest.WaitIdle(t, r.worker)
		if got := childrenOf(t, r.ctx, r.s); len(got) != 1 || got[0] != kids[0] {
			t.Fatalf("children after the retry = %v, want %v", got, kids)
		}
		if n := len(r.researcher.Requests()); n != 1 {
			t.Fatalf("the child's model was called %d times, want once", n)
		}
		other, err := thread.Define("analyst", core.New(wefttest.Script()))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.Delegate(r.ctx, other, "survey vendors", thread.IdempotencyKey("job-42")); !errors.Is(err, thread.ErrConflict) {
			t.Fatalf("same key, another definition: %v, want ErrConflict", err)
		}
		if _, err := r.s.Delegate(r.ctx, r.kid, "something else", thread.IdempotencyKey("job-42")); !errors.Is(err, thread.ErrConflict) ||
			!strings.HasSuffix(err.Error(), "the IdempotencyKey was used before for a delegate with other content") {
			t.Fatalf("same key, another task: %v, want ErrConflict naming the key", err)
		}
		if got := childrenOf(t, r.ctx, r.s); len(got) != 1 {
			t.Fatalf("children after the conflicts = %v, want one", got)
		}
	})
}

// Delegate takes two CommandOptions: IdempotencyKey, required and used,
// and Actor, kept as the child's creator (SessionInfo.CreatedBy; none
// without one, Actor("") included, on a Storage that names none).
func TestDelegateOptions(t *testing.T) {
	ctx := t.Context()
	r := newDelegateRig(t, newMemJournal())
	for _, c := range []struct {
		name string
		opts []thread.CommandOption
		by   string
	}{
		{"IdempotencyKey", []thread.CommandOption{thread.IdempotencyKey("k1")}, ""},
		{"empty Actor", []thread.CommandOption{thread.IdempotencyKey("k2"), thread.Actor("")}, ""},
		{"Actor", []thread.CommandOption{thread.IdempotencyKey("k3"), thread.Actor("alice")}, "alice"},
		{"Actor first", []thread.CommandOption{thread.Actor("alice"), thread.IdempotencyKey("k4")}, "alice"},
	} {
		before := childrenOf(t, ctx, r.s)
		if _, err := r.s.Delegate(ctx, r.kid, "task", c.opts...); err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		after := childrenOf(t, ctx, r.s)
		if len(after) != len(before)+1 {
			t.Fatalf("%s: %d children → %d; want a child", c.name, len(before), len(after))
		}
		var child string
		for _, id := range after {
			if !slices.Contains(before, id) {
				child = id
			}
		}
		info, err := r.st.Session(thread.SessionKey{ID: child}).Info(ctx)
		if err != nil || info.CreatedBy != c.by {
			t.Errorf("%s: the child's CreatedBy %q, %v; want %q", c.name, info.CreatedBy, err, c.by)
		}
	}
}

// Delegate refuses, before any write: no IdempotencyKey, a key outside
// its grammar, a nil definition; and a process with no Worker on its
// Storage and no ExternalWorkers, with ErrNoWorker.
func TestDelegateRefusesBadInput(t *testing.T) {
	ctx := t.Context()
	r := newDelegateRig(t, newMemJournal())
	for _, c := range []struct {
		name string
		def  *thread.Definition
		opts []thread.CommandOption
		want error
	}{
		{"no key", r.kid, nil, thread.ErrBadInput},
		{"bad key", r.kid, []thread.CommandOption{thread.IdempotencyKey("no spaces")}, thread.ErrBadInput},
		{"nil definition", nil, []thread.CommandOption{thread.IdempotencyKey("k")}, thread.ErrBadInput},
	} {
		if _, err := r.s.Delegate(ctx, c.def, "task", c.opts...); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", c.name, err, c.want)
		}
	}
	if got := childrenOf(t, ctx, r.s); len(got) != 0 {
		t.Fatalf("children = %v, want none", got)
	}
	lone := over(t, r.js)
	if _, err := lone.Session(thread.SessionKey{ID: "s1"}).Delegate(ctx, r.kid, "task", thread.IdempotencyKey("k")); !errors.Is(err, thread.ErrNoWorker) {
		t.Fatalf("no Worker: %v, want ErrNoWorker", err)
	}
}

// crashStore is a process's store that crashes at one write of a
// delegation: before or after the child's create, or before or after
// the input's offer. After the crash every call fails.
type crashStore struct {
	journal.Store
	at string // "create-before", "create-after", "offer-before", "offer-after"

	mu   sync.Mutex
	dead bool
}

func (c *crashStore) gone() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dead
}

func (c *crashStore) die() {
	c.mu.Lock()
	c.dead = true
	c.mu.Unlock()
}

func (c *crashStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if c.gone() {
		return journal.Stat{}, errCrashed
	}
	return c.Store.Stat(ctx, k)
}

func (c *crashStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if c.gone() {
		return nil, errCrashed
	}
	return c.Store.Read(ctx, k, after, limit)
}

func (c *crashStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	switch {
	case c.gone():
		return journal.Header{}, errCrashed
	case c.at == "create-before":
		c.die()
		return journal.Header{}, errCrashed
	}
	out, err := c.Store.Create(ctx, h)
	if c.at == "create-after" {
		c.die()
		return journal.Header{}, errCrashed
	}
	return out, err
}

func (c *crashStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	switch {
	case c.gone():
		return journal.InboxRow{}, errCrashed
	case c.at == "offer-before":
		c.die()
		return journal.InboxRow{}, errCrashed
	}
	row, err := c.Store.Offer(ctx, k, m)
	if c.at == "offer-after" {
		c.die()
		return journal.InboxRow{}, errCrashed
	}
	return row, err
}

// A process that dies between any two writes of a delegation, or whose
// reply is lost after the last, leaves what a retry under the same key
// completes: another process's Delegate returns a Turn on the same child,
// whose input is offered once, and the child runs once.
func TestDelegateRetryAfterACrash(t *testing.T) {
	for _, at := range []string{"create-before", "create-after", "offer-before", "offer-after"} {
		t.Run(at, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				js := open(t, time.Now)
				r := newDelegateRig(t, js, wefttest.Say("found"))
				crashed := over(t, &crashStore{Store: js, at: at}, thread.ExternalWorkers())
				if _, err := crashed.Session(thread.SessionKey{ID: "s1"}).Delegate(r.ctx, r.kid, "survey", thread.IdempotencyKey("job-7")); !errors.Is(err, errCrashed) {
					t.Fatalf("the crashing Delegate: %v, want the crash", err)
				}
				turn, err := r.s.Delegate(r.ctx, r.kid, "survey", thread.IdempotencyKey("job-7"))
				if err != nil {
					t.Fatalf("retried Delegate: %v", err)
				}
				if res, err := turn.Wait(r.ctx); err != nil || res.Run.Text() != "found" {
					t.Fatalf("Wait = %+v, %v", res, err)
				}
				threadtest.WaitIdle(t, r.worker)
				kids := childrenOf(t, r.ctx, r.s)
				if len(kids) != 1 {
					t.Fatalf("children = %v, want one", kids)
				}
				st, err := js.Stat(r.ctx, thread.SessionKey{ID: kids[0]})
				if err != nil || st.InboxSeq != 1 {
					t.Fatalf("the child was offered %d rows, %v; want its one input", st.InboxSeq, err)
				}
				if n := len(r.researcher.Requests()); n != 1 {
					t.Fatalf("the child's model was called %d times, want once", n)
				}
			})
		})
	}
}

// A delegation to a definition no Worker serves is stored and never
// runs: its wake fails with ErrUnknownDefinition (ErrNotServable), and
// its turn stays queued.
func TestDelegateUnknownDefinition(t *testing.T) {
	r := newDelegateRig(t, newMemJournal())
	ghost, err := thread.Define("ghost", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	turn, err := r.s.Delegate(r.ctx, ghost, "haunt", thread.IdempotencyKey("g1"))
	if err != nil {
		t.Fatalf("Delegate: %v", err)
	}
	kids := childrenOf(t, r.ctx, r.s)
	if len(kids) != 1 {
		t.Fatalf("children = %v", kids)
	}
	if _, err := r.worker.Wake(r.ctx, thread.SessionKey{ID: kids[0]}); !errors.Is(err, thread.ErrUnknownDefinition) || !errors.Is(err, thread.ErrNotServable) {
		t.Fatalf("Wake of the child: %v, want ErrUnknownDefinition", err)
	}
	if st, err := turn.State(r.ctx); err != nil || st != thread.TurnQueued {
		t.Fatalf("State = %v, %v; want queued", st, err)
	}
}

// capStore reports parent's inbox as having taken its life's last row,
// and refuses every answer offered to it with the consumed-offers cap.
type capStore struct {
	journal.Store
	parent journal.SessionKey
}

func (c capStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := c.Store.Stat(ctx, k)
	if err == nil && k == c.parent {
		st.InboxSeq = journal.MaxConsumedOffers
	}
	return st, err
}

func (c capStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if k == c.parent {
		return journal.InboxRow{}, journal.CapConsumedOffers.Check(journal.MaxConsumedOffers + 1)
	}
	return c.Store.Offer(ctx, k, m)
}

// A parent that has taken the last inbox row of its life cannot take
// its child's answer: Delegate fails at once with the *CapError, and
// creates nothing.
func TestDelegateParentAtTheOfferCap(t *testing.T) {
	r := newDelegateRig(t, newMemJournal())
	full := over(t, capStore{Store: r.js, parent: r.s.Key()}, thread.ExternalWorkers())
	_, err := full.Session(r.s.Key()).Delegate(r.ctx, r.kid, "task", thread.IdempotencyKey("k"))
	if ce, ok := errors.AsType[*journal.CapError](err); !ok || ce.Cap != journal.CapConsumedOffers || !errors.Is(err, thread.ErrCap) {
		t.Fatalf("Delegate: %v, want the consumed-offers *CapError", err)
	}
	if got := childrenOf(t, r.ctx, r.s); len(got) != 0 {
		t.Fatalf("children = %v, want none", got)
	}
}

// A retried delegation names a child that exists already: at the
// consumed-offers cap its retry still returns the same Turn, the child
// running or answered; only a new key, whose child would answer an inbox
// with no room left, is the *CapError.
func TestDelegateRetryAtTheOfferCap(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		js := open(t, time.Now)
		r := newDelegateRig(t, js, wefttest.Say("found"))
		done, err := r.s.Delegate(r.ctx, r.kid, "survey vendors", thread.IdempotencyKey("done"))
		if err != nil {
			t.Fatal(err)
		}
		if res, err := done.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("Wait = %+v, %v", res, err)
		}
		idle, err := thread.Define("idle", core.New(wefttest.Script())) // no Worker serves it: its child stays running
		if err != nil {
			t.Fatal(err)
		}
		running, err := r.s.Delegate(r.ctx, idle, "wait", thread.IdempotencyKey("running"))
		if err != nil {
			t.Fatal(err)
		}
		full := over(t, capStore{Store: js, parent: r.s.Key()}, thread.ExternalWorkers()).Session(r.s.Key())
		for _, c := range []struct {
			key, task string
			def       *thread.Definition
			turn      *thread.Turn
		}{{"done", "survey vendors", r.kid, done}, {"running", "wait", idle, running}} {
			again, err := full.Delegate(r.ctx, c.def, c.task, thread.IdempotencyKey(c.key))
			if err != nil {
				t.Fatalf("retry of %q at the cap: %v, want its Turn", c.key, err)
			}
			if again.ID() != c.turn.ID() {
				t.Fatalf("retry of %q: turn %q, want %q", c.key, again.ID(), c.turn.ID())
			}
		}
		_, err = full.Delegate(r.ctx, r.kid, "another", thread.IdempotencyKey("new"))
		if ce, ok := errors.AsType[*journal.CapError](err); !ok || ce.Cap != journal.CapConsumedOffers {
			t.Fatalf("a new key at the cap: %v, want the consumed-offers *CapError", err)
		}
		if got := childrenOf(t, r.ctx, r.s); len(got) != 2 {
			t.Fatalf("children = %v, want the two delegated", got)
		}
	})
}

// A child whose answer meets its parent's consumed-offers cap drops it:
// its wake succeeds, and the child is not left due for it.
func TestDelegateAnswerDroppedAtTheOfferCap(t *testing.T) {
	ctx := t.Context()
	js := newMemJournal()
	front := over(t, js, thread.ExternalWorkers())
	lead, err := thread.Define("lead", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	kid, err := thread.Define("researcher", core.New(wefttest.Script(wefttest.Say("found"))))
	if err != nil {
		t.Fatal(err)
	}
	s := front.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, lead); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Delegate(ctx, kid, "task", thread.IdempotencyKey("k"))
	if err != nil {
		t.Fatal(err)
	}
	// The Worker that runs the child offers its answer to a parent at the cap.
	w, err := thread.NewWorker(over(t, capStore{Store: js, parent: s.Key()}), kid)
	if err != nil {
		t.Fatal(err)
	}
	ck := childrenOf(t, ctx, s)[0]
	if _, err := w.Wake(ctx, thread.SessionKey{ID: ck}); err != nil {
		t.Fatalf("Wake of the child: %v, want the answer dropped", err)
	}
	if res, err := turn.Wait(ctx); err != nil || res.Run.Text() != "found" {
		t.Fatalf("Wait = %+v, %v", res, err)
	}
	due, err := w.Due(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range due {
		if k.ID == ck {
			t.Fatalf("the child is due after its dropped answer: %v", due)
		}
	}
}

// newMemJournal is a memory store on the system clock.
func newMemJournal() journal.Store { return memstore.New(time.Now) }

// The turn Delegate returns takes the turn verbs in the child: a steer
// reaches the child's next model call, and a cancel ends the turn
// canceled.
func TestDelegateTurnVerbs(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		model := wefttest.Script(payCall(), wefttest.Say("paid, in euros"), payCall())
		pay := core.Tool("pay", "Pay.", func(context.Context, struct{}) (string, error) { return "paid", nil }, core.RequireApproval())
		child, err := thread.Define("researcher", core.New(model, pay))
		if err != nil {
			t.Fatal(err)
		}
		r := newSubagentRig(t, open(t, clock.Now), clock, core.New(wefttest.Script()), child, nil, nil)
		steered, err := r.s.Delegate(r.ctx, child, "pay the vendor", thread.IdempotencyKey("job-1"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if err := steered.Steer(r.ctx, core.User("pay in euros"), thread.IdempotencyKey("s1")); err != nil {
			t.Fatalf("Steer: %v", err)
		}
		kids := r.children(t)
		approveChild(t, r, kids[0])
		if res, err := steered.Wait(r.ctx); err != nil || res.Run.Text() != "paid, in euros" {
			t.Fatalf("steered Wait = %+v, %v", res, err)
		}
		reqs := model.Requests()
		last := reqs[len(reqs)-1].Messages
		if !slicesContainsText(last, "pay in euros") {
			t.Fatalf("the child's model was not shown the steer: %v", last)
		}
		canceled, err := r.s.Delegate(r.ctx, child, "pay again", thread.IdempotencyKey("job-2"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if err := canceled.Cancel(r.ctx); err != nil {
			t.Fatalf("Cancel: %v", err)
		}
		threadtest.WaitIdle(t, r.worker)
		if st, err := canceled.State(r.ctx); err != nil || st != thread.TurnCanceled {
			t.Fatalf("canceled State = %v, %v", st, err)
		}
	})
}

// slicesContainsText reports whether a message of msgs reads text.
func slicesContainsText(msgs []core.Message, text string) bool {
	for _, m := range msgs {
		if m.Text() == text {
			return true
		}
	}
	return false
}
