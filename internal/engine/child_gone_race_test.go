package engine_test

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// goneSteps is a store that stops between the two writes an Erase or
// Delete of child makes: the kick of its parent (an Offer from the
// child's reserved sender) and the Store.Erase or Store.Delete of the
// child. Whichever comes first closes between and blocks until release
// closes; with crash set, the Erase or Delete of child fails without
// writing, as a process dying there would.
type goneSteps struct {
	journal.Store
	child   journal.SessionKey
	crash   bool
	once    sync.Once
	between chan struct{}
	release chan struct{}
	order   []string
	mu      sync.Mutex
}

var errCrashed = errors.New("crashed between the kick and the delete")

func (g *goneSteps) step(name string) {
	g.mu.Lock()
	g.order = append(g.order, name)
	g.mu.Unlock()
	g.once.Do(func() {
		close(g.between)
		<-g.release
	})
}

func (g *goneSteps) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	r, err := g.Store.Offer(ctx, k, m)
	if m.From == ReservedSenderPrefix+g.child.ID {
		g.step("kick")
	}
	return r, err
}

func (g *goneSteps) Delete(ctx context.Context, k journal.SessionKey) error {
	if k != g.child {
		return g.Store.Delete(ctx, k)
	}
	if g.crash {
		return errCrashed
	}
	err := g.Store.Delete(ctx, k)
	g.step("delete")
	return err
}

func (g *goneSteps) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	if k != g.child {
		return g.Store.Erase(ctx, k, r)
	}
	if g.crash {
		return 0, time.Time{}, errCrashed
	}
	seq, at, err := g.Store.Erase(ctx, k, r)
	g.step("delete")
	return seq, at, err
}

// goneOnce fails unless the parent's step settled exactly once, on the
// pinned SUBAGENT_GONE text.
func goneOnce(t *testing.T, c *childEnv, step string) {
	t.Helper()
	res, ok := c.fold().Steps[step].Settled()
	if !ok || res.Status != journal.ToolError || string(res.Payload) != goldenGone {
		t.Fatalf("child step = %+v %v, want error %s", res, ok, goldenGone)
	}
	n := 0
	for _, r := range c.read() {
		if r.Step == step && r.Phase == journal.PhaseResult {
			n++
		}
	}
	if n != 1 {
		t.Fatalf("%d results for the child step, want one", n)
	}
}

// eraseRecord is an operator's erasure record.
func eraseRecord(id string) journal.Record {
	return journal.Record{ID: id, Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
}

// Erase and Delete of a child kick its parent before they erase
// or delete it, so a parent wake that runs between the two always sees
// the kick: its step settles on it and the child is never created again
// (it used to run on "not created yet" and create the deleted child
// again, whose answer was then dropped). The store stops between the two
// writes and the parent wakes there.
func TestChildGoneKickBeforeDelete(t *testing.T) {
	for _, b := range backends {
		for _, erase := range []bool{true, false} {
			name := b + "/delete"
			if erase {
				name = b + "/erase"
			}
			t.Run(name, func(t *testing.T) {
				c := newChildEnv(t, b)
				c.offer("m1", "delegate it")
				if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
					t.Fatal(err)
				}
				step, ck := c.childOf()
				g := &goneSteps{Store: c.store, child: ck, between: make(chan struct{}), release: make(chan struct{})}
				done := make(chan error, 1)
				go func() {
					if erase {
						done <- errors.Join(Erase(ctx, g, ck, eraseRecord("e1")))
					} else {
						done <- errors.Join(Delete(ctx, g, ck))
					}
				}()
				<-g.between
				if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
					t.Fatal(err)
				}
				close(g.release)
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				if g.order[0] != "kick" {
					t.Fatalf("writes = %v, want the kick first", g.order)
				}
				c.drive()
				goneOnce(t, c, step)
				want := 1 // the parent; an erased child stays listed, erased
				if erase {
					want = 2
				}
				if got := len(c.sessions()); got != want {
					t.Fatalf("%d sessions, want %d: the child was created again", got, want)
				}
			})
		}
	}
}

// A crash between the kick and the erase or delete leaves the
// parent settled (the kick is its answer for the step) and the child
// present; a later Erase or Delete finishes, the kick a repeat (no
// error, no second result).
func TestChildGoneCrashAfterKick(t *testing.T) {
	for _, b := range backends {
		for _, erase := range []bool{true, false} {
			name := b + "/delete"
			if erase {
				name = b + "/erase"
			}
			t.Run(name, func(t *testing.T) {
				c := newChildEnv(t, b)
				c.offer("m1", "delegate it")
				if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
					t.Fatal(err)
				}
				step, ck := c.childOf()
				g := &goneSteps{Store: c.store, child: ck, crash: true, between: make(chan struct{}), release: make(chan struct{})}
				close(g.release)
				var err error
				if erase {
					err = errors.Join(Erase(ctx, g, ck, eraseRecord("e1")))
				} else {
					err = errors.Join(Delete(ctx, g, ck))
				}
				if !errors.Is(err, errCrashed) {
					t.Fatalf("crashed run = %v, want %v", err, errCrashed)
				}
				if st, err := c.store.Stat(ctx, ck); err != nil || st.Status == journal.StatusErased {
					t.Fatalf("child after the crash: %+v, %v; want it present", st, err)
				}
				if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
					t.Fatal(err)
				}
				goneOnce(t, c, step)
				if erase {
					err = errors.Join(Erase(ctx, c.store, ck, eraseRecord("e2")))
				} else {
					err = errors.Join(Delete(ctx, c.store, ck))
				}
				if err != nil {
					t.Fatalf("the later run: %v", err)
				}
				c.drive()
				goneOnce(t, c, step)
				st, err := c.store.Stat(ctx, ck)
				switch {
				case erase && (err != nil || st.Status != journal.StatusErased):
					t.Fatalf("child after the later Erase: %+v, %v; want erased", st, err)
				case !erase && !errors.Is(err, journal.ErrNotFound):
					t.Fatalf("child after the later Delete: %+v, %v; want deleted", st, err)
				}
			})
		}
	}
}
