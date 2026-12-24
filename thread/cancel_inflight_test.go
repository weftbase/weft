package thread_test

import (
	"context"
	"errors"
	"iter"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// startedModel is a model that tells each call's start on started.
type startedModel struct {
	core.Model
	started chan struct{}
}

func (m startedModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.started <- struct{}{}
	return m.Model.Stream(ctx, req)
}

// opsStore counts every store call.
type opsStore struct {
	journal.Store
	n atomic.Int64
}

func (o *opsStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	o.n.Add(1)
	return o.Store.Stat(ctx, k)
}

func (o *opsStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	o.n.Add(1)
	return o.Store.Read(ctx, k, after, limit)
}

func (o *opsStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	o.n.Add(1)
	return o.Store.Inbox(ctx, k, limit)
}

func (o *opsStore) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	o.n.Add(1)
	return o.Store.Renew(ctx, k, token, ttl)
}

func (o *opsStore) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	o.n.Add(1)
	return o.Store.Append(ctx, k, c, b)
}

// A cancel of a turn whose model call is in flight stops the call: the
// turn ends canceled and the wake returns, whether the cancel is
// offered through the Worker's Storage (told at once) or through
// another (told at the wake's next lease renewal), and so does a
// message that interrupts the turn. While nothing is offered the wait
// costs no store call.
func TestACancelStopsAModelCallInFlight(t *testing.T) {
	for _, c := range []struct {
		name  string
		other bool // offered through another Storage
		end   func(ctx context.Context, st *thread.Storage, k thread.SessionKey, turn string) error
		want  thread.TurnState
	}{
		{"cancel", false, func(ctx context.Context, st *thread.Storage, k thread.SessionKey, turn string) error {
			return st.Session(k).Turn(turn).Cancel(ctx)
		}, thread.TurnCanceled},
		{"cancel_from_another_storage", true, func(ctx context.Context, st *thread.Storage, k thread.SessionKey, turn string) error {
			return st.Session(k).Turn(turn).Cancel(ctx)
		}, thread.TurnCanceled},
		{"interrupt", false, func(ctx context.Context, st *thread.Storage, k thread.SessionKey, _ string) error {
			_, err := st.Session(k).Send(ctx, core.User("stop"), thread.BusyInterrupt)
			return err
		}, thread.TurnCanceled},
	} {
		t.Run(c.name, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				ctx := context.Background()
				clock := newFakeClock()
				ops := &opsStore{Store: open(t, clock.Now)}
				back := over(t, ops, thread.WithClock(clock))
				front := over(t, ops, thread.WithClock(clock), thread.ExternalWorkers())
				model := startedModel{Model: wefttest.Script(wefttest.Hang(), wefttest.Say("next")), started: make(chan struct{}, 4)}
				def := mustDefine(t, core.New(model, core.Name("hang")))
				w := mustWorker(t, back, def)
				k := thread.SessionKey{ID: "h1"}
				if _, err := back.Session(k).Start(ctx, def); err != nil {
					t.Fatal(err)
				}
				turn, err := back.Session(k).Send(ctx, core.User("go"))
				if err != nil {
					t.Fatal(err)
				}
				woke := make(chan error, 1)
				go func() {
					_, err := w.Wake(ctx, k)
					woke <- err
				}()
				<-model.started
				// While the call hangs the wake waits on its lease renewal
				// alone: no timer of the clock comes before it, so nothing
				// calls the store until the clock reaches it.
				before := ops.n.Load()
				renew := clock.Now().Add(thread.DefaultLeaseTTL / 2)
				waitTimer(t, clock, renew)
				for _, at := range clock.Pending() {
					if at.Before(renew) {
						t.Fatalf("a timer armed at +%v, before the lease renewal at +%v: the hung call's wait polls", at.Sub(clock.Now()), renew.Sub(clock.Now()))
					}
				}
				if got := ops.n.Load() - before; got != 0 {
					t.Fatalf("%d store calls while the model call hung, want none", got)
				}
				via := back
				if c.other {
					via = front
				}
				if err := c.end(ctx, via, k, turn.ID()); err != nil {
					t.Fatal(err)
				}
				if c.other {
					clock.Advance(thread.DefaultLeaseTTL/2 + time.Second) // the wake's next renewal
				}
				select {
				case err := <-woke:
					if err != nil {
						t.Fatalf("Wake = %v", err)
					}
				case <-time.After(5 * time.Second):
					t.Fatal("the wake did not return: the model call was not stopped")
				}
				res, err := turn.Wait(ctx)
				// The turn ran (its model call started): it reads canceled
				// as a cancel between steps does, not "never ran".
				if res.State != c.want || !errors.Is(err, thread.ErrCanceled) || errors.Is(err, thread.ErrNotRun) {
					t.Fatalf("Wait = %v, %v; want %v, ErrCanceled without ErrNotRun", res.State, err, c.want)
				}
			})
		})
	}
}
