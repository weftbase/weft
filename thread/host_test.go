package thread_test

import (
	"context"
	"errors"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A distributed worker: sessions run only when a
// Worker wakes them; Due lists the sessions with work, Wake runs one.
// Due and Wake replace format 7's ready callback and explicit recovery
// call. A key no session holds is acknowledged: nil, nothing to do.
func TestWorkerDueWake(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
		if _, err := s.Send(ctx, core.User("job")); err != nil {
			t.Fatal(err)
		}
		h := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(wefttest.Say("done")), core.Name("test-agent"))))
		due, err := h.Due(ctx)
		if err != nil || len(due) != 1 || due[0].ID != s.Key().ID {
			t.Fatalf("Due = %v, %v", due, err)
		}
		if again, err := h.Wake(ctx, due[0]); err != nil || again {
			t.Fatalf("Wake = %v, %v", again, err)
		}
		if got := contextTexts(s); !equalStrings(got, []string{"job", "done"}) {
			t.Errorf("Context = %v", got)
		}
		if due, err := h.Due(ctx); err != nil || len(due) != 0 {
			t.Errorf("Due after the wake = %v, %v", due, err)
		}
		if again, err := h.Wake(ctx, thread.SessionKey{ID: "s_missing"}); err != nil || again {
			t.Errorf("Wake of a missing session = %v, %v; want an acknowledgement", again, err)
		}
	})
}

// Concurrent Sends under Reject: each either fails with ErrBusy at once
// or settles; none is left running, and every answered one is a turn on
// the records.
func TestBusyInvariantUnderRaces(t *testing.T) {
	ctx := context.Background()
	var script []wefttest.Step
	for range 16 {
		script = append(script, wefttest.Say("ok"))
	}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(script...), core.Name("test-agent")))
	var mu sync.Mutex
	var turns []*thread.Turn
	var wg sync.WaitGroup
	for range 16 {
		wg.Go(func() {
			turn, err := s.Send(ctx, core.User("q"), thread.BusyReject)
			if err != nil {
				if !errors.Is(err, thread.ErrBusy) {
					t.Error(err)
				}
				return
			}
			mu.Lock()
			turns = append(turns, turn)
			mu.Unlock()
		})
	}
	wg.Wait()
	answered := 0
	for _, turn := range turns {
		_, err := wait(t, turn)
		switch {
		case err == nil:
			answered++
		case !errors.Is(err, thread.ErrBusy):
			t.Errorf("turn %s = %v", turn.ID(), err)
		}
	}
	ends := 0
	for _, e := range mustEntries(t, s) {
		if e.Kind == journal.KindTurn && e.Phase == journal.PhaseEnd {
			ends++
		}
	}
	if answered == 0 || ends != answered {
		t.Errorf("answered %d, turn ends %d", answered, ends)
	}
}

// settleReadStore runs during, once, after the first inbox read a wake of
// the session makes: the moment a Send that races a wake lands.
type settleReadStore struct {
	journal.Store
	once   sync.Once
	during func()
}

func (st *settleReadStore) Inbox(ctx context.Context, k thread.SessionKey, limit int) ([]journal.InboxRow, error) {
	rows, err := st.Store.Inbox(ctx, k, limit)
	pcs := make([]uintptr, 32)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for f, more := frames.Next(); more; f, more = frames.Next() {
		if strings.HasSuffix(f.Function, "thread.(*Worker).wake") {
			st.once.Do(st.during)
			break
		}
	}
	return rows, err
}

// A Send whose row lands while a wake runs, after that wake read the
// inbox, is queued, not "consumed into no turn": a wake answers it, and
// its handle's Wait returns the answer.
func TestSendRacingTheEndOfAWakeQueues(t *testing.T) {
	ctx := context.Background()
	st := &settleReadStore{Store: thread.JournalOf(thread.Memory())}
	agent := core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent"))
	s := mustCreateManual(t, ctx, over(t, st), agent)
	first, err := s.Send(ctx, core.User("first"))
	if err != nil {
		t.Fatal(err)
	}
	var second *thread.Turn
	st.during = func() {
		var err error
		if second, err = s.Send(ctx, core.User("second")); err != nil {
			t.Error(err)
		}
	}
	if err := wakeOnce(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, first); err != nil {
		t.Fatal(err)
	}
	if second == nil {
		t.Fatal("the wake's inbox read never ran the Send")
	}
	if err := wakeOnce(ctx, s); err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, second); err != nil {
		t.Fatalf("the raced Send = %v, want answered", err)
	}
	if got := contextTexts(s); !equalStrings(got, []string{"first", "one", "second", "two"}) {
		t.Errorf("Context = %v", got)
	}
}

// Reads return copies the caller owns.
func TestSnapshotsShareNothingWithTheSession(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("a")), core.Name("test-agent")), thread.Metadata(map[string]string{"k": "v"}))
	turn, _ := s.Send(ctx, core.User("one"))
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	m := mustInfo(t, s).Metadata
	m["k"] = "changed"
	es := mustEntries(t, s)
	es[0].Kind = "changed"
	if mustInfo(t, s).Metadata["k"] != "v" || mustEntries(t, s)[0].Kind == "changed" {
		t.Error("a read shares its value with the session")
	}
}

// budgetLongTurn bounds one turn (Send to Wait, a model that answers at
// once) on a session of 300 turns: the session folds new records
// incrementally, so a turn costs the wake's own fold, not a refold per
// append. Checked without -race only.
const budgetLongTurn = time.Second

func TestBudgetLongSessionTurn(t *testing.T) {
	ctx := context.Background()
	const n = 300
	var script []wefttest.Step
	for range n + 1 {
		script = append(script, wefttest.Say("tock"))
	}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(script...), core.Name("test-agent")))
	for range n {
		turn, err := s.Send(ctx, core.User("tick"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
	}
	start := time.Now()
	turn, err := s.Send(ctx, core.User("tick"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); !raceEnabled && d > budgetLongTurn {
		t.Errorf("turn on a %d-turn session = %s, budget %s", n, d, budgetLongTurn)
	}
}

// The wake options reach the wake: WakeBudget alone is the push shape
// without a model timeout (ErrWakeBudgetTooSmall, not servable); a
// ModelTimeout that fits it runs the wake.
func TestWorkerOptions(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	k := thread.SessionKey{Namespace: "ns", ID: thread.NewSessionID()}
	s := mustCreateManualAt(t, ctx, st, k, core.New(wefttest.Script(), core.Name("test-agent")))
	if _, err := s.Send(ctx, core.User("job")); err != nil {
		t.Fatal(err)
	}
	agent := core.New(wefttest.Script(wefttest.Say("done")), core.Name("test-agent"))
	if _, err := mustWorker(t, st, mustDefine(t, agent)).Wake(ctx, k, thread.WakeBudget(time.Minute)); !errors.Is(err, thread.ErrWakeBudgetTooSmall) || !errors.Is(err, thread.ErrNotServable) {
		t.Fatalf("Wake under a budget with no model timeout = %v, want ErrWakeBudgetTooSmall", err)
	}
	h := mustWorker(t, st, mustDefine(t, agent, thread.ModelTimeout(time.Second)))
	if _, err := h.Wake(ctx, k, thread.WakeBudget(time.Minute)); err != nil {
		t.Fatal(err)
	}
	if got := contextTexts(s); !equalStrings(got, []string{"job", "done"}) {
		t.Errorf("Context = %v", got)
	}
}
