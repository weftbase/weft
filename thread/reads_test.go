package thread_test

import (
	"context"
	"errors"
	"os"
	"reflect"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// sessionRead is one public read of a session: run reads it and reports
// whether what it returned is the zero result.
type sessionRead struct {
	name string
	run  func(ctx context.Context, s *thread.Session) (zero bool, err error)
}

// ranged ranges seq to its end: the values it yielded and the error of
// its last element.
func ranged[V any](seq func(func(V, error) bool)) ([]V, error) {
	var (
		vs  []V
		end error
	)
	for v, err := range seq {
		if err != nil {
			end = err
			continue
		}
		vs = append(vs, v)
	}
	return vs, end
}

// sessionReads is every read of a session that takes a ctx and returns
// its error. Path reads the session's first record.
func sessionReads() []sessionRead {
	return []sessionRead{
		{"Entries", func(ctx context.Context, s *thread.Session) (bool, error) {
			es, err := ranged(s.Entries(ctx))
			return len(es) == 0, err
		}},
		{"Path", func(ctx context.Context, s *thread.Session) (bool, error) {
			p, err := s.Path(ctx, firstEntry)
			return p == nil, err
		}},
		{"Messages", func(ctx context.Context, s *thread.Session) (bool, error) {
			m, err := s.Messages(ctx)
			return m == nil, err
		}},
		{"Info", func(ctx context.Context, s *thread.Session) (bool, error) {
			i, err := s.Info(ctx)
			return reflect.ValueOf(i).IsZero(), err
		}},
		{"Customs", func(ctx context.Context, s *thread.Session) (bool, error) {
			c, err := s.Customs(ctx)
			return c == nil, err
		}},
		{"Usage", func(ctx context.Context, s *thread.Session) (bool, error) {
			u, err := s.Usage(ctx)
			return u == (thread.Usage{}), err
		}},
		{"Pending", func(ctx context.Context, s *thread.Session) (bool, error) {
			p, err := s.ToolApprovals(ctx)
			return p == nil, err
		}},
		{"Grants", func(ctx context.Context, s *thread.Session) (bool, error) {
			g, err := s.Grants(ctx)
			return g == nil, err
		}},
		{"Status", func(ctx context.Context, s *thread.Session) (bool, error) {
			st, err := s.Status(ctx)
			return st == (thread.Status{}), err
		}},
		{"Queue", func(ctx context.Context, s *thread.Session) (bool, error) {
			q, err := s.Queue(ctx)
			return q == nil, err
		}},
	}
}

// firstEntry is the id Path reads: the first record of sessions talked
// to by talkedTo.
var firstEntry string

// talkedTo creates a session on st, which the test wakes itself, gives it a turn, a
// custom record and a title, and returns it with its first entry's id
// in firstEntry.
func talkedTo(t *testing.T, ctx context.Context, st *thread.Storage) *thread.Session {
	t.Helper()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("hello")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.AddRecord(ctx, "app/state", []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := s.SetInfo(ctx, thread.Title("greeting"), thread.Metadata(map[string]string{"team": "a"})); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if st, err := turn.State(ctx); err != nil || st != thread.TurnAnswered {
		t.Fatalf("turn = %v, %v; want answered", st, err)
	}
	es, err := ranged(s.Entries(ctx))
	if err != nil || len(es) == 0 {
		t.Fatalf("Entries = %d, %v", len(es), err)
	}
	firstEntry = es[0].ID
	return s
}

// A read whose store fails returns the store's error, matchable, and
// the zero result: never an empty answer with a nil error. A Stat that
// fails fails a warm read; a records Read that fails fails the read of a
// session another Storage changed.
func TestReadsReturnTheStoreError(t *testing.T) {
	ctx := context.Background()
	for _, r := range sessionReads() {
		t.Run(r.name, func(t *testing.T) {
			f := &flakyRead{Store: memstore.New(time.Now)}
			writer := talkedTo(t, ctx, over(t, f))
			s := reopenManual(t, ctx, over(t, f), writer)
			if _, err := r.run(ctx, s); err != nil {
				t.Fatalf("warm read: %v", err)
			}

			f.failStat.Store(true)
			zero, err := r.run(ctx, s)
			if !errors.Is(err, errFlaky) || !zero {
				t.Fatalf("with a failing Stat: zero %v, %v; want the zero result and errFlaky", zero, err)
			}

			if err := writer.AddRecord(ctx, "app/more", nil); err != nil {
				t.Fatal(err)
			}
			wakeOK(t, writer)
			f.failRead.Store(true)
			zero, err = r.run(ctx, s)
			if !errors.Is(err, errFlaky) || !zero {
				t.Fatalf("with a failing Read: zero %v, %v; want the zero result and errFlaky", zero, err)
			}
			if _, err := r.run(ctx, s); err != nil {
				t.Fatalf("once the store answers again: %v", err)
			}
		})
	}
}

// Every read says what became of the session: ErrErased for one erased,
// ErrNotFound for one deleted, ErrClosed on a closed Storage, ctx's error
// for a ctx that ended; each with the zero result, except Entries of an
// erased session, which yields the records that remain before ErrErased.
func TestReadsReportTheSession(t *testing.T) {
	ctx := context.Background()
	ended, cancel := context.WithCancel(ctx)
	cancel()
	cases := []struct {
		name  string
		after func(t *testing.T, st *thread.Storage, s *thread.Session) context.Context
		want  error
	}{
		{"erased", func(t *testing.T, st *thread.Storage, s *thread.Session) context.Context {
			if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "test"); err != nil {
				t.Fatal(err)
			}
			return ctx
		}, thread.ErrErased},
		{"deleted", func(t *testing.T, st *thread.Storage, s *thread.Session) context.Context {
			if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Delete(ctx); err != nil {
				t.Fatal(err)
			}
			return ctx
		}, thread.ErrNotFound},
		{"closed", func(t *testing.T, st *thread.Storage, _ *thread.Session) context.Context {
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			return ctx
		}, thread.ErrClosed},
		{"canceled", func(*testing.T, *thread.Storage, *thread.Session) context.Context { return ended }, context.Canceled},
	}
	for _, c := range cases {
		for _, r := range sessionReads() {
			t.Run(c.name+"/"+r.name, func(t *testing.T) {
				st := thread.Memory()
				s := talkedTo(t, ctx, st)
				rctx := c.after(t, st, s)
				zero, err := r.run(rctx, s)
				if want := c.name != "erased" || r.name != "Entries"; !errors.Is(err, c.want) || zero != want {
					t.Fatalf("zero %v, %v; want zero %v and %v", zero, err, want, c.want)
				}
				if c.name != "canceled" && errors.Is(err, context.Canceled) {
					t.Fatalf("%v: not ctx's error", err)
				}
			})
		}
	}
}

// Entries follows the one iterator rule: a ctx that ends mid-range is
// one last error; a break stops it; ranging again reads again; After
// resumes after any entry it yielded and refuses one past the last.
func TestEntriesIterator(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := talkedTo(t, ctx, st)
	all, err := ranged(s.Entries(ctx))
	if err != nil || len(all) < 3 {
		t.Fatalf("Entries = %d, %v", len(all), err)
	}

	t.Run("cancel", func(t *testing.T) {
		rctx, cancel := context.WithCancel(ctx)
		defer cancel()
		var (
			n    int
			errs []error
		)
		for _, err := range s.Entries(rctx) {
			if err != nil {
				errs = append(errs, err)
				continue
			}
			if n++; n == 2 {
				cancel()
			}
		}
		if n != 2 || len(errs) != 1 || !errors.Is(errs[0], context.Canceled) {
			t.Fatalf("%d entries, then %v; want 2, then context.Canceled once", n, errs)
		}
	})
	t.Run("break", func(t *testing.T) {
		before := runtime.NumGoroutine()
		n := 0
		for range s.Entries(ctx) {
			n++
			break
		}
		if n != 1 {
			t.Fatalf("a broken Entries yielded %d elements", n)
		}
		if after := runtime.NumGoroutine(); after > before {
			t.Fatalf("goroutines %d after a break, %d before", after, before)
		}
	})
	t.Run("re-range", func(t *testing.T) {
		seq := s.Entries(ctx)
		for i := range 3 {
			es, err := ranged(seq)
			if err != nil || !reflect.DeepEqual(es, all) {
				t.Fatalf("range %d: %d entries, %v; want the same %d", i, len(es), err, len(all))
			}
		}
	})
	t.Run("After every prefix", func(t *testing.T) {
		for i := range len(all) + 1 {
			var after uint64
			if i > 0 {
				after = all[i-1].Seq
			}
			es, err := ranged(s.Entries(ctx, thread.After(after)))
			if err != nil || len(es) != len(all)-i || len(es) > 0 && !reflect.DeepEqual(es, all[i:]) {
				t.Fatalf("After(%d): %d entries, %v; want the %d after it", after, len(es), err, len(all[i:]))
			}
		}
	})
	t.Run("After past the head", func(t *testing.T) {
		es, err := ranged(s.Entries(ctx, thread.After(all[len(all)-1].Seq+1)))
		if !errors.Is(err, thread.ErrBadInput) || len(es) != 0 {
			t.Fatalf("%d entries, %v; want ErrBadInput alone", len(es), err)
		}
	})
	t.Run("Turn", func(t *testing.T) {
		var turn string
		for _, e := range all {
			if e.Kind == thread.KindTurn && e.Phase == thread.PhaseStart {
				turn = e.Turn
			}
			if e.Kind == thread.KindModel && e.Turn != turn {
				t.Fatalf("model record %s in turn %q, want %q", e.ID, e.Turn, turn)
			}
			if e.Kind == thread.KindCustom && e.Turn != "" {
				t.Fatalf("custom record written between turns in turn %q", e.Turn)
			}
		}
		if turn == "" {
			t.Fatal("no turn start")
		}
		// Watch from the middle of the turn names the turn too.
		mid := all[1]
		wctx, cancel := context.WithCancel(ctx)
		defer cancel()
		thread.SetTestHookWaiting(s, cancel)
		defer thread.SetTestHookWaiting(s, nil)
		watched, err := ranged(s.Watch(wctx, thread.After(mid.Seq)))
		if !errors.Is(err, context.Canceled) || !reflect.DeepEqual(watched, all[2:]) {
			t.Fatalf("Watch after %d: %+v, %v; want Entries' %+v", mid.Seq, watched, err, all[2:])
		}
	})
}

// A second process, a Storage of its own over the same store, reads
// what the first reads, read for read, after a turn with a tool call, an
// approval and a subagent.
func TestReadsSameInEveryProcess(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
	runScenario(t, ctx, a, noStep)
	if err := a.AddRecord(ctx, "app/state", []byte(`{"n":1}`)); err != nil {
		t.Fatal(err)
	}
	if err := a.SetInfo(ctx, thread.Title("refunds"), thread.Metadata(map[string]string{"team": "a"})); err != nil {
		t.Fatal(err)
	}
	if err := grantKeyed(ctx, a, thread.Grant{Tool: "refund"}); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, a)
	es, err := ranged(a.Entries(ctx))
	if err != nil {
		t.Fatal(err)
	}
	firstEntry = es[len(es)-1].ID
	b := reopenManual(t, ctx, over(t, js), a)
	for _, r := range []struct {
		name string
		read func(s *thread.Session) (any, error)
	}{
		{"Entries", func(s *thread.Session) (any, error) { return ranged(s.Entries(ctx)) }},
		{"Path", func(s *thread.Session) (any, error) { return s.Path(ctx, firstEntry) }},
		{"Messages", func(s *thread.Session) (any, error) { return s.Messages(ctx) }},
		{"Info", func(s *thread.Session) (any, error) { return s.Info(ctx) }},
		{"Customs", func(s *thread.Session) (any, error) { return s.Customs(ctx) }},
		{"Usage", func(s *thread.Session) (any, error) { return s.Usage(ctx) }},
		{"Pending", func(s *thread.Session) (any, error) { return s.ToolApprovals(ctx) }},
		{"UnknownCalls", func(s *thread.Session) (any, error) { return s.UnknownCalls(ctx) }},
		{"Grants", func(s *thread.Session) (any, error) { return s.Grants(ctx) }},
		{"Status", func(s *thread.Session) (any, error) { return s.Status(ctx) }},
		{"Queue", func(s *thread.Session) (any, error) { return s.Queue(ctx) }},
	} {
		here, err := r.read(a)
		if err != nil {
			t.Fatalf("%s here: %v", r.name, err)
		}
		there, err := r.read(b)
		if err != nil {
			t.Fatalf("%s there: %v", r.name, err)
		}
		if !reflect.DeepEqual(here, there) {
			t.Errorf("%s: another process reads\n%+v\nwant\n%+v", r.name, there, here)
		}
	}
	u, err := b.Usage(ctx)
	if err != nil || u.Delegated == (core.Usage{}) && u.Turns == (core.Usage{}) {
		t.Fatalf("Usage = %+v, %v; want the turn's and the subagent's", u, err)
	}
	info, err := b.Info(ctx)
	if err != nil || info.Title != "refunds" || info.Metadata["team"] != "a" || info.Definition != "test-agent" {
		t.Fatalf("Info = %+v, %v", info, err)
	}
}

// A read of a warm session that has not changed costs one Stat and no
// records Read: the Storage's fold answers.
func TestEveryReadCostsOneStat(t *testing.T) {
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	ctx := context.Background()
	cs := newCallStore(memstore.New(time.Now))
	s := talkedTo(t, ctx, over(t, cs))
	for _, r := range sessionReads() {
		if _, err := r.run(ctx, s); err != nil {
			t.Fatalf("%s: %v", r.name, err)
		}
		cs.take()
		if _, err := r.run(ctx, s); err != nil {
			t.Fatalf("%s: %v", r.name, err)
		}
		n := cs.take()
		if n["Stat"] != 1 || n["Read"] != 0 {
			t.Errorf("%s on an unchanged session: %v; want 1 Stat, no Read", r.name, n)
		}
	}
}

// Usage's store calls are O(children): on an unchanged session, one Stat
// of it, one List of its submitted children, and one Stat per child,
// with no records read.
func TestUsageCostsAStatPerChild(t *testing.T) {
	countsCost(t)
	ctx := context.Background()
	cs := newCallStore(memstore.New(time.Now))
	for children, s := range []*thread.Session{
		talkedTo(t, ctx, over(t, cs)),
		func() *thread.Session {
			s := mustCreateManual(t, ctx, over(t, cs), eventsAgent(), eventsLeaf())
			runScenario(t, ctx, s, noStep)
			return s
		}(),
	} {
		if _, err := s.Usage(ctx); err != nil {
			t.Fatal(err)
		}
		cs.take()
		u, err := s.Usage(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if children > 0 && u.Delegated == (core.Usage{}) {
			t.Fatalf("Usage = %+v, want the subagent's", u)
		}
		n := cs.take()
		if n["Stat"] != 1+children || n["List"] != 1 || n.total() != 2+children {
			t.Errorf("Usage of a session with %d children: %v; want %d Stat and 1 List, nothing else", children, n, 1+children)
		}
	}
}

// listFails is a store whose List fails while fail is set.
type listFails struct {
	journal.Store
	fail atomic.Bool
}

func (l *listFails) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	if l.fail.Load() {
		return nil, errFlaky
	}
	return l.Store.List(ctx, q)
}

// A Usage whose read of the children fails returns that error, prefixed
// and matchable, and the zero Usage.
func TestUsageReturnsTheChildrenReadError(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
	runScenario(t, ctx, a, noStep)
	lf := &listFails{Store: js}
	b := reopenManual(t, ctx, over(t, lf), a)
	lf.fail.Store(true)
	u, err := b.Usage(ctx)
	if !errors.Is(err, errFlaky) || u != (thread.Usage{}) || !strings.HasPrefix(err.Error(), "thread: usage of ") {
		t.Fatalf("Usage with a failing List = %+v, %v; want the zero Usage and the List's error", u, err)
	}
}
