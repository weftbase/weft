package thread_test

import (
	"context"
	"fmt"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// rowStore counts the reads a store serves and the inbox rows they hold.
type rowStore struct {
	journal.Store
	reads, inbox, rows atomic.Int64
}

func (s *rowStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	in, err := s.Store.Inbox(ctx, k, limit)
	s.inbox.Add(1)
	s.reads.Add(1)
	s.rows.Add(int64(len(in)))
	return in, err
}

func (s *rowStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	s.reads.Add(1)
	return s.Store.Stat(ctx, k)
}

func (s *rowStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	s.reads.Add(1)
	return s.Store.Read(ctx, k, after, limit)
}

// waitingRows are sessions with n rows of one kind in their inbox.
var waitingRows = []struct {
	name  string
	shape benchShape
	ns    [2]int
	rows  func(tb testing.TB, d *benchDesk, s *thread.Session, turn *thread.Turn, n int)
}{
	{"steers", benchShape{steps: 1, calls: 1, tool: "refund"}, [2]int{256, 1024}, func(tb testing.TB, _ *benchDesk, _ *thread.Session, turn *thread.Turn, n int) {
		for range n {
			must(tb, turn.Steer(tb.Context(), core.User("and be quick")))
		}
	}},
	{"messages", benchShape{steps: 1, calls: 1, tool: "refund"}, [2]int{256, 1024}, func(tb testing.TB, _ *benchDesk, s *thread.Session, _ *thread.Turn, n int) {
		for range n {
			_, err := s.Send(tb.Context(), core.User("one more order"))
			must(tb, err)
		}
	}},
	{"decisions", benchShape{steps: 1, calls: 64, tool: "refund"}, [2]int{16, 64}, func(tb testing.TB, d *benchDesk, _ *thread.Session, turn *thread.Turn, n int) {
		res, err := turn.Wait(tb.Context())
		must(tb, err)
		for _, a := range res.ToolApprovals[:n] {
			must(tb, d.st.ToolApproval(a.ID).Approve(tb.Context()))
		}
	}},
	{"subagents", benchShape{steps: 1, calls: 64, tool: "research"}, [2]int{16, 64}, func(tb testing.TB, d *benchDesk, s *thread.Session, _ *thread.Turn, n int) {
		due, err := d.w.Due(tb.Context())
		must(tb, err)
		for _, k := range due {
			if k != s.Key() && n > 0 {
				_, err := d.w.Wake(tb.Context(), k)
				must(tb, err)
				n--
			}
		}
		if n > 0 {
			tb.Fatalf("%d subagents are missing", n)
		}
	}},
	{"steers+busysteer", benchShape{steps: 1, calls: 1, tool: "refund"}, [2]int{256, 1024}, func(tb testing.TB, _ *benchDesk, s *thread.Session, turn *thread.Turn, n int) {
		for i := range n {
			if i%2 == 0 {
				must(tb, turn.Steer(tb.Context(), core.User("and be quick")))
				continue
			}
			_, err := s.Send(tb.Context(), core.User("one more order"), thread.BusySteer)
			must(tb, err)
		}
	}},
	{"all", benchShape{steps: 1, calls: 64, tool: "refund"}, [2]int{256, 1024}, func(tb testing.TB, d *benchDesk, s *thread.Session, turn *thread.Turn, n int) {
		res, err := turn.Wait(tb.Context())
		must(tb, err)
		waits := res.ToolApprovals
		var next *thread.Turn // one whose message waits, too
		for i := range n - 1 {
			switch i % 16 {
			case 0:
				must(tb, d.st.ToolApproval(waits[i/16].ID).Approve(tb.Context()))
			case 1, 5, 9, 13:
				next, err = s.Send(tb.Context(), core.User("one more order"))
				must(tb, err)
			case 2, 6, 10, 14:
				_, err = s.Send(tb.Context(), core.User("one more order"), thread.BusySteer)
				must(tb, err)
			case 3, 11:
				must(tb, next.Steer(tb.Context(), core.User("and be quick")))
			default:
				must(tb, turn.Steer(tb.Context(), core.User("and be quick")))
			}
		}
		must(tb, turn.Cancel(tb.Context()))
	}},
}

func must(tb testing.TB, err error) {
	tb.Helper()
	if err != nil {
		tb.Fatal(err)
	}
}

type wakeCost struct {
	reads, inbox, rows int64
	bytes, allocs      uint64
	cpu                time.Duration
}

// wakeWaiting is the cost of the wake that takes n waiting rows.
func wakeWaiting(tb testing.TB, store string, shape benchShape, rows func(testing.TB, *benchDesk, *thread.Session, *thread.Turn, int), n int) wakeCost {
	js := &rowStore{Store: memstore.New(time.Now)}
	if store == "sqlite" {
		db, err := sqlitestore.Open(filepath.Join(tb.TempDir(), "j.db"), time.Now)
		must(tb, err)
		tb.Cleanup(func() { _ = db.Close() })
		js.Store = db
	}
	st, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
	must(tb, err)
	d := newBenchDeskOn(tb, st, shape)
	s := d.start(tb)
	turn, err := s.Send(tb.Context(), core.User("Where is order 12345678?"))
	must(tb, err)
	_, err = d.w.Wake(tb.Context(), s.Key())
	must(tb, err)
	rows(tb, d, s, turn, n)
	cpu := func() time.Duration {
		var ru syscall.Rusage
		_ = syscall.Getrusage(syscall.RUSAGE_SELF, &ru)
		return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
	}
	runtime.GC()
	var a, b runtime.MemStats
	runtime.ReadMemStats(&a)
	js.reads.Store(0)
	js.inbox.Store(0)
	js.rows.Store(0)
	t0 := cpu()
	_, err = d.w.Wake(tb.Context(), s.Key())
	must(tb, err)
	c := wakeCost{cpu: cpu() - t0, reads: js.reads.Load(), inbox: js.inbox.Load(), rows: js.rows.Load()}
	runtime.ReadMemStats(&b)
	c.bytes, c.allocs = b.TotalAlloc-a.TotalAlloc, b.Mallocs-a.Mallocs
	if in, err := js.Store.Inbox(tb.Context(), journal.SessionKey{ID: s.Key().ID}, 0); err != nil || len(in) != 0 {
		tb.Fatalf("%d rows are left (%v)", len(in), err)
	}
	return c
}

// BenchmarkWaitingRows is the wake that takes n rows that waited.
func BenchmarkWaitingRows(b *testing.B) {
	for _, store := range []string{"mem", "sqlite"} {
		for _, k := range waitingRows {
			for _, n := range []int{k.ns[0] / 4, k.ns[0], k.ns[1]} {
				b.Run(fmt.Sprintf("%s/%s/n=%d", store, k.name, n), func(b *testing.B) {
					var sum wakeCost
					for range b.N {
						c := wakeWaiting(b, store, k.shape, k.rows, n)
						sum.reads, sum.inbox, sum.rows = sum.reads+c.reads, sum.inbox+c.inbox, sum.rows+c.rows
						sum.bytes, sum.cpu = sum.bytes+c.bytes, sum.cpu+c.cpu
					}
					per := func(v float64, unit string) { b.ReportMetric(v/float64(b.N), unit) }
					per(float64(sum.reads), "reads/wake")
					per(float64(sum.inbox), "inbox-reads/wake")
					per(float64(sum.rows), "rows-read/wake")
					per(float64(sum.bytes)/1e6, "MB/wake")
					per(float64(sum.cpu.Microseconds())/1e3, "cpu-ms/wake")
				})
			}
		}
	}
}

// changeStore runs change once, after the append that brings left to 0, as
// another process does in the middle of a wake.
type changeStore struct {
	journal.Store
	left   int
	change func()
}

func (s *changeStore) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := s.Store.Append(ctx, k, c, b)
	if s.left--; s.left == 0 && err == nil {
		s.change()
	}
	return seqs, at, err
}

// TestWaitingRowsOfASessionThatIsGone: another process erases the session,
// or deletes it and begins it again under its key, while a wake works
// through the rows that waited. The rows it reads then are empty, or others
// at the same seqs: nothing the wake knew of the old ones counts for them,
// and the session is never called damaged.
func TestWaitingRowsOfASessionThatIsGone(t *testing.T) {
	t.Parallel()
	offers := map[string]func(ctx context.Context, s *thread.Session, turn *thread.Turn) error{
		"steers": func(ctx context.Context, _ *thread.Session, turn *thread.Turn) error {
			return turn.Steer(ctx, core.User("also"))
		},
	}
	for name, p := range map[string]thread.BusyPolicy{"messages": thread.BusyQueue, "steered": thread.BusySteer, "interrupts": thread.BusyInterrupt} {
		offers[name] = func(ctx context.Context, s *thread.Session, _ *thread.Turn) error {
			_, err := s.Send(ctx, core.User("more"), p)
			return err
		}
	}
	for _, store := range []string{"mem", "sqlite"} {
		for name, offer := range offers {
			for _, again := range []bool{false, true} {
				for at := 1; at <= 3; at++ {
					t.Run(fmt.Sprintf("%s/%s/again=%t/append=%d", store, name, again, at), func(t *testing.T) {
						t.Parallel()
						ctx := t.Context()
						var db journal.Store = memstore.New(time.Now) // as the other process sees it
						if store == "sqlite" {
							lite, err := sqlitestore.Open(filepath.Join(t.TempDir(), "j.db"), time.Now)
							must(t, err)
							t.Cleanup(func() { _ = lite.Close() })
							db = lite
						}
						js := &changeStore{Store: db}
						st, err := thread.NewStorage(js, thread.InsecureDerivedKeys())
						must(t, err)
						other, err := thread.NewStorage(db, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
						must(t, err)
						d := newBenchDeskOn(t, st, benchShape{steps: 1, calls: 1, tool: "refund"})
						s := d.start(t)
						turn, err := s.Send(ctx, core.User("go"))
						must(t, err)
						_, err = d.w.Wake(ctx, s.Key())
						must(t, err)
						for range 5 {
							must(t, offer(ctx, s, turn))
						}
						k := journal.SessionKey{Namespace: s.Key().Namespace, ID: s.Key().ID}
						js.left, js.change = at, func() {
							if !again {
								if _, _, err := db.Erase(ctx, k, journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical,
									Actor: &journal.Actor{Kind: "operator", ID: "ops"}}); err != nil {
									t.Error(err)
								}
								return
							}
							old, err := db.Inbox(ctx, k, 0)
							if err == nil {
								err = db.Delete(ctx, k)
							}
							if err == nil {
								_, err = other.Session(s.Key()).Start(ctx, d.def)
							}
							for i := range uint64(6) { // rows of the same kinds at the same seqs, none of which decodes
								if err == nil {
									_, err = db.Offer(ctx, k, journal.InboxMsg{Kind: old[0].Kind, Target: old[0].Target, From: "user:u", DedupeKey: fmt.Sprint("new", i), Payload: []byte(`{"role":`)})
								}
							}
							var l journal.Lease
							if err == nil {
								l, err = db.Claim(ctx, k, "other", time.Minute, journal.ReaderRange{Lo: 1, Hi: 99})
							}
							if err == nil { // another Worker has taken the ones before the first that waits here
								note := journal.Record{ID: "n1", Kind: journal.KindInbox, Phase: journal.PhaseNote, V: 1}
								b := journal.Batch{Records: []journal.Record{note}}
								for seq := uint64(1); seq < old[0].Seq; seq++ {
									b.Consume = append(b.Consume, seq)
								}
								_, _, err = db.Append(ctx, k, journal.AppendCond{Token: l.Token, After: 0}, b)
							}
							if err != nil {
								t.Error(err)
							}
						}
						if _, err := d.w.Wake(ctx, s.Key()); err != nil {
							t.Errorf("the wake returns %v", err)
						}
						if js.left > 0 {
							t.Error("the wake ended before the change")
						}
						if again {
							if in, err := db.Inbox(ctx, k, 0); err != nil || len(in) != 5-at {
								t.Errorf("the new session has %d rows (%v), want its %d", len(in), err, 5-at)
							}
						}
					})
				}
			}
		}
	}
}

// TestWaitingRowsGrowInLine: 4 times the rows cost the wake that takes them
// at most 6 times the store reads, the rows read, the allocations and the
// bytes. A wake that decodes or reads every row again for each one it takes
// costs 16 times, one that does so for each pair of rows 64 times. Not
// parallel: it counts the allocations of the process.
func TestWaitingRowsGrowInLine(t *testing.T) {
	for _, k := range waitingRows {
		t.Run(k.name, func(t *testing.T) {
			small, large := wakeWaiting(t, "mem", k.shape, k.rows, k.ns[0]/4), wakeWaiting(t, "mem", k.shape, k.rows, k.ns[0])
			for _, c := range []struct {
				what     string
				few, all int64
			}{
				{"store reads", small.reads, large.reads},
				{"rows read", small.rows, large.rows},
				{"allocations", int64(small.allocs), int64(large.allocs)},
				{"bytes", int64(small.bytes), int64(large.bytes)},
			} {
				t.Logf("%s: %d, then %d", c.what, c.few, c.all)
				if c.all > 6*c.few {
					t.Errorf("%d rows cost %d %s, %d rows %d: more than 6 times as much", k.ns[0]/4, c.few, c.what, k.ns[0], c.all)
				}
			}
		})
	}
}
