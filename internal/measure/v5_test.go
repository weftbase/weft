package measure

import (
	"context"
	"fmt"
	"iter"
	"path/filepath"
	"runtime"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// v5Runs is how many times each V5 measurement repeats.
const v5Runs = 5

// fixedKeys is a KeySource whose every secret is salt, the secret the
// hand-built records (turnRecords) commit under.
type fixedKeys struct{}

func (fixedKeys) Secret(context.Context, string) ([]byte, error) { return salt, nil }

// sayModel answers every call with one short text and keeps nothing
// (wefttest's Script keeps a deep copy of every request, which at the
// cap is the whole transcript: its cost is not weft's).
type sayModel struct{}

func (sayModel) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		if yield(core.ModelTextDelta{Text: "ok"}, nil) {
			yield(core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 10, OutputTokens: 1}}, nil)
		}
	}
}

// cpu returns the process's user+system CPU time.
func cpu() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		panic(err)
	}
	return time.Duration(ru.Utime.Nano() + ru.Stime.Nano())
}

// allocated returns the bytes allocated so far (runtime.MemStats.TotalAlloc).
func allocated() uint64 {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.TotalAlloc
}

// capTurns is the number of hand-built turns the cap session holds:
// 49,885 records, 115 short of journal.MaxSegmentRecords, room for the
// measured turns (4 records each) and their offers.
const capTurns = 4_535

// capSession starts a thread session of def in the SQLite file at path,
// then appends turns hand-built turns of 11 records (turnRecords, the
// records the engine writes for a two-call turn) through the store, at
// rest: the session a Worker finds after that many turns.
func capSession(t *testing.T, path string, def *thread.Definition, turns int) thread.SessionKey {
	t.Helper()
	js, err := sqlitestore.Open(path, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = js.Close() }()
	st, err := thread.NewStorage(js, thread.Keys(fixedKeys{}), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	key := thread.SessionKey{ID: "cap"}
	if _, err := st.Session(key).Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{ID: key.ID}
	l, err := js.Claim(ctx, k, "builder", time.Hour, journal.ReaderRange{Lo: engine.LoopProto, Hi: engine.ReaderProto})
	if err != nil {
		t.Fatal(err)
	}
	head := l.HeadSeq
	start := time.Now()
	for i := range turns {
		recs := turnRecords(i)
		if _, _, err := js.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, journal.Batch{Records: recs}); err != nil {
			t.Fatalf("append turn %d: %v", i, err)
		}
		head += uint64(len(recs))
	}
	if err := js.Release(ctx, k, l.Token, time.Time{}); err != nil {
		t.Fatal(err)
	}
	db, wal := fileSize(path)
	t.Logf("built a session of %d records (%d turns) in %v; db %.1f MiB, wal %d B", head, turns, time.Since(start), float64(db)/(1<<20), wal)
	return key
}

// TestV5Resume is READ V5's resume at the cap, through thread's Worker
// on SQLite (real disk): a session of 49,885 records (capSession) at
// rest, a message offered by a front end, then
//
//   - cold: a new store handle, Storage and Worker (a function
//     invocation or a new queue consumer) wakes it: the whole session is
//     read, chain-checked and folded, then the turn runs (one model call
//     answering text, 4 records);
//   - warm: the same Worker wakes it again after the next message;
//   - a read (Session.Status) of the unchanged session on that Storage.
//
// Each wake is the whole Wake (wall and CPU time, bytes allocated, store
// calls), under the default cache budget (64 MiB, which a session this
// large exceeds: it is served but never cached) and under CacheBytes of
// 1 GiB (it is cached: the warm wake advances the cached fold by the new
// records only). Then the Views' size estimate of the session and
// State.Clone of the cap fold alone (every wake clones the cached fold to
// fold its own appends into: engine worker.go, Worker.wake).
func TestV5Resume(t *testing.T) {
	requireLive(t)
	def := must(thread.Define("capped", core.New(sayModel{})))
	path := filepath.Join(dir(t), "j.db")
	key := capSession(t, path, def, capTurns)

	fjs, err := sqlitestore.Open(path, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = fjs.Close() }()
	front, err := thread.NewStorage(fjs, thread.Keys(fixedKeys{}), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = front.Close() }()
	send := func() {
		if _, err := front.Session(key).Send(ctx, core.User("one more question")); err != nil {
			t.Fatal(err)
		}
	}
	type sample struct {
		wall, cpu time.Duration
		alloc     uint64
		calls     []call
	}
	wake := func(w *thread.Worker, tl *tally) sample {
		runtime.GC()
		tl.take()
		a0, c0, t0 := allocated(), cpu(), time.Now()
		if _, err := w.Wake(ctx, key); err != nil {
			t.Fatal(err)
		}
		wall, used := time.Since(t0), cpu()-c0
		return sample{wall, used, allocated() - a0, tl.take()}
	}
	for _, tc := range []struct {
		name  string
		bytes int64
	}{{"default cache (64 MiB)", 0}, {"CacheBytes 1 GiB", 1 << 30}} {
		t.Run(tc.name, func(t *testing.T) {
			var coldW, coldC, warmW, warmC, readW []time.Duration
			var coldA, warmA uint64
			var coldCalls, warmCalls []call
			for range v5Runs {
				js, err := sqlitestore.Open(path, time.Now)
				if err != nil {
					t.Fatal(err)
				}
				tl := newTally(js)
				tl.light = true
				st, err := thread.NewStorage(tl, thread.Keys(fixedKeys{}), thread.CacheBytes(tc.bytes))
				if err != nil {
					t.Fatal(err)
				}
				w, err := thread.NewWorker(st, def)
				if err != nil {
					t.Fatal(err)
				}
				send()
				s := wake(w, tl)
				coldW, coldC, coldA, coldCalls = append(coldW, s.wall), append(coldC, s.cpu), coldA+s.alloc, s.calls
				send()
				s = wake(w, tl)
				warmW, warmC, warmA, warmCalls = append(warmW, s.wall), append(warmC, s.cpu), warmA+s.alloc, s.calls
				// A read of the unchanged session on the Worker's Storage.
				t0 := time.Now()
				if _, err := st.Session(key).Status(ctx); err != nil {
					t.Fatal(err)
				}
				readW = append(readW, time.Since(t0))
				_ = st.Close()
				_ = js.Close()
			}
			info, err := front.Session(key).Status(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if info.OpenTurn != "" || info.QueueLen != 0 {
				t.Fatalf("status after the runs: %+v, want at rest", info)
			}
			whole := func(cs []call) int {
				n := 0
				for _, c := range cs {
					if c.method == "Read" && c.recs[0] == 1 {
						n++
					}
				}
				return n
			}
			by, _ := byMethod(coldCalls)
			t.Logf("records≈%d cold wake: wall %s", info.Head, stats(coldW))
			t.Logf("records≈%d cold wake: cpu  %s; allocated %.0f MiB per wake; last wake's store calls [%s], %d of them Reads from seq 1",
				info.Head, stats(coldC), float64(coldA)/v5Runs/(1<<20), by, whole(coldCalls))
			by, _ = byMethod(warmCalls)
			t.Logf("records≈%d warm wake: wall %s", info.Head, stats(warmW))
			t.Logf("records≈%d warm wake: cpu  %s; allocated %.0f MiB per wake; last wake's store calls [%s], %d of them Reads from seq 1",
				info.Head, stats(warmC), float64(warmA)/v5Runs/(1<<20), by, whole(warmCalls))
			t.Logf("records≈%d Status after the warm wake, same Storage: %s", info.Head, stats(readW))
		})
	}

	// State.Clone of the cap fold.
	rs, err := fjs.Read(ctx, journal.SessionKey{ID: key.ID}, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	h, err := journal.ReadHeader(ctx, fjs, journal.SessionKey{ID: key.ID})
	if err != nil {
		t.Fatal(err)
	}
	fs, err := engine.FoldSession(h, rs)
	if err != nil {
		t.Fatal(err)
	}
	// The Views' estimate of the entry (engine views.go sizeOf and
	// entryOverhead): an entry over CacheBytes is served, not cached.
	est := int64(2 << 10)
	for _, r := range rs {
		est += int64(len(r.Envelope)+2*len(r.Payload.Inline)) + 512
	}
	per := float64(est) / float64(len(rs))
	t.Logf("records=%d the Views' size estimate of the entry: %.1f MiB, %.0f B a record: the default CacheBytes (64 MiB) holds a session of at most about %.0f such records",
		len(rs), float64(est)/(1<<20), per, float64(64<<20)/per)
	var cl []time.Duration
	var clA uint64
	for range 3 * v5Runs {
		runtime.GC()
		a0, t0 := allocated(), time.Now()
		c := fs.Clone()
		cl = append(cl, time.Since(t0))
		clA += allocated() - a0
		runtime.KeepAlive(c)
	}
	t.Logf("records=%d State.Clone: %s; allocated %.1f MiB per clone", len(rs), stats(cl), float64(clA)/float64(3*v5Runs)/(1<<20))
}

// idleWindow is how long each idle CPU measurement watches.
const idleWindow = 5 * time.Second

// idleCPU returns the CPU the process used over idleWindow, and the
// store calls tl counted in it, per second.
func idleCPU(tl *tally) (pct float64, callsPerSec float64, by string) {
	tl.take()
	c0, t0 := cpu(), time.Now()
	time.Sleep(idleWindow)
	used, wall := cpu()-c0, time.Since(t0)
	cs := tl.take()
	by, n := byMethod(cs)
	return 100 * used.Seconds() / wall.Seconds(), float64(n) / wall.Seconds(), by
}

// TestV5IdleCPU is READ V5's idle costs on SQLite (real disk), each
// watched for idleWindow, v5Runs times:
//
//   - baseline: the test process with nothing running;
//   - waiting: n Turn.Wait calls (n = 1, 100, 1,000), each on a session
//     of its own whose turn is queued and that no Worker serves (the
//     wait parks; its poll is the Storage's, about one Stat per second
//     per session once nothing changes);
//   - Worker idle: Worker.Run over a store holding n sessions at rest
//     (n = 0, 1,000): its sweep (one Due a second while idle).
//
// It reports the process's CPU (user+system, % of one core), the store
// calls per second and the goroutines.
func TestV5IdleCPU(t *testing.T) {
	requireLive(t)
	def := must(thread.Define("idle", core.New(sayModel{})))
	logIdle := func(label string, tl *tally) {
		t.Helper()
		var pcts, rates []float64
		var by string
		for range v5Runs {
			p, r, b := idleCPU(tl)
			pcts, rates, by = append(pcts, p), append(rates, r), b
		}
		t.Logf("%s: cpu %% of one core %v (median %.2f), store calls/s %v (median %.1f), last window [%s], goroutines %d",
			label, fmtF(pcts), median(pcts), fmtF(rates), median(rates), by, runtime.NumGoroutine())
	}
	t.Run("baseline", func(t *testing.T) {
		var pcts []float64
		for range v5Runs {
			p, _, _ := idleCPU(newTally(nil))
			pcts = append(pcts, p)
		}
		t.Logf("baseline: cpu %% of one core %v (median %.2f), goroutines %d", fmtF(pcts), median(pcts), runtime.NumGoroutine())
	})
	for _, n := range []int{1, 100, 1_000} {
		t.Run(fmt.Sprintf("waiting/%d", n), func(t *testing.T) {
			js, err := sqlitestore.Open(filepath.Join(dir(t), "j.db"), time.Now)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = js.Close() }()
			tl := newTally(js)
			st, err := thread.NewStorage(tl, thread.InsecureDerivedKeys(), thread.ExternalWorkers())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			wctx, cancel := context.WithCancel(ctx)
			var wg sync.WaitGroup
			var parked atomic.Int64
			g0 := runtime.NumGoroutine()
			for i := range n {
				s := st.Session(thread.SessionKey{ID: fmt.Sprintf("w%04d", i)})
				if _, err := s.Start(ctx, def); err != nil {
					t.Fatal(err)
				}
				turn, err := s.Send(ctx, core.User("hello"))
				if err != nil {
					t.Fatal(err)
				}
				wg.Add(1)
				go func() {
					defer wg.Done()
					parked.Add(1)
					_, _ = turn.Wait(wctx)
				}()
			}
			time.Sleep(3 * time.Second) // past the poll's back-off to one second
			t.Logf("goroutines: %d before the waits, %d with %d waiting", g0, runtime.NumGoroutine(), parked.Load())
			logIdle(fmt.Sprintf("%d waiting", n), tl)
			cancel()
			wg.Wait()
		})
	}
	for _, n := range []int{0, 1_000} {
		t.Run(fmt.Sprintf("worker/%d", n), func(t *testing.T) {
			path := filepath.Join(dir(t), "j.db")
			js, err := sqlitestore.Open(path, time.Now)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = js.Close() }()
			tl := newTally(js)
			st, err := thread.NewStorage(tl, thread.InsecureDerivedKeys())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			w, err := thread.NewWorker(st, def)
			if err != nil {
				t.Fatal(err)
			}
			for i := range n {
				if _, err := st.Session(thread.SessionKey{ID: fmt.Sprintf("r%04d", i)}).Start(ctx, def); err != nil {
					t.Fatal(err)
				}
			}
			g0 := runtime.NumGoroutine()
			rctx, cancel := context.WithCancel(ctx)
			done := make(chan error, 1)
			go func() { done <- w.Run(rctx) }()
			time.Sleep(3 * time.Second)
			t.Logf("goroutines: %d before Run, %d while it idles over %d sessions", g0, runtime.NumGoroutine(), n)
			logIdle(fmt.Sprintf("Worker.Run over %d sessions at rest", n), tl)
			cancel()
			if err := <-done; err != nil {
				t.Fatal(err)
			}
		})
	}
}

func median(xs []float64) float64 {
	s := append([]float64(nil), xs...)
	for i := range s {
		for j := i + 1; j < len(s); j++ {
			if s[j] < s[i] {
				s[i], s[j] = s[j], s[i]
			}
		}
	}
	return s[len(s)/2]
}

func fmtF(xs []float64) string {
	out := "["
	for i, x := range xs {
		if i > 0 {
			out += " "
		}
		out += fmt.Sprintf("%.2f", x)
	}
	return out + "]"
}
