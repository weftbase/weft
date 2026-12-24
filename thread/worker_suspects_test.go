package thread_test

import (
	"context"
	"errors"
	"fmt"
	"iter"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// killerModel answers after 400 ms; asked "poison" it ends the process
// after 50 ms, as a memory kill or a fatal error does.
type killerModel struct{}

func (killerModel) Stream(_ context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		if req.Messages[0].Text() == "poison" {
			time.Sleep(50 * time.Millisecond)
			os.Exit(7)
		}
		time.Sleep(400 * time.Millisecond)
		_ = yield(core.ModelTextDelta{Text: "fine"}, nil) && yield(core.ModelFinish{Reason: core.StopEndTurn}, nil)
	}
}

func killerStorage(t *testing.T, path string) (*thread.Storage, *thread.Definition) {
	t.Helper()
	st, err := thread.SQLite(path, thread.InsecureDerivedKeys(), thread.LeaseTTL(300*time.Millisecond), thread.ExternalWorkers())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	d, err := thread.Define("bot", core.New(killerModel{}, core.Name("bot")))
	if err != nil {
		t.Fatal(err)
	}
	return st, d
}

// A turn that kills its worker's process every time ends at MaxRestarts
// and takes no other turn with it: each healthy one is answered.
func TestTurnThatKillsItsWorkerSparesTheOthers(t *testing.T) {
	const env = "WEFT_TEST_KILLED_WORKER"
	if path := os.Getenv(env); path != "" { // the worker's process, one life
		st, d := killerStorage(t, path)
		w, err := thread.NewWorker(st, d)
		if err != nil {
			t.Fatal(err)
		}
		// It lives until every turn has ended, or the poison ends it.
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		go func() {
			defer cancel()
			for i, id := range strings.Split(os.Getenv(env+"_TURNS"), ",") {
				_, err := st.Session(thread.SessionKey{ID: fmt.Sprintf("s%d", i)}).Turn(id).Wait(ctx)
				if ctx.Err() != nil {
					t.Errorf("turn %d has not ended: %v", i, err)
					return
				}
			}
		}()
		if err := w.Run(ctx); err != nil {
			t.Fatal(err)
		}
		return
	}
	if testing.Short() {
		t.Skip("kills real processes")
	}
	path := filepath.Join(t.TempDir(), "s.db")
	st, d := killerStorage(t, path)
	texts := []string{"poison", "hello", "hello", "hello"}
	var turns []*thread.Turn
	var ids []string
	for i, text := range texts {
		s := st.Session(thread.SessionKey{ID: fmt.Sprintf("s%d", i)})
		if _, err := s.Start(t.Context(), d); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(t.Context(), core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		turns, ids = append(turns, turn), append(ids, turn.ID())
	}
	crashes := 0
	for ; ; crashes++ {
		c := exec.Command(os.Args[0], "-test.run=^TestTurnThatKillsItsWorkerSparesTheOthers$")
		c.Env = append(os.Environ(), env+"="+path, env+"_TURNS="+strings.Join(ids, ","))
		out, err := c.CombinedOutput()
		if err == nil {
			break
		}
		if c.ProcessState.ExitCode() != 7 || crashes > 10 {
			t.Fatalf("life %d: %v\n%s", crashes, err, out)
		}
	}
	// A life that loses its lease on a busy machine cuts a call as a crash
	// does, so the calls count, not the crashes.
	asked := 0
	for _, r := range records(t, st.Session(thread.SessionKey{ID: "s0"})) {
		if r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent {
			asked++
		}
	}
	if want := thread.DefaultMaxRestarts + 1; asked != want || crashes < 1 || crashes > want {
		t.Errorf("the turn that kills was asked %d times in %d crashes, want %d times", asked, crashes, want)
	}
	if _, err := turns[0].Wait(t.Context()); !errors.Is(err, thread.ErrRestartLimit) {
		t.Errorf("the turn that kills: %v, want ErrRestartLimit", err)
	}
	for _, turn := range turns[1:] {
		if _, err := turn.Wait(t.Context()); err != nil {
			t.Errorf("a healthy turn: %v", err)
		}
	}
}

// gaugeModel holds each call until free is closed and counts, by the
// user's text, the calls that run at once.
type gaugeModel struct {
	free chan struct{}
	mu   sync.Mutex
	now  map[string]int
	most map[string]int
	in   chan string
}

func newGauge() *gaugeModel {
	return &gaugeModel{free: make(chan struct{}), now: map[string]int{}, most: map[string]int{}, in: make(chan string, 100)}
}

func (m *gaugeModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		text := req.Messages[0].Text()
		m.mu.Lock()
		m.now[text]++
		m.most[text] = max(m.most[text], m.now[text])
		m.mu.Unlock()
		defer func() {
			m.mu.Lock()
			m.now[text]--
			m.mu.Unlock()
		}()
		m.in <- text
		select {
		case <-m.free:
			_ = yield(core.ModelTextDelta{Text: "ok"}, nil) && yield(core.ModelFinish{Reason: core.StopEndTurn}, nil)
		case <-ctx.Done():
			yield(nil, ctx.Err())
		}
	}
}

// Turns whose model call was cut are asked again together until two more
// cuts would end them (four of five by default); from then on they are asked one at a time, while a new turn goes on
// beside them and one of them can still be canceled.
func TestSuspectTurnsAskOneAtATime(t *testing.T) {
	const n = 8
	st := thread.Memory(thread.ExternalWorkers())
	defer func() { _ = st.Close() }()
	life := func(m core.Model) (stop func()) {
		d, err := thread.Define("bot", core.New(m, core.Name("bot")))
		if err != nil {
			t.Fatal(err)
		}
		w, err := thread.NewWorker(st, d)
		if err != nil {
			t.Fatal(err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		done := make(chan error, 1)
		go func() { done <- w.Run(ctx, thread.ShutdownGrace(0)) }()
		return func() {
			cancel()
			if err := <-done; err != nil {
				t.Error(err)
			}
		}
	}
	send := func(id, text string) *thread.Turn {
		s := st.Session(thread.SessionKey{ID: id})
		d, err := thread.Define("bot", core.New(newGauge(), core.Name("bot")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Start(t.Context(), d); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(t.Context(), core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		return turn
	}
	var turns []*thread.Turn
	for i := range n {
		turns = append(turns, send(fmt.Sprintf("s%d", i), "old"))
	}
	for deploy := range thread.DefaultMaxRestarts - 1 { // each asks again what the one before cut
		m := newGauge()
		stop := life(m)
		for range n {
			<-m.in
		}
		stop()
		if m.most["old"] != n {
			t.Fatalf("life %d asked %d at once, want %d", deploy, m.most["old"], n)
		}
	}
	m := newGauge()
	stop := life(m)
	defer stop()
	<-m.in // one of the old turns holds the lane
	fresh := send("new", "new")
	if got := <-m.in; got != "new" {
		t.Fatalf("beside the turn asked alone runs %q, want the new turn", got)
	}
	canceled := 0
	for _, turn := range turns {
		if err := turn.Cancel(t.Context()); err != nil {
			t.Fatal(err)
		}
		if _, err := turn.Wait(t.Context()); !errors.Is(err, thread.ErrCanceled) {
			t.Fatalf("a canceled turn ended %v", err)
		}
		if canceled++; canceled == 2 {
			break
		}
	}
	close(m.free)
	for _, turn := range append(turns[2:], fresh) {
		if _, err := turn.Wait(t.Context()); err != nil {
			t.Error(err)
		}
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.most["old"] != 1 {
		t.Errorf("%d turns near their limit were asked at once, want 1", m.most["old"])
	}
}

// killableModel answers after 30 ms; asked "poison" it kills its worker
// after 5 ms: kill cancels the Run, and no call beside it is recorded.
type killableModel struct {
	kill   context.CancelFunc
	poison *atomic.Int64
	wait   time.Duration
}

func (m killableModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		wait := m.wait
		if req.Messages[0].Text() == "poison" {
			m.poison.Add(1)
			time.AfterFunc(5*time.Millisecond, m.kill)
			wait = time.Hour
		}
		select {
		case <-time.After(wait):
			_ = yield(core.ModelTextDelta{Text: "ok"}, nil) && yield(core.ModelFinish{Reason: core.StopEndTurn}, nil)
		case <-ctx.Done():
			yield(nil, ctx.Err())
		}
	}
}

// Turns that kill their worker each time end at MaxRestarts, after
// MaxRestarts+1 calls each, and every healthy turn is answered.
func TestHealthyTurnsOutliveTheOnesThatKill(t *testing.T) {
	for _, tc := range []struct{ poison, healthy, workers, slots, restarts int }{
		{1, 3, 1, 0, 0},
		{1, 50, 1, 0, 0},
		{2, 3, 1, 0, 0},
		{2, 50, 1, 0, 0},
		{1, 50, 2, 0, 0},
		{2, 50, 2, 0, 0},
		{1, 3, 1, 1, 0},
		{1, 50, 1, 8, 0},
		{1, 3, 1, 0, 1},
		{1, 3, 1, 0, 2},
		{1, 3, 1, 0, 3},
	} {
		t.Run(fmt.Sprintf("%+v", tc), func(t *testing.T) {
			st := thread.Memory(thread.ExternalWorkers())
			defer func() { _ = st.Close() }()
			var asked atomic.Int64
			define := func(m core.Model) *thread.Definition {
				d, err := thread.Define("bot", core.New(m, core.Name("bot")), thread.MaxRestarts(tc.restarts))
				if err != nil {
					t.Fatal(err)
				}
				return d
			}
			d := define(newGauge())
			turns := make([]*thread.Turn, tc.poison+tc.healthy)
			for i := range turns {
				s := st.Session(thread.SessionKey{ID: fmt.Sprintf("s%02d", i)})
				if _, err := s.Start(t.Context(), d); err != nil {
					t.Fatal(err)
				}
				text := "hello"
				if i < tc.poison {
					text = "poison"
				}
				turn, err := s.Send(t.Context(), core.User(text))
				if err != nil {
					t.Fatal(err)
				}
				turns[i] = turn
			}
			all, stop := context.WithCancel(t.Context())
			var procs sync.WaitGroup
			for range tc.workers {
				procs.Go(func() { // one process, started again each time it dies
					for all.Err() == nil {
						ctx, kill := context.WithCancel(all)
						w, err := thread.NewWorker(st, define(killableModel{kill: kill, poison: &asked, wait: 30 * time.Millisecond}))
						if err == nil {
							err = w.Run(ctx, thread.ShutdownGrace(0), thread.Concurrency(tc.slots))
						}
						kill()
						if err != nil {
							t.Error(err)
							return
						}
					}
				})
			}
			for i, turn := range turns {
				_, err := turn.Wait(t.Context())
				if i < tc.poison && !errors.Is(err, thread.ErrRestartLimit) {
					t.Errorf("a turn that kills: %v, want ErrRestartLimit", err)
				} else if i >= tc.poison && err != nil {
					t.Errorf("a healthy turn: %v", err)
				}
			}
			stop()
			procs.Wait()
			limit := tc.restarts
			if limit == 0 {
				limit = thread.DefaultMaxRestarts
			}
			if got, most := asked.Load(), int64(tc.poison*(limit+1)); got > most || tc.poison == 1 && got != most {
				t.Errorf("the turns that kill were asked %d times, want %d", got, most)
			}
		})
	}
}

// cutTimes makes n turns whose model call is cut, together, cuts times.
func cutTimes(t *testing.T, st *thread.Storage, n, cuts int, opts ...thread.DefineOption) []*thread.Turn {
	t.Helper()
	var turns []*thread.Turn
	for i := range n {
		d, err := thread.Define("bot", core.New(newGauge(), core.Name("bot")), opts...)
		if err != nil {
			t.Fatal(err)
		}
		s := st.Session(thread.SessionKey{ID: fmt.Sprintf("s%02d", i)})
		if _, err := s.Start(t.Context(), d); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(t.Context(), core.User("hello"))
		if err != nil {
			t.Fatal(err)
		}
		turns = append(turns, turn)
	}
	for range cuts {
		m := newGauge()
		stop := serveUntil(t, st, m, opts...)
		for range n {
			<-m.in
		}
		stop()
	}
	return turns
}

// serveUntil serves st with model m until stop, which cuts its calls off.
func serveUntil(t *testing.T, st *thread.Storage, m core.Model, opts ...thread.DefineOption) (stop func()) {
	t.Helper()
	d, err := thread.Define("bot", core.New(m, core.Name("bot")), opts...)
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, d)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx, thread.ShutdownGrace(0)) }()
	return func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}
}

// Workers of one store share the turns near their limit: each asks one at
// a time, none is asked twice, and all are answered.
func TestWorkersShareTheTurnsAskedAlone(t *testing.T) {
	const n, workers = 12, 3
	st := thread.Memory(thread.ExternalWorkers())
	defer func() { _ = st.Close() }()
	turns := cutTimes(t, st, n, thread.DefaultMaxRestarts-1)
	var ms []*gaugeModel
	for range workers {
		m := newGauge()
		ms = append(ms, m)
		defer serveUntil(t, st, m)()
	}
	for _, m := range ms {
		<-m.in // each worker's own line runs
	}
	for _, m := range ms {
		close(m.free)
	}
	for _, turn := range turns {
		if _, err := turn.Wait(t.Context()); err != nil {
			t.Error(err)
		}
	}
	calls := workers
	for i, m := range ms {
		calls += len(m.in)
		m.mu.Lock()
		if m.most["hello"] != 1 {
			t.Errorf("worker %d asked %d at once", i, m.most["hello"])
		}
		m.mu.Unlock()
	}
	if calls != n {
		t.Errorf("%d model calls for %d turns", calls, n)
	}
}

// slowSummary counts the summaries it writes at once.
type slowSummary struct{ now, most, made atomic.Int64 }

func (s *slowSummary) Summarize(context.Context, thread.SummaryInput) (thread.Summary, error) {
	s.most.Store(max(s.most.Load(), s.now.Add(1)))
	defer s.now.Add(-1)
	s.made.Add(1)
	time.Sleep(20 * time.Millisecond)
	return thread.Summary{Text: "so far"}, nil
}

// The compaction before a model call is part of the call that is asked
// alone: of the turns near their limit one at a time compacts, and all are
// answered.
func TestTurnAskedAloneCompactsAlone(t *testing.T) {
	const n = 4
	st := thread.Memory(thread.ExternalWorkers())
	defer func() { _ = st.Close() }()
	var on atomic.Bool
	sum := &slowSummary{}
	opts := []thread.DefineOption{thread.MaxRestarts(1), thread.Compaction(thread.CompactionConfig{Window: 100_000, KeepRecent: 1,
		Trigger: func(thread.TriggerInput) bool { return on.Load() }, Summarizer: sum})}
	send := func(turns []*thread.Turn) []*thread.Turn {
		for i := range n {
			turn, err := st.Session(thread.SessionKey{ID: fmt.Sprintf("s%02d", i)}).Send(t.Context(), core.User("more"))
			if err != nil {
				t.Fatal(err)
			}
			turns = append(turns, turn)
		}
		return turns
	}
	answered := func(turns []*thread.Turn) {
		for _, turn := range turns {
			if _, err := turn.Wait(t.Context()); err != nil {
				t.Error(err)
			}
		}
	}
	first := cutTimes(t, st, n, 0, opts...)
	stop := serveUntil(t, st, killableModel{wait: time.Millisecond}, opts...)
	answered(send(first))
	stop()
	last := send(nil)
	m := newGauge()
	stop = serveUntil(t, st, m, opts...)
	for range n {
		<-m.in
	}
	stop()
	on.Store(true)
	stop = serveUntil(t, st, killableModel{wait: time.Millisecond}, opts...)
	defer stop()
	answered(last)
	if sum.made.Load() != n || sum.most.Load() != 1 {
		t.Errorf("%d compactions, %d at once; want %d, one at a time", sum.made.Load(), sum.most.Load(), n)
	}
}
