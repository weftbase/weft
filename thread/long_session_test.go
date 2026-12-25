package thread_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// Benchmarks of long sessions: what one call costs in time, bytes,
// allocations and store calls as the session grows (100 to 40,000
// records) and by what it holds.
//
//	go test ./thread -run '^$' -bench 'LongSession/op=turn/.*/n=10000' -benchtime 20x
//
// WEFT_LONG_DIR names a folder to keep the built sessions in: building
// the longest takes minutes.

// longShape is what the turns of a long session hold.
type longShape struct {
	name    string
	result  int  // the bytes of a tool result
	gated   bool // each call waits for a person
	compact bool // the context is summarized as it fills
	branch  bool // every fifth turn goes back three turns
}

var longShapes = []longShape{
	{name: "plain", result: 200},
	{name: "big", result: 16 << 10},
	{name: "approval", result: 200, gated: true},
	{name: "compact", result: 2 << 10, compact: true},
	{name: "branch", result: 200, branch: true},
}

// longModel asks for two calls after a user's message and answers with a
// text after their results; it reports a quarter of the text it was
// shown as its input tokens.
type longModel struct{}

func (longModel) Stream(_ context.Context, r core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		n := 0
		for _, m := range r.Messages {
			for _, p := range m.Content {
				switch p := p.(type) {
				case core.TextPart:
					n += len(p.Text)
				case core.ToolResultPart:
					n += len(p.Content)
				case core.ToolCallPart:
					n += len(p.Args)
				}
			}
		}
		fin := core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: int64(n / 4), OutputTokens: 20}}
		if r.Messages[len(r.Messages)-1].Role == core.RoleTool {
			_ = yield(core.ModelTextDelta{Text: strings.Repeat("done ", 40)}, nil) && yield(fin, nil)
			return
		}
		fin.Reason = core.StopToolCalls
		for i := range 2 {
			if !yield(core.ModelToolCall{ID: "c" + strconv.Itoa(i), Name: "look", Args: []byte(`{"q":"order ` + strconv.Itoa(i) + `"}`)}, nil) {
				return
			}
		}
		yield(fin, nil)
	}
}

type longSummary struct{}

func (longSummary) Summarize(context.Context, thread.SummaryInput) (thread.Summary, error) {
	return thread.Summary{Text: strings.Repeat("what was done. ", 60)}, nil
}

type longKeys struct{}

func (longKeys) Secret(context.Context, string) ([]byte, error) {
	return []byte("0123456789abcdef0123456789abcdef"), nil
}

func (longKeys) Destroy(context.Context, string) error { return nil }

func (sh longShape) definition(tb testing.TB) *thread.Definition {
	policy := core.NoApproval()
	if sh.gated {
		policy = core.RequireApproval()
	}
	out := strings.Repeat("x", sh.result)
	look := core.Tool("look", "Look.", func(context.Context, struct {
		Q string `json:"q"`
	}) (string, error) {
		return out, nil
	}, policy)
	var opts []thread.DefineOption
	if sh.compact {
		opts = append(opts, thread.Compaction(thread.CompactionConfig{Window: 40_000, Reserve: 10_000, KeepRecent: 5_000, Summarizer: longSummary{}}))
	}
	return mustDefineAs(tb, "long", core.New(longModel{}, look), opts...)
}

// oneMoreTurn runs one more turn of s to its end.
func oneMoreTurn(tb testing.TB, st *thread.Storage, w *thread.Worker, s *thread.Session, sh longShape) *thread.Turn {
	ctx := context.Background()
	turn, err := s.Send(ctx, core.User("look at the next order, please"))
	if err != nil {
		tb.Fatal(err)
	}
	for {
		if _, err := w.Wake(ctx, s.Key()); err != nil {
			tb.Fatal(err)
		}
		if !sh.gated {
			break
		}
		as, err := s.ToolApprovals(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		if len(as) == 0 {
			break
		}
		for _, a := range as {
			if err := st.ToolApproval(a.ID).Approve(ctx); err != nil {
				tb.Fatal(err)
			}
		}
	}
	return turn
}

var (
	longMu    sync.Mutex
	longBuilt = map[string][]byte{}
)

// longExport is a session of sh of at least n records, exported.
func longExport(tb testing.TB, sh longShape, n int) []byte {
	longMu.Lock()
	defer longMu.Unlock()
	name := fmt.Sprintf("%s-%d.jsonl", sh.name, n)
	if b := longBuilt[name]; b != nil {
		return b
	}
	dir := os.Getenv("WEFT_LONG_DIR")
	if dir != "" {
		if b, err := os.ReadFile(filepath.Join(dir, name)); err == nil {
			longBuilt[name] = b
			return b
		}
	}
	ctx := context.Background()
	st, w, s := longStorage(tb, memstore.New(time.Now), sh)
	defer func() { _ = st.Close() }()
	if _, err := s.Start(ctx, sh.definition(tb), thread.Title("long"), thread.Metadata(map[string]string{"tenant": "acme"})); err != nil {
		tb.Fatal(err)
	}
	var ends []string // the entry each turn ended with
	for i := 1; ; i++ {
		oneMoreTurn(tb, st, w, s, sh)
		status, err := s.Status(ctx)
		if err != nil {
			tb.Fatal(err)
		}
		if int(status.Head) >= n {
			break
		}
		ends = append(ends, status.Leaf)
		if sh.branch && i%5 == 0 {
			if err := s.Branch(ctx, ends[len(ends)-4]); err != nil {
				tb.Fatal(err)
			}
		}
	}
	var out bytes.Buffer
	if err := s.Export(ctx, &out); err != nil {
		tb.Fatal(err)
	}
	longBuilt[name] = out.Bytes()
	if dir != "" {
		if err := os.WriteFile(filepath.Join(dir, name), out.Bytes(), 0o600); err != nil {
			tb.Fatal(err)
		}
	}
	return out.Bytes()
}

// longStorage is a Storage over js with one Worker of sh, and the long
// session on it.
func longStorage(tb testing.TB, js journal.Store, sh longShape) (*thread.Storage, *thread.Worker, *thread.Session) {
	st, err := thread.NewStorage(js, thread.Keys(longKeys{}), thread.CacheBytes(1<<30))
	if err != nil {
		tb.Fatal(err)
	}
	return st, mustWorker(tb, st, sh.definition(tb)), st.Session(thread.SessionKey{ID: "long"})
}

// longStore is a store of the kind named that holds the exported session b.
func longStore(tb testing.TB, kind string, b []byte) journal.Store {
	var js journal.Store = memstore.New(time.Now)
	if kind == "sqlite" {
		s, err := sqlitestore.Open(filepath.Join(tb.TempDir(), "j.db"), time.Now)
		if err != nil {
			tb.Fatal(err)
		}
		tb.Cleanup(func() { _ = s.Close() })
		js = s
	}
	x, err := journal.ReadExport(bytes.NewReader(b))
	if err != nil {
		tb.Fatal(err)
	}
	if _, err := js.Import(context.Background(), x); err != nil {
		tb.Fatal(err)
	}
	return js
}

// longOps are the calls measured. cold: on a Storage that has read
// nothing yet, one for each round.
var longOps = []struct {
	name string
	cold bool
	run  func(tb testing.TB, l *longRun) error
}{
	{"open", true, func(_ testing.TB, l *longRun) error { _, err := l.s.Status(l.ctx); return err }},
	{"wake", true, func(tb testing.TB, l *longRun) error { oneMoreTurn(tb, l.st, l.w, l.s, l.sh); return nil }},
	{"turn", false, func(tb testing.TB, l *longRun) error { oneMoreTurn(tb, l.st, l.w, l.s, l.sh); return nil }},
	{"status", false, func(_ testing.TB, l *longRun) error { _, err := l.s.Status(l.ctx); return err }},
	{"messages", false, func(_ testing.TB, l *longRun) error { _, err := l.s.Messages(l.ctx); return err }},
	{"info", false, func(_ testing.TB, l *longRun) error { _, err := l.s.Info(l.ctx); return err }},
	{"usage", false, func(_ testing.TB, l *longRun) error { _, err := l.s.Usage(l.ctx); return err }},
	{"approvals", false, func(_ testing.TB, l *longRun) error { _, err := l.s.ToolApprovals(l.ctx); return err }},
	{"unknown", false, func(_ testing.TB, l *longRun) error { _, err := l.s.UnknownCalls(l.ctx); return err }},
	{"children", false, func(_ testing.TB, l *longRun) error { return readAll(l.s.Children(l.ctx)) }},
	{"audit", false, func(_ testing.TB, l *longRun) error { return readAll(l.s.ApprovalAudit(l.ctx)) }},
	{"path", false, func(_ testing.TB, l *longRun) error { _, err := l.s.Path(l.ctx, l.leaf); return err }},
	{"entries", false, func(_ testing.TB, l *longRun) error { return readAll(l.s.Entries(l.ctx)) }},
	{"entries-end", false, func(_ testing.TB, l *longRun) error { return readAll(l.s.Entries(l.ctx, thread.After(l.head-1))) }},
	{"events", false, func(_ testing.TB, l *longRun) error { return readAll(l.turn.Events(l.ctx)) }},
	{"wait", false, func(_ testing.TB, l *longRun) error { _, err := l.turn.Wait(l.ctx); return err }},
	{"watch-end", false, func(_ testing.TB, l *longRun) error {
		for _, err := range l.s.Watch(l.ctx, thread.After(l.head-1)) {
			return err
		}
		return nil
	}},
	{"fork", false, func(_ testing.TB, l *longRun) error { _, err := l.s.Fork(l.ctx, l.leaf); return err }},
	{"export", false, func(_ testing.TB, l *longRun) error { return l.s.Export(l.ctx, &l.out) }},
	{"import", true, func(_ testing.TB, l *longRun) error {
		st := thread.Memory(thread.Keys(longKeys{}))
		defer func() { _ = st.Close() }()
		_, err := st.Import(l.ctx, bytes.NewReader(l.exported))
		return err
	}},
	{"erase", true, func(tb testing.TB, l *longRun) error {
		b := tb.(*testing.B)
		b.StopTimer()
		st, _, s := longStorage(tb, longStore(tb, "mem", l.exported), l.sh)
		defer func() { _ = st.Close() }()
		b.StartTimer()
		return s.Erase(l.ctx, "ops")
	}},
	{"compact", false, func(_ testing.TB, l *longRun) error {
		if _, err := l.w.PreviewCompaction(l.ctx, l.s.Key()); !errors.Is(err, thread.ErrNothingToCompact) {
			return err
		}
		return nil
	}},
}

func readAll[T any](it iter.Seq2[T, error]) error {
	for _, err := range it {
		if err != nil {
			return err
		}
	}
	return nil
}

// longRun is one long session under measurement.
type longRun struct {
	ctx      context.Context
	sh       longShape
	st       *thread.Storage
	w        *thread.Worker
	s        *thread.Session
	turn     *thread.Turn // the last one, ended
	head     uint64
	leaf     string
	out      bytes.Buffer
	exported []byte
}

// quiet drops the log lines of a benchmark's sessions.
func quiet(b *testing.B) {
	was := slog.Default()
	slog.SetDefault(slog.New(slog.DiscardHandler))
	b.Cleanup(func() { slog.SetDefault(was) })
}

func BenchmarkLongSession(b *testing.B) {
	quiet(b)
	for _, op := range longOps {
		for _, kind := range []string{"mem", "sqlite"} {
			for _, sh := range longShapes {
				for _, n := range []int{100, 1_000, 10_000, 40_000} {
					b.Run(fmt.Sprintf("op=%s/store=%s/shape=%s/n=%d", op.name, kind, sh.name, n), func(b *testing.B) {
						exported := longExport(b, sh, n)
						js := newCallStore(longStore(b, kind, exported))
						l := &longRun{ctx: context.Background(), sh: sh, exported: exported}
						l.st, l.w, l.s = longStorage(b, js, sh)
						defer func() { _ = l.st.Close() }()
						if !op.cold {
							l.turn = oneMoreTurn(b, l.st, l.w, l.s, sh)
							status, err := l.s.Status(l.ctx)
							if err != nil {
								b.Fatal(err)
							}
							l.head, l.leaf = status.Head, status.Leaf
						}
						if l.sh.compact && op.name == "compact" || op.name != "compact" {
							calls := 0
							b.ReportAllocs()
							runtime.GC()
							b.ResetTimer()
							for range b.N {
								if op.cold {
									b.StopTimer()
									_ = l.st.Close()
									l.st, l.w, l.s = longStorage(b, js, sh)
									b.StartTimer()
								}
								l.out.Reset()
								js.take()
								if err := op.run(b, l); err != nil {
									b.Fatal(err)
								}
								calls += js.take().total()
							}
							b.ReportMetric(float64(calls)/float64(b.N), "calls/op")
							return
						}
						b.Skip("this shape has no compaction configured")
					})
				}
			}
		}
	}
}

// BenchmarkLongSessionHeap is the live heap one cached long session
// takes, beside the bytes of its export.
func BenchmarkLongSessionHeap(b *testing.B) {
	quiet(b)
	heap := func() float64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return float64(m.HeapAlloc)
	}
	for _, sh := range longShapes {
		for _, n := range []int{100, 1_000, 10_000} {
			b.Run(fmt.Sprintf("shape=%s/n=%d", sh.name, n), func(b *testing.B) {
				exported := longExport(b, sh, n)
				js := longStore(b, "sqlite", exported)
				var held float64
				for range b.N {
					before := heap()
					st, _, s := longStorage(b, js, sh)
					if _, err := s.Status(context.Background()); err != nil {
						b.Fatal(err)
					}
					held += heap() - before
					_ = st.Close()
				}
				b.ReportMetric(held/float64(b.N), "heap-B")
				b.ReportMetric(float64(len(exported)), "export-B")
			})
		}
	}
}

// BenchmarkWaiters is one turn of a session of 1,000 records that n
// callers wait for (Turn.Wait) while it runs.
func BenchmarkWaiters(b *testing.B) {
	quiet(b)
	sh := longShapes[0]
	for _, n := range []int{1, 10, 100, 1_000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			ctx := context.Background()
			js := newCallStore(longStore(b, "mem", longExport(b, sh, 1_000)))
			st, w, s := longStorage(b, js, sh)
			defer func() { _ = st.Close() }()
			oneMoreTurn(b, st, w, s, sh)
			b.ReportAllocs()
			calls := 0
			for range b.N {
				turn, err := s.Send(ctx, core.User("look at the next order, please"))
				if err != nil {
					b.Fatal(err)
				}
				js.take()
				var waits sync.WaitGroup
				for range n {
					waits.Go(func() {
						if _, err := turn.Wait(ctx); err != nil {
							b.Error(err)
						}
					})
				}
				time.Sleep(20 * time.Millisecond) // all of them wait
				if _, err := w.Wake(ctx, s.Key()); err != nil {
					b.Fatal(err)
				}
				waits.Wait()
				calls += js.take().total()
			}
			b.ReportMetric(float64(calls)/float64(b.N), "calls/op")
		})
	}
}

// BenchmarkSessionList is the list of n sessions.
func BenchmarkSessionList(b *testing.B) {
	quiet(b)
	for _, n := range []int{100, 1_000} {
		b.Run(fmt.Sprintf("n=%d", n), func(b *testing.B) {
			ctx, js := context.Background(), newCallStore(memstore.New(time.Now))
			st, _, _ := longStorage(b, js, longShapes[0])
			defer func() { _ = st.Close() }()
			def := longShapes[0].definition(b)
			for i := range n {
				if _, err := st.Session(thread.SessionKey{ID: "s" + strconv.Itoa(i)}).Start(ctx, def); err != nil {
					b.Fatal(err)
				}
			}
			js.take()
			b.ReportAllocs()
			for b.Loop() {
				if err := readAll(st.Sessions(ctx, thread.SessionQuery{})); err != nil {
					b.Fatal(err)
				}
			}
			b.ReportMetric(float64(js.take().total())/float64(b.N), "calls/op")
		})
	}
}
