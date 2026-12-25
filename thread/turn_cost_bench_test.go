package thread_test

import (
	"context"
	"fmt"
	"iter"
	"path/filepath"
	"runtime"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
)

// The cost of one turn on the write path: what a Worker spends from the
// row a Send offers to the turn's end, with a model and tools that answer
// at once. Read B/op and allocs/op; the time of a SQLite turn is the
// disk's. Every session has ten turns before the measured ones and is
// left after sixty, so a turn's price does not depend on b.N:
//
//	go test -run '^$' -bench BenchmarkTurn -benchtime 200x ./thread

const (
	benchWarmup = 10
	benchTurns  = 50
)

type benchShape struct {
	steps, calls int
	tool         string
	signed       bool
	compact      bool
}

var benchShapes = []struct {
	name string
	benchShape
}{
	{"text", benchShape{}},
	{"one-tool", benchShape{steps: 1, calls: 1, tool: "lookup"}},
	{"ten-in-a-row", benchShape{steps: 10, calls: 1, tool: "lookup"}},
	{"ten-parallel", benchShape{steps: 1, calls: 10, tool: "lookup"}},
	{"approval", benchShape{steps: 1, calls: 1, tool: "refund"}},
	{"approval-signed", benchShape{steps: 1, calls: 1, tool: "refund", signed: true}},
	{"subagent", benchShape{steps: 1, calls: 1, tool: "research"}},
}

// Stream answers from what the request holds: the calls of each step, then a text.
func (m benchShape) Stream(_ context.Context, r core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	done := 0
	for _, msg := range slices.Backward(r.Messages) {
		if msg.Role == core.RoleUser {
			break
		}
		if msg.Role == core.RoleAssistant {
			done++
		}
	}
	return func(yield func(core.ModelEvent, error) bool) {
		end := core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 100, OutputTokens: 10}}
		if done < m.steps {
			end.Reason = core.StopToolCalls
			for i := range m.calls {
				if !yield(core.ModelToolCall{ID: fmt.Sprintf("call_%d_%d", done, i), Name: m.tool, Args: []byte(`{"prompt":"order 1234"}`)}, nil) {
					return
				}
			}
		} else if !yield(core.ModelTextDelta{Text: "It is on its way."}, nil) {
			return
		}
		yield(end, nil)
	}
}

var benchKey = thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}

type benchDesk struct {
	st  *thread.Storage
	w   *thread.Worker
	def *thread.Definition
	m   benchShape
	n   int
}

func newBenchDesk(b *testing.B, store string, m benchShape) *benchDesk {
	b.Helper()
	ring, err := thread.NewKeyring(benchKey)
	if err != nil {
		b.Fatal(err)
	}
	sopts := []thread.StorageOption{thread.InsecureDerivedKeys(), thread.ApproverKeys(ring)}
	st := thread.Memory(sopts...)
	if store == "sqlite" {
		if st, err = thread.SQLite(filepath.Join(b.TempDir(), "weft.db"), sopts...); err != nil {
			b.Fatal(err)
		}
	}
	return newBenchDeskOn(b, st, m)
}

func newBenchDeskOn(b testing.TB, st *thread.Storage, m benchShape) *benchDesk {
	b.Helper()
	d := &benchDesk{st: st, m: m}
	var err error
	b.Cleanup(func() { _ = d.st.Close() })
	opts := []core.Option{core.Parallelism(10), core.MaxSteps(20)}
	var dopts []thread.DefineOption
	switch m.tool {
	case "lookup":
		opts = append(opts, core.Tools(benchTool("lookup", false)))
	case "refund":
		opts = append(opts, core.Tools(benchTool("refund", true)))
	case "research":
		child, err := thread.Define("researcher", core.New(benchShape{}))
		if err != nil {
			b.Fatal(err)
		}
		dopts = append(dopts, benchChild("research", "Research an order.", child))
	}
	if m.compact {
		dopts = append(dopts, thread.Compaction(thread.CompactionConfig{Window: 10_000, Reserve: 1000, KeepRecent: 200, MinTurnsBetween: 20,
			Trigger: func(thread.TriggerInput) bool { return true }, Summarizer: benchSummary{}}))
	}
	if m.signed {
		dopts = append(dopts, thread.RequireSignedDecisions())
	}
	if d.def, err = thread.Define("desk", core.New(m, opts...), dopts...); err != nil {
		b.Fatal(err)
	}
	if d.w, err = thread.NewWorker(d.st, d.def); err != nil {
		b.Fatal(err)
	}
	return d
}

func (d *benchDesk) start(b testing.TB) *thread.Session {
	b.Helper()
	d.n++
	s := d.st.Session(thread.SessionKey{ID: fmt.Sprintf("run-%06d", d.n)})
	if _, err := s.Start(b.Context(), d.def); err != nil {
		b.Fatal(err)
	}
	return s
}

// work serves every due session until none is, as a queue's consumer does.
func (d *benchDesk) work(b *testing.B) {
	b.Helper()
	for {
		due, err := d.w.Due(b.Context())
		if err != nil {
			b.Fatal(err)
		}
		if len(due) == 0 {
			return
		}
		for _, k := range due {
			if _, err := d.w.Wake(b.Context(), k); err != nil {
				b.Fatal(err)
			}
		}
	}
}

func (d *benchDesk) turn(b *testing.B, s *thread.Session) {
	b.Helper()
	turn, err := s.Send(b.Context(), core.User("Where is order 12345678?"))
	if err != nil {
		b.Fatal(err)
	}
	d.work(b)
	res, err := turn.Wait(b.Context())
	if err != nil {
		b.Fatal(err)
	}
	if d.m.tool == "refund" {
		d.approve(b, res)
		d.work(b)
		if res, err = turn.Wait(b.Context()); err != nil {
			b.Fatal(err)
		}
	}
	if res.State != thread.TurnAnswered || len(res.Run.Steps) != d.m.steps+1 {
		b.Fatalf("the turn is %s after %d steps", res.State, len(res.Run.Steps))
	}
}

func (d *benchDesk) approve(b *testing.B, res thread.Result) {
	b.Helper()
	if len(res.ToolApprovals) != 1 {
		b.Fatalf("%s with %d approvals", res.State, len(res.ToolApprovals))
	}
	a := res.ToolApprovals[0]
	h := d.st.ToolApproval(a.ID)
	if !d.m.signed {
		if err := h.Approve(b.Context()); err != nil {
			b.Fatal(err)
		}
		return
	}
	sd, err := benchKey.Sign(a, core.ApproveToolCall(a.Call.ID))
	if err != nil {
		b.Fatal(err)
	}
	if err := h.Submit(b.Context(), sd); err != nil {
		b.Fatal(err)
	}
}

func BenchmarkTurn(b *testing.B) {
	for _, store := range []string{"mem", "sqlite"} {
		for _, sh := range benchShapes {
			b.Run(store+"/"+sh.name, func(b *testing.B) {
				d := newBenchDesk(b, store, sh.benchShape)
				b.ReportAllocs()
				var s *thread.Session
				for i := range b.N {
					if i%benchTurns == 0 {
						b.StopTimer()
						s = d.start(b)
						for range benchWarmup {
							d.turn(b, s)
						}
						b.StartTimer()
					}
					d.turn(b, s)
				}
			})
		}
	}
}

// BenchmarkTurnLong is a turn with one tool of a session that has a
// thousand of them: what grows with the session's length. compacted has a
// summary about every twenty turns.
func BenchmarkTurnLong(b *testing.B) {
	for _, name := range []string{"plain", "compacted"} {
		b.Run(name, func(b *testing.B) {
			d := newBenchDesk(b, "mem", benchShape{steps: 1, calls: 1, tool: "lookup", compact: name == "compacted"})
			s := d.start(b)
			for range 1000 {
				d.turn(b, s)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				d.turn(b, s)
			}
		})
	}
}

type benchSummary struct{}

func (benchSummary) Summarize(context.Context, thread.SummaryInput) (thread.Summary, error) {
	return thread.Summary{Text: "Orders were looked up."}, nil
}

// BenchmarkWakeIdle is a wake that finds nothing to do: a queue's second delivery.
func BenchmarkWakeIdle(b *testing.B) {
	for _, store := range []string{"mem", "sqlite"} {
		b.Run(store, func(b *testing.B) {
			d := newBenchDesk(b, store, benchShape{})
			s := d.start(b)
			for range benchWarmup {
				d.turn(b, s)
			}
			b.ReportAllocs()
			b.ResetTimer()
			for range b.N {
				if _, err := d.w.Wake(b.Context(), s.Key()); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// BenchmarkWaitingSession is what a session that waits for a person holds:
// the live heap and the goroutines, on a store that keeps its data on disk.
func BenchmarkWaitingSession(b *testing.B) {
	heap := func() (uint64, int) {
		time.Sleep(10 * time.Millisecond)
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return m.HeapAlloc, runtime.NumGoroutine()
	}
	d := newBenchDesk(b, "sqlite", benchShape{steps: 1, calls: 1, tool: "refund"})
	wait := func() {
		if _, err := d.start(b).Send(b.Context(), core.User("Pay order 12345678 back.")); err != nil {
			b.Fatal(err)
		}
		d.work(b)
	}
	for range 5 {
		wait()
	}
	before, gor := heap()
	b.ResetTimer()
	for range b.N {
		wait()
	}
	b.StopTimer()
	after, more := heap()
	b.ReportMetric(float64(int64(after)-int64(before))/float64(b.N), "live-B/session")
	b.ReportMetric(float64(more-gor)/float64(b.N), "goroutines/session")
	runtime.KeepAlive(d)
}

func benchTool(name string, ask bool) *core.ToolDef {
	policy := core.NoApproval()
	if ask {
		policy = core.RequireApproval()
	}
	return core.Tool(name, "Work on an order.", func(context.Context, struct {
		Prompt string `json:"prompt"`
	}) (string, error) {
		return "shipped", nil
	}, policy)
}

func benchChild(name, text string, d *thread.Definition) thread.DefineOption {
	return thread.Subagent(name, text, d, thread.ToolPolicy(core.NoApproval()))
}
