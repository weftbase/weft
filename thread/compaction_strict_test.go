package thread_test

import (
	"context"
	"errors"
	"iter"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// strictModel answers "fine", but as a vendor's API does it refuses a
// request that ends with an assistant message (Claude 4.6 and later: no
// prefill), and one that carries tool calls or results and declares no
// tools.
type strictModel struct {
	mu      sync.Mutex
	reqs    []core.ModelRequest
	refused []string
}

func (m *strictModel) Stream(_ context.Context, r core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		if err := m.judge(r); err != nil {
			yield(nil, err)
			return
		}
		_ = yield(core.ModelTextDelta{Text: "fine"}, nil) &&
			yield(core.ModelFinish{Reason: core.StopEndTurn, Usage: core.Usage{InputTokens: 3900, OutputTokens: 5}}, nil)
	}
}

func (m *strictModel) judge(r core.ModelRequest) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reqs = append(m.reqs, r)
	why := ""
	if r.Messages[len(r.Messages)-1].Role == core.RoleAssistant {
		why = "400: the conversation must end with a user message"
	}
	for _, msg := range r.Messages {
		for _, p := range msg.Content {
			switch p.(type) {
			case core.ToolCallPart, core.ToolResultPart:
				if len(r.Tools) == 0 {
					why = "400: requests which include tool blocks must define tools"
				}
			}
		}
	}
	if why == "" {
		return nil
	}
	m.refused = append(m.refused, why)
	return errors.New(why)
}

// Every kind of compaction gets its summary from a model that refuses a
// request ending with an assistant message, and one with tool calls but no
// tools: over a range that ends with the model's answer, with tool calls in
// it, and after an earlier summary.
func TestSummaryOfAStrictModel(t *testing.T) {
	lookup := core.Tool("lookup", "Look up.", func(context.Context, struct {
		ID string `json:"id"`
	}) (string, error) {
		return "found 42", nil
	}, core.Idempotent(), core.NoApproval())
	for _, how := range []string{"manual", "preview", "automatic", "overflow"} {
		for _, tools := range []bool{false, true} {
			name := how
			if tools {
				name += " with tool calls"
			}
			t.Run(name, func(t *testing.T) {
				ctx := context.Background()
				first := wefttest.Say("a1")
				if tools {
					first = wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1", Args: `{"id":"x7"}`})
				}
				sum := &strictModel{}
				over := &overflowOnce{Model: wefttest.Script(append([]wefttest.Step{first}, heavy(12)...)...)}
				var failed []error
				// The turn that compacts keeps its own message alone; between
				// turns the last question and its answer stay. Either way the
				// range ends with an answer.
				keep := int64(1)
				if how == "manual" || how == "preview" {
					keep = 2
				}
				cfg := thread.CompactionConfig{KeepRecent: keep, Estimator: eachOne{}, SummaryModel: sum,
					Failed: func(_ context.Context, _ thread.Reason, err error) { failed = append(failed, err) }}
				auto := false
				if how == "automatic" {
					cfg.Window, cfg.Reserve = 4000, 500
					cfg.Trigger = func(thread.TriggerInput) bool { return auto }
				}
				s := mustCreate(t, ctx, thread.Memory(), core.New(over, core.Name("test-agent"), lookup), thread.Compaction(cfg))
				compact := func() {
					t.Helper()
					switch how {
					case "manual":
						compactNow(t, s)
					case "preview":
						p, err := previewCompaction(ctx, s)
						if err != nil {
							t.Fatal(err)
						}
						if err := s.ApplyCompaction(ctx, p); err != nil {
							t.Fatal(err)
						}
						idle(t, ctx, s)
					case "automatic":
						auto = true
						talk(t, s, "next")
						auto = false
					case "overflow":
						over.next()
						talk(t, s, "next")
					}
				}
				talk(t, s, "q1", "q2")
				compact()
				talk(t, s, "q3")
				compact() // with the previous summary
				if len(failed) != 0 || len(sum.refused) != 0 || len(sum.reqs) != 2 {
					t.Fatalf("%d summary requests, refused %q, failures %v", len(sum.reqs), sum.refused, failed)
				}
				if cs := compactions(t, s); len(cs) != 2 || cs[0].Summary != "fine" {
					t.Fatalf("compactions %+v", cs)
				}
				all := ""
				for _, m := range sum.reqs[0].Messages {
					all += m.Text()
				}
				if tools && (!strings.Contains(all, "lookup") || !strings.Contains(all, "x7") || !strings.Contains(all, "found 42")) {
					t.Errorf("the summary was asked without the tool call and its result: %q", all)
				}
				if got := sum.reqs[1].Messages[0].Text(); !strings.HasPrefix(got, "<weft-summary>\nfine\n</weft-summary>") {
					t.Errorf("the second summary starts from %q", got)
				}
			})
		}
	}
}

// overflowOnce is a model that refuses the request after next as too long.
type overflowOnce struct {
	core.Model
	mu  sync.Mutex
	now bool
}

func (m *overflowOnce) next() { m.mu.Lock(); m.now = true; m.mu.Unlock() }

func (m *overflowOnce) Stream(ctx context.Context, r core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.mu.Lock()
	now := m.now
	m.now = false
	m.mu.Unlock()
	if now {
		return func(yield func(core.ModelEvent, error) bool) { yield(nil, core.ErrContextOverflow) }
	}
	return m.Model.Stream(ctx, r)
}

// A stop stored while the compaction after a context overflow runs, which
// then fails for good: the turn ends canceled, as Turn.Cancel says, not with
// the failure, and the message that interrupts, or the next one, is answered.
func TestStopDuringAFailingOverflowCompaction(t *testing.T) {
	for _, busy := range []bool{false, true} {
		t.Run(map[bool]string{false: "Cancel", true: "BusyInterrupt"}[busy], func(t *testing.T) {
			ctx := context.Background()
			running, finish := make(chan struct{}), make(chan struct{})
			over := &overflowOnce{Model: wefttest.Script(says(3)...)}
			s := mustCreate(t, ctx, thread.Memory(), core.New(over, core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1,
				Summarizer: summarizerFunc(func(context.Context, thread.SummaryInput) (thread.Summary, error) {
					close(running)
					<-finish
					return thread.Summary{}, errors.New("summarizer down")
				})}))
			talk(t, s, "q1")
			over.next()
			turn, err := s.Send(ctx, core.User("q2"))
			if err != nil {
				t.Fatal(err)
			}
			<-running
			var next *thread.Turn
			if busy {
				next, err = s.Send(ctx, core.User("q3"), thread.BusyInterrupt)
			} else {
				err = turn.Cancel(ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			close(finish)
			if _, err := wait(t, turn); !errors.Is(err, thread.ErrCanceled) || errors.Is(err, thread.ErrNotRun) || strings.Contains(err.Error(), "summarizer down") {
				t.Errorf("the stopped turn: %v, want ErrCanceled alone", err)
			}
			if next == nil {
				if next, err = s.Send(ctx, core.User("q3")); err != nil {
					t.Fatal(err)
				}
			}
			if res, err := wait(t, next); err != nil || res.Text() != "a2" {
				t.Errorf("the next turn: %v, %v; want the model's second answer", res, err)
			}
		})
	}
}
