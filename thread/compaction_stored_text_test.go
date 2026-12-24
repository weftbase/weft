package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// summarizerFunc is a Summarizer from a function.
type summarizerFunc func(context.Context, thread.SummaryInput) (thread.Summary, error)

func (f summarizerFunc) Summarize(ctx context.Context, in thread.SummaryInput) (thread.Summary, error) {
	return f(ctx, in)
}

// A compaction error that ends a turn is stored (the overflow re-run's
// failure, in the turn-end record's error payload), so its text names
// no Go identifier: each user hook is named in plain words, the same
// whatever the option that set it is called. The one log line of a
// panic names the field that set the hook.
func TestStoredCompactionErrorsNameNoIdentifiers(t *testing.T) {
	boom := func() { panic("boom") }
	for _, tc := range []struct {
		name string
		cfg  thread.CompactionConfig
		want string
		logs string // the field a panic's log line names
	}{
		{"skip", thread.CompactionConfig{Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.SkipCompaction(), nil
		}}, "compaction canceled by the before hook", ""},
		{"before error", thread.CompactionConfig{Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			return thread.KeepPlan(), errors.New("nope")
		}}, "the before hook: nope", ""},
		{"before panic", thread.CompactionConfig{Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
			boom()
			return thread.KeepPlan(), nil
		}}, "the before hook panicked: boom", "CompactionConfig.Before"},
		{"moved first kept", thread.CompactionConfig{Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			p.FirstKept = "nowhere"
			return thread.KeepPlan(), nil
		}}, `no such record: record "nowhere": the before hook moved the first record kept there, no message on the path`, ""},
		{"bad pin", thread.CompactionConfig{Before: func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			p.Pinned = []string{"nowhere"}
			return thread.KeepPlan(), nil
		}}, `no such record: record "nowhere": the before hook pinned it, no record that carries a message`, ""},
		{"estimator panic", thread.CompactionConfig{Estimator: estimatorFunc(func([]core.Message) int64 { boom(); return 0 })},
			"the token estimate failed: the estimator panicked: boom", "CompactionConfig.Estimator"},
		{"summarizer panic", thread.CompactionConfig{Summarizer: summarizerFunc(func(context.Context, thread.SummaryInput) (thread.Summary, error) {
			boom()
			return thread.Summary{}, nil
		})}, "every summarizer failed, the last: the summarizer panicked: boom", "CompactionConfig.Summarizer"},
		{"summary model panic", thread.CompactionConfig{SummaryModel: panicModel{}},
			"every summarizer failed, the last: the summarizer panicked: model blew up", "CompactionConfig.SummaryModel"},
		{"check panic", thread.CompactionConfig{CheckSummary: func(thread.Summary) error { boom(); return nil }},
			"every summarizer failed, the last: the summary check panicked: boom", "CompactionConfig.CheckSummary"},
		{"nothing to compact", thread.CompactionConfig{KeepRecent: 1 << 20},
			"nothing to compact: the tail past the boundary is all kept raw", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			cfg := tc.cfg
			if cfg.KeepRecent == 0 {
				cfg.KeepRecent = 1
			}
			if cfg.SummaryModel == nil && cfg.Summarizer == nil {
				cfg.SummaryModel = wefttest.Script(wefttest.Say("summary"), wefttest.Say("summary"))
			}
			m := &overflowModel{at: 2, inner: wefttest.Script(wefttest.Say("a1"), wefttest.Say("a2"), wefttest.Say("never"))}
			log := &hookLog{}
			s := mustCreate(t, ctx, thread.Memory(), core.New(m, core.Name("test-agent"), log.option()), thread.Compaction(cfg))
			for _, q := range []string{"q1", "q2"} {
				turn, _ := s.Send(ctx, core.User(q))
				if _, err := wait(t, turn); err != nil {
					t.Fatal(err)
				}
			}
			turn, _ := s.Send(ctx, core.User("q3"))
			if _, err := wait(t, turn); err == nil {
				t.Fatal("the overflowed turn succeeded")
			}
			var stored string
			for _, r := range records(t, s) {
				if r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd {
					var p struct{ Error string }
					_ = json.Unmarshal(r.Payload.Inline, &p)
					stored = p.Error
				}
			}
			if !strings.Contains(stored, tc.want) {
				t.Errorf("stored turn-end error = %q, want it to hold %q", stored, tc.want)
			}
			if strings.Contains(stored, "CompactionConfig") || strings.Contains(stored, "FirstKept") || strings.Contains(stored, "KeepRecent") {
				t.Errorf("stored turn-end error names an identifier: %q", stored)
			}
			if tc.logs != "" && log.panics(tc.logs) == 0 {
				t.Errorf("no panic logged under hook=%s:\n%s", tc.logs, log.buf.String())
			}
		})
	}
}
