package thread_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// logged is a logger and the function that returns its lines that hold
// text.
func logged() (*slog.Logger, func(text string) []string) {
	var buf bytes.Buffer
	return slog.New(slog.NewTextHandler(&buf, nil)), func(text string) []string {
		var out []string
		for l := range strings.Lines(buf.String()) {
			if strings.Contains(l, text) {
				out = append(out, l)
			}
		}
		return out
	}
}

// A Worker says once for each definition that no window is known, so its
// sessions never compact on their own: a subagent's definition served
// twice included, a definition with a window, or with a 0 of its own for
// the model, not.
func TestNoContextWindowIsLogged(t *testing.T) {
	log, lines := logged()
	model := wefttest.Script(wefttest.Say("done"))
	agent := core.New(model, core.Logger(log))
	define := func(name string, opts ...thread.DefineOption) *thread.Definition {
		def, err := thread.Define(name, agent, opts...)
		if err != nil {
			t.Fatal(err)
		}
		return def
	}
	window := func(cfg thread.CompactionConfig) thread.DefineOption { return thread.Compaction(cfg) }
	kid := define("kid")
	defs := []*thread.Definition{
		define("lead", thread.Subagent("ask", "Asks.", kid, thread.ToolPolicy(core.NoApproval()))),
		kid,
		define("sized", window(thread.CompactionConfig{Window: 100_000})),
		define("none", window(thread.CompactionConfig{ModelWindows: map[core.ModelInfo]int64{core.InfoOf(model): 0}})),
	}
	if _, err := thread.NewWorker(thread.Memory(), defs...); err != nil {
		t.Fatal(err)
	}
	got := lines("no context window known for the model")
	if len(got) != 2 || !strings.Contains(got[0], "definition=lead") || !strings.Contains(got[1], "definition=kid") ||
		!strings.Contains(got[0], "level=WARN") {
		t.Fatalf("log %q, want one Warn line for lead and one for kid", got)
	}
}

// A compaction that fails before a model step is logged, with or without
// a Failed hook, and the turn goes on.
func TestAutomaticCompactionFailureIsLogged(t *testing.T) {
	for _, hook := range []bool{false, true} {
		log, lines := logged()
		told := 0
		cfg := thread.CompactionConfig{Window: 100, Reserve: 10, KeepRecent: 1,
			Trigger:    func(thread.TriggerInput) bool { return true },
			Summarizer: failingSummarizer{}}
		if hook {
			cfg.Failed = func(context.Context, thread.Reason, error) { told++ }
		}
		observedTurn(t, core.New(lookThenSay(), plainLook(), core.Logger(log)), thread.Compaction(cfg))
		got := lines("automatic compaction failed")
		if len(got) != 1 || !strings.Contains(got[0], "level=WARN") || !strings.Contains(got[0], "session=") ||
			!strings.Contains(got[0], "the summary service is down") {
			t.Errorf("hook %v: log %q, want one Warn line with the session and the cause", hook, got)
		}
		if hook && told != 1 {
			t.Errorf("Failed ran %d times, want 1", told)
		}
	}
}

type failingSummarizer struct{}

func (failingSummarizer) Summarize(context.Context, thread.SummaryInput) (thread.Summary, error) {
	return thread.Summary{}, errors.New("the summary service is down")
}
