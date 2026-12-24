package thread_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// The fixtures read here were written by weft at bd47cd25 (the build
// before the 0.27 metadata limits, compaction rewording and manual
// reason), each by a test of that build exporting one session of the
// definition "era" (on a memory or SQLite Storage):
//
//   - compaction-era-hook-manual.jsonl: three turns, then a manual
//     compaction (Worker.Compact) whose BeforeCompact hook returned
//     Replace: recorded with reason hook (0.27 records it manual).
//   - compaction-era-threshold.jsonl: three turns under a TriggerFunc
//     that always fires and a summarizer: two compactions, threshold.
//   - compaction-era-trim.jsonl: two large tool results under
//     ContextWindow(4000), ClearOldToolResults(1): a trim record.
//   - compaction-era-overflow.jsonl: the fourth model call overflowed;
//     the compaction it ran (overflow) and the answered re-run.
//   - compaction-era-overflow-failed.jsonl: the third call overflowed and
//     its compaction failed in a BeforeCompact hook returning "nope": the
//     turn's stored error names the hook the old way ("BeforeCompact:
//     nope"; 0.27 writes "the before hook: nope").
//   - cancel-mid-call-era.jsonl: the process died while the turn's
//     model call was in flight (the Storage closed), and a Cancel
//     applied by the next wake: a turn canceled after its call started,
//     with no answer.
//   - unknown-call-era.jsonl: the process died while a tool that is not
//     idempotent ran; the next wake ended the call unknown and the model
//     answered.
//   - metadata-over-limit-era.jsonl: SetInfo with a 200-byte key and a
//     2000-byte value (0.27 refuses both) beside "ok": "fine".

// importEra imports the fixture name into a fresh Storage.
func importEra(t *testing.T, name string) (*thread.Storage, *thread.Session) {
	t.Helper()
	st := fixtureStorage()
	return st, st.Session(importFixture(t, context.Background(), st, "testdata/"+name))
}

// The compaction reasons an older build wrote (threshold, trim,
// overflow, and hook for a manual compaction a hook replaced) read as
// the same Reason, and the model is shown what each left.
func TestOlderCompactionReasonsRead(t *testing.T) {
	for _, c := range []struct {
		file    string
		reasons []thread.Reason
		first   string // the first text the model is shown now
	}{
		{"compaction-era-threshold.jsonl", []thread.Reason{thread.ReasonThreshold, thread.ReasonThreshold}, "summary 2"},
		{"compaction-era-trim.jsonl", []thread.Reason{thread.ReasonTrim}, "one"},
		{"compaction-era-overflow.jsonl", []thread.Reason{thread.ReasonOverflow}, "summary of it all"},
		{"compaction-era-hook-manual.jsonl", []thread.Reason{thread.ReasonHook}, "by hand"},
	} {
		t.Run(c.file, func(t *testing.T) {
			_, s := importEra(t, c.file)
			var reasons []thread.Reason
			for _, p := range compactions(t, s) {
				reasons = append(reasons, p.Reason)
			}
			if !slices.Equal(reasons, c.reasons) {
				t.Fatalf("reasons %v, want %v", reasons, c.reasons)
			}
			if texts := contextTexts(s); len(texts) == 0 || !strings.Contains(texts[0], c.first) {
				t.Fatalf("the model is shown %q first, want %q", texts, c.first)
			}
		})
	}
	_, s := importEra(t, "compaction-era-trim.jsonl")
	if cs := compactions(t, s); len(cs[0].Stubs) != 1 {
		t.Fatalf("the trim record holds %d stubs, want 1", len(cs[0].Stubs))
	}
}

// A manual compaction a hook replaced, which 0.26 and the 0.27 builds
// before the reason change recorded as hook, keeps counting toward
// MaxPerSession and MinTurnsBetween: the bounds read the reason on the
// record, and only manual is exempt. (A 0.27 build records such a
// compaction manual: TestManualReplacedCompactionIsManual.)
func TestOlderHookReasonManualCompactionCounts(t *testing.T) {
	for _, c := range []struct {
		name string
		cfg  thread.CompactionConfig
		want []thread.Reason
	}{
		{"no bound", thread.CompactionConfig{}, []thread.Reason{thread.ReasonHook, thread.ReasonThreshold}},
		{"MaxPerSession", thread.CompactionConfig{MaxPerSession: 1}, []thread.Reason{thread.ReasonHook}},
		{"MinTurnsBetween", thread.CompactionConfig{MinTurnsBetween: 10}, []thread.Reason{thread.ReasonHook}},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			st, s := importEra(t, "compaction-era-hook-manual.jsonl")
			cfg := c.cfg
			cfg.Window, cfg.KeepRecent, cfg.Summarizer = 100_000, 1, &sumRec{}
			cfg.Trigger = func(in thread.TriggerInput) bool { return in.LastInput > 0 }
			w := mustWorker(t, st, mustDefineAs(t, "era", core.New(wefttest.Script(says(3)...), core.Name("era")), thread.Compaction(cfg)))
			for _, q := range []string{"q4", "q5"} {
				if _, err := s.Send(ctx, core.User(q)); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Wake(ctx, s.Key()); err != nil {
					t.Fatal(err)
				}
			}
			var reasons []thread.Reason
			for _, p := range compactions(t, s) {
				reasons = append(reasons, p.Reason)
			}
			if !slices.Equal(reasons, c.want) {
				t.Fatalf("reasons %v, want %v (the old hook record counts)", reasons, c.want)
			}
		})
	}
}

// lastTurn is the id of the last turn the session's records start.
func lastTurn(t *testing.T, s *thread.Session) string {
	t.Helper()
	var id string
	for e, err := range s.Entries(context.Background()) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseStart {
			id = e.Turn
		}
	}
	return id
}

// A stored compaction error in the older wording reads as stored: the
// failed turn's error keeps its text.
func TestOlderOverflowErrorTextReads(t *testing.T) {
	_, s := importEra(t, "compaction-era-overflow-failed.jsonl")
	turn := s.Turn(lastTurn(t, s))
	res, err := turn.Wait(context.Background())
	if res.State != thread.TurnFailed || err == nil || !strings.Contains(err.Error(), "BeforeCompact: nope") {
		t.Fatalf("Wait = %v, %v; want failed with the stored text", res.State, err)
	}
}

// A turn canceled while its model call was in flight (Turn.Called, no
// answer) reads canceled, not dropped and not "not run".
func TestOlderCanceledMidCallReads(t *testing.T) {
	_, s := importEra(t, "cancel-mid-call-era.jsonl")
	res, err := s.Turn(lastTurn(t, s)).Wait(context.Background())
	if res.State != thread.TurnCanceled || !errors.Is(err, thread.ErrCanceled) || errors.Is(err, thread.ErrNotRun) {
		t.Fatalf("Wait = %v, %v; want canceled after its call started", res.State, err)
	}
}

// A call an older build ended unknown after a crash reads as stored: the
// model was shown OUTCOME_UNKNOWN and answered.
func TestOlderUnknownCallReads(t *testing.T) {
	_, s := importEra(t, "unknown-call-era.jsonl")
	if st := stateNow(s.Turn(lastTurn(t, s))); st != thread.TurnAnswered {
		t.Fatalf("turn %v, want answered", st)
	}
	var result string
	for _, m := range messagesOf(s) {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				result = r.Content
			}
		}
	}
	if !strings.HasPrefix(result, "OUTCOME_UNKNOWN: ") {
		t.Fatalf("the call's result %q, want OUTCOME_UNKNOWN", result)
	}
}

// Metadata an older build stored past today's limits (a key over 128
// bytes, a value over 1024) reads whole (SessionInfo.Metadata), and a
// run of the session drops those entries from its run metadata, as core
// drops any entry over its limits (weft.metadata.dropped); the rest
// rides the run.
func TestOlderOverLimitMetadataReads(t *testing.T) {
	ctx := context.Background()
	st, s := importEra(t, "metadata-over-limit-era.jsonl")
	info, err := s.Info(ctx)
	if err != nil {
		t.Fatal(err)
	}
	long := strings.Repeat("k", 200)
	if len(info.Metadata) != 3 || info.Metadata["ok"] != "fine" || info.Metadata[long] != "v" || len(info.Metadata["big"]) != 2000 {
		t.Fatalf("metadata %d keys, want the three stored", len(info.Metadata))
	}
	var mu sync.Mutex
	var seen map[string]string
	look := core.Tool("look", "Looks.", func(ctx context.Context, _ struct{}) (string, error) {
		mu.Lock()
		seen = core.MetadataFromContext(ctx)
		mu.Unlock()
		return "seen", nil
	}, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "look", Args: `{}`}), wefttest.Say("ok"))
	w := mustWorker(t, st, mustDefineAs(t, "era", core.New(model, look, core.Name("era"))))
	if _, err := s.Send(ctx, core.User("look")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	mu.Lock()
	defer mu.Unlock()
	if seen["ok"] != "fine" || seen[long] != "" || seen["big"] != "" {
		t.Fatalf("run metadata %d keys (ok=%q): want ok alone of the stored ones", len(seen), seen["ok"])
	}
}

// created-by-actor.jsonl and created-by-subagent-child.jsonl were written
// by this build (0.27): a session started with Actor("user-7"), and the
// child its subagent call "research" created. The header's created_by
// holds the named actor, and for a subagent call's child always
// "weft:<parent id>"; a session created with no actor named holds none
// (every other fixture here).
func TestCreatedByHeaderForms(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct{ file, want string }{
		{"created-by-actor.jsonl", "user-7"},
		{"created-by-subagent-child.jsonl", "weft:created-by-actor"},
		{"cancel-mid-call-era.jsonl", ""},
	} {
		_, s := importEra(t, c.file)
		info, err := s.Info(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if info.CreatedBy != c.want {
			t.Errorf("%s: CreatedBy %q, want %q", c.file, info.CreatedBy, c.want)
		}
	}
}
