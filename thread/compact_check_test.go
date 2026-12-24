package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Compaction knobs that leave no room for each other — the
// defaults under a small Window among them — are refused at
// Define with ErrCompactConfig, the base configuration and
// every ModelWindows / ModelReserves model alike, instead of failing
// every wake while the turn waits forever.
func TestCompactConfigRefusedUpFront(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent := func() *core.Agent { return core.New(wefttest.Script(wefttest.Say("hello")), core.Name("a")) }
	m := core.ModelInfo{Provider: "wefttest", Name: "small"}
	bad := []struct {
		name string
		opts []any
	}{
		{"Window alone, defaults", []any{thread.Compaction(thread.CompactionConfig{Window: 32_000})}},
		{"Reserve above the window", []any{thread.Compaction(thread.CompactionConfig{Window: 1000, Reserve: 5000})}},
		{"a ModelWindows model", []any{thread.Compaction(thread.CompactionConfig{ModelWindows: map[core.ModelInfo]int64{m: 32_000}})}},
		{"a ModelReserves model", []any{thread.Compaction(thread.CompactionConfig{Window: 100_000, ModelReserves: map[core.ModelInfo]int64{m: 90_000}})}},
	}
	for _, c := range bad {
		if _, err := startNew(ctx, st, agent(), c.opts...); !errors.Is(err, thread.ErrCompactConfig) {
			t.Errorf("a new session, %s: %v, want ErrCompactConfig", c.name, err)
		}
	}
	s := mustCreate(t, ctx, st, agent(), thread.Compaction(thread.CompactionConfig{Window: 32_000, KeepRecent: 8_000}))
	talk(t, s, "hi") // a window that fits its knobs runs
	for _, c := range bad {
		if _, err := attach(ctx, st, s.Key().ID, agent(), c.opts...); !errors.Is(err, thread.ErrCompactConfig) {
			t.Errorf("a stored session, %s: %v, want ErrCompactConfig", c.name, err)
		}
	}
}

// Every CompactionConfig field's invalid values, in one table: Define
// refuses each with an error matching ErrCompactConfig and ErrBadInput
// that names the field (and, for a number, the range it accepts). A
// numeric field at zero is its default. The fields with no invalid value
// (Trigger, Estimator, NoReRunOnOverflow, SummaryModel alone,
// SummaryPrompt, SummaryInstructions, a Trimmer
// other than a negative ClearOldToolResults, Before, After, Failed,
// CheckSummary) are accepted set, in the last row.
func TestCompactionConfigRefusals(t *testing.T) {
	m := core.ModelInfo{Provider: "p", Name: "m"}
	small := wefttest.Script()
	for _, c := range []struct {
		field string // in the error
		cfg   thread.CompactionConfig
	}{
		{"Window: -1: out of range", thread.CompactionConfig{Window: -1}},
		{"Reserve: -1: out of range", thread.CompactionConfig{Reserve: -1}},
		{"KeepRecent: -1: out of range", thread.CompactionConfig{KeepRecent: -1}},
		{"MinTurnsBetween: -1: out of range", thread.CompactionConfig{MinTurnsBetween: -1}},
		{"MaxPerSession: -1: out of range", thread.CompactionConfig{MaxPerSession: -1}},
		{"SummaryMaxTokens: -1: out of range", thread.CompactionConfig{SummaryMaxTokens: -1}},
		{"ModelWindows[p/m]: -1: out of range", thread.CompactionConfig{ModelWindows: map[core.ModelInfo]int64{m: -1}}},
		{"ModelReserves[p/m]: -1: out of range", thread.CompactionConfig{ModelReserves: map[core.ModelInfo]int64{m: -1}}},
		{"Trimmer: ClearOldToolResults(-1): out of range", thread.CompactionConfig{Trimmer: thread.ClearOldToolResults(-1)}},
		{"Summarizer: it replaces the summary model", thread.CompactionConfig{Summarizer: &sumRec{}, SummaryModel: small}},
		{"Compaction: Reserve: 5000 must be below the context window 1000", thread.CompactionConfig{Window: 1000, Reserve: 5000}},
		{"Compaction: KeepRecent: 20000 must be below the context window − Reserve (15616)", thread.CompactionConfig{Window: 32_000}},
		{"Compaction: ModelWindows[p/m]: KeepRecent 20000 must be below the context window − Reserve (15616)", thread.CompactionConfig{ModelWindows: map[core.ModelInfo]int64{m: 32_000}}},
		{"Compaction: ModelReserves[p/m]: Reserve 100000 must be below the context window 100000", thread.CompactionConfig{Window: 100_000, ModelReserves: map[core.ModelInfo]int64{m: 100_000}}},
	} {
		_, err := thread.Define("support", core.New(wefttest.Script()), thread.Compaction(c.cfg))
		if !errors.Is(err, thread.ErrCompactConfig) || !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), c.field) {
			t.Errorf("Define with %+v = %v; want ErrCompactConfig naming %q", c.cfg, err, c.field)
		}
	}
	for _, cfg := range []thread.CompactionConfig{
		{},
		{Window: 0, Reserve: 0, KeepRecent: 0, MinTurnsBetween: 0, MaxPerSession: 0, SummaryMaxTokens: 0,
			ModelWindows: map[core.ModelInfo]int64{m: 0}, ModelReserves: map[core.ModelInfo]int64{m: 0}, Trimmer: thread.ClearOldToolResults(0)},
		{Window: 100_000, Reserve: 1, KeepRecent: 1, MinTurnsBetween: 1, MaxPerSession: 1, SummaryMaxTokens: 1,
			Trigger: func(thread.TriggerInput) bool { return false }, Estimator: estimatorFunc(func([]core.Message) int64 { return 0 }),
			NoReRunOnOverflow: true, SummaryModel: small, SummaryPrompt: "p", SummaryInstructions: "i",
			Trimmer: thread.ClearOldToolResults(2),
			Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
				return thread.KeepPlan(), nil
			},
			After: func(context.Context, thread.CompactionPlan) {}, Failed: func(context.Context, thread.Reason, error) {},
			CheckSummary: func(thread.Summary) error { return nil }},
		{Summarizer: &sumRec{}, SummaryPrompt: "p"},
	} {
		if _, err := thread.Define("support", core.New(wefttest.Script()), thread.Compaction(cfg)); err != nil {
			t.Errorf("Define with %+v = %v; want it accepted", cfg, err)
		}
	}
}
