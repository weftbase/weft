package anthropic

import (
	"testing"

	"github.com/weftbase/weft/core"
)

// A message that filled the model's context window was cut like one
// that hit max_tokens: none of its calls runs, and cut text says so.
func TestContextWindowExceededIsATruncatedAnswer(t *testing.T) {
	ran, _, res, err := saveRun(t, sseToolCall(`{"n":1}`)+sseStop("model_context_window_exceeded"))
	if err != nil {
		t.Fatal(err)
	}
	if ran != 0 {
		t.Errorf("a call of a cut message ran %d time(s)", ran)
	}
	if s := res.Steps[0]; s.StopReason != core.StopMaxTokens || s.RawStopReason != "model_context_window_exceeded" {
		t.Errorf("step stop = %q raw %q", s.StopReason, s.RawStopReason)
	}
	_, _, res, err = saveRun(t, sseText+sseStop("model_context_window_exceeded"))
	if err != nil || res.StopReason != core.StopMaxTokens {
		t.Errorf("cut text reads as %q (%v), want %q", res.StopReason, err, core.StopMaxTokens)
	}
}

// A refused message was stopped part-way by a classifier, and one whose
// output never matched its schema is to be discarded: neither one's
// calls run, and the run ends on it with the vendor's word on Raw.
func TestAbandonedMessageRunsNoCalls(t *testing.T) {
	for _, reason := range []string{"refusal", "schema_enforcement_failed"} {
		ran, bodies, res, err := saveRun(t, sseToolCall(`{"n":1}`)+sseStop(reason))
		if err != nil {
			t.Fatal(err)
		}
		if ran != 0 || len(bodies) != 1 {
			t.Errorf("%s: the call ran %d time(s) over %d request(s), want 0 and 1", reason, ran, len(bodies))
		}
		if res.StopReason != core.StopEndTurn || res.Steps[0].RawStopReason != reason {
			t.Errorf("%s: stop = %q raw %q", reason, res.StopReason, res.Steps[0].RawStopReason)
		}
	}
}
