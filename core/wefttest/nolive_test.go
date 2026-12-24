package wefttest_test

import (
	"context"
	"os"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// NoLiveModels turns the kill switch on for the test and restores the
// environment after it; the package's own models keep answering.
func TestNoLiveModels(t *testing.T) {
	before, had := os.LookupEnv("WEFT_MODEL_REQUESTS")
	t.Run("inside", func(t *testing.T) {
		wefttest.NoLiveModels(t)
		if got := os.Getenv("WEFT_MODEL_REQUESTS"); got != "deny" {
			t.Fatalf("WEFT_MODEL_REQUESTS = %q under NoLiveModels, want deny (the switch adapters read)", got)
		}
		res, err := core.New(wefttest.Script(wefttest.Say("offline"))).Generate(context.Background(), core.Prompt("x"))
		if err != nil || res.Text() != "offline" {
			t.Fatalf("a scripted model under NoLiveModels: res=%v err=%v, want it to answer", res, err)
		}
	})
	after, hasAfter := os.LookupEnv("WEFT_MODEL_REQUESTS")
	if after != before || hasAfter != had {
		t.Errorf("WEFT_MODEL_REQUESTS after the test = %q (set %v), want it restored to %q (set %v)", after, hasAfter, before, had)
	}
}
