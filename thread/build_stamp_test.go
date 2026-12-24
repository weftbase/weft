package thread_test

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/version"
)

// J13: every turn start stamps the build that ran it, weft's
// version.Version, so an adopt across a weft upgrade reads cause deploy.
func TestTurnStartStampsBuild(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("hello")), core.Name("a")))
	talk(t, s, "hi")
	var starts int
	for _, e := range records(t, s) {
		if e.Kind != journal.KindTurn || e.Phase != journal.PhaseStart {
			continue
		}
		starts++
		var h journal.TurnStartHead
		if err := json.Unmarshal(e.Head, &h); err != nil {
			t.Fatal(err)
		}
		if h.Build != version.Version {
			t.Fatalf("turn start build %q, want %q", h.Build, version.Version)
		}
	}
	if starts != 1 {
		t.Fatalf("%d turn starts, want 1", starts)
	}
}
