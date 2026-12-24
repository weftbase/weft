package thread_test

import (
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// A follow-up a build before this one applied has the id it minted
// then ("t:" and the steer row's dedupe digest): FollowUp finds it on
// the turn it can follow (one that ended, not canceled, before it
// started), and not on another. The export was written by weft at
// 74e66613: turn t:301e…, steered under "st-1" as it ended, and the
// follow-up t:66f1… it started.
func TestFollowUpFindsAnOlderBuildsFollowUp(t *testing.T) {
	ctx := t.Context()
	clock := threadtest.NewClock(time.Date(2026, 12, 16, 1, 43, 6, 0, time.UTC))
	st := over(t, memstore.New(clock.Now), thread.WithClock(clock))
	s := st.Session(importFixture(t, ctx, st, "testdata/steer-follow-up-era.jsonl"))
	const steered, legacy = "t:301e3e90027bd011bdb82cd3d048e2dc", "t:66f12d5e50b583608f2b68fb432c6666"
	f, err := s.Turn(steered).FollowUp(ctx, thread.IdempotencyKey("st-1"))
	if err != nil {
		t.Fatalf("FollowUp = %v", err)
	}
	if f.ID() != legacy {
		t.Fatalf("FollowUp = %s, want the older build's %s", f.ID(), legacy)
	}
	if res, err := f.Wait(ctx); err != nil || res.Run.Text() != "raced" {
		t.Fatalf("the follow-up's Wait = %+v, %v", res, err)
	}
	// The follow-up itself did not end before it started: not its steer.
	if _, err := s.Turn(legacy).FollowUp(ctx, thread.IdempotencyKey("st-1")); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("FollowUp of the follow-up = %v, want ErrNotFound", err)
	}
	if _, err := s.Turn(steered).FollowUp(ctx, thread.IdempotencyKey("st-2")); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("FollowUp under another key = %v, want ErrNotFound", err)
	}
}
