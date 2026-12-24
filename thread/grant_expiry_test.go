package thread_test

import (
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// A grant's Expiry counts on the Storage's clock from the grant's
// record: a call before it is decided by the grant, a call at or past it
// parks for a person. Grants keeps listing the grant, its uses as
// counted, not revoked; a revoke after the expiry is still taken.
func TestGrantExpiresOnTheStoreClock(t *testing.T) {
	ctx := context.Background()
	clk := threadtest.NewClock(time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC))
	call := wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"ls"}`})
	agent, ran := runAgent(call, wefttest.Say("one"), call)
	s := mustCreateManual(t, ctx, thread.Memory(thread.WithClock(clk)), agent)
	id, err := s.Grant(ctx, thread.Grant{Tool: "run", Expiry: time.Hour}, thread.IdempotencyKey("an-hour"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("first")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if n := len(ran.snapshot()); n != 1 || len(mustPending(t, s)) != 0 {
		t.Fatalf("before the expiry: ran %d, open approvals %v; want the grant to decide", n, mustPending(t, s))
	}
	clk.Advance(time.Hour)
	if _, err := s.Send(ctx, core.User("second")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if n := len(ran.snapshot()); n != 1 || len(mustPending(t, s)) != 1 {
		t.Fatalf("at the expiry: ran %d, open approvals %v; want the call parked", n, mustPending(t, s))
	}
	g := mustGrants(t, s)[id]
	if g.ID != id || g.Uses != 1 || g.Revoked || g.Grant.Expiry != time.Hour {
		t.Fatalf("expired grant listed as %+v, want one use, not revoked, Expiry 1h", g)
	}
	if err := s.Revoke(ctx, id); err != nil {
		t.Fatalf("Revoke after the expiry: %v", err)
	}
	wakeOK(t, s)
	if g := mustGrants(t, s)[id]; !g.Revoked {
		t.Fatalf("grant %+v, want revoked", g)
	}
}
