package threadtest_test

import (
	"context"
	"testing"
	"time"

	weft "github.com/weftbase/weft"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
	"github.com/weftbase/weft/wefttest"
)

// A test of an approval that expires: the Worker runs for the test, the
// test moves the clock past the expiry, and WaitIdle returns once the
// Worker has expired the request and the turn has gone on. No sleep, no
// wall-clock wait. The function below is the test file's; this package's
// own tests run the same scenario.
func ExampleWaitIdle() {
	_ = func(t *testing.T) { // func TestDeployExpires(t *testing.T)
		ctx := t.Context()
		deploy := weft.Tool("deploy", "Deploy the service.", func(_ context.Context, in struct {
			Env string `json:"env"`
		}) (string, error) {
			return "deployed to " + in.Env, nil
		}, weft.RequireApproval())
		model := wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "deploy", Args: `{"env":"prod"}`}),
			wefttest.Say("The deploy was not approved in time."),
		)
		def, err := thread.Define("deployer", weft.New(model, deploy, weft.Name("deployer")), thread.ApprovalExpiry(24*time.Hour))
		if err != nil {
			t.Fatal(err)
		}
		clock := threadtest.NewClock(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC))
		store := thread.Memory(thread.WithClock(clock))
		t.Cleanup(func() { _ = store.Close() }) // registered first, so it runs after the Run ended
		w, err := thread.NewWorker(store, def)
		if err != nil {
			t.Fatal(err)
		}
		threadtest.RunWorker(t, w)

		s := store.Session(thread.SessionKey{ID: "t1"})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, weft.User("deploy to prod"))
		if err != nil {
			t.Fatal(err)
		}
		if res, _ := turn.Wait(ctx); res.State != thread.TurnAwaitingApproval {
			t.Fatalf("state %v, want awaiting approval", res.State)
		}

		clock.Advance(25 * time.Hour) // past the expiry
		threadtest.WaitIdle(t, w)     // the Worker expired the request; the turn went on
		if st, _ := turn.State(ctx); st != thread.TurnAnswered {
			t.Fatalf("state %v, want answered", st)
		}
	}
}

// A timer a wake arms while it runs, here the definition's model
// timeout (thread.ModelTimeout):
// WaitArmed waits until the wake has armed it, so the Advance that
// follows cannot pass it first. The Storage's LeaseTTL is longer than
// the Advance (thread.LeaseTTL), so the wake keeps its lease.
func ExampleClock_WaitArmed() {
	_ = func(t *testing.T, w *thread.Worker, clock *threadtest.Clock, s *thread.Session) {
		// The definition w serves was built with thread.ModelTimeout(time.Minute),
		// the Storage with thread.LeaseTTL(5 * time.Minute).
		const timeout = time.Minute
		threadtest.RunWorker(t, w)
		turn, err := s.Send(t.Context(), weft.User("hello")) // the model never answers
		if err != nil {
			t.Fatal(err)
		}
		if err := clock.WaitArmed(t.Context(), clock.Now().Add(timeout)); err != nil {
			t.Fatal(err)
		}
		clock.Advance(timeout)
		threadtest.WaitIdle(t, w)
		if st, _ := turn.State(t.Context()); st != thread.TurnFailed {
			t.Fatalf("state %v, want failed by the model timeout", st)
		}
	}
}
