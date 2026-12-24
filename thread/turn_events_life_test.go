package thread_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// Events follows one life of the session: a session deleted and imported
// again from an older export (same Gen, another life) by another process
// ends the iterator with ErrNotFound, and nothing of the new life is
// yielded, even though the new life ends the turn.
func TestTurnEventsFollowOneLife(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	clk := newFakeClock()
	stA := over(t, js, thread.WithClock(clk), thread.CacheIdleTTL(time.Hour))
	agent, _ := refundAgent(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"1"}`}),
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c2", Args: `{"order_id":"2"}`}),
		wefttest.Say("done"),
	)
	a := mustCreateManual(t, ctx, stA, agent)
	turn, err := a.Send(ctx, core.User("refund both"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, a)
	if st := stateOf(t, ctx, turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("the turn is %v, want parked on c1", st)
	}
	var export bytes.Buffer
	key := thread.SessionKey{ID: a.Key().ID}
	if err := stA.Session(key).Export(ctx, &export); err != nil {
		t.Fatal(err)
	}

	got, done := follow(turn.Events(ctx))
	decide(t, ctx, a, approveCall("c1"))
	wakeOK(t, a)
	if st := stateOf(t, ctx, turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("the turn is %v, want parked on c2", st)
	}
	lifeOne := len(recorded(t, reopenManual(t, ctx, over(t, js), a), turn.ID()))
	have := pump(t, got, nil, lifeOne, nil)

	// Another process replaces the session with the older export and
	// ends the turn there: c1 denied, the model answers.
	stB := over(t, js)
	if err := stB.Session(key).Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := stB.Import(ctx, bytes.NewReader(export.Bytes())); err != nil {
		t.Fatal(err)
	}
	other, _ := refundAgent(wefttest.Say("denied, done"))
	b := mustOpenManual(t, ctx, stB, a.Key().ID, other)
	decide(t, ctx, b, denyCall("c1", "no"))
	wakeOK(t, b)
	if st := stateOf(t, ctx, b.Turn(turn.ID())); !st.Final() {
		t.Fatalf("the turn of the new life is %v, want ended", st)
	}

	var end error
	start := time.Now()
	for waiting := true; waiting; {
		select {
		case ev := <-got:
			have = append(have, ev)
		case end = <-done:
			waiting = false
		default:
			clk.Advance(time.Second) // the shared poll finds the other process's writes
			if time.Since(start) > guard {
				t.Fatal("Events did not end after the session changed life")
			}
		}
	}
	for len(got) > 0 {
		have = append(have, <-got)
	}
	if len(have) != lifeOne {
		t.Fatalf("Events yielded %d events, %d of another life: %v", len(have), len(have)-lifeOne, eventKinds(have[lifeOne:]))
	}
	if !errors.Is(end, thread.ErrNotFound) {
		t.Fatalf("Events across a change of life ended with %v, want ErrNotFound", end)
	}
}

// Events reads a turn's records from the turn's first one: replaying the
// last turn of a long session (an SSE reconnect) costs what it costs on
// a short one, nothing per earlier record.
func TestTurnEventsReadOnlyTheTurn(t *testing.T) {
	countsCost(t)
	ctx := context.Background()
	cost := func(turns int) float64 {
		says := make([]wefttest.Step, turns)
		for i := range says {
			says[i] = wefttest.Say("ok")
		}
		s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(says...), core.Name("test-agent")))
		var last *thread.Turn
		for range turns {
			turn, err := s.Send(ctx, core.User("go"))
			if err != nil {
				t.Fatal(err)
			}
			wakeOK(t, s)
			last = turn
		}
		return testing.AllocsPerRun(20, func() {
			if n, err := drain(last.Events(ctx)); err != nil || n == 0 {
				t.Fatalf("Events = %d events, %v", n, err)
			}
		})
	}
	short, long := cost(2), cost(200)
	t.Logf("Events of the last turn: %.0f allocations after 1 turn, %.0f after 199", short, long)
	if long > short+20 {
		t.Fatalf("Events of the last turn allocates %.0f times after 199 turns, %.0f after 1: it reads the earlier turns' records", long, short)
	}
}
