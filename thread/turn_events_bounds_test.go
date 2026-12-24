package thread_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// runIDOf is the RunID an event names, "" for a RunStart (its ID).
func runIDOf(ev core.Event) string {
	switch e := ev.(type) {
	case core.RunStart:
		return e.ID
	case core.StepStart:
		return e.RunID
	case core.TextDelta:
		return e.RunID
	case core.StepFinish:
		return e.RunID
	case core.ToolStart:
		return e.RunID
	case core.ToolFinish:
		return e.RunID
	case core.ToolApprovalRequested:
		return e.RunID
	case core.ToolApprovalDecided:
		return e.RunID
	case core.Steered:
		return e.RunID
	case core.Nested:
		return e.RunID
	case core.RunFinish:
		return e.RunID
	}
	return ""
}

// checkOwnRun fails unless every event of evs belongs to turn id's run.
func checkOwnRun(t *testing.T, id string, evs []thread.TurnEvent) {
	t.Helper()
	for _, ev := range evs {
		if got := runIDOf(ev.Event); got != id {
			t.Fatalf("turn %s yields %T of run %q", id, ev.Event, got)
		}
	}
}

// A turn's events are its own: not the next turn's, not the previous
// turn's, not those of its subagent's turn in the child session (only the
// subagent's RunFinish, nested).
func TestTurnEventsStayInTheirTurn(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
	var turns []*thread.Turn
	for _, text := range []string{"first", "second"} {
		turn, err := s.Send(ctx, core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		driveTo(t, ctx, s, turn, thread.TurnAnswered, func() {})
		turns = append(turns, turn)
	}
	want := []string{"RunStart", "StepStart", "TextDelta", "StepFinish", "RunFinish"}
	for i, turn := range turns {
		evs := events(t, turn.Events(ctx))
		if got := eventKinds(evs); !reflect.DeepEqual(got, want) {
			t.Fatalf("turn %d yields %v, want %v", i+1, got, want)
		}
		checkOwnRun(t, turn.ID(), evs)
		if text := evs[2].Event.(core.TextDelta).Text; text != []string{"one", "two"}[i] {
			t.Fatalf("turn %d's text is %q", i+1, text)
		}
	}

	a := mustCreateManual(t, ctx, thread.Memory(), eventsAgent(), eventsLeaf())
	turn := runScenario(t, ctx, a, noStep)
	evs := events(t, turn.Events(ctx))
	checkOwnRun(t, turn.ID(), evs)
	if got := eventKinds(evs); !reflect.DeepEqual(got, wantKinds) {
		t.Fatalf("a turn with a subagent yields %v, want %v", got, wantKinds)
	}
}

// subagentAgent calls its subagent leaf (leafOf) once, then answers.
func subagentAgent() *core.Agent {
	return core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "c1", Args: `{"prompt":"q"}`}),
		wefttest.Say("done"),
	), core.Name("test-agent"))
}

// leafOf is the subagent "leaf" whose definition runs child.
func leafOf(t *testing.T, child *core.Agent) thread.DefineOption {
	return thread.Subagent("leaf", "Ask the leaf.", mustDefineAs(t, "leaf", child), thread.ToolPolicy(core.NoApproval()))
}

// A sync subagent's turn that ended, answered, failed or canceled, yields
// its RunFinish, nested, before the call's ToolFinish.
func TestTurnEventsNestSubagentsThatEnded(t *testing.T) {
	ctx := context.Background()
	cases := []struct {
		name    string
		child   *core.Agent
		cancel  bool
		content string
	}{
		{"answered", core.New(wefttest.Script(wefttest.Say("leaf answer")), core.Name("leaf")), false, "leaf answer"},
		{"failed", core.New(wefttest.Script(wefttest.Fail(errors.New("model down"))), core.Name("leaf")), false, core.CodeSubagentFailed},
		{"canceled", core.New(wefttest.Script(wefttest.Say("never")), core.Name("leaf")), true, "SUBAGENT_CANCELED"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			s := mustCreateManual(t, ctx, thread.Memory(), subagentAgent(), leafOf(t, c.child))
			turn, err := s.Send(ctx, core.User("go"))
			if err != nil {
				t.Fatal(err)
			}
			if c.cancel {
				wakeOK(t, s) // the parent creates the child; nothing wakes it
				kids := childrenOf(t, ctx, s)
				if len(kids) != 1 {
					t.Fatalf("Children = %v", kids)
				}
				child, err := openChild(ctx, s, kids[0])
				if err != nil {
					t.Fatal(err)
				}
				q := queueOf(t, child)
				if len(q) != 1 {
					t.Fatalf("the child's queue = %+v, want its one turn", q)
				}
				if err := child.Turn(q[0].Turn).Cancel(ctx); err != nil {
					t.Fatal(err)
				}
			}
			driveTo(t, ctx, s, turn, thread.TurnAnswered, func() {})
			evs := events(t, turn.Events(ctx))
			k := eventKinds(evs)
			want := []string{"RunStart", "StepStart", "StepFinish", "ToolStart", "nested:RunFinish", "ToolFinish", "StepStart", "TextDelta", "StepFinish", "RunFinish"}
			if !reflect.DeepEqual(k, want) {
				t.Fatalf("events = %v, want %v", k, want)
			}
			n := evs[4].Event.(core.Nested)
			rf := n.Event.(core.RunFinish)
			if n.CallID != "c1" || rf.RunID == "" || rf.Steps != 0 || rf.Usage != (core.Usage{}) {
				t.Errorf("nested = %+v, want the subagent's RunFinish with its run id only", n)
			}
			if f := evs[5].Event.(core.ToolFinish); !strings.Contains(f.Content, c.content) {
				t.Errorf("ToolFinish = %+v, want content with %q", f, c.content)
			}
		})
	}
}

// A turn dropped from the queue (canceled before it started) yields no
// event and ends without error.
func TestTurnEventsOfADroppedTurn(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("never")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("held"))
	if err != nil {
		t.Fatal(err)
	}
	if err := turn.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	driveTo(t, ctx, s, turn, thread.TurnDropped, func() {})
	if n, err := drain(turn.Events(ctx)); n != 0 || err != nil {
		t.Fatalf("Events of a dropped turn = %d events, %v; want none and no error", n, err)
	}
}

// After takes the Seq of an event of this turn: a Seq whose record lies
// outside the turn's records (another turn's, past the journal's head)
// is ErrBadInput; 0 reads from the start, and a Seq inside the turn that
// names no event resumes after it.
func TestTurnEventsAfterChecked(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), core.Name("test-agent")))
	var turns []*thread.Turn
	for _, text := range []string{"first", "second"} {
		turn, err := s.Send(ctx, core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		driveTo(t, ctx, s, turn, thread.TurnAnswered, func() {})
		turns = append(turns, turn)
	}
	first, second := events(t, turns[0].Events(ctx)), events(t, turns[1].Events(ctx))
	last := second[len(second)-1].Seq
	for name, c := range map[string]struct {
		turn  *thread.Turn
		after uint64
	}{
		"a later turn's Seq":   {turns[0], second[0].Seq},
		"an earlier turn's":    {turns[1], first[len(first)-1].Seq},
		"past the head":        {turns[1], last + 1<<20},
		"past the head, ended": {turns[0], (last>>20 + 5) << 20},
	} {
		n, err := drain(c.turn.Events(ctx, thread.After(c.after)))
		if n != 0 || !errors.Is(err, thread.ErrBadInput) {
			t.Errorf("%s: After(%d) = %d events, %v; want ErrBadInput", name, c.after, n, err)
		}
		if err != nil && strings.Count(err.Error(), "thread:") != 1 {
			t.Errorf("%s: %q has more than one prefix", name, err)
		}
	}
	if got := events(t, turns[0].Events(ctx, thread.After(0))); !reflect.DeepEqual(got, first) {
		t.Errorf("After(0) = %v, want every event", eventKinds(got))
	}
	if got := events(t, turns[0].Events(ctx, thread.After(first[0].Seq+1))); !reflect.DeepEqual(got, first[1:]) {
		t.Errorf("After a Seq naming no event = %v, want the events after it", eventKinds(got))
	}

	queued, err := s.Send(ctx, core.User("third"))
	if err != nil {
		t.Fatal(err)
	}
	if n, err := drain(queued.Events(ctx, thread.After(last))); n != 0 || !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("a queued turn After an earlier turn's Seq = %d events, %v; want ErrBadInput", n, err)
	}
}

// countingInbox is a store that counts its Inbox reads.
type countingInbox struct {
	journal.Store
	n atomic.Int64
}

func (c *countingInbox) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.n.Add(1)
	return c.Store.Inbox(ctx, k, limit)
}

// Events reads the inbox only while the records do not hold the turn
// (queued, or consumed into no turn of its own): a turn the records hold
// costs no inbox read.
func TestTurnEventsReadNoInboxForARecordedTurn(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	ci := &countingInbox{Store: js}
	a := mustCreateManual(t, ctx, over(t, js), eventsAgent(), eventsLeaf())
	turn := runScenario(t, ctx, a, noStep)
	b := reopenManual(t, ctx, over(t, ci), a)
	before := ci.n.Load()
	if got := events(t, b.Turn(turn.ID()).Events(ctx)); len(got) != len(wantKinds) {
		t.Fatalf("%d events", len(got))
	}
	if n := ci.n.Load() - before; n != 0 {
		t.Fatalf("Events of a recorded turn read the inbox %d times, want 0", n)
	}
	held, err := a.Send(ctx, core.User("held"))
	if err != nil {
		t.Fatal(err)
	}
	before = ci.n.Load()
	cctx, cancel := context.WithCancel(ctx)
	thread.SetTestHookWaiting(b, cancel)
	if _, err := drain(b.Turn(held.ID()).Events(cctx)); !errors.Is(err, context.Canceled) {
		t.Fatalf("Events of a queued turn = %v", err)
	}
	if n := ci.n.Load() - before; n != 1 {
		t.Fatalf("Events of a queued turn read the inbox %d times, want 1", n)
	}
}
