package thread_test

import (
	"bytes"
	"context"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A session imported while it waits on an approval is due on the
// importing Storage: a Worker there finds it, and once the approval's
// expiry passes on the Storage's clock its wake expires the request and
// the turn goes on.
func TestImportedParkedSessionIsDue(t *testing.T) {
	ctx := context.Background()
	clock := newFakeClock()
	var refunds runs
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("not refunded")),
		effect("refund", &refunds, nil, core.RequireApproval()), core.Name("refunds"))
	def := mustDefine(t, agent, thread.ApprovalExpiry(time.Hour))

	src := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = src.Close() })
	k := thread.SessionKey{ID: "imported"}
	s := src.Session(k)
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	srcWorker := mustWorker(t, src, def)
	turn, err := s.Send(ctx, core.User("refund"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := srcWorker.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	if p := mustPending(t, s); len(p) != 1 {
		t.Fatalf("parked: Pending = %+v, want one request", p)
	}
	var buf bytes.Buffer
	if err := src.Session(k).Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}

	dst := thread.Memory(thread.WithClock(clock))
	t.Cleanup(func() { _ = dst.Close() })
	if _, err := dst.Import(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, dst, def)
	clock.Advance(time.Hour + time.Second)
	due, err := w.Due(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(due) != 1 || due[0] != k {
		t.Fatalf("Due after the import and the expiry = %v, want [%s]", due, k)
	}
	if _, err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	moved := dst.Session(k).Turn(turn.ID())
	state, err := moved.State(ctx)
	if err != nil || state != thread.TurnAnswered || refunds.n() != 0 {
		t.Fatalf("the imported turn after its approval expired: %v, %v (refund ran %d times); want answered, never run", state, err, refunds.n())
	}
}

// checkQueuedIsDue checks that turn is queued in s, that s is due on st
// and that a Worker's wake answers the turn.
func checkQueuedIsDue(t *testing.T, st *thread.Storage, s *thread.Session, def *thread.Definition, turn string) {
	t.Helper()
	ctx := context.Background()
	status, err := s.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if status.OpenTurn != "" || status.QueueLen != 1 {
		t.Fatalf("status = %+v, want no open turn and one queued", status)
	}
	w := mustWorker(t, st, def)
	due, err := w.Due(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(due, s.Key()) {
		t.Fatalf("Due = %v, want %s: it holds a queued message no other write wakes", due, s.Key())
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	if state, err := s.Turn(turn).State(ctx); err != nil || state != thread.TurnAnswered {
		t.Errorf("the queued turn after a wake: %v, %v; want answered", state, err)
	}
}

// A session forked or exported between a turn's end and the start of the
// message queued behind it has no turn open, and is due all the same: a
// Worker runs the queued message in the fork and in the import.
func TestForkAndImportWithAQueuedMessageAreDue(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	t.Cleanup(func() { _ = st.Close() })
	s := st.Session(thread.SessionKey{ID: "origin"})
	var queued *thread.Turn
	look := core.Tool("look", "Looks.", func(ctx context.Context, _ struct{}) (string, error) {
		var err error
		queued, err = s.Send(ctx, core.User("second"))
		return "ok", err
	}, core.NoApproval())
	say := wefttest.Say("said")
	def := mustDefine(t, core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look", ID: "c1"}), say, say, say, say), look, core.Name("a")))
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, st, def)
	if _, err := s.Send(ctx, core.User("first")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	var end string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseEnd && end == "" {
			end = e.ID
		}
	}
	fork, err := s.Fork(ctx, end)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if err := fork.Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	checkQueuedIsDue(t, st, fork, def, queued.ID())

	dst := thread.Memory()
	t.Cleanup(func() { _ = dst.Close() })
	k, err := dst.Import(ctx, &buf)
	if err != nil {
		t.Fatal(err)
	}
	checkQueuedIsDue(t, dst, dst.Session(k), def, queued.ID())
}

// An Async subagent call that waits for a MaxSubagents slot has its receipt,
// so the turn that made it ends with the child not created. The session
// exported then is due where it is imported, and its wake there creates
// the child. A fork is not: the call is its origin's.
func TestImportWithAWaitingAsyncCallIsDue(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	t.Cleanup(func() { _ = st.Close() })
	research := mustDefineAs(t, "research", core.New(wefttest.Script(wefttest.Say("found"))))
	def := mustDefine(t, core.New(wefttest.Script(twoSubagentCalls(), wefttest.Say("both started")), core.Name("a")),
		thread.Subagent("research", "Researches.", research, thread.Async(), thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1))
	s := st.Session(thread.SessionKey{ID: "origin"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, st, def)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	if state, err := turn.State(ctx); err != nil || state != thread.TurnAnswered {
		t.Fatalf("the turn = %v, %v; want answered", state, err)
	}
	var end string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		end = e.ID
	}
	fork, err := s.Fork(ctx, end)
	if err != nil {
		t.Fatal(err)
	}
	if due, err := w.Due(ctx); err != nil || slices.Contains(due, fork.Key()) {
		t.Errorf("Due = %v, %v; want no %s: it has nothing to run", due, err, fork.Key())
	}

	var buf bytes.Buffer
	if err := s.Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	dst := thread.Memory()
	t.Cleanup(func() { _ = dst.Close() })
	k, err := dst.Import(ctx, &buf)
	if err != nil {
		t.Fatal(err)
	}
	w = mustWorker(t, dst, def)
	due, err := w.Due(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Contains(due, k) {
		t.Errorf("Due after the import = %v, want %s: a call it accepted has no child yet", due, k)
	}
	if _, err := w.Wake(ctx, k); err != nil {
		t.Fatal(err)
	}
	started := 0
	for c, err := range dst.Session(k).Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Session(c.Key).Info(ctx); err == nil {
			started++
		}
	}
	if started != 1 {
		t.Errorf("the wake after the import created %d children, want 1: MaxSubagents(1)", started)
	}
}

// A parent and the child of its Async call moved together, the child's
// turn ended and its answer still an inbox row of the parent (which no
// export carries): the imported child is due, and its wake answers the
// imported parent, whose model is told.
func TestImportedChildAnswersItsImportedParent(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	t.Cleanup(func() { _ = st.Close() })
	research := mustDefineAs(t, "research", core.New(wefttest.Script(wefttest.Say("found"))))
	def := mustDefine(t, core.New(wefttest.Script(researchCall("one"), wefttest.Say("started"), wefttest.Say("told")), core.Name("a")),
		thread.Subagent("research", "Researches.", research, thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())))
	s := st.Session(thread.SessionKey{ID: "origin"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, st, def)
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	kids := childrenOf(t, ctx, s)
	if len(kids) != 1 {
		t.Fatalf("children = %v, want one", kids)
	}
	child := thread.SessionKey{ID: kids[0]}
	if _, err := w.Wake(ctx, child); err != nil {
		t.Fatal(err)
	}

	dst := thread.Memory()
	t.Cleanup(func() { _ = dst.Close() })
	for _, k := range []thread.SessionKey{child, s.Key()} {
		var buf bytes.Buffer
		if err := st.Session(k).Export(ctx, &buf); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Import(ctx, &buf); err != nil {
			t.Fatal(err)
		}
	}
	w = mustWorker(t, dst, def)
	for range 3 { // the child's answer, then the parent's turn
		due, err := w.Due(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, k := range due {
			if _, err := w.Wake(ctx, k); err != nil {
				t.Fatal(err)
			}
		}
	}
	ms, err := dst.Session(s.Key()).Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if last := ms[len(ms)-1].Text(); last != "told" {
		t.Errorf("the imported parent's last message = %q, want the turn its child's end starts", last)
	}
}
