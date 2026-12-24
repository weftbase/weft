package thread_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"iter"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// notified is the task id the last delivery notice the request holds
// names; "no-notice" when it holds none.
func notified(req core.ModelRequest) string {
	id := "no-notice"
	for _, m := range req.Messages {
		if m.Role != core.RoleUser {
			continue
		}
		if _, rest, ok := strings.Cut(m.Text(), "[weft] Subagent \"research\" (session "); ok {
			id, _, _ = strings.Cut(rest, ")")
		}
	}
	return id
}

// notice is the notice a delivery of task id shows the model: finished,
// or ended without an answer.
func notice(id string, finished bool) string {
	if finished {
		return fmt.Sprintf(`[weft] Subagent "research" (session %s) has finished. Call research_result with id "%s" to read its answer.`, id, id)
	}
	return fmt.Sprintf(`[weft] Subagent "research" (session %s) has ended without an answer. Call research_result with id "%s" to read why.`, id, id)
}

// notices is the delivery notices s's transcript shows, in order.
func notices(s *thread.Session) []string {
	var out []string
	for _, m := range messagesOf(s) {
		if m.Role == core.RoleUser && strings.HasPrefix(m.Text(), "[weft] ") {
			out = append(out, m.Text())
		}
	}
	return out
}

// turnsOf is how many turns s started.
func turnsOf(t *testing.T, s *thread.Session) int {
	t.Helper()
	n := 0
	for _, e := range mustEntries(t, s) {
		if e.Kind == thread.KindTurn && e.Phase == journal.PhaseStart {
			n++
		}
	}
	return n
}

// approveChildren approves, as a person, every open approval of s's
// children; it returns how many.
func approveChildren(t *testing.T, r *controlRig, s *thread.Session) int {
	t.Helper()
	n := 0
	for _, a := range pendingNow(s) {
		if a.Session == s.Key() {
			continue
		}
		if err := r.st.ToolApproval(a.ID).Approve(r.ctx, thread.Actor("person")); err != nil {
			t.Fatal(err)
		}
		n++
	}
	threadtest.WaitIdle(t, r.worker)
	return n
}

// refundCall is the parent model's call of its own gated refund tool.
func parentRefund(id string) func(core.ModelRequest) wefttest.Call {
	return func(core.ModelRequest) wefttest.Call {
		return wefttest.Call{ID: id, Name: "refund", Args: `{"order_id":"9"}`}
	}
}

var notify = []thread.SubagentOption{thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())}

// Define refuses NotifyWhenDone without Async, and with it the model is
// shown the subagent's result control, which the notice names.
func TestNotifyWhenDoneDefine(t *testing.T) {
	child := childDef(t, []wefttest.Step{wefttest.Say("x")})
	_, err := thread.Define("lead", core.New(wefttest.Script()), thread.Subagent("research", "R.", child, thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())))
	if !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), "NotifyWhenDone without Async") {
		t.Fatalf("Define = %v, want the refusal of NotifyWhenDone without Async", err)
	}
	grand := mustDefineAs(t, "grand", core.New(wefttest.Script()), thread.Subagent("inner", "I.", childDef(t, []wefttest.Step{wefttest.Say("y")}), notify...))
	if _, err := thread.Define("lead", core.New(wefttest.Script()), thread.Subagent("research", "R.", grand, notify...)); !errors.Is(err, thread.ErrSubagentDepth) {
		t.Fatalf("Define of a subagent whose definition notifies = %v, want ErrSubagentDepth", err)
	}
	for _, c := range []struct {
		opts []thread.SubagentOption
		want string
	}{
		{notify, "research research_result"},
		{append([]thread.SubagentOption{thread.ModelControls(thread.ControlStatus), thread.ToolPolicy(core.NoApproval())}, notify...), "research research_status research_result"},
		{append([]thread.SubagentOption{allControls}, notify...), "research research_status research_result research_steer research_cancel"},
	} {
		m := play(say("hi"))
		r := newControlRig(t, memstore.New(time.Now), m, child, c.opts)
		r.send(t, r.s, "hi")
		var names []string
		for _, d := range m.requests()[0].Tools {
			names = append(names, d.Name)
		}
		if got := strings.Join(names, " "); got != c.want {
			t.Errorf("the model was shown %s, want %s", got, c.want)
		}
	}
}

// A parent at rest when its child ends starts a turn whose input is the
// notice (the subagent and the child id, never the child's output); the
// model reads the answer with the result control, as often as it asks,
// and the answer is delivered once. The session's min_reader is raised.
func TestNotifyWhenDoneAtRest(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, _, _ := gatedChild(t)
		m := play(calls(subagentCall("h1")), say("started"),
			calls(control("r1", "research_result", notified, ""), control("r2", "research_result", notified, "")), say("read it"))
		js := open(t, time.Now)
		r := newControlRig(t, js, m, child, notify)
		r.send(t, r.s, "start")
		id := mustChildren(t, r.ctx, r.s)[0].Key.ID
		if st, err := js.Stat(r.ctx, r.s.Key()); err != nil || st.MinReader != 2 {
			t.Fatalf("min_reader %d %v, want 2", st.MinReader, err)
		}
		if n := approveChildren(t, r, r.s); n != 1 {
			t.Fatalf("approved %d, want the child's one", n)
		}
		if got := notices(r.s); len(got) != 1 || got[0] != notice(id, true) {
			t.Fatalf("notices %q, want one for %s", got, id)
		}
		if n := turnsOf(t, r.s); n != 2 {
			t.Fatalf("turns %d, want 2", n)
		}
		wantResult(t, r.s, "r1", "final", false)
		wantResult(t, r.s, "r2", "final", false)
		for _, e := range mustEntries(t, r.s) {
			if e.Kind == thread.KindTurn && e.Phase == journal.PhaseStart && e.Turn != mustEntries(t, r.s)[0].Turn && e.Actor != "weft:"+id {
				t.Errorf("the delivered turn's actor %q, want the child", e.Actor)
			}
		}
	})
}

// A parent parked at its own approval when its child ends is steered
// with the notice: no turn starts, the model reads it once the turn goes
// on, and the delivery decides nothing: the parent's approval stays a
// person's, and its tool runs only on the person's approval.
func TestNotifyWhenDoneParkedParentNeverApproves(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, _, _ := gatedChild(t)
		ran := &ranLog{}
		m := play(calls(subagentCall("h1"), parentRefund("p1")), say("done"))
		r := &controlRig{ctx: t.Context(), st: over(t, open(t, time.Now), thread.WithClock(newFakeClock()))}
		r.def = mustDefineAs(t, "lead", core.New(m, quorumRefundTool(ran, 1)), thread.Subagent("research", "R.", child, notify...))
		r.worker = mustWorker(t, r.st, r.def)
		threadtest.RunWorker(t, r.worker)
		r.s = r.start(t, "s1")
		r.send(t, r.s, "start")
		id := mustChildren(t, r.ctx, r.s)[0].Key.ID
		approveChildren(t, r, r.s)
		var own []thread.ToolApproval
		for _, a := range pendingNow(r.s) {
			if a.Session == r.s.Key() {
				own = append(own, a)
			}
		}
		if len(own) != 1 || len(ran.snapshot()) != 0 {
			t.Fatalf("the parent's approvals %+v, refunds %v: want its one approval open, nothing run", own, ran.snapshot())
		}
		if n := turnsOf(t, r.s); n != 1 {
			t.Fatalf("turns %d, want 1: the notice steers the open turn", n)
		}
		if err := r.st.ToolApproval(own[0].ID).Approve(r.ctx, thread.Actor("person")); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if got := ran.snapshot(); len(got) != 1 {
			t.Fatalf("refunds ran %v, want once", got)
		}
		reqs := m.requests()
		if len(reqs) != 2 || notified(reqs[1]) != id {
			t.Fatalf("the model's second request names %q, want the notice of %s", notified(reqs[len(reqs)-1]), id)
		}
		if got := notices(r.s); len(got) != 1 {
			t.Fatalf("notices %q, want one", got)
		}
	})
}

// A parent whose turn that made the call was canceled is not told: the
// answer is kept on the call, no turn starts.
func TestNotifyWhenDoneParentCanceled(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, _, _ := gatedChild(t)
		m := play(calls(subagentCall("h1"), parentRefund("p1")), say("unexpected"))
		r := &controlRig{ctx: t.Context(), st: over(t, open(t, time.Now), thread.WithClock(newFakeClock()))}
		r.def = mustDefineAs(t, "lead", core.New(m, quorumRefundTool(&ranLog{}, 1)), thread.Subagent("research", "R.", child, notify...))
		r.worker = mustWorker(t, r.st, r.def)
		threadtest.RunWorker(t, r.worker)
		r.s = r.start(t, "s1")
		turn, err := r.s.Send(r.ctx, core.User("start"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if err := turn.Cancel(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		approveChildren(t, r, r.s)
		if n := turnsOf(t, r.s); n != 1 || len(notices(r.s)) != 0 || len(m.requests()) != 1 {
			t.Fatalf("turns %d, notices %q, model asked %d: want nothing delivered", n, notices(r.s), len(m.requests()))
		}
		if kids := mustChildren(t, r.ctx, r.s); kids[0].State != thread.TurnAnswered {
			t.Fatalf("the child %+v, want answered", kids[0])
		}
	})
}

// A parent erased or deleted while its child runs takes the child with
// it: nothing is delivered and nothing fails.
func TestNotifyWhenDoneParentGone(t *testing.T) {
	for _, how := range []string{"erase", "delete"} {
		t.Run(how, func(t *testing.T) {
			child, _, _ := gatedChild(t)
			m := play(calls(subagentCall("h1")), say("started"))
			r := newControlRig(t, memstore.New(time.Now), m, child, notify)
			r.send(t, r.s, "start")
			ck := mustChildren(t, r.ctx, r.s)[0].Key
			var err error
			if how == "erase" {
				err = r.s.Erase(r.ctx, thread.Actor("operator"))
			} else {
				err = r.s.Delete(r.ctx)
			}
			if err != nil {
				t.Fatal(err)
			}
			threadtest.WaitIdle(t, r.worker)
			if _, err := r.st.Session(ck).Info(r.ctx); err == nil {
				t.Fatalf("the child is still readable after the parent's %s", how)
			}
			if len(m.requests()) != 2 {
				t.Fatalf("the model was asked %d times, want twice (the first turn)", len(m.requests()))
			}
		})
	}
}

// A fork made while the child runs is not told: the call it copied
// belongs to its origin, which is.
func TestNotifyWhenDoneFork(t *testing.T) {
	child, _, _ := gatedChild(t)
	m := play(calls(subagentCall("h1")), say("started"), say("noted"))
	r := newControlRig(t, memstore.New(time.Now), m, child, notify)
	r.send(t, r.s, "start")
	es := mustEntries(t, r.s)
	fork, err := r.s.Fork(r.ctx, es[len(es)-1].ID)
	if err != nil {
		t.Fatal(err)
	}
	approveChildren(t, r, r.s)
	if n := turnsOf(t, r.s); n != 2 {
		t.Fatalf("the origin's turns %d, want 2", n)
	}
	if n := turnsOf(t, fork); n != 1 || len(notices(fork)) != 0 {
		t.Fatalf("the fork's turns %d, notices %q: want none delivered", n, notices(fork))
	}
}

// A child that does not finish (canceled, gone, stopped by its limits)
// is delivered too, as ended without an answer; the result control
// reads the error a sync call would. A child stopped by its limits ends
// on its own, so its answer may reach the parent before the parent's
// next model step, when the notice is a steer of the open turn shown
// right after the receipt, or after the turn ended, when it starts a
// turn: "limits_before_the_next_step" forces the first order (the parent
// held after the receipt's append until the answer is in its inbox).
// The parent's model reacts to what it is shown, as a real one does: it
// reads the result whenever the notice is the last thing it saw.
func TestNotifyWhenDoneChildEnds(t *testing.T) {
	for _, how := range []string{"canceled", "gone", "limits", "limits_before_the_next_step"} {
		t.Run(how, func(t *testing.T) {
			child, _, _ := gatedChild(t)
			var js journal.Store = memstore.New(time.Now)
			if strings.HasPrefix(how, "limits") {
				loop := wefttest.ToolCalls(wefttest.Call{ID: "l1", Name: "lookup", Args: `{}`})
				lookup := core.Tool("lookup", "Look up.", func(context.Context, struct{}) (string, error) { return "x", nil }, core.NoApproval())
				child = mustDefineAs(t, "researcher", core.New(wefttest.Script(loop, loop, loop), lookup, core.MaxSteps(1)))
			}
			if how == "limits_before_the_next_step" {
				js = &answerFirstStore{Store: js, parent: "s1", answered: make(chan struct{})}
			}
			r := newControlRig(t, js, reacting(), child, notify)
			r.send(t, r.s, "start")
			c := mustChildren(t, r.ctx, r.s)[0]
			switch how {
			case "canceled":
				if err := r.st.Session(c.Key).Turn(c.Turn).Cancel(r.ctx); err != nil {
					t.Fatal(err)
				}
			case "gone":
				if err := r.st.Session(c.Key).Delete(r.ctx); err != nil {
					t.Fatal(err)
				}
			}
			threadtest.WaitIdle(t, r.worker)
			if got := notices(r.s); len(got) != 1 || got[0] != notice(c.Key.ID, false) {
				t.Fatalf("notices %q, want one ended without an answer", got)
			}
			got, ok := resultOf(r.s, "r1")
			want := map[string]string{"canceled": "SUBAGENT_CANCELED", "gone": "SUBAGENT_GONE"}[how]
			if want == "" {
				want = "SUBAGENT_FAILED"
			}
			if !ok || !got.IsError || !strings.HasPrefix(got.Content, want) {
				t.Fatalf("the result %+v (found %v), want a %s error", got, ok, want)
			}
		})
	}
}

// reacting is a parent's model that answers what it is shown: it calls
// the subagent on a person's message, says "started" after the receipt,
// calls research_result when a delivery notice is the last message, and
// says "read it" after that result.
func reacting() core.Model {
	return shownModel(func(req core.ModelRequest) wefttest.Step {
		last := req.Messages[len(req.Messages)-1]
		switch {
		case last.Role == core.RoleUser && strings.HasPrefix(last.Text(), "[weft] "):
			return wefttest.ToolCalls(control("r1", "research_result", notified, "")(req))
		case last.Role == core.RoleTool && len(receipts(core.ModelRequest{Messages: []core.Message{last}})) > 0:
			return wefttest.Say("started")
		case last.Role == core.RoleTool:
			return wefttest.Say("read it")
		}
		return wefttest.ToolCalls(subagentCall("h1")(req))
	})
}

// shownModel is a scripted model whose every step is made from the
// request it is sent.
type shownModel func(core.ModelRequest) wefttest.Step

func (m shownModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return wefttest.Script(m(req)).Stream(ctx, req)
}

// answerFirstStore holds the parent's wake right after the append that
// records an Async call's receipt until a child's answer is in the
// parent's inbox: the order in which the answer reaches the parent
// before its next model step.
type answerFirstStore struct {
	journal.Store
	parent   string
	once     sync.Once
	answered chan struct{}
}

func (s *answerFirstStore) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := s.Store.Append(ctx, k, c, b)
	if err != nil || k.ID != s.parent {
		return seqs, at, err
	}
	for _, r := range b.Records {
		if r.Kind == journal.KindChild && r.Phase == journal.PhaseResult {
			select {
			case <-s.answered:
			case <-ctx.Done():
			}
		}
	}
	return seqs, at, err
}

func (s *answerFirstStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	row, err := s.Store.Offer(ctx, k, m)
	if err == nil && k.ID == s.parent && strings.HasPrefix(m.From, "weft:") {
		s.once.Do(func() { close(s.answered) })
	}
	return row, err
}

// Children that end together are delivered once each, in the order
// their answers came: the first starts a turn, the next steers it, or
// starts the next.
func TestNotifyWhenDoneSeveralChildren(t *testing.T) {
	for _, max := range []int{0, 1} {
		t.Run(fmt.Sprintf("MaxSubagents(%d)", max), func(t *testing.T) {
			child := childDef(t, []wefttest.Step{wefttest.Say("a"), wefttest.Say("b"), wefttest.Say("c")})
			m := play(calls(subagentCall("h1"), subagentCall("h2"), subagentCall("h3")), say("started"), say("one"), say("two"), say("three"))
			r := newControlRig(t, memstore.New(time.Now), m, child, notify, thread.MaxSubagents(max))
			r.send(t, r.s, "start")
			threadtest.WaitIdle(t, r.worker)
			kids := mustChildren(t, r.ctx, r.s)
			got := notices(r.s)
			if len(kids) != 3 || len(got) != 3 {
				t.Fatalf("children %d, notices %q: want three, one each", len(kids), got)
			}
			for _, k := range kids {
				n := 0
				for _, g := range got {
					if g == notice(k.Key.ID, true) {
						n++
					}
				}
				if n != 1 {
					t.Errorf("child %s delivered %d times, want once: %q", k.Key.ID, n, got)
				}
			}
		})
	}
}

// A parent exported after a delivery and imported again delivers
// nothing more: the delivery is in its records, its row consumed.
func TestNotifyWhenDoneNotAgainAfterImport(t *testing.T) {
	child, _, _ := gatedChild(t)
	m := play(calls(subagentCall("h1")), say("started"), say("noted"))
	r := newControlRig(t, memstore.New(time.Now), m, child, notify)
	r.send(t, r.s, "start")
	approveChildren(t, r, r.s)
	var b bytes.Buffer
	if err := r.s.Export(r.ctx, &b); err != nil {
		t.Fatal(err)
	}
	st2 := over(t, memstore.New(time.Now), thread.WithClock(newFakeClock()))
	k, err := st2.Import(r.ctx, &b)
	if err != nil {
		t.Fatal(err)
	}
	w2 := mustWorker(t, st2, r.def)
	threadtest.RunWorker(t, w2)
	threadtest.WaitIdle(t, w2)
	if s2 := st2.Session(k); turnsOf(t, s2) != 2 || len(notices(s2)) != 1 {
		t.Fatalf("the import's turns %d, notices %q: want the one delivery", turnsOf(t, s2), notices(s2))
	}
}

// A parent and its child woken by different processes (two Storages
// over one store, each with its own Worker, wake by wake): the child's
// answer is delivered once, by the parent's process, and no process
// polls for it: the answer's row wakes the parent.
func TestNotifyWhenDoneAcrossProcesses(t *testing.T) {
	ctx := t.Context()
	js := memstore.New(time.Now)
	child := childDef(t, []wefttest.Step{wefttest.Say("found")})
	m := play(calls(subagentCall("h1")), say("started"), say("noted"))
	lead := mustDefineAs(t, "lead", core.New(m), thread.Subagent("research", "R.", child, notify...))
	a, b := over(t, js, thread.ExternalWorkers()), over(t, js, thread.ExternalWorkers())
	s := a.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, lead); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("start")); err != nil {
		t.Fatal(err)
	}
	if err := workerWake(ctx, a, s.Key(), lead); err != nil {
		t.Fatal(err)
	}
	ck := mustChildren(t, ctx, s)[0].Key
	if err := workerWake(ctx, b, ck, child); err != nil {
		t.Fatal(err)
	}
	if st, err := js.Stat(ctx, s.Key()); err != nil || st.WakeAt.IsZero() {
		t.Fatalf("the parent after its child's answer: %+v, %v; want due", st, err)
	}
	for range 2 {
		if err := workerWake(ctx, a, s.Key(), lead); err != nil {
			t.Fatal(err)
		}
	}
	if got := notices(a.Session(s.Key())); len(got) != 1 || got[0] != notice(ck.ID, true) {
		t.Fatalf("notices %q, want one", got)
	}
	if n := turnsOf(t, s); n != 2 {
		t.Fatalf("turns %d, want 2", n)
	}
}
