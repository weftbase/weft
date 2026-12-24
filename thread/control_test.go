package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"slices"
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

// playModel is a scripted model whose every call plays the next turn,
// made from the request it is sent: a turn that names a task reads the
// task's id from the receipt lines the model was shown, as a real model
// would.
type playModel struct {
	mu    sync.Mutex
	turns []func(core.ModelRequest) wefttest.Step
	reqs  []core.ModelRequest
}

func play(turns ...func(core.ModelRequest) wefttest.Step) *playModel {
	return &playModel{turns: turns}
}

func (m *playModel) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	m.mu.Lock()
	m.reqs = append(m.reqs, req)
	var next func(core.ModelRequest) wefttest.Step
	if len(m.turns) > 0 {
		next, m.turns = m.turns[0], m.turns[1:]
	}
	m.mu.Unlock()
	if next == nil {
		return wefttest.Script().Stream(ctx, req) // exhausted
	}
	return wefttest.Script(next(req)).Stream(ctx, req)
}

// requests is every request the model was sent.
func (m *playModel) requests() []core.ModelRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return slices.Clone(m.reqs)
}

// say is a turn that answers text.
func say(text string) func(core.ModelRequest) wefttest.Step {
	return func(core.ModelRequest) wefttest.Step { return wefttest.Say(text) }
}

// calls is a turn of tool calls made from the request.
func calls(cs ...func(core.ModelRequest) wefttest.Call) func(core.ModelRequest) wefttest.Step {
	return func(req core.ModelRequest) wefttest.Step {
		out := make([]wefttest.Call, len(cs))
		for i, c := range cs {
			out[i] = c(req)
		}
		return wefttest.ToolCalls(out...)
	}
}

// subagentCall is the model's call id of the subagent "research".
func subagentCall(id string) func(core.ModelRequest) wefttest.Call {
	return func(core.ModelRequest) wefttest.Call {
		return wefttest.Call{ID: id, Name: "research", Args: `{"prompt":"survey"}`}
	}
}

// receipts are the task ids the receipt lines among the request's tool
// results name, in order.
func receipts(req core.ModelRequest) []string {
	var out []string
	for _, r := range resultParts(req.Messages) {
		if id, ok := strings.CutPrefix(r.Content, "background task accepted; receipt "); ok {
			out = append(out, id)
		}
	}
	return out
}

// lastReceipt is the task id of the last receipt the request holds.
func lastReceipt(req core.ModelRequest) string {
	rs := receipts(req)
	if len(rs) == 0 {
		return "no-receipt"
	}
	return rs[len(rs)-1]
}

// control is the model's call id of tool, a control, on the task id
// names, with message for a steer ("" for none).
func control(id, tool string, task func(core.ModelRequest) string, message string) func(core.ModelRequest) wefttest.Call {
	return func(req core.ModelRequest) wefttest.Call {
		in := map[string]string{"id": task(req)}
		if message != "" {
			in["message"] = message
		}
		b, _ := json.Marshal(in)
		return wefttest.Call{ID: id, Name: tool, Args: string(b)}
	}
}

// taskID names a fixed task id.
func taskID(id string) func(core.ModelRequest) string {
	return func(core.ModelRequest) string { return id }
}

// controlRig is one process serving "lead", whose model is m, with the
// subagent "research" (child under hopts) on a Storage over js.
type controlRig struct {
	ctx    context.Context
	st     *thread.Storage
	def    *thread.Definition
	worker *thread.Worker
	s      *thread.Session
}

func newControlRig(t *testing.T, js journal.Store, m core.Model, child *thread.Definition, hopts []thread.SubagentOption, dopts ...thread.DefineOption) *controlRig {
	t.Helper()
	r := &controlRig{ctx: t.Context(), st: over(t, js, thread.WithClock(newFakeClock()))}
	r.def = mustDefineAs(t, "lead", core.New(m), append([]thread.DefineOption{thread.Subagent("research", "Research a question.", child, hopts...)}, dopts...)...)
	r.worker = mustWorker(t, r.st, r.def)
	threadtest.RunWorker(t, r.worker)
	r.s = r.start(t, "s1")
	return r
}

// start starts session id of the rig's definition.
func (r *controlRig) start(t *testing.T, id string) *thread.Session {
	t.Helper()
	s := r.st.Session(thread.SessionKey{ID: id})
	if _, err := s.Start(r.ctx, r.def); err != nil {
		t.Fatal(err)
	}
	return s
}

// send sends msg to s and waits until the Worker is idle.
func (r *controlRig) send(t *testing.T, s *thread.Session, msg string) {
	t.Helper()
	if _, err := s.Send(r.ctx, core.User(msg)); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
}

// allControls gives the subagent every control.
var allControls = thread.ModelControls(thread.ControlStatus, thread.ControlResult, thread.ControlSteer, thread.ControlCancel)

// gatedChild is the subagent's definition "researcher": its model calls
// "refund", which a person must approve, then answers "final"; ran logs
// the refunds that ran.
func gatedChild(t *testing.T) (*thread.Definition, *wefttest.Model, *ranLog) {
	t.Helper()
	ran := &ranLog{}
	m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "r1", Name: "refund", Args: `{"order_id":"7"}`}), wefttest.Say("final"))
	return mustDefineAs(t, "researcher", core.New(m, quorumRefundTool(ran, 1))), m, ran
}

// wantResult fails the test unless callID's result in s reads want, an
// error result when isErr.
func wantResult(t *testing.T, s *thread.Session, callID, want string, isErr bool) {
	t.Helper()
	got, ok := resultOf(s, callID)
	if !ok || got.Content != want || got.IsError != isErr {
		t.Errorf("result of %s = %+v (found %v), want %q (error %v)", callID, got, ok, want, isErr)
	}
}

// The controls are the subagent's tools <subagent>_status, _result, _steer
// and _cancel, shown beside the subagent, each with the input its schema
// names; there is no other control, and none decides an approval.
func TestModelControlsTools(t *testing.T) {
	for _, c := range []struct {
		name     string
		controls []thread.Control
		want     []string
	}{
		{"all", []thread.Control{thread.ControlCancel, thread.ControlSteer, thread.ControlResult, thread.ControlStatus, thread.ControlStatus},
			[]string{"research", "research_status", "research_result", "research_steer", "research_cancel"}},
		{"status and cancel", []thread.Control{thread.ControlStatus, thread.ControlCancel}, []string{"research", "research_status", "research_cancel"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			m := play(say("hi"))
			child := childDef(t, []wefttest.Step{wefttest.Say("x")})
			r := newControlRig(t, memstore.New(time.Now), m, child, []thread.SubagentOption{thread.Async(), thread.ModelControls(c.controls...), thread.ToolPolicy(core.NoApproval())})
			r.send(t, r.s, "hi")
			reqs := m.requests()
			if len(reqs) != 1 {
				t.Fatalf("requests = %d", len(reqs))
			}
			var names []string
			for _, d := range reqs[0].Tools {
				names = append(names, d.Name)
				for _, w := range []string{"decide", "approve", "deny", "grant"} {
					if strings.Contains(d.Name, w) {
						t.Errorf("the model was shown %q", d.Name)
					}
				}
				var schema struct {
					Properties map[string]any `json:"properties"`
				}
				raw, err := json.Marshal(d.InputSchema)
				if err != nil {
					t.Fatal(err)
				}
				if err := json.Unmarshal(raw, &schema); err != nil {
					t.Fatal(err)
				}
				var props []string
				for k := range schema.Properties {
					props = append(props, k)
				}
				slices.Sort(props)
				want := []string{"id"}
				switch d.Name {
				case "research":
					want = []string{"prompt"}
				case "research_steer":
					want = []string{"id", "message"}
				}
				if !slices.Equal(props, want) {
					t.Errorf("%s takes %v, want %v", d.Name, props, want)
				}
			}
			if !slices.Equal(names, c.want) {
				t.Fatalf("the model was shown %v, want %v", names, c.want)
			}
		})
	}
}

// Define refuses ModelControls without Async, with no control, with the
// zero Control, and a control tool name the grammar refuses or another
// tool, subagent or control has.
func TestModelControlsDefineRefusals(t *testing.T) {
	child := childDef(t, []wefttest.Step{wefttest.Say("x")})
	other := childDef(t, []wefttest.Step{wefttest.Say("y")})
	tool := core.Tool("research_status", "A tool of the agent.", func(context.Context, struct{}) (string, error) { return "", nil }, core.NoApproval())
	long := strings.Repeat("a", 60)
	for _, c := range []struct {
		name  string
		agent *core.Agent
		opts  []thread.DefineOption
		want  string
	}{
		{"sync", core.New(wefttest.Script()), []thread.DefineOption{thread.Subagent("research", "R.", child, allControls, thread.ToolPolicy(core.NoApproval()))}, "ModelControls without Async"},
		{"none", core.New(wefttest.Script()), []thread.DefineOption{thread.Subagent("research", "R.", child, thread.Async(), thread.ModelControls(), thread.ToolPolicy(core.NoApproval()))}, "names no control"},
		{"zero", core.New(wefttest.Script()), []thread.DefineOption{thread.Subagent("research", "R.", child, thread.Async(), thread.ModelControls(thread.Control{}), thread.ToolPolicy(core.NoApproval()))}, "the zero Control"},
		{"agent tool", core.New(wefttest.Script(), tool), []thread.DefineOption{thread.Subagent("research", "R.", child, thread.Async(), allControls, thread.ToolPolicy(core.NoApproval()))}, `the agent has a tool named "research_status"`},
		{"subagent", core.New(wefttest.Script()), []thread.DefineOption{thread.Subagent("research", "R.", child, thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())), thread.Subagent("research_cancel", "C.", other, thread.ToolPolicy(core.NoApproval()))}, `another subagent or control has the tool name "research_cancel"`},
		{"too long", core.New(wefttest.Script()), []thread.DefineOption{thread.Subagent(long, "R.", child, thread.Async(), allControls, thread.ToolPolicy(core.NoApproval()))}, "is not 1 to 64"},
	} {
		t.Run(c.name, func(t *testing.T) {
			d, err := thread.Define("lead", c.agent, c.opts...)
			if d != nil || !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), c.want) {
				t.Fatalf("Define = %v, %v; want ErrBadInput naming %q", d, err, c.want)
			}
		})
	}
}

// The model checks, reads and steers its Async subagent's task, by the id
// its receipt names: a task waiting for its approval reads
// awaiting_approval and has no result yet; a steer reaches its turn,
// framed as from the parent agent, which the child's model reads at its
// next call; once it finished the result is its final text, every time,
// and a steer or a cancel reads SUBAGENT_ENDED. The parent records each
// control as a tool call and its result, nothing else. The child's
// approval is a person's: an answer offered under a session's sender is
// refused, and the person's applies.
func TestModelControlsStatusResultSteer(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, childModel, ran := gatedChild(t)
		m := play(
			calls(subagentCall("h1")), say("started"),
			calls(control("s1", "research_status", lastReceipt, ""), control("r1", "research_result", lastReceipt, ""),
				control("st1", "research_steer", lastReceipt, "focus on refunds")), say("checked"),
			calls(control("s2", "research_status", lastReceipt, ""), control("r2", "research_result", lastReceipt, ""),
				control("r3", "research_result", lastReceipt, ""), control("st2", "research_steer", lastReceipt, "more"),
				control("c2", "research_cancel", lastReceipt, "")), say("done"),
		)
		r := newControlRig(t, open(t, time.Now), m, child, []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())})
		r.send(t, r.s, "start")
		kids := mustChildren(t, r.ctx, r.s)
		if len(kids) != 1 || kids[0].State != thread.TurnAwaitingApproval {
			t.Fatalf("children = %+v, want one awaiting approval", kids)
		}
		id := kids[0].Key.ID
		wantResult(t, r.s, "h1", "background task accepted; receipt "+id, false)
		r.send(t, r.s, "check")
		wantResult(t, r.s, "s1", "task "+id+": awaiting_approval: it waits for a person to approve one of its tool calls", false)
		wantResult(t, r.s, "r1", "task "+id+": awaiting_approval: it waits for a person to approve one of its tool calls; it has no result yet", false)
		wantResult(t, r.s, "st1", "message offered to task "+id+": it reads it at its next step, unless it ends first", false)

		as := pendingNow(r.s)
		if len(as) != 1 || as[0].Session.ID != id {
			t.Fatalf("approvals = %+v, want the child's", as)
		}
		if err := r.st.ToolApproval(as[0].ID).Approve(r.ctx, thread.Actor("weft:s1")); err == nil {
			t.Fatal("an approval answered under a session's sender was offered")
		}
		if err := r.st.ToolApproval(as[0].ID).Approve(r.ctx, thread.Actor("person")); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if got := ran.snapshot(); len(got) != 1 {
			t.Fatalf("refunds ran %v, want once on the person's approval", got)
		}
		reqs := childModel.Requests()
		if len(reqs) != 2 {
			t.Fatalf("the child's model was asked %d times, want 2", len(reqs))
		}
		steers := 0
		for _, msg := range reqs[1].Messages {
			if msg.Role == core.RoleUser && msg.Text() == "[from the parent agent] focus on refunds" {
				steers++
			}
		}
		if steers != 1 {
			t.Fatalf("the child's second call read the steer %d times, want once: %v", steers, reqs[1].Messages)
		}
		r.send(t, r.s, "again")
		wantResult(t, r.s, "s2", "task "+id+": finished; read its answer with research_result", false)
		wantResult(t, r.s, "r2", "final", false)
		wantResult(t, r.s, "r3", "final", false)
		wantResult(t, r.s, "st2", "SUBAGENT_ENDED: task "+id+" has ended (finished); the message was not delivered", true)
		wantResult(t, r.s, "c2", "SUBAGENT_ENDED: task "+id+" has ended (finished); there is nothing to cancel", true)
		for _, e := range mustEntries(t, r.s) {
			if strings.HasSuffix(e.Step, ".st1") && e.Kind != thread.KindTool {
				t.Errorf("the steer call recorded %s/%s, want tool records only", e.Kind, e.Phase)
			}
		}
	})
}

// One steer per task per model step reaches the child: a second steer
// call of the same step, with another message, offers nothing and says
// so; a steer at a later step is offered.
func TestModelControlsOneSteerPerStep(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, _, _ := gatedChild(t)
		m := play(
			calls(subagentCall("h1")), say("started"),
			calls(control("st1", "research_steer", lastReceipt, "first"), control("st2", "research_steer", lastReceipt, "second")), say("steered"),
			calls(control("st3", "research_steer", lastReceipt, "third")), say("again"),
		)
		js := open(t, time.Now)
		r := newControlRig(t, js, m, child, []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())})
		r.send(t, r.s, "start")
		kids := mustChildren(t, r.ctx, r.s)
		if len(kids) != 1 || kids[0].State != thread.TurnAwaitingApproval {
			t.Fatalf("children = %+v, want one awaiting approval", kids)
		}
		id := kids[0].Key.ID
		offered := "message offered to task " + id + ": it reads it at its next step, unless it ends first"
		once := "task " + id + " has a message from this step already: one message per step reaches a task; send the next at a later step"
		r.send(t, r.s, "steer twice")
		a, _ := resultOf(r.s, "st1")
		b, _ := resultOf(r.s, "st2")
		if got := []string{a.Content, b.Content}; !slices.Equal(got, []string{offered, once}) && !slices.Equal(got, []string{once, offered}) || a.IsError || b.IsError {
			t.Fatalf("two steers in one step read %q and %q, want one offered and one told", a.Content, b.Content)
		}
		r.send(t, r.s, "steer later")
		wantResult(t, r.s, "st3", offered, false)
		rows, err := js.Inbox(r.ctx, kids[0].Key, 0)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, row := range rows {
			if row.Kind == journal.OfferSteer {
				n++
			}
		}
		for _, e := range mustEntries(t, r.st.Session(kids[0].Key)) {
			if e.Kind == thread.KindSteer || e.Kind == thread.KindInbox {
				n++
			}
		}
		if n != 2 {
			t.Fatalf("the child holds %d steers, want 2 (one per step)", n)
		}
	})
}

// A canceled task stops: its approval closes unanswered and its refund
// never runs; it then reads canceled, its result SUBAGENT_CANCELED, and
// another cancel SUBAGENT_ENDED.
func TestModelControlsCancel(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, _, ran := gatedChild(t)
		m := play(
			calls(subagentCall("h1")), say("started"),
			calls(control("c1", "research_cancel", lastReceipt, "")), say("canceling"),
			calls(control("s2", "research_status", lastReceipt, ""), control("r2", "research_result", lastReceipt, ""),
				control("c2", "research_cancel", lastReceipt, "")), say("done"),
		)
		r := newControlRig(t, open(t, time.Now), m, child, []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())})
		r.send(t, r.s, "start")
		id := mustChildren(t, r.ctx, r.s)[0].Key.ID
		r.send(t, r.s, "cancel it")
		wantResult(t, r.s, "c1", "cancel requested for task "+id+": it stops once its running tool calls finish", false)
		kids := mustChildren(t, r.ctx, r.s)
		if kids[0].State != thread.TurnCanceled || len(pendingNow(r.s)) != 0 || len(ran.snapshot()) != 0 {
			t.Fatalf("child = %+v, approvals %v, refunds %v; want canceled, nothing run", kids[0], pendingNow(r.s), ran.snapshot())
		}
		r.send(t, r.s, "again")
		wantResult(t, r.s, "s2", "task "+id+": canceled", false)
		wantResult(t, r.s, "r2", `SUBAGENT_CANCELED: agent "research" was canceled before it finished`, true)
		wantResult(t, r.s, "c2", "SUBAGENT_ENDED: task "+id+" has ended (canceled); there is nothing to cancel", true)
	})
}

// A control reaches only the tasks of this session's own calls of its
// subagent: the child of another session, of another subagent (a sync one
// here), a delegation by code and an id never minted all read
// SUBAGENT_UNKNOWN, alike, and nothing is offered to any of them.
func TestModelControlsUnknown(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child := childDef(t, []wefttest.Step{wefttest.Say("a"), wefttest.Say("b"), wefttest.Say("c"), wefttest.Say("d")})
		var mu sync.Mutex
		ids := map[string]string{}
		idOf := func(k string) func(core.ModelRequest) string {
			return func(core.ModelRequest) string {
				mu.Lock()
				defer mu.Unlock()
				return ids[k]
			}
		}
		quick := func(core.ModelRequest) wefttest.Call {
			return wefttest.Call{ID: "q1", Name: "quick", Args: `{"prompt":"quick"}`}
		}
		m := play(
			calls(subagentCall("o1")), say("other started"), // session s2
			calls(quick), say("quick done"), // session s1
			calls(control("u1", "research_status", idOf("other"), ""), control("u2", "research_steer", idOf("quick"), "hi"),
				control("u3", "research_cancel", idOf("delegated"), ""), control("u4", "research_result", taskID("c00000000000000000000000000000000"), "")),
			say("done"),
		)
		r := newControlRig(t, open(t, time.Now), m, child, []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())},
			thread.Subagent("quick", "Quick.", child, thread.ToolPolicy(core.NoApproval())))
		s2 := r.start(t, "s2")
		r.send(t, s2, "start")
		r.send(t, r.s, "quick")
		turn, err := r.s.Delegate(r.ctx, child, "by code", thread.IdempotencyKey("job-1"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		var delegated, quickID string
		for _, c := range mustChildren(t, r.ctx, r.s) {
			switch {
			case c.Turn == turn.ID():
				delegated = c.Key.ID
			case c.Subagent == "quick":
				quickID = c.Key.ID
			}
		}
		mu.Lock()
		ids["other"], ids["quick"], ids["delegated"] = mustChildren(t, r.ctx, s2)[0].Key.ID, quickID, delegated
		mu.Unlock()
		if delegated == "" || quickID == "" {
			t.Fatalf("children of s1 = %+v", mustChildren(t, r.ctx, r.s))
		}
		r.send(t, r.s, "probe")
		for call, id := range map[string]string{"u1": ids["other"], "u2": quickID, "u3": delegated, "u4": "c00000000000000000000000000000000"} {
			wantResult(t, r.s, call, `SUBAGENT_UNKNOWN: no task "`+id+`" was started by research in this conversation`, true)
		}
	})
}

// A task waiting for a MaxSubagents slot (its child not created) reads
// queued and has no result yet; it cannot be steered or canceled before
// it starts: each says so, and nothing is created or offered.
func TestModelControlsQueued(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		child, _, _ := gatedChild(t)
		second := func(req core.ModelRequest) string {
			if rs := receipts(req); len(rs) > 1 {
				return rs[1]
			}
			return "none"
		}
		m := play(
			calls(subagentCall("h1"), subagentCall("h2")), say("started"),
			calls(control("s2", "research_status", second, ""), control("r2", "research_result", second, ""),
				control("st2", "research_steer", second, "hi"), control("c2", "research_cancel", second, "")), say("checked"),
		)
		r := newControlRig(t, open(t, time.Now), m, child, []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())}, thread.MaxSubagents(1))
		r.send(t, r.s, "start")
		kids := mustChildren(t, r.ctx, r.s)
		if len(kids) != 2 || kids[1].State != thread.TurnQueued {
			t.Fatalf("children = %+v, want the second queued", kids)
		}
		id := kids[1].Key.ID
		r.send(t, r.s, "check")
		queued := "task " + id + ": queued: it waits for a free slot and starts when another task ends"
		wantResult(t, r.s, "s2", queued, false)
		wantResult(t, r.s, "r2", queued+"; it has no result yet", false)
		wantResult(t, r.s, "st2", "task "+id+" has not started: it waits for a free slot; the message was not delivered: send it once the task runs", true)
		wantResult(t, r.s, "c2", "task "+id+" has not started: it waits for a free slot and cannot be canceled before it starts; cancel it once it runs", true)
		if _, err := r.st.Session(kids[1].Key).Info(r.ctx); !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("the queued child = %v, want not created", err)
		}
	})
}

// A fork's copied receipt names its origin's task: a control there reads
// SUBAGENT_UNKNOWN, saying the task belongs to the origin.
func TestModelControlsFork(t *testing.T) {
	child := childDef(t, []wefttest.Step{wefttest.Say("a")})
	m := play(calls(subagentCall("h1")), say("started"),
		calls(control("f1", "research_status", lastReceipt, "")), say("forked"))
	r := newControlRig(t, memstore.New(time.Now), m, child, []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())})
	r.send(t, r.s, "start")
	id := mustChildren(t, r.ctx, r.s)[0].Key.ID
	st, err := r.s.Status(r.ctx)
	if err != nil {
		t.Fatal(err)
	}
	f, err := r.s.Fork(r.ctx, st.Leaf)
	if err != nil {
		t.Fatal(err)
	}
	r.send(t, f, "check")
	wantResult(t, f, "f1", `SUBAGENT_UNKNOWN: task "`+id+`" was started before the fork; it belongs to the origin session`, true)
}

// A receipt the 0.26 line wrote names the same id a control takes: the
// pool-era parent's model checks both of its Async calls by the ids
// its old receipts name, the first child parked on its approval, the
// second waiting for the slot.
func TestModelControlsOldReceipts(t *testing.T) {
	ctx := t.Context()
	clock := threadtest.NewClock(time.Date(2026, 12, 16, 1, 43, 6, 0, time.UTC))
	st := over(t, memstore.New(clock.Now), thread.WithClock(clock))
	s := poolEraQueued(t, ctx, st, "async")
	nth := func(i int) func(core.ModelRequest) string {
		return func(req core.ModelRequest) string {
			if rs := receipts(req); len(rs) > i {
				return rs[i]
			}
			return "none"
		}
	}
	m := play(calls(control("o1", "pay_status", nth(0), ""), control("o2", "pay_status", nth(1), "")), say("checked"))
	lead := mustDefineAs(t, "fixture-pool-lead", core.New(m),
		thread.Subagent("pay", "Pay.", queuedPayer(t), thread.Async(), thread.ModelControls(thread.ControlStatus), thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1))
	w := mustWorker(t, st, lead)
	threadtest.RunWorker(t, w)
	if _, err := s.Send(ctx, core.User("how are they?")); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, w)
	wantResult(t, s, "o1", "task ca3619af710bde6ab5758e07e7a24e562: awaiting_approval: it waits for a person to approve one of its tool calls", false)
	wantResult(t, s, "o2", "task c9b380c1a3abfdeb4909208f5d27c0cd5: queued: it waits for a free slot and starts when another task ends", false)
}

// A steer is offered under a key its model step fixes: a process
// that dies after the offer and before the call's result, and a second
// process that runs the call again, offer one row: the child holds one
// steer, and the parent one result.
func TestModelControlsSteerOnceAcrossACrash(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := t.Context()
		clock := newFakeClock()
		js := open(t, clock.Now)
		child, _, _ := gatedChild(t)
		m := play(calls(subagentCall("h1")), say("started"),
			calls(control("st1", "research_steer", lastReceipt, "focus")), say("steered"))
		lead := mustDefineAs(t, "lead", core.New(m), thread.Subagent("research", "R.", child, thread.Async(), thread.ModelControls(thread.ControlSteer), thread.ToolPolicy(core.NoApproval())))
		opts := []thread.StorageOption{thread.WithClock(clock), thread.LeaseTTL(recTTL)}
		steered := false
		a := &proc{Store: js, kill: func(b journal.Batch) killAt {
			if hasRecord(b, journal.KindTool, journal.PhaseResult) {
				steered = true
				return crashBefore
			}
			return live
		}}
		a.st = over(t, a, opts...)
		wa := mustWorker(t, a.st, lead)
		s := a.st.Session(thread.SessionKey{ID: "s1"})
		if _, err := s.Start(ctx, lead); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Send(ctx, core.User("start")); err != nil {
			t.Fatal(err)
		}
		if _, err := wa.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		ck := mustChildren(t, ctx, s)[0].Key
		if _, err := wa.Wake(ctx, ck); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Send(ctx, core.User("steer it")); err != nil {
			t.Fatal(err)
		}
		if _, err := wa.Wake(ctx, s.Key()); err == nil || !steered || !a.crashed() {
			t.Fatalf("the steering wake = %v (crashed %v), want the process dead before the result", err, a.crashed())
		}
		b := over(t, js, opts...)
		wb := mustWorker(t, b, lead)
		clock.Advance(recTTL + time.Second)
		sb := b.Session(s.Key())
		if _, err := wb.Wake(ctx, sb.Key()); err != nil {
			t.Fatal(err)
		}
		rows, err := js.Inbox(ctx, ck, 0)
		if err != nil {
			t.Fatal(err)
		}
		n := 0
		for _, r := range rows {
			if r.Kind == journal.OfferSteer {
				n++
			}
		}
		if n != 1 {
			t.Fatalf("the child's inbox holds %d steers, want 1: %+v", n, rows)
		}
		if rs := applied(results(t, sb)["st1"]); len(rs) != 1 || rs[0].Status != journal.ToolOK {
			t.Fatalf("the steer's results = %+v, want one ok", rs)
		}
	})
}

// A thread.Subagent whose agent has an Output answers with the JSON it submitted,
// as weft.Subagent does: a sync call's result, an Async task's result
// control and Session.Children's Result all read it.
func TestSubagentAnswersWithItsOutput(t *testing.T) {
	type verdict struct {
		Approved bool `json:"approved"`
	}
	const out = `{"approved":true}`
	answers := []wefttest.Step{wefttest.ToolCalls(wefttest.Call{ID: "o1", Name: "submit_output", Args: out})}
	run := wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "h1", Name: "research", Args: `{"prompt":"p"}`}), wefttest.Say("done"))
	if _, err := core.New(run, core.Subagent("research", "R.", core.New(wefttest.Script(answers...), core.Output[verdict]()), core.NoApproval())).Generate(t.Context(), core.Prompt("x")); err != nil {
		t.Fatal(err)
	}
	if got := resultParts(run.LastRequest().Messages); len(got) != 1 || got[0].Content != out {
		t.Fatalf("a Subagent's result = %+v, want %s", got, out)
	}
	for _, async := range []bool{false, true} {
		t.Run(fmt.Sprintf("async=%v", async), func(t *testing.T) {
			child := mustDefineAs(t, "researcher", core.New(wefttest.Script(answers...), core.Output[verdict]()))
			m := play(calls(subagentCall("h1")), say("done"))
			opts := []thread.SubagentOption{thread.ToolPolicy(core.NoApproval())}
			if async {
				m = play(calls(subagentCall("h1")), say("started"), calls(control("r1", "research_result", lastReceipt, "")), say("done"))
				opts = []thread.SubagentOption{thread.Async(), allControls, thread.ToolPolicy(core.NoApproval())}
			}
			r := newControlRig(t, memstore.New(time.Now), m, child, opts)
			r.send(t, r.s, "start")
			id := "h1"
			if async {
				r.send(t, r.s, "read it")
				id = "r1"
			}
			wantResult(t, r.s, id, out, false)
			kids := mustChildren(t, r.ctx, r.s)
			if len(kids) != 1 || kids[0].State != thread.TurnAnswered || kids[0].Result != out {
				t.Errorf("children = %+v, want one answered with %s", kids, out)
			}
		})
	}
}
