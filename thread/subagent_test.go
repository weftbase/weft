package thread_test

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// subagentRig is one process serving a parent definition with one subagent,
// "research", on a Storage over the test's store.
type subagentRig struct {
	ctx    context.Context
	clock  *threadtest.Clock
	st     *thread.Storage
	worker *thread.Worker
	s      *thread.Session
}

// researchCall is the parent model's call of the subagent.
func researchCall(prompt string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{ID: "h1", Name: "research", Args: wefttest.Args(struct {
		Prompt string `json:"prompt"`
	}{prompt})})
}

// newSubagentRig defines "lead" (parent, its model playing parent) with
// the subagent "research" bound to child under hopts (nil: a call needs no
// approval), serves it on a
// Storage over js, and starts session "s1".
func newSubagentRig(t *testing.T, js journal.Store, clock *threadtest.Clock, parent *core.Agent, child *thread.Definition, hopts []thread.SubagentOption, dopts []thread.DefineOption, sopts ...thread.StorageOption) *subagentRig {
	t.Helper()
	if hopts == nil {
		hopts = []thread.SubagentOption{thread.ToolPolicy(core.NoApproval())}
	}
	ctx := t.Context()
	st := over(t, js, append([]thread.StorageOption{thread.WithClock(clock)}, sopts...)...)
	def, err := thread.Define("lead", parent, append([]thread.DefineOption{thread.Subagent("research", "Research a question.", child, hopts...)}, dopts...)...)
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	return &subagentRig{ctx: ctx, clock: clock, st: st, worker: w, s: s}
}

// send sends msg and waits until the Worker is idle.
func (r *subagentRig) send(t *testing.T, msg string) *thread.Turn {
	t.Helper()
	turn, err := r.s.Send(r.ctx, core.User(msg))
	if err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	return turn
}

// children are the parent's child sessions that exist: a call settled
// before its child was created (a refusal) names a child id that was
// never created.
func (r *subagentRig) children(t *testing.T) []string {
	t.Helper()
	var out []string
	for _, id := range childrenOf(t, r.ctx, r.s) {
		_, err := r.st.Session(thread.SessionKey{ID: id}).Info(r.ctx)
		switch {
		case err == nil:
			out = append(out, id)
		case !errors.Is(err, thread.ErrNotFound):
			t.Fatal(err)
		}
	}
	return out
}

// childDef is the definition "researcher", whose model answers with
// answers, under opts.
func childDef(t *testing.T, answers []wefttest.Step, opts ...thread.DefineOption) *thread.Definition {
	t.Helper()
	d, err := thread.Define("researcher", core.New(wefttest.Script(answers...)), opts...)
	if err != nil {
		t.Fatal(err)
	}
	return d
}

// A subagent is a tool of the parent's model: its call (prompt) starts a
// child session running the subagent's definition, and its result is the
// child's final text. The parent's agent itself does not offer it: a
// Generate of the agent shows the model no "research" tool.
func TestSubagentSync(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parentModel := wefttest.Script(researchCall("when did it ship?"), wefttest.Say("it shipped monday"), wefttest.Say("hello"))
		parent := core.New(parentModel)
		shown := func() [][]string {
			var out [][]string
			for _, req := range parentModel.Requests() {
				var names []string
				for _, d := range req.Tools {
					names = append(names, d.Name)
				}
				out = append(out, names)
			}
			return out
		}
		child := childDef(t, []wefttest.Step{wefttest.Say("monday")})
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, child, nil, nil)
		turn := r.send(t, "when did it ship?")
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "it shipped monday" {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if got, _ := resultOf(r.s, "h1"); got.IsError || got.Content != "monday" {
			t.Fatalf("the subagent call's result = %+v, want the child's answer", got)
		}
		kids := r.children(t)
		if len(kids) != 1 {
			t.Fatalf("children = %v", kids)
		}
		info, err := r.st.Session(thread.SessionKey{ID: kids[0]}).Info(r.ctx)
		if err != nil || info.Definition != "researcher" || info.Parent.ID != "s1" {
			t.Fatalf("child info = %+v, %v", info, err)
		}
		if got := shown(); len(got) == 0 || !slices.Contains(got[0], "research") {
			t.Fatalf("the parent's model was shown %v, want the subagent", got)
		}
		before := len(shown())
		if _, err := parent.Generate(r.ctx, core.Prompt("hi")); err != nil {
			t.Fatal(err)
		}
		if got := shown()[before]; slices.Contains(got, "research") {
			t.Fatalf("a Generate of the parent's agent showed %v: the agent offers no subagent", got)
		}
	})
}

// An Async subagent's call is answered at once with the receipt line
// naming the child; the child runs and the parent's turn does not wait
// for it.
func TestSubagentAsync(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parent := core.New(wefttest.Script(researchCall("survey"), wefttest.Say("started")))
		child := childDef(t, []wefttest.Step{wefttest.Say("surveyed")})
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, child, []thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())}, nil)
		turn := r.send(t, "start a survey")
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		kids := r.children(t)
		got, _ := resultOf(r.s, "h1")
		if len(kids) != 1 || got.IsError || !strings.Contains(got.Content, "receipt "+kids[0]) {
			t.Fatalf("result %+v, children %v: want the receipt naming the child", got, kids)
		}
		msgs, err := r.st.Session(thread.SessionKey{ID: kids[0]}).Messages(r.ctx)
		if err != nil || len(msgs) == 0 || msgs[len(msgs)-1].Text() != "surveyed" {
			t.Fatalf("child messages = %v, %v", msgs, err)
		}
	})
}

// ToolPolicy sets the subagent call's policy, judged in the parent's
// session by the decision chain every tool call meets: the rule sees
// the parent model's call (Name the subagent's, Args its input), a call it
// leaves to a person is an approval of the parent session, answered
// through the parent's Storage.ToolApproval, and a refusal creates no
// child.
func TestSubagentToolPolicy(t *testing.T) {
	type seen struct {
		name, args string
	}
	cases := []struct {
		row    string
		policy func(*[]seen, *sync.Mutex) []core.CallPolicy
		// approve: the call waits for a person in the parent, who approves it.
		approve  bool
		result   string // the subagent call's result
		isError  bool
		children int
		rule     bool // the rule saw the call
	}{
		{row: "NoApproval", policy: func(*[]seen, *sync.Mutex) []core.CallPolicy {
			return []core.CallPolicy{core.NoApproval()}
		}, result: "found", children: 1},
		{row: "RequireApproval", policy: func(*[]seen, *sync.Mutex) []core.CallPolicy {
			return []core.CallPolicy{core.RequireApproval()}
		}, approve: true, result: "found", children: 1},
		{row: "ApprovalRule approves", policy: func(s *[]seen, mu *sync.Mutex) []core.CallPolicy {
			return []core.CallPolicy{core.ApprovalRule(func(_ context.Context, c core.ToolCallPart) core.Verdict {
				mu.Lock()
				*s = append(*s, seen{c.Name, string(c.Args)})
				mu.Unlock()
				return core.AutoApprove()
			})}
		}, result: "found", children: 1, rule: true},
		{row: "ApprovalRule denies", policy: func(s *[]seen, mu *sync.Mutex) []core.CallPolicy {
			return []core.CallPolicy{core.ApprovalRule(func(_ context.Context, c core.ToolCallPart) core.Verdict {
				mu.Lock()
				*s = append(*s, seen{c.Name, string(c.Args)})
				mu.Unlock()
				return core.AutoDeny("not today")
			})}
		}, result: "DENIED: not today", isError: true, rule: true},
		{row: "ApprovalRule asks a person", policy: func(s *[]seen, mu *sync.Mutex) []core.CallPolicy {
			return []core.CallPolicy{core.ApprovalRule(func(_ context.Context, c core.ToolCallPart) core.Verdict {
				mu.Lock()
				*s = append(*s, seen{c.Name, string(c.Args)})
				mu.Unlock()
				return core.AskApprover()
			}), core.ApprovalRuleTimeout(time.Second)}
		}, approve: true, result: "found", children: 1, rule: true},
	}
	for _, c := range cases {
		t.Run(c.row, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				clock := newFakeClock()
				var mu sync.Mutex
				var saw []seen
				parent := core.New(wefttest.Script(researchCall("ship date"), wefttest.Say("done")))
				child := childDef(t, []wefttest.Step{wefttest.Say("found")})
				r := newSubagentRig(t, open(t, clock.Now), clock, parent, child,
					[]thread.SubagentOption{thread.ToolPolicy(c.policy(&saw, &mu)...)}, nil)
				turn := r.send(t, "when?")
				if c.approve {
					res, err := turn.Wait(r.ctx)
					if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 {
						t.Fatalf("turn = %+v, %v; want awaiting the subagent call's approval", res, err)
					}
					a := res.ToolApprovals[0]
					if a.Session != r.s.Key() || a.Call.Name != "research" || !strings.Contains(string(a.Call.Args), "ship date") {
						t.Fatalf("approval = %+v; want the parent's call of the subagent", a)
					}
					if kids := r.children(t); len(kids) != 0 {
						t.Fatalf("children before the approval = %v", kids)
					}
					if err := r.st.ToolApproval(a.ID).Approve(r.ctx); err != nil {
						t.Fatal(err)
					}
					threadtest.WaitIdle(t, r.worker)
				}
				if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
					t.Fatalf("turn = %+v, %v", res, err)
				}
				got, _ := resultOf(r.s, "h1")
				if got.Content != c.result || got.IsError != c.isError {
					t.Fatalf("result = %+v, want %q (error %v)", got, c.result, c.isError)
				}
				if kids := r.children(t); len(kids) != c.children {
					t.Fatalf("children = %v, want %d", kids, c.children)
				}
				mu.Lock()
				defer mu.Unlock()
				if c.rule && (len(saw) != 1 || saw[0].name != "research" || !strings.Contains(saw[0].args, `"prompt":"ship date"`)) {
					t.Fatalf("the rule saw %+v; want the parent model's call of the subagent", saw)
				}
				if c.rule {
					if n := auditCount(t, r.s, func(e thread.AuditEntry) bool {
						return e.Kind == thread.AuditDecision && e.Via == thread.ViaRule && e.Tool == "research"
					}); n != 1 {
						t.Fatalf("rule decisions audited in the parent = %d, want 1", n)
					}
				}
			})
		})
	}
}

// A session deny grant on the subagent's name refuses its call, as it
// refuses any tool's: no child is created.
func TestSubagentDenyGrant(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		parent := core.New(wefttest.Script(researchCall("ship date"), wefttest.Say("done")))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("found")}), nil, nil)
		if _, err := r.s.Grant(r.ctx, thread.Grant{Tool: "research", Deny: true, Reason: "no research"}, thread.IdempotencyKey("g1")); err != nil {
			t.Fatal(err)
		}
		turn := r.send(t, "when?")
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if got, _ := resultOf(r.s, "h1"); !got.IsError || !strings.Contains(got.Content, "no research") {
			t.Fatalf("result = %+v, want the grant's refusal", got)
		}
		if kids := r.children(t); len(kids) != 0 {
			t.Fatalf("children = %v, want none", kids)
		}
	})
}

// askedFirstStore holds each wake of a canceled child until the parent's
// model has been asked: the order in which the model reads the call's
// `unknown` before the child's end is known. answerFirstStore forces the
// other one.
type askedFirstStore struct {
	journal.Store
	parent   string
	canceled atomic.Bool
	once     sync.Once
	asked    chan struct{}
}

func (s *askedFirstStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if k.ID != s.parent && m.Kind == engine.RowCancel {
		s.canceled.Store(true) // before the row is there to wake the child
	}
	return s.Store.Offer(ctx, k, m)
}

func (s *askedFirstStore) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	if k.ID != s.parent && s.canceled.Load() {
		select {
		case <-s.asked:
		case <-ctx.Done():
			return journal.Lease{}, ctx.Err()
		}
	}
	return s.Store.Claim(ctx, k, holder, ttl, r)
}

func (s *askedFirstStore) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := s.Store.Append(ctx, k, c, b)
	if err != nil || k.ID != s.parent || !s.canceled.Load() {
		return seqs, at, err
	}
	for _, r := range b.Records {
		if r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent {
			s.once.Do(func() { close(s.asked) })
		}
	}
	return seqs, at, nil
}

// A sync subagent's Timeout is how long the parent waits for the child's
// answer: past it the call ends unknown, the child is canceled and the
// parent's turn goes on. A model that read the unknown keeps it and is told
// of the child's canceled answer after it. When that answer comes before the
// model is asked, the model reads it in the call's place and nothing more.
// In both, what a model was given is how the history starts, for good.
func TestSubagentTimeout(t *testing.T) {
	for _, childFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("childFirst=%v", childFirst), func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) { subagentTimeout(t, open, childFirst) })
		})
	}
}

func subagentTimeout(t *testing.T, open openJournal, childFirst bool) {
	clock := newFakeClock()
	model := wefttest.Script(researchCall("refund 7"), wefttest.Say("gave up"), wefttest.Say("yes"))
	ran := &ranLog{}
	// The child parks on its own tool's approval and never answers.
	childAgent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "c1", Name: "refund", Args: wefttest.Args(refundInput{OrderID: "7"})})), quorumRefundTool(ran, 1))
	child, err := thread.Define("researcher", childAgent)
	if err != nil {
		t.Fatal(err)
	}
	var js journal.Store = &askedFirstStore{Store: open(t, clock.Now), parent: "s1", asked: make(chan struct{})}
	if childFirst {
		js = &answerFirstStore{Store: open(t, clock.Now), parent: "s1", answered: make(chan struct{})}
	}
	r := newSubagentRig(t, js, clock, core.New(model), child,
		[]thread.SubagentOption{thread.ToolPolicy(core.Timeout(time.Hour)), thread.ToolPolicy(core.NoApproval())}, nil)
	turn := r.send(t, "refund it")
	if st := stateNow(turn); st != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v before the deadline, want awaiting its child's approval", st)
	}
	clock.Advance(time.Hour + time.Second)
	threadtest.WaitIdle(t, r.worker)
	if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "gave up" {
		t.Fatalf("turn = %+v, %v", res, err)
	}
	if res, err := r.send(t, "sure?").Wait(r.ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "yes" {
		t.Fatalf("the next turn = %+v, %v", res, err)
	}
	history := mustMessages(t, r.s)
	got, _ := resultOf(r.s, "h1")
	news := 0
	for _, m := range history {
		if m.Role == core.RoleUser && strings.Contains(m.Text(), `(call h1). The subagent has ended since, without a result.`) &&
			strings.Contains(m.Text(), `: "SUBAGENT_CANCELED: `) {
			news++
		}
	}
	if childFirst {
		if !got.IsError || !strings.HasPrefix(got.Content, "SUBAGENT_CANCELED: ") || news != 0 {
			t.Fatalf("result = %+v and %d messages, want the child's end in its place alone", got, news)
		}
	} else if !isUnknown(got) || !strings.Contains(got.Content, "if it still answers, you will be told") || news != 1 {
		t.Fatalf("result = %+v and the child's end told %d times, want the unknown and once", got, news)
	}
	asks := model.Requests()
	if len(asks) != 3 {
		t.Fatalf("%d model calls, want 3", len(asks))
	}
	for i, ask := range asks {
		if n := len(ask.Messages); n > len(history) || !reflect.DeepEqual(ask.Messages, history[:n]) {
			t.Fatalf("model call %d read\n%+v\nthe history is\n%+v", i+1, ask.Messages, history)
		}
	}
}

// The subagent call passes the parent agent's tool middleware, as any
// tool call does: a layer sees it (name and input), and one that answers
// it itself (an error, or a result without calling next) gives the
// call's result, creating no child; such a call reads ended in
// Session.Children, and its child's handle finds no turn. A layer wraps
// only the start of the call: its next returns the SUBAGENT_STARTED
// line, and what it returns after next is not the call's result (the
// child's answer is).
func TestSubagentToolMiddleware(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		var mu sync.Mutex
		var seen, started []string
		audit := func(next core.ToolCaller) core.ToolCaller {
			return func(ctx context.Context, call core.ToolCallPart) (string, error) {
				mu.Lock()
				seen = append(seen, call.Name+" "+string(call.Args))
				mu.Unlock()
				if strings.Contains(string(call.Args), "forbidden") {
					return "", errors.New("POLICY: research on that is off limits")
				}
				if strings.Contains(string(call.Args), "cached") {
					return "from the cache", nil
				}
				out, err := next(ctx, call)
				mu.Lock()
				started = append(started, out)
				mu.Unlock()
				return "MW[" + strings.ToUpper(out) + "]", err
			}
		}
		parent := core.New(wefttest.Script(
			researchCall("ship date"), wefttest.Say("one"),
			researchCall("forbidden topic"), wefttest.Say("two"),
			researchCall("cached topic"), wefttest.Say("three")), core.WrapTools(audit))
		r := newSubagentRig(t, open(t, clock.Now), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("found")}), nil, nil)
		if res, err := r.send(t, "first").Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("first turn = %+v, %v", res, err)
		}
		for _, m := range []string{"second", "third"} {
			if res, err := r.send(t, m).Wait(r.ctx); err != nil || res.State != thread.TurnAnswered {
				t.Fatalf("%s turn = %+v, %v", m, res, err)
			}
		}
		msgs, err := r.s.Messages(r.ctx)
		if err != nil {
			t.Fatal(err)
		}
		var results []core.ToolResultPart
		for _, p := range resultParts(msgs) {
			if p.Name == "research" {
				results = append(results, p)
			}
		}
		if len(results) != 3 || results[0].Content != "found" || !results[1].IsError || results[1].Content != "POLICY: research on that is off limits" ||
			results[2].IsError || results[2].Content != "from the cache" {
			t.Fatalf("results = %+v", results)
		}
		if kids := r.children(t); len(kids) != 1 {
			t.Fatalf("children = %v, want the first call's only", kids)
		}
		mu.Lock()
		defer mu.Unlock()
		if len(seen) != 3 || !strings.HasPrefix(seen[0], `research {"prompt":"ship date"}`) {
			t.Fatalf("middleware saw %q", seen)
		}
		if len(started) != 1 || started[0] != thread.CodeSubagentStarted {
			t.Fatalf("next returned %q, want the SUBAGENT_STARTED line once", started)
		}
		want := []struct {
			state thread.TurnState
			stop  string
		}{
			{thread.TurnAnswered, "found"},
			{thread.TurnFailed, "POLICY: research on that is off limits"},
			{thread.TurnAnswered, "from the cache"},
		}
		// Session.Children lists the three calls in the order of the
		// calls: the two a layer answered have no child, so no definition
		// and no turn to reach.
		var kids []thread.ChildInfo
		for c, err := range r.s.Children(r.ctx) {
			if err != nil {
				t.Fatal(err)
			}
			kids = append(kids, c)
		}
		if len(kids) != 3 {
			t.Fatalf("Children = %+v, want the three calls", kids)
		}
		for i, c := range kids {
			def := ""
			if i == 0 {
				def = "researcher"
			}
			if c.State != want[i].state || c.Result != want[i].stop || c.Definition != def || c.Subagent != "research" {
				t.Fatalf("Children[%d] = %+v, want %s %q, definition %q", i, c, want[i].state, want[i].stop, def)
			}
			turn := r.st.Session(c.Key).Turn(c.Turn)
			res, err := turn.Wait(r.ctx)
			switch {
			case i == 0 && (err != nil || res.State != thread.TurnAnswered):
				t.Fatalf("child turn %d = %+v, %v; want answered", i, res, err)
			case i > 0 && !errors.Is(err, thread.ErrNotFound):
				t.Fatalf("child turn %d of a call a layer answered = %+v, %v; want ErrNotFound", i, res, err)
			}
		}
	})
}

// A child's header flags are its parent's or its own definition's:
// they only tighten. A child of a parent that requires signed decisions
// requires them; so does a child whose own definition requires them
// under a parent that does not.
func TestSubagentFlagsOnlyTighten(t *testing.T) {
	for _, c := range []struct {
		row           string
		parent, child bool
	}{
		{"parent signed", true, false},
		{"child signed", false, true},
		{"neither", false, false},
	} {
		t.Run(c.row, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				clock := newFakeClock()
				var dopts, copts []thread.DefineOption
				if c.parent {
					dopts = append(dopts, thread.RequireSignedDecisions())
				}
				if c.child {
					copts = append(copts, thread.RequireSignedDecisions())
				}
				parent := core.New(wefttest.Script(researchCall("ship date"), wefttest.Say("done")))
				r := newSubagentRig(t, open(t, clock.Now), clock, parent, childDef(t, []wefttest.Step{wefttest.Say("found")}, copts...),
					[]thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())}, dopts, thread.ApproverKeys(testRing(t)))
				r.send(t, "go")
				kids := r.children(t)
				if len(kids) != 1 {
					t.Fatalf("children = %v", kids)
				}
				info, err := r.st.Session(thread.SessionKey{ID: kids[0]}).Info(r.ctx)
				if err != nil {
					t.Fatal(err)
				}
				if want := c.parent || c.child; info.RequireSignedDecisions != want {
					t.Fatalf("child RequireSignedDecisions = %v, want %v", info.RequireSignedDecisions, want)
				}
			})
		})
	}
}

// Two processes: a Worker in A runs the parent and its subagent; a front
// end in B, with ExternalWorkers, sends the message and answers the
// subagent call's approval through its own Storage.
func TestSubagentApprovalAcrossProcesses(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		clock := newFakeClock()
		js := open(t, clock.Now)
		parent := core.New(wefttest.Script(researchCall("ship date"), wefttest.Say("done")))
		r := newSubagentRig(t, js, clock, parent, childDef(t, []wefttest.Step{wefttest.Say("found")}),
			[]thread.SubagentOption{thread.ToolPolicy(core.RequireApproval())}, nil)
		b := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		s := b.Session(r.s.Key())
		turn, err := s.Send(r.ctx, core.User("when?"))
		if err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		res, err := turn.Wait(r.ctx)
		if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != 1 || res.ToolApprovals[0].Call.Name != "research" {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if err := b.ToolApproval(res.ToolApprovals[0].ID).Approve(r.ctx); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.worker)
		if res, err := turn.Wait(r.ctx); err != nil || res.State != thread.TurnAnswered || res.Run.Text() != "done" {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if got, _ := resultOf(s, "h1"); got.Content != "found" {
			t.Fatalf("result = %+v", got)
		}
	})
}

// A child session delegated by code under weft 0.27's predecessor, whose
// agent the parent definition's Agents option named (that option is
// gone), still reads, resumes and finishes: a definition of the child's
// recorded name, bound as a subagent, serves it. The fixture is the
// export of a submitted child parked on its own tool's approval.
func TestAgentsEraChildStillRuns(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	lead := importFixture(t, ctx, st, "testdata/agents-era-lead.jsonl")
	ck := importFixture(t, ctx, st, "testdata/agents-era-child.jsonl")
	ran := &ranLog{}
	child, err := thread.Define("fixture-researcher", core.New(wefttest.Script(wefttest.Say("refunded")), quorumRefundTool(ran, 1)))
	if err != nil {
		t.Fatal(err)
	}
	def, err := thread.Define("fixture-lead", core.New(wefttest.Script()), thread.Subagent("research", "Research.", child, thread.ToolPolicy(core.NoApproval())))
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	threadtest.RunWorker(t, w)
	threadtest.WaitIdle(t, w)
	pend, err := st.Session(ck).ToolApprovals(ctx)
	if err != nil || len(pend) != 1 || pend[0].Parent != lead {
		t.Fatalf("child approvals = %+v, %v", pend, err)
	}
	if err := st.ToolApproval(pend[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, w)
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("ran %v, want the child's call once, approved", got)
	}
	var kids []thread.ChildInfo
	for c, err := range st.Session(lead).Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		kids = append(kids, c)
	}
	if len(kids) != 1 || kids[0].State != thread.TurnAnswered || kids[0].Result != "refunded" || kids[0].StopReason != core.StopEndTurn {
		t.Fatalf("children = %+v", kids)
	}
}
