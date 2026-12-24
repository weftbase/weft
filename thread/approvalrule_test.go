package thread_test

import (
	"bytes"
	"context"
	"maps"
	"os"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// ruledRefund is a "refund" tool under an approval rule answering
// verdict, "always" allowed, logging the Approved flag of each run and counting the
// rule's asks.
func ruledRefund(ran *ranLog, asked *atomic.Int32, verdict core.Verdict) *core.ToolDef {
	return core.Tool("refund", "Refund an order.",
		func(ctx context.Context, in refundInput) (string, error) {
			c, _ := core.CallFromContext(ctx)
			ran.add(c.Approved)
			return "refunded " + in.OrderID, nil
		},
		core.ApprovalRule(func(_ context.Context, call core.ToolCallPart) core.Verdict {
			asked.Add(1)
			return verdict
		}), core.AllowAlways())
}

// ruleAgent is quorumAgent whose "refund" tool has the approval rule
// rule.
func ruleAgent(n int, rule func(context.Context, core.ToolCallPart) core.Verdict, turns ...wefttest.Step) (*core.Agent, *ranLog) {
	ran := &ranLog{}
	refund := core.Tool("refund", "Refund an order.",
		func(ctx context.Context, in refundInput) (string, error) {
			c, _ := core.CallFromContext(ctx)
			ran.add(c.Approved)
			return "refunded " + in.OrderID, nil
		},
		core.ApprovalRule(rule), core.RequireApprovers(n))
	return core.New(wefttest.Script(turns...), core.Name("approvals-test"), refund), ran
}

// requestedOf is the ids of the calls the turn's events announce as
// waiting for a person (ToolApprovalRequested), read once the turn
// ended.
func requestedOf(t *testing.T, ctx context.Context, turn *thread.Turn) []string {
	t.Helper()
	var out []string
	for e, err := range turn.Events(ctx) {
		if err != nil {
			t.Fatalf("Events: %v", err)
		}
		if r, ok := e.Event.(core.ToolApprovalRequested); ok {
			out = append(out, r.Call.ID)
		}
	}
	return out
}

// Every way a session dispatches a call runs it through its tool's
// approval rule, for each of the three verdicts, on memory and SQLite:
// a turn's call, the parallel calls of one step, and a call of the step
// after one a person decided (a pool child's call: pool's
// TestChildDecidesAlikeInProcessAndUnderWorker). AutoApprove runs the
// call Approved and AutoDeny refuses it ("DENIED: <reason>"), both
// asking nobody (no ToolApprovalRequested, nothing pending) and both
// audited as a decision Via ViaRule, its Actor the tool; AskApprover
// leaves the call waiting for a person, the rule's evidence
// ("declined", Via ViaRule) beside the wait.
func TestApprovalRuleDispatchPaths(t *testing.T) {
	type path struct {
		name  string
		turns func() []wefttest.Step
		// before answers what the session asks before the ruled call
		// (the first step's person-gated call), nil when nothing.
		before func(t *testing.T, ctx context.Context, s *thread.Session) *thread.Turn
		calls  int
	}
	refund := func(id string) wefttest.Call {
		return wefttest.Call{Name: "refund", ID: id, Args: `{"order_id":"` + id + `"}`}
	}
	paths := []path{
		{"a turn's call", func() []wefttest.Step {
			return []wefttest.Step{wefttest.ToolCalls(refund("c1")), wefttest.Say("done")}
		}, nil, 1},
		{"parallel calls of one step", func() []wefttest.Step {
			return []wefttest.Step{wefttest.ToolCalls(refund("c1"), refund("c2")), wefttest.Say("done")}
		}, nil, 2},
		{"the step after a person's decision", func() []wefttest.Step {
			return []wefttest.Step{
				wefttest.ToolCalls(wefttest.Call{Name: "note", ID: "n1", Args: `{}`}),
				wefttest.ToolCalls(refund("c1")), wefttest.Say("done"),
			}
		}, func(t *testing.T, ctx context.Context, s *thread.Session) *thread.Turn {
			turn, pend := parkSend(t, ctx, s, "refund it")
			if len(pend) != 1 || pend[0].Call.ID != "n1" {
				t.Fatalf("pending %+v, want the note", pend)
			}
			if err := thread.StorageOf(s).ToolApproval(pend[0].ID).Approve(ctx); err != nil {
				t.Fatal(err)
			}
			return turn
		}, 1},
	}
	verdicts := []struct {
		name    string
		verdict core.Verdict
	}{
		{"approve", core.AutoApprove()},
		{"deny", core.AutoDeny("over the limit")},
		{"ask", core.AskApprover()},
	}
	for _, p := range paths {
		for _, v := range verdicts {
			t.Run(p.name+"/"+v.name, func(t *testing.T) {
				eachJournal(t, func(t *testing.T, open openJournal) {
					ctx := t.Context()
					st := over(t, open(t, time.Now))
					ran, asked := &ranLog{}, &atomic.Int32{}
					note := core.Tool("note", "Note.", func(context.Context, struct{}) (string, error) { return "noted", nil }, core.RequireApproval())
					agent := core.New(wefttest.Script(p.turns()...), core.Name("rule-paths"), ruledRefund(ran, asked, v.verdict), note)
					s := mustCreate(t, ctx, st, agent)
					var turn *thread.Turn
					if p.before != nil {
						turn = p.before(t, ctx, s)
					} else {
						var err error
						if turn, err = s.Send(ctx, core.User("refund it")); err != nil {
							t.Fatal(err)
						}
					}
					res, err := turn.Wait(ctx)
					if int(asked.Load()) != p.calls {
						t.Fatalf("rule asked %d times, want %d", asked.Load(), p.calls)
					}
					var rule []thread.AuditEntry
					for _, e := range audit(t, s) {
						if e.Kind == thread.AuditDecision && e.Via == thread.ViaRule {
							rule = append(rule, e)
						}
					}
					if len(rule) != p.calls || rule[0].Actor != "refund" || rule[0].Tool != "refund" {
						t.Fatalf("rule rows %+v", rule)
					}
					if v.name == "ask" {
						if err != nil || res.State != thread.TurnAwaitingApproval || len(res.ToolApprovals) != p.calls ||
							rule[0].Outcome != "declined" || rule[0].Applied || len(ran.snapshot()) != 0 {
							t.Fatalf("ask: %v, %+v, rows %+v, ran %v", err, res, rule, ran.snapshot())
						}
						return
					}
					if err != nil || res.State != thread.TurnAnswered || !rule[0].Applied || len(mustPending(t, s)) != 0 {
						t.Fatalf("turn %v %+v, rows %+v", err, res, rule)
					}
					if got := slices.DeleteFunc(requestedOf(t, ctx, turn), func(id string) bool { return id == "n1" }); len(got) != 0 {
						t.Fatalf("ToolApprovalRequested for %v: a rule's verdict asks nobody", got)
					}
					r, _ := resultOf(s, "c1")
					switch v.name {
					case "approve":
						if r.Content != "refunded c1" || len(ran.snapshot()) != p.calls || slices.Contains(ran.snapshot(), false) {
							t.Fatalf("result %+v, ran %v", r, ran.snapshot())
						}
					case "deny":
						if r.Content != "DENIED: over the limit" || !r.IsError || len(ran.snapshot()) != 0 {
							t.Fatalf("result %+v, ran %v", r, ran.snapshot())
						}
					}
				})
			})
		}
	}
}

// fixtureStorage is a memory Storage whose clock stands a minute after
// the era fixtures were written, so their approvals are still open.
func fixtureStorage() *thread.Storage {
	return thread.Memory(thread.WithClock(threadtest.NewClock(time.Date(2026, 12, 16, 1, 43, 6, 0, time.UTC))))
}

// importFixture imports the export at path into st and returns the
// session.
func importFixture(t *testing.T, ctx context.Context, st *thread.Storage, path string) thread.SessionKey {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	k, err := st.Import(ctx, bytes.NewReader(b))
	if err != nil {
		t.Fatalf("Import: %v", err)
	}
	return k
}

// A session the session-wide Approver of the 0.26 line decided in (its
// export written by the 0.26 line: one call it approved, one it declined)
// still reads, folds and is answered: its audit rows keep Via
// "approver", the approved call is no approval a person was asked
// about, and the declined one waits; approving it runs it and ends the
// turn. New verdicts write ViaRule (TestApprovalRuleDispatchPaths).
func TestApproverRecordsStillRead(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	k := importFixture(t, ctx, st, "testdata/approver-era.jsonl")
	ran := &ranLog{}
	s := mustOpen(t, ctx, st, k.ID, core.New(wefttest.Script(wefttest.Say("done")), core.Name("fixture-approver"), quorumRefundTool(ran, 1)))
	var rows []string
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision {
			rows = append(rows, string(e.Outcome)+"/"+e.Via+"/"+string(e.Actor))
		}
	}
	if want := []string{"approve/approver/thread", "declined/approver/"}; !slices.Equal(rows, want) {
		t.Fatalf("decision rows %v, want %v", rows, want)
	}
	pend := mustPending(t, s)
	if len(pend) != 1 || pend[0].Call.ID != "c2" {
		t.Fatalf("pending %+v, want c2 alone", pend)
	}
	if err := st.ToolApproval(pend[0].ID).Approve(ctx, thread.WaitApplied()); err != nil {
		t.Fatal(err)
	}
	turn := s.Turn(pend[0].Turn)
	if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("turn %v %+v", err, res)
	}
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("ran %v, want c2 once, Approved", got)
	}
	if got := requestedOf(t, ctx, turn); !slices.Equal(got, []string{"c2"}) {
		t.Fatalf("ToolApprovalRequested for %v, want c2 alone: the Approver's approval asked nobody", got)
	}
}

// A call a tool middleware parked before weft 0.27 (its wait's source
// "middleware", after the attempt's input_required result) still reads,
// folds and is answered: it waits for a person, and approving it runs
// it, Approved.
func TestMiddlewareParkedRecordsStillRead(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	k := importFixture(t, ctx, st, "testdata/middleware-park-era.jsonl")
	var ran atomic.Int32
	refund := core.Tool("refund", "Refund an order.", func(ctx context.Context, in refundInput) (string, error) {
		if c, _ := core.CallFromContext(ctx); c.Approved {
			ran.Add(1)
		}
		return "refunded " + in.OrderID, nil
	}, core.NoApproval())
	agent := core.New(wefttest.Script(wefttest.Say("done")), core.Name("fixture-mw"), refund)
	s := mustOpen(t, ctx, st, k.ID, agent)
	pend := mustPending(t, s)
	if len(pend) != 1 || pend[0].Call.ID != "c1" || pend[0].State != thread.ToolApprovalOpen {
		t.Fatalf("pending %+v, want c1 waiting", pend)
	}
	if err := st.ToolApproval(pend[0].ID).Approve(ctx, thread.WaitApplied()); err != nil {
		t.Fatal(err)
	}
	turn := s.Turn(pend[0].Turn)
	if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered || ran.Load() != 1 {
		t.Fatalf("turn %v %+v, ran %d", err, res, ran.Load())
	}
	if r, _ := resultOf(s, "c1"); !strings.HasPrefix(r.Content, "refunded 7") {
		t.Fatalf("result %+v", r)
	}
}

// A rule's ctx carries what the call's tool handler's carries about its
// run: the session (SessionFromContext) and the run metadata, the
// session's and the turn's identity among it.
func TestApprovalRuleContextIsTheTools(t *testing.T) {
	ctx := context.Background()
	var ruleSession, toolSession *thread.Session
	var ruleMeta, toolMeta map[string]string
	refund := core.Tool("refund", "Refund an order.", func(ctx context.Context, _ refundInput) (string, error) {
		toolSession, toolMeta = thread.SessionFromContext(ctx), core.MetadataFromContext(ctx)
		return "refunded", nil
	}, core.ApprovalRule(func(ctx context.Context, _ core.ToolCallPart) core.Verdict {
		ruleSession, ruleMeta = thread.SessionFromContext(ctx), core.MetadataFromContext(ctx)
		return core.AutoApprove()
	}))
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o-1"}`}), wefttest.Say("done")),
		core.Name("approvals-test"), refund)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	talk(t, s, "refund it")
	if ruleSession == nil || toolSession == nil || ruleSession.Key() != s.Key() || toolSession.Key() != s.Key() {
		t.Fatalf("rule session %v, tool session %v, want %v", ruleSession, toolSession, s.Key())
	}
	if ruleMeta["weft.session.id"] != s.Key().ID || ruleMeta["weft.turn"] == "" || !maps.Equal(ruleMeta, toolMeta) {
		t.Fatalf("rule metadata %v, tool metadata %v; want the same run metadata", ruleMeta, toolMeta)
	}
}

// A session allow grant decides a call whose rule asked for a person:
// the call runs at once, asking nobody, and the rule's answer is in the
// audit beside the grant's use. On memory and SQLite.
func TestAllowGrantAfterTheRuleAsked(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		st := over(t, open(t, time.Now))
		var asked atomic.Int32
		ran := &ranLog{}
		agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o-1"}`}), wefttest.Say("done")),
			core.Name("approvals-test"), ruledRefund(ran, &asked, core.AskApprover()))
		s := mustCreate(t, ctx, st, agent)
		if _, err := s.Grant(ctx, thread.Grant{Tool: "refund"}, thread.IdempotencyKey("g1")); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, core.User("refund it"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		if asked.Load() != 1 || len(ran.snapshot()) != 1 || len(requestedOf(t, ctx, turn)) != 0 {
			t.Fatalf("asked %d, ran %d, requested %v; want the grant to decide, nobody asked", asked.Load(), len(ran.snapshot()), requestedOf(t, ctx, turn))
		}
		var kinds []string
		for e, err := range s.ApprovalAudit(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			kinds = append(kinds, string(e.Kind)+":"+string(e.Outcome)+":"+e.Via)
		}
		if got := strings.Join(kinds, " "); !strings.Contains(got, "decision:declined:rule") || !strings.Contains(got, "grant_use:approve:grant") {
			t.Fatalf("audit %s, want the rule's declined evidence and the grant's use", got)
		}
	})
}

// An OnApproval notification is at most once: one lost (the hook's
// process died) leaves an approval nobody was told of. An operator's
// sweep finds it with what Storage offers: list the namespace's
// sessions and read each one's open approvals.
func TestSweepFindsAnApprovalWhoseNotificationWasLost(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"o-1"}`}), wefttest.Say("done"))
	_, pend := parkSend(t, ctx, mustCreate(t, ctx, st, agent), "refund it") // no OnApproval: the notice is lost
	mustCreate(t, ctx, st, agent)                                           // a session with nothing open

	// The sweep, as an operator writes it:
	var found []string
	for info, err := range st.Sessions(ctx, thread.SessionQuery{}) {
		if err != nil {
			t.Fatal(err)
		}
		open, err := st.Session(info.Key).ToolApprovals(ctx)
		if err != nil {
			t.Fatal(err)
		}
		for _, a := range open {
			found = append(found, a.ID)
		}
	}
	if len(found) != 1 || found[0] != pend[0].ID {
		t.Fatalf("sweep found %v, want %v", found, pend[0].ID)
	}
}
