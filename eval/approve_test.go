package eval

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// decided lists the approvals of a turn: tool, how it closed, who signed.
func (p *played) decided(turn int) string {
	var out []string
	for _, a := range p.turns[turn].approvals {
		s := fmt.Sprintf("%s%s %s by %d", a.Call.Name, a.Call.Args, a.State, len(a.Approved))
		if a.Parent.ID != "" {
			s = "subagent:" + s
		}
		out = append(out, s)
	}
	return strings.Join(out, ", ")
}

// The case decides every call of a tool, with as many people as the tool
// needs, in the session and in its subagents; the records hold signed
// decisions only.
func TestTrialApprovals(t *testing.T) {
	const refund = `{"order":7,"amount":1}`
	pay := `"tools": {"refund": [{"result": "paid"}]}, "turns": [{"user": "Go", "approvals": {"refund": %s}, ` + anyCheck + `}]`
	agent := func(rule core.ToolOption, opts ...thread.DefineOption) (*thread.Definition, *wefttest.Model) {
		m := wefttest.Script(call1("refund", refund), wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: refund}, wefttest.Call{Name: "refund", Args: refund}), wefttest.Say("Done."))
		return must(thread.Define("desk", core.New(m, tool[refundIn]("refund", rule), tool[orderID]("delete_order")), opts...)), m
	}
	for name, tc := range map[string]struct {
		rule     core.ToolOption
		opts     []thread.DefineOption
		decision string
		decided  string
		people   int
		calls    int
		reads    string
	}{
		"one approver":    {core.RequireApproval(), nil, `"approve"`, "refund" + refund + " approved by 1", 1, 3, "paid"},
		"three approvers": {core.RequireApprovers(3), nil, `"approve"`, "refund" + refund + " approved by 3", 3, 3, "paid"},
		"signed only":     {core.RequireApproval(), []thread.DefineOption{thread.RequireSignedDecisions()}, `"approve"`, "refund" + refund + " approved by 1", 1, 3, "paid"},
		"denied":          {core.RequireApprovers(2), nil, `{"deny": "too much"}`, "refund" + refund + " denied by 0", 1, 0, "too much"},
		"denied, no word": {core.RequireApproval(), nil, `"deny"`, "refund" + refund + " denied by 0", 1, 0, "DENIED"},
	} {
		t.Run(name, func(t *testing.T) {
			def, m := agent(tc.rule, tc.opts...)
			p := playCase(t, def, noFakes, fmt.Sprintf(pay, tc.decision))
			p.wants(t, TrialPassed, false)
			if got, want := p.decided(0), strings.Join([]string{tc.decided, tc.decided, tc.decided}, ", "); got != want {
				t.Errorf("decided: %s\nwant %s", got, want)
			}
			if n := len(p.turns[0].calls); n != tc.calls || p.turns[0].waits != nil {
				t.Errorf("%d calls were answered; want %d; waits %+v", n, tc.calls, p.turns[0].waits)
			}
			msgs := m.LastRequest().Messages
			if res := msgs[len(msgs)-1].Content[0].(core.ToolResultPart); !strings.Contains(res.Content, tc.reads) {
				t.Errorf("the model read %+v", res)
			}
			signed := 0
			for e, err := range p.session.ApprovalAudit(t.Context()) {
				if err != nil {
					t.Fatal(err)
				}
				if e.Kind == thread.AuditDecision {
					signed++
					if !e.Signed {
						t.Errorf("an unsigned decision: %+v", e)
					}
				}
			}
			if signed != 3*tc.people {
				t.Errorf("%d decisions were sent; want %d", signed, 3*tc.people)
			}
		})
	}
	t.Run("subagent", func(t *testing.T) {
		for _, opts := range [][]thread.SubagentOption{{thread.ToolPolicy(core.NoApproval())}, {thread.Async(), thread.ToolPolicy(core.NoApproval())}} {
			research := must(thread.Define("research", core.New(wefttest.Script(call1("refund", refund), wefttest.Say("Paid.")), tool[refundIn]("refund", core.RequireApprovers(2)))))
			def := must(thread.Define("desk", core.New(modelFunc(func(_ context.Context, req core.ModelRequest) wefttest.Step {
				if len(req.Messages) == 1 {
					return call1("research", `{"prompt":"Pay."}`)
				}
				return wefttest.Say("Done.")
			}), tool[orderID]("delete_order")), thread.Subagent("research", "Pays.", research, opts...)))
			p := playCase(t, def, noFakes, fmt.Sprintf(pay, `"approve"`))
			p.wants(t, TrialPassed, false)
			if got, want := p.decided(0), "subagent:refund"+refund+" approved by 2"; got != want {
				t.Errorf("decided: %s, want %s", got, want)
			}
			if got, want := p.did(0), "subagent:refund"+refund+`=paid start:research{"prompt":"Pay."}=Paid.`; got != want {
				t.Errorf("the calls are %s\nwant %s", got, want)
			}
		}
	})
}

// Without a decision the turn stays waiting: that is what the last turn may
// want, else it is a failure. A decision that no call used is one too.
func TestTrialWaits(t *testing.T) {
	const refund = `{"order":9,"amount":1}`
	agent := func(steps ...wefttest.Step) (*thread.Definition, *wefttest.Model) {
		m := wefttest.Script(append(steps, wefttest.Say("x"), wefttest.Say("y"))...)
		return must(thread.Define("desk", core.New(m, tool[refundIn]("refund", core.RequireApproval()), tool[refundIn]("credit", core.RequireApproval()), tool[orderID]("delete_order")))), m
	}
	both := wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: refund}, wefttest.Call{Name: "credit", Args: refund})
	fakes := func(tr *Trial) {
		for _, name := range []string{"refund", "credit"} {
			tr.Fake(name, func(context.Context, json.RawMessage) (string, error) { return "ok", nil })
		}
	}
	for name, tc := range map[string]struct {
		steps  []wefttest.Step
		body   string
		state  string
		reason []string
		asked  int // model calls
		did    string
	}{
		"wanted": {[]wefttest.Step{both}, `"turns": [{"user": "Go", "checks": {"waits_for": [{"tool": "refund"}, {"tool": "credit"}]}}]`, TrialPassed, nil, 1, ""},
		"one is decided": {[]wefttest.Step{both}, `"turns": [{"user": "Go", "approvals": {"refund": "approve"}, "checks": {"waits_for": [{"tool": "credit"}]}}]`,
			TrialPassed, nil, 1, "refund" + refund + "=ok"},
		"not wanted": {[]wefttest.Step{both}, `"turns": [{"user": "Go", ` + anyCheck + `}, {"user": "More"}]`,
			TrialFailed, []string{"turn 1: waits for approval of credit, refund, and the case gives no decision"}, 1, ""},
		"twice, and no checks": {[]wefttest.Step{wefttest.Say("a"), wefttest.ToolCalls(wefttest.Call{Name: "refund", Args: refund}, wefttest.Call{Name: "refund", Args: refund})}, `"turns": [{"user": "Go", ` + anyCheck + `}, {"user": "More"}]`,
			TrialFailed, []string{"turn 2: waits for approval of refund, and the case gives no decision"}, 2, ""},
		"unused": {nil, `"turns": [{"user": "Go", "approvals": {"refund": "approve", "credit": "deny"}, ` + anyCheck + `}, {"user": "More"}]`,
			TrialFailed, []string{"turn 1: credit did not ask for approval", "turn 1: refund did not ask for approval"}, 1, ""},
	} {
		t.Run(name, func(t *testing.T) {
			def, m := agent(tc.steps...)
			p := playCase(t, def, fakes, tc.body)
			p.wants(t, tc.state, false, tc.reason...)
			if n := len(m.Requests()); n != tc.asked || p.did(0) != tc.did || name != "twice, and no checks" && len(p.turns) != 1 {
				t.Errorf("%d model calls, %d turns, did %q", n, len(p.turns), p.did(0))
			}
			if len(tc.steps) != 1 {
				return
			}
			if n := len(p.turns[0].waits) + len(p.turns[0].approvals); n != 2 {
				t.Errorf("%d approvals: %+v", n, p.turns[0])
			}
			if r := p.turns[0].runs[0]; r.State != thread.TurnAwaitingApproval || len(r.Run.Steps[0].ToolCalls) != 2 {
				t.Errorf("the run is %+v", r)
			}
		})
	}
}

// An approval that expires while a subagent still works was decided by
// nobody: the trial says so, and is broken.
func TestTrialApprovalExpires(t *testing.T) {
	for _, decision := range []string{`"approvals": {"refund": "approve"}, `, ""} {
		synctest.Test(t, func(t *testing.T) {
			research := must(thread.Define("research", core.New(modelFunc(func(ctx context.Context, _ core.ModelRequest) wefttest.Step {
				select {
				case <-time.After(2 * time.Minute):
				case <-ctx.Done():
				}
				return wefttest.Say("Found.")
			}))))
			m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research", Args: `{"prompt":"x"}`}, wefttest.Call{Name: "refund", Args: `{"order":3,"amount":1}`}), wefttest.Say("Done."))
			def := must(thread.Define("desk", core.New(m, tool[refundIn]("refund", core.RequireApproval()), tool[orderID]("delete_order")),
				thread.Subagent("research", "R.", research, thread.Async(), thread.ToolPolicy(core.NoApproval())), thread.ApprovalExpiry(time.Minute)))
			p := playCase(t, def, noFakes, `"tools": {"refund": [{"result": "paid"}]}, "turns": [{"user": "Go", `+decision+anyCheck+`}]`)
			p.wants(t, TrialBroken, true, "turn 1 could not be played: the approval of refund expired while a subagent still worked, before the case could decide it")
		})
	}
}

// A subagent that waits for the slot of one that waits for a person has no
// session yet.
func TestTrialSubagentWaitsForASlot(t *testing.T) {
	research := must(thread.Define("research", core.New(modelFunc(func(context.Context, core.ModelRequest) wefttest.Step {
		return call1("refund", `{"order":3,"amount":1}`)
	}), tool[refundIn]("refund", core.RequireApproval()))))
	start := wefttest.Call{Name: "research", Args: `{"prompt":"x"}`}
	def := must(thread.Define("desk", core.New(wefttest.Script(wefttest.ToolCalls(start, start), wefttest.Say("Done.")), tool[orderID]("delete_order")), thread.Subagent("research", "R.", research, thread.Async(), thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(1)))
	p := playCase(t, def, noFakes, `"turns": [{"user": "Go", "checks": {"waits_for": [{"tool": "refund"}]}}]`)
	p.wants(t, TrialPassed, false)
	if len(p.turns[0].waits) != 1 || len(p.turns[0].runs) != 2 || len(p.turns[0].calls) != 1 {
		t.Errorf("the turn is %+v", p.turns[0])
	}
}
