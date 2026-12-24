package thread_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// gatedDeploy is the agent of the approval examples: its one tool,
// deploy, needs a decision before it runs, which may be a standing one
// (AllowAlways), and the scripted model plays turns.
func gatedDeploy(turns ...wefttest.Step) *core.Agent {
	return deployAgent(core.ToolOptions(core.RequireApproval(), core.AllowAlways()), turns...)
}

// deployAgent plays turns with a deploy tool gated by gate.
func deployAgent(gate core.ToolOption, turns ...wefttest.Step) *core.Agent {
	return core.New(wefttest.Script(turns...),
		core.Tool("deploy", "Deploy the service.",
			func(ctx context.Context, in struct {
				Env string `json:"env"`
			}) (string, error) {
				return "deployed to " + in.Env, nil
			},
			gate), core.Name("assistant"))
}

// deployTo is a model turn asking to deploy to env.
func deployTo(env string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{Name: "deploy", ID: "call_" + env, Args: `{"env":"` + env + `"}`})
}

// settle waits for a turn to come to rest, through every decision
// recorded for it, and returns its run.
func settle(t *thread.Turn) *core.RunResult {
	res, err := t.Wait(context.Background())
	if err != nil {
		fmt.Println("turn failed:", err)
		return nil
	}
	return res.Run
}

// A grant approves future calls without asking: here every deploy whose
// env matches a glob. Grant returns the grant's id at once; its key
// makes a retry the same grant. The grant is a record, so is its
// revocation — after it the same call parks again.
func ExampleSession_Grant() {
	ctx := context.Background()
	agent := gatedDeploy(
		deployTo("staging-eu"), wefttest.Say("Staging is live."),
		deployTo("staging-us"),
	)
	s, stop := served(thread.Memory(), agent)
	defer stop()

	id, err := s.Grant(ctx, thread.Grant{
		Tool: "deploy",
		Args: []thread.Arg{thread.ArgGlob("/env", "staging-*")},
	}, thread.IdempotencyKey("staging-deploys"))
	if err != nil {
		fmt.Println(err)
		return
	}
	t1, _ := s.Send(ctx, core.User("Deploy to staging-eu."))
	fmt.Println("granted:", settle(t1).Text())
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("pending:", len(open))

	if err := s.Revoke(ctx, id); err != nil {
		fmt.Println(err)
		return
	}
	t2, _ := s.Send(ctx, core.User("Deploy to staging-us."))
	settle(t2)
	open, err = s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("pending after the revocation:", len(open))
	// Output:
	// granted: Staging is live.
	// pending: 0
	// pending after the revocation: 1
}

// The flow of one approval: a parked call is a ToolApproval, read from
// the session (ToolApprovals) or told by OnApproval, and its id is
// all a decider needs. Any process with the Storage answers it through
// Storage.ToolApproval(id), as an Actor; WaitApplied returns once the
// session applied the answer. A second, different answer finds the
// approval closed.
func ExampleStorage_ToolApproval() {
	ctx := context.Background()
	st := thread.Memory()
	agent := gatedDeploy(deployTo("prod"), wefttest.Say("Deployed."))
	s, stop := served(st, agent)
	defer stop()
	t1, _ := s.Send(ctx, core.User("Deploy to prod."))
	settle(t1)
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	id := open[0].ID // what a UI, a queue or a link carries

	a := st.ToolApproval(id) // no I/O: a reference by id
	info, err := a.Info(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("open:", info.Call.Name, string(info.Call.Args), info.State)

	if err := a.Approve(ctx, thread.Actor("user:1"), thread.WaitApplied()); err != nil {
		fmt.Println(err)
		return
	}
	info, _ = a.Info(ctx)
	fmt.Println("answered:", info.State, "by", info.DecidedBy)
	fmt.Println("turn:", settle(s.Turn(info.Turn)).Text())

	err = a.Deny(ctx, "second thoughts")
	fmt.Println("closed:", errors.Is(err, thread.ErrApprovalClosed))
	// Output:
	// open: deploy {"env":"prod"} open
	// answered: approved by user:1
	// turn: Deployed.
	// closed: true
}

// The signed flow, for decisions that cross a process boundary: the open
// approval travels to the signing side, which signs a decision over it
// with its own key and no store, and Submit verifies before anything is
// offered. RequireSignedDecisions closes the unsigned door, durably: the
// session's header keeps the rule from Start. The same signed bytes again
// are the same decision; another one over the decided approval finds it
// closed.
func ExampleApproverKey_Sign() {
	ctx := context.Background()
	key := thread.ApproverKey{ID: "ops-2026", Secret: []byte("a secret the session file never sees")}
	ring, err := thread.NewKeyring(key)
	if err != nil {
		fmt.Println(err)
		return
	}
	st := thread.Memory(thread.ApproverKeys(ring))
	agent := gatedDeploy(deployTo("prod"), wefttest.Say("Deployed."))
	s, stop := served(st, agent, thread.RequireSignedDecisions())
	defer stop()
	t1, _ := s.Send(ctx, core.User("Deploy to prod."))
	settle(t1)
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	a := open[0] // travels to the signing side

	err = st.ToolApproval(a.ID).Approve(ctx)
	fmt.Println("unsigned:", errors.Is(err, thread.ErrSignatureRequired))

	signed, err := key.Sign(a, core.ApproveToolCall(a.Call.ID)) // travels back
	if err != nil {
		fmt.Println(err)
		return
	}
	h := st.ToolApproval(signed.ApprovalID)
	if err := h.Submit(ctx, signed, thread.WaitApplied()); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("signed:", settle(s.Turn(a.Turn)).Text())

	fmt.Println("redelivered:", h.Submit(ctx, signed) == nil)
	other, _ := key.Sign(a, core.DenyToolCall(a.Call.ID, "second thoughts"))
	err = h.Submit(ctx, other)
	fmt.Println("decided already:", errors.Is(err, thread.ErrApprovalClosed))
	// Output:
	// unsigned: true
	// signed: Deployed.
	// redelivered: true
	// decided already: true
}

// A tool built with core.RequireApprovers(n) needs approvals from n
// distinct approvers, and only signed ones count: an approver is a key.
// Each approver signs with their own; one key signing twice is still
// one approver.
func Example_quorum() {
	ctx := context.Background()
	k1 := thread.ApproverKey{ID: "key-1", Secret: []byte("key one's sixteen-byte secret")}
	k2 := thread.ApproverKey{ID: "key-2", Secret: []byte("key two's sixteen-byte secret")}
	ring, _ := thread.NewKeyring(k1, k2)

	st := thread.Memory(thread.ApproverKeys(ring))
	agent := deployAgent(core.RequireApprovers(2), deployTo("prod"), wefttest.Say("Deployed."))
	s, w := local(st, agent, thread.RequireSignedDecisions())
	_, _ = s.Send(ctx, core.User("Deploy to prod."))
	_, _ = w.Wake(ctx, s.Key())
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	a := open[0]

	approve := func(k thread.ApproverKey) {
		signed, err := k.Sign(a, core.ApproveToolCall(a.Call.ID))
		if err != nil {
			fmt.Println(err)
			return
		}
		if err := st.ToolApproval(a.ID).Submit(ctx, signed); err != nil {
			fmt.Println(err)
		}
		_, _ = w.Wake(ctx, s.Key())
	}
	approve(k1)
	approve(k1) // the same key again adds nothing
	info, err := st.ToolApproval(a.ID).Info(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("after key-1, twice:", info.State, info.Approved, "of", info.Approvers)
	approve(k2)
	fmt.Println("after key-2:", settle(s.Turn(a.Turn)).Text())
	// Output:
	// after key-1, twice: open [key-1] of 2
	// after key-2: Deployed.
}

// ApprovalExpiry gives every parked call a lifetime, and OnApproval says
// when one parks and when it closes. An approval past its expiry takes no answer: it is
// refused with ErrApprovalExpired and the call is denied as expired,
// which the model sees. (The clock here is the test's, moved by hand.)
func ExampleApprovalExpiry() {
	ctx := context.Background()
	clock := newFakeClock()
	st := thread.Memory(thread.WithClock(clock), thread.OnApproval(func(_ context.Context, a thread.ToolApproval) {
		// Runs from the wake that wrote the change: hand the approval to
		// a queue or a goroutine and return.
		if a.State == thread.ToolApprovalOpen {
			fmt.Println("parked:", a.Call.Name, "expires in:", a.ExpiresAt.Sub(clock.Now()))
			return
		}
		fmt.Println("closed:", a.Call.Name, a.State)
	}))
	agent := gatedDeploy(deployTo("prod"), wefttest.Say("Noted: the request lapsed."))
	s, w := local(st, agent, thread.ApprovalExpiry(time.Hour))
	_, _ = s.Send(ctx, core.User("Deploy to prod."))
	_, _ = w.Wake(ctx, s.Key())
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	a := open[0]

	clock.Advance(2 * time.Hour) // nobody decided in time

	err = st.ToolApproval(a.ID).Approve(ctx)
	fmt.Println("too late:", errors.Is(err, thread.ErrApprovalExpired), errors.Is(err, thread.ErrApprovalClosed))

	// The lapse completed the boundary: the answer row's wake records it
	// and runs the turn on.
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	results := resultParts(msgs)
	fmt.Println("the model saw:", results[len(results)-1].Content)
	info, _ := st.ToolApproval(a.ID).Info(ctx)
	fmt.Println("state:", info.State)
	// Output:
	// parked: deploy expires in: 1h0m0s
	// too late: true true
	// closed: deploy expired
	// the model saw: DENIED: expired: no decision before 2026-10-01T13:00:00Z
	// state: expired
}

// An approval rule on the tool decides what it can before the call
// waits: here a deploy to staging runs at once and anything else is
// left to a person, whose approval then waits like any other. The rule
// runs inside the session's wake, its verdict recorded (Via ViaRule).
func Example_approvalRule() {
	ctx := context.Background()
	rule := core.ApprovalRule(func(_ context.Context, call core.ToolCallPart) core.Verdict {
		if strings.Contains(string(call.Args), `"staging"`) {
			return core.AutoApprove()
		}
		return core.AskApprover() // not the rule's to decide: a person answers
	})
	agent := deployAgent(rule,
		deployTo("staging"), wefttest.Say("Staging is live."),
		deployTo("prod"),
	)
	s, stop := served(thread.Memory(), agent)
	defer stop()
	t1, _ := s.Send(ctx, core.User("Deploy to staging."))
	fmt.Println("staging:", settle(t1).Text())

	t2, _ := s.Send(ctx, core.User("Now prod."))
	settle(t2)
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, a := range open {
		fmt.Println("waiting:", a.Call.Name, string(a.Call.Args))
	}
	// Output:
	// staging: Staging is live.
	// waiting: deploy {"env":"prod"}
}

// ApprovalAudit is the session's approval history from its records, in
// record order: each approval opened, each answer (applied, or kept as
// evidence and why), each close (how, by whom, through what), each grant,
// revocation and grant use.
func ExampleSession_ApprovalAudit() {
	ctx := context.Background()
	st := thread.Memory()
	agent := gatedDeploy(deployTo("prod"), wefttest.Say("Understood."))
	s, stop := served(st, agent)
	defer stop()
	t1, _ := s.Send(ctx, core.User("Deploy to prod."))
	settle(t1)

	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	a := open[0]
	if err := st.ToolApproval(a.ID).Deny(ctx, "change freeze", thread.Actor("user:1"), thread.WaitApplied()); err != nil {
		fmt.Println(err)
		return
	}
	settle(s.Turn(a.Turn))

	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		switch e.Kind {
		case thread.AuditRequested:
			fmt.Println("requested:", e.Tool)
		case thread.AuditDecision:
			fmt.Println("decision:", e.Outcome, "by", e.Actor, "applied", e.Applied)
		case thread.AuditClosed:
			fmt.Println("closed:", e.Outcome, "by", e.Actor, "via", e.Via)
		}
	}
	// Output:
	// requested: deploy
	// decision: deny by user:1 applied true
	// closed: deny by user:1 via user
}

// OnApproval tells a process of each change of the approvals a person
// is asked about, as its Worker writes them: the hook asks a person
// when an approval opens and withdraws the request when it closes. It
// runs after the wake, so a front end that waits reads what it was
// told from a channel; a call the rule decides is never told.
func ExampleOnApproval() {
	ctx := context.Background()
	told := make(chan thread.ToolApproval, 8)
	st := thread.Memory(thread.OnApproval(func(_ context.Context, a thread.ToolApproval) {
		told <- a // keep it short: the hook holds the wake's slot
	}))
	rule := core.ApprovalRule(func(_ context.Context, call core.ToolCallPart) core.Verdict {
		if strings.Contains(string(call.Args), `"staging"`) {
			return core.AutoApprove()
		}
		return core.AskApprover()
	})
	agent := deployAgent(rule,
		deployTo("staging"), wefttest.Say("Staging is live."),
		deployTo("prod"), wefttest.Say("Deployed."),
	)
	s, stop := served(st, agent)
	defer stop()
	t1, _ := s.Send(ctx, core.User("Deploy to staging."))
	fmt.Println("staging:", settle(t1).Text())

	t2, _ := s.Send(ctx, core.User("Now prod."))
	a := <-told
	fmt.Println("ask a person:", a.State, a.Call.Name, string(a.Call.Args))
	if err := st.ToolApproval(a.ID).Approve(ctx, thread.Actor("user:1")); err != nil {
		fmt.Println(err)
		return
	}
	a = <-told
	fmt.Println("withdraw the request:", a.State, "by", a.DecidedBy)
	fmt.Println("prod:", settle(t2).Text())
	// Output:
	// staging: Staging is live.
	// ask a person: open deploy {"env":"prod"}
	// withdraw the request: approved by user:1
	// prod: Deployed.
}
