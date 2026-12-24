package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Each parked call of a turn is its own approval, answered through its
// handle: approve one, correct another's arguments (the edit approves
// the corrected call), and resolve a third with a result computed
// outside the process. Once every call of the boundary is answered the
// turn continues.
func ExampleToolApprovalHandle_Edit() {
	ctx := context.Background()
	agent := gatedDeploy(
		wefttest.ToolCalls(
			wefttest.Call{Name: "deploy", ID: "call_a", Args: `{"env":"staging"}`},
			wefttest.Call{Name: "deploy", ID: "call_b", Args: `{"env":"prod"}`},
			wefttest.Call{Name: "deploy", ID: "call_c", Args: `{"env":"dev"}`},
		),
		wefttest.Say("All three handled."),
	)
	st := thread.Memory()
	s, stop := served(st, agent)
	defer stop()
	turn, _ := s.Send(ctx, core.User("Deploy everywhere."))
	settle(turn)

	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, a := range open {
		h := st.ToolApproval(a.ID)
		switch a.Call.ID {
		case "call_a":
			err = h.Approve(ctx)
		case "call_b":
			err = h.Edit(ctx, json.RawMessage(`{"env":"canary"}`))
		case "call_c":
			err = h.Resolve(ctx, "dev is deployed by CI")
		}
		if err != nil {
			fmt.Println(err)
			return
		}
	}
	fmt.Println(settle(turn).Text())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, p := range resultParts(msgs) {
		fmt.Println(p.CallID, "->", p.Content)
	}
	// Output:
	// All three handled.
	// call_a -> deployed to staging
	// call_b -> EDITED: the call ran with the arguments {"env":"canary"}
	// deployed to canary
	// call_c -> dev is deployed by CI
}

// ApproveAlways approves the call and grants the same tool with the same
// arguments for the future: the next identical call runs without asking,
// and the grant counts its uses.
func ExampleToolApprovalHandle_ApproveAlways() {
	ctx := context.Background()
	agent := gatedDeploy(deployTo("staging"), wefttest.Say("Deployed."), deployTo("staging"), wefttest.Say("Deployed again."))
	st := thread.Memory()
	s, stop := served(st, agent)
	defer stop()
	t1, _ := s.Send(ctx, core.User("Deploy to staging."))
	settle(t1)
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := st.ToolApproval(open[0].ID).ApproveAlways(ctx); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(settle(t1).Text())

	t2, _ := s.Send(ctx, core.User("Once more."))
	text := settle(t2).Text()
	open, err = s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(text, "pending:", len(open))
	grants, err := s.Grants(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, g := range grants {
		fmt.Println("grant:", g.Grant.Tool, "uses:", g.Uses, "by:", g.ActorKind)
	}
	// Output:
	// Deployed.
	// Deployed again. pending: 0
	// grant: deploy uses: 1 by: user
}

// Session grants are the standing policy, kept with the session: here
// staging deploys are allowed by prefix and prod is a standing refusal,
// matched on the exact argument. Any deny beats any allow. The audit
// trail names the grant that decided each call.
func ExampleGrant() {
	ctx := context.Background()
	agent := gatedDeploy(deployTo("staging-eu"), deployTo("prod"), wefttest.Say("Staging done; prod refused."))
	s, stop := served(thread.Memory(), agent)
	defer stop()
	names := map[string]string{}
	for key, g := range map[string]thread.Grant{
		"staging-ok": {Tool: "deploy", Args: []thread.Arg{thread.ArgPrefix("/env", "staging-")}},
		"no-prod": {Tool: "deploy", Deny: true, Reason: "prod needs a change ticket",
			Args: []thread.Arg{thread.ArgEquals("/env", "prod")}},
	} {
		id, err := s.Grant(ctx, g, thread.IdempotencyKey(key))
		if err != nil {
			fmt.Println(err)
			return
		}
		names[id] = key
	}
	turn, _ := s.Send(ctx, core.User("Deploy staging-eu, then prod."))
	fmt.Println(settle(turn).Text())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, p := range resultParts(msgs) {
		fmt.Println(p.Content)
	}
	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Kind == thread.AuditGrantUse {
			fmt.Println("grant:", names[e.GrantID], e.Outcome)
		}
	}
	// Output:
	// Staging done; prod refused.
	// deployed to staging-eu
	// DENIED: prod needs a change ticket
	// grant: staging-ok approve
	// grant: no-prod deny
}

// Submit verifies a signed decision under the Storage's keyring
// (ApproverKeys) before anything is offered: one signed with a secret
// the ring does not hold for its key id is refused, nothing recorded.
func ExampleToolApprovalHandle_Submit() {
	ctx := context.Background()
	ops := thread.ApproverKey{ID: "ops", Secret: []byte("the ops team's sixteen-byte key")}
	ring, _ := thread.NewKeyring(ops)
	st := thread.Memory(thread.ApproverKeys(ring))
	s, stop := served(st, gatedDeploy(deployTo("prod"), wefttest.Say("Deployed.")), thread.RequireSignedDecisions())
	defer stop()
	turn, _ := s.Send(ctx, core.User("Deploy to prod."))
	settle(turn)
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	a := open[0]
	h := st.ToolApproval(a.ID)

	forger := thread.ApproverKey{ID: "ops", Secret: []byte("not the real key at all")}
	forged, _ := forger.Sign(a, core.ApproveToolCall(a.Call.ID))
	fmt.Println("forged:", errors.Is(h.Submit(ctx, forged), thread.ErrBadSignature))

	sd, err := ops.Sign(a, core.ApproveToolCall(a.Call.ID))
	if err != nil {
		fmt.Println(err)
		return
	}
	if err := h.Submit(ctx, sd); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(settle(turn).Text())
	// Output:
	// forged: true
	// Deployed.
}

// The approval trail's channels and no-verdict outcomes: a rule that
// asks for a person leaves evidence beside the wait (Via ViaRule, never
// applied, outcome "declined"), and the call parks for a person to
// decide.
func ExampleViaRule() {
	ctx := context.Background()
	ask := core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict { return core.AskApprover() })
	s, stop := served(thread.Memory(), deployAgent(ask, deployTo("prod")))
	defer stop()
	turn, _ := s.Send(ctx, core.User("Deploy to prod."))
	settle(turn)
	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Via == thread.ViaRule && e.Outcome == "declined" {
			fmt.Println("rule asked for a person, applied:", e.Applied)
		}
	}
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("parked:", len(open))
	// Output:
	// rule asked for a person, applied: false
	// parked: 1
}
