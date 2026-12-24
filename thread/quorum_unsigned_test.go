package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// J14: under a quorum of 2 only signed approvals count, so an
// unsigned approve, edit, resolve or resolve_error could never decide
// the request: Decide refuses it with ErrSignatureRequired and records
// nothing. An unsigned deny still decides (deny wins).
func TestQuorumRefusesUnsignedDecision(t *testing.T) {
	ctx := context.Background()
	for _, d := range []answer{
		approveCall("call_1"),
		editCall("call_1", json.RawMessage(`{"order_id":"2"}`)),
		resolveCall("call_1", "by hand"),
		resolveErrorCall("call_1", "by hand"),
	} {
		t.Run(string(d.Kind), func(t *testing.T) {
			agent, ran := quorumAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}), wefttest.Say("x"))
			s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent)
			parkSend(t, ctx, s, "refund it")
			before := len(mustEntries(t, s))
			if tu, err := decideAll(ctx, s, bind(s, d)); !errors.Is(err, thread.ErrSignatureRequired) || tu != nil {
				t.Fatalf("unsigned %s under a quorum of 2 = %v, %v; want ErrSignatureRequired", d.Kind, tu, err)
			}
			idle(t, ctx, s)
			if len(mustPending(t, s)) != 1 || len(mustEntries(t, s)) != before {
				t.Fatalf("refused %s: pending %d, entries %d → %d", d.Kind, len(mustPending(t, s)), before, len(mustEntries(t, s)))
			}
			finish(t, decide(t, ctx, s, denyCall("call_1", "no")))
			if len(mustPending(t, s)) != 0 || len(ran.snapshot()) != 0 {
				t.Fatalf("unsigned deny: pending %d, ran %v", len(mustPending(t, s)), ran.snapshot())
			}
		})
	}
}

// Only a signed approval counts toward a quorum above one, so NewWorker
// refuses to serve a definition with such a tool, a subagent's ToolPolicy
// included, on a Storage that can verify none, and registers nothing.
// One approver needs no signature, and a Storage with a key serves them
// all.
func TestNewWorkerQuorumNeedsApproverKeys(t *testing.T) {
	gated := func(n int) *thread.Definition {
		a, _ := quorumAgent(n)
		return mustDefineAs(t, "refunds", a)
	}
	plain := mustDefineAs(t, "researcher", core.New(wefttest.Script()))
	subagent := func(def *thread.Definition, opts ...thread.SubagentOption) *thread.Definition {
		return mustDefineAs(t, "lead", core.New(wefttest.Script()), thread.Subagent("research", "R.", def, opts...))
	}
	for _, c := range []struct {
		name string
		def  *thread.Definition
		tool string // "": served without keys
	}{
		{"one approver", gated(1), ""},
		{"a tool", gated(2), "refund"},
		{"a subagent's tool", subagent(gated(2), thread.ToolPolicy(core.NoApproval())), "refund"},
		{"a subagent's policy", subagent(plain, thread.ToolPolicy(core.RequireApprovers(3))), "research"},
	} {
		t.Run(c.name, func(t *testing.T) {
			st := thread.Memory()
			defer func() { _ = st.Close() }()
			_, err := thread.NewWorker(st, c.def)
			switch {
			case c.tool == "" && err != nil:
				t.Errorf("NewWorker = %v, want a Worker", err)
			case c.tool != "" && (!errors.Is(err, thread.ErrNoKeyring) || !strings.Contains(err.Error(), `tool "`+c.tool+`"`)):
				t.Errorf("NewWorker = %v, want ErrNoKeyring naming the tool %q", err, c.tool)
			}
			keyed := thread.Memory(thread.ApproverKeys(testRing(t)))
			defer func() { _ = keyed.Close() }()
			if _, err := thread.NewWorker(keyed, c.def); err != nil {
				t.Errorf("NewWorker on a Storage with ApproverKeys = %v", err)
			}
		})
	}
}
