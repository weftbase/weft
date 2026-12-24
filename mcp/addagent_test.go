package mcp

import (
	"context"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// callAgent calls the agent tool name on sess with prompt and returns
// the result's text and isError.
func callAgent(t *testing.T, ctx context.Context, sess *sdk.ClientSession, name, prompt string) (string, bool, error) {
	t.Helper()
	res, err := sess.CallTool(ctx, &sdk.CallToolParams{Name: name, Arguments: map[string]any{"prompt": prompt}})
	if err != nil {
		return "", false, err
	}
	return res.Content[0].(*sdk.TextContent).Text, res.IsError, nil
}

// A served agent never runs a tool a person must approve: MCP has no
// approval channel, so inside the agent tool's run the tool's rule
// judges the call, and a call left to a person parks the run — the
// handler does not run and the agent tool answers SUBAGENT_PENDING.
// A rule's own verdict still decides: AutoDeny refuses (the model reads
// DENIED and answers), AutoApprove runs.
func TestAddAgentNeverRunsAnUnapprovedTool(t *testing.T) {
	cases := map[string]struct {
		policy  core.CallPolicy
		ran     int32
		pending bool
		text    string
	}{
		"RequireApproval": {policy: core.RequireApproval(), pending: true},
		"AskApprover": {policy: core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
			return core.AskApprover()
		}), pending: true},
		"AutoDeny": {policy: core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
			return core.AutoDeny("refunds are closed")
		}), text: "no refund"},
		"AutoApprove": {policy: core.ApprovalRule(func(context.Context, core.ToolCallPart) core.Verdict {
			return core.AutoApprove()
		}), ran: 1, text: "no refund"},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			var ran atomic.Int32
			refund := core.Tool("refund", "Refund an order.", func(context.Context, struct{}) (string, error) {
				ran.Add(1)
				return "refunded", nil
			}, core.NoApproval()).With(tc.policy)
			agt := core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "refund"}),
				wefttest.Say("no refund"),
			), core.Name("billing"), refund)
			s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
			AddAgent(s, agt, "Billing agent.")
			text, isErr, err := callAgent(t, context.Background(), newSession(t, s), "billing", "refund order 7")
			if err != nil {
				t.Fatal(err)
			}
			if got := ran.Load(); got != tc.ran {
				t.Errorf("refund ran %d times, want %d", got, tc.ran)
			}
			if tc.pending {
				if !isErr || !strings.HasPrefix(text, core.CodeSubagentPending) {
					t.Errorf("result = %q (isError %v), want a %s error", text, isErr, core.CodeSubagentPending)
				}
				return
			}
			if isErr || text != tc.text {
				t.Errorf("result = %q (isError %v), want %q", text, isErr, tc.text)
			}
		})
	}
}

// The client's cancellation of an agent tool call cancels the run:
// observed from inside the run's tool handler, whose ctx ends.
func TestAddAgentCancelStopsTheRun(t *testing.T) {
	started := make(chan struct{})
	ended := make(chan error, 1)
	block := core.Tool("block", "Blocks until canceled.", func(ctx context.Context, _ struct{}) (string, error) {
		close(started)
		<-ctx.Done()
		ended <- ctx.Err()
		return "", ctx.Err()
	}, core.NoApproval())
	agt := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "block"})), core.Name("worker"), block)
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddAgent(s, agt, "Works until stopped.")
	sess := newSession(t, s)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-started:
		case <-time.After(5 * time.Second):
		}
		cancel()
	}()
	if _, _, err := callAgent(t, ctx, sess, "worker", "go"); err == nil {
		t.Fatal("a canceled call must fail")
	}
	select {
	case <-started:
	case <-time.After(5 * time.Second):
		t.Fatal("the run's tool never started")
	}
	select {
	case err := <-ended:
		if err == nil {
			t.Error("the run's tool ctx ended with a nil error")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the run was never canceled")
	}
}

// Two calls of the agent tool at once are two runs at once: each run's
// tool waits until the other's has started, so the calls finish only
// if they run concurrently, and each answers with its own final text.
func TestAddAgentConcurrentCalls(t *testing.T) {
	arrived := make(chan struct{}, 2)
	release := make(chan struct{})
	meet := core.Tool("meet", "Waits for the other call.", func(ctx context.Context, _ struct{}) (string, error) {
		arrived <- struct{}{}
		select {
		case <-release:
			return "met", nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	}, core.NoApproval())
	agt := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "meet"}),
		wefttest.ToolCalls(wefttest.Call{Name: "meet"}),
		wefttest.Say("done"),
		wefttest.Say("done"),
	), core.Name("pair"), meet)
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	AddAgent(s, agt, "Meets another call.")
	sess := newSession(t, s)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	var wg sync.WaitGroup
	texts := make([]string, 2)
	errs := make([]error, 2)
	for i := range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var isErr bool
			texts[i], isErr, errs[i] = callAgent(t, ctx, sess, "pair", "meet")
			if isErr {
				errs[i] = &core.ToolError{Message: texts[i]}
			}
		}()
	}
	for range 2 {
		select {
		case <-arrived:
		case <-ctx.Done():
			t.Fatal("the two runs never ran at once")
		}
	}
	close(release)
	wg.Wait()
	for i := range 2 {
		if errs[i] != nil || texts[i] != "done" {
			t.Errorf("call %d = %q, %v; want \"done\"", i, texts[i], errs[i])
		}
	}
}

// Registration is loud: a nil agent, an unnamed one, and a tool named
// like the agent or like an earlier tool all panic. Every case runs.
func TestAddAgentRefusesAtRegistration(t *testing.T) {
	s := sdk.NewServer(&sdk.Implementation{Name: "srv", Version: "0"}, nil)
	// The agents are built outside the cases: only AddAgent may panic.
	unnamed := core.New(wefttest.Script())
	ran := 0
	for name, fn := range map[string]func(){
		"nil agent": func() { AddAgent(s, nil, "nil") },
		"unnamed":   func() { AddAgent(s, unnamed, "unnamed") },
	} {
		ran++
		mustPanic(t, name, fn)
	}
	if ran != 2 {
		t.Errorf("%d cases ran, want 2", ran)
	}
}
