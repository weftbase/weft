package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	sdk "github.com/modelcontextprotocol/go-sdk/mcp"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/mcp"
	"github.com/weftbase/weft/thread"
)

// argLog records the arguments each run of a tool got.
type argLog struct {
	mu   sync.Mutex
	args []string
}

func (l *argLog) add(b []byte) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.args = append(l.args, string(b))
}

func (l *argLog) snapshot() []string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return append([]string(nil), l.args...)
}

// typedOrderTool is a gated tool whose order_id is a string.
func typedOrderTool(ran *argLog, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool("refund", "Refund an order.", func(_ context.Context, in refundInput) (string, error) {
		b, _ := json.Marshal(in)
		ran.add(b)
		return "refunded " + in.OrderID, nil
	}, core.NoApproval()).With(append([]core.ToolOption{core.RequireApproval()}, opts...)...)
}

// rawOrderTool is a gated RawTool, with schema (nil: none).
func rawOrderTool(ran *argLog, schema *core.Schema) *core.ToolDef {
	return core.RawTool("refund", "Refund an order.", schema, func(_ context.Context, args json.RawMessage) (string, error) {
		ran.add(args)
		return "refunded", nil
	}, core.RequireApproval())
}

// parkOneCall starts a session of a model that calls refund once (call
// "c1", order "7") and answers "done", and waits until the call waits
// for a person. It returns the session, the turn and the approval.
func parkOneCall(t *testing.T, st *thread.Storage, tool *core.ToolDef, opts ...any) (*thread.Session, *thread.Turn, thread.ToolApproval) {
	t.Helper()
	ctx := context.Background()
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"7"}`}),
		wefttest.Say("done"),
	), core.Name("edit-check"), tool)
	s := mustCreate(t, ctx, st, agent, opts...)
	turn, pend := parkSend(t, ctx, s, "refund order 7")
	return s, turn, pend[0]
}

// refusedEdit checks that an edit the worker refused leaves approval a
// open, under the same ID, kept in the audit as an edit that did not
// apply, and that the tool did not run.
func refusedEdit(t *testing.T, s *thread.Session, a thread.ToolApproval, err error, ran *argLog) {
	t.Helper()
	if !errors.Is(err, core.ErrInvalidDecision) || !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("Edit with arguments the tool does not take = %v; want an error matching weft.ErrInvalidDecision and ErrBadInput", err)
	}
	if !strings.Contains(err.Error(), `"refund"`) {
		t.Fatalf("Edit's error %q does not name the tool", err)
	}
	info, ierr := thread.StorageOf(s).ToolApproval(a.ID).Info(context.Background())
	if ierr != nil || info.State != thread.ToolApprovalOpen || info.ID != a.ID {
		t.Fatalf("after a refused edit Info = %+v, %v; want the approval still open", info, ierr)
	}
	if p := mustPending(t, s); len(p) != 1 || p[0].ID != a.ID {
		t.Fatalf("open approvals after a refused edit: %+v, want %s alone", p, a.ID)
	}
	kept := auditCount(t, s, func(e thread.AuditEntry) bool {
		return e.Kind == thread.AuditDecision && e.ApprovalID == a.ID && e.Outcome == core.OutcomeEdit && !e.Applied &&
			errors.Is(e.Refused, core.ErrInvalidDecision)
	})
	if kept != 1 {
		t.Fatalf("the refused edit is kept %d times in the audit, want once as evidence: %+v", kept, audit(t, s))
	}
	if r := ran.snapshot(); len(r) != 0 {
		t.Fatalf("the tool ran with %v after a refused edit", r)
	}
}

// An edit whose arguments the tool's input type does not take is
// refused by the worker: WaitApplied returns weft.ErrInvalidDecision,
// the edit is evidence only, the approval stays open under its ID, and
// a later valid edit closes it; the model never sees the refused
// arguments. Both stores.
func TestEditCheckedAgainstTheTool(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		ran := &argLog{}
		s, turn, a := parkOneCall(t, st, typedOrderTool(ran))
		h := thread.StorageOf(s).ToolApproval(a.ID)
		err := h.Edit(ctx, json.RawMessage(`{"order_id":5}`), thread.WaitApplied())
		refusedEdit(t, s, a, err, ran)
		if err := h.Edit(ctx, json.RawMessage(`{"order_id":"9"}`), thread.WaitApplied()); err != nil {
			t.Fatalf("a valid edit after a refused one: %v", err)
		}
		finish(t, turn)
		if info, _ := h.Info(ctx); info.State != thread.ToolApprovalEdited {
			t.Fatalf("after the valid edit the approval is %q, want edited", info.State)
		}
		if r := ran.snapshot(); len(r) != 1 || r[0] != `{"order_id":"9"}` {
			t.Fatalf("the tool ran with %v, want the valid edit alone", r)
		}
		r, _ := resultOf(s, "c1")
		if !strings.Contains(r.Content, `{"order_id":"9"}`) || strings.Contains(r.Content, `"order_id":5`) {
			t.Fatalf("the model read %q; want the valid edit's arguments only", r.Content)
		}
	})
}

// The agent's StrictInput is the tool's input as dispatch decodes it:
// an edit with a field the tool does not declare is refused.
func TestEditCheckedUnderStrictInput(t *testing.T) {
	ctx := context.Background()
	ran := &argLog{}
	s, _, a := parkOneCall(t, thread.Memory(), typedOrderTool(ran, core.StrictInput()))
	err := thread.StorageOf(s).ToolApproval(a.ID).Edit(ctx, json.RawMessage(`{"order_id":"9","note":"x"}`), thread.WaitApplied())
	refusedEdit(t, s, a, err, ran)
}

// A RawTool takes any JSON object, with a schema or without: the
// handler validates its own bytes, as a resume of a core run decides.
func TestEditOfARawToolTakesAnyObject(t *testing.T) {
	for name, schema := range map[string]*core.Schema{
		"no schema": nil,
		"schema": {Type: "object", Properties: map[string]*core.Schema{"order_id": {Type: "string"}},
			Required: []string{"order_id"}},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			ran := &argLog{}
			s, turn, a := parkOneCall(t, thread.Memory(), rawOrderTool(ran, schema))
			if err := thread.StorageOf(s).ToolApproval(a.ID).Edit(ctx, json.RawMessage(`{"order_id":5}`), thread.WaitApplied()); err != nil {
				t.Fatalf("edit of a RawTool: %v", err)
			}
			finish(t, turn)
			if r := ran.snapshot(); len(r) != 1 || r[0] != `{"order_id":5}` {
				t.Fatalf("the RawTool ran with %v", r)
			}
		})
	}
}

// A tool imported from an MCP server takes the arguments the server
// checks: any JSON object, as a RawTool.
func TestEditOfAnMCPTool(t *testing.T) {
	ctx := context.Background()
	srv := sdk.NewServer(&sdk.Implementation{Name: "orders", Version: "0"}, nil)
	ran := &argLog{}
	srv.AddTool(&sdk.Tool{Name: "refund", Description: "Refund an order.",
		InputSchema: json.RawMessage(`{"type":"object","properties":{"order_id":{"type":"string"}}}`)},
		func(_ context.Context, req *sdk.CallToolRequest) (*sdk.CallToolResult, error) {
			ran.add(req.Params.Arguments)
			return &sdk.CallToolResult{Content: []sdk.Content{&sdk.TextContent{Text: "refunded"}}}, nil
		})
	serverT, clientT := sdk.NewInMemoryTransports()
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan struct{})
	go func() { defer close(done); _ = srv.Run(runCtx, serverT) }()
	t.Cleanup(func() { cancel(); <-done })
	sess, err := sdk.NewClient(&sdk.Implementation{Name: "app", Version: "0"}, nil).Connect(ctx, clientT, nil)
	if err != nil {
		t.Fatal(err)
	}
	tools, err := mcp.Tools(ctx, sess, mcp.Policy(core.RequireApproval()))
	if err != nil || len(tools) != 1 {
		t.Fatalf("mcp.Tools = %d tools, %v", len(tools), err)
	}
	s, turn, a := parkOneCall(t, thread.Memory(), tools[0])
	if err := thread.StorageOf(s).ToolApproval(a.ID).Edit(ctx, json.RawMessage(`{"order_id":5}`), thread.WaitApplied()); err != nil {
		t.Fatalf("edit of an MCP tool: %v", err)
	}
	finish(t, turn)
	if r := ran.snapshot(); len(r) != 1 || r[0] != `{"order_id":5}` {
		t.Fatalf("the MCP tool ran with %v", r)
	}
}

// The edit is checked against the tool as the wake that applies it runs
// it: a process whose agent decodes the same tool strictly now
// (StrictInput: the schema the wait recorded is unchanged, so the
// approval stays open) refuses a field the parking process took. A
// changed schema instead cancels the approval at the next wake.
func TestEditCheckedAgainstTheToolAsItRunsNow(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	st1 := over(t, js)
	ran := &argLog{}
	s := mustCreateManual(t, ctx, st1, core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"7"}`}),
	), core.Name("edit-check"), typedOrderTool(ran)))
	if _, err := s.Send(ctx, core.User("refund order 7")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s) // parked by a lenient agent; this process wakes it no more
	a := mustPending(t, s)[0]

	// Another process, its agent strict now.
	st2 := over(t, js)
	ran2 := &argLog{}
	agent := core.New(wefttest.Script(wefttest.Say("done")), core.Name("edit-check"), typedOrderTool(ran2), core.StrictInput())
	s2 := mustOpen(t, ctx, st2, s.Key().ID, agent)
	err := st2.ToolApproval(a.ID).Edit(ctx, json.RawMessage(`{"order_id":"5","note":"rush"}`), thread.WaitApplied())
	refusedEdit(t, s2, a, err, ran2)
	if err := st2.ToolApproval(a.ID).Edit(ctx, json.RawMessage(`{"order_id":"5"}`), thread.WaitApplied()); err != nil {
		t.Fatalf("an edit the tool takes now: %v", err)
	}
}

// On a session that requires signed decisions a validly signed edit the
// tool does not take is refused for its arguments, not its signature;
// so is an approver's signed edit under a quorum.
func TestSignedEditCheckedAgainstTheTool(t *testing.T) {
	cases := map[string]struct {
		quorum int
		opts   []any
	}{
		"require signed": {1, []any{thread.RequireSignedDecisions()}},
		"quorum":         {2, nil},
	}
	for name, c := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			ran := &argLog{}
			gate := core.RequireApprovers(max(c.quorum, 1))
			tool := core.Tool("refund", "Refund an order.", func(_ context.Context, in refundInput) (string, error) {
				b, _ := json.Marshal(in)
				ran.add(b)
				return "refunded", nil
			}, gate)
			st := thread.Memory(thread.ApproverKeys(testRing(t)))
			s, _, a := parkOneCall(t, st, tool, c.opts...)
			sd, err := testKey.Sign(a, core.EditToolCall(a.Call.ID, json.RawMessage(`{"order_id":5}`)))
			if err != nil {
				t.Fatal(err)
			}
			err = st.ToolApproval(a.ID).Submit(ctx, sd, thread.WaitApplied())
			if errors.Is(err, thread.ErrBadSignature) {
				t.Fatalf("a validly signed edit refused for its signature: %v", err)
			}
			refusedEdit(t, s, a, err, ran)
		})
	}
}
