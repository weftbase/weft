package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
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

// jsonID and textID are input types whose own decoders panic on a value
// with "boom" in it, the value in the panic.
type (
	jsonID string
	textID string
)

func (id *jsonID) UnmarshalJSON(b []byte) error {
	if bytes.Contains(b, []byte("boom")) {
		panic(fmt.Sprintf("cannot read %s", b))
	}
	return json.Unmarshal(b, (*string)(id))
}

func (id *textID) UnmarshalText(b []byte) error {
	if bytes.Contains(b, []byte("boom")) {
		panic(fmt.Errorf("cannot read %s", b))
	}
	*id = textID(b)
	return nil
}

func panickyTool[ID ~string](ran *argLog) *core.ToolDef {
	return core.Tool("refund", "Refund an order.", func(_ context.Context, in struct {
		OrderID ID `json:"order_id"`
	}) (string, error) {
		ran.add([]byte(in.OrderID))
		return "refunded", nil
	}, core.RequireApproval())
}

// An edit the tool's own decoder panics on is an edit the tool does not
// take: the wake goes on, the edit is evidence, and the approval stays
// open for a corrected edit or its expiry. Nothing told or logged holds
// the edited value. The edit comes from the Worker's own Storage, or from
// a process that has no definition.
func TestEditWhoseDecoderPanics(t *testing.T) {
	for name, tool := range map[string]func(*argLog) *core.ToolDef{"UnmarshalJSON": panickyTool[jsonID], "UnmarshalText": panickyTool[textID]} {
		for _, external := range []bool{false, true} {
			for _, expires := range []bool{false, true} {
				t.Run(fmt.Sprintf("%s/external=%v/expires=%v", name, external, expires), func(t *testing.T) {
					eachJournal(t, func(t *testing.T, open openJournal) {
						ctx := context.Background()
						clock := newFakeClock()
						js := open(t, clock.Now)
						st := over(t, js, thread.WithClock(clock))
						ran := &argLog{}
						var log bytes.Buffer
						s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(
							wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"7"}`}),
							wefttest.Say("done"),
						), core.Name("edit-check"), tool(ran), core.Logger(slog.New(slog.NewTextHandler(&log, nil)))), thread.ApprovalExpiry(time.Hour))
						turn, err := s.Send(ctx, core.User("refund order 7"))
						if err != nil {
							t.Fatal(err)
						}
						wakeOK(t, s)
						a := mustPending(t, s)[0]
						client := st
						if external {
							client = over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
						}
						h := client.ToolApproval(a.ID)

						told := make(chan error, 1)
						go func() {
							told <- h.Edit(ctx, json.RawMessage(`{"order_id":"boom-4711"}`), thread.WaitApplied())
						}()
						for refused := false; !refused; {
							wakeOK(t, s)
							select {
							case err = <-told:
								refused = true
							case <-time.After(5 * time.Millisecond):
								clock.Advance(time.Second) // the other Storage's next look
							}
						}
						refusedEdit(t, s, a, err, ran)
						if strings.Contains(err.Error()+log.String(), "4711") || strings.Count(log.String(), "an edit was kept as evidence") != 1 {
							t.Fatalf("Edit = %v, the log:\n%s\nwant one line on the edit and its value in neither", err, log.String())
						}

						want, state := "9", thread.ToolApprovalEdited
						if expires {
							want, state = "", thread.ToolApprovalExpired
							clock.Advance(2 * time.Hour)
						} else if err := h.Edit(ctx, json.RawMessage(`{"order_id":"9"}`)); err != nil {
							t.Fatal(err)
						}
						wakeOK(t, s)
						finish(t, turn)
						if info, err := h.Info(ctx); err != nil || info.State != state || strings.Join(ran.snapshot(), " ") != want {
							t.Fatalf("the approval is %q (%v) and the tool ran with %q; want %q and %q", info.State, err, ran.snapshot(), state, want)
						}
					})
				})
			}
		}
	}
}

// The log line of a refused edit says why, which can quote the edit's
// arguments; under Content(false) it has the cause's length and code.
func TestRefusedEditLogKeepsContentOut(t *testing.T) {
	for _, off := range []bool{false, true} {
		t.Run(fmt.Sprintf("off=%v", off), func(t *testing.T) {
			eachBackend(t, func(t *testing.T, st *thread.Storage) {
				ctx := context.Background()
				var log bytes.Buffer
				opts := []core.Option{core.Name("edit-check"), core.Logger(slog.New(slog.NewTextHandler(&log, nil))),
					core.Tool("refund", "Refund an order.", func(context.Context, struct {
						OrderID string    `json:"order_id"`
						Day     time.Time `json:"day,omitzero"`
					}) (string, error) {
						return "refunded", nil
					}, core.RequireApproval())}
				if off {
					opts = append(opts, core.Content(false))
				}
				s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(
					wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"7"}`})), opts...))
				if _, err := s.Send(ctx, core.User("refund order 7")); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, s)
				a := mustPending(t, s)[0]
				if err := st.ToolApproval(a.ID).Edit(ctx, json.RawMessage(`{"order_id":"7","day":"secret-4711"}`)); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, s)
				got := log.String()
				if !strings.Contains(got, "an edit was kept as evidence") || !strings.Contains(got, s.Key().ID) || !strings.Contains(got, "tool=refund") {
					t.Fatalf("the log:\n%s\nwant the line with the session and the tool", got)
				}
				if has := strings.Contains(got, "4711"); has == off {
					t.Fatalf("the log quotes the edit: %v, want %v:\n%s", has, !off, got)
				}
				if off && (!strings.Contains(got, "code=INVALID_INPUT") || !strings.Contains(got, "err_bytes=")) {
					t.Fatalf("the log:\n%s\nwant the cause's code and length", got)
				}
			})
		})
	}
}
