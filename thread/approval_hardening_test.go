package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// refundSource is a ToolSource serving one RequireApproval "refund" tool
// whose input schema is In's; ran counts its runs.
func refundSource[In any](ran *atomic.Int32) core.Option {
	return core.ToolSource(func() []*core.ToolDef {
		return []*core.ToolDef{core.Tool("refund", "Refund.", func(context.Context, In) (string, error) {
			ran.Add(1)
			return "refunded", nil
		}, core.RequireApproval(), core.AllowAlways())}
	})
}

type refundV1 struct {
	ID string `json:"id"`
}

type refundV2 struct {
	ID     string `json:"id"`
	Amount int    `json:"amount"`
}

// payInput is the "pay" tool's input.
type payInput struct {
	To     string `json:"to"`
	Amount int    `json:"amount"`
}

// payTool is a "pay" tool that requires approval and records the
// arguments it ran on.
type payTool struct {
	quorum int // core.RequireApprovers when above one
	mu     sync.Mutex
	runs   []payInput
}

func (p *payTool) def() *core.ToolDef {
	gate := core.RequireApproval()
	if p.quorum > 1 {
		gate = core.RequireApprovers(p.quorum)
	}
	return core.Tool("pay", "Pay someone.", func(_ context.Context, in payInput) (string, error) {
		p.mu.Lock()
		p.runs = append(p.runs, in)
		p.mu.Unlock()
		return "paid", nil
	}, gate)
}

func (p *payTool) snapshot() []payInput {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]payInput(nil), p.runs...)
}

// A call to a ToolSource tool parks with its source and its schema
// recorded, like a static tool's: approved after the source changed the
// tool's input it is not run; after the source dropped the tool, not run;
// unchanged, it runs. Both backends, across a reopen. Format 8: the
// engine's drift texts ("tool changed since the call was approved" and
// "no tool"); format 7 pinned its own sentences.
func TestToolSourceApprovalChecksDrift(t *testing.T) {
	cases := []struct {
		name   string
		resume func(*atomic.Int32) []core.Option
		ran    int32
	}{
		{"unchanged", func(r *atomic.Int32) []core.Option { return []core.Option{refundSource[refundV1](r)} }, 1},
		{"schema changed", func(r *atomic.Int32) []core.Option { return []core.Option{refundSource[refundV2](r)} }, 0},
		{"tool gone", func(*atomic.Int32) []core.Option {
			return []core.Option{core.ToolSource(func() []*core.ToolDef { return nil })}
		}, 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			eachBackend(t, func(t *testing.T, st *thread.Storage) {
				ctx := context.Background()
				var ran atomic.Int32
				s := mustCreate(t, ctx, st, core.New(wefttest.Script(
					wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"id":"1"}`}),
				), refundSource[refundV1](&ran), core.Name("test-agent")))
				parkSend(t, ctx, s, "refund")
				for _, e := range records(t, s) {
					if e.Kind == journal.KindWait && !strings.Contains(string(e.Head), `"schema":"h1:`) {
						t.Fatalf("the wait recorded no schema for a ToolSource tool: %s", e.Head)
					}
				}
				mustClose(t, ctx, s)
				s2 := mustOpen(t, ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("done")), append([]core.Option{core.Name("test-agent")}, tc.resume(&ran)...)...))
				// A drifted tool closes the approval at the wake that
				// adopts the step: the approve answers a closed approval.
				a, err := requestFor(ctx, s2, "c1")
				if err != nil {
					t.Fatal(err)
				}
				if err := approvalHandle(s2, a.ID).Approve(ctx, thread.WaitApplied()); (tc.ran == 1) != (err == nil) || err != nil && !errors.Is(err, thread.ErrApprovalClosed) {
					t.Fatalf("approve = %v (want nil only when the tool is unchanged, else ErrApprovalClosed)", err)
				}
				idle(t, ctx, s2)
				if ran.Load() != tc.ran {
					t.Fatalf("the approved call ran %d times, want %d", ran.Load(), tc.ran)
				}
				r, ok := resultOf(s2, "c1")
				if !ok || (tc.ran == 1) == r.IsError || tc.ran == 1 && r.Content != "refunded" {
					t.Fatalf("result %+v", r)
				}
			})
		})
	}
}

// An edit's revision is a new approval; when it stays open (a quorum
// still to meet) OnApproval tells it, its editor counted — the second
// approver is told — after the edited one's close.
// Decision (2026-11-12): under a quorum only signed decisions count, so
// the edit is signed (format 7 also ran the unsigned Decide variant;
// an unsigned edit there is evidence now).
func TestEditRevisionToldOnApproval(t *testing.T) {
	ctx := context.Background()
	var mu sync.Mutex
	var fired []thread.ToolApproval
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob's sixteen-byte secret!!")}
	pay := &payTool{quorum: 2}
	hook := thread.OnApproval(func(_ context.Context, r thread.ToolApproval) {
		mu.Lock()
		fired = append(fired, r)
		mu.Unlock()
	})
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, bob)), hook), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"to":"bob","amount":900}`}),
		wefttest.Say("done"),
	), pay.def(), core.Name("test-agent")))
	_, pend := parkSend(t, ctx, s, "pay")
	old := pend[0]
	// Decide once the parking wake has told the approval: a decision
	// that reaches that wake before it ends is applied in it.
	eventually(t, func() bool {
		mu.Lock()
		defer mu.Unlock()
		return len(fired) == 1
	})
	if _, err := submitSigned(ctx, s, signFor(t, ctx, s, bob, editCall("c1", json.RawMessage(`{"to":"bob","amount":40}`)))); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	ps := mustPending(t, s)
	if len(ps) != 1 || waitIDOf(t, ps[0].ID) == waitIDOf(t, old.ID) || revOf(t, ps[0].ID) == revOf(t, old.ID) || string(ps[0].Call.Args) != `{"amount":40,"to":"bob"}` {
		t.Fatalf("the revision: %+v (old %+v)", ps, old)
	}
	mu.Lock()
	defer mu.Unlock()
	if len(fired) != 3 || fired[0].ID != old.ID || fired[1].ID != old.ID || fired[1].State != thread.ToolApprovalEdited ||
		fired[2].ID != ps[0].ID || fired[2].State != thread.ToolApprovalOpen || !slices.Equal(fired[2].Approved, []thread.Actor{"bob"}) {
		t.Fatalf("OnApproval told %+v, want the park, its edit, then the revision %s with bob counted", fired, ps[0].ID)
	}
	if len(pay.snapshot()) != 0 {
		t.Fatal("the edit ran the call under a quorum of two")
	}
}

// Without a quorum the editor's approval resolves the revision at once,
// and OnApproval has nothing new to announce: it tells the park and its
// close as edited, never the revision one wake opened and closed.
func TestEditRevisionResolvedIsNotTold(t *testing.T) {
	ctx := context.Background()
	var fired atomic.Int32
	pay := &payTool{}
	s := mustCreate(t, ctx, thread.Memory(thread.OnApproval(func(context.Context, thread.ToolApproval) { fired.Add(1) })), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "pay", ID: "c1", Args: `{"to":"bob","amount":900}`}),
		wefttest.Say("done"),
	), pay.def(), core.Name("test-agent")))
	parkSend(t, ctx, s, "pay")
	idle(t, ctx, s)
	finish(t, decide(t, ctx, s, editCall("c1", json.RawMessage(`{"to":"bob","amount":40}`))))
	idle(t, ctx, s)
	if n := fired.Load(); n != 2 {
		t.Fatalf("OnApproval told %d changes, want 2: the park and its close as edited", n)
	}
	if runs := pay.snapshot(); len(runs) != 1 || runs[0].Amount != 40 {
		t.Fatalf("runs %+v", runs)
	}
}

// A session grant is bound to the tool's input schema at its mint:
// after the tool changed its input the grant no longer matches and the
// call parks; a grant for a tool the agent does not hold records no
// schema and matches on name and arguments alone.
func TestGrantIsBoundToTheToolSchema(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	var ran atomic.Int32
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(), refundSource[refundV1](&ran), core.Name("test-agent")))
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund"}); err != nil {
		t.Fatal(err)
	}
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "other"}); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	schemas := map[string]string{}
	for _, e := range records(t, s) {
		var h journal.GrantHead
		if e.Kind == journal.KindGrant && json.Unmarshal(e.Head, &h) == nil {
			schemas[h.Tool] = h.Schema
		}
	}
	if len(schemas) != 2 || schemas["refund"] == "" || schemas["other"] != "" {
		t.Fatalf("grant schemas = %q, want the refund tool's hash and none for an unknown tool", schemas)
	}
	mustClose(t, ctx, s)
	for _, tc := range []struct {
		name   string
		source core.Option
		parks  bool
	}{
		{"same schema", refundSource[refundV1](&ran), false},
		{"changed schema", refundSource[refundV2](&ran), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := mustOpen(t, ctx, st, s.Key().ID, core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c_" + strings.ReplaceAll(tc.name, " ", "_"), Args: `{"id":"1"}`}),
				wefttest.Say("done"),
			), tc.source, core.Name("test-agent")))
			turn, err := s.Send(ctx, core.User("refund"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
			if parked := len(mustPending(t, s)) == 1; parked != tc.parks {
				t.Fatalf("parked = %v, want %v (pending %+v)", parked, tc.parks, mustPending(t, s))
			}
			if tc.parks {
				decide(t, ctx, s, denyCall(mustPending(t, s)[0].Call.ID, "no"))
				idle(t, ctx, s)
			}
		})
	}
}
