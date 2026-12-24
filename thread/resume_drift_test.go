package thread_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A parked call resumed by another build (a deploy, a restart onto new
// code) runs on its approval only when its tool is the one it parked
// under: a tool since removed, renamed, given another input schema — even
// one the old arguments still decode into — or another replay class is
// denied with a reason the model reads, never run, and the turn's adopt
// record names the check that failed. A change to the approval mark alone
// moves nothing: an approved call runs exactly once, a denied one never.
//
// Format 8: the check is the adopt's narrow check, made by the
// first wake under the new agent_rev, before any decision applies; the
// class is checked too (format 7 checked the tool and its schema). The
// adopt record replaces format 7's "drift" audit step.
func TestResumeAfterCodeDrift(t *testing.T) {
	type amountInput struct {
		OrderID string `json:"order_id"`
		Amount  int    `json:"amount,omitempty"`
	}
	refund := func(ran *runs, opts ...core.ToolOption) core.Option {
		return core.Tool("refund", "Refund.", func(ctx context.Context, in refundInput) (string, error) {
			ran.add(ctx)
			return "refunded", nil
		}, core.NoApproval()).With(opts...)
	}
	cases := map[string]struct {
		tools   func(ran *runs) []core.Option
		check   string // the adopt check that fails: "" = none
		oldMark bool   // the parking build's tool had RequireApproval
	}{
		"removed": {tools: func(*runs) []core.Option { return nil }, check: engine.CheckToolMissing},
		"renamed": {tools: func(ran *runs) []core.Option {
			return []core.Option{core.Tool("refund_order", "Refund.", func(ctx context.Context, in refundInput) (string, error) {
				ran.add(ctx)
				return "refunded", nil
			}, core.RequireApproval())}
		}, check: engine.CheckToolMissing},
		"schema changed": {tools: func(ran *runs) []core.Option {
			return []core.Option{core.Tool("refund", "Refund.", func(ctx context.Context, in amountInput) (string, error) {
				ran.add(ctx)
				return "refunded", nil
			}, core.RequireApproval())}
		}, check: engine.CheckSchemaChanged},
		"class changed": {tools: func(ran *runs) []core.Option {
			return []core.Option{refund(ran, core.RequireApproval(), core.IdempotentByKey())}
		}, check: engine.CheckClassChanged},
		"approval mark removed": {oldMark: true, tools: func(ran *runs) []core.Option { return []core.Option{refund(ran)} }},
		"approval mark added": {tools: func(ran *runs) []core.Option {
			return []core.Option{refund(ran, core.RequireApproval())}
		}},
	}
	for name, c := range cases {
		for _, approve := range []bool{true, false} {
			t.Run(name+map[bool]string{true: "/approved", false: "/denied"}[approve], func(t *testing.T) {
				ctx := context.Background()
				w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
				var ran runs
				// Parked by the tool's own mark, or by a ParkSource when
				// the parking build's tool has none: the mark being added
				// or removed later is a change the approval survives.
				var old []core.Option
				if c.oldMark {
					old = append(old, refund(&ran, core.RequireApproval()))
				} else {
					old = append(old, refund(&ran), seam.ParkSource(func(context.Context) []string { return []string{"refund"} }))
				}
				a := w.create(w.proc(), core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"1"}`})),
					append(old, core.Name("drift"))...))
				if _, err := a.Send(ctx, core.User("refund")); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, a)
				if len(mustPending(t, a)) != 1 {
					t.Fatalf("not parked: %+v", mustPending(t, a))
				}

				b := w.open(core.New(wefttest.Script(wefttest.Say("done")), append(c.tools(&ran), core.Name("drift"))...))
				d := denyCall("c1", "no")
				if approve {
					d = approveCall("c1")
				}
				decide(t, ctx, b, d)
				wakeOK(t, b)
				r, _ := resultOf(b, "c1")
				failed := adoptFailures(b)
				switch {
				case c.check != "":
					if ran.n() != 0 || !r.IsError || !strings.Contains(r.Content, "refund") || failed[c.check] != 1 {
						t.Fatalf("drifted call: ran %d (want never), reads %+v, failed checks %v", ran.n(), r, failed)
					}
				case !approve:
					if ran.n() != 0 || !r.IsError || !strings.Contains(r.Content, "no") || len(failed) != 0 {
						t.Fatalf("denied call: ran %d, reads %+v, failed checks %v", ran.n(), r, failed)
					}
				default:
					if ran.n() != 1 || r.IsError || r.Content != "refunded" || len(failed) != 0 {
						t.Fatalf("approved call: ran %d (want once), reads %+v, failed checks %v", ran.n(), r, failed)
					}
				}
				if turnEnds(b) != 1 {
					t.Errorf("%d turn ends", turnEnds(b))
				}
			})
		}
	}
}

// adoptFailures counts the failed step checks of the session's adopt
// records, by check result.
func adoptFailures(s *thread.Session) map[string]int {
	out := map[string]int{}
	for _, e := range storedOf(s) {
		var h journal.TurnAdoptHead
		if e.Kind != journal.KindTurn || e.Phase != journal.PhaseAdopt || json.Unmarshal(e.Head, &h) != nil {
			continue
		}
		for _, c := range h.Checks {
			if c.Result != "" && c.Result != engine.CheckOK {
				out[c.Result]++
			}
		}
	}
	return out
}
