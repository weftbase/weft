// Command refund-plan runs a refund-support session whose risky tools
// may wait for people: a call to lookup_order always asks, and the
// refund tool's approval rule runs a small refund at once and asks a
// person about a larger one. The session keeps an open approval in its
// store, so the process whose turn waits can exit and another one
// answers it later.
//
// The flow, offline, with a scripted model:
//
//   - A store policy is a deny grant: a refund for a change of mind is
//     refused at once, without asking anyone, whatever the rule says.
//   - The support process sends the customer's message. The model looks
//     the order up; the lookup waits and a desk agent answers it with
//     ApproveAlways, so the same lookup later runs without asking (the
//     tool permits it with weft.AllowAlways; the refund does not). The
//     model then asks for a $240 refund: the rule leaves it to a person,
//     so it waits; the process exits.
//   - The manager's approval service, another process, is sent the open
//     approval as JSON. It holds the manager's signing key and no store:
//     it signs an approval over what it is shown and sends it back.
//   - The support process, started again, submits the signed answer: the
//     refund runs and the turn finishes. A $30 refund the rule approves
//     runs without asking; a refund for a change of mind meets the deny
//     grant.
//
// The session is a SQLite file in a temporary directory removed at
// exit; -db keeps it.
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sync"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

func main() {
	db := flag.String("db", "", "SQLite file for the session (default: a temporary file, removed at exit)")
	flag.Parse()
	if err := runMain(os.Stdout, *db); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// runMain runs the example on the SQLite file db, or on a temporary one.
func runMain(w io.Writer, db string) (err error) {
	if db == "" {
		dir, err := os.MkdirTemp("", "weft-refund-plan-")
		if err != nil {
			return err
		}
		defer func() {
			if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
				err = rerr
			}
		}()
		db = filepath.Join(dir, "refunds.db")
	}
	return run(w, db)
}

const sessionID = "s_refund"

// managerKey is the manager's signing key. The approval service signs
// with it; the support process verifies with the same key in its
// Storage's keyring. In production both come from a secret store.
var managerKey = thread.ApproverKey{ID: "manager-2026", Secret: []byte("the manager's sixteen-plus-byte secret")}

// shop is the order database the tools work on.
type shop struct {
	mu     sync.Mutex
	status map[string]string
}

type orderArgs struct {
	OrderID string `json:"order_id"`
}

type refundArgs struct {
	OrderID string `json:"order_id"`
	Amount  int    `json:"amount"`
	Reason  string `json:"reason"`
}

// smallRefund is the largest refund the rule approves by itself.
const smallRefund = 100

// newDefinition builds the support definition on db; the script is the
// model's side of the steps this process drives.
func newDefinition(db *shop, turns ...wefttest.Step) (*thread.Definition, error) {
	lookup := weft.Tool("lookup_order", "Look up an order (customer data: a person approves).",
		func(_ context.Context, in orderArgs) (string, error) {
			db.mu.Lock()
			defer db.mu.Unlock()
			return "order " + in.OrderID + ": " + db.status[in.OrderID], nil
		}, weft.RequireApproval(), weft.AllowAlways()) // reading the same order again may run unasked; a refund may not
	refund := weft.Tool("refund", "Refund an order (a person approves a large one).",
		func(_ context.Context, in refundArgs) (string, error) {
			db.mu.Lock()
			defer db.mu.Unlock()
			db.status[in.OrderID] = "refunded"
			return fmt.Sprintf("refunded $%d on order %s", in.Amount, in.OrderID), nil
		}, weft.ApprovalRule(func(_ context.Context, call weft.ToolCallPart) weft.Verdict {
			var in refundArgs
			if json.Unmarshal(call.Args, &in) == nil && in.Amount > 0 && in.Amount <= smallRefund {
				return weft.AutoApprove()
			}
			return weft.AskApprover() // a large refund, or arguments it cannot read: a person decides
		}))
	return thread.Define("refunds", weft.New(wefttest.Script(turns...),
		weft.Instructions("You handle refunds. Look the order up before refunding it."),
		lookup, refund))
}

func call(name, id, args string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{Name: name, ID: id, Args: args})
}

// p prints one line to the example's writer.
func p(w io.Writer, a ...any) error {
	_, err := fmt.Fprintln(w, a...)
	return err
}

func run(w io.Writer, path string) error {
	db := &shop{status: map[string]string{"1234": "delivered, $240", "1235": "delivered, $50", "1236": "delivered, $30"}}
	approval, err := supportProcess(w, path, db)
	if err != nil {
		return err
	}
	signed, err := approvalService(w, approval)
	if err != nil {
		return err
	}
	return supportAgain(w, path, db, signed)
}

// withSession opens the SQLite file, starts the session (or attaches to
// it) with a Worker of def running it, runs fn on the Storage and the
// session, then stops the Worker and closes the file, as a process does
// on its way out.
func withSession(path string, def *thread.Definition, fn func(context.Context, *thread.Storage, *thread.Session) error) (err error) {
	ctx := context.Background()
	// The support process opens the Storage with the keyring that
	// verifies the manager's signature.
	ring, err := thread.NewKeyring(managerKey)
	if err != nil {
		return err
	}
	st, err := thread.SQLite(path, thread.InsecureDerivedKeys(), thread.ApproverKeys(ring)) // a demo: production passes thread.Keys
	if err != nil {
		return err
	}
	defer func() {
		if cerr := st.Close(); cerr != nil && err == nil {
			err = cerr
		}
	}()
	worker, err := thread.NewWorker(st, def)
	if err != nil {
		return err
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(runCtx) }()
	defer func() {
		stop()
		if rerr := <-done; rerr != nil && err == nil {
			err = rerr
		}
	}()
	s := st.Session(thread.SessionKey{ID: sessionID})
	if _, err := s.Start(ctx, def); err != nil {
		return err
	}
	return fn(ctx, st, s)
}

// supportProcess creates the session, sets the store policy, runs the
// customer's message until the refund waits for a person, and exits
// with the open approval encoded as JSON, what it sends the approval
// service.
func supportProcess(w io.Writer, path string, db *shop) (approval []byte, err error) {
	def, err := newDefinition(db,
		call("lookup_order", "call_lookup", `{"order_id":"1234"}`),
		call("refund", "call_refund", `{"order_id":"1234","amount":240,"reason":"damaged"}`),
	)
	if err != nil {
		return nil, err
	}
	err = withSession(path, def, func(ctx context.Context, st *thread.Storage, s *thread.Session) error {
		// The store policy, as a standing refusal: a grant is a record
		// of the session, so it holds in every process. Its key makes a
		// retry the same grant.
		_, err := s.Grant(ctx, thread.Grant{
			Tool:   "refund",
			Args:   []thread.Arg{thread.ArgEquals("/reason", "changed_mind")},
			Deny:   true,
			Reason: "store policy: no refunds for a change of mind",
		}, thread.IdempotencyKey("store-policy"))
		if err != nil {
			return err
		}

		turn, err := s.Send(ctx, weft.User("Order 1234 arrived broken. I want a refund."))
		if err != nil {
			return err
		}
		res, err := turn.Wait(ctx)
		if err != nil {
			return err
		}
		a := res.ToolApprovals[0]
		if err := p(w, "waiting for approval:", a.Call.Name, string(a.Call.Args)); err != nil {
			return err
		}

		// The desk agent approves the lookup, and every later call with
		// these exact arguments: ApproveAlways records a grant too.
		if err := st.ToolApproval(a.ID).ApproveAlways(ctx, thread.Actor("desk-agent-7")); err != nil {
			return err
		}
		res, err = turn.Wait(ctx) // returns once the answer is applied and the turn is at rest again
		if err != nil {
			return err
		}
		a = res.ToolApprovals[0]
		if err := p(w, "waiting for approval:", a.Call.Name, string(a.Call.Args), "- turn", res.State); err != nil {
			return err
		}
		if approval, err = json.Marshal(a); err != nil {
			return err
		}
		return p(w, "support process exits; the approval stays open in the store")
	})
	return approval, err
}

// approvalService is the manager's approval service: it is sent an open
// approval as JSON, signs an approval of it with the manager's key, and
// sends the signed answer back. It opens no store and runs no Worker:
// signing reads only the approval's ID and call.
func approvalService(w io.Writer, approval []byte) (signed []byte, err error) {
	var a thread.ToolApproval
	if err := json.Unmarshal(approval, &a); err != nil {
		return nil, err
	}
	if err := p(w, "manager is asked:", a.Call.Name, string(a.Call.Args)); err != nil {
		return nil, err
	}
	sd, err := managerKey.Sign(a, weft.ApproveToolCall(a.Call.ID))
	if err != nil {
		return nil, err
	}
	return json.Marshal(sd)
}

// supportAgain is the support process started again: it submits the
// signed answer, which its Storage verifies before anything is offered,
// follows the turn to its end, then serves the customer's next
// messages: a small refund the rule approves, and one the deny grant
// refuses.
func supportAgain(w io.Writer, path string, db *shop, signed []byte) error {
	def, err := newDefinition(db,
		call("lookup_order", "call_recheck", `{"order_id":"1234"}`), // granted: runs without asking
		wefttest.Say("Your $240 refund for order 1234 is on its way."),
		call("refund", "call_refund2", `{"order_id":"1236","amount":30,"reason":"damaged"}`),
		wefttest.Say("Your $30 refund for order 1236 is on its way."),
		call("refund", "call_refund3", `{"order_id":"1235","amount":50,"reason":"changed_mind"}`),
		wefttest.Say("Sorry, order 1235 cannot be refunded for a change of mind."),
	)
	if err != nil {
		return err
	}
	return withSession(path, def, func(ctx context.Context, st *thread.Storage, s *thread.Session) error {
		var sd thread.SignedDecision
		if err := json.Unmarshal(signed, &sd); err != nil {
			return err
		}
		h := st.ToolApproval(sd.ApprovalID)
		if err := h.Submit(ctx, sd, thread.WaitApplied()); err != nil {
			return err
		}
		// The turn waited in another process; a handle by its id
		// follows it all the same.
		a, err := h.Info(ctx)
		if err != nil {
			return err
		}
		res, err := s.Turn(a.Turn).Wait(ctx)
		if err != nil {
			return err
		}
		if err := p(w, "turn:", res.Run.Text()); err != nil {
			return err
		}

		for _, msg := range []string{
			"Order 1236 arrived scratched, please refund it.",
			"Also refund order 1235, I changed my mind.",
		} {
			turn, err := s.Send(ctx, weft.User(msg))
			if err != nil {
				return err
			}
			res, err := turn.Wait(ctx)
			if err != nil {
				return err
			}
			if err := p(w, "turn:", res.Run.Text(), "- open approvals", len(res.ToolApprovals)); err != nil {
				return err
			}
		}

		// The approval trail, from the session's records.
		for e, err := range s.ApprovalAudit(ctx) {
			if err != nil {
				return err
			}
			var line string
			switch e.Kind {
			case thread.AuditRequested, thread.AuditClosed:
				continue
			case thread.AuditGrantUse:
				line = fmt.Sprintf("grant use: %s %s", e.Tool, e.Outcome)
			case thread.AuditGrant, thread.AuditRevoke:
				line = fmt.Sprintf("grant: %s deny=%v", e.Tool, e.Deny)
			default:
				line = fmt.Sprintf("decision: %s %s by %s via %s signed=%v", e.Tool, e.Outcome, e.Actor, e.Via, e.Signed)
			}
			if err := p(w, "audit", line); err != nil {
				return err
			}
		}
		return nil
	})
}
