package thread_test

import (
	"context"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// closeOf is how the only approval of s closed: its state, who decided it
// and the audit's channel.
func closeOf(t *testing.T, st *thread.Storage, s *thread.Session, id string) (thread.ToolApprovalState, thread.Actor, string) {
	t.Helper()
	info, err := st.ToolApproval(id).Info(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	via := "none"
	for e, err := range s.ApprovalAudit(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.AuditClosed {
			via = e.Via
		}
	}
	return info.State, info.DecidedBy, via
}

func parkedPay(t *testing.T, p *till) (*thread.Storage, *thread.Worker, *thread.Session, *thread.Turn, thread.ToolApproval) {
	t.Helper()
	st, w, d := p.open(t, mustRing(t, thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}),
		p.agent(callPay("c1", `{"amount":100}`), wefttest.Say("ok")))
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(t.Context(), core.User("pay"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	return st, w, s, turn, mustPending(t, s)[0]
}

// An approval and an interrupt read by one wake, in either order: the
// turn ends canceled, nothing is paid, and the approval says canceled.
func TestInterruptBeatsAnApprovalReadWithIt(t *testing.T) {
	for _, busy := range []thread.BusyPolicy{thread.BusyInterrupt, thread.BusyRollback} {
		for _, approveFirst := range []bool{true, false} {
			p := &till{keys: newKMS()}
			st, w, s, turn, a := parkedPay(t, p)
			steps := []func() error{
				func() error { return st.ToolApproval(a.ID).Approve(t.Context(), thread.Actor("alice")) },
				func() error { _, err := s.Send(t.Context(), core.User("stop"), busy); return err },
			}
			if !approveFirst {
				steps[0], steps[1] = steps[1], steps[0]
			}
			for _, do := range steps {
				if err := do(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := w.Wake(t.Context(), s.Key()); err != nil {
				t.Fatal(err)
			}
			state, by, via := closeOf(t, st, s, a.ID)
			if state != thread.ToolApprovalCanceled || by != "" || via != thread.ViaCancel || len(p.paid) != 0 || stateNow(turn) != thread.TurnCanceled {
				t.Errorf("%v, approve first %v: approval %q by %q via %q, paid %v, turn %v", busy, approveFirst, state, by, via, p.paid, stateNow(turn))
			}
		}
	}
}

// A deploy that changes the tool of a waiting call denies the call and
// says why: nobody canceled it.
func TestApprovalClosedByAChangedTool(t *testing.T) {
	p := &till{keys: newKMS()}
	st, _, s, turn, a := parkedPay(t, p)
	wider := core.New(wefttest.Script(wefttest.Say("done")), core.Tool("pay", "Pay.", func(context.Context, struct {
		Amount int    `json:"amount"`
		Note   string `json:"note,omitempty"`
	}) (string, error) {
		return "paid", nil
	}, core.RequireApproval()))
	d, err := thread.Define("bot", wider)
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, d)
	if err != nil {
		t.Fatal(err)
	}
	if err := turn.Steer(t.Context(), core.User("news?")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	if state, by, via := closeOf(t, st, s, a.ID); state != thread.ToolApprovalDenied || by != "" || via != "tool_changed" {
		t.Errorf("approval %q by %q via %q", state, by, via)
	}
	res, err := turn.Wait(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var read string
	for _, m := range res.Run.Messages {
		for _, c := range m.Content {
			if r, ok := c.(core.ToolResultPart); ok {
				read = r.Content
			}
		}
	}
	if !strings.Contains(read, `tool "pay" input schema changed; the call was not run`) {
		t.Errorf("the model reads %q", read)
	}
}
