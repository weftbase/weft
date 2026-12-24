package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// An edit is any JSON object: the tool reads the numbers as the person
// wrote them, signed or not, and what has no single reading is refused
// before anything is offered.
func TestEditTakesAnyNumber(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	for _, tc := range []struct{ args, want string }{
		{`{"amount":7}`, `{"amount":7}`},
		{`{"b":1,"a":2}`, `{"a":2,"b":1}`}, // as every edit before 0.28.1
		{`{"amount": 7.50}`, `{"amount":7.50}`},
		{`{"amount":1e2,"note":"é -1.5 \"2.5\""}`, `{"amount":1e2,"note":"é -1.5 \"2.5\""}`},
		{`{"amount":123456789012345678901234567890}`, `{"amount":123456789012345678901234567890}`},
		{`{"deep":[{"x":-0.1}]}`, `{"deep":[{"x":-0.1}]}`},
		{`{"amount":7.50,"amount":8}`, ""},
		{`[7.5]`, ""},
		{`{"amount":7.5}}`, ""},
		{`{"amount":07.5}`, ""},
	} {
		for _, signed := range []bool{false, true} {
			var got string
			schema, err := core.ParseSchema(json.RawMessage(`{"type":"object"}`))
			if err != nil {
				t.Fatal(err)
			}
			a := core.New(wefttest.Script(callPay("c1", `{"amount":0.10}`), wefttest.Say("ok")),
				core.RawTool("pay", "Pay.", schema, func(_ context.Context, args json.RawMessage) (string, error) {
					got = string(args)
					return "paid", nil
				}, core.RequireApproval()))
			p := &till{keys: newKMS()}
			st, w, d := p.open(t, mustRing(t, alice), a)
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Send(t.Context(), core.User("pay")); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Wake(t.Context(), s.Key()); err != nil {
				t.Fatal(err)
			}
			ask := mustPending(t, s)[0]
			if signed {
				var sd thread.SignedDecision
				if sd, err = alice.Sign(ask, core.EditToolCall("c1", json.RawMessage(tc.args))); err == nil {
					err = st.ToolApproval(ask.ID).Submit(t.Context(), sd)
				}
			} else {
				err = st.ToolApproval(ask.ID).Edit(t.Context(), json.RawMessage(tc.args))
			}
			if (err != nil) != (tc.want == "") || err != nil && !errors.Is(err, core.ErrInvalidDecision) {
				t.Errorf("signed %v, %s: %v", signed, tc.args, err)
				continue
			}
			if _, err := w.Wake(t.Context(), s.Key()); err != nil {
				t.Fatal(err)
			}
			if got != tc.want {
				t.Errorf("signed %v, %s: the tool read %s, want %s", signed, tc.args, got, tc.want)
			}
		}
	}
}
