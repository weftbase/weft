package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// started is session "s" of d with one message, woken once.
func started(t *testing.T, st *thread.Storage, w *thread.Worker, d *thread.Definition) *thread.Session {
	t.Helper()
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
	return s
}

// A session with a signed ApproveAlways is deleted and another is started
// under its id. Whoever can write the store puts the old records under the
// new session's header: the old signature lets nothing run there.
func TestSignedAlwaysEndsWithItsSession(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	p := &till{keys: newKMS()}
	st, w, d := p.open(t, mustRing(t, alice), p.agent(callPay("c1", `{"amount":100}`), wefttest.Say("ok"), wefttest.Say("hello")), thread.RequireSignedDecisions())
	s := started(t, st, w, d)
	a := mustPending(t, s)[0]
	sd, err := alice.SignApproveAlways(a)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.ToolApproval(a.ID).Submit(t.Context(), sd); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	var file bytes.Buffer
	if err := s.Export(t.Context(), &file); err != nil {
		t.Fatal(err)
	}
	old, err := journal.ReadExport(&file)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(t.Context()); err != nil {
		t.Fatal(err)
	}
	s = started(t, st, w, d)

	st2, w2, _ := p.open(t, mustRing(t, alice), p.agent(callPay("c2", `{"amount":100}`), wefttest.Say("ok")), thread.RequireSignedDecisions())
	s2 := moved(t, s, st2, func(x *journal.Exported) {
		first, err := journal.DecodeEnvelope(x.Records[0].Envelope)
		if err != nil {
			t.Fatal(err)
		}
		var rs []journal.Record
		for _, e := range old.Records {
			r, err := journal.DecodeEnvelope(e.Envelope)
			if err != nil {
				t.Fatal(err)
			}
			r.Payload = e.Payload
			rs = append(rs, r)
		}
		rs[0].Prev = first.Prev // the new session's header
		x.Records, x.Reserve, x.OpenTurn = make([]journal.ExportedRecord, len(rs)), old.Reserve, old.OpenTurn
		reseal(t, x, rs)
	})
	p.paid = nil
	if _, err := s2.Send(t.Context(), core.User("pay")); err != nil {
		t.Fatal(err)
	}
	if _, err := w2.Wake(t.Context(), s2.Key()); err != nil {
		t.Fatal(err)
	}
	if len(p.paid) != 0 || len(mustPending(t, s2)) != 1 {
		t.Errorf("paid %v with %d approvals open, want the person asked", p.paid, len(mustPending(t, s2)))
	}
}

// A call waits in a session without signed decisions, and the tool asks for
// two approvers since. An unsigned Approve is ErrNotApplied with the
// reason, the approval stays open, and a Deny ends it.
func TestUnsignedApproveUnderARaisedQuorum(t *testing.T) {
	paid := 0
	agent := func(n int, steps ...wefttest.Step) *core.Agent {
		return core.New(wefttest.Script(steps...), core.RawTool("pay", "Pay.", &core.Schema{Type: "object"},
			func(context.Context, json.RawMessage) (string, error) { paid++; return "paid", nil }, core.RequireApprovers(n)))
	}
	p := &till{keys: newKMS()}
	st, w, d := p.open(t, mustRing(t, thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}), agent(1, callPay("c1", `{"amount":100}`)))
	s := started(t, st, w, d)
	d2, err := thread.Define("bot", agent(2, wefttest.Say("ok")))
	if err != nil {
		t.Fatal(err)
	}
	if w, err = thread.NewWorker(st, d2); err != nil {
		t.Fatal(err)
	}
	h := st.ToolApproval(mustPending(t, s)[0].ID)
	answered := func(answer func(context.Context) error) error {
		ctx, stop := context.WithTimeout(t.Context(), time.Minute)
		defer stop()
		got := make(chan error, 1)
		go func() { got <- answer(ctx) }()
		for {
			if _, err := w.Wake(ctx, s.Key()); err != nil {
				t.Fatalf("the wake: %v", err)
			}
			select {
			case err := <-got:
				return err
			case <-time.After(10 * time.Millisecond):
			}
		}
	}
	err = answered(func(ctx context.Context) error { return h.Approve(ctx, thread.WaitApplied()) })
	if !errors.Is(err, thread.ErrNotApplied) || len(mustPending(t, s)) != 1 {
		t.Fatalf("Approve gives %v with %d approvals open, want ErrNotApplied and one", err, len(mustPending(t, s)))
	}
	t.Log(err)
	if err := answered(func(ctx context.Context) error { return h.Deny(ctx, "no", thread.WaitApplied()) }); err != nil || len(mustPending(t, s)) != 0 || paid != 0 {
		t.Errorf("Deny gives %v with %d approvals open, paid %d times", err, len(mustPending(t, s)), paid)
	}
}

// RequireSignedDecisions of a definition holds for its subagents' sessions
// too, also for one whose parent was started before the option was added,
// so that neither header says it: an unsigned approval there lets nothing
// run.
func TestRequireSignedCoversSubagentsStartedBefore(t *testing.T) {
	ctx := t.Context()
	p := &till{keys: newKMS()}
	st := thread.Memory(thread.Keys(p.keys), thread.ApproverKeys(testRing(t)))
	defer func() { _ = st.Close() }()
	lead := func(opts ...thread.DefineOption) *thread.Definition {
		kid := mustDefineAs(t, "kid", p.agent(callPay("c1", `{"amount":100}`), wefttest.Say("paid")))
		return mustDefineAs(t, "lead", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{ID: "a1", Name: "ask", Args: `{"prompt":"pay"}`}), wefttest.Say("done"))),
			append(opts, thread.Subagent("ask", "Ask.", kid, thread.ToolPolicy(core.NoApproval())))...)
	}
	before := lead()
	s := started(t, st, mustWorker(t, st, before), before)
	var kid *thread.Session
	for c, err := range s.Children(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		kid = st.Session(c.Key)
	}
	if kid == nil {
		t.Fatal("no child session")
	}
	if _, err := mustWorker(t, st, before).Wake(ctx, kid.Key()); err != nil {
		t.Fatal(err)
	}
	if err := st.ToolApproval(mustPending(t, kid)[0].ID).Approve(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := mustWorker(t, st, lead(thread.RequireSignedDecisions())).Wake(ctx, kid.Key()); err != nil {
		t.Fatal(err)
	}
	if len(p.paid) != 0 || len(mustPending(t, kid)) != 1 {
		t.Errorf("paid %v with %d approvals open, want the unsigned answer not applied", p.paid, len(mustPending(t, kid)))
	}
}
