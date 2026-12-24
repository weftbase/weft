package thread_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// till is a "pay" tool that asks a person, and what it paid.
type till struct {
	paid []int
	keys *kms
}

func (p *till) agent(steps ...wefttest.Step) *core.Agent {
	return core.New(wefttest.Script(steps...), core.Tool("pay", "Pay.", func(_ context.Context, in struct {
		Amount int `json:"amount"`
	}) (string, error) {
		p.paid = append(p.paid, in.Amount)
		return "paid", nil
	}, core.RequireApproval(), core.AllowAlways()))
}

func (p *till) open(t *testing.T, ring *thread.Keyring, a *core.Agent, opts ...thread.DefineOption) (*thread.Storage, *thread.Worker, *thread.Definition) {
	t.Helper()
	st := thread.Memory(thread.Keys(p.keys), thread.ApproverKeys(ring))
	t.Cleanup(func() { _ = st.Close() })
	d, err := thread.Define("bot", a, opts...)
	if err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, d)
	if err != nil {
		t.Fatal(err)
	}
	return st, w, d
}

func callPay(id, args string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{ID: id, Name: "pay", Args: args})
}

// moved is s copied into the Storage to through an export that change edits.
func moved(t *testing.T, s *thread.Session, to *thread.Storage, change func(*journal.Exported)) *thread.Session {
	t.Helper()
	var file bytes.Buffer
	if err := s.Export(t.Context(), &file); err != nil {
		t.Fatal(err)
	}
	x, err := journal.ReadExport(&file)
	if err != nil {
		t.Fatal(err)
	}
	change(&x)
	js := memstore.New(time.Now)
	h, err := js.Import(t.Context(), x)
	if err != nil {
		t.Fatal(err)
	}
	file.Reset()
	if err := journal.Export(t.Context(), js, journal.SessionKey{Namespace: h.Namespace, ID: h.ID}, &file); err != nil {
		t.Fatal(err)
	}
	k, err := to.Import(t.Context(), &file)
	if err != nil {
		t.Fatal(err)
	}
	return to.Session(k)
}

// A call whose stored arguments changed after its approval was asked for
// never runs, signed or not: the wake fails with ErrDamaged. The untouched
// copy of the session runs.
func TestApprovedCallChangedInTheStoreNeverRuns(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	for _, signed := range []bool{false, true} {
		for _, tc := range []struct {
			name, from, to string
			paid           []int
		}{
			{"untouched", "", "", []int{100}},
			{"another amount", `"amount":100`, `"amount":900`, nil},
			{"another tool", `"name":"pay"`, `"name":"pax"`, nil},
		} {
			p := &till{keys: newKMS()}
			var opts []thread.DefineOption
			if signed {
				opts = append(opts, thread.RequireSignedDecisions())
			}
			st, w, d := p.open(t, mustRing(t, alice), p.agent(callPay("c1", `{"amount": 100}`)), opts...)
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
			st2, w2, _ := p.open(t, mustRing(t, alice), p.agent(wefttest.Say("done")), opts...)
			s2 := moved(t, s, st2, func(x *journal.Exported) {
				if tc.from == "" {
					return
				}
				n := 0
				for i, r := range x.Records {
					e, err := journal.DecodeEnvelope(r.Envelope)
					if err != nil {
						t.Fatal(err)
					}
					if e.Kind == journal.KindWait {
						x.Records[i].Payload.Inline = bytes.Replace(r.Payload.Inline, []byte(tc.from), []byte(tc.to), 1)
						n++
					}
				}
				if n != 1 {
					t.Fatalf("%d waits", n)
				}
			})
			open := mustPending(t, s2)
			if len(open) != 1 {
				t.Fatalf("%d approvals open", len(open))
			}
			var err error
			if signed {
				sd, serr := alice.Sign(open[0], core.ApproveToolCall("c1"))
				if serr != nil {
					t.Fatal(serr)
				}
				err = st2.ToolApproval(open[0].ID).Submit(t.Context(), sd)
			} else {
				err = st2.ToolApproval(open[0].ID).Approve(t.Context())
			}
			if err != nil {
				t.Fatal(err)
			}
			if _, err := w2.Wake(t.Context(), s2.Key()); errors.Is(err, thread.ErrDamaged) != (tc.paid == nil) {
				t.Errorf("signed %v, %s: wake: %v", signed, tc.name, err)
			}
			if !slices.Equal(p.paid, tc.paid) {
				t.Errorf("signed %v, %s: paid %v, want %v", signed, tc.name, p.paid, tc.paid)
			}
		}
	}
}

// On a session that takes signed decisions only, an allow grant decides
// while the signed "always" that minted it verifies: also after an
// import, not once its key left the ring, not in a fork (the signature
// names the session), and never when it was written into an export
// without one.
func TestSignedOnlySessionTakesOnlyASignedGrant(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	bob := thread.ApproverKey{ID: "bob", Secret: []byte("bob-secret-012345678901")}
	pay := func(id string) wefttest.Step { return callPay(id, `{"amount":100}`) }
	for _, tc := range []struct {
		name   string
		always bool
		ring   *thread.Keyring
		fork   bool
		change func(*journal.Exported)
		runs   bool
	}{
		{name: "signed always", always: true, ring: mustRing(t, alice), runs: true},
		{name: "signed always, forked", always: true, ring: mustRing(t, alice), fork: true},
		{name: "its key is gone", always: true, ring: mustRing(t, bob)},
		{name: "approved once", ring: mustRing(t, alice)},
		{name: "forged beside a signed approval", ring: mustRing(t, alice), change: func(x *journal.Exported) { forgeGrant(t, x) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p := &till{keys: newKMS()}
			st, w, d := p.open(t, mustRing(t, alice), p.agent(pay("c1"), wefttest.Say("ok")), thread.RequireSignedDecisions())
			s := st.Session(thread.SessionKey{ID: "s"})
			if _, err := s.Start(t.Context(), d); err != nil {
				t.Fatal(err)
			}
			wakeSent := func(w *thread.Worker, s *thread.Session) {
				t.Helper()
				if _, err := s.Send(t.Context(), core.User("pay")); err != nil {
					t.Fatal(err)
				}
				if _, err := w.Wake(t.Context(), s.Key()); err != nil {
					t.Fatal(err)
				}
			}
			wakeSent(w, s)
			a := mustPending(t, s)[0]
			sign := func() (thread.SignedDecision, error) { return alice.Sign(a, core.ApproveToolCall("c1")) }
			if tc.always {
				sign = func() (thread.SignedDecision, error) { return alice.SignApproveAlways(a) }
			}
			sd, err := sign()
			if err != nil {
				t.Fatal(err)
			}
			if err := st.ToolApproval(a.ID).Submit(t.Context(), sd); err != nil {
				t.Fatal(err)
			}
			if _, err := w.Wake(t.Context(), s.Key()); err != nil {
				t.Fatal(err)
			}
			if tc.fork {
				if s, err = s.Fork(t.Context(), mustLeaf(t, s)); err != nil {
					t.Fatal(err)
				}
			}
			st2, w2, _ := p.open(t, tc.ring, p.agent(pay("c2"), wefttest.Say("ok")), thread.RequireSignedDecisions())
			s2 := moved(t, s, st2, func(x *journal.Exported) {
				if tc.change != nil {
					tc.change(x)
				}
			})
			wakeSent(w2, s2)
			if ran, open := len(p.paid) == 2, len(mustPending(t, s2)); ran != tc.runs || ran == (open == 1) {
				t.Errorf("paid %v, %d approvals open; want the second call run %v", p.paid, open, tc.runs)
			}
		})
	}
}

// forgeGrant appends to x, with public functions and no secret, a grant of
// every "pay" call.
func forgeGrant(t *testing.T, x *journal.Exported) {
	t.Helper()
	last := x.Records[len(x.Records)-1]
	prev, err := journal.DecodeEnvelope(last.Envelope)
	if err != nil {
		t.Fatal(err)
	}
	id, err := journal.NewRecordID(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	head, err := journal.CanonicalHead(journal.GrantHead{Tool: "pay", Via: "user"})
	if err != nil {
		t.Fatal(err)
	}
	body := []byte(`{}`)
	commit, err := journal.Commit([]byte("not the secret"), body)
	if err != nil {
		t.Fatal(err)
	}
	r := journal.Record{ID: id, Kind: journal.KindGrant, V: 1, Flags: journal.FlagCritical, Commit: commit, Head: head,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(body)), Inline: body}}
	envs, _, err := journal.SealBatch([]journal.Record{r}, prev.Seq, prev.Epoch, prev.At, journal.ChainHash(last.Envelope))
	if err != nil {
		t.Fatal(err)
	}
	x.Records = append(x.Records, journal.ExportedRecord{Envelope: envs[0], Payload: r.Payload})
}

// Two calls of one step wait with equal arguments and other tools. Whoever
// can write the store, and holds no secret, puts the second one's stored
// payload in the place of the first's: the signed approval of "look" must
// not run "wipe".
func TestApprovalNeverRunsAnotherWaitingCall(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")}
	for _, tc := range []struct {
		look, wipe string // the calls' ids
		swap       bool
	}{{"c1", "c2", false}, {"c1", "c2", true}, {"", "", false}, {"", "", true}} {
		swap := tc.swap
		p := &till{keys: newKMS()}
		var ran []string
		tool := func(name string) *core.ToolDef {
			return core.RawTool(name, "T.", &core.Schema{Type: "object"}, func(context.Context, json.RawMessage) (string, error) { ran = append(ran, name); return "ok", nil }, core.RequireApproval())
		}
		ag := func(steps ...wefttest.Step) *core.Agent {
			return core.New(wefttest.Script(steps...), tool("look"), tool("wipe"))
		}
		st, w, d := p.open(t, mustRing(t, alice), ag(wefttest.ToolCalls(wefttest.Call{ID: tc.look, Name: "look", Args: `{"db":"x"}`}, wefttest.Call{ID: tc.wipe, Name: "wipe", Args: `{"db":"x"}`})), thread.RequireSignedDecisions())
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
		var look thread.ToolApproval
		for _, a := range mustPending(t, s) {
			if a.Call.Name == "look" {
				look = a
			}
		}
		sd, err := alice.Sign(look, core.ApproveToolCall(look.Call.ID))
		if err != nil {
			t.Fatal(err)
		}
		st2, w2, _ := p.open(t, mustRing(t, alice), ag(wefttest.Say("done")), thread.RequireSignedDecisions())
		s2 := moved(t, s, st2, func(x *journal.Exported) {
			var at []int
			for i, r := range x.Records {
				if e, _ := journal.DecodeEnvelope(r.Envelope); e.Kind == journal.KindWait {
					at = append(at, i)
				}
			}
			if !swap {
				return
			}
			e2, _ := journal.DecodeEnvelope(x.Records[at[1]].Envelope)
			var recs []journal.Record
			for i := range x.Records {
				r, _ := journal.DecodeEnvelope(x.Records[i].Envelope)
				r.Payload = x.Records[i].Payload
				if i == at[0] {
					r.Commit, r.Payload = e2.Commit, x.Records[at[1]].Payload
				}
				recs = append(recs, r)
			}
			reseal(t, x, recs)
		})
		if err := st2.ToolApproval(look.ID).Submit(t.Context(), sd); swap && !errors.Is(err, thread.ErrBadSignature) || !swap && err != nil {
			t.Fatalf("%+v: Submit: %v", tc, err)
		}
		_, err = w2.Wake(t.Context(), s2.Key())
		if swap && len(ran) != 0 || !swap && (len(ran) != 1 || ran[0] != "look" || err != nil) {
			t.Errorf("%+v: the signature on look ran %v, %v", tc, ran, err)
		}
	}
}

// reseal writes recs back into x under a new chain, which needs no secret.
func reseal(t *testing.T, x *journal.Exported, recs []journal.Record) {
	t.Helper()
	prev := recs[0].Prev
	for i, r := range recs {
		at, epoch := r.At, r.Epoch
		envs, _, err := journal.SealBatch([]journal.Record{r}, uint64(i), epoch, at, prev)
		if err != nil {
			t.Fatal(err)
		}
		x.Records[i] = journal.ExportedRecord{Envelope: envs[0], Payload: r.Payload}
		prev = journal.ChainHash(envs[0])
	}
}
