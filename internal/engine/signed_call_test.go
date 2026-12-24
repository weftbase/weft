package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// rewrite puts the session in a new store as change leaves it, its chain
// built again over the changed records: what whoever can write the store,
// and holds neither the session's secret nor an approver key, can do.
func (m *moneyEnv) rewrite(change func(h *journal.Header, rs []journal.Record) []journal.Record) {
	m.t.Helper()
	var file bytes.Buffer
	if err := journal.Export(ctx, m.raw, m.k, &file); err != nil {
		m.t.Fatal(err)
	}
	x, err := journal.ReadExport(&file)
	if err != nil {
		m.t.Fatal(err)
	}
	h, err := journal.ReadHeader(ctx, m.raw, m.k)
	if err != nil {
		m.t.Fatal(err)
	}
	var rs []journal.Record
	for _, r := range m.read() {
		r.Payload.Inline = bytes.Clone(r.Payload.Inline)
		rs = append(rs, r.Record)
	}
	rows := m.inbox()
	rs = change(&h, rs)
	y, err := journal.Copy(h, x.MinReader, rs)
	if err != nil {
		m.t.Fatal(err)
	}
	y.Reserve, y.OpenTurn = x.Reserve, x.OpenTurn
	to := memstore.New(m.clk.Now)
	if _, err := to.Import(ctx, y); err != nil {
		m.t.Fatal(err)
	}
	m.raw, m.store.Store = to, to
	m.env.store = views(m.t, to)
	for _, r := range rows {
		if _, err := to.Offer(ctx, m.k, journal.InboxMsg{Kind: r.Kind, DedupeKey: r.DedupeKey, From: r.From, Target: r.Target, Head: r.Head, Payload: r.Payload}); err != nil {
			m.t.Fatal(err)
		}
	}
	m.clk.Add(ttl)
}

// setHead sets field k of r's head; nil removes it.
func setHead(t *testing.T, r *journal.Record, k string, v any) {
	t.Helper()
	h := map[string]any{}
	d := json.NewDecoder(bytes.NewReader(r.Head))
	d.UseNumber()
	if err := d.Decode(&h); err != nil {
		t.Fatal(err)
	}
	h[k] = v
	if v == nil {
		delete(h, k)
	}
	b, err := journal.CanonicalHead(h)
	if err != nil {
		t.Fatal(err)
	}
	r.Head = b
}

// at are the places in rs of the records of kind and phase.
func at(rs []journal.Record, kind, phase string) (out []int) {
	for i, r := range rs {
		if r.Kind == kind && r.Phase == phase {
			out = append(out, i)
		}
	}
	return out
}

// trade swaps the payloads of a and b with their commitments.
func trade(a, b *journal.Record) {
	a.Payload, b.Payload, a.Commit, b.Commit = b.Payload, a.Payload, b.Commit, a.Commit
}

// say puts to in the place of from, in pairs, in each model answer.
func say(rs []journal.Record, pairs ...string) {
	for _, i := range at(rs, journal.KindModel, journal.PhaseResult) {
		rs[i].Payload.Inline = []byte(strings.NewReplacer(pairs...).Replace(string(rs[i].Payload.Inline)))
	}
}

func (m *moneyEnv) waitOf(tool string) *Wait {
	m.t.Helper()
	for _, ts := range m.fold().Steps {
		if ts.Wait != nil && ts.Wait.Name == tool {
			return ts.Wait
		}
	}
	m.t.Fatalf("no wait of %s", tool)
	return nil
}

// signedWorker is worker for a session that takes signed decisions only,
// whatever its header says.
func (m *moneyEnv) signedWorker(hook func(Boundary) bool) Worker {
	w := m.worker(hook)
	w.RequireSigned = true
	return w
}

// committed has the session itself take payloads as custom records, and
// gives each back with the commitment the session's secret made.
func (m *moneyEnv) committed(payloads ...string) []journal.Record {
	m.t.Helper()
	for i, p := range payloads {
		if _, err := (Inbox{Store: m.env.store}).Custom(ctx, m.k, user, fmt.Sprint("custom", i), "note", []byte(p)); err != nil {
			m.t.Fatal(err)
		}
	}
	m.clk.Add(ttl)
	_ = m.signedWorker(beforeTool).Wake(ctx, m.k)
	var out []journal.Record
	for _, r := range m.read() {
		if r.Kind == journal.KindCustom {
			out = append(out, r.Record)
		}
	}
	if len(out) != len(payloads) {
		m.t.Fatalf("%d custom records, want %d", len(out), len(payloads))
	}
	return out
}

func beforeTool(b Boundary) bool { return b.Kind == BToolBefore }

// killed wakes the session until it dies right before a tool runs.
func (m *moneyEnv) killed() {
	m.t.Helper()
	m.clk.Add(ttl)
	if err := m.signedWorker(beforeTool).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
		m.t.Fatalf("the wake: %v, want it killed", err)
	}
}

// Whoever can write the store, and holds neither an approver key nor the
// session's secret, makes no call run that the approver did not see and
// sign: not another tool, not other arguments, not with fewer approvers,
// not once more.
func TestSignedCallsAgainstAStoreWriter(t *testing.T) {
	ask := Tool{Class: journal.ClassNever, Approval: true}
	two, keyed, rule := ask, ask, ask
	two.Quorum = 2
	keyed.Class, keyed.Always = journal.ClassKeyed, true
	rule.Class = journal.ClassKeyed
	rule.Rule = func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" }
	pays := func(m *moneyEnv, model, tool, amount string) string {
		b, err := journal.Marshal(map[string]any{"model": model, "call": "c1", "name": tool, "args": json.RawMessage(`{"amount":` + amount + `}`)})
		if err != nil {
			m.t.Fatal(err)
		}
		return string(b)
	}
	forgedApprovals := func(n int) func(*moneyEnv) {
		return func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			w := m.waitOf("payout")
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				last := rs[len(rs)-1]
				for i := range n {
					r := m.rec(journal.KindDecision, "", w.Head.Step, 0, journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove,
						Sig: &journal.Sig{KeyID: fmt.Sprint("dk", i+1), Alg: SigAlgHMAC, Value: "00"}}, `{}`)
					r.ID += fmt.Sprint(i)
					r.Flags, r.Epoch, r.At, r.End = journal.FlagCritical, last.Epoch, last.At, true
					rs = append(rs, r)
				}
				return rs
			})
		}
	}
	editUndone := func(rs []journal.Record) {
		w := at(rs, journal.KindWait, "")
		var h journal.WaitHead
		if err := json.Unmarshal(rs[w[0]].Head, &h); err != nil {
			t.Fatal(err)
		}
		rs[w[1]].Payload, rs[w[1]].Commit = rs[w[0]].Payload, rs[w[0]].Commit
		setHead(t, &rs[w[1]], "commitment", h.Commitment)
		for _, i := range at(rs, journal.KindTool, journal.PhaseIntent) {
			rs[i].Payload, rs[i].Commit = rs[w[0]].Payload, rs[w[0]].Commit
		}
	}
	edit := func(m *moneyEnv, args string) {
		d := DecisionFor(m.waitOf("refund"), OutcomeEdit)
		d.Args = json.RawMessage(args)
		m.decideAs("d1", "dk1", d)
	}
	asIntent := func(fork bool) func(*moneyEnv) {
		return func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.rewrite(func(h *journal.Header, rs []journal.Record) []journal.Record {
				r := &rs[at(rs, journal.KindWait, "")[0]]
				id, err := journal.StepRecordID(r.Step, journal.PhaseIntent, 0, r.Attempt)
				if err != nil {
					t.Fatal(err)
				}
				r.ID, r.Kind, r.Phase = id, journal.KindTool, journal.PhaseIntent
				if r.Head, err = journal.CanonicalHead(journal.ToolIntentHead{Key: "k1:" + strings.Repeat("0", 32), KeyScheme: journal.KeySchemeK1,
					Class: journal.ClassSafe, TTLMs: 3600_000, Holder: "a" + strings.Repeat("0", 32)}); err != nil {
					t.Fatal(err)
				}
				if fork {
					h.ForkOf = &journal.ForkRef{Session: "other", Seq: uint64(len(rs)), ID: rs[len(rs)-1].ID, Hash: "h1:" + strings.Repeat("0", 64)}
				}
				return rs
			})
		}
	}
	// afterCrash runs the approved call up to its handler, then puts
	// another call, committed by the session itself, in its intent, its
	// wait and the model's answer.
	afterCrash := func(tool, amount string, change func(rs, old []journal.Record)) func(*moneyEnv) {
		return func(m *moneyEnv) {
			m.killed()
			var model, answer string
			for _, r := range m.read() {
				if r.Kind == journal.KindModel && r.Phase == journal.PhaseResult {
					model = r.Step
					answer = strings.NewReplacer("refund", tool, `"amount":100`, `"amount":`+amount).Replace(string(r.Payload.Inline))
				}
			}
			forged := m.committed(pays(m, model, tool, amount), answer)
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				old := slices.Clone(rs)
				for _, i := range slices.Concat(at(rs, journal.KindTool, journal.PhaseIntent), at(rs, journal.KindWait, "")) {
					rs[i].Payload, rs[i].Commit = forged[0].Payload, forged[0].Commit
				}
				for _, i := range at(rs, journal.KindModel, journal.PhaseResult) {
					rs[i].Payload, rs[i].Commit = forged[1].Payload, forged[1].Commit
				}
				if change != nil {
					change(rs, old)
				}
				return rs
			})
		}
	}
	type attack struct {
		name  string
		tool  Tool
		calls []Call
		do    func(m *moneyEnv)
	}
	run := func(name string, tc attack, worker func(*moneyEnv) Worker) {
		t.Run(name, func(t *testing.T) {
			calls := tc.calls
			if calls == nil {
				calls = []Call{money("c1", "refund", "100")}
			}
			m := newMoneyEnv(t, nil, tc.tool, calls...)
			tc.do(m)
			intents := func() (n int) {
				for _, r := range m.read() {
					if r.Phase == journal.PhaseIntent && r.Kind != journal.KindModel {
						n++
					}
				}
				return n
			}
			before := intents()
			for range 3 {
				err := worker(m).Wake(ctx, m.k)
				t.Logf("wake: %v", err)
				m.clk.Add(ttl)
			}
			if n := intents() - before; len(m.ran) != 0 || n != 0 {
				t.Errorf("ran %v, %d intents written", m.ran, n)
			}
			// The turn can be ended.
			m.cancel("stop")
			m.wake(worker(m))
			if !m.turn().Ended || len(m.ran) != 0 {
				t.Errorf("after a cancel: ended %v, ran %v", m.turn().Ended, m.ran)
			}
		})
	}
	for _, tc := range []attack{
		{"two waiting calls trade places, in the answer too", ask, []Call{money("", "refund", "100"), money("", "payout", "100")}, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				w := at(rs, journal.KindWait, "")
				trade(&rs[w[0]], &rs[w[1]])
				say(rs, `"refund"`, `"payout"`, `"payout"`, `"refund"`)
				return rs
			})
		}},
		{"a quorum lowered after one signed", two, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				setHead(t, &rs[at(rs, journal.KindWait, "")[0]], "quorum", nil)
				return rs
			})
		}},
		{"a quorum lowered before one signed", two, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				setHead(t, &rs[at(rs, journal.KindWait, "")[0]], "quorum", nil)
				return rs
			})
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
		}},
		{"an unsigned approval, the header without its flag", ask, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			if _, err := (Inbox{Store: m.env.store}).Decide(ctx, m.k, user, "d1", DecisionFor(m.waitOf("refund"), OutcomeApprove), SigningKey{}); err != nil {
				t.Fatal(err)
			}
		}},
		{"a made-up approval", ask, []Call{money("c1", "payout", "100")}, forgedApprovals(1)},
		{"two made-up approvals", two, []Call{money("c1", "payout", "100")}, forgedApprovals(2)},
		{"an edit undone before the second approver signs", two, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			edit(m, `{"amount":50}`)
			m.wake(m.signedWorker(nil))
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record { editUndone(rs); return rs })
			m.decideAs("d2", "dk2", DecisionFor(m.waitOf("refund"), OutcomeApprove))
		}},
		{"an edit undone after a crash", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			edit(m, `{"amount":50}`)
			m.killed()
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record { editUndone(rs); return rs })
		}},
		{"a wait turned into an intent", ask, nil, asIntent(false)},
		{"a wait turned into an intent, in what calls itself a fork", ask, nil, asIntent(true)},
		{"a waiting call the session committed itself", ask, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			w := m.waitOf("refund")
			forged := m.committed(pays(m, w.Model, "payout", "100"))
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				i := at(rs, journal.KindWait, "")[0]
				rs[i].Payload, rs[i].Commit = forged[0].Payload, forged[0].Commit
				say(rs, "refund", "payout")
				return rs
			})
			m.decideAs("d1", "dk1", DecisionFor(w, OutcomeApprove))
		}},
		{"an approved call the session committed itself, after a crash", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			afterCrash("payout", "900", nil)(m)
		}},
		{"an approved call once more, as if it was edited since", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			w := m.waitOf("refund")
			m.decideAs("d1", "dk1", DecisionFor(w, OutcomeApprove))
			m.killed()
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				wait, dec := &rs[at(rs, journal.KindWait, "")[0]], at(rs, journal.KindDecision, "")[0]
				wait.Rev = 1
				setHead(t, wait, "rev", 1)
				r := m.rec(journal.KindDecision, journal.PhaseApproved, w.Head.Step, 0, journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove}, `{}`)
				r.Rev, r.Flags, r.Epoch, r.At, r.End = 1, journal.FlagCritical, rs[dec].Epoch, rs[dec].At, true
				var err error
				if r.ID, err = journal.StepRecordID(r.Step, r.Phase, 1, 0); err != nil {
					t.Fatal(err)
				}
				return append(rs[:dec+1], r)
			})
		}},
		{"the same, its approval gone", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			afterCrash("payout", "900", func(rs, _ []journal.Record) {
				for _, i := range slices.Concat(at(rs, journal.KindWait, ""), at(rs, journal.KindDecision, "")) {
					rs[i].Kind, rs[i].Flags, rs[i].Step, rs[i].Rev, rs[i].Attempt = journal.KindInbox, 0, "", 0, 0
					rs[i].Phase, rs[i].Head = journal.PhaseNote, []byte(`{"input_id":"0"}`)
				}
			})(m)
		}},
		{"the same, its approval made a grant", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			afterCrash("payout", "900", func(rs, _ []journal.Record) {
				d := at(rs, journal.KindDecision, "")[0]
				id, at1, epoch, commit := "g"+strings.Repeat("0", 32), rs[d].At, rs[d].Epoch, rs[d].Commit
				rs[d] = m.rec(journal.KindGrant, "", "", 0, journal.GrantHead{Tool: "payout"}, `{}`)
				rs[d].ID, rs[d].At, rs[d].Epoch, rs[d].Commit, rs[d].Attempt = id, at1, epoch, commit, 0
				w := &rs[at(rs, journal.KindWait, "")[0]]
				w.Kind, w.Flags, w.Step, w.Rev, w.Attempt = journal.KindInbox, 0, "", 0, 0
				w.Phase, w.Head = journal.PhaseNote, []byte(`{"input_id":"0"}`)
				for _, i := range at(rs, journal.KindTool, journal.PhaseIntent) {
					setHead(t, &rs[i], "authz", []journal.Ref{{Journal: m.k.ID, Seq: uint64(d + 1)}})
				}
			})(m)
		}},
		{"a call past the arguments of its signed always, after a crash", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			d := DecisionFor(m.waitOf("refund"), OutcomeApprove)
			d.Always = true
			m.decideAs("d1", "dk1", d)
			afterCrash("refund", "900", func(rs, old []journal.Record) {
				w := at(rs, journal.KindWait, "")[0]
				rs[w].Payload, rs[w].Commit = old[w].Payload, old[w].Commit
				for _, i := range at(rs, journal.KindTool, journal.PhaseIntent) {
					setHead(t, &rs[i], "authz", []journal.Ref{{Journal: m.k.ID, Seq: uint64(at(rs, journal.KindGrant, "")[0] + 1)}})
				}
			})(m)
		}},
		{"an approval of another request of the step, after a crash", keyed, nil, func(m *moneyEnv) {
			m.wake(m.signedWorker(nil))
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			m.killed()
			m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
				setHead(t, &rs[at(rs, journal.KindWait, "")[0]], "wait_id", "w"+strings.Repeat("a", 26))
				return rs
			})
		}},
		{"a call its tool's rule approved, after a crash", rule, nil, afterCrash("refund", "900", nil)},
	} {
		run(tc.name, tc, func(m *moneyEnv) Worker { return m.signedWorker(nil) })
		if tc.tool.Quorum > 1 { // where only signatures count in any session
			run(tc.name+", no session setting", tc, func(m *moneyEnv) Worker { return m.worker(nil) })
		}
	}
}

// A finished call does not run again under the key of one that has yet to
// run: the two changed places in the store, in the model's answer too.
func TestFinishedCallDoesNotRunUnderAnotherKey(t *testing.T) {
	m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed}, money("", "payout", "900"), money("", "refund", "1"))
	n := 0
	if err := m.worker(func(b Boundary) bool {
		if b.Kind == BToolBefore {
			n++
		}
		return n == 2
	}).Wake(ctx, m.k); !errors.Is(err, ErrKilled) || len(m.ran) != 1 {
		t.Fatalf("the first wake: %v, ran %v; want one call run", err, m.ran)
	}
	m.rewrite(func(_ *journal.Header, rs []journal.Record) []journal.Record {
		in := at(rs, journal.KindTool, journal.PhaseIntent)
		trade(&rs[in[0]], &rs[in[1]])
		say(rs, `"refund"`, `"payout"`, `"payout"`, `"refund"`, `"amount":1}`, `"amount":900}`, `"amount":900}`, `"amount":1}`)
		return rs
	})
	if err := m.worker(nil).Wake(ctx, m.k); !errors.Is(err, ErrDamaged) || len(m.ran) != 1 {
		t.Errorf("the wake gives %v, ran %v; want ErrDamaged and nothing more", err, m.ran)
	}
}

// What people and rules did allow runs, also when the worker dies right
// before or right after the call: each signature is checked again over the
// call as it runs, and a right one always holds.
func TestSignedCallsRecoverAfterACrash(t *testing.T) {
	ask := Tool{Class: journal.ClassKeyed, Approval: true}
	two, rule := ask, ask
	two.Quorum = 2
	rule.Rule = func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" }
	approve := func(m *moneyEnv, key string) { m.decideAs(key, key, DecisionFor(m.waitOf("refund"), OutcomeApprove)) }
	edit := func(m *moneyEnv, key, args string) {
		d := DecisionFor(m.waitOf("refund"), OutcomeEdit)
		d.Args = json.RawMessage(args)
		m.decideAs("edit "+key, key, d)
	}
	for _, tc := range []struct {
		name string
		tool Tool
		do   func(m *moneyEnv) // up to the last decision, which the wake that dies applies
		want string
	}{
		{"approved", ask, func(m *moneyEnv) { approve(m, "dk1") }, `{"amount":100}`},
		{"edited", ask, func(m *moneyEnv) { edit(m, "dk1", `{"to":"\u2028", "amount":7.50}`) }, `{"to":"\u2028","amount":7.50}`},
		{"approved by two", two, func(m *moneyEnv) { approve(m, "dk1"); m.wake(m.signedWorker(nil)); approve(m, "dk2") }, `{"amount":100}`},
		{"approved by two, the tool asks for one since", two, func(m *moneyEnv) {
			approve(m, "dk1")
			m.wake(m.signedWorker(nil))
			approve(m, "dk2")
			m.tools[0].Quorum = 0
		}, `{"amount":100}`},
		{"edited by one, approved by the other", two, func(m *moneyEnv) { edit(m, "dk1", `{"amount":50}`); m.wake(m.signedWorker(nil)); approve(m, "dk2") }, `{"amount":50}`},
		{"edited by one, then by the other, then approved", two, func(m *moneyEnv) {
			edit(m, "dk1", `{"amount":50}`)
			m.wake(m.signedWorker(nil))
			edit(m, "dk2", `{"amount":40}`)
			m.wake(m.signedWorker(nil))
			approve(m, "dk1")
		}, `{"amount":40}`},
		{"approved by the tool's rule", rule, nil, `{"amount":100}`},
	} {
		for _, dies := range []string{BToolBefore, BToolAfter} {
			t.Run(tc.name+", "+dies, func(t *testing.T) {
				m := newMoneyEnv(t, nil, tc.tool, money("c1", "refund", "100"))
				if tc.do != nil {
					m.wake(m.signedWorker(nil))
					tc.do(m)
				}
				if err := m.signedWorker(func(b Boundary) bool { return b.Kind == dies }).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
					t.Fatalf("the wake: %v, want it killed", err)
				}
				m.ran = nil
				m.clk.Add(ttl)
				m.wake(m.signedWorker(nil))
				if len(m.ran) != 1 || !sameJSON(t, strings.TrimPrefix(m.ran[0], "refund"), tc.want) || !m.turn().Ended {
					t.Errorf("ran %q, ended %v; want %s once", m.ran, m.turn().Ended, tc.want)
				}
			})
		}
	}
}

func sameJSON(t *testing.T, a, b string) bool {
	t.Helper()
	var x, y any
	if err := errors.Join(json.Unmarshal([]byte(a), &x), json.Unmarshal([]byte(b), &y)); err != nil {
		t.Fatal(err)
	}
	return fmt.Sprint(x) == fmt.Sprint(y)
}

// A signed answer that can no longer run the call is kept as evidence with
// its reason, the call goes on waiting, and a deny still ends it.
func TestSignedAnswersThatNoLongerCount(t *testing.T) {
	ask := Tool{Class: journal.ClassNever, Approval: true}
	two := ask
	two.Quorum = 2
	alone := func(m *moneyEnv) Worker { // dk1's key has left the ring
		w := m.signedWorker(nil)
		w.DecisionKeys = map[string][]byte{"dk2": dk2}
		return w
	}
	for _, tc := range []struct {
		name string
		tool Tool
		do   func(m *moneyEnv) Worker
		want Refusal
	}{
		{"signed before weft 0.29", ask, func(m *moneyEnv) Worker {
			w := m.waitOf("refund")
			head, err := journal.CanonicalHead(journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove,
				Sig: &journal.Sig{Alg: SigAlgScheme1, KeyID: "dk1", Value: "00"}})
			if err != nil {
				t.Fatal(err)
			}
			m.offerRaw(journal.InboxMsg{Kind: RowDecision, DedupeKey: "decision:old", From: "user", Target: w.Head.Step, Head: head})
			return m.signedWorker(nil)
		}, RefusedOldSignature},
		{"the first approver's key is gone", two, func(m *moneyEnv) Worker {
			m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			m.wake(m.signedWorker(nil))
			m.decideAs("d2", "dk2", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			return alone(m)
		}, RefusedQuorumUnverified},
		{"the tool asks for two approvers since", ask, func(m *moneyEnv) Worker {
			m.decideAs("d2", "dk2", DecisionFor(m.waitOf("refund"), OutcomeApprove))
			for i := range m.tools {
				m.tools[i].Quorum = 2
			}
			return m.signedWorker(nil)
		}, RefusedQuorum},
		{"an edit, the tool asks for two approvers since", ask, func(m *moneyEnv) Worker {
			d := DecisionFor(m.waitOf("refund"), OutcomeEdit)
			d.Args = json.RawMessage(`{"amount":50}`)
			m.decideAs("d2", "dk2", d)
			for i := range m.tools {
				m.tools[i].Quorum = 2
			}
			return m.signedWorker(nil)
		}, RefusedQuorum},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMoneyEnv(t, nil, tc.tool, money("c1", "refund", "100"))
			m.wake(m.signedWorker(nil))
			w := tc.do(m)
			m.wake(w)
			recs := m.read()
			var last journal.StoredRecord
			for _, r := range recs {
				if r.Kind == journal.KindDecision {
					last = r
				}
			}
			var n journal.NoteHead
			if err := json.Unmarshal(recs[last.Seq].Head, &n); err != nil || Refusal(n.Reason) != tc.want {
				t.Errorf("kept for %q, %v; want %q", n.Reason, err, tc.want)
			}
			if m.turn().Ended || len(m.ran) != 0 {
				t.Fatalf("ended %v, ran %v; want the call waiting", m.turn().Ended, m.ran)
			}
			m.decideAs("no", "dk2", DecisionFor(m.waitOf("refund"), OutcomeDeny))
			m.wake(w)
			if !m.turn().Ended || len(m.ran) != 0 {
				t.Errorf("after a deny: ended %v, ran %v", m.turn().Ended, m.ran)
			}
		})
	}
}

// fullOnce is a changedStore that refuses one append for want of room, the
// first that full names, and shows the changed records from then on.
type fullOnce struct {
	*changedStore
	full func(journal.Record) bool
	done bool
}

func (s *fullOnce) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if !s.done && slices.ContainsFunc(b.Records, s.full) {
		s.done = true
		s.on.Store(true)
		limit := journal.CapSegmentRecords.Limit()
		return nil, time.Time{}, &journal.CapError{Cap: journal.CapSegmentRecords, Limit: limit, Got: limit + 1}
	}
	return s.changedStore.Append(ctx, k, c, b)
}

// A wake that reads its records again, after an append the store refused,
// checks what it reads as it did at its start.
func TestRecordsChangedWhileAWakeRuns(t *testing.T) {
	ask := Tool{Class: journal.ClassKeyed, Approval: true}
	approve := func(m *moneyEnv) {
		m.wake(m.signedWorker(nil))
		m.decideAs("d1", "dk1", DecisionFor(m.waitOf("refund"), OutcomeApprove))
		m.decideAs("d2", "dk1", DecisionFor(m.waitOf("payout"), OutcomeApprove))
	}
	for _, tc := range []struct {
		name   string
		calls  []Call
		change func([]journal.StoredRecord)
		do     func(*moneyEnv)
		full   func(journal.Record) bool
		ran    []string
	}{
		{"an approved call about to start", []Call{money("c1", "refund", "100"), money("c2", "payout", "100")},
			replace(journal.KindTool, journal.PhaseIntent, `payout","args":{"amount":100`, `payout","args":{"amount":900`), approve,
			func(r journal.Record) bool { return r.Kind == journal.KindTool && r.Phase == journal.PhaseResult }, []string{`refund{"amount":100}`}},
		{"the model's answer", []Call{money("c1", "refund", "100")},
			replace(journal.KindModel, journal.PhaseResult, `"refund"`, `"payout"`), nil,
			func(r journal.Record) bool { return r.Kind == journal.KindWait }, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMoneyEnv(t, tc.change, ask, tc.calls...)
			if tc.do != nil {
				tc.do(m)
			}
			w := m.signedWorker(nil)
			w.Store = &fullOnce{changedStore: m.store, full: tc.full}
			if err := w.Wake(ctx, m.k); !errors.Is(err, ErrDamaged) || !slices.Equal(m.ran, tc.ran) {
				t.Errorf("the wake gives %v, ran %v; want ErrDamaged and %v", err, m.ran, tc.ran)
			}
		})
	}
}

// A signed "always" is for the session and the arguments it was signed for.
// Its records put into another session, which then calls itself a fork of
// the first, or its grant pointed at a part of the arguments, let no call
// run.
func TestSignedAlwaysHoldsForWhatWasSigned(t *testing.T) {
	for _, tc := range []struct {
		name  string
		again Call
		k     string
		runs  int
	}{
		{"as signed", money("c1", "refund", "1e2"), "s1", 2},
		{"in another session", money("c1", "refund", "100"), "s2", 1},
		{"its grant for a part of the arguments", money("c1", "refund", `900,"extra":{"amount":100}`), "s1", 1},
		{"its grant for other arguments", money("c1", "refund", "900"), "s1", 1},
		{"its grant for another tool", money("c1", "payout", "100"), "s1", 1},
		{"its grant beside a plain approve", money("c2", "refund", "100"), "s1", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed, Approval: true, Always: true}, money("c1", "refund", "100"))
			m.wake(m.signedWorker(nil))
			d := DecisionFor(m.waitOf("refund"), OutcomeApprove)
			plain, err := SignDecision(ctx, SigningKey{ID: "dk1", Key: decKey}, m.k, d)
			if err != nil {
				t.Fatal(err)
			}
			d.Always = true
			m.decideAs("d1", "dk1", d)
			m.wake(m.signedWorker(nil))
			m.rewrite(func(h *journal.Header, rs []journal.Record) []journal.Record {
				if tc.again.ID == "c2" { // what the person signed was no "always"
					r := &rs[at(rs, journal.KindDecision, "")[0]]
					setHead(t, r, "always", nil)
					setHead(t, r, "sig", plain.Sig)
				}
				if tc.again.Name == "payout" {
					setHead(t, &rs[at(rs, journal.KindGrant, "")[0]], "tool", "payout")
				}
				if h.ID != tc.k {
					h.ForkOf = &journal.ForkRef{Session: h.ID, Seq: uint64(len(rs)), ID: rs[len(rs)-1].ID, Hash: "h1:" + strings.Repeat("0", 64)}
					h.ID = tc.k
				}
				if g := &rs[at(rs, journal.KindGrant, "")[0]]; strings.Contains(string(tc.again.Args), "extra") {
					g.Payload.Inline = bytes.Replace(g.Payload.Inline, []byte(`"pointer":""`), []byte(`"pointer":"/extra"`), 1)
				} else if string(tc.again.Args) == `{"amount":900}` {
					g.Payload.Inline = bytes.Replace(g.Payload.Inline, []byte("100"), []byte("900"), 1)
				}
				return rs
			})
			m.k.ID = tc.k
			m.offer("msg2", "again")
			model := modelFunc(func(_ context.Context, req Request) (Response, error) {
				if len(toolResults(req.Transcript)) > 1 {
					return Say("done"), nil
				}
				return CallTools(tc.again), nil
			})
			w := m.signedWorker(beforeTool)
			w.Model = model
			if err := w.Wake(ctx, m.k); (tc.runs == 2) != errors.Is(err, ErrKilled) {
				t.Errorf("the wake up to the call: %v", err)
			}
			m.clk.Add(ttl)
			w = m.signedWorker(nil) // a run found on resume holds to the same
			w.Model = model
			m.wake(w)
			if len(m.ran) != tc.runs {
				t.Errorf("ran %v, want %d", m.ran, tc.runs)
			}
		})
	}
}

// A worker that requires signed decisions records no unsigned grant, also
// where the header does not say so and let it in.
func TestSignedWorkerRecordsNoUnsignedGrant(t *testing.T) {
	for _, signed := range []bool{false, true} {
		m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed, Approval: true, Always: true}, money("c1", "refund", "100"))
		m.grant("g1", Grant{Tool: "refund"})
		w := m.worker(nil)
		w.RequireSigned = signed
		m.wake(w)
		if n := len(m.fold().Grants); (n == 0) != signed || (len(m.ran) == 0) != signed {
			t.Errorf("signed only %v: %d grants recorded, ran %v", signed, n, m.ran)
		}
	}
}

// The record of a rule's approval holds the session's proof only where
// signatures allow calls; elsewhere it is as it always was.
func TestRuleProofOnlyWhereSignaturesCount(t *testing.T) {
	for _, signed := range []bool{false, true} {
		m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed, Approval: true,
			Rule: func(context.Context, core.ToolCallPart) (string, string) { return OutcomeApprove, "" }}, money("c1", "refund", "100"))
		w := m.worker(nil)
		w.RequireSigned = signed
		m.wake(w)
		for _, r := range m.read() {
			if r.Kind == journal.KindDecision && (string(r.Payload.Inline) == `{}`) == signed {
				t.Errorf("signed only %v: the rule's decision holds %s", signed, r.Payload.Inline)
			}
		}
		if len(m.ran) != 1 {
			t.Errorf("signed only %v: ran %v, want once", signed, m.ran)
		}
	}
}
