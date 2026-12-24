package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"regexp"
	"slices"
	"sync/atomic"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// changedStore gives back, while on, records that change edited: what
// someone who can write the store, and holds no secret, put there.
type changedStore struct {
	journal.Store
	change func([]journal.StoredRecord)
	on     atomic.Bool
}

func (s *changedStore) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	recs, err := s.Store.Read(ctx, k, 0, 0)
	if err != nil {
		return nil, err
	}
	for i := range recs {
		recs[i].Payload.Inline = bytes.Clone(recs[i].Payload.Inline)
	}
	if s.on.Load() {
		s.change(recs)
	}
	recs = recs[min(after, uint64(len(recs))):]
	if limit > 0 && len(recs) > limit {
		recs = recs[:limit]
	}
	return recs, nil
}

// replace puts to in the place of from in the payload of each record of
// kind and phase that holds it.
func replace(kind, phase, from, to string) func([]journal.StoredRecord) {
	return func(recs []journal.StoredRecord) {
		for i, r := range recs {
			if r.Kind == kind && r.Phase == phase {
				recs[i].Payload.Inline = bytes.ReplaceAll(r.Payload.Inline, []byte(from), []byte(to))
			}
		}
	}
}

// swapFirst puts the payload and the commitment of the second record of
// kind and phase in the place of the first one's.
func swapFirst(kind, phase string) func([]journal.StoredRecord) {
	return func(recs []journal.StoredRecord) {
		var at []int
		for i, r := range recs {
			if r.Kind == kind && r.Phase == phase {
				at = append(at, i)
			}
		}
		recs[at[0]].Payload, recs[at[0]].Commit = recs[at[1]].Payload, recs[at[1]].Commit
	}
}

const (
	refundCall = `"name":"refund"`
	payoutCall = `"name":"payout"`
)

// money is a call of tool over amount.
func money(id, tool, amount string) Call {
	return Call{ID: id, Name: tool, Args: json.RawMessage(`{"amount":` + amount + `}`)}
}

// moneyEnv is a session whose model asks for calls, and answers "done"
// once they have results.
type moneyEnv struct {
	*env
	store *changedStore
	tools []Tool
	calls []Call
	ran   []string
}

func newMoneyEnv(t *testing.T, change func([]journal.StoredRecord), shape Tool, calls ...Call) *moneyEnv {
	return newMoneyEnvOn(t, "memory", change, shape, calls...)
}

func newMoneyEnvOn(t *testing.T, backend string, change func([]journal.StoredRecord), shape Tool, calls ...Call) *moneyEnv {
	m := &moneyEnv{env: newEnvOn(t, backend), calls: calls}
	m.store = &changedStore{Store: m.raw, change: change}
	for _, name := range []string{"refund", "payout"} {
		tool := shape
		tool.Name, tool.Schema = name, []byte(`{"type":"object"}`)
		tool.Run = func(_ context.Context, c ToolCall) (json.RawMessage, error) {
			m.ran = append(m.ran, name+string(c.Args))
			return json.RawMessage(`"ok"`), nil
		}
		m.tools = append(m.tools, tool)
	}
	m.offer("msg1", "pay")
	return m
}

func (m *moneyEnv) worker(hook func(Boundary) bool) Worker {
	w := m.env.worker(m.tools, hook)
	w.Store, w.Parallelism = m.store, 1
	w.DecisionKeys = map[string][]byte{"dk1": decKey, "dk2": dk2}
	w.Model = modelFunc(func(_ context.Context, req Request) (Response, error) {
		if len(toolResults(req.Transcript)) > 0 {
			return Say("done"), nil
		}
		return CallTools(m.calls...), nil
	})
	return w
}

// refused wakes the session with the change in place: ErrDamaged, no tool
// run, and nothing written.
func (m *moneyEnv) refused(what string) {
	m.t.Helper()
	m.store.on.Store(true)
	defer m.store.on.Store(false)
	head, rows, ran := m.stat().HeadSeq, len(m.inbox()), len(m.ran)
	m.clk.Add(ttl)
	if err := m.worker(nil).Wake(ctx, m.k); !errors.Is(err, ErrDamaged) {
		m.t.Errorf("%s: the wake gives %v, want ErrDamaged", what, err)
	}
	if len(m.ran) != ran || m.stat().HeadSeq != head || len(m.inbox()) != rows {
		m.t.Errorf("%s: ran %v, %d records more, %d rows of %d left; want nothing done", what, m.ran[ran:], m.stat().HeadSeq-head, len(m.inbox()), rows)
	}
	m.clk.Add(ttl)
}

// No decision applies to a waiting call whose stored record changed: the
// wake fails with ErrDamaged before it writes a thing, and once the right
// record is back the decision applies.
func TestDecisionOnAChangedCall(t *testing.T) {
	edit := func(w *Wait) Decision {
		d := DecisionFor(w, OutcomeEdit)
		d.Args = json.RawMessage(`{"amount":50}`)
		return d
	}
	outcome := func(o string) func(*Wait) Decision { return func(w *Wait) Decision { return DecisionFor(w, o) } }
	resolve := func(o string) func(*Wait) Decision {
		return func(w *Wait) Decision {
			d := DecisionFor(w, o)
			d.Result = json.RawMessage(`{"error":"by hand"}`)
			return d
		}
	}
	name := replace(journal.KindWait, "", refundCall, payoutCall)
	args := replace(journal.KindWait, "", `"amount":100`, `"amount":900`)
	for _, tc := range []struct {
		name   string
		change func([]journal.StoredRecord)
		decide func(*Wait) Decision
		quorum uint32
		beside []Call   // the calls that wait beside it
		ran    []string // once the right record is back
	}{
		{"approve, another tool", name, outcome(OutcomeApprove), 1, nil, []string{`refund{"amount":100}`}},
		{"approve always, another tool", name, func(w *Wait) Decision { d := DecisionFor(w, OutcomeApprove); d.Always = true; return d }, 1, nil, []string{`refund{"amount":100}`}},
		{"first of two approvals, another tool", name, outcome(OutcomeApprove), 2, nil, nil},
		{"edit, another tool", name, edit, 1, nil, []string{`refund{"amount":50}`}},
		{"edit, other arguments", args, edit, 1, nil, []string{`refund{"amount":50}`}},
		{"edit, the other waiting call", swapFirst(journal.KindWait, ""), edit, 1, []Call{money("c2", "payout", "100")}, []string{`refund{"amount":50}`}},
		{"edit, the other waiting call of the tool", swapFirst(journal.KindWait, ""), edit, 1, []Call{money("c2", "refund", "900")}, []string{`refund{"amount":50}`}},
		{"first of two approvals by edit, another tool", name, edit, 2, nil, nil},
		{"deny, another tool", name, outcome(OutcomeDeny), 1, nil, nil},
		{"resolve, another tool", name, resolve(OutcomeResolve), 1, nil, nil},
		{"resolve with an error, other arguments", args, resolve(OutcomeResolveError), 1, nil, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			calls := append([]Call{money("c1", "refund", "100")}, tc.beside...)
			m := newMoneyEnv(t, tc.change, Tool{Class: journal.ClassNever, Approval: true, Always: true, Quorum: tc.quorum}, calls...)
			m.wake(m.worker(nil))
			var w *Wait
			for _, ts := range m.fold().Steps {
				if ts.Wait.Name == "refund" && string(ts.Wait.Args) == `{"amount":100}` {
					w = ts.Wait
				}
			}
			m.decideAs("d1", "dk1", tc.decide(w))
			m.refused(tc.name)
			m.wake(m.worker(nil))
			if !slices.Equal(m.ran, tc.ran) || len(m.inbox()) != 0 {
				t.Errorf("with the right record back: ran %v, %d rows left; want %v and none", m.ran, len(m.inbox()), tc.ran)
			}
		})
	}
}

// The same for a call approved in an earlier wake, which had no time left
// to start it.
func TestApprovedCallChangedBeforeItsIntent(t *testing.T) {
	m := newMoneyEnv(t, replace(journal.KindWait, "", refundCall, payoutCall), Tool{Class: journal.ClassNever, Approval: true}, money("c1", "refund", "100"))
	m.wake(m.worker(nil))
	w := m.waitOf("refund")
	r := m.rec(journal.KindDecision, journal.PhaseApproved, w.Head.Step, 0, journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove}, `{}`)
	r.Actor = &journal.Actor{Kind: ViaUser, ID: "user"}
	m.write(m.clk.Now(), r)
	m.refused("approved, another tool")
	m.wake(m.worker(nil))
	if !slices.Equal(m.ran, []string{`refund{"amount":100}`}) {
		t.Errorf("with the right record back: ran %v", m.ran)
	}
}

// A call found on resume runs again, or is asked of Reconcile, only as it
// was recorded; and a model answer changed before its calls had records
// starts none of them. With the right record back the call goes on.
func TestRecoveryOfAChangedCall(t *testing.T) {
	name := replace(journal.KindTool, journal.PhaseIntent, refundCall, payoutCall)
	args := replace(journal.KindTool, journal.PhaseIntent, `"amount":100`, `"amount":900`)
	refund := []Call{money("c1", "refund", "100")}
	once := []string{`refund{"amount":100}`}
	for _, tc := range []struct {
		name, class string
		change      func([]journal.StoredRecord)
		calls       []Call
		ran         []string // once the right record is back
	}{
		{"Safe, another tool", journal.ClassSafe, name, refund, once},
		{"Keyed, another tool", journal.ClassKeyed, name, refund, once},
		{"Keyed, other arguments", journal.ClassKeyed, args, refund, once},
		{"Keyed, the other call without an id", journal.ClassKeyed, swapFirst(journal.KindTool, journal.PhaseIntent),
			[]Call{money("", "refund", "100"), money("", "refund", "900")}, append(once, `refund{"amount":900}`)},
		{"Keyed, the other tool's call without an id", journal.ClassKeyed, swapFirst(journal.KindTool, journal.PhaseIntent),
			[]Call{money("", "refund", "100"), money("", "payout", "100")}, append(once, `payout{"amount":100}`)},
		{"never started, another tool", journal.ClassSafe, name, []Call{money("c1", "payout", "1"), money("c2", "refund", "100")}, append([]string{`payout{"amount":1}`}, once...)},
		{"Reconcile, another tool", journal.ClassNever, name, refund, []string{"asked refund"}},
		{"the model's answer, another tool", "", replace(journal.KindModel, journal.PhaseResult, `"refund"`, `"payout"`), refund, once},
	} {
		t.Run(tc.name, func(t *testing.T) {
			m := newMoneyEnv(t, tc.change, Tool{Class: tc.class}, tc.calls...)
			if tc.class == journal.ClassNever {
				for i := range m.tools {
					tool := m.tools[i].Name
					m.tools[i].Reconcile = func(context.Context, ToolCall) (bool, json.RawMessage, error) {
						m.ran = append(m.ran, "asked "+tool)
						return true, json.RawMessage(`"ok"`), nil
					}
				}
			}
			dies := func(b Boundary) bool { return b.Kind == BToolBefore }
			if tc.class == "" { // before the calls have records
				dies = func(b Boundary) bool {
					recs := m.read()
					return b.Kind == BAppendAfter && recs[len(recs)-1].Kind == journal.KindModel && recs[len(recs)-1].Phase == journal.PhaseResult
				}
			}
			if err := m.worker(dies).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
				t.Fatalf("the first wake: %v, want it killed", err)
			}
			m.refused(tc.name)
			m.wake(m.worker(nil))
			if !slices.Equal(m.ran, tc.ran) {
				t.Errorf("with the right record back: ran %v, want %v", m.ran, tc.ran)
			}
		})
	}
}

// A subagent call whose child session does not exist yet hands it the
// recorded input only, and creates no other session: also one that waits
// for a free slot after its receipt, and, once the call was approved by a
// signature, whatever commitment the changed record carries.
func TestChildOfAChangedCall(t *testing.T) {
	input := replace(journal.KindChild, journal.PhaseIntent, "order 7", "order 8")
	id := func(recs []journal.StoredRecord) {
		for i, r := range recs {
			if r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent {
				recs[i].Head = bytes.Replace(r.Head, []byte(`"child_session":"`), []byte(`"child_session":"other`), 1)
			}
		}
	}
	committed := func(recs []journal.StoredRecord) {
		for i, r := range recs {
			if r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent {
				recs[i].Payload.Inline = regexp.MustCompile(`"input":".*order 7`).ReplaceAllFunc(r.Payload.Inline, func(b []byte) []byte {
					return append(bytes.TrimSuffix(b, []byte("7")), '8')
				})
				recs[i].Commit, _ = journal.Commit(salt, recs[i].Payload.Inline)
			}
		}
	}
	for _, tc := range []struct {
		name          string
		change        func([]journal.StoredRecord)
		async, signed bool
	}{
		{"input", input, false, false},
		{"child session", id, false, false},
		{"input, waiting for a slot", replace(journal.KindChild, journal.PhaseIntent, `\"r2\"`, `\"r9\"`), true, false},
		{"input, committed", committed, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newChildEnv(t, "memory")
			c.approval = tc.signed
			st := &changedStore{Store: c.raw, change: tc.change}
			worker := func(hook func(Boundary) bool) Worker {
				w := c.workerFor(c.k, hook)
				w.Store, w.RequireSigned = st, tc.signed
				w.DecisionKeys = map[string][]byte{"dk1": decKey}
				if tc.async {
					w.Tools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), Async(), RunsAgent(testChildAgent), MaxSubagents(1))}
				}
				return w
			}
			dies := func(b Boundary) bool { return b.Kind == BChildBefore }
			if tc.async { // the second subagent call waits
				dies = nil
				c.parentModel = threeDelegations
			}
			c.offer("msg1", "go")
			err := worker(dies).Wake(ctx, c.k)
			if tc.signed && err == nil {
				for _, ts := range c.fold().Steps {
					c.decideAs("d1", "dk1", DecisionFor(ts.Wait, OutcomeApprove))
				}
				err = worker(dies).Wake(ctx, c.k)
			}
			if tc.async && err != nil || !tc.async && !errors.Is(err, ErrKilled) {
				t.Fatalf("the first wake: %v", err)
			}
			children := func() (n int) {
				for _, ts := range c.fold().Steps {
					if _, err := c.raw.Stat(ctx, journal.SessionKey{Namespace: c.k.Namespace, ID: ts.Current().Child}); err == nil {
						n++
					}
				}
				return n
			}
			before := children()
			if tc.async {
				c.offer("msg2", "more")
			}
			st.on.Store(true)
			c.clk.Add(ttl)
			if err := worker(nil).Wake(ctx, c.k); !errors.Is(err, ErrDamaged) || children() != before {
				t.Errorf("the wake gives %v, %d children of %d; want ErrDamaged and no new one", err, children(), before)
			}
			st.on.Store(false)
			c.clk.Add(ttl)
			if err := worker(nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			if n := children(); n != max(before, 1) {
				t.Errorf("with the right record back: %d children", n)
			}
		})
	}
}

// A call that runs again keeps the key its first run had: a key changed in
// the store under a new chain, which takes no secret, would let the effect
// happen twice.
func TestRecoveryOfAChangedKey(t *testing.T) {
	for _, change := range []bool{false, true} {
		m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed}, money("c1", "refund", "100"))
		if err := m.worker(func(b Boundary) bool { return b.Kind == BToolAfter }).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("the first wake: %v, want it killed", err)
		}
		var file bytes.Buffer
		if err := journal.Export(ctx, m.raw, m.k, &file); err != nil {
			t.Fatal(err)
		}
		x, err := journal.ReadExport(&file)
		if err != nil {
			t.Fatal(err)
		}
		prev := ""
		for i := range x.Records {
			r, err := journal.DecodeEnvelope(x.Records[i].Envelope)
			if err != nil {
				t.Fatal(err)
			}
			if i == 0 {
				prev = r.Prev
			}
			if change && r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent {
				r.Head = bytes.Replace(r.Head, []byte(`"key":"k1:`), []byte(`"key":"k1:0`), 1)
			}
			r.Payload = x.Records[i].Payload
			envs, _, err := journal.SealBatch([]journal.Record{r}, uint64(i), r.Epoch, r.At, prev)
			if err != nil {
				t.Fatal(err)
			}
			x.Records[i], prev = journal.ExportedRecord{Envelope: envs[0], Payload: r.Payload}, journal.ChainHash(envs[0])
		}
		to := memstore.New(m.clk.Now)
		if _, err := to.Import(ctx, x); err != nil {
			t.Fatal(err)
		}
		m.store.Store = to
		if err := m.worker(nil).Wake(ctx, m.k); errors.Is(err, ErrDamaged) != change {
			t.Errorf("key changed %v: the wake gives %v", change, err)
		}
		if again := len(m.ran) == 2; again == change {
			t.Errorf("key changed %v: ran %v", change, m.ran)
		}
	}
}

// A call goes on after a crash when another Go release, which writes
// U+2028 the other way, stored its intent than stored the model's answer.
func TestRecoveryOfACallAnotherGoReleaseStored(t *testing.T) {
	const lit = "\u2028"
	m := newMoneyEnv(t, func(recs []journal.StoredRecord) {
		for i, r := range recs {
			if r.Kind != journal.KindTool || r.Phase != journal.PhaseIntent {
				continue
			}
			from, to := []byte(lit), []byte(`\u2028`)
			if !bytes.Contains(r.Payload.Inline, from) {
				from, to = to, from
			}
			recs[i].Payload.Inline = bytes.ReplaceAll(r.Payload.Inline, from, to)
			recs[i].Commit, _ = journal.Commit(salt, recs[i].Payload.Inline)
		}
	}, Tool{Class: journal.ClassKeyed}, Call{ID: "c1", Name: "refund", Args: json.RawMessage(`{"to":"` + lit + `"}`)})
	if err := m.worker(func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("the first wake: %v, want it killed", err)
	}
	m.store.on.Store(true)
	m.clk.Add(ttl)
	if err := m.worker(nil).Wake(ctx, m.k); err != nil || len(m.ran) != 1 {
		t.Errorf("the wake gives %v, ran %q; want the call run", err, m.ran)
	}
}

// A turn whose model answer was changed before its calls had records can
// still be canceled: none of them runs.
func TestCancelAfterAChangedAnswer(t *testing.T) {
	m := newMoneyEnv(t, replace(journal.KindModel, journal.PhaseResult, `"refund"`, `"payout"`), Tool{Class: journal.ClassKeyed, Approval: true}, money("c1", "refund", "100"))
	if err := m.worker(func(b Boundary) bool {
		recs := m.read()
		return b.Kind == BAppendAfter && recs[len(recs)-1].Kind == journal.KindModel && recs[len(recs)-1].Phase == journal.PhaseResult
	}).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
		t.Fatalf("the first wake: %v, want it killed", err)
	}
	m.store.on.Store(true)
	m.clk.Add(ttl)
	m.cancel("stop")
	if err := m.worker(nil).Wake(ctx, m.k); err != nil || !m.turn().Ended || len(m.ran) != 0 {
		t.Errorf("the wake gives %v, ended %v, ran %v", err, m.turn().Ended, m.ran)
	}
}

// A wake that refuses a changed session gives its lease up, whether it
// found the change when it read the records or when it came to the call:
// the next wake refuses it at once, and the session stays due.
func TestWakeOfAChangedSessionLeavesNoLease(t *testing.T) {
	for name, change := range map[string]func([]journal.StoredRecord){
		"a broken chain": func(recs []journal.StoredRecord) { recs[1].Prev = "h1:00" },
		"a changed call": replace(journal.KindTool, journal.PhaseIntent, refundCall, payoutCall),
	} {
		m := newMoneyEnv(t, change, Tool{Class: journal.ClassKeyed}, money("c1", "refund", "100"))
		if err := m.worker(func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
			t.Fatalf("%s: the first wake: %v, want it killed", name, err)
		}
		m.clk.Add(ttl)
		m.store.on.Store(true)
		for i := range 2 {
			if err := m.worker(nil).Wake(ctx, m.k); !errors.Is(err, ErrDamaged) {
				t.Errorf("%s, wake %d: %v, want ErrDamaged", name, i+1, err)
			}
			if st := m.stat(); st.Holder != "" || st.WakeAt.IsZero() || st.WakeAt.After(m.clk.Now()) {
				t.Errorf("%s, wake %d: held by %q, due at %v", name, i+1, st.Holder, st.WakeAt)
			}
		}
	}
}

// oldRow is a store whose session row was put back as it was at head, once
// that is above 0.
type oldRow struct {
	journal.Store
	head uint64
	hash string
}

func (s *oldRow) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	if s.head > 0 {
		st.HeadSeq, st.HeadHash = s.head, s.hash
	}
	return st, err
}

// A view that is held already, and reads only what follows it, refuses
// records past the head the store names.
func TestHeldViewRefusesRecordsPastTheHead(t *testing.T) {
	m := newMoneyEnv(t, nil, Tool{Class: journal.ClassKeyed}, money("c1", "refund", "100"))
	s := &oldRow{Store: m.raw}
	v := views(t, s)
	look := func() error { return v.View(ctx, m.k, func(*View) error { return nil }) }
	if err := m.worker(func(b Boundary) bool { return b.Kind == BToolBefore }).Wake(ctx, m.k); !errors.Is(err, ErrKilled) {
		t.Fatal(err)
	}
	if err := look(); err != nil {
		t.Fatal(err)
	}
	next := m.stat().HeadSeq + 1
	m.clk.Add(ttl)
	m.wake(m.worker(nil))
	s.head, s.hash = next, journal.ChainHash(m.read()[next-1].Envelope)
	if err := look(); !errors.Is(err, ErrDamaged) {
		t.Errorf("the view gives %v, want ErrDamaged", err)
	}
}
