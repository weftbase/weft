package engine_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// busyRun starts a turn whose lookup call blocks, and returns once the
// call has started: the turn is open and running. done reports the wake.
func busyRun(t *testing.T, e *env, in Inbox, m Model) (turnID string, release func(), done chan error) {
	t.Helper()
	turnID, _, err := in.Send(ctx, e.k, alice, "m1", core.User("refund order 7"))
	if err != nil {
		t.Fatal(err)
	}
	w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
	w.Model = m
	g := e.world.Block(ToolLookup)
	done = make(chan error, 1)
	go func() { done <- w.Wake(ctx, e.k) }()
	recv(t, g.Entered, "lookup's start")
	return turnID, g.Release, done
}

// texts is the text of each message of tr, by role initial: "u:hi".
func texts(tr []core.Message) []string {
	out := make([]string, 0, len(tr))
	for _, m := range tr {
		out = append(out, string(m.Role[0])+":"+m.Text())
	}
	return out
}

// Queue, the default: a message sent while a turn runs is listed by
// Queue, consumed into a turn queued record, and runs as the next turn.
func TestBusyQueue(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	m := &steerModel{}
	first, release, done := busyRun(t, e, in, m)
	second, _, err := in.Send(ctx, e.k, alice, "m2", core.User("and order 8"))
	if err != nil {
		t.Fatal(err)
	}
	q, err := in.Queue(ctx, e.k)
	if err != nil || len(q) != 1 || q[0].TurnID != second {
		t.Fatalf("queue %+v, %v", q, err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if len(s.Turns) != 2 || s.Turns[0].ID != first || s.Turns[1].ID != second || !s.Turns[1].Ended || s.Turns[0].Reason != "" {
		t.Fatalf("turns %+v", s.Turns)
	}
	if len(recsOf(e.read(), journal.KindTurn)) != 5 { // start, queued, end, start, end
		t.Fatalf("journal %v", shape(e.read()))
	}
	if q, err := in.Queue(ctx, e.k); err != nil || len(q) != 0 {
		t.Fatalf("queue after %+v, %v", q, err)
	}
	e.wellFormed()
}

// Reject: a send while a turn is open, or while another message waits to
// start one, is ErrBusy and offers nothing; a repeat of the open turn's
// own send is the first row. A reject row that reaches the writer while a
// turn is open (it raced the check) is evidence and starts nothing.
func TestBusyReject(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	if _, _, err := in.Send(ctx, e.k, alice, "m0", core.User("first")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := in.SendAs(ctx, e.k, alice, "m9", core.User("too soon"), BusyReject); !errors.Is(err, ErrBusy) {
		t.Fatalf("pending message: %v, want ErrBusy", err)
	}
	e2 := newEnv(t)
	in2 := Inbox{Store: e2.store, Busy: BusyReject}
	m := &steerModel{}
	first, release, done := busyRun(t, e2, in2, m)
	before := len(e2.inbox())
	if _, _, err := in2.Send(ctx, e2.k, alice, "m2", core.User("and order 8")); !errors.Is(err, ErrBusy) {
		t.Fatalf("busy send: %v, want ErrBusy", err)
	}
	if fmt.Sprint(ErrBusy) != "session is busy" {
		t.Fatalf("ErrBusy %q", ErrBusy)
	}
	if again, _, err := in2.Send(ctx, e2.k, alice, "m1", core.User("refund order 7")); err != nil || again != first {
		t.Fatalf("repeat of the running send: %q, %v", again, err)
	}
	if n := len(e2.inbox()); n != before {
		t.Fatalf("a refused send offered a row: %d rows, had %d", n, before)
	}
	head, _ := journal.CanonicalHead(map[string]string{"turn_id": "t:raced", "busy": "reject"})
	p, _ := json.Marshal(core.User("raced"))
	if _, err := e2.store.Offer(ctx, e2.k, journal.InboxMsg{Kind: RowMessage, DedupeKey: "message:raced", From: "alice", Head: head, Payload: p}); err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e2.fold()
	if len(s.Turns) != 1 || len(s.Queued) != 0 {
		t.Fatalf("turns %+v queued %+v", s.Turns, s.Queued)
	}
	if notes := recsOf(e2.read(), journal.KindInbox); len(notes) != 1 {
		t.Fatalf("raced reject: %v", shape(e2.read()))
	}
	e2.wellFormed()
}

// Steer: a send while a turn runs is delivered into it as a steer record,
// shown to its next model call after the tool results; it starts no
// turn. On an idle session it runs as a plain turn.
func TestBusySteer(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store, Busy: BusySteer}
	m := &steerModel{}
	_, release, done := busyRun(t, e, in, m)
	_, row, err := in.Send(ctx, e.k, alice, "m2", core.User("only the blue one"))
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	if len(m.shown) != 2 || roles(m.shown[1]) != "uatu" || m.shown[1][3].Text() != "only the blue one" {
		t.Fatalf("model shown %v", m.shown)
	}
	s := e.fold()
	if len(s.Turns) != 1 || len(s.Turns[0].Steers) != 1 {
		t.Fatalf("turns %+v", s.Turns)
	}
	st := recsOf(e.read(), journal.KindSteer)
	var h journal.SteerHead
	if len(st) != 1 || DecodeHead(st[0].Head, &h) != nil || h.TurnID != s.Turns[0].ID || h.InputID != fmt.Sprint(row.Seq) {
		t.Fatalf("steer records %v", st)
	}
	idle, _, err := in.Send(ctx, e.k, alice, "m3", core.User("new question"))
	if err != nil {
		t.Fatal(err)
	}
	w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
	w.Model = m
	e.wake(w)
	if s := e.fold(); len(s.Turns) != 2 || s.Turns[1].ID != idle || !s.Turns[1].Ended {
		t.Fatalf("idle steer: turns %+v", s.Turns)
	}
	e.wellFormed()
}

// interrupted parks scenario B's turn on its approval wait, sends a
// message under busy and wakes: the parked turn ends canceled and the
// message runs as the next turn, in the same append as that end.
func interrupted(t *testing.T, busy Busy) {
	e := newEnv(t)
	parkB(t, e, nil)
	m := &queueModel{ScriptedModel: ScriptedModel{World: e.world, Script: ScenarioB}}
	in := Inbox{Store: e.store}
	next, row, err := in.SendAs(ctx, e.k, user, "m2", core.User("never mind, check order 8"), busy)
	if err != nil {
		t.Fatal(err)
	}
	w := e.workerB(nil)
	w.Model = m
	e.wake(w)
	s := e.fold()
	if len(s.Turns) != 2 || s.Turns[0].Reason != EndCanceled || s.Turns[1].ID != next || !s.Turns[1].Ended || s.Turns[1].Reason != "" {
		t.Fatalf("turns %+v", s.Turns)
	}
	if r, _ := stepByName(t, s, ToolEmail).Settled(); r.Status != journal.ToolCanceled {
		t.Fatalf("parked call %+v", r)
	}
	rs := e.read()
	var end, start journal.StoredRecord
	for i, r := range rs {
		if r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd {
			end, start = r, rs[i+1]
			break
		}
	}
	var h journal.TurnStartHead
	if start.Kind != journal.KindTurn || start.Phase != journal.PhaseStart || DecodeHead(start.Head, &h) != nil ||
		h.TurnID != next || h.InputID != fmt.Sprint(row.Seq) || start.At != end.At {
		t.Fatalf("after the canceled end: %+v (journal %v)", start, shape(rs))
	}
	if len(recsOf(rs, journal.KindCancel)) != 0 || len(recsOf(rs, journal.KindLeaf)) != 0 || len(m.seen) != 1 || m.seen[0] != "never mind, check order 8" {
		t.Fatalf("journal %v, model saw %v", shape(rs), m.seen)
	}
	e.wellFormed()
}

// Interrupt: the open turn is canceled (durable cancel rules: its
// parked call ends `canceled`) and the message runs next.
func TestBusyInterrupt(t *testing.T) { interrupted(t, BusyInterrupt) }

// Rollback never hides an effect: scenario B's turn wrote a keyed
// charge intent, so the rollback runs as an Interrupt (no leaf; the
// canceled turn stays on the line). TestBusyRollbackBranchesBack has
// the branch back.
func TestBusyRollback(t *testing.T) { interrupted(t, BusyRollback) }

// Interrupt waits for a running tool, as a cancel does (push rule):
// its answer is recorded, then the turn ends canceled and the message
// runs.
func TestBusyInterruptWaitsForRunningTool(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	m := &steerModel{}
	_, release, done := busyRun(t, e, in, m)
	next, _, err := in.SendAs(ctx, e.k, alice, "m2", core.User("stop, new question"), BusyInterrupt)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if len(s.Turns) != 2 || s.Turns[0].Reason != EndCanceled || s.Turns[1].ID != next || !s.Turns[1].Ended {
		t.Fatalf("turns %+v", s.Turns)
	}
	lookup := stepByName(t, s, ToolLookup)
	if r, _ := lookup.Settled(); r.Status != journal.ToolOK {
		t.Fatalf("running tool's answer %+v", r)
	}
	if got := texts(m.shown[1]); got[len(got)-1] != "u:stop, new question" {
		t.Fatalf("the next turn's model call was shown %v", got)
	}
	e.wellFormed()
}

// dropAll drops every turn Queue lists, durably: one drop per turn,
// keyed by the turn, so a repeat offers nothing new. It returns the
// turn ids, in Queue's order.
func dropAll(in Inbox, k journal.SessionKey, from Sender) ([]string, error) {
	q, err := in.Queue(ctx, k)
	if err != nil {
		return nil, err
	}
	ids := make([]string, 0, len(q))
	for _, x := range q {
		if _, err := in.Drop(ctx, k, from, "cancel:"+x.TurnID, x.TurnID); err != nil {
			return ids, err
		}
		ids = append(ids, x.TurnID)
	}
	return ids, nil
}

// Drop cancels a queued input durably: a cancel row per queued turn, so
// each ends canceled when it starts and no model is asked for it. Queue
// lists them before, and nothing after.
func TestDropQueued(t *testing.T) {
	e := newEnv(t)
	w := parkB(t, e, nil)
	m := &queueModel{ScriptedModel: ScriptedModel{World: e.world, Script: ScenarioB}}
	worker := func() Worker {
		wk := e.workerB(nil)
		wk.Model = m
		return wk
	}
	e.offer("q1", "second")
	e.wake(worker())
	e.offer("q2", "third") // still in the inbox: listed too
	in := Inbox{Store: e.store}
	q, err := in.Queue(ctx, e.k)
	if err != nil || len(q) != 2 || q[0].TurnID != turnOf("q1") || q[1].TurnID != turnOf("q2") {
		t.Fatalf("queue %+v, %v", q, err)
	}
	ids, err := dropAll(in, e.k, user)
	if err != nil || len(ids) != 2 {
		t.Fatalf("drop %v, %v", ids, err)
	}
	for _, id := range ids {
		if _, err := in.Drop(ctx, e.k, user, "cancel:"+id, id); err != nil {
			t.Fatalf("repeated drop: %v", err)
		}
	}
	if len(e.inbox()) != 3 { // q2's message and two cancels
		t.Fatalf("inbox after a repeat %v", e.inbox())
	}
	e.wake(worker())
	e.decide("d1", w, OutcomeApprove)
	e.wake(worker())
	s := e.fold()
	if len(s.Turns) != 3 || s.Turns[1].Reason != EndCanceled || s.Turns[2].Reason != EndCanceled || len(s.Turns[1].Models)+len(s.Turns[2].Models) != 0 {
		t.Fatalf("turns %+v", s.Turns)
	}
	for _, seen := range m.seen {
		if seen == "second" || seen == "third" {
			t.Fatalf("a cleared input reached the model: %v", m.seen)
		}
	}
	if q, err := in.Queue(ctx, e.k); err != nil || len(q) != 0 {
		t.Fatalf("queue after %+v, %v", q, err)
	}
	e.wellFormed()
}

// A steer that arrives after its turn ended is a follow-up: it runs as a
// turn of its own, as a deferred steer did (ADR 0019). A steer for a
// canceled turn is evidence: the cancel dropped it.
func TestSteerFollowUp(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	turnID, _, err := in.Send(ctx, e.k, alice, "m1", core.User("hello"))
	if err != nil {
		t.Fatal(err)
	}
	m := &steerModel{}
	w := e.worker([]Tool{e.world.SafeTool(ToolLookup)}, nil)
	w.Model = m
	e.wake(w)
	if _, err := in.Steer(ctx, e.k, alice, "s1", turnID, core.User("one more thing")); err != nil {
		t.Fatal(err)
	}
	e.wake(w)
	s := e.fold()
	if len(s.Turns) != 2 || !s.Turns[1].Ended || s.Turns[1].Input.Text() != "one more thing" || s.Turns[1].ID == turnID || s.Turns[1].ID == "" {
		t.Fatalf("turns %+v", s.Turns)
	}
	e2 := newEnv(t)
	parkB(t, e2, nil)
	e2.cancel("c1")
	e2.wake(e2.workerB(nil))
	if _, err := (Inbox{Store: e2.store}).Steer(ctx, e2.k, user, "s1", turnOf("msg1"), core.User("too late")); err != nil {
		t.Fatal(err)
	}
	e2.wake(e2.workerB(nil))
	if s := e2.fold(); len(s.Turns) != 1 || len(recsOf(e2.read(), journal.KindInbox)) != 1 {
		t.Fatalf("steer for a canceled turn: %v", shape(e2.read()))
	}
	e.wellFormed()
	e2.wellFormed()
}

// TestErasedSessionInbox: after Store.Erase the session's
// records keep no payloads, so the inbox calls that fold it — Decide,
// Queue, and SendAs under BusyReject — return journal.ErrErased, never
// ErrDamaged from folding the erased payloads.
func TestErasedSessionInbox(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			w, _ := parkV1(t, e)
			r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
			if err := errors.Join(Erase(ctx, e.store, e.k, r)); err != nil {
				t.Fatal(err)
			}
			in := Inbox{Store: e.store}
			if _, err := in.Decide(ctx, e.k, user, "d1", DecisionFor(w, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey}); !errors.Is(err, journal.ErrErased) {
				t.Errorf("Decide = %v, want ErrErased", err)
			}
			if _, err := in.Queue(ctx, e.k); !errors.Is(err, journal.ErrErased) {
				t.Errorf("Queue = %v, want ErrErased", err)
			}
			if _, _, err := in.SendAs(ctx, e.k, user, "m2", core.User("again"), BusyReject); !errors.Is(err, journal.ErrErased) {
				t.Errorf("SendAs(BusyReject) = %v, want ErrErased", err)
			}
		})
	}
}
