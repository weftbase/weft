package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// notifyModel is a parent's model for the delivery tests: it calls the
// child tool once, says "started" once the call answered, and "noted"
// when a delivery notice is the last thing it was shown.
var notifyModel = modelFunc(func(_ context.Context, req Request) (Response, error) {
	last := req.Transcript[len(req.Transcript)-1]
	switch {
	case last.Role == core.RoleUser && strings.HasPrefix(last.Text(), "[weft] "):
		return Say("noted"), nil
	case last.Role == core.RoleTool:
		return Say("started"), nil
	}
	return CallTools(Call{ID: "r1", Name: toolResearch, Args: json.RawMessage(researchArgs)}), nil
})

// deliverEnv is a delegEnv whose parent's child tool is Async, with
// delivery when deliver is set, and whose parent's model is notifyModel.
func deliverEnv(t *testing.T, b string, deliver bool) *delegEnv {
	p := newDelegEnv(t, b)
	opts := []ChildOption{Async(), RunsAgent(testChildAgent)}
	if deliver {
		opts = append(opts, Deliver())
	}
	p.parentTools = []Tool{ChildTool(toolResearch, []byte(`{"type":"object"}`), opts...)}
	p.parentResponder = notifyModel
	return p
}

// started runs the parent's first turn (the Async call, its receipt,
// "started") and returns the call's step and child.
func (p *delegEnv) started() (string, journal.SessionKey) {
	p.t.Helper()
	p.offer("m1", "research it")
	if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
		p.t.Fatal(err)
	}
	if s := p.fold(); s.Turn() == nil || !s.Turn().Ended {
		p.t.Fatal("the parent's turn did not end on the receipt")
	}
	return p.childOf()
}

// answered wakes the child ck until its turn ended: its answer is in
// the parent's inbox.
func (p *delegEnv) answered(ck journal.SessionKey) {
	p.t.Helper()
	for range 5 {
		if s := p.foldOf(ck); s.Turn() != nil && s.Turn().Ended {
			return
		}
		if err := p.workerFor(ck).Wake(ctx, ck); err != nil {
			p.t.Fatal(err)
		}
	}
	p.t.Fatal("the child did not answer")
}

// starts is the turn starts of k's records.
func starts(recs []journal.StoredRecord) []journal.StoredRecord {
	var out []journal.StoredRecord
	for _, r := range recs {
		if r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart {
			out = append(out, r)
		}
	}
	return out
}

// noteReasons is the reasons of k's inbox notes on step.
func noteReasons(recs []journal.StoredRecord, step string) []string {
	var out []string
	for _, r := range recs {
		var h journal.NoteHead
		if r.Kind == journal.KindInbox && r.Step == step && json.Unmarshal(r.Head, &h) == nil {
			out = append(out, h.Reason)
		}
	}
	return out
}

// The append that records an Async call with delivery raises the
// session's min_reader to DeliverProto, so a worker of the 0.26 line (reader
// range up to LoopProto) is refused it; a session whose calls do not ask
// delivery stays at LoopProto, open to that worker.
func TestDeliveryRaisesMinReader(t *testing.T) {
	old := journal.ReaderRange{Lo: LoopProto, Hi: LoopProto}
	for _, b := range backends {
		for _, deliver := range []bool{false, true} {
			t.Run(b, func(t *testing.T) {
				p := deliverEnv(t, b, deliver)
				p.started()
				want := LoopProto
				if deliver {
					want = DeliverProto
				}
				if st := p.stat(); st.MinReader != want {
					t.Fatalf("deliver %v: min_reader %d, want %d", deliver, st.MinReader, want)
				}
				p.clk.Add(ttl)
				_, err := p.store.Claim(ctx, p.k, "old", ttl, old)
				if deliver != errors.Is(err, journal.ErrSessionTooNew) {
					t.Fatalf("deliver %v: a 0.26 claim = %v", deliver, err)
				}
			})
		}
	}
}

// A delivered answer to a parent at rest starts a turn (the id derived
// from the child) whose input is the notice, its sender the child, in
// the append that keeps the answer as the step's note; the model reads
// the notice.
func TestDeliveryAtRestStartsATurn(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := deliverEnv(t, b, true)
			step, ck := p.started()
			p.drive()
			s := p.fold()
			id, err := DeliveryTurnID(ck.ID)
			if err != nil {
				t.Fatal(err)
			}
			if len(s.Turns) != 2 || s.Turns[1].ID != id || !s.Turns[1].Ended {
				t.Fatalf("turns %+v, want the delivered turn %s ended", s.Turns, id)
			}
			want := DeliveryNotice(toolResearch, ck.ID, journal.ToolOK)
			if got := s.Turns[1].Input.Text(); got != want.Text() {
				t.Fatalf("delivered input %q, want %q", got, want.Text())
			}
			if !strings.Contains(want.Text(), `research_result with id "`+ck.ID+`"`) || strings.Contains(want.Text(), "child found") {
				t.Fatalf("notice %q names no result control, or holds child output", want.Text())
			}
			recs := p.read()
			st := starts(recs)
			if a := st[1].Actor; a == nil || a.ID != ReservedSenderPrefix+ck.ID {
				t.Fatalf("delivered start actor %+v, want the child", a)
			}
			if got := noteReasons(recs, step); len(got) != 1 || got[0] != NoteChild {
				t.Fatalf("notes on the step %v, want one %q", got, NoteChild)
			}
			if !s.Steps[step].ChildAnswered {
				t.Fatal("the step is not answered")
			}
			if got := s.Turns[1].Models; len(got) != 1 || got[0].Response.Message.Text() != "noted" {
				t.Fatalf("the delivered turn's model steps %+v, want one answering noted", got)
			}
		})
	}
}

// A child's end meets a delivery once, whatever crashes: a wake killed
// before the delivery's append leaves the row, and the next wake
// delivers it; one killed after the append leaves the row consumed, and
// the next wake delivers nothing more.
func TestDeliveryCrash(t *testing.T) {
	for _, at := range []string{BAppendBefore, BAppendAfter} {
		for _, b := range backends {
			t.Run(at+"/"+b, func(t *testing.T) {
				p := deliverEnv(t, b, true)
				step, ck := p.started()
				p.answered(ck)
				w := p.workerFor(p.k)
				w.Hook = func(bd Boundary) bool { return bd.Kind == at && bd.Step == step }
				if err := w.Wake(ctx, p.k); !errors.Is(err, ErrKilled) {
					t.Fatalf("the delivering wake = %v, want killed", err)
				}
				p.clk.Add(ttl)
				p.drive()
				if n := len(starts(p.read())); n != 2 {
					t.Fatalf("turn starts %d, want 2: one delivery", n)
				}
				if got := noteReasons(p.read(), step); len(got) != 1 {
					t.Fatalf("notes on the step %v, want one", got)
				}
			})
		}
	}
}

// Two workers that wake the parent at once deliver one notice: the
// lease admits one, and the row is consumed once.
func TestDeliveryTwoWorkers(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := deliverEnv(t, b, true)
			_, ck := p.started()
			p.answered(ck)
			var wg sync.WaitGroup
			for range 2 {
				w := p.workerFor(p.k)
				wg.Go(func() {
					if err := w.Wake(ctx, p.k); err != nil && !errors.Is(err, journal.ErrLeaseHeld) {
						t.Error(err)
					}
				})
			}
			wg.Wait()
			p.clk.Add(ttl)
			p.drive()
			if n := len(starts(p.read())); n != 2 {
				t.Fatalf("turn starts %d, want 2", n)
			}
		})
	}
}

// Near the segment cap the parent has room for the answer's note but not
// for the notice: the note says child_undelivered, the step is answered,
// and no turn starts.
func TestDeliveryNearTheCapIsUndelivered(t *testing.T) {
	smallSegment(t)
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := deliverEnv(t, b, true)
			step, ck := p.started()
			p.fill(segmentRecords - int(p.stat().HeadSeq) - 3)
			p.answered(ck)
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			recs := p.read()
			if got := noteReasons(recs, step); len(got) != 1 || got[0] != NoteChildUndelivered {
				t.Fatalf("notes on the step %v, want one %q", got, NoteChildUndelivered)
			}
			if n := len(starts(recs)); n != 1 {
				t.Fatalf("turn starts %d, want 1", n)
			}
			if !p.fold().Steps[step].ChildAnswered {
				t.Fatal("the step is not answered")
			}
		})
	}
}

// A call no longer on the session's current branch is not delivered:
// its answer is kept as the plain note.
func TestDeliveryOffTheBranchIsANote(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := deliverEnv(t, b, true)
			step, ck := p.started()
			if _, err := (Inbox{Store: p.store}).Branch(ctx, p.k, user, "b1", ""); err != nil {
				t.Fatal(err)
			}
			if err := p.workerFor(p.k).Wake(ctx, p.k); err != nil {
				t.Fatal(err)
			}
			p.answered(ck)
			p.drive()
			recs := p.read()
			if got := noteReasons(recs, step); len(got) != 1 || got[0] != NoteChild {
				t.Fatalf("notes on the step %v, want one %q", got, NoteChild)
			}
			if n := len(starts(recs)); n != 1 {
				t.Fatalf("turn starts %d, want 1: no delivery off the branch", n)
			}
		})
	}
}

// When the child's answer settles the step itself (the parent's wake died
// after creating the child and before the receipt), it is the call's
// result and no notice is written.
func TestDeliveryAnswerBeforeTheReceiptIsTheResult(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := deliverEnv(t, b, true)
			p.offer("m1", "research it")
			w := p.workerFor(p.k)
			w.Hook = func(bd Boundary) bool {
				if bd.Kind != BAppendBefore || bd.Step == "" {
					return false
				}
				child, err := ChildSessionID(salt, p.k.ID, bd.Step)
				if err != nil {
					return false
				}
				_, err = p.store.Stat(ctx, journal.SessionKey{Namespace: p.k.Namespace, ID: child})
				return err == nil
			}
			if err := w.Wake(ctx, p.k); !errors.Is(err, ErrKilled) {
				t.Fatalf("the wake = %v, want killed before the receipt", err)
			}
			step, ck := p.childOf()
			p.answered(ck)
			p.clk.Add(ttl)
			p.drive()
			s := p.fold()
			res, ok := s.Steps[step].Settled()
			if !ok || string(res.Payload) != `"child found"` {
				t.Fatalf("the step's result %+v %v, want the child's answer", res, ok)
			}
			if n := len(starts(p.read())); n != 1 {
				t.Fatalf("turn starts %d, want 1: no notice", n)
			}
		})
	}
}

// loopModel is a parent's model that calls the child tool in every turn
// and says "started" once the call answered: a model that sustains a
// chain of delivered turns.
var loopModel = modelFunc(func(_ context.Context, req Request) (Response, error) {
	if last := req.Transcript[len(req.Transcript)-1]; last.Role == core.RoleTool {
		return Say("started"), nil
	}
	return CallTools(Call{ID: "r1", Name: toolResearch, Args: json.RawMessage(researchArgs)}), nil
})

// Deliveries start at most Worker.MaxDeliveredTurns turns in a row: the
// answer that would start one more is kept as a child_undelivered note,
// and DeliveredRun reads the run from the turn starts.
func TestDeliveredTurnsBounded(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			p := deliverEnv(t, b, true)
			p.parentResponder = loopModel
			p.maxDelivered = 2
			p.started()
			for range 6 {
				p.drive()
			}
			s := p.fold()
			if len(s.Turns) != 3 || s.DeliveredRun() != 2 || s.Turns[0].Delivered || !s.Turns[2].Delivered {
				t.Fatalf("turns %d, run %d; want 3 turns, the last 2 delivered", len(s.Turns), s.DeliveredRun())
			}
			n := 0
			for _, r := range p.read() {
				var h journal.NoteHead
				if r.Kind == journal.KindInbox && json.Unmarshal(r.Head, &h) == nil && h.Reason == NoteChildUndelivered {
					n++
				}
			}
			if n != 1 {
				t.Fatalf("child_undelivered notes %d, want 1", n)
			}
		})
	}
}

// DeliveryTurnID is the derivation journal-format §4 states, pinned by
// the canonical vector record_turn_start_delivery.
func TestDeliveryTurnIDPinned(t *testing.T) {
	got, err := DeliveryTurnID("c0123")
	if err != nil || got != "t:33e40ce12803deb0cd0bd38abfffff88" {
		t.Fatalf("DeliveryTurnID(c0123) = %q, %v", got, err)
	}
}
