package thread_test

import (
	"bytes"
	"context"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// actorsOf is each kind/phase of s's records and the actors they carry,
// in record order.
func actorsOf(t *testing.T, s *thread.Session) map[string][]string {
	t.Helper()
	out := map[string][]string{}
	for _, e := range entriesPast(s, 0) {
		if e.Actor != "" {
			k := e.Kind + "/" + e.Phase
			out[k] = append(out[k], e.ActorKind+":"+e.Actor)
		}
	}
	return out
}

// A write's sender is on what it became: a message queued behind an
// open turn (BusyQueue) and the turn it then starts, a cancel, and the
// note of a steer its canceled turn dropped (as of a message the busy
// policy refused). Fork and Import keep the origin's actors. On memory
// and SQLite.
func TestActorOnQueuedAndRefusedMessages(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		st := over(t, open(t, time.Now), thread.Actor("svc"))
		agent, _ := refundAgent(refundCalls(1), wefttest.Say("done"), wefttest.Say("queued answered"))
		s := mustCreateManual(t, ctx, st, agent)
		first, err := s.Send(ctx, core.User("refund"), thread.Actor("u:first"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s) // parks on the approval: the turn stays open
		if _, err := s.Send(ctx, core.User("then this"), thread.Actor("u:queue")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		// A cancel, then a steer of the turn it cancels: the steer is
		// dropped into a note.
		if err := first.Cancel(ctx, thread.Actor("u:cancel")); err != nil {
			t.Fatal(err)
		}
		if err := first.Steer(ctx, core.User("too late"), thread.Actor("u:steer")); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s) // the turn ends canceled, the queued one starts and ends
		got := actorsOf(t, s)
		want := map[string][]string{
			"turn/start":  {"user:u:first", "user:u:queue"},
			"turn/queued": {"user:u:queue"},
			"cancel/":     {"user:u:cancel"},
			"inbox/note":  {"user:u:steer"},
		}
		for k, w := range want {
			if !equalStrings(got[k], w) {
				t.Errorf("%s actors %v, want %v", k, got[k], w)
			}
		}

		f := mustForkManual(t, ctx, s, mustLeaf(t, s))
		var x bytes.Buffer
		if err := s.Export(ctx, &x); err != nil {
			t.Fatal(err)
		}
		other := over(t, open(t, time.Now), thread.ExternalWorkers())
		k, err := other.Import(ctx, &x)
		if err != nil {
			t.Fatal(err)
		}
		for name, c := range map[string]*thread.Session{"fork": f, "import": other.Session(k)} {
			if cg := actorsOf(t, c); !equalStrings(cg["turn/start"], got["turn/start"]) || !equalStrings(cg["inbox/note"], got["inbox/note"]) {
				t.Errorf("%s actors %v, want the origin's %v", name, cg, got)
			}
		}
	})
}

// A child's records name the parent session as their sender: the
// engine speaks for it under the reserved sender id ("weft:" and the
// parent's id).
func TestChildTurnNamesItsParent(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	leaf := mustDefineAs(t, "leaf", core.New(wefttest.Script(wefttest.Say("leaf answer"))))
	def := assistant(core.New(wefttest.Script(wefttest.Say("a1"))), thread.Subagent("leaf", "Ask the leaf.", leaf, thread.ToolPolicy(core.NoApproval())))
	w := mustWorker(t, st, def)
	s := begin(st, def)
	if _, err := s.Delegate(ctx, leaf, "a task", thread.IdempotencyKey("job-1")); err != nil {
		t.Fatal(err)
	}
	child := st.Session(thread.SessionKey{Namespace: s.Key().Namespace, ID: childrenOf(t, ctx, s)[0]})
	if _, err := w.Wake(ctx, child.Key()); err != nil {
		t.Fatal(err)
	}
	if got := actorsOf(t, child)["turn/start"]; !equalStrings(got, []string{"user:weft:" + s.Key().ID}) {
		t.Fatalf("the child's turn start by %v, want its parent session", got)
	}
}

// The note of any refused command carries the write's Actor, as a
// refused message's, steer's or cancel's does: a revocation of a grant
// another revocation ended, a compaction whose leaf another compaction
// moved. On memory and SQLite.
func TestActorOnRefusedCommands(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newIdemRig(t, open)
		r.talk()
		s := r.front.Session(r.key)
		id, err := s.Grant(r.ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g"))
		if err != nil {
			t.Fatal(err)
		}
		r.settle()
		plan := thread.CompactionPlan{Leaf: mustLeaf(t, s), Summary: "done", FirstKept: r.rec2, Reason: thread.ReasonManual}
		for _, w := range []struct {
			actor thread.Actor
			do    func(opts ...thread.CommandOption) error
		}{
			{"u:compact-1", func(o ...thread.CommandOption) error { return s.ApplyCompaction(r.ctx, plan, o...) }},
			{"u:compact-2", func(o ...thread.CommandOption) error { return s.ApplyCompaction(r.ctx, plan, o...) }},
			{"u:revoke-1", func(o ...thread.CommandOption) error { return s.Revoke(r.ctx, id, o...) }},
			{"u:revoke-2", func(o ...thread.CommandOption) error { return s.Revoke(r.ctx, id, o...) }},
		} {
			if err := w.do(w.actor); err != nil {
				t.Fatalf("%s: %v", w.actor, err)
			}
		}
		r.settle()
		got := actorsOf(t, s)
		want := map[string][]string{
			"grant_revoked/": {"user:u:revoke-1"},
			"compaction/":    {"user:u:compact-1"},
			"inbox/note":     {"user:u:compact-2", "user:u:revoke-2"},
		}
		for k, w := range want {
			if !equalStrings(got[k], w) {
				t.Errorf("%s actors %v, want %v", k, got[k], w)
			}
		}
	})
}
