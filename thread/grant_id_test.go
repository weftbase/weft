package thread_test

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// grantProcs is a test's two processes over one store: back holds the
// Worker (woken by hand, no Run), front only writes (ExternalWorkers),
// as a web front end beside a worker fleet.
type grantProcs struct {
	back, front *thread.Storage
	worker      *thread.Worker
	key         thread.SessionKey
}

// newGrantProcs starts a session of agent over a fresh store of open.
func newGrantProcs(t *testing.T, open openJournal, agent *core.Agent, opts ...thread.DefineOption) grantProcs {
	t.Helper()
	clock := newFakeClock()
	js := open(t, clock.Now)
	p := grantProcs{back: over(t, js, thread.WithClock(clock)), front: over(t, js, thread.WithClock(clock), thread.ExternalWorkers())}
	def := mustDefine(t, agent, opts...)
	p.worker = mustWorker(t, p.back, def)
	p.key = thread.SessionKey{ID: thread.NewSessionID()}
	if _, err := p.back.Session(p.key).Start(context.Background(), def); err != nil {
		t.Fatal(err)
	}
	return p
}

// wake wakes the session once in the back process.
func (p grantProcs) wake(t *testing.T) {
	t.Helper()
	if _, err := p.worker.Wake(context.Background(), p.key); err != nil {
		t.Fatalf("Wake: %v", err)
	}
}

// A Grant from a process with no Worker returns the grant's id at once,
// before any wake; a retry under the same key, from that process or
// another, returns the same id and offers no second row; the wake
// applies one grant under that id.
func TestGrantReturnsItsIDBeforeAnyWake(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		agent, _ := runAgent()
		p := newGrantProcs(t, open, agent)
		g := thread.Grant{Tool: "run", MaxUses: 3}
		id, err := p.front.Session(p.key).Grant(ctx, g, thread.IdempotencyKey("grant-17"))
		if err != nil || id == "" {
			t.Fatalf("Grant = %q, %v; want an id", id, err)
		}
		if gs := mustGrants(t, p.front.Session(p.key)); len(gs) != 0 {
			t.Fatalf("before a wake Grants = %+v, want none: a grant is listed once applied", gs)
		}
		again, err := p.back.Session(p.key).Grant(ctx, g, thread.IdempotencyKey("grant-17"))
		if err != nil || again != id {
			t.Fatalf("retry = %q, %v; want %q", again, err, id)
		}
		p.wake(t)
		gs := mustGrants(t, p.front.Session(p.key))
		if len(gs) != 1 || gs[id].ID != id || gs[id].Grant.MaxUses != 3 {
			t.Fatalf("after the wake Grants = %+v, want the one grant %q", gs, id)
		}
		// A retry after the wake (the first reply was lost) is the same
		// grant still; the same key with other content is a conflict.
		if again, err := p.front.Session(p.key).Grant(ctx, g, thread.IdempotencyKey("grant-17")); err != nil || again != id {
			t.Fatalf("retry after the wake = %q, %v; want %q", again, err, id)
		}
		if _, err := p.front.Session(p.key).Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("grant-17")); !errors.Is(err, thread.ErrConflict) {
			t.Fatalf("the key with another grant = %v, want ErrConflict", err)
		}
		p.wake(t)
		if gs := mustGrants(t, p.back.Session(p.key)); len(gs) != 1 {
			t.Fatalf("Grants = %+v, want one grant", gs)
		}
		// A new key is a new grant, with the same content too.
		other, err := p.front.Session(p.key).Grant(ctx, g, thread.IdempotencyKey("grant-18"))
		if err != nil || other == id {
			t.Fatalf("a new key = %q, %v; want a new id", other, err)
		}
	})
}

// Grant requires an IdempotencyKey: without one, or with one outside the
// id grammar, it fails with ErrBadInput and offers nothing.
func TestGrantNeedsAnIdempotencyKey(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent(wefttest.Say("ok"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	for name, opts := range map[string][]thread.CommandOption{
		"none":  nil,
		"empty": {thread.IdempotencyKey("")},
		"bad":   {thread.IdempotencyKey("no spaces")},
	} {
		id, err := s.Grant(ctx, thread.Grant{Tool: "run"}, opts...)
		if !errors.Is(err, thread.ErrBadInput) || id != "" {
			t.Fatalf("%s: Grant = %q, %v; want ErrBadInput", name, id, err)
		}
		if want := `thread: grant of "` + s.Key().String() + `": `; len(err.Error()) < len(want) || err.Error()[:len(want)] != want {
			t.Fatalf("%s: error %q, want the prefix %q", name, err, want)
		}
	}
	// One range rule: 0 is the default (no expiry, no use limit),
	// negative is ErrBadInput.
	for name, g := range map[string]thread.Grant{
		"expiry":   {Tool: "run", Expiry: -1},
		"max uses": {Tool: "run", MaxUses: -1},
	} {
		id, err := s.Grant(ctx, g, thread.IdempotencyKey("neg"))
		if !errors.Is(err, thread.ErrBadInput) || id != "" {
			t.Fatalf("%s: Grant = %q, %v; want ErrBadInput", name, id, err)
		}
		if want := `thread: grant of "` + s.Key().String() + `": `; len(err.Error()) < len(want) || err.Error()[:len(want)] != want {
			t.Fatalf("%s: error %q, want the prefix %q", name, err, want)
		}
	}
	if _, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("zero")); err != nil {
		t.Fatalf("a zero Expiry and MaxUses: %v", err)
	}
	if err := s.Revoke(ctx, "gnone"); !errors.Is(err, thread.ErrNoEntry) ||
		!strings.HasPrefix(err.Error(), `thread: revoke of "`+s.Key().String()+`": `) {
		t.Fatalf("Revoke of an unknown id = %v, want ErrNoEntry", err)
	}
	settled(t, ctx, s, "nothing")
	if gs := mustGrants(t, s); len(gs) != 1 {
		t.Fatalf("Grants = %+v, want the zero one alone", gs)
	}
}

// Revoke of a grant offered and not applied yet is accepted: the wake
// applies the grant, then the revocation, in inbox order. A retry of
// the revoke is one row; an id the session never offered is ErrNoEntry.
func TestRevokeBeforeTheGrantApplied(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		agent, _ := runAgent()
		p := newGrantProcs(t, open, agent)
		s := p.front.Session(p.key)
		id, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
		if err != nil {
			t.Fatal(err)
		}
		for range 2 {
			if err := s.Revoke(ctx, id); err != nil {
				t.Fatalf("Revoke before the wake: %v", err)
			}
		}
		if err := s.Revoke(ctx, "gnosuchgrant"); !errors.Is(err, thread.ErrNoEntry) {
			t.Fatalf("Revoke of an unknown id = %v, want ErrNoEntry", err)
		}
		p.wake(t)
		gs := mustGrants(t, s)
		if len(gs) != 1 || !gs[id].Revoked {
			t.Fatalf("Grants = %+v, want %q revoked", gs, id)
		}
		if n := auditCount(t, s, func(e thread.AuditEntry) bool {
			return e.Kind == thread.AuditRevoke && e.Applied && e.Via == thread.ViaUser
		}); n != 1 {
			t.Fatalf("applied revocations: %d, want 1", n)
		}
		// After the wake a retry is still nil.
		if err := s.Revoke(ctx, id); err != nil {
			t.Fatalf("Revoke after the wake: %v", err)
		}
	})
}

// A process that offers a grant and dies before any wake leaves the row;
// a Worker in another process applies it under the id the Grant
// returned.
func TestGrantOfferedThenCrashAppliesUnderItsID(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		agent, ran := runAgent(
			wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"ls"}`}),
			wefttest.Say("done"),
		)
		clock := newFakeClock()
		js := open(t, clock.Now)
		def := mustDefine(t, agent)
		key := thread.SessionKey{ID: thread.NewSessionID()}
		dead := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		if _, err := dead.Session(key).Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		id, err := dead.Session(key).Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
		if err != nil {
			t.Fatal(err)
		}
		_ = dead.Close()

		live := over(t, js, thread.WithClock(clock))
		w := mustWorker(t, live, def)
		turn, err := live.Session(key).Send(ctx, core.User("list"))
		if err != nil {
			t.Fatal(err)
		}
		for again := true; again; {
			if again, err = w.Wake(ctx, key); err != nil {
				t.Fatal(err)
			}
		}
		if st := stateNow(turn); st != thread.TurnAnswered || len(ran.snapshot()) != 1 {
			t.Fatalf("turn %v, ran %v; want the granted call run", st, ran.snapshot())
		}
		if n := grantUses(t, live.Session(key), id, core.OutcomeApprove); n != 1 {
			t.Fatalf("uses of %q: %d, want 1", id, n)
		}
	})
}

// A fork holds its origin's grants under their ids (ADR 0021): Revoke
// in the fork ends the fork's copy only. A grant the origin had offered
// and not applied at the fork point is not the fork's.
func TestForkKeepsGrantIDs(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent(wefttest.Say("hi"), wefttest.Say("again"))
	st := thread.Memory()
	s := mustCreate(t, ctx, st, agent)
	id, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
	if err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "hello")
	f := mustFork(t, ctx, s, mustLeaf(t, s))
	if gs := mustGrants(t, f); len(gs) != 1 || gs[id].Revoked {
		t.Fatalf("fork Grants = %+v, want %q live", gs, id)
	}
	if err := f.Revoke(ctx, id); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, f, "again")
	if !mustGrants(t, f)[id].Revoked || mustGrants(t, s)[id].Revoked {
		t.Fatalf("the fork's revoke: fork %+v, origin %+v", mustGrants(t, f), mustGrants(t, s))
	}
	// The same key in the fork is a grant of the fork's own.
	fid, err := f.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
	if err != nil || fid == id {
		t.Fatalf("the key in the fork = %q, %v; want an id other than %q", fid, err, id)
	}
}

// A retried Grant that meets a session holding its grant but no row to
// dedupe against (the session was exported and imported: an export
// carries no inbox) offers a row the Worker keeps as evidence: one
// grant still.
func TestGrantRetryAfterImportIsOneGrant(t *testing.T) {
	ctx := context.Background()
	agent, _ := runAgent(wefttest.Say("hi"), wefttest.Say("again"))
	st := thread.Memory()
	s := mustCreate(t, ctx, st, agent)
	id, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
	if err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "hello")
	var buf bytes.Buffer
	if err := s.Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	if err := s.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := st.Import(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	again, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
	if err != nil || again != id {
		t.Fatalf("retry after import = %q, %v; want %q", again, err, id)
	}
	settled(t, ctx, s, "more")
	if gs := mustGrants(t, s); len(gs) != 1 {
		t.Fatalf("Grants = %+v, want one", gs)
	}
}

// The Worker applies a grant whatever its tool, and notes (Inert) one
// that could decide no call as that wake ran the definition: a tool it
// does not have, or, for an allow grant, a tool that never asks for
// approval. A deny grant of a tool that never asks is not noted: deny
// grants apply to every call. A process with no Worker cannot check
// and refuses nothing.
func TestGrantForAnUnknownOrUngatedToolIsNoted(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		ran := &cmdLog{}
		agent := core.New(wefttest.Script(), core.Name("noted"), runTool(ran), lookTool())
		p := newGrantProcs(t, open, agent)
		s := p.front.Session(p.key)
		want := map[string]bool{}
		for i, c := range []struct {
			g     thread.Grant
			inert bool
		}{
			{thread.Grant{Tool: "run"}, false},
			{thread.Grant{Tool: "run", Deny: true}, false},
			{thread.Grant{Tool: "look", Deny: true}, false},
			{thread.Grant{Tool: "look"}, true},
			{thread.Grant{Tool: "nope"}, true},
			{thread.Grant{Tool: "nope", Deny: true}, true},
		} {
			id, err := s.Grant(ctx, c.g, thread.IdempotencyKey("g"+string(rune('a'+i))))
			if err != nil {
				t.Fatalf("Grant %+v from a process with no Worker: %v", c.g, err)
			}
			want[id] = c.inert
		}
		p.wake(t)
		gs := mustGrants(t, s)
		if len(gs) != len(want) {
			t.Fatalf("Grants = %+v, want %d applied", gs, len(want))
		}
		for id, inert := range want {
			if gs[id].Inert != inert {
				t.Errorf("grant %+v: Inert = %v, want %v", gs[id].Grant, gs[id].Inert, inert)
			}
		}
	})
}

// A deny grant applies to every call of its tool, one that never asks
// for approval included: the call is refused at once.
func TestDenyGrantAppliesToAToolThatNeverAsks(t *testing.T) {
	ctx := context.Background()
	looked := 0
	look := core.Tool("look", "Look.", func(ctx context.Context, in struct{}) (string, error) {
		looked++
		return "seen", nil
	}, core.NoApproval())
	agent := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "look", Args: `{}`}),
		wefttest.Say("done"),
	), core.Name("deny-ungated"), look)
	s := mustCreate(t, ctx, thread.Memory(), agent)
	if _, err := s.Grant(ctx, thread.Grant{Tool: "look", Deny: true, Reason: "not today"}, thread.IdempotencyKey("d1")); err != nil {
		t.Fatal(err)
	}
	settled(t, ctx, s, "look")
	if looked != 0 {
		t.Fatalf("the denied tool ran %d times", looked)
	}
	if n := grantUses(t, s, "", core.OutcomeDeny); n != 1 {
		t.Fatalf("deny uses: %d, want 1", n)
	}
}

// lookTool is a tool that never asks for approval.
func lookTool() *core.ToolDef {
	return core.Tool("look", "Look.", func(ctx context.Context, in struct{}) (string, error) { return "seen", nil }, core.NoApproval())
}

// A compaction changes what the model is shown, never the records: a
// grant made before it keeps its id and still decides calls after it.
func TestCompactionKeepsGrants(t *testing.T) {
	ctx := context.Background()
	ran := &cmdLog{}
	script := append(says(2), wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"ls"}`}), wefttest.Say("done"))
	agent := core.New(wefttest.Script(script...), core.Name("compact-grants"), runTool(ran))
	s := mustCreate(t, ctx, thread.Memory(), agent, thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	id, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1"))
	if err != nil {
		t.Fatal(err)
	}
	talk(t, s, "q1", "q2")
	compactNow(t, s)
	if cs := compactions(t, s); len(cs) != 1 {
		t.Fatalf("compactions = %+v, want one", cs)
	}
	settled(t, ctx, s, "list")
	if gs := mustGrants(t, s); len(gs) != 1 || gs[id].Uses != 1 || len(ran.snapshot()) != 1 {
		t.Fatalf("after the compaction Grants = %+v, ran %v; want %q used once", gs, ran.snapshot(), id)
	}
}
