package thread_test

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// Start records who created the session (SessionInfo.CreatedBy): its
// Actor, given alone or with info, else the Storage's when its Actor
// option named one; with neither, nothing (the header is the bytes a
// build before created_by wrote). Sessions reads it from the header as
// Info does. A Start of a session that
// exists, with another Actor, attaches and writes nothing.
func TestCreatedByStart(t *testing.T) {
	ctx := context.Background()
	calls := newCallStore(memstore.New(time.Now))
	st := over(t, calls, thread.ExternalWorkers())
	def := mustDefineAs(t, "created-by", core.New(wefttest.Script()))
	for _, c := range []struct {
		id   string
		opts []thread.StartOption
		want string
	}{
		{"alone", []thread.StartOption{thread.Actor("user:ann")}, "user:ann"},
		{"with-title", []thread.StartOption{thread.Title("t"), thread.Actor("user:bob")}, "user:bob"},
		{"default", nil, ""},
	} {
		s := st.Session(thread.SessionKey{ID: c.id})
		if created, err := s.Start(ctx, def, c.opts...); err != nil || !created {
			t.Fatalf("%s: Start = %v, %v", c.id, created, err)
		}
		if got := mustInfo(t, s).CreatedBy; got != c.want {
			t.Errorf("%s: CreatedBy %q, want %q", c.id, got, c.want)
		}
	}
	for info, err := range st.Sessions(ctx, thread.SessionQuery{}) {
		if err != nil {
			t.Fatal(err)
		}
		if info.Key.ID == "alone" && info.CreatedBy != "user:ann" {
			t.Errorf("Sessions: CreatedBy %q, want user:ann", info.CreatedBy)
		}
	}
	s := st.Session(thread.SessionKey{ID: "alone"})
	head := mustStatus(t, s).Head
	calls.take()
	if created, err := s.Start(ctx, def, thread.Actor("user:eve"), thread.Title("other")); err != nil || created {
		t.Fatalf("a Start of the existing session = %v, %v; want attached", created, err)
	}
	if got := calls.take(); got.changes() != 0 {
		t.Fatalf("the attaching Start wrote: %+v", got)
	}
	if mustStatus(t, s).Head != head || mustInfo(t, s).CreatedBy != "user:ann" {
		t.Fatalf("the attaching Start changed the session: %+v", mustInfo(t, s))
	}
	named := over(t, memstore.New(time.Now), thread.ExternalWorkers(), thread.Actor("svc:billing"))
	ns := named.Session(thread.SessionKey{ID: "named"})
	if _, err := ns.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if got := mustInfo(t, ns).CreatedBy; got != "svc:billing" {
		t.Fatalf("a Storage with a named Actor: CreatedBy %q, want svc:billing", got)
	}
	for _, a := range []thread.Actor{"weft:s_x", " WEFT:s_x", "a\nb"} {
		if _, err := st.Session(thread.SessionKey{ID: "reserved"}).Start(ctx, def, a); !errors.Is(err, thread.ErrBadInput) {
			t.Fatalf("Start with Actor %q = %v, want ErrBadInput", a, err)
		}
	}
	if _, err := st.Session(thread.SessionKey{ID: "reserved"}).Info(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("the refused Start created the session: %v", err)
	}
}

// Fork records its own creator (its Actor, else a named Storage Actor,
// else none), not its origin's; a keyed Fork retried with another Actor returns the
// first fork, whose creator stays the first call's.
func TestCreatedByFork(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open, thread.Actor("user:start"))
		f, err := r.s.Fork(r.ctx, r.first, thread.Actor("user:ann"), thread.IdempotencyKey("f1"))
		if err != nil {
			t.Fatal(err)
		}
		again, err := r.s.Fork(r.ctx, r.first, thread.Actor("user:bob"), thread.IdempotencyKey("f1"))
		if err != nil || again.Key() != f.Key() {
			t.Fatalf("the keyed retry = %v, %v; want %v", again, err, f.Key())
		}
		plain, err := r.s.Fork(r.ctx, r.first)
		if err != nil {
			t.Fatal(err)
		}
		for s, want := range map[*thread.Session]string{r.s: "user:start", f: "user:ann", plain: ""} {
			if got := mustInfo(t, s).CreatedBy; got != want {
				t.Errorf("%s: CreatedBy %q, want %q", s.Key(), got, want)
			}
		}
	})
}

// A subagent call's child is created by its parent: CreatedBy is the
// parent's reserved sender, "weft:" and its id. Export and Import keep
// it, and Erase leaves it (Sessions reads it from the erased session's
// header), as the header is never rewritten.
func TestCreatedBySubagentChildImportErase(t *testing.T) {
	child := childDef(t, []wefttest.Step{wefttest.Say("done")})
	m := play(calls(subagentCall("h1")), say("started"))
	r := newControlRig(t, memstore.New(time.Now), m, child, []thread.SubagentOption{thread.Async(), thread.ToolPolicy(core.NoApproval())})
	r.send(t, r.s, "start")
	ck := mustChildren(t, r.ctx, r.s)[0].Key
	if got := mustInfo(t, r.st.Session(ck)).CreatedBy; got != "weft:"+r.s.Key().ID {
		t.Fatalf("the child's CreatedBy %q, want weft:%s", got, r.s.Key().ID)
	}
	var b bytes.Buffer
	if err := r.s.Export(r.ctx, &b); err != nil {
		t.Fatal(err)
	}
	other := over(t, memstore.New(time.Now))
	k, err := other.Import(r.ctx, &b)
	if err != nil {
		t.Fatal(err)
	}
	want := mustInfo(t, r.s).CreatedBy
	if got := mustInfo(t, other.Session(k)).CreatedBy; got != want || want != "" {
		t.Fatalf("the import's CreatedBy %q, the origin's %q; want both none", got, want)
	}
	if err := r.s.Erase(r.ctx, thread.Actor("operator")); err != nil {
		t.Fatal(err)
	}
	found := false
	for info, err := range r.st.Sessions(r.ctx, thread.SessionQuery{}) {
		if err != nil {
			t.Fatal(err)
		}
		if info.Key == r.s.Key() {
			found = true
			if info.CreatedBy != want {
				t.Fatalf("after Erase Sessions reads CreatedBy %q, want %q kept", info.CreatedBy, want)
			}
		}
	}
	if !found {
		t.Fatal("Sessions does not list the erased session")
	}
}
