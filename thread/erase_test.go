package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// erased checks that every record of session k in st holds no payload
// bytes and that the last is the erasure record of operator by.
func erased(t *testing.T, ctx context.Context, st *thread.Storage, k thread.SessionKey, by string) {
	t.Helper()
	recs, err := thread.JournalOf(st).Read(ctx, k, 0, 0)
	if err != nil || len(recs) == 0 {
		t.Fatalf("Read %s = %d records, %v", k.ID, len(recs), err)
	}
	for _, r := range recs {
		if r.Payload.Inline != nil || r.Payload.Blob != "" || r.Payload.State == "present" {
			t.Errorf("%s record %d (%s) keeps its payload %+v", k.ID, r.Seq, r.Kind, r.Payload)
		}
	}
	last := recs[len(recs)-1]
	if last.Kind != journal.KindErasure || last.Actor == nil || last.Actor.Kind != "operator" || last.Actor.ID != by {
		t.Errorf("%s last record = %s by %+v, want the erasure record of operator %s", k.ID, last.Kind, last.Actor, by)
	}
	if stat, err := thread.JournalOf(st).Stat(ctx, k); err != nil || stat.Status != journal.StatusErased {
		t.Errorf("Stat %s = %+v, %v; want erased", k.ID, stat, err)
	}
}

// Erase of a parent erases the child session its wrapped tool started:
// both stay listed, hold no payload, end with the operator's erasure
// record and refuse Start with ErrErased. A second Erase is a no-op.
func TestEraseCascadesToChildren(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		leaf := thread.Subagent("leaf", "Ask the leaf.", mustDefineAs(t, "leaf", core.New(wefttest.Script(wefttest.Say("secret leaf answer")))), thread.ToolPolicy(core.NoApproval()))
		top := core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "call-leaf", Args: `{"prompt":"secret question"}`}),
			wefttest.Say("done"),
		), core.Name("test-agent"))
		s := mustCreate(t, ctx, st, top, leaf)
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		kids := childrenOf(t, ctx, s)
		if len(kids) != 1 {
			t.Fatalf("Children = %v", kids)
		}
		mustClose(t, ctx, s)

		if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, ""); !errors.Is(err, thread.ErrBadInput) {
			t.Fatalf("Erase with no operator id = %v, want ErrBadInput", err)
		}
		if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); !erasedAsBackendSays(t, err) {
			t.Fatal(err)
		}
		for _, id := range []string{s.Key().ID, kids[0]} {
			erased(t, ctx, st, thread.SessionKey{ID: id}, "op1")
			if _, err := attach(ctx, st, id, core.New(wefttest.Script(), core.Name("test-agent"))); !errors.Is(err, thread.ErrErased) {
				t.Errorf("Start %s after Erase = %v, want ErrErased", id, err)
			}
		}
		if left, err := listSessions(ctx, st, thread.SessionQuery{}); err != nil || len(left) != 2 {
			t.Errorf("List after Erase = %+v, %v; want both sessions", left, err)
		}
		if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); !erasedAsBackendSays(t, err) {
			t.Errorf("Erase again = %v, want nil", err)
		}
	})
}

// A reference held when its session is erased serves none of the erased
// content: its readers return nothing or ErrErased, a turn handle still
// running fails with ErrErased, and writes fail with ErrErased.
func TestEraseHeldReferenceDropsItsView(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret answer")), core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("secret question"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		if got := contextTexts(s); len(got) != 2 {
			t.Fatalf("context before Erase = %q", got)
		}
		leaf := mustLeaf(t, s)
		queued, err := s.Send(ctx, core.User("another secret"))
		if err != nil {
			t.Fatal(err)
		}

		if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); !erasedAsBackendSays(t, err) {
			t.Fatal(err)
		}
		if got, err := s.Messages(ctx); !errors.Is(err, thread.ErrErased) || got != nil {
			t.Errorf("Messages after Erase = %v, %v; want none and ErrErased", got, err)
		}
		if got, err := ranged(s.Entries(ctx)); !errors.Is(err, thread.ErrErased) || len(got) == 0 || got[len(got)-1].Kind != thread.KindErasure {
			t.Errorf("Entries after Erase = %d entries, %v; want the records that remain, the erasure last, and ErrErased", len(got), err)
		}
		if _, err := s.Path(context.Background(), leaf); !errors.Is(err, thread.ErrErased) {
			t.Errorf("Path after Erase = %v, want ErrErased", err)
		}
		if _, err := auditOf(ctx, s); !errors.Is(err, thread.ErrErased) {
			t.Errorf("ApprovalAudit after Erase = %v, want ErrErased", err)
		}
		if _, err := wait(t, queued); !errors.Is(err, thread.ErrErased) {
			t.Errorf("queued turn after Erase = %v, want ErrErased", err)
		}
		if _, err := s.Send(ctx, core.User("more")); !errors.Is(err, thread.ErrErased) {
			t.Errorf("Send after Erase = %v, want ErrErased", err)
		}
		if err := wakeOnce(ctx, s); err != nil {
			t.Errorf("Wake after Erase = %v, want an acknowledgement", err)
		}
	})
}

// Erase and Delete act on the session of the key's namespace only: a
// session of the same id in another namespace is untouched.
func TestEraseAndDeleteInANamespace(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent := core.New(wefttest.Script(), core.Name("test-agent"))
		mustCreateAt(t, ctx, st, thread.SessionKey{ID: "s_same"}, agent)
		mustCreateAt(t, ctx, st, thread.SessionKey{Namespace: "t1", ID: "s_same"}, agent)
		mustCreateAt(t, ctx, st, thread.SessionKey{Namespace: "t2", ID: "s_same"}, agent)

		if err := st.Session(thread.SessionKey{Namespace: "t1", ID: "s_same"}).Erase(ctx, "op1"); !erasedAsBackendSays(t, err) {
			t.Fatal(err)
		}
		erased(t, ctx, st, thread.SessionKey{Namespace: "t1", ID: "s_same"}, "op1")
		if err := st.Session(thread.SessionKey{Namespace: "t2", ID: "s_same"}).Delete(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := attachAt(ctx, st, thread.SessionKey{Namespace: "t2", ID: "s_same"}, agent); !errors.Is(err, thread.ErrNotFound) {
			t.Errorf("Start t2 after Delete = %v, want ErrNotFound", err)
		}
		if _, err := attachAt(ctx, st, thread.SessionKey{Namespace: "t1", ID: "s_same"}, agent); !errors.Is(err, thread.ErrErased) {
			t.Errorf("Start t1 after Erase = %v, want ErrErased", err)
		}
		s := mustOpen(t, ctx, st, "s_same", agent)
		mustClose(t, ctx, s)
		if stat, err := thread.JournalOf(st).Stat(ctx, thread.SessionKey{ID: "s_same"}); err != nil || stat.Status == journal.StatusErased {
			t.Errorf("Stat namespace \"\" = %+v, %v; want open", stat, err)
		}
	})
}

// erasedAsBackendSays reports whether err is what Erase returns on
// eachBackend's storage, the derived keys: nil on memory, where no
// secret exists, and ErrKeyNotDestroyed on SQLite, where the secret
// stays derivable from the stored header.
func erasedAsBackendSays(t *testing.T, err error) bool {
	if strings.Contains(t.Name(), "/memory") {
		return err == nil
	}
	return errors.Is(err, thread.ErrKeyNotDestroyed) && !errors.Is(err, thread.ErrErasureIncomplete)
}
