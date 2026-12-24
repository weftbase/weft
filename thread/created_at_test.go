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
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// createdClock is a fake clock read past a whole millisecond (1.234567
// ms after its start), so a creation time shows its truncation, and the
// time a session created on it now records.
func createdClock() (*threadtest.Clock, time.Time) {
	clock := newFakeClock()
	clock.Advance(1234567 * time.Nanosecond)
	return clock, clock.Now().Truncate(time.Millisecond)
}

// wantCreatedAt checks that s's Info reads want as its creation time, in
// UTC.
func wantCreatedAt(t *testing.T, label string, s *thread.Session, want time.Time) {
	t.Helper()
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatalf("%s: Info: %v", label, err)
	}
	if !info.CreatedAt.Equal(want) || info.CreatedAt.Location() != time.UTC {
		t.Fatalf("%s: CreatedAt = %v, want %v (UTC)", label, info.CreatedAt, want)
	}
}

// Start records the Storage clock's now as the session's creation time,
// at millisecond precision in UTC. Nothing after the creation changes
// it: a Start that attaches, a Start on another Storage (another
// process, its clock elsewhere), wakes and a compaction. An erased
// session's Info is ErrErased, as before; its listing still shows the
// time its header records. A key deleted and started again is a new
// session with a new time.
func TestCreatedAtIsTheCreationTime(t *testing.T) {
	ctx := context.Background()
	clock, want := createdClock()
	js := memstore.New(clock.Now)
	st := over(t, js, thread.WithClock(clock))
	def := assistant(core.New(wefttest.Script(says(4)...), core.Name("assistant")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	w := mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{ID: "s1"})
	if created, err := s.Start(ctx, def); !created || err != nil {
		t.Fatalf("Start = %v, %v; want created", created, err)
	}
	wantCreatedAt(t, "start", s, want)

	clock.Advance(time.Hour)
	if created, err := s.Start(ctx, def); created || err != nil {
		t.Fatalf("Start again = %v, %v; want attached", created, err)
	}
	wantCreatedAt(t, "attach", s, want)
	other := over(t, js, thread.WithClock(newFakeClock()), thread.ExternalWorkers())
	if created, err := other.Session(s.Key()).Start(ctx, def); created || err != nil {
		t.Fatalf("Start on another Storage = %v, %v; want attached", created, err)
	}
	wantCreatedAt(t, "another Storage", other.Session(s.Key()), want)

	wakeEach(w, s, "q1", "q2", "q3")
	plan, err := w.Compact(ctx, s.Key())
	if err != nil {
		t.Fatalf("Compact: %v", err)
	}
	if plan.Summary == "" {
		t.Fatalf("Compact = %+v, want a compaction", plan)
	}
	if _, err := w.Wake(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	wantCreatedAt(t, "wakes and a compaction", s, want)

	if err := s.Erase(ctx, thread.Actor("ops")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
		t.Fatalf("Erase: %v", err)
	}
	if _, err := s.Info(ctx); !errors.Is(err, thread.ErrErased) {
		t.Fatalf("Info of an erased session = %v, want ErrErased", err)
	}
	got, err := listSessions(ctx, st, thread.SessionQuery{})
	if err != nil || len(got) != 1 || !got[0].CreatedAt.Equal(want) {
		t.Fatalf("Sessions after Erase = %+v, %v; want s1 created at %v", got, err, want)
	}

	again := st.Session(thread.SessionKey{ID: "s2"})
	if _, err := again.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if err := again.Delete(ctx); err != nil {
		t.Fatal(err)
	}
	clock.Advance(time.Minute)
	if created, err := again.Start(ctx, def); !created || err != nil {
		t.Fatalf("Start after Delete = %v, %v; want created", created, err)
	}
	wantCreatedAt(t, "started again after Delete", again, clock.Now().Truncate(time.Millisecond))
}

// listCosts starts 3 sessions on a Storage whose clock is clock, moved
// by step after each, over a store counting its calls, and returns what Sessions lists, its store
// calls, and the store calls of one Info.
func listCosts(t *testing.T, clock *threadtest.Clock, step time.Duration) (got []thread.SessionInfo, created map[string]time.Time, sessions, info callCounts) {
	t.Helper()
	ctx := context.Background()
	storeClock, _ := createdClock()
	cs := newCallStore(memstore.New(storeClock.Now))
	st := over(t, cs, thread.WithClock(clock))
	def := assistant(core.New(wefttest.Script(), core.Name("assistant")))
	created = map[string]time.Time{}
	var first *thread.Session
	for range 3 {
		s := begin(st, def)
		if first == nil {
			first = s
		}
		created[s.Key().ID] = clock.Now().Truncate(time.Millisecond)
		clock.Advance(step)
	}
	cs.take()
	got, err := listSessions(ctx, st, thread.SessionQuery{})
	if err != nil || len(got) != 3 {
		t.Fatalf("Sessions = %+v, %v; want 3", got, err)
	}
	sessions = cs.take()
	if _, err := first.Info(ctx); err != nil {
		t.Fatal(err)
	}
	return got, created, sessions, cs.take()
}

// Sessions lists each session's creation time from its header, and the
// key costs no store call: Sessions (one List, one Stat per session) and
// Info make the same calls for sessions whose headers record a creation
// time as for sessions whose headers record none.
func TestSessionsListCreatedAt(t *testing.T) {
	countsCost(t)
	clock, _ := createdClock()
	got, want, sessions, info := listCosts(t, clock, time.Minute+time.Microsecond)
	for _, s := range got {
		if w := want[s.Key.ID]; !s.CreatedAt.Equal(w) || w.IsZero() {
			t.Errorf("Sessions: %s CreatedAt = %v, want %v", s.Key, s.CreatedAt, w)
		}
	}
	bare, _, baseSessions, baseInfo := listCosts(t, threadtest.NewClock(time.Time{}), 0)
	for _, s := range bare {
		if !s.CreatedAt.IsZero() {
			t.Fatalf("baseline: %s CreatedAt = %v, want a header with none", s.Key, s.CreatedAt)
		}
	}
	if sessions.String() != baseSessions.String() || sessions["List"] != 1 || sessions["Stat"] != 3 || sessions.total() != 4 {
		t.Errorf("Sessions of 3 made %v store calls, %v without created_at; want List=1 Stat=3 for both", sessions, baseSessions)
	}
	if info.String() != baseInfo.String() || info["List"] != 1 || info["Read"] != 1 || info["Stat"] != 2 || info.total() != 4 {
		t.Errorf("Info made %v store calls, %v without created_at; want List=1 Read=1 Stat=2 for both", info, baseInfo)
	}
}

// A fork records its own creation time, not its origin's; so do a child
// Delegate creates and a child a subagent call creates in a wake, each on
// the Storage's clock. Import keeps the exported
// session's time, whatever the importing Storage's clock reads.
func TestForkChildAndImportCreatedAt(t *testing.T) {
	ctx := context.Background()
	clock, origin := createdClock()
	js := memstore.New(clock.Now)
	st := over(t, js, thread.WithClock(clock))
	leafDef := mustDefineAs(t, "leaf-agent", core.New(wefttest.Script(wefttest.Say("leaf answer"), wefttest.Say("leaf answer"))))
	def := assistant(core.New(wefttest.Script(
		wefttest.Say("a1"),
		wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "call-leaf", Args: `{"prompt":"q"}`}),
	), core.Name("assistant")), thread.Subagent("leaf", "Ask the leaf.", leafDef, thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(4))
	w := mustWorker(t, st, def)
	s := begin(st, def)
	wakeEach(w, s, "q1")

	clock.Advance(time.Minute)
	forkedAt := clock.Now().Truncate(time.Millisecond)
	f, err := s.Fork(ctx, mustLeaf(t, s))
	if err != nil {
		t.Fatal(err)
	}
	wantCreatedAt(t, "fork", f, forkedAt)
	wantCreatedAt(t, "the fork's origin", s, origin)

	clock.Advance(time.Minute)
	delegatedAt := clock.Now().Truncate(time.Millisecond)
	if _, err := s.Delegate(ctx, leafDef, "a task", thread.IdempotencyKey("job-1")); err != nil {
		t.Fatal(err)
	}
	delegated := childrenOf(t, ctx, s)[0]
	wantCreatedAt(t, "delegated child", st.Session(thread.SessionKey{Namespace: s.Key().Namespace, ID: delegated}), delegatedAt)

	clock.Advance(time.Minute)
	calledAt := clock.Now().Truncate(time.Millisecond)
	wakeEach(w, s, "q2") // the subagent call creates its child in this wake
	kids := childrenOf(t, ctx, s)
	if len(kids) != 2 {
		t.Fatalf("Children = %v; want the delegated and the called child", kids)
	}
	for _, id := range kids {
		if id != delegated {
			wantCreatedAt(t, "a wrapped tool's child", st.Session(thread.SessionKey{Namespace: s.Key().Namespace, ID: id}), calledAt)
		}
	}

	var export bytes.Buffer
	if err := s.Export(ctx, &export); err != nil {
		t.Fatal(err)
	}
	later := newFakeClock()
	later.Advance(24 * time.Hour)
	dst := over(t, memstore.New(later.Now), thread.WithClock(later))
	k, err := dst.Import(ctx, &export)
	if err != nil {
		t.Fatal(err)
	}
	wantCreatedAt(t, "imported", dst.Session(k), origin)
}

// A header that records no creation time, as every session created
// before weft 0.27 has, or a value that is not the one timestamp form,
// reads as the zero time in Info and Sessions, and the session is fully
// usable: Start attaches, a turn runs, its messages read, a fork records
// its own time.
func TestHeaderWithoutCreatedAt(t *testing.T) {
	ctx := context.Background()
	for name, value := range map[string]json.RawMessage{
		"no key":        nil,
		"no fraction":   json.RawMessage(`"2026-10-01T12:00:00Z"`),
		"an offset":     json.RawMessage(`"2026-10-01T12:00:00.000+00:00"`),
		"not a string":  json.RawMessage(`1790000000000`),
		"not a time":    json.RawMessage(`"yesterday"`),
		"seconds field": json.RawMessage(`{"s":1}`),
	} {
		t.Run(name, func(t *testing.T) {
			clock, _ := createdClock()
			st := over(t, memstore.New(clock.Now), thread.WithClock(clock))
			def := assistant(core.New(wefttest.Script(says(2)...), core.Name("assistant")))
			w := mustWorker(t, st, def)
			src := begin(st, def)
			wakeEach(w, src, "q1")
			recs, err := thread.JournalOf(st).Read(ctx, journal.SessionKey{ID: src.Key().ID}, 0, 0)
			if err != nil {
				t.Fatal(err)
			}
			old := headerOf(t, src)
			old.ID, old.Gen = "s_old", ""
			if value == nil {
				delete(old.Ext, "created_at")
			} else {
				old.Ext["created_at"] = value
			}
			rs := make([]journal.Record, len(recs))
			for i, r := range recs {
				rs[i] = r.Record
			}
			x, err := journal.Copy(old, 0, rs)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := thread.JournalOf(st).Import(ctx, x); err != nil {
				t.Fatal(err)
			}
			s := st.Session(thread.SessionKey{ID: "s_old"})
			if created, err := s.Start(ctx, def); created || err != nil {
				t.Fatalf("Start = %v, %v; want attached", created, err)
			}
			wantCreatedAt(t, "old header", s, time.Time{})
			got, err := listSessions(ctx, st, thread.SessionQuery{})
			if err != nil || len(got) != 2 {
				t.Fatalf("Sessions = %+v, %v", got, err)
			}
			for _, info := range got {
				if info.Key == s.Key() && (!info.CreatedAt.IsZero() || info.Unreadable != nil) {
					t.Fatalf("Sessions: old header listed as %+v, want readable with the zero CreatedAt", info)
				}
			}
			wakeEach(w, s, "q2")
			msgs, err := s.Messages(ctx)
			if err != nil || len(msgs) == 0 || msgs[len(msgs)-1].Text() != "a2" {
				t.Fatalf("Messages after a turn = %v, %v; want the answer a2 last", msgs, err)
			}
			clock.Advance(time.Minute)
			f, err := s.Fork(ctx, mustLeaf(t, s))
			if err != nil {
				t.Fatal(err)
			}
			wantCreatedAt(t, "fork of an old header", f, clock.Now().Truncate(time.Millisecond))
		})
	}
}

// wantNoCreatedAt checks that s's stored header bytes hold no created_at
// member and that its Info reads the zero time.
func wantNoCreatedAt(t *testing.T, label string, s *thread.Session) {
	t.Helper()
	b, err := journal.CanonicalHeader(headerOf(t, s))
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(b, []byte(`"created_at"`)) {
		t.Fatalf("%s: header %s records a creation time, want none", label, b)
	}
	wantCreatedAt(t, label, s, time.Time{})
}

// A Storage clock that reads the zero time records no creation time:
// Start, Fork, a delegated child and a subagent call's child each write a
// header with no created_at member, the one stored form of "not set",
// and each reads the zero time.
func TestZeroClockStoresNoCreatedAt(t *testing.T) {
	ctx := context.Background()
	storeClock, _ := createdClock()
	st := over(t, memstore.New(storeClock.Now), thread.WithClock(threadtest.NewClock(time.Time{})))
	leafDef := mustDefineAs(t, "leaf-agent", core.New(wefttest.Script(wefttest.Say("leaf answer"), wefttest.Say("leaf answer"))))
	def := assistant(core.New(wefttest.Script(
		wefttest.Say("a1"),
		wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "call-leaf", Args: `{"prompt":"q"}`}),
	), core.Name("assistant")), thread.Subagent("leaf", "Ask the leaf.", leafDef, thread.ToolPolicy(core.NoApproval())), thread.MaxSubagents(4))
	w := mustWorker(t, st, def)
	s := begin(st, def)
	wantNoCreatedAt(t, "start", s)
	wakeEach(w, s, "q1")
	f, err := s.Fork(ctx, mustLeaf(t, s))
	if err != nil {
		t.Fatal(err)
	}
	wantNoCreatedAt(t, "fork", f)
	if _, err := s.Delegate(ctx, leafDef, "a task", thread.IdempotencyKey("job-1")); err != nil {
		t.Fatal(err)
	}
	delegated := childrenOf(t, ctx, s)[0]
	wakeEach(w, s, "q2")
	kids := childrenOf(t, ctx, s)
	if len(kids) != 2 {
		t.Fatalf("Children = %v; want the delegated and the called child", kids)
	}
	for _, id := range kids {
		label := "a subagent call's child"
		if id == delegated {
			label = "delegated child"
		}
		wantNoCreatedAt(t, label, st.Session(thread.SessionKey{Namespace: s.Key().Namespace, ID: id}))
	}
}
