package thread_test

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// Start of a new session mints a valid id and writes a format-8 header.
func TestSessionStartNewAndStored(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent")))
		if journal.ValidSessionID(s.Key().ID) != nil || thread.StorageOf(s) != st || headerOf(t, s).Format != 8 {
			t.Fatalf("id %q, header %+v", s.Key().ID, headerOf(t, s))
		}
		turn, err := s.Send(ctx, core.User("hello"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		open := reopen(t, ctx, st, s)
		if open.Key().ID != s.Key().ID || headerOf(t, open).KeyRef != headerOf(t, s).KeyRef {
			t.Errorf("reopened %q %+v", open.Key().ID, headerOf(t, open))
		}
		if got := contextTexts(open); !equalStrings(got, []string{"hello", "hi"}) {
			t.Errorf("Context = %v", got)
		}
	})
}

func TestSessionStartNilArgs(t *testing.T) {
	ctx := context.Background()
	def := mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent")))
	var none *thread.Storage
	if _, err := none.Session(thread.SessionKey{ID: "s1"}).Start(ctx, def); err == nil {
		t.Error("Start on a nil Storage")
	}
	if _, err := thread.Memory().Session(thread.SessionKey{ID: "s1"}).Start(ctx, nil); !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("Start of a nil definition = %v, want ErrBadInput", err)
	}
	if _, err := thread.Memory().Session(thread.SessionKey{ID: "s1"}).Start(ctx, &thread.Definition{}); !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("Start of a zero definition = %v, want ErrBadInput", err)
	}
}

// Start of a stored session's reference to a session never started is
// ErrNotFound when the caller attaches only.
func TestSessionAttachUnknown(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		_, err := attach(context.Background(), st, "s_missing", core.New(wefttest.Script(), core.Name("test-agent")))
		if !errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("attach of an unknown session = %v, want ErrNotFound", err)
		}
	})
}

// List pages headers by id; Delete removes a session (deleting one the
// storage does not hold succeeds: format 8's Store.Delete).
func TestSessionListDelete(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent := core.New(wefttest.Script(), core.Name("test-agent"))
		ids := []string{"s_a", "s_b", "s_c"}
		for _, id := range ids {
			mustCreateAt(t, ctx, st, thread.SessionKey{ID: id}, agent)
		}
		page, err := listSessions(ctx, st, thread.SessionQuery{Limit: 2})
		if err != nil || len(page) != 2 || page[0].Key.ID != "s_a" || page[1].Definition != "test-agent" {
			t.Fatalf("List = %+v, %v", page, err)
		}
		rest, err := listSessions(ctx, st, thread.SessionQuery{After: page[1].Key.ID})
		if err != nil || len(rest) != 1 || rest[0].Key.ID != "s_c" {
			t.Fatalf("List after = %+v, %v", rest, err)
		}
		if err := st.Session(thread.SessionKey{ID: "s_b"}).Delete(ctx); err != nil {
			t.Fatal(err)
		}
		if _, err := attach(ctx, st, "s_b", agent); !errors.Is(err, thread.ErrNotFound) {
			t.Errorf("Start deleted = %v", err)
		}
		if err := st.Session(thread.SessionKey{ID: "s_b"}).Delete(ctx); err != nil {
			t.Errorf("Delete twice = %v, want nil", err)
		}
		if created, err := st.Session(thread.SessionKey{ID: "s_a"}).Start(ctx, mustDefine(t, agent)); created || err != nil {
			t.Errorf("Start of a taken id = %v, %v; want an attach", created, err)
		}
	})
}

// Entries holds every record; Path runs from the root to a record; the
// leaf is the last record on the line.
func TestSessionEntriesLeafPath(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("a"), wefttest.Say("b")), core.Name("test-agent")))
	for _, q := range []string{"one", "two"} {
		turn, err := s.Send(ctx, core.User(q))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
	}
	es := mustEntries(t, s)
	if len(es) < 6 || es[0].Kind != journal.KindTurn || es[0].Phase != journal.PhaseStart {
		t.Fatalf("Entries = %+v", es)
	}
	leaf := mustLeaf(t, s)
	if leaf != es[len(es)-1].ID {
		t.Errorf("Leaf = %q, want the last record %q", leaf, es[len(es)-1].ID)
	}
	path, err := s.Path(context.Background(), leaf)
	if err != nil || len(path) != len(es) || path[0].ID != es[0].ID {
		t.Errorf("Path = %d records, %v; want %d", len(path), err, len(es))
	}
	if _, err := s.Path(context.Background(), "r_missing"); !errors.Is(err, thread.ErrNoEntry) {
		t.Errorf("Path of a missing record = %v", err)
	}
}

// Branch moves the leaf: the next context leaves the branch out.
func TestSessionContextHonorsLeafMove(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("a"), wefttest.Say("b")), core.Name("test-agent")))
	t1, _ := s.Send(ctx, core.User("one"))
	if _, err := wait(t, t1); err != nil {
		t.Fatal(err)
	}
	mark := mustLeaf(t, s)
	t2, _ := s.Send(ctx, core.User("two"))
	if _, err := wait(t, t2); err != nil {
		t.Fatal(err)
	}
	if err := s.Branch(ctx, mark); err != nil {
		t.Fatal(err)
	}
	if err := waitIdle(ctx, s); err != nil {
		t.Fatal(err)
	}
	if got := contextTexts(s); !equalStrings(got, []string{"one", "a"}) {
		t.Errorf("Context after Branch = %v", got)
	}
}

func TestSessionLabelSetInfoCustom(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("a")), core.Name("test-agent")))
	turn, _ := s.Send(ctx, core.User("one"))
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	leaf := mustLeaf(t, s)
	if err := s.Label(ctx, leaf, "checkpoint"); err != nil {
		t.Fatal(err)
	}
	if err := s.SetInfo(ctx, thread.Title("Refunds"), thread.Metadata(map[string]string{"team": "billing"})); err != nil {
		t.Fatal(err)
	}
	if err := s.AddRecord(ctx, "app/state", json.RawMessage(`{"step":2}`)); err != nil {
		t.Fatal(err)
	}
	if err := waitIdle(ctx, s); err != nil {
		t.Fatal(err)
	}
	if mustLabels(t, s)[leaf] != "checkpoint" || mustInfo(t, s).Title != "Refunds" || mustInfo(t, s).Metadata["team"] != "billing" {
		t.Errorf("labels %v, title %q, meta %v", mustLabels(t, s), mustInfo(t, s).Title, mustInfo(t, s).Metadata)
	}
	if cs := mustCustoms(t, s); len(cs) != 1 || cs[0].Kind != "app/state" || string(cs[0].Data) != `{"step":2}` {
		t.Errorf("Customs = %+v", cs)
	}
	if got := contextTexts(s); !equalStrings(got, []string{"one", "a"}) {
		t.Errorf("Context = %v: session records stay out of it", got)
	}
}

// Metadata writes the first info record; SetInfo merges over it.
func TestSessionMetaMergesHeader(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(), core.Name("test-agent")), thread.Metadata(map[string]string{"a": "1", "b": "1"}))
	if err := s.SetInfo(ctx, thread.Metadata(map[string]string{"b": "2"})); err != nil {
		t.Fatal(err)
	}
	if err := waitIdle(ctx, s); err != nil {
		t.Fatal(err)
	}
	if m := mustInfo(t, s).Metadata; m["a"] != "1" || m["b"] != "2" {
		t.Errorf("Meta = %v", m)
	}
}

// failingStore refuses every offer: a Send that cannot be made durable.
type failingStore struct {
	journal.Store
	err error
}

func (f failingStore) Offer(ctx context.Context, k thread.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	return journal.InboxRow{}, f.err
}

// A Send whose row the storage refuses fails and changes nothing.
func TestSessionFailedAppendNoDivergence(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("a")), core.Name("test-agent")))
	boom := errors.New("disk full")
	bad, err := attach(ctx, over(t, failingStore{Store: thread.JournalOf(st), err: boom}), s.Key().ID, core.New(wefttest.Script(), core.Name("test-agent")))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closeSession(ctx, bad) }()
	if _, err := bad.Send(ctx, core.User("lost")); !errors.Is(err, boom) {
		t.Fatalf("Send = %v, want the storage's error", err)
	}
	if es := mustEntries(t, s); len(es) != 0 || len(queueOf(t, s)) != 0 {
		t.Errorf("a refused Send left %d records, queue %v", len(es), queueOf(t, s))
	}
}

// Concurrent Sends and reads on one session (run under -race).
func TestSessionConcurrent(t *testing.T) {
	ctx := context.Background()
	var script []wefttest.Step
	for range 8 {
		script = append(script, wefttest.Say("ok"))
	}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(script...), core.Name("test-agent")))
	var wg sync.WaitGroup
	turns := make([]*thread.Turn, 8)
	for i := range turns {
		wg.Go(func() {
			turn, err := s.Send(ctx, core.User("q"))
			if err != nil {
				t.Error(err)
				return
			}
			turns[i] = turn
			_ = mustMessages(t, s)
			_ = mustPending(t, s)
			_ = mustEntries(t, s)
		})
	}
	wg.Wait()
	for _, turn := range turns {
		if turn == nil {
			continue
		}
		if _, err := wait(t, turn); err != nil {
			t.Error(err)
		}
	}
	if n := len(contextTexts(s)); n != 16 {
		t.Errorf("Context = %d texts, want 16", n)
	}
}

// Every read path runs while the session's wakes fold new records into
// its cache (run under -race): a read never sees the fold mid-apply.
func TestSessionReadsDuringFold(t *testing.T) {
	ctx := context.Background()
	const n = 6
	var script []wefttest.Step
	for range n {
		script = append(script, wefttest.Say("ok"))
	}
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(script...), core.Name("test-agent")))
	stop := make(chan struct{})
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
				}
				_ = mustMessages(t, s)
				_ = mustPending(t, s)
				_ = mustEntries(t, s)
				_ = mustLeaf(t, s)
				_ = mustInfo(t, s).Title
				_ = mustInfo(t, s).Metadata
				_ = mustLabels(t, s)
				_ = mustCustoms(t, s)
				_ = mustGrants(t, s)
				if _, err := auditOf(ctx, s); err != nil {
					t.Error(err)
				}
				if leaf := mustLeaf(t, s); leaf != "" {
					if _, err := s.Path(context.Background(), leaf); err != nil {
						t.Error(err)
					}
				}
			}
		})
	}
	for range n {
		turn, err := s.Send(ctx, core.User("q"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
	}
	close(stop)
	wg.Wait()
	if got := len(contextTexts(s)); got != 2*n {
		t.Errorf("Context = %d texts, want %d", got, 2*n)
	}
}

// formatStore reports every session as written by weft 0.25.
type formatStore struct{ journal.Store }

func (f formatStore) Stat(ctx context.Context, k thread.SessionKey) (journal.Stat, error) {
	return journal.Stat{}, &thread.FormatError{Got: 0}
}

func (f formatStore) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	return []journal.ListEntry{{Key: thread.SessionKey{ID: "s_old"}}}, nil
}

// A format-7 session is refused with a *FormatError that says to finish
// it on weft 0.25 (owner decision 5), and so is a weft 0.25 SQLite file.
func TestStartRefusesFormat7(t *testing.T) {
	ctx := context.Background()
	_, err := attach(ctx, over(t, formatStore{thread.JournalOf(thread.Memory())}), "s_old", core.New(wefttest.Script(), core.Name("test-agent")))
	var fe *thread.FormatError
	if !errors.As(err, &fe) || !errors.Is(err, thread.ErrFormat) || !strings.Contains(err.Error(), "weft 0.25") {
		t.Fatalf("Start = %v, want a FormatError naming weft 0.25", err)
	}
	path := filepath.Join(t.TempDir(), "old.db")
	db, err := sql.Open("sqlite", path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`CREATE TABLE thread_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	_ = db.Close()
	if _, err := thread.SQLite(path, thread.InsecureDerivedKeys()); !errors.As(err, &fe) || !strings.Contains(err.Error(), "weft 0.25") {
		t.Fatalf("SQLite(0.25 file) = %v, want a FormatError", err)
	}
}
