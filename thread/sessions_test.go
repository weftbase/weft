package thread_test

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// damagedHeaders is a store whose listed headers it damages on demand:
// a session it names is listed with a format-8 header this build cannot
// decode, as a store returns one whose bytes are not canonical.
type damagedHeaders struct {
	journal.Store
	mu  sync.Mutex
	bad map[journal.SessionKey]bool
}

func (d *damagedHeaders) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	es, err := d.Store.List(ctx, q)
	d.mu.Lock()
	defer d.mu.Unlock()
	for i := range es {
		if d.bad[es[i].Key] {
			es[i].Header, es[i].Format = nil, journal.Format
		}
	}
	return es, err
}

// sessionsBackend is a Storage with a way to damage one session's header
// in its store.
type sessionsBackend struct {
	name string
	open func(t *testing.T) (*thread.Storage, func(t *testing.T, k journal.SessionKey))
}

var sessionsBackends = []sessionsBackend{
	{"memory", func(t *testing.T) (*thread.Storage, func(*testing.T, journal.SessionKey)) {
		d := &damagedHeaders{Store: memstore.New(time.Now), bad: map[journal.SessionKey]bool{}}
		st, err := thread.NewStorage(d, thread.InsecureDerivedKeys())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st, func(_ *testing.T, k journal.SessionKey) {
			d.mu.Lock()
			defer d.mu.Unlock()
			d.bad[k] = true
		}
	}},
	{"sqlite", func(t *testing.T) (*thread.Storage, func(*testing.T, journal.SessionKey)) {
		path := filepath.Join(t.TempDir(), "s.db")
		st := openSQLite(t, path)
		return st, func(t *testing.T, k journal.SessionKey) {
			db, err := sql.Open("sqlite", path)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = db.Close() }()
			if _, err := db.Exec(`UPDATE sessions SET header = ? WHERE ns = ? AND id = ?`, []byte(`{"format":8,"id":`), k.Namespace, k.ID); err != nil {
				t.Fatal(err)
			}
		}
	}},
}

// createAt creates a session named id in namespace ns of st.
func createAt(t *testing.T, ctx context.Context, st *thread.Storage, ns, id string) {
	t.Helper()
	s := mustCreateManualAt(t, ctx, st, thread.SessionKey{Namespace: ns, ID: id}, listedAgent)
	mustClose(t, ctx, s)
}

// listedAgent is the one agent of the sessions createAt starts: they
// are listed, never run.
var listedAgent = core.New(wefttest.Script(), core.Name("listed"))

// collect ranges over seq to its end, failing the test on an error.
func collect(t *testing.T, seq func(func(thread.SessionInfo, error) bool)) []thread.SessionInfo {
	t.Helper()
	var out []thread.SessionInfo
	for info, err := range seq {
		if err != nil {
			t.Fatalf("Sessions: %v", err)
		}
		out = append(out, info)
	}
	return out
}

func keysOf(infos []thread.SessionInfo) []string {
	out := make([]string, len(infos))
	for i, info := range infos {
		out[i] = info.Key.String()
	}
	return out
}

// Sessions yields every session of a namespace in key order, pages by
// After and Limit, and yields a session this build cannot read with
// Unreadable set, then goes on to the sessions after it.
func TestStorageSessions(t *testing.T) {
	for _, b := range sessionsBackends {
		t.Run(b.name, func(t *testing.T) {
			ctx := context.Background()
			st, damage := b.open(t)
			for _, id := range []string{"s4", "s2", "s6", "s1", "s3", "s5", "s7"} {
				createAt(t, ctx, st, "", id)
			}
			createAt(t, ctx, st, "other", "o1")
			appendRaw(t, st, "s3", engine.ReaderProto+1, journal.Record{Kind: "future_note"})
			damage(t, journal.SessionKey{ID: "s5"})

			all := collect(t, st.Sessions(ctx, thread.SessionQuery{}))
			if got, want := keysOf(all), []string{"s1", "s2", "s3", "s4", "s5", "s6", "s7"}; !equalStrings(got, want) {
				t.Fatalf("Sessions = %v, want %v", got, want)
			}
			for _, info := range all {
				switch info.Key.ID {
				case "s3":
					if !errors.Is(info.Unreadable, thread.ErrSessionTooNew) {
						t.Errorf("s3 Unreadable = %v, want ErrSessionTooNew", info.Unreadable)
					}
				case "s5":
					if !errors.Is(info.Unreadable, thread.ErrFormat) {
						t.Errorf("s5 Unreadable = %v, want ErrFormat", info.Unreadable)
					}
				default:
					if info.Unreadable != nil || info.Definition != "listed" {
						t.Errorf("%s = %+v, want readable, definition test-agent", info.Key, info)
					}
				}
			}

			for _, limit := range []int{1, 2, 3, 7, 10} {
				var seen []string
				q := thread.SessionQuery{Limit: limit}
				for {
					page := collect(t, st.Sessions(ctx, q))
					if len(page) > limit {
						t.Fatalf("Limit %d: a page of %d", limit, len(page))
					}
					if len(page) == 0 {
						break
					}
					seen = append(seen, keysOf(page)...)
					q.After = page[len(page)-1].Key.ID
				}
				if want := keysOf(all); !equalStrings(seen, want) {
					t.Errorf("Limit %d: pages visit %v, want %v", limit, seen, want)
				}
			}

			if got := keysOf(collect(t, st.Sessions(ctx, thread.SessionQuery{Namespace: "other"}))); !equalStrings(got, []string{"other~o1"}) {
				t.Errorf("Sessions of namespace other = %v", got)
			}
			if got := collect(t, st.Sessions(ctx, thread.SessionQuery{Namespace: "none"})); len(got) != 0 {
				t.Errorf("Sessions of an empty namespace = %v", keysOf(got))
			}
		})
	}
}

// The iterator Sessions returns ranges again as a new listing of the
// same query; breaking out of it holds nothing, so Close returns; on a
// closed Storage it yields ErrClosed.
func TestStorageSessionsRangeAgainAndBreak(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		for _, id := range []string{"a", "b", "c"} {
			createAt(t, ctx, st, "", id)
		}
		seq := st.Sessions(ctx, thread.SessionQuery{Limit: 2})
		if got := keysOf(collect(t, seq)); !equalStrings(got, []string{"a", "b"}) {
			t.Fatalf("first range = %v", got)
		}
		if got := keysOf(collect(t, seq)); !equalStrings(got, []string{"a", "b"}) {
			t.Fatalf("second range = %v, want the same listing", got)
		}

		for info, err := range st.Sessions(ctx, thread.SessionQuery{}) {
			if err != nil || info.Key.ID != "a" {
				t.Fatalf("first = %+v, %v", info, err)
			}
			break
		}
		if err := st.Close(); err != nil {
			t.Fatalf("Close after a break: %v", err)
		}
		for _, err := range st.Sessions(ctx, thread.SessionQuery{}) {
			if !errors.Is(err, thread.ErrClosed) {
				t.Errorf("Sessions on a closed Storage: %v, want ErrClosed", err)
			}
		}
	})
}
