package thread

import (
	"context"
	"crypto/sha256"
	"errors"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// readCounter is a memory store that counts the record reads it serves.
type readCounter struct {
	journal.Store
	n atomic.Int64
}

func (r *readCounter) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	r.n.Add(1)
	return r.Store.Read(ctx, k, after, limit)
}

// reads is the number of record reads served so far.
func (r *readCounter) reads() int64 { return r.n.Load() }

// derivedKeys is a KeySource whose secrets derive from the key
// reference, and whose Destroy has nothing to destroy.
type derivedKeys struct{}

func (derivedKeys) Secret(_ context.Context, keyRef string) ([]byte, error) {
	sum := sha256.Sum256([]byte("test " + keyRef))
	return sum[:], nil
}

func (derivedKeys) Destroy(context.Context, string) error { return nil }

// countedStorage is a Storage over a memory store that counts its record
// reads: a read served from the Storage's cache at an unchanged head
// reads none. With WEFT_VIEWS_VERIFY every read reads the whole session,
// so the test is skipped.
func countedStorage(t *testing.T, opts ...StorageOption) (*Storage, *readCounter) {
	t.Helper()
	if os.Getenv("WEFT_VIEWS_VERIFY") == "1" {
		t.Skip("WEFT_VIEWS_VERIFY reads the whole session at every read")
	}
	rc := &readCounter{Store: memstore.New(time.Now)}
	st, err := NewStorage(rc, append([]StorageOption{Keys(derivedKeys{})}, opts...)...)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	return st, rc
}

// cached reports whether a read of s is served from the Storage's cache:
// it reads no record. A session that was not cached is cached by it.
func cached(s *Session, rc *readCounter) bool {
	before := rc.reads()
	_, _ = s.Usage(context.Background())
	return rc.reads() == before
}

// Every Session on one Storage reads through the Storage's one cache:
// what one Session read, another reads without a record read; an Erase
// drops the session's cached fold for all of them at once, with no read
// in between, and none of them serves its content again.
func TestSessionsOnOneStorageShareOneViews(t *testing.T) {
	ctx := context.Background()
	st, rc := countedStorage(t)
	agent := core.New(wefttest.Script(), core.Name("test-agent"))
	a, def := startTest(t, st, agent, Metadata(map[string]string{"topic": "refund"}))
	b := st.Session(a.Key())
	wakeTest(t, a, def)
	if metaOf(t, a)["topic"] != "refund" {
		t.Fatal("the session does not read the stored metadata")
	}
	before := rc.reads()
	if metaOf(t, b)["topic"] != "refund" {
		t.Fatal("the second Session does not read the stored metadata")
	}
	if n := rc.reads() - before; n != 0 {
		t.Fatalf("the second Session read %d times what the first had read: two caches", n)
	}
	if err := st.Session(journal.SessionKey{ID: a.Key().ID}).Erase(ctx, "op-7"); err != nil {
		t.Fatal(err)
	}
	for _, s := range []*Session{a, b} {
		if info, err := s.Info(ctx); !errors.Is(err, ErrErased) || info.Metadata != nil {
			t.Fatalf("Info of an erased session = %v, %v; want ErrErased and no metadata", info.Metadata, err)
		}
		if _, err := s.Send(ctx, core.User("hi")); !errors.Is(err, ErrErased) {
			t.Fatalf("Send to an erased session: %v, want ErrErased", err)
		}
	}
}

// metaOf is s's metadata, failing t when the read fails.
func metaOf(t *testing.T, s *Session) map[string]string {
	t.Helper()
	info, err := s.Info(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return info.Metadata
}
