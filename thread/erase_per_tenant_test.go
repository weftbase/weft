package thread_test

import (
	"context"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// perTenant keeps each namespace in a database file of its own.
type perTenant struct {
	journal.Store // the default database ("" and every method a test does not route)
	acme          journal.Store
}

func (p perTenant) of(ns string) journal.Store {
	if ns == "acme" {
		return p.acme
	}
	return p.Store
}
func (p perTenant) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	return p.of(h.Namespace).Create(ctx, h)
}
func (p perTenant) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	return p.of(k.Namespace).Stat(ctx, k)
}
func (p perTenant) Read(ctx context.Context, k journal.SessionKey, a uint64, l int) ([]journal.StoredRecord, error) {
	return p.of(k.Namespace).Read(ctx, k, a, l)
}
func (p perTenant) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	return p.of(k.Namespace).Offer(ctx, k, m)
}
func (p perTenant) Claim(ctx context.Context, k journal.SessionKey, h string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	return p.of(k.Namespace).Claim(ctx, k, h, ttl, r)
}
func (p perTenant) Release(ctx context.Context, k journal.SessionKey, tok string, w time.Time) error {
	return p.of(k.Namespace).Release(ctx, k, tok, w)
}
func (p perTenant) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	return p.of(k.Namespace).Append(ctx, k, c, b)
}
func (p perTenant) Wakes() journal.Wakes { return p.acme.Wakes() }
func (p perTenant) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	return p.acme.Import(ctx, x) // every session of this test is acme's
}
func (p perTenant) Inbox(ctx context.Context, k journal.SessionKey, l int) ([]journal.InboxRow, error) {
	return p.of(k.Namespace).Inbox(ctx, k, l)
}
func (p perTenant) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond) // sqlitestore waits 30 s for the log
	defer cancel()
	return p.of(k.Namespace).Erase(ctx, k, r)
}
func (p perTenant) Delete(ctx context.Context, k journal.SessionKey) error {
	ctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond) // sqlitestore waits 30 s for the log
	defer cancel()
	return p.of(k.Namespace).Delete(ctx, k)
}
func (p perTenant) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	return p.of("acme").List(ctx, q)
}

// A store with a file per tenant: Erase finishes the log of the session's
// own tenant, not of the default one, before it reports success.
func TestEraseOverAPerTenantStore(t *testing.T) {
	ctx := context.Background()
	open := func(p string) journal.Store {
		js, err := sqlitestore.Open(p, time.Now)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = js.Close() })
		return js
	}
	dir := t.TempDir()
	acme := filepath.Join(dir, "acme.db")
	st, err := thread.NewStorage(perTenant{open(filepath.Join(dir, "default.db")), open(acme)}, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	def := mustDefine(t, core.New(wefttest.Script(), core.Name("a")))
	mustWorker(t, st, def)
	s := st.Session(thread.SessionKey{Namespace: "acme", ID: "s"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(ctx, core.User("TOPSECRET")); err != nil {
		t.Fatal(err)
	}
	holdLog(t, acme) // a reader holds acme's log to the end of the test
	dctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if err := s.Erase(dctx, "op"); !errors.Is(err, thread.ErrErasureIncomplete) {
		t.Errorf("Erase while a reader holds the tenant's log = %v, want ErrErasureIncomplete", err)
	}
}
