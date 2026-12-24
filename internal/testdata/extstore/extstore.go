// Package extstore is a journal store written outside the weft module,
// through its public API alone: the done-check that a third party can
// implement journal.Store and prove it with journaltest (make extstore).
// Store adds nothing to the store it wraps; what it shows is that every
// type a Store method names is reachable from another module.
package extstore

import (
	"context"
	"io"
	"time"

	"github.com/weftbase/weft/journal"
)

// Store is a journal.Store that delegates to Inner.
type Store struct {
	Inner journal.Store
}

var _ journal.Store = Store{}

// Create implements journal.Store.
func (s Store) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	return s.Inner.Create(ctx, h)
}

// Import implements journal.Store.
func (s Store) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	return s.Inner.Import(ctx, x)
}

// Stat implements journal.Store.
func (s Store) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	return s.Inner.Stat(ctx, k)
}

// Read implements journal.Store.
func (s Store) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	return s.Inner.Read(ctx, k, after, limit)
}

// Claim implements journal.Store.
func (s Store) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	return s.Inner.Claim(ctx, k, holder, ttl, r)
}

// Renew implements journal.Store.
func (s Store) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	return s.Inner.Renew(ctx, k, token, ttl)
}

// Append implements journal.Store.
func (s Store) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	return s.Inner.Append(ctx, k, c, b)
}

// Release implements journal.Store.
func (s Store) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	return s.Inner.Release(ctx, k, token, wake)
}

// Offer implements journal.Store.
func (s Store) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	return s.Inner.Offer(ctx, k, m)
}

// Inbox implements journal.Store.
func (s Store) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	return s.Inner.Inbox(ctx, k, limit)
}

// Erase implements journal.Store.
func (s Store) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	return s.Inner.Erase(ctx, k, r)
}

// Delete implements journal.Store.
func (s Store) Delete(ctx context.Context, k journal.SessionKey) error {
	return s.Inner.Delete(ctx, k)
}

// List implements journal.Store.
func (s Store) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	return s.Inner.List(ctx, q)
}

// Wakes implements journal.Store: Inner's wake index, behind a type of
// this package.
func (s Store) Wakes() journal.Wakes {
	w := s.Inner.Wakes()
	if w == nil {
		return nil
	}
	return wakes{w}
}

// Close closes Inner if it is an io.Closer.
func (s Store) Close() error {
	if c, ok := s.Inner.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

type wakes struct{ inner journal.Wakes }

func (w wakes) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	return w.inner.Due(ctx, before)
}
