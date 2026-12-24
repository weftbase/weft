package thread

import (
	"context"
	"time"

	"github.com/weftbase/weft/journal"
)

// gated is the store of a Storage as its cache and the engine reach it:
// every call runs under the Storage's gate (enter), so none starts once
// Close has run, and Close returns only once the calls in flight have.
type gated struct{ st *Storage }

func (g gated) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if err := g.st.enter(); err != nil {
		return journal.Header{}, err
	}
	defer g.st.done()
	return g.st.js.Create(ctx, h)
}

func (g gated) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	if err := g.st.enter(); err != nil {
		return journal.Header{}, err
	}
	defer g.st.done()
	return g.st.js.Import(ctx, x)
}

func (g gated) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if err := g.st.enter(); err != nil {
		return journal.Stat{}, err
	}
	defer g.st.done()
	return g.st.js.Stat(ctx, k)
}

func (g gated) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if err := g.st.enter(); err != nil {
		return nil, err
	}
	defer g.st.done()
	return g.st.js.Read(ctx, k, after, limit)
}

func (g gated) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	if err := g.st.enter(); err != nil {
		return journal.Lease{}, err
	}
	defer g.st.done()
	return g.st.js.Claim(ctx, k, holder, ttl, r)
}

func (g gated) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (now, until time.Time, err error) {
	if err := g.st.enter(); err != nil {
		return time.Time{}, time.Time{}, err
	}
	defer g.st.done()
	return g.st.js.Renew(ctx, k, token, ttl)
}

func (g gated) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if err := g.st.enter(); err != nil {
		return nil, time.Time{}, err
	}
	defer g.st.done()
	return g.st.js.Append(ctx, k, c, b)
}

func (g gated) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	if err := g.st.enter(); err != nil {
		return err
	}
	defer g.st.done()
	return g.st.js.Release(ctx, k, token, wake)
}

// Offer tells the Storage's running Workers of the row once the store
// accepted it (offerFanout).
func (g gated) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if err := g.st.enter(); err != nil {
		return journal.InboxRow{}, err
	}
	r, err := g.st.js.Offer(ctx, k, m)
	g.st.done()
	if err == nil {
		g.st.offers.offered(k)
	}
	return r, err
}

func (g gated) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	if err := g.st.enter(); err != nil {
		return nil, err
	}
	defer g.st.done()
	return g.st.js.Inbox(ctx, k, limit)
}

func (g gated) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	if err := g.st.enter(); err != nil {
		return 0, time.Time{}, err
	}
	defer g.st.done()
	seq, at, err := g.st.js.Erase(ctx, k, r)
	if committed(err) {
		g.st.hub.drop(k)
	}
	return seq, at, err
}

func (g gated) Delete(ctx context.Context, k journal.SessionKey) error {
	if err := g.st.enter(); err != nil {
		return err
	}
	defer g.st.done()
	err := g.st.js.Delete(ctx, k)
	if committed(err) {
		g.st.hub.drop(k)
	}
	return err
}

func (g gated) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	if err := g.st.enter(); err != nil {
		return nil, err
	}
	defer g.st.done()
	return g.st.js.List(ctx, q)
}

// Wakes is the store's Wakes under the gate too; nil when the store has
// no wake index.
func (g gated) Wakes() journal.Wakes {
	if g.st.js.Wakes() == nil {
		return nil
	}
	return gatedWakes(g)
}

type gatedWakes struct{ st *Storage }

func (g gatedWakes) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	if err := g.st.enter(); err != nil {
		return nil, err
	}
	defer g.st.done()
	return g.st.js.Wakes().Due(ctx, before)
}
