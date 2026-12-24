package sqlitestore

import (
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// Two Store values on one file are two connection pools, as two processes
// would be. Their writes serialize on the file's write lock: no call
// surfaces SQLITE_BUSY, and the fencing and inbox rules hold under races.

// twoConnRounds is how many races each test runs.
const twoConnRounds = 40

// clock is a store clock shared by both handles; only the test moves it.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.t }

func (c *clock) Add(d time.Duration) { c.mu.Lock(); defer c.mu.Unlock(); c.t = c.t.Add(d) }

// twoHandles opens two Store values on one new file.
func twoHandles(t *testing.T) (a, b *Store, clk *clock) {
	t.Helper()
	clk = &clock{t: t0}
	path := filepath.Join(t.TempDir(), "j.db")
	return open(t, path, clk.Now), open(t, path, clk.Now), clk
}

// race runs f and g at once, released together, and waits for both.
func race(f, g func()) {
	start := make(chan struct{})
	var wg sync.WaitGroup
	for _, fn := range []func(){f, g} {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			fn()
		}()
	}
	close(start)
	wg.Wait()
}

func record(t *testing.T, id string) journal.Record {
	t.Helper()
	cm, err := journal.Commit(salt, hello)
	if err != nil {
		t.Fatal(err)
	}
	return journal.Record{ID: id, Kind: journal.KindTool, Commit: cm,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(hello)), Inline: hello}}
}

// TestTwoConnectionsReleaseVsOffer races a Release on one handle against
// an Offer on the other (conformance row 7 on two real connections).
// Either the offer lands first and the release is refused with
// ErrInboxNotEmpty, or the release lands first and the offer's wake makes
// the session due: never a released session holding a row nobody wakes for.
func TestTwoConnectionsReleaseVsOffer(t *testing.T) {
	a, b, clk := twoHandles(t)
	k, _ := create(t, a, "s1")
	for i := range twoConnRounds {
		l, err := a.Claim(ctx, k, "w1", ttl, all)
		if err != nil {
			t.Fatalf("round %d: claim: %v", i, err)
		}
		var offerErr, releaseErr error
		race(
			func() {
				_, offerErr = b.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("m", i), From: "api"})
			},
			func() { releaseErr = a.Release(ctx, k, l.Token, time.Time{}) },
		)
		if offerErr != nil {
			t.Fatalf("round %d: offer: %v", i, offerErr)
		}
		if releaseErr != nil && !errors.Is(releaseErr, journal.ErrInboxNotEmpty) {
			t.Fatalf("round %d: release: %v, want nil or ErrInboxNotEmpty", i, releaseErr)
		}
		st, err := b.Stat(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		tok := l.Token
		if releaseErr == nil {
			due, err := b.Due(ctx, clk.Now())
			if err != nil {
				t.Fatal(err)
			}
			if st.Holder != "" || len(due) != 1 || due[0] != k {
				t.Fatalf("round %d: released with holder %q, due %v: the offer's wake was lost", i, st.Holder, due)
			}
			nl, err := b.Claim(ctx, k, "w2", ttl, all)
			if err != nil {
				t.Fatalf("round %d: claim after release: %v", i, err)
			}
			tok = nl.Token
		} else if st.Holder != "w1" {
			t.Fatalf("round %d: refused release changed the holder to %q", i, st.Holder)
		}
		rows, err := a.Inbox(ctx, k, 0)
		if err != nil || len(rows) != 1 {
			t.Fatalf("round %d: inbox = %v, %v; want the one offered row", i, rows, err)
		}
		bt := journal.Batch{Records: []journal.Record{record(t, fmt.Sprint("r", i))}, Consume: []uint64{rows[0].Seq}}
		if _, _, err := b.Append(ctx, k, journal.AppendCond{Token: tok, After: st.HeadSeq}, bt); err != nil {
			t.Fatalf("round %d: consume: %v", i, err)
		}
		if err := a.Release(ctx, k, tok, time.Time{}); err != nil {
			t.Fatalf("round %d: release after consume: %v", i, err)
		}
	}
}

// TestTwoConnectionsClaimers races two claimers, one per handle, then the
// winner's append against the previous winner's on the other handle.
// Exactly one claim wins with the next epoch, the other is ErrLeaseHeld;
// the new token appends through either handle and the old one is fenced.
func TestTwoConnectionsClaimers(t *testing.T) {
	a, b, clk := twoHandles(t)
	k, _ := create(t, a, "s1")
	var old string
	var epoch, head uint64
	for i := range twoConnRounds {
		clk.Add(ttl + time.Second) // the previous lease has expired.
		var la, lb journal.Lease
		var ea, eb error
		race(
			func() { la, ea = a.Claim(ctx, k, "wa", ttl, all) },
			func() { lb, eb = b.Claim(ctx, k, "wb", ttl, all) },
		)
		win, other := la, b
		switch {
		case ea == nil && errors.Is(eb, journal.ErrLeaseHeld):
		case eb == nil && errors.Is(ea, journal.ErrLeaseHeld):
			win, other = lb, a
		default:
			t.Fatalf("round %d: claims = %v, %v; want one win and one ErrLeaseHeld", i, ea, eb)
		}
		if win.Epoch != epoch+1 || win.HeadSeq != head {
			t.Fatalf("round %d: won epoch %d head %d, want epoch %d head %d", i, win.Epoch, win.HeadSeq, epoch+1, head)
		}
		epoch = win.Epoch
		if old == "" {
			old = win.Token
			continue
		}
		var eNew, eOld error
		race(
			func() {
				_, _, eNew = other.Append(ctx, k, journal.AppendCond{Token: win.Token, After: head},
					journal.Batch{Records: []journal.Record{record(t, fmt.Sprint("new", i))}})
			},
			func() {
				_, _, eOld = a.Append(ctx, k, journal.AppendCond{Token: old, After: head},
					journal.Batch{Records: []journal.Record{record(t, fmt.Sprint("old", i))}})
			},
		)
		if eNew != nil || !errors.Is(eOld, journal.ErrFenced) {
			t.Fatalf("round %d: new token append %v, old token append %v; want nil and ErrFenced", i, eNew, eOld)
		}
		head++
		old = win.Token
	}
	st, err := b.Stat(ctx, k)
	if err != nil || st.HeadSeq != head || st.Epoch != epoch {
		t.Fatalf("stat = %+v, %v; want head %d epoch %d", st, err, head, epoch)
	}
}

// TestTwoConnectionsSameOffer races one dedupe key offered on both
// handles: one row, and both calls return it.
func TestTwoConnectionsSameOffer(t *testing.T) {
	a, b, _ := twoHandles(t)
	k, _ := create(t, a, "s1")
	for i := range twoConnRounds {
		m := journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("m", i), From: "api", Payload: hello}
		var ra, rb journal.InboxRow
		var ea, eb error
		race(
			func() { ra, ea = a.Offer(ctx, k, m) },
			func() { rb, eb = b.Offer(ctx, k, m) },
		)
		if ea != nil || eb != nil || ra.Seq != rb.Seq || ra.Seq != uint64(i+1) {
			t.Fatalf("round %d: offers = (%d, %v), (%d, %v); want one row, seq %d", i, ra.Seq, ea, rb.Seq, eb, i+1)
		}
	}
	if rows, err := b.Inbox(ctx, k, 0); err != nil || len(rows) != twoConnRounds {
		t.Fatalf("inbox has %d rows (%v), want %d", len(rows), err, twoConnRounds)
	}
}
