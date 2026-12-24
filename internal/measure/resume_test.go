package measure

import (
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

const resumeRuns = 30

// TestResume is M1: Claim + Read of every record + engine.Fold, each run on
// a freshly opened store handle, for sessions of about 1,000, 10,000 and
// 50,000 records (the segment cap, journal.MaxSegmentRecords; docs/limits.md
// L7 quotes this case). Read checks every envelope's canonical form.
func TestResume(t *testing.T) {
	requireLive(t)
	full := journal.MaxSegmentRecords / recsPerTurn * recsPerTurn
	for _, n := range []int{100 * recsPerTurn, 1_000 * recsPerTurn, full} { // whole turns: ~1k, ~10k and ~50k records
		t.Run(fmt.Sprint(n), func(t *testing.T) { resume(t, n) })
	}
}

func resume(t *testing.T, n int) {
	path := filepath.Join(dir(t), "j.db")
	clk := &clock{t: t0}
	k := build(t, path, clk, n)
	db, wal := fileSize(path)
	t.Logf("records=%d db=%d bytes (%.1f MiB) wal=%d bytes after build+close", n, db, float64(db)/(1<<20), wal)

	var open, claim, read, fold, total []time.Duration
	for i := 0; i < resumeRuns; i++ {
		t1 := time.Now()
		s, err := sqlitestore.Open(path, clk.Now)
		if err != nil {
			t.Fatal(err)
		}
		t2 := time.Now()
		l, err := s.Claim(ctx, k, "resumer", time.Minute, journal.ReaderRange{Lo: 1, Hi: engine.LoopProto})
		if err != nil {
			t.Fatal(err)
		}
		t3 := time.Now()
		rs, err := s.Read(ctx, k, 0, 0)
		if err != nil {
			t.Fatal(err)
		}
		t4 := time.Now()
		st, err := engine.Fold(k.ID, rs)
		if err != nil {
			t.Fatal(err)
		}
		t5 := time.Now()
		if len(rs) != n {
			t.Fatalf("read %d records, want %d", len(rs), n)
		}
		if rs[n-1].Seq != uint64(n) || len(st.Turns) != n/recsPerTurn {
			t.Fatalf("head %d, turns %d, want %d and %d", rs[n-1].Seq, len(st.Turns), n, n/recsPerTurn)
		}
		open = append(open, t2.Sub(t1))
		claim = append(claim, t3.Sub(t2))
		read = append(read, t4.Sub(t3))
		fold = append(fold, t5.Sub(t4))
		total = append(total, t5.Sub(t2))
		if err := s.Release(ctx, k, l.Token, time.Time{}); err != nil {
			t.Fatal(err)
		}
		if err := s.Close(); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("records=%d Claim+Read+Fold: %s", n, stats(total))
	t.Logf("records=%d   Claim: %s", n, stats(claim))
	t.Logf("records=%d   Read:  %s", n, stats(read))
	t.Logf("records=%d   Fold:  %s", n, stats(fold))
	t.Logf("records=%d   (Open, not in the total: %s)", n, stats(open))
}

// build creates a session of n records (n/recsPerTurn turns of turnRecords), one
// Append per turn, through the store, and closes it.
func build(t *testing.T, path string, clk *clock, n int) journal.SessionKey {
	t.Helper()
	s, err := sqlitestore.Open(path, clk.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	l, err := s.Claim(ctx, k, "builder", time.Hour, journal.ReaderRange{Lo: 1, Hi: engine.LoopProto})
	if err != nil {
		t.Fatal(err)
	}
	var heads, pays, count int
	start := time.Now()
	for i := 0; i < n/recsPerTurn; i++ {
		recs := turnRecords(i)
		for _, r := range recs {
			heads += len(r.Head)
			pays += len(r.Payload.Inline)
			count++
		}
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: uint64(i * recsPerTurn)}, journal.Batch{Records: recs}); err != nil {
			t.Fatal(err)
		}
	}
	t.Logf("built %d records in %d appends in %v; mean head %d B, mean inline payload %d B", count, n/recsPerTurn, time.Since(start), heads/count, pays/count)
	if err := s.Release(ctx, k, l.Token, time.Time{}); err != nil {
		t.Fatal(err)
	}
	return k
}
