package memstore

import (
	"context"
	"errors"
	"os"
	"os/exec"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
)

// gapSeqs is a legal store whose inbox seqs start late and have gaps, as
// a database sequence shared by every session gives them: seq n of the
// memory store is n*7+100 here.
type gapSeqs struct{ journal.Store }

func gapped(n uint64) uint64 {
	if n == 0 {
		return 0
	}
	return n*7 + 100
}

func (g gapSeqs) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	r, err := g.Store.Offer(ctx, k, m)
	r.Seq = gapped(r.Seq)
	return r, err
}

func (g gapSeqs) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	rs, err := g.Store.Inbox(ctx, k, limit)
	for i := range rs {
		rs[i].Seq = gapped(rs[i].Seq)
	}
	return rs, err
}

func (g gapSeqs) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := g.Store.Stat(ctx, k)
	st.InboxSeq = gapped(st.InboxSeq)
	return st, err
}

func (g gapSeqs) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	consume := make([]uint64, len(b.Consume))
	for i, n := range b.Consume {
		if n > 100 && (n-100)%7 == 0 {
			consume[i] = (n - 100) / 7
		} // else 0, a row no store holds
	}
	b.Consume = consume
	return g.Store.Append(ctx, k, c, b)
}

func newGapSeqs(_ *testing.T, now func() time.Time) journaltest.Opener {
	s := gapSeqs{New(now)}
	return func(*testing.T) journal.Store { return s }
}

// The suites pass a store whose InboxRow.Seq has gaps: journal.Store
// allows them.
func TestSuitesTakeInboxSeqsWithGaps(t *testing.T) {
	t.Run("Suite", func(t *testing.T) { t.Parallel(); journaltest.Suite{New: newGapSeqs}.Run(t) })
	t.Run("Kill", func(t *testing.T) { t.Parallel(); journaltest.Kill{New: newGapSeqs}.Run(t) })
}

// failsCheck is a store whose Read fails when Kill's own check in a
// running tool or model call asks.
type failsCheck struct {
	journal.Store
	caller string
}

func (s failsCheck) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	pcs := make([]uintptr, 32)
	frames := runtime.CallersFrames(pcs[:runtime.Callers(2, pcs)])
	for more := true; more; {
		var f runtime.Frame
		f, more = frames.Next()
		if strings.Contains(f.Function, "journaltest") && strings.Contains(f.Function, s.caller) {
			return nil, errors.New("no free connection")
		}
	}
	return s.Store.Read(ctx, k, after, limit)
}

// Kill fails, with the store's error, when the store gives an error to
// the check of a running tool or model call: it does not stand still. Run in
// a child process, as a failing suite fails its test.
func TestKillFailsWhenACheckCannotRead(t *testing.T) {
	if caller := os.Getenv("WEFT_FAILS_CHECK"); caller != "" {
		journaltest.Kill{New: func(_ *testing.T, now func() time.Time) journaltest.Opener {
			s := failsCheck{New(now), caller}
			return func(*testing.T) journal.Store { return s }
		}}.Run(t)
		return
	}
	for _, caller := range []string{"watchTool", "watchModel"} {
		t.Run(caller, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(os.Args[0], "-test.run=^TestKillFailsWhenACheckCannotRead$/^DuplicateOffer$", "-test.count=1", "-test.timeout=60s")
			cmd.Env = append(os.Environ(), "WEFT_FAILS_CHECK="+caller)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "no free connection") || strings.Contains(string(out), "test timed out") {
				t.Fatalf("Kill did not fail with the store's error (err %v):\n%.6000s", err, out)
			}
		})
	}
}

// badSeqs is a store that numbers its inbox rows wrongly: "zero" from 0
// on, "off by one" with an Offer that names another row than Inbox does.
type badSeqs struct {
	journal.Store
	fault string
}

func (s badSeqs) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	r, err := s.Store.Offer(ctx, k, m)
	if err == nil && s.fault == "zero" {
		r.Seq--
	} else if err == nil {
		r.Seq++
	}
	return r, err
}

func (s badSeqs) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	rs, err := s.Store.Inbox(ctx, k, limit)
	for i := range rs {
		if s.fault == "zero" {
			rs[i].Seq--
		}
	}
	return rs, err
}

func (s badSeqs) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if s.fault == "zero" {
		b.Consume = append([]uint64(nil), b.Consume...)
		for i := range b.Consume {
			b.Consume[i]++
		}
	}
	return s.Store.Append(ctx, k, c, b)
}

// Kill alone refuses a store whose rows start at 0, or whose Offer returns
// another seq than Inbox: gaps are legal, these are not.
func TestKillRefusesWrongInboxSeqs(t *testing.T) {
	if fault := os.Getenv("WEFT_BAD_SEQS"); fault != "" {
		journaltest.Kill{New: func(_ *testing.T, now func() time.Time) journaltest.Opener {
			s := badSeqs{New(now), fault}
			return func(*testing.T) journal.Store { return s }
		}}.Run(t)
		return
	}
	for _, fault := range []string{"zero", "off by one"} {
		t.Run(fault, func(t *testing.T) {
			t.Parallel()
			cmd := exec.Command(os.Args[0], "-test.run=^TestKillRefusesWrongInboxSeqs$/^DuplicateOffer$", "-test.count=1", "-test.timeout=60s")
			cmd.Env = append(os.Environ(), "WEFT_BAD_SEQS="+fault)
			out, err := cmd.CombinedOutput()
			if err == nil || !strings.Contains(string(out), "offer msg1: row") {
				t.Fatalf("Kill passed a store with wrong inbox seqs (err %v):\n%.4000s", err, out)
			}
		})
	}
}
