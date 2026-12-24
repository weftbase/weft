package memstore

import (
	"context"
	"os"
	"os/exec"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/journaltest"
)

// dropsTarget is a store that returns, for a repeated dedupe key, the
// first row without its Target and Attempt: weft would read its own
// retry as the key reused for another target.
type dropsTarget struct{ journal.Store }

func (d dropsTarget) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	before, err := d.Inbox(ctx, k, 0)
	if err != nil {
		return journal.InboxRow{}, err
	}
	row, err := d.Store.Offer(ctx, k, m)
	for _, r := range before {
		if r.Seq == row.Seq {
			row.Target, row.Attempt = "", 0
		}
	}
	return row, err
}

// The conformance suite fails a store whose repeated offer does not
// return the first row as stored: run in a child process, as a failing
// suite fails its test.
func TestConformanceRefusesAStoreThatDropsTheTarget(t *testing.T) {
	if os.Getenv("WEFT_DROPS_TARGET") == "1" {
		journaltest.Suite{New: func(_ *testing.T, now func() time.Time) journaltest.Opener {
			s := dropsTarget{New(now)}
			return func(*testing.T) journal.Store { return s }
		}}.Run(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestConformanceRefusesAStoreThatDropsTheTarget$/^row06_offer$", "-test.count=1")
	cmd.Env = append(os.Environ(), "WEFT_DROPS_TARGET=1")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "--- FAIL: TestConformanceRefusesAStoreThatDropsTheTarget/row06_offer") {
		t.Fatalf("the suite passed a store that drops the target (err %v):\n%s", err, out)
	}
}

// pagesReads is a store that caps a Read with no limit at a page.
type pagesReads struct{ journal.Store }

func (p pagesReads) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if limit <= 0 {
		limit = 1000
	}
	return p.Store.Read(ctx, k, after, limit)
}

// The conformance suite fails a store that answers a Read with no limit
// with its first page only.
func TestConformanceRefusesAStoreThatPagesAnUnlimitedRead(t *testing.T) {
	if os.Getenv("WEFT_PAGES_READS") == "1" {
		journaltest.Suite{New: func(_ *testing.T, now func() time.Time) journaltest.Opener {
			s := pagesReads{New(now)}
			return func(*testing.T) journal.Store { return s }
		}}.Run(t)
		return
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestConformanceRefusesAStoreThatPagesAnUnlimitedRead$/^read_no_limit$", "-test.count=1")
	cmd.Env = append(os.Environ(), "WEFT_PAGES_READS=1")
	out, err := cmd.CombinedOutput()
	if err == nil || !strings.Contains(string(out), "--- FAIL: TestConformanceRefusesAStoreThatPagesAnUnlimitedRead/read_no_limit") {
		t.Fatalf("the suite passed a store that pages an unlimited read (err %v):\n%s", err, out)
	}
}
