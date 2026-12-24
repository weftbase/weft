package engine_test

import (
	"context"
	"fmt"
	"sync"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// readCounter counts the Reads a Views makes of the store it wraps: the
// reads from seq 0 and the records every Read returns.
type readCounter struct {
	journal.Store
	mu      sync.Mutex
	colds   int // Reads from seq 0
	records int // records returned by every Read
}

func (c *readCounter) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	rs, err := c.Store.Read(ctx, k, after, limit)
	c.mu.Lock()
	defer c.mu.Unlock()
	if after == 0 {
		c.colds++
	}
	c.records += len(rs)
	return rs, err
}

func (c *readCounter) reset() (colds, records int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	colds, records = c.colds, c.records
	c.colds, c.records = 0, 0
	return colds, records
}

// TestWarmWakeReadsTail pins the wake's cost through Views: once the
// session is loaded, a wake reads only the records appended since (its
// own batches read back), never the session from seq 0, however long
// it grows.
func TestWarmWakeReadsTail(t *testing.T) {
	t.Setenv("WEFT_VIEWS_VERIFY", "0") // verify mode reads from seq 0 by design
	e := newEnvOn(t, "memory")
	rc := &readCounter{Store: e.store}
	v := NewViews(rc)
	turn := func(i int) {
		t.Helper()
		if _, _, err := (Inbox{Store: v}).Send(ctx, e.k, user, fmt.Sprintf("m%d", i), core.User(fmt.Sprintf("turn %d", i))); err != nil {
			t.Fatal(err)
		}
		w := e.worker(ScenarioATools(e.world), nil)
		w.Store = v
		if err := w.Wake(ctx, e.k); err != nil {
			t.Fatal(err)
		}
	}
	turn(0)
	rc.reset()
	for i := 1; i <= 4; i++ {
		before := e.stat().HeadSeq
		turn(i)
		appended := int(e.stat().HeadSeq - before)
		colds, records := rc.reset()
		t.Logf("turn %d: session at seq %d, %d appended, %d read from seq 0, %d records read", i, before, appended, colds, records)
		if colds != 0 {
			t.Errorf("turn %d: the warm wake read the session from seq 0 %d times", i, colds)
		}
		if records > appended {
			t.Errorf("turn %d: the warm wake read %d records, more than the %d it appended", i, records, appended)
		}
	}
}
