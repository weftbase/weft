package engine_test

import (
	"bytes"
	"fmt"
	"log/slog"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// A session over the whole byte budget is served and not cached, and
// the Views warns of it once, naming the session and CacheBytes, however
// often it is read. The set of sessions warned of is bounded. Not
// parallel: it swaps slog's default logger.
func TestViewsWarnsOnceOfASessionOverTheBudget(t *testing.T) {
	var buf bytes.Buffer
	old := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&buf, nil)))
	t.Cleanup(func() { slog.SetDefault(old) })

	st, k1 := storeFixed(t, "memory", "big", "big1", endedB())
	k2 := importFixed(t, st, "big2", threeIntents())
	v := NewViews(st, CacheBytes(1))
	for _, k := range []journal.SessionKey{k1, k1, k2, k1, k2} {
		if _, err := serve(v, k); err != nil {
			t.Fatal(err)
		}
		if v.Cached(k) {
			t.Fatalf("%v over the whole budget was cached", k)
		}
	}
	lines := strings.Split(strings.TrimSpace(buf.String()), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], "session=ns~big1") || !strings.Contains(lines[1], "session=ns~big2") {
		t.Fatalf("warnings:\n%s\nwant one for big1, then one for big2", buf.String())
	}
	for _, l := range lines {
		if !strings.Contains(l, "level=WARN") || !strings.Contains(l, "thread.CacheBytes") {
			t.Fatalf("warning %q: want a WARN naming thread.CacheBytes", l)
		}
	}

	for i := range 3 * MaxBigWarned {
		if n := v.MarkBig(journal.SessionKey{ID: fmt.Sprintf("s%d", i)}); n > MaxBigWarned {
			t.Fatalf("%d sessions held, want at most %d", n, MaxBigWarned)
		}
	}
}
