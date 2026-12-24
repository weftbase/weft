package threadtest

import (
	"testing"
	"time"
)

// deadlineTB is a testing.TB whose deadline is at.
type deadlineTB struct {
	testing.TB
	at time.Time
}

func (d deadlineTB) Deadline() (time.Time, bool) { return d.at, !d.at.IsZero() }

// The kit's bound is a minute at most, even when the test's deadline is
// far, and ends before a nearer deadline.
func TestBound(t *testing.T) {
	for _, c := range []struct {
		name string
		left time.Duration // until the test's deadline; 0: none
		max  time.Duration
	}{
		{"no deadline", 0, maxBound},
		{"far deadline", 10 * time.Minute, maxBound},
		{"near deadline", 20 * time.Second, 20*time.Second - boundMargin},
		{"very near deadline", 4 * time.Second, 2 * time.Second},
	} {
		t.Run(c.name, func(t *testing.T) {
			var at time.Time
			if c.left > 0 {
				at = time.Now().Add(c.left)
			}
			ctx, cancel := bound(deadlineTB{TB: t, at: at})
			defer cancel()
			end, ok := ctx.Deadline()
			if left := time.Until(end); !ok || left > c.max {
				t.Fatalf("bound ends %v from now, want at most %v", left, c.max)
			}
		})
	}
}
