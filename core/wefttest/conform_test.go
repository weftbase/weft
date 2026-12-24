package wefttest_test

import (
	"fmt"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
)

// recordingTB captures the failures a helper reports, so the helper's
// own failing path can be asserted without failing this test.
type recordingTB struct {
	testing.TB
	errs []string
}

func (r *recordingTB) Helper()           {}
func (r *recordingTB) Error(args ...any) { r.errs = append(r.errs, fmt.Sprint(args...)) }
func (r *recordingTB) Errorf(format string, args ...any) {
	r.errs = append(r.errs, fmt.Sprintf(format, args...))
}

// The conformance helper itself: a wrapper that forwards the inner
// model passes; one that forgets Info fails, naming the middleware.
func TestCheckMiddleware(t *testing.T) {
	forwarding := func(next core.Model) core.Model { return next }
	rec := &recordingTB{TB: t}
	wefttest.CheckMiddleware(rec, forwarding)
	if len(rec.errs) != 0 {
		t.Errorf("forwarding middleware failed: %v", rec.errs)
	}
	forgetful := func(next core.Model) core.Model {
		return struct{ core.Model }{next} // Stream only — no Info
	}
	rec = &recordingTB{TB: t}
	wefttest.CheckMiddleware(rec, forgetful)
	if len(rec.errs) != 1 || !strings.Contains(rec.errs[0], "dropped Info") || !strings.Contains(rec.errs[0], "core.ModelMiddleware") {
		t.Errorf("a middleware that drops Info must fail CheckMiddleware, naming it; got %q", rec.errs)
	}
}
