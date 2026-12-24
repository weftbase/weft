package wefttest

import "testing"

// NoLiveModels keeps the test offline: until t and its cleanups end,
// WEFT_MODEL_REQUESTS is "deny", so every first-party adapter (and any
// other that checks seam.ModelRequestsAllowed) refuses to call its
// provider, yielding core.ErrModelRequestsDenied from Stream before any
// network I/O. A model built from credentials or a base URL is refused,
// wherever it points; a client the test injected through an adapter's
// Client(c) option is a test double and still answers, and the models
// of this package ignore the switch.
//
// It sets a process environment variable (t.Setenv), so it panics in a
// test that called t.Parallel or under a parallel ancestor. A suite
// that runs in parallel sets WEFT_MODEL_REQUESTS=deny once for the
// whole process instead (the repository's make offline does).
func NoLiveModels(t testing.TB) {
	t.Helper()
	t.Setenv("WEFT_MODEL_REQUESTS", "deny")
}
