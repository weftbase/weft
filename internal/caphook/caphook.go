// Package caphook lets a test of this module lower one of journal's
// published caps (journal.Cap), so a rule enforced at a cap is tested
// at a small size: a segment of journal.MaxSegmentRecords records costs
// gigabytes under -race. journal.Cap.Limit, and so every check of a cap,
// reads the lowered limit while one is set; outside a test none is, and
// every cap is its published value.
//
// The package is internal: nothing outside the module can reach it, so
// a store or host never runs under a lowered cap. A cap is the whole
// test binary's, so only a top-level test that is not parallel lowers
// one (Lower enforces it), and go test runs such a test alone.
package caphook

import (
	"strconv"
	"sync/atomic"
)

// limits holds each cap's lowered limit, indexed by the cap's value; 0
// is none. A journal.Cap is a uint8.
var limits [256]atomic.Int64

// Limit returns cap c's lowered limit and true, or false when none is
// set.
func Limit[C ~uint8](c C) (int64, bool) {
	n := limits[c].Load()
	return n, n > 0
}

// T is the part of *testing.T that Lower uses.
type T interface {
	Helper()
	Setenv(key, value string)
	Cleanup(func())
}

// Lower sets cap c's limit to n (n > 0) for the rest of t, and restores
// the limit before it when t ends. t must be a top-level test that is
// not parallel, whose subtests may be parallel among themselves: t.Setenv
// panics in a parallel test, and makes a later t.Parallel panic.
func Lower[C ~uint8](t T, c C, n int64) {
	t.Helper()
	if n <= 0 {
		panic("caphook: a lowered limit is positive")
	}
	t.Setenv("WEFT_CAPHOOK_"+strconv.Itoa(int(c)), strconv.FormatInt(n, 10))
	old := limits[c].Swap(n)
	t.Cleanup(func() { limits[c].Store(old) })
}
