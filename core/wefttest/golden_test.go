package wefttest

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// failRecorder captures a testing.TB failure so TestGolden can assert
// that Golden fails when it must, without failing the test itself.
// Golden only ever calls Helper and Fatalf.
type failRecorder struct {
	testing.TB // nil embed: any other method would panic, which the test would catch
	failed     bool
	msg        string
}

func (f *failRecorder) Helper() {}
func (f *failRecorder) Fatalf(format string, args ...any) {
	f.failed = true
	f.msg = fmt.Sprintf(format, args...)
}

// The golden helper's own contract: a missing file fails with a hint,
// -update writes (creating parent directories), a match passes, and a
// stale file fails with a diff. Comparison is forced on regardless of
// how the binary was invoked, so this test passes under plain `go
// test` and under `-update` alike; the write path is toggled explicitly.
func TestGolden(t *testing.T) {
	prev := updating
	updating = func() bool { return false }
	defer func() { updating = prev }()

	path := filepath.Join(t.TempDir(), "nested", "golden.txt")

	missing := &failRecorder{}
	Golden(missing, path, []byte("v1\n"))
	if !missing.failed || !strings.Contains(missing.msg, "-update") {
		t.Errorf("missing file: failed=%v, msg=%q; want a failure hinting -update", missing.failed, missing.msg)
	}

	updating = func() bool { return true }
	Golden(t, path, []byte("v1\n"))
	updating = func() bool { return false }

	got, err := os.ReadFile(path)
	if err != nil || string(got) != "v1\n" {
		t.Fatalf("-update wrote %q, %v; want v1\\n (and parent dirs created)", got, err)
	}

	Golden(t, path, []byte("v1\n")) // an exact match passes

	stale := &failRecorder{}
	Golden(stale, path, []byte("v2\n"))
	if !stale.failed || !strings.Contains(stale.msg, "- v1") || !strings.Contains(stale.msg, "+ v2") {
		t.Errorf("stale file: failed=%v, msg=%q; want a diff naming both sides", stale.failed, stale.msg)
	}
}

// The diff of a long file stays small in memory, and still says what
// changed.
func TestGoldenDiffOfALongFile(t *testing.T) {
	var a, b strings.Builder
	for i := range 20_000 {
		fmt.Fprintf(&a, "a%d\n", i)
		fmt.Fprintf(&b, "b%d\n", i)
	}
	common := strings.Repeat("same\n", 20_000)
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	whole := lineDiff(a.String(), b.String())
	one := lineDiff(common+"old\n"+common, common+"new\n"+common)
	runtime.ReadMemStats(&after)
	if mb := (after.TotalAlloc - before.TotalAlloc) >> 20; mb > 100 {
		t.Errorf("the two diffs took %d MB", mb)
	}
	if one != "- old\n+ new\n" {
		t.Errorf("one changed line reads %.200q", one)
	}
	if !strings.Contains(whole, "- a0\n") || !strings.Contains(whole, "+ b19999\n") {
		t.Errorf("diff %.200q", whole)
	}
}
