package wefttest

import (
	"bytes"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
)

// updating reads the golden-file switch, `go test -update`: the test
// package's own -update flag when it has one, else the one wefttest
// defines. A var for tests.
var updating = func() bool {
	f := flag.Lookup("update")
	if f == nil {
		return false
	}
	on, err := strconv.ParseBool(f.Value.String())
	return err == nil && on
}

// The flag package panics when two packages define one flag, wefttest
// starts before the package that imports it, and -update is the usual
// name in Go. So wefttest defines it last: when the command line has
// -update, an argument put before it is parsed first, once every package
// and TestMain had their turn, and defines the flag if nobody did.
func init() {
	if len(os.Args) > 0 && !flag.Parsed() && hasUpdate(os.Args[1:]) {
		flag.Var(&defineLate{args: os.Args}, defineLateName, "internal to wefttest: defines -update")
		os.Args = append([]string{os.Args[0], "-" + defineLateName}, os.Args[1:]...)
	}
}

const defineLateName = "wefttest.define-update"

func hasUpdate(args []string) bool {
	for _, a := range args {
		if a == "--" {
			return false
		}
		name, _, _ := strings.Cut(a, "=")
		if name == "-update" || name == "--update" {
			return true
		}
	}
	return false
}

// defineLate is the argument's flag; parsing it puts os.Args back.
type defineLate struct{ args []string }

func (*defineLate) String() string   { return "" }
func (*defineLate) IsBoolFlag() bool { return true }
func (d *defineLate) Set(string) error {
	os.Args = d.args
	if flag.Lookup("update") == nil {
		flag.Bool("update", false, "rewrite golden files instead of comparing")
	}
	return nil
}

// Golden compares got against the committed golden file at path. With
// -update it writes got (creating parent directories) and logs which
// files it created or changed, so a regeneration run says what was
// stale rather than rewriting everything silently; an up-to-date file
// is left untouched. Otherwise a mismatch fails the test with a line
// diff, and a missing file fails with a hint to regenerate. Note the
// flag goes after the package list
// (`go test ./... -update`): placed before it, the go tool routes it to
// the wrong package's binary. A test package that has an -update flag of
// its own keeps it: Golden reads that one.
//
//	func TestManifest(t *testing.T) {
//		b, err := core.Manifest(newAgent())
//		if err != nil { t.Fatal(err) }
//		wefttest.Golden(t, "weft.json", b)
//	}
func Golden(t testing.TB, path string, got []byte) {
	t.Helper()
	if updating() {
		prev, err := os.ReadFile(path)
		switch {
		case err == nil && bytes.Equal(prev, got):
			return // up to date: nothing rewritten, nothing to report
		case err == nil:
			t.Logf("golden %s: stale, rewritten", path)
		case os.IsNotExist(err):
			t.Logf("golden %s: created", path)
		default:
			t.Fatalf("golden %s: %v", path, err)
		}
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatalf("golden %s: %v", path, err)
		}
		if err := os.WriteFile(path, got, 0o644); err != nil {
			t.Fatalf("golden %s: %v", path, err)
		}
		return
	}
	want, err := os.ReadFile(path)
	if err != nil {
		if os.IsNotExist(err) {
			t.Fatalf("golden file %s does not exist; regenerate with `go test ./... -update` from the module root and commit the result", path)
		}
		t.Fatalf("golden %s: %v", path, err)
	}
	if !bytes.Equal(want, got) {
		t.Fatalf("golden file %s is stale; regenerate with `go test ./... -update` and commit the result.\ndiff (- committed, + generated):\n%s", path, lineDiff(string(want), string(got)))
	}
}

// maxDiffCells bounds the table lineDiff matches lines with (8 bytes a
// cell).
const maxDiffCells = 1 << 20

// lineDiff renders a minimal line diff between a and b — hand-rolled
// (no dependency), test output only.
func lineDiff(a, b string) string {
	x, y := strings.Split(a, "\n"), strings.Split(b, "\n")
	for len(x) > 0 && len(y) > 0 && x[0] == y[0] {
		x, y = x[1:], y[1:]
	}
	for len(x) > 0 && len(y) > 0 && x[len(x)-1] == y[len(y)-1] {
		x, y = x[:len(x)-1], y[:len(y)-1]
	}
	if len(x)*len(y) > maxDiffCells {
		// Too long to match line by line: the changed part whole.
		return "- " + strings.Join(x, "\n- ") + "\n+ " + strings.Join(y, "\n+ ") + "\n"
	}
	// lcs[i][j] is the length of the longest common subsequence of
	// x[i:] and y[j:].
	n, m := len(x), len(y)
	lcs := make([][]int, n+1)
	for i := range lcs {
		lcs[i] = make([]int, m+1)
	}
	for i := n - 1; i >= 0; i-- {
		for j := m - 1; j >= 0; j-- {
			switch {
			case x[i] == y[j]:
				lcs[i][j] = lcs[i+1][j+1] + 1
			case lcs[i+1][j] >= lcs[i][j+1]:
				lcs[i][j] = lcs[i+1][j]
			default:
				lcs[i][j] = lcs[i][j+1]
			}
		}
	}
	var sb strings.Builder
	var i, j int
	for i < n && j < m {
		switch {
		case x[i] == y[j]:
			i, j = i+1, j+1
		case lcs[i+1][j] >= lcs[i][j+1]:
			fmt.Fprintf(&sb, "- %s\n", x[i])
			i++
		default:
			fmt.Fprintf(&sb, "+ %s\n", y[j])
			j++
		}
	}
	for ; i < n; i++ {
		fmt.Fprintf(&sb, "- %s\n", x[i])
	}
	for ; j < m; j++ {
		fmt.Fprintf(&sb, "+ %s\n", y[j])
	}
	return sb.String()
}
