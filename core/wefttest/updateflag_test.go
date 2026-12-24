package wefttest

import (
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// A test package may have its own -update flag, whichever package starts
// first, and one -update then rewrites its files and Golden's alike.
// Each case is a package of its own, run by the go command.
func TestGoldenSharesTheUpdateFlag(t *testing.T) {
	if testing.Short() {
		t.Skip("runs the go command")
	}
	const own = `
var update = flag.Bool("update", false, "rewrite the golden files")

func TestMine(t *testing.T) { t.Logf("mine: %v", *update) }
`
	const golden = `package p

import ("testing"; "github.com/weftbase/weft/core/wefttest")

func TestGolden(t *testing.T) { wefttest.Golden(t, "golden.txt", []byte("v1\n")) }
`
	for _, tt := range []struct {
		name, own string
		mine      bool
	}{
		{"none of its own", "package p\n", false},
		{"its own", "package p\n\nimport (\"flag\"; \"testing\")\n" + own, true},
		{"defined in TestMain", `package p

import ("flag"; "os"; "testing")

var update *bool

func TestMain(m *testing.M) {
	update = flag.Bool("update", false, "rewrite the golden files")
	flag.Parse()
	os.Exit(m.Run())
}

func TestMine(t *testing.T) { t.Logf("mine: %v", *update) }
`, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			dir, err := os.MkdirTemp("testdata", "updateflag")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = os.RemoveAll(dir) })
			for name, src := range map[string]string{"golden_test.go": golden, "own_test.go": tt.own} {
				if err := os.WriteFile(filepath.Join(dir, name), []byte(src), 0o644); err != nil {
					t.Fatal(err)
				}
			}
			run := func(args ...string) (string, error) {
				out, err := exec.Command("go", append([]string{"test", "-count=1", "-v", "./" + dir}, args...)...).CombinedOutput()
				return string(out), err
			}
			if out, err := run(); err == nil || !strings.Contains(out, "does not exist; regenerate") {
				t.Fatalf("no golden file and no -update: %v\n%s", err, out)
			}
			out, err := run("-update")
			if err != nil || !strings.Contains(out, "golden golden.txt: created") {
				t.Fatalf("-update: %v\n%s", err, out)
			}
			if tt.mine && !strings.Contains(out, "mine: true") {
				t.Errorf("the package's own flag was not set:\n%s", out)
			}
			if out, err := run("-update=false"); err != nil || strings.Contains(out, "mine: true") {
				t.Fatalf("-update=false: %v\n%s", err, out)
			}
			if out, err := run(); err != nil {
				t.Fatalf("after -update: %v\n%s", err, out)
			}
		})
	}
}
