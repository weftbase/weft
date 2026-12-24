package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const wantOutput = `turn 1: Order 1234 shipped Tuesday, tracking 1Z89.
process 1 exits
found session: s_demo
reopened: customer c_42 context 2 messages, 1 custom record: cart {"items":2}
turn 2: It is due Thursday.
its instructions: You answer questions about orders for Acme.
the model was sent 3 messages; context now 4
`

// The example's output is pinned on both stores: the script is fixed,
// and the second process sees exactly what the first one recorded.
func TestRunOutput(t *testing.T) {
	db := filepath.Join(t.TempDir(), "sessions.db")
	for name, open := range map[string]store{"sqlite": sqliteFile(db), "memory": inMemory()} {
		t.Run(name, func(t *testing.T) {
			var buf bytes.Buffer
			if err := run(&buf, open); err != nil {
				t.Fatal(err)
			}
			if buf.String() != wantOutput {
				t.Errorf("output =\n%s\nwant\n%s", buf.String(), wantOutput)
			}
		})
	}
	if _, err := os.Stat(db); err != nil {
		t.Errorf("the SQLite file is not on disk: %v", err)
	}
}

// The command is re-runnable: with no -db each run gets a fresh
// temporary directory and removes it, so the fixed session id never
// meets a previous run's file.
func TestRunTwice(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	for i := 0; i < 2; i++ {
		var buf bytes.Buffer
		if err := runMain(&buf, "", false); err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
		if !strings.Contains(buf.String(), "turn 2: It is due Thursday.") {
			t.Errorf("run %d output = %q", i+1, buf.String())
		}
	}
	left, err := os.ReadDir(os.TempDir())
	if err != nil || len(left) != 0 {
		t.Errorf("the runs left %d entries in the temp dir (%v)", len(left), err)
	}
}
