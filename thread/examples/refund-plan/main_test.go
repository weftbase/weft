package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/thread"
)

const wantOutput = `waiting for approval: lookup_order {"order_id":"1234"}
waiting for approval: refund {"order_id":"1234","amount":240,"reason":"damaged"} - turn awaiting_approval
support process exits; the approval stays open in the store
manager is asked: refund {"order_id":"1234","amount":240,"reason":"damaged"}
turn: Your $240 refund for order 1234 is on its way.
turn: Your $30 refund for order 1236 is on its way. - open approvals 0
turn: Sorry, order 1235 cannot be refunded for a change of mind. - open approvals 0
audit grant: refund deny=true
audit decision: lookup_order approve by desk-agent-7 via user signed=false
audit grant: lookup_order deny=false
audit decision: refund declined by refund via rule signed=false
audit decision: refund approve by manager-2026 via user signed=true
audit grant use: lookup_order approve
audit decision: refund approve by refund via rule signed=false
audit grant use: refund deny
`

// The example's output is pinned, and the session file holds what the
// model saw: the approved refund ran once, the granted lookup ran
// without asking, the refund the rule approved ran once, and the deny
// grant's refusal.
func TestRunOutput(t *testing.T) {
	db := filepath.Join(t.TempDir(), "refunds.db")
	var buf bytes.Buffer
	if err := run(&buf, db); err != nil {
		t.Fatal(err)
	}
	if buf.String() != wantOutput {
		t.Errorf("output =\n%s\nwant\n%s", buf.String(), wantOutput)
	}

	ctx := context.Background()
	st, err := thread.SQLite(db, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	msgs, err := st.Session(thread.SessionKey{ID: sessionID}).Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	b, err := json.Marshal(msgs)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"refunded $240 on order 1234",
		"refunded $30 on order 1236",
		"order 1234: refunded",
		"DENIED: store policy: no refunds for a change of mind",
	} {
		if n := strings.Count(string(b), want); n != 1 {
			t.Errorf("the conversation holds %q %d times, want once", want, n)
		}
	}
}

// The command is re-runnable: with no -db each run gets a fresh
// temporary directory and removes it.
func TestRunTwice(t *testing.T) {
	t.Setenv("TMPDIR", t.TempDir())
	for i := 0; i < 2; i++ {
		var buf bytes.Buffer
		if err := runMain(&buf, ""); err != nil {
			t.Fatalf("run %d: %v", i+1, err)
		}
		if buf.String() != wantOutput {
			t.Errorf("run %d output = %q", i+1, buf.String())
		}
	}
	left, err := os.ReadDir(os.TempDir())
	if err != nil || len(left) != 0 {
		t.Errorf("the runs left %d entries in the temp dir (%v)", len(left), err)
	}
}
