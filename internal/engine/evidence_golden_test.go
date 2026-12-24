package engine_test

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"testing"

	. "github.com/weftbase/weft/internal/engine"

	"github.com/weftbase/weft/journal"
)

// countingRand is a deterministic Worker.Rand: record ids repeat run to
// run, so the bytes a wake stores do.
type countingRand struct{ n byte }

func (r *countingRand) Read(p []byte) (int, error) {
	for i := range p {
		r.n++
		p[i] = r.n
	}
	return len(p), nil
}

// The note a command row that applies to nothing becomes (an
// undecodable decision, a grant, a revocation, a label, a pin, an info,
// a custom record, a custom message, a branch, a compaction) carries the write's actor, its sender, in the
// envelope's optional actor field; the note of a row that is no command
// (a tool answer to nothing, a row of a kind the engine does not know)
// carries none. Nothing else of a note's bytes changed since the 0.26 line:
// the golden holds the envelopes a wake stores for them, less prev (the
// chain starts at the store-minted header Gen, new each run). Regenerate
// it only with a change of what a note stores that the owner approved
// (WEFT_EVIDENCE_GOLDEN=write): 0.26-line readers read these bytes.
var prev = regexp.MustCompile(`"prev":"[^"]*",`)

func TestEvidenceNotesKeepTheirBytes(t *testing.T) {
	e := newEnvOn(t, "memory")
	head := json.RawMessage(`{"junk":1}`)
	for _, kind := range []string{RowDecision, RowGrant, RowRevoke, RowLabel, RowPin, RowInfo, RowCustom, RowToolResult, "unknown_kind"} {
		m := journal.InboxMsg{Kind: kind, DedupeKey: "k:" + kind, From: "alice", Head: head, Payload: []byte(`"x"`)}
		if _, err := e.raw.Offer(ctx, e.k, m); err != nil {
			t.Fatalf("offer %s: %v", kind, err)
		}
	}
	w := e.worker(nil, nil)
	w.Rand = &countingRand{}
	e.wakeOK(w)
	// A second wake for the kinds pinned later, so the first batch's
	// bytes (its commit included) stay as they were.
	for _, kind := range []string{RowCustomMessage, RowBranch, RowCompaction} {
		m := journal.InboxMsg{Kind: kind, DedupeKey: "k:" + kind, From: "alice", Head: head, Payload: []byte(`"x"`)}
		if _, err := e.raw.Offer(ctx, e.k, m); err != nil {
			t.Fatalf("offer %s: %v", kind, err)
		}
	}
	e.wakeOK(w)
	var got bytes.Buffer
	notes := 0
	for _, r := range e.read() {
		if r.Kind != journal.KindInbox || r.Phase != journal.PhaseNote {
			t.Fatalf("seq %d is %s/%s, want only notes", r.Seq, r.Kind, r.Phase)
		}
		command := !bytes.Contains(r.Envelope, []byte(`"input_id":"8"`)) && !bytes.Contains(r.Envelope, []byte(`"input_id":"9"`))
		switch {
		case command && (r.Actor == nil || *r.Actor != journal.Actor{Kind: "user", ID: "alice"}):
			t.Errorf("seq %d: a command's note carries actor %v, want the sender", r.Seq, r.Actor)
		case !command && r.Actor != nil:
			t.Errorf("seq %d: a tool answer's or unknown row's note carries actor %+v", r.Seq, *r.Actor)
		}
		notes++
		got.Write(prev.ReplaceAll(r.Envelope, nil))
		got.WriteByte('\n')
	}
	if notes != 12 {
		t.Fatalf("%d notes, want 12", notes)
	}
	file := filepath.Join("testdata", "evidence_notes.golden")
	if os.Getenv("WEFT_EVIDENCE_GOLDEN") == "write" {
		if err := os.WriteFile(file, got.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got.Bytes(), want) {
		t.Fatalf("stored notes differ from the golden:\ngot:\n%s\nwant:\n%s", got.Bytes(), want)
	}
}
