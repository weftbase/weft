package engine_test

import (
	"bytes"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// oldSession is testdata/session_v0.28.1.jsonl: the export of a session
// the engine of weft 0.28.1 wrote (noPromptSession), before a run could
// store a prompt. The file is never regenerated: a session a released
// weft wrote stays readable, and a worker with no prompt still writes
// its bytes.
func oldSession(t *testing.T) []byte {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("testdata", "session_v0.28.1.jsonl"))
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// noPromptSession drives a worker with no Worker.Prompt through each way
// a run starts but a delivery: from a message, from the queue, by an
// interrupt and by a rollback, with a message steered into an open run
// and one canceled before it started; its last turn is left parked on an
// approval.
func noPromptSession(t *testing.T) *env {
	e := newEnvOn(t, "memory")
	seeded := &ids0281{rand: rand.NewChaCha8([32]byte{7}), steer: idOfSteer(t, oldSession(t))} // record ids repeat run to run
	in := Inbox{Store: e.store}
	send := func(key, text string, b Busy) {
		t.Helper()
		if _, _, err := in.SendAs(ctx, e.k, user, key, core.User(text), b); err != nil {
			t.Fatal(err)
		}
	}
	work := func(tools []Tool) {
		t.Helper()
		w := e.worker(tools, nil)
		w.Rand, w.System, w.Build, w.Parallelism = seeded, "You are Acme support. <b>&", "0.28.1", 1
		w.Model = ScriptedModel{World: e.world, Script: ScenarioA, Deterministic: true}
		e.wake(w)
	}
	send("m1", "first <&> message", BusyQueue)
	send("m2", "queued", BusyQueue)
	send("m3", "steered", BusySteer)
	send("m4", "interrupts", BusyInterrupt)
	work(ScenarioATools(e.world))
	send("m5", "rolled back", BusyQueue)
	send("m6", "rolls back", BusyRollback)
	send("m7", "dropped", BusyQueue)
	if _, err := in.Drop(ctx, e.k, user, "d7", turnOf("m7")); err != nil {
		t.Fatal(err)
	}
	work(ScenarioATools(e.world))
	send("m8", "parks", BusyQueue)
	work(ScenarioBTools(e.world))
	return e
}

// ids0281 is rand, less the draw that gave the steer record its id in weft
// 0.28.1: since 0.29 that id derives from the row's key (rowRecordID).
type ids0281 struct {
	rand  io.Reader
	steer string
}

func (r *ids0281) Read(b []byte) (int, error) {
	n, err := r.rand.Read(b)
	if id, e := journal.NewRecordID(bytes.NewReader(b)); e == nil && id == r.steer {
		return r.rand.Read(b)
	}
	return n, err
}

// idOfSteer is the id of the one steer record of export b.
func idOfSteer(t *testing.T, b []byte) string {
	t.Helper()
	x, err := journal.ReadExport(bytes.NewReader(b))
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range x.Records {
		r, err := journal.DecodeEnvelope(e.Envelope)
		if err != nil {
			t.Fatal(err)
		}
		if r.Kind == journal.KindSteer {
			return r.ID
		}
	}
	t.Fatal("no steer record")
	return ""
}

// recordLines is an export's records, less each prev: the chain starts
// at the store-minted header Gen, new each run.
func recordLines(b []byte) []byte {
	_, recs, _ := bytes.Cut(b, []byte("\n"))
	return prev.ReplaceAll(recs, nil)
}

// A worker with no Worker.Prompt writes the records weft 0.28.1 wrote,
// byte for byte, but for the id of the steer record.
func TestNoPromptKeepsItsBytes(t *testing.T) {
	e := noPromptSession(t)
	var got bytes.Buffer
	if err := journal.Export(ctx, e.store, e.k, &got); err != nil {
		t.Fatal(err)
	}
	if out := os.Getenv("WEFT_OLD_SESSION_OUT"); out != "" {
		if err := os.WriteFile(out, got.Bytes(), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	old := oldSession(t)
	old = bytes.ReplaceAll(old, []byte(idOfSteer(t, old)), []byte(idOfSteer(t, got.Bytes())))
	if g, w := recordLines(got.Bytes()), recordLines(old); !bytes.Equal(g, w) {
		t.Fatalf("the records differ from weft 0.28.1's:\ngot:\n%s\nwant:\n%s", g, w)
	}
}
