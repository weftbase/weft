package thread_test

import (
	"bytes"
	"context"
	"fmt"
	"reflect"
	"regexp"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// idLike matches the per-session values of a record: ids, turn ids,
// keys, commitments and hashes.
var idLike = regexp.MustCompile(`[a-z0-9]+:[0-9a-f]{32,64}|\b[a-z0-9]{26,40}\b`)

// core.ReportProgress in a session's tool handler stores nothing: the
// session's records are byte for byte those of the same turn whose
// handler reports nothing (ids, keys and hashes numbered by first
// appearance: each session has its own), and a read of Turn.Events that
// begins once the turn has run (on the Worker's own Storage) is given no
// ToolProgress: progress is never replayed.
func TestReportProgressStoresNothing(t *testing.T) {
	run := func(t *testing.T, report bool) ([]byte, int) {
		ctx := context.Background()
		w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
		work := core.Tool("work", "A long call.", func(ctx context.Context, _ struct{}) (string, error) {
			if report {
				core.ReportProgress(ctx, map[string]int{"done": 1})
			}
			return "ok", nil
		}, core.NoApproval())
		s := w.create(w.proc(), core.New(wefttest.Script(
			wefttest.ToolCalls(wefttest.Call{Name: "work", ID: "c1"}), wefttest.Say("done")), work, core.Name("test-agent")))
		turn, err := s.Send(ctx, core.User("go"))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		progress := 0
		for ev, err := range turn.Events(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			if _, ok := ev.Event.(core.ToolProgress); ok {
				progress++
			}
		}
		var b bytes.Buffer
		for _, r := range records(t, s) {
			b.Write(r.Envelope)
			b.WriteByte('\n')
		}
		seen := map[string]string{}
		return idLike.ReplaceAllFunc(b.Bytes(), func(id []byte) []byte {
			if _, ok := seen[string(id)]; !ok {
				seen[string(id)] = fmt.Sprintf("<%d>", len(seen))
			}
			return []byte(seen[string(id)])
		}), progress
	}
	quiet, _ := run(t, false)
	loud, n := run(t, true)
	if n != 0 {
		t.Errorf("Turn.Events yielded %d ToolProgress, want none", n)
	}
	if !bytes.Equal(quiet, loud) {
		t.Errorf("records differ with progress reported:\n%s\nwithout:\n%s", loud, quiet)
	}
}

// A reader of Turn.Events on the Storage whose Worker runs the call,
// listening while it runs, gets the call's ToolProgress live: Seq 0,
// the turn's RunID, between the call's ToolStart and its ToolFinish. A
// reader on another Storage over the same store (another process) gets
// the recorded events alone.
func TestReportProgressReachesTheWorkersReaders(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	work := core.Tool("work", "A long call.", func(ctx context.Context, _ struct{}) (string, error) {
		core.ReportProgress(ctx, map[string]int{"pct": 50})
		return "ok", nil
	}, core.NoApproval())
	s := mustCreateManual(t, ctx, over(t, js), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "work", ID: "c1"}), wefttest.Say("done")), work, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	other := over(t, js).Session(s.Key())
	here, hereDone := follow(turn.Events(ctx))
	there, thereDone := follow(other.Turn(turn.ID()).Events(ctx))
	threadtest.WaitListening(t, turn)
	threadtest.WaitListening(t, other.Turn(turn.ID()))
	wakeOK(t, s)
	evsHere, evsThere := collectEvents(t, here, hereDone), collectEvents(t, there, thereDone)
	want := []string{"RunStart", "StepStart", "StepFinish", "ToolStart", "ToolProgress", "ToolFinish", "StepStart", "TextDelta", "StepFinish", "RunFinish"}
	if k := eventKinds(evsHere); !reflect.DeepEqual(k, want) {
		t.Fatalf("the Worker's Storage read %v, want %v", k, want)
	}
	for _, ev := range evsHere {
		if p, ok := ev.Event.(core.ToolProgress); ok {
			if ev.Seq != 0 || p.RunID != turn.ID() || p.CallID != "c1" || p.Name != "work" || string(p.Data) != `{"pct":50}` {
				t.Errorf("progress %+v (Seq %d)", p, ev.Seq)
			}
		}
	}
	for _, ev := range evsThere {
		if _, ok := ev.Event.(core.ToolProgress); ok {
			t.Errorf("another Storage read a ToolProgress: %v", eventKinds(evsThere))
		}
	}
}
