package thread_test

import (
	"bytes"
	"context"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A parent and its child, both finished and the parent told already, move
// to another store: the imported child offers its answer again, which must
// not tell the parent again and so start another turn there.
func TestImportFinishedDelegationStaysQuiet(t *testing.T) {
	opts := []thread.SubagentOption{thread.Async(), thread.NotifyWhenDone(), thread.ToolPolicy(core.NoApproval())}
	ctx := context.Background()
	st := thread.Memory()
	research := mustDefineAs(t, "research", core.New(wefttest.Script(wefttest.Say("found"))))
	m := wefttest.Script(researchCall("one"), wefttest.Say("started"), wefttest.Say("told"), wefttest.Say("AGAIN"), wefttest.Say("AGAIN2"))
	def := mustDefine(t, core.New(m, core.Name("a")), thread.Subagent("research", "Researches.", research, opts...))
	s := st.Session(thread.SessionKey{ID: "origin"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, st, def)
	if _, err := s.Send(ctx, core.User("go")); err != nil {
		t.Fatal(err)
	}
	drain := func(w *thread.Worker) int {
		n := 0
		for range 10 {
			due, err := w.Due(ctx)
			if err != nil {
				t.Fatal(err)
			}
			for _, k := range due {
				n++
				if _, err := w.Wake(ctx, k); err != nil {
					t.Fatal(k, err)
				}
			}
		}
		return n
	}
	drain(w)
	dump := func(s *thread.Session) (out string, n int) {
		for e, err := range s.Entries(ctx) {
			if err != nil {
				t.Fatal(err)
			}
			n++
			out += string(e.Kind) + ":" + string(e.Phase) + " "
		}
		ms, _ := s.Messages(ctx)
		for _, m := range ms {
			out += "| " + string(m.Role) + " " + m.Text()
		}
		return
	}
	before, n0 := dump(s)
	calls := len(m.Requests())
	kids := childrenOf(t, ctx, s)
	dst := thread.Memory()
	for _, k := range []thread.SessionKey{{ID: kids[0]}, s.Key()} {
		var buf bytes.Buffer
		if err := st.Session(k).Export(ctx, &buf); err != nil {
			t.Fatal(err)
		}
		if _, err := dst.Import(ctx, &buf); err != nil {
			t.Fatal(err)
		}
	}
	wakes := drain(mustWorker(t, dst, def))
	after, n1 := dump(dst.Session(s.Key()))
	t.Logf("wakes %d model calls %d -> %d, entries %d -> %d\n%s\n%s", wakes, calls, len(m.Requests()), n0, n1, before, after)
	if calls != len(m.Requests()) {
		t.Errorf("the finished parent called its model again after the move")
	}
}
