package thread_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The messages a SummarizeAbandoned function is given are its own: one that
// rewrites them changes nothing the session holds, so a later turn on
// that branch is shown the history as recorded.
func TestSummarizeAbandonedOwnsItsMessages(t *testing.T) {
	ctx := context.Background()
	model := wefttest.Script(says(5)...)
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, core.Name("test-agent")))
	talk(t, s, "base", "tried a rewrite", "it failed")
	left := mustLeaf(t, s)
	branchTo(t, s, ends(t, s, 1), thread.SummarizeAbandoned(func(_ context.Context, msgs []core.Message) (string, error) {
		for i := range msgs {
			for j := range msgs[i].Content {
				msgs[i].Content[j] = core.TextPart{Text: "MUTATED"}
			}
		}
		return "A rewrite was tried and dropped.", nil
	}))
	branchTo(t, s, left)
	talk(t, s, "again")
	reqs := model.Requests()
	var shown []string
	for _, m := range reqs[len(reqs)-1].Messages {
		shown = append(shown, m.Text())
	}
	if got := strings.Join(shown, "|"); strings.Contains(got, "MUTATED") || !strings.Contains(got, "tried a rewrite") {
		t.Fatalf("the turn after the summarizer was shown %q, want the recorded history", got)
	}
}

// replacing is a store that, once on, shows every Stat of a session in a
// new life: as if it were deleted and created again between any two
// reads.
type replacing struct {
	journal.Store
	on    atomic.Bool
	lives atomic.Int64
}

func (r *replacing) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := r.Store.Stat(ctx, k)
	if err == nil && r.on.Load() {
		st.Incarnation = fmt.Sprintf("life-%d", r.lives.Add(1))
	}
	return st, err
}

// A call that reads a session replaced under it on every try returns an
// error that says to retry, matching no sentinel a caller branches on
// (the session may well exist: not ErrNotFound), and writes nothing.
func TestSessionReplacedWhileRead(t *testing.T) {
	ctx := context.Background()
	st := &replacing{Store: thread.JournalOf(thread.Memory())}
	s := mustCreateManual(t, ctx, over(t, st), core.New(wefttest.Script(), core.Name("test-agent")))
	st.on.Store(true)
	err := s.Branch(ctx, "")
	st.on.Store(false)
	if err == nil || !strings.Contains(err.Error(), "session replaced while read") || !strings.Contains(err.Error(), "retry the call") || errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("Branch while the session is replaced = %v, want a replaced-while-read error to retry, not ErrNotFound", err)
	}
	if inboxRows(t, s) != 0 {
		t.Error("a call that met a replaced session offered a row")
	}
}
