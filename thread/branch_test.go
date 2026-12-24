package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// Ported from the format-7 branch_test.go and the branch cases of
// compaction_test.go. Format 8: a Branch is a `leaf` record (the
// parent-link rule: a record's parent is the leaf when it
// is appended); the history comes from turns, so each "message" is a
// turn's prompt and answer.

// ends is the id of the n-th (1-based) turn end: the record a Branch
// to "after turn n" names.
func ends(t *testing.T, s *thread.Session, n int) string { return recordID(t, s, "turn", "end", n) }

// branchTo moves the leaf and waits for the wake that applies it.
func branchTo(t *testing.T, s *thread.Session, id string, opts ...thread.BranchOption) {
	t.Helper()
	if err := s.Branch(context.Background(), id, opts...); err != nil {
		t.Fatalf("Branch: %v", err)
	}
	idle(t, context.Background(), s)
}

// A tree: a main line, a branch off its third turn, back to the main
// line's end, then onto the branch again. Each write attaches where the
// last navigation left the leaf; nothing of an abandoned line reaches
// the context; the whole tree stays on the records, and a reopen reads
// the same leaf and context.
func TestBranchTree(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(says(9)...), core.Name("test-agent")))
		talk(t, s, "m1", "m2", "m3", "m4", "m5")
		m3, m5 := ends(t, s, 3), ends(t, s, 5)
		branchTo(t, s, m3)
		talk(t, s, "b1", "b2")
		b2 := ends(t, s, 7)
		branchTo(t, s, m5)
		talk(t, s, "m6")
		branchTo(t, s, b2)
		talk(t, s, "b3")
		var prompts []string
		open := reopen(t, ctx, st, s)
		for _, m := range mustMessages(t, open) {
			if m.Role == core.RoleUser {
				prompts = append(prompts, m.Text())
			}
		}
		if want := []string{"m1", "m2", "m3", "b1", "b2", "b3"}; !equalStrings(prompts, want) {
			t.Errorf("prompts on the path = %v, want %v", prompts, want)
		}
		if mustLeaf(t, open) != mustLeaf(t, s) || !equalStrings(contextTexts(open), contextTexts(s)) {
			t.Error("a reopen reads another leaf or context")
		}
		if got := countPhase(open, "turn", "start"); got != 9 {
			t.Errorf("turns on the records = %d, want every branch kept", got)
		}
		if got := countPhase(open, "leaf", ""); got != 3 {
			t.Errorf("leaf records = %d, want 3", got)
		}
		path, err := open.Path(context.Background(), mustLeaf(t, open))
		if err != nil {
			t.Fatal(err)
		}
		if path[len(path)-1].ID != mustLeaf(t, open) {
			t.Error("Path does not end at the leaf")
		}
	})
}

// A leaf record is the leaf after a reopen: a Branch with nothing
// written after it still positions the next turn.
func TestBranchLeafEntryIsLeafAfterReopen(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(says(3)...), core.Name("test-agent")))
		talk(t, s, "one", "two")
		branchTo(t, s, ends(t, s, 1))
		open := mustOpen(t, ctx, st, s.Key().ID, core.New(wefttest.Script(wefttest.Say("from one")), core.Name("test-agent")))
		if got := contextTexts(open); !equalStrings(got, []string{"one", "a1"}) {
			t.Fatalf("reopened context = %v", got)
		}
		talk(t, open, "three")
		if got := contextTexts(open); !equalStrings(got, []string{"one", "a1", "three", "from one"}) {
			t.Errorf("context = %v", got)
		}
	})
}

// Branch validation: an unknown id is ErrNoEntry and writes nothing;
// "" is the root (an empty context).
func TestBranchValidation(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(2)...), core.Name("test-agent")))
	talk(t, s, "one")
	if err := s.Branch(ctx, "r_nowhere"); !errors.Is(err, thread.ErrNoEntry) {
		t.Errorf("Branch to an unknown id = %v, want ErrNoEntry", err)
	}
	if inboxRows(t, s) != 0 {
		t.Error("a refused Branch offered a row")
	}
	branchTo(t, s, "")
	if got := mustMessages(t, s); len(got) != 0 {
		t.Errorf("context at the root = %v", got)
	}
	talk(t, s, "fresh")
	if got := contextTexts(s); !equalStrings(got, []string{"fresh", "a2"}) {
		t.Errorf("context = %v", got)
	}
}

// Branch is a between-turns operation: while a turn runs it fails with
// ErrBusy and writes nothing; a caller whose Wait returned may Branch
// at once.
func TestBranchDuringRunningTurnFailsBusy(t *testing.T) {
	ctx := context.Background()
	s, turn, r := busy(t, ctx, thread.Memory(), []wefttest.Step{wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")})
	rows := inboxRows(t, s)
	if err := s.Branch(ctx, ""); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("Branch while a turn runs = %v, want ErrBusy", err)
	}
	if inboxRows(t, s) != rows {
		t.Error("a busy Branch offered a row")
	}
	r.open()
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	if err := s.Branch(ctx, ""); err != nil {
		t.Errorf("Branch right after Wait = %v", err)
	}
}

// SummarizeAbandoned summarizes the branch being left and shows the summary
// in its place on the new path (ADR 0020 §6).
func TestBranchSummarizeAbandoned(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(4)...), core.Name("test-agent")))
	talk(t, s, "base", "tried a rewrite", "it failed")
	var left []core.Message
	branchTo(t, s, ends(t, s, 1), thread.SummarizeAbandoned(func(_ context.Context, msgs []core.Message) (string, error) {
		left = msgs
		return "A rewrite was tried and dropped.", nil
	}))
	var saw []string
	for _, m := range left {
		saw = append(saw, m.Text())
	}
	if !strings.Contains(strings.Join(saw, "|"), "tried a rewrite") || strings.Contains(strings.Join(saw, "|"), "base") {
		t.Errorf("summarizer saw %v; want only the branch being left", saw)
	}
	got := contextTexts(s)
	if len(got) != 3 || got[0] != "base" || !strings.Contains(got[2], "A rewrite was tried and dropped.") {
		t.Errorf("context = %v, want the base then the branch summary", got)
	}
}

// SummarizeAbandoned with nothing past the branch point is loud: there is
// nothing to summarize, and the leaf does not move.
func TestBranchSummarizeAbandonedNoDivergence(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(1)...), core.Name("test-agent")))
	talk(t, s, "only")
	leaf := mustLeaf(t, s)
	err := s.Branch(ctx, leaf, thread.SummarizeAbandoned(func(context.Context, []core.Message) (string, error) { return "x", nil }))
	if err == nil {
		t.Fatal("SummarizeAbandoned over nothing succeeded")
	}
	if inboxRows(t, s) != 0 || mustLeaf(t, s) != leaf {
		t.Error("a refused SummarizeAbandoned wrote something")
	}
}

// SummarizeAbandoned across branches: the branch being left is summarized
// back to the common ancestor of the leaf and the target, and a target
// on another branch works.
func TestSummarizeAbandonedAcrossBranches(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(5)...), core.Name("test-agent")))
	talk(t, s, "root", "left a", "left b")
	branchTo(t, s, ends(t, s, 1))
	talk(t, s, "right")
	right := ends(t, s, 4)
	branchTo(t, s, ends(t, s, 3))
	var saw []string
	branchTo(t, s, right, thread.SummarizeAbandoned(func(_ context.Context, msgs []core.Message) (string, error) {
		for _, m := range msgs {
			if m.Role == core.RoleUser {
				saw = append(saw, m.Text())
			}
		}
		return "left was explored", nil
	}))
	if !equalStrings(saw, []string{"left a", "left b"}) {
		t.Errorf("summarized %v, want the left branch back to the ancestor", saw)
	}
	got := contextTexts(s)
	if got[0] != "root" || !strings.Contains(strings.Join(got, "|"), "right") || !strings.Contains(strings.Join(got, "|"), "left was explored") {
		t.Errorf("context = %v", got)
	}
}

// A threshold trigger measured on a line a Branch has left stands down:
// no compaction fires on the new line until a turn there measures
// again.
func TestTriggerStandsDownOnAnOffPathMark(t *testing.T) {
	ctx := context.Background()
	script := append(says(2), heavy(1)...)
	script = append(script, says(2)...)
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(script...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{Window: 4000, Reserve: 500, KeepRecent: 100, Summarizer: &sumRec{}}))
	talk(t, s, "one", "two", "heavy")
	branchTo(t, s, ends(t, s, 1))
	talk(t, s, "light")
	if n := len(compactions(t, s)); n != 0 {
		t.Errorf("%d compactions fired on a stale off-path mark", n)
	}
}

// A fork from a branched session copies the path up to the record and
// runs on its own.
func TestBranchThenFork(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")))
	talk(t, s, "one", "two")
	branchTo(t, s, ends(t, s, 1))
	talk(t, s, "alt")
	f := mustFork(t, ctx, s, mustLeaf(t, s))
	if !equalStrings(contextTexts(f), contextTexts(s)) {
		t.Errorf("fork context %v, origin %v", contextTexts(f), contextTexts(s))
	}
	if _, err := s.Fork(ctx, "r_nowhere"); !errors.Is(err, thread.ErrNoEntry) {
		t.Errorf("Fork of an unknown record = %v, want ErrNoEntry", err)
	}
}
