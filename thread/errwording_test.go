package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The two shapes of a Turn.Wait error: a failed call reads
// `thread: wait of turn "id" of "key": <cause>`; a turn's outcome
// (canceled, dropped) is the outcome's own error, as a bare run returns
// its own.
func TestWaitErrorShapes(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if err := turn.Cancel(ctx); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	if _, err := wait(t, turn); err == nil || err.Error() != "thread: message dropped" || !errors.Is(err, thread.ErrDropped) {
		t.Errorf("Wait of a dropped turn = %v, want the outcome %q", err, "thread: message dropped")
	}
	ghost := s.Turn("t_none")
	want := `thread: wait of turn "t_none" of "` + s.Key().ID + `": no such turn`
	if _, err := ghost.Wait(ctx); err == nil || err.Error() != want {
		t.Errorf("Wait of an unknown turn = %v, want %q", err, want)
	}
	open, err := s.Send(ctx, core.User("again"))
	if err != nil {
		t.Fatal(err)
	}
	ended, cancel := context.WithTimeout(ctx, time.Millisecond)
	defer cancel()
	<-ended.Done()
	prefix := `thread: wait of turn "` + open.ID() + `" of "` + s.Key().ID + `": `
	if _, err := open.Wait(ended); err == nil || !strings.HasPrefix(err.Error(), prefix) || !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("Wait whose ctx ended = %v, want %q…", err, prefix)
	}
}

// An IdempotencyKey outside its grammar reads as one: it names the key,
// the offending character (a rune, never a byte of one) and the rule,
// and it is ErrBadInput, not journal.ErrBadID.
func TestIdempotencyKeyRefusal(t *testing.T) {
	ctx := context.Background()
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(), core.Name("test-agent")))
	rule := "an idempotency key is 1 to 128 bytes of A-Z a-z 0-9 . _ : -, starting with a letter or a digit"
	pre := `thread: send of "` + s.Key().ID + `": bad input: `
	for key, want := range map[string]string{
		"a b":                    `idempotency key "a b": ' ' at byte 1: ` + rule,
		"é":                      `idempotency key "é": 'é' at byte 0: ` + rule,
		"_a":                     `idempotency key "_a": '_' at byte 0: ` + rule,
		"":                       `empty idempotency key: ` + rule,
		strings.Repeat("k", 129): `idempotency key of 129 bytes: ` + rule,
	} {
		_, err := s.Send(ctx, core.User("hi"), thread.IdempotencyKey(key))
		if err == nil || err.Error() != pre+want {
			t.Errorf("key %q: %v\nwant %s", key, err, pre+want)
		}
		if !errors.Is(err, thread.ErrBadInput) || errors.Is(err, journal.ErrBadID) {
			t.Errorf("key %q: %v is not ErrBadInput alone", key, err)
		}
	}
	if err := journal.ValidSessionID("é"); err == nil || !strings.Contains(err.Error(), `starts with 'é'`) {
		t.Errorf("a session id starting with é: %v, want the rune named", err)
	}
}

// What a user reads of the errors whose engine or journal text differs
// from the sentinel's: the sentinel's words, the key not repeated.
func TestErrorsReadTheirSentinel(t *testing.T) {
	ctx := context.Background()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
		return thread.SkipCompaction(), nil
	}}))
	talk(t, s, "q1", "q2", "q3")
	want := `thread: compact of "` + s.Key().ID + `": compaction skipped by CompactionConfig.Before`
	if err := workerCompact(ctx, s); err == nil || err.Error() != want || !errors.Is(err, thread.ErrCompactionSkipped) {
		t.Errorf("Compact skipped by the Before hook = %v, want %q", err, want)
	}
	want = `thread: set info of "` + s.Key().ID + `": bad input: SetInfo names no title and no metadata: Title("") counts as not given`
	if err := s.SetInfo(ctx, thread.Title("")); err == nil || err.Error() != want {
		t.Errorf("SetInfo(Title(\"\")) = %v, want %q", err, want)
	}
}
