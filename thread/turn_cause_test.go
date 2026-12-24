package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// causeErrs are the named errors a failed turn is matched with, each by
// the code its end record holds.
var causeErrs = []struct {
	code string
	err  error
}{
	{"context_overflow", core.ErrContextOverflow},
	{"stream_idle", core.ErrStreamIdle},
	{"unsupported", core.ErrUnsupported},
	{"model_contract", core.ErrModelContract},
	{"run_panicked", core.ErrRunPanicked},
	{"model_requests_denied", core.ErrModelRequestsDenied},
	{"retry_after_too_long", mw.ErrRetryAfterTooLong},
}

// checkCause fails the test unless err is a failed turn's error that
// matches the named errors of codes and no other.
func checkCause(t *testing.T, err error, codes ...string) {
	t.Helper()
	var re *core.RunError
	if !errors.As(err, &re) {
		t.Errorf("err = %v, want a *core.RunError", err)
	}
	for _, c := range causeErrs {
		if got, want := errors.Is(err, c.err), slices.Contains(codes, c.code); got != want {
			t.Errorf("errors.Is(%v, %s) = %v, want %v", err, c.code, got, want)
		}
	}
}

// A failed turn's error matches the named errors a plain run of the same
// agent matches, as every process reads it: the turn's end holds their
// codes, beside the text, and holds none for any other failure.
func TestTurnErrorMatchesAsARun(t *testing.T) {
	type row struct {
		name  string
		agent func() *core.Agent
		codes []string
	}
	failing := func(err error) func() *core.Agent {
		return func() *core.Agent { return core.New(wefttest.Script(wefttest.Fail(err)), core.Name("test-agent")) }
	}
	rows := []row{
		{"another error", failing(errors.New("provider: 500: try later")), nil},
		{"a context's error", failing(fmt.Errorf("provider: %w", context.DeadlineExceeded)), nil},
		{"two", failing(fmt.Errorf("provider: %w: %w", mw.ErrRetryAfterTooLong, core.ErrStreamIdle)), []string{"stream_idle", "retry_after_too_long"}},
		{"a StopWhen panic", func() *core.Agent {
			return core.New(wefttest.Script(lookups(0, 2)...), lookupTool(), core.Name("test-agent"),
				core.StopWhen(core.StopFunc(func([]core.StepRecord) bool { panic("boom") })))
		}, []string{"run_panicked"}},
	}
	for _, c := range causeErrs {
		rows = append(rows, row{c.code, failing(fmt.Errorf("provider: %w", c.err)), []string{c.code}})
	}
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		for _, r := range rows {
			t.Run(r.name, func(t *testing.T) {
				ctx := t.Context()
				_, bare := r.agent().Generate(ctx, core.Prompt("x"))
				checkCause(t, bare, r.codes...)

				st := open()
				s := mustCreate(t, ctx, st, r.agent())
				tu, err := s.Send(ctx, core.User("x"))
				if err != nil {
					t.Fatal(err)
				}
				_, live := wait(t, tu)
				checkCause(t, live, r.codes...)

				ends := turnHeads[json.RawMessage](t, s, journal.PhaseEnd)
				want := fmt.Sprintf(`{"reason":"model_error","turn_id":%q}`, tu.ID())
				if r.codes != nil {
					want = fmt.Sprintf(`{"causes":["%s"],"reason":"model_error","turn_id":%q}`, strings.Join(r.codes, `","`), tu.ID())
				}
				if len(ends) != 1 || string(ends[0]) != want {
					t.Errorf("end heads %s, want %s", ends, want)
				}
				mustClose(t, ctx, s)
				if err := st.Close(); err != nil {
					t.Fatal(err)
				}

				_, again := wait(t, open().Session(s.Key()).Turn(tu.ID()))
				checkCause(t, again, r.codes...)
				if again.Error() != live.Error() {
					t.Errorf("after a restart the error reads %q, want %q", again, live)
				}
			})
		}
	})
}

// A delegated child's failed turn and a fork's copy of a failed turn
// match as the turn itself does.
func TestChildAndForkTurnErrorsMatch(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newDelegateRig(t, open(t, time.Now), wefttest.Fail(fmt.Errorf("provider: %w", core.ErrStreamIdle)))
		tu, err := r.s.Delegate(r.ctx, r.kid, "survey", thread.IdempotencyKey("job"))
		if err != nil {
			t.Fatal(err)
		}
		_, err = wait(t, tu)
		checkCause(t, err, "stream_idle")

		kid := r.st.Session(thread.SessionKey{ID: childrenOf(t, r.ctx, r.s)[0]})
		f, err := kid.Fork(r.ctx, mustLeaf(t, kid))
		if err != nil {
			t.Fatal(err)
		}
		_, err = wait(t, f.Turn(tu.ID()))
		checkCause(t, err, "stream_idle")
	})
}

// turn-causes.jsonl was written by this build (after 0.27.0): four turns
// of one session, each failed. Its end heads hold "causes" for the first
// three, none for the last, as every end before had none.
func TestTurnCausesStoredForm(t *testing.T) {
	_, s := importEra(t, "turn-causes.jsonl")
	heads := turnHeads[journal.TurnEndHead](t, s, journal.PhaseEnd)
	want := []struct {
		text  string
		codes []string
	}{
		{"provider: weft: model stream idle timeout", []string{"stream_idle"}},
		{"provider: weft: request uses a feature the model does not support: weft: model stream idle timeout", []string{"stream_idle", "unsupported"}},
		{"the stop condition panicked: boom", []string{"run_panicked"}},
		{"provider: 500: try later", nil},
	}
	if len(heads) != len(want) {
		t.Fatalf("%d turn ends, want %d", len(heads), len(want))
	}
	for i, w := range want {
		if !slices.Equal(heads[i].Causes, w.codes) {
			t.Errorf("turn %d causes %q, want %q", i+1, heads[i].Causes, w.codes)
		}
		_, err := wait(t, s.Turn(heads[i].TurnID))
		checkCause(t, err, w.codes...)
		if !strings.HasSuffix(err.Error(), ": "+w.text) {
			t.Errorf("turn %d reads %q, want it to end %q", i+1, err, w.text)
		}
	}
}
