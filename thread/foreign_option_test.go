package thread_test

import (
	"context"
	"errors"
	"iter"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// Options another package defines by embedding a thread option
// interface: their methods have no body to run.
type (
	foreignSend     struct{ thread.SendOption }
	foreignCommand  struct{ thread.CommandOption }
	foreignBranch   struct{ thread.BranchOption }
	foreignInfo     struct{ thread.InfoOption }
	foreignFork     struct{ thread.ForkOption }
	foreignCompact  struct{ thread.CompactOption }
	foreignPreview  struct{ thread.PreviewOption }
	foreignStart    struct{ thread.StartOption }
	foreignDecide   struct{ thread.DecideOption }
	foreignRead     struct{ thread.ReadOption }
	foreignStorage  struct{ thread.StorageOption }
	foreignWorker   struct{ thread.WorkerOption }
	foreignWake     struct{ thread.WakeOption }
	foreignDefine   struct{ thread.DefineOption }
	foreignSubagent struct{ thread.SubagentOption }
)

// firstErr is the first error seq yields, nil when none.
func firstErr[T any](seq iter.Seq2[T, error]) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// Every option family is sealed: a verb given an option value thread
// does not define refuses it with ErrBadInput, naming the option, and
// writes nothing, never panicking.
func TestAForeignOptionIsRefused(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newParkedRig(t, open, "own")
		ctx, s := r.ctx, r.front.Session(r.key)
		approvals, err := s.ToolApprovals(ctx)
		if err != nil || len(approvals) != 1 {
			t.Fatalf("approvals = %v, %v", approvals, err)
		}
		rec := recordID(t, s, thread.KindTurn, thread.PhaseStart, 1)
		agent := core.New(wefttest.Script(wefttest.Say("ok")), core.Name("other"))
		calls := map[string]func() error{
			"Send":              func() error { _, err := s.Send(ctx, core.User("x"), foreignSend{}); return err },
			"Label":             func() error { return s.Label(ctx, rec, "x", foreignCommand{}) },
			"Steer":             func() error { return r.parked.Steer(ctx, core.User("x"), foreignCommand{}) },
			"Cancel":            func() error { return r.parked.Cancel(ctx, foreignCommand{}) },
			"Grant":             func() error { _, err := s.Grant(ctx, thread.Grant{Tool: "run"}, foreignCommand{}); return err },
			"Revoke":            func() error { return s.Revoke(ctx, "g1", foreignCommand{}) },
			"Delegate":          func() error { _, err := s.Delegate(ctx, r.def, "x", foreignCommand{}); return err },
			"Branch":            func() error { return s.Branch(ctx, rec, foreignBranch{}) },
			"SetInfo":           func() error { return s.SetInfo(ctx, foreignInfo{}) },
			"Fork":              func() error { _, err := s.Fork(ctx, rec, foreignFork{}); return err },
			"Compact":           func() error { _, err := r.worker.Compact(ctx, r.key, foreignCompact{}); return err },
			"PreviewCompaction": func() error { _, err := r.worker.PreviewCompaction(ctx, r.key, foreignPreview{}); return err },
			"Start": func() error {
				_, err := r.front.Session(thread.SessionKey{ID: "new"}).Start(ctx, r.def, foreignStart{})
				return err
			},
			"Approve": func() error { return approvalHandle(s, approvals[0].ID).Approve(ctx, foreignDecide{}) },
			"Entries": func() error { return firstErr(s.Entries(ctx, foreignRead{})) },
			"Watch": func() error {
				wctx, cancel := context.WithCancel(ctx)
				defer cancel()
				for _, err := range s.Watch(wctx, foreignRead{}) {
					return err
				}
				return nil
			},
			"Events": func() error {
				for _, err := range r.parked.Events(ctx, foreignRead{}) {
					if err != nil {
						return err
					}
					return nil // the first event: the option was taken
				}
				return nil
			},
			"SQLite": func() error {
				_, err := thread.SQLite(filepath.Join(t.TempDir(), "x.db"), thread.InsecureDerivedKeys(), foreignStorage{})
				return err
			},
			"Run":    func() error { return r.worker.Run(ctx, foreignWorker{}) },
			"Wake":   func() error { _, err := r.worker.Wake(ctx, r.key, foreignWake{}); return err },
			"Define": func() error { _, err := thread.Define("x", agent, foreignDefine{}); return err },
			"Subagent": func() error {
				_, err := thread.Define("x", agent, thread.Subagent("h", "A subagent.", r.def, foreignSubagent{}))
				return err
			},
		}
		before := r.offered()
		for name, call := range calls {
			var err error
			func() {
				defer func() {
					if p := recover(); p != nil {
						t.Errorf("%s panicked: %v", name, p)
					}
				}()
				err = call()
			}()
			if !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), "is not one of thread's") {
				t.Errorf("%s with a foreign option = %v, want ErrBadInput naming the option", name, err)
			}
		}
		if got := r.offered(); got != before {
			t.Fatalf("the refused calls offered %d rows", got-before)
		}
		func() {
			defer func() {
				p := recover()
				if err, _ := p.(error); !errors.Is(err, thread.ErrBadInput) {
					t.Errorf("Memory with a foreign option panicked with %v, want an error matching ErrBadInput", p)
				}
			}()
			thread.Memory(foreignStorage{})
		}()
	})
}
