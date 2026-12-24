package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	weft "github.com/weftbase/weft"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// errRow is one public error of thread: its value, what to do about it
// (one of doClasses: §13's Class column), the classes it
// matches besides itself (by their names in errClasses), the journal or
// engine errors it stands for (matched both ways), its text, and a real
// call that returns it. A row whose call needs what no table row can
// build in a few lines (a crash, a stalled store, a reader holding
// SQLite's log, records of an older build) names the test that makes
// that call instead (elsewhere).
type errRow struct {
	name      string
	do        string
	err       error
	classes   []string
	origins   []error
	text      string
	call      func(t *testing.T) error
	elsewhere string
}

// errClasses are the errors a public error may match as its class.
var errClasses = map[string]error{
	"ErrNotServable":          thread.ErrNotServable,
	"ErrBadInput":             thread.ErrBadInput,
	"ErrApprovalClosed":       thread.ErrApprovalClosed,
	"ErrBadSignature":         thread.ErrBadSignature,
	"ErrTooEarly":             thread.ErrTooEarly,
	"weft.ErrInvalidDecision": core.ErrInvalidDecision,
}

// errorRows is the errors table of the package: every exported error
// value and error type, one row each. docs/thread-operations.md §13
// lists the same names with the same classes.
func errorRows() []errRow {
	ctx := context.Background()
	say := func() *core.Agent { return core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent")) }
	return []errRow{
		{name: "ErrNotFound", do: "not found", err: thread.ErrNotFound, origins: []error{journal.ErrNotFound}, text: "thread: session not found",
			call: func(t *testing.T) error {
				_, err := thread.Memory().Session(thread.SessionKey{ID: "s_never"}).Messages(ctx)
				return err
			}},
		{name: "ErrExists", do: "conflict", err: thread.ErrExists, origins: []error{journal.ErrExists}, text: "thread: session exists",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				var b bytes.Buffer
				if err := s.Export(ctx, &b); err != nil {
					t.Fatal(err)
				}
				_, err := st.Import(ctx, &b)
				return err
			}},
		{name: "ErrConflict", do: "conflict", err: thread.ErrConflict, origins: []error{journal.ErrConflict}, text: "thread: write conflict",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				if _, err := s.Send(ctx, core.User("first"), thread.IdempotencyKey("k1")); err != nil {
					t.Fatal(err)
				}
				_, err := s.Send(ctx, core.User("second"), thread.IdempotencyKey("k1"))
				return err
			}},
		{name: "ErrFormat", do: "not servable", err: thread.ErrFormat, classes: []string{"ErrNotServable"}, origins: []error{journal.ErrFormat}, text: "thread: unsupported format",
			call: func(t *testing.T) error {
				_, err := over(t, formatStore{thread.JournalOf(thread.Memory())}).Session(thread.SessionKey{ID: "s_old"}).Messages(ctx)
				return err
			}},
		{name: "FormatError", do: "not servable", err: &thread.FormatError{Got: 7}, origins: []error{journal.ErrFormat},
			text: (&journal.FormatError{Got: 7}).Error(),
			call: func(t *testing.T) error {
				_, err := over(t, formatStore{thread.JournalOf(thread.Memory())}).Session(thread.SessionKey{ID: "s_old"}).Messages(ctx)
				return err
			}},
		{name: "ErrSessionTooNew", do: "not servable", err: thread.ErrSessionTooNew, classes: []string{"ErrNotServable"}, origins: []error{journal.ErrSessionTooNew, engine.ErrUnsupported},
			text: "thread: session too new for reader",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				appendRaw(t, st, s.Key().ID, 0, journal.Record{Kind: "future", Flags: journal.FlagCritical})
				_, err := s.Messages(ctx)
				return err
			}},
		{name: "ErrErased", do: "gone", err: thread.ErrErased, origins: []error{journal.ErrErased}, text: "thread: session erased",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				if err := s.Erase(ctx, "op"); err != nil {
					t.Fatal(err)
				}
				_, err := s.Messages(ctx)
				return err
			}},
		{name: "ErrCap", do: "fix the call", err: thread.ErrCap, origins: []error{journal.ErrCap}, text: "thread: over a journal cap",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				_, err := s.Send(ctx, core.User(strings.Repeat("x", 3<<20)))
				return err
			}},
		{name: "CapError", do: "fix the call", err: &thread.CapError{Cap: journal.CapInlineBytes, Limit: journal.MaxInlineBytes, Got: journal.MaxInlineBytes + 1}, origins: []error{journal.ErrCap},
			text: (&journal.CapError{Cap: journal.CapInlineBytes, Limit: journal.MaxInlineBytes, Got: journal.MaxInlineBytes + 1}).Error(),
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				_, err := s.Send(ctx, core.User(strings.Repeat("x", 3<<20)))
				return err
			}},
		{name: "ErrClosed", do: "fix the setup", err: thread.ErrClosed, origins: []error{engine.ErrClosed}, text: "thread: closed",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				if err := st.Close(); err != nil {
					t.Fatal(err)
				}
				_, err := s.Messages(ctx)
				return err
			}},
		{name: "ErrBusy", do: "retry", err: thread.ErrBusy, origins: []error{engine.ErrBusy}, text: "thread: session is busy",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				if _, err := s.Send(ctx, core.User("one")); err != nil {
					t.Fatal(err)
				}
				_, err := s.Send(ctx, core.User("two"), thread.BusyReject)
				return err
			}},
		{name: "ErrDamaged", do: "not servable", err: thread.ErrDamaged, classes: []string{"ErrNotServable"}, origins: []error{engine.ErrDamaged, journal.ErrCorrupt},
			text: "thread: damaged journal",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				appendRaw(t, st, s.Key().ID, 0, journal.Record{Kind: journal.KindTurn, Phase: journal.PhaseEnd, Head: []byte(`{}`)})
				_, err := s.Messages(ctx)
				return err
			}},
		{name: "ErrLeaseLost", do: "retry", err: thread.ErrLeaseLost, text: "thread: lease lost",
			elsewhere: "TestLostLeaseStartsNoSideEffect"},
		{name: "ErrWakeBudgetTooSmall", do: "not servable", err: thread.ErrWakeBudgetTooSmall, classes: []string{"ErrNotServable"}, origins: []error{engine.ErrPushConfig},
			text: "thread: the wake budget cannot fit a step",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				_, err := mustWorker(t, st, mustDefine(t, say(), thread.ModelTimeout(2*time.Second))).Wake(ctx, s.Key(), thread.WakeBudget(time.Second))
				return err
			}},
		{name: "ErrBadInput", do: "fix the call", err: thread.ErrBadInput, text: "thread: bad input",
			call: func(t *testing.T) error { return thread.Memory().ToolApproval("nope").Approve(ctx) }},
		{name: "ErrReservedKey", do: "fix the call", err: thread.ErrReservedKey, classes: []string{"ErrBadInput"}, origins: []error{engine.ErrReservedKey}, text: "thread: reserved key",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				return s.SetInfo(ctx, thread.Metadata(map[string]string{"weft.x": "y"}))
			}},
		{name: "ErrNoEntry", do: "not found", err: thread.ErrNoEntry, origins: []error{engine.ErrNoRecord}, text: "thread: no such entry",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				return s.Pin(ctx, "r_nowhere")
			}},
		{name: "ErrNotPinnable", do: "fix the call", err: thread.ErrNotPinnable, origins: []error{engine.ErrNotPinnable}, text: "thread: record carries no message",
			call: func(t *testing.T) error {
				s := mustCreate(t, ctx, thread.Memory(), say())
				talk(t, s, "hi")
				return s.Pin(ctx, recordID(t, s, "turn", "end", 1))
			}},
		{name: "ErrSignatureRequired", do: "fix the call", err: thread.ErrSignatureRequired, origins: []error{engine.ErrSignatureRequired}, text: "thread: a signed decision is required",
			call: func(t *testing.T) error {
				st := thread.Memory(thread.ApproverKeys(testRing(t)))
				_, a := parkedSession(t, st, thread.RequireSignedDecisions())
				return st.ToolApproval(a.ID).Approve(ctx)
			}},
		{name: "ErrAlwaysUnderQuorum", do: "fix the call", err: thread.ErrAlwaysUnderQuorum, origins: []error{engine.ErrAlwaysUnderQuorum}, text: "thread: approve always on a quorum wait",
			call: func(t *testing.T) error {
				st := thread.Memory(thread.ApproverKeys(testRing(t)))
				agent, _ := quorumAgent(2, wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"7"}`}), wefttest.Say("done"))
				s := mustCreate(t, ctx, st, agent)
				turn, err := s.Send(ctx, core.User("refund it"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wait(t, turn); err != nil {
					t.Fatal(err)
				}
				sd, err := testKey.SignApproveAlways(mustPending(t, s)[0])
				if err != nil {
					t.Fatal(err)
				}
				return st.ToolApproval(sd.ApprovalID).Submit(ctx, sd)
			}},
		{name: "ErrAlwaysNotAllowed", do: "fix the call", err: thread.ErrAlwaysNotAllowed, origins: []error{engine.ErrAlwaysNotAllowed}, text: "thread: the tool does not allow approve always",
			call: func(t *testing.T) error {
				st := thread.Memory()
				_, a := parkedSession(t, st)
				return st.ToolApproval(a.ID).ApproveAlways(ctx)
			}},
		{name: "ErrGrantPredicate", do: "fix the call", err: thread.ErrGrantPredicate, classes: []string{"ErrBadInput"}, origins: []error{engine.ErrGrantPredicate},
			text: "thread: grant predicate never matches",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				_, err := s.Grant(ctx, thread.Grant{Tool: "refund", Args: []thread.Arg{thread.ArgPrefix("/order", "")}}, thread.IdempotencyKey("g1"))
				return err
			}},
		{name: "ErrPrompt", do: "turn outcome", err: thread.ErrPrompt, origins: []error{engine.ErrPrompt}, text: "thread: the run's instructions could not be made",
			call: func(t *testing.T) error {
				def, _ := promptDef(t, supportV1)
				st := thread.Memory(thread.ExternalWorkers()) // no Worker serves it here, so the Send is taken
				s := startAt(t, st, "s1", def)
				turn := mustSend(t, s, "hi")
				wakeBy(t, mustWorker(t, st, def), s)
				_, err := restOf(t, turn)
				return err
			}},
		{name: "ErrRestartLimit", do: "turn outcome", err: thread.ErrRestartLimit, origins: []error{engine.ErrRestartLimit}, text: "thread: restart limit reached",
			elsewhere: "TestRestartLimitEndsACrashLoop"},
		{name: "ErrSubagentDepth", do: "fix the call", err: thread.ErrSubagentDepth, origins: []error{engine.ErrChildDepth},
			text: "thread: a child session cannot start a child session (depth 1)",
			call: func(t *testing.T) error {
				leaf := mustDefineAs(t, "leaf", say())
				mid := mustDefineAs(t, "mid", say(), thread.Subagent("leaf", "a leaf", leaf, thread.ToolPolicy(core.NoApproval())))
				_, err := thread.Define("top", say(), thread.Subagent("mid", "a mid", mid, thread.ToolPolicy(core.NoApproval())))
				return err
			}},
		{name: "ErrNothingToCompact", do: "no-op", err: thread.ErrNothingToCompact, origins: []error{engine.ErrNothingToCompact}, text: "thread: nothing to compact",
			call: func(t *testing.T) error {
				s := mustCreate(t, ctx, thread.Memory(), say(), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
				return workerCompact(ctx, s)
			}},
		{name: "ErrCompactionSkipped", do: "no-op", err: thread.ErrCompactionSkipped, origins: []error{engine.ErrCompactCanceled},
			text: "thread: compaction skipped by CompactionConfig.Before",
			call: func(t *testing.T) error {
				s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}, Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
					return thread.SkipCompaction(), nil
				}}))
				talk(t, s, "q1", "q2", "q3")
				return workerCompact(ctx, s)
			}},
		{name: "ErrSummaryTruncated", do: "fix the setup", err: thread.ErrSummaryTruncated, origins: []error{engine.ErrSummaryTruncated}, text: "thread: summary truncated at the output cap",
			call: func(t *testing.T) error {
				summarizer := wefttest.Script(wefttest.Truncated("cut o"), wefttest.Truncated("cut o"), wefttest.Truncated("cut o"))
				s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, SummaryModel: summarizer}))
				talk(t, s, "q1", "q2", "q3")
				return workerCompact(ctx, s)
			}},
		{name: "ErrInvalidCompaction", do: "conflict", err: thread.ErrInvalidCompaction, origins: []error{engine.ErrInvalidCompaction}, text: "thread: invalid compaction",
			call: func(t *testing.T) error {
				s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(says(3)...), core.Name("test-agent")), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
				talk(t, s, "q1", "q2", "q3")
				return s.ApplyCompaction(ctx, thread.CompactionPlan{Leaf: mustLeaf(t, s), Reason: thread.ReasonManual, Summary: "x", FirstKept: "r_nowhere"})
			}},
		{name: "ErrCompactConfig", do: "fix the call", err: thread.ErrCompactConfig, classes: []string{"ErrBadInput"}, origins: []error{engine.ErrCompactConfig},
			text: "thread: invalid compaction configuration",
			call: func(t *testing.T) error {
				_, err := thread.Define("a", say(), thread.Compaction(thread.CompactionConfig{Window: 1000, Reserve: 5000}))
				return err
			}},
		{name: "ErrKeyMismatch", do: "not servable", err: thread.ErrKeyMismatch, classes: []string{"ErrNotServable"}, text: "thread: key material does not match",
			call: func(t *testing.T) error {
				_, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"))
				return err
			}},
		{name: "ErrKeyNotDestroyed", do: "fix the setup", err: thread.ErrKeyNotDestroyed, text: "thread: the session's secret was not destroyed",
			call: func(t *testing.T) error {
				st, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.InsecureDerivedKeys())
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = st.Close() })
				s := mustCreateManual(t, ctx, st, say())
				return s.Erase(ctx, "op")
			}},
		{name: "ErrErasureIncomplete", do: "retry", err: thread.ErrErasureIncomplete, origins: []error{sqlitestore.ErrErasureIncomplete}, text: "thread: erasure incomplete: removed data may still be in the write-ahead log",
			elsewhere: "TestEraseUnderAReaderReportsWhatIsLeft"},
		{name: "ErrStillRunning", do: "retry", err: thread.ErrStillRunning, text: "thread: canceled work of the session has not stopped",
			elsewhere: "TestRemovalReportsWorkThatDoesNotStop"},
		{name: "ErrUnknownDefinition", do: "not servable", err: thread.ErrUnknownDefinition, classes: []string{"ErrNotServable"}, text: "thread: the session's definition is not served here",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				_, err := mustWorker(t, st, mustDefineAs(t, "billing", say())).Wake(ctx, s.Key())
				return err
			}},
		{name: "ErrDefinitionMismatch", do: "conflict", err: thread.ErrDefinitionMismatch, text: "thread: the session runs another definition",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				_, err := s.Start(ctx, mustDefineAs(t, "billing", say()))
				return err
			}},
		{name: "ErrNoKeyring", do: "not servable", err: thread.ErrNoKeyring, classes: []string{"ErrNotServable"},
			text: "thread: signed decisions are required and the Storage has no approver keys",
			call: func(t *testing.T) error {
				js := newMemJournal()
				signed := over(t, js, thread.ApproverKeys(testRing(t)))
				s := mustCreateManual(t, ctx, signed, say(), thread.RequireSignedDecisions())
				_, err := mustWorker(t, over(t, js), mustDefine(t, say())).Wake(ctx, s.Key())
				return err
			}},
		{name: "ErrNoWorker", do: "fix the setup", err: thread.ErrNoWorker,
			text: "thread: no Worker runs the sessions of this Storage: build a Worker on this Storage or pass ExternalWorkers()",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := st.Session(thread.SessionKey{ID: "s_front"})
				if _, err := s.Start(ctx, mustDefine(t, say())); err != nil {
					t.Fatal(err)
				}
				_, err := s.Send(ctx, core.User("hi"))
				return err
			}},
		{name: "ErrNotServable", do: "not servable", err: thread.ErrNotServable, text: "thread: the session is not servable by this worker",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, say())
				_, err := mustWorker(t, st, mustDefineAs(t, "billing", say())).Wake(ctx, s.Key())
				return err
			}},
		{name: "ErrUnsupportedAgent", do: "fix the call", err: thread.ErrUnsupportedAgent, text: "thread: the agent uses a feature a session cannot run",
			call: func(t *testing.T) error {
				_, err := thread.Define("a", core.New(wefttest.Script(), core.PrepareStep(func(_ context.Context, _ int, r core.ModelRequest) (core.ModelRequest, error) { return r, nil })))
				return err
			}},
		{name: "ErrTurnEnded", do: "conflict", err: thread.ErrTurnEnded, text: "thread: the turn has ended",
			call: func(t *testing.T) error {
				s := mustCreate(t, ctx, thread.Memory(), say())
				turn, err := s.Send(ctx, core.User("hi"))
				if err != nil {
					t.Fatal(err)
				}
				if _, err := wait(t, turn); err != nil {
					t.Fatal(err)
				}
				return turn.Steer(ctx, core.User("more"))
			}},
		{name: "ErrApprovalClosed", do: "conflict", err: thread.ErrApprovalClosed, text: "thread: the approval is closed",
			call: func(t *testing.T) error {
				st := thread.Memory()
				_, a := parkedSession(t, st)
				if err := st.ToolApproval(a.ID).Approve(ctx, thread.WaitApplied()); err != nil {
					t.Fatal(err)
				}
				return st.ToolApproval(a.ID).Deny(ctx, "no")
			}},
		{name: "ErrApprovalExpired", do: "conflict", err: thread.ErrApprovalExpired, classes: []string{"ErrApprovalClosed"}, text: "thread: the approval expired",
			call: func(t *testing.T) error {
				clock := newFakeClock()
				st := thread.Memory(thread.WithClock(clock))
				agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
				s := mustCreateManual(t, ctx, st, agent, thread.ApprovalExpiry(time.Hour))
				if _, err := s.Send(ctx, core.User("refund it")); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, s)
				a := mustPending(t, s)[0]
				clock.Advance(2 * time.Hour)
				wakeOK(t, s)
				return st.ToolApproval(a.ID).Approve(ctx)
			}},
		{name: "ErrNotApplied", do: "conflict", err: thread.ErrNotApplied, text: "thread: the answer was not applied",
			elsewhere: "TestGrantStoreEraRecordsStillRead"},
		{name: "ErrUnknownCallClosed", do: "conflict", err: thread.ErrUnknownCallClosed, text: "thread: the unknown call is closed",
			call: func(t *testing.T) error {
				r := newUnknownRig(t, memWorld(t))
				if err := r.handle().Done(ctx, "I saw it", lea); err != nil {
					t.Fatal(err)
				}
				return r.handle().Done(ctx, "I saw it", tom)
			}},
		{name: "ErrNotUnknown", do: "conflict", err: thread.ErrNotUnknown, text: "thread: the call's outcome is not unknown",
			elsewhere: "TestUnknownCallRefusals"},
		{name: "ErrTooEarly", do: "retry", err: thread.ErrTooEarly, text: "thread: too early to say not done",
			call: func(t *testing.T) error {
				return newUnknownRig(t, memWorld(t)).handle().NotDone(ctx, "nothing there", lea)
			}},
		{name: "TooEarlyError", do: "retry", err: &thread.TooEarlyError{NotBefore: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}, classes: []string{"ErrTooEarly"},
			text:      "thread: too early to say not done: not before 2026-01-02T03:04:05.000Z",
			elsewhere: "TestNotDoneNotBefore"},
		{name: "ErrTookEffect", do: "fix the call", err: thread.ErrTookEffect, text: "thread: an earlier attempt of the call took effect",
			elsewhere: "TestNotDoneOfACallThatTookEffect"},
		{name: "ErrCopied", do: "fix the call", err: thread.ErrCopied, text: "thread: the call was copied from another session",
			elsewhere: "TestUnknownCallInAFork"},
		{name: "ErrNotRun", do: "turn outcome", err: thread.ErrNotRun, text: "thread: turn never ran",
			call: func(t *testing.T) error {
				// A cancel (not a drop) offered while the turn is queued
				// applies when the turn starts, before its first model
				// call: the turn started and never ran. (Turn.Cancel offers
				// a drop for a turn it reads queued; a cancel lands so when
				// the turn starts between its read and its offer.)
				st := thread.Memory()
				s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("late")), core.Name("test-agent")))
				turn, err := s.Send(ctx, core.User("go"))
				if err != nil {
					t.Fatal(err)
				}
				k := journal.SessionKey{Namespace: s.Key().Namespace, ID: s.Key().ID}
				if _, err := (engine.Inbox{Store: thread.JournalOf(st)}).Cancel(ctx, k, engine.Verified("thread"), "cancel:"+turn.ID(), turn.ID()); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, s)
				_, err = wait(t, turn)
				if !errors.Is(err, thread.ErrCanceled) {
					t.Errorf("a turn canceled before it ran: %v, want ErrCanceled too", err)
				}
				if err == nil || err.Error() != "thread: turn canceled: turn never ran" {
					t.Errorf("a turn canceled before it ran reads %v, want \"thread: turn canceled: turn never ran\"", err)
				}
				return err
			}},
		{name: "ErrDropped", do: "turn outcome", err: thread.ErrDropped, text: "thread: message dropped",
			call: func(t *testing.T) error {
				s := mustCreateManual(t, ctx, thread.Memory(), say())
				turn, err := s.Send(ctx, core.User("hi"))
				if err != nil {
					t.Fatal(err)
				}
				if err := turn.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, s)
				_, err = wait(t, turn)
				return err
			}},
		{name: "ErrCanceled", do: "turn outcome", err: thread.ErrCanceled, text: "thread: turn canceled",
			call: func(t *testing.T) error {
				st := thread.Memory()
				s, a := parkedSession(t, st)
				turn := s.Turn(a.Turn)
				if err := turn.Cancel(ctx); err != nil {
					t.Fatal(err)
				}
				_, err := wait(t, turn)
				return err
			}},
		{name: "ErrBadSignature", do: "fix the call", err: thread.ErrBadSignature, text: "thread: bad signature",
			call: func(t *testing.T) error {
				st := thread.Memory()
				_, a := parkedSession(t, st)
				return st.ToolApproval(a.ID).Submit(ctx, thread.SignedDecision{ApprovalID: a.ID})
			}},
		{name: "ErrUnknownKey", do: "fix the call", err: thread.ErrUnknownKey, classes: []string{"ErrBadSignature"}, text: "thread: unknown signing key",
			call: func(t *testing.T) error {
				st := thread.Memory(thread.ApproverKeys(testRing(t)))
				_, a := parkedSession(t, st)
				sd, err := (thread.ApproverKey{ID: "k9", Secret: []byte("another sixteen-byte secret")}).Sign(a, core.ApproveToolCall(a.Call.ID))
				if err != nil {
					t.Fatal(err)
				}
				return st.ToolApproval(a.ID).Submit(ctx, sd)
			}},
	}
}

// The core errors the thread verbs return as their own, with their
// classes there: a decision that is invalid is also ErrBadInput.
func coreErrorRows() []errRow {
	ctx := context.Background()
	return []errRow{
		{name: "weft.ErrInvalidDecision", do: "fix the call", err: core.ErrInvalidDecision, text: "weft: invalid decision",
			call: func(t *testing.T) error {
				st := thread.Memory()
				_, a := parkedSession(t, st)
				return st.ToolApproval(a.ID).Edit(ctx, json.RawMessage(`[1]`))
			}},
	}
}

// Every public error of thread is named, classed and matchable as its
// row says, and a real call returns it: errors.Is holds for the error,
// each of its classes and each journal or engine error it stands for,
// the call's error reads "thread:" once, and a row exists for every
// exported error value and error type of the package (and for nothing
// else).
func TestErrorsTable(t *testing.T) {
	rows := errorRows()
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.name] = true
	}
	for _, name := range exportedErrors(t, ".") {
		if !seen[name] {
			t.Errorf("thread.%s has no row in the errors table", name)
		}
		delete(seen, name)
	}
	for name := range seen {
		t.Errorf("the errors table has a row for %s, which thread does not export", name)
	}
	src := testSources(t)
	for _, r := range append(rows, coreErrorRows()...) {
		t.Run(r.name, func(t *testing.T) {
			if got := r.err.Error(); got != r.text {
				t.Errorf("reads %q, want %q", got, r.text)
			}
			for _, c := range r.classes {
				if !errors.Is(r.err, errClasses[c]) {
					t.Errorf("does not match its class %s", c)
				}
			}
			for name, c := range errClasses {
				if !slices.Contains(r.classes, name) && c != r.err && errors.Is(r.err, c) {
					t.Errorf("matches %s, which its row does not list", name)
				}
			}
			for _, o := range r.origins {
				if !errors.Is(r.err, o) {
					t.Errorf("does not match %q", o)
				}
				// A value matches the errors that wrap what it stands for;
				// an error type is matched by errors.As, not by its value.
				if !isType(r.err) && !errors.Is(fmt.Errorf("wake: %w", o), r.err) {
					t.Errorf("an error wrapping %q does not match it", o)
				}
			}
			if r.call == nil {
				if r.elsewhere == "" || !strings.Contains(src, "func "+r.elsewhere+"(t *testing.T)") {
					t.Fatalf("no call and no test %q that makes one", r.elsewhere)
				}
				return
			}
			err := r.call(t)
			t.Log(err)
			if !matches(err, r.err) {
				t.Fatalf("the call returned %v, want an error matching %s", err, r.name)
			}
			for _, c := range r.classes {
				if !errors.Is(err, errClasses[c]) {
					t.Errorf("the call's error does not match the class %s", c)
				}
			}
			if msg := err.Error(); strings.HasPrefix(msg, "thread: ") && strings.Count(msg, "thread: ") != 1 {
				t.Errorf("the call's error reads %q: \"thread:\" more than once", msg)
			}
		})
	}
}

// isType reports whether target stands for an error type.
func isType(target error) bool {
	switch target.(type) {
	case *thread.FormatError, *thread.CapError, *thread.TooEarlyError:
		return true
	}
	return false
}

// matches reports whether err is target's: errors.Is for a value,
// errors.As for an error type.
func matches(err, target error) bool {
	switch target.(type) {
	case *thread.FormatError:
		var fe *thread.FormatError
		return errors.As(err, &fe)
	case *thread.CapError:
		var ce *thread.CapError
		return errors.As(err, &ce)
	case *thread.TooEarlyError:
		var te *thread.TooEarlyError
		return errors.As(err, &te)
	}
	return errors.Is(err, target)
}

// The facade's errors are core's values: errors.Is holds across the two
// packages.
func TestFacadeErrorsAreCores(t *testing.T) {
	for _, p := range []struct{ facade, core error }{
		{weft.ErrInvalidDecision, core.ErrInvalidDecision},
		{weft.ErrUndecided, core.ErrUndecided},
		{weft.ErrQuorumNeedsSession, core.ErrQuorumNeedsSession},
	} {
		if p.facade != p.core {
			t.Errorf("weft's %q is not core's value", p.facade)
		}
	}
}

// doClasses are the values of §13's Class column: what a caller does
// about an error, one each.
var doClasses = []string{"retry", "fix the call", "fix the setup", "not found", "conflict", "gone", "not servable", "turn outcome", "no-op"}

// docRow is one row of §13: its Class and the errors it also matches.
type docRow struct {
	class string
	also  []string
}

// errorsDoc is docs/thread-operations.md §13 by error name.
func errorsDoc(t *testing.T) map[string]docRow {
	t.Helper()
	b, err := os.ReadFile(filepath.Join("..", "docs", "thread-operations.md"))
	if err != nil {
		t.Fatal(err)
	}
	doc := string(b)
	start := strings.Index(doc, "## 13. Errors")
	end := strings.Index(doc, "## 14.")
	if start < 0 || end < start {
		t.Fatal("docs/thread-operations.md has no §13 Errors")
	}
	name := regexp.MustCompile("`\\*?([A-Za-z.]+)`")
	out := map[string]docRow{}
	for line := range strings.SplitSeq(doc[start:end], "\n") {
		cells := strings.Split(line, "|")
		if len(cells) < 7 || !strings.HasPrefix(line, "| `") {
			continue
		}
		m := name.FindStringSubmatch(cells[1])
		if m == nil {
			continue
		}
		r := docRow{class: strings.TrimSpace(cells[2])}
		for _, c := range name.FindAllStringSubmatch(cells[3], -1) {
			r.also = append(r.also, c[1])
		}
		out[m[1]] = r
	}
	return out
}

// publicNames are the names §13 gives the journal and store errors a
// thread error stands for.
var publicNames = map[error]string{
	journal.ErrNotFound: "journal.ErrNotFound", journal.ErrExists: "journal.ErrExists", journal.ErrConflict: "journal.ErrConflict",
	journal.ErrFormat: "journal.ErrFormat", journal.ErrSessionTooNew: "journal.ErrSessionTooNew", journal.ErrErased: "journal.ErrErased",
	journal.ErrCap: "journal.ErrCap", journal.ErrCorrupt: "journal.ErrCorrupt",
}

// also is what row r says its error also matches, as §13 names it: its
// classes, then the journal errors it stands for.
func (r errRow) also() []string {
	out := slices.Clone(r.classes)
	for _, o := range r.origins {
		if n, ok := publicNames[o]; ok {
			out = append(out, n)
		}
	}
	return out
}

// docs/thread-operations.md §13 is the errors table: one row per public
// error, its Class, and what it also matches, the same as errorRows.
func TestErrorsTableIsDocumented(t *testing.T) {
	documented := errorsDoc(t)
	for _, r := range append(errorRows(), coreErrorRows()...) {
		d, ok := documented[r.name]
		if !ok {
			t.Errorf("§13 has no row for %s", r.name)
			continue
		}
		if d.class != r.do {
			t.Errorf("§13 says %s is %q, the table %q", r.name, d.class, r.do)
		}
		if !slices.Contains(doClasses, d.class) {
			t.Errorf("§13 gives %s the class %q, not one of %v", r.name, d.class, doClasses)
		}
		if !slices.Equal(d.also, r.also()) {
			t.Errorf("§13 says %s also matches %v, the package %v", r.name, d.also, r.also())
		}
		delete(documented, r.name)
	}
	for n := range documented {
		t.Errorf("§13 has a row for %s, which thread does not export", n)
	}
}

// Error handling can be written from §13's Class column alone: classify,
// which knows only that column (each class's errors, matched with
// errors.Is or errors.As), puts every row's error and every real call's
// error in exactly one class, the row's.
func TestErrorsClassify(t *testing.T) {
	documented := errorsDoc(t)
	rows := append(errorRows(), coreErrorRows()...)
	byName := map[string]error{}
	for _, r := range rows {
		byName[r.name] = r.err
	}
	members := map[string][]error{}
	for name, d := range documented {
		members[d.class] = append(members[d.class], byName[name])
	}
	classify := func(err error) []string {
		var in []string
		for _, c := range doClasses {
			if slices.ContainsFunc(members[c], func(m error) bool { return m != nil && matches(err, m) }) {
				in = append(in, c)
			}
		}
		return in
	}
	for _, r := range rows {
		if got := classify(r.err); !slices.Equal(got, []string{r.do}) {
			t.Errorf("%s classifies as %v, want [%s]", r.name, got, r.do)
		}
		if r.call == nil {
			continue
		}
		t.Run(r.name, func(t *testing.T) {
			if got := classify(r.call(t)); !slices.Equal(got, []string{r.do}) {
				t.Errorf("the call's error classifies as %v, want [%s]", got, r.do)
			}
		})
	}
	// An option out of range is the ErrBadInput row and no other: not a
	// write's ErrCap (ApprovalExpiry over the open-turn cap), not a
	// journal error.
	for _, d := range []time.Duration{-time.Second, time.Microsecond, journal.MaxOpenTurnAge + time.Hour} {
		t.Run(fmt.Sprintf("ApprovalExpiry(%v)", d), func(t *testing.T) {
			_, err := thread.Define("x", core.New(wefttest.Script()), thread.ApprovalExpiry(d))
			var in []string
			for _, r := range rows {
				if r.err != nil && !isType(r.err) && errors.Is(err, r.err) {
					in = append(in, r.name)
				}
			}
			if !slices.Equal(in, []string{"ErrBadInput"}) || !slices.Equal(classify(err), []string{"fix the call"}) {
				t.Errorf("%v matches %v (class %v), want only ErrBadInput (fix the call)", err, in, classify(err))
			}
		})
	}
}

// testSources is the package's test source, for the rows that name the
// test making their call.
func testSources(t *testing.T) string {
	t.Helper()
	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	var b strings.Builder
	for _, f := range files {
		src, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		b.Write(src)
	}
	return b.String()
}

// exportedErrors returns the exported package-level error names the
// non-test source of the package in dir declares: every var starting
// with "Err" and every type whose name ends in "Error".
func exportedErrors(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, e.Name()), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, s := range g.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					for _, n := range s.Names {
						if g.Tok == token.VAR && strings.HasPrefix(n.Name, "Err") {
							out = append(out, n.Name)
						}
					}
				case *ast.TypeSpec:
					if s.Name.IsExported() && strings.HasSuffix(s.Name.Name, "Error") {
						out = append(out, s.Name.Name)
					}
				}
			}
		}
	}
	return out
}

// lowerErrors are the exported error values of the packages below
// thread a caller meets beside thread's own: journal, its stores and
// core, by their qualified names.
var lowerErrors = map[string]error{
	"journal.ErrExists": journal.ErrExists, "journal.ErrNotFound": journal.ErrNotFound, "journal.ErrFenced": journal.ErrFenced,
	"journal.ErrStaleSeq": journal.ErrStaleSeq, "journal.ErrConflict": journal.ErrConflict, "journal.ErrEmptyBatch": journal.ErrEmptyBatch,
	"journal.ErrLeaseHeld": journal.ErrLeaseHeld, "journal.ErrSessionTooNew": journal.ErrSessionTooNew,
	"journal.ErrInboxNotEmpty": journal.ErrInboxNotEmpty, "journal.ErrBadOffer": journal.ErrBadOffer, "journal.ErrBadClaim": journal.ErrBadClaim,
	"journal.ErrCorrupt": journal.ErrCorrupt, "journal.ErrErased": journal.ErrErased, "journal.ErrFormat": journal.ErrFormat,
	"journal.ErrCap": journal.ErrCap, "journal.ErrBadRecord": journal.ErrBadRecord, "journal.ErrNoDeadline": journal.ErrNoDeadline,
	"journal.ErrNotCanonical": journal.ErrNotCanonical, "journal.ErrUntaggedHash": journal.ErrUntaggedHash,
	"journal.ErrUnknownHashTag": journal.ErrUnknownHashTag, "journal.ErrBadHash": journal.ErrBadHash, "journal.ErrNoSalt": journal.ErrNoSalt,
	"journal.ErrBadID":      journal.ErrBadID,
	"sqlitestore.ErrLayout": sqlitestore.ErrLayout, "sqlitestore.ErrErasureIncomplete": sqlitestore.ErrErasureIncomplete,
	"core.ErrUndecided": core.ErrUndecided, "core.ErrInvalidDecision": core.ErrInvalidDecision,
	"core.ErrQuorumNeedsSession": core.ErrQuorumNeedsSession, "core.ErrNoOutput": core.ErrNoOutput, "core.ErrMaxSteps": core.ErrMaxSteps,
	"core.ErrUsageLimit": core.ErrUsageLimit, "core.ErrModelRetriesExceeded": core.ErrModelRetriesExceeded,
	"core.ErrLoopDetected": core.ErrLoopDetected, "core.ErrNoSuchTool": core.ErrNoSuchTool, "core.ErrInvalidToolInput": core.ErrInvalidToolInput,
	"core.ErrRunConsumed": core.ErrRunConsumed, "core.ErrModelContract": core.ErrModelContract, "core.ErrUnsupported": core.ErrUnsupported,
	"core.ErrStreamIdle": core.ErrStreamIdle, "core.ErrModelRequestsDenied": core.ErrModelRequestsDenied,
	"core.ErrApprovalRequired": core.ErrApprovalRequired, "core.ErrNotDispatched": core.ErrNotDispatched,
	"core.ErrApprovalDenied": core.ErrApprovalDenied, "core.ErrDuplicateTool": core.ErrDuplicateTool, "core.ErrNilTool": core.ErrNilTool,
	"core.ErrNoApprovalChoice": core.ErrNoApprovalChoice,
	"core.ErrInvalidSteer":     core.ErrInvalidSteer, "core.ErrContextOverflow": core.ErrContextOverflow, "core.ErrRunPanicked": core.ErrRunPanicked,
	"core.ErrInvalidRunOption": core.ErrInvalidRunOption, "core.ErrUnsafeSubagent": core.ErrUnsafeSubagent,
	"core.ErrOutcomeUnknown": core.ErrOutcomeUnknown,
}

// The documented match relation is the whole of it: for every two
// distinct exported error values of thread, journal, its stores and
// core, errors.Is(a, b) holds exactly when a table says so: a thread
// row's classes and the journal errors it stands for (each way round);
// nothing else, so a lower layer's error never matches a thread error
// it does not stand for, and journal.ErrFenced, which a Worker
// acknowledges, matches no error that asks for a retry.
func TestErrorPairs(t *testing.T) {
	for _, dir := range []string{"../journal", "../journal/memstore", "../journal/sqlitestore", "../core"} {
		pkg := filepath.Base(dir)
		for _, n := range exportedErrors(t, dir) {
			if _, ok := lowerErrors[pkg+"."+n]; !ok && !strings.HasSuffix(n, "Error") && n != "Error" {
				t.Errorf("%s.%s is not in lowerErrors", pkg, n)
			}
		}
	}
	all := map[string]error{}
	want := map[[2]string]bool{}
	names := map[error]string{}
	for n, e := range lowerErrors {
		all[n], names[e] = e, n
	}
	for _, r := range errorRows() {
		if isType(r.err) {
			continue
		}
		all["thread."+r.name] = r.err
		if _, ok := names[r.err]; !ok {
			names[r.err] = "thread." + r.name
		}
	}
	for _, r := range errorRows() {
		if isType(r.err) {
			continue
		}
		for _, c := range r.classes {
			want[[2]string{"thread." + r.name, names[errClasses[c]]}] = true
		}
		for _, o := range r.origins {
			if n, ok := names[o]; ok {
				want[[2]string{"thread." + r.name, n}] = true
				want[[2]string{n, "thread." + r.name}] = true
			}
		}
	}
	for an, a := range all {
		for bn, b := range all {
			if a == b {
				continue
			}
			if got := errors.Is(a, b); got != want[[2]string{names[a], names[b]}] {
				t.Errorf("errors.Is(%s, %s) = %v, the tables say %v", an, bn, got, !got)
			}
		}
	}
}
