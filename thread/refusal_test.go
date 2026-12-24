package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// One judgment says why a person's answer was kept as evidence: the
// worker's (planDecision, on the approval.decision record as refused),
// WaitApplied's on the first call and on a retry, and
// ApprovalAudit's Refused agree, for every cause an answer offered
// through the Storage can meet at the worker; the worker notes it beside
// the evidence, in the same append. On memory and SQLite.
func TestOneJudgmentOfAnAnswerNotApplied(t *testing.T) {
	alice := thread.ApproverKey{ID: "alice", Secret: []byte("alice's sixteen-byte secret")}
	mallory := thread.ApproverKey{ID: "alice", Secret: []byte("not alice's sixteen bytes!!")}
	cases := []struct {
		name   string
		signed bool
		// answer offers the answer under test, with opts; before it, the
		// session's approval a is open and nothing else was offered.
		before func(t *testing.T, worker *thread.Storage, a thread.ToolApproval, clock interface{ Advance(time.Duration) })
		answer func(ctx context.Context, worker, forger *thread.Storage, a thread.ToolApproval, opts ...thread.DecideOption) error
		// waited is false where the answering Storage judges with keys
		// of its own (a forger's, which runs no worker): only the
		// worker's and the audit's judgments are compared.
		waited bool
		// lapse wakes the session after before: the wake records what
		// before offered (the approval's lapse, a counted approval)
		// before the answer is offered.
		lapse bool
		// quorum is the tool's approvals (0: one).
		quorum int
		want   error
		code   string
	}{
		{name: "another answer closed it first",
			before: func(t *testing.T, w *thread.Storage, a thread.ToolApproval, _ interface{ Advance(time.Duration) }) {
				if err := w.ToolApproval(a.ID).Approve(context.Background(), thread.Actor("alice")); err != nil {
					t.Fatal(err)
				}
			},
			answer: func(ctx context.Context, w, _ *thread.Storage, a thread.ToolApproval, opts ...thread.DecideOption) error {
				return w.ToolApproval(a.ID).Deny(ctx, "no", append(opts, thread.Actor("bob"))...)
			},
			waited: true, want: thread.ErrApprovalClosed, code: "closed"},
		{name: "the tool does not take the edit",
			answer: func(ctx context.Context, w, _ *thread.Storage, a thread.ToolApproval, opts ...thread.DecideOption) error {
				return w.ToolApproval(a.ID).Edit(ctx, []byte(`{"order_id":7}`), append(opts, thread.Actor("bob"))...)
			},
			waited: true, want: core.ErrInvalidDecision, code: "edit_args"},
		{name: "past its expiry",
			before: func(_ *testing.T, _ *thread.Storage, _ thread.ToolApproval, clock interface{ Advance(time.Duration) }) {
				clock.Advance(time.Minute + time.Millisecond)
			},
			answer: func(ctx context.Context, w, _ *thread.Storage, a thread.ToolApproval, opts ...thread.DecideOption) error {
				return w.ToolApproval(a.ID).Approve(ctx, append(opts, thread.Actor("bob"))...)
			},
			// The answer meets an approval whose lapse is recorded:
			// closed, ErrApprovalExpired.
			waited: true, lapse: true, want: thread.ErrApprovalExpired, code: "closed"},
		{name: "a signature that does not verify", signed: true,
			answer: func(ctx context.Context, _, f *thread.Storage, a thread.ToolApproval, opts ...thread.DecideOption) error {
				sd, err := mallory.Sign(a, core.ApproveToolCall("c1"))
				if err != nil {
					return err
				}
				return f.ToolApproval(a.ID).Submit(ctx, sd, opts...)
			},
			want: thread.ErrBadSignature, code: "bad_signature"},
		// A forged answer that fails the plan's judgment too (its key id
		// counted already): the signature is named first, by the note
		// and by a reader of records with none alike.
		{name: "a forged signature of an approver counted already", signed: true, quorum: 2, lapse: true,
			before: func(t *testing.T, w *thread.Storage, a thread.ToolApproval, _ interface{ Advance(time.Duration) }) {
				sd, err := alice.Sign(a, core.ApproveToolCall("c1"))
				if err != nil {
					t.Fatal(err)
				}
				if err := w.ToolApproval(a.ID).Submit(context.Background(), sd); err != nil {
					t.Fatal(err)
				}
			},
			answer: func(ctx context.Context, _, f *thread.Storage, a thread.ToolApproval, opts ...thread.DecideOption) error {
				sd, err := mallory.Sign(a, core.ApproveToolCall("c1"))
				if err != nil {
					return err
				}
				return f.ToolApproval(a.ID).Submit(ctx, sd, opts...)
			},
			want: thread.ErrBadSignature, code: "bad_signature"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				ctx := context.Background()
				clock := newFakeClock()
				js := open(t, clock.Now)
				worker := over(t, js, thread.ApproverKeys(mustRing(t, alice)), thread.WithClock(clock))
				forger := over(t, js, thread.ApproverKeys(mustRing(t, mallory)), thread.WithClock(clock), thread.ExternalWorkers())
				rp := newRecPipe(t)
				opts := []any{thread.ApprovalExpiry(time.Minute)}
				if c.signed {
					opts = append(opts, thread.RequireSignedDecisions())
				}
				tool := typedOrderTool(&argLog{})
				if c.quorum > 0 {
					tool = quorumRefundTool(&ranLog{}, c.quorum)
				}
				s := mustCreateManual(t, ctx, worker, rp.agent(wefttest.Script(
					wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1", Args: `{"order_id":"7"}`}), wefttest.Say("done"),
				), tool), opts...)
				if _, err := s.Send(ctx, core.User("refund order 7")); err != nil {
					t.Fatal(err)
				}
				wakeOK(t, s)
				a := mustPending(t, s)[0]
				if c.before != nil {
					c.before(t, worker, a, clock)
				}
				if c.lapse {
					wakeOK(t, s)
				}

				// The first call, waiting for the worker's judgment.
				first := make(chan error, 1)
				var wait []thread.DecideOption
				if c.waited {
					wait = append(wait, thread.WaitApplied())
				}
				rows := func() int {
					rs, err := js.Inbox(ctx, journal.SessionKey(s.Key()), 0)
					if err != nil {
						t.Fatal(err)
					}
					return len(rs)
				}
				n := rows()
				go func() { first <- c.answer(ctx, worker, forger, a, wait...) }()
				// No wake before the answer is offered: one would apply
				// what was offered before it first.
				var got error
				done := false
				for !done && rows() == n {
					select {
					case got = <-first:
						done = true
					default:
						runtime.Gosched()
					}
				}
				for !done {
					wakeOK(t, s)
					select {
					case got = <-first:
						done = true
					default:
					}
				}
				wakeOK(t, s)
				audit := refusedOf(t, worker, s.Key())
				if !errors.Is(audit, c.want) {
					t.Errorf("ApprovalAudit Refused = %v, want %v", audit, c.want)
				}
				if c.waited {
					retry := c.answer(ctx, worker, forger, a, thread.WaitApplied())
					for name, err := range map[string]error{"WaitApplied": got, "its retry": retry} {
						if !errors.Is(err, c.want) {
							t.Errorf("%s = %v, want %v", name, err, c.want)
						}
					}
					if !strings.HasSuffix(retry.Error(), ": "+strings.TrimPrefix(audit.Error(), "thread: ")) {
						t.Errorf("the retry says %q, the audit %q: want one reason", retry, audit)
					}
				}
				// The worker noted why beside the evidence, in its append.
				recs, err := js.Read(ctx, s.Key(), 0, 0)
				if err != nil {
					t.Fatal(err)
				}
				var notes []string
				for i, r := range recs[1:] {
					var h journal.NoteHead
					if r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && json.Unmarshal(r.Head, &h) == nil && h.Reason != "" {
						if recs[i].Kind != journal.KindDecision || !recs[i].At.Equal(r.At) || recs[i].Epoch != r.Epoch || !bytes.Equal(r.Payload.Inline, []byte(`{}`)) {
							t.Errorf("note %+v does not follow its decision in one append", r)
						}
						notes = append(notes, h.Reason)
					}
				}
				if len(notes) != 1 || notes[0] != c.code {
					t.Errorf("notes %v, want [%s]", notes, c.code)
				}
				// A reader of the same records with no note (an older
				// writer's) derives the same cause.
				hdr, err := journal.ReadHeader(ctx, js, journal.SessionKey(s.Key()))
				if err != nil {
					t.Fatal(err)
				}
				var noted journal.StoredRecord
				for i, r := range recs[1:] {
					var h journal.NoteHead
					if r.Kind == journal.KindInbox && r.Phase == journal.PhaseNote && json.Unmarshal(r.Head, &h) == nil && h.Reason != "" {
						noted = recs[i]
						recs[i+1].Kind = "unknown" // the note unwritten
					}
				}
				var ai engine.ApprovalInfo
				for _, x := range engine.ApprovalsOf(hdr, recs) {
					ai = x
				}
				if got := engine.RefusalOf(hdr, recs, ai, noted, time.Time{}, engine.Keyring{alice.ID: alice.Secret}); string(got) != c.code {
					t.Errorf("derived with no note: %s, want %s", got, c.code)
				}
				rp.shutdown(t, s)
				var codes []string
				for _, r := range ofKind(rp.local.records(t), "approval.decision") {
					if why := r.str("refused"); why != "" {
						codes = append(codes, why)
					}
				}
				if len(codes) != 1 || codes[0] != c.code {
					t.Errorf("the worker's approval.decision records refused %v, want [%s]", codes, c.code)
				}
			})
		})
	}
}
