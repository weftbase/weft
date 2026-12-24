package thread_test

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// The helpers of the approval, grant, signing and fork tests (ported
// from the format-7 suites).

// refundInput is the approval-gated test tool's input.
type refundInput struct {
	OrderID string `json:"order_id"`
}

// ranLog records the Approved flag of each executed call, safely for
// concurrent tool handlers and polling test goroutines.
type ranLog struct {
	mu   sync.Mutex
	vals []bool
}

func (r *ranLog) add(b bool) {
	r.mu.Lock()
	r.vals = append(r.vals, b)
	r.mu.Unlock()
}

// snapshot copies the flags recorded so far.
func (r *ranLog) snapshot() []bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]bool(nil), r.vals...)
}

// quorumRefundTool is a "refund" tool that needs n approvals
// (core.RequireApproval and AllowAlways for one, core.RequireApprovers above) and logs
// the Approved flag of each run.
func quorumRefundTool(ran *ranLog, n int) *core.ToolDef {
	gate := core.ToolOptions(core.RequireApproval(), core.AllowAlways())
	if n > 1 {
		gate = core.RequireApprovers(n)
	}
	return core.Tool("refund", "Refund an order.",
		func(ctx context.Context, in refundInput) (string, error) {
			c, _ := core.CallFromContext(ctx)
			ran.add(c.Approved)
			return "refunded " + in.OrderID, nil
		},
		gate)
}

// refundAgent builds an agent whose "refund" tool requires approval,
// playing turns, and reporting whether each executed call ran with
// Call.Approved set.
func refundAgent(turns ...wefttest.Step) (*core.Agent, *ranLog) { return quorumAgent(1, turns...) }

// quorumAgent is refundAgent whose "refund" tool needs n approvals.
func quorumAgent(n int, turns ...wefttest.Step) (*core.Agent, *ranLog) {
	ran := &ranLog{}
	return core.New(wefttest.Script(turns...), core.Name("approvals-test"), quorumRefundTool(ran, n)), ran
}

// cmdLog records the commands a "run" tool ran.
type cmdLog struct {
	mu   sync.Mutex
	cmds []string
}

func (c *cmdLog) add(s string) {
	c.mu.Lock()
	c.cmds = append(c.cmds, s)
	c.mu.Unlock()
}

func (c *cmdLog) snapshot() []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]string(nil), c.cmds...)
}

// runInput is the "run" tool's input.
type runInput struct {
	Command string `json:"command"`
	Dir     string `json:"dir"`
}

// runTool is a "run" tool that requires approval and logs its commands.
func runTool(ran *cmdLog) *core.ToolDef { return quorumRunTool(ran, 1) }

// quorumRunTool is runTool needing n approvals (core.RequireApprovers).
func quorumRunTool(ran *cmdLog, n int) *core.ToolDef {
	gate := core.ToolOptions(core.RequireApproval(), core.AllowAlways())
	if n > 1 {
		gate = core.RequireApprovers(n)
	}
	return core.Tool("run", "Run a command.",
		func(ctx context.Context, in runInput) (string, error) {
			ran.add(in.Command)
			return "ran " + in.Command, nil
		},
		gate)
}

// runAgent builds an agent whose "run" tool requires approval.
func runAgent(turns ...wefttest.Step) (*core.Agent, *cmdLog) { return quorumRunAgent(1, turns...) }

// quorumRunAgent is runAgent whose "run" tool needs n approvals.
func quorumRunAgent(n int, turns ...wefttest.Step) (*core.Agent, *cmdLog) {
	ran := &cmdLog{}
	return core.New(wefttest.Script(turns...), core.Name("grants-test"), quorumRunTool(ran, n)), ran
}

// parkSend sends msg and waits for the turn to park; it returns the
// parked handle and the open approvals.
func parkSend(t *testing.T, ctx context.Context, s *thread.Session, msg string) (*thread.Turn, []thread.ToolApproval) {
	t.Helper()
	turn, err := s.Send(ctx, core.User(msg))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil || stateNow(turn) != thread.TurnAwaitingApproval {
		t.Fatalf("turn = %v, outcome %v; want parked", err, stateNow(turn))
	}
	ps := mustPending(t, s)
	if len(ps) == 0 {
		t.Fatal("parked with no open approval")
	}
	return turn, ps
}

// settled sends msg and waits for the turn to settle answered (no park).
func settled(t *testing.T, ctx context.Context, s *thread.Session, msg string) *core.RunResult {
	t.Helper()
	turn, err := s.Send(ctx, core.User(msg))
	if err != nil {
		t.Fatal(err)
	}
	res, err := wait(t, turn)
	if err != nil || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("turn = %v, outcome %v; want answered", err, stateNow(turn))
	}
	return res
}

// answer is a test's answer to one waiting call, given through the
// approval's handle (answer.apply): the call it answers, the outcome and
// what it carries, the Actor it is given under (Who; "" the Storage's),
// and the approval it is bound to (Bind; "" the call's open one).
type answer struct {
	CallID  string
	Kind    core.Outcome
	Reason  string          // a deny's
	Content string          // a resolve's
	Args    json.RawMessage // an edit's
	Who     string
	Always  bool
	id      string
}

func approveCall(callID string) answer { return answer{CallID: callID, Kind: core.OutcomeApprove} }

func approveAlwaysCall(callID string) answer {
	return answer{CallID: callID, Kind: core.OutcomeApprove, Always: true}
}

func denyCall(callID, reason string) answer {
	return answer{CallID: callID, Kind: core.OutcomeDeny, Reason: reason}
}

func editCall(callID string, args json.RawMessage) answer {
	return answer{CallID: callID, Kind: core.OutcomeEdit, Args: args}
}

func resolveCall(callID, content string) answer {
	return answer{CallID: callID, Kind: core.OutcomeResolve, Content: content}
}

func resolveErrorCall(callID, content string) answer {
	return answer{CallID: callID, Kind: core.OutcomeResolveError, Content: content}
}

// Bind binds a to approval r.
func (a answer) Bind(r thread.ToolApproval) answer {
	a.id = r.ID
	return a
}

// decision is a as a person's weft decision (what ApproverKey.Sign
// signs).
func (a answer) decision() core.Decision {
	switch a.Kind {
	case core.OutcomeDeny:
		return core.DenyToolCall(a.CallID, a.Reason)
	case core.OutcomeEdit:
		return core.EditToolCall(a.CallID, a.Args)
	case core.OutcomeResolve:
		return core.ResolveToolCall(a.CallID, a.Content)
	case core.OutcomeResolveError:
		return core.ResolveToolCallError(a.CallID, a.Content)
	}
	return core.ApproveToolCall(a.CallID)
}

// apply gives a through approval handle h.
func (a answer) apply(ctx context.Context, h *thread.ToolApprovalHandle, opts ...thread.DecideOption) error {
	if a.Who != "" {
		opts = append(opts, thread.Actor(a.Who))
	}
	switch {
	case a.Kind == core.OutcomeApprove && a.Always:
		return h.ApproveAlways(ctx, opts...)
	case a.Kind == core.OutcomeApprove:
		return h.Approve(ctx, opts...)
	case a.Kind == core.OutcomeDeny:
		return h.Deny(ctx, a.Reason, opts...)
	case a.Kind == core.OutcomeEdit:
		return h.Edit(ctx, a.Args, opts...)
	case a.Kind == core.OutcomeResolve:
		return h.Resolve(ctx, a.Content, opts...)
	case a.Kind == core.OutcomeResolveError:
		return h.ResolveError(ctx, a.Content, opts...)
	}
	return fmt.Errorf("test answer of kind %q", a.Kind)
}

// approvalHandle is the handle of approval id through s's Storage.
func approvalHandle(s *thread.Session, id string) *thread.ToolApprovalHandle {
	return thread.StorageOf(s).ToolApproval(id)
}

// seenApprovals is the last approval id a test read open for each
// session and call ("session|call"), so an answer to a call no longer
// open goes to the approval it last had and meets that handle's own
// refusal.
var seenApprovals sync.Map

// remember records as, read open from s (seenApprovals).
func remember(s *thread.Session, as []thread.ToolApproval) {
	for _, a := range as {
		seenApprovals.Store(s.Key().String()+"|"+a.Call.ID, a.ID)
	}
}

// requestFor is s's open approval of call callID; when the call has none
// open, the approval it last had (seenApprovals), whose handle refuses
// an answer; an error wrapping ErrNotFound when the test never read one.
func requestFor(ctx context.Context, s *thread.Session, callID string) (thread.ToolApproval, error) {
	as, err := s.ToolApprovals(ctx)
	if err != nil {
		return thread.ToolApproval{}, err
	}
	remember(s, as)
	for _, a := range as {
		if a.Call.ID == callID {
			return a, nil
		}
	}
	if id, ok := seenApprovals.Load(s.Key().String() + "|" + callID); ok {
		return thread.ToolApproval{ID: id.(string), Session: s.Key(), Call: core.ToolCallPart{ID: callID}}, nil
	}
	return thread.ToolApproval{}, fmt.Errorf("%w: call %q never parked", thread.ErrNotFound, callID)
}

// bind binds a to the open approval of its call (left unbound when the
// call has none).
func bind(s *thread.Session, a answer) answer {
	for _, r := range pendingNow(s) {
		if r.Call.ID == a.CallID {
			return a.Bind(r)
		}
	}
	return a
}

// decideAll gives each answer through its approval's handle (the one it
// is bound to, else its call's open one), in order, and returns the
// handle of the turn the answers continue: nil when an approval of that
// turn open before them is left waiting (a quorum short, another call
// unanswered). It does not wait for a wake: a manual session's answers
// stay offered until the test wakes it. The first error ends it.
func decideAll(ctx context.Context, s *thread.Session, as ...answer) (*thread.Turn, error) {
	return offer(ctx, s, len(as), func(i int) (string, func(h *thread.ToolApprovalHandle) error, error) {
		a := as[i]
		id := a.id
		if id == "" {
			r, err := requestFor(ctx, s, a.CallID)
			if err != nil {
				return "", nil, err
			}
			id = r.ID
		}
		return id, func(h *thread.ToolApprovalHandle) error { return a.apply(ctx, h) }, nil
	})
}

// offer gives n answers (answer(i) names the approval and gives it) and
// returns the handle of the turn they continue, as decideAll: the answers
// recorded and those still in the inbox decide every approval of the
// turn open before them (decided).
func offer(ctx context.Context, s *thread.Session, n int, answer func(i int) (string, func(*thread.ToolApprovalHandle) error, error)) (*thread.Turn, error) {
	before, err := s.ToolApprovals(ctx)
	if err != nil {
		return nil, err
	}
	turn := ""
	for i := range n {
		id, give, err := answer(i)
		if err != nil {
			return nil, err
		}
		h := approvalHandle(s, id)
		if err := give(h); err != nil {
			return nil, err
		}
		if info, err := h.Info(ctx); err == nil {
			turn = info.Turn
		}
	}
	if turn == "" {
		return nil, nil
	}
	// The inbox first: a row a wake consumes between the two reads is in
	// the records then read.
	rows, err := thread.JournalOf(thread.StorageOf(s)).Inbox(ctx, s.Key(), 0)
	if err != nil {
		return nil, err
	}
	open, err := s.ToolApprovals(ctx)
	if err != nil {
		return nil, err
	}
	// By call, not by approval id: an edit under a quorum gives the call a
	// new approval, still open.
	for _, a := range open {
		if a.Turn == turn && slices.ContainsFunc(before, func(b thread.ToolApproval) bool { return b.Turn == turn && b.Call.ID == a.Call.ID }) && !decided(a, rows) {
			return nil, nil
		}
	}
	return s.Turn(turn), nil
}

// decided reports whether the answers in rows close the open approval a:
// one that denies or resolves it, or approvals enough for its quorum.
func decided(a thread.ToolApproval, rows []journal.InboxRow) bool {
	ref, err := engine.ParseApprovalID(a.ID)
	if err != nil {
		return false
	}
	approved := slices.Clone(a.Approved)
	for _, r := range rows {
		var h journal.DecisionHead
		if r.Kind != journal.OfferDecision || r.Target != ref.Step || json.Unmarshal(r.Head, &h) != nil {
			continue
		}
		if a.Approvers <= 1 || h.Outcome != engine.OutcomeApprove && h.Outcome != engine.OutcomeEdit {
			return true
		}
		if h.Outcome == engine.OutcomeApprove && h.Sig != nil && !slices.Contains(approved, thread.Actor(h.Sig.KeyID)) {
			approved = append(approved, thread.Actor(h.Sig.KeyID))
		}
	}
	return len(approved) >= a.Approvers
}

// decide gives as (decideAll), failing the test on an error, and returns
// the handle of their turn.
func decide(t *testing.T, ctx context.Context, s *thread.Session, as ...answer) *thread.Turn {
	t.Helper()
	next, err := decideAll(ctx, s, as...)
	if err != nil {
		t.Fatalf("decide: %v", err)
	}
	return next
}

// finish waits for a continuation handle to settle answered.
func finish(t *testing.T, turn *thread.Turn) *core.RunResult {
	t.Helper()
	if turn == nil {
		t.Fatal("no continuation handle")
	}
	res, err := wait(t, turn)
	if err != nil || stateNow(turn) != thread.TurnAnswered {
		t.Fatalf("continuation = %v, outcome %v; want answered", err, stateNow(turn))
	}
	return res
}

// resultParts collects the tool results of a context, in order.
func resultParts(msgs []core.Message) []core.ToolResultPart {
	var out []core.ToolResultPart
	for _, m := range msgs {
		for _, p := range m.Content {
			if r, ok := p.(core.ToolResultPart); ok {
				out = append(out, r)
			}
		}
	}
	return out
}

// resultOf is the last tool result of callID in the session's context.
func resultOf(s *thread.Session, callID string) (core.ToolResultPart, bool) {
	var out core.ToolResultPart
	found := false
	for _, r := range resultParts(messagesOf(s)) {
		if r.CallID == callID {
			out, found = r, true
		}
	}
	return out, found
}

// audit is the session's approval trail, failing the test on an error.
func audit(t *testing.T, s *thread.Session) []thread.AuditEntry {
	t.Helper()
	var out []thread.AuditEntry
	for e, err := range s.ApprovalAudit(t.Context()) {
		if err != nil {
			t.Fatalf("ApprovalAudit: %v", err)
		}
		out = append(out, e)
	}
	return out
}

// auditCount counts the audit rows that match.
func auditCount(t *testing.T, s *thread.Session, match func(thread.AuditEntry) bool) int {
	t.Helper()
	n := 0
	for _, e := range audit(t, s) {
		if match(e) {
			n++
		}
	}
	return n
}

// countKind counts the session's records of kind.
func countKind(s *thread.Session, kind string) int {
	n := 0
	for _, e := range entriesOf(s) {
		if e.Kind == kind {
			n++
		}
	}
	return n
}

// testRing is a one-key keyring (key "k1", testKey).
func testRing(t *testing.T) *thread.Keyring {
	t.Helper()
	return mustRing(t, testKey)
}

func mustRing(t *testing.T, keys ...thread.ApproverKey) *thread.Keyring {
	t.Helper()
	r, err := thread.NewKeyring(keys...)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

// signFor signs d over the open approval of its call with key.
func signFor(t *testing.T, ctx context.Context, s *thread.Session, k thread.ApproverKey, d answer) thread.SignedDecision {
	t.Helper()
	r, err := requestFor(ctx, s, d.CallID)
	if err != nil {
		t.Fatalf("approval of %s: %v", d.CallID, err)
	}
	sd, err := signAnswer(k, r, d)
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	return sd
}

// signAnswer signs a over approval r as key k.
func signAnswer(k thread.ApproverKey, r thread.ToolApproval, a answer) (thread.SignedDecision, error) {
	if a.Always {
		return k.SignApproveAlways(r)
	}
	return k.Sign(r, a.decision())
}

// submitSigned submits sd through its approval's handle on s's Storage,
// waiting until the session applied it, and returns the handle of the
// turn it continues, as decideAll.
func submitSigned(ctx context.Context, s *thread.Session, sd thread.SignedDecision) (*thread.Turn, error) {
	return offer(ctx, s, 1, func(int) (string, func(*thread.ToolApprovalHandle) error, error) {
		return sd.ApprovalID, func(h *thread.ToolApprovalHandle) error { return h.Submit(ctx, sd) }, nil
	})
}

// forged is approval id with fn applied to what it names: an id no
// approval of the session has (another commitment, another step, ...),
// well formed.
func forged(t testing.TB, id string, fn func(*engine.ApprovalRef)) string {
	t.Helper()
	r, err := engine.ParseApprovalID(id)
	if err != nil {
		t.Fatal(err)
	}
	fn(&r)
	return r.ID()
}

// waitIDOf is the wait id approval id names.
func waitIDOf(t testing.TB, id string) string {
	t.Helper()
	r, err := engine.ParseApprovalID(id)
	if err != nil {
		t.Fatal(err)
	}
	return r.WaitID
}

// stepOf is the step approval id names.
func stepOf(t testing.TB, id string) string {
	t.Helper()
	r, err := engine.ParseApprovalID(id)
	if err != nil {
		t.Fatal(err)
	}
	return r.Step
}

// commitmentOf is the argument commitment approval id names.
func commitmentOf(t testing.TB, id string) string {
	t.Helper()
	r, err := engine.ParseApprovalID(id)
	if err != nil {
		t.Fatal(err)
	}
	return r.Commitment
}

// revOf is the argument revision approval id names.
func revOf(t testing.TB, id string) uint32 {
	t.Helper()
	r, err := engine.ParseApprovalID(id)
	if err != nil {
		t.Fatal(err)
	}
	return r.Rev
}

// auditOf ranges s.ApprovalAudit: the entries and the error that ended
// it.
func auditOf(ctx context.Context, s *thread.Session) ([]thread.AuditEntry, error) {
	var out []thread.AuditEntry
	for e, err := range s.ApprovalAudit(ctx) {
		if err != nil {
			return out, err
		}
		out = append(out, e)
	}
	return out, nil
}

// grantKeyed offers g to s under a fresh IdempotencyKey, as a caller
// with a new grant does, and returns Grant's error.
func grantKeyed(ctx context.Context, s *thread.Session, g thread.Grant, opts ...thread.CommandOption) error {
	_, err := s.Grant(ctx, g, append([]thread.CommandOption{thread.IdempotencyKey(thread.NewSessionID())}, opts...)...)
	return err
}
