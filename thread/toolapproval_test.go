package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// storeCalls is a store that counts every call it is given, and its
// writes (Offer, Append, Create) apart.
type storeCalls struct {
	journal.Store
	mu     sync.Mutex
	calls  int
	offers int
	writes int
}

func (c *storeCalls) note(write bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.calls++
	if write {
		c.writes++
	}
}

func (c *storeCalls) counts() (calls, offers, writes int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.calls, c.offers, c.writes
}

func (c *storeCalls) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	c.note(false)
	return c.Store.Stat(ctx, k)
}

func (c *storeCalls) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	c.note(false)
	return c.Store.Read(ctx, k, after, limit)
}

func (c *storeCalls) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	c.note(false)
	return c.Store.Inbox(ctx, k, limit)
}

func (c *storeCalls) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	c.note(false)
	return c.Store.List(ctx, q)
}

func (c *storeCalls) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	c.note(true)
	c.mu.Lock()
	c.offers++
	c.mu.Unlock()
	return c.Store.Offer(ctx, k, m)
}

func (c *storeCalls) Append(ctx context.Context, k journal.SessionKey, cond journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	c.note(true)
	return c.Store.Append(ctx, k, cond, b)
}

func (c *storeCalls) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	c.note(true)
	return c.Store.Create(ctx, h)
}

// refundCalls is a model step asking for n refunds, c1 … cn.
func refundCalls(n int) wefttest.Step {
	calls := make([]wefttest.Call, n)
	for i := range calls {
		calls[i] = wefttest.Call{Name: "refund", ID: fmt.Sprintf("c%d", i+1), Args: fmt.Sprintf(`{"order_id":"%d"}`, i+1)}
	}
	return wefttest.ToolCalls(calls...)
}

// A tool approval is a handle any process can answer: made with no
// store call, every answer verb is one inbox offer and no other write,
// from a process that runs no Worker; a wake then applies each, and
// Info reads how each closed, through either process.
func TestToolApprovalHandleVerbs(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	key := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
	worker := over(t, js, thread.ApproverKeys(mustRing(t, key)))
	agent, ran := refundAgent(refundCalls(7), wefttest.Say("done"))
	s := mustCreateManual(t, ctx, worker, agent)
	turn, err := s.Send(ctx, core.User("refund seven"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	open, err := s.ToolApprovals(ctx)
	if err != nil || len(open) != 7 {
		t.Fatalf("ToolApprovals = %d, %v; want 7", len(open), err)
	}
	byCall := map[string]thread.ToolApproval{}
	for _, a := range open {
		byCall[a.Call.ID] = a
		if a.State != thread.ToolApprovalOpen || a.Session != s.Key() || a.Turn != turn.ID() || a.Approvers != 1 || a.ExpiresAt.IsZero() {
			t.Fatalf("open approval %+v", a)
		}
	}

	calls := &storeCalls{Store: js}
	front := over(t, calls, thread.ExternalWorkers(), thread.ApproverKeys(mustRing(t, key)))
	before, _, _ := calls.counts()
	handles := map[string]*thread.ToolApprovalHandle{}
	for id, a := range byCall {
		handles[id] = front.ToolApproval(a.ID)
	}
	if after, _, _ := calls.counts(); after != before {
		t.Fatalf("making 7 handles made %d store calls, want none", after-before)
	}

	sd, err := key.Sign(byCall["c7"], core.ApproveToolCall("c7"))
	if err != nil {
		t.Fatal(err)
	}
	verbs := []struct {
		call string
		do   func(h *thread.ToolApprovalHandle) error
		want thread.ToolApprovalState
	}{
		{"c1", func(h *thread.ToolApprovalHandle) error { return h.Approve(ctx, thread.Actor("user:a")) }, thread.ToolApprovalApproved},
		{"c2", func(h *thread.ToolApprovalHandle) error { return h.ApproveAlways(ctx, thread.Actor("user:a")) }, thread.ToolApprovalApproved},
		{"c3", func(h *thread.ToolApprovalHandle) error { return h.Deny(ctx, "no", thread.Actor("user:b")) }, thread.ToolApprovalDenied},
		{"c4", func(h *thread.ToolApprovalHandle) error {
			return h.Edit(ctx, json.RawMessage(`{"order_id":"40"}`), thread.Actor("user:b"))
		}, thread.ToolApprovalEdited},
		{"c5", func(h *thread.ToolApprovalHandle) error { return h.Resolve(ctx, "by hand", thread.Actor("user:c")) }, thread.ToolApprovalResolved},
		{"c6", func(h *thread.ToolApprovalHandle) error { return h.ResolveError(ctx, "failed", thread.Actor("user:c")) }, thread.ToolApprovalResolved},
		{"c7", func(h *thread.ToolApprovalHandle) error { return h.Submit(ctx, sd, thread.Actor("user:d")) }, thread.ToolApprovalApproved},
	}
	for _, v := range verbs {
		_, offers0, writes0 := calls.counts()
		if err := v.do(handles[v.call]); err != nil {
			t.Fatalf("%s: %v", v.call, err)
		}
		if _, offers, writes := calls.counts(); offers-offers0 != 1 || writes-writes0 != 1 {
			t.Fatalf("%s: %d offers, %d writes; want one offer and nothing else", v.call, offers-offers0, writes-writes0)
		}
	}
	wakeOK(t, s)
	for _, v := range verbs {
		info, err := handles[v.call].Info(ctx)
		if err != nil {
			t.Fatalf("%s Info: %v", v.call, err)
		}
		if info.State != v.want || info.DecidedBy == "" || info.Call.ID != v.call {
			t.Errorf("%s: Info %+v, want %s", v.call, info, v.want)
		}
	}
	if got := ran.snapshot(); len(got) != 4 { // c1, c2, c4 (as edited), c7
		t.Fatalf("ran %v, want the approved and the edited calls", got)
	}
	if info, _ := handles["c7"].Info(ctx); info.DecidedBy != "k1" || !slices.Equal(info.Approved, []thread.Actor{"k1"}) {
		t.Errorf("signed approval decided by %q, approved by %v; want the key id k1, not the submitting Actor", info.DecidedBy, info.Approved)
	}
	if info, _ := handles["c1"].Info(ctx); info.DecidedBy != "user:a" {
		t.Errorf("c1 decided by %q, want the answer's Actor", info.DecidedBy)
	}
}

// A store-less signature is accepted by Submit; a tampered one is
// ErrBadSignature and offers nothing; once the approval is closed, a
// second answer is ErrApprovalClosed.
func TestSubmitStorelessSignature(t *testing.T) {
	ctx := context.Background()
	key := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
	agent, ran := refundAgent(refundCalls(1), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, key))), agent)
	turn, open := parkSend(t, ctx, s, "refund")
	// The approval travels as JSON to a process that has no store.
	b, err := json.Marshal(open[0])
	if err != nil {
		t.Fatal(err)
	}
	var shown thread.ToolApproval
	if err := json.Unmarshal(b, &shown); err != nil {
		t.Fatal(err)
	}
	sd, err := key.Sign(shown, core.ApproveToolCall(shown.Call.ID))
	if err != nil {
		t.Fatal(err)
	}
	h := thread.StorageOf(s).ToolApproval(sd.ApprovalID)
	tampered := sd
	tampered.Outcome = core.OutcomeDeny
	if err := h.Submit(ctx, tampered); !errors.Is(err, thread.ErrBadSignature) {
		t.Fatalf("tampered = %v, want ErrBadSignature", err)
	}
	if n := countKind(s, "decision"); n != 0 {
		t.Fatalf("a tampered submit recorded %d decisions", n)
	}
	if err := h.Submit(ctx, sd, thread.WaitApplied()); err != nil {
		t.Fatalf("store-less signature: %v", err)
	}
	if _, err := turn.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := h.Deny(ctx, "too late"); !errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("a second answer = %v, want ErrApprovalClosed", err)
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("ran %v", got)
	}
}

// An id the Storage holds no approval for is ErrNotFound (another
// store's, a forged one); an id that is no approval id is ErrBadInput.
// Every error reads `thread: <verb> of approval "<id>": …`.
func TestToolApprovalIDs(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(refundCalls(1), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	_, open := parkSend(t, ctx, s, "refund")
	elsewhere := thread.Memory()
	if _, err := elsewhere.ToolApproval(open[0].ID).Info(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("another Storage's id: %v, want ErrNotFound", err)
	}
	other := forged(t, open[0].ID, func(r *engine.ApprovalRef) { r.WaitID = "wzzzzzzzzzzzzzzzzzzzzzzzzzz" })
	if err := approvalHandle(s, other).Approve(ctx); !errors.Is(err, thread.ErrNotFound) {
		t.Fatalf("a forged id: %v, want ErrNotFound", err)
	}
	for _, bad := range []string{"", "nope", "a1.!!!", open[0].ID + "x", open[0].ID[:len(open[0].ID)-4]} {
		err := thread.StorageOf(s).ToolApproval(bad).Approve(ctx)
		if !errors.Is(err, thread.ErrBadInput) || errors.Is(err, thread.ErrNotFound) {
			t.Fatalf("id %q: %v, want ErrBadInput alone", bad, err)
		}
		if want := fmt.Sprintf("thread: approve of approval %q: not an approval ID: ", bad); err == nil || !strings.HasPrefix(err.Error(), want) {
			t.Fatalf("id %q: error %q, want it to start %q", bad, err, want)
		}
	}
	if _, err := thread.StorageOf(s).ToolApproval("garbage").Info(ctx); !errors.Is(err, thread.ErrBadInput) {
		t.Fatalf("garbage id: %v, want ErrBadInput", err)
	}
}

// The same Actor's same answer again is a no-op (one decision); two
// answers offered before a wake both return nil, the first applies, and
// WaitApplied tells the loser ErrApprovalClosed.
func TestToolApprovalRetryAndRace(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(refundCalls(1), wefttest.Say("done"))
	js := memstore.New(time.Now)
	s := mustCreateManual(t, ctx, over(t, js), agent)
	turn, err := s.Send(ctx, core.User("refund"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	open, err := s.ToolApprovals(ctx)
	if err != nil || len(open) != 1 {
		t.Fatalf("ToolApprovals = %v, %v", open, err)
	}
	h := approvalHandle(s, open[0].ID)
	for range 2 {
		if err := h.Approve(ctx, thread.Actor("user:alice")); err != nil {
			t.Fatalf("alice: %v", err)
		}
	}
	lost := make(chan error, 1)
	go func() { lost <- h.Deny(ctx, "no", thread.Actor("user:bob"), thread.WaitApplied()) }()
	offered(t, ctx, js, s.Key(), 2) // alice's row and bob's: the race is set before the wake
	wakeOK(t, s)
	if err := <-lost; !errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("bob's deny = %v, want ErrApprovalClosed", err)
	}
	if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("turn = %+v, %v", res, err)
	}
	info, err := h.Info(ctx)
	if err != nil || info.State != thread.ToolApprovalApproved || info.DecidedBy != "user:alice" {
		t.Fatalf("Info = %+v, %v", info, err)
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("ran %v", got)
	}
	applied := 0
	for _, e := range audit(t, s) {
		if e.Kind == thread.AuditDecision && e.Applied {
			applied++
		}
	}
	if applied != 1 {
		t.Fatalf("%d decisions applied, want alice's one", applied)
	}
}

// offered returns once k's inbox holds n rows.
func offered(t *testing.T, ctx context.Context, js journal.Store, k thread.SessionKey, n int) {
	t.Helper()
	for range 1_000_000 {
		rows, err := js.Inbox(ctx, journal.SessionKey(k), 0)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) >= n {
			return
		}
		runtime.Gosched()
	}
	t.Fatalf("the inbox never held %d rows", n)
}

// A turn's cancel closes its open approvals: Info reads canceled, and
// an answer after it is ErrApprovalClosed.
func TestToolApprovalCanceled(t *testing.T) {
	ctx := context.Background()
	agent, _ := refundAgent(refundCalls(1), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(), agent)
	turn, open := parkSend(t, ctx, s, "refund")
	if err := turn.Cancel(ctx, thread.Actor("user:ops")); err != nil {
		t.Fatal(err)
	}
	if _, err := turn.Wait(ctx); !errors.Is(err, thread.ErrCanceled) {
		t.Fatalf("Wait = %v, want ErrCanceled", err)
	}
	h := approvalHandle(s, open[0].ID)
	if info, err := h.Info(ctx); err != nil || info.State != thread.ToolApprovalCanceled {
		t.Fatalf("Info = %+v, %v; want canceled", info, err)
	}
	if err := h.Approve(ctx); !errors.Is(err, thread.ErrApprovalClosed) {
		t.Fatalf("approve after the cancel = %v, want ErrApprovalClosed", err)
	}
}

// entriesPast is s's entries past seq after, up to its end or the
// first error (an erased session's end).
func entriesPast(s *thread.Session, after uint64) []thread.Entry {
	var out []thread.Entry
	for e, err := range s.Entries(context.Background(), thread.After(after)) {
		if err != nil {
			break
		}
		out = append(out, e)
	}
	return out
}

// headOf is the seq of s's last entry.
func headOf(s *thread.Session) uint64 {
	es := entriesPast(s, 0)
	if len(es) == 0 {
		return 0
	}
	return es[len(es)-1].Seq
}

// An Actor is where the write's verb keeps it. Every write of a Session,
// a Turn, an approval's handle and Worker.Compact takes one (the
// Storage's when none is given; Erase takes it positionally). The
// records of decisions, grants, revocations, labels, pins, info,
// custom records and messages, branches, compactions and erasures carry
// it (Entry.Actor); a decision answered by a signed one carries the
// submitter's Actor, and the approval names the key (DecidedBy). Send,
// Steer and Cancel carry it on their inbox row and on the records a wake
// writes for them: the turn start, the steer, the cancel.
func TestActorOnEveryWrite(t *testing.T) {
	ctx := context.Background()
	key := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
	js := memstore.New(time.Now)
	st := over(t, js, thread.Actor("svc"), thread.ApproverKeys(mustRing(t, key)))
	agent, _ := refundAgent(refundCalls(7), wefttest.Say("done"), wefttest.Say("again"), wefttest.Say("more"))
	s := mustCreateManual(t, ctx, st, agent, thread.Title("start"), thread.Actor("u:start"))
	// recorded fails unless an entry of kind past after carries actor.
	recorded := func(after uint64, kind, actor string) {
		t.Helper()
		for _, e := range entriesPast(s, after) {
			if e.Kind == kind && e.Actor == actor {
				return
			}
		}
		t.Errorf("no %s record past seq %d by %q", kind, after, actor)
	}
	// consumed fails unless s's inbox holds a row from each actor now,
	// and, once a wake consumed it, a record of its kind carries it.
	consumed := func(kinds map[string]string) {
		t.Helper()
		rows, err := js.Inbox(ctx, journal.SessionKey(s.Key()), 0)
		if err != nil {
			t.Fatal(err)
		}
		from := map[string]bool{}
		for _, r := range rows {
			from[r.From] = true
		}
		after := headOf(s)
		wakeOK(t, s)
		for kind, a := range kinds {
			if !from[a] {
				t.Errorf("no inbox row from %q (rows from %v)", a, from)
			}
			recorded(after, kind, a)
		}
	}
	recorded(0, journal.KindInfo, "u:start")

	turn, err := s.Send(ctx, core.User("refund seven"), thread.Actor("u:send"))
	if err != nil {
		t.Fatal(err)
	}
	consumed(map[string]string{journal.KindTurn: "u:send"})
	open, err := s.ToolApprovals(ctx)
	if err != nil || len(open) != 7 {
		t.Fatalf("ToolApprovals = %d, %v", len(open), err)
	}
	byCall := map[string]thread.ToolApproval{}
	for _, a := range open {
		byCall[a.Call.ID] = a
	}
	sd, err := key.Sign(byCall["c7"], core.ApproveToolCall("c7"))
	if err != nil {
		t.Fatal(err)
	}
	h := func(call string) *thread.ToolApprovalHandle { return approvalHandle(s, byCall[call].ID) }
	answers := map[string]func() error{
		"c1": func() error { return h("c1").Approve(ctx, thread.Actor("u:approve")) },
		"c2": func() error { return h("c2").ApproveAlways(ctx, thread.Actor("u:always")) },
		"c3": func() error { return h("c3").Deny(ctx, "no", thread.Actor("u:deny")) },
		"c4": func() error { return h("c4").Edit(ctx, json.RawMessage(`{"order_id":"40"}`), thread.Actor("u:edit")) },
		"c5": func() error { return h("c5").Resolve(ctx, "by hand", thread.Actor("u:resolve")) },
		"c6": func() error { return h("c6").ResolveError(ctx, "failed", thread.Actor("u:rerr")) },
		"c7": func() error { return h("c7").Submit(ctx, sd, thread.Actor("u:submit")) },
	}
	for call, give := range answers {
		if err := give(); err != nil {
			t.Fatalf("%s: %v", call, err)
		}
	}
	after := headOf(s)
	wakeOK(t, s)
	if _, err := turn.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	byStep := map[string]string{}
	for _, e := range entriesPast(s, after) {
		if e.Kind == journal.KindDecision && e.Phase == "" {
			byStep[e.Step[strings.LastIndex(e.Step, ".")+1:]] = e.Actor
		}
	}
	for call, want := range map[string]string{"c1": "u:approve", "c2": "u:always", "c3": "u:deny", "c4": "u:edit",
		"c5": "u:resolve", "c6": "u:rerr", "c7": "u:submit"} {
		if byStep[call] != want {
			t.Errorf("%s decision record by %q, want %q", call, byStep[call], want)
		}
	}
	recorded(after, journal.KindGrant, "u:always") // ApproveAlways's exact-args grant
	if info, _ := h("c7").Info(ctx); info.DecidedBy != "k1" {
		t.Errorf("the signed answer is decided by %q, want its key k1", info.DecidedBy)
	}

	es := entriesPast(s, 0)
	start := ""
	for _, e := range es {
		if e.Kind == journal.KindTurn && e.Phase == journal.PhaseStart {
			start = e.ID
		}
	}
	after = headOf(s)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "refund"}, thread.Actor("u:grant")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	gs, err := s.Grants(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, g := range gs {
		if g.Actor == "u:grant" {
			if err := s.Revoke(ctx, g.ID, thread.Actor("u:revoke")); err != nil {
				t.Fatal(err)
			}
		}
	}
	writes := map[string]func() error{
		"label":    func() error { return s.Label(ctx, start, "checked", thread.Actor("u:label")) },
		"pin":      func() error { return s.Pin(ctx, start, thread.Actor("u:pin")) },
		"set info": func() error { return s.SetInfo(ctx, thread.Title("a title"), thread.Actor("u:info")) },
		"add record": func() error {
			return s.AddRecord(ctx, "app/note", json.RawMessage(`{"a":1}`), thread.Actor("u:record"))
		},
		"add message": func() error { return s.AddMessage(ctx, "app/msg", core.User("aside"), thread.Actor("u:message")) },
		"default":     func() error { return s.SetInfo(ctx, thread.Title("another title")) },
	}
	for name, w := range writes {
		if err := w(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
	}
	wakeOK(t, s)
	for kind, actor := range map[string]string{journal.KindGrant: "u:grant", journal.KindGrantRevoked: "u:revoke",
		journal.KindLabel: "u:label", journal.KindPin: "u:pin", journal.KindInfo: "u:info", journal.KindCustom: "u:record",
		journal.KindCustomMessage: "u:message"} {
		recorded(after, kind, actor)
	}
	recorded(after, journal.KindInfo, "svc") // no Actor: the Storage's

	after = headOf(s)
	if err := s.Branch(ctx, start, thread.Actor("u:branch")); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	recorded(after, journal.KindLeaf, "u:branch")

	next, err := s.Send(ctx, core.User("once more"), thread.Actor("u:send2"))
	if err != nil {
		t.Fatal(err)
	}
	if err := next.Steer(ctx, core.User("and this"), thread.Actor("u:steer")); err != nil {
		t.Fatal(err)
	}
	consumed(map[string]string{journal.KindTurn: "u:send2", journal.KindSteer: "u:steer"})
	last, err := s.Send(ctx, core.User("and once more"), thread.Actor("u:send3"))
	if err != nil {
		t.Fatal(err)
	}
	if err := last.Cancel(ctx, thread.Actor("u:cancel")); err != nil {
		t.Fatal(err)
	}
	consumed(map[string]string{journal.KindTurn: "u:send3", journal.KindCancel: "u:cancel"})

	after = headOf(s)
	if err := s.Erase(ctx, thread.Actor("u:erase")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
		t.Fatal(err)
	}
	recorded(after, journal.KindErasure, "u:erase")

	// Compaction: Worker.Compact's Actor, ApplyCompaction's and
	// Uncompact's are the compaction records'.
	c := mustCreate(t, ctx, thread.Memory(thread.Actor("svc")), core.New(wefttest.Script(says(3)...), core.Name("test-agent")),
		thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}))
	talk(t, c, "q1", "q2", "q3")
	compacted := func(actor string, do func() error) {
		t.Helper()
		after := headOf(c)
		if err := do(); err != nil {
			t.Fatalf("%s: %v", actor, err)
		}
		idle(t, ctx, c)
		for _, e := range entriesPast(c, after) {
			if e.Actor == actor {
				return
			}
		}
		t.Errorf("no record past seq %d by %q", after, actor)
	}
	compacted("u:compact", func() error { return workerCompact(ctx, c, thread.Actor("u:compact")) })
	compacted("u:uncompact", func() error { return c.Uncompact(ctx, thread.Actor("u:uncompact")) })
	compacted("u:apply", func() error {
		plan, err := previewCompaction(ctx, c)
		if err != nil {
			return err
		}
		return c.ApplyCompaction(ctx, plan, thread.Actor("u:apply"))
	})
}

// A front end in another process lists a session's open approvals,
// answers one by its ID and reads how the turn ended, on one store
// with the Worker's process: memory and SQLite.
func TestToolApprovalAcrossProcesses(t *testing.T) {
	eachShared(t, func(t *testing.T, open func(...thread.StorageOption) *thread.Storage) {
		ctx := context.Background()
		worker := open()
		agent, ran := refundAgent(refundCalls(1), wefttest.Say("refunded it"))
		s := mustCreate(t, ctx, worker, agent)
		turn, _ := parkSend(t, ctx, s, "refund")
		front := open(thread.ExternalWorkers())
		listed, err := front.Session(s.Key()).ToolApprovals(ctx)
		if err != nil || len(listed) != 1 {
			t.Fatalf("front ToolApprovals = %v, %v", listed, err)
		}
		a := listed[0]
		if err := front.ToolApproval(a.ID).Approve(ctx, thread.Actor("user:ui")); err != nil {
			t.Fatal(err)
		}
		if res, err := turn.Wait(ctx); err != nil || res.Run.Text() != "refunded it" {
			t.Fatalf("turn = %+v, %v", res, err)
		}
		if st, err := front.Session(s.Key()).Turn(a.Turn).State(ctx); err != nil || st != thread.TurnAnswered {
			t.Fatalf("front reads the turn %v, %v", st, err)
		}
		if info, err := front.ToolApproval(a.ID).Info(ctx); err != nil || info.State != thread.ToolApprovalApproved || info.DecidedBy != "user:ui" {
			t.Fatalf("front Info = %+v, %v", info, err)
		}
		if got := ran.snapshot(); len(got) != 1 {
			t.Fatalf("ran %v", got)
		}
	})
}

// interleaveStore runs hook once, inside the first Inbox call after an
// Offer and before it reads: a wake that consumes the row between a
// reader's read of the records and its read of the inbox.
type interleaveStore struct {
	journal.Store
	mu    sync.Mutex
	armed bool
	hook  func()
	fired bool
}

func (s *interleaveStore) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	row, err := s.Store.Offer(ctx, k, m)
	s.mu.Lock()
	s.armed = s.hook != nil
	s.mu.Unlock()
	return row, err
}

func (s *interleaveStore) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	s.mu.Lock()
	hook, fire := s.hook, s.armed
	if fire {
		s.armed, s.hook, s.fired = false, nil, true
	}
	s.mu.Unlock()
	if fire {
		hook()
	}
	return s.Store.Inbox(ctx, k, limit)
}

// WaitApplied reads the records, then the inbox, then the records
// again: a wake that consumes the answer's row between the first two
// reads leaves it in neither the first records nor the inbox, and the
// second read of the records finds it applied.
func TestWaitAppliedRowConsumedBetweenReads(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	agent, ran := refundAgent(refundCalls(1), wefttest.Say("done"))
	s := mustCreateManual(t, ctx, over(t, js), agent)
	turn, err := s.Send(ctx, core.User("refund"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	open, err := s.ToolApprovals(ctx)
	if err != nil || len(open) != 1 {
		t.Fatalf("ToolApprovals = %v, %v", open, err)
	}
	wrap := &interleaveStore{Store: js, hook: func() { wakeOK(t, s) }}
	front := over(t, wrap, thread.ExternalWorkers())
	if err := front.ToolApproval(open[0].ID).Approve(ctx, thread.Actor("user:a"), thread.WaitApplied()); err != nil {
		t.Fatalf("WaitApplied with the row consumed between its reads = %v, want nil", err)
	}
	if !wrap.fired {
		t.Fatal("the wake never ran between the reads")
	}
	if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
		t.Fatalf("turn = %+v, %v", res, err)
	}
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("ran %v", got)
	}
}

// An approval of an erased session takes no answer: every verb of its
// handle reads ErrErased, and nothing is offered.
func TestToolApprovalOfErasedSession(t *testing.T) {
	ctx := context.Background()
	key := thread.ApproverKey{ID: "k1", Secret: []byte("sixteen-byte test secret!")}
	agent, _ := refundAgent(refundCalls(1), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(mustRing(t, key))), agent)
	_, open := parkSend(t, ctx, s, "refund")
	sd, err := key.Sign(open[0], core.ApproveToolCall("c1"))
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Erase(ctx, thread.Actor("operator")); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
		t.Fatal(err)
	}
	h := approvalHandle(s, open[0].ID)
	verbs := map[string]func() error{
		"info":           func() error { _, err := h.Info(ctx); return err },
		"approve":        func() error { return h.Approve(ctx) },
		"approve always": func() error { return h.ApproveAlways(ctx) },
		"deny":           func() error { return h.Deny(ctx, "no") },
		"edit":           func() error { return h.Edit(ctx, json.RawMessage(`{"order_id":"2"}`)) },
		"resolve":        func() error { return h.Resolve(ctx, "done") },
		"resolve error":  func() error { return h.ResolveError(ctx, "failed") },
		"submit":         func() error { return h.Submit(ctx, sd, thread.WaitApplied()) },
	}
	for name, do := range verbs {
		if err := do(); !errors.Is(err, thread.ErrErased) {
			t.Errorf("%s of an erased session's approval = %v, want ErrErased", name, err)
		}
	}
}
