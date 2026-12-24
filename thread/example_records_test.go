package thread_test

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// Entries is the session's journal as a read view: every record, every
// branch, in record order. Kind and Phase say what each is; a tool
// result carries its Status.
func ExampleSession_Entries() {
	ctx := context.Background()
	lookup := core.Tool("lookup", "", func(context.Context, struct{}) (string, error) { return "order 42: shipped", nil }, core.NoApproval())
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup"}), wefttest.Say("It shipped.")), lookup, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()
	turn, _ := s.Send(ctx, core.User("where is order 42?"))
	_, _ = turn.Wait(ctx)
	for e, err := range s.Entries(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(e.Seq, strings.TrimSpace(e.Kind+" "+e.Phase+" "+e.Status))
	}
	// Output:
	// 1 turn start
	// 2 model intent
	// 3 model result
	// 4 tool intent
	// 5 started
	// 6 tool result ok
	// 7 model intent
	// 8 model result
	// 9 turn end
}

// Messages is what the model is shown next: the session's current
// branch, with its latest compaction applied.
func ExampleSession_Messages() {
	ctx := context.Background()
	s, stop := served(thread.Memory(), core.New(wefttest.Script(wefttest.Say("Hello!"))))
	defer stop()
	exampleTalk(s, "hi")
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, m := range msgs {
		fmt.Println(m.Role, m.Text())
	}
	// Output:
	// user hi
	// assistant Hello!
}

// Every read of a session takes a context and returns its error: a
// read that fails never answers with an empty result. Bounded results
// are values; the journal is an iterator whose last element carries the
// error. Kinds and phases are thread's constants.
func Example_reading() {
	ctx := context.Background()
	session, stop := served(thread.Memory(), core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two"))))
	defer stop()
	turn, _ := session.Send(ctx, core.User("first"))
	_, _ = turn.Wait(ctx)

	ends := 0
	for e, err := range session.Entries(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseEnd {
			ends++
		}
	}
	st, err := session.Status(ctx) // OpenTurn, QueueLen, OpenToolApprovals, Head, DueSince
	if err != nil {
		fmt.Println(err)
		return
	}
	next, _ := session.Send(ctx, core.User("second"))
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for e, err := range session.Watch(wctx, thread.After(st.Head)) { // follows appends; ends with ctx
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseEnd {
			break
		}
	}
	u, err := session.Usage(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	msgs, err := session.Messages(ctx) // what the model sees next
	if err != nil {
		fmt.Println(err)
		return
	}
	var lastSeq uint64
	for ev, err := range next.Events(ctx, thread.After(lastSeq)) { // any process holding the Storage
		if err != nil {
			fmt.Println(err)
			return
		}
		lastSeq = ev.Seq
	}
	fmt.Println("turn ends:", ends, "messages:", len(msgs), "delegated:", u.Delegated == core.Usage{}, "events:", lastSeq > 0)
	// Output:
	// turn ends: 1 messages: 4 delegated: true events: true
}

// Usage is the session's cost ledger from its records: the turns' own
// model usage, kept apart from summaries and delegated children.
func ExampleSession_Usage() {
	ctx := context.Background()
	model := wefttest.Script(
		wefttest.Say("one").WithUsage(core.Usage{InputTokens: 100, OutputTokens: 10}),
		wefttest.Say("two").WithUsage(core.Usage{InputTokens: 150, OutputTokens: 20}),
	)
	s, stop := served(thread.Memory(), core.New(model))
	defer stop()
	exampleTalk(s, "first", "second")
	u, err := s.Usage(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(u.Turns.InputTokens, u.Turns.OutputTokens, u.Summaries.InputTokens, u.Delegated.InputTokens)
	// Output:
	// 250 30 0 0
}

// Watch follows a session as records land: any number of readers, in
// any process, without a lease. Here the reader starts at the session's
// head and follows the turn a Send starts.
func ExampleSession_Watch() {
	ctx := context.Background()
	session, stop := served(thread.Memory(), core.New(wefttest.Script(wefttest.Say("hello"))))
	defer stop()
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	st, err := session.Status(wctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	_, _ = session.Send(ctx, core.User("hi"))
	for e, err := range session.Watch(wctx, thread.After(st.Head)) { // follows appends; ends with ctx
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(e.Kind, e.Phase)
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseEnd {
			break
		}
	}
	// Output:
	// turn start
	// model intent
	// model result
	// turn end
}

// Label bookmarks a record, and Branch moves the leaf back to it: the
// next turn continues from there, and the abandoned branch stays in the
// journal (Entries), out of the model's context.
func ExampleSession_Branch() {
	ctx := context.Background()
	s, stop := served(thread.Memory(), core.New(wefttest.Script(wefttest.Say("Plan A."), wefttest.Say("Plan B? Risky."), wefttest.Say("Plan C."))))
	defer stop()
	exampleTalk(s, "plan")
	st, err := s.Status(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	checkpoint := st.Leaf // the branch tip: the first turn's end
	if err := s.Label(ctx, checkpoint, "after plan A"); err != nil {
		fmt.Println(err)
		return
	}
	exampleTalk(s, "try plan B")
	if err := s.Branch(ctx, checkpoint); err != nil {
		fmt.Println(err)
		return
	}
	exampleTalk(s, "try plan C")
	fmt.Println(contextTexts(s))
	for e, err := range s.Entries(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Kind == thread.KindLabel {
			fmt.Printf("label %q on the checkpoint: %v\n", e.Label, e.Target == checkpoint)
		}
	}
	fmt.Println("missing:", errors.Is(s.Branch(ctx, "r_nowhere"), thread.ErrNoEntry))
	// Output:
	// [plan Plan A. try plan C Plan C.]
	// label "after plan A" on the checkpoint: true
	// missing: true
}

// Fork copies a session up to a record into a new session of its own:
// the fork continues on its own key material and records where it came
// from, and the origin is untouched. Under an IdempotencyKey a retry
// returns the same fork.
func ExampleSession_Fork() {
	ctx := context.Background()
	s, stop := served(thread.Memory(), core.New(wefttest.Script(wefttest.Say("Draft one."), wefttest.Say("Draft two."))))
	defer stop()
	exampleTalk(s, "write a draft")
	st, err := s.Status(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	f, err := s.Fork(ctx, st.Leaf, thread.IdempotencyKey("take-2")) // a reference to the fork
	if err != nil {
		fmt.Println(err)
		return
	}
	again, err := s.Fork(ctx, st.Leaf, thread.IdempotencyKey("take-2")) // a retry: the same fork
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("retry is the same fork:", again.Key() == f.Key())
	exampleTalk(f, "another take")
	fmt.Println("fork:", contextTexts(f))
	fmt.Println("origin:", contextTexts(s))
	info, _ := f.Info(ctx)
	fmt.Println("fork of origin:", info.ForkOf == s.Key())
	// Output:
	// retry is the same fork: true
	// fork: [write a draft Draft one. another take Draft two.]
	// origin: [write a draft Draft one.]
	// fork of origin: true
}

// Pin keeps a record in the model's context through every compaction:
// the pinned message stays raw after the summary.
func ExampleSession_Pin() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...)), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: fixedSummarizer("Earlier talk.")}))
	wakeEach(w, s, "the budget is 5000 EUR")
	var budget string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			fmt.Println(err)
			return
		}
		if e.Kind == thread.KindTurn && e.Phase == thread.PhaseStart {
			budget = e.ID // the turn start carries the user's message
		}
	}
	if err := s.Pin(ctx, budget); err != nil {
		fmt.Println(err)
		return
	}
	wakeEach(w, s, "q2", "q3")
	_, _ = w.Compact(ctx, s.Key())
	_, _ = w.Wake(ctx, s.Key())
	for _, t := range contextTexts(s) {
		fmt.Println(strings.ReplaceAll(t, "\n", " "))
	}
	// Output:
	// <weft-summary> Earlier talk. </weft-summary>
	// the budget is 5000 EUR
	// a3
}

// AddRecord keeps application state in the journal, never shown to the
// model; AddMessage adds a message the model is shown on the path.
func ExampleSession_AddRecord() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(wefttest.Say("Noted."))))
	if err := s.AddRecord(ctx, "app/cart", json.RawMessage(`{"items":2}`)); err != nil {
		fmt.Println(err)
		return
	}
	if err := s.AddMessage(ctx, "app/context", core.User("The customer is on the premium plan.")); err != nil {
		fmt.Println(err)
		return
	}
	_, _ = w.Wake(ctx, s.Key()) // the rows are applied by the session's next wake
	customs, err := s.Customs(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	for _, c := range customs {
		fmt.Println(c.Kind, string(c.Data))
	}
	fmt.Println(contextTexts(s))
	fmt.Println("reserved:", errors.Is(s.AddRecord(ctx, "weft/x", nil), thread.ErrReservedKey))
	// Output:
	// app/cart {"items":2}
	// [The customer is on the premium plan.]
	// reserved: true
}

// A tool or hook called from a turn finds its session on the context.
func ExampleSessionFromContext() {
	ctx := context.Background()
	whoami := core.Tool("whoami", "", func(ctx context.Context, _ struct{}) (string, error) {
		info, err := thread.SessionFromContext(ctx).Info(ctx)
		return info.Title, err
	}, core.NoApproval())
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "whoami"}), wefttest.Say("ok")), whoami, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()
	_ = s.SetInfo(ctx, thread.Title("support ticket 42"))
	exampleTalk(s, "who are you?")
	fmt.Println(toolResults(s))
	// Output:
	// [support ticket 42]
}

// Turn.Steer delivers a message into its running turn: the model sees it
// after the current step's tool results. Once the turn has ended, a
// steer is ErrTurnEnded: send a new message instead.
func ExampleTurn_Steer() {
	ctx := context.Background()
	tool, started, release := slowTool()
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("Short version it is.")), tool, core.Name("assistant"))
	s, stop := served(thread.Memory(), agent)
	defer stop()
	turn, _ := s.Send(ctx, core.User("research the outage"))
	<-started
	if err := turn.Steer(ctx, core.User("keep it short")); err != nil {
		fmt.Println(err)
		return
	}
	untilOffered(s)
	close(release)
	res, _ := turn.Wait(ctx)
	fmt.Println(res.Run.Text())
	err := turn.Steer(ctx, core.User("and the cause?"))
	fmt.Println("after the end:", errors.Is(err, thread.ErrTurnEnded))
	// Output:
	// Short version it is.
	// after the end: true
}

// Delete is retention: the session, its records and its child sessions
// are gone, and the id may be created again.
func ExampleSession_Delete() {
	ctx := context.Background()
	st := thread.Memory()
	s, w := local(st, core.New(wefttest.Script(wefttest.Say("hi"))))
	wakeEach(w, s, "hello")
	if err := st.Session(s.Key()).Delete(ctx); err != nil {
		fmt.Println(err)
		return
	}
	_, err := s.Info(ctx)
	fmt.Println("gone:", errors.Is(err, thread.ErrNotFound))
	// Output:
	// gone: true
}

// vault is a key service that keeps one secret per key reference and
// can destroy it (thread.KeyDestroyer). It mints a secret the first time
// a reference is asked for (Start names a new reference for every
// session), and refuses a destroyed reference for good: a key service
// that minted it again would hand out a secret the session was never
// written under.
type vault struct {
	mu        sync.Mutex
	secrets   map[string][]byte
	destroyed map[string]bool
}

func (v *vault) Secret(_ context.Context, keyRef string) ([]byte, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.destroyed[keyRef] {
		return nil, fmt.Errorf("vault: key %q was destroyed", keyRef)
	}
	s, ok := v.secrets[keyRef]
	if !ok {
		s = make([]byte, 32)
		if _, err := rand.Read(s); err != nil {
			return nil, err
		}
		v.secrets[keyRef] = s
	}
	return s, nil
}

func (v *vault) Destroy(_ context.Context, keyRef string) error {
	v.mu.Lock()
	defer v.mu.Unlock()
	delete(v.secrets, keyRef)
	v.destroyed[keyRef] = true
	return nil
}

// Erase removes a session's content and keeps the proof: every payload
// is gone (the conversation reads ErrErased), the records' plain facts
// stay, and an erasure record names the operator. The session is closed
// for writes (ErrErased), and the secret it was written under is
// destroyed.
func ExampleSession_Erase() {
	ctx := context.Background()
	keys := &vault{secrets: map[string][]byte{}, destroyed: map[string]bool{}}
	st := thread.Memory(thread.Keys(keys))
	s, w := local(st, core.New(wefttest.Script(wefttest.Say("Your card ends in 1111."))))
	wakeEach(w, s, "my card is 4111 1111 1111 1111")
	if err := st.Session(s.Key()).Erase(ctx, "dpo-ticket-7"); err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("secrets kept:", len(keys.secrets))
	_, err := s.Send(ctx, core.User("hello again"))
	fmt.Println("send:", errors.Is(err, thread.ErrErased))

	_, err = s.Messages(ctx)
	fmt.Println("messages:", errors.Is(err, thread.ErrErased))

	for e, err := range s.Entries(ctx) {
		if err != nil {
			fmt.Println("then:", errors.Is(err, thread.ErrErased))
			break
		}
		fmt.Printf("%s %s actor=%q\n", e.Kind, e.Phase, e.Actor)
	}
	// Output:
	// secrets kept: 0
	// send: true
	// messages: true
	// turn start actor="thread"
	// model intent actor=""
	// model result actor=""
	// turn end actor=""
	// erasure  actor="dpo-ticket-7"
	// then: true
}

// A session Delegate creates for a parent names it as its Parent.
func ExampleStorage_Sessions_children() {
	ctx := context.Background()
	st := thread.Memory()
	workerDef, _ := thread.Define("worker", core.New(wefttest.Script(wefttest.Say("first done"), wefttest.Say("second done"))))
	def := assistant(core.New(wefttest.Script()), thread.Subagent("work", "Do one task.", workerDef, thread.ToolPolicy(core.NoApproval()))) // the Worker runs the children with it
	parent := st.Session(thread.SessionKey{ID: "s_parent"})
	_, _ = parent.Start(ctx, def)
	stop := serve(st, def)
	defer stop()
	for _, task := range []string{"first", "second"} {
		turn, err := parent.Delegate(ctx, workerDef, task, thread.IdempotencyKey(task))
		if err != nil {
			fmt.Println(err)
			return
		}
		if _, err := turn.Wait(ctx); err != nil {
			fmt.Println(err)
			return
		}
	}
	n := 0
	for info, err := range st.Sessions(ctx, thread.SessionQuery{}) {
		if err != nil {
			fmt.Println(err)
			return
		}
		n++
		if info.Parent.ID != "" {
			fmt.Println(info.Definition, "child of", info.Parent)
		}
	}
	fmt.Println("sessions:", n)
	// Output:
	// worker child of s_parent
	// worker child of s_parent
	// sessions: 3
}

// After runs once a compaction record is appended, with what it holds;
// Uncompact undoes the latest compaction on the path, and the model is
// shown the raw messages again.
func ExampleCompactionConfig_after() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...)), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: fixedSummarizer("We talked."), After: func(_ context.Context, c thread.CompactionPlan) {
		fmt.Println("compacted:", c.Reason, "-", c.Summary)
	}}))
	wakeEach(w, s, "q1", "q2", "q3")
	_, _ = w.Compact(ctx, s.Key())
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("messages:", len(msgs))
	if err := s.Uncompact(ctx); err != nil {
		fmt.Println(err)
		return
	}
	_, _ = w.Wake(ctx, s.Key())
	msgs, err = s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println("after uncompact:", len(msgs))
	// Output:
	// compacted: manual - We talked.
	// messages: 2
	// after uncompact: 6
}

// A Before hook may skip a compaction: nothing is written, and a
// manual Compact reports ErrCompactionSkipped.
func ExampleSkipCompaction() {
	ctx := context.Background()
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...)), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: fixedSummarizer("unused"), Before: func(context.Context, *thread.Preparation) (thread.CompactionVerdict, error) {
		return thread.SkipCompaction(), nil
	}}))
	wakeEach(w, s, "q1", "q2", "q3")
	_, cerr := w.Compact(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(errors.Is(cerr, thread.ErrCompactionSkipped), len(msgs))
	// Output:
	// true 6
}

// ReplacePlan swaps the whole result past the cut, and no summarizer
// is asked: here a summary naming how many messages it dropped. The
// session still finds the cut and writes the record: reason
// ReasonManual for Worker.Compact, ReasonHook for a plan of the
// trigger's a hook replaced.
func ExampleReplacePlan() {
	ctx := context.Background()
	truncate := func(_ context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
		return thread.ReplacePlan(thread.CompactionPlan{Summary: fmt.Sprintf("(%d earlier messages dropped)", len(p.Messages)), FirstKept: p.FirstKept}), nil
	}
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...)), thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Before: truncate}))
	wakeEach(w, s, "q1", "q2", "q3")
	plan, _ := w.Compact(ctx, s.Key())
	fmt.Println(plan.Reason)
	_, _ = w.Wake(ctx, s.Key())
	msgs, err := s.Messages(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(strings.ReplaceAll(msgs[0].Text(), "\n", " "))
	// Output:
	// manual
	// <weft-summary> (5 earlier messages dropped) </weft-summary>
}

// A Before hook that always returns ReplacePlan replaces the whole
// compaction algorithm: what a Compactor given to WithCompactor did
// before 0.27. The hook gets the Preparation (the range, the previous
// summary, the cut) and returns the plan to write; no summarizer is
// asked, for the trigger, the overflow re-run or Worker.Compact.
func ExampleCompactionConfig_before() {
	ctx := context.Background()
	// compact is the former Compactor's Compact method.
	compact := func(_ context.Context, p thread.Preparation) (thread.CompactionPlan, error) {
		var b strings.Builder
		for _, m := range p.Messages {
			if m.Role == core.RoleUser {
				b.WriteString(m.Text() + "; ")
			}
		}
		return thread.CompactionPlan{Summary: "asked: " + b.String(), FirstKept: p.FirstKept}, nil
	}
	cfg := thread.CompactionConfig{KeepRecent: 1,
		Before: func(ctx context.Context, p *thread.Preparation) (thread.CompactionVerdict, error) {
			plan, err := compact(ctx, *p)
			if err != nil {
				return thread.CompactionVerdict{}, err
			}
			return thread.ReplacePlan(plan), nil
		}}
	s, w := local(thread.Memory(), core.New(wefttest.Script(says(3)...)), thread.Compaction(cfg))
	wakeEach(w, s, "q1", "q2", "q3")
	plan, err := w.Compact(ctx, s.Key())
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(plan.Reason, plan.Summary)
	// Output:
	// manual asked: q1; q2; q3;
}

// A write over one of the journal's published caps fails with ErrCap
// and writes nothing: here a message larger than a row's payload cap.
// The *journal.CapError names the cap and its limit.
func ExampleErrCap() {
	ctx := context.Background()
	s, _ := local(thread.Memory(), core.New(wefttest.Script()))
	_, err := s.Send(ctx, core.User(strings.Repeat("x", 3<<20)))
	var ce *journal.CapError
	fmt.Println(errors.Is(err, thread.ErrCap), errors.As(err, &ce) && ce.Limit == journal.MaxInlineBytes)
	queued, _ := s.Queue(ctx)
	fmt.Println("queued:", len(queued))
	// Output:
	// true true
	// queued: 0
}
