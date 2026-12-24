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
	"io"
	"path/filepath"
	"reflect"
	"runtime"
	"runtime/pprof"
	"strconv"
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

// Two processes Start one key at once: exactly one reports created and
// both end attached to the one session. A later Start from the same
// definition, or from one listing its name in Aliases, attaches
// (false, nil); one from another definition fails with
// ErrDefinitionMismatch; a Storage under other keys, and a key outside
// the id grammar, are refused by Start itself.
func TestConcurrentStart(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	support, err := thread.Define("support", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	k := thread.SessionKey{ID: "chat-1"}
	const n = 2
	created := make([]bool, n)
	errs := make([]error, n)
	stores := []*thread.Storage{over(t, js), over(t, js)}
	var ready, wg sync.WaitGroup
	ready.Add(n)
	gate := make(chan struct{})
	for i := range n {
		wg.Go(func() {
			s := stores[i].Session(k)
			ready.Done()
			<-gate
			created[i], errs[i] = s.Start(ctx, support)
		})
	}
	ready.Wait()
	close(gate)
	wg.Wait()
	winners := 0
	for i := range n {
		if errs[i] != nil {
			t.Fatalf("Start %d: %v", i, errs[i])
		}
		if created[i] {
			winners++
		}
	}
	if winners != 1 {
		t.Fatalf("%d Starts reported created, want exactly 1", winners)
	}
	if got, err := listSessions(ctx, stores[0], thread.SessionQuery{}); err != nil || len(got) != 1 {
		t.Fatalf("the store holds %d sessions (%v), want 1", len(got), err)
	}

	third := over(t, js)
	if c, err := third.Session(k).Start(ctx, support); c || err != nil {
		t.Errorf("Start from the same definition = %v, %v; want false, nil", c, err)
	}
	renamed, err := thread.Define("support-v2", core.New(wefttest.Script()), thread.Aliases("support"))
	if err != nil {
		t.Fatal(err)
	}
	if c, err := third.Session(k).Start(ctx, renamed); c || err != nil {
		t.Errorf("Start from a definition aliasing the name = %v, %v; want false, nil", c, err)
	}
	other, err := thread.Define("billing", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	if c, err := third.Session(k).Start(ctx, other); c || !errors.Is(err, thread.ErrDefinitionMismatch) {
		t.Errorf("Start from another definition = %v, %v; want ErrDefinitionMismatch", c, err)
	}
	foreign := over(t, js, thread.Keys(fixedSecret("another secret, sixteen bytes plus")))
	if c, err := foreign.Session(k).Start(ctx, support); c || !errors.Is(err, thread.ErrKeyMismatch) {
		t.Errorf("Start under other keys = %v, %v; want ErrKeyMismatch", c, err)
	}
	if c, err := third.Session(thread.SessionKey{ID: "a~b"}).Start(ctx, support); c || !errors.Is(err, journal.ErrBadID) {
		t.Errorf("Start of a key outside the grammar = %v, %v; want ErrBadID", c, err)
	}
}

// Every verb of a reference to a session never started fails with an
// error wrapping ErrNotFound, but Delete, which succeeds: per verb the
// store sees no Create, Import or Append, and the session's inbox stays
// empty. Every verb of a reference whose key is outside the id
// grammar fails with an error wrapping journal.ErrBadID before any store
// call, as Start does. Storage.Session itself makes no store call. The
// table is every exported method of *Session and *Turn that reports an
// error, found by reflection, so a verb added later is covered without
// editing the test.
func TestNeverStartedReference(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	calls := newCallStore(js)
	key := thread.ApproverKey{ID: "k1", Secret: []byte("a sixteen-plus byte secret")}
	ring, err := thread.NewKeyring(key)
	if err != nil {
		t.Fatal(err)
	}
	// A front end: its Workers run elsewhere, so each verb reaches the
	// store and finds no session.
	st := over(t, calls, thread.ApproverKeys(ring), thread.ExternalWorkers())
	calls.take()
	never := thread.SessionKey{ID: "never"}
	s := st.Session(never)
	if got := calls.take(); got.total() != 0 {
		t.Fatalf("Storage.Session made store calls: %v", got)
	}
	tried := eachVerb(t, ctx, s, func(name string, err error) {
		got := calls.take()
		if name == "Session.Delete" {
			if err != nil {
				t.Errorf("%s on a never-started session = %v, want nil", name, err)
			}
		} else if !errors.Is(err, thread.ErrNotFound) {
			t.Errorf("%s on a never-started session = %v, want ErrNotFound", name, err)
		}
		if n := got["Create"] + got["Import"] + got["Append"]; n != 0 {
			t.Errorf("%s on a never-started session wrote to the store: %v", name, got)
		}
		if rows, err := js.Inbox(ctx, never, 0); len(rows) != 0 {
			t.Errorf("%s on a never-started session left %d inbox rows (%v)", name, len(rows), err)
		}
	})
	if tried < 30 {
		t.Fatalf("the table covered %d verbs; the reflection missed some", tried)
	}
	if got, err := listSessions(ctx, st, thread.SessionQuery{}); err != nil || len(got) != 0 {
		t.Fatalf("the store holds %d sessions (%v), want none", len(got), err)
	}

	calls.take()
	bad := st.Session(thread.SessionKey{ID: "a~b"})
	eachVerb(t, ctx, bad, func(name string, err error) {
		if !errors.Is(err, journal.ErrBadID) || !errors.Is(err, thread.ErrBadInput) {
			t.Errorf("%s of a key outside the grammar = %v, want ErrBadInput and ErrBadID", name, err)
		}
		if err != nil && strings.Contains(err.Error(), `"\"`) {
			t.Errorf("%s names the key quoted twice: %v", name, err)
		}
		if got := calls.take(); got.total() != 0 {
			t.Errorf("%s of a key outside the grammar asked the store: %v", name, got)
		}
	})
	if _, err := bad.Start(ctx, nil); !errors.Is(err, journal.ErrBadID) {
		t.Errorf("Start of a key outside the grammar = %v, want ErrBadID", err)
	}
}

// eachVerbKey is the approver key eachVerb signs its Submit with: the
// callers' Storages verify under it.
var eachVerbKey = thread.ApproverKey{ID: "k1", Secret: []byte("a sixteen-plus byte secret")}

// eachVerbApproval is the ID of an approval of session k that eachVerb's
// handle names: well formed, of no wait k holds.
func eachVerbApproval(k thread.SessionKey) string {
	return engine.ApprovalRef{Session: k, Step: "m1.c1", WaitID: "w1", Commitment: "c1"}.ID()
}

// eachVerbUnknown is the id of an unknown call of session k.
func eachVerbUnknown(k thread.SessionKey) string {
	return engine.UnknownRef{Session: k, Step: "m1.c1", Attempt: 1}.ID()
}

// eachVerb calls every exported method of *Session and *Turn on s (and
// s.Turn("t_x")), and of the handles of eachVerbApproval(s) and eachVerbUnknown(s), that
// reports an error, Start and the accessors aside, with arguments by
// type, and passes the error each reports to check; it returns how many
// it called.
func eachVerb(t *testing.T, ctx context.Context, s *thread.Session, check func(name string, err error)) int {
	t.Helper()
	id := eachVerbApproval(s.Key())
	sd, err := eachVerbKey.Sign(thread.ToolApproval{ID: id, Call: core.ToolCallPart{ID: "c1"}}, core.ApproveToolCall("c1"))
	if err != nil { // an id of a key outside the grammar: a decision no store sees
		sd = thread.SignedDecision{ApprovalID: id, Outcome: core.OutcomeApprove, KeyID: eachVerbKey.ID, Sig: "00"}
	}
	// Methods that report no error are accessors: no I/O, nothing to
	// refuse. Start is the verb that creates.
	skip := map[string]bool{"Session.Key": true, "Session.Turn": true, "Session.Start": true, "Turn.ID": true}
	args := map[reflect.Type]reflect.Value{
		reflect.TypeFor[context.Context]():       reflect.ValueOf(ctx),
		reflect.TypeFor[string]():                reflect.ValueOf("r_x"),
		reflect.TypeFor[json.RawMessage]():       reflect.ValueOf(json.RawMessage(`{}`)),
		reflect.TypeFor[core.Message]():          reflect.ValueOf(core.User("hi")),
		reflect.TypeFor[thread.Grant]():          reflect.ValueOf(thread.Grant{Tool: "refund"}),
		reflect.TypeFor[thread.CompactionPlan](): reflect.ValueOf(thread.CompactionPlan{}),
		reflect.TypeFor[map[string]string]():     reflect.ValueOf(map[string]string{"k": "v"}),
		reflect.TypeFor[thread.Actor]():          reflect.ValueOf(thread.Actor("operator-1")),
		reflect.TypeFor[io.Writer]():             reflect.ValueOf(io.Writer(io.Discard)),
		reflect.TypeFor[thread.SignedDecision](): reflect.ValueOf(sd),
	}
	def, err := thread.Define("verb-def", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	args[reflect.TypeFor[*thread.Definition]()] = reflect.ValueOf(def)
	errType := reflect.TypeFor[error]()
	tried := 0
	handle, unknown := thread.StorageOf(s).ToolApproval(id), thread.StorageOf(s).UnknownCall(eachVerbUnknown(s.Key()))
	for _, recv := range []reflect.Value{reflect.ValueOf(s), reflect.ValueOf(s.Turn("t_x")), reflect.ValueOf(handle), reflect.ValueOf(unknown)} {
		typ := recv.Type()
		for i := range typ.NumMethod() {
			m := typ.Method(i)
			name := typ.Elem().Name() + "." + m.Name
			if skip[name] {
				continue
			}
			mt := m.Type
			var in []reflect.Value
			for j := 1; j < mt.NumIn(); j++ {
				pt := mt.In(j)
				if mt.IsVariadic() && j == mt.NumIn()-1 {
					if pt == reflect.TypeFor[[]thread.CommandOption]() {
						// Grant and Delegate require a key; every command takes one.
						in = append(in, reflect.ValueOf(thread.IdempotencyKey("k1")))
					}
					if pt == reflect.TypeFor[[]thread.InfoOption]() {
						// SetInfo refuses a call that sets nothing.
						in = append(in, reflect.ValueOf(thread.Title("t")))
					}
					continue
				}
				v, ok := args[pt]
				if !ok {
					t.Fatalf("%s: no argument for %v", name, pt)
				}
				in = append(in, v)
			}
			out := recv.Method(i).Call(in)
			var err error
			switch {
			case len(out) == 1 && out[0].Type().Kind() == reflect.Func: // iter.Seq2[_, error]
				var seen int
				for _, v := range out[0].Seq2() {
					if e, ok := v.Interface().(error); ok && e != nil {
						err = e
						break
					}
					seen++
				}
				if seen != 0 {
					t.Errorf("%s yielded %d values", name, seen)
				}
			case out[len(out)-1].Type() == errType:
				err, _ = out[len(out)-1].Interface().(error)
			default:
				t.Fatalf("%s reports no error: list it among the accessors", name)
			}
			check(name, err)
			tried++
		}
	}
	return tried
}

// What Start gives a session it creates, its public id, title and
// metadata, is the session's: another process reads it back through
// Info and Sessions, and a Start that attaches with other values
// changes nothing.
func TestStartInfoIsTheSessions(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	def, err := thread.Define("support", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	k := thread.SessionKey{Namespace: "acme", ID: "chat-7"}
	created, err := over(t, js).Session(k).Start(ctx, def,
		thread.PublicID("ticket-7"), thread.Title("Refund"), thread.Metadata(map[string]string{"customer": "c_1"}))
	if err != nil || !created {
		t.Fatalf("Start = %v, %v", created, err)
	}
	other := over(t, js)
	if c, err := other.Session(k).Start(ctx, def,
		thread.PublicID("ticket-8"), thread.Title("Other"), thread.Metadata(map[string]string{"customer": "c_2"})); c || err != nil {
		t.Fatalf("attaching Start = %v, %v", c, err)
	}
	in := info(t, ctx, other.Session(k))
	if in.PublicID != "ticket-7" || in.Title != "Refund" || in.Metadata["customer"] != "c_1" || len(in.Metadata) != 1 {
		t.Errorf("Info = %+v; want Start's public id, title and metadata", in)
	}
	got, err := listSessions(ctx, other, thread.SessionQuery{Namespace: "acme"})
	if err != nil || len(got) != 1 || got[0].Definition != "support" || got[0].PublicID != "" || got[0].Title != "" || got[0].Metadata != nil {
		t.Errorf("Sessions = %+v, %v; want the header's fields only (Info reads the rest)", got, err)
	}
}

// A listing reads headers only: one List per page and one Stat per
// session listed, never a session's records.
func TestSessionsReadsHeadersOnly(t *testing.T) {
	ctx := context.Background()
	calls := newCallStore(memstore.New(time.Now))
	st := over(t, calls)
	def, err := thread.Define("support", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	const n = 3
	for i := range n {
		if _, err := st.Session(thread.SessionKey{ID: fmt.Sprintf("s%d", i)}).Start(ctx, def, thread.PublicID(fmt.Sprintf("pub-%d", i))); err != nil {
			t.Fatal(err)
		}
	}
	calls.take()
	got, err := listSessions(ctx, st, thread.SessionQuery{})
	if err != nil || len(got) != n {
		t.Fatalf("Sessions = %v, %v", got, err)
	}
	c := calls.take()
	if c["List"] != 1 || c["Stat"] != n || c.total() != 1+n {
		t.Errorf("listing %d sessions made %v; want one List and one Stat per session", n, c)
	}
}

// A process that builds a Worker, starts sessions and sends holds no
// goroutine of weft's: a Session is a reference and runs nothing, and
// NewWorker starts nothing. A Worker's Run holds its goroutines only
// until it returns.
func TestNoGoroutineWithoutAWorker(t *testing.T) {
	// A goroutine has the labels of the one that started it, so the count
	// is this test's own: what earlier tests left running is not in it.
	labels := pprof.Labels("goroutines-of", t.Name())
	pprof.Do(context.Background(), labels, func(ctx context.Context) {
		st := thread.Memory()
		def, err := thread.Define("support", core.New(wefttest.Script(wefttest.Say("hello"))))
		if err != nil {
			t.Fatal(err)
		}
		w, err := thread.NewWorker(st, def)
		if err != nil {
			t.Fatal(err)
		}
		s := st.Session(thread.SessionKey{ID: "quiet"})
		if _, err := s.Start(ctx, def); err != nil {
			t.Fatal(err)
		}
		turn, err := s.Send(ctx, core.User("hi"))
		if err != nil {
			t.Fatal(err)
		}
		if n := labeled(t); n != 1 {
			t.Fatalf("goroutines after NewWorker, Start and Send = %d, want the test's own", n)
		}

		runCtx, stop := context.WithCancel(ctx)
		defer stop()
		done := make(chan error, 1)
		go func() { done <- w.Run(runCtx, thread.ShutdownGrace(0)) }()
		if _, err := wait(t, turn); err != nil {
			t.Fatal(err)
		}
		if n := labeled(t); n < 2 {
			t.Fatalf("goroutines while Run runs = %d: the count misses them", n)
		}
		stop()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		// An exiting goroutine needs the scheduler to finish: a bounded
		// number of yields, no clock.
		n := labeled(t)
		for i := 0; n > 1 && i < 10000; i++ {
			runtime.Gosched()
			n = labeled(t)
		}
		if n != 1 {
			t.Fatalf("goroutines after Run returned = %d, want the test's own", n)
		}
	})
}

// labeled counts the goroutines with t's label.
func labeled(t *testing.T) int {
	t.Helper()
	var b bytes.Buffer
	if err := pprof.Lookup("goroutine").WriteTo(&b, 1); err != nil {
		t.Fatal(err)
	}
	total, group := 0, 0
	for line := range strings.Lines(b.String()) {
		if n, _, ok := strings.Cut(line, " @ "); ok {
			group, _ = strconv.Atoi(n)
		}
		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, strconv.Quote(t.Name())) {
			total += group
		}
	}
	return total
}

// The header records what a Worker needs to run a session: the
// definition's name (ext.agent) and the signed-decisions flag. A Worker
// goes by the header: one serving another name refuses the session, one
// whose Storage has no keyring refuses a signed session, and the
// reference refuses an unsigned decision whatever definition a process
// holds.
func TestHeaderCarriesTheDefinition(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	signed, err := thread.Define("support", agent, thread.RequireSignedDecisions())
	if err != nil {
		t.Fatal(err)
	}
	keyed := over(t, js, thread.ApproverKeys(testRing(t)))
	mustWorker(t, keyed, signed) // the process wakes by hand: its Worker is built first
	s := keyed.Session(thread.SessionKey{ID: "signed"})
	if _, err := s.Start(ctx, signed); err != nil {
		t.Fatal(err)
	}
	h := headerOf(t, s)
	if got := engine.HeaderAgent(h); got != "support" {
		t.Errorf("ext.agent = %q, want the definition's name", got)
	}
	if h.Flags[engine.FlagRequireSigned] == "" {
		t.Errorf("header flags = %v, want require_signed", h.Flags)
	}
	if !info(t, ctx, s).RequireSignedDecisions {
		t.Error("Info does not report RequireSignedDecisions")
	}
	if _, err := s.Send(ctx, core.User("refund it")); err != nil {
		t.Fatal(err)
	}

	other, err := thread.Define("billing", core.New(wefttest.Script()))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mustWorker(t, keyed, other).Wake(ctx, s.Key()); !errors.Is(err, thread.ErrUnknownDefinition) {
		t.Errorf("Wake by a Worker serving another name = %v, want ErrUnknownDefinition", err)
	}
	unsignedDef, err := thread.Define("support", agent)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := mustWorker(t, over(t, js), unsignedDef).Wake(ctx, s.Key()); !errors.Is(err, thread.ErrNoKeyring) {
		t.Errorf("Wake of a signed session on a Storage without a keyring = %v, want ErrNoKeyring", err)
	}
	if _, err := mustWorker(t, keyed, unsignedDef).Wake(ctx, s.Key()); err != nil {
		t.Fatalf("Wake = %v", err)
	}
	reqs, err := s.ToolApprovals(ctx)
	if err != nil || len(reqs) != 1 {
		t.Fatalf("Pending = %v, %v", reqs, err)
	}
	if _, err := decideAll(ctx, s, approveCall(reqs[0].Call.ID).Bind(reqs[0])); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Errorf("unsigned Decide = %v, want ErrSignatureRequired from the header", err)
	}
}

// A child session is a session like any other: another process reaches it
// by its key alone, with no parent and no Worker at hand.
func TestChildReachableByKey(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a := over(t, js)
	researcher := mustDefineAs(t, "researcher", core.New(wefttest.Script(wefttest.Say("shipped monday"))))
	support, err := thread.Define("support", core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "research", ID: "d1", Args: `{"prompt":"ship date"}`}),
		wefttest.Say("it shipped monday"),
	)), thread.Subagent("research", "delegates research", researcher, thread.ToolPolicy(core.NoApproval())))
	if err != nil {
		t.Fatal(err)
	}
	w := mustWorker(t, a, support)
	s := a.Session(thread.SessionKey{ID: "parent"})
	if _, err := s.Start(ctx, support); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("when did it ship?"))
	if err != nil {
		t.Fatal(err)
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- w.Run(runCtx, thread.ShutdownGrace(0)) }()
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	b := over(t, js)
	var child thread.SessionKey
	for in, err := range b.Sessions(ctx, thread.SessionQuery{}) {
		if err != nil {
			t.Fatal(err)
		}
		if in.Parent == s.Key() {
			child = in.Key
		}
	}
	if child.ID == "" {
		t.Fatal("no child session listed")
	}
	c := b.Session(child)
	if in := info(t, ctx, c); in.Parent != s.Key() || in.Definition != "researcher" {
		t.Errorf("the child's Info from another process = %+v", in)
	}
	msgs, err := c.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if last := msgs[len(msgs)-1]; last.Text() != "shipped monday" {
		t.Errorf("the child's last message = %q", last.Text())
	}
}

// The package exports one way to make a session and one to run it:
// none of the names of the session-as-object API remains.
func TestNoSessionObjectAPI(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	gone := map[string]bool{"Create": true, "Open": true, "SessionOption": true, "ManualWake": true, "Host": true, "WaitIdle": true}
	fset := token.NewFileSet()
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			switch d := d.(type) {
			case *ast.FuncDecl:
				if d.Recv == nil && gone[d.Name.Name] {
					t.Errorf("%s: %s is exported", f, d.Name.Name)
				}
			case *ast.GenDecl:
				for _, sp := range d.Specs {
					if ts, ok := sp.(*ast.TypeSpec); ok && gone[ts.Name.Name] {
						t.Errorf("%s: type %s is exported", f, ts.Name.Name)
					}
				}
			}
		}
	}
	session := reflect.TypeFor[*thread.Session]()
	for _, m := range []string{"Close", "Wake", "Continue", "Child", "WaitIdle"} {
		if _, ok := session.MethodByName(m); ok {
			t.Errorf("Session has a %s method", m)
		}
	}
}
