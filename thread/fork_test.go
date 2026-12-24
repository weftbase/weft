package thread_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// A fork has an id of its own, minted in the origin's namespace, and no
// public id, and names its origin in fork_of: it keeps the origin's
// namespace and flags, has no lineage, and its metadata is what its
// copied path records.
func TestForkHonoursHeaderOptions(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("one")), core.Name("test-agent")), thread.Metadata(map[string]string{"tenant": "acme"}))
		settled(t, ctx, s, "hello")
		at := mustLeaf(t, s)
		var seq uint64
		for _, e := range mustEntries(t, s) {
			if e.ID == at {
				seq = e.Seq
			}
		}
		f := mustFork(t, ctx, s, at)
		if journal.ValidSessionID(f.Key().ID) != nil || f.Key().ID == s.Key().ID || f.Key().Namespace != s.Key().Namespace || mustInfo(t, f).PublicID != "" {
			t.Fatalf("fork key %v, public id %q: want a fresh id in the origin's namespace and no public id", f.Key(), mustInfo(t, f).PublicID)
		}
		for _, sess := range []*thread.Session{f, reopen(t, ctx, st, f)} {
			h := headerOf(t, sess)
			if h.ForkOf == nil || h.ForkOf.Session != s.Key().ID || h.ForkOf.ID != at || h.ForkOf.Seq != seq || h.Lineage != nil {
				t.Fatalf("fork header: fork_of %+v, lineage %+v", h.ForkOf, h.Lineage)
			}
			if got := mustInfo(t, sess).Metadata; len(got) != 1 || got["tenant"] != "acme" {
				t.Fatalf("fork Meta = %v, want the copied path's", got)
			}
		}
	})
}

// A fork inherits what its copied path records — the title and SetInfo
// metadata as of the fork point, the leaf — and runs on from there,
// apart from the origin. Format 8: a fork's usage excludes the origin's
// (format 7 copied the turn ledger), and turn ids are minted
// at ingress (no "-t2" numbering).
func TestForkInheritsThePath(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		agent := core.New(wefttest.Script(wefttest.Say("first answer"), wefttest.Say("second answer"), wefttest.Say("in the fork")), core.Name("test-agent"))
		s := mustCreate(t, ctx, st, agent)
		settled(t, ctx, s, "hello")
		if err := s.SetInfo(ctx, thread.Title("Order 1234"), thread.Metadata(map[string]string{"team": "support"})); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		at := mustLeaf(t, s)
		settled(t, ctx, s, "after the fork point")
		if err := s.SetInfo(ctx, thread.Title("Renamed later")); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		f := mustFork(t, ctx, s, at)
		if mustLeaf(t, f) != at || mustInfo(t, f).Title != "Order 1234" || mustInfo(t, f).Metadata["team"] != "support" {
			t.Fatalf("fork leaf %q (want %q), title %q, meta %v", mustLeaf(t, f), at, mustInfo(t, f).Title, mustInfo(t, f).Metadata)
		}
		if u := mustUsage(t, f).Turns; u != (core.Usage{}) {
			t.Fatalf("fork Usage.Turns = %+v, want none of the origin's", u)
		}
		if got := contextTexts(f); !equalStrings(got, []string{"hello", "first answer"}) {
			t.Fatalf("fork Context = %v", got)
		}
		settled(t, ctx, f, "go on")
		if got := contextTexts(s); got[len(got)-1] != "second answer" {
			t.Fatalf("the origin moved with the fork: %v", got)
		}
	})
}

// A fork at a leaf record (a Branch) copies the navigation: the fork
// opens, and reopens, at the leaf that record set. Format 8: allowed —
// the fork copies the leaf record itself, so it reopens where Fork
// returned it (format 7 refused a fork at a leaf entry for that reason).
func TestForkRejectsLeafEntry(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	if err := s.AddRecord(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	a := mustLeaf(t, s)
	if err := s.AddRecord(ctx, "b", nil); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if err := s.Branch(ctx, a); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	es := mustEntries(t, s)
	leafRec := es[len(es)-1]
	if leafRec.Kind != journal.KindLeaf {
		t.Fatalf("last record %s, want the Branch's leaf", leafRec.Kind)
	}
	f := mustFork(t, ctx, s, leafRec.ID)
	if mustLeaf(t, f) != a || mustLeaf(t, reopen(t, ctx, st, f)) != a {
		t.Fatalf("fork leaf %q, want %q live and reopened", mustLeaf(t, f), a)
	}
}

// A message still queued at the fork (an inbox row the origin has not
// taken) belongs to the origin: the fork never runs it, the origin does.
func TestForkDoesNotInheritQueuedSteers(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done"), wefttest.Say("ran the queued one")), tool, core.Name("test-agent")))
	first, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	queued, err := s.Send(ctx, core.User("queued"))
	if err != nil {
		t.Fatal(err)
	}
	f := mustFork(t, ctx, s, mustEntries(t, s)[0].ID)
	r.open()
	finish(t, first)
	finish(t, queued)
	idle(t, ctx, f)
	for _, txt := range contextTexts(f) {
		if txt == "queued" || txt == "ran the queued one" {
			t.Fatalf("the fork ran the origin's queued message: %v", contextTexts(f))
		}
	}
	if got := contextTexts(s); got[len(got)-1] != "ran the queued one" {
		t.Fatalf("the origin lost its queued message: %v", got)
	}
}

// failImport fails every Import: a fork's whole write.
type failImport struct{ journal.Store }

func (failImport) Import(context.Context, journal.Exported) (journal.Header, error) {
	return journal.Header{}, errors.New("disk full")
}

// A fork whose records cannot be written leaves no half-made session
// behind (the copy is one Import).
func TestForkFailureLeavesNoSession(t *testing.T) {
	ctx := context.Background()
	inner := thread.JournalOf(thread.Memory())
	st := failImport{inner}
	s := mustCreate(t, ctx, over(t, inner), core.New(wefttest.Script(), core.Name("test-agent")))
	if err := s.AddRecord(ctx, "a", nil); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	if _, err := over(t, st).Session(s.Key()).Fork(ctx, mustLeaf(t, s)); err == nil {
		t.Fatal("Fork over a failing Import: no error")
	}
	if got, err := listSessions(ctx, over(t, st), thread.SessionQuery{}); err != nil || len(got) != 1 {
		t.Fatalf("the failed fork is still stored: %d sessions, %v; want the origin alone", len(got), err)
	}
}

// Fork is a snapshot and is allowed while a turn runs: the fork holds
// what had been appended, and the run is undisturbed.
func TestForkDuringRunningTurn(t *testing.T) {
	ctx := context.Background()
	tool, r := blockingTool()
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "wait"}), wefttest.Say("done")), tool, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	<-r.entered
	f := mustFork(t, ctx, s, mustEntries(t, s)[0].ID)
	if got := contextTexts(f); !equalStrings(got, []string{"go"}) {
		t.Fatalf("mid-turn fork Context = %v, want the prompt alone", got)
	}
	r.open()
	finish(t, turn)
	if got := contextTexts(s); !equalStrings(got, []string{"go", "done"}) {
		t.Fatalf("origin Context = %v", got)
	}
	if got := contextTexts(f); !equalStrings(got, []string{"go"}) {
		t.Fatalf("the fork moved with the original: %v", got)
	}
}

// A revocation holds for the whole session: a grant on the copied part
// that the origin revoked after the fork point is revoked in the fork
// too (a grant_revoked the fork writes), so a fork is no way to bring a
// revoked grant back; a revocation the copy already holds is not written
// twice.
func TestForkCarriesRevocationOffThePath(t *testing.T) {
	ctx := context.Background()
	origin, _ := runAgent()
	s := mustCreate(t, ctx, thread.Memory(), origin)
	if err := grantKeyed(ctx, s, thread.Grant{Tool: "run"}); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	grant := mustLeaf(t, s)
	if err := s.Revoke(ctx, grant); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	revocation := mustLeaf(t, s)
	revocations := func(f *thread.Session) int { return countKind(f, "grant_revoked") }

	forked, ran := runAgent(wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"go test ./...","dir":"/ws/pkg"}`}), wefttest.Say("done"))
	f := mustFork(t, ctx, s, grant)
	if got := revocations(f); got != 1 {
		t.Fatalf("the fork holds %d revocations of the grant, want 1", got)
	}
	mustClose(t, ctx, f)
	f = mustOpen(t, ctx, thread.StorageOf(s), f.Key().ID, forked)
	if _, pend := parkSend(t, ctx, f, "test it"); len(pend) != 1 || len(ran.snapshot()) != 0 {
		t.Fatalf("pending %d, ran %q: the revoked grant decided in the fork", len(pend), ran.snapshot())
	}
	if got := revocations(mustFork(t, ctx, s, revocation)); got != 1 {
		t.Fatalf("a fork past the revocation holds %d revocations, want the copied one", got)
	}
}

// A fork shares no budget with its origin. Decision 3 (J15): a
// use-limited grant does not carry over at all — the fork revokes it, so
// its calls park there whatever uses the origin spent (format 7 carried
// the origin's count and gave the fork the remainder); an unlimited
// grant stays live.
func TestForkCarriesGrantUsesOffThePath(t *testing.T) {
	ctx := context.Background()
	call := wefttest.ToolCalls(wefttest.Call{Name: "run", Args: `{"command":"go test ./...","dir":"/ws/pkg"}`})
	for _, tc := range []struct {
		name    string
		maxUses int
		used    int
		parks   bool
	}{
		{"used up", 1, 1, true},
		{"partly used", 3, 1, true},
		{"unused", 2, 0, true},
		{"unlimited", 0, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var script []wefttest.Step
			for range tc.used {
				script = append(script, call, wefttest.Say("done"))
			}
			origin, ran := runAgent(script...)
			s := mustCreate(t, ctx, thread.Memory(), origin)
			if err := grantKeyed(ctx, s, thread.Grant{Tool: "run", MaxUses: tc.maxUses}); err != nil {
				t.Fatal(err)
			}
			idle(t, ctx, s)
			grant := mustLeaf(t, s)
			for range tc.used {
				settled(t, ctx, s, "test it")
			}
			if len(ran.snapshot()) != tc.used {
				t.Fatalf("the origin ran %d calls, want %d", len(ran.snapshot()), tc.used)
			}
			forked, ranFork := runAgent(call, wefttest.Say("done"))
			f := mustFork(t, ctx, s, grant)
			mustClose(t, ctx, f)
			f = mustOpen(t, ctx, thread.StorageOf(s), f.Key().ID, forked)
			turn, err := f.Send(ctx, core.User("test it"))
			if err != nil {
				t.Fatal(err)
			}
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
			if parked := stateNow(turn) == thread.TurnAwaitingApproval; parked != tc.parks || parked == (len(ranFork.snapshot()) == 1) {
				t.Fatalf("fork outcome %v, ran %v; want parked %v", stateNow(turn), ranFork.snapshot(), tc.parks)
			}
		})
	}
}

// A fork taken while the origin runs a call with effects copies the
// call as the origin's: the fork pins it `unknown` and never runs it —
// no retry, no Reconcile beside the origin's live handler — and nothing
// waits there for a person. Decision 13 replaces format 7's behaviour
// (the fork parked a recovery request and refused its approval while
// the handler ran).
func TestForkDuringARunningCallParksItForAPerson(t *testing.T) {
	for _, c := range []struct {
		name  string
		class core.ToolOption // nil: no class
	}{{"keyed", core.IdempotentByKey()}, {"never", nil}} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			var mu sync.Mutex
			runs, reconciled := 0, 0
			entered := make(chan struct{}, 4)
			release := make(chan struct{})
			var once sync.Once
			let := func() { once.Do(func() { close(release) }) }
			defer let()
			tool := core.Tool("charge", "A side effect.", func(ctx context.Context, _ refundInput) (string, error) {
				mu.Lock()
				runs++
				mu.Unlock()
				entered <- struct{}{}
				<-release
				return "charged", nil
			}, core.NoApproval()).With(c.class, core.Reconcile(func(context.Context, string) (bool, string, error) {
				mu.Lock()
				reconciled++
				mu.Unlock()
				return false, "", nil
			}))
			agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "charge", ID: "c1", Args: `{"order_id":"1"}`}), wefttest.Say("done"), wefttest.Say("done in the fork")), tool, core.Name("test-agent"))
			s := mustCreate(t, ctx, thread.Memory(), agent)
			turn, err := s.Send(ctx, core.User("charge it"))
			if err != nil {
				t.Fatal(err)
			}
			<-entered
			es := mustEntries(t, s)
			f := mustFork(t, ctx, s, es[len(es)-1].ID)
			if p := mustPending(t, f); len(p) != 0 {
				t.Fatalf("fork Pending = %+v, want nothing parked", p)
			}
			r, ok := resultOf(f, "c1")
			if !ok || !r.IsError || !strings.Contains(r.Content, "OUTCOME_UNKNOWN") {
				t.Fatalf("the fork's result for the origin's running call: %+v", r)
			}
			mu.Lock()
			n, rc := runs, reconciled
			mu.Unlock()
			if n != 1 || rc != 0 {
				t.Fatalf("charge ran %d times, Reconcile asked %d times, beside the origin's running handler", n, rc)
			}
			let()
			finish(t, turn)
		})
	}
}

// A fork of a session that requires signed decisions requires them too:
// the flag is the origin's header's and a fork only tightens, so a
// fork is no way around the signed door.
func TestForkInheritsRequireSigned(t *testing.T) {
	ctx := context.Background()
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1"}), wefttest.Say("done"))
	s := mustCreate(t, ctx, thread.Memory(thread.ApproverKeys(testRing(t))), agent, thread.RequireSignedDecisions())
	parkSend(t, ctx, s, "refund it")
	var waitID string
	for _, e := range mustEntries(t, s) {
		if e.Kind == journal.KindWait {
			waitID = e.ID
		}
	}
	f := mustFork(t, ctx, s, waitID)
	if !info(t, context.Background(), f).RequireSignedDecisions {
		t.Fatal("the fork of a signed session does not require signatures")
	}
	if _, err := decideAll(ctx, f, bind(f, approveCall("call_1"))); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Fatalf("unsigned Decide in the fork = %v, want ErrSignatureRequired", err)
	}
	if err := grantKeyed(ctx, f, thread.Grant{Tool: "refund"}); !errors.Is(err, thread.ErrSignatureRequired) {
		t.Fatalf("Grant in the fork = %v, want ErrSignatureRequired", err)
	}
	mustDecideSigned(t, ctx, f, signFor(t, ctx, f, testKey, approveCall("call_1")))
	idle(t, ctx, f)
	if got := ran.snapshot(); len(got) != 1 {
		t.Fatalf("signed approval in the fork: ran %v", got)
	}
}

// A fork's secret comes from its Storage's KeySource, asked for the
// fork's own key_ref with Fork's context: every record of the fork is
// committed under that secret, so the fork's wakes (which ask the same
// source) agree with what Fork wrote.
func TestForkSecretComesFromItsOwnKeyRef(t *testing.T) {
	type ctxKey struct{}
	ctx := context.WithValue(context.Background(), ctxKey{}, "fork-call")
	var mu sync.Mutex
	var asked []string
	src := secrets(func(c context.Context, ref string) ([]byte, error) {
		mu.Lock()
		defer mu.Unlock()
		if v, _ := c.Value(ctxKey{}).(string); v == "fork-call" {
			asked = append(asked, ref)
		}
		return []byte("secret:" + ref), nil
	})
	agent := core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("in the fork")), core.Name("test-agent"))
	s := mustCreate(t, context.Background(), thread.Memory(thread.Keys(src)), agent)
	settled(t, context.Background(), s, "hello")
	idle(t, context.Background(), s)
	f := mustFork(t, ctx, s, mustLeaf(t, s))
	ref := headerOf(t, f).KeyRef
	mu.Lock()
	if !slices.Contains(asked, ref) {
		t.Fatalf("Fork never asked the KeySource for the fork's key_ref %q with its own context (asked %v)", ref, asked)
	}
	mu.Unlock()
	settled(t, ctx, f, "go on")
	if got := contextTexts(f); got[len(got)-1] != "in the fork" {
		t.Fatalf("fork Context = %v", got)
	}
}
