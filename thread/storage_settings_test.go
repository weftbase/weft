package thread_test

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// A signed decision is verified with the Storage's ApproverKeys: a
// session opened with no keyring of its own takes it, and so does a
// second process (a second Storage over the same store with the same
// keys), which decides the call the first one parked. A Storage without
// ApproverKeys refuses the signed decision with ErrBadSignature and
// records nothing.
func TestApproverKeysVerifySignedDecisions(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	first := over(t, js, thread.ApproverKeys(testRing(t)))
	second := over(t, js, thread.ApproverKeys(testRing(t)))
	none := over(t, js)
	agent, ran := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "call_1", Args: `{"order_id":"1"}`}), wefttest.Say("signed and run"))
	s := mustCreate(t, ctx, first, agent)
	_, pend := parkSend(t, ctx, s, "refund it")
	idle(t, ctx, s)
	r, err := requestFor(ctx, s, "call_1")
	if err != nil {
		t.Fatal(err)
	}
	sd, err := testKey.Sign(r, core.ApproveToolCall("call_1"))
	if err != nil {
		t.Fatal(err)
	}

	bare := mustOpenManual(t, ctx, none, s.Key().ID, agent)
	if r2, err := requestFor(ctx, bare, "call_1"); err != nil || r2.ID != r.ID {
		t.Fatalf("the approval on a Storage without ApproverKeys = %+v, %v; want the same one", r2, err)
	}
	if _, err := submitSigned(ctx, bare, sd); !errors.Is(err, thread.ErrBadSignature) {
		t.Fatalf("DecideSigned on a Storage without ApproverKeys = %v, want ErrBadSignature", err)
	}
	if n := countKind(s, journal.KindDecision); n != 0 || len(mustPending(t, s)) != 1 {
		t.Fatalf("a refused signed decision recorded %d decisions, pending %d", n, len(mustPending(t, s)))
	}

	other := mustOpen(t, ctx, second, s.Key().ID, agent)
	finish(t, mustDecideSigned(t, ctx, other, sd))
	if got := ran.snapshot(); len(got) != 1 || !got[0] {
		t.Fatalf("the call approved by a signature through a second Storage ran %v", got)
	}
	if len(pend) != 1 || countKind(s, journal.KindDecision) != 1 {
		t.Fatalf("pending at the park %d, decisions recorded %d; want 1 and 1", len(pend), countKind(s, journal.KindDecision))
	}
}

// LeaseTTL on the Storage is the lease of every wake of its sessions: a
// wake's lease runs out that long after its claim on the store's clock.
// Without it the lease is DefaultLeaseTTL.
func TestLeaseTTLIsTheStoragesLease(t *testing.T) {
	ctx := context.Background()
	for _, c := range []struct {
		name string
		opts []thread.StorageOption
		want time.Duration
	}{
		{"set", []thread.StorageOption{thread.LeaseTTL(7 * time.Minute)}, 7 * time.Minute},
		{"default", nil, thread.DefaultLeaseTTL},
		{"zero keeps the default", []thread.StorageOption{thread.LeaseTTL(0)}, thread.DefaultLeaseTTL},
	} {
		t.Run(c.name, func(t *testing.T) {
			clock := newFakeClock()
			js := memstore.New(clock.Now)
			st := over(t, js, append([]thread.StorageOption{thread.WithClock(clock)}, c.opts...)...)
			tool, rel := blockingTool()
			s := mustCreate(t, ctx, st, core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "wait", Args: wefttest.Args(struct{}{})}),
				wefttest.Say("done"),
			), tool, core.Name("test-agent")))
			t.Cleanup(rel.open)
			turn, err := s.Send(ctx, core.User("hold the lease"))
			if err != nil {
				t.Fatal(err)
			}
			within(t, rel.entered, 10*time.Second, "entry into the blocking tool")
			stat, err := js.Stat(ctx, s.Key())
			if err != nil {
				t.Fatal(err)
			}
			if stat.Holder == "" || !stat.LeaseUntil.Equal(clock.Now().Add(c.want)) {
				t.Fatalf("lease held by %q until %v, want a holder until %v", stat.Holder, stat.LeaseUntil, clock.Now().Add(c.want))
			}
			rel.open()
			if _, err := wait(t, turn); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// A LeaseTTL the store cannot hold (under a millisecond) is refused when
// the Storage is built: NewStorage and SQLite return an error matching
// ErrBadInput, Memory panics.
func TestLeaseTTLIsCheckedAtConstruction(t *testing.T) {
	bad := thread.LeaseTTL(500 * time.Microsecond)
	if _, err := thread.NewStorage(memstore.New(time.Now), bad); !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("NewStorage with a sub-millisecond LeaseTTL = %v, want ErrBadInput", err)
	}
	if _, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.InsecureDerivedKeys(), bad); !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("SQLite with a sub-millisecond LeaseTTL = %v, want ErrBadInput", err)
	}
	func() {
		defer func() {
			if recover() == nil {
				t.Error("Memory with a sub-millisecond LeaseTTL did not panic")
			}
		}()
		thread.Memory(bad)
	}()
}

// The keyring, the lease TTL and the clock are the Storage's: no
// DefineOption constructor of the package is named WithKeyring,
// LeaseTTL or Clock, and ApproverKeys, LeaseTTL and WithClock return a
// StorageOption.
func TestStorageSettingsAreNoDefineOptions(t *testing.T) {
	fset := token.NewFileSet()
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	results := map[string]string{} // exported func name → its result type
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		af, err := parser.ParseFile(fset, f, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range af.Decls {
			fd, ok := d.(*ast.FuncDecl)
			if !ok || fd.Recv != nil || !fd.Name.IsExported() || fd.Type.Results == nil || len(fd.Type.Results.List) != 1 {
				continue
			}
			if id, ok := fd.Type.Results.List[0].Type.(*ast.Ident); ok {
				results[fd.Name.Name] = id.Name
			}
		}
	}
	for _, name := range []string{"WithKeyring", "LeaseTTL", "Clock"} {
		if results[name] == "DefineOption" {
			t.Errorf("%s is a DefineOption, want none", name)
		}
	}
	if _, ok := results["WithKeyring"]; ok {
		t.Error("WithKeyring is still declared; ApproverKeys replaces it")
	}
	for _, name := range []string{"ApproverKeys", "LeaseTTL", "WithClock"} {
		if results[name] != "StorageOption" {
			t.Errorf("%s returns %q, want StorageOption", name, results[name])
		}
	}
}

// Session.Key is the key the session was created or opened under, its
// namespace included.
func TestSessionKeyIsItsKey(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	agent := core.New(wefttest.Script(), core.Name("test-agent"))
	s := mustCreateAt(t, ctx, st, thread.SessionKey{Namespace: "tenant-a", ID: "s1"}, agent)
	want := thread.SessionKey{Namespace: "tenant-a", ID: "s1"}
	if got := s.Key(); got != want {
		t.Fatalf("created session's Key() = %v, want %v", got, want)
	}
	o := mustOpenAt(t, ctx, st, want, agent)
	if got := o.Key(); got != want {
		t.Fatalf("opened session's Key() = %v, want %v", got, want)
	}
	plain := mustCreate(t, ctx, st, agent)
	if k := plain.Key(); k.Namespace != "" || k.ID == "" {
		t.Fatalf("a session created with no namespace has Key() %v", k)
	}
}
