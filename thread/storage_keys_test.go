package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

func fixedSecret(b string) thread.KeySource {
	return secrets(func(context.Context, string) ([]byte, error) { return []byte(b), nil })
}

// An empty secret is refused: the call that needed it fails with
// ErrKeyMismatch, saying "secret", and nothing is written.
func TestEmptySecretIsRefused(t *testing.T) {
	st := thread.Memory(thread.Keys(fixedSecret("")))
	_, err := startNew(context.Background(), st, core.New(wefttest.Script(), core.Name("test-agent")))
	if !errors.Is(err, thread.ErrKeyMismatch) || !strings.Contains(err.Error(), "secret") || strings.Contains(err.Error(), "salt") {
		t.Fatalf("Start under an empty secret = %v, want ErrKeyMismatch naming the secret", err)
	}
	if got, _ := listSessions(context.Background(), st, thread.SessionQuery{}); len(got) != 0 {
		t.Fatalf("a refused Start wrote %d sessions", len(got))
	}
}

// A session is refused under key material other than the one it was
// created under: Start fails with ErrKeyMismatch naming the key_ref and
// writes nothing; the right keys start it.
func TestStartRefusesOtherKeys(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	agent := core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent"))
	derived := over(t, js)
	s := mustCreateManual(t, ctx, derived, agent)
	ref := headerOf(t, s).KeyRef
	k := journal.SessionKey{ID: s.Key().ID}
	before, _ := js.Read(ctx, k, 0, 0)

	other := over(t, js, thread.Keys(fixedSecret("other")))
	_, err := attach(ctx, other, s.Key().ID, agent)
	if !errors.Is(err, thread.ErrKeyMismatch) || !strings.Contains(err.Error(), ref) {
		t.Fatalf("Start under other keys = %v, want ErrKeyMismatch naming %q", err, ref)
	}
	if after, _ := js.Read(ctx, k, 0, 0); len(after) != len(before) {
		t.Fatalf("a refused Start wrote %d records", len(after)-len(before))
	}
	again, err := attach(ctx, over(t, js), s.Key().ID, agent)
	if err != nil {
		t.Fatalf("Start under the derived keys: %v", err)
	}
	_ = closeSession(ctx, again)

	keyed := over(t, js, thread.Keys(fixedSecret("right")))
	ks := mustCreateManual(t, ctx, keyed, agent)
	if s2, err := attachAuto(t, ctx, over(t, js, thread.Keys(fixedSecret("right"))), ks.Key().ID, agent); err != nil {
		t.Fatalf("Start under the right Keys: %v", err)
	} else {
		_ = closeSession(ctx, s2)
	}
	if _, err := attach(ctx, over(t, js), ks.Key().ID, agent); !errors.Is(err, thread.ErrKeyMismatch) {
		t.Fatalf("Start of a keyed session under the derived keys = %v, want ErrKeyMismatch", err)
	}
}

// A wake under key material other than the session's appends nothing
// and fails with ErrKeyMismatch: the Session opened before its source
// changed, and a Host waking the session.
func TestWakeRefusesOtherKeys(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	agent := core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent"))
	var secret atomic.Value
	secret.Store("first")
	src := secrets(func(context.Context, string) ([]byte, error) { return []byte(secret.Load().(string)), nil })
	st := over(t, js, thread.Keys(src))
	s := mustCreateManual(t, ctx, st, agent)
	k := journal.SessionKey{ID: s.Key().ID}
	if _, err := s.Send(ctx, core.User("hello")); err != nil {
		t.Fatal(err)
	}
	before, _ := js.Read(ctx, k, 0, 0)
	secret.Store("changed")
	if err := wakeOnce(ctx, s); !errors.Is(err, thread.ErrKeyMismatch) {
		t.Fatalf("a wake under a changed secret = %v, want ErrKeyMismatch", err)
	}
	if err := workerWake(ctx, over(t, js, thread.Keys(fixedSecret("x"))), k, mustDefine(t, agent)); !errors.Is(err, thread.ErrKeyMismatch) || !errors.Is(err, thread.ErrNotServable) {
		t.Fatalf("Worker.Wake under other keys = %v, want ErrKeyMismatch", err)
	}
	if after, _ := js.Read(ctx, k, 0, 0); len(after) != len(before) {
		t.Fatalf("a refused wake appended %d records", len(after)-len(before))
	}
	secret.Store("first")
	if err := wakeOnce(ctx, s); err != nil {
		t.Fatalf("a wake under the right secret: %v", err)
	}
}

// A child and a fork are each checked against their own key_ref: both
// open under the keys their parent or origin was made under, and are
// refused under others.
func TestChildAndForkKeysAreChecked(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	leaf := thread.Subagent("leaf", "Ask the leaf.", mustDefineAs(t, "leaf-agent", core.New(wefttest.Script(wefttest.Say("leaf answer")))), thread.ToolPolicy(core.NoApproval()))
	top := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "call-leaf", Args: `{"prompt":"q"}`}),
		wefttest.Say("done"),
	), core.Name("top-agent"))
	st := over(t, js, thread.Keys(fixedSecret("right")))
	s := mustCreate(t, ctx, st, top, leaf)
	settled(t, ctx, s, "go")
	idle(t, ctx, s)
	kids := childrenOf(t, ctx, s)
	if len(kids) != 1 {
		t.Fatalf("Children = %v", kids)
	}
	if c, err := openChild(ctx, s, kids[0]); err != nil {
		t.Fatalf("Child under the right keys: %v", err)
	} else {
		_ = closeSession(ctx, c)
	}
	f := mustFork(t, ctx, s, mustLeaf(t, s))
	wrong := over(t, js, thread.Keys(fixedSecret("wrong")))
	if _, err := attach(ctx, wrong, f.Key().ID, top); !errors.Is(err, thread.ErrKeyMismatch) {
		t.Fatalf("Start of the fork under other keys = %v, want ErrKeyMismatch", err)
	}
	if _, err := attach(ctx, wrong, kids[0], core.New(wefttest.Script(), core.Name("leaf-agent"))); !errors.Is(err, thread.ErrKeyMismatch) {
		t.Fatalf("Start of the child under other keys = %v, want ErrKeyMismatch", err)
	}
}

// Every header weft writes records a key check, so one without is
// damaged: Start refuses it.
func TestHeaderWithoutKeyCheckIsDamaged(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	id := thread.NewSessionID()
	if _, err := js.Create(ctx, journal.Header{Format: journal.Format, ID: id, KeyRef: "thread/" + id, IDScheme: journal.IDSchemeI1,
		Ext: map[string]json.RawMessage{"agent": json.RawMessage(`"test-agent"`)}}); err != nil {
		t.Fatal(err)
	}
	_, err := attach(ctx, over(t, js), id, core.New(wefttest.Script(), core.Name("test-agent")))
	if !errors.Is(err, thread.ErrDamaged) || !strings.Contains(err.Error(), "key check") {
		t.Fatalf("Start of a header without a key check = %v, want ErrDamaged", err)
	}
}
