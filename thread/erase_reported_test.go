package thread_test

import (
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// An erased session reads as erased after Erase destroyed its secret:
// Start fails with ErrErased, not with the KeySource's refusal or a key
// mismatch, and a Worker's wake acknowledges it, whether the source
// refuses a destroyed reference or mints a new secret for it.
func TestErasedSessionReadsErasedAfterTheSecretIsDestroyed(t *testing.T) {
	for _, remint := range []bool{false, true} {
		t.Run(fmt.Sprintf("remint=%v", remint), func(t *testing.T) {
			src := newKMS()
			src.remint = remint
			keyedBackends(t, src, func(t *testing.T, st *thread.Storage) {
				ctx := context.Background()
				s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
				exampleTalk(s, "hello")
				k := thread.SessionKey{ID: s.Key().ID}
				if err := st.Session(k).Erase(ctx, "op1"); err != nil {
					t.Fatalf("Erase: %v", err)
				}
				if _, err := attach(ctx, st, k.ID, core.New(wefttest.Script(), core.Name("test-agent"))); !errors.Is(err, thread.ErrErased) {
					t.Errorf("Start after Erase = %v, want ErrErased", err)
				}
				mustClose(t, ctx, s) // the Run is gone: a worker process wakes the key
				if err := wakeOnce(ctx, s); err != nil {
					t.Errorf("a Worker's Wake after Erase = %v, want an acknowledgement", err)
				}
			})
		})
	}
}

// Where no secret exists outside the process (a memory Storage without
// Keys), Erase has none to destroy and returns nil, for a child erased
// alone too. A persistent Storage on the derived keys keeps a derivable
// secret: Erase says so.
func TestEraseWhereNoSecretExists(t *testing.T) {
	ctx := context.Background()
	t.Run("memory", func(t *testing.T) {
		st := thread.Memory()
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
		exampleTalk(s, "hello")
		k := thread.SessionKey{ID: s.Key().ID}
		if err := st.Session(k).Erase(ctx, "op1"); err != nil {
			t.Fatalf("Erase = %v, want nil", err)
		}
		erased(t, ctx, st, k, "op1")
	})
	t.Run("memory store through NewStorage", func(t *testing.T) {
		st, err := thread.NewStorage(memstore.New(firedClock{}.Now))
		if err != nil {
			t.Fatal(err)
		}
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
		exampleTalk(s, "hello")
		if err := st.Session(thread.SessionKey{ID: s.Key().ID}).Erase(ctx, "op1"); err != nil {
			t.Fatalf("Erase = %v, want nil", err)
		}
	})
	t.Run("memory child alone", func(t *testing.T) {
		st := thread.Memory()
		_, child := parentWithChild(t, ctx, st)
		if err := st.Session(child).Erase(ctx, "op1"); err != nil {
			t.Fatalf("Erase of a child = %v, want nil", err)
		}
		erased(t, ctx, st, child, "op1")
	})
	t.Run("sqlite derived keys", func(t *testing.T) {
		st := openSQLite(t, filepath.Join(t.TempDir(), "s.db"))
		s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
		exampleTalk(s, "hello")
		k := thread.SessionKey{ID: s.Key().ID}
		if err := st.Session(k).Erase(ctx, "op1"); !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Fatalf("Erase = %v, want ErrKeyNotDestroyed", err)
		}
		erased(t, ctx, st, k, "op1")
	})
}

// A Destroy that fails: Erase wraps ErrKeyNotDestroyed and the source's
// error, the content erased; a repeat succeeds once Destroy does.
func TestEraseDestroyFails(t *testing.T) {
	ctx := context.Background()
	src := newKMS()
	kmsDown := errors.New("kms unavailable")
	st := thread.Memory(thread.Keys(src))
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	k := thread.SessionKey{ID: s.Key().ID}
	src.failDestroy = kmsDown
	if err := st.Session(k).Erase(ctx, "op1"); !errors.Is(err, thread.ErrKeyNotDestroyed) || !errors.Is(err, kmsDown) {
		t.Fatalf("Erase under a failing Destroy = %v, want ErrKeyNotDestroyed and the source's error", err)
	}
	erased(t, ctx, st, k, "op1")
	src.failDestroy = nil
	if err := st.Session(k).Erase(ctx, "op1"); err != nil {
		t.Fatalf("Erase once Destroy works = %v, want nil", err)
	}
	if got := src.calls(); len(got) != 1 {
		t.Errorf("destroyed = %q, want one key", got)
	}
}

// A Start under keys that fail reads as one chain under one
// "thread:" prefix, never "thread: thread:".
func TestKeyringErrorTexts(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(firedClock{}.Now)
	st := over(t, js)
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	agent := core.New(wefttest.Script(), core.Name("test-agent"))

	empty := over(t, js, thread.Keys(fixedSecret("")))
	_, err := attach(ctx, empty, s.Key().ID, agent)
	want := fmt.Sprintf(`thread: start of %q: key material does not match: key_ref %q: the KeySource returned an empty secret`, s.Key().ID, keyRefOf(t, st, thread.SessionKey{ID: s.Key().ID}))
	if err == nil || err.Error() != want {
		t.Errorf("Start under an empty secret:\n got %v\nwant %s", err, want)
	}

	down := over(t, js, thread.Keys(secrets(func(context.Context, string) ([]byte, error) { return nil, errors.New("kms unavailable") })))
	_, err = attach(ctx, down, s.Key().ID, agent)
	want = fmt.Sprintf(`thread: start of %q: key material of %q: kms unavailable`, s.Key().ID, keyRefOf(t, st, thread.SessionKey{ID: s.Key().ID}))
	if err == nil || err.Error() != want {
		t.Errorf("Start under a failing KeySource:\n got %v\nwant %s", err, want)
	}
	if err != nil && strings.Contains(err.Error(), "thread: thread:") {
		t.Errorf("doubled prefix: %v", err)
	}
}
