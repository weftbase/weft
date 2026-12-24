package thread_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
	"github.com/weftbase/weft/thread"
)

// kms is a KeySource that keeps one secret per key reference and
// destroys it on request: a destroyed reference has no secret any more,
// unless remint is set, when it gets a new secret (a source that mints
// one for any reference it does not hold). Each Destroy records its key
// reference and runs onDestroy first; while failDestroy is set, Destroy
// returns it and destroys nothing; with ctxBound set, a Destroy whose
// ctx can end answers only once ctx has ended, with ctx's error, as a
// key service reached over the network that answers past the caller's
// deadline does. tries counts every call.
type kms struct {
	mu          sync.Mutex
	secrets     map[string][]byte
	destroyed   []string
	remint      bool
	failDestroy error
	ctxBound    bool
	destroys    int
	onDestroy   func(keyRef string)
}

func newKMS() *kms { return &kms{secrets: map[string][]byte{}} }

func (k *kms) Secret(_ context.Context, keyRef string) ([]byte, error) {
	k.mu.Lock()
	defer k.mu.Unlock()
	gen := 0
	for _, d := range k.destroyed {
		if d == keyRef {
			if !k.remint {
				return nil, fmt.Errorf("key %q destroyed", keyRef)
			}
			gen++
		}
	}
	s, ok := k.secrets[keyRef]
	if !ok {
		s = fmt.Appendf(nil, "secret of %s #%d", keyRef, gen)
		k.secrets[keyRef] = s
	}
	return s, nil
}

func (k *kms) Destroy(ctx context.Context, keyRef string) error {
	if k.onDestroy != nil {
		k.onDestroy(keyRef)
	}
	k.mu.Lock()
	bound := k.ctxBound
	k.mu.Unlock()
	if done := ctx.Done(); bound && done != nil {
		<-done
	}
	k.mu.Lock()
	defer k.mu.Unlock()
	k.destroys++
	if k.failDestroy != nil {
		return k.failDestroy
	}
	if err := ctx.Err(); err != nil && k.ctxBound {
		return err
	}
	delete(k.secrets, keyRef)
	k.destroyed = append(k.destroyed, keyRef)
	return nil
}

// tries is the number of Destroy calls, failed ones included.
func (k *kms) tries() int {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.destroys
}

func (k *kms) calls() []string {
	k.mu.Lock()
	defer k.mu.Unlock()
	return append([]string(nil), k.destroyed...)
}

var _ thread.KeyDestroyer = (*kms)(nil)

// parentWithChild creates a session whose turn starts one pool child,
// runs it to its end, and returns the parent's key and the child's.
func parentWithChild(t *testing.T, ctx context.Context, st *thread.Storage) (parent, child thread.SessionKey) {
	t.Helper()
	leaf := thread.Subagent("leaf", "Ask the leaf.", mustDefineAs(t, "leaf", core.New(wefttest.Script(wefttest.Say("secret leaf answer")))), thread.ToolPolicy(core.NoApproval()))
	top := core.New(wefttest.Script(
		wefttest.ToolCalls(wefttest.Call{Name: "leaf", ID: "call-leaf", Args: `{"prompt":"secret question"}`}),
		wefttest.Say("done"),
	), core.Name("test-agent"))
	s := mustCreate(t, ctx, st, top, leaf)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	kids := childrenOf(t, ctx, s)
	if len(kids) != 1 {
		t.Fatalf("Children = %v", kids)
	}
	mustClose(t, ctx, s)
	return thread.SessionKey{ID: s.Key().ID}, thread.SessionKey{ID: kids[0]}
}

// keyRefOf is the key reference session k's header names.
func keyRefOf(t *testing.T, st *thread.Storage, k thread.SessionKey) string {
	t.Helper()
	h, err := journal.ReadHeader(context.Background(), thread.JournalOf(st), k)
	if err != nil {
		t.Fatal(err)
	}
	return h.KeyRef
}

// keyedBackends are a Memory and a SQLite Storage over src.
func keyedBackends(t *testing.T, src thread.KeySource, test func(t *testing.T, st *thread.Storage)) {
	t.Run("memory", func(t *testing.T) { test(t, thread.Memory(thread.Keys(src))) })
	t.Run("sqlite", func(t *testing.T) {
		st, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.Keys(src))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		test(t, st)
	})
}

// Erase of a parent erases it and its child, then destroys the parent's
// secret, once, after the content is gone (the child's derives from it);
// a repeat erases nothing more and destroys again, without the secret.
func TestEraseDestroysTheSecret(t *testing.T) {
	for _, name := range []string{"memory", "sqlite"} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			src := newKMS()
			st := thread.Memory(thread.Keys(src))
			if name == "sqlite" {
				var err error
				if st, err = thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.Keys(src)); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = st.Close() })
			}
			parent, child := parentWithChild(t, ctx, st)
			ref := keyRefOf(t, st, parent)
			src.onDestroy = func(string) {
				for _, k := range []thread.SessionKey{parent, child} {
					if stat, err := thread.JournalOf(st).Stat(ctx, k); err != nil || stat.Status != journal.StatusErased {
						t.Errorf("Destroy ran before %s was erased: %+v, %v", k.ID, stat, err)
					}
				}
			}
			if err := st.Session(parent).Erase(ctx, "op1"); err != nil {
				t.Fatalf("Erase: %v", err)
			}
			if got := src.calls(); len(got) != 1 || got[0] != ref {
				t.Fatalf("Destroy calls = %q, want one for the parent's %q", got, ref)
			}
			erased(t, ctx, st, parent, "op1")
			erased(t, ctx, st, child, "op1")

			// The secret is gone now: a repeat needs none.
			if err := st.Session(parent).Erase(ctx, "op1"); err != nil {
				t.Fatalf("Erase again: %v", err)
			}
			if got := src.calls(); len(got) != 2 || got[1] != ref {
				t.Errorf("Destroy calls after a repeat = %q", got)
			}
		})
	}
}

// secretsOnly is a KeySource with no Destroy.
type secretsOnly struct{}

func (secretsOnly) Secret(_ context.Context, keyRef string) ([]byte, error) {
	return []byte("master-derived " + keyRef), nil
}

// A source that cannot destroy, and a child erased on its own under a
// KeySource: the content is erased and Erase says the secret is not
// destroyed (ErrKeyNotDestroyed). The derived keys are
// TestEraseWhereNoSecretExists.
func TestEraseKeyNotDestroyed(t *testing.T) {
	t.Run("source without Destroy", func(t *testing.T) {
		keyedBackends(t, secretsOnly{}, func(t *testing.T, st *thread.Storage) {
			ctx := context.Background()
			s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
			exampleTalk(s, "hello")
			k := thread.SessionKey{ID: s.Key().ID}
			if err := st.Session(k).Erase(ctx, "op1"); !errors.Is(err, thread.ErrKeyNotDestroyed) {
				t.Fatalf("Erase = %v, want ErrKeyNotDestroyed", err)
			}
			erased(t, ctx, st, k, "op1")
		})
	})
	t.Run("child alone", func(t *testing.T) {
		src := newKMS()
		ctx := context.Background()
		st := thread.Memory(thread.Keys(src))
		_, child := parentWithChild(t, ctx, st)
		if err := st.Session(child).Erase(ctx, "op1"); !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Fatalf("Erase of a child = %v, want ErrKeyNotDestroyed", err)
		}
		erased(t, ctx, st, child, "op1")
		if got := src.calls(); len(got) != 0 {
			t.Errorf("Destroy calls = %q, want none: the child's secret is its parent's", got)
		}
	})
}

// A Storage holding other secrets than the session was created under
// still erases it: Erase reads no secret.
func TestEraseUnderWrongKeys(t *testing.T) {
	ctx := context.Background()
	path := filepath.Join(t.TempDir(), "s.db")
	a, err := thread.SQLite(path, thread.Keys(newKMS()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = a.Close() })
	s := mustCreate(t, ctx, a, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	k := thread.SessionKey{ID: s.Key().ID}
	ref := keyRefOf(t, a, k)

	other := newKMS()
	other.secrets[ref] = []byte("not the secret the session was created under")
	b, err := thread.SQLite(path, thread.Keys(other))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	if _, err := attach(ctx, b, k.ID, core.New(wefttest.Script(), core.Name("test-agent"))); !errors.Is(err, thread.ErrKeyMismatch) {
		t.Fatalf("Start under the other keys = %v, want ErrKeyMismatch", err)
	}
	if err := b.Session(k).Erase(ctx, "op1"); err != nil {
		t.Fatalf("Erase under the other keys: %v", err)
	}
	erased(t, ctx, b, k, "op1")
	if got := other.calls(); len(got) != 1 || got[0] != ref {
		t.Errorf("Destroy calls = %q, want %q", got, ref)
	}
}

// flakyLog is a SQLite store whose Erase and Delete report the erasure
// incomplete a number of times, as they do while a reader keeps the
// write-ahead log in use.
type flakyLog struct {
	*sqlitestore.Store
	mu    sync.Mutex
	fails int
	calls int
}

func (f *flakyLog) log(err error) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.calls++; err == nil && f.calls <= f.fails {
		return fmt.Errorf("%w: a reader kept the log in use", sqlitestore.ErrErasureIncomplete)
	}
	return err
}

func (f *flakyLog) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	seq, at, err := f.Store.Erase(ctx, k, r)
	return seq, at, f.log(err)
}

func (f *flakyLog) Delete(ctx context.Context, k journal.SessionKey) error {
	return f.log(f.Store.Delete(ctx, k))
}

// firedClock is a LocalClock whose timers have always fired: a wait on
// it ends at once.
type firedClock struct{}

func (firedClock) Now() time.Time { return time.Date(2026, 10, 1, 12, 0, 0, 0, time.UTC) }

func (firedClock) TimerAt(at time.Time) thread.Timer {
	ch := make(chan time.Time, 1)
	ch <- at
	return firedTimer(ch)
}

type firedTimer chan time.Time

func (t firedTimer) C() <-chan time.Time { return t }
func (firedTimer) Stop() bool            { return false }

// On SQLite, Erase and Delete try until the write-ahead log holds none
// of the removed bytes.
func TestEraseCheckpointsUntilClean(t *testing.T) {
	ctx := context.Background()
	for _, verb := range []string{"erase", "delete"} {
		t.Run(verb, func(t *testing.T) {
			js, err := sqlitestore.Open(filepath.Join(t.TempDir(), "s.db"), time.Now)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = js.Close() })
			f := &flakyLog{Store: js, fails: 3}
			st, err := thread.NewStorage(f, thread.Keys(newKMS()), thread.WithClock(firedClock{}))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
			exampleTalk(s, "hello")
			k := thread.SessionKey{ID: s.Key().ID}
			if verb == "erase" {
				err = st.Session(k).Erase(ctx, "op1")
			} else {
				err = st.Session(k).Delete(ctx)
			}
			if err != nil {
				t.Fatalf("%s: %v", verb, err)
			}
			if f.calls != 4 {
				t.Errorf("store calls = %d, want 4 (3 incomplete, then clean)", f.calls)
			}
			if verb == "erase" {
				erased(t, ctx, st, k, "op1")
			}
		})
	}
}

// A reader that holds the write-ahead log keeps the erasure incomplete:
// when ctx ends first, Erase returns ErrErasureIncomplete, the content
// erased and the secret destroyed; a repeat once the reader is gone ends
// clean.
func TestEraseIncompleteUnderReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "s.db")
	st, err := thread.SQLite(path, thread.Keys(newKMS()))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	s := mustCreate(t, context.Background(), st, core.New(wefttest.Script(wefttest.Say("secret")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	k := thread.SessionKey{ID: s.Key().ID}
	release := holdLog(t, path)
	// Long enough for the erasure itself on a slow disk: a deadline that
	// passes before it commits is a plain deadline error.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	err = st.Session(k).Erase(ctx, "op1")
	if !errors.Is(err, thread.ErrErasureIncomplete) || !errors.Is(err, sqlitestore.ErrErasureIncomplete) {
		t.Fatalf("Erase under a reader = %v, want ErrErasureIncomplete", err)
	}
	if errors.Is(err, thread.ErrKeyNotDestroyed) {
		t.Errorf("Erase = %v: the secret was destroyed", err)
	}
	erased(t, context.Background(), st, k, "op1")
	release()
	if err := st.Session(k).Erase(context.Background(), "op1"); err != nil {
		t.Fatalf("Erase once the reader is gone: %v", err)
	}
}

// Export then Import moves a session to another store whole: the same
// key and the same journal (head hash). An existing key is ErrExists; a
// closed Storage imports nothing.
func TestStorageExportImport(t *testing.T) {
	ctx := context.Background()
	src := thread.Memory()
	s := mustCreateAt(t, ctx, src, thread.SessionKey{Namespace: "tenant-a", ID: thread.NewSessionID()}, core.New(wefttest.Script(wefttest.Say("an answer")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	k := thread.SessionKey{Namespace: "tenant-a", ID: s.Key().ID}
	var buf bytes.Buffer
	if err := src.Session(k).Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	export := buf.Bytes()

	dst := openSQLite(t, filepath.Join(t.TempDir(), "s.db"))
	got, err := dst.Import(ctx, bytes.NewReader(export))
	if err != nil || got != k {
		t.Fatalf("Import = %v, %v; want %v", got, err, k)
	}
	a, err := thread.JournalOf(src).Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	b, err := thread.JournalOf(dst).Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	if a.HeadSeq != b.HeadSeq || a.HeadHash != b.HeadHash || a.HeadSeq == 0 {
		t.Errorf("imported head %d %s, want %d %s", b.HeadSeq, b.HeadHash, a.HeadSeq, a.HeadHash)
	}
	var again bytes.Buffer
	if err := dst.Session(k).Export(ctx, &again); err != nil || !bytes.Equal(again.Bytes(), export) {
		t.Errorf("export of the import differs (%v)", err)
	}

	if _, err := dst.Import(ctx, bytes.NewReader(export)); !errors.Is(err, thread.ErrExists) {
		t.Errorf("Import of an existing key = %v, want ErrExists", err)
	}
	if err := src.Session(thread.SessionKey{ID: "missing"}).Export(ctx, &bytes.Buffer{}); !errors.Is(err, thread.ErrNotFound) {
		t.Errorf("Export of a missing session = %v, want ErrNotFound", err)
	}
	closed := thread.Memory()
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := closed.Import(ctx, bytes.NewReader(export)); !errors.Is(err, thread.ErrClosed) {
		t.Errorf("Import through a closed Storage = %v, want ErrClosed", err)
	}
	if err := closed.Session(k).Export(ctx, &bytes.Buffer{}); !errors.Is(err, thread.ErrClosed) {
		t.Errorf("Export through a closed Storage = %v, want ErrClosed", err)
	}
}

// An export cut short or changed is refused by Import, and nothing is
// stored.
func TestStorageImportRefusesDamagedExports(t *testing.T) {
	ctx := context.Background()
	src := thread.Memory()
	s := mustCreate(t, ctx, src, core.New(wefttest.Script(wefttest.Say("an answer")), core.Name("test-agent")))
	exampleTalk(s, "hello")
	var buf bytes.Buffer
	if err := src.Session(thread.SessionKey{ID: s.Key().ID}).Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	export := buf.Bytes()
	lines := bytes.SplitAfter(export, []byte("\n"))
	if len(lines) < 4 {
		t.Fatalf("export of %d lines", len(lines))
	}
	// The second record line with the first digit of its prev hash changed.
	tampered := bytes.Clone(export)
	at := len(lines[0]) + len(lines[1]) + bytes.Index(lines[2], []byte(`"prev":"h1:`)) + len(`"prev":"h1:`)
	if tampered[at] == 'a' {
		tampered[at] = 'b'
	} else {
		tampered[at] = 'a'
	}
	for _, c := range []struct {
		name string
		in   []byte
		want error
	}{
		{"truncated", export[:len(export)-len(lines[len(lines)-2])/2-1], thread.ErrDamaged},
		{"tampered", tampered, thread.ErrDamaged},
	} {
		t.Run(c.name, func(t *testing.T) {
			dst := thread.Memory()
			if _, err := dst.Import(ctx, bytes.NewReader(c.in)); !errors.Is(err, c.want) {
				t.Fatalf("Import = %v, want %v", err, c.want)
			}
			if got, err := listSessions(ctx, dst, thread.SessionQuery{}); err != nil || len(got) != 0 {
				t.Errorf("a refused Import stored %d sessions (%v)", len(got), err)
			}
		})
	}
}
