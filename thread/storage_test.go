package thread_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// elsewhere is a journal store that is not in memory, as far as a
// Storage can tell: a third party's.
type elsewhere struct{ journal.Store }

// A Storage outside memory with no key material is refused at
// construction with ErrKeyMismatch, and nothing is opened; Keys or
// InsecureDerivedKeys lets it open. A Storage in memory needs neither.
func TestStorageOutsideMemoryNeedsKeys(t *testing.T) {
	ctx := context.Background()
	agent := core.New(wefttest.Script(), core.Name("test-agent"))
	src := secrets(func(context.Context, string) ([]byte, error) { return []byte("secret"), nil })

	path := filepath.Join(t.TempDir(), "s.db")
	if st, err := thread.SQLite(path); !errors.Is(err, thread.ErrKeyMismatch) || st != nil {
		t.Fatalf("SQLite without Keys = %v, %v; want ErrKeyMismatch", st, err)
	} else if msg := err.Error(); strings.Count(msg, "thread:") != 1 || strings.Contains(msg, "does not match") || !strings.Contains(msg, "InsecureDerivedKeys") {
		t.Fatalf("SQLite without Keys says %q: want one thread: prefix, no mismatch, and what to pass", msg)
	}
	if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("a refused SQLite left the file: %v", err)
	}
	if st, err := thread.NewStorage(elsewhere{memstore.New(time.Now)}); !errors.Is(err, thread.ErrKeyMismatch) || st != nil {
		t.Fatalf("NewStorage of a store outside memory without Keys = %v, %v; want ErrKeyMismatch", st, err)
	}

	opened := map[string]func() (*thread.Storage, error){
		"SQLite+InsecureDerivedKeys": func() (*thread.Storage, error) {
			return thread.SQLite(filepath.Join(t.TempDir(), "a.db"), thread.InsecureDerivedKeys())
		},
		"SQLite+Keys": func() (*thread.Storage, error) {
			return thread.SQLite(filepath.Join(t.TempDir(), "b.db"), thread.Keys(src))
		},
		"NewStorage+InsecureDerivedKeys": func() (*thread.Storage, error) {
			return thread.NewStorage(elsewhere{memstore.New(time.Now)}, thread.InsecureDerivedKeys())
		},
		"NewStorage+Keys": func() (*thread.Storage, error) {
			return thread.NewStorage(elsewhere{memstore.New(time.Now)}, thread.Keys(src))
		},
		"NewStorage(memory)": func() (*thread.Storage, error) { return thread.NewStorage(memstore.New(time.Now)) },
		"Memory":             func() (*thread.Storage, error) { return thread.Memory(), nil },
	}
	for name, open := range opened {
		st, err := open()
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		s, err := startNew(ctx, st, agent)
		if err != nil {
			t.Fatalf("%s: Start: %v", name, err)
		}
		_ = closeSession(ctx, s)
		if err := st.Close(); err != nil {
			t.Fatalf("%s: Close: %v", name, err)
		}
	}
}

// askLog records the key references a KeySource was asked for, with
// the marker each call's context carried.
type askLog struct {
	mu    sync.Mutex
	asked []string
}

type marker struct{}

func (l *askLog) source(fail error) thread.KeySource {
	return secrets(func(ctx context.Context, ref string) ([]byte, error) {
		l.mu.Lock()
		defer l.mu.Unlock()
		m, _ := ctx.Value(marker{}).(string)
		l.asked = append(l.asked, m+" "+ref)
		if fail != nil {
			return nil, fail
		}
		return []byte("secret:" + ref), nil
	})
}

func (l *askLog) has(want string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, a := range l.asked {
		if a == want {
			return true
		}
	}
	return false
}

// The KeySource is asked for the session's own key_ref, with the
// context of the call that needs the secret (Start, a wake); its error
// fails that call, matchably, and nothing is written.
func TestKeySourceGetsTheKeyRefAndTheCallsContext(t *testing.T) {
	js := memstore.New(time.Now)
	var good askLog
	st := over(t, js, thread.Keys(good.source(nil)))
	agent := core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent"))

	ctx := context.WithValue(context.Background(), marker{}, "create")
	s := mustCreateManual(t, ctx, st, agent)
	ref := headerOf(t, s).KeyRef
	if !good.has("create " + ref) {
		t.Fatalf("Start did not ask the KeySource for %q with its context: asked %v", ref, good.asked)
	}
	if _, err := s.Send(context.Background(), core.User("hello")); err != nil {
		t.Fatal(err)
	}
	if err := wakeOnce(context.WithValue(context.Background(), marker{}, "wake"), s); err != nil {
		t.Fatal(err)
	}
	if !good.has("wake " + ref) {
		t.Fatalf("a wake did not ask the KeySource for %q with its context: asked %v", ref, good.asked)
	}

	errKMS := errors.New("kms unavailable")
	var bad askLog
	failing := over(t, js, thread.Keys(bad.source(errKMS)))
	if _, err := startNew(context.Background(), failing, agent); !errors.Is(err, errKMS) {
		t.Fatalf("Start under a failing KeySource = %v, want its error", err)
	}
	if got, err := listSessions(context.Background(), failing, thread.SessionQuery{}); err != nil || len(got) != 1 {
		t.Fatalf("a refused Start wrote a session: List = %d, %v", len(got), err)
	}
	if _, err := attach(context.WithValue(context.Background(), marker{}, "open"), failing, s.Key().ID, agent); !errors.Is(err, errKMS) {
		t.Fatalf("Start under a failing KeySource = %v, want its error", err)
	}
	if !bad.has("open " + ref) {
		t.Fatalf("the failing Start did not ask for %q with its context: asked %v", ref, bad.asked)
	}
	// A source that fails once the session is open fails its wake.
	var down atomic.Bool
	flaky := over(t, js, thread.Keys(secrets(func(ctx context.Context, ref string) ([]byte, error) {
		if down.Load() {
			return nil, errKMS
		}
		return []byte("secret:" + ref), nil
	})))
	other, err := attach(context.Background(), flaky, s.Key().ID, agent)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = closeSession(context.Background(), other) }()
	if _, err := other.Send(context.Background(), core.User("again")); err != nil {
		t.Fatal(err)
	}
	down.Store(true)
	if err := wakeOnce(context.Background(), other); !errors.Is(err, errKMS) {
		t.Fatalf("a wake under a failing KeySource = %v, want its error", err)
	}
}

// WithClock is the store's clock and the engine's for Memory and
// SQLite: records are stamped by it and the cache's idle sweep waits on
// it. With NewStorage the store keeps its own clock and WithClock is the
// engine's only.
func TestWithClockMovesStoreAndEngine(t *testing.T) {
	ctx := context.Background()
	storeAt := time.Date(2030, 5, 5, 5, 5, 5, 0, time.UTC)
	for _, c := range []struct {
		name  string
		open  func(clk *threadtest.Clock) *thread.Storage
		stamp func(clk *threadtest.Clock) time.Time // the time records carry
	}{
		{"memory", func(clk *threadtest.Clock) *thread.Storage { return thread.Memory(thread.WithClock(clk)) }, (*threadtest.Clock).Now},
		{"sqlite", func(clk *threadtest.Clock) *thread.Storage {
			st, err := thread.SQLite(filepath.Join(t.TempDir(), "s.db"), thread.InsecureDerivedKeys(), thread.WithClock(clk))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = st.Close() })
			return st
		}, (*threadtest.Clock).Now},
		{"NewStorage", func(clk *threadtest.Clock) *thread.Storage {
			return over(t, elsewhere{memstore.New(func() time.Time { return storeAt })}, thread.WithClock(clk))
		}, func(*threadtest.Clock) time.Time { return storeAt }},
	} {
		t.Run(c.name, func(t *testing.T) {
			clk := newFakeClock()
			st := c.open(clk)
			s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
			if err := s.AddRecord(ctx, "note", nil); err != nil {
				t.Fatal(err)
			}
			if err := wakeOnce(ctx, s); err != nil {
				t.Fatal(err)
			}
			es := mustEntries(t, s)
			if len(es) == 0 {
				t.Fatal("no records")
			}
			for _, e := range es {
				if want := c.stamp(clk); !e.At.Equal(want) {
					t.Fatalf("record %s at %v, want %v", e.Kind, e.At, want)
				}
			}
			waitTimer(t, clk, clk.Now().Add(5*time.Minute)) // the cache's idle sweep, at the default CacheIdleTTL
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// SQLite refuses a path that names no file and says what to use.
func TestSQLiteRefusesNoFile(t *testing.T) {
	for _, path := range []string{"", ":memory:"} {
		if _, err := thread.SQLite(path, thread.InsecureDerivedKeys()); !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), "thread.Memory") {
			t.Errorf("SQLite(%q): %v", path, err)
		}
	}
}
