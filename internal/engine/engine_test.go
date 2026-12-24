package engine_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

var (
	ctx  = context.Background()
	et0  = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	salt = []byte("engine-test-salt")
	ttl  = 30 * time.Second
)

// wakeStore is a store with the wake index, as both phase-A backends are.
type wakeStore interface {
	journal.Store
	journal.Wakes
}

type env struct {
	t *testing.T
	// store is raw read through a Views (NewViews), as a host holds it.
	store journal.Store
	// handle opens another handle on the same backing store, read
	// through a Views of its own: a second host (SQLite: a new connection
	// pool on the file; memory: the store).
	handle func() journal.Store
	// rawHandle is handle with no Views.
	rawHandle func() wakeStore
	// raw is the store under store's Views.
	raw wakeStore
	clk *ManualClock
	// skew is added to clk on the store's clock only (ns).
	skew  atomic.Int64
	k     journal.SessionKey
	world *World
	n     int
	file  string // the SQLite database file; "" on memory
	// tail is foldTail's state and the head it folded to, and the
	// records it folds first without reading them (base: a park's).
	tail struct {
		st   *State
		head uint64
		base []journal.StoredRecord
	}
}

// backends are the stores the engine tests run on when a row is named
// "on every store".
var backends = []string{"memory", "sqlite"}

func newEnv(t *testing.T) *env { return newEnvOn(t, "sqlite") }

// newEnvOn is newEnv on the named backend.
func newEnvOn(t *testing.T, backend string) *env {
	t.Helper()
	e := storeEnv(t, backend, et0, nil)
	ext, err := HeaderExt(testAgent, salt, "key1", e.clk.Now(), "")
	if err != nil {
		t.Fatal(err)
	}
	h, err := e.store.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1, Ext: ext})
	if err != nil {
		t.Fatal(err)
	}
	e.k = journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	return e
}

// storeEnv is an env on a new store of the named backend, its clock at
// at. A sqlite store opens on the files of db (by suffix of the database
// file's name: "", "-wal") when it is not nil, and on a new file holding
// no session otherwise; a memory store is always new.
func storeEnv(t *testing.T, backend string, at time.Time, db map[string][]byte) *env {
	t.Helper()
	e := &env{t: t, clk: NewManualClock(at), world: NewWorld()}
	now := func() time.Time { return e.clk.Now().Add(time.Duration(e.skew.Load())) }
	switch backend {
	case "memory":
		s := memstore.New(now)
		e.rawHandle = func() wakeStore { return s }
	case "sqlite":
		file := filepath.Join(t.TempDir(), "j.db")
		for suffix, b := range db {
			if err := os.WriteFile(file+suffix, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		e.file = file
		e.rawHandle = func() wakeStore {
			s, err := sqlitestore.Open(file, now)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = s.Close() })
			return s
		}
	default:
		t.Fatalf("no backend %q", backend)
	}
	e.raw = e.rawHandle()
	e.store = views(t, e.raw)
	e.handle = func() journal.Store { return views(t, e.rawHandle()) }
	return e
}

// views is a Views on s, closed when t ends: its idle sweep, a timer of
// the Views' idle TTL (minutes), would otherwise keep the Views and the
// folds it caches in memory that long after t.
func views(t *testing.T, s journal.Store) *Views {
	v := NewViews(s)
	t.Cleanup(v.Close)
	return v
}

// worker returns a new worker value each call: nothing survives a wake.
func (e *env) worker(tools []Tool, hook func(Boundary) bool) Worker {
	e.n++
	return Worker{Store: e.store, Model: ScriptedModel{World: e.world, Script: ScenarioA}, Tools: tools,
		Keyring: map[string][]byte{"key1": salt}, Holder: "w" + string(rune('0'+e.n)), TTL: ttl, Hook: hook, Clock: e.clk}
}

// stampOf is the stamp a test worker with tools writes: no prompt, no
// model params, no build (e.worker's defaults).
func stampOf(tools []Tool) journal.Stamp { return (&Worker{Tools: tools}).Stamp() }

// user is the sender of every test message, decision and cancel.
var user = Verified("user")

// offer sends a message from user; its turn is turnOf(key).
func (e *env) offer(key, text string) {
	e.t.Helper()
	if _, _, err := (Inbox{Store: e.store}).Send(ctx, e.k, user, key, core.User(text)); err != nil {
		e.t.Fatal(err)
	}
}

// turnOf is the turn id Inbox.Send mints for user's message key.
func turnOf(key string) string {
	d, err := Digest(RowMessage, user, key)
	if err != nil {
		panic(err)
	}
	return "t:" + d
}

func (e *env) read() []journal.StoredRecord {
	e.t.Helper()
	rs, err := e.store.Read(ctx, e.k, 0, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	return rs
}

func (e *env) stat() journal.Stat {
	e.t.Helper()
	st, err := e.store.Stat(ctx, e.k)
	if err != nil {
		e.t.Fatal(err)
	}
	return st
}

func (e *env) fold() State {
	e.t.Helper()
	s, err := Fold(e.k.ID, e.read())
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

// foldTail is fold that reads only the records appended since its last
// call and folds them onto the state it returned then, which it updates
// in place: a caller keeps nothing of an earlier foldTail's state across
// a later one.
func (e *env) foldTail() State {
	e.t.Helper()
	if e.tail.st == nil || e.stat().HeadSeq < e.tail.head {
		if e.tail.st != nil {
			e.tail.base = nil
		}
		s, err := Fold(e.k.ID, e.tail.base)
		if err != nil {
			e.t.Fatal(err)
		}
		e.tail.st, e.tail.head = &s, uint64(len(e.tail.base))
	}
	rs, err := e.store.Read(ctx, e.k, e.tail.head, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	if err := e.tail.st.ApplyTail(rs); err != nil {
		e.t.Fatal(err)
	}
	e.tail.head += uint64(len(rs))
	return *e.tail.st
}

// recorder logs boundaries and, at every tool.before, checks in the store
// that the step's current intent has committed (J9 output gating).
type recorder struct {
	e     *env
	seen  []Boundary
	errs  []string
	killI int // kill at this 1-based boundary; 0: never
}

func (r *recorder) hook(b Boundary) bool {
	r.seen = append(r.seen, b)
	if b.Kind == BToolBefore {
		found := false
		for _, rec := range r.e.read() {
			if rec.Step == b.Step && rec.Phase == journal.PhaseIntent {
				found = true
			}
		}
		if !found {
			r.errs = append(r.errs, "dispatch before intent committed: "+b.Step)
		}
	}
	return r.killI == len(r.seen)
}

func (r *recorder) count(kind string) int {
	n := 0
	for _, b := range r.seen {
		if b.Kind == kind {
			n++
		}
	}
	return n
}

func shape(rs []journal.StoredRecord) []string {
	var out []string
	for _, r := range rs {
		out = append(out, r.Kind+"/"+r.Phase)
	}
	return out
}

func sum(m map[string]int) int {
	n := 0
	for _, v := range m {
		n += v
	}
	return n
}

// TestErrorNamesNoEngine: an engine error reaches a caller only through
// thread or pool, which add their own prefix, so it never says "engine";
// it still matches its sentinel and its cause.
func TestErrorNamesNoEngine(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	_, damaged := Fold("s1", []journal.StoredRecord{{Record: journal.Record{Seq: 1, Kind: journal.KindTurn, Phase: journal.PhaseEnd, Head: []byte(`{}`)}}})
	_, unsupported := Fold("s1", []journal.StoredRecord{{Record: journal.Record{Seq: 1, Kind: "future", Flags: journal.FlagCritical}}})
	_, decision := in.Decide(ctx, e.k, user, "d1", Decision{Step: "m1 c3"}, SigningKey{ID: "k", Key: []byte("k")})
	_, steer := in.Steer(ctx, e.k, user, "s1", "", core.User("x"))
	_, intents := FirstIntents(ModelStep{Step: strings.Repeat("m", 100), Response: CallTools(Call{ID: strings.Repeat("c", 64)})})
	push := e.worker(nil, nil)
	push.Budget = time.Second
	noSalt := e.worker(nil, nil)
	noSalt.Keyring = nil
	for _, c := range []struct {
		err  error
		want []error
	}{
		{damaged, []error{ErrDamaged}},
		{unsupported, []error{ErrUnsupported}},
		{decision, []error{ErrInboxInput, journal.ErrBadID}},
		{steer, []error{ErrInboxInput}},
		{intents, []error{journal.ErrCap}},
		{push.Wake(ctx, e.k), []error{ErrPushConfig}},
		{noSalt.Wake(ctx, e.k), []error{journal.ErrNoSalt}},
		{ErrLeaseLost, []error{journal.ErrFenced}},
	} {
		for _, w := range c.want {
			if !errors.Is(c.err, w) {
				t.Errorf("%v does not match %v", c.err, w)
			}
		}
		if c.err == nil {
			continue
		}
		if strings.Contains(c.err.Error(), "engine") {
			t.Errorf("%q names the engine", c.err)
		}
	}
}
