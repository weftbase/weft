package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"reflect"
	"strings"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// importLost is a process that dies before its Import reaches the store.
type importLost struct{ journal.Store }

func (importLost) Import(context.Context, journal.Exported) (journal.Header, error) {
	return journal.Header{}, errCrashed
}

// infoEntries is the info entries of s after seq.
func infoEntries(t *testing.T, s *thread.Session, after uint64) []thread.Entry {
	t.Helper()
	var out []thread.Entry
	for _, e := range mustEntries(t, s) {
		if e.Seq > after && e.Kind == thread.KindInfo {
			out = append(out, e)
		}
	}
	return out
}

// seqOf is the seq of the entry id of s.
func seqOf(t *testing.T, s *thread.Session, id string) uint64 {
	t.Helper()
	for _, e := range mustEntries(t, s) {
		if e.ID == id {
			return e.Seq
		}
	}
	t.Fatalf("no entry %q", id)
	return 0
}

// A Fork with Title and Metadata writes its info in the one Import that
// creates the fork: a process that dies right after the Import landed
// leaves a fork that a restarted process reads with its title and
// metadata (and the Actor on its info record); one that dies before
// leaves no fork at all.
func TestForkInfoIsInItsImport(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open, thread.Title("Origin"), thread.Metadata(map[string]string{"team": "a", "tier": "gold"}))
		opts := []thread.ForkOption{thread.Title("Fork"), thread.Metadata(map[string]string{"tier": "silver"}), thread.Actor("user:ann")}

		before := over(t, importLost{r.js}, thread.ExternalWorkers())
		if _, err := before.Session(r.s.Key()).Fork(r.ctx, r.first, opts...); !errors.Is(err, errCrashed) {
			t.Fatalf("Fork that died before its Import: %v, want the crash", err)
		}
		if got := forksOf(t, r.ctx, r.st, r.s); len(got) != 0 {
			t.Fatalf("forks after a crash before the Import = %v, want none", got)
		}

		after := over(t, importCrash{r.js}, thread.ExternalWorkers())
		if _, err := after.Session(r.s.Key()).Fork(r.ctx, r.first, opts...); !errors.Is(err, errCrashed) {
			t.Fatalf("Fork that died after its Import: %v, want the crash", err)
		}
		got := forksOf(t, r.ctx, r.st, r.s)
		if len(got) != 1 {
			t.Fatalf("forks after a crash past the Import = %v, want one", got)
		}
		restarted := over(t, r.js, thread.ExternalWorkers())
		f := restarted.Session(thread.SessionKey{Namespace: r.s.Key().Namespace, ID: got[0]})
		info := mustInfo(t, f)
		if want := map[string]string{"team": "a", "tier": "silver"}; info.Title != "Fork" || !maps.Equal(info.Metadata, want) || info.PublicID != "" {
			t.Fatalf("fork info: title %q, metadata %v, public id %q; want Fork, %v and none", info.Title, info.Metadata, info.PublicID, want)
		}
		own := infoEntries(t, f, seqOf(t, f, r.first))
		if len(own) != 1 || own[0].Actor != "user:ann" || own[0].Seq != mustStatus(t, f).Head {
			t.Fatalf("the fork's own info entries %+v (head %d): want one, by user:ann, in the Import", own, mustStatus(t, f).Head)
		}
	})
}

// A keyed Fork with Title or Metadata is the same fork on a retry with
// the same title and metadata, from any process, also after the fork
// changed its info since; another title or metadata, or none where the
// fork had some (and the reverse), is ErrConflict.
func TestForkInfoKeyedRetry(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open, thread.Title("Origin"))
		title, meta := thread.Title("A"), thread.Metadata(map[string]string{"k": "v"})
		f, err := r.s.Fork(r.ctx, r.first, title, meta, thread.IdempotencyKey("f1"))
		if err != nil {
			t.Fatal(err)
		}
		if err := f.SetInfo(r.ctx, thread.Title("Renamed")); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.w)
		if got := mustInfo(t, f).Title; got != "Renamed" {
			t.Fatalf("fork title %q, want Renamed", got)
		}
		other := over(t, r.js, thread.ExternalWorkers()).Session(r.s.Key())
		again, err := other.Fork(r.ctx, r.first, meta, title, thread.Actor("user:bob"), thread.IdempotencyKey("f1"))
		if err != nil || again.Key() != f.Key() {
			t.Fatalf("retry with the same info: %v, %v; want %v", again, err, f.Key())
		}
		for name, opts := range map[string][]thread.ForkOption{
			"another title":    {thread.Title("B"), meta},
			"another metadata": {title, thread.Metadata(map[string]string{"k": "w"})},
			"no metadata":      {title},
			"none":             nil,
		} {
			if _, err := other.Fork(r.ctx, r.first, append(opts, thread.IdempotencyKey("f1"))...); !errors.Is(err, thread.ErrConflict) {
				t.Errorf("%s: %v, want ErrConflict", name, err)
			}
		}
		plain, err := r.s.Fork(r.ctx, r.first, thread.IdempotencyKey("f2"))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := r.s.Fork(r.ctx, r.first, title, thread.IdempotencyKey("f2")); !errors.Is(err, thread.ErrConflict) {
			t.Errorf("a title on the retry of a fork made without one: %v, want ErrConflict", err)
		}
		if again, err := r.s.Fork(r.ctx, r.first, thread.IdempotencyKey("f2")); err != nil || again.Key() != plain.Key() {
			t.Errorf("retry of a fork without info: %v, %v; want %v", again, err, plain.Key())
		}
		if got := forksOf(t, r.ctx, r.st, r.s); len(got) != 2 {
			t.Fatalf("forks = %v, want two", got)
		}
	})
}

// Without Title or Metadata a fork's info is its origin's at the fork
// point, without the public id; with them, the title given replaces the
// copied one and the metadata given is merged over the copied pairs.
func TestForkInfoOverTheOrigins(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open, thread.Title("Origin"), thread.Metadata(map[string]string{"team": "a"}), thread.PublicID("pub-1"))
		plain, err := r.s.Fork(r.ctx, r.first)
		if err != nil {
			t.Fatal(err)
		}
		if info := mustInfo(t, plain); info.Title != "Origin" || !maps.Equal(info.Metadata, map[string]string{"team": "a"}) || info.PublicID != "" {
			t.Fatalf("plain fork info %+v: want the origin's title and metadata, no public id", info)
		}
		if own := infoEntries(t, plain, seqOf(t, plain, r.first)); len(own) != 0 {
			t.Fatalf("a plain fork wrote info entries %+v", own)
		}
		meta, err := r.s.Fork(r.ctx, r.first, thread.Metadata(map[string]string{"tier": "gold"}))
		if err != nil {
			t.Fatal(err)
		}
		if info := mustInfo(t, meta); info.Title != "Origin" || !maps.Equal(info.Metadata, map[string]string{"team": "a", "tier": "gold"}) {
			t.Fatalf("fork with metadata: %+v", info)
		}
		if own := infoEntries(t, meta, seqOf(t, meta, r.first)); len(own) != 1 || own[0].Actor != "thread" {
			t.Fatalf("the fork's own info %+v: want one, by the Storage's actor", own)
		}
	})
}

// A fork made by weft before forks took Title and Metadata (an export
// of a keyed fork with no info of its own) reads as it did: its
// origin's title and metadata, no public id; a retry under its key with
// no info is that fork, and with a title is ErrConflict.
func TestForkEraFixtureReadsTheSame(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	origin := st.Session(importFixture(t, ctx, st, "testdata/fork-era-origin.jsonl"))
	fork := st.Session(importFixture(t, ctx, st, "testdata/fork-era-fork.jsonl"))
	info := mustInfo(t, fork)
	if info.Title != "Origin" || !maps.Equal(info.Metadata, map[string]string{"team": "a"}) || info.PublicID != "" || info.ForkOf != origin.Key() {
		t.Fatalf("era fork info %+v", info)
	}
	const leaf = "rrdpvhpmtbqptd5476fozcgjqjq"
	again, err := origin.Fork(ctx, leaf, thread.IdempotencyKey("fork-era"))
	if err != nil || again.Key() != fork.Key() {
		t.Fatalf("retry of the era fork: %v, %v; want %v", again, err, fork.Key())
	}
	if _, err := origin.Fork(ctx, leaf, thread.Title("T"), thread.IdempotencyKey("fork-era")); !errors.Is(err, thread.ErrConflict) {
		t.Fatalf("retry with a title: %v, want ErrConflict", err)
	}
}

// Every (verb, option) pair: an option a verb lists is one its family
// interface holds, and every other option does not compile there (the
// families are sealed); the table pins which family each constructor's
// value is in.
func TestOptionFamilies(t *testing.T) {
	families := map[string]reflect.Type{
		"Start":   reflect.TypeFor[thread.StartOption](),
		"Fork":    reflect.TypeFor[thread.ForkOption](),
		"SetInfo": reflect.TypeFor[thread.InfoOption](),
		"Branch":  reflect.TypeFor[thread.BranchOption](),
		"Command": reflect.TypeFor[thread.CommandOption](),
	}
	sum := func(context.Context, []core.Message) (string, error) { return "", nil }
	for _, c := range []struct {
		name string
		opt  any
		in   []string
	}{
		{"Title", thread.Title("t"), []string{"Start", "Fork", "SetInfo"}},
		{"Metadata", thread.Metadata(nil), []string{"Start", "Fork", "SetInfo"}},
		{"PublicID", thread.PublicID("p"), []string{"Start"}},
		{"Actor", thread.Actor("a"), []string{"Start", "Fork", "SetInfo", "Branch", "Command"}},
		{"IdempotencyKey", thread.IdempotencyKey("k"), []string{"Fork", "SetInfo", "Branch", "Command"}},
		{"SummarizeAbandoned", thread.SummarizeAbandoned(sum), []string{"Branch"}},
	} {
		for verb, fam := range families {
			want := false
			for _, v := range c.in {
				want = want || v == verb
			}
			if got := reflect.TypeOf(c.opt).Implements(fam); got != want {
				t.Errorf("%s is a %s option: %v, want %v", c.name, verb, got, want)
			}
		}
	}
}

// Each option a verb takes does what it says there, or the verb refuses
// it: no option is silently dropped. Fork's Actor is kept on the fork's
// own info records and as its creator (SessionInfo.CreatedBy), so a Fork
// given an Actor alone keeps it in the header.
func TestVerbOptionPairs(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open, thread.Title("T0"), thread.Metadata(map[string]string{"a": "1"}), thread.PublicID("p0"), thread.Actor("user:start"))
		if info := mustInfo(t, r.s); info.Title != "T0" || info.Metadata["a"] != "1" || info.PublicID != "p0" {
			t.Fatalf("Start's options: %+v", info)
		}
		if es := infoEntries(t, r.s, 0); len(es) != 2 || es[0].Actor != "user:start" || es[1].Actor != "user:start" {
			t.Fatalf("Start's Actor on its info entries: %+v", es)
		}

		alone, err := r.s.Fork(r.ctx, r.first, thread.Actor("user:ann"))
		if err != nil {
			t.Fatalf("Fork with an Actor alone: %v", err)
		}
		if info := mustInfo(t, alone); info.CreatedBy != "user:ann" {
			t.Fatalf("the fork's CreatedBy %q, want user:ann", info.CreatedBy)
		}
		if err := alone.Delete(r.ctx); err != nil {
			t.Fatal(err)
		}

		head := mustStatus(t, r.s).Head
		for range 2 {
			if err := r.s.SetInfo(r.ctx, thread.Title("T1"), thread.Metadata(map[string]string{"b": "2"}), thread.Actor("user:set"), thread.IdempotencyKey("i1")); err != nil {
				t.Fatal(err)
			}
			threadtest.WaitIdle(t, r.w)
		}
		info := mustInfo(t, r.s)
		if es := infoEntries(t, r.s, head); len(es) != 1 || es[0].Actor != "user:set" || info.Title != "T1" {
			t.Fatalf("SetInfo twice under one key: entries %+v, info %+v", es, info)
		}
		if want := map[string]string{"a": "1", "b": "2"}; !maps.Equal(info.Metadata, want) {
			t.Fatalf("metadata %v, want %v merged", info.Metadata, want)
		}

		head = mustStatus(t, r.s).Head
		for range 2 {
			if err := r.s.Branch(r.ctx, r.first, thread.Actor("user:br"), thread.IdempotencyKey("b1")); err != nil {
				t.Fatal(err)
			}
			threadtest.WaitIdle(t, r.w)
		}
		var leaves []thread.Entry
		for _, e := range mustEntries(t, r.s) {
			if e.Seq > head && e.Kind == thread.KindLeaf {
				leaves = append(leaves, e)
			}
		}
		if len(leaves) != 1 || leaves[0].Actor != "user:br" || mustLeaf(t, r.s) != r.first {
			t.Fatalf("Branch twice under one key: leaf entries %+v", leaves)
		}
	})
}

// Title and Metadata are checked as one record before anything is
// written, the same at Start, Fork and SetInfo: a key under "weft." is
// ErrReservedKey; a string that is not UTF-8, a pair over the limits a
// call's metadata has (an empty key, a key over 128 bytes, a value over
// 1024), or a record over the payload cap ErrBadInput; ErrReservedKey
// is ErrBadInput too. A SetInfo
// that sets nothing is ErrBadInput.
func TestInfoChecks(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open)
		big := strings.Repeat("x", journal.MaxInlineBytes)
		bad := []struct {
			name     string
			title    string
			meta     map[string]string
			reserved bool
		}{
			{"reserved key", "", map[string]string{"weft.session.public_id": "p"}, true},
			{"title not UTF-8", "\xff", nil, false},
			{"value not UTF-8", "", map[string]string{"k": "\xff"}, false},
			{"a record over the cap", big, nil, false},
			{"an empty key", "", map[string]string{"": "v"}, false},
			{"a key over 128 bytes", "", map[string]string{strings.Repeat("k", 129): "v"}, false},
			{"a value over 1024 bytes", "", map[string]string{"k": strings.Repeat("v", 1025)}, false},
		}
		for _, b := range bad {
			start := r.st.Session(thread.SessionKey{ID: "fresh"})
			for verb, err := range map[string]error{
				"Start": func() error {
					_, err := start.Start(r.ctx, r.def, thread.Title(b.title), thread.Metadata(b.meta))
					return err
				}(),
				"Fork": func() error {
					_, err := r.s.Fork(r.ctx, r.first, thread.Title(b.title), thread.Metadata(b.meta))
					return err
				}(),
				"SetInfo": r.s.SetInfo(r.ctx, thread.Title(b.title), thread.Metadata(b.meta)),
			} {
				if !errors.Is(err, thread.ErrBadInput) || b.reserved != errors.Is(err, thread.ErrReservedKey) {
					t.Errorf("%s with %s: %v; want ErrBadInput (reserved: %v)", verb, b.name, err, b.reserved)
				}
			}
		}
		if got := forksOf(t, r.ctx, r.st, r.s); len(got) != 0 {
			t.Fatalf("refused Forks made %v", got)
		}
		for _, opts := range [][]thread.InfoOption{nil, {thread.Title("")}, {thread.Metadata(map[string]string{})}, {thread.Actor("user:x")}} {
			if err := r.s.SetInfo(r.ctx, opts...); !errors.Is(err, thread.ErrBadInput) {
				t.Errorf("SetInfo(%v) sets nothing: %v, want ErrBadInput", opts, err)
			}
		}
	})
}

// A session's stored metadata rides every call of its turns
// (weft.Metadata), and no public id when it has none: a fork's calls
// carry its own metadata (the copied pairs and its Metadata over them),
// never its origin's public id.
func TestStoredMetadataOnCalls(t *testing.T) {
	ctx := t.Context()
	var mu sync.Mutex
	var seen []map[string]string
	probe := core.Tool("probe", "Probes.", func(ctx context.Context, _ struct{}) (string, error) {
		mu.Lock()
		seen = append(seen, core.MetadataFromContext(ctx))
		mu.Unlock()
		return "ok", nil
	}, core.NoApproval())
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "probe"}), wefttest.Say("one"),
		wefttest.ToolCalls(wefttest.Call{Name: "probe"}), wefttest.Say("two"))
	s := mustCreate(t, ctx, thread.Memory(), core.New(model, probe, core.Name("prober")),
		thread.PublicID("pub-1"), thread.Metadata(map[string]string{"team": "a"}))
	talk(t, s, "one")
	f, err := s.Fork(ctx, mustLeaf(t, s), thread.Metadata(map[string]string{"tier": "gold"}))
	if err != nil {
		t.Fatal(err)
	}
	talk(t, f, "two")
	mu.Lock()
	defer mu.Unlock()
	if len(seen) != 2 {
		t.Fatalf("probe ran %d times, want 2", len(seen))
	}
	for i, want := range []map[string]string{
		{"team": "a", "weft.session.public_id": "pub-1", "weft.session.id": s.Key().ID},
		{"team": "a", "tier": "gold", "weft.session.public_id": "", "weft.session.id": f.Key().ID},
	} {
		for k, v := range want {
			if got := seen[i][k]; got != v {
				t.Errorf("call %d: %s = %q, want %q", i, k, got, v)
			}
		}
	}
}

// readCount counts the records the store's Reads return.
type readCount struct {
	journal.Store
	mu sync.Mutex
	n  int
}

func (c *readCount) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	rs, err := c.Store.Read(ctx, k, after, limit)
	c.mu.Lock()
	c.n += len(rs)
	c.mu.Unlock()
	return rs, err
}

func (c *readCount) take() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := c.n
	c.n = 0
	return n
}

// A keyed Fork's retry reads the fork's own first append, a page at a
// time, not the records the fork gained since: its cost does not grow
// with the fork.
func TestForkRetryReadsOnlyItsOwnAppend(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		r := newForkRig(t, open)
		f, err := r.s.Fork(r.ctx, r.first, thread.Title("A"), thread.IdempotencyKey("f1"))
		if err != nil {
			t.Fatal(err)
		}
		counted := &readCount{Store: r.js}
		retry := func() int {
			t.Helper()
			other := over(t, counted, thread.ExternalWorkers()).Session(r.s.Key())
			counted.take()
			again, err := other.Fork(r.ctx, r.first, thread.Title("A"), thread.IdempotencyKey("f1"))
			if err != nil || again.Key() != f.Key() {
				t.Fatalf("retry: %v, %v", again, err)
			}
			return counted.take()
		}
		grow := func(n int) {
			t.Helper()
			for range n {
				if err := f.AddRecord(r.ctx, "note", json.RawMessage(`{}`)); err != nil {
					t.Fatal(err)
				}
			}
			threadtest.WaitIdle(t, r.w)
		}
		grow(100)
		before := retry()
		grow(500)
		if n := len(mustEntries(t, f)); n < 600 {
			t.Fatalf("the fork holds %d entries, want 600 more", n)
		}
		if after := retry(); after != before {
			t.Fatalf("the retry read %d records after the fork grew by 500, %d before: want the same", after, before)
		}
	})
}

// Two Metadata options of one Start, Fork or SetInfo merge, the later
// one over the earlier, as weft.Metadata's do; the options themselves
// are not changed.
func TestMetadataOptionsMerge(t *testing.T) {
	eachJournal(t, func(t *testing.T, open openJournal) {
		one, two := thread.Metadata(map[string]string{"tenant": "acme", "page": "x"}), thread.Metadata(map[string]string{"page": "y"})
		want := map[string]string{"tenant": "acme", "page": "y"}
		check := func(what string, s *thread.Session) {
			t.Helper()
			info, err := s.Info(t.Context())
			if err != nil || !maps.Equal(info.Metadata, want) {
				t.Errorf("%s: metadata %v, %v; want %v", what, info.Metadata, err, want)
			}
		}
		started := newForkRig(t, open, one, two)
		check("Start", started.s)

		r := newForkRig(t, open)
		f, err := r.s.Fork(r.ctx, r.first, one, two)
		if err != nil {
			t.Fatal(err)
		}
		check("Fork", f)
		if err := r.s.SetInfo(r.ctx, one, two); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.w)
		check("SetInfo", r.s)
		want = map[string]string{"tenant": "acme", "page": "x"}
		if err := r.s.SetInfo(r.ctx, one); err != nil {
			t.Fatal(err)
		}
		threadtest.WaitIdle(t, r.w)
		check("the first option again", r.s)
	})
}
