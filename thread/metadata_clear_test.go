package thread_test

import (
	"bytes"
	"context"
	"maps"
	"strconv"
	"sync"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// An empty metadata value removes the key, and every reader agrees:
// Info, the calls' run metadata, telemetry, a fork made after the clear
// (one made before keeps the key), an export imported elsewhere, and a
// compaction (the info after it is the info before). Clearing a key the
// session never had is accepted and changes nothing; a SetInfo of clears
// alone is legal; setting the key again brings it back.
func TestEmptyMetadataValueRemovesTheKey(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		rp := newRecPipe(t)
		var mu sync.Mutex
		var seen []map[string]string
		probe := core.Tool("probe", "reads the call's metadata", func(ctx context.Context, _ struct{}) (string, error) {
			mu.Lock()
			seen = append(seen, core.MetadataFromContext(ctx))
			mu.Unlock()
			return "ok", nil
		}, core.NoApproval())
		var script []wefttest.Step
		for range 4 {
			script = append(script, wefttest.ToolCalls(wefttest.Call{Name: "probe"}), wefttest.Say("ok"))
		}
		s := mustCreate(t, ctx, st, rp.agent(wefttest.Script(script...), probe, core.Name("clearer")),
			thread.Compaction(thread.CompactionConfig{KeepRecent: 1, Summarizer: &sumRec{}}),
			thread.Metadata(map[string]string{"a": "1", "b": "2"}))
		want := func(s *thread.Session, what string, meta map[string]string) {
			t.Helper()
			if got := mustInfo(t, s).Metadata; !maps.Equal(got, meta) {
				t.Errorf("%s: Info.Metadata = %#v, want %#v", what, got, meta)
			}
		}
		call := func(turn int, a string, aSet bool) {
			t.Helper()
			mu.Lock()
			md := seen[turn-1]
			mu.Unlock()
			span := rp.local.spanMeta(s.Key().ID, turn)
			for what, m := range map[string]map[string]string{"call": md, "span": span} {
				if v, ok := m["a"]; ok != aSet || v != a || m["b"] != "2" {
					t.Errorf("turn %d %s metadata %v: want a=%q (present %v), b=2", turn, what, m, a, aSet)
				}
			}
		}
		talk(t, s, "q1")
		before := mustLeaf(t, s)

		if err := s.SetInfo(ctx, thread.Metadata(map[string]string{"a": ""})); err != nil {
			t.Fatalf("SetInfo of a clear alone: %v", err)
		}
		idle(t, ctx, s)
		want(s, "after the clear", map[string]string{"b": "2"})
		if err := s.SetInfo(ctx, thread.Metadata(map[string]string{"never": ""})); err != nil {
			t.Fatalf("clearing a key never set: %v", err)
		}
		idle(t, ctx, s)
		want(s, "after clearing a key never set", map[string]string{"b": "2"})
		talk(t, s, "q2")

		fBefore, err := s.Fork(ctx, before)
		if err != nil {
			t.Fatal(err)
		}
		want(fBefore, "a fork made at a point before the clear", map[string]string{"a": "1", "b": "2"})
		fAfter, err := s.Fork(ctx, mustLeaf(t, s))
		if err != nil {
			t.Fatal(err)
		}
		want(fAfter, "a fork made after the clear", map[string]string{"b": "2"})
		fOwn, err := s.Fork(ctx, before, thread.Metadata(map[string]string{"b": ""}))
		if err != nil {
			t.Fatal(err)
		}
		want(fOwn, "a fork clearing a key it copies", map[string]string{"a": "1"})

		var exp bytes.Buffer
		if err := s.Export(ctx, &exp); err != nil {
			t.Fatal(err)
		}
		other := fixtureStorage()
		k, err := other.Import(ctx, &exp)
		if err != nil {
			t.Fatal(err)
		}
		want(other.Session(k), "the export imported", map[string]string{"b": "2"})

		compactNow(t, s)
		if len(compactions(t, s)) == 0 {
			t.Fatal("no compaction")
		}
		want(s, "after a compaction", map[string]string{"b": "2"})
		talk(t, s, "q3")

		if err := s.SetInfo(ctx, thread.Metadata(map[string]string{"a": "3"})); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		want(s, "after setting a again", map[string]string{"a": "3", "b": "2"})
		talk(t, s, "q4")

		if err := s.SetInfo(ctx, thread.Metadata(map[string]string{"a": "", "b": ""})); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
		if got := mustInfo(t, s).Metadata; got != nil {
			t.Errorf("every key cleared: Info.Metadata = %#v, want nil as for a session that never had one", got)
		}
		rp.shutdown(t, s)
		call(1, "1", true)
		call(2, "", false)
		call(3, "", false)
		call(4, "3", true)
	})
}

// A call carries at most 64 metadata keys, and only live keys count: a
// session that set more than fit and cleared the surplus carries every
// key it still has, none dropped.
func TestClearedMetadataKeysDoNotCountAgainstTheCallCap(t *testing.T) {
	ctx := context.Background()
	var seen map[string]string
	probe := core.Tool("probe", "reads the call's metadata", func(ctx context.Context, _ struct{}) (string, error) {
		seen = core.MetadataFromContext(ctx)
		return "ok", nil
	}, core.NoApproval())
	s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "probe"}), wefttest.Say("ok")), probe, core.Name("capper")))
	set, drop := map[string]string{}, map[string]string{}
	for i := range 100 {
		k := "k" + strconv.Itoa(100+i)
		set[k] = "v"
		if i >= 40 {
			drop[k] = ""
		}
	}
	for _, m := range []map[string]string{set, drop} {
		if err := s.SetInfo(ctx, thread.Metadata(m)); err != nil {
			t.Fatal(err)
		}
		idle(t, ctx, s)
	}
	if got := len(mustInfo(t, s).Metadata); got != 40 {
		t.Fatalf("Info holds %d keys, want the 40 live ones", got)
	}
	talk(t, s, "go")
	for i := range 40 {
		if k := "k" + strconv.Itoa(100+i); seen[k] != "v" {
			t.Errorf("call metadata lacks live key %s: %v", k, seen)
		}
	}
	for i := 40; i < 100; i++ {
		if k := "k" + strconv.Itoa(100+i); seen[k] != "" {
			t.Errorf("call metadata carries cleared key %s", k)
		}
	}
}

// A session written by weft before an empty value removed its key (its
// export, by the build before this rule: Start with team and tier, then
// SetInfo tier "") holds tier "" in its records; it now reads without
// tier, as every reader of a session written today does.
func TestEmptyMetadataValueEraReadsAsAbsent(t *testing.T) {
	ctx := t.Context()
	st := fixtureStorage()
	s := st.Session(importFixture(t, ctx, st, "testdata/metadata-empty-value-era.jsonl"))
	info := mustInfo(t, s)
	if info.Title != "Era" || !maps.Equal(info.Metadata, map[string]string{"team": "a"}) {
		t.Fatalf("era session info %+v: want title Era and team=a alone", info)
	}
}
