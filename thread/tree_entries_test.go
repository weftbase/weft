package thread_test

import (
	"context"
	"errors"
	"maps"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// treeOf is what a reader rebuilds from entries alone: each entry's
// parent and each labelled entry's name (the last label of it wins).
func treeOf(es []thread.Entry) (parents, labels map[string]string) {
	parents, labels = map[string]string{}, map[string]string{}
	for _, e := range es {
		parents[e.ID] = e.Parent
		if e.Kind == thread.KindLabel && e.Label != "" {
			labels[e.Target] = e.Label
		}
	}
	return parents, labels
}

// pathTo is the ids from the root to id along the parents.
func pathTo(parents map[string]string, id string) []string {
	var out []string
	for ; id != ""; id = parents[id] {
		out = append(out, id)
	}
	slices.Reverse(out)
	return out
}

// branched is a session with two turns, then a branch back to the first
// turn's answer, a label and a pin of it, and a third turn on the new
// branch. It returns the session and the first answer's id.
func branched(t *testing.T, ctx context.Context, st *thread.Storage) (*thread.Session, string) {
	t.Helper()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two"), wefttest.Say("three")), core.Name("test-agent")))
	say := func(text string) {
		t.Helper()
		turn, err := s.Send(ctx, core.User(text))
		if err != nil {
			t.Fatal(err)
		}
		wakeOK(t, s)
		if st, err := turn.State(ctx); err != nil || st != thread.TurnAnswered {
			t.Fatalf("turn %q = %v, %v", text, st, err)
		}
	}
	say("first")
	var answer string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		if e.Kind == thread.KindModel && e.Phase == thread.PhaseResult && answer == "" {
			answer = e.ID
		}
	}
	say("second")
	if err := s.Branch(ctx, answer); err != nil {
		t.Fatal(err)
	}
	if err := s.Label(ctx, answer, "checkpoint"); err != nil {
		t.Fatal(err)
	}
	if err := s.Pin(ctx, answer); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	say("third")
	return s, answer
}

// Entries and Status carry the session's tree: from them alone a reader
// in another process rebuilds every entry's parent, the current tip, the
// path the model is shown and the label names, after a Branch, a Label
// and a Pin. A leaf, label or pin entry names the entry it points at.
func TestEntriesCarryTheTree(t *testing.T) {
	ctx := context.Background()
	js := memstore.New(time.Now)
	a, answer := branched(t, ctx, over(t, js))
	b := reopenManual(t, ctx, over(t, js), a)

	es, err := ranged(b.Entries(ctx))
	if err != nil {
		t.Fatal(err)
	}
	st, err := b.Status(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if st.Leaf == "" || st.Leaf != es[len(es)-1].ID {
		t.Fatalf("Status.Leaf = %q, want the last entry %q (the third turn's end)", st.Leaf, es[len(es)-1].ID)
	}
	parents, labels := treeOf(es)
	if want := map[string]string{answer: "checkpoint"}; !maps.Equal(labels, want) {
		t.Errorf("labels from the entries = %v, want %v", labels, want)
	}
	path, err := b.Path(ctx, st.Leaf)
	if err != nil {
		t.Fatal(err)
	}
	var want []string
	for _, e := range path {
		want = append(want, e.ID)
	}
	if got := pathTo(parents, st.Leaf); !slices.Equal(got, want) {
		t.Errorf("the path rebuilt from Parent = %v, want Path's %v", got, want)
	}
	targets := map[string]string{}
	for _, e := range es {
		switch e.Kind {
		case thread.KindLeaf, thread.KindLabel, thread.KindPin:
			targets[e.Kind] = e.Target
		default:
			if e.Target != "" || e.Label != "" {
				t.Errorf("entry %s %s/%s has Target %q, Label %q; want none", e.ID, e.Kind, e.Phase, e.Target, e.Label)
			}
		}
	}
	if want := map[string]string{thread.KindLeaf: answer, thread.KindLabel: answer, thread.KindPin: answer}; !maps.Equal(targets, want) {
		t.Errorf("targets = %v, want %v", targets, want)
	}
	if es[0].Parent != "" {
		t.Errorf("the first entry's Parent = %q, want none", es[0].Parent)
	}
	here, err := ranged(a.Entries(ctx))
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(here, es) {
		t.Error("another process reads other entries")
	}
	msgs, err := b.Messages(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var texts []string
	for _, m := range msgs {
		texts = append(texts, m.Text())
	}
	if want := []string{"first", "one", "third", "three"}; !slices.Equal(texts, want) {
		t.Errorf("Messages = %q, want the branch %q", texts, want)
	}
	if empty, err := b.Status(ctx); err != nil || empty.Leaf == "" {
		t.Fatalf("Status = %+v, %v", empty, err)
	}
	fresh := mustCreateManual(t, ctx, over(t, js), core.New(wefttest.Script(), core.Name("test-agent")))
	if st, err := fresh.Status(ctx); err != nil || st.Leaf != "" {
		t.Errorf("an empty session's Status.Leaf = %q, %v; want none", st.Leaf, err)
	}
}

// An erased session's iterators yield the records that remain, then end
// with ErrErased: Entries and Watch alike, from any After, a label's
// name gone with its payload (its entry still yielded, its Target
// kept). A bounded read is ErrErased.
func TestIteratorsOfAnErasedSession(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s, answer := branched(t, ctx, st)
	before, err := ranged(s.Entries(ctx))
	if err != nil {
		t.Fatal(err)
	}
	erase(t, ctx, st, s)
	all, err := ranged(s.Entries(ctx))
	if !errors.Is(err, thread.ErrErased) {
		t.Fatalf("Entries of an erased session ends with %v, want ErrErased", err)
	}
	if len(all) != len(before)+1 || all[len(all)-1].Kind != thread.KindErasure {
		t.Fatalf("Entries of an erased session = %d entries, want the %d before and the erasure", len(all), len(before))
	}
	var label thread.Entry
	for i, e := range all[:len(before)] {
		want := before[i]
		want.Label = ""
		if e != want {
			t.Errorf("entry %d after the erasure = %+v, want %+v", i, e, want)
		}
		if e.Kind == thread.KindLabel {
			label = e
		}
	}
	if label.Target != answer || label.Label != "" {
		t.Errorf("the erased label entry = %+v, want Target %q and no Label", label, answer)
	}
	wctx, cancel := context.WithTimeout(ctx, time.Minute)
	defer cancel()
	for after := range uint64(len(all)) + 1 {
		for name, seq := range map[string]func() ([]thread.Entry, error){
			"Entries": func() ([]thread.Entry, error) { return ranged(s.Entries(ctx, thread.After(after))) },
			"Watch":   func() ([]thread.Entry, error) { return ranged(s.Watch(wctx, thread.After(after))) },
		} {
			got, err := seq()
			if !errors.Is(err, thread.ErrErased) {
				t.Fatalf("%s After(%d) ends with %v, want ErrErased", name, after, err)
			}
			if !reflect.DeepEqual(got, all[after:]) && (len(got) != 0 || int(after) != len(all)) {
				t.Errorf("%s After(%d) of an erased session = %d entries, want the %d after it", name, after, len(got), len(all)-int(after))
			}
		}
	}
	if _, err := s.Messages(ctx); !errors.Is(err, thread.ErrErased) {
		t.Errorf("Messages of an erased session = %v, want ErrErased", err)
	}
	if _, err := s.Info(ctx); !errors.Is(err, thread.ErrErased) {
		t.Errorf("Info of an erased session = %v, want ErrErased", err)
	}
}
