package engine_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
)

// reModel answers every ask with "re <the last message's text>" and
// logs what each ask was shown.
type reModel struct {
	mu    sync.Mutex
	shown [][]core.Message
}

func (m *reModel) Respond(_ context.Context, req Request) (Response, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.shown = append(m.shown, req.Transcript)
	return Say("re " + req.Transcript[len(req.Transcript)-1].Text()), nil
}

// last is what the latest ask was shown.
func (m *reModel) last() []core.Message {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.shown[len(m.shown)-1]
}

// treeEnv is an env whose worker answers with an reModel.
type treeEnv struct {
	*env
	in Inbox
	m  *reModel
}

func newTreeEnv(t *testing.T) *treeEnv {
	e := newEnv(t)
	return &treeEnv{env: e, in: Inbox{Store: e.store}, m: &reModel{}}
}

// run wakes an echo worker.
func (e *treeEnv) run() {
	e.t.Helper()
	w := e.worker(nil, nil)
	w.Model = e.m
	e.wake(w)
}

// turn sends text under key and runs it.
func (e *treeEnv) turn(key, text string) {
	e.t.Helper()
	e.offer(key, text)
	e.run()
}

// nth is the id of the n-th (1-based) record of kind and phase.
func nth(t *testing.T, rs []journal.StoredRecord, kind, phase string, n int) string {
	t.Helper()
	for _, r := range rs {
		if r.Kind == kind && r.Phase == phase {
			if n--; n == 0 {
				return r.ID
			}
		}
	}
	t.Fatalf("no %s/%s #%d in %v", kind, phase, n, shape(rs))
	return ""
}

func wantTexts(t *testing.T, what string, got []core.Message, want ...string) {
	t.Helper()
	if g := texts(got); !slices.Equal(g, want) {
		t.Fatalf("%s: %q, want %q", what, g, want)
	}
}

// Branch appends a leaf record (nothing is rewritten); later records
// attach to its target and the transcript is built along the path to
// it: the abandoned turn never reaches the model again. "" is the root.
// A target the session does not hold, or a branch while a turn is open,
// is refused and nothing is offered.
func TestTreeBranch(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	e.turn("m2", "two")
	rs := e.read()
	first := nth(t, rs, journal.KindModel, journal.PhaseResult, 1)
	before := len(rs)
	if _, err := e.in.Branch(ctx, e.k, user, "b1", first); err != nil {
		t.Fatal(err)
	}
	e.run()
	rs = e.read()
	if len(rs) != before+1 || rs[before].Kind != journal.KindLeaf || rs[before].Flags&journal.FlagCritical == 0 {
		t.Fatalf("journal %v", shape(rs))
	}
	var lh journal.LeafHead
	if err := DecodeHead(rs[before].Head, &lh); err != nil || lh.Target != first || lh.Abandoned || lh.InputID == "" {
		t.Fatalf("leaf head %s", rs[before].Head)
	}
	s := e.fold()
	if s.Leaf != first {
		t.Fatalf("leaf %q, want %q", s.Leaf, first)
	}
	wantTexts(t, "after the branch", Transcript(s), "u:one", "a:re one")
	path, err := s.Path(s.Leaf)
	if err != nil || len(path) != 3 || path[0] != rs[0].ID || path[1] != rs[1].ID || path[2] != first {
		t.Fatalf("path %v, %v", path, err)
	}
	e.turn("m3", "three")
	wantTexts(t, "the next turn's model", e.m.last(), "u:one", "a:re one", "u:three")
	s = e.fold()
	wantTexts(t, "transcript", Transcript(s), "u:one", "a:re one", "u:three", "a:re three")
	if len(s.Turns) != 3 {
		t.Fatalf("turns %d: every branch's turns stay in the fold", len(s.Turns))
	}

	if _, err := e.in.Branch(ctx, e.k, user, "b2", ""); err != nil {
		t.Fatal(err)
	}
	e.run()
	if s := e.fold(); s.Leaf != "" || len(Transcript(s)) != 0 {
		t.Fatalf("root: leaf %q transcript %v", s.Leaf, texts(Transcript(s)))
	}
	e.turn("m4", "four")
	wantTexts(t, "a new root", e.m.last(), "u:four")

	n := len(e.inbox())
	if _, err := e.in.Branch(ctx, e.k, user, "b3", "no-such-record"); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("unknown target: %v, want ErrNoRecord", err)
	}
	e.offer("m5", "five") // a message waits to start a turn
	if _, err := e.in.Branch(ctx, e.k, user, "b4", first); !errors.Is(err, ErrBusy) {
		t.Fatalf("busy: %v, want ErrBusy", err)
	}
	if got := len(e.inbox()); got != n+1 {
		t.Fatalf("a refused branch offered a row: %d rows, want %d", got, n+1)
	}
	e.run()
	e.wellFormed()
}

// SummarizeLeft summarizes the branch being left, back to where it grew
// from, with the host's summarizer: a leaf and a branch_summary in one
// append, the summary shown in the left branch's place. A summarizer
// error, or nothing to leave, offers nothing. A summarized branch whose
// leaf moved before the writer took it is evidence.
func TestTreeSummarizeLeft(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	e.turn("m2", "two")
	first := nth(t, e.read(), journal.KindModel, journal.PhaseResult, 1)
	var left []core.Message
	sum := SummarizeLeft(func(_ context.Context, msgs []core.Message) (string, error) {
		left = msgs
		return "they asked two", nil
	})
	before := len(e.read())
	if _, err := e.in.Branch(ctx, e.k, user, "b1", first, sum); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, "the summarizer", left, "u:two", "a:re two")
	e.run()
	rs := e.read()
	if got := shape(rs[before:]); strings.Join(got, " ") != "leaf/ branch_summary/" || rs[before].At != rs[before+1].At {
		t.Fatalf("journal tail %v", got)
	}
	var bh journal.BranchSummaryHead
	if err := DecodeHead(rs[before+1].Head, &bh); err != nil || bh.From != first || rs[before+1].Flags&journal.FlagCritical == 0 {
		t.Fatalf("branch_summary %+v", rs[before+1])
	}
	s := e.fold()
	if s.Leaf != rs[before+1].ID {
		t.Fatalf("leaf %q, want the summary %q", s.Leaf, rs[before+1].ID)
	}
	wantTexts(t, "transcript", Transcript(s), "u:one", "a:re one", "u:<weft-summary>\nthey asked two\n</weft-summary>")
	e.turn("m3", "three")
	wantTexts(t, "the next turn's model", e.m.last(), "u:one", "a:re one", "u:<weft-summary>\nthey asked two\n</weft-summary>", "u:three")

	boom := errors.New("boom")
	failing := SummarizeLeft(func(context.Context, []core.Message) (string, error) { return "", boom })
	n := len(e.inbox())
	if _, err := e.in.Branch(ctx, e.k, user, "b2", first, failing); !errors.Is(err, boom) {
		t.Fatalf("summarizer error: %v", err)
	}
	if _, err := e.in.Branch(ctx, e.k, user, "b3", e.fold().Leaf, sum); !errors.Is(err, ErrInboxInput) {
		t.Fatalf("nothing to leave: %v, want ErrInboxInput", err)
	}
	if got := len(e.inbox()); got != n {
		t.Fatalf("refused branches offered rows: %d, want %d", got, n)
	}

	e.wellFormed()
}

// A summarized branch whose leaf moved after the summary was made is
// evidence: its summary describes a branch the session is no longer on.
func TestTreeSummarizeLeftStale(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	e.turn("m2", "two")
	first := nth(t, e.read(), journal.KindModel, journal.PhaseResult, 1)
	if _, err := e.in.Branch(ctx, e.k, user, "b1", ""); err != nil {
		t.Fatal(err)
	}
	// Made against the leaf before b1 applies.
	sum := SummarizeLeft(func(context.Context, []core.Message) (string, error) { return "stale", nil })
	if _, err := e.in.Branch(ctx, e.k, user, "b2", first, sum); err != nil {
		t.Fatal(err)
	}
	e.run()
	s := e.fold()
	if len(Transcript(s)) != 0 || len(recsOf(e.read(), journal.KindBranchSummary)) != 0 || len(recsOf(e.read(), journal.KindInbox)) != 1 {
		t.Fatalf("transcript %v, journal %v", texts(Transcript(s)), shape(e.read()))
	}
	e.wellFormed()
}

// Label names a record, SetInfo sets the title and merges metadata
// (reserved "weft." keys refused), Custom stores the host's data
// (reserved "weft/" kinds refused): all non-critical, none in the
// model's context.
func TestTreeLabelInfoCustom(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	start := nth(t, e.read(), journal.KindTurn, journal.PhaseStart, 1)
	for _, c := range []struct {
		name string
		call func() (journal.InboxRow, error)
		want error
	}{
		{"label", func() (journal.InboxRow, error) { return e.in.Label(ctx, e.k, user, "l1", start, "first") }, nil},
		{"relabel", func() (journal.InboxRow, error) { return e.in.Label(ctx, e.k, user, "l2", start, "start") }, nil},
		{"label unknown", func() (journal.InboxRow, error) { return e.in.Label(ctx, e.k, user, "l3", "nope", "x") }, ErrNoRecord},
		{"label empty", func() (journal.InboxRow, error) { return e.in.Label(ctx, e.k, user, "l4", start, "") }, ErrInboxInput},
		{"info", func() (journal.InboxRow, error) {
			return e.in.SetInfo(ctx, e.k, user, "i1", "Refunds", map[string]string{"a": "1", "b": "1"})
		}, nil},
		{"info meta only", func() (journal.InboxRow, error) {
			return e.in.SetInfo(ctx, e.k, user, "i2", "", map[string]string{"b": "2"})
		}, nil},
		{"info reserved", func() (journal.InboxRow, error) {
			return e.in.SetInfo(ctx, e.k, user, "i3", "x", map[string]string{"weft.public_id": "p"})
		}, ErrReservedKey},
		{"custom", func() (journal.InboxRow, error) {
			return e.in.Custom(ctx, e.k, user, "c1", "app/state", json.RawMessage(`{"x":1}`))
		}, nil},
		{"custom no data", func() (journal.InboxRow, error) { return e.in.Custom(ctx, e.k, user, "c2", "app/mark", nil) }, nil},
		{"custom reserved", func() (journal.InboxRow, error) {
			return e.in.Custom(ctx, e.k, user, "c3", "weft/pin", json.RawMessage(`"x"`))
		}, ErrReservedKey},
		{"custom no kind", func() (journal.InboxRow, error) { return e.in.Custom(ctx, e.k, user, "c4", "", nil) }, ErrInboxInput},
		{"custom not json", func() (journal.InboxRow, error) {
			return e.in.Custom(ctx, e.k, user, "c5", "app/x", json.RawMessage(`{`))
		}, ErrInboxInput},
	} {
		if _, err := c.call(); !errors.Is(err, c.want) || (c.want == nil) != (err == nil) {
			t.Fatalf("%s: %v, want %v", c.name, err, c.want)
		}
	}
	n := len(e.inbox())
	if row, err := e.in.SetInfo(ctx, e.k, user, "i4", "", nil); err != nil || row.Seq != 0 || len(e.inbox()) != n {
		t.Fatalf("empty SetInfo: %+v, %v: it offers nothing", row, err)
	}
	before := Transcript(e.fold())
	leaf := e.fold().Leaf
	e.run()
	s := e.fold()
	if s.Labels[start] != "start" || s.Title != "Refunds" || fmt.Sprint(s.Meta) != "map[a:1 b:2]" {
		t.Fatalf("labels %v title %q meta %v", s.Labels, s.Title, s.Meta)
	}
	if len(s.Customs) != 2 || s.Customs[0].Kind != "app/state" || string(s.Customs[0].Data) != `{"x":1}` ||
		s.Customs[1].Kind != "app/mark" || s.Customs[1].Data != nil {
		t.Fatalf("customs %+v", s.Customs)
	}
	for _, r := range e.read() {
		switch r.Kind {
		case journal.KindLabel, journal.KindInfo, journal.KindCustom:
			if r.Flags&journal.FlagCritical != 0 || r.Actor == nil || r.Actor.ID != "user" {
				t.Fatalf("%s record %+v", r.Kind, r)
			}
		}
	}
	if !slices.Equal(texts(Transcript(s)), texts(before)) {
		t.Fatalf("transcript changed: %v, was %v", texts(Transcript(s)), texts(before))
	}
	if s.Leaf == leaf {
		t.Fatal("session records attach to the line: the leaf moves to the last one")
	}
	e.turn("m2", "two")
	wantTexts(t, "the next turn's model", e.m.last(), "u:one", "a:re one", "u:two")
	if s := e.fold(); s.Title != "Refunds" {
		t.Fatalf("title %q", s.Title)
	}
	e.wellFormed()
}

// CustomMessage puts a host message in the model's context between
// turns; Pin marks a record that carries a message (critical, every
// branch). A pin of a record with no message is ErrNotPinnable; a custom
// message while a turn is open, ErrBusy.
func TestTreeCustomMessageAndPin(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	if _, err := e.in.CustomMessage(ctx, e.k, user, "n1", "note", core.User("remember the blue one")); err != nil {
		t.Fatal(err)
	}
	if _, err := e.in.CustomMessage(ctx, e.k, user, "n2", "", core.User("x")); !errors.Is(err, ErrInboxInput) {
		t.Fatalf("no kind: %v", err)
	}
	e.run()
	start := nth(t, e.read(), journal.KindTurn, journal.PhaseStart, 1)
	note := nth(t, e.read(), journal.KindCustomMessage, "", 1)
	if _, err := e.in.Pin(ctx, e.k, user, "p1", start); err != nil {
		t.Fatal(err)
	}
	if _, err := e.in.Pin(ctx, e.k, user, "p2", note); err != nil {
		t.Fatal(err)
	}
	if _, err := e.in.Label(ctx, e.k, user, "l1", start, "start"); err != nil {
		t.Fatal(err)
	}
	e.run()
	label := nth(t, e.read(), journal.KindLabel, "", 1)
	if _, err := e.in.Pin(ctx, e.k, user, "p3", label); !errors.Is(err, ErrNotPinnable) {
		t.Fatalf("pin a label: %v, want ErrNotPinnable", err)
	}
	if _, err := e.in.Pin(ctx, e.k, user, "p4", "nope"); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("pin unknown: %v, want ErrNoRecord", err)
	}
	s := e.fold()
	if !s.Pinned[start] || !s.Pinned[note] || len(s.Pinned) != 2 {
		t.Fatalf("pinned %v", s.Pinned)
	}
	for _, r := range e.read() {
		if (r.Kind == journal.KindPin || r.Kind == journal.KindCustomMessage) && r.Flags&journal.FlagCritical == 0 {
			t.Fatalf("%s is not critical", r.Kind)
		}
	}
	wantTexts(t, "transcript", Transcript(s), "u:one", "a:re one", "u:remember the blue one")
	e.turn("m2", "two")
	wantTexts(t, "the next turn's model", e.m.last(), "u:one", "a:re one", "u:remember the blue one", "u:two")

	// A pin holds on every branch.
	if _, err := e.in.Branch(ctx, e.k, user, "b1", ""); err != nil {
		t.Fatal(err)
	}
	e.run()
	if s := e.fold(); !s.Pinned[start] {
		t.Fatalf("pins after a branch: %v", s.Pinned)
	}

	e2 := newEnv(t)
	in2 := Inbox{Store: e2.store}
	_, release, done := busyRun(t, e2, in2, &steerModel{})
	if _, err := in2.CustomMessage(ctx, e2.k, user, "n1", "note", core.User("x")); !errors.Is(err, ErrBusy) {
		t.Fatalf("custom message mid-turn: %v, want ErrBusy", err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	e.wellFormed()
}

// Rollback cancels the open turn and branches back to before it, in the
// append that ends it: end, leaf (to the turn start's parent), the next
// turn's start. The next turn's model never sees the canceled turn.
func TestBusyRollbackBranchesBack(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	m := &steerModel{}
	_, release, done := busyRun(t, e, in, m)
	next, _, err := in.SendAs(ctx, e.k, alice, "m2", core.User("stop, new question"), BusyRollback)
	if err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if len(s.Turns) != 2 || s.Turns[0].Reason != EndCanceled || s.Turns[1].ID != next || !s.Turns[1].Ended {
		t.Fatalf("turns %+v", s.Turns)
	}
	rs := e.read()
	i := slices.IndexFunc(rs, func(r journal.StoredRecord) bool { return r.Kind == journal.KindLeaf })
	if i < 1 || rs[i-1].Phase != journal.PhaseEnd || rs[i+1].Phase != journal.PhaseStart || rs[i-1].At != rs[i+1].At {
		t.Fatalf("journal %v", shape(rs))
	}
	var lh journal.LeafHead
	if err := DecodeHead(rs[i].Head, &lh); err != nil || lh.Target != "" || lh.Abandoned {
		t.Fatalf("leaf head %s: the first turn's parent is the root", rs[i].Head)
	}
	wantTexts(t, "the next turn's model", m.shown[len(m.shown)-1], "u:stop, new question")
	wantTexts(t, "transcript", Transcript(s), "u:stop, new question", "a:done")
	e.wellFormed()
}

// A turn canceled before it started (a drop) is settled with an
// abandoned leaf back to before its start: its input never reaches the
// model, as a dropped send never did.
func TestCanceledQueuedTurnLeavesTranscript(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	m := &steerModel{}
	_, release, done := busyRun(t, e, in, m)
	if _, _, err := in.Send(ctx, e.k, alice, "m2", core.User("two")); err != nil {
		t.Fatal(err)
	}
	if _, err := dropAll(in, e.k, alice); err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if len(s.Turns) != 2 || s.Turns[1].Reason != EndCanceled {
		t.Fatalf("turns %+v", s.Turns)
	}
	rs := e.read()
	last := rs[len(rs)-1]
	var lh journal.LeafHead
	if last.Kind != journal.KindLeaf || DecodeHead(last.Head, &lh) != nil || !lh.Abandoned || rs[len(rs)-2].Phase != journal.PhaseEnd ||
		lh.Target != rs[len(rs)-4].ID {
		t.Fatalf("journal %v, leaf %s", shape(rs), last.Head)
	}
	wantTexts(t, "transcript", Transcript(s), "u:refund order 7", "a:", "t:", "a:done")
	e.wellFormed()
}

// The fold refuses a session record that breaks the tree's rules: a
// leaf, label or pin naming a record the journal does not hold, a leaf
// inside an open turn, a pin of a record with no message. Path refuses
// an unknown record.
func TestTreeFoldDamage(t *testing.T) {
	rec := treeRec
	start := rec(1, "r1", journal.KindTurn, journal.PhaseStart, `{"turn_id":"t1"}`, `{"role":"user","content":[{"type":"text","text":"hi"}]}`)
	label := rec(2, "r2", journal.KindLabel, "", `{"target":"r1"}`, `"x"`)
	for _, c := range []struct {
		name string
		rs   []journal.StoredRecord
	}{
		{"leaf to nothing", []journal.StoredRecord{rec(1, "r1", journal.KindLeaf, "", `{"target":"zz"}`, `{}`)}},
		{"leaf in an open turn", []journal.StoredRecord{start, rec(2, "r2", journal.KindLeaf, "", `{}`, `{}`)}},
		{"label of nothing", []journal.StoredRecord{rec(1, "r1", journal.KindLabel, "", `{"target":"zz"}`, `"x"`)}},
		{"pin of nothing", []journal.StoredRecord{rec(1, "r1", journal.KindPin, "", `{"target":"zz"}`, `{}`)}},
		{"pin of a label", []journal.StoredRecord{start, label, rec(3, "r3", journal.KindPin, "", `{"target":"r2"}`, `{}`)}},
		{"summary with no text", []journal.StoredRecord{rec(1, "r1", journal.KindBranchSummary, "", `{}`, `""`)}},
	} {
		if _, err := Fold("s1", c.rs); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v, want ErrDamaged", c.name, err)
		}
	}
	s, err := Fold("s1", []journal.StoredRecord{start, label})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.Path("zz"); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("Path of nothing: %v, want ErrNoRecord", err)
	}
	if p, err := s.Path(""); err != nil || len(p) != 0 {
		t.Fatalf("Path of the root: %v, %v", p, err)
	}
	if s.Leaf != "r2" {
		t.Fatalf("leaf %q: every record attaches to the line", s.Leaf)
	}
}

// answered fails unless every call in tr has its result in a tool
// message after it.
func answered(t *testing.T, what string, tr []core.Message, calls int) {
	t.Helper()
	open := map[string]bool{}
	n := 0
	for _, m := range tr {
		for _, p := range m.Content {
			switch p := p.(type) {
			case core.ToolCallPart:
				open[p.ID] = true
				n++
			case core.ToolResultPart:
				if !open[p.CallID] {
					t.Fatalf("%s: result for %q with no call before it", what, p.CallID)
				}
				delete(open, p.CallID)
			}
		}
	}
	if len(open) != 0 || n != calls {
		t.Fatalf("%s: %d calls, unanswered %v (transcript %v)", what, n, open, texts(tr))
	}
}

// A call's result is shown wherever it landed, whenever the call's model
// step is on the path: a late answer that applies after the session
// branched away is shown when it branches back, as news to a line that
// read the call's `unknown`.
func TestTreeLateResultOffPath(t *testing.T) {
	e := newEnv(t)
	email := stepByName(t, killedAtDispatch(t, e), ToolEmail)
	holder := email.Current().Head.Holder
	e.wake(e.worker(ScenarioATools(e.world), nil))
	if s := e.fold(); !s.Turn().Ended {
		t.Fatal("turn open")
	}
	end := nth(t, e.read(), journal.KindTurn, journal.PhaseEnd, 1)
	in := Inbox{Store: e.store}
	if _, err := in.Branch(ctx, e.k, user, "b1", ""); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker(ScenarioATools(e.world), nil))
	e.late(email.Step, 1, holder, `{"sent":true}`)
	e.wake(e.worker(ScenarioATools(e.world), nil))
	if _, err := in.Branch(ctx, e.k, user, "b2", end); err != nil {
		t.Fatal(err)
	}
	e.wake(e.worker(ScenarioATools(e.world), nil))
	s := e.fold()
	if r, _ := stepByName(t, s, ToolEmail).Settled(); r.Status != journal.ToolOK || !r.Late {
		t.Fatalf("late answer not applied: %+v", r)
	}
	tr := Transcript(s)
	if news := tr[len(tr)-1]; news.Role != core.RoleUser || !strings.HasSuffix(news.Text(), `: "{\"sent\":true}"`) {
		t.Fatalf("late answer not shown back on its line: %q", texts(tr))
	}
	answered(t, "back on the line", Transcript(s), 3)
	e.wellFormed()
}

// A branch into the middle of a turn (to a model result with calls, an
// intent, or one of several parallel results) shows every call with its
// result: the results belong to the model step, which is on the path.
func TestTreeBranchMidTurn(t *testing.T) {
	e := newEnv(t)
	e.offer("m1", "refund order 7")
	e.wake(e.worker(ScenarioATools(e.world), nil))
	rs := e.read()
	in := Inbox{Store: e.store}
	for i, target := range []string{
		nth(t, rs, journal.KindModel, journal.PhaseResult, 1),
		nth(t, rs, journal.KindTool, journal.PhaseIntent, 1),
		nth(t, rs, journal.KindTool, journal.PhaseResult, 1),
		nth(t, rs, journal.KindTool, journal.PhaseResult, 2),
	} {
		if _, err := in.Branch(ctx, e.k, user, fmt.Sprintf("b%d", i), target); err != nil {
			t.Fatal(err)
		}
		e.wake(e.worker(ScenarioATools(e.world), nil))
		s := e.fold()
		answered(t, fmt.Sprintf("branch %d", i), Transcript(s), 3)
		if got := roles(Transcript(s)); got != "uat" {
			t.Fatalf("branch %d: roles %q", i, got)
		}
	}
	e.wellFormed()
}

// A steer for a queued turn is recorded inside the running turn's line;
// it belongs to the queued turn, so a rollback of the running turn does
// not drop it: the queued turn's model is shown it after its input.
func TestBusyRollbackKeepsQueuedSteer(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	m := &steerModel{}
	_, release, done := busyRun(t, e, in, m)
	second, _, err := in.Send(ctx, e.k, alice, "m2", core.User("and order 8"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := in.Steer(ctx, e.k, alice, "s2", second, core.User("order 9 too")); err != nil {
		t.Fatal(err)
	}
	if _, _, err := in.SendAs(ctx, e.k, alice, "m3", core.User("stop, new question"), BusyRollback); err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	s := e.fold()
	if len(s.Turns) != 3 || s.Turns[2].ID != second || !s.Turns[2].Ended {
		t.Fatalf("turns %+v", s.Turns)
	}
	wantTexts(t, "the queued turn's model", m.shown[len(m.shown)-1],
		"u:stop, new question", "a:done", "u:and order 8", "u:order 9 too")
	e.wellFormed()
}

// treeRec is a hand-made stored record of the tree's kinds, critical as
// the engine writes them.
func treeRec(seq uint64, id, kind, phase string, head, payload string) journal.StoredRecord {
	r := journal.Record{Seq: seq, ID: id, Kind: kind, Phase: phase, Head: json.RawMessage(head), V: RecordV,
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Inline: []byte(payload)}}
	switch kind {
	case journal.KindTurn, journal.KindLeaf, journal.KindPin, journal.KindCustomMessage, journal.KindBranchSummary:
		r.Flags = journal.FlagCritical
	}
	return journal.StoredRecord{Record: r}
}

// A reserved name read back is not damage: an info naming a "weft." key
// or a custom of a "weft/" kind (non-critical) is skipped, as a record
// this reader does not know; a custom message of a "weft/" kind is
// critical, so it keeps this reader out (ErrUnsupported, as a newer
// record would).
func TestTreeFoldReservedNames(t *testing.T) {
	s, err := Fold("s1", []journal.StoredRecord{
		treeRec(1, "r1", journal.KindInfo, "", `{}`, `{"title":"T","meta":{"weft.public_id":"p"}}`),
		treeRec(2, "r2", journal.KindCustom, "", `{"kind":"weft/pin"}`, `"x"`),
		treeRec(3, "r3", journal.KindCustom, "", `{"kind":"app/x"}`, `"y"`),
	})
	if err != nil {
		t.Fatalf("reserved names: %v, want them skipped", err)
	}
	if s.Title != "" || len(s.Meta) != 0 || len(s.Customs) != 1 || s.Customs[0].Kind != "app/x" || s.Leaf != "r3" {
		t.Fatalf("title %q meta %v customs %+v leaf %q", s.Title, s.Meta, s.Customs, s.Leaf)
	}
	msg := `{"role":"user","content":[{"type":"text","text":"hi"}]}`
	_, err = Fold("s1", []journal.StoredRecord{treeRec(1, "r1", journal.KindCustomMessage, "", `{"kind":"weft/note"}`, msg)})
	if !errors.Is(err, ErrUnsupported) || errors.Is(err, ErrDamaged) {
		t.Fatalf("reserved custom message: %v, want ErrUnsupported", err)
	}
}

// A rollback near the segment's limit: the store takes the message only
// with room for its turn beyond what the open turn holds to close
// (journal.OfferRoom, journal.CancelRoom), and then the rollback always
// rolls back: the leaf takes the cancel record's place and the next
// start and its close are the message's room. One record short (two
// rows that apply to nothing hold the rest), the message is refused with
// the segment_records cap error and the running turn goes on. No wake
// fails.
func TestBusyRollbackFullSegment(t *testing.T) {
	smallSegment(t)
	for _, pads := range []int{0, 2} {
		t.Run(strconv.Itoa(pads), func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, "memory")
			// The answer of one call needs 11 records beside the record
			// kept for a cancel; with lookup running the open turn holds
			// 3 (a cancel record, lookup's result and the end) and 6 are
			// left for rows: a message needs 5.
			const r = 8
			e.fill(segmentRecords - r - 6)
			in := Inbox{Store: e.store}
			m := &steerModel{}
			_, release, done := busyRun(t, e, in, m)
			for i := range pads {
				if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: "pad" + strconv.Itoa(i), From: "api"}); err != nil {
					t.Fatal(err)
				}
			}
			_, _, err := in.SendAs(ctx, e.k, alice, "m2", core.User("stop, new question"), BusyRollback)
			release()
			if werr := recv(t, done, "the wake"); werr != nil {
				t.Fatalf("wake: %v", werr)
			}
			s := e.fold()
			if pads > 0 {
				var ce *journal.CapError
				if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords {
					t.Fatalf("send = %v, want the segment_records cap error", err)
				}
				if len(s.Turns) != 1 || !s.Turn().Ended || s.Turn().Reason == EndCanceled {
					t.Fatalf("turns %+v, want the running turn to go on", s.Turns)
				}
				e.wellFormed()
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if leaves := len(recsOf(e.read(), journal.KindLeaf)); leaves != 1 {
				t.Fatalf("%d leaves, want the rollback", leaves)
			}
			if len(s.Turns) != 2 || s.Turns[0].Reason != EndCanceled || !s.Turns[1].Ended {
				t.Fatalf("turns %+v", s.Turns)
			}
			e.wellFormed()
		})
	}
}

// A waiting message holds its room (journal.OfferRoom): an append that
// would fill the segment into it is refused with the segment_records cap
// error and stores nothing (journal.CheckBatchRoom); one that leaves it
// is taken, and the message's turn then starts and closes in it. With
// no room for a model step, the turn ends EndModelError naming the room
// before its model call. No wake fails.
func TestTurnStartNeedsRoom(t *testing.T) {
	smallSegment(t)
	held := int(journal.OfferRoom(journal.OfferMessage))
	for _, r := range []int{held - 1, held} {
		t.Run(strconv.Itoa(r), func(t *testing.T) {
			t.Parallel()
			e := newEnvOn(t, "memory")
			e.offer("msg1", "hello")
			// Fill the segment to r records short of the cap; the
			// filler's lease lapses (no release while the row waits, J10).
			l, err := e.store.Claim(ctx, e.k, "w0", ttl, journal.ReaderRange{Lo: LoopProto, Hi: LoopProto})
			if err != nil {
				t.Fatal(err)
			}
			recs := make([]journal.Record, segmentRecords-r)
			for i := range recs {
				recs[i] = e.rec(journal.KindInbox, journal.PhaseNote, "", 0, journal.InputHead{InputID: strconv.Itoa(i + 1)}, `{}`)
				recs[i].ID, recs[i].Flags, recs[i].Attempt = "fill-"+strconv.Itoa(i+1), 0, 0
			}
			_, _, err = e.store.Append(ctx, e.k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{Records: recs})
			if r < held {
				var ce *journal.CapError
				if !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords {
					t.Fatalf("append into the message's room = %v, want the segment_records cap error", err)
				}
				if st := e.stat(); st.HeadSeq != 0 {
					t.Fatalf("head %d, want nothing stored", st.HeadSeq)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			e.clk.Add(ttl + 1)
			w := e.worker(nil, nil)
			w.Model = ScriptedModel{World: e.world, Script: ScenarioA}
			if err := e.wakeBounded(w); err != nil {
				t.Fatalf("wake: %v", err)
			}
			s := e.fold()
			if len(s.Turns) != 1 || !s.Turn().Ended || s.Turn().Reason != EndModelError || !strings.Contains(string(s.Turn().EndPayload), "room") {
				t.Fatalf("turn %+v", s.Turns)
			}
			e.wellFormed()
		})
	}
}

// An info record stores only what was sent: a metadata-only SetInfo
// writes no title (the fold keeps the one before). Branch refuses a leaf
// record as its target (ErrNoRecord): a leaf is a move, not a place.
func TestTreeInfoAsSentAndLeafTarget(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	if _, err := e.in.SetInfo(ctx, e.k, user, "i1", "Refunds", nil); err != nil {
		t.Fatal(err)
	}
	e.run()
	if _, err := e.in.SetInfo(ctx, e.k, user, "i2", "", map[string]string{"a": "1"}); err != nil {
		t.Fatal(err)
	}
	e.run()
	infos := recsOf(e.read(), journal.KindInfo)
	if len(infos) != 2 || string(infos[1].Payload.Inline) != `{"meta":{"a":"1"}}` {
		t.Fatalf("%d info records, the last %s", len(infos), infos[len(infos)-1].Payload.Inline)
	}
	if s := e.fold(); s.Title != "Refunds" {
		t.Fatalf("title %q", s.Title)
	}

	if _, err := e.in.Branch(ctx, e.k, user, "b1", ""); err != nil {
		t.Fatal(err)
	}
	e.run()
	leaf := nth(t, e.read(), journal.KindLeaf, "", 1)
	n := len(e.inbox())
	if _, err := e.in.Branch(ctx, e.k, user, "b2", leaf); !errors.Is(err, ErrNoRecord) {
		t.Fatalf("branch to a leaf record: %v, want ErrNoRecord", err)
	}
	if len(e.inbox()) != n {
		t.Fatal("a refused branch offered a row")
	}
	e.wellFormed()
}

// SummarizeLeft summarizes what the model saw of the branch being
// left — the compacted view — not its raw records: a compaction on the
// branch, whose kept records start past the branch point, shows its
// summary and the records from its first kept one, never the records it
// replaced. A compaction whose kept records reach back before the branch
// point covers shared history: its summary is left out, and only the
// branch's own kept records are summarized.
func TestTreeSummarizeLeftCompacted(t *testing.T) {
	e := newTreeEnv(t)
	e.turn("m1", "one")
	e.turn("m2", "two")
	e.turn("m3", "three")
	rs := e.read()
	first, start3 := nth(t, rs, journal.KindModel, journal.PhaseResult, 1), nth(t, rs, journal.KindTurn, journal.PhaseStart, 3)
	if _, err := e.in.ApplyCompaction(ctx, e.k, user, "c1", Compaction{Leaf: e.fold().Leaf, Summary: "they asked two",
		FirstKept: start3, TokensBefore: 42}); err != nil {
		t.Fatal(err)
	}
	e.run()
	e.turn("m4", "four")
	var left []core.Message
	sum := SummarizeLeft(func(_ context.Context, msgs []core.Message) (string, error) {
		left = msgs
		return "summary", nil
	})
	if _, err := e.in.Branch(ctx, e.k, user, "b1", first, sum); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, "the summarizer", left, "u:<weft-summary>\nthey asked two\n</weft-summary>", "u:three", "a:re three", "u:four", "a:re four")

	// A compaction that keeps everything from turn one on: its summary
	// covers nothing of the branch alone.
	e2 := newTreeEnv(t)
	e2.turn("m1", "one")
	e2.turn("m2", "two")
	rs = e2.read()
	start1, second := nth(t, rs, journal.KindTurn, journal.PhaseStart, 1), nth(t, rs, journal.KindModel, journal.PhaseResult, 1)
	if _, err := e2.in.ApplyCompaction(ctx, e2.k, user, "c1", Compaction{Leaf: e2.fold().Leaf, Summary: "nothing yet",
		FirstKept: start1, TokensBefore: 42}); err != nil {
		t.Fatal(err)
	}
	e2.run()
	e2.turn("m3", "three")
	if _, err := e2.in.Branch(ctx, e2.k, user, "b1", second, sum); err != nil {
		t.Fatal(err)
	}
	wantTexts(t, "the summarizer", left, "u:two", "a:re two", "u:three", "a:re three")
}
