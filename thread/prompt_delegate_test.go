package thread_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// delegation runs the task of a delegation that Delegate returned and
// gives the instructions its model was sent.
func (r *pathRig) delegation(turn *thread.Turn) string {
	r.t.Helper()
	before := len(systems(r.kidsModel))
	r.children()
	if res, err := restOf(r.t, turn); err != nil {
		r.t.Fatalf("the delegation is %v, %v", res.State, err)
	}
	got := systems(r.kidsModel)
	if len(got) != before+1 {
		r.t.Fatalf("the delegation's model was asked %d times, want once", len(got)-before)
	}
	return got[before]
}

func (r *pathRig) delegate(key, task string) *thread.Turn {
	r.t.Helper()
	turn, err := r.s.Delegate(r.t.Context(), r.kid, task, thread.IdempotencyKey(key))
	r.must(err)
	return turn
}

func oks(n int) []wefttest.Step { return slices.Repeat([]wefttest.Step{wefttest.Say("ok")}, n) }

// A delegation gets the values of the session's newest run on its branch:
// an open one's too, never those steered into it, and those a run that
// failed for another value left set.
func TestDelegateValuesOfTheNewestRun(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := newPathRig(t, st, append([]wefttest.Step{wefttest.Say("ok"), wefttest.Say("ok"), wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})}, oks(3)...))
		want := func(key, text string) {
			t.Helper()
			if got := r.delegation(r.delegate(key, "look")); got != text {
				t.Errorf("%s was sent %q, want %q", key, got, text)
			}
		}
		r.run("one", thread.Values(vals{"customer": "Acme"}))
		first := mustLeaf(t, r.s)
		r.run("two", thread.Values(vals{"customer": "Zeta", "tone": "dry"}))
		want("newest", "kid Zeta dry")
		r.must(r.s.Branch(t.Context(), first))
		wakeBy(t, r.w, r.s)
		want("branched", "kid Acme friendly")
		r.run("three", thread.Values(vals{"tone": "calm"}))
		r.run("steer", thread.Values(vals{"customer": "Zeta"}), thread.BusySteer)
		want("open", "kid Acme calm")
		r.approve(r.s)
		want("steered", "kid Acme calm")
	})

	// The newest run has no text: its message cleared the customer.
	r := newPathRig(t, thread.Memory(), oks(1))
	r.run("one", thread.Values(vals{"customer": "Acme"}))
	r.run("two", thread.Values(vals{"customer": nil, "tone": "dry"}))
	toneOnly := mustDefineAs(t, "tones", core.New(r.kidsModel), thread.Instructions(mustPrompt(t, "tones", "---\nvalues: {tone: string}\n---\nkid {{.tone}}")))
	turn, err := r.s.Delegate(t.Context(), toneOnly, "look", thread.IdempotencyKey("d1"))
	r.must(err)
	r.w = mustWorker(t, r.st, r.lead, toneOnly)
	if got := r.delegation(turn); got != "kid dry" {
		t.Errorf("the delegation was sent %q", got)
	}
}

// What a run could not start from is refused, and nothing is created: a
// session that never ran, a required value that was cleared, one of
// another type. The error names the value and never holds one.
func TestDelegateRefusesForValues(t *testing.T) {
	number := func(t *testing.T) *thread.Definition {
		return mustDefineAs(t, "kid", core.New(wefttest.Script()), thread.Instructions(mustPrompt(t, "kid", "---\nvalues: {customer: number}\n---\n{{.customer}}")))
	}
	for _, c := range []struct {
		row  string
		runs []vals
		def  func(*testing.T) *thread.Definition
		want string
	}{
		{"never ran", nil, nil, `prompt "kid": value "customer" is missing`},
		{"cleared", []vals{{"customer": "Acme"}, {"customer": nil}}, nil, `value "customer" is missing`},
		{"another type", []vals{{"customer": "Acme"}}, number, `value "customer" is set with another type: it must be a number`},
	} {
		t.Run(c.row, func(t *testing.T) {
			r := newPathRig(t, thread.Memory(), oks(2))
			for _, v := range c.runs {
				r.run("go", thread.Values(v))
			}
			def := r.kid
			if c.def != nil {
				def = c.def(t)
			}
			turn, err := r.s.Delegate(t.Context(), def, "look", thread.IdempotencyKey("d1"))
			if turn != nil || !errors.Is(err, thread.ErrPrompt) || !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), c.want) || strings.Contains(err.Error(), "Acme") {
				t.Errorf("Delegate = %v, %v; want ErrPrompt and ErrBadInput with %s", turn, err, c.want)
			}
			if kids := childrenOf(t, t.Context(), r.s); len(kids) != 0 {
				t.Errorf("children %v", kids)
			}
		})
	}
}

// A repeat of a delegation is the first one, with the first one's values,
// whatever the session's are by then and wherever the task is: waiting,
// running, done. Another task or definition is a conflict still.
func TestDelegateRepeatKeepsItsValues(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		r := newPathRig(t, st, oks(4))
		r.run("one", thread.Values(vals{"customer": "Acme"}))
		first := r.delegate("d1", "look")
		again := func(when string) {
			t.Helper()
			if turn := r.delegate("d1", "look"); turn.ID() != first.ID() {
				t.Errorf("%s: the repeat is turn %s, want the first", when, turn.ID())
			}
			if _, err := r.s.Delegate(t.Context(), r.kid, "another", thread.IdempotencyKey("d1")); !errors.Is(err, thread.ErrConflict) {
				t.Errorf("%s: another task: %v, want ErrConflict", when, err)
			}
			for _, other := range []*thread.Definition{r.named("other"), mustDefineAs(t, "bare", core.New(wefttest.Script()))} {
				if _, err := r.s.Delegate(t.Context(), other, "look", thread.IdempotencyKey("d1")); !errors.Is(err, thread.ErrConflict) {
					t.Errorf("%s: another definition: %v, want ErrConflict", when, err)
				}
			}
			// The definition as a program without its prompt has it.
			bare := mustDefineAs(t, "kid", core.New(wefttest.Script()))
			if turn, err := r.s.Delegate(t.Context(), bare, "look", thread.IdempotencyKey("d1")); err != nil || turn.ID() != first.ID() {
				t.Errorf("%s: the definition without a prompt: %v", when, err)
			}
		}
		r.run("two", thread.Values(vals{"customer": "Zeta"}))
		again("waiting, other values")
		r.run("three", thread.Values(vals{"customer": nil}))
		again("waiting, a value cleared")
		if got := r.delegation(first); got != "kid Acme friendly" {
			t.Errorf("the task was sent %q", got)
		}
		again("done")
		if kids := childrenOf(t, t.Context(), r.s); len(kids) != 1 {
			t.Errorf("children %v, want one", kids)
		}
	})
}

// named is a definition name with the kid's prompt.
func (r *pathRig) named(name string) *thread.Definition {
	return mustDefineAs(r.t, name, core.New(wefttest.Script()), shortPrompt(r.t, name))
}

// A Delegate that died before its message was offered leaves no values:
// the repeat gives those of the session now. One that died after it left
// them.
func TestDelegateValuesAfterACrash(t *testing.T) {
	for at, want := range map[string]string{
		"create-before": "kid Zeta friendly", "create-after": "kid Zeta friendly", "offer-before": "kid Zeta friendly", "offer-after": "kid Acme friendly",
	} {
		t.Run(at, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				js := open(t, time.Now)
				r := newPathRig(t, over(t, js), oks(3))
				r.run("one", thread.Values(vals{"customer": "Acme"}))
				crashed := over(t, &crashStore{Store: js, at: at}, thread.ExternalWorkers())
				if _, err := crashed.Session(r.s.Key()).Delegate(t.Context(), r.kid, "look", thread.IdempotencyKey("d1")); !errors.Is(err, errCrashed) {
					t.Fatalf("the crashing Delegate: %v", err)
				}
				r.run("two", thread.Values(vals{"customer": "Zeta"}))
				if got := r.delegation(r.delegate("d1", "look")); got != want {
					t.Errorf("the task was sent %q, want %q", got, want)
				}
				if kids := childrenOf(t, t.Context(), r.s); len(kids) != 1 {
					t.Errorf("children %v, want one", kids)
				}
			})
		})
	}
}

// racingStore gives another call its turn just before this one creates
// the child.
type racingStore struct {
	journal.Store
	race func()
}

func (s *racingStore) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if race := s.race; race != nil {
		s.race = nil
		race()
	}
	return s.Store.Create(ctx, h)
}

// Two calls of one key that read the session before and after its values
// changed are one delegation, with the values of the one that offered
// first.
func TestDelegateValuesRace(t *testing.T) {
	js := newMemJournal()
	r := newPathRig(t, over(t, js), oks(3))
	r.run("one", thread.Values(vals{"customer": "Acme"}))
	var first *thread.Turn
	slow := over(t, &racingStore{Store: js, race: func() {
		r.run("two", thread.Values(vals{"customer": "Zeta"}))
		first = r.delegate("d1", "look")
	}}, thread.ExternalWorkers())
	turn, err := slow.Session(r.s.Key()).Delegate(t.Context(), r.kid, "look", thread.IdempotencyKey("d1"))
	if err != nil || turn.ID() != first.ID() {
		t.Fatalf("the slower call: %v, %v; want the first one's turn", turn, err)
	}
	if got := r.delegation(first); got != "kid Zeta friendly" {
		t.Errorf("the task was sent %q", got)
	}
}

// A delegation to a definition with no prompt costs what it did: neither
// call reads the session's records, or the child's.
func TestDelegateCostWithoutAPrompt(t *testing.T) {
	js := newMemJournal()
	r := newPathRig(t, over(t, js), oks(1))
	r.run("one", thread.Values(vals{"customer": "Acme"}))
	bare := mustDefineAs(t, "bare", core.New(wefttest.Script()))
	c := &sendCalls{Store: js}
	front := over(t, c, thread.ExternalWorkers()).Session(r.s.Key())
	for _, call := range []struct{ what, want string }{{"the first call", "List List Stat List Stat Offer"}, {"a repeat", "List List Stat List List Stat Offer"}} {
		c.names = nil
		if _, err := front.Delegate(t.Context(), bare, "look", thread.IdempotencyKey("d1")); err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(c.names, " "); got != call.want {
			t.Errorf("%s: %s, want %s", call.what, got, call.want)
		}
	}
}

// notUsed are the log lines that say a value was not used.
func notUsed(log *bytes.Buffer) []string {
	var out []string
	for l := range strings.Lines(log.String()) {
		if strings.Contains(l, "not used") {
			out = append(out, l)
		}
	}
	return out
}

func wantOneUnused(t *testing.T, log *bytes.Buffer, parts ...string) {
	t.Helper()
	lines := notUsed(log)
	if len(lines) != 1 {
		t.Fatalf("%d log lines %q, want one", len(lines), lines)
	}
	for _, part := range parts {
		if !strings.Contains(lines[0], part) {
			t.Errorf("the log line %q has no %q", lines[0], part)
		}
	}
}

// A value of the session that the delegation's prompt declares with another
// type counts as not set, and an older one that would fit never comes back
// in its place: the default counts, with one log line, or the delegation is
// refused.
func TestDelegateValueOfAnotherType(t *testing.T) {
	var log bytes.Buffer
	was := slog.Default()
	slog.SetDefault(slog.New(slog.NewTextHandler(&log, nil)))
	defer slog.SetDefault(was)
	st := thread.Memory(thread.ExternalWorkers())
	r := newPathRig(t, st, oks(1))
	front := over(t, thread.JournalOf(st), thread.ExternalWorkers()).Session(r.s.Key()) // knows no prompt
	mustSend(t, front, "one", thread.Values(vals{"customer": "Acme", "order": "A1"}))
	wakeBy(t, r.w, r.s)
	mustSend(t, front, "two", thread.Values(vals{"customer": nil, "order": 17}))
	wakeBy(t, r.w, r.s)

	order := func(name, decl string) *thread.Definition {
		return mustDefineAs(t, name, core.New(r.kidsModel), thread.Instructions(mustPrompt(t, name, "---\nvalues: {order: "+decl+"}\n---\norder {{.order}}")))
	}
	log.Reset()
	turn, err := r.s.Delegate(t.Context(), order("needs", "string"), "look", thread.IdempotencyKey("d1"))
	if want := `value "order" is set with another type: it must be a string`; turn != nil || !errors.Is(err, thread.ErrPrompt) || !strings.Contains(err.Error(), want) {
		t.Errorf("Delegate = %v, %v; want ErrPrompt with %s", turn, err, want)
	}
	if kids := childrenOf(t, t.Context(), r.s); len(kids) != 0 || len(notUsed(&log)) != 0 {
		t.Errorf("children %v, log %s", kids, &log)
	}
	def := order("orders", "{type: string, default: none}")
	if turn, err = r.s.Delegate(t.Context(), def, "look", thread.IdempotencyKey("d2")); err != nil {
		t.Fatal(err)
	}
	wantOneUnused(t, &log, "order", "prompt=orders", "session=s1", "another type")
	r.w = mustWorker(t, st, r.lead, def)
	if got := r.delegation(turn); got != "order none" {
		t.Errorf("the task was sent %q", got)
	}
}

// A value set under a version of the prompt that declared it, which the
// version of now does not, is of no use to a subagent that declares it with
// another type: the call goes on with the subagent's default.
func TestSubagentValueOfAnotherType(t *testing.T) {
	st := thread.Memory()
	v1 := mustDefineAs(t, "lead", core.New(wefttest.Script(oks(1)...)), thread.Instructions(mustPrompt(t, "lead", "---\nvalues: {customer: string, region: number}\n---\nlead {{.customer}} {{.region}}")))
	s := startAt(t, st, "s1", v1)
	w := mustWorker(t, st, v1)
	mustSend(t, s, "one", thread.Values(vals{"customer": "Acme", "region": 7}))
	wakeBy(t, w, s)

	var log bytes.Buffer
	logger := core.Logger(slog.New(slog.NewTextHandler(&log, nil)))
	m, km := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "ask", ID: "c1", Args: `{"prompt":"look"}`}), wefttest.Say("ok")), wefttest.Script(wefttest.Say("found"))
	kid := mustDefineAs(t, "kid", core.New(km), thread.Instructions(mustPrompt(t, "kid", "---\nvalues: {customer: string, region: {type: string, default: EU}}\n---\nkid {{.customer}} {{.region}}")))
	v2 := mustDefineAs(t, "lead", core.New(m, logger), thread.Instructions(mustPrompt(t, "lead", "---\nvalues: {customer: string}\n---\nlead {{.customer}}")), thread.Subagent("ask", "Asks.", kid, thread.ToolPolicy(core.NoApproval())))
	r := &pathRig{t: t, st: st, w: mustWorker(t, st, v2), s: s}
	turn := r.run("two")
	var lines []string
	for _, l := range notUsed(&log) {
		if strings.Contains(l, "prompt=kid") {
			lines = append(lines, l)
		}
	}
	if len(lines) != 1 || !strings.Contains(lines[0], "region") || strings.Contains(lines[0], "customer") {
		t.Errorf("log lines %q, want one naming region", lines)
	}
	r.children()
	if res, err := restOf(t, turn); err != nil || res.State != thread.TurnAnswered {
		t.Errorf("the lead's run is %v, %v", res.State, err)
	}
	if got := systems(km); !slices.Equal(got, []string{"kid Acme EU"}) {
		t.Errorf("the subagent was sent %q", got)
	}
}

// A task that fits alone and not with its values is refused before the
// child exists.
func TestDelegateTaskTooLargeWithItsValues(t *testing.T) {
	r := newPathRig(t, thread.Memory(), oks(1))
	r.run("one", thread.Values(vals{"customer": longText(60_000)}))
	task := longText(2<<20 - 30_000)
	if turn, err := r.s.Delegate(t.Context(), r.kid, task, thread.IdempotencyKey("d1")); turn != nil || !errors.Is(err, thread.ErrCap) || !strings.Contains(err.Error(), "the task with its values") {
		t.Errorf("Delegate = %v, %.300v; want ErrCap", turn, err)
	}
	if kids := childrenOf(t, t.Context(), r.s); len(kids) != 0 {
		t.Errorf("children %v", kids)
	}
	bare := mustDefineAs(t, "bare", core.New(wefttest.Script()))
	if _, err := r.s.Delegate(t.Context(), bare, task, thread.IdempotencyKey("d2")); err != nil {
		t.Errorf("the task alone: %v", err)
	}
}

// A repeat finds the task also where the child took it while another run of
// its own was open: queued in its records.
func TestDelegateRepeatOfAQueuedTask(t *testing.T) {
	js := newMemJournal()
	r := newPathRig(t, over(t, js), oks(3))
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	r.kidsModel = wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("ok"), wefttest.Say("found"))
	r.kid = mustDefineAs(t, "kid2", core.New(r.kidsModel, refund), shortPrompt(t, "kid2"))
	r.w = mustWorker(t, r.st, r.lead, r.kid)
	r.run("one", thread.Values(vals{"customer": "Acme"}))
	crashed := over(t, &crashStore{Store: js, at: "create-after"}, thread.ExternalWorkers())
	if _, err := crashed.Session(r.s.Key()).Delegate(t.Context(), r.kid, "look", thread.IdempotencyKey("d1")); !errors.Is(err, errCrashed) {
		t.Fatalf("the crashing Delegate: %v", err)
	}
	child := r.st.Session(thread.SessionKey{ID: childrenOf(t, t.Context(), r.s)[0]})
	mustSend(t, child, "mine first", thread.Values(vals{"customer": "Own"}))
	wakeBy(t, r.w, child) // waits for its approval
	first := r.delegate("d1", "look")
	wakeBy(t, r.w, child)
	if rows, err := js.Inbox(t.Context(), child.Key(), 0); err != nil || len(rows) != 0 {
		t.Fatalf("the child's inbox: %v, %v; want the task taken", rows, err)
	}
	r.run("two", thread.Values(vals{"customer": nil}))
	if again := r.delegate("d1", "look"); again.ID() != first.ID() {
		t.Errorf("the repeat is turn %s, want %s", again.ID(), first.ID())
	}
	if _, err := r.s.Delegate(t.Context(), r.kid, "another", thread.IdempotencyKey("d1")); !errors.Is(err, thread.ErrConflict) {
		t.Errorf("another task: %v, want ErrConflict", err)
	}
	r.approve(child)
	if got := systems(r.kidsModel); !slices.Equal(got, []string{"kid2 Own plain", "kid2 Own plain", "kid2 Acme friendly"}) {
		t.Errorf("the child was sent %q", got)
	}
}
