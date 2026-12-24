package engine_test

import (
	"context"
	"errors"
	"strings"
	"testing"

	. "github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// A click stored too early still waits when the later one comes: the later
// one is a row of its own, once, and a worker that reads the early one
// between two tries does not make a third.
func TestLaterClickAfterAnEarlyOne(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		early := e.click("lea", notDone, "nothing there")
		e.lands()
		later := e.click("lea", notDone, "nothing there")
		if later.Seq == early.Seq {
			t.Fatal("the later click is the early row")
		}
		if again := e.click("lea", notDone, "nothing there"); again.Seq != later.Seq {
			t.Fatalf("the later click again is row %d, want %d", again.Seq, later.Seq)
		}
		ts := e.first()
		in := Inbox{Store: &readHook{Store: e.store, after: func() { e.eaten(early) }}}
		if again, err := in.Resolve(ctx, e.k, Verified("lea"), ts.Step, 1, notDone, "nothing there", ttl); err != nil || again.Seq != later.Seq {
			t.Fatalf("while the early row is read, the later click again is row %d, %v; want %d", again.Seq, err, later.Seq)
		}
		if again := e.click("lea", notDone, "nothing there"); again.Seq != later.Seq {
			t.Fatalf("once the early row is read, the later click again is row %d, want %d", again.Seq, later.Seq)
		}
		e.run()
		e.want(journal.ToolError, notDone, 1, "")
	})
}

// readHook runs after between the read of the inbox and the read of the
// records that follows it.
type readHook struct {
	journal.Store
	after func()
}

func (h *readHook) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	rows, err := h.Store.Inbox(ctx, k, limit)
	h.after()
	return rows, err
}

// A worker applies the click while the same click is given again: the
// second try gets the first row back, consumed, and stores no other.
func TestSameClickWhileItIsApplied(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		first := e.click("lea", done, "I saw it")
		ts := e.first()
		in := Inbox{Store: &readHook{Store: e.store, after: e.run}}
		again, err := in.Resolve(ctx, e.k, Verified("lea"), ts.Step, 1, done, "I saw it", ttl)
		if err != nil || again.Seq != first.Seq || again.ConsumedBy == 0 {
			t.Fatalf("the click again = %+v, %v; want row %d, consumed", again, err, first.Seq)
		}
		e.want(journal.ToolOK, done, 1)
	})
}

// The order a wake takes the rows in, as a reader tells it: a "done" before
// the tool's failure, the tool before "not done", an older attempt's success against "not done", and nothing of a
// row that can only become a note.
func TestWaitingAnswers(t *testing.T) {
	read := func(e *payEnv) UnknownInfo {
		t.Helper()
		var got []UnknownInfo
		if err := NewViews(e.store).View(ctx, e.k, func(v *View) error {
			got = UnknownCalls(v, e.inbox(), ttl)
			return nil
		}); err != nil || len(got) != 1 {
			t.Fatalf("unknown calls %+v, %v; want one", got, err)
		}
		return got[0]
	}
	onBackends(t, func(t *testing.T, e *payEnv) {
		if u := read(e); u.Answer != nil || u.Ref.Attempt != 1 || !strings.HasSuffix(u.Ref.Step, ".c1") || u.Turn == "" {
			t.Fatalf("open: %+v", u)
		}
		e.click("tom", notDone, "nothing there") // too early for ever
		if u := read(e); u.Answer != nil {
			t.Fatalf("an early click reads as %+v", u.Answer)
		}
		e.click("lea", done, "I saw it")
		if a := read(e).Answer; a == nil || a.By != "lea" || a.Outcome != done || a.Text != "I saw it" || a.Row == 0 {
			t.Fatalf("a click waits: %+v", a)
		}
		e.answers(journal.ToolError, `{"error":"declined"}`)
		if a := read(e).Answer; a == nil || a.By != "lea" || a.Outcome != done || a.Row == 0 {
			t.Fatalf("the tool's failure waits behind it: %+v", a)
		}
		e.run()
		if u := read(e); u.Answer == nil || u.Answer.By != "lea" || u.Answer.Row != 0 || len(u.Conflicts) != 1 || u.Conflicts[0].Text != "declined" {
			t.Fatalf("applied: %+v", u)
		}
	})
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		e.click("lea", notDone, "nothing there")
		e.answers(journal.ToolError, `{"error":"declined"}`)
		u := read(e)
		if a := u.Answer; a == nil || a.By != "" || a.Outcome != UnknownFailed || a.Text != "declined" || a.Row == 0 {
			t.Fatalf("the tool's failure waits before \"not done\": %+v", a)
		}
		if a, b := u.Refuses(done, e.clk.Now()), u.Refuses(notDone, e.clk.Now()); a != "" || b != ResolveAnswered {
			t.Fatalf("while it waits done is refused %q, not done %q", a, b)
		}
		e.run()
		if u := read(e); u.Answer == nil || u.Answer.Outcome != UnknownFailed || u.Refuses(done, e.clk.Now()) != ResolveAnswered {
			t.Fatalf("applied: %+v", u)
		}
	})
}

// besideRows are a person's answer and the tool's own for one call, and
// what the call reads when one wake finds both, or with a wake after the
// person's.
var besideRows = []struct {
	name, click, tool, payload string
	one, between               beside
}{
	{"done, the tool failed", done, journal.ToolError, `{"error":"declined"}`,
		beside{journal.ToolOK, done, NoteResolvedConflict}, beside{journal.ToolOK, done, NoteResolvedConflict}},
	{"done, the tool denied", done, journal.ToolDenied, `{"error":"not allowed"}`,
		beside{journal.ToolOK, done, NoteResolvedConflict}, beside{journal.ToolOK, done, NoteResolvedConflict}},
	{"done, the tool paid", done, journal.ToolOK, `"re_123"`,
		beside{journal.ToolOK, "", NoteResolveRefused}, beside{journal.ToolOK, done, ""}},
	{"not done, the tool paid", notDone, journal.ToolOK, `"re_123"`,
		beside{journal.ToolOK, "", NoteResolveRefused}, beside{journal.ToolError, notDone, NoteResolvedConflict}},
	{"not done, the tool failed", notDone, journal.ToolError, `{"error":"declined"}`,
		beside{journal.ToolError, "", NoteResolveRefused}, beside{journal.ToolError, notDone, ""}},
}

type beside struct{ status, resolved, note string }

// A person's answer and the tool's to one call: of the two that one wake
// finds, the one that says it took effect goes first, in whatever order
// they came.
func TestAnswerBesideTheTools(t *testing.T) {
	for _, c := range besideRows {
		for _, order := range []string{"person first", "tool first", "a wake between"} {
			t.Run(c.name+", "+order, func(t *testing.T) {
				onBackends(t, func(t *testing.T, e *payEnv) {
					e.lands()
					want := c.one
					if order == "tool first" {
						e.answers(c.tool, c.payload)
					}
					e.click("lea", c.click, "I looked")
					if order == "a wake between" {
						want = c.between
						e.run()
					}
					if order != "tool first" {
						e.answers(c.tool, c.payload)
					}
					e.run()
					e.want(want.status, want.resolved, 1, want.note)
				})
			})
		}
	}
}

// A worker that dies at any point while both answers wait, also between the
// two, leaves the same end to the next.
func TestAnswerBesideTheToolsCrashes(t *testing.T) {
	for _, c := range besideRows {
		t.Run(c.name, func(t *testing.T) {
			for _, b := range backends {
				between := false
				for at, killed := 1, true; killed; at++ {
					e := newPayEnv(t, b)
					e.lands()
					e.click("lea", c.click, "I looked")
					e.answers(c.tool, c.payload)
					n := 0
					err := e.worker(func(Boundary) bool { n++; return n == at }).Wake(ctx, e.k)
					if killed = n >= at; killed && !errors.Is(err, ErrKilled) {
						t.Fatalf("%s, boundary %d: %v", b, at, err)
					}
					between = between || killed && len(e.inbox()) == 1
					e.clk.Add(2 * ttl)
					e.run()
					e.want(c.one.status, c.one.resolved, 1, c.one.note)
					if at > 50 {
						t.Fatal("no end")
					}
				}
				if !between {
					t.Fatalf("%s: no kill came between the two", b)
				}
			}
		})
	}
}

// Two people and the tool's failure in one wake: "done" goes before the
// failure though "not done" came first, and nobody's words are lost.
func TestDoneBehindNotDoneAndAFailure(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		e.click("lea", notDone, "nothing there")
		e.answers(journal.ToolError, `{"error":"declined"}`)
		e.click("tom", done, "I saw it")
		e.run()
		e.want(journal.ToolOK, done, 1, NoteResolvedConflict, NoteResolveRefused)
	})
}

// The order holds too where the open turn first gets a text of its own,
// which may fail and close the calls.
func TestAnswerBesideTheToolsBeforeAText(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.m.answer = func(int, Request) (Response, error) { return askRefund("c2"), nil }
		e.offer("q2", "again")
		models := 0
		w := e.worker(func(b Boundary) bool {
			if b.Kind == BModelBefore {
				models++
			}
			return models == 2 // c2 is unknown, its turn open
		})
		if err := w.Wake(ctx, e.k); !errors.Is(err, ErrKilled) {
			t.Fatal(err)
		}
		var c2 *ToolStep
		for id, ts := range e.fold().Steps {
			if ts.Current().Call == "c2" {
				c2 = e.fold().Steps[id]
			}
		}
		in := Inbox{Store: e.store}
		if _, err := in.Resolve(ctx, e.k, Verified("lea"), c2.Step, 1, done, "I saw it", ttl); err != nil {
			t.Fatal(err)
		}
		if _, err := in.Answer(ctx, e.k, Verified(c2.Current().Head.Holder), c2.Step, 1, journal.ToolError, []byte(`{"error":"declined"}`)); err != nil {
			t.Fatal(err)
		}
		e.clk.Add(2 * ttl)
		w = e.worker(nil)
		w.Prompt = supportV1().prompt() // customer is missing: the text fails
		e.wake(w)
		s := e.fold()
		if r, _ := s.Steps[c2.Step].Settled(); r.Resolved != done || len(s.Steps[c2.Step].Conflicts) != 1 || !s.Turn().Ended {
			t.Fatalf("c2 reads %+v, conflicts %+v, turn %+v", r, s.Steps[c2.Step].Conflicts, s.Turn())
		}
	})
}

// An id reads back to its ref, and nothing else is one.
func TestUnknownID(t *testing.T) {
	r := UnknownRef{Session: journal.SessionKey{Namespace: "ns", ID: "s1"}, Step: "m1.c1", Attempt: 3}
	if got, err := ParseUnknownID(r.ID()); err != nil || got != r {
		t.Fatalf("%q reads %+v, %v", r.ID(), got, err)
	}
	noAttempt, badKey, badStep := r, r, r
	noAttempt.Attempt, badKey.Session.ID, badStep.Step = 0, "a~b", ""
	approval := ApprovalRef{Session: r.Session, Step: r.Step, WaitID: "w", Commitment: "c"}.ID()
	for name, id := range map[string]string{
		"empty": "", "no prefix": r.ID()[3:], "an approval's": approval, "an approval's under this prefix": "u1." + approval[3:],
		"cut": r.ID()[:len(r.ID())-3], "longer": r.ID() + "AA", "not base64url": "u1.+/", "attempt 0": noAttempt.ID(),
		"a key no session has": badKey.ID(), "no step": badStep.ID(), "too long": "u1." + strings.Repeat("A", MaxApprovalIDBytes),
	} {
		if got, err := ParseUnknownID(id); err == nil {
			t.Errorf("%s: %q reads as %+v", name, id, got)
		}
	}
}
