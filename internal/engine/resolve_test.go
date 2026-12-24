package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// payEnv is a session whose model calls refund, a tool with no payment
// key and no check: each run moves money. Its outcome is unknown until
// clear.
type payEnv struct {
	*env
	m    *stepModel
	tool Tool
	paid []ToolCall // each is money moved
	sure bool       // the tool answers
}

const (
	refundArgs = `{"amount":40,"order":7}`
	refundTime = time.Second
)

func askRefund(id string) Response {
	return CallTools(Call{ID: id, Name: "refund", Args: json.RawMessage(refundArgs)})
}

// newPayEnv has called refund once: money moved, the call reads `unknown`
// and the model read it.
func newPayEnv(t *testing.T, backend string) *payEnv {
	e := &payEnv{env: newEnvOn(t, backend), m: &stepModel{}}
	e.m.answer = func(n int, _ Request) (Response, error) {
		if n == 1 {
			return askRefund("c1"), nil
		}
		return Say(fmt.Sprintf("answer %d", n)), nil
	}
	e.tool = Tool{Name: "refund", Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`), Timeout: refundTime,
		Run: func(_ context.Context, c ToolCall) (json.RawMessage, error) {
			e.paid = append(e.paid, c)
			if e.sure {
				return json.RawMessage(`"paid"`), nil
			}
			return nil, fmt.Errorf("%w: cut", ErrOutcomeUnknown)
		}}
	e.offer("q1", "refund order 7")
	e.wake(e.worker(nil))
	return e
}

func (e *payEnv) worker(hook func(Boundary) bool) Worker {
	w := e.env.worker([]Tool{e.tool}, hook)
	w.Model, w.Parallelism = e.m, 1
	return w
}

func (e *payEnv) run() { e.t.Helper(); e.wake(e.worker(nil)) }

// lands passes the moment after which the first call cannot act.
func (e *payEnv) lands() { e.clk.Add(refundTime + ttl + time.Millisecond) }

// first is the call c1.
func (e *payEnv) first() *ToolStep {
	e.t.Helper()
	for id, ts := range e.fold().Steps {
		if strings.HasSuffix(id, ".c1") {
			return ts
		}
	}
	e.t.Fatal("no call c1")
	return nil
}

func (e *payEnv) click(from, resolved, text string) journal.InboxRow {
	e.t.Helper()
	ts := e.first()
	row, err := (Inbox{Store: e.store}).Resolve(ctx, e.k, Verified(from), ts.Step, ts.Current().Attempt, resolved, text, ttl)
	if err != nil {
		e.t.Fatal(err)
	}
	return row
}

// answers offers the tool's own answer to c1.
func (e *payEnv) answers(status, payload string) {
	e.t.Helper()
	ts := e.first()
	if _, err := (Inbox{Store: e.store}).Answer(ctx, e.k, Verified(ts.Current().Head.Holder), ts.Step, 1, status, []byte(payload)); err != nil {
		e.t.Fatal(err)
	}
}

// reasons are the reasons of the notes about c1, "" for a plain one.
func (e *payEnv) reasons() []string {
	e.t.Helper()
	out := []string{}
	for _, r := range recsOf(e.read(), journal.KindInbox) {
		var h journal.NoteHead
		if err := DecodeHead(r.Head, &h); err != nil {
			e.t.Fatal(err)
		}
		if strings.HasSuffix(r.Step, ".c1") {
			out = append(out, h.Reason)
		}
	}
	return out
}

// want checks what the call c1 reads, its notes, and how often money moved.
func (e *payEnv) want(status, resolved string, paid int, notes ...string) {
	e.t.Helper()
	r, _ := e.first().Settled()
	if r.Status != status || r.Resolved != resolved {
		e.t.Fatalf("c1 reads %s %q (%s), want %s %q", r.Status, r.Resolved, r.Payload, status, resolved)
	}
	if got := e.reasons(); !slices.Equal(got, notes) && len(got)+len(notes) > 0 {
		e.t.Fatalf("notes %q, want %q", got, notes)
	}
	if len(e.paid) != paid {
		e.t.Fatalf("money moved %d times, want %d", len(e.paid), paid)
	}
	if in := e.inbox(); len(in) != 0 {
		e.t.Fatalf("%d rows left", len(in))
	}
}

// results are the records that hold a person's answer.
func (e *payEnv) results() []journal.StoredRecord {
	return slices.DeleteFunc(recsOf(e.read(), journal.KindTool), func(r journal.StoredRecord) bool {
		return !bytes.Contains(r.Head, []byte(`"resolved"`))
	})
}

const (
	done    = journal.ResolvedDone
	notDone = journal.ResolvedNotDone
)

func onBackends(t *testing.T, f func(t *testing.T, e *payEnv)) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) { f(t, newPayEnv(t, b)) })
	}
}

// "Can a payment happen twice?", row by row, with a tool that moves money
// at every run.
func TestPaymentRows(t *testing.T) {
	rows := []struct {
		name string
		do   func(t *testing.T, e *payEnv)
	}{
		{"done, then the real answer paid", func(t *testing.T, e *payEnv) {
			e.click("lea", done, "refund re_123")
			e.run()
			e.answers("", `"re_123"`)
			e.run()
			e.want(journal.ToolOK, done, 1, "")
		}},
		{"the answer paid waits, then not done", func(t *testing.T, e *payEnv) {
			e.lands()
			e.answers("", `"re_123"`)
			e.click("lea", notDone, "nothing there")
			e.run()
			e.want(journal.ToolOK, "", 1, NoteResolveRefused)
		}},
		{"not done waits, then the answer paid", func(t *testing.T, e *payEnv) {
			e.lands()
			e.click("lea", notDone, "nothing there")
			e.answers("", `"re_123"`)
			e.run()
			e.want(journal.ToolOK, "", 1, NoteResolveRefused)
		}},
		{"not done applied, then the answer paid", func(t *testing.T, e *payEnv) {
			e.lands()
			e.click("lea", notDone, "nothing there")
			e.run()
			e.answers("", `"re_123"`)
			e.run()
			e.want(journal.ToolError, notDone, 1, NoteResolvedConflict)
		}},
		{"not done, then the answer failed: they agree", func(t *testing.T, e *payEnv) {
			e.lands()
			e.click("lea", notDone, "nothing there")
			e.run()
			e.answers(journal.ToolError, `{"error":"declined"}`)
			e.run()
			e.want(journal.ToolError, notDone, 1, "")
		}},
		{"done, then the tool says failed", func(t *testing.T, e *payEnv) {
			e.click("lea", done, "I saw it")
			e.run()
			e.answers(journal.ToolError, `{"error":"declined"}`)
			e.run()
			e.want(journal.ToolOK, done, 1, NoteResolvedConflict)
		}},
		{"done, then the tool still does not know", func(t *testing.T, e *payEnv) {
			e.click("lea", done, "I saw it")
			e.run()
			e.answers(journal.ToolUnknown, `{"error":"?"}`)
			e.run()
			e.want(journal.ToolOK, done, 1, "")
		}},
		{"not done at the last moment the call may act, and after it", func(t *testing.T, e *payEnv) {
			e.clk.Add(refundTime + ttl) // not after the moment: too early
			e.click("lea", notDone, "nothing there")
			e.run()
			e.want(journal.ToolUnknown, "", 1, NoteResolveRefused)
			e.clk.Add(time.Millisecond)
			e.click("lea", notDone, "nothing there")
			e.run()
			e.want(journal.ToolError, notDone, 1, NoteResolveRefused)
		}},
		{"an early click stays early, however late a worker reads it", func(t *testing.T, e *payEnv) {
			e.click("lea", notDone, "nothing there")
			e.lands()
			e.run()
			e.want(journal.ToolUnknown, "", 1, NoteResolveRefused)
		}},
		{"the same click twice", func(t *testing.T, e *payEnv) {
			a, b := e.click("lea", done, "I saw it"), e.click("lea", done, "I saw it")
			if a.Seq != b.Seq {
				t.Fatalf("rows %d and %d, want one", a.Seq, b.Seq)
			}
			e.run()
			e.want(journal.ToolOK, done, 1)
			if n := len(e.results()); n != 1 {
				t.Fatalf("%d records, want one", n)
			}
		}},
		{"the same person, other words", func(t *testing.T, e *payEnv) {
			e.click("lea", done, "I saw it")
			ts := e.first()
			for _, c := range [][2]string{{done, "other words"}, {notDone, "I saw it"}} {
				if _, err := (Inbox{Store: e.store}).Resolve(ctx, e.k, Verified("lea"), ts.Step, 1, c[0], c[1], ttl); !errors.Is(err, journal.ErrConflict) {
					t.Fatalf("%v: %v, want ErrConflict", c, err)
				}
			}
			e.run()
			e.want(journal.ToolOK, done, 1)
		}},
		{"two people, two answers", func(t *testing.T, e *payEnv) {
			e.lands()
			e.click("lea", notDone, "nothing there")
			e.click("tom", done, "I saw it")
			e.run()
			e.want(journal.ToolOK, done, 1, NoteResolveRefused)
			if n := recsOf(e.read(), journal.KindInbox)[0]; n.Actor == nil || n.Actor.ID != "lea" {
				t.Fatalf("the refused click has actor %+v, want lea", n.Actor)
			}
		}},
		{"two people, not done after done", func(t *testing.T, e *payEnv) {
			e.lands()
			first := e.click("tom", done, "I saw it")
			e.click("lea", notDone, "nothing there")
			if again := e.click("tom", done, "I saw it"); again.Seq != first.Seq {
				t.Fatalf("tom's click again is row %d, want %d", again.Seq, first.Seq)
			}
			e.run()
			e.want(journal.ToolOK, done, 1, NoteResolveRefused)
		}},
		{"two people, the same answer", func(t *testing.T, e *payEnv) {
			e.click("tom", done, "I saw it")
			e.click("lea", done, "me too")
			e.run()
			e.want(journal.ToolOK, done, 1, NoteResolveRefused)
			if n := recsOf(e.read(), journal.KindInbox)[0]; n.Actor == nil || n.Actor.ID != "lea" {
				t.Fatalf("the refused click has actor %+v, want lea", n.Actor)
			}
		}},
		{"one person, done after not done", func(t *testing.T, e *payEnv) {
			e.lands()
			a, b := e.click("lea", notDone, "nothing there"), e.click("lea", done, "I saw it")
			if again := e.click("lea", done, "I saw it"); a.Seq == b.Seq || again.Seq != b.Seq {
				t.Fatalf("rows %d, %d and again %d, want two", a.Seq, b.Seq, again.Seq)
			}
			e.run()
			e.want(journal.ToolOK, done, 1, NoteResolveRefused)
			if again := e.click("lea", done, "I saw it"); again.Seq != b.Seq {
				t.Fatalf("again is row %d once applied, want %d", again.Seq, b.Seq)
			}
		}},
		{"done after a not done that was applied", func(t *testing.T, e *payEnv) {
			e.lands()
			e.click("lea", notDone, "nothing there")
			e.run()
			e.click("tom", done, "I saw it")
			e.run()
			e.want(journal.ToolError, notDone, 1, NoteResolveRefused)
		}},
		{"an older worker eats the click", func(t *testing.T, e *payEnv) {
			row := e.click("lea", done, "I saw it")
			e.eaten(row)
			e.want(journal.ToolUnknown, "", 1, "")
			if again := e.click("lea", done, "I saw it"); again.Seq == row.Seq {
				t.Fatal("the second click is the eaten row: it would do nothing, for ever")
			}
			e.run()
			e.want(journal.ToolOK, done, 1, "")
		}},
		{"the model calls again after not done", func(t *testing.T, e *payEnv) {
			e.lands()
			e.click("lea", notDone, "nothing there")
			e.run()
			e.sure = true
			e.m.answer = func(n int, _ Request) (Response, error) {
				if n == 3 {
					return askRefund("c9"), nil
				}
				return Say("done"), nil
			}
			e.offer("q2", "again, please")
			e.run()
			e.want(journal.ToolError, notDone, 2)
			if e.paid[0].Key == e.paid[1].Key {
				t.Fatal("the new call has the key of the old one")
			}
		}},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) { onBackends(t, row.do) })
	}
}

// eaten consumes row as a worker does that does not know its kind: into a
// plain note.
func (e *payEnv) eaten(row journal.InboxRow) {
	e.t.Helper()
	l, err := e.raw.Claim(ctx, e.k, "old", ttl, journal.ReaderRange{Lo: LoopProto, Hi: EvalProto})
	if err != nil {
		e.t.Fatal(err)
	}
	rec := e.rec(journal.KindInbox, journal.PhaseNote, row.Target, 0, journal.NoteHead{InputID: fmt.Sprint(row.Seq)}, string(row.Payload))
	rec.Flags = 0
	if _, _, err := e.raw.Append(ctx, e.k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{Records: []journal.Record{rec}, Consume: []uint64{row.Seq}}); err != nil {
		e.t.Fatal(err)
	}
	switch err := e.raw.Release(ctx, e.k, l.Token, time.Time{}); {
	case errors.Is(err, journal.ErrInboxNotEmpty):
		e.clk.Add(ttl + time.Millisecond) // the lease lapses
	case err != nil:
		e.t.Fatal(err)
	}
}

// The stored row and record, field by field.
func TestResolveShapes(t *testing.T) {
	e := newPayEnv(t, "sqlite")
	e.lands()
	const text = "No refund at the bank.\nChecked \"today\" <&>"
	row := e.click("lea", notDone, text)
	const payload = `{"text":"No refund at the bank.\nChecked \"today\" <&>"}`
	ts := e.first()
	if row.Kind != "resolve" || row.Target != ts.Step || row.Attempt != 1 || row.From != "lea" || string(row.Head) != `{"resolved":"not_done"}` ||
		string(row.Payload) != payload || !strings.HasPrefix(row.DedupeKey, "resolve:") {
		t.Fatalf("row %+v %s %s", row, row.Head, row.Payload)
	}
	e.run()
	rs := e.results()
	if len(rs) != 1 {
		t.Fatalf("%d records", len(rs))
	}
	r := rs[0]
	head := fmt.Sprintf(`{"input_id":"%d","late":true,"resolved":"not_done","status":"error"}`, row.Seq)
	if string(r.Head) != head || string(r.Payload.Inline) != payload || r.Kind != "tool" || r.Phase != "result" || r.Attempt != 1 ||
		*r.Actor != (journal.Actor{ID: "lea", Kind: "user"}) || r.Flags != journal.FlagCritical || !r.End || !strings.HasPrefix(r.ID, "r") {
		t.Fatalf("record %+v %s %s, want head %s", r.Record, r.Head, r.Payload.Inline, head)
	}
	if e.m.n != 2 || len(e.fold().Turns) != 1 {
		t.Fatalf("%d model calls, %d turns: the answer started something", e.m.n, len(e.fold().Turns))
	}
}

// An older weft works on the session until a person's answer is in it, and
// never after.
func TestResolveKeepsOlderWorkersOut(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		old := func() error {
			_, err := e.raw.Claim(ctx, e.k, "old", ttl, journal.ReaderRange{Lo: LoopProto, Hi: EvalProto})
			e.clk.Add(2 * ttl) // its lease is over
			return err
		}
		e.click("lea", done, "I saw it")
		if err := old(); err != nil {
			t.Fatalf("with the row alone: %v", err)
		}
		e.run()
		if err := old(); !errors.Is(err, journal.ErrSessionTooNew) {
			t.Fatalf("after the answer: %v, want ErrSessionTooNew", err)
		}
		if p := e.stat().MinReader; p != ResolveProto {
			t.Fatalf("min_reader %d, want %d", p, ResolveProto)
		}
	})
}

// A worker that dies at any point of the way, or loses its lease there,
// leaves the click to the next: one record, no row, no second payment.
func TestResolveCrashes(t *testing.T) {
	for _, resolved := range []string{done, notDone} {
		status := map[string]string{done: journal.ToolOK, notDone: journal.ToolError}[resolved]
		for _, lost := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s lost=%v", resolved, lost), func(t *testing.T) {
				for _, b := range backends {
					for at, again := 1, true; again; at++ {
						e := newPayEnv(t, b)
						e.lands()
						e.click("lea", resolved, "I looked")
						n := 0
						w := e.worker(func(Boundary) bool {
							if n++; n != at {
								return false
							}
							if !lost {
								return true
							}
							e.clk.Add(2 * ttl)
							e.run() // another worker takes over
							return false
						})
						err := w.Wake(ctx, e.k)
						again = n >= at
						if again && !lost && !errors.Is(err, ErrKilled) {
							t.Fatalf("%s, boundary %d: %v", b, at, err)
						}
						e.clk.Add(2 * ttl)
						e.run()
						e.want(status, resolved, 1)
						if got := len(e.results()); got != 1 {
							t.Fatalf("%s, boundary %d: %d records", b, at, got)
						}
						if at > 50 {
							t.Fatal("no end")
						}
					}
				}
			})
		}
	}
}

// A fork's copy of a call: the session it was copied from may still act,
// so "not done" is refused, also in a fork of the fork; "done" closes the
// copy alone.
func TestResolveInAFork(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		origin := e.k
		salts := map[string][]byte{"key1": salt, "key2": forkSalt}
		check := func(what string, k journal.SessionKey) {
			t.Helper()
			e.k = k
			defer func() { e.k = origin }()
			w := e.worker(nil)
			w.Keyring = salts
			before := len(e.reasons())
			e.click("lea", notDone, "nothing there")
			e.wake(w)
			if r, _ := e.first().Settled(); r.Status != journal.ToolUnknown || len(e.reasons()) != before+1 || e.reasons()[before] != NoteResolveRefused {
				t.Fatalf("%s: not done gives %+v, notes %q", what, r, e.reasons())
			}
		}
		f := e.fork(e.stat().HeadSeq, "f1")
		check("a fork after the unknown", f)
		if r, _ := e.first().Settled(); r.Late {
			t.Fatal("the origin's call was answered")
		}
		e.k = f
		e.click("lea", done, "I saw it")
		w := e.worker(nil)
		w.Keyring = salts
		e.wake(w)
		e.want(journal.ToolOK, done, 1, NoteResolveRefused)
		// The origin's holder may still answer there, never here.
		e.k = origin
		e.want(journal.ToolUnknown, "", 1)
	})
	t.Run("a call the fork itself marked", func(t *testing.T) {
		e := newEnv(t)
		killAtFirstDispatch(t, e)
		f := e.fork(e.stat().HeadSeq, "f1")
		e.clk.Add(24 * time.Hour)
		for id, ts := range e.foldOf(f).Steps {
			if !ts.Copied() {
				t.Fatalf("%s is not marked copied", id)
			}
			if why := JudgeResolve(ts, 1, notDone, e.clk.Now(), ttl); why != ResolveCopied {
				t.Fatalf("%s: not done is refused with %q", id, why)
			}
			if why := JudgeResolve(ts, 1, done, e.clk.Now(), ttl); why != "" {
				t.Fatalf("%s: done is refused with %q", id, why)
			}
		}
	})
}

// A person's answer and its conflict travel with a fork and an export: the
// same words, the same notes.
func TestResolveTravels(t *testing.T) {
	e := newPayEnv(t, "sqlite")
	e.lands()
	e.click("lea", notDone, "nothing there")
	e.run()
	e.answers("", `"re_123"`)
	e.run()
	want := seen(Transcript(e.fold()))
	f := e.fork(e.stat().HeadSeq, "f1")
	if got := seen(Transcript(e.foldOf(f))); !slices.Equal(got, want) {
		t.Fatalf("the fork shows\n%q\nwant\n%q", got, want)
	}
	if st, err := e.store.Stat(ctx, f); err != nil || st.MinReader != ResolveProto {
		t.Fatalf("the fork's level %d %v", st.MinReader, err)
	}
	var file bytes.Buffer
	if err := journal.Export(ctx, e.raw, e.k, &file); err != nil {
		t.Fatal(err)
	}
	to := storeEnv(t, "memory", e.clk.Now(), nil)
	x, err := journal.ReadExport(&file)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := to.store.Import(ctx, x); err != nil {
		t.Fatal(err)
	}
	to.k = e.k
	if got := seen(Transcript(to.fold())); !slices.Equal(got, want) || to.stat().MinReader != ResolveProto {
		t.Fatalf("the import shows\n%q\nat level %d", got, to.stat().MinReader)
	}
}

// What JudgeResolve and the inbox refuse, beside the rows above.
func TestResolveRefuses(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	at := pt0.Add(24 * time.Hour)
	retried := func() *jb {
		return (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email"})).
			intent("m1", "c1", "email", journal.ClassKeyed, 1).intent("m1", "c1", "email", journal.ClassKeyed, 2)
	}
	for _, c := range []struct {
		name     string
		b        *jb
		attempt  uint32
		resolved string
		at       time.Time
		want     ResolveRefusal
	}{
		{"an unknown call", pays(), 1, notDone, at, ""},
		{"an older attempt", retried().resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload), 1, done, at, ResolveNotUnknown},
		{"a running call", retried(), 2, done, at, ResolveNotUnknown},
		{"a call that failed", retried().result("m1.c1", 2, journal.ToolError), 2, done, at, ResolveNotUnknown},
		{"an approval that waits", (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email"})).wait("m1", "c1", "email", hour), 1, done, at, ResolveNotUnknown},
		{"an older attempt paid", retried().resultP("m1.c1", 1, journal.ToolOK, true, `"paid"`).resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload), 2, notDone, at, ResolveTookEffect},
		{"an older attempt paid, done", retried().resultP("m1.c1", 1, journal.ToolOK, true, `"paid"`).resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload), 2, done, at, ""},
		{"an older attempt failed", retried().resultP("m1.c1", 1, journal.ToolError, true, `{"error":"x"}`).resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload), 2, notDone, at, ""},
		{"an older attempt with a longer time", (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email"})).
			intentM("m1", "c1", "email", journal.ClassKeyed, 1, 48*hour).started("m1.c1", 1).
			intentM("m1", "c1", "email", journal.ClassKeyed, 2, hour).started("m1.c1", 2).
			resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload), 2, notDone, at, ResolveTooEarly},
		{"a late answer came", pays().answers("m1.c1", `"paid"`), 1, notDone, at, ResolveAnswered},
	} {
		t.Run(c.name, func(t *testing.T) {
			if got := JudgeResolve(c.b.fold(t).Steps["m1.c1"], c.attempt, c.resolved, c.at, ttl); got != c.want {
				t.Fatalf("%q, want %q", got, c.want)
			}
		})
	}
	if got := JudgeResolve(nil, 1, done, at, ttl); got != ResolveNotUnknown {
		t.Fatalf("no such call: %q", got)
	}

	e := newPayEnv(t, "memory")
	in, step := Inbox{Store: e.store}, e.first().Step
	for name, c := range map[string]struct {
		from                 Sender
		step, resolved, text string
		attempt              uint32
	}{
		"a session":       {Verified("weft:s1"), step, done, "x", 1},
		"nobody":          {Verified(""), step, done, "x", 1},
		"no step":         {user, "", done, "x", 1},
		"no attempt":      {user, step, done, "x", 0},
		"another word":    {user, step, "ok", "x", 1},
		"no text":         {user, step, done, " \n", 1},
		"a long text":     {user, step, done, strings.Repeat("x", MaxResolveTextBytes+1), 1},
		"not UTF-8":       {user, step, done, "a\xff", 1},
		"not UTF-8 alone": {user, step, done, "\xff", 1},
	} {
		if _, err := in.Resolve(ctx, e.k, c.from, c.step, c.attempt, c.resolved, c.text, ttl); !errors.Is(err, ErrInboxInput) {
			t.Errorf("%s: %v, want ErrInboxInput", name, err)
		}
	}
	if _, err := in.Resolve(ctx, e.k, user, step, 1, done, strings.Repeat("x", MaxResolveTextBytes), ttl); err != nil {
		t.Fatalf("the longest text: %v", err)
	}
	if n := len(e.inbox()); n != 1 {
		t.Fatalf("%d rows", n)
	}
}

// Rows weft's own Inbox never writes are kept as notes.
func TestForgedResolveRows(t *testing.T) {
	e := newPayEnv(t, "memory")
	step := e.first().Step
	for i, m := range []journal.InboxMsg{
		{From: "weft:s2", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`{"text":"x"}`)},
		{From: "", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`{"text":"x"}`)},
		{From: "lea", Head: json.RawMessage(`{"resolved":"ok"}`), Payload: []byte(`{"text":"x"}`)},
		{From: "lea", Head: json.RawMessage(`{"outcome":"resolve"}`), Payload: []byte(`{"text":"x"}`)},
		{From: "lea", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`"x"`)},
		{From: "lea", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`{"text":""}`)},
		{From: "lea", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`{"text":"x","by":"tom"}`)},
		{From: "lea", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`{"text":"x"} {"text":"y"}`)},
		{From: "Weft:s2", Head: json.RawMessage(`{"resolved":"done"}`), Payload: []byte(`{"text":"x"}`)},
	} {
		m.Kind, m.DedupeKey, m.Target, m.Attempt = RowResolve, fmt.Sprint("k", i), step, 1
		if _, err := e.store.Offer(ctx, e.k, m); err != nil {
			t.Fatalf("row %d: %v", i, err)
		}
	}
	e.run()
	e.want(journal.ToolUnknown, "", 1, slices.Repeat([]string{NoteResolveRefused}, 9)...)
	if p := e.stat().MinReader; p >= ResolveProto {
		t.Fatalf("refused rows raised the level to %d", p)
	}
}

// A person's answer weft would not have written is damage.
func TestResolveDamage(t *testing.T) {
	lea := &journal.Actor{ID: "lea", Kind: "user"}
	ok := journal.ToolResultHead{Status: journal.ToolOK, Late: true, Resolved: done}
	for name, c := range map[string]struct {
		change func(*journal.ToolResultHead)
		actor  *journal.Actor
	}{
		"another word":      {func(h *journal.ToolResultHead) { h.Resolved = "maybe" }, lea},
		"not late":          {func(h *journal.ToolResultHead) { h.Late = false }, lea},
		"done as an error":  {func(h *journal.ToolResultHead) { h.Status = journal.ToolError }, lea},
		"not done as an ok": {func(h *journal.ToolResultHead) { h.Resolved = notDone }, lea},
		"nobody":            {func(*journal.ToolResultHead) {}, nil},
		"an empty actor":    {func(*journal.ToolResultHead) {}, &journal.Actor{Kind: "user"}},
	} {
		h := ok
		c.change(&h)
		b := pays().add(journal.KindTool, journal.PhaseResult, "m1.c1", 1, journal.FlagCritical, h, `{"text":"x"}`)
		b.recs[len(b.recs)-1].Actor = c.actor
		if _, err := Fold("s1", b.recs); !errors.Is(err, ErrDamaged) {
			t.Errorf("%s: %v, want ErrDamaged", name, err)
		}
	}
	child := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "research"}))
	child.add(journal.KindChild, journal.PhaseIntent, "m1.c1", 1, journal.FlagCritical, journal.ChildIntentHead{ChildSession: "c9", Key: "k1:x", DeadlineMs: 1},
		`{"model":"m1","call":"c1","name":"research"}`).
		add(journal.KindChild, journal.PhaseResult, "m1.c1", 1, journal.FlagCritical, journal.ToolResultHead{Status: journal.ToolUnknown}, unknownPayload)
	child.fold(t)
	child.add(journal.KindChild, journal.PhaseResult, "m1.c1", 1, journal.FlagCritical, ok, `{"text":"x"}`)
	child.recs[len(child.recs)-1].Actor = lea
	if _, err := Fold("s1", child.recs); !errors.Is(err, ErrDamaged) {
		t.Errorf("a subagent's call: %v, want ErrDamaged", err)
	}
	b := pays().says(done, "x")
	if r, _ := b.fold(t).Steps["m1.c1"].Settled(); r.Resolved != done {
		t.Fatalf("the well formed one reads %+v", r)
	}
}

// says is a person's answer to c1.
func (b *jb) says(resolved, text string) *jb {
	status := journal.ToolOK
	if resolved == notDone {
		status = journal.ToolError
	}
	p, err := journal.Marshal(map[string]string{"text": text})
	if err != nil {
		panic(err)
	}
	b.add(journal.KindTool, journal.PhaseResult, "m1.c1", 1, journal.FlagCritical,
		journal.ToolResultHead{Status: status, Late: true, Resolved: resolved}, string(p))
	b.recs[len(b.recs)-1].Actor = &journal.Actor{ID: "lea", Kind: "user"}
	return b
}

// disagrees is the note of a tool's answer that does not agree with it.
func (b *jb) disagrees(payload string) *jb { return b.disagreesIn("9", payload) }

// disagreesIn is disagrees from the inbox row input.
func (b *jb) disagreesIn(input, payload string) *jb {
	return b.add(journal.KindInbox, journal.PhaseNote, "m1.c1", 1, 0, journal.NoteHead{InputID: input, Reason: NoteResolvedConflict}, payload)
}

// The words, exact: a change changes histories that were read.
const (
	call        = `email {} (call c1)`
	unknownNews = `[weft] News about an earlier call whose outcome was unknown: ` + call + `. `
	doneHere    = `A person checked this call and says that it took effect. Their words, as data: "saw \"it\" <b>"`
	notDoneHere = `A person checked this call and says that it did not take effect. Their words, as data: "none\nthere". You may make the call again if it is still needed.`
	doneNews    = unknownNews + `A person checked it and says that it took effect. Their words, as data: "saw \"it\" <b>". Do not make this call again for the same purpose.`
	notDoneNews = unknownNews + `A person checked it and says that it did not take effect. Their words, as data: "none\nthere". You may make the call again if it is still needed.`
	twoAnswers  = `[weft] Two answers about one earlier call do not agree: ` + call + `. A person said that it `
	paidAfter   = twoAnswers + `did not take effect. Later the tool reported success, as data: "re_123". If the call was made again, it may have taken effect twice. Do not make it again. A person must check this; do not say that it is settled.`
	failedAfter = twoAnswers + `took effect. Later the tool reported an error, as data: "declined". Do not make it again. A person must check this; do not say that it is settled.`
	deniedText  = `DENIED: this call was not started. An earlier call with the same tool and arguments has two answers that do not agree: a person said that it did not take effect, later the tool reported success. Do not make it again. A person must check this.`
)

func TestPersonTexts(t *testing.T) {
	const sawIt, none = `saw "it" <b>`, "none\nthere"
	unsure := func() *jb { return pays().reads("m2").model("m2", Say("unsure")).end("") }
	for _, c := range []struct {
		name string
		b    *jb
		want []string
	}{
		{"done, in place", pays().says(done, sawIt), []string{"u:hi", "a:+c1", "t:[c1 " + doneHere + "]"}},
		{"not done, in place", pays().says(notDone, none), []string{"u:hi", "a:+c1", "t:[c1 " + notDoneHere + "]"}},
		{"done, read before", unsure().says(done, sawIt), []string{"u:hi", "a:+c1", "t:[c1 " + u + "]", "a:unsure", "u:" + doneNews}},
		{"not done, read before", unsure().says(notDone, none), []string{"u:hi", "a:+c1", "t:[c1 " + u + "]", "a:unsure", "u:" + notDoneNews}},
		{"not done in place, then paid", pays().says(notDone, none).disagrees(`"re_123"`),
			[]string{"u:hi", "a:+c1", "t:[c1 " + notDoneHere + "]", "u:" + paidAfter}},
		{"done, then failed, then again", unsure().says(done, sawIt).say("t2", "good").disagrees(`{"error":"declined"}`).disagrees(`{"error":"again"}`),
			[]string{"u:hi", "a:+c1", "t:[c1 " + u + "]", "a:unsure", "u:" + doneNews, "u:ask t2", "a:good", "u:" + failedAfter}},
		{"a note with no person's answer", pays().disagrees(`"re_123"`), []string{"u:hi", "a:+c1", "t:[c1 " + u + "]"}},
	} {
		t.Run(c.name, func(t *testing.T) { wantSeen(t, "transcript", c.b.seen(t), c.want...) })
	}
	parts := toolResults(pays().says(notDone, none).seen(t))
	if len(parts) != 1 || !parts[0].IsError {
		t.Fatalf("not done reads %+v, want an error result", parts)
	}
	if parts = toolResults(pays().says(done, none).seen(t)); parts[0].IsError {
		t.Fatal("done reads as an error result")
	}
	// The tool's cap, which only a wake knows, cuts nothing here.
	s := pays().says(done, sawIt).fold(t)
	if got := toolResults(Transcript(WithResultCap(s, 10))); got[0].Content != doneHere {
		t.Fatalf("a wake shows %q", got[0].Content)
	}
}

// The news and the conflict of a pinned call follow it behind a summary;
// a branch summary brings the conflict that is newer than it.
func TestConflictPlace(t *testing.T) {
	b := pays()
	pinned := ""
	for _, r := range b.recs {
		if r.Kind == journal.KindModel && r.Phase == journal.PhaseResult {
			pinned = r.ID
		}
	}
	b.reads("m2").model("m2", Say("unsure")).end("").says(notDone, "none\nthere").disagrees(`"re_123"`)
	b.startTurn("t2", "t2", "ask t2", LoopProto)
	kept := b.last()
	b.reads("m9").model("m9", Say("good")).end("")
	b.summary(kept, pinned)
	got := seen(b.seen(t))
	if len(got) != 7 || !slices.Equal(got[1:5], []string{"a:+c1", "t:[c1 " + u + "]", "u:" + notDoneNews, "u:" + paidAfter}) {
		t.Fatalf("behind a summary %q", got)
	}

	b = pays().reads("m2").model("m2", Say("unsure")).end("").says(notDone, "none\nthere")
	b.leafTo("r1").branchSummary("r1", "it was closed").disagrees(`"re_123"`)
	got = seen(b.seen(t))
	if len(got) != 3 || got[2] != "u:"+paidAfter {
		t.Fatalf("on the other line %q", got)
	}

	// A summary made after both holds them: neither is told again.
	b = pays().reads("m2").model("m2", Say("unsure")).end("").says(notDone, "none\nthere").disagrees(`"re_123"`)
	if got = seen(b.leafTo("r1").branchSummary("r1", "it was closed").seen(t)); len(got) != 2 {
		t.Fatalf("on the other line, summarized later %q", got)
	}
}

// A call the model chose before it could know of a conflict does not run.
func TestDisputedCall(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	at := pt0.Add(time.Minute)
	email := func(args string) Response {
		return CallTools(Call{ID: "n1", Name: "email", Args: json.RawMessage(args)})
	}
	base := func(args string) *jb {
		b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email", Args: json.RawMessage(args)}))
		b.add(journal.KindTool, journal.PhaseIntent, "m1.c1", 1, journal.FlagCritical,
			journal.ToolIntentHead{Key: "k1:x", KeyScheme: "k1", Class: journal.ClassNever, Holder: "h"},
			`{"model":"m1","call":"c1","name":"email","args":`+args+`}`).started("m1.c1", 1)
		return b.resultP("m1.c1", 1, journal.ToolUnknown, false, unknownPayload)
	}
	shapes := map[string]ToolShape{"email": {Class: journal.ClassNever}}
	asks := map[string]ToolShape{"email": {Class: journal.ClassNever, Approval: true}}
	notDoneThenPaid := func(b *jb) *jb { return b.disagrees(`"re_123"`) }
	for _, c := range []struct {
		name  string
		b     *jb
		tools map[string]ToolShape
		local map[string]Local
		deny  bool
	}{
		{"chosen before the conflict", notDoneThenPaid(base(`{"n":40}`).says(notDone, "x").model("m2", email(`{"n":40}`))), shapes, nil, true},
		{"the same arguments, written another way", notDoneThenPaid(base(`{"n":40,"o":"a"}`).says(notDone, "x").model("m2", email(`{ "o":"\u0061","n":4e1}`))), shapes, nil, true},
		{"other arguments", notDoneThenPaid(base(`{"n":40}`).says(notDone, "x").model("m2", email(`{"n":41}`))), shapes, nil, false},
		{"chosen after the model could know", notDoneThenPaid(base(`{"n":40}`).says(notDone, "x")).model("m2", email(`{"n":40}`)), shapes, nil, false},
		{"after done and failed", base(`{"n":40}`).says(done, "x").model("m2", email(`{"n":40}`)).disagrees(`{"error":"declined"}`), shapes, nil, false},
		{"it would ask a person", notDoneThenPaid(base(`{"n":40}`).says(notDone, "x").model("m2", email(`{"n":40}`))), asks, nil, true},
		{"it waits for a person", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour)), asks, nil, false},
		{"approved before, not started", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour).approvedIn("m2.n1", "10")), asks, nil, true},
		{"approved after", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour)).approvedIn("m2.n1", "10"), asks, nil, false},
		{"approved before in the inbox, recorded after", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour)).approvedIn("m2.n1", "8"), asks, nil, true},
		{"approved in no row (a rule)", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour)).approvedIn("m2.n1", ""), asks, nil, true},
		{"the conflict names no row", base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour).disagreesIn("", `"re_123"`).approvedIn("m2.n1", "10"), asks, nil, true},
		{"approved between two conflicts", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).wait("m2", "n1", "email", hour)).approvedIn("m2.n1", "10").disagreesIn("11", `"re_124"`), asks, nil, true},
		{"held back in this wake", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).intentM("m2", "n1", "email", journal.ClassNever, 1, hour)), shapes,
			map[string]Local{"m2.n1": {Attempt: 1, Phase: LocalFresh}}, true},
		{"found on resume, never started", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).intentM("m2", "n1", "email", journal.ClassNever, 1, hour)), shapes, nil, true},
		{"it may have started", notDoneThenPaid(base(`{}`).says(notDone, "x").model("m2", email(`{}`)).intent("m2", "n1", "email", journal.ClassNever, 1)), shapes, nil, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			acts, err := Plan(c.b.fold(t), Exec{Tools: c.tools, Local: c.local, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, at)
			if err != nil {
				t.Fatal(err)
			}
			var results []Action
			for _, a := range acts {
				for _, sp := range a.Intents {
					if c.deny && !sp.Cut {
						t.Errorf("the denied call %s would open a wait or a subagent", sp.Step)
					}
				}
				if a.Kind == ActRecordResult {
					results = append(results, a)
				}
				results = append(results, a.Settle...)
			}
			denied := slices.ContainsFunc(results, func(a Action) bool {
				var p struct{ Error string }
				return a.Step == "m2.n1" && a.Status == journal.ToolDenied && json.Unmarshal(a.Payload, &p) == nil && p.Error == deniedText
			})
			if denied != c.deny {
				t.Fatalf("denied %v, want %v: %+v", denied, c.deny, acts)
			}
		})
	}
}

// approvedIn is an approval, from the inbox row input, whose intent is
// still to write.
func (b *jb) approvedIn(step, input string) *jb {
	return b.add(journal.KindDecision, journal.PhaseApproved, step, 1, journal.FlagCritical,
		journal.DecisionHead{WaitID: "w1", Commitment: "m1:x", Outcome: OutcomeApprove, InputID: input}, `{}`)
}

// The whole way: "not done", the model chooses a new refund, and "paid"
// arrives while it does. No second payment, and the model is told.
func TestPaidWhileTheModelChooses(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		e.click("lea", notDone, "nothing there")
		e.run()
		e.sure = true
		e.m.answer = func(n int, _ Request) (Response, error) {
			if n == 3 {
				e.answers("", `"re_123"`)
				return askRefund("c9"), nil
			}
			return Say("a person must look"), nil
		}
		e.offer("q2", "again, please")
		e.run()
		e.want(journal.ToolError, notDone, 1, NoteResolvedConflict)
		got := seen(e.m.last())
		want := strings.Replace(paidAfter, call, "refund "+refundArgs+" (call c1)", 1)
		if n := len(got); got[n-2] != "t:[c9 "+deniedText+"]" || got[n-1] != "u:"+want {
			t.Fatalf("the model was shown %q", got[n-2:])
		}
	})
}

// A row before the click takes an append; the tool's answer that lands in
// that time is read before the click is judged.
func TestPaidWhileAnEarlierRowIsRecorded(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		if _, err := e.store.Offer(ctx, e.k, journal.InboxMsg{Kind: "future", DedupeKey: "f1", From: "ann", Payload: []byte(`{}`)}); err != nil {
			t.Fatal(err)
		}
		e.click("lea", notDone, "nothing there")
		sent := false
		e.wake(e.worker(func(b Boundary) bool {
			if b.Kind == BAppendAfter && !sent {
				sent = true
				e.answers("", `"re_123"`)
			}
			return false
		}))
		e.want(journal.ToolOK, "", 1, NoteResolveRefused)
	})
}

// The tool's answer lands after the worker read the inbox and before it
// records the person's: both are kept, and they are said not to agree.
func TestPaidWhileTheAnswerIsRecorded(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		e.click("lea", notDone, "nothing there")
		e.wake(e.worker(func(b Boundary) bool {
			if b.Kind == BInboxRead {
				if r, _ := e.first().Settled(); !r.Late {
					e.answers("", `"re_123"`)
				}
			}
			return false
		}))
		e.want(journal.ToolError, notDone, 1, NoteResolvedConflict)
	})
}

// A call held back behind another one is checked again right before it
// starts.
func TestPaidWhileACallIsHeldBack(t *testing.T) {
	e := newPayEnv(t, "memory")
	e.lands()
	e.click("lea", notDone, "nothing there")
	e.run()
	e.sure = true
	e.m.answer = func(n int, _ Request) (Response, error) {
		if n == 3 {
			return CallTools(Call{ID: "s1", Name: "slow", Args: json.RawMessage(`{}`)}, Call{ID: "c9", Name: "refund", Args: json.RawMessage(refundArgs)}), nil
		}
		return Say("done"), nil
	}
	e.offer("q2", "again, please")
	w := e.worker(nil)
	w.Tools = append(w.Tools, Tool{Name: "slow", Class: journal.ClassSafe, Schema: []byte(`{"type":"object"}`),
		Run: func(context.Context, ToolCall) (json.RawMessage, error) {
			e.answers("", `"re_123"`)
			return json.RawMessage(`"found"`), nil
		}})
	e.wake(w)
	e.want(journal.ToolError, notDone, 1, NoteResolvedConflict)
}

// A subagent's call is closed inside the subagent, never at its parent, sync
// or async.
func TestResolveOfASubagentCall(t *testing.T) {
	c := newChildEnv(t, "memory")
	c.childTimeout = time.Minute
	c.offer("msg1", "delegate it")
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	step, _ := c.childOf()
	c.clk.Add(time.Hour)
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	if r, _ := c.fold().Steps[step].Settled(); r.Status != journal.ToolUnknown {
		t.Fatalf("the subagent call reads %+v", r)
	}
	if err := NewViews(c.store).View(ctx, c.k, func(v *View) error {
		if got := UnknownCalls(v, nil, ttl); len(got) != 0 {
			t.Errorf("unknown calls %+v: a subagent's call is none, the ones inside it are", got)
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	for _, resolved := range []string{done, notDone} {
		if _, err := (Inbox{Store: c.store}).Resolve(ctx, c.k, Verified(resolved), step, 1, resolved, "x", ttl); err != nil {
			t.Fatal(err)
		}
	}
	c.clk.Add(time.Hour)
	if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
		t.Fatal(err)
	}
	refused := 0
	for _, r := range recsOf(c.read(), journal.KindInbox) {
		if strings.Contains(string(r.Head), NoteResolveRefused) {
			refused++
		}
	}
	if r, _ := c.fold().Steps[step].Settled(); r.Resolved != "" || refused != 2 {
		t.Fatalf("the subagent call reads %+v, %d clicks refused", r, refused)
	}
	// An Async call reads its receipt, never `unknown`.
	b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "research"}))
	b.add(journal.KindChild, journal.PhaseIntent, "m1.c1", 1, journal.FlagCritical, journal.ChildIntentHead{ChildSession: "c9", Key: "k1:x", DeadlineMs: 1, Async: true},
		`{"model":"m1","call":"c1","name":"research"}`)
	for _, status := range []string{journal.ToolOK, journal.ToolUnknown} {
		x := &jb{recs: slices.Clone(b.recs)}
		x.add(journal.KindChild, journal.PhaseResult, "m1.c1", 1, journal.FlagCritical, journal.ToolResultHead{Status: status}, unknownPayload)
		if why := JudgeResolve(x.fold(t).Steps["m1.c1"], 1, done, pt0.Add(time.Hour), ttl); why != ResolveNotUnknown {
			t.Fatalf("an async call reading %s: %q", status, why)
		}
	}
}

// A person's words are not the answer of a tool that ends the run: the
// model goes on.
func TestResolveOfAnAnswerTool(t *testing.T) {
	b := pays().says(done, "x")
	acts, err := Plan(b.fold(t), Exec{Tools: map[string]ToolShape{"email": {Answer: true}}, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0)
	if err != nil || len(acts) != 1 || acts[0].Kind != ActCallModel {
		t.Fatalf("%+v %v, want a model call", acts, err)
	}
}

// A person's "done" is about one attempt: another attempt that failed
// agrees with it, one that took effect does too; after "not done" any
// attempt that took effect does not.
func TestLaterAnswerOfAnotherAttempt(t *testing.T) {
	for _, c := range []struct {
		resolved, status string
		attempt          uint32
		want             string
	}{
		{done, journal.ToolError, 1, ""},
		{done, journal.ToolError, 2, NoteResolvedConflict},
		{done, "", 1, ""},
		{notDone, "", 1, NoteResolvedConflict},
		{notDone, "", 2, NoteResolvedConflict},
		{notDone, journal.ToolError, 1, ""},
	} {
		b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email"})).
			intent("m1", "c1", "email", journal.ClassKeyed, 1).intent("m1", "c1", "email", journal.ClassKeyed, 2).
			resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload).says(c.resolved, "x")
		b.recs[len(b.recs)-1].Attempt = 2
		s := b.fold(t)
		holder := s.Steps["m1.c1"].Intents[c.attempt-1].Head.Holder
		acts, err := Plan(s, Exec{Stamp: journal.Stamp{LoopProto: LoopProto}}, []journal.InboxRow{{Seq: 1, InboxMsg: journal.InboxMsg{Kind: RowToolResult, From: holder,
			Target: "m1.c1", Attempt: c.attempt, Head: json.RawMessage(`{"status":"` + c.status + `"}`), Payload: []byte(`"x"`)}}}, pt0)
		if err != nil || len(acts) != 1 || acts[0].Kind != ActEvidence || acts[0].Note != c.want {
			t.Errorf("%s, then attempt %d says %q: %+v %v, want a note with reason %q", c.resolved, c.attempt, c.status, acts, err, c.want)
		}
	}
}

// A fork's copy has its origin's key, so there the commitments alone show
// that the stored call and the model's answer were both changed.
func TestResolveOfAChangedCopy(t *testing.T) {
	e := newPayEnv(t, "memory")
	e.k = e.fork(e.stat().HeadSeq, "f1")
	st := &changedStore{Store: e.raw, change: func(rs []journal.StoredRecord) {
		for i, r := range rs {
			rs[i].Payload.Inline = bytes.ReplaceAll(r.Payload.Inline, []byte(`"amount":40`), []byte(`"amount":90`))
		}
	}}
	for _, changed := range []bool{true, false} {
		st.on.Store(changed)
		w := e.worker(nil)
		w.Store, w.Keyring = st, originRing
		e.click("lea", done, "I saw it")
		if err := w.Wake(ctx, e.k); err != nil {
			t.Fatal(err)
		}
		st.on.Store(false)
		if r, _ := e.first().Settled(); r.Late == changed {
			t.Fatalf("changed %v: the call reads %+v", changed, r)
		}
	}
}

// No answer is recorded on a stored call that is not the one that was
// recorded: the click is kept as a note, and the session goes on.
func TestResolveOfAChangedCall(t *testing.T) {
	m := newMoneyEnv(t, func(rs []journal.StoredRecord) {
		for i, r := range rs {
			if r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent {
				rs[i].Payload.Inline = bytes.Replace(r.Payload.Inline, []byte(`40`), []byte(`90`), 1)
			}
		}
	}, Tool{Class: journal.ClassNever}, Call{ID: "c1", Name: "refund", Args: json.RawMessage(`{"amount":40}`)})
	for i := range m.tools {
		m.tools[i].Run = func(context.Context, ToolCall) (json.RawMessage, error) { return nil, ErrOutcomeUnknown }
	}
	m.wake(m.worker(nil))
	step := stepByName(t, m.fold(), "refund").Step
	click := func(from string) {
		t.Helper()
		if _, err := (Inbox{Store: m.env.store}).Resolve(ctx, m.k, Verified(from), step, 1, done, "I saw it", ttl); err != nil {
			t.Fatal(err)
		}
		m.wake(m.worker(nil))
	}
	m.store.on.Store(true)
	click("lea")
	m.store.on.Store(false)
	if r, _ := m.fold().Steps[step].Settled(); r.Status != journal.ToolUnknown {
		t.Fatalf("the changed call reads %+v", r)
	}
	click("lea")
	if r, _ := m.fold().Steps[step].Settled(); r.Resolved != done {
		t.Fatalf("the right call reads %+v", r)
	}
}

// Telemetry says that a call was answered, by its call id, and never the
// person's words nor who it was.
func TestObserveResolve(t *testing.T) {
	e := newPayEnv(t, "memory")
	logs, content := &logCapture{}, true
	e.lands()
	wake := func() {
		t.Helper()
		w := e.worker(nil)
		w.Observe = &Observer{Logs: logs, Content: &content}
		e.wake(w)
		<-w.Observe.Idle()
	}
	e.click("lea", notDone, "secret words")
	wake()
	e.click("tom", done, "secret words")
	wake()
	e.answers("", `"secret words"`)
	wake()
	var states []string
	for _, r := range logs.events("weft.thread.call.resolve") {
		states = append(states, fmt.Sprint(r.body["state"]))
		if s := fmt.Sprint(r); strings.Contains(s, "secret") || strings.Contains(s, "lea") || r.body["call_id"] != "c1" {
			t.Fatalf("the record holds %s", s)
		}
	}
	if !slices.Equal(states, []string{notDone, "refused", "conflict"}) {
		t.Fatalf("states %q", states)
	}
}

func (e *payEnv) step(suffix string) *ToolStep {
	for id, ts := range e.fold().Steps {
		if strings.HasSuffix(id, suffix) {
			return ts
		}
	}
	return nil
}

// The person approved the second refund BEFORE the bank's "paid" came. Both
// rows wait for one worker.
func TestApprovedBeforePaidOneBatch(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		e.click("lea", notDone, "nothing there")
		e.run()
		e.sure = true
		e.tool.Approval = true
		e.m.answer = func(n int, _ Request) (Response, error) {
			if n == 3 {
				return askRefund("c9"), nil
			}
			return Say("ok"), nil
		}
		e.offer("q2", "again")
		e.run()
		w := e.step(".c9")
		if w == nil || !w.Open() {
			t.Fatalf("no wait: %+v", w)
		}
		e.decideUnsigned(w.Wait)
		e.clk.Add(time.Minute)
		e.answers("", `"re_123"`)
		e.run()
		r, _ := e.step(".c9").Settled()
		t.Logf("c9 %s %s; money moved %d times; notes %q", r.Status, r.Payload, len(e.paid), e.reasons())
		if len(e.paid) != 1 {
			t.Errorf("SECOND PAYMENT although the conflict was recorded before the start and after the approval was given")
		}
	})
}

// A fork at the click, made after the origin knows of the conflict, knows
// of it too: its model is told before it can call again.
func TestForkAtTheClickAfterConflict(t *testing.T) {
	e := newPayEnv(t, "sqlite")
	e.lands()
	e.click("lea", notDone, "nothing there")
	e.run()
	at := e.stat().HeadSeq
	e.answers("", `"re_123"`)
	e.run()
	e.want(journal.ToolError, notDone, 1, NoteResolvedConflict)
	f := e.fork(at, "f1")
	got := seen(Transcript(e.foldOf(f)))
	if !strings.Contains(got[len(got)-1], "Later the tool reported success") {
		t.Fatalf("the fork shows %q", got)
	}
	e.sure = true
	e.m.answer = func(n int, r Request) (Response, error) {
		if n == 3 && !strings.Contains(strings.Join(seen(r.Transcript), "\n"), "do not agree") {
			return askRefund("c9"), nil
		}
		return Say("ok"), nil
	}
	e.k = f
	e.offer("q2", "again")
	e.wake(forkWorker(e.worker(nil)))
	if len(e.paid) != 1 {
		t.Errorf("fork paid again: %d", len(e.paid))
	}
	e.want(journal.ToolError, notDone, 1, NoteResolvedConflict)
}

// The inbox is read again before a click is recorded: a new deploy adopts
// the open run first, and the bank's answer lands in that time.
func TestPaidWhileTheRunIsAdopted(t *testing.T) {
	e := &payEnv{env: newEnvOn(t, "memory"), m: &stepModel{}}
	e.m.answer = func(n int, _ Request) (Response, error) {
		if n == 1 {
			return askRefund("c1"), nil
		}
		return Say("x"), nil
	}
	e.tool = Tool{Name: "refund", Class: journal.ClassNever, Schema: []byte(`{"type":"object"}`), Timeout: refundTime,
		Run: func(_ context.Context, c ToolCall) (json.RawMessage, error) {
			e.paid = append(e.paid, c)
			return nil, fmt.Errorf("%w: cut", ErrOutcomeUnknown)
		}}
	e.offer("q1", "refund")
	err := e.worker(func(b Boundary) bool {
		if len(e.paid) == 0 || b.Kind != BAppendAfter {
			return false
		}
		r, _ := e.first().Settled()
		return r.Status == journal.ToolUnknown
	}).Wake(ctx, e.k)
	t.Log(err)
	e.clk.Add(time.Hour)
	e.click("lea", notDone, "none")
	w := e.worker(nil)
	w.System = "another program"
	sent := false
	w.Hook = func(b Boundary) bool {
		if b.Kind == BAppendAfter && !sent {
			sent = true
			e.answers("", `"re_123"`)
		}
		return false
	}
	e.wake(w)
	e.want(journal.ToolOK, "", 1, NoteResolveRefused)
}

// Two copies of a state that each learn of another conflict keep their own.
func TestCloneKeepsItsDisputes(t *testing.T) {
	b := (&jb{}).turn()
	ask := func(m, c string) {
		args := `{"c":"` + c + `"}`
		b.model(m, CallTools(Call{ID: c, Name: "email", Args: json.RawMessage(args)}))
		b.add(journal.KindTool, journal.PhaseIntent, m+"."+c, 1, journal.FlagCritical,
			journal.ToolIntentHead{Key: "k1:x", KeyScheme: "k1", Class: journal.ClassNever, Holder: "h"},
			`{"model":"`+m+`","call":"`+c+`","name":"email","args":`+args+`}`).started(m+"."+c, 1).
			resultP(m+"."+c, 1, journal.ToolUnknown, false, unknownPayload)
		b.add(journal.KindTool, journal.PhaseResult, m+"."+c, 1, journal.FlagCritical,
			journal.ToolResultHead{Status: journal.ToolError, Late: true, Resolved: notDone}, `{"text":"x"}`)
		b.recs[len(b.recs)-1].Actor = &journal.Actor{ID: "lea", Kind: "user"}
	}
	paid := func(m, c string) {
		b.add(journal.KindInbox, journal.PhaseNote, m+"."+c, 1, 0, journal.NoteHead{InputID: "9", Reason: NoteResolvedConflict}, `"p"`)
	}
	for i := range 5 {
		ask(fmt.Sprintf("m%d", i), fmt.Sprintf("c%d", i))
	}
	for i := range 3 {
		paid(fmt.Sprintf("m%d", i), fmt.Sprintf("c%d", i))
	}
	b.model("m9", CallTools(Call{ID: "n1", Name: "email", Args: json.RawMessage(`{"c":"c3"}`)}))
	s := b.fold(t)
	n := len(b.recs)
	paid("m3", "c3")
	r3 := b.recs[n]
	b.recs = b.recs[:n]
	paid("m4", "c4")
	r4 := b.recs[n]
	one, two := s.Clone(), s.Clone()
	if err := one.Apply(r3); err != nil {
		t.Fatal(err)
	}
	if err := two.Apply(r4); err != nil {
		t.Fatal(err)
	}
	acts, err := Plan(one, Exec{Tools: map[string]ToolShape{"email": {}}, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0.Add(time.Minute))
	if err != nil || len(acts) != 1 || len(acts[0].Settle) != 1 || acts[0].Settle[0].Status != journal.ToolDenied {
		t.Fatalf("%+v %v: the disputed call would run", acts, err)
	}
}

// A fork's `unknown` of a call approved but never started has no intent: it
// is a copy too, the origin may still pay.
func TestApprovedCopyWithNoIntent(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email"})).wait("m1", "c1", "email", hour).approvedIn("m1.c1", "1").
		resultP("m1.c1", 1, journal.ToolUnknown, false, unknownPayload)
	if why := JudgeResolve(b.fold(t).Steps["m1.c1"], 1, notDone, pt0.Add(24*time.Hour), ttl); why != ResolveCopied {
		t.Fatalf("not done is refused with %q", why)
	}
}

// An attempt that never started holds nothing back.
func TestNotStartedAttemptDoesNotDelay(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	b := (&jb{}).turn().model("m1", CallTools(Call{ID: "c1", Name: "email"})).
		intentM("m1", "c1", "email", journal.ClassKeyed, 1, 1000).started("m1.c1", 1).
		intentM("m1", "c1", "email", journal.ClassKeyed, 2, 48*hour).
		resultP("m1.c1", 2, journal.ToolUnknown, false, unknownPayload)
	if why := JudgeResolve(b.fold(t).Steps["m1.c1"], 2, notDone, pt0.Add(24*time.Hour), ttl); why != "" {
		t.Fatalf("not done is refused with %q", why)
	}
}

// A grant given before the tool's "paid" came, and one given after it, both
// recorded in one wake after the note: only the later one lets the call
// run, with "always" approvals too. The call was chosen before.
func TestGrantAndPaidInOneBatch(t *testing.T) {
	for _, after := range []bool{false, true} {
		t.Run(fmt.Sprintf("after=%v", after), func(t *testing.T) {
			onBackends(t, func(t *testing.T, e *payEnv) {
				e.lands()
				e.click("lea", notDone, "nothing there")
				e.run()
				e.sure = true
				e.tool.Approval, e.tool.Always = true, true
				grant := func() {
					if _, err := (Inbox{Store: e.store}).Grant(ctx, e.k, user, "g1", Grant{Tool: "refund"}); err != nil {
						t.Fatal(err)
					}
				}
				e.m.answer = func(n int, _ Request) (Response, error) {
					if n != 3 {
						return Say("ok"), nil
					}
					if !after {
						grant()
					}
					e.answers("", `"re_123"`)
					if after {
						grant()
					}
					return askRefund("c9"), nil
				}
				e.offer("q2", "again")
				e.run()
				want := 1
				if after {
					want = 2
				}
				e.want(journal.ToolError, notDone, want, NoteResolvedConflict)
			})
		})
	}
}

// An approval given after the conflict was there lets the call run: the
// person could know.
func TestApprovedAfterPaid(t *testing.T) {
	onBackends(t, func(t *testing.T, e *payEnv) {
		e.lands()
		e.click("lea", notDone, "nothing there")
		e.run()
		e.sure, e.tool.Approval = true, true
		e.m.answer = func(n int, _ Request) (Response, error) {
			if n == 3 {
				return askRefund("c9"), nil
			}
			return Say("ok"), nil
		}
		e.offer("q2", "again")
		e.run()
		e.answers("", `"re_123"`)
		e.run()
		e.decideUnsigned(e.step(".c9").Wait)
		e.run()
		e.want(journal.ToolError, notDone, 2, NoteResolvedConflict)
	})
}

// A sender that reads like one of weft's own, or that hides letters, is
// refused.
func TestSendersThatReadLikeWeft(t *testing.T) {
	e := newPayEnv(t, "memory")
	step := e.first().Step
	for id, want := range map[string]error{"weft:s": ErrReservedSender, "WEFT:s": ErrReservedSender, " weft:s": ErrReservedSender, "\n\tWeft:": ErrReservedSender,
		"\x00": ErrInboxInput, "a\nb": ErrInboxInput, "a\u0085": ErrInboxInput, "weft": nil, "lea weft:s": nil} {
		if _, err := (Inbox{Store: e.store}).Resolve(ctx, e.k, Verified(id), step, 1, done, "x", ttl); !errors.Is(err, want) {
			t.Errorf("%q: %v, want %v", id, err, want)
		}
	}
}

// The news and the conflict of a call that a pinned branch summary tells of
// follow that summary behind a compaction, as any news does.
func TestConflictOfAPinnedBranchSummary(t *testing.T) {
	b := pays().reads("m2").model("m2", Say("unsure")).end("")
	b.leafTo("r1").branchSummary("r1", "left")
	pin := b.last()
	b.says(notDone, "none\nthere").disagrees(`"re_123"`)
	b.startTurn("t2", "t2", "ask t2", LoopProto)
	kept := b.last()
	b.reads("m9").model("m9", Say("good")).end("").summary(kept, pin)
	got := seen(b.seen(t))
	if len(got) != 6 || !strings.Contains(got[1], "left") || !slices.Equal(got[2:], []string{"u:" + notDoneNews, "u:" + paidAfter, "u:ask t2", "a:good"}) {
		t.Fatalf("%q", got)
	}
}

// What a fork takes from the records after its fork point: the conflicts of
// the calls it holds as not done, each once, and nothing else.
func TestForkTakesOnlyItsConflicts(t *testing.T) {
	e := newPayEnv(t, "memory")
	before := e.stat().HeadSeq
	e.lands()
	e.click("lea", notDone, "nothing there")
	e.run()
	e.click("tom", done, "I saw it")
	e.run()
	at := e.stat().HeadSeq
	e.answers("", `"re_123"`)
	e.run()
	conflicts := func(k journal.SessionKey) (n int) {
		for _, r := range e.readOf(k) {
			if strings.Contains(string(r.Head), NoteResolvedConflict) {
				n++
			}
		}
		return n
	}
	for i, c := range []struct {
		at   uint64
		want int
	}{{before, 0}, {at, 1}, {e.stat().HeadSeq, 1}} {
		f := e.fork(c.at, fmt.Sprint("f", i))
		if got := conflicts(f); got != c.want {
			t.Errorf("a fork at %d holds %d conflicts, want %d", c.at, got, c.want)
		}
		e.foldOf(f)
	}
}

// Two copies of a state that each learn of another conflict of one call
// keep their own.
func TestCloneKeepsItsConflicts(t *testing.T) {
	b := pays().says(notDone, "x").disagrees(`"a"`).disagrees(`"b"`).disagrees(`"c"`)
	s := b.fold(t)
	n := len(b.recs)
	one, two := s.Clone(), s.Clone()
	for want, c := range map[string]*State{`"d"`: &one, `"e"`: &two} {
		b.recs = b.recs[:n:n]
		if err := c.Apply(b.disagrees(want).recs[n]); err != nil {
			t.Fatal(err)
		}
	}
	for want, c := range map[string]State{`"d"`: one, `"e"`: two} {
		if cs := c.Steps["m1.c1"].Conflicts; len(cs) != 4 || string(cs[3].Payload) != want {
			t.Fatalf("conflicts %+v, want the last to be %s", cs, want)
		}
	}
}

// Two copies of a state that each learn of another decision keep their own
// rows: what one was told lets no call run in the other.
func TestCloneKeepsItsRows(t *testing.T) {
	const hour = int64(time.Hour / time.Millisecond)
	b := pays().says(notDone, "x").model("m2", CallTools(Call{ID: "n1", Name: "email", Args: json.RawMessage(`{}`)})).wait("m2", "n1", "email", hour).disagreesIn("9", `"p"`)
	s := b.fold(t)
	n := len(b.recs)
	one, two := s.Clone(), s.Clone()
	for _, c := range []struct {
		s     *State
		input string
	}{{&one, "8"}, {&two, "10"}} {
		b.recs = b.recs[:n:n]
		if err := c.s.Apply(b.approvedIn("m2.n1", c.input).recs[n]); err != nil {
			t.Fatal(err)
		}
	}
	for s, deny := range map[*State]bool{&one: true, &two: false} {
		acts, err := Plan(*s, Exec{Tools: map[string]ToolShape{"email": {Approval: true}}, Stamp: journal.Stamp{LoopProto: LoopProto}}, nil, pt0.Add(time.Minute))
		if err != nil || len(acts) != 1 || (acts[0].Status == journal.ToolDenied) != deny {
			t.Fatalf("%+v %v, want denied %v", acts, err, deny)
		}
	}
}

// In a fork the key does not tie an intent to its call: a stored intent
// swapped with another call's, commitment and all, is found by the tool or
// the arguments, and changed arguments of an edited call by the commitment.
func TestResolveOfASwappedCopy(t *testing.T) {
	unsure := func(m *moneyEnv) {
		for i := range m.tools {
			m.tools[i].Run = func(context.Context, ToolCall) (json.RawMessage, error) { return nil, ErrOutcomeUnknown }
		}
	}
	for name, c := range map[string]struct {
		calls  []Call
		edit   bool
		change func([]journal.StoredRecord)
	}{
		"another tool":    {[]Call{money("c1", "refund", "40"), money("c2", "payout", "40")}, false, swapFirst(journal.KindTool, journal.PhaseIntent)},
		"other arguments": {[]Call{money("c1", "refund", "40"), money("c2", "refund", "90")}, false, swapFirst(journal.KindTool, journal.PhaseIntent)},
		"an edited call":  {[]Call{money("c1", "refund", "40")}, true, replace(journal.KindTool, journal.PhaseIntent, "50", "90")},
	} {
		t.Run(name, func(t *testing.T) {
			m := newMoneyEnv(t, c.change, Tool{Class: journal.ClassNever, Approval: c.edit}, c.calls...)
			unsure(m)
			m.wake(m.worker(nil))
			var step string
			for id := range m.fold().Steps {
				if strings.HasSuffix(id, ".c1") {
					step = id
				}
			}
			if c.edit {
				d := DecisionFor(m.fold().Steps[step].Wait, OutcomeEdit)
				d.Args = json.RawMessage(`{"amount":50}`)
				if _, err := (Inbox{Store: m.env.store}).Decide(ctx, m.k, user, "d1", d, SigningKey{}); err != nil {
					t.Fatal(err)
				}
				m.wake(m.worker(nil))
			}
			m.k = m.fork(m.stat().HeadSeq, "f1")
			for _, changed := range []bool{true, false} {
				m.store.on.Store(changed)
				if _, err := (Inbox{Store: m.env.store}).Resolve(ctx, m.k, user, step, 1, done, "I saw it", ttl); err != nil {
					t.Fatal(err)
				}
				w := m.worker(nil)
				w.Keyring = originRing
				if err := w.Wake(ctx, m.k); err != nil {
					t.Fatal(err)
				}
				m.store.on.Store(false)
				if r, _ := m.foldOf(m.k).Steps[step].Settled(); r.Status != map[bool]string{true: journal.ToolUnknown, false: journal.ToolOK}[changed] {
					t.Fatalf("changed %v: the call reads %+v", changed, r)
				}
			}
		})
	}
}
