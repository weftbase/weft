package thread_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// The refund tool of these tests moves money at each run and cannot say
// so: it has no payment key and no check.

const (
	refundLimit = time.Second // the tool's time limit
	secretOrder = "ORDERSECRET77"
	secretWords = "WORDSSECRET88"
	lea         = thread.Actor("lea")
	tom         = thread.Actor("tom")
)

type refundIn struct {
	Order string `json:"order"`
}

func cutRefund(ran *runs, opts ...core.ToolOption) *core.ToolDef {
	return core.Tool("refund", "pays money back", func(ctx context.Context, _ refundIn) (string, error) {
		ran.add(ctx)
		return "", fmt.Errorf("%w: the line was cut", core.ErrOutcomeUnknown)
	}, core.NoApproval()).With(append([]core.ToolOption{core.Timeout(refundLimit)}, opts...)...)
}

func callRefund(id string) wefttest.Step {
	return wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: id, Args: `{"order":"` + secretOrder + `"}`})
}

func memWorld(t *testing.T) *world {
	return newWorld(t, func(_ *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
}

// unknownRig is a session whose refund c1 has an unknown outcome; the test
// wakes it by hand.
type unknownRig struct {
	*world
	ctx context.Context
	s   *thread.Session
	ran runs
}

// newUnknownRig plays more after the model read the unknown outcome.
func newUnknownRig(t *testing.T, w *world, more ...wefttest.Step) *unknownRig {
	t.Helper()
	r := &unknownRig{world: w, ctx: context.Background()}
	steps := append([]wefttest.Step{callRefund("c1"), wefttest.Say("I could not confirm it.")}, more...)
	r.s = w.create(&proc{st: w.st}, core.New(wefttest.Script(steps...), cutRefund(&r.ran), core.Name("test-agent")))
	r.say("refund it")
	return r
}

// say sends msg and runs a wake.
func (r *unknownRig) say(msg string) {
	r.t.Helper()
	if _, err := r.s.Send(r.ctx, core.User(msg)); err != nil {
		r.t.Fatal(err)
	}
	wakeOK(r.t, r.s)
}

// call is the session's one unknown call, as the list and Info read it.
func (r *unknownRig) call() thread.UnknownCall {
	r.t.Helper()
	cs, err := r.s.UnknownCalls(r.ctx)
	if err != nil || len(cs) != 1 {
		r.t.Fatalf("UnknownCalls = %+v, %v; want one", cs, err)
	}
	info, err := r.st.UnknownCall(cs[0].ID).Info(r.ctx)
	if err != nil {
		r.t.Fatal(err)
	}
	a, _ := json.Marshal(info)
	b, _ := json.Marshal(cs[0])
	if !bytes.Equal(a, b) {
		r.t.Fatalf("Info reads\n%s\nthe list\n%s", a, b)
	}
	return cs[0]
}

func (r *unknownRig) handle() *thread.UnknownCallHandle { return r.st.UnknownCall(r.call().ID) }

// lands moves the clock to the first moment that NotDone is taken.
func (r *unknownRig) lands() { r.clock.Advance(r.call().NotDoneFrom.Sub(r.clock.Now())) }

// tool offers the tool's own answer to an attempt of the session's call.
func (r *unknownRig) tool(attempt uint32, status, payload string) {
	r.t.Helper()
	for _, e := range records(r.t, r.s) {
		if e.Kind != journal.KindTool || e.Phase != journal.PhaseIntent || e.Attempt != attempt {
			continue
		}
		var h journal.ToolIntentHead
		if err := json.Unmarshal(e.Head, &h); err != nil {
			r.t.Fatal(err)
		}
		if _, err := (engine.Inbox{Store: thread.JournalOf(r.st)}).Answer(r.ctx, r.s.Key(), engine.Verified(h.Holder), e.Step, attempt, status, []byte(payload)); err != nil {
			r.t.Fatal(err)
		}
		return
	}
	r.t.Fatalf("no attempt %d", attempt)
}

// clicks are the persons' answers that wait.
func (r *unknownRig) clicks() []journal.InboxRow {
	r.t.Helper()
	rows, err := thread.JournalOf(r.st).Inbox(r.ctx, r.s.Key(), 0)
	if err != nil {
		r.t.Fatal(err)
	}
	var out []journal.InboxRow
	for _, row := range rows {
		if row.Kind == engine.RowResolve {
			out = append(out, row)
		}
	}
	return out
}

// answered counts the records that hold a person's answer.
func (r *unknownRig) answered() int {
	r.t.Helper()
	n := 0
	for _, e := range records(r.t, r.s) {
		if e.Kind == journal.KindTool && bytes.Contains(e.Head, []byte(`"resolved"`)) {
			n++
		}
	}
	return n
}

func (r *unknownRig) want(state thread.UnknownCallState, outcome thread.UnknownCallOutcome, by thread.Actor, text string) thread.UnknownCall {
	r.t.Helper()
	c := r.call()
	if c.State != state {
		r.t.Fatalf("state %q, want %q (%+v)", c.State, state, c)
	}
	if outcome == "" {
		if c.Answer != nil {
			r.t.Fatalf("answer %+v, want none", *c.Answer)
		}
		return c
	}
	if a := c.Answer; a == nil || a.Outcome != outcome || a.By != by || a.Text != text || a.At.IsZero() {
		r.t.Fatalf("answer %+v, want %s by %q: %q", c.Answer, outcome, by, text)
	}
	return c
}

// A person sees which call it is, and what to look for, and says Done; the
// answer waits until a Worker applies it.
func TestUnknownCallDone(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w, wefttest.Say("It is paid."))
		c := r.want(thread.UnknownCallOpen, "", "", "")
		if c.Session != r.s.Key() || c.Parent != (thread.SessionKey{}) || c.Call.ID != "c1" || c.Call.Name != "refund" || !strings.Contains(string(c.Call.Args), secretOrder) ||
			c.IdempotencyKey != r.ran.keys()[0] || c.Turn == "" || c.Copied || c.CopiedFrom != "" || c.StartedAt.IsZero() {
			t.Fatalf("call = %+v", c)
		}
		if want := c.StartedAt.Add(refundLimit + recTTL + time.Millisecond); !c.NotDoneFrom.Equal(want) {
			t.Fatalf("NotDoneFrom = %v, want %v", c.NotDoneFrom, want)
		}
		if err := r.handle().Done(r.ctx, "refund re_123, 40 EUR", lea); err != nil { // at once: no moment to wait for
			t.Fatal(err)
		}
		r.want(thread.UnknownCallWaiting, thread.UnknownCallDone, lea, "refund re_123, 40 EUR")
		wakeOK(t, r.s)
		r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "refund re_123, 40 EUR")
		if st := mustStatus(t, r.s); st.OpenTurn != "" {
			t.Fatalf("Status = %+v", st)
		}
		r.say("And now?")
		if texts := strings.Join(contextTexts(r.s), "\n"); !strings.Contains(texts, "refund re_123, 40 EUR") || r.ran.n() != 1 {
			t.Fatalf("the refund ran %d times, the model read\n%s", r.ran.n(), texts)
		}
	})
}

// NotDone is taken from NotDoneFrom on and not a millisecond before; its
// error has the time. Then the model may call again: a new payment with a
// new key, and no question for a tool that needs no approval.
func TestNotDoneNotBefore(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w, callRefund("c2"), wefttest.Say("again unknown"))
		h, from := r.handle(), r.call().NotDoneFrom
		for _, now := range []time.Time{r.clock.Now(), from.Add(-time.Millisecond)} {
			r.clock.Advance(now.Sub(r.clock.Now()))
			err := h.NotDone(r.ctx, "no refund at the bank", lea)
			var early *thread.TooEarlyError
			if !errors.Is(err, thread.ErrTooEarly) || !errors.As(err, &early) || !early.NotBefore.Equal(from) || !strings.Contains(err.Error(), from.UTC().Format("15:04:05.000")) {
				t.Fatalf("NotDone at %v = %v, want too early until %v", now, err, from)
			}
			if len(r.clicks()) != 0 {
				t.Fatal("an early answer was stored")
			}
		}
		r.clock.Advance(time.Millisecond)
		if err := h.NotDone(r.ctx, "no refund at the bank", lea); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, r.s)
		r.want(thread.UnknownCallClosed, thread.UnknownCallNotDone, lea, "no refund at the bank")
		r.say("Then try again.")
		if keys := r.ran.keys(); len(keys) != 2 || keys[0] == keys[1] {
			t.Fatalf("payment keys %q, want two that differ", keys)
		}
	})
}

// A click that was stored too early and still waits does not stop the later
// one: that one counts.
func TestEarlyAnswerDoesNotBlockTheLaterOne(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		// As a process does whose clock is ahead of the store's.
		ahead := threadtest.NewClock(r.clock.Now().Add(time.Hour))
		fast := over(t, thread.JournalOf(w.st), thread.WithClock(ahead), thread.LeaseTTL(recTTL), thread.ExternalWorkers())
		id := r.call().ID
		if err := fast.UnknownCall(id).NotDone(r.ctx, "nothing there", lea); !errors.Is(err, thread.ErrTooEarly) {
			t.Fatalf("NotDone from a clock ahead = %v, want too early", err)
		}
		if len(r.clicks()) != 1 {
			t.Fatal("the test stored no early click")
		}
		r.want(thread.UnknownCallOpen, "", "", "") // it can never apply
		r.lands()
		for range 2 {
			if err := r.st.UnknownCall(id).NotDone(r.ctx, "nothing there", lea); err != nil {
				t.Fatalf("the later click = %v", err)
			}
		}
		if n := len(r.clicks()); n != 2 {
			t.Fatalf("%d clicks wait, want the early one and one later", n)
		}
		wakeOK(t, r.s)
		r.want(thread.UnknownCallClosed, thread.UnknownCallNotDone, lea, "nothing there")
		if r.answered() != 1 {
			t.Fatalf("%d records", r.answered())
		}
	})
}

// Ten equal clicks at once are one row and one record, also while wakes
// read them.
func TestTenEqualAnswers(t *testing.T) {
	for _, waking := range []bool{false, true} {
		t.Run(fmt.Sprintf("waking %t", waking), func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				r := newUnknownRig(t, w)
				h := r.handle()
				var wg sync.WaitGroup
				for i := range 10 {
					wg.Go(func() {
						if err := h.Done(r.ctx, fmt.Sprintf("words %d", i%2), lea); err != nil {
							t.Errorf("Done = %v", err)
						}
					})
				}
				if waking {
					for range 5 {
						wakeOK(t, r.s)
					}
				}
				wg.Wait()
				if n := len(r.clicks()) + r.answered(); n != 1 {
					t.Errorf("%d answers, want one", n)
				}
				wakeOK(t, r.s)
				if c := r.call(); r.answered() != 1 || c.State != thread.UnknownCallClosed {
					t.Errorf("%d records, the call %+v", r.answered(), c)
				}
				for _, e := range records(t, r.s) {
					if e.Kind == journal.KindInbox {
						t.Errorf("a click became a note: %s", e.Head)
					}
				}
			})
		})
	}
}

// Two people answer at the same moment: one counts, and WaitApplied names
// it to the other.
func TestTwoPeopleAtOnce(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		r.lands()
		h := r.handle()
		var leaErr, tomErr error
		var wg sync.WaitGroup
		wg.Go(func() { leaErr = h.Done(r.ctx, secretWords, lea, thread.WaitApplied()) })
		wg.Go(func() { tomErr = h.NotDone(r.ctx, secretWords, tom, thread.WaitApplied()) })
		finished := make(chan struct{})
		go func() { wg.Wait(); close(finished) }()
		for open := true; open; {
			select {
			case <-finished:
				open = false
			default:
				wakeOK(t, r.s)
				r.clock.Advance(10 * time.Millisecond)
				time.Sleep(time.Millisecond)
			}
		}
		c := r.call()
		if c.Answer == nil || c.State != thread.UnknownCallClosed {
			t.Fatalf("call = %+v", c)
		}
		first, won, lost := lea, leaErr, tomErr
		if c.Answer.By == tom {
			first, won, lost = tom, tomErr, leaErr
		}
		if won != nil || !errors.Is(lost, thread.ErrUnknownCallClosed) || !strings.Contains(lost.Error(), `"`+string(first)+`"`) || strings.Contains(lost.Error(), secretWords) {
			t.Fatalf("%s won with %v; the other got %v", first, won, lost)
		}
		if r.answered() != 1 {
			t.Fatalf("%d records", r.answered())
		}
	})
}

// Two clicks that are both stored: the first row wins, and WaitApplied
// tells the second person who was first.
func TestSecondStoredAnswerLoses(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		r.lands()
		id := r.call().ID
		// tom's click reaches the store after lea's, but he read before it.
		js := &beforeOffer{Store: thread.JournalOf(w.st)}
		slow := over(t, js, thread.WithClock(r.clock), thread.LeaseTTL(recTTL), thread.ExternalWorkers())
		js.before = func() {
			if err := r.st.UnknownCall(id).Done(r.ctx, "I saw it", lea); err != nil {
				t.Error(err)
			}
		}
		got := make(chan error, 1)
		go func() {
			got <- slow.UnknownCall(id).NotDone(r.ctx, "nothing there", tom, thread.WaitApplied())
		}()
		eventually(t, func() bool { return len(r.clicks()) == 2 })
		r.want(thread.UnknownCallWaiting, thread.UnknownCallDone, lea, "I saw it")
		wakeOK(t, r.s)
		var err error
		eventually(t, func() bool {
			r.clock.Advance(time.Second)
			select {
			case err = <-got:
				return true
			default:
				return false
			}
		})
		if !errors.Is(err, thread.ErrUnknownCallClosed) || !strings.Contains(err.Error(), `"lea" said "done"`) {
			t.Fatalf("the second = %v", err)
		}
		r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "I saw it")
	})
}

// beforeOffer runs before once, ahead of its first offer.
type beforeOffer struct {
	journal.Store
	once   sync.Once
	before func()
}

func (o *beforeOffer) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	o.once.Do(o.before)
	return o.Store.Offer(ctx, k, m)
}

// Tom's NotDone waits and Lea says Done: hers is taken and counts, and Tom
// learns it from WaitApplied and Info. The same when both are one person's.
func TestDoneBeatsANotDoneThatWaits(t *testing.T) {
	for _, first := range []thread.Actor{tom, lea} {
		t.Run(string(first)+" first", func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				r := newUnknownRig(t, w)
				r.lands()
				h := r.handle()
				got := make(chan error, 1)
				go func() { got <- h.NotDone(r.ctx, "nothing there", first, thread.WaitApplied()) }()
				eventually(t, func() bool { return len(r.clicks()) == 1 })
				r.want(thread.UnknownCallWaiting, thread.UnknownCallNotDone, first, "nothing there")
				for range 2 { // and again: no third row
					if err := h.Done(r.ctx, "I saw it", lea); err != nil {
						t.Fatalf("Done = %v", err)
					}
				}
				if n := len(r.clicks()); n != 2 {
					t.Fatalf("%d clicks wait, want two", n)
				}
				r.want(thread.UnknownCallWaiting, thread.UnknownCallDone, lea, "I saw it")
				wakeOK(t, r.s)
				var err error
				eventually(t, func() bool {
					r.clock.Advance(time.Second)
					select {
					case err = <-got:
						return true
					default:
						return false
					}
				})
				if !errors.Is(err, thread.ErrUnknownCallClosed) || !strings.Contains(err.Error(), `"lea" said "done"`) {
					t.Fatalf("NotDone, WaitApplied = %v", err)
				}
				r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "I saw it")
			})
		})
	}
}

// A Done stays, waiting and applied: the same again is fine, also with other
// words; any other is refused with who, when and which.
func TestDoneThatWaitsIsNotReplaced(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		r.lands()
		h := r.handle()
		if err := h.Done(r.ctx, secretWords, lea); err != nil {
			t.Fatal(err)
		}
		check := func(waiting bool) {
			t.Helper()
			if err := h.Done(r.ctx, "other words", lea); err != nil {
				t.Errorf("waiting %t: the same again = %v", waiting, err)
			}
			at := r.call().Answer.At.UTC().Format("2006-01-02T15:04:05.000Z")
			for name, err := range map[string]error{
				"the same person, the other answer": h.NotDone(r.ctx, "x", lea),
				"another person, the same answer":   h.Done(r.ctx, "x", tom),
				"another person, the other answer":  h.NotDone(r.ctx, "x", tom),
			} {
				if !errors.Is(err, thread.ErrUnknownCallClosed) || !strings.Contains(err.Error(), `"lea" said "done" at `+at) ||
					strings.Contains(err.Error(), secretWords) || strings.Contains(err.Error(), secretOrder) || strings.Contains(err.Error(), "not applied it yet") != waiting {
					t.Errorf("waiting %t, %s: %v", waiting, name, err)
				}
			}
		}
		check(true)
		wakeOK(t, r.s)
		check(false)
		if err := h.Done(r.ctx, "other words", lea, thread.WaitApplied()); err != nil {
			t.Errorf("the same again, WaitApplied = %v", err)
		}
		r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, secretWords)
		if len(r.clicks()) != 0 || r.answered() != 1 {
			t.Fatalf("%d clicks, %d records", len(r.clicks()), r.answered())
		}
	})
}

// The tool's own answer closes the call, also while it waits: a click is
// refused, but for Done while the tool's failure waits
// (TestDoneBesideTheToolsFailure).
func TestToolAnswersFirst(t *testing.T) {
	for _, c := range []struct {
		status, payload, text string
		want                  thread.UnknownCallOutcome
	}{
		{journal.ToolOK, `"paid re_9"`, "paid re_9", thread.UnknownCallDone},
		{journal.ToolError, `{"error":"declined"}`, "declined", thread.UnknownCallFailed},
	} {
		t.Run(c.status, func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				r := newUnknownRig(t, w)
				r.lands()
				h := r.handle()
				r.tool(1, c.status, c.payload)
				for _, state := range []thread.UnknownCallState{thread.UnknownCallWaiting, thread.UnknownCallClosed} {
					r.want(state, c.want, "", c.text)
					errs := []error{h.NotDone(r.ctx, "x", lea)}
					if state == thread.UnknownCallClosed || c.want == thread.UnknownCallDone {
						errs = append(errs, h.Done(r.ctx, "x", lea))
					}
					for _, err := range errs {
						if !errors.Is(err, thread.ErrUnknownCallClosed) || !strings.Contains(err.Error(), "the tool itself") || strings.Contains(err.Error(), c.text) {
							t.Fatalf("%s: %v", state, err)
						}
					}
					wakeOK(t, r.s)
				}
			})
		})
	}
	t.Run("it still does not know", func(t *testing.T) {
		r := newUnknownRig(t, memWorld(t))
		r.tool(1, journal.ToolUnknown, `{"error":"?"}`)
		if err := r.handle().Done(r.ctx, "I saw it", lea); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, r.s)
		r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "I saw it")
	})
}

// Lea saw the money and says Done; the tool reports "declined", before her
// answer or after it, and one wake finds both. Her answer closes the call,
// the tool's is the conflict, the model reads both, and the payment is not
// made again.
func TestDoneBesideTheToolsFailure(t *testing.T) {
	for _, toolFirst := range []bool{false, true} {
		t.Run(fmt.Sprintf("tool first %t", toolFirst), func(t *testing.T) {
			eachWorld(t, func(t *testing.T, w *world) {
				r := newUnknownRig(t, w, wefttest.Say("ok"))
				if toolFirst {
					r.tool(1, journal.ToolError, `{"error":"declined"}`)
					r.want(thread.UnknownCallWaiting, thread.UnknownCallFailed, "", "declined")
				}
				got := make(chan error, 1)
				go func() { got <- r.handle().Done(r.ctx, "re_123 is at the bank", lea, thread.WaitApplied()) }()
				eventually(t, func() bool { return len(r.clicks()) == 1 })
				if !toolFirst {
					r.tool(1, journal.ToolError, `{"error":"declined"}`)
				}
				r.want(thread.UnknownCallWaiting, thread.UnknownCallDone, lea, "re_123 is at the bank")
				if err := r.handle().Done(r.ctx, "x", tom); !errors.Is(err, thread.ErrUnknownCallClosed) || !strings.Contains(err.Error(), `"lea"`) {
					t.Fatalf("a second person = %v", err)
				}
				wakeOK(t, r.s)
				var err error
				eventually(t, func() bool {
					r.clock.Advance(time.Second)
					select {
					case err = <-got:
						return true
					default:
						return false
					}
				})
				if err != nil {
					t.Fatalf("Done, WaitApplied = %v", err)
				}
				c := r.want(thread.UnknownCallConflict, thread.UnknownCallDone, lea, "re_123 is at the bank")
				if len(c.Conflicts) != 1 || c.Conflicts[0].Outcome != thread.UnknownCallFailed || c.Conflicts[0].Text != "declined" {
					t.Fatalf("conflicts = %+v", c.Conflicts)
				}
				if err := r.handle().Done(r.ctx, "again", lea); err != nil {
					t.Fatalf("the same answer again = %v", err)
				}
				r.say("go on")
				if texts := strings.Join(contextTexts(r.s), "\n"); !strings.Contains(texts, "re_123") || !strings.Contains(texts, "declined") || r.ran.n() != 1 {
					t.Fatalf("the refund ran %d times, the model read\n%s", r.ran.n(), texts)
				}
			})
		})
	}
}

// The tool says "paid" after a person's "not done": the call is in
// conflict, the person's answer stands, and the tool's is shown.
func TestUnknownCallConflict(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		r.lands()
		if err := r.handle().NotDone(r.ctx, "nothing there", lea); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, r.s)
		if err := r.handle().Done(r.ctx, "I saw it", tom); !errors.Is(err, thread.ErrUnknownCallClosed) { // applied is final
			t.Fatalf("Done after an applied NotDone = %v", err)
		}
		r.tool(1, journal.ToolOK, `"paid re_9"`)
		wakeOK(t, r.s)
		c := r.want(thread.UnknownCallConflict, thread.UnknownCallNotDone, lea, "nothing there")
		if len(c.Conflicts) != 1 || c.Conflicts[0].Outcome != thread.UnknownCallDone || c.Conflicts[0].By != "" || c.Conflicts[0].Text != "paid re_9" || c.Conflicts[0].At.IsZero() {
			t.Fatalf("conflicts = %+v", c.Conflicts)
		}
		if err := r.handle().NotDone(r.ctx, "nothing there", lea); err != nil {
			t.Fatalf("the same answer again = %v", err)
		}
	})
}

// eaten consumes the one click that waits as an older weft does: into a
// plain note.
func (r *unknownRig) eaten() {
	r.t.Helper()
	row, js := r.clicks()[0], thread.JournalOf(r.st)
	l, err := js.Claim(r.ctx, r.s.Key(), "old", recTTL, journal.ReaderRange{Lo: engine.LoopProto, Hi: engine.LoopProto})
	if err != nil {
		r.t.Fatal(err)
	}
	head, err := json.Marshal(journal.NoteHead{InputID: fmt.Sprint(row.Seq)})
	if err != nil {
		r.t.Fatal(err)
	}
	id, err := journal.NewRecordID(rand.Reader)
	if err != nil {
		r.t.Fatal(err)
	}
	if _, _, err := js.Append(r.ctx, r.s.Key(), journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{
		Records: []journal.Record{{V: 1, ID: id, Kind: journal.KindInbox, Phase: journal.PhaseNote, Step: row.Target, Attempt: 1, Head: head,
			Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(row.Payload)), Inline: row.Payload}}},
		Consume: []uint64{row.Seq}}); err != nil {
		r.t.Fatal(err)
	}
	if err := js.Release(r.ctx, r.s.Key(), l.Token, time.Time{}); err != nil {
		r.t.Fatal(err)
	}
}

// The same click comes twice at once, and an older weft reads the first
// before the second is stored: the second does not take that row for an
// answer that stands.
func TestAnswerEatenWhileItIsRepeated(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		id := r.call().ID
		js := &beforeOffer{Store: thread.JournalOf(w.st), before: func() {
			if err := r.st.UnknownCall(id).Done(r.ctx, "I saw it", lea); err != nil {
				t.Error(err)
			}
			r.eaten()
		}}
		slow := over(t, js, thread.WithClock(r.clock), thread.LeaseTTL(recTTL), thread.ExternalWorkers())
		if err := slow.UnknownCall(id).Done(r.ctx, "I saw it", lea); err != nil {
			t.Fatal(err)
		}
		r.want(thread.UnknownCallWaiting, thread.UnknownCallDone, lea, "I saw it")
	})
}

// An older weft keeps the click as a note: WaitApplied says so, the call
// stays open and the next click works.
func TestOlderWorkerReadsTheAnswer(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		h := r.handle()
		got := make(chan error, 1)
		go func() { got <- h.Done(r.ctx, "I saw it", lea, thread.WaitApplied()) }()
		eventually(t, func() bool { return len(r.clicks()) == 1 })
		r.eaten()
		var err error
		eventually(t, func() bool {
			r.clock.Advance(time.Second)
			select {
			case err = <-got:
				return true
			default:
				return false
			}
		})
		if !errors.Is(err, thread.ErrNotApplied) || !strings.Contains(err.Error(), "older weft") {
			t.Fatalf("WaitApplied = %v", err)
		}
		r.want(thread.UnknownCallOpen, "", "", "")
		if err := h.Done(r.ctx, "I saw it", lea); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, r.s)
		r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "I saw it")
	})
}

// newSecondAttemptRig is an unknownRig whose worker died in the first run of
// the refund and whose second run could not say: the call is at attempt 2.
func newSecondAttemptRig(w *world) *unknownRig {
	w.t.Helper()
	r := &unknownRig{world: w, ctx: context.Background()}
	p := w.proc()
	crash := core.Tool("refund", "pays money back", func(ctx context.Context, _ refundIn) (string, error) {
		r.ran.add(ctx)
		p.crash()
		return "", nil
	}, core.Timeout(refundLimit), core.IdempotentByKey(), core.NoApproval())
	a := w.create(p, core.New(wefttest.Script(callRefund("c1")), crash, core.Name("test-agent")))
	if _, err := a.Send(r.ctx, core.User("pay")); err != nil {
		w.t.Fatal(err)
	}
	crashWake(w.t, a, p)
	w.lapse()
	r.s = w.open(core.New(wefttest.Script(wefttest.Say("unknown")), cutRefund(&r.ran, core.IdempotentByKey()), core.Name("test-agent")))
	wakeOK(w.t, r.s)
	if r.ran.n() != 2 {
		w.t.Fatalf("the refund ran %d times", r.ran.n())
	}
	r.lands()
	return r
}

// An earlier attempt that reported success, recorded or waiting, forbids
// NotDone.
func TestNotDoneOfACallThatTookEffect(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newSecondAttemptRig(w)
		old, err := engine.ParseUnknownID(r.call().ID)
		if err != nil || old.Attempt != 2 {
			t.Fatalf("the call's ID names %+v, %v; want attempt 2", old, err)
		}
		old.Attempt = 1 // a link kept from before the call ran again
		stale := r.st.UnknownCall(old.ID())
		_, err = stale.Info(r.ctx)
		for _, err := range []error{err, stale.Done(r.ctx, "x", lea), stale.NotDone(r.ctx, "x", lea)} {
			if !errors.Is(err, thread.ErrNotUnknown) || len(r.clicks()) != 0 {
				t.Fatalf("an older attempt's ID: %v, %d clicks", err, len(r.clicks()))
			}
		}
		if err := r.handle().NotDone(r.ctx, "nothing there", tom); err != nil {
			t.Fatal(err)
		}
		r.tool(1, journal.ToolOK, `"paid"`) // read before tom's click, which waits
		for _, when := range []string{"waiting", "recorded"} {
			if c := r.want(thread.UnknownCallOpen, "", "", ""); !c.NotDoneFrom.IsZero() {
				t.Errorf("%s: NotDoneFrom = %v, want none", when, c.NotDoneFrom)
			}
			if err := r.handle().NotDone(r.ctx, "nothing there", lea); !errors.Is(err, thread.ErrTookEffect) {
				t.Fatalf("%s: NotDone = %v", when, err)
			}
			wakeOK(t, r.s)
		}
		if err := r.handle().Done(r.ctx, "paid once", lea); err != nil {
			t.Fatal(err)
		}
	})
}

// The failure of an earlier attempt says nothing of the one a person
// answered: it is stored as that attempt's, and is no conflict.
func TestDoneBesideAnOlderFailure(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newSecondAttemptRig(w)
		if err := r.handle().Done(r.ctx, "I saw it", lea); err != nil {
			t.Fatal(err)
		}
		r.tool(1, journal.ToolError, `{"error":"declined"}`)
		wakeOK(t, r.s)
		r.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "I saw it")
		stored := 0
		for _, e := range records(t, r.s) {
			if e.Kind == journal.KindTool && e.Phase == journal.PhaseResult && e.Attempt == 1 {
				stored++
			}
		}
		if stored != 1 {
			t.Fatalf("%d results of the first attempt, want its failure", stored)
		}
	})
}

// After "not done" the model calls again. A tool that does not take
// "always" asks a person, also when somebody once said "always".
func TestNotDoneThenAPersonIsAsked(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := &unknownRig{world: w, ctx: context.Background()}
		r.s = w.create(&proc{st: w.st}, core.New(wefttest.Script(callRefund("c1"), wefttest.Say("unknown")), cutRefund(&r.ran, core.RequireApproval(), core.AllowAlways()), core.Name("test-agent")))
		r.say("refund it")
		open, err := r.s.ToolApprovals(r.ctx)
		if err != nil || len(open) != 1 {
			t.Fatalf("approvals = %v, %v", open, err)
		}
		if err := w.st.ToolApproval(open[0].ID).ApproveAlways(r.ctx, tom); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, r.s)
		r.s = w.open(core.New(wefttest.Script(callRefund("c2"), wefttest.Say("done")), cutRefund(&r.ran, core.RequireApproval()), core.Name("test-agent")))
		r.lands()
		if err := r.handle().NotDone(r.ctx, "nothing there", lea); err != nil {
			t.Fatal(err)
		}
		r.say("Then try again.")
		if open, err = r.s.ToolApprovals(r.ctx); err != nil || len(open) != 1 || r.ran.n() != 1 {
			t.Fatalf("the refund ran %d times, approvals = %v, %v; want one that waits", r.ran.n(), open, err)
		}
	})
}

// Erase leaves neither the words nor the arguments in the database file,
// for an answer that waits and for one applied.
func TestEraseTakesTheWords(t *testing.T) {
	for _, applied := range []bool{false, true} {
		t.Run(fmt.Sprintf("applied %t", applied), func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "s.db")
			r := newUnknownRig(t, newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return sqliteAt(t, path, opts...) }))
			h := r.handle()
			if err := h.Done(r.ctx, secretWords, lea); err != nil {
				t.Fatal(err)
			}
			if applied {
				wakeOK(t, r.s)
			}
			raw := func() string {
				var out []byte
				for _, f := range []string{path, path + "-wal"} {
					b, err := os.ReadFile(f)
					if err != nil && !os.IsNotExist(err) {
						t.Fatal(err)
					}
					out = append(out, b...)
				}
				return string(out)
			}
			if b := raw(); !strings.Contains(b, secretWords) || !strings.Contains(b, secretOrder) {
				t.Fatal("the test finds nothing before the erase")
			}
			if err := r.s.Erase(r.ctx, "op"); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
				t.Fatal(err)
			}
			if b := raw(); strings.Contains(b, secretWords) || strings.Contains(b, secretOrder) {
				t.Fatal("the database file still holds the words or the arguments")
			}
			_, listErr := r.s.UnknownCalls(r.ctx)
			_, infoErr := h.Info(r.ctx)
			for _, err := range []error{listErr, infoErr, h.Done(r.ctx, "x", lea)} {
				if !errors.Is(err, thread.ErrErased) {
					t.Errorf("after the erase: %v", err)
				}
			}
		})
	}
}

// No error and no log line holds the words or the arguments.
func TestAnswersAreNotLogged(t *testing.T) {
	var logs bytes.Buffer
	log := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
	w := memWorld(t)
	r := &unknownRig{world: w, ctx: context.Background()}
	r.s = w.create(&proc{st: w.st}, core.New(wefttest.Script(callRefund("c1"), wefttest.Say("unknown")), cutRefund(&r.ran), core.Logger(log), core.Name("test-agent")))
	r.say("refund it")
	h := r.handle()
	errs := []error{h.NotDone(r.ctx, secretWords, lea), h.Done(r.ctx, strings.Repeat(secretWords, 1000), lea)}
	if err := h.Done(r.ctx, secretWords, lea); err != nil {
		t.Fatal(err)
	}
	errs = append(errs, h.Done(r.ctx, secretWords, tom), h.NotDone(r.ctx, secretWords, lea))
	wakeOK(t, r.s)
	errs = append(errs, h.Done(r.ctx, secretWords, tom))
	for _, err := range errs {
		if err == nil {
			t.Error("an answer was taken")
		} else if strings.Contains(err.Error(), secretWords) || strings.Contains(err.Error(), secretOrder) {
			t.Errorf("the error holds the words: %v", err)
		}
	}
	if s := logs.String(); strings.Contains(s, secretWords) || strings.Contains(s, secretOrder) {
		t.Errorf("the log holds the words:\n%s", s)
	}
}

// A subagent's calls are in its parent's list with the subagent's session,
// also once the subagent has finished, and are closed the same way.
func TestUnknownCallsOfASubagent(t *testing.T) {
	var ran runs
	child := mustDefineAs(t, "researcher", core.New(wefttest.Script(callRefund("c1"), wefttest.Say("I could not confirm it.")), cutRefund(&ran), core.Name("researcher")))
	r := newSubagentRig(t, newMemJournal(), newFakeClock(), core.New(wefttest.Script(researchCall("pay"), wefttest.Say("done"))), child, nil, nil)
	r.send(t, "pay")
	calls, err := r.s.UnknownCalls(r.ctx)
	if err != nil || len(calls) != 1 {
		t.Fatalf("UnknownCalls = %+v, %v; want the subagent's", calls, err)
	}
	c := calls[0]
	if c.Session.ID != r.children(t)[0] || c.Parent != r.s.Key() || c.State != thread.UnknownCallOpen {
		t.Fatalf("call = %+v", c)
	}
	if err := r.st.UnknownCall(c.ID).Done(r.ctx, "I saw it", lea); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, r.worker)
	if calls, err = r.s.UnknownCalls(r.ctx); err != nil || len(calls) != 1 || calls[0].State != thread.UnknownCallClosed {
		t.Fatalf("UnknownCalls = %+v, %v", calls, err)
	}
	if err := r.st.Session(c.Session).Delete(r.ctx); err != nil {
		t.Fatal(err)
	}
	if calls, err = r.s.UnknownCalls(r.ctx); err != nil || len(calls) != 0 {
		t.Fatalf("UnknownCalls once the subagent is gone = %+v, %v", calls, err)
	}
}

// One subagent of three is gone, before the list is read or while it is: the
// others are listed.
func TestUnknownCallsWithASubagentGone(t *testing.T) {
	for _, during := range []bool{false, true} {
		t.Run(fmt.Sprintf("during %t", during), func(t *testing.T) {
			var ran runs
			say := wefttest.Say("I could not confirm it.")
			child := mustDefineAs(t, "researcher", core.New(wefttest.Script(callRefund("c1"), say, callRefund("c1"), say, callRefund("c1"), say), cutRefund(&ran), core.Name("researcher")))
			js := &goneAtInbox{Store: newMemJournal()}
			r := newSubagentRig(t, js, newFakeClock(), core.New(wefttest.Script(researchCall("a"), wefttest.Say("1"), researchCall("b"), wefttest.Say("2"), researchCall("c"), wefttest.Say("3"))), child, nil, nil)
			for _, msg := range []string{"a", "b", "c"} {
				r.send(t, msg)
			}
			list := func() []string {
				t.Helper()
				calls, err := r.s.UnknownCalls(r.ctx)
				if err != nil {
					t.Fatal(err)
				}
				var out []string
				for _, c := range calls {
					out = append(out, c.Session.ID)
				}
				return out
			}
			all := list()
			if len(all) != 3 {
				t.Fatalf("calls in %q, want three subagents", all)
			}
			if during {
				js.gone(all[1])
			} else if err := r.st.Session(thread.SessionKey{ID: all[1]}).Delete(r.ctx); err != nil {
				t.Fatal(err)
			}
			if got := list(); !equalStrings(got, []string{all[0], all[2]}) {
				t.Fatalf("calls in %q, want %q and %q", got, all[0], all[2])
			}
		})
	}
}

// goneAtInbox deletes the session it is told right before its inbox is
// read.
type goneAtInbox struct {
	journal.Store
	mu sync.Mutex
	id string
}

func (g *goneAtInbox) gone(id string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.id = id
}

func (g *goneAtInbox) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	g.mu.Lock()
	gone := g.id != "" && g.id == k.ID
	g.mu.Unlock()
	if gone {
		if err := g.Delete(ctx, k); err != nil {
			return nil, err
		}
	}
	return g.Store.Inbox(ctx, k, limit)
}

// A fork's copy names the original, takes Done, never NotDone; the two
// have their own answers.
func TestUnknownCallInAFork(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		r.lands()
		origin := r.call()
		es := mustEntries(t, r.s)
		f := &unknownRig{world: w, ctx: r.ctx, s: mustForkManual(t, r.ctx, r.s, es[len(es)-1].ID)}
		c := f.call()
		if !c.Copied || c.CopiedFrom != origin.ID || c.ID == origin.ID || c.Session != f.s.Key() || !c.NotDoneFrom.IsZero() {
			t.Fatalf("the copy = %+v, want one of %s", c, origin.ID)
		}
		if err := f.handle().NotDone(r.ctx, "nothing there", lea); !errors.Is(err, thread.ErrCopied) {
			t.Fatalf("NotDone of a copy = %v", err)
		}
		if err := f.handle().Done(r.ctx, "I saw it", lea); err != nil {
			t.Fatal(err)
		}
		wakeOK(t, f.s)
		f.want(thread.UnknownCallClosed, thread.UnknownCallDone, lea, "I saw it")
		r.want(thread.UnknownCallOpen, "", "", "")
	})
}

// A fork of a fork names the session the call ran in, not the fork between,
// also once that session is gone.
func TestUnknownCallInAForkOfAFork(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		r := newUnknownRig(t, w)
		r.lands()
		origin, s := r.call().ID, r.s
		for range 2 {
			es := mustEntries(t, s)
			s = mustForkManual(t, r.ctx, s, es[len(es)-1].ID)
		}
		f := &unknownRig{world: w, ctx: r.ctx, s: s}
		if got := f.call().CopiedFrom; got != origin {
			t.Fatalf("CopiedFrom = %s, want %s", got, origin)
		}
		if err := r.s.Delete(r.ctx); err != nil {
			t.Fatal(err)
		}
		if got := f.call().CopiedFrom; got != origin {
			t.Fatalf("CopiedFrom once the original is gone = %s, want %s", got, origin)
		}
		if err := f.handle().NotDone(r.ctx, "x", lea); !errors.Is(err, thread.ErrCopied) {
			t.Fatalf("NotDone = %v", err)
		}
	})
}

// A signed session takes both answers unsigned (RequireSignedDecisions).
func TestUnknownCallOfASignedSession(t *testing.T) {
	w := memWorld(t)
	w.st = over(t, thread.JournalOf(w.st), append(w.settings(), thread.ApproverKeys(mustRing(t, thread.ApproverKey{ID: "alice", Secret: []byte("alice-secret-0123456789")})))...)
	r := &unknownRig{world: w, ctx: context.Background()}
	r.s = w.create(&proc{st: w.st}, core.New(wefttest.Script(callRefund("c1"), wefttest.Say("unknown")), cutRefund(&r.ran), core.Name("test-agent")), thread.RequireSignedDecisions())
	r.say("refund it")
	r.lands()
	if err := r.handle().NotDone(r.ctx, "nothing there", lea); err != nil {
		t.Fatal(err)
	}
	wakeOK(t, r.s)
	r.want(thread.UnknownCallClosed, thread.UnknownCallNotDone, lea, "nothing there")
}

// An imported call is not marked as a copy, so NotDone is taken there while
// the original may still run (docs/limits.md L2).
func TestUnknownCallOfAnImport(t *testing.T) {
	r := newUnknownRig(t, memWorld(t))
	r.lands()
	var file bytes.Buffer
	if err := r.s.Export(r.ctx, &file); err != nil {
		t.Fatal(err)
	}
	st := over(t, newMemJournal(), thread.WithClock(r.clock), thread.LeaseTTL(recTTL), thread.ExternalWorkers())
	k, err := st.Import(r.ctx, &file)
	if err != nil {
		t.Fatal(err)
	}
	cs, err := st.Session(k).UnknownCalls(r.ctx)
	if err != nil || len(cs) != 1 || cs[0].Copied || cs[0].CopiedFrom != "" || cs[0].NotDoneFrom.IsZero() {
		t.Fatalf("the imported call = %+v, %v", cs, err)
	}
	if err := st.UnknownCall(cs[0].ID).NotDone(r.ctx, "nothing there", lea); err != nil {
		t.Fatal(err)
	}
}

// What the handle refuses before it stores anything.
func TestUnknownCallRefusals(t *testing.T) {
	r := newUnknownRig(t, memWorld(t), wefttest.ToolCalls(wefttest.Call{Name: "gone", ID: "c2", Args: `{}`}), wefttest.Say("no such tool"))
	c := r.call()
	h := r.st.UnknownCall(c.ID)
	r.say("go on")
	step := ""
	for _, e := range records(t, r.s) {
		if e.Kind == journal.KindTool && strings.HasSuffix(e.Step, ".c2") {
			step = e.Step
		}
	}
	if step == "" {
		t.Fatal("no second call")
	}
	id := func(session, step string, attempt uint32) string {
		return engine.UnknownRef{Session: thread.SessionKey{ID: session}, Step: step, Attempt: attempt}.ID()
	}
	key := r.s.Key().ID
	for _, k := range []struct {
		name string
		err  error
		want error
	}{
		{"no words", h.Done(r.ctx, " \n", lea), thread.ErrBadInput},
		{"too many words", h.Done(r.ctx, strings.Repeat("x", 4097), lea), thread.ErrBadInput},
		{"weft's own actor", h.Done(r.ctx, "x", thread.Actor("weft:session")), thread.ErrBadInput},
		{"no id", r.st.UnknownCall("x").Done(r.ctx, "x", lea), thread.ErrBadInput},
		{"an approval's id", r.st.UnknownCall("a1."+c.ID[3:]).Done(r.ctx, "x", lea), thread.ErrBadInput},
		{"a cut id", r.st.UnknownCall(c.ID[:len(c.ID)-4]).Done(r.ctx, "x", lea), thread.ErrBadInput},
		{"attempt 0", r.st.UnknownCall(id(key, step, 0)).Done(r.ctx, "x", lea), thread.ErrBadInput},
		{"another session", r.st.UnknownCall(id("nowhere", step, 1)).Done(r.ctx, "x", lea), thread.ErrNotFound},
		{"no such call", r.st.UnknownCall(id(key, "mabcdefghijklmnopqrstuvwxyz.c9", 1)).Done(r.ctx, "x", lea), thread.ErrNotFound},
		{"a call that is known", r.st.UnknownCall(id(key, step, 1)).Done(r.ctx, "x", lea), thread.ErrNotUnknown},
	} {
		if !errors.Is(k.err, k.want) || !strings.HasPrefix(k.err.Error(), "thread: done of unknown call ") || strings.Count(k.err.Error(), "thread:") != 1 {
			t.Errorf("%s: %v, want %v", k.name, k.err, k.want)
		}
	}
	if len(r.clicks()) != 0 {
		t.Error("a refused answer was stored")
	}
	if err := h.Done(r.ctx, strings.Repeat("x", 4096), lea); err != nil {
		t.Errorf("4,096 bytes = %v", err)
	}
}
