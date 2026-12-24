package thread_test

import (
	"context"
	"errors"
	"iter"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// Behaviours the onboarding docs state that no test pinned.

// ctxProbe is a tool whose handler blocks until released, then answers
// "released" if its context is still live and fails with the context's
// error otherwise: a cancel that reached the handler's context shows as
// an error result.
func ctxProbe(name string) (*core.ToolDef, *release) {
	r := &release{ch: make(chan struct{}), entered: make(chan struct{}, 16)}
	return core.Tool(name, "blocks until released", func(ctx context.Context, in struct{}) (string, error) {
		r.entered <- struct{}{}
		<-r.ch
		if err := ctx.Err(); err != nil {
			return "", err
		}
		return "released", nil
	}, core.Idempotent(), core.NoApproval()), r
}

// A cancel never cancels a running handler's context (the durable
// cancel): the handler finishes, its real result is recorded,
// then the turn ends canceled. The wake waits on its running handlers
// and reads the inbox only before its next plan, so a cancel row that
// lands while a handler runs is judged once the handler returned. Pinned
// for the three ways a running turn is canceled: Turn.Cancel, a
// BusyInterrupt send, and the Turn.Cancel of a queued turn (which drops
// only that turn).
func TestCancelNeverEndsARunningHandlersContext(t *testing.T) {
	cases := map[string]func(t *testing.T, ctx context.Context, s *thread.Session, running *thread.Turn) *thread.Turn{
		"turn cancel": func(t *testing.T, ctx context.Context, s *thread.Session, running *thread.Turn) *thread.Turn {
			if err := running.Cancel(ctx); err != nil {
				t.Fatal(err)
			}
			return nil
		},
		"interrupt": func(t *testing.T, ctx context.Context, s *thread.Session, _ *thread.Turn) *thread.Turn {
			next, err := s.Send(ctx, core.User("instead"), thread.BusyInterrupt)
			if err != nil {
				t.Fatal(err)
			}
			eventually(t, func() bool { return inboxRows(t, s) > 0 })
			return next
		},
		"cancel queued": func(t *testing.T, ctx context.Context, s *thread.Session, _ *thread.Turn) *thread.Turn {
			queued, err := s.Send(ctx, core.User("later"))
			if err != nil {
				t.Fatal(err)
			}
			if err := queued.Cancel(ctx); err != nil {
				t.Fatal(err)
			}
			return queued
		},
	}
	for name, run := range cases {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			probe, r := ctxProbe("probe")
			s := mustCreate(t, ctx, thread.Memory(), core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "probe"}), wefttest.Say("first done"), wefttest.Say("second done")), probe, core.Name("test-agent")))
			first, err := s.Send(ctx, core.User("go"))
			if err != nil {
				t.Fatal(err)
			}
			<-r.entered
			other := run(t, ctx, s, first)
			r.open()
			res, err := wait(t, first)
			if got := toolResults(s); !equalStrings(got, []string{"released"}) {
				t.Fatalf("tool results = %v, want the handler's own answer (its context was live)", got)
			}
			switch name {
			case "cancel queued":
				if err != nil || res.Text() != "first done" {
					t.Fatalf("running turn = %v, %v; a queued turn's cancel drops only it", res, err)
				}
				if _, err := wait(t, other); !errors.Is(err, thread.ErrDropped) {
					t.Fatalf("queued turn = %v, want ErrDropped", err)
				}
			default:
				if !errors.Is(err, thread.ErrCanceled) || stateNow(first) != thread.TurnCanceled {
					t.Fatalf("canceled turn = %v, %v", err, stateNow(first))
				}
				if other != nil {
					if _, err := wait(t, other); err != nil {
						t.Fatalf("interrupting turn: %v", err)
					}
				}
			}
		})
	}
}

// panicModel panics in every Stream call.
type panicModel struct{}

func (panicModel) Info() core.ModelInfo { return core.InfoOf(wefttest.Script()) }

func (panicModel) Stream(context.Context, core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	panic("model blew up")
}

// A model that panics is contained by core (ErrRunPanicked) and is a
// model failure like any other: the turn ends model_error (TurnFailed,
// the panic's text in its cause), the wake releases the lease with no
// error, and the next Send runs.
func TestModelPanicEndsTheTurnModelError(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
	s := w.create(w.proc(), core.New(panicModel{}, core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	_, err = wait(t, turn)
	if err == nil || stateNow(turn) != thread.TurnFailed || !strings.Contains(err.Error(), "model blew up") {
		t.Fatalf("Wait = %v, outcome %v; want TurnFailed naming the panic", err, stateNow(turn))
	}
	if r := turnEndReasons(t, s); len(r) != 1 || r[0] != "model_error" {
		t.Fatalf("turn ends = %v, want [model_error]", r)
	}
	if st, err := thread.JournalOf(thread.StorageOf(s)).Stat(ctx, thread.SessionKey{ID: s.Key().ID}); err != nil || st.Holder != "" {
		t.Fatalf("Stat = %+v, %v; want the lease released", st, err)
	}
}

// A tool handler that panics is contained by core: a Safe tool's call is
// an `error` result naming the panic; a call that is not Idempotent
// (the default) is `unknown`, since its handler had started. The
// turn goes on to the model's answer, and the wake releases its lease.
func TestHandlerPanicIsContained(t *testing.T) {
	for _, c := range []struct {
		name   string
		replay core.ToolOption // nil: no class
		status string
	}{
		{"safe", core.Idempotent(), journal.ToolError},
		{"never", nil, journal.ToolUnknown},
	} {
		t.Run(c.name, func(t *testing.T) {
			ctx := context.Background()
			w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
			bad := core.Tool("bad", "panics", func(context.Context, struct{}) (string, error) { panic("handler blew up") }, core.NoApproval()).With(c.replay)
			s := w.create(w.proc(), core.New(wefttest.Script(
				wefttest.ToolCalls(wefttest.Call{Name: "bad", ID: "c1"}), wefttest.Say("recovered")), bad, core.Name("test-agent")))
			turn, err := s.Send(ctx, core.User("go"))
			if err != nil {
				t.Fatal(err)
			}
			wakeOK(t, s)
			if res, err := wait(t, turn); err != nil || res.Text() != "recovered" {
				t.Fatalf("Wait = %v, %v", res, err)
			}
			rs := results(t, s)["c1"]
			if len(rs) != 1 || rs[0].Status != c.status {
				t.Fatalf("results = %+v, want one %s", rs, c.status)
			}
			if c.status == journal.ToolError && !strings.Contains(rs[0].Payload, `tool \"bad\" panicked`) {
				t.Errorf("payload %s, want the panic named", rs[0].Payload)
			}
			if st, err := thread.JournalOf(thread.StorageOf(s)).Stat(ctx, thread.SessionKey{ID: s.Key().ID}); err != nil || st.Holder != "" {
				t.Fatalf("Stat = %+v, %v; want the lease released", st, err)
			}
		})
	}
}

// panicOnce is a storage whose first append of a tool result panics (a
// storage driver bug in the wake's own goroutine); every other call goes
// through.
type panicOnce struct {
	journal.Store
	mu    sync.Mutex
	fired bool
}

func (p *panicOnce) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	p.mu.Lock()
	fire := !p.fired && hasRecord(b, journal.KindTool, journal.PhaseResult)
	p.fired = p.fired || fire
	p.mu.Unlock()
	if fire {
		panic("a storage driver bug")
	}
	return p.Store.Append(ctx, k, c, b)
}

// A wake that panics in its own goroutine is contained (Wake returns
// the wake-panicked error) but neither releases its lease nor ends the turn: the
// lease lapses on the store's clock, the turn's handle stays open, and a
// wake before the lapse writes nothing. The first wake after it recovers
// the turn from the records (the Safe call runs again) and settles the
// handle with the model's answer.
func TestPanickedWakeLeavesTheLeaseToLapse(t *testing.T) {
	ctx := context.Background()
	w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
	st := &panicOnce{Store: thread.JournalOf(w.st)}
	runs := 0
	lookup := core.Tool("lookup", "", func(context.Context, struct{}) (string, error) {
		runs++
		return "found", nil
	}, core.Idempotent(), core.NoApproval())
	agent := core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "lookup", ID: "c1"}), wefttest.Say("answered")), lookup, core.Name("test-agent"))
	s := mustCreateManual(t, ctx, over(t, st, w.settings()...), agent)
	turn, err := s.Send(ctx, core.User("go"))
	if err != nil {
		t.Fatal(err)
	}
	if err := wakeOnce(ctx, s); !errors.Is(err, thread.WakePanicked) || !strings.Contains(err.Error(), "a storage driver bug") {
		t.Fatalf("Wake = %v, want the wake-panicked error naming the panic", err)
	}
	key := thread.SessionKey{ID: s.Key().ID}
	stat, err := st.Stat(ctx, key)
	if err != nil || stat.Holder == "" {
		t.Fatalf("Stat = %+v, %v; want the lease still held (not released)", stat, err)
	}
	if st := stateNow(turn); st.Final() {
		t.Fatalf("the turn ended after a panicked wake: %v", st)
	}
	head := stat.HeadSeq
	wakeOK(t, s) // the lease is held: nothing is written
	if again, _ := st.Stat(ctx, key); again.HeadSeq != head || again.Holder != stat.Holder {
		t.Fatalf("a wake before the lapse wrote: %+v -> %+v", stat, again)
	}
	w.lapse()
	wakeOK(t, s)
	if res, err := wait(t, turn); err != nil || res.Text() != "answered" {
		t.Fatalf("after the lapse = %v, %v", res, err)
	}
	if runs != 2 {
		t.Errorf("lookup ran %d times, want 2 (its result was never recorded; Safe runs again)", runs)
	}
}

// holdOffer is a storage that, once armed, holds the next message offer
// until released: a Send stopped between its Reject check and its offer.
type holdOffer struct {
	journal.Store
	mu      sync.Mutex
	armed   bool
	entered chan struct{}
	release chan struct{}
}

func (h *holdOffer) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	h.mu.Lock()
	hold := h.armed && m.Kind == "message"
	if hold {
		h.armed = false
	}
	h.mu.Unlock()
	if hold {
		h.entered <- struct{}{}
		<-h.release
	}
	return h.Store.Offer(ctx, k, m)
}

// Two Sends under Reject that race on an idle session both pass the
// check (each reads no open turn and no waiting row) and both offer. The
// wake starts the turn of the row with the lower seq; the other row,
// whose policy rides in its head, reaches a busy session and is consumed
// as evidence (an inbox note, reason busy): it starts no turn, and its
// handle settles with ErrBusy. Neither Send itself fails.
func TestRacedRejectSettlesTheLoserBusy(t *testing.T) {
	ctx := context.Background()
	st := &holdOffer{Store: thread.JournalOf(thread.Memory()), armed: true, entered: make(chan struct{}, 1), release: make(chan struct{})}
	s := mustCreateManual(t, ctx, over(t, st), core.New(wefttest.Script(wefttest.Say("won"), wefttest.Say("never")), core.Name("test-agent")))
	type sent struct {
		turn *thread.Turn
		err  error
	}
	late := make(chan sent, 1)
	go func() {
		tu, err := s.Send(ctx, core.User("first checked"), thread.BusyReject)
		late <- sent{tu, err}
	}()
	<-st.entered // past its Reject check, its row not yet offered
	early, err := s.Send(ctx, core.User("first offered"), thread.BusyReject)
	if err != nil {
		t.Fatalf("the second Send = %v, want it offered (the first's row is not there yet)", err)
	}
	close(st.release)
	l := <-late
	if l.err != nil {
		t.Fatalf("the held Send = %v, want it offered (it passed its check)", l.err)
	}
	if q := queueOf(t, s); len(q) != 2 {
		t.Fatalf("Queue = %+v, want both rows accepted", q)
	}
	wakeOK(t, s)
	if res, err := wait(t, early); err != nil || res.Text() != "won" {
		t.Fatalf("the lower row's turn = %v, %v", res, err)
	}
	if _, err := wait(t, l.turn); !errors.Is(err, thread.ErrBusy) || stateNow(l.turn) != thread.TurnFailed {
		t.Fatalf("the raced row's turn = %v, %v; want ErrBusy", err, stateNow(l.turn))
	}
	if got := contextTexts(s); !equalStrings(got, []string{"first offered", "won"}) {
		t.Errorf("Context = %v, want the raced message left out", got)
	}
	notes := 0
	for _, e := range records(t, s) {
		if e.Kind == journal.KindInbox && e.Phase == journal.PhaseNote && strings.Contains(string(e.Head), `"reason":"busy"`) {
			notes++
		}
	}
	if notes != 1 {
		t.Errorf("busy notes = %d, want 1", notes)
	}
}

// overCap is the text of a turn whose model answered over the inline
// payload cap: the size the answer would take, the cap and its name.
var overCap = regexp.MustCompile(`^the model answered (\d+) bytes, over the 2097152-byte inline_bytes cap; the answer was not recorded$`)

// A model answer over the inline payload cap (journal.MaxInlineBytes,
// 2 MiB) is not recorded: the turn ends model_error with exactly
// overCap's text as its cause, and the model is not asked again.
func TestModelAnswerOverTheInlineCap(t *testing.T) {
	ctx := context.Background()
	big := strings.Repeat("x", journal.MaxInlineBytes)
	s := mustCreateManual(t, ctx, thread.Memory(), core.New(wefttest.Script(wefttest.Say(big), wefttest.Say("small")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("say a lot"))
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, s)
	_, err = wait(t, turn)
	var re *core.RunError
	if !errors.As(err, &re) || stateNow(turn) != thread.TurnFailed {
		t.Fatalf("Wait = %v, outcome %v", err, stateNow(turn))
	}
	m := overCap.FindStringSubmatch(re.Err.Error())
	if m == nil {
		t.Fatalf("cause = %q, want %v", re.Err.Error(), overCap)
	}
	if n, _ := strconv.Atoi(m[1]); n <= journal.MaxInlineBytes {
		t.Errorf("reported size %d is not over the cap", n)
	}
	if r := turnEndReasons(t, s); len(r) != 1 || r[0] != "model_error" {
		t.Errorf("turn ends = %v", r)
	}
	for _, e := range mustEntries(t, s) {
		if e.Kind == journal.KindModel && e.Phase == journal.PhaseResult {
			t.Errorf("a model result was recorded: %+v", e)
		}
	}
}

// Send to a session whose segment is full is refused at
// once with ErrCap (the segment_records cap) and offers nothing, so no
// wake loops on a row it cannot consume: the next wake has nothing to do
// and releases.
func TestSendToAFullSessionIsRefused(t *testing.T) {
	eachWorld(t, func(t *testing.T, w *world) {
		ctx := context.Background()
		s := w.create(w.proc(), core.New(wefttest.Script(wefttest.Say("hi")), core.Name("test-agent")))
		k := thread.SessionKey{ID: s.Key().ID}
		st := thread.StorageOf(s)
		l, err := thread.JournalOf(st).Claim(ctx, k, "filler", time.Minute, journal.ReaderRange{Lo: 0, Hi: 100})
		if err != nil {
			t.Fatal(err)
		}
		recs := make([]journal.Record, journal.MaxSegmentRecords-int(l.HeadSeq))
		for i := range recs {
			cm, err := journal.Commit([]byte("filler-salt"), nil)
			if err != nil {
				t.Fatal(err)
			}
			// A non-critical kind this build does not know: the fold skips it (J8).
			recs[i] = journal.Record{ID: "fill-" + strconv.Itoa(i), Kind: "x.fill", V: 1, Commit: cm}
		}
		if _, _, err := thread.JournalOf(st).Append(ctx, k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{Records: recs}); err != nil {
			t.Fatal(err)
		}
		if err := thread.JournalOf(st).Release(ctx, k, l.Token, time.Time{}); err != nil {
			t.Fatal(err)
		}
		_, err = s.Send(ctx, core.User("hello"))
		var ce *journal.CapError
		if !errors.Is(err, thread.ErrCap) || !errors.As(err, &ce) || ce.Cap != journal.CapSegmentRecords {
			t.Fatalf("Send = %v, want ErrCap for segment_records", err)
		}
		if rows, err := thread.JournalOf(st).Inbox(ctx, k, 0); err != nil || len(rows) != 0 {
			t.Fatalf("inbox = %d rows, %v; want nothing offered", len(rows), err)
		}
		wakeOK(t, s)
		if got, err := thread.JournalOf(st).Stat(ctx, k); err != nil || got.Holder != "" || got.HeadSeq != journal.MaxSegmentRecords {
			t.Fatalf("Stat = %+v, %v; want the lease released and the segment full", got, err)
		}
	})
}

// syncBuffer is a bytes.Buffer safe for a logger's goroutines.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}

// A Turn.Cancel of a turn not yet started offers a row that needs room
// like any row but a cancel of the open turn (limits L7). With the
// message's room taken and one record left, the cancel is refused:
// Cancel returns the refusal naming the cap and offers nothing.
func TestCancelRefusedReturnsItsError(t *testing.T) {
	ctx := context.Background()
	var logs syncBuffer
	w := newWorld(t, func(t *testing.T, opts ...thread.StorageOption) *thread.Storage { return thread.Memory(opts...) })
	s := w.create(w.proc(), core.New(wefttest.Script(wefttest.Say("hi")), core.Logger(slog.New(slog.NewTextHandler(&logs, nil))), core.Name("test-agent")))
	k := thread.SessionKey{ID: s.Key().ID}
	st := thread.StorageOf(s)
	l, err := thread.JournalOf(st).Claim(ctx, k, "filler", time.Minute, journal.ReaderRange{Lo: 0, Hi: 100})
	if err != nil {
		t.Fatal(err)
	}
	room := journal.OfferRoom(journal.OfferMessage) + journal.CancelRoom // one record left once the message is taken
	recs := make([]journal.Record, journal.MaxSegmentRecords-int(l.HeadSeq)-int(room))
	for i := range recs {
		cm, err := journal.Commit([]byte("filler-salt"), nil)
		if err != nil {
			t.Fatal(err)
		}
		recs[i] = journal.Record{ID: "fill-" + strconv.Itoa(i), Kind: "x.fill", V: 1, Commit: cm}
	}
	if _, _, err := thread.JournalOf(st).Append(ctx, k, journal.AppendCond{Token: l.Token, After: l.HeadSeq}, journal.Batch{Records: recs}); err != nil {
		t.Fatal(err)
	}
	if err := thread.JournalOf(st).Release(ctx, k, l.Token, time.Time{}); err != nil {
		t.Fatal(err)
	}
	turn, err := s.Send(ctx, core.User("hello"))
	if err != nil {
		t.Fatal(err)
	}
	if err := turn.Cancel(ctx); err == nil || !strings.Contains(err.Error(), "segment_records") {
		t.Fatalf("Cancel = %v, want the refusal naming the cap", err)
	}
	if rows, err := thread.JournalOf(st).Inbox(ctx, k, 0); err != nil || len(rows) != 1 {
		t.Fatalf("inbox %d rows, %v; want the message alone", len(rows), err)
	}
}
