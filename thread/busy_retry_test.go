package thread_test

import (
	"bytes"
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// A key has one outcome, forever, in every process: a message
// the BusyReject policy refused stays refused. A retry under its id
// reports the refusal (ErrBusy) and starts nothing: no inbox row, no
// wake, no record, also after an export and import, which carry no
// inbox; and a row that reaches the inbox anyway (a racing process, an
// older build) is dropped by the wake, never started.

// refusedUnderID runs, over js, a BusyReject Send of "loser" under
// key "r2" that passed its idle check while another Send landed
// first: the wake refuses it into a note. It returns the session and the
// refused handle.
func refusedUnderID(t *testing.T, ctx context.Context, js journal.Store) (*thread.Session, *thread.Turn) {
	t.Helper()
	hs := &offerHook{Store: js}
	a := mustCreateManual(t, ctx, over(t, hs), core.New(wefttest.Script(wefttest.Say("winner")), core.Name("test-agent")))
	other := reopenManual(t, ctx, over(t, hs), a)
	var winner *thread.Turn
	hs.mu.Lock()
	hs.hook = func() {
		var err error
		if winner, err = other.Send(ctx, core.User("winner")); err != nil {
			t.Error(err)
		}
	}
	hs.mu.Unlock()
	refused, err := a.Send(ctx, core.User("loser"), thread.IdempotencyKey("r2"), thread.BusyReject)
	if err != nil {
		t.Fatal(err)
	}
	wakeOK(t, a)
	if res, err := wait(t, winner); err != nil || res.Text() != "winner" {
		t.Fatalf("the winner = %v, %v", res, err)
	}
	if _, err := refused.Wait(ctx); !errors.Is(err, thread.ErrBusy) {
		t.Fatalf("Wait of the refused send = %v, want ErrBusy", err)
	}
	return a, refused
}

// exported is s's export.
func exported(t *testing.T, ctx context.Context, s *thread.Session) []byte {
	t.Helper()
	var buf bytes.Buffer
	if err := s.Export(ctx, &buf); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

// envelopes is s's stored records as bytes.
func envelopes(t *testing.T, s *thread.Session) [][]byte {
	t.Helper()
	var out [][]byte
	for _, r := range records(t, s) {
		out = append(out, r.Envelope)
	}
	return out
}

// inboxSeq is the session's inbox sequence: it rises with every row
// offered.
func inboxSeq(t *testing.T, ctx context.Context, s *thread.Session) uint64 {
	t.Helper()
	st, err := thread.JournalOf(thread.StorageOf(s)).Stat(ctx, s.Key())
	if err != nil {
		t.Fatal(err)
	}
	return st.InboxSeq
}

// due reports s among the keys its process's Worker lists due.
func due(t *testing.T, ctx context.Context, s *thread.Session) bool {
	t.Helper()
	w, err := workerOf(s)
	if err != nil {
		t.Fatal(err)
	}
	keys, err := w.Due(ctx)
	if err != nil {
		t.Fatal(err)
	}
	return slices.Contains(keys, s.Key())
}

// retryRefused retries the refused Send on s and checks it reports the
// refusal and starts nothing: the same turn id, no row, not due, a wake
// starts no turn, the records unchanged, the model never asked.
func retryRefused(t *testing.T, ctx context.Context, s *thread.Session, refused *thread.Turn, m *wefttest.Model) {
	t.Helper()
	before, seq := envelopes(t, s), inboxSeq(t, ctx, s)
	again, err := s.Send(ctx, core.User("loser"), thread.IdempotencyKey("r2"), thread.BusyReject)
	if err != nil {
		t.Fatalf("the retry = %v, want the refused turn's handle", err)
	}
	if again.ID() != refused.ID() {
		t.Fatalf("the retry names turn %s, want %s", again.ID(), refused.ID())
	}
	if got := inboxSeq(t, ctx, s); got != seq {
		t.Errorf("the retry offered a row: inbox seq %d, was %d", got, seq)
	}
	if due(t, ctx, s) {
		t.Error("the retry made the session due")
	}
	if _, err := again.Wait(ctx); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("Wait of the retry before the wake = %v, want ErrBusy", err)
	}
	wakeOK(t, s)
	if _, err := again.Wait(ctx); !errors.Is(err, thread.ErrBusy) {
		t.Errorf("Wait of the retry after the wake = %v, want ErrBusy", err)
	}
	if !slices.EqualFunc(before, envelopes(t, s), bytes.Equal) {
		t.Error("the retry changed the records")
	}
	if n := len(m.Requests()); n != 0 {
		t.Errorf("the model was asked %d times, want 0", n)
	}
}

// (a) BusyReject refused m2 under r2; export; import into another store,
// and into the same store after Delete; a retry under r2 reports ErrBusy
// and starts nothing. A new key for the same message runs.
func TestRefusedRetryAfterImportStartsNothing(t *testing.T) {
	ctx := context.Background()
	eachJournal(t, func(t *testing.T, open openJournal) {
		t.Run("another-store", func(t *testing.T) {
			a, refused := refusedUnderID(t, ctx, open(t, time.Now))
			x := exported(t, ctx, a)
			dst := over(t, open(t, time.Now))
			if _, err := dst.Import(ctx, bytes.NewReader(x)); err != nil {
				t.Fatal(err)
			}
			m := wefttest.Script(wefttest.Say("fresh"))
			s := mustOpenManual(t, ctx, dst, a.Key().ID, core.New(m, core.Name("test-agent")))
			retryRefused(t, ctx, s, refused, m)
			fresh := sendOK(t, s, "loser", thread.IdempotencyKey("r3"), thread.BusyReject)
			wakeOK(t, s)
			if got := settledText(t, fresh); got != "fresh" {
				t.Errorf("a new key answered %q, want \"fresh\"", got)
			}
		})
		t.Run("same-store-after-delete", func(t *testing.T) {
			a, refused := refusedUnderID(t, ctx, open(t, time.Now))
			x := exported(t, ctx, a)
			if err := a.Delete(ctx); err != nil {
				t.Fatal(err)
			}
			if _, err := thread.StorageOf(a).Import(ctx, bytes.NewReader(x)); err != nil {
				t.Fatal(err)
			}
			m := wefttest.Script()
			s := mustOpenManual(t, ctx, over(t, thread.JournalOf(thread.StorageOf(a))), a.Key().ID, core.New(m, core.Name("test-agent")))
			retryRefused(t, ctx, s, refused, m)
		})
	})
}

// (c) Without an export the inbox keeps the consumed row: the retry
// reports the refusal and starts nothing too.
func TestRefusedRetryInPlaceStartsNothing(t *testing.T) {
	ctx := context.Background()
	eachJournal(t, func(t *testing.T, open openJournal) {
		a, refused := refusedUnderID(t, ctx, open(t, time.Now))
		m := wefttest.Script()
		s := mustOpenManual(t, ctx, over(t, thread.JournalOf(thread.StorageOf(a))), a.Key().ID, core.New(m, core.Name("test-agent")))
		retryRefused(t, ctx, s, refused, m)
	})
}

// The same key with another message, after the import, is a
// conflict and offers nothing.
func TestRefusedRetryOtherMessageConflicts(t *testing.T) {
	ctx := context.Background()
	eachJournal(t, func(t *testing.T, open openJournal) {
		a, _ := refusedUnderID(t, ctx, open(t, time.Now))
		dst := over(t, open(t, time.Now))
		if _, err := dst.Import(ctx, bytes.NewReader(exported(t, ctx, a))); err != nil {
			t.Fatal(err)
		}
		s := mustOpenManual(t, ctx, dst, a.Key().ID, core.New(wefttest.Script(), core.Name("test-agent")))
		seq := inboxSeq(t, ctx, s)
		if _, err := s.Send(ctx, core.User("other"), thread.IdempotencyKey("r2"), thread.BusyReject); !errors.Is(err, thread.ErrConflict) {
			t.Fatalf("the same id with another message = %v, want ErrConflict", err)
		}
		if got := inboxSeq(t, ctx, s); got != seq {
			t.Errorf("the conflict offered a row: inbox seq %d, was %d", got, seq)
		}
	})
}

// injectMessage offers, below Send, a message row naming turnID under
// busy, as a racing process or an older build would.
func injectMessage(t *testing.T, ctx context.Context, s *thread.Session, turnID, busy, text string) {
	t.Helper()
	head, err := journal.CanonicalHead(map[string]string{"turn_id": turnID, "busy": busy})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := journal.Marshal(core.User(text))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := thread.JournalOf(thread.StorageOf(s)).Offer(ctx, s.Key(), journal.InboxMsg{
		Kind: journal.OfferMessage, DedupeKey: "message:injected-" + turnID, From: "alice", Head: head, Payload: payload,
	}); err != nil {
		t.Fatal(err)
	}
}

// dropsSettled wakes s with a message row for settled turn id in its
// inbox and checks the wake drops it: no turn record, the model never
// asked, only a note without a reason appended, the inbox empty.
func dropsSettled(t *testing.T, ctx context.Context, s *thread.Session, m *wefttest.Model) {
	t.Helper()
	before := len(records(t, s))
	wakeOK(t, s)
	after := records(t, s)
	for _, r := range after[before:] {
		if r.Kind != journal.KindInbox || r.Phase != journal.PhaseNote || bytes.Contains(r.Head, []byte(`"reason"`)) {
			t.Errorf("the wake appended %s/%s %s, want only a note with no reason", r.Kind, r.Phase, r.Head)
		}
	}
	if n := len(after) - before; n != 1 {
		t.Errorf("the wake appended %d records, want 1", n)
	}
	if n := len(m.Requests()); n != 0 {
		t.Errorf("the model was asked %d times, want 0", n)
	}
	if rows, err := thread.JournalOf(thread.StorageOf(s)).Inbox(ctx, s.Key(), 0); err != nil || len(rows) != 0 {
		t.Errorf("the inbox holds %d rows (%v), want none", len(rows), err)
	}
}

// (b) A row for the refused turn that reaches the inbox anyway, after an
// import: the wake drops it, starts no turn, and the handle still reads
// ErrBusy.
func TestRefusedRowInjectedIsDropped(t *testing.T) {
	ctx := context.Background()
	eachJournal(t, func(t *testing.T, open openJournal) {
		a, refused := refusedUnderID(t, ctx, open(t, time.Now))
		dst := over(t, open(t, time.Now))
		if _, err := dst.Import(ctx, bytes.NewReader(exported(t, ctx, a))); err != nil {
			t.Fatal(err)
		}
		m := wefttest.Script(wefttest.Say("ran"))
		s := mustOpenManual(t, ctx, dst, a.Key().ID, core.New(m, core.Name("test-agent")))
		injectMessage(t, ctx, s, refused.ID(), "reject", "loser")
		if _, err := s.Turn(refused.ID()).Wait(ctx); !errors.Is(err, thread.ErrBusy) {
			t.Errorf("Wait before the wake = %v, want ErrBusy", err)
		}
		dropsSettled(t, ctx, s, m)
		if _, err := s.Turn(refused.ID()).Wait(ctx); !errors.Is(err, thread.ErrBusy) {
			t.Errorf("Wait after the wake = %v, want ErrBusy", err)
		}
	})
}

// A message BusySteer steered into another turn is settled too: a row
// for its turn id after an import is dropped, and its handle still reads
// TurnSteered.
func TestSteeredRowInjectedIsDropped(t *testing.T) {
	ctx := context.Background()
	a, sent := steeredSession(t, ctx, memstore.New(time.Now))
	eachJournal(t, func(t *testing.T, open openJournal) {
		dst := over(t, open(t, time.Now))
		if _, err := dst.Import(ctx, bytes.NewReader(exported(t, ctx, a))); err != nil {
			t.Fatal(err)
		}
		m := wefttest.Script(wefttest.Say("ran"))
		s := mustOpenManual(t, ctx, dst, a.Key().ID, core.New(m, core.Name("test-agent")))
		injectMessage(t, ctx, s, sent.ID(), "steer", "also this")
		dropsSettled(t, ctx, s, m)
		if res, err := s.Turn(sent.ID()).Wait(ctx); err != nil || res.State != thread.TurnSteered {
			t.Errorf("Wait after the wake = %v, %v; want steered", res.State, err)
		}
	})
}
