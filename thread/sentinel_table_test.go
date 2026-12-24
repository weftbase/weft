package thread_test

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// appendRaw appends recs to session id under a lease of its own, as a
// writer of another build would, and releases it.
func appendRaw(t *testing.T, st *thread.Storage, id string, minReader journal.Proto, recs ...journal.Record) {
	t.Helper()
	ctx := context.Background()
	k := journal.SessionKey{ID: id}
	l, err := thread.JournalOf(st).Claim(ctx, k, "other-build", time.Minute, journal.ReaderRange{Lo: engine.LoopProto, Hi: engine.LoopProto})
	if err != nil {
		t.Fatal(err)
	}
	stat, err := thread.JournalOf(st).Stat(ctx, k)
	if err != nil {
		t.Fatal(err)
	}
	for i := range recs {
		if recs[i].ID, err = journal.NewRecordID(rand.Reader); err != nil {
			t.Fatal(err)
		}
	}
	if _, _, err := thread.JournalOf(st).Append(ctx, k, journal.AppendCond{Token: l.Token, After: stat.HeadSeq}, journal.Batch{Records: recs, MinReader: minReader}); err != nil {
		t.Fatal(err)
	}
	if err := thread.JournalOf(st).Release(ctx, k, l.Token, time.Time{}); err != nil {
		t.Fatal(err)
	}
}

// corruptReadStore is a store whose records cannot be read back.
type corruptReadStore struct{ journal.Store }

func (corruptReadStore) Read(context.Context, journal.SessionKey, uint64, int) ([]journal.StoredRecord, error) {
	return nil, fmt.Errorf("%w: record 1: checksum mismatch", journal.ErrCorrupt)
}

// The public refusals no other test reaches, each through a real
// thread path over a hand-crafted store state or a store wrapper: the
// error matches the thread sentinel and its origin, and reads as one
// "thread:" chain.
func TestSentinelRefusals(t *testing.T) {
	ctx := context.Background()
	agent := func() *core.Agent { return core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent")) }
	fresh := func(t *testing.T, st *thread.Storage) *thread.Session {
		t.Helper()
		return mustCreateManual(t, ctx, st, agent())
	}
	rows := []struct {
		name     string
		sentinel error
		origin   error
		provoke  func(t *testing.T) error
	}{
		{"ErrWakeBudgetTooSmall/Worker wake whose budget the model timeout does not fit", thread.ErrWakeBudgetTooSmall, engine.ErrPushConfig, func(t *testing.T) error {
			st := thread.Memory()
			s := fresh(t, st)
			_, err := mustWorker(t, st, mustDefine(t, agent(), thread.ModelTimeout(2*time.Second))).Wake(ctx, thread.SessionKey{ID: s.Key().ID}, thread.WakeBudget(time.Second))
			return err
		}},
		{"ErrDamaged/a read of a turn end with no start", thread.ErrDamaged, engine.ErrDamaged, func(t *testing.T) error {
			st := thread.Memory()
			s := fresh(t, st)
			appendRaw(t, st, s.Key().ID, 0, journal.Record{Kind: journal.KindTurn, Phase: journal.PhaseEnd, Head: []byte(`{}`)})
			_, err := s.Messages(ctx)
			return err
		}},
		{"ErrSessionTooNew/a read of a critical record of a later kind", thread.ErrSessionTooNew, engine.ErrUnsupported, func(t *testing.T) error {
			st := thread.Memory()
			s := fresh(t, st)
			appendRaw(t, st, s.Key().ID, 0, journal.Record{Kind: "future", Flags: journal.FlagCritical})
			_, err := s.Messages(ctx)
			return err
		}},
		{"ErrSessionTooNew/Wake of a session a newer reader wrote", thread.ErrSessionTooNew, journal.ErrSessionTooNew, func(t *testing.T) error {
			st := thread.Memory()
			s := fresh(t, st)
			appendRaw(t, st, s.Key().ID, engine.ReaderProto+1, journal.Record{Kind: "future_note"})
			return wakeOnce(ctx, s)
		}},
		{"ErrConflict/Send whose key holds another message", thread.ErrConflict, journal.ErrConflict, func(t *testing.T) error {
			s := fresh(t, thread.Memory())
			if _, err := s.Send(ctx, core.User("first"), thread.IdempotencyKey("r1")); err != nil {
				t.Fatal(err)
			}
			_, err := s.Send(ctx, core.User("second"), thread.IdempotencyKey("r1"))
			return err
		}},
		{"ErrDamaged/a read of records the store cannot read back", thread.ErrDamaged, journal.ErrCorrupt, func(t *testing.T) error {
			st := thread.Memory()
			s := fresh(t, st)
			_, err := over(t, corruptReadStore{thread.JournalOf(st)}).Session(s.Key()).Messages(ctx)
			return err
		}},
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			err := r.provoke(t)
			t.Log(err)
			if !errors.Is(err, r.sentinel) || !errors.Is(err, r.origin) {
				t.Fatalf("err = %v, want errors.Is(err, %v) and its origin", err, r.sentinel)
			}
			if msg := err.Error(); !strings.HasPrefix(msg, "thread: ") || strings.Contains(msg, "engine") {
				t.Errorf("err reads %q, want one \"thread:\" chain", msg)
			}
		})
	}
}
