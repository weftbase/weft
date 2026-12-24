package thread_test

import (
	"bytes"
	"context"
	"errors"
	"iter"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// lastErr is the error an iterator ends with, nil when it ends without one.
func lastErr[T any](seq iter.Seq2[T, error]) error {
	for _, err := range seq {
		if err != nil {
			return err
		}
	}
	return nil
}

// tooNew is a session, with one answered turn, whose min_reader a newer
// build raised above this one's: its turn's id comes back too.
func tooNew(t *testing.T, st *thread.Storage) (*thread.Session, string, string) {
	t.Helper()
	ctx := context.Background()
	s := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("ok")), core.Name("test-agent")))
	turn, err := s.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := wait(t, turn); err != nil {
		t.Fatal(err)
	}
	idle(t, ctx, s)
	var entry string
	for e, err := range s.Entries(ctx) {
		if err != nil {
			t.Fatal(err)
		}
		entry = e.ID
	}
	appendRaw(t, st, s.Key().ID, engine.ReaderProto+1, journal.Record{Kind: "future_note"})
	return s, turn.ID(), entry
}

// Every read of a session whose min_reader is above this build's reader
// refuses it with ErrSessionTooNew (in the ErrNotServable class): a
// reader below it may misread the records. Export, Erase and Delete
// still work: they copy or remove the stored bytes without reading
// them as records.
func TestReadsRefuseASessionTooNew(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		ctx := context.Background()
		s, tid, entry := tooNew(t, st)
		turn := s.Turn(tid)
		// A follow that did not refuse would wait for news: bound it.
		bounded, cancel := context.WithTimeout(ctx, 5*time.Second)
		defer cancel()
		reads := []struct {
			name string
			call func() error
		}{
			{"Messages", func() error { _, err := s.Messages(ctx); return err }},
			{"Info", func() error { _, err := s.Info(ctx); return err }},
			{"Status", func() error { _, err := s.Status(ctx); return err }},
			{"Usage", func() error { _, err := s.Usage(ctx); return err }},
			{"Customs", func() error { _, err := s.Customs(ctx); return err }},
			{"Grants", func() error { _, err := s.Grants(ctx); return err }},
			{"Queue", func() error { _, err := s.Queue(ctx); return err }},
			{"ToolApprovals", func() error { _, err := s.ToolApprovals(ctx); return err }},
			{"UnknownCalls", func() error { _, err := s.UnknownCalls(ctx); return err }},
			{"Path", func() error { _, err := s.Path(ctx, entry); return err }},
			{"Entries", func() error { return lastErr(s.Entries(ctx)) }},
			{"Children", func() error { return lastErr(s.Children(ctx)) }},
			{"ApprovalAudit", func() error { return lastErr(s.ApprovalAudit(ctx)) }},
			{"Watch", func() error { return lastErr(s.Watch(bounded)) }},
			{"Turn.State", func() error { _, err := turn.State(ctx); return err }},
			{"Turn.Wait", func() error { _, err := turn.Wait(bounded); return err }},
			{"Turn.Events", func() error { return lastErr(turn.Events(bounded)) }},
			{"Worker.PreviewCompaction", func() error { _, err := previewCompaction(ctx, s); return err }},
		}
		for _, r := range reads {
			if err := r.call(); !errors.Is(err, thread.ErrSessionTooNew) || !errors.Is(err, thread.ErrNotServable) {
				t.Errorf("%s of a session too new = %v, want ErrSessionTooNew (not servable)", r.name, err)
			}
		}
		var b bytes.Buffer
		if err := s.Export(ctx, &b); err != nil {
			t.Errorf("Export of a session too new = %v, want it copied", err)
		}
		if err := s.Erase(ctx, "op"); err != nil && !errors.Is(err, thread.ErrKeyNotDestroyed) {
			t.Errorf("Erase of a session too new = %v", err)
		}
		if err := s.Delete(ctx); err != nil {
			t.Errorf("Delete of a session too new = %v", err)
		}
	})
}

// The refusal costs nothing more: one Stat, and no record is read.
func TestTooNewReadCostsOneStat(t *testing.T) {
	ctx := context.Background()
	c := &counting{Store: thread.JournalOf(thread.Memory())}
	st := over(t, c)
	s, _, _ := tooNew(t, st)
	c.reset(s.Key().ID)
	if _, err := over(t, c).Session(s.Key()).Messages(ctx); !errors.Is(err, thread.ErrSessionTooNew) {
		t.Fatalf("Messages = %v", err)
	}
	if stats, reads := c.counts(); stats != 1 || len(reads) != 0 {
		t.Errorf("a refused read cost %d Stats and %d Reads, want 1 and 0", stats, len(reads))
	}
}
