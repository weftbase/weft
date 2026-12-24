package sqlitestore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math/rand"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// erasureMarker is the personal data the erasure tests write and then
// look for, byte for byte, in every file the database keeps.
const erasureMarker = "SSN-123-45-6789-ALICE-PRIVATE"

// markerCount counts the marker in the database file and its -wal.
func markerCount(t *testing.T, path string) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, f := range []string{path, path + "-wal"} {
		b, err := os.ReadFile(f)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		out[filepath.Base(f)] = bytes.Count(b, []byte(erasureMarker))
	}
	return out
}

func noMarker(t *testing.T, when string, counts map[string]int) {
	t.Helper()
	for f, n := range counts {
		if n != 0 {
			t.Errorf("%s: %s still holds the erased session's text %d times", when, f, n)
		}
	}
}

// seedErasure creates s_pii with twenty marker records and two marker
// inbox rows (one consumed, one not) beside s_other, which keeps pages
// of the file in use.
func seedErasure(t *testing.T, s *Store) journal.SessionKey {
	t.Helper()
	k, _ := create(t, s, "s_pii")
	other, _ := create(t, s, "s_other")
	body := []byte(`{"text":"` + erasureMarker + ` order details"}`)
	for _, key := range []string{"m1", "m2"} {
		if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: key, From: "api",
			Head: json.RawMessage(`{"input":"` + erasureMarker + `"}`), Payload: body}); err != nil {
			t.Fatal(err)
		}
	}
	l, err := s.Claim(ctx, k, "w1", ttl, all)
	if err != nil {
		t.Fatal(err)
	}
	for i := range 20 {
		b := journal.Batch{Records: []journal.Record{rec(t, fmt.Sprintf("r%02d", i), body)}}
		if i == 0 {
			b.Consume = []uint64{1}
		}
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: uint64(i)}, b); err != nil {
			t.Fatal(err)
		}
	}
	lo, err := s.Claim(ctx, other, "w1", ttl, all)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Append(ctx, other, journal.AppendCond{Token: lo.Token}, journal.Batch{Records: []journal.Record{rec(t, "keep", hello)}}); err != nil {
		t.Fatal(err)
	}
	return k
}

// rec builds a writer-side tool result over payload.
func rec(t *testing.T, id string, payload []byte) journal.Record {
	t.Helper()
	cm, err := journal.Commit(salt, payload)
	if err != nil {
		t.Fatal(err)
	}
	return journal.Record{ID: id, Kind: journal.KindTool, V: 1, Step: "m1.c1", Phase: journal.PhaseResult, Commit: cm,
		Head:    json.RawMessage(`{"status":"ok"}`),
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}}
}

func erasureRecord() journal.Record {
	return journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical,
		Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
}

// An Erase or a Delete that returned nil leaves none of the session's
// payload bytes in the write-ahead log, nor in the database file where
// SQLite moved no rows (TestVacuumClearsWhatErasureLeaves has the rest),
// not while the Store stays open and not after Close: the overwritten
// and deleted cells are zeroed (secure_delete) and the log, whose older
// frames held every version of those pages, is checkpointed and
// truncated. The other session is untouched.
func TestEraseRemovesSessionBytes(t *testing.T) {
	for _, op := range []string{"Erase", "Delete"} {
		t.Run(op, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "j.db")
			s := open(t, path, func() time.Time { return t0 })
			k := seedErasure(t, s)
			if before := markerCount(t, path); before["j.db"]+before["j.db-wal"] == 0 {
				t.Fatalf("the marker never reached disk (%v): the test proves nothing", before)
			}
			var err error
			if op == "Erase" {
				_, _, err = s.Erase(ctx, k, erasureRecord())
			} else {
				err = s.Delete(ctx, k)
			}
			if err != nil {
				t.Fatal(err)
			}
			noMarker(t, "open, after "+op, markerCount(t, path))
			if rs, err := s.Read(ctx, journal.SessionKey{Namespace: "ns", ID: "s_other"}, 0, 0); err != nil || len(rs) != 1 ||
				!bytes.Equal(rs[0].Payload.Inline, hello) {
				t.Fatalf("s_other: %+v, %v", rs, err)
			}
			if err := s.Close(); err != nil {
				t.Fatal(err)
			}
			noMarker(t, "after Close", markerCount(t, path))
		})
	}
}

// A reader that keeps the write-ahead log in use (another connection's
// open read transaction) blocks the truncating checkpoint. Erase then
// does not report success: the session is erased, but the old bytes are
// still in the log, so it returns ErrErasureIncomplete. Checkpoint under
// the reader says the same, and so does another Erase of the erased
// session; once the reader is gone, either finishes the erasure.
func TestEraseReportsErasureBlockedByReader(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	s := open(t, path, func() time.Time { return t0 })
	k := seedErasure(t, s)
	s.eraseWait = 0 // give up on a blocked checkpoint at once

	reader, err := sql.Open("sqlite", "file:"+path+"?"+dsnParams)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	tx, err := reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM records`).Scan(&n); err != nil {
		t.Fatal(err)
	}

	_, _, err = s.Erase(ctx, k, erasureRecord())
	if !errors.Is(err, ErrErasureIncomplete) {
		t.Fatalf("Erase under a reader: %v, want ErrErasureIncomplete", err)
	}
	if st, err := s.Stat(ctx, k); err != nil || st.Status != journal.StatusErased {
		t.Fatalf("Stat after the incomplete erasure: %+v %v, want StatusErased", st, err)
	}
	if err := s.Checkpoint(ctx); !errors.Is(err, ErrErasureIncomplete) {
		t.Fatalf("Checkpoint under the reader: %v, want ErrErasureIncomplete", err)
	}
	if _, _, err := s.Erase(ctx, k, erasureRecord()); !errors.Is(err, ErrErasureIncomplete) {
		t.Fatalf("Erase again under the reader: %v, want ErrErasureIncomplete", err)
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Erase(ctx, k, erasureRecord()); !errors.Is(err, journal.ErrErased) {
		t.Fatalf("Erase again after the reader left: %v, want ErrErased", err)
	}
	noMarker(t, "open, after the second Erase", markerCount(t, path))
	if err := s.Checkpoint(ctx); err != nil {
		t.Fatalf("Checkpoint after the reader left: %v", err)
	}
}

// A checkpoint blocked by a reader waits no longer than ctx's deadline,
// though the busy timeout is longer: Erase returns at the deadline,
// the session erased, with ErrErasureIncomplete.
func TestErasureWaitEndsAtTheDeadline(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	s := open(t, path, func() time.Time { return t0 })
	k := seedErasure(t, s)

	reader, err := sql.Open("sqlite", "file:"+path+"?"+dsnParams)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	tx, err := reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM records`).Scan(&n); err != nil {
		t.Fatal(err)
	}

	dctx, cancel := context.WithTimeout(ctx, 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, _, err = s.Erase(dctx, k, erasureRecord())
	if took := time.Since(start); took >= busyTimeout/2 {
		t.Errorf("Erase under a reader took %v past a 200ms deadline", took)
	}
	if !errors.Is(err, ErrErasureIncomplete) {
		t.Fatalf("Erase under a reader past its deadline: %v, want ErrErasureIncomplete", err)
	}
	if st, err := s.Stat(ctx, k); err != nil || st.Status != journal.StatusErased {
		t.Fatalf("Stat after the incomplete erasure: %+v %v, want StatusErased", st, err)
	}
}

// A checkpoint waits for one another connection is running, as for a
// reader: SQLite says busy at once for the first and waits by itself only
// for the second.
func TestCheckpointWaitsForAnotherCheckpoint(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	now := func() time.Time { return t0 }
	a, b := open(t, path, now), open(t, path, now)
	seedErasure(t, a)

	reader, err := sql.Open("sqlite", "file:"+path+"?"+dsnParams)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	tx, err := reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM records`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Offer(ctx, journal.SessionKey{Namespace: "ns", ID: "s_other"}, journal.InboxMsg{Kind: "message", DedupeKey: "late", From: "api", Payload: hello}); err != nil {
		t.Fatal(err)
	}

	// Both ask while the reader is there: one holds the checkpoint lock and
	// waits for the reader, the other finds that lock taken.
	done := make(chan error, 2)
	for _, s := range []*Store{a, b} {
		go func() { done <- s.Checkpoint(ctx) }()
	}
	select {
	case err := <-done:
		t.Errorf("a checkpoint ended while the reader was there: %v", err)
		done <- err
	case <-time.After(300 * time.Millisecond):
	}
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := <-done; err != nil {
			t.Errorf("Checkpoint: %v", err)
		}
	}
}

// SQLite can leave copies of removed rows in unused space of the database
// file. The step the docs give an operator (VACUUM, then a truncating
// checkpoint, from a client of their own) clears them, for every removal
// made before it, and the sessions that stay are whole.
func TestVacuumClearsWhatErasureLeaves(t *testing.T) {
	const sessions = 60
	key := func(i int) journal.SessionKey { return journal.SessionKey{ID: fmt.Sprintf("s%d", i)} }
	mark := func(i int) []byte { return fmt.Appendf(nil, "SECRET-%04d-", i) }
	left := 0 // removed sessions with bytes in a file before the VACUUM
	for seed := range int64(3) {
		rnd := rand.New(rand.NewSource(seed + 1))
		path := filepath.Join(t.TempDir(), "s.db")
		s := open(t, path, time.Now)
		for i := range sessions {
			if _, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: key(i).ID, KeyRef: "k", IDScheme: journal.IDSchemeI1}); err != nil {
				t.Fatal(err)
			}
		}
		rows := map[int]int{}
		for r := range 900 {
			i := rnd.Intn(sessions)
			body := fmt.Appendf(nil, `"%s"`, bytes.Repeat(mark(i), 1+rnd.Intn(90)))
			if _, err := s.Offer(ctx, key(i), journal.InboxMsg{Kind: "custom", DedupeKey: fmt.Sprint(r), From: "u", Payload: body}); err != nil {
				t.Fatal(err)
			}
			rows[i]++
		}
		order := rnd.Perm(sessions)
		removed, kept := order[:sessions/2], order[sessions/2:]
		for c, i := range removed {
			var err error
			if c%2 == 0 {
				err = s.Delete(ctx, key(i))
			} else {
				_, _, err = s.Erase(ctx, key(i), erasureRecord())
			}
			if err != nil {
				t.Fatal(err)
			}
		}
		found := func(name string) (n int) {
			b, err := os.ReadFile(name)
			if err != nil && !errors.Is(err, fs.ErrNotExist) {
				t.Fatal(err)
			}
			for _, i := range removed {
				if bytes.Contains(b, mark(i)) {
					n++
				}
			}
			return n
		}
		if n := found(path + "-wal"); n != 0 {
			t.Errorf("seed %d: the write-ahead log holds bytes of %d removed sessions", seed, n)
		}
		left += found(path)

		operator, err := sql.Open("sqlite", "file:"+path)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := operator.ExecContext(ctx, "VACUUM; PRAGMA wal_checkpoint(TRUNCATE);"); err != nil {
			t.Fatal(err)
		}
		for _, name := range []string{path, path + "-wal"} {
			if n := found(name); n != 0 {
				t.Errorf("seed %d: after the VACUUM %s holds bytes of %d removed sessions", seed, filepath.Base(name), n)
			}
		}
		if err := operator.Close(); err != nil {
			t.Fatal(err)
		}
		for _, i := range kept {
			in, err := s.Inbox(ctx, key(i), 0)
			if err != nil || len(in) != rows[i] {
				t.Fatalf("seed %d: %s has %d rows, %v, want %d", seed, key(i).ID, len(in), err, rows[i])
			}
		}
	}
	if left == 0 {
		t.Error("no removal left a byte in the file: the test proves nothing, and the docs may promise more")
	}
}
