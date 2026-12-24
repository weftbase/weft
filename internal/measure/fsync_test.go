package measure

import (
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	_ "modernc.org/sqlite"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

const (
	fsyncWarm = 20
	fsyncRuns = 500
)

// batch3 is a typical 3-record batch: the two intents of turn i and
// their started mark (records 4..6 of turnRecords), with fresh ids.
func batch3(i int) []journal.Record {
	return turnRecords(i)[3:6]
}

// TestCommitLatency is M-fsync: one Append of a 3-record batch, timed.
//
//   - store/FULL: sqlitestore as built (WAL, synchronous=FULL, immediate tx).
//   - mimic/FULL and mimic/NORMAL: a plain database/sql + modernc.org/sqlite
//     connection with the store's connection settings except synchronous,
//     running the store's Append statements on a copy of its records and
//     sessions tables (session row read, per-record repeat probe, canonical
//     envelope, insert, unconsumed-inbox count, session row update) in one
//     BEGIN IMMEDIATE transaction. mimic/FULL checks the mimic against the
//     store; mimic/NORMAL is the measurement the store cannot make.
func TestCommitLatency(t *testing.T) {
	requireLive(t)
	t.Run("store/FULL", storeLatency)
	t.Run("mimic/FULL", func(t *testing.T) { mimicLatency(t, "FULL") })
	t.Run("mimic/NORMAL", func(t *testing.T) { mimicLatency(t, "NORMAL") })
}

func storeLatency(t *testing.T) {
	path := filepath.Join(dir(t), "j.db")
	s, err := sqlitestore.Open(path, time.Now)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s.Close() }()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", Namespace: "ns", KeyRef: "key1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	l, err := s.Claim(ctx, k, "w", time.Hour, journal.ReaderRange{Lo: 1, Hi: engine.LoopProto})
	if err != nil {
		t.Fatal(err)
	}
	var ds []time.Duration
	head := uint64(0)
	for i := 0; i < fsyncWarm+fsyncRuns; i++ {
		b := journal.Batch{Records: batch3(i)}
		t1 := time.Now()
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, b); err != nil {
			t.Fatal(err)
		}
		d := time.Since(t1)
		head += 3
		if i >= fsyncWarm {
			ds = append(ds, d)
		}
	}
	t.Logf("store/FULL one Append of 3 records: %s", stats(ds))
}

const mimicDDL = `
CREATE TABLE IF NOT EXISTS sessions (
	ns TEXT NOT NULL, id TEXT NOT NULL, gen TEXT NOT NULL, header BLOB NOT NULL, status TEXT NOT NULL,
	min_reader INTEGER NOT NULL DEFAULT 0, epoch INTEGER NOT NULL DEFAULT 0, holder TEXT NOT NULL DEFAULT '',
	lease_until INTEGER NOT NULL DEFAULT 0, wake_at INTEGER, head_seq INTEGER NOT NULL DEFAULT 0,
	head_hash TEXT NOT NULL, inbox_seq INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (ns, id));
CREATE TABLE IF NOT EXISTS records (
	ns TEXT NOT NULL, id TEXT NOT NULL, seq INTEGER NOT NULL, rid TEXT NOT NULL, cmt TEXT NOT NULL,
	head BLOB, env BLOB NOT NULL, p_state TEXT NOT NULL, p_codec TEXT NOT NULL, p_key_ref TEXT NOT NULL,
	p_size INTEGER NOT NULL, p_inline BLOB, p_blob TEXT NOT NULL,
	PRIMARY KEY (ns, id, seq), UNIQUE (ns, id, rid));
CREATE TABLE IF NOT EXISTS inbox (
	ns TEXT NOT NULL, id TEXT NOT NULL, iseq INTEGER NOT NULL, dedupe TEXT NOT NULL, kind TEXT NOT NULL,
	from_id TEXT NOT NULL, target TEXT NOT NULL, attempt INTEGER NOT NULL, head BLOB, payload BLOB,
	at INTEGER NOT NULL, consumed_by INTEGER, PRIMARY KEY (ns, id, iseq), UNIQUE (ns, id, dedupe));
`

func mimicLatency(t *testing.T, sync string) {
	path := filepath.Join(dir(t), "m.db")
	esc := strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23").Replace(path)
	db, err := sql.Open("sqlite", "file:"+esc+"?_txlock=immediate&_pragma=busy_timeout(30000)&_pragma=synchronous("+sync+")")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)
	var mode, syncNow string
	if err := db.QueryRow(`PRAGMA journal_mode=WAL`).Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if err := db.QueryRow(`PRAGMA synchronous`).Scan(&syncNow); err != nil {
		t.Fatal(err)
	}
	t.Logf("journal_mode=%s synchronous=%s (2=FULL, 1=NORMAL)", mode, syncNow)
	if _, err := db.Exec(mimicDDL); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`INSERT INTO sessions (ns, id, gen, header, status, head_hash, epoch, holder, lease_until)
		VALUES ('ns', 's1', 'g', '{}', 'open', ?, 1, 'w', ?)`, tagged("h1", "header"), time.Now().Add(time.Hour).UnixMilli()); err != nil {
		t.Fatal(err)
	}
	var ds []time.Duration
	head := uint64(0)
	for i := 0; i < fsyncWarm+fsyncRuns; i++ {
		recs := batch3(i)
		t1 := time.Now()
		if err := mimicAppend(db, head, recs); err != nil {
			t.Fatal(err)
		}
		d := time.Since(t1)
		head += 3
		if i >= fsyncWarm {
			ds = append(ds, d)
		}
	}
	t.Logf("mimic/%s one Append-shaped transaction of 3 records: %s", sync, stats(ds))
}

func mimicAppend(db *sql.DB, head uint64, recs []journal.Record) error {
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	var epoch, headSeq uint64
	var headHash string
	if err := tx.QueryRowContext(ctx, `SELECT epoch, head_seq, head_hash FROM sessions WHERE ns = 'ns' AND id = 's1'`).
		Scan(&epoch, &headSeq, &headHash); err != nil {
		return err
	}
	if headSeq != head {
		return fmt.Errorf("head %d, want %d", headSeq, head)
	}
	for _, r := range recs {
		var seq uint64
		err := tx.QueryRowContext(ctx, `SELECT seq FROM records WHERE ns = 'ns' AND id = 's1' AND rid = ?`, r.ID).Scan(&seq)
		if err != sql.ErrNoRows {
			return fmt.Errorf("repeat probe: %v", err)
		}
	}
	at := journal.CanonicalTime(time.Now())
	seq := headSeq
	for _, r := range recs {
		seq++
		r.Seq, r.Epoch, r.At, r.Prev = seq, epoch, at, headHash
		env, err := journal.CanonicalEnvelope(r)
		if err != nil {
			return err
		}
		p := r.Payload
		if _, err := tx.ExecContext(ctx, `INSERT INTO records
			(ns, id, seq, rid, cmt, head, env, p_state, p_codec, p_key_ref, p_size, p_inline, p_blob)
			VALUES ('ns', 's1', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`,
			seq, r.ID, r.Commit, []byte(r.Head), env, p.State, p.Codec, p.KeyRef, p.Size, p.Inline, p.Blob); err != nil {
			return err
		}
		sum := sha256.Sum256(env)
		headHash = "h1:" + hex.EncodeToString(sum[:])
	}
	var left int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM inbox WHERE ns = 'ns' AND id = 's1' AND consumed_by IS NULL`).Scan(&left); err != nil {
		return err
	}
	if _, err := tx.ExecContext(ctx, `UPDATE sessions SET head_seq = ?, head_hash = ?, wake_at = NULL WHERE ns = 'ns' AND id = 's1'`, seq, headHash); err != nil {
		return err
	}
	return tx.Commit()
}
