package sqlitestore

import (
	"context"
	"database/sql"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// A Checkpoint that first waits for the Store's connection still ends at its ctx's deadline.
func TestCheckpointDeadlineCountsTheConnection(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	a := open(t, path, time.Now)
	seedErasure(t, a)
	reader, err := sql.Open("sqlite", "file:"+path+"?"+dsnParams)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = reader.Close() }()
	tx, _ := reader.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	var n int
	if err := tx.QueryRowContext(ctx, `SELECT count(*) FROM records`).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Offer(ctx, journal.SessionKey{Namespace: "ns", ID: "s_other"}, journal.InboxMsg{Kind: "message", DedupeKey: "late", From: "api", Payload: hello}); err != nil {
		t.Fatal(err)
	}
	held, err := a.db.Conn(ctx) // another call of the Store, for 900 ms
	if err != nil {
		t.Fatal(err)
	}
	time.AfterFunc(900*time.Millisecond, func() { _ = held.Close() })
	c, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	start := time.Now()
	err = a.Checkpoint(c)
	if took := time.Since(start); took > 1300*time.Millisecond {
		t.Errorf("a Checkpoint with 1s to go took %v (%v)", took.Round(time.Millisecond), err)
	}
	_ = tx.Rollback()
	// Close in between two tries.
}

func TestCheckpointAfterClose(t *testing.T) {
	a := open(t, filepath.Join(t.TempDir(), "j.db"), time.Now)
	_ = a.Close()
	t.Log(a.Checkpoint(ctx))
}
