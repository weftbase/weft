package sqlitestore

import (
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

func timeouts(t *testing.T, s *Store) (out []int) {
	t.Helper()
	var cs []*sql.Conn
	for range 1 { // the Store has one connection
		c, err := s.db.Conn(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		cs = append(cs, c)
		var n int
		if err := c.QueryRowContext(context.Background(), "PRAGMA busy_timeout").Scan(&n); err != nil {
			t.Fatal(err)
		}
		out = append(out, n)
	}
	for _, c := range cs {
		_ = c.Close()
	}
	return out
}

func TestCheckpointPaths(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	a := open(t, path, time.Now)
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
	// slow is room for a slow disk, far under the busy timeout (30 s) a
	// Checkpoint that ignored its bound would wait.
	const slow = 2 * time.Second
	run := func(name string, wait time.Duration, mk func() (context.Context, context.CancelFunc)) {
		c, cancel := mk()
		defer cancel()
		start := time.Now()
		err := a.Checkpoint(c)
		took := time.Since(start)
		t.Logf("%s: %v in %v; timeouts %v", name, err, took.Round(time.Millisecond), timeouts(t, a))
		if !errors.Is(err, ErrErasureIncomplete) || took > wait+slow {
			t.Errorf("%s: %v after %v", name, err, took)
		}
		for _, n := range timeouts(t, a) {
			if n != int(busyTimeout.Milliseconds()) {
				t.Errorf("%s: a pooled connection waits %d ms", name, n)
			}
		}
	}
	run("canceled before", 0, func() (context.Context, context.CancelFunc) {
		c, cancel := context.WithCancel(ctx)
		cancel()
		return c, cancel
	})
	run("deadline passed", 0, func() (context.Context, context.CancelFunc) {
		return context.WithDeadline(ctx, time.Now().Add(-time.Second))
	})
	run("deadline 200ms", 200*time.Millisecond, func() (context.Context, context.CancelFunc) {
		return context.WithTimeout(ctx, 200*time.Millisecond)
	})
	a.eraseWait = 0
	run("zero wait", 0, func() (context.Context, context.CancelFunc) { return context.WithCancel(ctx) })
	a.eraseWait = time.Second
	run("canceled in the wait", time.Second, func() (context.Context, context.CancelFunc) {
		return context.WithCancel(ctx)
	})
	a.eraseWait = 3 * time.Second
	run("canceled while busy", 3*time.Second, func() (context.Context, context.CancelFunc) {
		c, cancel := context.WithCancel(ctx)
		time.AfterFunc(100*time.Millisecond, cancel)
		return c, cancel
	})
	if err := tx.Rollback(); err != nil {
		t.Fatal(err)
	}
	if err := a.Checkpoint(ctx); err != nil {
		t.Error(err)
	}
}

// While Checkpoint waits for ANOTHER connection's checkpoint, the Store's other calls go on.
func TestCheckpointWaitKeepsTheStoreFree(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	a, b := open(t, path, time.Now), open(t, path, time.Now)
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
	k := journal.SessionKey{Namespace: "ns", ID: "s_other"}
	if _, err := a.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "late", From: "api", Payload: hello}); err != nil {
		t.Fatal(err)
	}
	b.eraseWait = 3 * time.Second
	bdone := make(chan error, 1)
	go func() { bdone <- b.Checkpoint(ctx) }()
	time.Sleep(200 * time.Millisecond)
	a.eraseWait = 2 * time.Second
	adone := make(chan error, 1)
	start := time.Now()
	go func() {
		adone <- a.Checkpoint(ctx)
		t.Log("a's checkpoint ended after", time.Since(start).Round(time.Millisecond))
	}()
	time.Sleep(50 * time.Millisecond)
	start = time.Now()
	if _, err := a.Stat(ctx, k); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d > 200*time.Millisecond {
		t.Errorf("a Stat waited %v behind the checkpoint's retries", d.Round(time.Millisecond))
	}
	<-adone
	<-bdone
	_ = tx.Rollback()
}
