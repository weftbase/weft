package thread_test

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// damaged is a session on a SQLite file with one turn done and a message
// waiting, opened again after damage changed the file.
func damaged(t *testing.T, damage func(*sql.DB) error) (*thread.Storage, *thread.Worker, *thread.Session) {
	t.Helper()
	file := filepath.Join(t.TempDir(), "s.db")
	open := func() (*thread.Storage, *thread.Worker, *thread.Definition) {
		st, err := thread.SQLite(file, thread.InsecureDerivedKeys())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		d, err := thread.Define("bot", core.New(wefttest.Script(wefttest.Say("hi"))))
		if err != nil {
			t.Fatal(err)
		}
		w, err := thread.NewWorker(st, d)
		if err != nil {
			t.Fatal(err)
		}
		return st, w, d
	}
	st, w, d := open()
	s := st.Session(thread.SessionKey{ID: "s"})
	if _, err := s.Start(t.Context(), d); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(t.Context(), core.User("hello")); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Wake(t.Context(), s.Key()); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Send(t.Context(), core.User("and more")); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(damage(db), db.Close()); err != nil {
		t.Fatal(err)
	}
	st, w, _ = open()
	return st, w, st.Session(s.Key())
}

// A session whose row is older than its records (a restore put one table
// back) is damaged for every verb that reads its records: an export up to
// the old row would import as a whole session, and lose the rest.
func TestSessionRowOlderThanItsRecords(t *testing.T) {
	_, w, s := damaged(t, func(db *sql.DB) error {
		var env []byte
		if err := db.QueryRow(`SELECT env FROM records WHERE seq = 1`).Scan(&env); err != nil {
			return err
		}
		_, err := db.Exec(`UPDATE sessions SET head_seq = 1, head_hash = ?`, journal.ChainHash(env))
		return err
	})
	var file bytes.Buffer
	_, messages := s.Messages(t.Context())
	_, fork := s.Fork(t.Context(), "r1")
	_, wake := w.Wake(t.Context(), s.Key())
	for verb, err := range map[string]error{"export": s.Export(t.Context(), &file), "messages": messages, "fork": fork, "wake": wake} {
		t.Logf("%s: %v", verb, err)
		if !errors.Is(err, thread.ErrDamaged) {
			t.Errorf("%s: %v, want ErrDamaged", verb, err)
		}
	}
	if file.Len() != 0 {
		t.Errorf("the refused export wrote %d bytes", file.Len())
	}
}

// loseFirst deletes the session's first record.
func loseFirst(db *sql.DB) error {
	_, err := db.Exec(`DELETE FROM records WHERE seq = 1`)
	return err
}

// Every wake of a damaged session gives ErrDamaged, the second at once
// after the first, and Due goes on listing it.
func TestDamagedSessionStaysRefused(t *testing.T) {
	_, w, s := damaged(t, loseFirst)
	for i := range 3 {
		if _, err := w.Wake(t.Context(), s.Key()); !errors.Is(err, thread.ErrDamaged) {
			t.Errorf("wake %d: %v, want ErrDamaged", i+1, err)
		}
		if due, err := w.Due(t.Context()); err != nil || len(due) != 1 {
			t.Errorf("after wake %d Due lists %v (%v), want the session", i+1, due, err)
		}
	}
}

// A running Worker claims a damaged session once, and rests it for a lease
// TTL, whatever its sweeps list and whoever writes to it.
func TestRunRestsADamagedSession(t *testing.T) {
	file := ""
	st, w, s := damaged(t, func(db *sql.DB) error {
		var seq int
		var name string
		return errors.Join(db.QueryRow(`PRAGMA database_list`).Scan(&seq, &name, &file), loseFirst(db))
	})
	db, err := sql.Open("sqlite", file)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	claims := func() (n int) {
		if err := db.QueryRow(`SELECT epoch FROM sessions`).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}
	before := claims()
	ctx, stop := context.WithCancel(t.Context())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	for end := time.Now().Add(30 * time.Second); claims() == before; time.Sleep(5 * time.Millisecond) {
		if time.Now().After(end) {
			t.Fatal("the Worker never woke the session")
		}
	}
	for range 10 {
		if _, err := st.Session(s.Key()).Send(t.Context(), core.User("still there?")); err != nil {
			t.Fatal(err)
		}
		time.Sleep(50 * time.Millisecond)
	}
	if n := claims() - before; n != 1 {
		t.Errorf("%d claims, want 1", n)
	}
	stop()
	if err := <-done; err != nil {
		t.Error(err)
	}
}
