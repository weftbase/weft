package sqlitestore_test

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// Open creates or opens a journal file: the sessions survive a close
// and a reopen. A file of another layout is refused with ErrLayout and
// left unchanged.
func ExampleOpen() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "weft-sqlitestore")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "journal.db")

	s, err := sqlitestore.Open(path, time.Now)
	if err != nil {
		fmt.Println(err)
		return
	}
	if _, err := s.Create(ctx, journal.Header{Format: journal.Format, Namespace: "support", ID: "ticket-42",
		KeyRef: "salt-42", IDScheme: journal.IDSchemeI1}); err != nil {
		fmt.Println(err)
		return
	}
	_ = s.Close()

	s, err = sqlitestore.Open(path, time.Now)
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = s.Close() }()
	got, _ := s.List(ctx, journal.ListQuery{Namespace: "support"})
	fmt.Println(got[0].Key.ID, got[0].Format)

	other := filepath.Join(dir, "app.db") // another program's database
	db, err := sql.Open("sqlite", other)
	if err != nil {
		fmt.Println(err)
		return
	}
	_, _ = db.Exec(`CREATE TABLE users (id INTEGER PRIMARY KEY)`)
	_ = db.Close()
	_, err = sqlitestore.Open(other, time.Now)
	fmt.Println("other layout:", errors.Is(err, sqlitestore.ErrLayout))
	// Output:
	// ticket-42 8
	// other layout: true
}
