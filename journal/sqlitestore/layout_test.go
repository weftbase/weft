package sqlitestore

import (
	"bytes"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"modernc.org/sqlite"

	"github.com/weftbase/weft/journal"
)

// makeFile builds a database file at path with stmts, through the driver
// alone, and closes it.
func makeFile(t *testing.T, path string, stmts ...string) {
	t.Helper()
	db, err := sql.Open("sqlite", "file:"+path)
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range stmts {
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
}

// TestOpenRefusesOtherLayouts: a file of another layout is refused with
// ErrLayout before any DDL, and left byte-unchanged: a pre-A7 file (its
// version under ddl_version), a schema 3 file (with the status column
// schema 4 dropped), a schema 5 file (no parent column, schema 6's), a
// schema 6 file (no reserve column, schema 7's),
// a file of a later schema version, a weft 0.25 thread/sqlite file (also
// a *journal.FormatError: its sessions are format 7, decision 5), and a
// foreign SQLite file with no meta table. The error carries the package
// prefix once.
func TestOpenRefusesOtherLayouts(t *testing.T) {
	for name, stmts := range map[string][]string{
		"v1": {
			`CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)`,
			`INSERT INTO meta (k, v) VALUES ('ddl_version', '1')`,
			`CREATE TABLE sessions (ns TEXT NOT NULL, id TEXT NOT NULL, gen TEXT NOT NULL, header BLOB NOT NULL,
				status TEXT NOT NULL, min_reader INTEGER NOT NULL, epoch INTEGER NOT NULL, holder TEXT NOT NULL,
				lease_until INTEGER NOT NULL, wake_at INTEGER, head_seq INTEGER NOT NULL, head_hash TEXT NOT NULL,
				PRIMARY KEY (ns, id))`,
		},
		"v3": {
			`CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)`,
			`INSERT INTO meta (k, v) VALUES ('schema_version', '3')`,
			`CREATE TABLE sessions (ns TEXT NOT NULL, id TEXT NOT NULL, nonce TEXT NOT NULL, header BLOB NOT NULL,
				status TEXT NOT NULL, PRIMARY KEY (ns, id))`,
		},
		"v5": {
			`CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)`,
			`INSERT INTO meta (k, v) VALUES ('schema_version', '5')`,
			`CREATE TABLE sessions (ns TEXT NOT NULL, id TEXT NOT NULL, nonce TEXT NOT NULL, header BLOB NOT NULL,
				erased INTEGER NOT NULL DEFAULT 0, PRIMARY KEY (ns, id))`,
		},
		"v6": {
			`CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)`,
			`INSERT INTO meta (k, v) VALUES ('schema_version', '6')`,
			`CREATE TABLE sessions (ns TEXT NOT NULL, id TEXT NOT NULL, nonce TEXT NOT NULL, header BLOB NOT NULL,
				erased INTEGER NOT NULL DEFAULT 0, parent TEXT NOT NULL DEFAULT '', PRIMARY KEY (ns, id))`,
		},
		"future": {
			`CREATE TABLE meta (k TEXT PRIMARY KEY, v TEXT NOT NULL)`,
			`INSERT INTO meta (k, v) VALUES ('schema_version', '99')`,
			`CREATE TABLE sessions (ns TEXT NOT NULL, id TEXT NOT NULL, PRIMARY KEY (ns, id))`,
		},
		"thread025": {
			`CREATE TABLE thread_migrations (version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL)`,
			`CREATE TABLE sessions (id TEXT PRIMARY KEY, header BLOB NOT NULL)`,
		},
		"foreign": {
			`CREATE TABLE entries (session TEXT NOT NULL, seq INTEGER NOT NULL, body BLOB)`,
			`INSERT INTO entries VALUES ('s1', 1, x'00')`,
		},
	} {
		t.Run(name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "j.db")
			makeFile(t, path, stmts...)
			before, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			s, err := Open(path, func() time.Time { return t0 })
			if err == nil {
				_ = s.Close()
				t.Fatal("Open accepted a file of another layout")
			}
			if !errors.Is(err, ErrLayout) {
				t.Fatalf("err = %v, want ErrLayout", err)
			}
			var fe *journal.FormatError
			if errors.As(err, &fe) != (name == "thread025") || !strings.Contains(err.Error(), "weft 0.25") == (name == "thread025") {
				t.Fatalf("err = %v: a FormatError naming weft 0.25 only for the 0.25 thread file", err)
			}
			if fe != nil && fe.Got != 7 {
				t.Fatalf("FormatError.Got = %d, want 7 (a weft 0.25 file's sessions)", fe.Got)
			}
			if n := strings.Count(err.Error(), "sqlitestore:"); n != 1 {
				t.Fatalf("err %q carries the prefix %d times", err, n)
			}
			after, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(before, after) {
				t.Fatal("a refused Open changed the file")
			}
		})
	}
}

// TestOpenRefusesANonDatabase: a file that is no SQLite database at all
// (a text file) is ErrLayout too, the driver's error its cause, with the
// package prefix once, and the file left byte-unchanged.
func TestOpenRefusesANonDatabase(t *testing.T) {
	path := filepath.Join(t.TempDir(), "notes.txt")
	before := []byte("these are notes, not a journal: nothing here is an SQLite database header\n")
	if err := os.WriteFile(path, before, 0o600); err != nil {
		t.Fatal(err)
	}
	s, err := Open(path, func() time.Time { return t0 })
	if err == nil {
		_ = s.Close()
		t.Fatal("Open accepted a text file")
	}
	if !errors.Is(err, ErrLayout) {
		t.Fatalf("err = %v, want ErrLayout", err)
	}
	if _, ok := errors.AsType[*sqlite.Error](err); !ok {
		t.Fatalf("err = %v: want the driver's error as its cause", err)
	}
	if n := strings.Count(err.Error(), "sqlitestore:"); n != 1 {
		t.Fatalf("err %q carries the prefix %d times", err, n)
	}
	after, err := os.ReadFile(path)
	if err != nil || !bytes.Equal(before, after) {
		t.Fatalf("a refused Open changed the file (%v)", err)
	}
}

// TestOpenReopens: an empty file is a new store, in WAL mode, and a file
// this layout created opens again.
func TestOpenReopens(t *testing.T) {
	path := filepath.Join(t.TempDir(), "j.db")
	makeFile(t, path)
	s := open(t, path, func() time.Time { return t0 })
	var mode string
	if err := s.db.QueryRow(`PRAGMA journal_mode`).Scan(&mode); err != nil || mode != "wal" {
		t.Fatalf("journal mode %q (%v), want wal", mode, err)
	}
	k, _ := create(t, s, "s1")
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	s = open(t, path, func() time.Time { return t0 })
	if _, err := s.Stat(ctx, k); err != nil {
		t.Fatal(err)
	}
}

// A path that names no file is refused: its sessions would be gone after
// Close.
func TestOpenRefusesNoFile(t *testing.T) {
	for _, path := range []string{"", ":memory:"} {
		if s, err := Open(path, time.Now); err == nil || !strings.Contains(err.Error(), "names no file") {
			t.Errorf("Open(%q) = %v, %v", path, s, err)
		}
	}
}
