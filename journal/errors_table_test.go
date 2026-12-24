package journal_test

import (
	"context"
	"errors"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// errRow is one public error of journal or a store package: its value,
// what else it matches, its text, and a real call that returns it, or
// the test (pkg/TestName) that makes one.
type errRow struct {
	name      string
	err       error
	matches   []error
	text      string
	call      func(t *testing.T) error
	elsewhere string
}

var (
	ctx  = context.Background()
	all  = journal.ReaderRange{Lo: 0, Hi: 100}
	ttl  = 30 * time.Second
	at   = time.Date(2026, 12, 19, 9, 0, 0, 0, time.UTC)
	cap7 = &journal.CapError{Cap: journal.CapSessionIDBytes, Limit: journal.MaxSessionIDBytes, Got: journal.MaxSessionIDBytes + 1}
)

// oneSession is a memstore holding one session, and its key.
func oneSession(t *testing.T) (*memstore.Store, journal.SessionKey) {
	t.Helper()
	s := memstore.New(func() time.Time { return at })
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", KeyRef: "k", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	return s, journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

// claimed is oneSession with a lease claimed.
func claimed(t *testing.T) (*memstore.Store, journal.SessionKey, journal.Lease) {
	t.Helper()
	s, k := oneSession(t)
	l, err := s.Claim(ctx, k, "w1", ttl, all)
	if err != nil {
		t.Fatal(err)
	}
	return s, k, l
}

func note() journal.Record { return journal.Record{ID: "r1", Kind: journal.KindCustom} }

func journalRows() []errRow {
	return []errRow{
		{name: "journal.ErrExists", err: journal.ErrExists, text: "journal: exists", call: func(t *testing.T) error {
			s, _ := oneSession(t)
			_, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: "s1", KeyRef: "k", IDScheme: journal.IDSchemeI1})
			return err
		}},
		{name: "journal.ErrNotFound", err: journal.ErrNotFound, text: "journal: not found", call: func(t *testing.T) error {
			_, err := memstore.New(time.Now).Stat(ctx, journal.SessionKey{ID: "nope"})
			return err
		}},
		{name: "journal.ErrFenced", err: journal.ErrFenced, text: "journal: fenced", call: func(t *testing.T) error {
			s, k := oneSession(t)
			_, _, err := s.Renew(ctx, k, "nope", ttl)
			return err
		}},
		{name: "journal.ErrStaleSeq", err: journal.ErrStaleSeq, text: "journal: stale seq", call: func(t *testing.T) error {
			s, k, l := claimed(t)
			_, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: 5}, journal.Batch{Records: []journal.Record{note()}})
			return err
		}},
		{name: "journal.ErrConflict", err: journal.ErrConflict, text: "journal: conflict", call: func(t *testing.T) error {
			_, err := journal.PrepareBatch([]journal.Record{note(), note()})
			return err
		}},
		{name: "journal.ErrEmptyBatch", err: journal.ErrEmptyBatch, text: "journal: empty batch", call: func(t *testing.T) error {
			_, err := journal.PrepareBatch(nil)
			return err
		}},
		{name: "journal.ErrLeaseHeld", err: journal.ErrLeaseHeld, text: "journal: lease held", call: func(t *testing.T) error {
			s, k, _ := claimed(t)
			_, err := s.Claim(ctx, k, "w2", ttl, all)
			return err
		}},
		{name: "journal.ErrSessionTooNew", err: journal.ErrSessionTooNew, text: "journal: session too new for reader", call: func(t *testing.T) error {
			s, k, l := claimed(t)
			if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{note()}, MinReader: 9}); err != nil {
				t.Fatal(err)
			}
			if err := s.Release(ctx, k, l.Token, time.Time{}); err != nil {
				t.Fatal(err)
			}
			_, err := s.Claim(ctx, k, "w1", ttl, journal.ReaderRange{Lo: 0, Hi: 8})
			return err
		}},
		{name: "journal.ErrInboxNotEmpty", err: journal.ErrInboxNotEmpty, text: "journal: inbox not empty", call: func(t *testing.T) error {
			s, k, l := claimed(t)
			if _, err := s.Offer(ctx, k, journal.InboxMsg{DedupeKey: "d1", Kind: "send"}); err != nil {
				t.Fatal(err)
			}
			return s.Release(ctx, k, l.Token, time.Time{})
		}},
		{name: "journal.ErrBadOffer", err: journal.ErrBadOffer, text: "journal: bad offer", call: func(t *testing.T) error {
			return journal.CheckOffer(journal.InboxMsg{})
		}},
		{name: "journal.ErrBadClaim", err: journal.ErrBadClaim, text: "journal: bad claim", call: func(t *testing.T) error {
			s, k := oneSession(t)
			_, err := s.Claim(ctx, k, "", ttl, all)
			return err
		}},
		{name: "journal.ErrCorrupt", err: journal.ErrCorrupt, text: "journal: corrupt", call: func(t *testing.T) error {
			_, err := journal.ReadExport(strings.NewReader(""))
			return err
		}},
		{name: "journal.ErrErased", err: journal.ErrErased, text: "journal: session erased", call: func(t *testing.T) error {
			s, k := oneSession(t)
			if _, _, err := s.Erase(ctx, k, journal.Record{ID: "e1", Kind: journal.KindErasure}); err != nil {
				t.Fatal(err)
			}
			_, err := s.Offer(ctx, k, journal.InboxMsg{DedupeKey: "d1", Kind: "send"})
			return err
		}},
		{name: "journal.ErrFormat", err: journal.ErrFormat, text: "journal: unsupported format", call: func(t *testing.T) error {
			_, err := journal.DecodeStoredHeader([]byte(`{"format":7}`))
			return err
		}},
		{name: "journal.FormatError", err: &journal.FormatError{Got: 7}, matches: []error{journal.ErrFormat},
			text: "journal: format 7, want 8: finish open work on weft 0.25 (formats before 8 are not migrated)", call: func(t *testing.T) error {
				_, err := journal.DecodeStoredHeader([]byte(`{"format":7}`))
				return err
			}},
		{name: "journal.ErrCap", err: journal.ErrCap, text: "journal: over cap", call: func(t *testing.T) error {
			return journal.ValidSessionID(strings.Repeat("s", journal.MaxSessionIDBytes+1))
		}},
		{name: "journal.CapError", err: cap7, matches: []error{journal.ErrCap}, text: cap7.Error(), call: func(t *testing.T) error {
			return journal.ValidSessionID(strings.Repeat("s", journal.MaxSessionIDBytes+1))
		}},
		{name: "journal.Error", err: journal.Errorf(journal.ErrConflict, "record %q", "r1"), matches: []error{journal.ErrConflict},
			text: `journal: conflict: record "r1"`, call: func(t *testing.T) error {
				_, err := journal.PrepareBatch([]journal.Record{note(), note()})
				return err
			}},
		{name: "journal.ErrBadRecord", err: journal.ErrBadRecord, text: "journal: bad record", call: func(t *testing.T) error {
			return journal.Record{ID: "r1", Kind: journal.KindTool, Phase: "Intent"}.Validate()
		}},
		{name: "journal.ErrNoDeadline", err: journal.ErrNoDeadline, text: "journal: wait has no deadline", call: func(t *testing.T) error {
			return journal.WaitHead{WaitID: "w1"}.Validate()
		}},
		{name: "journal.ErrNotCanonical", err: journal.ErrNotCanonical, text: "journal: not canonical", call: func(t *testing.T) error {
			_, err := journal.CanonicalHead(struct{ S string }{"\xff"})
			return err
		}},
		{name: "journal.ErrUntaggedHash", err: journal.ErrUntaggedHash, text: "journal: untagged hash", call: func(t *testing.T) error {
			_, err := journal.DecodeEnvelope([]byte(`{"id":"r1","kind":"tool","prev":"nope"}`))
			return err
		}},
		{name: "journal.ErrUnknownHashTag", err: journal.ErrUnknownHashTag, text: "journal: unknown hash tag", call: func(t *testing.T) error {
			_, err := journal.DecodeEnvelope([]byte(`{"id":"r1","kind":"tool","prev":"zz:00"}`))
			return err
		}},
		{name: "journal.ErrBadHash", err: journal.ErrBadHash, text: "journal: bad hash", call: func(t *testing.T) error {
			_, err := journal.DecodeEnvelope([]byte(`{"id":"r1","kind":"tool","prev":"m1:00"}`))
			return err
		}},
		{name: "journal.ErrNoSalt", err: journal.ErrNoSalt, text: "journal: no salt", call: func(t *testing.T) error {
			return journal.Header{Format: journal.Format, ID: "s1", IDScheme: journal.IDSchemeI1}.Validate()
		}},
		{name: "journal.ErrBadID", err: journal.ErrBadID, text: "journal: bad id", call: func(t *testing.T) error {
			return journal.ValidSessionID("a b")
		}},
		{name: "sqlitestore.ErrLayout", err: sqlitestore.ErrLayout, text: "sqlitestore: not a journal file of this layout",
			elsewhere: "sqlitestore/TestOpenRefusesOtherLayouts"},
		{name: "sqlitestore.ErrErasureIncomplete", err: sqlitestore.ErrErasureIncomplete, text: "sqlitestore: removed data may still be in the write-ahead log",
			elsewhere: "sqlitestore/TestEraseReportsErasureBlockedByReader"},
	}
}

// isType reports whether row r stands for an error type, matched with
// errors.As.
func isType(err error) bool {
	switch err.(type) {
	case *journal.FormatError, *journal.CapError, *journal.Error:
		return true
	}
	return false
}

// Every public error of journal and its stores is named, reads its
// text, matches what its row lists and nothing else of the table, and a
// real call (or the named test) returns it; a row exists for every
// exported error value and error type of the packages.
func TestErrorsTable(t *testing.T) {
	rows := journalRows()
	seen := map[string]bool{}
	for _, r := range rows {
		seen[r.name] = true
	}
	for _, dir := range []string{".", "memstore", "sqlitestore"} {
		pkg := filepath.Base(dir)
		if dir == "." {
			pkg = "journal"
		}
		for _, n := range exportedErrors(t, dir) {
			if !seen[pkg+"."+n] {
				t.Errorf("%s.%s has no row in the errors table", pkg, n)
			}
			delete(seen, pkg+"."+n)
		}
	}
	for n := range seen {
		t.Errorf("the errors table has a row for %s, which is not exported", n)
	}
	for _, r := range rows {
		t.Run(r.name, func(t *testing.T) {
			if got := r.err.Error(); got != r.text {
				t.Errorf("reads %q, want %q", got, r.text)
			}
			for _, o := range rows {
				if isType(o.err) || o.err == r.err {
					continue
				}
				listed := false
				for _, m := range r.matches {
					listed = listed || m == o.err
				}
				if got := errors.Is(r.err, o.err); got != listed {
					t.Errorf("errors.Is(%s, %s) = %v, the table says %v", r.name, o.name, got, listed)
				}
			}
			if r.call == nil {
				if pkg, test, _ := strings.Cut(r.elsewhere, "/"); !declaresTest(pkg, test) {
					t.Fatalf("no call and no test %q that makes one", r.elsewhere)
				}
				return
			}
			err := r.call(t)
			if !matchesRow(err, r.err) {
				t.Fatalf("the call returned %v, want an error matching %s", err, r.name)
			}
		})
	}
}

// matchesRow reports whether err is target's: errors.Is for a value,
// errors.As for an error type.
func matchesRow(err, target error) bool {
	switch target.(type) {
	case *journal.FormatError:
		var e *journal.FormatError
		return errors.As(err, &e)
	case *journal.CapError:
		var e *journal.CapError
		return errors.As(err, &e)
	case *journal.Error:
		var e *journal.Error
		return errors.As(err, &e)
	}
	return errors.Is(err, target)
}

// declaresTest reports whether a test file of package dir pkg declares
// test.
func declaresTest(pkg, test string) bool {
	files, _ := filepath.Glob(filepath.Join(pkg, "*_test.go"))
	for _, f := range files {
		if src, err := os.ReadFile(f); err == nil && strings.Contains(string(src), "func "+test+"(t *testing.T)") {
			return true
		}
	}
	return false
}

// exportedErrors returns the exported package-level error names the
// non-test source of the package in dir declares: every var starting
// with "Err" and every type whose name ends in "Error".
func exportedErrors(t *testing.T, dir string) []string {
	t.Helper()
	ents, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, e := range ents {
		if !strings.HasSuffix(e.Name(), ".go") || strings.HasSuffix(e.Name(), "_test.go") {
			continue
		}
		f, err := parser.ParseFile(token.NewFileSet(), filepath.Join(dir, e.Name()), nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range f.Decls {
			g, ok := d.(*ast.GenDecl)
			if !ok {
				continue
			}
			for _, s := range g.Specs {
				switch s := s.(type) {
				case *ast.ValueSpec:
					for _, n := range s.Names {
						if g.Tok == token.VAR && strings.HasPrefix(n.Name, "Err") {
							out = append(out, n.Name)
						}
					}
				case *ast.TypeSpec:
					if s.Name.IsExported() && strings.HasSuffix(s.Name.Name, "Error") {
						out = append(out, s.Name.Name)
					}
				}
			}
		}
	}
	return out
}
