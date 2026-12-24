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

// The read-path rules of the stored header (contract §5.2, J1): a
// header is judged by its format first, an unreadable one never hides the
// rest of the namespace, and a stored format-8 header is never re-validated
// against this build's rules.

var rpT0 = time.Date(2026, 11, 12, 9, 0, 0, 0, time.UTC)

// rpStore opens a fresh store with a fixed store clock.
func rpStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(filepath.Join(t.TempDir(), "j.db"), func() time.Time { return rpT0 })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

// rpCreate creates a valid format-8 session id in namespace "ns".
func rpCreate(t *testing.T, s *Store, id string) journal.SessionKey {
	t.Helper()
	h, err := s.Create(context.Background(), journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

// rpSetHeader overwrites the stored header bytes of k as is.
func rpSetHeader(t *testing.T, s *Store, k journal.SessionKey, hb string) {
	t.Helper()
	if _, err := s.db.Exec(`UPDATE sessions SET header = ? WHERE ns = ? AND id = ?`, []byte(hb), k.Namespace, k.ID); err != nil {
		t.Fatal(err)
	}
}

// otherFormatHeaders are realistic headers this build does not read: a
// newer format with a field this build does not know, and a 0.25 header.
var otherFormatHeaders = map[string]struct {
	hb  string
	got int
}{
	"format_9_new_field": {`{"a_new":"x","format":9,"gen":"g1","id":"s1","id_scheme":"i1","key_ref":"salt1","namespace":"ns"}`, 9},
	"format_7":           {`{"format":7,"id":"s1","created":"2025-06-01T10:00:00Z"}`, 7},
	"thread_0.25":        {`{"created":"2025-06-01T10:00:00Z","id":"s1","type":"session","weft":1}`, 0},
}

// TestReadPathsFormatBeforeCanonical: a header of another format is a
// *FormatError on Stat, Read and Claim even when its bytes are not format-8
// canonical, and List reports that format.
func TestReadPathsFormatBeforeCanonical(t *testing.T) {
	ctx := context.Background()
	for name, tc := range otherFormatHeaders {
		t.Run(name, func(t *testing.T) {
			s := rpStore(t)
			k := rpCreate(t, s, "s1")
			rpSetHeader(t, s, k, tc.hb)
			want := func(what string, err error) {
				t.Helper()
				var fe *journal.FormatError
				if !errors.As(err, &fe) || fe.Got != tc.got {
					t.Errorf("%s: err = %v, want *FormatError{Got: %d}", what, err, tc.got)
				}
			}
			_, err := s.Stat(ctx, k)
			want("Stat", err)
			_, err = s.Read(ctx, k, 0, 0)
			want("Read", err)
			_, err = s.Claim(ctx, k, "w1", time.Minute, journal.ReaderRange{Hi: 100})
			want("Claim", err)
			es, err := s.List(ctx, journal.ListQuery{Namespace: k.Namespace})
			if err != nil || len(es) != 1 || es[0].Format != tc.got || es[0].Header != nil {
				t.Errorf("List = %+v, %v; want one entry of format %d and no header", es, err, tc.got)
			}
		})
	}
}

// TestListKeepsUnreadableSessions: one session this build cannot read
// does not make the namespace unlistable; List returns it with its key and
// format and no header, so an operator can find it and Delete it.
func TestListKeepsUnreadableSessions(t *testing.T) {
	ctx := context.Background()
	s := rpStore(t)
	for _, id := range []string{"a", "b", "c", "d"} {
		rpCreate(t, s, id)
	}
	bad := journal.SessionKey{Namespace: "ns", ID: "b"}
	rpSetHeader(t, s, bad, otherFormatHeaders["format_9_new_field"].hb)
	list := func(q journal.ListQuery) []journal.ListEntry {
		t.Helper()
		es, err := s.List(ctx, q)
		if err != nil {
			t.Fatalf("List(%+v): %v", q, err)
		}
		return es
	}
	ids := func(es []journal.ListEntry) []string {
		var out []string
		for _, e := range es {
			out = append(out, e.Key.ID)
		}
		return out
	}
	es := list(journal.ListQuery{Namespace: "ns", Limit: 2})
	if got := ids(es); len(got) != 2 || got[0] != "a" || got[1] != "b" {
		t.Fatalf("List limit 2 = %v", got)
	}
	if e := es[0]; e.Key != (journal.SessionKey{Namespace: "ns", ID: "a"}) || e.Format != journal.Format ||
		e.Header == nil || e.Header.ID != "a" || e.Header.Gen == "" {
		t.Fatalf("readable entry %+v", e)
	}
	if e := es[1]; e.Key != bad || e.Format != 9 || e.Header != nil {
		t.Fatalf("unreadable entry %+v, want key %v, format 9, no header", e, bad)
	}
	if got := ids(list(journal.ListQuery{Namespace: "ns", After: "a", Limit: 2})); len(got) != 2 || got[0] != "b" || got[1] != "c" {
		t.Fatalf("List after a limit 2 = %v", got)
	}
	for _, after := range []string{"d", "z"} {
		if got := list(journal.ListQuery{Namespace: "ns", After: after, Limit: 2}); len(got) != 0 {
			t.Fatalf("List after %q = %v, want none", after, ids(got))
		}
	}
	if err := s.Delete(ctx, bad); err != nil {
		t.Fatal(err)
	}
	if got := ids(list(journal.ListQuery{Namespace: "ns"})); len(got) != 3 {
		t.Fatalf("List after Delete = %v", got)
	}
}

// TestReadPathsDoNotRevalidate: a stored format-8 header that this build's
// Header.Validate refuses (here id_scheme "i2") stays readable through
// Stat, Read and List and claimable (reading never expires inside
// format 8; J1: stored strings are compared, never re-minted).
func TestReadPathsDoNotRevalidate(t *testing.T) {
	ctx := context.Background()
	s := rpStore(t)
	k := rpCreate(t, s, "s1")
	h := journal.Header{Format: journal.Format, ID: "s1", Gen: "g1", Namespace: "ns", KeyRef: "salt1", IDScheme: "i2"}
	if h.Validate() == nil {
		t.Fatal("header passes Validate; the test needs one that fails it")
	}
	hb, err := journal.CanonicalHeader(h)
	if err != nil {
		t.Fatal(err)
	}
	rpSetHeader(t, s, k, string(hb))
	if _, err := s.Stat(ctx, k); err != nil {
		t.Errorf("Stat: %v", err)
	}
	if _, err := s.Read(ctx, k, 0, 0); err != nil {
		t.Errorf("Read: %v", err)
	}
	if es, err := s.List(ctx, journal.ListQuery{Namespace: "ns"}); err != nil || len(es) != 1 || es[0].Header == nil || es[0].Header.IDScheme != "i2" {
		t.Errorf("List = %+v, %v; want the header with id_scheme i2", es, err)
	}
	l, err := s.Claim(ctx, k, "w1", time.Minute, journal.ReaderRange{Hi: 100})
	if err != nil || l.Header.IDScheme != "i2" {
		t.Errorf("Claim = %+v, %v; want the stored header", l.Header, err)
	}
}

// TestOfferRefusesOtherFormat: Offer refuses a session whose header is not
// format 8 with *FormatError and writes nothing, so Due never returns it;
// a session too new for this build's readers still takes offers, since a
// newer worker may claim it.
func TestOfferRefusesOtherFormat(t *testing.T) {
	ctx := context.Background()
	for name, tc := range otherFormatHeaders {
		t.Run(name, func(t *testing.T) {
			s := rpStore(t)
			k := rpCreate(t, s, "s1")
			rpSetHeader(t, s, k, tc.hb)
			_, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1"})
			var fe *journal.FormatError
			if !errors.As(err, &fe) || fe.Got != tc.got {
				t.Fatalf("Offer: err = %v, want *FormatError{Got: %d}", err, tc.got)
			}
			var rows int
			var wake sql.NullInt64
			if err := s.db.QueryRow(`SELECT (SELECT count(*) FROM inbox), wake_at FROM sessions`).Scan(&rows, &wake); err != nil {
				t.Fatal(err)
			}
			if rows != 0 || wake.Valid {
				t.Fatalf("refused offer wrote %d rows, wake %v", rows, wake)
			}
			if ks, err := s.Due(ctx, rpT0); err != nil || len(ks) != 0 {
				t.Fatalf("Due = %v, %v; want none", ks, err)
			}
		})
	}
	t.Run("too_new", func(t *testing.T) {
		s := rpStore(t)
		k := rpCreate(t, s, "s1")
		if _, err := s.db.Exec(`UPDATE sessions SET min_reader = 50`); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1"}); err != nil {
			t.Fatalf("Offer to a session too new for this build: %v", err)
		}
		if ks, err := s.Due(ctx, rpT0); err != nil || len(ks) != 1 || ks[0] != k {
			t.Fatalf("Due = %v, %v; want %v", ks, err, k)
		}
	})
}
