package sqlitestore

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

var (
	ctx   = context.Background()
	salt  = []byte("sqlitestore-salt")
	t0    = time.Date(2026, 11, 12, 12, 0, 0, 0, time.UTC)
	all   = journal.ReaderRange{Lo: 0, Hi: 100}
	ttl   = 30 * time.Second
	hello = []byte(`{"text":"hello"}`)
)

func open(t *testing.T, path string, now func() time.Time) *Store {
	t.Helper()
	s, err := Open(path, now)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Close() })
	return s
}

func newStore(t *testing.T) *Store {
	return open(t, filepath.Join(t.TempDir(), "j.db"), func() time.Time { return t0 })
}

func create(t *testing.T, s *Store, id string) (journal.SessionKey, journal.Header) {
	t.Helper()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1})
	if err != nil {
		t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}, h
}

// TestReadPathsRefuseOtherFormat: a session whose stored header is not
// format 8 is refused with *FormatError by Stat, Read and Claim, and
// List reports its format with no header (contract §5.1, decision 5). The
// suite cannot write such a header through the interface.
func TestReadPathsRefuseOtherFormat(t *testing.T) {
	for _, f := range []int{7, 9} {
		t.Run(fmt.Sprint("format_", f), func(t *testing.T) {
			s := newStore(t)
			k, h := create(t, s, "s1")
			h.Format = f
			hb, err := journal.CanonicalHeader(h)
			if err != nil {
				t.Fatal(err)
			}
			if _, err := s.db.Exec(`UPDATE sessions SET header = ? WHERE ns = ? AND id = ?`, hb, k.Namespace, k.ID); err != nil {
				t.Fatal(err)
			}
			wantFormat := func(what string, err error) {
				t.Helper()
				var fe *journal.FormatError
				if !errors.As(err, &fe) || fe.Got != f || !errors.Is(err, journal.ErrFormat) {
					t.Errorf("%s: err = %v, want *FormatError{Got: %d}", what, err, f)
				}
			}
			_, err = s.Stat(ctx, k)
			wantFormat("Stat", err)
			_, err = s.Read(ctx, k, 0, 0)
			wantFormat("Read", err)
			_, err = s.Claim(ctx, k, "w1", ttl, all)
			wantFormat("Claim", err)
			// The other methods do not read the header (journal.Store):
			// Renew, Release and Append find no lease, Inbox no rows.
			tok := journal.LeaseToken("nonce", 1)
			if _, _, err := s.Renew(ctx, k, tok, ttl); !errors.Is(err, journal.ErrFenced) {
				t.Errorf("Renew: %v, want ErrFenced", err)
			}
			if err := s.Release(ctx, k, tok, time.Time{}); !errors.Is(err, journal.ErrFenced) {
				t.Errorf("Release: %v, want ErrFenced", err)
			}
			if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: tok}, journal.Batch{Records: []journal.Record{record(t, "r1")}}); !errors.Is(err, journal.ErrFenced) {
				t.Errorf("Append: %v, want ErrFenced", err)
			}
			if rows, err := s.Inbox(ctx, k, 0); err != nil || len(rows) != 0 {
				t.Errorf("Inbox: %v, %v; want no rows", rows, err)
			}
			if es, err := s.List(ctx, journal.ListQuery{Namespace: k.Namespace}); err != nil || len(es) != 1 || es[0].Format != f || es[0].Header != nil {
				t.Errorf("List = %+v, %v; want the entry with format %d and no header", es, err, f)
			}
			if st, err := s.db.Query(`SELECT 1 FROM sessions WHERE holder != ''`); err != nil {
				t.Fatal(err)
			} else {
				if st.Next() {
					t.Error("refused claim took the lease")
				}
				_ = st.Close()
			}
		})
	}
}

// TestReadRefusesNonCanonicalBytes: an envelope column that is not
// canonical is refused by Read with ErrNotCanonical; Read returns the
// column's bytes otherwise (row 17 checks them through the interface).
func TestReadRefusesNonCanonicalBytes(t *testing.T) {
	s := newStore(t)
	k, _ := create(t, s, "s1")
	l, err := s.Claim(ctx, k, "w1", ttl, all)
	if err != nil {
		t.Fatal(err)
	}
	cm, err := journal.Commit(salt, hello)
	if err != nil {
		t.Fatal(err)
	}
	r := journal.Record{ID: "r1", Kind: journal.KindTool, Commit: cm, Head: json.RawMessage(`{"status":"ok"}`),
		Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(hello)), Inline: hello}}
	if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{r}}); err != nil {
		t.Fatal(err)
	}
	rs, err := s.Read(ctx, k, 0, 0)
	if err != nil {
		t.Fatal(err)
	}
	var stored []byte
	if err := s.db.QueryRow(`SELECT env FROM records WHERE ns = ? AND id = ? AND seq = 1`, k.Namespace, k.ID).Scan(&stored); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(rs[0].Envelope, stored) {
		t.Fatal("Read bytes differ from the stored column")
	}
	spaced := bytes.Replace(stored, []byte(`,`), []byte(`, `), 1)
	if _, err := s.db.Exec(`UPDATE records SET env = ? WHERE ns = ? AND id = ? AND seq = 1`, spaced, k.Namespace, k.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Read(ctx, k, 0, 0); !errors.Is(err, journal.ErrNotCanonical) {
		t.Fatalf("Read of non-canonical bytes: %v, want ErrNotCanonical", err)
	}
}

// TestWakesCapability: the SQLite store offers Wakes(), and Due through it
// returns an offered session.
func TestWakesCapability(t *testing.T) {
	s := newStore(t)
	k, _ := create(t, s, "s1")
	if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", Payload: hello}); err != nil {
		t.Fatal(err)
	}
	var st journal.Store = s
	w := st.Wakes()
	if w == nil {
		t.Fatal("Wakes() is nil")
	}
	ks, err := w.Due(ctx, t0)
	if err != nil || len(ks) != 1 || ks[0] != k {
		t.Fatalf("Due = %v, %v", ks, err)
	}
}
