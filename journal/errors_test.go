package journal

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestErrorfWraps(t *testing.T) {
	err := fmt.Errorf("append: %w", Errorf(ErrConflict, "record %q", "r1"))
	if !errors.Is(err, ErrConflict) || errors.Is(err, ErrFenced) {
		t.Fatalf("errors.Is mismatch for %v", err)
	}
	var e *Error
	if !errors.As(err, &e) || e.Detail != `record "r1"` {
		t.Fatalf("errors.As: %#v", err)
	}
	if got, want := err.Error(), `append: journal: conflict: record "r1"`; got != want {
		t.Fatalf("Error() = %q, want %q", got, want)
	}
}

func TestFormatErrorText(t *testing.T) {
	for f, want := range map[int]string{
		7: "journal: format 7, want 8: finish open work on weft 0.25 (formats before 8 are not migrated)",
		9: "journal: format 9, want 8",
		0: "journal: no format (older than 8), want 8: finish open work on weft 0.25 (formats before 8 are not migrated)",
	} {
		err := error(&FormatError{Got: f})
		if err.Error() != want {
			t.Errorf("format %d: %q, want %q", f, err.Error(), want)
		}
		if !errors.Is(err, ErrFormat) || errors.Is(err, ErrCap) {
			t.Errorf("format %d: errors.Is mismatch", f)
		}
	}
}

func TestCapErrorText(t *testing.T) {
	err := CapHeadBytes.Check(MaxHeadBytes + 5)
	if got := err.Error(); !strings.Contains(got, "head_bytes") || !strings.Contains(got, "65541") || !strings.Contains(got, "65536") {
		t.Fatalf("CapError text %q", got)
	}
	if errors.Is(err, ErrFormat) {
		t.Fatal("CapError matches ErrFormat")
	}
}

// TestErrorPrefixOnce: a wrapped validation error, and an error of the
// store rules every store returns as is, says "journal:" once, at the
// start, and still matches its sentinel and type. The conformance suite
// checks the same of each store's cap errors (journaltest wantCap).
func TestErrorPrefixOnce(t *testing.T) {
	h := Header{Format: Format, ID: "s1", Namespace: "a b", KeyRef: "k", IDScheme: IDSchemeI1}
	r := Record{ID: "r2", Kind: KindTool, Head: json.RawMessage(`{"p":"` + strings.Repeat("x", MaxHeadBytes) + `"}`)}
	for _, c := range []struct {
		err  error
		want error
	}{
		{h.Validate(), ErrBadID},
		{r.Validate(), ErrCap},
		{WaitHead{WaitID: "w1", DeadlineMs: int64(MaxOpenTurnAge/time.Millisecond) + 1}.Validate(), ErrCap},
		{ValidSessionID(strings.Repeat("s", MaxSessionIDBytes+1)), ErrCap},
		{errOf(CanonicalHead(struct{ S string }{"\xff"})), ErrNotCanonical},
		{errOf(CanonicalEnvelope(Record{ID: "r1", Kind: KindTool, Head: json.RawMessage(`{"a":1.5}`)})), ErrNotCanonical},
		{errOf(CanonicalEnvelope(Record{ID: "r1", Kind: KindTool, Ext: map[string]json.RawMessage{"x": json.RawMessage(`1.5`)}})), ErrNotCanonical},
		{errOf(CanonicalEnvelope(Record{ID: "r1", Kind: KindTool, Prev: "nope"})), ErrUntaggedHash},
		{errOf(CanonicalEnvelope(Record{ID: "r1", Kind: KindTool, At: time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)})), ErrNotCanonical},
		{errOf(CanonicalHeader(Header{Format: Format, ID: "s1", KeyRef: "k\xff"})), ErrNotCanonical},
		{Header{Format: Format, ID: "s1", KeyRef: "k\xff", IDScheme: IDSchemeI1}.Validate(), ErrNotCanonical},
		{errOf(DecodeEnvelope([]byte(`{"id":"r1","kind":"tool","prev":"nope"}`))), ErrUntaggedHash},
		{errOf(DecodeHeader([]byte(`{"format":8,"fork_of":{"hash":"nope"}}`))), ErrUntaggedHash},
		{Record{ID: "r1", Kind: KindTool, Phase: "Intent"}.Validate(), ErrBadRecord},
		// The store rules every store returns through: detail inside the
		// journal message, never an outer context.
		{errOf(PrepareBatch([]Record{r})), ErrCap},
		{errOf(PrepareBatch(nil)), ErrEmptyBatch},
		{errOf(PrepareBatch([]Record{{ID: "r1", Kind: KindTool}, {ID: "r1", Kind: KindTool}})), ErrConflict},
		{errOf3(SealBatch([]Record{{ID: "r1", Kind: KindTool}}, MaxSegmentRecords, 1, time.Time{}, "")), ErrCap},
		{errOf3(SealBatch([]Record{{ID: "r1", Kind: KindTool, Ext: map[string]json.RawMessage{"p": json.RawMessage(`"` + strings.Repeat("x", MaxEnvelopeBytes) + `"`)}}}, 0, 1, time.Time{}, "")), ErrCap},
		{CheckOffer(InboxMsg{DedupeKey: "k", Payload: make([]byte, MaxInlineBytes+1)}), ErrCap},
		{CheckOffer(InboxMsg{DedupeKey: "k", Head: json.RawMessage(`{"p":"` + strings.Repeat("x", MaxOfferHeadBytes) + `"}`)}), ErrCap},
		{CheckOffer(InboxMsg{DedupeKey: "k", Kind: strings.Repeat("x", MaxOfferFieldBytes+1)}), ErrCap},
		{CheckConsume([]uint64{1, 1}, func(uint64) bool { return true }), ErrConflict},
	} {
		if !errors.Is(c.err, c.want) {
			t.Errorf("%v does not match %v", c.err, c.want)
			continue
		}
		if n := strings.Count(c.err.Error(), "journal:"); n != 1 || !strings.HasPrefix(c.err.Error(), "journal: ") {
			t.Errorf("%q says \"journal:\" %d times, want 1, at the start", c.err, n)
		}
	}
	var ce *CapError
	if !errors.As(r.Validate(), &ce) || ce.Cap != CapHeadBytes {
		t.Errorf("record head error is not a *CapError for head_bytes")
	}
}

// TestFormatErrorThreadHeader: a weft 0.25 thread header (thread/header.go:
// "type", "weft", "id", "created", optional "meta"; no "format" key) reads
// as an older format and carries the finish-on-0.25 hint.
func TestFormatErrorThreadHeader(t *testing.T) {
	b := []byte(`{"type":"session","weft":1,"id":"support:ticket-42","created":"2026-11-01T10:00:00.123456789Z","meta":{"title":"t"}}`)
	_, err := DecodeStoredHeader(b)
	var fe *FormatError
	if !errors.As(err, &fe) || fe.Got != 0 {
		t.Fatalf("DecodeStoredHeader = %v, want *FormatError with Got 0", err)
	}
	if !strings.Contains(err.Error(), "finish open work on weft 0.25") {
		t.Errorf("thread header error %q has no 0.25 hint", err)
	}
	for _, f := range []int{1, 6, 7} {
		if msg := (&FormatError{Got: f}).Error(); !strings.Contains(msg, "finish open work on weft 0.25") {
			t.Errorf("format %d: %q has no 0.25 hint", f, msg)
		}
	}
	if msg := (&FormatError{Got: 9}).Error(); strings.Contains(msg, "0.25") {
		t.Errorf("format 9: %q has the 0.25 hint", msg)
	}
}

// errOf drops a result and keeps its error.
func errOf[T any](_ T, err error) error { return err }

func errOf3[T, U any](_ T, _ U, err error) error { return err }
