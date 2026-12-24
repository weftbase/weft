package journal

import (
	"bytes"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

// TestCapValues pins every published cap (J16). Changing one is a format
// change: a lower cap breaks sessions that already exceed it.
func TestCapValues(t *testing.T) {
	want := map[Cap]int64{
		CapSessionIDBytes:    128,
		CapNamespaceBytes:    128,
		CapStepIDBytes:       128,
		CapRecordIDBytes:     256,
		CapEnvelopeBytes:     256 << 10,
		CapHeadBytes:         64 << 10,
		CapInlineBytes:       2 << 20,
		CapOfferHeadBytes:    8 << 10,
		CapOfferFieldBytes:   1 << 10,
		CapSegmentRecords:    50_000,
		CapParallelCalls:     128,
		CapOpenWaits:         64,
		CapOpenIntents:       256,
		CapOpenChildren:      64,
		CapLineageDepth:      16,
		CapInboxDepth:        1024,
		CapConsumedOffers:    50_000,
		CapOpenTurnAgeMillis: (90 * 24 * time.Hour).Milliseconds(),
		CapAgentNameBytes:    64,
	}
	n := 0
	for c := Cap(1); c < capEnd; c++ {
		n++
		w, ok := want[c]
		if !ok {
			t.Errorf("cap %v (%d) has no pinned value in this test", c, c)
			continue
		}
		if got := c.Limit(); got != w {
			t.Errorf("%v.Limit() = %d, want %d", c, got, w)
		}
	}
	if n != len(want) {
		t.Errorf("%d caps defined, %d pinned", n, len(want))
	}
	if MaxOpenTurnAge != 90*24*time.Hour {
		t.Errorf("MaxOpenTurnAge %v", MaxOpenTurnAge)
	}
	// Offer caps are smaller than what a consumed row becomes (J10):
	// a head may grow when re-encoded into a record.
	if MaxOfferHeadBytes*6 > MaxHeadBytes || MaxHeadBytes > MaxEnvelopeBytes {
		t.Errorf("offer head %d, head %d, envelope %d: offer head must fit a head after a 6x re-encode", MaxOfferHeadBytes, MaxHeadBytes, MaxEnvelopeBytes)
	}
}

// TestCapCheck triggers every cap: at the limit is fine, one over is a
// *CapError that matches ErrCap.
func TestCapCheck(t *testing.T) {
	for c := Cap(1); c < capEnd; c++ {
		t.Run(c.String(), func(t *testing.T) {
			if err := c.Check(c.Limit()); err != nil {
				t.Fatalf("Check(limit) = %v", err)
			}
			err := c.Check(c.Limit() + 1)
			if !errors.Is(err, ErrCap) {
				t.Fatalf("Check(limit+1) = %v, want ErrCap", err)
			}
			var ce *CapError
			if !errors.As(err, &ce) || ce.Cap != c || ce.Limit != c.Limit() || ce.Got != c.Limit()+1 {
				t.Fatalf("Check(limit+1) = %#v", err)
			}
			if !strings.Contains(err.Error(), c.String()) {
				t.Errorf("error %q does not name the cap", err)
			}
		})
	}
	if s := Cap(0).String(); s != "cap(0)" {
		t.Errorf("Cap(0).String() = %q", s)
	}
	if s := capEnd.String(); !strings.HasPrefix(s, "cap(") {
		t.Errorf("capEnd.String() = %q", s)
	}
}

func wantCap(t *testing.T, err error, c Cap) {
	t.Helper()
	var ce *CapError
	if !errors.As(err, &ce) || ce.Cap != c {
		t.Fatalf("err = %v, want *CapError for %v", err, c)
	}
	if !errors.Is(err, ErrCap) {
		t.Fatalf("err = %v does not match ErrCap", err)
	}
}

// TestCapsEnforced triggers the caps the record types check themselves.
func TestCapsEnforced(t *testing.T) {
	wantCap(t, ValidSessionID(strings.Repeat("s", MaxSessionIDBytes+1)), CapSessionIDBytes)
	wantCap(t, validNamespace(strings.Repeat("n", MaxNamespaceBytes+1)), CapNamespaceBytes)
	wantCap(t, ValidStepID(strings.Repeat("m", MaxStepIDBytes+1)), CapStepIDBytes)
	wantCap(t, validRecordID(strings.Repeat("r", MaxRecordIDBytes+1)), CapRecordIDBytes)

	ok := Record{ID: "r1", Kind: KindTool}
	if err := ok.Validate(); err != nil {
		t.Fatalf("minimal record: %v", err)
	}
	r := ok
	r.ID = strings.Repeat("r", MaxRecordIDBytes+1)
	wantCap(t, r.Validate(), CapRecordIDBytes)
	r = ok
	r.Step = strings.Repeat("m", MaxStepIDBytes+1)
	wantCap(t, r.Validate(), CapStepIDBytes)
	r = ok
	r.Head = json.RawMessage(`{"p":"` + strings.Repeat("x", MaxHeadBytes) + `"}`)
	wantCap(t, r.Validate(), CapHeadBytes)
	r = ok
	r.Payload.Inline = bytes.Repeat([]byte("y"), MaxInlineBytes+1)
	wantCap(t, r.Validate(), CapInlineBytes)
	r.Payload.Inline = r.Payload.Inline[:MaxInlineBytes]
	if err := r.Validate(); err != nil {
		t.Fatalf("inline at the cap: %v", err)
	}

	wantCap(t, WaitHead{WaitID: "w1", DeadlineMs: CapOpenTurnAgeMillis.Limit() + 1}.Validate(), CapOpenTurnAgeMillis)
}
