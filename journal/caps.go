package journal

import (
	"strconv"
	"time"

	"github.com/weftbase/weft/internal/caphook"
)

// Published hard caps (J16, research delta A11). They are part of format 8:
// lowering one later breaks sessions that already exceed it, so each value
// leaves head-room for operator records. A host warns at about 80% of a
// cap (the soft threshold, 20% below it). The values are guesses until a
// measured session says otherwise.
const (
	// MaxSessionIDBytes caps Header.ID (charset: see ValidSessionID).
	MaxSessionIDBytes = 128
	// MaxNamespaceBytes caps Header.Namespace (charset [A-Za-z0-9._:-],
	// starting with [A-Za-z0-9]; empty is legal).
	MaxNamespaceBytes = 128
	// MaxAgentNameBytes caps the agent name a header's ext records
	// (charset: see ValidAgentName).
	MaxAgentNameBytes = 64
	// MaxStepIDBytes caps Record.Step (charset: see ValidStepID).
	MaxStepIDBytes = 128
	// MaxRecordIDBytes caps Record.ID (charset [A-Za-z0-9_.%~/-]).
	MaxRecordIDBytes = 256
	// MaxEnvelopeBytes caps one record's canonical envelope, head and ext
	// included ("bytes per record").
	MaxEnvelopeBytes = 256 << 10
	// MaxHeadBytes caps Record.Head.
	MaxHeadBytes = 64 << 10
	// MaxInlineBytes caps PayloadRef.Inline and an offered row's payload.
	MaxInlineBytes = 2 << 20
	// MaxOfferHeadBytes caps an offered row's head: an eighth of
	// MaxHeadBytes, so the head still fits after the writer re-encodes it
	// into a record (J10).
	MaxOfferHeadBytes = MaxHeadBytes / 8
	// MaxOfferFieldBytes caps each string field of an offered row (kind,
	// dedupe key, from, target) and of a record's payload (state, codec,
	// key_ref, blob).
	MaxOfferFieldBytes = 1 << 10
	// MaxSegmentRecords caps the records in one segment. Until segments
	// are built, a session is one segment.
	MaxSegmentRecords = 50_000
	// MaxParallelCalls caps the tool calls of one model step.
	MaxParallelCalls = 128
	// MaxOpenWaits caps a session's waits with no decision.
	MaxOpenWaits = 64
	// MaxOpenIntents caps a session's intents with no result.
	MaxOpenIntents = 256
	// MaxOpenChildren caps a session's child calls with no result: the
	// synchronous ones still waiting for their child's answer (an Async
	// call is settled by its receipt; a child delegated by code is no call).
	MaxOpenChildren = 64
	// MaxLineageDepth caps how deep a child session sits below its root.
	MaxLineageDepth = 16
	// MaxInboxDepth caps a session's unconsumed inbox rows.
	MaxInboxDepth = 1024
	// MaxConsumedOffers caps the inbox rows a session consumes in its life.
	MaxConsumedOffers = 50_000
	// MaxOpenTurnAge caps every wait's and every child's deadline, counted
	// from its own record, so nothing a turn waits for holds it open
	// longer. The turn as a whole has no cap: one that asks again after
	// each answer stays open as long as it asks.
	MaxOpenTurnAge = 90 * 24 * time.Hour
)

// Cap names one published cap, for Check and CapError.
type Cap uint8

// The published caps. Each Limit is the matching Max constant; for
// CapOpenTurnAgeMillis it is MaxOpenTurnAge in milliseconds.
const (
	CapSessionIDBytes Cap = iota + 1
	CapNamespaceBytes
	CapStepIDBytes
	CapRecordIDBytes
	CapEnvelopeBytes
	CapHeadBytes
	CapInlineBytes
	CapOfferHeadBytes
	CapOfferFieldBytes
	CapSegmentRecords
	CapParallelCalls
	CapOpenWaits
	CapOpenIntents
	CapOpenChildren
	CapLineageDepth
	CapInboxDepth
	CapConsumedOffers
	CapOpenTurnAgeMillis
	CapAgentNameBytes
	capEnd
)

var capTable = [capEnd]struct {
	name  string
	limit int64
}{
	CapSessionIDBytes:    {"session_id_bytes", MaxSessionIDBytes},
	CapNamespaceBytes:    {"namespace_bytes", MaxNamespaceBytes},
	CapStepIDBytes:       {"step_id_bytes", MaxStepIDBytes},
	CapRecordIDBytes:     {"record_id_bytes", MaxRecordIDBytes},
	CapEnvelopeBytes:     {"envelope_bytes", MaxEnvelopeBytes},
	CapHeadBytes:         {"head_bytes", MaxHeadBytes},
	CapInlineBytes:       {"inline_bytes", MaxInlineBytes},
	CapOfferHeadBytes:    {"offer_head_bytes", MaxOfferHeadBytes},
	CapOfferFieldBytes:   {"offer_field_bytes", MaxOfferFieldBytes},
	CapSegmentRecords:    {"segment_records", MaxSegmentRecords},
	CapParallelCalls:     {"parallel_calls", MaxParallelCalls},
	CapOpenWaits:         {"open_waits", MaxOpenWaits},
	CapOpenIntents:       {"open_intents", MaxOpenIntents},
	CapOpenChildren:      {"open_children", MaxOpenChildren},
	CapLineageDepth:      {"lineage_depth", MaxLineageDepth},
	CapInboxDepth:        {"inbox_depth", MaxInboxDepth},
	CapConsumedOffers:    {"consumed_offers", MaxConsumedOffers},
	CapOpenTurnAgeMillis: {"open_turn_age_ms", int64(MaxOpenTurnAge / time.Millisecond)},
	CapAgentNameBytes:    {"agent_name_bytes", MaxAgentNameBytes},
}

func (c Cap) valid() bool { return c > 0 && c < capEnd }

// String returns the cap's published name, such as "head_bytes".
func (c Cap) String() string {
	if !c.valid() {
		return "cap(" + strconv.Itoa(int(c)) + ")"
	}
	return capTable[c].name
}

// Limit returns the cap's hard limit; 0 for an unknown Cap. It is the
// matching Max constant: only a test of this module lowers a cap
// (internal/caphook), for that test alone.
func (c Cap) Limit() int64 {
	if !c.valid() {
		return 0
	}
	if n, ok := caphook.Limit(c); ok {
		return n
	}
	return capTable[c].limit
}

// Check returns a *CapError (matching ErrCap) if n is above the cap's
// limit, and nil otherwise. The limit itself is allowed.
func (c Cap) Check(n int64) error {
	if l := c.Limit(); n > l {
		return &CapError{Cap: c, Limit: l, Got: n}
	}
	return nil
}
