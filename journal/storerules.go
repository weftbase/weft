package journal

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

// The rules below are the parts of a Store's contract that every
// store applies the same way, whatever it keeps its state in.

// NewNonce returns 16 random bytes in hex. A store mints a header's
// missing Gen with it, and the nonce of every Create and Import
// (LeaseState.Nonce).
func NewNonce() (string, error) {
	var b [16]byte
	if _, err := rand.Read(b[:]); err != nil {
		return "", fmt.Errorf("journal: random source: %w", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// incarnationDomain separates IncarnationOf's digest from every other
// hash of the same nonce.
const incarnationDomain = "weft.incarnation.v1\x00"

// IncarnationOf returns, for a session whose nonce (LeaseState.Nonce,
// minted at Create and at Import) is nonce, a value that meets the
// contract of Stat.Incarnation: the first 16 bytes, in hex, of SHA-256
// over a domain tag and the nonce. It is how a store that keeps the
// session's nonce fills Stat.Incarnation and Lease.Incarnation (memstore
// and sqlitestore do); a store with its own id for a life of the key may
// use that instead. The nonce is part of every lease token, so a store
// never shows it; the digest names the same life of the key and reveals
// nothing of the token.
func IncarnationOf(nonce string) string {
	d := sha256.Sum256([]byte(incarnationDomain + nonce))
	return hex.EncodeToString(d[:16])
}

// ContextErr is the error of a store call whose ctx is done: prefix, the
// store's bare name ("memstore"), before the context's error; nil while
// ctx is live. Every method of every store checks it first, before it
// judges its arguments or reads or changes anything, so a canceled call
// is refused the same way whatever its arguments.
func ContextErr(ctx context.Context, prefix string) error {
	if err := ctx.Err(); err != nil {
		return fmt.Errorf("%s: %w", prefix, err)
	}
	return nil
}

// LeaseToken returns the opaque writer token of a lease: the session's
// nonce and the epoch joined, the token of docs/journal-format.md §11.
// Only a store builds or reads it; the engine passes it back unread.
func LeaseToken(nonce string, epoch uint64) string {
	return nonce + "." + strconv.FormatUint(epoch, 10)
}

// parseLeaseToken splits a token LeaseToken built; ok is false for any
// other string.
func parseLeaseToken(tok string) (nonce string, epoch uint64, ok bool) {
	i := strings.LastIndexByte(tok, '.')
	if i <= 0 {
		return "", 0, false
	}
	e, err := strconv.ParseUint(tok[i+1:], 10, 64)
	if err != nil {
		return "", 0, false
	}
	return tok[:i], e, true
}

// LeaseState is the part of a session's state that fences a writer.
type LeaseState struct {
	// Nonce is minted by the store at every Create and Import (NewNonce) and kept
	// with the session; it is never the header's Gen, which a caller may
	// supply and a re-import repeats. A session deleted and created again
	// under the same key, with the same header, gets a new one, so a token
	// of the deleted session is fenced.
	Nonce  string
	Epoch  uint64    // the last minted epoch.
	Holder string    // "" when released.
	Until  time.Time // the lease's expiry on the store clock.
}

// Fence checks that tok is the session's current, live lease at now (the
// store clock). A malformed token, a token of another create
// (delete-then-recreate), an older epoch, a released lease and an expired
// one are all ErrFenced.
func (l LeaseState) Fence(tok string, now time.Time) error {
	nonce, epoch, ok := parseLeaseToken(tok)
	switch {
	case !ok:
		return Errorf(ErrFenced, "malformed token")
	case nonce != l.Nonce:
		return Errorf(ErrFenced, "token of another create of the session")
	case epoch != l.Epoch:
		return Errorf(ErrFenced, "epoch %d, current %d", epoch, l.Epoch)
	case l.Holder == "":
		return Errorf(ErrFenced, "lease released")
	case !l.Until.After(CanonicalTime(now)):
		return Errorf(ErrFenced, "lease expired")
	}
	return nil
}

// CheckClaim applies Claim's own rules to its arguments: an empty
// holder, a holder that is not valid UTF-8, a holder longer than
// MaxSessionIDBytes, or a ttl CheckTTL refuses is ErrBadClaim. The holder
// is an assignment id, so it reuses the session id's cap rather than
// publish a cap of its own; every store keeps it as given.
func CheckClaim(holder string, ttl time.Duration) error {
	switch {
	case holder == "":
		return Errorf(ErrBadClaim, "empty holder")
	case !utf8.ValidString(holder):
		return Errorf(ErrBadClaim, "holder is not valid UTF-8")
	case len(holder) > MaxSessionIDBytes:
		return Errorf(ErrBadClaim, "holder of %d bytes, over %d", len(holder), MaxSessionIDBytes)
	}
	return CheckTTL(ttl)
}

// CheckTTL applies the lease ttl rule of Claim and Renew: a ttl under a
// millisecond (the store clock's resolution) is ErrBadClaim, since the
// lease would read as expired at once.
func CheckTTL(ttl time.Duration) error {
	if ttl < time.Millisecond {
		return Errorf(ErrBadClaim, "ttl %s under 1ms", ttl)
	}
	return nil
}

// writerEnvelope is the canonical envelope of r without the fields the
// store sets (Seq, Epoch, At, Prev, End): what a repeated Append must
// match, record by record, to be a repeat (W6).
func writerEnvelope(r Record) ([]byte, error) {
	r.Seq, r.Epoch, r.At, r.Prev, r.End = 0, 0, time.Time{}, "", false
	return CanonicalEnvelope(r)
}

// CheckOffer applies Offer's own rules to m before the store reads
// anything (J10): a missing DedupeKey, a string field that is not valid
// UTF-8, or a non-empty Head that is not canonical JSON (Canonicalize,
// as a record's head) is ErrBadOffer; Payload over MaxInlineBytes,
// Head over MaxOfferHeadBytes or a string field over MaxOfferFieldBytes
// is a *CapError. An empty Head is allowed.
func CheckOffer(m InboxMsg) error {
	if m.DedupeKey == "" {
		return Errorf(ErrBadOffer, "no dedupe key")
	}
	if err := CapInlineBytes.Check(int64(len(m.Payload))); err != nil {
		return Errorf(err, "offer payload")
	}
	if err := CapOfferHeadBytes.Check(int64(len(m.Head))); err != nil {
		return Errorf(err, "offer head")
	}
	if len(m.Head) > 0 {
		if c, err := Canonicalize(m.Head); err != nil || !bytes.Equal(c, m.Head) {
			return Errorf(ErrBadOffer, "head is not canonical JSON")
		}
	}
	for _, f := range []string{m.Kind, m.DedupeKey, m.From, m.Target} {
		if err := CapOfferFieldBytes.Check(int64(len(f))); err != nil {
			return Errorf(err, "offer field")
		}
		if !utf8.ValidString(f) {
			return Errorf(ErrBadOffer, "string field is not valid UTF-8")
		}
	}
	return nil
}

// WakeTime is the wake a store keeps for a wake w a writer states
// (Release, Batch.Wake): w in canonical form, or the zero time, no wake,
// when w is zero or at or before millisecond 0 of the Unix epoch. Every
// store applies this one rule, so no store keeps a wake another reads as
// none.
func WakeTime(w time.Time) time.Time {
	if w.IsZero() || MS(w) <= 0 {
		return time.Time{}
	}
	return CanonicalTime(w)
}

// NextWake is the session's wake time after an Append: the batch's wake
// (WakeTime), except that while unconsumed rows remain (open) an earlier
// pending wake is kept, so an offer's wake is never lost. A zero time
// means no wake, as an argument and as the result.
func NextWake(pending, batch time.Time, open bool) time.Time {
	w := WakeTime(batch)
	if open && !pending.IsZero() && (w.IsZero() || pending.Before(w)) {
		return pending
	}
	return w
}

// MS is t in milliseconds since the Unix epoch: the form a store keeps
// its clock's times in.
func MS(t time.Time) int64 { return t.UnixMilli() }

// FromMS is the UTC time of v milliseconds since the Unix epoch; 0 is the
// zero time (no time), as a store keeps it.
func FromMS(v int64) time.Time {
	if v == 0 {
		return time.Time{}
	}
	return time.UnixMilli(v).UTC()
}

// ListEntryOf is the entry List returns for session k with stored header
// bytes hb: its key and format always (0 when hb names none), its header
// only when it is readable (DecodeStoredHeader).
func ListEntryOf(k SessionKey, hb []byte) ListEntry {
	if h, err := DecodeStoredHeader(hb); err == nil {
		return ListEntry{Key: k, Format: h.Format, Header: &h}
	}
	f, _ := headerFormat(hb)
	return ListEntry{Key: k, Format: f}
}

// PrepareBatch applies Append's checks of the records alone, before the
// store reads anything: no records is ErrEmptyBatch, a record that fails
// Record.Validate fails with its error, an erasure record is
// ErrBadRecord (only Erase writes one), and one id twice is ErrConflict.
// It returns each record's writerEnvelope, for JudgeRepeat.
func PrepareBatch(rs []Record) ([][]byte, error) {
	if len(rs) == 0 {
		return nil, ErrEmptyBatch
	}
	writer := make([][]byte, len(rs))
	seen := make(map[string]bool, len(rs))
	for i, r := range rs {
		if err := r.Validate(); err != nil {
			return nil, Errorf(err, "record %d", i)
		}
		if r.Kind == KindErasure {
			return nil, Errorf(ErrBadRecord, "record %d: an erasure record is written only by Erase", i)
		}
		if seen[r.ID] {
			return nil, Errorf(ErrConflict, "record id %q twice in one batch", r.ID)
		}
		seen[r.ID] = true
		var err error
		if writer[i], err = writerEnvelope(r); err != nil {
			return nil, Errorf(err, "record %d", i)
		}
	}
	return writer, nil
}

// JudgeRepeat judges a batch against the records already stored under its
// ids (W6). stored returns the seq and stored envelope bytes of the record
// with an id, ok false when there is none. With none stored it returns nil
// seqs. With every id stored under the same writer-side envelope (writer,
// from PrepareBatch), at contiguous seqs in batch order sharing one At
// (as one earlier batch stored them), it returns the stored seqs and that
// At, a repeat. Anything else is ErrConflict: some ids stored, one with
// other content, or ids stored by more than one batch or in another
// order, whose records share no one At to return.
func JudgeRepeat(rs []Record, writer [][]byte, stored func(id string) (seq uint64, env []byte, ok bool)) ([]uint64, time.Time, error) {
	found := 0
	seqs := make([]uint64, len(rs))
	ats := make([]time.Time, len(rs))
	for i, r := range rs {
		seq, env, ok := stored(r.ID)
		if !ok {
			continue
		}
		sr, err := DecodeEnvelope(env)
		if err != nil {
			return nil, time.Time{}, Errorf(err, "stored record %q", r.ID)
		}
		we, err := writerEnvelope(sr)
		if err != nil {
			return nil, time.Time{}, Errorf(err, "stored record %q", r.ID)
		}
		if !bytes.Equal(we, writer[i]) {
			return nil, time.Time{}, Errorf(ErrConflict, "record %q stored with other content", r.ID)
		}
		found++
		seqs[i], ats[i] = seq, sr.At
	}
	switch found {
	case 0:
		return nil, time.Time{}, nil
	case len(rs):
	default:
		return nil, time.Time{}, Errorf(ErrConflict, "%d of %d record ids already stored", found, len(rs))
	}
	for i := 1; i < len(rs); i++ {
		if seqs[i] != seqs[i-1]+1 || !ats[i].Equal(ats[0]) {
			return nil, time.Time{}, Errorf(ErrConflict, "record ids stored at seqs %v, not as one batch in this order", seqs)
		}
	}
	return seqs, ats[0], nil
}

// SealBatch sets the fields the store owns on a batch appended after head
// (whose hash is prev) under epoch at the store time at: dense seqs from
// head+1, the epoch, at, each Prev, and the append boundary (End) on the
// last record only, whatever the writer set. It returns each record's
// canonical envelope and the hash of the last, the session's new head
// hash. A batch that takes the session past MaxSegmentRecords, or an
// envelope over MaxEnvelopeBytes, is a *CapError.
func SealBatch(rs []Record, head, epoch uint64, at time.Time, prev string) ([][]byte, string, error) {
	if err := CapSegmentRecords.Check(int64(head) + int64(len(rs))); err != nil {
		return nil, "", err
	}
	envs := make([][]byte, len(rs))
	for i, r := range rs {
		r.Seq, r.Epoch, r.At, r.Prev, r.End = head+uint64(i)+1, epoch, at, prev, i == len(rs)-1
		env, err := CanonicalEnvelope(r)
		if err != nil {
			return nil, "", Errorf(err, "record %q", r.ID)
		}
		if err := CapEnvelopeBytes.Check(int64(len(env))); err != nil {
			return nil, "", Errorf(err, "record %q", r.ID)
		}
		envs[i] = env
		prev = ChainHash(env)
	}
	return envs, prev, nil
}

// CheckConsume applies Append's consume rule: a row named twice, or one
// that open reports missing or already consumed, is ErrConflict.
func CheckConsume(consume []uint64, open func(iseq uint64) bool) error {
	named := make(map[uint64]bool, len(consume))
	for _, iseq := range consume {
		if named[iseq] {
			return Errorf(ErrConflict, "inbox row %d named twice in one batch", iseq)
		}
		if !open(iseq) {
			return Errorf(ErrConflict, "inbox row %d missing or already consumed", iseq)
		}
		named[iseq] = true
	}
	return nil
}

// CheckedImport is what CheckImport found in an export: what a store
// needs to keep beside the bytes it imports.
type CheckedImport struct {
	// Header is the decoded header.
	Header Header
	// IDs holds each record's id, in seq order.
	IDs []string
	// HeadHash is the session's head hash after the import: the
	// ChainHash of the last envelope, or of the header with no records.
	HeadHash string
	// Epoch is the highest epoch among the records, 0 with none: the
	// session's epoch counter, so a later Claim mints above it.
	Epoch uint64
	// Erased reports that the last record is an erasure record: the
	// session imports erased (StatusErased).
	Erased bool
}

// CheckImport applies Import's checks to x before the store reads
// anything (Store.Import): header bytes of format 8, read first so
// another format is a *FormatError whatever else the header holds
// (DecodeStoredHeader), in canonical form (ErrNotCanonical), that pass
// Header.Validate and name a Gen (ErrCorrupt);
// at most MaxSegmentRecords records, with x.Reserve, never negative
// (ErrCorrupt), fitting beside them (*CapError); an open turn id within
// MaxOfferFieldBytes (*CapError); each envelope in
// canonical form (ErrNotCanonical) and within MaxEnvelopeBytes
// (*CapError), at seq i+1, with the previous envelope's ChainHash (the
// header's for the first) as prev, a record id no earlier record holds,
// an epoch of at least 1 and no lower than the previous record's, and an
// at (ErrCorrupt: Append writes nothing else; the canonical form already
// holds at to whole milliseconds); each record, with its payload, passing
// Record.Validate; and an erasure record only as the last record, with
// no payload present before it (ErrCorrupt: Erase writes nothing else). A store's unique keys (seq, record id) then hold, so
// no store error from a constraint escapes Import.
func CheckImport(x Exported) (CheckedImport, error) {
	h, err := DecodeStoredHeader(x.Header)
	if err != nil {
		return CheckedImport{}, Errorf(err, "import header")
	}
	if err := h.Validate(); err != nil {
		return CheckedImport{}, err
	}
	if h.Gen == "" {
		return CheckedImport{}, Errorf(ErrCorrupt, "import header has no gen")
	}
	if err := CapSegmentRecords.Check(int64(len(x.Records))); err != nil {
		return CheckedImport{}, Errorf(err, "import")
	}
	if x.Reserve < 0 {
		return CheckedImport{}, Errorf(ErrCorrupt, "import reserve %d", x.Reserve)
	}
	if err := CapSegmentRecords.Check(int64(len(x.Records)) + x.Reserve); err != nil {
		return CheckedImport{}, Errorf(err, "import of %d records holding %d more", len(x.Records), x.Reserve)
	}
	if err := CapOfferFieldBytes.Check(int64(len(x.OpenTurn))); err != nil {
		return CheckedImport{}, Errorf(err, "import open turn")
	}
	c := CheckedImport{Header: h, IDs: make([]string, len(x.Records)), HeadHash: ChainHash(x.Header)}
	seen := make(map[string]bool, len(x.Records))
	for i, xr := range x.Records {
		seq := uint64(i) + 1
		if err := CapEnvelopeBytes.Check(int64(len(xr.Envelope))); err != nil {
			return CheckedImport{}, Errorf(err, "import record %d", seq)
		}
		r, err := DecodeEnvelope(xr.Envelope)
		if err != nil {
			return CheckedImport{}, Errorf(err, "import record %d", seq)
		}
		switch {
		case r.Seq != seq:
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d holds seq %d", seq, r.Seq)
		case r.Prev != c.HeadHash:
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d: prev %s, want %s", seq, r.Prev, c.HeadHash)
		case seen[r.ID]:
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d: id %q held by an earlier record", seq, r.ID)
		case r.Epoch == 0:
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d has no epoch", seq)
		case r.Epoch < c.Epoch:
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d: epoch %d below an earlier record's %d", seq, r.Epoch, c.Epoch)
		case r.At.IsZero():
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d has no at", seq)
		}
		r.Payload = xr.Payload
		if err := r.Validate(); err != nil {
			return CheckedImport{}, Errorf(err, "import record %d", seq)
		}
		if c.Erased {
			return CheckedImport{}, Errorf(ErrCorrupt, "import record %d follows the erasure record", seq)
		}
		c.Erased = r.Kind == KindErasure
		seen[r.ID] = true
		c.IDs[i] = r.ID
		c.HeadHash = ChainHash(xr.Envelope)
		c.Epoch = max(c.Epoch, r.Epoch)
	}
	if c.Erased {
		for i, xr := range x.Records {
			if p := xr.Payload; p.Inline != nil || p.Blob != "" || p.Size != 0 || (p.State != "" && p.State != PayloadErased) {
				return CheckedImport{}, Errorf(ErrCorrupt, "import record %d: payload present before the erasure record", i+1)
			}
		}
	}
	return c, nil
}

// CheckErasure applies Erase's checks of its record before the store
// reads anything: r passes Record.Validate (its error), and is an erasure
// record (KindErasure) with no step, no commit and no payload
// (ErrBadRecord).
func CheckErasure(r Record) error {
	if err := r.Validate(); err != nil {
		return Errorf(err, "erasure record")
	}
	switch {
	case r.Kind != KindErasure:
		return Errorf(ErrBadRecord, "erasure record %q has kind %q", r.ID, r.Kind)
	case r.Step != "":
		return Errorf(ErrBadRecord, "erasure record %q names step %q", r.ID, r.Step)
	case r.Commit != "" || r.Payload.State != "" || r.Payload.Inline != nil || r.Payload.Blob != "" || r.Payload.Size != 0:
		return Errorf(ErrBadRecord, "erasure record %q carries a payload", r.ID)
	}
	return nil
}

// CheckErasureID applies Erase's id rule once the store has looked up
// r.ID: taken, a stored record already holds the id, is ErrConflict. An
// erasure record is never a repeat (a second Erase is ErrErased), so no
// stored record may share its id, and a store's unique id key never
// refuses the write.
func CheckErasureID(id string, taken bool) error {
	if taken {
		return Errorf(ErrConflict, "erasure record id %q already stored", id)
	}
	return nil
}

// ErasureEpoch is the epoch Erase seals its record with, and keeps as the
// session's epoch counter, for a session whose counter is epoch: epoch,
// or 1 when no Claim ever ran (epoch 0), since every record holds an
// epoch of at least 1 (CheckImport) and an erased session is never
// claimed again, so no later epoch can fall below it.
func ErasureEpoch(epoch uint64) uint64 { return max(epoch, 1) }

// ErasedPayload is p as Erase leaves it: state erased with its codec and
// key_ref, no size, no bytes and no blob. A record with no payload (the
// zero PayloadRef) keeps none.
func ErasedPayload(p PayloadRef) PayloadRef {
	if p.State == "" && p.Inline == nil && p.Blob == "" && p.Size == 0 {
		return p
	}
	return PayloadRef{State: PayloadErased, Codec: p.Codec, KeyRef: p.KeyRef}
}
