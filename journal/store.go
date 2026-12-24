package journal

import (
	"context"
	"encoding/json"
	"time"
)

// ReaderRange is the range of levels a claiming worker can read, on the
// one version scale. Claim refuses the session only when its
// min_reader is above Hi (session too new). A min_reader below Lo
// is claimable: a fresh session has min_reader 0. Lo is part of the claim
// as docs/journal-format.md §13 states it; the store judges Hi alone, and the worker decides
// what it can continue from the journal.
type ReaderRange struct {
	Lo, Hi Proto
}

// Lease is what Claim returns.
type Lease struct {
	// Token is opaque, with (nonce, epoch) inside: the nonce is the
	// session's nonce (LeaseState.Nonce), which the store mints at Create
	// and at Import, never the header's Gen. Every fenced call carries it;
	// the engine passes it back and never parses it.
	Token string
	// HeadSeq is the seq of the last record, 0 for an empty journal.
	HeadSeq uint64
	// HeadHash is the ChainHash of the head record's stored envelope, or
	// of the stored header for an empty journal: the next record's Prev.
	HeadHash string
	// Now is the store's clock at the claim. The engine uses it as `now`
	// for every time rule in the wake (J6): never the worker's clock.
	Now time.Time
	// Header is the session header. The engine needs its KeyRef (the salt)
	// and the store has no other way to read it back.
	Header Header
	// Epoch is the epoch this claim minted (as Stat reports it). It is
	// evidence, not a fence: a delete-and-recreate restarts epochs, so
	// lease loss is judged from Token and the store's fencing errors.
	Epoch uint64
	// Incarnation is the session's Stat.Incarnation (whose godoc states
	// its contract): the life of the key this lease was claimed in.
	Incarnation string
}

// AppendCond fences an Append: the writer's token and the head seq it read.
type AppendCond struct {
	Token string // from Lease.Token.
	After uint64 // the head seq the writer last saw.
}

// Batch is one Append: all-or-nothing on a transactional store.
type Batch struct {
	// Records to append, at least one. The writer sets everything but
	// Seq, Epoch, At and Prev, which the store sets.
	Records []Record
	// Consume names the inbox rows (InboxRow.Seq) this batch moves into the
	// journal. Each is consumed once, and only with this batch.
	Consume []uint64
	// MinReader raises the session's min_reader in the same transaction as
	// the first record that needs it (J8). It only rises; a lower value
	// changes nothing.
	MinReader Proto
	// Wake is the session's next wake time; zero, or a time at or before
	// millisecond 0 of the Unix epoch, means none (WakeTime). An append
	// that leaves work carries the store's last known now (J11). While
	// unconsumed rows remain, an earlier pending wake is kept.
	Wake time.Time
	// Reserve is the records the writer holds beyond this batch for what
	// its journal started and has not finished (an open turn's close,
	// each queued input's turn): what it may still append with no new
	// row. The store keeps the last one with the session (Stat.Reserve)
	// and judges every offer and append against it (Room,
	// CheckOfferRoom, CheckBatchRoom), so no row takes that room.
	Reserve int64
	// OpenTurn is the id of the turn the writer has open after this
	// batch, "" for none. The store keeps the last one with the session
	// (Stat.OpenTurn): only a cancel naming it is taken into the room
	// kept for a cancel (CancelRoom, CheckOfferRoom). At most
	// MaxOfferFieldBytes.
	OpenTurn string
}

// InboxMsg is a row offered to a session's inbox (J10). Its fields are
// copied into the journal by the writer, so Offer caps them.
type InboxMsg struct {
	// Kind is an open set naming what the row carries (a message, a
	// decision, a cancel, a tool result, ...).
	Kind string
	// DedupeKey is required. A repeated key returns the first row; the
	// same key with another Head or Payload is a conflict.
	DedupeKey string
	// From is the authenticated sender, such as the assignment id of a
	// late tool answer. weft's own API stamps it after the host has
	// verified the caller; it is never taken from the caller's Head or
	// Payload. The store keeps it as given.
	From string
	// Target names what the row answers: a step, a turn id, or "".
	Target string
	// Attempt is the attempt a tool result answers (J9), or 0.
	Attempt uint32
	// Head is plain, kind-specific facts: canonical JSON when set
	// (CheckOffer), otherwise opaque to the store.
	Head json.RawMessage
	// Payload is the row's content; opaque to the store.
	Payload []byte
}

// InboxRow is a stored inbox row.
type InboxRow struct {
	InboxMsg
	// Seq is assigned by the store: monotonic per session, in arrival
	// order, gaps allowed.
	Seq uint64
	// At is the store's clock when the row was offered.
	At time.Time
	// ConsumedBy is the seq of the first record of the batch that consumed
	// the row; 0 while unconsumed.
	ConsumedBy uint64
}

// StoredRecord is a record read back: decoded from Envelope, with Payload
// filled from the store's payload columns. Envelope is the canonical bytes
// exactly as stored (A2).
type StoredRecord struct {
	Record
	Envelope []byte
}

// Stat is a session's state without payloads.
type Stat struct {
	HeadSeq    uint64    // seq of the last record; 0 for an empty journal.
	HeadHash   string    // the next record's Prev (as Lease.HeadHash).
	Epoch      uint64    // last minted epoch.
	Gen        string    // the header's Gen.
	MinReader  Proto     // only rises (J8); 0 for a fresh session.
	Status     string    // StatusOpen, or StatusErased once Erase ran; quarantine adds others.
	Holder     string    // "" when released.
	LeaseUntil time.Time // zero when released.
	WakeAt     time.Time // zero when no wake is pending.
	Reserve    int64     // the last Batch.Reserve; Exported.Reserve after an import; 0 for a fresh session.
	OpenTurn   string    // the last Batch.OpenTurn; Exported.OpenTurn after an import; "" for a fresh session.
	// Incarnation names one life of the session key. It is opaque: a
	// reader only compares it. Its contract, which journaltest.Suite
	// checks (row incarnation):
	//   - it is non-empty;
	//   - every Create and every Import gives a new one, whatever Gen the
	//     header names, never one the key had before;
	//   - it stays the same for that life through Offer, Claim, Renew,
	//     Append, Release and Erase, until the session is deleted;
	//   - every handle and process on the store reads the same one;
	//   - Lease.Incarnation of a claim in that life equals it;
	//   - it reveals nothing of the lease token: it contains neither the
	//     token nor the session's nonce.
	// Two Stats with the same Incarnation, HeadSeq and HeadHash describe
	// the same journal; a Delete followed by an Import of other payload
	// bytes under the same key is told apart by it alone. A store may
	// keep its own id for a life; one that keeps the session's nonce
	// (LeaseState.Nonce) meets the contract with IncarnationOf, as
	// memstore and sqlitestore do.
	Incarnation string
	// InboxSeq is the Seq of the newest inbox row (InboxRow.Seq), 0 for a
	// session never offered a row: it rises with every accepted Offer, so
	// two offers within one millisecond of the store clock differ in Stat.
	// A repeated DedupeKey adds no row and leaves it as it was.
	InboxSeq uint64
}

// ListQuery selects the sessions List returns: one namespace, in byte
// order of id, starting after the id After (a page boundary), at most
// Limit sessions.
// Limit <= 0 means no limit. Parent, when set, keeps only the sessions
// whose header's lineage names it as their parent session (J12): a
// parent's children, found without a scan of the namespace. The store
// keeps the parent beside the session from Create or Import, so a child
// whose header a later build cannot read is still listed (Header nil).
type ListQuery struct {
	Namespace string
	Parent    string
	After     string
	Limit     int
}

// ListEntry is one session List returns. Every session in the page has
// one, readable or not, so an operator can find a session this build
// cannot read and Delete it.
type ListEntry struct {
	Key SessionKey
	// Format is the stored header's format; 0 when its bytes name none.
	Format int
	// Header is the decoded header, nil unless the session is readable:
	// format 8 and canonical bytes. Stat gives the reason it is not.
	Header *Header
}

// Store is the journal store (docs/journal-format.md §13). Every argument is plain data,
// so the same interface can serve a worker that reaches the store over
// HTTP. Every time rule uses the store's clock, never the caller's (J6).
// Stores keep envelope and header bytes as written and acknowledge a write
// only when it is durable.
//
// Every method that names a session refuses a missing one with ErrNotFound,
// except Delete. Every method that reads one session's stored header
// (Stat, Read, Claim, Offer) refuses a session whose header is not format
// 8 with a *FormatError (format 7 is not migrated); List
// reports it instead. A read path checks only the format and the canonical bytes,
// never Header.Validate, which only Create and Import run: a stored format-8 header
// stays readable when a later build tightens an id cap or charset or meets
// an id_scheme it does not mint (reading never expires inside format
// 8; J1: readers compare stored strings, never re-mint). Errors match their
// sentinel or type through errors.Is and errors.As, and a store returns a
// journal error (Errorf) as it is, with no text of its own around it.
type Store interface {
	// Create stores h, minting Gen if it is empty, and returns the stored
	// header, decoded from its stored bytes as List returns it (ext values
	// canonical). It refuses a header that fails Header.Validate with that
	// error (*FormatError for a format other than 8), and a taken
	// (namespace, id) with ErrExists.
	Create(ctx context.Context, h Header) (Header, error)
	// Import creates the session x describes and stores its header bytes
	// and each record's envelope bytes exactly as given, with each payload
	// beside its envelope: seq, epoch, at and prev are kept, never
	// stamped. It is the only way to write the fields the store otherwise
	// sets (J16). It checks x first (CheckImport):
	// header bytes of format 8, read before anything else, so another
	// format is a *FormatError whatever else the header holds, in
	// canonical form (ErrNotCanonical), that pass Header.Validate and
	// name a Gen (ErrCorrupt); envelopes in canonical form (ErrNotCanonical) with
	// seq dense from 1, each prev the ChainHash of the previous stored
	// envelope and the first the header's, record ids unique, epochs at
	// least 1 and non-decreasing, and every at set (ErrCorrupt); each record passing Record.Validate, and envelopes and
	// the record count within their caps (*CapError); an erasure record
	// only as the last record, with no payload present before it
	// (ErrCorrupt). A taken (namespace,
	// id) is ErrExists. The session's min_reader is x.MinReader, its epoch
	// counter the highest imported epoch, so a later Claim mints above it;
	// it is released, with no wake and an empty inbox; an export that ends
	// in an erasure record imports erased (StatusErased); its reserve is
	// x.Reserve (Stat.Reserve), refused if negative or above
	// MaxSegmentRecords less the record count, and its open turn
	// x.OpenTurn (Stat.OpenTurn), refused over MaxOfferFieldBytes
	// (CheckImport). A store cannot fold the records, so it trusts both:
	// they must come from Export (a writer that finds them not matching
	// its fold corrects them before anything else, if the segment has
	// room). All-or-nothing: a
	// refused import writes nothing. It returns the decoded header.
	Import(ctx context.Context, x Exported) (Header, error)
	// Stat returns the session's state without payloads.
	Stat(ctx context.Context, k SessionKey) (Stat, error)
	// Read returns up to limit records after seq `after`, in seq order;
	// limit <= 0 means no limit. Envelope bytes come back exactly as
	// stored; bytes that are not canonical fail with ErrNotCanonical.
	Read(ctx context.Context, k SessionKey, after uint64, limit int) ([]StoredRecord, error)
	// Claim mints a new epoch for holder (an assignment id) with a lease of
	// ttl on the store clock. It is refused while any lease is live, for
	// every holder including the same one, until it expires (ErrLeaseHeld),
	// when the session's min_reader is above r.Hi (ErrSessionTooNew), and
	// on an erased session (ErrErased).
	// An empty holder or a ttl under a millisecond (the store clock's
	// resolution) is ErrBadClaim: either lease would read as released or
	// expired at once. So is a holder that is not valid UTF-8 or is longer
	// than MaxSessionIDBytes. A refused claim changes nothing.
	Claim(ctx context.Context, k SessionKey, holder string, ttl time.Duration, r ReaderRange) (Lease, error)
	// Renew extends the lease to now+ttl on the store clock and returns
	// that now and the new expiry. A ttl under a millisecond is
	// ErrBadClaim, as for Claim, and changes nothing. It fails with
	// ErrFenced unless token is the current, live lease: a token of an
	// older epoch or another gen (delete-then-recreate), a released lease
	// and an expired one are all fenced.
	Renew(ctx context.Context, k SessionKey, token string, ttl time.Duration) (now, until time.Time, err error)
	// Append checks, in order: a repeat, a conflict, the token, `after`.
	// A repeat (every record id stored with the same writer-side envelope:
	// all but Seq, Epoch, At and Prev, head included; stored by one
	// earlier batch, in the same order) returns the stored seqs and At and
	// ignores the batch's Consume, MinReader and Wake. Some ids stored,
	// one stored with other content, or ids stored by several batches or
	// in another order, is ErrConflict.
	// Then an erased session is ErrErased; a token that is not the
	// current, live lease is ErrFenced, even with no new claim; an `after` other than the head seq is
	// ErrStaleSeq. A batch with no records is ErrEmptyBatch; a record that
	// fails Record.Validate fails with its error, and an erasure record
	// (KindErasure, written only by Erase) is ErrBadRecord; a canonical envelope
	// over MaxEnvelopeBytes is a *CapError; consuming a row that is missing
	// or already consumed is ErrConflict; a negative Reserve is
	// ErrBadRecord, and a batch that raises the session's Room.Used past
	// MaxSegmentRecords (its head, its Reserve and the room its unconsumed
	// rows hold once it consumed its rows) is a segment_records *CapError
	// (CheckBatchRoom). The store keeps Reserve and OpenTurn with the
	// session. The store sets Seq (dense from
	// 1), Epoch, At and Prev, and returns the seqs and the batch's At,
	// which every record of the batch shares; head durations count from
	// it. A refused append writes nothing.
	Append(ctx context.Context, k SessionKey, c AppendCond, b Batch) ([]uint64, time.Time, error)
	// Release ends the lease and sets the next wake time in the same
	// transaction; a zero wake, or one at or before millisecond 0 of the
	// Unix epoch, clears it (WakeTime). The releasing writer always
	// states it: a wait's deadline, or now while work remains. It fails
	// with ErrFenced as Renew does, and with ErrInboxNotEmpty while any
	// inbox row is unconsumed, including one offered after the writer's
	// last Inbox read; a refused release changes nothing. Release and
	// Offer serialize on the session.
	Release(ctx context.Context, k SessionKey, token string, wake time.Time) error
	// Offer adds m to the session's inbox and sets the session's wake time
	// to the store's now, in one transaction. It is unfenced: it needs no
	// lease and works under anyone's. Only weft calls it: weft's API stamps
	// m.From, and a host that accepts remote callers verifies them first.
	// It enforces its own caps, smaller than a record's, so one row cannot
	// wedge a session (J10): Head within MaxOfferHeadBytes, Payload within
	// MaxInlineBytes, each string field within MaxOfferFieldBytes
	// (*CapError). A missing DedupeKey, a string field that is not valid
	// UTF-8, or a non-empty Head that is not canonical JSON is
	// ErrBadOffer. A repeated DedupeKey returns the first row as stored,
	// every field the first offer set (From, Target, Attempt, Head,
	// Payload) and Seq, At and ConsumedBy as they stand, whatever the
	// repeat carried: weft compares the returned row's Target and Attempt
	// with its own to tell a retry from a reused key. The same key with
	// another Head or Payload is ErrConflict. A session
	// whose header is not format 8 is refused with *FormatError, so it
	// never becomes due; a session too new for this build's readers is
	// not refused, since a newer worker may claim it. A refused offer
	// writes nothing. An erased session refuses every offer, a repeated
	// key included, with ErrErased. A new row is refused with a
	// segment_records *CapError unless the session's segment has room
	// left to consume it beyond its head, its reserve and its unconsumed
	// rows, and for any row but a cancel of the open turn (Stat.OpenTurn)
	// the record kept for a cancel (CheckOfferRoom).
	Offer(ctx context.Context, k SessionKey, m InboxMsg) (InboxRow, error)
	// Inbox returns up to limit unconsumed rows in arrival order; limit
	// <= 0 means no limit.
	Inbox(ctx context.Context, k SessionKey, limit int) ([]InboxRow, error)
	// Erase erases the session: in one write it
	// appends r, the erasure record, after the head (the store sets Seq,
	// Epoch, At and Prev, as for Append; the epoch is ErasureEpoch of the
	// session's, so a never-claimed session's export still imports),
	// marks the payload of every
	// earlier record erased (ErasedPayload: no bytes, no blob), and drops
	// the Head and Payload of every inbox row the session keeps, consumed
	// rows (kept for dedupe) and unconsumed ones alike. Envelope and head
	// bytes are left as stored: payloads are outside the chain (J5, J7),
	// so it still holds. It ends any lease and clears the wake; the
	// session is then closed for writes (ErrErased) and Stat reports
	// StatusErased. Erase is unfenced, as Delete is: an operator erases
	// without a claim, and a live writer's next call is refused. It
	// returns the record's seq and At. r must pass CheckErasure, and an
	// id a stored record holds is ErrConflict (CheckErasureID). An
	// erased session is ErrErased, so a retry after an unknown outcome
	// reads ErrErased once the first call took effect. A refused erase
	// writes nothing. The bytes of what it removed may outlive it in a
	// store's files; a store says so in its own docs (sqlitestore: in the
	// write-ahead log, reported with ErrErasureIncomplete, from a repeat
	// too until they are gone; and in unused space of the database file
	// until a VACUUM, which nothing reports).
	Erase(ctx context.Context, k SessionKey, r Record) (uint64, time.Time, error)
	// Delete removes the session with its records and inbox rows. A missing
	// session is not an error. A session created again under the same key
	// gets a new nonce, whatever Gen its header carries, so a token
	// of the deleted one is fenced. Its bytes may outlive it as Erase's do.
	Delete(ctx context.Context, k SessionKey) error
	// List returns an entry for every session q selects, and no total
	// count. A session it cannot read is listed with its key and format
	// and no header; it never fails the call.
	List(ctx context.Context, q ListQuery) ([]ListEntry, error)
	// Wakes returns the store's wake index, or nil if it has none. A store
	// without one can be read and written, not served: thread.NewWorker
	// refuses it.
	Wakes() Wakes
}

// Wakes is the wake index of a store, which a Worker needs: an outbox
// the host feeds its queue from.
type Wakes interface {
	// Due returns the sessions whose wake time is at or before `before`
	// and whose lease is not live on the store clock, in no particular
	// order: a session whose writer died becomes due once its lease
	// lapses. It is a read.
	Due(ctx context.Context, before time.Time) ([]SessionKey, error)
}
