// Package memstore is the in-memory journal store: a journal.Store with
// real transactions for tests and single-process use. Its state lives in
// the process and is lost on exit.
//
// Every mutating method checks everything first and then applies its
// change whole, under the session's lock, so a refused call writes
// nothing (an Append batch that fails at its last record leaves no record
// of the batch). Offer and Release serialize on that lock. Calls on
// different sessions run in parallel.
//
// It keeps the canonical envelope and header bytes it built at write
// time and never re-encodes them on read. Everything it returns is a copy,
// and it copies what it is given, so no caller can change its state.
package memstore

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/weftbase/weft/journal"
)

// Store is the in-memory journal store. It implements journal.Store and
// journal.Wakes. The zero value is not usable; call New.
type Store struct {
	now func() time.Time

	mu       sync.RWMutex // guards sessions; taken before a session's mu, never after
	sessions map[journal.SessionKey]*session
}

var (
	_ journal.Store = (*Store)(nil)
	_ journal.Wakes = (*Store)(nil)
)

// New returns an empty store. now is the store clock: every time rule
// uses it (J6), truncated to the canonical millisecond.
func New(now func() time.Time) *Store {
	return &Store{now: now, sessions: map[journal.SessionKey]*session{}}
}

// session is one session's state. header, gen and nonce are set at
// Create or Import and never change, so they are read without mu; every other field is guarded by mu.
type session struct {
	header []byte // canonical header bytes as stored
	gen    string // the header's Gen
	nonce  string // minted at Create and Import; lease tokens carry it
	parent string // the header's lineage parent session; "": none (List's Parent)

	mu         sync.Mutex
	readable   string // the header bytes checkHeader last accepted
	minReader  journal.Proto
	epoch      uint64
	holder     string
	leaseUntil time.Time
	wakeAt     time.Time
	headHash   string
	records    []stored          // records[i] has seq i+1
	byID       map[string]uint64 // record id -> seq
	inbox      []*journal.InboxRow
	dedupe     map[string]uint64 // dedupe key -> inbox seq
	unconsumed int
	inboxFrom  int    // every row of inbox before it is consumed
	held       int64  // journal.OfferRoom summed over the unconsumed rows
	reserve    int64  // the last journal.Batch.Reserve
	openTurn   string // the last journal.Batch.OpenTurn
	erased     bool   // Erase ran: closed for writes
}

// room is what the session's segment holds (journal.Room).
func (ss *session) room() journal.Room {
	return journal.Room{Head: uint64(len(ss.records)), Reserve: ss.reserve, Held: ss.held, OpenTurn: ss.openTurn}
}

// stored is one record: its canonical envelope bytes and its payload.
type stored struct {
	env     []byte
	payload journal.PayloadRef
}

// clock is the store's now in canonical form.
func (s *Store) clock() time.Time { return journal.CanonicalTime(s.now()) }

func notFound(k journal.SessionKey) error {
	return journal.Errorf(journal.ErrNotFound, "%q/%q", k.Namespace, k.ID)
}

// lock returns k's session with its mu held, or ErrNotFound. A call that
// found the session just before a Delete works on the deleted state: it
// reads as having run before the Delete.
func (s *Store) lock(k journal.SessionKey) (*session, error) {
	s.mu.RLock()
	ss := s.sessions[k]
	s.mu.RUnlock()
	if ss == nil {
		return nil, notFound(k)
	}
	ss.mu.Lock()
	return ss, nil
}

// readHeader decodes stored header bytes and refuses one this build
// cannot read: a format other than 8 is a *journal.FormatError. It checks
// the format and the canonical bytes only, never Header.Validate, which
// only Create and Import run (J1). Claim reads the header with it; Stat,
// Read, Offer and Erase only judge it (checkHeader).
func readHeader(hb []byte) (journal.Header, error) {
	h, err := journal.DecodeStoredHeader(hb)
	if err != nil {
		return journal.Header{}, fmt.Errorf("memstore: decode header: %w", err)
	}
	return h, nil
}

// checkHeader is readHeader for a call that uses nothing of the header. It
// decodes the same bytes once: it keeps a copy of the bytes it accepted,
// and any others are judged anew.
func (ss *session) checkHeader() error {
	if ss.readable != "" && ss.readable == string(ss.header) {
		return nil
	}
	if _, err := readHeader(ss.header); err != nil {
		return err
	}
	ss.readable = string(ss.header)
	return nil
}

// fence checks that tok is the session's current, live lease at now
// (journal.LeaseState.Fence).
func (ss *session) fence(tok string, now time.Time) error {
	return journal.LeaseState{Nonce: ss.nonce, Epoch: ss.epoch, Holder: ss.holder, Until: ss.leaseUntil}.Fence(tok, now)
}

// Create implements journal.Store.
func (s *Store) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return h, err
	}
	if err := h.Validate(); err != nil {
		return h, err
	}
	if h.Gen == "" {
		gen, err := journal.NewNonce()
		if err != nil {
			return h, err
		}
		h.Gen = gen
	}
	nonce, err := journal.NewNonce()
	if err != nil {
		return h, err
	}
	hb, err := journal.CanonicalHeader(h)
	if err != nil {
		return h, err
	}
	stored, err := journal.DecodeHeader(hb) // what Stat and List return
	if err != nil {
		return h, err
	}
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions[k] != nil {
		return h, journal.Errorf(journal.ErrExists, "%q/%q", k.Namespace, k.ID)
	}
	s.sessions[k] = &session{header: hb, gen: h.Gen, nonce: nonce, parent: stored.ParentSession(), headHash: journal.ChainHash(hb),
		byID: map[string]uint64{}, dedupe: map[string]uint64{}}
	return stored, nil
}

// Import implements journal.Store.
func (s *Store) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return journal.Header{}, err
	}
	c, err := journal.CheckImport(x)
	if err != nil {
		return journal.Header{}, err
	}
	nonce, err := journal.NewNonce()
	if err != nil {
		return journal.Header{}, err
	}
	ss := &session{header: bytes.Clone(x.Header), gen: c.Header.Gen, nonce: nonce, parent: c.Header.ParentSession(), minReader: x.MinReader, reserve: x.Reserve, openTurn: x.OpenTurn,
		epoch: c.Epoch, headHash: c.HeadHash, erased: c.Erased, records: make([]stored, len(x.Records)),
		byID: make(map[string]uint64, len(x.Records)), dedupe: map[string]uint64{}}
	for i, xr := range x.Records {
		p := xr.Payload
		p.Inline = bytes.Clone(p.Inline)
		ss.records[i] = stored{env: bytes.Clone(xr.Envelope), payload: p}
		ss.byID[c.IDs[i]] = uint64(i) + 1
	}
	k := journal.SessionKey{Namespace: c.Header.Namespace, ID: c.Header.ID}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sessions[k] != nil {
		return journal.Header{}, journal.Errorf(journal.ErrExists, "%q/%q", k.Namespace, k.ID)
	}
	s.sessions[k] = ss
	return c.Header, nil
}

// Stat implements journal.Store.
func (s *Store) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return journal.Stat{}, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return journal.Stat{}, err
	}
	defer ss.mu.Unlock()
	if err := ss.checkHeader(); err != nil {
		return journal.Stat{}, err
	}
	status := journal.StatusOpen
	if ss.erased {
		status = journal.StatusErased
	}
	return journal.Stat{HeadSeq: uint64(len(ss.records)), HeadHash: ss.headHash, Epoch: ss.epoch, Gen: ss.gen,
		MinReader: ss.minReader, Status: status, Holder: ss.holder, LeaseUntil: ss.leaseUntil, WakeAt: ss.wakeAt, Reserve: ss.reserve, OpenTurn: ss.openTurn,
		Incarnation: journal.IncarnationOf(ss.nonce), InboxSeq: uint64(len(ss.inbox))}, nil
}

// Read implements journal.Store.
func (s *Store) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return nil, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return nil, err
	}
	defer ss.mu.Unlock()
	if err := ss.checkHeader(); err != nil {
		return nil, err
	}
	rs := ss.records[min(after, uint64(len(ss.records))):]
	if limit > 0 && len(rs) > limit {
		rs = rs[:limit]
	}
	out := make([]journal.StoredRecord, 0, len(rs))
	for i, r := range rs {
		rec, err := journal.DecodeEnvelope(r.env)
		if err != nil {
			return nil, fmt.Errorf("memstore: read: seq %d: %w", after+uint64(i)+1, err)
		}
		rec.Payload = r.payload
		rec.Payload.Inline = bytes.Clone(r.payload.Inline)
		out = append(out, journal.StoredRecord{Record: rec, Envelope: bytes.Clone(r.env)})
	}
	return out, nil
}

// Claim implements journal.Store.
func (s *Store) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return journal.Lease{}, err
	}
	if err := journal.CheckClaim(holder, ttl); err != nil {
		return journal.Lease{}, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return journal.Lease{}, err
	}
	defer ss.mu.Unlock()
	h, err := readHeader(ss.header)
	if err != nil {
		return journal.Lease{}, err
	}
	if ss.erased {
		return journal.Lease{}, erased(k)
	}
	now := s.clock()
	if ss.holder != "" && ss.leaseUntil.After(now) {
		return journal.Lease{}, journal.Errorf(journal.ErrLeaseHeld, "held until %s", ss.leaseUntil.Format(time.RFC3339Nano))
	}
	if ss.minReader > r.Hi {
		return journal.Lease{}, journal.Errorf(journal.ErrSessionTooNew, "min_reader %d above reader %d", ss.minReader, r.Hi)
	}
	ss.epoch++
	ss.holder, ss.leaseUntil = holder, journal.CanonicalTime(now.Add(ttl))
	return journal.Lease{Token: journal.LeaseToken(ss.nonce, ss.epoch), HeadSeq: uint64(len(ss.records)), HeadHash: ss.headHash,
		Now: now, Header: h, Epoch: ss.epoch, Incarnation: journal.IncarnationOf(ss.nonce)}, nil
}

// Renew implements journal.Store.
func (s *Store) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (now, until time.Time, err error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return time.Time{}, time.Time{}, err
	}
	if err := journal.CheckTTL(ttl); err != nil {
		return time.Time{}, time.Time{}, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	defer ss.mu.Unlock()
	now = s.clock()
	if err := ss.fence(token, now); err != nil {
		return time.Time{}, time.Time{}, err
	}
	ss.leaseUntil = journal.CanonicalTime(now.Add(ttl))
	return now, ss.leaseUntil, nil
}

// Release implements journal.Store.
func (s *Store) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return err
	}
	ss, err := s.lock(k)
	if err != nil {
		return err
	}
	defer ss.mu.Unlock()
	if err := ss.fence(token, s.clock()); err != nil {
		return err
	}
	if ss.unconsumed > 0 {
		return journal.Errorf(journal.ErrInboxNotEmpty, "%d unconsumed rows", ss.unconsumed)
	}
	ss.holder, ss.leaseUntil = "", time.Time{}
	ss.wakeAt = journal.WakeTime(wake)
	return nil
}

// Append implements journal.Store.
func (s *Store) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return nil, time.Time{}, err
	}
	writer, err := journal.PrepareBatch(b.Records)
	if err != nil {
		return nil, time.Time{}, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return nil, time.Time{}, err
	}
	defer ss.mu.Unlock()

	// 1. A repeat: every id stored with the same writer-side envelope.
	seqs, at, err := journal.JudgeRepeat(b.Records, writer, func(id string) (uint64, []byte, bool) {
		seq, ok := ss.byID[id]
		if !ok {
			return 0, nil, false
		}
		return seq, ss.records[seq-1].env, true
	})
	if err != nil || seqs != nil {
		return seqs, at, err
	}
	if ss.erased {
		return nil, time.Time{}, erased(k)
	}
	// 2. The token. 3. After.
	now := s.clock()
	if err := ss.fence(c.Token, now); err != nil {
		return nil, time.Time{}, err
	}
	head := uint64(len(ss.records))
	if c.After != head {
		return nil, time.Time{}, journal.Errorf(journal.ErrStaleSeq, "after %d, head %d", c.After, head)
	}
	// Build every envelope and check every consumed row before any change.
	envs, headHash, err := journal.SealBatch(b.Records, head, ss.epoch, now, ss.headHash)
	if err != nil {
		return nil, time.Time{}, err
	}
	if err := journal.CheckConsume(b.Consume, func(iseq uint64) bool {
		return iseq != 0 && iseq <= uint64(len(ss.inbox)) && ss.inbox[iseq-1].ConsumedBy == 0
	}); err != nil {
		return nil, time.Time{}, err
	}
	held := ss.held
	for _, iseq := range b.Consume {
		held -= journal.OfferRoom(ss.inbox[iseq-1].Kind)
	}
	if err := journal.CheckBatchRoom(ss.room(), journal.Room{Head: head + uint64(len(b.Records)), Reserve: b.Reserve, Held: held, OpenTurn: b.OpenTurn}); err != nil {
		return nil, time.Time{}, err
	}

	// Apply.
	seqs = make([]uint64, len(b.Records))
	for i, r := range b.Records {
		p := r.Payload
		p.Inline = bytes.Clone(p.Inline)
		seqs[i] = head + uint64(i) + 1
		ss.records = append(ss.records, stored{env: envs[i], payload: p})
		ss.byID[r.ID] = seqs[i]
	}
	ss.headHash = headHash
	for _, iseq := range b.Consume {
		ss.inbox[iseq-1].ConsumedBy = seqs[0]
	}
	for ss.inboxFrom < len(ss.inbox) && ss.inbox[ss.inboxFrom].ConsumedBy != 0 {
		ss.inboxFrom++
	}
	ss.held, ss.reserve, ss.openTurn = held, b.Reserve, b.OpenTurn
	ss.unconsumed -= len(b.Consume)
	ss.minReader = max(ss.minReader, b.MinReader)
	ss.wakeAt = journal.NextWake(ss.wakeAt, b.Wake, ss.unconsumed > 0)
	return seqs, now, nil
}

// copyRow returns r with its own Head and Payload bytes.
func copyRow(r *journal.InboxRow) journal.InboxRow {
	c := *r
	c.Head = bytes.Clone(r.Head)
	c.Payload = bytes.Clone(r.Payload)
	return c
}

// Offer implements journal.Store. Besides the field caps, a new row is
// refused while the session holds MaxInboxDepth unconsumed rows
// (CapInboxDepth), once the rows it was ever offered reach
// MaxConsumedOffers, since every row is consumed in the end
// (CapConsumedOffers), and once the segment has no room left to consume
// it (journal.CheckOfferRoom). A repeated key is checked first: it adds
// no row.
func (s *Store) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return journal.InboxRow{}, err
	}
	if err := journal.CheckOffer(m); err != nil {
		return journal.InboxRow{}, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return journal.InboxRow{}, err
	}
	defer ss.mu.Unlock()
	if err := ss.checkHeader(); err != nil {
		return journal.InboxRow{}, err
	}
	if ss.erased {
		return journal.InboxRow{}, erased(k)
	}
	if iseq, ok := ss.dedupe[m.DedupeKey]; ok {
		first := ss.inbox[iseq-1]
		if !bytes.Equal(first.Head, m.Head) || !bytes.Equal(first.Payload, m.Payload) {
			return journal.InboxRow{}, journal.Errorf(journal.ErrConflict, "dedupe key %q offered with another body", m.DedupeKey)
		}
		return copyRow(first), nil
	}
	if err := journal.CapInboxDepth.Check(int64(ss.unconsumed) + 1); err != nil {
		return journal.InboxRow{}, err
	}
	if err := journal.CapConsumedOffers.Check(int64(len(ss.inbox)) + 1); err != nil {
		return journal.InboxRow{}, err
	}
	if err := journal.CheckOfferRoom(ss.room(), m.Kind, m.Target); err != nil {
		return journal.InboxRow{}, err
	}
	now := s.clock()
	row := &journal.InboxRow{InboxMsg: m, Seq: uint64(len(ss.inbox)) + 1, At: now}
	row.Head, row.Payload = bytes.Clone(m.Head), bytes.Clone(m.Payload)
	ss.inbox = append(ss.inbox, row)
	ss.dedupe[m.DedupeKey] = row.Seq
	ss.unconsumed++
	ss.held += journal.OfferRoom(m.Kind)
	ss.wakeAt = now
	return copyRow(row), nil
}

// Inbox implements journal.Store.
func (s *Store) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return nil, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return nil, err
	}
	defer ss.mu.Unlock()
	var out []journal.InboxRow
	for _, r := range ss.inbox[ss.inboxFrom:] {
		if limit > 0 && len(out) == limit {
			break
		}
		if r.ConsumedBy == 0 {
			out = append(out, copyRow(r))
		}
	}
	return out, nil
}

// erased is Claim's, Append's, Offer's and Erase's refusal of an erased
// session.
func erased(k journal.SessionKey) error {
	return journal.Errorf(journal.ErrErased, "%q/%q", k.Namespace, k.ID)
}

// Erase implements journal.Store: under the session's lock it appends r,
// replaces every earlier record's payload with its erased form, drops
// every inbox row's head and payload, and ends the lease and the wake.
// The dropped bytes are left to the garbage collector.
func (s *Store) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return 0, time.Time{}, err
	}
	if err := journal.CheckErasure(r); err != nil {
		return 0, time.Time{}, err
	}
	ss, err := s.lock(k)
	if err != nil {
		return 0, time.Time{}, err
	}
	defer ss.mu.Unlock()
	if err := ss.checkHeader(); err != nil {
		return 0, time.Time{}, err
	}
	if ss.erased {
		return 0, time.Time{}, erased(k)
	}
	_, taken := ss.byID[r.ID]
	if err := journal.CheckErasureID(r.ID, taken); err != nil {
		return 0, time.Time{}, err
	}
	now := s.clock()
	head := uint64(len(ss.records))
	epoch := journal.ErasureEpoch(ss.epoch)
	envs, headHash, err := journal.SealBatch([]journal.Record{r}, head, epoch, now, ss.headHash)
	if err != nil {
		return 0, time.Time{}, err
	}
	for i := range ss.records {
		ss.records[i].payload = journal.ErasedPayload(ss.records[i].payload)
	}
	for _, row := range ss.inbox {
		row.Head, row.Payload = nil, nil
	}
	ss.records = append(ss.records, stored{env: envs[0]})
	ss.byID[r.ID] = head + 1
	ss.headHash, ss.epoch = headHash, epoch
	ss.holder, ss.leaseUntil, ss.wakeAt = "", time.Time{}, time.Time{}
	ss.erased = true
	return head + 1, now, nil
}

// Delete implements journal.Store.
func (s *Store) Delete(ctx context.Context, k journal.SessionKey) error {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.sessions, k)
	return nil
}

// entry is a session on its way into a List.
type entry struct {
	k  journal.SessionKey
	hb []byte
}

// page collects the limit entries with the lowest ids of those added, in
// any order; limit <= 0 is every one. It holds at most twice the limit, so
// a page of a large store keeps the page, not every session, and it sorts
// only when it is full, so a large limit costs no more than one sort of
// all of them does.
type page struct {
	limit   int
	compare func(a, b string) int
	es      []entry
	full    bool   // limit entries were kept by a sort:
	last    string // the highest id among them. Any above it is not on the page.
}

func (p *page) add(e entry) {
	if p.full && p.compare(e.k.ID, p.last) > 0 {
		return
	}
	p.es = append(p.es, e)
	if p.limit > 0 && len(p.es)/2 >= p.limit {
		p.es = p.sorted()
		p.full, p.last = true, p.es[p.limit-1].k.ID
	}
}

// sorted is the page in id order.
func (p *page) sorted() []entry {
	slices.SortFunc(p.es, func(a, b entry) int { return p.compare(a.k.ID, b.k.ID) })
	if p.limit > 0 && len(p.es) > p.limit {
		return p.es[:p.limit]
	}
	return p.es
}

// List implements journal.Store.
func (s *Store) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return nil, err
	}
	p := page{limit: q.Limit, compare: strings.Compare}
	s.mu.RLock()
	for k, ss := range s.sessions {
		if k.Namespace == q.Namespace && k.ID > q.After && (q.Parent == "" || ss.parent == q.Parent) {
			p.add(entry{k, ss.header})
		}
	}
	s.mu.RUnlock()
	es := p.sorted()
	out := make([]journal.ListEntry, len(es))
	for i, e := range es {
		out[i] = journal.ListEntryOf(e.k, e.hb)
	}
	return out, nil
}

// Wakes implements journal.Store: the memory store keeps each session's
// wake time beside its lease.
func (s *Store) Wakes() journal.Wakes { return s }

// Due implements journal.Wakes. It returns the sessions whose wake time
// is at or before `before` and that hold no live lease on the store clock,
// in no particular order: a session whose writer died becomes due when
// its lease lapses. It is a read.
func (s *Store) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	if err := journal.ContextErr(ctx, "memstore"); err != nil {
		return nil, err
	}
	now := s.clock()
	var out []journal.SessionKey
	s.mu.RLock()
	for k, ss := range s.sessions {
		ss.mu.Lock()
		if !ss.wakeAt.IsZero() && !ss.wakeAt.After(before) && (ss.holder == "" || !ss.leaseUntil.After(now)) {
			out = append(out, k)
		}
		ss.mu.Unlock()
	}
	s.mu.RUnlock()
	return out, nil
}
