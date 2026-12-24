package engine

import (
	"container/list"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"reflect"
	"sync"
	"time"

	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// Views is the one read path of session state: a journal.Store that
// passes every call to the store it wraps and keeps, per session, the
// fold of the records it read back from that store, so a later read of
// an unchanged session costs one Stat, and a read after a write one Read
// of the records appended since and two Stats.
// What a reader sees (View) is always equal to FoldSession of the
// session's stored header and of every record up to the head the View
// reports: caching changes the cost of a read, never its answer. Its
// state is built only from records read back from the store, never from
// what a writer meant to write; an Append through the Views reads its
// batch back at once, so the writer's next View reads no record.
//
// A cached entry at (head seq s, head hash h) is served only while the
// store shows the same Stat.Incarnation and Status and either the same
// head (HeadSeq s, HeadHash h) or a tail after s whose first record's
// Prev is h and whose every record links to the one before it. Every
// read checks the chain it reads: each record's Prev is the ChainHash of
// the stored envelope before it (of the stored header for seq 1), the
// records reach the store's HeadSeq, and the ChainHash of the record at
// HeadSeq (of the header when it is 0) is the store's HeadHash. So every
// envelope up to the head is checked, the head's against Stat.HeadHash.
// Payload bytes are not: they lie outside the chain, and their
// commitments need the session's salt. A check that fails is ErrDamaged;
// another Incarnation, or a tail that does not start at h, drops the
// entry and loads the session again from seq 0.
//
// Memory: an entry holds payload content, so it is dropped at once when
// a session is erased or deleted through the Views, it is never served
// once the store reports the session erased or in another life, and it
// is dropped once no reader has used it for the idle TTL (IdleTTL,
// default 5 minutes), by a timer armed only while the Views holds an
// entry: an erasure by another process leaves its content in this one's
// memory for at most that long. The entries together are held under a
// byte budget (CacheBytes, default 64 MiB), the least recently read
// dropped first; each entry counts its records and a fixed cost of its
// own, so the budget bounds the number of entries too.
//
// With WEFT_VIEWS_VERIFY=1 in the environment when NewViews runs, every
// read also reads the session's header and records from seq 0, folds
// them, and panics when the fold, the records, the header or the head
// hash differ from the served ones: a check for tests and CI, which reads
// the whole session each time (a Views that keeps no entry serves only
// such reads, and checks none again).
//
// A Views is safe for concurrent use. Build one per store with
// NewViews; Close releases its cache when its owner is done with it.
type Views struct {
	store  journal.Store
	max    int64
	ttl    time.Duration
	now    func() time.Time
	after  func(time.Duration, func()) interface{ Stop() bool }
	verify bool
	// uncached: the Views keeps no entry (viewsOf of a plain store).
	uncached bool

	mu      sync.Mutex
	entries map[journal.SessionKey]*entry
	lru     list.List // of *entry, the most recently read first
	bytes   int64     // the sum of the entries' sizes
	// forgets counts the entries Erase and Delete dropped: a cold load
	// that began before one is not cached, as it may hold what was
	// erased.
	forgets uint64
	// closed: Close ran; no entry is cached again.
	closed bool
	// big holds the sessions warned of as over the whole budget (once
	// each per Views), at most maxBigWarned: a full set starts again.
	big map[journal.SessionKey]struct{}
	// timer is the idle sweep, armed while an entry exists; nil when
	// none does. sweeps counts the timers armed: a timer fires only as
	// the last one.
	timer  interface{ Stop() bool }
	sweeps uint64

	// wmu guards the waiting of Follow: waits holds, per key a Follow
	// waits on, its waiters (await.go); wclosed: Close ran, and done is
	// closed.
	wmu     sync.Mutex
	waits   map[journal.SessionKey]*waiters
	wclosed bool
	done    chan struct{}
}

// entry is one session's cached fold. Its fold fields are guarded by
// mu: readers hold it for reading while their closure runs, a tail is
// applied under the write lock, and no closure runs under the write
// lock. Its cache fields are guarded by Views.mu.
type entry struct {
	mu      sync.RWMutex
	key     journal.SessionKey
	header  journal.Header
	inc     string // "" once a failed fold left the state partly applied
	status  string
	head    uint64
	hash    string
	state   State
	records []journal.StoredRecord

	size int64
	last time.Time
	elem *list.Element
}

// View is what a reader of one session sees: the fold of every record
// up to Head. It is valid only inside the closure it is passed to, and
// is shared with every other reader: copy out what is needed, and never
// change State or Records (State.Clone gives a private copy).
type View struct {
	// Header is the session's stored header.
	Header journal.Header
	// Incarnation is the life of the session the fold is of
	// (journal.Stat.Incarnation).
	Incarnation string
	// Head is the seq of the last record folded, 0 for none.
	Head uint64
	// HeadHash is the ChainHash of the head record's stored envelope, or
	// of the stored header when Head is 0: the next record's Prev.
	HeadHash string
	// State is FoldSession of Header and Records.
	State *State
	// Records are the session's records from seq 1 to Head, as read
	// back from the store.
	Records []journal.StoredRecord
}

// ErrSessionReplaced is returned by Views.View when the session changed
// life (deleted, then created or imported again) or status while it was
// read, on every try. The session may well exist: the caller may retry.
var ErrSessionReplaced = sentinel.New("session replaced while read")

// ViewsOption configures NewViews.
type ViewsOption func(*Views)

// CacheBytes bounds the memory the cached folds take, as estimated from
// the records they hold plus a fixed cost per session (about 2 KiB), so
// it bounds the number of sessions cached too: past it, the least
// recently read entries are dropped, and a session larger than the whole
// budget is served but not cached. The default is 64 MiB; a value of 0
// or less keeps it.
func CacheBytes(n int64) ViewsOption {
	return func(v *Views) {
		if n > 0 {
			v.max = n
		}
	}
}

// IdleTTL is how long an entry no reader has used is kept: the bound on
// how long content erased by another process stays in this one's
// memory. The default is 5 minutes; a value of 0 or less keeps it.
func IdleTTL(d time.Duration) ViewsOption {
	return func(v *Views) {
		if d > 0 {
			v.ttl = d
		}
	}
}

// ViewsClock makes c the clock idleness is judged by and the idle sweep
// waits on, in place of the system's. A nil c keeps the system's.
func ViewsClock(c Clock) ViewsOption {
	return func(v *Views) {
		if c == nil {
			return
		}
		v.now = c.Now
		v.after = func(d time.Duration, f func()) interface{ Stop() bool } {
			return clockAfter(c, d, f)
		}
	}
}

// clockTimer runs a function once its Clock's timer fires, unless
// stopped first; its goroutine ends either way.
type clockTimer struct {
	t    Timer
	stop chan struct{}
	once sync.Once
}

// clockAfter runs f once c reads d past now, on its own goroutine.
func clockAfter(c Clock, d time.Duration, f func()) *clockTimer {
	ct := &clockTimer{t: c.TimerAt(c.Now().Add(d)), stop: make(chan struct{})}
	go func() {
		select {
		case <-ct.t.C():
			f()
		case <-ct.stop:
		}
	}()
	return ct
}

// Stop stops the timer and ends its goroutine; it reports whether the
// call stopped a pending timer.
func (ct *clockTimer) Stop() bool {
	ok := ct.t.Stop()
	ct.once.Do(func() { close(ct.stop) })
	return ok
}

const (
	defaultCacheBytes = 64 << 20
	defaultIdleTTL    = 5 * time.Minute
	// verifyEnv names the environment variable that turns on the full
	// fold check of every read (Views).
	verifyEnv = "WEFT_VIEWS_VERIFY"
	// viewTries is how many times a read starts again when the session
	// changed life or status while it was read, before it gives up.
	viewTries = 3
	// recordOverhead is the estimated size of one record's decoded fields
	// and its part of the folded State, beyond its bytes.
	recordOverhead = 512
	// entryOverhead is the estimated size of one entry beyond its
	// records: the entry, its header and its folded State with no record
	// in it, which measure about 1 KiB of heap for a session with no
	// record, rounded up for a header's extensions and the map growth of
	// a State folding its first records.
	entryOverhead = 2 << 10
)

// NewViews returns a Views over store. It reads WEFT_VIEWS_VERIFY once,
// here.
func NewViews(store journal.Store, opts ...ViewsOption) *Views {
	v := &Views{store: store, max: defaultCacheBytes, ttl: defaultIdleTTL, now: time.Now,
		after: func(d time.Duration, f func()) interface{ Stop() bool } {
			return time.AfterFunc(d, f)
		},
		verify: os.Getenv(verifyEnv) == "1", entries: map[journal.SessionKey]*entry{}, done: make(chan struct{})}
	for _, o := range opts {
		o(v)
	}
	return v
}

// viewsOf is the read path of s: s itself when it is a *Views, else a
// Views over s that keeps no entry, so every View reads the session
// whole, checked and folded as a Views does, and a Follow on it, which
// no write goes through, is woken by its Stat poll alone on the system
// clock. The engine's readers take it from the store they are given: a
// host that wants the cached path, and waits woken at once by its own
// writes, passes them one *Views per store.
func viewsOf(s journal.Store) *Views {
	if v, ok := s.(*Views); ok {
		return v
	}
	v := NewViews(s)
	v.uncached = true
	return v
}

// Readable is nil when this build may read and write the session st is a
// Stat of, and journal.ErrSessionTooNew when its min_reader is above
// ReaderProto: a newer build wrote records this one may misread. It is the
// one reader check: every read (View), every write a caller offers
// (Inbox.offer under CheckReader, Delegator.Delegate), every follow and
// thread's Start apply it to a Stat they read anyway or read for it.
func Readable(st journal.Stat) error {
	if st.MinReader > ReaderProto {
		return journal.Errorf(journal.ErrSessionTooNew, "it needs reader %d, this build reads up to %d", st.MinReader, ReaderProto)
	}
	return nil
}

// View runs fn with the fold of session k at the store's head (or past
// it, when a record was appended while it was read). Every View reads the
// session's Stat once; the records appended since the cached head, if
// any; and the whole session when nothing valid is cached.
//
// fn runs while the session's entry is locked for reading, never for
// writing: it copies out what it needs and returns promptly. It must not
// block on I/O, and must not call View, Append, Erase or Delete on the
// Views for the same session: a read lock taken again while a writer
// waits for the entry deadlocks. The pattern is: View, copy out, decide,
// then Append. fn's error is returned as is.
//
// A missing session is journal.ErrNotFound, an erased one
// journal.ErrErased, one whose min_reader is above ReaderProto
// journal.ErrSessionTooNew (from the Stat: no record is read, no
// cached fold served); a chain that fails its check (Views) or a fold
// that breaks the journal's rules is ErrDamaged, an unknown critical
// record ErrUnsupported; a store error is returned as is. A session
// that changed life or status on every try while it was read is
// ErrSessionReplaced.
func (v *Views) View(ctx context.Context, k journal.SessionKey, fn func(*View) error) error {
	return v.viewFrom(ctx, k, nil, fn)
}

// ViewAt is View whose first try takes st, a Stat of k just read (the
// zero Stat for a session that does not exist: Follow gives one), in place of a Stat of its own; a try begun again reads the Stat
// itself. The View is of k at st's head or past it.
func (v *Views) ViewAt(ctx context.Context, k journal.SessionKey, st journal.Stat, fn func(*View) error) error {
	return v.viewFrom(ctx, k, &st, fn)
}

// viewFrom is View, its first try at *at when at is set.
func (v *Views) viewFrom(ctx context.Context, k journal.SessionKey, at *journal.Stat, fn func(*View) error) error {
	for range viewTries {
		again, err := v.view(ctx, k, at, fn)
		if !again {
			return err
		}
		at = nil
	}
	return fmt.Errorf("%w: %q/%q; retry the call", ErrSessionReplaced, k.Namespace, k.ID)
}

// view is one try of View, at *at when at is set, else at a Stat it
// reads. again reports that the session changed life or status, or its
// entry changed, while it was read: nothing was served and View tries
// again.
func (v *Views) view(ctx context.Context, k journal.SessionKey, at *journal.Stat, fn func(*View) error) (again bool, err error) {
	forgets := v.sweep()
	var st journal.Stat
	switch {
	case at == nil:
		st, err = v.store.Stat(ctx, k)
	case at.Incarnation == "":
		err = journal.Errorf(journal.ErrNotFound, "%q/%q", k.Namespace, k.ID)
	default:
		st = *at
	}
	if err != nil {
		if errors.Is(err, journal.ErrNotFound) {
			v.drop(k, nil)
		}
		return false, err
	}
	if st.Status == journal.StatusErased {
		v.drop(k, nil)
		return false, journal.Errorf(journal.ErrErased, "%q/%q", k.Namespace, k.ID)
	}
	if err := Readable(st); err != nil {
		// A newer build wrote records this one may misread: no fold of
		// them is served, from the cache or the store.
		v.drop(k, nil)
		return false, err
	}
	e := v.lookup(k)
	if e == nil {
		return v.load(ctx, k, st, forgets, fn)
	}
	if served, err := v.serve(ctx, e, st, fn); served {
		return false, err
	}
	var keep bool
	e.mu.Lock()
	v.unlockAfter(e, func() { keep, again, err = v.advance(ctx, e, st) })
	switch {
	case err != nil || again:
		return again, err
	case !keep:
		return v.load(ctx, k, st, forgets, fn)
	}
	served, err := v.serve(ctx, e, st, fn)
	return !served, err
}

// serve runs fn on e, locked for reading, when e is valid at the
// store's state st: served reports that it did, and err is fn's.
func (v *Views) serve(ctx context.Context, e *entry, st journal.Stat, fn func(*View) error) (served bool, err error) {
	e.mu.RLock()
	defer e.mu.RUnlock()
	if !e.validAt(st) {
		return false, nil
	}
	v.check(ctx, e)
	return true, fn(e.view())
}

// validAt reports whether e can be served at the store's state st: the
// same life and status, and the same head, or a later one another read
// of that life brought it to. e is locked.
func (e *entry) validAt(st journal.Stat) bool {
	return e.inc != "" && e.inc == st.Incarnation && e.status == st.Status &&
		(e.head > st.HeadSeq || (e.head == st.HeadSeq && e.hash == st.HeadHash))
}

// unlockAfter runs f with e, which the caller locked for writing, and
// unlocks e however f ends: a panic drops e, whose state f may have left
// partly applied.
func (v *Views) unlockAfter(e *entry, f func()) {
	done := false
	defer func() {
		if !done {
			e.inc = ""
			v.drop(e.key, e)
		}
		e.mu.Unlock()
	}()
	f()
	done = true
}

// advance brings e, locked for writing, to the store's state st: keep
// reports that e is then valid at st. It returns keep false and no
// error when e is not of st's life, having dropped it: the caller loads
// the session from seq 0 at st. A tail that does not continue e's head,
// or fails its chain check, is a life change when the store's Stat read
// after it shows another life or status (again), and ErrDamaged when it
// does not; either drops e.
func (v *Views) advance(ctx context.Context, e *entry, st journal.Stat) (keep, again bool, err error) {
	if e.inc != st.Incarnation || e.status != st.Status {
		v.drop(e.key, e)
		return false, false, nil
	}
	if e.validAt(st) {
		return true, false, nil
	}
	recs, err := v.store.Read(ctx, e.key, e.head, 0)
	if err != nil {
		return false, false, err
	}
	var hash string
	var broken error
	if len(recs) == 0 || recs[0].Prev != e.hash {
		broken = fmt.Errorf("%w: %q/%q: the records after seq %d do not continue its hash %s",
			ErrDamaged, e.key.Namespace, e.key.ID, e.head, e.hash)
	} else {
		hash, broken = chain(e.key, e.head, e.hash, recs, st.HeadSeq, st.HeadHash)
	}
	now, again, err := v.sameLife(ctx, e.key, st)
	if broken == nil && err == nil && !again {
		broken = headBehind(e.key, now, recs)
	}
	switch {
	case err != nil:
		return false, false, err
	case again || broken != nil:
		v.drop(e.key, e)
		if again {
			return false, true, nil
		}
		return false, false, broken
	}
	if err := v.apply(e, recs, hash); err != nil {
		return false, false, err
	}
	return true, false, nil
}

// apply folds recs, read back and chain-checked, into e, locked for
// writing, whose head they continue; hash is the head hash after them.
// A fold error leaves e's state partly applied: e is dropped and never
// served again.
func (v *Views) apply(e *entry, recs []journal.StoredRecord, hash string) error {
	if err := e.state.ApplyTail(recs); err != nil {
		e.inc = ""
		v.drop(e.key, e)
		return err
	}
	e.records = append(e.records, recs...) // in place: no reader holds e
	e.head, e.hash = recs[len(recs)-1].Seq, hash
	v.resize(e, recs)
	return nil
}

// appended advances k's entry, if any, past an Append through the Views
// that just succeeded, from the records read back: a chain-checked tail
// in the entry's life. The reads run with no lock on the entry, and the
// tail is applied only when the entry's write lock is free at once and
// the entry is still at the head the tail continues: otherwise the next
// View advances it. An entry the tail does not continue is dropped. It
// never blocks on the entry, and the Append's own outcome stands.
func (v *Views) appended(ctx context.Context, k journal.SessionKey) {
	e := v.lookup(k)
	if e == nil || !e.mu.TryRLock() {
		return
	}
	inc, status, head, prev := e.inc, e.status, e.head, e.hash
	e.mu.RUnlock()
	if inc == "" {
		return
	}
	recs, err := v.store.Read(ctx, k, head, 0)
	if err != nil {
		v.drop(k, e)
		return
	}
	if len(recs) == 0 {
		return
	}
	st, err := v.store.Stat(ctx, k)
	if err != nil || st.Incarnation != inc || st.Status != status || recs[0].Prev != prev {
		v.drop(k, e)
		return
	}
	hash, err := chain(k, head, prev, recs, st.HeadSeq, st.HeadHash)
	if err != nil {
		v.drop(k, e)
		return
	}
	if !e.mu.TryLock() {
		return
	}
	v.unlockAfter(e, func() {
		if e.inc == inc && e.head == head && e.hash == prev {
			_ = v.apply(e, recs, hash) // a fold error drops e; the next View returns it
		}
	})
}

// load reads session k from seq 0 at the store's state st, checks and
// folds it, caches it unless Erase or Delete dropped an entry since
// forgets was read, and runs fn on it.
func (v *Views) load(ctx context.Context, k journal.SessionKey, st journal.Stat, forgets uint64, fn func(*View) error) (again bool, err error) {
	h, err := journal.ReadHeader(ctx, v.store, k)
	if err != nil {
		return false, err
	}
	recs, err := v.store.Read(ctx, k, 0, 0)
	if err != nil {
		return false, err
	}
	hb, err := journal.CanonicalHeader(h)
	if err != nil {
		return false, err
	}
	hash, broken := chain(k, 0, journal.ChainHash(hb), recs, st.HeadSeq, st.HeadHash)
	now, again, err := v.sameLife(ctx, k, st)
	if again || err != nil {
		return again, err // a header and records of two lives do not chain
	}
	if broken == nil {
		broken = headBehind(k, now, recs)
	}
	if broken != nil {
		return false, broken
	}
	state, err := FoldSession(h, recs)
	if err != nil {
		return false, err
	}
	e := &entry{key: k, header: h, inc: st.Incarnation, status: st.Status, hash: hash, state: state, records: recs}
	if n := len(recs); n > 0 {
		e.head = recs[n-1].Seq
	}
	e.mu.RLock()
	defer e.mu.RUnlock()
	v.insert(e, forgets)
	v.check(ctx, e)
	return false, fn(e.view())
}

// sameLife reads k's Stat again after a read of its records begun at
// st: again reports that the session changed life or status in between,
// so the records may not all be of st's life. now is that Stat.
func (v *Views) sameLife(ctx context.Context, k journal.SessionKey, st journal.Stat) (now journal.Stat, again bool, err error) {
	now, err = v.store.Stat(ctx, k)
	if errors.Is(err, journal.ErrNotFound) {
		return now, true, nil
	}
	if err != nil {
		return now, false, err
	}
	return now, now.Incarnation != st.Incarnation || now.Status != st.Status, nil
}

// headBehind is ErrDamaged when recs, read from k's store before its Stat
// now, reach past the head now names: the session's row is older than its
// records (a restore put back one of the two).
func headBehind(k journal.SessionKey, now journal.Stat, recs []journal.StoredRecord) error {
	if n := len(recs); n > 0 && recs[n-1].Seq > now.HeadSeq {
		return fmt.Errorf("%w: %q/%q: the store's head is seq %d, and the records reach seq %d: the session's row is older than its records",
			ErrDamaged, k.Namespace, k.ID, now.HeadSeq, recs[n-1].Seq)
	}
	return nil
}

// chain checks recs, the records after seq from whose head hash is
// prev, against the store's head (headSeq, headHash): every record links
// to the one before it, the first to prev; the records reach headSeq;
// and the head hash at headSeq is headHash. It returns the head hash
// after the last record (prev when recs is empty). A failed check is
// ErrDamaged.
func chain(k journal.SessionKey, from uint64, prev string, recs []journal.StoredRecord, headSeq uint64, headHash string) (string, error) {
	if from == headSeq && prev != headHash {
		return "", fmt.Errorf("%w: %q/%q: the hash at seq %d is %s, the store's head hash %s",
			ErrDamaged, k.Namespace, k.ID, from, prev, headHash)
	}
	last := from
	for _, r := range recs {
		if r.Prev != prev {
			return "", fmt.Errorf("%w: %q/%q seq %d: prev %s does not link to the record before it (%s)",
				ErrDamaged, k.Namespace, k.ID, r.Seq, r.Prev, prev)
		}
		prev, last = journal.ChainHash(r.Envelope), r.Seq
		if last == headSeq && prev != headHash {
			return "", fmt.Errorf("%w: %q/%q: the head record at seq %d hashes to %s, the store's head hash is %s",
				ErrDamaged, k.Namespace, k.ID, last, prev, headHash)
		}
	}
	if last < headSeq {
		return "", fmt.Errorf("%w: %q/%q: the records end at seq %d, the store's head is seq %d",
			ErrDamaged, k.Namespace, k.ID, last, headSeq)
	}
	return prev, nil
}

// view is the View of e; e is locked.
func (e *entry) view() *View {
	return &View{Header: e.header, Incarnation: e.inc, Head: e.head, HeadHash: e.hash,
		State: &e.state, Records: e.records}
}

// check, with WEFT_VIEWS_VERIFY=1, reads e's session's header and its
// records from seq 0 up to e's head, and panics when their fold, the
// records, the header or the head hash differ from e's. It checks
// nothing when the session cannot be read or is now in another life or
// status: the records up to e's head may then differ for that reason;
// nor in a Views that keeps no entry (viewsOf), whose every view is
// already a fold of the session read from seq 0. e is locked.
func (v *Views) check(ctx context.Context, e *entry) {
	if !v.verify || v.uncached {
		return
	}
	h, err := journal.ReadHeader(ctx, v.store, e.key)
	if err != nil {
		return
	}
	recs, err := v.store.Read(ctx, e.key, 0, 0)
	if err != nil {
		return
	}
	st, err := v.store.Stat(ctx, e.key)
	if err != nil || st.Incarnation != e.inc || st.Status != e.status || uint64(len(recs)) < e.head {
		return
	}
	recs = recs[:e.head]
	hb, err := journal.CanonicalHeader(h)
	if err == nil {
		_, err = chain(e.key, 0, journal.ChainHash(hb), recs, e.head, e.hash)
	}
	var state State
	if err == nil {
		state, err = FoldSession(h, recs)
	}
	same := len(recs) == len(e.records) && (len(recs) == 0 || reflect.DeepEqual(recs, e.records))
	if err != nil || !same || !reflect.DeepEqual(h, e.header) || !reflect.DeepEqual(state, e.state) {
		panic(fmt.Sprintf("engine: %s: the view of %q/%q at seq %d differs from the store read from seq 0 (error: %v)",
			verifyEnv, e.key.Namespace, e.key.ID, e.head, err))
	}
}

// sweep drops the entries idle past the TTL and returns the forget
// count (forgets).
func (v *Views) sweep() uint64 {
	v.mu.Lock()
	defer v.mu.Unlock()
	now := v.now()
	v.expire(now)
	v.arm(now)
	return v.forgets
}

// lookup returns k's entry, or nil, and marks it read now.
func (v *Views) lookup(k journal.SessionKey) *entry {
	v.mu.Lock()
	defer v.mu.Unlock()
	e := v.entries[k]
	if e != nil {
		e.last = v.now()
		v.lru.MoveToFront(e.elem)
	}
	return e
}

// insert caches e, in place of any entry k holds, unless Erase or
// Delete dropped one since forgets was read, the Views is closed, or e
// alone is over the byte budget.
func (v *Views) insert(e *entry, forgets uint64) {
	e.size = entryOverhead + sizeOf(e.records)
	var big int64 // e's size, when it is to be warned of
	defer func() { v.warnBig(e.key, big) }()
	v.mu.Lock()
	defer v.mu.Unlock()
	if old := v.entries[e.key]; old != nil {
		v.remove(old)
	}
	if v.forgets != forgets || v.uncached || v.closed {
		return
	}
	if e.size > v.max {
		if v.firstBig(e.key) {
			big = e.size
		}
		return
	}
	e.last = v.now()
	e.elem = v.lru.PushFront(e)
	v.entries[e.key] = e
	v.bytes += e.size
	v.shrink()
	v.arm(e.last)
}

// resize counts recs, just applied to e, in e's size; an entry grown
// past the whole budget is dropped.
func (v *Views) resize(e *entry, recs []journal.StoredRecord) {
	n := sizeOf(recs)
	var big int64 // e's size, when it is to be warned of
	defer func() { v.warnBig(e.key, big) }()
	v.mu.Lock()
	defer v.mu.Unlock()
	e.size += n
	if v.entries[e.key] != e {
		return
	}
	v.bytes += n
	if e.size > v.max {
		v.remove(e)
		if v.firstBig(e.key) {
			big = e.size
		}
		return
	}
	v.shrink()
}

// maxBigWarned bounds the set of sessions warned of as over the budget.
const maxBigWarned = 1024

// firstBig reports whether k, an entry over the whole budget, has not
// been warned of yet, and marks it. v.mu is held.
func (v *Views) firstBig(k journal.SessionKey) bool {
	if _, ok := v.big[k]; ok {
		return false
	}
	if v.big == nil || len(v.big) >= maxBigWarned {
		v.big = map[journal.SessionKey]struct{}{}
	}
	v.big[k] = struct{}{}
	return true
}

// warnBig logs, when size is set, that session k is not cached because
// its entry, of size bytes, alone is over the byte budget: every wake
// and read of it loads it whole.
func (v *Views) warnBig(k journal.SessionKey, size int64) {
	if size > 0 {
		slog.Default().Warn("weft: a session is larger than the Storage's cache budget, so it is not cached and every wake and read loads it whole; raise thread.CacheBytes (about 2.5 KiB per record)",
			"session", k.String(), "size_bytes", size, "cache_bytes", v.max)
	}
}

// Close drops every cached fold and stops the idle sweep, so the
// content the Views held leaves memory at once, and ends every Follow
// with ErrClosed. The Views stays usable for reads and writes: every
// later read is served as a Views that keeps no entry serves it, from
// the store, nothing is cached again, and every later Follow fails with
// ErrClosed. Close is idempotent.
func (v *Views) Close() {
	v.closeWaiters()
	v.mu.Lock()
	defer v.mu.Unlock()
	v.closed = true
	for b := v.lru.Back(); b != nil; b = v.lru.Back() {
		v.remove(b.Value.(*entry))
	}
}

// len returns the number of sessions whose folds v holds.
func (v *Views) len() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.entries)
}

// drop removes k's entry, if it is e (any entry when e is nil).
func (v *Views) drop(k journal.SessionKey, e *entry) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if cur := v.entries[k]; cur != nil && (e == nil || cur == e) {
		v.remove(cur)
	}
}

// forget drops k's entry for Erase and Delete, and makes every cold
// load begun before it skip the cache.
func (v *Views) forget(k journal.SessionKey) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.forgets++
	if e := v.entries[k]; e != nil {
		v.remove(e)
	}
}

// expire drops the entries no reader has used for the TTL or longer at
// now. v.mu is held.
func (v *Views) expire(now time.Time) {
	for b := v.lru.Back(); b != nil; b = v.lru.Back() {
		e := b.Value.(*entry)
		if now.Sub(e.last) < v.ttl {
			return
		}
		v.remove(e)
	}
}

// arm keeps the idle sweep armed while an entry exists: when none is, it
// arms one timer for the least recently read entry's idle deadline,
// which no later read can bring forward; the timer sweeps and arms the
// next. v.mu is held.
func (v *Views) arm(now time.Time) {
	b := v.lru.Back()
	if b == nil || v.timer != nil {
		return
	}
	v.sweeps++
	n := v.sweeps
	v.timer = v.after(b.Value.(*entry).last.Add(v.ttl).Sub(now), func() { v.fire(n) })
}

// fire is the idle sweep of the n-th timer armed: it drops the idle
// entries and arms the next sweep. A timer stopped or replaced since
// does nothing.
func (v *Views) fire(n uint64) {
	v.mu.Lock()
	defer v.mu.Unlock()
	if v.timer == nil || n != v.sweeps {
		return
	}
	v.timer = nil
	now := v.now()
	v.expire(now)
	v.arm(now)
}

// shrink drops the least recently read entries until the entries fit
// the byte budget. v.mu is held.
func (v *Views) shrink() {
	for v.bytes > v.max {
		v.remove(v.lru.Back().Value.(*entry))
	}
}

// remove takes e out of the cache, and stops the idle sweep once the
// cache is empty. v.mu is held.
func (v *Views) remove(e *entry) {
	delete(v.entries, e.key)
	v.lru.Remove(e.elem)
	v.bytes -= e.size
	if v.lru.Len() == 0 && v.timer != nil {
		v.timer.Stop()
		v.timer = nil
	}
}

// sizeOf estimates the memory recs take in an entry: their envelope
// bytes, their payloads twice (the records and the State hold them),
// and a fixed overhead each. The entry's own cost is entryOverhead.
func sizeOf(recs []journal.StoredRecord) int64 {
	var n int64
	for _, r := range recs {
		n += int64(len(r.Envelope)+2*len(r.Payload.Inline)) + recordOverhead
	}
	return n
}

// The calls that change a session wake the Follows of its key once the
// store returned (notify; a change of the lease alone marks the Stat they
// saw stale and wakes none: staleLease), whatever it answered: a failed call costs a
// waiter one Stat at most, and a call whose outcome is unknown is not
// missed. Import, whose key is known only from its answer, does so once
// it succeeded.

// Create implements journal.Store.
func (v *Views) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	out, err := v.store.Create(ctx, h)
	v.notify(journal.SessionKey{Namespace: h.Namespace, ID: h.ID})
	return out, err
}

// Import implements journal.Store.
func (v *Views) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	out, err := v.store.Import(ctx, x)
	if err == nil {
		v.notify(journal.SessionKey{Namespace: out.Namespace, ID: out.ID})
	}
	return out, err
}

// Stat implements journal.Store.
func (v *Views) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	return v.store.Stat(ctx, k)
}

// Remains returns the records erased session k keeps (heads whose
// payloads the erasure removed), at most limit of them (0: all), read
// from the store uncached: View refuses an erased session with
// journal.ErrErased, so this is the read of what an erasure left. A
// session that is not erased is read the same; a reader calls it once
// View has said the session is erased.
func (v *Views) Remains(ctx context.Context, k journal.SessionKey, limit int) ([]journal.StoredRecord, error) {
	return v.store.Read(ctx, k, 0, limit)
}

// Read implements journal.Store: the store's records, uncached.
func (v *Views) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	return v.store.Read(ctx, k, after, limit)
}

// Claim implements journal.Store.
func (v *Views) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	l, err := v.store.Claim(ctx, k, holder, ttl, r)
	v.staleLease(k)
	return l, err
}

// Renew implements journal.Store.
func (v *Views) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (now, until time.Time, err error) {
	now, until, err = v.store.Renew(ctx, k, token, ttl)
	v.staleLease(k)
	return now, until, err
}

// Append implements journal.Store. Once the store accepted the batch,
// a cached fold of k advances by reading it back (chain-checked, with no
// lock on the entry while it reads), so the writer's next View reads no
// record; an entry the batch does not continue is dropped, one a reader
// holds is left for the next View to advance, and the Append's outcome
// is the store's either way. Do not call it from a View's fn for the
// same session: View, copy out, decide, then Append.
func (v *Views) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := v.store.Append(ctx, k, c, b)
	if err == nil {
		v.appended(ctx, k)
	}
	v.notify(k)
	return seqs, at, err
}

// Release implements journal.Store.
func (v *Views) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := v.store.Release(ctx, k, token, wake)
	v.staleLease(k)
	return err
}

// Offer implements journal.Store.
func (v *Views) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	r, err := v.store.Offer(ctx, k, m)
	v.notify(k)
	return r, err
}

// Inbox implements journal.Store.
func (v *Views) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	return v.store.Inbox(ctx, k, limit)
}

// Erase implements journal.Store. It drops k's cached fold whatever the
// store answers, so the erased content leaves this process's memory at
// once.
func (v *Views) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	seq, at, err := v.store.Erase(ctx, k, r)
	v.forget(k)
	v.notify(k)
	return seq, at, err
}

// Delete implements journal.Store. It drops k's cached fold whatever the
// store answers.
func (v *Views) Delete(ctx context.Context, k journal.SessionKey) error {
	err := v.store.Delete(ctx, k)
	v.forget(k)
	v.notify(k)
	return err
}

// List implements journal.Store.
func (v *Views) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	return v.store.List(ctx, q)
}

// Wakes implements journal.Store: the wrapped store's wake index.
func (v *Views) Wakes() journal.Wakes {
	return v.store.Wakes()
}
