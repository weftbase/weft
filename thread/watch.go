package thread

import (
	"context"
	"errors"
	"fmt"
	"iter"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// errStopWatch ends the watch when the consumer stops ranging.
var errStopWatch = errors.New("thread: watch stopped")

// Watch yields the session's records as entries (Entry), each once, in
// seq order, from its first record (or after After(seq), the Seq of the
// last entry an earlier Watch or Entries yielded), then follows the
// session as records are appended, until ctx ends or the loop stops.
// Any number of readers may watch a session, in any process that holds
// the Storage, without a lease; a watch keeps nothing between calls, and
// the iterator ranged again starts a new watch with the same options.
//
// Between reads it waits for the session's records to change, as
// Turn.Wait and Turn.Events do, on the caller's
// goroutine: a change made through the same Storage is read as soon as
// its call returns, one made through another Storage over the same
// store (another process) is found by the Storage's Stat poll, shared by
// every watcher and waiter of the session on that Storage, within about
// a second. Breaking out of the loop stops it at once and leaves nothing
// behind.
//
// While parked, the read costs the Storage's poll of the session: one
// Stat, shared by every read of the session on the Storage, 100 ms
// after it parks or after a change, the interval doubling to one second
// while nothing changes, so about one Stat per second per followed
// session at rest (1,000 parked reads of 1,000 sessions: about 1,000
// Stats a second). The poll runs on every Storage, a Worker's included:
// there a write through the Storage wakes the read at once, and the
// poll costs the same while the session rests (docs/limits.md L20a).
//
// A watch follows one life of the session (Stat.Incarnation): the one
// it finds when it begins. Every end but a break is one error, yielded
// as the last element: ctx's error once ctx ends; one wrapping
// ErrBadInput for an After past the session's last record; ErrNotFound
// for a session the Storage does not hold, one deleted under the watch,
// or one deleted and created or imported again between two reads
// (another life, even of the same Gen: an Import of an older export), so
// no record of another life is ever yielded; ErrDamaged for a batch that
// does not continue the chain of the records already yielded (its first
// record's Prev is the ChainHash of the last one yielded, and each
// record links to the one before it); ErrErased once every record of an
// erased session is yielded, the erasure record last, whether it was
// erased before the watch or while it ran; ErrClosed for a closed
// Storage; and a failed read's error as it is.
func (s *Session) Watch(ctx context.Context, opts ...ReadOption) iter.Seq2[Entry, error] {
	rc, bad := readOptions(opts)
	return func(yield func(Entry, error) bool) {
		if bad != nil {
			yield(Entry{}, s.fail("watch", bad))
			return
		}
		stopped, err := s.tailEntries(ctx, rc.after, func(e Entry) bool { return yield(e, nil) })
		if err != nil && !stopped {
			yield(Entry{}, s.fail("watch", err))
		}
	}
}

// tailEntries follows the session from seq after (Storage.tail) and
// calls yield with the entry of each record after it, until yield
// returns false (stopped) or the tail ends with its error.
func (s *Session) tailEntries(ctx context.Context, after uint64, yield func(Entry) bool) (stopped bool, err error) {
	var (
		es     entries
		seeded = after == 0
	)
	err = s.watch(ctx, after, func(rs []journal.StoredRecord) error {
		if !seeded {
			// The turn open and the branch tip at After's record are
			// those of the records up to it.
			seeded = true
			var err error
			if es, err = s.seed(ctx, after); err != nil {
				return err
			}
		}
		for _, r := range rs {
			if !yield(es.entry(r)) {
				stopped = true
				return errStopWatch
			}
		}
		return nil
	})
	return stopped, err
}

// seed is the entries tracker past the session's records up to seq
// after, read from the fold; an erased session has none, and its
// records are read as they are stored.
func (s *Session) seed(ctx context.Context, after uint64) (entries, error) {
	var es entries
	err := s.view(ctx, func(v *engine.View) error {
		for _, r := range v.Records[:min(int(after), len(v.Records))] {
			es.entry(r)
		}
		return nil
	})
	if !errors.Is(err, ErrErased) {
		return es, err
	}
	es = entries{}
	rs, err := s.st.views.Remains(ctx, s.key, int(after))
	if err != nil {
		return entries{}, err
	}
	for _, r := range rs {
		es.entry(r)
	}
	return es, nil
}

// watch is tail of the session from seq after, with its waiting hook:
// a key outside the id grammar is ErrBadInput before any store call.
func (s *Session) watch(ctx context.Context, after uint64, fn func([]journal.StoredRecord) error) error {
	if err := validKey(s.key); err != nil {
		return err
	}
	return s.st.tail(ctx, s.key, after, s.waiting, fn)
}

// tail follows the life of session k it finds first (engine.Views.Follow,
// pinned) from seq after: at each change it reads the records after the
// last one fn saw while the session's head is past it, and calls fn with
// each non-empty batch, in seq order, so fn sees every record after
// after once; it runs waiting, when set, each time it has read all there
// is. A batch is passed on only once a Stat read after it shows the same
// life, so it holds no record of another, and only when it continues the
// chain of the records fn has seen. An After past the session's last
// record is ErrBadInput; fn's error ends it as is; ErrDamaged is a batch
// that does not chain; ErrErased comes once fn has seen every record of
// an erased session; and ErrNotFound (no session, or another life),
// ctx's error, ErrClosed and a failed read's error end it as
// Storage.follow reports them.
func (st *Storage) tail(ctx context.Context, k SessionKey, after uint64, waiting func(), fn func([]journal.StoredRecord) error) error {
	v := st.views
	var (
		life  string
		prev  string // the ChainHash of the last record fn saw; "": none yet
		begun bool
	)
	return st.follow(ctx, []journal.SessionKey{k}, true, func(sts []journal.Stat) (bool, error) {
		stat := sts[0]
		if !begun {
			begun, life = true, stat.Incarnation
			if after > stat.HeadSeq {
				return false, recordedError{fmt.Sprintf("bad input: After(%d) is past the session's last record %d: pass the Seq of one of its entries", after, stat.HeadSeq), ErrBadInput}
			}
		}
		for stat.HeadSeq > after {
			rs, err := v.Read(ctx, k, after, 0)
			if err != nil {
				return false, err
			}
			if stat, err = v.Stat(ctx, k); errors.Is(err, journal.ErrNotFound) {
				stat, err = journal.Stat{}, nil
			}
			if err != nil {
				return false, err
			}
			if err := engine.InLife(k, stat, life); err != nil {
				return false, err
			}
			if len(rs) == 0 {
				continue // the head may have moved while the batch was read
			}
			if prev, err = chained(k, prev, rs); err != nil {
				return false, err
			}
			if err := fn(rs); err != nil {
				return false, err
			}
			after = rs[len(rs)-1].Seq
		}
		if stat.Status == journal.StatusErased {
			return false, journal.Errorf(journal.ErrErased, "%q/%q", k.Namespace, k.ID)
		}
		if waiting != nil {
			waiting()
		}
		return false, nil
	})
}

// chained checks that rs, a batch read after the records whose last one
// hashes to prev ("" when none was read before), continues their chain:
// each record's Prev is the ChainHash of the one before it. It returns
// the ChainHash of the batch's last record; a batch that does not chain
// is ErrDamaged.
func chained(k SessionKey, prev string, rs []journal.StoredRecord) (string, error) {
	for _, r := range rs {
		if prev != "" && r.Prev != prev {
			return "", fmt.Errorf("%w: %q/%q seq %d: prev %s does not link to the record before it (%s)",
				ErrDamaged, k.Namespace, k.ID, r.Seq, r.Prev, prev)
		}
		prev = journal.ChainHash(r.Envelope)
	}
	return prev, nil
}
