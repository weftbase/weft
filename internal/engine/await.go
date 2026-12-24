package engine

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// ErrClosed is returned by Views.Follow once the Views is closed, and by
// every Follow parked when Close runs.
var ErrClosed = sentinel.New("views closed")

const (
	// PollMin is the first interval of the poll that finds a change
	// another process made (Follow), and the interval after each change;
	// a caller retrying a failed wait waits it first.
	PollMin = 100 * time.Millisecond
	// PollMax is the longest interval the poll backs off to while
	// nothing changes.
	PollMax = time.Second
)

// SameStat reports whether a and b describe the same state of a
// session: every field equal, the times compared with time.Equal. The
// zero Stat stands for a session that does not exist.
func SameStat(a, b journal.Stat) bool {
	return a.HeadSeq == b.HeadSeq && a.HeadHash == b.HeadHash && a.Epoch == b.Epoch && a.Gen == b.Gen &&
		a.MinReader == b.MinReader && a.Status == b.Status && a.Holder == b.Holder &&
		a.LeaseUntil.Equal(b.LeaseUntil) && a.WakeAt.Equal(b.WakeAt) && a.Reserve == b.Reserve &&
		a.OpenTurn == b.OpenTurn && a.Incarnation == b.Incarnation && a.InboxSeq == b.InboxSeq
}

// sameContent reports whether a and b are the same state of a session
// but for its lease: SameStat with Holder, LeaseUntil, Epoch and WakeAt
// left out.
func sameContent(a, b journal.Stat) bool {
	a.Holder, a.LeaseUntil, a.Epoch, a.WakeAt = b.Holder, b.LeaseUntil, b.Epoch, b.WakeAt
	return SameStat(a, b)
}

// waiters is the waiting on one session key: the waits parked on it,
// the newest Stat a read of the key found, and the one poll they share.
// Guarded by Views.wmu.
type waiters struct {
	// subs are the parked waits' signal channels (capacity 1).
	subs map[chan struct{}]struct{}
	// seen is the newest Stat a read of the key found (the zero Stat for
	// a session that does not exist); seenOK: one did. seenGen is gen
	// when that read began, seenRead its place in the order reads began
	// in (reads): a read that began earlier never replaces it.
	seen     journal.Stat
	seenOK   bool
	seenGen  uint64
	seenRead uint64
	reads    uint64
	// gen counts the changes made through the Views (notify, and
	// staleLease for a change of the lease alone) and the poll's failed
	// reads: seen is current while seenGen is gen, and a wait then reads
	// nothing.
	gen uint64
	// reading counts the waits' reads in flight; held: a wait found one
	// in flight and parked for its end.
	reading int
	held    bool
	// every is the poll's next interval; timer the armed poll, nil while
	// one is in flight or before the first wait parks; polls counts the
	// polls armed: only the last one armed reads when it fires. started:
	// a wait has parked, so the poll runs (it is armed when the first wait
	// parks, after that wait's first read, never before it).
	every   time.Duration
	started bool
	timer   interface{ Stop() bool }
	polls   uint64
}

// signal wakes every parked wait of w but skip's. Views.wmu is held.
func (w *waiters) signal(skip chan struct{}) {
	for c := range w.subs {
		if c == skip {
			continue
		}
		select {
		case c <- struct{}{}:
		default: // a signal is pending already
		}
	}
}

// Follow runs step with the Stats of keys (the zero Stat for a session
// that does not exist), read when it starts, and again each time the
// Stat of one of them changes other than in its lease alone (Holder,
// LeaseUntil, Epoch, WakeAt: so Claim, Renew and Release wake no
// follower), until step reports done or fails. It is the one loop of
// every reader that follows sessions. It reads the Stats once when it
// starts. Then a change made through this Views (Create, Import, Append,
// Offer, Erase, Delete) wakes the follows of its key as soon as the call
// returns, and the first of them to look reads the Stat for all: the
// others take the Stat it read, so a change costs one Stat however many
// follow. A change made through another Views over the same store
// (another process, or another Views in this one) is found by a Stat
// poll on the Views' clock (ViewsClock): one point read of the key
// shared by every follow parked on it, 100 ms after the first parks or
// after a change, the interval doubling up to one second while nothing
// changes. Between two steps a follow holds no lock and no store call,
// only its place among the key's waits; no goroutine runs and no timer
// is armed for a key nobody follows. step runs on the caller's goroutine
// with the Stats as read, so a step needs no Stat of its own to know
// where the sessions stand.
//
// A lease that lapses changes no Stat field, and a change of the lease
// alone wakes no follow: whether a lease holds is the clock's to say,
// and the store's wake index is what wakes a session a dead writer left
// (journal.Wakes.Due lists it once its lease lapses, for a worker's
// sweep).
//
// With pin set, Follow follows one life of keys[0] (Stat.Incarnation):
// the one it finds when it starts. A session that does not exist then,
// and one deleted later or in another life (deleted and created or
// imported again, even under the same Gen), end it with an error
// wrapping journal.ErrNotFound before step sees the Stat.
//
// Every end but step's done is an error. What step reports wins: its
// done ends Follow with nil and its error ends it as is, even when ctx
// ended meanwhile, so an answer step found is never dropped for ctx's
// end; but a step that failed on a closed Views (ErrClosed) once ctx has
// ended reports ctx's error. Between steps, ctx's error comes first once
// ctx has ended (also when the Views closed meanwhile); then an error
// wrapping ErrClosed once the Views is closed, and a failed Stat's error
// as it is. An erased session is a Stat like any other, for step to
// read.
func (v *Views) Follow(ctx context.Context, keys []journal.SessionKey, pin bool, step func([]journal.Stat) (done bool, err error)) error {
	return v.FollowKicked(ctx, keys, pin, nil, step)
}

// FollowKicked is Follow that also runs step again, with the Stats it
// was last given, each time kick receives while it waits: a reader that
// merges another source into what it reads of the sessions (a turn's
// live events) is woken by that source as by a change. A nil kick never
// receives: Follow.
func (v *Views) FollowKicked(ctx context.Context, keys []journal.SessionKey, pin bool, kick <-chan struct{}, step func([]journal.Stat) (done bool, err error)) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	sig := make(chan struct{}, 1)
	ws, err := v.register(keys, sig)
	if err != nil {
		return err
	}
	defer v.unregister(keys, ws, sig)
	sts, err := v.awaitChange(ctx, keys, ws, sig, nil, nil, true)
	if err != nil {
		return err
	}
	life := sts[0].Incarnation
	for {
		if pin {
			if life == "" {
				return journal.Errorf(journal.ErrNotFound, "%q/%q", keys[0].Namespace, keys[0].ID)
			}
			if err := InLife(keys[0], sts[0], life); err != nil {
				return err
			}
		}
		done, err := step(sts)
		switch {
		case err != nil && errors.Is(err, ErrClosed) && ctx.Err() != nil:
			return ctx.Err()
		case err != nil:
			return err
		case done:
			return nil
		}
		if sts, err = v.awaitChange(ctx, keys, ws, sig, kick, sts, false); err != nil {
			return err
		}
	}
}

// InLife is nil when st shows life inc of session k (Stat.Incarnation),
// and an error wrapping journal.ErrNotFound when it shows none (the zero
// Stat: deleted) or another.
func InLife(k journal.SessionKey, st journal.Stat, inc string) error {
	switch st.Incarnation {
	case "":
		return journal.Errorf(journal.ErrNotFound, "%q/%q: deleted", k.Namespace, k.ID)
	case inc:
		return nil
	}
	return Recreated(k)
}

// awaitChange returns the Stats of keys (their waiters ws, signal sig)
// once one of them differs from its last (lasts[i] for keys[i]; with nil
// lasts, at once) other than in its lease alone (sameContent), or lasts
// once kick receives. With fresh set it reads each Stat itself before it
// takes any other wait's. ctx's error comes first: a wait whose ctx has
// ended reports it, however else it ended.
func (v *Views) awaitChange(ctx context.Context, keys []journal.SessionKey, ws []*waiters, sig chan struct{}, kick <-chan struct{}, lasts []journal.Stat, fresh bool) ([]journal.Stat, error) {
	sts := make([]journal.Stat, len(keys))
	for {
		ready, changed := true, lasts == nil
		for i, k := range keys {
			st, ok, err := v.current(ctx, k, ws[i], sig, fresh)
			switch {
			case ctx.Err() != nil:
				return nil, ctx.Err()
			case err != nil:
				return nil, err
			}
			sts[i], ready = st, ready && ok
			changed = changed || ok && !sameContent(st, lasts[i])
		}
		fresh = false
		if ready && changed {
			return sts, nil
		}
		v.park(keys, ws)
		kicked := false
		select {
		case <-sig:
		case <-kick:
			kicked = true
		case <-v.done:
		case <-ctx.Done():
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		select {
		case <-v.done:
			return nil, fmt.Errorf("follow %q/%q: %w", keys[0].Namespace, keys[0].ID, ErrClosed)
		default:
		}
		if kicked {
			return lasts, nil
		}
	}
}

// current is k's Stat for a wait parked as sig on w: seen while no
// change came through the Views since it was read; otherwise read now,
// unless another wait's read is in flight, which ok false reports (its
// end signals the waits). With fresh set it reads at once. Each read
// becomes seen unless a read begun later did already (saw), and wakes
// the waits when it changed seen or some wait parked on it.
func (v *Views) current(ctx context.Context, k journal.SessionKey, w *waiters, sig chan struct{}, fresh bool) (st journal.Stat, ok bool, err error) {
	v.wmu.Lock()
	if !fresh {
		switch {
		case w.seenOK && w.seenGen == w.gen:
			st = w.seen
			v.wmu.Unlock()
			return st, true, nil
		case w.reading > 0:
			w.held = true
			v.wmu.Unlock()
			return journal.Stat{}, false, nil
		}
	}
	gen := w.gen
	w.reads++
	n := w.reads
	w.reading++
	v.wmu.Unlock()

	st, err = v.store.Stat(ctx, k)
	if errors.Is(err, journal.ErrNotFound) {
		st, err = journal.Stat{}, nil
	}

	v.wmu.Lock()
	defer v.wmu.Unlock()
	w.reading--
	changed := err == nil && v.saw(k, w, st, gen, n)
	if changed || w.held {
		w.held = false
		w.signal(sig)
	}
	if err != nil {
		return journal.Stat{}, true, err
	}
	return w.seen, true, nil
}

// saw makes st, read by the n-th read of k, begun at gen, the seen of
// k's waiters w, unless a read begun later did already. It reports a
// change of seen, and then starts the poll again at its shortest
// interval. Views.wmu is held.
func (v *Views) saw(k journal.SessionKey, w *waiters, st journal.Stat, gen, n uint64) bool {
	if n < w.seenRead {
		return false
	}
	changed := w.seenOK && !SameStat(w.seen, st)
	w.seen, w.seenOK, w.seenGen, w.seenRead = st, true, gen, n
	if changed && v.waits[k] == w {
		v.restart(k, w)
	}
	return changed
}

// afterFn returns the Views' timer.
func (v *Views) afterFn() func(time.Duration, func()) interface{ Stop() bool } {
	v.mu.Lock()
	defer v.mu.Unlock()
	return v.after
}

// register parks sig on each key's waiters. A key's poll is not armed
// here: the first wait to park arms it (park), after its first read. It
// fails wrapping ErrClosed once Close ran.
func (v *Views) register(keys []journal.SessionKey, sig chan struct{}) ([]*waiters, error) {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	if v.wclosed {
		return nil, fmt.Errorf("follow %q/%q: %w", keys[0].Namespace, keys[0].ID, ErrClosed)
	}
	ws := make([]*waiters, len(keys))
	for i, k := range keys {
		w := v.waits[k]
		if w == nil {
			if v.waits == nil {
				v.waits = map[journal.SessionKey]*waiters{}
			}
			w = &waiters{subs: map[chan struct{}]struct{}{}, every: PollMin}
			v.waits[k] = w
		}
		w.subs[sig] = struct{}{}
		ws[i] = w
	}
	return ws, nil
}

// unregister takes sig off each key's waiters; a key no wait waits on
// any more leaves the table and its poll stops.
func (v *Views) unregister(keys []journal.SessionKey, ws []*waiters, sig chan struct{}) {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	for i, k := range keys {
		w := ws[i]
		delete(w.subs, sig)
		if len(w.subs) == 0 && v.waits[k] == w {
			v.forgetWaiters(k, w)
		}
	}
}

// forgetWaiters drops k's waiters w from the table and stops its poll.
// Views.wmu is held.
func (v *Views) forgetWaiters(k journal.SessionKey, w *waiters) {
	delete(v.waits, k)
	if w.timer != nil {
		w.timer.Stop()
		w.timer = nil
	}
}

// notify wakes the waits of k after a call through the Views that may
// have changed it, and starts k's poll again at its shortest interval.
// With no wait on k it is one map lookup under a mutex: it allocates
// nothing.
func (v *Views) notify(k journal.SessionKey) {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	w := v.waits[k]
	if w == nil {
		return
	}
	w.gen++
	w.signal(nil)
	v.restart(k, w)
}

// staleLease follows a call through the Views that changes k's lease
// alone (Claim, Renew, Release): no wait wakes for it (Follow ignores
// the lease), but the Stat k's waits have seen is no longer current, so
// the next wait to look reads it again.
func (v *Views) staleLease(k journal.SessionKey) {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	if w := v.waits[k]; w != nil {
		w.gen++
	}
}

// restart arms k's poll PollMin from now, in place of the one armed.
// Views.wmu is held.
func (v *Views) restart(k journal.SessionKey, w *waiters) {
	w.every = PollMin
	if w.timer == nil {
		return // a poll in flight arms the next one at PollMin
	}
	w.timer.Stop()
	v.armPoll(k, w)
}

// park starts the poll of each of keys whose waits ws had none running:
// a wait parks only after its first read, so a poll armed (a clock's
// timer, which a test waits for) says a wait has read and is waiting.
func (v *Views) park(keys []journal.SessionKey, ws []*waiters) {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	for i, k := range keys {
		if w := ws[i]; !w.started && v.waits[k] == w {
			w.started = true
			v.armPoll(k, w)
		}
	}
}

// armPoll arms k's poll w.every from now. Views.wmu is held.
func (v *Views) armPoll(k journal.SessionKey, w *waiters) {
	after := v.afterFn()
	w.polls++
	n := w.polls
	w.timer = after(w.every, func() { v.poll(k, w, n) })
}

// poll is the n-th poll armed for k's waiters w: one Stat of k, taken as
// a wait's read is (saw): a change wakes every wait of k; a failed read
// leaves seen stale, so the next wait to look reads the Stat itself. The
// next poll comes PollMin later after a change or a failure, else at
// twice the interval up to PollMax. A poll stopped or replaced since it
// was armed, or whose waits all left, reads nothing.
func (v *Views) poll(k journal.SessionKey, w *waiters, n uint64) {
	v.wmu.Lock()
	if v.waits[k] != w || w.polls != n || w.timer == nil {
		v.wmu.Unlock()
		return
	}
	w.timer = nil
	gen := w.gen
	w.reads++
	read := w.reads
	v.wmu.Unlock()

	st, err := v.store.Stat(context.Background(), k)
	if errors.Is(err, journal.ErrNotFound) {
		st, err = journal.Stat{}, nil
	}

	v.wmu.Lock()
	defer v.wmu.Unlock()
	if v.waits[k] != w || v.wclosed {
		return
	}
	switch {
	case err != nil:
		w.gen++
		w.signal(nil)
		w.every = PollMin
	case v.saw(k, w, st, gen, read):
		w.signal(nil)
		w.every = PollMin
	default:
		w.every = min(2*w.every, PollMax)
	}
	v.armPoll(k, w)
}

// closeWaiters wakes every wait with ErrClosed, stops every poll, and
// refuses every later wait.
func (v *Views) closeWaiters() {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	if v.wclosed {
		return
	}
	v.wclosed = true
	close(v.done)
	for k, w := range v.waits {
		v.forgetWaiters(k, w)
	}
}

// waiting is the number of keys a wait waits on.
func (v *Views) waiting() int {
	v.wmu.Lock()
	defer v.wmu.Unlock()
	return len(v.waits)
}
