package thread

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"iter"
	"log/slog"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// ParseSessionKey reads a session key from its text form
// (SessionKey.String): an id, or a namespace, one tilde and an id, each
// of the session id grammar: bytes of [A-Za-z0-9._:-] starting with a
// letter or digit, at most journal.MaxSessionIDBytes (the namespace
// journal.MaxNamespaceBytes; journal.ValidSessionID). Every other text, one String cannot have
// written, is refused with an error wrapping ErrBadInput and
// journal.ErrBadID. Queues and URLs carry a key this way; a SessionKey
// is a JSON string too (MarshalText, UnmarshalText).
func ParseSessionKey(s string) (SessionKey, error) {
	var k SessionKey
	if err := k.UnmarshalText([]byte(s)); err != nil {
		return SessionKey{}, fmt.Errorf("%w: %w", ErrBadInput, err) // ErrBadInput reads "thread: …"
	}
	return k, nil
}

// SessionQuery selects the sessions Sessions yields: those of one
// namespace whose id sorts after After (the last id a previous page
// yielded; "" from the first), at most Limit of them (0 or less: no
// limit). There is no title, metadata or parent filter: a host that
// finds sessions by those keeps its own index, and a parent's children
// are listed by Session.Children.
type SessionQuery struct {
	Namespace string
	After     string
	Limit     int
}

// SessionInfo is what a session is, as plain data: Session.Info reads
// all of it; Sessions fills only what the stored header holds (Key,
// Definition, RequireSignedDecisions, Parent, ForkOf, CreatedAt,
// CreatedBy; Unreadable) and leaves PublicID, Title and Metadata empty, which live
// in the session's records: Session.Info reads them.
type SessionInfo struct {
	// Key names the session.
	Key SessionKey `json:"key,omitzero"`
	// Definition is the name of the definition the session runs, as its
	// header records it (ext.agent); "" when Unreadable.
	Definition string `json:"definition,omitempty"`
	// PublicID is the session's public id, the one Start gave it
	// (PublicID); "" when none. A fork has none of its own. Session.Info
	// reads it; Sessions, which does not read the records, leaves it "".
	PublicID string `json:"public_id,omitempty"`
	// RequireSignedDecisions reports that only signed decisions decide
	// the session's approvals (RequireSignedDecisions), as its header
	// records it.
	RequireSignedDecisions bool `json:"require_signed_decisions,omitempty"`
	// Parent is the session that started this one, by a subagent call or
	// Session.Delegate; the zero key for a session that is not a child.
	Parent SessionKey `json:"parent,omitzero"`
	// ForkOf is the session this one was forked from (Session.Fork);
	// the zero key for one that is not a fork. Erase does not reach
	// forks: erase each one found this way on its own.
	ForkOf SessionKey `json:"fork_of,omitzero"`
	// CreatedAt is when the session was created, as its header records
	// it, in UTC at millisecond precision: by Start, Fork or a child
	// session's creation, each on the Storage's clock (WithClock; for
	// Memory and SQLite the store's clock, for NewStorage the engine's,
	// so a skewed process records its skew). Import keeps the exported
	// session's. Only the creation writes it: a Start that attaches, a
	// wake, a compaction or another process never change it. It is
	// informational: no rule orders or expires anything by it. The zero
	// time when the header records none (a session created before weft
	// 0.27, or on a clock that read the zero time) or a value that is not
	// the one timestamp form. Session.Info and Sessions both read it from
	// the header.
	CreatedAt time.Time `json:"created_at,omitzero"`
	// CreatedBy is who created the session, as its header records it:
	// for a Start, a Fork or a Delegate the Actor the call named, else
	// the Storage's when its Actor option named one (with neither the
	// header records none, its bytes as a build before 0.27 wrote them);
	// for a subagent call's child, the parent's reserved sender, "weft:"
	// and the parent's id. Import keeps the
	// exported session's; only the creation writes it (a Start that
	// attaches and a keyed Fork retried with another Actor change
	// nothing). It is who the host said, not authenticated, and
	// informational: no rule authorizes anything by it. Like an entry's
	// Actor it survives Erase, as the header is never rewritten: use
	// opaque ids, never a name or an address. "" when the header records
	// none (no actor was named, or a session created before weft 0.27). Session.Info and Sessions both read it from the
	// header.
	CreatedBy string `json:"created_by,omitempty"`
	// Title is the session's title, the last one Start or SetInfo set;
	// "" before any. Session.Info reads it; Sessions, which does not fold
	// the session, leaves it "".
	Title string `json:"title,omitempty"`
	// Metadata is the session's metadata, Start's and every SetInfo's
	// merged in order, without the public id. Session.Info reads it;
	// Sessions, which does not fold the session, leaves it nil.
	Metadata map[string]string `json:"metadata,omitempty"`
	// Unreadable is set for a session this build cannot read: an error
	// wrapping ErrSessionTooNew (a newer weft wrote records this build
	// cannot apply; upgrade to read it) or ErrFormat (its header is of
	// another format, a *FormatError, or cannot be decoded). Such a
	// session can still be deleted, exported and erased. It is not part
	// of the JSON form.
	Unreadable error `json:"-"`
}

// sessionsPage is the number of sessions Sessions asks the store for at
// a time.
const sessionsPage = 100

// Sessions yields the sessions q selects, in byte order of id, read from
// the store as the iteration goes, a page at a time: a session created
// or deleted meanwhile may or may not be seen. A session this build
// cannot read is yielded with SessionInfo.Unreadable set, and the
// iteration goes on to the sessions after it. It ends without an error
// only once every session is yielded or the loop breaks; every other end
// is one error, yielded as the last element: ctx's error once ctx ends
// (checked before each page), ErrClosed for a closed Storage, a failure
// of the store as it is. The iterator holds nothing between the values
// it yields, so breaking out of the loop needs no cleanup, and ranging
// over it again starts a new listing with the same query.
//
// Its cost: one List per page of up to 100 sessions, and one Stat per
// session listed. A listing reads headers only: each SessionInfo holds
// what the header records (Key, Definition, RequireSignedDecisions,
// Parent, ForkOf, CreatedAt, CreatedBy), and PublicID, Title and Metadata stay empty;
// Session.Info reads them. On Memory, List scans every session the
// Storage holds.
func (st *Storage) Sessions(ctx context.Context, q SessionQuery) iter.Seq2[SessionInfo, error] {
	return func(yield func(SessionInfo, error) bool) {
		if err := ctxOverClosed(ctx, st.use()); err != nil {
			yield(SessionInfo{}, errorf("thread: sessions: %w", err))
			return
		}
		after, left := q.After, q.Limit
		for {
			page := sessionsPage
			if q.Limit > 0 {
				page = min(page, left)
			}
			var es []journal.ListEntry
			err := ctx.Err()
			if err == nil {
				es, err = st.views.List(ctx, journal.ListQuery{Namespace: q.Namespace, After: after, Limit: page})
			}
			if err != nil {
				yield(SessionInfo{}, errorf("thread: sessions: %w", err))
				return
			}
			for _, e := range es {
				after = e.Key.ID
				info, found, err := st.sessionInfo(ctx, e)
				if err != nil {
					yield(SessionInfo{}, errorf("thread: sessions: %w", err))
					return
				}
				if !found {
					continue
				}
				if !yield(info, nil) {
					return
				}
				if left--; q.Limit > 0 && left == 0 {
					return
				}
			}
			if len(es) < page {
				return
			}
		}
	}
}

// sessionInfo is the SessionInfo of listed session e. A session deleted
// since it was listed is not found. A session this build cannot read is
// found with Unreadable set; an error is a failure of the store.
func (st *Storage) sessionInfo(ctx context.Context, e journal.ListEntry) (SessionInfo, bool, error) {
	info := SessionInfo{Key: e.Key}
	if e.Header == nil {
		if e.Format != journal.Format {
			info.Unreadable = errorf("thread: session %s: %w", e.Key, &journal.FormatError{Got: e.Format})
		} else {
			info.Unreadable = errorf("thread: session %s: %w: a format-%d header this build cannot decode", e.Key, ErrFormat, journal.Format)
		}
		return info, true, nil
	}
	stat, err := st.views.Stat(ctx, e.Key)
	switch {
	case errors.Is(err, journal.ErrNotFound):
		return SessionInfo{}, false, nil
	case errors.Is(err, journal.ErrCorrupt), errors.Is(err, journal.ErrNotCanonical):
		info.Unreadable = errorf("thread: session %s: %w: %w", e.Key, ErrFormat, err)
		return info, true, nil
	case err != nil:
		return SessionInfo{}, false, err
	}
	if stat.MinReader > engine.ReaderProto {
		info.Unreadable = errorf("thread: session %s: %w: it needs reader %d, this build reads up to %d", e.Key, ErrSessionTooNew, stat.MinReader, engine.ReaderProto)
		return info, true, nil
	}
	return headerInfo(*e.Header), true, nil
}

// headerInfo is the SessionInfo stored header h holds: its key, its
// definition, its signed-decisions flag, its parent, its origin and its
// creation time.
func headerInfo(h journal.Header) SessionInfo {
	info := SessionInfo{Key: SessionKey{Namespace: h.Namespace, ID: h.ID}, Definition: engine.HeaderAgent(h),
		RequireSignedDecisions: engine.RequiresSigned(h), CreatedAt: engine.HeaderCreatedAt(h),
		CreatedBy: engine.HeaderCreatedBy(h)}
	if p := h.ParentSession(); p != "" {
		info.Parent = SessionKey{Namespace: h.Namespace, ID: p}
	}
	if h.ForkOf != nil {
		info.ForkOf = SessionKey{Namespace: h.Namespace, ID: h.ForkOf.Session}
	}
	return info
}

// Export writes the session to w in the canonical export form
// (docs/journal-format.md): its header and every record up to its head
// as stored, payloads and erasure marks included, the same bytes on
// every store. Storage.Import reads it back. A missing session fails
// with ErrNotFound, one of a format this build cannot read with a
// *FormatError. One whose store lost a record below its head fails with
// ErrDamaged: throw away what w got; so does one whose store holds records
// after its head, and w gets nothing. One whose records are too new for this build's other reads
// (ErrSessionTooNew) is copied as stored. An erased session exports as
// erased.
// Export reads no secret, writes nothing to the session, and needs no
// lease: a session being woken elsewhere exports up to the head it had
// when Export began. Every error reads "thread: export of "key": …".
func (s *Session) Export(ctx context.Context, w io.Writer) error {
	if err := s.use(); err != nil {
		return s.fail("export", err)
	}
	if err := journal.Export(ctx, s.st.views, s.key, w); err != nil {
		return s.fail("export", err)
	}
	return nil
}

// Import reads one session in the export form (Session.Export) from r and
// stores it under the key its header names, which it returns: the same
// header, records and payloads, so the same head hash. A session st
// already holds under that key is refused with an error wrapping
// ErrExists; an export that ends in the middle of a line, is damaged or not
// canonical with one wrapping ErrDamaged (or the store's reason), and
// nothing is stored. Not found, as an export does not name its head: a
// changed envelope of the last record and whole records missing at the end;
// nor is a changed payload. Keep a checksum of the file to find these.
// Reading the imported session needs the secret its header's key
// reference names: the same Keys it was created under. An Import of a
// session deleted from st restores the same header, so a Session
// reference made before the Delete reaches the restored session.
//
// Trust a file as you trust the store: Import checks its form and its
// chain, which anyone can compute, not who wrote it. Whoever can change a
// file before it is imported can put a message, a call or a grant into the
// session, and a Worker acts on them with your tools; it can also lower the
// reader level that keeps an older weft away (min_reader). Two things hold all
// the same: an approved call whose arguments were changed does not run
// (ErrDamaged), and a session under RequireSignedDecisions takes no allow
// grant without a signature behind it. The first does not hold with
// InsecureDerivedKeys, whose secret anyone can compute. Import only files your own systems
// wrote and kept.
//
// A session exported with work left is left due: a turn open (running,
// or waiting on an approval or a child), a message queued, an Async
// subagent call whose child may not exist yet, or, for a child session, an
// answer its parent may not have. After the store's Import, Import
// claims its lease and releases it at once with the store's now as the
// wake time (one Claim and one Release), so a Worker's next sweep wakes
// it and the wake sets the session's own next wake time (an approval's
// expiry, a child's deadline). An export holds one session: a Worker
// that finds a subagent call's child missing creates it anew, so import a
// session's child sessions and the session before a Worker runs on st. A finished
// child offers its answer to its parent once more there: the parent notes
// it in its records and does nothing else. An error of that step leaves the session
// stored and not due; the returned key names it, and a Send (or any
// write) to it makes it due.
func (st *Storage) Import(ctx context.Context, r io.Reader) (SessionKey, error) {
	if err := st.use(); err != nil {
		return SessionKey{}, errorf("thread: import: %w", err)
	}
	x, err := journal.ReadExport(r)
	if err != nil {
		return SessionKey{}, errorf("thread: import: %w", err)
	}
	h, err := st.views.Import(ctx, x)
	if err != nil {
		return SessionKey{}, errorf("thread: import: %w", err)
	}
	k := SessionKey{Namespace: h.Namespace, ID: h.ID}
	due := x.OpenTurn != "" || x.Reserve > 0 // the reserve: a queued message
	if !due {
		err = st.views.View(ctx, k, func(v *engine.View) error {
			due = engine.OwesChildren(v)
			return nil
		})
		if unreadable(err) {
			err = nil // no wake runs it
		}
	}
	if due {
		err = st.leaveDue(ctx, k)
	}
	if err != nil {
		return k, errorf("thread: import of %s: the session is stored, not yet due: %w", quoted(k), err)
	}
	return k, nil
}

// unreadable reports that err, a View's, is about what the session holds
// (erased, damaged, too new), not about the read.
func unreadable(err error) bool {
	for _, e := range []error{journal.ErrErased, journal.ErrSessionTooNew, engine.ErrDamaged, engine.ErrUnsupported} {
		if errors.Is(err, e) {
			return true
		}
	}
	return false
}

// leaveDue makes session k due now, on the store's clock: it claims the
// lease and releases it at once with the claim's now as the wake time.
// A lease held already is a wake under way, which leaves the next wake
// time itself; an erased session is never due.
func (st *Storage) leaveDue(ctx context.Context, k SessionKey) error {
	l, err := st.views.Claim(ctx, k, "thread/due", st.ttl, journal.ReaderRange{Lo: engine.LoopProto, Hi: engine.ReaderProto})
	switch {
	case errors.Is(err, journal.ErrLeaseHeld), errors.Is(err, journal.ErrErased):
		return nil
	case err != nil:
		return err
	}
	return st.views.Release(ctx, k, l.Token, l.Now)
}

// Delete removes the session, with its records and inbox rows, and
// every child session started from it (its subagent calls' and its
// Delegate calls': the sessions whose lineage names it), from its
// Storage. Nothing of them is left: the ids
// may be started again. Deleting a session the store does not hold
// succeeds (the one verb that does not report ErrNotFound for it), so a
// Delete that failed part way is called again. The Storage's cache drops the deleted
// sessions at once. A reference to a deleted session fails with
// ErrNotFound until a session is started (or imported) under its key
// again, which the same reference then reaches: a Session is a key, not
// a life. A Watch or a Turn.Wait begun on the deleted life ends with
// ErrNotFound instead of reading the new one. A fork is not a child: it
// is deleted on its own.
//
// Deleting a child session on its own answers its parent for it and
// wakes the parent, whoever runs it: a sync call that waits for the
// child settles with the pinned SUBAGENT_GONE line (CodeSubagentGone),
// the child is never created again, and a child its definition's
// MaxSubagents deferred is created on that wake. The parent is answered
// before the child is deleted: a Delete that fails between the two has
// answered the parent and left the child, and a repeat deletes it.
//
// Delete is retention. To remove a session's content and keep the proof
// that it was removed, Erase it.
//
// Another process holding one of the sessions in its Storage's cache
// drops it at its next read of the session, or once the session has been
// idle there for CacheIdleTTL; CacheBytes bounds the cache meanwhile.
//
// On SQLite the removed bytes may stay in the database's write-ahead log
// while another connection reads from it: once the sessions are deleted,
// Delete checkpoints the database until the log holds none of them, as
// Erase does, or until ctx ends: then the sessions are deleted and the
// error wraps ErrErasureIncomplete; a repeat, once the reader is gone,
// finishes the checkpoint. Pieces of them can stay in unused space of the
// database file until an operator runs VACUUM (see Erase).
//
// Last, Delete ends the work that still has the sessions' content in this
// process, as Erase does (ErrStillRunning).
//
// Every error reads "thread: delete of "key": …".
func (s *Session) Delete(ctx context.Context) error {
	st := s.st
	if err := s.use(); err != nil {
		return s.fail("delete", err)
	}
	own, children := engine.Delete(ctx, st.views, s.key)
	if !committed(own) {
		return s.fail("delete", errors.Join(own, children))
	}
	work := st.running.end(ctx, s.key, errDeletedRun)
	defer work.self()
	running := work.wait(ctx)
	return s.fail("delete", errors.Join(st.finishLog(ctx, s.key.Namespace, own, children), running))
}

// Erase erases the session and every child session started from it
// (its subagent calls' and its Delegate calls'), destroys the secret
// they were written under, and, on SQLite, checkpoints the database
// until none of the erased bytes are left in its files. by names the operator who asked (required: "" fails with an
// error wrapping ErrBadInput); it is not the Storage's Actor, which
// names the sender of rows. A session the store does not hold fails with
// ErrNotFound.
//
// First the content. In each session one write appends an erasure
// record whose actor is the operator by (Entry.ActorKind "operator",
// Entry.Actor by), marks the payload of every earlier record erased (no
// bytes left in the storage), drops the bodies of the session's inbox
// rows and ends its lease and wake. The records' plain facts stay (ids,
// kinds, steps, keys, states, commitments), so the session is still
// listed and its history still shows what happened, without its
// content. The actors stay among those facts: every record's and row's
// actor (Entry.Actor), the erasure record's operator, and the header's
// created_by (SessionInfo.CreatedBy). Name actors by opaque ids (a user
// id, never an email or a name), so that erasing a session leaves no
// personal data in them. An erased session is closed for writes: Start, a write and a
// wake fail with ErrErased. The
// erasure record holds no reason: a host that keeps one (a request id, a
// legal basis) keeps it in its own audit log, under the session key.
//
// Then the secret. Once the session's content is erased (by this call or an
// earlier one), Erase always calls the Storage's KeySource's Destroy
// (KeyDestroyer) for the key reference the session's header names, with ctx, even
// when erasing a child failed or ctx has ended: one Destroy covers the
// children, whose secrets derive from the session's. Erase never reads the secret,
// so it erases a session whose secret is missing or is not the
// Storage's. On a memory Storage without Keys no secret exists outside
// the process, and there is nothing to destroy. Otherwise the secret
// stays, and the error wraps ErrKeyNotDestroyed, in two cases:
//   - Destroy returned an error (ctx's own when the source gave up as
//     ctx ended) or panicked (the panic is its error), which the error
//     wraps too: call Erase again, which calls Destroy again.
//   - The secret cannot be destroyed here: the source has no Destroy (a
//     key service that derives every secret from one master key), the
//     Storage is persistent and on InsecureDerivedKeys (each secret
//     derives from the key reference the header keeps), or the session is
//     itself a child session (its secret derives from its parent's, destroyed
//     when the parent is erased). Destroy or rotate the master key in
//     the key service, or erase the parent; until then whoever holds the
//     secret can check a guess of the erased content against its stored
//     commitments.
//
// After Erase, Start and every write of the session fail with
// ErrErased, also once its secret is destroyed; a Worker's wake of it
// writes nothing and acknowledges it (Wake returns nil).
//
// Last, on SQLite, the bytes. The database's write-ahead log may still
// hold the erased bytes while another connection reads from it; Erase
// checkpoints until it holds none, or until ctx ends: then the error
// wraps ErrErasureIncomplete. Each checkpoint waits for the readers up
// to 30 seconds or ctx's deadline, whichever comes first, so give ctx a
// deadline to bound Erase. The operator calls Erase again once the
// reader is gone (or closes every connection to the database, which
// checkpoints it). A nil return does not say that the database file holds
// no piece of the content: SQLite can leave old copies in unused space,
// which no query reads, until the operator runs VACUUM and then PRAGMA
// wal_checkpoint(TRUNCATE) (docs/thread-operations.md §11). A store of the caller's (NewStorage) other than
// sqlitestore, or a wrapper around it, says in its own docs what is left
// in its files.
//
// The error says what is left: it wraps ErrErasureIncomplete while the
// log may hold erased bytes, ErrKeyNotDestroyed while the secret
// exists, both when both are left, ErrStillRunning while canceled work
// has not stopped, and the error of any session not erased; it is nil only when all of it is done. Erase is repeat-safe: a
// session erased already is skipped, Destroy is called again and the
// checkpoint runs again, so a repeat finishes whatever an Erase left. A
// child whose header this build cannot read is not erased, and its
// error is returned. A fork is not reached: it is its own session with
// its own secret, found through SessionInfo.ForkOf. Erasing a child
// session on its own answers and wakes its parent, as Delete does,
// unless the child had answered it already; the answer the child gave
// before is a record of its parent and is not erased: erase the parent
// to erase both.
//
// Erase ends the work that still has the content on this Storage: every
// wake of the session and its children, their model calls and tools, and a
// compaction or Branch summary under way. Their contexts are canceled, and
// Erase returns once they have ended and their telemetry was given to its
// provider: after that weft gives nothing of the content to telemetry, a
// Tap or a log. Work that has not stopped after 10 seconds, or when ctx
// ends, is ErrStillRunning; a repeat waits again. A tool or hook that
// erases its own session with the ctx it was given is not waited for: its
// wake is canceled as Erase returns; with another ctx, Erase waits for it. A
// Worker of another process or Storage notices at its next lease renewal,
// up to half its lease (LeaseTTL) later.
//
// The erased content leaves this process's memory at once: Erase goes
// through the Storage's cache, which every Session, Worker, child and
// fork on the Storage reads through, and drops the sessions' folds
// before it returns.
// Another process holding one of them in its Storage's cache never
// serves it again, and drops it at its next read of the session or once
// the session has been idle there for CacheIdleTTL (default 5 minutes);
// CacheBytes bounds that cache meanwhile.
//
// Every error reads "thread: erase of "key": …".
func (s *Session) Erase(ctx context.Context, by Actor) error {
	st, k := s.st, s.key
	if err := s.use(); err != nil {
		return s.fail("erase", err)
	}
	if by == "" {
		return s.fail("erase", fmt.Errorf("%w: no operator id: pass the Actor of the operator who asked for the erasure", ErrBadInput))
	}
	if err := by.check(); err != nil {
		return s.fail("erase", err)
	}
	id, err := journal.NewRecordID(rand.Reader)
	if err != nil {
		return s.fail("erase", err)
	}
	r := journal.Record{ID: id, Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical,
		Actor: &journal.Actor{Kind: "operator", ID: string(by)}}
	h, herr := journal.ReadHeader(ctx, st.views, k)
	own, children := engine.Erase(ctx, st.views, k, r)
	if !committed(own) {
		return s.fail("erase", errors.Join(own, children)) // k's content is not erased
	}
	work := st.running.end(ctx, k, errErasedRun)
	defer work.self()
	// The secret first: the work and the log may take all of ctx.
	kept := st.destroy(ctx, h, herr)
	running := work.wait(ctx)
	return s.fail("erase", errors.Join(st.finishLog(ctx, s.key.Namespace, own, children), kept, running))
}

// destroy destroys the secret of erased session h (Erase), herr the
// error of reading h: nil once the KeySource's Destroy returned nil for
// its key reference, or when no secret exists (a memory store without
// Keys), else an error wrapping ErrKeyNotDestroyed.
func (st *Storage) destroy(ctx context.Context, h journal.Header, herr error) error {
	if st.memory && st.keys == nil {
		return nil
	}
	if herr != nil {
		return fmt.Errorf("%w: %w", ErrKeyNotDestroyed, herr)
	}
	if p := h.ParentSession(); p != "" {
		return fmt.Errorf("%w: a child session's secret derives from its parent's; erase the parent %s to destroy it", ErrKeyNotDestroyed, quoted(SessionKey{Namespace: h.Namespace, ID: p}))
	}
	if st.keys == nil {
		return fmt.Errorf("%w: key_ref %q: the secret derives from the key reference (no Keys), so none can be destroyed", ErrKeyNotDestroyed, h.KeyRef)
	}
	d, ok := st.keys.(KeyDestroyer)
	if !ok {
		return fmt.Errorf("%w: key_ref %q: the KeySource cannot destroy a secret (no Destroy method)", ErrKeyNotDestroyed, h.KeyRef)
	}
	if err := destroyOf(ctx, d, h.KeyRef, hookPanickedTo(slog.Default(), SessionKey{Namespace: h.Namespace, ID: h.ID})); err != nil {
		return fmt.Errorf("%w: key_ref %q: %w", ErrKeyNotDestroyed, h.KeyRef, err)
	}
	return nil
}

// destroyOf asks d to destroy keyRef's secret, a panic in it contained
// as its error and reported to panicked: Erase ends as on an error.
func destroyOf(ctx context.Context, d KeyDestroyer, keyRef string, panicked func(hook string, p any)) (err error) {
	defer func() {
		if p := recover(); p != nil {
			panicked("KeyDestroyer", p)
			err = fmt.Errorf("the KeySource's Destroy panicked: %v", p)
		}
	}()
	return d.Destroy(ctx, keyRef)
}

// The wait between two tries to finish an erasure that is not yet
// complete: it doubles from the first to the last.
const (
	logWaitFirst = 50 * time.Millisecond
	logWaitLast  = 2 * time.Second
)

// finishLog returns what is left of an Erase or a Delete of a session
// whose own error is own and its children's children (engine.Erase),
// having waited for the store's files when one of them wraps
// ErrErasureIncomplete: the write committed, and removed bytes may still
// be in the write-ahead log while another connection reads it. It tries
// again until the store says they are gone or ctx ends: with a Delete of
// a session that does not exist, in the same namespace (a store may keep
// a file per tenant), which removes nothing (the session's own key may be
// another life's by now) and ends, as every Delete does, by
// clearing the log. That is journal.Store's own method, so it reaches a
// store under a wrapper too.
func (st *Storage) finishLog(ctx context.Context, namespace string, own, children error) error {
	left := errors.Join(own, children)
	if !committed(own) || !errors.Is(left, ErrErasureIncomplete) {
		return left
	}
	failed := withoutIncomplete(children)
	for wait := logWaitFirst; ctx.Err() == nil; wait = min(2*wait, logWaitLast) {
		err := st.views.Delete(ctx, SessionKey{Namespace: namespace, ID: NewSessionID()})
		switch {
		case err == nil:
			return failed
		case errors.Is(err, ErrErasureIncomplete):
			left = errors.Join(failed, err)
		case ctx.Err() == nil:
			return errors.Join(left, err)
		}
		// A real timer, not the Storage's clock: the wait is for another
		// connection to let go of the log, which no time rule of a session
		// governs, and a clock a test holds still must not hold it.
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
		case <-t.C:
		}
		t.Stop()
	}
	return left
}

// committed reports whether a store's Erase or Delete of one session,
// which returned err, committed: it returned nil, or an error wrapping
// ErrErasureIncomplete, which a store returns when only its checkpoint
// did not finish, the write itself committed.
func committed(err error) bool {
	return err == nil || errors.Is(err, ErrErasureIncomplete)
}

// withoutIncomplete is children, the errors.Join of one error per child
// session (engine.Erase, engine.Delete), without the errors of the
// children whose write committed (committed).
func withoutIncomplete(children error) error {
	j, ok := children.(interface{ Unwrap() []error })
	if !ok {
		return children // nil
	}
	var keep []error
	for _, e := range j.Unwrap() {
		if !committed(e) {
			keep = append(keep, e)
		}
	}
	return errors.Join(keep...)
}
