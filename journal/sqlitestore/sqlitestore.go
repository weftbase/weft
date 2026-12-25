package sqlitestore

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"strconv"
	"strings"
	"time"

	"modernc.org/sqlite" // the "sqlite" database/sql driver.
	sqlite3 "modernc.org/sqlite/lib"

	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// schemaVersion names the layout below. Open refuses a file that carries
// another one.
const schemaVersion = "7"

// schema is the store's layout. Times are milliseconds since the Unix
// epoch on the store clock. sessions.inbox_seq is the last inbox seq
// minted, and inbox_open the count of unconsumed rows: both live on the
// session row so every cap check is one read of that row; Stat reports
// inbox_seq as InboxSeq. sessions.nonce is minted at each Create and
// Import and carried by lease tokens; Stat and Claim report only its
// digest (journal.IncarnationOf). The header's Gen lives only in the
// header bytes. sessions.erased is 1 once Erase ran.
// sessions.parent is the header's lineage parent session ("": none),
// set at Create or Import and indexed, so List finds a parent's children
// without a scan of the namespace (schema 6). sessions.reserve and
// sessions.open_turn are the last journal.Batch.Reserve and OpenTurn
// (schema 7).
const schema = `
CREATE TABLE IF NOT EXISTS meta (
	k TEXT PRIMARY KEY,
	v TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS sessions (
	ns          TEXT NOT NULL,
	id          TEXT NOT NULL,
	nonce       TEXT NOT NULL,
	header      BLOB NOT NULL,
	min_reader  INTEGER NOT NULL,
	epoch       INTEGER NOT NULL,
	holder      TEXT NOT NULL,
	lease_until INTEGER NOT NULL,
	wake_at     INTEGER,
	head_seq    INTEGER NOT NULL,
	head_hash   TEXT NOT NULL,
	inbox_seq   INTEGER NOT NULL,
	inbox_open  INTEGER NOT NULL,
	erased      INTEGER NOT NULL DEFAULT 0,
	parent      TEXT NOT NULL DEFAULT '',
	reserve     INTEGER NOT NULL DEFAULT 0,
	open_turn   TEXT NOT NULL DEFAULT '',
	PRIMARY KEY (ns, id)
);
CREATE INDEX IF NOT EXISTS sessions_wake ON sessions (wake_at) WHERE wake_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS sessions_parent ON sessions (ns, parent, id) WHERE parent != '';
CREATE TABLE IF NOT EXISTS records (
	ns        TEXT NOT NULL,
	id        TEXT NOT NULL,
	seq       INTEGER NOT NULL,
	rid       TEXT NOT NULL,
	env       BLOB NOT NULL,
	p_state   TEXT NOT NULL,
	p_codec   TEXT NOT NULL,
	p_key_ref TEXT NOT NULL,
	p_size    INTEGER NOT NULL,
	p_inline  BLOB,
	p_blob    TEXT NOT NULL,
	PRIMARY KEY (ns, id, seq),
	UNIQUE (ns, id, rid)
);
CREATE TABLE IF NOT EXISTS inbox (
	ns          TEXT NOT NULL,
	id          TEXT NOT NULL,
	iseq        INTEGER NOT NULL,
	dedupe      TEXT NOT NULL,
	kind        TEXT NOT NULL,
	from_id     TEXT NOT NULL,
	target      TEXT NOT NULL,
	attempt     INTEGER NOT NULL,
	head        BLOB,
	payload     BLOB,
	at          INTEGER NOT NULL,
	consumed_by INTEGER,
	PRIMARY KEY (ns, id, iseq),
	UNIQUE (ns, id, dedupe)
);
CREATE INDEX IF NOT EXISTS inbox_open ON inbox (ns, id, iseq) WHERE consumed_by IS NULL;
`

// busyTimeout bounds how long a connection waits for another one's write
// lock before the call fails.
const busyTimeout = 30 * time.Second

// How writers of several processes share the file. SQLite's write lock is no
// queue: a writer that finds it taken asks again, and a process whose next
// write is ready at once takes it in between. So a waiting writer asks
// every lockRetry to 2*lockRetry, and a Store that has written for
// writeTurn with no gap leaves the file free for writeGap, long enough
// for a waiting one to ask. The gaps take at most writeGap/writeTurn (2%)
// of the time of a Store that never stops writing, and none of another's.
const (
	lockRetry = time.Millisecond
	writeTurn = 100 * time.Millisecond
	writeGap  = 2 * time.Millisecond
)

// checkpointRetry is the pause between two tries of Checkpoint while
// another connection runs one.
const checkpointRetry = 10 * time.Millisecond

// restoreBusyTimeout sets busyTimeout again after a call that changed it.
var restoreBusyTimeout = fmt.Sprintf("PRAGMA busy_timeout = %d", busyTimeout.Milliseconds())

// dsnParams: every write transaction is BEGIN IMMEDIATE; a locked file is
// waited on for busyTimeout; an fsync per commit; secure_delete on, so a
// cell an update overwrites or a delete frees, and every page a delete
// frees, is zeroed (byte erasure, Erase and Delete). WAL mode is set by
// Open once the file's layout is accepted, since it changes the file; it
// then persists in the file.
var dsnParams = "_txlock=immediate" +
	"&_pragma=busy_timeout(" + strconv.FormatInt(busyTimeout.Milliseconds(), 10) + ")" +
	"&_pragma=synchronous(FULL)" +
	"&_pragma=secure_delete(ON)"

// The statements the store runs, prepared once by Open.
const (
	sessionCols = `header, nonce, epoch, holder, lease_until, min_reader, head_seq, head_hash, inbox_seq, inbox_open, wake_at, erased, reserve, open_turn`
	inboxCols   = `iseq, dedupe, kind, from_id, target, attempt, head, payload, at, consumed_by`

	qSession = `SELECT ` + sessionCols + ` FROM sessions WHERE ns = ? AND id = ?`
	qCreate  = `INSERT INTO sessions (ns, id, nonce, header, min_reader, epoch, holder, lease_until,
		head_seq, head_hash, inbox_seq, inbox_open, parent) VALUES (?, ?, ?, ?, 0, 0, '', 0, 0, ?, 0, 0, ?)
		ON CONFLICT (ns, id) DO NOTHING`
	qImport = `INSERT INTO sessions (ns, id, nonce, header, min_reader, epoch, holder, lease_until,
		head_seq, head_hash, inbox_seq, inbox_open, erased, parent, reserve, open_turn) VALUES (?, ?, ?, ?, ?, ?, '', 0, ?, ?, 0, 0, ?, ?, ?, ?)
		ON CONFLICT (ns, id) DO NOTHING`
	qClaim   = `UPDATE sessions SET epoch = ?, holder = ?, lease_until = ? WHERE ns = ? AND id = ?`
	qRenew   = `UPDATE sessions SET lease_until = ? WHERE ns = ? AND id = ?`
	qRelease = `UPDATE sessions SET holder = '', lease_until = 0, wake_at = ? WHERE ns = ? AND id = ?`
	qHead    = `UPDATE sessions SET head_seq = ?, head_hash = ?, min_reader = ?, inbox_open = ?, wake_at = ?, reserve = ?, open_turn = ?
		WHERE ns = ? AND id = ?`
	qOffered = `UPDATE sessions SET inbox_seq = ?, inbox_open = ?, wake_at = ? WHERE ns = ? AND id = ?`
	qRecords = `SELECT env, p_state, p_codec, p_key_ref, p_size, p_inline, p_blob FROM records
		WHERE ns = ? AND id = ? AND seq > ? ORDER BY seq LIMIT ?`
	qStored = `SELECT rid, seq, env FROM records
		WHERE ns = ? AND id = ? AND rid IN (SELECT value FROM json_each(?))`
	qInsertRecord = `INSERT INTO records (ns, id, seq, rid, env, p_state, p_codec, p_key_ref, p_size, p_inline, p_blob)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	qConsume = `UPDATE inbox SET consumed_by = ?
		WHERE ns = ? AND id = ? AND consumed_by IS NULL AND iseq IN (SELECT value FROM json_each(?))`
	qDedupe      = `SELECT ` + inboxCols + ` FROM inbox WHERE ns = ? AND id = ? AND dedupe = ?`
	qInsertInbox = `INSERT INTO inbox (ns, id, iseq, dedupe, kind, from_id, target, attempt, head, payload, at)
		VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)`
	qInbox = `SELECT ` + inboxCols + ` FROM inbox
		WHERE ns = ? AND id = ? AND consumed_by IS NULL ORDER BY iseq LIMIT ?`
	qOpenKinds = `SELECT kind, COUNT(*) FROM inbox
		WHERE ns = ? AND id = ? AND consumed_by IS NULL GROUP BY kind`
	qErasePayloads = `UPDATE records SET p_state = ?, p_size = 0, p_inline = NULL, p_blob = ''
		WHERE ns = ? AND id = ? AND (p_state != '' OR p_inline IS NOT NULL OR p_blob != '' OR p_size != 0)`
	qEraseInbox = `UPDATE inbox SET head = NULL, payload = NULL WHERE ns = ? AND id = ?`
	qErased     = `UPDATE sessions SET erased = 1, holder = '', lease_until = 0, wake_at = NULL,
		head_seq = ?, head_hash = ?, epoch = ? WHERE ns = ? AND id = ?`
	qDeleteRecords  = `DELETE FROM records WHERE ns = ? AND id = ?`
	qDeleteInbox    = `DELETE FROM inbox WHERE ns = ? AND id = ?`
	qDeleteSessions = `DELETE FROM sessions WHERE ns = ? AND id = ?`
	qList           = `SELECT id, header FROM sessions WHERE ns = ? AND id > ? ORDER BY id LIMIT ?`
	// parent != '' says nothing new (List asks for a set parent only), but
	// SQLite takes the partial index sessions_parent for no query without it.
	qListParent = `SELECT id, header FROM sessions WHERE ns = ? AND parent = ? AND parent != '' AND id > ? ORDER BY id LIMIT ?`
	qDue        = `SELECT ns, id FROM sessions WHERE wake_at IS NOT NULL AND wake_at <= ?
		AND (holder = '' OR lease_until <= ?)`
)

// stmts are the prepared statements, one per query above.
type stmts struct {
	session, create, imprt, claim, renew, release, head, offered *sql.Stmt
	records, stored, insertRecord, consume                       *sql.Stmt
	dedupe, insertInbox, inbox, openKinds                        *sql.Stmt
	erasePayloads, eraseInbox, erased                            *sql.Stmt
	deleteRecords, deleteInbox, deleteSessions, list, due        *sql.Stmt
	listParent                                                   *sql.Stmt
}

// Store is the SQLite journal store. It implements journal.Store and
// journal.Wakes. It is safe for concurrent use, and any
// number of Store values may open the same file.
type Store struct {
	db  *sql.DB
	now func() time.Time
	q   stmts
	all []*sql.Stmt
	// eraseWait bounds how long the truncating checkpoint waits for the
	// log's readers (busyTimeout; tests lower it).
	eraseWait time.Duration
	// turnSince is when the Store's writes began to follow each other with
	// no writeGap between them, and wroteAt the end of the last one. The
	// holder of the one connection reads and sets them.
	turnSince, wroteAt time.Time
}

// ErrLayout: Open found a file that is not a journal file of this
// layout: no SQLite database at all (the driver's error is its cause),
// tables with no meta table (a foreign file), or a meta table that names
// no schema_version or another one. Nothing in it is changed.
var ErrLayout = errors.New("sqlitestore: not a journal file of this layout")

var (
	_ journal.Store = (*Store)(nil)
	_ journal.Wakes = (*Store)(nil)
)

// Open opens the database file at path, creating it and its tables if
// needed. now is the store clock: every time rule reads it, never the
// wall clock (J6). A file of another layout is refused with ErrLayout and
// left unchanged. "" and ":memory:" name no file (SQLite would keep the
// sessions until Close and then drop them) and are refused: memstore keeps
// sessions in memory.
func Open(path string, now func() time.Time) (*Store, error) {
	if path == "" || path == ":memory:" {
		return nil, fmt.Errorf("sqlitestore: open %q: it names no file, so nothing would be kept: give a file path, or use memstore (thread.Memory) to keep sessions in memory", path)
	}
	esc := strings.NewReplacer("%", "%25", "?", "%3f", "#", "%23").Replace(path)
	db, err := sql.Open("sqlite", "file:"+esc+"?"+dsnParams)
	if err != nil {
		return nil, fmt.Errorf("sqlitestore: open %s: %w", path, err)
	}
	// One connection per Store: its statements are prepared once, and the
	// Store's own calls queue in Go rather than on the file lock.
	db.SetMaxOpenConns(1)
	s := &Store{db: db, now: now, eraseWait: busyTimeout}
	if err := s.init(path); err != nil {
		_ = db.Close()
		return nil, err
	}
	return s, nil
}

// init checks the file's layout before any DDL, creates the tables only
// in an empty database, sets WAL mode and prepares the statements. Its
// errors name the path and carry the package prefix once.
func (s *Store) init(path string) error {
	ctx := context.Background()
	fail := func(err error) error {
		if e, ok := errors.AsType[*sqlite.Error](err); ok && e.Code()&0xff == sqlite3.SQLITE_NOTADB {
			return fmt.Errorf("%w: %s: %w", ErrLayout, path, err) // not an SQLite database at all
		}
		return fmt.Errorf("sqlitestore: open %s: %w", path, err)
	}
	refused, err := s.accept(ctx)
	switch {
	case err != nil:
		return fail(err)
	case refused == legacyThread:
		return fmt.Errorf("%w: %s: %s: %w", ErrLayout, path, refused, &journal.FormatError{Got: legacyFormat})
	case refused != "":
		return fmt.Errorf("%w: %s: %s", ErrLayout, path, refused)
	}
	if _, err := s.db.ExecContext(ctx, `PRAGMA journal_mode = WAL`); err != nil {
		return fail(err)
	}
	for _, p := range []struct {
		dst **sql.Stmt
		q   string
	}{
		{&s.q.session, qSession}, {&s.q.create, qCreate}, {&s.q.imprt, qImport}, {&s.q.claim, qClaim}, {&s.q.renew, qRenew},
		{&s.q.release, qRelease}, {&s.q.head, qHead}, {&s.q.offered, qOffered}, {&s.q.records, qRecords},
		{&s.q.stored, qStored}, {&s.q.insertRecord, qInsertRecord}, {&s.q.consume, qConsume},
		{&s.q.dedupe, qDedupe}, {&s.q.insertInbox, qInsertInbox}, {&s.q.inbox, qInbox},
		{&s.q.openKinds, qOpenKinds},
		{&s.q.erasePayloads, qErasePayloads}, {&s.q.eraseInbox, qEraseInbox}, {&s.q.erased, qErased},
		{&s.q.deleteRecords, qDeleteRecords}, {&s.q.deleteInbox, qDeleteInbox},
		{&s.q.deleteSessions, qDeleteSessions}, {&s.q.list, qList}, {&s.q.listParent, qListParent}, {&s.q.due, qDue},
	} {
		st, err := s.db.PrepareContext(ctx, p.q)
		if err != nil {
			return fail(err)
		}
		*p.dst = st
		s.all = append(s.all, st)
	}
	return nil
}

// accept runs layout in one write transaction, committed unless the file
// is refused.
func (s *Store) accept(ctx context.Context) (refused string, err error) {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return "", err
	}
	defer func() { _ = conn.Close() }()
	tx, err := s.lock(ctx, conn)
	if err != nil {
		return "", err
	}
	if refused, err = layout(ctx, tx); err != nil || refused != "" {
		_ = tx.Rollback()
		return refused, err
	}
	return "", tx.Commit()
}

// legacyThread is the refusal of a weft 0.25 thread/sqlite file (it has
// a thread_migrations table): its sessions are format 7, which is not
// migrated, so Open also wraps a *journal.FormatError.
const legacyThread = "a weft 0.25 thread file"

// legacyFormat is the session format of a weft 0.25 thread/sqlite file:
// the Got of the *journal.FormatError its refusal wraps.
const legacyFormat = 7

// layout accepts a file of this layout, or an empty database, which it
// gives the tables and the version. For any other file it writes nothing
// and returns why it is refused (ErrLayout).
func layout(ctx context.Context, tx *sql.Tx) (refused string, err error) {
	var tables, meta, legacy int
	if err := tx.QueryRowContext(ctx, `SELECT count(*), count(*) FILTER (WHERE name = 'meta'),
		count(*) FILTER (WHERE name = 'thread_migrations')
		FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%'`).Scan(&tables, &meta, &legacy); err != nil {
		return "", err
	}
	switch {
	case legacy > 0 && meta == 0:
		return legacyThread, nil
	case tables == 0:
		if _, err := tx.ExecContext(ctx, schema); err != nil {
			return "", err
		}
		_, err := tx.ExecContext(ctx, `INSERT INTO meta (k, v) VALUES ('schema_version', ?)`, schemaVersion)
		return "", err
	case meta == 0:
		return fmt.Sprintf("%d tables and no meta table", tables), nil
	}
	var v string
	err = tx.QueryRowContext(ctx, `SELECT v FROM meta WHERE k = 'schema_version'`).Scan(&v)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return "meta names no schema_version", nil
	case err != nil:
		return "unreadable meta table: " + err.Error(), nil
	case v != schemaVersion:
		return fmt.Sprintf("schema version %q, want %q", v, schemaVersion), nil
	}
	return "", nil
}

// Close closes the statements and the database handle.
func (s *Store) Close() error {
	var errs []error
	for _, st := range s.all {
		errs = append(errs, st.Close())
	}
	errs = append(errs, s.db.Close())
	if err := errors.Join(errs...); err != nil {
		return fmt.Errorf("sqlitestore: close: %w", err)
	}
	return nil
}

// write runs f in one BEGIN IMMEDIATE transaction. now is the store clock
// read once after the write lock is held, truncated to the millisecond:
// a call that waited on the lock judges leases by the time it got it.
func (s *Store) write(ctx context.Context, f func(tx *sql.Tx, now time.Time) error) error {
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("sqlitestore: begin: %w", err)
	}
	defer func() { _ = conn.Close() }()
	tx, err := s.lock(ctx, conn)
	if err != nil {
		return fmt.Errorf("sqlitestore: begin: %w", err)
	}
	defer func() { s.wroteAt = time.Now() }()
	return finish(tx, func(tx *sql.Tx) error { return f(tx, journal.CanonicalTime(s.now())) })
}

// lock begins a write transaction on conn, the Store's one connection. It
// waits for another connection's write lock up to busyTimeout, and gives
// waiting writers their gap first when the Store's turn is over.
func (s *Store) lock(ctx context.Context, conn *sql.Conn) (*sql.Tx, error) {
	start := time.Now()
	switch {
	case start.Sub(s.wroteAt) >= writeGap:
		s.turnSince = start
	case start.Sub(s.turnSince) >= writeTurn:
		if err := pause(ctx, writeGap); err != nil {
			return nil, err
		}
		s.turnSince = time.Now()
	}
	// SQLite's own wait sleeps up to 100 ms between two tries: it is off
	// for the BEGIN alone. The PRAGMA may have run also when it fails.
	defer func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), restoreBusyTimeout)
	}()
	if _, err := conn.ExecContext(ctx, "PRAGMA busy_timeout = 0"); err != nil {
		return nil, err
	}
	for {
		tx, err := conn.BeginTx(ctx, nil)
		if e, ok := errors.AsType[*sqlite.Error](err); !ok || e.Code()&0xff != sqlite3.SQLITE_BUSY || time.Since(start) >= busyTimeout {
			return tx, err
		}
		if err := pause(ctx, lockRetry+rand.N(lockRetry)); err != nil {
			return nil, err
		}
	}
}

// pause sleeps for d, or until ctx ends, whose error it returns.
func pause(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// view runs f in one read-only (deferred) transaction: every query in f
// reads the same snapshot.
func (s *Store) view(ctx context.Context, f func(*sql.Tx) error) error {
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("sqlitestore: begin: %w", err)
	}
	return finish(tx, f)
}

// finish runs f in tx and commits it, or rolls it back when f fails.
func finish(tx *sql.Tx, f func(*sql.Tx) error) error {
	if err := f(tx); err != nil {
		_ = tx.Rollback()
		return err
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("sqlitestore: commit: %w", err)
	}
	return nil
}

// dbErr wraps an error of the database driver. Store errors (journal
// sentinels and types) pass through unwrapped.
func dbErr(op string, err error) error {
	if err == nil {
		return nil
	}
	return fmt.Errorf("sqlitestore: %s: %w", op, err)
}

// fromWakeMS is the wake_at column's time: NULL is no wake (the zero
// time), and any value is a wake, read as it is.
func fromWakeMS(v sql.NullInt64) time.Time {
	if !v.Valid {
		return time.Time{}
	}
	return time.UnixMilli(v.Int64).UTC()
}

// wakeCol is the wake_at column's value for wake w (journal.WakeTime):
// NULL for no wake.
func wakeCol(w time.Time) sql.NullInt64 {
	if w = journal.WakeTime(w); w.IsZero() {
		return sql.NullInt64{}
	}
	return sql.NullInt64{Int64: journal.MS(w), Valid: true}
}

// session is a sessions row. header holds the stored header bytes; only
// the methods that read the header decode it.
type session struct {
	header     []byte
	nonce      string
	epoch      uint64
	holder     string
	leaseUntil int64
	minReader  journal.Proto
	headSeq    uint64
	headHash   string
	inboxSeq   uint64
	inboxOpen  uint64
	wakeAt     sql.NullInt64
	erased     bool
	reserve    int64
	openTurn   string
}

// loadSession reads the session row through st (s.q.session, bound to a
// transaction or not). A missing session is ErrNotFound.
func loadSession(ctx context.Context, st *sql.Stmt, k journal.SessionKey) (session, error) {
	var ss session
	err := st.QueryRowContext(ctx, k.Namespace, k.ID).Scan(&ss.header, &ss.nonce, &ss.epoch, &ss.holder,
		&ss.leaseUntil, &ss.minReader, &ss.headSeq, &ss.headHash, &ss.inboxSeq, &ss.inboxOpen, &ss.wakeAt, &ss.erased, &ss.reserve, &ss.openTurn)
	if errors.Is(err, sql.ErrNoRows) {
		return ss, journal.Errorf(journal.ErrNotFound, "%q/%q", k.Namespace, k.ID)
	}
	return ss, dbErr("load session", err)
}

// readSession loads the session row and decodes its stored header: the
// read of every method that reads the header (Stat, Read, Claim, Offer).
// A header of another format is a *journal.FormatError; the header is
// never re-validated (J1).
func readSession(ctx context.Context, st *sql.Stmt, k journal.SessionKey) (session, journal.Header, error) {
	ss, err := loadSession(ctx, st, k)
	if err != nil {
		return ss, journal.Header{}, err
	}
	h, err := journal.DecodeStoredHeader(ss.header)
	if err != nil {
		return ss, h, fmt.Errorf("sqlitestore: decode header: %w", err)
	}
	return ss, h, nil
}

// fence checks that tok is the session's current, live lease at now
// (journal.LeaseState.Fence).
func (ss session) fence(tok string, now time.Time) error {
	return journal.LeaseState{Nonce: ss.nonce, Epoch: ss.epoch, Holder: ss.holder, Until: journal.FromMS(ss.leaseUntil)}.Fence(tok, now)
}

// Create implements journal.Store.
func (s *Store) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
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
	err = s.write(ctx, func(tx *sql.Tx, _ time.Time) error {
		res, err := tx.StmtContext(ctx, s.q.create).ExecContext(ctx,
			h.Namespace, h.ID, nonce, hb, journal.ChainHash(hb), stored.ParentSession())
		if err != nil {
			return dbErr("create", err)
		}
		if n, err := res.RowsAffected(); err != nil {
			return dbErr("create", err)
		} else if n == 0 {
			return journal.Errorf(journal.ErrExists, "%q/%q", h.Namespace, h.ID)
		}
		return nil
	})
	if err != nil {
		return h, err
	}
	return stored, nil
}

// Import implements journal.Store: the session row and every record in
// one transaction.
func (s *Store) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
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
	k := journal.SessionKey{Namespace: c.Header.Namespace, ID: c.Header.ID}
	err = s.write(ctx, func(tx *sql.Tx, _ time.Time) error {
		res, err := tx.StmtContext(ctx, s.q.imprt).ExecContext(ctx, k.Namespace, k.ID, nonce, x.Header,
			x.MinReader, c.Epoch, len(x.Records), c.HeadHash, c.Erased, c.Header.ParentSession(), x.Reserve, x.OpenTurn)
		if err != nil {
			return dbErr("import", err)
		}
		if n, err := res.RowsAffected(); err != nil {
			return dbErr("import", err)
		} else if n == 0 {
			return journal.Errorf(journal.ErrExists, "%q/%q", k.Namespace, k.ID)
		}
		ins := tx.StmtContext(ctx, s.q.insertRecord)
		for i, xr := range x.Records {
			p := xr.Payload
			if _, err := ins.ExecContext(ctx, k.Namespace, k.ID, i+1, c.IDs[i], xr.Envelope,
				p.State, p.Codec, p.KeyRef, p.Size, p.Inline, p.Blob); err != nil {
				return dbErr("import record", err)
			}
		}
		return nil
	})
	if err != nil {
		return journal.Header{}, err
	}
	return c.Header, nil
}

// Stat implements journal.Store.
func (s *Store) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return journal.Stat{}, err
	}
	ss, h, err := readSession(ctx, s.q.session, k)
	if err != nil {
		return journal.Stat{}, err
	}
	status := journal.StatusOpen
	if ss.erased {
		status = journal.StatusErased
	}
	return journal.Stat{HeadSeq: ss.headSeq, HeadHash: ss.headHash, Epoch: ss.epoch, Gen: h.Gen,
		MinReader: ss.minReader, Status: status, Holder: ss.holder, LeaseUntil: journal.FromMS(ss.leaseUntil),
		WakeAt: fromWakeMS(ss.wakeAt), Reserve: ss.reserve, OpenTurn: ss.openTurn,
		Incarnation: journal.IncarnationOf(ss.nonce), InboxSeq: ss.inboxSeq}, nil
}

// Read implements journal.Store. The header check and the records come
// from one snapshot.
func (s *Store) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = -1
	}
	var out []journal.StoredRecord
	err := s.view(ctx, func(tx *sql.Tx) error {
		ss, _, err := readSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		// An after with the high bit set is not an SQLite integer. A
		// record past the head is returned: only a damaged file has one,
		// and the readers refuse it.
		if after > math.MaxInt64 {
			return nil
		}
		rows, err := tx.StmtContext(ctx, s.q.records).QueryContext(ctx, k.Namespace, k.ID, after, limit)
		if err != nil {
			return dbErr("read", err)
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			var env []byte
			var p journal.PayloadRef
			if err := rows.Scan(&env, &p.State, &p.Codec, &p.KeyRef, &p.Size, &p.Inline, &p.Blob); err != nil {
				return dbErr("read", err)
			}
			rec, err := journal.DecodeEnvelope(env)
			if err != nil {
				return fmt.Errorf("sqlitestore: read: seq %d: %w", after+uint64(len(out))+1, err)
			}
			rec.Payload = p
			if out == nil {
				// The page the session row promises: a hint, never a bound.
				n := min(max(ss.headSeq, after)-after, journal.MaxSegmentRecords)
				if limit > 0 {
					n = min(n, uint64(limit))
				}
				out = make([]journal.StoredRecord, 0, n)
			}
			out = append(out, journal.StoredRecord{Record: rec, Envelope: env})
		}
		return dbErr("read", rows.Err())
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// Claim implements journal.Store.
func (s *Store) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return journal.Lease{}, err
	}
	if err := journal.CheckClaim(holder, ttl); err != nil {
		return journal.Lease{}, err
	}
	var l journal.Lease
	err := s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		ss, h, err := readSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		if ss.erased {
			return erased(k)
		}
		if ss.holder != "" && ss.leaseUntil > journal.MS(now) {
			return journal.Errorf(journal.ErrLeaseHeld, "held until %s", journal.FromMS(ss.leaseUntil).Format(time.RFC3339Nano))
		}
		if ss.minReader > r.Hi {
			return journal.Errorf(journal.ErrSessionTooNew, "min_reader %d above reader %d", ss.minReader, r.Hi)
		}
		epoch := ss.epoch + 1
		if _, err := tx.StmtContext(ctx, s.q.claim).ExecContext(ctx, epoch, holder, journal.MS(now.Add(ttl)), k.Namespace, k.ID); err != nil {
			return dbErr("claim", err)
		}
		l = journal.Lease{Token: journal.LeaseToken(ss.nonce, epoch), HeadSeq: ss.headSeq, HeadHash: ss.headHash,
			Now: now, Header: h, Epoch: epoch, Incarnation: journal.IncarnationOf(ss.nonce)}
		return nil
	})
	return l, err
}

// Renew implements journal.Store.
func (s *Store) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (now, until time.Time, err error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return time.Time{}, time.Time{}, err
	}
	if err := journal.CheckTTL(ttl); err != nil {
		return time.Time{}, time.Time{}, err
	}
	err = s.write(ctx, func(tx *sql.Tx, t time.Time) error {
		ss, err := loadSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		if err := ss.fence(token, t); err != nil {
			return err
		}
		u := journal.CanonicalTime(t.Add(ttl))
		if _, err := tx.StmtContext(ctx, s.q.renew).ExecContext(ctx, journal.MS(u), k.Namespace, k.ID); err != nil {
			return dbErr("renew", err)
		}
		now, until = t, u
		return nil
	})
	if err != nil {
		return time.Time{}, time.Time{}, err
	}
	return now, until, nil
}

// Release implements journal.Store. It and Offer serialize on the file's
// write lock, so a row offered after the writer's last Inbox read is seen
// here.
func (s *Store) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return err
	}
	return s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		ss, err := loadSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		if err := ss.fence(token, now); err != nil {
			return err
		}
		if ss.inboxOpen > 0 {
			return journal.Errorf(journal.ErrInboxNotEmpty, "%d unconsumed rows", ss.inboxOpen)
		}
		_, err = tx.StmtContext(ctx, s.q.release).ExecContext(ctx, wakeCol(wake), k.Namespace, k.ID)
		return dbErr("release", err)
	})
}

// jsonList encodes v as a JSON array for json_each.
func jsonList[T any](v []T) (string, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return "", fmt.Errorf("sqlitestore: encode list: %w", err)
	}
	return string(b), nil
}

// storedRecord is a record already stored under a batch's record id.
type storedRecord struct {
	seq uint64
	env []byte
}

// Append implements journal.Store.
func (s *Store) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return nil, time.Time{}, err
	}
	writer, err := journal.PrepareBatch(b.Records)
	if err != nil {
		return nil, time.Time{}, err
	}
	ids := make([]string, len(b.Records))
	for i, r := range b.Records {
		ids[i] = r.ID
	}
	idList, err := jsonList(ids)
	if err != nil {
		return nil, time.Time{}, err
	}
	consumeList, err := jsonList(b.Consume)
	if err != nil {
		return nil, time.Time{}, err
	}
	var seqs []uint64
	var at time.Time
	err = s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		ss, err := loadSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		// 1. A repeat: every id stored with the same writer-side envelope
		// Some ids stored, or one with other content: a conflict.
		stored, err := s.storedRecords(ctx, tx, k, idList)
		if err != nil {
			return err
		}
		seqs, at, err = journal.JudgeRepeat(b.Records, writer, func(id string) (uint64, []byte, bool) {
			sr, ok := stored[id]
			return sr.seq, sr.env, ok
		})
		if err != nil || seqs != nil {
			return err
		}
		if ss.erased {
			return erased(k)
		}
		// 2. The token. 3. After.
		if err := ss.fence(c.Token, now); err != nil {
			return err
		}
		if c.After != ss.headSeq {
			return journal.Errorf(journal.ErrStaleSeq, "after %d, head %d", c.After, ss.headSeq)
		}
		envs, headHash, err := journal.SealBatch(b.Records, ss.headSeq, ss.epoch, now, ss.headHash)
		if err != nil {
			return err
		}
		// A row named twice is refused here; a missing or consumed one by
		// the consume update's count below.
		if err := journal.CheckConsume(b.Consume, func(uint64) bool { return true }); err != nil {
			return err
		}
		held, err := s.held(ctx, tx, k, ss.inboxOpen)
		if err != nil {
			return err
		}
		before := journal.Room{Head: ss.headSeq, Reserve: ss.reserve, Held: held, OpenTurn: ss.openTurn}
		at = now
		ins := tx.StmtContext(ctx, s.q.insertRecord)
		for i, r := range b.Records {
			seq := ss.headSeq + uint64(i) + 1
			p := r.Payload
			if _, err := ins.ExecContext(ctx, k.Namespace, k.ID, seq, r.ID, envs[i],
				p.State, p.Codec, p.KeyRef, p.Size, p.Inline, p.Blob); err != nil {
				return dbErr("insert record", err)
			}
			seqs = append(seqs, seq)
		}
		// Consumed rows are marked with the batch's first seq.
		open := ss.inboxOpen
		if len(b.Consume) > 0 {
			res, err := tx.StmtContext(ctx, s.q.consume).ExecContext(ctx, seqs[0], k.Namespace, k.ID, consumeList)
			if err != nil {
				return dbErr("consume", err)
			}
			n, err := res.RowsAffected()
			if err != nil {
				return dbErr("consume", err)
			}
			if n != int64(len(b.Consume)) {
				return journal.Errorf(journal.ErrConflict, "%d of %d inbox rows missing or already consumed",
					int64(len(b.Consume))-n, len(b.Consume))
			}
			open -= uint64(n)
			if held, err = s.held(ctx, tx, k, open); err != nil {
				return err
			}
		}
		// Judged once the rows are consumed; a refusal rolls back.
		after := journal.Room{Head: ss.headSeq + uint64(len(b.Records)), Reserve: b.Reserve, Held: held, OpenTurn: b.OpenTurn}
		if err := journal.CheckBatchRoom(before, after); err != nil {
			return err
		}
		minReader := max(ss.minReader, b.MinReader)
		wake := wakeCol(journal.NextWake(fromWakeMS(ss.wakeAt), b.Wake, open > 0))
		head := seqs[len(seqs)-1]
		_, err = tx.StmtContext(ctx, s.q.head).ExecContext(ctx, head, headHash, minReader, open, wake, b.Reserve, b.OpenTurn, k.Namespace, k.ID)
		return dbErr("append", err)
	})
	if err != nil {
		return nil, time.Time{}, err
	}
	return seqs, at, nil
}

// storedRecords returns the records already stored under the ids in
// idList (a JSON array), by record id.
func (s *Store) storedRecords(ctx context.Context, tx *sql.Tx, k journal.SessionKey, idList string) (map[string]storedRecord, error) {
	rows, err := tx.StmtContext(ctx, s.q.stored).QueryContext(ctx, k.Namespace, k.ID, idList)
	if err != nil {
		return nil, dbErr("find stored records", err)
	}
	defer func() { _ = rows.Close() }()
	out := map[string]storedRecord{}
	for rows.Next() {
		var rid string
		var sr storedRecord
		if err := rows.Scan(&rid, &sr.seq, &sr.env); err != nil {
			return nil, dbErr("find stored records", err)
		}
		out[rid] = sr
	}
	return out, dbErr("find stored records", rows.Err())
}

// Offer implements journal.Store. Beyond the row caps it enforces the
// session's: at most MaxInboxDepth unconsumed rows, and, since every row
// is consumed in the end (J10), at most MaxConsumedOffers rows offered in
// the session's life; and a new row only with room left in the segment to
// consume it (journal.CheckOfferRoom). A repeated key is not a new row
// and passes all three.
func (s *Store) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return journal.InboxRow{}, err
	}
	if err := journal.CheckOffer(m); err != nil {
		return journal.InboxRow{}, err
	}
	var row journal.InboxRow
	err := s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		ss, _, err := readSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		if ss.erased {
			return erased(k)
		}
		first, err := scanInbox(tx.StmtContext(ctx, s.q.dedupe).QueryRowContext(ctx, k.Namespace, k.ID, m.DedupeKey))
		switch {
		case err == nil:
			if !bytes.Equal(first.Head, m.Head) || !bytes.Equal(first.Payload, m.Payload) {
				return journal.Errorf(journal.ErrConflict, "dedupe key %q offered with another body", m.DedupeKey)
			}
			row = first
			return nil
		case !errors.Is(err, sql.ErrNoRows):
			return dbErr("find offer", err)
		}
		if err := journal.CapInboxDepth.Check(int64(ss.inboxOpen) + 1); err != nil {
			return err
		}
		if err := journal.CapConsumedOffers.Check(int64(ss.inboxSeq) + 1); err != nil {
			return err
		}
		held, err := s.held(ctx, tx, k, ss.inboxOpen)
		if err != nil {
			return err
		}
		if err := journal.CheckOfferRoom(journal.Room{Head: ss.headSeq, Reserve: ss.reserve, Held: held, OpenTurn: ss.openTurn}, m.Kind, m.Target); err != nil {
			return err
		}
		iseq := ss.inboxSeq + 1
		if _, err := tx.StmtContext(ctx, s.q.insertInbox).ExecContext(ctx, k.Namespace, k.ID, iseq, m.DedupeKey,
			m.Kind, m.From, m.Target, m.Attempt, []byte(m.Head), m.Payload, journal.MS(now)); err != nil {
			return dbErr("insert offer", err)
		}
		if _, err := tx.StmtContext(ctx, s.q.offered).ExecContext(ctx, iseq, ss.inboxOpen+1, journal.MS(now), k.Namespace, k.ID); err != nil {
			return dbErr("offer", err)
		}
		row = journal.InboxRow{InboxMsg: m, Seq: iseq, At: now}
		row.Head, row.Payload = bytes.Clone(m.Head), bytes.Clone(m.Payload)
		return nil
	})
	return row, err
}

// held is the room session k's unconsumed rows hold: journal.OfferRoom
// summed over their kinds (journal.CheckOfferRoom). open is their count,
// as the session row keeps it: with none, nothing is asked.
func (s *Store) held(ctx context.Context, tx *sql.Tx, k journal.SessionKey, open uint64) (int64, error) {
	if open == 0 {
		return 0, nil
	}
	rows, err := tx.StmtContext(ctx, s.q.openKinds).QueryContext(ctx, k.Namespace, k.ID)
	if err != nil {
		return 0, dbErr("open rows", err)
	}
	defer func() { _ = rows.Close() }()
	var held int64
	for rows.Next() {
		var kind string
		var n int64
		if err := rows.Scan(&kind, &n); err != nil {
			return 0, dbErr("open rows", err)
		}
		held += n * journal.OfferRoom(kind)
	}
	return held, dbErr("open rows", rows.Err())
}

func scanInbox(sc interface{ Scan(...any) error }) (journal.InboxRow, error) {
	var r journal.InboxRow
	var head []byte
	var at int64
	var consumed sql.NullInt64
	err := sc.Scan(&r.Seq, &r.DedupeKey, &r.Kind, &r.From, &r.Target, &r.Attempt, &head, &r.Payload, &at, &consumed)
	r.Head = head
	r.At = journal.FromMS(at)
	r.ConsumedBy = uint64(consumed.Int64)
	return r, err
}

// Inbox implements journal.Store. The session check and the rows come
// from one snapshot.
func (s *Store) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return nil, err
	}
	if limit <= 0 {
		limit = -1
	}
	var out []journal.InboxRow
	err := s.view(ctx, func(tx *sql.Tx) error {
		if _, err := loadSession(ctx, tx.StmtContext(ctx, s.q.session), k); err != nil {
			return err
		}
		rows, err := tx.StmtContext(ctx, s.q.inbox).QueryContext(ctx, k.Namespace, k.ID, limit)
		if err != nil {
			return dbErr("inbox", err)
		}
		defer func() { _ = rows.Close() }()
		for rows.Next() {
			r, err := scanInbox(rows)
			if err != nil {
				return dbErr("inbox", err)
			}
			out = append(out, r)
		}
		return dbErr("inbox", rows.Err())
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// erased is Claim's, Append's, Offer's and Erase's refusal of an erased
// session.
func erased(k journal.SessionKey) error {
	return journal.Errorf(journal.ErrErased, "%q/%q", k.Namespace, k.ID)
}

// Erase implements journal.Store: the erasure record, the erased
// payloads, the inbox rows' dropped heads and payloads and the session
// row in one transaction, then the bytes out of the files as Delete
// erases them (see Delete, for what a nil return means and what can stay
// in the database file until a VACUUM). When the truncating checkpoint cannot finish, the
// session is erased (the commit stands: Stat reports StatusErased) but
// the error wraps ErrErasureIncomplete. Erase of an erased session runs
// the checkpoint again: its error is ErrErasureIncomplete while the log
// may hold removed bytes, then journal.ErrErased.
func (s *Store) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return 0, time.Time{}, err
	}
	if err := journal.CheckErasure(r); err != nil {
		return 0, time.Time{}, err
	}
	idList, err := jsonList([]string{r.ID})
	if err != nil {
		return 0, time.Time{}, err
	}
	var seq uint64
	var at time.Time
	err = s.write(ctx, func(tx *sql.Tx, now time.Time) error {
		ss, _, err := readSession(ctx, tx.StmtContext(ctx, s.q.session), k)
		if err != nil {
			return err
		}
		if ss.erased {
			return erased(k)
		}
		stored, err := s.storedRecords(ctx, tx, k, idList)
		if err != nil {
			return err
		}
		if err := journal.CheckErasureID(r.ID, len(stored) > 0); err != nil {
			return err
		}
		epoch := journal.ErasureEpoch(ss.epoch)
		envs, headHash, err := journal.SealBatch([]journal.Record{r}, ss.headSeq, epoch, now, ss.headHash)
		if err != nil {
			return err
		}
		if _, err := tx.StmtContext(ctx, s.q.erasePayloads).ExecContext(ctx, journal.PayloadErased, k.Namespace, k.ID); err != nil {
			return dbErr("erase payloads", err)
		}
		if _, err := tx.StmtContext(ctx, s.q.eraseInbox).ExecContext(ctx, k.Namespace, k.ID); err != nil {
			return dbErr("erase inbox", err)
		}
		seq = ss.headSeq + 1
		if _, err := tx.StmtContext(ctx, s.q.insertRecord).ExecContext(ctx, k.Namespace, k.ID, seq, r.ID, envs[0],
			"", "", "", 0, nil, ""); err != nil {
			return dbErr("insert erasure record", err)
		}
		if _, err := tx.StmtContext(ctx, s.q.erased).ExecContext(ctx, seq, headHash, epoch, k.Namespace, k.ID); err != nil {
			return dbErr("erase", err)
		}
		at = now
		return nil
	})
	if errors.Is(err, journal.ErrErased) {
		// Erased by an earlier call, whose checkpoint may not have finished.
		if cerr := s.Checkpoint(ctx); cerr != nil {
			return 0, time.Time{}, cerr
		}
	}
	if err != nil {
		return 0, time.Time{}, err
	}
	return seq, at, s.Checkpoint(ctx)
}

// Delete implements journal.Store: the session's rows in one
// transaction, then their bytes out of the files.
//
// # Byte erasure
//
// A nil return from Delete (or Erase) means the content is gone from
// every row and no removed byte is left in the write-ahead log.
// secure_delete (on every connection) zeroes the cells a delete frees or
// an update overwrites, and the pages a delete frees; after the commit a
// truncating checkpoint (PRAGMA wal_checkpoint(TRUNCATE)) copies the
// zeroed pages over the main file and empties the log, whose older frames
// still held every version of those pages the session ever wrote.
//
// It does not mean that the database file holds no piece of it. When
// SQLite moves rows between pages to make room, it leaves the old copy in
// the page's unused space, which no later delete finds or zeroes: pieces
// of a removed payload can stay there, unreachable by a query but
// readable in the raw file. Only a rewrite of the file clears them. Where
// that matters, an operator runs, with any SQLite client,
//
//	VACUUM;
//	PRAGMA wal_checkpoint(TRUNCATE);
//
// after the removals: one run covers all of them. VACUUM blocks every
// writer while it runs (seconds per GB) and needs about twice the file's
// size free on disk, so run it at a quiet moment. The Store never runs it.
//
// The checkpoint cannot finish while another connection reads from the
// log (another Store's read in flight, in this process or another). It
// waits for them as any statement waits for a lock, up to the busy
// timeout (30 s) or ctx's deadline, whichever comes first; a ctx
// canceled without a deadline does not cut the wait short, so the worst
// case is the busy timeout. A reader that outlasts that leaves
// the commit standing (the session is gone, or erased) but the old bytes
// in the log, and the call says so instead of returning nil: the error
// wraps ErrErasureIncomplete. Once the reader is gone, the same call
// again finishes the erasure (Delete and Erase checkpoint also when the
// session is gone or erased already), and so does Checkpoint, or the
// last connection to the database closing, which checkpoints and removes
// the log.
//
// The cost is writes: secure_delete writes zeros over every byte any
// delete frees or any update overwrites, not only a session's, and each
// Delete copies every page the log holds into the main file and fsyncs
// it. What no database operation reaches (backups, copies, the
// filesystem's and the device's own blocks) is the operator's.
func (s *Store) Delete(ctx context.Context, k journal.SessionKey) error {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return err
	}
	err := s.write(ctx, func(tx *sql.Tx, _ time.Time) error {
		for _, st := range []*sql.Stmt{s.q.deleteRecords, s.q.deleteInbox, s.q.deleteSessions} {
			if _, err := tx.StmtContext(ctx, st).ExecContext(ctx, k.Namespace, k.ID); err != nil {
				return dbErr("delete", err)
			}
		}
		return nil
	})
	if err != nil {
		return err
	}
	return s.Checkpoint(ctx)
}

// ErrErasureIncomplete is what a Delete, an Erase or a Checkpoint error
// wraps when the truncating checkpoint could not run to the end (a reader
// kept the write-ahead log in use past the busy timeout or ctx's
// deadline, or ctx ended),
// so removed bytes may still be readable in the log. The commit stands;
// the same call again, or Checkpoint, finishes the erasure.
var ErrErasureIncomplete error = sentinel.New("sqlitestore: removed data may still be in the write-ahead log")

// Checkpoint finishes an erasure a Delete or an Erase reported
// incomplete: it copies every page the write-ahead log holds into the
// database file and truncates the log to empty, the step both run after
// their commit. It waits for the log's readers, and for a checkpoint
// another connection is running, up to the busy timeout
// (30 s) or ctx's deadline, whichever comes first (a ctx canceled
// without a deadline waits the busy timeout out), and fails with an
// error wrapping ErrErasureIncomplete when the log is still in use then.
func (s *Store) Checkpoint(ctx context.Context) error {
	// SQLite's busy wait does not see ctx: the deadline bounds it instead.
	wait := s.eraseWait
	if dl, ok := ctx.Deadline(); ok {
		wait = max(min(wait, time.Until(dl)), 0)
	}
	for until := time.Now().Add(wait); ; {
		busy, err := s.checkpoint(ctx, until)
		if !busy {
			return err
		}
		// SQLite waits for readers itself, but not for a checkpoint another
		// connection is running: it says busy at once, and is asked again.
		left := time.Until(until)
		if left <= 0 {
			return err
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("%w: %w", ErrErasureIncomplete, ctx.Err())
		case <-time.After(min(left, checkpointRetry)):
		}
	}
}

// checkpoint is one try of Checkpoint: busy when another connection kept
// the log in use until then, or runs a checkpoint of its own. It gives the
// Store's one connection back, so other calls go on between two tries.
func (s *Store) checkpoint(ctx context.Context, until time.Time) (busy bool, err error) {
	incomplete := func(err error) error { return fmt.Errorf("%w: %w", ErrErasureIncomplete, err) }
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return false, incomplete(err)
	}
	defer func() { _ = conn.Close() }()
	defer func() {
		_, _ = conn.ExecContext(context.WithoutCancel(ctx), restoreBusyTimeout)
	}()
	if _, err := conn.ExecContext(ctx, fmt.Sprintf("PRAGMA busy_timeout = %d", max(time.Until(until), 0).Milliseconds())); err != nil {
		return false, incomplete(err)
	}
	var inUse, frames, copied int
	if err := conn.QueryRowContext(ctx, `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&inUse, &frames, &copied); err != nil {
		return false, incomplete(err)
	}
	if inUse == 0 {
		return false, nil
	}
	return true, fmt.Errorf("%w: another connection kept the log in use (%d of %d frames copied)", ErrErasureIncomplete, max(copied, 0), max(frames, 0))
}

// List implements journal.Store. Ids are in byte order (SQLite's BINARY
// collation). A Parent query reads the sessions_parent index.
func (s *Store) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return nil, err
	}
	limit := q.Limit
	if limit <= 0 {
		limit = -1
	}
	var rows *sql.Rows
	var err error
	if q.Parent != "" {
		rows, err = s.q.listParent.QueryContext(ctx, q.Namespace, q.Parent, q.After, limit)
	} else {
		rows, err = s.q.list.QueryContext(ctx, q.Namespace, q.After, limit)
	}
	if err != nil {
		return nil, dbErr("list", err)
	}
	defer func() { _ = rows.Close() }()
	var out []journal.ListEntry
	for rows.Next() {
		k := journal.SessionKey{Namespace: q.Namespace}
		var hb []byte
		if err := rows.Scan(&k.ID, &hb); err != nil {
			return nil, dbErr("list", err)
		}
		// An unreadable header is listed with its format and no header.
		out = append(out, journal.ListEntryOf(k, hb))
	}
	return out, dbErr("list", rows.Err())
}

// Wakes implements journal.Store: the SQLite store keeps wake times on
// its session rows.
func (s *Store) Wakes() journal.Wakes { return s }

// Due implements journal.Wakes. It returns the sessions whose wake time
// is at or before `before` and that hold no live lease on the store clock,
// in no particular order: a session whose writer died becomes due when its
// lease lapses. It is a read; the host feeds its queue from it.
func (s *Store) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	if err := journal.ContextErr(ctx, "sqlitestore"); err != nil {
		return nil, err
	}
	rows, err := s.q.due.QueryContext(ctx, journal.MS(before), journal.MS(s.now()))
	if err != nil {
		return nil, dbErr("due", err)
	}
	defer func() { _ = rows.Close() }()
	var out []journal.SessionKey
	for rows.Next() {
		var k journal.SessionKey
		if err := rows.Scan(&k.Namespace, &k.ID); err != nil {
			return nil, dbErr("due", err)
		}
		out = append(out, k)
	}
	return out, dbErr("due", rows.Err())
}
