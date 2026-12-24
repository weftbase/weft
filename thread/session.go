package thread

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/seam"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// SessionKey names a session: its namespace and id. Its text form
// (String, ParseSessionKey; MarshalText and UnmarshalText, so a JSON
// string) is one URL-safe token, the id alone or "namespace~id", for
// queues and URLs. A tilde is outside the id and namespace grammar, so
// no session can be started under a key without a text form. A text
// that is not a key fails UnmarshalText (a JSON or text decode) with an
// error wrapping journal.ErrBadID, and ParseSessionKey with one wrapping
// ErrBadInput as well.
type SessionKey = journal.SessionKey

// A Session is a reference to one session of a Storage: the Storage and
// the session's key, nothing more. Storage.Session makes one with no
// I/O. It holds no definition, no goroutine and no copy of the session:
// every verb reads or writes the store, through the Storage's one cache
// of session folds, checked against the store at every read. So a
// Session never goes stale: any number of them, in any number of
// processes, name the same session, and when the session is deleted and
// started again under its key, the next verb reaches the new one.
//
// Start creates the session. A Worker runs it: every write is an inbox
// row (Send, an approval's answer, Grant, SetInfo, …) the store keeps whatever happens
// to this process, and the session's next wake, by any Worker that
// serves its definition, applies it. Every other verb on a session never
// started returns an error wrapping ErrNotFound and writes nothing, but
// Delete, which succeeds (it is repeat-safe); on an erased session, one
// wrapping ErrErased. The Session finds nothing and acts on its one
// session: reads, writes, Export, Delete and Erase are its verbs, and
// the Storage lists (Sessions) and imports (Import).
//
// Every verb's error reads `thread: <verb> of "key": <cause>`, the verb
// in lower-case words ("set info", "approval audit"), and wraps its
// cause: match it with errors.Is and errors.As.
//
// A Session is safe for concurrent use.
type Session struct {
	st  *Storage
	key journal.SessionKey

	// The test hooks: nil in production, set only by this package's
	// tests (hooks_export_test.go); no exported API sets or reads them.
	// testHookAfterWrite runs in Send before its inbox offer.
	testHookAfterWrite func()
	// testHookWaiting runs in Turn.Wait, Turn.Events and Watch each time
	// they have read all there is, before they wait for the session to
	// change. Atomic: a test may set it while readers of s run.
	testHookWaiting atomic.Pointer[func()]
}

// waiting runs s's waiting test hook, if one is set.
func (s *Session) waiting() {
	if f := s.testHookWaiting.Load(); f != nil {
		(*f)()
	}
}

// Session returns the reference to session key of st. It performs no
// I/O, checks nothing and never returns nil: a key the store does not
// hold is found out by the first verb (ErrNotFound), and Start creates
// it. A key no session can be stored under (an id or namespace outside
// the session id grammar, a tilde included) is refused by every verb,
// Start among them, with an error matching ErrBadInput and
// journal.ErrBadID, before the store is asked. The value holds only st
// and key: making one does no I/O (it allocates the small value), so
// make one per request.
//
// The reference names a key, not a life of the session: reads and
// writes through it reach whichever session holds the key when they
// run. A write made after the session was deleted and started again
// under the key goes to the new one; a Watch or a Turn.Wait begun on
// the old life ends with ErrNotFound instead of reading on.
func (st *Storage) Session(key SessionKey) *Session {
	return &Session{st: st, key: key}
}

// sessionKey is the context key of the session a wake runs for.
type sessionKey struct{}

// SessionFromContext returns the session whose wake ctx carries it (a
// tool or a hook called from its turn), or nil.
func SessionFromContext(ctx context.Context) *Session {
	s, _ := ctx.Value(sessionKey{}).(*Session)
	return s
}

// NewSessionID returns a new session id: "s_" and 26 time-sortable
// random characters, for a caller that has no id of its own to name a
// session by (SessionKey).
func NewSessionID() string {
	var b [16]byte
	binary.BigEndian.PutUint64(b[:8], uint64(time.Now().UnixMilli())<<16)
	if _, err := rand.Read(b[6:]); err != nil {
		panic("thread: crypto/rand failed: " + err.Error())
	}
	return "s_" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(b[:]))
}

// checkAgent refuses an agent that uses a core feature a session cannot
// run as the agent asks (ErrUnsupportedAgent):
//   - core.PrepareStep: it rewrites each model request inside the core
//     run, after the journal recorded what the step is shown, and
//     the engine dispatches each call later, possibly in another process,
//     against the agent's own tools: a tool the function adds would be
//     shown and never run, and the params it sets would be in no hash.
func checkAgent(a *core.Agent) error {
	if seam.HasPrepareStep(a) {
		return fmt.Errorf("%w: core.PrepareStep rewrites each model request after the session recorded what the step is shown, and a session runs the model's calls against the agent's own tools, not the function's; shape the request with the agent's options instead", ErrUnsupportedAgent)
	}
	return nil
}

// A StartOption configures one Session.Start. The family is sealed:
// Title, Metadata, PublicID and Actor. Of two options of one kind the
// last wins.
type StartOption interface{ startOption(*startConfig) }

// startConfig is the folded options of one Start.
type startConfig struct {
	info     infoFields
	publicID string
	actor    Actor
	// actorNamed: the Actor option named actor (Storage.creator).
	actorNamed bool
	// marks, set through evalhook alone, makes the session one of a test run.
	marks *engine.EvalMarks
}

type startFunc func(*startConfig)

func (f startFunc) startOption(c *startConfig) { f(c) }

// infoFields is the title and metadata one Start, Fork or SetInfo
// writes.
type infoFields struct {
	title string
	meta  map[string]string
}

// TitleOption is Title's option: a StartOption, a ForkOption and an
// InfoOption.
type TitleOption interface {
	StartOption
	ForkOption
	InfoOption
}

// title is the option Title returns.
type title string

func (t title) startOption(c *startConfig) { c.info.title = string(t) }
func (t title) applyFork(c *forkCall)      { c.info.title = string(t) }
func (t title) applyInfo(c *infoCall)      { c.info.title = string(t) }

// Title returns the option naming the session's title, which Info reads
// back: at Start the new session's, at Fork the fork's (over the one it
// copies), at SetInfo the session's from then on. Title("") counts as
// not given: the title stays as it is (a title is never removed), and
// SetInfo with Title("") and no Metadata is ErrBadInput. The title and the
// metadata of one call are one record, held to a record's payload cap
// (2 MiB as JSON, docs/limits.md) and to valid UTF-8, else ErrBadInput.
func Title(t string) TitleOption { return title(t) }

// MetadataOption is Metadata's option: a StartOption, a ForkOption and
// an InfoOption.
type MetadataOption interface {
	StartOption
	ForkOption
	InfoOption
}

// metadata is the option Metadata returns.
type metadata map[string]string

func (m metadata) startOption(c *startConfig) { m.over(&c.info.meta) }
func (m metadata) applyFork(c *forkCall)      { m.over(&c.info.meta) }
func (m metadata) applyInfo(c *infoCall)      { m.over(&c.info.meta) }

// over merges m over the pairs *meta earlier options gave. No map is
// written to: an option may be used again.
func (m metadata) over(meta *map[string]string) {
	if len(*meta) == 0 {
		*meta = m
		return
	}
	merged := maps.Clone(*meta)
	maps.Copy(merged, m)
	*meta = merged
}

// Metadata returns the option naming metadata pairs of the session,
// which Info reads back: at Start the new session's, at Fork the fork's,
// at SetInfo the session's from then on. Each call's pairs are merged
// over the session's: a key given with a value takes it, a key given
// with "" is removed (Info, the calls and telemetry no longer carry
// it; setting it again brings it back), and a key not given keeps its
// value. Removing a key the session does not have is accepted and
// changes nothing, so a retry of a removal is harmless; a SetInfo of
// removals alone is legal. A fork starts from the pairs its origin had
// at the fork point: a key removed after that point stays on the fork.
// Two Metadata options of one call merge the same way, the later one
// over the earlier. Title is not under this rule: Title("") means "not
// given".
//
// The session's pairs are attached, beside its identity keys, to the
// run metadata of every model and tool call of its turns (read with
// weft.MetadataFromContext in a tool, a hook or middleware) and to every
// telemetry record and span the Worker and its runs emit. They are not
// sent to the model provider: no model adapter (anthropic, openai,
// google) and no MCP tool call puts them in a request; only your own
// code can. Keep personal data out of them, as out of a PublicID or an
// IdempotencyKey: Erase removes them from the session's records, but
// telemetry already exported keeps them.
//
// A key under "weft." is weft's own: refused with ErrReservedKey
// (also ErrBadInput). A pair is held to the limits of one entry of a
// call's metadata (weft.Metadata), so every stored pair can ride a call:
// a key of 1 to 128 bytes, a value of at most 1024, else ErrBadInput.
// The number of keys is not limited when they are written; a call
// carries at most 64 (the identity keys included): the weft. keys
// first, then the rest in sorted order. The later keys are dropped from
// that call and counted in its span attribute weft.metadata.dropped,
// which is not a metadata key. A nil or empty map names none. The map is
// copied.
func Metadata(meta map[string]string) MetadataOption { return metadata(maps.Clone(meta)) }

// PublicID returns the StartOption giving a new session its public id:
// an opaque, browser-safe handle, stored with the session (the info
// metadata key weft.session.public_id) and read back by Info, and
// stamped on every call's metadata and every session record of the
// session's wakes as weft.session.public_id. "" gives none. It goes
// where Metadata's pairs go: keep personal data out of it.
func PublicID(id string) StartOption {
	return startFunc(func(c *startConfig) { c.publicID = id })
}

// Start creates the session s names, from def, or attaches to it when it
// exists already. created reports which: true when this call created it,
// false when the store held it already under def's name or one of its
// Aliases. Two Starts that race on one key, in any processes, create it
// once: exactly one reports created. A retry of a Start that created the
// session reports false, so do not seed data on created: seed with a Send
// that carries an IdempotencyKey.
//
// Start first checks what it is given, reading nothing: the key (its id
// and namespace in the session id grammar, else ErrBadInput and
// ErrBadID), def (built by Define, else ErrBadInput) and the options (a
// metadata key under "weft." is ErrReservedKey; a string that is not
// valid UTF-8, or a title and metadata too large for one record, is
// refused). So the same call fails or passes these checks whether or not
// the session exists.
//
// A new session's header records def's name (ext.agent), a fresh key
// reference with its key check under the Storage's Keys (ext.key_check),
// who created it (ext.created_by, SessionInfo.CreatedBy: the Actor
// named, else the Storage's named one; none for neither), and, when def has RequireSignedDecisions, that
// only signed decisions decide its approvals; the Title, Metadata and
// PublicID given are its first info records, written by that Actor, written in the same store call as the header, so
// the session exists whole or not at all. Start asks the KeySource for
// the new key reference's secret once, before the create: a Start that
// loses the create race to another one has asked for a secret no session
// uses, so a KeySource that mints a secret per key reference on demand
// (a KMS that stores one) keeps an orphan for each lost race; Erase never
// reaches it, and the KMS's own retention removes it.
//
// Attaching reads the header and checks it: a session recorded under
// another definition fails with ErrDefinitionMismatch, one whose key
// check the Storage's key material does not pass with ErrKeyMismatch, an
// erased one with ErrErased, one this build cannot read (a newer build
// raised its min_reader) with ErrSessionTooNew, and a header that
// records no definition with ErrDamaged; nothing is written. Title, Metadata, PublicID and Actor are
// ignored on attach (the session's creator stays the one its header records) (SetInfo changes the first two), and so are def's
// options: the header holds what the session was started with, and a
// Worker runs it under the definition it serves by that name. Attaching
// costs a header read, a Stat and one call to the KeySource. A Start
// that attaches while a Delete of the session runs may report the
// session attached (false, nil) and the next verb find it gone
// (ErrNotFound): Start a gone session again to create it.
//
// A closed Storage fails with ErrClosed, and an error of the KeySource
// fails Start, wrapped. Every error reads "thread: start of "key": …".
func (s *Session) Start(ctx context.Context, def *Definition, opts ...StartOption) (created bool, err error) {
	defer func() { err = s.fail("start", err) }()
	if err := s.use(); err != nil {
		return false, err
	}
	if def == nil || def.agent == nil {
		return false, fmt.Errorf("%w: the definition was not built by Define", ErrBadInput)
	}
	c := startConfig{actor: s.st.actor}
	if err := each(opts, func(o StartOption) { o.startOption(&c) }); err != nil {
		return false, err
	}
	if err := c.actor.check(); err != nil {
		return false, err
	}
	info, err := engine.NewInfo(c.info.title, c.info.meta, c.publicID)
	if err != nil {
		return false, err
	}
	var marks json.RawMessage
	if c.marks != nil {
		if marks, err = c.marks.Ext(); err != nil {
			return false, err
		}
	}
	h, err := journal.ReadHeader(ctx, s.st.views, s.key)
	switch {
	case err == nil:
		return false, s.attach(ctx, def, h, marks)
	case !errors.Is(err, journal.ErrNotFound):
		return false, err
	}
	if err := s.create(ctx, def, c.actor, s.st.creator(c.actor, c.actorNamed), info, marks); errors.Is(err, journal.ErrExists) {
		if h, err = journal.ReadHeader(ctx, s.st.views, s.key); err != nil {
			return false, err
		}
		return false, s.attach(ctx, def, h, marks)
	} else if err != nil {
		return false, err
	}
	return true, nil
}

// fail is err, the failure of the session verb named verb ("label",
// "set info", …), under the one prefix every verb of a Session reads
// its errors in: `thread: <verb> of "key": <cause>`. Nil for nil.
func (s *Session) fail(verb string, err error) error {
	if err == nil {
		return nil
	}
	return verbError(`thread: `+verb+` of `+quoted(s.key), &s.key, err)
}

// verbError is err under prefix, matching err and in the classes of the
// errors it wraps (errorf). A cause whose text starts with "thread: " (a
// sentinel of this package) is read without it, so the text says
// "thread:" once; an err already under prefix is returned as it is.
func verbError(prefix string, key *SessionKey, err error) error {
	if e, ok := err.(*opError); ok && e.prefix == prefix {
		return err
	}
	err = reword(err, key)
	return &opError{prefix: prefix, err: err, classes: classesOf(err)}
}

// opError is the error of a session or turn verb: its prefix, then its
// cause, which it wraps, and the classes the cause is in.
type opError struct {
	prefix  string
	err     error
	classes []error
}

func (e *opError) Error() string {
	return e.prefix + ": " + strings.TrimPrefix(e.err.Error(), "thread: ")
}

func (e *opError) Unwrap() []error { return append([]error{e.err}, e.classes...) }

// quoted is k's text form in double quotes, as an error names a key: a
// key outside the id grammar has its parts quoted by String already,
// and is not quoted again.
func quoted(k SessionKey) string {
	if _, err := k.MarshalText(); err != nil {
		return k.String()
	}
	return strconv.Quote(k.String())
}

// validKey refuses a key no session can be stored under: an error
// matching ErrBadInput and journal.ErrBadID.
func validKey(k SessionKey) error {
	if _, err := k.MarshalText(); err != nil {
		return fmt.Errorf("%w: %w", ErrBadInput, err)
	}
	return nil
}

// create writes the new session s names from def, created by by (its
// header's ext.created_by; "": none), with info written by actor and marks
// (its header's ext.eval; nil: none), in one store call: journal.ErrExists
// when the store holds the key.
func (s *Session) create(ctx context.Context, def *Definition, actor Actor, by string, info engine.Info, marks json.RawMessage) error {
	h := journal.Header{Format: journal.Format, ID: s.key.ID, Namespace: s.key.Namespace, KeyRef: "thread/" + NewSessionID(),
		IDScheme: journal.IDSchemeI1}
	secret, err := s.st.secret(ctx, h.KeyRef, def.agent.Logger(), s.key)
	if err != nil {
		return err
	}
	now := s.st.localClock().Now()
	if h.Ext, err = engine.HeaderExt(def.name, secret, h.KeyRef, now, by); err != nil {
		return err
	}
	if marks != nil {
		h.Ext[engine.ExtEval] = marks
	}
	if def.requireSigned {
		h = engine.RequireSigned(h)
	}
	x, err := engine.Created(h, secret, engine.Verified(string(actor)), now, info)
	if err != nil {
		return err
	}
	_, err = s.st.views.Import(ctx, x)
	return err
}

// attach checks that session header h, which s names, is one def
// serves, this build can read (engine.Readable) and the Storage's key
// material opens; with marks, also that it has them.
func (s *Session) attach(ctx context.Context, def *Definition, h journal.Header, marks json.RawMessage) error {
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	if stat, err := s.st.views.Stat(ctx, k); err == nil {
		if stat.Status == journal.StatusErased {
			return journal.Errorf(journal.ErrErased, "%q/%q", k.Namespace, k.ID)
		}
		if err := engine.Readable(stat); err != nil {
			return err
		}
	}
	name := engine.HeaderAgent(h)
	if name == "" {
		return fmt.Errorf("%w: its header records no definition (ext.%s)", ErrDamaged, engine.ExtAgent)
	}
	if _, err := s.st.keyring(ctx, h, def.agent.Logger()); err != nil {
		return err
	}
	if !slices.Contains(def.names(), name) {
		return fmt.Errorf("%w: the session runs definition %q, not %q or one of its aliases", ErrDefinitionMismatch, name, def.name)
	}
	if marks != nil && !bytes.Equal(h.Ext[engine.ExtEval], marks) {
		return fmt.Errorf("%w: the session exists without these marks of a test run", ErrBadInput)
	}
	return nil
}

// Key returns the session's key: its namespace and id.
func (s *Session) Key() SessionKey { return s.key }

// keyring is the secrets a wake of h needs: h's own, or for a child its
// parent's, its key_ref with the "/"+id suffix cut off (the child's
// secret derives from it): the KeySource is only ever asked for a
// top-level key_ref. A child key_ref without that suffix is ErrDamaged.
// It is checked against the key check h records (checkKeys): a ring
// that is not the material h was written under is ErrKeyMismatch. When
// the secret cannot be had or does not match, a session that is erased
// is reported erased (ErrErased): Erase destroys the secret, so for an
// erased session the refusal says nothing about the keys. Its errors
// carry no "thread:" prefix of their own: the caller adds its own.
func (st *Storage) keyring(ctx context.Context, h journal.Header, log *slog.Logger) (map[string][]byte, error) {
	ref := h.KeyRef
	if h.Lineage != nil {
		p, ok := strings.CutSuffix(ref, "/"+h.ID)
		if !ok {
			return nil, errorf("child %s: %w: key_ref %q does not end in /%s", quoted(SessionKey{Namespace: h.Namespace, ID: h.ID}), ErrDamaged, ref, h.ID)
		}
		ref = p
	}
	secret, err := st.secret(ctx, ref, log, SessionKey{Namespace: h.Namespace, ID: h.ID})
	if err != nil {
		return nil, st.erasedOr(ctx, h, err)
	}
	ring := map[string][]byte{ref: secret}
	if err := checkKeys(ring, h); err != nil {
		return nil, st.erasedOr(ctx, h, err)
	}
	return ring, nil
}

// erasedOr is the refusal of session h's keys: an error wrapping
// ErrErased when h's session is erased, else err.
func (st *Storage) erasedOr(ctx context.Context, h journal.Header, err error) error {
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	if stat, serr := st.views.Stat(ctx, k); serr == nil && stat.Status == journal.StatusErased {
		return journal.Errorf(journal.ErrErased, "%q/%q", k.Namespace, k.ID)
	}
	return err
}

// view runs fn on the session's fold, read through the Storage's Views
// (engine.Views.View): fn copies out what it returns, changes nothing of
// the View, does no I/O, calls no user code and nothing that reads or
// writes the session. A session erased or deleted runs nothing and
// returns ErrErased or ErrNotFound; a read on a closed Storage ErrClosed.
func (s *Session) view(ctx context.Context, fn func(*engine.View) error) error {
	if err := validKey(s.key); err != nil {
		return err
	}
	return s.st.views.View(ctx, s.key, fn)
}

// viewAt is view whose read takes st, the session's Stat just read
// (Storage.follow gives one), in place of a Stat of its own
// (engine.Views.ViewAt).
func (s *Session) viewAt(ctx context.Context, st journal.Stat, fn func(*engine.View) error) error {
	if err := validKey(s.key); err != nil {
		return err
	}
	return s.st.views.ViewAt(ctx, s.key, st, fn)
}

// read runs fn on the session's fold for the public read named verb
// ("entries", "usage", …), as view does, once ctx is live and the
// Storage open. Its error, ctx's or the read's, is readError's: a read
// that fails returns it and nothing else.
func (s *Session) read(ctx context.Context, verb string, fn func(*engine.View) error) error {
	err := ctx.Err()
	if err == nil {
		err = s.use()
	}
	if err == nil {
		err = s.view(ctx, fn)
	}
	if err != nil {
		return s.readError(ctx, verb, err)
	}
	return nil
}

// readError is err, the failure of the public read named verb, under the
// read's one prefix; a read cut off by its ctx ending as the Storage
// closed is ctx's error.
func (s *Session) readError(ctx context.Context, verb string, err error) error {
	return s.fail(verb, ctxOverClosed(ctx, err))
}

// use is the guard of every verb of the session: the Storage is usable,
// and the key is one a session can be stored under (validKey: an error
// matching ErrBadInput and journal.ErrBadID), the same refusal Start
// gives.
func (s *Session) use() error {
	if err := s.st.use(); err != nil {
		return err
	}
	return validKey(s.key)
}

// write is the guard of every write a wake applies: use, then a Worker
// to run it (Storage.runnable), checked before any store call.
func (s *Session) write() error {
	if err := s.use(); err != nil {
		return err
	}
	return s.st.runnable()
}

// inbox is the engine's inbox of the Storage for a write verb: it
// refuses a session this build cannot read (ErrSessionTooNew) before it
// offers a row, from the read the call makes anyway or from one Stat
// (engine.Inbox.CheckReader).
func (s *Session) inbox() engine.Inbox {
	return engine.Inbox{Store: s.st.views, CheckReader: true}
}

// inboxRead is inbox for a write verb that has just read the session
// through the Views, which refused it if too new: its offer reads no
// Stat for the check.
func (s *Session) inboxRead() engine.Inbox { return engine.Inbox{Store: s.st.views} }

// publicIDOf is the public id the session's info records hold (PublicID),
// "" when none.
func publicIDOf(v *engine.View) string { return v.State.Meta[engine.PublicIDKey] }

// engineClock is the engine's clock over a Storage's Clock (WithClock).
type engineClock struct{ c Clock }

func (c engineClock) Now() time.Time { return c.c.Now() }

func (c engineClock) TimerAt(at time.Time) engine.Timer { return c.c.TimerAt(at) }

// systemClock is the default Clock: the system's monotonic clock
// and the runtime's timers.
type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) TimerAt(at time.Time) Timer { return realTimer{time.NewTimer(time.Until(at))} }

type realTimer struct{ t *time.Timer }

func (t realTimer) C() <-chan time.Time { return t.t.C }
func (t realTimer) Stop() bool          { return t.t.Stop() }

// now reads the Storage's clock (WithClock).
func (s *Session) now() time.Time { return s.st.localClock().Now() }
