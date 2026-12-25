package thread

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/sqlitestore"
)

// The storage's errors, as the store reports them. Match with errors.Is.
var (
	// ErrNotFound is a session key the storage does not hold: every verb
	// of a Session never started (or deleted), a Worker's Wake (which
	// acknowledges it), Fork's origin.
	// Check the key, or Start the session.
	ErrNotFound error = sentinel.AliasOf(journal.ErrNotFound, "thread: session not found")
	// ErrExists is an Import of a session the storage already holds.
	// Session.Start never returns it: a key taken already is attached.
	// Delete it first, or keep the one stored.
	ErrExists error = sentinel.AliasOf(journal.ErrExists, "thread: session exists")
	// ErrConflict is a write that does not follow the stored journal, or a
	// write whose IdempotencyKey an earlier write of the same verb used
	// with other content (another message, busy policy, target, grant,
	// definition, task, record, …): its error reads "the IdempotencyKey
	// was used before for a <verb> with other content", and nothing is
	// written.
	// Use a new key for a new write.
	ErrConflict error = sentinel.AliasOf(journal.ErrConflict, "thread: write conflict")
	// ErrFormat is a session of another format (weft 0.25 or earlier),
	// refused by Start, the reads and a Worker's wake: finish its open
	// work on the weft that wrote it; it is not migrated. Every
	// *FormatError matches it. It is in the ErrNotServable class.
	ErrFormat error = sentinel.AliasOf(journal.ErrFormat, "thread: unsupported format").In(ErrNotServable)
	// ErrSessionTooNew is a session holding records this build cannot
	// apply: a newer weft wrote a record kind it marked critical, or
	// raised the session's minimum reader (min_reader) above this build's.
	// Start, every read (Info, Messages, Status, Entries, Watch, Turn.Wait,
	// …), every write (Send, Steer, Cancel, SetInfo, AddRecord, Grant,
	// Delegate, Branch, Fork, an approval's answer, Worker.Compact, …) and
	// a Worker's wake refuse it and write nothing: a reader below
	// min_reader may misread the records. Export, Delete and Erase still
	// work (they copy or remove the stored bytes without reading them as
	// records), Storage.Import takes its export (the imported session is
	// refused the same way), and Storage.Sessions lists it with
	// Unreadable set. Upgrade
	// the reader. It is in the ErrNotServable class.
	ErrSessionTooNew error = sentinel.AliasOf(journal.ErrSessionTooNew, "thread: session too new for reader").Or(engine.ErrUnsupported).In(ErrNotServable)
	// ErrErased is a session whose payloads were erased (Session.Erase):
	// every write and bounded read of it, Start included (a Worker's
	// Wake acknowledges an erased session: nil); an iterator yields the
	// records that remain, then it. Nothing reopens an erased session.
	ErrErased error = sentinel.AliasOf(journal.ErrErased, "thread: session erased")
	// ErrCap is a write over one of the journal's caps; a Send, a Steer
	// or an approval's answer to a session with no room left in its
	// segment to consume the row fails with it and stores nothing
	// (journal.CheckOfferRoom).
	// Start a new session, or write less (docs/limits.md).
	ErrCap error = sentinel.AliasOf(journal.ErrCap, "thread: over a journal cap")
)

// FormatError is a session header this build does not read: Start, a
// Worker's Wake and the reads refuse a session of any format but 8 with one, wrapped.
// A session written by weft 0.25 or earlier is not migrated: its
// Error says to finish its open work on weft 0.25. It matches ErrFormat.
type FormatError = journal.FormatError

// CapError is a write over one of the journal's published caps: it
// names the cap, its limit and the value that exceeded it, and matches
// ErrCap. Nothing is written.
type CapError = journal.CapError

// ErrErasureIncomplete is an Erase or Delete whose session is erased or
// deleted while a reader kept SQLite's write-ahead log in use past ctx,
// so removed bytes may still be in the log. Erase again once the reader
// is gone. It is the public name of sqlitestore.ErrErasureIncomplete
// (weft/journal/sqlitestore), as ErrNotFound is journal's: an error
// wrapping either matches both.
var ErrErasureIncomplete error = sentinel.AliasOf(sqlitestore.ErrErasureIncomplete, "thread: erasure incomplete: removed data may still be in the write-ahead log")

// The engine's errors, as a wake or an inbox call reports them. Match
// with errors.Is.
var (
	// ErrBusy is Send under BusyReject while a turn is open or
	// another message waits to start one, and a between-turns call
	// (Branch, AddMessage, Uncompact, Worker.Compact) on a session that
	// is not idle.
	// Retry later, or Send with another BusyPolicy.
	ErrBusy error = sentinel.AliasOf(engine.ErrBusy, "thread: session is busy")
	// ErrDamaged is a session whose stored journal cannot be used: it
	// breaks a rule every writer keeps, or the store cannot read its
	// bytes back (journal.ErrCorrupt), or an approved call in it is not
	// the one its approval was asked for (the wake that would run it fails,
	// and the call does not run). Start, the bounded reads (Info,
	// Messages, …) and a Worker's wake refuse it; an iterator (Entries,
	// Watch) yields what it read before the damage, then it, and Watch
	// of a journal damaged past what it yielded goes on until ctx ends;
	// Export and Delete still work: they copy or remove the stored bytes
	// without folding them. Stop and investigate, restore from a backup.
	// It is in the ErrNotServable class.
	ErrDamaged error = sentinel.AliasOf(engine.ErrDamaged, "thread: damaged journal").Or(journal.ErrCorrupt).In(ErrNotServable)
	// ErrWakeBudgetTooSmall is a wake whose WakeBudget cannot fit a
	// step, refused before the claim: the definition sets no
	// ModelTimeout, or a ModelTimeout
	// or a tool's timeout longer than the budget, or a tool's timeout
	// plus its approval rule's bound (ApprovalRuleTimeout) longer than
	// it. It is also a wake with work left whose next step needs the
	// whole budget or more, its text
	// naming the step and the time it needs (a batch of Sequential calls
	// whose sum, with the rules' bound, exceeds the budget never fits:
	// its turn stays open until a larger budget serves it). A step the
	// budget fits, but not the time a slow claim left of it, is no error:
	// Wake returns again. Give the
	// wake a larger WakeBudget or shorter timeouts. It is in the
	// ErrNotServable class.
	ErrWakeBudgetTooSmall error = sentinel.AliasOf(engine.ErrPushConfig, "thread: the wake budget cannot fit a step").In(ErrNotServable)
	// ErrReservedKey is Metadata (at Start, Fork or SetInfo) with a
	// metadata key under "weft.", or AddRecord or AddMessage with a kind
	// under "weft/". It is in the ErrBadInput class.
	ErrReservedKey error = sentinel.AliasOf(engine.ErrReservedKey, "thread: reserved key").In(ErrBadInput)
	// ErrNoEntry is an operation that names a record the session does
	// not hold: Branch's, Label's or Pin's target, Fork's point, a grant
	// Revoke names that is neither recorded nor offered.
	// Read the entries again for the record to name.
	ErrNoEntry error = sentinel.AliasOf(engine.ErrNoRecord, "thread: no such entry")
	// ErrNotPinnable is Pin of a record that carries no message.
	// Pin a record that carries a message.
	ErrNotPinnable error = sentinel.AliasOf(engine.ErrNotPinnable, "thread: record carries no message")
	// ErrSignatureRequired is an unsigned decision (a ToolApprovalHandle
	// verb other than Submit) on a session that requires signed decisions
	// (RequireSignedDecisions), or an unsigned approve, edit or resolve
	// of an approval that needs more than one approver (only signed
	// approvals count toward a quorum; there an unsigned deny still
	// decides, unless the session requires signed decisions).
	// Submit a decision signed with a key of the Storage's ApproverKeys.
	ErrSignatureRequired error = sentinel.AliasOf(engine.ErrSignatureRequired, "thread: a signed decision is required")
	// ErrAlwaysUnderQuorum is ApproveAlways (or a signed approve-always)
	// on an approval that needs more than one approver: the grant could
	// never apply.
	// Answer with Approve instead.
	ErrAlwaysUnderQuorum error = sentinel.AliasOf(engine.ErrAlwaysUnderQuorum, "thread: approve always on a quorum wait")
	// ErrAlwaysNotAllowed is ApproveAlways (or a signed approve-always) on
	// an approval of a tool that does not permit it (weft.AllowAlways): the
	// approval says so (ToolApproval.AllowAlways), or the Worker's own tool
	// does. The approval stays open.
	// Answer with Approve instead, or build the tool with weft.AllowAlways.
	ErrAlwaysNotAllowed error = sentinel.AliasOf(engine.ErrAlwaysNotAllowed, "thread: the tool does not allow approve always")
	// ErrGrantPredicate is a Grant whose predicate could never match:
	// nothing is offered; fix the predicate. It wraps ErrBadInput.
	ErrGrantPredicate error = sentinel.AliasOf(engine.ErrGrantPredicate, "thread: grant predicate never matches").In(ErrBadInput)
	// ErrPrompt is a run whose instructions could not be made from the
	// definition's prompt (Instructions): a value is missing or has another
	// type than the prompt declares, or the text is too large. Turn.Wait
	// returns it for a run that ended failed before any model call, whichever
	// process ran it; the good values of its message stay set, so a Send with
	// the missing one is enough. Send returns it, in the ErrBadInput class
	// too, for Values it refuses, and then nothing is stored; so does
	// Delegate, for values the session's newest run has not. Its text names
	// the values, the prompt and the session, never what a value holds.
	// Send the values the prompt declares.
	ErrPrompt error = sentinel.AliasOf(engine.ErrPrompt, "thread: the run's instructions could not be made")
	// ErrRestartLimit is wrapped by the error Turn.Wait returns for a
	// turn whose model step restarted MaxRestarts times in a row with no
	// recorded answer and would ask the model again.
	// Find what ends the process mid-step; send again.
	ErrRestartLimit error = sentinel.AliasOf(engine.ErrRestartLimit, "thread: restart limit reached")
)

// The session's own errors. Match with errors.Is.
var (
	// ErrBadInput is the class of a call refused as written, before
	// anything is offered: a message that is not a user message, an
	// option out of its range, a malformed key, IdempotencyKey or
	// approval id, an actor of the reserved kind. Every thread error that
	// wraps weft.ErrInvalidDecision is in it too: an edit whose arguments
	// are not a JSON object, Submit on a handle whose id is not the signed
	// decision's, a decision the worker kept as evidence; so are
	// ErrReservedKey, ErrGrantPredicate, ErrCompactConfig and
	// ErrSubagentDepth. Fix the call: a retry of it fails alike.
	ErrBadInput = errors.New("thread: bad input")
	// ErrLeaseLost is a wake that lost its lease on its own timer (no
	// renewal within 0.9 × LeaseTTL), or on the store's clock with no
	// other wake having claimed the session (the host was suspended): it
	// stopped part way and wrote nothing more; the next wake recovers. It is not journal.ErrFenced,
	// which a Worker acknowledges (Wake returns nil): a lost lease asks
	// for a retry. Retry the wake once the lease lapses (Run does).
	ErrLeaseLost = errors.New("thread: lease lost")
	// ErrClosed is returned by every call that reaches the store of a
	// Storage whose Close has run, a wait on it (Watch, Turn.Wait)
	// included.
	// Open the Storage again.
	ErrClosed error = sentinel.AliasOf(engine.ErrClosed, "thread: closed")
	// ErrKeyMismatch is key material that is not a session's: a Storage
	// refused at construction for having none (SQLite, or NewStorage
	// over a store that is not in memory, given neither Keys nor
	// InsecureDerivedKeys); an empty secret from a KeySource; and a
	// session whose header's key check does not match the secret the
	// Storage holds for its key reference, refused at Session.Start,
	// Fork and every wake before anything is written. It wraps
	// ErrNotServable.
	ErrKeyMismatch error = &notServable{"thread: key material does not match"}
	// ErrKeyNotDestroyed is an Erase that erased the content but did not
	// destroy the secret it was written under. Either Destroy returned an
	// error, which the error wraps too (call Erase again), or the secret
	// cannot be destroyed here: the KeySource has no Destroy
	// (KeyDestroyer), the persistent Storage's secrets derive from the
	// key references (InsecureDerivedKeys), or the session is a child,
	// whose secret is its parent's (destroy or rotate the master key in
	// the key service, or erase the parent).
	ErrKeyNotDestroyed = errors.New("thread: the session's secret was not destroyed")
	// ErrUnknownDefinition is a session whose header names a definition
	// (ext.agent) that is not served here: no definition of that name or
	// alias among the Worker's definitions and their subagents' (a child
	// resolves the same way). Nothing is written: no other agent runs
	// the session. It wraps ErrNotServable.
	ErrUnknownDefinition error = &notServable{"thread: the session's definition is not served here"}
	// ErrDefinitionMismatch is Session.Start of a session that exists
	// under another definition: its header records a name that is
	// neither the definition's nor one of its Aliases. Nothing is
	// written.
	// Start it from its own definition.
	ErrDefinitionMismatch = errors.New("thread: the session runs another definition")
	// ErrNoKeyring is a Worker's wake of a session whose header requires
	// signed decisions (RequireSignedDecisions) on a Storage without
	// ApproverKeys: no decision could ever verify, so the wake writes
	// nothing. It wraps ErrNotServable. NewWorker refuses with it a
	// definition with a tool that needs more than one approver
	// (weft.RequireApprovers) on such a Storage.
	ErrNoKeyring error = &notServable{"thread: signed decisions are required and the Storage has no approver keys"}
	// ErrNoWorker is a write a wake applies (Send, Turn.Steer, a
	// ToolApprovalHandle verb, Grant, SetInfo, …) through a Storage nothing would run it from: no
	// Worker was built on the Storage (NewWorker) and it was not built
	// with ExternalWorkers. It is checked before any store call, so
	// nothing is written. Build a Worker on the Storage, or pass
	// ExternalWorkers when Workers in other processes serve its sessions.
	ErrNoWorker = errors.New("thread: no Worker runs the sessions of this Storage: build a Worker on this Storage or pass ExternalWorkers()")
	// ErrNotServable is the class of the errors for a session this
	// Worker can never serve, which a retry on it does not fix:
	// ErrUnknownDefinition, ErrKeyMismatch, ErrNoKeyring,
	// ErrWakeBudgetTooSmall, ErrDamaged, ErrSessionTooNew and ErrFormat
	// (a session of an older format, to finish on the weft that wrote it)
	// wrap it, and so does every error a thread verb returns that
	// matches one of them. A wake of a session of a test run, whose tools
	// must not run, returns it alone. Dead-letter the key, or leave it to a worker
	// that serves it.
	ErrNotServable = errors.New("thread: the session is not servable by this worker")
	// ErrUnsupportedAgent is Define or a wake given an agent that uses a
	// core feature a session cannot run as the agent asks; the error
	// names the feature and why.
	// Remove the feature from the agent (core.PrepareStep).
	ErrUnsupportedAgent = errors.New("thread: the agent uses a feature a session cannot run")
	// ErrApprovalClosed is the class of a decision on an approval that is
	// no longer open: another decision closed it (approved, denied,
	// edited or resolved), its turn was canceled, or it expired
	// (ErrApprovalExpired wraps it). A handle verb returns it at the write
	// when the close is already recorded, and with WaitApplied when
	// another decision was applied first.
	// Read the approval (Info) or the open ones (ToolApprovals).
	ErrApprovalClosed = errors.New("thread: the approval is closed")
	// ErrApprovalExpired is a decision on an approval past its expiry
	// (ApprovalExpiry), judged on the store's clock: the call is denied as
	// expired. It wraps ErrApprovalClosed.
	ErrApprovalExpired error = &approvalClosed{"thread: the approval expired"}
	// ErrNotApplied is the class of an answer the worker kept as evidence
	// for a reason no other error names: its approver was counted
	// already, or why cannot be told from the records the reader holds
	// (a signed answer whose key the Storage's ApproverKeys do not hold,
	// its content erased, the worker's own evidence beside it). The
	// answer itself may be valid: it is not weft.ErrInvalidDecision.
	ErrNotApplied = errors.New("thread: the answer was not applied")
	// ErrUnknownCallClosed is Done or NotDone of an unknown call that has
	// an answer already, recorded or waiting for a Worker: another
	// person's, the same person's other one, or the tool's own. A Done is
	// refused only by an answer applied or by one that says done. The error
	// names who answered, when and which answer, never the words.
	// Read the call (UnknownCallHandle.Info).
	ErrUnknownCallClosed = errors.New("thread: the unknown call is closed")
	// ErrNotUnknown is a verb of UnknownCallHandle on a call whose outcome
	// is known: it never read unknown, or it runs again.
	// Read the open ones (Session.UnknownCalls).
	ErrNotUnknown = errors.New("thread: the call's outcome is not unknown")
	// ErrTooEarly is NotDone while the call may still take effect. Its
	// error is a *TooEarlyError, which has the time.
	// Look again and call NotDone after that time.
	ErrTooEarly = errors.New("thread: too early to say not done")
	// ErrTookEffect is NotDone of a call of which an earlier attempt
	// reported success: it did take effect.
	// Say Done.
	ErrTookEffect = errors.New("thread: an earlier attempt of the call took effect")
	// ErrCopied is NotDone in a fork, of a call it copied from its origin:
	// only the origin knows whether the call can still run.
	// Say it there (UnknownCall.CopiedFrom).
	ErrCopied = errors.New("thread: the call was copied from another session")
	// ErrNotRun is wrapped, with ErrCanceled, by the error Turn.Wait
	// returns for a turn that was canceled before its first model call
	// started, once the turn had started: no model saw its message. A
	// turn whose model call a cancel stopped in flight ran: ErrCanceled
	// alone.
	ErrNotRun = errors.New("thread: turn never ran")
	// ErrDropped is wrapped by the error Turn.Wait returns for a turn
	// Turn.Cancel (from any process) canceled before it started, so its
	// message reached no model: Send it again if it still matters.
	ErrDropped = errors.New("thread: message dropped")
	// ErrTurnEnded is Turn.Steer of a turn that has ended: nothing is
	// offered, and no follow-up turn starts. Read the turn's Result; Send
	// a new message.
	ErrTurnEnded = errors.New("thread: the turn has ended")
	// ErrCanceled is wrapped by the error Turn.Wait returns for a turn
	// that ended canceled: Turn.Cancel, or a BusyInterrupt or
	// BusyRollback send felled it.
	// Read the records for what ran.
	ErrCanceled = errors.New("thread: turn canceled")
	// ErrBadSignature is the class of a signed decision that does not
	// verify: Submit of one whose signature does not match what it
	// signs (a tampered approval id, outcome, payload or key id), or on a
	// Storage with no approver keys (ApproverKeys); ErrUnknownKey wraps
	// it.
	// Sign with a key of the Storage's ApproverKeys.
	ErrBadSignature = errors.New("thread: bad signature")
	// ErrUnknownKey is Submit of a signed decision whose key id the
	// Storage's keyring (ApproverKeys) does not hold. It wraps
	// ErrBadSignature.
	// Add the key to ApproverKeys, or sign with one it holds.
	ErrUnknownKey error = &badSignature{"thread: unknown signing key"}
)

// TooEarlyError is NotDone before the call can no longer take effect. It
// matches ErrTooEarly. Nothing was recorded that closes the call.
type TooEarlyError struct {
	// NotBefore is the first moment, on the store's clock, that NotDone is
	// taken (UnknownCall.NotDoneFrom, which says why it is no promise).
	NotBefore time.Time
}

func (e *TooEarlyError) Error() string {
	return ErrTooEarly.Error() + ": not before " + answerTime(e.NotBefore)
}

func (e *TooEarlyError) Is(target error) bool { return target == ErrTooEarly }

// approvalClosed is a sentinel of the ErrApprovalClosed class.
type approvalClosed struct{ msg string }

func (e *approvalClosed) Error() string { return e.msg }

func (e *approvalClosed) Unwrap() error { return ErrApprovalClosed }

// badSignature is a sentinel of the ErrBadSignature class.
type badSignature struct{ msg string }

func (e *badSignature) Error() string { return e.msg }

func (e *badSignature) Unwrap() error { return ErrBadSignature }

// notServable is a sentinel of the ErrNotServable class.
type notServable struct{ msg string }

func (e *notServable) Error() string { return e.msg }

func (e *notServable) Unwrap() error { return ErrNotServable }

// errShutdown is the cancellation cause a Worker's Run gives a wake
// still running when its ShutdownGrace ends (ShutdownKind): the wake
// writes nothing more, waits for its canceled tool handlers and offers
// their answers, then ends its lease with the session due at once (it
// releases the lease or, with rows unread, renews it for a
// millisecond), so the next wake recovers without waiting out the lease
// TTL. A lease whose store call fails lapses at its TTL.
var errShutdown error = core.CancelCause(ShutdownKind)

// ShutdownKind is the kind of the cancellation cause a tool handler or
// model call reads from context.Cause(ctx) when a Worker's Run cut its
// wake off at the end of ShutdownGrace: a weft.CancelCause, so
// errors.Is(context.Cause(ctx), weft.CancelCause(thread.ShutdownKind))
// holds, as does errors.Is(…, context.Canceled). The run's invoke_agent
// span records it as weft.cancel.cause.
const ShutdownKind = "thread.shutdown"

// errWakePanicked is wrapped by the error Wake returns when the wake
// panicked in its own goroutine (an engine or storage fault,
// contained): it wrote nothing more and did not release its lease, and
// the first wake after the lease lapses recovers from the journal. A
// model or tool handler panic is not one: core contains it (the
// model's ends the turn model_error; a handler's is the call's result).
var errWakePanicked = errors.New("thread: wake panicked")

// classMembers are the errors whose class an error matching one of them
// is in, for an error that wraps a journal or engine error rather than
// thread's own value (an alias's class reaches only the alias).
var classMembers = []struct{ member, class error }{
	{engine.ErrInboxInput, ErrBadInput},
	{ErrUnknownDefinition, ErrNotServable},
	{ErrKeyMismatch, ErrNotServable},
	{ErrNoKeyring, ErrNotServable},
	{ErrWakeBudgetTooSmall, ErrNotServable},
	{ErrDamaged, ErrNotServable},
	{ErrSessionTooNew, ErrNotServable},
	{ErrFormat, ErrNotServable},
	{ErrGrantPredicate, ErrBadInput},
	{ErrCompactConfig, ErrBadInput},
	{core.ErrInvalidDecision, ErrBadInput},
}

// classesOf are the classes err is in by its members and does not
// match yet.
func classesOf(err error) []error {
	var out []error
	for _, c := range classMembers {
		if errors.Is(err, c.member) && !errors.Is(err, c.class) && !containsErr(out, c.class) {
			out = append(out, c.class)
		}
	}
	return out
}

func containsErr(errs []error, e error) bool {
	for _, x := range errs {
		if x == e {
			return true
		}
	}
	return false
}

// errorf is the error of a thread verb, fmt.Errorf's of format and
// args: an error argument whose text starts "thread: " reads without it,
// so the error says "thread:" once, and the error is in the classes of
// the errors it wraps (classMembers). Every error a verb returns is
// made by errorf or verbError.
func errorf(format string, args ...any) error {
	err := fmt.Errorf(format, bareArgs(args)...)
	if cs := classesOf(err); len(cs) > 0 {
		return classedError{err, cs}
	}
	return err
}

// bareArgs is args with each error read as a user reads it (reword),
// without "thread: " when its text starts so (bareError).
func bareArgs(args []any) []any {
	for i, a := range args {
		e, ok := a.(error)
		if !ok {
			continue
		}
		e = reword(e, nil)
		if strings.HasPrefix(e.Error(), "thread: ") {
			e = bareError{e}
		}
		args[i] = e
	}
	return args
}

// bareError is err read without its "thread: " prefix.
type bareError struct{ err error }

func (e bareError) Error() string { return strings.TrimPrefix(e.err.Error(), "thread: ") }

func (e bareError) Unwrap() error { return e.err }

// classedError is err, also in classes.
type classedError struct {
	err     error
	classes []error
}

func (e classedError) Error() string { return e.err.Error() }

func (e classedError) Unwrap() []error { return append([]error{e.err}, e.classes...) }

// wordings are this package's names of the engine's and the journal's
// sentinels: a verb's error reads each by its thread name (reword), so
// a user reads one text per error whatever layer made it; the texts
// stored in records stay the engine's.
var wordings = func() []wording {
	var out []wording
	for _, a := range []error{ErrNotFound, ErrExists, ErrConflict, ErrFormat, ErrSessionTooNew, ErrErased, ErrCap,
		ErrBusy, ErrDamaged, ErrWakeBudgetTooSmall, ErrReservedKey, ErrNoEntry, ErrNotPinnable, ErrSignatureRequired,
		ErrAlwaysUnderQuorum, ErrAlwaysNotAllowed, ErrGrantPredicate, ErrPrompt, ErrRestartLimit, ErrClosed, ErrSubagentDepth, ErrNothingToCompact,
		ErrCompactionSkipped, ErrSummaryTruncated, ErrInvalidCompaction, ErrCompactConfig} {
		for _, o := range a.(interface{ Unwrap() []error }).Unwrap() {
			if _, ok := o.(*sentinel.Error); ok {
				out = append(out, wording{o, o.Error(), strings.TrimPrefix(a.Error(), "thread: ")})
			}
		}
	}
	// The Before hook's SkipCompaction is the one cause of the engine's
	// "compaction canceled", which names the hook in plain words (the
	// text can be stored); the caller's error names the field.
	skipped := strings.TrimPrefix(ErrCompactionSkipped.Error(), "thread: ")
	return append([]wording{{engine.ErrCompactCanceled, engine.ErrCompactCanceled.Error() + " by " + engine.HookBefore, skipped},
		{engine.ErrInboxInput, engine.ErrInboxInput.Error(), strings.TrimPrefix(ErrBadInput.Error(), "thread: ")}}, out...)
}()

// wording is the text from of an error matching origin, read as to.
type wording struct {
	origin   error
	from, to string
}

// reword is err as a user reads it: every engine or journal sentinel in
// it named as this package names it (wordings), with the key of the
// verb (when key is set) not repeated in the cause: a journal error's
// detail that is only the key is dropped, "session <key>" reads "the
// session" and "session id <id>" "the session id". The engine's lease-lost error, a journal.ErrFenced inside
// the engine, is ErrLeaseLost, which is not one: a Worker acknowledges
// a fenced wake and retries a lost lease. err matches all it matched.
func reword(err error, key *SessionKey) error {
	if errors.Is(err, engine.ErrLeaseLost) {
		return ErrLeaseLost
	}
	text := err.Error()
	out := text
	var keyText string
	if key != nil {
		keyText = fmt.Sprintf("%q/%q", key.Namespace, key.ID)
	}
	for _, w := range wordings {
		if !strings.Contains(out, w.from) || !errors.Is(err, w.origin) {
			continue
		}
		if strings.Contains(w.to, w.from) && strings.Count(out, w.from) <= strings.Count(out, w.to) {
			continue // every occurrence is already the thread wording ("the wake budget …")
		}
		if keyText != "" {
			out = strings.Replace(out, w.from+": "+keyText, w.to, 1)
		}
		out = strings.Replace(out, w.from, w.to, 1)
	}
	if keyText != "" {
		out = strings.Replace(out, "session "+keyText, "the session", 1)
		out = strings.Replace(out, "session id "+strconv.Quote(key.ID), "the session id", 1)
	}
	if bad := strings.TrimPrefix(ErrBadInput.Error(), "thread: "); strings.Contains(out, bad+": "+bad) {
		out = strings.Replace(out, bad+": "+bad, bad, 1)
	}
	if out == text {
		return err
	}
	return reworded{out, err}
}

// reworded is err read as text (reword).
type reworded struct {
	text string
	err  error
}

func (e reworded) Error() string { return e.text }

func (e reworded) Unwrap() error { return e.err }
