package thread

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// Delegate hands task to a new child session of the session, started
// from def, and returns the Turn the task starts there: a delegation is
// a turn in a child session, so Wait, State, Events, Steer and Cancel on
// it are the turn verbs, read and written in the child. The child is in
// the session's namespace, its header's lineage names the session, it
// runs def's own options (as the child of a Subagent does), and its header's
// flags are the session's or def's (RequireSignedDecisions), so they only
// tighten. Once its turn ends it answers the session, which keeps the
// answer; the session's Usage counts what the child spent (Delegated).
//
// The IdempotencyKey option is required: without one Delegate fails with
// ErrBadInput and writes nothing (a retry without a key would pay for a
// second child). The child's id comes from the session and the key,
// keyed by the session's secret, so a retry with the same key, from any
// process with the session's Keys, returns a Turn on the same child and
// creates nothing new, also when the first call died between its writes
// or its reply was lost. The same key with another definition or another
// task is ErrConflict. After the child is deleted (Session.Delete of the
// child), the same key creates a fresh child under the same id. The
// child's turn is started by the session itself: its records name the
// session as the sender. The Actor named (else the Storage's, when its
// Actor option named one) is recorded in the child's header as who
// created it (SessionInfo.CreatedBy; none for neither); a retry
// keeps the first call's. A reserved Actor ("weft:") is ErrBadInput,
// before any write.
//
// A def with a prompt (Instructions) gets the values it declares, by name,
// from the session's newest run on its branch: those set for that run and
// the defaults its text used. When its text could not be made from them, a
// required value being missing (a session that never ran has none) or
// having another type, Delegate fails with ErrPrompt and ErrBadInput and
// creates nothing. A retry whose first call stored its task keeps the
// values of that call, whatever the session's are by then.
//
// Delegate needs no definition on the handle and no Worker in the
// process (a Storage with ExternalWorkers works; one with neither is
// ErrNoWorker, before any store call). Code is trusted: any definition
// may be delegated to, and the session's model can never call Delegate.
// A Worker that serves def runs the child; while none does, the child's
// wake fails with ErrUnknownDefinition (ErrNotServable: Run reports it
// once and leaves the child out) and the turn stays queued. A Worker
// resolves the child's definition by the name its header records, as
// for any session.
//
// Subagents are one level deep: Delegate on a child session's handle
// fails with ErrSubagentDepth (read from its header, so the process needs
// no definition to know it), and so does a def with subagents of its own
// (also ErrBadInput).
//
// MaxSubagents bounds the session's subagent calls only: a delegated child
// neither counts toward it nor waits for a slot. A child no Worker
// serves stays queued until a Worker that serves def runs it (Cancel
// its turn to end it there) or it is erased.
//
// A session that has taken the last inbox row of its life
// (journal.MaxConsumedOffers rows: each child's answer is one) could not
// take a new child's answer: Delegate under a new key fails with the
// consumed_offers *journal.CapError (ErrCap) and writes nothing, while a
// retry whose child exists still returns its Turn. A nil def is
// ErrBadInput. Every error reads "thread: delegate of "key": …".
func (s *Session) Delegate(ctx context.Context, def *Definition, task string, opts ...CommandOption) (*Turn, error) {
	if err := s.write(); err != nil {
		return nil, s.fail("delegate", err)
	}
	c := s.command(opts)
	switch {
	case def == nil || def.agent == nil:
		return nil, s.fail("delegate", fmt.Errorf("%w: a definition Define built is needed", ErrBadInput))
	case c.check() != nil:
		return nil, s.fail("delegate", c.check())
	case !c.keySet:
		return nil, s.fail("delegate", fmt.Errorf("%w: a delegation needs an IdempotencyKey", ErrBadInput))
	case len(def.subagents) > 0:
		return nil, s.fail("delegate", depthError{fmt.Sprintf("definition %q has subagents of its own, and %s", def.name, depthRule), true})
	}
	if err := checkKey(c.key); err != nil {
		return nil, s.fail("delegate", err)
	}
	h, err := journal.ReadHeader(ctx, s.st.views, s.key)
	if err != nil {
		return nil, s.fail("delegate", err)
	}
	if h.Lineage != nil {
		return nil, s.fail("delegate", depthError{fmt.Sprintf("the session is a child of %q, and %s", h.Lineage.ParentSession, depthRule), false})
	}
	ring, err := s.st.keyring(ctx, h, slog.Default())
	if err != nil {
		return nil, s.fail("delegate", err)
	}
	p := engine.Delegator{Store: s.st.views, Keyring: ring, Clock: engineClock{s.st.localClock()}, PromptUnused: logUnused(slog.Default(), s.key)}
	child, step, err := p.Delegate(ctx, s.key, c.key, task, def.names(), def.requireSigned, s.st.creator(c.actor, c.actorNamed), runPrompt(def.run.prompt))
	if err != nil {
		return nil, s.fail("delegate", reused("delegate", true, err))
	}
	id, err := engine.ChildTurnID(s.key.ID, step)
	if err != nil {
		return nil, s.fail("delegate", err)
	}
	return s.st.Session(SessionKey{Namespace: s.key.Namespace, ID: child}).Turn(id), nil
}

// depthError is a refusal for depth: it reads as its text and matches
// ErrSubagentDepth, and ErrBadInput too when the input itself is refused
// (a definition with subagents).
type depthError struct {
	text  string
	input bool
}

func (e depthError) Error() string { return e.text }

func (e depthError) Unwrap() []error {
	if e.input {
		return []error{ErrSubagentDepth, ErrBadInput}
	}
	return []error{ErrSubagentDepth}
}
