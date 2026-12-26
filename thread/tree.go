package thread

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"maps"
	"slices"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal"
)

// Entry is one record of the session's journal, as a read view: what it
// is and where it sits in the session's tree, never its content (a
// label's name aside). Kind and Phase name what it is, matched with this
// package's Kind and Phase constants (KindTurn, PhaseEnd, …); both sets
// are open. The conversation is Session.Messages, a turn's tool results
// Turn.Events, and the record's stored head and payload bytes the
// session's export (Session.Export).
type Entry struct {
	// Seq is the record's position in the journal, from 1: what After
	// takes to resume an Entries or a Watch after this entry.
	Seq uint64
	// ID is the record's id: what Path, Branch, Fork, Label and Pin
	// take.
	ID string
	// Parent is the id of the entry this one follows in the session's
	// tree: the branch tip when it was written; "" for the first entry
	// and for one written after a Branch to the root. Following Parent
	// from Status.Leaf gives the branch the model is shown (Path).
	Parent string
	// At is the store's clock when the record was committed.
	At    time.Time
	Kind  string
	Phase string
	// Step is the model step or tool call the record belongs to; "" for
	// a record of no step.
	Step string
	// Turn is the id of the turn the record belongs to (Session.Turn):
	// the turn its head names (a turn's start and end, a queued message,
	// a cancel, a steer), else the turn open when it was written; "" for
	// a record written between turns.
	Turn string
	// Actor is who the record is for (a decision's approver, a grant's
	// grantor, the sender of the message, steer or cancel a turn start,
	// queued record, steer, cancel or note was written for); "" when none. ActorKind is the actor's kind: for a
	// decision, grant or revocation offered through the session,
	// ViaUser; for one a tool's approval rule made, ViaRule (its Actor the
	// tool's name); records written by older versions may hold other
	// kinds ("approver" for the session-wide Approver before weft 0.27);
	// "" when the record has no actor.
	Actor     string
	ActorKind string
	// PromptName and PromptVersion name the prompt a turn's start stored the
	// instructions of (Instructions), or the adopt record that gave them to
	// an open turn, or the prompt that an end record says they could not be
	// made from (ErrPrompt); "" for any other record. The values and the text are
	// never in an Entry: Result.Values has the values.
	PromptName    string
	PromptVersion string
	// Status is a tool result's status: "ok", "error", "unknown",
	// "denied", "canceled" or "input_required" (an open set); "" for any
	// other record.
	Status string
	// Target is the id of the entry a leaf (KindLeaf: a Branch; ""
	// moves to the root), label (KindLabel) or pin (KindPin) record
	// points at; "" for any other record.
	Target string
	// Label is a label record's name (Session.Label); "" for any other
	// record and for a label of an erased session, whose name was
	// erased with the payloads.
	Label string
}

// entries makes the entries of a session's records in seq order, from
// its first: it carries the turn open between them (Entry.Turn) and the
// branch tip (Entry.Parent), which moves as the fold's does: to each
// record appended, and to a leaf record's target.
type entries struct {
	open string // the id of the turn open after the last record seen
	leaf string // the branch tip after the last record seen; "": the root
}

// entry is the entry of r, the record after the last one e saw.
func (e *entries) entry(r journal.StoredRecord) Entry {
	out := Entry{Seq: r.Seq, ID: r.ID, Parent: e.leaf, At: r.At, Kind: r.Kind, Phase: r.Phase, Step: r.Step, Turn: e.open}
	e.leaf = r.ID
	if r.Actor != nil {
		out.Actor, out.ActorKind = r.Actor.ID, r.Actor.Kind
	}
	if id := headTurn(r); id != "" {
		out.Turn = id
	}
	switch {
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart:
		e.open = out.Turn
		var h journal.TurnStartHead
		if decodeHead(r.Head, &h) == nil && h.Prompt != nil {
			out.PromptName, out.PromptVersion = h.Prompt.Name, h.Prompt.Version
		}
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseAdopt:
		var h journal.TurnAdoptHead
		if decodeHead(r.Head, &h) == nil && h.Prompt != nil {
			out.PromptName, out.PromptVersion = h.Prompt.Name, h.Prompt.Version
		}
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseEnd:
		e.open = ""
		var h journal.TurnEndHead
		if decodeHead(r.Head, &h) == nil && h.Prompt != nil {
			out.PromptName, out.PromptVersion = h.Prompt.Name, h.Prompt.Version
		}
	case r.Kind == journal.KindTool && r.Phase == journal.PhaseResult:
		var h journal.ToolResultHead
		if decodeHead(r.Head, &h) == nil {
			out.Status = h.Status
		}
	case r.Kind == journal.KindLeaf:
		var h journal.LeafHead
		if decodeHead(r.Head, &h) == nil {
			out.Target, e.leaf = h.Target, h.Target
		}
	case r.Kind == journal.KindLabel:
		var h journal.LabelHead
		if decodeHead(r.Head, &h) == nil {
			out.Target = h.Target
		}
		if len(r.Payload.Inline) > 0 && json.Unmarshal(r.Payload.Inline, &out.Label) != nil {
			out.Label = ""
		}
	case r.Kind == journal.KindPin:
		var h journal.PinHead
		if decodeHead(r.Head, &h) == nil {
			out.Target = h.Target
		}
	}
	return out
}

// entriesPast is the tracker once it saw recs, a session's records from
// its first. It reads back only to the turn start or end that says which
// turn is open.
func entriesPast(recs []journal.StoredRecord) entries {
	var e entries
	if len(recs) == 0 {
		return e
	}
	last := recs[len(recs)-1]
	e.entry(last)
	e.open = ""
	for _, r := range slices.Backward(recs) {
		if r.Kind != journal.KindTurn {
			continue
		}
		if r.Phase == journal.PhaseEnd {
			break
		}
		if r.Phase == journal.PhaseStart {
			if e.open = headTurn(r); e.open != "" {
				break
			}
			// A start that names no turn leaves the one before it open.
		}
	}
	return e
}

// Entries yields every record of the session as an entry, in seq order,
// every branch included, from its first record or after After(seq), the
// Seq of the last entry an earlier Entries or Watch yielded. It yields
// the records the session holds when the iteration begins and ends;
// Watch goes on following the session. Ranging over it again starts a
// new read with the same options.
//
// It ends without an error at the last record or when the loop breaks;
// every other end is one error, yielded as the last element and
// prefixed "thread: entries of": one wrapping ErrBadInput for an After
// past the session's last record, ErrNotFound for a session deleted,
// ErrClosed for a closed Storage, ctx's error once ctx ends (checked
// before each entry), and a failed read's error as it is (ErrDamaged
// among them); a read that fails yields no entry. An erased session's
// records remain, their payloads erased: Entries yields them, the
// erasure record last, as Watch does, and then ErrErased.
func (s *Session) Entries(ctx context.Context, opts ...ReadOption) iter.Seq2[Entry, error] {
	rc, bad := readOptions(opts)
	return func(yield func(Entry, error) bool) {
		if bad != nil {
			yield(Entry{}, s.fail("entries", bad))
			return
		}
		var out []Entry
		err := s.read(ctx, "entries", func(v *engine.View) error {
			if rc.after > v.Head {
				return afterPast(rc.after, v.Head)
			}
			seen := min(int(rc.after), len(v.Records))
			es := entriesPast(v.Records[:seen])
			out = make([]Entry, 0, len(v.Records)-seen)
			for _, r := range v.Records[seen:] {
				out = append(out, es.entry(r))
			}
			return nil
		})
		if errors.Is(err, ErrErased) {
			s.erasedEntries(ctx, rc.after, yield)
			return
		}
		for _, e := range out {
			if err != nil {
				break
			}
			if err = ctx.Err(); err != nil {
				err = s.readError(ctx, "entries", err)
				break
			}
			if !yield(e, nil) {
				return
			}
		}
		if err != nil {
			yield(Entry{}, err)
		}
	}
}

// erasedEntries is Entries of an erased session, which has no fold: it
// yields the entries of the records that remain after after, read as
// they are stored, then the error that ends them (ErrErased once every
// one is yielded).
func (s *Session) erasedEntries(ctx context.Context, after uint64, yield func(Entry, error) bool) {
	var cerr error
	stopped, err := s.tailEntries(ctx, after, func(e Entry) bool {
		if cerr = ctx.Err(); cerr != nil {
			return false
		}
		return yield(e, nil)
	})
	switch {
	case cerr != nil:
		yield(Entry{}, s.readError(ctx, "entries", cerr))
	case !stopped && err != nil:
		yield(Entry{}, s.readError(ctx, "entries", err))
	}
}

// afterPast is the error of an After past a session's last record.
func afterPast(after, head uint64) error {
	return recordedError{fmt.Sprintf("bad input: After(%d) is past the session's last record %d: pass the Seq of one of its entries", after, head), ErrBadInput}
}

// Path returns the records from the root to id, inclusive, in record
// order: the chain of parent links. A record the session does not hold
// fails with ErrNoEntry; a failed read with its error (ErrNotFound,
// ErrErased, ErrClosed, ctx's error), prefixed "thread: path of".
func (s *Session) Path(ctx context.Context, id string) ([]Entry, error) {
	var out []Entry
	if err := s.read(ctx, "path", func(v *engine.View) error {
		ids, err := v.State.Path(id)
		if err != nil {
			return err
		}
		on := make(map[string]bool, len(ids))
		for _, id := range ids {
			on[id] = true
		}
		var es entries
		out = make([]Entry, 0, len(ids))
		for _, r := range v.Records {
			if e := es.entry(r); on[r.ID] {
				out = append(out, e)
			}
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// Messages returns the messages the model is shown next, in
// conversation order, along the session's current branch with its latest
// compaction applied. A failed read returns its error (ErrNotFound,
// ErrErased, ErrClosed, ctx's error, ErrDamaged), prefixed "thread:
// messages of", and no messages.
func (s *Session) Messages(ctx context.Context) ([]core.Message, error) {
	var out []core.Message
	if err := s.read(ctx, "messages", func(v *engine.View) error {
		if ms := engine.Transcript(*v.State); ms != nil {
			out = engine.CloneMessages(ms)
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// Info reads what the session is: its key, the definition it runs, its
// public id, its title and metadata (Start, SetInfo), whether it takes
// signed decisions only, its parent, its origin and when it was
// created, read now. A failed
// read returns its error (ErrNotFound, ErrErased, ErrClosed, ctx's
// error, ErrDamaged), prefixed "thread: info of", and the zero
// SessionInfo.
func (s *Session) Info(ctx context.Context) (SessionInfo, error) {
	var out SessionInfo
	if err := s.read(ctx, "info", func(v *engine.View) error {
		out = headerInfo(v.Header)
		out.Title, out.Metadata, out.PublicID = v.State.Title, maps.Clone(v.State.Meta), publicIDOf(v)
		delete(out.Metadata, engine.PublicIDKey)
		if len(out.Metadata) == 0 {
			out.Metadata = nil
		}
		return nil
	}); err != nil {
		return SessionInfo{}, err
	}
	return out, nil
}

// CustomRecord is one application record of a session (AddRecord): its
// record id, its kind and its data (nil: none).
type CustomRecord struct {
	ID   string
	Kind string
	Data json.RawMessage
}

// Customs reads the session's application records (AddRecord), in
// record order. A failed read returns its error (ErrNotFound, ErrErased,
// ErrClosed, ctx's error, ErrDamaged), prefixed "thread: customs of",
// and no records.
func (s *Session) Customs(ctx context.Context) ([]CustomRecord, error) {
	var out []CustomRecord
	if err := s.read(ctx, "customs", func(v *engine.View) error {
		for _, c := range v.State.Customs {
			c.Data = bytes.Clone(c.Data)
			out = append(out, CustomRecord(c))
		}
		return nil
	}); err != nil {
		return nil, err
	}
	return out, nil
}

// Usage is a session's cost: its own turns (Turns: their model answers,
// and what their weft.Subagent calls spent, as RunResult.Usage counts a
// run; docs/limits.md L27 names what no record holds), its
// compaction summaries (Summaries) and its child sessions' (Delegated),
// never mixed.
//
// Summaries counts only written compactions: a summary attempt that
// failed, was rejected or truncated and asked again, or a
// provider-native attempt that fell back, is not recorded. Delegated
// counts what each child spent so far, settled or not, its summaries
// included, read from the child. For a subagent call's child that is erased,
// deleted or cannot be read it is what the child reported with its answer
// (or its erasure): the spend of the run the call started, not of later
// runs there. A child of Delegate that is gone drops out, and so does one
// that ended under weft 0.28 or older, which reported nothing
// (Session.Children reads the Usage of any child gone zero). A fork counts
// neither what it copied nor its origin's children.
type Usage struct {
	Turns     core.Usage
	Summaries core.Usage
	Delegated core.Usage
}

// Usage reads the session's cost ledger, over every branch, its
// children's included. A failed read of the session or of one of its
// children returns its error (ErrNotFound, ErrErased, ErrClosed, ctx's
// error, ErrDamaged, the store's), prefixed "thread: usage of", and the
// zero Usage. Its store calls are O(children): one Stat of the session
// (unchanged: no records read), one List of the children submitted to
// it, and per child a Stat and a read of its fold (a child not created
// yet, or gone before the session read its answer: also one read of the
// session's inbox and records).
func (s *Session) Usage(ctx context.Context) (Usage, error) {
	var uv engine.UsageView
	if err := s.read(ctx, "usage", func(v *engine.View) error {
		uv = engine.UsageOf(v)
		return nil
	}); err != nil {
		return Usage{}, err
	}
	u, err := (engine.Delegator{Store: s.st.views}).UsageFrom(ctx, s.key, uv)
	if err != nil {
		return Usage{}, s.readError(ctx, "usage", err)
	}
	return Usage(u), nil
}

// record offers one session-record row for the verb named verb, under
// the row key its options give (rowKey).
func (s *Session) record(verb string, opts []CommandOption, offer func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error)) error {
	return s.recordAs(verb, s.command(opts), offer)
}

// recordAs is record under the folded options c.
func (s *Session) recordAs(verb string, c commandConfig, offer func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error)) error {
	if err := s.write(); err != nil {
		return s.fail(verb, err)
	}
	if err := c.check(); err != nil {
		return s.fail(verb, err)
	}
	key, err := s.rowKey(c.key, c.keySet)
	if err != nil {
		return s.fail(verb, err)
	}
	in := s.inbox()
	in.Keyed = c.keySet
	_, err = offer(in, engine.Verified(string(c.actor)), key)
	return s.fail(verb, reused(verb, c.keySet, err))
}

// Label names record id (a bookmark, a checkpoint); the name never
// enters the model's context. A repeat names it again, to the same
// effect; with IdempotencyKey a retry is the first label, and the key
// with another record or name is ErrConflict.
func (s *Session) Label(ctx context.Context, id, name string, opts ...CommandOption) error {
	return s.record("label", opts, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		return in.Label(ctx, s.key, from, key, id, name)
	})
}

// An InfoOption configures one SetInfo. The family is sealed: Title,
// Metadata, Actor and IdempotencyKey. Of two options of one kind the
// last wins.
type InfoOption interface{ applyInfo(*infoCall) }

// infoCall is one SetInfo call's configuration.
type infoCall struct {
	info infoFields
	cmd  commandConfig
}

// SetInfo changes the session's title (Title) and metadata (Metadata)
// with one info record: a Title or Metadata not given leaves that part
// as it is, and the metadata given is merged over the session's
// (Metadata): a key given "" is removed, and removing a key the session
// does not have is accepted and changes nothing. Info reads the result.
// It is checked before anything is offered, as Start checks it: a call
// that names neither a title nor a metadata key is ErrBadInput (a key
// given "" names one: a call of removals alone is legal), a key under
// "weft." ErrReservedKey, a
// string that is not valid UTF-8 or a record over the payload cap
// ErrBadInput. With
// IdempotencyKey a retry is applied once, and the key with another title
// or metadata is ErrConflict; without one a repeat writes a second,
// equal record (the result reads the same). A session this build cannot
// read is ErrSessionTooNew, nothing offered: SetInfo costs one Stat for
// that check and one Offer.
func (s *Session) SetInfo(ctx context.Context, opts ...InfoOption) error {
	c := infoCall{cmd: commandConfig{actor: s.st.actor}}
	c.cmd.bad = each(opts, func(o InfoOption) { o.applyInfo(&c) })
	return s.recordAs("set info", c.cmd, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		if c.info.title == "" && len(c.info.meta) == 0 {
			return journal.InboxRow{}, fmt.Errorf("%w: SetInfo names no title and no metadata: Title(\"\") counts as not given", ErrBadInput)
		}
		return in.SetInfo(ctx, s.key, from, key, c.info.title, c.info.meta)
	})
}

// AddRecord records application state: a kind (not under "weft/") and
// opaque JSON data, kept through every compaction and never shown to the
// model (Customs reads them back). Without an IdempotencyKey it is not
// retry-safe: each call adds a record, so a repeat after an error adds a
// second one; with one a retry is the first record. A session this build
// cannot read is ErrSessionTooNew, nothing offered: AddRecord costs one
// Stat for that check and one Offer.
func (s *Session) AddRecord(ctx context.Context, kind string, data json.RawMessage, opts ...CommandOption) error {
	return s.record("add record", opts, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		return in.Custom(ctx, s.key, from, key, kind, data)
	})
}

// AddMessage adds an application message to what the model is shown,
// on the session's current branch, under a kind (not under "weft/"); it
// starts no turn, unlike Send. Between turns only: ErrBusy while a turn
// is open. Without an IdempotencyKey it is not retry-safe: each call
// adds a record, so a repeat after an error shows the model the message
// twice; with one a retry is the first message (or, while a turn is
// open, ErrBusy: nothing is added twice). ErrBusy on a retry does not
// tell whether the first was added: once the session is at rest,
// Session.Entries (or Messages) holds its custom_message record when it
// was.
func (s *Session) AddMessage(ctx context.Context, kind string, msg core.Message, opts ...CommandOption) error {
	return s.record("add message", opts, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		return in.CustomMessage(ctx, s.key, from, key, kind, msg)
	})
}

// Pin marks record id to stay in the model's context through every
// compaction. A record that carries no message fails with
// ErrNotPinnable. A repeat pins it again, to the same effect; with
// IdempotencyKey a retry is the first pin, and the key with another
// record is ErrConflict.
func (s *Session) Pin(ctx context.Context, id string, opts ...CommandOption) error {
	return s.record("pin", opts, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		return in.Pin(ctx, s.key, from, key, id)
	})
}

// BranchOption configures one Branch call: SummarizeAbandoned, Actor
// and IdempotencyKey. The set is closed. Of two options of one kind the
// last wins.
type BranchOption interface{ applyBranch(*branchCall) }

// branchCall is one Branch call's configuration.
type branchCall struct {
	summarize func(ctx context.Context, left []core.Message) (string, error)
	cmd       commandConfig
}

// summarizeAbandoned is the BranchOption SummarizeAbandoned returns.
type summarizeAbandoned func(ctx context.Context, left []core.Message) (string, error)

func (f summarizeAbandoned) applyBranch(c *branchCall) { c.summarize = f }

// SummarizeAbandoned returns the BranchOption that summarizes the
// branch being left with sum (the host's model call) and shows the
// summary in its place on the new path. sum gets the messages as they
// are, mostly with the model's answer last: a model call over them needs
// what SummaryInput says of a Summarizer's. An error from sum fails the
// Branch, which writes nothing; a panic in sum is its error, reported
// once (one Warn "thread: hook panicked" line through slog.Default). A
// nil sum is no summary, the default.
func SummarizeAbandoned(sum func(ctx context.Context, left []core.Message) (string, error)) BranchOption {
	return summarizeAbandoned(sum)
}

// Branch moves the session's leaf to record id (a leaf record, never a
// rewrite): the next turn continues from there. Between turns only
// (ErrBusy); a record the session does not hold fails with ErrNoEntry.
// With IdempotencyKey a retry is the first branch (while a turn is open,
// ErrBusy), and the key with another record is ErrConflict. With
// SummarizeAbandoned too, a retry is recognised before the summarizer
// runs: it returns nil, the first summary stands, and the summarizer is
// not called again; the key at another record is ErrConflict. A refusal on a retry does not
// tell whether the first branch was applied: once the session is at
// rest, Session.Entries holds the leaf record at id when it was.
// Without one a repeat writes the leaf again, and with
// SummarizeAbandoned a second summary.
func (s *Session) Branch(ctx context.Context, id string, opts ...BranchOption) error {
	c := branchCall{cmd: commandConfig{actor: s.st.actor}}
	c.cmd.bad = each(opts, func(o BranchOption) { o.applyBranch(&c) })
	return s.recordAs("branch", c.cmd, func(in engine.Inbox, from engine.Sender, key string) (journal.InboxRow, error) {
		var eo []engine.BranchOption
		if c.summarize != nil {
			rctx, done, err := s.st.runOn(ctx, s.key)
			if err != nil {
				return journal.InboxRow{}, err
			}
			defer done()
			ctx = rctx
			eo = append(eo, engine.SummarizeLeft(summarizeContained(c.summarize, hookPanickedTo(slog.Default(), s.key))))
		}
		row, err := in.Branch(ctx, s.key, from, key, id, eo...)
		return row, endedOr(ctx, err)
	})
}

// summarizeContained is sum with a panic contained as its error and
// reported to panicked: the Branch fails as on an error.
func summarizeContained(sum func(context.Context, []core.Message) (string, error), panicked func(hook string, p any)) engine.Summarizer {
	return func(ctx context.Context, left []core.Message) (text string, err error) {
		defer func() {
			if p := recover(); p != nil {
				panicked("SummarizeAbandoned", p)
				text, err = "", fmt.Errorf("SummarizeAbandoned panicked: %v", p)
			}
		}()
		return sum(ctx, left)
	}
}

// ForkOption configures one Fork: Title, Metadata, Actor and
// IdempotencyKey. The set is closed. Of two options of one kind the last
// wins.
type ForkOption interface{ applyFork(*forkCall) }

// forkCall is one Fork call's configuration.
type forkCall struct {
	info   infoFields
	actor  Actor
	key    string
	keySet bool
}

// Fork copies the session up to record id into a new session in the
// same storage and namespace, under an id the engine mints, and returns
// the reference to it: the fork has its own key material, the origin's
// flags, fork_of naming the record, and in its ext the definition its
// origin's header records and the key check of its own key_ref, so a
// Worker runs it under the definition that serves the origin. Its title
// and metadata are the origin's at the fork point, with Title replacing
// the title and Metadata merged over the pairs, "" removing a key (checked as Start checks
// them, before anything is read); its public id is not the origin's (a
// fork has none). A Title or Metadata given is written as the fork's own
// info records, by the Actor (else the Storage's), in the one store call
// that creates the fork, so the fork exists with them or not at all. The
// fork's header records the Actor named (else the Storage's named one;
// none for neither) as its creator (ext.created_by;
// SessionInfo.CreatedBy), given alone or with info. The records the fork
// copies keep their actors. A call the origin started and had not finished at
// the fork point is the origin's: the fork records it unknown and never
// runs it. A use-limited grant does not carry over. A request open at
// the fork point stays open in the fork and in the origin: approved in
// both, the call runs twice, each with its own idempotency key (two
// payments). Deny it in one. It stays open even past its deadline: Fork
// reads no clock, and the fork's first wake expires it by the store's
// time. A fork with a turn open (running, or waiting on an approval or a
// child) or a message queued is left due as Storage.Import leaves an import: one Stat, then
// a Claim and a Release at the store's now, so a Worker's next sweep
// wakes it and that wake sets its own next wake time (an approval's
// expiry); an error of that step returns the fork's reference with the
// error, the fork stored and not due until a write to it. id must end
// an append (ErrNoEntry for a record the session does not hold). Each
// copied payload is checked against its stored commitment under the
// session's key material (the Storage's Keys): one that does not match
// (wrong key material, or the payload changed), or a present payload
// with no commitment, fails the fork with ErrDamaged, and nothing is
// created. The fork's secret comes from the Storage's KeySource, asked
// for the fork's own key_ref.
//
// With IdempotencyKey the fork's id comes from the session and the key,
// keyed by the session's secret: a retry with the same key, from any
// process with the session's Keys, returns the same fork and copies
// nothing again, also when the first call's reply was lost after the
// fork was stored; the same key at another record, or with another
// Title or Metadata than the fork was made with (one where it had none,
// or none where it had one), is ErrConflict; the Actor is not compared
// (the first call's is kept, also as the fork's creator). Such
// an id is not time-ordered like NewSessionID's (Sessions lists in id
// order), and a keyed fork made again after that fork was deleted gets
// the same id and key reference. A key outside its grammar is
// ErrBadInput. Without a key each call mints a
// new id, so a retry after an error whose outcome is unknown (ctx ended
// during the store's create) may leave a second fork; list the origin's
// forks by SessionInfo.ForkOf to find one. Every error reads "thread:
// fork of "key": …".
func (s *Session) Fork(ctx context.Context, id string, opts ...ForkOption) (*Session, error) {
	if err := s.use(); err != nil {
		return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
	}
	var c forkCall
	if err := each(opts, func(o ForkOption) { o.applyFork(&c) }); err != nil {
		return nil, errorf("thread: fork of %s: %w", quoted(s.key), err)
	}
	if err := c.actor.check(); err != nil {
		return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
	}
	if c.keySet {
		if err := checkKey(c.key); err != nil {
			return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
		}
	}
	info, err := engine.NewInfo(c.info.title, c.info.meta, "")
	if err != nil {
		return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
	}
	actor := c.actor
	if actor == "" {
		actor = s.st.actor
	}
	var (
		seq uint64
		h   journal.Header
	)
	if err := s.view(ctx, func(v *engine.View) error {
		h = v.Header
		for _, r := range v.Records {
			if r.ID == id {
				seq = r.Seq
			}
		}
		return nil
	}); err != nil {
		return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
	}
	if seq == 0 {
		return nil, errorf("thread: fork of %s: %w: record %q", quoted(s.key), ErrNoEntry, id)
	}
	ring, err := s.st.keyring(ctx, h, slog.Default())
	if err != nil {
		return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
	}
	fid, ref := NewSessionID(), "thread/"+NewSessionID()
	if c.keySet {
		if fid, err = engine.ForkSessionID(ring, h, c.key); err != nil {
			return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
		}
		ref = "thread/" + fid
		// A retry: the fork the key names exists already.
		switch fh, err := journal.ReadHeader(ctx, s.st.views, SessionKey{Namespace: s.key.Namespace, ID: fid}); {
		case err == nil:
			if err := engine.SameFork(ctx, s.st.views, fh, s.key.ID, id, info); err != nil {
				return nil, verbError("thread: fork of "+quoted(s.key), &s.key, reused("fork", true, err))
			}
			return s.forked(ctx, SessionKey{Namespace: fh.Namespace, ID: fh.ID})
		case !errors.Is(err, journal.ErrNotFound):
			return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
		}
	}
	secret, err := s.st.secret(ctx, ref, slog.Default(), s.key)
	if err != nil {
		return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
	}
	fh, err := engine.Fork(ctx, s.st.views, s.key, seq, engine.ForkSpec{ID: fid, KeyRef: ref, Salt: secret, Keyring: ring,
		Clock: engineClock{s.st.localClock()}, Info: info, From: engine.Verified(string(actor)),
		CreatedBy: s.st.creator(c.actor, c.actor != "")})
	if c.keySet && errors.Is(err, journal.ErrExists) {
		// Another call under the key stored the fork meanwhile.
		if fh, err = journal.ReadHeader(ctx, s.st.views, SessionKey{Namespace: s.key.Namespace, ID: fid}); err == nil {
			err = reused("fork", true, engine.SameFork(ctx, s.st.views, fh, s.key.ID, id, info))
		}
		if err != nil {
			return nil, verbError("thread: fork of "+quoted(s.key), &s.key, err)
		}
	}
	if err != nil {
		return nil, errorf("thread: %w", err) // "fork of …", "bad fork: …"
	}
	return s.forked(ctx, SessionKey{Namespace: fh.Namespace, ID: fh.ID})
}

// forked returns the reference to fk, a fork of the session, once it is
// due when it has a turn open or a message queued (Fork).
func (s *Session) forked(ctx context.Context, fk SessionKey) (*Session, error) {
	stat, err := s.st.views.Stat(ctx, fk)
	if err == nil && (stat.OpenTurn != "" || stat.Reserve > 0) { // the reserve: a queued message
		err = s.st.leaveDue(ctx, fk)
	}
	if err != nil {
		return s.st.Session(fk), errorf("thread: fork of %s: the fork %s is stored, not yet due: %w", quoted(s.key), quoted(fk), err)
	}
	return s.st.Session(fk), nil
}
