package engine

import (
	"bytes"
	"cmp"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/internal/sentinel"
	"github.com/weftbase/weft/journal"
)

// The session tree: every record is a node whose parent is
// the session's leaf when it was appended. After a record is appended
// the leaf is that record, or, for a leaf record, its target ("" is the
// root). Navigation appends a leaf record and rewrites nothing; the
// transcript is built from the root to the leaf along the parent links.
// The session records beside it are branch_summary, label, info,
// custom, custom_message and pin. Each comes in as an inbox row the
// writer consumes, as a grant does.

// Errors of the session-record calls. Match with errors.Is.
var (
	// ErrNoRecord is a target the session does not hold.
	ErrNoRecord = sentinel.New("no such record")
	// ErrNotPinnable is a pin of a record that carries no message.
	ErrNotPinnable = sentinel.New("record carries no message")
	// ErrReservedKey is an info key under ReservedMetaPrefix or a custom
	// kind under ReservedKindPrefix, refused at the inbox. Read back, a
	// record that names one is not damage: the fold skips it, as a
	// record it does not know, or, critical (a custom message), it is
	// ErrUnsupported.
	// It is also ErrInboxInput: a call refused as written.
	ErrReservedKey = sentinel.Wrap("reserved key", ErrInboxInput)
)

// Reserved names.
const (
	// ReservedMetaPrefix starts the metadata keys that are weft's own;
	// SetInfo refuses them.
	ReservedMetaPrefix = "weft."
	// PublicIDKey is the metadata key of a session's public id, the one
	// key under ReservedMetaPrefix an info record holds: Created writes
	// it, in an info record of its own, and the fold reads it.
	PublicIDKey = ReservedMetaPrefix + "session.public_id"
	// ReservedKindPrefix starts the custom kinds that are weft's own;
	// Custom and CustomMessage refuse them.
	ReservedKindPrefix = "weft/"
	// MaxMetaKeyBytes and MaxMetaValueBytes bound one metadata pair
	// NewInfo takes: core's limits on run metadata (core.Metadata), so
	// every stored pair can ride the session's calls.
	MaxMetaKeyBytes   = 128
	MaxMetaValueBytes = 1024
)

// Inbox rows for session records.
const (
	// RowBranch moves the leaf to the record its Target names ("": the
	// root). Its payload is null, or the summary of the branch being
	// left (a JSON string) with the leaf it was made for in its head.
	RowBranch = journal.OfferBranch
	// RowLabel names the record its Target names; the name is the payload.
	RowLabel = "label"
	// RowInfo sets the title and metadata; its payload is an infoPayload.
	RowInfo = "info"
	// RowCustom stores the host's data; its head names the kind.
	RowCustom = "custom"
	// RowCustomMessage puts a message in the model's context; its head
	// names the kind, its payload is the message.
	RowCustomMessage = "custom_message"
	// RowPin pins the record its Target names.
	RowPin = "pin"
)

// summaryOpen and summaryClose wrap a summary as the model reads it:
// thread's pinned compaction markers (model-visible bytes).
const (
	summaryOpen  = "<weft-summary>"
	summaryClose = "</weft-summary>"
)

// summaryMessage is a summary as the model reads it: one user message.
func summaryMessage(text string) core.Message {
	return core.User(summaryOpen + "\n" + text + "\n" + summaryClose)
}

// Custom is one custom record: the host's data under its kind.
type Custom struct {
	ID   string // the record id
	Kind string
	Data json.RawMessage // nil: none
}

// node is one record in the tree.
type node struct {
	parent string // "": the root
	seq    uint64
	depth  uint32 // the number of records from the root to it, itself included
	msg    bool   // it carries a message the model may be shown
	leaf   bool   // a leaf record: a move, never a branch target
	// read: what was shown on the line was read here, by a model call, a
	// compaction or a branch summary (reads).
	read   bool
	target string // a leaf record's target, the record it moved to
	step   string // the step the record names; "": none
	// run is the first record of the run it is in: the records before it on
	// its line that were written one right after the other. nil: itself.
	run *node
	// left is, for a branch summary, the end of the branch it tells of:
	// where the leaf record written right before it was appended. After
	// any other record it is on the summary's own line and tells of
	// nothing. "" for any other record.
	left string
}

// shown is one message of the transcript and the seq of the record it
// comes from.
type shown struct {
	seq uint64
	msg core.Message
}

// Tree is the session tree and the session records of the fold. State
// embeds it; Fold and Apply are its only writers.
type Tree struct {
	// Leaf is the session's current leaf: the record the next record
	// attaches to, and the end of the transcript's path; "" is the root.
	Leaf string
	// Labels holds each labelled record's name, the last label's.
	Labels map[string]string
	// Title is the title the last info record that names one names; ""
	// before one does.
	Title string
	// Meta is every info record's metadata merged in record order.
	Meta map[string]string
	// Customs holds the custom records, in record order.
	Customs []Custom
	// Pinned holds the pinned records' ids, on every branch: a pinned
	// result's is its owner's, the model step whose tool message shows
	// it (State.owner).
	Pinned map[string]bool

	nodes  map[string]*node // never written once in here: State.Clone shares them
	last   string           // the id of the last record
	extras []shown          // branch summaries and custom messages, in seq order
}

// node is the record id's place in the tree; the zero node when the tree
// does not hold it.
func (t *Tree) node(id string) node {
	if n, ok := t.nodes[id]; ok {
		return *n
	}
	return node{}
}

// attach adds r to the tree under the current leaf and makes it the
// leaf. A leaf record then moves the leaf to its target (Tree.leaf).
func (t *Tree) attach(r journal.Record) {
	if t.nodes == nil {
		t.nodes = map[string]*node{}
	}
	p := t.nodes[t.Leaf]
	n := &node{parent: t.Leaf, seq: r.Seq, depth: t.node(t.Leaf).depth + 1, msg: carriesMessage(r), leaf: r.Kind == journal.KindLeaf, step: r.Step, read: reads(r)}
	if p != nil && p.seq+1 == r.Seq {
		n.run = cmp.Or(p.run, p)
	}
	if r.Kind == journal.KindBranchSummary {
		n.left = t.node(t.last).parent
	}
	t.nodes[r.ID] = n
	t.Leaf, t.last = r.ID, r.ID
}

// reads reports a record that stands for a read of the messages before it
// on its line: a model call that started or answered, a compaction (a
// summary or a trim), a branch summary.
func reads(r journal.Record) bool {
	switch r.Kind {
	case journal.KindModel:
		return r.Phase == journal.PhaseIntent || r.Phase == journal.PhaseResult
	case journal.KindCompaction, journal.KindBranchSummary:
		return true
	}
	return false
}

// carriesMessage reports a record the transcript may show a message of:
// a turn start, a steer, a model result, a tool or child result, a
// resolve decision, a custom message or a branch summary.
func carriesMessage(r journal.Record) bool {
	switch {
	case r.Kind == journal.KindTurn && r.Phase == journal.PhaseStart,
		r.Kind == journal.KindSteer, r.Kind == journal.KindModel && r.Phase == journal.PhaseResult,
		r.Kind == journal.KindTool && r.Phase == journal.PhaseResult, r.Kind == journal.KindChild && r.Phase == journal.PhaseResult,
		r.Kind == journal.KindCustomMessage, r.Kind == journal.KindBranchSummary:
		return true
	case r.Kind == journal.KindDecision && r.Phase == "" && r.Flags&journal.FlagCritical != 0:
		var h journal.DecisionHead
		return decodeHead(r.Head, &h) == nil && (h.Outcome == OutcomeResolve || h.Outcome == OutcomeResolveError)
	}
	return false
}

// held reports a record the tree holds; "" (the root) is held.
func (t *Tree) held(id string) bool {
	_, ok := t.nodes[id]
	return id == "" || ok
}

// branchable reports a record a branch may move to: one the tree holds
// that is not a leaf record ("" the root is one).
func (t *Tree) branchable(id string) bool { return t.held(id) && !t.node(id).leaf }

// parentOf is the parent of the record id; "" for the root or a record
// the tree does not hold.
func (t *Tree) parentOf(id string) string { return t.node(id).parent }

// Path returns the ids of the records from the root to id, inclusive,
// in record order: the chain of parent links. A leaf record's own parent
// is where it was appended, not its target. id "" is the root and
// returns none; one the session does not hold is ErrNoRecord.
func (t *Tree) Path(id string) ([]string, error) {
	if !t.held(id) {
		return nil, fmt.Errorf("%w: record %q", ErrNoRecord, id)
	}
	var out []string
	for ; id != ""; id = t.node(id).parent {
		out = append(out, id)
	}
	slices.Reverse(out)
	return out, nil
}

// line is the path from the root to a record, in record order: what a
// reader of one branch asks which records are on it.
type line []lineRec

type lineRec struct {
	seq uint64
	id  string
}

// line is the path from the root to id. A record's parent is always an
// earlier one, so its seqs rise.
func (t *Tree) line(id string) line { return t.lineFrom(id, 0) }

// lineFrom is the end of the path from the root to id: its records at seq
// from or after it.
func (t *Tree) lineFrom(id string, from uint64) line {
	n, ok := t.nodes[id]
	if !ok || n.seq < from {
		return nil
	}
	size := uint64(n.depth)
	if from > 0 {
		size = min(size, n.seq-from+1)
	}
	on := make(line, size)
	i := len(on)
	for ; id != "" && n.seq >= from; n = t.nodes[id] {
		i--
		on[i] = lineRec{seq: n.seq, id: id}
		id = n.parent
	}
	return on[i:]
}

// find is the place of the first record at seq or after it, and whether it
// is at seq.
func (l line) find(seq uint64) (int, bool) {
	return slices.BinarySearchFunc(l, seq, func(r lineRec, seq uint64) int { return cmp.Compare(r.seq, seq) })
}

// readBetween reports a read (reads) on the line l after the record at seq
// from and before the one at seq to; neither need be on it.
func (t *Tree) readBetween(l line, from, to uint64) bool {
	i, _ := l.find(from + 1)
	for ; i < len(l) && l[i].seq < to; i++ {
		if t.node(l[i].id).read {
			return true
		}
	}
	return false
}

// at is the id of the record at seq, if it is on the line.
func (l line) at(seq uint64) (id string, ok bool) {
	i, ok := l.find(seq)
	if !ok {
		return "", false
	}
	return l[i].id, true
}

func (l line) has(seq uint64) bool {
	_, ok := l.at(seq)
	return ok
}

// branchFrom is the record the branch from the current leaf to target
// grew from: the last record both paths hold; "" when they share none.
func (t *Tree) branchFrom(target string) string {
	a, _ := t.Path(t.Leaf)
	b, _ := t.Path(target)
	from := ""
	for i := 0; i < len(a) && i < len(b) && a[i] == b[i]; i++ {
		from = a[i]
	}
	return from
}

// leaf applies a leaf record: its target must be held, and no turn may
// be open (a turn's records stay on one line).
func (s *State) leaf(r journal.Record) error {
	var h journal.LeafHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if s.open() != nil {
		return errors.New("leaf inside an open turn")
	}
	if !s.held(h.Target) {
		return fmt.Errorf("leaf to %q, a record the journal does not hold", h.Target)
	}
	if n, ok := s.nodes[r.ID]; ok {
		moved := *n // another State may hold n (Clone)
		moved.target = h.Target
		s.nodes[r.ID] = &moved
	}
	s.Leaf = h.Target
	return nil
}

// branchLeafID is the id of the leaf record a branch row becomes: derived
// from the row's dedupe key, as a grant's id is (RowGrantID), so the
// API that offers the row can tell from the records that it applied.
// It has a random record id's form ("r" and 26 base32 characters).
func branchLeafID(dedupeKey string) string { return keyedRecordID("weft.leaf.v1", dedupeKey) }

// rowRecordID is the id of the record a steer row or a session-record row
// (sessionRow) but a branch or a compaction becomes, derived as
// branchLeafID is: the same write repeated after an export and import,
// which carries no inbox, finds the record it became (State.rowApplied).
func rowRecordID(dedupeKey string) string { return keyedRecordID("weft.row.v1", dedupeKey) }

// rowApplied reports a row whose record the session holds already.
func (s *State) rowApplied(r journal.InboxRow) bool { return s.held(rowRecordID(r.DedupeKey)) }

func keyedRecordID(tag, dedupeKey string) string {
	h := sha256.New()
	for _, f := range []string{tag, dedupeKey} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	id, _ := journal.NewRecordID(bytes.NewReader(h.Sum(nil))) // 32 bytes: never short
	return id
}

// branchSummary applies a branch summary: a non-empty text, shown in the
// left branch's place.
func (s *State) branchSummary(r journal.Record) error {
	var h journal.BranchSummaryHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var text string
	if err := json.Unmarshal(r.Payload.Inline, &text); err != nil {
		return err
	}
	if text == "" {
		return errors.New("branch summary with no text")
	}
	if s.open() != nil {
		return errors.New("branch summary inside an open turn")
	}
	s.extras = append(s.extras, shown{seq: r.Seq, msg: summaryMessage(text)})
	return nil
}

// label applies a label of a held record.
func (s *State) label(r journal.Record) error {
	var h journal.LabelHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	var name string
	if err := json.Unmarshal(r.Payload.Inline, &name); err != nil {
		return err
	}
	if h.Target == "" || !s.held(h.Target) || name == "" {
		return fmt.Errorf("label %q of %q", name, h.Target)
	}
	if s.Labels == nil {
		s.Labels = map[string]string{}
	}
	s.Labels[h.Target] = name
	return nil
}

// infoPayload is an info record's payload and an info row's.
type infoPayload struct {
	Title string            `json:"title,omitempty"`
	Meta  map[string]string `json:"meta,omitempty"`
}

// checkInfo refuses an info that names a reserved key (ErrReservedKey)
// or nothing at all (ErrInboxInput). Read back (stored), an info may
// hold PublicIDKey.
func checkInfo(p infoPayload, stored bool) error {
	for _, k := range slices.Sorted(maps.Keys(p.Meta)) {
		if strings.HasPrefix(k, ReservedMetaPrefix) && (!stored || k != PublicIDKey) {
			return fmt.Errorf("%w: metadata key %q: the %q keys belong to the header", ErrReservedKey, k, ReservedMetaPrefix)
		}
	}
	if p.Title == "" && len(p.Meta) == 0 {
		return fmt.Errorf("%w: info names no title and no key", ErrInboxInput)
	}
	return nil
}

// info applies an info record: the title is the last info's, the
// metadata merged in record order, an empty value removing its key (a
// key never held stays absent), so Meta holds live pairs alone and is
// nil when none is left. Weft before 0.27 wrote the same bytes for a
// value it kept as "": such a record now removes its key too. A fork's
// copy of its origin's public id (PublicIDKey) is not the fork's: the
// fold drops it.
func (s *State) info(r journal.Record) error {
	var p infoPayload
	if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
		return err
	}
	if err := checkInfo(p, true); err != nil {
		return err
	}
	if _, ok := p.Meta[PublicIDKey]; ok && r.Seq <= s.fork {
		delete(p.Meta, PublicIDKey)
	}
	if p.Title != "" {
		s.Title = p.Title
	}
	if len(p.Meta) > 0 {
		// A new map, never an edit of the old one: a run observed
		// before this record keeps the metadata it was stamped with.
		meta := maps.Clone(s.Meta)
		if meta == nil {
			meta = map[string]string{}
		}
		for k, v := range p.Meta {
			if v == "" {
				delete(meta, k)
			} else {
				meta[k] = v
			}
		}
		if len(meta) == 0 {
			meta = nil
		}
		s.Meta = meta
	}
	return nil
}

// checkKind refuses an empty custom kind (ErrInboxInput) or a reserved
// one (ErrReservedKey).
func checkKind(kind string) error {
	switch {
	case kind == "":
		return fmt.Errorf("%w: no kind", ErrInboxInput)
	case strings.HasPrefix(kind, ReservedKindPrefix):
		return fmt.Errorf("%w: kind %q: the %q prefix is weft's own", ErrReservedKey, kind, ReservedKindPrefix)
	}
	return nil
}

// custom applies a custom record.
func (s *State) custom(r journal.Record) error {
	var h journal.CustomHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if err := checkKind(h.Kind); err != nil {
		return err
	}
	if !json.Valid(r.Payload.Inline) {
		return errors.New("custom data is not JSON")
	}
	c := Custom{ID: r.ID, Kind: h.Kind}
	if !bytes.Equal(r.Payload.Inline, []byte(`null`)) {
		c.Data = r.Payload.Inline
	}
	s.Customs = append(s.Customs, c)
	return nil
}

// customMessage applies a custom message: one message on core's wire,
// in the transcript from its place on the path.
func (s *State) customMessage(r journal.Record) error {
	var h journal.CustomHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if err := checkKind(h.Kind); err != nil {
		return err
	}
	m, err := decodeWire(r.Payload.Inline)
	if err != nil {
		return err
	}
	if s.open() != nil {
		return errors.New("custom message inside an open turn")
	}
	s.extras = append(s.extras, shown{seq: r.Seq, msg: m})
	return nil
}

// decodeWire reads one message on core's wire with a role.
func decodeWire(b []byte) (core.Message, error) {
	var m core.Message
	if err := json.Unmarshal(b, &m); err != nil {
		return core.Message{}, err
	}
	if m.Role == "" {
		return core.Message{}, errors.New("message has no role")
	}
	return m, nil
}

// pin applies a pin of a held record that carries a message.
func (s *State) pin(r journal.Record) error {
	var h journal.PinHead
	if err := decodeHead(r.Head, &h); err != nil {
		return err
	}
	if n, ok := s.nodes[h.Target]; !ok || !n.msg {
		return fmt.Errorf("pin of %q, no record that carries a message", h.Target)
	}
	if s.Pinned == nil {
		s.Pinned = map[string]bool{}
	}
	s.Pinned[s.owner(h.Target)] = true
	return nil
}

// owner is the record that owns id's message in the transcript: a
// result (a tool or child result, a resolve decision) is shown in its
// model step's tool message, so its owner is the model step's record;
// any other record owns its own message.
func (s *State) owner(id string) string {
	n, ok := s.nodes[id]
	if !ok {
		return id
	}
	ts := s.Steps[n.step]
	if ts == nil || !slices.ContainsFunc(ts.Results, func(r Result) bool { return r.Seq == n.seq }) {
		return id
	}
	return s.Turns[ts.at[0]].Models[ts.at[1]].record
}

// effects reports a turn that wrote an intent for a call that is not
// Safe: it may have changed the world, so a rollback must not hide it.
func (s *State) effects(t *Turn) bool {
	for _, m := range t.Models {
		for _, id := range m.Tools {
			for _, in := range s.Steps[id].Intents {
				if in.Head.Class != journal.ClassSafe {
					return true
				}
			}
		}
	}
	return false
}

// rollback sets the branch back on a BusyRollback's cancel: a leaf to
// the canceled turn start's parent, unless the turn wrote an effect
// (effects); then the rollback runs as an interrupt.
func rollback(s *State, t *Turn, a *Action) {
	if !s.effects(t) {
		a.Leaf = &journal.LeafHead{Target: s.parentOf(t.Start)}
	}
}

// abandon settles a turn canceled before it started (a drop, a
// cancel that came first): its cancel also writes an abandoned leaf back
// to before its start, so its input never reaches the model, as a send
// dropped before it ran never did.
func abandon(s *State, t *Turn, acts []Action) []Action {
	if n := len(acts); n > 0 && acts[n-1].Kind == ActCancel && len(t.Models) == 0 {
		acts[n-1].Leaf = &journal.LeafHead{Target: s.parentOf(t.Start), Abandoned: true}
	}
	return acts
}

// branchRow is a branch row's head: the leaf a summary was made for.
type branchRow struct {
	Leaf string `json:"leaf,omitempty"`
}

// sessionRow reports a row kind planSessionRow judges.
func sessionRow(kind string) bool {
	switch kind {
	case RowBranch, RowLabel, RowInfo, RowCustom, RowCustomMessage, RowPin, RowCompaction:
		return true
	}
	return false
}

// planSessionRow judges a session-record row: one that applies becomes
// its records (ActSession); anything else is evidence. A branch or a
// custom message applies only between turns: with a turn open, a queued
// input, or a message ahead of it in the inbox (behind is ok: it raced
// Inbox's check), it is evidence, as a raced reject is. A summarized
// branch applies only on the leaf its summary was made for, and a
// branch whose leaf record (branchLeafID) the session holds already
// (a retry after an export and import, which carries no inbox) is
// evidence, as is any other row whose record it holds (rowApplied).
func planSessionRow(s *State, t *Turn, r journal.InboxRow, behind bool) Action {
	if s.rowApplied(r) {
		return Action{Kind: ActEvidence, Row: r}
	}
	ok := false
	switch r.Kind {
	case RowBranch:
		var h branchRow
		_, applied := s.nodes[branchLeafID(r.DedupeKey)] // its leaf is held: an import carried it, not the inbox
		ok = !applied && t == nil && !behind && len(s.Queued) == 0 && s.branchable(r.Target) && decodeHead(r.Head, &h) == nil &&
			(bytes.Equal(r.Payload, []byte(`null`)) || h.Leaf == s.Leaf && summaryText(r.Payload) != "")
	case RowLabel:
		var name string
		ok = r.Target != "" && s.held(r.Target) && json.Unmarshal(r.Payload, &name) == nil && name != ""
	case RowInfo:
		var p infoPayload
		ok = json.Unmarshal(r.Payload, &p) == nil && checkInfo(p, false) == nil
	case RowCustom:
		var h journal.CustomHead
		ok = decodeHead(r.Head, &h) == nil && checkKind(h.Kind) == nil && json.Valid(r.Payload)
	case RowCustomMessage:
		var h journal.CustomHead
		_, err := decodeWire(r.Payload)
		ok = t == nil && !behind && len(s.Queued) == 0 && decodeHead(r.Head, &h) == nil && checkKind(h.Kind) == nil && err == nil
	case RowPin:
		n, held := s.nodes[r.Target]
		ok = held && n.msg
	case RowCompaction:
		ok = t == nil && !behind && len(s.Queued) == 0 && s.compactRowOK(r)
	}
	if !ok {
		return Action{Kind: ActEvidence, Row: r}
	}
	return Action{Kind: ActSession, Row: r}
}

// summaryText is a branch row's summary; "" when the payload is not a
// JSON string.
func summaryText(p []byte) string {
	var text string
	if json.Unmarshal(p, &text) != nil {
		return ""
	}
	return text
}

// leafRecord builds a leaf record (critical, random id, no step).
func (x *wake) leafRecord(h journal.LeafHead) (journal.Record, error) {
	return x.randomRecord(journal.KindLeaf, "", "", 0, true, h, []byte(`{}`))
}

// consumeSession consumes a session-record row (Plan judged it) into its
// records, the sender as their Actor: a branch into a leaf, and with a
// summary a branch_summary after it, in one append; the others into one
// record each. An info stores what was sent: with no title, the fold
// keeps the one before.
func (x *wake) consumeSession(row journal.InboxRow) error {
	if x.w.hit(Boundary{Kind: BInboxRead}) {
		return ErrKilled
	}
	if row.Kind == RowCompaction {
		return x.consumeCompaction(row)
	}
	in := inputID(row)
	var recs []journal.Record
	add := func(kind string, critical bool, head any, payload []byte) error {
		r, err := x.record(rowRecordID(row.DedupeKey), kind, "", "", 0, critical, head, payload)
		if err != nil {
			return err
		}
		r.Actor = actorOf(row.From, "")
		recs = append(recs, r)
		return nil
	}
	var err error
	switch row.Kind {
	case RowBranch:
		from := x.st.branchFrom(row.Target)
		var r journal.Record
		if r, err = x.record(branchLeafID(row.DedupeKey), journal.KindLeaf, "", "", 0, true, journal.LeafHead{Target: row.Target, InputID: in}, []byte(`{}`)); err == nil {
			r.Actor = actorOf(row.From, "")
			recs = append(recs, r)
		}
		if err == nil && !bytes.Equal(row.Payload, []byte(`null`)) {
			err = add(journal.KindBranchSummary, true, journal.BranchSummaryHead{From: from}, row.Payload)
		}
	case RowLabel:
		err = add(journal.KindLabel, false, journal.LabelHead{Target: row.Target, InputID: in}, row.Payload)
	case RowInfo:
		err = add(journal.KindInfo, false, journal.InputHead{InputID: in}, row.Payload)
	case RowCustom, RowCustomMessage:
		var h journal.CustomHead
		if err = decodeHead(row.Head, &h); err == nil {
			h.InputID = in
			kind := journal.KindCustom
			if row.Kind == RowCustomMessage {
				kind = journal.KindCustomMessage
			}
			err = add(kind, row.Kind == RowCustomMessage, h, row.Payload)
		}
	case RowPin:
		err = add(journal.KindPin, true, journal.PinHead{Target: row.Target, InputID: in}, []byte(`{}`))
	}
	if err != nil {
		return err
	}
	return x.append(journal.Batch{Records: recs, Consume: []uint64{row.Seq}}, "")
}

// Summarizer turns the messages of the branch being left into its
// summary text: the host's model call (SummarizeLeft).
type Summarizer func(ctx context.Context, left []core.Message) (string, error)

// BranchOption configures one Branch call.
type BranchOption func(*branchConfig)

type branchConfig struct{ sum Summarizer }

// SummarizeLeft is the BranchOption that summarizes the branch being
// left, back to where it grew from the new branch point, with sum; the
// summary is written with the leaf and shown in the left branch's place.
func SummarizeLeft(sum Summarizer) BranchOption {
	return func(c *branchConfig) { c.sum = sum }
}

// held runs fn, when it is not nil, on the session's fold once it holds
// target ("" is the root, always held), to copy out what the caller
// needs (View's rules); a target the session does not hold is
// ErrNoRecord. With between, a session that is not idle (Inbox.idle) is
// ErrBusy first.
func (in *Inbox) held(ctx context.Context, k journal.SessionKey, target string, between bool, fn func(*State)) error {
	var ok bool
	var busy error
	if err := in.view(ctx, k, func(v *View) error {
		if between {
			_, busy = busyIn(v.State, "")
		}
		if ok = v.State.held(target); ok && fn != nil {
			fn(v.State)
		}
		return nil
	}); err != nil {
		return err
	}
	if between {
		if busy != nil {
			return busy
		}
		pending, err := in.pending(ctx, k)
		if err != nil {
			return err
		}
		if err := busyRows(pending, ""); err != nil {
			return err
		}
	}
	if !ok {
		return fmt.Errorf("%w: record %q", ErrNoRecord, target)
	}
	return nil
}

// Branch offers a navigation to target, any record the session holds on
// any branch, or "" for the root (the next record starts a new line):
// the writer appends a leaf record, nothing is rewritten, and the
// transcript is built along the path to it from then on. It is a
// between-turns call: while a turn is open, a queued input waits or a
// message row waits to start one, it returns ErrBusy and offers nothing
// (a row that races that check is evidence). Branch away from a parked
// turn by cancelling it first. A target the session does not hold is
// ErrNoRecord. With SummarizeLeft, the summarizer is called here on the
// messages of the branch being left as the model was shown them, its
// compaction applied (none is ErrInboxInput; its error is returned), and the row carries the summary and the leaf it was made
// for: should the leaf move before the writer takes the row, the row is
// evidence. Before the summarizer runs, a row the key offered already is
// looked up (unconsumed in the inbox, else the leaf record it became):
// for target, that row is returned and the summarizer is not called (a
// retry: the first summary stands); for another target, ErrConflict. A leaf record is not a target (ErrNoRecord): branch to the
// record it moved to. Each call reads the session (Inbox.Store).
func (in Inbox) Branch(ctx context.Context, k journal.SessionKey, from Sender, key, target string, opts ...BranchOption) (journal.InboxRow, error) {
	d, err := digest(RowBranch, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	var cfg branchConfig
	for _, o := range opts {
		if o != nil {
			o(&cfg)
		}
	}
	if cfg.sum != nil {
		// A retry is recognised before the summarizer runs: its summary
		// (a model call) would differ from the first one's.
		row, found, err := in.branchOffered(ctx, k, RowBranch+":"+d)
		switch {
		case err != nil:
			return journal.InboxRow{}, err
		case found && row.Target != target:
			return journal.InboxRow{}, journal.Errorf(journal.ErrConflict, "dedupe key %q offered with another target", RowBranch+":"+d)
		case found:
			return row, nil
		}
	}
	var branchable bool
	var left []core.Message
	var leaf string
	if err := in.held(ctx, k, target, true, func(s *State) {
		if branchable = s.branchable(target); branchable && cfg.sum != nil {
			left, leaf = CloneMessages(s.left(s.node(s.branchFrom(target)).seq)), s.Leaf
		}
	}); err != nil {
		return journal.InboxRow{}, err
	}
	if !branchable {
		return journal.InboxRow{}, fmt.Errorf("%w: record %q: a leaf record, a move and not a place to branch to", ErrNoRecord, target)
	}
	payload, head := []byte(`null`), branchRow{}
	if cfg.sum != nil {
		if len(left) == 0 {
			return journal.InboxRow{}, fmt.Errorf("%w: no branch to summarize: the leaf is on %q's path", ErrInboxInput, target)
		}
		text, err := cfg.sum(ctx, left)
		if err != nil {
			return journal.InboxRow{}, fmt.Errorf("summarize the left branch: %w", err)
		}
		if text == "" {
			return journal.InboxRow{}, fmt.Errorf("%w: the summarizer returned no text", ErrInboxInput)
		}
		if payload, err = journal.Marshal(text); err != nil {
			return journal.InboxRow{}, err
		}
		head.Leaf = leaf
	}
	return in.offer(ctx, k, from, RowBranch, d, target, 0, head, payload)
}

// left is what the model is shown at the leaf (modelContext) of the
// branch that grew past seq after: the messages of its records past
// after, and the governing compaction's summary when the compaction and
// its first kept record both sit past after — a summary whose kept
// records reach back before the branch point stands for shared history
// too, and is left out. The news of a late answer is part of the branch
// when the answer came past after, whichever branch its call is on.
func (s *State) left(after uint64) []core.Message {
	raw := s.items(s.Leaf)
	b := s.boundary(s.Leaf, raw)
	summary := b.gov != nil && b.gov.seq > after && raw[b.start].seq > after
	var out []core.Message
	for _, it := range s.modelContext(s.Leaf) {
		if it.isSummary() && !summary || !it.isSummary() && it.seq <= after {
			continue
		}
		out = append(out, it.msg)
	}
	return out
}

// Label offers name for the record target: the last label of a record
// is its name. Never in the model's context. An empty name is
// ErrInboxInput; a target the session does not hold, ErrNoRecord (the
// session is read and folded for it).
func (in Inbox) Label(ctx context.Context, k journal.SessionKey, from Sender, key, target, name string) (journal.InboxRow, error) {
	d, err := digest(RowLabel, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if name == "" || target == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: label with no name or no target", ErrInboxInput)
	}
	if err := in.held(ctx, k, target, false, nil); err != nil {
		return journal.InboxRow{}, err
	}
	p, err := journal.Marshal(name)
	if err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowLabel, d, target, 0, struct{}{}, p)
}

// SetInfo offers the session's title and metadata: the current title is
// the last info's, an empty title keeping the one before; meta overwrites
// the keys it names, removes those it names with "" (the fold, State.info),
// and leaves the rest. A call that names neither a
// title nor a key offers nothing and returns the zero row. The title and
// metadata are checked as NewInfo checks them.
func (in Inbox) SetInfo(ctx context.Context, k journal.SessionKey, from Sender, key, title string, meta map[string]string) (journal.InboxRow, error) {
	d, err := digest(RowInfo, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	info, err := NewInfo(title, meta, "")
	if err != nil || len(info.payloads) == 0 {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowInfo, d, "", 0, struct{}{}, info.payloads[0])
}

// Info is a title, metadata and public id, checked: the payloads of the
// info records that hold them, marshalled. NewInfo makes one; Created
// writes a new session's, Fork a fork's.
type Info struct{ payloads [][]byte }

// Empty reports an Info that holds nothing: no record would be written.
func (i Info) Empty() bool { return len(i.payloads) == 0 }

// NewInfo checks a title, metadata and public id and returns them as the
// payloads of info records: the title and metadata one record, the
// public id (PublicIDKey) another, so a reader that does not know the
// key skips that record alone. An empty title, no metadata and no public
// id is the empty Info. A metadata key under ReservedMetaPrefix is
// ErrReservedKey (which is also ErrInboxInput); an empty key, a key over
// MaxMetaKeyBytes or a value over MaxMetaValueBytes, a string that is
// not valid UTF-8, or a record payload over journal.CapInlineBytes, is
// ErrInboxInput, as a record holding it would be refused. It reads
// nothing, so a call is refused for the same input whether or not its
// session exists.
func NewInfo(title string, meta map[string]string, publicID string) (Info, error) {
	var infos []infoPayload
	if title != "" || len(meta) > 0 {
		p := infoPayload{Title: title, Meta: meta}
		if err := checkInfo(p, false); err != nil {
			return Info{}, err
		}
		infos = append(infos, p)
	}
	if publicID != "" {
		infos = append(infos, infoPayload{Meta: map[string]string{PublicIDKey: publicID}})
	}
	var out Info
	for _, p := range infos {
		if !utf8.ValidString(p.Title) {
			return Info{}, fmt.Errorf("%w: the title is not valid UTF-8", ErrInboxInput)
		}
		for _, k := range slices.Sorted(maps.Keys(p.Meta)) {
			switch v := p.Meta[k]; {
			case k == "":
				return Info{}, fmt.Errorf("%w: a metadata key is empty", ErrInboxInput)
			case !utf8.ValidString(k) || !utf8.ValidString(v):
				return Info{}, fmt.Errorf("%w: metadata key %q: the key or its value is not valid UTF-8", ErrInboxInput, k)
			case len(k) > MaxMetaKeyBytes:
				return Info{}, fmt.Errorf("%w: metadata key %q: %d bytes, over %d", ErrInboxInput, k, len(k), MaxMetaKeyBytes)
			case len(v) > MaxMetaValueBytes:
				return Info{}, fmt.Errorf("%w: metadata key %q: its value is %d bytes, over %d", ErrInboxInput, k, len(v), MaxMetaValueBytes)
			}
		}
		b, err := journal.Marshal(p)
		if err != nil {
			return Info{}, err
		}
		if err := journal.CapInlineBytes.Check(int64(len(b))); err != nil {
			return Info{}, fmt.Errorf("%w: the title and metadata take %d bytes as one record: %w", ErrInboxInput, len(b), err)
		}
		out.payloads = append(out.payloads, b)
	}
	return out, nil
}

// infoRecords is info's records, one append written by from at at (at
// millisecond precision) in epoch, committed under salt. A sender
// CheckSender refuses is its error.
func infoRecords(info Info, salt []byte, from Sender, epoch uint64, at time.Time) ([]journal.Record, error) {
	if len(info.payloads) > 0 && from.refused != nil {
		return nil, from.refused
	}
	head, err := journal.CanonicalHead(journal.InputHead{})
	if err != nil {
		return nil, err
	}
	recs := make([]journal.Record, len(info.payloads))
	for i, b := range info.payloads {
		id, err := journal.NewRecordID(rand.Reader)
		if err != nil {
			return nil, err
		}
		cm, err := journal.Commit(salt, b)
		if err != nil {
			return nil, err
		}
		recs[i] = journal.Record{ID: id, Epoch: epoch, At: at.Truncate(time.Millisecond), Actor: actorOf(from.id, ""), Kind: journal.KindInfo,
			V: recordV, Commit: cm, Head: head, End: i == len(info.payloads)-1,
			Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(b)), Inline: b}}
	}
	return recs, nil
}

// Created is the export form of a new session, for Store.Import: the
// header h and info's records (NewInfo), one append written by from at
// at (the creating process's clock, at millisecond precision) under
// salt, the session's own.
func Created(h journal.Header, salt []byte, from Sender, at time.Time, info Info) (journal.Exported, error) {
	recs, err := infoRecords(info, salt, from, 1, at)
	if err != nil {
		return journal.Exported{}, err
	}
	return journal.Copy(h, headerReader(h), recs)
}

// Custom offers the host's data under kind: it survives every
// compaction and never enters the model's context. data is stored
// verbatim; nil stores none. An empty kind or data that is not JSON is
// ErrInboxInput; a kind under ReservedKindPrefix, ErrReservedKey.
func (in Inbox) Custom(ctx context.Context, k journal.SessionKey, from Sender, key, kind string, data json.RawMessage) (journal.InboxRow, error) {
	d, err := digest(RowCustom, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if err := checkKind(kind); err != nil {
		return journal.InboxRow{}, err
	}
	if len(data) > 0 && !json.Valid(data) {
		return journal.InboxRow{}, fmt.Errorf("%w: custom data for kind %q is not JSON", ErrInboxInput, kind)
	}
	return in.offer(ctx, k, from, RowCustom, d, "", 0, journal.CustomHead{Kind: kind}, orNull(data))
}

// CustomMessage offers msg under kind, always in the model's context
// from its place on the path: a note the model must see, not the user's.
// It is a between-turns call, like Branch: while a turn is open (a
// parked one included: the message would land between a call and its
// result), a queued input waits or a message row waits, it returns
// ErrBusy and offers nothing. An empty kind or a message with no role is
// ErrInboxInput; a kind under ReservedKindPrefix, ErrReservedKey.
func (in Inbox) CustomMessage(ctx context.Context, k journal.SessionKey, from Sender, key, kind string, msg core.Message) (journal.InboxRow, error) {
	d, err := digest(RowCustomMessage, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if err := checkKind(kind); err != nil {
		return journal.InboxRow{}, err
	}
	if msg.Role == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: custom message with no role", ErrInboxInput)
	}
	p, err := journal.Marshal(msg)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if err := in.held(ctx, k, "", true, nil); err != nil {
		return journal.InboxRow{}, err
	}
	return in.offer(ctx, k, from, RowCustomMessage, d, "", 0, journal.CustomHead{Kind: kind}, p)
}

// Pin offers a pin of target, a record that carries a message: the next
// compaction keeps it, on every branch. A target the session does not
// hold is ErrNoRecord; one with no message, ErrNotPinnable (the session
// is read and folded for it).
func (in Inbox) Pin(ctx context.Context, k journal.SessionKey, from Sender, key, target string) (journal.InboxRow, error) {
	d, err := digest(RowPin, from, key)
	if err != nil {
		return journal.InboxRow{}, err
	}
	if target == "" {
		return journal.InboxRow{}, fmt.Errorf("%w: pin names no record", ErrInboxInput)
	}
	var pinnable bool
	if err := in.held(ctx, k, target, false, func(s *State) { pinnable = s.node(target).msg }); err != nil {
		return journal.InboxRow{}, err
	}
	if !pinnable {
		return journal.InboxRow{}, fmt.Errorf("%w: record %q", ErrNotPinnable, target)
	}
	return in.offer(ctx, k, from, RowPin, d, target, 0, struct{}{}, nil)
}

// branchOffered finds the branch row under dedupeKey: unconsumed in the
// inbox, or consumed into the leaf record branchLeafID names (its
// target read from the fold). The inbox is read before the records, so
// a row consumed between the two reads is found in the records. A row
// the worker kept as evidence (its leaf moved first) is found by
// neither: the caller offers anew.
func (in *Inbox) branchOffered(ctx context.Context, k journal.SessionKey, dedupeKey string) (journal.InboxRow, bool, error) {
	rows, err := in.Store.Inbox(ctx, k, 0)
	if err != nil {
		return journal.InboxRow{}, false, err
	}
	for _, r := range rows {
		if r.DedupeKey == dedupeKey {
			return r, true, nil
		}
	}
	var n *node
	var ok bool
	if err := in.view(ctx, k, func(v *View) error {
		n, ok = v.State.nodes[branchLeafID(dedupeKey)]
		return nil
	}); err != nil {
		return journal.InboxRow{}, false, err
	}
	if !ok || !n.leaf {
		return journal.InboxRow{}, false, nil
	}
	return journal.InboxRow{InboxMsg: journal.InboxMsg{Kind: RowBranch, DedupeKey: dedupeKey, Target: n.target}, ConsumedBy: n.seq}, true, nil
}
