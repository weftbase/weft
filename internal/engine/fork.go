package engine

import (
	"bytes"
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base32"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"

	"github.com/weftbase/weft/journal"
)

// ErrBadFork is a fork Fork refuses: a fork point outside the origin's
// records or inside an append, a key_ref that is empty or the origin's,
// no salt, an origin header with no valid agent name, or a copied
// payload held in a blob.
// Match with errors.Is.
var ErrBadFork = errors.New("bad fork")

// ForkSpec names the session a fork creates and its key material.
type ForkSpec struct {
	// ID is the fork's session id, in the origin's namespace.
	ID string
	// KeyRef is the fork's own key_ref (J4). It must not be the
	// origin's: erasing either session destroys only its own salt, and
	// a fork stays readable when its origin is erased (J12). The host's
	// keyring (Worker.Keyring) maps it to Salt.
	KeyRef string
	// Salt is the salt KeyRef names. Every record of the fork is
	// committed under it, copies included.
	Salt []byte
	// Keyring holds the origin's key material, as Worker.Keyring does:
	// the salt of its key_ref, or, for a child session, of its
	// parent's, from which the child's derives (saltIn). Each copied
	// payload is checked against its stored commitment under it before
	// it is committed again under Salt, so a payload changed in the
	// store is refused, never given a fresh commitment. The head of a
	// waiting approval is not checked against the origin: a signer signs
	// the call as the fork shows it.
	Keyring map[string][]byte
	// Clock gives the fork's creation time, recorded in its header
	// (ExtCreatedAt) and on its info records: the fork's own, not its
	// origin's. Nil: the system's.
	Clock Clock
	// Info is the fork's own title and metadata (NewInfo, no public id),
	// written by From as info records in the fork's own append: over
	// what the copies hold, as a SetInfo would be. Empty: none.
	Info Info
	// From writes Info's records (their actor).
	From Sender
	// CreatedBy is who makes the fork, its header's ExtCreatedBy; "":
	// none.
	CreatedBy string
}

// ForkSessionID mints the id of the fork of the session whose header is
// origin, made under the caller's key: "s_" and 26 lower-case base32
// characters (the shape of a minted session id) of an HMAC under the
// origin's salt in ring (saltIn), so a retry under the key, from any
// process with the origin's key material, names the same fork, and no
// caller without the salt can create that session first.
func ForkSessionID(ring map[string][]byte, origin journal.Header, key string) (string, error) {
	salt := saltIn(ring, origin)
	if len(salt) == 0 {
		return "", fmt.Errorf("fork session id: %w", journal.ErrNoSalt)
	}
	m := hmac.New(sha256.New, salt)
	for _, f := range []string{"fork", origin.ID, key} {
		m.Write([]byte(f))
		m.Write([]byte{0})
	}
	return "s_" + strings.ToLower(base32.StdEncoding.WithPadding(base32.NoPadding).EncodeToString(m.Sum(nil)[:16])), nil
}

// SameFork checks that h, the header of a session in s found under the
// id a keyed fork minted (ForkSessionID), is that fork: a fork of origin
// at record id whose own append (the records Fork wrote after its
// copies, at the fork point's epoch) holds info's records and no other
// info. Anything else is journal.ErrConflict (the key reused at another
// fork point, or with another title or metadata). An info record of the
// fork's own append whose payload is erased is taken as info's: an
// erased fork cannot be compared, and is the fork the key made.
func SameFork(ctx context.Context, s journal.Store, h journal.Header, origin, id string, info Info) error {
	f := h.ForkOf
	if f == nil || f.Session != origin || f.ID != id || f.Seq == 0 {
		return journal.Errorf(journal.ErrConflict, "the key's fork %q is not a fork of %q at %q", h.ID, origin, id)
	}
	recs, err := readForkOwn(ctx, s, journal.SessionKey{Namespace: h.Namespace, ID: h.ID}, f.Seq)
	if err != nil {
		return fmt.Errorf("fork %q: %w", h.ID, err)
	}
	var own [][]byte
	erased := false
	for _, r := range recs {
		if r.Kind != journal.KindInfo {
			continue
		}
		if r.Payload.State == journal.PayloadErased {
			erased = true
		}
		own = append(own, r.Payload.Inline)
	}
	if erased && len(own) == len(info.payloads) {
		return nil
	}
	if !slices.EqualFunc(own, info.payloads, bytes.Equal) {
		return journal.Errorf(journal.ErrConflict, "the key's fork %q of %q at %q was made with another title or metadata", h.ID, origin, id)
	}
	return nil
}

// forkOwnPage is how many records readForkOwn reads at a time.
const forkOwnPage = 64

// readForkOwn is the own append of fork k whose fork point is seq: the
// records after the point at the point's epoch, to the first that
// carries the append-boundary flag. A wake's append is at a later epoch
// (forkFresh), so it is never part of it; a fork whose Fork wrote
// nothing has none. It reads from the point in pages and stops at the
// append's end, so its cost is the append's, not the fork's.
func readForkOwn(ctx context.Context, s journal.Store, k journal.SessionKey, seq uint64) ([]journal.StoredRecord, error) {
	var own []journal.StoredRecord
	var epoch uint64
	after := seq - 1
	for {
		page, err := s.Read(ctx, k, after, forkOwnPage)
		if err != nil {
			return nil, err
		}
		for _, r := range page {
			switch {
			case r.Seq == seq:
				epoch = r.Epoch
			case r.Epoch != epoch:
				return nil, nil
			case r.End:
				return append(own, r), nil
			default:
				own = append(own, r)
			}
		}
		if len(page) < forkOwnPage {
			return nil, nil // the head, inside no append of the fork's own
		}
		after = page[len(page)-1].Seq
	}
}

// forkDetail is the detail of the `unknown` result a fork pins on a call
// that is the origin's to finish.
const forkDetail = "the session was forked before it finished; it is not run in the fork"

// Fork copies session origin of s up to the record at seq into a new
// session (J12) and returns its stored header. The fork is
// its own session: its header names the origin's namespace, spec's id
// and key_ref, the origin's flags (they only tighten: a fork of a
// session that requires signed decisions requires them too), no lineage,
// fork_of {origin id, seq, the record's id, the ChainHash of its
// stored envelope}, and HeaderExt of the origin's agent (HeaderAgent)
// and of spec's salt and key_ref: a fork runs what its origin ran. A fork
// of a session of a test run is one too (ExtEval).
//
// A fork point is the last record of an append: a fork
// inside one would copy part of what one write decided, such as the
// first of a model step's intents and not the others, and the model
// would never learn that the others may have run. The store marks the
// last record of every append with the append-boundary flag
// (journal.Record.End), so a seq whose record does not carry it is
// refused; so is a copy whose fold holds a model step with records for
// some of its calls and not others.
//
// Every record 1..seq is copied as a new record of the fork's journal
// (journal.Copy): each keeps its seq, id, step, phase, rev, attempt,
// actor, flags, at, epoch, head and payload, so the transcript up to seq
// is the origin's, every head duration counts from the same At,
// and every label, leaf or pin names a record the fork holds; its prev
// chains from the fork's header, and its commit is taken again under
// spec.Salt. A copied tool or child intent keeps its stored key and
// child session id (J1) and is marked with its origin {session, seq, id,
// hash} unless it holds one already (a fork of a fork keeps the first).
// A fork shares no budget with its origin (J15): each
// use-limited grant (max_uses above 0) the copy leaves unrevoked gets a
// grant_revoked the fork writes, with no actor, and so does each grant
// the origin revoked after the fork point (Fork reads the origin to its
// head); other unlimited grants stay live. The same way each
// call the copy holds as "not done" gets the notes the origin wrote after
// the fork point that the tool reported success (NoteResolvedConflict), so
// the fork does not make that call again unwarned. One the origin writes
// after the fork cannot reach it (docs/limits.md L4).
//
// After the copy, the fork's own title and metadata (spec.Info) are info
// records written by spec.From at the fork's creation time, so a fork
// exists with its title and metadata or not at all; the fold applies
// them over the copied ones, as a SetInfo would. Then every call open at
// the fork point that is the origin's
// to finish is pinned with a critical `unknown` result in the fork and
// never run there: a started call (an intent with no
// result), a child step (its child session is the origin's: the fork
// neither creates nor adopts it, and Erase of the fork leaves it), and a
// call approved with no intent yet (journal.PhaseApproved). Each takes
// the first result's record id, the epoch and at of the fork point, as
// the fork-written revocations do. A call parked on an open wait is
// copied parked: the fork decides it itself, and the decisions copied
// with it are evidence that count toward none of the fork's quorums
// (J14, FoldSession). A wait is copied open even when its deadline has
// passed: Fork reads no clock (J6). The copy keeps the origin's At, so the
// fork's first wake expires such a wait on the store's time (Lease.Now),
// through the normal expiry path.
// The records Fork writes after its copies (info, pins, revocations, conflicts) are
// one append of the fork:
// the last carries the append-boundary flag and the others do not, and
// the copies keep the origin's flags, so the fork point and the fork's
// head are both fork points. Copies, pinned results and revocations are one
// Store.Import, so the fork exists whole or not at all; it is released,
// with no wake and an empty inbox, holding the reserve its open turn and
// queued inputs need (journal.Exported.Reserve, reserveOf): a fork whose
// records and reserve pass the segment cap is refused with the
// segment_records cap error, from Import.
//
// The fork holds its own copy under its own salt, so erasing the origin
// does not reach it (J12): a host that must erase a session's data finds
// its forks through their headers' fork_of and erases each. A payload
// held in a blob is not copied: Fork refuses it.
//
// Fork refuses an erased origin with journal.ErrErased; a seq of 0, past
// the head or inside an append, a key_ref that is empty or the origin's,
// no salt, an origin header that records no agent (also ErrDamaged:
// every header weft writes records one) or a name outside
// journal.ValidAgentName's grammar (also journal.ErrBadID), no salt for
// the origin in Keyring, or a payload held in a blob with ErrBadFork; a copied payload that does not match its stored
// commitment under the origin's salt (wrong key material, or the payload
// changed) or is present with no commitment, or a copy whose fold breaks the
// journal's rules (a fork point inside an edit and its new wait), with
// ErrDamaged; and a taken id with journal.ErrExists, from
// Import. The origin is only read.
func Fork(ctx context.Context, s journal.Store, origin journal.SessionKey, seq uint64, spec ForkSpec) (journal.Header, error) {
	st, err := s.Stat(ctx, origin)
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork of %q: %w", origin.ID, err)
	}
	if st.Status == journal.StatusErased {
		return journal.Header{}, fmt.Errorf("fork of %q: %w", origin.ID, journal.ErrErased)
	}
	if seq == 0 || seq > st.HeadSeq {
		return journal.Header{}, fmt.Errorf("%w: fork point %d outside %q's records 1..%d", ErrBadFork, seq, origin.ID, st.HeadSeq)
	}
	oh, err := journal.ReadHeader(ctx, s, origin)
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork of %q: %w", origin.ID, err)
	}
	switch {
	case spec.KeyRef == "" || spec.KeyRef == oh.KeyRef:
		return journal.Header{}, fmt.Errorf("%w: fork %q needs a key_ref of its own, not %q", ErrBadFork, spec.ID, spec.KeyRef)
	case len(spec.Salt) == 0:
		return journal.Header{}, fmt.Errorf("%w: fork %q has no salt", ErrBadFork, spec.ID)
	}
	agent := HeaderAgent(oh)
	if agent == "" {
		return journal.Header{}, fmt.Errorf("%w: %w: origin %q records no agent (ext %s)", ErrBadFork, ErrDamaged, origin.ID, ExtAgent)
	}
	now := clockOr(spec.Clock).Now()
	ext, err := HeaderExt(agent, spec.Salt, spec.KeyRef, now, spec.CreatedBy)
	if err != nil {
		return journal.Header{}, fmt.Errorf("%w: fork %q: %w", ErrBadFork, spec.ID, err)
	}
	inheritEval(ext, oh)
	originSalt := saltIn(spec.Keyring, oh)
	if len(originSalt) == 0 {
		return journal.Header{}, fmt.Errorf("%w: no salt for %q's key_ref %q to check its commitments", ErrBadFork, origin.ID, oh.KeyRef)
	}
	all, err := s.Read(ctx, origin, 0, 0) // to the head: later revocations reach the fork
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork of %q: %w", origin.ID, err)
	}
	after, err := s.Stat(ctx, origin)
	switch {
	case err != nil:
	case after.Incarnation != st.Incarnation:
		err = journal.Errorf(journal.ErrNotFound, "deleted while it was forked")
	default:
		err = headBehind(origin, after, all)
	}
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork of %q: %w", origin.ID, err)
	}
	if uint64(len(all)) < seq {
		return journal.Header{}, fmt.Errorf("%w: fork point %d outside %q's %d records", ErrBadFork, seq, origin.ID, len(all))
	}
	recs, later := all[:seq], all[seq:]
	if !recs[seq-1].End {
		return journal.Header{}, fmt.Errorf("%w: fork point %d of %q is inside an append: it carries no append boundary", ErrBadFork, seq, origin.ID)
	}
	rs, err := forkCopies(origin.ID, recs, originSalt, spec.Salt)
	if err != nil {
		return journal.Header{}, err
	}
	point := recs[seq-1]
	cs, err := foldCopies(spec.ID, seq, rs)
	if err != nil {
		return journal.Header{}, err
	}
	pins, err := forkPins(spec.ID, cs, point.Record, spec.Salt)
	if err != nil {
		return journal.Header{}, err
	}
	revs, err := forkRevocations(spec.ID, cs, later, point.Record, spec.Salt)
	if err != nil {
		return journal.Header{}, err
	}
	notes, err := forkConflicts(origin.ID, cs, later, point.Record, originSalt, spec.Salt)
	if err != nil {
		return journal.Header{}, err
	}
	infos, err := infoRecords(spec.Info, spec.Salt, spec.From, point.Epoch, now)
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork %q: %w", spec.ID, err)
	}
	own := slices.Concat(infos, pins, revs, notes) // one append of the fork
	for i := range own {
		own[i].End = i == len(own)-1
	}
	h := journal.Header{Format: journal.Format, ID: spec.ID, Namespace: origin.Namespace, KeyRef: spec.KeyRef, IDScheme: journal.IDSchemeI1,
		Flags: maps.Clone(oh.Flags), ForkOf: &journal.ForkRef{Session: origin.ID, Seq: seq, ID: point.ID, Hash: journal.ChainHash(point.Envelope)}, Ext: ext}
	copied := slices.Concat(rs, own)
	x, err := journal.Copy(h, max(st.MinReader, headerReader(h)), copied)
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork %q: %w", spec.ID, err)
	}
	if err := cs.ApplyTail(sequenced(copied)[len(rs):]); err != nil { // as the fork's wake folds it
		return journal.Header{}, err
	}
	x.Reserve, x.OpenTurn = reserveOf(&cs), openTurnOf(&cs)
	fh, err := s.Import(ctx, x)
	if err != nil {
		return journal.Header{}, fmt.Errorf("fork %q: %w", spec.ID, err)
	}
	return fh, nil
}

// forkCopies is the fork's copy of recs, origin's records up to the fork
// point (Fork), one for one: tool and child intents marked with their
// origin, each commitment checked under originSalt (ErrDamaged on a
// mismatch, and for a present payload with no commitment) and taken
// again under salt, a wait's over its arguments and its decisions' too
// (recommit).
// A payload erased, or the erasure record, is ErrErased: an erasure ran
// after Fork's Stat.
func forkCopies(origin string, recs []journal.StoredRecord, originSalt, salt []byte) ([]journal.Record, error) {
	out := make([]journal.Record, 0, len(recs))
	asked := map[string]string{} // the commitments of the waits' arguments: the origin's to the fork's
	for _, sr := range recs {
		r := sr.Record
		switch {
		case r.Kind == journal.KindErasure || r.Payload.State == journal.PayloadErased:
			return nil, fmt.Errorf("fork of %q at seq %d: %w", origin, r.Seq, journal.ErrErased)
		case r.Payload.Blob != "":
			return nil, fmt.Errorf("%w: %q seq %d holds its payload in a blob", ErrBadFork, origin, r.Seq)
		case r.Phase == journal.PhaseIntent && (r.Kind == journal.KindTool || r.Kind == journal.KindChild):
			head, err := markOrigin(r.Head, journal.Origin{Session: origin, Seq: sr.Seq, ID: r.ID, Hash: journal.ChainHash(sr.Envelope)})
			if err != nil {
				return nil, fmt.Errorf("%w: %q seq %d: %w", ErrDamaged, origin, r.Seq, err)
			}
			r.Head = head
		}
		if r.Commit == "" && (r.Payload.State == journal.PayloadPresent || len(r.Payload.Inline) > 0) {
			return nil, fmt.Errorf("%w: %q seq %d: its payload has no commitment", ErrDamaged, origin, r.Seq)
		}
		if r.Commit != "" {
			was, err := journal.Commit(originSalt, r.Payload.Inline)
			if err != nil {
				return nil, fmt.Errorf("fork of %q: %w", origin, err)
			}
			if was != r.Commit {
				return nil, fmt.Errorf("%w: %q seq %d: its payload does not match its commitment: wrong key material, or the payload changed", ErrDamaged, origin, r.Seq)
			}
			cm, err := journal.Commit(salt, r.Payload.Inline)
			if err != nil {
				return nil, fmt.Errorf("fork of %q: %w", origin, err)
			}
			r.Commit = cm
		}
		if r.Kind == journal.KindWait || r.Kind == journal.KindDecision {
			head, err := recommit(r, salt, asked)
			if err != nil {
				return nil, fmt.Errorf("%w: %q seq %d: %w", ErrDamaged, origin, r.Seq, err)
			}
			r.Head = head
		}
		out = append(out, r)
	}
	return out, nil
}

// recommit is the head of r, a wait or a decision, for the fork whose secret
// is salt: a wait's commitment is taken again over the arguments its payload
// holds, and a decision's follows its wait's (asked). Its other fields,
// unknown ones included, are kept as stored; so is a signature, which was
// for the origin's and holds for no call here.
func recommit(r journal.Record, salt []byte, asked map[string]string) (json.RawMessage, error) {
	var h struct {
		Commitment string `json:"commitment"`
	}
	if err := decodeHead(r.Head, &h); err != nil || h.Commitment == "" {
		return r.Head, err
	}
	if r.Kind == journal.KindWait {
		var p intentPayload
		if err := json.Unmarshal(r.Payload.Inline, &p); err != nil {
			return nil, err
		}
		cm, err := journal.Commit(salt, p.Args)
		if err != nil {
			return nil, err
		}
		asked[h.Commitment] = cm
	}
	cm, ok := asked[h.Commitment]
	if !ok {
		return r.Head, nil
	}
	return withField(r.Head, "commitment", cm)
}

// markOrigin is an intent head with origin set, unless it holds one; its
// other fields, unknown ones included, are kept as stored.
func markOrigin(head json.RawMessage, o journal.Origin) (json.RawMessage, error) {
	m := map[string]json.RawMessage{}
	if err := decodeHead(head, &m); err != nil {
		return nil, err
	}
	if _, ok := m["origin"]; ok {
		return head, nil
	}
	return withField(head, "origin", o)
}

// withField is head with field name set to v.
func withField(head json.RawMessage, name string, v any) (json.RawMessage, error) {
	m := map[string]json.RawMessage{}
	if err := decodeHead(head, &m); err != nil {
		return nil, err
	}
	b, err := journal.Marshal(v)
	if err != nil {
		return nil, err
	}
	m[name] = b
	return journal.CanonicalHead(m)
}

// foldCopies is the fold of the copies rs in fork id, whose fork point is
// at seq: as FoldSession folds them, but not finished, so Fork applies the
// records it writes after them to it (ApplyTail). A copy that
// breaks the journal's rules is ErrDamaged; one whose fork point splits
// a model step's calls, ErrBadFork.
func foldCopies(id string, seq uint64, rs []journal.Record) (State, error) {
	st := State{journal: id, fork: seq}
	if err := st.applyAll(sequenced(rs)); err != nil {
		return State{}, err
	}
	if st.editing != "" {
		return State{}, st.finish() // the copies end after an edit with no new wait
	}
	for _, t := range st.Turns {
		for _, m := range t.Models {
			if n := len(m.Response.Calls()); len(m.Tools) > 0 && len(m.Tools) < n {
				return State{}, fmt.Errorf("%w: the fork point splits model step %s: %d of its %d calls have records", ErrBadFork, m.Step, len(m.Tools), n)
			}
		}
	}
	return st, nil
}

// sequenced is rs as stored records at seqs from 1, for a fold.
func sequenced(rs []journal.Record) []journal.StoredRecord {
	stored := make([]journal.StoredRecord, len(rs))
	for i, r := range rs {
		r.Seq = uint64(i) + 1
		stored[i] = journal.StoredRecord{Record: r}
	}
	return stored
}

// forkConflicts is the fork's copies of the notes in later, the origin's
// records after the fork point, that say the tool did what a person called
// not done (NoteResolvedConflict), for the calls the copy (its fold: st)
// holds so; at the epoch and at of point.
func forkConflicts(origin string, st State, later []journal.StoredRecord, point journal.Record, originSalt, salt []byte) ([]journal.Record, error) {
	var notes []journal.StoredRecord
	for _, r := range later {
		var h journal.NoteHead
		ts := st.Steps[r.Step]
		if ts == nil || r.Kind != journal.KindInbox || r.Phase != journal.PhaseNote || decodeHead(r.Head, &h) != nil || h.Reason != NoteResolvedConflict {
			continue
		}
		if by, _ := ts.Settled(); by.Resolved == journal.ResolvedNotDone {
			notes = append(notes, r)
		}
	}
	out, err := forkCopies(origin, notes, originSalt, salt)
	for i := range out {
		out[i].Epoch, out[i].At = point.Epoch, point.At
	}
	return out, err
}

// forkPins is the `unknown` results Fork pins in fork id after its
// copies, whose fold is st: one for each step whose current attempt has
// no result and that is the origin's to finish (an intent, or an
// approval with no intent), in the order the steps first appear; at the
// epoch and at of point, the record at the fork point.
func forkPins(id string, st State, point journal.Record, salt []byte) ([]journal.Record, error) {
	var open []*ToolStep
	for _, ts := range st.Steps {
		if _, ok := ts.Settled(); !ok && (len(ts.Intents) > 0 || ts.awaitsIntent()) {
			open = append(open, ts)
		}
	}
	slices.SortFunc(open, func(a, b *ToolStep) int { return cmp.Compare(firstSeq(a), firstSeq(b)) })
	payload := unknownPayload(forkDetail)
	cm, err := journal.Commit(salt, payload)
	if err != nil {
		return nil, fmt.Errorf("fork %q: %w", id, err)
	}
	head, err := journal.CanonicalHead(journal.ToolResultHead{Status: journal.ToolUnknown})
	if err != nil {
		return nil, fmt.Errorf("fork %q: %w", id, err)
	}
	pins := make([]journal.Record, 0, len(open))
	for _, ts := range open {
		cur := ts.Current()
		rid, err := journal.StepRecordID(ts.Step, journal.PhaseResult, cur.Rev, cur.Attempt)
		if err != nil {
			return nil, fmt.Errorf("fork %q: %w", id, err)
		}
		kind := journal.KindTool
		if cur.Child != "" {
			kind = journal.KindChild
		}
		pins = append(pins, journal.Record{ID: rid, Epoch: point.Epoch, At: point.At, Kind: kind, V: recordV, Flags: journal.FlagCritical,
			Step: ts.Step, Phase: journal.PhaseResult, Rev: cur.Rev, Attempt: cur.Attempt, Commit: cm, Head: head,
			Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}})
	}
	return pins, nil
}

// firstSeq is the seq of a step's first record: its wait, else its
// first intent.
func firstSeq(t *ToolStep) uint64 {
	if t.Wait != nil {
		return t.Wait.Seq
	}
	return t.Intents[0].Seq
}

// forkRevocations is the grant_revoked records Fork writes in fork id
// after its copies, whose fold is st: one for each grant the copy leaves
// unrevoked that is use-limited (a fork shares no budget
// with its origin) or that the origin revoked after the fork point, in
// later; in seq order, at the epoch and at of point, critical, with no
// actor (the fork wrote it).
func forkRevocations(id string, st State, later []journal.StoredRecord, point journal.Record, salt []byte) ([]journal.Record, error) {
	revoked := map[string]bool{}
	for _, r := range later {
		var h journal.GrantRevokedHead
		if r.Kind == journal.KindGrantRevoked && decodeHead(r.Head, &h) == nil {
			revoked[h.Grant] = true
		}
	}
	var revoke []*GrantState
	for _, g := range st.Grants {
		if !g.Revoked && (g.Head.MaxUses > 0 || revoked[g.ID]) {
			revoke = append(revoke, g)
		}
	}
	slices.SortFunc(revoke, func(a, b *GrantState) int { return cmp.Compare(a.Seq, b.Seq) })
	payload := []byte(`{}`)
	cm, err := journal.Commit(salt, payload)
	if err != nil {
		return nil, fmt.Errorf("fork %q: %w", id, err)
	}
	out := make([]journal.Record, 0, len(revoke))
	for _, g := range revoke {
		rid, err := journal.NewRecordID(rand.Reader)
		if err != nil {
			return nil, fmt.Errorf("fork %q: %w", id, err)
		}
		head, err := journal.CanonicalHead(journal.GrantRevokedHead{Grant: g.ID})
		if err != nil {
			return nil, fmt.Errorf("fork %q: %w", id, err)
		}
		out = append(out, journal.Record{ID: rid, Epoch: point.Epoch, At: point.At, Kind: journal.KindGrantRevoked, V: recordV, Flags: journal.FlagCritical,
			Commit: cm, Head: head, Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}})
	}
	return out, nil
}
