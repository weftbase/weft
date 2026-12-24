package engine_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// forkSalt is the salt of every test fork's own key_ref, "key2".
var forkSalt = []byte("fork-test-salt")

// originRing is the key material a test fork's origin is read under: the
// session's key1, and key2 for a fork of a fork.
var originRing = map[string][]byte{"key1": salt, "key2": forkSalt}

// fork forks e's session at seq into session id, under key2.
func (e *env) fork(seq uint64, id string) journal.SessionKey {
	e.t.Helper()
	h, err := Fork(ctx, e.store, e.k, seq, ForkSpec{ID: id, KeyRef: "key2", Salt: forkSalt, Keyring: originRing, Clock: e.clk})
	if err != nil {
		e.t.Fatal(err)
	}
	return journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
}

// forkWorker is w able to wake a fork: its keyring also holds key2.
func forkWorker(w Worker) Worker {
	w.Keyring = map[string][]byte{"key1": salt, "key2": forkSalt}
	return w
}

func (e *env) readOf(k journal.SessionKey) []journal.StoredRecord {
	e.t.Helper()
	rs, err := e.store.Read(ctx, k, 0, 0)
	if err != nil {
		e.t.Fatal(err)
	}
	return rs
}

func (e *env) foldOf(k journal.SessionKey) State {
	e.t.Helper()
	s, err := FoldSession(e.headerOf(k), e.readOf(k))
	if err != nil {
		e.t.Fatal(err)
	}
	return s
}

// headerOf is session k's stored header.
func (e *env) headerOf(k journal.SessionKey) journal.Header {
	e.t.Helper()
	h, err := journal.ReadHeader(ctx, e.store, k)
	if err != nil {
		e.t.Fatal(err)
	}
	return h
}

// ran is how many tool calls the world saw.
func (e *env) ran() int {
	l := e.world.Snapshot()
	return sum(l.Safe) + sum(l.Never) + len(l.KeyedCalls)
}

// unknownResults checks that rs are critical `unknown` first results of
// kind, one for each of steps, and returns their steps.
func unknownResults(t *testing.T, rs []journal.StoredRecord, kind string) []string {
	t.Helper()
	var steps []string
	for _, r := range rs {
		var h journal.ToolResultHead
		if err := DecodeHead(r.Head, &h); err != nil || r.Kind != kind || r.Phase != journal.PhaseResult || h.Status != journal.ToolUnknown || r.Flags&journal.FlagCritical == 0 {
			t.Fatalf("seq %d %s/%s head %s, want a critical %s result `unknown`", r.Seq, r.Kind, r.Phase, r.Head, kind)
		}
		if want, _ := journal.StepRecordID(r.Step, journal.PhaseResult, r.Rev, r.Attempt); r.ID != want {
			t.Fatalf("seq %d id %q, want the first result's %q", r.Seq, r.ID, want)
		}
		if want, _ := journal.Commit(forkSalt, r.Payload.Inline); r.Commit != want {
			t.Fatalf("seq %d commit %s, want one under the fork's salt", r.Seq, r.Commit)
		}
		var p struct{ Error string }
		if json.Unmarshal(r.Payload.Inline, &p) != nil || p.Error != UnknownText {
			t.Fatalf("seq %d payload %s, want UnknownText", r.Seq, r.Payload.Inline)
		}
		steps = append(steps, r.Step)
	}
	return steps
}

// Decision 13: a fork taken while calls have started (intents, no
// results) copies the origin's records up to the fork point as new
// records of its own session, keeping their ids, at and epoch, re-chained
// from its header and re-committed under its own salt, every copied
// intent marked with its origin; then pins each started call `unknown`.
// The fork's transcript is the origin's plus the pinned results, and a
// wake of the fork never runs a pinned call: it goes on to the model.
func TestForkPinsAStartedCall(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			killAtFirstDispatch(t, e)
			origin := e.read()
			at := uint64(len(origin))
			fk := e.fork(at, "f1")

			oh, fh := e.headerOf(e.k), e.headerOf(fk)
			last := origin[at-1]
			want := journal.ForkRef{Session: e.k.ID, Seq: at, ID: last.ID, Hash: journal.ChainHash(last.Envelope)}
			if fh.ForkOf == nil || *fh.ForkOf != want || fh.Namespace != e.k.Namespace || fh.KeyRef != "key2" || fh.Gen == "" || fh.Gen == oh.Gen || fh.Lineage != nil {
				t.Fatalf("fork header %+v fork_of %+v, want fork_of %+v in ns with key2 and a gen of its own", fh, fh.ForkOf, want)
			}
			if st, err := e.store.Stat(ctx, fk); err != nil || st.Holder != "" || !st.WakeAt.IsZero() {
				t.Fatalf("fork stat %+v %v, want released with no wake", st, err)
			}

			got := e.readOf(fk)
			if len(got) != len(origin)+3 {
				t.Fatalf("fork holds %d records, want the origin's %d and 3 pinned results", len(got), len(origin))
			}
			prev := journal.ChainHash(mustHeaderBytes(t, e, fk))
			for i, r := range got {
				if r.Seq != uint64(i)+1 || r.Prev != prev {
					t.Fatalf("fork seq %d: seq %d prev %s, want dense and chained from the fork's header", i+1, r.Seq, r.Prev)
				}
				prev = journal.ChainHash(r.Envelope)
			}
			for i, o := range origin {
				r := got[i]
				if r.ID != o.ID || r.Kind != o.Kind || r.Phase != o.Phase || r.Step != o.Step || r.Rev != o.Rev || r.Attempt != o.Attempt ||
					!r.At.Equal(o.At) || r.Epoch != o.Epoch || r.Flags != o.Flags || !reflect.DeepEqual(r.Actor, o.Actor) || string(r.Payload.Inline) != string(o.Payload.Inline) {
					t.Fatalf("fork seq %d = %+v, want a copy of origin %+v", r.Seq, r.Record, o.Record)
				}
				if wc, _ := journal.Commit(forkSalt, o.Payload.Inline); o.Commit != "" && r.Commit != wc {
					t.Fatalf("fork seq %d commit %s, want one under the fork's salt", r.Seq, r.Commit)
				}
				if r.Kind != journal.KindTool || r.Phase != journal.PhaseIntent {
					if string(r.Head) != string(o.Head) {
						t.Fatalf("fork seq %d head %s, want the origin's %s", r.Seq, r.Head, o.Head)
					}
					continue
				}
				var oh, fh journal.ToolIntentHead
				if DecodeHead(o.Head, &oh) != nil || DecodeHead(r.Head, &fh) != nil {
					t.Fatal("intent heads")
				}
				wantOrigin := journal.Origin{Session: e.k.ID, Seq: o.Seq, ID: o.ID, Hash: journal.ChainHash(o.Envelope)}
				if fh.Origin == nil || *fh.Origin != wantOrigin || fh.Key != oh.Key || fh.Class != oh.Class || fh.Holder != oh.Holder {
					t.Fatalf("fork intent %s head %+v, want the origin's %+v marked with origin %+v", r.Step, fh, oh, wantOrigin)
				}
			}
			pinned := unknownResults(t, got[len(origin):], journal.KindTool)
			os := e.fold()
			if want := os.Pending(); !reflect.DeepEqual(pinned, want) {
				t.Fatalf("pinned %v, want the origin's started calls %v", pinned, want)
			}

			ot, ft := Transcript(e.fold()), Transcript(e.foldOf(fk))
			if len(ft) != len(ot)+1 || !reflect.DeepEqual(ft[:len(ot)], ot) {
				t.Fatalf("fork transcript %+v, want the origin's %+v and one tool message", ft, ot)
			}
			for _, p := range ft[len(ot)].Content {
				if r, ok := p.(core.ToolResultPart); !ok || !r.IsError {
					t.Fatalf("pinned part %+v, want an unknown error", p)
				}
			}

			if err := forkWorker(e.worker(ScenarioATools(e.world), nil)).Wake(ctx, fk); err != nil {
				t.Fatal(err)
			}
			if n := e.ran(); n != 0 {
				t.Fatalf("the fork ran %d calls, want none (pinned, never re-run)", n)
			}
			fs := e.foldOf(fk)
			if tr := fs.Turn(); !tr.Ended || len(tr.Models) != 2 {
				t.Fatalf("fork turn %+v, want ended on the model's answer", tr)
			}
			if os = e.fold(); len(os.Pending()) != 3 {
				t.Fatalf("origin pending %v, want its 3 calls untouched by the fork", os.Pending())
			}
		})
	}
}

func mustHeaderBytes(t *testing.T, e *env, k journal.SessionKey) []byte {
	t.Helper()
	es, err := e.store.List(ctx, journal.ListQuery{Namespace: k.Namespace})
	if err != nil {
		t.Fatal(err)
	}
	for _, le := range es {
		if le.Key == k && le.Header != nil {
			b, err := journal.CanonicalHeader(*le.Header)
			if err != nil {
				t.Fatal(err)
			}
			return b
		}
	}
	t.Fatalf("no header for %v", k)
	return nil
}

// Decision 3: a fork copies every record up to the fork
// point with the origin's seq, use-limited grants and their revocations
// included, so a label or leaf naming one still holds; then, in the
// same import, revokes each use-limited grant the copy leaves live: a
// fork shares no budget with its origin. An unlimited grant is copied
// live. Uses recorded in the origin are not the fork's: the copied
// intents' authz name the origin's journal.
func TestForkGrants(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.grant("g1", Grant{Tool: ToolEmail, MaxUses: 2})
			e.grant("g3", Grant{Tool: ToolLookup, MaxUses: 1})
			e.wake(e.workerB(nil))
			var g1, g3 string
			for id, g := range e.fold().Grants {
				switch g.Grant.Tool {
				case ToolLookup:
					g3 = id
				case ToolEmail:
					g1 = id
				}
			}
			in := Inbox{Store: e.store}
			if _, err := in.Revoke(ctx, e.k, user, "r3", g3); err != nil {
				t.Fatal(err)
			}
			if _, err := in.Label(ctx, e.k, user, "l1", g1, "budget"); err != nil {
				t.Fatal(err)
			}
			e.grant("g2", Grant{Tool: ToolEmail})
			e.offer("msg1", "refund order 7")
			e.wake(e.workerB(nil))
			os := e.fold()
			var unlimited string
			for id, g := range os.Grants {
				if g.Grant.MaxUses == 0 {
					unlimited = id
				}
			}
			if len(os.Grants) != 3 || unlimited == "" || !os.Turn().Ended || os.Labels[g1] != "budget" {
				t.Fatalf("origin grants %+v turn %+v names %v", os.Grants, os.Turn(), os.Labels)
			}

			origin := e.read()
			fk := e.fork(uint64(len(origin)), "f1")
			got := e.readOf(fk)
			if len(got) != len(origin)+1 {
				t.Fatalf("fork holds %d records %v, want the origin's %d and a revocation of g1", len(got), shape(got), len(origin))
			}
			for i, o := range origin {
				if r := got[i]; r.Seq != o.Seq || r.ID != o.ID || r.Kind != o.Kind {
					t.Fatalf("fork seq %d holds %s %s, want origin seq %d's %s %s", r.Seq, r.Kind, r.ID, o.Seq, o.Kind, o.ID)
				}
			}
			rv := got[len(origin)]
			var rh journal.GrantRevokedHead
			if rv.Kind != journal.KindGrantRevoked || DecodeHead(rv.Head, &rh) != nil || rh.Grant != g1 || rv.Flags&journal.FlagCritical == 0 ||
				!rv.At.Equal(origin[len(origin)-1].At) || rv.Epoch != origin[len(origin)-1].Epoch {
				t.Fatalf("fork's last record %s %s head %s, want a critical revocation of %s at the fork point", rv.Kind, rv.Phase, rv.Head, g1)
			}
			fs := e.foldOf(fk)
			g, ok := fs.Grants[unlimited]
			if len(fs.Grants) != 3 || !ok || g.Revoked || g.Uses != 0 || !fs.Grants[g1].Revoked || !fs.Grants[g3].Revoked || fs.Labels[g1] != "budget" {
				t.Fatalf("fork grants %+v names %v, want g1 and g3 revoked, the unlimited %s live and unused here", fs.Grants, fs.Labels, unlimited)
			}
			email := stepByName(t, fs, ToolEmail)
			if a := email.Intents[0].Head.Authz; len(a) != 1 || a[0].Journal != e.k.ID {
				t.Fatalf("copied authz %+v, want the origin's ref", a)
			}
			if !reflect.DeepEqual(Transcript(fs), Transcript(os)) {
				t.Fatal("fork transcript differs from the origin's")
			}
		})
	}
}

// A fork at a parked call copies the open wait: the fork decides
// it itself, and an approval there runs the call in the fork. A call
// approved in the origin is the origin's to run: approved with no intent
// yet (journal.PhaseApproved) or started, it is pinned `unknown` in the
// fork; settled, it is copied as it is.
func TestForkAtADecidedApproval(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			e.wake(e.workerB(nil))
			w := stepByName(t, e.fold(), ToolEmail).Wait
			ran := e.emailRan()

			parked := e.fork(uint64(len(e.read())), "parked")
			fw := stepByName(t, e.foldOf(parked), ToolEmail)
			if !fw.Open() {
				t.Fatalf("fork email %+v, want its wait open", fw)
			}
			if _, err := (Inbox{Store: e.store}).Decide(ctx, parked, user, "d1", DecisionFor(fw.Wait, OutcomeApprove), SigningKey{ID: "dk1", Key: decKey}); err != nil {
				t.Fatal(err)
			}
			if err := forkWorker(e.workerB(nil)).Wake(ctx, parked); err != nil {
				t.Fatal(err)
			}
			if r, ok := stepByName(t, e.foldOf(parked), ToolEmail).Settled(); !ok || r.Status != journal.ToolOK || e.emailRan() != ran+1 {
				t.Fatalf("fork email %+v %v ran %d, want run once in the fork", r, ok, e.emailRan()-ran)
			}
			ran = e.emailRan()

			// Approved alone, as push records it: the intent is the origin's to write.
			h := journal.DecisionHead{WaitID: w.Head.WaitID, Commitment: w.Head.Commitment, Outcome: OutcomeApprove}
			e.write(e.clk.Now(), e.rec(journal.KindDecision, journal.PhaseApproved, w.Head.Step, 0, h, `{}`))
			approved := e.fork(uint64(len(e.read())), "approved")
			got := e.readOf(approved)
			if steps := unknownResults(t, got[len(got)-1:], journal.KindTool); steps[0] != w.Head.Step {
				t.Fatalf("pinned %v, want %s", steps, w.Head.Step)
			}
			if err := forkWorker(e.workerB(nil)).Wake(ctx, approved); err != nil {
				t.Fatal(err)
			}
			if e.emailRan() != ran {
				t.Fatal("the fork ran a call the origin approved")
			}

			e.wake(e.workerB(e.ticking)) // the origin runs it, the intent and its started mark their own append
			origin := e.read()
			var intent uint64
			for _, r := range origin {
				if r.Step == w.Head.Step && r.Phase == journal.PhaseIntent {
					intent = r.Seq
				}
			}
			if origin[intent].Kind != journal.KindStarted || !origin[intent].End {
				t.Fatalf("origin %v: want the intent's started mark to end its append", shape(origin))
			}
			started := e.fork(intent+1, "started")
			got = e.readOf(started)
			if uint64(len(got)) != intent+2 || unknownResults(t, got[intent+1:], journal.KindTool)[0] != w.Head.Step {
				t.Fatalf("fork at the intent: %v, want the copy and email pinned", shape(got))
			}
			settled := e.fork(uint64(len(origin)), "settled")
			if r, ok := stepByName(t, e.foldOf(settled), ToolEmail).Settled(); !ok || r.Status != journal.ToolOK || len(e.readOf(settled)) != len(origin) {
				t.Fatalf("fork at the head: email %+v %v, want copied as settled", r, ok)
			}
		})
	}
}

// A child step open at the fork point is pinned `unknown` like a
// started call: the child session is the origin's, so the fork neither
// creates nor adopts it, and erasing the fork leaves it alone.
func TestForkChildStep(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			c := newChildEnv(t, b)
			c.offer("m1", "delegate it")
			if err := c.workerFor(c.k, nil).Wake(ctx, c.k); err != nil {
				t.Fatal(err)
			}
			step, ck := c.childOf()
			origin := c.read()
			fk := c.fork(uint64(len(origin)), "f1")
			got := c.readOf(fk)
			if steps := unknownResults(t, got[len(origin):], journal.KindChild); len(steps) != 1 || steps[0] != step {
				t.Fatalf("pinned %v, want the child step %s", steps, step)
			}
			for _, r := range got {
				if r.Kind == journal.KindChild && r.Phase == journal.PhaseIntent {
					var h journal.ChildIntentHead
					if DecodeHead(r.Head, &h) != nil || h.ChildSession != ck.ID || h.Origin == nil || h.Origin.Session != c.k.ID {
						t.Fatalf("fork child intent head %s, want the stored child id and the origin", r.Head)
					}
				}
			}
			w := forkWorker(c.workerFor(c.k, nil))
			if err := w.Wake(ctx, fk); err != nil {
				t.Fatal(err)
			}
			if n := len(c.sessions()); n != 3 {
				t.Fatalf("%d sessions, want the origin, its child and the fork", n)
			}
			if in, err := c.store.Inbox(ctx, ck, 0); err != nil || len(in) != 1 {
				t.Fatalf("child inbox %+v %v, want only the origin's input", in, err)
			}
			r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}
			if err := errors.Join(Erase(ctx, c.store, fk, r)); err != nil {
				t.Fatal(err)
			}
			if st, err := c.store.Stat(ctx, ck); err != nil || st.Status == journal.StatusErased {
				t.Fatalf("origin's child %+v %v, want it left alone by the fork's erasure", st, err)
			}
		})
	}
}

// Fork refuses an erased origin (ErrErased), a fork point outside
// the origin's records, a key_ref that is empty or the origin's, or no
// salt for the fork or for the origin (ErrBadFork), and a taken id (journal.ErrExists); a refused fork
// creates nothing.
func TestForkRefuses(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			e.wake(e.worker(ScenarioATools(e.world), nil))
			head := uint64(len(e.read()))
			for _, c := range []struct {
				name string
				seq  uint64
				spec ForkSpec
				want error
			}{
				{"seq 0", 0, ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: originRing}, ErrBadFork},
				{"past the head", head + 1, ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: originRing}, ErrBadFork},
				{"origin's key_ref", head, ForkSpec{ID: "f", KeyRef: "key1", Salt: forkSalt, Keyring: originRing}, ErrBadFork},
				{"no key_ref", head, ForkSpec{ID: "f", Salt: forkSalt, Keyring: originRing}, ErrBadFork},
				{"no salt", head, ForkSpec{ID: "f", KeyRef: "key2"}, ErrBadFork},
				{"no salt for the origin", head, ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: map[string][]byte{"key2": forkSalt}}, ErrBadFork},
				{"taken id", head, ForkSpec{ID: e.k.ID, KeyRef: "key2", Salt: forkSalt, Keyring: originRing}, journal.ErrExists},
			} {
				if _, err := Fork(ctx, e.store, e.k, c.seq, c.spec); !errors.Is(err, c.want) {
					t.Errorf("%s: %v, want %v", c.name, err, c.want)
				}
			}
			if n := len(e.sessionsOf()); n != 1 {
				t.Fatalf("%d sessions after refused forks, want 1", n)
			}
			r := journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}
			if err := errors.Join(Erase(ctx, e.store, e.k, r)); err != nil {
				t.Fatal(err)
			}
			if _, err := Fork(ctx, e.store, e.k, head, ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: originRing}); !errors.Is(err, journal.ErrErased) {
				t.Fatalf("fork of an erased session: %v, want ErrErased", err)
			}
		})
	}
}

func (e *env) sessionsOf() []journal.ListEntry {
	e.t.Helper()
	es, err := e.store.List(ctx, journal.ListQuery{Namespace: e.k.Namespace})
	if err != nil {
		e.t.Fatal(err)
	}
	return es
}

// ticking is a hook that moves the clock a millisecond after each
// append: two appends of one wake then differ in At, as they would on a
// real clock, so a fork point between them ends an append.
func (e *env) ticking(b Boundary) bool {
	if b.Kind == BAppendAfter {
		e.clk.Add(time.Millisecond)
	}
	return false
}

// forkAt is Fork of e's session at seq into id, under key2.
func (e *env) forkAt(seq uint64, id string) error {
	_, err := Fork(ctx, e.store, e.k, seq, ForkSpec{ID: id, KeyRef: "key2", Salt: forkSalt, Keyring: originRing})
	return err
}

// seqOf is the seq of the first record of rs matching ok.
func seqOf(t *testing.T, rs []journal.StoredRecord, ok func(journal.StoredRecord) bool) uint64 {
	t.Helper()
	for _, r := range rs {
		if ok(r) {
			return r.Seq
		}
	}
	t.Fatalf("no such record in %v", shape(rs))
	return 0
}

// decision 13: a fork point is the last record of an append. A
// fork inside one (records of one append share their epoch and at) is
// refused with ErrBadFork and creates nothing: after a kill at the first
// dispatch, the three intents are one append, and a fork at the first
// would drop charge and email, so the model would never learn the
// charge may have run. A fork at the last pins all three.
func TestForkRefusesInsideAnAppend(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			killAtFirstDispatch(t, e)
			rs := e.read()
			first := seqOf(t, rs, func(r journal.StoredRecord) bool { return r.Kind == journal.KindTool && r.Phase == journal.PhaseIntent })
			last := uint64(len(rs))
			if rs[last-1].Kind != journal.KindStarted || rs[last-2].Phase != journal.PhaseIntent || last != first+3 {
				t.Fatalf("journal %v, want three intents and their started mark at the head", shape(rs))
			}
			for _, seq := range []uint64{first, first + 1, first + 2} {
				if err := e.forkAt(seq, "f"); !errors.Is(err, ErrBadFork) {
					t.Fatalf("fork at intent seq %d: %v, want ErrBadFork", seq, err)
				}
			}
			if n := len(e.sessionsOf()); n != 1 {
				t.Fatalf("%d sessions after refused forks, want 1", n)
			}
			fk := e.fork(last, "f1")
			got := e.readOf(fk)
			if steps := unknownResults(t, got[last:], journal.KindTool); len(steps) != 3 {
				t.Fatalf("pinned %v, want lookup, charge and email", steps)
			}
		})
	}
}

// A deny writes its decision and the denied result in one
// append; an approve-always its decision, the intent and the grant. A
// fork at the decision is refused; one at the append's last record is
// taken.
func TestForkDecisionAppends(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			for _, c := range []struct {
				name   string
				always bool
			}{{"deny", false}, {"approve always", true}} {
				t.Run(c.name, func(t *testing.T) {
					e := newEnvOn(t, b)
					e.offer("msg1", "refund order 7")
					e.wake(e.workerB(e.ticking))
					w := stepByName(t, e.fold(), ToolEmail).Wait
					d := DecisionFor(w, OutcomeDeny)
					if c.always {
						d = DecisionFor(w, OutcomeApprove)
						d.Always = true
					}
					if _, err := (Inbox{Store: e.store}).Decide(ctx, e.k, user, "d1", d, SigningKey{ID: "dk1", Key: decKey}); err != nil {
						t.Fatal(err)
					}
					e.wake(e.workerB(e.ticking))
					rs := e.read()
					dec := seqOf(t, rs, func(r journal.StoredRecord) bool { return r.Kind == journal.KindDecision && r.Step == w.Head.Step })
					end := dec
					for end < uint64(len(rs)) && rs[end].At.Equal(rs[dec-1].At) && rs[end].Epoch == rs[dec-1].Epoch {
						end++
					}
					want := journal.KindTool
					if c.always {
						want = journal.KindGrant
					}
					if end == dec || rs[end-1].Kind != want {
						t.Fatalf("journal %v: the decision's append ends at seq %d, want a %s after it", shape(rs), end, want)
					}
					if err := e.forkAt(dec, "f"); !errors.Is(err, ErrBadFork) {
						t.Fatalf("fork at the decision: %v, want ErrBadFork", err)
					}
					fk := e.fork(end, "f1")
					if got := e.readOf(fk); uint64(len(got)) < end {
						t.Fatalf("fork holds %d records, want the origin's %d", len(got), end)
					}
				})
			}
		})
	}
}

// A turn canceled before it started ends with its end and an
// abandoned leaf in one append: a fork at the end is refused, one at the
// leaf is taken.
func TestForkTurnEndAndLeaf(t *testing.T) {
	e := newEnv(t)
	in := Inbox{Store: e.store}
	_, release, done := busyRun(t, e, in, &steerModel{})
	if _, _, err := in.Send(ctx, e.k, alice, "m2", core.User("two")); err != nil {
		t.Fatal(err)
	}
	if _, err := dropAll(in, e.k, alice); err != nil {
		t.Fatal(err)
	}
	release()
	if err := recv(t, done, "the wake"); err != nil {
		t.Fatal(err)
	}
	rs := e.read()
	head := uint64(len(rs))
	if rs[head-1].Kind != journal.KindLeaf || rs[head-2].Phase != journal.PhaseEnd {
		t.Fatalf("journal %v", shape(rs))
	}
	if err := e.forkAt(head-1, "f"); !errors.Is(err, ErrBadFork) {
		t.Fatalf("fork at the turn end: %v, want ErrBadFork", err)
	}
	e.fork(head, "f1")
}

// Fork also refuses a copy whose fold holds a model step with
// records for some of its calls and none for others, whatever the
// records' at: the calls of one model step are written in one append.
func TestForkRefusesASplitModelStep(t *testing.T) {
	e := newEnv(t)
	resp, err := json.Marshal(CallTools(
		Call{ID: "c1", Name: ToolLookup, Args: json.RawMessage(`{}`)},
		Call{ID: "c2", Name: ToolLookup, Args: json.RawMessage(`{}`)}))
	if err != nil {
		t.Fatal(err)
	}
	e.write(time.Time{},
		e.rec(journal.KindTurn, journal.PhaseStart, "", 0, journal.TurnStartHead{TurnID: turnOf("msg1"), InputID: "1", Stamp: e.stamp(LoopProto)}, Input("look")),
		e.rec(journal.KindModel, journal.PhaseResult, "m1", 0, journal.ModelResultHead{Provider: "fake"}, string(resp)))
	for _, call := range []string{"c1", "c2"} {
		e.clk.Add(time.Second)
		step, err := journal.ToolStepID("m1", call, 1)
		if err != nil {
			t.Fatal(err)
		}
		e.write(time.Time{}, e.rec(journal.KindTool, journal.PhaseIntent, step, 0, journal.ToolIntentHead{Class: journal.ClassSafe, TTLMs: 5000},
			`{"model":"m1","call":"`+call+`","name":"`+ToolLookup+`","args":{}}`))
	}
	if err := e.forkAt(3, "f"); !errors.Is(err, ErrBadFork) {
		t.Fatalf("fork after one of two calls: %v, want ErrBadFork", err)
	}
	e.fork(4, "f1")
}

// J14: decisions a fork copies are evidence and never count
// toward its quorum. Under a quorum of two, dk1 approves in the origin,
// the session is forked, and dk2 approves in the fork: the email stays
// parked there. Once dk1 approves again in the fork it runs, and its
// intent's authz names only the fork's own decisions.
func TestForkCopiedApprovalsAreEvidence(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			w := parkQ(t, e, e.workerQ(2, nil))
			e.decideAs("d1", "dk1", DecisionFor(w, OutcomeApprove))
			e.wake(e.workerQ(2, nil))
			if email := stepByName(t, e.fold(), ToolEmail); !email.Open() || len(email.Approvals) != 1 {
				t.Fatalf("origin email %+v, want parked on one of two approvals", email)
			}
			at := uint64(len(e.read()))
			fk := e.fork(at, "f1")
			in := Inbox{Store: e.store}
			decide := func(key string, sk SigningKey) {
				t.Helper()
				if _, err := in.Decide(ctx, fk, user, key, DecisionFor(stepByName(t, e.foldOf(fk), ToolEmail).Wait, OutcomeApprove), sk); err != nil {
					t.Fatal(err)
				}
				if err := forkWorker(e.workerQ(2, nil)).Wake(ctx, fk); err != nil {
					t.Fatal(err)
				}
			}
			ran := e.emailRan()
			decide("f-d2", SigningKey{ID: "dk2", Key: dk2})
			if email := stepByName(t, e.foldOf(fk), ToolEmail); !email.Open() || e.emailRan() != ran {
				t.Fatalf("fork email %+v ran %d, want parked: the origin's approval is evidence", email, e.emailRan()-ran)
			}
			decide("f-d1", SigningKey{ID: "dk1", Key: decKey})
			email := stepByName(t, e.foldOf(fk), ToolEmail)
			if r, ok := email.Settled(); !ok || r.Status != journal.ToolOK || e.emailRan() != ran+1 {
				t.Fatalf("fork email %+v %v, want run once on the fork's two approvals", r, ok)
			}
			for _, ref := range email.Intents[0].Head.Authz {
				if ref.Seq <= at {
					t.Fatalf("fork intent authz %+v names copied decision seq %d", email.Intents[0].Head.Authz, ref.Seq)
				}
			}
		})
	}
}

// A grant the origin revoked at any time is revoked in the fork,
// even when the revocation comes after the fork point: a fork taken
// later at an earlier seq never brings a revoked grant back to life.
func TestForkCarriesLaterRevocations(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.grant("g1", Grant{Tool: ToolEmail})
			e.grant("g2", Grant{Tool: ToolLookup})
			e.wake(e.workerB(nil))
			var g1, g2 string
			for id, g := range e.fold().Grants {
				switch g.Grant.Tool {
				case ToolEmail:
					g1 = id
				case ToolLookup:
					g2 = id
				}
			}
			at := uint64(len(e.read()))
			if _, err := (Inbox{Store: e.store}).Revoke(ctx, e.k, user, "r1", g1); err != nil {
				t.Fatal(err)
			}
			e.wake(e.workerB(nil))
			if !e.fold().Grants[g1].Revoked {
				t.Fatal("origin grant not revoked")
			}
			fk := e.fork(at, "f1")
			got := e.readOf(fk)
			if uint64(len(got)) != at+1 || got[at].Kind != journal.KindGrantRevoked {
				t.Fatalf("fork %v, want the origin's %d records and a revocation", shape(got), at)
			}
			fs := e.foldOf(fk)
			if !fs.Grants[g1].Revoked || fs.Grants[g2].Revoked {
				t.Fatalf("fork grants %+v, want %s revoked as in the origin, %s live", fs.Grants, g1, g2)
			}
		})
	}
}

// J6: Fork reads no clock. A wait open at the fork point that
// is already past its deadline is copied open: Fork writes no record for
// it. The fork's first wake expires it on the store's time through the
// normal expiry path: an `expired` decision and a `denied` result.
func TestForkCopiesAPastWaitOpen(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			e.wake(e.workerB(nil))
			w := stepByName(t, e.fold(), ToolEmail).Wait
			e.clk.Add(time.Duration(w.Head.DeadlineMs)*time.Millisecond + time.Millisecond)
			head := uint64(len(e.read()))
			f := e.fork(head, "late")
			if got := e.readOf(f); uint64(len(got)) != head {
				t.Fatalf("fork records %v, want only the origin's %d copies", shape(got), head)
			}
			if email := stepByName(t, e.foldOf(f), ToolEmail); !email.Open() {
				t.Fatalf("fork email %+v, want its wait copied open", email)
			}
			if err := forkWorker(e.workerB(nil)).Wake(ctx, f); err != nil {
				t.Fatal(err)
			}
			email := stepByName(t, e.foldOf(f), ToolEmail)
			if r, ok := email.Settled(); email.Open() || !ok || r.Status != journal.ToolDenied {
				t.Fatalf("fork email %+v settled %+v %v, want denied: its wait expired on the store clock", email, r, ok)
			}
			var expired bool
			for _, r := range e.readOf(f)[head:] {
				var h journal.DecisionHead
				if r.Kind == journal.KindDecision && DecodeHead(r.Head, &h) == nil && h.Outcome == OutcomeExpired && h.WaitID == w.Head.WaitID {
					expired = true
				}
			}
			if !expired {
				t.Fatalf("fork records %v, want an expired decision from its wake", shape(e.readOf(f)[head:]))
			}
		})
	}
}

// A fork point is a record carrying the append-boundary flag
// (Record.End), never inferred from epoch and at: two appends of one
// wake in one millisecond (no ticking) are told apart, so a fork at the
// first append's last record is taken, one inside an append refused
// (ErrBadFork). The fork's Import keeps the flags, so a fork of the fork
// at the copied point is taken too, and Fork's own last record carries
// it, so the fork's head is a fork point.
func TestForkAtAnAppendBoundary(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			killAtFirstDispatch(t, e)
			rs := e.read()
			var point, inside uint64
			for i, r := range rs[:len(rs)-1] {
				next := rs[i+1]
				if r.End && next.Epoch == r.Epoch && next.At.Equal(r.At) {
					point = r.Seq
				}
				if !r.End && inside == 0 {
					inside = r.Seq
				}
			}
			if point == 0 || inside == 0 {
				t.Fatalf("journal %v: want an append boundary inside one epoch and millisecond, and a record inside an append", shape(rs))
			}
			if err := e.forkAt(inside, "bad"); !errors.Is(err, ErrBadFork) {
				t.Fatalf("fork inside an append (seq %d): %v, want ErrBadFork", inside, err)
			}
			f := e.fork(point, "f1")
			got := e.readOf(f)
			if !got[len(got)-1].End {
				t.Fatalf("fork's last record %v carries no append boundary", shape(got[len(got)-1:]))
			}
			for _, r := range got[:point] {
				if r.End != rs[r.Seq-1].End {
					t.Fatalf("fork seq %d end %v, want the origin's %v", r.Seq, r.End, rs[r.Seq-1].End)
				}
			}
			if _, err := Fork(ctx, e.store, f, point, ForkSpec{ID: "f2", KeyRef: "key3", Salt: forkSalt, Keyring: originRing}); err != nil {
				t.Fatalf("fork of the fork at the copied point %d: %v", point, err)
			}
		})
	}
}

// Fork checks each copied payload against its stored commitment under
// the origin's salt before committing it again under its own: a payload
// changed in the store (here, through an export edited before its
// import, which checks no commitment: a store holds no salt) is refused
// with ErrDamaged, never given a fresh commitment, and no fork is made.
func TestForkRefusesAPayloadThatMissesItsCommitment(t *testing.T) {
	for _, b := range backends {
		t.Run(b, func(t *testing.T) {
			e := newEnvOn(t, b)
			e.offer("msg1", "refund order 7")
			e.wake(e.worker(ScenarioATools(e.world), nil))
			var buf bytes.Buffer
			if err := journal.Export(ctx, e.store, e.k, &buf); err != nil {
				t.Fatal(err)
			}
			x, err := journal.ReadExport(&buf)
			if err != nil {
				t.Fatal(err)
			}
			tampered := false
			for i, xr := range x.Records {
				if p := xr.Payload.Inline; !tampered && bytes.Contains(p, []byte("order 7")) {
					x.Records[i].Payload.Inline = bytes.Replace(p, []byte("order 7"), []byte("order 8"), 1)
					tampered = true
				}
			}
			if !tampered {
				t.Fatal("no payload names order 7")
			}
			to := memstore.New(func() time.Time { return e.clk.Now() })
			if _, err := to.Import(ctx, x); err != nil {
				t.Fatalf("import: %v (a store checks no commitment)", err)
			}
			_, err = Fork(ctx, to, e.k, uint64(len(x.Records)), ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: originRing})
			if !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "does not match its commitment") {
				t.Fatalf("fork of a tampered payload: %v, want ErrDamaged naming the commitment", err)
			}
			if es, err := to.List(ctx, journal.ListQuery{Namespace: e.k.Namespace}); err != nil || len(es) != 1 {
				t.Fatalf("sessions after the refused fork: %v %v, want the origin alone", es, err)
			}
		})
	}
}

// Fork refuses with ErrDamaged a copied record whose payload is present
// but carries no commitment, rather than copy it uncommitted; and a
// commitment that misses under the origin's key material as given names
// both causes, a wrong key or a changed payload.
func TestForkRefusesAnUncommittedPayload(t *testing.T) {
	e := newEnvOn(t, "memory")
	start := e.rec(journal.KindTurn, journal.PhaseStart, "", 0, journal.TurnStartHead{TurnID: "t:msg1", InputID: "1", Stamp: stampOf(ScenarioATools(e.world))}, Input("refund order 7"))
	end := e.rec(journal.KindTurn, journal.PhaseEnd, "", 0, journal.TurnEndHead{TurnID: "t:msg1"}, `{}`)
	e.write(time.Time{}, start, end)
	wrong := map[string][]byte{}
	for k := range originRing {
		wrong[k] = []byte("not the origin's salt")
	}
	_, err := Fork(ctx, e.store, e.k, 2, ForkSpec{ID: "f0", KeyRef: "key2", Salt: forkSalt, Keyring: wrong})
	if !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "wrong key material, or the payload changed") {
		t.Fatalf("fork under the wrong key material: %v, want ErrDamaged naming both causes", err)
	}
	g := newEnvOn(t, "memory")
	start.Commit = ""
	g.write(time.Time{}, start, end)
	_, err = Fork(ctx, g.store, g.k, 2, ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: originRing})
	if !errors.Is(err, ErrDamaged) || !strings.Contains(err.Error(), "no commitment") {
		t.Fatalf("fork of an uncommitted payload: %v, want ErrDamaged", err)
	}
}

// turnedStore answers the Stats from the second on with what turn makes of
// them: a session whose row changed while its records were read.
type turnedStore struct {
	journal.Store
	stats int
	turn  func(*journal.Stat)
}

func (s *turnedStore) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	st, err := s.Store.Stat(ctx, k)
	if s.stats++; s.stats > 1 {
		s.turn(&st)
	}
	return st, err
}

// Fork refuses an origin whose row is older than its records, and one
// deleted and created again while it reads.
func TestForkOfAnOriginThatChangesMeanwhile(t *testing.T) {
	e := newEnvOn(t, "memory")
	start := e.rec(journal.KindTurn, journal.PhaseStart, "", 0, journal.TurnStartHead{TurnID: "t:msg1", InputID: "1", Stamp: stampOf(ScenarioATools(e.world))}, Input("refund order 7"))
	end := e.rec(journal.KindTurn, journal.PhaseEnd, "", 0, journal.TurnEndHead{TurnID: "t:msg1"}, `{}`)
	e.write(time.Time{}, start, end)
	for _, tc := range []struct {
		name string
		turn func(*journal.Stat)
		want error
	}{
		{"as it is", func(*journal.Stat) {}, nil},
		{"an older row", func(st *journal.Stat) { st.HeadSeq = 1 }, ErrDamaged},
		{"another life", func(st *journal.Stat) { st.Incarnation += "x" }, journal.ErrNotFound},
	} {
		_, err := Fork(ctx, &turnedStore{Store: e.raw, turn: tc.turn}, e.k, 2, ForkSpec{ID: "f", KeyRef: "key2", Salt: forkSalt, Keyring: originRing, Clock: e.clk})
		if tc.want == nil && err != nil || !errors.Is(err, tc.want) {
			t.Errorf("%s: %v, want %v", tc.name, err, tc.want)
		}
	}
}
