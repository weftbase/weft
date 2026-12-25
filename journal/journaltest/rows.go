package journaltest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// rows is the suite: the numbered rows 1–20 but 16 in order, the erasure
// rows, then the typed errors no row reaches and
// List.
var rows = []struct {
	name string
	fn   func(*fx)
}{
	{"row01_dense_seq", row01},
	{"read_no_limit", readNoLimit},
	{"row02_old_token", row02},
	{"row03_stale_after", row03},
	{"row04_repeat", row04},
	{"row05_race", row05},
	{"row06_offer", row06},
	{"row06_offer_copies", row06Copies},
	{"row07_release_inbox", row07},
	{"row08_store_clock", row08},
	{"row08_sub_ms_clock", row08SubMS},
	{"row09_zombie", row09},
	{"row10_payload", row10},
	{"row11_unknown_kind", row11},
	{"row12_drop_caches", row12},
	{"row13_delete_recreate", row13},
	{"row14_export_import", row14},
	{"row15_size_caps", row15},
	// Row 16 (the engine's kill suite on every store) is not a Suite row:
	// it drives the engine, so Kill.Run runs it.
	{"row17_bytes_and_chain", row17},
	{"row18_due", row18},
	{"row19_repeat_conflict", row19},
	{"row20_offer_caps", row20},
	{"offer_room", offerRoom},
	{"reserve", reserve},
	{"incarnation", incarnation},
	{"stat_changes", statChanges},
	{"erasure", erasure},
	{"erasure_refused", erasureRefused},
	{"erasure_export", erasureExport},
	{"erasure_unclaimed", erasureUnclaimed},
	{"erasure_id_taken", erasureIDTaken},
	{"offer_head_canonical", offerHeadCanonical},
	{"wake_kept_while_unconsumed", wakeKept},
	{"deep_head", deepHead},
	{"no_wake", noWake},
	{"repeat_one_batch", repeatOneBatch},
	{"append_boundary", appendBoundary},
	{"err_not_found", errNotFound},
	{"err_create", errCreate},
	{"err_append", errAppend},
	{"consume_twice", consumeTwice},
	{"err_claim", errClaim},
	{"err_context", errContext},
	{"list", list},
	{"list parent", listParent},
}

// row01: seq is dense from 1, a refused append leaves no gap, and
// Read(after, limit) returns exactly the suffix (none for any after at or
// past the head, the largest uint64 included), on this handle and on
// another one opened afterwards (a restart). A crash inside a write is
// each store's own test: the suite cannot cut a store's bytes through
// the interface.
func row01(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	seqs := f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello), f.rec("r2", hello)))
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 9}, batch(f.rec("r3", hello))), journal.ErrStaleSeq)
	seqs = append(seqs, f.appendOK(k, journal.AppendCond{Token: l.Token, After: 2},
		batch(f.rec("r3", hello), f.rec("r4", hello), f.rec("r5", hello)))...)
	if fmt.Sprint(seqs) != "[1 2 3 4 5]" {
		f.Fatalf("seqs = %v", seqs)
	}
	g := f.handle()
	for _, h := range []*fx{f, g} {
		for after := uint64(0); after <= 6; after++ {
			rs := h.read(k, after, 0)
			want := 5 - int(min(after, 5))
			if len(rs) != want {
				f.Fatalf("Read(%d) gave %d records, want %d", after, len(rs), want)
			}
			for i, r := range rs {
				if r.Seq != after+uint64(i)+1 || r.ID != fmt.Sprintf("r%d", r.Seq) {
					f.Fatalf("Read(%d)[%d] = seq %d id %s", after, i, r.Seq, r.ID)
				}
			}
		}
		if rs := h.read(k, 1, 2); len(rs) != 2 || rs[0].Seq != 2 || rs[1].Seq != 3 {
			f.Fatalf("Read(1, 2) = %d records", len(rs))
		}
		for _, after := range []uint64{1 << 63, math.MaxUint64} {
			if rs := h.read(k, after, 0); len(rs) != 0 {
				f.Fatalf("Read(%d) gave %d records, want none", after, len(rs))
			}
		}
	}
	if st := g.stat(k); st.HeadSeq != 5 {
		f.Fatalf("head on a new handle = %d", st.HeadSeq)
	}
}

// readNoLimit: limit <= 0 is every row, not a page of the store's own
// choosing. The engine folds a session from one such Read, and takes a
// session with records missing for damaged.
func readNoLimit(f *fx) {
	const batches, size, offers = 13, 100, 300
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	for b := range batches {
		rs := make([]journal.Record, size)
		for i := range rs {
			rs[i] = f.rec(fmt.Sprintf("r%d", b*size+i+1), hello)
		}
		f.appendOK(k, journal.AppendCond{Token: l.Token, After: uint64(b * size)}, batch(rs...))
	}
	for i := range offers {
		f.offer(k, fmt.Sprint("k", i), hello)
	}
	const n = batches * size
	g := f.handle()
	for _, h := range []*fx{f, g} {
		for _, limit := range []int{0, -1} {
			for _, after := range []uint64{0, 1} {
				rs := h.read(k, after, limit)
				if len(rs) != n-int(after) || rs[len(rs)-1].Seq != n {
					f.Fatalf("Read(%d, limit %d) gave %d records, want all %d: a limit <= 0 means no limit", after, limit, len(rs), n-int(after))
				}
			}
			in, err := h.s.Inbox(f.Context(), k, limit)
			if err != nil {
				f.Fatal(err)
			}
			if len(in) != offers {
				f.Fatalf("Inbox(limit %d) gave %d rows, want all %d: a limit <= 0 means no limit", limit, len(in), offers)
			}
		}
		if rs := h.read(k, 0, n-1); len(rs) != n-1 {
			f.Fatalf("Read(0, limit %d) gave %d records", n-1, len(rs))
		}
	}
}

// row02: after a new Claim, or after the lease expired with no new claim,
// an append, renew or release with the old token is ErrFenced and writes
// nothing.
func row02(f *fx) {
	f.check("new_claim", func(f *fx) {
		k, _ := f.create("s1")
		old := f.claim(k, "w1")
		f.appendOK(k, journal.AppendCond{Token: old.Token}, batch(f.rec("r1", hello)))
		f.clk.Add(leaseTTL + time.Second)
		cur := f.claim(k, "w2")
		before := f.stat(k)
		f.wantErr(f.appendErr(k, journal.AppendCond{Token: old.Token, After: 1}, batch(f.rec("r2", hello))), journal.ErrFenced)
		f.wantErr(f.renewErr(k, old.Token), journal.ErrFenced)
		f.wantErr(f.s.Release(f.Context(), k, old.Token, time.Time{}), journal.ErrFenced)
		f.noWrite(k, before, 0)
		if before.Holder != "w2" {
			f.Fatalf("holder %q", before.Holder)
		}
		f.appendOK(k, journal.AppendCond{Token: cur.Token, After: 1}, batch(f.rec("r2", hello)))
	})
	f.check("expired_no_claim", func(f *fx) {
		k, _ := f.create("s1")
		l := f.claim(k, "w1")
		f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello)))
		f.clk.Add(leaseTTL)
		before := f.stat(k)
		f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 1}, batch(f.rec("r2", hello))), journal.ErrFenced)
		f.wantErr(f.renewErr(k, l.Token), journal.ErrFenced)
		f.wantErr(f.s.Release(f.Context(), k, l.Token, time.Time{}), journal.ErrFenced)
		f.noWrite(k, before, 0)
	})
}

// row03: an `after` other than the head seq is ErrStaleSeq and writes
// nothing.
func row03(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello)))
	before := f.stat(k)
	for _, after := range []uint64{0, 2, 5} {
		f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: after}, batch(f.rec("r2", hello))), journal.ErrStaleSeq)
	}
	f.noWrite(k, before, 0)
}

// row04: an append repeated after "commit succeeded, reply lost" returns
// the stored seqs and At, even with a stale after and after the lease
// moved on. The same ids with any writer-side field changed (commit,
// head, step, actor, ext, flags, version, rev, phase; kind and attempt are
// row 19's), or a batch that repeats only some ids, is ErrConflict.
func row04(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	b := batch(f.rec("r1", hello), f.rec("r2", hello))
	first, at, err := f.s.Append(f.Context(), k, journal.AppendCond{Token: l.Token}, b)
	if err != nil || !at.Equal(epoch0) {
		f.Fatalf("append: at %v, err %v; want the store clock %v", at, err, epoch0)
	}
	f.clk.Add(5 * time.Second)
	again, at2, err := f.s.Append(f.Context(), k, journal.AppendCond{Token: l.Token}, b)
	if err != nil || fmt.Sprint(first) != fmt.Sprint(again) || !at2.Equal(epoch0) {
		f.Fatalf("repeat: seqs %v at %v err %v; first %v", again, at2, err, first)
	}
	f.clk.Add(leaseTTL + time.Second)
	f.claim(k, "w2")
	if again = f.appendOK(k, journal.AppendCond{Token: l.Token}, b); fmt.Sprint(first) != fmt.Sprint(again) {
		f.Fatalf("repeat after a new claim: seqs %v", again)
	}
	before := f.stat(k)
	if before.HeadSeq != 2 {
		f.Fatalf("head = %d", before.HeadSeq)
	}
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", []byte(`{"text":"other"}`)))), journal.ErrConflict)
	otherHead := f.rec("r2", hello)
	otherHead.Head = json.RawMessage(`{"status":"error"}`)
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token}, batch(otherHead)), journal.ErrConflict)
	for name, mutate := range map[string]func(*journal.Record){
		"step":  func(r *journal.Record) { r.Step = "m2.c1" },
		"actor": func(r *journal.Record) { r.Actor = &journal.Actor{Kind: "worker", ID: "w9"} },
		"ext":   func(r *journal.Record) { r.Ext = map[string]json.RawMessage{"x": json.RawMessage(`1`)} },
		"flags": func(r *journal.Record) { r.Flags = journal.FlagCritical },
		"v":     func(r *journal.Record) { r.V = 2 },
		"rev":   func(r *journal.Record) { r.Rev = 1 },
		"phase": func(r *journal.Record) { r.Phase = "other_phase" },
	} {
		other := f.rec("r2", hello)
		mutate(&other)
		if err := f.appendErr(k, journal.AppendCond{Token: l.Token}, batch(other)); !errors.Is(err, journal.ErrConflict) {
			f.Fatalf("repeat with another %s: err = %v, want ErrConflict", name, err)
		}
	}
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 2}, batch(f.rec("r2", hello), f.rec("r3", hello))), journal.ErrConflict)
	f.noWrite(k, before, 0)
}

// row05: two writers racing one record id: exactly one lands. A zombie
// and the new holder race on two handles; the same batch twice on the
// current token lands once and both calls see the same seqs.
func row05(f *fx) {
	f.check("zombie_and_holder", func(f *fx) {
		k, _ := f.create("s1")
		zombie := f.claim(k, "w1")
		f.clk.Add(leaseTTL + time.Second)
		cur := f.claim(k, "w2")
		z := f.handle()
		zr := f.rec("r1", []byte(`{"text":"zombie"}`))
		cr := f.rec("r1", []byte(`{"text":"current"}`))
		var wg sync.WaitGroup
		errs := make([]error, 2)
		wg.Go(func() { errs[0] = z.appendErr(k, journal.AppendCond{Token: zombie.Token}, batch(zr)) })
		wg.Go(func() { errs[1] = f.appendErr(k, journal.AppendCond{Token: cur.Token}, batch(cr)) })
		wg.Wait()
		if errs[1] != nil {
			f.Fatalf("current holder: %v", errs[1])
		}
		if !errors.Is(errs[0], journal.ErrFenced) && !errors.Is(errs[0], journal.ErrConflict) {
			f.Fatalf("zombie: %v, want ErrFenced or ErrConflict", errs[0])
		}
		if rs := f.read(k, 0, 0); len(rs) != 1 || rs[0].Commit != cr.Commit {
			f.Fatalf("records = %d", len(rs))
		}
	})
	f.check("same_batch_twice", func(f *fx) {
		k, _ := f.create("s1")
		l := f.claim(k, "w1")
		b := batch(f.rec("r1", hello), f.rec("r2", hello))
		hs := []*fx{f, f.handle()}
		out := make([][]uint64, 2)
		errs := make([]error, 2)
		var wg sync.WaitGroup
		for i, h := range hs {
			wg.Go(func() { out[i], _, errs[i] = h.s.Append(h.Context(), k, journal.AppendCond{Token: l.Token}, b) })
		}
		wg.Wait()
		if errs[0] != nil || errs[1] != nil || fmt.Sprint(out[0]) != "[1 2]" || fmt.Sprint(out[1]) != "[1 2]" {
			f.Fatalf("out %v errs %v", out, errs)
		}
		if rs := f.read(k, 0, 0); len(rs) != 2 {
			f.Fatalf("records = %d", len(rs))
		}
	})
}

// row06: Offer works with no lease and under someone else's lease, keeps
// From as stamped, returns the first row as stored for a repeated key
// (its From, Target, Attempt, At and ConsumedBy, whatever the repeat
// carried) and is
// ErrConflict for the same key with another body. A row is consumed once,
// and only together with the batch that names it.
func row06(f *fx) {
	k, _ := f.create("s1")
	a := f.offer(k, "k-a", []byte("a"))
	l := f.claim(k, "w1")
	b, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "tool_result", DedupeKey: "k-b", From: "asg-1",
		Target: "m1.c1", Attempt: 2, Head: json.RawMessage(`{"from":"forged"}`), Payload: []byte("b")})
	if err != nil {
		f.Fatal(err)
	}
	if a.Seq == 0 || b.Seq <= a.Seq || !b.At.Equal(epoch0) {
		f.Fatalf("inbox seqs %d %d, at %v", a.Seq, b.Seq, b.At)
	}
	in := f.inbox(k)
	if len(in) != 2 || in[1].From != "asg-1" || in[1].Target != "m1.c1" || in[1].Attempt != 2 || in[1].Kind != "tool_result" ||
		string(in[1].Head) != `{"from":"forged"}` || string(in[1].Payload) != "b" || in[1].ConsumedBy != 0 {
		f.Fatalf("inbox %+v", in)
	}
	if dup := f.offer(k, "k-a", []byte("a")); dup.Seq != a.Seq {
		f.Fatalf("repeated key gave row %d, want %d", dup.Seq, a.Seq)
	}
	// A repeated key returns the first row as stored: its sender,
	// target, attempt and time, not the repeat's (weft compares the
	// target of the row returned with the one it offered).
	f.clk.Add(time.Second)
	dupB, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "tool_result", DedupeKey: "k-b", From: "asg-2",
		Head: json.RawMessage(`{"from":"forged"}`), Payload: []byte("b")})
	if err != nil {
		f.Fatal(err)
	}
	f.sameRow("repeated key", dupB, in[1])
	_, err = f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "k-a", From: "api", Payload: []byte("other")})
	f.wantErr(err, journal.ErrConflict)
	_, err = f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "k-a", From: "api", Head: json.RawMessage(`{"x":1}`), Payload: []byte("a")})
	f.wantErr(err, journal.ErrConflict)

	// A refused append consumes nothing.
	before := f.stat(k)
	bad := batch(f.rec("r1", hello))
	bad.Consume = []uint64{a.Seq}
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 9}, bad), journal.ErrStaleSeq)
	bad.Consume = []uint64{a.Seq, b.Seq + 100}
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token}, bad), journal.ErrConflict)
	f.noWrite(k, before, 2)

	ok := batch(f.rec("r1", hello))
	ok.Consume = []uint64{a.Seq}
	consumer := f.appendOK(k, journal.AppendCond{Token: l.Token}, ok)
	if in := f.inbox(k); len(in) != 1 || in[0].Seq != b.Seq {
		f.Fatalf("inbox after consume = %+v", in)
	}
	if dup := f.offer(k, "k-a", []byte("a")); dup.Seq != a.Seq || dup.ConsumedBy != consumer[0] {
		f.Fatalf("repeated key after consume: row %d consumed by %d, want row %d consumed by %d", dup.Seq, dup.ConsumedBy, a.Seq, consumer[0])
	} else {
		want := a
		want.ConsumedBy = consumer[0]
		f.sameRow("repeated key after consume", dup, want)
	}
	again := batch(f.rec("r2", hello))
	again.Consume = []uint64{a.Seq}
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 1}, again), journal.ErrConflict)
	if st := f.stat(k); st.HeadSeq != 1 {
		f.Fatalf("head = %d", st.HeadSeq)
	}
}

// row06Copies: the row Offer returns holds its own Head and Payload
// bytes: a caller that reuses its buffers after the call changes neither
// the returned row nor the stored one.
func row06Copies(f *fx) {
	k, _ := f.create("s1")
	head, payload := []byte(`{"a":1}`), []byte("body")
	row, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", Head: head, Payload: payload})
	if err != nil {
		f.Fatal(err)
	}
	copy(head, `{"b":2}`)
	copy(payload, "XXXX")
	if string(row.Head) != `{"a":1}` || string(row.Payload) != "body" {
		f.Fatalf("returned row changed with the caller's buffers: head %s payload %s", row.Head, row.Payload)
	}
	if in := f.inbox(k); len(in) != 1 || string(in[0].Head) != `{"a":1}` || string(in[0].Payload) != "body" {
		f.Fatalf("stored row changed with the caller's buffers: %+v", in)
	}
}

// row07: Release is ErrInboxNotEmpty while any row is unconsumed,
// including one offered after the writer's last Inbox read; a refused
// release keeps the lease. Two handles racing never leave an unconsumed
// row with no lease and no wake.
func row07(f *fx) {
	f.check("sequential", func(f *fx) {
		k, _ := f.create("s1")
		l := f.claim(k, "w1")
		f.offer(k, "k1", []byte("1"))
		f.wantErr(f.s.Release(f.Context(), k, l.Token, time.Time{}), journal.ErrInboxNotEmpty)
		in := f.inbox(k)
		b := batch(f.rec("r1", hello))
		b.Consume = []uint64{in[0].Seq}
		f.offer(k, "k2", []byte("2")) // after the writer's last read
		f.appendOK(k, journal.AppendCond{Token: l.Token}, b)
		f.wantErr(f.s.Release(f.Context(), k, l.Token, time.Time{}), journal.ErrInboxNotEmpty)
		if st := f.stat(k); st.Holder != "w1" || st.WakeAt.IsZero() {
			f.Fatalf("after a refused release: %+v", st)
		}
		in = f.inbox(k)
		b = batch(f.rec("r2", hello))
		b.Consume = []uint64{in[0].Seq}
		f.appendOK(k, journal.AppendCond{Token: l.Token, After: 1}, b)
		if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
			f.Fatal(err)
		}
		if st := f.stat(k); st.Holder != "" {
			f.Fatalf("holder after release %q", st.Holder)
		}
	})
	f.check("two_handles_racing", raceOfferRelease)
}

// raceOfferRelease: one handle offers in a loop; the other runs the
// writer's Inbox -> Append(consume) -> Release loop, and pokes the offerer
// at the risky points so offers land between them. No sleeps. Every loop
// is bounded: a refused release with an empty inbox, or a release with
// rows missing once every offer landed, fails at once.
func raceOfferRelease(f *fx) {
	so, sw := f, f.handle()
	k, _ := so.create("s1")
	const n = 50
	tick := make(chan struct{}, 1)
	poke := func() {
		select {
		case tick <- struct{}{}:
		default:
		}
	}
	done := make(chan error, 1)
	go func() {
		for i := range n {
			<-tick
			if _, err := so.s.Offer(so.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("k", i), Payload: []byte{byte(i)}}); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	consumed, recs := 0, 0
	offersDone := false
	for !offersDone || consumed < n {
		if !offersDone {
			select {
			case err := <-done:
				if err != nil {
					f.Fatal(err)
				}
				offersDone = true
			default:
			}
		}
		l, err := sw.s.Claim(f.Context(), k, "w", time.Hour, anyReader)
		if err != nil {
			f.Fatal(err)
		}
		head := l.HeadSeq
		for {
			in := sw.inbox(k)
			poke()
			if len(in) > 0 {
				recs++
				b := batch(f.rec(fmt.Sprint("r", recs), hello))
				for _, r := range in {
					b.Consume = append(b.Consume, r.Seq)
				}
				seqs := sw.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, b)
				head = seqs[len(seqs)-1]
				consumed += len(in)
			}
			poke()
			err := sw.s.Release(f.Context(), k, l.Token, time.Time{})
			if err == nil {
				break
			}
			if !errors.Is(err, journal.ErrInboxNotEmpty) {
				f.Fatal(err)
			}
			// Only this loop consumes, so the row the release saw is still there.
			if len(sw.inbox(k)) == 0 {
				f.Fatalf("Release is ErrInboxNotEmpty with an empty inbox (%d of %d rows consumed)", consumed, n)
			}
		}
		if offersDone && consumed < n {
			f.Fatalf("released with %d of %d offered rows consumed and none unconsumed", consumed, n)
		}
		// Inbox first, then Stat: a row seen means its wake is already set.
		in := sw.inbox(k)
		if st := sw.stat(k); len(in) > 0 && st.Holder == "" && st.WakeAt.IsZero() {
			f.Fatalf("lost wakeup: %d unconsumed rows, no lease, no wake", len(in))
		}
	}
	st := sw.stat(k)
	if in := sw.inbox(k); len(in) != 0 || consumed != n || st.Holder != "" || !st.WakeAt.IsZero() {
		f.Fatalf("end: %d unconsumed, consumed %d, holder %q, wake %v", len(in), consumed, st.Holder, st.WakeAt)
	}
}

// row08: lease expiry follows the store clock. No method takes a client
// time, so a client whose clock is an hour ahead changes nothing: Claim is
// ErrLeaseHeld for everyone, the same holder included, until the store
// clock passes the lease; Renew answers in store time.
func row08(f *fx) {
	k, _ := f.create("s1")
	a := f.claim(k, "w1")
	if !a.Now.Equal(epoch0) {
		f.Fatalf("lease now %v, store clock %v", a.Now, epoch0)
	}
	if st := f.stat(k); !st.LeaseUntil.Equal(epoch0.Add(leaseTTL)) || st.Holder != "w1" || st.Epoch != a.Epoch {
		f.Fatalf("stat %+v", st)
	}
	f.clk.Add(leaseTTL - time.Millisecond)
	before := f.stat(k)
	for _, holder := range []string{"w2", "w1"} {
		_, err := f.s.Claim(f.Context(), k, holder, leaseTTL, anyReader)
		f.wantErr(err, journal.ErrLeaseHeld)
	}
	f.noWrite(k, before, 0)
	now, until, err := f.s.Renew(f.Context(), k, a.Token, leaseTTL)
	if err != nil {
		f.Fatal(err)
	}
	if want := f.clk.Now(); !now.Equal(want) || !until.Equal(want.Add(leaseTTL)) {
		f.Fatalf("renew gave now %v until %v; store clock %v", now, until, want)
	}
	f.clk.Add(leaseTTL - time.Millisecond)
	_, err = f.s.Claim(f.Context(), k, "w2", leaseTTL, anyReader)
	f.wantErr(err, journal.ErrLeaseHeld)
	f.clk.Add(time.Millisecond)
	f.wantErr(f.renewErr(k, a.Token), journal.ErrFenced)
	if b := f.claim(k, "w2"); b.Epoch <= a.Epoch {
		f.Fatalf("new epoch %d after %d", b.Epoch, a.Epoch)
	}
}

// row08SubMS: a store clock between milliseconds is truncated to the
// millisecond before any time rule uses it, so a lease ends at the
// canonical now plus ttl, truncated: now T+0.9ms and ttl 1.5ms give
// T+1ms on every store, from Claim and from Renew.
func row08SubMS(f *fx) {
	k, _ := f.create("s1")
	f.clk.Add(900 * time.Microsecond)
	const ttl = 1500 * time.Microsecond
	want := epoch0.Add(time.Millisecond)
	l, err := f.s.Claim(f.Context(), k, "w1", ttl, anyReader)
	if err != nil {
		f.Fatal(err)
	}
	if !l.Now.Equal(epoch0) {
		f.Fatalf("lease now %v, want %v", l.Now, epoch0)
	}
	if st := f.stat(k); !st.LeaseUntil.Equal(want) {
		f.Fatalf("claimed lease until %v, want %v", st.LeaseUntil, want)
	}
	now, until, err := f.s.Renew(f.Context(), k, l.Token, ttl)
	if err != nil {
		f.Fatal(err)
	}
	if !now.Equal(epoch0) || !until.Equal(want) {
		f.Fatalf("renew gave now %v until %v, want %v and %v", now, until, epoch0, want)
	}
	if st := f.stat(k); !st.LeaseUntil.Equal(want) {
		f.Fatalf("renewed lease until %v, want %v", st.LeaseUntil, want)
	}
}

// row09: a zombie's append is refused (ErrFenced); its Offer of a late
// answer, from its own handle, is accepted.
func row09(f *fx) {
	k, _ := f.create("s1")
	zombie := f.claim(k, "w1")
	f.clk.Add(leaseTTL + time.Second)
	f.claim(k, "w2")
	z := f.handle()
	f.wantErr(z.appendErr(k, journal.AppendCond{Token: zombie.Token}, batch(f.rec("r1", hello))), journal.ErrFenced)
	late, err := z.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "tool_result", DedupeKey: "late:m1.c1:1", From: "w1", Target: "m1.c1", Attempt: 1, Payload: hello})
	if err != nil {
		f.Fatal(err)
	}
	in := f.inbox(k)
	if len(in) != 1 || in[0].Seq != late.Seq || in[0].From != "w1" || in[0].Target != "m1.c1" || in[0].Attempt != 1 {
		f.Fatalf("inbox %+v", in)
	}
	if st := f.stat(k); st.HeadSeq != 0 || st.Holder != "w2" {
		f.Fatalf("stat %+v", st)
	}
}

// row10: random payload bytes, an unknown codec and an erased payload
// round-trip unchanged.
func row10(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	rng := rand.New(rand.NewPCG(10, 20))
	var want []journal.PayloadRef
	var b journal.Batch
	for i, n := range []int{1, 255, 4096} {
		p := make([]byte, n)
		for j := range p {
			p[j] = byte(rng.Uint32())
		}
		r := f.rec(fmt.Sprint("r", i+1), p)
		r.Payload.Codec, r.Payload.KeyRef, r.Payload.Blob = "zstd+aead/x9", "dk"+strconv.Itoa(i), "blob"+strconv.Itoa(i)
		b.Records = append(b.Records, r)
		want = append(want, r.Payload)
	}
	erased := f.rec("r4", hello)
	erased.Payload = journal.PayloadRef{State: journal.PayloadErased, Codec: "unknown-codec", Size: int64(len(hello))}
	b.Records = append(b.Records, erased)
	want = append(want, erased.Payload)
	f.appendOK(k, journal.AppendCond{Token: l.Token}, b)
	for _, h := range []*fx{f, f.handle()} {
		for i, r := range h.read(k, 0, 0) {
			got, w := r.Payload, want[i]
			if !bytes.Equal(got.Inline, w.Inline) || got.State != w.State || got.Codec != w.Codec ||
				got.KeyRef != w.KeyRef || got.Size != w.Size || got.Blob != w.Blob || r.Commit != b.Records[i].Commit {
				f.Fatalf("seq %d payload %+v, want %+v", r.Seq, got, w)
			}
		}
	}
}

// row11: an unknown kind, version, phase, head and ext round-trip;
// min_reader only rises and Stat shows it; Claim is ErrSessionTooNew only
// when min_reader is above the reader range's Hi, and a refused claim
// changes nothing; a fresh session (min_reader 0) is claimable by any
// reader range.
func row11(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	r := f.rec("r1", hello)
	r.Kind, r.V, r.Phase, r.Flags = "x.future", 7, "someday", journal.FlagCritical|1<<9
	r.Head = json.RawMessage(`{"z":1,"a":[true,null]}`)
	r.Ext = map[string]json.RawMessage{"later": json.RawMessage(`{"q":2}`)}
	b := batch(r)
	b.MinReader = 3
	f.appendOK(k, journal.AppendCond{Token: l.Token}, b)
	got := f.read(k, 0, 0)[0]
	if got.Kind != "x.future" || got.V != 7 || got.Phase != "someday" || got.Flags != journal.FlagCritical|1<<9 ||
		string(got.Head) != `{"a":[true,null],"z":1}` || string(got.Ext["later"]) != `{"q":2}` {
		f.Fatalf("round trip %+v", got.Record)
	}
	if st := f.stat(k); st.MinReader != 3 {
		f.Fatalf("min_reader %d", st.MinReader)
	}
	lower := batch(f.rec("r2", hello))
	lower.MinReader = 2
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 1}, lower)
	if st := f.stat(k); st.MinReader != 3 {
		f.Fatalf("min_reader fell to %d", st.MinReader)
	}
	if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
		f.Fatal(err)
	}
	before := f.stat(k)
	_, err := f.s.Claim(f.Context(), k, "w2", leaseTTL, journal.ReaderRange{Lo: 0, Hi: 2})
	f.wantErr(err, journal.ErrSessionTooNew)
	f.noWrite(k, before, 0)
	// At the top of the range, and below Lo (an older session), it is claimable.
	l2, err := f.s.Claim(f.Context(), k, "w2", leaseTTL, journal.ReaderRange{Lo: 3, Hi: 3})
	if err != nil {
		f.Fatal(err)
	}
	if l2.Header.KeyRef != "salt1" || l2.HeadSeq != 2 {
		f.Fatalf("lease header %+v head %d", l2.Header, l2.HeadSeq)
	}
	if err := f.s.Release(f.Context(), k, l2.Token, time.Time{}); err != nil {
		f.Fatal(err)
	}
	if _, err := f.s.Claim(f.Context(), k, "w3", leaseTTL, journal.ReaderRange{Lo: 4, Hi: 9}); err != nil {
		f.Fatal(err)
	}
	for i, rr := range []journal.ReaderRange{{}, {Lo: 1, Hi: 1}, {Lo: 50, Hi: 60}} {
		k2, _ := f.create(fmt.Sprint("fresh", i))
		if st := f.stat(k2); st.MinReader != 0 {
			f.Fatalf("fresh min_reader %d", st.MinReader)
		}
		if _, err := f.s.Claim(f.Context(), k2, "w", leaseTTL, rr); err != nil {
			f.Fatalf("fresh session, range %+v: %v", rr, err)
		}
	}
}

// row12: a handle opened afterwards, holding no state of its own, sees
// the same records, Stat and inbox: whatever a store keeps in memory is a
// rebuildable cache. The Store has no Projector() or Snapshots() yet; when
// it does, this row also drops them.
func row12(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	b := batch(f.rec("r1", hello), f.rec("r2", hello))
	b.MinReader = 2
	f.appendOK(k, journal.AppendCond{Token: l.Token}, b)
	f.offer(k, "m1", hello)
	f.clk.Add(time.Second)
	g := f.handle()
	if a, b := f.stat(k), g.stat(k); !sameStat(a, b) {
		f.Fatalf("stat %+v, on a new handle %+v", a, b)
	}
	ra, rb := f.read(k, 0, 0), g.read(k, 0, 0)
	if len(ra) != len(rb) {
		f.Fatalf("records %d, on a new handle %d", len(ra), len(rb))
	}
	for i := range ra {
		if !bytes.Equal(ra[i].Envelope, rb[i].Envelope) || !bytes.Equal(ra[i].Payload.Inline, rb[i].Payload.Inline) {
			f.Fatalf("seq %d differs on a new handle", ra[i].Seq)
		}
	}
	if ia, ib := f.inbox(k), g.inbox(k); len(ia) != 1 || len(ib) != 1 || ia[0].Seq != ib[0].Seq || !ia[0].At.Equal(ib[0].At) {
		f.Fatalf("inbox %+v, on a new handle %+v", ia, ib)
	}
}

// row13: Create of a taken key is ErrExists; delete-then-recreate gives a
// new Gen and an empty journal and inbox, Read returns only the new
// session's records, Stat of the deleted session is
// ErrNotFound, and every fenced call with an old token is ErrFenced, even
// once the new gen has reached the same epoch, and even when the new
// session's header carries the deleted one's Gen (a re-import): the token
// names the create, not the header.
func row13(f *fx) {
	f.check("same_header_gen", func(f *fx) {
		h := f.header("s1")
		h.Gen = "g"
		k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
		if _, err := f.s.Create(f.Context(), h); err != nil {
			f.Fatal(err)
		}
		zombie := f.claim(k, "w1")
		if err := f.s.Delete(f.Context(), k); err != nil {
			f.Fatal(err)
		}
		if _, err := f.s.Create(f.Context(), h); err != nil {
			f.Fatal(err)
		}
		cur := f.claim(k, "w2")
		if cur.Epoch != zombie.Epoch || cur.Header.Gen != "g" {
			f.Fatalf("recreated: epoch %d gen %q, want epoch %d gen g", cur.Epoch, cur.Header.Gen, zombie.Epoch)
		}
		f.wantErr(f.appendErr(k, journal.AppendCond{Token: zombie.Token}, batch(f.rec("r1", hello))), journal.ErrFenced)
		f.wantErr(f.renewErr(k, zombie.Token), journal.ErrFenced)
		f.wantErr(f.s.Release(f.Context(), k, zombie.Token, time.Time{}), journal.ErrFenced)
		f.appendOK(k, journal.AppendCond{Token: cur.Token}, batch(f.rec("r1", hello)))
	})
	k, h1 := f.create("s1")
	_, err := f.s.Create(f.Context(), f.header("s1"))
	f.wantErr(err, journal.ErrExists)
	old := f.claim(k, "w1")
	f.appendOK(k, journal.AppendCond{Token: old.Token}, batch(f.rec("r1", hello)))
	f.offer(k, "m1", hello)
	if err := f.s.Delete(f.Context(), k); err != nil {
		f.Fatal(err)
	}
	_, err = f.s.Stat(f.Context(), k)
	f.wantErr(err, journal.ErrNotFound)
	_, h2 := f.create("s1")
	if h2.Gen == "" || h2.Gen == h1.Gen {
		f.Fatalf("gen %q -> %q", h1.Gen, h2.Gen)
	}
	if rs := f.read(k, 0, 0); len(rs) != 0 {
		f.Fatalf("recreated session has %d records", len(rs))
	}
	if in := f.inbox(k); len(in) != 0 {
		f.Fatalf("recreated session has %d inbox rows", len(in))
	}
	cur := f.claim(k, "w2")
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: old.Token}, batch(f.rec("r9", hello))), journal.ErrFenced)
	f.wantErr(f.renewErr(k, old.Token), journal.ErrFenced)
	f.wantErr(f.s.Release(f.Context(), k, old.Token, time.Time{}), journal.ErrFenced)
	f.appendOK(k, journal.AppendCond{Token: cur.Token}, batch(f.rec("r9", hello)))
	if rs := f.read(k, 0, 0); len(rs) != 1 || rs[0].Seq != 1 || rs[0].ID != "r9" {
		f.Fatalf("recreated session reads %d records, want only its own r9 at seq 1", len(rs))
	}
}

// row14: export to the canonical jsonl form, Import into another store
// and export again gives the same bytes: the header, every envelope (seq,
// epoch, at and prev included) and every payload with its blob address
// (J16). The copy's head, head hash and min_reader are the source's, its
// epoch counter resumes above the highest imported epoch, and a writer
// continues the chain. Import refuses a broken chain, a gap in seq, a
// repeated record id, a header with no gen, an epoch of 0 or one below
// an earlier record's, a record with no at, a taken key and a
// non-canonical envelope, each with its typed error, and a refused import
// leaves nothing.
func row14(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	key, err := journal.MintKey(commitSalt, "m1.c1", 0)
	if err != nil {
		f.Fatal(err)
	}
	intent := f.rec("m1.c1/intent/0/1", []byte(`{"amount":7}`))
	intent.Phase = journal.PhaseIntent
	intent.Attempt = 1
	intent.Head = json.RawMessage(`{"class":"keyed","key":"` + key + `","key_scheme":"` + journal.KeySchemeK1 + `","ttl_ms":5000}`)
	intent.Payload.Blob = "blob-1"
	f.appendOK(k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{intent}, MinReader: 3})
	f.clk.Add(leaseTTL + time.Second)
	l = f.claim(k, "w2")
	erased := f.rec("r4", hello)
	erased.Payload = journal.PayloadRef{State: journal.PayloadErased, Codec: "unknown-codec", Size: 16}
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 1}, batch(f.rec("m1.c1/result/0/1", hello), f.rec("r3", []byte{0, 255}), erased))
	src := f.stat(k)

	first := f.export(f.s, k)
	g := f.fresh()
	x, err := journal.ReadExport(bytes.NewReader(first))
	if err != nil {
		f.Fatal(err)
	}
	g.clk.Add(time.Hour)
	if _, err := g.s.Import(f.Context(), x); err != nil {
		f.Fatal(err)
	}
	if again := f.export(g.s, k); !bytes.Equal(again, first) {
		f.Fatalf("export -> import -> export changed the bytes:\n%s\n%s", first, again)
	}
	st := g.stat(k)
	if st.HeadSeq != 4 || st.HeadHash != src.HeadHash || st.MinReader != 3 || st.Epoch != src.Epoch || st.Gen != src.Gen ||
		st.Holder != "" || !st.WakeAt.IsZero() {
		f.Fatalf("imported stat %+v, source %+v", st, src)
	}
	gl := g.claim(k, "w3")
	if gl.Epoch != src.Epoch+1 || gl.HeadSeq != 4 || gl.HeadHash != src.HeadHash {
		f.Fatalf("claim on the copy: epoch %d head %d %s, want epoch %d head 4 %s", gl.Epoch, gl.HeadSeq, gl.HeadHash, src.Epoch+1, src.HeadHash)
	}
	g.appendOK(k, journal.AppendCond{Token: gl.Token, After: 4}, batch(f.rec("r5", hello)))
	if rs := g.read(k, 4, 0); len(rs) != 1 || rs[0].Prev != src.HeadHash {
		f.Fatalf("the copy's next record does not continue the chain: %+v", rs)
	}

	refuse := func(name string, want error, mutate func(*journal.Exported)) {
		f.check(name, func(f *fx) {
			y := journal.Exported{Header: x.Header, MinReader: x.MinReader, Records: slices.Clone(x.Records)}
			mutate(&y)
			_, err := f.s.Import(f.Context(), y)
			f.wantErr(err, want)
			_, err = f.s.Stat(f.Context(), k)
			f.wantErr(err, journal.ErrNotFound)
		})
	}
	third, err := journal.DecodeEnvelope(x.Records[2].Envelope)
	if err != nil {
		f.Fatal(err)
	}
	refuse("broken_chain", journal.ErrCorrupt, func(y *journal.Exported) {
		y.Records[2].Envelope = bytes.Replace(y.Records[2].Envelope, []byte(third.Prev), []byte(src.HeadHash), 1)
	})
	refuse("seq_gap", journal.ErrCorrupt, func(y *journal.Exported) { y.Records = append(y.Records[:1], y.Records[2:]...) })
	refuse("not_from_one", journal.ErrCorrupt, func(y *journal.Exported) { y.Records = y.Records[1:] })
	refuse("first_prev", journal.ErrCorrupt, func(y *journal.Exported) {
		y.Header = bytes.Replace(y.Header, []byte(`"salt1"`), []byte(`"salt2"`), 1)
	})
	refuse("not_canonical", journal.ErrNotCanonical, func(y *journal.Exported) {
		y.Records[3].Envelope = append([]byte(" "), y.Records[3].Envelope...)
	})
	refuse("bad_header", journal.ErrFormat, func(y *journal.Exported) {
		y.Header = bytes.Replace(y.Header, []byte(`"format":8`), []byte(`"format":9`), 1)
	})
	// Another format is a *FormatError whatever else the header holds:
	// a format-7 header with a field format 8 does not
	// know, and a weft 0.25 thread header, which names no format.
	for name, hb := range map[string]string{
		"format_7_shape": `{"format":7,"id":"s1","old_field":1}`,
		"thread_header":  `{"type":"session","weft":1,"id":"support:ticket-42","created":"2026-11-01T10:00:00.123456789Z","meta":{"title":"t"}}`,
	} {
		f.check(name, func(f *fx) {
			_, err := f.s.Import(f.Context(), journal.Exported{Header: []byte(hb), Records: x.Records})
			if fe := (*journal.FormatError)(nil); !errors.As(err, &fe) {
				f.Fatalf("err = %v, want *FormatError", err)
			}
		})
	}
	refuse("over_cap", journal.ErrCap, func(y *journal.Exported) {
		y.Records[3].Payload.Inline = bytes.Repeat([]byte("y"), journal.MaxInlineBytes+1)
	})
	// rechain re-encodes y's records after edit changes record i, each
	// prev set to the chain from y's header, so only the edit is wrong.
	rechain := func(y *journal.Exported, edit func(i int, r *journal.Record)) {
		prev := journal.ChainHash(y.Header)
		for i := range y.Records {
			r, err := journal.DecodeEnvelope(y.Records[i].Envelope)
			if err != nil {
				f.Fatal(err)
			}
			edit(i, &r)
			r.Prev = prev
			if y.Records[i].Envelope, err = journal.CanonicalEnvelope(r); err != nil {
				f.Fatal(err)
			}
			prev = journal.ChainHash(y.Records[i].Envelope)
		}
	}
	refuse("repeated_id", journal.ErrCorrupt, func(y *journal.Exported) {
		rechain(y, func(i int, r *journal.Record) {
			if i == 3 {
				r.ID = "r3"
			}
		})
	})
	// Histories Append never writes: an epoch of 0, epochs that go down
	// in seq order, a record with no at.
	refuse("epoch_zero", journal.ErrCorrupt, func(y *journal.Exported) {
		rechain(y, func(i int, r *journal.Record) {
			if i == 0 {
				r.Epoch = 0
			}
		})
	})
	refuse("epoch_down", journal.ErrCorrupt, func(y *journal.Exported) {
		rechain(y, func(i int, r *journal.Record) {
			if i == 0 {
				r.Epoch = 5
			}
		})
	})
	refuse("no_at", journal.ErrCorrupt, func(y *journal.Exported) {
		rechain(y, func(i int, r *journal.Record) {
			if i == 1 {
				r.At = time.Time{}
			}
		})
	})
	refuse("no_gen", journal.ErrCorrupt, func(y *journal.Exported) {
		h, err := journal.DecodeHeader(y.Header)
		if err != nil {
			f.Fatal(err)
		}
		h.Gen = ""
		if y.Header, err = journal.CanonicalHeader(h); err != nil {
			f.Fatal(err)
		}
		rechain(y, func(int, *journal.Record) {})
	})
	f.check("taken", func(f *fx) {
		f.create("s1")
		_, err := f.s.Import(f.Context(), x)
		f.wantErr(err, journal.ErrExists)
		if rs := f.read(k, 0, 0); len(rs) != 0 {
			f.Fatalf("the taken session changed: %d records", len(rs))
		}
	})
}

// export returns session k of s in the canonical export form.
func (f *fx) export(s journal.Store, k journal.SessionKey) []byte {
	f.Helper()
	var b bytes.Buffer
	if err := journal.Export(f.Context(), s, k, &b); err != nil {
		f.Fatal(err)
	}
	return b.Bytes()
}

// row15: size caps return typed errors (*CapError matching ErrCap),
// never partial writes: each over-cap record rides behind a valid one in
// the same batch, and the session is unchanged after; a payload string
// field (state, codec, key_ref, blob) is capped at MaxOfferFieldBytes.
// The value at a cap is accepted, and a record at every cap exports and
// re-imports to the same bytes. The offer caps are row 20's. The segment and consumed
// offer caps are CheckSessionCaps's, which each store's own test runs.
func row15(f *fx) {
	over := func(name string, c journal.Cap, mutate func(*journal.Record)) {
		f.check(name, func(f *fx) {
			k, _ := f.create("s1")
			l := f.claim(k, "w1")
			before := f.stat(k)
			bad := f.rec("r2", hello)
			mutate(&bad)
			f.wantCap(f.appendErr(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello), bad)), c)
			f.noWrite(k, before, 0)
			f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello)))
		})
	}
	pad := func(n int) string { return strings.Repeat("x", n) }
	over("head_bytes", journal.CapHeadBytes, func(r *journal.Record) {
		r.Head = json.RawMessage(`{"pad":"` + pad(journal.MaxHeadBytes) + `"}`)
	})
	over("envelope_bytes", journal.CapEnvelopeBytes, func(r *journal.Record) {
		r.Ext = map[string]json.RawMessage{"pad": json.RawMessage(`"` + pad(journal.MaxEnvelopeBytes) + `"`)}
	})
	over("inline_bytes", journal.CapInlineBytes, func(r *journal.Record) {
		r.Payload.Inline = bytes.Repeat([]byte("y"), journal.MaxInlineBytes+1)
	})
	over("record_id_bytes", journal.CapRecordIDBytes, func(r *journal.Record) { r.ID = pad(journal.MaxRecordIDBytes + 1) })
	over("step_id_bytes", journal.CapStepIDBytes, func(r *journal.Record) { r.Step = pad(journal.MaxStepIDBytes + 1) })
	over("payload_state_bytes", journal.CapOfferFieldBytes, func(r *journal.Record) { r.Payload.State = pad(journal.MaxOfferFieldBytes + 1) })
	over("payload_codec_bytes", journal.CapOfferFieldBytes, func(r *journal.Record) { r.Payload.Codec = pad(journal.MaxOfferFieldBytes + 1) })
	over("payload_key_ref_bytes", journal.CapOfferFieldBytes, func(r *journal.Record) { r.Payload.KeyRef = pad(journal.MaxOfferFieldBytes + 1) })
	over("payload_blob_bytes", journal.CapOfferFieldBytes, func(r *journal.Record) { r.Payload.Blob = pad(journal.MaxOfferFieldBytes + 1) })
	f.check("at_limits", func(f *fx) {
		k, _ := f.create(pad(journal.MaxSessionIDBytes))
		l := f.claim(k, "w1")
		r := f.rec(pad(journal.MaxRecordIDBytes), bytes.Repeat([]byte("y"), journal.MaxInlineBytes))
		r.Step = pad(journal.MaxStepIDBytes)
		head := `{"pad":"` + pad(journal.MaxHeadBytes-len(`{"pad":""}`)) + `"}`
		r.Head = json.RawMessage(head)
		// Each payload string field at its cap, every byte one that
		// escapes to six, and the envelope padded through ext to exactly
		// MaxEnvelopeBytes once the store seals it.
		ctl := strings.Repeat("\x01", journal.MaxOfferFieldBytes)
		r.Payload.State, r.Payload.Codec, r.Payload.KeyRef, r.Payload.Blob = ctl, ctl, ctl, ctl
		envLen := func(r journal.Record) int {
			r.Seq, r.Epoch, r.At, r.Prev, r.End = 1, l.Epoch, f.clk.Now(), l.HeadHash, true
			env, err := journal.CanonicalEnvelope(r)
			if err != nil {
				f.Fatal(err)
			}
			return len(env)
		}
		r.Ext = map[string]json.RawMessage{"pad": json.RawMessage(`""`)}
		r.Ext["pad"] = json.RawMessage(`"` + pad(journal.MaxEnvelopeBytes-envLen(r)) + `"`)
		f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(r))
		got := f.read(k, 0, 0)[0]
		if len(got.Head) != journal.MaxHeadBytes || len(got.Payload.Inline) != journal.MaxInlineBytes ||
			len(got.Envelope) != journal.MaxEnvelopeBytes || got.Payload.Blob != ctl {
			f.Fatalf("head %d bytes, inline %d bytes, envelope %d bytes", len(got.Head), len(got.Payload.Inline), len(got.Envelope))
		}
		// A record at every cap exports, and the export imports into
		// another store and exports to the same bytes.
		first := f.export(f.s, k)
		x, err := journal.ReadExport(bytes.NewReader(first))
		if err != nil {
			f.Fatal(err)
		}
		g := f.fresh()
		if _, err := g.s.Import(f.Context(), x); err != nil {
			f.Fatal(err)
		}
		if again := f.export(g.s, k); !bytes.Equal(again, first) {
			f.Fatal("a record at every cap changed through export, import, export")
		}
	})
	f.check("header_ids", func(f *fx) {
		h := f.header(pad(journal.MaxSessionIDBytes + 1))
		_, err := f.s.Create(f.Context(), h)
		f.wantCap(err, journal.CapSessionIDBytes)
		h = f.header("s1")
		h.Namespace = pad(journal.MaxNamespaceBytes + 1)
		_, err = f.s.Create(f.Context(), h)
		f.wantCap(err, journal.CapNamespaceBytes)
		if hs, err := f.s.List(f.Context(), journal.ListQuery{Namespace: h.Namespace}); err != nil || len(hs) != 0 {
			f.Fatalf("refused creates left %d sessions (%v)", len(hs), err)
		}
	})
	f.check("inbox_depth", func(f *fx) {
		k, _ := f.create("s1")
		for i := range journal.MaxInboxDepth {
			f.offer(k, fmt.Sprint("m", i), nil)
		}
		before := f.stat(k)
		_, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "over", From: "api"})
		f.wantCap(err, journal.CapInboxDepth)
		f.noWrite(k, before, journal.MaxInboxDepth)
		// A repeat of a stored key is not a new row.
		f.offer(k, "m0", nil)
		l := f.claim(k, "w1")
		b := batch(f.rec("r1", hello))
		b.Consume = []uint64{f.inbox(k)[0].Seq}
		f.appendOK(k, journal.AppendCond{Token: l.Token}, b)
		f.offer(k, "over", nil)
	})
}

// CheckSessionCaps checks, on store s, the two session caps of row 15 the
// Suite leaves out because reaching them through the interface takes
// 50,000 calls: MaxSegmentRecords (Append) and MaxConsumedOffers (Offer).
// fill sets session k, behind the interface, to hold records records and
// to have been offered offers rows, all consumed; the store's own test
// passes it. The value at each cap is accepted; the next is a *CapError
// that writes nothing.
func CheckSessionCaps(t *testing.T, s journal.Store, fill func(t *testing.T, k journal.SessionKey, records, offers int)) {
	t.Helper()
	t.Run("segment_records", func(t *testing.T) {
		f := &fx{T: t, s: s}
		k, _ := f.create("segment")
		l := f.claim(k, "w1")
		head := uint64(journal.MaxSegmentRecords - 1)
		fill(t, k, int(head), 0)
		f.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, batch(f.rec("last", nil)))
		before := f.stat(k)
		f.wantCap(f.appendErr(k, journal.AppendCond{Token: l.Token, After: head + 1}, batch(f.rec("over", nil))), journal.CapSegmentRecords)
		f.noWrite(k, before, 0)
	})
	t.Run("consumed_offers", func(t *testing.T) {
		f := &fx{T: t, s: s}
		k, _ := f.create("offers")
		fill(t, k, 0, journal.MaxConsumedOffers-1)
		f.offer(k, "last", nil)
		before := f.stat(k)
		_, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "over", From: "api"})
		f.wantCap(err, journal.CapConsumedOffers)
		f.noWrite(k, before, 1)
	})
}

// offerRoom: Offer refuses a new row once the session's segment has no
// room left to consume it (journal.CheckOfferRoom): the room left, after
// the head, the writer's reserve and the room each unconsumed row holds,
// must be journal.OfferRoom of the row's kind (a decision
// DecisionRecords, a message or a steer one more than TurnRecords, a
// branch two, any other kind one record), and one record more for any
// row but a cancel of the open turn (the writer's last Batch.OpenTurn):
// the last record is that cancel's, and a cancel naming another turn or
// none needs it left like any row. The refusal is a segment_records
// *CapError that stores nothing; a repeated key adds no row and is
// accepted even then; a consumed row's hold is freed. The segment is
// filled to the cap journal.CapSegmentRecords.Limit reports, the one the
// store checks (MaxSegmentRecords).
func offerRoom(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	const room = 12
	head := uint64(journal.CapSegmentRecords.Limit() - room)
	fill := batch(fillRecs(f, int(head))...)
	fill.OpenTurn = "t1"
	f.appendOK(k, journal.AppendCond{Token: l.Token}, fill)
	offer := func(kind, key string) error {
		m := journal.InboxMsg{Kind: kind, DedupeKey: key, From: "api"}
		if kind == journal.OfferCancel {
			m.Target = "t1"
		}
		_, err := f.s.Offer(f.Context(), k, m)
		return err
	}
	refused := func(kind, key string, open int) {
		f.Helper()
		before := f.stat(k)
		f.wantCap(offer(kind, key), journal.CapSegmentRecords)
		f.noWrite(k, before, open)
	}
	accepted := func(kind, key string) {
		f.Helper()
		if err := offer(kind, key); err != nil {
			f.Fatalf("offer %s %s: %v", kind, key, err)
		}
	}
	stray := func(target, key string, open int) {
		f.Helper()
		before := f.stat(k)
		_, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: journal.OfferCancel, DedupeKey: key, From: "api", Target: target})
		f.wantCap(err, journal.CapSegmentRecords)
		f.noWrite(k, before, open)
	}
	accepted(journal.OfferMessage, "m1")    // 12 left, holds 4
	accepted(journal.OfferDecision, "d1")   // 8 left, holds 7
	refused(journal.OfferDecision, "d2", 2) // 1 left: a cancel's
	refused(journal.OfferMessage, "m2", 2)
	refused(journal.OfferSteer, "s1", 2)
	refused(journal.OfferBranch, "b1", 2)
	stray("t2", "x1", 2)                // a cancel of another turn
	stray("", "x2", 2)                  // or of none
	accepted(journal.OfferCancel, "c1") // the open turn's: holds 1, none left
	refused(journal.OfferCancel, "c2", 3)
	refused("tool_result", "r2", 3)
	accepted(journal.OfferMessage, "m1") // a repeat adds no row
	// Consuming m1 writes one record and frees its 4: 3 left.
	b := batch(f.rec("consume", nil))
	b.Consume, b.OpenTurn = []uint64{f.inbox(k)[0].Seq}, "t1"
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, b)
	refused(journal.OfferMessage, "m3", 2)
	accepted(journal.OfferBranch, "b2") // 1 left
	refused("tool_result", "r3", 3)
	accepted(journal.OfferCancel, "c3")
}

// fillRecs is n filler records.
func fillRecs(f *fx, n int) []journal.Record {
	recs := make([]journal.Record, n)
	for i := range recs {
		recs[i] = f.rec(fmt.Sprint("fill", i), nil)
	}
	return recs
}

// reserve: the store keeps each batch's Reserve and OpenTurn with the
// session (Stat, the export's create line, Import; an OpenTurn over
// MaxOfferFieldBytes is a *CapError) and judges by them
// (journal.Room): an offer needs room beyond the head, the reserve and
// the unconsumed rows; an append that raises their sum past
// MaxSegmentRecords is a segment_records *CapError that stores nothing,
// while one that spends the reserve or a consumed row's room is taken
// however full the segment; a negative Reserve is ErrBadRecord. The
// segment is filled as offerRoom fills it.
func reserve(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	head := uint64(journal.CapSegmentRecords.Limit() - 12)
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(fillRecs(f, int(head))...))
	held := func(n int64, recs ...journal.Record) journal.Batch {
		b := batch(recs...)
		b.Reserve, b.OpenTurn = n, "t1"
		return b
	}
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, held(5, f.rec("open", nil))) // 11 left, 5 held: 6
	head++
	if st := f.stat(k); st.Reserve != 5 || st.OpenTurn != "t1" {
		f.Fatalf("stat reserve %d, open turn %q; want 5, t1", st.Reserve, st.OpenTurn)
	}
	offer := func(kind, key string) error {
		_, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: kind, DedupeKey: key, From: "api"})
		return err
	}
	if err := offer(journal.OfferMessage, "m1"); err != nil { // holds 4: 2 left
		f.Fatal(err)
	}
	before := f.stat(k)
	f.wantCap(offer(journal.OfferMessage, "m2"), journal.CapSegmentRecords)
	f.noWrite(k, before, 1)
	if err := offer("cancel", "c1"); err != nil { // 1 left
		f.Fatal(err)
	}
	// Growth into the last record left, then past it.
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, held(5, f.rec("grow1", nil)))
	head++
	before = f.stat(k)
	f.wantCap(f.appendErr(k, journal.AppendCond{Token: l.Token, After: head}, held(5, f.rec("grow2", nil))), journal.CapSegmentRecords)
	f.noWrite(k, before, 2)
	// Spending the reserve is taken with no room left.
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, held(4, f.rec("spend", nil)))
	head++
	// Consuming m1 (it holds 4) into a record and a reserve 3 larger.
	b := held(7, f.rec("queue", nil))
	b.Consume = []uint64{f.inbox(k)[0].Seq}
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: head}, b)
	head++
	before = f.stat(k)
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: head}, held(-1, f.rec("negative", nil))), journal.ErrBadRecord)
	f.noWrite(k, before, 1)
	long := held(7, f.rec("long", nil))
	long.OpenTurn = strings.Repeat("t", journal.MaxOfferFieldBytes+1)
	f.wantCap(f.appendErr(k, journal.AppendCond{Token: l.Token, After: head}, long), journal.CapOfferFieldBytes)
	f.noWrite(k, before, 1)
	if st := f.stat(k); st.Reserve != 7 {
		f.Fatalf("stat reserve %d, want 7", st.Reserve)
	}
	// The export carries the reserve and the copy keeps it.
	ex := f.export(f.s, k)
	x, err := journal.ReadExport(bytes.NewReader(ex))
	if err != nil {
		f.Fatal(err)
	}
	if x.Reserve != 7 || x.OpenTurn != "t1" {
		f.Fatalf("export reserve %d, open turn %q; want 7, t1", x.Reserve, x.OpenTurn)
	}
	g := f.fresh()
	if _, err := g.s.Import(f.Context(), x); err != nil {
		f.Fatal(err)
	}
	if st := g.stat(k); st.Reserve != 7 || st.OpenTurn != "t1" {
		f.Fatalf("imported reserve %d, open turn %q; want 7, t1", st.Reserve, st.OpenTurn)
	}
	// The copy holds no inbox: one record left, short of a message's.
	if _, err := g.s.Offer(f.Context(), k, journal.InboxMsg{Kind: journal.OfferMessage, DedupeKey: "m9", From: "api"}); !errors.Is(err, journal.ErrCap) {
		f.Fatalf("message on the copy: %v, want the segment_records cap error", err)
	}
	for _, r := range []int64{-1, journal.CapSegmentRecords.Limit() - int64(head) + 1} {
		y := x
		y.Reserve = r
		h := f.fresh()
		if _, err := h.s.Import(f.Context(), y); err == nil {
			f.Fatalf("import with reserve %d accepted", r)
		}
	}
	y := x
	y.OpenTurn = strings.Repeat("t", journal.MaxOfferFieldBytes+1)
	if _, err := f.fresh().s.Import(f.Context(), y); !errors.Is(err, journal.ErrCap) {
		f.Fatalf("import with an open turn over the cap: %v, want a cap error", err)
	}
}

// row17: envelope and head bytes come back byte-equal, from every handle
// and every read; the envelope is canonical; the head is the canonical
// form of what was written; each Prev is ChainHash of the previous
// record's stored envelope, the first one of the stored header; Stat and
// a new Lease name the last record's hash.
func row17(f *fx) {
	k, h := f.create("s1")
	l := f.claim(k, "w1")
	if hb, err := journal.CanonicalHeader(h); err != nil || l.HeadHash != journal.ChainHash(hb) {
		f.Fatalf("empty journal lease head hash %s (%v)", l.HeadHash, err)
	}
	r3 := f.rec("r3", []byte{0, 1, 2, 255})
	r3.Actor = &journal.Actor{Kind: "worker", ID: "w1"}
	r3.Head = json.RawMessage(`{ "z" : 1, "a" : "é" }`)
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello), f.rec("r2", hello)))
	f.clk.Add(time.Second)
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 2}, batch(r3))
	rs := f.read(k, 0, 0)
	hb, err := journal.CanonicalHeader(h)
	if err != nil {
		f.Fatal(err)
	}
	if rs[0].Prev != journal.ChainHash(hb) {
		f.Fatalf("first prev %s, header hash %s", rs[0].Prev, journal.ChainHash(hb))
	}
	for i, r := range rs {
		re, err := journal.CanonicalEnvelope(r.Record)
		if err != nil || !bytes.Equal(re, r.Envelope) {
			f.Fatalf("seq %d: stored envelope is not the canonical form of its record (%v)", r.Seq, err)
		}
		if r.Epoch != l.Epoch {
			f.Fatalf("seq %d: epoch %d, want %d", r.Seq, r.Epoch, l.Epoch)
		}
		if i > 0 && r.Prev != journal.ChainHash(rs[i-1].Envelope) {
			f.Fatalf("seq %d: prev %s, want %s", r.Seq, r.Prev, journal.ChainHash(rs[i-1].Envelope))
		}
	}
	if !rs[0].At.Equal(epoch0) || !rs[2].At.Equal(epoch0.Add(time.Second)) {
		f.Fatalf("at %v %v", rs[0].At, rs[2].At)
	}
	if string(rs[0].Head) != `{"status":"ok"}` || string(rs[2].Head) != `{"a":"é","z":1}` {
		f.Fatalf("heads %s %s", rs[0].Head, rs[2].Head)
	}
	for _, g := range []*fx{f, f.handle()} {
		again := g.read(k, 0, 0)
		for i := range rs {
			if !bytes.Equal(again[i].Envelope, rs[i].Envelope) || !bytes.Equal(again[i].Head, rs[i].Head) {
				f.Fatalf("seq %d: bytes differ between reads", rs[i].Seq)
			}
		}
	}
	last := journal.ChainHash(rs[2].Envelope)
	if st := f.stat(k); st.HeadHash != last || st.HeadSeq != 3 {
		f.Fatalf("stat head %d %s, want 3 %s", st.HeadSeq, st.HeadHash, last)
	}
	if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
		f.Fatal(err)
	}
	if l2 := f.claim(k, "w2"); l2.HeadHash != last || l2.HeadSeq != 3 {
		f.Fatalf("lease head %d %s, want 3 %s", l2.HeadSeq, l2.HeadHash, last)
	}
}

// row18: Due returns a session whose wake time has come only while no
// lease on it is live on the store clock: a session whose writer died is
// due once its lease lapses. Release sets the next wake: a time, or none.
// A store without the Wakes capability has no Due, and the row does not
// apply.
func row18(f *fx) {
	w := f.s.Wakes()
	if w == nil {
		f.Skip("the store has no Wakes() capability (optional)")
	}
	k, _ := f.create("s1")
	due := func(before time.Time) bool {
		f.Helper()
		ks, err := w.Due(f.Context(), before)
		if err != nil {
			f.Fatal(err)
		}
		for _, x := range ks {
			if x == k {
				return true
			}
		}
		return false
	}
	if due(f.clk.Now()) {
		f.Fatal("a session with no wake is due")
	}
	f.offer(k, "m1", hello)
	if !due(f.clk.Now()) {
		f.Fatal("an offered session with no lease is not due")
	}
	f.claim(k, "w1")
	if due(f.clk.Now()) || due(f.clk.Now().Add(time.Hour)) {
		f.Fatal("due while the lease is live")
	}
	f.clk.Add(leaseTTL - time.Millisecond)
	if due(f.clk.Now()) {
		f.Fatal("due 1 ms before the lease lapses")
	}
	f.clk.Add(time.Millisecond)
	if !due(f.clk.Now()) {
		f.Fatal("not due once the lease lapsed (writer died)")
	}
	b := f.claim(k, "w2")
	if due(f.clk.Now()) {
		f.Fatal("due under the new live lease")
	}
	f.appendOK(k, journal.AppendCond{Token: b.Token}, journal.Batch{Records: []journal.Record{f.rec("r1", hello)}, Consume: []uint64{f.inbox(k)[0].Seq}, Wake: f.clk.Now()})
	if err := f.s.Release(f.Context(), k, b.Token, f.clk.Now()); err != nil {
		f.Fatal(err)
	}
	if !due(f.clk.Now()) {
		f.Fatal("a released session with a wake pending is not due")
	}
	l := f.claim(k, "w3")
	later := f.clk.Now().Add(time.Minute)
	if err := f.s.Release(f.Context(), k, l.Token, later); err != nil {
		f.Fatal(err)
	}
	if st := f.stat(k); due(f.clk.Now()) || !st.WakeAt.Equal(later) {
		f.Fatalf("release with a later wake: wake %v", st.WakeAt)
	}
	if !due(later) {
		f.Fatal("not due at its wake time")
	}
	l = f.claim(k, "w4")
	if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
		f.Fatal(err)
	}
	if st := f.stat(k); !st.WakeAt.IsZero() || due(later.Add(time.Hour)) {
		f.Fatalf("release with no wake left %v", st.WakeAt)
	}
}

// row19: a repeat with the same record id but another kind or attempt is
// ErrConflict, checked before the token: the old writer gets the conflict,
// not a fence.
func row19(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello)))
	f.clk.Add(leaseTTL + time.Second)
	f.claim(k, "w2")
	before := f.stat(k)
	otherKind := f.rec("r1", hello)
	otherKind.Kind = journal.KindModel
	otherAttempt := f.rec("r1", hello)
	otherAttempt.Attempt = 2
	for _, r := range []journal.Record{otherKind, otherAttempt} {
		f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token}, batch(r)), journal.ErrConflict)
	}
	f.noWrite(k, before, 0)
}

// offerHeadCanonical: an offered row's Head, when not empty, must be
// canonical JSON, as a record's head is: any other bytes are
// ErrBadOffer, checked before anything is read, and write nothing. An
// empty Head, and a canonical non-object one, which the writer consumes
// as evidence, are accepted.
func offerHeadCanonical(f *fx) {
	k, _ := f.create("s1")
	before := f.stat(k)
	for _, head := range []string{
		`{"b":1,"a":2}`, `{"a": 1}`, ` {"a":1}`, `{"a":1}` + "\n", `{"a":1.5}`, `{"a":1,"a":1}`, `{"a":"\u0041"}`,
		`{`, `nope`, "{\"a\":\"\xff\"}",
	} {
		_, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", Head: json.RawMessage(head)})
		if !errors.Is(err, journal.ErrBadOffer) {
			f.Fatalf("Offer with head %q: %v, want ErrBadOffer", head, err)
		}
		_, err = f.s.Offer(f.Context(), journal.SessionKey{Namespace: "ns", ID: "missing"},
			journal.InboxMsg{Kind: "message", DedupeKey: "m1", Head: json.RawMessage(head)})
		if !errors.Is(err, journal.ErrBadOffer) {
			f.Fatalf("Offer with head %q to a missing session: %v, want ErrBadOffer first", head, err)
		}
	}
	f.noWrite(k, before, 0)
	for i, head := range []string{``, `{"a":1}`, `"x"`, `{}`} {
		if _, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("ok", i), Head: json.RawMessage(head)}); err != nil {
			f.Fatalf("Offer with head %q: %v", head, err)
		}
	}
}

// row20: Offer refuses a row over its caps (*CapError) or with a missing
// dedupe key or invalid UTF-8 in a string field (ErrBadOffer), writing
// nothing and setting no wake. A row at every cap, and a row the writer
// cannot use, are consumed as evidence in records within the record caps,
// and the writer releases: the session never wedges.
func row20(f *fx) {
	f.check("refused", func(f *fx) {
		k, _ := f.create("s1")
		before := f.stat(k)
		long := strings.Repeat("t", journal.MaxOfferFieldBytes+1)
		for _, c := range []struct {
			m   journal.InboxMsg
			cap journal.Cap
		}{
			{journal.InboxMsg{Kind: "message", DedupeKey: "o1", Payload: bytes.Repeat([]byte("y"), journal.MaxInlineBytes+1)}, journal.CapInlineBytes},
			{journal.InboxMsg{Kind: "message", DedupeKey: "o2", Head: json.RawMessage(`{"pad":"` + strings.Repeat("x", journal.MaxOfferHeadBytes) + `"}`)}, journal.CapOfferHeadBytes},
			{journal.InboxMsg{Kind: long, DedupeKey: "o3"}, journal.CapOfferFieldBytes},
			{journal.InboxMsg{Kind: "message", DedupeKey: long}, journal.CapOfferFieldBytes},
			{journal.InboxMsg{Kind: "message", DedupeKey: "o5", From: long}, journal.CapOfferFieldBytes},
			{journal.InboxMsg{Kind: "message", DedupeKey: "o6", Target: long}, journal.CapOfferFieldBytes},
		} {
			_, err := f.s.Offer(f.Context(), k, c.m)
			f.wantCap(err, c.cap)
		}
		for _, m := range []journal.InboxMsg{
			{Kind: "message"},
			{Kind: "\xff", DedupeKey: "b1"},
			{Kind: "message", DedupeKey: "\xff"},
			{Kind: "message", DedupeKey: "b3", From: "\xff"},
			{Kind: "message", DedupeKey: "b4", Target: "\xff"},
		} {
			_, err := f.s.Offer(f.Context(), k, m)
			f.wantErr(err, journal.ErrBadOffer)
		}
		f.noWrite(k, before, 0)
		if !before.WakeAt.IsZero() {
			f.Fatalf("wake before any offer: %v", before.WakeAt)
		}
	})
	f.check("never_wedges", func(f *fx) {
		k, _ := f.create("s1")
		field := strings.Repeat("f", journal.MaxOfferFieldBytes)
		head := `{"pad":"` + strings.Repeat("x", journal.MaxOfferHeadBytes-len(`{"pad":""}`)) + `"}`
		full := journal.InboxMsg{Kind: field, DedupeKey: field, From: field, Target: field, Attempt: 1<<32 - 1,
			Head: json.RawMessage(head), Payload: bytes.Repeat([]byte{0xff}, journal.MaxInlineBytes)}
		if _, err := f.s.Offer(f.Context(), k, full); err != nil {
			f.Fatalf("a row at every cap: %v", err)
		}
		if _, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "x.unknown", DedupeKey: "junk", From: "api",
			Head: json.RawMessage(`"not an object"`), Payload: []byte{0, 1}}); err != nil {
			f.Fatalf("an unusable row: %v", err)
		}
		l := f.claim(k, "w1")
		in := f.inbox(k)
		if len(in) != 2 {
			f.Fatalf("inbox %d rows", len(in))
		}
		var b journal.Batch
		for _, row := range in {
			r := f.rec(fmt.Sprint("note-", row.Seq), row.Payload)
			r.Kind, r.Step, r.Phase = journal.KindInbox, "", journal.PhaseNote
			r.Head = json.RawMessage(`{"input_id":"` + strconv.FormatUint(row.Seq, 10) + `"}`)
			r.Ext = map[string]json.RawMessage{"row_head": row.Head} // canonical, as Offer checked
			b.Records = append(b.Records, r)
			b.Consume = append(b.Consume, row.Seq)
		}
		f.appendOK(k, journal.AppendCond{Token: l.Token}, b)
		if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
			f.Fatalf("release after consuming every row: %v", err)
		}
		if st := f.stat(k); st.Holder != "" || len(f.inbox(k)) != 0 {
			f.Fatalf("after release: %+v", st)
		}
	})
}

// wakeKept: an Append sets the batch's wake, except that while unconsumed
// rows remain an earlier pending wake (an offer's) is kept. Once the last
// row is consumed by a batch with no wake, no wake is pending.
func wakeKept(f *fx) {
	k, _ := f.create("s1")
	a := f.offer(k, "m1", hello)
	f.clk.Add(time.Second)
	b := f.offer(k, "m2", hello)
	l := f.claim(k, "w1")
	later := f.clk.Now().Add(time.Hour)
	first := journal.Batch{Records: []journal.Record{f.rec("r1", hello)}, Consume: []uint64{a.Seq}, Wake: later}
	f.appendOK(k, journal.AppendCond{Token: l.Token}, first)
	if st := f.stat(k); !st.WakeAt.Equal(b.At) {
		f.Fatalf("wake %v with a row unconsumed, want the pending %v kept over the batch's %v", st.WakeAt, b.At, later)
	}
	last := journal.Batch{Records: []journal.Record{f.rec("r2", hello)}, Consume: []uint64{b.Seq}}
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 1}, last)
	if st := f.stat(k); !st.WakeAt.IsZero() {
		f.Fatalf("wake %v after every row was consumed by a batch with no wake, want none", st.WakeAt)
	}
}

// deepHead: a head at the deepest nesting CanonicalEnvelope accepts is
// accepted by every store and comes back byte-equal from every handle;
// one level deeper is ErrNotCanonical (J16: every store accepts the same
// records).
func deepHead(f *fx) {
	nested := func(n int) json.RawMessage {
		return json.RawMessage(`{"a":` + strings.Repeat("[", n) + strings.Repeat("]", n) + `}`)
	}
	deepest := 0
	for n := 1; n < 1000; n++ {
		r := f.rec("probe", hello)
		r.Head = nested(n)
		if _, err := journal.CanonicalEnvelope(r); err != nil {
			f.wantErr(err, journal.ErrNotCanonical)
			deepest = n - 1
			break
		}
	}
	if deepest == 0 {
		f.Fatal("no nesting depth is refused")
	}
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	r := f.rec("r1", hello)
	r.Head = nested(deepest)
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(r))
	for _, h := range []*fx{f, f.handle()} {
		if got := h.read(k, 0, 0); len(got) != 1 || !bytes.Equal(got[0].Head, r.Head) {
			f.Fatalf("read back %d records, want the head of %d nested arrays", len(got), deepest)
		}
	}
	over := f.rec("r2", hello)
	over.Head = nested(deepest + 1)
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 1}, batch(over)), journal.ErrNotCanonical)
}

// noWake: a wake at or before millisecond 0 of the Unix epoch is no wake,
// as the zero time is, for Release and for Append's batch wake: Stat
// shows none and Due never returns the session. A wake at millisecond 1
// is kept and due.
func noWake(f *fx) {
	k, _ := f.create("s1")
	due := func() bool {
		f.Helper()
		w := f.s.Wakes()
		if w == nil {
			return false
		}
		ks, err := w.Due(f.Context(), f.clk.Now())
		if err != nil {
			f.Fatal(err)
		}
		return slices.Contains(ks, k)
	}
	l := f.claim(k, "w1")
	f.appendOK(k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{f.rec("r1", hello)}, Wake: time.UnixMilli(0)})
	if st := f.handle().stat(k); !st.WakeAt.IsZero() {
		f.Fatalf("append with a wake at ms 0: wake %v, want none", st.WakeAt)
	}
	for i, w := range []time.Time{time.UnixMilli(0), time.UnixMilli(-5), time.Unix(0, 999_999)} {
		if err := f.s.Release(f.Context(), k, l.Token, w); err != nil {
			f.Fatal(err)
		}
		if st := f.handle().stat(k); !st.WakeAt.IsZero() || due() {
			f.Fatalf("release with wake %v: wake %v, due %v; want none", w, st.WakeAt, due())
		}
		l = f.claim(k, fmt.Sprint("w", i+2))
	}
	if err := f.s.Release(f.Context(), k, l.Token, time.UnixMilli(1)); err != nil {
		f.Fatal(err)
	}
	if st := f.handle().stat(k); !st.WakeAt.Equal(time.UnixMilli(1)) || (f.s.Wakes() != nil && !due()) {
		f.Fatalf("release with a wake at ms 1: wake %v, due %v", st.WakeAt, due())
	}
}

// repeatOneBatch: a repeat is a batch already stored as one batch, in the
// same order, so its records share the At the repeat returns. Ids stored
// by two batches, in either order, or by one batch in another order, are
// ErrConflict, whatever the token, and write nothing.
func repeatOneBatch(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	a, b, c, d := f.rec("a", hello), f.rec("b", hello), f.rec("c", hello), f.rec("d", hello)
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(a))
	f.clk.Add(time.Second)
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 1}, batch(b))
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 2}, batch(c, d))
	before := f.stat(k)
	for name, rs := range map[string][]journal.Record{
		"two_batches_reversed": {b, a},
		"two_batches_in_order": {a, b},
		"one_batch_reversed":   {d, c},
	} {
		for _, tok := range []string{l.Token, "token"} {
			if err := f.appendErr(k, journal.AppendCond{Token: tok, After: 4}, batch(rs...)); !errors.Is(err, journal.ErrConflict) {
				f.Fatalf("%s: err = %v, want ErrConflict", name, err)
			}
		}
	}
	f.noWrite(k, before, 0)
	if seqs := f.appendOK(k, journal.AppendCond{Token: "token"}, batch(c, d)); fmt.Sprint(seqs) != "[3 4]" {
		f.Fatalf("repeat of one batch: seqs %v", seqs)
	}
}

// appendBoundary: the store sets the append-boundary flag (Record.End)
// on the last record of every append, Erase's record included, and on
// no other, whatever the writer set; the stored envelope holds it, a
// repeat returns the first append's records unchanged, and an export
// imported under another id keeps it record for record.
func appendBoundary(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	a, b, c, d := f.rec("a", hello), f.rec("b", hello), f.rec("c", hello), f.rec("d", hello)
	a.End = true // the writer's value is not kept
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(a, b, c))
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 3}, batch(d))
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(a, b, c)) // a repeat
	if _, _, err := f.s.Erase(f.Context(), k, erasureRecord("e1")); err != nil {
		f.Fatal(err)
	}
	want := []bool{false, false, true, true, true}
	check := func(what string, rs []journal.StoredRecord) {
		f.Helper()
		if len(rs) != len(want) {
			f.Fatalf("%s: %d records, want %d", what, len(rs), len(want))
		}
		for i, r := range rs {
			if r.End != want[i] || bytes.Contains(r.Envelope, []byte(`"end":true`)) != want[i] {
				f.Fatalf("%s: seq %d end %v envelope %s, want end %v", what, r.Seq, r.End, r.Envelope, want[i])
			}
		}
	}
	rs := f.read(k, 0, 0)
	check("read", rs)
	x, err := journal.Copy(f.header("s2"), 0, records(rs))
	if err != nil {
		f.Fatal(err)
	}
	if _, err := f.s.Import(f.Context(), x); err != nil {
		f.Fatal(err)
	}
	check("import", f.read(journal.SessionKey{Namespace: k.Namespace, ID: "s2"}, 0, 0))
}

// records is the records of rs.
func records(rs []journal.StoredRecord) []journal.Record {
	out := make([]journal.Record, len(rs))
	for i, r := range rs {
		out[i] = r.Record
	}
	return out
}

// errNotFound: every method that names a session refuses a missing one
// with ErrNotFound, except Delete, which succeeds.
func errNotFound(f *fx) {
	k := journal.SessionKey{Namespace: "ns", ID: "missing"}
	_, err := f.s.Stat(f.Context(), k)
	f.wantErr(err, journal.ErrNotFound)
	_, err = f.s.Read(f.Context(), k, 0, 0)
	f.wantErr(err, journal.ErrNotFound)
	_, err = f.s.Claim(f.Context(), k, "w1", leaseTTL, anyReader)
	f.wantErr(err, journal.ErrNotFound)
	f.wantErr(f.renewErr(k, "token"), journal.ErrNotFound)
	f.wantErr(f.s.Release(f.Context(), k, "token", time.Time{}), journal.ErrNotFound)
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: "token"}, batch(f.rec("r1", hello))), journal.ErrNotFound)
	_, err = f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: "m1"})
	f.wantErr(err, journal.ErrNotFound)
	_, err = f.s.Inbox(f.Context(), k, 0)
	f.wantErr(err, journal.ErrNotFound)
	_, _, err = f.s.Erase(f.Context(), k, erasureRecord("e1"))
	f.wantErr(err, journal.ErrNotFound)
	if err := f.s.Delete(f.Context(), k); err != nil {
		f.Fatalf("Delete of a missing session: %v", err)
	}
}

// errCreate: Create refuses a header that fails Header.Validate with that
// error: another format (*FormatError, format 7 and 9), no key_ref
// (ErrNoSalt), a bad id or id_scheme (ErrBadID). Nothing is created; a
// valid header gets a minted Gen, and a given Gen is kept. Create
// returns the header as stored, ext values canonical, and refuses an ext
// value with no JSON (ErrNotCanonical).
func errCreate(f *fx) {
	for _, format := range []int{7, 9} {
		h := f.header(fmt.Sprint("f", format))
		h.Format = format
		_, err := f.s.Create(f.Context(), h)
		var fe *journal.FormatError
		if !errors.As(err, &fe) || fe.Got != format || !errors.Is(err, journal.ErrFormat) {
			f.Fatalf("format %d: err = %v, want *FormatError", format, err)
		}
	}
	noSalt := f.header("s1")
	noSalt.KeyRef = ""
	_, err := f.s.Create(f.Context(), noSalt)
	f.wantErr(err, journal.ErrNoSalt)
	for _, id := range []string{"", ".hidden", "a/b"} {
		_, err := f.s.Create(f.Context(), f.header(id))
		f.wantErr(err, journal.ErrBadID)
	}
	scheme := f.header("s1")
	scheme.IDScheme = "i9"
	_, err = f.s.Create(f.Context(), scheme)
	f.wantErr(err, journal.ErrBadID)
	if hs, err := f.s.List(f.Context(), journal.ListQuery{Namespace: "ns"}); err != nil || len(hs) != 0 {
		f.Fatalf("refused creates left %d sessions (%v)", len(hs), err)
	}
	_, h := f.create("s1")
	if h.Gen == "" {
		f.Fatal("Create minted no Gen")
	}
	given := f.header("s2")
	given.Gen = "g-given"
	if got, err := f.s.Create(f.Context(), given); err != nil || got.Gen != "g-given" {
		f.Fatalf("given gen: %q, %v", got.Gen, err)
	}
	// Create returns the header as stored: an ext value in its canonical
	// form, as List shows it. An ext value with no JSON (a Go nil) is
	// refused, as in a record.
	ext := f.header("s3")
	ext.Ext = map[string]json.RawMessage{"a": json.RawMessage(" 1")}
	got, err := f.s.Create(f.Context(), ext)
	if err != nil {
		f.Fatal(err)
	}
	es, err := f.s.List(f.Context(), journal.ListQuery{Namespace: "ns", After: "s2", Limit: 1})
	if err != nil || len(es) != 1 || es[0].Header == nil {
		f.Fatalf("list after s2: %+v, %v", es, err)
	}
	if string(got.Ext["a"]) != "1" || !reflect.DeepEqual(got, *es[0].Header) {
		f.Fatalf("Create returned %+v (ext a %q), List shows %+v", got, got.Ext["a"], *es[0].Header)
	}
	nilExt := f.header("s4")
	nilExt.Ext = map[string]json.RawMessage{"a": nil}
	_, err = f.s.Create(f.Context(), nilExt)
	f.wantErr(err, journal.ErrNotCanonical)
}

// errAppend: Append refuses a batch with no records (ErrEmptyBatch), a
// record that fails Record.Validate (ErrBadRecord, ErrBadID; invalid
// UTF-8 in a payload string field included, which a store could not
// return as given), a head with
// no canonical form (ErrNotCanonical), an untagged commit
// (ErrUntaggedHash) and one id twice in a batch (ErrConflict), writing
// nothing and consuming nothing.
func errAppend(f *fx) {
	k, _ := f.create("s1")
	row := f.offer(k, "m1", hello)
	l := f.claim(k, "w1")
	before := f.stat(k)
	c := journal.AppendCond{Token: l.Token}
	f.wantErr(f.appendErr(k, c, journal.Batch{Consume: []uint64{row.Seq}}), journal.ErrEmptyBatch)
	try := func(sentinel error, mutate func(*journal.Record)) {
		f.Helper()
		bad := f.rec("r2", hello)
		mutate(&bad)
		b := batch(f.rec("r1", hello), bad)
		b.Consume = []uint64{row.Seq}
		f.wantErr(f.appendErr(k, c, b), sentinel)
	}
	try(journal.ErrBadRecord, func(r *journal.Record) { r.Kind = "" })
	try(journal.ErrBadRecord, func(r *journal.Record) { r.Head = json.RawMessage(`[1]`) })
	try(journal.ErrBadRecord, func(r *journal.Record) { r.Payload.State = "\xff" })
	try(journal.ErrBadRecord, func(r *journal.Record) { r.Payload.Codec = "json\xfe" })
	try(journal.ErrBadRecord, func(r *journal.Record) { r.Payload.KeyRef = "\xc3" })
	try(journal.ErrBadRecord, func(r *journal.Record) { r.Payload.Blob = "b\xff" })
	try(journal.ErrBadID, func(r *journal.Record) { r.ID = "" })
	try(journal.ErrBadID, func(r *journal.Record) { r.Step = "m1 c1" })
	try(journal.ErrNotCanonical, func(r *journal.Record) { r.Head = json.RawMessage(`{"a":1.5}`) })
	try(journal.ErrNotCanonical, func(r *journal.Record) { r.Head = json.RawMessage(`{"a":1,"a":2}`) })
	try(journal.ErrUntaggedHash, func(r *journal.Record) { r.Commit = "deadbeef" })
	try(journal.ErrConflict, func(r *journal.Record) { r.ID = "r1" })
	f.noWrite(k, before, 1)
}

// consumeTwice: a batch that names one inbox row twice is ErrConflict,
// judged after the repeat: a repeat with a doubled Consume returns the
// stored seqs (a repeat ignores Consume), and a missing session is
// ErrNotFound.
func consumeTwice(f *fx) {
	k, _ := f.create("s1")
	a := f.offer(k, "m1", hello)
	l := f.claim(k, "w1")
	first := batch(f.rec("r1", hello))
	first.Consume = []uint64{a.Seq}
	f.appendOK(k, journal.AppendCond{Token: l.Token}, first)
	again := batch(f.rec("r1", hello))
	again.Consume = []uint64{a.Seq, a.Seq}
	if seqs, _, err := f.s.Append(f.Context(), k, journal.AppendCond{Token: l.Token}, again); err != nil || fmt.Sprint(seqs) != "[1]" {
		f.Fatalf("repeat with a doubled Consume: seqs %v, err %v; want [1]", seqs, err)
	}
	b := f.offer(k, "m2", hello)
	before := f.stat(k)
	twice := batch(f.rec("r2", hello))
	twice.Consume = []uint64{b.Seq, b.Seq}
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 1}, twice), journal.ErrConflict)
	f.noWrite(k, before, 1)
	missing := journal.SessionKey{Namespace: "ns", ID: "missing"}
	f.wantErr(f.appendErr(missing, journal.AppendCond{Token: l.Token}, twice), journal.ErrNotFound)
}

// errClaim: Claim refuses an empty holder, a holder that is not valid
// UTF-8 or longer than MaxSessionIDBytes, and a ttl under a millisecond
// (ErrBadClaim) and changes nothing: no epoch, no lease, so the next
// claim is not held off and the session stays due. A holder at the cap
// is kept as given. Renew refuses a ttl
// under a millisecond the same way, keeping the lease.
func errClaim(f *fx) {
	k, _ := f.create("s1")
	f.offer(k, "m1", hello)
	before := f.stat(k)
	for _, c := range []struct {
		holder string
		ttl    time.Duration
	}{
		{"", leaseTTL}, {"w\xff", leaseTTL}, {strings.Repeat("h", journal.MaxSessionIDBytes+1), leaseTTL},
		{"w1", 0}, {"w1", -time.Second}, {"w1", time.Millisecond - 1},
	} {
		_, err := f.s.Claim(f.Context(), k, c.holder, c.ttl, anyReader)
		f.wantErr(err, journal.ErrBadClaim)
	}
	f.noWrite(k, before, 1)
	holder := strings.Repeat("h", journal.MaxSessionIDBytes)
	l := f.claim(k, holder)
	if l.Epoch != before.Epoch+1 {
		f.Fatalf("epoch %d after refused claims, want %d", l.Epoch, before.Epoch+1)
	}
	if st := f.handle().stat(k); st.Holder != holder {
		f.Fatalf("holder %q, want the %d-byte holder as given", st.Holder, len(holder))
	}
	// Renew applies the same ttl rule and keeps the lease as it was.
	before = f.stat(k)
	for _, ttl := range []time.Duration{0, -time.Second, time.Millisecond - 1} {
		_, _, err := f.s.Renew(f.Context(), k, l.Token, ttl)
		f.wantErr(err, journal.ErrBadClaim)
	}
	f.noWrite(k, before, 1)
}

// errContext: every method refuses a canceled context with an error that
// matches context.Canceled, before it judges its arguments or looks up
// the session, and changes nothing.
func errContext(f *fx) {
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	row := f.offer(k, "m1", hello)
	before := f.stat(k)
	ctx, cancel := context.WithCancel(f.Context())
	cancel()
	c := journal.AppendCond{Token: l.Token}
	missing := journal.SessionKey{Namespace: "ns", ID: "missing"}
	calls := map[string]func() error{
		"Create": func() error { _, err := f.s.Create(ctx, f.header("s2")); return err },
		"Stat":   func() error { _, err := f.s.Stat(ctx, k); return err },
		"Read":   func() error { _, err := f.s.Read(ctx, k, 0, 0); return err },
		"Claim":  func() error { _, err := f.s.Claim(ctx, k, "w2", leaseTTL, anyReader); return err },
		"Renew":  func() error { _, _, err := f.s.Renew(ctx, k, l.Token, leaseTTL); return err },
		"Append": func() error { _, _, err := f.s.Append(ctx, k, c, batch(f.rec("r1", hello))); return err },
		// The context is checked before the batch: an empty one, or one
		// that names a row twice, is still the context's error.
		"Append_empty": func() error { _, _, err := f.s.Append(ctx, k, c, journal.Batch{}); return err },
		"Append_consume_twice": func() error {
			b := batch(f.rec("r1", hello))
			b.Consume = []uint64{row.Seq, row.Seq}
			_, _, err := f.s.Append(ctx, k, c, b)
			return err
		},
		"Release": func() error {
			return f.s.Release(ctx, k, l.Token, time.Time{})
		},
		"Offer": func() error {
			_, err := f.s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m2"})
			return err
		},
		"Inbox":  func() error { _, err := f.s.Inbox(ctx, k, 0); return err },
		"Erase":  func() error { _, _, err := f.s.Erase(ctx, k, erasureRecord("e1")); return err },
		"Delete": func() error { return f.s.Delete(ctx, k) },
		"List":   func() error { _, err := f.s.List(ctx, journal.ListQuery{Namespace: "ns"}); return err },
		// Bad arguments, and a missing session, are still the context's
		// error on every method that takes them.
		"Create_bad_header": func() error {
			h := f.header("s3")
			h.Format = 7
			_, err := f.s.Create(ctx, h)
			return err
		},
		"Create_taken":       func() error { _, err := f.s.Create(ctx, f.header("s1")); return err },
		"Stat_missing":       func() error { _, err := f.s.Stat(ctx, missing); return err },
		"Read_missing":       func() error { _, err := f.s.Read(ctx, missing, 0, 0); return err },
		"Claim_empty_holder": func() error { _, err := f.s.Claim(ctx, k, "", leaseTTL, anyReader); return err },
		"Claim_zero_ttl":     func() error { _, err := f.s.Claim(ctx, k, "w2", 0, anyReader); return err },
		"Claim_missing":      func() error { _, err := f.s.Claim(ctx, missing, "w2", leaseTTL, anyReader); return err },
		"Renew_zero_ttl":     func() error { _, _, err := f.s.Renew(ctx, k, l.Token, 0); return err },
		"Renew_bad_token":    func() error { _, _, err := f.s.Renew(ctx, k, "token", leaseTTL); return err },
		"Release_bad_token":  func() error { return f.s.Release(ctx, k, "token", time.Time{}) },
		"Append_bad_token": func() error {
			_, _, err := f.s.Append(ctx, k, journal.AppendCond{Token: "token"}, batch(f.rec("r1", hello)))
			return err
		},
		"Append_bad_record": func() error {
			bad := f.rec("r1", hello)
			bad.Kind = ""
			_, _, err := f.s.Append(ctx, k, c, batch(bad))
			return err
		},
		"Offer_no_dedupe_key": func() error { _, err := f.s.Offer(ctx, k, journal.InboxMsg{Kind: "message"}); return err },
		"Offer_missing": func() error {
			_, err := f.s.Offer(ctx, missing, journal.InboxMsg{Kind: "message", DedupeKey: "m2"})
			return err
		},
		"Inbox_missing": func() error { _, err := f.s.Inbox(ctx, missing, 0); return err },
		"Import": func() error {
			h := f.header("s2")
			h.Gen = "g2"
			hb, err := journal.CanonicalHeader(h)
			if err != nil {
				return err
			}
			_, err = f.s.Import(ctx, journal.Exported{Header: hb})
			return err
		},
		"Import_bad_header": func() error { _, err := f.s.Import(ctx, journal.Exported{}); return err },
		"Import_taken": func() error {
			hb, err := journal.CanonicalHeader(l.Header)
			if err != nil {
				return err
			}
			_, err = f.s.Import(ctx, journal.Exported{Header: hb})
			return err
		},
	}
	if w := f.s.Wakes(); w != nil {
		calls["Due"] = func() error { _, err := w.Due(ctx, f.clk.Now()); return err }
	}
	for name, call := range calls {
		if err := call(); !errors.Is(err, context.Canceled) {
			f.Fatalf("%s with a canceled context: err = %v, want context.Canceled", name, err)
		}
	}
	f.noWrite(k, before, 1)
	if hs, err := f.s.List(f.Context(), journal.ListQuery{Namespace: "ns"}); err != nil || len(hs) != 1 {
		f.Fatalf("sessions after canceled calls: %d (%v), want 1", len(hs), err)
	}
}

// erasureRecord is an operator's erasure record (J14): no step, no
// payload, critical.
func erasureRecord(id string) journal.Record {
	return journal.Record{ID: id, Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical,
		Actor: &journal.Actor{Kind: "operator", ID: "op1"}}
}

// secret is the content the erasure rows write and then look for.
var secret = []byte(`{"text":"SSN-123-45-6789"}`)

// seedErasure gives session s1 three records with payloads (the second
// batch consumes the first inbox row), a consumed and an unconsumed inbox row,
// all holding secret, and leaves w1's lease live.
func (f *fx) seedErasure() (journal.SessionKey, journal.Lease) {
	f.Helper()
	k, _ := f.create("s1")
	l := f.claim(k, "w1")
	var rows []uint64
	for _, key := range []string{"m1", "m2"} {
		row, err := f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: key, From: "api",
			Head: json.RawMessage(`{"input":"SSN-123-45-6789"}`), Payload: secret})
		if err != nil {
			f.Fatal(err)
		}
		rows = append(rows, row.Seq)
	}
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", secret)))
	b := batch(f.rec("r2", secret), f.rec("r3", secret))
	b.Consume = rows[:1]
	f.appendOK(k, journal.AppendCond{Token: l.Token, After: 1}, b)
	return k, l
}

// erasure: Erase appends the erasure record after the head and, in the
// same write, marks every earlier record's payload erased (state erased,
// no bytes, no blob; codec and key_ref kept) and drops the head and
// payload of every inbox row the session keeps, consumed or not. Envelope
// and head bytes are untouched, so the chain still holds (payloads are
// outside it, J5, J7), and the erasure record links to the head. The
// session is then closed for writes: Stat reports StatusErased, the live
// lease is ended and the wake cleared; Claim, Append (the old token),
// Offer (a repeated key too) and another Erase are ErrErased; Read,
// Inbox, Stat, List and Delete still work.
func erasure(f *fx) {
	k, l := f.seedErasure()
	before := f.read(k, 0, 0)
	left := f.inbox(k)
	if len(left) != 1 {
		f.Fatalf("inbox before Erase %+v, want one row", left)
	}
	f.clk.Add(time.Second)
	seq, at, err := f.s.Erase(f.Context(), k, erasureRecord("e1"))
	if err != nil {
		f.Fatal(err)
	}
	if seq != 4 || !at.Equal(epoch0.Add(time.Second)) {
		f.Fatalf("erase: seq %d at %v, want 4 at %v", seq, at, epoch0.Add(time.Second))
	}
	for _, g := range []*fx{f, f.handle()} {
		rs := g.read(k, 0, 0)
		if len(rs) != 4 {
			f.Fatalf("%d records after Erase, want 4", len(rs))
		}
		for i, r := range rs[:3] {
			if !bytes.Equal(r.Envelope, before[i].Envelope) || !bytes.Equal(r.Head, before[i].Head) || r.Commit != before[i].Commit {
				f.Fatalf("seq %d: Erase changed the envelope", r.Seq)
			}
			want := journal.PayloadRef{State: journal.PayloadErased, Codec: journal.CodecJSON}
			if !reflect.DeepEqual(r.Payload, want) {
				f.Fatalf("seq %d payload %+v, want %+v", r.Seq, r.Payload, want)
			}
		}
		e := rs[3]
		if e.ID != "e1" || e.Kind != journal.KindErasure || e.Prev != journal.ChainHash(rs[2].Envelope) ||
			e.Epoch != l.Epoch || !e.At.Equal(at) || e.Actor == nil || e.Actor.ID != "op1" {
			f.Fatalf("erasure record %+v", e.Record)
		}
		in := g.inbox(k)
		if len(in) != 1 || in[0].Seq != left[0].Seq || in[0].DedupeKey != "m2" || in[0].Head != nil || in[0].Payload != nil {
			f.Fatalf("inbox after Erase %+v", in)
		}
	}
	st := f.stat(k)
	if st.Status != journal.StatusErased || st.HeadSeq != 4 || st.HeadHash != journal.ChainHash(f.read(k, 3, 0)[0].Envelope) ||
		st.Holder != "" || !st.LeaseUntil.IsZero() || !st.WakeAt.IsZero() {
		f.Fatalf("stat after Erase %+v", st)
	}
	if w := f.s.Wakes(); w != nil {
		if due, err := w.Due(f.Context(), f.clk.Now().Add(time.Hour)); err != nil || len(due) != 0 {
			f.Fatalf("Due after Erase: %v %v", due, err)
		}
	}
	_, err = f.s.Claim(f.Context(), k, "w2", leaseTTL, anyReader)
	f.wantErr(err, journal.ErrErased)
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 4}, batch(f.rec("r4", hello))), journal.ErrErased)
	for _, key := range []string{"m1", "m3"} {
		_, err = f.s.Offer(f.Context(), k, journal.InboxMsg{Kind: "message", DedupeKey: key, From: "api", Payload: secret})
		f.wantErr(err, journal.ErrErased)
	}
	_, _, err = f.s.Erase(f.Context(), k, erasureRecord("e2"))
	f.wantErr(err, journal.ErrErased)
	f.noWrite(k, st, 1)
	if es, err := f.s.List(f.Context(), journal.ListQuery{Namespace: "ns"}); err != nil || len(es) != 1 || es[0].Header == nil {
		f.Fatalf("List after Erase: %+v %v", es, err)
	}
	if err := f.s.Delete(f.Context(), k); err != nil {
		f.Fatal(err)
	}
	f.create("s1") // a recreated session is open
	f.claim(k, "w3")
}

// erasureRefused: Erase takes only an erasure record: one that fails
// Record.Validate fails with its error, and another kind, a step, a
// payload or a commit is ErrBadRecord. Append refuses an erasure record
// (ErrBadRecord): only Erase writes one, so no payload outlives it.
// Nothing is written.
func erasureRefused(f *fx) {
	k, l := f.seedErasure()
	before := f.stat(k)
	for name, mutate := range map[string]func(*journal.Record){
		"kind":    func(r *journal.Record) { r.Kind = journal.KindTool },
		"step":    func(r *journal.Record) { r.Step = "m1.c1" },
		"payload": func(r *journal.Record) { r.Payload = journal.PayloadRef{State: journal.PayloadPresent, Inline: hello} },
		"state":   func(r *journal.Record) { r.Payload = journal.PayloadRef{State: journal.PayloadPresent} },
		"commit":  func(r *journal.Record) { r.Commit = f.rec("x", hello).Commit },
	} {
		r := erasureRecord("e1")
		mutate(&r)
		if _, _, err := f.s.Erase(f.Context(), k, r); !errors.Is(err, journal.ErrBadRecord) {
			f.Fatalf("%s: err = %v, want ErrBadRecord", name, err)
		}
	}
	bad := erasureRecord("e1")
	bad.ID = ""
	_, _, err := f.s.Erase(f.Context(), k, bad)
	f.wantErr(err, journal.ErrBadID)
	f.wantErr(f.appendErr(k, journal.AppendCond{Token: l.Token, After: 3}, batch(erasureRecord("e1"))), journal.ErrBadRecord)
	f.noWrite(k, before, 1)
	for _, r := range f.read(k, 0, 0) {
		if r.Payload.State != journal.PayloadPresent || !bytes.Equal(r.Payload.Inline, secret) {
			f.Fatalf("seq %d payload %+v after refused erasures", r.Seq, r.Payload)
		}
	}
}

// erasureExport: an erased session exports with its erased payloads and
// its erasure record, and imports as an erased session: Stat reports
// StatusErased and Claim is ErrErased. Import refuses an export with a
// record after its erasure record, or a present payload before it
// (ErrCorrupt).
func erasureExport(f *fx) {
	k, _ := f.seedErasure()
	if _, _, err := f.s.Erase(f.Context(), k, erasureRecord("e1")); err != nil {
		f.Fatal(err)
	}
	out := f.export(f.s, k)
	if bytes.Contains(out, []byte("SSN")) {
		f.Fatalf("the export of an erased session holds its content: %s", out)
	}
	g := f.fresh()
	x, err := journal.ReadExport(bytes.NewReader(out))
	if err != nil {
		f.Fatal(err)
	}
	if _, err := g.s.Import(g.Context(), x); err != nil {
		f.Fatal(err)
	}
	if st := g.stat(k); st.Status != journal.StatusErased || st.HeadSeq != 4 {
		f.Fatalf("imported stat %+v", st)
	}
	_, err = g.s.Claim(g.Context(), k, "w1", leaseTTL, anyReader)
	g.wantErr(err, journal.ErrErased)

	// A present payload before the erasure record.
	present := x
	present.Records = slices.Clone(x.Records)
	present.Records[0].Payload = journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Inline: secret}
	_, err = f.fresh().s.Import(f.Context(), present)
	f.wantErr(err, journal.ErrCorrupt)

	// A record after the erasure record: export a session whose erasure
	// record is not last by building its envelope on the chain.
	h := f.fresh()
	k2, _ := h.create("s2")
	l2 := h.claim(k2, "w1")
	h.appendOK(k2, journal.AppendCond{Token: l2.Token}, batch(h.rec("r1", hello)))
	x2, err := journal.ReadExport(bytes.NewReader(h.export(h.s, k2)))
	if err != nil {
		f.Fatal(err)
	}
	e := erasureRecord("e1")
	e.Seq, e.Epoch, e.At, e.Prev = 2, 1, epoch0, journal.ChainHash(x2.Records[0].Envelope)
	eb, err := journal.CanonicalEnvelope(e)
	if err != nil {
		f.Fatal(err)
	}
	r3 := h.rec("r3", hello)
	r3.Seq, r3.Epoch, r3.At, r3.Prev = 3, 1, epoch0, journal.ChainHash(eb)
	rb, err := journal.CanonicalEnvelope(r3)
	if err != nil {
		f.Fatal(err)
	}
	x2.Records[0].Payload = journal.PayloadRef{State: journal.PayloadErased, Codec: journal.CodecJSON}
	x2.Records = append(x2.Records, journal.ExportedRecord{Envelope: eb}, journal.ExportedRecord{Envelope: rb, Payload: r3.Payload})
	_, err = f.fresh().s.Import(f.Context(), x2)
	f.wantErr(err, journal.ErrCorrupt)
}

// erasureUnclaimed: a session no Claim ever leased (Create, Offer, then
// Erase) seals its erasure record with epoch 1, not 0 (ErasureEpoch), so
// its export imports (CheckImport refuses a record with no epoch) and
// stays erased; Stat reports epoch 1 before and after.
func erasureUnclaimed(f *fx) {
	k, _ := f.create("s1")
	f.offer(k, "m1", secret)
	seq, _, err := f.s.Erase(f.Context(), k, erasureRecord("e1"))
	if err != nil {
		f.Fatal(err)
	}
	if rs := f.read(k, 0, 0); seq != 1 || len(rs) != 1 || rs[0].Epoch != 1 {
		f.Fatalf("erasure of an unclaimed session: seq %d, %d records, epoch %d; want seq 1 at epoch 1", seq, len(rs), rs[len(rs)-1].Epoch)
	}
	if st := f.stat(k); st.Epoch != 1 {
		f.Fatalf("stat after Erase: epoch %d, want 1", st.Epoch)
	}
	x, err := journal.ReadExport(bytes.NewReader(f.export(f.s, k)))
	if err != nil {
		f.Fatal(err)
	}
	g := f.fresh()
	if _, err := g.s.Import(g.Context(), x); err != nil {
		f.Fatal(err)
	}
	if st := g.stat(k); st.Status != journal.StatusErased || st.HeadSeq != 1 || st.Epoch != 1 {
		f.Fatalf("imported stat %+v", st)
	}
	_, err = g.s.Claim(g.Context(), k, "w1", leaseTTL, anyReader)
	g.wantErr(err, journal.ErrErased)
}

// erasureIDTaken: an erasure record whose id a stored record already
// holds is ErrConflict (CheckErasureID), as Append refuses a stored id
// with other content; nothing is written and the payloads stay present.
// An erasure record is never a repeat: a second Erase reads ErrErased.
func erasureIDTaken(f *fx) {
	k, _ := f.seedErasure()
	before := f.stat(k)
	_, _, err := f.s.Erase(f.Context(), k, erasureRecord("r2"))
	f.wantErr(err, journal.ErrConflict)
	f.noWrite(k, before, 1)
	for _, r := range f.read(k, 0, 0) {
		if r.Payload.State != journal.PayloadPresent || !bytes.Equal(r.Payload.Inline, secret) {
			f.Fatalf("seq %d payload %+v after a refused erasure", r.Seq, r.Payload)
		}
	}
}

// listParent: List with Parent returns the sessions of the namespace
// whose header's lineage names Parent as their parent session, in byte
// order of id, paging with After and Limit as List does; an imported
// child is found as a created one, and a session without lineage, or
// under another parent or namespace, never is.
func listParent(f *fx) {
	child := func(ns, id, parent string) journal.Header {
		h := f.header(id)
		h.Namespace = ns
		h.Lineage = &journal.Lineage{ParentSession: parent, ParentStep: "s1", RootSession: parent}
		return h
	}
	f.create("p1")
	f.create("p2")
	for _, h := range []journal.Header{child("ns", "c2", "p1"), child("ns", "c1", "p1"), child("ns", "c4", "p1"),
		child("ns", "d1", "p2"), child("other", "c3", "p1")} {
		if _, err := f.s.Create(f.Context(), h); err != nil {
			f.Fatal(err)
		}
	}
	g := f.fresh()
	if _, err := g.s.Create(f.Context(), child("ns", "c0", "p1")); err != nil {
		f.Fatal(err)
	}
	x, err := journal.ReadExport(bytes.NewReader(f.export(g.s, journal.SessionKey{Namespace: "ns", ID: "c0"})))
	if err != nil {
		f.Fatal(err)
	}
	if _, err := f.s.Import(f.Context(), x); err != nil {
		f.Fatal(err)
	}
	ids := func(q journal.ListQuery) string {
		f.Helper()
		es, err := f.s.List(f.Context(), q)
		if err != nil {
			f.Fatal(err)
		}
		out := []string{}
		for _, e := range es {
			if h := e.Header; h == nil || h.Lineage == nil || h.Lineage.ParentSession != q.Parent || e.Key.Namespace != q.Namespace {
				f.Fatalf("entry %+v", e)
			}
			out = append(out, e.Key.ID)
		}
		return strings.Join(out, ",")
	}
	for _, c := range []struct {
		q    journal.ListQuery
		want string
	}{
		{journal.ListQuery{Namespace: "ns", Parent: "p1"}, "c0,c1,c2,c4"},
		{journal.ListQuery{Namespace: "ns", Parent: "p1", Limit: 2}, "c0,c1"},
		{journal.ListQuery{Namespace: "ns", Parent: "p1", After: "c1", Limit: 2}, "c2,c4"},
		{journal.ListQuery{Namespace: "ns", Parent: "p2"}, "d1"},
		{journal.ListQuery{Namespace: "other", Parent: "p1"}, "c3"},
		{journal.ListQuery{Namespace: "ns", Parent: "c1"}, ""},
		{journal.ListQuery{Namespace: "ns", Parent: "none"}, ""},
	} {
		if got := ids(c.q); got != c.want {
			f.Fatalf("List(%+v) = %q, want %q", c.q, got, c.want)
		}
	}
	if err := f.s.Delete(f.Context(), journal.SessionKey{Namespace: "ns", ID: "c2"}); err != nil {
		f.Fatal(err)
	}
	if got := ids(journal.ListQuery{Namespace: "ns", Parent: "p1"}); got != "c0,c1,c4" {
		f.Fatalf("List by parent after a Delete = %q", got)
	}
}

// list: List returns one namespace's sessions, each with its key, format
// and header, in byte order of id (not a locale's), pages with After and
// Limit (an After past the last id gives none), and knows nothing of
// other namespaces or deleted sessions.
func list(f *fx) {
	for _, id := range []string{"c", "a", "b", "d", "B", "Z", "0", "a.1", "a-1"} {
		f.create(id)
	}
	other := f.header("z")
	other.Namespace = "other"
	if _, err := f.s.Create(f.Context(), other); err != nil {
		f.Fatal(err)
	}
	if err := f.s.Delete(f.Context(), journal.SessionKey{Namespace: "ns", ID: "d"}); err != nil {
		f.Fatal(err)
	}
	ids := func(q journal.ListQuery) string {
		f.Helper()
		hs, err := f.s.List(f.Context(), q)
		if err != nil {
			f.Fatal(err)
		}
		out := []string{}
		for _, e := range hs {
			h := e.Header
			if e.Key.Namespace != q.Namespace || e.Format != journal.Format || h == nil ||
				h.Namespace != q.Namespace || h.ID != e.Key.ID || h.Gen == "" {
				f.Fatalf("entry %+v", e)
			}
			out = append(out, e.Key.ID)
		}
		return strings.Join(out, ",")
	}
	for _, c := range []struct {
		q    journal.ListQuery
		want string
	}{
		{journal.ListQuery{Namespace: "ns"}, "0,B,Z,a,a-1,a.1,b,c"},
		{journal.ListQuery{Namespace: "ns", Limit: 2}, "0,B"},
		{journal.ListQuery{Namespace: "ns", After: "b"}, "c"},
		{journal.ListQuery{Namespace: "ns", After: "a", Limit: 2}, "a-1,a.1"},
		{journal.ListQuery{Namespace: "ns", After: "Z", Limit: 1}, "a"},
		{journal.ListQuery{Namespace: "ns", After: "c"}, ""},
		{journal.ListQuery{Namespace: "ns", After: "zz", Limit: 5}, ""},
		{journal.ListQuery{Namespace: "other"}, "z"},
		{journal.ListQuery{Namespace: "none"}, ""},
	} {
		if got := ids(c.q); got != c.want {
			f.Fatalf("List(%+v) = %q, want %q", c.q, got, c.want)
		}
	}
}
