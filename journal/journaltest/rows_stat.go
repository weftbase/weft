package journaltest

import (
	"bytes"
	"strings"
	"time"

	"github.com/weftbase/weft/journal"
)

// incarnation checks Stat.Incarnation's contract, as properties, not as
// a derivation: it is non-empty; the claimed lease carries the same
// value; a second handle on the store reads the same one; it holds
// through Offer, Claim, Renew, Append, Release and Erase. Create and
// Import each give one never seen before for the key, whatever Gen the
// header names: Delete and Create with the same Gen, Delete and Import of
// the same export, and Delete and Import of that export with other
// payload bytes (Status, HeadSeq, HeadHash and Gen all equal) each read
// another. It shows nothing of the lease token: neither contains the
// other, and it does not contain the token's nonce.
func incarnation(f *fx) {
	h := f.header("s1")
	h.Gen = "g"
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	if _, err := f.s.Create(f.Context(), h); err != nil {
		f.Fatal(err)
	}
	inc := f.stat(k).Incarnation
	if inc == "" {
		f.Fatal("a created session has no Incarnation")
	}
	g := f.handle()
	same := func(step string) {
		f.Helper()
		if got := f.stat(k).Incarnation; got != inc {
			f.Fatalf("Incarnation changed at %s: %q -> %q", step, inc, got)
		}
		if got := g.stat(k).Incarnation; got != inc {
			f.Fatalf("after %s a second handle reads Incarnation %q, the first %q", step, got, inc)
		}
	}
	same("Create")
	row := f.offer(k, "m1", hello)
	same("Offer")
	l := f.claim(k, "w1")
	same("Claim")
	if l.Incarnation != inc {
		f.Fatalf("Lease.Incarnation %q, Stat.Incarnation %q", l.Incarnation, inc)
	}
	nonce, _, _ := strings.Cut(l.Token, ".")
	if strings.Contains(l.Token, inc) || strings.Contains(inc, nonce) || strings.Contains(inc, l.Token) {
		f.Fatalf("Incarnation %q shows the lease token %q", inc, l.Token)
	}
	if err := f.renewErr(k, l.Token); err != nil {
		f.Fatal(err)
	}
	same("Renew")
	f.appendOK(k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{f.rec("r1", hello)}, Consume: []uint64{row.Seq}})
	same("Append")
	if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
		f.Fatal(err)
	}
	same("Release")

	if err := f.s.Delete(f.Context(), k); err != nil {
		f.Fatal(err)
	}
	if _, err := f.s.Create(f.Context(), h); err != nil {
		f.Fatal(err)
	}
	recreated := f.stat(k)
	if recreated.Incarnation == "" || recreated.Incarnation == inc {
		f.Fatalf("Delete and Create with Gen %q: Incarnation %q -> %q", h.Gen, inc, recreated.Incarnation)
	}
	l = f.claim(k, "w2")
	f.appendOK(k, journal.AppendCond{Token: l.Token}, batch(f.rec("r1", hello)))
	src := f.stat(k)
	x := f.exported(k)

	seen := map[string]bool{inc: true, recreated.Incarnation: true}
	reimport := func(name string, y journal.Exported) {
		f.Helper()
		if err := f.s.Delete(f.Context(), k); err != nil {
			f.Fatal(err)
		}
		if _, err := f.s.Import(f.Context(), y); err != nil {
			f.Fatal(err)
		}
		st := f.stat(k)
		if st.Status != src.Status || st.HeadSeq != src.HeadSeq || st.HeadHash != src.HeadHash || st.Gen != src.Gen {
			f.Fatalf("%s: stat %+v, source %+v", name, st, src)
		}
		if st.Incarnation == "" || seen[st.Incarnation] {
			f.Fatalf("%s: Incarnation %q was not new", name, st.Incarnation)
		}
		seen[st.Incarnation] = true
		if got := g.stat(k).Incarnation; got != st.Incarnation {
			f.Fatalf("%s: a second handle reads Incarnation %q, the first %q", name, got, st.Incarnation)
		}
		if l := f.claim(k, "w-"+name); l.Incarnation != st.Incarnation {
			f.Fatalf("%s: Lease.Incarnation %q, Stat.Incarnation %q", name, l.Incarnation, st.Incarnation)
		}
	}
	reimport("import", x)
	reimport("import_again", x)
	other := journal.Exported{Header: x.Header, MinReader: x.MinReader, Reserve: x.Reserve, OpenTurn: x.OpenTurn,
		Records: append([]journal.ExportedRecord(nil), x.Records...)}
	p := other.Records[0].Payload
	p.Inline = bytes.ToUpper(p.Inline) // other bytes, same size and commit
	other.Records[0].Payload = p
	reimport("import_other_payload", other)

	inc = f.stat(k).Incarnation
	if _, _, err := f.s.Erase(f.Context(), k, erasureRecord("erase-1")); err != nil {
		f.Fatal(err)
	}
	same("Erase")
}

// exported returns session k of f's store as Import takes it.
func (f *fx) exported(k journal.SessionKey) journal.Exported {
	f.Helper()
	x, err := journal.ReadExport(bytes.NewReader(f.export(f.s, k)))
	if err != nil {
		f.Fatal(err)
	}
	return x
}

// statChanges: some Stat field differs after each accepted Offer, Claim,
// Append and Release, so a reader polling Stat sees every change. Two
// offers within one millisecond of the store clock differ in InboxSeq,
// which is the newest row's Seq; a repeated DedupeKey adds no row and
// changes nothing.
func statChanges(f *fx) {
	k, _ := f.create("s1")
	prev := f.stat(k)
	if prev.InboxSeq != 0 {
		f.Fatalf("a fresh session has InboxSeq %d", prev.InboxSeq)
	}
	changed := func(step string) journal.Stat {
		f.Helper()
		st := f.stat(k)
		if sameStat(prev, st) {
			f.Fatalf("Stat did not change at %s: %+v", step, st)
		}
		prev = st
		return st
	}
	r1 := f.offer(k, "m1", hello)
	if st := changed("Offer"); st.InboxSeq != r1.Seq {
		f.Fatalf("InboxSeq %d after an offer, want the row's seq %d", st.InboxSeq, r1.Seq)
	}
	r2 := f.offer(k, "m2", hello) // the same store millisecond
	if st := changed("a second Offer in the same millisecond"); st.InboxSeq != r2.Seq || st.InboxSeq == r1.Seq {
		f.Fatalf("InboxSeq %d after two offers (rows %d, %d)", st.InboxSeq, r1.Seq, r2.Seq)
	}
	f.offer(k, "m1", hello)
	if st := f.stat(k); !sameStat(prev, st) {
		f.Fatalf("a repeated offer changed Stat: %+v -> %+v", prev, st)
	}
	l := f.claim(k, "w1")
	changed("Claim")
	f.appendOK(k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: []journal.Record{f.rec("r1", hello)}, Consume: []uint64{r1.Seq, r2.Seq}})
	if st := changed("Append"); st.InboxSeq != r2.Seq {
		f.Fatalf("InboxSeq %d after the rows were consumed, want %d", st.InboxSeq, r2.Seq)
	}
	if err := f.s.Release(f.Context(), k, l.Token, time.Time{}); err != nil {
		f.Fatal(err)
	}
	changed("Release")
	// A claim by the same holder in the same millisecond after a release.
	f.claim(k, "w1")
	changed("Claim again")
}
