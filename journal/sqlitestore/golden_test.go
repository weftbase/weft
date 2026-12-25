package sqlitestore

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

var updateGolden = flag.Bool("update-golden", false, "write testdata/rows.golden anew: only for a change of the stored format")

// TestStoredRowsGolden: a fixed session stores the rows testdata/rows.golden
// holds, byte for byte. weft 0.29.0 wrote that file. The memory store
// exports the same bytes.
func TestStoredRowsGolden(t *testing.T) {
	now := t0
	clock := func() time.Time { return now }
	s := open(t, filepath.Join(t.TempDir(), "j.db"), clock)
	var out bytes.Buffer
	goldenScript(t, s, &now, &out)
	exported := out.String()
	for _, q := range []string{
		`SELECT ns, id, header, min_reader, epoch, holder, lease_until, wake_at, head_seq, head_hash, inbox_seq, inbox_open, erased, parent, reserve, open_turn FROM sessions ORDER BY ns, id`,
		`SELECT * FROM records ORDER BY ns, id, seq`,
		`SELECT * FROM inbox ORDER BY ns, id, iseq`,
	} {
		dumpRows(t, s, q, &out)
	}
	path := filepath.Join("testdata", "rows.golden")
	if *updateGolden {
		if err := os.MkdirAll("testdata", 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, out.Bytes(), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	got, wants := strings.Split(out.String(), "\n"), strings.Split(string(want), "\n")
	for i := range max(len(got), len(wants)) {
		if i >= len(got) || i >= len(wants) || got[i] != wants[i] {
			t.Fatalf("line %d differs from %s:\n got %s\nwant %s", i+1, path, strings.Join(got[i:min(i+1, len(got))], ""), strings.Join(wants[i:min(i+1, len(wants))], ""))
		}
	}

	now = t0
	var mem bytes.Buffer
	goldenScript(t, memstore.New(clock), &now, &mem)
	if mem.String() != exported {
		t.Error("the memory store exports other bytes than the SQLite store")
	}
}

// dumpRows writes the rows of q, long blobs as their hash.
func dumpRows(t *testing.T, s *Store, q string, out *bytes.Buffer) {
	t.Helper()
	rows, err := s.db.Query(q)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		for i, v := range vals {
			switch b, ok := v.([]byte); {
			case ok && len(b) > 2000:
				fmt.Fprintf(out, "%s=blob %d %x ", cols[i], len(b), sha256.Sum256(b))
			default:
				fmt.Fprintf(out, "%s=%T %q ", cols[i], v, fmt.Sprintf("%s", v))
			}
		}
		out.WriteByte('\n')
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

// goldenScript writes three sessions through every writing method and
// their exports to out.
func goldenScript(t *testing.T, s journal.Store, now *time.Time, out *bytes.Buffer) {
	t.Helper()
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	tick := func() { *now = now.Add(1234567 * time.Microsecond) }
	create := func(h journal.Header) (journal.SessionKey, journal.Lease) {
		t.Helper()
		h.Format, h.Namespace, h.KeyRef, h.IDScheme = journal.Format, "ns", "salt1", journal.IDSchemeI1
		_, err := s.Create(ctx, h)
		must(err)
		k := journal.SessionKey{Namespace: "ns", ID: h.ID}
		l, err := s.Claim(ctx, k, "w1", time.Hour, all)
		must(err)
		return k, l
	}
	rec := func(id string, payload []byte, head string) journal.Record {
		t.Helper()
		cm, err := journal.Commit(salt, payload)
		must(err)
		return journal.Record{ID: id, Kind: journal.KindModel, V: 1, Step: "s1", Phase: journal.PhaseResult, Attempt: 2, Rev: 1, Commit: cm,
			Head: json.RawMessage(head), Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}}
	}
	export := func(k journal.SessionKey) []byte {
		t.Helper()
		var b bytes.Buffer
		must(journal.Export(ctx, s, k, &b))
		for _, l := range bytes.Split(bytes.TrimSuffix(b.Bytes(), []byte("\n")), []byte("\n")) {
			if len(l) > 2000 {
				l = fmt.Appendf(nil, "%d %x", len(l), sha256.Sum256(l))
			}
			fmt.Fprintf(out, "export %s\n", l)
		}
		return b.Bytes()
	}

	k, l := create(journal.Header{ID: "s1", Gen: "g1", Flags: map[string]string{"require_signed": "1", "a<b": "é&\""},
		Ext: map[string]json.RawMessage{"z": json.RawMessage(` {"b":1, "a":"\u003c\ud83d\ude00\u2028"}`), "agent": json.RawMessage(`"support"`)}})
	tick()
	heads := []string{``, `{}`, `{"b":2,"a":"<&>\u003c\u2028\t\u0001","c":[1,-0,{"y":null,"x":true}]}`, `{"n":18446744073709551615,"m":-9223372036854775808,"\u0061":1}`,
		`{"z":"\u003c\u2028","a":{"y":"\u003e\u0026\u2029","b":["<\u003c"]}}`, `{"a":"\u003c\u2028"}`}
	var rs []journal.Record
	for i, h := range heads {
		rs = append(rs, rec(fmt.Sprint("r", i), []byte(fmt.Sprintf(`{"text":"<hello> %d"}`, i)), h))
	}
	rs[1].Actor = &journal.Actor{Kind: "worker", ID: "w\u00e91"}
	rs[2].Ext = map[string]json.RawMessage{"y": json.RawMessage(`[1, 2]`), "x": json.RawMessage(`null`)}
	rs[3].Commit, rs[3].Payload = "", journal.PayloadRef{}
	_, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: rs, MinReader: 2, Wake: now.Add(time.Minute), Reserve: 5, OpenTurn: "t:1"})
	must(err)
	var iseqs []uint64
	for i, kind := range []string{"message", "decision", "message"} {
		tick()
		r, err := s.Offer(ctx, k, journal.InboxMsg{Kind: kind, DedupeKey: fmt.Sprint("d", i), From: "host", Target: "t:1", Attempt: uint32(i), Head: json.RawMessage(`{"a":1}`), Payload: hello})
		must(err)
		iseqs = append(iseqs, r.Seq)
	}
	tick()
	big := bytes.Repeat([]byte("0123456789"), 10<<10)
	_, _, err = s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: uint64(len(heads))}, journal.Batch{Records: []journal.Record{rec("big", big, `{"status":"ok"}`)}, Consume: iseqs[1:], Reserve: 1})
	must(err)
	_, _, err = s.Renew(ctx, k, l.Token, time.Minute)
	must(err)

	child := journal.Header{ID: "s2", Gen: "g2", Lineage: &journal.Lineage{ParentSession: "s1", ParentStep: "s1", RootSession: "s1"}}
	k2, l2 := create(child)
	_, _, err = s.Append(ctx, k2, journal.AppendCond{Token: l2.Token}, journal.Batch{Records: []journal.Record{rec("r1", hello, `{"b":1,"a":2}`)}})
	must(err)
	must(s.Release(ctx, k2, l2.Token, now.Add(time.Hour)))
	x, err := journal.ReadExport(bytes.NewReader(export(k2)))
	must(err)
	must(s.Delete(ctx, k2))
	_, err = s.Import(ctx, x)
	must(err)

	k3, l3 := create(journal.Header{ID: "s3", Gen: "g3"})
	_, err = s.Offer(ctx, k3, journal.InboxMsg{Kind: "message", DedupeKey: "d", Payload: hello})
	must(err)
	_, _, err = s.Append(ctx, k3, journal.AppendCond{Token: l3.Token}, journal.Batch{Records: []journal.Record{rec("r1", hello, `{"b":1,"a":2}`)}})
	must(err)
	tick()
	_, _, err = s.Erase(ctx, k3, journal.Record{ID: "e1", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical, Actor: &journal.Actor{Kind: "operator", ID: "o1"}})
	must(err)
	for _, k := range []journal.SessionKey{k, k2, k3} {
		export(k)
	}
}
