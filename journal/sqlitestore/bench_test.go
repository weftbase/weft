package sqlitestore

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
)

// The store benchmarks run the same calls on the memory store and on this
// one, so a change to the shared rules shows on both.

func benchStores(b *testing.B, f func(b *testing.B, s journal.Store)) {
	clock := func() time.Time { return t0 }
	b.Run("mem", func(b *testing.B) { f(b, memstore.New(clock)) })
	b.Run("sqlite", func(b *testing.B) {
		s, err := Open(filepath.Join(b.TempDir(), "j.db"), clock)
		if err != nil {
			b.Fatal(err)
		}
		b.Cleanup(func() { _ = s.Close() })
		f(b, s)
	})
}

func benchCreate(b *testing.B, s journal.Store, id string) (journal.SessionKey, journal.Lease) {
	b.Helper()
	h, err := s.Create(ctx, journal.Header{Format: journal.Format, ID: id, Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1,
		Ext: map[string]json.RawMessage{"agent": json.RawMessage(`"support-bot"`)}})
	if err != nil {
		b.Fatal(err)
	}
	k := journal.SessionKey{Namespace: h.Namespace, ID: h.ID}
	l, err := s.Claim(ctx, k, "w1", time.Hour, all)
	if err != nil {
		b.Fatal(err)
	}
	return k, l
}

var benchHead = json.RawMessage(`{"model":"model-large","stop_reason":"tool_use","tools":["lookup_order","send_mail"],"usage":{"input_tokens":8581,"output_tokens":420,"total_tokens":9001}}`)

func benchBatch(from uint64, n int, payload []byte) []journal.Record {
	rs := make([]journal.Record, n)
	for i := range rs {
		id := fmt.Sprintf("s%d/result/0/1", from+uint64(i))
		rs[i] = journal.Record{ID: id, Kind: journal.KindModel, V: 1, Step: fmt.Sprintf("s%d", from+uint64(i)), Phase: journal.PhaseResult, Attempt: 1,
			Commit: "m1:" + journal.ChainHash(nil)[3:], Head: benchHead,
			Payload: journal.PayloadRef{State: journal.PayloadPresent, Codec: journal.CodecJSON, Size: int64(len(payload)), Inline: payload}}
	}
	return rs
}

func benchFill(b *testing.B, s journal.Store, k journal.SessionKey, l journal.Lease, n, size int) uint64 {
	b.Helper()
	p := bytes.Repeat([]byte("x"), size)
	var head uint64
	for head < uint64(n) {
		m := min(500, n-int(head))
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, journal.Batch{Records: benchBatch(head, m, p)}); err != nil {
			b.Fatal(err)
		}
		head += uint64(m)
	}
	return head
}

func BenchmarkAppend(b *testing.B) {
	for _, c := range []struct {
		name    string
		n, size int
	}{{"1x1KB", 1, 1 << 10}, {"16x1KB", 16, 1 << 10}, {"1x100KB", 1, 100 << 10}, {"1x1MB", 1, 1 << 20}} {
		b.Run(c.name, func(b *testing.B) {
			benchStores(b, func(b *testing.B, s journal.Store) {
				p := bytes.Repeat([]byte("x"), c.size)
				var k journal.SessionKey
				var l journal.Lease
				sess := 0
				head := uint64(1 << 20)
				b.ReportAllocs()
				for b.Loop() {
					// A new session now and then: no segment fills up, and the
					// memory store does not keep every payload.
					if head >= 256 {
						b.StopTimer()
						if sess > 0 {
							if err := s.Delete(ctx, k); err != nil {
								b.Fatal(err)
							}
						}
						k, l = benchCreate(b, s, fmt.Sprintf("s%d", sess))
						sess, head = sess+1, 0
						b.StartTimer()
					}
					if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, journal.Batch{Records: benchBatch(head, c.n, p)}); err != nil {
						b.Fatal(err)
					}
					head += uint64(c.n)
				}
			})
		})
	}
}

func BenchmarkRead(b *testing.B) {
	const n = 5000
	for _, c := range []struct {
		name  string
		after uint64
		limit int
	}{{"all", 0, 0}, {"start100", 0, 100}, {"end10", n - 10, 0}, {"end0", n, 0}} {
		b.Run(c.name, func(b *testing.B) {
			benchStores(b, func(b *testing.B, s journal.Store) {
				k, l := benchCreate(b, s, "s1")
				benchFill(b, s, k, l, n, 1<<10)
				b.ReportAllocs()
				for b.Loop() {
					if _, err := s.Read(ctx, k, c.after, c.limit); err != nil {
						b.Fatal(err)
					}
				}
			})
		})
	}
}

func BenchmarkReadLarge(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		k, l := benchCreate(b, s, "s1")
		p := bytes.Repeat([]byte("x"), 1<<20)
		if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token}, journal.Batch{Records: benchBatch(0, 8, p)}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := s.Read(ctx, k, 0, 0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkStat(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		k, _ := benchCreate(b, s, "s1")
		b.ReportAllocs()
		for b.Loop() {
			if _, err := s.Stat(ctx, k); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkInbox reads the inbox of a session that consumed many rows and
// holds none or a few.
func BenchmarkInbox(b *testing.B) {
	for _, open := range []int{0, 8} {
		b.Run(fmt.Sprintf("consumed5000_open%d", open), func(b *testing.B) {
			benchStores(b, func(b *testing.B, s journal.Store) {
				k, l := benchCreate(b, s, "s1")
				var head uint64
				for i := 0; i < 5000; {
					var rows []uint64
					for range 1000 {
						r, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("m", i), Payload: hello})
						if err != nil {
							b.Fatal(err)
						}
						rows = append(rows, r.Seq)
						i++
					}
					if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, journal.Batch{Records: benchBatch(head, 1, hello), Consume: rows}); err != nil {
						b.Fatal(err)
					}
					head++
				}
				for i := range open {
					if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("o", i), Payload: hello}); err != nil {
						b.Fatal(err)
					}
				}
				b.ReportAllocs()
				for b.Loop() {
					if rs, err := s.Inbox(ctx, k, 0); err != nil || len(rs) != open {
						b.Fatal(len(rs), err)
					}
				}
			})
		})
	}
}

// BenchmarkOfferConsume is one input: an offer, the read of the inbox and
// the append that consumes it.
func BenchmarkOfferConsume(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		k, l := benchCreate(b, s, "s0")
		var head uint64
		sess := 1
		b.ReportAllocs()
		for b.Loop() {
			if head == 1000 {
				b.StopTimer()
				k, l = benchCreate(b, s, fmt.Sprint("s", sess))
				sess, head = sess+1, 0
				b.StartTimer()
			}
			if _, err := s.Offer(ctx, k, journal.InboxMsg{Kind: "message", DedupeKey: fmt.Sprint("m", head), Head: json.RawMessage(`{"input_id":"i1"}`), Payload: hello}); err != nil {
				b.Fatal(err)
			}
			rs, err := s.Inbox(ctx, k, 0)
			if err != nil || len(rs) != 1 {
				b.Fatal(len(rs), err)
			}
			if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, journal.Batch{Records: benchBatch(head, 1, hello), Consume: []uint64{rs[0].Seq}}); err != nil {
				b.Fatal(err)
			}
			head++
		}
	})
}

// BenchmarkLease is a claim, a renewal and a release.
func BenchmarkLease(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		k, l := benchCreate(b, s, "s1")
		if err := s.Release(ctx, k, l.Token, time.Time{}); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			l, err := s.Claim(ctx, k, "w1", time.Minute, all)
			if err != nil {
				b.Fatal(err)
			}
			if _, _, err := s.Renew(ctx, k, l.Token, time.Minute); err != nil {
				b.Fatal(err)
			}
			if err := s.Release(ctx, k, l.Token, time.Time{}); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkList(b *testing.B) {
	for _, limit := range []int{1, 50} {
		b.Run(fmt.Sprintf("1000sessions_limit%d", limit), func(b *testing.B) {
			benchStores(b, func(b *testing.B, s journal.Store) {
				for i := range 1000 {
					benchCreate(b, s, fmt.Sprintf("s%04d", i))
				}
				b.ReportAllocs()
				for b.Loop() {
					if es, err := s.List(ctx, journal.ListQuery{Namespace: "ns", After: "s0500", Limit: limit}); err != nil || len(es) != limit {
						b.Fatal(len(es), err)
					}
				}
			})
		})
	}
}

// BenchmarkListChildren lists the 3 children of one session among 1000
// sessions of its namespace.
func BenchmarkListChildren(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		for i := range 1000 {
			h := journal.Header{Format: journal.Format, ID: fmt.Sprintf("s%04d", i), Namespace: "ns", KeyRef: "salt1", IDScheme: journal.IDSchemeI1}
			if i%400 == 1 {
				h.Lineage = &journal.Lineage{ParentSession: "p", ParentStep: "m1.c1", RootSession: "p"}
			}
			if _, err := s.Create(ctx, h); err != nil {
				b.Fatal(err)
			}
		}
		b.ReportAllocs()
		for b.Loop() {
			if es, err := s.List(ctx, journal.ListQuery{Namespace: "ns", Parent: "p"}); err != nil || len(es) != 3 {
				b.Fatal(len(es), err)
			}
		}
	})
}

func BenchmarkDue(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		for i := range 1000 {
			benchCreate(b, s, fmt.Sprintf("s%04d", i))
		}
		b.ReportAllocs()
		for b.Loop() {
			if _, err := s.Wakes().Due(ctx, t0); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func BenchmarkErase(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		i := 0
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			k, l := benchCreate(b, s, fmt.Sprint("s", i))
			benchFill(b, s, k, l, 500, 1<<10)
			i++
			b.StartTimer()
			if _, _, err := s.Erase(ctx, k, journal.Record{ID: "erase", Kind: journal.KindErasure, V: 1, Flags: journal.FlagCritical}); err != nil {
				b.Fatal(err)
			}
			b.StopTimer()
			if err := s.Delete(ctx, k); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
		}
	})
}

func BenchmarkExport(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		k, l := benchCreate(b, s, "s1")
		benchFill(b, s, k, l, 5000, 1<<10)
		b.ReportAllocs()
		for b.Loop() {
			if err := journal.Export(ctx, s, k, io.Discard); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkImport reads an export and stores it.
func BenchmarkImport(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		k, l := benchCreate(b, s, "s1")
		benchFill(b, s, k, l, 5000, 1<<10)
		var buf bytes.Buffer
		if err := journal.Export(ctx, s, k, &buf); err != nil {
			b.Fatal(err)
		}
		b.ReportAllocs()
		for b.Loop() {
			b.StopTimer()
			if err := s.Delete(ctx, k); err != nil {
				b.Fatal(err)
			}
			b.StartTimer()
			x, err := journal.ReadExport(bytes.NewReader(buf.Bytes()))
			if err != nil {
				b.Fatal(err)
			}
			if _, err := s.Import(ctx, x); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkWriters appends to many sessions at once.
func BenchmarkWriters(b *testing.B) {
	benchStores(b, func(b *testing.B, s journal.Store) {
		p := bytes.Repeat([]byte("x"), 1<<10)
		var next atomic.Int64
		b.ReportAllocs()
		b.SetParallelism(2)
		b.RunParallel(func(pb *testing.PB) {
			var k journal.SessionKey
			var l journal.Lease
			head := uint64(256)
			for pb.Next() {
				if head == 256 {
					k, l = benchCreate(b, s, fmt.Sprint("s", next.Add(1)))
					head = 0
				}
				if _, _, err := s.Append(ctx, k, journal.AppendCond{Token: l.Token, After: head}, journal.Batch{Records: benchBatch(head, 1, p)}); err != nil {
					b.Error(err)
					return
				}
				head++
			}
		})
	})
}
