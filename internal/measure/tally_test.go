package measure

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"path"
	"runtime"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// tally is a journal.Store that counts every method of the interface
// (List, Import, Erase and Wakes().Due included, which countingStore
// leaves out) and logs each call with its arguments, a digest of what it
// returned (or its error) and the weft code that made it, so that a
// wake's reads can be checked for the same data read twice.
type tally struct {
	journal.Store
	// light: count and log the calls, but digest nothing (a digest of a
	// whole capped session is costly).
	light bool
	mu    sync.Mutex
	calls []call
}

// call is one store call as tally saw it.
type call struct {
	method string
	args   string // the query: key and the method's own arguments
	digest string // sha256 of what it returned (reads only), "" on error
	recs   [2]uint64
	err    error
	caller string
}

// writes are the methods that change a session.
var writes = map[string]bool{"Create": true, "Import": true, "Claim": true, "Renew": true, "Release": true,
	"Append": true, "Offer": true, "Erase": true, "Delete": true}

func newTally(s journal.Store) *tally { return &tally{Store: s} }

func (t *tally) note(method, args string, out any, err error) {
	c := call{method: method, args: args, err: err, caller: callerOf()}
	switch {
	case writes[method], t.light:
	case err != nil:
		c.digest = "err: " + err.Error()
	default:
		b, _ := json.Marshal(out)
		sum := sha256.Sum256(b)
		c.digest = fmt.Sprintf("%x", sum[:8])
	}
	if rs, ok := out.([]journal.StoredRecord); ok && len(rs) > 0 {
		c.recs = [2]uint64{rs[0].Seq, rs[len(rs)-1].Seq}
	}
	t.mu.Lock()
	t.calls = append(t.calls, c)
	t.mu.Unlock()
}

// take returns the calls since the last take and forgets them.
func (t *tally) take() []call {
	t.mu.Lock()
	defer t.mu.Unlock()
	cs := t.calls
	t.calls = nil
	return cs
}

// callerOf names the weft code that called the store: up to four frames
// of the module outside this package and the stores, innermost first.
func callerOf() string {
	pcs := make([]uintptr, 32)
	n := runtime.Callers(4, pcs)
	fr := runtime.CallersFrames(pcs[:n])
	var out []string
	for {
		f, more := fr.Next()
		fn := f.Function
		if strings.Contains(fn, "weftbase/weft/") && !strings.Contains(fn, "internal/measure") &&
			!strings.Contains(fn, "journal/sqlitestore") && !strings.Contains(fn, "journal/memstore") {
			name := fn[strings.LastIndex(fn, "/")+1:]
			out = append(out, fmt.Sprintf("%s(%s:%d)", name, path.Base(f.File), f.Line))
			if len(out) == 8 {
				break
			}
		}
		if !more {
			break
		}
	}
	return strings.Join(out, " < ")
}

func keyArg(k journal.SessionKey) string { return k.Namespace + "/" + k.ID }

func (t *tally) Create(ctx context.Context, h journal.Header) (journal.Header, error) {
	out, err := t.Store.Create(ctx, h)
	t.note("Create", h.Namespace+"/"+h.ID, nil, err)
	return out, err
}

func (t *tally) Import(ctx context.Context, x journal.Exported) (journal.Header, error) {
	out, err := t.Store.Import(ctx, x)
	t.note("Import", "", nil, err)
	return out, err
}

func (t *tally) Stat(ctx context.Context, k journal.SessionKey) (journal.Stat, error) {
	out, err := t.Store.Stat(ctx, k)
	t.note("Stat", keyArg(k), out, err)
	return out, err
}

func (t *tally) Read(ctx context.Context, k journal.SessionKey, after uint64, limit int) ([]journal.StoredRecord, error) {
	out, err := t.Store.Read(ctx, k, after, limit)
	t.note("Read", fmt.Sprintf("%s after=%d limit=%d", keyArg(k), after, limit), out, err)
	return out, err
}

func (t *tally) Claim(ctx context.Context, k journal.SessionKey, holder string, ttl time.Duration, r journal.ReaderRange) (journal.Lease, error) {
	out, err := t.Store.Claim(ctx, k, holder, ttl, r)
	t.note("Claim", keyArg(k), nil, err)
	return out, err
}

func (t *tally) Renew(ctx context.Context, k journal.SessionKey, token string, ttl time.Duration) (time.Time, time.Time, error) {
	a, b, err := t.Store.Renew(ctx, k, token, ttl)
	t.note("Renew", keyArg(k), nil, err)
	return a, b, err
}

func (t *tally) Release(ctx context.Context, k journal.SessionKey, token string, wake time.Time) error {
	err := t.Store.Release(ctx, k, token, wake)
	t.note("Release", keyArg(k), nil, err)
	return err
}

func (t *tally) Append(ctx context.Context, k journal.SessionKey, c journal.AppendCond, b journal.Batch) ([]uint64, time.Time, error) {
	seqs, at, err := t.Store.Append(ctx, k, c, b)
	t.note("Append", fmt.Sprintf("%s records=%d", keyArg(k), len(b.Records)), nil, err)
	return seqs, at, err
}

func (t *tally) Offer(ctx context.Context, k journal.SessionKey, m journal.InboxMsg) (journal.InboxRow, error) {
	out, err := t.Store.Offer(ctx, k, m)
	t.note("Offer", keyArg(k), nil, err)
	return out, err
}

func (t *tally) Inbox(ctx context.Context, k journal.SessionKey, limit int) ([]journal.InboxRow, error) {
	out, err := t.Store.Inbox(ctx, k, limit)
	t.note("Inbox", fmt.Sprintf("%s limit=%d", keyArg(k), limit), out, err)
	return out, err
}

func (t *tally) Erase(ctx context.Context, k journal.SessionKey, r journal.Record) (uint64, time.Time, error) {
	seq, at, err := t.Store.Erase(ctx, k, r)
	t.note("Erase", keyArg(k), nil, err)
	return seq, at, err
}

func (t *tally) Delete(ctx context.Context, k journal.SessionKey) error {
	err := t.Store.Delete(ctx, k)
	t.note("Delete", keyArg(k), nil, err)
	return err
}

func (t *tally) List(ctx context.Context, q journal.ListQuery) ([]journal.ListEntry, error) {
	out, err := t.Store.List(ctx, q)
	t.note("List", fmt.Sprintf("%+v", q), out, err)
	return out, err
}

func (t *tally) Wakes() journal.Wakes {
	w := t.Store.Wakes()
	if w == nil {
		return nil
	}
	return tallyWakes{w, t}
}

type tallyWakes struct {
	journal.Wakes
	t *tally
}

func (w tallyWakes) Due(ctx context.Context, before time.Time) ([]journal.SessionKey, error) {
	out, err := w.Wakes.Due(ctx, before)
	w.t.note("Due", "", out, err)
	return out, err
}

// byMethod counts cs per method, in a fixed order.
func byMethod(cs []call) (string, int) {
	m := map[string]int{}
	for _, c := range cs {
		m[c.method]++
	}
	var ks []string
	for k := range m {
		ks = append(ks, k)
	}
	sort.Strings(ks)
	var parts []string
	for _, k := range ks {
		parts = append(parts, fmt.Sprintf("%s=%d", k, m[k]))
	}
	return strings.Join(parts, " "), len(cs)
}

// repeats lists the reads of cs that returned the same data as an
// earlier read of the same query: "no write between" when nothing was
// written in between (the second read learned nothing), and the records
// a Read returned that an earlier Read had already returned.
func repeats(cs []call) []string {
	type seen struct {
		i      int
		digest string
	}
	last := map[string]seen{}
	var out []string
	var readTo uint64 // highest seq any Read returned so far
	for i, c := range cs {
		if writes[c.method] {
			continue
		}
		if c.method == "Read" && c.recs[1] > 0 && c.recs[0] <= readTo {
			out = append(out, fmt.Sprintf("#%d Read re-returns seqs %d..%d (already read up to %d) from %s", i+1, c.recs[0], min(c.recs[1], readTo), readTo, c.caller))
		}
		if c.method == "Read" {
			readTo = max(readTo, c.recs[1])
		}
		q := c.method + " " + c.args
		if s, ok := last[q]; ok && s.digest == c.digest {
			between := "no write between"
			for _, d := range cs[s.i+1 : i] {
				if writes[d.method] {
					between = "after a " + d.method
					break
				}
			}
			out = append(out, fmt.Sprintf("#%d %s same result as #%d (%s): %s", i+1, c.method, s.i+1, between, c.caller))
		}
		last[q] = seen{i, c.digest}
	}
	return out
}

// logCalls writes cs, one line each, to t's log.
func logCalls(t *testing.T, label string, cs []call) {
	t.Helper()
	for i, c := range cs {
		e := ""
		if c.err != nil {
			e = " err=" + c.err.Error()
		}
		t.Logf("%s #%d %s %s%s <- %s", label, i+1, c.method, c.args, e, c.caller)
	}
}
