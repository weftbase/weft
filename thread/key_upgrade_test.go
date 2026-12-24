package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/thread"
)

// testdata/unapplied-commands-0.27-pre.json holds a session the build
// before every command took an IdempotencyKey wrote, and the inbox rows
// it offered that no wake applied: a Send under RequestID("r1"), a
// Steer of its turn under key "s1", a Grant under "g1", a Revoke of it
// under "v1" (that build ignored a Revoke's key: its row key derives
// from the grant) and a Cancel of a second, queued turn under "c1"
// (ignored likewise: its row key derives from the turn).
type unappliedFixture struct {
	Export string `json:"export"`
	Rows   []struct {
		Kind      string          `json:"kind"`
		DedupeKey string          `json:"dedupe_key"`
		From      string          `json:"from"`
		Target    string          `json:"target"`
		Attempt   uint32          `json:"attempt"`
		Head      json.RawMessage `json:"head"`
		Payload   []byte          `json:"payload"`
	} `json:"rows"`
	TurnA string `json:"turn_a"`
	TurnB string `json:"turn_b"`
	Grant string `json:"grant"`
}

// Rows the build before offered are applied once by this one, and its
// retries of them under the same keys: a Send, Steer and Grant keep their
// key form ("req:" digest), so a retry is the first row and returns the
// first result; a Revoke's and a Cancel's key was derived from the
// grant and the turn, so a retry with the key offers a row of its own:
// the second revocation applies to nothing (an inbox note), the second
// cancel is recorded beside the first, and the grant is revoked once,
// the turn dropped once (one start, one end). On memory and SQLite.
func TestUnappliedRowsOfThePreviousBuildApplyOnce(t *testing.T) {
	b, err := os.ReadFile(filepath.Join("testdata", "unapplied-commands-0.27-pre.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fx unappliedFixture
	if err := json.Unmarshal(b, &fx); err != nil {
		t.Fatal(err)
	}
	eachJournal(t, func(t *testing.T, open openJournal) {
		ctx := context.Background()
		clock := newFakeClock()
		js := open(t, clock.Now)
		back := over(t, js, thread.WithClock(clock))
		front := over(t, js, thread.WithClock(clock), thread.ExternalWorkers())
		k, err := back.Import(ctx, bytes.NewReader([]byte(fx.Export)))
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range fx.Rows {
			head, err := journal.Canonicalize(r.Head) // the fixture's JSON is indented
			if err != nil {
				t.Fatal(err)
			}
			if _, err := js.Offer(ctx, k, journal.InboxMsg{Kind: r.Kind, DedupeKey: r.DedupeKey, From: r.From, Target: r.Target,
				Attempt: r.Attempt, Head: head, Payload: r.Payload}); err != nil {
				t.Fatalf("offer %s: %v", r.Kind, err)
			}
		}
		run := quorumRunTool(&cmdLog{}, 1)
		def := mustDefineAs(t, "fixture", core.New(wefttest.Script(wefttest.Say("one"), wefttest.Say("two")), run))
		w := mustWorker(t, back, def)
		s := front.Session(k)
		rows := func() uint64 {
			st, err := js.Stat(ctx, k)
			if err != nil {
				t.Fatal(err)
			}
			return st.InboxSeq
		}
		before := rows()

		turn, err := s.Send(ctx, core.User("hello"), thread.IdempotencyKey("r1"))
		if err != nil || turn.ID() != fx.TurnA {
			t.Fatalf("Send retry = %v, %v; want turn %s", turn, err, fx.TurnA)
		}
		if err := s.Turn(fx.TurnA).Steer(ctx, core.User("use the canary"), thread.IdempotencyKey("s1")); err != nil {
			t.Fatal(err)
		}
		if id, err := s.Grant(ctx, thread.Grant{Tool: "run"}, thread.IdempotencyKey("g1")); err != nil || id != fx.Grant {
			t.Fatalf("Grant retry = %q, %v; want %q", id, err, fx.Grant)
		}
		if got := rows() - before; got != 0 {
			t.Fatalf("the retries of Send, Steer and Grant offered %d rows, want none", got)
		}
		if err := s.Revoke(ctx, fx.Grant, thread.IdempotencyKey("v1")); err != nil {
			t.Fatal(err)
		}
		if err := s.Turn(fx.TurnB).Cancel(ctx, thread.IdempotencyKey("c1")); err != nil {
			t.Fatal(err)
		}
		if got := rows() - before; got != 2 {
			t.Fatalf("the retries of Revoke and Cancel offered %d rows, want one each (their key form changed)", got)
		}

		for range 10 {
			due, err := w.Due(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if len(due) == 0 {
				break
			}
			for _, d := range due {
				if _, err := w.Wake(ctx, d); err != nil {
					t.Fatal(err)
				}
			}
		}
		count := map[string]int{}
		for _, e := range mustEntries(t, s) {
			count[e.Kind+"/"+e.Phase]++
		}
		want := map[string]int{"turn/start": 2, "turn/end": 2, "steer/": 1, "grant/": 1, "grant_revoked/": 1, "cancel/": 2, "inbox/note": 1}
		for kp, n := range want {
			if count[kp] != n {
				t.Errorf("%s: %d records, want %d (all: %v)", kp, count[kp], n, count)
			}
		}
		if res, err := s.Turn(fx.TurnA).Wait(ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn A = %+v, %v; want answered", res, err)
		}
		if st, err := s.Turn(fx.TurnB).State(ctx); err != nil || st != thread.TurnDropped {
			t.Fatalf("turn B = %v, %v; want dropped", st, err)
		}
		if g := mustGrants(t, s)[fx.Grant]; !g.Revoked {
			t.Fatalf("grant = %+v, want revoked", g)
		}
	})
}
