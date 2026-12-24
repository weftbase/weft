package thread_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// A write repeated under its key applies once, also in a store the session
// was imported into, which holds its records and not its inbox. The key with
// other content is refused in both.
func TestKeyedWriteRepeatedAfterAnImport(t *testing.T) {
	ctx := context.Background()
	key := thread.IdempotencyKey("once")
	for _, tc := range []struct {
		verb, kind string
		open       bool // the turn is open, waiting for an approval
		write      func(s *thread.Session, turn, start string) error
		other      func(s *thread.Session, turn, start string) error // the same key, other content
	}{
		{"Steer", "steer", true, func(s *thread.Session, turn, _ string) error {
			return s.Turn(turn).Steer(ctx, core.User("by the way"), key)
		}, func(s *thread.Session, turn, _ string) error {
			return s.Turn(turn).Steer(ctx, core.User("something else"), key)
		}},
		{"Label", "label", false, func(s *thread.Session, _, start string) error { return s.Label(ctx, start, "here", key) },
			func(s *thread.Session, _, start string) error { return s.Label(ctx, start, "there", key) }},
		{"Pin", "pin", false, func(s *thread.Session, _, start string) error { return s.Pin(ctx, start, key) },
			func(s *thread.Session, _, _ string) error {
				for _, e := range mustEntries(t, s) {
					if e.Kind == "model" && strings.Contains(e.ID, "/result/") {
						return s.Pin(ctx, e.ID, key)
					}
				}
				return errors.New("no answer to pin")
			}},
		{"SetInfo", "info", false, func(s *thread.Session, _, _ string) error { return s.SetInfo(ctx, thread.Title("t"), key) },
			func(s *thread.Session, _, _ string) error { return s.SetInfo(ctx, thread.Title("u"), key) }},
		{"AddRecord", "custom", false, func(s *thread.Session, _, _ string) error {
			return s.AddRecord(ctx, "app/x", json.RawMessage(`{"n":1}`), key)
		}, func(s *thread.Session, _, _ string) error {
			return s.AddRecord(ctx, "app/y", json.RawMessage(`{"n":1}`), key)
		}},
		{"AddMessage", "custom_message", false, func(s *thread.Session, _, _ string) error {
			return s.AddMessage(ctx, "app/x", core.User("note"), key)
		}, func(s *thread.Session, _, _ string) error {
			return s.AddMessage(ctx, "app/x", core.User("another"), key)
		}},
	} {
		t.Run(tc.verb, func(t *testing.T) {
			eachJournal(t, func(t *testing.T, open openJournal) {
				agent, _ := refundAgent(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done"))
				def := mustDefineAs(t, "bot", agent)
				st := over(t, open(t, time.Now))
				s, w := st.Session(thread.SessionKey{ID: "s"}), mustWorker(t, st, def)
				if _, err := s.Start(ctx, def); err != nil {
					t.Fatal(err)
				}
				turn := mustSend(t, s, "hello")
				wakeBy(t, w, s)
				if !tc.open {
					if err := turn.Cancel(ctx); err != nil {
						t.Fatal(err)
					}
					wakeBy(t, w, s)
				}
				start := ""
				count := func(s *thread.Session) (n int) {
					for _, e := range mustEntries(t, s) {
						if e.Kind == tc.kind {
							n++
						}
						if e.Kind == "turn" && start == "" {
							start = e.ID
						}
					}
					return n
				}
				count(s)
				write := func(s *thread.Session) {
					t.Helper()
					if err := tc.write(s, turn.ID(), start); err != nil {
						t.Fatal(err)
					}
					if err := tc.other(s, turn.ID(), start); !errors.Is(err, thread.ErrConflict) {
						t.Errorf("the key with other content: %v, want ErrConflict", err)
					}
				}
				write(s)
				wakeBy(t, w, s)
				if n := count(s); n != 1 {
					t.Fatalf("%d %s records before the export, want 1", n, tc.kind)
				}
				to := over(t, open(t, time.Now))
				if _, err := to.Import(ctx, bytes.NewReader(exported(t, ctx, s))); err != nil {
					t.Fatal(err)
				}
				s, w = to.Session(s.Key()), mustWorker(t, to, def)
				write(s)
				wakeBy(t, w, s)
				if n := count(s); n != 1 {
					t.Errorf("%d %s records after the repeat, want 1", n, tc.kind)
				}
			})
		})
	}
}
