package thread_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// An engine error reaches a caller only through thread (or
// pool), so its text reads as one chain under "thread:", with no
// "engine:" inside it.
func TestErrorTextsReadAsOneChain(t *testing.T) {
	ctx := context.Background()
	st := thread.Memory()
	s := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("test-agent")))
	parked, _ := parkedSession(t, thread.Memory())
	erased := mustCreateManual(t, ctx, st, core.New(wefttest.Script(), core.Name("erased-agent")))
	if err := st.Session(thread.SessionKey{ID: erased.Key().ID}).Erase(ctx, "op"); err != nil {
		t.Fatal(err)
	}
	id := func(err error, ids ...string) string {
		if err == nil {
			return "<nil>"
		}
		msg := err.Error()
		for _, x := range ids {
			msg = strings.ReplaceAll(msg, x, "<id>")
		}
		return msg
	}
	cases := []struct {
		name, got, want string
	}{
		{"ApprovalExpiry over the cap", id(func() error {
			_, err := thread.Define("test-agent", core.New(wefttest.Script()), thread.ApprovalExpiry(2400*time.Hour))
			return err
		}()), `thread: define "test-agent": ApprovalExpiry(2400h0m0s): out of range: 0 (the default, 24h0m0s) or from 1ms to 2160h0m0s`},
		{"Send of a non-user message", id(func() error {
			_, err := s.Send(ctx, core.Assistant("hi"))
			return err
		}(), s.Key().ID), `thread: send of "<id>": bad input: input role "assistant", want "user"`},
		{"Label of no record", id(s.Label(ctx, "r_none", "x"), s.Key().ID),
			`thread: label of "<id>": no such entry: record "r_none"`},
		{"Path of no record", id(func() error { _, err := s.Path(ctx, "r_none"); return err }(), s.Key().ID),
			`thread: path of "<id>": no such entry: record "r_none"`},
		{"Fork of no record", id(func() error { _, err := s.Fork(ctx, "r_none"); return err }(), s.Key().ID),
			`thread: fork of "<id>": no such entry: record "r_none"`},
		{"Revoke of no grant", id(s.Revoke(ctx, "g_none"), s.Key().ID),
			`thread: revoke of "<id>": no such entry: grant "g_none"`},
		{"Worker wake with a budget no step fits", id(func() error {
			_, err := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent")))).
				Wake(ctx, thread.SessionKey{ID: s.Key().ID}, thread.WakeBudget(time.Second))
			return err
		}(), s.Key().ID),
			`thread: wake of "<id>": the wake budget cannot fit a step: model timeout 0s, budget 1s`},
		{"Branch while parked", id(parked.Branch(ctx, ""), parked.Key().ID), ""},
		{"Start with a bad id", id(func() error {
			_, err := st.Session(thread.SessionKey{ID: "bad id!"}).Start(ctx, mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent"))))
			return err
		}()), `thread: start of "bad id!": bad input: journal: bad id: the session id holds ' '`},
		{"Start of an erased session", id(func() error {
			_, err := erased.Start(ctx, mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent"))))
			return err
		}(), erased.Key().ID), `thread: start of "<id>": session erased`},
	}
	closed := thread.Memory()
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	var none *thread.Storage
	watched := thread.Memory()
	w := mustCreateManual(t, ctx, watched, core.New(wefttest.Script(), core.Name("test-agent")))
	seq := w.Watch(ctx)
	ended := make(chan error, 1)
	go func() {
		for _, err := range seq {
			if err != nil {
				ended <- err
				return
			}
		}
		ended <- nil
	}()
	if err := watched.Close(); err != nil {
		t.Fatal(err)
	}
	watchErr := within(t, ended, 5*time.Second, "the end of a watch whose Storage closed")
	cases = append(cases, []struct {
		name, got, want string
	}{
		{"Erase on a closed Storage", id(closed.Session(thread.SessionKey{Namespace: "acme", ID: "nope"}).Erase(ctx, "op")),
			`thread: erase of "acme~nope": the Storage is closed`},
		{"Erase with no operator", id(st.Session(thread.SessionKey{ID: "nope"}).Erase(ctx, "")),
			`thread: erase of "nope": bad input: no operator id: pass the Actor of the operator who asked for the erasure`},
		{"Delete on a nil Storage", id(none.Session(thread.SessionKey{ID: "nope"}).Delete(ctx)),
			`thread: delete of "nope": nil storage: pass a Storage that Memory, SQLite or NewStorage returned`},
		{"Export of a missing namespaced session", id(st.Session(thread.SessionKey{Namespace: "acme", ID: "nope"}).Export(ctx, io.Discard)),
			`thread: export of "acme~nope": session not found`},
		{"Watch whose Storage closed", id(watchErr, w.Key().ID), `thread: watch of "<id>": the Storage is closed`},
	}...)
	answered := mustCreate(t, ctx, st, core.New(wefttest.Script(wefttest.Say("hi")), core.Name("answering-agent")))
	turn, err := answered.Send(ctx, core.User("hi"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := turn.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	ghost := s.Turn("t_none")
	cases = append(cases, []struct {
		name, got, want string
	}{
		{"State of an unknown turn", id(func() error { _, err := ghost.State(ctx); return err }(), s.Key().ID), `thread: state of turn "t_none" of "<id>": no such turn`},
		{"Wait for an unknown turn", id(func() error { _, err := ghost.Wait(ctx); return err }(), s.Key().ID), `thread: wait of turn "t_none" of "<id>": no such turn`},
		{"Steer of an unknown turn", id(ghost.Steer(ctx, core.User("x")), s.Key().ID), `thread: steer of turn "t_none" of "<id>": no such turn`},
		{"Cancel of an unknown turn", id(ghost.Cancel(ctx), s.Key().ID), `thread: cancel of turn "t_none" of "<id>": no such turn`},
		{"Steer of an ended turn", id(turn.Steer(ctx, core.User("x")), turn.ID(), answered.Key().ID), `thread: steer of turn "<id>" of "<id>": the turn has ended: it is answered`},
	}...)
	for _, c := range cases {
		if strings.Contains(c.got, "engine") {
			t.Errorf("%s: %q names the engine", c.name, c.got)
		}
		if c.want != "" && c.got != c.want {
			t.Errorf("%s:\n got %s\nwant %s", c.name, c.got, c.want)
		}
	}
}
