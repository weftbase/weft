package thread_test

import (
	"bytes"
	"context"
	"log/slog"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// linesWith are the lines of log that contain part.
func linesWith(log *bytes.Buffer, part string) []string {
	return slices.DeleteFunc(slices.Collect(strings.Lines(log.String())), func(l string) bool { return !strings.Contains(l, part) })
}

// wantNamedFailure checks that turn failed for the prompt p, that its
// result and its end record alone name p, and that one log line does.
func wantNamedFailure(t *testing.T, s *thread.Session, turn *thread.Turn, log *bytes.Buffer, version, reason string) {
	t.Helper()
	res, _ := restOf(t, turn)
	if res.State != thread.TurnFailed || res.PromptName != "support" || res.PromptVersion != version || res.Values != nil {
		t.Errorf("Result %v, prompt %q %q, values %v; want failed, support %q, none", res.State, res.PromptName, res.PromptVersion, res.Values, version)
	}
	var named []string
	for e, err := range s.Entries(t.Context()) {
		if err != nil {
			t.Fatal(err)
		}
		if e.PromptName != "" {
			named = append(named, string(e.Kind)+"/"+e.Phase+" "+e.PromptName+" "+e.PromptVersion)
		}
	}
	if want := []string{"turn/end support " + version}; !slices.Equal(named, want) {
		t.Errorf("entries that name a prompt: %q, want %q", named, want)
	}
	lines := linesWith(log, "could not be made")
	if len(lines) != 1 {
		t.Fatalf("log lines %q, want one", lines)
	}
	for _, part := range []string{"level=WARN", "session=s1", "turn=" + turn.ID(), "prompt=support", "version=" + version, reason} {
		if !strings.Contains(lines[0], part) {
			t.Errorf("the log line %q has no %q", lines[0], part)
		}
	}
	if strings.Contains(log.String(), "Zebulon") {
		t.Errorf("the log holds a value: %s", log)
	}
}

// A run whose text could not be made says which version of the prompt it
// was: in the log, in its end record and in its Result; also a run that
// began without a prompt and could not get one.
func TestFailedPromptIsNamed(t *testing.T) {
	refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
	version := mustPrompt(t, "support", supportV1).Version()
	define := func(log *bytes.Buffer) *thread.Definition {
		return mustDefineAs(t, "support", core.New(wefttest.Script(), refund, core.Logger(slog.New(slog.NewTextHandler(log, nil)))), thread.Instructions(mustPrompt(t, "support", supportV1)))
	}
	t.Run("at the start", func(t *testing.T) {
		eachBackend(t, func(t *testing.T, st *thread.Storage) {
			var log bytes.Buffer
			def := define(&log)
			s := startAt(t, st, "s1", def)
			front := over(t, thread.JournalOf(st), thread.ExternalWorkers()).Session(s.Key())
			sent := mustSend(t, front, "hi", thread.Values(vals{"tone": "Zebulon"}))
			wakeBy(t, mustWorker(t, st, def), s)
			wantNamedFailure(t, s, s.Turn(sent.ID()), &log, version, `value \"customer\" is missing`)
		})
	})
	t.Run("in an open run", func(t *testing.T) {
		eachBackend(t, func(t *testing.T, st *thread.Storage) {
			var log bytes.Buffer
			before := mustDefineAs(t, "support", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"})), refund, core.Instructions("Help.")))
			s, w := startAt(t, st, "s1", before), mustWorker(t, st, before)
			turn := mustSend(t, s, "refund me")
			wakeBy(t, w, s)
			if err := st.ToolApproval(mustPending(t, s)[0].ID).Approve(t.Context()); err != nil {
				t.Fatal(err)
			}
			wakeBy(t, mustWorker(t, st, define(&log)), s)
			wantNamedFailure(t, s, turn, &log, version, `value \"customer\" is missing`)
		})
	})
}

// A program that went back to weft.Instructions has no use for values: one
// line for a run names those its message brought and those steered in
// before it, and a run that only clears one logs none. They stay set for a
// program with a prompt.
func TestValuesWithoutAPromptAreLogged(t *testing.T) {
	eachBackend(t, func(t *testing.T, st *thread.Storage) {
		var log bytes.Buffer
		refund := core.Tool("refund", "Refunds.", func(context.Context, struct{}) (string, error) { return "refunded", nil }, core.RequireApproval())
		m := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "refund", ID: "c1"}), wefttest.Say("done"), wefttest.Say("ok"), wefttest.Say("ok"))
		def := mustDefineAs(t, "support", core.New(m, refund, core.Instructions("Help."), core.Logger(slog.New(slog.NewTextHandler(&log, nil)))))
		s := startAt(t, st, "s1", def)
		w := mustWorker(t, st, def)
		front := over(t, thread.JournalOf(st), thread.ExternalWorkers()).Session(s.Key())
		want := func(when string, values ...string) {
			t.Helper()
			lines := linesWith(&log, "were not used")
			if len(lines) != len(values) {
				t.Fatalf("%s: log lines %q, want %d", when, lines, len(values))
			}
			for i, v := range values {
				if !strings.Contains(lines[i], "values=\"["+v+"]\"") && !strings.Contains(lines[i], "values=["+v+"]") || !strings.Contains(lines[i], "session=s1") || !strings.Contains(lines[i], "has no prompt") {
					t.Errorf("%s: the log line %q does not name %s", when, lines[i], v)
				}
			}
			if strings.Contains(log.String(), "Zebulon") {
				t.Errorf("%s: the log holds a value: %s", when, &log)
			}
			log.Reset()
		}
		mustSend(t, front, "one", thread.Values(vals{"customer": "Zebulon", "vip": true, "gone": nil}))
		wakeBy(t, w, s)
		want("the first run", "customer vip")
		mustSend(t, front, "wait", thread.BusySteer, thread.Values(vals{"tone": "Zebulon"}))
		wakeBy(t, w, s)
		if err := st.ToolApproval(mustPending(t, s)[0].ID).Approve(t.Context()); err != nil {
			t.Fatal(err)
		}
		wakeBy(t, w, s)
		want("a steer")
		mustSend(t, front, "two")
		wakeBy(t, w, s)
		want("the run after a steer", "tone")
		mustSend(t, front, "three", thread.Values(vals{"vip": nil}))
		wakeBy(t, w, s)
		want("a run with nothing new")

		pm := wefttest.Script(wefttest.Say("ok"))
		again := mustDefineAs(t, "support", core.New(pm, refund), thread.Instructions(mustPrompt(t, "support", supportV2)))
		mustSend(t, front, "four")
		wakeBy(t, mustWorker(t, st, again), s)
		if got := systems(pm); !reflect.DeepEqual(got, []string{"v2 serves Zebulon, Zebulon."}) {
			t.Errorf("with a prompt again the model was sent %q", got)
		}
	})
}
