package thread_test

import (
	"bytes"
	"os"
	"slices"
	"strings"
	"testing"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/thread/threadtest"
)

// The notice-era fixtures are sessions weft 0.28.1 exported, each "s1" of
// the definition "lead" and its child, whose answer was delivered with the
// notice in 0.28's words ("[weft] Helper ..."). They are never regenerated:
//
//   - read: the model read the notice and the answer; the session is at rest.
//   - unread: the notice steered a turn that waits for a person's approval
//     of the lead's own refund call.
//   - asked: the process died during the model call that reads the notice.
//   - reading: it died after the call of research_result had started.
const eraNotice = `[weft] Helper "research" (session ID) has finished. Call research_result with id "ID" to read its answer.`

// noticeEra imports the fixture name, the lead's records first.
func noticeEra(t *testing.T, st *thread.Storage, name string) (lead *thread.Session, notice string) {
	t.Helper()
	k := importFixture(t, t.Context(), st, "testdata/notice-era-"+name+"-lead.jsonl")
	ck := importFixture(t, t.Context(), st, "testdata/notice-era-"+name+"-child.jsonl")
	return st.Session(k), strings.ReplaceAll(eraNotice, "ID", ck.ID)
}

// noticeEraGoesOn serves s with the definition its program had (with the
// lead's own refund tool when refund is set), approves what waits, sends
// one message more, and fails unless the model is asked steps times, each
// time with the stored texts first and as stored.
func noticeEraGoesOn(t *testing.T, st *thread.Storage, s *thread.Session, refund bool, steps int) {
	t.Helper()
	ctx := t.Context()
	stored := contextTexts(s)
	m := play(slices.Repeat([]func(core.ModelRequest) wefttest.Step{say("done")}, steps)...)
	agent := core.New(m)
	if refund {
		agent = core.New(m, quorumRefundTool(&ranLog{}, 1))
	}
	child, _, _ := gatedChild(t)
	w := mustWorker(t, st, mustDefineAs(t, "lead", agent, thread.Subagent("research", "Research a question.", child, notify...)))
	threadtest.RunWorker(t, w)
	threadtest.WaitIdle(t, w)
	for _, a := range pendingNow(s) {
		if err := st.ToolApproval(a.ID).Approve(ctx, thread.Actor("person")); err != nil {
			t.Fatal(err)
		}
	}
	threadtest.WaitIdle(t, w)
	if _, err := s.Send(ctx, core.User("and now?")); err != nil {
		t.Fatal(err)
	}
	threadtest.WaitIdle(t, w)
	reqs := m.requests()
	if len(reqs) != steps {
		t.Fatalf("the model was asked %d times, want %d", len(reqs), steps)
	}
	for i, req := range reqs {
		var texts []string
		for _, x := range req.Messages {
			if x.Text() != "" {
				texts = append(texts, x.Text())
			}
		}
		if len(texts) < len(stored) || !slices.Equal(texts[:len(stored)], stored) {
			t.Errorf("request %d shows %q, want first the stored %q", i, texts, stored)
		}
	}
	if texts := contextTexts(s); texts[len(texts)-1] != "done" {
		t.Errorf("the session ends with %q, want the model's answer", texts[len(texts)-1])
	}
}

// A session with the notice in 0.28's words reads, exports, imports, forks
// and goes on with that text: nothing makes it again from the records.
func TestNoticeOf028StaysAsStored(t *testing.T) {
	for _, c := range []struct {
		name  string
		steps int // the model steps left, one of them for the message sent
		fork  int // those of its fork, with the step the origin goes on with beside it
	}{{"read", 1, 1}, {"unread", 2, 2}, {"asked", 2, 3}, {"reading", 2, 3}} {
		t.Run(c.name, func(t *testing.T) {
			ctx := t.Context()
			st := fixtureStorage()
			s, old := noticeEra(t, st, c.name)
			want := []string{old}
			if got := notices(s); !slices.Equal(got, want) {
				t.Fatalf("notices %q, want %q", got, want)
			}
			stored, err := os.ReadFile("testdata/notice-era-" + c.name + "-lead.jsonl")
			if err != nil {
				t.Fatal(err)
			}
			var b bytes.Buffer
			if err := s.Export(ctx, &b); err != nil {
				t.Fatal(err)
			}
			if _, recs, _ := bytes.Cut(stored, []byte("\n")); !bytes.HasSuffix(b.Bytes(), recs) {
				t.Error("the export's records are not the stored bytes")
			}
			other := fixtureStorage()
			k, err := other.Import(ctx, &b)
			if err != nil {
				t.Fatal(err)
			}
			es := mustEntries(t, other.Session(k))
			third := fixtureStorage()
			origin, _ := noticeEra(t, third, c.name)
			fork, err := origin.Fork(ctx, es[len(es)-1].ID)
			if err != nil {
				t.Fatal(err)
			}
			for _, x := range []struct {
				how   string
				st    *thread.Storage
				s     *thread.Session
				steps int
			}{{"stored", st, s, c.steps}, {"imported again", other, other.Session(k), c.steps}, {"forked", third, fork, c.fork}} {
				t.Run(x.how, func(t *testing.T) {
					noticeEraGoesOn(t, x.st, x.s, c.name == "unread", x.steps)
					if got := notices(x.s); !slices.Equal(got, want) {
						t.Errorf("notices %q at the end, want %q alone", got, want)
					}
				})
			}
			if c.name != "reading" {
				return
			}
			// The words of the controls' id field changed with 0.29, so
			// their schema did: a control's call that was open at the
			// update is not run again, as for any tool whose schema
			// changes under an open run. The model may call it again.
			if r, ok := resultOf(s, "r1"); !ok || !r.IsError || !strings.Contains(r.Content, `tool "research_result" input schema changed`) {
				t.Errorf("the open control call reads %+v, want unknown for its changed schema", r)
			}
		})
	}
}
