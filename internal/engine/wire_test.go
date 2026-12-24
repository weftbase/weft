package engine_test

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"testing"

	antsdk "github.com/anthropics/anthropic-sdk-go"
	antopt "github.com/anthropics/anthropic-sdk-go/option"
	openaisdk "github.com/openai/openai-go"
	openaiopt "github.com/openai/openai-go/option"
	"google.golang.org/genai"

	"github.com/weftbase/weft/anthropic"
	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/google"
	. "github.com/weftbase/weft/internal/engine"
	. "github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/openai"
)

// adapters are the three forms a transcript goes out in, by the member
// of the request body that holds the messages.
var adapters = map[string]string{"openai": "messages", "anthropic": "messages", "google": "contents"}

// wire gives the request body each adapter sends for a transcript, taken
// by a server on this machine that refuses every request.
type wire struct {
	t      *testing.T
	body   []byte
	models map[string]core.Model
}

func newWire(t *testing.T) *wire {
	t.Helper()
	w := &wire{t: t}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		w.body, _ = io.ReadAll(r.Body)
		rw.Header().Set("Content-Type", "application/json")
		rw.WriteHeader(http.StatusBadRequest)
		_, _ = io.WriteString(rw, `{"error":{"message":"enough"}}`)
	}))
	t.Cleanup(srv.Close)
	oc := openaisdk.NewClient(openaiopt.WithBaseURL(srv.URL), openaiopt.WithAPIKey("test"), openaiopt.WithMaxRetries(0))
	ac := antsdk.NewClient(antopt.WithBaseURL(srv.URL), antopt.WithAPIKey("test"), antopt.WithMaxRetries(0))
	gc, err := genai.NewClient(ctx, &genai.ClientConfig{APIKey: "test", Backend: genai.BackendGeminiAPI, HTTPOptions: genai.HTTPOptions{BaseURL: srv.URL}})
	if err != nil {
		t.Fatal(err)
	}
	w.models = map[string]core.Model{"openai": openai.Model("m", openai.Client(&oc)), "anthropic": anthropic.Model("m", anthropic.Client(&ac)),
		"google": google.Model("gemini-3-pro", google.Client(gc))}
	return w
}

// sent is the body adapter sends for msgs.
func (w *wire) sent(adapter string, msgs []core.Message) []byte {
	w.t.Helper()
	w.body = nil
	for range w.models[adapter].Stream(ctx, core.ModelRequest{Messages: msgs}) { // refused
	}
	if !json.Valid(w.body) {
		w.t.Fatalf("%s sent %q", adapter, w.body)
	}
	return w.body
}

func (b *jb) reads(step string) *jb {
	return b.add(journal.KindModel, journal.PhaseIntent, step, 1, 0, struct{}{}, `{}`)
}

// last is the id of the last record.
func (b *jb) last() string { return b.recs[len(b.recs)-1].ID }

func (b *jb) leafTo(target string) *jb {
	return b.add(journal.KindLeaf, "", "", 0, journal.FlagCritical, journal.LeafHead{Target: target}, `{}`)
}

func (b *jb) branchSummary(from, text string) *jb {
	return b.add(journal.KindBranchSummary, "", "", 0, journal.FlagCritical, journal.BranchSummaryHead{From: from}, `"`+text+`"`)
}

func (b *jb) summary(firstKept string, pinned ...string) *jb {
	return b.add(journal.KindCompaction, "", "", 0, journal.FlagCritical,
		journal.CompactionHead{Reason: journal.CompactManual, FirstKept: firstKept, Pinned: pinned}, `{"summary":"SUMMARY"}`)
}

// say is one whole turn answered with text.
func (b *jb) say(turn, text string) *jb {
	b.startTurn(turn, turn, "ask "+turn, LoopProto)
	return b.reads("m-"+turn).model("m-"+turn, Say(text)).end("")
}

// plainSession holds every kind of record a transcript is made of and an
// `unknown` result nobody answered, but no late answer that applies: the
// one it has is an older attempt's.
func plainSession() []journal.StoredRecord {
	b := (&jb{}).turn().steer("t1", "2", "first <&>").reads("m1").model("m1", threeCalls)
	pinned := b.last()
	b.intent("m1", "c1", "lookup", journal.ClassSafe, 1).
		intent("m1", "c1", "lookup", journal.ClassSafe, 2).
		intent("m1", "c2", "charge", journal.ClassKeyed, 1).
		intent("m1", "c3", "email", journal.ClassNever, 1).
		resultP("m1.c1", 1, journal.ToolOK, true, `"old"`).
		resultP("m1.c1", 2, journal.ToolOK, false, `{"found":[1,2.5]}`).
		resultP("m1.c2", 1, journal.ToolError, false, `{"error":"declined"}`).
		resultP("m1.c3", 1, journal.ToolUnknown, false, `{"error":"outcome unknown","detail":"no answer"}`).
		steer("t1", "3", "while tools ran").
		reads("m2").model("m2", Say("done")).end("")
	shared := b.last()
	b.say("t2", "left").leafTo(shared).branchSummary(shared, "they tried left")
	b.add(journal.KindCustomMessage, "", "", 0, journal.FlagCritical, journal.CustomHead{Kind: "note"}, Input("a note"))
	kept := "r" + strconv.Itoa(len(b.recs)+1)
	b.say("t3", "right")
	b.add(journal.KindPin, "", "", 0, journal.FlagCritical, journal.PinHead{Target: pinned}, `{}`)
	return b.summary(kept, pinned).say("t4", "ok").recs
}

// foldAt is the fold of the first n records.
func foldAt(t *testing.T, recs []journal.StoredRecord, n int) State {
	t.Helper()
	s, err := Fold("s1", recs[:n])
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// A session with no late answer sends each provider the bytes weft sent
// before a late answer had a place of its own, at every model call. The
// files were written by the code before that change and are never written
// again.
func TestNoLateAnswerKeepsItsWireBytes(t *testing.T) {
	w := newWire(t)
	sessions := map[string][]journal.StoredRecord{"plain": plainSession(), "v0.28.1": noPromptSession(t).read()}
	for adapter := range adapters {
		for name, recs := range sessions {
			var got bytes.Buffer
			for i, r := range recs {
				if i == len(recs)-1 || r.Kind == journal.KindModel && r.Phase == journal.PhaseIntent {
					got.Write(w.sent(adapter, Transcript(foldAt(t, recs, i+1))))
					got.WriteByte('\n')
				}
			}
			file := filepath.Join("testdata", "wire", adapter+"_"+name+".jsonl")
			if os.Getenv("WEFT_WIRE_OUT") != "" {
				if err := os.WriteFile(file, got.Bytes(), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			want, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			if !bytes.Equal(got.Bytes(), want) {
				t.Errorf("%s, %s: the requests differ\n got %s\nwant %s", adapter, name, got.Bytes(), want)
			}
		}
	}
}
