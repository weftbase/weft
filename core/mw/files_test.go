package mw_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"iter"
	"log/slog"
	"strings"
	"testing"

	"go.opentelemetry.io/otel/log"
	"go.opentelemetry.io/otel/log/embedded"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/mw"
	"github.com/weftbase/weft/core/wefttest"
)

const (
	fileRef = "s3://bucket/a.jpg"
	secret  = "X-Amz-Signature=c2VjcmV0"
)

// signer opens a reference as a new signed link at every call.
type signer struct{ calls int }

func (s *signer) open(_ context.Context, f core.FilePart) (core.FilePart, error) {
	s.calls++
	f.URL = fmt.Sprintf("https://bucket.example/a.jpg?X-Amz-Date=2026&n=%d&%s", s.calls, secret)
	return f, nil
}

func photo() core.Message {
	return core.UserParts(core.TextPart{Text: "What is this?"}, core.FilePart{MediaType: "image/jpeg", URL: fileRef})
}

// sentURLs is the file URL of each request the provider got.
func sentURLs(reqs []core.ModelRequest) []string {
	var out []string
	for _, r := range reqs {
		for _, m := range r.Messages {
			for _, p := range m.Content {
				if f, ok := p.(core.FilePart); ok {
					out = append(out, f.URL)
				}
			}
		}
	}
	return out
}

// Every model call gets a fresh link, and the transcript keeps the
// reference.
func TestFilesOpensAtEveryCall(t *testing.T) {
	model := wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "look"}), wefttest.Say("a cat"))
	look := core.Tool("look", "", func(context.Context, struct{}) (string, error) { return "ok", nil }, core.NoApproval())
	agt := core.New(model, core.WrapModel(mw.Files((&signer{}).open)), look)
	in := photo()
	res, err := agt.Generate(context.Background(), core.Messages(in))
	if err != nil {
		t.Fatal(err)
	}
	got := sentURLs(model.Requests())
	if len(got) != 2 || !strings.Contains(got[0], "n=1") || !strings.Contains(got[1], "n=2") {
		t.Fatalf("the provider got %q, want a fresh link per call", got)
	}
	for _, m := range []core.Message{in, res.Messages[0]} {
		if f := m.Content[1].(core.FilePart); f.URL != fileRef {
			t.Errorf("the transcript holds %q, want the reference", f.URL)
		}
	}
	wefttest.CheckMiddleware(t, mw.Files((&signer{}).open))
	wefttest.CheckMiddleware(t, mw.Files(nil))
}

// quoting is a provider that quotes the link it got in its error, in
// every spelling a provider or a wire format gives it, and reports the
// wire bodies as an adapter does.
type quoting struct {
	next  core.Model
	fails int
}

func (m *quoting) Info() core.ModelInfo { return core.InfoOf(m.next) }
func (m *quoting) Stream(ctx context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	link := sentURLs([]core.ModelRequest{req})[0]
	body, _ := json.Marshal(map[string]string{"url": link}) // & as \u0026
	stream := "event: error\ndata: {\"error\":\"cannot fetch " + strings.ReplaceAll(link, "/", `\/`) + "\"}\n\n"
	core.ReportFromContext(ctx).Raw(core.RawPair{Request: body, Status: 200, Response: []byte(stream),
		ResponseHeaders: map[string][]string{"X-Failed-Url": {link}}})
	if m.fails--; m.fails < 0 {
		return m.next.Stream(ctx, req)
	}
	_, query, _ := strings.Cut(link, "?")
	return func(yield func(core.ModelEvent, error) bool) {
		yield(nil, fmt.Errorf("cannot fetch %s (query %s, body %s): %w", link, query, body, status(503, nil)))
	}
}

// everything is a Logs API provider that takes every record, the wire
// bodies too.
type everything struct {
	embedded.LoggerProvider
	buf *bytes.Buffer
}
type everythingLogger struct {
	embedded.Logger
	buf *bytes.Buffer
}

func (everything) RawBodies() bool { return true }
func (p everything) Logger(string, ...log.LoggerOption) log.Logger {
	return everythingLogger{buf: p.buf}
}
func (everythingLogger) Enabled(context.Context, log.EnabledParameters) bool { return true }
func (l everythingLogger) Emit(_ context.Context, r log.Record) {
	fmt.Fprintln(l.buf, r.EventName(), r.Body().String())
}

// The link reaches the provider alone, with Retry on either side: no log
// line, record, wire body or error holds it, also when the provider
// quotes it, and the provider's status still decides the retries.
func TestFilesLinkStaysOut(t *testing.T) {
	for _, c := range []struct {
		name  string
		chain func(files core.ModelMiddleware, l *slog.Logger) core.Option
		links int // the hook's calls
	}{
		{"Retry(Files)", func(f core.ModelMiddleware, l *slog.Logger) core.Option {
			return core.WrapModel(mw.Log(l), mw.Retry(mw.BaseDelay(0), mw.MaxRetries(1)), f, mw.Log(l))
		}, 2},
		{"Files(Retry)", func(f core.ModelMiddleware, l *slog.Logger) core.Option {
			return core.WrapModel(mw.Log(l), f, mw.Retry(mw.BaseDelay(0), mw.MaxRetries(1)), mw.Log(l))
		}, 1},
	} {
		for _, fails := range []int{1, 2} {
			t.Run(fmt.Sprintf("%s, %d failures", c.name, fails), func(t *testing.T) {
				var out bytes.Buffer
				logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
				inner := wefttest.Script(wefttest.Say("a cat"))
				s := &signer{}
				agt := core.New(&quoting{next: inner, fails: fails}, core.Logger(logger),
					core.LoggerProvider(everything{buf: &out}), c.chain(mw.Files(s.open), logger))
				_, err := agt.Generate(context.Background(), core.Messages(photo()))
				if (err != nil) != (fails == 2) {
					t.Fatalf("err = %v after %d failures and one retry", err, fails)
				}
				if s.calls != c.links {
					t.Errorf("the hook ran %d times, want %d", s.calls, c.links)
				}
				if err != nil {
					fmt.Fprintln(&out, err)
					if code, _ := mw.HTTPStatus(err); code != 503 {
						t.Errorf("status %d, want the provider's 503", code)
					}
				}
				text := out.String()
				for _, bad := range []string{"bucket.example", "X-Amz", "c2VjcmV0"} {
					if i := strings.Index(text, bad); i >= 0 {
						t.Errorf("%q got out: …%s…", bad, text[max(0, i-200):min(len(text), i+100)])
					}
				}
				if !strings.Contains(text, "weft.raw") || !strings.Contains(text, "cannot fetch") || !strings.Contains(text, fileRef) {
					t.Errorf("the records lack the wire bodies, the error or the reference:\n%s", text)
				}
			})
		}
	}
}

// A file the hook cannot open fails the call before the provider is
// asked. The text names the message and the media type, not the hook's
// own text, which may quote a link; the cause stays reachable.
func TestFilesMissingFile(t *testing.T) {
	gone := errors.New("404: https://bucket.example/a.jpg?" + secret)
	model := wefttest.Script(wefttest.Say("never"))
	agt := core.New(model, core.WrapModel(mw.Files(func(context.Context, core.FilePart) (core.FilePart, error) {
		return core.FilePart{}, gone
	})))
	_, err := agt.Generate(context.Background(), core.Messages(core.User("hi"), core.Message{Role: core.RoleAssistant,
		Content: []core.Part{core.TextPart{Text: "hello"}}}, photo()))
	if !errors.Is(err, gone) {
		t.Fatalf("err = %v, want the hook's error in its chain", err)
	}
	if !strings.Contains(err.Error(), `mw: messages[2]: the file ("image/jpeg") could not be opened`) ||
		strings.Contains(err.Error(), "bucket") {
		t.Errorf("text = %q", err)
	}
	if n := len(model.Requests()); n != 0 {
		t.Errorf("the provider got %d requests", n)
	}
}

// A hook may give the bytes in place of a link, and a part it returns
// unchanged goes out as it is.
func TestFilesBytesAndUnchanged(t *testing.T) {
	model := wefttest.Script(wefttest.Say("ok"))
	open := func(_ context.Context, f core.FilePart) (core.FilePart, error) {
		if f.URL != fileRef {
			return f, nil
		}
		return core.FilePart{MediaType: f.MediaType, Data: []byte("jpeg")}, nil
	}
	public := core.FilePart{MediaType: "image/png", URL: "https://example.com/logo.png"}
	agt := core.New(model, core.WrapModel(mw.Files(open)))
	if _, err := agt.Generate(context.Background(), core.Messages(photo(), core.UserParts(public))); err != nil {
		t.Fatal(err)
	}
	ms := model.Requests()[0].Messages
	if f := ms[0].Content[1].(core.FilePart); string(f.Data) != "jpeg" || f.URL != "" {
		t.Errorf("opened part = %+v", f)
	}
	if f := ms[1].Content[0].(core.FilePart); f.URL != public.URL {
		t.Errorf("unchanged part = %+v", f)
	}
}

// Listed before Fallback, Files opens the file for the backup too.
func TestFilesBeforeFallback(t *testing.T) {
	backup := wefttest.Script(wefttest.Say("a cat"))
	agt := core.New(wefttest.Script(wefttest.Fail(status(503, nil))),
		core.WrapModel(mw.Files((&signer{}).open), mw.Fallback(backup)))
	if _, err := agt.Generate(context.Background(), core.Messages(photo())); err != nil {
		t.Fatal(err)
	}
	if got := sentURLs(backup.Requests()); len(got) != 1 || !strings.Contains(got[0], secret) {
		t.Errorf("the backup got %q, want the link", got)
	}
}

// modelFunc is a provider in one function.
type modelFunc func(link string, yield func(core.ModelEvent, error) bool)

func (modelFunc) Info() core.ModelInfo { return core.ModelInfo{Provider: "p", Name: "m"} }
func (f modelFunc) Stream(_ context.Context, req core.ModelRequest) iter.Seq2[core.ModelEvent, error] {
	return func(yield func(core.ModelEvent, error) bool) {
		f(sentURLs([]core.ModelRequest{req})[0], yield)
	}
}

// A panic that quotes the link, the provider's or the hook's own, fails
// the call as a contract error and quotes nothing.
func TestFilesPanicStaysOut(t *testing.T) {
	ok := wefttest.Script(wefttest.Say("never"))
	for name, c := range map[string]struct {
		model core.Model
		open  func(context.Context, core.FilePart) (core.FilePart, error)
		want  string
	}{
		"provider": {modelFunc(func(link string, _ func(core.ModelEvent, error) bool) { panic("cannot parse " + link) }),
			(&signer{}).open, "model stream panicked: cannot parse [link]"},
		"provider, mid-stream": {modelFunc(func(link string, yield func(core.ModelEvent, error) bool) {
			yield(core.ModelTextDelta{Text: "a"}, nil)
			panic("cannot parse " + link)
		}), (&signer{}).open, "model stream panicked: cannot parse [link]"},
		"provider, after the consumer stopped": {modelFunc(func(link string, yield func(core.ModelEvent, error) bool) {
			for yield(core.ModelFinish{Reason: core.StopEndTurn}, nil) {
			}
			panic("cannot parse " + link)
		}), (&signer{}).open, "model stream panicked: cannot parse [link]"},
		"hook": {ok, func(context.Context, core.FilePart) (core.FilePart, error) {
			panic("https://bucket.example/a?" + secret)
		}, `mw: messages[0]: the file ("image/jpeg") could not be opened`},
	} {
		t.Run(name, func(t *testing.T) {
			var out bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&out, &slog.HandlerOptions{Level: slog.LevelDebug}))
			agt := core.New(c.model, core.Logger(logger), core.LoggerProvider(everything{buf: &out}),
				core.WrapModel(mw.Log(logger), mw.Files(c.open)))
			_, err := agt.Generate(context.Background(), core.Messages(photo()))
			if !errors.Is(err, core.ErrModelContract) || !strings.Contains(err.Error(), c.want) {
				t.Errorf("err = %v, want %q", err, c.want)
			}
			if text := out.String() + err.Error(); strings.Contains(text, "c2VjcmV0") {
				t.Errorf("the signature got out:\n%s", text)
			}
		})
	}
}

// A panic of the code that reads the stream is not the model's.
func TestFilesReadersPanicPasses(t *testing.T) {
	defer func() {
		if p := recover(); p != "mine" {
			t.Errorf("recovered %v, want the reader's own panic", p)
		}
	}()
	m := mw.Files((&signer{}).open)(wefttest.Script(wefttest.Say("a")))
	for range m.Stream(context.Background(), core.ModelRequest{Messages: []core.Message{photo()}}) {
		panic("mine")
	}
}

// The request handed to Files keeps its reference: a Retry of the user's
// own around it, say, hands the same one in again.
func TestFilesLeavesTheRequestAlone(t *testing.T) {
	req := core.ModelRequest{Messages: []core.Message{photo()}}
	m := mw.Files((&signer{}).open)(wefttest.Script(wefttest.Say("a")))
	for _, err := range m.Stream(context.Background(), req) {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := sentURLs([]core.ModelRequest{req}); got[0] != fileRef {
		t.Errorf("the request holds %q, want the reference", got)
	}
}

// A part that holds neither the bytes nor a link, or both, is refused
// before the provider is asked.
func TestFilesRefusesAnUnclearPart(t *testing.T) {
	for name, part := range map[string]core.FilePart{
		"neither": {MediaType: "image/jpeg"},
		"both":    {MediaType: "image/jpeg", Data: []byte("x"), URL: "https://bucket.example/a?" + secret},
	} {
		model := wefttest.Script(wefttest.Say("never"))
		agt := core.New(model, core.WrapModel(mw.Files(func(context.Context, core.FilePart) (core.FilePart, error) { return part, nil })))
		_, err := agt.Generate(context.Background(), core.Messages(photo()))
		if err == nil || !strings.Contains(err.Error(), `mw: messages[0]: the file ("image/jpeg") must be opened to exactly one of Data and URL`) {
			t.Errorf("%s: err = %v", name, err)
		}
		if n := len(model.Requests()); n != 0 {
			t.Errorf("%s: the provider got %d requests", name, n)
		}
	}
}

// A link that open returns unchanged is the conversation's own: an error
// may name it.
func TestFilesKeepsAnUnchangedLinkReadable(t *testing.T) {
	const public = "https://example.com/logo.png"
	agt := core.New(modelFunc(func(link string, yield func(core.ModelEvent, error) bool) {
		yield(nil, errors.New("cannot fetch "+link))
	}), core.WrapModel(mw.Files(func(_ context.Context, f core.FilePart) (core.FilePart, error) { return f, nil })))
	_, err := agt.Generate(context.Background(), core.Messages(core.UserParts(core.FilePart{MediaType: "image/png", URL: public})))
	if err == nil || !strings.Contains(err.Error(), public) {
		t.Errorf("err = %v, want it to name %s", err, public)
	}
}

func TestFilesLayer(t *testing.T) {
	inner := wefttest.Script()
	if m := mw.Files(nil)(inner); m != core.Model(inner) {
		t.Errorf("Files(nil) added the layer %T", m)
	}
	m := mw.Files((&signer{}).open)(inner)
	if d, ok := m.(interface{ Describe() core.MiddlewareInfo }); !ok || d.Describe().Name != "mw.Files" {
		t.Error("the layer does not name itself mw.Files")
	}
}
