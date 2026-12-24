package mw_test

import (
	"bytes"
	"context"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/anthropic"
	"github.com/weftbase/weft/mw"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

// In a session the database holds the reference alone, over several
// turns and a summary that covers the message. The summary names the
// file and does not open it.
func TestFilesInASession(t *testing.T) {
	const ref = "s3://bucket/a.jpg"
	calls := 0
	open := func(_ context.Context, f weft.FilePart) (weft.FilePart, error) {
		calls++
		f.URL = "https://bucket.example/a.jpg?X-Amz-Signature=c2VjcmV0&n=" + strconv.Itoa(calls)
		return f, nil
	}
	model := wefttest.Script(wefttest.Say("a cat"), wefttest.Say("black"), wefttest.Say("They sent a photo of a cat."), wefttest.Say("yes"))
	def, err := thread.Define("photos", weft.New(model, weft.WrapModel(mw.Retry(), mw.Files(open))),
		thread.Compaction(thread.CompactionConfig{KeepRecent: 1}))
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "s.db")
	st, err := thread.SQLite(path, thread.InsecureDerivedKeys())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	say := func(m weft.Message) {
		t.Helper()
		turn, err := s.Send(ctx, m)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := w.Wake(ctx, s.Key()); err != nil {
			t.Fatal(err)
		}
		if res, err := turn.Wait(ctx); err != nil || res.State != thread.TurnAnswered {
			t.Fatalf("turn: %+v, %v", res, err)
		}
	}
	say(weft.UserParts(weft.TextPart{Text: "What is this?"}, weft.FilePart{MediaType: "image/jpeg", URL: ref}))
	say(weft.User("Which colour?"))
	if calls != 2 {
		t.Errorf("the hook ran %d times over two model calls", calls)
	}
	if _, err := w.Compact(ctx, s.Key()); err != nil {
		t.Fatal(err)
	}
	if n := len(model.Requests()); n != 3 {
		t.Fatalf("%d model calls, want the summary to be the third", n)
	}
	if calls != 2 {
		t.Errorf("the summary opened the file")
	}
	say(weft.User("Sure?"))
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	var stored []byte
	files, _ := filepath.Glob(path + "*")
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		stored = append(stored, b...)
	}
	if !bytes.Contains(stored, []byte(ref)) {
		t.Error("the database lacks the reference")
	}
	for _, bad := range []string{"bucket.example", "X-Amz", "c2VjcmV0"} {
		if strings.Contains(string(stored), bad) {
			t.Errorf("the database holds %q", bad)
		}
	}
}

// A provider that passes on the storage's own error, with the signature
// alone in it, brings it into no database and no log line.
func TestFilesQuotedSignatureInASession(t *testing.T) {
	const sig = "c2VjcmV0c2VjcmV0c2VjcmV0"
	const link = "https://bucket.example/a.jpg?X-Amz-Date=20261224T000000Z&X-Amz-Signature=" + sig
	t.Setenv("WEFT_MODEL_REQUESTS", "")
	for name, quote := range map[string]string{
		"link": strings.ReplaceAll(link, "/", `\/`),
		"xml":  "<Code>SignatureDoesNotMatch</Code><SignatureProvided>" + sig + "</SignatureProvided>",
	} {
		t.Run(name, func(t *testing.T) {
			var got []byte
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				got, _ = io.ReadAll(r.Body)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"type":"error","error":{"type":"invalid_request_error","message":"cannot fetch `+quote+`"}}`)
			}))
			defer srv.Close()
			var logs bytes.Buffer
			logger := slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug}))
			model := anthropic.Model("m", anthropic.BaseURL(srv.URL), anthropic.APIKey("k"))
			def, err := thread.Define("photos", weft.New(model, weft.Logger(logger), weft.WrapModel(mw.Files(
				func(_ context.Context, f weft.FilePart) (weft.FilePart, error) { f.URL = link; return f, nil }), mw.Log(logger))))
			if err != nil {
				t.Fatal(err)
			}
			path := filepath.Join(t.TempDir(), "s.db")
			st, err := thread.SQLite(path, thread.InsecureDerivedKeys())
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = st.Close() }()
			w, err := thread.NewWorker(st, def)
			if err != nil {
				t.Fatal(err)
			}
			ctx := context.Background()
			s := st.Session(thread.SessionKey{ID: "s1"})
			if _, err := s.Start(ctx, def); err != nil {
				t.Fatal(err)
			}
			if _, err := s.Send(ctx, weft.UserParts(weft.FilePart{MediaType: "image/jpeg", URL: "s3://bucket/a.jpg"})); err != nil {
				t.Fatal(err)
			}
			_, _ = w.Wake(ctx, s.Key())
			if err := st.Close(); err != nil {
				t.Fatal(err)
			}
			if !bytes.Contains(got, []byte(sig)) {
				t.Fatalf("the provider got %s, want the link", got)
			}
			if !strings.Contains(logs.String(), "cannot fetch") {
				t.Errorf("the logs lack the provider's error:\n%s", logs.String())
			}
			if strings.Contains(logs.String(), sig) {
				t.Error("the logs hold the signature")
			}
			files, _ := filepath.Glob(path + "*")
			for _, f := range files {
				if b, err := os.ReadFile(f); err != nil || bytes.Contains(b, []byte(sig)) {
					t.Errorf("%s holds the signature (read: %v)", filepath.Base(f), err)
				}
			}
		})
	}
}
