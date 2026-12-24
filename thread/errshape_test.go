package thread_test

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"
	"unicode"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// Every exported method of *Session and *Turn that reports an error
// takes a ctx as its first parameter: every read and write bounds its
// store calls by the caller's ctx.
func TestEveryVerbTakesCtx(t *testing.T) {
	ctxType := reflect.TypeFor[context.Context]()
	errType := reflect.TypeFor[error]()
	for _, typ := range []reflect.Type{reflect.TypeFor[*thread.Session](), reflect.TypeFor[*thread.Turn]()} {
		for i := range typ.NumMethod() {
			m := typ.Method(i).Type
			reports := m.NumOut() > 0 && (m.Out(m.NumOut()-1) == errType || m.Out(0).Kind() == reflect.Func)
			if !reports {
				continue
			}
			if m.NumIn() < 2 || m.In(1) != ctxType {
				t.Errorf("%s.%s reports an error and takes no ctx first", typ.Elem().Name(), typ.Method(i).Name)
			}
		}
	}
}

// verbOf is the verb a method's errors name: its name in lower-case
// words ("SetInfo" → "set info").
func verbOf(method string) string {
	var b strings.Builder
	for i, r := range method {
		if unicode.IsUpper(r) {
			if i > 0 {
				b.WriteByte(' ')
			}
			r = unicode.ToLower(r)
		}
		b.WriteRune(r)
	}
	return b.String()
}

// Every exported verb of *Session and *Turn that fails reads its error
// in one shape: `thread: <verb> of "key": <cause>`, and for a turn
// `thread: <verb> of turn "id" of "key": <cause>`, with "thread:" once,
// on a session never started (ErrNotFound), on a closed Storage
// (ErrClosed) and, for a write, on a Storage no Worker runs
// (ErrNoWorker): each cause stays matchable.
func TestEveryVerbErrorShape(t *testing.T) {
	ctx := context.Background()
	key := thread.ApproverKey{ID: "k1", Secret: []byte("a sixteen-plus byte secret")}
	ring, err := thread.NewKeyring(key)
	if err != nil {
		t.Fatal(err)
	}
	shape := func(cause error) func(name string, err error) {
		return func(name string, err error) {
			typ, method, _ := strings.Cut(name, ".")
			want := `thread: ` + verbOf(method) + ` of "never": `
			switch typ {
			case "Turn":
				want = `thread: ` + verbOf(method) + ` of turn "t_x" of "never": `
			case "ToolApprovalHandle":
				want = `thread: ` + verbOf(method) + ` of approval "` + eachVerbApproval(thread.SessionKey{ID: "never"}) + `": `
			case "UnknownCallHandle":
				want = `thread: ` + verbOf(method) + ` of unknown call "` + eachVerbUnknown(thread.SessionKey{ID: "never"}) + `": `
			}
			switch {
			case err == nil:
				if name != "Session.Delete" || !errors.Is(cause, thread.ErrNotFound) {
					t.Errorf("%s = nil; want an error wrapping %v", name, cause)
				}
			case !strings.HasPrefix(err.Error(), want):
				t.Errorf("%s = %q; want the prefix %q", name, err, want)
			case strings.Count(err.Error(), "thread: ") != 1:
				t.Errorf("%s = %q; want \"thread: \" once", name, err)
			case !errors.Is(err, cause):
				t.Errorf("%s = %v; want it to wrap %v", name, err, cause)
			}
		}
	}

	st := over(t, memstore.New(time.Now), thread.ApproverKeys(ring), thread.ExternalWorkers())
	if n := eachVerb(t, ctx, st.Session(thread.SessionKey{ID: "never"}), shape(thread.ErrNotFound)); n < 30 {
		t.Fatalf("the table covered %d verbs", n)
	}

	closed := over(t, memstore.New(time.Now), thread.ApproverKeys(ring), thread.ExternalWorkers())
	if err := closed.Close(); err != nil {
		t.Fatal(err)
	}
	eachVerb(t, ctx, closed.Session(thread.SessionKey{ID: "never"}), shape(thread.ErrClosed))

	idle := over(t, memstore.New(time.Now), thread.ApproverKeys(ring))
	noWorker := shape(thread.ErrNoWorker)
	eachVerb(t, ctx, idle.Session(thread.SessionKey{ID: "never"}), func(name string, err error) {
		if errors.Is(err, thread.ErrNoWorker) {
			noWorker(name, err)
		}
	})
}

// A Worker's verbs on a key outside the session id grammar: Compact and
// PreviewCompaction refuse it as a Session's verbs do (ErrBadInput and
// journal.ErrBadID) before any store call; Wake acknowledges it (nil),
// so a queue does not redeliver it forever, and asks the store nothing.
func TestWorkerVerbsOnAMalformedKey(t *testing.T) {
	ctx := context.Background()
	calls := newCallStore(memstore.New(time.Now))
	st := over(t, calls)
	w := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent"))))
	bad := thread.SessionKey{ID: "a~b"}
	calls.take()
	if _, err := w.Compact(ctx, bad); !errors.Is(err, thread.ErrBadInput) || !errors.Is(err, journal.ErrBadID) {
		t.Errorf("Compact of a malformed key = %v; want ErrBadInput and ErrBadID", err)
	}
	if _, err := w.PreviewCompaction(ctx, bad); !errors.Is(err, thread.ErrBadInput) || !errors.Is(err, journal.ErrBadID) {
		t.Errorf("PreviewCompaction of a malformed key = %v; want ErrBadInput and ErrBadID", err)
	}
	if got := calls.take(); got.total() != 0 {
		t.Errorf("the refusals asked the store: %v", got)
	}
	if again, err := w.Wake(ctx, bad); again || err != nil {
		t.Errorf("Wake of a malformed key = %v, %v; want it acknowledged (false, nil)", again, err)
	}
	if got := calls.take(); got.total() != 0 {
		t.Errorf("Wake of a malformed key asked the store: %v", got)
	}
}
