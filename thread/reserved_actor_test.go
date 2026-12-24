package thread_test

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// reservedActor is an Actor of the kind weft speaks for sessions with.
const reservedActor = thread.Actor("weft:s_other")

// One rule for every write that takes an Actor: an Actor of the reserved
// kind ("weft:") is refused with an error matching ErrBadInput (the
// engine's reserved-sender refusal) before any store call, in the
// verb's own text, whatever else the call is given. The verbs are found
// by reflection: every method of a session, a turn and an approval
// handle whose options an Actor is, or that takes one positionally, and
// Start, Fork and Worker.Compact with and without the options that make
// a record to keep the actor on.
func TestReservedActorRefusedByEveryVerb(t *testing.T) {
	ctx := context.Background()
	calls := newCallStore(memstore.New(time.Now))
	ring, err := thread.NewKeyring(eachVerbKey)
	if err != nil {
		t.Fatal(err)
	}
	st := over(t, calls, thread.ApproverKeys(ring), thread.ExternalWorkers())
	def := mustDefineAs(t, "reserved-def", core.New(wefttest.Script()))
	s := st.Session(thread.SessionKey{ID: "s1"})
	if _, err := s.Start(ctx, def); err != nil {
		t.Fatal(err)
	}
	w, err := thread.NewWorker(st, def)
	if err != nil {
		t.Fatal(err)
	}
	refused := func(name, verb string, err error) {
		t.Helper()
		got := calls.take()
		switch {
		case !errors.Is(err, engine.ErrReservedSender) || !errors.Is(err, thread.ErrBadInput):
			t.Errorf("%s with a reserved Actor = %v, want the reserved-sender refusal (ErrBadInput)", name, err)
		case !strings.HasPrefix(err.Error(), "thread: "+verb+" of "):
			t.Errorf("%s = %q, want the verb's own text (\"thread: %s of …\")", name, err, verb)
		case strings.Count(err.Error(), "thread: ") != 1:
			t.Errorf("%s = %q, want \"thread: \" once", name, err)
		}
		if got.total() != 0 {
			t.Errorf("%s with a reserved Actor asked the store: %v", name, got)
		}
	}
	calls.take()

	actorType := reflect.TypeFor[thread.Actor]()
	id := eachVerbApproval(s.Key())
	sd, err := eachVerbKey.Sign(thread.ToolApproval{ID: id, Call: core.ToolCallPart{ID: "c1", Name: "refund"}}, core.ApproveToolCall("c1"))
	if err != nil {
		t.Fatal(err)
	}
	args := map[reflect.Type]reflect.Value{
		reflect.TypeFor[context.Context]():       reflect.ValueOf(ctx),
		reflect.TypeFor[string]():                reflect.ValueOf("r_x"),
		reflect.TypeFor[json.RawMessage]():       reflect.ValueOf(json.RawMessage(`{}`)),
		reflect.TypeFor[core.Message]():          reflect.ValueOf(core.User("hi")),
		reflect.TypeFor[thread.Grant]():          reflect.ValueOf(thread.Grant{Tool: "refund"}),
		reflect.TypeFor[thread.CompactionPlan](): reflect.ValueOf(thread.CompactionPlan{}),
		reflect.TypeFor[io.Writer]():             reflect.ValueOf(io.Writer(io.Discard)),
		reflect.TypeFor[thread.SignedDecision](): reflect.ValueOf(sd),
		reflect.TypeFor[*thread.Definition]():    reflect.ValueOf(def),
		actorType:                                reflect.ValueOf(reservedActor),
	}
	tried := 0
	for _, recv := range []reflect.Value{reflect.ValueOf(s), reflect.ValueOf(s.Turn("t_x")), reflect.ValueOf(st.ToolApproval(id)), reflect.ValueOf(st.UnknownCall(eachVerbUnknown(s.Key())))} {
		typ := recv.Type()
		for i := range typ.NumMethod() {
			m := typ.Method(i)
			mt := m.Type
			takes := false
			var in []reflect.Value
			for j := 1; j < mt.NumIn(); j++ {
				pt := mt.In(j)
				if mt.IsVariadic() && j == mt.NumIn()-1 {
					if et := pt.Elem(); actorType.Implements(et) {
						takes = true
						// Every other input in order, so only the actor is wrong.
						if v := reflect.ValueOf(thread.IdempotencyKey("k1")); v.Type().Implements(et) {
							in = append(in, v)
						}
						if v := reflect.ValueOf(thread.Title("t")); v.Type().Implements(et) {
							in = append(in, v)
						}
						in = append(in, reflect.ValueOf(reservedActor))
					}
					continue
				}
				if pt == actorType {
					takes = true
				}
				v, ok := args[pt]
				if !ok {
					t.Fatalf("%s: no argument for %v", m.Name, pt)
				}
				in = append(in, v)
			}
			if !takes {
				continue
			}
			name := typ.Elem().Name() + "." + m.Name
			out := recv.Method(i).Call(in)
			err, _ := out[len(out)-1].Interface().(error)
			refused(name, verbOf(m.Name), err)
			tried++
		}
	}
	if tried < 20 {
		t.Fatalf("the table covered %d verbs", tried)
	}

	plain := st.Session(thread.SessionKey{ID: "s2"})
	_, err = plain.Start(ctx, def, reservedActor)
	refused("Start", "start", err)
	_, err = plain.Start(ctx, def, thread.Title("t"), reservedActor)
	refused("Start with a title", "start", err)
	_, err = s.Fork(ctx, "r_x", reservedActor)
	refused("Fork", "fork", err)
	_, err = s.Fork(ctx, "r_x", thread.Title("t"), reservedActor)
	refused("Fork with a title", "fork", err)
	_, err = w.Compact(ctx, s.Key(), reservedActor)
	refused("Worker.Compact", "compact", err)

	if _, err := thread.NewStorage(memstore.New(time.Now), thread.InsecureDerivedKeys(), reservedActor); !errors.Is(err, engine.ErrReservedSender) || !errors.Is(err, thread.ErrBadInput) {
		t.Errorf("a Storage whose default Actor is reserved: %v, want the reserved-sender refusal", err)
	}
}
