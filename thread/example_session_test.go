package thread_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/thread"
)

// serve runs a Worker of defs on st until the returned stop is called,
// which waits for the Run to return: the examples' process.
func serve(st *thread.Storage, defs ...*thread.Definition) (stop func()) {
	worker, err := thread.NewWorker(st, defs...)
	if err != nil {
		panic(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = worker.Run(ctx)
	}()
	return func() {
		cancel()
		<-done
	}
}

// served starts a session of agent, defined as "assistant" with opts,
// in st, which a Worker's Run serves until stop is called.
func served(st *thread.Storage, agent *core.Agent, opts ...thread.DefineOption) (s *thread.Session, stop func()) {
	def := assistant(agent, opts...)
	return begin(st, def), serve(st, def)
}

// local starts a session of agent, defined as "assistant" with opts, in
// st, and returns it with a Worker of the definition that no Run
// drives: each Wake advances the session in the calling goroutine.
func local(st *thread.Storage, agent *core.Agent, opts ...thread.DefineOption) (*thread.Session, *thread.Worker) {
	def := assistant(agent, opts...)
	w, err := thread.NewWorker(st, def)
	if err != nil {
		panic(err)
	}
	return begin(st, def), w
}

// assistant defines agent as "assistant".
func assistant(agent *core.Agent, opts ...thread.DefineOption) *thread.Definition {
	def, err := thread.Define("assistant", agent, opts...)
	if err != nil {
		panic(err)
	}
	return def
}

// begin starts a session of def in st under a fresh id.
func begin(st *thread.Storage, def *thread.Definition) *thread.Session {
	s := st.Session(thread.SessionKey{ID: thread.NewSessionID()})
	if _, err := s.Start(context.Background(), def); err != nil {
		panic(err)
	}
	return s
}

// A Definition names what runs; a Worker runs it; a Session is a
// reference to one conversation by key, which Start creates. Send
// offers a message and returns the turn's handle at once, and Wait
// blocks until the Worker has run the turn.
func ExampleStorage_Session() {
	ctx := context.Background()
	def, err := thread.Define("support", core.New(wefttest.Script(wefttest.Say("Hello! How can I help?")), core.Instructions("Be brief.")))
	if err != nil {
		fmt.Println(err)
		return
	}
	store := thread.Memory()
	worker, err := thread.NewWorker(store, def)
	if err != nil {
		fmt.Println(err)
		return
	}
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- worker.Run(runCtx) }()
	defer func() {
		stop()
		<-done
	}()

	session := store.Session(thread.SessionKey{ID: "s1"})
	if _, err := session.Start(ctx, def); err != nil {
		fmt.Println(err)
		return
	}
	turn, err := session.Send(ctx, core.User("hi"))
	if err != nil {
		fmt.Println(err)
		return
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(res.Run.Text(), "/", res.State)
	// Output:
	// Hello! How can I help? / answered
}

// Start creates the session once: started again from the same
// definition (or one of its Aliases) it attaches and reports false, so
// a request handler calls it every time. The Title, Metadata and
// PublicID given at creation are stored with it; on attach they are
// ignored. A session of another definition is refused.
func ExampleSession_Start() {
	ctx := context.Background()
	store := thread.Memory(thread.ExternalWorkers()) // a front end: Workers run elsewhere
	support, _ := thread.Define("support", core.New(wefttest.Script()))
	billing, _ := thread.Define("billing", core.New(wefttest.Script()))
	session := store.Session(thread.SessionKey{Namespace: "tenant-a", ID: "chat-1"})

	created, err := session.Start(ctx, support, thread.Title("Support chat"), thread.PublicID("pub-7"))
	fmt.Println("created:", created, err)
	created, err = session.Start(ctx, support, thread.Title("ignored on attach"))
	fmt.Println("created:", created, err)
	_, err = session.Start(ctx, billing)
	fmt.Println("other definition:", errors.Is(err, thread.ErrDefinitionMismatch))

	info, _ := session.Info(ctx)
	fmt.Println(info.Definition, info.Title, info.PublicID)
	_, err = store.Session(thread.SessionKey{ID: "never-started"}).Send(ctx, core.User("hi"))
	fmt.Println("never started:", errors.Is(err, thread.ErrNotFound))
	// Output:
	// created: true <nil>
	// created: false <nil>
	// other definition: true
	// support Support chat pub-7
	// never started: true
}

// SQLite keeps sessions in one database file: close it, open it again
// (here in the same process, in practice after a restart), and the
// session is there under its key.
func ExampleSQLite() {
	ctx := context.Background()
	dir, err := os.MkdirTemp("", "weft-thread")
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = os.RemoveAll(dir) }()
	path := filepath.Join(dir, "sessions.db")
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script(wefttest.Say("Saved."))))
	key := thread.SessionKey{ID: "notes"}

	// A demo keeps no secrets; production passes thread.Keys(its key service).
	st, err := thread.SQLite(path, thread.InsecureDerivedKeys())
	if err != nil {
		fmt.Println(err)
		return
	}
	stop := serve(st, assistant)
	s := st.Session(key)
	_, _ = s.Start(ctx, assistant)
	turn, _ := s.Send(ctx, core.User("remember this"))
	_, _ = turn.Wait(ctx)
	stop()
	_ = st.Close()

	st, err = thread.SQLite(path, thread.InsecureDerivedKeys())
	if err != nil {
		fmt.Println(err)
		return
	}
	defer func() { _ = st.Close() }()
	fmt.Println(contextTexts(st.Session(key)))
	// Output:
	// [remember this Saved.]
}

// A Worker runs sessions by key: Due lists the sessions with work, and
// Wake advances one, in the calling goroutine: the shape of a queue
// consumer or a function invocation. Any Worker, in any process, may
// wake any session whose definition it serves; a Worker holds no
// session state between calls.
func ExampleWorker_Wake() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script(wefttest.Say("Woken and answered."))))
	worker, _ := thread.NewWorker(st, assistant) // starts nothing: this process only calls Wake
	s := st.Session(thread.SessionKey{ID: "s1"})
	_, _ = s.Start(ctx, assistant)
	_, _ = s.Send(ctx, core.User("hello")) // offered; nothing runs it yet

	due, _ := worker.Due(ctx)
	fmt.Println("due:", len(due), due[0] == s.Key())
	for _, k := range due {
		if _, err := worker.Wake(ctx, k); err != nil {
			fmt.Println(err)
			return
		}
	}
	fmt.Println(contextTexts(s))
	due, _ = worker.Due(ctx)
	fmt.Println("due after:", len(due))
	// Output:
	// due: 1 true
	// [hello Woken and answered.]
	// due after: 0
}

// A busy policy is a SendOption of the one Send: BusyReject refuses the
// Send while a turn is open instead of queueing it.
func ExampleBusyPolicy() {
	ctx := context.Background()
	tool, started, release := slowTool()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script(wefttest.ToolCalls(wefttest.Call{Name: "research"}), wefttest.Say("done")), tool))
	st := thread.Memory()
	stop := serve(st, assistant)
	defer stop()
	s := st.Session(thread.SessionKey{ID: "s1"})
	_, _ = s.Start(ctx, assistant)

	turn, _ := s.Send(ctx, core.User("research"))
	<-started
	_, err := s.Send(ctx, core.User("are you done?"), thread.BusyReject)
	fmt.Println("busy:", errors.Is(err, thread.ErrBusy))
	close(release)
	_, _ = turn.Wait(ctx)
	// Output:
	// busy: true
}

// The namespace is part of the session key: the same id may live in two
// namespaces, and Sessions lists one namespace's.
func ExampleSessionKey() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script()))
	for _, ns := range []string{"tenant-a", "tenant-b"} {
		if _, err := st.Session(thread.SessionKey{Namespace: ns, ID: "ticket-1"}).Start(ctx, assistant); err != nil {
			fmt.Println(err)
			return
		}
	}
	for info, err := range st.Sessions(ctx, thread.SessionQuery{Namespace: "tenant-b"}) {
		if err != nil {
			fmt.Println(err)
			return
		}
		fmt.Println(info.Key.Namespace, info.Key.ID, info.Key)
	}
	_, err := st.Session(thread.SessionKey{ID: "ticket-1"}).Info(ctx)
	fmt.Println("default namespace:", errors.Is(err, thread.ErrNotFound))
	// Output:
	// tenant-b ticket-1 tenant-b~ticket-1
	// default namespace: true
}

// A session's title and metadata are info records: Start writes the
// first, SetInfo adds more, and Info reads them back merged. Keys under
// "weft." are the framework's.
func ExampleSession_SetInfo() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script()))
	worker, _ := thread.NewWorker(st, assistant)
	s := st.Session(thread.SessionKey{ID: "s1"})
	_, _ = s.Start(ctx, assistant, thread.Metadata(map[string]string{"customer": "c-17"}))
	if err := s.SetInfo(ctx, thread.Title("Refund for order 42"), thread.Metadata(map[string]string{"priority": "high"})); err != nil {
		fmt.Println(err)
		return
	}
	_, _ = worker.Wake(ctx, s.Key()) // the session's next wake applies the info row
	info, err := s.Info(ctx)
	if err != nil {
		fmt.Println(err)
		return
	}
	fmt.Println(info.Title)
	meta := info.Metadata
	for _, k := range slices.Sorted(maps.Keys(meta)) {
		fmt.Println(k, "=", meta[k])
	}
	fmt.Println("reserved:", errors.Is(s.SetInfo(ctx, thread.Metadata(map[string]string{"weft.x": "y"})), thread.ErrReservedKey))
	// Output:
	// Refund for order 42
	// customer = c-17
	// priority = high
	// reserved: true
}

// A public id is the browser-safe handle of a session: given at Start,
// stored with it and read back by Info (a Sessions listing reads
// headers only and leaves it empty), and stamped on
// every call's metadata and every record of its turns as
// weft.session.public_id, beside the session's stored metadata.
func ExamplePublicID() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script()))
	s := st.Session(thread.SessionKey{ID: "s1"})
	_, _ = s.Start(ctx, assistant, thread.PublicID("pub-9"), thread.Metadata(map[string]string{"tenant": "acme"}))
	info, _ := s.Info(ctx)
	fmt.Println(info.PublicID)
	// Output:
	// pub-9
}

// Status says what a session is doing now: its open turn, how many turns
// wait behind it, its open approval requests, its head, and since when it
// has been due with no wake running it.
func ExampleSession_Status() {
	ctx := context.Background()
	st := thread.Memory()
	assistant, _ := thread.Define("assistant", core.New(wefttest.Script(wefttest.Say("Done."))))
	s := st.Session(thread.SessionKey{ID: "s1"})
	_, _ = s.Start(ctx, assistant)
	worker, _ := thread.NewWorker(st, assistant)

	_, _ = s.Send(ctx, core.User("go"))
	before, _ := s.Status(ctx)
	fmt.Println("queued:", before.QueueLen, "due:", !before.DueSince.IsZero())
	_, _ = worker.Wake(ctx, s.Key())
	after, _ := s.Status(ctx)
	fmt.Println("queued:", after.QueueLen, "open turn:", after.OpenTurn != "", "head:", after.Head > before.Head)
	// Output:
	// queued: 1 due: true
	// queued: 0 open turn: false head: true
}
