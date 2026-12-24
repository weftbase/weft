// Command session walks one weft/thread session across a restart: a
// first process creates the session in a store, runs a turn, records
// some application state and exits; a second process finds the session
// in the store by its key and carries the conversation on. The scripted
// model makes it run offline, with no key. The instructions come from a
// prompt file, prompts/order-status.md: the first message sets its one
// value, and the second process still has it.
//
// By default the store is a SQLite file in a fresh temporary directory,
// removed when the command exits, so it can be run any number of times;
// -db keeps the file somewhere you can read it, and -memory runs the
// same flow on the in-process store (the "restart" then only stops one
// Worker and starts another: memory dies with the process).
package main

import (
	"context"
	"embed"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/weftbase/weft"
	"github.com/weftbase/weft/prompt"
	"github.com/weftbase/weft/thread"
	"github.com/weftbase/weft/wefttest"
)

//go:embed prompts
var prompts embed.FS

func main() {
	db := flag.String("db", "", "SQLite file for the session (default: a temporary file, removed at exit)")
	memory := flag.Bool("memory", false, "use the in-process store instead of SQLite")
	flag.Parse()
	if err := runMain(os.Stdout, *db, *memory); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// runMain picks the store and runs the example on it.
func runMain(w io.Writer, db string, memory bool) (err error) {
	if memory {
		return run(w, inMemory())
	}
	if db == "" {
		dir, err := os.MkdirTemp("", "weft-session-example-")
		if err != nil {
			return err
		}
		defer func() {
			if rerr := os.RemoveAll(dir); rerr != nil && err == nil {
				err = rerr
			}
		}()
		db = filepath.Join(dir, "sessions.db")
	}
	return run(w, sqliteFile(db))
}

// A store opens the storage a process works on and returns the function
// that lets go of it when the process ends.
type store func() (st *thread.Storage, release func() error, err error)

// sqliteFile is a store on a SQLite file: each "process" opens the file
// and closes it, so the second one reads only what is on disk.
func sqliteFile(path string) store {
	return func() (*thread.Storage, func() error, error) {
		st, err := thread.SQLite(path, thread.InsecureDerivedKeys()) // a demo: no key service
		if err != nil {
			return nil, nil, err
		}
		return st, st.Close, nil
	}
}

// inMemory is the in-process store: both "processes" share it.
func inMemory() store {
	st := thread.Memory()
	return func() (*thread.Storage, func() error, error) {
		return st, func() error { return nil }, nil
	}
}

// newDefinition builds the definition a process serves. The script is
// the model's side of the turns this process drives; the conversation
// itself comes from the store.
func newDefinition(turns ...wefttest.Step) (*thread.Definition, *wefttest.Model, error) {
	instructions, err := prompt.Load(prompts, "prompts/order-status.md")
	if err != nil {
		return nil, nil, err
	}
	model := wefttest.Script(turns...)
	def, err := thread.Define("order-status", weft.New(model), thread.Instructions(instructions))
	return def, model, err
}

// serve runs a Worker of def on st until the returned stop is called;
// stop returns once the Worker has.
func serve(st *thread.Storage, def *thread.Definition) (stop func() error, err error) {
	w, err := thread.NewWorker(st, def)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- w.Run(ctx) }()
	return func() error {
		cancel()
		return <-done
	}, nil
}

// p prints one line to the example's writer.
func p(w io.Writer, a ...any) error {
	_, err := fmt.Fprintln(w, a...)
	return err
}

const sessionID = "s_demo"

func run(w io.Writer, open store) error {
	if err := firstProcess(w, open); err != nil {
		return err
	}
	return secondProcess(w, open)
}

// firstProcess creates the session, runs one turn, records application
// state next to the conversation and exits.
func firstProcess(w io.Writer, open store) (err error) {
	ctx := context.Background()
	st, release, err := open()
	if err != nil {
		return err
	}
	defer func() {
		if rerr := release(); rerr != nil && err == nil {
			err = rerr
		}
	}()

	def, _, err := newDefinition(wefttest.Say("Order 1234 shipped Tuesday, tracking 1Z89."))
	if err != nil {
		return err
	}
	stop, err := serve(st, def)
	if err != nil {
		return err
	}
	// Stopping the Worker lets its running wake finish; the records are
	// in the store already.
	defer func() {
		if serr := stop(); serr != nil && err == nil {
			err = serr
		}
	}()
	s := st.Session(thread.SessionKey{ID: sessionID})
	if _, err := s.Start(ctx, def, thread.Metadata(map[string]string{"customer": "c_42"})); err != nil {
		return err
	}

	turn, err := s.Send(ctx, weft.User("Where is order 1234?"), thread.Values(map[string]any{"customer": "Acme"}))
	if err != nil {
		return err
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		return err
	}
	if err := p(w, "turn 1:", res.Run.Text()); err != nil {
		return err
	}

	// Application state lives in the same session: a label bookmarks a
	// record (here the branch tip, the turn's end); a custom record is
	// kept through every compaction and never shown to the model.
	status, err := s.Status(ctx)
	if err != nil {
		return err
	}
	if err := s.Label(ctx, status.Leaf, "shipping answer"); err != nil {
		return err
	}
	if err := s.AddRecord(ctx, "cart", []byte(`{"items":2}`)); err != nil {
		return err
	}
	// Label and AddRecord are writes a wake applies: they return once
	// offered, and the Worker's next wake records them. Wait for the
	// record before exiting, so the next process reads it at once (one
	// left offered is recorded by the next process's Worker, maybe after
	// that process's first reads).
	for e, err := range s.Watch(ctx, thread.After(status.Head)) {
		if err != nil {
			return err
		}
		if e.Kind == thread.KindCustom {
			break
		}
	}
	return p(w, "process 1 exits")
}

// secondProcess finds the session in the store and sends the next
// message: the model is shown the whole conversation.
func secondProcess(w io.Writer, open store) (err error) {
	ctx := context.Background()
	st, release, err := open()
	if err != nil {
		return err
	}
	defer func() {
		if rerr := release(); rerr != nil && err == nil {
			err = rerr
		}
	}()

	for info, err := range st.Sessions(ctx, thread.SessionQuery{}) {
		if err != nil {
			return err
		}
		if err := p(w, "found session:", info.Key.ID); err != nil {
			return err
		}
	}

	def, model, err := newDefinition(wefttest.Say("It is due Thursday."))
	if err != nil {
		return err
	}
	stop, err := serve(st, def)
	if err != nil {
		return err
	}
	defer func() {
		if serr := stop(); serr != nil && err == nil {
			err = serr
		}
	}()
	s := st.Session(thread.SessionKey{ID: sessionID})
	info, err := s.Info(ctx)
	if err != nil {
		return err
	}
	msgs, err := s.Messages(ctx)
	if err != nil {
		return err
	}
	customs, err := s.Customs(ctx)
	if err != nil {
		return err
	}
	if err := p(w, "reopened: customer", info.Metadata["customer"], "context", len(msgs), "messages,",
		len(customs), "custom record:", customs[0].Kind, string(customs[0].Data)); err != nil {
		return err
	}

	turn, err := s.Send(ctx, weft.User("And when will it arrive?"))
	if err != nil {
		return err
	}
	res, err := turn.Wait(ctx)
	if err != nil {
		return err
	}
	if err := p(w, "turn 2:", res.Run.Text()); err != nil {
		return err
	}
	if err := p(w, "its instructions:", model.LastRequest().System); err != nil {
		return err
	}
	if msgs, err = s.Messages(ctx); err != nil {
		return err
	}
	return p(w, "the model was sent", len(model.LastRequest().Messages), "messages; context now", len(msgs))
}
