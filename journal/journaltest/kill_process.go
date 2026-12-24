package journaltest

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/weftbase/weft/internal/engine"
	"github.com/weftbase/weft/internal/engine/enginetest"
	"github.com/weftbase/weft/journal"
)

// Process rows (row 16 with a real process SIGKILL, and zombie rows):
// a second OS process, the test
// binary re-executed with childEnv set (Kill.Child runs it), runs one
// wake on the run's backing store, opened through Kill.Shared. It stops at a named boundary and says so through a pipe; the
// parent then kills it with SIGKILL, or, for a zombie, lets a fresh
// worker claim and finish the session before telling it to go on. No
// sleeps: every hand-over is a line on a pipe.
//
// The child's handlers and model calls touch the outside world in the
// child, so the child reports each one on the pipe before it runs, and the
// parent replays it into the run's World: I3–I5 and I8 then judge the
// child's effects with everyone else's. A SIGKILL cannot lose a report:
// it was written to the pipe before the effect.

// childEnv carries a child's childSpec, as JSON; set, Kill.Child runs
// childMain instead of the tests.
const childEnv = "WEFT_JOURNALTEST_CHILD"

// childSpec is the parent's instructions to a child process.
type childSpec struct {
	Loc    string    // the backing store's locator (Shared.New)
	Path   string    // the scenario path's name
	Holder string    // the child worker's holder name
	Clock  time.Time // the store clock when the child starts
	Target ident     // the boundary to stop at, counted within this wake
	Zombie bool      // at Target, wait for "resume" and go on; otherwise block until killed
}

// childMsg is one line from a child to the parent: an outside-world call
// ("call", "model") before it runs, the stop at the target ("at"), or the
// wake's end ("done").
type childMsg struct {
	Op    string
	Tool  string           `json:",omitempty"`
	Call  *engine.ToolCall `json:",omitempty"`
	Req   *engine.Request  `json:",omitempty"`
	Clock time.Time        // the child's store clock
	Err   string           `json:",omitempty"` // done: "", errFenced, errConflict, or the error's text
}

const (
	errFenced   = "fenced"
	errConflict = "conflict"
)

// allPaths is every scenario path, by name.
var allPaths = map[string]path{}

func init() {
	for _, p := range []path{pathA, pathBApprove, pathBCancel, pathBLate, pathFaaSA, pathFaaSB,
		pathBDeny, pathBExpire, pathCancel0, pathTwoTurns, pathCancelRun, pathSeq} {
		allPaths[p.name] = p
	}
}

// pipeOut serialises a child's lines on its pipe to the parent.
type pipeOut struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (o *pipeOut) send(m childMsg) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if err := o.enc.Encode(m); err != nil {
		fmt.Fprintln(os.Stderr, "journaltest child: pipe:", err)
		os.Exit(3)
	}
}

// childModel reports every model call to the parent before it answers.
type childModel struct {
	out *pipeOut
	clk *clock
	m   enginetest.ScriptedModel
}

func (m childModel) Respond(c context.Context, req engine.Request) (engine.Response, error) {
	m.out.send(childMsg{Op: "model", Req: &req, Clock: m.clk.Now()})
	return m.m.Respond(c, req)
}

// childMain is a child process: one wake of spec's path on the backing
// store spec names, opened through sh, with fd 3 its pipe to the parent
// and fd 4 the parent's pipe to it.
func childMain(sh *Shared) int {
	var sp childSpec
	if err := json.Unmarshal([]byte(os.Getenv(childEnv)), &sp); err != nil {
		fmt.Fprintln(os.Stderr, "journaltest child:", err)
		return 2
	}
	out := &pipeOut{enc: json.NewEncoder(os.NewFile(3, "up"))}
	down := bufio.NewReader(os.NewFile(4, "down"))
	clk := &clock{t: sp.Clock}
	if sh == nil || sh.Open == nil {
		fmt.Fprintln(os.Stderr, "journaltest child: Kill.Child was called on a Kill with no Shared.Open")
		return 2
	}
	s, err := sh.Open(sp.Loc, clk.Now)
	if err != nil {
		fmt.Fprintln(os.Stderr, "journaltest child:", err)
		return 2
	}
	defer closeStore(s)
	p, ok := allPaths[sp.Path]
	if !ok {
		fmt.Fprintln(os.Stderr, "journaltest child: no path", sp.Path)
		return 2
	}
	k := journal.SessionKey{Namespace: "ns", ID: "s1"}
	tools, script := pathTools(p, enginetest.NewWorld())
	for i := range tools {
		run, name := tools[i].Run, tools[i].Name
		tools[i].Run = func(c context.Context, tc engine.ToolCall) (json.RawMessage, error) {
			out.send(childMsg{Op: "call", Tool: name, Call: &tc, Clock: clk.Now()})
			return run(c, tc)
		}
	}
	ids := newBoundaryIDs(s, k)
	w := newWorker(p, sp.Holder, s, tools, childModel{out: out, clk: clk, m: enginetest.ScriptedModel{World: enginetest.NewWorld(), Script: script}})
	w.Hook = func(b engine.Boundary) bool {
		id, err := ids.ident(b)
		if err != nil {
			fmt.Fprintln(os.Stderr, "journaltest child:", err)
			os.Exit(2)
		}
		if b.Kind == engine.BModelAfter {
			clk.Add(modelLatency) // as run.boundary
		}
		if id != sp.Target {
			return false
		}
		out.send(childMsg{Op: "at", Clock: clk.Now()})
		line, err := down.ReadString('\n')
		if !sp.Zombie || err != nil {
			// Killed meanwhile, or the parent is gone: stop here.
			_, _ = io.Copy(io.Discard, down)
			os.Exit(4)
		}
		var at time.Time
		if err := at.UnmarshalText([]byte(strings.TrimSpace(strings.TrimPrefix(line, "resume ")))); err != nil {
			fmt.Fprintln(os.Stderr, "journaltest child: resume:", err)
			os.Exit(2)
		}
		clk.setAtLeast(at)
		return false
	}
	err = w.Wake(ctx, k)
	done := childMsg{Op: "done", Clock: clk.Now()}
	switch {
	case err == nil:
	case errors.Is(err, journal.ErrFenced):
		done.Err = errFenced
	case errors.Is(err, journal.ErrConflict):
		done.Err = errConflict
	default:
		done.Err = err.Error()
	}
	out.send(done)
	return 0
}

// setAtLeast moves the clock forward to t, if t is later.
func (c *clock) setAtLeast(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if t.After(c.t) {
		c.t = t
	}
}

// child is the parent's side of a child process.
type child struct {
	t     *testing.T
	r     *run
	cmd   *exec.Cmd
	down  *os.File
	msgs  chan childMsg
	calls []childMsg // the child's handler calls, replayed
	exit  error      // the reader's decode error, once msgs is closed
}

// fileRun is newRun on a backing store b.shared prepared, whose locator
// the child processes get.
func fileRun(t *testing.T, b backend, p path) (*run, string) {
	t.Helper()
	loc := b.shared.New(t)
	clk := &clock{t: t0}
	open := b.shared.opener(loc, clk.Now)
	return newRunIn(t, b, p, open, open(t), clk, "s1"), loc
}

// startChild starts a child process for one wake of r's session on the
// backing store loc names.
func startChild(t *testing.T, r *run, loc, holder string, target ident, zombie bool) *child {
	t.Helper()
	spec, err := json.Marshal(childSpec{Loc: loc, Path: r.p.name, Holder: holder, Clock: r.clk.Now(), Target: target, Zombie: zombie})
	if err != nil {
		t.Fatal(err)
	}
	upR, upW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	downR, downW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	// No test runs in the child: without Kill.Child in TestMain it ends
	// at once, and next says so, instead of running the tests again.
	cmd := exec.Command(os.Args[0], "-test.run=^$")
	cmd.Env = append(os.Environ(), childEnv+"="+string(spec))
	cmd.ExtraFiles = []*os.File{upW, downR}
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = upW.Close()
	_ = downR.Close()
	c := &child{t: t, r: r, cmd: cmd, down: downW, msgs: make(chan childMsg, 64)}
	go func() {
		defer close(c.msgs)
		defer func() { _ = upR.Close() }()
		dec := json.NewDecoder(upR)
		for {
			var m childMsg
			if err := dec.Decode(&m); err != nil {
				if !errors.Is(err, io.EOF) {
					c.exit = err
				}
				return
			}
			c.msgs <- m
		}
	}()
	t.Cleanup(func() {
		_ = cmd.Process.Kill()
		_ = downW.Close()
		for range c.msgs {
		}
		_ = cmd.Wait()
	})
	return c
}

// testWait bounds every wait for a child's line: a child that hangs fails
// the test instead of hanging it. It is never part of an assertion's
// timing.
const testWait = time.Minute

// recv returns the child's next line, ok false once its pipe closed. A
// child silent for testWait fails the test.
func (c *child) recv() (childMsg, bool) {
	c.t.Helper()
	select {
	case m, ok := <-c.msgs:
		return m, ok
	case <-time.After(testWait):
		c.t.Fatalf("timed out waiting for the child's next line\n%s", c.r.trace())
		return childMsg{}, false
	}
}

// next replays the child's outside-world calls until it stops ("at") or
// ends ("done"), and returns that line. A child that exits without either
// fails the test.
func (c *child) next() childMsg {
	c.t.Helper()
	for {
		m, ok := c.recv()
		if !ok {
			break
		}
		if c.replay(m) {
			return m
		}
	}
	err := c.cmd.Wait()
	c.t.Fatalf("child exited without stopping or ending: %v (pipe: %v); does the test binary's TestMain call Kill.Child first?\n%s", err, c.exit, c.r.trace())
	return childMsg{}
}

// replay plays a call line into the run's World and reports whether m is
// a stop or an end instead.
func (c *child) replay(m childMsg) bool {
	c.t.Helper()
	switch m.Op {
	case "call":
		c.calls = append(c.calls, m)
		tools, _ := pathTools(c.r.p, c.r.world)
		for _, tool := range tools {
			if tool.Name == m.Tool {
				_, _ = tool.Run(ctx, *m.Call)
			}
		}
		return false
	case "model":
		_, script := pathTools(c.r.p, enginetest.NewWorld())
		if _, err := (enginetest.ScriptedModel{World: c.r.world, Script: script}).Respond(ctx, *m.Req); err != nil {
			c.t.Fatal(err)
		}
		return false
	}
	return true
}

// kill sends SIGKILL, replays whatever the child wrote before it died, and
// reaps it.
func (c *child) kill() {
	c.t.Helper()
	if err := c.cmd.Process.Kill(); err != nil {
		c.t.Fatal(err)
	}
	c.drain()
	_ = c.cmd.Wait()
}

// resume tells a stopped zombie child to go on, on store clock now.
func (c *child) resume(now time.Time) {
	c.t.Helper()
	b, err := now.MarshalText()
	if err != nil {
		c.t.Fatal(err)
	}
	if _, err := fmt.Fprintf(c.down, "resume %s\n", b); err != nil {
		c.t.Fatal(err)
	}
}

// drain replays every remaining line until the child's pipe closes.
func (c *child) drain() {
	c.t.Helper()
	for {
		m, ok := c.recv()
		if !ok {
			return
		}
		if !c.replay(m) {
			continue
		}
		if m.Op != "done" {
			c.t.Fatalf("child sent %q after its stop", m.Op)
		}
	}
}

// ready plays the outside world until r's session is due.
func (r *run) ready() {
	r.t.Helper()
	for !r.due() {
		if st := r.fold(); !parked(st) || !r.answer(st) {
			r.t.Fatalf("session neither due nor answerable\n%s", r.trace())
		}
	}
}

// wakeTargets lists the boundaries a process row stops at in wake n
// (1-based) of a clean run with events evs: the first pass of every
// boundary kind and step label in that wake, counted within it, except
// claim.before (the wake has done nothing yet).
func wakeTargets(evs []event, n int) []ident {
	var order []string
	seen := map[string]bool{}
	var out []ident
	have := map[ident]bool{}
	for _, e := range evs {
		if !seen[e.worker] {
			seen[e.worker] = true
			order = append(order, e.worker)
		}
		if len(order) != n || e.worker != order[n-1] || e.id.Kind == engine.BClaimBefore {
			continue
		}
		id := ident{Kind: e.id.Kind, Label: e.id.Label, Occ: 1}
		if !have[id] {
			have[id] = true
			out = append(out, id)
		}
	}
	return out
}

// procRow is one process row's path and the wake its child runs.
type procRow struct {
	p    path
	wake int
}

// procRows: scenario A's one wake; B-approve's first wake (it parks on
// email's approval) and its second (email, the Never call, runs).
var procRows = []procRow{{pathA, 1}, {pathBApprove, 1}, {pathBApprove, 2}}

// heavy runs once per test binary invocation: under -count=N or several
// -cpu values the later calls skip, so the exit gate (15 passes) runs the process
// rows once without making them optional.
var heavy = struct {
	sync.Mutex
	done map[string]bool
}{done: map[string]bool{}}

func runHeavyOnce(t *testing.T) {
	t.Helper()
	heavy.Lock()
	defer heavy.Unlock()
	if heavy.done[t.Name()] {
		t.Skip("heavy row: runs once per go test invocation")
	}
	heavy.done[t.Name()] = true
}

// cleanProc is a clean run of row's path on a shared backing store: its
// events and outcome.
func cleanProc(t *testing.T, b backend, row procRow) ([]event, outcome) {
	t.Helper()
	r, _ := fileRun(t, b, row.p)
	_, want := cleanRun(t, r)
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]event(nil), r.events...), want
}

// processKill, row ProcessKill: a child
// process runs wake n of a path on the shared backing store and stops at each target boundary;
// the parent kills it with SIGKILL, moves the store clock past its lease
// and drives the session to its end with fresh in-process workers; I1–I9.
// A kill after email (the Never call) ran and before its result was
// written leaves the step `unknown` and email run once: never again.
func processKill(t *testing.T, b backend) {
	if b.shared == nil {
		t.Skip("Kill.Shared is nil: the process rows need a backing store a second process opens")
	}
	runHeavyOnce(t)
	for _, row := range procRows {
		t.Run(fmt.Sprintf("%s_wake%d", row.p.name, row.wake), func(t *testing.T) {
			t.Parallel()
			evs, want := cleanProc(t, b, row)
			ids := wakeTargets(evs, row.wake)
			t.Logf("%s process kill %s wake %d: %d boundaries", b.name, row.p.name, row.wake, len(ids))
			for i, target := range ids {
				t.Run(fmt.Sprintf("%02d_%s", i+1, target), func(t *testing.T) {
					t.Parallel()
					r, file := fileRun(t, b, row.p)
					r.row = fmt.Sprintf("ProcessKill %s wake%d", row.p.name, row.wake)
					for range row.wake - 1 {
						r.ready()
						if err := r.worker(r.store, true).Wake(ctx, r.k); err != nil {
							t.Fatal(err)
						}
					}
					r.ready()
					c := startChild(t, r, file, "p1", target, false)
					if m := c.next(); m.Op != "at" {
						t.Fatalf("boundary %s never reached: child ended (%q)", target, m.Err)
					} else {
						r.clk.setAtLeast(m.Clock)
					}
					c.kill()
					r.clk.Add(ttl + time.Second) // the dead child's lease runs out
					r.drive(r.store)
					if target == (ident{Kind: engine.BToolAfter, Label: enginetest.ToolEmail, Occ: 1}) {
						ts := stepByName(t, r.fold(), enginetest.ToolEmail)
						res, _ := ts.Settled()
						if n := r.world.Snapshot().Never[ts.Step]; n != 1 || res.Status != journal.ToolUnknown {
							t.Errorf("killed after email ran: email ran %d times and ended %q, want once and %q", n, res.Status, journal.ToolUnknown)
						}
					}
					r.expect("SIGKILL at "+target.String(), &want)
				})
			}
		})
	}
}

// processZombie, row ProcessZombie (two processes on one
// backing store): a
// child process runs wake n and stops at each target boundary holding its
// lease; the parent moves the store clock past that lease, claims with a
// newer epoch and drives the session to its end; then the child goes on.
// Every write it tries is refused (no record, lease untouched), each
// answer its handlers gave that it could not record reaches the journal
// through Offer, and I1–I9 hold.
func processZombie(t *testing.T, b backend) {
	if b.shared == nil {
		t.Skip("Kill.Shared is nil: the process rows need a backing store a second process opens")
	}
	runHeavyOnce(t)
	for _, row := range procRows {
		t.Run(fmt.Sprintf("%s_wake%d", row.p.name, row.wake), func(t *testing.T) {
			t.Parallel()
			evs, want := cleanProc(t, b, row)
			ids := wakeTargets(evs, row.wake)
			t.Logf("%s process zombie %s wake %d: %d boundaries", b.name, row.p.name, row.wake, len(ids))
			for i, target := range ids {
				t.Run(fmt.Sprintf("%02d_%s", i+1, target), func(t *testing.T) {
					t.Parallel()
					r, file := fileRun(t, b, row.p)
					r.row = fmt.Sprintf("ProcessZombie %s wake%d", row.p.name, row.wake)
					for range row.wake - 1 {
						r.ready()
						if err := r.worker(r.store, true).Wake(ctx, r.k); err != nil {
							t.Fatal(err)
						}
					}
					r.ready()
					c := startChild(t, r, file, "p1", target, true)
					if m := c.next(); m.Op != "at" {
						t.Fatalf("boundary %s never reached: child ended (%q)", target, m.Err)
					} else {
						r.clk.setAtLeast(m.Clock)
					}
					r.clk.Add(ttl + time.Second) // the child stalls past its lease
					r.drive(r.store)
					before := r.stat()
					c.resume(r.clk.Now())
					done := c.next()
					c.drain()
					_ = c.cmd.Wait()
					after := r.stat()
					switch done.Err {
					case "":
						// The child released before its stop.
						if target.Kind != engine.BReleaseAfter {
							t.Errorf("the zombie's wake returned nil after resuming at %s", target)
						}
					case errFenced, errConflict:
						if before.Epoch != after.Epoch || before.Holder != after.Holder || !before.LeaseUntil.Equal(after.LeaseUntil) {
							t.Errorf("fenced zombie changed the lease: %+v -> %+v", before, after)
						}
					default:
						t.Errorf("zombie: %s", done.Err)
					}
					if after.HeadSeq != before.HeadSeq || after.HeadHash != before.HeadHash {
						t.Errorf("the zombie wrote records: head %d -> %d", before.HeadSeq, after.HeadSeq)
					}
					r.drive(r.store) // consume the zombie's late answers
					s := r.fold()
					for _, m := range c.calls {
						found := false
						for _, res := range s.Steps[m.Call.Step].Results {
							found = found || res.Attempt == m.Call.Attempt
						}
						if !found {
							t.Errorf("the zombie's answer for %s attempt %d never reached the journal", m.Tool, m.Call.Attempt)
						}
					}
					r.expect("zombie process stopped at "+target.String(), &want)
				})
			}
		})
	}
}
