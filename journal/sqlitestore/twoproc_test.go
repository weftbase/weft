package sqlitestore

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync/atomic"
	"testing"
	"time"

	"github.com/weftbase/weft/journal"
)

// busyFile names the file TestBusyNeighbour writes in, in the second
// process TestRenewBesideABusyProcess starts.
const busyFile = "WEFT_TEST_BUSY_FILE"

// TestBusyNeighbour is that second process: eight sessions that renew
// their leases without a pause, each write holding the file's lock for
// 5 ms (a slow disk's commit), until its standard input ends.
func TestBusyNeighbour(t *testing.T) {
	file := os.Getenv(busyFile)
	if file == "" {
		t.Skip("the second process of TestRenewBesideABusyProcess")
	}
	var slow atomic.Bool
	s := open(t, file, func() time.Time {
		if slow.Load() {
			time.Sleep(5 * time.Millisecond)
		}
		return time.Now()
	})
	for i := range 8 {
		k, _ := create(t, s, fmt.Sprint("busy", i))
		l, err := s.Claim(ctx, k, "w", time.Hour, all)
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for {
				if _, _, err := s.Renew(ctx, k, l.Token, time.Hour); err != nil {
					return // the store is closed
				}
			}
		}()
	}
	slow.Store(true)
	fmt.Println("busy")
	_, _ = io.Copy(io.Discard, os.Stdin)
}

// A lease renewal does not starve beside a process that writes without a
// pause: it waits about writeTurn, not for the luck of asking in the
// moment between two of the other's commits. The bound is on the median
// and far above writeTurn, for a slow machine.
func TestRenewBesideABusyProcess(t *testing.T) {
	file := filepath.Join(t.TempDir(), "j.db")
	s := open(t, file, time.Now)
	k, _ := create(t, s, "mine")
	l, err := s.Claim(ctx, k, "w", time.Hour, all)
	if err != nil {
		t.Fatal(err)
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestBusyNeighbour$")
	cmd.Env = append(os.Environ(), busyFile+"="+file)
	cmd.Stderr = os.Stderr
	in, err := cmd.StdinPipe()
	if err != nil {
		t.Fatal(err)
	}
	out, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = in.Close(); _ = cmd.Wait() })
	if line, err := bufio.NewReader(out).ReadString('\n'); line != "busy\n" {
		t.Fatalf("the busy process says %q (%v)", line, err)
	}

	var waits []time.Duration
	for range 9 {
		t0 := time.Now()
		if _, _, err := s.Renew(ctx, k, l.Token, time.Hour); err != nil {
			t.Fatal(err)
		}
		waits = append(waits, time.Since(t0))
		time.Sleep(20 * time.Millisecond)
	}
	slices.Sort(waits)
	if waits[4] > time.Second {
		t.Errorf("renewals beside a busy process took %v, want a median under 1s", waits)
	}
}

// A write that waits for the file ends with its context, and leaves the
// connection its busy timeout, which its reads need.
func TestWaitingWriteEndsWithItsContext(t *testing.T) {
	a, b, _ := twoHandles(t)
	k, _ := create(t, a, "s1")
	tx, err := b.db.Begin()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback() }()
	cx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel()
	if _, err := a.Offer(cx, k, journal.InboxMsg{Kind: "message", DedupeKey: "m1", From: "api"}); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("a write on a locked file = %v, want its context's error", err)
	}
	var ms int64
	if err := a.db.QueryRow("PRAGMA busy_timeout").Scan(&ms); err != nil || ms != busyTimeout.Milliseconds() {
		t.Fatalf("busy_timeout = %d (%v), want %d", ms, err, busyTimeout.Milliseconds())
	}
}

// A context that ends at any moment of the wait for the file, the moment
// the busy timeout is taken off included, leaves the connection its busy
// timeout.
func TestCanceledWaitKeepsTheBusyTimeout(t *testing.T) {
	s, _, _ := twoHandles(t)
	for i := range 4000 {
		conn, err := s.db.Conn(ctx)
		if err != nil {
			t.Fatal(err)
		}
		cx, cancel := context.WithCancel(ctx)
		go func() {
			for end := time.Now().Add(time.Duration(i%100) * time.Microsecond); time.Now().Before(end); {
			}
			cancel()
		}()
		if tx, err := s.lock(cx, conn); err == nil {
			_ = tx.Rollback()
		}
		cancel()
		_ = conn.Close()
		var ms int64
		if err := s.db.QueryRow("PRAGMA busy_timeout").Scan(&ms); err != nil || ms != busyTimeout.Milliseconds() {
			t.Fatalf("after cancel %d: busy_timeout = %d (%v), want %d", i, ms, err, busyTimeout.Milliseconds())
		}
	}
}
