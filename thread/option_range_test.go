package thread_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/weftbase/weft/core"
	"github.com/weftbase/weft/core/wefttest"
	"github.com/weftbase/weft/journal/memstore"
	"github.com/weftbase/weft/thread"
)

// One range rule for every numeric option, checked where the option is
// consumed: 0 is the option's default (or its documented meaning), and
// a value out of range is an error wrapping ErrBadInput that names the
// option and the range it accepts. The CompactionConfig's numeric
// fields follow it too, naming the field
// (TestCompactionConfigRefusals).
func TestOptionRanges(t *testing.T) {
	ctx := context.Background()
	refused := func(t *testing.T, what string, err error, option string) {
		t.Helper()
		if !errors.Is(err, thread.ErrBadInput) || !strings.Contains(err.Error(), option+"(") || !strings.Contains(err.Error(), "out of range") {
			t.Errorf("%s = %v; want ErrBadInput naming %s and its range", what, err, option)
		}
	}

	t.Run("storage", func(t *testing.T) {
		for _, c := range []struct {
			option string
			opt    thread.StorageOption
		}{
			{"LeaseTTL", thread.LeaseTTL(-time.Second)},
			{"LeaseTTL", thread.LeaseTTL(time.Microsecond)},
			{"CacheBytes", thread.CacheBytes(-1)},
			{"CacheIdleTTL", thread.CacheIdleTTL(-time.Second)},
		} {
			_, err := thread.NewStorage(memstore.New(time.Now), thread.InsecureDerivedKeys(), c.opt)
			refused(t, "NewStorage with "+c.option, err, c.option)
			func() {
				defer func() {
					err, _ := recover().(error)
					refused(t, "Memory with "+c.option, err, c.option)
				}()
				thread.Memory(c.opt)
			}()
		}
		st, err := thread.NewStorage(memstore.New(time.Now), thread.InsecureDerivedKeys(), thread.LeaseTTL(0), thread.CacheBytes(0), thread.CacheIdleTTL(0))
		if err != nil {
			t.Fatalf("zero storage options = %v; want the defaults", err)
		}
		_ = st.Close()
		// A nil value is the default, as 0 is: no source, the system
		// clock, no keyring, no hook.
		st, err = thread.NewStorage(memstore.New(time.Now), thread.InsecureDerivedKeys(), thread.Keys(nil), thread.WithClock(nil), thread.ApproverKeys(nil), thread.OnApproval(nil))
		if err != nil {
			t.Fatalf("nil storage options = %v; want the defaults", err)
		}
		_ = st.Close()
	})

	t.Run("define", func(t *testing.T) {
		for _, c := range []struct {
			option string
			bad    thread.DefineOption
			zero   thread.DefineOption
		}{
			{"MaxRestarts", thread.MaxRestarts(-1), thread.MaxRestarts(0)},
			{"MaxDeliveredTurns", thread.MaxDeliveredTurns(-1), thread.MaxDeliveredTurns(0)},
			{"MaxSubagents", thread.MaxSubagents(-1), thread.MaxSubagents(0)},
			{"ModelTimeout", thread.ModelTimeout(-time.Second), thread.ModelTimeout(0)},
			{"ApprovalExpiry", thread.ApprovalExpiry(-time.Second), thread.ApprovalExpiry(0)},
		} {
			agent := core.New(wefttest.Script())
			_, err := thread.Define("support", agent, c.bad)
			refused(t, "Define with "+c.option, err, c.option)
			if _, err := thread.Define("support", agent, c.zero); err != nil {
				t.Errorf("Define with %s at zero (or its required value) = %v", c.option, err)
			}
		}
	})

	t.Run("worker", func(t *testing.T) {
		st := thread.Memory()
		w := mustWorker(t, st, mustDefine(t, core.New(wefttest.Script(), core.Name("test-agent"))))
		for _, c := range []struct {
			option string
			opt    thread.WorkerOption
		}{
			{"Concurrency", thread.Concurrency(-1)},
			{"ShutdownGrace", thread.ShutdownGrace(-time.Second)},
			{"WakeBudget", thread.WakeBudget(-time.Second)},
		} {
			refused(t, "Run with "+c.option, w.Run(ctx, c.opt), c.option)
		}
		for _, c := range []struct {
			option string
			opt    thread.WakeOption
		}{
			{"WakeBudget", thread.WakeBudget(-time.Second)},
		} {
			_, err := w.Wake(ctx, thread.SessionKey{ID: "any"}, c.opt)
			refused(t, "Wake with "+c.option, err, c.option)
		}
		ended, cancel := context.WithCancel(ctx)
		cancel()
		if err := w.Run(ended, thread.Concurrency(0), thread.ShutdownGrace(0), thread.WakeBudget(0)); err != nil {
			t.Errorf("Run with zero options = %v; want the defaults (no grace for ShutdownGrace)", err)
		}
	})
}
