package main

import (
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/tree-db/treedb-bench/kvstore"
)

func TestWaitCompactionsTwoConsecutiveIdleSamples(t *testing.T) {
	type sample struct {
		flushes     int64
		compactions int64
	}
	seq := []sample{
		{flushes: 1, compactions: 0},
		{flushes: 0, compactions: 1},
		{flushes: 0, compactions: 0}, // transient idle (streak=1)
		{flushes: 0, compactions: 1}, // busy again (streak resets to 0)
		{flushes: 0, compactions: 0}, // idle #1
		{flushes: 0, compactions: 0}, // idle #2 -> done
	}
	idx := 0
	err := waitForPebbleIdle(2*time.Second, time.Millisecond, func() (int64, int64) {
		s := seq[idx]
		if idx < len(seq)-1 {
			idx++
		}
		return s.flushes, s.compactions
	})
	if err != nil {
		t.Fatalf("waitForPebbleIdle returned unexpected error: %v", err)
	}
	if idx != len(seq)-1 {
		t.Fatalf("waitForPebbleIdle returned early at sample %d, want %d", idx, len(seq)-1)
	}
}

func TestWaitCompactionsTimeoutReturnsError(t *testing.T) {
	err := waitForPebbleIdle(15*time.Millisecond, 2*time.Millisecond, func() (int64, int64) {
		return 1, 2
	})
	if err == nil {
		t.Fatalf("expected timeout error when flushes/compactions never drain")
	}
	if !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), "compactions_in_progress=2") {
		t.Fatalf("unexpected timeout error message: %v", err)
	}

	// Single idle sample right at timeout must still error rather than silently succeed.
	calls := 0
	err = waitForPebbleIdle(0, time.Millisecond, func() (int64, int64) {
		calls++
		return 0, 0
	})
	if err == nil {
		t.Fatalf("expected timeout error when deadline expires after only 1 idle sample")
	}
	if calls != 1 {
		t.Fatalf("expected 1 sample call at 0 timeout, got %d", calls)
	}
}

func TestPebbleCheckpointWaitCompactionsDefaultTrue(t *testing.T) {
	if !*pebbleCheckpointWaitCompactions {
		t.Fatalf("expected -pebble-checkpoint-wait-compactions default true for Checkpoint parity")
	}
}

func TestPebbleCheckpointWaitCompactionsIntegration(t *testing.T) {
	orig := *pebbleCheckpointWaitCompactions
	*pebbleCheckpointWaitCompactions = true
	t.Cleanup(func() { *pebbleCheckpointWaitCompactions = orig })

	db, err := NewPebble(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebble: %v", err)
	}
	defer func() { _ = db.Close() }()

	if err := db.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	cp, ok := db.(*PebbleWrapper)
	if !ok {
		t.Fatalf("NewPebble returned %T, want *PebbleWrapper", db)
	}
	if err := cp.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint with -pebble-checkpoint-wait-compactions=true: %v", err)
	}
	if err := cp.SettleBackgroundWork(5 * time.Second); err != nil {
		t.Fatalf("SettleBackgroundWork: %v", err)
	}
}

func TestWaitForPebbleIdleUsesIdleConfirmDelayWithoutBusyPollSleep(t *testing.T) {
	var sleeps []time.Duration
	samples := 0
	err := waitForPebbleIdleWithHooks(
		10*time.Second,
		50*time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		make(chan struct{}, 1),
		func() (int64, int64) {
			samples++
			return 0, 0
		},
		func(d time.Duration) {
			sleeps = append(sleeps, d)
		},
		nil,
	)
	if err != nil {
		t.Fatalf("waitForPebbleIdleWithHooks: %v", err)
	}
	if samples != 2 {
		t.Fatalf("samples = %d, want 2 consecutive idle samples", samples)
	}
	if len(sleeps) != 1 || sleeps[0] != pebbleIdleConfirmRecheckDelay {
		t.Fatalf("sleeps = %v, want single idle confirm delay [%s] without 50ms busy poll", sleeps, pebbleIdleConfirmRecheckDelay)
	}
}

func TestWaitForPebbleIdleWithNotifyWakesPromptlyOnEvent(t *testing.T) {
	notify := make(chan struct{}, 1)
	var busy atomic.Bool
	busy.Store(true)
	var slept []time.Duration
	err := waitForPebbleIdleWithHooks(
		5*time.Second,
		time.Hour, // fallback poll never fires if notify wakes select
		pebbleIdleConfirmRecheckDelay,
		notify,
		func() (int64, int64) {
			if busy.Load() {
				return 0, 1
			}
			return 0, 0
		},
		func(d time.Duration) {
			slept = append(slept, d)
		},
		func() {
			busy.Store(false)
			notify <- struct{}{}
		},
	)
	if err != nil {
		t.Fatalf("waitForPebbleIdleWithHooks: %v", err)
	}
	if len(slept) != 1 || slept[0] != pebbleIdleConfirmRecheckDelay {
		t.Fatalf("slept = %v, want single idle confirm delay [%s]", slept, pebbleIdleConfirmRecheckDelay)
	}
}

func TestSettlePebbleBackgroundWorkAppliesDeadlineToAsyncFlush(t *testing.T) {
	neverFlush := make(chan struct{})
	sampled := false
	err := settlePebbleBackgroundWorkWithHooks(
		5*time.Millisecond,
		time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		nil,
		func() (<-chan struct{}, error) {
			return neverFlush, nil
		},
		func() (int64, int64) {
			sampled = true
			return 0, 0
		},
		nil,
		nil,
	)
	if err == nil || !strings.Contains(err.Error(), "flush timed out") {
		t.Fatalf("expected flush timeout error, got %v", err)
	}
	if sampled {
		t.Fatalf("idle sampling should not run after flush deadline expires")
	}
}

func TestSettlePebbleBackgroundWorkAppliesDeadlineToBlockingAsyncFlushStartupAndCloseWaits(t *testing.T) {
	startupEntered := make(chan struct{})
	releaseStartup := make(chan struct{})
	var startupFinished atomic.Bool

	wrapper := &PebbleWrapper{
		asyncFlushHook: func() (<-chan struct{}, error) {
			close(startupEntered)
			<-releaseStartup
			startupFinished.Store(true)
			return nil, nil
		},
	}

	err := wrapper.SettleBackgroundWork(10 * time.Millisecond)
	if err == nil || !strings.Contains(err.Error(), "flush timed out") {
		t.Fatalf("expected blocking AsyncFlush startup to time out, got %v", err)
	}
	<-startupEntered

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- wrapper.Close()
	}()

	select {
	case closeErr := <-closeDone:
		t.Fatalf("Close returned before in-flight AsyncFlush startup finished: %v", closeErr)
	case <-time.After(10 * time.Millisecond):
	}

	// Concurrent Close callers must also wait while shutdown is pending rather
	// than returning an early nil before startup finishes.
	secondCloseDone := make(chan error, 1)
	go func() {
		secondCloseDone <- wrapper.Close()
	}()
	select {
	case secondErr := <-secondCloseDone:
		t.Fatalf("concurrent Close returned early while shutdown was still pending: %v", secondErr)
	case <-time.After(10 * time.Millisecond):
	}

	close(releaseStartup)
	if closeErr := <-closeDone; closeErr != nil {
		t.Fatalf("Close after startup release failed: %v", closeErr)
	}
	if secondErr := <-secondCloseDone; secondErr != nil {
		t.Fatalf("concurrent Close after startup release failed: %v", secondErr)
	}
	if !startupFinished.Load() {
		t.Fatalf("Close returned before startup hook completed")
	}
	// Once closed, any late operation or startTrackedAsyncFlush call refuses cleanly.
	if _, lateErr := wrapper.startTrackedAsyncFlush(); lateErr == nil {
		t.Fatalf("expected startTrackedAsyncFlush after Close to fail")
	}
	if lateSetErr := wrapper.Set([]byte("k"), []byte("v")); lateSetErr == nil {
		t.Fatalf("expected Set after Close to fail")
	}
}

func TestPebbleEnterLeaveOpZeroAllocs(t *testing.T) {
	wrapper := &PebbleWrapper{
		asyncFlushHook: func() (<-chan struct{}, error) { return nil, nil },
	}
	allocs := testing.AllocsPerRun(1000, func() {
		if _, err := wrapper.enterOp(); err != nil {
			t.Fatalf("enterOp: %v", err)
		}
		wrapper.leaveOp()
	})
	if allocs != 0 {
		t.Fatalf("enterOp/leaveOp allocs = %v, want 0", allocs)
	}
}

func TestPebbleIteratorConcurrentCloseSynchronizesCompletionAndLeaveOp(t *testing.T) {
	rawDB, err := NewPebble(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebble: %v", err)
	}
	wrapper := rawDB.(*PebbleWrapper)
	defer func() { _ = wrapper.Close() }()

	if err := wrapper.Set([]byte("k"), []byte("v")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	it, err := wrapper.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}

	start := make(chan struct{})
	var wg sync.WaitGroup
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-start
			if closeErr := it.Close(); closeErr != nil {
				t.Errorf("concurrent it.Close(): %v", closeErr)
			}
		}()
	}
	close(start)
	wg.Wait()

	if state := wrapper.opState.Load(); state != 0 {
		t.Fatalf("opState after concurrent iterator Close = %d, want 0", state)
	}
}

func TestWaitForPebbleIdleRejectsSecondIdleSampleAfterDeadline(t *testing.T) {
	base := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	deadline := base.Add(10 * time.Millisecond)
	now := base.Add(9950 * time.Microsecond) // 50us before deadline on first sample

	err := waitForPebbleIdleUntilDeadlineWithClock(
		deadline,
		10*time.Millisecond,
		time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		nil,
		func() (int64, int64) {
			return 0, 0
		},
		func(d time.Duration) {
			// Advance past deadline during the clipped confirmation sleep.
			now = deadline.Add(10 * time.Microsecond)
		},
		nil,
		func() time.Time {
			return now
		},
	)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected idle confirmation after deadline to fail closed, got %v", err)
	}
}

func TestRunBenchmarkReturnsWhenPebbleAsyncFlushStartupStaysBlocked(t *testing.T) {
	startupEntered := make(chan struct{})
	releaseStartup := make(chan struct{})
	var releaseOnce sync.Once
	var (
		openedDir       string
		capturedWrapper *PebbleWrapper
	)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseStartup) })
		if capturedWrapper != nil {
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- capturedWrapper.Close()
			}()
			select {
			case closeErr := <-closeDone:
				if closeErr != nil {
					t.Errorf("deferred Pebble Close() failed: %v", closeErr)
					return
				}
			case <-time.After(2 * time.Second):
				t.Errorf("timed out waiting for deferred Pebble Close() to finish")
				return
			}
		}
		if openedDir != "" {
			if err := os.RemoveAll(openedDir); err != nil {
				t.Errorf("RemoveAll(%s) after Pebble Close() failed: %v", openedDir, err)
			}
		}
	})

	key := fmt.Sprintf("mock_pebble_blocked_startup_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
		openedDir = dir
		raw, err := NewPebble(dir)
		if err != nil {
			return nil, err
		}
		pw := raw.(*PebbleWrapper)
		capturedWrapper = pw
		pw.closeWaitTimeout = 15 * time.Millisecond
		pw.asyncFlushHook = func() (<-chan struct{}, error) {
			close(startupEntered)
			<-releaseStartup
			return nil, nil
		}
		return pw, nil
	})

	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	done := make(chan error, 1)
	go func() {
		_, err := runBenchmark(BenchConfig{
			Keys:      16,
			ValueSize: 8,
			BatchSize: 8,
			DBsArg:    key,
			TestsArg:  "batch_write_steady",
			KeepDir:   false,
			MaxWall:   20 * time.Millisecond,
			guardNow:  fakeNow,
			SeedUsed:  1,
		})
		done <- err
	}()

	select {
	case <-startupEntered:
	case err := <-done:
		t.Fatalf("runBenchmark returned before entering AsyncFlush startup hook: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for AsyncFlush startup hook entry")
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "flush timed out") || !strings.Contains(err.Error(), "close timed out") {
			t.Fatalf("expected joined flush + close timeout error while startup stayed blocked, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("runBenchmark hung waiting for permanently blocked AsyncFlush startup")
	}

	// Directory must be retained while Pebble's close was deferred due to in-flight startup.
	if _, statErr := os.Stat(openedDir); statErr != nil {
		t.Fatalf("expected Pebble directory retained while in-flight startup prevented Close, statErr=%v", statErr)
	}
}

func TestRunBenchmarkReturnsWhenPebbleUnderlyingCloseStaysBlockedAfterFlushTimeout(t *testing.T) {
	neverFlushDone := make(chan struct{})
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})
	var releaseOnce sync.Once
	var (
		openedDir       string
		capturedWrapper *PebbleWrapper
	)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseClose) })
		if capturedWrapper != nil {
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- capturedWrapper.Close()
			}()
			select {
			case closeErr := <-closeDone:
				if closeErr != nil {
					t.Errorf("deferred Pebble Close() failed: %v", closeErr)
					return
				}
			case <-time.After(2 * time.Second):
				t.Errorf("timed out waiting for deferred Pebble Close() to finish")
				return
			}
		}
		if openedDir != "" {
			if err := os.RemoveAll(openedDir); err != nil {
				t.Errorf("RemoveAll(%s) after Pebble Close() failed: %v", openedDir, err)
			}
		}
	})

	key := fmt.Sprintf("mock_pebble_blocked_close_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
		openedDir = dir
		raw, err := NewPebble(dir)
		if err != nil {
			return nil, err
		}
		pw := raw.(*PebbleWrapper)
		capturedWrapper = pw
		pw.closeWaitTimeout = 15 * time.Millisecond
		pw.asyncFlushHook = func() (<-chan struct{}, error) {
			// Startup succeeds immediately, returning a flush completion channel that never closes.
			return neverFlushDone, nil
		}
		pw.closeDBHook = func(db *pebble.DB) error {
			close(closeEntered)
			<-releaseClose
			if db != nil {
				return db.Close()
			}
			return nil
		}
		return pw, nil
	})

	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	done := make(chan error, 1)
	go func() {
		_, err := runBenchmark(BenchConfig{
			Keys:      16,
			ValueSize: 8,
			BatchSize: 8,
			DBsArg:    key,
			TestsArg:  "batch_write_steady",
			KeepDir:   false,
			MaxWall:   20 * time.Millisecond,
			guardNow:  fakeNow,
			SeedUsed:  1,
		})
		done <- err
	}()

	select {
	case <-closeEntered:
	case err := <-done:
		t.Fatalf("runBenchmark returned before entering Pebble closeDBHook: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Pebble closeDBHook entry")
	}
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "flush timed out") || !strings.Contains(err.Error(), "pebble close timed out") {
			t.Fatalf("expected joined flush + underlying close timeout error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("runBenchmark hung waiting for blocked Pebble db.Close()")
	}

	if _, statErr := os.Stat(openedDir); statErr != nil {
		t.Fatalf("expected Pebble directory retained while underlying db.Close() is still in flight, statErr=%v", statErr)
	}
}
