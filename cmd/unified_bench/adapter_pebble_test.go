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

	// Zero remaining budget must fail closed before starting a new sample.
	calls := 0
	err = waitForPebbleIdle(0, time.Millisecond, func() (int64, int64) {
		calls++
		return 0, 0
	})
	if err == nil {
		t.Fatalf("expected timeout error when deadline is already expired")
	}
	if calls != 0 {
		t.Fatalf("expected 0 sample calls at 0 timeout, got %d", calls)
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
	// Already-idle path must confirm with 2 samples and 0 sleep charged to throughput.
	var alreadyIdleSleeps []time.Duration
	alreadyIdleSamples := 0
	err := waitForPebbleIdleWithHooks(
		10*time.Second,
		50*time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		make(chan struct{}, 1),
		func() (int64, int64) {
			alreadyIdleSamples++
			return 0, 0
		},
		func(d time.Duration) {
			alreadyIdleSleeps = append(alreadyIdleSleeps, d)
		},
		nil,
	)
	if err != nil {
		t.Fatalf("already-idle waitForPebbleIdleWithHooks: %v", err)
	}
	if alreadyIdleSamples != 2 {
		t.Fatalf("alreadyIdleSamples = %d, want 2 consecutive idle samples", alreadyIdleSamples)
	}
	if len(alreadyIdleSleeps) != 0 {
		t.Fatalf("alreadyIdleSleeps = %v, want 0 sleeps on already-idle path", alreadyIdleSleeps)
	}
}

func TestWaitForPebbleIdleWithNotifyWakesPromptlyOnEvent(t *testing.T) {
	notify := make(chan struct{}, 1)
	var busy atomic.Bool
	busy.Store(true)
	var slept []time.Duration
	samples := 0
	err := waitForPebbleIdleWithHooks(
		5*time.Second,
		time.Hour, // fallback poll never fires if notify wakes select
		pebbleIdleConfirmRecheckDelay,
		notify,
		func() (int64, int64) {
			samples++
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
	if samples != 3 {
		t.Fatalf("samples = %d, want 3 (1 busy + 2 consecutive idle samples)", samples)
	}
	if len(slept) != 0 {
		t.Fatalf("slept = %v, want 0 fixed confirmation sleeps charged after busy-to-idle transition", slept)
	}

	// Busy-to-idle transition with remaining budget shorter than
	// pebbleIdleConfirmRecheckDelay (100us) must still take the second idle
	// confirmation sample immediately instead of sleeping away the budget.
	base := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	deadline := base.Add(10 * time.Millisecond)
	now := base.Add(9950 * time.Microsecond) // 50us < 100us remaining
	busy.Store(true)
	shortBudgetSamples := 0
	var shortBudgetSleeps []time.Duration
	notifyShort := make(chan struct{}, 1)
	err = waitForPebbleIdleUntilDeadlineWithClock(
		deadline,
		10*time.Millisecond,
		time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		notifyShort,
		func() (int64, int64) {
			shortBudgetSamples++
			if busy.Load() {
				return 1, 0
			}
			return 0, 0
		},
		func(d time.Duration) {
			shortBudgetSleeps = append(shortBudgetSleeps, d)
			now = now.Add(d)
		},
		func() {
			busy.Store(false)
			notifyShort <- struct{}{}
		},
		func() time.Time {
			return now
		},
	)
	if err != nil {
		t.Fatalf("busy-to-idle with <100us remaining failed: %v", err)
	}
	if shortBudgetSamples != 3 {
		t.Fatalf("shortBudgetSamples = %d, want 3 (1 busy + 2 idle)", shortBudgetSamples)
	}
	if len(shortBudgetSleeps) != 0 {
		t.Fatalf("shortBudgetSleeps = %v, want 0", shortBudgetSleeps)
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
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseStartup) })
	})
	var startupFinished atomic.Bool

	wrapper := &PebbleWrapper{
		asyncFlushHook: func() (<-chan struct{}, error) {
			close(startupEntered)
			<-releaseStartup
			startupFinished.Store(true)
			return nil, nil
		},
	}

	settleDone := make(chan error, 1)
	go func() {
		settleDone <- wrapper.SettleBackgroundWork(40 * time.Millisecond)
	}()
	select {
	case <-startupEntered:
	case err := <-settleDone:
		t.Fatalf("SettleBackgroundWork returned before entering asyncFlushHook: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for asyncFlushHook entry")
	}
	select {
	case err := <-settleDone:
		if err == nil || !strings.Contains(err.Error(), "flush timed out") {
			t.Fatalf("expected blocking AsyncFlush startup to time out, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for SettleBackgroundWork timeout")
	}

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

	releaseOnce.Do(func() { close(releaseStartup) })
	select {
	case closeErr := <-closeDone:
		if closeErr != nil {
			t.Fatalf("Close after startup release failed: %v", closeErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for Close after startup release")
	}
	select {
	case secondErr := <-secondCloseDone:
		if secondErr != nil {
			t.Fatalf("concurrent Close after startup release failed: %v", secondErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for concurrent Close after startup release")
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
	now := base.Add(9950 * time.Microsecond) // 50us before deadline
	samples := 0

	err := waitForPebbleIdleUntilDeadlineWithClock(
		deadline,
		10*time.Millisecond,
		time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		nil,
		func() (int64, int64) {
			samples++
			if samples == 2 {
				// Advance past deadline while the confirmation sample runs.
				now = deadline.Add(10 * time.Microsecond)
			}
			return 0, 0
		},
		nil,
		nil,
		func() time.Time {
			return now
		},
	)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected idle confirmation finishing after deadline to fail closed, got %v", err)
	}
	if samples != 2 {
		t.Fatalf("samples = %d, want 2", samples)
	}

	// Also verify no extra sample starts once a wait exhausts the budget.
	now = base.Add(9950 * time.Microsecond)
	postWaitSamples := 0
	err = waitForPebbleIdleUntilDeadlineWithClock(
		deadline,
		10*time.Millisecond,
		time.Millisecond,
		pebbleIdleConfirmRecheckDelay,
		nil,
		func() (int64, int64) {
			postWaitSamples++
			return 0, 1
		},
		func(d time.Duration) {
			now = deadline
		},
		nil,
		func() time.Time {
			return now
		},
	)
	if err == nil || !strings.Contains(err.Error(), "timed out") {
		t.Fatalf("expected timeout after busy wait exhausted budget, got %v", err)
	}
	if postWaitSamples != 1 {
		t.Fatalf("postWaitSamples = %d, want 1 without starting another sample at/after deadline", postWaitSamples)
	}
}

func TestPebbleCheckpointBoundsStalledMetricsSampleAndTracksOpUntilExit(t *testing.T) {
	orig := *pebbleCheckpointWaitCompactions
	*pebbleCheckpointWaitCompactions = true
	t.Cleanup(func() { *pebbleCheckpointWaitCompactions = orig })

	sampleEntered := make(chan struct{})
	releaseSample := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseSample) })
	})

	var sampleActive atomic.Bool
	var racedWithClose atomic.Bool
	var closed atomic.Bool

	wrapper := &PebbleWrapper{
		closeWaitTimeout: 15 * time.Millisecond,
		asyncFlushHook: func() (<-chan struct{}, error) {
			return nil, nil
		},
		metricsSampleHook: func(*pebble.DB) (int64, int64) {
			sampleActive.Store(true)
			close(sampleEntered)
			<-releaseSample
			sampleActive.Store(false)
			return 0, 0
		},
		closeDBHook: func(*pebble.DB) error {
			if sampleActive.Load() {
				racedWithClose.Store(true)
			}
			closed.Store(true)
			return nil
		},
	}

	ckptDone := make(chan error, 1)
	go func() {
		ckptDone <- wrapper.CheckpointWithTimeout(40 * time.Millisecond)
	}()
	select {
	case <-sampleEntered:
	case err := <-ckptDone:
		t.Fatalf("CheckpointWithTimeout returned before entering metricsSampleHook: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for metricsSampleHook entry")
	}
	select {
	case err := <-ckptDone:
		if err == nil || !strings.Contains(err.Error(), "metrics sample timed out") {
			t.Fatalf("expected stalled Pebble metrics sample to time out, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CheckpointWithTimeout metrics timeout")
	}

	closeErr := wrapper.CloseWithTimeout(15 * time.Millisecond)
	if closeErr == nil || !strings.Contains(closeErr.Error(), "pebble close timed out") {
		t.Fatalf("expected CloseWithTimeout to time out while metrics sample worker is active, got %v", closeErr)
	}
	if closed.Load() {
		t.Fatalf("closeDBHook ran while stalled metrics sample worker was still active")
	}

	releaseOnce.Do(func() { close(releaseSample) })
	syncCloseDone := make(chan error, 1)
	go func() {
		syncCloseDone <- wrapper.Close()
	}()
	select {
	case syncErr := <-syncCloseDone:
		if syncErr != nil {
			t.Fatalf("synchronous Close after releasing metrics sample worker failed: %v", syncErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for synchronous Close after releasing metrics sample worker")
	}
	if !closed.Load() {
		t.Fatalf("expected closeDBHook to finish once metrics sample worker exited")
	}
	if racedWithClose.Load() {
		t.Fatalf("closeDBHook raced with active metrics sample worker")
	}
}

func TestRunBenchmarkReturnsWhenPebbleAsyncFlushStartupStaysBlocked(t *testing.T) {
	startupEntered := make(chan struct{})
	releaseStartup := make(chan struct{})
	var releaseOnce sync.Once
	var (
		fixtureMu       sync.Mutex
		openedDir       string
		capturedWrapper *PebbleWrapper
	)

	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	key := fmt.Sprintf("mock_pebble_blocked_startup_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
		raw, err := NewPebble(dir)
		if err != nil {
			return nil, err
		}
		pw := raw.(*PebbleWrapper)
		pw.closeWaitTimeout = 15 * time.Millisecond
		pw.asyncFlushHook = func() (<-chan struct{}, error) {
			close(startupEntered)
			<-releaseStartup
			return nil, nil
		}
		fixtureMu.Lock()
		openedDir = dir
		capturedWrapper = pw
		fixtureMu.Unlock()
		nowUnixNs.Store(baseTime.Add(480 * time.Millisecond).UnixNano())
		return pw, nil
	})

	benchDone := make(chan struct{})
	done := make(chan error, 1)
	// Register cleanup after registerTempHiddenDB (LIFO) so blocking hooks are
	// released and runBenchmark exits before reading fixture state or
	// unregistering the hidden DB factory.
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseStartup) })
		select {
		case <-benchDone:
		case <-time.After(2 * time.Second):
			t.Errorf("timed out waiting for runBenchmark goroutine to exit during cleanup")
			return
		}
		fixtureMu.Lock()
		pw := capturedWrapper
		dir := openedDir
		fixtureMu.Unlock()
		if pw != nil {
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- pw.Close()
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
		if dir != "" {
			if err := os.RemoveAll(dir); err != nil {
				t.Errorf("RemoveAll(%s) after Pebble Close() failed: %v", dir, err)
			}
		}
	})

	go func() {
		defer close(benchDone)
		_, err := runBenchmark(BenchConfig{
			Keys:      16,
			ValueSize: 8,
			BatchSize: 8,
			DBsArg:    key,
			TestsArg:  "batch_write_steady",
			KeepDir:   false,
			MaxWall:   500 * time.Millisecond,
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

	fixtureMu.Lock()
	dir := openedDir
	fixtureMu.Unlock()
	// Directory must be retained while Pebble's close was deferred due to in-flight startup.
	if _, statErr := os.Stat(dir); statErr != nil {
		t.Fatalf("expected Pebble directory retained while in-flight startup prevented Close, statErr=%v", statErr)
	}
}

func TestRunBenchmarkReturnsWhenPebbleUnderlyingCloseStaysBlockedAfterFlushTimeout(t *testing.T) {
	neverFlushDone := make(chan struct{})
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})
	var releaseOnce sync.Once
	var (
		fixtureMu       sync.Mutex
		openedDir       string
		capturedWrapper *PebbleWrapper
	)

	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	key := fmt.Sprintf("mock_pebble_blocked_close_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
		raw, err := NewPebble(dir)
		if err != nil {
			return nil, err
		}
		pw := raw.(*PebbleWrapper)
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
		fixtureMu.Lock()
		openedDir = dir
		capturedWrapper = pw
		fixtureMu.Unlock()
		nowUnixNs.Store(baseTime.Add(480 * time.Millisecond).UnixNano())
		return pw, nil
	})

	benchDone := make(chan struct{})
	done := make(chan error, 1)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseClose) })
		select {
		case <-benchDone:
		case <-time.After(2 * time.Second):
			t.Errorf("timed out waiting for runBenchmark goroutine to exit during cleanup")
			return
		}
		fixtureMu.Lock()
		pw := capturedWrapper
		dir := openedDir
		fixtureMu.Unlock()
		if pw != nil {
			closeDone := make(chan error, 1)
			go func() {
				closeDone <- pw.Close()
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
		if dir != "" {
			if err := os.RemoveAll(dir); err != nil {
				t.Errorf("RemoveAll(%s) after Pebble Close() failed: %v", dir, err)
			}
		}
	})

	go func() {
		defer close(benchDone)
		_, err := runBenchmark(BenchConfig{
			Keys:      16,
			ValueSize: 8,
			BatchSize: 8,
			DBsArg:    key,
			TestsArg:  "batch_write_steady",
			KeepDir:   false,
			MaxWall:   500 * time.Millisecond,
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

	fixtureMu.Lock()
	dir := openedDir
	fixtureMu.Unlock()
	if _, statErr := os.Stat(dir); statErr != nil {
		t.Fatalf("expected Pebble directory retained while underlying db.Close() is still in flight, statErr=%v", statErr)
	}
}

func TestPebbleTimedOutCheckpointSkipsUnstartedLateFlush(t *testing.T) {
	raw, err := NewPebble(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebble: %v", err)
	}
	p := raw.(*PebbleWrapper)
	defer func() { _ = p.Close() }()

	hookEntered := make(chan struct{})
	releaseStart := make(chan struct{})
	workerExited := make(chan struct{})
	var releaseOnce sync.Once
	defer func() { releaseOnce.Do(func() { close(releaseStart) }) }()

	var flushCalls atomic.Int32
	p.beforeFlushStartHook = func() {
		close(hookEntered)
		<-releaseStart
	}
	p.afterFlushExitHook = func() {
		close(workerExited)
	}
	p.asyncFlushHook = func() (<-chan struct{}, error) {
		flushCalls.Add(1)
		ch := make(chan struct{})
		close(ch)
		return ch, nil
	}

	ckptDone := make(chan error, 1)
	go func() {
		ckptDone <- p.CheckpointWithTimeout(40 * time.Millisecond)
	}()
	select {
	case <-hookEntered:
	case ckptErr := <-ckptDone:
		t.Fatalf("CheckpointWithTimeout returned before entering beforeFlushStartHook: %v", ckptErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for beforeFlushStartHook entry")
	}
	select {
	case ckptErr := <-ckptDone:
		if ckptErr == nil || !strings.Contains(ckptErr.Error(), "flush timed out") {
			t.Fatalf("CheckpointWithTimeout err=%v, want flush timeout", ckptErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for CheckpointWithTimeout flush timeout")
	}
	releaseOnce.Do(func() { close(releaseStart) })
	select {
	case <-workerExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled flush worker to exit")
	}
	if got := flushCalls.Load(); got != 0 {
		t.Fatalf("expired CheckpointWithTimeout worker still started %d late flush(es), want 0", got)
	}
}
