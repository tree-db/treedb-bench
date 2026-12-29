package main

import (
	"strings"
	"sync/atomic"
	"testing"
	"time"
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

	close(releaseStartup)
	if closeErr := <-closeDone; closeErr != nil {
		t.Fatalf("Close after startup release failed: %v", closeErr)
	}
	if !startupFinished.Load() {
		t.Fatalf("Close returned before startup hook completed")
	}
	// Once closed, any late startTrackedAsyncFlush call refuses cleanly.
	if _, lateErr := wrapper.startTrackedAsyncFlush(); lateErr == nil {
		t.Fatalf("expected startTrackedAsyncFlush after Close to fail")
	}
}
