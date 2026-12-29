package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/tree-db/treedb-bench/kvstore"
)

var (
	pebbleNoSync                    = flag.Bool("pebble-nosync", false, "Pebble: explicitly choose NoSync (true) or Sync (false) for ordinary point and batch writes")
	pebbleCacheMB                   = flag.Int("pebble-cache-mb", 1024, "Pebble: block cache size in MiB")
	pebbleCheckpointWaitCompactions = flag.Bool("pebble-checkpoint-wait-compactions", true, "Pebble: wait for in-progress flushes and compactions to drain after Flush in Checkpoint()")
)

func init() {
	RegisterPreparedDB("pebble", preparePebbleOpen)
}

const pebbleClosingBit int64 = 1 << 62

type PebbleWrapper struct {
	db             *pebble.DB
	pointWriteOpts *pebble.WriteOptions
	batchWriteOpts *pebble.WriteOptions
	idleNotifyCh   chan struct{}

	// opState packs pebbleClosingBit with the count of admitted operations so
	// Get/Set/Delete/Batch.Commit admit and release with zero heap allocations.
	opState                atomic.Int64
	closeMu                sync.Mutex
	underlyingCloseStarted bool
	closeDoneCh            chan struct{}
	finalCloseErr          error
	timedOutCloseErr       error
	closeWaitTimeout       time.Duration
	asyncFlushHook         func() (<-chan struct{}, error)
	beforeFlushStartHook   func()
	afterFlushExitHook     func()
	closeDBHook            func(*pebble.DB) error
	metricsSampleHook      func(*pebble.DB) (flushesInProgress, compactionsInProgress int64)
	checkpointDeadlineHook func(deadline time.Time, budget time.Duration)
}

func preparePebbleOpen(dir string) (DBPreparedOpen, error) {
	cacheMB := *pebbleCacheMB
	noSync := *pebbleNoSync
	syncBatches := pebbleSyncBatches
	return func() (kvstore.DB, error) {
		return openPebbleWithOptions(dir, cacheMB, noSync, syncBatches)
	}, nil
}

func NewPebble(dir string) (kvstore.DB, error) {
	return openPebbleWithOptions(dir, *pebbleCacheMB, *pebbleNoSync, pebbleSyncBatches)
}

func openPebbleWithOptions(dir string, cacheMB int, noSync, syncBatches bool) (kvstore.DB, error) {
	idleNotifyCh := make(chan struct{}, 1)
	notifyIdle := func() {
		select {
		case idleNotifyCh <- struct{}{}:
		default:
		}
	}
	opts := &pebble.Options{
		Cache: pebble.NewCache(int64(cacheMB) * 1024 * 1024),
		EventListener: &pebble.EventListener{
			FlushBegin:      func(pebble.FlushInfo) { notifyIdle() },
			FlushEnd:        func(pebble.FlushInfo) { notifyIdle() },
			CompactionBegin: func(pebble.CompactionInfo) { notifyIdle() },
			CompactionEnd:   func(pebble.CompactionInfo) { notifyIdle() },
		},
	}
	db, err := pebble.Open(dir, opts)
	if err != nil {
		return nil, err
	}
	wrapper := &PebbleWrapper{
		db:             db,
		pointWriteOpts: pebble.NoSync,
		batchWriteOpts: pebble.NoSync,
		idleNotifyCh:   idleNotifyCh,
	}
	if !noSync {
		wrapper.pointWriteOpts = pebble.Sync
	}
	if syncBatches {
		wrapper.batchWriteOpts = pebble.Sync
	}
	return wrapper, nil
}

const defaultPebbleCloseFlushWait = 5 * time.Second

func (p *PebbleWrapper) Name() string { return "Pebble" }

func (p *PebbleWrapper) buildUnderlyingCloseRunnerLocked() func() {
	db := p.db
	closeHook := p.closeDBHook
	doneCh := p.closeDoneCh
	return func() {
		var err error
		if closeHook != nil {
			err = closeHook(db)
		} else if db != nil {
			err = db.Close()
		}
		p.closeMu.Lock()
		p.finalCloseErr = err
		close(doneCh)
		p.closeMu.Unlock()
	}
}

func (p *PebbleWrapper) tryStartUnderlyingClose() {
	var runClose func()
	p.closeMu.Lock()
	if !p.underlyingCloseStarted {
		p.underlyingCloseStarted = true
		runClose = p.buildUnderlyingCloseRunnerLocked()
	}
	p.closeMu.Unlock()
	if runClose != nil {
		go runClose()
	}
}

func (p *PebbleWrapper) enterOp() (*pebble.DB, error) {
	if p == nil {
		return nil, errors.New("pebble: database is closed")
	}
	for {
		cur := p.opState.Load()
		if cur&pebbleClosingBit != 0 {
			return nil, errors.New("pebble: database is closed")
		}
		if p.opState.CompareAndSwap(cur, cur+1) {
			if p.db == nil && p.asyncFlushHook == nil && p.closeDBHook == nil {
				p.leaveOp()
				return nil, errors.New("pebble: database is closed")
			}
			return p.db, nil
		}
	}
}

func (p *PebbleWrapper) leaveOp() {
	if p.opState.Add(-1) == pebbleClosingBit {
		p.tryStartUnderlyingClose()
	}
}

func (p *PebbleWrapper) startCloseOnce() chan struct{} {
	p.closeMu.Lock()
	if p.closeDoneCh != nil {
		doneCh := p.closeDoneCh
		p.closeMu.Unlock()
		return doneCh
	}
	doneCh := make(chan struct{})
	p.closeDoneCh = doneCh
	p.closeMu.Unlock()

	for {
		cur := p.opState.Load()
		if p.opState.CompareAndSwap(cur, cur|pebbleClosingBit) {
			if cur == 0 {
				p.tryStartUnderlyingClose()
			}
			break
		}
	}
	return doneCh
}

// Close synchronously drains in-flight operations and closes Pebble once.
// Concurrent Close callers wait for the shared shutdown outcome rather than
// returning nil while shutdown is still pending.
func (p *PebbleWrapper) Close() error {
	if p == nil {
		return nil
	}
	doneCh := p.startCloseOnce()
	<-doneCh
	p.closeMu.Lock()
	err := p.finalCloseErr
	p.closeMu.Unlock()
	return err
}

func (p *PebbleWrapper) WaitCloseOutcome() error {
	if p == nil {
		return nil
	}
	p.closeMu.Lock()
	doneCh := p.closeDoneCh
	p.closeMu.Unlock()
	if doneCh == nil {
		return errors.New("pebble: close not started")
	}
	<-doneCh
	p.closeMu.Lock()
	err := p.finalCloseErr
	p.closeMu.Unlock()
	return err
}

// CloseWithTimeout initiates shutdown and waits up to timeout (or
// closeWaitTimeout when configured) for admitted operations to drain and
// Pebble db.Close() to finish. If the deadline expires first, it returns an
// error without closing Pebble while operations remain active; final closure
// runs asynchronously once all admitted operations release.
func (p *PebbleWrapper) CloseWithTimeout(timeout time.Duration) error {
	if p == nil {
		return nil
	}
	p.closeMu.Lock()
	if p.timedOutCloseErr != nil {
		err := p.timedOutCloseErr
		p.closeMu.Unlock()
		return err
	}
	waitBudget := timeout
	if p.closeWaitTimeout > 0 {
		waitBudget = p.closeWaitTimeout
	}
	if waitBudget <= 0 {
		waitBudget = defaultPebbleCloseFlushWait
	}
	p.closeMu.Unlock()

	doneCh := p.startCloseOnce()
	timer := time.NewTimer(waitBudget)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	select {
	case <-doneCh:
		p.closeMu.Lock()
		if p.timedOutCloseErr != nil {
			err := p.timedOutCloseErr
			p.closeMu.Unlock()
			return err
		}
		err := p.finalCloseErr
		p.closeMu.Unlock()
		return err
	case <-timer.C:
		timeoutErr := fmt.Errorf("pebble close timed out after %s", waitBudget)
		p.closeMu.Lock()
		if p.timedOutCloseErr == nil {
			p.timedOutCloseErr = timeoutErr
		} else {
			timeoutErr = p.timedOutCloseErr
		}
		p.closeMu.Unlock()
		return timeoutErr
	}
}

func (p *PebbleWrapper) startTrackedAsyncFlush() (<-chan struct{}, error) {
	db, err := p.enterOp()
	if err != nil {
		return nil, err
	}
	defer p.leaveOp()
	if p.asyncFlushHook != nil {
		return p.asyncFlushHook()
	}
	return db.AsyncFlush()
}

func (p *PebbleWrapper) flushTrackedUntilDeadline(deadline time.Time, timeout time.Duration, phase string) error {
	timeoutErr := fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return timeoutErr
	}
	db, err := p.enterOp()
	if err != nil {
		return err
	}
	timer := time.NewTimer(remaining)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	beforeStart := p.beforeFlushStartHook
	afterExit := p.afterFlushExitHook
	asyncHook := p.asyncFlushHook
	var claimMu sync.Mutex
	runState := int32(0) // 0 = pending, 1 = started, 2 = canceled before start
	startCh := make(chan pebbleAsyncFlushStartResult, 1)
	go func() {
		if afterExit != nil {
			defer afterExit()
		}
		if beforeStart != nil {
			beforeStart()
		}
		claimMu.Lock()
		if runState != 0 {
			claimMu.Unlock()
			return
		}
		if !time.Now().Before(deadline) {
			runState = 2
			claimMu.Unlock()
			p.leaveOp()
			startCh <- pebbleAsyncFlushStartResult{err: timeoutErr}
			return
		}
		runState = 1
		claimMu.Unlock()

		released := false
		defer func() {
			if !released {
				p.leaveOp()
			}
		}()
		var done <-chan struct{}
		var flushErr error
		if asyncHook != nil {
			done, flushErr = asyncHook()
		} else {
			done, flushErr = db.AsyncFlush()
		}
		released = true
		p.leaveOp()
		startCh <- pebbleAsyncFlushStartResult{done: done, err: flushErr}
	}()

	var flushDone <-chan struct{}
	select {
	case res := <-startCh:
		if res.err != nil {
			return res.err
		}
		if !time.Now().Before(deadline) {
			return timeoutErr
		}
		flushDone = res.done
	case <-timer.C:
		claimMu.Lock()
		canceledHere := runState == 0
		if canceledHere {
			runState = 2
		}
		claimMu.Unlock()
		if canceledHere {
			p.leaveOp()
		}
		return timeoutErr
	}

	if flushDone != nil {
		select {
		case <-flushDone:
		case <-timer.C:
			return timeoutErr
		}
	}
	if !time.Now().Before(deadline) {
		return timeoutErr
	}
	return nil
}

func (p *PebbleWrapper) Get(key []byte) ([]byte, error) {
	db, err := p.enterOp()
	if err != nil {
		return nil, err
	}
	defer p.leaveOp()
	val, closer, err := db.Get(key)
	if err == pebble.ErrNotFound {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	ret := append([]byte(nil), val...)
	if ret == nil {
		ret = []byte{}
	}
	if err := closer.Close(); err != nil {
		return nil, err
	}
	return ret, nil
}

func (p *PebbleWrapper) Set(key, value []byte) error {
	db, err := p.enterOp()
	if err != nil {
		return err
	}
	defer p.leaveOp()
	return db.Set(key, value, p.pointWriteOpts)
}

func (p *PebbleWrapper) Delete(key []byte) error {
	db, err := p.enterOp()
	if err != nil {
		return err
	}
	defer p.leaveOp()
	return db.Delete(key, p.pointWriteOpts)
}

func (p *PebbleWrapper) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeNative
}

const defaultPebbleCheckpointTimeout = 120 * time.Second

func (p *PebbleWrapper) flushSyncTracked(db *pebble.DB) error {
	if p.asyncFlushHook != nil {
		done, err := p.asyncFlushHook()
		if err != nil {
			return err
		}
		if done != nil {
			<-done
		}
		return nil
	}
	if db == nil {
		return nil
	}
	return db.Flush()
}

func (p *PebbleWrapper) Checkpoint() error {
	if p == nil {
		return nil
	}
	db, err := p.enterOp()
	if err != nil {
		return err
	}
	defer p.leaveOp()
	if err := p.flushSyncTracked(db); err != nil {
		return err
	}
	if *pebbleCheckpointWaitCompactions && (db != nil || p.metricsSampleHook != nil) {
		return p.waitCompactionsTracked(db, defaultPebbleCheckpointTimeout)
	}
	return nil
}

func (p *PebbleWrapper) sampleActivityUntilDeadline(deadline time.Time, timeout time.Duration) (int64, int64, error) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return 0, 0, fmt.Errorf("pebble metrics sample timed out after %s", timeout)
	}
	db, err := p.enterOp()
	if err != nil {
		return 0, 0, err
	}
	hook := p.metricsSampleHook

	type sampleResult struct {
		flushes     int64
		compactions int64
	}
	var claimMu sync.Mutex
	runState := int32(0) // 0 = pending, 1 = started, 2 = canceled before start
	resCh := make(chan sampleResult, 1)
	go func() {
		claimMu.Lock()
		if runState != 0 {
			claimMu.Unlock()
			return
		}
		if !time.Now().Before(deadline) {
			runState = 2
			claimMu.Unlock()
			p.leaveOp()
			return
		}
		runState = 1
		claimMu.Unlock()
		defer p.leaveOp()
		if hook != nil {
			f, c := hook(db)
			resCh <- sampleResult{flushes: f, compactions: c}
			return
		}
		if db == nil {
			resCh <- sampleResult{}
			return
		}
		m := db.Metrics()
		resCh <- sampleResult{
			flushes:     m.Flush.NumInProgress,
			compactions: m.Compact.NumInProgress,
		}
	}()

	timer := time.NewTimer(remaining)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	select {
	case res := <-resCh:
		if !time.Now().Before(deadline) {
			return res.flushes, res.compactions, fmt.Errorf("pebble checkpoint wait timed out after %s with flushes_in_progress=%d compactions_in_progress=%d",
				timeout, res.flushes, res.compactions)
		}
		return res.flushes, res.compactions, nil
	case <-timer.C:
		claimMu.Lock()
		canceledHere := runState == 0
		if canceledHere {
			runState = 2
		}
		claimMu.Unlock()
		if canceledHere {
			p.leaveOp()
		}
		return 0, 0, fmt.Errorf("pebble metrics sample timed out after %s", timeout)
	}
}

func (p *PebbleWrapper) CheckpointWithTimeout(timeout time.Duration) error {
	if p == nil {
		return nil
	}
	db, err := p.enterOp()
	if err != nil {
		return err
	}
	defer p.leaveOp()
	if timeout <= 0 {
		timeout = defaultPebbleCheckpointTimeout
	}
	deadline := time.Now().Add(timeout)
	if p.checkpointDeadlineHook != nil {
		p.checkpointDeadlineHook(deadline, timeout)
	}
	if err := p.flushTrackedUntilDeadline(deadline, timeout, "checkpoint"); err != nil {
		return err
	}
	if *pebbleCheckpointWaitCompactions && (db != nil || p.metricsSampleHook != nil) {
		return waitForPebbleIdleUntilDeadlineErrWithClock(
			deadline,
			timeout,
			pebbleIdleBusyFallbackPoll,
			pebbleIdleConfirmRecheckDelay,
			p.idleNotifyCh,
			func() (int64, int64, error) {
				return p.sampleActivityUntilDeadline(deadline, timeout)
			},
			nil,
			nil,
			time.Now,
		)
	}
	return nil
}

// CheckpointSettlesBackgroundWork reports whether Pebble's regular Checkpoint()
// waits for flushes and compactions to drain rather than returning after Flush.
func (p *PebbleWrapper) CheckpointSettlesBackgroundWork() bool {
	return pebbleCheckpointWaitCompactions != nil && *pebbleCheckpointWaitCompactions
}

// SettleBackgroundWork flushes Pebble memtables and waits for all in-progress
// flushes and compactions to drain within a single shared timeout budget,
// regardless of -pebble-checkpoint-wait-compactions.
func (p *PebbleWrapper) SettleBackgroundWork(timeout time.Duration) error {
	if p == nil {
		return nil
	}
	_, err := p.enterOp()
	if err != nil {
		return err
	}
	defer p.leaveOp()
	if timeout <= 0 {
		timeout = defaultPebbleCheckpointTimeout
	}
	deadline := time.Now().Add(timeout)
	if p.checkpointDeadlineHook != nil {
		p.checkpointDeadlineHook(deadline, timeout)
	}
	if err := p.flushTrackedUntilDeadline(deadline, timeout, "pre-settle"); err != nil {
		return err
	}
	return waitForPebbleIdleUntilDeadlineErrWithClock(
		deadline,
		timeout,
		pebbleIdleBusyFallbackPoll,
		pebbleIdleConfirmRecheckDelay,
		p.idleNotifyCh,
		func() (int64, int64, error) {
			return p.sampleActivityUntilDeadline(deadline, timeout)
		},
		nil,
		nil,
		time.Now,
	)
}

type pebbleAsyncFlushStartResult struct {
	done <-chan struct{}
	err  error
}

func flushPebbleUntilDeadline(
	deadline time.Time,
	timeout time.Duration,
	phase string,
	startAsyncFlush func() (<-chan struct{}, error),
) error {
	timeoutErr := fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return timeoutErr
	}
	timer := time.NewTimer(remaining)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	var claimMu sync.Mutex
	runState := int32(0)
	startCh := make(chan pebbleAsyncFlushStartResult, 1)
	go func() {
		claimMu.Lock()
		if runState != 0 || !time.Now().Before(deadline) {
			if runState == 0 {
				runState = 2
			}
			claimMu.Unlock()
			return
		}
		runState = 1
		claimMu.Unlock()
		done, err := startAsyncFlush()
		startCh <- pebbleAsyncFlushStartResult{done: done, err: err}
	}()

	var flushDone <-chan struct{}
	select {
	case res := <-startCh:
		if res.err != nil {
			return res.err
		}
		if !time.Now().Before(deadline) {
			return timeoutErr
		}
		flushDone = res.done
	case <-timer.C:
		claimMu.Lock()
		if runState == 0 {
			runState = 2
		}
		claimMu.Unlock()
		return timeoutErr
	}

	if flushDone != nil {
		select {
		case <-flushDone:
		case <-timer.C:
			return fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
		}
	}
	if !time.Now().Before(deadline) {
		return fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
	}
	return nil
}

func settlePebbleBackgroundWorkWithHooks(
	timeout, busyPollInterval, idleConfirmDelay time.Duration,
	notify <-chan struct{},
	startAsyncFlush func() (<-chan struct{}, error),
	sample func() (flushesInProgress, compactionsInProgress int64),
	sleepFn func(time.Duration),
	onWaitNotify func(),
) error {
	deadline := time.Now().Add(timeout)
	if err := flushPebbleUntilDeadline(deadline, timeout, "pre-settle", startAsyncFlush); err != nil {
		return err
	}
	return waitForPebbleIdleUntilDeadline(
		deadline,
		timeout,
		busyPollInterval,
		idleConfirmDelay,
		notify,
		sample,
		sleepFn,
		onWaitNotify,
	)
}

const (
	pebbleIdleConfirmRecheckDelay = 100 * time.Microsecond
	pebbleIdleBusyFallbackPoll    = 5 * time.Millisecond
)

func (p *PebbleWrapper) waitCompactions(timeout time.Duration) error {
	db, err := p.enterOp()
	if err != nil {
		return err
	}
	defer p.leaveOp()
	return p.waitCompactionsTracked(db, timeout)
}

func (p *PebbleWrapper) waitCompactionsTracked(db *pebble.DB, timeout time.Duration) error {
	if db == nil && p.metricsSampleHook == nil {
		return nil
	}
	if timeout <= 0 {
		timeout = defaultPebbleCheckpointTimeout
	}
	deadline := time.Now().Add(timeout)
	if p.checkpointDeadlineHook != nil {
		p.checkpointDeadlineHook(deadline, timeout)
	}
	return waitForPebbleIdleUntilDeadlineErrWithClock(
		deadline,
		timeout,
		pebbleIdleBusyFallbackPoll,
		pebbleIdleConfirmRecheckDelay,
		p.idleNotifyCh,
		func() (int64, int64, error) {
			return p.sampleActivityUntilDeadline(deadline, timeout)
		},
		nil,
		nil,
		time.Now,
	)
}

func waitForPebbleIdle(timeout, pollInterval time.Duration, sample func() (flushesInProgress, compactionsInProgress int64)) error {
	return waitForPebbleIdleWithNotify(timeout, pollInterval, pollInterval, nil, sample)
}

func waitForPebbleIdleWithNotify(
	timeout, busyPollInterval, idleConfirmDelay time.Duration,
	notify <-chan struct{},
	sample func() (flushesInProgress, compactionsInProgress int64),
) error {
	return waitForPebbleIdleWithHooks(timeout, busyPollInterval, idleConfirmDelay, notify, sample, nil, nil)
}

func waitForPebbleIdleWithHooks(
	timeout, busyPollInterval, idleConfirmDelay time.Duration,
	notify <-chan struct{},
	sample func() (flushesInProgress, compactionsInProgress int64),
	sleepFn func(time.Duration),
	onWaitNotify func(),
) error {
	return waitForPebbleIdleUntilDeadline(
		time.Now().Add(timeout),
		timeout,
		busyPollInterval,
		idleConfirmDelay,
		notify,
		sample,
		sleepFn,
		onWaitNotify,
	)
}

func waitForPebbleIdleUntilDeadline(
	deadline time.Time,
	timeout, busyPollInterval, idleConfirmDelay time.Duration,
	notify <-chan struct{},
	sample func() (flushesInProgress, compactionsInProgress int64),
	sleepFn func(time.Duration),
	onWaitNotify func(),
) error {
	return waitForPebbleIdleUntilDeadlineWithClock(
		deadline,
		timeout,
		busyPollInterval,
		idleConfirmDelay,
		notify,
		sample,
		sleepFn,
		onWaitNotify,
		time.Now,
	)
}

func waitForPebbleIdleUntilDeadlineWithClock(
	deadline time.Time,
	timeout, busyPollInterval, idleConfirmDelay time.Duration,
	notify <-chan struct{},
	sample func() (flushesInProgress, compactionsInProgress int64),
	sleepFn func(time.Duration),
	onWaitNotify func(),
	nowFn func() time.Time,
) error {
	return waitForPebbleIdleUntilDeadlineErrWithClock(
		deadline,
		timeout,
		busyPollInterval,
		idleConfirmDelay,
		notify,
		func() (int64, int64, error) {
			f, c := sample()
			return f, c, nil
		},
		sleepFn,
		onWaitNotify,
		nowFn,
	)
}

func waitForPebbleIdleUntilDeadlineErrWithClock(
	deadline time.Time,
	timeout, busyPollInterval, idleConfirmDelay time.Duration,
	notify <-chan struct{},
	sample func() (flushesInProgress, compactionsInProgress int64, err error),
	sleepFn func(time.Duration),
	onWaitNotify func(),
	nowFn func() time.Time,
) error {
	if sleepFn == nil {
		sleepFn = time.Sleep
	}
	if nowFn == nil {
		nowFn = time.Now
	}
	_ = idleConfirmDelay
	idleStreak := 0
	var lastFlushes, lastCompactions int64
	for {
		if !nowFn().Before(deadline) {
			return fmt.Errorf("pebble checkpoint wait timed out after %s with flushes_in_progress=%d compactions_in_progress=%d (idle_streak=%d)",
				timeout, lastFlushes, lastCompactions, idleStreak)
		}
		var sampleErr error
		lastFlushes, lastCompactions, sampleErr = sample()
		if sampleErr != nil {
			return sampleErr
		}
		now := nowFn()
		if lastFlushes == 0 && lastCompactions == 0 {
			idleStreak++
			if !now.Before(deadline) {
				return fmt.Errorf("pebble checkpoint wait timed out after %s with flushes_in_progress=%d compactions_in_progress=%d (idle_streak=%d)",
					timeout, lastFlushes, lastCompactions, idleStreak)
			}
			if idleStreak >= 2 {
				return nil
			}
			// Pebble's flush/compact completion path schedules any follow-up work
			// synchronously under DB.mu before clearing flushing/compactingCount.
			// Yield once and re-sample immediately—both on the already-idle path
			// and after busy background work drains—without charging a fixed sleep
			// or consuming a short remaining budget before the second sample.
			runtime.Gosched()
			continue
		}
		idleStreak = 0
		if !now.Before(deadline) {
			return fmt.Errorf("pebble checkpoint wait timed out after %s with flushes_in_progress=%d compactions_in_progress=%d (idle_streak=%d)",
				timeout, lastFlushes, lastCompactions, idleStreak)
		}
		waitFor := busyPollInterval
		remaining := deadline.Sub(now)
		if remaining < waitFor {
			waitFor = remaining
		}
		if waitFor <= 0 {
			continue
		}
		if notify == nil {
			sleepFn(waitFor)
			continue
		}
		timer := time.NewTimer(waitFor)
		if onWaitNotify != nil {
			onWaitNotify()
		}
		select {
		case <-notify:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
		case <-timer.C:
		}
	}
}

func (p *PebbleWrapper) CompactStorage(ctx context.Context) error {
	db, err := p.enterOp()
	if err != nil {
		return kvstore.ErrUnsupported
	}
	defer p.leaveOp()
	if db == nil {
		return kvstore.ErrUnsupported
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := db.Flush(); err != nil {
		return err
	}
	return db.Compact(nil, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, true)
}

var _ kvstore.Compactor = (*PebbleWrapper)(nil)

// Pebble Iterator
type PebbleIterator struct {
	wrapper   *PebbleWrapper
	iter      *pebble.Iterator
	reverse   bool
	end       []byte
	closeOnce sync.Once
	closeErr  error
}

func (i *PebbleIterator) Valid() bool {
	if !i.iter.Valid() {
		return false
	}
	if i.end == nil {
		return true
	}
	k := i.iter.Key()
	if i.reverse {
		return bytes.Compare(k, i.end) >= 0
	}
	return bytes.Compare(k, i.end) < 0
}
func (i *PebbleIterator) Next() {
	if i.reverse {
		i.iter.Prev()
	} else {
		i.iter.Next()
	}
}
func (i *PebbleIterator) Key() []byte { return i.iter.Key() }
func (i *PebbleIterator) Value() []byte {
	return i.iter.Value()
}
func (i *PebbleIterator) KeyCopy(dst []byte) []byte {
	return append(dst, i.Key()...)
}
func (i *PebbleIterator) ValueCopy(dst []byte) []byte {
	return append(dst, i.Value()...)
}
func (i *PebbleIterator) Close() error {
	i.closeOnce.Do(func() {
		if i.iter != nil {
			i.closeErr = i.iter.Close()
		}
		if i.wrapper != nil {
			i.wrapper.leaveOp()
		}
	})
	return i.closeErr
}
func (i *PebbleIterator) Error() error { return i.iter.Error() }

func (p *PebbleWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	db, err := p.enterOp()
	if err != nil {
		return nil, err
	}
	opts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	it, err := db.NewIter(opts)
	if err != nil {
		p.leaveOp()
		return nil, err
	}
	it.First()
	return &PebbleIterator{wrapper: p, iter: it, end: end}, nil
}

func (p *PebbleWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	db, err := p.enterOp()
	if err != nil {
		return nil, err
	}
	opts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	it, err := db.NewIter(opts)
	if err != nil {
		p.leaveOp()
		return nil, err
	}
	it.Last()
	return &PebbleIterator{wrapper: p, iter: it, reverse: true, end: start}, nil
}

// Pebble Batch
type PebbleBatch struct {
	wrapper   *PebbleWrapper
	batch     *pebble.Batch
	writeOpts *pebble.WriteOptions
}

func (b *PebbleBatch) Set(key, value []byte) error { return b.batch.Set(key, value, nil) }
func (b *PebbleBatch) Delete(key []byte) error     { return b.batch.Delete(key, nil) }
func (b *PebbleBatch) DeleteRange(start, end []byte) error {
	return b.batch.DeleteRange(start, end, nil)
}
func (b *PebbleBatch) Commit() error {
	if _, err := b.wrapper.enterOp(); err != nil {
		return err
	}
	defer b.wrapper.leaveOp()
	return b.batch.Commit(b.writeOpts)
}
func (b *PebbleBatch) CommitSync() error {
	if _, err := b.wrapper.enterOp(); err != nil {
		return err
	}
	defer b.wrapper.leaveOp()
	return b.batch.Commit(pebble.Sync)
}
func (b *PebbleBatch) Close() error { return b.batch.Close() }

func (p *PebbleWrapper) NewBatch() (kvstore.Batch, error) {
	db, err := p.enterOp()
	if err != nil {
		return nil, err
	}
	defer p.leaveOp()
	return &PebbleBatch{wrapper: p, batch: db.NewBatch(), writeOpts: p.batchWriteOpts}, nil
}
