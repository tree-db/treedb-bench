package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"runtime"
	"sync"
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
	RegisterDB("pebble", NewPebble)
}

type PebbleWrapper struct {
	db             *pebble.DB
	pointWriteOpts *pebble.WriteOptions
	batchWriteOpts *pebble.WriteOptions
	idleNotifyCh   chan struct{}

	closeMu                sync.Mutex
	closing                bool
	underlyingCloseStarted bool
	closeDoneCh            chan struct{}
	finalCloseErr          error
	timedOutCloseErr       error
	inFlightOps            int
	opsDrainedCh           chan struct{}
	closeWaitTimeout       time.Duration
	asyncFlushHook         func() (<-chan struct{}, error)
	closeDBHook            func(*pebble.DB) error
}

func NewPebble(dir string) (kvstore.DB, error) {
	idleNotifyCh := make(chan struct{}, 1)
	notifyIdle := func() {
		select {
		case idleNotifyCh <- struct{}{}:
		default:
		}
	}
	opts := &pebble.Options{
		Cache: pebble.NewCache(int64(*pebbleCacheMB) * 1024 * 1024),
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
	if !*pebbleNoSync {
		wrapper.pointWriteOpts = pebble.Sync
	}
	if pebbleSyncBatches {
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

func (p *PebbleWrapper) acquireOp() (*pebble.DB, func(), error) {
	if p == nil {
		return nil, nil, errors.New("pebble: database is closed")
	}
	p.closeMu.Lock()
	if p.closing || (p.db == nil && p.asyncFlushHook == nil && p.closeDBHook == nil) {
		p.closeMu.Unlock()
		return nil, nil, errors.New("pebble: database is closed")
	}
	if p.inFlightOps == 0 {
		p.opsDrainedCh = make(chan struct{})
	}
	p.inFlightOps++
	db := p.db
	p.closeMu.Unlock()

	var releaseOnce sync.Once
	release := func() {
		releaseOnce.Do(func() {
			var lateCloseFn func()
			p.closeMu.Lock()
			p.inFlightOps--
			if p.inFlightOps == 0 {
				if p.opsDrainedCh != nil {
					close(p.opsDrainedCh)
					p.opsDrainedCh = nil
				}
				if p.closing && !p.underlyingCloseStarted {
					p.underlyingCloseStarted = true
					lateCloseFn = p.buildUnderlyingCloseRunnerLocked()
				}
			}
			p.closeMu.Unlock()
			if lateCloseFn != nil {
				go lateCloseFn()
			}
		})
	}
	return db, release, nil
}

func (p *PebbleWrapper) startCloseOnce() chan struct{} {
	var runClose func()
	p.closeMu.Lock()
	if p.closing {
		doneCh := p.closeDoneCh
		p.closeMu.Unlock()
		return doneCh
	}
	p.closing = true
	doneCh := make(chan struct{})
	p.closeDoneCh = doneCh
	if p.inFlightOps == 0 && !p.underlyingCloseStarted {
		p.underlyingCloseStarted = true
		runClose = p.buildUnderlyingCloseRunnerLocked()
	}
	p.closeMu.Unlock()

	if runClose != nil {
		go runClose()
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
	db, release, err := p.acquireOp()
	if err != nil {
		return nil, err
	}
	defer release()
	if p.asyncFlushHook != nil {
		return p.asyncFlushHook()
	}
	return db.AsyncFlush()
}

func (p *PebbleWrapper) Get(key []byte) ([]byte, error) {
	db, release, err := p.acquireOp()
	if err != nil {
		return nil, err
	}
	defer release()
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
	db, release, err := p.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	return db.Set(key, value, p.pointWriteOpts)
}

func (p *PebbleWrapper) Delete(key []byte) error {
	db, release, err := p.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	return db.Delete(key, p.pointWriteOpts)
}

func (p *PebbleWrapper) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeNative
}

const defaultPebbleCheckpointTimeout = 120 * time.Second

func (p *PebbleWrapper) Checkpoint() error {
	return p.CheckpointWithTimeout(defaultPebbleCheckpointTimeout)
}

func (p *PebbleWrapper) CheckpointWithTimeout(timeout time.Duration) error {
	if p == nil {
		return nil
	}
	db, release, err := p.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	if timeout <= 0 || timeout > defaultPebbleCheckpointTimeout {
		timeout = defaultPebbleCheckpointTimeout
	}
	deadline := time.Now().Add(timeout)
	if err := flushPebbleUntilDeadline(deadline, timeout, "checkpoint", p.startTrackedAsyncFlush); err != nil {
		return err
	}
	if *pebbleCheckpointWaitCompactions && db != nil {
		return waitForPebbleIdleUntilDeadline(
			deadline,
			timeout,
			pebbleIdleBusyFallbackPoll,
			pebbleIdleConfirmRecheckDelay,
			p.idleNotifyCh,
			func() (int64, int64) {
				m := db.Metrics()
				return m.Flush.NumInProgress, m.Compact.NumInProgress
			},
			nil,
			nil,
		)
	}
	return nil
}

// SettleBackgroundWork flushes Pebble memtables and waits for all in-progress
// flushes and compactions to drain within a single shared timeout budget,
// regardless of -pebble-checkpoint-wait-compactions.
func (p *PebbleWrapper) SettleBackgroundWork(timeout time.Duration) error {
	if p == nil {
		return nil
	}
	db, release, err := p.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	if timeout <= 0 {
		timeout = defaultPebbleCheckpointTimeout
	}
	return settlePebbleBackgroundWorkWithHooks(
		timeout,
		pebbleIdleBusyFallbackPoll,
		pebbleIdleConfirmRecheckDelay,
		p.idleNotifyCh,
		p.startTrackedAsyncFlush,
		func() (int64, int64) {
			if db == nil {
				return 0, 0
			}
			m := db.Metrics()
			return m.Flush.NumInProgress, m.Compact.NumInProgress
		},
		nil,
		nil,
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
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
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

	startCh := make(chan pebbleAsyncFlushStartResult, 1)
	go func() {
		done, err := startAsyncFlush()
		startCh <- pebbleAsyncFlushStartResult{done: done, err: err}
	}()

	var flushDone <-chan struct{}
	select {
	case res := <-startCh:
		if res.err != nil {
			return res.err
		}
		flushDone = res.done
	case <-timer.C:
		return fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
	}

	if flushDone != nil {
		select {
		case <-flushDone:
		case <-timer.C:
			return fmt.Errorf("pebble %s flush timed out after %s", phase, timeout)
		}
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
	db, release, err := p.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	if db == nil {
		return nil
	}
	return waitForPebbleIdleWithNotify(
		timeout,
		pebbleIdleBusyFallbackPoll,
		pebbleIdleConfirmRecheckDelay,
		p.idleNotifyCh,
		func() (int64, int64) {
			m := db.Metrics()
			return m.Flush.NumInProgress, m.Compact.NumInProgress
		},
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
	if sleepFn == nil {
		sleepFn = time.Sleep
	}
	idleStreak := 0
	var lastFlushes, lastCompactions int64
	for {
		lastFlushes, lastCompactions = sample()
		if lastFlushes == 0 && lastCompactions == 0 {
			idleStreak++
			if idleStreak >= 2 {
				return nil
			}
		} else {
			idleStreak = 0
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("pebble checkpoint wait timed out after %s with flushes_in_progress=%d compactions_in_progress=%d (idle_streak=%d)",
				timeout, lastFlushes, lastCompactions, idleStreak)
		}
		waitFor := busyPollInterval
		if idleStreak > 0 {
			// Yield once so any follow-up compaction goroutine woken by FlushEnd or
			// CompactionEnd can run before the short confirmation recheck.
			runtime.Gosched()
			waitFor = idleConfirmDelay
		}
		remaining := time.Until(deadline)
		if remaining < waitFor {
			waitFor = remaining
		}
		if waitFor <= 0 {
			continue
		}
		if notify == nil || idleStreak > 0 {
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
	db, release, err := p.acquireOp()
	if err != nil {
		return kvstore.ErrUnsupported
	}
	defer release()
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
	iter      *pebble.Iterator
	reverse   bool
	end       []byte
	releaseOp func()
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
		i.closeErr = i.iter.Close()
		if i.releaseOp != nil {
			i.releaseOp()
		}
	})
	return i.closeErr
}
func (i *PebbleIterator) Error() error { return i.iter.Error() }

func (p *PebbleWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	db, release, err := p.acquireOp()
	if err != nil {
		return nil, err
	}
	opts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	it, err := db.NewIter(opts)
	if err != nil {
		release()
		return nil, err
	}
	it.First()
	return &PebbleIterator{iter: it, end: end, releaseOp: release}, nil
}

func (p *PebbleWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	db, release, err := p.acquireOp()
	if err != nil {
		return nil, err
	}
	opts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	it, err := db.NewIter(opts)
	if err != nil {
		release()
		return nil, err
	}
	it.Last()
	return &PebbleIterator{iter: it, reverse: true, end: start, releaseOp: release}, nil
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
	_, release, err := b.wrapper.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	return b.batch.Commit(b.writeOpts)
}
func (b *PebbleBatch) CommitSync() error {
	_, release, err := b.wrapper.acquireOp()
	if err != nil {
		return err
	}
	defer release()
	return b.batch.Commit(pebble.Sync)
}
func (b *PebbleBatch) Close() error { return b.batch.Close() }

func (p *PebbleWrapper) NewBatch() (kvstore.Batch, error) {
	db, release, err := p.acquireOp()
	if err != nil {
		return nil, err
	}
	defer release()
	return &PebbleBatch{wrapper: p, batch: db.NewBatch(), writeOpts: p.batchWriteOpts}, nil
}
