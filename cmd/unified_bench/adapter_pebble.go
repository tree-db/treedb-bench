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

	closeMu        sync.Mutex
	closed         bool
	closeErr       error
	asyncFlushWG   sync.WaitGroup
	asyncFlushHook func() (<-chan struct{}, error)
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

func (p *PebbleWrapper) Name() string { return "Pebble" }

func (p *PebbleWrapper) Close() error {
	if p == nil {
		return nil
	}
	p.closeMu.Lock()
	if p.closed {
		err := p.closeErr
		p.closeMu.Unlock()
		return err
	}
	p.closed = true
	db := p.db
	p.closeMu.Unlock()

	// Wait for any in-flight AsyncFlush startup goroutine before closing Pebble so
	// a delayed startup after a settle/checkpoint timeout never calls AsyncFlush
	// on an already-closed *pebble.DB.
	p.asyncFlushWG.Wait()
	if db == nil {
		return nil
	}
	err := db.Close()
	p.closeMu.Lock()
	p.closeErr = err
	if err == nil {
		p.db = nil
	}
	p.closeMu.Unlock()
	return err
}

func (p *PebbleWrapper) startTrackedAsyncFlush() (<-chan struct{}, error) {
	p.closeMu.Lock()
	if p.closed || (p.db == nil && p.asyncFlushHook == nil) {
		p.closeMu.Unlock()
		return nil, errors.New("pebble: database is closed")
	}
	p.asyncFlushWG.Add(1)
	db := p.db
	hook := p.asyncFlushHook
	p.closeMu.Unlock()
	defer p.asyncFlushWG.Done()
	if hook != nil {
		return hook()
	}
	return db.AsyncFlush()
}

func (p *PebbleWrapper) Get(key []byte) ([]byte, error) {
	val, closer, err := p.db.Get(key)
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
	return p.db.Set(key, value, p.pointWriteOpts)
}

func (p *PebbleWrapper) Delete(key []byte) error {
	return p.db.Delete(key, p.pointWriteOpts)
}

func (p *PebbleWrapper) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeNative
}

const defaultPebbleCheckpointTimeout = 120 * time.Second

func (p *PebbleWrapper) Checkpoint() error {
	return p.CheckpointWithTimeout(defaultPebbleCheckpointTimeout)
}

func (p *PebbleWrapper) CheckpointWithTimeout(timeout time.Duration) error {
	if p == nil || (p.db == nil && p.asyncFlushHook == nil) {
		return nil
	}
	if timeout <= 0 {
		timeout = defaultPebbleCheckpointTimeout
	}
	deadline := time.Now().Add(timeout)
	if err := flushPebbleUntilDeadline(deadline, timeout, "checkpoint", p.startTrackedAsyncFlush); err != nil {
		return err
	}
	if *pebbleCheckpointWaitCompactions && p.db != nil {
		return waitForPebbleIdleUntilDeadline(
			deadline,
			timeout,
			pebbleIdleBusyFallbackPoll,
			pebbleIdleConfirmRecheckDelay,
			p.idleNotifyCh,
			func() (int64, int64) {
				m := p.db.Metrics()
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
	if p == nil || (p.db == nil && p.asyncFlushHook == nil) {
		return nil
	}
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
			if p.db == nil {
				return 0, 0
			}
			m := p.db.Metrics()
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
	if p == nil || p.db == nil {
		return nil
	}
	return waitForPebbleIdleWithNotify(
		timeout,
		pebbleIdleBusyFallbackPoll,
		pebbleIdleConfirmRecheckDelay,
		p.idleNotifyCh,
		func() (int64, int64) {
			m := p.db.Metrics()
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
	if p == nil || p.db == nil {
		return kvstore.ErrUnsupported
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	if err := p.db.Flush(); err != nil {
		return err
	}
	return p.db.Compact(nil, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, true)
}

var _ kvstore.Compactor = (*PebbleWrapper)(nil)

// Pebble Iterator
type PebbleIterator struct {
	iter    *pebble.Iterator
	reverse bool
	end     []byte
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
func (i *PebbleIterator) Close() error { return i.iter.Close() }
func (i *PebbleIterator) Error() error { return i.iter.Error() }

func (p *PebbleWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	opts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	it, err := p.db.NewIter(opts)
	if err != nil {
		return nil, err
	}
	it.First()
	return &PebbleIterator{iter: it, end: end}, nil
}

func (p *PebbleWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	opts := &pebble.IterOptions{
		LowerBound: start,
		UpperBound: end,
	}
	it, err := p.db.NewIter(opts)
	if err != nil {
		return nil, err
	}
	it.Last()
	return &PebbleIterator{iter: it, reverse: true, end: start}, nil
}

// Pebble Batch
type PebbleBatch struct {
	batch     *pebble.Batch
	writeOpts *pebble.WriteOptions
}

func (b *PebbleBatch) Set(key, value []byte) error { return b.batch.Set(key, value, nil) }
func (b *PebbleBatch) Delete(key []byte) error     { return b.batch.Delete(key, nil) }
func (b *PebbleBatch) DeleteRange(start, end []byte) error {
	return b.batch.DeleteRange(start, end, nil)
}
func (b *PebbleBatch) Commit() error     { return b.batch.Commit(b.writeOpts) }
func (b *PebbleBatch) CommitSync() error { return b.batch.Commit(pebble.Sync) }
func (b *PebbleBatch) Close() error      { return b.batch.Close() }

func (p *PebbleWrapper) NewBatch() (kvstore.Batch, error) {
	return &PebbleBatch{batch: p.db.NewBatch(), writeOpts: p.batchWriteOpts}, nil
}
