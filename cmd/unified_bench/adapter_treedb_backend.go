package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/treedb-bench/kvstore"
	"treedb.dev/engine/batch"
	treedbdb "treedb.dev/engine/db"
	"treedb.dev/engine/page"
)

type treeDBBackendAdapter struct {
	mu         sync.RWMutex
	db         *treedbdb.DB
	leafLog    treedbdb.LeafPageLogCloser
	name       string
	finalStats atomic.Pointer[map[string]string]
	closed     bool

	gate             adapterCloseGate
	closeWaitTimeout time.Duration
	closeHook        func(*treedbdb.DB, treedbdb.LeafPageLogCloser) error
	statsHook        func(*treedbdb.DB) map[string]string
	finalStatsHook   func(*treedbdb.DB) map[string]string
}

func NewTreeDBBackend(dir string) (kvstore.DB, error) {
	openFn, err := prepareTreeDBBackend(dir, false, "TreeDB (backend)")
	if err != nil {
		return nil, err
	}
	return openFn()
}

func NewTreeDBBackendCommandWAL(dir string) (kvstore.DB, error) {
	openFn, err := prepareTreeDBBackend(dir, true, "TreeDB (backend command_wal_v1)")
	if err != nil {
		return nil, err
	}
	return openFn()
}

func cloneStringMap(in map[string]string) map[string]string {
	if len(in) == 0 {
		return map[string]string{}
	}
	out := make(map[string]string, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func prepareTreeDBBackend(dir string, commandWAL bool, name string) (DBPreparedOpen, error) {
	opts, _, err := buildTreeDBOptionsWithConfig(dir, treeDBOptionsBuildConfig{forceWALOn: commandWAL})
	if err != nil {
		return nil, err
	}
	if !commandWAL {
		// This hidden adapter intentionally opens the low-level legacy/raw
		// backend rather than a public cached durability profile. Do not stamp a
		// command-WAL profile onto that internal benchmark path.
		opts.ResolvedProfile = ""
		opts.DeprecatedProfileAlias = ""
		opts.UnsafeBenchmarkProfile = false
	}
	opts.CommandWAL = commandWAL
	opts.CommandWALStatsScan = commandWAL && *treedbCommandWALStatsScan
	if opts.ValueLog.PointerThreshold <= 0 {
		opts.ValueLog.PointerThreshold = page.DefaultInlineThreshold
	}
	return func() (kvstore.DB, error) {
		runOpts := opts
		if cfg, ok, err := treedbdb.LoadFormatConfig(dir); err != nil {
			return nil, err
		} else if ok {
			cfg.ApplyIndexFormatToOptions(&runOpts)
		}
		effectiveOuterLeaves := runOpts.IndexOuterLeavesInValueLog
		d, err := treedbdb.Open(runOpts)
		if err != nil {
			return nil, err
		}
		adapter := &treeDBBackendAdapter{db: d, name: name}
		if effectiveOuterLeaves {
			leafLog, err := treedbdb.NewStandaloneLeafPageLog(dir, treedbdb.StandaloneLeafPageLogOptions{
				Compression: runOpts.ValueLog.Compression,
				AutoPolicy:  runOpts.ValueLog.AutoPolicy,
				BlockCodec:  runOpts.ValueLog.BlockCodec,
			})
			if err != nil {
				_ = d.Close()
				return nil, err
			}
			d.SetLeafPageLog(leafLog)
			adapter.leafLog = leafLog
		}
		return adapter, nil
	}, nil
}

func (d *treeDBBackendAdapter) Name() string { return d.name }

// TreeDBQueuePendingWithTimeout reports no cached write-queue backlog in O(1)
// because the raw backend adapter bypasses engine/caching without a flush queue.
func (d *treeDBBackendAdapter) TreeDBQueuePendingWithTimeout(timeout time.Duration) (bool, error) {
	if timeout <= 0 {
		return false, fmt.Errorf("treedb backend queue sample timed out after %s", timeout)
	}
	return false, nil
}

func (d *treeDBBackendAdapter) closeUnderlying() error {
	if d == nil {
		return nil
	}
	d.mu.RLock()
	db := d.db
	leafLog := d.leafLog
	closeHook := d.closeHook
	finalStatsHook := d.finalStatsHook
	d.mu.RUnlock()

	if db != nil {
		var raw map[string]string
		if finalStatsHook != nil {
			raw = finalStatsHook(db)
		} else {
			raw = db.Stats()
		}
		snap := cloneStringMap(raw)
		d.finalStats.Store(&snap)
	}

	var err error
	if closeHook != nil {
		err = closeHook(db, leafLog)
	} else {
		if db != nil {
			err = db.Close()
		}
		if leafLog != nil {
			err = errors.Join(err, leafLog.Close())
		}
	}

	d.mu.Lock()
	d.db = nil
	d.leafLog = nil
	d.closed = true
	d.mu.Unlock()
	return err
}

func (d *treeDBBackendAdapter) enterOp() (*treedbdb.DB, error) {
	if d == nil {
		return nil, treedbdb.ErrClosed
	}
	if err := d.gate.enter(treedbdb.ErrClosed); err != nil {
		return nil, err
	}
	d.mu.RLock()
	db := d.db
	closed := d.closed
	d.mu.RUnlock()
	if db == nil || closed {
		d.leaveOp()
		return nil, treedbdb.ErrClosed
	}
	return db, nil
}

func (d *treeDBBackendAdapter) leaveOp() {
	if d != nil {
		d.gate.leave()
	}
}

func (d *treeDBBackendAdapter) Close() error {
	if d == nil {
		return nil
	}
	return d.gate.closeSync(d.closeUnderlying)
}

func (d *treeDBBackendAdapter) CloseWithTimeout(timeout time.Duration) error {
	if d == nil {
		return nil
	}
	if d.closeWaitTimeout > 0 {
		timeout = d.closeWaitTimeout
	}
	return d.gate.closeWithTimeout("treedb backend", timeout, d.closeUnderlying)
}

func (d *treeDBBackendAdapter) WaitCloseOutcome() error {
	if d == nil {
		return nil
	}
	return d.gate.waitCloseOutcome()
}

func (d *treeDBBackendAdapter) withDB(fn func(*treedbdb.DB) error) error {
	db, err := d.enterOp()
	if err != nil {
		return err
	}
	defer d.leaveOp()
	return fn(db)
}

type treeDBBackendSnapshot struct {
	owner *treeDBBackendAdapter
	snap  kvstore.ReadSnapshot
	gate  adapterCloseGate
}

func (s *treeDBBackendSnapshot) closeUnderlying() error {
	var err error
	if s.snap != nil {
		snap := s.snap
		s.snap = nil
		err = snap.Close()
	}
	if s.owner != nil {
		owner := s.owner
		s.owner = nil
		owner.leaveOp()
	}
	return err
}

func (s *treeDBBackendSnapshot) Get(key []byte) ([]byte, error) {
	if s == nil {
		return nil, treedbdb.ErrClosed
	}
	if err := s.gate.enter(treedbdb.ErrClosed); err != nil {
		return nil, err
	}
	defer s.gate.leave()
	if s.snap == nil {
		return nil, treedbdb.ErrClosed
	}
	return s.snap.Get(key)
}

func (s *treeDBBackendSnapshot) GetAppend(key, dst []byte) ([]byte, error) {
	if s == nil {
		return dst, treedbdb.ErrClosed
	}
	if err := s.gate.enter(treedbdb.ErrClosed); err != nil {
		return dst, err
	}
	defer s.gate.leave()
	if s.snap == nil {
		return dst, treedbdb.ErrClosed
	}
	return s.snap.GetAppend(key, dst)
}

func (s *treeDBBackendSnapshot) Close() error {
	if s == nil {
		return nil
	}
	runNow, fastLocked, prevErr := s.gate.beginCloseSyncInline()
	if !runNow {
		return prevErr
	}
	err := s.closeUnderlying()
	s.gate.finishCloseSyncInline(err, fastLocked)
	return err
}

func (d *treeDBBackendAdapter) Get(key []byte) ([]byte, error) {
	var value []byte
	err := d.withDB(func(db *treedbdb.DB) error {
		var err error
		value, err = db.Get(key)
		return err
	})
	return value, err
}

func (d *treeDBBackendAdapter) AcquireReadSnapshot() (kvstore.ReadSnapshot, error) {
	db, err := d.enterOp()
	if err != nil {
		return nil, err
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		d.leaveOp()
		return nil, kvstore.ErrUnsupported
	}
	return &treeDBBackendSnapshot{owner: d, snap: snap}, nil
}

func (d *treeDBBackendAdapter) Set(key, value []byte) error {
	return d.withDB(func(db *treedbdb.DB) error {
		return db.Set(key, value)
	})
}

func (d *treeDBBackendAdapter) Delete(key []byte) error {
	return d.withDB(func(db *treedbdb.DB) error {
		return db.Delete(key)
	})
}

func (d *treeDBBackendAdapter) SetSync(key, value []byte) error {
	return d.withDB(func(db *treedbdb.DB) error {
		return db.SetSync(key, value)
	})
}

func (d *treeDBBackendAdapter) DeleteSync(key []byte) error {
	return d.withDB(func(db *treedbdb.DB) error {
		return db.DeleteSync(key)
	})
}

func (d *treeDBBackendAdapter) loadFinalStatsCloneBounded(deadline time.Time, timeoutErr error) (map[string]string, error) {
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return nil, timeoutErr
	}
	ptr := d.finalStats.Load()
	if ptr == nil || len(*ptr) == 0 {
		if !deadline.IsZero() && !time.Now().Before(deadline) {
			return nil, timeoutErr
		}
		return map[string]string{}, nil
	}
	src := *ptr
	out := make(map[string]string, len(src))
	i := 0
	for k, v := range src {
		if !deadline.IsZero() && (i&63 == 63) && !time.Now().Before(deadline) {
			return nil, timeoutErr
		}
		out[k] = v
		i++
	}
	if !deadline.IsZero() && !time.Now().Before(deadline) {
		return nil, timeoutErr
	}
	return out, nil
}

func (d *treeDBBackendAdapter) Stats() map[string]string {
	if d == nil {
		return map[string]string{}
	}
	db, err := d.enterOp()
	if err == nil {
		defer d.leaveOp()
		return db.Stats()
	}
	if ptr := d.finalStats.Load(); ptr != nil {
		return cloneStringMap(*ptr)
	}
	return map[string]string{}
}

func (d *treeDBBackendAdapter) StatsWithTimeout(timeout time.Duration) (map[string]string, error) {
	if d == nil {
		return map[string]string{}, nil
	}
	notStartedErr := fmt.Errorf("%w: treedb backend stats timed out after %s", errBoundedOpCanceledBeforeStart, timeout)
	completedLateErr := fmt.Errorf("%w: treedb backend stats timed out after %s", errBoundedOpCompletedAfterDeadline, timeout)
	if timeout <= 0 {
		return nil, notStartedErr
	}
	deadline := time.Now().Add(timeout)
	statsCh := make(chan map[string]string, 1)
	err := d.gate.runBounded("treedb backend", "stats", timeout, treedbdb.ErrClosed, func() error {
		d.mu.RLock()
		db := d.db
		closed := d.closed
		statsHook := d.statsHook
		d.mu.RUnlock()
		if db == nil || closed {
			return treedbdb.ErrClosed
		}
		if statsHook != nil {
			statsCh <- statsHook(db)
			return nil
		}
		statsCh <- db.Stats()
		return nil
	})
	if err != nil {
		if errors.Is(err, treedbdb.ErrClosed) {
			return d.loadFinalStatsCloneBounded(deadline, completedLateErr)
		}
		return nil, err
	}
	return <-statsCh, nil
}
func (d *treeDBBackendAdapter) Print() error {
	return d.withDB(func(db *treedbdb.DB) error {
		return db.Print()
	})
}
func (d *treeDBBackendAdapter) Has(key []byte) (bool, error) {
	var ok bool
	err := d.withDB(func(db *treedbdb.DB) error {
		var err error
		ok, err = db.Has(key)
		return err
	})
	return ok, err
}
func (d *treeDBBackendAdapter) Checkpoint() error {
	return d.withDB(func(db *treedbdb.DB) error {
		b := db.NewBatch()
		if b == nil {
			return nil
		}
		defer b.Close()
		return b.WriteSync()
	})
}
func (d *treeDBBackendAdapter) CheckpointWithTimeout(timeout time.Duration) error {
	if d == nil {
		return nil
	}
	return d.gate.runBounded("treedb backend", "checkpoint", timeout, treedbdb.ErrClosed, func() error {
		d.mu.RLock()
		db := d.db
		closed := d.closed
		d.mu.RUnlock()
		if db == nil || closed {
			return treedbdb.ErrClosed
		}
		b := db.NewBatch()
		if b == nil {
			return nil
		}
		defer b.Close()
		return b.WriteSync()
	})
}

type treeDBBackendIterator struct {
	owner  *treeDBBackendAdapter
	it     kvstore.Iterator
	closed atomic.Bool
}

func (i *treeDBBackendIterator) Valid() bool {
	return i != nil && !i.closed.Load() && i.it != nil && i.it.Valid()
}

func (i *treeDBBackendIterator) Next() {
	if i != nil && !i.closed.Load() && i.it != nil {
		i.it.Next()
	}
}

func (i *treeDBBackendIterator) Key() []byte {
	if !i.Valid() {
		return nil
	}
	return i.it.Key()
}

func (i *treeDBBackendIterator) Value() []byte {
	if !i.Valid() {
		return nil
	}
	return i.it.Value()
}

func (i *treeDBBackendIterator) KeyCopy(dst []byte) []byte {
	if !i.Valid() {
		return dst
	}
	return i.it.KeyCopy(dst)
}

func (i *treeDBBackendIterator) ValueCopy(dst []byte) []byte {
	if !i.Valid() {
		return dst
	}
	return i.it.ValueCopy(dst)
}

func (i *treeDBBackendIterator) Error() error {
	if i == nil || i.it == nil {
		return nil
	}
	return i.it.Error()
}

func (i *treeDBBackendIterator) Close() error {
	if i == nil {
		return nil
	}
	if !i.closed.CompareAndSwap(false, true) {
		return nil
	}
	var err error
	if i.it != nil {
		err = i.it.Close()
	}
	if i.owner != nil {
		i.owner.leaveOp()
	}
	return err
}

func (d *treeDBBackendAdapter) Iterator(start, end []byte) (kvstore.Iterator, error) {
	db, err := d.enterOp()
	if err != nil {
		return nil, err
	}
	iter, err := db.Iterator(start, end)
	if err != nil {
		d.leaveOp()
		return nil, err
	}
	return &treeDBBackendIterator{owner: d, it: iter}, nil
}
func (d *treeDBBackendAdapter) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	db, err := d.enterOp()
	if err != nil {
		return nil, err
	}
	iter, err := db.ReverseIterator(start, end)
	if err != nil {
		d.leaveOp()
		return nil, err
	}
	return &treeDBBackendIterator{owner: d, it: iter}, nil
}

func (d *treeDBBackendAdapter) NewBatch() (kvstore.Batch, error) {
	db, err := d.enterOp()
	if err != nil {
		return nil, err
	}
	b := db.NewBatch()
	if b == nil {
		d.leaveOp()
		return nil, kvstore.ErrUnsupported
	}
	return &treeDBBackendBatch{owner: d, b: b}, nil
}

func (d *treeDBBackendAdapter) NewBatchWithSize(size int) (kvstore.Batch, error) {
	db, err := d.enterOp()
	if err != nil {
		return nil, err
	}
	b := db.NewBatchWithSize(size)
	if b == nil {
		d.leaveOp()
		return nil, kvstore.ErrUnsupported
	}
	return &treeDBBackendBatch{owner: d, b: b}, nil
}

type treeDBBackendBatch struct {
	mu     sync.Mutex
	owner  *treeDBBackendAdapter
	b      batch.Interface
	closed bool
}

func (b *treeDBBackendBatch) withBatch(fn func(batch.Interface) error) error {
	if b == nil {
		return treedbdb.ErrClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.b == nil || (b.owner != nil && b.owner.gate.isClosing()) {
		return treedbdb.ErrClosed
	}
	return fn(b.b)
}

func (b *treeDBBackendBatch) Set(key, value []byte) error {
	return b.withBatch(func(inner batch.Interface) error {
		return inner.Set(key, value)
	})
}

func (b *treeDBBackendBatch) SetView(key, value []byte) error {
	return b.withBatch(func(inner batch.Interface) error {
		if sv, ok := inner.(interface{ SetView(key, value []byte) error }); ok {
			return sv.SetView(key, value)
		}
		return inner.Set(key, value)
	})
}

func (b *treeDBBackendBatch) Delete(key []byte) error {
	return b.withBatch(func(inner batch.Interface) error {
		return inner.Delete(key)
	})
}

func (b *treeDBBackendBatch) Commit() error {
	return b.withBatch(func(inner batch.Interface) error {
		return inner.Write()
	})
}

func (b *treeDBBackendBatch) CommitSync() error {
	return b.withBatch(func(inner batch.Interface) error {
		return inner.WriteSync()
	})
}

func (b *treeDBBackendBatch) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	inner := b.b
	b.b = nil
	owner := b.owner
	var err error
	if inner != nil {
		err = inner.Close()
	}
	b.mu.Unlock()
	if owner != nil {
		owner.leaveOp()
	}
	return err
}

func (b *treeDBBackendBatch) Reset() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.b == nil || (b.owner != nil && b.owner.gate.isClosing()) {
		return
	}
	if r, ok := b.b.(interface{ Reset() }); ok {
		r.Reset()
	}
}
