package main

import (
	"errors"
	"fmt"
	"sync"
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
	finalStats map[string]string
	closed     bool

	closeMu          sync.Mutex
	closing          bool
	closeDoneCh      chan struct{}
	finalCloseErr    error
	timedOutCloseErr error
	closeWaitTimeout time.Duration
	closeHook        func(*treedbdb.DB, treedbdb.LeafPageLogCloser) error
}

func NewTreeDBBackend(dir string) (kvstore.DB, error) {
	return newTreeDBBackend(dir, false, "TreeDB (backend)")
}

func NewTreeDBBackendCommandWAL(dir string) (kvstore.DB, error) {
	return newTreeDBBackend(dir, true, "TreeDB (backend command_wal_v1)")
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

func newTreeDBBackend(dir string, commandWAL bool, name string) (kvstore.DB, error) {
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
	if cfg, ok, err := treedbdb.LoadFormatConfig(dir); err != nil {
		return nil, err
	} else if ok {
		cfg.ApplyIndexFormatToOptions(&opts)
	}
	effectiveOuterLeaves := opts.IndexOuterLeavesInValueLog
	d, err := treedbdb.Open(opts)
	if err != nil {
		return nil, err
	}
	adapter := &treeDBBackendAdapter{db: d, name: name}
	if effectiveOuterLeaves {
		leafLog, err := treedbdb.NewStandaloneLeafPageLog(dir, treedbdb.StandaloneLeafPageLogOptions{
			Compression: opts.ValueLog.Compression,
			AutoPolicy:  opts.ValueLog.AutoPolicy,
			BlockCodec:  opts.ValueLog.BlockCodec,
		})
		if err != nil {
			_ = d.Close()
			return nil, err
		}
		d.SetLeafPageLog(leafLog)
		adapter.leafLog = leafLog
	}
	return adapter, nil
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

func (d *treeDBBackendAdapter) startCloseOnce() chan struct{} {
	d.closeMu.Lock()
	if d.closing {
		doneCh := d.closeDoneCh
		d.closeMu.Unlock()
		return doneCh
	}
	d.closing = true
	doneCh := make(chan struct{})
	d.closeDoneCh = doneCh
	d.closeMu.Unlock()

	go func() {
		d.mu.Lock()
		db := d.db
		leafLog := d.leafLog
		closeHook := d.closeHook
		if db != nil {
			d.finalStats = cloneStringMap(db.Stats())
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

		d.db = nil
		d.leafLog = nil
		d.closed = true
		d.mu.Unlock()

		d.closeMu.Lock()
		d.finalCloseErr = err
		close(doneCh)
		d.closeMu.Unlock()
	}()

	return doneCh
}

func (d *treeDBBackendAdapter) Close() error {
	if d == nil {
		return nil
	}
	doneCh := d.startCloseOnce()
	<-doneCh
	d.closeMu.Lock()
	err := d.finalCloseErr
	d.closeMu.Unlock()
	return err
}

func (d *treeDBBackendAdapter) CloseWithTimeout(timeout time.Duration) error {
	if d == nil {
		return nil
	}
	d.closeMu.Lock()
	if d.timedOutCloseErr != nil {
		err := d.timedOutCloseErr
		d.closeMu.Unlock()
		return err
	}
	waitBudget := timeout
	if d.closeWaitTimeout > 0 {
		waitBudget = d.closeWaitTimeout
	}
	if waitBudget <= 0 {
		waitBudget = 5 * time.Second
	}
	d.closeMu.Unlock()

	doneCh := d.startCloseOnce()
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
		d.closeMu.Lock()
		if d.timedOutCloseErr != nil {
			err := d.timedOutCloseErr
			d.closeMu.Unlock()
			return err
		}
		err := d.finalCloseErr
		d.closeMu.Unlock()
		return err
	case <-timer.C:
		timeoutErr := fmt.Errorf("treedb backend close timed out after %s", waitBudget)
		d.closeMu.Lock()
		if d.timedOutCloseErr == nil {
			d.timedOutCloseErr = timeoutErr
		} else {
			timeoutErr = d.timedOutCloseErr
		}
		d.closeMu.Unlock()
		return timeoutErr
	}
}

func (d *treeDBBackendAdapter) withDB(fn func(*treedbdb.DB) error) error {
	if d == nil {
		return treedbdb.ErrClosed
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.db == nil || d.closed {
		return treedbdb.ErrClosed
	}
	return fn(d.db)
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
	var snap kvstore.ReadSnapshot
	err := d.withDB(func(db *treedbdb.DB) error {
		snap = db.AcquireSnapshot()
		if snap == nil {
			return kvstore.ErrUnsupported
		}
		return nil
	})
	return snap, err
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

func (d *treeDBBackendAdapter) Stats() map[string]string {
	if d == nil {
		return map[string]string{}
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.closed {
		stats := cloneStringMap(d.finalStats)
		return stats
	}
	if d.db == nil {
		return map[string]string{}
	}
	return d.db.Stats()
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
	if timeout <= 0 {
		return fmt.Errorf("treedb backend checkpoint timed out after %s", timeout)
	}
	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	resCh := make(chan error, 1)
	go func() {
		resCh <- d.Checkpoint()
	}()
	select {
	case err := <-resCh:
		return err
	case <-timer.C:
		return fmt.Errorf("treedb backend checkpoint timed out after %s", timeout)
	}
}
func (d *treeDBBackendAdapter) Iterator(start, end []byte) (kvstore.Iterator, error) {
	var iter kvstore.Iterator
	err := d.withDB(func(db *treedbdb.DB) error {
		var err error
		iter, err = db.Iterator(start, end)
		return err
	})
	return iter, err
}
func (d *treeDBBackendAdapter) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	var iter kvstore.Iterator
	err := d.withDB(func(db *treedbdb.DB) error {
		var err error
		iter, err = db.ReverseIterator(start, end)
		return err
	})
	return iter, err
}

func (d *treeDBBackendAdapter) NewBatch() (kvstore.Batch, error) {
	var b batch.Interface
	err := d.withDB(func(db *treedbdb.DB) error {
		b = db.NewBatch()
		if b == nil {
			return kvstore.ErrUnsupported
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &treeDBBackendBatch{b: b}, nil
}

func (d *treeDBBackendAdapter) NewBatchWithSize(size int) (kvstore.Batch, error) {
	var b batch.Interface
	err := d.withDB(func(db *treedbdb.DB) error {
		b = db.NewBatchWithSize(size)
		if b == nil {
			return kvstore.ErrUnsupported
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return &treeDBBackendBatch{b: b}, nil
}

type treeDBBackendBatch struct {
	b batch.Interface
}

func (b *treeDBBackendBatch) Set(key, value []byte) error {
	return b.b.Set(key, value)
}

func (b *treeDBBackendBatch) SetView(key, value []byte) error {
	if sv, ok := b.b.(interface{ SetView(key, value []byte) error }); ok {
		return sv.SetView(key, value)
	}
	return b.b.Set(key, value)
}

func (b *treeDBBackendBatch) Delete(key []byte) error {
	return b.b.Delete(key)
}

func (b *treeDBBackendBatch) Commit() error {
	return b.b.Write()
}

func (b *treeDBBackendBatch) CommitSync() error {
	return b.b.WriteSync()
}

func (b *treeDBBackendBatch) Close() error {
	return b.b.Close()
}

func (b *treeDBBackendBatch) Reset() {
	if r, ok := b.b.(interface{ Reset() }); ok {
		r.Reset()
	}
}
