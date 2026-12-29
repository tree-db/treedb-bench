//go:build lmdb
// +build lmdb

package main

import (
	"bytes"
	"errors"
	"os"
	"runtime"
	"sync"
	"sync/atomic"
	"time"

	"github.com/bmatsuo/lmdb-go/lmdb"
	"github.com/tree-db/treedb-bench/kvstore"
)

var (
	errLMDBClosed              = errors.New("lmdb: database is closed")
	errLMDBBatchThreadMismatch = errors.New("lmdb: write batch used from non-creating OS thread")
	lmdbCurrentOSThreadIDFn    = lmdbCurrentOSThreadID
)

func init() {
	RegisterPreparedDB("lmdb", prepareLMDBOpen)
}

type LMDBWrapper struct {
	env        *lmdb.Env
	dbi        lmdb.DBI
	dir        string
	noSync     bool
	noMetaSync bool
	gate       adapterCloseGate
}

func prepareLMDBOpen(dir string) (DBPreparedOpen, error) {
	mapSize := *lmdbMapSize
	noSync := *lmdbNoSync
	noMetaSync := *lmdbNoMetaSync
	writeMap := *lmdbWriteMap
	return func() (kvstore.DB, error) {
		return openLMDBWithOptions(dir, mapSize, noSync, noMetaSync, writeMap)
	}, nil
}

func NewLMDB(dir string) (kvstore.DB, error) {
	return openLMDBWithOptions(dir, *lmdbMapSize, *lmdbNoSync, *lmdbNoMetaSync, *lmdbWriteMap)
}

func openLMDBWithOptions(dir string, mapSize int64, noSync, noMetaSync, writeMap bool) (kvstore.DB, error) {
	env, err := lmdb.NewEnv()
	if err != nil {
		return nil, err
	}
	if err := env.SetMapSize(mapSize); err != nil {
		return nil, err
	}
	if err := env.SetMaxDBs(10); err != nil {
		return nil, err
	}
	var flags uint = lmdb.NoTLS
	if noSync {
		flags |= lmdb.NoSync
	}
	if noMetaSync {
		flags |= lmdb.NoMetaSync
	}
	if writeMap {
		flags |= lmdb.WriteMap
	}

	// LMDB needs the directory to exist
	if err := os.MkdirAll(dir, 0755); err != nil {
		return nil, err
	}

	if err := env.Open(dir, flags, 0644); err != nil {
		return nil, err
	}

	var dbi lmdb.DBI
	err = env.Update(func(txn *lmdb.Txn) (err error) {
		dbi, err = txn.OpenDBI("bench", lmdb.Create)
		return err
	})
	if err != nil {
		env.Close()
		return nil, err
	}

	return &LMDBWrapper{
		env:        env,
		dbi:        dbi,
		dir:        dir,
		noSync:     noSync,
		noMetaSync: noMetaSync,
	}, nil
}

func (l *LMDBWrapper) closeUnderlying() error {
	if l == nil || l.env == nil {
		return nil
	}
	l.env.CloseDBI(l.dbi)
	return l.env.Close()
}

func (l *LMDBWrapper) enterOp() (*lmdb.Env, error) {
	if l == nil || l.env == nil {
		return nil, errLMDBClosed
	}
	if err := l.gate.enter(errLMDBClosed); err != nil {
		return nil, err
	}
	return l.env, nil
}

func (l *LMDBWrapper) leaveOp() {
	if l != nil {
		l.gate.leave()
	}
}

func (l *LMDBWrapper) Name() string { return "LMDB" }

func (l *LMDBWrapper) Close() error {
	if l == nil {
		return nil
	}
	return l.gate.closeSync(l.closeUnderlying)
}

func (l *LMDBWrapper) CloseWithTimeout(timeout time.Duration) error {
	if l == nil {
		return nil
	}
	return l.gate.closeWithTimeout("lmdb", timeout, l.closeUnderlying)
}

func (l *LMDBWrapper) WaitCloseOutcome() error {
	if l == nil {
		return nil
	}
	return l.gate.waitCloseOutcome()
}

func (l *LMDBWrapper) Get(key []byte) ([]byte, error) {
	env, err := l.enterOp()
	if err != nil {
		return nil, err
	}
	defer l.leaveOp()
	var val []byte
	err = env.View(func(txn *lmdb.Txn) error {
		v, err := txn.Get(l.dbi, key)
		if lmdb.IsNotFound(err) {
			return nil
		}
		if err != nil {
			return err
		}
		// Must copy because v is invalid after txn closes
		val = append([]byte(nil), v...)
		if val == nil {
			val = []byte{}
		}
		return nil
	})
	return val, err
}

func (l *LMDBWrapper) Set(key, value []byte) error {
	env, err := l.enterOp()
	if err != nil {
		return err
	}
	defer l.leaveOp()
	return env.Update(func(txn *lmdb.Txn) error {
		return txn.Put(l.dbi, key, value, 0)
	})
}

func (l *LMDBWrapper) Delete(key []byte) error {
	env, err := l.enterOp()
	if err != nil {
		return err
	}
	defer l.leaveOp()
	return env.Update(func(txn *lmdb.Txn) error {
		err := txn.Del(l.dbi, key, nil)
		if lmdb.IsNotFound(err) {
			return nil
		}
		return err
	})
}

// Checkpoint is an explicit force-sync boundary, including NoSync experiments.
func (l *LMDBWrapper) Checkpoint() error {
	env, err := l.enterOp()
	if err != nil {
		return err
	}
	defer l.leaveOp()
	return env.Sync(true)
}

func (l *LMDBWrapper) CheckpointWithTimeout(timeout time.Duration) error {
	if l == nil || l.env == nil {
		return errLMDBClosed
	}
	return l.gate.runBounded("lmdb", "checkpoint", timeout, errLMDBClosed, func() error {
		return l.env.Sync(true)
	})
}

func (l *LMDBWrapper) PreSyncInPlaceWithTimeout(timeout time.Duration) error {
	return l.CheckpointWithTimeout(timeout)
}

func (l *LMDBWrapper) CheckpointSettlesBackgroundWork() bool {
	return true
}

func (l *LMDBWrapper) ReopenSettlesBackgroundWork() bool {
	return true
}

func (l *LMDBWrapper) ReopenSettlesDurability() bool {
	return l != nil && !l.noSync && !l.noMetaSync
}

func (l *LMDBWrapper) RequiresPinnedBatchOSThread() bool {
	return true
}

type lmdbReadSnapshot struct {
	wrapper   *LMDBWrapper
	txn       *lmdb.Txn
	dbi       lmdb.DBI
	closeOnce sync.Once
}

func (l *LMDBWrapper) AcquireReadSnapshot() (kvstore.ReadSnapshot, error) {
	env, err := l.enterOp()
	if err != nil {
		return nil, err
	}
	txn, err := env.BeginTxn(nil, lmdb.Readonly)
	if err != nil {
		l.leaveOp()
		return nil, err
	}
	txn.RawRead = true
	return &lmdbReadSnapshot{wrapper: l, txn: txn, dbi: l.dbi}, nil
}
func (s *lmdbReadSnapshot) Get(key []byte) ([]byte, error) { return s.GetAppend(key, nil) }
func (s *lmdbReadSnapshot) GetAppend(key, dst []byte) ([]byte, error) {
	v, err := s.txn.Get(s.dbi, key)
	if lmdb.IsNotFound(err) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return append(dst, v...), nil
}
func (s *lmdbReadSnapshot) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if s.txn != nil {
			s.txn.Abort()
		}
		if s.wrapper != nil {
			s.wrapper.leaveOp()
		}
	})
	return nil
}

// LMDB Iterator
type LMDBIterator struct {
	wrapper   *LMDBWrapper
	txn       *lmdb.Txn
	cursor    *lmdb.Cursor
	end       []byte
	key       []byte
	val       []byte
	valid     bool
	reverse   bool
	err       error
	closeOnce sync.Once
}

func (it *LMDBIterator) Valid() bool   { return it.valid }
func (it *LMDBIterator) Key() []byte   { return it.key }
func (it *LMDBIterator) Value() []byte { return it.val }
func (it *LMDBIterator) KeyCopy(dst []byte) []byte {
	return append(dst, it.key...)
}
func (it *LMDBIterator) ValueCopy(dst []byte) []byte {
	return append(dst, it.val...)
}
func (it *LMDBIterator) Error() error { return it.err }

func (it *LMDBIterator) Close() error {
	if it == nil {
		return nil
	}
	it.closeOnce.Do(func() {
		if it.cursor != nil {
			it.cursor.Close()
		}
		// In LMDB read-only txns must be aborted (or committed, same effect) to release lock.
		if it.txn != nil {
			it.txn.Abort()
		}
		if it.wrapper != nil {
			it.wrapper.leaveOp()
		}
	})
	return nil
}

func (it *LMDBIterator) Next() {
	if !it.valid {
		return
	}
	var op uint
	if it.reverse {
		op = lmdb.Prev
	} else {
		op = lmdb.Next
	}
	k, v, err := it.cursor.Get(nil, nil, op)
	if lmdb.IsNotFound(err) {
		it.valid = false
		return
	}
	if err != nil {
		it.err = err
		it.valid = false
		return
	}
	// Check bounds
	if it.end != nil {
		cmp := bytes.Compare(k, it.end)
		if !it.reverse && cmp >= 0 {
			it.valid = false
			return
		}
		if it.reverse && cmp < 0 {
			it.valid = false
			return
		}
	}
	it.key = k
	it.val = v
}

func (l *LMDBWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	env, err := l.enterOp()
	if err != nil {
		return nil, err
	}
	txn, err := env.BeginTxn(nil, lmdb.Readonly)
	if err != nil {
		l.leaveOp()
		return nil, err
	}
	cursor, err := txn.OpenCursor(l.dbi)
	if err != nil {
		txn.Abort()
		l.leaveOp()
		return nil, err
	}

	it := &LMDBIterator{
		wrapper: l,
		txn:     txn,
		cursor:  cursor,
		end:     end,
		valid:   true,
	}

	var k, v []byte
	if start != nil {
		k, v, err = cursor.Get(start, nil, lmdb.SetRange)
	} else {
		k, v, err = cursor.Get(nil, nil, lmdb.First)
	}

	if lmdb.IsNotFound(err) {
		it.valid = false
		err = nil
	}
	if err != nil {
		_ = it.Close()
		return nil, err
	}

	if it.valid && end != nil && bytes.Compare(k, end) >= 0 {
		it.valid = false
	}

	it.key = k
	it.val = v
	return it, nil
}

func (l *LMDBWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	env, err := l.enterOp()
	if err != nil {
		return nil, err
	}
	txn, err := env.BeginTxn(nil, lmdb.Readonly)
	if err != nil {
		l.leaveOp()
		return nil, err
	}
	cursor, err := txn.OpenCursor(l.dbi)
	if err != nil {
		txn.Abort()
		l.leaveOp()
		return nil, err
	}

	it := &LMDBIterator{
		wrapper: l,
		txn:     txn,
		cursor:  cursor,
		end:     start,
		valid:   true,
		reverse: true,
	}

	var k, v []byte
	target := end

	if target == nil {
		k, v, err = cursor.Get(nil, nil, lmdb.Last)
	} else {
		k, v, err = cursor.Get(target, nil, lmdb.SetRange)
		if lmdb.IsNotFound(err) {
			k, v, err = cursor.Get(nil, nil, lmdb.Last)
		} else if err == nil {
			k, v, err = cursor.Get(nil, nil, lmdb.Prev)
		}
	}

	if lmdb.IsNotFound(err) {
		it.valid = false
		err = nil
	}
	if err != nil {
		_ = it.Close()
		return nil, err
	}

	if it.valid && start != nil {
		if bytes.Compare(k, start) < 0 {
			it.valid = false
		}
	}

	it.key = k
	it.val = v
	return it, nil
}

// LMDB Batch
type LMDBBatch struct {
	wrapper      *LMDBWrapper
	txn          *lmdb.Txn
	dbi          lmdb.DBI
	ownerTID     uint64
	threadLocked bool
	mu           sync.Mutex
	finished     bool
	releaseOnce  sync.Once
}

func (b *LMDBBatch) releaseSlot() {
	if b.wrapper != nil {
		b.releaseOnce.Do(b.wrapper.leaveOp)
	}
}

func (b *LMDBBatch) checkOwnerThreadLocked() error {
	if b.ownerTID != 0 && lmdbCurrentOSThreadIDFn() != b.ownerTID {
		return errLMDBBatchThreadMismatch
	}
	return nil
}

func (b *LMDBBatch) Set(key, value []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.finished || b.txn == nil {
		return errLMDBClosed
	}
	if err := b.checkOwnerThreadLocked(); err != nil {
		return err
	}
	return b.txn.Put(b.dbi, key, value, 0)
}
func (b *LMDBBatch) Delete(key []byte) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.finished || b.txn == nil {
		return errLMDBClosed
	}
	if err := b.checkOwnerThreadLocked(); err != nil {
		return err
	}
	err := b.txn.Del(b.dbi, key, nil)
	if lmdb.IsNotFound(err) {
		return nil
	}
	return err
}
func (b *LMDBBatch) Commit() error {
	b.mu.Lock()
	if b.finished || b.txn == nil {
		b.mu.Unlock()
		return errLMDBClosed
	}
	if err := b.checkOwnerThreadLocked(); err != nil {
		b.mu.Unlock()
		return err
	}
	b.finished = true
	txn := b.txn
	b.txn = nil
	shouldUnlock := b.threadLocked
	b.threadLocked = false
	b.mu.Unlock()
	defer func() {
		if shouldUnlock {
			runtime.UnlockOSThread()
		}
		b.releaseSlot()
	}()
	return txn.Commit()
}
func (b *LMDBBatch) CommitSync() error {
	return b.Commit()
}
func (b *LMDBBatch) Close() error {
	b.mu.Lock()
	if b.finished || b.txn == nil {
		b.mu.Unlock()
		return nil
	}
	if err := b.checkOwnerThreadLocked(); err != nil {
		b.mu.Unlock()
		return err
	}
	b.finished = true
	txn := b.txn
	b.txn = nil
	shouldUnlock := b.threadLocked
	b.threadLocked = false
	b.mu.Unlock()
	defer func() {
		if shouldUnlock {
			runtime.UnlockOSThread()
		}
		b.releaseSlot()
	}()
	txn.Abort()
	return nil
}

func (l *LMDBWrapper) NewBatch() (kvstore.Batch, error) {
	env, err := l.enterOp()
	if err != nil {
		return nil, err
	}
	runtime.LockOSThread()
	ownerTID := lmdbCurrentOSThreadIDFn()
	txn, err := env.BeginTxn(nil, 0)
	if err != nil {
		runtime.UnlockOSThread()
		l.leaveOp()
		return nil, err
	}
	return &LMDBBatch{
		wrapper:      l,
		txn:          txn,
		dbi:          l.dbi,
		ownerTID:     ownerTID,
		threadLocked: true,
	}, nil
}

// runScopedBatch executes a single LMDB write transaction synchronously on the
// caller's OS thread, validating thread ownership once per batch instead of per
// mutation while keeping unchecked mutation closures confined to fn.
func (l *LMDBWrapper) runScopedBatch(_ bool, fn func(ops scopedBatchOps) error) error {
	if l == nil {
		return errLMDBClosed
	}
	if fn == nil {
		return nil
	}
	env, err := l.enterOp()
	if err != nil {
		return err
	}
	defer l.leaveOp()

	runtime.LockOSThread()
	defer runtime.UnlockOSThread()

	ownerTID := lmdbCurrentOSThreadIDFn()
	txn, err := env.BeginTxn(nil, 0)
	if err != nil {
		return err
	}

	var active atomic.Bool
	active.Store(true)
	committed := false
	defer func() {
		active.Store(false)
		if !committed && txn != nil {
			txn.Abort()
			txn = nil
		}
	}()

	ops := scopedBatchOps{
		set: func(key, value []byte) error {
			if !active.Load() || txn == nil {
				return errLMDBClosed
			}
			return txn.Put(l.dbi, key, value, 0)
		},
		del: func(key []byte) error {
			if !active.Load() || txn == nil {
				return errLMDBClosed
			}
			err := txn.Del(l.dbi, key, nil)
			if lmdb.IsNotFound(err) {
				return nil
			}
			return err
		},
	}

	cbErr := fn(ops)
	active.Store(false)
	if ownerTID != 0 && lmdbCurrentOSThreadIDFn() != ownerTID {
		return errLMDBBatchThreadMismatch
	}
	if cbErr != nil {
		return cbErr
	}
	committed = true
	commitTxn := txn
	txn = nil
	return commitTxn.Commit()
}
