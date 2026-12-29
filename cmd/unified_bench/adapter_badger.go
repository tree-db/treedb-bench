package main

import (
	"bytes"
	"errors"
	"flag"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/tree-db/treedb-bench/kvstore"
)

var (
	badgerNoSync = flag.Bool("badger-nosync", true, "Badger: disable SyncWrites")
)

var errBadgerClosed = errors.New("badger: database is closed")

func init() {
	RegisterPreparedDB("badger", prepareBadgerOpen)
}

type BadgerBatch struct {
	mu      sync.Mutex
	wrapper *BadgerWrapper
	wb      *badger.WriteBatch
	closed  bool
}

func (b *BadgerBatch) Set(key, value []byte) error {
	if b == nil {
		return errBadgerClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.wrapper == nil || b.wb == nil || b.wrapper.gate.isClosing() {
		return errBadgerClosed
	}
	return b.wb.Set(key, value)
}

func (b *BadgerBatch) Delete(key []byte) error {
	if b == nil {
		return errBadgerClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.wrapper == nil || b.wb == nil || b.wrapper.gate.isClosing() {
		return errBadgerClosed
	}
	return b.wb.Delete(key)
}

func (b *BadgerBatch) Commit() error {
	if b == nil {
		return errBadgerClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.closed || b.wrapper == nil || b.wb == nil || b.wrapper.gate.isClosing() {
		return errBadgerClosed
	}
	return b.wb.Flush()
}

func (b *BadgerBatch) CommitSync() error {
	return b.Commit()
}

func (b *BadgerBatch) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	wb := b.wb
	b.wb = nil
	wrapper := b.wrapper
	if wb != nil {
		wb.Cancel()
	}
	b.mu.Unlock()
	if wrapper != nil {
		wrapper.leaveOp()
	}
	return nil
}

type BadgerIterator struct {
	wrapper   *BadgerWrapper
	txn       *badger.Txn
	it        *badger.Iterator
	end       []byte
	keyBuf    []byte
	valBuf    []byte
	lastErr   error
	reverse   bool
	closeOnce sync.Once
}

func (i *BadgerIterator) Valid() bool {
	if !i.it.Valid() {
		return false
	}
	if i.end == nil {
		return true
	}
	if i.reverse {
		return bytes.Compare(i.it.Item().Key(), i.end) >= 0
	}
	return bytes.Compare(i.it.Item().Key(), i.end) < 0
}
func (i *BadgerIterator) Next() { i.it.Next() }
func (i *BadgerIterator) Key() []byte {
	i.keyBuf = i.it.Item().KeyCopy(i.keyBuf[:0])
	return i.keyBuf
}
func (i *BadgerIterator) Value() []byte {
	var err error
	i.valBuf, err = i.it.Item().ValueCopy(i.valBuf[:0])
	if err != nil && i.lastErr == nil {
		i.lastErr = err
	}
	return i.valBuf
}

func (i *BadgerIterator) KeyCopy(dst []byte) []byte   { return append(dst, i.Key()...) }
func (i *BadgerIterator) ValueCopy(dst []byte) []byte { return append(dst, i.Value()...) }

func (i *BadgerIterator) Close() error {
	if i == nil {
		return nil
	}
	i.closeOnce.Do(func() {
		if i.it != nil {
			i.it.Close()
		}
		if i.txn != nil {
			i.txn.Discard()
		}
		if i.wrapper != nil {
			i.wrapper.leaveOp()
		}
	})
	return nil
}
func (i *BadgerIterator) Error() error { return i.lastErr }

type BadgerWrapper struct {
	db             *badger.DB
	noSync         bool
	gate           adapterCloseGate
	checkpointHook func() error
	onBeforeClose  func()
}

func prepareBadgerOpen(dir string) (DBPreparedOpen, error) {
	noSync := *badgerNoSync
	opts := badger.DefaultOptions(dir).WithLogger(nil).WithSyncWrites(!noSync)
	return func() (kvstore.DB, error) {
		db, err := badger.Open(opts)
		if err != nil {
			return nil, err
		}
		return &BadgerWrapper{db: db, noSync: noSync}, nil
	}, nil
}

func NewBadger(dir string) (kvstore.DB, error) {
	openFn, err := prepareBadgerOpen(dir)
	if err != nil {
		return nil, err
	}
	return openFn()
}

func (b *BadgerWrapper) closeUnderlying() error {
	if b == nil {
		return nil
	}
	if b.onBeforeClose != nil {
		b.onBeforeClose()
	}
	if b.db == nil {
		return nil
	}
	return b.db.Close()
}

func (b *BadgerWrapper) enterOp() (*badger.DB, error) {
	if b == nil || (b.db == nil && b.checkpointHook == nil) {
		return nil, errBadgerClosed
	}
	if err := b.gate.enter(errBadgerClosed); err != nil {
		return nil, err
	}
	return b.db, nil
}

func (b *BadgerWrapper) leaveOp() {
	if b != nil {
		b.gate.leave()
	}
}

func (b *BadgerWrapper) runCheckpointUnchecked(db *badger.DB) error {
	if b.checkpointHook != nil {
		return b.checkpointHook()
	}
	if db == nil {
		return nil
	}
	return db.Sync()
}

func (b *BadgerWrapper) Name() string { return "Badger" }

func (b *BadgerWrapper) Checkpoint() error {
	if b == nil || (b.db == nil && b.checkpointHook == nil) {
		return nil
	}
	db, err := b.enterOp()
	if err != nil {
		return err
	}
	defer b.leaveOp()
	return b.runCheckpointUnchecked(db)
}

func (b *BadgerWrapper) CheckpointWithTimeout(timeout time.Duration) error {
	if b == nil || (b.db == nil && b.checkpointHook == nil) {
		return nil
	}
	return b.gate.runBounded("badger", "checkpoint", timeout, errBadgerClosed, func() error {
		return b.runCheckpointUnchecked(b.db)
	})
}

func (b *BadgerWrapper) PreSyncInPlaceWithTimeout(timeout time.Duration) error {
	return b.CheckpointWithTimeout(timeout)
}

func (b *BadgerWrapper) CheckpointSettlesBackgroundWork() bool {
	return false
}

func (b *BadgerWrapper) ReopenSettlesDurability() bool {
	return b != nil && !b.noSync
}

func (b *BadgerWrapper) Set(k, v []byte) error {
	db, err := b.enterOp()
	if err != nil {
		return err
	}
	defer b.leaveOp()
	return db.Update(func(txn *badger.Txn) error {
		return txn.Set(k, v)
	})
}

func (b *BadgerWrapper) Get(k []byte) ([]byte, error) {
	db, err := b.enterOp()
	if err != nil {
		return nil, err
	}
	defer b.leaveOp()
	var out []byte
	err = db.View(func(txn *badger.Txn) error {
		it, err := txn.Get(k)
		if err != nil {
			if err == badger.ErrKeyNotFound {
				return nil
			}
			return err
		}
		out, err = it.ValueCopy(nil)
		return err
	})
	return out, err
}

func (b *BadgerWrapper) Delete(k []byte) error {
	db, err := b.enterOp()
	if err != nil {
		return err
	}
	defer b.leaveOp()
	return db.Update(func(txn *badger.Txn) error {
		return txn.Delete(k)
	})
}

func (b *BadgerWrapper) Close() error {
	if b == nil {
		return nil
	}
	return b.gate.closeSync(b.closeUnderlying)
}

func (b *BadgerWrapper) CloseWithTimeout(timeout time.Duration) error {
	if b == nil {
		return nil
	}
	return b.gate.closeWithTimeout("badger", timeout, b.closeUnderlying)
}

func (b *BadgerWrapper) WaitCloseOutcome() error {
	if b == nil {
		return nil
	}
	return b.gate.waitCloseOutcome()
}

func (b *BadgerWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	db, err := b.enterOp()
	if err != nil {
		return nil, err
	}
	txn := db.NewTransaction(false)
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = true
	it := txn.NewIterator(opts)
	if start != nil {
		it.Seek(start)
	} else {
		it.Rewind()
	}

	var endCopy []byte
	if end != nil {
		endCopy = append([]byte(nil), end...)
	}
	return &BadgerIterator{wrapper: b, txn: txn, it: it, end: endCopy}, nil
}

func (b *BadgerWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	db, err := b.enterOp()
	if err != nil {
		return nil, err
	}
	txn := db.NewTransaction(false)
	opts := badger.DefaultIteratorOptions
	opts.PrefetchValues = true
	opts.Reverse = true
	it := txn.NewIterator(opts)

	if end == nil {
		it.Rewind()
	} else {
		it.Seek(end)
		if it.Valid() {
			item := it.Item()
			if bytes.Compare(item.Key(), end) >= 0 {
				it.Next()
			}
		} else {
			it.Rewind()
		}
	}

	var startCopy []byte
	if start != nil {
		startCopy = append([]byte(nil), start...)
	}
	return &BadgerIterator{wrapper: b, txn: txn, it: it, end: startCopy, reverse: true}, nil
}

func (b *BadgerWrapper) NewBatch() (kvstore.Batch, error) {
	db, err := b.enterOp()
	if err != nil {
		return nil, err
	}
	return &BadgerBatch{wrapper: b, wb: db.NewWriteBatch()}, nil
}
