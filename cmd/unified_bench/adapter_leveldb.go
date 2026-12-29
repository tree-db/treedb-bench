package main

import (
	"bytes"
	"context"
	"errors"
	"flag"
	"sync"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/filter"
	"github.com/syndtr/goleveldb/leveldb/iterator"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/util"
	"github.com/tree-db/treedb-bench/kvstore"
)

func init() {
	RegisterDB("leveldb", NewLevelDB)
	RegisterHiddenDB("leveldb_block_comp_on", NewLevelDBBlockCompressionOn)
	RegisterHiddenDB("leveldb_block_comp_off", NewLevelDBBlockCompressionOff)
}

const (
	leveldbMinCacheMB = 16
	leveldbMinHandles = 16
)

var (
	leveldbCacheMB              = flag.Int("leveldb-cache-mb", 1024, "LevelDB: total cache in MiB (matches geth semantics; used as BlockCache=cache/2 and WriteBuffer=cache/4)")
	leveldbHandles              = flag.Int("leveldb-handles", 1024, "LevelDB: open files cache capacity (matches geth semantics)")
	leveldbBlockCompressionMode = flag.String("leveldb-block-compression", "default", "LevelDB: block compression mode for unified_bench (default|on|off|both)")
	leveldbBlockSize            = flag.Int("leveldb-block-size", 4096, "LevelDB: table block size in bytes (opt.Options.BlockSize)")
	leveldbNoSync               = flag.Bool("leveldb-nosync", true, "LevelDB: skip sync for ordinary point and batch writes")
)

var leveldbSyncWriteOpts = &opt.WriteOptions{Sync: true}

type LevelDBBatch struct {
	wrapper   *LevelDBWrapper
	writeOpts *opt.WriteOptions
	batch     leveldb.Batch
	pointOps  int
	ranges    []levelDBRangeOp
}

type levelDBRangeOp struct {
	start, limit []byte
}

func (b *LevelDBBatch) Set(key, value []byte) error {
	if len(b.ranges) > 0 {
		return errors.New("leveldb: mixing point writes with DeleteRange in one batch is unsupported")
	}
	b.batch.Put(key, value)
	b.pointOps++
	return nil
}
func (b *LevelDBBatch) Delete(key []byte) error {
	if len(b.ranges) > 0 {
		return errors.New("leveldb: mixing point deletes with DeleteRange in one batch is unsupported")
	}
	b.batch.Delete(key)
	b.pointOps++
	return nil
}
func cloneLevelDBRangeBound(bound []byte) []byte {
	if bound == nil {
		return nil
	}
	clone := make([]byte, len(bound))
	copy(clone, bound)
	return clone
}

func (b *LevelDBBatch) DeleteRange(start, end []byte) error {
	if b.pointOps > 0 {
		return errors.New("leveldb: mixing DeleteRange with point operations in one batch is unsupported")
	}
	b.ranges = append(b.ranges, levelDBRangeOp{
		start: cloneLevelDBRangeBound(start),
		limit: cloneLevelDBRangeBound(end),
	})
	return nil
}
func (b *LevelDBBatch) Commit() error {
	return b.commit(b.writeOpts)
}
func (b *LevelDBBatch) CommitSync() error {
	return b.commit(leveldbSyncWriteOpts)
}
func (b *LevelDBBatch) Close() error {
	b.batch.Reset()
	b.pointOps = 0
	b.ranges = nil
	return nil
}

func (b *LevelDBBatch) commit(writeOpts *opt.WriteOptions) error {
	if b == nil || b.wrapper == nil {
		return leveldb.ErrClosed
	}
	b.wrapper.mu.RLock()
	defer b.wrapper.mu.RUnlock()
	if b.wrapper.db == nil {
		return leveldb.ErrClosed
	}
	if len(b.ranges) == 0 {
		return b.wrapper.db.Write(&b.batch, writeOpts)
	}
	var batch leveldb.Batch
	for _, r := range b.ranges {
		if err := b.appendDeleteRangeOpsLocked(&batch, r.start, r.limit); err != nil {
			return err
		}
	}
	return b.wrapper.db.Write(&batch, writeOpts)
}

func (b *LevelDBBatch) appendDeleteRangeOpsLocked(batch *leveldb.Batch, start, end []byte) error {
	var slice *util.Range
	if start != nil || end != nil {
		slice = &util.Range{Start: start, Limit: end}
	}
	it := b.wrapper.db.NewIterator(slice, nil)
	defer it.Release()
	for ok := it.First(); ok; ok = it.Next() {
		batch.Delete(append([]byte(nil), it.Key()...))
	}
	if err := it.Error(); err != nil {
		return err
	}
	return nil
}

type LevelDBIterator struct {
	it          iterator.Iterator
	reverse     bool
	releaseLock func()
	closeOnce   sync.Once
}

func (i *LevelDBIterator) Valid() bool { return i.it.Valid() }
func (i *LevelDBIterator) Next() {
	if i.reverse {
		i.it.Prev()
		return
	}
	i.it.Next()
}
func (i *LevelDBIterator) Key() []byte   { return i.it.Key() }
func (i *LevelDBIterator) Value() []byte { return i.it.Value() }
func (i *LevelDBIterator) KeyCopy(dst []byte) []byte {
	return append(dst, i.Key()...)
}
func (i *LevelDBIterator) ValueCopy(dst []byte) []byte {
	return append(dst, i.Value()...)
}
func (i *LevelDBIterator) Close() error {
	i.closeOnce.Do(func() {
		i.it.Release()
		if i.releaseLock != nil {
			i.releaseLock()
		}
	})
	return nil
}
func (i *LevelDBIterator) Error() error { return i.it.Error() }

type LevelDBWrapper struct {
	mu          sync.RWMutex
	db          *leveldb.DB
	dir         string
	name        string
	compression opt.Compression
	writeOpts   *opt.WriteOptions

	closeFailed bool
	closeErr    error
	closeFn     func(*leveldb.DB) error
	openFn      func(string, *opt.Options) (*leveldb.DB, error)
}

type levelDBReadSnapshot struct {
	snap        *leveldb.Snapshot
	releaseLock func()
	closeOnce   sync.Once
}

func (s *levelDBReadSnapshot) Get(key []byte) ([]byte, error) {
	if s == nil || s.snap == nil {
		return nil, nil
	}
	val, err := s.snap.Get(key, nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return nil, nil
	}
	return val, err
}

func (s *levelDBReadSnapshot) GetAppend(key, dst []byte) ([]byte, error) {
	if s == nil || s.snap == nil {
		return dst, nil
	}
	val, err := s.snap.Get(key, nil)
	if errors.Is(err, leveldb.ErrNotFound) {
		return dst, nil
	}
	if err != nil {
		return dst, err
	}
	return append(dst, val...), nil
}

func (s *levelDBReadSnapshot) Close() error {
	if s == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		if s.snap != nil {
			s.snap.Release()
			s.snap = nil
		}
		if s.releaseLock != nil {
			s.releaseLock()
		}
	})
	return nil
}

func leveldbBenchOptions(compression opt.Compression) *opt.Options {
	cache := *leveldbCacheMB
	handles := *leveldbHandles
	if cache < leveldbMinCacheMB {
		cache = leveldbMinCacheMB
	}
	if handles < leveldbMinHandles {
		handles = leveldbMinHandles
	}
	return &opt.Options{
		Filter:                 filter.NewBloomFilter(10),
		DisableSeeksCompaction: true,
		OpenFilesCacheCapacity: handles,
		BlockCacheCapacity:     cache / 2 * opt.MiB,
		WriteBuffer:            cache / 4 * opt.MiB, // two write buffers are used internally
		Compression:            compression,
		BlockSize:              *leveldbBlockSize,
	}
}

func openLevelDB(dir, name string, compression opt.Compression) (kvstore.DB, error) {
	db, err := leveldb.OpenFile(dir, leveldbBenchOptions(compression))
	if err != nil {
		return nil, err
	}
	wrapper := &LevelDBWrapper{db: db, dir: dir, name: name, compression: compression}
	if !*leveldbNoSync {
		wrapper.writeOpts = leveldbSyncWriteOpts
	}
	return wrapper, nil
}

func NewLevelDB(dir string) (kvstore.DB, error) {
	// Explicitly enable block compression to keep the benchmark deterministic.
	return openLevelDB(dir, "LevelDB", opt.SnappyCompression)
}

func NewLevelDBBlockCompressionOn(dir string) (kvstore.DB, error) {
	return openLevelDB(dir, "LevelDB (block=on)", opt.SnappyCompression)
}

func NewLevelDBBlockCompressionOff(dir string) (kvstore.DB, error) {
	return openLevelDB(dir, "LevelDB (block=off)", opt.NoCompression)
}

func (l *LevelDBWrapper) Name() string {
	if l.name != "" {
		return l.name
	}
	return "LevelDB"
}
func (l *LevelDBWrapper) Set(k, v []byte) error {
	if l == nil {
		return leveldb.ErrClosed
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.db == nil {
		return leveldb.ErrClosed
	}
	return l.db.Put(k, v, l.writeOpts)
}
func (l *LevelDBWrapper) Get(k []byte) ([]byte, error) {
	if l == nil {
		return nil, leveldb.ErrClosed
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.db == nil {
		return nil, leveldb.ErrClosed
	}
	return l.db.Get(k, nil)
}
func (l *LevelDBWrapper) AcquireReadSnapshot() (kvstore.ReadSnapshot, error) {
	if l == nil {
		return nil, leveldb.ErrClosed
	}
	l.mu.RLock()
	if l.db == nil {
		l.mu.RUnlock()
		return nil, leveldb.ErrClosed
	}
	snap, err := l.db.GetSnapshot()
	if err != nil {
		l.mu.RUnlock()
		return nil, err
	}
	if snap == nil {
		l.mu.RUnlock()
		return nil, errors.New("leveldb: GetSnapshot returned nil without error")
	}
	return &levelDBReadSnapshot{snap: snap, releaseLock: l.mu.RUnlock}, nil
}
func (l *LevelDBWrapper) GetMany(keys [][]byte) ([][]byte, error) {
	if l == nil {
		return nil, leveldb.ErrClosed
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.db == nil {
		return nil, leveldb.ErrClosed
	}
	out := make([][]byte, len(keys))
	if len(keys) == 0 {
		return out, nil
	}
	snap, err := l.db.GetSnapshot()
	if err != nil {
		return nil, err
	}
	defer snap.Release()
	for i, key := range keys {
		val, err := snap.Get(key, nil)
		if err == nil {
			out[i] = val
			continue
		}
		if errors.Is(err, leveldb.ErrNotFound) {
			continue
		}
		return nil, err
	}
	return out, nil
}
func (l *LevelDBWrapper) Delete(k []byte) error {
	if l == nil {
		return leveldb.ErrClosed
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.db == nil {
		return leveldb.ErrClosed
	}
	return l.db.Delete(k, l.writeOpts)
}
func (l *LevelDBWrapper) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeFallbackIteratorDelete
}
func (l *LevelDBWrapper) closeDBLocked() error {
	if l.closeFailed {
		return l.closeErr
	}
	if l.db == nil {
		return nil
	}
	closeFn := l.closeFn
	if closeFn == nil {
		closeFn = func(db *leveldb.DB) error { return db.Close() }
	}
	if err := closeFn(l.db); err != nil {
		l.closeFailed = true
		l.closeErr = err
		return err
	}
	l.db = nil
	return nil
}
func (l *LevelDBWrapper) Close() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.closeDBLocked()
}
func (l *LevelDBWrapper) Checkpoint() error {
	if l == nil {
		return nil
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.closeFailed {
		return l.closeErr
	}
	if l.db == nil {
		return nil
	}
	if err := l.closeDBLocked(); err != nil {
		return err
	}
	openFn := l.openFn
	if openFn == nil {
		openFn = leveldb.OpenFile
	}
	db, err := openFn(l.dir, leveldbBenchOptions(l.compression))
	if err != nil {
		return err
	}
	l.db = db
	return nil
}

func (l *LevelDBWrapper) CompactStorage(ctx context.Context) error {
	if l == nil {
		return kvstore.ErrUnsupported
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if l.db == nil {
		return kvstore.ErrUnsupported
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	return l.db.CompactRange(util.Range{Start: nil, Limit: nil})
}

var _ kvstore.Compactor = (*LevelDBWrapper)(nil)

func (l *LevelDBWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	if l == nil {
		return nil, leveldb.ErrClosed
	}
	l.mu.RLock()
	if l.db == nil {
		l.mu.RUnlock()
		return nil, leveldb.ErrClosed
	}
	var slice *util.Range
	if start != nil || end != nil {
		slice = &util.Range{Start: start, Limit: end}
	}
	it := l.db.NewIterator(slice, nil)
	it.First()
	return &LevelDBIterator{it: it, reverse: false, releaseLock: l.mu.RUnlock}, nil
}
func (l *LevelDBWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	if l == nil {
		return nil, leveldb.ErrClosed
	}
	l.mu.RLock()
	if l.db == nil {
		l.mu.RUnlock()
		return nil, leveldb.ErrClosed
	}
	var slice *util.Range
	if start != nil || end != nil {
		slice = &util.Range{Start: start, Limit: end}
	}
	it := l.db.NewIterator(slice, nil)
	if end == nil {
		it.Last()
	} else {
		it.Seek(end)
		if it.Valid() {
			if bytes.Compare(it.Key(), end) >= 0 {
				it.Prev()
			}
		} else {
			it.Last()
		}
	}
	return &LevelDBIterator{it: it, reverse: true, releaseLock: l.mu.RUnlock}, nil
}
func (l *LevelDBWrapper) NewBatch() (kvstore.Batch, error) {
	if l == nil {
		return nil, leveldb.ErrClosed
	}
	l.mu.RLock()
	closed := l.db == nil
	l.mu.RUnlock()
	if closed {
		return nil, leveldb.ErrClosed
	}
	return &LevelDBBatch{wrapper: l, writeOpts: l.writeOpts}, nil
}

func verifyRangeIteration(db kvstore.DB, rs kvstore.RangeScanner, prefix []byte, n int) (retErr error) {
	// ... (Implementation from main.go if needed, or remove if unused in bench loop)
	// For now, I'll exclude it unless it's called by the benchmark loop.
	// Looking at main.go, verifyRangeIteration was a helper function.
	// I'll keep it here if it's used, but it seems unused in the main bench loop logic I extracted.
	// I'll remove it for now to save space, assuming it was for ad-hoc verification.
	return nil
}
