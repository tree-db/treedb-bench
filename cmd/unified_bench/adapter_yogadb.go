//go:build !windows

package main

import (
	"bytes"
	"context"
	"errors"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/glycerine/yogadb"
	"github.com/tree-db/treedb-bench/kvstore"
)

var errYogaDBClosed = errors.New("yogadb: database is closed")

func init() {
	RegisterPreparedHiddenDB("yogadb", prepareYogaDBOpen)
}

var (
	_ kvstore.DB                                    = (*YogaDBWrapper)(nil)
	_ kvstore.Batcher                               = (*YogaDBWrapper)(nil)
	_ kvstore.RangeScanner                          = (*YogaDBWrapper)(nil)
	_ kvstore.Syncer                                = (*YogaDBWrapper)(nil)
	_ kvstore.Compactor                             = (*YogaDBWrapper)(nil)
	_ kvstore.RangeDeleteModeReporter               = (*YogaDBWrapper)(nil)
	_ kvstore.Batch                                 = (*YogaDBBatch)(nil)
	_ kvstore.BatchRangeDeleter                     = (*YogaDBBatch)(nil)
	_ interface{ SetView(key, value []byte) error } = (*YogaDBBatch)(nil)
	_ interface{ Reset() }                          = (*YogaDBBatch)(nil)
	_ kvstore.Iterator                              = (*YogaDBIterator)(nil)
)

// YogaDBWrapper owns one session for its goroutine. Only the opener closes the database.
type YogaDBWrapper struct {
	db               *yogadb.FlexDB
	sess             *yogadb.SessionPerGoro
	noSync           bool
	worker           bool
	root             *YogaDBWrapper
	gate             adapterCloseGate
	sessDebug        bool
	sessOwnerGoid    int64
	sessMu           sync.Mutex
	sessActive       int
	sessGateHeld     bool
	sessClosing      bool
	sessCloseClaimed bool
	sessClosed       bool
	sessCloseErr     error
	sessCloseFn      func() error
	readsAllowed     atomic.Bool
	checkpointHook   func()
	onBeforeClose    func()
}

func yogaDBGoroutineID() int64 {
	var buf [48]byte
	nw := runtime.Stack(buf[:], false)
	const prefix = "goroutine "
	if nw <= len(prefix) {
		return 0
	}
	i := len(prefix)
	for i < nw && buf[i] != ' ' {
		i++
	}
	id, err := strconv.ParseInt(string(buf[len(prefix):i]), 10, 64)
	if err != nil {
		return 0
	}
	return id
}

func (w *YogaDBWrapper) rootWrapper() *YogaDBWrapper {
	if w != nil && w.root != nil {
		return w.root
	}
	return w
}

func (w *YogaDBWrapper) allowReads() {
	if w == nil || w.db == nil {
		return
	}
	w.rootWrapper().readsAllowed.Store(true)
	w.db.AllowReads()
}

// ReadsAllowed reports whether AllowReads has been triggered on the shared FlexDB.
func (w *YogaDBWrapper) ReadsAllowed() bool {
	root := w.rootWrapper()
	return root != nil && root.readsAllowed.Load()
}

func (w *YogaDBWrapper) runSessionTeardown(sess *yogadb.SessionPerGoro, ownerErr error) error {
	var fnErr error
	if w.sessCloseFn != nil {
		fnErr = w.sessCloseFn()
	} else if sess != nil {
		fnErr = sess.Close()
	}
	err := errors.Join(ownerErr, fnErr)
	w.sessMu.Lock()
	w.sessCloseErr = err
	w.sessClosed = true
	releaseGate := w.sessGateHeld
	w.sessGateHeld = false
	w.sessMu.Unlock()
	if releaseGate {
		w.gate.leave()
	}
	return err
}

// startSessionClose claims session teardown if no operations are active.
// In production (!w.sessDebug), SessionPerGoro.Close has no owner-goroutine
// check, so CloseWithTimeout (async=true) runs session teardown inside a
// background goroutine covered by gate.closeWithTimeout's timer while keeping
// w.gate (and any worker root pin) held until completion.
// When yogadb.SessionDebug is enabled in tests, SessionPerGoro.Close panics if
// called off w.sessOwnerGoid (yogadb session.go:151 checkOwner), and only
// performs an in-memory holding check + sessionRegistry map delete without I/O:
// run that owner-only unregister inline when on w.sessOwnerGoid (dropping the
// pointer for runtime.AddCleanup when closed from another goroutine), and run
// any blocking sessCloseFn asynchronously under CloseWithTimeout's timer.
func (w *YogaDBWrapper) startSessionClose(async bool) error {
	if w == nil {
		return nil
	}
	var claim bool
	var sess *yogadb.SessionPerGoro
	var hasHook bool
	var releaseNilSessGate bool
	w.sessMu.Lock()
	w.sessClosing = true
	if !w.sessCloseClaimed && w.sessActive == 0 {
		sess = w.sess
		hasHook = w.sessCloseFn != nil
		if sess != nil || hasHook {
			w.sessCloseClaimed = true
			claim = true
		} else if w.sessGateHeld {
			w.sessCloseClaimed = true
			w.sessClosed = true
			w.sessGateHeld = false
			releaseNilSessGate = true
		}
	}
	w.sessMu.Unlock()
	if releaseNilSessGate {
		w.gate.leave()
		return nil
	}
	if !claim {
		return nil
	}

	var ownerErr error
	sessForTeardown := sess
	if w.sessDebug {
		sessForTeardown = nil
		if sess != nil && yogaDBGoroutineID() == w.sessOwnerGoid {
			ownerErr = sess.Close()
		}
	}

	if async && (sessForTeardown != nil || hasHook) {
		go func() {
			_ = w.runSessionTeardown(sessForTeardown, ownerErr)
		}()
		return nil
	}
	return w.runSessionTeardown(sessForTeardown, ownerErr)
}

func (w *YogaDBWrapper) closeUnderlying() error {
	if w == nil {
		return nil
	}
	w.sessMu.Lock()
	err := w.sessCloseErr
	w.sessMu.Unlock()
	if w.worker {
		if w.root != nil {
			w.root.leaveGateOnly()
		}
		return err
	}
	if w.db != nil {
		if w.onBeforeClose != nil {
			w.onBeforeClose()
		}
		w.db.Close()
	}
	return err
}

func (w *YogaDBWrapper) enterGateOnly() error {
	if w == nil || w.db == nil {
		return errYogaDBClosed
	}
	return w.gate.enter(errYogaDBClosed)
}

func (w *YogaDBWrapper) leaveGateOnly() {
	if w != nil {
		w.gate.leave()
	}
}

func (w *YogaDBWrapper) enterOp() error {
	if err := w.enterGateOnly(); err != nil {
		return err
	}
	w.sessMu.Lock()
	if w.sessClosing || w.sessCloseClaimed || w.sessClosed {
		w.sessMu.Unlock()
		w.leaveGateOnly()
		return errYogaDBClosed
	}
	if w.sess == nil {
		if w.sessDebug {
			w.sessOwnerGoid = yogaDBGoroutineID()
		}
		w.sess = w.db.NewSessionPerGoro()
	}
	w.sessActive++
	w.sessMu.Unlock()
	return nil
}

func (w *YogaDBWrapper) leaveOp() {
	if w == nil {
		return
	}
	var shouldCloseSess bool
	w.sessMu.Lock()
	if w.sessActive > 0 {
		w.sessActive--
	}
	if w.sessClosing && !w.sessCloseClaimed && w.sessActive == 0 {
		shouldCloseSess = true
	}
	w.sessMu.Unlock()
	if shouldCloseSess {
		_ = w.startSessionClose(false)
	}
	w.gate.leave()
}

// ForWorker creates a session on the shared database for the calling goroutine.
func (w *YogaDBWrapper) ForWorker() (kvstore.DB, error) {
	if w == nil {
		return nil, errYogaDBClosed
	}
	root := w
	if w.root != nil {
		root = w.root
	}
	if err := root.enterGateOnly(); err != nil {
		return nil, err
	}
	debugMode := yogadb.SessionDebug
	worker := &YogaDBWrapper{
		db:           root.db,
		noSync:       w.noSync,
		worker:       true,
		root:         root,
		sessDebug:    debugMode,
		sessGateHeld: true,
	}
	if err := worker.gate.enter(errYogaDBClosed); err != nil {
		root.leaveGateOnly()
		return nil, err
	}
	return worker, nil
}

func yogaDBConfig() *yogadb.Config {
	cfg := &yogadb.Config{
		OmitMemWalFsync:        *yogaDBNoSync,
		DisableBackgroundFlush: *yogaDBDisableBgFlush,
	}
	if *yogaDBCacheMB > 0 {
		cfg.CacheMB = uint64(*yogaDBCacheMB)
	}
	return cfg
}

func prepareYogaDBOpen(dir string) (DBPreparedOpen, error) {
	cfg := yogaDBConfig()
	noSync := *yogaDBNoSync
	deferAllowReads := *yogaDBDeferAllowReads
	return func() (kvstore.DB, error) {
		return openYogaDBWithOptions(dir, cfg, noSync, deferAllowReads)
	}, nil
}

func NewYogaDB(dir string) (kvstore.DB, error) {
	return openYogaDBWithOptions(dir, yogaDBConfig(), *yogaDBNoSync, *yogaDBDeferAllowReads)
}

func openYogaDBWithOptions(dir string, cfg *yogadb.Config, noSync, deferAllowReads bool) (kvstore.DB, error) {
	db, err := yogadb.OpenFlexDB(dir, cfg)
	if err != nil {
		return nil, err
	}
	debugMode := yogadb.SessionDebug
	w := &YogaDBWrapper{
		db:           db,
		noSync:       noSync,
		sessDebug:    debugMode,
		sessGateHeld: true,
	}
	if err := w.gate.enter(errYogaDBClosed); err != nil {
		db.Close()
		return nil, err
	}
	if !deferAllowReads {
		w.allowReads()
	}
	return w, nil
}

func (w *YogaDBWrapper) Name() string { return "YogaDB" }

func (w *YogaDBWrapper) Close() error {
	if w == nil {
		return nil
	}
	w.gate.seal()
	callerSessErr := w.startSessionClose(false)
	gateErr := w.gate.closeSync(w.closeUnderlying)
	if callerSessErr != nil && !errors.Is(gateErr, callerSessErr) {
		return errors.Join(callerSessErr, gateErr)
	}
	return gateErr
}

func (w *YogaDBWrapper) CloseWithTimeout(timeout time.Duration) error {
	if w == nil {
		return nil
	}
	w.gate.seal()
	callerSessErr := w.startSessionClose(true)
	gateErr := w.gate.closeWithTimeout("yogadb", timeout, w.closeUnderlying)
	if callerSessErr != nil && !errors.Is(gateErr, callerSessErr) {
		return errors.Join(callerSessErr, gateErr)
	}
	return gateErr
}

func (w *YogaDBWrapper) WaitCloseOutcome() error {
	if w == nil {
		return nil
	}
	gateErr := w.gate.waitCloseOutcome()
	w.sessMu.Lock()
	sessErr := w.sessCloseErr
	w.sessMu.Unlock()
	if sessErr != nil && !errors.Is(gateErr, sessErr) {
		return errors.Join(sessErr, gateErr)
	}
	return gateErr
}

func (w *YogaDBWrapper) Get(key []byte) ([]byte, error) {
	if err := w.enterOp(); err != nil {
		return nil, err
	}
	defer w.leaveOp()
	w.allowReads()
	val, found, _, _, err := w.sess.Get(string(key))
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, nil
	}
	if val == nil {
		return []byte{}, nil
	}
	return val, nil
}

func (w *YogaDBWrapper) Set(key, value []byte) error {
	if err := w.enterOp(); err != nil {
		return err
	}
	defer w.leaveOp()
	w.allowReads()
	_, err := w.sess.Put(string(key), value, 0)
	return err
}

func (w *YogaDBWrapper) Delete(key []byte) error {
	if err := w.enterOp(); err != nil {
		return err
	}
	defer w.leaveOp()
	w.allowReads()
	return w.sess.Delete(string(key))
}

func (w *YogaDBWrapper) SetSync(key, value []byte) error {
	if err := w.enterOp(); err != nil {
		return err
	}
	defer w.leaveOp()
	w.allowReads()
	if _, err := w.sess.Put(string(key), value, 0); err != nil {
		return err
	}
	if w.noSync {
		return w.sess.Sync()
	}
	return nil
}

func (w *YogaDBWrapper) DeleteSync(key []byte) error {
	if err := w.enterOp(); err != nil {
		return err
	}
	defer w.leaveOp()
	w.allowReads()
	if err := w.sess.Delete(string(key)); err != nil {
		return err
	}
	if w.noSync {
		return w.sess.Sync()
	}
	return nil
}

func (w *YogaDBWrapper) Checkpoint() error {
	if w == nil || w.db == nil {
		return nil
	}
	if err := w.enterOp(); err != nil {
		return err
	}
	defer w.leaveOp()
	return w.sess.Sync()
}

func (w *YogaDBWrapper) CheckpointWithTimeout(timeout time.Duration) error {
	if w == nil || w.db == nil {
		return nil
	}
	hook := w.checkpointHook
	if hook == nil && w.root != nil {
		hook = w.root.checkpointHook
	}
	return w.gate.runBounded("yogadb", "checkpoint", timeout, errYogaDBClosed, func() error {
		if hook != nil {
			hook()
		}
		ckptSess := w.db.NewSessionPerGoro()
		syncErr := ckptSess.Sync()
		closeErr := ckptSess.Close()
		return errors.Join(syncErr, closeErr)
	})
}

func (w *YogaDBWrapper) PreSyncInPlaceWithTimeout(timeout time.Duration) error {
	return w.CheckpointWithTimeout(timeout)
}

func (w *YogaDBWrapper) CheckpointSettlesBackgroundWork() bool {
	return false
}

func (w *YogaDBWrapper) ReopenSettlesDurability() bool {
	return w != nil && !w.noSync
}

func (w *YogaDBWrapper) CompactStorage(ctx context.Context) error {
	if w == nil || w.db == nil {
		return kvstore.ErrUnsupported
	}
	if err := w.enterGateOnly(); err != nil {
		return kvstore.ErrUnsupported
	}
	defer w.leaveGateOnly()
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	w.allowReads()
	compactSess := w.db.NewSessionPerGoro()
	defer func() { _ = compactSess.Close() }()
	if _, err := compactSess.VacuumVLOG(); err != nil {
		return err
	}
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return err
		}
	}
	_, err := compactSess.VacuumKV()
	return err
}

func (w *YogaDBWrapper) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeNative
}

func (w *YogaDBWrapper) NewBatch() (kvstore.Batch, error) {
	if err := w.enterOp(); err != nil {
		return nil, err
	}
	return &YogaDBBatch{
		wrapper: w,
		db:      w.db,
		sess:    w.sess,
		batch:   w.sess.NewBatch(),
		noSync:  w.noSync,
	}, nil
}

func (w *YogaDBWrapper) Iterator(start, end []byte) (kvstore.Iterator, error) {
	if err := w.enterOp(); err != nil {
		return nil, err
	}
	w.allowReads()
	if yogaDBRangeIsEmpty(start, end) {
		w.leaveOp()
		return &YogaDBIterator{empty: true, closed: true}, nil
	}
	roTx, err := w.sess.BeginView()
	if err != nil {
		w.leaveOp()
		return nil, err
	}
	it := roTx.NewIter()
	if len(start) > 0 {
		it.Seek(string(start))
	} else {
		it.SeekFirst()
	}
	return &YogaDBIterator{
		wrapper: w,
		roTx:    roTx,
		it:      it,
		hasEnd:  end != nil,
		end:     string(end),
	}, nil
}

func (w *YogaDBWrapper) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	if err := w.enterOp(); err != nil {
		return nil, err
	}
	w.allowReads()
	if yogaDBRangeIsEmpty(start, end) {
		w.leaveOp()
		return &YogaDBIterator{empty: true, closed: true, reverse: true}, nil
	}
	roTx, err := w.sess.BeginView()
	if err != nil {
		w.leaveOp()
		return nil, err
	}
	it := roTx.NewIter()
	if end == nil {
		it.SeekLast()
	} else {
		it.Seek(string(end))
		if it.Valid() {
			it.Prev()
		} else {
			it.SeekLast()
		}
	}
	return &YogaDBIterator{
		wrapper: w,
		roTx:    roTx,
		it:      it,
		reverse: true,
		hasEnd:  start != nil,
		end:     string(start),
	}, nil
}

func yogaDBRangeIsEmpty(start, end []byte) bool {
	if end == nil {
		return false
	}
	if len(end) == 0 {
		return true
	}
	return len(start) > 0 && bytes.Compare(start, end) >= 0
}

type yogaDBRangeOp struct {
	start []byte
	end   []byte
}

func cloneYogaDBBound(bound []byte) []byte {
	if bound == nil {
		return nil
	}
	out := make([]byte, len(bound))
	copy(out, bound)
	return out
}

// YogaDBBatch buffers point writes/deletes or native DeleteRange calls.
type YogaDBBatch struct {
	mu       sync.Mutex
	wrapper  *YogaDBWrapper
	db       *yogadb.FlexDB
	sess     *yogadb.SessionPerGoro
	batch    *yogadb.Batch
	noSync   bool
	pointOps int
	ranges   []yogaDBRangeOp
	closed   bool
}

func (b *YogaDBBatch) isUsableLocked() bool {
	return !b.closed && b.batch != nil && (b.wrapper == nil || !b.wrapper.gate.isClosing())
}

func (b *YogaDBBatch) Set(key, value []byte) error {
	if b == nil {
		return errYogaDBClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isUsableLocked() {
		return errYogaDBClosed
	}
	if len(b.ranges) > 0 {
		return errors.New("yogadb: mixing point writes with DeleteRange in one batch is unsupported")
	}
	if err := b.batch.SetBytes(key, value, 0); err != nil {
		return err
	}
	b.pointOps++
	return nil
}

// SetView is Set without copying large VLOG values (>64B): the batch refers
// to value until Commit or Reset returns (see yogadb.Batch.SetBytesView).
func (b *YogaDBBatch) SetView(key, value []byte) error {
	if b == nil {
		return errYogaDBClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isUsableLocked() {
		return errYogaDBClosed
	}
	if len(b.ranges) > 0 {
		return errors.New("yogadb: mixing point writes with DeleteRange in one batch is unsupported")
	}
	if err := b.batch.SetBytesView(key, value, 0); err != nil {
		return err
	}
	b.pointOps++
	return nil
}

func (b *YogaDBBatch) Delete(key []byte) error {
	if b == nil {
		return errYogaDBClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isUsableLocked() {
		return errYogaDBClosed
	}
	if len(b.ranges) > 0 {
		return errors.New("yogadb: mixing point deletes with DeleteRange in one batch is unsupported")
	}
	b.batch.Delete(string(key))
	b.pointOps++
	return nil
}

func (b *YogaDBBatch) DeleteRange(start, end []byte) error {
	if b == nil {
		return errYogaDBClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isUsableLocked() {
		return errYogaDBClosed
	}
	if b.pointOps > 0 {
		return errors.New("yogadb: mixing DeleteRange with point operations in one batch is unsupported")
	}
	b.ranges = append(b.ranges, yogaDBRangeOp{
		start: cloneYogaDBBound(start),
		end:   cloneYogaDBBound(end),
	})
	return nil
}

func (b *YogaDBBatch) Commit() error {
	if b == nil {
		return errYogaDBClosed
	}
	return b.commit(!b.noSync)
}

func (b *YogaDBBatch) CommitSync() error {
	return b.commit(true)
}

func (b *YogaDBBatch) commit(wantSync bool) error {
	if b == nil {
		return errYogaDBClosed
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.wrapper == nil || !b.isUsableLocked() {
		return errYogaDBClosed
	}
	if len(b.ranges) > 0 {
		b.wrapper.allowReads()
		ranges := b.ranges
		b.ranges = nil
		for _, r := range ranges {
			if yogaDBRangeIsEmpty(r.start, r.end) {
				continue
			}
			begKey := string(r.start)
			begInc := len(r.start) > 0
			endKey := string(r.end)
			if _, _, err := b.sess.DeleteRange(true, begKey, endKey, begInc, false); err != nil {
				return err
			}
		}
		if wantSync && b.noSync {
			return b.sess.Sync()
		}
		return nil
	}

	b.pointOps = 0
	if wantSync && b.noSync {
		if _, err := b.batch.Commit(false); err != nil {
			return err
		}
		return b.sess.Sync()
	}
	_, err := b.batch.Commit(wantSync)
	return err
}

// Reset clears queued point writes/deletes and DeleteRange operations so the
// batch wrapper can be reused across commits without Close/NewBatch churn.
func (b *YogaDBBatch) Reset() {
	if b == nil {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if !b.isUsableLocked() {
		return
	}
	clear(b.ranges)
	b.ranges = b.ranges[:0]
	b.pointOps = 0
	b.batch.Reset()
}

func (b *YogaDBBatch) Close() error {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	if b.closed {
		b.mu.Unlock()
		return nil
	}
	b.closed = true
	b.ranges = nil
	b.pointOps = 0
	inner := b.batch
	b.batch = nil
	wrapper := b.wrapper
	if inner != nil {
		inner.Close()
	}
	b.mu.Unlock()
	if wrapper != nil {
		wrapper.leaveOp()
	}
	return nil
}

// YogaDBIterator iterates over a ReadOnlyTx view using GetAnySize so both
// inline (<=64B) and VLOG (>64B) values are materialized transparently.
type YogaDBIterator struct {
	wrapper   *YogaDBWrapper
	roTx      *yogadb.ReadOnlyTx
	it        *yogadb.Iter
	reverse   bool
	hasEnd    bool
	end       string
	empty     bool
	keyBuf    []byte
	lastErr   error
	closed    bool
	closeOnce sync.Once
}

func (i *YogaDBIterator) Valid() bool {
	if i.empty || i.closed || i.lastErr != nil || !i.it.Valid() {
		return false
	}
	if !i.hasEnd {
		return true
	}
	k := i.it.Key()
	if i.reverse {
		return k >= i.end
	}
	return k < i.end
}

func (i *YogaDBIterator) Next() {
	if i.empty || i.closed {
		return
	}
	if i.reverse {
		i.it.Prev()
	} else {
		i.it.Next()
	}
}

func (i *YogaDBIterator) Key() []byte {
	if !i.Valid() {
		return nil
	}
	i.keyBuf = append(i.keyBuf[:0], i.it.Key()...)
	return i.keyBuf
}

func (i *YogaDBIterator) Value() []byte {
	if !i.Valid() {
		return nil
	}
	_, val, _, _, _, err := i.it.GetAnySize()
	if err != nil {
		if i.lastErr == nil {
			i.lastErr = err
		}
		return nil
	}
	if val == nil {
		return []byte{}
	}
	return val
}

func (i *YogaDBIterator) KeyCopy(dst []byte) []byte {
	return append(dst, i.Key()...)
}

func (i *YogaDBIterator) ValueCopy(dst []byte) []byte {
	return append(dst, i.Value()...)
}

func (i *YogaDBIterator) Error() error { return i.lastErr }

func (i *YogaDBIterator) Close() error {
	if i == nil {
		return nil
	}
	i.closeOnce.Do(func() {
		if i.closed {
			return
		}
		i.closed = true
		if i.it != nil {
			i.it.Close()
			i.it = nil
		}
		if i.roTx != nil {
			i.roTx.Close()
			i.roTx = nil
		}
		if i.wrapper != nil {
			i.wrapper.leaveOp()
		}
	})
	return nil
}
