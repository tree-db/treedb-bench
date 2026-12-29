package main

import (
	"errors"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/tree-db/treedb-bench/kvstore"
)

func newLevelDBBatchForTest(t *testing.T, db kvstore.DB) *LevelDBBatch {
	t.Helper()
	batcher, ok := db.(kvstore.Batcher)
	if !ok {
		t.Fatalf("LevelDB wrapper missing Batcher")
	}
	batch, err := batcher.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	lb, ok := batch.(*LevelDBBatch)
	if !ok {
		_ = batch.Close()
		t.Fatalf("NewBatch returned %T, want *LevelDBBatch", batch)
	}
	t.Cleanup(func() { _ = lb.Close() })
	return lb
}

func TestLevelDBBatchPointOpsUseDirectBatchPath(t *testing.T) {
	db, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	batch := newLevelDBBatchForTest(t, db)
	if err := batch.Set([]byte("set"), []byte("value")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := batch.Delete([]byte("delete")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if len(batch.ranges) != 0 {
		t.Fatalf("point-only batch should not buffer range ops, got %+v", batch.ranges)
	}
	if got := batch.batch.Len(); got != 2 {
		t.Fatalf("direct leveldb.Batch len=%d, want 2", got)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	val, err := db.Get([]byte("set"))
	if err != nil {
		t.Fatalf("get set key: %v", err)
	}
	if string(val) != "value" {
		t.Fatalf("set key value=%q want value", val)
	}
}

func TestLevelDBBatchDeleteRangeRangeOnlyAndRejectsMixedOps(t *testing.T) {
	db, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	for _, key := range [][]byte{[]byte("k0"), []byte("k1"), []byte("z0")} {
		if err := db.Set(key, []byte("committed")); err != nil {
			t.Fatalf("seed %q: %v", key, err)
		}
	}

	batch := newLevelDBBatchForTest(t, db)
	if err := batch.DeleteRange([]byte("k"), []byte("l")); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	if err := batch.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	for _, key := range [][]byte{[]byte("k0"), []byte("k1")} {
		if val, err := db.Get(key); !errors.Is(err, leveldb.ErrNotFound) {
			t.Fatalf("%q should be deleted by range, got value=%q err=%v", key, val, err)
		}
	}
	if val, err := db.Get([]byte("z0")); err != nil || string(val) != "committed" {
		t.Fatalf("z0 should survive, value=%q err=%v", val, err)
	}

	pointThenRange := newLevelDBBatchForTest(t, db)
	if err := pointThenRange.Set([]byte("m0"), []byte("point")); err != nil {
		t.Fatalf("Set before mixed range: %v", err)
	}
	if err := pointThenRange.DeleteRange([]byte("m"), []byte("n")); err == nil {
		t.Fatalf("DeleteRange after point op should fail closed")
	}

	rangeThenPoint := newLevelDBBatchForTest(t, db)
	if err := rangeThenPoint.DeleteRange([]byte("m"), []byte("n")); err != nil {
		t.Fatalf("range setup: %v", err)
	}
	if err := rangeThenPoint.Set([]byte("m0"), []byte("point")); err == nil {
		t.Fatalf("Set after DeleteRange should fail closed")
	}
	if err := rangeThenPoint.Delete([]byte("m1")); err == nil {
		t.Fatalf("Delete after DeleteRange should fail closed")
	}
}

func TestLevelDBBatchDeleteRangePreservesEmptyEndBound(t *testing.T) {
	db, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	seed := func(key, value []byte) {
		t.Helper()
		if err := db.Set(key, value); err != nil {
			t.Fatalf("seed %q: %v", key, err)
		}
	}
	assertPresent := func(key []byte) {
		t.Helper()
		val, err := db.Get(key)
		if err != nil {
			t.Fatalf("key %q should be present, got err=%v", key, err)
		}
		if string(val) != string(key)+"-value" {
			t.Fatalf("key %q value=%q", key, val)
		}
	}
	commitRange := func(start, end []byte) {
		t.Helper()
		batcher, ok := db.(kvstore.Batcher)
		if !ok {
			t.Fatalf("LevelDB wrapper missing Batcher")
		}
		batch, err := batcher.NewBatch()
		if err != nil {
			t.Fatalf("NewBatch: %v", err)
		}
		defer func() { _ = batch.Close() }()
		deleter, ok := batch.(kvstore.BatchRangeDeleter)
		if !ok {
			t.Fatalf("LevelDB batch missing BatchRangeDeleter")
		}
		if err := deleter.DeleteRange(start, end); err != nil {
			t.Fatalf("DeleteRange: %v", err)
		}
		if err := batch.Commit(); err != nil {
			t.Fatalf("Commit: %v", err)
		}
	}

	keys := [][]byte{[]byte(""), []byte("a")}
	for _, key := range keys {
		seed(key, append(append([]byte(nil), key...), []byte("-value")...))
	}

	commitRange(nil, []byte{})
	for _, key := range keys {
		assertPresent(key)
	}

	commitRange(nil, nil)
	for _, key := range keys {
		if val, err := db.Get(key); !errors.Is(err, leveldb.ErrNotFound) {
			t.Fatalf("key %q should be deleted by unbounded range, got value=%q err=%v", key, val, err)
		}
	}
}

func TestLevelDBBenchOptions_BlockSizeFlag(t *testing.T) {
	prev := *leveldbBlockSize
	defer func() { *leveldbBlockSize = prev }()

	*leveldbBlockSize = 8 << 10
	opts := leveldbBenchOptions(opt.NoCompression)
	if got := opts.GetBlockSize(); got != 8<<10 {
		t.Fatalf("GetBlockSize()=%d, want %d", got, 8<<10)
	}

	*leveldbBlockSize = -1
	opts = leveldbBenchOptions(opt.NoCompression)
	if got := opts.GetBlockSize(); got != 4096 {
		t.Fatalf("GetBlockSize()=%d, want default %d", got, 4096)
	}
}

func TestLevelDBCheckpointReopenAndCloseFailureLifecycle(t *testing.T) {
	t.Run("reopen_failure_clears_handle_and_allows_cleanup", func(t *testing.T) {
		dir := t.TempDir()
		rawDB, err := NewLevelDB(dir)
		if err != nil {
			t.Fatalf("NewLevelDB: %v", err)
		}
		wrapper := rawDB.(*LevelDBWrapper)
		closeCalls := 0
		reopenErr := errors.New("injected leveldb reopen failure")
		wrapper.closeFn = func(db *leveldb.DB) error {
			closeCalls++
			return db.Close()
		}
		wrapper.openFn = func(string, *opt.Options) (*leveldb.DB, error) {
			return nil, reopenErr
		}

		if err := wrapper.Checkpoint(); !errors.Is(err, reopenErr) {
			t.Fatalf("Checkpoint err=%v, want %v", err, reopenErr)
		}
		if err := wrapper.Checkpoint(); !errors.Is(err, reopenErr) {
			t.Fatalf("subsequent Checkpoint after reopen failure err=%v, want %v", err, reopenErr)
		}
		if closeCalls != 1 {
			t.Fatalf("closeCalls=%d, want 1", closeCalls)
		}

		owner := &processUsageDBOwner{instance: &DBInstance{Name: "leveldb", Wrapper: wrapper, Dir: dir}}
		if err := owner.cleanup(false); err != nil {
			t.Fatalf("cleanup after Checkpoint reopen failure returned secondary error: %v", err)
		}
		if closeCalls != 1 {
			t.Fatalf("cleanup retried Close on closed LevelDB handle: closeCalls=%d", closeCalls)
		}
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected temp dir removed after clean underlying Close + reopen failure, statErr=%v", statErr)
		}
	})

	t.Run("close_failure_not_retried_and_retains_dir", func(t *testing.T) {
		dir := t.TempDir()
		rawDB, err := NewLevelDB(dir)
		if err != nil {
			t.Fatalf("NewLevelDB: %v", err)
		}
		wrapper := rawDB.(*LevelDBWrapper)
		underlying := wrapper.db
		t.Cleanup(func() {
			if underlying != nil {
				_ = underlying.Close()
			}
		})

		closeCalls := 0
		closeErr := errors.New("injected leveldb close failure")
		wrapper.closeFn = func(*leveldb.DB) error {
			closeCalls++
			return closeErr
		}

		if err := wrapper.Checkpoint(); !errors.Is(err, closeErr) {
			t.Fatalf("Checkpoint err=%v, want %v", err, closeErr)
		}
		if err := wrapper.Set([]byte("post-fail"), []byte("v")); !errors.Is(err, closeErr) {
			t.Fatalf("Set after failed Checkpoint close: got %v, want %v", err, closeErr)
		}
		if _, err := wrapper.Get([]byte("post-fail")); !errors.Is(err, closeErr) {
			t.Fatalf("Get after failed Checkpoint close: got %v, want %v", err, closeErr)
		}
		if _, err := wrapper.AcquireReadSnapshot(); !errors.Is(err, closeErr) {
			t.Fatalf("AcquireReadSnapshot after failed Checkpoint close: got %v, want %v", err, closeErr)
		}
		if _, err := wrapper.Iterator(nil, nil); !errors.Is(err, closeErr) {
			t.Fatalf("Iterator after failed Checkpoint close: got %v, want %v", err, closeErr)
		}
		if _, err := wrapper.ReverseIterator(nil, nil); !errors.Is(err, closeErr) {
			t.Fatalf("ReverseIterator after failed Checkpoint close: got %v, want %v", err, closeErr)
		}
		if _, err := wrapper.NewBatch(); !errors.Is(err, closeErr) {
			t.Fatalf("NewBatch after failed Checkpoint close: got %v, want %v", err, closeErr)
		}
		owner := &processUsageDBOwner{instance: &DBInstance{Name: "leveldb", Wrapper: wrapper, Dir: dir}}
		if err := owner.cleanup(false); !errors.Is(err, closeErr) {
			t.Fatalf("cleanup err=%v, want preserved %v", err, closeErr)
		}
		if closeCalls != 1 {
			t.Fatalf("cleanup retried failed Close: closeCalls=%d, want 1", closeCalls)
		}
		if _, statErr := os.Stat(dir); statErr != nil {
			t.Fatalf("expected directory retained when underlying Close failed, statErr=%v", statErr)
		}
	})
}

func TestLevelDBParallelWritesWithPeriodicCheckpoints(t *testing.T) {
	if _, err := runBenchmark(BenchConfig{
		Keys:               128,
		ValueSize:          16,
		BatchSize:          16,
		WriteWorkers:       4,
		CheckpointEveryOps: 16,
		DBsArg:             "leveldb",
		TestsArg:           "random_write_parallel",
		SeedUsed:           1,
	}); err != nil {
		t.Fatalf("LevelDB random_write_parallel with periodic checkpoints failed: %v", err)
	}
}

func TestLevelDBSnapshotAndIteratorHoldersDoNotDeadlockWithCloseOrCheckpoint(t *testing.T) {
	t.Run("snapshot_holder_calls_get_while_checkpoint_waits", func(t *testing.T) {
		rawDB, err := NewLevelDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewLevelDB: %v", err)
		}
		wrapper := rawDB.(*LevelDBWrapper)
		defer func() { _ = wrapper.Close() }()

		if err := wrapper.Set([]byte("k"), []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		snap, err := wrapper.AcquireReadSnapshot()
		if err != nil {
			t.Fatalf("AcquireReadSnapshot: %v", err)
		}

		ckptDone := make(chan error, 1)
		go func() {
			ckptDone <- wrapper.Checkpoint()
		}()

		deadline := time.Now().Add(2 * time.Second)
		for {
			wrapper.stateMu.Lock()
			draining := wrapper.drainingHandles
			wrapper.stateMu.Unlock()
			if draining {
				break
			}
			if !time.Now().Before(deadline) {
				_ = snap.Close()
				t.Fatalf("timed out waiting for Checkpoint to enter drainingHandles")
			}
			time.Sleep(time.Millisecond)
		}

		val, err := wrapper.Get([]byte("k"))
		if err != nil || string(val) != "v" {
			_ = snap.Close()
			t.Fatalf("Get while holding snapshot during Checkpoint drain: val=%q err=%v", val, err)
		}
		if _, err := wrapper.AcquireReadSnapshot(); !errors.Is(err, errLevelDBReopenInProgress) {
			_ = snap.Close()
			t.Fatalf("nested AcquireReadSnapshot during Checkpoint drain: got %v, want %v", err, errLevelDBReopenInProgress)
		}
		if err := snap.Close(); err != nil {
			t.Fatalf("snap.Close: %v", err)
		}

		select {
		case err := <-ckptDone:
			if err != nil {
				t.Fatalf("Checkpoint returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for Checkpoint to finish after snapshot release")
		}

		val, err = wrapper.Get([]byte("k"))
		if err != nil || string(val) != "v" {
			t.Fatalf("post-Checkpoint Get: val=%q err=%v", val, err)
		}
	})

	t.Run("iterator_holder_calls_get_while_close_waits", func(t *testing.T) {
		rawDB, err := NewLevelDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewLevelDB: %v", err)
		}
		wrapper := rawDB.(*LevelDBWrapper)

		if err := wrapper.Set([]byte("k"), []byte("v")); err != nil {
			t.Fatalf("Set: %v", err)
		}
		it, err := wrapper.Iterator(nil, nil)
		if err != nil {
			t.Fatalf("Iterator: %v", err)
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- wrapper.Close()
		}()

		deadline := time.Now().Add(2 * time.Second)
		for {
			wrapper.stateMu.Lock()
			closing := wrapper.closing
			wrapper.stateMu.Unlock()
			if closing {
				break
			}
			if !time.Now().Before(deadline) {
				_ = it.Close()
				t.Fatalf("timed out waiting for Close to mark closing")
			}
			time.Sleep(time.Millisecond)
		}

		if _, err := wrapper.Get([]byte("k")); !errors.Is(err, leveldb.ErrClosed) {
			_ = it.Close()
			t.Fatalf("Get while Close waits for iterator drain: got %v, want %v", err, leveldb.ErrClosed)
		}
		if err := it.Close(); err != nil {
			t.Fatalf("it.Close: %v", err)
		}

		select {
		case err := <-closeDone:
			if err != nil {
				t.Fatalf("Close returned error: %v", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for Close to finish after iterator release")
		}
	})
}

func TestLevelDBHeldIteratorBoundsGuardedCheckpointAndCleanupWithoutClosingHandleOrRemovingDir(t *testing.T) {
	dir, err := os.MkdirTemp("", "leveldb-held-iter-timeout-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	rawDB, err := NewLevelDB(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	wrapper.closeWaitTimeout = 20 * time.Millisecond

	var it kvstore.Iterator
	t.Cleanup(func() {
		if it != nil {
			_ = it.Close()
		}
		_ = wrapper.Close()
		_ = os.RemoveAll(dir)
	})

	if err := wrapper.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}
	if err := wrapper.Set([]byte("k2"), []byte("v2")); err != nil {
		t.Fatalf("Set k2: %v", err)
	}
	it, err = wrapper.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	if !it.Valid() || string(it.Key()) != "k1" || string(it.Value()) != "v1" {
		t.Fatalf("initial iterator state invalid: valid=%v key=%q val=%q", it.Valid(), it.Key(), it.Value())
	}

	guard := newBenchGuard(BenchConfig{MaxWall: 25 * time.Millisecond})
	ckptErr := runDBCheckpointWithGuard(wrapper, guard)
	if ckptErr == nil || !strings.Contains(ckptErr.Error(), "leveldb checkpoint timed out") {
		t.Fatalf("expected guarded LevelDB checkpoint timeout while iterator held, got %v", ckptErr)
	}

	// The held iterator and underlying LevelDB handle must remain open and usable.
	if !it.Valid() || string(it.Key()) != "k1" || string(it.Value()) != "v1" {
		t.Fatalf("held iterator invalidated by timed-out checkpoint: valid=%v key=%q val=%q", it.Valid(), it.Key(), it.Value())
	}
	it.Next()
	if !it.Valid() || string(it.Key()) != "k2" || string(it.Value()) != "v2" {
		t.Fatalf("held iterator Next() failed after timed-out checkpoint: valid=%v key=%q val=%q", it.Valid(), it.Key(), it.Value())
	}

	// Error cleanup with the iterator still open must time out without closing the
	// live handle or deleting the directory.
	owner := &processUsageDBOwner{instance: &DBInstance{Name: "leveldb", Wrapper: wrapper, Dir: dir}}
	cleanupErr := owner.cleanup(false)
	if cleanupErr == nil || !strings.Contains(cleanupErr.Error(), "leveldb close timed out") {
		t.Fatalf("expected bounded cleanup close timeout while iterator held, got %v", cleanupErr)
	}
	if _, statErr := os.Stat(dir); statErr != nil {
		t.Fatalf("expected LevelDB directory retained while held iterator prevented close, statErr=%v", statErr)
	}
	if !it.Valid() || string(it.Key()) != "k2" || string(it.Value()) != "v2" {
		t.Fatalf("held iterator invalidated during timed-out cleanup close: valid=%v key=%q val=%q", it.Valid(), it.Key(), it.Value())
	}

	// Once the caller releases the iterator, synchronous Close completes cleanly.
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close: %v", err)
	}
	it = nil
	if err := wrapper.Close(); err != nil {
		t.Fatalf("synchronous wrapper.Close() after iterator release failed: %v", err)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("RemoveAll after clean Close failed: %v", err)
	}
}

func TestLevelDBStalledReopenOpenFnUnblocksWaitingAndNewOpsAndTracksUntilExit(t *testing.T) {
	dir, err := os.MkdirTemp("", "leveldb-stalled-reopen-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	rawDB, err := NewLevelDB(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	wrapper.closeWaitTimeout = 20 * time.Millisecond

	openEntered := make(chan struct{})
	releaseOpen := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseOpen) })
		_ = wrapper.Close()
		_ = os.RemoveAll(dir)
	})

	wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
		close(openEntered)
		<-releaseOpen
		return leveldb.OpenFile(path, opts)
	}

	if err := wrapper.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}

	ckptDone := make(chan error, 1)
	go func() {
		ckptDone <- wrapper.CheckpointWithTimeout(150 * time.Millisecond)
	}()
	select {
	case <-openEntered:
	case ckptErr := <-ckptDone:
		t.Fatalf("CheckpointWithTimeout returned before entering openFn: %v", ckptErr)
	case <-time.After(3 * time.Second):
		t.Fatalf("timed out waiting for CheckpointWithTimeout to enter openFn")
	}

	// Start a concurrent Set while reopen is still in progress (before timeout).
	waitingSetDone := make(chan error, 1)
	go func() {
		waitingSetDone <- wrapper.Set([]byte("k2"), []byte("v2"))
	}()

	var ckptErr error
	select {
	case ckptErr = <-ckptDone:
		if ckptErr == nil || !strings.Contains(ckptErr.Error(), "leveldb checkpoint timed out") {
			t.Fatalf("expected CheckpointWithTimeout timeout error, got %v", ckptErr)
		}
	case <-time.After(time.Second):
		t.Fatalf("CheckpointWithTimeout hung on blocked openFn")
	}

	// Waiting Set must unblock immediately on checkpoint timeout even though
	// openFn is still blocked.
	select {
	case setErr := <-waitingSetDone:
		if setErr == nil || !strings.Contains(setErr.Error(), "leveldb checkpoint timed out") {
			t.Fatalf("waiting Set err=%v, want checkpoint timeout", setErr)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("waiting Set stayed blocked in enterOp after CheckpointWithTimeout timed out")
	}

	// Newly arriving operations, handles, and batches must also fail promptly
	// while openFn remains blocked and reopenSem remains held.
	if _, getErr := wrapper.Get([]byte("k1")); getErr == nil || !strings.Contains(getErr.Error(), "leveldb checkpoint timed out") {
		t.Fatalf("Get after reopen timeout: got %v, want checkpoint timeout", getErr)
	}
	if _, itErr := wrapper.Iterator(nil, nil); itErr == nil || !strings.Contains(itErr.Error(), "leveldb checkpoint timed out") {
		t.Fatalf("Iterator after reopen timeout: got %v, want checkpoint timeout", itErr)
	}
	if _, batchErr := wrapper.NewBatch(); batchErr == nil || !strings.Contains(batchErr.Error(), "leveldb checkpoint timed out") {
		t.Fatalf("NewBatch after reopen timeout: got %v, want checkpoint timeout", batchErr)
	}

	// Bounded cleanup must wait on reopenSem, time out while openFn is still
	// active, and retain the directory.
	owner := &processUsageDBOwner{instance: &DBInstance{Name: "leveldb", Wrapper: wrapper, Dir: dir}}
	cleanupErr := owner.cleanup(false)
	if cleanupErr == nil || !strings.Contains(cleanupErr.Error(), "leveldb close timed out") {
		t.Fatalf("cleanup while openFn still blocked: got %v, want leveldb close timed out", cleanupErr)
	}
	if _, statErr := os.Stat(dir); statErr != nil {
		t.Fatalf("expected directory retained while background openFn remained active, statErr=%v", statErr)
	}

	// Unblocking openFn must discard/close the late handle cleanly and allow Close().
	releaseOnce.Do(func() { close(releaseOpen) })
	if closeErr := wrapper.Close(); closeErr != nil {
		t.Fatalf("synchronous Close after releasing openFn failed: %v", closeErr)
	}
	if err := os.RemoveAll(dir); err != nil {
		t.Fatalf("RemoveAll after clean Close failed: %v", err)
	}
}

func TestLevelDBCloseDuringActiveOpDrainAbortsPendingCheckpointWithoutReopen(t *testing.T) {
	rawDB, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)

	var openCalls atomic.Int32
	wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
		openCalls.Add(1)
		return leveldb.OpenFile(path, opts)
	}

	// Simulate an active point operation holding enterOp while Checkpoint enters
	// the activeOps drain wait.
	if _, err := wrapper.enterOp(); err != nil {
		t.Fatalf("enterOp: %v", err)
	}
	opReleased := false
	defer func() {
		if !opReleased {
			wrapper.leaveOp()
		}
		_ = wrapper.Close()
	}()

	ckptDone := make(chan error, 1)
	go func() {
		ckptDone <- wrapper.Checkpoint()
	}()

	deadline := time.Now().Add(2 * time.Second)
	for {
		wrapper.stateMu.Lock()
		reopening := wrapper.reopening
		wrapper.stateMu.Unlock()
		if reopening {
			break
		}
		if !time.Now().Before(deadline) {
			t.Fatalf("timed out waiting for Checkpoint to enter reopening activeOps drain")
		}
		time.Sleep(time.Millisecond)
	}

	// Start Close() while the point operation is still active: Checkpoint must
	// wake immediately and abort with leveldb.ErrClosed without waiting for
	// activeOps or calling OpenFile.
	closeDone := make(chan error, 1)
	go func() {
		closeDone <- wrapper.Close()
	}()

	select {
	case ckptErr := <-ckptDone:
		if !errors.Is(ckptErr, leveldb.ErrClosed) {
			t.Fatalf("Checkpoint err=%v, want %v", ckptErr, leveldb.ErrClosed)
		}
	case <-time.After(time.Second):
		t.Fatalf("Checkpoint failed to abort promptly when Close started during activeOps drain")
	}

	opReleased = true
	wrapper.leaveOp()

	select {
	case closeErr := <-closeDone:
		if closeErr != nil {
			t.Fatalf("Close err=%v, want nil", closeErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for Close to finish after activeOp release")
	}

	if got := openCalls.Load(); got != 0 {
		t.Fatalf("openFn called %d times after Close started, want 0", got)
	}
}

func TestLevelDBConcurrentCloseRacingWithReopenPublicationNeverLeaksHandle(t *testing.T) {
	t.Run("discard_unpublished_handle_when_close_starts_during_open", func(t *testing.T) {
		dir := t.TempDir()
		rawDB, err := NewLevelDB(dir)
		if err != nil {
			t.Fatalf("NewLevelDB: %v", err)
		}
		wrapper := rawDB.(*LevelDBWrapper)

		var openHandles atomic.Int32
		openHandles.Store(1) // initial handle from NewLevelDB

		openEntered := make(chan struct{})
		releaseOpen := make(chan struct{})
		var releaseOnce sync.Once
		defer func() { releaseOnce.Do(func() { close(releaseOpen) }) }()

		wrapper.closeFn = func(db *leveldb.DB) error {
			err := db.Close()
			if err == nil {
				openHandles.Add(-1)
			}
			return err
		}
		wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
			db, openErr := leveldb.OpenFile(path, opts)
			if openErr == nil {
				openHandles.Add(1)
			}
			close(openEntered)
			<-releaseOpen
			return db, openErr
		}

		ckptDone := make(chan error, 1)
		go func() {
			ckptDone <- wrapper.CheckpointWithTimeout(5 * time.Second)
		}()
		select {
		case <-openEntered:
		case ckptErr := <-ckptDone:
			t.Fatalf("CheckpointWithTimeout returned before openFn entered: %v", ckptErr)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for openFn")
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- wrapper.Close()
		}()

		waitDeadline := time.Now().Add(3 * time.Second)
		for {
			wrapper.stateMu.Lock()
			closing := wrapper.closing
			wrapper.stateMu.Unlock()
			if closing {
				break
			}
			if time.Now().After(waitDeadline) {
				t.Fatalf("timed out waiting for Close() to set closing under stateMu")
			}
			time.Sleep(time.Millisecond)
		}

		releaseOnce.Do(func() { close(releaseOpen) })

		if closeErr := <-closeDone; closeErr != nil {
			t.Fatalf("Close() failed: %v", closeErr)
		}
		if ckptErr := <-ckptDone; !errors.Is(ckptErr, leveldb.ErrClosed) {
			t.Fatalf("CheckpointWithTimeout err=%v, want leveldb.ErrClosed", ckptErr)
		}
		if rem := openHandles.Load(); rem != 0 {
			t.Fatalf("leaked %d open LevelDB handle(s) on unpublished-handle discard path", rem)
		}
	})

	t.Run("close_after_reopen_publishes_new_handle", func(t *testing.T) {
		dir := t.TempDir()
		rawDB, err := NewLevelDB(dir)
		if err != nil {
			t.Fatalf("NewLevelDB: %v", err)
		}
		wrapper := rawDB.(*LevelDBWrapper)

		var openHandles atomic.Int32
		openHandles.Store(1)

		published := make(chan struct{})
		releaseHook := make(chan struct{})
		var releaseOnce sync.Once
		defer func() { releaseOnce.Do(func() { close(releaseHook) }) }()

		wrapper.closeFn = func(db *leveldb.DB) error {
			err := db.Close()
			if err == nil {
				openHandles.Add(-1)
			}
			return err
		}
		wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
			db, openErr := leveldb.OpenFile(path, opts)
			if openErr == nil {
				openHandles.Add(1)
			}
			return db, openErr
		}
		var hookOnce sync.Once
		wrapper.afterReopenReleaseHook = func() {
			hookOnce.Do(func() {
				close(published)
				<-releaseHook
			})
		}

		ckptDone := make(chan error, 1)
		go func() {
			ckptDone <- wrapper.CheckpointWithTimeout(5 * time.Second)
		}()
		select {
		case <-published:
		case ckptErr := <-ckptDone:
			t.Fatalf("CheckpointWithTimeout returned before afterReopenReleaseHook: %v", ckptErr)
		case <-time.After(5 * time.Second):
			t.Fatalf("timed out waiting for afterReopenReleaseHook")
		}

		if closeErr := wrapper.Close(); closeErr != nil {
			t.Fatalf("Close() after reopen publication failed: %v", closeErr)
		}
		releaseOnce.Do(func() { close(releaseHook) })
		if ckptErr := <-ckptDone; ckptErr != nil {
			t.Fatalf("CheckpointWithTimeout after publication err=%v, want nil", ckptErr)
		}
		if rem := openHandles.Load(); rem != 0 {
			t.Fatalf("leaked %d open LevelDB handle(s) on publish-first Close path", rem)
		}
	})
}

func TestLevelDBCloseWakesCheckpointsQueuedBehindReopenSem(t *testing.T) {
	rawDB, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	if err := wrapper.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	// Hold a live iterator so Close() acquires reopenSem and blocks waiting for
	// activeHandles to drain.
	it, err := wrapper.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	itClosed := false
	defer func() {
		if !itClosed {
			_ = it.Close()
		}
		_ = wrapper.Close()
	}()

	closeDone := make(chan error, 1)
	go func() {
		closeDone <- wrapper.Close()
	}()

	// Wait until Close() has acquired reopenSem (len(sem) == 1) while draining it.
	sem := wrapper.getReopenSem()
	waitDeadline := time.Now().Add(2 * time.Second)
	for len(sem) == 0 {
		if !time.Now().Before(waitDeadline) {
			t.Fatalf("timed out waiting for Close() to acquire reopenSem")
		}
		time.Sleep(time.Millisecond)
	}

	// Both untimed Checkpoint() and timed CheckpointWithTimeout() queued behind
	// reopenSem must observe shutdown promptly and return leveldb.ErrClosed
	// rather than blocking until iterator release or reporting a timeout.
	untimedDone := make(chan error, 1)
	go func() {
		untimedDone <- wrapper.Checkpoint()
	}()
	select {
	case err := <-untimedDone:
		if !errors.Is(err, leveldb.ErrClosed) {
			t.Fatalf("untimed Checkpoint queued behind Close: got %v, want %v", err, leveldb.ErrClosed)
		}
	case <-time.After(500 * time.Millisecond):
		t.Fatalf("untimed Checkpoint stayed blocked behind Close holding reopenSem")
	}

	timedErr := wrapper.CheckpointWithTimeout(500 * time.Millisecond)
	if !errors.Is(timedErr, leveldb.ErrClosed) {
		t.Fatalf("CheckpointWithTimeout queued behind Close: got %v, want %v", timedErr, leveldb.ErrClosed)
	}

	itClosed = true
	if err := it.Close(); err != nil {
		t.Fatalf("it.Close(): %v", err)
	}
	select {
	case err := <-closeDone:
		if err != nil {
			t.Fatalf("Close(): %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("Close() did not complete after iterator release")
	}
}

func TestLevelDBDelayedCheckpointTimerDoesNotAbortSubsequentReopen(t *testing.T) {
	rawDB, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	defer func() { _ = wrapper.Close() }()

	if err := wrapper.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}

	var openCall atomic.Int32
	reopen1ReleasedSem := make(chan struct{})
	allowSendRes1 := make(chan struct{})
	open2Entered := make(chan struct{})
	releaseOpen2 := make(chan struct{})
	var releaseOpen2Once sync.Once
	defer func() { releaseOpen2Once.Do(func() { close(releaseOpen2) }) }()

	ckpt2Done := make(chan error, 1)

	wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
		n := openCall.Add(1)
		if n == 2 {
			close(open2Entered)
			<-releaseOpen2
		}
		return leveldb.OpenFile(path, opts)
	}

	var hookOnce sync.Once
	wrapper.afterReopenReleaseHook = func() {
		hookOnce.Do(func() {
			close(reopen1ReleasedSem)
			<-allowSendRes1
		})
	}

	var timerOnce sync.Once
	wrapper.onCheckpointTimerFired = func() {
		timerOnce.Do(func() {
			<-reopen1ReleasedSem
			close(allowSendRes1)
			go func() {
				ckpt2Done <- wrapper.CheckpointWithTimeout(5 * time.Second)
			}()
			select {
			case <-open2Entered:
			case err := <-ckpt2Done:
				t.Errorf("second CheckpointWithTimeout exited before open2Entered: %v", err)
			case <-time.After(5 * time.Second):
				t.Errorf("timed out waiting for second CheckpointWithTimeout to enter openFn")
			}
		})
	}

	if err := wrapper.CheckpointWithTimeout(1500 * time.Millisecond); err != nil {
		t.Fatalf("first CheckpointWithTimeout (already completed before timer handler): got %v, want nil", err)
	}

	releaseOpen2Once.Do(func() { close(releaseOpen2) })
	select {
	case err := <-ckpt2Done:
		if err != nil {
			t.Fatalf("second CheckpointWithTimeout aborted by stale timer: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("timed out waiting for second CheckpointWithTimeout to finish")
	}

	val, err := wrapper.Get([]byte("k1"))
	if err != nil || string(val) != "v1" {
		t.Fatalf("Get(k1) after second checkpoint = (%q, %v), want (\"v1\", nil)", val, err)
	}
}

func TestLevelDBReopenTimeoutWakesQueuedAndSubsequentCheckpointsWhileSemHeld(t *testing.T) {
	dir, err := os.MkdirTemp("", "leveldb-reopen-abort-wake-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	rawDB, err := NewLevelDB(dir)
	if err != nil {
		_ = os.RemoveAll(dir)
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	wrapper.closeWaitTimeout = 25 * time.Millisecond

	openEntered := make(chan struct{})
	releaseOpen := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
		enterOnce.Do(func() { close(openEntered) })
		<-releaseOpen
		return leveldb.OpenFile(path, opts)
	}
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseOpen) })
		_ = wrapper.Close()
		_ = os.RemoveAll(dir)
	})

	ckpt1Done := make(chan error, 1)
	go func() {
		ckpt1Done <- wrapper.CheckpointWithTimeout(40 * time.Millisecond)
	}()
	select {
	case <-openEntered:
	case err := <-ckpt1Done:
		t.Fatalf("first checkpoint exited before openFn blocked: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for first checkpoint to enter openFn")
	}

	// Queue both an untimed Checkpoint() and a long-deadline CheckpointWithTimeout
	// behind reopenSem before ckpt1 times out.
	queuedUntimed := make(chan error, 1)
	go func() {
		queuedUntimed <- wrapper.Checkpoint()
	}()
	queuedBounded := make(chan error, 1)
	go func() {
		queuedBounded <- wrapper.CheckpointWithTimeout(5 * time.Second)
	}()
	time.Sleep(10 * time.Millisecond)

	var latchedErr error
	select {
	case latchedErr = <-ckpt1Done:
		if latchedErr == nil || !strings.Contains(latchedErr.Error(), "leveldb checkpoint timed out") {
			t.Fatalf("first checkpoint err=%v, want leveldb checkpoint timed out", latchedErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("first checkpoint did not time out promptly")
	}

	// Both queued callers must wake immediately with the latched reopen-timeout
	// error while openFn is still blocked holding reopenSem.
	for label, ch := range map[string]chan error{"untimed": queuedUntimed, "bounded_5s": queuedBounded} {
		select {
		case err := <-ch:
			if err == nil || err.Error() != latchedErr.Error() {
				t.Fatalf("queued %s checkpoint err=%v, want %v", label, err, latchedErr)
			}
		case <-time.After(500 * time.Millisecond):
			t.Fatalf("queued %s checkpoint failed to wake promptly on reopen timeout", label)
		}
	}

	// Newly arriving unbounded and bounded checkpoints must also return the
	// latched error immediately while reopenSem remains held.
	start := time.Now()
	if err := wrapper.Checkpoint(); err == nil || err.Error() != latchedErr.Error() {
		t.Fatalf("subsequent untimed Checkpoint err=%v, want %v", err, latchedErr)
	}
	if err := wrapper.CheckpointWithTimeout(5 * time.Second); err == nil || err.Error() != latchedErr.Error() {
		t.Fatalf("subsequent bounded CheckpointWithTimeout err=%v, want %v", err, latchedErr)
	}
	if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
		t.Fatalf("subsequent checkpoints took %s, want immediate latched error", elapsed)
	}

	// reopenSem must still be held by the stalled openFn worker so bounded Close
	// cannot race the native handle.
	if closeErr := wrapper.CloseWithTimeout(25 * time.Millisecond); closeErr == nil || !strings.Contains(closeErr.Error(), "leveldb close timed out") {
		t.Fatalf("CloseWithTimeout while openFn still holds reopenSem: got %v, want close timed out", closeErr)
	}

	releaseOnce.Do(func() { close(releaseOpen) })
	if closeErr := wrapper.Close(); closeErr != nil {
		t.Fatalf("synchronous Close after releasing openFn: %v", closeErr)
	}
}

func TestLevelDBPreStartCheckpointTimeoutPreservesOldHandleWithoutLatchingError(t *testing.T) {
	rawDB, err := NewLevelDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	defer func() { _ = wrapper.Close() }()

	if err := wrapper.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}

	hookEntered := make(chan struct{})
	releaseStart := make(chan struct{})
	var releaseOnce sync.Once
	defer func() { releaseOnce.Do(func() { close(releaseStart) }) }()

	var openCalls atomic.Int32
	wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
		openCalls.Add(1)
		return leveldb.OpenFile(path, opts)
	}
	wrapper.beforeReopenStartHook = func() {
		close(hookEntered)
		<-releaseStart
	}

	ckptDone := make(chan error, 1)
	go func() {
		ckptDone <- wrapper.CheckpointWithTimeout(50 * time.Millisecond)
	}()
	select {
	case <-hookEntered:
	case ckptErr := <-ckptDone:
		t.Fatalf("CheckpointWithTimeout returned before entering beforeReopenStartHook: %v", ckptErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for beforeReopenStartHook entry")
	}
	select {
	case ckptErr := <-ckptDone:
		if ckptErr == nil || !strings.Contains(ckptErr.Error(), "leveldb checkpoint timed out") {
			t.Fatalf("CheckpointWithTimeout err=%v, want checkpoint timeout", ckptErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for LevelDB pre-start CheckpointWithTimeout timeout")
	}

	// Even before the delayed worker wakes up, the timer must have restored
	// oldDB and released reopenSem without latching reopenTimedOut.
	got, err := wrapper.Get([]byte("k1"))
	if err != nil || string(got) != "v1" {
		t.Fatalf("Get(k1) after pre-start timeout = (%q, %v), want (\"v1\", nil)", got, err)
	}

	releaseOnce.Do(func() { close(releaseStart) })
	wrapper.beforeReopenStartHook = nil
	if err := wrapper.CheckpointWithTimeout(5 * time.Second); err != nil {
		t.Fatalf("subsequent CheckpointWithTimeout after pre-start cancel: %v", err)
	}
	if openCalls.Load() != 1 {
		t.Fatalf("openFn calls=%d, want 1 (only the subsequent checkpoint)", openCalls.Load())
	}
}

func TestLevelDBCheckpointReopenReusesCapturedInitialOptions(t *testing.T) {
	origBlockSize := *leveldbBlockSize
	origCacheMB := *leveldbCacheMB
	origHandles := *leveldbHandles
	t.Cleanup(func() {
		*leveldbBlockSize = origBlockSize
		*leveldbCacheMB = origCacheMB
		*leveldbHandles = origHandles
	})

	*leveldbBlockSize = 8192
	*leveldbCacheMB = 64
	*leveldbHandles = 128

	factory, err := GetDBFactory("leveldb")
	if err != nil {
		t.Fatalf("GetDBFactory(leveldb): %v", err)
	}
	openFn, err := prepareDBOpen("leveldb", t.TempDir(), factory)
	if err != nil {
		t.Fatalf("prepareDBOpen(leveldb): %v", err)
	}

	// Mutate flags before openFn() executes and before Checkpoint() reopens.
	*leveldbBlockSize = 16384
	*leveldbCacheMB = 256
	*leveldbHandles = 512

	rawDB, err := openFn()
	if err != nil {
		t.Fatalf("openFn: %v", err)
	}
	lw, ok := rawDB.(*LevelDBWrapper)
	if !ok {
		_ = rawDB.Close()
		t.Fatalf("openFn returned %T, want *LevelDBWrapper", rawDB)
	}
	t.Cleanup(func() { _ = lw.Close() })

	var reopenedBlockSize, reopenedHandles, reopenedCache int
	origOpenFn := lw.openFn
	lw.openFn = func(dir string, opts *opt.Options) (*leveldb.DB, error) {
		reopenedBlockSize = opts.BlockSize
		reopenedHandles = opts.OpenFilesCacheCapacity
		reopenedCache = opts.BlockCacheCapacity
		// Mutate the passed copy to ensure subsequent reopens stay isolated.
		opts.BlockSize = 32768
		if origOpenFn != nil {
			return origOpenFn(dir, opts)
		}
		return leveldb.OpenFile(dir, opts)
	}
	if err := lw.Checkpoint(); err != nil {
		t.Fatalf("lw.Checkpoint: %v", err)
	}
	if reopenedBlockSize != 8192 || reopenedHandles != 128 || reopenedCache != 32*1024*1024 {
		t.Fatalf("reopen opts=(BlockSize=%d, Handles=%d, BlockCache=%d), want (8192, 128, %d)",
			reopenedBlockSize, reopenedHandles, reopenedCache, 32*1024*1024)
	}
	if err := lw.Checkpoint(); err != nil {
		t.Fatalf("second lw.Checkpoint: %v", err)
	}
	if reopenedBlockSize != 8192 {
		t.Fatalf("second reopen BlockSize=%d after caller mutated reopen opts copy, want 8192", reopenedBlockSize)
	}
}

func TestLevelDBEnterHandleReturnsTransientReopenErrorWhileDBCleared(t *testing.T) {
	dir := t.TempDir()
	rawDB, err := NewLevelDB(dir)
	if err != nil {
		t.Fatalf("NewLevelDB: %v", err)
	}
	wrapper := rawDB.(*LevelDBWrapper)
	t.Cleanup(func() { _ = wrapper.Close() })

	if err := wrapper.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}

	reopenPaused := make(chan struct{})
	releaseReopen := make(chan struct{})
	var pauseOnce sync.Once
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseReopen) })
	})

	wrapper.openFn = func(path string, opts *opt.Options) (*leveldb.DB, error) {
		pauseOnce.Do(func() { close(reopenPaused) })
		<-releaseReopen
		return leveldb.OpenFile(path, opts)
	}

	ckptErrCh := make(chan error, 1)
	go func() {
		ckptErrCh <- wrapper.Checkpoint()
	}()

	select {
	case <-reopenPaused:
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for LevelDB checkpoint reopen pause")
	}

	wrapper.stateMu.Lock()
	dbCleared := wrapper.db == nil
	reopening := wrapper.reopening
	wrapper.stateMu.Unlock()
	if !dbCleared || !reopening {
		t.Fatalf("unexpected state during reopen pause: dbCleared=%v reopening=%v, want true/true", dbCleared, reopening)
	}

	if snap, err := wrapper.AcquireReadSnapshot(); !errors.Is(err, errLevelDBReopenInProgress) {
		if snap != nil {
			_ = snap.Close()
		}
		t.Fatalf("AcquireReadSnapshot while l.db==nil && reopening: err=%v, want errLevelDBReopenInProgress", err)
	}
	if it, err := wrapper.Iterator(nil, nil); !errors.Is(err, errLevelDBReopenInProgress) {
		if it != nil {
			_ = it.Close()
		}
		t.Fatalf("Iterator while l.db==nil && reopening: err=%v, want errLevelDBReopenInProgress", err)
	}
	if it, err := wrapper.ReverseIterator(nil, nil); !errors.Is(err, errLevelDBReopenInProgress) {
		if it != nil {
			_ = it.Close()
		}
		t.Fatalf("ReverseIterator while l.db==nil && reopening: err=%v, want errLevelDBReopenInProgress", err)
	}

	releaseOnce.Do(func() { close(releaseReopen) })
	select {
	case err := <-ckptErrCh:
		if err != nil {
			t.Fatalf("Checkpoint: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for LevelDB Checkpoint completion")
	}

	snap, err := wrapper.AcquireReadSnapshot()
	if err != nil {
		t.Fatalf("AcquireReadSnapshot after reopen: %v", err)
	}
	defer func() { _ = snap.Close() }()
	got, err := snap.Get([]byte("k1"))
	if err != nil || string(got) != "v1" {
		t.Fatalf("snapshot Get(k1) after reopen = (%q, %v), want (\"v1\", nil)", got, err)
	}
}
