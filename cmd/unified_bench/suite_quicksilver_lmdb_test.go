//go:build lmdb

package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/tree-db/treedb-bench/kvstore"
)

func TestQuicksilverLMDB(t *testing.T) {
	c := quicksilverSmokeConfig()
	c.Workers = 126 // LMDB default reader limit; one live read transaction per worker.
	c.Reads = 253
	raw, err := runQuicksilverSuite(BenchConfig{DBsArg: "lmdb"}, c, "")
	if err != nil {
		t.Fatal(err)
	}
	var reports []quicksilverResult
	if err := json.Unmarshal([]byte(raw), &reports); err != nil {
		t.Fatal(err)
	}
	if len(reports) != 1 || reports[0].VerifiedKeys != c.Keys {
		t.Fatalf("incomplete proof: %+v", reports)
	}
}

func TestQuicksilverLMDBSnapshotOwned(t *testing.T) {
	db, err := NewLMDB(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if err = db.Set([]byte("key"), []byte("value")); err != nil {
		t.Fatal(err)
	}
	snap, err := db.(kvstore.ReadSnapshotter).AcquireReadSnapshot()
	if err != nil {
		t.Fatal(err)
	}
	v, err := snap.Get([]byte("key"))
	if err != nil {
		t.Fatal(err)
	}
	v[0] = 'X'
	again, err := snap.Get([]byte("key"))
	if err != nil || string(again) != "value" {
		t.Fatalf("snapshot borrowed bytes: %q/%v", again, err)
	}
	if err = snap.Close(); err != nil {
		t.Fatal(err)
	}
	if string(again) != "value" {
		t.Fatal("owned value changed after close")
	}
}

func TestQuicksilverLMDBRejectsReaderOverflowBeforeOpen(t *testing.T) {
	original := dbFactories
	t.Cleanup(func() { dbFactories = original })
	calls := 0
	dbFactories = make(map[string]DBFactory, len(original))
	for name := range original {
		dbFactories[name] = func(string) (kvstore.DB, error) { calls++; return nil, errors.New("unexpected engine open") }
	}
	for _, workers := range []int{127, 1024} {
		for _, batch := range []int{1, 64} {
			for _, selection := range []string{"lmdb", "treedb,lmdb"} {
				c := quicksilverSmokeConfig()
				c.Workers, c.ReadBatch = workers, batch
				_, err := runQuicksilverSuite(BenchConfig{DBsArg: selection}, c, "")
				if err == nil || !strings.Contains(err.Error(), "LMDB supports at most 126 read workers") || calls != 0 {
					t.Fatalf("selection=%s workers=%d readBatch=%d opened=%d: %v", selection, workers, batch, calls, err)
				}
			}
		}
	}
}

func TestQuicksilverRealisticLMDB(t *testing.T) {
	c := quicksilverRealisticSmokeConfig()
	r, err := runQuicksilverEngine(BenchConfig{}, c, "lmdb", NewLMDB, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if r.VerifiedKeys != c.Keys-r.Mutations.Deletes+r.Mutations.Inserts || r.Config.CommitMode != "ordinary" {
		t.Fatalf("incomplete native proof: %+v", r)
	}
}

func TestLMDBBatchConcurrentCloseDuringCommitAndDoubleClose(t *testing.T) {
	for iter := 0; iter < 16; iter++ {
		raw, err := NewLMDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewLMDB: %v", err)
		}
		w := raw.(*LMDBWrapper)
		batchReady := make(chan kvstore.Batch, 1)
		startFinalize := make(chan struct{})
		finalized := make(chan struct{})
		writerErrCh := make(chan error, 1)
		doCommit := iter%2 == 0

		// Pin one OS thread for LMDB write-transaction creation, staging, and
		// native Commit or Abort so no foreign thread finalizes the C transaction.
		go func() {
			runtime.LockOSThread()
			defer runtime.UnlockOSThread()
			b, bErr := w.NewBatch()
			if bErr != nil {
				writerErrCh <- bErr
				close(batchReady)
				close(finalized)
				return
			}
			if sErr := b.Set([]byte("k1"), []byte("v1")); sErr != nil {
				_ = b.Close()
				writerErrCh <- sErr
				close(batchReady)
				close(finalized)
				return
			}
			batchReady <- b
			<-startFinalize
			if doCommit {
				writerErrCh <- b.Commit()
			} else {
				writerErrCh <- b.Close()
			}
			close(finalized)
		}()

		b := <-batchReady
		if b == nil {
			_ = w.Close()
			t.Fatalf("pinned writer setup failed: %v", <-writerErrCh)
		}

		// Race wrapper Close against the pinned writer's transaction finalization,
		// and exercise concurrent repeated batch Close / post-finalize Commit.
		dbCloseErrCh := make(chan error, 1)
		go func() {
			dbCloseErrCh <- w.Close()
		}()
		close(startFinalize)
		<-finalized
		if wErr := <-writerErrCh; wErr != nil {
			_ = <-dbCloseErrCh
			t.Fatalf("pinned batch finalize (commit=%v): %v", doCommit, wErr)
		}

		var wg sync.WaitGroup
		wg.Add(3)
		go func() {
			defer wg.Done()
			_ = b.Close()
		}()
		go func() {
			defer wg.Done()
			_ = b.Close()
		}()
		go func() {
			defer wg.Done()
			_ = b.Commit()
		}()
		wg.Wait()

		if cErr := <-dbCloseErrCh; cErr != nil {
			t.Fatalf("LMDB Close: %v", cErr)
		}
	}
}

func TestLMDBBatchRejectsCrossGoroutineStagingAndFinalizeWhileOpen(t *testing.T) {
	raw, err := NewLMDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLMDB: %v", err)
	}
	w := raw.(*LMDBWrapper)
	defer func() { _ = w.Close() }()

	if err := w.Set([]byte("preexisting"), []byte("v_pre")); err != nil {
		t.Fatalf("seed Set: %v", err)
	}

	batchCh := make(chan kvstore.Batch, 1)
	allowCommit := make(chan struct{})
	ownerErrCh := make(chan error, 1)
	go func() {
		b, bErr := w.NewBatch()
		if bErr != nil {
			ownerErrCh <- bErr
			close(batchCh)
			return
		}
		if sErr := b.Set([]byte("owner"), []byte("v_owner")); sErr != nil {
			_ = b.Close()
			ownerErrCh <- sErr
			close(batchCh)
			return
		}
		batchCh <- b
		<-allowCommit
		ownerErrCh <- b.Commit()
	}()

	b := <-batchCh
	if b == nil {
		t.Fatalf("owner NewBatch/Set failed: %v", <-ownerErrCh)
	}

	// Attempt Set, Delete, Commit, and Close from a different goroutine while
	// the owner keeps the batch open on its pinned OS thread.
	foreignErrs := make(chan [4]error, 1)
	go func() {
		var errs [4]error
		errs[0] = b.Set([]byte("foreign"), []byte("v_foreign"))
		errs[1] = b.Delete([]byte("preexisting"))
		errs[2] = b.Commit()
		errs[3] = b.Close()
		foreignErrs <- errs
	}()

	errs := <-foreignErrs
	for idx, op := range []string{"Set", "Delete", "Commit", "Close"} {
		if !errors.Is(errs[idx], errLMDBBatchThreadMismatch) {
			close(allowCommit)
			_ = <-ownerErrCh
			t.Fatalf("foreign goroutine %s err=%v, want %v", op, errs[idx], errLMDBBatchThreadMismatch)
		}
	}

	close(allowCommit)
	if oErr := <-ownerErrCh; oErr != nil {
		t.Fatalf("owner Commit after rejected foreign ops: %v", oErr)
	}

	gotOwner, err := w.Get([]byte("owner"))
	if err != nil || string(gotOwner) != "v_owner" {
		t.Fatalf("Get(owner)=(%q, %v), want (\"v_owner\", nil)", gotOwner, err)
	}
	gotPre, err := w.Get([]byte("preexisting"))
	if err != nil || string(gotPre) != "v_pre" {
		t.Fatalf("Get(preexisting)=(%q, %v), want (\"v_pre\", nil)", gotPre, err)
	}
	gotForeign, err := w.Get([]byte("foreign"))
	if err != nil || gotForeign != nil {
		t.Fatalf("Get(foreign)=(%q, %v), want (nil, nil)", gotForeign, err)
	}
}

func TestLMDBScopedBatchValidatesOncePerBatchAndRejectsEscapedOps(t *testing.T) {
	origTIDFn := lmdbCurrentOSThreadIDFn
	var tidCalls atomic.Int64
	lmdbCurrentOSThreadIDFn = func() uint64 {
		tidCalls.Add(1)
		return origTIDFn()
	}
	t.Cleanup(func() { lmdbCurrentOSThreadIDFn = origTIDFn })

	raw, err := NewLMDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewLMDB: %v", err)
	}
	w := raw.(*LMDBWrapper)
	t.Cleanup(func() { _ = w.Close() })

	if err := w.Set([]byte("delete_me"), []byte("old")); err != nil {
		t.Fatalf("seed delete_me: %v", err)
	}

	tidCalls.Store(0)
	var escaped scopedBatchOps
	const mutations = 64
	if err := w.runScopedBatch(false, func(ops scopedBatchOps) error {
		escaped = ops
		for i := 0; i < mutations; i++ {
			k := []byte(fmt.Sprintf("k_%03d", i))
			v := []byte(fmt.Sprintf("v_%03d", i))
			if err := ops.set(k, v); err != nil {
				return err
			}
		}
		return ops.del([]byte("delete_me"))
	}); err != nil {
		t.Fatalf("runScopedBatch: %v", err)
	}
	// Ownership is checked only at batch boundaries (entry + pre-commit), not per mutation.
	if got := tidCalls.Load(); got > 2 {
		t.Fatalf("lmdbCurrentOSThreadID calls for %d scoped mutations = %d, want <= 2", mutations+1, got)
	}

	// Escaped closures must fail closed once the scope exits.
	if err := escaped.set([]byte("escaped"), []byte("bad")); !errors.Is(err, errLMDBClosed) {
		t.Fatalf("escaped set err=%v, want %v", err, errLMDBClosed)
	}
	if err := escaped.del([]byte("k_000")); !errors.Is(err, errLMDBClosed) {
		t.Fatalf("escaped del err=%v, want %v", err, errLMDBClosed)
	}

	got0, err := w.Get([]byte("k_000"))
	if err != nil || string(got0) != "v_000" {
		t.Fatalf("Get(k_000)=(%q, %v), want (\"v_000\", nil)", got0, err)
	}
	gotDel, err := w.Get([]byte("delete_me"))
	if err != nil || gotDel != nil {
		t.Fatalf("Get(delete_me)=(%q, %v), want (nil, nil)", gotDel, err)
	}

	// Callback errors abort the transaction without persisting staged writes.
	sentinel := errors.New("abort scoped batch")
	if err := w.runScopedBatch(false, func(ops scopedBatchOps) error {
		if err := ops.set([]byte("aborted"), []byte("nope")); err != nil {
			return err
		}
		return sentinel
	}); !errors.Is(err, sentinel) {
		t.Fatalf("aborted runScopedBatch err=%v, want %v", err, sentinel)
	}
	if gotAborted, err := w.Get([]byte("aborted")); err != nil || gotAborted != nil {
		t.Fatalf("Get(aborted)=(%q, %v), want (nil, nil)", gotAborted, err)
	}

	// Timed batch workloads on LMDB use runScopedBatch so thread-ID checks scale
	// with batch count rather than total mutations.
	tidCalls.Store(0)
	if _, err := runBenchmark(BenchConfig{
		Keys:      256,
		ValueSize: 16,
		BatchSize: 64,
		DBsArg:    "lmdb",
		TestsArg:  "batch_write,batch_write_steady,batch_random,batch_delete,batch_small_seq",
		SeedUsed:  1,
	}); err != nil {
		t.Fatalf("runBenchmark(lmdb scoped batches): %v", err)
	}
	// 4 batches each for batch_write, batch_write_steady, batch_random, batch_delete (16)
	// + 3 batches for batch_small_seq (100/batch) = 19 batches -> at most 38 TID checks vs >1280 mutations.
	if got := tidCalls.Load(); got == 0 || got > 64 {
		t.Fatalf("timed LMDB batch benchmark TID checks = %d, want in (0, 64] (per-batch, not per-mutation)", got)
	}
}
