package shared

import (
	"bytes"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-bench/clusterbench"
)

func TestValidateTxnAppendOps_RejectsInvalidUTF8Keys(t *testing.T) {
	if err := ValidateTxnAppendOps([]clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "valid-key-utf8-✓", Value: 1},
		{Kind: clusterbench.TxnOpRead, Key: "valid-key-utf8-✓"},
	}); err != nil {
		t.Fatalf("expected valid UTF-8 keys to pass, got: %v", err)
	}

	if err := ValidateTxnAppendOps([]clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "\xff", Value: 1},
	}); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("expected invalid UTF-8 append key to be rejected, got: %v", err)
	}

	if err := ValidateTxnAppendOps([]clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpRead, Key: "prefix-\xff-suffix"},
	}); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("expected invalid UTF-8 read key to be rejected, got: %v", err)
	}
}

func TestTreeDBGet_ConcurrentInsertNeverFabricatesEmptyValue(t *testing.T) {
	db, err := OpenTreeDB(t.TempDir(), false)
	if err != nil {
		t.Fatalf("OpenTreeDB: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	// Basic missing, empty, non-empty, and deleted semantics.
	if val, found, err := TreeDBGet(db, []byte("missing")); err != nil || found || val != nil {
		t.Fatalf("missing key: got (%v, %v, %v), want (nil, false, nil)", val, found, err)
	}
	if err := db.Set([]byte("empty"), []byte{}); err != nil {
		t.Fatalf("Set empty: %v", err)
	}
	if val, found, err := TreeDBGet(db, []byte("empty")); err != nil || !found || val == nil || len(val) != 0 {
		t.Fatalf("empty key: got (%#v, %v, %v), want ([]byte{}, true, nil)", val, found, err)
	}
	if err := db.Set([]byte("present"), []byte("hello")); err != nil {
		t.Fatalf("Set present: %v", err)
	}
	if val, found, err := TreeDBGet(db, []byte("present")); err != nil || !found || string(val) != "hello" {
		t.Fatalf("present key: got (%q, %v, %v), want (\"hello\", true, nil)", val, found, err)
	}
	if err := db.Delete([]byte("present")); err != nil {
		t.Fatalf("Delete present: %v", err)
	}
	if val, found, err := TreeDBGet(db, []byte("present")); err != nil || found || val != nil {
		t.Fatalf("deleted key: got (%v, %v, %v), want (nil, false, nil)", val, found, err)
	}

	// Concurrent missing -> non-empty insert race test: readers hammering each
	// key across its insertion must only ever see missing or the full payload,
	// never a fabricated present empty value.
	const numKeys = 400
	const numReaders = 4
	payload := []byte("non-empty-payload")
	keys := make([][]byte, numKeys)
	for i := 0; i < numKeys; i++ {
		keys[i] = []byte(fmt.Sprintf("race-key-%06d", i))
	}

	var hotIdx atomic.Int64
	hotIdx.Store(0)
	var done atomic.Bool
	var hits atomic.Int64
	var misses atomic.Int64

	errCh := make(chan error, numReaders+1)
	var startWg sync.WaitGroup
	startWg.Add(numReaders)
	var wg sync.WaitGroup
	for r := 0; r < numReaders; r++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			startWg.Done()
			for !done.Load() {
				idx := int(hotIdx.Load())
				if idx < 0 || idx >= numKeys {
					continue
				}
				val, found, gerr := TreeDBGet(db, keys[idx])
				if gerr != nil {
					select {
					case errCh <- fmt.Errorf("TreeDBGet(key %d): %w", idx, gerr):
					default:
					}
					return
				}
				if !found {
					if val != nil {
						select {
						case errCh <- fmt.Errorf("key %d: found=false but val=%#v", idx, val):
						default:
						}
						return
					}
					misses.Add(1)
					continue
				}
				if !bytes.Equal(val, payload) {
					select {
					case errCh <- fmt.Errorf("key %d: fabricated/corrupt value %q (len=%d), want %q", idx, val, len(val), payload):
					default:
					}
					return
				}
				hits.Add(1)
			}
		}()
	}

	startWg.Wait()
	for i := 0; i < numKeys; i++ {
		hotIdx.Store(int64(i))
		runtime.Gosched()
		if err := db.Set(keys[i], payload); err != nil {
			done.Store(true)
			wg.Wait()
			t.Fatalf("Set(%d): %v", i, err)
		}
		runtime.Gosched()
	}
	done.Store(true)
	wg.Wait()

	select {
	case rerr := <-errCh:
		t.Fatal(rerr)
	default:
	}
	if hits.Load()+misses.Load() == 0 {
		t.Fatalf("expected concurrent readers to execute observations")
	}

	// Verify every inserted key reads back with its exact payload.
	for i := 0; i < numKeys; i++ {
		val, found, gerr := TreeDBGet(db, keys[i])
		if gerr != nil || !found || !bytes.Equal(val, payload) {
			t.Fatalf("final TreeDBGet(%d): got (%q, %v, %v), want (%q, true, nil)", i, val, found, gerr, payload)
		}
	}

	// Closed DB and nil DB must return closed errors instead of panicking or
	// reporting missing.
	if err := db.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	closed = true
	if _, found, gerr := TreeDBGet(db, []byte("empty")); gerr == nil || found || !errors.Is(gerr, clusterbench.ErrClosed) || !errors.Is(gerr, treedb.ErrClosed) {
		t.Fatalf("closed db TreeDBGet: got (found=%v, err=%v), want closed error", found, gerr)
	}
	if _, found, gerr := TreeDBGet(nil, []byte("empty")); gerr == nil || found || !errors.Is(gerr, clusterbench.ErrClosed) || !errors.Is(gerr, treedb.ErrClosed) {
		t.Fatalf("nil db TreeDBGet: got (found=%v, err=%v), want closed error", found, gerr)
	}
}
