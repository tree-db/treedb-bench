//go:build !windows

package main

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/glycerine/yogadb"
	"github.com/tree-db/treedb-bench/kvstore"
)

func yogadbBenchSaveFlags(t *testing.T) {
	t.Helper()
	origNoSync := *yogaDBNoSync
	origCacheMB := *yogaDBCacheMB
	origDefer := *yogaDBDeferAllowReads
	origDisableBgFlush := *yogaDBDisableBgFlush
	t.Cleanup(func() {
		*yogaDBNoSync = origNoSync
		*yogaDBCacheMB = origCacheMB
		*yogaDBDeferAllowReads = origDefer
		*yogaDBDisableBgFlush = origDisableBgFlush
	})
}

func yogadbBenchOpen(t *testing.T, dir string, noSync, deferAllowReads bool) *YogaDBWrapper {
	t.Helper()
	yogadbBenchSaveFlags(t)
	*yogaDBNoSync = noSync
	*yogaDBCacheMB = 16
	*yogaDBDeferAllowReads = deferAllowReads
	*yogaDBDisableBgFlush = false

	db, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("NewYogaDB: %v", err)
	}
	w, ok := db.(*YogaDBWrapper)
	if !ok {
		t.Fatalf("NewYogaDB returned %T, want *YogaDBWrapper", db)
	}
	t.Cleanup(func() {
		if err := w.Close(); err != nil {
			t.Errorf("YogaDB Close: %v", err)
		}
	})
	return w
}

func yogadbBenchCollectIter(t *testing.T, it kvstore.Iterator) (keys []string, vals map[string][]byte) {
	t.Helper()
	defer func() {
		if err := it.Close(); err != nil {
			t.Errorf("iterator Close: %v", err)
		}
		// Second Close must be a safe no-op (must not double-unlock roTx).
		if err := it.Close(); err != nil {
			t.Errorf("second iterator Close: %v", err)
		}
	}()
	vals = make(map[string][]byte)
	for ; it.Valid(); it.Next() {
		k := string(it.KeyCopy(nil))
		v := it.ValueCopy(nil)
		keys = append(keys, k)
		vals[k] = v
	}
	if err := it.Error(); err != nil {
		t.Fatalf("iterator Error: %v", err)
	}
	return keys, vals
}

func TestYogaDBHiddenRegistration(t *testing.T) {
	if _, err := GetDBFactory("yogadb"); err != nil {
		t.Fatalf("GetDBFactory(yogadb): %v", err)
	}
	allDBs := resolveDBs("all", "")
	if slices.Contains(allDBs, "yogadb") {
		t.Fatalf("yogadb must not be in default 'all' DB set: %v", allDBs)
	}
	explicit := resolveDBs("treedb,pebble,yogadb", "")
	if !slices.Contains(explicit, "yogadb") {
		t.Fatalf("explicit -dbs list missing yogadb: %v", explicit)
	}
}

func TestYogaDBCRUDAndSyncer(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		name := "sync"
		if noSync {
			name = "nosync"
		}
		t.Run(name, func(t *testing.T) {
			w := yogadbBenchOpen(t, t.TempDir(), noSync, false)
			if w.Name() != "YogaDB" {
				t.Fatalf("Name() = %q, want YogaDB", w.Name())
			}
			if got := w.RangeDeleteMode(); got != kvstore.RangeDeleteModeNative {
				t.Fatalf("RangeDeleteMode() = %q, want %q", got, kvstore.RangeDeleteModeNative)
			}

			// Missing key -> (nil, nil)
			got, err := w.Get([]byte("missing"))
			if err != nil || got != nil {
				t.Fatalf("Get(missing) = (%q, %v), want (nil, nil)", got, err)
			}

			// Inline value, empty value, and large VLOG (>64B) value.
			inlineVal := []byte("small-value")
			emptyVal := []byte{}
			largeVal := bytes.Repeat([]byte("L"), 512)

			if err := w.Set([]byte("k-inline"), inlineVal); err != nil {
				t.Fatalf("Set inline: %v", err)
			}
			if err := w.Set([]byte("k-empty"), emptyVal); err != nil {
				t.Fatalf("Set empty: %v", err)
			}
			if err := w.SetSync([]byte("k-large"), largeVal); err != nil {
				t.Fatalf("SetSync large: %v", err)
			}

			if v, err := w.Get([]byte("k-inline")); err != nil || !bytes.Equal(v, inlineVal) {
				t.Fatalf("Get(k-inline) = (%q, %v), want %q", v, err, inlineVal)
			}
			if v, err := w.Get([]byte("k-empty")); err != nil || v == nil || len(v) != 0 {
				t.Fatalf("Get(k-empty) = (%#v, %v), want empty non-nil slice", v, err)
			}
			if v, err := w.Get([]byte("k-large")); err != nil || !bytes.Equal(v, largeVal) {
				t.Fatalf("Get(k-large) len=%d err=%v, want len=%d", len(v), err, len(largeVal))
			}

			if err := w.Delete([]byte("k-inline")); err != nil {
				t.Fatalf("Delete: %v", err)
			}
			if v, err := w.Get([]byte("k-inline")); err != nil || v != nil {
				t.Fatalf("Get after Delete = (%q, %v), want (nil, nil)", v, err)
			}

			if err := w.DeleteSync([]byte("k-large")); err != nil {
				t.Fatalf("DeleteSync: %v", err)
			}
			if v, err := w.Get([]byte("k-large")); err != nil || v != nil {
				t.Fatalf("Get after DeleteSync = (%q, %v), want (nil, nil)", v, err)
			}
		})
	}
}

func TestYogaDBBatchAndCommitSync(t *testing.T) {
	for _, noSync := range []bool{false, true} {
		name := "sync"
		if noSync {
			name = "nosync"
		}
		t.Run(name, func(t *testing.T) {
			w := yogadbBenchOpen(t, t.TempDir(), noSync, false)

			b, err := w.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch: %v", err)
			}
			defer func() { _ = b.Close() }()

			largeVal := bytes.Repeat([]byte("B"), 256)
			if err := b.Set([]byte("b1"), []byte("v1")); err != nil {
				t.Fatalf("batch Set b1: %v", err)
			}
			if err := b.Set([]byte("b2"), largeVal); err != nil {
				t.Fatalf("batch Set b2: %v", err)
			}
			if err := b.Set([]byte("b3"), []byte("v3")); err != nil {
				t.Fatalf("batch Set b3: %v", err)
			}
			if err := b.Commit(); err != nil {
				t.Fatalf("batch Commit: %v", err)
			}

			// CommitSync must succeed even when noSync=true (OmitMemWalFsync).
			if err := b.Delete([]byte("b3")); err != nil {
				t.Fatalf("batch Delete b3: %v", err)
			}
			if err := b.Set([]byte("b4"), []byte("v4")); err != nil {
				t.Fatalf("batch Set b4: %v", err)
			}
			if err := b.CommitSync(); err != nil {
				t.Fatalf("batch CommitSync: %v", err)
			}

			if v, err := w.Get([]byte("b1")); err != nil || !bytes.Equal(v, []byte("v1")) {
				t.Fatalf("Get(b1) = (%q, %v)", v, err)
			}
			if v, err := w.Get([]byte("b2")); err != nil || !bytes.Equal(v, largeVal) {
				t.Fatalf("Get(b2) len=%d err=%v", len(v), err)
			}
			if v, err := w.Get([]byte("b3")); err != nil || v != nil {
				t.Fatalf("Get(b3) = (%q, %v), want nil", v, err)
			}
			if v, err := w.Get([]byte("b4")); err != nil || !bytes.Equal(v, []byte("v4")) {
				t.Fatalf("Get(b4) = (%q, %v)", v, err)
			}
		})
	}
}

func TestYogaDBIteratorsInlineAndLargeValues(t *testing.T) {
	w := yogadbBenchOpen(t, t.TempDir(), false, false)

	wantVals := map[string][]byte{
		"a": []byte("small-a"),
		"b": bytes.Repeat([]byte("B"), 128),
		"c": []byte("small-c"),
		"d": bytes.Repeat([]byte("D"), 1024),
		"e": []byte("small-e"),
	}
	for k, v := range wantVals {
		if err := w.Set([]byte(k), v); err != nil {
			t.Fatalf("Set(%q): %v", k, err)
		}
	}

	// Forward unbounded
	it, err := w.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator(nil, nil): %v", err)
	}
	gotKeys, gotVals := yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"a", "b", "c", "d", "e"}) {
		t.Fatalf("forward unbounded keys = %v", gotKeys)
	}
	for k, want := range wantVals {
		if !bytes.Equal(gotVals[k], want) {
			t.Fatalf("forward val[%q] len=%d, want len=%d", k, len(gotVals[k]), len(want))
		}
	}

	// Forward half-open [b, e)
	it, err = w.Iterator([]byte("b"), []byte("e"))
	if err != nil {
		t.Fatalf("Iterator(b, e): %v", err)
	}
	gotKeys, gotVals = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"b", "c", "d"}) {
		t.Fatalf("forward [b,e) keys = %v, want [b c d]", gotKeys)
	}
	for _, k := range gotKeys {
		if !bytes.Equal(gotVals[k], wantVals[k]) {
			t.Fatalf("forward [b,e) val[%q] mismatch", k)
		}
	}

	// Reverse unbounded
	it, err = w.ReverseIterator(nil, nil)
	if err != nil {
		t.Fatalf("ReverseIterator(nil, nil): %v", err)
	}
	gotKeys, gotVals = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"e", "d", "c", "b", "a"}) {
		t.Fatalf("reverse unbounded keys = %v", gotKeys)
	}
	for k, want := range wantVals {
		if !bytes.Equal(gotVals[k], want) {
			t.Fatalf("reverse val[%q] len=%d, want len=%d", k, len(gotVals[k]), len(want))
		}
	}

	// Reverse half-open [b, e) -> d, c, b
	it, err = w.ReverseIterator([]byte("b"), []byte("e"))
	if err != nil {
		t.Fatalf("ReverseIterator(b, e): %v", err)
	}
	gotKeys, _ = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"d", "c", "b"}) {
		t.Fatalf("reverse [b,e) keys = %v, want [d c b]", gotKeys)
	}

	// Reverse upper bound past last key: [c, z) -> e, d, c
	it, err = w.ReverseIterator([]byte("c"), []byte("z"))
	if err != nil {
		t.Fatalf("ReverseIterator(c, z): %v", err)
	}
	gotKeys, _ = yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"e", "d", "c"}) {
		t.Fatalf("reverse [c,z) keys = %v, want [e d c]", gotKeys)
	}

	// Empty ranges: end=[]byte{}, start==end, start>end
	emptyCases := [][2][]byte{
		{nil, {}},
		{[]byte("c"), []byte("c")},
		{[]byte("d"), []byte("b")},
	}
	for _, tc := range emptyCases {
		fit, err := w.Iterator(tc[0], tc[1])
		if err != nil {
			t.Fatalf("Iterator(%q,%q): %v", tc[0], tc[1], err)
		}
		if ks, _ := yogadbBenchCollectIter(t, fit); len(ks) != 0 {
			t.Fatalf("forward empty range (%q,%q) yielded %v", tc[0], tc[1], ks)
		}
		rit, err := w.ReverseIterator(tc[0], tc[1])
		if err != nil {
			t.Fatalf("ReverseIterator(%q,%q): %v", tc[0], tc[1], err)
		}
		if ks, _ := yogadbBenchCollectIter(t, rit); len(ks) != 0 {
			t.Fatalf("reverse empty range (%q,%q) yielded %v", tc[0], tc[1], ks)
		}
	}
}

func TestYogaDBBatchDeleteRange(t *testing.T) {
	w := yogadbBenchOpen(t, t.TempDir(), false, false)

	for _, kv := range []struct {
		k string
		v []byte
	}{
		{"a", []byte("va")},
		{"b", bytes.Repeat([]byte("B"), 200)}, // VLOG large value
		{"c", []byte("vc")},
		{"d", bytes.Repeat([]byte("D"), 300)}, // VLOG large value
		{"e", []byte("ve")},
	} {
		if err := w.Set([]byte(kv.k), kv.v); err != nil {
			t.Fatalf("Set(%q): %v", kv.k, err)
		}
	}

	// Reject mixing point ops and DeleteRange in one batch.
	mixed1, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = mixed1.Close() }()
	if err := mixed1.Set([]byte("x"), []byte("1")); err != nil {
		t.Fatalf("mixed1 Set: %v", err)
	}
	if err := mixed1.(kvstore.BatchRangeDeleter).DeleteRange([]byte("a"), []byte("b")); err == nil {
		t.Fatalf("DeleteRange after Set should fail closed")
	}

	mixed2, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = mixed2.Close() }()
	if err := mixed2.(kvstore.BatchRangeDeleter).DeleteRange([]byte("a"), []byte("b")); err != nil {
		t.Fatalf("mixed2 DeleteRange: %v", err)
	}
	if err := mixed2.Set([]byte("x"), []byte("1")); err == nil {
		t.Fatalf("Set after DeleteRange should fail closed")
	}
	if err := mixed2.Delete([]byte("x")); err == nil {
		t.Fatalf("Delete after DeleteRange should fail closed")
	}

	// Empty end bound []byte{} must be a no-op, not a full wipe.
	noopBatch, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = noopBatch.Close() }()
	if err := noopBatch.(kvstore.BatchRangeDeleter).DeleteRange(nil, []byte{}); err != nil {
		t.Fatalf("DeleteRange(nil, empty): %v", err)
	}
	if err := noopBatch.Commit(); err != nil {
		t.Fatalf("noop Commit: %v", err)
	}

	// Delete half-open [b, e): removes b, c, d (both inline and VLOG) and preserves a, e.
	delBatch, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = delBatch.Close() }()
	if err := delBatch.(kvstore.BatchRangeDeleter).DeleteRange([]byte("b"), []byte("e")); err != nil {
		t.Fatalf("DeleteRange(b, e): %v", err)
	}
	if err := delBatch.Commit(); err != nil {
		t.Fatalf("delBatch Commit: %v", err)
	}

	it, err := w.Iterator(nil, nil)
	if err != nil {
		t.Fatalf("Iterator: %v", err)
	}
	gotKeys, _ := yogadbBenchCollectIter(t, it)
	if !slices.Equal(gotKeys, []string{"a", "e"}) {
		t.Fatalf("keys after DeleteRange([b,e)) = %v, want [a e]", gotKeys)
	}
}

func TestYogaDBCheckpointAndReopen(t *testing.T) {
	dir := t.TempDir()
	yogadbBenchSaveFlags(t)
	*yogaDBNoSync = true
	*yogaDBCacheMB = 16
	*yogaDBDeferAllowReads = false

	db, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("NewYogaDB: %v", err)
	}
	w := db.(*YogaDBWrapper)
	largeVal := bytes.Repeat([]byte("P"), 512)
	if err := w.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("Set k1: %v", err)
	}
	if err := w.Set([]byte("k2"), largeVal); err != nil {
		t.Fatalf("Set k2: %v", err)
	}
	if err := w.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("reopen NewYogaDB: %v", err)
	}
	defer func() { _ = reopened.Close() }()

	if v, err := reopened.Get([]byte("k1")); err != nil || !bytes.Equal(v, []byte("v1")) {
		t.Fatalf("reopened Get(k1) = (%q, %v)", v, err)
	}
	if v, err := reopened.Get([]byte("k2")); err != nil || !bytes.Equal(v, largeVal) {
		t.Fatalf("reopened Get(k2) len=%d err=%v", len(v), err)
	}
}

func TestYogaDBDeferAllowReads(t *testing.T) {
	w := yogadbBenchOpen(t, t.TempDir(), true, true)
	if w.ReadsAllowed() {
		t.Fatalf("ReadsAllowed() = true immediately after open with deferAllowReads=true")
	}

	// Batch loading works before AllowReads.
	b, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = b.Close() }()
	if err := b.Set([]byte("k1"), []byte("v1")); err != nil {
		t.Fatalf("batch Set: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("batch Commit: %v", err)
	}
	if w.ReadsAllowed() {
		t.Fatalf("ReadsAllowed() = true after batch-only Commit, want false")
	}

	// Neither ordinary Checkpoint nor bounded CheckpointWithTimeout (-max-wall)
	// may end deferred-read mode during a batch-only workload.
	if err := w.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint with deferred reads: %v", err)
	}
	if w.ReadsAllowed() {
		t.Fatalf("ReadsAllowed() = true after ordinary Checkpoint, want false")
	}
	if err := w.CheckpointWithTimeout(time.Second); err != nil {
		t.Fatalf("CheckpointWithTimeout with deferred reads: %v", err)
	}
	if w.ReadsAllowed() {
		t.Fatalf("ReadsAllowed() = true after CheckpointWithTimeout, want false")
	}

	// First read lazily calls AllowReads() instead of panicking.
	v, err := w.Get([]byte("k1"))
	if err != nil || !bytes.Equal(v, []byte("v1")) {
		t.Fatalf("Get(k1) after deferred AllowReads = (%q, %v)", v, err)
	}
	if !w.ReadsAllowed() {
		t.Fatalf("ReadsAllowed() = false after Get, want true")
	}
}

func TestProfileYogaDBNoSyncPropagation(t *testing.T) {
	yogadbBenchSaveFlags(t)

	cases := []struct {
		name     string
		profile  string
		explicit map[string]bool
		initial  bool
		want     bool
	}{
		{name: "fast", profile: "fast", explicit: map[string]bool{}, initial: false, want: true},
		{name: "wal_on_fast", profile: "wal_on_fast", explicit: map[string]bool{}, initial: false, want: true},
		{name: "bench_unsafe", profile: "bench_unsafe", explicit: map[string]bool{}, initial: false, want: true},
		{name: "durable", profile: "durable", explicit: map[string]bool{}, initial: true, want: false},
		{name: "balanced_preserves_default", profile: "balanced", explicit: map[string]bool{}, initial: false, want: false},
		{name: "fast_respects_explicit_override", profile: "fast", explicit: map[string]bool{"yogadb-nosync": true}, initial: false, want: false},
		{name: "durable_respects_explicit_override", profile: "durable", explicit: map[string]bool{"yogadb-nosync": true}, initial: true, want: true},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			*yogaDBNoSync = tc.initial
			if err := applyProfile(tc.profile, tc.explicit); err != nil {
				t.Fatalf("applyProfile(%q): %v", tc.profile, err)
			}
			if *yogaDBNoSync != tc.want {
				t.Fatalf("profile %q: yogaDBNoSync=%t, want %t", tc.profile, *yogaDBNoSync, tc.want)
			}
		})
	}
}

func TestYogaDBBatchSetView(t *testing.T) {
	type batchSetViewer interface {
		SetView(key, value []byte) error
	}

	for _, noSync := range []bool{false, true} {
		name := "sync"
		if noSync {
			name = "nosync"
		}
		t.Run(name, func(t *testing.T) {
			w := yogadbBenchOpen(t, t.TempDir(), noSync, false)

			b, err := w.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch: %v", err)
			}
			defer func() { _ = b.Close() }()

			sv, ok := b.(batchSetViewer)
			if !ok {
				t.Fatalf("%T does not implement SetView([]byte, []byte) error", b)
			}

			entries := []struct {
				key []byte
				val []byte
			}{
				{key: []byte("sv-empty"), val: []byte{}},
				{key: []byte("sv-inline"), val: []byte("inline-view-value")},
				{key: []byte("sv-vlog-256"), val: bytes.Repeat([]byte("V"), 256)},
				{key: []byte("sv-vlog-1024"), val: bytes.Repeat([]byte("W"), 1024)},
			}
			wantKeys := make([][]byte, len(entries))
			wantVals := make([][]byte, len(entries))
			for i, e := range entries {
				wantKeys[i] = bytes.Clone(e.key)
				wantVals[i] = bytes.Clone(e.val)
				if err := sv.SetView(e.key, e.val); err != nil {
					t.Fatalf("SetView(%q): %v", e.key, err)
				}
			}
			if err := b.Commit(); err != nil {
				t.Fatalf("batch Commit: %v", err)
			}

			// Mutate all caller key/value buffers immediately after Commit to
			// prove zero post-commit aliasing.
			for _, e := range entries {
				for i := range e.key {
					e.key[i] = 0xff
				}
				for i := range e.val {
					e.val[i] = 0xff
				}
			}

			for i := range entries {
				got, err := w.Get(wantKeys[i])
				if err != nil {
					t.Fatalf("Get(%q): %v", wantKeys[i], err)
				}
				if len(wantVals[i]) == 0 {
					if got == nil || len(got) != 0 {
						t.Fatalf("Get(%q) = (%#v, %v), want empty non-nil slice", wantKeys[i], got, err)
					}
					continue
				}
				if !bytes.Equal(got, wantVals[i]) {
					t.Fatalf("Get(%q) mutated or mismatched: len=%d want=%d", wantKeys[i], len(got), len(wantVals[i]))
				}
			}

			// Fail-closed mixing: SetView -> DeleteRange
			mixed1, err := w.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch mixed1: %v", err)
			}
			defer func() { _ = mixed1.Close() }()
			if err := mixed1.(batchSetViewer).SetView([]byte("mx1"), bytes.Repeat([]byte("M"), 128)); err != nil {
				t.Fatalf("mixed1 SetView: %v", err)
			}
			if err := mixed1.(kvstore.BatchRangeDeleter).DeleteRange([]byte("a"), []byte("b")); err == nil {
				t.Fatalf("DeleteRange after SetView should fail closed")
			}

			// Fail-closed mixing: DeleteRange -> SetView
			mixed2, err := w.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch mixed2: %v", err)
			}
			defer func() { _ = mixed2.Close() }()
			if err := mixed2.(kvstore.BatchRangeDeleter).DeleteRange([]byte("a"), []byte("b")); err != nil {
				t.Fatalf("mixed2 DeleteRange: %v", err)
			}
			if err := mixed2.(batchSetViewer).SetView([]byte("mx2"), bytes.Repeat([]byte("M"), 128)); err == nil {
				t.Fatalf("SetView after DeleteRange should fail closed")
			}
		})
	}
}

func TestYogaDBBatchReset(t *testing.T) {
	type batchSetViewer interface {
		SetView(key, value []byte) error
	}
	type resettableBatch interface {
		Reset()
	}

	w := yogadbBenchOpen(t, t.TempDir(), false, false)

	b, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	defer func() { _ = b.Close() }()

	sv, ok := b.(batchSetViewer)
	if !ok {
		t.Fatalf("%T does not implement SetView", b)
	}
	rb, ok := b.(resettableBatch)
	if !ok {
		t.Fatalf("%T does not implement Reset()", b)
	}

	// 1. Reset discards queued Set and SetView operations.
	if err := b.Set([]byte("discard-set"), []byte("v1")); err != nil {
		t.Fatalf("Set: %v", err)
	}
	if err := sv.SetView([]byte("discard-view"), bytes.Repeat([]byte("X"), 256)); err != nil {
		t.Fatalf("SetView: %v", err)
	}
	rb.Reset()
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit after Reset: %v", err)
	}
	for _, k := range []string{"discard-set", "discard-view"} {
		if v, err := w.Get([]byte(k)); err != nil || v != nil {
			t.Fatalf("Get(%q) after Reset = (%q, %v), want (nil, nil)", k, v, err)
		}
	}

	// 2. Reset discards queued DeleteRange and clears the range/point mixing guard.
	if err := w.Set([]byte("keep-a"), []byte("va")); err != nil {
		t.Fatalf("Set keep-a: %v", err)
	}
	if err := w.Set([]byte("keep-b"), []byte("vb")); err != nil {
		t.Fatalf("Set keep-b: %v", err)
	}
	if err := b.(kvstore.BatchRangeDeleter).DeleteRange([]byte("keep-a"), []byte("keep-z")); err != nil {
		t.Fatalf("DeleteRange: %v", err)
	}
	rb.Reset()
	if err := sv.SetView([]byte("after-range-reset"), bytes.Repeat([]byte("R"), 128)); err != nil {
		t.Fatalf("SetView after resetting DeleteRange batch: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit after resetting DeleteRange batch: %v", err)
	}
	for _, k := range []string{"keep-a", "keep-b", "after-range-reset"} {
		if v, err := w.Get([]byte(k)); err != nil || v == nil {
			t.Fatalf("Get(%q) = (%v, %v), want present", k, v, err)
		}
	}

	// 3. Multi-cycle reuse of one batch across SetView -> Commit -> buffer overwrite -> Reset.
	want := make(map[string][]byte)
	for cycle := 0; cycle < 3; cycle++ {
		rb.Reset()
		kInline := []byte(fmt.Sprintf("cycle-%d-inline", cycle))
		vInline := []byte(fmt.Sprintf("val-%d", cycle))
		kLarge := []byte(fmt.Sprintf("cycle-%d-large", cycle))
		vLarge := bytes.Repeat([]byte{byte('A' + cycle)}, 300)

		want[string(kInline)] = bytes.Clone(vInline)
		want[string(kLarge)] = bytes.Clone(vLarge)

		if err := sv.SetView(kInline, vInline); err != nil {
			t.Fatalf("cycle %d SetView inline: %v", cycle, err)
		}
		if err := sv.SetView(kLarge, vLarge); err != nil {
			t.Fatalf("cycle %d SetView large: %v", cycle, err)
		}
		if err := b.Commit(); err != nil {
			t.Fatalf("cycle %d Commit: %v", cycle, err)
		}
		for i := range vInline {
			vInline[i] = 0xee
		}
		for i := range vLarge {
			vLarge[i] = 0xee
		}
	}
	for k, wv := range want {
		got, err := w.Get([]byte(k))
		if err != nil || !bytes.Equal(got, wv) {
			t.Fatalf("Get(%q) len=%d err=%v, want len=%d", k, len(got), err, len(wv))
		}
	}

	// 4. Reset clears any sticky batch error (e.g., empty key) so subsequent ops succeed.
	rb.Reset()
	if err := b.Set([]byte{}, []byte("bad")); err == nil {
		t.Fatalf("Set with empty key unexpectedly succeeded")
	}
	rb.Reset()
	if err := b.Set([]byte("post-err-key"), []byte("ok")); err != nil {
		t.Fatalf("Set after error Reset: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit after error Reset: %v", err)
	}
	if got, err := w.Get([]byte("post-err-key")); err != nil || !bytes.Equal(got, []byte("ok")) {
		t.Fatalf("Get(post-err-key) = (%q, %v), want ok", got, err)
	}
}

func TestYogaDBDisableBgFlushFlag(t *testing.T) {
	yogadbBenchSaveFlags(t)

	if *yogaDBDisableBgFlush {
		t.Fatalf("default yogaDBDisableBgFlush = true, want false")
	}
	if cfg := yogaDBConfig(); cfg.DisableBackgroundFlush {
		t.Fatalf("default yogaDBConfig().DisableBackgroundFlush = true, want false")
	}

	// Profiles must preserve DisableBackgroundFlush=false by default.
	for _, profile := range []string{"fast", "wal_on_fast", "bench_unsafe", "durable", "balanced"} {
		*yogaDBDisableBgFlush = false
		if err := applyProfile(profile, map[string]bool{}); err != nil {
			t.Fatalf("applyProfile(%q): %v", profile, err)
		}
		if *yogaDBDisableBgFlush {
			t.Fatalf("profile %q flipped yogaDBDisableBgFlush to true", profile)
		}
		if cfg := yogaDBConfig(); cfg.DisableBackgroundFlush {
			t.Fatalf("profile %q: yogaDBConfig().DisableBackgroundFlush = true, want false", profile)
		}
	}

	// Opt-in true wires DisableBackgroundFlush into config and supports full
	// write -> checkpoint -> close -> reopen round-trip.
	*yogaDBNoSync = false
	*yogaDBCacheMB = 16
	*yogaDBDeferAllowReads = false
	*yogaDBDisableBgFlush = true
	if cfg := yogaDBConfig(); !cfg.DisableBackgroundFlush {
		t.Fatalf("opt-in yogaDBConfig().DisableBackgroundFlush = false, want true")
	}

	dir := t.TempDir()
	db, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("NewYogaDB(disableBgFlush=true): %v", err)
	}
	w := db.(*YogaDBWrapper)
	b, err := w.NewBatch()
	if err != nil {
		t.Fatalf("NewBatch: %v", err)
	}
	largeVal := bytes.Repeat([]byte("F"), 256)
	sv := b.(interface{ SetView(key, value []byte) error })
	if err := sv.SetView([]byte("bg-inline"), []byte("inline-val")); err != nil {
		t.Fatalf("SetView inline: %v", err)
	}
	if err := sv.SetView([]byte("bg-large"), largeVal); err != nil {
		t.Fatalf("SetView large: %v", err)
	}
	if err := b.Commit(); err != nil {
		t.Fatalf("Commit: %v", err)
	}
	if err := b.Close(); err != nil {
		t.Fatalf("batch Close: %v", err)
	}
	if err := w.Checkpoint(); err != nil {
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := NewYogaDB(dir)
	if err != nil {
		t.Fatalf("reopen NewYogaDB: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	if v, err := reopened.Get([]byte("bg-inline")); err != nil || !bytes.Equal(v, []byte("inline-val")) {
		t.Fatalf("reopened Get(bg-inline) = (%q, %v)", v, err)
	}
	if v, err := reopened.Get([]byte("bg-large")); err != nil || !bytes.Equal(v, largeVal) {
		t.Fatalf("reopened Get(bg-large) len=%d err=%v", len(v), err)
	}
}

func TestYogaDBParallelWorkloads(t *testing.T) {
	old := yogadb.SessionDebug
	yogadb.SessionDebug = true
	t.Cleanup(func() { yogadb.SessionDebug = old })
	yogadbBenchSaveFlags(t)
	*yogaDBCacheMB = 16
	*yogaDBNoSync = true

	run, err := runBenchmark(BenchConfig{
		Keys: 512, ValueSize: 100, BatchSize: 64, SeedUsed: 1,
		ReadWorkers: 4, WriteWorkers: 4, CheckpointEveryOps: 128,
		DBsArg: "yogadb", TestsArg: "random_write_parallel,sequential_write,random_read_parallel",
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"random_write_parallel", "random_read_parallel"} {
		if got := run.Results[name]["YogaDB"]; !(got > 0) {
			t.Fatalf("%s: expected positive throughput, got %v", name, got)
		}
	}

	// Quicksilver also runs a batch writer concurrently with ordinary readers.
	c := quicksilverSmokeConfig()
	c.ReadBatch = 1
	if _, err := runQuicksilverEngine(BenchConfig{}, c, "yogadb", NewYogaDB, t.TempDir()); err != nil {
		t.Fatal(err)
	}
}

func TestYogaDBBoundedWorkerCheckpointTimeoutUnblocksParallelWriteAndQuicksilver(t *testing.T) {
	oldDebug := yogadb.SessionDebug
	yogadb.SessionDebug = true
	t.Cleanup(func() { yogadb.SessionDebug = oldDebug })
	yogadbBenchSaveFlags(t)
	*yogaDBCacheMB = 16
	*yogaDBNoSync = true
	*yogaDBDeferAllowReads = false

	t.Run("random_write_parallel", func(t *testing.T) {
		ckptEntered := make(chan struct{})
		releaseCkpt := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		var openedDir string
		var openedRoot *YogaDBWrapper
		var underlyingClosed atomic.Bool

		key := fmt.Sprintf("yogadb_parallel_ckpt_timeout_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
			raw, err := NewYogaDB(dir)
			if err != nil {
				return nil, err
			}
			w := raw.(*YogaDBWrapper)
			w.gate.closeWaitTimeout = 25 * time.Millisecond
			w.onBeforeClose = func() {
				underlyingClosed.Store(true)
			}
			w.checkpointHook = func() {
				enterOnce.Do(func() { close(ckptEntered) })
				<-releaseCkpt
			}
			openedDir = dir
			openedRoot = w
			return w, nil
		})
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(releaseCkpt) })
			if openedRoot != nil {
				_ = openedRoot.Close()
			}
			if openedDir != "" {
				_ = os.RemoveAll(openedDir)
			}
		})

		done := make(chan error, 1)
		go func() {
			_, err := runBenchmark(BenchConfig{
				Keys:               256,
				ValueSize:          64,
				BatchSize:          32,
				SeedUsed:           1,
				WriteWorkers:       4,
				CheckpointEveryOps: 1,
				MaxWall:            250 * time.Millisecond,
				KeepDir:            false,
				DBsArg:             key,
				TestsArg:           "random_write_parallel",
			})
			done <- err
		}()

		select {
		case <-ckptEntered:
		case err := <-done:
			t.Fatalf("runBenchmark returned before worker checkpoint stalled: %v", err)
		case <-time.After(3 * time.Second):
			t.Fatalf("timed out waiting for YogaDB worker checkpoint")
		}

		select {
		case err := <-done:
			if err == nil || (!strings.Contains(err.Error(), "yogadb checkpoint timed out") && !strings.Contains(err.Error(), "max-wall")) {
				t.Fatalf("expected checkpoint timeout / max-wall error, got %v", err)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("random_write_parallel hung on worker cleanup after checkpoint timeout")
		}

		if underlyingClosed.Load() {
			t.Fatalf("underlying YogaDB closed while worker checkpoint remained in flight")
		}
		if _, statErr := os.Stat(openedDir); statErr != nil {
			t.Fatalf("expected YogaDB directory retained while worker checkpoint remained in flight, statErr=%v", statErr)
		}

		releaseOnce.Do(func() { close(releaseCkpt) })
		if err := openedRoot.Close(); err != nil {
			t.Fatalf("root Close after releasing stalled worker checkpoint: %v", err)
		}
		if !underlyingClosed.Load() {
			t.Fatalf("expected underlying YogaDB closed after stalled worker checkpoint exited")
		}
	})

	t.Run("quicksilver_writer_checkpoint", func(t *testing.T) {
		dir, err := os.MkdirTemp("", "yogadb-qs-ckpt-timeout-*")
		if err != nil {
			t.Fatalf("MkdirTemp: %v", err)
		}
		ckptEntered := make(chan struct{})
		releaseCkpt := make(chan struct{})
		var enterOnce, releaseOnce sync.Once
		var openCount atomic.Int32
		var reopenedRoot *YogaDBWrapper
		var reopenedClosed atomic.Bool

		openFn := func(d string) (kvstore.DB, error) {
			raw, err := NewYogaDB(d)
			if err != nil {
				return nil, err
			}
			w := raw.(*YogaDBWrapper)
			if openCount.Add(1) == 2 {
				// Second open is after quicksilver_initial; its first checkpoint is
				// the concurrent writer's quarter-interval worker checkpoint.
				w.gate.closeWaitTimeout = 25 * time.Millisecond
				w.onBeforeClose = func() {
					reopenedClosed.Store(true)
				}
				w.checkpointHook = func() {
					enterOnce.Do(func() { close(ckptEntered) })
					<-releaseCkpt
				}
				reopenedRoot = w
			}
			return w, nil
		}
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(releaseCkpt) })
			if reopenedRoot != nil {
				_ = reopenedRoot.Close()
			}
			_ = os.RemoveAll(dir)
		})

		c := quicksilverSmokeConfig()
		c.ReadBatch = 1
		c.Duration = 20 * time.Millisecond
		done := make(chan error, 1)
		go func() {
			_, runErr := runQuicksilverEngine(BenchConfig{MaxWall: 2500 * time.Millisecond}, c, "yogadb", openFn, dir)
			done <- runErr
		}()

		select {
		case <-ckptEntered:
		case runErr := <-done:
			t.Fatalf("runQuicksilverEngine returned before writer checkpoint entered: %v", runErr)
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for Quicksilver YogaDB writer checkpoint")
		}

		select {
		case runErr := <-done:
			if runErr == nil || (!strings.Contains(runErr.Error(), "yogadb checkpoint timed out") && !strings.Contains(runErr.Error(), "max-wall")) {
				t.Fatalf("expected YogaDB checkpoint timeout / max-wall error, got %v", runErr)
			}
		case <-time.After(10 * time.Second):
			t.Fatalf("runQuicksilverEngine hung on writerDone / worker cleanup after checkpoint timeout")
		}

		if reopenedClosed.Load() {
			t.Fatalf("reopened YogaDB root closed while writer checkpoint remained in flight")
		}
		releaseOnce.Do(func() { close(releaseCkpt) })
		if err := reopenedRoot.Close(); err != nil {
			t.Fatalf("reopened root Close after releasing writer checkpoint: %v", err)
		}
		if !reopenedClosed.Load() {
			t.Fatalf("expected reopened YogaDB root closed after writer checkpoint exited")
		}
	})
}

func TestYogaDBSessionAdmissionAtomicWithClose(t *testing.T) {
	oldDebug := yogadb.SessionDebug
	yogadb.SessionDebug = true
	t.Cleanup(func() { yogadb.SessionDebug = oldDebug })
	yogadbBenchSaveFlags(t)
	*yogaDBCacheMB = 16
	*yogaDBNoSync = true
	*yogaDBDeferAllowReads = false

	for iter := 0; iter < 16; iter++ {
		raw, err := NewYogaDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewYogaDB: %v", err)
		}
		w := raw.(*YogaDBWrapper)
		if err := w.Set([]byte("k"), []byte("v")); err != nil {
			_ = w.Close()
			t.Fatalf("Set: %v", err)
		}
		it, err := w.Iterator(nil, nil)
		if err != nil {
			_ = w.Close()
			t.Fatalf("Iterator: %v", err)
		}
		closeDone := make(chan error, 1)
		go func() {
			closeDone <- w.Close()
		}()
		waitDeadline := time.Now().Add(2 * time.Second)
		for {
			w.sessMu.Lock()
			closing := w.sessClosing
			w.sessMu.Unlock()
			if closing {
				break
			}
			if time.Now().After(waitDeadline) {
				_ = it.Close()
				<-closeDone
				t.Fatalf("timed out waiting for Close() to set sessClosing under sessMu")
			}
			time.Sleep(time.Millisecond)
		}
		if !it.Valid() {
			_ = it.Close()
			<-closeDone
			t.Fatalf("expected active iterator still valid while Close awaits leaveOp")
		}
		if err := it.Close(); err != nil {
			<-closeDone
			t.Fatalf("iterator Close: %v", err)
		}
		if err := <-closeDone; err != nil {
			t.Fatalf("YogaDB Close: %v", err)
		}
	}

	// Closing an idle YogaDBWrapper from a non-owner goroutine with SessionDebug
	// enabled must also complete cleanly without panicking checkOwner.
	rawIdle, err := NewYogaDB(t.TempDir())
	if err != nil {
		t.Fatalf("NewYogaDB idle: %v", err)
	}
	wIdle := rawIdle.(*YogaDBWrapper)
	if err := wIdle.Set([]byte("k"), []byte("v")); err != nil {
		_ = wIdle.Close()
		t.Fatalf("Set idle: %v", err)
	}
	idleCloseDone := make(chan error, 1)
	go func() {
		idleCloseDone <- wIdle.Close()
	}()
	if err := <-idleCloseDone; err != nil {
		t.Fatalf("non-owner idle Close: %v", err)
	}
}

func TestYogaDBShutdownWaitsForSessionTeardownAndPreservesWorkerRootPin(t *testing.T) {
	oldDebug := yogadb.SessionDebug
	yogadb.SessionDebug = true
	t.Cleanup(func() { yogadb.SessionDebug = oldDebug })
	yogadbBenchSaveFlags(t)
	*yogaDBCacheMB = 16
	*yogaDBNoSync = true
	*yogaDBDeferAllowReads = false

	t.Run("root_concurrent_closers_wait_for_session_teardown_and_error", func(t *testing.T) {
		raw, err := NewYogaDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewYogaDB: %v", err)
		}
		w := raw.(*YogaDBWrapper)
		if err := w.Set([]byte("k"), []byte("v")); err != nil {
			_ = w.Close()
			t.Fatalf("Set: %v", err)
		}

		sessCloseEntered := make(chan struct{})
		releaseSessClose := make(chan struct{})
		wantSessErr := errors.New("synthetic session close failure")
		var underlyingClosed atomic.Bool
		w.onBeforeClose = func() {
			underlyingClosed.Store(true)
		}
		w.sessCloseFn = func() error {
			close(sessCloseEntered)
			<-releaseSessClose
			_ = w.sess.Close()
			return wantSessErr
		}

		// Close w on the owning goroutine asynchronously? Wait: w.sess was created
		// on this test goroutine! So spawn the concurrent bounded/sync waiters on
		// child goroutines while this owning goroutine runs w.Close().
		boundedErrCh := make(chan error, 1)
		syncErrCh := make(chan error, 1)
		go func() {
			<-sessCloseEntered
			if underlyingClosed.Load() {
				boundedErrCh <- errors.New("underlying FlexDB closed before session teardown finished")
				return
			}
			boundedErrCh <- w.CloseWithTimeout(25 * time.Millisecond)
			go func() {
				syncErrCh <- w.Close()
			}()
			time.Sleep(15 * time.Millisecond)
			close(releaseSessClose)
		}()

		ownerCloseErr := w.Close()
		boundedErr := <-boundedErrCh
		if boundedErr == nil || !strings.Contains(boundedErr.Error(), "yogadb close timed out") {
			t.Fatalf("concurrent CloseWithTimeout during session teardown: got %v, want timeout error", boundedErr)
		}
		if !errors.Is(ownerCloseErr, wantSessErr) {
			t.Fatalf("owner Close() err=%v, want %v", ownerCloseErr, wantSessErr)
		}
		syncErr := <-syncErrCh
		if !errors.Is(syncErr, wantSessErr) {
			t.Fatalf("concurrent Close() err=%v, want %v", syncErr, wantSessErr)
		}
		if !underlyingClosed.Load() {
			t.Fatalf("expected underlying FlexDB closed after session teardown finished")
		}
	})

	t.Run("worker_holds_root_pin_until_session_teardown_completes", func(t *testing.T) {
		raw, err := NewYogaDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewYogaDB: %v", err)
		}
		root := raw.(*YogaDBWrapper)
		var rootUnderlyingClosed atomic.Bool
		root.onBeforeClose = func() {
			rootUnderlyingClosed.Store(true)
		}

		workerSessEntered := make(chan struct{})
		releaseWorkerSess := make(chan struct{})
		workerCh := make(chan *YogaDBWrapper, 1)
		workerCloseDone := make(chan error, 1)

		go func() {
			wDB, wErr := root.ForWorker()
			if wErr != nil {
				workerCloseDone <- wErr
				return
			}
			worker := wDB.(*YogaDBWrapper)
			if sErr := worker.Set([]byte("wk"), []byte("wv")); sErr != nil {
				_ = worker.Close()
				workerCloseDone <- sErr
				return
			}
			worker.sessCloseFn = func() error {
				close(workerSessEntered)
				<-releaseWorkerSess
				return worker.sess.Close()
			}
			workerCh <- worker
			workerCloseDone <- worker.Close()
		}()

		worker := <-workerCh
		<-workerSessEntered
		// While the worker's session teardown is still in flight, a concurrent
		// bounded close on the worker and a bounded close on root must both time
		// out rather than prematurely releasing the root pin or closing FlexDB.
		workerBoundedErr := worker.CloseWithTimeout(25 * time.Millisecond)
		if workerBoundedErr == nil || !strings.Contains(workerBoundedErr.Error(), "yogadb close timed out") {
			close(releaseWorkerSess)
			<-workerCloseDone
			t.Fatalf("worker CloseWithTimeout while session closing: got %v, want timeout", workerBoundedErr)
		}
		rootBoundedErr := root.CloseWithTimeout(25 * time.Millisecond)
		if rootBoundedErr == nil || !strings.Contains(rootBoundedErr.Error(), "yogadb close timed out") {
			close(releaseWorkerSess)
			<-workerCloseDone
			t.Fatalf("root CloseWithTimeout while worker session closing: got %v, want timeout", rootBoundedErr)
		}
		if rootUnderlyingClosed.Load() {
			close(releaseWorkerSess)
			<-workerCloseDone
			t.Fatalf("root FlexDB closed while worker session teardown was still running")
		}

		close(releaseWorkerSess)
		if wErr := <-workerCloseDone; wErr != nil {
			t.Fatalf("worker Close: %v", wErr)
		}
		if rErr := root.Close(); rErr != nil {
			t.Fatalf("root Close after worker session teardown finished: %v", rErr)
		}
		if !rootUnderlyingClosed.Load() {
			t.Fatalf("expected root FlexDB closed after worker session teardown finished")
		}
	})

	t.Run("first_bounded_close_times_out_when_session_teardown_blocks", func(t *testing.T) {
		raw, err := NewYogaDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewYogaDB: %v", err)
		}
		w := raw.(*YogaDBWrapper)
		if err := w.Set([]byte("k"), []byte("v")); err != nil {
			_ = w.Close()
			t.Fatalf("Set: %v", err)
		}

		sessCloseEntered := make(chan struct{})
		releaseSessClose := make(chan struct{})
		var releaseOnce sync.Once
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(releaseSessClose) })
			_ = w.Close()
		})

		var underlyingClosed atomic.Bool
		w.onBeforeClose = func() {
			underlyingClosed.Store(true)
		}
		w.sessCloseFn = func() error {
			close(sessCloseEntered)
			<-releaseSessClose
			return nil
		}

		start := time.Now()
		boundedErr := w.CloseWithTimeout(25 * time.Millisecond)
		elapsed := time.Since(start)
		if boundedErr == nil || !strings.Contains(boundedErr.Error(), "yogadb close timed out") {
			t.Fatalf("first CloseWithTimeout with blocked session teardown: got %v, want timeout error", boundedErr)
		}
		if elapsed > 2*time.Second {
			t.Fatalf("first CloseWithTimeout blocked for %s, expected prompt timeout", elapsed)
		}
		<-sessCloseEntered
		if underlyingClosed.Load() {
			t.Fatalf("underlying FlexDB closed while session teardown remained blocked")
		}

		releaseOnce.Do(func() { close(releaseSessClose) })
		if err := w.Close(); err != nil {
			t.Fatalf("Close after releasing blocked session teardown: %v", err)
		}
		if !underlyingClosed.Load() {
			t.Fatalf("expected underlying FlexDB closed after session teardown finished")
		}
	})

	t.Run("live_batch_cleaned_up_on_close_after_shutdown_seals_gate", func(t *testing.T) {
		raw, err := NewYogaDB(t.TempDir())
		if err != nil {
			t.Fatalf("NewYogaDB: %v", err)
		}
		w := raw.(*YogaDBWrapper)
		b, err := w.NewBatch()
		if err != nil {
			_ = w.Close()
			t.Fatalf("NewBatch: %v", err)
		}
		if err := b.Set([]byte("bk"), []byte("bv")); err != nil {
			_ = b.Close()
			_ = w.Close()
			t.Fatalf("batch Set: %v", err)
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- w.Close()
		}()
		waitDeadline := time.Now().Add(2 * time.Second)
		for {
			w.sessMu.Lock()
			closing := w.sessClosing
			w.sessMu.Unlock()
			if closing {
				break
			}
			if time.Now().After(waitDeadline) {
				_ = b.Close()
				<-closeDone
				t.Fatalf("timed out waiting for w.Close() to set sessClosing")
			}
			time.Sleep(time.Millisecond)
		}

		// Shutdown has sealed the gate: Commit must reject new mutations while
		// Batch.Close still tears down the underlying batch and releases its slot.
		if err := b.Commit(); !errors.Is(err, errYogaDBClosed) {
			_ = b.Close()
			<-closeDone
			t.Fatalf("Commit after shutdown started: got %v, want %v", err, errYogaDBClosed)
		}
		if err := b.Close(); err != nil {
			<-closeDone
			t.Fatalf("Batch.Close after shutdown started: %v", err)
		}
		if err := <-closeDone; err != nil {
			t.Fatalf("YogaDB Close after Batch.Close: %v", err)
		}
	})
}
