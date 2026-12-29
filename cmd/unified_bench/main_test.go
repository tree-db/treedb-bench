package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/tree-db/treedb-bench/kvstore"
	treedbadapter "github.com/tree-db/treedb-bench/kvstore/adapters/treedb"
	treedb "treedb.dev"
	treedbdb "treedb.dev/engine/db"
)

type errorBatchReaderDB struct {
	readBatchCalls int
	val            []byte
}

type fixedNameDB struct {
	name string
	val  []byte
}

type statsOnlyDB struct {
	fixedNameDB
	stats map[string]string
}

func (d *fixedNameDB) Name() string {
	return d.name
}

func (d *statsOnlyDB) Stats() map[string]string {
	out := make(map[string]string, len(d.stats))
	for k, v := range d.stats {
		out[k] = v
	}
	return out
}

func (d *fixedNameDB) Close() error {
	return nil
}

func (d *fixedNameDB) Get(key []byte) ([]byte, error) {
	return d.val, nil
}

func (d *fixedNameDB) Set(key, value []byte) error {
	d.val = append(d.val[:0], value...)
	return nil
}

func (d *fixedNameDB) Delete(key []byte) error {
	return nil
}

func (d *errorBatchReaderDB) Name() string {
	return "ReadBatchSentinel"
}

func (d *errorBatchReaderDB) Close() error {
	return nil
}

func (d *errorBatchReaderDB) Get(key []byte) ([]byte, error) {
	return d.val, nil
}

func (d *errorBatchReaderDB) Set(key, value []byte) error {
	d.val = append(d.val[:0], value...)
	return nil
}

func (d *errorBatchReaderDB) Delete(key []byte) error {
	return nil
}

func (d *errorBatchReaderDB) ReadBatch(keys [][]byte) error {
	d.readBatchCalls++
	return errors.New("readbatch should not be called for random_read_batch")
}

func (d *errorBatchReaderDB) GetMany(keys [][]byte) ([][]byte, error) {
	out := make([][]byte, len(keys))
	for i := range out {
		out[i] = d.val
	}
	return out, nil
}

type errorGetManyDB struct {
	err error
}

type errorGetManyViewDB struct {
	err error
}

func (d *errorGetManyDB) Name() string {
	return "ErrGetMany"
}

func (d *errorGetManyDB) Close() error {
	return nil
}

func (d *errorGetManyDB) Get(key []byte) ([]byte, error) {
	return nil, nil
}

func (d *errorGetManyDB) Set(key, value []byte) error {
	return nil
}

func (d *errorGetManyDB) Delete(key []byte) error {
	return nil
}

func (d *errorGetManyDB) GetMany(keys [][]byte) ([][]byte, error) {
	return nil, d.err
}

func (d *errorGetManyViewDB) Name() string {
	return "ErrGetManyView"
}

func (d *errorGetManyViewDB) Close() error {
	return nil
}

func (d *errorGetManyViewDB) Get(key []byte) ([]byte, error) {
	return nil, nil
}

func (d *errorGetManyViewDB) Set(key, value []byte) error {
	return nil
}

func (d *errorGetManyViewDB) Delete(key []byte) error {
	return nil
}

func (d *errorGetManyViewDB) GetManyView(keys [][]byte, fn kvstore.MultiGetViewFunc) error {
	return d.err
}

type errorGetDB struct {
	err error
}

func (d *errorGetDB) Name() string {
	return "ErrGet"
}

func (d *errorGetDB) Close() error {
	return nil
}

func (d *errorGetDB) Get(key []byte) ([]byte, error) {
	return nil, d.err
}

func (d *errorGetDB) Set(key, value []byte) error {
	return nil
}

func (d *errorGetDB) Delete(key []byte) error {
	return nil
}

type checkpointCountingDB struct {
	checkpointCalls int
}

func (d *checkpointCountingDB) Name() string {
	return "CheckpointCountingDB"
}

func (d *checkpointCountingDB) Close() error {
	return nil
}

func (d *checkpointCountingDB) Get(key []byte) ([]byte, error) {
	return nil, nil
}

func (d *checkpointCountingDB) Set(key, value []byte) error {
	return nil
}

func (d *checkpointCountingDB) Delete(key []byte) error {
	return nil
}

func (d *checkpointCountingDB) Checkpoint() error {
	d.checkpointCalls++
	return nil
}

type closeStatsDB struct {
	name          string
	checkpointErr error
	closeErr      error
	checkpointed  atomic.Bool
	closed        atomic.Bool
}

type checkpointStatsDB struct {
	fixedNameDB
	checkpointCalls atomic.Int64
}

type activeFlushStatsDB struct {
	fixedNameDB
	statsCalls atomic.Int64
}

func (d *closeStatsDB) Name() string { return d.name }

func (d *closeStatsDB) Close() error {
	d.closed.Store(true)
	return d.closeErr
}

func (d *closeStatsDB) Checkpoint() error {
	if d.checkpointErr != nil {
		return d.checkpointErr
	}
	d.checkpointed.Store(true)
	return nil
}

func (d *closeStatsDB) Get(key []byte) ([]byte, error) { return nil, nil }

func (d *closeStatsDB) Set(key, value []byte) error { return nil }

func (d *closeStatsDB) Delete(key []byte) error { return nil }

func (d *closeStatsDB) Stats() map[string]string {
	stats := map[string]string{
		"treedb.test.final_checkpoint_total": "0",
	}
	if d.checkpointed.Load() {
		stats["treedb.test.final_checkpoint_total"] = "1"
	}
	if d.closed.Load() {
		stats["treedb.publish.ordered_root_delta_group.root_apply_calls_total"] = "1"
		return stats
	}
	stats["treedb.publish.ordered_root_delta_group.root_apply_calls_total"] = "0"
	return stats
}

func (d *checkpointStatsDB) Checkpoint() error {
	d.checkpointCalls.Add(1)
	return nil
}

func (d *checkpointStatsDB) Stats() map[string]string {
	calls := d.checkpointCalls.Load()
	return map[string]string{
		"treedb.cache.queue_len":                                                       "0",
		"treedb.cache.queue_backlog_bytes":                                             "0",
		"treedb.cache.flush_apply.coordinator.active":                                  "0",
		"treedb.cache.flush_apply.coordinator.active_workers":                          "0",
		"treedb.cache.flush_apply.coordinator.in_flight_bytes":                         "0",
		"treedb.cache.checkpoint.active_background_flush_wait_ns_last":                 fmt.Sprintf("%d", calls*10),
		"treedb.cache.checkpoint.wait.frontier_units_at_request_last":                  fmt.Sprintf("%d", calls),
		"treedb.cache.checkpoint.stage.flush_all.total_ns":                             fmt.Sprintf("%d", calls*100),
		"treedb.flush_apply.span_native.fallback.reason.close_or_checkpoint.ops_total": fmt.Sprintf("%d", calls),
	}
}

func (d *activeFlushStatsDB) Stats() map[string]string {
	calls := d.statsCalls.Add(1)
	active := "0"
	activeWorkers := "0"
	inFlightBytes := "0"
	if calls == 1 {
		active = "1"
		activeWorkers = "1"
		inFlightBytes = "1024"
	}
	return map[string]string{
		"treedb.cache.queue_len":                               "0",
		"treedb.cache.queue_backlog_bytes":                     "0",
		"treedb.cache.flush_apply.coordinator.active":          active,
		"treedb.cache.flush_apply.coordinator.active_workers":  activeWorkers,
		"treedb.cache.flush_apply.coordinator.in_flight_bytes": inFlightBytes,
	}
}

type settleProbeDB struct {
	id       int
	probe    *settleProbeState
	setCalls atomic.Int64
}

type settleProbeState struct {
	nextID                  atomic.Int64
	writerClosedBeforeRead  atomic.Bool
	readAfterWriterCloseCnt atomic.Int64
}

func (d *settleProbeDB) Name() string { return "SettleProbe" }

func (d *settleProbeDB) Close() error {
	if d.setCalls.Load() > 0 {
		d.probe.writerClosedBeforeRead.Store(true)
	}
	return nil
}

func (d *settleProbeDB) Get(key []byte) ([]byte, error) {
	if d.probe.writerClosedBeforeRead.Load() {
		d.probe.readAfterWriterCloseCnt.Add(1)
	}
	return nil, nil
}

func (d *settleProbeDB) Set(key, value []byte) error {
	d.setCalls.Add(1)
	return nil
}

func (d *settleProbeDB) Delete(key []byte) error { return nil }

type preferGetManyDB struct {
	getCalls     int
	getManyCalls int
	val          []byte
}

type preferGetManyViewDB struct {
	getCalls         int
	getManyCalls     int
	getManyViewCalls int
	val              []byte
}

type scanViewOnlyDB struct {
	fixedNameDB
	entries        []scanViewEntry
	keyCalls       int
	valueCalls     int
	keyCopyCalls   int
	valueCopyCalls int
}

type scanViewEntry struct {
	key   []byte
	value []byte
}

type scanViewOnlyIterator struct {
	db      *scanViewOnlyDB
	entries []scanViewEntry
	idx     int
}

func (d *scanViewOnlyDB) Set(key, value []byte) error {
	d.entries = append(d.entries, scanViewEntry{
		key:   append([]byte(nil), key...),
		value: append([]byte(nil), value...),
	})
	return nil
}

func (d *scanViewOnlyDB) Iterator(start, end []byte) (kvstore.Iterator, error) {
	sorted := append([]scanViewEntry(nil), d.entries...)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i].key, sorted[j].key) < 0
	})
	filtered := sorted[:0]
	for _, entry := range sorted {
		if start != nil && bytes.Compare(entry.key, start) < 0 {
			continue
		}
		if end != nil && bytes.Compare(entry.key, end) >= 0 {
			continue
		}
		filtered = append(filtered, entry)
	}
	return &scanViewOnlyIterator{db: d, entries: filtered}, nil
}

func (d *scanViewOnlyDB) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	return nil, kvstore.ErrUnsupported
}

func (it *scanViewOnlyIterator) Valid() bool { return it.idx < len(it.entries) }
func (it *scanViewOnlyIterator) Next()       { it.idx++ }
func (it *scanViewOnlyIterator) Key() []byte {
	it.db.keyCalls++
	return it.entries[it.idx].key
}
func (it *scanViewOnlyIterator) Value() []byte {
	it.db.valueCalls++
	return it.entries[it.idx].value
}
func (it *scanViewOnlyIterator) KeyCopy(dst []byte) []byte {
	it.db.keyCopyCalls++
	return append(dst[:0], it.entries[it.idx].key...)
}
func (it *scanViewOnlyIterator) ValueCopy(dst []byte) []byte {
	it.db.valueCopyCalls++
	return append(dst[:0], it.entries[it.idx].value...)
}
func (it *scanViewOnlyIterator) Error() error { return nil }
func (it *scanViewOnlyIterator) Close() error { return nil }

type batchDeleteRangeMemoryDB struct {
	fixedNameDB
	entries          map[string]scanViewEntry
	deleteRangeCalls int
	noopDeleteRange  bool
	rangeDeleteMode  string
	events           *[]string
}

type batchDeleteRangeMemoryBatch struct {
	db      *batchDeleteRangeMemoryDB
	sets    []scanViewEntry
	deletes [][]byte
	ranges  []batchDeleteRangeMemoryRange
}

type batchDeleteRangeMemoryRange struct {
	start []byte
	end   []byte
}

type batchDeleteRangeMemoryIterator struct {
	entries []scanViewEntry
	idx     int
}

type batchWithoutRangeDB struct {
	fixedNameDB
	newBatchCalls int
	setCalls      int
}

type batchWithoutRangeBatch struct {
	db *batchWithoutRangeDB
}

func newBatchDeleteRangeMemoryDB(name string) *batchDeleteRangeMemoryDB {
	return &batchDeleteRangeMemoryDB{
		fixedNameDB: fixedNameDB{name: name},
		entries:     make(map[string]scanViewEntry),
	}
}

func (d *batchDeleteRangeMemoryDB) Set(key, value []byte) error {
	d.entries[string(key)] = scanViewEntry{key: append([]byte(nil), key...), value: append([]byte(nil), value...)}
	return nil
}

func (d *batchDeleteRangeMemoryDB) Get(key []byte) ([]byte, error) {
	entry, ok := d.entries[string(key)]
	if !ok {
		return nil, nil
	}
	return append([]byte(nil), entry.value...), nil
}

func (d *batchDeleteRangeMemoryDB) Delete(key []byte) error {
	delete(d.entries, string(key))
	return nil
}

func (d *batchDeleteRangeMemoryDB) NewBatch() (kvstore.Batch, error) {
	return &batchDeleteRangeMemoryBatch{db: d}, nil
}

func (d *batchDeleteRangeMemoryDB) RangeDeleteMode() string {
	if d.rangeDeleteMode != "" {
		return d.rangeDeleteMode
	}
	return kvstore.RangeDeleteModeNative
}

func (d *batchDeleteRangeMemoryDB) Iterator(start, end []byte) (kvstore.Iterator, error) {
	entries := make([]scanViewEntry, 0, len(d.entries))
	for _, entry := range d.entries {
		if start != nil && bytes.Compare(entry.key, start) < 0 {
			continue
		}
		if end != nil && bytes.Compare(entry.key, end) >= 0 {
			continue
		}
		entries = append(entries, scanViewEntry{key: append([]byte(nil), entry.key...), value: append([]byte(nil), entry.value...)})
	}
	sort.Slice(entries, func(i, j int) bool {
		return bytes.Compare(entries[i].key, entries[j].key) < 0
	})
	return &batchDeleteRangeMemoryIterator{entries: entries}, nil
}

func (d *batchDeleteRangeMemoryDB) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	return nil, kvstore.ErrUnsupported
}

func (b *batchDeleteRangeMemoryBatch) Set(key, value []byte) error {
	if b.db.events != nil {
		*b.db.events = append(*b.db.events, "set")
	}
	b.sets = append(b.sets, scanViewEntry{key: append([]byte(nil), key...), value: append([]byte(nil), value...)})
	return nil
}

func (b *batchDeleteRangeMemoryBatch) Delete(key []byte) error {
	b.deletes = append(b.deletes, append([]byte(nil), key...))
	return nil
}

func (b *batchDeleteRangeMemoryBatch) DeleteRange(start, end []byte) error {
	b.db.deleteRangeCalls++
	if b.db.events != nil {
		*b.db.events = append(*b.db.events, "delete_range")
	}
	if b.db.noopDeleteRange {
		return nil
	}
	b.ranges = append(b.ranges, batchDeleteRangeMemoryRange{
		start: append([]byte(nil), start...),
		end:   append([]byte(nil), end...),
	})
	return nil
}

func (b *batchDeleteRangeMemoryBatch) Commit() error {
	for _, entry := range b.sets {
		b.db.entries[string(entry.key)] = scanViewEntry{key: append([]byte(nil), entry.key...), value: append([]byte(nil), entry.value...)}
	}
	for _, key := range b.deletes {
		delete(b.db.entries, string(key))
	}
	for _, r := range b.ranges {
		for key, entry := range b.db.entries {
			if r.start != nil && bytes.Compare(entry.key, r.start) < 0 {
				continue
			}
			if r.end != nil && bytes.Compare(entry.key, r.end) >= 0 {
				continue
			}
			delete(b.db.entries, key)
		}
	}
	return nil
}

func (b *batchDeleteRangeMemoryBatch) CommitSync() error { return b.Commit() }
func (b *batchDeleteRangeMemoryBatch) Close() error      { return nil }

func (it *batchDeleteRangeMemoryIterator) Valid() bool { return it.idx < len(it.entries) }
func (it *batchDeleteRangeMemoryIterator) Next()       { it.idx++ }
func (it *batchDeleteRangeMemoryIterator) Key() []byte { return it.entries[it.idx].key }
func (it *batchDeleteRangeMemoryIterator) Value() []byte {
	return it.entries[it.idx].value
}
func (it *batchDeleteRangeMemoryIterator) KeyCopy(dst []byte) []byte {
	return append(dst[:0], it.Key()...)
}
func (it *batchDeleteRangeMemoryIterator) ValueCopy(dst []byte) []byte {
	return append(dst[:0], it.Value()...)
}
func (it *batchDeleteRangeMemoryIterator) Error() error { return nil }
func (it *batchDeleteRangeMemoryIterator) Close() error { return nil }

func (d *batchWithoutRangeDB) NewBatch() (kvstore.Batch, error) {
	d.newBatchCalls++
	return &batchWithoutRangeBatch{db: d}, nil
}

func (b *batchWithoutRangeBatch) Set(key, value []byte) error {
	b.db.setCalls++
	return nil
}

func (b *batchWithoutRangeBatch) Delete(key []byte) error { return nil }
func (b *batchWithoutRangeBatch) Commit() error           { return nil }
func (b *batchWithoutRangeBatch) CommitSync() error       { return nil }
func (b *batchWithoutRangeBatch) Close() error            { return nil }

type countingReadSnapshotDB struct {
	getCalls               atomic.Int64
	setCalls               atomic.Int64
	acquireSnapshotCalls   atomic.Int64
	snapshotGetCalls       atomic.Int64
	snapshotGetAppendCalls atomic.Int64
	snapshotCloseCalls     atomic.Int64
	valLen                 atomic.Int64
}

type countingReadSnapshot struct {
	parent *countingReadSnapshotDB
}

func (d *countingReadSnapshotDB) Name() string {
	return "SnapshotCounter"
}

func (d *countingReadSnapshotDB) Close() error {
	return nil
}

func (d *countingReadSnapshotDB) Get(key []byte) ([]byte, error) {
	d.getCalls.Add(1)
	if n := int(d.valLen.Load()); n > 0 {
		return make([]byte, n), nil
	}
	return nil, nil
}

func (d *countingReadSnapshotDB) Set(key, value []byte) error {
	d.setCalls.Add(1)
	d.valLen.Store(int64(len(value)))
	return nil
}

func (d *countingReadSnapshotDB) Delete(key []byte) error {
	return nil
}

func (d *countingReadSnapshotDB) AcquireReadSnapshot() (kvstore.ReadSnapshot, error) {
	d.acquireSnapshotCalls.Add(1)
	return &countingReadSnapshot{parent: d}, nil
}

func (s *countingReadSnapshot) Get(key []byte) ([]byte, error) {
	s.parent.snapshotGetCalls.Add(1)
	if n := int(s.parent.valLen.Load()); n > 0 {
		return make([]byte, n), nil
	}
	return nil, nil
}

func (s *countingReadSnapshot) GetAppend(key, dst []byte) ([]byte, error) {
	s.parent.snapshotGetAppendCalls.Add(1)
	if n := int(s.parent.valLen.Load()); n > 0 {
		for i := 0; i < n; i++ {
			dst = append(dst, 0)
		}
	}
	return dst, nil
}

func (s *countingReadSnapshot) Close() error {
	s.parent.snapshotCloseCalls.Add(1)
	return nil
}

func (d *preferGetManyDB) Name() string {
	return "PreferGetMany"
}

func (d *preferGetManyDB) Close() error {
	return nil
}

func (d *preferGetManyDB) Get(key []byte) ([]byte, error) {
	d.getCalls++
	return nil, errors.New("get should not be called when GetMany is available")
}

func (d *preferGetManyDB) Set(key, value []byte) error {
	d.val = append(d.val[:0], value...)
	return nil
}

func (d *preferGetManyDB) Delete(key []byte) error {
	return nil
}

func (d *preferGetManyDB) GetMany(keys [][]byte) ([][]byte, error) {
	d.getManyCalls++
	out := make([][]byte, len(keys))
	for i := range out {
		out[i] = d.val
	}
	return out, nil
}

func (d *preferGetManyViewDB) Name() string {
	return "PreferGetManyView"
}

func (d *preferGetManyViewDB) Close() error {
	return nil
}

func (d *preferGetManyViewDB) Get(key []byte) ([]byte, error) {
	d.getCalls++
	return nil, errors.New("get should not be called when GetManyView is available")
}

func (d *preferGetManyViewDB) Set(key, value []byte) error {
	d.val = append(d.val[:0], value...)
	return nil
}

func (d *preferGetManyViewDB) Delete(key []byte) error {
	return nil
}

func (d *preferGetManyViewDB) GetMany(keys [][]byte) ([][]byte, error) {
	d.getManyCalls++
	return nil, errors.New("GetMany should not be called when GetManyView is available")
}

func (d *preferGetManyViewDB) GetManyView(keys [][]byte, fn kvstore.MultiGetViewFunc) error {
	d.getManyViewCalls++
	for i, key := range keys {
		if err := fn(i, key, d.val, d.val != nil); err != nil {
			return err
		}
	}
	return nil
}

func runRandomReadBatchErrorCase(t *testing.T, dbName string, factory DBFactory, want error) {
	t.Helper()
	RegisterHiddenDB(dbName, factory)

	_, err := runBenchmark(BenchConfig{
		Keys:         256,
		ValueSize:    16,
		BatchSize:    64,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "random_read_batch",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err == nil {
		t.Fatalf("expected random_read_batch error wrapping %v, got nil", want)
	}
	if !errors.Is(err, want) {
		t.Fatalf("expected random_read_batch error wrapping %v, got %v", want, err)
	}
	if !strings.Contains(err.Error(), "random_read_batch") {
		t.Fatalf("expected random_read_batch context in error, got %v", err)
	}
}

func TestRunBenchmark_PreloadsForReadAndScanOnly(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "read_rand,full_scan,prefix_scan",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	full := run.Results["full_scan"]["TreeDB"]
	prefix := run.Results["prefix_scan"]["TreeDB"]
	if math.IsNaN(full) || full <= 0 {
		t.Fatalf("expected full_scan > 0, got %v", full)
	}
	if math.IsNaN(prefix) || prefix <= 0 {
		t.Fatalf("expected prefix_scan > 0, got %v", prefix)
	}
}

func TestRunBenchmark_ScansUseIteratorViewsNotCopies(t *testing.T) {
	var db *scanViewOnlyDB
	const dbName = "scan_view_only"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = &scanViewOnlyDB{fixedNameDB: fixedNameDB{name: "ScanViewOnly"}}
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:         64,
		ValueSize:    16,
		BatchSize:    16,
		RangeQueries: 8,
		RangeSpan:    4,
		DBsArg:       dbName,
		TestsArg:     "full_scan,prefix_scan",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	if db.keyCopyCalls != 0 || db.valueCopyCalls != 0 {
		t.Fatalf("scan benchmarks should use Key()/Value() views, got KeyCopy=%d ValueCopy=%d", db.keyCopyCalls, db.valueCopyCalls)
	}
	if db.keyCalls == 0 || db.valueCalls == 0 {
		t.Fatalf("expected Key()/Value() view calls, got Key=%d Value=%d", db.keyCalls, db.valueCalls)
	}
	if got := run.Results["full_scan"][db.Name()]; math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected full_scan > 0, got %v", got)
	}
	if got := run.Results["prefix_scan"][db.Name()]; math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected prefix_scan > 0, got %v", got)
	}
}

func TestRunBenchmark_RandomReadBatch_Smoke(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    128,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb,leveldb",
		TestsArg:     "sequential_write,random_read_batch",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	for _, dbName := range []string{"TreeDB", "LevelDB"} {
		got := run.Results["random_read_batch"][dbName]
		if math.IsNaN(got) || got <= 0 {
			t.Fatalf("expected random_read_batch > 0 for %s, got %v", dbName, got)
		}
	}
}

func TestRunBenchmark_BatchWriteSteady_Smoke(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    128,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "batch_write_steady",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	got, ok := run.Results["batch_write_steady"]["TreeDB"]
	if !ok {
		t.Fatalf("expected batch_write_steady result for TreeDB")
	}
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected batch_write_steady > 0 for TreeDB, got %v", got)
	}
}

func TestRunBenchmarkBatchWriteSteadyCPUProfileMatchesTimedSpan(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	var events []string
	const dbName = "batch_write_steady_profile_timed_span"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("BatchWriteSteadyProfileTimedSpan")
		db.events = &events
		return db, nil
	})

	profileTmpDir := t.TempDir()
	newProfilePath := func(prefix string) (string, error) {
		f, err := os.CreateTemp(profileTmpDir, prefix+"_*.pprof")
		if err != nil {
			return "", err
		}
		path := f.Name()
		if err := f.Close(); err != nil {
			_ = os.Remove(path)
			return "", err
		}
		return path, nil
	}
	profileHooks := &benchmarkProfileHooks{
		startCPUProfile: func(_ io.Writer) error {
			events = append(events, "cpu_start")
			return nil
		},
		stopCPUProfile: func() {
			events = append(events, "cpu_stop")
		},
		writeAllocsSnapshotTemp: func(prefix string) (string, error) {
			events = append(events, prefix)
			return newProfilePath(prefix)
		},
		writeAllocsDeltaProfile: func(_, _, _ string) error {
			events = append(events, "alloc_delta")
			return nil
		},
	}

	_, err := runBenchmark(BenchConfig{
		Keys:          64,
		ValueSize:     8,
		BatchSize:     16,
		DBsArg:        dbName,
		TestsArg:      "batch_write_steady",
		KeepDir:       false,
		Progress:      false,
		SeedUsed:      1,
		CPUProfile:    filepath.Join(t.TempDir(), "cpu"),
		AllocsProfile: filepath.Join(t.TempDir(), "allocs"),
		profileHooks:  profileHooks,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatal("expected batch-write test DB")
	}

	firstIndex := func(target string) int {
		for i, event := range events {
			if event == target {
				return i
			}
		}
		return -1
	}
	lastIndex := func(target string) int {
		for i := len(events) - 1; i >= 0; i-- {
			if events[i] == target {
				return i
			}
		}
		return -1
	}
	allocBase := firstIndex("unified_bench_allocs_base")
	cpuStart := firstIndex("cpu_start")
	firstSet := firstIndex("set")
	lastSet := lastIndex("set")
	cpuStop := firstIndex("cpu_stop")
	allocAfter := firstIndex("unified_bench_allocs_after")
	if allocBase < 0 || cpuStart < 0 || firstSet < 0 || lastSet < 0 || cpuStop < 0 || allocAfter < 0 {
		t.Fatalf("missing expected profile/write events: %v", events)
	}
	if !(allocBase < cpuStart && cpuStart < firstSet && lastSet < cpuStop && cpuStop < allocAfter) {
		t.Fatalf("CPU profile must wrap only the timed batch-write span: %v", events)
	}
}

func TestNormalizeTests_BatchDeleteRangeAliases(t *testing.T) {
	got := normalizeTests(parseList("delete_range,batch_range_delete,batch_delete_range"))
	want := []string{"batch_delete_range"}
	if len(got) != len(want) {
		t.Fatalf("unexpected len: got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpected normalize result: got=%v want=%v", got, want)
		}
	}
}

func TestNormalizeTests_AllWithBatchDeleteRangeAlias(t *testing.T) {
	got := normalizeTests(parseList("all,delete_range,batch_delete_range"))
	want := []string{"all", "batch_delete_range"}
	if len(got) != len(want) {
		t.Fatalf("unexpected len: got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpected normalize result: got=%v want=%v", got, want)
		}
	}
}

func TestRunBenchmark_BatchDeleteRange_UsesBatchCapabilityAndReports(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	const dbName = "batch_delete_range_memory"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("BatchDeleteRangeMemory")
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:                      64,
		ValueSize:                 8,
		BatchSize:                 16,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    dbName,
		TestsArg:                  "batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	if !contains(run.TestOrder, "batch_delete_range") {
		t.Fatalf("expected batch_delete_range in test order, got %v", run.TestOrder)
	}
	if got, want := db.deleteRangeCalls, 8; got != want {
		t.Fatalf("DeleteRange calls=%d want %d", got, want)
	}
	gotResult := run.Results["batch_delete_range"][db.Name()]
	if math.IsNaN(gotResult) || gotResult <= 0 {
		t.Fatalf("expected batch_delete_range result > 0, got %v", gotResult)
	}
	report := run.BatchDeleteRange["batch_delete_range"][db.Name()]
	if report.Mode != kvstore.RangeDeleteModeNative || report.LoadedKeys != 64 || report.RangeWidth != 8 || report.RangesPerBatch != 2 || report.RangeCount != 8 || report.AffectedKeys != 64 || report.ValueSize != 8 || report.Validation != "passed" {
		t.Fatalf("unexpected batch_delete_range report: %+v", report)
	}
	if report.RangeOpsPerSec != gotResult || report.AffectedKeysPerSec <= report.RangeOpsPerSec {
		t.Fatalf("unexpected throughput metrics: result=%v report=%+v", gotResult, report)
	}
}

func TestRunBenchmark_BatchDeleteRangeDoesNotSuppressPreloadForEarlierReads(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	const dbName = "batch_delete_range_after_read"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("BatchDeleteRangeAfterRead")
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:                      64,
		ValueSize:                 8,
		BatchSize:                 16,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		ReadRequireHit:            true,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    dbName,
		TestsArg:                  "random_read,batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil || db.deleteRangeCalls == 0 {
		t.Fatalf("expected explicit batch_delete_range to run after preloaded read, db=%v", db)
	}
	got := run.Results["random_read"][db.Name()]
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected preloaded random_read > 0 before batch_delete_range, got %v", got)
	}
}

func TestRunBenchmark_BatchDeleteRange_SkipsUnsupportedBeforeLoad(t *testing.T) {
	var db *batchWithoutRangeDB
	const dbName = "batch_without_range"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = &batchWithoutRangeDB{fixedNameDB: fixedNameDB{name: "BatchWithoutRange"}}
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:                      64,
		ValueSize:                 8,
		BatchSize:                 16,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    dbName,
		TestsArg:                  "batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	if db.newBatchCalls != 1 {
		t.Fatalf("expected only capability probe batch, got %d NewBatch calls", db.newBatchCalls)
	}
	if db.setCalls != 0 {
		t.Fatalf("unsupported DeleteRange batch should not preload keys, got %d Set calls", db.setCalls)
	}
	if got := run.Results["batch_delete_range"][db.Name()]; !math.IsNaN(got) {
		t.Fatalf("unsupported DeleteRange batch result=%v want NaN", got)
	}
	if report := run.BatchDeleteRange["batch_delete_range"][db.Name()]; report.Mode != "" {
		t.Fatalf("unsupported DeleteRange batch should not report metrics, got %+v", report)
	}
}

func TestRunBenchmark_BatchDeleteRange_WrappersSmoke(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:                      256,
		ValueSize:                 16,
		BatchSize:                 32,
		BatchDeleteRangeWidth:     16,
		BatchDeleteRangesPerBatch: 4,
		BatchDeleteRangeValidate:  true,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    "treedb,pebble,leveldb",
		TestsArg:                  "batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	wantModes := map[string]string{
		"TreeDB":  kvstore.RangeDeleteModeNative,
		"Pebble":  kvstore.RangeDeleteModeNative,
		"LevelDB": kvstore.RangeDeleteModeFallbackIteratorDelete,
	}
	for dbName, wantMode := range wantModes {
		got := run.Results["batch_delete_range"][dbName]
		if math.IsNaN(got) || got <= 0 {
			t.Fatalf("expected batch_delete_range > 0 for %s, got %v", dbName, got)
		}
		report := run.BatchDeleteRange["batch_delete_range"][dbName]
		if report.Mode != wantMode {
			t.Fatalf("%s mode=%q want %q (report=%+v)", dbName, report.Mode, wantMode, report)
		}
		if report.AffectedKeysPerSec <= 0 || report.RangeOpsPerSec <= 0 || report.Validation != "passed" {
			t.Fatalf("%s missing throughput/validation report: %+v", dbName, report)
		}
	}
}

func TestRunBenchmark_BatchDeleteRangeValidationCatchesFailedDeletes(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	const dbName = "batch_delete_range_noop"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("BatchDeleteRangeNoop")
		db.noopDeleteRange = true
		return db, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:                      32,
		ValueSize:                 8,
		BatchSize:                 16,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    dbName,
		TestsArg:                  "batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err == nil || !strings.Contains(err.Error(), "batch_delete_range validation") || !strings.Contains(err.Error(), "live key") {
		t.Fatalf("expected validation failure, got %v", err)
	}
	if db == nil || db.deleteRangeCalls == 0 {
		t.Fatalf("expected DeleteRange to be attempted, db=%v", db)
	}
}

func TestBatchDeleteRangeReportingVisibleInMarkdownAndJSON(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	const dbName = "batch_delete_range_reporting"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("BatchDeleteRangeReporting")
		db.rangeDeleteMode = kvstore.RangeDeleteModeFallbackIteratorDelete
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:                      64,
		ValueSize:                 8,
		BatchSize:                 16,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    dbName,
		TestsArg:                  "batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	md := renderMarkdownSingle(run)
	for _, want := range []string{"Batch DeleteRange Metrics", "range_ops/s", "affected_keys/s", "fallback_iterator_delete", "batch-delete-range-width"} {
		if !strings.Contains(md, want) {
			t.Fatalf("markdown missing %q:\n%s", want, md)
		}
	}

	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "benchprof_results.json")
	mdPath := filepath.Join(dir, "benchprof_results.md")
	if err := writeBenchprofArtifactsToPaths(jsonPath, mdPath, "native-fastpath", []BenchRun{run}); err != nil {
		t.Fatalf("writeBenchprofArtifactsToPaths: %v", err)
	}
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json: %v", err)
	}
	for _, want := range []string{"\"batch_delete_range\"", "\"affected_keys_per_sec\"", "\"ranges_per_batch\"", "fallback_iterator_delete"} {
		if !strings.Contains(string(data), want) {
			t.Fatalf("json missing %q:\n%s", want, data)
		}
	}
}

func TestRenderGethHotKVSummary(t *testing.T) {
	const treeName = "TreeDB (public cached command_wal_v1)"
	run := BenchRun{
		Instances: []*DBInstance{
			{Wrapper: &fixedNameDB{name: treeName}},
			{Wrapper: &fixedNameDB{name: "Pebble"}},
		},
		Results: map[string]map[string]float64{
			"sequential_write": {treeName: 1000, "Pebble": 2000},
			"random_read":      {treeName: 3000, "Pebble": 4000},
			"full_scan":        {treeName: 5000, "Pebble": 6000},
		},
		BatchDeleteRange: map[string]map[string]batchDeleteRangeReport{
			"batch_delete_range": {
				treeName: {AffectedKeysPerSec: 7000},
				"Pebble": {AffectedKeysPerSec: 8000},
			},
		},
		DiskUsage: map[string]dirDiskUsage{
			treeName: {TotalBytes: 9000},
			"Pebble": {TotalBytes: 10000},
		},
	}

	out := renderGethHotKVSummary(run)
	for _, want := range []string{
		"| engine | write ops/sec | read ops/sec | iterate keys/sec | DeleteRange keys/sec | size bytes |",
		"| TreeDB | 1,000 | 3,000 | 5,000 | 7,000 | 9,000 |",
		"| Pebble | 2,000 | 4,000 | 6,000 | 8,000 | 10,000 |",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("summary missing %q:\n%s", want, out)
		}
	}
}

func TestRunGethHotKVSuiteWritesBenchprofArtifacts(t *testing.T) {
	const dbName = "geth_hot_kv_artifacts_memory"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		return newBatchDeleteRangeMemoryDB("GethHotKVArtifactsMemory"), nil
	})

	oldProfileDir := *profileDir
	oldPathLabel := *pathLabel
	oldExplicit := explicitFlags
	defer func() {
		*profileDir = oldProfileDir
		*pathLabel = oldPathLabel
		explicitFlags = oldExplicit
	}()

	dir := t.TempDir()
	*profileDir = dir
	*pathLabel = "native-fastpath"
	explicitFlags = map[string]bool{
		"keys":                          true,
		"dbs":                           true,
		"test":                          true,
		"val-pattern":                   true,
		"batch-delete-range-width":      true,
		"batch-delete-ranges-per-batch": true,
		"batch-delete-range-validate":   true,
		"read-require-hit":              true,
	}

	out, err := runGethHotKVSuite(BenchConfig{
		Keys:                      16,
		ValueSize:                 8,
		BatchSize:                 8,
		ValuePattern:              "random",
		DBsArg:                    dbName,
		TestsArg:                  "sequential_write,random_read,full_scan,batch_delete_range",
		BatchDeleteRangeWidth:     4,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		ReadRequireHit:            true,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runGethHotKVSuite: %v", err)
	}
	if !strings.Contains(out, "# unified_bench suite: geth_hot_kv") {
		t.Fatalf("suite output missing title:\n%s", out)
	}
	for _, name := range []string{"benchprof_results.json", "benchprof_results.md"} {
		path := filepath.Join(dir, name)
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("expected %s: %v", path, err)
		}
	}
}

func TestRunBenchmark_BatchDeleteRangeProfilesExcludePreload(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	var events []string
	const dbName = "batch_delete_range_profile_excludes_preload"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("BatchDeleteRangeProfileExcludesPreload")
		db.events = &events
		return db, nil
	})

	profileTmpDir := t.TempDir()
	newProfilePath := func(prefix string) (string, error) {
		f, err := os.CreateTemp(profileTmpDir, prefix+"_*.pprof")
		if err != nil {
			return "", err
		}
		path := f.Name()
		if err := f.Close(); err != nil {
			_ = os.Remove(path)
			return "", err
		}
		return path, nil
	}
	profileHooks := &benchmarkProfileHooks{
		startCPUProfile: func(_ io.Writer) error {
			events = append(events, "cpu_start")
			return nil
		},
		stopCPUProfile: func() {
			events = append(events, "cpu_stop")
		},
		writeAllocsSnapshotTemp: func(prefix string) (string, error) {
			events = append(events, prefix)
			return newProfilePath(prefix)
		},
		writeAllocsDeltaProfile: func(basePath, afterPath, outPath string) error {
			events = append(events, "alloc_delta")
			return nil
		},
	}

	_, err := runBenchmark(BenchConfig{
		Keys:                      64,
		ValueSize:                 8,
		BatchSize:                 16,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		RangeQueries:              0,
		RangeSpan:                 0,
		DBsArg:                    dbName,
		TestsArg:                  "batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
		CPUProfile:                filepath.Join(t.TempDir(), "cpu"),
		AllocsProfile:             filepath.Join(t.TempDir(), "allocs"),
		profileHooks:              profileHooks,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil || db.deleteRangeCalls == 0 {
		t.Fatalf("expected DeleteRange calls, db=%v events=%v", db, events)
	}

	firstIndex := func(target string) int {
		for i, event := range events {
			if event == target {
				return i
			}
		}
		return -1
	}
	lastIndex := func(target string) int {
		for i := len(events) - 1; i >= 0; i-- {
			if events[i] == target {
				return i
			}
		}
		return -1
	}
	lastSet := lastIndex("set")
	cpuStart := firstIndex("cpu_start")
	allocBase := firstIndex("unified_bench_allocs_base")
	firstDeleteRange := firstIndex("delete_range")
	if lastSet < 0 || cpuStart < 0 || allocBase < 0 || firstDeleteRange < 0 {
		t.Fatalf("missing expected events: %v", events)
	}
	if lastSet > cpuStart || lastSet > allocBase {
		t.Fatalf("preload Set events should finish before profile starts/baselines, events=%v", events)
	}
	if firstDeleteRange < cpuStart || firstDeleteRange < allocBase {
		t.Fatalf("DeleteRange should run after profile starts/baselines, events=%v", events)
	}
}

func TestRunBenchmark_RandomReadBatch_DoesNotCallReadBatch(t *testing.T) {
	var db *errorBatchReaderDB
	const dbName = "random_read_batch_ignore_readbatch"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = &errorBatchReaderDB{}
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:         256,
		ValueSize:    16,
		BatchSize:    64,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "random_read_batch",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	if db.readBatchCalls != 0 {
		t.Fatalf("expected ReadBatch to be unused, got %d calls", db.readBatchCalls)
	}
	got := run.Results["random_read_batch"][db.Name()]
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected random_read_batch > 0 for %s, got %v", db.Name(), got)
	}
}

func TestRunBenchmark_RandomReadBatch_PrefersGetManyOverGet(t *testing.T) {
	var db *preferGetManyDB
	const dbName = "random_read_batch_prefer_getmany"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = &preferGetManyDB{}
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:         257,
		ValueSize:    16,
		BatchSize:    64,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "random_read_batch",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	if db.getCalls != 0 {
		t.Fatalf("expected Get to be unused when GetMany is implemented, got %d calls", db.getCalls)
	}
	if db.getManyCalls == 0 {
		t.Fatalf("expected GetMany to be called at least once")
	}
	got := run.Results["random_read_batch"][db.Name()]
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected random_read_batch > 0 for %s, got %v", db.Name(), got)
	}
}

func TestRunBenchmark_RandomReadBatch_PrefersGetManyViewOverGetMany(t *testing.T) {
	var db *preferGetManyViewDB
	const dbName = "random_read_batch_prefer_getmanyview"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = &preferGetManyViewDB{}
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:         257,
		ValueSize:    16,
		BatchSize:    64,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "random_read_batch",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	if db.getCalls != 0 || db.getManyCalls != 0 {
		t.Fatalf("expected Get/GetMany to be unused when GetManyView is implemented, get=%d getmany=%d", db.getCalls, db.getManyCalls)
	}
	if db.getManyViewCalls == 0 {
		t.Fatalf("expected GetManyView to be called at least once")
	}
	got := run.Results["random_read_batch"][db.Name()]
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected random_read_batch > 0 for %s, got %v", db.Name(), got)
	}
}

func TestRunBenchmark_RandomReadBatch_PropagatesGetManyViewError(t *testing.T) {
	want := errors.New("getmanyview forced failure")
	runRandomReadBatchErrorCase(t, "random_read_batch_error_db_getmanyview", func(_ string) (kvstore.DB, error) {
		return &errorGetManyViewDB{err: want}, nil
	}, want)
}

func TestRunBenchmark_RandomReadBatch_PropagatesGetManyError(t *testing.T) {
	want := errors.New("getmany forced failure")
	runRandomReadBatchErrorCase(t, "random_read_batch_error_db_getmany", func(_ string) (kvstore.DB, error) {
		return &errorGetManyDB{err: want}, nil
	}, want)
}

func TestRunBenchmark_RandomReadBatch_PropagatesGetError(t *testing.T) {
	want := errors.New("get forced failure")
	runRandomReadBatchErrorCase(t, "random_read_batch_error_db_get", func(_ string) (kvstore.DB, error) {
		return &errorGetDB{err: want}, nil
	}, want)
}

func TestRunBenchmark_RandomReadParallel_Smoke(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    128,
		ReadWorkers:  4,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb,leveldb",
		TestsArg:     "sequential_write,random_read_parallel",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	for _, dbName := range []string{"TreeDB", "LevelDB"} {
		got := run.Results["random_read_parallel"][dbName]
		if math.IsNaN(got) || got <= 0 {
			t.Fatalf("expected random_read_parallel > 0 for %s, got %v", dbName, got)
		}
	}
}

func TestRunBenchmark_RandomReadParallelAcquireSnapshot_Smoke(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    128,
		ReadWorkers:  4,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write,random_read_parallel_acquire_snapshot",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	got := run.Results["random_read_parallel_acquire_snapshot"]["TreeDB"]
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected random_read_parallel_acquire_snapshot > 0 for TreeDB, got %v", got)
	}
}

func TestRunBenchmark_RandomReadParallelAcquireSnapshot_UsesSnapshots(t *testing.T) {
	var db *countingReadSnapshotDB
	const dbName = "random_read_parallel_snapshot_counter"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = &countingReadSnapshotDB{}
		return db, nil
	})

	cfg := BenchConfig{
		Keys:         512,
		ValueSize:    16,
		BatchSize:    64,
		ReadWorkers:  4,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "sequential_write,random_read_parallel_acquire_snapshot",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	}
	run, err := runBenchmark(cfg)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected test DB instance")
	}
	workers := cfg.ReadWorkers
	if workers <= 0 {
		workers = 1
	}
	expectedAcquires := int64(1 + cfg.Keys*workers) // one probe + one per read op
	if got := db.acquireSnapshotCalls.Load(); got != expectedAcquires {
		t.Fatalf("expected AcquireReadSnapshot calls=%d, got=%d", expectedAcquires, got)
	}
	if got := db.snapshotGetAppendCalls.Load(); got == 0 {
		t.Fatalf("expected snapshot GetAppend to be called, got=%d", got)
	}
	if gotGet := db.getCalls.Load(); gotGet != 0 {
		t.Fatalf("expected DB Get to be unused in snapshot benchmark path, got=%d calls", gotGet)
	}
	if gotClose := db.snapshotCloseCalls.Load(); gotClose != expectedAcquires {
		t.Fatalf("expected snapshot closes=%d, got=%d", expectedAcquires, gotClose)
	}

	got := run.Results["random_read_parallel_acquire_snapshot"][db.Name()]
	if math.IsNaN(got) || got <= 0 {
		t.Fatalf("expected random_read_parallel_acquire_snapshot > 0 for %s, got %v", db.Name(), got)
	}
}

func TestRunBenchmark_TreeDBPerfCapturesSnapshotMetrics(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         256,
		ValueSize:    16,
		BatchSize:    64,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write,random_read_parallel_acquire_snapshot",
		KeepDir:      false,
		Progress:     false,
		ReadWorkers:  4,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	perTest, ok := run.TreeDBPerf["random_read_parallel_acquire_snapshot"]
	if !ok {
		t.Fatalf("expected TreeDB perf entry for snapshot benchmark")
	}
	perf, ok := perTest["TreeDB"]
	if !ok {
		t.Fatalf("expected TreeDB perf metrics for snapshot benchmark")
	}
	if perf.Snapshot.AcquireCalls == 0 {
		t.Fatalf("expected snapshot acquire calls > 0, got 0")
	}
	if perf.Snapshot.CloseCalls == 0 {
		t.Fatalf("expected snapshot close calls > 0, got 0")
	}
	if perf.Snapshot.AcquireTotalNanos == 0 {
		t.Fatalf("expected snapshot acquire time > 0")
	}
	if perf.Snapshot.CloseTotalNanos == 0 {
		t.Fatalf("expected snapshot close time > 0")
	}
}

func TestNormalizeTests_ReadRandomBatchAliases(t *testing.T) {
	got := normalizeTests(parseList("read_rand_batch,read_random_batch,random_read_batch"))
	want := []string{"random_read_batch"}
	if len(got) != len(want) {
		t.Fatalf("unexpected len: got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpected normalize result: got=%v want=%v", got, want)
		}
	}
}

func TestNormalizeTests_ReadRandomParallelAlias(t *testing.T) {
	got := normalizeTests(parseList("read_rand_parallel,random_read_parallel"))
	want := []string{"random_read_parallel"}
	if len(got) != len(want) {
		t.Fatalf("unexpected len: got=%v want=%v", got, want)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("unexpected normalize result: got=%v want=%v", got, want)
		}
	}
}

func TestRunBenchmark_AllExcludesBatchDeleteRangeAndIncludesRandomReadParallel(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		ReadWorkers:  2,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb,leveldb",
		TestsArg:     "all",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	if contains(run.TestOrder, "batch_delete_range") {
		t.Fatalf("default all suite must not include destructive batch_delete_range before read/scan tests: %v", run.TestOrder)
	}
	for _, want := range []string{"random_read", "random_read_parallel", "random_read_parallel_acquire_snapshot", "random_read_batch", "full_scan", "prefix_scan"} {
		if !contains(run.TestOrder, want) {
			t.Fatalf("default all suite missing %s: %v", want, run.TestOrder)
		}
	}

	for _, dbName := range []string{"TreeDB", "LevelDB"} {
		got, ok := run.Results["random_read_parallel"][dbName]
		if !ok {
			t.Fatalf("expected random_read_parallel result for %s", dbName)
		}
		if math.IsNaN(got) || got <= 0 {
			t.Fatalf("expected random_read_parallel > 0 for %s, got %v", dbName, got)
		}

		gotSnap, ok := run.Results["random_read_parallel_acquire_snapshot"][dbName]
		if !ok {
			t.Fatalf("expected random_read_parallel_acquire_snapshot result for %s", dbName)
		}
		if math.IsNaN(gotSnap) || gotSnap <= 0 {
			t.Fatalf("expected random_read_parallel_acquire_snapshot > 0 for %s, got %v", dbName, gotSnap)
		}
	}
}

func TestRunBenchmark_AllWithExplicitBatchDeleteRangeRunsAfterReadScans(t *testing.T) {
	var db *batchDeleteRangeMemoryDB
	const dbName = "all_plus_batch_delete_range"
	RegisterHiddenDB(dbName, func(_ string) (kvstore.DB, error) {
		db = newBatchDeleteRangeMemoryDB("AllPlusBatchDeleteRange")
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:                      64,
		ValueSize:                 8,
		BatchSize:                 16,
		ReadWorkers:               2,
		RangeQueries:              8,
		RangeSpan:                 4,
		BatchDeleteRangeWidth:     8,
		BatchDeleteRangesPerBatch: 2,
		BatchDeleteRangeValidate:  true,
		DBsArg:                    dbName,
		TestsArg:                  "all,batch_delete_range",
		KeepDir:                   false,
		Progress:                  false,
		SeedUsed:                  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil || db.deleteRangeCalls == 0 {
		t.Fatalf("expected explicit batch_delete_range to run, db=%v", db)
	}

	deleteIdx := -1
	for i, testName := range run.TestOrder {
		if testName == "batch_delete_range" {
			deleteIdx = i
			break
		}
	}
	if deleteIdx < 0 {
		t.Fatalf("expected explicit batch_delete_range in order: %v", run.TestOrder)
	}
	for _, readScan := range []string{"random_read", "random_read_parallel", "random_read_parallel_acquire_snapshot", "random_read_batch", "full_scan", "prefix_scan"} {
		idx := -1
		for i, testName := range run.TestOrder {
			if testName == readScan {
				idx = i
				break
			}
		}
		if idx < 0 {
			t.Fatalf("missing %s in all suite: %v", readScan, run.TestOrder)
		}
		if idx > deleteIdx {
			t.Fatalf("%s runs after destructive batch_delete_range: order=%v", readScan, run.TestOrder)
		}
	}
}

func TestRunBenchmark_PrefixScanMatchesBatchWriteKeyRange(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "batch_write,full_scan,prefix_scan",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	full := run.Results["full_scan"]["TreeDB"]
	prefix := run.Results["prefix_scan"]["TreeDB"]
	if math.IsNaN(full) || full <= 0 {
		t.Fatalf("expected full_scan > 0, got %v", full)
	}
	if math.IsNaN(prefix) || prefix <= 0 {
		t.Fatalf("expected prefix_scan > 0, got %v", prefix)
	}
}

func TestRunChurnSuite_Smoke(t *testing.T) {
	out, err := runChurnSuite(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "all",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runChurnSuite: %v", err)
	}
	if out == "" {
		t.Fatalf("expected non-empty output")
	}
}

func TestRunChurnVacuumSuite_Smoke(t *testing.T) {
	out, err := runChurnVacuumSuite(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "all",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runChurnVacuumSuite: %v", err)
	}
	if out == "" {
		t.Fatalf("expected non-empty output")
	}
}

func TestRunFlushThrashSuite_Smoke(t *testing.T) {
	out, err := runFlushThrashSuite(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "all",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runFlushThrashSuite: %v", err)
	}
	if out == "" {
		t.Fatalf("expected non-empty output")
	}
}

func TestRunLongMixSuite_Smoke(t *testing.T) {
	out, err := runLongMixSuite(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "all",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runLongMixSuite: %v", err)
	}
	if out == "" {
		t.Fatalf("expected non-empty output")
	}
}

func TestRunBigKeysGuardSuite_Smoke(t *testing.T) {
	out, err := runBigKeysGuardSuite(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "all",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		MaxWall: 30 * time.Second,
	})
	if err != nil {
		t.Fatalf("runBigKeysGuardSuite: %v", err)
	}
	if out == "" {
		t.Fatalf("expected non-empty output")
	}
}

func TestRunBenchmark_CheckpointBetweenTests_Smoke(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write,random_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		CheckpointBetweenTests: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	seq := run.Results["sequential_write"]["TreeDB"]
	randWrite := run.Results["random_write"]["TreeDB"]
	if math.IsNaN(seq) || seq <= 0 {
		t.Fatalf("expected sequential_write > 0, got %v", seq)
	}
	if math.IsNaN(randWrite) || randWrite <= 0 {
		t.Fatalf("expected random_write > 0, got %v", randWrite)
	}
}

func TestRunBenchmark_CheckpointBetweenTests_RunsFinalCheckpoint(t *testing.T) {
	const dbName = "checkpoint_final_mock"
	var db *checkpointCountingDB
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		db = &checkpointCountingDB{}
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:         1,
		ValueSize:    0,
		BatchSize:    1,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		CheckpointBetweenTests: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if db == nil {
		t.Fatalf("expected db to be initialized")
	}
	if got, want := db.checkpointCalls, 2; got != want {
		t.Fatalf("checkpoint calls=%d, want %d", got, want)
	}
	if _, ok := run.CheckpointDurations[checkpointPostRunLabel]; !ok {
		t.Fatalf("expected post-run checkpoint durations under %q", checkpointPostRunLabel)
	}
}

func TestRunBenchmark_CheckpointSettleAndStatsSnapshots(t *testing.T) {
	const dbName = "treedb_checkpoint_stats_mock"
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		return &checkpointStatsDB{fixedNameDB: fixedNameDB{name: "TreeDB"}}, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:           1,
		ValueSize:      1,
		BatchSize:      1,
		DBsArg:         dbName,
		TestsArg:       "sequential_write,random_read",
		KeepDir:        false,
		Progress:       false,
		SeedUsed:       1,
		ReadRequireHit: false,

		CheckpointBetweenTests:      true,
		CheckpointSettleBeforeTests: map[string]struct{}{"random_read": {}},
		CheckpointSettleTimeout:     100 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if _, ok := run.CheckpointSettleDurations["random_read"]["TreeDB"]; !ok {
		t.Fatalf("missing checkpoint settle duration: %#v", run.CheckpointSettleDurations)
	}
	randomReadStats := run.CheckpointTreeDBStats["random_read"]["TreeDB"]
	if got := randomReadStats["treedb.cache.checkpoint.wait.frontier_units_at_request_last"]; got == "" || got == "0" {
		t.Fatalf("missing checkpoint snapshot stats: %#v", randomReadStats)
	}
	if got := randomReadStats["treedb.cache.checkpoint.active_background_flush_wait_ns_last"]; got == "" || got == "0" {
		t.Fatalf("missing checkpoint wait last stat: %#v", randomReadStats)
	}

	md := renderMarkdownSingle(run)
	if !strings.Contains(md, "## Checkpoint Settle Time (Before Selected Checkpoints)") {
		t.Fatalf("missing checkpoint settle markdown section:\n%s", md)
	}
	if !strings.Contains(md, "## TreeDB Selected Stats (Checkpoint Snapshots)") {
		t.Fatalf("missing checkpoint stats markdown section:\n%s", md)
	}

	dir := t.TempDir()
	if err := writeBenchprofArtifacts(dir, "native-fastpath", []BenchRun{run}); err != nil {
		t.Fatalf("writeBenchprofArtifacts: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "benchprof_results.json"))
	if err != nil {
		t.Fatalf("read benchprof_results.json: %v", err)
	}
	var parsed benchprofExport
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("parse benchprof_results.json: %v", err)
	}
	if len(parsed.Runs) != 1 {
		t.Fatalf("runs=%d want 1", len(parsed.Runs))
	}
	if _, ok := parsed.Runs[0].CheckpointSettleSeconds["random_read"]["TreeDB"]; !ok {
		t.Fatalf("missing exported settle seconds: %#v", parsed.Runs[0].CheckpointSettleSeconds)
	}
	if got := parsed.Runs[0].CheckpointTreeDBStats["random_read"]["TreeDB"]["treedb.cache.checkpoint.wait.frontier_units_at_request_last"]; got == "" || got == "0" {
		t.Fatalf("missing exported checkpoint stats: %#v", parsed.Runs[0].CheckpointTreeDBStats)
	}
}

func TestWaitForTreeDBQueueDrainInstanceWaitsForActiveFlush(t *testing.T) {
	db := &activeFlushStatsDB{fixedNameDB: fixedNameDB{name: "TreeDB"}}
	_, settled, err := waitForTreeDBQueueDrainInstance(&DBInstance{Name: "treedb", Wrapper: db}, 200*time.Millisecond)
	if err != nil {
		t.Fatalf("waitForTreeDBQueueDrainInstance: %v", err)
	}
	if !settled {
		t.Fatalf("settled=false want true")
	}
	if got := db.statsCalls.Load(); got < 2 {
		t.Fatalf("stats calls=%d want at least 2", got)
	}
}

func TestRunBenchmark_CheckpointSettleRejectsUnknownLabel(t *testing.T) {
	const dbName = "treedb_checkpoint_bad_settle_label_mock"
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		return &checkpointStatsDB{fixedNameDB: fixedNameDB{name: "TreeDB"}}, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:           1,
		ValueSize:      1,
		BatchSize:      1,
		DBsArg:         dbName,
		TestsArg:       "sequential_write",
		KeepDir:        false,
		Progress:       false,
		SeedUsed:       1,
		ReadRequireHit: false,

		CheckpointBetweenTests:      true,
		CheckpointSettleBeforeTests: map[string]struct{}{"typo_label": {}},
	})
	if err == nil || !strings.Contains(err.Error(), "unknown checkpoint settle label") {
		t.Fatalf("runBenchmark error=%v, want unknown checkpoint settle label", err)
	}
}

func TestRunBenchmark_CapturesTreeDBStatsAfterClose(t *testing.T) {
	const dbName = "treedb_close_stats_mock"
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		return &closeStatsDB{name: dbName}, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:         1,
		ValueSize:    1,
		BatchSize:    1,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	stats := run.TreeDBStats[dbName]
	if got, want := stats["treedb.publish.ordered_root_delta_group.root_apply_calls_total"], "1"; got != want {
		t.Fatalf("post-close TreeDB stat=%q want %q in %#v", got, want, stats)
	}
	if got, want := stats["treedb.test.final_checkpoint_total"], "1"; got != want {
		t.Fatalf("final-checkpoint TreeDB stat=%q want %q in %#v", got, want, stats)
	}
}

func TestRunBenchmark_TreeDBVlogRewriteAfterRunRunsOfflineVacuumByDefault(t *testing.T) {
	oldVacuumFlag := *treedbVacuumAfterVlogRewriteRun
	t.Cleanup(func() {
		*treedbVacuumAfterVlogRewriteRun = oldVacuumFlag
	})
	if !*treedbVacuumAfterVlogRewriteRun {
		t.Fatalf("expected offline vacuum default to be enabled")
	}

	report, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		TreeDBVlogRewriteAfterRun: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	rep, ok := report.TreeDBVlogRewrite["TreeDB"]
	if !ok {
		t.Fatalf("expected TreeDB rewrite report in run result")
	}
	if !rep.VacuumRan {
		t.Fatalf("expected offline vacuum to run by default")
	}
}

func TestRunBenchmark_TreeDBVlogRewriteAfterRunSkipsOfflineVacuumWhenDisabled(t *testing.T) {
	oldVacuumFlag := *treedbVacuumAfterVlogRewriteRun
	t.Cleanup(func() {
		*treedbVacuumAfterVlogRewriteRun = oldVacuumFlag
	})
	*treedbVacuumAfterVlogRewriteRun = false

	report, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		TreeDBVlogRewriteAfterRun: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	rep, ok := report.TreeDBVlogRewrite["TreeDB"]
	if !ok {
		t.Fatalf("expected TreeDB rewrite report in run result")
	}
	if rep.VacuumRan {
		t.Fatalf("expected offline vacuum to be skipped when disabled")
	}
	if rep.AfterVacuum.TotalBytes != 0 || rep.AfterVacuum.TotalFiles != 0 {
		t.Fatalf("expected no post-vacuum usage report when vacuum is disabled, got=%#v", rep.AfterVacuum)
	}
}

func TestRunBenchmark_TreeDBVlogRewriteAfterRun_OfflineVacuumNoCatastrophicIndexGrowthE2E(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping e2e vacuum regression in short mode")
	}

	oldVacuumFlag := *treedbVacuumAfterVlogRewriteRun
	t.Cleanup(func() {
		*treedbVacuumAfterVlogRewriteRun = oldVacuumFlag
	})
	*treedbVacuumAfterVlogRewriteRun = true

	report, err := runBenchmark(BenchConfig{
		// Keep this e2e guard large enough to exercise multi-level trees while
		// staying practical for standard CI runs.
		Keys:         500_000,
		ValueSize:    128,
		BatchSize:    4_000,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       "treedb",
		TestsArg:     "batch_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
		Profile:      "fast",

		TreeDBVlogRewriteAfterRun: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	rep, ok := report.TreeDBVlogRewrite["TreeDB"]
	if !ok {
		t.Fatalf("expected TreeDB rewrite report in run result")
	}
	if !rep.VacuumRan {
		t.Fatalf("expected offline vacuum to run")
	}

	beforeIndex := rep.AfterTree.MainIndexBytes
	afterIndex := rep.AfterVacuumTree.MainIndexBytes
	if beforeIndex <= 0 || afterIndex <= 0 {
		t.Fatalf("expected non-zero index sizes, before=%d after=%d", beforeIndex, afterIndex)
	}

	// Regression guard for issue #1467: offline vacuum must not explode index
	// size by materializing outer leaf-log data into index.db.
	const maxIndexGrowthMultiple uint64 = 8
	if afterIndex > beforeIndex*maxIndexGrowthMultiple {
		t.Fatalf(
			"catastrophic post-vacuum index growth: before=%d after=%d multiple=%.2f (> %dx)",
			beforeIndex,
			afterIndex,
			float64(afterIndex)/float64(beforeIndex),
			maxIndexGrowthMultiple,
		)
	}
}

func TestRunBenchmark_PropagatesCloseError(t *testing.T) {
	const dbName = "close_error_mock"
	closeErr := errors.New("close failed")
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		return &closeStatsDB{name: dbName, closeErr: closeErr}, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:         1,
		ValueSize:    1,
		BatchSize:    1,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if !errors.Is(err, closeErr) {
		t.Fatalf("runBenchmark err=%v want close error", err)
	}
}

func TestRunBenchmark_PropagatesFinalStatsCheckpointError(t *testing.T) {
	const dbName = "final_stats_checkpoint_error_mock"
	checkpointErr := errors.New("checkpoint failed")
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		return &closeStatsDB{name: dbName, checkpointErr: checkpointErr}, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:         1,
		ValueSize:    1,
		BatchSize:    1,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       dbName,
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if !errors.Is(err, checkpointErr) {
		t.Fatalf("runBenchmark err=%v want checkpoint error", err)
	}
}

func TestRunBenchmark_SettleBeforeScansRunsAfterMeasuredWrites(t *testing.T) {
	const dbName = "settle_probe"
	probe := &settleProbeState{}
	RegisterHiddenDB(dbName, func(dir string) (kvstore.DB, error) {
		id := int(probe.nextID.Add(1))
		return &settleProbeDB{id: id, probe: probe}, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:              16,
		ValueSize:         1,
		BatchSize:         4,
		RangeQueries:      0,
		RangeSpan:         0,
		DBsArg:            dbName,
		TestsArg:          "sequential_write,dataset_read_random",
		KeepDir:           false,
		Progress:          false,
		SeedUsed:          1,
		SettleBeforeScans: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if got := probe.readAfterWriterCloseCnt.Load(); got == 0 {
		t.Fatalf("dataset_read_random did not run after closing the measured write instance")
	}
}

func TestRunBenchmark_VacuumBetweenTests_Smoke(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("online vacuum unsupported on Windows")
	}

	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write,random_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		CheckpointBetweenTests: true,
		VacuumBetweenTests:     true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	for _, test := range []string{"sequential_write", "random_write"} {
		if _, ok := run.VacuumDurations[test]["TreeDB"]; !ok {
			t.Fatalf("missing TreeDB vacuum before %s: %v", test, run.VacuumDurations)
		}
	}
}

func TestRunBenchmark_CompressionVariantsMatrix_Smoke(t *testing.T) {
	prevTreeDB := *treedbVlogDictMode
	prevTreeDBCompressionVariant := *treedbVlogCompressionVariant
	prevLevelDB := *leveldbBlockCompressionMode
	defer func() {
		*treedbVlogDictMode = prevTreeDB
		*treedbVlogCompressionVariant = prevTreeDBCompressionVariant
		*leveldbBlockCompressionMode = prevLevelDB
	}()
	*treedbVlogDictMode = "both"
	*treedbVlogCompressionVariant = "default"
	*leveldbBlockCompressionMode = "both"

	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    128,
		BatchSize:    100,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       "treedb,leveldb",
		TestsArg:     "batch_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if len(run.Instances) != 4 {
		t.Fatalf("expected 4 instances, got %d", len(run.Instances))
	}

	got := run.Results["batch_write"]
	wantCols := []string{
		"TreeDB (vlog_dict=off)",
		"TreeDB (vlog_dict=on)",
		"LevelDB (block=off)",
		"LevelDB (block=on)",
	}
	for _, col := range wantCols {
		if _, ok := got[col]; !ok {
			t.Fatalf("missing result column %q (have: %v)", col, mapsKeysSorted(got))
		}
	}
}

func TestRunBenchmark_CompressionVariantsAutoMatrix_Smoke(t *testing.T) {
	prevTreeDB := *treedbVlogDictMode
	prevTreeDBCompressionVariant := *treedbVlogCompressionVariant
	prevLevelDB := *leveldbBlockCompressionMode
	defer func() {
		*treedbVlogDictMode = prevTreeDB
		*treedbVlogCompressionVariant = prevTreeDBCompressionVariant
		*leveldbBlockCompressionMode = prevLevelDB
	}()
	*treedbVlogDictMode = "default"
	*treedbVlogCompressionVariant = "all"
	*leveldbBlockCompressionMode = "both"

	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		ValueSize:    128,
		BatchSize:    100,
		RangeQueries: 0,
		RangeSpan:    0,
		DBsArg:       "treedb,leveldb",
		TestsArg:     "batch_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if len(run.Instances) != 8 {
		t.Fatalf("expected 8 instances, got %d", len(run.Instances))
	}

	got := run.Results["batch_write"]
	wantCols := []string{
		"TreeDB (vlog=off)",
		"TreeDB (vlog=dict)",
		"TreeDB (vlog=block/snappy)",
		"TreeDB (vlog=block/lz4)",
		"TreeDB (vlog=block/zstd)",
		"TreeDB (vlog=auto)",
		"LevelDB (block=off)",
		"LevelDB (block=on)",
	}
	for _, col := range wantCols {
		if _, ok := got[col]; !ok {
			t.Fatalf("missing result column %q (have: %v)", col, mapsKeysSorted(got))
		}
	}
}

func TestParseBenchKeyShape(t *testing.T) {
	cases := []struct {
		in   string
		want benchKeyShape
	}{
		{"", benchKeyShapeVarlenMixed},
		{"   ", benchKeyShapeVarlenMixed},
		{"varlen_mixed", benchKeyShapeVarlenMixed},
		{"VARLEN_MIXED", benchKeyShapeVarlenMixed},
		{"varlen_wide", benchKeyShapeVarlenWide},
		{"hex32", benchKeyShapeHex32},
		{"be8", benchKeyShapeBE8},
		{"be8_prefix4", benchKeyShapeBE8Prefix4},
	}
	for _, tc := range cases {
		got, err := parseBenchKeyShape(tc.in)
		if err != nil {
			t.Fatalf("parseBenchKeyShape(%q) unexpected error: %v", tc.in, err)
		}
		if got != tc.want {
			t.Fatalf("parseBenchKeyShape(%q) = %v, want %v", tc.in, got, tc.want)
		}
	}
	if _, err := parseBenchKeyShape("unknown_shape"); err == nil || !strings.Contains(err.Error(), "unsupported -key-shape") {
		t.Fatalf("expected unsupported -key-shape error, got %v", err)
	}
}

func TestBenchKeyShape_OrderAndLengthInvariants(t *testing.T) {
	shapes := []struct {
		name     string
		shape    benchKeyShape
		fixedLen int // 0 means variable length
		minLen   int
		maxLen   int
		maxKey   uint64
	}{
		{"varlen_mixed", benchKeyShapeVarlenMixed, 0, 20, 64, math.MaxUint64},
		{"varlen_wide", benchKeyShapeVarlenWide, 0, 47, 160, math.MaxUint64},
		{"hex32", benchKeyShapeHex32, 32, 32, 32, math.MaxUint64},
		{"be8", benchKeyShapeBE8, 8, 8, 8, math.MaxUint64},
		{"be8_prefix4", benchKeyShapeBE8Prefix4, 8, 8, 8, math.MaxUint32},
	}

	for _, sc := range shapes {
		t.Run(sc.name, func(t *testing.T) {
			if sc.shape.maxEncodedLen() > maxBenchKeyBytes {
				t.Fatalf("%s maxEncodedLen %d > maxBenchKeyBytes %d", sc.name, sc.shape.maxEncodedLen(), maxBenchKeyBytes)
			}

			// Build strictly ascending test keys spanning multiple 4096-key buckets,
			// bucket boundaries, and high uint64 values.
			keys := make([]uint64, 0, 12_000)
			for k := uint64(0); k < 9_000; k++ {
				keys = append(keys, k)
			}
			for bucket := uint64(3); bucket <= 16; bucket++ {
				base := bucket << 12
				keys = append(keys, base, base+1, base+7, base+4094, base+4095)
			}
			if sc.maxKey == math.MaxUint64 {
				keys = append(keys,
					(uint64(1)<<32)-1,
					uint64(1)<<32,
					(uint64(1)<<48)-1,
					uint64(1)<<48,
					math.MaxUint64-2,
					math.MaxUint64-1,
					math.MaxUint64,
				)
			} else {
				keys = append(keys, sc.maxKey-2, sc.maxKey-1, sc.maxKey)
			}

			var prev []byte
			var buf [maxBenchKeyBytes]byte
			lengths := make(map[int]struct{})
			minSeen := math.MaxInt
			maxSeen := 0

			for i, k := range keys {
				if i > 0 && k <= keys[i-1] {
					t.Fatalf("test fixture keys not strictly ascending at %d: %d <= %d", i, k, keys[i-1])
				}
				enc := sc.shape.appendEncode(buf[:0], k)
				if len(enc) > sc.shape.maxEncodedLen() {
					t.Fatalf("%s key %d len=%d exceeds maxEncodedLen=%d", sc.name, k, len(enc), sc.shape.maxEncodedLen())
				}
				if len(enc) < sc.minLen || len(enc) > sc.maxLen {
					t.Fatalf("%s key %d len=%d outside [%d,%d]: %q", sc.name, k, len(enc), sc.minLen, sc.maxLen, enc)
				}
				if sc.fixedLen > 0 && len(enc) != sc.fixedLen {
					t.Fatalf("%s key %d len=%d want fixed %d", sc.name, k, len(enc), sc.fixedLen)
				}
				if sc.shape == benchKeyShapeHex32 {
					for _, b := range enc {
						if !((b >= '0' && b <= '9') || (b >= 'a' && b <= 'f')) {
							t.Fatalf("hex32 key %d contains non-lowercase-hex byte %q: %q", k, b, enc)
						}
					}
				}
				if sc.shape == benchKeyShapeBE8Prefix4 {
					if enc[0] != 0 || enc[1] != 0 || enc[2] != 0 || enc[3] != 1 {
						t.Fatalf("be8_prefix4 key %d unexpected prefix %x", k, enc[:4])
					}
				}
				if prev != nil && bytes.Compare(prev, enc) >= 0 {
					t.Fatalf("%s order violation: enc(%d)=%q >= enc(%d)=%q", sc.name, keys[i-1], prev, k, enc)
				}
				prev = append(prev[:0], enc...)
				lengths[len(enc)] = struct{}{}
				if len(enc) < minSeen {
					minSeen = len(enc)
				}
				if len(enc) > maxSeen {
					maxSeen = len(enc)
				}
			}

			if sc.fixedLen == 0 {
				if len(lengths) < 4 {
					t.Fatalf("%s expected varying key lengths, got only %d distinct lengths (min=%d max=%d)", sc.name, len(lengths), minSeen, maxSeen)
				}
				// Verify keys in the same 4096-key bucket share the "<13-hex>/<ns>/" prefix.
				var b1, b2 [maxBenchKeyBytes]byte
				k1 := sc.shape.appendEncode(b1[:0], 4096)
				k2 := sc.shape.appendEncode(b2[:0], 4096+4095)
				lastSlash1 := bytes.LastIndexByte(k1[:len(k1)-len(varlenWideTails[0])], '/')
				if lastSlash1 <= 14 {
					t.Fatalf("%s expected hierarchical prefix in %q", sc.name, k1)
				}
				prefix := k1[:14] // "<13-hex>/"
				if !bytes.HasPrefix(k2, prefix) {
					t.Fatalf("%s expected shared bucket prefix %q between %q and %q", sc.name, prefix, k1, k2)
				}
			}

			// Verify zero allocations on hot-path stack buffer reuse.
			var allocBuf [maxBenchKeyBytes]byte
			var sink int
			allocs := testing.AllocsPerRun(200, func() {
				out := sc.shape.appendEncode(allocBuf[:0], 123456)
				sink += len(out)
			})
			if allocs != 0 {
				t.Fatalf("%s appendEncode allocated %.2f allocs/op, want 0 (sink=%d)", sc.name, allocs, sink)
			}
		})
	}
}

func TestRunBenchmark_KeyShapesEndToEnd(t *testing.T) {
	cases := []struct {
		name           string
		keyShape       string
		wantConfigName string
	}{
		{"default_varlen_mixed", "", "varlen_mixed"},
		{"varlen_wide", "varlen_wide", "varlen_wide"},
		{"hex32", "hex32", "hex32"},
		{"be8", "be8", "be8"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			run, err := runBenchmark(BenchConfig{
				Keys:                      1_000,
				KeyShape:                  tc.keyShape,
				ValueSize:                 32,
				BatchSize:                 100,
				ReadRequireHit:            true,
				RangeQueries:              25,
				RangeSpan:                 20,
				BatchDeleteRangeWidth:     50,
				BatchDeleteRangesPerBatch: 10,
				BatchDeleteRangeValidate:  true,
				DBsArg:                    "treedb",
				TestsArg:                  "sequential_write,batch_write,random_read,random_read_batch,full_scan,prefix_scan,batch_delete_range",
				KeepDir:                   false,
				Progress:                  false,
				SeedUsed:                  1,
			})
			if err != nil {
				t.Fatalf("runBenchmark(%s): %v", tc.name, err)
			}
			if run.Config.KeyShape != tc.wantConfigName {
				t.Fatalf("Config.KeyShape = %q, want %q", run.Config.KeyShape, tc.wantConfigName)
			}
			for _, testName := range []string{"sequential_write", "batch_write", "random_read", "random_read_batch", "full_scan", "prefix_scan", "batch_delete_range"} {
				v := run.Results[testName]["TreeDB"]
				if math.IsNaN(v) || v <= 0 {
					t.Fatalf("%s: expected %s > 0, got %v", tc.name, testName, v)
				}
			}
		})
	}
}

func TestRunBenchmark_KeyShapePrefix4(t *testing.T) {
	run, err := runBenchmark(BenchConfig{
		Keys:         2_000,
		KeyShape:     "be8_prefix4",
		ValueSize:    16,
		BatchSize:    100,
		RangeQueries: 50,
		RangeSpan:    20,
		DBsArg:       "treedb",
		TestsArg:     "batch_write,full_scan,prefix_scan",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	full := run.Results["full_scan"]["TreeDB"]
	prefix := run.Results["prefix_scan"]["TreeDB"]
	if math.IsNaN(full) || full <= 0 {
		t.Fatalf("expected full_scan > 0, got %v", full)
	}
	if math.IsNaN(prefix) || prefix <= 0 {
		t.Fatalf("expected prefix_scan > 0, got %v", prefix)
	}
}

func TestRunBenchmark_InvalidKeyShape(t *testing.T) {
	_, err := runBenchmark(BenchConfig{
		Keys:         100,
		KeyShape:     "nope",
		ValueSize:    16,
		BatchSize:    10,
		RangeQueries: 5,
		RangeSpan:    2,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err == nil || !strings.Contains(err.Error(), "unsupported -key-shape") {
		t.Fatalf("expected unsupported key-shape error, got %v", err)
	}
}

func TestRunBenchmark_KeyShapePrefix4RejectsOverflow(t *testing.T) {
	_, err := runBenchmark(BenchConfig{
		Keys:         (math.MaxUint32 / 10) + 1,
		KeyShape:     "be8_prefix4",
		ValueSize:    16,
		BatchSize:    10,
		RangeQueries: 5,
		RangeSpan:    2,
		DBsArg:       "treedb",
		TestsArg:     "random_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds uint32 range") {
		t.Fatalf("expected be8_prefix4 overflow error, got %v", err)
	}
}

func TestClampWarmupKeyCount(t *testing.T) {
	if got := clampWarmupKeyCount(benchKeyShapeBE8Prefix4, uint64(math.MaxUint32)-3, 10); got != 4 {
		t.Fatalf("prefix4 clamp mismatch: got %d want 4", got)
	}
	if got := clampWarmupKeyCount(benchKeyShapeBE8Prefix4, uint64(math.MaxUint32)+1, 10); got != 0 {
		t.Fatalf("prefix4 out-of-range base should clamp to 0, got %d", got)
	}
	if got := clampWarmupKeyCount(benchKeyShapeBE8, math.MaxUint64-8, 16); got != 9 {
		t.Fatalf("be8 clamp mismatch near max uint64: got %d want 9", got)
	}
	if got := clampWarmupKeyCount(benchKeyShapeBE8, 100, 32); got != 32 {
		t.Fatalf("be8 in-range should preserve warmup count, got %d", got)
	}
}

func TestMakeWriteValuePool_RepeatNotAllIdentical(t *testing.T) {
	values, err := makeWriteValuePool(1, "repeat", 128, 32)
	if err != nil {
		t.Fatalf("makeWriteValuePool: %v", err)
	}
	if len(values) < 2 {
		t.Fatalf("expected pool size >= 2, got %d", len(values))
	}
	allSame := true
	for i := 1; i < len(values); i++ {
		if !bytes.Equal(values[0], values[i]) {
			allSame = false
			break
		}
	}
	if allSame {
		t.Fatalf("expected repeat value pool to contain non-identical values")
	}
}

func TestMakeWriteValuePool_CelestiaHeightPrefixFill(t *testing.T) {
	values, err := makeWriteValuePool(1, "celestia_height_prefix_fill", 128, 8)
	if err != nil {
		t.Fatalf("makeWriteValuePool: %v", err)
	}
	if len(values) != 8 {
		t.Fatalf("expected 8 values, got %d", len(values))
	}
	wantPrefix := []byte("celestia/height/")
	if !bytes.HasPrefix(values[0], wantPrefix) {
		t.Fatalf("expected prefix %q", wantPrefix)
	}
	if bytes.Equal(values[0], values[1]) {
		t.Fatalf("expected distinct values across indices")
	}
}

func mapsKeysSorted(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func TestMakeWriteValuePool_UnknownPatternErrors(t *testing.T) {
	if _, err := makeWriteValuePool(1, "not_a_real_pattern", 16, 0); err == nil {
		t.Fatalf("expected error")
	}
}

func TestParseTreeDBVlogCompressionVariant(t *testing.T) {
	cases := []struct {
		in      string
		wantErr bool
	}{
		{in: "default"},
		{in: "off"},
		{in: "dict"},
		{in: "block_snappy"},
		{in: "block_lz4"},
		{in: "block_zstd"},
		{in: "auto"},
		{in: "all"},
		{in: "nope", wantErr: true},
	}
	for _, tc := range cases {
		_, err := parseTreeDBVlogCompressionVariant("treedb-vlog-compression-variant", tc.in)
		if tc.wantErr && err == nil {
			t.Fatalf("expected error for %q", tc.in)
		}
		if !tc.wantErr && err != nil {
			t.Fatalf("unexpected error for %q: %v", tc.in, err)
		}
	}
}

func TestSelectedTreeDBVlogCompressionMode_DefaultTreeDBCountsAuto(t *testing.T) {
	prev := *treedbVlogCompression
	defer func() { *treedbVlogCompression = prev }()
	*treedbVlogCompression = "default"

	mode, ok := selectedTreeDBVlogCompressionMode("treedb")
	if !ok || formatTreeDBVlogCompression(mode) != "auto" {
		t.Fatalf("selected mode ok=%t mode=%s, want auto", ok, formatTreeDBVlogCompression(mode))
	}
	if !treeDBInstanceCountsAutoVlogCandidates(&DBInstance{TreeDBVlogCompressionMode: mode, TreeDBVlogCompressionModeSet: ok}) {
		t.Fatalf("default treedb instance should count auto candidates")
	}
}

func TestSelectedTreeDBVlogCompressionMode_VariantBlockDoesNotCountAuto(t *testing.T) {
	mode, ok := selectedTreeDBVlogCompressionMode("treedb_vlog_block_zstd")
	if !ok || formatTreeDBVlogCompression(mode) != "block" {
		t.Fatalf("selected mode ok=%t mode=%s, want block", ok, formatTreeDBVlogCompression(mode))
	}
	if treeDBInstanceCountsAutoVlogCandidates(&DBInstance{TreeDBVlogCompressionMode: mode, TreeDBVlogCompressionModeSet: ok}) {
		t.Fatalf("block variant should not count auto candidates")
	}
}

func TestRenderKeptDirsString_SortsAndUsesWrapperNames(t *testing.T) {
	got := renderKeptDirsString([]*DBInstance{
		{Name: "zeta", Wrapper: &fixedNameDB{name: "B DB"}, Dir: "/tmp/b"},
		{Name: "alpha", Wrapper: &fixedNameDB{name: "A DB"}, Dir: "/tmp/a"},
		{Name: "missing_dir", Wrapper: &fixedNameDB{name: "Skip DB"}, Dir: ""},
		{Name: "fallback_only", Wrapper: nil, Dir: "/tmp/fallback"},
		nil,
	})
	want := "" +
		"A DB: /tmp/a\n" +
		"B DB: /tmp/b\n" +
		"fallback_only: /tmp/fallback\n"
	if got != want {
		t.Fatalf("renderKeptDirsString mismatch\n--- got ---\n%s--- want ---\n%s", got, want)
	}
}

func TestRenderMarkdownSingle_KeepDirIncludesKeptSection(t *testing.T) {
	run := BenchRun{
		Config: BenchConfig{
			Keys:         100,
			ValueSize:    16,
			BatchSize:    10,
			RangeQueries: 0,
			RangeSpan:    0,
			KeepDir:      true,
		},
		Instances: []*DBInstance{
			{Name: "fake", Wrapper: &fixedNameDB{name: "FakeDB"}, Dir: "/tmp/bench-fake"},
		},
		TestOrder: []string{"batch_write"},
		DisplayNames: map[string]string{
			"batch_write": "Batch Write",
		},
		Results: map[string]map[string]float64{
			"batch_write": {
				"FakeDB": 1234,
			},
		},
	}

	md := renderMarkdownSingle(run)
	if !strings.Contains(md, "## Kept Data Directories") {
		t.Fatalf("expected kept directories section, got:\n%s", md)
	}
	if !strings.Contains(md, "FakeDB: /tmp/bench-fake") {
		t.Fatalf("expected kept directory line in markdown, got:\n%s", md)
	}
}

func TestRenderMarkdownSingle_IncludesTreeDBPerfSections(t *testing.T) {
	run := BenchRun{
		Config: BenchConfig{
			Keys:      100,
			ValueSize: 16,
			BatchSize: 10,
		},
		Instances: []*DBInstance{
			{Name: "treedb", Wrapper: &fixedNameDB{name: "TreeDB"}, Dir: "/tmp/bench-treedb"},
		},
		TestOrder: []string{"random_read_parallel_acquire_snapshot"},
		DisplayNames: map[string]string{
			"random_read_parallel_acquire_snapshot": "Random Read (Parallel, Snapshot Per Key)",
		},
		Results: map[string]map[string]float64{
			"random_read_parallel_acquire_snapshot": {
				"TreeDB": 1234,
			},
		},
		TreeDBPerf: map[string]map[string]treeDBPerfMetrics{
			"random_read_parallel_acquire_snapshot": {
				"TreeDB": {
					Mmap: treeDBMmapPerfMetrics{
						Hits:           7,
						MissNoMapping:  2,
						FallbackReadAt: 3,
						HitRatio:       0.7,
					},
					Snapshot: treeDBSnapshotPerfMetrics{
						AcquireCalls:      4,
						AcquireTotalNanos: 8_000,
						AcquireAvgMicros:  2,
						CloseCalls:        4,
						CloseTotalNanos:   12_000,
						CloseAvgMicros:    3,
					},
					LeafGenerationsPinnedAfter: 1,
					LeafPinsTotalAfter:         4,
				},
			},
		},
		TreeDBStats: map[string]map[string]string{
			"TreeDB": {
				"treedb.cache.vlog_mmap.read.hits":                                                                            "7",
				"treedb.cache.vlog_mmap.read.hit_ratio":                                                                       "0.700000",
				"treedb.applied_command_lsn":                                                                                  "3",
				"treedb.command_wal.enabled":                                                                                  "true",
				"treedb.command_wal.required_feature":                                                                         "true",
				"treedb.command_wal.live_accepted_frames":                                                                     "3",
				"treedb.command_wal.live_accepted_max_lsn":                                                                    "3",
				"treedb.command_wal.live_covered_frames":                                                                      "3",
				"treedb.command_wal.live_covered_max_lsn":                                                                     "3",
				"treedb.command_wal.frames":                                                                                   "3",
				"treedb.command_wal.typed_segments":                                                                           "1",
				"treedb.command_wal.max_lsn":                                                                                  "3",
				"treedb.leaf_generation.generations.pinned":                                                                   "1",
				"treedb.leaf_generation.pins.total":                                                                           "4",
				"treedb.publish.ordered_root_delta_group.calls_total":                                                         "9",
				"treedb.publish.ordered_root_delta_group.root_apply_calls_total":                                              "11",
				"treedb.publish.ordered_root_delta_group.root_apply_leaf_log_node_bytes_read_total":                           "2048",
				"treedb.publish.ordered_root_delta_group.root_apply_leaf_log_page_bytes_written_total":                        "4096",
				"treedb.publish.ordered_root_delta_group.publish_prepare_ns_total":                                            "66",
				"treedb.publish.ordered_root_delta_group.write_lock_hold_ns_total":                                            "12345",
				"treedb.publish.ordered_root_delta_group.span_native.candidate_ops_total":                                     "12",
				"treedb.publish.ordered_root_delta_group.span_native.fallbacks_total":                                         "3",
				"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.count_total": "3",
				"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.ops_total":   "12",
				"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.observations_total":            "3",
				"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.candidate_ops_total":           "12",
				"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallbacks_total":               "3",
				"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.span_native_not_implemented.ops_total": "12",
				"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.status":                                         "fallback",
				"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.fallback_reason":                                "span_native_not_implemented",
				"treedb.cache.vlog_auto.frames.block_lz4":                 "7",
				"treedb.cache.vlog_auto.bytes.block_lz4":                  "3500",
				"treedb.cache.vlog_auto.frames_frac.block_lz4":            "1.000000",
				"treedb.cache.vlog_write_mode.frames.block":               "7",
				"treedb.cache.vlog_write_mode.raw_bytes.block":            "7000",
				"treedb.cache.vlog_write_mode.stored_bytes.block":         "3500",
				"treedb.cache.vlog_write_mode.stored_ratio.block":         "0.500000",
				"treedb.cache.vlog_payload_kind.frames.outer_leaf":        "7",
				"treedb.cache.vlog_payload_kind.raw_bytes.outer_leaf":     "7000",
				"treedb.cache.vlog_payload_kind.stored_bytes.outer_leaf":  "3500",
				"treedb.cache.vlog_payload_kind.stored_ratio.outer_leaf":  "0.500000",
				"treedb.cache.vlog_payload_split.records.outer_leaf":      "7",
				"treedb.cache.vlog_payload_split.raw_bytes.outer_leaf":    "7000",
				"treedb.cache.vlog_payload_split.stored_bytes.outer_leaf": "3500",
				"treedb.cache.vlog_payload_split.stored_ratio.outer_leaf": "0.500000",
				"treedb.cache.vlog_outer_leaf_codec.frames.lz4":           "7",
				"treedb.cache.vlog_outer_leaf_codec.raw_bytes.lz4":        "7000",
				"treedb.cache.vlog_outer_leaf_codec.stored_bytes.lz4":     "3500",
				"treedb.cache.vlog_outer_leaf_codec.stored_ratio.lz4":     "0.500000",
				"treedb.cache.vlog_block.k.count.lz4":                     "7",
				"treedb.cache.vlog_block.k.avg.lz4":                       "1.000",
				"treedb.cache.vlog_block.k.max.lz4":                       "1",
				"treedb.cache.vlog_block.ratio.lz4":                       "0.500000",
				"treedb.cache.vlog_block.k.bucket.lz4.le_1":               "7",
			},
		},
	}

	md := renderMarkdownSingle(run)
	if !strings.Contains(md, "## TreeDB Perf Instrumentation") {
		t.Fatalf("expected TreeDB perf section, got:\n%s", md)
	}
	if !strings.Contains(md, "snapshot.acquire.calls=4") {
		t.Fatalf("expected snapshot metrics in markdown, got:\n%s", md)
	}
	if !strings.Contains(md, "vlog_mmap.read.hits.delta=7") {
		t.Fatalf("expected mmap metrics in markdown, got:\n%s", md)
	}
	if !strings.Contains(md, "## TreeDB Value-Log Codec Summary (End of Run)") {
		t.Fatalf("expected TreeDB codec summary section, got:\n%s", md)
	}
	for _, want := range []string{
		"vlog_auto.frames: block_lz4=7",
		"vlog_auto.bytes: block_lz4=3500",
		"vlog_write_mode.block: frames=7 raw_bytes=7000 stored_bytes=3500 stored_ratio=0.500000",
		"vlog_payload_kind.outer_leaf: frames=7 raw_bytes=7000 stored_bytes=3500 stored_ratio=0.500000",
		"vlog_payload_split.outer_leaf: records=7 raw_bytes=7000 stored_bytes=3500 stored_ratio=0.500000",
		"vlog_outer_leaf_codec.lz4: frames=7 raw_bytes=7000 stored_bytes=3500 stored_ratio=0.500000",
		"vlog_block.k.lz4: count=7 avg=1.000 max=1 ratio=0.500000",
		"vlog_block.k.bucket.lz4: le_1=7",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("expected codec summary %q in markdown, got:\n%s", want, md)
		}
	}
	if !strings.Contains(md, "## TreeDB Selected Stats (End of Run)") {
		t.Fatalf("expected TreeDB selected stats section, got:\n%s", md)
	}
	if !strings.Contains(md, "leaf_generation.pins.total: 4") {
		t.Fatalf("expected selected stats in markdown, got:\n%s", md)
	}
	for _, want := range []string{
		"publish.ordered_root_delta_group.calls_total: 9",
		"publish.ordered_root_delta_group.root_apply_calls_total: 11",
		"publish.ordered_root_delta_group.root_apply_leaf_log_node_bytes_read_total: 2048",
		"publish.ordered_root_delta_group.root_apply_leaf_log_page_bytes_written_total: 4096",
		"publish.ordered_root_delta_group.publish_prepare_ns_total: 66",
		"publish.ordered_root_delta_group.write_lock_hold_ns_total: 12345",
		"publish.ordered_root_delta_group.span_native.candidate_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.fallbacks_total: 3",
		"publish.ordered_root_delta_group.span_native.fallback.not_implemented_count_total: 3",
		"publish.ordered_root_delta_group.span_native.fallback.not_implemented_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.observations_total: 3",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.candidate_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallbacks_total: 3",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.span_native_not_implemented.ops_total: 12",
		"publish.ordered_root_delta_group.span_native.triage.delta_batch_publish.status: fallback",
		"publish.ordered_root_delta_group.span_native.triage.delta_batch_publish.fallback_reason: span_native_not_implemented",
		"applied_command_lsn: 3",
		"command_wal.enabled: true",
		"command_wal.required_feature: true",
		"command_wal.live_accepted_frames: 3",
		"command_wal.live_accepted_max_lsn: 3",
		"command_wal.live_covered_frames: 3",
		"command_wal.live_covered_max_lsn: 3",
		"command_wal.frames: 3",
		"command_wal.typed_segments: 1",
		"command_wal.max_lsn: 3",
	} {
		if !strings.Contains(md, want) {
			t.Fatalf("expected selected ordered-root stat %q in markdown, got:\n%s", want, md)
		}
	}
}

func TestScanTreeDBLeafVLogCodecStats_ParsesGroupedFrameCodecs(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll leaf_vlog: %v", err)
	}

	var file []byte
	file = append(file, testTreeDBVLogFrame(t, 3, treeDBVlogScanBlockCodecZSTD, true, 300, 120)...)
	file = append(file, testTreeDBVLogFrame(t, 1, 0, false, 50, 50)...)
	file = append(file, testTreeDBVLogUngroupedRecord(t, 4096)...)
	if err := os.WriteFile(filepath.Join(leafDir, "value-l255-000001.log"), file, 0o644); err != nil {
		t.Fatalf("WriteFile leaf log: %v", err)
	}

	stats, err := scanTreeDBLeafVLogCodecStats(dir, true)
	if err != nil {
		t.Fatalf("scanTreeDBLeafVLogCodecStats: %v", err)
	}
	want := map[string]string{
		"treedb.cache.vlog_write_mode.frames.block":              "1",
		"treedb.cache.vlog_write_mode.raw_bytes.block":           "300",
		"treedb.cache.vlog_write_mode.stored_bytes.block":        "120",
		"treedb.cache.vlog_write_mode.stored_ratio.block":        "0.400000",
		"treedb.cache.vlog_write_mode.frames.off":                "1",
		"treedb.cache.vlog_payload_kind.frames.outer_leaf":       "2",
		"treedb.cache.vlog_payload_kind.raw_bytes.outer_leaf":    "350",
		"treedb.cache.vlog_payload_kind.stored_bytes.outer_leaf": "170",
		"treedb.cache.vlog_payload_split.records.outer_leaf":     "4",
		"treedb.cache.vlog_outer_leaf_codec.frames.unknown":      "1",
		"treedb.cache.vlog_outer_leaf_codec.frames.legacy_page":  "1",
		"treedb.cache.vlog_block.k.count.zstd":                   "1",
		"treedb.cache.vlog_block.k.avg.zstd":                     "3.000",
		"treedb.cache.vlog_block.k.max.zstd":                     "3",
		"treedb.cache.vlog_block.k.bucket.zstd.le_4":             "1",
		"treedb.cache.vlog_block.ratio.zstd":                     "0.400000",
		"treedb.cache.vlog_auto.frames.block_zstd":               "1",
		"treedb.cache.vlog_auto.bytes.block_zstd":                "300",
		"treedb.cache.vlog_auto.frames.off":                      "1",
		"treedb.cache.vlog_auto.bytes.off":                       "50",
		"treedb.cache.vlog_auto.frames_frac.block_zstd":          "0.500000",
		"treedb.cache.vlog_auto.frames_frac.off":                 "0.500000",
	}
	for key, wantValue := range want {
		if got := stats[key]; got != wantValue {
			t.Fatalf("%s=%q want %q (stats=%#v)", key, got, wantValue, stats)
		}
	}
}

func TestScanTreeDBLeafVLogCodecStats_UncompressedDictFrameUsesDictMode(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll leaf_vlog: %v", err)
	}
	record := testTreeDBVLogFrame(t, 1, 0, false, 50, 50)
	binary.LittleEndian.PutUint64(record[treeDBVlogScanHeaderSize+4:treeDBVlogScanHeaderSize+12], 123)
	if err := os.WriteFile(filepath.Join(leafDir, "value-l255-000001.log"), record, 0o644); err != nil {
		t.Fatalf("WriteFile leaf log: %v", err)
	}

	stats, err := scanTreeDBLeafVLogCodecStats(dir, true)
	if err != nil {
		t.Fatalf("scanTreeDBLeafVLogCodecStats: %v", err)
	}
	if got := stats["treedb.cache.vlog_write_mode.frames.dict"]; got != "1" {
		t.Fatalf("dict frames=%q want 1 (stats=%#v)", got, stats)
	}
	if got := stats["treedb.cache.vlog_auto.frames.dict"]; got != "1" {
		t.Fatalf("auto dict frames=%q want 1 (stats=%#v)", got, stats)
	}
	if got := stats["treedb.cache.vlog_write_mode.frames.off"]; got != "" {
		t.Fatalf("uncompressed dict frame misclassified as off=%q (stats=%#v)", got, stats)
	}
}

func TestScanTreeDBLeafVLogCodecStats_PreservesPartialStatsOnSegmentError(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll leaf_vlog: %v", err)
	}
	if err := os.WriteFile(filepath.Join(leafDir, "value-l255-000001.log"), testTreeDBVLogFrame(t, 1, 0, false, 50, 50), 0o644); err != nil {
		t.Fatalf("WriteFile good leaf log: %v", err)
	}
	bad := make([]byte, treeDBVlogScanHeaderSize)
	bad[4] = treeDBVlogScanVersion
	bad[5] = treeDBVlogScanRecordFlagGrouped
	binary.LittleEndian.PutUint32(bad[16:20], treeDBVlogScanMaxBodyLen+1)
	if err := os.WriteFile(filepath.Join(leafDir, "value-l255-000002.log"), bad, 0o644); err != nil {
		t.Fatalf("WriteFile bad leaf log: %v", err)
	}

	stats, err := scanTreeDBLeafVLogCodecStats(dir, true)
	if err == nil || !strings.Contains(err.Error(), "value-log body too large") {
		t.Fatalf("expected oversized body error, got %v", err)
	}
	if got := stats["treedb.cache.vlog_write_mode.frames.off"]; got != "1" {
		t.Fatalf("partial stats off frames=%q want 1 (stats=%#v)", got, stats)
	}
}

func TestScanTreeDBLeafVLogCodecStats_UnknownBlockCodecNotAttributedToSnappy(t *testing.T) {
	dir := t.TempDir()
	leafDir := filepath.Join(dir, "leaf_vlog")
	if err := os.MkdirAll(leafDir, 0o755); err != nil {
		t.Fatalf("MkdirAll leaf_vlog: %v", err)
	}
	file := testTreeDBVLogFrame(t, 2, 99, true, 200, 120)
	if err := os.WriteFile(filepath.Join(leafDir, "value-l255-000001.log"), file, 0o644); err != nil {
		t.Fatalf("WriteFile leaf log: %v", err)
	}

	stats, err := scanTreeDBLeafVLogCodecStats(dir, true)
	if err != nil {
		t.Fatalf("scanTreeDBLeafVLogCodecStats: %v", err)
	}
	if got := stats["treedb.cache.vlog_outer_leaf_codec.frames.unknown"]; got != "1" {
		t.Fatalf("unknown codec frames=%q want 1 (stats=%#v)", got, stats)
	}
	if got := stats["treedb.cache.vlog_auto.frames.block_snappy"]; got != "" {
		t.Fatalf("unknown codec attributed to block_snappy=%q (stats=%#v)", got, stats)
	}
}

func TestScanTreeDBVLogCodecStatsFile_RejectsInvalidOffsets(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value-l255-000001.log")
	record := testTreeDBVLogFrame(t, 2, 0, false, 50, 50)
	offsetStart := treeDBVlogScanHeaderSize + treeDBVlogScanFrameHeaderSize + (2 * 8)
	binary.LittleEndian.PutUint32(record[offsetStart:offsetStart+4], 1)
	if err := os.WriteFile(path, record, 0o644); err != nil {
		t.Fatalf("WriteFile leaf log: %v", err)
	}

	err := scanTreeDBVLogCodecStatsFile(path, newTreeDBVlogCodecScanStats(), true)
	if err == nil || !strings.Contains(err.Error(), "frame first offset") {
		t.Fatalf("expected invalid offset error, got %v", err)
	}
}

func TestScanTreeDBLeafVLogCodecStatsFile_RejectsOversizedBodyLength(t *testing.T) {
	path := filepath.Join(t.TempDir(), "value-l255-000001.log")
	record := make([]byte, treeDBVlogScanHeaderSize)
	record[4] = treeDBVlogScanVersion
	record[5] = treeDBVlogScanRecordFlagGrouped
	binary.LittleEndian.PutUint32(record[16:20], treeDBVlogScanMaxBodyLen+1)
	if err := os.WriteFile(path, record, 0o644); err != nil {
		t.Fatalf("WriteFile leaf log: %v", err)
	}

	err := scanTreeDBVLogCodecStatsFile(path, newTreeDBVlogCodecScanStats(), true)
	if err == nil || !strings.Contains(err.Error(), "value-log body too large") {
		t.Fatalf("expected oversized body error, got %v", err)
	}
}

func testTreeDBVLogFrame(t *testing.T, k int, codec int, compressed bool, rawBytes int, storedBytes int) []byte {
	t.Helper()
	if k <= 0 {
		t.Fatalf("invalid k=%d", k)
	}
	prefixLen := treeDBVlogScanFrameHeaderSize + (k * 8) + ((k + 1) * 4)
	bodyLen := prefixLen + storedBytes
	body := make([]byte, bodyLen)
	body[0] = treeDBVlogScanFrameVersion
	if compressed {
		body[1] = treeDBVlogScanFrameFlagCompressed
	}
	body[2] = byte(k)
	body[3] = byte(codec)
	for i := 0; i < k; i++ {
		binary.LittleEndian.PutUint64(body[treeDBVlogScanFrameHeaderSize+(i*8):], uint64(i+1))
	}
	offsetStart := treeDBVlogScanFrameHeaderSize + (k * 8)
	for i := 0; i <= k; i++ {
		binary.LittleEndian.PutUint32(body[offsetStart+(i*4):], uint32((rawBytes*i)/k))
	}

	out := make([]byte, treeDBVlogScanHeaderSize+bodyLen)
	out[4] = treeDBVlogScanVersion
	out[5] = treeDBVlogScanRecordFlagGrouped
	binary.LittleEndian.PutUint32(out[16:20], uint32(bodyLen))
	copy(out[treeDBVlogScanHeaderSize:], body)
	return out
}

func testTreeDBVLogUngroupedRecord(t *testing.T, bodyLen int) []byte {
	t.Helper()
	if bodyLen <= 0 {
		t.Fatalf("invalid bodyLen=%d", bodyLen)
	}
	out := make([]byte, treeDBVlogScanHeaderSize+bodyLen)
	out[4] = treeDBVlogScanVersion
	binary.LittleEndian.PutUint32(out[16:20], uint32(bodyLen))
	for i := treeDBVlogScanHeaderSize; i < len(out); i++ {
		out[i] = byte(i)
	}
	return out
}

func TestMergeTreeDBLeafVLogCodecStats_PreservesAggregateStats(t *testing.T) {
	dst := map[string]string{
		"treedb.cache.vlog_write_mode.frames.block":       "9",
		"treedb.cache.vlog_write_mode.raw_bytes.block":    "900",
		"treedb.cache.vlog_write_mode.stored_bytes.block": "450",
	}
	leaf := map[string]string{
		"treedb.cache.vlog_write_mode.frames.block":       "2",
		"treedb.cache.vlog_write_mode.raw_bytes.block":    "200",
		"treedb.cache.vlog_write_mode.stored_bytes.block": "100",
	}
	mergeTreeDBLeafVLogCodecStats(dst, leaf)
	if got := dst["treedb.cache.vlog_write_mode.frames.block"]; got != "9" {
		t.Fatalf("aggregate frames overwritten: %q", got)
	}
	if got := dst["treedb.cache.vlog_leaf_scan.write_mode.frames.block"]; got != "2" {
		t.Fatalf("leaf-only frames missing: %q in %#v", got, dst)
	}
}

func TestAppendTreeDBLeafScanVlogSummaryLines_IncludesNamespacedStats(t *testing.T) {
	stats := map[string]string{
		"treedb.cache.vlog_leaf_scan.write_mode.frames.block":             "2",
		"treedb.cache.vlog_leaf_scan.write_mode.stored_ratio.block":       "0.500000",
		"treedb.cache.vlog_leaf_scan.outer_leaf_codec.frames.snappy":      "2",
		"treedb.cache.vlog_leaf_scan.outer_leaf_codec.frames.legacy_page": "1",
		"treedb.cache.vlog_leaf_scan.block.k.count.snappy":                "2",
		"treedb.cache.vlog_leaf_scan.block.k.max.snappy":                  "8",
	}
	var sb strings.Builder
	appendTreeDBLeafScanVlogSummaryLines(&sb, stats)
	got := sb.String()
	for _, want := range []string{
		"vlog_leaf_scan.write_mode.block: frames=2 stored_ratio=0.500000",
		"vlog_leaf_scan.outer_leaf_codec.snappy: frames=2",
		"vlog_leaf_scan.outer_leaf_codec.legacy_page: frames=1",
		"vlog_leaf_scan.block.k.snappy: count=2 max=8",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("summary missing %q in:\n%s", want, got)
		}
	}
}

func TestMergeTreeDBLeafVLogCodecStats_FillsZeroAggregateStats(t *testing.T) {
	dst := map[string]string{
		"treedb.cache.vlog_write_mode.frames.block": "0",
	}
	leaf := map[string]string{
		"treedb.cache.vlog_write_mode.frames.block": "2",
	}
	mergeTreeDBLeafVLogCodecStats(dst, leaf)
	if got := dst["treedb.cache.vlog_write_mode.frames.block"]; got != "2" {
		t.Fatalf("zero aggregate not filled: %q", got)
	}
	if _, ok := dst["treedb.cache.vlog_leaf_scan.write_mode.frames.block"]; ok {
		t.Fatalf("unexpected leaf-only key when aggregate was zero: %#v", dst)
	}
}

func TestRenderMarkdownSweep_KeepDirIncludesKeptSection(t *testing.T) {
	makeRun := func(keys int, dir string) BenchRun {
		return BenchRun{
			Config: BenchConfig{
				Keys:         keys,
				ValueSize:    16,
				BatchSize:    10,
				RangeQueries: 0,
				RangeSpan:    0,
				KeepDir:      true,
			},
			Instances: []*DBInstance{
				{Name: "fake", Wrapper: &fixedNameDB{name: "FakeDB"}, Dir: dir},
			},
			TestOrder: []string{"batch_write"},
			DisplayNames: map[string]string{
				"batch_write": "Batch Write",
			},
			Results: map[string]map[string]float64{
				"batch_write": {
					"FakeDB": 1234,
				},
			},
		}
	}

	md := renderMarkdownSweep([]BenchRun{
		makeRun(100, "/tmp/bench-fake-100"),
		makeRun(200, "/tmp/bench-fake-200"),
	})
	if !strings.Contains(md, "## Kept Data Directories") {
		t.Fatalf("expected kept directories section, got:\n%s", md)
	}
	if !strings.Contains(md, "keys=100") || !strings.Contains(md, "keys=200") {
		t.Fatalf("expected keyed kept-directory subsections, got:\n%s", md)
	}
	if !strings.Contains(md, "FakeDB: /tmp/bench-fake-100") || !strings.Contains(md, "FakeDB: /tmp/bench-fake-200") {
		t.Fatalf("expected kept directory rows, got:\n%s", md)
	}
}

func TestTreeDBOptionsReportFlushBacklogCoalescingEffectiveDefaults(t *testing.T) {
	rep := treeDBOptionsReport{opts: treedb.Options{FlushBacklogCoalescing: true}}
	text := rep.formatText("")
	for _, want := range []string{
		"flush_backlog_coalescing=true",
		"flush_backlog_coalescing_max_memtables=default (effective=64)",
		"flush_backlog_coalescing_max_bytes=default (effective=536870912)",
		"flush_backlog_coalescing_max_ops=default (effective=2097152)",
		"flush_backlog_coalescing_single_op_ratio=default (effective=0.500000)",
		"flush_backlog_coalescing_max_ops_per_span=default (effective=4.000000)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected %q in resolved options, got:\n%s", want, text)
		}
	}
}

func TestTreeDBOptionsReportFlushBacklogCoalescingEffectiveCaps(t *testing.T) {
	rep := treeDBOptionsReport{opts: treedb.Options{
		FlushBacklogCoalescing:                  true,
		FlushBacklogCoalescingMaxMemtables:      256,
		FlushBacklogCoalescingSingleOpSpanRatio: 2,
	}}
	text := rep.formatText("")
	for _, want := range []string{
		"flush_backlog_coalescing_max_memtables=256 (effective=128 cap)",
		"flush_backlog_coalescing_single_op_ratio=2.000000 (effective=1.000000 cap)",
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("expected %q in resolved options, got:\n%s", want, text)
		}
	}
}

func TestRenderTreeDBSelectedStatsString_SkipsDBsWithoutSelectedKeys(t *testing.T) {
	instances := []*DBInstance{
		{Name: "tree", Wrapper: &fixedNameDB{name: "TreeDB"}},
		{Name: "other", Wrapper: &fixedNameDB{name: "OtherDB"}},
	}
	stats := map[string]map[string]string{
		"TreeDB": {
			"treedb.cache.vlog_mmap.read.hits": "7",
		},
		"OtherDB": {
			"unrelated.stat": "1",
		},
	}

	got := renderTreeDBSelectedStatsString(instances, stats)
	if !strings.Contains(got, "TreeDB:\n") {
		t.Fatalf("expected TreeDB stats, got:\n%s", got)
	}
	if strings.Contains(got, "OtherDB:\n") {
		t.Fatalf("expected OtherDB to be omitted, got:\n%s", got)
	}
}

func TestRenderTreeDBSelectedStatsString_IncludesSpanRunProofCounters(t *testing.T) {
	instances := []*DBInstance{{Name: "tree", Wrapper: &fixedNameDB{name: "TreeDB"}}}
	stats := map[string]map[string]string{
		"TreeDB": {
			"treedb.flush_admission.policy":                                                                                           "auto",
			"treedb.flush_admission.admitted":                                                                                         "true",
			"treedb.flush_admission.reason":                                                                                           "auto_admitted_hardware_aware",
			"treedb.flush_admission.flush_apply_concurrency_configured":                                                               "0",
			"treedb.flush_admission.flush_apply_concurrency":                                                                          "6",
			"treedb.flush_admission.flush_apply_concurrency_cap_reason":                                                               "default_physical_cores",
			"treedb.flush_admission.flush_apply_concurrency_defaulted":                                                                "true",
			"treedb.flush_admission.gomaxprocs":                                                                                       "16",
			"treedb.flush_admission.physical_cores":                                                                                   "6",
			"treedb.flush_admission.flush_apply_span_native":                                                                          "true",
			"treedb.flush_admission.flush_backlog_coalescing":                                                                         "true",
			"treedb.flush_admission.leaf_page_read_cache_write_admission":                                                             "adaptive",
			"treedb.cache.memtable_shards":                                                                                            "16",
			"treedb.cache.journal_lanes.configured":                                                                                   "0",
			"treedb.cache.journal_lanes.defaulted":                                                                                    "true",
			"treedb.cache.journal_lanes.effective":                                                                                    "3",
			"treedb.cache.journal_lanes.hot":                                                                                          "1",
			"treedb.cache.journal_lanes.warm":                                                                                         "1",
			"treedb.cache.journal_lanes.cold":                                                                                         "1",
			"treedb.cache.flush_span_run.source_point_ops_total":                                                                      "11",
			"treedb.cache.flush_span_run.planned_point_ops_total":                                                                     "10",
			"treedb.cache.flush_span_run.backend_chunks_total":                                                                        "3",
			"treedb.cache.leaf_log_lanes.configured":                                                                                  "4",
			"treedb.cache.leaf_log_lanes.active":                                                                                      "4",
			"treedb.cache.leaf_log_lanes.append_lanes_used":                                                                           "3",
			"treedb.cache.leaf_log_lanes.append_calls_total":                                                                          "12",
			"treedb.cache.leaf_log_lanes.append_pages_total":                                                                          "21",
			"treedb.cache.leaf_log_lanes.append_bytes_total":                                                                          "4096",
			"treedb.cache.leaf_log_lanes.append_lock_wait_ns_total":                                                                   "700",
			"treedb.cache.leaf_log_lanes.append_lock_hold_ns_total":                                                                   "900",
			"treedb.cache.leaf_log_lanes.append_errors_total":                                                                         "1",
			"treedb.cache.leaf_log_lanes.segment_rotations_total":                                                                     "2",
			"treedb.cache.flush_span_run.target_leaf_spans_total":                                                                     "4",
			"treedb.cache.flush_span_run.target_leaves_split_across_chunks_total":                                                     "1",
			"treedb.cache.flush_span_run.single_op_span_ratio":                                                                        "0.250000",
			"treedb.cache.flush_backlog_coalescing.admitted_runs_total":                                                               "2",
			"treedb.cache.flush_backlog_coalescing.selected_memtables_max":                                                            "8",
			"treedb.cache.flush_backlog_coalescing.skip.reason.memory_budget_total":                                                   "1",
			"treedb.cache.checkpoint.flushmu_wait_total_ms":                                                                           "1.250",
			"treedb.cache.checkpoint.stage.value_log_flush.total_ns":                                                                  "22",
			"treedb.cache.checkpoint.stage.flush_all.total_ns":                                                                        "33",
			"treedb.cache.checkpoint.stage.reducer_publish.total_ns":                                                                  "44",
			"treedb.flush_apply.old_leaf_read_decode.bytes_per_op":                                                                    "2.200000",
			"treedb.flush_apply.leaf_log_output.append_wait_ns_total":                                                                 "1234",
			"treedb.flush_apply.leaf_log_output.append_calls_total":                                                                   "5",
			"treedb.flush_apply.leaf_log_output.append_pages_total":                                                                   "9",
			"treedb.flush_apply.leaf_log_output.lane.tasks_total":                                                                     "8",
			"treedb.flush_apply.leaf_log_output.lane.tasks_lanes_used":                                                                "4",
			"treedb.flush_apply.leaf_log_output.lane.tasks_max":                                                                       "3",
			"treedb.flush_apply.leaf_log_output.lane.tasks_overflow_total":                                                            "0",
			"treedb.flush_apply.span_native.scheduler.worker_busy_ns_total":                                                           "7000",
			"treedb.flush_apply.span_native.scheduler.worker_idle_ns_total":                                                           "3000",
			"treedb.flush_apply.span_native.scheduler.worker_wait_ns_total":                                                           "2500",
			"treedb.flush_apply.span_native.scheduler.ready_tasks_total":                                                              "8",
			"treedb.flush_apply.span_native.scheduler.dispatched_tasks_total":                                                         "8",
			"treedb.flush_apply.span_native.scheduler.completed_tasks_total":                                                          "8",
			"treedb.flush_apply.span_native.scheduler.queue_depth_max":                                                                "4",
			"treedb.flush_apply.span_native.scheduler.scheduled_workers_total":                                                        "4",
			"treedb.flush_apply.span_native.scheduler.scheduled_workers_max":                                                          "4",
			"treedb.flush_apply.span_native.scheduler.task_spans_per_task":                                                            "6.000000",
			"treedb.flush_apply.span_native.scheduler.task_spans_max":                                                                 "9",
			"treedb.flush_apply.span_native.scheduler.task_ops_per_task":                                                              "7.000000",
			"treedb.flush_apply.span_native.scheduler.task_ops_max":                                                                   "11",
			"treedb.flush_apply.span_native.scheduler.task_bytes_per_task":                                                            "512.000000",
			"treedb.flush_apply.span_native.scheduler.task_bytes_max":                                                                 "1024",
			"treedb.flush_apply.span_native.scheduler.single_span_tasks_total":                                                        "1",
			"treedb.flush_apply.publish_prepare.ns_total":                                                                             "44",
			"treedb.flush_apply.publish_final_install.ns_total":                                                                       "55",
			"treedb.flush_apply.publish_total.ns_total":                                                                               "99",
			"treedb.flush_apply.reducer_publish.ns_total":                                                                             "99",
			"treedb.flush_apply.span_native.fallback.reason.span_native_not_implemented.ops_total":                                    "10",
			"treedb.flush_apply.span_native.fallback.reason.root_mismatch.ops_total":                                                  "1",
			"treedb.flush_apply.span_native.fallback.reason.close_or_checkpoint.ops_total":                                            "2",
			"treedb.flush_apply.span_native.fallback.reason.output_ownership_failure.ops_total":                                       "3",
			"treedb.flush_apply.span_native.fallback.reason.reducer_validation_failed.ops_total":                                      "4",
			"treedb.publish.ordered_root_delta_group.span_native.candidate_ops_total":                                                 "12",
			"treedb.publish.ordered_root_delta_group.span_native.eligible_ops_total":                                                  "0",
			"treedb.publish.ordered_root_delta_group.span_native.used_ops_total":                                                      "0",
			"treedb.publish.ordered_root_delta_group.span_native.ineligible_ops_total":                                                "12",
			"treedb.publish.ordered_root_delta_group.span_native.fallbacks_total":                                                     "3",
			"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.count_total":             "3",
			"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.ops_total":               "12",
			"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.prepare_error.count_total":                           "1",
			"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.prepare_error.ops_total":                             "2",
			"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.unknown.count_total":                                 "0",
			"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.unknown.ops_total":                                   "0",
			"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.observations_total":                        "3",
			"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.candidate_ops_total":                       "12",
			"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallbacks_total":                           "3",
			"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.count_total": "1",
			"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.ops_total":   "2",
			"treedb.publish.ordered_root_delta_group.span_native.route.command_wal_publish.observations_total":                        "1",
			"treedb.publish.ordered_root_delta_group.span_native.route.command_wal_publish.candidate_ops_total":                       "4",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.status":                             "fallback",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.fallback_reason":                    "span_native_not_implemented",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.admission_reason":                   "auto_admitted_hardware_aware",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.command_wal_publish.status":                             "fallback",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.command_wal_publish.fallback_reason":                    "span_native_not_implemented",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.overlay_cold_build.status":                              "ineligible",
			"treedb.publish.ordered_root_delta_group.span_native.triage.route.overlay_cold_build.fallback_reason":                     "cold_build",
		},
	}

	got := renderTreeDBSelectedStatsString(instances, stats)
	for _, want := range []string{
		"flush_admission.policy: auto",
		"flush_admission.admitted: true",
		"flush_admission.reason: auto_admitted_hardware_aware",
		"flush_admission.flush_apply_concurrency_configured: 0",
		"flush_admission.flush_apply_concurrency: 6",
		"flush_admission.flush_apply_concurrency_cap_reason: default_physical_cores",
		"flush_admission.flush_apply_concurrency_defaulted: true",
		"flush_admission.gomaxprocs: 16",
		"flush_admission.physical_cores: 6",
		"flush_admission.flush_apply_span_native: true",
		"flush_admission.flush_backlog_coalescing: true",
		"flush_admission.leaf_page_read_cache_write_admission: adaptive",
		"memtable_shards: 16",
		"journal_lanes.configured: 0",
		"journal_lanes.defaulted: true",
		"journal_lanes.effective: 3",
		"journal_lanes.hot: 1",
		"journal_lanes.warm: 1",
		"journal_lanes.cold: 1",
		"flush_span_run.source_point_ops_total: 11",
		"flush_span_run.planned_point_ops_total: 10",
		"flush_span_run.backend_chunks_total: 3",
		"leaf_log_lanes.configured: 4",
		"leaf_log_lanes.active: 4",
		"leaf_log_lanes.append_lanes_used: 3",
		"leaf_log_lanes.append_calls_total: 12",
		"leaf_log_lanes.append_pages_total: 21",
		"leaf_log_lanes.append_bytes_total: 4096",
		"leaf_log_lanes.append_lock_wait_ns_total: 700",
		"leaf_log_lanes.append_lock_hold_ns_total: 900",
		"leaf_log_lanes.append_errors_total: 1",
		"leaf_log_lanes.segment_rotations_total: 2",
		"flush_span_run.target_leaf_spans_total: 4",
		"flush_span_run.target_leaves_split_across_chunks_total: 1",
		"flush_span_run.single_op_span_ratio: 0.250000",
		"flush_backlog_coalescing.admitted_runs_total: 2",
		"flush_backlog_coalescing.selected_memtables_max: 8",
		"flush_backlog_coalescing.skip.memory_budget_total: 1",
		"checkpoint.flushmu_wait_total_ms: 1.250",
		"checkpoint.stage.value_log_flush.total_ns: 22",
		"checkpoint.stage.flush_all.total_ns: 33",
		"checkpoint.stage.reducer_publish.total_ns: 44",
		"flush_apply.old_leaf_read_decode.bytes_per_op: 2.200000",
		"flush_apply.leaf_log_output.append_wait_ns_total: 1234",
		"flush_apply.leaf_log_output.append_calls_total: 5",
		"flush_apply.leaf_log_output.append_pages_total: 9",
		"flush_apply.leaf_log_output.lane.tasks_total: 8",
		"flush_apply.leaf_log_output.lane.tasks_lanes_used: 4",
		"flush_apply.leaf_log_output.lane.tasks_max: 3",
		"flush_apply.leaf_log_output.lane.tasks_overflow_total: 0",
		"flush_apply.span_native.scheduler.worker_busy_ns_total: 7000",
		"flush_apply.span_native.scheduler.worker_idle_ns_total: 3000",
		"flush_apply.span_native.scheduler.worker_wait_ns_total: 2500",
		"flush_apply.span_native.scheduler.ready_tasks_total: 8",
		"flush_apply.span_native.scheduler.dispatched_tasks_total: 8",
		"flush_apply.span_native.scheduler.completed_tasks_total: 8",
		"flush_apply.span_native.scheduler.queue_depth_max: 4",
		"flush_apply.span_native.scheduler.scheduled_workers_total: 4",
		"flush_apply.span_native.scheduler.scheduled_workers_max: 4",
		"flush_apply.span_native.scheduler.task_spans_per_task: 6.000000",
		"flush_apply.span_native.scheduler.task_spans_max: 9",
		"flush_apply.span_native.scheduler.task_ops_per_task: 7.000000",
		"flush_apply.span_native.scheduler.task_ops_max: 11",
		"flush_apply.span_native.scheduler.task_bytes_per_task: 512.000000",
		"flush_apply.span_native.scheduler.task_bytes_max: 1024",
		"flush_apply.span_native.scheduler.single_span_tasks_total: 1",
		"flush_apply.publish_prepare.ns_total: 44",
		"flush_apply.publish_final_install.ns_total: 55",
		"flush_apply.publish_total.ns_total: 99",
		"flush_apply.reducer_publish.ns_total: 99",
		"flush_apply.span_native.fallback.not_implemented_ops_total: 10",
		"flush_apply.span_native.fallback.root_mismatch_ops_total: 1",
		"flush_apply.span_native.fallback.close_or_checkpoint_ops_total: 2",
		"flush_apply.span_native.fallback.output_ownership_failure_ops_total: 3",
		"flush_apply.span_native.fallback.reducer_validation_failed_ops_total: 4",
		"publish.ordered_root_delta_group.span_native.candidate_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.eligible_ops_total: 0",
		"publish.ordered_root_delta_group.span_native.used_ops_total: 0",
		"publish.ordered_root_delta_group.span_native.ineligible_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.fallbacks_total: 3",
		"publish.ordered_root_delta_group.span_native.fallback.not_implemented_count_total: 3",
		"publish.ordered_root_delta_group.span_native.fallback.not_implemented_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.fallback.prepare_error_count_total: 1",
		"publish.ordered_root_delta_group.span_native.fallback.prepare_error_ops_total: 2",
		"publish.ordered_root_delta_group.span_native.fallback.unknown_count_total: 0",
		"publish.ordered_root_delta_group.span_native.fallback.unknown_ops_total: 0",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.observations_total: 3",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.candidate_ops_total: 12",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallbacks_total: 3",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.count_total: 1",
		"publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.ops_total: 2",
		"publish.ordered_root_delta_group.span_native.route.command_wal_publish.observations_total: 1",
		"publish.ordered_root_delta_group.span_native.route.command_wal_publish.candidate_ops_total: 4",
		"publish.ordered_root_delta_group.span_native.triage.delta_batch_publish.status: fallback",
		"publish.ordered_root_delta_group.span_native.triage.delta_batch_publish.fallback_reason: span_native_not_implemented",
		"publish.ordered_root_delta_group.span_native.triage.delta_batch_publish.admission_reason: auto_admitted_hardware_aware",
		"publish.ordered_root_delta_group.span_native.triage.command_wal_publish.status: fallback",
		"publish.ordered_root_delta_group.span_native.triage.command_wal_publish.fallback_reason: span_native_not_implemented",
		"publish.ordered_root_delta_group.span_native.triage.overlay_cold_build.status: ineligible",
		"publish.ordered_root_delta_group.span_native.triage.overlay_cold_build.fallback_reason: cold_build",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected %q in selected stats, got:\n%s", want, got)
		}
	}
}

func TestRenderTreeDBSelectedStatsString_PrefersBackendMmapReadFamily(t *testing.T) {
	instances := []*DBInstance{
		{Name: "tree", Wrapper: &fixedNameDB{name: "TreeDB"}},
	}
	stats := map[string]map[string]string{
		"TreeDB": {
			"treedb.cache.vlog_mmap.read.hits":              "0",
			"treedb.cache.vlog_mmap.read.fallback_readat":   "0",
			"treedb.vlog.mmap_read.hits":                    "10626606",
			"treedb.vlog.mmap_read.miss_no_mapping":         "10",
			"treedb.vlog.mmap_read.fallback_readat":         "0",
			"treedb.vlog.mmap_read.hit_ratio":               "1.000000",
			"treedb.vlog.mmap_max_mapped_leaf_sealed_bytes": "2147483648",
		},
	}

	got := renderTreeDBSelectedStatsString(instances, stats)
	for _, want := range []string{
		"vlog_mmap.read.hits: 10626606",
		"vlog_mmap.read.miss_no_mapping: 10",
		"vlog_mmap.read.hit_ratio: 1.000000",
		"vlog_mmap.max_mapped_leaf_sealed_bytes: 2147483648",
	} {
		if !strings.Contains(got, want) {
			t.Fatalf("expected %q in selected stats, got:\n%s", want, got)
		}
	}
	if strings.Contains(got, "vlog_mmap.read.hits: 0") {
		t.Fatalf("selected stats used stale cache alias instead of backend family:\n%s", got)
	}
}

func TestSnapshotSelectedTreeDBStats_PrefersBackendMmapReadFamilyAndKeepsValidZero(t *testing.T) {
	db := &statsOnlyDB{
		fixedNameDB: fixedNameDB{name: "TreeDB"},
		stats: map[string]string{
			"treedb.cache.vlog_mmap.read.hits":      "99",
			"treedb.vlog.mmap_read.hits":            "0",
			"treedb.vlog.mmap_read.fallback_readat": "0",
		},
	}

	got := snapshotSelectedTreeDBStats(db)
	if got.mmapHits != 0 || got.mmapFallbackReadAt != 0 {
		t.Fatalf("expected valid backend zero values to win, got %+v", got)
	}
}

func TestComputeTreeDBPerfMetrics_PopulatesMmapDeltaFromBackendStats(t *testing.T) {
	before := snapshotSelectedTreeDBStats(&statsOnlyDB{
		fixedNameDB: fixedNameDB{name: "TreeDB"},
		stats: map[string]string{
			"treedb.cache.vlog_mmap.read.hits":            "0",
			"treedb.cache.vlog_mmap.read.fallback_readat": "0",
			"treedb.vlog.mmap_read.hits":                  "10",
			"treedb.vlog.mmap_read.fallback_readat":       "4",
		},
	})
	after := snapshotSelectedTreeDBStats(&statsOnlyDB{
		fixedNameDB: fixedNameDB{name: "TreeDB"},
		stats: map[string]string{
			"treedb.cache.vlog_mmap.read.hits":            "0",
			"treedb.cache.vlog_mmap.read.fallback_readat": "0",
			"treedb.vlog.mmap_read.hits":                  "35",
			"treedb.vlog.mmap_read.fallback_readat":       "9",
		},
	})

	got := computeTreeDBPerfMetrics(before, after, treeDBSnapshotPerfMetrics{})
	if got.Mmap.Hits != 25 || got.Mmap.FallbackReadAt != 5 {
		t.Fatalf("unexpected backend mmap deltas: %+v", got.Mmap)
	}
	if got.Mmap.HitRatio != 0.8333333333333334 {
		t.Fatalf("unexpected hit ratio: %.12f", got.Mmap.HitRatio)
	}
}

func TestRenderMarkdownSweep_IncludesTreeDBPerfAndStatsSections(t *testing.T) {
	makeRun := func(keys int, hits uint64, pinned int64) BenchRun {
		return BenchRun{
			Config: BenchConfig{
				Keys:         keys,
				ValueSize:    16,
				BatchSize:    10,
				RangeQueries: 0,
				RangeSpan:    0,
			},
			Instances: []*DBInstance{
				{Name: "tree", Wrapper: &fixedNameDB{name: "TreeDB"}},
			},
			TestOrder: []string{"random_read_parallel"},
			DisplayNames: map[string]string{
				"random_read_parallel": "Random Read (Parallel)",
			},
			Results: map[string]map[string]float64{
				"random_read_parallel": {
					"TreeDB": 1234,
				},
			},
			TreeDBPerf: map[string]map[string]treeDBPerfMetrics{
				"random_read_parallel": {
					"TreeDB": {
						Mmap: treeDBMmapPerfMetrics{
							Hits:           hits,
							FallbackReadAt: 1,
							HitRatio:       0.5,
						},
					},
				},
			},
			TreeDBStats: map[string]map[string]string{
				"TreeDB": {
					"treedb.cache.vlog_mmap.read.hits":           "7",
					"treedb.cache.flush_apply.planning_ns_total": formatInt(100 + int(pinned)),
					"treedb.leaf_generation.generations.pinned":  formatInt(int(pinned)),
				},
			},
		}
	}

	md := renderMarkdownSweep([]BenchRun{
		makeRun(100, 7, 1),
		makeRun(200, 9, 2),
	})
	if !strings.Contains(md, "## TreeDB Perf Instrumentation") {
		t.Fatalf("expected TreeDB perf section, got:\n%s", md)
	}
	if !strings.Contains(md, "keys=100") || !strings.Contains(md, "keys=200") {
		t.Fatalf("expected keyed perf/stats subsections, got:\n%s", md)
	}
	if !strings.Contains(md, "vlog_mmap.read.hits.delta=7") || !strings.Contains(md, "vlog_mmap.read.hits.delta=9") {
		t.Fatalf("expected sweep perf details, got:\n%s", md)
	}
	if !strings.Contains(md, "## TreeDB Selected Stats (End of Run)") {
		t.Fatalf("expected TreeDB selected stats section, got:\n%s", md)
	}
	if !strings.Contains(md, "leaf_generation.generations.pinned: 1") || !strings.Contains(md, "leaf_generation.generations.pinned: 2") {
		t.Fatalf("expected sweep selected stats details, got:\n%s", md)
	}
	if !strings.Contains(md, "flush_apply.cache.planning_ns_total: 101") || !strings.Contains(md, "flush_apply.cache.planning_ns_total: 102") {
		t.Fatalf("expected flush/apply selected stats details, got:\n%s", md)
	}
}

func TestRunFlushDrainSuite_ShortKeys(t *testing.T) {
	cfg := BenchConfig{
		Keys:                   1,
		ValueSize:              128,
		BatchSize:              1000,
		DBsArg:                 "treedb",
		TestsArg:               "all",
		KeepDir:                false,
		Progress:               false,
		SeedUsed:               1,
		CheckpointBetweenTests: true,
		MaxWall:                10 * time.Second,
	}
	if _, err := runFlushDrainSuite(cfg); err != nil {
		t.Fatalf("runFlushDrainSuite failed: %v", err)
	}
}

func TestWriteBenchprofArtifacts_WritesJSONAndMarkdown(t *testing.T) {
	dir := t.TempDir()
	runs := []BenchRun{
		{
			Config: BenchConfig{
				Keys:    123,
				Profile: "fast",
			},
			Results: map[string]map[string]float64{
				"full_scan": {
					"TreeDB": 1000,
				},
				"prefix_scan": {
					"TreeDB": 1200,
				},
			},
			TreeDBPerf: map[string]map[string]treeDBPerfMetrics{
				"full_scan": {
					"TreeDB": {
						Mmap: treeDBMmapPerfMetrics{Hits: 10, FallbackReadAt: 2, HitRatio: 0.833333},
					},
				},
			},
			TreeDBStats: map[string]map[string]string{
				"TreeDB": {
					"treedb.cache.vlog_mmap.read.hits":                                                                                        "10",
					"treedb.cache.vlog_mmap.max_mapped_leaf_sealed_bytes":                                                                     "2147483648",
					"treedb.vlog.mmap_max_mapped_leaf_sealed_segments":                                                                        "512",
					"treedb.cache.flush_apply.planning_ns_total":                                                                              "11",
					"treedb.cache.flush_span_run.source_point_ops_total":                                                                      "11",
					"treedb.cache.flush_span_run.planned_point_ops_total":                                                                     "10",
					"treedb.cache.flush_span_run.backend_chunks_total":                                                                        "3",
					"treedb.cache.checkpoint.stage.reducer_publish.total_ns":                                                                  "44",
					"treedb.flush_apply.old_leaf_read_decode.bytes_total":                                                                     "22",
					"treedb.flush_apply.old_leaf_read_decode.bytes_per_op":                                                                    "2.200000",
					"treedb.flush_apply.leaf_log_output.append_wait_ns_total":                                                                 "1234",
					"treedb.flush_apply.span_native.scheduler.worker_busy_ns_total":                                                           "7000",
					"treedb.flush_apply.span_native.scheduler.worker_idle_ns_total":                                                           "3000",
					"treedb.flush_apply.span_native.scheduler.ready_tasks_total":                                                              "8",
					"treedb.flush_apply.span_native.scheduler.task_spans_per_task":                                                            "6.000000",
					"treedb.flush_apply.publish_prepare.ns_total":                                                                             "44",
					"treedb.flush_apply.publish_final_install.ns_total":                                                                       "55",
					"treedb.flush_apply.publish_total.ns_total":                                                                               "99",
					"treedb.flush_apply.reducer_publish.ns_total":                                                                             "99",
					"treedb.flush_apply.span_native.fallback.reason.span_native_not_implemented.ops_total":                                    "10",
					"treedb.publish.ordered_root_delta_group.root_apply_calls_total":                                                          "4",
					"treedb.publish.ordered_root_delta_group.publish_prepare_ns_total":                                                        "66",
					"treedb.publish.ordered_root_delta_group.span_native.candidate_ops_total":                                                 "12",
					"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.count_total":             "3",
					"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.ops_total":               "12",
					"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.prepare_error.count_total":                           "1",
					"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.prepare_error.ops_total":                             "2",
					"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.count_total": "1",
					"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.ops_total":   "2",
					"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.fallback_reason":                    "span_native_not_implemented",
					"treedb.cache.vlog_auto.frames.block_lz4":                                                                                 "5",
					"treedb.cache.vlog_block.k.bucket.lz4.le_1":                                                                               "5",
					"treedb.cache.vlog_outer_leaf_codec.frames.lz4":                                                                           "5",
					"treedb.unselected": "drop",
				},
			},
		},
	}

	if err := writeBenchprofArtifacts(dir, "native-fastpath", runs); err != nil {
		t.Fatalf("writeBenchprofArtifacts: %v", err)
	}

	jsonPath := filepath.Join(dir, "benchprof_results.json")
	mdPath := filepath.Join(dir, "benchprof_results.md")
	if _, err := os.Stat(jsonPath); err != nil {
		t.Fatalf("expected json output: %v", err)
	}
	if _, err := os.Stat(mdPath); err != nil {
		t.Fatalf("expected markdown output: %v", err)
	}
	mdData, err := os.ReadFile(mdPath)
	if err != nil {
		t.Fatalf("read markdown: %v", err)
	}
	if !strings.Contains(string(mdData), "- execution path: `native-fastpath`") {
		t.Fatalf("markdown missing execution path label:\n%s", string(mdData))
	}
	var parsed benchprofExport
	data, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json: %v", err)
	}
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("unmarshal json: %v", err)
	}
	if len(parsed.Runs) != 1 {
		t.Fatalf("expected 1 run in json, got %d", len(parsed.Runs))
	}
	if got, want := parsed.Runs[0].ExecutionPath, "native-fastpath"; got != want {
		t.Fatalf("unexpected execution path: got %q want %q", got, want)
	}
	if got := parsed.Runs[0].Results["full_scan"]["TreeDB"]; got != 1000 {
		t.Fatalf("unexpected full_scan value: %v", got)
	}
	if got := parsed.Runs[0].TreeDBPerf["full_scan"]["TreeDB"].Mmap.Hits; got != 10 {
		t.Fatalf("unexpected TreeDB perf mmap hits: %v", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.publish.ordered_root_delta_group.root_apply_calls_total"]; got != "4" {
		t.Fatalf("unexpected TreeDB selected stat root_apply_calls_total=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.publish.ordered_root_delta_group.publish_prepare_ns_total"]; got != "66" {
		t.Fatalf("unexpected TreeDB selected stat publish_prepare_ns_total=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.cache.vlog_mmap.max_mapped_leaf_sealed_bytes"]; got != "2147483648" {
		t.Fatalf("unexpected cache leaf mmap budget stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.vlog.mmap_max_mapped_leaf_sealed_segments"]; got != "512" {
		t.Fatalf("unexpected backend leaf mmap budget stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.cache.flush_apply.planning_ns_total"]; got != "11" {
		t.Fatalf("unexpected cache flush planning stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.cache.flush_span_run.source_point_ops_total"]; got != "11" {
		t.Fatalf("unexpected source point ops stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.cache.flush_span_run.planned_point_ops_total"]; got != "10" {
		t.Fatalf("unexpected planned point ops stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.cache.flush_span_run.backend_chunks_total"]; got != "3" {
		t.Fatalf("unexpected span-run chunk stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.cache.checkpoint.stage.reducer_publish.total_ns"]; got != "44" {
		t.Fatalf("unexpected checkpoint reducer/publish stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.flush_apply.old_leaf_read_decode.bytes_total"]; got != "22" {
		t.Fatalf("unexpected backend flush old-leaf stat=%q", got)
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.flush_apply.old_leaf_read_decode.bytes_per_op"]; got != "2.200000" {
		t.Fatalf("unexpected old-leaf bytes/op stat=%q", got)
	}
	for key, want := range map[string]string{
		"treedb.flush_apply.leaf_log_output.append_wait_ns_total":       "1234",
		"treedb.flush_apply.span_native.scheduler.worker_busy_ns_total": "7000",
		"treedb.flush_apply.span_native.scheduler.worker_idle_ns_total": "3000",
		"treedb.flush_apply.span_native.scheduler.ready_tasks_total":    "8",
		"treedb.flush_apply.span_native.scheduler.task_spans_per_task":  "6.000000",
		"treedb.flush_apply.publish_prepare.ns_total":                   "44",
		"treedb.flush_apply.publish_final_install.ns_total":             "55",
		"treedb.flush_apply.publish_total.ns_total":                     "99",
		"treedb.flush_apply.reducer_publish.ns_total":                   "99",
	} {
		if got := parsed.Runs[0].TreeDBStats["TreeDB"][key]; got != want {
			t.Fatalf("unexpected TreeDB scheduler/wait stat %s=%q want %q", key, got, want)
		}
	}
	if got := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.flush_apply.span_native.fallback.reason.span_native_not_implemented.ops_total"]; got != "10" {
		t.Fatalf("unexpected span-native fallback stat=%q", got)
	}
	for key, want := range map[string]string{
		"treedb.publish.ordered_root_delta_group.span_native.candidate_ops_total":                                                 "12",
		"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.count_total":             "3",
		"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.span_native_not_implemented.ops_total":               "12",
		"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.prepare_error.count_total":                           "1",
		"treedb.publish.ordered_root_delta_group.span_native.fallback.reason.prepare_error.ops_total":                             "2",
		"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.count_total": "1",
		"treedb.publish.ordered_root_delta_group.span_native.route.delta_batch_publish.fallback.reason.prepare_error.ops_total":   "2",
		"treedb.publish.ordered_root_delta_group.span_native.triage.route.delta_batch_publish.fallback_reason":                    "span_native_not_implemented",
	} {
		if got := parsed.Runs[0].TreeDBStats["TreeDB"][key]; got != want {
			t.Fatalf("unexpected ordered-root span-native stat %s=%q want %q", key, got, want)
		}
	}
	for key, want := range map[string]string{
		"treedb.cache.vlog_auto.frames.block_lz4":       "5",
		"treedb.cache.vlog_block.k.bucket.lz4.le_1":     "5",
		"treedb.cache.vlog_outer_leaf_codec.frames.lz4": "5",
	} {
		if got := parsed.Runs[0].TreeDBStats["TreeDB"][key]; got != want {
			t.Fatalf("unexpected TreeDB codec stat %s=%q want %q", key, got, want)
		}
	}
	if _, ok := parsed.Runs[0].TreeDBStats["TreeDB"]["treedb.unselected"]; ok {
		t.Fatalf("unselected TreeDB stat was exported: %#v", parsed.Runs[0].TreeDBStats["TreeDB"])
	}
	var raw map[string]any
	if err := json.Unmarshal(data, &raw); err != nil {
		t.Fatalf("unmarshal raw json: %v", err)
	}
	runsValue, ok := raw["runs"].([]any)
	if !ok || len(runsValue) != 1 {
		t.Fatalf("expected 1 raw run in json, got %#v", raw["runs"])
	}
	runValue, ok := runsValue[0].(map[string]any)
	if !ok {
		t.Fatalf("expected raw run object, got %#v", runsValue[0])
	}
	if _, ok := runValue["treedb_stats"]; !ok {
		t.Fatalf("expected treedb_stats in benchprof json, got: %#v", runValue)
	}
}

func TestWriteBenchprofArtifacts_OmitsNaNResultsForJSON(t *testing.T) {
	dir := t.TempDir()
	run := BenchRun{
		Config: BenchConfig{Keys: 10, Profile: "fast"},
		Results: map[string]map[string]float64{
			"batch_delete_range": {
				"LevelDB":     500,
				"Unsupported": math.NaN(),
			},
			"unsupported_only": {
				"Unsupported": math.NaN(),
			},
		},
	}
	jsonPath := filepath.Join(dir, "benchprof_results.json")
	mdPath := filepath.Join(dir, "benchprof_results.md")
	if err := writeBenchprofArtifactsToPaths(jsonPath, mdPath, "native-fastpath", []BenchRun{run}); err != nil {
		t.Fatalf("writeBenchprofArtifactsToPaths: %v", err)
	}

	data, err := os.ReadFile(jsonPath)
	if err != nil {
		t.Fatalf("read json: %v", err)
	}
	var parsed benchprofExport
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("unmarshal json: %v", err)
	}
	results := parsed.Runs[0].Results["batch_delete_range"]
	if got := results["LevelDB"]; got != 500 {
		t.Fatalf("LevelDB result=%v want 500", got)
	}
	if _, ok := results["Unsupported"]; ok {
		t.Fatalf("NaN unsupported result should be omitted from JSON: %s", data)
	}
	unsupportedOnly, ok := parsed.Runs[0].Results["unsupported_only"]
	if !ok {
		t.Fatalf("all-NaN test key should be preserved for profile parsing: %s", data)
	}
	if len(unsupportedOnly) != 0 {
		t.Fatalf("all-NaN test should export an empty result map, got %#v", unsupportedOnly)
	}
}

func TestComputeTreeDBPerfMetrics_SaturatesCounterRegression(t *testing.T) {
	metrics := computeTreeDBPerfMetrics(
		treeDBSelectedStats{
			mmapHits:           11,
			mmapMissOutOfRange: 13,
			mmapMissNoMapping:  17,
			mmapMissDeadCap:    19,
			mmapFallbackReadAt: 23,
			leafGenerationsPin: 5,
			leafPinsTotal:      7,
		},
		treeDBSelectedStats{
			mmapHits:           3,
			mmapMissOutOfRange: 2,
			mmapMissNoMapping:  1,
			mmapMissDeadCap:    18,
			mmapFallbackReadAt: 4,
			leafGenerationsPin: 2,
			leafPinsTotal:      9,
		},
		treeDBSnapshotPerfMetrics{},
	)
	if metrics.Mmap.Hits != 0 || metrics.Mmap.MissOutOfRange != 0 || metrics.Mmap.MissNoMapping != 0 || metrics.Mmap.FallbackReadAt != 0 {
		t.Fatalf("expected saturating mmap deltas, got %+v", metrics.Mmap)
	}
	if metrics.Mmap.MissDeadMapCap != 0 {
		t.Fatalf("expected saturating dead-map delta, got %d", metrics.Mmap.MissDeadMapCap)
	}
	if metrics.LeafGenerationsPinnedAfter != 2 {
		t.Fatalf("expected after-value leaf generations pinned, got %d", metrics.LeafGenerationsPinnedAfter)
	}
	if metrics.LeafPinsTotalAfter != 9 {
		t.Fatalf("expected after-value leaf pins total, got %d", metrics.LeafPinsTotalAfter)
	}
}

func TestWriteBenchprofArtifacts_InvalidExecutionPath(t *testing.T) {
	dir := t.TempDir()
	runs := []BenchRun{{
		Config: BenchConfig{Keys: 1, Profile: "fast"},
		Results: map[string]map[string]float64{
			"full_scan": {"TreeDB": 1},
		},
	}}

	for _, path := range []string{"oracle,native-fastpath", "native-fastpath+legacy"} {
		if err := writeBenchprofArtifacts(dir, path, runs); err == nil {
			t.Fatalf("expected invalid execution path %q to fail", path)
		} else if !strings.Contains(err.Error(), "mixed-path labels are forbidden") {
			t.Fatalf("unexpected error for %q: %v", path, err)
		}
	}
}

func TestWriteBenchprofArtifacts_InvalidExecutionPathListsAllowedValues(t *testing.T) {
	dir := t.TempDir()
	runs := []BenchRun{{
		Config: BenchConfig{Keys: 1, Profile: "fast"},
		Results: map[string]map[string]float64{
			"full_scan": {"TreeDB": 1},
		},
	}}

	err := writeBenchprofArtifacts(dir, "foo", runs)
	if err == nil {
		t.Fatal("expected invalid execution path to fail")
	}
	if !strings.Contains(err.Error(), "expected one of oracle|native-fastpath|m8-m14-10mm-gate|span-native-default-gate|span-native-read-scan-guardrail") {
		t.Fatalf("unexpected error: %v", err)
	}
	if strings.Contains(err.Error(), "mixed-path labels are forbidden") {
		t.Fatalf("non-mixed invalid label reported as mixed: %v", err)
	}
}

func TestWriteBenchprofArtifacts_AcceptsM8M14GateExecutionPath(t *testing.T) {
	dir := t.TempDir()
	runs := []BenchRun{{
		Config: BenchConfig{Keys: 1, Profile: "fast"},
		Results: map[string]map[string]float64{
			"full_scan": {"TreeDB": 1},
		},
	}}
	if err := writeBenchprofArtifacts(dir, "m8-m14-10mm-gate", runs); err != nil {
		t.Fatalf("m8-m14 gate execution path should be accepted: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "benchprof_results.json"))
	if err != nil {
		t.Fatalf("read benchprof results: %v", err)
	}
	var parsed benchprofExport
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("parse benchprof results: %v", err)
	}
	if len(parsed.Runs) != 1 {
		t.Fatalf("benchprof runs=%d want 1", len(parsed.Runs))
	}
	if got := parsed.Runs[0].ExecutionPath; got != "m8-m14-10mm-gate" {
		t.Fatalf("execution_path=%q want m8-m14-10mm-gate", got)
	}
}

func TestWriteBenchprofArtifacts_AcceptsSpanNativeCloseoutExecutionPaths(t *testing.T) {
	for _, path := range []string{"span-native-default-gate", "span-native-read-scan-guardrail"} {
		t.Run(path, func(t *testing.T) {
			dir := t.TempDir()
			runs := []BenchRun{{
				Config: BenchConfig{Keys: 1, Profile: "fast"},
				Results: map[string]map[string]float64{
					"full_scan": {"TreeDB": 1},
				},
			}}
			if err := writeBenchprofArtifacts(dir, path, runs); err != nil {
				t.Fatalf("%s execution path should be accepted: %v", path, err)
			}
			data, err := os.ReadFile(filepath.Join(dir, "benchprof_results.json"))
			if err != nil {
				t.Fatalf("read benchprof results: %v", err)
			}
			var parsed benchprofExport
			if err := json.Unmarshal(data, &parsed); err != nil {
				t.Fatalf("parse benchprof results: %v", err)
			}
			if len(parsed.Runs) != 1 {
				t.Fatalf("benchprof runs=%d want 1", len(parsed.Runs))
			}
			if got := parsed.Runs[0].ExecutionPath; got != path {
				t.Fatalf("execution_path=%q want %q", got, path)
			}
		})
	}
}

func TestWriteBenchprofArtifacts_DefaultsExecutionPath(t *testing.T) {
	dir := t.TempDir()
	runs := []BenchRun{{
		Config: BenchConfig{Keys: 1, Profile: "fast"},
		Results: map[string]map[string]float64{
			"full_scan": {"TreeDB": 1},
		},
	}}

	if err := writeBenchprofArtifacts(dir, "", runs); err != nil {
		t.Fatalf("missing execution path should default to native-fastpath: %v", err)
	}
	data, err := os.ReadFile(filepath.Join(dir, "benchprof_results.json"))
	if err != nil {
		t.Fatalf("read benchprof results: %v", err)
	}
	var parsed benchprofExport
	if err := json.Unmarshal(data, &parsed); err != nil {
		t.Fatalf("parse benchprof results: %v", err)
	}
	if len(parsed.Runs) != 1 {
		t.Fatalf("expected one run, got %d", len(parsed.Runs))
	}
	if got, want := parsed.Runs[0].ExecutionPath, "native-fastpath"; got != want {
		t.Fatalf("unexpected execution path: got %q want %q", got, want)
	}
}

func TestWriteRuntimeProfileDeltaProfile_EmptyOutputSkipsFile(t *testing.T) {
	runner := func(basePath, afterPath string) ([]byte, string, error) {
		return nil, "", nil
	}

	outPath := filepath.Join(t.TempDir(), "block_random_read_treedb.pprof")
	if err := os.WriteFile(outPath, []byte("stale"), 0o644); err != nil {
		t.Fatalf("seed stale output: %v", err)
	}

	wrote, err := writeRuntimeProfileDeltaProfileWithRunner("base.pprof", "after.pprof", outPath, runner)
	if err != nil {
		t.Fatalf("writeRuntimeProfileDeltaProfile: %v", err)
	}
	if wrote {
		t.Fatalf("expected empty delta to skip write")
	}
	if _, err := os.Stat(outPath); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("expected no delta file, got stat err=%v", err)
	}
}

func TestGoToolExecutableFallsBackToRuntimeGOROOTWhenPATHMissing(t *testing.T) {
	goroot := runtime.GOROOT()
	if goroot == "" {
		t.Skip("runtime GOROOT unavailable")
	}
	name := "go"
	if runtime.GOOS == "windows" {
		name = "go.exe"
	}
	candidate := filepath.Join(goroot, "bin", name)
	if info, err := os.Stat(candidate); err != nil || info.IsDir() {
		t.Skipf("runtime GOROOT go tool unavailable at %s: stat=(%v, %v)", candidate, info, err)
	}
	t.Setenv("PATH", "")

	path := goToolExecutable()
	if path == "go" || path == "" {
		t.Fatalf("goToolExecutable()=%q, want runtime GOROOT fallback", path)
	}
	if !filepath.IsAbs(path) {
		t.Fatalf("goToolExecutable()=%q, want absolute fallback path", path)
	}
	if info, err := os.Stat(path); err != nil || info.IsDir() {
		t.Fatalf("goToolExecutable()=%q stat=(%v, %v), want executable file", path, info, err)
	}
}

func TestRunBenchmark_ContentionAfterSnapshotsBeforeAllocsPostProcessing(t *testing.T) {
	var events []string
	profileTmpDir := t.TempDir()
	newProfilePath := func(prefix string) (string, error) {
		f, err := os.CreateTemp(profileTmpDir, prefix+"_*.pprof")
		if err != nil {
			return "", err
		}
		path := f.Name()
		if err := f.Close(); err != nil {
			_ = os.Remove(path)
			return "", err
		}
		return path, nil
	}

	profileHooks := &benchmarkProfileHooks{
		startCPUProfile: func(_ io.Writer) error {
			return nil
		},
		stopCPUProfile: func() {
			events = append(events, "cpu_stop")
		},
		writeAllocsSnapshotTemp: func(prefix string) (string, error) {
			events = append(events, prefix)
			return newProfilePath(prefix)
		},
		writeRuntimeProfileSnapshotTemp: func(prefix, profileName string) (string, error) {
			events = append(events, prefix)
			return newProfilePath(prefix)
		},
		writeAllocsDeltaProfile: func(basePath, afterPath, outPath string) error {
			events = append(events, "alloc_delta")
			return nil
		},
		writeRuntimeProfileDeltaProfile: func(basePath, afterPath, outPath string) (bool, error) {
			events = append(events, filepath.Base(outPath))
			return false, nil
		},
	}

	outDir := t.TempDir()
	_, err := runBenchmark(BenchConfig{
		Keys:         64,
		ValueSize:    16,
		BatchSize:    16,
		RangeQueries: 4,
		RangeSpan:    4,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		CPUProfile:    filepath.Join(outDir, "cpu"),
		AllocsProfile: filepath.Join(outDir, "allocs"),
		BlockProfile:  filepath.Join(outDir, "block.pprof"),
		MutexProfile:  filepath.Join(outDir, "mutex.pprof"),
		profileHooks:  profileHooks,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	indexOf := func(target string) int {
		for i, evt := range events {
			if evt == target {
				return i
			}
		}
		return -1
	}

	cpuStopIdx := indexOf("cpu_stop")
	blockAfterIdx := indexOf("unified_bench_block_after")
	mutexAfterIdx := indexOf("unified_bench_mutex_after")
	allocAfterIdx := indexOf("unified_bench_allocs_after")

	if cpuStopIdx < 0 || blockAfterIdx < 0 || mutexAfterIdx < 0 || allocAfterIdx < 0 {
		t.Fatalf("missing expected profiling events: %v", events)
	}
	if cpuStopIdx > blockAfterIdx {
		t.Fatalf("expected cpu_stop before block_after, events=%v", events)
	}
	if cpuStopIdx > mutexAfterIdx {
		t.Fatalf("expected cpu_stop before mutex_after, events=%v", events)
	}
	if blockAfterIdx > allocAfterIdx {
		t.Fatalf("expected block_after before allocs_after, events=%v", events)
	}
	if mutexAfterIdx > allocAfterIdx {
		t.Fatalf("expected mutex_after before allocs_after, events=%v", events)
	}
}

func TestRunBenchmarkDatasetWriteAllocsProfilesExcludeFixtureSetup(t *testing.T) {
	for _, testName := range []string{"dataset_write_random", "dataset_write_sorted"} {
		t.Run(testName, func(t *testing.T) {
			outDir := t.TempDir()
			allocPrefix := filepath.Join(outDir, "allocs")

			_, err := runBenchmark(BenchConfig{
				Keys:              2048,
				ValueSize:         256,
				ValuePattern:      "random",
				BatchSize:         256,
				RangeQueries:      0,
				RangeSpan:         0,
				DBsArg:            "treedb",
				TestsArg:          testName,
				KeepDir:           false,
				Progress:          false,
				SeedUsed:          1,
				AllocsProfile:     allocPrefix,
				AllocsProfileRate: 1,
			})
			if err != nil {
				t.Fatalf("runBenchmark: %v", err)
			}

			profilePath := fmt.Sprintf("%s_%s_treedb.pprof", allocPrefix, testName)
			if _, err := os.Stat(profilePath); err != nil {
				t.Fatalf("expected allocs profile %q: %v", profilePath, err)
			}

			cmd := exec.Command(goToolExecutable(), "tool", "pprof", "-top", "-nodecount=0", "-sample_index=alloc_objects", profilePath)
			out, err := cmd.CombinedOutput()
			if err != nil {
				t.Fatalf("pprof top: %v\n%s", err, out)
			}
			if strings.Contains(string(out), "main.makeValuePool") {
				t.Fatalf("dataset fixture generation leaked into %s allocs profile:\n%s", testName, out)
			}
		})
	}
}

func TestInstallAllocsProfileRateIgnoresWhitespaceOnlyPrefixM11A(t *testing.T) {
	prevRate := runtime.MemProfileRate
	t.Cleanup(func() {
		runtime.MemProfileRate = prevRate
	})
	runtime.MemProfileRate = 4096

	restore := installAllocsProfileRate(BenchConfig{
		AllocsProfile:     " \t ",
		AllocsProfileRate: 1,
	})
	if got := runtime.MemProfileRate; got != 4096 {
		restore()
		t.Fatalf("MemProfileRate changed for whitespace-only allocs profile: got %d", got)
	}
	restore()
	if got := runtime.MemProfileRate; got != 4096 {
		t.Fatalf("MemProfileRate restore changed whitespace-only allocs profile: got %d", got)
	}
}

func TestBenchConfigHasAnyProfileOutputIncludesCheckpointCPUM11A(t *testing.T) {
	if benchConfigHasAnyProfileOutput(BenchConfig{}) {
		t.Fatal("empty config should not report profile output")
	}
	if !benchConfigHasAnyProfileOutput(BenchConfig{CheckpointCPUProfile: " checkpoint_cpu "}) {
		t.Fatal("checkpoint CPU profile should count as profile output")
	}
}

func TestInstallAllocsProfileRateIgnoresFilteredTestsM11A(t *testing.T) {
	prevRate := runtime.MemProfileRate
	t.Cleanup(func() {
		runtime.MemProfileRate = prevRate
	})
	runtime.MemProfileRate = 4096

	restore := installAllocsProfileRate(BenchConfig{
		AllocsProfile:      filepath.Join(t.TempDir(), "allocs"),
		AllocsProfileRate:  1,
		TestsArg:           "sequential_write",
		AllocsProfileTests: map[string]struct{}{"random_read": {}},
	})
	if got := runtime.MemProfileRate; got != 4096 {
		restore()
		t.Fatalf("MemProfileRate changed for filtered allocs profile: got %d", got)
	}
	restore()
	if got := runtime.MemProfileRate; got != 4096 {
		t.Fatalf("MemProfileRate restore changed filtered allocs profile: got %d", got)
	}
}

func TestInstallAllocsProfileRateTreatsEmptyTestsAsFullSelectionM11A(t *testing.T) {
	prevRate := runtime.MemProfileRate
	t.Cleanup(func() {
		runtime.MemProfileRate = prevRate
	})
	runtime.MemProfileRate = 4096

	restore := installAllocsProfileRate(BenchConfig{
		AllocsProfile:      filepath.Join(t.TempDir(), "allocs"),
		AllocsProfileRate:  1,
		TestsArg:           " \t ",
		AllocsProfileTests: map[string]struct{}{"random_read": {}},
	})
	if got := runtime.MemProfileRate; got != 1 {
		restore()
		t.Fatalf("MemProfileRate was not set for default full test selection: got %d", got)
	}
	restore()
	if got := runtime.MemProfileRate; got != 4096 {
		t.Fatalf("MemProfileRate was not restored for default full test selection: got %d", got)
	}
}

func TestInstallAllocsProfileRateAppliesMatchingTestFilterM11A(t *testing.T) {
	prevRate := runtime.MemProfileRate
	t.Cleanup(func() {
		runtime.MemProfileRate = prevRate
	})
	runtime.MemProfileRate = 4096

	restore := installAllocsProfileRate(BenchConfig{
		AllocsProfile:      filepath.Join(t.TempDir(), "allocs"),
		AllocsProfileRate:  1,
		TestsArg:           "sequential_write",
		AllocsProfileTests: map[string]struct{}{"sequential_write": {}},
	})
	if got := runtime.MemProfileRate; got != 1 {
		restore()
		t.Fatalf("MemProfileRate was not set for matching allocs profile filter: got %d", got)
	}
	restore()
	if got := runtime.MemProfileRate; got != 4096 {
		t.Fatalf("MemProfileRate was not restored for matching allocs profile filter: got %d", got)
	}
}

func TestInstallAllocsProfileRateRestoresEnabledPrefixM11A(t *testing.T) {
	prevRate := runtime.MemProfileRate
	t.Cleanup(func() {
		runtime.MemProfileRate = prevRate
	})
	runtime.MemProfileRate = 4096

	restore := installAllocsProfileRate(BenchConfig{
		AllocsProfile:     filepath.Join(t.TempDir(), "allocs"),
		AllocsProfileRate: 1,
	})
	if got := runtime.MemProfileRate; got != 1 {
		restore()
		t.Fatalf("MemProfileRate was not set for enabled allocs profile: got %d", got)
	}
	restore()
	if got := runtime.MemProfileRate; got != 4096 {
		t.Fatalf("MemProfileRate was not restored for enabled allocs profile: got %d", got)
	}
}

func TestRunBenchmarkCPUProfileStartFailureRemovesArtifactM11A(t *testing.T) {
	for _, testName := range []string{"sequential_write", "batch_write_steady"} {
		t.Run(testName, func(t *testing.T) {
			profileHooks := &benchmarkProfileHooks{
				startCPUProfile: func(_ io.Writer) error {
					return errors.New("start failed")
				},
				stopCPUProfile: func() {},
			}
			prefix := filepath.Join(t.TempDir(), "cpu")

			_, err := runBenchmark(BenchConfig{
				Keys:         8,
				ValueSize:    16,
				BatchSize:    4,
				RangeQueries: 0,
				RangeSpan:    0,
				DBsArg:       "treedb",
				TestsArg:     testName,
				KeepDir:      false,
				Progress:     false,
				SeedUsed:     1,
				CPUProfile:   prefix,
				profileHooks: profileHooks,
			})
			if err == nil {
				t.Fatal("expected CPU profile start failure")
			}
			path := fmt.Sprintf("%s_%s_treedb.pprof", prefix, testName)
			if _, statErr := os.Stat(path); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected failed CPU profile artifact to be removed, stat err=%v", statErr)
			}
		})
	}
}

func TestRunBenchmark_EmptyContentionDeltaOmitsArtifactM11A(t *testing.T) {
	var deltas []string
	profileTmpDir := t.TempDir()
	newProfilePath := func(prefix string) (string, error) {
		f, err := os.CreateTemp(profileTmpDir, prefix+"_*.pprof")
		if err != nil {
			return "", err
		}
		path := f.Name()
		if err := f.Close(); err != nil {
			_ = os.Remove(path)
			return "", err
		}
		return path, nil
	}

	profileHooks := &benchmarkProfileHooks{
		writeRuntimeProfileSnapshotTemp: func(prefix, profileName string) (string, error) {
			return newProfilePath(prefix)
		},
		writeRuntimeProfileDeltaProfile: func(basePath, afterPath, outPath string) (bool, error) {
			deltas = append(deltas, filepath.Base(outPath))
			if err := os.WriteFile(outPath, []byte("stale"), 0o644); err != nil {
				return false, err
			}
			return false, nil
		},
	}

	outDir := t.TempDir()
	_, err := runBenchmark(BenchConfig{
		Keys:         64,
		ValueSize:    16,
		BatchSize:    16,
		RangeQueries: 4,
		RangeSpan:    4,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		BlockProfile: filepath.Join(outDir, "block.pprof"),
		MutexProfile: filepath.Join(outDir, "mutex.pprof"),
		profileHooks: profileHooks,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	for _, name := range []string{
		"block_sequential_write_treedb.pprof",
		"mutex_sequential_write_treedb.pprof",
	} {
		if _, statErr := os.Stat(filepath.Join(outDir, name)); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected omitted empty delta artifact %s, stat err=%v", name, statErr)
		}
	}
	if got, want := strings.Join(deltas, ","), "block_sequential_write_treedb.pprof,mutex_sequential_write_treedb.pprof"; got != want {
		t.Fatalf("contention deltas = %s, want %s", got, want)
	}
}

func TestRunBenchmarkRestoresPreviousMutexProfileFractionM11A(t *testing.T) {
	originalFraction := runtime.SetMutexProfileFraction(0)
	t.Cleanup(func() {
		runtime.SetMutexProfileFraction(originalFraction)
	})
	runtime.SetMutexProfileFraction(3)

	_, err := runBenchmark(BenchConfig{
		Keys:                 16,
		ValueSize:            16,
		BatchSize:            8,
		RangeQueries:         1,
		RangeSpan:            4,
		DBsArg:               "treedb",
		TestsArg:             "sequential_write",
		KeepDir:              false,
		Progress:             false,
		SeedUsed:             1,
		MutexProfile:         filepath.Join(t.TempDir(), "mutex.pprof"),
		MutexProfileFraction: 1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if gotPrev := runtime.SetMutexProfileFraction(0); gotPrev != 3 {
		t.Fatalf("mutex profile fraction was not restored: previous=%d want 3", gotPrev)
	}
}

func TestRunBenchmark_IgnoresWhitespaceOnlyRuntimeProfilesM11A(t *testing.T) {
	whitespacePath := " \t "
	_ = os.Remove(whitespacePath)
	t.Cleanup(func() { _ = os.Remove(whitespacePath) })

	var runtimeSnapshots int
	profileHooks := &benchmarkProfileHooks{
		writeRuntimeProfileSnapshotTemp: func(prefix, profileName string) (string, error) {
			runtimeSnapshots++
			return "", errors.New("runtime profile snapshot should be disabled for whitespace-only profile")
		},
	}

	_, err := runBenchmark(BenchConfig{
		Keys:         64,
		ValueSize:    16,
		BatchSize:    16,
		RangeQueries: 4,
		RangeSpan:    4,
		DBsArg:       "treedb",
		TestsArg:     "sequential_write",
		KeepDir:      false,
		Progress:     false,
		SeedUsed:     1,

		BlockProfile: whitespacePath,
		MutexProfile: whitespacePath,
		TraceProfile: whitespacePath,
		profileHooks: profileHooks,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if runtimeSnapshots != 0 {
		t.Fatalf("runtime profile snapshots = %d, want 0", runtimeSnapshots)
	}
	if _, statErr := os.Stat(whitespacePath); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("whitespace trace/profile path was created, stat err=%v", statErr)
	}
}

func TestRenderTreeDBDiskUsageString_EmitsValueLogWithoutWAL(t *testing.T) {
	out := renderTreeDBDiskUsageString(map[string]treeDBDiskUsage{
		"treedb": {
			MainValueLog: walDiskUsage{
				TotalFiles: 1,
				TotalBytes: 2048,
				ValueBytes: 1536,
			},
		},
	})
	if !strings.Contains(out, "maindb/value_vlog:") {
		t.Fatalf("expected value_vlog line, got:\n%s", out)
	}
	if strings.Contains(out, "maindb/wal:") {
		t.Fatalf("did not expect wal line when wal usage is empty, got:\n%s", out)
	}
}

func TestComputeTreeDBDiskUsage_IncludesLeafVLog(t *testing.T) {
	dir := t.TempDir()
	mainDir := dir
	if err := os.MkdirAll(filepath.Join(mainDir, "leaf_vlog"), 0o755); err != nil {
		t.Fatalf("MkdirAll(leaf_vlog): %v", err)
	}
	if err := os.WriteFile(filepath.Join(mainDir, "leaf_vlog", "value-l255-000001.log"), bytes.Repeat([]byte("x"), 321), 0o644); err != nil {
		t.Fatalf("WriteFile(leaf_vlog): %v", err)
	}

	usage, err := computeTreeDBDiskUsage(dir)
	if err != nil {
		t.Fatalf("computeTreeDBDiskUsage: %v", err)
	}
	if usage.MainLeafLog.TotalFiles != 1 {
		t.Fatalf("MainLeafLog.TotalFiles=%d want 1", usage.MainLeafLog.TotalFiles)
	}
	if usage.MainLeafLog.TotalBytes != 321 {
		t.Fatalf("MainLeafLog.TotalBytes=%d want 321", usage.MainLeafLog.TotalBytes)
	}
}

func TestRenderTreeDBDiskUsageString_EmitsLeafLog(t *testing.T) {
	out := renderTreeDBDiskUsageString(map[string]treeDBDiskUsage{
		"treedb": {
			MainLeafLog: walDiskUsage{
				TotalFiles: 1,
				TotalBytes: 3072,
				ValueBytes: 3072,
			},
		},
	})
	if !strings.Contains(out, "maindb/leaf_vlog:") {
		t.Fatalf("expected leaf_vlog line, got:\n%s", out)
	}
}

func TestRenderTreeDBVlogRewriteString_EmitsValueLogWithoutWAL(t *testing.T) {
	out := renderTreeDBVlogRewriteString(map[string]treeDBVlogRewriteReport{
		"treedb": {
			BeforeUsage: dirDiskUsage{TotalBytes: 4096},
			AfterUsage:  dirDiskUsage{TotalBytes: 2048},
			BeforeTree: treeDBDiskUsage{
				MainValueLog: walDiskUsage{TotalBytes: 4096},
			},
			AfterTree: treeDBDiskUsage{
				MainValueLog: walDiskUsage{TotalBytes: 2048},
			},
			SegmentsBefore: 2,
			SegmentsAfter:  1,
			BytesBefore:    4096,
			BytesAfter:     2048,
			RecordsCopied:  7,
		},
	})
	if !strings.Contains(out, "maindb/value_vlog: 4 KiB -> 2 KiB") {
		t.Fatalf("expected value_vlog rewrite line, got:\n%s", out)
	}
	if strings.Contains(out, "maindb/wal:") {
		t.Fatalf("did not expect wal line when wal usage is empty, got:\n%s", out)
	}
}

func TestRenderTreeDBVlogRewriteString_EmitsLeafLog(t *testing.T) {
	out := renderTreeDBVlogRewriteString(map[string]treeDBVlogRewriteReport{
		"treedb": {
			BeforeUsage: dirDiskUsage{TotalBytes: 8192},
			AfterUsage:  dirDiskUsage{TotalBytes: 4096},
			BeforeTree: treeDBDiskUsage{
				MainLeafLog: walDiskUsage{TotalBytes: 6144},
			},
			AfterTree: treeDBDiskUsage{
				MainLeafLog: walDiskUsage{TotalBytes: 2048},
			},
			SegmentsBefore: 3,
			SegmentsAfter:  1,
			BytesBefore:    6144,
			BytesAfter:     2048,
			RecordsCopied:  5,
		},
	})
	if !strings.Contains(out, "maindb/leaf_vlog: 6 KiB -> 2 KiB") {
		t.Fatalf("expected leaf_vlog rewrite line, got:\n%s", out)
	}
}

func TestRenderTreeDBVlogRewriteString_EmitsPostVacuumBytes(t *testing.T) {
	out := renderTreeDBVlogRewriteString(map[string]treeDBVlogRewriteReport{
		"treedb": {
			BeforeUsage: dirDiskUsage{TotalBytes: 8192},
			AfterUsage:  dirDiskUsage{TotalBytes: 6144},
			AfterVacuum: dirDiskUsage{TotalBytes: 4096},
			VacuumRan:   true,
			BeforeTree: treeDBDiskUsage{
				MainIndexBytes: 4096,
			},
			AfterTree: treeDBDiskUsage{
				MainIndexBytes: 4096,
			},
			AfterVacuumTree: treeDBDiskUsage{
				MainIndexBytes: 2048,
			},
			SegmentsBefore: 2,
			SegmentsAfter:  1,
			BytesBefore:    4096,
			BytesAfter:     2048,
			RecordsCopied:  3,
		},
	})
	if !strings.Contains(out, "bytes: 8 KiB -> 6 KiB -> 4 KiB after index vacuum") {
		t.Fatalf("expected post-vacuum total bytes line, got:\n%s", out)
	}
	if !strings.Contains(out, "maindb/index.db after vacuum: 2 KiB") {
		t.Fatalf("expected post-vacuum index line, got:\n%s", out)
	}
}

func TestRenderTreeDBVlogRewriteString_OmitsPostVacuumBytesWhenDisabled(t *testing.T) {
	out := renderTreeDBVlogRewriteString(map[string]treeDBVlogRewriteReport{
		"treedb": {
			BeforeUsage: dirDiskUsage{TotalBytes: 8192},
			AfterUsage:  dirDiskUsage{TotalBytes: 6144},
			AfterVacuum: dirDiskUsage{TotalBytes: 6144},
			BeforeTree: treeDBDiskUsage{
				MainIndexBytes: 4096,
			},
			AfterTree: treeDBDiskUsage{
				MainIndexBytes: 4096,
			},
			AfterVacuumTree: treeDBDiskUsage{
				MainIndexBytes: 2048,
			},
			SegmentsBefore: 2,
			SegmentsAfter:  1,
			BytesBefore:    4096,
			BytesAfter:     2048,
			RecordsCopied:  3,
		},
	})
	if strings.Contains(out, "after index vacuum") {
		t.Fatalf("did not expect post-vacuum total bytes line, got:\n%s", out)
	}
	if strings.Contains(out, "maindb/index.db after vacuum") {
		t.Fatalf("did not expect post-vacuum index line, got:\n%s", out)
	}
}

type steadyCheckpointBatchDB struct {
	checkpointCountingDB
	commitsSinceCheckpoint int
	commitsAtCheckpoints   []int
}

func (d *steadyCheckpointBatchDB) Checkpoint() error {
	d.checkpointCalls++
	d.commitsAtCheckpoints = append(d.commitsAtCheckpoints, d.commitsSinceCheckpoint)
	d.commitsSinceCheckpoint = 0
	return nil
}

func (d *steadyCheckpointBatchDB) NewBatch() (kvstore.Batch, error) {
	return &steadyCheckpointMockBatch{db: d}, nil
}

type steadyCheckpointMockBatch struct {
	db *steadyCheckpointBatchDB
}

func (b *steadyCheckpointMockBatch) Set(_, _ []byte) error         { return nil }
func (b *steadyCheckpointMockBatch) Delete(_ []byte) error         { return nil }
func (b *steadyCheckpointMockBatch) DeleteRange(_, _ []byte) error { return nil }
func (b *steadyCheckpointMockBatch) Commit() error {
	b.db.commitsSinceCheckpoint++
	return nil
}
func (b *steadyCheckpointMockBatch) CommitSync() error {
	b.db.commitsSinceCheckpoint++
	return nil
}
func (b *steadyCheckpointMockBatch) Close() error { return nil }

func TestBatchWriteSteadyPreSettlesPriorUncheckpointedTests(t *testing.T) {
	// Standalone batch_write_steady should perform only its own final checkpoint
	// and zero pre-settlement calls.
	standaloneDB := &steadyBackgroundSettlerDB{}
	standaloneKey := fmt.Sprintf("mock_steady_standalone_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, standaloneKey, func(_ string) (kvstore.DB, error) {
		return standaloneDB, nil
	})
	if _, err := runBenchmark(BenchConfig{
		Keys:      32,
		ValueSize: 8,
		BatchSize: 16,
		DBsArg:    standaloneKey,
		TestsArg:  "batch_write_steady",
		SeedUsed:  1,
	}); err != nil {
		t.Fatalf("standalone batch_write_steady failed: %v", err)
	}
	if standaloneDB.settleCalls != 0 || standaloneDB.checkpointCalls != 1 {
		t.Fatalf("standalone settleCalls=%d checkpointCalls=%d, want 0 and 1",
			standaloneDB.settleCalls, standaloneDB.checkpointCalls)
	}

	// Preceded by an uncheckpointed write test, batch_write_steady must pre-settle
	// the prior test's dirty writes in place via SettleBackgroundWork before
	// starting its own timed window.
	chainedDB := &steadyBackgroundSettlerDB{}
	chainedKey := fmt.Sprintf("mock_steady_chained_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, chainedKey, func(_ string) (kvstore.DB, error) {
		return chainedDB, nil
	})
	if _, err := runBenchmark(BenchConfig{
		Keys:                   32,
		ValueSize:              8,
		BatchSize:              16,
		DBsArg:                 chainedKey,
		TestsArg:               "batch_write,batch_write_steady",
		CheckpointBetweenTests: false,
		SeedUsed:               1,
	}); err != nil {
		t.Fatalf("chained batch_write,batch_write_steady failed: %v", err)
	}
	if chainedDB.settleCalls != 1 || chainedDB.checkpointCalls != 1 {
		t.Fatalf("chained settleCalls=%d checkpointCalls=%d, want 1 pre-settle and 1 steady final checkpoint",
			chainedDB.settleCalls, chainedDB.checkpointCalls)
	}
	if len(chainedDB.commitsSettled) != 1 || chainedDB.commitsSettled[0] != 2 ||
		len(chainedDB.commitsAtCheckpoints) != 1 || chainedDB.commitsAtCheckpoints[0] != 2 {
		t.Fatalf("commitsSettled=%v commitsAtCheckpoints=%v, want [2] and [2]",
			chainedDB.commitsSettled, chainedDB.commitsAtCheckpoints)
	}
}

type steadyBackgroundSettlerDB struct {
	steadyCheckpointBatchDB
	settleCalls    int
	lastTimeout    time.Duration
	commitsSettled []int
	onSettle       func() error
	closedCount    int
}

func (d *steadyBackgroundSettlerDB) Close() error {
	d.closedCount++
	return nil
}

func (d *steadyBackgroundSettlerDB) SettleBackgroundWork(timeout time.Duration) error {
	d.settleCalls++
	d.lastTimeout = timeout
	d.commitsSettled = append(d.commitsSettled, d.commitsSinceCheckpoint)
	d.commitsSinceCheckpoint = 0
	if d.onSettle != nil {
		return d.onSettle()
	}
	return nil
}

func TestPreSettleBeforeBatchWriteSteadySkipsGenericCheckpointOnlyAdapters(t *testing.T) {
	settlerDB := &steadyBackgroundSettlerDB{}
	settled, err := preSettleBeforeBatchWriteSteady(&DBInstance{Name: "SettlerMock", Wrapper: settlerDB}, 5*time.Second, &benchGuard{})
	if err != nil {
		t.Fatalf("preSettleBeforeBatchWriteSteady(settler): %v", err)
	}
	if !settled || settlerDB.settleCalls != 1 || settlerDB.checkpointCalls != 0 {
		t.Fatalf("settler outcome: settled=%t settleCalls=%d checkpointCalls=%d",
			settled, settlerDB.settleCalls, settlerDB.checkpointCalls)
	}

	// Generic Checkpoint()-only adapters (e.g. LevelDB, whose Checkpoint() closes
	// and reopens the DB) must NOT have Checkpoint() invoked during automatic
	// pre-settlement when -checkpoint-between-tests=false.
	checkpointOnlyDB := &steadyCheckpointBatchDB{}
	settled, err = preSettleBeforeBatchWriteSteady(&DBInstance{Name: "LevelDBLikeMock", Wrapper: checkpointOnlyDB}, 5*time.Second, &benchGuard{})
	if err != nil {
		t.Fatalf("preSettleBeforeBatchWriteSteady(checkpoint-only): %v", err)
	}
	if settled || checkpointOnlyDB.checkpointCalls != 0 {
		t.Fatalf("checkpoint-only outcome: settled=%t checkpointCalls=%d, want settled=false and 0 Checkpoint() calls",
			settled, checkpointOnlyDB.checkpointCalls)
	}
}

func TestBatchWriteSteadyPreSettleHonorsBenchGuardAndCleansUpOpenDBs(t *testing.T) {
	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	var dir1, dir2 string
	db1 := &steadyBackgroundSettlerDB{
		onSettle: func() error {
			// Deterministically expire MaxWall inside db1's pre-settlement without
			// relying on wall-clock sleeps.
			nowUnixNs.Add(int64(2 * time.Hour))
			return nil
		},
	}
	db2 := &steadyBackgroundSettlerDB{}
	key1 := fmt.Sprintf("mock_steady_guard1_%d", time.Now().UnixNano())
	key2 := fmt.Sprintf("mock_steady_guard2_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key1, func(dir string) (kvstore.DB, error) {
		dir1 = dir
		return db1, nil
	})
	registerTempHiddenDB(t, key2, func(dir string) (kvstore.DB, error) {
		dir2 = dir
		return db2, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:                   16,
		ValueSize:              8,
		BatchSize:              8,
		DBsArg:                 key1 + "," + key2,
		TestsArg:               "batch_write,batch_write_steady",
		CheckpointBetweenTests: false,
		KeepDir:                false,
		MaxWall:                time.Hour,
		guardNow:               fakeNow,
		SeedUsed:               1,
	})
	if err == nil || !strings.Contains(err.Error(), "max-wall exceeded") {
		t.Fatalf("expected MaxWall guard error, got %v", err)
	}
	if db1.settleCalls != 1 || db2.settleCalls != 0 {
		t.Fatalf("expected guard.Checkpoint() between DBs to stop before db2 pre-settle, got settleCalls=(%d, %d)",
			db1.settleCalls, db2.settleCalls)
	}
	if db1.closedCount != 1 || db2.closedCount != 1 {
		t.Fatalf("expected early guard abort to close both open DBs once, got closedCount=(%d, %d)",
			db1.closedCount, db2.closedCount)
	}
	for _, dir := range []string{dir1, dir2} {
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected temp dir %s removed on early abort with KeepDir=false, got statErr=%v", dir, statErr)
		}
	}
}

type steadyBoundedCheckpointDB struct {
	steadyCheckpointBatchDB
	boundedTimeouts []time.Duration
	onNewBatch      func()
	onCheckpoint    func(timeout time.Duration) error
}

func (d *steadyBoundedCheckpointDB) NewBatch() (kvstore.Batch, error) {
	if d.onNewBatch != nil {
		d.onNewBatch()
	}
	return d.steadyCheckpointBatchDB.NewBatch()
}

func (d *steadyBoundedCheckpointDB) CheckpointWithTimeout(timeout time.Duration) error {
	d.checkpointCalls++
	d.boundedTimeouts = append(d.boundedTimeouts, timeout)
	if d.onCheckpoint != nil {
		return d.onCheckpoint(timeout)
	}
	return nil
}

func TestBatchWriteSteadyFinalCheckpointBoundsTimeoutByBenchGuard(t *testing.T) {
	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	db := &steadyBoundedCheckpointDB{
		onNewBatch: func() {
			// Consume 750ms of the 1s MaxWall budget during the steady write loop
			// after newBenchGuard initializes the run deadline.
			nowUnixNs.Store(baseTime.Add(750 * time.Millisecond).UnixNano())
		},
		onCheckpoint: func(_ time.Duration) error {
			// Advance clock past MaxWall during the final timed checkpoint so the
			// post-checkpoint guard.Checkpoint() fails closed.
			nowUnixNs.Add(int64(2 * time.Second))
			return nil
		},
	}
	key := fmt.Sprintf("mock_steady_bounded_ckpt_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(_ string) (kvstore.DB, error) {
		return db, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:      16,
		ValueSize: 8,
		BatchSize: 8,
		DBsArg:    key,
		TestsArg:  "batch_write_steady",
		MaxWall:   time.Second,
		guardNow:  fakeNow,
		SeedUsed:  1,
	})
	if err == nil || !strings.Contains(err.Error(), "max-wall exceeded") {
		t.Fatalf("expected post-checkpoint MaxWall guard error, got %v", err)
	}
	if len(db.boundedTimeouts) != 1 || db.boundedTimeouts[0] != 250*time.Millisecond {
		t.Fatalf("boundedTimeouts=%v, want [250ms] remaining guard budget", db.boundedTimeouts)
	}
}

func TestPeriodicCheckpointOutsideBatchWriteHonorsBenchGuard(t *testing.T) {
	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	var sets int
	db := &steadyBoundedCheckpointDB{
		onCheckpoint: func(_ time.Duration) error {
			nowUnixNs.Add(int64(2 * time.Second))
			return nil
		},
	}
	key := fmt.Sprintf("mock_seq_periodic_guard_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(_ string) (kvstore.DB, error) {
		return &setHookBoundedCheckpointDB{
			steadyBoundedCheckpointDB: db,
			onSet: func() {
				sets++
				if sets == 4 {
					nowUnixNs.Store(baseTime.Add(800 * time.Millisecond).UnixNano())
				}
			},
		}, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:               16,
		ValueSize:          8,
		BatchSize:          8,
		CheckpointEveryOps: 4,
		DBsArg:             key,
		TestsArg:           "sequential_write",
		MaxWall:            time.Second,
		guardNow:           fakeNow,
		SeedUsed:           1,
	})
	if err == nil || !strings.Contains(err.Error(), "max-wall exceeded") {
		t.Fatalf("expected periodic checkpoint in sequential_write to honor MaxWall guard, got %v", err)
	}
	if len(db.boundedTimeouts) != 1 || db.boundedTimeouts[0] != 200*time.Millisecond {
		t.Fatalf("boundedTimeouts=%v, want [200ms] remaining guard budget", db.boundedTimeouts)
	}
}

type setHookBoundedCheckpointDB struct {
	*steadyBoundedCheckpointDB
	onSet func()
}

func (d *setHookBoundedCheckpointDB) Set(k, v []byte) error {
	if d.onSet != nil {
		d.onSet()
	}
	return d.steadyBoundedCheckpointDB.Set(k, v)
}

type mockTreeDBSharedDeadlineDB struct {
	steadyBoundedCheckpointDB
	onStats func() map[string]string
}

func (d *mockTreeDBSharedDeadlineDB) Stats() map[string]string {
	if d.onStats != nil {
		return d.onStats()
	}
	return nil
}

func TestPreSettleBeforeBatchWriteSteadyTreeDBSharesSingleDeadlineAcrossDrainsAndCheckpoint(t *testing.T) {
	var nowUnixNs atomic.Int64
	baseTime := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	phase := 0
	mockDB := &mockTreeDBSharedDeadlineDB{}
	mockDB.onStats = func() map[string]string {
		switch phase {
		case 0:
			// First drain consumes 400ms before reporting empty queue.
			phase = 1
			nowUnixNs.Add(int64(400 * time.Millisecond))
			return map[string]string{"treedb.cache.queue_len": "1"}
		case 1:
			phase = 2
			return map[string]string{"treedb.cache.queue_len": "0"}
		default:
			// Second drain stays dirty; only 250ms remain on the 1s shared budget,
			// so advancing 300ms must trigger timeout under the shared deadline.
			nowUnixNs.Add(int64(300 * time.Millisecond))
			return map[string]string{"treedb.cache.queue_len": "1"}
		}
	}
	mockDB.onCheckpoint = func(_ time.Duration) error {
		// Middle checkpoint consumes 350ms of the remaining 600ms budget.
		nowUnixNs.Add(int64(350 * time.Millisecond))
		return nil
	}

	guard := &benchGuard{nowFn: fakeNow}
	inst := &DBInstance{Name: "treedb", Wrapper: mockDB}
	_, err := preSettleBeforeBatchWriteSteady(inst, time.Second, guard)
	if err == nil || !strings.Contains(err.Error(), "checkpoint settle timeout") {
		t.Fatalf("expected shared 1s settle deadline timeout on second drain, got %v", err)
	}
	if len(mockDB.boundedTimeouts) != 1 || mockDB.boundedTimeouts[0] != 600*time.Millisecond {
		t.Fatalf("middle CheckpointWithTimeout received %v, want [600ms] remaining after 400ms first drain", mockDB.boundedTimeouts)
	}
}

type panicOnSecondCloseDB struct {
	steadyCheckpointBatchDB
	closed  bool
	closeFn func() error
}

func (d *panicOnSecondCloseDB) Close() error {
	if d.closed {
		panic("double Close on wrapper")
	}
	d.closed = true
	if d.closeFn != nil {
		return d.closeFn()
	}
	return nil
}

func TestSettleBenchInstancesTracksOwnerAcrossCloseAndReopenFailures(t *testing.T) {
	t.Run("reopen_failure_does_not_double_close_and_removes_dir", func(t *testing.T) {
		var openedDir string
		opens := 0
		firstWrapper := &panicOnSecondCloseDB{}
		reopenErr := errors.New("injected settle reopen failure")
		key := fmt.Sprintf("mock_settle_reopen_fail_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
			opens++
			if opens == 1 {
				openedDir = dir
				return firstWrapper, nil
			}
			return nil, reopenErr
		})

		_, err := runBenchmark(BenchConfig{
			Keys:              16,
			ValueSize:         8,
			BatchSize:         8,
			DBsArg:            key,
			TestsArg:          "batch_write,random_read",
			SettleBeforeScans: true,
			KeepDir:           false,
			SeedUsed:          1,
		})
		if !errors.Is(err, reopenErr) {
			t.Fatalf("runBenchmark err=%v, want %v", err, reopenErr)
		}
		if _, statErr := os.Stat(openedDir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected temp dir removed after clean settle Close + reopen failure, statErr=%v", statErr)
		}
	})

	t.Run("close_failure_does_not_retry_and_retains_dir", func(t *testing.T) {
		var openedDir string
		closeCalls := 0
		closeErr := errors.New("injected settle close failure")
		wrapper := &panicOnSecondCloseDB{
			closeFn: func() error {
				closeCalls++
				return closeErr
			},
		}
		key := fmt.Sprintf("mock_settle_close_fail_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
			openedDir = dir
			return wrapper, nil
		})

		_, err := runBenchmark(BenchConfig{
			Keys:              16,
			ValueSize:         8,
			BatchSize:         8,
			DBsArg:            key,
			TestsArg:          "batch_write,random_read",
			SettleBeforeScans: true,
			KeepDir:           false,
			SeedUsed:          1,
		})
		if !errors.Is(err, closeErr) {
			t.Fatalf("runBenchmark err=%v, want %v", err, closeErr)
		}
		if closeCalls != 1 {
			t.Fatalf("closeCalls=%d, want 1", closeCalls)
		}
		t.Cleanup(func() { _ = os.RemoveAll(openedDir) })
		if _, statErr := os.Stat(openedDir); statErr != nil {
			t.Fatalf("expected temp dir retained after failed settle Close, statErr=%v", statErr)
		}
	})
}

type mockPostCloseRewriteHandle struct {
	compactErr error
	closeErr   error
}

func (m *mockPostCloseRewriteHandle) CompactStorage(context.Context, treedb.CompactStorageOptions) (treedb.CompactStorageStats, error) {
	return treedb.CompactStorageStats{}, m.compactErr
}

func (m *mockPostCloseRewriteHandle) Close() error {
	return m.closeErr
}

func TestPostCloseTreeDBVlogRewriteRetainsDirAndJoinsErrorsOnCloseFailure(t *testing.T) {
	t.Run("close_error_alone_retains_dir", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		owner := &processUsageDBOwner{instance: &DBInstance{Name: "treedb", Dir: dir}}
		if err := owner.close(); err != nil {
			t.Fatal(err)
		}
		closeErr := errors.New("rewrite handle close failure")
		_, err := runPostCloseTreeDBCompactStorage(owner, func() (postCloseTreeDBRewriteHandle, error) {
			return &mockPostCloseRewriteHandle{closeErr: closeErr}, nil
		})
		if !errors.Is(err, closeErr) {
			t.Fatalf("err=%v, want %v", err, closeErr)
		}
		if cleanupErr := owner.cleanup(false); cleanupErr != nil {
			t.Fatalf("cleanupErr=%v, want nil", cleanupErr)
		}
		if _, statErr := os.Stat(dir); statErr != nil {
			t.Fatalf("expected dir retained when rewrite handle Close failed, statErr=%v", statErr)
		}
	})

	t.Run("compact_and_close_errors_both_preserved_and_dir_retained", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		owner := &processUsageDBOwner{instance: &DBInstance{Name: "treedb", Dir: dir}}
		if err := owner.close(); err != nil {
			t.Fatal(err)
		}
		compactErr := errors.New("compact storage failure")
		closeErr := errors.New("rewrite handle close failure")
		_, err := runPostCloseTreeDBCompactStorage(owner, func() (postCloseTreeDBRewriteHandle, error) {
			return &mockPostCloseRewriteHandle{compactErr: compactErr, closeErr: closeErr}, nil
		})
		if !errors.Is(err, compactErr) || !errors.Is(err, closeErr) {
			t.Fatalf("err=%v, want both %v and %v", err, compactErr, closeErr)
		}
		if cleanupErr := owner.cleanup(false); cleanupErr != nil {
			t.Fatalf("cleanupErr=%v, want nil", cleanupErr)
		}
		if _, statErr := os.Stat(dir); statErr != nil {
			t.Fatalf("expected dir retained when rewrite handle Close failed alongside CompactStorage, statErr=%v", statErr)
		}
	})

	t.Run("compact_error_with_clean_close_removes_dir", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		owner := &processUsageDBOwner{instance: &DBInstance{Name: "treedb", Dir: dir}}
		if err := owner.close(); err != nil {
			t.Fatal(err)
		}
		compactErr := errors.New("compact storage failure")
		_, err := runPostCloseTreeDBCompactStorage(owner, func() (postCloseTreeDBRewriteHandle, error) {
			return &mockPostCloseRewriteHandle{compactErr: compactErr}, nil
		})
		if !errors.Is(err, compactErr) {
			t.Fatalf("err=%v, want %v", err, compactErr)
		}
		if cleanupErr := owner.cleanup(false); cleanupErr != nil {
			t.Fatalf("cleanupErr=%v, want nil", cleanupErr)
		}
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected dir removed when rewrite handle closed cleanly, statErr=%v", statErr)
		}
	})
}

type mockBoundedCloseDB struct {
	kvstore.DB
	syncCloseCalls    int
	boundedCloseCalls int
	lastTimeout       time.Duration
	syncErr           error
	boundedErr        error
}

func (m *mockBoundedCloseDB) Name() string {
	return "mockBoundedCloseDB"
}

func (m *mockBoundedCloseDB) Close() error {
	m.syncCloseCalls++
	return m.syncErr
}

func (m *mockBoundedCloseDB) CloseWithTimeout(timeout time.Duration) error {
	m.boundedCloseCalls++
	m.lastTimeout = timeout
	return m.boundedErr
}

func TestProcessUsageDBOwnerUsesSyncCloseNormallyAndBoundedCloseForCleanup(t *testing.T) {
	t.Run("normal_close_and_reopen_use_synchronous_close", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		mock := &mockBoundedCloseDB{}
		owner := &processUsageDBOwner{instance: &DBInstance{Name: "pebble", Wrapper: mock, Dir: dir}}
		if err := owner.closeForReopen(); err != nil {
			t.Fatalf("closeForReopen: %v", err)
		}
		if mock.syncCloseCalls != 1 || mock.boundedCloseCalls != 0 {
			t.Fatalf("closeForReopen calls: sync=%d bounded=%d, want sync=1 bounded=0", mock.syncCloseCalls, mock.boundedCloseCalls)
		}
		mock2 := &mockBoundedCloseDB{}
		owner.adoptReopened(mock2)
		if err := owner.close(); err != nil {
			t.Fatalf("close: %v", err)
		}
		if mock2.syncCloseCalls != 1 || mock2.boundedCloseCalls != 0 {
			t.Fatalf("normal close calls: sync=%d bounded=%d, want sync=1 bounded=0", mock2.syncCloseCalls, mock2.boundedCloseCalls)
		}
		if err := owner.cleanup(false); err != nil {
			t.Fatalf("cleanup after normal close: %v", err)
		}
		if mock2.boundedCloseCalls != 0 {
			t.Fatalf("cleanup after completed close should not call CloseWithTimeout, got %d", mock2.boundedCloseCalls)
		}
		if _, statErr := os.Stat(dir); !errors.Is(statErr, os.ErrNotExist) {
			t.Fatalf("expected dir removed after synchronous close, statErr=%v", statErr)
		}
	})

	t.Run("failure_cleanup_uses_bounded_close_and_retains_dir_on_timeout", func(t *testing.T) {
		dir := filepath.Join(t.TempDir(), "db")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		timeoutErr := errors.New("close timed out")
		mock := &mockBoundedCloseDB{boundedErr: timeoutErr}
		owner := &processUsageDBOwner{instance: &DBInstance{Name: "pebble", Wrapper: mock, Dir: dir}}
		if err := owner.cleanup(false); !errors.Is(err, timeoutErr) {
			t.Fatalf("cleanup err=%v, want %v", err, timeoutErr)
		}
		if mock.syncCloseCalls != 0 || mock.boundedCloseCalls != 1 || mock.lastTimeout != defaultOwnerBoundedCloseTimeout {
			t.Fatalf("failure cleanup calls: sync=%d bounded=%d timeout=%s", mock.syncCloseCalls, mock.boundedCloseCalls, mock.lastTimeout)
		}
		if _, statErr := os.Stat(dir); statErr != nil {
			t.Fatalf("expected dir retained when bounded cleanup close timed out, statErr=%v", statErr)
		}
	})
}

type flushOnlyCheckpointSettlerDB struct {
	steadyBackgroundSettlerDB
	settlesOnCheckpoint bool
}

func (d *flushOnlyCheckpointSettlerDB) CheckpointSettlesBackgroundWork() bool {
	return d.settlesOnCheckpoint
}

type dictWarmupTreeDBMock struct {
	steadyCheckpointBatchDB
	dictID string
}

func (d *dictWarmupTreeDBMock) Name() string {
	return "TreeDB (vlog=dict)"
}

func (d *dictWarmupTreeDBMock) Stats() map[string]string {
	return map[string]string{
		"treedb.cache.vlog_dict.last_applied_dict_id": d.dictID,
		"treedb.cache.queue_len":                      "0",
	}
}

func TestBatchWriteSteadySettlesFlushOnlyCheckpointAndDictWarmupBeforeTimer(t *testing.T) {
	t.Run("flush_only_checkpoint_between_tests_still_settles_before_steady", func(t *testing.T) {
		db := &flushOnlyCheckpointSettlerDB{settlesOnCheckpoint: false}
		key := fmt.Sprintf("mock_flush_only_ckpt_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, key, func(_ string) (kvstore.DB, error) {
			return db, nil
		})

		if _, err := runBenchmark(BenchConfig{
			Keys:                   32,
			ValueSize:              16,
			BatchSize:              8,
			CheckpointBetweenTests: true,
			DBsArg:                 key,
			TestsArg:               "batch_write,batch_write_steady",
			SeedUsed:               1,
		}); err != nil {
			t.Fatalf("runBenchmark: %v", err)
		}
		// Expect: pre-test-0 Checkpoint (0 commits), between-test flush-only Checkpoint (4 commits),
		// pre-steady SettleBackgroundWork (settleCalls==1, 0 additional commits),
		// final timed steady Checkpoint (4 commits), and post-run After Run Checkpoint (0 commits).
		if db.settleCalls != 1 {
			t.Fatalf("settleCalls=%d, want 1 when between-test checkpoint is flush-only", db.settleCalls)
		}
		if len(db.commitsAtCheckpoints) != 4 ||
			db.commitsAtCheckpoints[0] != 0 || db.commitsAtCheckpoints[1] != 4 ||
			db.commitsAtCheckpoints[2] != 4 || db.commitsAtCheckpoints[3] != 0 {
			t.Fatalf("commitsAtCheckpoints=%v, want [0 4 4 0]", db.commitsAtCheckpoints)
		}
	})

	t.Run("dict_warmup_writes_settled_before_steady_timer_even_on_first_test", func(t *testing.T) {
		db := &dictWarmupTreeDBMock{dictID: "1"}
		key := fmt.Sprintf("mock_treedb_dict_warmup_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, key, func(_ string) (kvstore.DB, error) {
			return db, nil
		})

		if _, err := runBenchmark(BenchConfig{
			Keys:                 32,
			ValueSize:            16,
			BatchSize:            8,
			BatchWriteDictWarmup: true,
			DBsArg:               key,
			TestsArg:             "batch_write_steady",
			SeedUsed:             1,
		}); err != nil {
			t.Fatalf("runBenchmark: %v", err)
		}
		// Warmup writes 1 batch (8 keys, since last_applied_dict_id=="1" is immediately published),
		// then in-place TreeDB pre-settlement checkpoints that 1 warmup batch before the 4 timed
		// steady batches (32 keys), followed by the final timed checkpoint (4 commits)—without any
		// redundant post-run final-stats checkpoint.
		if db.checkpointCalls != 2 || len(db.commitsAtCheckpoints) != 2 ||
			db.commitsAtCheckpoints[0] != 1 || db.commitsAtCheckpoints[1] != 4 {
			t.Fatalf("checkpointCalls=%d commitsAtCheckpoints=%v, want 2 checkpoints with [1 4] batch commits",
				db.checkpointCalls, db.commitsAtCheckpoints)
		}
	})
}

type failingCheckpointAdapter struct {
	steadyCheckpointBatchDB
	onCheckpoint func(timeout time.Duration, bounded bool) error
}

func (f *failingCheckpointAdapter) Name() string { return "TreeDB" }

func (f *failingCheckpointAdapter) Checkpoint() error {
	f.checkpointCalls++
	if f.onCheckpoint != nil {
		return f.onCheckpoint(0, false)
	}
	return nil
}

func (f *failingCheckpointAdapter) CheckpointWithTimeout(timeout time.Duration) error {
	f.checkpointCalls++
	if f.onCheckpoint != nil {
		return f.onCheckpoint(timeout, true)
	}
	return nil
}

func TestRunDBCheckpointWithGuardPreservesJoinedErrorsAndHonorsRSSOnlyGuard(t *testing.T) {
	t.Run("joins_checkpoint_and_guard_deadline_errors", func(t *testing.T) {
		base := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
		now := base
		guard := newBenchGuard(BenchConfig{
			MaxWall:  50 * time.Millisecond,
			guardNow: func() time.Time { return now },
		})
		sentinelErr := errors.New("injected checkpoint failure")
		cp := &failingCheckpointAdapter{
			onCheckpoint: func(_ time.Duration, _ bool) error {
				now = base.Add(100 * time.Millisecond)
				return sentinelErr
			},
		}

		err := runDBCheckpointWithGuard(cp, guard)
		if !errors.Is(err, sentinelErr) || err == nil || !strings.Contains(err.Error(), "max-wall exceeded") {
			t.Fatalf("runDBCheckpointWithGuard err=%v, want both %v and max-wall exceeded", err, sentinelErr)
		}

		now = base
		guard2 := newBenchGuard(BenchConfig{
			MaxWall:  50 * time.Millisecond,
			guardNow: func() time.Time { return now },
		})
		cp2 := &failingCheckpointAdapter{
			onCheckpoint: func(_ time.Duration, _ bool) error {
				now = base.Add(100 * time.Millisecond)
				return sentinelErr
			},
		}
		_, settleErr := preSettleBeforeBatchWriteSteady(&DBInstance{Name: "treedb", Wrapper: cp2}, time.Second, guard2)
		if !errors.Is(settleErr, sentinelErr) || settleErr == nil || !strings.Contains(settleErr.Error(), "max-wall exceeded") {
			t.Fatalf("preSettleBeforeBatchWriteSteady err=%v, want both %v and max-wall exceeded", settleErr, sentinelErr)
		}
	})

	t.Run("honors_rss_only_guard_pre_and_post_checkpoint", func(t *testing.T) {
		var rssBytes uint64 = 32 * 1024 * 1024
		guard := newBenchGuard(BenchConfig{MaxRSSMB: 64})
		guard.rssFn = func() (uint64, bool, error) {
			return rssBytes, true, nil
		}
		cp := &failingCheckpointAdapter{
			onCheckpoint: func(_ time.Duration, bounded bool) error {
				if bounded {
					t.Fatalf("RSS-only guard without wall deadline should call synchronous Checkpoint(), got bounded")
				}
				// Cross the 64 MiB RSS cap during the checkpoint.
				rssBytes = 96 * 1024 * 1024
				return nil
			},
		}
		err := runDBCheckpointWithGuard(cp, guard)
		if err == nil || !strings.Contains(err.Error(), "max-rss-mb exceeded") {
			t.Fatalf("post-checkpoint RSS-only guard err=%v, want max-rss-mb exceeded", err)
		}
		if cp.checkpointCalls != 1 {
			t.Fatalf("checkpointCalls=%d, want 1", cp.checkpointCalls)
		}

		// Subsequent checkpoint when already over RSS cap must fail pre-checkpoint without invoking cp.Checkpoint().
		err = runDBCheckpointWithGuard(cp, guard)
		if err == nil || !strings.Contains(err.Error(), "max-rss-mb exceeded") {
			t.Fatalf("pre-checkpoint RSS-only guard err=%v, want max-rss-mb exceeded", err)
		}
		if cp.checkpointCalls != 1 {
			t.Fatalf("pre-checkpoint RSS guard failed to block Checkpoint(): calls=%d, want 1", cp.checkpointCalls)
		}
	})

	t.Run("rejects_unbounded_checkpointer_when_max_wall_active", func(t *testing.T) {
		unbounded := &steadyCheckpointBatchDB{}
		guard := newBenchGuard(BenchConfig{MaxWall: 100 * time.Millisecond})
		err := runDBCheckpointWithGuard(unbounded, guard)
		if err == nil || !strings.Contains(err.Error(), "does not implement CheckpointWithTimeout") {
			t.Fatalf("runDBCheckpointWithGuard err=%v, want unbounded adapter rejection", err)
		}
		if unbounded.checkpointCalls != 0 {
			t.Fatalf("unbounded Checkpoint() ran %d times under -max-wall, want 0", unbounded.checkpointCalls)
		}
	})
}

type quicksilverBoundedTimeoutMockDB struct {
	steadyCheckpointBatchDB
	boundedTimeouts   []time.Duration
	boundedCloseCalls int
	syncCloseCalls    int
	checkpointErr     error
	boundedCloseErr   error
}

func (q *quicksilverBoundedTimeoutMockDB) CheckpointWithTimeout(timeout time.Duration) error {
	q.boundedTimeouts = append(q.boundedTimeouts, timeout)
	return q.checkpointErr
}

func (q *quicksilverBoundedTimeoutMockDB) Close() error {
	q.syncCloseCalls++
	return nil
}

func (q *quicksilverBoundedTimeoutMockDB) CloseWithTimeout(_ time.Duration) error {
	q.boundedCloseCalls++
	return q.boundedCloseErr
}

func TestQuicksilverInitialCheckpointHonorsGuardAndBoundedCleanupClose(t *testing.T) {
	ckptErr := errors.New("quicksilver checkpoint timed out")
	closeTimeoutErr := errors.New("quicksilver bounded close timed out")
	mock := &quicksilverBoundedTimeoutMockDB{
		checkpointErr:   ckptErr,
		boundedCloseErr: closeTimeoutErr,
	}
	base := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
	cfg := BenchConfig{
		MaxWall:  500 * time.Millisecond,
		guardNow: func() time.Time { return base },
	}
	qsCfg := quicksilverConfig{
		Keys:        16,
		Reads:       16,
		Updates:     4,
		Workers:     1,
		ReadBatch:   1,
		Duration:    10 * time.Millisecond,
		Case:        "random4k",
		ChurnRounds: 0,
		Seed:        1,
	}
	_, err := runQuicksilverEngine(cfg, qsCfg, "pebble", func(string) (kvstore.DB, error) {
		return mock, nil
	}, t.TempDir())
	if !errors.Is(err, ckptErr) || !errors.Is(err, closeTimeoutErr) {
		t.Fatalf("runQuicksilverEngine err=%v, want joined %v and %v", err, ckptErr, closeTimeoutErr)
	}
	if len(mock.boundedTimeouts) != 1 || mock.boundedTimeouts[0] != 500*time.Millisecond {
		t.Fatalf("boundedTimeouts=%v, want [500ms]", mock.boundedTimeouts)
	}
	if mock.boundedCloseCalls != 1 || mock.syncCloseCalls != 0 {
		t.Fatalf("quicksilver failure cleanup close calls: bounded=%d sync=%d, want 1 and 0",
			mock.boundedCloseCalls, mock.syncCloseCalls)
	}

	// Verify successful ChurnRounds==0 completion uses synchronous Close() rather than CloseWithTimeout().
	var (
		syncCloses    int
		boundedCloses int
	)
	_, okErr := runQuicksilverEngine(BenchConfig{}, qsCfg, "pebble", func(dir string) (kvstore.DB, error) {
		inner, openErr := NewPebble(dir)
		if openErr != nil {
			return nil, openErr
		}
		return &quicksilverCloseTrackingProxy{
			DB:        inner,
			onSync:    func() { syncCloses++ },
			onBounded: func() { boundedCloses++ },
		}, nil
	}, t.TempDir())
	if okErr != nil {
		t.Fatalf("successful ChurnRounds=0 runQuicksilverEngine failed: %v", okErr)
	}
	if boundedCloses != 0 || syncCloses < 3 {
		t.Fatalf("successful ChurnRounds=0 close counts: sync=%d bounded=%d, want sync>=3 bounded=0",
			syncCloses, boundedCloses)
	}
}

type quicksilverCloseTrackingProxy struct {
	kvstore.DB
	onSync    func()
	onBounded func()
}

func (p *quicksilverCloseTrackingProxy) Checkpoint() error {
	return p.DB.(checkpointer).Checkpoint()
}

func (p *quicksilverCloseTrackingProxy) CheckpointWithTimeout(timeout time.Duration) error {
	return p.DB.(boundedCheckpointer).CheckpointWithTimeout(timeout)
}

func (p *quicksilverCloseTrackingProxy) NewBatch() (kvstore.Batch, error) {
	return p.DB.(kvstore.Batcher).NewBatch()
}

func (p *quicksilverCloseTrackingProxy) Close() error {
	p.onSync()
	return p.DB.Close()
}

func (p *quicksilverCloseTrackingProxy) CloseWithTimeout(timeout time.Duration) error {
	p.onBounded()
	return p.DB.(boundedCloser).CloseWithTimeout(timeout)
}

type blockingTreeDBStatsMock struct {
	steadyCheckpointBatchDB
	onStats func() map[string]string
}

func (b *blockingTreeDBStatsMock) Name() string { return "TreeDB" }

func (b *blockingTreeDBStatsMock) Stats() map[string]string {
	if b.onStats != nil {
		return b.onStats()
	}
	return nil
}

func TestWaitForTreeDBQueueDrainBoundsBlockedSampleRejectsExpiredIdleAndCapsSleep(t *testing.T) {
	t.Run("bounds_blocked_stats_call", func(t *testing.T) {
		releaseStats := make(chan struct{})
		defer close(releaseStats)

		mock := &blockingTreeDBStatsMock{
			onStats: func() map[string]string {
				<-releaseStats
				return map[string]string{"treedb.cache.queue_len": "0"}
			},
		}
		inst := &DBInstance{Name: "treedb", Wrapper: mock}
		start := time.Now()
		_, settled, err := waitForTreeDBQueueDrainInstance(inst, 20*time.Millisecond)
		if !settled {
			t.Fatalf("settled=false, want true")
		}
		if err == nil || !strings.Contains(err.Error(), "checkpoint settle timeout") {
			t.Fatalf("expected timeout error on blocked Stats(), got %v", err)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Fatalf("blocked Stats() exceeded bounded deadline: elapsed=%s", elapsed)
		}
	})

	t.Run("rejects_idle_sample_finishing_at_or_after_deadline_and_caps_sleep", func(t *testing.T) {
		base := time.Date(2026, 12, 29, 0, 0, 0, 0, time.UTC)
		now := base
		var sleeps []time.Duration
		calls := 0
		mock := &blockingTreeDBStatsMock{
			onStats: func() map[string]string {
				calls++
				if calls == 1 {
					// 7 ms elapsed -> 3 ms remaining (< 10 ms default poll).
					now = base.Add(7 * time.Millisecond)
					return map[string]string{"treedb.cache.queue_len": "1"}
				}
				// Second sample returns idle right AT the 10 ms deadline -> must be rejected.
				now = base.Add(10 * time.Millisecond)
				return map[string]string{"treedb.cache.queue_len": "0"}
			},
		}
		inst := &DBInstance{Name: "treedb", Wrapper: mock}
		_, settled, err := waitForTreeDBQueueDrainInstanceWithHooks(
			inst,
			10*time.Millisecond,
			func() time.Time { return now },
			func(d time.Duration) {
				sleeps = append(sleeps, d)
				now = now.Add(2 * time.Millisecond) // 9 ms (< 10 ms deadline) before sample #2
			},
		)
		if !settled {
			t.Fatalf("settled=false, want true")
		}
		if err == nil || !strings.Contains(err.Error(), "checkpoint settle timeout") {
			t.Fatalf("expected idle sample finishing at deadline to fail closed, got %v", err)
		}
		if len(sleeps) != 1 || sleeps[0] != 3*time.Millisecond {
			t.Fatalf("polling sleeps=%v, want single capped [3ms] sleep", sleeps)
		}
	})
}

type blockingFallbackStatsCloseMock struct {
	steadyCheckpointBatchDB
	onStats func() map[string]string
	closed  atomic.Bool
}

func (b *blockingFallbackStatsCloseMock) Name() string { return "TreeDB" }

func (b *blockingFallbackStatsCloseMock) Stats() map[string]string {
	if b.onStats != nil {
		return b.onStats()
	}
	return nil
}

func (b *blockingFallbackStatsCloseMock) Close() error {
	b.closed.Store(true)
	return nil
}

func TestFallbackStatsWorkerTimeoutBlocksEarlyOwnerCleanupAndRetainsDir(t *testing.T) {
	dir, err := os.MkdirTemp("", "treedb-fallback-stats-cleanup-*")
	if err != nil {
		t.Fatalf("MkdirTemp: %v", err)
	}
	statsEntered := make(chan struct{})
	releaseStats := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseStats) })
		_ = os.RemoveAll(dir)
	})

	mock := &blockingFallbackStatsCloseMock{
		onStats: func() map[string]string {
			close(statsEntered)
			<-releaseStats
			return map[string]string{"treedb.cache.queue_len": "0"}
		},
	}
	inst := &DBInstance{
		Name:                    "treedb",
		Wrapper:                 mock,
		Dir:                     dir,
		fallbackCloseWaitBudget: 25 * time.Millisecond,
	}

	drainDone := make(chan error, 1)
	go func() {
		_, _, drainErr := waitForTreeDBQueueDrainInstance(inst, 20*time.Millisecond)
		drainDone <- drainErr
	}()
	select {
	case <-statsEntered:
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for fallback Stats() worker to start")
	}
	select {
	case drainErr := <-drainDone:
		if drainErr == nil || !strings.Contains(drainErr.Error(), "checkpoint settle timeout") {
			t.Fatalf("expected checkpoint settle timeout, got %v", drainErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("waitForTreeDBQueueDrainInstance hung on blocked Stats()")
	}

	// Owner cleanup while fallback Stats() is still running must time out without
	// calling mock.Close() or removing dir.
	owner := &processUsageDBOwner{instance: inst}
	cleanupErr := owner.cleanup(false)
	if cleanupErr == nil || !strings.Contains(cleanupErr.Error(), "fallback stats worker") {
		t.Fatalf("cleanup while fallback Stats() active: got %v, want fallback stats worker timeout", cleanupErr)
	}
	if mock.closed.Load() {
		t.Fatalf("mock.Close() ran while fallback Stats() worker was still in flight")
	}
	if _, statErr := os.Stat(dir); statErr != nil {
		t.Fatalf("expected directory retained while fallback Stats() remained active, statErr=%v", statErr)
	}

	// Once fallback Stats() returns, the deferred background closer must close mock.
	releaseOnce.Do(func() { close(releaseStats) })
	deadline := time.Now().Add(2 * time.Second)
	for !mock.closed.Load() {
		if !time.Now().Before(deadline) {
			t.Fatalf("deferred Close() did not run after fallback Stats() worker exited")
		}
		time.Sleep(time.Millisecond)
	}
}

type dictWarmupStallingStatsMock struct {
	steadyCheckpointBatchDB
	warmupCheckpointDone atomic.Bool
	onSettle             func() map[string]string
	closed               atomic.Bool
}

func (d *dictWarmupStallingStatsMock) Name() string {
	return "TreeDB (vlog=dict)"
}

func (d *dictWarmupStallingStatsMock) Checkpoint() error {
	err := d.steadyCheckpointBatchDB.Checkpoint()
	d.warmupCheckpointDone.Store(true)
	return err
}

func (d *dictWarmupStallingStatsMock) CheckpointWithTimeout(_ time.Duration) error {
	return d.Checkpoint()
}

func (d *dictWarmupStallingStatsMock) Stats() map[string]string {
	if !d.warmupCheckpointDone.Load() {
		// Pre-test snapshot and warmup treeDBDictPublished() checks run before
		// preSettleBeforeBatchWriteSteady checkpoints the warmup batch.
		return map[string]string{
			"treedb.cache.vlog_dict.last_applied_dict_id": "1",
			"treedb.cache.queue_len":                      "0",
		}
	}
	if d.onSettle != nil {
		return d.onSettle()
	}
	return map[string]string{"treedb.cache.queue_len": "0"}
}

func (d *dictWarmupStallingStatsMock) Close() error {
	d.closed.Store(true)
	return nil
}

func TestDictWarmupFallbackStatsTimeoutTracksOnOwnerAndRetainsDir(t *testing.T) {
	origCloseTimeout := ownerBoundedCloseTimeoutNs.Swap(int64(25 * time.Millisecond))
	t.Cleanup(func() { ownerBoundedCloseTimeoutNs.Store(origCloseTimeout) })

	statsEntered := make(chan struct{})
	releaseStats := make(chan struct{})
	var enterOnce, releaseOnce sync.Once
	var openedDir string

	mock := &dictWarmupStallingStatsMock{
		onSettle: func() map[string]string {
			enterOnce.Do(func() { close(statsEntered) })
			<-releaseStats
			return map[string]string{"treedb.cache.queue_len": "0"}
		},
	}
	key := fmt.Sprintf("treedb_dict_warmup_owner_stats_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
		openedDir = dir
		return mock, nil
	})
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseStats) })
		if openedDir != "" {
			_ = os.RemoveAll(openedDir)
		}
	})

	done := make(chan error, 1)
	go func() {
		_, err := runBenchmark(BenchConfig{
			Keys:                    32,
			ValueSize:               16,
			BatchSize:               8,
			BatchWriteDictWarmup:    true,
			CheckpointSettleTimeout: 20 * time.Millisecond,
			KeepDir:                 false,
			DBsArg:                  key,
			TestsArg:                "batch_write_steady",
			SeedUsed:                1,
		})
		done <- err
	}()

	select {
	case <-statsEntered:
	case err := <-done:
		t.Fatalf("runBenchmark returned before warmup settle fallback Stats() started: %v", err)
	case <-time.After(2 * time.Second):
		t.Fatalf("timed out waiting for warmup settle fallback Stats() worker")
	}

	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "warmup settle") || !strings.Contains(err.Error(), "fallback stats worker") {
			t.Fatalf("expected warmup settle + fallback stats worker cleanup error, got %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("runBenchmark hung during warmup settle fallback Stats() timeout")
	}

	if mock.closed.Load() {
		t.Fatalf("mock.Close() ran while warmup fallback Stats() worker remained in flight")
	}
	if openedDir == "" {
		t.Fatalf("expected openedDir recorded")
	}
	if _, statErr := os.Stat(openedDir); statErr != nil {
		t.Fatalf("expected warmup DB directory retained while fallback Stats() remained active, statErr=%v", statErr)
	}

	releaseOnce.Do(func() { close(releaseStats) })
	deadline := time.Now().Add(2 * time.Second)
	for !mock.closed.Load() {
		if !time.Now().Before(deadline) {
			t.Fatalf("deferred Close() did not run after warmup fallback Stats() worker exited")
		}
		time.Sleep(time.Millisecond)
	}
}

func TestMaxWallGuardedCheckpointsSupportBadgerPeriodicSteadyAndQuicksilver(t *testing.T) {
	t.Run("periodic_steady_and_quicksilver_succeed_with_max_wall", func(t *testing.T) {
		// 1. Periodic + final steady-state checkpoint on Badger under -max-wall.
		cfg := BenchConfig{
			DBsArg:             "badger",
			TestsArg:           "batch_write_steady",
			Keys:               200,
			ValueSize:          64,
			BatchSize:          50,
			CheckpointEveryOps: 100,
			MaxWall:            30 * time.Second,
			Progress:           false,
			KeepDir:            false,
			SeedUsed:           1,
		}

		run, err := runBenchmark(cfg)
		if err != nil {
			t.Fatalf("runBenchmark(badger, batch_write_steady, -max-wall): %v", err)
		}
		if _, ok := run.Results["batch_write_steady"]["Badger"]; !ok {
			t.Fatalf("missing Badger batch_write_steady result: %+v", run.Results)
		}

		// 2. Quicksilver guarded checkpoint boundary on Badger and YogaDB + full
		// guarded Quicksilver realistic run under -max-wall.
		badgerQS, err := NewBadger(t.TempDir())
		if err != nil {
			t.Fatalf("NewBadger for quicksilverCheckpoint: %v", err)
		}
		defer func() { _ = badgerQS.Close() }()
		benchCfg := BenchConfig{MaxWall: 30 * time.Second}
		qsGuard := newBenchGuard(benchCfg)
		if _, err := quicksilverCheckpoint(badgerQS, benchCfg, qsGuard, "badger", "quicksilver_initial"); err != nil {
			t.Fatalf("quicksilverCheckpoint(badger, -max-wall): %v", err)
		}
		if yogaFactory, yogaErr := GetDBFactory("yogadb"); yogaErr == nil {
			yogaQS, err := yogaFactory(t.TempDir())
			if err != nil {
				t.Fatalf("yogaFactory for quicksilverCheckpoint: %v", err)
			}
			defer func() { _ = yogaQS.Close() }()
			if _, err := quicksilverCheckpoint(yogaQS, benchCfg, qsGuard, "yogadb", "quicksilver_initial"); err != nil {
				t.Fatalf("quicksilverCheckpoint(yogadb, -max-wall): %v", err)
			}
		} else if runtime.GOOS != "windows" {
			t.Fatalf("GetDBFactory(yogadb): %v", yogaErr)
		}
		qsCfg := quicksilverRealisticSmokeConfig()
		qsCfg.Keys = 16
		qsCfg.Updates = 8
		qsCfg.ReadBatch = 1
		if _, err := runQuicksilverEngine(benchCfg, qsCfg, "pebble", NewPebble, t.TempDir()); err != nil {
			t.Fatalf("runQuicksilverEngine(pebble, -max-wall): %v", err)
		}
	})

	t.Run("stalled_badger_checkpoint_bounds_wait_and_cleanup_retains_dir", func(t *testing.T) {
		dir, err := os.MkdirTemp("", "badger-bounded-ckpt-*")
		if err != nil {
			t.Fatalf("MkdirTemp: %v", err)
		}
		rawDB, err := NewBadger(dir)
		if err != nil {
			_ = os.RemoveAll(dir)
			t.Fatalf("NewBadger: %v", err)
		}
		wrapper := rawDB.(*BadgerWrapper)
		wrapper.gate.closeWaitTimeout = 25 * time.Millisecond

		ckptEntered := make(chan struct{})
		releaseCkpt := make(chan struct{})
		var releaseOnce sync.Once
		var underlyingClosed atomic.Bool
		wrapper.onBeforeClose = func() {
			underlyingClosed.Store(true)
		}
		wrapper.checkpointHook = func() error {
			close(ckptEntered)
			<-releaseCkpt
			return nil
		}
		t.Cleanup(func() {
			releaseOnce.Do(func() { close(releaseCkpt) })
			_ = wrapper.Close()
			_ = os.RemoveAll(dir)
		})

		guard := newBenchGuard(BenchConfig{MaxWall: 30 * time.Millisecond})
		ckptDone := make(chan error, 1)
		go func() {
			ckptDone <- runDBCheckpointWithGuard(wrapper, guard)
		}()
		select {
		case <-ckptEntered:
		case ckptErr := <-ckptDone:
			t.Fatalf("runDBCheckpointWithGuard returned before checkpointHook: %v", ckptErr)
		case <-time.After(2 * time.Second):
			t.Fatalf("timed out waiting for Badger checkpointHook")
		}

		select {
		case ckptErr := <-ckptDone:
			if ckptErr == nil || !strings.Contains(ckptErr.Error(), "badger checkpoint timed out") {
				t.Fatalf("expected badger checkpoint timeout, got %v", ckptErr)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("Badger guarded checkpoint hung past MaxWall")
		}

		owner := &processUsageDBOwner{instance: &DBInstance{Name: "badger", Wrapper: wrapper, Dir: dir}}
		cleanupErr := owner.cleanup(false)
		if cleanupErr == nil || !strings.Contains(cleanupErr.Error(), "badger close timed out") {
			t.Fatalf("cleanup while Badger checkpoint still running: got %v, want badger close timed out", cleanupErr)
		}
		if underlyingClosed.Load() {
			t.Fatalf("badger.DB.Close() ran while checkpointHook was still in flight")
		}
		if _, statErr := os.Stat(dir); statErr != nil {
			t.Fatalf("expected directory retained while Badger checkpoint remained in flight, statErr=%v", statErr)
		}

		releaseOnce.Do(func() { close(releaseCkpt) })
		if closeErr := wrapper.Close(); closeErr != nil {
			t.Fatalf("synchronous Close after unblocking Badger checkpoint failed: %v", closeErr)
		}
		if !underlyingClosed.Load() {
			t.Fatalf("expected underlying Badger DB closed after checkpoint exit")
		}
	})
}

func TestAdapterCloseGateCloseSyncInlineAndRocksDBIdleWait(t *testing.T) {
	closeInline := func(g *adapterCloseGate, fn func() error) error {
		runNow, fastLocked, prevErr := g.beginCloseSyncInline()
		if !runNow {
			return prevErr
		}
		var err error
		if fn != nil {
			err = fn()
		}
		g.finishCloseSyncInline(err, fastLocked)
		return err
	}

	t.Run("uncontended_closeSyncInline_runs_inline_zero_alloc_and_once", func(t *testing.T) {
		closedErr := errors.New("closed")
		gPrealloc := &adapterCloseGate{}
		calls := 0
		allocs := testing.AllocsPerRun(100, func() {
			*gPrealloc = adapterCloseGate{}
			runNow, fastLocked, prevErr := gPrealloc.beginCloseSyncInline()
			if !runNow || prevErr != nil {
				t.Fatalf("beginCloseSyncInline=(%v, %v)", runNow, prevErr)
			}
			calls++
			gPrealloc.finishCloseSyncInline(nil, fastLocked)
		})
		if allocs != 0 {
			t.Fatalf("uncontended inline close allocs=%v, want 0", allocs)
		}
		if calls != 101 {
			t.Fatalf("calls=%d, want 101", calls)
		}

		var g adapterCloseGate
		var closeCalls atomic.Int32
		wantErr := errors.New("release err")
		if err := closeInline(&g, func() error {
			closeCalls.Add(1)
			return wantErr
		}); !errors.Is(err, wantErr) {
			t.Fatalf("first closeInline err=%v, want %v", err, wantErr)
		}
		if err := closeInline(&g, func() error {
			closeCalls.Add(1)
			return nil
		}); !errors.Is(err, wantErr) {
			t.Fatalf("second closeInline err=%v, want %v", err, wantErr)
		}
		if got := closeCalls.Load(); got != 1 {
			t.Fatalf("closeUnderlying ran %d times, want 1", got)
		}
		if err := g.enter(closedErr); !errors.Is(err, closedErr) {
			t.Fatalf("enter after closeInline err=%v, want %v", err, closedErr)
		}
	})

	t.Run("contended_closeSyncInline_waits_for_active_reader_and_runs_once", func(t *testing.T) {
		closedErr := errors.New("closed")
		var g adapterCloseGate
		var closeCalls atomic.Int32
		closeFn := func() error {
			closeCalls.Add(1)
			return nil
		}
		if err := g.enter(closedErr); err != nil {
			t.Fatalf("enter: %v", err)
		}
		closeDone := make(chan error, 2)
		for i := 0; i < 2; i++ {
			go func() {
				closeDone <- closeInline(&g, closeFn)
			}()
		}
		select {
		case err := <-closeDone:
			t.Fatalf("closeInline completed while reader still held gate: %v", err)
		case <-time.After(20 * time.Millisecond):
		}
		if got := closeCalls.Load(); got != 0 {
			t.Fatalf("closeUnderlying ran %d times before reader left gate", got)
		}

		g.leave()
		for i := 0; i < 2; i++ {
			select {
			case err := <-closeDone:
				if err != nil {
					t.Fatalf("contended closeInline err=%v, want nil", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatalf("timed out waiting for contended closeInline")
			}
		}
		if got := closeCalls.Load(); got != 1 {
			t.Fatalf("closeUnderlying ran %d times, want 1", got)
		}
	})

	t.Run("enter_and_deferred_leave_zero_allocs", func(t *testing.T) {
		b := &BadgerWrapper{checkpointHook: func() error { return nil }}
		runOp := func() error {
			if _, err := b.enterOp(); err != nil {
				return err
			}
			defer b.leaveOp()
			return nil
		}
		allocs := testing.AllocsPerRun(1000, func() {
			if err := runOp(); err != nil {
				t.Fatalf("runOp: %v", err)
			}
		})
		if allocs != 0 {
			t.Fatalf("wrapper enterOp+defer leaveOp allocs=%v, want 0", allocs)
		}
	})

	t.Run("runBounded_skips_unstarted_work_and_releases_gate_slot", func(t *testing.T) {
		var g adapterCloseGate
		hookEntered := make(chan struct{})
		releaseStart := make(chan struct{})
		workerExited := make(chan struct{})
		var releaseOnce sync.Once
		defer func() { releaseOnce.Do(func() { close(releaseStart) }) }()

		var fnCalls atomic.Int32
		var underlyingCloses atomic.Int32
		g.beforeBoundedStartHook = func() {
			close(hookEntered)
			<-releaseStart
		}
		g.afterBoundedExitHook = func() {
			close(workerExited)
		}

		boundedDone := make(chan error, 1)
		go func() {
			boundedDone <- g.runBounded("test", "checkpoint", 45*time.Millisecond, errors.New("closed"), func() error {
				fnCalls.Add(1)
				return nil
			})
		}()
		select {
		case <-hookEntered:
		case err := <-boundedDone:
			t.Fatalf("runBounded returned before entering beforeBoundedStartHook: %v", err)
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for beforeBoundedStartHook entry")
		}
		select {
		case err := <-boundedDone:
			if err == nil || !strings.Contains(err.Error(), "test checkpoint timed out") {
				t.Fatalf("runBounded err=%v, want timeout", err)
			}
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for runBounded timeout")
		}

		// Even while the worker is still parked before fn(), the timer must have
		// canceled it and released its gate slot so closeSync completes promptly.
		closeDone := make(chan error, 1)
		go func() {
			closeDone <- g.closeSync(func() error {
				underlyingCloses.Add(1)
				return nil
			})
		}()
		select {
		case cErr := <-closeDone:
			if cErr != nil {
				t.Fatalf("closeSync err=%v, want nil", cErr)
			}
		case <-time.After(time.Second):
			t.Fatal("closeSync blocked waiting for unstarted expired runBounded worker")
		}

		releaseOnce.Do(func() { close(releaseStart) })
		select {
		case <-workerExited:
		case <-time.After(2 * time.Second):
			t.Fatal("timed out waiting for canceled runBounded worker to exit")
		}
		if got := fnCalls.Load(); got != 0 {
			t.Fatalf("expired runBounded worker still invoked fn %d times, want 0", got)
		}
		if got := underlyingCloses.Load(); got != 1 {
			t.Fatalf("underlyingCloses=%d, want 1", got)
		}
	})

	t.Run("waitForRocksDBIdleUntilDeadline_waits_two_idle_samples_and_times_out", func(t *testing.T) {
		var sample atomic.Int32
		start := time.Now()
		err := waitForRocksDBIdleUntilDeadline(
			start.Add(time.Second),
			time.Second,
			nil,
			func(key string) (string, bool) {
				if key == "rocksdb.num-running-compactions" && sample.Add(1) <= 2 {
					return "1", true
				}
				return "0", true
			},
			time.Now,
		)
		if err != nil {
			t.Fatalf("waitForRocksDBIdleUntilDeadline expected idle success, got %v", err)
		}
		if got := sample.Load(); got < 4 {
			t.Fatalf("compaction property sampled %d times, want >= 4 (2 busy + 2 consecutive idle)", got)
		}

		err = waitForRocksDBIdleUntilDeadline(
			time.Now().Add(20*time.Millisecond),
			20*time.Millisecond,
			nil,
			func(key string) (string, bool) {
				if key == "rocksdb.compaction-pending" {
					return "1", true
				}
				return "0", true
			},
			time.Now,
		)
		if err == nil || !strings.Contains(err.Error(), "rocksdb settle timed out") {
			t.Fatalf("expected rocksdb settle timeout when compaction stays pending, got %v", err)
		}
	})

	t.Run("sampleRocksDBPendingWork_rejects_missing_compaction_counters", func(t *testing.T) {
		missingCompactionProp := func(key string) (string, bool) {
			switch key {
			case "rocksdb.num-running-compactions", "rocksdb.compaction-pending":
				return "", false
			default:
				return "0", true
			}
		}
		if _, err := sampleRocksDBPendingWork(missingCompactionProp); err == nil ||
			!strings.Contains(err.Error(), "rocksdb.num-running-compactions") ||
			!strings.Contains(err.Error(), "rocksdb.compaction-pending") {
			t.Fatalf("sampleRocksDBPendingWork with missing compaction counters err=%v, want missing compaction properties error", err)
		}
		if err := waitForRocksDBIdleUntilDeadline(
			time.Now().Add(time.Second),
			time.Second,
			nil,
			missingCompactionProp,
			time.Now,
		); err == nil || !strings.Contains(err.Error(), "rocksdb.compaction-pending") {
			t.Fatalf("waitForRocksDBIdleUntilDeadline with missing compaction counters err=%v, want error instead of idle", err)
		}
	})
}

type stallingCloseBenchMock struct {
	steadyBackgroundSettlerDB
	blockClose   bool
	closeEntered chan struct{}
	releaseClose chan struct{}
	onClose      func()
	enterOnce    sync.Once
}

func (s *stallingCloseBenchMock) Close() error {
	if s.onClose != nil {
		s.onClose()
	}
	if s.blockClose {
		s.enterOnce.Do(func() { close(s.closeEntered) })
		<-s.releaseClose
	}
	return nil
}

func TestRound3ReviewFixesPebbleDeadlineCloseAndReadOnlyDebt(t *testing.T) {
	t.Run("pebble_checkpoint_with_timeout_honors_budgets_above_two_minutes", func(t *testing.T) {
		origWait := *pebbleCheckpointWaitCompactions
		*pebbleCheckpointWaitCompactions = true
		t.Cleanup(func() { *pebbleCheckpointWaitCompactions = origWait })

		raw, err := NewPebble(t.TempDir())
		if err != nil {
			t.Fatalf("NewPebble: %v", err)
		}
		p := raw.(*PebbleWrapper)
		defer func() { _ = p.Close() }()

		var observedBudget, observedRemaining time.Duration
		p.checkpointDeadlineHook = func(deadline time.Time, budget time.Duration) {
			observedBudget = budget
			observedRemaining = time.Until(deadline)
		}
		if err := p.CheckpointWithTimeout(5 * time.Minute); err != nil {
			t.Fatalf("CheckpointWithTimeout(5m): %v", err)
		}
		if observedBudget != 5*time.Minute || observedRemaining < 4*time.Minute {
			t.Fatalf("CheckpointWithTimeout(5m) budget=%s remaining=%s, want 5m / >4m", observedBudget, observedRemaining)
		}
		if err := p.CheckpointWithTimeout(0); err != nil {
			t.Fatalf("CheckpointWithTimeout(0): %v", err)
		}
		if observedBudget != defaultPebbleCheckpointTimeout {
			t.Fatalf("CheckpointWithTimeout(0) budget=%s, want default %s", observedBudget, defaultPebbleCheckpointTimeout)
		}
	})

	t.Run("read_only_workloads_do_not_create_fake_write_backlog_and_preserve_prior_debt", func(t *testing.T) {
		// 1. Pure read-only workload before batch_write_steady (no prior writes)
		// must not trigger a fake pre-settle even with SettleBeforeScans=true.
		var roReopened *steadyBackgroundSettlerDB
		keyRO := fmt.Sprintf("mock_ro_only_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, keyRO, func(_ string) (kvstore.DB, error) {
			db := &steadyBackgroundSettlerDB{}
			roReopened = db
			return db, nil
		})
		if _, err := runBenchmark(BenchConfig{
			Keys:              16,
			ValueSize:         16,
			BatchSize:         8,
			SettleBeforeScans: true,
			DBsArg:            keyRO,
			TestsArg:          "full_scan,batch_write_steady",
			SeedUsed:          1,
		}); err != nil {
			t.Fatalf("runBenchmark(read-only SettleBeforeScans=true): %v", err)
		}
		if roReopened == nil || roReopened.settleCalls != 0 {
			t.Fatalf("read-only SettleBeforeScans=true: reopened settleCalls=%v, want 0", roReopened)
		}

		// 2. Write -> scan (with SettleBeforeScans close/reopen, and even a
		// flush-only between-test checkpoint) -> batch_write_steady must preserve
		// background-work debt across reopen unless the adapter confirms settlement.
		var reopened *flushOnlyCheckpointSettlerDB
		keySettled := fmt.Sprintf("mock_ro_settled_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, keySettled, func(_ string) (kvstore.DB, error) {
			db := &flushOnlyCheckpointSettlerDB{settlesOnCheckpoint: false}
			reopened = db
			return db, nil
		})
		if _, err := runBenchmark(BenchConfig{
			Keys:                   16,
			ValueSize:              16,
			BatchSize:              8,
			SettleBeforeScans:      true,
			CheckpointBetweenTests: true,
			DBsArg:                 keySettled,
			TestsArg:               "sequential_write,full_scan,batch_write_steady",
			SeedUsed:               1,
		}); err != nil {
			t.Fatalf("runBenchmark(SettleBeforeScans=true): %v", err)
		}
		if reopened == nil || reopened.settleCalls != 1 {
			t.Fatalf("SettleBeforeScans=true after write: reopened settleCalls=%v, want 1", reopened)
		}

		// 3. Without SettleBeforeScans, full_scan must preserve sequential_write's
		// unsettled write debt so batch_write_steady runs pre-settlement once.
		unsettledDB := &steadyBackgroundSettlerDB{}
		keyUnsettled := fmt.Sprintf("mock_ro_unsettled_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, keyUnsettled, func(_ string) (kvstore.DB, error) {
			return unsettledDB, nil
		})
		if _, err := runBenchmark(BenchConfig{
			Keys:              16,
			ValueSize:         16,
			BatchSize:         8,
			SettleBeforeScans: false,
			DBsArg:            keyUnsettled,
			TestsArg:          "sequential_write,full_scan,batch_write_steady",
			SeedUsed:          1,
		}); err != nil {
			t.Fatalf("runBenchmark(SettleBeforeScans=false): %v", err)
		}
		if unsettledDB.settleCalls != 1 {
			t.Fatalf("SettleBeforeScans=false: settleCalls=%d, want 1 preserved across read-only full_scan", unsettledDB.settleCalls)
		}
	})

	t.Run("max_wall_bounds_pre_reopen_and_final_close_without_reopen_or_dir_delete", func(t *testing.T) {
		for _, preReopen := range []bool{true, false} {
			mode := "final_close"
			testsArg := "sequential_write"
			if preReopen {
				mode = "pre_reopen_close"
				testsArg = "sequential_write,full_scan"
			}
			t.Run(mode, func(t *testing.T) {
				closeEntered := make(chan struct{})
				releaseClose := make(chan struct{})
				var releaseOnce sync.Once
				var openCount atomic.Int32
				var openedDir string

				key := fmt.Sprintf("mock_stalled_%s_%d", mode, time.Now().UnixNano())
				registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
					openCount.Add(1)
					openedDir = dir
					return &stallingCloseBenchMock{
						blockClose:   true,
						closeEntered: closeEntered,
						releaseClose: releaseClose,
					}, nil
				})
				t.Cleanup(func() {
					releaseOnce.Do(func() { close(releaseClose) })
					if openedDir != "" {
						_ = os.RemoveAll(openedDir)
					}
				})

				done := make(chan error, 1)
				go func() {
					_, err := runBenchmark(BenchConfig{
						Keys:              16,
						ValueSize:         16,
						BatchSize:         8,
						SettleBeforeScans: preReopen,
						MaxWall:           250 * time.Millisecond,
						KeepDir:           false,
						DBsArg:            key,
						TestsArg:          testsArg,
						SeedUsed:          1,
					})
					done <- err
				}()

				select {
				case <-closeEntered:
				case err := <-done:
					t.Fatalf("runBenchmark exited before stalled Close entered: %v", err)
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for Close")
				}

				select {
				case err := <-done:
					if err == nil || (!strings.Contains(err.Error(), "close timed out") && !strings.Contains(err.Error(), "max-wall")) {
						t.Fatalf("expected close timeout / max-wall error, got %v", err)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("%s hung past MaxWall on stalled Close", mode)
				}

				if got := openCount.Load(); got != 1 {
					t.Fatalf("openCount=%d, want 1 (must not reopen after failed close)", got)
				}
				if _, statErr := os.Stat(openedDir); statErr != nil {
					t.Fatalf("expected dir retained when Close timed out, statErr=%v", statErr)
				}
				releaseOnce.Do(func() { close(releaseClose) })
			})
		}
	})

	t.Run("rss_only_guard_failure_at_close_still_initiates_bounded_shutdown", func(t *testing.T) {
		mock := &mockBoundedCloseDB{}
		rssGuard := &benchGuard{
			maxRSSBytes: 100,
			rssFn:       func() (uint64, bool, error) { return 200, true, nil },
		}
		err := runDBCloseWithGuard(mock, rssGuard)
		if err == nil || !strings.Contains(err.Error(), "max-rss-mb") {
			t.Fatalf("runDBCloseWithGuard err=%v, want max-rss-mb error", err)
		}
		if mock.boundedCloseCalls != 1 || mock.syncCloseCalls != 0 {
			t.Fatalf("runDBCloseWithGuard RSS failure calls: bounded=%d sync=%d, want bounded=1 sync=0",
				mock.boundedCloseCalls, mock.syncCloseCalls)
		}

		mockOwnerDB := &mockBoundedCloseDB{}
		owner := &processUsageDBOwner{
			instance: &DBInstance{Name: "pebble", Wrapper: mockOwnerDB, Dir: t.TempDir()},
			guard:    rssGuard,
		}
		ownerErr := owner.closeWithGuard(rssGuard)
		if ownerErr == nil || !strings.Contains(ownerErr.Error(), "max-rss-mb") {
			t.Fatalf("owner.closeWithGuard err=%v, want max-rss-mb error", ownerErr)
		}
		if mockOwnerDB.boundedCloseCalls != 1 || mockOwnerDB.syncCloseCalls != 0 {
			t.Fatalf("owner.closeWithGuard RSS failure calls: bounded=%d sync=%d, want bounded=1 sync=0",
				mockOwnerDB.boundedCloseCalls, mockOwnerDB.syncCloseCalls)
		}

		now := time.Now()
		combinedGuard := &benchGuard{
			deadline:    now.Add(10 * time.Minute),
			nowFn:       func() time.Time { return now },
			maxRSSBytes: 100,
			rssFn:       func() (uint64, bool, error) { return 200, true, nil },
		}
		mockCombined := &mockBoundedCloseDB{}
		combinedOwner := &processUsageDBOwner{
			instance: &DBInstance{Name: "pebble", Wrapper: mockCombined, Dir: t.TempDir()},
		}
		if err := combinedOwner.closeWithGuard(combinedGuard); err == nil || !strings.Contains(err.Error(), "max-rss-mb") {
			t.Fatalf("combinedOwner.closeWithGuard err=%v, want max-rss-mb error", err)
		}
		if mockCombined.boundedCloseCalls != 1 || mockCombined.lastTimeout != defaultOwnerBoundedCloseTimeout {
			t.Fatalf("combined RSS+deadline failure calls: bounded=%d timeout=%s, want 1 / %s",
				mockCombined.boundedCloseCalls, mockCombined.lastTimeout, defaultOwnerBoundedCloseTimeout)
		}
	})

	t.Run("badger_live_batch_cancels_cleanly_after_shutdown_starts", func(t *testing.T) {
		raw, err := NewBadger(t.TempDir())
		if err != nil {
			t.Fatalf("NewBadger: %v", err)
		}
		wrapper := raw.(*BadgerWrapper)
		b, err := wrapper.NewBatch()
		if err != nil {
			_ = wrapper.Close()
			t.Fatalf("NewBatch: %v", err)
		}
		if err := b.Set([]byte("bk"), []byte("bv")); err != nil {
			_ = b.Close()
			_ = wrapper.Close()
			t.Fatalf("batch Set: %v", err)
		}

		closeDone := make(chan error, 1)
		go func() {
			closeDone <- wrapper.Close()
		}()
		waitDeadline := time.Now().Add(2 * time.Second)
		for !wrapper.gate.isClosing() {
			if time.Now().After(waitDeadline) {
				_ = b.Close()
				<-closeDone
				t.Fatal("timed out waiting for BadgerWrapper.Close to seal gate")
			}
			time.Sleep(time.Millisecond)
		}

		if err := b.Commit(); !errors.Is(err, errBadgerClosed) {
			_ = b.Close()
			<-closeDone
			t.Fatalf("BadgerBatch.Commit after shutdown started: got %v, want %v", err, errBadgerClosed)
		}
		if err := b.Close(); err != nil {
			<-closeDone
			t.Fatalf("BadgerBatch.Close after shutdown started: %v", err)
		}
		if err := <-closeDone; err != nil {
			t.Fatalf("BadgerWrapper.Close after BadgerBatch.Close: %v", err)
		}
	})

	t.Run("max_wall_bounds_stalled_reopen_in_prescan_settle_and_quicksilver", func(t *testing.T) {
		t.Run("prescan_settle_reopen", func(t *testing.T) {
			reopenEntered := make(chan struct{})
			releaseReopen := make(chan struct{})
			lateCloseDone := make(chan struct{})
			var releaseOnce sync.Once
			var openCount atomic.Int32
			var openedDir string

			key := fmt.Sprintf("mock_stalled_reopen_%d", time.Now().UnixNano())
			registerTempHiddenDB(t, key, func(dir string) (kvstore.DB, error) {
				openedDir = dir
				if openCount.Add(1) == 2 {
					close(reopenEntered)
					<-releaseReopen
					return &stallingCloseBenchMock{
						onClose: func() { close(lateCloseDone) },
					}, nil
				}
				return &steadyCheckpointBatchDB{}, nil
			})
			t.Cleanup(func() {
				releaseOnce.Do(func() { close(releaseReopen) })
				if openedDir != "" {
					_ = os.RemoveAll(openedDir)
				}
			})

			done := make(chan error, 1)
			go func() {
				_, err := runBenchmark(BenchConfig{
					Keys:              16,
					ValueSize:         16,
					BatchSize:         8,
					SettleBeforeScans: true,
					MaxWall:           150 * time.Millisecond,
					KeepDir:           false,
					DBsArg:            key,
					TestsArg:          "sequential_write,full_scan",
					SeedUsed:          1,
				})
				done <- err
			}()

			select {
			case <-reopenEntered:
			case err := <-done:
				t.Fatalf("runBenchmark returned before stalled pre-scan reopen entered: %v", err)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for pre-scan reopen")
			}

			select {
			case err := <-done:
				if err == nil || (!strings.Contains(err.Error(), "max-wall") && !strings.Contains(err.Error(), "open timed out")) {
					t.Fatalf("expected max-wall / open timeout error, got %v", err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("pre-scan reopen hung past MaxWall")
			}

			if _, statErr := os.Stat(openedDir); statErr != nil {
				t.Fatalf("expected directory retained while timed-out reopen remained in flight, statErr=%v", statErr)
			}
			releaseOnce.Do(func() { close(releaseReopen) })
			select {
			case <-lateCloseDone:
			case <-time.After(2 * time.Second):
				t.Fatal("late handle returned after timed-out pre-scan reopen was not closed")
			}
		})

		t.Run("quicksilver_reopen", func(t *testing.T) {
			dir, err := os.MkdirTemp("", "qs-stalled-reopen-*")
			if err != nil {
				t.Fatalf("MkdirTemp: %v", err)
			}
			reopenEntered := make(chan struct{})
			releaseReopen := make(chan struct{})
			lateClosed := make(chan struct{})
			var releaseOnce sync.Once
			var openCount atomic.Int32
			t.Cleanup(func() {
				releaseOnce.Do(func() { close(releaseReopen) })
				_ = os.RemoveAll(dir)
			})

			openFn := func(string) (kvstore.DB, error) {
				if openCount.Add(1) == 2 {
					close(reopenEntered)
					<-releaseReopen
					return &stallingCloseBenchMock{
						onClose: func() { close(lateClosed) },
					}, nil
				}
				return &steadyBoundedCheckpointDB{}, nil
			}

			c := quicksilverSmokeConfig()
			c.ReadBatch = 1
			c.Duration = 10 * time.Millisecond
			done := make(chan error, 1)
			go func() {
				_, runErr := runQuicksilverEngine(BenchConfig{MaxWall: 250 * time.Millisecond}, c, "mock_qs_reopen", openFn, dir)
				done <- runErr
			}()

			select {
			case <-reopenEntered:
			case runErr := <-done:
				t.Fatalf("runQuicksilverEngine returned before post-load reopen entered: %v", runErr)
			case <-time.After(3 * time.Second):
				t.Fatal("timed out waiting for Quicksilver reopen")
			}

			select {
			case runErr := <-done:
				if runErr == nil || (!strings.Contains(runErr.Error(), "max-wall") && !strings.Contains(runErr.Error(), "open timed out")) {
					t.Fatalf("expected Quicksilver max-wall / open timeout error, got %v", runErr)
				}
			case <-time.After(3 * time.Second):
				t.Fatal("Quicksilver reopen hung past MaxWall")
			}

			releaseOnce.Do(func() { close(releaseReopen) })
			select {
			case <-lateClosed:
			case <-time.After(2 * time.Second):
				t.Fatal("late handle returned after timed-out Quicksilver reopen was not closed")
			}
		})

		t.Run("successful_guarded_reopen_keeps_fallback_worker_count_balanced", func(t *testing.T) {
			inst := &DBInstance{
				Name:    "pebble",
				Wrapper: &steadyCheckpointBatchDB{},
				Dir:     t.TempDir(),
			}
			guard := &benchGuard{deadline: time.Now().Add(5 * time.Second)}
			owner := &processUsageDBOwner{instance: inst, guard: guard}
			if err := owner.closeForReopenWithGuard(guard); err != nil {
				t.Fatalf("closeForReopenWithGuard: %v", err)
			}
			owner.beginSecondaryHandle()
			reopened, inFlight, err := runDBOpenWithGuard("pebble", inst.Dir, func(string) (kvstore.DB, error) {
				return &mockBoundedCloseDB{}, nil
			}, inst, guard)
			if err != nil || inFlight {
				t.Fatalf("runDBOpenWithGuard=(%v, %v), want nil/false", inFlight, err)
			}
			owner.adoptReopened(reopened)

			inst.fallbackWorkMu.Lock()
			active := inst.fallbackWorkersActive
			closing := inst.fallbackClosing
			inst.fallbackWorkMu.Unlock()
			if active != 0 || closing {
				t.Fatalf("post-reopen fallback state: active=%d closing=%v, want 0/false", active, closing)
			}

			// A subsequent fallback worker must increment active to 1 and block
			// bounded owner close until released.
			if err := inst.beginFallbackWorker(); err != nil {
				t.Fatalf("beginFallbackWorker after guarded reopen: %v", err)
			}
			inst.fallbackCloseWaitBudget = 20 * time.Millisecond
			closeErr := owner.closeBoundedForCleanup()
			if closeErr == nil || !strings.Contains(closeErr.Error(), "waiting for 1 fallback stats worker") {
				inst.endFallbackWorker()
				t.Fatalf("closeBoundedForCleanup with active post-reopen worker: got %v, want fallback worker timeout", closeErr)
			}
			inst.endFallbackWorker()
		})

		t.Run("pre_start_open_timeout_skips_factory_and_post_run_rewrite_honors_guard", func(t *testing.T) {
			// 1. Pre-start timeout in runDBOpenWithGuard must cancel before invoking factory.
			hookEntered := make(chan struct{})
			releaseHook := make(chan struct{})
			openWorkerExited := make(chan struct{})
			var releaseOnce sync.Once
			defer func() {
				testBeforeOpenStartHook.Store(nil)
				testAfterOpenWorkerExitHook.Store(nil)
				releaseOnce.Do(func() { close(releaseHook) })
			}()

			hookFn := func() {
				close(hookEntered)
				<-releaseHook
			}
			exitFn := func() {
				close(openWorkerExited)
			}
			testBeforeOpenStartHook.Store(&hookFn)
			testAfterOpenWorkerExitHook.Store(&exitFn)

			inst := &DBInstance{Name: "pebble", Dir: t.TempDir()}
			guard := &benchGuard{deadline: time.Now().Add(50 * time.Millisecond)}
			var factoryCalls atomic.Int32
			type openCallRes struct {
				inFlight bool
				err      error
			}
			openResCh := make(chan openCallRes, 1)
			go func() {
				_, inFlight, openErr := runDBOpenWithGuard("pebble", inst.Dir, func(string) (kvstore.DB, error) {
					factoryCalls.Add(1)
					return &mockBoundedCloseDB{}, nil
				}, inst, guard)
				openResCh <- openCallRes{inFlight: inFlight, err: openErr}
			}()
			select {
			case <-hookEntered:
			case oRes := <-openResCh:
				t.Fatalf("runDBOpenWithGuard returned before entering pre-start hook: %+v", oRes)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for runDBOpenWithGuard pre-start hook")
			}
			select {
			case oRes := <-openResCh:
				if oRes.err == nil || oRes.inFlight {
					t.Fatalf("pre-start expired runDBOpenWithGuard=(inFlight=%v, err=%v), want false / timeout", oRes.inFlight, oRes.err)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for runDBOpenWithGuard pre-start timeout")
			}
			releaseOnce.Do(func() { close(releaseHook) })
			select {
			case <-openWorkerExited:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for canceled runDBOpenWithGuard worker to exit")
			}
			testBeforeOpenStartHook.Store(nil)
			testAfterOpenWorkerExitHook.Store(nil)
			if got := factoryCalls.Load(); got != 0 {
				t.Fatalf("expired unstarted open still invoked factory %d times, want 0", got)
			}
			inst.fallbackWorkMu.Lock()
			active := inst.fallbackWorkersActive
			inst.fallbackWorkMu.Unlock()
			if active != 0 {
				t.Fatalf("fallbackWorkersActive=%d after pre-start cancel, want 0", active)
			}

			// 2. verifyQuicksilverRetained bounds stalled open under -max-wall.
			qsDir := t.TempDir()
			if err := os.WriteFile(filepath.Join(qsDir, "index.db"), []byte("marker"), 0o644); err != nil {
				t.Fatalf("write index.db marker: %v", err)
			}
			qsEngine := fmt.Sprintf("treedb_mock_qs_verify_%d", time.Now().UnixNano())
			qsOpenEntered := make(chan struct{})
			qsReleaseOpen := make(chan struct{})
			var qsReleaseOnce sync.Once
			defer func() { qsReleaseOnce.Do(func() { close(qsReleaseOpen) }) }()
			registerTempHiddenDB(t, qsEngine, func(string) (kvstore.DB, error) {
				close(qsOpenEntered)
				<-qsReleaseOpen
				return &mockBoundedCloseDB{}, nil
			})
			qsDone := make(chan error, 1)
			go func() {
				_, vErr := verifyQuicksilverRetained(
					BenchConfig{MaxWall: 30 * time.Millisecond, QuicksilverVerifyDir: qsDir},
					quicksilverSmokeConfig(),
					[]string{qsEngine},
					"",
				)
				qsDone <- vErr
			}()
			<-qsOpenEntered
			select {
			case vErr := <-qsDone:
				if vErr == nil || (!strings.Contains(vErr.Error(), "max-wall") && !strings.Contains(vErr.Error(), "open timed out")) {
					t.Fatalf("verifyQuicksilverRetained err=%v, want max-wall/open timeout", vErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("verifyQuicksilverRetained hung past MaxWall on stalled open")
			}
			qsReleaseOnce.Do(func() { close(qsReleaseOpen) })

			// 3. runPostCloseTreeDBCompactStorageWithGuard passes deadline ctx to CompactStorage
			// and retains dir when compaction/close exceeds -max-wall.
			rwDir := filepath.Join(t.TempDir(), "rwdb")
			if err := os.MkdirAll(rwDir, 0o755); err != nil {
				t.Fatal(err)
			}
			rwInst := &DBInstance{Name: "treedb", Dir: rwDir}
			rwGuard := &benchGuard{deadline: time.Now().Add(40 * time.Millisecond)}
			rwOwner := &processUsageDBOwner{instance: rwInst, guard: rwGuard}
			if err := rwOwner.closeWithGuard(rwGuard); err != nil {
				t.Fatalf("rwOwner.closeWithGuard: %v", err)
			}
			var sawDeadline atomic.Bool
			stalledCloseRelease := make(chan struct{})
			defer close(stalledCloseRelease)
			_, rwErr := runPostCloseTreeDBCompactStorageWithGuard(rwOwner, rwGuard, func() (postCloseTreeDBRewriteHandle, error) {
				return &ctxCheckingRewriteHandle{
					onCompact: func(ctx context.Context) error {
						_, ok := ctx.Deadline()
						sawDeadline.Store(ok)
						<-ctx.Done()
						return ctx.Err()
					},
					onClose: func() error {
						<-stalledCloseRelease
						return nil
					},
				}, nil
			})
			if rwErr == nil || !sawDeadline.Load() {
				t.Fatalf("runPostCloseTreeDBCompactStorageWithGuard err=%v sawDeadline=%v, want error & deadline=true", rwErr, sawDeadline.Load())
			}
			if err := rwOwner.cleanup(false); err != nil {
				t.Fatalf("rwOwner.cleanup: %v", err)
			}
			if _, statErr := os.Stat(rwDir); statErr != nil {
				t.Fatalf("expected rwDir retained when guarded rewrite close timed out, statErr=%v", statErr)
			}

			// 4. runPostCloseTreeDBCompactStorageWithGuard cancels unstarted CompactStorage
			// when the deadline expires before the compaction goroutine starts, closing the
			// reopened handle cleanly without invoking CompactStorage.
			preCancelInst := &DBInstance{Name: "treedb", Dir: t.TempDir()}
			preCancelGuard := &benchGuard{deadline: time.Now().Add(60 * time.Millisecond)}
			preCancelOwner := &processUsageDBOwner{instance: preCancelInst, guard: preCancelGuard}
			if err := preCancelOwner.closeWithGuard(preCancelGuard); err != nil {
				t.Fatalf("preCancelOwner.closeWithGuard: %v", err)
			}
			cmpHookEntered := make(chan struct{})
			cmpReleaseHook := make(chan struct{})
			cmpWorkerExited := make(chan struct{})
			var cmpReleaseOnce sync.Once
			defer func() {
				testBeforePostCloseCompactStartHook.Store(nil)
				testAfterPostCloseCompactWorkerExitHook.Store(nil)
				cmpReleaseOnce.Do(func() { close(cmpReleaseHook) })
			}()
			cmpHookFn := func() {
				close(cmpHookEntered)
				<-cmpReleaseHook
			}
			cmpExitFn := func() {
				close(cmpWorkerExited)
			}
			testBeforePostCloseCompactStartHook.Store(&cmpHookFn)
			testAfterPostCloseCompactWorkerExitHook.Store(&cmpExitFn)
			var preCancelCompactCalls atomic.Int32
			var preCancelCloseCalls atomic.Int32
			preCancelDone := make(chan error, 1)
			go func() {
				_, cErr := runPostCloseTreeDBCompactStorageWithGuard(preCancelOwner, preCancelGuard, func() (postCloseTreeDBRewriteHandle, error) {
					return &ctxCheckingRewriteHandle{
						onCompact: func(context.Context) error {
							preCancelCompactCalls.Add(1)
							return nil
						},
						onClose: func() error {
							preCancelCloseCalls.Add(1)
							return nil
						},
					}, nil
				})
				preCancelDone <- cErr
			}()
			select {
			case <-cmpHookEntered:
			case cErr := <-preCancelDone:
				t.Fatalf("runPostCloseTreeDBCompactStorageWithGuard returned before entering compaction pre-start hook: %v", cErr)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for compaction pre-start hook entry")
			}
			select {
			case preCancelErr := <-preCancelDone:
				if preCancelErr == nil || (!strings.Contains(preCancelErr.Error(), "compact storage timed out") && !strings.Contains(preCancelErr.Error(), "max-wall")) {
					t.Fatalf("preCancelErr=%v, want compact storage timeout / max-wall", preCancelErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for pre-start compact storage timeout")
			}
			cmpReleaseOnce.Do(func() { close(cmpReleaseHook) })
			select {
			case <-cmpWorkerExited:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for canceled compaction worker to exit")
			}
			testBeforePostCloseCompactStartHook.Store(nil)
			testAfterPostCloseCompactWorkerExitHook.Store(nil)
			if got := preCancelCompactCalls.Load(); got != 0 {
				t.Fatalf("expired unstarted CompactStorage ran %d times, want 0", got)
			}
			if got := preCancelCloseCalls.Load(); got != 1 {
				t.Fatalf("expected reopened rewrite handle closed once on pre-start cancel, got %d", got)
			}
			preCancelInst.fallbackWorkMu.Lock()
			preCancelActive := preCancelInst.fallbackWorkersActive
			preCancelInst.fallbackWorkMu.Unlock()
			if preCancelActive != 0 {
				t.Fatalf("fallbackWorkersActive=%d after pre-start compact cancel, want 0", preCancelActive)
			}

			// 5. Initial DB open in runBenchmark honors -max-wall, retains the
			// temporary directory while a timed-out factory remains in flight, and
			// removes the disposable directory once the late handle closes cleanly.
			initOpenEntered := make(chan struct{})
			initReleaseOpen := make(chan struct{})
			initLateClose := make(chan struct{})
			initWorkerExited := make(chan struct{})
			var initReleaseOnce sync.Once
			var initDir string
			initExitFn := func() {
				close(initWorkerExited)
			}
			testAfterOpenWorkerExitHook.Store(&initExitFn)
			initEngine := fmt.Sprintf("mock_init_open_timeout_%d", time.Now().UnixNano())
			registerTempHiddenDB(t, initEngine, func(dir string) (kvstore.DB, error) {
				initDir = dir
				close(initOpenEntered)
				<-initReleaseOpen
				return &stallingCloseBenchMock{
					onClose: func() { close(initLateClose) },
				}, nil
			})
			t.Cleanup(func() {
				testAfterOpenWorkerExitHook.Store(nil)
				initReleaseOnce.Do(func() { close(initReleaseOpen) })
				if initDir != "" {
					_ = os.RemoveAll(initDir)
				}
			})
			initDone := make(chan error, 1)
			go func() {
				_, bErr := runBenchmark(BenchConfig{
					Keys:      16,
					ValueSize: 16,
					BatchSize: 8,
					MaxWall:   35 * time.Millisecond,
					KeepDir:   false,
					DBsArg:    initEngine,
					TestsArg:  "sequential_write",
					SeedUsed:  1,
				})
				initDone <- bErr
			}()
			<-initOpenEntered
			select {
			case bErr := <-initDone:
				if bErr == nil || (!strings.Contains(bErr.Error(), "max-wall") && !strings.Contains(bErr.Error(), "open timed out")) {
					t.Fatalf("initial runBenchmark open err=%v, want max-wall/open timeout", bErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("runBenchmark hung past MaxWall on stalled initial open")
			}
			if _, statErr := os.Stat(initDir); statErr != nil {
				t.Fatalf("expected initial temp dir retained while timed-out open remained in flight, statErr=%v", statErr)
			}
			initReleaseOnce.Do(func() { close(initReleaseOpen) })
			select {
			case <-initLateClose:
			case <-time.After(2 * time.Second):
				t.Fatal("late handle returned by timed-out initial open was not closed")
			}
			select {
			case <-initWorkerExited:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for late initial open worker to exit")
			}
			testAfterOpenWorkerExitHook.Store(nil)
			if _, statErr := os.Stat(initDir); !errors.Is(statErr, os.ErrNotExist) {
				t.Fatalf("expected initial temp dir removed once late open handle closed cleanly, statErr=%v", statErr)
			}

			// 6. Post-checkpoint and final Stats snapshots in runBenchmark honor
			// -max-wall and retain the DB directory while a fallback Stats worker
			// remains active.
			origCloseBudget := ownerBoundedCloseTimeoutNs.Swap(int64(25 * time.Millisecond))
			defer ownerBoundedCloseTimeoutNs.Store(origCloseBudget)
			stalledStatsEntered := make(chan struct{})
			stalledStatsRelease := make(chan struct{})
			var stalledStatsEnterOnce, stalledStatsReleaseOnce sync.Once
			var stalledStatsDir string
			stalledStatsEngine := fmt.Sprintf("mock_stalled_ckpt_stats_%d", time.Now().UnixNano())
			registerTempHiddenDB(t, stalledStatsEngine, func(dir string) (kvstore.DB, error) {
				stalledStatsDir = dir
				return &stallingCheckpointStatsMock{
					onStats: func() map[string]string {
						stalledStatsEnterOnce.Do(func() { close(stalledStatsEntered) })
						<-stalledStatsRelease
						return map[string]string{"treedb.cache.queue_len": "0"}
					},
				}, nil
			})
			t.Cleanup(func() {
				stalledStatsReleaseOnce.Do(func() { close(stalledStatsRelease) })
				if stalledStatsDir != "" {
					_ = os.RemoveAll(stalledStatsDir)
				}
			})
			statsBenchDone := make(chan error, 1)
			go func() {
				_, sErr := runBenchmark(BenchConfig{
					Keys:                   16,
					ValueSize:              16,
					BatchSize:              8,
					CheckpointBetweenTests: true,
					MaxWall:                80 * time.Millisecond,
					KeepDir:                false,
					DBsArg:                 stalledStatsEngine,
					TestsArg:               "sequential_write",
					SeedUsed:               1,
				})
				statsBenchDone <- sErr
			}()
			<-stalledStatsEntered
			select {
			case sErr := <-statsBenchDone:
				if sErr == nil || (!strings.Contains(sErr.Error(), "stats timed out") && !strings.Contains(sErr.Error(), "max-wall")) {
					t.Fatalf("stalled checkpoint stats err=%v, want stats timeout / max-wall", sErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("runBenchmark hung past MaxWall on stalled post-checkpoint Stats")
			}
			if _, statErr := os.Stat(stalledStatsDir); statErr != nil {
				t.Fatalf("expected dir retained while fallback Stats worker remained active, statErr=%v", statErr)
			}
			stalledStatsReleaseOnce.Do(func() { close(stalledStatsRelease) })

			// 7. -compact-after-run enforces -max-wall even when an adapter's
			// CompactStorage blocks ignoring ctx, retaining the DB directory while
			// compaction remains active.
			stalledCompactEntered := make(chan struct{})
			stalledCompactRelease := make(chan struct{})
			var stalledCompactReleaseOnce sync.Once
			var stalledCompactDir string
			stalledCompactEngine := fmt.Sprintf("mock_stalled_compact_after_run_%d", time.Now().UnixNano())
			registerTempHiddenDB(t, stalledCompactEngine, func(dir string) (kvstore.DB, error) {
				stalledCompactDir = dir
				return &stallingCompactorMock{
					onCompact: func(context.Context) error {
						close(stalledCompactEntered)
						<-stalledCompactRelease
						return nil
					},
				}, nil
			})
			compactBenchFinished := make(chan struct{})
			t.Cleanup(func() {
				stalledCompactReleaseOnce.Do(func() { close(stalledCompactRelease) })
				select {
				case <-compactBenchFinished:
				case <-time.After(2 * time.Second):
				}
				if stalledCompactDir != "" {
					_ = os.RemoveAll(stalledCompactDir)
				}
			})
			compactBenchDone := make(chan error, 1)
			go func() {
				defer close(compactBenchFinished)
				_, cErr := runBenchmark(BenchConfig{
					Keys:            16,
					ValueSize:       16,
					BatchSize:       8,
					CompactAfterRun: true,
					MaxWall:         80 * time.Millisecond,
					KeepDir:         false,
					DBsArg:          stalledCompactEngine,
					TestsArg:        "sequential_write",
					SeedUsed:        1,
				})
				compactBenchDone <- cErr
			}()
			select {
			case <-stalledCompactEntered:
			case cErr := <-compactBenchDone:
				t.Fatalf("runBenchmark returned before entering CompactStorage: %v", cErr)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for CompactStorage entry")
			}
			select {
			case cErr := <-compactBenchDone:
				if cErr == nil || (!strings.Contains(cErr.Error(), "compact timed out") && !strings.Contains(cErr.Error(), "max-wall")) {
					t.Fatalf("stalled CompactAfterRun err=%v, want compact timeout / max-wall", cErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("runBenchmark hung past MaxWall on stalled CompactStorage")
			}
			if _, statErr := os.Stat(stalledCompactDir); statErr != nil {
				t.Fatalf("expected dir retained while in-flight CompactStorage prevented Close, statErr=%v", statErr)
			}
			stalledCompactReleaseOnce.Do(func() { close(stalledCompactRelease) })
			<-compactBenchFinished

			// 8. quicksilverReadPhaseWithInst enforces -max-wall on stalled StatsBefore
			// before launching reader/writer goroutines and tracks the fallback stats
			// worker on qsInst so owner cleanup waits rather than closing concurrently.
			qsStatsEntered := make(chan struct{})
			qsStatsRelease := make(chan struct{})
			var qsStatsReleaseOnce sync.Once
			t.Cleanup(func() {
				qsStatsReleaseOnce.Do(func() { close(qsStatsRelease) })
			})
			qsStatsClosed := make(chan struct{})
			qsPhaseCfg := quicksilverConfig{Keys: 16, Reads: 16, Updates: 4, Workers: 2, ReadBatch: 1, Duration: 50 * time.Millisecond, Case: "compress4k"}.resolved()
			qsFixture := newQuicksilverFixture(qsPhaseCfg)
			qsBaseTime := time.Unix(1_700_000_000, 0)
			var qsNowUnixNs atomic.Int64
			qsNowUnixNs.Store(qsBaseTime.UnixNano())
			qsFakeNow := func() time.Time {
				return time.Unix(0, qsNowUnixNs.Load())
			}
			qsMock := &quicksilverStalledPhaseStatsMock{
				onStats: func() map[string]string {
					qsNowUnixNs.Store(qsBaseTime.Add(50 * time.Millisecond).UnixNano())
					close(qsStatsEntered)
					<-qsStatsRelease
					return map[string]string{"phase": "stats"}
				},
				onClose: func() {
					close(qsStatsClosed)
				},
			}
			qsPhaseInst := &DBInstance{Name: "qs_stalled_stats", Wrapper: qsMock, fallbackCloseWaitBudget: 20 * time.Millisecond}
			qsPhaseGuard := &benchGuard{deadline: qsBaseTime.Add(30 * time.Millisecond), maxWall: 30 * time.Millisecond, nowFn: qsFakeNow}
			qsPhaseOwner := &processUsageDBOwner{instance: qsPhaseInst, guard: qsPhaseGuard}
			var qsWriterStarted atomic.Bool
			qsPhaseDone := make(chan error, 1)
			go func() {
				_, pErr := quicksilverReadPhaseWithInst(
					qsPhaseInst,
					qsMock,
					qsPhaseCfg,
					qsFixture,
					3,
					qsPhaseGuard,
					func(context.Context) error {
						qsWriterStarted.Store(true)
						return nil
					},
					nil,
				)
				qsPhaseDone <- pErr
			}()
			select {
			case <-qsStatsEntered:
			case pErr := <-qsPhaseDone:
				t.Fatalf("quicksilverReadPhaseWithInst returned before entering StatsBefore: %v", pErr)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for Quicksilver StatsBefore entry")
			}
			select {
			case pErr := <-qsPhaseDone:
				if pErr == nil || (!strings.Contains(pErr.Error(), "stats timed out") && !strings.Contains(pErr.Error(), "max-wall")) {
					t.Fatalf("quicksilverReadPhaseWithInst err=%v, want stats timeout / max-wall", pErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("quicksilverReadPhaseWithInst hung past MaxWall on stalled StatsBefore")
			}
			if qsWriterStarted.Load() || qsMock.getCalls.Load() != 0 {
				t.Fatalf("expected readers/writer not launched before StatsBefore completed (writerStarted=%v, getCalls=%d)", qsWriterStarted.Load(), qsMock.getCalls.Load())
			}
			if closeErr := qsPhaseOwner.closeBoundedForCleanupWithGuard(qsPhaseGuard); closeErr == nil {
				t.Fatal("expected owner close to fail while fallback Quicksilver StatsBefore worker remained active")
			}
			select {
			case <-qsStatsClosed:
				t.Fatal("underlying DB closed while fallback Quicksilver StatsBefore worker was still running")
			default:
			}
			qsStatsReleaseOnce.Do(func() { close(qsStatsRelease) })
			select {
			case <-qsStatsClosed:
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for background drain close after Quicksilver StatsBefore worker exited")
			}

			// 9. suiteTreeDBCacheStatsAndCleanup removes disposable dirs after a
			// timed-out reopen closes cleanly, while honoring keepDir=true.
			for _, keepSuiteDir := range []bool{false, true} {
				suiteDir := filepath.Join(t.TempDir(), fmt.Sprintf("suite_stats_keep_%v", keepSuiteDir))
				if err := os.MkdirAll(suiteDir, 0o755); err != nil {
					t.Fatal(err)
				}
				suiteOpenEntered := make(chan struct{})
				suiteReleaseOpen := make(chan struct{})
				suiteLateClose := make(chan struct{})
				suiteWorkerExited := make(chan struct{})
				var suiteReleaseOnce sync.Once
				suiteExitFn := func() {
					close(suiteWorkerExited)
				}
				testAfterOpenWorkerExitHook.Store(&suiteExitFn)
				suiteBaseTime := time.Unix(1_700_000_100, 0)
				var suiteNowUnixNs atomic.Int64
				suiteNowUnixNs.Store(suiteBaseTime.UnixNano())
				suiteFakeNow := func() time.Time {
					return time.Unix(0, suiteNowUnixNs.Load())
				}
				suiteEngine := fmt.Sprintf("treedb_mock_suite_stats_%v_%d", keepSuiteDir, time.Now().UnixNano())
				registerTempHiddenDB(t, suiteEngine, func(string) (kvstore.DB, error) {
					suiteNowUnixNs.Store(suiteBaseTime.Add(50 * time.Millisecond).UnixNano())
					close(suiteOpenEntered)
					<-suiteReleaseOpen
					return &stallingCloseBenchMock{
						onClose: func() { close(suiteLateClose) },
					}, nil
				})
				t.Cleanup(func() {
					testAfterOpenWorkerExitHook.Store(nil)
					suiteReleaseOnce.Do(func() { close(suiteReleaseOpen) })
				})
				suiteInst := &DBInstance{
					Name:    suiteEngine,
					Dir:     suiteDir,
					Wrapper: &treedbadapter.DB{},
				}
				suiteStatsGuard := &benchGuard{deadline: suiteBaseTime.Add(30 * time.Millisecond), maxWall: 30 * time.Millisecond, nowFn: suiteFakeNow}
				suiteDone := make(chan error, 1)
				go func() {
					_, sErr := suiteTreeDBCacheStatsAndCleanup([]*DBInstance{suiteInst}, suiteStatsGuard, keepSuiteDir)
					suiteDone <- sErr
				}()
				<-suiteOpenEntered
				select {
				case sErr := <-suiteDone:
					if sErr == nil || (!strings.Contains(sErr.Error(), "open timed out") && !strings.Contains(sErr.Error(), "max-wall")) {
						t.Fatalf("suiteTreeDBCacheStatsAndCleanup(keep=%v) err=%v, want open timeout/max-wall", keepSuiteDir, sErr)
					}
				case <-time.After(2 * time.Second):
					t.Fatalf("suiteTreeDBCacheStatsAndCleanup(keep=%v) hung past MaxWall", keepSuiteDir)
				}
				if _, statErr := os.Stat(suiteDir); statErr != nil {
					t.Fatalf("expected suiteDir retained while timed-out reopen remained in flight (keep=%v), statErr=%v", keepSuiteDir, statErr)
				}
				suiteReleaseOnce.Do(func() { close(suiteReleaseOpen) })
				select {
				case <-suiteLateClose:
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for late close in suiteTreeDBCacheStatsAndCleanup(keep=%v)", keepSuiteDir)
				}
				select {
				case <-suiteWorkerExited:
				case <-time.After(2 * time.Second):
					t.Fatalf("timed out waiting for late open worker exit in suiteTreeDBCacheStatsAndCleanup(keep=%v)", keepSuiteDir)
				}
				testAfterOpenWorkerExitHook.Store(nil)
				_, statErr := os.Stat(suiteDir)
				if keepSuiteDir {
					if statErr != nil {
						t.Fatalf("expected suiteDir retained when keepDir=true, statErr=%v", statErr)
					}
				} else if !errors.Is(statErr, os.ErrNotExist) {
					t.Fatalf("expected suiteDir removed after safe late close when keepDir=false, statErr=%v", statErr)
				}
			}

			// 10. Standalone vacuum_index test enforces -max-wall on synchronous
			// CompactIndex() and retains the DB directory while compaction remains active.
			stalledVacEntered := make(chan struct{})
			stalledVacRelease := make(chan struct{})
			var stalledVacReleaseOnce sync.Once
			var stalledVacDir string
			stalledVacBase := time.Unix(1_700_000_200, 0)
			var stalledVacNowNs atomic.Int64
			stalledVacNowNs.Store(stalledVacBase.UnixNano())
			stalledVacFakeNow := func() time.Time {
				return time.Unix(0, stalledVacNowNs.Load())
			}
			stalledVacEngine := fmt.Sprintf("mock_stalled_vacuum_index_%d", time.Now().UnixNano())
			registerTempHiddenDB(t, stalledVacEngine, func(dir string) (kvstore.DB, error) {
				stalledVacDir = dir
				return &stallingCompactIndexMock{
					onCompactIndex: func() error {
						stalledVacNowNs.Store(stalledVacBase.Add(50 * time.Millisecond).UnixNano())
						close(stalledVacEntered)
						<-stalledVacRelease
						return nil
					},
				}, nil
			})
			vacBenchFinished := make(chan struct{})
			t.Cleanup(func() {
				stalledVacReleaseOnce.Do(func() { close(stalledVacRelease) })
				select {
				case <-vacBenchFinished:
				case <-time.After(2 * time.Second):
				}
				if stalledVacDir != "" {
					_ = os.RemoveAll(stalledVacDir)
				}
			})
			vacBenchDone := make(chan error, 1)
			go func() {
				defer close(vacBenchFinished)
				_, vErr := runBenchmark(BenchConfig{
					Keys:      16,
					ValueSize: 16,
					BatchSize: 8,
					MaxWall:   30 * time.Millisecond,
					guardNow:  stalledVacFakeNow,
					KeepDir:   false,
					DBsArg:    stalledVacEngine,
					TestsArg:  "vacuum_index",
					SeedUsed:  1,
				})
				vacBenchDone <- vErr
			}()
			select {
			case <-stalledVacEntered:
			case vErr := <-vacBenchDone:
				t.Fatalf("runBenchmark returned before entering CompactIndex: %v", vErr)
			case <-time.After(2 * time.Second):
				t.Fatal("timed out waiting for CompactIndex entry")
			}
			select {
			case vErr := <-vacBenchDone:
				if vErr == nil || (!strings.Contains(vErr.Error(), "vacuum_index timed out") && !strings.Contains(vErr.Error(), "max-wall")) {
					t.Fatalf("stalled vacuum_index err=%v, want vacuum_index timeout / max-wall", vErr)
				}
			case <-time.After(2 * time.Second):
				t.Fatal("runBenchmark hung past MaxWall on stalled vacuum_index")
			}
			if _, statErr := os.Stat(stalledVacDir); statErr != nil {
				t.Fatalf("expected dir retained while in-flight CompactIndex prevented Close, statErr=%v", statErr)
			}
			stalledVacReleaseOnce.Do(func() { close(stalledVacRelease) })
			<-vacBenchFinished
		})
	})
}

func TestWaitForDictPublishTreatsDeadlineExpiryAsNormalExitAndPreservesErrors(t *testing.T) {
	// 1. A stats sample that completes after the local polling deadline must end
	// the best-effort wait cleanly (nil error) rather than failing the suite.
	baseTime := time.Unix(1_700_000_300, 0)
	var nowUnixNs atomic.Int64
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}
	lateSampleDB := &boundedStatsCallbackMock{
		onStatsWithTimeout: func(time.Duration) (map[string]string, error) {
			nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
			return map[string]string{"treedb.cache.vlog_dict.last_applied_dict_id": "0"}, nil
		},
	}
	if err := waitForDictPublishWithInstAndClock(nil, lateSampleDB, 25*time.Millisecond, fakeNow); err != nil {
		t.Fatalf("waitForDictPublish on completed sample crossing deadline returned %v, want nil", err)
	}

	// 2. Entering a poll iteration just before deadline and crossing deadline
	// before any stats sample starts (rem <= 0) must end polling cleanly (nil).
	var stepCalls atomic.Int32
	stepNow := func() time.Time {
		n := stepCalls.Add(1)
		// Call 1: deadline := nowFn().Add(timeout) -> baseTime
		// Call 2: for nowFn().Before(deadline) -> baseTime + 24ms (< deadline)
		// Call 3: guard.Checkpoint() inside sampleDBStatsWithGuard -> baseTime + 25ms (== deadline, not After)
		// Call 4: rem := deadline.Sub(nowFn()) -> baseTime + 25ms (rem == 0!)
		switch n {
		case 1:
			return baseTime
		case 2:
			return baseTime.Add(24 * time.Millisecond)
		default:
			return baseTime.Add(25 * time.Millisecond)
		}
	}
	var unstartedCalls atomic.Int32
	unstartedBoundedDB := &boundedStatsCallbackMock{
		onStatsWithTimeout: func(time.Duration) (map[string]string, error) {
			unstartedCalls.Add(1)
			return nil, nil
		},
	}
	if err := waitForDictPublishWithInstAndClock(nil, unstartedBoundedDB, 25*time.Millisecond, stepNow); err != nil {
		t.Fatalf("waitForDictPublish on rem<=0 pre-start expiry returned %v, want nil", err)
	}
	if got := unstartedCalls.Load(); got != 0 {
		t.Fatalf("expected 0 StatsWithTimeout calls on rem<=0 pre-start expiry, got %d", got)
	}

	// 3. Fallback timer canceling a stats worker before Stats() starts
	// (runState == 2) is also ordinary polling expiry (nil error, 0 Stats calls),
	// whereas mandatory benchmark callers still observe a non-nil error.
	nowUnixNs.Store(baseTime.UnixNano())
	preStartEntered := make(chan struct{})
	preStartRelease := make(chan struct{})
	preStartExited := make(chan struct{})
	var preStartReleaseOnce sync.Once
	defer func() {
		testBeforeFallbackStatsStartHook.Store(nil)
		testAfterFallbackStatsExitHook.Store(nil)
		preStartReleaseOnce.Do(func() { close(preStartRelease) })
	}()
	beforeFn := func() {
		close(preStartEntered)
		<-preStartRelease
	}
	afterFn := func() {
		close(preStartExited)
	}
	testBeforeFallbackStatsStartHook.Store(&beforeFn)
	testAfterFallbackStatsExitHook.Store(&afterFn)
	var fallbackStatsCalls atomic.Int32
	preStartInst := &DBInstance{Name: "treedb_prestart_dict_stats"}
	preStartFallbackDB := &stallingCheckpointStatsMock{
		onStats: func() map[string]string {
			fallbackStatsCalls.Add(1)
			return nil
		},
	}
	waitDone := make(chan error, 1)
	go func() {
		waitDone <- waitForDictPublishWithInstAndClock(preStartInst, preStartFallbackDB, 20*time.Millisecond, fakeNow)
	}()
	select {
	case <-preStartEntered:
	case wErr := <-waitDone:
		t.Fatalf("waitForDictPublish returned before entering fallback pre-start hook: %v", wErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for fallback stats pre-start hook")
	}
	nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
	select {
	case wErr := <-waitDone:
		if wErr != nil {
			t.Fatalf("waitForDictPublish on pre-start canceled fallback worker returned %v, want nil", wErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pre-start canceled fallback waitForDictPublish")
	}
	preStartReleaseOnce.Do(func() { close(preStartRelease) })
	select {
	case <-preStartExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for canceled fallback stats worker exit")
	}
	testBeforeFallbackStatsStartHook.Store(nil)
	testAfterFallbackStatsExitHook.Store(nil)
	if got := fallbackStatsCalls.Load(); got != 0 {
		t.Fatalf("expected 0 fallback Stats() calls after pre-start cancel, got %d", got)
	}
	if _, mandatoryErr := sampleDBStatsWithGuard(nil, unstartedBoundedDB, &benchGuard{deadline: baseTime, maxWall: 25 * time.Millisecond, nowFn: func() time.Time { return baseTime }}, false); !errors.Is(mandatoryErr, errStatsSampleNotStarted) {
		t.Fatalf("mandatory sampleDBStatsWithGuard on rem<=0 = %v, want errStatsSampleNotStarted", mandatoryErr)
	}

	// 4. An in-flight bounded stats call that itself times out must fail with
	// errStatsSampleTimedOut rather than proceeding to unbounded stats reads.
	nowUnixNs.Store(baseTime.UnixNano())
	timeoutSampleDB := &boundedStatsCallbackMock{
		onStatsWithTimeout: func(d time.Duration) (map[string]string, error) {
			nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
			return nil, fmt.Errorf("treedb stats timed out after %s", d)
		},
	}
	if err := waitForDictPublishWithInstAndClock(nil, timeoutSampleDB, 25*time.Millisecond, fakeNow); !errors.Is(err, errStatsSampleTimedOut) {
		t.Fatalf("waitForDictPublish on timed-out bounded stats = %v, want errStatsSampleTimedOut", err)
	}

	// 5. A stalled in-flight fallback Stats() worker on the timer path must also
	// preserve errStatsSampleTimedOut even when guard.Checkpoint() observes max-wall expiry.
	nowUnixNs.Store(baseTime.UnixNano())
	stalledFallbackRelease := make(chan struct{})
	defer close(stalledFallbackRelease)
	stalledFallbackInst := &DBInstance{Name: "treedb_stalled_dict_stats"}
	stalledFallbackDB := &stallingCheckpointStatsMock{
		onStats: func() map[string]string {
			nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
			<-stalledFallbackRelease
			return nil
		},
	}
	if err := waitForDictPublishWithInstAndClock(stalledFallbackInst, stalledFallbackDB, 25*time.Millisecond, fakeNow); !errors.Is(err, errStatsSampleTimedOut) {
		t.Fatalf("waitForDictPublish on stalled fallback Stats() = %v, want errStatsSampleTimedOut", err)
	}

	// 6. Completed-late results (both bounded ErrStatsCompletedAfterDeadline and
	// fallback Stats() finishing at/after the deadline with worker tracking
	// already released) end best-effort dictionary polling cleanly (nil), while
	// mandatory callers observe errStatsSampleCompletedLate (not errStatsSampleTimedOut).
	nowUnixNs.Store(baseTime.UnixNano())
	boundedCompletedLateDB := &boundedStatsCallbackMock{
		onStatsWithTimeout: func(d time.Duration) (map[string]string, error) {
			nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
			return nil, fmt.Errorf("%w: treedb stats timed out after %s", treedbadapter.ErrStatsCompletedAfterDeadline, d)
		},
	}
	if err := waitForDictPublishWithInstAndClock(nil, boundedCompletedLateDB, 25*time.Millisecond, fakeNow); err != nil {
		t.Fatalf("waitForDictPublish on bounded completed-late stats = %v, want nil", err)
	}
	nowUnixNs.Store(baseTime.UnixNano())
	if _, mandatoryErr := sampleDBStatsWithGuard(nil, boundedCompletedLateDB, &benchGuard{deadline: baseTime.Add(25 * time.Millisecond), maxWall: 25 * time.Millisecond, nowFn: fakeNow}, false); !errors.Is(mandatoryErr, errStatsSampleCompletedLate) || errors.Is(mandatoryErr, errStatsSampleTimedOut) {
		t.Fatalf("mandatory sampleDBStatsWithGuard on bounded completed-late = %v, want errStatsSampleCompletedLate without errStatsSampleTimedOut", mandatoryErr)
	}

	nowUnixNs.Store(baseTime.UnixNano())
	fallbackCompletedLateInst := &DBInstance{Name: "treedb_completed_late_fallback"}
	fallbackCompletedLateDB := &stallingCheckpointStatsMock{
		onStats: func() map[string]string {
			nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
			return map[string]string{"treedb.cache.vlog_dict.last_applied_dict_id": "0"}
		},
	}
	if err := waitForDictPublishWithInstAndClock(fallbackCompletedLateInst, fallbackCompletedLateDB, 25*time.Millisecond, fakeNow); err != nil {
		t.Fatalf("waitForDictPublish on completed-late fallback Stats() = %v, want nil", err)
	}
	nowUnixNs.Store(baseTime.UnixNano())
	if _, mandatoryErr := sampleDBStatsWithGuard(fallbackCompletedLateInst, fallbackCompletedLateDB, &benchGuard{deadline: baseTime.Add(25 * time.Millisecond), maxWall: 25 * time.Millisecond, nowFn: fakeNow}, true); !errors.Is(mandatoryErr, errStatsSampleCompletedLate) || errors.Is(mandatoryErr, errStatsSampleTimedOut) {
		t.Fatalf("mandatory sampleDBStatsWithGuard on completed-late fallback = %v, want errStatsSampleCompletedLate without errStatsSampleTimedOut", mandatoryErr)
	}

	// 7. A genuine non-timeout sampling error must still propagate even if the
	// sample completed after the local polling deadline.
	nowUnixNs.Store(baseTime.UnixNano())
	wantErr := errors.New("corrupt stats snapshot")
	errSampleDB := &boundedStatsCallbackMock{
		onStatsWithTimeout: func(time.Duration) (map[string]string, error) {
			nowUnixNs.Store(baseTime.Add(60 * time.Millisecond).UnixNano())
			return nil, wantErr
		},
	}
	if err := waitForDictPublishWithInstAndClock(nil, errSampleDB, 25*time.Millisecond, fakeNow); !errors.Is(err, wantErr) {
		t.Fatalf("waitForDictPublish on genuine error past deadline = %v, want %v", err, wantErr)
	}
}

func TestPebbleFlushOnlyCheckpointHasNoFlushDeadline(t *testing.T) {
	prevWait := *pebbleCheckpointWaitCompactions
	*pebbleCheckpointWaitCompactions = false
	t.Cleanup(func() { *pebbleCheckpointWaitCompactions = prevWait })

	rawDB, err := NewPebble(t.TempDir())
	if err != nil {
		t.Fatalf("NewPebble: %v", err)
	}
	pw, ok := rawDB.(*PebbleWrapper)
	if !ok {
		_ = rawDB.Close()
		t.Fatalf("NewPebble returned %T, want *PebbleWrapper", rawDB)
	}
	t.Cleanup(func() { _ = pw.Close() })

	var deadlineCalls atomic.Int32
	var flushCalls atomic.Int32
	pw.checkpointDeadlineHook = func(time.Time, time.Duration) {
		deadlineCalls.Add(1)
	}
	pw.asyncFlushHook = func() (<-chan struct{}, error) {
		flushCalls.Add(1)
		done := make(chan struct{})
		close(done)
		return done, nil
	}
	if err := pw.Checkpoint(); err != nil {
		t.Fatalf("flush-only Checkpoint(): %v", err)
	}
	if got := flushCalls.Load(); got != 1 {
		t.Fatalf("flushCalls=%d, want 1", got)
	}
	if got := deadlineCalls.Load(); got != 0 {
		t.Fatalf("flush-only Checkpoint() imposed %d deadlines, want 0", got)
	}
	if err := pw.CheckpointWithTimeout(50 * time.Millisecond); err != nil {
		t.Fatalf("CheckpointWithTimeout: %v", err)
	}
	if got := deadlineCalls.Load(); got != 1 {
		t.Fatalf("CheckpointWithTimeout deadlineCalls=%d, want 1", got)
	}
}

func TestTimedOutOpenSnapshotsTreeDBOptionsBeforeCallerRestoresFlags(t *testing.T) {
	origFlush := *treedbFlushThreshold
	t.Cleanup(func() { *treedbFlushThreshold = origFlush })
	const wantFlushBytes = int64(7_340_032) // 7 MiB
	*treedbFlushThreshold = wantFlushBytes

	factory, err := GetDBFactory("treedb")
	if err != nil {
		t.Fatalf("GetDBFactory(treedb): %v", err)
	}
	dir := filepath.Join(t.TempDir(), "treedb_opt_snap")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}

	baseTime := time.Unix(1_700_000_400, 0)
	var nowUnixNs atomic.Int64
	nowUnixNs.Store(baseTime.UnixNano())
	fakeNow := func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	workerExited := make(chan struct{})
	var releaseOnce sync.Once
	defer func() {
		testBeforeOpenStartHook.Store(nil)
		testAfterOpenWorkerExitHook.Store(nil)
		releaseOnce.Do(func() { close(releaseHook) })
	}()
	beforeFn := func() {
		close(hookEntered)
		<-releaseHook
	}
	afterFn := func() {
		close(workerExited)
	}
	testBeforeOpenStartHook.Store(&beforeFn)
	testAfterOpenWorkerExitHook.Store(&afterFn)

	// Verify prepareDBOpen captures *treedbFlushThreshold synchronously on the
	// caller goroutine before the timed open worker executes, so mutating
	// *treedbFlushThreshold after timeout neither races nor alters opened options.
	openFn, err := prepareDBOpen("treedb", dir, factory)
	if err != nil {
		t.Fatalf("prepareDBOpen: %v", err)
	}
	*treedbFlushThreshold = 64 * 1024 * 1024
	opened, err := openFn()
	if err != nil {
		t.Fatalf("prepared openFn: %v", err)
	}
	t.Cleanup(func() { _ = opened.Close() })
	stats := opened.(kvstore.StatsProvider).Stats()
	if got := stats["treedb.cache.flush_threshold_bytes"]; got != fmt.Sprintf("%d", wantFlushBytes) {
		t.Fatalf("flush_threshold_bytes=%q after caller mutated flag, want %d", got, wantFlushBytes)
	}
	if err := opened.Close(); err != nil {
		t.Fatalf("opened.Close: %v", err)
	}

	// Also exercise runDBOpenWithGuard under -race while mutating *treedbFlushThreshold
	// immediately after open timeout.
	dir2 := filepath.Join(t.TempDir(), "treedb_opt_race")
	if err := os.MkdirAll(dir2, 0o755); err != nil {
		t.Fatal(err)
	}
	*treedbFlushThreshold = wantFlushBytes
	inst := &DBInstance{Name: "treedb", Dir: dir2}
	owner := &processUsageDBOwner{instance: inst}
	owner.beginPendingOpen()
	guard := &benchGuard{deadline: baseTime.Add(20 * time.Millisecond), maxWall: 20 * time.Millisecond, nowFn: fakeNow}
	openErrCh := make(chan error, 1)
	go func() {
		_, inFlight, oErr := runDBOpenWithGuardAndCleanup("treedb", dir2, factory, inst, guard, owner.endSecondaryHandleClosedOK)
		if !inFlight {
			owner.endSecondaryHandleClosedOK()
		}
		openErrCh <- oErr
	}()
	select {
	case <-hookEntered:
	case oErr := <-openErrCh:
		t.Fatalf("runDBOpenWithGuardAndCleanup returned before pre-start hook: %v", oErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for pre-start hook")
	}
	select {
	case oErr := <-openErrCh:
		if oErr == nil {
			t.Fatal("expected timeout from runDBOpenWithGuardAndCleanup")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for runDBOpenWithGuardAndCleanup timeout")
	}
	// Mutate flag concurrently with worker resumption under -race.
	*treedbFlushThreshold = origFlush
	releaseOnce.Do(func() { close(releaseHook) })
	select {
	case <-workerExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for open worker exit")
	}
	testBeforeOpenStartHook.Store(nil)
	testAfterOpenWorkerExitHook.Store(nil)
	if err := owner.cleanup(false); err != nil {
		t.Fatalf("owner.cleanup: %v", err)
	}
}

func TestEventualAsyncCloseCompletesDeferredDirCleanupAcrossOpenOwnerAndRewrite(t *testing.T) {
	origBudget := ownerBoundedCloseTimeoutNs.Swap(int64(20 * time.Millisecond))
	defer ownerBoundedCloseTimeoutNs.Store(origBudget)

	// 1. Rejected open under RSS-only guard where Pebble's CloseWithTimeout times
	// out first and finishes closing asynchronously: dir stays retained while
	// closeDBHook is blocked and is removed once closeDBHook returns nil.
	rssOpenDir := filepath.Join(t.TempDir(), "rss_rejected_pebble")
	if err := os.MkdirAll(rssOpenDir, 0o755); err != nil {
		t.Fatal(err)
	}
	closeEntered := make(chan struct{})
	releaseClose := make(chan struct{})
	var releaseCloseOnce sync.Once
	defer func() { releaseCloseOnce.Do(func() { close(releaseClose) }) }()
	rssRemoved := make(chan struct{})
	rssInst := &DBInstance{Name: "pebble", Dir: rssOpenDir}
	rssOwner := &processUsageDBOwner{instance: rssInst}
	rssOwner.beginPendingOpen()
	var rssCalls atomic.Int32
	rssGuard := &benchGuard{
		maxRSSMB:    1,
		maxRSSBytes: 1024 * 1024,
		rssFn: func() (uint64, bool, error) {
			if rssCalls.Add(1) == 1 {
				return 512 * 1024, true, nil
			}
			return 8 * 1024 * 1024, true, nil
		},
	}
	_, inFlight, openErr := runDBOpenWithGuardAndCleanup("pebble", rssOpenDir, func(d string) (kvstore.DB, error) {
		raw, pErr := NewPebble(d)
		if pErr != nil {
			return nil, pErr
		}
		pw := raw.(*PebbleWrapper)
		pw.closeWaitTimeout = 15 * time.Millisecond
		pw.closeDBHook = func(inner *pebble.DB) error {
			close(closeEntered)
			<-releaseClose
			if inner != nil {
				return inner.Close()
			}
			return nil
		}
		return pw, nil
	}, rssInst, rssGuard, func() {
		rssOwner.endSecondaryHandleClosedOK()
		close(rssRemoved)
	})
	if openErr == nil || !inFlight {
		t.Fatalf("RSS-rejected open=(inFlight=%v, err=%v), want true / error", inFlight, openErr)
	}
	<-closeEntered
	if err := rssOwner.cleanup(false); err != nil {
		t.Fatalf("rssOwner.cleanup: %v", err)
	}
	if _, statErr := os.Stat(rssOpenDir); statErr != nil {
		t.Fatalf("expected rssOpenDir retained while async Pebble close blocked, statErr=%v", statErr)
	}
	releaseCloseOnce.Do(func() { close(releaseClose) })
	select {
	case <-rssRemoved:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for eventual close notification on RSS-rejected open")
	}
	if _, statErr := os.Stat(rssOpenDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected rssOpenDir removed after eventual Pebble close succeeded, statErr=%v", statErr)
	}

	// 2. Post-run rewrite close timeout notifies owner once db.Close() eventually succeeds.
	rwDir := filepath.Join(t.TempDir(), "rw_eventual_close")
	if err := os.MkdirAll(rwDir, 0o755); err != nil {
		t.Fatal(err)
	}
	rwInst := &DBInstance{Name: "treedb", Dir: rwDir}
	rwBase := time.Unix(1_700_000_500, 0)
	var rwNowNs atomic.Int64
	rwNowNs.Store(rwBase.UnixNano())
	rwGuard := &benchGuard{
		deadline: rwBase.Add(25 * time.Millisecond),
		maxWall:  25 * time.Millisecond,
		nowFn:    func() time.Time { return time.Unix(0, rwNowNs.Load()) },
	}
	rwRemoved := make(chan struct{})
	rwOwner := &processUsageDBOwner{
		instance:          rwInst,
		guard:             rwGuard,
		afterAsyncDropDir: func() { close(rwRemoved) },
	}
	if err := rwOwner.closeWithGuard(rwGuard); err != nil {
		t.Fatalf("rwOwner.closeWithGuard: %v", err)
	}
	rwCloseEntered := make(chan struct{})
	rwCloseRelease := make(chan struct{})
	var rwCloseReleaseOnce sync.Once
	defer func() { rwCloseReleaseOnce.Do(func() { close(rwCloseRelease) }) }()
	_, rwErr := runPostCloseTreeDBCompactStorageWithGuard(rwOwner, rwGuard, func() (postCloseTreeDBRewriteHandle, error) {
		return &ctxCheckingRewriteHandle{
			onCompact: func(context.Context) error {
				rwNowNs.Store(rwBase.Add(40 * time.Millisecond).UnixNano())
				return nil
			},
			onClose: func() error {
				close(rwCloseEntered)
				<-rwCloseRelease
				return nil
			},
		}, nil
	})
	if rwErr == nil {
		t.Fatal("expected error from expired post-close rewrite")
	}
	<-rwCloseEntered
	if err := rwOwner.cleanup(false); err != nil {
		t.Fatalf("rwOwner.cleanup: %v", err)
	}
	if _, statErr := os.Stat(rwDir); statErr != nil {
		t.Fatalf("expected rwDir retained while rewrite Close remained blocked, statErr=%v", statErr)
	}
	rwCloseReleaseOnce.Do(func() { close(rwCloseRelease) })
	select {
	case <-rwRemoved:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async directory removal after rewrite Close succeeded")
	}
	if _, statErr := os.Stat(rwDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected rwDir removed once rewrite Close eventually succeeded, statErr=%v", statErr)
	}

	// 3. Deferred owner close after fallback-worker wait timeout removes dir once
	// the fallback worker exits and wrapper.Close() succeeds.
	fbDir := filepath.Join(t.TempDir(), "fb_eventual_close")
	if err := os.MkdirAll(fbDir, 0o755); err != nil {
		t.Fatal(err)
	}
	fbRemoved := make(chan struct{})
	fbWrapperClosed := make(chan struct{})
	fbInst := &DBInstance{
		Name:                    "mock_fb",
		Dir:                     fbDir,
		Wrapper:                 &stallingCloseBenchMock{onClose: func() { close(fbWrapperClosed) }},
		fallbackCloseWaitBudget: 15 * time.Millisecond,
	}
	if err := fbInst.beginFallbackWorker(); err != nil {
		t.Fatalf("beginFallbackWorker: %v", err)
	}
	fbOwner := &processUsageDBOwner{
		instance:          fbInst,
		afterAsyncDropDir: func() { close(fbRemoved) },
	}
	if cErr := fbOwner.cleanup(false); cErr == nil {
		t.Fatal("expected cleanup error while fallback worker remained active")
	}
	if _, statErr := os.Stat(fbDir); statErr != nil {
		t.Fatalf("expected fbDir retained while fallback worker remained active, statErr=%v", statErr)
	}
	fbInst.endFallbackWorker()
	select {
	case <-fbWrapperClosed:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for deferred wrapper.Close after fallback worker exited")
	}
	select {
	case <-fbRemoved:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for deferred fbDir removal after wrapper.Close succeeded")
	}
	if _, statErr := os.Stat(fbDir); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected fbDir removed after deferred close succeeded, statErr=%v", statErr)
	}
}

func TestAdapterCloseGateRunBoundedRejectsPostDeadlineCompletion(t *testing.T) {
	baseTime := time.Unix(1_700_000_600, 0)
	var nowUnixNs atomic.Int64
	nowUnixNs.Store(baseTime.UnixNano())

	var gate adapterCloseGate
	gate.nowFn = func() time.Time {
		return time.Unix(0, nowUnixNs.Load())
	}

	// Simulate an operation that starts before deadline and completes at/after
	// the operation deadline before the real wall-clock timer channel fires.
	err := gate.runBounded("mock", "checkpoint", 500*time.Millisecond, errors.New("closed"), func() error {
		nowUnixNs.Store(baseTime.Add(500 * time.Millisecond).UnixNano())
		return nil
	})
	if err == nil || !strings.Contains(err.Error(), "mock checkpoint timed out") {
		t.Fatalf("runBounded at deadline returned %v, want timeout error", err)
	}
}

func TestTreeDBBackendAdapterStatsWithTimeoutWhileCloseBlockedInFinalStats(t *testing.T) {
	rawDB, err := NewTreeDBBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewTreeDBBackend: %v", err)
	}
	adapter, ok := rawDB.(*treeDBBackendAdapter)
	if !ok {
		_ = rawDB.Close()
		t.Fatalf("NewTreeDBBackend returned %T, want *treeDBBackendAdapter", rawDB)
	}
	enteredFinalStats := make(chan struct{})
	releaseFinalStats := make(chan struct{})
	var releaseOnce sync.Once
	closeDone := make(chan error, 1)
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseFinalStats) })
		select {
		case <-closeDone:
		case <-time.After(2 * time.Second):
		}
	})
	adapter.finalStatsHook = func(db *treedbdb.DB) map[string]string {
		close(enteredFinalStats)
		<-releaseFinalStats
		st := db.Stats()
		if st == nil {
			st = map[string]string{}
		}
		st["final_marker"] = "1"
		return st
	}
	go func() {
		closeDone <- adapter.Close()
	}()
	select {
	case <-enteredFinalStats:
	case cErr := <-closeDone:
		t.Fatalf("Close returned before entering finalStatsHook: %v", cErr)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for finalStatsHook entry")
	}

	// While Close is blocked collecting final stats, StatsWithTimeout must not
	// block on d.mu past its timeout budget.
	type sampleRes struct {
		stats map[string]string
		err   error
	}
	sampleCh := make(chan sampleRes, 1)
	go func() {
		st, sErr := adapter.StatsWithTimeout(30 * time.Millisecond)
		sampleCh <- sampleRes{stats: st, err: sErr}
	}()
	select {
	case res := <-sampleCh:
		if res.err != nil {
			t.Fatalf("StatsWithTimeout while Close blocked in finalStatsHook returned err=%v, want nil", res.err)
		}
	case <-time.After(300 * time.Millisecond):
		t.Fatal("StatsWithTimeout blocked past timeout while Close was collecting final stats")
	}
	if _, zeroErr := adapter.StatsWithTimeout(0); zeroErr == nil {
		t.Fatal("StatsWithTimeout(0) on closing adapter returned nil, want timeout error")
	}

	releaseOnce.Do(func() { close(releaseFinalStats) })
	select {
	case cErr := <-closeDone:
		if cErr != nil {
			t.Fatalf("adapter.Close: %v", cErr)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for adapter.Close completion")
	}
	cached, err := adapter.StatsWithTimeout(50 * time.Millisecond)
	if err != nil || cached["final_marker"] != "1" {
		t.Fatalf("post-close StatsWithTimeout=(%v, %v), want final_marker=1", cached, err)
	}
}

func TestTreeDBBackendAdapterStatsWithTimeoutDelayedCompletionNoRace(t *testing.T) {
	rawDB, err := NewTreeDBBackend(t.TempDir())
	if err != nil {
		t.Fatalf("NewTreeDBBackend: %v", err)
	}
	adapter, ok := rawDB.(*treeDBBackendAdapter)
	if !ok {
		_ = rawDB.Close()
		t.Fatalf("NewTreeDBBackend returned %T, want *treeDBBackendAdapter", rawDB)
	}
	hookEntered := make(chan struct{})
	releaseHook := make(chan struct{})
	workerExited := make(chan struct{})
	var releaseOnce sync.Once
	t.Cleanup(func() {
		releaseOnce.Do(func() { close(releaseHook) })
		_ = adapter.Close()
	})
	adapter.statsHook = func(db *treedbdb.DB) map[string]string {
		close(hookEntered)
		<-releaseHook
		return db.Stats()
	}
	adapter.gate.afterBoundedExitHook = func() {
		close(workerExited)
	}
	type statsRes struct {
		stats map[string]string
		err   error
	}
	done := make(chan statsRes, 1)
	go func() {
		st, sErr := adapter.StatsWithTimeout(20 * time.Millisecond)
		done <- statsRes{stats: st, err: sErr}
	}()
	select {
	case <-hookEntered:
	case res := <-done:
		t.Fatalf("StatsWithTimeout returned before entering statsHook: %+v", res)
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for statsHook entry")
	}
	select {
	case res := <-done:
		if res.err == nil || !strings.Contains(res.err.Error(), "stats timed out") {
			t.Fatalf("StatsWithTimeout=(%v, %v), want nil / stats timed out", res.stats, res.err)
		}
		if res.stats != nil {
			t.Fatalf("expected nil stats on timeout, got %v", res.stats)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for StatsWithTimeout deadline expiry")
	}
	releaseOnce.Do(func() { close(releaseHook) })
	select {
	case <-workerExited:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for delayed StatsWithTimeout worker to exit")
	}
	if err := adapter.Close(); err != nil {
		t.Fatalf("adapter.Close after delayed StatsWithTimeout completion: %v", err)
	}
}

type quicksilverStalledPhaseStatsMock struct {
	steadyBoundedCheckpointDB
	getCalls atomic.Int64
	onStats  func() map[string]string
	onClose  func()
}

func (m *quicksilverStalledPhaseStatsMock) Get(key []byte) ([]byte, error) {
	m.getCalls.Add(1)
	return m.steadyBoundedCheckpointDB.Get(key)
}

func (m *quicksilverStalledPhaseStatsMock) Stats() map[string]string {
	if m.onStats != nil {
		return m.onStats()
	}
	return nil
}

func (m *quicksilverStalledPhaseStatsMock) Close() error {
	if m.onClose != nil {
		m.onClose()
	}
	return nil
}

type stallingCompactIndexMock struct {
	steadyBoundedCheckpointDB
	onCompactIndex func() error
}

func (m *stallingCompactIndexMock) CompactIndex() error {
	if m.onCompactIndex != nil {
		return m.onCompactIndex()
	}
	return nil
}

type boundedStatsCallbackMock struct {
	fixedNameDB
	onStatsWithTimeout func(time.Duration) (map[string]string, error)
}

func (m *boundedStatsCallbackMock) Stats() map[string]string {
	return nil
}

func (m *boundedStatsCallbackMock) StatsWithTimeout(timeout time.Duration) (map[string]string, error) {
	if m.onStatsWithTimeout != nil {
		return m.onStatsWithTimeout(timeout)
	}
	return nil, nil
}

type stallingCompactorMock struct {
	steadyBoundedCheckpointDB
	onCompact func(context.Context) error
}

func (m *stallingCompactorMock) CompactStorage(ctx context.Context) error {
	if m.onCompact != nil {
		return m.onCompact(ctx)
	}
	return nil
}

type stallingCheckpointStatsMock struct {
	steadyBoundedCheckpointDB
	onStats func() map[string]string
}

func (m *stallingCheckpointStatsMock) Stats() map[string]string {
	if m.onStats != nil {
		return m.onStats()
	}
	return nil
}

type ctxCheckingRewriteHandle struct {
	onCompact func(context.Context) error
	onClose   func() error
}

func (h *ctxCheckingRewriteHandle) CompactStorage(ctx context.Context, _ treedb.CompactStorageOptions) (treedb.CompactStorageStats, error) {
	if h.onCompact != nil {
		return treedb.CompactStorageStats{}, h.onCompact(ctx)
	}
	return treedb.CompactStorageStats{}, nil
}

func (h *ctxCheckingRewriteHandle) Close() error {
	if h.onClose != nil {
		return h.onClose()
	}
	return nil
}

type inPlacePreSyncMockDB struct {
	steadyCheckpointBatchDB
	settlesCompactions      bool
	reopenSettlesDurability bool
	hasReopenDurabilityCfg  bool
	requiresPinnedThread    bool
	preSyncCalls            atomic.Int32
}

func (m *inPlacePreSyncMockDB) PreSyncInPlaceWithTimeout(timeout time.Duration) error {
	if timeout <= 0 {
		return errors.New("pre-sync timeout <= 0")
	}
	m.preSyncCalls.Add(1)
	m.commitsSinceCheckpoint = 0
	return nil
}

func (m *inPlacePreSyncMockDB) CheckpointSettlesBackgroundWork() bool {
	return m.settlesCompactions
}

func (m *inPlacePreSyncMockDB) ReopenSettlesBackgroundWork() bool {
	return m.settlesCompactions
}

func (m *inPlacePreSyncMockDB) ReopenSettlesDurability() bool {
	if m.hasReopenDurabilityCfg {
		return m.reopenSettlesDurability
	}
	return true
}

func (m *inPlacePreSyncMockDB) RequiresPinnedBatchOSThread() bool {
	return m.requiresPinnedThread
}

func TestPreSettleBeforeBatchWriteSteadyPreSyncsBadgerAndLMDBAndSkipsRedundantSyncAfterCheckpoint(t *testing.T) {
	t.Run("badger_and_lmdb_pre_sync_without_checkpoint_between_tests", func(t *testing.T) {
		var badgerCheckpoints atomic.Int32
		badgerName := fmt.Sprintf("mock_badger_presync_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, badgerName, func(dir string) (kvstore.DB, error) {
			raw, err := NewBadger(dir)
			if err != nil {
				return nil, err
			}
			bw := raw.(*BadgerWrapper)
			origDB := bw.db
			bw.checkpointHook = func() error {
				badgerCheckpoints.Add(1)
				return origDB.Sync()
			}
			return bw, nil
		})

		lmdbLike := &inPlacePreSyncMockDB{settlesCompactions: true}
		lmdbName := fmt.Sprintf("mock_lmdb_presync_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, lmdbName, func(string) (kvstore.DB, error) {
			return lmdbLike, nil
		})

		if _, err := runBenchmark(BenchConfig{
			Keys:                   32,
			ValueSize:              16,
			BatchSize:              16,
			CheckpointBetweenTests: false,
			DBsArg:                 badgerName + "," + lmdbName,
			TestsArg:               "sequential_write,batch_write_steady",
			SeedUsed:               1,
		}); err != nil {
			t.Fatalf("runBenchmark without CheckpointBetweenTests: %v", err)
		}
		// Badger: 1 pre-sync before batch_write_steady + 1 final checkpoint inside batch_write_steady.
		if got := badgerCheckpoints.Load(); got != 2 {
			t.Fatalf("Badger sync/checkpoint calls=%d, want 2 (1 pre-sync + 1 inside batch_write_steady)", got)
		}
		// LMDB-like: 1 PreSyncInPlaceWithTimeout before batch_write_steady + 1 Checkpoint() inside batch_write_steady.
		if got := lmdbLike.preSyncCalls.Load(); got != 1 {
			t.Fatalf("LMDB-like preSyncCalls=%d, want 1", got)
		}
		if lmdbLike.checkpointCalls != 1 {
			t.Fatalf("LMDB-like checkpointCalls=%d, want 1 (only inside batch_write_steady)", lmdbLike.checkpointCalls)
		}

		// Direct unit check on Badger's separate compaction state: PreSyncInPlaceWithTimeout
		// clears durability debt (preSynced=true) while leaving background compaction
		// state unsettled (settled=false).
		bw := &BadgerWrapper{checkpointHook: func() error { return nil }}
		settled, preSynced, err := preSettleBeforeBatchWriteSteadyWithState(&DBInstance{Name: "badger", Wrapper: bw}, true, time.Second, &benchGuard{})
		if err != nil {
			t.Fatalf("preSettleBeforeBatchWriteSteadyWithState(badger): %v", err)
		}
		if settled || !preSynced {
			t.Fatalf("Badger (settled=%v, preSynced=%v), want (false, true)", settled, preSynced)
		}
	})

	t.Run("no_redundant_pre_sync_after_explicit_checkpoint_between_tests", func(t *testing.T) {
		var badgerCheckpoints atomic.Int32
		badgerName := fmt.Sprintf("mock_badger_ckpt_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, badgerName, func(dir string) (kvstore.DB, error) {
			raw, err := NewBadger(dir)
			if err != nil {
				return nil, err
			}
			bw := raw.(*BadgerWrapper)
			origDB := bw.db
			bw.checkpointHook = func() error {
				badgerCheckpoints.Add(1)
				return origDB.Sync()
			}
			return bw, nil
		})

		lmdbLike := &inPlacePreSyncMockDB{settlesCompactions: true}
		lmdbName := fmt.Sprintf("mock_lmdb_ckpt_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, lmdbName, func(string) (kvstore.DB, error) {
			return lmdbLike, nil
		})

		if _, err := runBenchmark(BenchConfig{
			Keys:                   32,
			ValueSize:              16,
			BatchSize:              16,
			CheckpointBetweenTests: true,
			DBsArg:                 badgerName + "," + lmdbName,
			TestsArg:               "sequential_write,batch_write_steady",
			SeedUsed:               1,
		}); err != nil {
			t.Fatalf("runBenchmark with CheckpointBetweenTests: %v", err)
		}
		// CheckpointBetweenTests checkpoints before sequential_write (1), before batch_write_steady (2),
		// batch_write_steady runs its internal checkpoint (3), and CheckpointBetweenTests runs After Run (4) —
		// zero extra pre-sync!
		if got := badgerCheckpoints.Load(); got != 4 {
			t.Fatalf("Badger checkpoint calls with CheckpointBetweenTests=%d, want 4 (no redundant pre-sync)", got)
		}
		if got := lmdbLike.preSyncCalls.Load(); got != 0 {
			t.Fatalf("LMDB-like preSyncCalls with CheckpointBetweenTests=%d, want 0", got)
		}
		if lmdbLike.checkpointCalls != 4 {
			t.Fatalf("LMDB-like checkpointCalls with CheckpointBetweenTests=%d, want 4", lmdbLike.checkpointCalls)
		}
	})

	t.Run("scan_reopen_preserves_lmdb_nosync_durability_debt_and_pins_batch_os_thread", func(t *testing.T) {
		var preSyncTotal atomic.Int32
		var checkpointTotal atomic.Int32
		var pinCount atomic.Int32
		var unpinCount atomic.Int32
		var activePinned atomic.Int32
		var batchCommitsWhilePinned atomic.Int32

		hooks := struct {
			onPin   func()
			onUnpin func()
		}{
			onPin: func() {
				pinCount.Add(1)
				activePinned.Add(1)
			},
			onUnpin: func() {
				activePinned.Add(-1)
				unpinCount.Add(1)
			},
		}
		testBatchOSThreadPinHooks.Store(&hooks)
		t.Cleanup(func() { testBatchOSThreadPinHooks.Store(nil) })

		lmdbNoSyncName := fmt.Sprintf("mock_lmdb_nosync_reopen_%d", time.Now().UnixNano())
		registerTempHiddenDB(t, lmdbNoSyncName, func(string) (kvstore.DB, error) {
			inst := &lmdbReopenDebtProbeDB{
				inPlacePreSyncMockDB: inPlacePreSyncMockDB{
					settlesCompactions:      true,
					reopenSettlesDurability: false,
					hasReopenDurabilityCfg:  true,
					requiresPinnedThread:    true,
				},
				onPreSync: func() { preSyncTotal.Add(1) },
				onCheckpoint: func() {
					checkpointTotal.Add(1)
				},
				onBatchCommit: func() {
					if activePinned.Load() > 0 {
						batchCommitsWhilePinned.Add(1)
					}
				},
			}
			return inst, nil
		})

		if _, err := runBenchmark(BenchConfig{
			Keys:                   32,
			ValueSize:              16,
			BatchSize:              16,
			CheckpointBetweenTests: false,
			SettleBeforeScans:      true,
			DBsArg:                 lmdbNoSyncName,
			TestsArg:               "sequential_write,full_scan,batch_write_steady",
			SeedUsed:               1,
		}); err != nil {
			t.Fatalf("runBenchmark(write -> SettleBeforeScans full_scan -> batch_write_steady): %v", err)
		}
		if got := preSyncTotal.Load(); got != 1 {
			t.Fatalf("LMDB nosync preSyncCalls across SettleBeforeScans reopen=%d, want 1", got)
		}
		if got := checkpointTotal.Load(); got != 1 {
			t.Fatalf("LMDB nosync checkpointCalls=%d, want 1 (inside batch_write_steady)", got)
		}
		if pinCount.Load() != 1 || unpinCount.Load() != 1 || activePinned.Load() != 0 {
			t.Fatalf("OS thread pin lifecycle=(pin=%d, unpin=%d, active=%d), want (1, 1, 0)",
				pinCount.Load(), unpinCount.Load(), activePinned.Load())
		}
		if batchCommitsWhilePinned.Load() != 2 {
			t.Fatalf("batchCommitsWhilePinned=%d, want 2 (32 keys / batch 16)", batchCommitsWhilePinned.Load())
		}
	})
}

type lmdbReopenDebtProbeDB struct {
	inPlacePreSyncMockDB
	onPreSync     func()
	onCheckpoint  func()
	onBatchCommit func()
}

func (d *lmdbReopenDebtProbeDB) PreSyncInPlaceWithTimeout(timeout time.Duration) error {
	if err := d.inPlacePreSyncMockDB.PreSyncInPlaceWithTimeout(timeout); err != nil {
		return err
	}
	if d.onPreSync != nil {
		d.onPreSync()
	}
	return nil
}

func (d *lmdbReopenDebtProbeDB) Checkpoint() error {
	if d.onCheckpoint != nil {
		d.onCheckpoint()
	}
	return d.inPlacePreSyncMockDB.Checkpoint()
}

func (d *lmdbReopenDebtProbeDB) NewBatch() (kvstore.Batch, error) {
	inner, err := d.inPlacePreSyncMockDB.NewBatch()
	if err != nil {
		return nil, err
	}
	return &pinCheckingBatch{Batch: inner, onCommit: d.onBatchCommit}, nil
}

func (d *lmdbReopenDebtProbeDB) Iterator(start, end []byte) (kvstore.Iterator, error) {
	return &emptyMockIterator{}, nil
}

type pinCheckingBatch struct {
	kvstore.Batch
	onCommit func()
}

func (b *pinCheckingBatch) Commit() error {
	if b.onCommit != nil {
		b.onCommit()
	}
	return b.Batch.Commit()
}

type emptyMockIterator struct{}

func (*emptyMockIterator) Valid() bool             { return false }
func (*emptyMockIterator) Next()                   {}
func (*emptyMockIterator) Key() []byte             { return nil }
func (*emptyMockIterator) Value() []byte           { return nil }
func (*emptyMockIterator) KeyCopy([]byte) []byte   { return nil }
func (*emptyMockIterator) ValueCopy([]byte) []byte { return nil }
func (*emptyMockIterator) Error() error            { return nil }
func (*emptyMockIterator) Close() error            { return nil }

func TestCLIDeferredDirCleanupDrainsWithinGraceAndReportsRetainedPathOnTimeout(t *testing.T) {
	resetPendingDeferredDirCleanupsForTest()
	t.Cleanup(resetPendingDeferredDirCleanupsForTest)

	// 1. Safe close completes within the CLI grace period -> directory removed, nothing reported.
	dir1, err := os.MkdirTemp("", "cli-deferred-clean-*")
	if err != nil {
		t.Fatalf("MkdirTemp dir1: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir1) })
	releaseClose1 := make(chan struct{})
	var releaseOnce1 sync.Once
	t.Cleanup(func() { releaseOnce1.Do(func() { close(releaseClose1) }) })

	owner1 := &processUsageDBOwner{
		instance: &DBInstance{
			Name: "delayed_ok",
			Dir:  dir1,
			Wrapper: &blockingPlainCloseMockDB{
				onClose: func() error {
					<-releaseClose1
					return nil
				},
			},
			fallbackCloseWaitBudget: 15 * time.Millisecond,
		},
	}
	if cleanupErr := owner1.cleanup(false); cleanupErr == nil {
		t.Fatal("expected initial bounded cleanup to time out while Close blocked")
	}
	if _, statErr := os.Stat(dir1); statErr != nil {
		t.Fatalf("expected dir1 retained before safe close confirmed, statErr=%v", statErr)
	}
	go func() {
		time.Sleep(25 * time.Millisecond)
		releaseOnce1.Do(func() { close(releaseClose1) })
	}()
	var report1 bytes.Buffer
	drainPendingDeferredDirCleanups(500*time.Millisecond, &report1)
	if _, statErr := os.Stat(dir1); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected dir1 removed within CLI grace after safe close, statErr=%v", statErr)
	}
	if report1.Len() != 0 {
		t.Fatalf("unexpected retained-path report after clean deferred removal: %q", report1.String())
	}

	// 2. Cleanup remains pending past CLI grace -> directory retained (not removed) and path reported.
	dir2, err := os.MkdirTemp("", "cli-deferred-pending-*")
	if err != nil {
		t.Fatalf("MkdirTemp dir2: %v", err)
	}
	releaseClose2 := make(chan struct{})
	var releaseOnce2 sync.Once
	afterDrop2 := make(chan struct{})
	t.Cleanup(func() {
		releaseOnce2.Do(func() { close(releaseClose2) })
		select {
		case <-afterDrop2:
		case <-time.After(2 * time.Second):
		}
		_ = os.RemoveAll(dir2)
	})

	owner2 := &processUsageDBOwner{
		instance: &DBInstance{
			Name: "still_pending",
			Dir:  dir2,
			Wrapper: &blockingPlainCloseMockDB{
				onClose: func() error {
					<-releaseClose2
					return nil
				},
			},
			fallbackCloseWaitBudget: 15 * time.Millisecond,
		},
		afterAsyncDropDir: func() {
			close(afterDrop2)
		},
	}
	if cleanupErr := owner2.cleanup(false); cleanupErr == nil {
		t.Fatal("expected owner2 bounded cleanup to time out while Close blocked")
	}
	var report2 bytes.Buffer
	drainPendingDeferredDirCleanups(30*time.Millisecond, &report2)
	if _, statErr := os.Stat(dir2); statErr != nil {
		t.Fatalf("expected dir2 retained when cleanup remained pending at CLI exit, statErr=%v", statErr)
	}
	if !strings.Contains(report2.String(), dir2) || !strings.Contains(report2.String(), "cleanup still pending at exit") {
		t.Fatalf("report2=%q, want retained path %q and pending message", report2.String(), dir2)
	}

	// 3. Permanent close failure -> returns immediately without waiting for grace, retains dir, reports path.
	dir3, err := os.MkdirTemp("", "cli-deferred-fail-*")
	if err != nil {
		t.Fatalf("MkdirTemp dir3: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir3) })
	owner3 := &processUsageDBOwner{
		instance: &DBInstance{
			Name: "failed_close",
			Dir:  dir3,
			Wrapper: &blockingPlainCloseMockDB{
				onClose: func() error {
					return errors.New("permanent close error")
				},
			},
			fallbackCloseWaitBudget: 100 * time.Millisecond,
		},
	}
	if cleanupErr := owner3.cleanup(false); cleanupErr == nil {
		t.Fatal("expected owner3 cleanup to fail")
	}
	start3 := time.Now()
	var report3 bytes.Buffer
	drainPendingDeferredDirCleanups(2*time.Second, &report3)
	if elapsed := time.Since(start3); elapsed > 500*time.Millisecond {
		t.Fatalf("terminal close failure waited %s, want immediate return without burning grace", elapsed)
	}
	if _, statErr := os.Stat(dir3); statErr != nil {
		t.Fatalf("expected dir3 retained after terminal close failure, statErr=%v", statErr)
	}
	if !strings.Contains(report3.String(), dir3) || !strings.Contains(report3.String(), "safe close not confirmed") {
		t.Fatalf("report3=%q, want retained path %q and unconfirmed-close message", report3.String(), dir3)
	}

	// 4. Async close already claimed removeAttempted and is mid-RemoveAll when CLI
	// drain starts, finishing within grace -> drain waits until deletion completes!
	dir4, err := os.MkdirTemp("", "cli-deferred-midrm-ok-*")
	if err != nil {
		t.Fatalf("MkdirTemp dir4: %v", err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir4) })
	rmEntered4 := make(chan struct{})
	releaseRm4 := make(chan struct{})
	var releaseRmOnce4 sync.Once
	t.Cleanup(func() { releaseRmOnce4.Do(func() { close(releaseRm4) }) })
	releaseClose4 := make(chan struct{})
	owner4 := &processUsageDBOwner{
		instance: &DBInstance{
			Name: "mid_remove_ok",
			Dir:  dir4,
			Wrapper: &blockingPlainCloseMockDB{
				onClose: func() error {
					<-releaseClose4
					return nil
				},
			},
			fallbackCloseWaitBudget: 10 * time.Millisecond,
		},
		removeDirFn: func(p string) error {
			close(rmEntered4)
			<-releaseRm4
			return os.RemoveAll(p)
		},
	}
	if cleanupErr := owner4.cleanup(false); cleanupErr == nil {
		t.Fatal("expected owner4 bounded cleanup timeout")
	}
	close(releaseClose4)
	select {
	case <-rmEntered4:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for async RemoveAll entry")
	}
	drainDone4 := make(chan string, 1)
	go func() {
		var rep bytes.Buffer
		drainPendingDeferredDirCleanups(time.Second, &rep)
		drainDone4 <- rep.String()
	}()
	// drainPendingDeferredDirCleanups MUST stay blocked while RemoveAll is in progress!
	select {
	case rep := <-drainDone4:
		t.Fatalf("drainPendingDeferredDirCleanups returned early while RemoveAll was still running (report=%q)", rep)
	case <-time.After(25 * time.Millisecond):
	}
	releaseRmOnce4.Do(func() { close(releaseRm4) })
	select {
	case rep := <-drainDone4:
		if rep != "" {
			t.Fatalf("unexpected report after in-flight RemoveAll completed within grace: %q", rep)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for drainPendingDeferredDirCleanups after RemoveAll finished")
	}
	if _, statErr := os.Stat(dir4); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("expected dir4 deleted before drainPendingDeferredDirCleanups returned, statErr=%v", statErr)
	}

	// 5. Async RemoveAll is still in progress when CLI grace expires -> reports path!
	dir5, err := os.MkdirTemp("", "cli-deferred-midrm-timeout-*")
	if err != nil {
		t.Fatalf("MkdirTemp dir5: %v", err)
	}
	rmEntered5 := make(chan struct{})
	releaseRm5 := make(chan struct{})
	var releaseRmOnce5 sync.Once
	afterDrop5 := make(chan struct{})
	t.Cleanup(func() {
		releaseRmOnce5.Do(func() { close(releaseRm5) })
		select {
		case <-afterDrop5:
		case <-time.After(2 * time.Second):
		}
		_ = os.RemoveAll(dir5)
	})
	releaseClose5 := make(chan struct{})
	owner5 := &processUsageDBOwner{
		instance: &DBInstance{
			Name: "mid_remove_timeout",
			Dir:  dir5,
			Wrapper: &blockingPlainCloseMockDB{
				onClose: func() error {
					<-releaseClose5
					return nil
				},
			},
			fallbackCloseWaitBudget: 10 * time.Millisecond,
		},
		removeDirFn: func(p string) error {
			close(rmEntered5)
			<-releaseRm5
			return os.RemoveAll(p)
		},
		afterAsyncDropDir: func() {
			close(afterDrop5)
		},
	}
	if cleanupErr := owner5.cleanup(false); cleanupErr == nil {
		t.Fatal("expected owner5 bounded cleanup timeout")
	}
	close(releaseClose5)
	select {
	case <-rmEntered5:
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for owner5 async RemoveAll entry")
	}
	var report5 bytes.Buffer
	drainPendingDeferredDirCleanups(25*time.Millisecond, &report5)
	if !strings.Contains(report5.String(), dir5) || !strings.Contains(report5.String(), "deletion still in progress at exit") {
		t.Fatalf("report5=%q, want retained path %q and deletion-in-progress message", report5.String(), dir5)
	}
}

type blockingPlainCloseMockDB struct {
	fixedNameDB
	onClose func() error
}

func (m *blockingPlainCloseMockDB) Close() error {
	if m.onClose != nil {
		return m.onClose()
	}
	return nil
}

type statsProvidingSteadyCheckpointMockDB struct {
	flushOnlyCheckpointSettlerDB
	statsCalls int
}

func (d *statsProvidingSteadyCheckpointMockDB) Stats() map[string]string {
	d.statsCalls++
	return map[string]string{"ok": "1"}
}

func TestBatchWriteSteadyFinalCheckpointClearsDurabilityDebtAndTracksBackgroundDebtSeparately(t *testing.T) {
	for _, settlesOnCheckpoint := range []bool{true, false} {
		db := &statsProvidingSteadyCheckpointMockDB{
			flushOnlyCheckpointSettlerDB: flushOnlyCheckpointSettlerDB{
				settlesOnCheckpoint: settlesOnCheckpoint,
			},
		}
		key := fmt.Sprintf("mock_steady_final_ckpt_stats_%v_%d", settlesOnCheckpoint, time.Now().UnixNano())
		registerTempHiddenDB(t, key, func(_ string) (kvstore.DB, error) {
			return db, nil
		})

		if _, err := runBenchmark(BenchConfig{
			Keys:                   32,
			ValueSize:              16,
			BatchSize:              8,
			CheckpointBetweenTests: false,
			DBsArg:                 key,
			TestsArg:               "batch_write_steady",
			SeedUsed:               1,
		}); err != nil {
			t.Fatalf("runBenchmark(settlesOnCheckpoint=%v): %v", settlesOnCheckpoint, err)
		}
		if db.checkpointCalls != 1 {
			t.Fatalf("settlesOnCheckpoint=%v: checkpointCalls=%d, want 1 (no redundant pre-final-stats checkpoint)",
				settlesOnCheckpoint, db.checkpointCalls)
		}
		if db.statsCalls == 0 {
			t.Fatalf("settlesOnCheckpoint=%v: expected final Stats() sample", settlesOnCheckpoint)
		}
	}
}

func TestBadgerAndTreeDBBackendBatchOpsSerializeWithConcurrentClose(t *testing.T) {
	t.Run("badger_batch_ops_and_close_race_free", func(t *testing.T) {
		raw, err := NewBadger(t.TempDir())
		if err != nil {
			t.Fatalf("NewBadger: %v", err)
		}
		defer func() { _ = raw.Close() }()
		bw := raw.(*BadgerWrapper)
		for iter := 0; iter < 16; iter++ {
			b, err := bw.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch iter %d: %v", iter, err)
			}
			var wg sync.WaitGroup
			start := make(chan struct{})
			wg.Add(4)
			go func() {
				defer wg.Done()
				<-start
				_ = b.Set([]byte("k1"), []byte("v1"))
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = b.Delete([]byte("k2"))
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = b.Commit()
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = b.Close()
			}()
			close(start)
			wg.Wait()
			_ = b.Close()
		}
		if state := bw.gate.opState.Load(); state != 0 {
			t.Fatalf("Badger opState after batch close races = %d, want 0", state)
		}
	})

	t.Run("treedb_backend_batch_ops_reset_and_close_race_free", func(t *testing.T) {
		raw, err := NewTreeDBBackend(t.TempDir())
		if err != nil {
			t.Fatalf("NewTreeDBBackend: %v", err)
		}
		defer func() { _ = raw.Close() }()
		tb := raw.(*treeDBBackendAdapter)
		for iter := 0; iter < 16; iter++ {
			b, err := tb.NewBatch()
			if err != nil {
				t.Fatalf("NewBatch iter %d: %v", iter, err)
			}
			tbBatch := b.(*treeDBBackendBatch)
			var wg sync.WaitGroup
			start := make(chan struct{})
			wg.Add(5)
			go func() {
				defer wg.Done()
				<-start
				_ = tbBatch.Set([]byte("k1"), []byte("v1"))
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = tbBatch.Delete([]byte("k2"))
			}()
			go func() {
				defer wg.Done()
				<-start
				tbBatch.Reset()
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = tbBatch.Commit()
			}()
			go func() {
				defer wg.Done()
				<-start
				_ = tbBatch.Close()
			}()
			close(start)
			wg.Wait()
			_ = tbBatch.Close()
		}
		if state := tb.gate.opState.Load(); state != 0 {
			t.Fatalf("TreeDB backend opState after batch close races = %d, want 0", state)
		}
	})

	t.Run("runBounded_rejects_overdue_worker_before_callback_and_releases_gate_once", func(t *testing.T) {
		baseTime := time.Unix(1_700_001_000, 0)
		var nowUnixNs atomic.Int64
		nowUnixNs.Store(baseTime.UnixNano())
		var called atomic.Int32
		var gate adapterCloseGate
		gate.nowFn = func() time.Time {
			return time.Unix(0, nowUnixNs.Load())
		}
		gate.beforeBoundedStartHook = func() {
			// Advance fake clock past deadline while worker is poised right before claim.
			nowUnixNs.Store(baseTime.Add(500 * time.Millisecond).UnixNano())
		}
		err := gate.runBounded("mock", "checkpoint", 500*time.Millisecond, errors.New("closed"), func() error {
			called.Add(1)
			return nil
		})
		if !errors.Is(err, errBoundedOpCanceledBeforeStart) {
			t.Fatalf("overdue claim err=%v, want errBoundedOpCanceledBeforeStart", err)
		}
		if called.Load() != 0 {
			t.Fatalf("overdue callback invoked %d times, want 0", called.Load())
		}
		if state := gate.opState.Load(); state != 0 {
			t.Fatalf("gate opState=%d after overdue claim rejection, want 0", state)
		}
	})
}

type namedSteadyBackgroundSettlerDB struct {
	steadyBackgroundSettlerDB
	label string
}

func (d *namedSteadyBackgroundSettlerDB) Name() string { return d.label }

type namedInPlacePreSyncMockDB struct {
	inPlacePreSyncMockDB
	label string
}

func (d *namedInPlacePreSyncMockDB) Name() string { return d.label }

func TestBatchWriteSteadyPreSettleReportRoundTripsBenchRunIsolationAndBenchprof(t *testing.T) {
	const settlerKey = "SettlerReportMock"
	const durabilityOnlyKey = "PreSyncOnlyReportMock"
	settlerName := fmt.Sprintf("mock_settler_report_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, settlerName, func(string) (kvstore.DB, error) {
		return &namedSteadyBackgroundSettlerDB{label: settlerKey}, nil
	})
	durabilityOnlyName := fmt.Sprintf("mock_presync_only_report_%d", time.Now().UnixNano())
	registerTempHiddenDB(t, durabilityOnlyName, func(string) (kvstore.DB, error) {
		return &namedInPlacePreSyncMockDB{
			inPlacePreSyncMockDB: inPlacePreSyncMockDB{settlesCompactions: false},
			label:                durabilityOnlyKey,
		}, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:      32,
		ValueSize: 16,
		BatchSize: 16,
		DBsArg:    settlerName + "," + durabilityOnlyName,
		TestsArg:  "sequential_write,batch_write_steady",
		SeedUsed:  1,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	wantSettler := batchWriteSteadyPreSettleReport{
		DurabilityNeeded:    true,
		DurabilityPreSynced: true,
		DurabilitySettled:   true,
		BackgroundNeeded:    true,
		BackgroundSettled:   true,
		PriorWorkMayOverlap: false,
	}
	wantDurabilityOnly := batchWriteSteadyPreSettleReport{
		DurabilityNeeded:    true,
		DurabilityPreSynced: true,
		DurabilitySettled:   true,
		BackgroundNeeded:    true,
		BackgroundSettled:   false,
		PriorWorkMayOverlap: true,
	}

	if got, ok := run.BatchWriteSteadyPreSettle[settlerKey]; !ok || got != wantSettler {
		t.Fatalf("BenchRun settler pre-settle = (%+v, ok=%v), want %+v", got, ok, wantSettler)
	}
	if got, ok := run.BatchWriteSteadyPreSettle[durabilityOnlyKey]; !ok || got != wantDurabilityOnly {
		t.Fatalf("BenchRun durability-only pre-settle = (%+v, ok=%v), want %+v", got, ok, wantDurabilityOnly)
	}

	// Verify isolated JSON round-trip and merge.
	isoDir := t.TempDir()
	isoPath := filepath.Join(isoDir, "isolated.json")
	if err := writeIsolatedBenchRunJSON(isoPath, run); err != nil {
		t.Fatalf("writeIsolatedBenchRunJSON: %v", err)
	}
	payload, err := readIsolatedBenchRunJSON(isoPath)
	if err != nil {
		t.Fatalf("readIsolatedBenchRunJSON: %v", err)
	}
	merged := mergeIsolatedBenchRuns(run.Config, []isolatedBenchRunPayload{payload})
	if got := merged.BatchWriteSteadyPreSettle[settlerKey]; got != wantSettler {
		t.Fatalf("merged settler pre-settle = %+v, want %+v", got, wantSettler)
	}
	if got := merged.BatchWriteSteadyPreSettle[durabilityOnlyKey]; got != wantDurabilityOnly {
		t.Fatalf("merged durability-only pre-settle = %+v, want %+v", got, wantDurabilityOnly)
	}

	// Verify benchprof_results.json export preserves the per-adapter settlement outcome.
	bpJSONPath := filepath.Join(isoDir, "benchprof_results.json")
	bpMDPath := filepath.Join(isoDir, "benchprof_results.md")
	if err := writeBenchprofArtifactsToPaths(bpJSONPath, bpMDPath, "native-fastpath", []BenchRun{merged}); err != nil {
		t.Fatalf("writeBenchprofArtifactsToPaths: %v", err)
	}
	raw, err := os.ReadFile(bpJSONPath)
	if err != nil {
		t.Fatalf("read benchprof_results.json: %v", err)
	}
	var exported benchprofExport
	if err := json.Unmarshal(raw, &exported); err != nil {
		t.Fatalf("unmarshal benchprof_results.json: %v", err)
	}
	if len(exported.Runs) != 1 {
		t.Fatalf("exported runs=%d, want 1", len(exported.Runs))
	}
	if got := exported.Runs[0].BatchWriteSteadyPreSettle[settlerKey]; got != wantSettler {
		t.Fatalf("benchprof settler pre-settle = %+v, want %+v", got, wantSettler)
	}
	if got := exported.Runs[0].BatchWriteSteadyPreSettle[durabilityOnlyKey]; got != wantDurabilityOnly {
		t.Fatalf("benchprof durability-only pre-settle = %+v, want %+v", got, wantDurabilityOnly)
	}

	// With -checkpoint-between-tests, durability was already synced by the between-test
	// checkpoint while background compactions on durability-only adapters remain unsettled.
	ckptRun, err := runBenchmark(BenchConfig{
		Keys:                   32,
		ValueSize:              16,
		BatchSize:              16,
		CheckpointBetweenTests: true,
		DBsArg:                 durabilityOnlyName,
		TestsArg:               "sequential_write,batch_write_steady",
		SeedUsed:               1,
	})
	if err != nil {
		t.Fatalf("runBenchmark(CheckpointBetweenTests): %v", err)
	}
	wantCkptDurabilityOnly := batchWriteSteadyPreSettleReport{
		DurabilityNeeded:    false,
		DurabilityPreSynced: false,
		DurabilitySettled:   true,
		BackgroundNeeded:    true,
		BackgroundSettled:   false,
		PriorWorkMayOverlap: true,
	}
	if got := ckptRun.BatchWriteSteadyPreSettle[durabilityOnlyKey]; got != wantCkptDurabilityOnly {
		t.Fatalf("CheckpointBetweenTests durability-only pre-settle = %+v, want %+v", got, wantCkptDurabilityOnly)
	}
}
