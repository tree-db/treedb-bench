package main

import (
	"context"
	"encoding/json"
	"io"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/kvstore"
)

type mockCheckpointDebtDB struct {
	name string

	mu   sync.Mutex
	data map[string][]byte

	checkpointCalls atomic.Int64
	compactReport   kvstore.CompactStorageReport
	compactCalled   atomic.Int64
}

func newMockCheckpointDebtDB(name string) *mockCheckpointDebtDB {
	return &mockCheckpointDebtDB{
		name: name,
		data: make(map[string][]byte),
	}
}

func (m *mockCheckpointDebtDB) Name() string { return m.name }
func (m *mockCheckpointDebtDB) Close() error { return nil }

func (m *mockCheckpointDebtDB) Get(key []byte) ([]byte, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	v, ok := m.data[string(key)]
	if !ok {
		return nil, nil
	}
	out := make([]byte, len(v))
	copy(out, v)
	return out, nil
}

func (m *mockCheckpointDebtDB) Set(key, value []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	cp := make([]byte, len(value))
	copy(cp, value)
	m.data[string(key)] = cp
	return nil
}

func (m *mockCheckpointDebtDB) Delete(key []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.data, string(key))
	return nil
}

func (m *mockCheckpointDebtDB) Checkpoint() error {
	m.checkpointCalls.Add(1)
	return nil
}

func (m *mockCheckpointDebtDB) Stats() map[string]string {
	return map[string]string{"mock.stats": "ok"}
}

func (m *mockCheckpointDebtDB) CompactStorage(_ context.Context) error {
	m.compactCalled.Add(1)
	return nil
}

func (m *mockCheckpointDebtDB) CompactStorageWithReport(_ context.Context) (kvstore.CompactStorageReport, error) {
	m.compactCalled.Add(1)
	return m.compactReport, nil
}

var (
	_ kvstore.DB                = (*mockCheckpointDebtDB)(nil)
	_ kvstore.StatsProvider     = (*mockCheckpointDebtDB)(nil)
	_ kvstore.Compactor         = (*mockCheckpointDebtDB)(nil)
	_ kvstore.DetailedCompactor = (*mockCheckpointDebtDB)(nil)
	_ checkpointer              = (*mockCheckpointDebtDB)(nil)
)

func registerTempHiddenDB(t *testing.T, name string, factory DBFactory) {
	t.Helper()
	norm := normalizeDBNameForLookup(name)
	prev, hadPrev := dbFactories[norm]
	prevPrep, hadPrevPrep := dbOpenPreparers[norm]
	RegisterHiddenDB(norm, factory)
	t.Cleanup(func() {
		if hadPrev {
			dbFactories[norm] = prev
		} else {
			delete(dbFactories, norm)
		}
		if hadPrevPrep {
			dbOpenPreparers[norm] = prevPrep
		} else {
			delete(dbOpenPreparers, norm)
		}
	})
}

func TestCheckpointTimerExcludesStopCPUProfile(t *testing.T) {
	const dbKey = "mock_checkpoint_profile_timer"
	db := newMockCheckpointDebtDB("MockCheckpointTimer")
	registerTempHiddenDB(t, dbKey, func(_ string) (kvstore.DB, error) {
		return db, nil
	})

	var stopCalls atomic.Int64
	profileHooks := &benchmarkProfileHooks{
		startCPUProfile: func(_ io.Writer) error { return nil },
		stopCPUProfile: func() {
			stopCalls.Add(1)
			time.Sleep(200 * time.Millisecond)
		},
	}

	prefix := filepath.Join(t.TempDir(), "bench")
	run, err := runBenchmark(BenchConfig{
		Keys:                   8,
		ValueSize:              16,
		BatchSize:              4,
		RangeQueries:           0,
		RangeSpan:              0,
		DBsArg:                 dbKey,
		TestsArg:               "sequential_write",
		KeepDir:                false,
		Progress:               false,
		SeedUsed:               1,
		CheckpointBetweenTests: true,
		CheckpointCPUProfile:   prefix,
		profileHooks:           profileHooks,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if stopCalls.Load() < 2 {
		t.Fatalf("expected stopCPUProfile to run for both inter-test and after-run checkpoints, got %d calls", stopCalls.Load())
	}

	for _, phase := range []string{"sequential_write", checkpointPostRunLabel} {
		dur, ok := run.CheckpointDurations[phase][db.Name()]
		if !ok {
			t.Fatalf("missing checkpoint duration for phase %q", phase)
		}
		if dur >= 5*time.Millisecond {
			t.Fatalf("checkpoint duration for phase %q = %v, want < 5ms (200ms stopCPUProfile must be excluded)", phase, dur)
		}
	}
}

func TestShutdownSkipsRedundantCheckpointWhenClean(t *testing.T) {
	const dbKey = "mock_shutdown_clean_checkpoint"
	db := newMockCheckpointDebtDB("MockShutdownClean")
	registerTempHiddenDB(t, dbKey, func(_ string) (kvstore.DB, error) {
		return db, nil
	})

	_, err := runBenchmark(BenchConfig{
		Keys:                   8,
		ValueSize:              16,
		BatchSize:              4,
		RangeQueries:           0,
		RangeSpan:              0,
		DBsArg:                 dbKey,
		TestsArg:               "sequential_write",
		KeepDir:                false,
		Progress:               false,
		SeedUsed:               1,
		CheckpointBetweenTests: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	// Expected checkpoints:
	// 1. Inter-test checkpoint before sequential_write
	// 2. Post-run ("After Run") checkpoint after sequential_write
	// Shutdown must NOT invoke a 3rd redundant Checkpoint() when After Run
	// already checkpointed cleanly with zero intervening writes.
	if got := db.checkpointCalls.Load(); got != 2 {
		t.Fatalf("Checkpoint() calls = %d, want 2 (inter-test + After Run; shutdown must skip redundant checkpoint)", got)
	}
}

func TestPostRunCompactionSurfacesUnsupportedDebt(t *testing.T) {
	const dbKey = "mock_compaction_debt"
	db := newMockCheckpointDebtDB("MockCompactionDebt")
	db.compactReport = kvstore.CompactStorageReport{
		FullyCompacted:       false,
		PolicyFullyCompacted: false,
		UnsupportedPhases:    []string{"index-vacuum (unsupported on windows)"},
		SkippedPhases:        []string{"leaf-generation-pack-0 (deferred)"},
		RemainingDebtSummary: "index_vacuum=freelist_reclaimable",
	}
	registerTempHiddenDB(t, dbKey, func(_ string) (kvstore.DB, error) {
		return db, nil
	})

	run, err := runBenchmark(BenchConfig{
		Keys:            8,
		ValueSize:       16,
		BatchSize:       4,
		RangeQueries:    0,
		RangeSpan:       0,
		DBsArg:          dbKey,
		TestsArg:        "sequential_write",
		KeepDir:         false,
		Progress:        false,
		SeedUsed:        1,
		CompactAfterRun: true,
	})
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}

	if db.compactCalled.Load() != 1 {
		t.Fatalf("CompactStorageWithReport calls = %d, want 1", db.compactCalled.Load())
	}

	rendered := renderCompactionReportString(run.Instances, run.CompactionReport)
	for _, want := range []string{
		"WARNING",
		"MockCompactionDebt",
		"index-vacuum (unsupported on windows)",
		"index_vacuum=freelist_reclaimable",
	} {
		if !strings.Contains(rendered, want) {
			t.Fatalf("compaction report output missing %q:\n%s", want, rendered)
		}
	}

	md := renderMarkdownSingle(run)
	if !strings.Contains(md, "WARNING") || !strings.Contains(md, "index-vacuum (unsupported on windows)") {
		t.Fatalf("markdown report missing compaction debt warning:\n%s", md)
	}

	rawJSON, err := json.Marshal(run.CompactionReport)
	if err != nil {
		t.Fatalf("marshal compaction report: %v", err)
	}
	jsonText := string(rawJSON)
	for _, want := range []string{
		`"unsupported_phases":["index-vacuum (unsupported on windows)"]`,
		`"skipped_phases":["leaf-generation-pack-0 (deferred)"]`,
		`"remaining_debt_summary":"index_vacuum=freelist_reclaimable"`,
		`"policy_fully_compacted":false`,
	} {
		if !strings.Contains(jsonText, want) {
			t.Fatalf("compaction report JSON missing %q:\n%s", want, jsonText)
		}
	}
}
