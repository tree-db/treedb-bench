package main

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func testConfig() config {
	return config{
		Arm: embeddedSQL, Workload: "A", Target: "ycsb", Records: 128,
		WarmupOps: 50, Ops: 400, Clients: 4, Seed: 42, PayloadBytes: 128,
		ScanLength: 8, LoadBatch: 32, Timeout: 30 * time.Second, OpTimeout: 5 * time.Second,
	}
}

type controlStore struct {
	mu      sync.Mutex
	rows    map[int64]record
	fault   string
	updates int
}

func controlBackend(fault string) func(context.Context, config) (backend, error) {
	return func(context.Context, config) (backend, error) {
		store := &controlStore{rows: make(map[int64]record), fault: fault}
		return backend{
			admin: store,
			connect: func(context.Context) (client, error) {
				return store, nil
			},
			cleanup: func(context.Context) error {
				if fault == "cleanup" {
					return errors.New("cleanup failed")
				}
				return nil
			},
		}, nil
	}
}

func (s *controlStore) insert(ctx context.Context, rows []record) error {
	if s.fault == "late load" {
		<-ctx.Done()
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	for _, row := range rows {
		if _, found := s.rows[row.ID]; found {
			return errors.New("duplicate ID")
		}
		s.rows[row.ID] = row
	}
	return nil
}

func (s *controlStore) update(_ context.Context, row record) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, found := s.rows[row.ID]; !found {
		return sql.ErrNoRows
	}
	s.updates++
	if s.fault != "dropped update" && (s.fault != "dropped first update" || s.updates > 1) {
		s.rows[row.ID] = row
	}
	return nil
}

func (s *controlStore) read(ctx context.Context, id int64) (record, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.fault == "timeout" {
		<-ctx.Done()
		return record{}, ctx.Err()
	}
	row, found := s.rows[id]
	if !found || s.fault == "missed point" {
		return record{}, sql.ErrNoRows
	}
	return row, nil
}

func (s *controlStore) scan(ctx context.Context, first, last int64) ([]record, error) {
	if s.fault == "late verification scan" {
		<-ctx.Done()
	}
	if s.fault == "unsupported verification" {
		return nil, errUnsupported
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var out []record
	for id := first; id <= last; id++ {
		row, ok := s.rows[id]
		if !ok || s.fault == "missed range" && id == first {
			continue
		}
		if s.fault == "wrong field" && id == first {
			row.Bucket++
		}
		out = append(out, row)
	}
	return out, nil
}

func TestCellReportsUnsupportedVerification(t *testing.T) {
	cfg := testConfig()
	cfg.Workload = "C"
	r := runCell(t.Context(), cfg, controlBackend("unsupported verification"))
	if r.Status != "unsupported" || r.Verification.Passed || r.Measurement.Completed != cfg.Ops {
		t.Fatalf("unexpected result for unsupported verification: %s %+v", r.Status, r.Verification)
	}
}

func TestCellRejectsLateAcknowledgements(t *testing.T) {
	for _, fault := range []string{"late load", "late verification scan"} {
		t.Run(fault, func(t *testing.T) {
			cfg := testConfig()
			cfg.Workload = "C" // All scans are verification reads.
			cfg.OpTimeout = 50 * time.Millisecond
			r := runCell(t.Context(), cfg, controlBackend(fault))
			if r.Status != "failed" || !strings.Contains(r.Reason, "deadline exceeded") {
				t.Fatalf("accepted late acknowledgement: status=%s reason=%s", r.Status, r.Reason)
			}
			if fault == "late load" && (r.Load.AcknowledgedRows != cfg.LoadBatch || r.Load.AcknowledgedBatch != 1 || r.Load.Errors != 1) {
				t.Fatalf("late load did not retain its acknowledgment and deadline error: %+v", r.Load)
			}
			if fault == "late verification scan" && (r.Verification.Passed || r.Verification.CheckedRows != 0) {
				t.Fatalf("late scan accounted as verified: %+v", r.Verification)
			}
		})
	}
}

func (s *controlStore) count(context.Context) (int64, error) {
	if s.fault == "unsupported count" {
		return 0, errUnsupported
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	return int64(len(s.rows)), nil
}

func TestCellReportsUnsupportedInitialCount(t *testing.T) {
	r := runCell(t.Context(), testConfig(), controlBackend("unsupported count"))
	if r.Status != "unsupported" || r.Load.AttemptedRows != 0 {
		t.Fatalf("initial count result: status=%s load=%+v", r.Status, r.Load)
	}
}

func (s *controlStore) close() error { return nil }

func TestCellRejectsBadControls(t *testing.T) {
	for _, tc := range []struct {
		fault string
		want  string
	}{
		{"dropped update", "record mismatch"},
		{"missed point", "no rows"},
		{"missed range", "expected"},
		{"wrong field", "record mismatch"},
		{"cleanup", "cleanup failed"},
		{"timeout", "deadline exceeded"},
	} {
		t.Run(tc.fault, func(t *testing.T) {
			cfg := testConfig()
			if tc.fault == "timeout" {
				cfg.OpTimeout = 20 * time.Millisecond
			}
			r := runCell(context.Background(), cfg, controlBackend(tc.fault))
			if r.Status != "failed" || !strings.Contains(r.Reason+r.Verification.Error+r.CleanupError, tc.want) {
				t.Fatalf("unexpected control result for %s: %+v", tc.fault, r)
			}
			if tc.fault == "dropped update" && r.Verification.Passed {
				t.Fatal("verification accepted dropped updates")
			}
			if tc.fault == "timeout" && r.Warmup.Timeouts == 0 {
				t.Fatal("timeout was not accounted")
			}
		})
	}
}

func TestVerificationObservesFinalUpdate(t *testing.T) {
	cfg := testConfig()
	cfg.Records, cfg.Clients, cfg.Seed, cfg.WarmupOps, cfg.Ops = 1, 1, 1, 0, 2
	// Both updates target the sole key. The second update replaces the first
	// before the first observation of that key.
	r := runCell(t.Context(), cfg, controlBackend("dropped first update"))
	requirePass(t, r)
	if r.Measurement.Counts["update"] != 2 || r.Measurement.Reads != 0 {
		t.Fatalf("expected two updates without a read: %+v", r.Measurement)
	}
}

func TestCellMeasuresDiskBeforeCleanup(t *testing.T) {
	root := t.TempDir()
	cfg := testConfig()
	cfg.MeasureDir = filepath.Join(root, "storage")
	nested := filepath.Join(cfg.MeasureDir, "nested")
	if err := os.MkdirAll(nested, 0o700); err != nil {
		t.Fatal(err)
	}
	for path, content := range map[string]string{
		filepath.Join(cfg.MeasureDir, "base"): "12345",
		filepath.Join(nested, "data"):         "678",
		filepath.Join(root, "outside"):        "outside storage",
	} {
		if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink(root, filepath.Join(nested, "linked_dir")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(root, "outside"), filepath.Join(nested, "linked_file")); err != nil {
		t.Fatal(err)
	}
	r := runCell(t.Context(), cfg, func(ctx context.Context, cfg config) (backend, error) {
		target, err := controlBackend("")(ctx, cfg)
		target.cleanup = func(context.Context) error { return os.RemoveAll(cfg.MeasureDir) }
		return target, err
	})
	requirePass(t, r)
	if r.DiskBytesBeforeCleanup == nil || *r.DiskBytesBeforeCleanup != 8 {
		t.Fatalf("expected 8 bytes before cleanup, got %v", r.DiskBytesBeforeCleanup)
	}
	if _, err := os.Stat(cfg.MeasureDir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("storage cleanup stat: %v", err)
	}
}

func TestCellDiskMeasurementOptional(t *testing.T) {
	cfg := testConfig()
	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{name: "omitted"},
		{name: "empty-directory", path: t.TempDir(), want: `"disk_bytes_before_cleanup":0`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg.MeasureDir = tc.path
			r := runCell(t.Context(), cfg, controlBackend(""))
			requirePass(t, r)
			body, err := json.Marshal(r)
			if err != nil {
				t.Fatal(err)
			}
			if tc.want == "" && strings.Contains(string(body), "disk_bytes_before_cleanup") ||
				tc.want != "" && !strings.Contains(string(body), tc.want) {
				t.Fatalf("unexpected disk field: %s", body)
			}
		})
	}
}

func TestCellDiskMeasurementErrors(t *testing.T) {
	root := t.TempDir()
	link := filepath.Join(root, "linked_dir")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	for _, path := range []string{link, filepath.Join(root, "missing")} {
		cfg.MeasureDir = path
		r := runCell(t.Context(), cfg, controlBackend(""))
		if r.Status != "failed" || !r.Verification.Passed || r.DiskBytesBeforeCleanup != nil ||
			!strings.Contains(r.Reason, "disk measurement") {
			t.Fatalf("unexpected disk measurement result for %s: %+v", path, r)
		}
	}
	cfg.Workload = "C"
	r := runCell(t.Context(), cfg, controlBackend("wrong field"))
	if r.Status != "failed" || r.Verification.Passed || r.DiskBytesBeforeCleanup != nil ||
		!strings.Contains(r.Reason, "verification") {
		t.Fatalf("unexpected result for failed verification: %+v", r)
	}
}

func TestDeterministicWorkloads(t *testing.T) {
	for _, workload := range []string{"A", "B", "C", "D", "E", "F"} {
		t.Run(workload, func(t *testing.T) {
			cfg := testConfig()
			cfg.Workload = workload
			first := runCell(t.Context(), cfg, controlBackend(""))
			second := runCell(t.Context(), cfg, controlBackend(""))
			requirePass(t, first)
			requirePass(t, second)
			if first.Warmup.TraceChecksum != second.Warmup.TraceChecksum ||
				first.Measurement.TraceChecksum != second.Measurement.TraceChecksum ||
				first.Verification.ActualChecksum != second.Verification.ActualChecksum {
				t.Fatal("same seed produced different trace or post-state")
			}
			if first.Warmup.TraceChecksum == first.Measurement.TraceChecksum {
				t.Fatal("warmup and measurement reused a trace")
			}
			cfg.Seed++
			third := runCell(t.Context(), cfg, controlBackend(""))
			requirePass(t, third)
			if third.Measurement.TraceChecksum == first.Measurement.TraceChecksum {
				t.Fatal("different seeds produced the same measured trace")
			}
			measured := first.Measurement
			if measured.Reads != measured.Counts["read"]+measured.Counts["read_modify_write"] ||
				measured.Writes != measured.Counts["update"]+measured.Counts["insert"]+measured.Counts["read_modify_write"] ||
				measured.Scans != measured.Counts["scan"] || measured.ScanRows != measured.Scans*cfg.ScanLength {
				t.Fatalf("bad physical operation counts: %+v", measured)
			}
			wantMix := map[string][]string{
				"A": {"read", "update"}, "B": {"read", "update"}, "C": {"read"},
				"D": {"read", "insert"}, "E": {"scan", "insert"}, "F": {"read", "read_modify_write"},
			}
			for _, kind := range wantMix[workload] {
				if measured.Counts[kind] <= 0 {
					t.Fatalf("workload %s did not exercise %s", workload, kind)
				}
			}
		})
	}
}

func requirePass(t *testing.T, r result) {
	t.Helper()
	if r.Status != "passed" || r.Measurement.Completed != r.Config.Ops || r.Measurement.Attempted != r.Config.Ops ||
		r.Warmup.Completed != r.Config.WarmupOps || r.Load.AcknowledgedRows != r.Config.Records ||
		r.Measurement.Errors != 0 || !r.Verification.Passed || r.Verification.ExpectedChecksum != r.Verification.ActualChecksum ||
		r.Verification.CheckedRows != r.Verification.ExpectedRows {
		t.Fatalf("result failed: status=%s reason=%s cleanup=%s verification=%+v measurement=%+v", r.Status, r.Reason, r.CleanupError, r.Verification, r.Measurement)
	}
}

func TestEmbeddedSmoke(t *testing.T) {
	cfg := testConfig()
	cfg.Workload = "F"
	cfg.Dir = filepath.Join(t.TempDir(), "database")
	r := runCell(t.Context(), cfg, openBackend)
	requirePass(t, r)
	if _, err := os.Stat(cfg.Dir); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("database cleanup stat: %v", err)
	}
	printEvidence(t, r)
}

func printEvidence(t *testing.T, r result) {
	t.Helper()
	cell, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("CELL %s", cell)
}
