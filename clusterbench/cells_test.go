package clusterbench

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type mockCellDriver struct {
	name             string
	mu               sync.Mutex
	data             map[partitionKey][]byte
	failGetsAfterOp  bool
	getsBlocked      atomic.Bool
	returnStaleReads bool
	failFaults       bool
	healCalls        atomic.Int32
	failHealOnCall   int32
}

func newMockCellDriver(name string, opts func(*mockCellDriver)) *mockCellDriver {
	m := &mockCellDriver{
		name: name,
		data: make(map[partitionKey][]byte),
	}
	if opts != nil {
		opts(m)
	}
	return m
}

func (m *mockCellDriver) Name() string { return m.name }
func (m *mockCellDriver) Start(context.Context, ClusterConfig) error {
	return nil
}
func (m *mockCellDriver) Put(_ context.Context, partition uint64, key, val []byte) error {
	m.mu.Lock()
	m.data[partitionKey{partition: partition, key: string(key)}] = append([]byte(nil), val...)
	m.mu.Unlock()
	return nil
}
func (m *mockCellDriver) Get(_ context.Context, partition uint64, key []byte, _ ReadConsistency) ([]byte, bool, error) {
	if m.getsBlocked.Load() {
		return nil, false, errors.New("simulated unreachable final read")
	}
	if m.returnStaleReads {
		// Deliberately return missing/stale value to trigger porcupine.Illegal.
		return []byte("stale-corrupt-val"), true, nil
	}
	m.mu.Lock()
	v, ok := m.data[partitionKey{partition: partition, key: string(key)}]
	m.mu.Unlock()
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), v...), true, nil
}
func (m *mockCellDriver) Delete(_ context.Context, partition uint64, key []byte) error {
	m.mu.Lock()
	delete(m.data, partitionKey{partition: partition, key: string(key)})
	m.mu.Unlock()
	return nil
}
func (m *mockCellDriver) KillNode(context.Context, int) error {
	if m.failFaults {
		return errors.New("simulated KillNode fault failure")
	}
	if m.failGetsAfterOp {
		m.getsBlocked.Store(true)
	}
	return nil
}
func (m *mockCellDriver) RestartNode(context.Context, int) error {
	if m.failFaults {
		return errors.New("simulated RestartNode fault failure")
	}
	return nil
}
func (m *mockCellDriver) PartitionNode(int) error {
	if m.failFaults {
		return errors.New("simulated PartitionNode fault failure")
	}
	return nil
}
func (m *mockCellDriver) HealNetwork() error {
	call := m.healCalls.Add(1)
	if m.failHealOnCall > 0 && call == m.failHealOnCall {
		return errors.New("simulated final heal error")
	}
	if m.failGetsAfterOp {
		m.getsBlocked.Store(true)
	}
	return nil
}
func (m *mockCellDriver) SetLinkDelay(time.Duration, time.Duration) {}
func (m *mockCellDriver) TriggerSnapshotAndRejoin(context.Context, uint64, int) (SnapshotRejoinResult, error) {
	return SnapshotRejoinResult{}, nil
}
func (m *mockCellDriver) Telemetry(context.Context) (ClusterTelemetry, error) {
	return ClusterTelemetry{StorageLayout: "mock-mem"}, nil
}
func (m *mockCellDriver) Close() error { return nil }

func registerTempMockDriver(t *testing.T, name string, opts func(*mockCellDriver)) {
	t.Helper()
	RegisterDriver(name, func() ClusterDriver {
		return newMockCellDriver(name, opts)
	})
	t.Cleanup(func() {
		registryMu.Lock()
		delete(registry, name)
		registryMu.Unlock()
	})
}

func TestRunSuite_RejectsUnsafeDriverNamesWithoutTouchingOutsideDirs(t *testing.T) {
	base := t.TempDir()
	dataRoot := filepath.Join(base, "data-root")
	outsideDir := filepath.Join(base, "outside-B4")
	if err := os.MkdirAll(outsideDir, 0o755); err != nil {
		t.Fatal(err)
	}
	sentinel := filepath.Join(outsideDir, "keep.txt")
	if err := os.WriteFile(sentinel, []byte("do-not-delete"), 0o644); err != nil {
		t.Fatal(err)
	}

	malicious := []string{
		"../outside",
		`..\outside`,
		"foo/bar",
		"..",
		".hidden",
		"bad name",
		"unregistered-driver",
	}
	for _, drvName := range malicious {
		_, err := RunSuite(context.Background(), SuiteConfig{
			Drivers:  []string{drvName},
			Cells:    []string{"B4"},
			Scale:    ScaleSmoke,
			DataRoot: dataRoot,
		})
		if err == nil {
			t.Fatalf("expected RunSuite to reject driver name %q, got nil error", drvName)
		}
	}

	// Verify the outside sentinel directory and file were never touched or deleted.
	got, err := os.ReadFile(sentinel)
	if err != nil || string(got) != "do-not-delete" {
		t.Fatalf("outside sentinel file damaged: content=%q err=%v", string(got), err)
	}
	if _, err := os.Stat(dataRoot); !os.IsNotExist(err) {
		t.Fatalf("expected dataRoot %q not to be created for rejected driver names", dataRoot)
	}
}

func TestB4AndB6_FailWhenFinalLinearizableReadsUnreachable(t *testing.T) {
	oldB4, oldB6 := finalReadRetryTimeoutB4, finalReadRetryTimeoutB6
	oldFault, oldRecov := nemesisFaultDurSmokeB6, nemesisRecovDurSmokeB6
	finalReadRetryTimeoutB4 = 60 * time.Millisecond
	finalReadRetryTimeoutB6 = 60 * time.Millisecond
	nemesisFaultDurSmokeB6 = 15 * time.Millisecond
	nemesisRecovDurSmokeB6 = 15 * time.Millisecond
	defer func() {
		finalReadRetryTimeoutB4 = oldB4
		finalReadRetryTimeoutB6 = oldB6
		nemesisFaultDurSmokeB6 = oldFault
		nemesisRecovDurSmokeB6 = oldRecov
	}()

	const drvName = "mock-unreachable-reads"
	registerTempMockDriver(t, drvName, func(m *mockCellDriver) {
		m.failGetsAfterOp = true
	})

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B4", "B6"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite unexpected top-level err: %v", err)
	}
	if rep.Passed {
		t.Fatalf("expected suite to FAIL when final linearizable reads are unreachable: %+v", rep.Results)
	}
	if len(rep.Results) != 2 {
		t.Fatalf("expected 2 cell results, got %d", len(rep.Results))
	}
	for _, res := range rep.Results {
		if res.Passed {
			t.Fatalf("expected %s to FAIL on unreachable final reads, got PASS: %+v", res.Cell, res)
		}
		if !strings.Contains(res.Error, "final linearizable verification failed") {
			t.Fatalf("expected %s error mentioning final linearizable verification failure, got %q", res.Cell, res.Error)
		}
	}
	if rep.Results[0].B4 == nil || rep.Results[0].B4.FinalReadsFailed == 0 {
		t.Fatalf("expected B4 FinalReadsFailed > 0, got %+v", rep.Results[0].B4)
	}
	if rep.Results[1].B6 == nil || rep.Results[1].B6.FinalReadsFailed == 0 {
		t.Fatalf("expected B6 FinalReadsFailed > 0, got %+v", rep.Results[1].B6)
	}
}

func TestB6_FailsWhenNemesisActionFails(t *testing.T) {
	oldFault, oldRecov := nemesisFaultDurSmokeB6, nemesisRecovDurSmokeB6
	nemesisFaultDurSmokeB6 = 15 * time.Millisecond
	nemesisRecovDurSmokeB6 = 15 * time.Millisecond
	defer func() {
		nemesisFaultDurSmokeB6 = oldFault
		nemesisRecovDurSmokeB6 = oldRecov
	}()

	const drvName = "mock-failing-nemesis"
	registerTempMockDriver(t, drvName, func(m *mockCellDriver) {
		m.failFaults = true
	})

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B6"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B6 to FAIL when nemesis fault actions fail, got: %+v", rep)
	}
	b6 := rep.Results[0].B6
	if b6 == nil {
		t.Fatalf("expected B6 result payload")
	}
	if len(b6.Nemesis.Errors) == 0 {
		t.Fatalf("expected non-empty Nemesis.Errors, got %+v", b6.Nemesis)
	}
	if b6.Nemesis.StepsSucceeded >= b6.Nemesis.StepsAttempted {
		t.Fatalf("expected StepsSucceeded < StepsAttempted, got %d/%d", b6.Nemesis.StepsSucceeded, b6.Nemesis.StepsAttempted)
	}
}

func TestB4_AutoDumpedPorcupineIllegalVizSurvivesSuiteCleanup(t *testing.T) {
	const drvName = "mock-non-linearizable"
	registerTempMockDriver(t, drvName, func(m *mockCellDriver) {
		m.returnStaleReads = true
	})

	// Run with DataRoot == "" (disposable temp dir cleaned up by RunSuite) and
	// JepsenVizPath == "" (auto-dump mode).
	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B4"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B4 to FAIL on stale reads, got %+v", rep)
	}
	b4 := rep.Results[0].B4
	if b4 == nil || b4.Linearizability.PorcupineStatus != "illegal" {
		t.Fatalf("expected porcupine=illegal, got %+v", b4)
	}
	vizPath := b4.Linearizability.VizPath
	if vizPath == "" {
		t.Fatal("expected non-empty auto-dumped VizPath on porcupine.Illegal")
	}
	defer func() { _ = os.Remove(vizPath) }()

	info, statErr := os.Stat(vizPath)
	if statErr != nil || info.Size() == 0 {
		t.Fatalf("auto-dumped Porcupine HTML timeline %q was deleted or empty after RunSuite cleanup: err=%v", vizPath, statErr)
	}
}

func TestB4_PropagatesEDNWriteError(t *testing.T) {
	const drvName = "mock-healthy-b4-edn"
	registerTempMockDriver(t, drvName, nil)

	// Create a regular file where a directory is needed so WriteJepsenEDNFile fails.
	blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	badEDNPath := filepath.Join(blockerFile, "b4.edn")

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B4"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
		JepsenEDNPath:      badEDNPath,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B4 to FAIL when EDN export fails, got %+v", rep)
	}
	if !strings.Contains(rep.Results[0].Error, "B4 write EDN") || !strings.Contains(rep.Results[0].Error, badEDNPath) {
		t.Fatalf("expected B4 error to include EDN failure and destination path %q, got %q", badEDNPath, rep.Results[0].Error)
	}
}

func TestB4_PropagatesExplicitVizWriteError(t *testing.T) {
	const drvName = "mock-healthy-b4-viz"
	registerTempMockDriver(t, drvName, nil)

	blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	badVizPath := filepath.Join(blockerFile, "b4.html")

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B4"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
		JepsenVizPath:      badVizPath,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B4 to FAIL when explicit viz export fails, got %+v", rep)
	}
	if !strings.Contains(rep.Results[0].Error, "B4 write Porcupine viz") || !strings.Contains(rep.Results[0].Error, badVizPath) {
		t.Fatalf("expected B4 error to include viz failure and destination path %q, got %q", badVizPath, rep.Results[0].Error)
	}
}

func TestRunNemesisSchedule_CapturesFinalCleanupErrorsAndEvents(t *testing.T) {
	drv := newMockCellDriver("mock-final-cleanup", func(m *mockCellDriver) {
		// Step 1 (NemesisPartitionOne) calls HealNetwork once at step end (call #1),
		// then deferred final-cleanup calls HealNetwork a second time (call #2).
		m.failHealOnCall = 2
	})
	hist := NewHistoryRecorder(64)
	summary := RunNemesisSchedule(context.Background(), drv, nil, hist, NemesisConfig{
		Seed:           42,
		Nodes:          3,
		Partitions:     1,
		Steps:          1,
		FaultDuration:  5 * time.Millisecond,
		RecoveryWindow: 5 * time.Millisecond,
		Actions:        []NemesisAction{NemesisPartitionOne},
	})
	if summary.StepsAttempted != 1 || summary.StepsSucceeded != 1 {
		t.Fatalf("expected 1/1 step succeeded before final cleanup, got %d/%d", summary.StepsSucceeded, summary.StepsAttempted)
	}
	if len(summary.Errors) == 0 {
		t.Fatalf("expected deferred final-cleanup error in returned NemesisSummary, got none (summary=%+v)", summary)
	}
	foundCleanupErr := false
	for _, e := range summary.Errors {
		if strings.Contains(e, "heal(final-cleanup)") && strings.Contains(e, "simulated final heal error") {
			foundCleanupErr = true
			break
		}
	}
	if !foundCleanupErr {
		t.Fatalf("expected heal(final-cleanup) error in summary.Errors, got %v", summary.Errors)
	}
	// 2 events for partition-one (start/stop) + 2 events for final-cleanup heal (start/stop) = 4.
	if summary.EventsLogged != 4 {
		t.Fatalf("expected EventsLogged=4 including deferred final-cleanup start/stop, got %d", summary.EventsLogged)
	}
}
