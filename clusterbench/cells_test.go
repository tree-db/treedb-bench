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
	startedDirs      *[]string
	failGetsAfterOp  bool
	getsBlocked      atomic.Bool
	returnStaleReads bool
	failFaults       bool
	rejectAllWrites  bool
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
func (m *mockCellDriver) Start(_ context.Context, cfg ClusterConfig) error {
	if m.startedDirs != nil {
		m.mu.Lock()
		*m.startedDirs = append(*m.startedDirs, cfg.DataDir)
		m.mu.Unlock()
	}
	return nil
}
func (m *mockCellDriver) Put(_ context.Context, partition uint64, key, val []byte) error {
	if m.rejectAllWrites {
		return errors.New("simulated write rejected")
	}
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
	if m.rejectAllWrites {
		return errors.New("simulated delete rejected")
	}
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

func TestB1AndB3_PreservePreexistingCallerSubdirs(t *testing.T) {
	const drvName = "mock-b1-b3-preserve"
	registerTempMockDriver(t, drvName, nil)

	dataRoot := t.TempDir()
	b1PreDir := filepath.Join(dataRoot, drvName+"-B1", "p1")
	b3PreDir := filepath.Join(dataRoot, drvName+"-B3", "s3-express-4ms")
	for _, dir := range []string{b1PreDir, b3PreDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "keep.txt"), []byte("precious"), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B1", "B3"},
		Scale:              ScaleSmoke,
		DataRoot:           dataRoot,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if !rep.Passed {
		t.Fatalf("expected B1 and B3 mock run to pass, got: %+v", rep.Results)
	}
	for _, dir := range []string{b1PreDir, b3PreDir} {
		got, err := os.ReadFile(filepath.Join(dir, "keep.txt"))
		if err != nil || string(got) != "precious" {
			t.Fatalf("pre-existing caller subdir %q was damaged/deleted: got=%q err=%v", dir, string(got), err)
		}
	}
}

func TestB6_FailsWhenDriverRejectsAllMutations(t *testing.T) {
	oldB6 := finalReadRetryTimeoutB6
	oldFault, oldRecov := nemesisFaultDurSmokeB6, nemesisRecovDurSmokeB6
	finalReadRetryTimeoutB6 = 60 * time.Millisecond
	nemesisFaultDurSmokeB6 = 15 * time.Millisecond
	nemesisRecovDurSmokeB6 = 15 * time.Millisecond
	defer func() {
		finalReadRetryTimeoutB6 = oldB6
		nemesisFaultDurSmokeB6 = oldFault
		nemesisRecovDurSmokeB6 = oldRecov
	}()

	const drvName = "mock-reject-all-writes"
	registerTempMockDriver(t, drvName, func(m *mockCellDriver) {
		m.rejectAllWrites = true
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
		t.Fatalf("expected B6 to FAIL when driver rejects all mutations, got: %+v", rep)
	}
	if rep.Results[0].B6 == nil || rep.Results[0].B6.Linearizability.CommittedWrites != 0 || rep.Results[0].B6.PostHealProgressOK {
		t.Fatalf("expected 0 committed writes and PostHealProgressOK=false, got: %+v", rep.Results[0].B6)
	}
}

func TestRunNemesisSchedule_FailsUnknownActionAndMissingS3FaultTarget(t *testing.T) {
	drv := newMockCellDriver("mock-no-s3-fault", nil)
	summary := RunNemesisSchedule(context.Background(), drv, nil, NewHistoryRecorder(16), NemesisConfig{
		Seed:           7,
		Nodes:          3,
		Partitions:     1,
		Steps:          2,
		FaultDuration:  5 * time.Millisecond,
		RecoveryWindow: 5 * time.Millisecond,
		Actions:        []NemesisAction{NemesisS3Fault, NemesisAction("unknown-custom-fault")},
	})
	if summary.StepsAttempted != 2 {
		t.Fatalf("expected StepsAttempted=2, got %d", summary.StepsAttempted)
	}
	if summary.StepsSucceeded != 0 || len(summary.SucceededActions) != 0 {
		t.Fatalf("expected 0 succeeded steps for unexecuted/unknown actions, got succeeded=%d actions=%v",
			summary.StepsSucceeded, summary.SucceededActions)
	}
	if len(summary.AttemptedActions) != 2 {
		t.Fatalf("expected 2 AttemptedActions, got %v", summary.AttemptedActions)
	}
	if len(summary.Errors) < 2 {
		t.Fatalf("expected errors for both missing S3 fault target and unknown action, got %v", summary.Errors)
	}
}

func TestRunSuite_RepeatedRunsAgainstSharedDataRootUseIsolatedRunDirs(t *testing.T) {
	var dirs []string
	const drvName = "mock-isolated-rundir"
	RegisterDriver(drvName, func() ClusterDriver {
		m := newMockCellDriver(drvName, nil)
		m.startedDirs = &dirs
		return m
	})
	t.Cleanup(func() {
		registryMu.Lock()
		delete(registry, drvName)
		registryMu.Unlock()
	})

	dataRoot := t.TempDir()
	for i := 0; i < 2; i++ {
		rep, err := RunSuite(context.Background(), SuiteConfig{
			Drivers:            []string{drvName},
			Cells:              []string{"B4"},
			Scale:              ScaleSmoke,
			DataRoot:           dataRoot,
			PartitionsOverride: 1,
			DurationOverride:   20 * time.Millisecond,
		})
		if err != nil || !rep.Passed {
			t.Fatalf("run %d failed: rep=%+v err=%v", i, rep, err)
		}
	}
	if len(dirs) != 2 {
		t.Fatalf("expected 2 Start DataDirs, got %v", dirs)
	}
	if dirs[0] == dirs[1] {
		t.Fatalf("repeated RunSuite invocations reused the same DataDir %q!", dirs[0])
	}
	for _, d := range dirs {
		if !isStrictlyWithinDir(dataRoot, d) {
			t.Fatalf("run dir %q not inside DataRoot %q", d, dataRoot)
		}
	}
}

func TestB2_FailsOnPayloadMismatchOrMissingReads(t *testing.T) {
	const drvBadPayload = "mock-b2-bad-payload"
	registerTempMockDriver(t, drvBadPayload, func(m *mockCellDriver) {
		m.returnStaleReads = true
	})
	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvBadPayload},
		Cells:              []string{"B2"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B2 to FAIL on linearizable payload mismatch, got %+v", rep)
	}
	if !strings.Contains(rep.Results[0].Error, "linearizable read payload mismatch") {
		t.Fatalf("expected payload mismatch diagnostic, got %q", rep.Results[0].Error)
	}

	const drvErrReads = "mock-b2-err-reads"
	registerTempMockDriver(t, drvErrReads, func(m *mockCellDriver) {
		m.getsBlocked.Store(true)
	})
	rep2, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvErrReads},
		Cells:              []string{"B2"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep2.Passed || len(rep2.Results) != 1 || rep2.Results[0].Passed {
		t.Fatalf("expected B2 to FAIL when 0 valid read samples are collected, got %+v", rep2)
	}
	if !strings.Contains(rep2.Results[0].Error, "0 valid linearizable read samples") {
		t.Fatalf("expected 0 valid read samples diagnostic, got %q", rep2.Results[0].Error)
	}
}

func TestB3_FailsWhenTimedWritesRecordZeroOps(t *testing.T) {
	const drvName = "mock-b3-zero-writes"
	// Reject timed writes while allowing post-KillNode handoff write? Even
	// simpler: rejecting all writes fails B3 on handoff OR timed writes; let's
	// reject ONLY keys starting with "b3-w" so handoff succeeds and the timed
	// write check is directly exercised!
	RegisterDriver(drvName, func() ClusterDriver {
		return &mockB3ZeroTimedWritesDriver{mockCellDriver: newMockCellDriver(drvName, nil)}
	})
	t.Cleanup(func() {
		registryMu.Lock()
		delete(registry, drvName)
		registryMu.Unlock()
	})

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:          []string{drvName},
		Cells:            []string{"B3"},
		Scale:            ScaleSmoke,
		DurationOverride: 25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B3 to FAIL when timed workload produces 0 writes, got %+v", rep)
	}
	if !strings.Contains(rep.Results[0].Error, "0 successful writes") {
		t.Fatalf("expected 0 successful writes error, got %q", rep.Results[0].Error)
	}
}

type mockB3ZeroTimedWritesDriver struct {
	*mockCellDriver
}

func (m *mockB3ZeroTimedWritesDriver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	if strings.HasPrefix(string(key), "b3-w") {
		return errors.New("simulated timed write failure")
	}
	return m.mockCellDriver.Put(ctx, partition, key, val)
}

type mockB1FailActiveWritesDriver struct {
	*mockCellDriver
}

func (m *mockB1FailActiveWritesDriver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	if string(val) == "active-payload" {
		return errors.New("simulated active-window write failure")
	}
	return m.mockCellDriver.Put(ctx, partition, key, val)
}

func TestB1_FailsWhenMeasuredActiveWritesAllFail(t *testing.T) {
	const drvName = "mock-b1-fail-active"
	RegisterDriver(drvName, func() ClusterDriver {
		return &mockB1FailActiveWritesDriver{mockCellDriver: newMockCellDriver(drvName, nil)}
	})
	t.Cleanup(func() {
		registryMu.Lock()
		delete(registry, drvName)
		registryMu.Unlock()
	})

	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B1"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 1,
		DurationOverride:   25 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if rep.Passed || len(rep.Results) != 1 || rep.Results[0].Passed {
		t.Fatalf("expected B1 to FAIL when active measured writes all fail, got %+v", rep)
	}
	if !strings.Contains(rep.Results[0].Error, "succeeded 0/") {
		t.Fatalf("expected active write failure diagnostic, got %q", rep.Results[0].Error)
	}
	if rep.Results[0].B1 == nil || len(rep.Results[0].B1.Points) != 1 ||
		rep.Results[0].B1.Points[0].ActiveWritesAttempted == 0 ||
		rep.Results[0].B1.Points[0].ActiveWritesSucceeded != 0 {
		t.Fatalf("expected B1Point to record attempted>0 and succeeded=0, got %+v", rep.Results[0].B1)
	}
}

type mockRetryRestartDriver struct {
	*mockCellDriver
	restartCalls atomic.Int32
}

func (m *mockRetryRestartDriver) RestartNode(_ context.Context, _ int) error {
	if m.restartCalls.Add(1) == 1 {
		return errors.New("transient first restart failure")
	}
	return nil
}

func TestRunNemesisSchedule_RetriesFailedRestartDuringFinalCleanup(t *testing.T) {
	drv := &mockRetryRestartDriver{mockCellDriver: newMockCellDriver("mock-retry-restart", nil)}
	hist := NewHistoryRecorder(64)
	summary := RunNemesisSchedule(context.Background(), drv, nil, hist, NemesisConfig{
		Seed:           42,
		Nodes:          3,
		Partitions:     1,
		Steps:          1,
		FaultDuration:  5 * time.Millisecond,
		RecoveryWindow: 5 * time.Millisecond,
		Actions:        []NemesisAction{NemesisKillNode},
	})
	if got := drv.restartCalls.Load(); got != 2 {
		t.Fatalf("expected failed RestartNode to stay tracked and be retried during final-cleanup (2 calls), got %d (summary=%+v)", got, summary)
	}
	if len(summary.Errors) != 1 || !strings.Contains(summary.Errors[0], "transient first restart failure") {
		t.Fatalf("expected exactly the initial transient restart error, got %v", summary.Errors)
	}
}

func TestRunNemesisSchedule_HonestFallbackActionsForMajoritiesRingAndKillLeader(t *testing.T) {
	// mockCellDriver implements neither LinkMatrixDriver nor LeaderAwareDriver,
	// so partition-majorities-ring MUST record partition-node-fallback and
	// kill-leader MUST record kill-node-fallback in BOTH SucceededActions & EDN!
	drv := newMockCellDriver("mock-honest-fallbacks", nil)
	hist := NewHistoryRecorder(64)
	summary := RunNemesisSchedule(context.Background(), drv, nil, hist, NemesisConfig{
		Seed:           42,
		Nodes:          3,
		Partitions:     1,
		Steps:          2,
		FaultDuration:  5 * time.Millisecond,
		RecoveryWindow: 5 * time.Millisecond,
		Actions:        []NemesisAction{NemesisPartitionMajoritiesRing, NemesisKillLeader},
	})
	if len(summary.Errors) != 0 || summary.StepsSucceeded != 2 {
		t.Fatalf("expected 2/2 succeeded fallback steps with 0 errors, got %+v", summary)
	}
	if len(summary.SucceededActions) != 2 ||
		summary.SucceededActions[0] != NemesisPartitionNodeFallback ||
		summary.SucceededActions[1] != NemesisKillNodeFallback {
		t.Fatalf("expected honest fallback SucceededActions [%s %s], got %v",
			NemesisPartitionNodeFallback, NemesisKillNodeFallback, summary.SucceededActions)
	}
	edn := FormatJepsenEDN(hist.Snapshot(), hist.SnapshotNemesis())
	if !strings.Contains(edn, ":f :partition-node-fallback") || !strings.Contains(edn, ":f :kill-node-fallback") {
		t.Fatalf("expected fallback actions in EDN history:\n%s", edn)
	}
	if strings.Contains(edn, ":f :partition-majorities-ring") || strings.Contains(edn, ":f :kill-leader") {
		t.Fatalf("EDN history falsely reported unsupported actions:\n%s", edn)
	}
}

type mockB1PartitionCountDriver struct {
	*mockCellDriver
	mu         sync.Mutex
	putPerPart map[uint64]int
}

func (m *mockB1PartitionCountDriver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	if string(val) == "active-payload" {
		m.mu.Lock()
		m.putPerPart[partition]++
		m.mu.Unlock()
	}
	return m.mockCellDriver.Put(ctx, partition, key, val)
}

func TestB1_KeepsEntireActiveSliceWarmAndIdleSliceUntouched(t *testing.T) {
	const drvName = "mock-b1-active-slice"
	rec := &mockB1PartitionCountDriver{
		mockCellDriver: newMockCellDriver(drvName, nil),
		putPerPart:     make(map[uint64]int),
	}
	RegisterDriver(drvName, func() ClusterDriver { return rec })
	t.Cleanup(func() {
		registryMu.Lock()
		delete(registry, drvName)
		registryMu.Unlock()
	})

	// 60 partitions -> 5% active slice = 3 active partitions (1..3), 57 idle (4..60).
	rep, err := RunSuite(context.Background(), SuiteConfig{
		Drivers:            []string{drvName},
		Cells:              []string{"B1"},
		Scale:              ScaleSmoke,
		PartitionsOverride: 60,
		DurationOverride:   350 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunSuite: %v", err)
	}
	if !rep.Passed || len(rep.Results) != 1 || rep.Results[0].B1 == nil || len(rep.Results[0].B1.Points) != 1 {
		t.Fatalf("expected passing B1 result with 1 point, got %+v", rep)
	}
	pt := rep.Results[0].B1.Points[0]
	if pt.ActivePartitions != 3 || pt.ActivePartitionsTouched != 3 {
		t.Fatalf("expected ActivePartitions=3 ActivePartitionsTouched=3, got %+v", pt)
	}
	if pt.ActiveWritesSucceeded < 9 {
		t.Fatalf("expected multiple measured writes per active partition (>=9 total across 3 parts in 350ms), got %d", pt.ActiveWritesSucceeded)
	}
	rec.mu.Lock()
	defer rec.mu.Unlock()
	for p := uint64(1); p <= 3; p++ {
		if rec.putPerPart[p] < 3 {
			t.Fatalf("active partition %d received only %d active writes (want >= 3 to stay warm below quiescence)", p, rec.putPerPart[p])
		}
	}
	for p := uint64(4); p <= 60; p++ {
		if rec.putPerPart[p] != 0 {
			t.Fatalf("idle partition %d was unexpectedly written %d times during B1", p, rec.putPerPart[p])
		}
	}
}
