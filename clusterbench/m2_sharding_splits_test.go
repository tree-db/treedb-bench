package clusterbench

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/rangedir"
)

func TestM2Cells_ContiguityAndPorcupineCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 120*time.Second)
	defer cancel()

	pprofDir := filepath.Join(t.TempDir(), "pprof")
	cfg := M2Config{
		Cells:       []string{"M2-G1", "M2-G2", "M2-G3", "M2-G4"},
		Scale:       ScaleSmoke,
		Concurrency: 8,
		Duration:    500 * time.Millisecond,
		FSync:       false,
		PprofDir:    pprofDir,
	}

	report, err := RunM2Suite(ctx, cfg)
	if err != nil {
		t.Fatalf("RunM2Suite: %v", err)
	}
	if report == nil {
		t.Fatalf("RunM2Suite returned nil report")
	}

	// Gate M2-G1: O(1) SplitBarrier + cascading 1->32 splits + concurrent merges + Porcupine.
	if report.SplitLatency == nil {
		t.Fatalf("missing M2-G1 SplitLatency result")
	}
	if report.SplitLatency.SplitsExecuted < 31 {
		t.Fatalf("M2-G1 SplitsExecuted = %d, want >= 31 (1->32 cascading splits)", report.SplitLatency.SplitsExecuted)
	}
	if report.SplitLatency.MergesExecuted < 1 {
		t.Fatalf("M2-G1 MergesExecuted = %d, want >= 1 (concurrent merges)", report.SplitLatency.MergesExecuted)
	}
	if report.SplitLatency.PeakRanges < 32 {
		t.Fatalf("M2-G1 PeakRanges = %d, want >= 32", report.SplitLatency.PeakRanges)
	}
	if report.SplitLatency.LostWrites != 0 {
		t.Fatalf("M2-G1 LostWrites = %d, want 0", report.SplitLatency.LostWrites)
	}
	if report.SplitLatency.FailedWrites != 0 {
		t.Fatalf("M2-G1 FailedWrites = %d, want 0", report.SplitLatency.FailedWrites)
	}
	if report.SplitLatency.SucceededWrites <= 0 {
		t.Fatalf("M2-G1 SucceededWrites = %d, want > 0", report.SplitLatency.SucceededWrites)
	}
	if report.SplitLatency.SplitPauseLatency.Count <= 0 {
		t.Fatalf("M2-G1 SplitPauseLatency.Count = %d, want > 0 (must capture bridging writes)", report.SplitLatency.SplitPauseLatency.Count)
	}
	if report.SplitLatency.SplitBarrierApplyLatency.Count <= 0 {
		t.Fatalf("M2-G1 SplitBarrierApplyLatency.Count = %d, want > 0", report.SplitLatency.SplitBarrierApplyLatency.Count)
	}
	if report.SplitLatency.ContiguityChecks <= 0 || report.SplitLatency.ContiguityErrors != 0 {
		t.Fatalf("M2-G1 contiguity checks=%d errors=%d, want >0 checks and 0 errors",
			report.SplitLatency.ContiguityChecks, report.SplitLatency.ContiguityErrors)
	}
	if !report.SplitLatency.Linearizability.Passed || report.SplitLatency.Linearizability.PorcupineStatus != "ok" {
		t.Fatalf("M2-G1 Porcupine failed: %+v", report.SplitLatency.Linearizability)
	}

	// Gate M2-G2: SharedDB density + FD ceiling + incremental RSS telemetry.
	if report.Density2k == nil {
		t.Fatalf("missing M2-G2 Density2k result")
	}
	if report.Density2k.MountedRanges < 64 {
		t.Fatalf("M2-G2 MountedRanges = %d, want >= 64", report.Density2k.MountedRanges)
	}
	if !report.Density2k.ContiguityOK {
		t.Fatalf("M2-G2 ContiguityOK = false, want true")
	}
	if report.Density2k.WriteOps <= 0 || report.Density2k.WriteErrors != 0 {
		t.Fatalf("M2-G2 active probe writes=%d errors=%d, want >0 writes and 0 errors",
			report.Density2k.WriteOps, report.Density2k.WriteErrors)
	}
	if report.Density2k.FinalOpenFDs < 0 || report.Density2k.FinalOpenFDs >= m2Gate2MaxOpenFDs {
		t.Fatalf("M2-G2 FinalOpenFDs = %d, want in [0, %d)", report.Density2k.FinalOpenFDs, m2Gate2MaxOpenFDs)
	}
	if report.Density2k.IncrementalRSSMiB > m2Gate2MaxIncrementalRSSMiB {
		t.Fatalf("M2-G2 IncrementalRSSMiB = %.2f, want <= %.2f", report.Density2k.IncrementalRSSMiB, m2Gate2MaxIncrementalRSSMiB)
	}

	// Gate M2-G3: Horizontal sharded throughput across 3 nodes.
	if report.HorizontalScale == nil {
		t.Fatalf("missing M2-G3 HorizontalScale result")
	}
	if report.HorizontalScale.ShardedRanges < 6 {
		t.Fatalf("M2-G3 ShardedRanges = %d, want >= 6", report.HorizontalScale.ShardedRanges)
	}
	if report.HorizontalScale.UnshardedWriteOpsPerSec <= 0 || report.HorizontalScale.ShardedWriteOpsPerSec <= 0 {
		t.Fatalf("M2-G3 invalid ops/s: unsharded=%.2f sharded=%.2f",
			report.HorizontalScale.UnshardedWriteOpsPerSec, report.HorizontalScale.ShardedWriteOpsPerSec)
	}
	if report.HorizontalScale.UnshardedErrors != 0 || report.HorizontalScale.ShardedErrors != 0 || report.HorizontalScale.LostWrites != 0 {
		t.Fatalf("M2-G3 errors/loss: unshardedErr=%d shardedErr=%d lost=%d",
			report.HorizontalScale.UnshardedErrors, report.HorizontalScale.ShardedErrors, report.HorizontalScale.LostWrites)
	}
	if len(report.HorizontalScale.PerHostPrimaries) != 3 {
		t.Fatalf("M2-G3 expected 3 hosts in PerHostPrimaries, got %+v", report.HorizontalScale.PerHostPrimaries)
	}
	expectedPerHost := report.HorizontalScale.ShardedRanges / 3
	for hostIdx, cnt := range report.HorizontalScale.PerHostPrimaries {
		if cnt != expectedPerHost {
			t.Fatalf("M2-G3 host %d primaries = %d, want %d", hostIdx, cnt, expectedPerHost)
		}
	}
	var sumPerHost float64
	for _, r := range report.HorizontalScale.PerHostWriteOpsPerSec {
		sumPerHost += r
	}
	diff := sumPerHost - report.HorizontalScale.ShardedWriteOpsPerSec
	if diff < 0 {
		diff = -diff
	}
	if diff > 1e-6*report.HorizontalScale.ShardedWriteOpsPerSec+1e-6 {
		t.Fatalf("M2-G3 sum(PerHostWriteOpsPerSec)=%.4f != ShardedWriteOpsPerSec=%.4f",
			sumPerHost, report.HorizontalScale.ShardedWriteOpsPerSec)
	}

	// Gate M2-G4: Off-leader S3/R2 seeding vs P2P TCP baseline.
	if report.OffLeaderSeed == nil {
		t.Fatalf("missing M2-G4 OffLeaderSeed result")
	}
	if report.OffLeaderSeed.S3HydrateSource != "objstore" {
		t.Fatalf("M2-G4 S3HydrateSource = %q, want objstore", report.OffLeaderSeed.S3HydrateSource)
	}
	if report.OffLeaderSeed.S3LeaderSnapshotBytesServed != 0 {
		t.Fatalf("M2-G4 S3LeaderSnapshotBytesServed = %d, want 0", report.OffLeaderSeed.S3LeaderSnapshotBytesServed)
	}
	if report.OffLeaderSeed.SeededKeys <= 0 || report.OffLeaderSeed.S3HydrateVerifiedKeys != report.OffLeaderSeed.SeededKeys {
		t.Fatalf("M2-G4 S3 verified keys = %d / %d, want 100%% verified",
			report.OffLeaderSeed.S3HydrateVerifiedKeys, report.OffLeaderSeed.SeededKeys)
	}
	if report.OffLeaderSeed.P2PHydrateVerifiedKeys != report.OffLeaderSeed.SeededKeys {
		t.Fatalf("M2-G4 P2P verified keys = %d / %d, want 100%% verified",
			report.OffLeaderSeed.P2PHydrateVerifiedKeys, report.OffLeaderSeed.SeededKeys)
	}
	if report.OffLeaderSeed.P2PLeaderSnapshotBytesServed <= 0 {
		t.Fatalf("M2-G4 P2PLeaderSnapshotBytesServed = %d, want > 0", report.OffLeaderSeed.P2PLeaderSnapshotBytesServed)
	}
	if report.OffLeaderSeed.BaselineLeaderWriteOpsPerSec <= 0 ||
		report.OffLeaderSeed.S3LeaderWriteOpsPerSec <= 0 ||
		report.OffLeaderSeed.P2PLeaderWriteOpsPerSec <= 0 {
		t.Fatalf("M2-G4 invalid leader ops/s: base=%.2f s3=%.2f p2p=%.2f",
			report.OffLeaderSeed.BaselineLeaderWriteOpsPerSec,
			report.OffLeaderSeed.S3LeaderWriteOpsPerSec,
			report.OffLeaderSeed.P2PLeaderWriteOpsPerSec)
	}
	if report.OffLeaderSeed.LeaderErrors != 0 {
		t.Fatalf("M2-G4 LeaderErrors = %d, want 0", report.OffLeaderSeed.LeaderErrors)
	}

	// Verify pprof capture emitted CPU, alloc_space, alloc_objects, and mutex profiles.
	for _, fname := range []string{"cpu.pprof", "alloc_space.pprof", "alloc_objects.pprof", "mutex.pprof"} {
		p := filepath.Join(pprofDir, fname)
		info, statErr := os.Stat(p)
		if statErr != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty pprof artifact %q, err=%v", p, statErr)
		}
	}

	// Verify fail-closed ValidateM2Report catches invalid or missing telemetry.
	if err := ValidateM2Report(nil); err == nil {
		t.Fatalf("ValidateM2Report(nil) = nil, want fail-closed error")
	}
	if err := ValidateM2Report(&M2SuiteReport{Cells: []string{"M2-G1"}}); err == nil {
		t.Fatalf("ValidateM2Report(missing M2-G1) = nil, want fail-closed error")
	}

	badSplit := *report.SplitLatency
	badSplit.ContiguityErrors = 1
	if err := ValidateM2Report(&M2SuiteReport{Cells: []string{"M2-G1"}, SplitLatency: &badSplit}); err == nil {
		t.Fatalf("ValidateM2Report(ContiguityErrors=1) = nil, want fail-closed error")
	}

	badFD := *report.Density2k
	badFD.FinalOpenFDs = m2Gate2MaxOpenFDs
	if err := ValidateM2Report(&M2SuiteReport{Cells: []string{"M2-G2"}, Density2k: &badFD}); err == nil {
		t.Fatalf("ValidateM2Report(FinalOpenFDs=%d) = nil, want fail-closed error", m2Gate2MaxOpenFDs)
	}

	badSeed := *report.OffLeaderSeed
	badSeed.S3LeaderSnapshotBytesServed = 4096
	if err := ValidateM2Report(&M2SuiteReport{Cells: []string{"M2-G4"}, OffLeaderSeed: &badSeed}); err == nil {
		t.Fatalf("ValidateM2Report(S3LeaderSnapshotBytesServed=4096) = nil, want fail-closed error")
	}

	badP2PVerify := *report.OffLeaderSeed
	badP2PVerify.P2PHydrateVerifiedKeys = badP2PVerify.SeededKeys - 1
	if err := ValidateM2Report(&M2SuiteReport{Cells: []string{"M2-G4"}, OffLeaderSeed: &badP2PVerify}); err == nil {
		t.Fatalf("ValidateM2Report(P2PHydrateVerifiedKeys < SeededKeys) = nil, want fail-closed error")
	}

	badTel := *report.HorizontalScale
	badTel.TelemetryValid = false
	if err := ValidateM2Report(&M2SuiteReport{Cells: []string{"M2-G3"}, HorizontalScale: &badTel}); err == nil {
		t.Fatalf("ValidateM2Report(TelemetryValid=false) = nil, want fail-closed error")
	}

	md := report.RenderMarkdown()
	if len(md) == 0 {
		t.Fatalf("RenderMarkdown returned empty string")
	}
}

func TestM2VerifyRangeContiguity_DetectsGapsAndOverlaps(t *testing.T) {
	validSingle := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: nil, EndKey: nil, RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}},
	}
	if err := VerifyRangeContiguity(validSingle); err != nil {
		t.Fatalf("VerifyRangeContiguity(validSingle) = %v, want nil", err)
	}

	validSplit := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: nil, EndKey: []byte("m"), RangeEpoch: 2, ConsensusEpoch: 1, Voters: []uint64{1}},
		{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 2, ConsensusEpoch: 1, Voters: []uint64{1}},
	}
	if err := VerifyRangeContiguity(validSplit); err != nil {
		t.Fatalf("VerifyRangeContiguity(validSplit) = %v, want nil", err)
	}

	gap := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: nil, EndKey: []byte("k"), RangeEpoch: 2, ConsensusEpoch: 1, Voters: []uint64{1}},
		{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 2, ConsensusEpoch: 1, Voters: []uint64{1}},
	}
	if err := VerifyRangeContiguity(gap); err == nil {
		t.Fatalf("VerifyRangeContiguity(gap) = nil, want error")
	}

	overlap := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: nil, EndKey: []byte("p"), RangeEpoch: 2, ConsensusEpoch: 1, Voters: []uint64{1}},
		{RangeID: 2, StartKey: []byte("m"), EndKey: nil, RangeEpoch: 2, ConsensusEpoch: 1, Voters: []uint64{1}},
	}
	if err := VerifyRangeContiguity(overlap); err == nil {
		t.Fatalf("VerifyRangeContiguity(overlap) = nil, want error")
	}

	nonZeroStart := []rangedir.RangeDescriptor{
		{RangeID: 1, StartKey: []byte("a"), EndKey: nil, RangeEpoch: 1, ConsensusEpoch: 1, Voters: []uint64{1}},
	}
	if err := VerifyRangeContiguity(nonZeroStart); err == nil {
		t.Fatalf("VerifyRangeContiguity(nonZeroStart) = nil, want error")
	}
}

func TestM2SplitGenOverlapAndPerWindowCommitGap(t *testing.T) {
	cases := []struct {
		name   string
		g0, g1 uint64
		want   bool
	}{
		{"before_split", 0, 0, false},
		{"between_splits", 2, 2, false},
		{"started_in_split", 1, 1, true},
		{"started_in_ended_after", 1, 2, true},
		{"started_before_ended_in", 0, 1, true},
		{"bridged_entire_sub_ms_split", 0, 2, true},
		{"bridged_multiple_splits", 2, 6, true},
	}
	for _, tc := range cases {
		if got := m2WriteOverlapsSplit(tc.g0, tc.g1); got != tc.want {
			t.Fatalf("%s: m2WriteOverlapsSplit(%d, %d) = %v, want %v", tc.name, tc.g0, tc.g1, got, tc.want)
		}
	}

	base := int64(1_000_000_000)
	ms := int64(time.Millisecond)
	windows := map[uint64][]int64{
		m2SplitWindowID(0, 2): {base + 1*ms, base + 4*ms},
		m2SplitWindowID(2, 4): {base + 80*ms, base + 82*ms},
	}
	gotGap := m2MaxCommitGapWithinWindows(windows)
	if gotGap < 2.9 || gotGap > 3.1 {
		t.Fatalf("m2MaxCommitGapWithinWindows = %.3f ms, want ~3.0 ms (must exclude 76 ms inter-window sleep)", gotGap)
	}
}

func TestM2Config_FailClosedOnPartialRemote(t *testing.T) {
	valid3 := []string{"http://192.168.0.111:24080", "http://192.168.0.185:24080", "http://192.168.0.171:24080"}
	validPprof3 := []string{"http://192.168.0.111:24060", "http://192.168.0.185:24060", "http://192.168.0.171:24060"}
	cases := []struct {
		name string
		cfg  M2Config
	}{
		{
			name: "empty_non_nil_remote",
			cfg:  M2Config{Cells: []string{"M2-G3"}, Remote: &M2RemoteCluster{}},
		},
		{
			name: "g3_only_two_hosts",
			cfg: M2Config{
				Cells: []string{"M2-G3"},
				Remote: &M2RemoteCluster{
					RangeHTTPAddrs:    valid3[:2],
					UnshardedHTTPAddr: "http://192.168.0.111:24081",
					PprofAddrs:        validPprof3,
				},
			},
		},
		{
			name: "g3_missing_unsharded_baseline",
			cfg: M2Config{
				Cells: []string{"M2-G3"},
				Remote: &M2RemoteCluster{
					RangeHTTPAddrs: valid3,
					PprofAddrs:     validPprof3,
				},
			},
		},
		{
			name: "g3_missing_pprof_addrs",
			cfg: M2Config{
				Cells: []string{"M2-G3"},
				Remote: &M2RemoteCluster{
					RangeHTTPAddrs:    valid3,
					UnshardedHTTPAddr: "http://192.168.0.111:24081",
				},
			},
		},
		{
			name: "g3_empty_pprof_entry",
			cfg: M2Config{
				Cells: []string{"M2-G3"},
				Remote: &M2RemoteCluster{
					RangeHTTPAddrs:    valid3,
					UnshardedHTTPAddr: "http://192.168.0.111:24081",
					PprofAddrs:        []string{validPprof3[0], "   ", validPprof3[2]},
				},
			},
		},
		{
			name: "g4_missing_s3_url",
			cfg: M2Config{
				Cells: []string{"M2-G4"},
				Remote: &M2RemoteCluster{
					SeedLeaderHTTPAddr:   "http://192.168.0.111:24080",
					SeedFollowerHTTPAddr: "http://192.168.0.185:24080",
					SeedJoinerHTTPAddr:   "http://192.168.0.171:24080",
				},
			},
		},
		{
			name: "g4_missing_joiner_addr",
			cfg: M2Config{
				Cells: []string{"M2-G4"},
				Remote: &M2RemoteCluster{
					SeedLeaderHTTPAddr:   "http://192.168.0.111:24080",
					SeedFollowerHTTPAddr: "http://192.168.0.185:24080",
					S3URL:                "http://192.168.0.185:24099",
				},
			},
		},
		{
			name: "unknown_cell",
			cfg:  M2Config{Cells: []string{"M2-G99"}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateM2Config(tc.cfg); err == nil {
				t.Fatalf("ValidateM2Config(%s) = nil, want fail-closed error", tc.name)
			}
			if _, err := RunM2Suite(context.Background(), tc.cfg); err == nil {
				t.Fatalf("RunM2Suite(%s) = nil, want fail-closed error", tc.name)
			}
		})
	}
}

func TestM2VerifyAllAcknowledgedKeys_NoStrideSampling(t *testing.T) {
	const totalKeys = 1200
	acked := make(map[string]string, totalKeys)
	for i := 0; i < totalKeys; i++ {
		acked[fmt.Sprintf("k/%06d", i)] = fmt.Sprintf("v-%06d", i)
	}

	var checked atomic.Int64
	hist := NewHistoryRecorder(totalKeys)
	lost := verifyAllM1AcknowledgedKeys(context.Background(), acked, 16, 10, hist, func(_ context.Context, key string) (string, bool, error) {
		checked.Add(1)
		if key == "k/000513" {
			return "", false, nil
		}
		return acked[key], true, nil
	})
	if checked.Load() != totalKeys {
		t.Fatalf("checked = %d keys, want 100%% (%d)", checked.Load(), totalKeys)
	}
	if lost != 1 {
		t.Fatalf("lost = %d, want 1", lost)
	}
}

func TestM2Median_PreservesNonMedianInvariants(t *testing.T) {
	// 1. M2-G1: non-median TelemetryValid=false & Porcupine fail must not be masked.
	okSplit := &M2SplitLatencyResult{
		SplitPauseLatency: M1LatencySummary{Count: 10, P99MS: 2.0},
		ContiguityChecks:  36,
		Linearizability:   LinearizabilityResult{Passed: true, PorcupineStatus: "ok"},
		TelemetryValid:    true,
		GatePassed:        true,
	}
	badSplit := *okSplit
	badSplit.SplitPauseLatency.P99MS = 1.0 // non-median!
	badSplit.TelemetryValid = false
	badSplit.Linearizability = LinearizabilityResult{Passed: false, PorcupineStatus: "illegal"}
	badSplit.GatePassed = false
	highSplit := *okSplit
	highSplit.SplitPauseLatency.P99MS = 3.0
	medSplit := medianM2SplitLatency([]*M2SplitLatencyResult{&badSplit, okSplit, &highSplit})
	if medSplit.TelemetryValid || medSplit.GatePassed || medSplit.Linearizability.Passed {
		t.Fatalf("medianM2SplitLatency masked non-median failure: %+v", medSplit)
	}

	// 2. M2-G2: non-median RSS ceiling breach, ContiguityOK=false, and negative FDs must propagate.
	okDens := &M2Density2kResult{
		MountedRanges:     2000,
		ContiguityOK:      true,
		IncrementalRSSMiB: 50.0,
		FinalOpenFDs:      20,
		TelemetryValid:    true,
		GatePassed:        true,
	}
	badDens := *okDens
	badDens.IncrementalRSSMiB = 600.0 // > 512 MiB non-median outlier
	badDens.ContiguityOK = false
	badDens.FinalOpenFDs = -1
	badDens.TelemetryValid = false
	badDens.GatePassed = false
	lowDens := *okDens
	lowDens.IncrementalRSSMiB = 40.0
	medDens := medianM2Density2k([]*M2Density2kResult{&lowDens, okDens, &badDens})
	if medDens.TelemetryValid || medDens.ContiguityOK || medDens.GatePassed ||
		medDens.IncrementalRSSMiB <= m2Gate2MaxIncrementalRSSMiB || medDens.FinalOpenFDs >= 0 {
		t.Fatalf("medianM2Density2k masked non-median failure: %+v", medDens)
	}

	// 3. M2-G3: non-median zero latency count & TelemetryValid=false must propagate.
	okScale := &M2HorizontalScaleResult{
		UnshardedWriteOpsPerSec: 1000,
		ShardedWriteOpsPerSec:   2500,
		UnshardedWriteLatency:   M1LatencySummary{Count: 100},
		ShardedWriteLatency:     M1LatencySummary{Count: 250},
		ScaleFactor:             2.5,
		TelemetryValid:          true,
		GatePassed:              true,
	}
	badScale := *okScale
	badScale.ScaleFactor = 2.0
	badScale.ShardedWriteLatency.Count = 0
	badScale.TelemetryValid = false
	badScale.GatePassed = false
	highScale := *okScale
	highScale.ScaleFactor = 2.8
	medScale := medianM2HorizontalScale([]*M2HorizontalScaleResult{&badScale, okScale, &highScale})
	if medScale.TelemetryValid || medScale.GatePassed || medScale.ShardedWriteLatency.Count != 0 {
		t.Fatalf("medianM2HorizontalScale masked non-median failure: %+v", medScale)
	}

	// 4. M2-G4: non-median P2P verification loss & non-objstore source must propagate.
	okSeed := &M2OffLeaderSeedResult{
		SeededKeys:                 100,
		S3HydrateSource:            "objstore",
		S3HydrateVerifiedKeys:      100,
		P2PHydrateVerifiedKeys:     100,
		BaselineLeaderWriteLatency: M1LatencySummary{Count: 50},
		S3LeaderWriteLatency:       M1LatencySummary{Count: 50},
		P2PLeaderWriteLatency:      M1LatencySummary{Count: 50},
		LeaderP99DeltaPct:          0.5,
		TelemetryValid:             true,
		GatePassed:                 true,
	}
	badSeed := *okSeed
	badSeed.LeaderP99DeltaPct = -1.0
	badSeed.S3HydrateSource = "p2p"
	badSeed.P2PHydrateVerifiedKeys = 99
	badSeed.TelemetryValid = false
	badSeed.GatePassed = false
	highSeed := *okSeed
	highSeed.LeaderP99DeltaPct = 1.0
	medSeed := medianM2OffLeaderSeed([]*M2OffLeaderSeedResult{&badSeed, okSeed, &highSeed})
	if medSeed.TelemetryValid || medSeed.GatePassed || medSeed.S3HydrateSource == "objstore" || medSeed.P2PHydrateVerifiedKeys != 99 {
		t.Fatalf("medianM2OffLeaderSeed masked non-median failure: %+v", medSeed)
	}
}

func TestM2RunNonce_AndScopedCellValidation(t *testing.T) {
	seen := make(map[string]struct{}, 32)
	for i := 0; i < 32; i++ {
		n := m2RunNonce()
		if n == "" {
			t.Fatal("m2RunNonce returned empty string")
		}
		if _, dup := seen[n]; dup {
			t.Fatalf("duplicate m2RunNonce %q", n)
		}
		seen[n] = struct{}{}
	}

	// Direct cell call with only M2-G3 remote fields must pass M2-G3 validation
	// (even if cfg.Cells is empty) and fail closed on M2-G4 validation.
	g3OnlyCfg := M2Config{
		Remote: &M2RemoteCluster{
			RangeHTTPAddrs:    []string{"http://h1:1", "http://h2:1", "http://h3:1"},
			UnshardedHTTPAddr: "http://h1:1",
			PprofAddrs:        []string{"http://h1:2", "http://h2:2", "http://h3:2"},
		},
	}
	if err := validateM2ConfigForCell(g3OnlyCfg, "M2-G3"); err != nil {
		t.Fatalf("validateM2ConfigForCell(M2-G3) = %v, want nil", err)
	}
	if err := validateM2ConfigForCell(g3OnlyCfg, "M2-G4"); err == nil {
		t.Fatalf("validateM2ConfigForCell(M2-G4) = nil, want fail-closed error")
	}
}

func TestM2ValidateReport_RejectsG2WriteErrors(t *testing.T) {
	rep := &M2SuiteReport{
		Cells: []string{"M2-G2"},
		Density2k: &M2Density2kResult{
			MountedRanges:     2000,
			ContiguityOK:      true,
			FinalOpenFDs:      19,
			IncrementalRSSMiB: 42.0,
			WriteErrors:       1,
			TelemetryValid:    true,
			GatePassed:        false,
		},
	}
	if err := ValidateM2Report(rep); err == nil {
		t.Fatalf("ValidateM2Report accepted M2-G2 with WriteErrors=1, want error")
	}
}

func TestM2SplitKeySpace_NoWrapAndFailClosed(t *testing.T) {
	// Default 128 MiB fits cleanly inside 1,000,000 default keyspace.
	n, kmax, stride, err := m2SplitKeySpace(128<<20, 1280)
	if err != nil {
		t.Fatalf("m2SplitKeySpace(128MiB) error = %v", err)
	}
	if kmax != m2DefaultSplitKeySpaceMax || (n-1)*stride >= kmax {
		t.Fatalf("128MiB keyspace invalid: n=%d kmax=%d stride=%d", n, kmax, stride)
	}

	// Large 2 GiB dataset (> 1,000,000 keys) must expand keySpaceMax without modulo wrap.
	n2, kmax2, stride2, err := m2SplitKeySpace(2<<30, 1280)
	if err != nil {
		t.Fatalf("m2SplitKeySpace(2GiB) error = %v", err)
	}
	if n2 <= m2DefaultSplitKeySpaceMax || kmax2 < n2 || stride2 != 1 || (n2-1)*stride2 >= kmax2 {
		t.Fatalf("2GiB keyspace wrapped or invalid: n=%d kmax=%d stride=%d", n2, kmax2, stride2)
	}

	// Oversized 200 GiB dataset (> 8-digit max keyspace) must fail closed.
	if _, _, _, err := m2SplitKeySpace(200<<30, 1280); err == nil {
		t.Fatalf("m2SplitKeySpace(200GiB) = nil, want fail-closed error")
	}
}

func TestM2RemoteG3Topology_RejectsDuplicateNodesOrOverlappingRanges(t *testing.T) {
	valid := []M2NodeStats{
		{NodeID: 1, PrimaryRangeIDs: []uint64{1, 4}, UnshardedRangeID: 9001},
		{NodeID: 2, PrimaryRangeIDs: []uint64{2, 5}},
		{NodeID: 3, PrimaryRangeIDs: []uint64{3, 6}},
	}
	perHost, _, total, unsharded, err := validateM2RemoteG3Topology(valid)
	if err != nil {
		t.Fatalf("valid topology rejected: %v", err)
	}
	if total != 6 || unsharded != 9001 || perHost[0] != 2 || perHost[1] != 2 || perHost[2] != 2 {
		t.Fatalf("unexpected topology summary: total=%d unsharded=%d perHost=%v", total, unsharded, perHost)
	}

	dupNode := []M2NodeStats{
		{NodeID: 1, PrimaryRangeIDs: []uint64{1, 4}},
		{NodeID: 1, PrimaryRangeIDs: []uint64{2, 5}},
		{NodeID: 3, PrimaryRangeIDs: []uint64{3, 6}},
	}
	if _, _, _, _, err := validateM2RemoteG3Topology(dupNode); err == nil {
		t.Fatalf("duplicate NodeID accepted, want fail-closed error")
	}

	overlapRange := []M2NodeStats{
		{NodeID: 1, PrimaryRangeIDs: []uint64{1, 4}},
		{NodeID: 2, PrimaryRangeIDs: []uint64{4, 5}},
		{NodeID: 3, PrimaryRangeIDs: []uint64{3, 6}},
	}
	if _, _, _, _, err := validateM2RemoteG3Topology(overlapRange); err == nil {
		t.Fatalf("overlapping PrimaryRangeID accepted, want fail-closed error")
	}
}
