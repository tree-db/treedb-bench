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
		t.Fatalf("M2-G4 verified keys = %d / %d, want 100%% verified",
			report.OffLeaderSeed.S3HydrateVerifiedKeys, report.OffLeaderSeed.SeededKeys)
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
