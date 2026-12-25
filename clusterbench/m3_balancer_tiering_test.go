package clusterbench

import (
	"context"
	"encoding/binary"
	"os"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestM3Cells_OscillationDetectorAndReclamationAssertion(t *testing.T) {
	// 1. Strict oscillation detector: non-oscillating moves pass; back-and-forth
	//    lease ping-ponging, replica ping-ponging, and multi-hop cycles fail.
	det := NewM3OscillationDetector()
	if osc, _ := det.RecordMove(M3MoveRecord{
		Cycle:       1,
		RangeID:     "range-1",
		Action:      "transfer_lease",
		FromNodeID:  "n1",
		ToNodeID:    "n2",
		SteadyState: false,
	}); osc {
		t.Fatalf("first move r1 n1->n2 unexpectedly flagged as oscillation")
	}
	if osc, _ := det.RecordMove(M3MoveRecord{
		Cycle:       2,
		RangeID:     "range-2",
		Action:      "move_replica",
		FromNodeID:  "n1",
		ToNodeID:    "n4",
		SteadyState: false,
	}); osc {
		t.Fatalf("disjoint move r2 n1->n4 unexpectedly flagged as oscillation")
	}
	if det.Oscillations() != 0 {
		t.Fatalf("expected 0 oscillations before ping-pong, got %d (%v)", det.Oscillations(), det.Reasons())
	}

	// Back-and-forth lease ping-pong: n1 -> n2 -> n1 MUST be caught!
	if osc, reason := det.RecordMove(M3MoveRecord{
		Cycle:       3,
		RangeID:     "range-1",
		Action:      "transfer_lease",
		FromNodeID:  "n2",
		ToNodeID:    "n1",
		SteadyState: true,
	}); !osc || reason == "" {
		t.Fatalf("expected back-and-forth lease ping-pong n1->n2->n1 to be caught as oscillation")
	}

	// Back-and-forth replica ping-pong: n1 -> n4 -> n1 MUST be caught!
	if osc, reason := det.RecordMove(M3MoveRecord{
		Cycle:       4,
		RangeID:     "range-2",
		Action:      "move_replica",
		FromNodeID:  "n4",
		ToNodeID:    "n1",
		SteadyState: true,
	}); !osc || reason == "" {
		t.Fatalf("expected back-and-forth replica ping-pong n1->n4->n1 to be caught as oscillation")
	}

	// 3-node cycle ping-pong: n1 -> n2 -> n3 -> n1 MUST be caught!
	if osc, _ := det.RecordMove(M3MoveRecord{
		Cycle:      1,
		RangeID:    "range-3",
		Action:     "transfer_lease",
		FromNodeID: "n1",
		ToNodeID:   "n2",
	}); osc {
		t.Fatalf("range-3 step 1 unexpectedly flagged")
	}
	if osc, _ := det.RecordMove(M3MoveRecord{
		Cycle:      2,
		RangeID:    "range-3",
		Action:     "transfer_lease",
		FromNodeID: "n2",
		ToNodeID:   "n3",
	}); osc {
		t.Fatalf("range-3 step 2 unexpectedly flagged")
	}
	if osc, reason := det.RecordMove(M3MoveRecord{
		Cycle:      3,
		RangeID:    "range-3",
		Action:     "transfer_lease",
		FromNodeID: "n3",
		ToNodeID:   "n1",
	}); !osc || reason == "" {
		t.Fatalf("expected 3-node cycle n1->n2->n3->n1 to be caught as oscillation")
	}
	if det.Oscillations() != 3 {
		t.Fatalf("Oscillations = %d, want 3 (reasons=%v)", det.Oscillations(), det.Reasons())
	}

	// 2. Live end-to-end smoke execution across all 4 M3 gates (M3-G1..M3-G4),
	//    verifying Porcupine linearizability across 3->5 scale-out + simultaneous
	//    Hot<->Cold tiering, real NVMe byte reclamation, and pprof capture.
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	pprofDir := filepath.Join(t.TempDir(), "pprof")
	report, err := RunM3Suite(ctx, M3Config{
		Cells:               []string{"M3-G1", "M3-G2", "M3-G3", "M3-G4"},
		Scale:               ScaleSmoke,
		Concurrency:         24,
		Duration:            600 * time.Millisecond,
		FSync:               false,
		PprofDir:            pprofDir,
		ReclaimDatasetBytes: 8 << 20, // 8 MiB incompressible smoke dataset
		SoakCycles:          6,
		S3PutLatency:        4 * time.Millisecond,
		S3GetLatency:        2 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("RunM3Suite: %v", err)
	}
	if report == nil {
		t.Fatalf("RunM3Suite returned nil report")
	}
	t.Logf("\n%s", report.RenderMarkdown())

	// Gate M3-G1: Zipfian hotspot mitigation via Fast Lease Loop with 0 replica copies.
	if report.ZipfHotspot == nil {
		t.Fatalf("missing M3-G1 ZipfHotspot result")
	}
	g1 := report.ZipfHotspot
	if g1.LeaseTransfers <= 0 {
		t.Fatalf("M3-G1 LeaseTransfers = %d, want > 0", g1.LeaseTransfers)
	}
	if g1.ReplicaBytesCopied != 0 || g1.StreamsServed != 0 {
		t.Fatalf("M3-G1 must execute 0 replica byte copies, got bytes=%d streams=%d",
			g1.ReplicaBytesCopied, g1.StreamsServed)
	}
	if g1.OscillationMoves != 0 {
		t.Fatalf("M3-G1 OscillationMoves = %d, want 0", g1.OscillationMoves)
	}
	if g1.BeforeLatency.Count <= 0 || g1.AfterLatency.Count <= 0 {
		t.Fatalf("M3-G1 missing latency samples before=%d after=%d", g1.BeforeLatency.Count, g1.AfterLatency.Count)
	}
	if g1.Errors != 0 || g1.LostWrites != 0 {
		t.Fatalf("M3-G1 errors=%d lost=%d, want 0/0", g1.Errors, g1.LostWrites)
	}

	// Gate M3-G2: 3->5 scale-out convergence + zero oscillation soak + Porcupine
	// linearizability across simultaneous Hot<->Cold tiering.
	if report.ScaleOut == nil {
		t.Fatalf("missing M3-G2 ScaleOut result")
	}
	g2 := report.ScaleOut
	if g2.InitialNodes != 3 || g2.FinalNodes != 5 {
		t.Fatalf("M3-G2 nodes %d->%d, want 3->5", g2.InitialNodes, g2.FinalNodes)
	}
	if g2.ReplicaMoves <= 0 {
		t.Fatalf("M3-G2 ReplicaMoves = %d, want > 0", g2.ReplicaMoves)
	}
	if g2.StreamsServed == 0 {
		t.Fatalf("M3-G2 StreamsServed = %d, want > 0 (execMoveReplica must wire StreamsServed)", g2.StreamsServed)
	}
	if g2.SoakLiveQPSMaxSkewPct <= 0 || g2.SoakWallSeconds <= 0 {
		t.Fatalf("M3-G2 live QPS soak telemetry missing: live_skew=%.4f%% wall=%.4fs",
			g2.SoakLiveQPSMaxSkewPct, g2.SoakWallSeconds)
	}
	if g2.PostByteSkewPct >= m3Gate2MaxSkewPct || g2.PostQPSSkewPct >= m3Gate2MaxSkewPct {
		t.Fatalf("M3-G2 post skew bytes=%.2f%% qps=%.2f%%, want both < %.1f%%",
			g2.PostByteSkewPct, g2.PostQPSSkewPct, m3Gate2MaxSkewPct)
	}
	if g2.OscillationMoves != 0 || g2.SteadyStateSoakMoves != 0 {
		t.Fatalf("M3-G2 oscillation=%d steady_soak_moves=%d, want 0/0",
			g2.OscillationMoves, g2.SteadyStateSoakMoves)
	}
	if g2.HotColdRoundTrips < 1 {
		t.Fatalf("M3-G2 HotColdRoundTrips = %d, want >= 1 (simultaneous Hot<->Cold tiering)", g2.HotColdRoundTrips)
	}
	if g2.ColdPhaseReads < 1 || g2.ColdPhaseWrites < 1 {
		t.Fatalf("M3-G2 cold-phase reads=%d writes=%d, want >= 1 each before promotion",
			g2.ColdPhaseReads, g2.ColdPhaseWrites)
	}
	if g2.Errors != 0 || g2.LostWrites != 0 {
		t.Fatalf("M3-G2 errors=%d lost=%d, want 0/0", g2.Errors, g2.LostWrites)
	}
	if !g2.Linearizability.Passed || g2.Linearizability.PorcupineStatus != "ok" {
		t.Fatalf("M3-G2 Porcupine linearizability failed: %+v", g2.Linearizability)
	}

	// Gates M3-G3 & M3-G4: Lazy cold mount (<75ms, 0 /objects/ GETs on mount),
	// NodeColdCache warm hit rate & speedup, and real >=85% NVMe reclamation.
	if report.ColdTiering == nil {
		t.Fatalf("missing M3-G3/M3-G4 ColdTiering result")
	}
	g34 := report.ColdTiering
	if g34.DemotedRanges <= 0 || g34.MountFullObjectGets != 0 {
		t.Fatalf("M3-G3 demoted=%d mount_full_object_gets=%d, want >0 and 0",
			g34.DemotedRanges, g34.MountFullObjectGets)
	}
	if g34.MountFirstReadLatency.Count <= 0 {
		t.Fatalf("M3-G3 mount+first-read count=%d, want >0", g34.MountFirstReadLatency.Count)
	}
	// Under -race instrumentation on 2-vCPU CI runners, OpenHybridSnapshot CPU
	// overhead is ~3-5x+ higher than production pure-Go binaries; enforce
	// race-aware smoke headroom here while bare-metal GateM3G3Passed enforces
	// the strict <75ms target.
	maxMountFirstReadP99MS := 250.0
	if raceDetectorEnabled {
		maxMountFirstReadP99MS = 600.0
	}
	if g34.MountFirstReadLatency.P99MS >= maxMountFirstReadP99MS {
		t.Fatalf("M3-G3 mount+first-read p99=%.2fms, want < %.0fms (race=%v)", g34.MountFirstReadLatency.P99MS, maxMountFirstReadP99MS, raceDetectorEnabled)
	}
	if g34.ColdMissRangeGets <= 0 || g34.WarmCacheHits <= 0 || g34.WarmHitRatePct <= 50.0 {
		t.Fatalf("M3-G3 NodeColdCache telemetry invalid: rangeGets=%d warmHits=%d hitRate=%.1f%%",
			g34.ColdMissRangeGets, g34.WarmCacheHits, g34.WarmHitRatePct)
	}
	if g34.BeforeDiskAllocatedBytes <= 0 || g34.AfterDiskAllocatedBytes >= g34.BeforeDiskAllocatedBytes {
		t.Fatalf("M3-G4 disk bytes did not shrink: before=%d after=%d",
			g34.BeforeDiskAllocatedBytes, g34.AfterDiskAllocatedBytes)
	}
	if g34.ReclaimedPctOfDemoted < m3Gate4MinReclaimPct {
		t.Fatalf("M3-G4 ReclaimedPctOfDemoted = %.2f%%, want >= %.1f%% (before=%d after=%d)",
			g34.ReclaimedPctOfDemoted, m3Gate4MinReclaimPct, g34.BeforeDiskAllocatedBytes, g34.AfterDiskAllocatedBytes)
	}
	if g34.ColdKeysRemainingInSharedDB != 0 {
		t.Fatalf("M3-G4 ColdKeysRemainingInSharedDB = %d, want 0", g34.ColdKeysRemainingInSharedDB)
	}
	if g34.VerifiedHotKeys != g34.ExpectedHotKeys || g34.VerifiedColdKeys != g34.ExpectedColdKeys || g34.ExpectedColdKeys == 0 {
		t.Fatalf("M3-G4 key verification mismatch: hot=%d/%d cold=%d/%d",
			g34.VerifiedHotKeys, g34.ExpectedHotKeys, g34.VerifiedColdKeys, g34.ExpectedColdKeys)
	}
	if g34.ConcurrentHotErrors != 0 || g34.ConcurrentColdErrors != 0 {
		t.Fatalf("M3-G4 concurrent hot/cold errors=%d/%d, want 0/0",
			g34.ConcurrentHotErrors, g34.ConcurrentColdErrors)
	}
	if g34.MaintConcurrentHotLatency.Count <= 0 {
		t.Fatalf("M3-G4 MaintConcurrentHotLatency.Count = %d, want > 0 (hot OLTP must run during post-demotion maintenance)",
			g34.MaintConcurrentHotLatency.Count)
	}

	// Verify pprof capture emitted all 5 profile artifacts.
	for _, fname := range []string{"cpu.pprof", "alloc_space.pprof", "alloc_objects.pprof", "mutex.pprof", "block.pprof"} {
		p := filepath.Join(pprofDir, fname)
		info, statErr := os.Stat(p)
		if statErr != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty pprof artifact %q, err=%v", p, statErr)
		}
	}

	// 3. Fail-closed ValidateM3Report checks: oscillation, replica copy on G1,
	//    un-reclaimed disk bytes on G4, full /objects/ GET on mount, Porcupine failure.
	if err := ValidateM3Report(nil); err == nil {
		t.Fatalf("ValidateM3Report(nil) = nil, want error")
	}
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G1"}}); err == nil {
		t.Fatalf("ValidateM3Report(missing M3-G1) = nil, want error")
	}

	badG1Copy := *g1
	badG1Copy.ReplicaBytesCopied = 4096
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G1"}, ZipfHotspot: &badG1Copy}); err == nil {
		t.Fatalf("ValidateM3Report(M3-G1 ReplicaBytesCopied=4096) = nil, want error")
	}

	badG2Osc := *g2
	badG2Osc.OscillationMoves = 1
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G2"}, ScaleOut: &badG2Osc}); err == nil {
		t.Fatalf("ValidateM3Report(M3-G2 OscillationMoves=1) = nil, want error")
	}

	badG2Porcupine := *g2
	badG2Porcupine.Linearizability.Passed = false
	badG2Porcupine.Linearizability.PorcupineStatus = "illegal"
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G2"}, ScaleOut: &badG2Porcupine}); err == nil {
		t.Fatalf("ValidateM3Report(M3-G2 Porcupine illegal) = nil, want error")
	}

	badG2Cold := *g2
	badG2Cold.ColdPhaseWrites = 0
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G2"}, ScaleOut: &badG2Cold}); err == nil {
		t.Fatalf("ValidateM3Report(M3-G2 ColdPhaseWrites=0) = nil, want error")
	}

	badG3FullGet := *g34
	badG3FullGet.MountFullObjectGets = 1
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G3"}, ColdTiering: &badG3FullGet}); err == nil {
		t.Fatalf("ValidateM3Report(M3-G3 MountFullObjectGets=1) = nil, want error")
	}

	badG4Unreclaimed := *g34
	badG4Unreclaimed.AfterDiskAllocatedBytes = badG4Unreclaimed.BeforeDiskAllocatedBytes
	badG4Unreclaimed.ReclaimedDiskAllocatedBytes = 0
	badG4Unreclaimed.ReclaimedPctOfDemoted = 0
	badG4Unreclaimed.GateM3G4Passed = false
	if err := ValidateM3Report(&M3SuiteReport{Cells: []string{"M3-G4"}, ColdTiering: &badG4Unreclaimed}); err == nil {
		t.Fatalf("ValidateM3Report(M3-G4 un-reclaimed disk bytes) = nil, want error")
	}

	// 4. Non-median failure & safety invariant propagation in medianM3*.
	goodG1 := *g1
	goodG1.GatePassed = true
	goodG1.LatencyReductionFactor = 3.2
	failG1 := *g1
	failG1.GatePassed = false
	failG1.LatencyReductionFactor = 4.0
	failG1.ReplicaBytesCopied = 65536
	failG1.OscillationMoves = 2
	medG1 := medianM3ZipfHotspot([]*M3ZipfHotspotResult{&goodG1, &failG1, &goodG1})
	if medG1.GatePassed || medG1.ReplicaBytesCopied != 65536 || medG1.OscillationMoves != 2 {
		t.Fatalf("medianM3ZipfHotspot dropped non-median failure/invariant: %+v", medG1)
	}

	goodG2 := *g2
	goodG2.GatePassed = true
	goodG2.PostByteSkewPct = 2.0
	failG2 := *g2
	failG2.GatePassed = false
	failG2.PostByteSkewPct = 0.5 // better skew, but illegal Porcupine + oscillation!
	failG2.OscillationMoves = 1
	failG2.SteadyStateSoakMoves = 2
	failG2.Linearizability = LinearizabilityResult{Passed: false, PorcupineStatus: "illegal"}
	medG2 := medianM3ScaleOut([]*M3ScaleOutResult{&goodG2, &failG2, &goodG2})
	if medG2.GatePassed || medG2.OscillationMoves != 1 || medG2.SteadyStateSoakMoves != 2 || medG2.Linearizability.Passed {
		t.Fatalf("medianM3ScaleOut dropped non-median failure/invariant: %+v", medG2)
	}

	goodG34 := *g34
	goodG34.GateM3G3Passed = true
	goodG34.GateM3G4Passed = true
	goodG34.ReclaimedPctOfDemoted = 92.0
	goodG34A := goodG34
	goodG34A.ExpectedHotKeys = 1087
	goodG34A.VerifiedHotKeys = 1087
	goodG34B := goodG34
	goodG34B.ExpectedHotKeys = 1091
	goodG34B.VerifiedHotKeys = 1091
	goodG34C := goodG34
	goodG34C.ExpectedHotKeys = 1105
	goodG34C.VerifiedHotKeys = 1105
	medAllOK := medianM3ColdTieringReclaim([]*M3ColdTieringReclaimResult{&goodG34A, &goodG34B, &goodG34C})
	if !medAllOK.GateM3G4Passed || medAllOK.VerifiedHotKeys != medAllOK.ExpectedHotKeys {
		t.Fatalf("medianM3ColdTieringReclaim falsely created hot key mismatch across variable-count 100%%-verified repeats: %d/%d",
			medAllOK.VerifiedHotKeys, medAllOK.ExpectedHotKeys)
	}
	failG34 := *g34
	failG34.GateM3G3Passed = false
	failG34.GateM3G4Passed = false
	failG34.ReclaimedPctOfDemoted = 99.0 // higher nominal reclaim, but full GET + leftover keys + 1 lost hot key!
	failG34.MountFullObjectGets = 3
	failG34.ColdKeysRemainingInSharedDB = 5
	failG34.ExpectedHotKeys = 1091
	failG34.VerifiedHotKeys = 1090
	medG34 := medianM3ColdTieringReclaim([]*M3ColdTieringReclaimResult{&goodG34, &failG34, &goodG34})
	if medG34.GateM3G3Passed || medG34.GateM3G4Passed || medG34.MountFullObjectGets != 3 || medG34.ColdKeysRemainingInSharedDB != 5 || medG34.VerifiedHotKeys == medG34.ExpectedHotKeys {
		t.Fatalf("medianM3ColdTieringReclaim dropped non-median failure/invariant: %+v", medG34)
	}
}

func TestValidateM3Config_RejectsNegativeFields(t *testing.T) {
	cases := []struct {
		name string
		cfg  M3Config
	}{
		{name: "Repeats", cfg: M3Config{Repeats: -1}},
		{name: "Concurrency", cfg: M3Config{Concurrency: -1}},
		{name: "Duration", cfg: M3Config{Duration: -time.Millisecond}},
		{name: "FastLoopCadence", cfg: M3Config{FastLoopCadence: -time.Second}},
		{name: "SlowLoopCadence", cfg: M3Config{SlowLoopCadence: -time.Second}},
		{name: "HotspotRanges", cfg: M3Config{HotspotRanges: -3}},
		{name: "ScaleOutRanges", cfg: M3Config{ScaleOutRanges: -15}},
		{name: "TieringRanges", cfg: M3Config{TieringRanges: -10}},
		{name: "ReclaimDatasetBytes", cfg: M3Config{ReclaimDatasetBytes: -1024}},
		{name: "SoakCycles", cfg: M3Config{SoakCycles: -1}},
		{name: "S3PutLatency", cfg: M3Config{S3PutLatency: -time.Millisecond}},
		{name: "S3GetLatency", cfg: M3Config{S3GetLatency: -time.Millisecond}},
		{name: "HotspotRangesOverPrefixBound", cfg: M3Config{HotspotRanges: 1000}},
		{name: "ScaleOutRangesOverPrefixBound991", cfg: M3Config{ScaleOutRanges: 991}},
		{name: "ScaleOutRangesOverPrefixBound999", cfg: M3Config{ScaleOutRanges: 999}},
		{name: "TieringRangesOverPrefixBound", cfg: M3Config{TieringRanges: 1000}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateM3Config(tc.cfg); err == nil {
				t.Fatalf("ValidateM3Config(%s) = nil, want error", tc.name)
			}
			// RunM3Suite MUST reject negative values BEFORE applying zero-value defaults.
			if rep, err := RunM3Suite(context.Background(), tc.cfg); err == nil || rep != nil {
				t.Fatalf("RunM3Suite(%s) = (%v, %v), want (nil, error)", tc.name, rep, err)
			}
		})
	}
	// Zero-value and max valid prefix-bound configs must pass validation cleanly.
	if err := ValidateM3Config(M3Config{}); err != nil {
		t.Fatalf("ValidateM3Config(zero) = %v, want nil", err)
	}
	if err := ValidateM3Config(M3Config{HotspotRanges: 999, ScaleOutRanges: 990, TieringRanges: 999}); err != nil {
		t.Fatalf("ValidateM3Config(max valid range bounds) = %v, want nil", err)
	}
}

func TestM3AppliedWatermarkFromAppendResult_IdempotentRetryDoesNotClobberNewerWrite(t *testing.T) {
	// Simulate an original PUT committed at (epoch=1, index=280), followed by a
	// newer PUT on the same key at (epoch=1, index=285), followed by an
	// idempotent retry of the older PUT that hits StateApplier's dedup cache at
	// a higher Raft log index (epoch=1, index=287) with the cached 16-byte
	// original apply watermark in Response.
	var origResp [16]byte
	binary.BigEndian.PutUint64(origResp[0:8], 1)
	binary.BigEndian.PutUint64(origResp[8:16], 280)

	dupRetry := virtuallog.AppendResult{
		Watermark: replication.Watermark{Epoch: 1, Index: 287},
		Response:  origResp[:],
		Duplicate: true,
	}
	ep, idx, ok := m3AppliedWatermarkFromAppendResult(dupRetry)
	if !ok || ep != 1 || idx != 280 {
		t.Fatalf("m3AppliedWatermarkFromAppendResult(dupRetry) = (%d, %d, %v), want (1, 280, true)", ep, idx, ok)
	}

	// Duplicate without cached original watermark must not claim the higher dedup index.
	dupNoResp := virtuallog.AppendResult{
		Watermark: replication.Watermark{Epoch: 1, Index: 287},
		Duplicate: true,
	}
	if _, _, ok := m3AppliedWatermarkFromAppendResult(dupNoResp); ok {
		t.Fatalf("m3AppliedWatermarkFromAppendResult(dupNoResp) unexpectedly returned ok=true")
	}

	// Non-duplicate without response falls back to Watermark directly.
	fresh := virtuallog.AppendResult{
		Watermark: replication.Watermark{Epoch: 2, Index: 12},
	}
	ep, idx, ok = m3AppliedWatermarkFromAppendResult(fresh)
	if !ok || ep != 2 || idx != 12 {
		t.Fatalf("m3AppliedWatermarkFromAppendResult(fresh) = (%d, %d, %v), want (2, 12, true)", ep, idx, ok)
	}
}
