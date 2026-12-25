package clusterbench

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestValidateM6Config_RejectsInvalidFields(t *testing.T) {
	if err := ValidateM6Config(M6Config{}); err != nil {
		t.Fatalf("ValidateM6Config(empty) = %v, want nil", err)
	}
	if err := ValidateM6Config(M6Config{
		Cells:                  []string{"M6-G1", "M6-G2", "M6-G3"},
		Scale:                  ScaleSmoke,
		Concurrency:            4,
		Duration:               500 * time.Millisecond,
		Repeats:                1,
		WANRTT:                 150 * time.Millisecond,
		SameKeyWritesPerRegion: 64,
		InboundMutations:       2000,
		InboundBatchSize:       128,
		ConvergenceSeeds:       25,
		MerkleKeys:             2000,
		MerkleDivergedOps:      500,
		Seed:                   42,
	}); err != nil {
		t.Fatalf("ValidateM6Config(valid) = %v, want nil", err)
	}

	cases := []struct {
		name string
		cfg  M6Config
	}{
		{"unknown_cell", M6Config{Cells: []string{"M6-G99"}}},
		{"neg_repeats", M6Config{Repeats: -1}},
		{"neg_concurrency", M6Config{Concurrency: -1}},
		{"neg_duration", M6Config{Duration: -time.Millisecond}},
		{"neg_wan_rtt", M6Config{WANRTT: -time.Millisecond}},
		{"neg_same_key_writes", M6Config{SameKeyWritesPerRegion: -1}},
		{"neg_inbound_mutations", M6Config{InboundMutations: -1}},
		{"neg_inbound_batch_size", M6Config{InboundBatchSize: -1}},
		{"neg_convergence_seeds", M6Config{ConvergenceSeeds: -1}},
		{"neg_merkle_keys", M6Config{MerkleKeys: -1}},
		{"neg_merkle_diverged_ops", M6Config{MerkleDivergedOps: -1}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateM6Config(tc.cfg); err == nil {
				t.Fatalf("ValidateM6Config(%s) = nil, want error", tc.name)
			}
		})
	}

	// Cancelled context MUST fail closed and never return Passed=true.
	cctx, ccancel := context.WithCancel(context.Background())
	ccancel()
	if rep, err := RunM6Suite(cctx, M6Config{Cells: []string{"M6-G1"}, Scale: ScaleSmoke}); err == nil || (rep != nil && rep.Passed) {
		t.Fatalf("RunM6Suite(cancelled) = (passed=%v, err=%v), want non-nil error and Passed=false", rep != nil && rep.Passed, err)
	}
}

func TestM6Cells_BitIdenticalThreeRegionConvergenceCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	tmp := t.TempDir()
	outJSON := filepath.Join(tmp, "m6-report.json")
	outMD := filepath.Join(tmp, "m6-report.md")

	cfg := M6Config{
		Cells:                  []string{"M6-G1", "M6-G2", "M6-G3"},
		Scale:                  ScaleSmoke,
		FSync:                  false,
		Repeats:                1,
		WANRTT:                 150 * time.Millisecond,
		SameKeyWritesPerRegion: 64,
		InboundMutations:       4000,
		InboundBatchSize:       128,
		ConvergenceSeeds:       25,
		MerkleKeys:             2000,
		MerkleDivergedOps:      500,
		Seed:                   42,
	}

	rep, err := RunM6Suite(ctx, cfg)
	if err != nil {
		t.Fatalf("RunM6Suite(smoke): %v", err)
	}
	if err := ValidateM6Report(rep); err != nil {
		t.Fatalf("ValidateM6Report: %v", err)
	}

	// Gate M6-G1: 3-region active-active local same-key commit + bit-identical SHA-256 convergence.
	g1 := rep.SameKeyActiveActive
	if g1 == nil {
		t.Fatalf("missing M6-G1 SameKeyActiveActive result")
	}
	if !g1.GuardrailsVerified {
		t.Fatalf("M6-G1 GuardrailsVerified=false, want true")
	}
	if !g1.BitIdenticalConverged {
		t.Fatalf("M6-G1 BitIdenticalConverged=false: us=%s eu=%s ap=%s", g1.DigestUS, g1.DigestEU, g1.DigestAP)
	}
	if g1.DigestUS == "" || g1.DigestUS != g1.DigestEU || g1.DigestUS != g1.DigestAP {
		t.Fatalf("M6-G1 shipper SHA-256 digests diverged: us=%q eu=%q ap=%q", g1.DigestUS, g1.DigestEU, g1.DigestAP)
	}
	if g1.DBDigestUS == "" || g1.DBDigestUS != g1.DBDigestEU || g1.DBDigestUS != g1.DBDigestAP || g1.DBDigestUS != g1.DigestUS {
		t.Fatalf("M6-G1 on-disk TreeDB SHA-256 digests diverged: db_us=%q db_eu=%q db_ap=%q shipper=%q",
			g1.DBDigestUS, g1.DBDigestEU, g1.DBDigestAP, g1.DigestUS)
	}
	if !g1.MerkleRootsMatch {
		t.Fatalf("M6-G1 MerkleRootsMatch=false, want true")
	}
	if !g1.CounterConserved || g1.ConvergedClicks != g1.ExpectedClicks || g1.ExpectedClicks <= 0 {
		t.Fatalf("M6-G1 PN-Counter conservation failed: conserved=%v converged=%d expected=%d",
			g1.CounterConserved, g1.ConvergedClicks, g1.ExpectedClicks)
	}
	if !g1.DisjointFieldsPreserved {
		t.Fatalf("M6-G1 disjoint LWW_FIELD columns lost across concurrent same-key writes")
	}
	if g1.EchoLoopBatches != 0 {
		t.Fatalf("M6-G1 EchoLoopBatches=%d, want 0", g1.EchoLoopBatches)
	}
	for _, reg := range []string{"us-east", "eu-central", "ap-northeast"} {
		st, ok := g1.RegionStats[reg]
		if !ok || st.CommittedWrites <= 0 {
			t.Fatalf("M6-G1 missing committed writes for %q: %+v", reg, st)
		}
		if st.LocalCommitLatency.P99MS >= g1.SSISameKeyComparator.P50MS {
			t.Fatalf("M6-G1 region %q local p99=%.3fms >= SSI WAN comparator p50=%.3fms",
				reg, st.LocalCommitLatency.P99MS, g1.SSISameKeyComparator.P50MS)
		}
	}
	if g1.SSISameKeyComparator.P50MS < 100.0 {
		t.Fatalf("M6-G1 SSI 150ms WAN comparator p50=%.2fms, want >= 100ms", g1.SSISameKeyComparator.P50MS)
	}

	// Gate M6-G2: Inbound CRDT merge throughput + persistence parity.
	g2 := rep.InboundMerge
	if g2 == nil {
		t.Fatalf("missing M6-G2 InboundMerge result")
	}
	if g2.MergedMutations != int64(cfg.InboundMutations) {
		t.Fatalf("M6-G2 MergedMutations=%d, want %d", g2.MergedMutations, cfg.InboundMutations)
	}
	if g2.ConflictsMerged <= 0 {
		t.Fatalf("M6-G2 ConflictsMerged=%d, want > 0", g2.ConflictsMerged)
	}
	if g2.OutboundWALMutations != 0 {
		t.Fatalf("M6-G2 OutboundWALMutations=%d, want 0 (remote merges must not echo)", g2.OutboundWALMutations)
	}
	if !g2.DBMatchesShipper || g2.ShipperDigest == "" || g2.ShipperDigest != g2.DBDigest {
		t.Fatalf("M6-G2 DB/shipper digest mismatch: matches=%v shipper=%q db=%q",
			g2.DBMatchesShipper, g2.ShipperDigest, g2.DBDigest)
	}

	// Gate M6-G3: Multi-seed split-brain convergence + Range Merkle anti-entropy heal.
	g3 := rep.ConvergenceAndMerkle
	if g3 == nil {
		t.Fatalf("missing M6-G3 ConvergenceAndMerkle result")
	}
	if g3.SeedsRun != cfg.ConvergenceSeeds || g3.ConvergedSeeds != cfg.ConvergenceSeeds || g3.DivergedSeeds != 0 {
		t.Fatalf("M6-G3 seed convergence mismatch: run=%d converged=%d diverged=%d",
			g3.SeedsRun, g3.ConvergedSeeds, g3.DivergedSeeds)
	}
	if g3.SeedWALGapsDetected <= 0 {
		t.Fatalf("M6-G3 SeedWALGapsDetected=%d, want > 0 (must exercise WAL-pruned Merkle fallback)", g3.SeedWALGapsDetected)
	}
	if g3.SeedEchoLoopBatches != 0 {
		t.Fatalf("M6-G3 SeedEchoLoopBatches=%d, want 0", g3.SeedEchoLoopBatches)
	}
	if !g3.SparsePostHealBitIdentical || !g3.HeavyPostHealBitIdentical || !g3.MerkleIncrementalMatchesFull {
		t.Fatalf("M6-G3 Merkle post-heal integrity failed: sparse=%v heavy=%v inc_eq_full=%v",
			g3.SparsePostHealBitIdentical, g3.HeavyPostHealBitIdentical, g3.MerkleIncrementalMatchesFull)
	}
	if g3.HeavyPostHealDigestUS == "" || g3.HeavyPostHealDigestUS != g3.HeavyPostHealDigestEU {
		t.Fatalf("M6-G3 heavy Merkle post-heal digests diverged: us=%q eu=%q",
			g3.HeavyPostHealDigestUS, g3.HeavyPostHealDigestEU)
	}

	// JSON & Markdown output + mandatory consistency-model & WAN disclosures.
	if err := rep.WriteJSON(outJSON); err != nil {
		t.Fatalf("WriteJSON: %v", err)
	}
	if err := rep.WriteMarkdown(outMD); err != nil {
		t.Fatalf("WriteMarkdown: %v", err)
	}
	rawJSON, err := os.ReadFile(outJSON)
	if err != nil {
		t.Fatalf("read outJSON: %v", err)
	}
	var decoded M6SuiteReport
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal M6SuiteReport: %v", err)
	}
	md := rep.RenderMarkdown()
	for _, want := range []string{"150", "emulated", "SSI", "eventual", "LWW_FIELD", "PN-Counter", "OR-Set"} {
		if !strings.Contains(strings.ToLower(md), strings.ToLower(want)) {
			t.Fatalf("RenderMarkdown missing required honesty/model token %q", want)
		}
	}
}

func TestM6Median_PreservesNonMedianInvariants(t *testing.T) {
	// 1. medianM6SameKeyActiveActive: non-median run fails convergence, guardrails, counter, or echoes.
	g1a := &M6SameKeyActiveActiveResult{
		MaxRegionLocalP99MS:     0.20,
		GuardrailsVerified:      true,
		BitIdenticalConverged:   true,
		MerkleRootsMatch:        true,
		CounterConserved:        true,
		DisjointFieldsPreserved: true,
		TelemetryValid:          true,
		GatePassed:              true,
		RegionStats:             map[string]M6RegionCommitStats{"us-east": {CommittedWrites: 100, WANHops: 0}},
	}
	g1b := &M6SameKeyActiveActiveResult{
		MaxRegionLocalP99MS:     0.30,
		GuardrailsVerified:      true,
		BitIdenticalConverged:   true,
		MerkleRootsMatch:        true,
		CounterConserved:        true,
		DisjointFieldsPreserved: true,
		TelemetryValid:          true,
		GatePassed:              true,
		RegionStats:             map[string]M6RegionCommitStats{"us-east": {CommittedWrites: 100, WANHops: 0}},
	}
	g1c := &M6SameKeyActiveActiveResult{
		MaxRegionLocalP99MS:     0.40,
		GuardrailsVerified:      false,
		BitIdenticalConverged:   false,
		MerkleRootsMatch:        false,
		CounterConserved:        false,
		DisjointFieldsPreserved: false,
		EchoLoopBatches:         3,
		Errors:                  2,
		TelemetryValid:          false,
		GatePassed:              false,
		RegionStats:             map[string]M6RegionCommitStats{"us-east": {CommittedWrites: 100, WANHops: 5}},
	}
	m1 := medianM6SameKeyActiveActive([]*M6SameKeyActiveActiveResult{g1a, g1b, g1c})
	if m1.TelemetryValid || m1.GatePassed || m1.GuardrailsVerified || m1.BitIdenticalConverged ||
		m1.MerkleRootsMatch || m1.CounterConserved || m1.DisjointFieldsPreserved ||
		m1.EchoLoopBatches != 3 || m1.Errors != 2 || m1.RegionStats["us-east"].WANHops != 5 {
		t.Fatalf("medianM6SameKeyActiveActive masked non-median failure: %+v", m1)
	}
	if !g1b.TelemetryValid || !g1b.GatePassed || g1b.RegionStats["us-east"].WANHops != 0 {
		t.Fatalf("medianM6SameKeyActiveActive mutated median input struct")
	}

	// 2. medianM6InboundMerge: non-median run leaks outbound WAL, fails DB parity, or hits errors.
	g2a := &M6InboundMergeResult{
		MergedMutationsPerSec: 80000,
		ConflictsMerged:       500,
		DBMatchesShipper:      true,
		TelemetryValid:        true,
		GatePassed:            true,
	}
	g2b := &M6InboundMergeResult{
		MergedMutationsPerSec: 90000,
		ConflictsMerged:       500,
		DBMatchesShipper:      true,
		TelemetryValid:        true,
		GatePassed:            true,
	}
	g2c := &M6InboundMergeResult{
		MergedMutationsPerSec: 100000,
		ConflictsMerged:       0,
		OutboundWALMutations:  7,
		DBMatchesShipper:      false,
		Errors:                1,
		TelemetryValid:        false,
		GatePassed:            false,
	}
	m2 := medianM6InboundMerge([]*M6InboundMergeResult{g2a, g2b, g2c})
	if m2.TelemetryValid || m2.GatePassed || m2.DBMatchesShipper || m2.OutboundWALMutations != 7 ||
		m2.ConflictsMerged != 0 || m2.Errors != 1 {
		t.Fatalf("medianM6InboundMerge masked non-median failure: %+v", m2)
	}
	if !g2b.TelemetryValid || !g2b.GatePassed {
		t.Fatalf("medianM6InboundMerge mutated median input struct")
	}

	// 3. medianM6ConvergenceAndMerkle: non-median run diverges on a seed or fails Merkle post-heal.
	g3a := &M6ConvergenceAndMerkleResult{
		HeavyRepairKeysPerSec:        50000,
		SeedsRun:                     100,
		ConvergedSeeds:               100,
		DivergedSeeds:                0,
		SeedWALGapsDetected:          10,
		SparsePostHealBitIdentical:   true,
		HeavyPostHealBitIdentical:    true,
		MerkleIncrementalMatchesFull: true,
		TelemetryValid:               true,
		GatePassed:                   true,
	}
	g3b := &M6ConvergenceAndMerkleResult{
		HeavyRepairKeysPerSec:        60000,
		SeedsRun:                     100,
		ConvergedSeeds:               100,
		DivergedSeeds:                0,
		SeedWALGapsDetected:          10,
		SparsePostHealBitIdentical:   true,
		HeavyPostHealBitIdentical:    true,
		MerkleIncrementalMatchesFull: true,
		TelemetryValid:               true,
		GatePassed:                   true,
	}
	g3c := &M6ConvergenceAndMerkleResult{
		HeavyRepairKeysPerSec:        70000,
		SeedsRun:                     100,
		ConvergedSeeds:               99,
		DivergedSeeds:                1,
		SeedWALGapsDetected:          0,
		SeedEchoLoopBatches:          2,
		SparsePostHealBitIdentical:   false,
		HeavyPostHealBitIdentical:    false,
		MerkleIncrementalMatchesFull: false,
		Errors:                       1,
		TelemetryValid:               false,
		GatePassed:                   false,
	}
	m3 := medianM6ConvergenceAndMerkle([]*M6ConvergenceAndMerkleResult{g3a, g3b, g3c})
	if m3.TelemetryValid || m3.GatePassed || m3.ConvergedSeeds != 99 || m3.DivergedSeeds != 1 ||
		m3.SeedWALGapsDetected != 0 || m3.SeedEchoLoopBatches != 2 ||
		m3.SparsePostHealBitIdentical || m3.HeavyPostHealBitIdentical || m3.MerkleIncrementalMatchesFull ||
		m3.Errors != 1 {
		t.Fatalf("medianM6ConvergenceAndMerkle masked non-median failure: %+v", m3)
	}
	if !g3b.TelemetryValid || !g3b.GatePassed || g3b.ConvergedSeeds != 100 {
		t.Fatalf("medianM6ConvergenceAndMerkle mutated median input struct")
	}
}
