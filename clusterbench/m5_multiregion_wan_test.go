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

func TestValidateM5Config_RejectsInvalidFields(t *testing.T) {
	if err := ValidateM5Config(M5Config{}); err != nil {
		t.Fatalf("ValidateM5Config(empty) = %v, want nil", err)
	}
	if err := ValidateM5Config(M5Config{
		Cells:                   []string{"M5-G1", "M5-G2", "M5-G3", "M5-G4", "M5-G5"},
		Scale:                   ScaleSmoke,
		Concurrency:             8,
		Duration:                500 * time.Millisecond,
		Repeats:                 1,
		RTTUSEastEUCentral:      80 * time.Millisecond,
		RTTUSEastAPNortheast:    150 * time.Millisecond,
		RTTEUCentralAPNortheast: 170 * time.Millisecond,
		RegionalWritesPerRegion: 64,
		GlobalReadsPerRegion:    128,
		ElleTxns:                80,
		WANBulkFloodBytes:       8 << 20,
		WANLinkBandwidthBps:     128 << 20,
		WANMaxBulkBps:           80 << 20,
		DRRanges:                4,
		S3PutLatency:            4 * time.Millisecond,
		S3GetLatency:            2 * time.Millisecond,
	}); err != nil {
		t.Fatalf("ValidateM5Config(valid) = %v, want nil", err)
	}

	cases := []struct {
		name string
		cfg  M5Config
	}{
		{"unknown_cell", M5Config{Cells: []string{"M5-G99"}}},
		{"neg_repeats", M5Config{Repeats: -1}},
		{"neg_concurrency", M5Config{Concurrency: -1}},
		{"neg_duration", M5Config{Duration: -time.Millisecond}},
		{"neg_rtt_us_eu", M5Config{RTTUSEastEUCentral: -time.Millisecond}},
		{"neg_rtt_us_ap", M5Config{RTTUSEastAPNortheast: -time.Millisecond}},
		{"neg_rtt_eu_ap", M5Config{RTTEUCentralAPNortheast: -time.Millisecond}},
		{"neg_regional_writes", M5Config{RegionalWritesPerRegion: -1}},
		{"neg_global_reads", M5Config{GlobalReadsPerRegion: -1}},
		{"neg_elle_txns", M5Config{ElleTxns: -1}},
		{"neg_bulk_bytes", M5Config{WANBulkFloodBytes: -1}},
		{"neg_link_bw", M5Config{WANLinkBandwidthBps: -1}},
		{"neg_max_bulk_bps", M5Config{WANMaxBulkBps: -1}},
		{"neg_dr_ranges", M5Config{DRRanges: -1}},
		{"excess_dr_ranges", M5Config{DRRanges: 1000}},
		{"neg_s3_put", M5Config{S3PutLatency: -time.Millisecond}},
		{"neg_s3_get", M5Config{S3GetLatency: -time.Millisecond}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateM5Config(tc.cfg); err == nil {
				t.Fatalf("ValidateM5Config(%s) = nil, want error", tc.name)
			}
		})
	}

	// Verify directory vs file resolution for -jepsen-edn / -m5-elle-edn.
	if got := ResolveM5ElleEDNPath(""); got != "" {
		t.Fatalf("ResolveM5ElleEDNPath(empty) = %q, want empty", got)
	}
	tmpDir := t.TempDir()
	if got := ResolveM5ElleEDNPath(tmpDir); got != filepath.Join(tmpDir, "m5-g3-elle.edn") {
		t.Fatalf("ResolveM5ElleEDNPath(existing dir) = %q, want %q", got, filepath.Join(tmpDir, "m5-g3-elle.edn"))
	}
	slashDir := filepath.Join(tmpDir, "out") + string(os.PathSeparator)
	if got := ResolveM5ElleEDNPath(slashDir); got != filepath.Join(tmpDir, "out", "m5-g3-elle.edn") {
		t.Fatalf("ResolveM5ElleEDNPath(trailing slash) = %q, want %q", got, filepath.Join(tmpDir, "out", "m5-g3-elle.edn"))
	}
	explicitFile := filepath.Join(tmpDir, "custom.edn")
	if got := ResolveM5ElleEDNPath(explicitFile); got != explicitFile {
		t.Fatalf("ResolveM5ElleEDNPath(file) = %q, want %q", got, explicitFile)
	}
}

func TestM5WitnessDirectoryAudit_ZeroTreeDBDirsEnforced(t *testing.T) {
	// WAL-only safekeeper directory MUST report 0 TreeDB directories/files.
	walOnly := t.TempDir()
	if err := os.WriteFile(filepath.Join(walOnly, "raft.wal"), []byte("wal-bytes"), 0o600); err != nil {
		t.Fatal(err)
	}
	dirs, bytesUsed, err := auditM5WitnessDir(walOnly)
	if err != nil {
		t.Fatalf("auditM5WitnessDir(walOnly): %v", err)
	}
	if dirs != 0 {
		t.Fatalf("walOnly TreeDB dirs = %d, want 0", dirs)
	}
	if bytesUsed != int64(len("wal-bytes")) {
		t.Fatalf("walOnly bytes = %d, want %d", bytesUsed, len("wal-bytes"))
	}

	// Any TreeDB directory/marker MUST be caught (fail-closed > 0).
	leaked := t.TempDir()
	if err := os.MkdirAll(filepath.Join(leaked, "maindb"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(leaked, "maindb", "index.db"), []byte("idx"), 0o600); err != nil {
		t.Fatal(err)
	}
	dirs, _, err = auditM5WitnessDir(leaked)
	if err != nil {
		t.Fatalf("auditM5WitnessDir(leaked): %v", err)
	}
	if dirs == 0 {
		t.Fatalf("auditM5WitnessDir(leaked) = 0, want > 0 when maindb/index.db exists")
	}
}

func TestM5Cells_ThreeRegionWANMatrixAndWitnessZeroDBCheck(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	tmp := t.TempDir()
	ednDir := filepath.Join(tmp, "edn")
	outJSON := filepath.Join(tmp, "m5-report.json")
	outMD := filepath.Join(tmp, "m5-report.md")

	cfg := M5Config{
		Cells:                   []string{"M5-G1", "M5-G2", "M5-G3", "M5-G4", "M5-G5"},
		Scale:                   ScaleSmoke,
		FSync:                   false,
		Repeats:                 1,
		RTTUSEastEUCentral:      80 * time.Millisecond,
		RTTUSEastAPNortheast:    150 * time.Millisecond,
		RTTEUCentralAPNortheast: 170 * time.Millisecond,
		ElleEDNPath:             ResolveM5ElleEDNPath(ednDir + string(os.PathSeparator)),
		Seed:                    42,
	}

	rep, err := RunM5Suite(ctx, cfg)
	if err != nil {
		t.Fatalf("RunM5Suite(smoke): %v", err)
	}
	if err := ValidateM5Report(rep); err != nil {
		t.Fatalf("ValidateM5Report: %v", err)
	}

	// Gate M5-G1: 3-region WAN latency attribution & 0 cross-region Raft quorum hops.
	g1 := rep.RegionalByRow
	if g1 == nil {
		t.Fatalf("missing M5-G1 RegionalByRow result")
	}
	for _, reg := range []string{"us-east", "eu-central", "ap-northeast"} {
		st, ok := g1.RegionStats[reg]
		if !ok {
			t.Fatalf("M5-G1 missing region stats for %q", reg)
		}
		if st.CommittedWrites <= 0 {
			t.Fatalf("M5-G1 region %q committed=%d, want > 0", reg, st.CommittedWrites)
		}
		if st.CrossRegionRaftHops != 0 {
			t.Fatalf("M5-G1 region %q cross-region Raft hops=%d, want 0", reg, st.CrossRegionRaftHops)
		}
		if st.LocalWriteLatency.P50MS >= g1.CrossRegionComparator.USEastToEUCentralP50MS {
			t.Fatalf("M5-G1 region %q local p50=%.2fms >= cross-region us-east<->eu-central p50=%.2fms",
				reg, st.LocalWriteLatency.P50MS, g1.CrossRegionComparator.USEastToEUCentralP50MS)
		}
	}
	if g1.CrossRegionComparator.USEastToEUCentralP50MS < 60.0 {
		t.Fatalf("M5-G1 us-east<->eu-central comparator p50=%.2fms, want >= 60ms (80ms injected WAN RTT)",
			g1.CrossRegionComparator.USEastToEUCentralP50MS)
	}
	if g1.CrossRegionComparator.USEastToAPNortheastP50MS < 120.0 {
		t.Fatalf("M5-G1 us-east<->ap-northeast comparator p50=%.2fms, want >= 120ms (150ms injected WAN RTT)",
			g1.CrossRegionComparator.USEastToAPNortheastP50MS)
	}
	if g1.SplitsApplied < 3 || !g1.FollowWorkloadVerified {
		t.Fatalf("M5-G1 splits=%d follow_workload=%v, want >=3 and true", g1.SplitsApplied, g1.FollowWorkloadVerified)
	}

	// Gate M5-G2: GLOBAL local learner reads with 0 WAN read RPCs across all 3 regions.
	g2 := rep.GlobalReads
	if g2 == nil {
		t.Fatalf("missing M5-G2 GlobalReads result")
	}
	if g2.WANReadRPCs != 0 {
		t.Fatalf("M5-G2 WANReadRPCs=%d, want 0", g2.WANReadRPCs)
	}
	for _, reg := range []string{"us-east", "eu-central", "ap-northeast"} {
		st, ok := g2.RegionReadStats[reg]
		if !ok || st.VerifiedReads <= 0 {
			t.Fatalf("M5-G2 missing verified reads in region %q: %+v", reg, st)
		}
		if st.WANReadRPCs != 0 {
			t.Fatalf("M5-G2 region %q WANReadRPCs=%d, want 0", reg, st.WANReadRPCs)
		}
	}

	// Gate M5-G3: SURVIVE REGION 2+2+1 witness opens ZERO TreeDB directories + survives full-region kill + 0 Elle anomalies.
	g3 := rep.SurviveRegionWitness
	if g3 == nil {
		t.Fatalf("missing M5-G3 SurviveRegionWitness result")
	}
	if g3.WitnessTreeDBDirs != 0 {
		t.Fatalf("M5-G3 witness opened %d TreeDB dirs, want strictly 0", g3.WitnessTreeDBDirs)
	}
	if !g3.RegionKillSurvived || g3.LostCommittedTxns != 0 {
		t.Fatalf("M5-G3 region kill failover failed: survived=%v lost=%d", g3.RegionKillSurvived, g3.LostCommittedTxns)
	}
	if g3.ElleAnomalies != 0 || !g3.EllePassed || g3.ElleNemesisDuringWorkload <= 0 {
		t.Fatalf("M5-G3 Elle check failed: anomalies=%d passed=%v nemesis_during=%d details=%v",
			g3.ElleAnomalies, g3.EllePassed, g3.ElleNemesisDuringWorkload, g3.ElleAnomalyDetails)
	}
	ednBytes, err := os.ReadFile(g3.ElleEDNPath)
	if err != nil {
		t.Fatalf("read M5-G3 Elle EDN %q: %v", g3.ElleEDNPath, err)
	}
	if err := ValidateM4ElleEDN(string(ednBytes)); err != nil {
		t.Fatalf("ValidateM4ElleEDN(M5-G3): %v", err)
	}

	// Gate M5-G4: WAN Priority Stream Isolation under bulk snapshot flood -> 0 spurious elections & 0 control drops.
	g4 := rep.WANMuxIsolation
	if g4 == nil {
		t.Fatalf("missing M5-G4 WANMuxIsolation result")
	}
	if g4.SpuriousElections != 0 || g4.ControlDropped != 0 || g4.DecodeErrors != 0 {
		t.Fatalf("M5-G4 isolation violation: elections=%d ctrl_drop=%d decode_err=%d",
			g4.SpuriousElections, g4.ControlDropped, g4.DecodeErrors)
	}
	if g4.BulkBytesTransferred <= 0 {
		t.Fatalf("M5-G4 BulkBytesTransferred=%d, want > 0", g4.BulkBytesTransferred)
	}

	// Gate M5-G5: <10s RPO=0 S3/R2 DR Cutover + zombie primary fencing.
	g5 := rep.DRCutover
	if g5 == nil {
		t.Fatalf("missing M5-G5 DRCutover result")
	}
	if !g5.RPOZeroVerified || !g5.BankBalanceConserved || g5.MissingCommittedKeys != 0 || g5.TornTransactions != 0 || g5.LeakedIntents != 0 {
		t.Fatalf("M5-G5 DR integrity violation: %+v", g5)
	}
	if !g5.ZombieShipperFenced || !g5.ZombieMetaFenced {
		t.Fatalf("M5-G5 zombie primary not fenced: shipper=%v meta=%v", g5.ZombieShipperFenced, g5.ZombieMetaFenced)
	}
	if g5.CutoverRTOMS >= 10_000.0 {
		t.Fatalf("M5-G5 cutover RTO %.2fms >= 10000ms", g5.CutoverRTOMS)
	}

	// Report JSON & Markdown serialization + honest WAN/S3Sim disclosures.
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
	var decoded M5SuiteReport
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("unmarshal M5SuiteReport: %v", err)
	}
	md := rep.RenderMarkdown()
	for _, want := range []string{"us-east", "eu-central", "ap-northeast", "80", "150", "S3Sim"} {
		if !strings.Contains(md, want) {
			t.Fatalf("RenderMarkdown missing expected disclosure token %q", want)
		}
	}
}
