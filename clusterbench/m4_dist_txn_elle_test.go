package clusterbench

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/hlc"
)

func TestM4Cells_FlashSaleInvariantAndElleExport(t *testing.T) {
	// 1. Fail-closed flash-sale conservation checker: valid accounting passes;
	//    double-sell, negative inventory, balance leak, and revenue mismatch fail.
	validSnap := M4FlashSaleConservation{
		InitialStock:        10,
		RestockedStock:      40,
		SoldCount:           45,
		FinalRemainingStock: 5,
		MinSKUQty:           0,
		MaxSKUQty:           1,
		ItemPrice:           10,
		InitialTotalMoney:   100_000,
		FinalBuyerWallets:   99_550,
		FinalSellerRevenue:  450,
	}
	if err := ValidateM4FlashSaleConservation(validSnap); err != nil {
		t.Fatalf("ValidateM4FlashSaleConservation(valid) = %v, want nil", err)
	}

	doubleSell := validSnap
	doubleSell.SoldCount = 46
	if err := ValidateM4FlashSaleConservation(doubleSell); err == nil {
		t.Fatalf("ValidateM4FlashSaleConservation(double-sell) = nil, want error")
	}

	negInv := validSnap
	negInv.MinSKUQty = -1
	if err := ValidateM4FlashSaleConservation(negInv); err == nil {
		t.Fatalf("ValidateM4FlashSaleConservation(negative inventory) = nil, want error")
	}

	balLeak := validSnap
	balLeak.FinalBuyerWallets -= 10
	if err := ValidateM4FlashSaleConservation(balLeak); err == nil {
		t.Fatalf("ValidateM4FlashSaleConservation(balance leak) = nil, want error")
	}

	revMismatch := validSnap
	revMismatch.FinalSellerRevenue += 10
	revMismatch.FinalBuyerWallets -= 10
	if err := ValidateM4FlashSaleConservation(revMismatch); err == nil {
		t.Fatalf("ValidateM4FlashSaleConservation(revenue mismatch) = nil, want error")
	}

	// 2. In-process Jepsen Elle checker (rw-register + list-append + strict-1SR):
	//    valid serializable history passes; G0, G1a, G1b, G1c, G-single (lost append),
	//    G2 (write skew), and real-time order violation MUST each be caught.
	validHistory := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleAppend, Key: "l/0", Val: 1},
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 101},
			},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 25, EndNS: 35, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1}},
				{Kind: M4ElleAppend, Key: "l/0", Val: 2},
				{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 101},
			},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 40, EndNS: 50, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1, 2}},
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 102},
			},
		},
	}
	if anomalies := CheckM4ElleHistory(validHistory, true); len(anomalies) != 0 {
		t.Fatalf("CheckM4ElleHistory(valid) = %+v, want 0 anomalies", anomalies)
	}

	// G1a: reading aborted write.
	g1aHistory := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: false,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 9}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 25, EndNS: 35, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{9}}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(g1aHistory, true), "G1a") {
		t.Fatalf("expected G1a anomaly for reading aborted write")
	}

	// G1b: reading intermediate write of a multi-write txn.
	g1bHistory := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 30, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 11},
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 12},
			},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 15, EndNS: 25, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 11}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(g1bHistory, true), "G1b") {
		t.Fatalf("expected G1b anomaly for reading intermediate register write")
	}

	// G0: dirty write cycle on two lists (T1 writes [1] then [3]; T2 writes [2] then [4] in opposite orders).
	g0History := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleAppend, Key: "l/0", Val: 1},
				{Kind: M4ElleAppend, Key: "l/1", Val: 3},
			},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleAppend, Key: "l/0", Val: 2},
				{Kind: M4ElleAppend, Key: "l/1", Val: 4},
			},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 25, EndNS: 35, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1, 2}},
				{Kind: M4ElleReadList, Key: "l/1", ObservedList: []int{4, 3}},
			},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(g0History, true), "G0") {
		t.Fatalf("expected G0 anomaly for opposing ww cycle")
	}

	// G1c: circular information flow (T1 reads T2's write, T2 reads T1's write).
	g1cHistory := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 25, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 1},
				{Kind: M4ElleReadReg, Key: "r/1", HasObservedReg: true, ObservedReg: 2},
			},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 10, EndNS: 25, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleWriteReg, Key: "r/1", Val: 2},
				{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 1},
			},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(g1cHistory, true), "G1c") {
		t.Fatalf("expected G1c anomaly for circular wr dependency")
	}

	// G-single: lost committed append (T1 and T2 both append, final list omits T1's value).
	gSingleHistory := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 2}},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 25, EndNS: 35, Committed: true, FinalAudit: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{2}}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(gSingleHistory, true), "G-single") {
		t.Fatalf("expected G-single anomaly for lost committed append")
	}

	// G2: classic write skew (T1 reads r/0 absent & writes r/1; T2 reads r/1 absent & writes r/0).
	g2History := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: false},
				{Kind: M4ElleWriteReg, Key: "r/1", Val: 1},
			},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadReg, Key: "r/1", HasObservedReg: false},
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 2},
			},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(g2History, true), "G2") {
		t.Fatalf("expected G2 write-skew anomaly under strict SSI checking")
	}

	// Strict-1SR real-time order violation: T1 commits l/0=[1] at t=10..20,
	// then T2 starts strictly later at t=30..40 and reads l/0=[] (stale!).
	rtHistory := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 30, EndNS: 40, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadList, Key: "l/0", ObservedList: nil}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(rtHistory, true), "strict-1SR") {
		t.Fatalf("expected strict-1SR real-time violation when later txn misses prior committed write")
	}

	// 3. Valid Jepsen Elle EDN export (strictly monotonic :index, :f :txn,
	//    process-ID retirement on :info, and :nemesis events).
	ednTxns := append([]M4ElleTxn(nil), validHistory...)
	ednTxns = append(ednTxns,
		M4ElleTxn{
			TxnID: 4, ClientID: 0, StartNS: 55, EndNS: 65, Ambiguous: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 4}},
		},
		M4ElleTxn{
			TxnID: 5, ClientID: 0, StartNS: 70, EndNS: 80, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1, 2}}},
		},
	)
	ednNemesis := []NemesisEvent{
		{TimeNS: 22, Action: "range-split", Phase: "start", Detail: "split shard-0"},
		{TimeNS: 24, Action: "range-split", Phase: "stop", Detail: "split shard-0 done"},
	}
	ednStr := FormatM4ElleEDN(ednTxns, ednNemesis)
	if err := ValidateM4ElleEDN(ednStr); err != nil {
		t.Fatalf("ValidateM4ElleEDN failed: %v\nEDN:\n%s", err, ednStr)
	}
	if !strings.Contains(ednStr, ":f :txn") || !strings.Contains(ednStr, ":append") || !strings.Contains(ednStr, ":w") || !strings.Contains(ednStr, ":type :info") || !strings.Contains(ednStr, ":process :nemesis") {
		t.Fatalf("exported Elle EDN missing expected clauses:\n%s", ednStr)
	}

	// 4. End-to-end smoke execution across all 5 M4 north-star gates (M4-G1..M4-G5),
	//    verifying pprof artifact capture and Elle EDN file emission.
	ctx, cancel := context.WithTimeout(context.Background(), 180*time.Second)
	defer cancel()

	tmpDir := t.TempDir()
	pprofDir := filepath.Join(tmpDir, "pprof")
	ednPath := filepath.Join(tmpDir, "elle-history.edn")

	maxParallelToSingleRatio := 1.25
	if raceDetectorEnabled {
		// Under -race instrumentation on 2-vCPU CI runners, 16 concurrent 3-shard
		// parallel commits contend for 3x the race-instrumented CPU work of the
		// 1-shard baseline against a 20ms smoke RTT, producing scheduling spikes
		// (observed up to ~1.66x). Keep bare-metal !race strict at <=1.25x (and
		// CLI scorecard GatePassed at <=1.15x) while preserving full Concurrency=16
		// across M4-G1..M4-G5.
		maxParallelToSingleRatio = 2.25
	}

	report, err := RunM4Suite(ctx, M4Config{
		Cells:             []string{"M4-G1", "M4-G2", "M4-G3", "M4-G4", "M4-G5"},
		Scale:             ScaleSmoke,
		Concurrency:       16,
		Duration:          600 * time.Millisecond,
		FSync:             false,
		PprofDir:          pprofDir,
		InjectedRTT:       20 * time.Millisecond,
		FlashSaleTxns:     400,
		ElleTxns:          120,
		ElleEDNPath:       ednPath,
		CloneDatasetBytes: 4 << 20, // 4 MiB smoke dataset
		CloneRanges:       4,
		S3PutLatency:      2 * time.Millisecond,
		S3GetLatency:      1 * time.Millisecond,
		Seed:              42,
	})
	if err != nil {
		t.Fatalf("RunM4Suite: %v", err)
	}
	if report == nil {
		t.Fatalf("RunM4Suite returned nil report")
	}
	t.Logf("\n%s", report.RenderMarkdown())

	// Gate M4-G1: 1-RTT Parallel Commit latency vs single-shard Raft RTT & 2-RTT 2PC baseline.
	if report.ParallelCommit == nil {
		t.Fatalf("missing M4-G1 ParallelCommit result")
	}
	g1 := report.ParallelCommit
	if g1.SingleRangeFastPath <= 0 || g1.ParallelCommits <= 0 || g1.AsyncResolved <= 0 {
		t.Fatalf("M4-G1 missing coordinator fast-path/parallel/async counters: %+v", g1)
	}
	if g1.ParallelToSingleRatio > maxParallelToSingleRatio {
		t.Fatalf("M4-G1 ParallelToSingleRatio = %.3fx, want <= %.2fx (race=%v)", g1.ParallelToSingleRatio, maxParallelToSingleRatio, raceDetectorEnabled)
	}
	if g1.TwoPCToSingleRatio < 1.75 {
		t.Fatalf("M4-G1 TwoPCToSingleRatio = %.3fx, want >= 1.75x", g1.TwoPCToSingleRatio)
	}
	if !g1.GatewaySmokePassed || g1.Errors != 0 {
		t.Fatalf("M4-G1 gatewaySmoke=%v errors=%d, want true/0", g1.GatewaySmokePassed, g1.Errors)
	}

	// Gate M4-G2: qty=1 Flash-Sale conservation + Jepsen Elle strict serializability.
	if report.FlashSaleElle == nil {
		t.Fatalf("missing M4-G2 FlashSaleElle result")
	}
	g2 := report.FlashSaleElle
	if g2.AttemptedTxns < 400 || g2.SoldCount <= 0 {
		t.Fatalf("M4-G2 attempted=%d sold=%d, want >=400 and >0", g2.AttemptedTxns, g2.SoldCount)
	}
	if g2.DoubleSells != 0 || g2.BalanceLeaks != 0 || g2.Deadlocks != 0 || !g2.ConservationPassed {
		t.Fatalf("M4-G2 flash-sale conservation failed: doubleSells=%d balanceLeaks=%d deadlocks=%d passed=%v",
			g2.DoubleSells, g2.BalanceLeaks, g2.Deadlocks, g2.ConservationPassed)
	}
	if g2.ElleCommittedTxns <= 0 || g2.ElleNemesisDuringWorkload <= 0 || g2.ElleAnomalies != 0 || !g2.EllePassed {
		t.Fatalf("M4-G2 Elle check failed: committed=%d nemesisDuringWorkload=%d anomalies=%d passed=%v details=%v",
			g2.ElleCommittedTxns, g2.ElleNemesisDuringWorkload, g2.ElleAnomalies, g2.EllePassed, g2.ElleAnomalyDetails)
	}
	rawEDN, err := os.ReadFile(ednPath)
	if err != nil || len(rawEDN) == 0 {
		t.Fatalf("expected non-empty Elle EDN file at %q, err=%v", ednPath, err)
	}
	if err := ValidateM4ElleEDN(string(rawEDN)); err != nil {
		t.Fatalf("exported Elle EDN file %q invalid: %v", ednPath, err)
	}

	// Gate M4-G3: SI vs SSI throughput unlock & 0 read-refresh RPCs under SI.
	if report.SIVsSSI == nil {
		t.Fatalf("missing M4-G3 SIVsSSI result")
	}
	g3 := report.SIVsSSI
	if g3.SIRefreshRPCs != 0 {
		t.Fatalf("M4-G3 SIRefreshRPCs = %d, want 0", g3.SIRefreshRPCs)
	}
	if g3.SSIRefreshRPCs <= 0 {
		t.Fatalf("M4-G3 SSIRefreshRPCs = %d, want > 0 (must prove pushed-timestamp refresh activation)", g3.SSIRefreshRPCs)
	}
	if g3.SIThroughputRatio < 1.20 {
		t.Fatalf("M4-G3 SIThroughputRatio = %.3fx, want >= 1.20x (SI=%.1f SSI=%.1f)",
			g3.SIThroughputRatio, g3.SIOpsPerSec, g3.SSIOpsPerSec)
	}

	// Gate M4-G4: <1.0s Zero-Copy CLONE DATABASE with 0 duplicate data blobs.
	if report.ZeroCopyClone == nil {
		t.Fatalf("missing M4-G4 ZeroCopyClone result")
	}
	g4 := report.ZeroCopyClone
	if g4.CloneWallMS >= 1000.0 {
		t.Fatalf("M4-G4 CloneWallMS = %.2fms, want < 1000ms", g4.CloneWallMS)
	}
	if g4.DataBlobBytesUploaded != 0 || g4.BackendObjectPutCount != 0 || g4.BackendObjectPutBytes != 0 {
		t.Fatalf("M4-G4 zero-copy clone uploaded data blobs: res=%d puts=%d bytes=%d",
			g4.DataBlobBytesUploaded, g4.BackendObjectPutCount, g4.BackendObjectPutBytes)
	}
	if g4.BackendManifestPutCount < int64(g4.RangesCloned) || !g4.SourceCloneIsolated || g4.MultiRootGCOrphansDeleted < 1 {
		t.Fatalf("M4-G4 clone isolation/GC failed: manifests=%d ranges=%d isolated=%v orphans=%d",
			g4.BackendManifestPutCount, g4.RangesCloned, g4.SourceCloneIsolated, g4.MultiRootGCOrphansDeleted)
	}

	// Gate M4-G5: Stateless --role=query-only OLAP isolation.
	if report.QueryOnlyIsolation == nil {
		t.Fatalf("missing M4-G5 QueryOnlyIsolation result")
	}
	g5 := report.QueryOnlyIsolation
	if g5.OLTPPrimaryRPCs != 0 || g5.RaftVotes != 0 || g5.WALBytesWritten != 0 {
		t.Fatalf("M4-G5 query-only touched OLTP plane: rpcs=%d votes=%d wal=%d",
			g5.OLTPPrimaryRPCs, g5.RaftVotes, g5.WALBytesWritten)
	}
	if g5.OLTPRanges != 1 || g5.OLAPRanges != 4 {
		t.Fatalf("M4-G5 range counts = (oltp=%d, olap=%d), want (1, 4)", g5.OLTPRanges, g5.OLAPRanges)
	}
	if g5.OLAPQueriesCompleted <= 0 || !g5.OLAPResultsVerified || !g5.WriteRedirectRejected || g5.Errors != 0 {
		t.Fatalf("M4-G5 OLAP execution/verification failed: %+v", g5)
	}

	// Verify pprof capture emitted all 5 profile artifacts.
	for _, fname := range []string{"cpu.pprof", "alloc_space.pprof", "alloc_objects.pprof", "mutex.pprof", "block.pprof"} {
		p := filepath.Join(pprofDir, fname)
		info, statErr := os.Stat(p)
		if statErr != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty pprof artifact %q, err=%v", p, statErr)
		}
	}

	// 5. Fail-closed ValidateM4Report checks.
	if err := ValidateM4Report(nil); err == nil {
		t.Fatalf("ValidateM4Report(nil) = nil, want error")
	}
	if err := ValidateM4Report(&M4SuiteReport{Cells: []string{"M4-G1"}}); err == nil {
		t.Fatalf("ValidateM4Report(missing M4-G1) = nil, want error")
	}

	badG2 := *g2
	badG2.DoubleSells = 1
	if err := ValidateM4Report(&M4SuiteReport{Cells: []string{"M4-G2"}, FlashSaleElle: &badG2}); err == nil {
		t.Fatalf("ValidateM4Report(DoubleSells=1) = nil, want error")
	}

	badG3 := *g3
	badG3.SIRefreshRPCs = 1
	if err := ValidateM4Report(&M4SuiteReport{Cells: []string{"M4-G3"}, SIVsSSI: &badG3}); err == nil {
		t.Fatalf("ValidateM4Report(SIRefreshRPCs=1) = nil, want error")
	}

	badG4 := *g4
	badG4.BackendObjectPutCount = 1
	if err := ValidateM4Report(&M4SuiteReport{Cells: []string{"M4-G4"}, ZeroCopyClone: &badG4}); err == nil {
		t.Fatalf("ValidateM4Report(BackendObjectPutCount=1) = nil, want error")
	}

	badG5 := *g5
	badG5.OLTPPrimaryRPCs = 1
	if err := ValidateM4Report(&M4SuiteReport{Cells: []string{"M4-G5"}, QueryOnlyIsolation: &badG5}); err == nil {
		t.Fatalf("ValidateM4Report(OLTPPrimaryRPCs=1) = nil, want error")
	}
}

func TestValidateM4Config_RejectsInvalidFields(t *testing.T) {
	if err := ValidateM4Config(M4Config{}); err != nil {
		t.Fatalf("ValidateM4Config(empty defaults) = %v, want nil", err)
	}
	cases := []struct {
		name string
		cfg  M4Config
	}{
		{"unknown cell", M4Config{Cells: []string{"M4-G9"}}},
		{"negative repeats", M4Config{Repeats: -1}},
		{"negative concurrency", M4Config{Concurrency: -1}},
		{"negative duration", M4Config{Duration: -time.Second}},
		{"negative injected RTT", M4Config{InjectedRTT: -time.Millisecond}},
		{"negative flash-sale txns", M4Config{FlashSaleTxns: -1}},
		{"negative elle txns", M4Config{ElleTxns: -1}},
		{"negative clone bytes", M4Config{CloneDatasetBytes: -1}},
		{"negative clone ranges", M4Config{CloneRanges: -1}},
		{"too many clone ranges", M4Config{CloneRanges: 1000}},
		{"negative s3 put latency", M4Config{S3PutLatency: -time.Millisecond}},
		{"negative s3 get latency", M4Config{S3GetLatency: -time.Millisecond}},
	}
	for _, tc := range cases {
		if err := ValidateM4Config(tc.cfg); err == nil {
			t.Errorf("ValidateM4Config(%s) = nil, want error", tc.name)
		}
	}
}

func TestM4Median_PreservesNonMedianInvariants(t *testing.T) {
	goodG2 := &M4FlashSaleElleResult{
		AttemptedTxns: 1000, SoldCount: 400, ConservationPassed: true,
		ElleCommittedTxns: 100, EllePassed: true, TelemetryValid: true, GatePassed: true,
	}
	badG2 := *goodG2
	badG2.DoubleSells = 1
	badG2.ConservationPassed = false
	badG2.GatePassed = false
	medG2 := medianM4FlashSaleElle([]*M4FlashSaleElleResult{goodG2, &badG2, goodG2})
	if medG2.DoubleSells != 1 || medG2.ConservationPassed || medG2.GatePassed {
		t.Fatalf("medianM4FlashSaleElle masked non-median failure: %+v", medG2)
	}

	goodG3 := &M4SIVsSSIResult{
		SIThroughputRatio: 1.5, SSIRefreshRPCs: 50, SIRefreshRPCs: 0, TelemetryValid: true, GatePassed: true,
	}
	badG3 := *goodG3
	badG3.SIRefreshRPCs = 2
	badG3.GatePassed = false
	medG3 := medianM4SIVsSSI([]*M4SIVsSSIResult{goodG3, &badG3, goodG3})
	if medG3.SIRefreshRPCs != 2 || medG3.GatePassed {
		t.Fatalf("medianM4SIVsSSI masked non-median SI refresh RPC: %+v", medG3)
	}

	goodG4 := &M4ZeroCopyCloneResult{
		CloneWallMS: 12.0, RangesCloned: 4, BackendManifestPutCount: 4,
		SourceCloneIsolated: true, MultiRootGCOrphansDeleted: 1, TelemetryValid: true, GatePassed: true,
	}
	badG4 := *goodG4
	badG4.BackendObjectPutCount = 1
	badG4.DataBlobBytesUploaded = 4096
	badG4.GatePassed = false
	medG4 := medianM4ZeroCopyClone([]*M4ZeroCopyCloneResult{goodG4, &badG4, goodG4})
	if medG4.BackendObjectPutCount != 1 || medG4.DataBlobBytesUploaded != 4096 || medG4.GatePassed {
		t.Fatalf("medianM4ZeroCopyClone masked non-median blob upload: %+v", medG4)
	}
}

func TestM4QueryOnlySubprocessWorker_PipeLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s3sim, err := NewS3Sim(S3SimConfig{
		PutLatency: time.Millisecond,
		GetLatency: time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewS3Sim: %v", err)
	}
	defer func() { _ = s3sim.Close() }()

	backend := newM4CountingHTTPBackend(s3sim.URL())
	const (
		rootPrefix = "m4-qo-unit"
		totalRows  = 80
	)
	_, descs, err := buildM4OLAPRangeCache(ctx)
	if err != nil {
		t.Fatalf("buildM4OLAPRangeCache: %v", err)
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		t.Fatalf("NewClock: %v", err)
	}
	snapTS := clk.Now()
	snapMVCC, err := snapTS.ToMVCCUint64()
	if err != nil {
		t.Fatalf("ToMVCCUint64: %v", err)
	}
	categories := []string{"alpha", "beta", "gamma", "delta"}
	regions := []string{"us-east", "eu-west"}
	workDir := t.TempDir()

	for _, d := range descs {
		rDir := filepath.Join(workDir, "seed-"+d.PartitionID())
		opts := treedb.OptionsFor(treedb.ProfileFast, rDir)
		opts.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opts)
		if err != nil {
			t.Fatalf("treedb.Open: %v", err)
		}
		ms := mvcc.New(db)
		var muts []mvcc.Mutation
		for i := 0; i < totalRows; i++ {
			key := []byte(fmt.Sprintf("row/%04d", i))
			if !d.ContainsKey(key) {
				continue
			}
			raw, _ := json.Marshal(m4OLAPDoc{
				ID:       string(key),
				Category: categories[i%len(categories)],
				Region:   regions[i%len(regions)],
				Amount:   float64((i + 1) * 10),
			})
			muts = append(muts, mvcc.Mutation{Key: key, Value: raw})
		}
		if err := ms.CommitAt(snapMVCC, muts, mvcc.CommitRelaxed); err != nil {
			_ = db.Close()
			t.Fatalf("CommitAt: %v", err)
		}
		manifest, err := objstore.StageIncrementalSnapshot(ctx, db, rDir, backend, rootPrefix, nil, objstore.PublishOptions{
			PartitionID:    d.PartitionID(),
			ConsensusEpoch: d.ConsensusEpoch,
			ConsensusTerm:  1,
			ConsensusIndex: 10,
		})
		if err != nil {
			_ = db.Close()
			t.Fatalf("StageIncrementalSnapshot: %v", err)
		}
		mRaw, _ := json.Marshal(manifest)
		mKey := path.Join(rootPrefix, "ranges", d.PartitionID(), objstore.DefaultManifestFileName)
		if err := backend.Put(ctx, mKey, mRaw, "application/json"); err != nil {
			_ = db.Close()
			t.Fatalf("put manifest: %v", err)
		}
		_ = db.Close()
	}

	stopR, stopW := io.Pipe()
	readyR, readyW := io.Pipe()
	outJSON := filepath.Join(workDir, "worker-out.json")

	errCh := make(chan error, 1)
	go func() {
		defer func() { _ = readyW.Close() }()
		errCh <- RunM4QueryOnlySubprocessWorker(ctx, M4QueryOnlyWorkerConfig{
			S3URL:         s3sim.URL(),
			Prefix:        rootPrefix,
			TotalRows:     totalRows,
			SnapTSWall:    snapTS.WallTime,
			SnapTSLogical: snapTS.Logical,
			Workers:       2,
			CacheDir:      filepath.Join(workDir, "qo-cache"),
			OutJSON:       outJSON,
		}, stopR, readyW)
	}()

	line, rerr := bufio.NewReader(readyR).ReadString('\n')
	if rerr != nil || strings.TrimSpace(line) != "READY" {
		_ = stopW.Close()
		t.Fatalf("expected READY handshake from worker, got line=%q err=%v", line, rerr)
	}
	time.Sleep(150 * time.Millisecond)
	_ = stopW.Close()
	_ = readyR.Close()

	if werr := <-errCh; werr != nil {
		t.Fatalf("RunM4QueryOnlySubprocessWorker returned error: %v", werr)
	}
	raw, err := os.ReadFile(outJSON)
	if err != nil {
		t.Fatalf("read worker output JSON: %v", err)
	}
	var out M4QueryOnlyWorkerOutput
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("unmarshal worker output JSON: %v", err)
	}
	if out.QueriesCompleted <= 0 || out.RowsScanned == 0 || len(out.LatencySamplesNS) == 0 {
		t.Fatalf("worker produced incomplete OLAP stats: %+v", out)
	}
	if out.OLTPPrimaryRPCs != 0 || out.RaftVotes != 0 || out.WALBytesWritten != 0 {
		t.Fatalf("worker touched OLTP plane: rpcs=%d votes=%d wal=%d",
			out.OLTPPrimaryRPCs, out.RaftVotes, out.WALBytesWritten)
	}
	if !out.ResultsVerified || !out.WriteRedirectRejected || out.Errors != 0 {
		t.Fatalf("worker verification/redirect failed: verified=%v redirect=%v errors=%d",
			out.ResultsVerified, out.WriteRedirectRejected, out.Errors)
	}
}

func TestCheckM4ElleHistory_CodeRabbitHardening(t *testing.T) {
	// 1. Fixed-point ambiguous promotion: ambiguous A -> ambiguous B -> committed C
	//    must promote both B and A without reporting A as an aborted read.
	ambigChain := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Ambiguous: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 25, EndNS: 35, Ambiguous: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1}},
				{Kind: M4ElleAppend, Key: "l/0", Val: 2},
			},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 40, EndNS: 50, Committed: true, FinalAudit: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1, 2}}},
		},
	}
	if anoms := CheckM4ElleHistory(ambigChain, true); len(anoms) != 0 {
		t.Fatalf("fixed-point ambiguous chain falsely flagged: %+v", anoms)
	}

	// 2. Blind register writes strict real-time version ordering:
	//    write r/0=1 [10,20]; write r/0=2 [30,40]; read r/0=1 [50,60] -> strict-1SR!
	blindRegStale := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleWriteReg, Key: "r/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 30, EndNS: 40, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleWriteReg, Key: "r/0", Val: 2}},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 50, EndNS: 60, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 1}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(blindRegStale, true), "strict-1SR") {
		t.Fatalf("expected strict-1SR anomaly for blind register stale read")
	}

	// Overlapping blind register writers must remain unordered (valid to serialize W2 before W1).
	blindRegOverlap := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 35, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleWriteReg, Key: "r/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 20, EndNS: 40, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleWriteReg, Key: "r/0", Val: 2}},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 50, EndNS: 60, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 1}},
		},
	}
	if anoms := CheckM4ElleHistory(blindRegOverlap, true); len(anoms) != 0 {
		t.Fatalf("overlapping blind register writers falsely flagged: %+v", anoms)
	}

	// 3. Writer key & op-kind mismatch validation (including preventing mismatched promotion).
	wrongKeyReg := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleWriteReg, Key: "r/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 30, EndNS: 40, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadReg, Key: "r/1", HasObservedReg: true, ObservedReg: 1}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(wrongKeyReg, true), "G1a") {
		t.Fatalf("expected G1a anomaly when reading r/0 value on r/1")
	}

	wrongKindListToReg := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Ambiguous: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "r/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 30, EndNS: 40, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 1}},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(wrongKindListToReg, true), "G1a") {
		t.Fatalf("expected G1a anomaly when reading list append value as register")
	}

	// 4. Transaction-internal read consistency (read-your-own-writes).
	internalRegAbsent := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 1},
				{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: false},
			},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(internalRegAbsent, true), "internal") {
		t.Fatalf("expected internal anomaly for write r/0=1 followed by read r/0=absent in same txn")
	}

	internalListMissing := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleAppend, Key: "l/0", Val: 1},
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: nil},
			},
		},
	}
	if !hasElleAnomalyKind(CheckM4ElleHistory(internalListMissing, true), "internal") {
		t.Fatalf("expected internal anomaly for append l/0=1 followed by empty list read in same txn")
	}

	// 5. Lost-append completeness applies ONLY to FinalAudit observations:
	//    valid serial history append 1; read [1]; append 2 (no FinalAudit) must pass.
	noFinalAuditSerial := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 25, EndNS: 35, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1}}},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 40, EndNS: 50, Committed: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 2}},
		},
	}
	if anoms := CheckM4ElleHistory(noFinalAuditSerial, true); len(anoms) != 0 {
		t.Fatalf("valid serial history without FinalAudit falsely flagged: %+v", anoms)
	}

	// 6. Ambiguous transaction EndNS must NOT act as an RT predecessor upper bound
	//    (neither in direct RT check nor interval-DAG RT check).
	ambigRTValid := []M4ElleTxn{
		{
			TxnID: 1, ClientID: 0, StartNS: 10, EndNS: 20, Ambiguous: true,
			Ops: []M4ElleOp{{Kind: M4ElleAppend, Key: "l/0", Val: 1}},
		},
		{
			TxnID: 2, ClientID: 1, StartNS: 25, EndNS: 35, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: nil},
				{Kind: M4ElleWriteReg, Key: "r/0", Val: 10},
			},
		},
		{
			TxnID: 3, ClientID: 2, StartNS: 40, EndNS: 50, Committed: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadReg, Key: "r/0", HasObservedReg: true, ObservedReg: 10},
				{Kind: M4ElleAppend, Key: "l/1", Val: 2},
			},
		},
		{
			TxnID: 4, ClientID: 3, StartNS: 60, EndNS: 70, Committed: true, FinalAudit: true,
			Ops: []M4ElleOp{
				{Kind: M4ElleReadList, Key: "l/0", ObservedList: []int{1}},
				{Kind: M4ElleReadList, Key: "l/1", ObservedList: []int{2}},
			},
		},
	}
	if anoms := CheckM4ElleHistory(ambigRTValid, true); len(anoms) != 0 {
		t.Fatalf("ambiguous txn EndNS falsely used as RT upper bound: %+v", anoms)
	}
}

func TestVerifyM4OLAPPlanResult_RejectsDuplicateCategories(t *testing.T) {
	expCount := map[string]int64{"alpha": 2, "beta": 2, "gamma": 2}
	expSum := map[string]float64{"alpha": 20, "beta": 40, "gamma": 60}

	valid := distexec.PlanResult{
		Rows: []map[string]any{
			{"category": "alpha", "cnt": int64(2), "total_amount": 20.0, "avg_amount": 10.0},
			{"category": "beta", "cnt": int64(2), "total_amount": 40.0, "avg_amount": 20.0},
			{"category": "gamma", "cnt": int64(2), "total_amount": 60.0, "avg_amount": 30.0},
		},
	}
	if !verifyM4OLAPPlanResult(valid, expCount, expSum) {
		t.Fatalf("verifyM4OLAPPlanResult(valid) = false, want true")
	}

	dupAlpha := distexec.PlanResult{
		Rows: []map[string]any{
			{"category": "alpha", "cnt": int64(2), "total_amount": 20.0, "avg_amount": 10.0},
			{"category": "alpha", "cnt": int64(2), "total_amount": 20.0, "avg_amount": 10.0},
			{"category": "beta", "cnt": int64(2), "total_amount": 40.0, "avg_amount": 20.0},
		},
	}
	if verifyM4OLAPPlanResult(dupAlpha, expCount, expSum) {
		t.Fatalf("verifyM4OLAPPlanResult(duplicate alpha missing gamma) = true, want false")
	}
}

func TestResolveM4ElleEDNPath_DirectoryAndFileSupport(t *testing.T) {
	if got := ResolveM4ElleEDNPath("   "); got != "" {
		t.Fatalf("ResolveM4ElleEDNPath(blank) = %q, want empty", got)
	}
	dir := t.TempDir()
	wantDirFile := filepath.Join(dir, "m4_elle_history.edn")
	if got := ResolveM4ElleEDNPath(dir); got != wantDirFile {
		t.Fatalf("ResolveM4ElleEDNPath(existing dir) = %q, want %q", got, wantDirFile)
	}
	trailing := filepath.Join(dir, "newdir") + string(os.PathSeparator)
	wantTrailing := filepath.Join(dir, "newdir", "m4_elle_history.edn")
	if got := ResolveM4ElleEDNPath(trailing); got != wantTrailing {
		t.Fatalf("ResolveM4ElleEDNPath(trailing slash dir) = %q, want %q", got, wantTrailing)
	}
	explicit := filepath.Join(dir, "custom.edn")
	if got := ResolveM4ElleEDNPath(explicit); got != explicit {
		t.Fatalf("ResolveM4ElleEDNPath(explicit file) = %q, want %q", got, explicit)
	}
}

func hasElleAnomalyKind(anomalies []M4ElleAnomaly, kind string) bool {
	for _, a := range anomalies {
		if a.Kind == kind {
			return true
		}
	}
	return false
}
