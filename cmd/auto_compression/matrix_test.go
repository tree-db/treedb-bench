package main

import (
	"os"
	"path/filepath"
	"testing"
)

func baseValidCell(cellID, workloadID, controlID string) CellReceipt {
	return CellReceipt{
		SchemaVersion:       SchemaVersion,
		CellID:              cellID,
		WorkloadID:          workloadID,
		ControlID:           controlID,
		ActivationLabel:     ActivationLegacyControl,
		InputLabel:          "shared_input",
		InputManifestDigest: "manifest-aaa",
		LogicalSourceDigest: "source-111",
		RecordOrder:         "order-111",
		Profile:             "durable",
		DurabilityACK:       "sync",
		OutputDirRel:        "cells/" + cellID + "/db",
		LogicalOutputDigest: "out-999",
		PhysicalBytes:       4096,
		VlogAuditBytes:      4096,
		VlogAuditPresent:    true,
		RequestedCodec:      "lz4",
		ObservedPathway: ObservedPathway{
			PathwayLabel:  string(ActivationLegacyControl),
			DominantCodec: "lz4",
		},
	}
}

func TestAutoComparisonRejectsInvalidCells(t *testing.T) {
	// 1. Identical input labels with different source digests.
	cDigestA := baseValidCell("w1__a", "w1", "a")
	cDigestA.LogicalSourceDigest = "source-AAA"
	cDigestB := baseValidCell("w1__b", "w1", "b")
	cDigestB.LogicalSourceDigest = "source-BBB"

	// 2. Fallback posing as forced LZ4.
	cFallback := baseValidCell("w1__lz4_fallback", "w1", "block_lz4")
	cFallback.RequestedCodec = "lz4"
	cFallback.ObservedPathway.DominantCodec = "snappy"
	cFallback.ObservedPathway.FallbackDetected = true

	// 3. Successful write count followed by failed Close.
	cCloseFail := baseValidCell("w1__close_fail", "w1", "block_zstd")
	cCloseFail.RequestedCodec = "zstd"
	cCloseFail.ObservedPathway.DominantCodec = "zstd"
	cCloseFail.RecordCount = 64
	cCloseFail.CloseErr = "sync error on close"

	// Evaluate the three invalid conditions individually for fallback & closeFail,
	// and combined with the digest mismatch pair.
	sum := EvaluateSummary("test", []CellReceipt{cDigestA, cDigestB, cFallback, cCloseFail})
	if sum.Valid {
		t.Fatalf("expected invalid summary, got valid")
	}
	if !sum.RankingSuppressed {
		t.Fatalf("expected ranking to be suppressed when invalid cells exist")
	}
	ws := sum.Workloads[0]
	if ws.RankedPublicControlID != nil || ws.BestPublicControlID != "" {
		t.Fatalf("expected no ranking, got best=%q ranked=%v", ws.BestPublicControlID, ws.RankedPublicControlID)
	}
	// Verify all three failure classes are surfaced:
	// cDigestA+cDigestB fail input_label_source_digest_mismatch, cFallback fails fallback/mismatch, cCloseFail fails close_failed.
	var sawFallback, sawClose, sawDigest bool
	for _, c := range ws.Cells {
		for _, r := range c.InvalidReasons {
			if r == "unexpected_fallback" {
				sawFallback = true
			}
			if r == "close_failed: sync error on close" {
				sawClose = true
			}
			if r == "input_label_source_digest_mismatch" {
				sawDigest = true
			}
		}
	}
	if !sawDigest || !sawFallback || !sawClose {
		t.Fatalf("missing expected invalid reasons: digest=%t fallback=%t close=%t", sawDigest, sawFallback, sawClose)
	}
	if sum.InvalidCellCount < 3 {
		t.Fatalf("expected at least 3 invalid cells, got %d", sum.InvalidCellCount)
	}
}

func TestAutoComparisonPassingAndNegativePairs(t *testing.T) {
	// Passing pair: different physical output roots, identical full logical digests.
	a := baseValidCell("w__snappy", "w", "block_snappy")
	a.RequestedCodec = "snappy"
	a.ObservedPathway.DominantCodec = "snappy"
	a.OutputDirRel = "cells/runA/db"
	a.PhysicalBytes = 8192

	b := baseValidCell("w__zstd", "w", "block_zstd")
	b.RequestedCodec = "zstd"
	b.ObservedPathway.DominantCodec = "zstd"
	b.OutputDirRel = "cells/runB/db"
	b.PhysicalBytes = 4096

	pass := EvaluateSummary("pair-pass", []CellReceipt{a, b})
	if !pass.Valid || pass.RankingSuppressed {
		t.Fatalf("expected valid passing pair, got valid=%t suppressed=%t errs=%v", pass.Valid, pass.RankingSuppressed, pass.Errors)
	}
	if pass.Workloads[0].BestPublicControlID != "block_zstd" {
		t.Fatalf("expected block_zstd winner, got %q", pass.Workloads[0].BestPublicControlID)
	}

	// Negative pair: one changed value -> logical output digest mismatch.
	b.LogicalOutputDigest = "out-different"
	fail := EvaluateSummary("pair-fail", []CellReceipt{a, b})
	if fail.Valid || !fail.RankingSuppressed {
		t.Fatalf("expected invalid negative pair, got valid=%t suppressed=%t", fail.Valid, fail.RankingSuppressed)
	}
}

func TestAutoComparisonSyntheticActivationAndFixedFrameExclusion(t *testing.T) {
	// Staged candidate routed through legacy_control must be rejected even with matching output tag.
	c := baseValidCell("w__staged", "w", "default_auto")
	c.ActivationLabel = ActivationStagedCandidate
	c.Synthetic = true
	c.RequestedCodec = "auto"
	c.ObservedPathway.PathwayLabel = string(ActivationLegacyControl)
	c.ObservedPathway.DominantCodec = "zstd"
	validated := ValidateCell(c)
	if validated.Valid {
		t.Fatal("expected staged_candidate routed through legacy_control to be rejected")
	}

	// Fixed-frame receipt is retained separately and excluded from public-path ranking.
	pub := baseValidCell("w__pub", "w", "block_lz4")
	fixed := baseValidCell("w__fixed", "w", "fixed_frame_zstd_best")
	fixed.IsFixedFrameReceipt = true
	fixed.PhysicalBytes = 100 // smaller than pub, must NOT win public ranking
	fixed.RequestedCodec = "zstd"
	fixed.ObservedPathway.DominantCodec = "zstd"

	sum := EvaluateSummary("fixed-frame", []CellReceipt{pub, fixed})
	if !sum.Valid {
		t.Fatalf("expected valid summary, got errs=%v", sum.Errors)
	}
	ws := sum.Workloads[0]
	if ws.FixedFrameReceipts != 1 || ws.ValidPublicCells != 1 {
		t.Fatalf("unexpected counts: fixed=%d public=%d", ws.FixedFrameReceipts, ws.ValidPublicCells)
	}
	if ws.BestPublicControlID != "block_lz4" {
		t.Fatalf("fixed-frame receipt leaked into public ranking: best=%q", ws.BestPublicControlID)
	}
}

func TestNormalizeInputIdentityIgnoresRelocationPaths(t *testing.T) {
	w1 := ManifestWorkload{
		ID:              "frontier",
		Kind:            WorkloadManifestRestore,
		InputLabel:      "frontier_db",
		RestoreIdentity: "sha256:db4d54cd",
		ExpectedDigest:  "sha256:abcd",
		SourcePath:      "/tmp/copy-1/frontier.tar.gz",
		RestoredDir:     "/tmp/restore-1/db",
	}
	w2 := w1
	w2.SourcePath = "/mnt/archive/frontier.tar.gz"
	w2.RestoredDir = "/var/tmp/restore-2/db"
	if NormalizeInputIdentity(w1) != NormalizeInputIdentity(w2) {
		t.Fatal("relocation-only metadata changed normalized input identity")
	}
}

func TestRunCellSmokeAndFailureInjection(t *testing.T) {
	out := t.TempDir()
	w := DefaultSmokeWorkloads(42, 16)[0]
	recs := GenerateWorkload(w)
	ctrl := CodecControlSpec{
		ID:              "block_snappy",
		ActivationLabel: ActivationLegacyControl,
		Geometry:        "fixed",
		Compression:     "block",
		BlockCodec:      "snappy",
		DictTrainBytes:  -1,
		Profile:         "durable",
		DurabilityACK:   "sync",
	}

	okCell := RunCell(out, w, recs, ctrl, FailureInjection{})
	if !okCell.Valid {
		t.Fatalf("expected valid smoke cell, got reasons=%v", okCell.InvalidReasons)
	}
	if okCell.LogicalOutputDigest != okCell.LogicalSourceDigest {
		t.Fatalf("digest mismatch: out=%s src=%s", okCell.LogicalOutputDigest, okCell.LogicalSourceDigest)
	}

	// Failure injection: discarded close, read mismatch, stale result.
	if c := RunCell(out, w, recs, ctrl, FailureInjection{DiscardClose: true}); c.Valid {
		t.Fatal("expected discarded close to fail validation")
	}
	if c := RunCell(out, w, recs, ctrl, FailureInjection{ReadMismatch: true}); c.Valid {
		t.Fatal("expected read mismatch to fail validation")
	}
	if c := RunCell(out, w, recs, ctrl, FailureInjection{StaleResult: true}); c.Valid {
		t.Fatal("expected stale result to fail validation")
	}
}

func TestAutoComparisonReviewGuards(t *testing.T) {
	// 1. manifest_restore and manifest_records without records_file must be rejected.
	if _, err := ResolveWorkloadRecords(ManifestWorkload{ID: "r1", Kind: WorkloadManifestRestore, RestoredDir: "/tmp/db"}, ""); err == nil {
		t.Fatal("expected error for manifest_restore without records_file")
	}
	if _, err := ResolveWorkloadRecords(ManifestWorkload{ID: "r2", Kind: WorkloadManifestRecords}, ""); err == nil {
		t.Fatal("expected error for manifest_records without records_file")
	}
	if _, err := ResolveWorkloadRecords(ManifestWorkload{ID: "r3", Kind: WorkloadKind("bogus_kind")}, ""); err == nil {
		t.Fatal("expected error for unknown workload kind")
	}

	// LoadManifest rejects duplicate workload IDs before execution.
	dupPath := filepath.Join(t.TempDir(), "dup.json")
	dupJSON := `{"schema_version":"auto_compression/v1","name":"dup","workloads":[{"id":"same","kind":"mixed","input_label":"a"},{"id":"same","kind":"mixed","input_label":"b"}]}`
	if err := os.WriteFile(dupPath, []byte(dupJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadManifest(dupPath); err == nil {
		t.Fatal("expected error for duplicate workload id in manifest")
	}

	// LoadManifest rejects unsafe path-segment workload IDs before execution.
	badIDPath := filepath.Join(t.TempDir(), "bad_id.json")
	badIDJSON := `{"schema_version":"auto_compression/v1","name":"bad","workloads":[{"id":"group/./sample","kind":"mixed","input_label":"a"}]}`
	if err := os.WriteFile(badIDPath, []byte(badIDJSON), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadManifest(badIDPath); err == nil {
		t.Fatal("expected error for path-separator workload id in manifest")
	}

	// 2. Expected source digest mismatch must fail validation.
	c := baseValidCell("w__exp", "w", "block_lz4")
	c.ExpectedSourceDigest = "sha256:expected-digest"
	c.LogicalSourceDigest = "actual-different-digest"
	if v := ValidateCell(c); v.Valid {
		t.Fatal("expected expected_source_digest_mismatch to fail validation")
	}
	c.ExpectedSourceDigest = "sha256:source-111"
	c.LogicalSourceDigest = "source-111"
	if v := ValidateCell(c); !v.Valid {
		t.Fatalf("expected matching sha256-prefixed expected digest to pass, got %v", v.InvalidReasons)
	}

	// 3. BuildPlan honors manifest profile/ACK when CLI overrides are omitted.
	m := &InputManifest{
		SchemaVersion: SchemaVersion,
		Name:          "fast-manifest",
		Profile:       "fast",
		DurabilityACK: "relaxed",
		Workloads:     DefaultSmokeWorkloads(7, 8)[:1],
	}
	plan := BuildPlan("full", 0, 8, "", "", m)
	if plan.Controls[0].Profile != "fast" || plan.Controls[0].DurabilityACK != "relaxed" {
		t.Fatalf("manifest profile/ack ignored: got profile=%q ack=%q", plan.Controls[0].Profile, plan.Controls[0].DurabilityACK)
	}

	// 4. RunCell must not fabricate DominantCodec or PathwayLabel from the request.
	out := t.TempDir()
	w := DefaultSmokeWorkloads(42, 8)[0]
	recs := GenerateWorkload(w)
	ctrl := CodecControlSpec{
		ID:              "block_lz4",
		ActivationLabel: ActivationLegacyControl,
		Geometry:        "fixed",
		Compression:     "block",
		BlockCodec:      "lz4",
		DictTrainBytes:  -1,
		Profile:         "durable",
		DurabilityACK:   "sync",
	}
	rc := RunCell(out, w, recs, ctrl, FailureInjection{})
	if rc.ObservedPathway.DominantCodec != "" || rc.ObservedPathway.PathwayLabel != "" {
		t.Fatalf("RunCell fabricated observed pathway from request: %+v", rc.ObservedPathway)
	}
	if rc.ObservedPathway.EvidenceSource != "stats" && rc.ObservedPathway.EvidenceSource != "unavailable" {
		t.Fatalf("unexpected evidence_source: %q", rc.ObservedPathway.EvidenceSource)
	}

	// 5. vlogDirSizeBytes counts only value-log files, excluding WAL and index files.
	dbDir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dbDir, "wal"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dbDir, "wal", "0001.log"), make([]byte, 100), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dbDir, "index.db"), make([]byte, 200), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, ok, err := vlogDirSizeBytes(dbDir); err != nil || ok {
		t.Fatalf("expected no vlog bytes when only wal/index exist, got ok=%t err=%v", ok, err)
	}
	if err := os.MkdirAll(filepath.Join(dbDir, "value_log"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dbDir, "value_log", "0001.log"), make([]byte, 321), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dbDir, "maindb", "value_vlog"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dbDir, "maindb", "value_vlog", "value-l0-000001.log"), make([]byte, 123), 0o644); err != nil {
		t.Fatal(err)
	}
	vlogBytes, ok, err := vlogDirSizeBytes(dbDir)
	if err != nil || !ok || vlogBytes != 444 {
		t.Fatalf("vlogDirSizeBytes=%d ok=%t err=%v want 444,true,nil", vlogBytes, ok, err)
	}

	// 6. EngineCommit must not simply copy BenchCommit.
	if rc.EngineModuleVersion == "v0.1.24" && rc.EngineCommit != "unknown" {
		t.Fatalf("expected EngineCommit=unknown for tagged module v0.1.24, got %q", rc.EngineCommit)
	}
}
