package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/cockroachdb/pebble"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
)

// TestDensityCodecMatrixHelperProcess lets the test suite execute the real
// subprocess worker entry point (-cell / -phase) inside fresh OS child
// processes without invoking `go build` during `go test -race`.
func TestDensityCodecMatrixHelperProcess(t *testing.T) {
	if os.Getenv("DENSITY_MATRIX_TEST_HELPER") != "1" {
		return
	}
	args := os.Args
	sep := -1
	for i, a := range args {
		if a == "--" {
			sep = i
			break
		}
	}
	if sep < 0 || sep+1 >= len(args) {
		fmt.Fprintln(os.Stderr, "helper process missing -- separator")
		os.Exit(2)
	}
	if err := runCLI(context.Background(), args[sep+1:]); err != nil {
		fmt.Fprintf(os.Stderr, "helper worker error: %v\n", err)
		os.Exit(1)
	}
	os.Exit(0)
}

func buildSyntheticLevelDBFixture(t *testing.T, dir string, totalKeys int) CorpusSummary {
	t.Helper()
	db, err := leveldb.OpenFile(dir, &opt.Options{
		Compression:          opt.SnappyCompression,
		BlockSize:            64 << 10,
		BlockRestartInterval: 256,
	})
	if err != nil {
		t.Fatalf("open synthetic source leveldb: %v", err)
	}
	closed := false
	defer func() {
		if !closed {
			_ = db.Close()
		}
	}()

	prefixes := []string{
		"s/k:bank/balances/celestia1",
		"s/k:staking/delegations/celestia1",
		"s/k:auth/accounts/celestia1",
		"s/k:ibc/commitments/ports/transfer/channels/channel-",
		"s/k:blob/shares/height/",
	}

	batch := new(leveldb.Batch)
	var kbuf [8]byte
	for i := 0; i < totalKeys; i++ {
		prefix := prefixes[i%len(prefixes)]
		binary.BigEndian.PutUint64(kbuf[:], uint64(i))
		key := fmt.Sprintf("%s%08x/slot/%06d", prefix, i*2654435761&0xffffffff, i)

		var val []byte
		switch {
		case i%50 == 0:
			// Explicit zero-length value edge case (Cosmos/Celestia state-export).
			val = []byte{}
		case i%17 == 0:
			// Larger structured compressible value (> 1 KiB) to exercise value_vlog.
			var b bytes.Buffer
			fmt.Fprintf(&b, `{"module":"%s","height":11361263,"account":"celestia1%016x","denom":"utia","amount":"%d","memo":"`, prefix, i, 1000000+i*17)
			for r := 0; r < 24; r++ {
				fmt.Fprintf(&b, "validator_delegation_share_%02d_%04x;", r, (i+r)%256)
			}
			b.WriteString(`"}`)
			val = b.Bytes()
		default:
			// Medium structured state value (~96-160 bytes) stored inline / outer-leaf.
			val = []byte(fmt.Sprintf(`{"type":"cosmos-sdk/Account","seq":%d,"num":%d,"addr":"celestia1%012x","coins":[{"denom":"utia","amount":"%d"}]}`, i%1024, i, i*31, 500+i))
		}

		batch.Put([]byte(key), val)
		if batch.Len() >= 2000 {
			if err := db.Write(batch, &opt.WriteOptions{Sync: false}); err != nil {
				t.Fatalf("write synthetic batch: %v", err)
			}
			batch.Reset()
		}
	}
	if batch.Len() > 0 {
		if err := db.Write(batch, &opt.WriteOptions{Sync: false}); err != nil {
			t.Fatalf("write final synthetic batch: %v", err)
		}
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close synthetic source leveldb: %v", err)
	}
	closed = true

	// Reopen read-only to compute authoritative summary (and ensure Close() above isn't doubled).
	summary, err := scanLevelDBCorpus(dir, 0)
	if err != nil {
		t.Fatalf("scan synthetic source leveldb: %v", err)
	}
	return summary
}

func TestExtractOuterLeafStatsFromDBStats(t *testing.T) {
	stats := map[string]string{
		"treedb.cache.vlog_outer_leaf_codec.raw_bytes.none":      "131072",
		"treedb.cache.vlog_outer_leaf_codec.stored_bytes.none":   "45000",
		"treedb.cache.vlog_outer_leaf_codec.frames.none":         "4",
		"treedb.cache.vlog_outer_leaf_codec.raw_bytes.lz4":       "65536",
		"treedb.cache.vlog_outer_leaf_codec.stored_bytes.lz4":    "24000",
		"treedb.cache.vlog_outer_leaf_codec.frames.lz4":          "2",
		"treedb.cache.vlog_payload_kind.raw_bytes.outer_leaf":    "196608",
		"treedb.cache.vlog_payload_kind.stored_bytes.outer_leaf": "69000",
		"treedb.cache.vlog_payload_kind.frames.outer_leaf":       "6",
		"treedb.cache.vlog_block.k.count.minlz":                  "10",
		"treedb.cache.vlog_block.k.avg.minlz":                    "16.000",
		"treedb.cache.vlog_block.ratio.minlz":                    "0.351000",
		"treedb.cache.vlog_block.k.count.zstd":                   "4",
		"treedb.cache.vlog_block.k.avg.zstd":                     "32.000",
		"treedb.cache.vlog_block.ratio.zstd":                     "0.224000",
		"treedb.leaf_generation.bytes.total":                     "69000",
		"treedb.leaf_generation.files.total":                     "2",
	}

	got := extractOuterLeafStats(stats)
	if got.OuterLeafCodecFrames != 6 {
		t.Fatalf("OuterLeafCodecFrames=%d, want 6", got.OuterLeafCodecFrames)
	}
	if got.OuterLeafCodecRawBytes != 196608 {
		t.Fatalf("OuterLeafCodecRawBytes=%d, want 196608", got.OuterLeafCodecRawBytes)
	}
	if got.OuterLeafCodecStoredBytes != 69000 {
		t.Fatalf("OuterLeafCodecStoredBytes=%d, want 69000", got.OuterLeafCodecStoredBytes)
	}
	if got.AvgRawBytesPerFrame <= 0 || got.AvgCompressedBytesPerFrame <= 0 {
		t.Fatalf("expected positive avg frame bytes, got %+v", got)
	}
	wantRatio := float64(69000) / float64(196608)
	if diff := got.RhoLeaf - wantRatio; diff < -1e-6 || diff > 1e-6 {
		t.Fatalf("RhoLeaf=%.6f, want %.6f", got.RhoLeaf, wantRatio)
	}
	if got.LeafGenerationTotalBytes != 69000 || got.LeafGenerationTotalFiles != 2 {
		t.Fatalf("unexpected leaf_generation totals: %+v", got)
	}
	if got.VlogBlockMetrics["minlz"].Frames != 10 || got.VlogBlockMetrics["zstd"].Frames != 4 {
		t.Fatalf("unexpected vlog_block metrics: %+v", got.VlogBlockMetrics)
	}
}

func TestDensityCodecMatrix_AllCellsSubprocessIsolation(t *testing.T) {
	tmp := t.TempDir()
	srcDir := filepath.Join(tmp, "source_application.db")
	workDir := filepath.Join(tmp, "work")
	pprofDir := filepath.Join(tmp, "pprof")

	// Build a synthetic LevelDB fixture with zero-length values and varied sizes.
	srcSummary := buildSyntheticLevelDBFixture(t, srcDir, 4000)
	if srcSummary.Keys != 4000 {
		t.Fatalf("expected 4000 source keys, got %d", srcSummary.Keys)
	}
	if srcSummary.ZeroLenValues == 0 {
		t.Fatalf("expected synthetic fixture to include zero-length values")
	}

	// Snapshot source directory files to guarantee read-only immutability.
	srcFilesBefore := snapshotDirFileStats(t, srcDir)

	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("os.Executable: %v", err)
	}

	cfg := MatrixConfig{
		SourceDir:      srcDir,
		WorkDir:        workDir,
		PprofDir:       pprofDir,
		Cells:          DefaultCellOrder(),
		SelfBin:        exe,
		SelfPrefixArgs: []string{"-test.run=^TestDensityCodecMatrixHelperProcess$", "--"},
		SelfExtraEnv:   []string{"DENSITY_MATRIX_TEST_HELPER=1"},
		KeepDBs:        false,
	}

	report, err := runMatrix(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runMatrix failed: %v", err)
	}

	// Verify read-only source was untouched.
	srcFilesAfter := snapshotDirFileStats(t, srcDir)
	if srcFilesBefore != srcFilesAfter {
		t.Fatalf("source corpus modified!\nbefore:\n%s\nafter:\n%s", srcFilesBefore, srcFilesAfter)
	}

	if report.Source.Keys != srcSummary.Keys || report.Source.SHA256 != srcSummary.SHA256 {
		t.Fatalf("matrix source summary mismatch: got %+v, want %+v", report.Source, srcSummary)
	}
	if len(report.Cells) != 6 {
		t.Fatalf("expected 6 cells, got %d", len(report.Cells))
	}

	parentPID := os.Getpid()
	byName := make(map[string]CellReport, len(report.Cells))
	for _, c := range report.Cells {
		byName[c.Cell] = c

		// Subprocess isolation checks.
		if c.Rebuild.PID == 0 || c.Rebuild.PID == parentPID {
			t.Errorf("cell %s rebuild did not run in a fresh child process (pid=%d, parent=%d)", c.Cell, c.Rebuild.PID, parentPID)
		}
		if c.Rebuild.PeakRSSBytes <= 0 {
			t.Errorf("cell %s rebuild PeakRSSBytes=%d, want > 0", c.Cell, c.Rebuild.PeakRSSBytes)
		}
		if c.Rebuild.DiskBytes <= 0 {
			t.Errorf("cell %s rebuild DiskBytes=%d, want > 0", c.Cell, c.Rebuild.DiskBytes)
		}

		if c.Cell == CellPebbleZSTD && c.UpstreamBugBlocked {
			// Explicit #121 contingency: Pebble v1.1.5 ZSTD may fail on compact/reopen.
			if c.UpstreamBugError == "" {
				t.Errorf("pebble-zstd marked UpstreamBugBlocked but UpstreamBugError is empty")
			}
			t.Logf("pebble-zstd hit documented Pebble v1.1.5 upstream bug: phase=%s err=%s", c.UpstreamBugPhase, c.UpstreamBugError)
			continue
		}

		if c.Compact.PID == 0 || c.Compact.PID == parentPID || c.Compact.PID == c.Rebuild.PID {
			t.Errorf("cell %s compact did not run in an isolated child process (compact=%d rebuild=%d parent=%d)", c.Cell, c.Compact.PID, c.Rebuild.PID, parentPID)
		}
		if c.Verify.PID == 0 || c.Verify.PID == parentPID || c.Verify.PID == c.Compact.PID || c.Verify.PID == c.Rebuild.PID {
			t.Errorf("cell %s verify did not run in an isolated child process (verify=%d compact=%d rebuild=%d)", c.Cell, c.Verify.PID, c.Compact.PID, c.Rebuild.PID)
		}
		if c.Compact.PeakRSSBytes <= 0 {
			t.Errorf("cell %s compact PeakRSSBytes=%d, want > 0", c.Cell, c.Compact.PeakRSSBytes)
		}
		if !c.Verify.ParityOK {
			t.Errorf("cell %s failed parity verification: err=%s keys=%d/%d sha=%s/%s",
				c.Cell, c.Verify.Error, c.Verify.Keys, srcSummary.Keys, c.Verify.SHA256, srcSummary.SHA256)
		}
		if c.Verify.ZeroLenValues != srcSummary.ZeroLenValues {
			t.Errorf("cell %s zero-len values=%d, want %d", c.Cell, c.Verify.ZeroLenValues, srcSummary.ZeroLenValues)
		}
	}

	// Verify GOMEMLIMIT=1GiB isolation on treedb-zstd-bounded vs unconstrained.
	bounded := byName[CellTreeDBZSTDBounded]
	if bounded.Rebuild.GOMEMLIMIT != "1GiB" {
		t.Errorf("treedb-zstd-bounded rebuild GOMEMLIMIT=%q, want 1GiB", bounded.Rebuild.GOMEMLIMIT)
	}
	unconstrained := byName[CellTreeDBZSTDUnconstrained]
	if unconstrained.Rebuild.GOMEMLIMIT == "1GiB" {
		t.Errorf("treedb-zstd-unconstrained rebuild unexpectedly inherited GOMEMLIMIT=1GiB")
	}

	// Verify peak rebuild heap pprof files were emitted for both ZSTD cells.
	for _, cell := range []string{CellTreeDBZSTDUnconstrained, CellTreeDBZSTDBounded} {
		rep := byName[cell]
		if rep.Rebuild.PeakHeapProfilePath == "" {
			t.Errorf("cell %s missing PeakHeapProfilePath", cell)
			continue
		}
		fi, err := os.Stat(rep.Rebuild.PeakHeapProfilePath)
		if err != nil || fi.Size() == 0 {
			t.Errorf("cell %s peak heap profile invalid (%q): err=%v", cell, rep.Rebuild.PeakHeapProfilePath, err)
		}
	}

	// Verify TreeDB outer-leaf frame stats & index.db share extraction on both
	// treedb-zstd-unconstrained and treedb-minlz.
	for _, cell := range []string{CellTreeDBZSTDUnconstrained, CellTreeDBMinLZ} {
		rep := byName[cell]
		if rep.Compact.DiskBreakdown.IndexDBBytes <= 0 {
			t.Errorf("cell %s missing index.db bytes in DiskBreakdown: %+v", cell, rep.Compact.DiskBreakdown)
		}
		if rep.Compact.DiskBreakdown.IndexDBShare <= 0 || rep.Compact.DiskBreakdown.IndexDBShare >= 1 {
			t.Errorf("cell %s invalid IndexDBShare=%.6f", cell, rep.Compact.DiskBreakdown.IndexDBShare)
		}
		hasRebuildLeafStats := rep.Rebuild.OuterLeafStats.OuterLeafCodecFrames > 0 ||
			rep.Rebuild.OuterLeafStats.PayloadKindOuterLeafFrames > 0 ||
			rep.Rebuild.OuterLeafStats.LeafGenerationTotalBytes > 0
		hasCompactLeafStats := rep.Compact.LeafPackSummary.LeafFramesWritten > 0 ||
			rep.Compact.OuterLeafStats.LeafGenerationTotalBytes > 0
		if !hasRebuildLeafStats && !hasCompactLeafStats {
			t.Errorf("cell %s missing outer-leaf frame/generation stats: rebuild=%+v compact=%+v pack=%+v",
				cell, rep.Rebuild.OuterLeafStats, rep.Compact.OuterLeafStats, rep.Compact.LeafPackSummary)
		}
		if rep.Compact.LeafVLogFrameScan.Frames <= 0 || rep.Compact.LeafVLogFrameScan.StrippedRawBytes <= 0 || rep.Compact.LeafVLogFrameScan.CompressedPayloadBytes <= 0 {
			t.Errorf("cell %s missing post-compact leaf_vlog frame scan stats: %+v", cell, rep.Compact.LeafVLogFrameScan)
		}
	}

	// Verify treedb-zstd-unconstrained actually promoted leaf_vlog to ZSTD frames.
	zstdFrames := unconstrained.Compact.LeafVLogFrameScan.CodecFrames["zstd"] +
		unconstrained.Compact.LeafVLogFrameScan.CodecFrames["zstd_dict"] +
		unconstrained.Compact.LeafVLogFrameScan.CodecFrames["zstd_bytesplit4"]
	if zstdFrames == 0 {
		t.Errorf("treedb-zstd-unconstrained expected ZSTD leaf_vlog frames after CompressionGoalStorageDense CompactStorageFull, got %+v",
			unconstrained.Compact.LeafVLogFrameScan.CodecFrames)
	}

	// Verify treedb-minlz stayed free of ZSTD frames in leaf_vlog.
	minlzRep := byName[CellTreeDBMinLZ]
	if strings.Contains(strings.ToLower(minlzRep.Compact.LeafPackSummary.WinnerCodec), "zstd") {
		t.Errorf("treedb-minlz unexpectedly used ZSTD winner codec: %q", minlzRep.Compact.LeafPackSummary.WinnerCodec)
	}
	if minlzRep.Compact.LeafVLogFrameScan.CodecFrames["zstd"] > 0 || minlzRep.Compact.LeafVLogFrameScan.CodecFrames["zstd_dict"] > 0 {
		t.Errorf("treedb-minlz unexpectedly emitted ZSTD leaf_vlog frames: %+v", minlzRep.Compact.LeafVLogFrameScan.CodecFrames)
	}
}

// TestPebbleZSTD_ReopenBehavior directly exercises Pebble v1.1.5 ZSTD at 64 KiB
// blocks with zero-length values, full compaction, and reopen scan so any
// upstream bug ("pebble/table: decompressed into unexpected buffer") is caught
// and classified deterministically.
func TestPebbleZSTD_ReopenBehavior(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "pebble_zstd")
	opts := pebbleOptionsForCell(CellPebbleZSTD)
	db, err := pebble.Open(dir, opts)
	if err != nil {
		t.Fatalf("pebble.Open: %v", err)
	}
	b := db.NewBatch()
	for i := 0; i < 2000; i++ {
		k := []byte(fmt.Sprintf("s/k:bank/balances/celestia1%012x/%06d", i, i))
		var v []byte
		if i%25 == 0 {
			v = []byte{}
		} else {
			v = []byte(fmt.Sprintf(`{"denom":"utia","amount":"%d","pad":"%s"}`, i*100, strings.Repeat("abcdef0123456789", 8)))
		}
		if err := b.Set(k, v, pebble.NoSync); err != nil {
			t.Fatalf("batch.Set: %v", err)
		}
	}
	if err := b.Commit(pebble.NoSync); err != nil {
		t.Fatalf("batch.Commit: %v", err)
	}
	_ = b.Close()
	if err := db.Flush(); err != nil {
		t.Fatalf("db.Flush: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("db.Close: %v", err)
	}

	// Reopen and run full compact + scan.
	db2, err := pebble.Open(dir, pebbleOptionsForCell(CellPebbleZSTD))
	if err != nil {
		t.Fatalf("pebble.Open(reopen): %v", err)
	}
	compactErr := compactPebbleFull(db2)
	closeErr := db2.Close()
	if compactErr != nil {
		if isPebbleZSTDUpstreamBug(compactErr) {
			t.Logf("captured expected Pebble v1.1.5 ZSTD upstream bug during compact: %v", compactErr)
			return
		}
		t.Fatalf("compactPebbleFull unexpected error: %v", compactErr)
	}
	if closeErr != nil {
		t.Fatalf("db2.Close: %v", closeErr)
	}

	roOpts := pebbleOptionsForCell(CellPebbleZSTD)
	roOpts.ReadOnly = true
	db3, err := pebble.Open(dir, roOpts)
	if err != nil {
		if isPebbleZSTDUpstreamBug(err) {
			t.Logf("captured expected Pebble v1.1.5 ZSTD upstream bug during reopen: %v", err)
			return
		}
		t.Fatalf("pebble.Open(ro): %v", err)
	}
	defer func() { _ = db3.Close() }()

	summary, scanErr := scanPebbleDB(db3, 0)
	if scanErr != nil {
		if isPebbleZSTDUpstreamBug(scanErr) {
			t.Logf("captured expected Pebble v1.1.5 ZSTD upstream bug during scan: %v", scanErr)
			return
		}
		t.Fatalf("scanPebbleDB unexpected error: %v", scanErr)
	}
	if summary.Keys != 2000 {
		t.Fatalf("pebble-zstd scan keys=%d, want 2000", summary.Keys)
	}
}

func snapshotDirFileStats(t *testing.T, dir string) string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatalf("ReadDir(%s): %v", dir, err)
	}
	var b strings.Builder
	for _, e := range entries {
		info, err := e.Info()
		if err != nil {
			t.Fatalf("Info(%s): %v", e.Name(), err)
		}
		fmt.Fprintf(&b, "%s:%d:%d\n", e.Name(), info.Size(), info.ModTime().UnixNano())
	}
	return b.String()
}
