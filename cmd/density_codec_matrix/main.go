package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/cockroachdb/pebble"
	"github.com/syndtr/goleveldb/leveldb"
	"github.com/syndtr/goleveldb/leveldb/opt"
	"github.com/syndtr/goleveldb/leveldb/util"
	treedb "treedb.dev"
)

const (
	CellTreeDBZSTDUnconstrained = "treedb-zstd-unconstrained"
	CellTreeDBZSTDBounded       = "treedb-zstd-bounded"
	CellTreeDBMinLZ             = "treedb-minlz"
	CellPebbleZSTD              = "pebble-zstd"
	CellPebbleSnappy            = "pebble-snappy"
	CellGoLevelDBSnappy         = "goleveldb-snappy"

	unconstrainedBatchKeys  = 50_000
	unconstrainedBatchBytes = 32 << 20

	boundedBatchKeys      = 10_000
	boundedBatchBytes     = 8 << 20
	boundedFlushThreshold = 16 << 20
	boundedGoMemLimit     = "1GiB"

	matchedBlockSizeBytes = 64 << 10
	pebbleTargetFileSize  = 64 << 20
	goleveldbRestartIntvl = 256
	defaultMaxKeys        = 0
	gibBytes              = float64(1 << 30)
	mibBytes              = float64(1 << 20)
)

func DefaultCellOrder() []string {
	return []string{
		CellTreeDBZSTDUnconstrained,
		CellTreeDBZSTDBounded,
		CellTreeDBMinLZ,
		CellPebbleZSTD,
		CellPebbleSnappy,
		CellGoLevelDBSnappy,
	}
}

type MatrixConfig struct {
	SourceDir      string
	WorkDir        string
	PprofDir       string
	ReportJSONPath string
	ReportMDPath   string
	Cells          []string
	SelfBin        string
	SelfPrefixArgs []string
	SelfExtraEnv   []string
	MaxKeys        int
	KeepDBs        bool
}

type CorpusSummary struct {
	Dir           string  `json:"dir"`
	DiskBytes     int64   `json:"disk_bytes"`
	Keys          int64   `json:"keys"`
	RawKeyBytes   int64   `json:"raw_key_bytes"`
	RawValueBytes int64   `json:"raw_value_bytes"`
	ZeroLenValues int64   `json:"zero_len_values"`
	SHA256        string  `json:"sha256"`
	ScanWallSec   float64 `json:"scan_wall_sec"`
}

type DiskBreakdown struct {
	TotalBytes     int64   `json:"total_bytes"`
	IndexDBBytes   int64   `json:"index_db_bytes"`
	IndexDBShare   float64 `json:"index_db_share"`
	LeafVLogBytes  int64   `json:"leaf_vlog_bytes"`
	ValueVLogBytes int64   `json:"value_vlog_bytes"`
	WALBytes       int64   `json:"wal_bytes"`
	OtherBytes     int64   `json:"other_bytes"`
}

type OuterLeafCodecBreakdownEntry struct {
	RawBytes    uint64  `json:"raw_bytes"`
	StoredBytes uint64  `json:"stored_bytes"`
	Frames      uint64  `json:"frames"`
	StoredRatio float64 `json:"stored_ratio,omitempty"`
}

type VlogBlockCodecMetric struct {
	Frames       uint64  `json:"frames"`
	MaxK         uint64  `json:"max_k"`
	AvgK         float64 `json:"avg_k,omitempty"`
	Ratio        float64 `json:"ratio,omitempty"`
	RatioSamples uint64  `json:"ratio_samples,omitempty"`
}

type OuterLeafStats struct {
	OuterLeafCodecRawBytes     uint64                                  `json:"outer_leaf_codec_raw_bytes"`
	OuterLeafCodecStoredBytes  uint64                                  `json:"outer_leaf_codec_stored_bytes"`
	OuterLeafCodecFrames       uint64                                  `json:"outer_leaf_codec_frames"`
	OuterLeafCodecByKind       map[string]OuterLeafCodecBreakdownEntry `json:"outer_leaf_codec_by_kind,omitempty"`
	PayloadKindOuterLeafRaw    uint64                                  `json:"payload_kind_outer_leaf_raw_bytes"`
	PayloadKindOuterLeafStored uint64                                  `json:"payload_kind_outer_leaf_stored_bytes"`
	PayloadKindOuterLeafFrames uint64                                  `json:"payload_kind_outer_leaf_frames"`
	PayloadSplitOuterLeafRaw   uint64                                  `json:"payload_split_outer_leaf_raw_bytes"`
	PayloadSplitOuterLeafStore uint64                                  `json:"payload_split_outer_leaf_stored_bytes"`
	PayloadSplitOuterLeafRecs  uint64                                  `json:"payload_split_outer_leaf_records"`
	AvgRawBytesPerFrame        float64                                 `json:"avg_raw_bytes_per_frame,omitempty"`
	AvgCompressedBytesPerFrame float64                                 `json:"avg_compressed_bytes_per_frame,omitempty"`
	RhoLeaf                    float64                                 `json:"rho_leaf,omitempty"`
	LeafGenerationTotalBytes   uint64                                  `json:"leaf_generation_total_bytes"`
	LeafGenerationTotalFiles   uint64                                  `json:"leaf_generation_total_files"`
	LeafGenerationCurrentBytes uint64                                  `json:"leaf_generation_current_bytes"`
	VlogBlockMetrics           map[string]VlogBlockCodecMetric         `json:"vlog_block_metrics,omitempty"`
	RawSelectedStats           map[string]string                       `json:"raw_selected_stats,omitempty"`
}

type LeafPackSummary struct {
	PackRuns                      int     `json:"pack_runs"`
	LeafPagesCopied               int64   `json:"leaf_pages_copied"`
	RawPageBytesCopied            int64   `json:"raw_page_bytes_copied"`
	LeafFramesWritten             int64   `json:"leaf_frames_written"`
	LeafFrameKChosen              int     `json:"leaf_frame_k_chosen"`
	MaxLeafFrameK                 int     `json:"max_leaf_frame_k"`
	WinnerCodec                   string  `json:"winner_codec,omitempty"`
	EffectiveIntent               string  `json:"effective_intent,omitempty"`
	SourceBytesTotal              int64   `json:"source_bytes_total"`
	SourceBytesLive               int64   `json:"source_bytes_live"`
	SourceBytesDead               int64   `json:"source_bytes_dead"`
	LeafGCDeletedFiles            int     `json:"leaf_gc_deleted_files"`
	LeafGCDeletedBytes            int64   `json:"leaf_gc_deleted_bytes"`
	CompactPhaseCount             int     `json:"compact_phase_count"`
	FullyCompacted                bool    `json:"fully_compacted"`
	RemainingLeafGCGenerations    int     `json:"remaining_leaf_gc_generations"`
	RemainingLeafPackGenerations  int     `json:"remaining_leaf_pack_generations"`
	RemainingVlogGCSegments       int     `json:"remaining_vlog_gc_segments"`
	RemainingVlogRewriteSegments  int     `json:"remaining_vlog_rewrite_segments"`
	VlogRewriteBytesAfter         int64   `json:"vlog_rewrite_bytes_after"`
	PostCompactLeafLivePages      int64   `json:"post_compact_leaf_live_pages"`
	PostCompactLeafBytesTotal     int64   `json:"post_compact_leaf_bytes_total"`
	PostCompactLeafBytesLive      int64   `json:"post_compact_leaf_bytes_live"`
	PackedAvgRawPageBytesPerFrame float64 `json:"packed_avg_raw_page_bytes_per_frame,omitempty"`
	PackedAvgCompressedPerFrame   float64 `json:"packed_avg_compressed_bytes_per_frame,omitempty"`
	PackedRhoLeafVs4KiBPages      float64 `json:"packed_rho_leaf_vs_4kib_pages,omitempty"`
}

type LeafVLogFrameScan struct {
	FilesScanned              int              `json:"files_scanned"`
	TotalFileBytes            int64            `json:"total_file_bytes"`
	Frames                    int64            `json:"frames"`
	K32Frames                 int64            `json:"k32_frames"`
	Pages                     int64            `json:"pages"`
	MinK                      int              `json:"min_k,omitempty"`
	MaxK                      int              `json:"max_k,omitempty"`
	AvgK                      float64          `json:"avg_k,omitempty"`
	Logical4KiBBytes          int64            `json:"logical_4kib_bytes"`
	StrippedRawBytes          int64            `json:"stripped_raw_bytes"`
	CompressedPayloadBytes    int64            `json:"compressed_payload_bytes"`
	TotalOnDiskFrameBytes     int64            `json:"total_on_disk_frame_bytes"`
	AvgStrippedRawPerFrame    float64          `json:"avg_stripped_raw_bytes_per_frame,omitempty"`
	AvgCompressedPerFrame     float64          `json:"avg_compressed_bytes_per_frame,omitempty"`
	AvgOnDiskBytesPerFrame    float64          `json:"avg_on_disk_bytes_per_frame,omitempty"`
	AvgStrippedRawPerK32Frame float64          `json:"avg_stripped_raw_bytes_per_k32_frame,omitempty"`
	AvgCompressedPerK32Frame  float64          `json:"avg_compressed_bytes_per_k32_frame,omitempty"`
	FreeGapStripRatio         float64          `json:"free_gap_strip_ratio,omitempty"`
	RhoLeafVsStripped         float64          `json:"rho_leaf_vs_stripped,omitempty"`
	RhoLeafVs4KiB             float64          `json:"rho_leaf_vs_4kib,omitempty"`
	CodecFrames               map[string]int64 `json:"codec_frames,omitempty"`
	CodecStrippedRawBytes     map[string]int64 `json:"codec_stripped_raw_bytes,omitempty"`
	CodecCompressedBytes      map[string]int64 `json:"codec_compressed_bytes,omitempty"`
}

type PhaseReport struct {
	Cell                 string            `json:"cell"`
	Phase                string            `json:"phase"`
	PID                  int               `json:"pid"`
	GOMEMLIMIT           string            `json:"gomemlimit,omitempty"`
	WallSec              float64           `json:"wall_sec"`
	PeakRSSBytes         int64             `json:"peak_rss_bytes"`
	ChildVmHWMBytes      int64             `json:"child_vmhwm_bytes,omitempty"`
	DiskBytes            int64             `json:"disk_bytes"`
	DiskBreakdown        DiskBreakdown     `json:"disk_breakdown"`
	Keys                 int64             `json:"keys,omitempty"`
	RawKeyBytes          int64             `json:"raw_key_bytes,omitempty"`
	RawValueBytes        int64             `json:"raw_value_bytes,omitempty"`
	ZeroLenValues        int64             `json:"zero_len_values,omitempty"`
	SHA256               string            `json:"sha256,omitempty"`
	ParityOK             bool              `json:"parity_ok,omitempty"`
	PeakHeapProfilePath  string            `json:"peak_heap_profile_path,omitempty"`
	EndHeapProfilePath   string            `json:"end_heap_profile_path,omitempty"`
	PeakGoHeapAllocBytes uint64            `json:"peak_go_heap_alloc_bytes,omitempty"`
	PeakGoHeapInuseBytes uint64            `json:"peak_go_heap_inuse_bytes,omitempty"`
	PeakGoHeapSysBytes   uint64            `json:"peak_go_heap_sys_bytes,omitempty"`
	OuterLeafStats       OuterLeafStats    `json:"outer_leaf_stats,omitempty"`
	LeafPackSummary      LeafPackSummary   `json:"leaf_pack_summary,omitempty"`
	LeafVLogFrameScan    LeafVLogFrameScan `json:"leaf_vlog_frame_scan,omitempty"`
	Error                string            `json:"error,omitempty"`
	UpstreamBugBlocked   bool              `json:"upstream_bug_blocked,omitempty"`
}

type CellReport struct {
	Cell               string      `json:"cell"`
	Engine             string      `json:"engine"`
	Codec              string      `json:"codec"`
	BlockSizeBytes     int         `json:"block_size_bytes"`
	Rebuild            PhaseReport `json:"rebuild"`
	Compact            PhaseReport `json:"compact"`
	Verify             PhaseReport `json:"verify"`
	UpstreamBugBlocked bool        `json:"upstream_bug_blocked,omitempty"`
	UpstreamBugPhase   string      `json:"upstream_bug_phase,omitempty"`
	UpstreamBugError   string      `json:"upstream_bug_error,omitempty"`
	FinalDiskBytes     int64       `json:"final_disk_bytes"`
	DeltaVsSourceBytes int64       `json:"delta_vs_source_bytes"`
	RatioVsRawPayload  float64     `json:"ratio_vs_raw_payload,omitempty"`
}

type MatrixReport struct {
	TimestampUTC string        `json:"timestamp_utc"`
	Host         string        `json:"host"`
	GoVersion    string        `json:"go_version"`
	GOOS         string        `json:"goos"`
	GOARCH       string        `json:"goarch"`
	CGOEnabled   bool          `json:"cgo_enabled"`
	Source       CorpusSummary `json:"source"`
	Cells        []CellReport  `json:"cells"`
}

func main() {
	if err := runCLI(context.Background(), os.Args[1:]); err != nil {
		fmt.Fprintf(os.Stderr, "density_codec_matrix: %v\n", err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string) error {
	fs := flag.NewFlagSet("density_codec_matrix", flag.ContinueOnError)
	srcDir := fs.String("src", "", "path to read-only LevelDB source application.db")
	workDir := fs.String("work-dir", "", "working directory for per-cell DBs and phase JSON")
	pprofDir := fs.String("pprof-dir", "", "optional directory to write peak rebuild heap pprof files")
	cellsCSV := fs.String("cells", strings.Join(DefaultCellOrder(), ","), "comma-separated cells to execute")
	cellName := fs.String("cell", "", "single-cell worker mode")
	phaseName := fs.String("phase", "", "single-phase worker mode: rebuild|compact|verify")
	dbDir := fs.String("db-dir", "", "cell DB directory (worker mode)")
	phaseOut := fs.String("phase-out", "", "JSON output path for phase report (worker mode)")
	expectedKeys := fs.Int64("expected-keys", 0, "expected key count for verify phase")
	expectedRawKeyBytes := fs.Int64("expected-raw-key-bytes", 0, "expected raw key bytes for verify phase")
	expectedRawValBytes := fs.Int64("expected-raw-val-bytes", 0, "expected raw value bytes for verify phase")
	expectedZeroLen := fs.Int64("expected-zero-len", 0, "expected zero-length values for verify phase")
	expectedSHA256 := fs.String("expected-sha256", "", "expected SHA-256 hex digest for verify phase")
	reportJSON := fs.String("report-json", "", "optional path to write matrix JSON report")
	reportMD := fs.String("report-md", "", "optional path to write matrix Markdown summary")
	selfBin := fs.String("self-bin", "", "optional path to binary for spawning child processes")
	maxKeys := fs.Int("max-keys", defaultMaxKeys, "optional key limit (0 = all keys)")
	keepDBs := fs.Bool("keep-dbs", false, "keep per-cell DB directories after verification")

	if err := fs.Parse(args); err != nil {
		return err
	}

	if *cellName != "" {
		return runWorkerPhase(ctx, workerArgs{
			Cell:                *cellName,
			Phase:               *phaseName,
			SourceDir:           *srcDir,
			DBDir:               *dbDir,
			PprofDir:            *pprofDir,
			PhaseOut:            *phaseOut,
			MaxKeys:             *maxKeys,
			ExpectedKeys:        *expectedKeys,
			ExpectedRawKeyBytes: *expectedRawKeyBytes,
			ExpectedRawValBytes: *expectedRawValBytes,
			ExpectedZeroLen:     *expectedZeroLen,
			ExpectedSHA256:      *expectedSHA256,
		})
	}

	if *srcDir == "" {
		return errors.New("-src is required")
	}
	if *workDir == "" {
		return errors.New("-work-dir is required")
	}
	var cells []string
	for _, raw := range strings.Split(*cellsCSV, ",") {
		c := strings.TrimSpace(raw)
		if c != "" {
			cells = append(cells, c)
		}
	}
	if len(cells) == 0 {
		cells = DefaultCellOrder()
	}

	exe := *selfBin
	if exe == "" {
		var err error
		exe, err = os.Executable()
		if err != nil {
			return fmt.Errorf("os.Executable: %w", err)
		}
	}

	report, err := runMatrix(ctx, MatrixConfig{
		SourceDir:      *srcDir,
		WorkDir:        *workDir,
		PprofDir:       *pprofDir,
		ReportJSONPath: *reportJSON,
		ReportMDPath:   *reportMD,
		Cells:          cells,
		SelfBin:        exe,
		MaxKeys:        *maxKeys,
		KeepDBs:        *keepDBs,
	})
	if err != nil {
		return err
	}
	fmt.Print(renderMatrixMarkdown(report))
	return nil
}

type workerArgs struct {
	Cell                string
	Phase               string
	SourceDir           string
	DBDir               string
	PprofDir            string
	PhaseOut            string
	MaxKeys             int
	ExpectedKeys        int64
	ExpectedRawKeyBytes int64
	ExpectedRawValBytes int64
	ExpectedZeroLen     int64
	ExpectedSHA256      string
}

func runMatrix(ctx context.Context, cfg MatrixConfig) (MatrixReport, error) {
	if err := os.MkdirAll(cfg.WorkDir, 0o755); err != nil {
		return MatrixReport{}, fmt.Errorf("mkdir work-dir: %w", err)
	}
	if cfg.PprofDir != "" {
		if err := os.MkdirAll(cfg.PprofDir, 0o755); err != nil {
			return MatrixReport{}, fmt.Errorf("mkdir pprof-dir: %w", err)
		}
	}

	srcSummary, err := scanLevelDBCorpus(cfg.SourceDir, cfg.MaxKeys)
	if err != nil {
		return MatrixReport{}, fmt.Errorf("scan source corpus: %w", err)
	}

	hostname, _ := os.Hostname()
	report := MatrixReport{
		TimestampUTC: time.Now().UTC().Format(time.RFC3339),
		Host:         hostname,
		GoVersion:    runtime.Version(),
		GOOS:         runtime.GOOS,
		GOARCH:       runtime.GOARCH,
		CGOEnabled:   isCGOEnabled(),
		Source:       srcSummary,
		Cells:        make([]CellReport, 0, len(cfg.Cells)),
	}

	for _, cell := range cfg.Cells {
		cellReport, err := runIsolatedCell(ctx, cfg, srcSummary, cell)
		if err != nil {
			return report, fmt.Errorf("cell %s: %w", cell, err)
		}
		report.Cells = append(report.Cells, cellReport)
	}

	if cfg.ReportJSONPath != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.ReportJSONPath), 0o755); err != nil {
			return report, err
		}
		raw, err := json.MarshalIndent(report, "", "  ")
		if err != nil {
			return report, err
		}
		if err := os.WriteFile(cfg.ReportJSONPath, raw, 0o644); err != nil {
			return report, err
		}
	}
	if cfg.ReportMDPath != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.ReportMDPath), 0o755); err != nil {
			return report, err
		}
		if err := os.WriteFile(cfg.ReportMDPath, []byte(renderMatrixMarkdown(report)), 0o644); err != nil {
			return report, err
		}
	}
	return report, nil
}

func runIsolatedCell(ctx context.Context, cfg MatrixConfig, src CorpusSummary, cell string) (CellReport, error) {
	engine, codec, blockSize, err := cellMetadata(cell)
	if err != nil {
		return CellReport{}, err
	}

	cellWork := filepath.Join(cfg.WorkDir, cell)
	dbDir := filepath.Join(cellWork, "db")
	if err := os.RemoveAll(dbDir); err != nil {
		return CellReport{}, fmt.Errorf("clean dbDir: %w", err)
	}
	if err := os.MkdirAll(cellWork, 0o755); err != nil {
		return CellReport{}, fmt.Errorf("mkdir cellWork: %w", err)
	}
	if !cfg.KeepDBs {
		defer func() { _ = os.RemoveAll(dbDir) }()
	}

	cr := CellReport{
		Cell:           cell,
		Engine:         engine,
		Codec:          codec,
		BlockSizeBytes: blockSize,
	}

	// Phase 1: rebuild in fresh child process.
	rebuildRep, err := invokePhaseSubprocess(ctx, cfg, src, cell, "rebuild", dbDir, filepath.Join(cellWork, "phase_rebuild.json"))
	cr.Rebuild = rebuildRep
	if err != nil {
		if cell == CellPebbleZSTD && (rebuildRep.UpstreamBugBlocked || isPebbleZSTDUpstreamBug(err)) {
			cr.UpstreamBugBlocked = true
			cr.UpstreamBugPhase = "rebuild"
			cr.UpstreamBugError = firstNonEmpty(rebuildRep.Error, err.Error())
			cr.FinalDiskBytes = rebuildRep.DiskBytes
			cr.DeltaVsSourceBytes = cr.FinalDiskBytes - src.DiskBytes
			return cr, nil
		}
		return cr, fmt.Errorf("rebuild phase: %w", err)
	}

	// Phase 2: compact in fresh child process.
	compactRep, err := invokePhaseSubprocess(ctx, cfg, src, cell, "compact", dbDir, filepath.Join(cellWork, "phase_compact.json"))
	cr.Compact = compactRep
	if err != nil {
		if cell == CellPebbleZSTD && (compactRep.UpstreamBugBlocked || isPebbleZSTDUpstreamBug(err)) {
			cr.UpstreamBugBlocked = true
			cr.UpstreamBugPhase = "compact"
			cr.UpstreamBugError = firstNonEmpty(compactRep.Error, err.Error())
			cr.FinalDiskBytes = rebuildRep.DiskBytes
			cr.DeltaVsSourceBytes = cr.FinalDiskBytes - src.DiskBytes
			return cr, nil
		}
		return cr, fmt.Errorf("compact phase: %w", err)
	}

	// Phase 3: verify in fresh child process.
	verifyRep, err := invokePhaseSubprocess(ctx, cfg, src, cell, "verify", dbDir, filepath.Join(cellWork, "phase_verify.json"))
	cr.Verify = verifyRep
	if err != nil {
		if cell == CellPebbleZSTD && (verifyRep.UpstreamBugBlocked || isPebbleZSTDUpstreamBug(err)) {
			cr.UpstreamBugBlocked = true
			cr.UpstreamBugPhase = "verify"
			cr.UpstreamBugError = firstNonEmpty(verifyRep.Error, err.Error())
			cr.FinalDiskBytes = firstPositive(compactRep.DiskBytes, rebuildRep.DiskBytes)
			cr.DeltaVsSourceBytes = cr.FinalDiskBytes - src.DiskBytes
			return cr, nil
		}
		return cr, fmt.Errorf("verify phase: %w", err)
	}

	cr.FinalDiskBytes = firstPositive(compactRep.DiskBytes, verifyRep.DiskBytes)
	cr.DeltaVsSourceBytes = cr.FinalDiskBytes - src.DiskBytes
	if rawTotal := src.RawKeyBytes + src.RawValueBytes; rawTotal > 0 {
		cr.RatioVsRawPayload = float64(cr.FinalDiskBytes) / float64(rawTotal)
	}
	return cr, nil
}

func invokePhaseSubprocess(
	ctx context.Context,
	cfg MatrixConfig,
	src CorpusSummary,
	cell, phase, dbDir, phaseOut string,
) (PhaseReport, error) {
	args := make([]string, 0, len(cfg.SelfPrefixArgs)+20)
	args = append(args, cfg.SelfPrefixArgs...)
	args = append(args,
		"-cell", cell,
		"-phase", phase,
		"-src", cfg.SourceDir,
		"-db-dir", dbDir,
		"-phase-out", phaseOut,
		"-max-keys", strconv.Itoa(cfg.MaxKeys),
	)
	if cfg.PprofDir != "" {
		args = append(args, "-pprof-dir", cfg.PprofDir)
	}
	if phase == "verify" {
		args = append(args,
			"-expected-keys", strconv.FormatInt(src.Keys, 10),
			"-expected-raw-key-bytes", strconv.FormatInt(src.RawKeyBytes, 10),
			"-expected-raw-val-bytes", strconv.FormatInt(src.RawValueBytes, 10),
			"-expected-zero-len", strconv.FormatInt(src.ZeroLenValues, 10),
			"-expected-sha256", src.SHA256,
		)
	}

	cmd := exec.CommandContext(ctx, cfg.SelfBin, args...)
	env := filteredEnvWithout(os.Environ(), "GOMEMLIMIT")
	env = append(env, cfg.SelfExtraEnv...)
	if cell == CellTreeDBZSTDBounded {
		env = append(env, "GOMEMLIMIT="+boundedGoMemLimit)
	}
	cmd.Env = env

	var stderr bytes.Buffer
	cmd.Stderr = &stderr

	runErr := cmd.Run()

	var peakRSSBytes int64
	if cmd.ProcessState != nil {
		peakRSSBytes = rusageMaxRSSBytes(cmd.ProcessState.SysUsage())
	}

	var rep PhaseReport
	if raw, readErr := os.ReadFile(phaseOut); readErr == nil {
		_ = json.Unmarshal(raw, &rep)
	}
	if peakRSSBytes > 0 {
		rep.PeakRSSBytes = peakRSSBytes
	} else if rep.ChildVmHWMBytes > 0 {
		rep.PeakRSSBytes = rep.ChildVmHWMBytes
	}

	if runErr != nil {
		msg := strings.TrimSpace(stderr.String())
		if rep.Error != "" {
			return rep, fmt.Errorf("%s (exit=%v)", rep.Error, runErr)
		}
		if msg != "" {
			rep.Error = msg
			return rep, fmt.Errorf("%v: %s", runErr, msg)
		}
		rep.Error = runErr.Error()
		return rep, runErr
	}
	if rep.Error != "" {
		return rep, errors.New(rep.Error)
	}
	return rep, nil
}

func runWorkerPhase(ctx context.Context, w workerArgs) error {
	rep := PhaseReport{
		Cell:       w.Cell,
		Phase:      w.Phase,
		PID:        os.Getpid(),
		GOMEMLIMIT: os.Getenv("GOMEMLIMIT"),
	}

	start := time.Now()
	var phaseErr error
	switch w.Phase {
	case "rebuild":
		phaseErr = runRebuildPhase(ctx, w, &rep)
	case "compact":
		phaseErr = runCompactPhase(ctx, w, &rep)
	case "verify":
		phaseErr = runVerifyPhase(ctx, w, &rep)
	default:
		phaseErr = fmt.Errorf("unsupported -phase %q", w.Phase)
	}
	rep.WallSec = time.Since(start).Seconds()
	rep.ChildVmHWMBytes = readProcSelfVmHWMBytes()
	if w.DBDir != "" {
		bd, _ := measureDiskBreakdown(w.DBDir)
		rep.DiskBreakdown = bd
		rep.DiskBytes = bd.TotalBytes
		if w.Cell == CellTreeDBZSTDUnconstrained || w.Cell == CellTreeDBZSTDBounded || w.Cell == CellTreeDBMinLZ {
			if scan, err := scanLeafVLogFrames(w.DBDir); err == nil {
				rep.LeafVLogFrameScan = scan
			}
		}
	}
	if phaseErr != nil {
		rep.Error = phaseErr.Error()
		if w.Cell == CellPebbleZSTD && isPebbleZSTDUpstreamBug(phaseErr) {
			rep.UpstreamBugBlocked = true
		}
	}

	if w.PhaseOut != "" {
		if err := os.MkdirAll(filepath.Dir(w.PhaseOut), 0o755); err != nil {
			return err
		}
		raw, err := json.MarshalIndent(rep, "", "  ")
		if err != nil {
			return err
		}
		if err := os.WriteFile(w.PhaseOut, raw, 0o644); err != nil {
			return err
		}
	}
	return phaseErr
}

func runRebuildPhase(ctx context.Context, w workerArgs, rep *PhaseReport) error {
	if err := os.MkdirAll(w.DBDir, 0o755); err != nil {
		return err
	}
	switch w.Cell {
	case CellTreeDBZSTDUnconstrained, CellTreeDBZSTDBounded, CellTreeDBMinLZ:
		return rebuildTreeDB(ctx, w, rep)
	case CellPebbleZSTD, CellPebbleSnappy:
		return rebuildPebble(w, rep)
	case CellGoLevelDBSnappy:
		return rebuildGoLevelDB(w, rep)
	default:
		return fmt.Errorf("unknown cell %q", w.Cell)
	}
}

func runCompactPhase(ctx context.Context, w workerArgs, rep *PhaseReport) error {
	switch w.Cell {
	case CellTreeDBZSTDUnconstrained, CellTreeDBZSTDBounded, CellTreeDBMinLZ:
		return compactTreeDB(ctx, w, rep)
	case CellPebbleZSTD, CellPebbleSnappy:
		return compactPebble(w, rep)
	case CellGoLevelDBSnappy:
		return compactGoLevelDB(w, rep)
	default:
		return fmt.Errorf("unknown cell %q", w.Cell)
	}
}

func runVerifyPhase(ctx context.Context, w workerArgs, rep *PhaseReport) error {
	var summary CorpusSummary
	var err error
	switch w.Cell {
	case CellTreeDBZSTDUnconstrained, CellTreeDBZSTDBounded, CellTreeDBMinLZ:
		summary, err = verifyTreeDB(ctx, w, rep)
	case CellPebbleZSTD, CellPebbleSnappy:
		summary, err = verifyPebble(w)
	case CellGoLevelDBSnappy:
		summary, err = verifyGoLevelDB(w)
	default:
		return fmt.Errorf("unknown cell %q", w.Cell)
	}
	if err != nil {
		return err
	}
	rep.Keys = summary.Keys
	rep.RawKeyBytes = summary.RawKeyBytes
	rep.RawValueBytes = summary.RawValueBytes
	rep.ZeroLenValues = summary.ZeroLenValues
	rep.SHA256 = summary.SHA256

	if w.ExpectedKeys > 0 {
		if summary.Keys != w.ExpectedKeys ||
			summary.RawKeyBytes != w.ExpectedRawKeyBytes ||
			summary.RawValueBytes != w.ExpectedRawValBytes ||
			summary.ZeroLenValues != w.ExpectedZeroLen ||
			(w.ExpectedSHA256 != "" && summary.SHA256 != w.ExpectedSHA256) {
			rep.ParityOK = false
			return fmt.Errorf("parity mismatch: got keys=%d keyB=%d valB=%d zero=%d sha=%s want keys=%d keyB=%d valB=%d zero=%d sha=%s",
				summary.Keys, summary.RawKeyBytes, summary.RawValueBytes, summary.ZeroLenValues, summary.SHA256,
				w.ExpectedKeys, w.ExpectedRawKeyBytes, w.ExpectedRawValBytes, w.ExpectedZeroLen, w.ExpectedSHA256)
		}
		rep.ParityOK = true
	}
	return nil
}

func treedbOptionsForCell(cell, dir string) treedb.Options {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir)
	opts.BackgroundCheckpointInterval = -1
	opts.BackgroundCheckpointIdleDuration = -1
	opts.BackgroundStorageCompactionInterval = -1
	switch cell {
	case CellTreeDBZSTDBounded:
		opts.FlushThreshold = boundedFlushThreshold
	case CellTreeDBMinLZ:
		opts.ValueLog.CompressionGoal = treedb.CompressionGoalReadLatency
	}
	return opts
}

func rebuildTreeDB(ctx context.Context, w workerArgs, rep *PhaseReport) error {
	_ = ctx
	src, err := leveldb.OpenFile(w.SourceDir, &opt.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("open source leveldb: %w", err)
	}
	defer func() { _ = src.Close() }()

	opts := treedbOptionsForCell(w.Cell, w.DBDir)
	db, err := treedb.Open(opts)
	if err != nil {
		return fmt.Errorf("treedb.Open: %w", err)
	}

	batchKeysLimit := unconstrainedBatchKeys
	batchBytesLimit := unconstrainedBatchBytes
	if w.Cell == CellTreeDBZSTDBounded {
		batchKeysLimit = boundedBatchKeys
		batchBytesLimit = boundedBatchBytes
	}

	capturePprof := w.PprofDir != "" && (w.Cell == CellTreeDBZSTDUnconstrained || w.Cell == CellTreeDBZSTDBounded)
	var peakHeapBuf bytes.Buffer
	var peakHeapInuse uint64
	var peakHeapAlloc uint64
	var peakHeapSys uint64
	sampleHeap := func(force bool) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		if ms.HeapAlloc > peakHeapAlloc {
			peakHeapAlloc = ms.HeapAlloc
		}
		if ms.HeapSys > peakHeapSys {
			peakHeapSys = ms.HeapSys
		}
		if ms.HeapInuse > peakHeapInuse || (force && peakHeapBuf.Len() == 0) {
			if ms.HeapInuse > peakHeapInuse {
				peakHeapInuse = ms.HeapInuse
			}
			if capturePprof {
				peakHeapBuf.Reset()
				_ = pprof.WriteHeapProfile(&peakHeapBuf)
			}
		}
	}

	iter := src.NewIterator(nil, nil)
	batch := db.NewBatch()
	var keysWritten int64
	var rawKeyBytes int64
	var rawValBytes int64
	var zeroLen int64
	var curBatchKeys int
	var curBatchBytes int
	var batchesFlushed int

	flushBatch := func() error {
		if curBatchKeys == 0 {
			return nil
		}
		if err := batch.Write(); err != nil {
			return fmt.Errorf("treedb batch.Write: %w", err)
		}
		if err := batch.Close(); err != nil {
			return fmt.Errorf("treedb batch.Close: %w", err)
		}
		batch = db.NewBatch()
		curBatchKeys = 0
		curBatchBytes = 0
		batchesFlushed++
		if batchesFlushed == 1 || batchesFlushed%4 == 0 {
			sampleHeap(false)
		}
		return nil
	}

	for iter.Next() {
		if w.MaxKeys > 0 && keysWritten >= int64(w.MaxKeys) {
			break
		}
		k := append([]byte{}, iter.Key()...)
		v := append([]byte{}, iter.Value()...)
		if err := batch.Set(k, v); err != nil {
			_ = batch.Close()
			iter.Release()
			_ = db.Close()
			return fmt.Errorf("treedb batch.Set: %w", err)
		}
		keysWritten++
		rawKeyBytes += int64(len(k))
		rawValBytes += int64(len(v))
		if len(v) == 0 {
			zeroLen++
		}
		curBatchKeys++
		curBatchBytes += len(k) + len(v)
		if curBatchKeys >= batchKeysLimit || curBatchBytes >= batchBytesLimit {
			if err := flushBatch(); err != nil {
				_ = batch.Close()
				iter.Release()
				_ = db.Close()
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		_ = batch.Close()
		iter.Release()
		_ = db.Close()
		return fmt.Errorf("source iter error: %w", err)
	}
	iter.Release()

	if err := flushBatch(); err != nil {
		_ = batch.Close()
		_ = db.Close()
		return err
	}
	_ = batch.Close()

	sampleHeap(true)
	if err := db.Checkpoint(); err != nil {
		_ = db.Close()
		return fmt.Errorf("treedb.Checkpoint: %w", err)
	}
	sampleHeap(true)

	if capturePprof {
		if err := os.MkdirAll(w.PprofDir, 0o755); err != nil {
			_ = db.Close()
			return err
		}
		peakPath := filepath.Join(w.PprofDir, w.Cell+"_rebuild_peak_heap.pb.gz")
		if err := os.WriteFile(peakPath, peakHeapBuf.Bytes(), 0o644); err != nil {
			_ = db.Close()
			return err
		}
		rep.PeakHeapProfilePath = peakPath

		endPath := filepath.Join(w.PprofDir, w.Cell+"_rebuild_end_heap.pb.gz")
		f, err := os.Create(endPath)
		if err != nil {
			_ = db.Close()
			return err
		}
		writeErr := pprof.WriteHeapProfile(f)
		closeFileErr := f.Close()
		if writeErr != nil || closeFileErr != nil {
			_ = db.Close()
			return errors.Join(writeErr, closeFileErr)
		}
		rep.EndHeapProfilePath = endPath
	}

	rep.Keys = keysWritten
	rep.RawKeyBytes = rawKeyBytes
	rep.RawValueBytes = rawValBytes
	rep.ZeroLenValues = zeroLen
	rep.PeakGoHeapAllocBytes = peakHeapAlloc
	rep.PeakGoHeapInuseBytes = peakHeapInuse
	rep.PeakGoHeapSysBytes = peakHeapSys
	rep.OuterLeafStats = extractOuterLeafStats(db.Stats())

	if err := db.Close(); err != nil {
		return fmt.Errorf("treedb.Close: %w", err)
	}
	return nil
}

func compactTreeDB(ctx context.Context, w workerArgs, rep *PhaseReport) error {
	opts := treedbOptionsForCell(w.Cell, w.DBDir)
	if w.Cell == CellTreeDBZSTDUnconstrained || w.Cell == CellTreeDBZSTDBounded {
		// Per treedb.dev #1103, reopen with CompressionGoalStorageDense so
		// CompactStorageFull seals active leaf generations and repacks hot
		// MinLZ outer-leaf frames into cold ZSTD G=32 frames.
		opts.ValueLog.CompressionGoal = treedb.CompressionGoalStorageDense
	}
	db, err := treedb.Open(opts)
	if err != nil {
		return fmt.Errorf("treedb.Open(compact): %w", err)
	}

	compactOpts := treedb.CompactStorageOptions{
		Mode: treedb.CompactStorageFull,
	}
	cs, err := db.CompactStorage(ctx, compactOpts)
	if err != nil {
		_ = db.Close()
		return fmt.Errorf("treedb.CompactStorageFull: %w", err)
	}

	planAfter, _ := db.LeafGenerationPlan(ctx, treedb.LeafGenerationPlanOptions{Force: true})
	rep.OuterLeafStats = extractOuterLeafStats(db.Stats())
	if err := db.Close(); err != nil {
		return fmt.Errorf("treedb.Close(compact): %w", err)
	}

	// Offline index vacuum matching the June 2026 workflow contract.
	if err := treedb.VacuumIndexOffline(opts); err != nil {
		return fmt.Errorf("treedb.VacuumIndexOffline: %w", err)
	}

	bd, _ := measureDiskBreakdown(w.DBDir)
	rep.LeafPackSummary = summarizeLeafPack(cs, planAfter, bd.LeafVLogBytes)
	return nil
}

func verifyTreeDB(ctx context.Context, w workerArgs, rep *PhaseReport) (CorpusSummary, error) {
	_ = ctx
	opts := treedbOptionsForCell(w.Cell, w.DBDir)
	opts.ReadOnly = true
	db, err := treedb.Open(opts)
	if err != nil {
		return CorpusSummary{}, fmt.Errorf("treedb.Open(ro): %w", err)
	}
	defer func() { _ = db.Close() }()

	rep.OuterLeafStats = extractOuterLeafStats(db.Stats())

	it, err := db.Iterator(nil, nil)
	if err != nil {
		return CorpusSummary{}, fmt.Errorf("treedb.Iterator: %w", err)
	}
	defer func() { _ = it.Close() }()

	h := sha256.New()
	var lenBuf [4]byte
	var out CorpusSummary
	out.Dir = w.DBDir
	start := time.Now()
	for it.Valid() {
		k := it.Key()
		v := it.Value()
		out.Keys++
		out.RawKeyBytes += int64(len(k))
		out.RawValueBytes += int64(len(v))
		if len(v) == 0 {
			out.ZeroLenValues++
		}
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(k)))
		h.Write(lenBuf[:])
		h.Write(k)
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(v)))
		h.Write(lenBuf[:])
		h.Write(v)
		it.Next()
	}
	if err := it.Error(); err != nil {
		return out, fmt.Errorf("treedb iter error: %w", err)
	}
	out.SHA256 = hex.EncodeToString(h.Sum(nil))
	out.ScanWallSec = time.Since(start).Seconds()
	return out, nil
}

func pebbleOptionsForCell(cell string) *pebble.Options {
	comp := pebble.SnappyCompression
	if cell == CellPebbleZSTD {
		comp = pebble.ZstdCompression
	}
	lvl := pebble.LevelOptions{
		BlockSize:      matchedBlockSizeBytes,
		Compression:    comp,
		TargetFileSize: pebbleTargetFileSize,
	}
	levels := make([]pebble.LevelOptions, 7)
	for i := range levels {
		levels[i] = lvl
	}
	return &pebble.Options{
		Levels: levels,
	}
}

func rebuildPebble(w workerArgs, rep *PhaseReport) error {
	src, err := leveldb.OpenFile(w.SourceDir, &opt.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("open source leveldb: %w", err)
	}
	defer func() { _ = src.Close() }()

	db, err := pebble.Open(w.DBDir, pebbleOptionsForCell(w.Cell))
	if err != nil {
		return fmt.Errorf("pebble.Open: %w", err)
	}

	iter := src.NewIterator(nil, nil)
	batch := db.NewBatch()
	var keysWritten, rawKeyBytes, rawValBytes, zeroLen int64
	var curKeys, curBytes int

	flush := func() error {
		if curKeys == 0 {
			return nil
		}
		if err := batch.Commit(pebble.NoSync); err != nil {
			return fmt.Errorf("pebble batch.Commit: %w", err)
		}
		batch.Reset()
		curKeys = 0
		curBytes = 0
		return nil
	}

	for iter.Next() {
		if w.MaxKeys > 0 && keysWritten >= int64(w.MaxKeys) {
			break
		}
		k := iter.Key()
		v := append([]byte{}, iter.Value()...)
		if err := batch.Set(k, v, pebble.NoSync); err != nil {
			_ = batch.Close()
			iter.Release()
			_ = db.Close()
			return fmt.Errorf("pebble batch.Set: %w", err)
		}
		keysWritten++
		rawKeyBytes += int64(len(k))
		rawValBytes += int64(len(v))
		if len(v) == 0 {
			zeroLen++
		}
		curKeys++
		curBytes += len(k) + len(v)
		if curKeys >= unconstrainedBatchKeys || curBytes >= unconstrainedBatchBytes {
			if err := flush(); err != nil {
				_ = batch.Close()
				iter.Release()
				_ = db.Close()
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		_ = batch.Close()
		iter.Release()
		_ = db.Close()
		return fmt.Errorf("source iter error: %w", err)
	}
	iter.Release()

	if err := flush(); err != nil {
		_ = batch.Close()
		_ = db.Close()
		return err
	}
	_ = batch.Close()

	if err := db.Flush(); err != nil {
		_ = db.Close()
		return fmt.Errorf("pebble.Flush: %w", err)
	}
	rep.Keys = keysWritten
	rep.RawKeyBytes = rawKeyBytes
	rep.RawValueBytes = rawValBytes
	rep.ZeroLenValues = zeroLen

	if err := db.Close(); err != nil {
		return fmt.Errorf("pebble.Close: %w", err)
	}
	return nil
}

func compactPebbleFull(db *pebble.DB) error {
	it, err := db.NewIter(nil)
	if err != nil {
		return fmt.Errorf("pebble.NewIter: %w", err)
	}
	var firstKey, lastKey []byte
	if it.First() {
		firstKey = append([]byte{}, it.Key()...)
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return fmt.Errorf("pebble iter.First: %w", err)
	}
	if it.Last() {
		lastKey = append([]byte{}, it.Key()...)
	}
	if err := it.Error(); err != nil {
		_ = it.Close()
		return fmt.Errorf("pebble iter.Last: %w", err)
	}
	if err := it.Close(); err != nil {
		return fmt.Errorf("pebble iter.Close: %w", err)
	}
	if len(firstKey) == 0 && len(lastKey) == 0 {
		return nil
	}
	endKey := append(append([]byte{}, lastKey...), 0x00)
	return db.Compact(firstKey, endKey, true)
}

func compactPebble(w workerArgs, rep *PhaseReport) error {
	_ = rep
	db, err := pebble.Open(w.DBDir, pebbleOptionsForCell(w.Cell))
	if err != nil {
		return fmt.Errorf("pebble.Open(compact): %w", err)
	}
	if err := compactPebbleFull(db); err != nil {
		_ = db.Close()
		return fmt.Errorf("pebble.Compact: %w", err)
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("pebble.Close(compact): %w", err)
	}
	return nil
}

func scanPebbleDB(db *pebble.DB, maxKeys int) (CorpusSummary, error) {
	it, err := db.NewIter(nil)
	if err != nil {
		return CorpusSummary{}, fmt.Errorf("pebble.NewIter: %w", err)
	}
	defer func() { _ = it.Close() }()

	h := sha256.New()
	var lenBuf [4]byte
	var out CorpusSummary
	start := time.Now()
	for it.First(); it.Valid(); it.Next() {
		if maxKeys > 0 && out.Keys >= int64(maxKeys) {
			break
		}
		k := it.Key()
		v, err := it.ValueAndErr()
		if err != nil {
			return out, fmt.Errorf("pebble iter.ValueAndErr: %w", err)
		}
		out.Keys++
		out.RawKeyBytes += int64(len(k))
		out.RawValueBytes += int64(len(v))
		if len(v) == 0 {
			out.ZeroLenValues++
		}
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(k)))
		h.Write(lenBuf[:])
		h.Write(k)
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(v)))
		h.Write(lenBuf[:])
		h.Write(v)
	}
	if err := it.Error(); err != nil {
		return out, fmt.Errorf("pebble iter error: %w", err)
	}
	out.SHA256 = hex.EncodeToString(h.Sum(nil))
	out.ScanWallSec = time.Since(start).Seconds()
	return out, nil
}

func verifyPebble(w workerArgs) (CorpusSummary, error) {
	opts := pebbleOptionsForCell(w.Cell)
	opts.ReadOnly = true
	db, err := pebble.Open(w.DBDir, opts)
	if err != nil {
		return CorpusSummary{}, fmt.Errorf("pebble.Open(ro): %w", err)
	}
	defer func() { _ = db.Close() }()
	out, err := scanPebbleDB(db, w.MaxKeys)
	out.Dir = w.DBDir
	return out, err
}

func goleveldbOptions(readOnly bool) *opt.Options {
	return &opt.Options{
		Compression:          opt.SnappyCompression,
		BlockSize:            matchedBlockSizeBytes,
		BlockRestartInterval: goleveldbRestartIntvl,
		ReadOnly:             readOnly,
	}
}

func rebuildGoLevelDB(w workerArgs, rep *PhaseReport) error {
	src, err := leveldb.OpenFile(w.SourceDir, &opt.Options{ReadOnly: true})
	if err != nil {
		return fmt.Errorf("open source leveldb: %w", err)
	}
	defer func() { _ = src.Close() }()

	dst, err := leveldb.OpenFile(w.DBDir, goleveldbOptions(false))
	if err != nil {
		return fmt.Errorf("goleveldb.OpenFile: %w", err)
	}

	iter := src.NewIterator(nil, nil)
	batch := new(leveldb.Batch)
	var keysWritten, rawKeyBytes, rawValBytes, zeroLen int64
	var curKeys, curBytes int

	flush := func() error {
		if curKeys == 0 {
			return nil
		}
		if err := dst.Write(batch, &opt.WriteOptions{Sync: false}); err != nil {
			return fmt.Errorf("goleveldb.Write: %w", err)
		}
		batch.Reset()
		curKeys = 0
		curBytes = 0
		return nil
	}

	for iter.Next() {
		if w.MaxKeys > 0 && keysWritten >= int64(w.MaxKeys) {
			break
		}
		k := append([]byte{}, iter.Key()...)
		// Non-nil empty slice handling so zero-length values are preserved cleanly.
		v := append([]byte{}, iter.Value()...)
		batch.Put(k, v)
		keysWritten++
		rawKeyBytes += int64(len(k))
		rawValBytes += int64(len(v))
		if len(v) == 0 {
			zeroLen++
		}
		curKeys++
		curBytes += len(k) + len(v)
		if curKeys >= unconstrainedBatchKeys || curBytes >= unconstrainedBatchBytes {
			if err := flush(); err != nil {
				iter.Release()
				_ = dst.Close()
				return err
			}
		}
	}
	if err := iter.Error(); err != nil {
		iter.Release()
		_ = dst.Close()
		return fmt.Errorf("source iter error: %w", err)
	}
	iter.Release()

	if err := flush(); err != nil {
		_ = dst.Close()
		return err
	}
	rep.Keys = keysWritten
	rep.RawKeyBytes = rawKeyBytes
	rep.RawValueBytes = rawValBytes
	rep.ZeroLenValues = zeroLen

	if err := dst.Close(); err != nil {
		return fmt.Errorf("goleveldb.Close: %w", err)
	}
	return nil
}

func compactGoLevelDB(w workerArgs, rep *PhaseReport) error {
	_ = rep
	db, err := leveldb.OpenFile(w.DBDir, goleveldbOptions(false))
	if err != nil {
		return fmt.Errorf("goleveldb.OpenFile(compact): %w", err)
	}
	if err := db.CompactRange(util.Range{Start: nil, Limit: nil}); err != nil {
		_ = db.Close()
		return fmt.Errorf("goleveldb.CompactRange: %w", err)
	}
	if err := db.Close(); err != nil {
		return fmt.Errorf("goleveldb.Close(compact): %w", err)
	}
	return nil
}

func verifyGoLevelDB(w workerArgs) (CorpusSummary, error) {
	return scanLevelDBCorpus(w.DBDir, w.MaxKeys)
}

func scanLevelDBCorpus(dir string, maxKeys int) (CorpusSummary, error) {
	start := time.Now()
	bd, err := measureDiskBreakdown(dir)
	if err != nil {
		return CorpusSummary{}, fmt.Errorf("measure source disk: %w", err)
	}
	db, err := leveldb.OpenFile(dir, &opt.Options{ReadOnly: true})
	if err != nil {
		return CorpusSummary{}, fmt.Errorf("open leveldb ro(%s): %w", dir, err)
	}
	defer func() { _ = db.Close() }()

	it := db.NewIterator(nil, nil)
	defer it.Release()

	h := sha256.New()
	var lenBuf [4]byte
	out := CorpusSummary{
		Dir:       dir,
		DiskBytes: bd.TotalBytes,
	}
	for it.Next() {
		if maxKeys > 0 && out.Keys >= int64(maxKeys) {
			break
		}
		k := it.Key()
		v := it.Value()
		out.Keys++
		out.RawKeyBytes += int64(len(k))
		out.RawValueBytes += int64(len(v))
		if len(v) == 0 {
			out.ZeroLenValues++
		}
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(k)))
		h.Write(lenBuf[:])
		h.Write(k)
		binary.LittleEndian.PutUint32(lenBuf[:], uint32(len(v)))
		h.Write(lenBuf[:])
		h.Write(v)
	}
	if err := it.Error(); err != nil {
		return out, fmt.Errorf("leveldb iter error: %w", err)
	}
	out.SHA256 = hex.EncodeToString(h.Sum(nil))
	out.ScanWallSec = time.Since(start).Seconds()
	return out, nil
}

func extractOuterLeafStats(stats map[string]string) OuterLeafStats {
	out := OuterLeafStats{
		OuterLeafCodecByKind: make(map[string]OuterLeafCodecBreakdownEntry),
		VlogBlockMetrics:     make(map[string]VlogBlockCodecMetric),
		RawSelectedStats:     make(map[string]string),
	}
	if len(stats) == 0 {
		return out
	}

	parseU64 := func(k string) uint64 {
		v, ok := stats[k]
		if !ok || v == "" {
			return 0
		}
		n, err := strconv.ParseUint(v, 10, 64)
		if err != nil {
			return 0
		}
		return n
	}
	parseF64 := func(k string) float64 {
		v, ok := stats[k]
		if !ok || v == "" {
			return 0
		}
		f, err := strconv.ParseFloat(v, 64)
		if err != nil {
			return 0
		}
		return f
	}

	outerKinds := make(map[string]struct{})
	blockCodecs := make(map[string]struct{})

	for k, v := range stats {
		switch {
		case strings.HasPrefix(k, "treedb.cache.vlog_outer_leaf_codec."):
			out.RawSelectedStats[k] = v
			parts := strings.Split(k, ".")
			if len(parts) >= 5 {
				outerKinds[parts[len(parts)-1]] = struct{}{}
			}
		case strings.HasPrefix(k, "treedb.cache.vlog_payload_kind."):
			if strings.HasSuffix(k, ".outer_leaf") {
				out.RawSelectedStats[k] = v
			}
		case strings.HasPrefix(k, "treedb.cache.vlog_payload_split."):
			if strings.HasSuffix(k, ".outer_leaf") {
				out.RawSelectedStats[k] = v
			}
		case strings.HasPrefix(k, "treedb.cache.vlog_block."):
			out.RawSelectedStats[k] = v
			if strings.HasPrefix(k, "treedb.cache.vlog_block.k.count.") {
				blockCodecs[strings.TrimPrefix(k, "treedb.cache.vlog_block.k.count.")] = struct{}{}
			} else if strings.HasPrefix(k, "treedb.cache.vlog_block.ratio.samples.") {
				blockCodecs[strings.TrimPrefix(k, "treedb.cache.vlog_block.ratio.samples.")] = struct{}{}
			}
		case strings.HasPrefix(k, "treedb.leaf_generation."):
			out.RawSelectedStats[k] = v
		}
	}

	for kind := range outerKinds {
		rawB := parseU64("treedb.cache.vlog_outer_leaf_codec.raw_bytes." + kind)
		storedB := parseU64("treedb.cache.vlog_outer_leaf_codec.stored_bytes." + kind)
		frames := parseU64("treedb.cache.vlog_outer_leaf_codec.frames." + kind)
		if rawB == 0 && storedB == 0 && frames == 0 {
			continue
		}
		entry := OuterLeafCodecBreakdownEntry{
			RawBytes:    rawB,
			StoredBytes: storedB,
			Frames:      frames,
		}
		if rawB > 0 {
			entry.StoredRatio = float64(storedB) / float64(rawB)
		}
		out.OuterLeafCodecByKind[kind] = entry
		out.OuterLeafCodecRawBytes += rawB
		out.OuterLeafCodecStoredBytes += storedB
		out.OuterLeafCodecFrames += frames
	}

	out.PayloadKindOuterLeafRaw = parseU64("treedb.cache.vlog_payload_kind.raw_bytes.outer_leaf")
	out.PayloadKindOuterLeafStored = parseU64("treedb.cache.vlog_payload_kind.stored_bytes.outer_leaf")
	out.PayloadKindOuterLeafFrames = parseU64("treedb.cache.vlog_payload_kind.frames.outer_leaf")

	out.PayloadSplitOuterLeafRaw = parseU64("treedb.cache.vlog_payload_split.raw_bytes.outer_leaf")
	out.PayloadSplitOuterLeafStore = parseU64("treedb.cache.vlog_payload_split.stored_bytes.outer_leaf")
	out.PayloadSplitOuterLeafRecs = parseU64("treedb.cache.vlog_payload_split.records.outer_leaf")

	out.LeafGenerationTotalBytes = parseU64("treedb.leaf_generation.bytes.total")
	out.LeafGenerationTotalFiles = parseU64("treedb.leaf_generation.files.total")
	out.LeafGenerationCurrentBytes = parseU64("treedb.leaf_generation.current.bytes")

	for codec := range blockCodecs {
		m := VlogBlockCodecMetric{
			Frames:       parseU64("treedb.cache.vlog_block.k.count." + codec),
			MaxK:         parseU64("treedb.cache.vlog_block.k.max." + codec),
			AvgK:         parseF64("treedb.cache.vlog_block.k.avg." + codec),
			Ratio:        parseF64("treedb.cache.vlog_block.ratio." + codec),
			RatioSamples: parseU64("treedb.cache.vlog_block.ratio.samples." + codec),
		}
		if m.Frames > 0 || m.RatioSamples > 0 {
			out.VlogBlockMetrics[codec] = m
		}
	}

	rawRef := out.OuterLeafCodecRawBytes
	storedRef := out.OuterLeafCodecStoredBytes
	framesRef := out.OuterLeafCodecFrames
	if framesRef == 0 && out.PayloadKindOuterLeafFrames > 0 {
		rawRef = out.PayloadKindOuterLeafRaw
		storedRef = out.PayloadKindOuterLeafStored
		framesRef = out.PayloadKindOuterLeafFrames
	}
	if framesRef > 0 {
		out.AvgRawBytesPerFrame = float64(rawRef) / float64(framesRef)
		out.AvgCompressedBytesPerFrame = float64(storedRef) / float64(framesRef)
	}
	if rawRef > 0 {
		out.RhoLeaf = float64(storedRef) / float64(rawRef)
	}
	return out
}

func summarizeLeafPack(cs treedb.CompactStorageStats, planAfter treedb.LeafGenerationPlan, leafVLogDiskBytes int64) LeafPackSummary {
	out := LeafPackSummary{
		CompactPhaseCount:            len(cs.Phases),
		FullyCompacted:               cs.FullyCompacted,
		RemainingLeafGCGenerations:   cs.RemainingDebt.LeafGCGenerations,
		RemainingLeafPackGenerations: cs.RemainingDebt.LeafPackGenerations,
		RemainingVlogGCSegments:      cs.RemainingDebt.ValueLogGCSegments,
		RemainingVlogRewriteSegments: cs.RemainingDebt.ValueLogRewriteSegments,
		VlogRewriteBytesAfter:        cs.RemainingDebt.ValueLogRewriteBytes,
		LeafGCDeletedFiles:           cs.LeafGenerationGC.FilesDeleted,
		LeafGCDeletedBytes:           cs.LeafGenerationGC.BytesDeleted,
	}

	for _, run := range cs.LeafGenerationPacks {
		if !run.Ran {
			continue
		}
		p := run.Pack
		out.PackRuns++
		out.LeafPagesCopied += int64(p.LeafPagesCopied)
		out.RawPageBytesCopied += p.BytesCopied
		out.LeafFramesWritten += int64(p.LeafFramesWritten)
		if p.LeafFrameKChosen > out.LeafFrameKChosen {
			out.LeafFrameKChosen = p.LeafFrameKChosen
		}
		if p.MaxLeafFrameK > out.MaxLeafFrameK {
			out.MaxLeafFrameK = p.MaxLeafFrameK
		}
		out.SourceBytesTotal += p.SourceBytesTotal
		out.SourceBytesLive += p.SourceBytesLive
		out.SourceBytesDead += p.SourceBytesDead
		if p.CompressionCounters.WinnerCodec != "" {
			out.WinnerCodec = p.CompressionCounters.WinnerCodec
		}
		if p.CompressionCounters.EffectiveIntent != "" {
			out.EffectiveIntent = p.CompressionCounters.EffectiveIntent
		}
	}

	for _, g := range planAfter.Generations {
		out.PostCompactLeafLivePages += int64(g.LivePages)
		out.PostCompactLeafBytesTotal += g.BytesTotal
		out.PostCompactLeafBytesLive += g.BytesLive
	}

	if out.LeafFramesWritten > 0 {
		out.PackedAvgRawPageBytesPerFrame = float64(out.RawPageBytesCopied) / float64(out.LeafFramesWritten)
		if leafVLogDiskBytes > 0 {
			out.PackedAvgCompressedPerFrame = float64(leafVLogDiskBytes) / float64(out.LeafFramesWritten)
		}
		if out.RawPageBytesCopied > 0 && leafVLogDiskBytes > 0 {
			out.PackedRhoLeafVs4KiBPages = float64(leafVLogDiskBytes) / float64(out.RawPageBytesCopied)
		}
	}
	return out
}

// scanLeafVLogFrames inspects the documented on-disk grouped record and frame
// headers of all *.log segments under any leaf_vlog/ directory within root.
// It uses only standard library I/O (zero treedb.dev/internal/* imports).
func scanLeafVLogFrames(root string) (LeafVLogFrameScan, error) {
	const (
		vlogHeaderSize      = 20
		vlogVersion         = 1
		vlogFlagGrouped     = 1 << 0
		frameHeaderSize     = 12
		frameVersion        = 1
		frameFlagCompressed = 1 << 0
		logicalPageBytes    = 4096
	)

	out := LeafVLogFrameScan{
		CodecFrames:           make(map[string]int64),
		CodecStrippedRawBytes: make(map[string]int64),
		CodecCompressedBytes:  make(map[string]int64),
	}

	var logPaths []string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		if filepath.Base(filepath.Dir(path)) == "leaf_vlog" && strings.HasSuffix(d.Name(), ".log") {
			logPaths = append(logPaths, path)
		}
		return nil
	})
	if err != nil {
		return out, err
	}
	sort.Strings(logPaths)

	var (
		recHdr            [vlogHeaderSize]byte
		frameHdr          [frameHeaderSize]byte
		lastOffBuf        [4]byte
		k32RawBytesTotal  int64
		k32CompBytesTotal int64
	)

	for _, p := range logPaths {
		info, err := os.Stat(p)
		if err != nil {
			continue
		}
		size := info.Size()
		out.FilesScanned++
		out.TotalFileBytes += size
		if size < vlogHeaderSize+frameHeaderSize {
			continue
		}
		f, err := os.Open(p)
		if err != nil {
			continue
		}
		var off int64
		for off+vlogHeaderSize <= size {
			if _, err := f.ReadAt(recHdr[:], off); err != nil {
				break
			}
			if recHdr[4] != vlogVersion {
				break
			}
			bodyLen := int64(binary.LittleEndian.Uint32(recHdr[16:20]))
			if bodyLen < 0 || off+vlogHeaderSize+bodyLen > size {
				break
			}
			if recHdr[5]&vlogFlagGrouped != 0 && bodyLen >= frameHeaderSize {
				if _, err := f.ReadAt(frameHdr[:], off+vlogHeaderSize); err == nil && frameHdr[0] == frameVersion {
					k := int(frameHdr[2])
					prefixLen := int64(frameHeaderSize + k*8 + (k+1)*4)
					if k > 0 && bodyLen >= prefixLen {
						var strippedRaw int64
						lastOffPos := off + vlogHeaderSize + int64(frameHeaderSize+k*8+k*4)
						if _, err := f.ReadAt(lastOffBuf[:], lastOffPos); err == nil {
							strippedRaw = int64(binary.LittleEndian.Uint32(lastOffBuf[:]))
						}
						compressedPayload := bodyLen - prefixLen
						onDiskRecord := vlogHeaderSize + bodyLen

						codec := classifyLeafFrameCodec(frameHdr[1], frameHdr[3], binary.LittleEndian.Uint64(frameHdr[4:12]))

						out.Frames++
						out.Pages += int64(k)
						if out.MinK == 0 || k < out.MinK {
							out.MinK = k
						}
						if k > out.MaxK {
							out.MaxK = k
						}
						out.Logical4KiBBytes += int64(k) * logicalPageBytes
						out.StrippedRawBytes += strippedRaw
						out.CompressedPayloadBytes += compressedPayload
						out.TotalOnDiskFrameBytes += onDiskRecord

						out.CodecFrames[codec]++
						out.CodecStrippedRawBytes[codec] += strippedRaw
						out.CodecCompressedBytes[codec] += compressedPayload

						if k == 32 {
							out.K32Frames++
							k32RawBytesTotal += strippedRaw
							k32CompBytesTotal += compressedPayload
						}
					}
				}
			}
			off += vlogHeaderSize + bodyLen
		}
		_ = f.Close()
	}

	if out.Frames > 0 {
		out.AvgK = float64(out.Pages) / float64(out.Frames)
		out.AvgStrippedRawPerFrame = float64(out.StrippedRawBytes) / float64(out.Frames)
		out.AvgCompressedPerFrame = float64(out.CompressedPayloadBytes) / float64(out.Frames)
		out.AvgOnDiskBytesPerFrame = float64(out.TotalOnDiskFrameBytes) / float64(out.Frames)
	}
	if out.K32Frames > 0 {
		out.AvgStrippedRawPerK32Frame = float64(k32RawBytesTotal) / float64(out.K32Frames)
		out.AvgCompressedPerK32Frame = float64(k32CompBytesTotal) / float64(out.K32Frames)
	}
	if out.Logical4KiBBytes > 0 {
		out.FreeGapStripRatio = float64(out.StrippedRawBytes) / float64(out.Logical4KiBBytes)
		out.RhoLeafVs4KiB = float64(out.TotalOnDiskFrameBytes) / float64(out.Logical4KiBBytes)
	}
	if out.StrippedRawBytes > 0 {
		out.RhoLeafVsStripped = float64(out.CompressedPayloadBytes) / float64(out.StrippedRawBytes)
	}
	return out, nil
}

func classifyLeafFrameCodec(flags, reserved byte, dictID uint64) string {
	const frameFlagCompressed = 1 << 0
	if flags&frameFlagCompressed == 0 {
		return "raw"
	}
	if dictID != 0 {
		if reserved == 2 {
			return "lz4_dict"
		}
		return "zstd_dict"
	}
	switch reserved {
	case 1:
		return "snappy"
	case 2:
		return "lz4"
	case 3:
		return "zstd"
	case 4:
		return "zstd_bytesplit4"
	case 5:
		return "minlz"
	default:
		return fmt.Sprintf("codec_%d", reserved)
	}
}

func measureDiskBreakdown(root string) (DiskBreakdown, error) {
	var bd DiskBreakdown
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		sz := info.Size()
		bd.TotalBytes += sz
		rel, _ := filepath.Rel(root, path)
		relSlash := filepath.ToSlash(rel)
		base := filepath.Base(path)
		switch {
		case base == "index.db":
			bd.IndexDBBytes += sz
		case strings.Contains(relSlash, "/leaf_vlog/") || strings.HasPrefix(relSlash, "leaf_vlog/"):
			bd.LeafVLogBytes += sz
		case strings.Contains(relSlash, "/value_vlog/") || strings.HasPrefix(relSlash, "value_vlog/"):
			bd.ValueVLogBytes += sz
		case strings.Contains(relSlash, "/wal/") || strings.HasPrefix(relSlash, "wal/") || strings.HasSuffix(base, ".wal") || strings.HasPrefix(base, "commit-"):
			bd.WALBytes += sz
		default:
			bd.OtherBytes += sz
		}
		return nil
	})
	if bd.TotalBytes > 0 {
		bd.IndexDBShare = float64(bd.IndexDBBytes) / float64(bd.TotalBytes)
	}
	return bd, err
}

func isPebbleZSTDUpstreamBug(err error) bool {
	if err == nil {
		return false
	}
	s := err.Error()
	return strings.Contains(s, "decompressed into unexpected buffer") ||
		strings.Contains(s, "pebble/table:")
}

func cellMetadata(cell string) (engine, codec string, blockSize int, err error) {
	switch cell {
	case CellTreeDBZSTDUnconstrained:
		return "TreeDB", "ZSTD (unconstrained)", matchedBlockSizeBytes, nil
	case CellTreeDBZSTDBounded:
		return "TreeDB", "ZSTD (GOMEMLIMIT=1GiB)", matchedBlockSizeBytes, nil
	case CellTreeDBMinLZ:
		return "TreeDB", "MinLZ (ReadLatency)", matchedBlockSizeBytes, nil
	case CellPebbleZSTD:
		return "Pebble v1.1.5", "ZSTD", matchedBlockSizeBytes, nil
	case CellPebbleSnappy:
		return "Pebble v1.1.5", "Snappy", matchedBlockSizeBytes, nil
	case CellGoLevelDBSnappy:
		return "goleveldb", "Snappy", matchedBlockSizeBytes, nil
	default:
		return "", "", 0, fmt.Errorf("unsupported cell %q", cell)
	}
}

func rusageMaxRSSBytes(sysUsage any) int64 {
	ru, ok := sysUsage.(*syscall.Rusage)
	if !ok || ru == nil || ru.Maxrss <= 0 {
		return 0
	}
	if runtime.GOOS == "darwin" {
		return int64(ru.Maxrss)
	}
	// Linux reports ru_maxrss in KiB.
	return int64(ru.Maxrss) * 1024
}

func readProcSelfVmHWMBytes() int64 {
	if runtime.GOOS != "linux" {
		return 0
	}
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0
	}
	defer func() { _ = f.Close() }()
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if strings.HasPrefix(line, "VmHWM:") {
			fields := strings.Fields(line)
			if len(fields) >= 2 {
				if kb, err := strconv.ParseInt(fields[1], 10, 64); err == nil {
					return kb * 1024
				}
			}
			break
		}
	}
	return 0
}

func isCGOEnabled() bool {
	bi, ok := debug.ReadBuildInfo()
	if !ok {
		return false
	}
	for _, s := range bi.Settings {
		if s.Key == "CGO_ENABLED" {
			return s.Value == "1"
		}
	}
	return false
}

func filteredEnvWithout(env []string, dropKey string) []string {
	prefix := dropKey + "="
	out := make([]string, 0, len(env))
	for _, kv := range env {
		if strings.HasPrefix(kv, prefix) {
			continue
		}
		out = append(out, kv)
	}
	return out
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}

func firstPositive(a, b int64) int64 {
	if a > 0 {
		return a
	}
	return b
}

func renderMatrixMarkdown(r MatrixReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Codec-Matched Offline Density & RSS Matrix\n\n")
	fmt.Fprintf(&b, "- Timestamp (UTC): `%s`\n", r.TimestampUTC)
	fmt.Fprintf(&b, "- Host: `%s` (%s/%s, `%s`, `CGO_ENABLED=%t`)\n", r.Host, r.GOOS, r.GOARCH, r.GoVersion, r.CGOEnabled)
	fmt.Fprintf(&b, "- Source Corpus: `%s`\n", r.Source.Dir)
	fmt.Fprintf(&b, "- Source Disk: `%.3f GiB` (%d bytes), Keys: `%d`, Raw Key+Val: `%.3f GiB` (keys=%d B, vals=%d B, zero-len values=%d), SHA256: `%s`\n\n",
		float64(r.Source.DiskBytes)/gibBytes, r.Source.DiskBytes, r.Source.Keys,
		float64(r.Source.RawKeyBytes+r.Source.RawValueBytes)/gibBytes,
		r.Source.RawKeyBytes, r.Source.RawValueBytes, r.Source.ZeroLenValues, r.Source.SHA256)

	fmt.Fprintf(&b, "| cell | rebuild s | compact s | rebuild RSS GiB | compact RSS GiB | rebuild GiB | final GiB | index.db share | verify |\n")
	fmt.Fprintf(&b, "| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | --- |\n")
	for _, c := range r.Cells {
		verifyStr := "PASS"
		if c.UpstreamBugBlocked {
			verifyStr = fmt.Sprintf("BLOCKED (%s: %s)", c.UpstreamBugPhase, c.UpstreamBugError)
		} else if !c.Verify.ParityOK {
			verifyStr = "FAIL"
		}
		idxShare := "-"
		if c.Compact.DiskBreakdown.IndexDBBytes > 0 {
			idxShare = fmt.Sprintf("%.2f%%", c.Compact.DiskBreakdown.IndexDBShare*100)
		}
		fmt.Fprintf(&b, "| `%s` | %.2f | %.2f | %.3f | %.3f | %.3f | %.3f | %s | %s |\n",
			c.Cell,
			c.Rebuild.WallSec,
			c.Compact.WallSec,
			float64(c.Rebuild.PeakRSSBytes)/gibBytes,
			float64(c.Compact.PeakRSSBytes)/gibBytes,
			float64(c.Rebuild.DiskBytes)/gibBytes,
			float64(c.FinalDiskBytes)/gibBytes,
			idxShare,
			verifyStr,
		)
	}

	fmt.Fprintf(&b, "\n## TreeDB Outer-Leaf Frame Stats (Post-Compact On-Disk `leaf_vlog`)\n\n")
	fmt.Fprintf(&b, "| cell | codecs | frames | K=32 frames | avg K | pages | stripped raw/frame B | compressed/frame B | rho_leaf (vs stripped) | rho_leaf (vs 4KiB) | free-gap strip | leaf_vlog MiB | index.db MiB |\n")
	fmt.Fprintf(&b, "| --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |\n")
	for _, c := range r.Cells {
		if c.Engine != "TreeDB" {
			continue
		}
		fs := c.Compact.LeafVLogFrameScan
		var codecParts []string
		for k := range fs.CodecFrames {
			codecParts = append(codecParts, k)
		}
		sort.Strings(codecParts)
		codecSummary := "-"
		if len(codecParts) > 0 {
			formatted := make([]string, 0, len(codecParts))
			for _, k := range codecParts {
				formatted = append(formatted, fmt.Sprintf("%s:%d", k, fs.CodecFrames[k]))
			}
			codecSummary = strings.Join(formatted, ", ")
		}
		fmt.Fprintf(&b, "| `%s` | %s | %d | %d | %.2f | %d | %.1f | %.1f | %.4f | %.4f | %.4f | %.2f | %.2f |\n",
			c.Cell,
			codecSummary,
			fs.Frames,
			fs.K32Frames,
			fs.AvgK,
			fs.Pages,
			fs.AvgStrippedRawPerFrame,
			fs.AvgCompressedPerFrame,
			fs.RhoLeafVsStripped,
			fs.RhoLeafVs4KiB,
			fs.FreeGapStripRatio,
			float64(c.Compact.DiskBreakdown.LeafVLogBytes)/mibBytes,
			float64(c.Compact.DiskBreakdown.IndexDBBytes)/mibBytes,
		)
	}

	// Sort cell vlog_block metrics for deterministic rendering.
	for _, c := range r.Cells {
		if c.Engine != "TreeDB" || len(c.Rebuild.OuterLeafStats.VlogBlockMetrics) == 0 {
			continue
		}
		codecs := make([]string, 0, len(c.Rebuild.OuterLeafStats.VlogBlockMetrics))
		for k := range c.Rebuild.OuterLeafStats.VlogBlockMetrics {
			codecs = append(codecs, k)
		}
		sort.Strings(codecs)
		fmt.Fprintf(&b, "\n- `%s` rebuild `vlog_block` stats:", c.Cell)
		for _, k := range codecs {
			m := c.Rebuild.OuterLeafStats.VlogBlockMetrics[k]
			fmt.Fprintf(&b, " `%s`(frames=%d avgK=%.2f ratio=%.4f)", k, m.Frames, m.AvgK, m.Ratio)
		}
		fmt.Fprintln(&b)
	}
	return b.String()
}
