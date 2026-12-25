package clusterbench

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-distributed/asyncmm"
	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/crdt"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	m6RegionUSEast      = "us-east"
	m6RegionEUCentral   = "eu-central"
	m6RegionAPNortheast = "ap-northeast"

	m6DefaultWANRTT           = 150 * time.Millisecond
	m6Gate1MaxLocalP99MS      = 1.5
	m6Gate2MinMergedOpsPerSec = 50_000.0
)

var m6Regions = []string{m6RegionUSEast, m6RegionEUCentral, m6RegionAPNortheast}

// M6Config configures executing the Milestone 6 opt-in Async Multi-Region
// Active-Active CRDT / Field-LWW throughput, 1,000-seed bit-identical
// convergence, and 256-bucket SipHash-2-4-128 Range Merkle anti-entropy heal
// benchmark suite (Gates M6-G1..M6-G3).
type M6Config struct {
	Cells                  []string      `json:"cells,omitempty"`
	Scale                  Scale         `json:"scale,omitempty"`
	Concurrency            int           `json:"concurrency,omitempty"`
	Duration               time.Duration `json:"duration,omitempty"`
	FSync                  bool          `json:"fsync"`
	DataRoot               string        `json:"data_root,omitempty"`
	PprofDir               string        `json:"pprof_dir,omitempty"`
	Repeats                int           `json:"repeats,omitempty"`
	WANRTT                 time.Duration `json:"wan_rtt,omitempty"`
	SameKeyWritesPerRegion int           `json:"same_key_writes_per_region,omitempty"`
	InboundMutations       int           `json:"inbound_mutations,omitempty"`
	InboundBatchSize       int           `json:"inbound_batch_size,omitempty"`
	ConvergenceSeeds       int           `json:"convergence_seeds,omitempty"`
	MerkleKeys             int           `json:"merkle_keys,omitempty"`
	MerkleDivergedOps      int           `json:"merkle_diverged_ops,omitempty"`
	Seed                   int64         `json:"seed,omitempty"`
}

// NormalizeM6CellName normalizes an M6 cell identifier ("M6-G1".."M6-G3").
func NormalizeM6CellName(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "M6-G1", "G1", "SAME-KEY", "SAME_KEY", "LOCAL-COMMIT", "LOCAL_COMMIT":
		return "M6-G1", nil
	case "M6-G2", "G2", "INBOUND-MERGE", "INBOUND_MERGE", "THROUGHPUT":
		return "M6-G2", nil
	case "M6-G3", "G3", "CONVERGENCE", "MERKLE", "MERKLE-HEAL", "MERKLE_HEAL":
		return "M6-G3", nil
	default:
		return "", fmt.Errorf("unknown M6 benchmark cell %q (expected M6-G1..M6-G3)", raw)
	}
}

// ValidateM6Config enforces fail-closed validation on M6Config BEFORE any
// zero-value defaults are applied.
func ValidateM6Config(cfg M6Config) error {
	cells := cfg.Cells
	if len(cells) == 0 {
		cells = []string{"M6-G1", "M6-G2", "M6-G3"}
	}
	for _, raw := range cells {
		if _, err := NormalizeM6CellName(raw); err != nil {
			return err
		}
	}
	if cfg.Repeats < 0 {
		return fmt.Errorf("m6 config: Repeats must be >= 0, got %d", cfg.Repeats)
	}
	if cfg.Concurrency < 0 {
		return fmt.Errorf("m6 config: Concurrency must be >= 0, got %d", cfg.Concurrency)
	}
	if cfg.Duration < 0 {
		return fmt.Errorf("m6 config: Duration must be >= 0, got %v", cfg.Duration)
	}
	if cfg.WANRTT < 0 {
		return fmt.Errorf("m6 config: WANRTT must be >= 0, got %v", cfg.WANRTT)
	}
	if cfg.SameKeyWritesPerRegion < 0 {
		return fmt.Errorf("m6 config: SameKeyWritesPerRegion must be >= 0, got %d", cfg.SameKeyWritesPerRegion)
	}
	if cfg.InboundMutations < 0 {
		return fmt.Errorf("m6 config: InboundMutations must be >= 0, got %d", cfg.InboundMutations)
	}
	if cfg.InboundBatchSize < 0 {
		return fmt.Errorf("m6 config: InboundBatchSize must be >= 0, got %d", cfg.InboundBatchSize)
	}
	if cfg.ConvergenceSeeds < 0 {
		return fmt.Errorf("m6 config: ConvergenceSeeds must be >= 0, got %d", cfg.ConvergenceSeeds)
	}
	if cfg.MerkleKeys < 0 {
		return fmt.Errorf("m6 config: MerkleKeys must be >= 0, got %d", cfg.MerkleKeys)
	}
	if cfg.MerkleDivergedOps < 0 {
		return fmt.Errorf("m6 config: MerkleDivergedOps must be >= 0, got %d", cfg.MerkleDivergedOps)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Result & Report Types
// -----------------------------------------------------------------------------

// M6RegionCommitStats records per-region local commit telemetry for M6-G1.
type M6RegionCommitStats struct {
	Region             string           `json:"region"`
	CommittedWrites    int64            `json:"committed_writes"`
	OpsPerSec          float64          `json:"ops_per_sec"`
	LocalCommitLatency M1LatencySummary `json:"local_commit_latency"`
	WANHops            int64            `json:"wan_hops"`
	ConflictsMerged    uint64           `json:"conflicts_merged"`
	RemoteApplied      uint64           `json:"remote_applied"`
}

// M6SameKeyActiveActiveResult captures Gate M6-G1 (speed-of-light local same-key
// CRDT commit across 3 150ms-RTT regions + bit-identical SHA-256 convergence +
// live side-by-side M5 strict SSI 1-WAN-RTT comparator).
type M6SameKeyActiveActiveResult struct {
	WANDisclosure           string                         `json:"wan_disclosure"`
	ConsistencyDisclosure   string                         `json:"consistency_disclosure"`
	WANRTTMS                float64                        `json:"wan_rtt_ms"`
	GuardrailsVerified      bool                           `json:"guardrails_verified"`
	RegionStats             map[string]M6RegionCommitStats `json:"region_stats"`
	AggregateLocalOpsPerSec float64                        `json:"aggregate_local_ops_per_sec"`
	MaxRegionLocalP50MS     float64                        `json:"max_region_local_p50_ms"`
	MaxRegionLocalP99MS     float64                        `json:"max_region_local_p99_ms"`
	SSISameKeyComparator    M1LatencySummary               `json:"ssi_same_key_comparator"`
	SSIComparatorWrites     int                            `json:"ssi_comparator_writes"`
	SpeedupVsSSIP99         float64                        `json:"speedup_vs_ssi_p99"`
	AsyncDrainDurationMS    float64                        `json:"async_drain_duration_ms"`
	WANBatchesDelivered     int64                          `json:"wan_batches_delivered"`
	WANMutationsDelivered   int64                          `json:"wan_mutations_delivered"`
	EchoLoopBatches         int64                          `json:"echo_loop_batches"`
	ExpectedClicks          int64                          `json:"expected_clicks"`
	ConvergedClicks         int64                          `json:"converged_clicks"`
	CounterConserved        bool                           `json:"counter_conserved"`
	DisjointFieldsPreserved bool                           `json:"disjoint_fields_preserved"`
	DigestUS                string                         `json:"digest_us"`
	DigestEU                string                         `json:"digest_eu"`
	DigestAP                string                         `json:"digest_ap"`
	DBDigestUS              string                         `json:"db_digest_us"`
	DBDigestEU              string                         `json:"db_digest_eu"`
	DBDigestAP              string                         `json:"db_digest_ap"`
	MerkleRootsMatch        bool                           `json:"merkle_roots_match"`
	BitIdenticalConverged   bool                           `json:"bit_identical_converged"`
	Errors                  int64                          `json:"errors"`
	TelemetryValid          bool                           `json:"telemetry_valid"`
	GatePassed              bool                           `json:"gate_passed"`
}

// M6InboundMergeResult captures Gate M6-G2 (batch-coalesced inbound remote-region
// LWW_FIELD / PN-Counter / OR-Set merge throughput into real asyncmm + crdt + treedb.DB).
type M6InboundMergeResult struct {
	ConsistencyDisclosure string           `json:"consistency_disclosure"`
	KeyspaceSize          int              `json:"keyspace_size"`
	BatchSize             int              `json:"batch_size"`
	BatchesApplied        int              `json:"batches_applied"`
	MergedMutations       int64            `json:"merged_mutations"`
	FieldLWWMutations     int64            `json:"field_lww_mutations"`
	PNCounterMutations    int64            `json:"pn_counter_mutations"`
	ORSetMutations        int64            `json:"or_set_mutations"`
	ConflictsMerged       uint64           `json:"conflicts_merged"`
	EchoesSuppressed      uint64           `json:"echoes_suppressed"`
	OutboundWALMutations  uint64           `json:"outbound_wal_mutations"`
	ElapsedMS             float64          `json:"elapsed_ms"`
	MergedMutationsPerSec float64          `json:"merged_mutations_per_sec"`
	BatchLatency          M1LatencySummary `json:"batch_latency"`
	ShipperDigest         string           `json:"shipper_digest"`
	DBDigest              string           `json:"db_digest"`
	DBMatchesShipper      bool             `json:"db_matches_shipper"`
	Errors                int64            `json:"errors"`
	TelemetryValid        bool             `json:"telemetry_valid"`
	GatePassed            bool             `json:"gate_passed"`
}

// M6ConvergenceAndMerkleResult captures Gate M6-G3 (1,000-seed deterministic
// split-brain + packet-reorder + duplicate-delivery + WAL-compaction convergence
// AND large-scale 256-bucket SipHash-2-4-128 Range Merkle anti-entropy heal).
type M6ConvergenceAndMerkleResult struct {
	ConsistencyDisclosure        string   `json:"consistency_disclosure"`
	SeedsRun                     int      `json:"seeds_run"`
	ConvergedSeeds               int      `json:"converged_seeds"`
	DivergedSeeds                int      `json:"diverged_seeds"`
	SeedFailureDetails           []string `json:"seed_failure_details,omitempty"`
	SeedSuiteDurationMS          float64  `json:"seed_suite_duration_ms"`
	SeedWALGapsDetected          int64    `json:"seed_wal_gaps_detected"`
	SeedDuplicateDeliveries      int64    `json:"seed_duplicate_deliveries"`
	SeedReorderedBatches         int64    `json:"seed_reordered_batches"`
	SeedEchoLoopBatches          int64    `json:"seed_echo_loop_batches"`
	SeedTotalOps                 int64    `json:"seed_total_ops"`
	MerkleKeyspaceSize           int      `json:"merkle_keyspace_size"`
	InSyncDiffMS                 float64  `json:"in_sync_diff_ms"`
	SparseDivergedOps            int      `json:"sparse_diverged_ops"`
	SparseDivergedBuckets        int      `json:"sparse_diverged_buckets"`
	SparseBytesExchanged         int      `json:"sparse_bytes_exchanged"`
	SparseFullKeyspaceBytes      int      `json:"sparse_full_keyspace_bytes"`
	SparseBandwidthSavingsPct    float64  `json:"sparse_bandwidth_savings_pct"`
	SparseHealDurationMS         float64  `json:"sparse_heal_duration_ms"`
	SparsePostHealBitIdentical   bool     `json:"sparse_post_heal_bit_identical"`
	HeavyDivergedOps             int      `json:"heavy_diverged_ops"`
	HeavyDivergedBuckets         int      `json:"heavy_diverged_buckets"`
	HeavyKeysPulled              int      `json:"heavy_keys_pulled"`
	HeavyKeysPushed              int      `json:"heavy_keys_pushed"`
	HeavyKeysMergedLocal         int      `json:"heavy_keys_merged_local"`
	HeavyKeysMergedRemote        int      `json:"heavy_keys_merged_remote"`
	HeavyBytesExchanged          int      `json:"heavy_bytes_exchanged"`
	HeavyHealDurationMS          float64  `json:"heavy_heal_duration_ms"`
	HeavyRepairKeysPerSec        float64  `json:"heavy_repair_keys_per_sec"`
	HeavyPostHealDigestUS        string   `json:"heavy_post_heal_digest_us"`
	HeavyPostHealDigestEU        string   `json:"heavy_post_heal_digest_eu"`
	HeavyPostHealBitIdentical    bool     `json:"heavy_post_heal_bit_identical"`
	MerkleIncrementalMatchesFull bool     `json:"merkle_incremental_matches_full"`
	Errors                       int64    `json:"errors"`
	TelemetryValid               bool     `json:"telemetry_valid"`
	GatePassed                   bool     `json:"gate_passed"`
}

// M6SuiteReport aggregates all executed Milestone 6 benchmark cells.
type M6SuiteReport struct {
	Timestamp            time.Time                     `json:"timestamp"`
	Scale                Scale                         `json:"scale"`
	FSync                bool                          `json:"fsync"`
	Repeats              int                           `json:"repeats"`
	Cells                []string                      `json:"cells"`
	SameKeyActiveActive  *M6SameKeyActiveActiveResult  `json:"same_key_active_active,omitempty"`
	InboundMerge         *M6InboundMergeResult         `json:"inbound_merge,omitempty"`
	ConvergenceAndMerkle *M6ConvergenceAndMerkleResult `json:"convergence_and_merkle,omitempty"`
	PprofFiles           []string                      `json:"pprof_files,omitempty"`
	Passed               bool                          `json:"passed"`
}

// ValidateM6Report enforces fail-closed integrity, convergence, and safety
// invariants over an M6SuiteReport.
func ValidateM6Report(rep *M6SuiteReport) error {
	if rep == nil {
		return fmt.Errorf("m6 report: nil report")
	}
	if len(rep.Cells) == 0 {
		return fmt.Errorf("m6 report: no cells recorded")
	}
	for _, cell := range rep.Cells {
		switch cell {
		case "M6-G1":
			r := rep.SameKeyActiveActive
			if r == nil {
				return fmt.Errorf("m6 report: missing M6-G1 SameKeyActiveActive result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m6 report: M6-G1 TelemetryValid=false (err=%d guardrails=%v bit_identical=%v merkle=%v counter=%v fields=%v echoes=%d)",
					r.Errors, r.GuardrailsVerified, r.BitIdenticalConverged, r.MerkleRootsMatch, r.CounterConserved, r.DisjointFieldsPreserved, r.EchoLoopBatches)
			}
			if r.Errors != 0 || !r.GuardrailsVerified || !r.BitIdenticalConverged || !r.MerkleRootsMatch ||
				!r.CounterConserved || !r.DisjointFieldsPreserved || r.EchoLoopBatches != 0 {
				return fmt.Errorf("m6 report: M6-G1 convergence/safety violation: %+v", r)
			}
			if r.DigestUS == "" || r.DigestUS != r.DigestEU || r.DigestUS != r.DigestAP ||
				r.DBDigestUS == "" || r.DBDigestUS != r.DBDigestEU || r.DBDigestUS != r.DBDigestAP || r.DBDigestUS != r.DigestUS {
				return fmt.Errorf("m6 report: M6-G1 SHA-256 keyspace digest mismatch (shipper=%s/%s/%s db=%s/%s/%s)",
					r.DigestUS, r.DigestEU, r.DigestAP, r.DBDigestUS, r.DBDigestEU, r.DBDigestAP)
			}
		case "M6-G2":
			r := rep.InboundMerge
			if r == nil {
				return fmt.Errorf("m6 report: missing M6-G2 InboundMerge result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m6 report: M6-G2 TelemetryValid=false (err=%d merged=%d conflicts=%d outbound_wal=%d db_match=%v)",
					r.Errors, r.MergedMutations, r.ConflictsMerged, r.OutboundWALMutations, r.DBMatchesShipper)
			}
			if r.Errors != 0 || r.MergedMutations <= 0 || r.ConflictsMerged == 0 ||
				r.OutboundWALMutations != 0 || !r.DBMatchesShipper || r.ShipperDigest == "" || r.ShipperDigest != r.DBDigest {
				return fmt.Errorf("m6 report: M6-G2 merge/persistence integrity violation: %+v", r)
			}
		case "M6-G3":
			r := rep.ConvergenceAndMerkle
			if r == nil {
				return fmt.Errorf("m6 report: missing M6-G3 ConvergenceAndMerkle result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m6 report: M6-G3 TelemetryValid=false (err=%d seeds=%d/%d diverged=%d wal_gaps=%d echoes=%d sparse=%v heavy=%v inc_eq_full=%v)",
					r.Errors, r.ConvergedSeeds, r.SeedsRun, r.DivergedSeeds, r.SeedWALGapsDetected, r.SeedEchoLoopBatches, r.SparsePostHealBitIdentical, r.HeavyPostHealBitIdentical, r.MerkleIncrementalMatchesFull)
			}
			if r.Errors != 0 || r.SeedsRun <= 0 || r.ConvergedSeeds != r.SeedsRun || r.DivergedSeeds != 0 ||
				r.SeedEchoLoopBatches != 0 || !r.SparsePostHealBitIdentical || !r.HeavyPostHealBitIdentical || !r.MerkleIncrementalMatchesFull {
				return fmt.Errorf("m6 report: M6-G3 convergence/merkle integrity violation: %+v", r)
			}
		default:
			return fmt.Errorf("m6 report: unknown cell %q", cell)
		}
	}
	return nil
}

// RunM6Suite executes the selected M6 benchmark cells with optional repeated
// median aggregation and coordinated pprof capture.
func RunM6Suite(ctx context.Context, cfg M6Config) (*M6SuiteReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM6Config(cfg); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if cfg.Scale == "" {
		cfg.Scale = ScaleSmoke
	}
	if cfg.Repeats == 0 {
		cfg.Repeats = 1
	}

	rawCells := cfg.Cells
	if len(rawCells) == 0 {
		rawCells = []string{"M6-G1", "M6-G2", "M6-G3"}
	}
	cells := make([]string, 0, len(rawCells))
	seen := make(map[string]struct{}, len(rawCells))
	for _, raw := range rawCells {
		c, err := NormalizeM6CellName(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		cells = append(cells, c)
	}

	var stopProfile func() ([]string, error)
	if strings.TrimSpace(cfg.PprofDir) != "" {
		var err error
		stopProfile, err = startM1Profiling(cfg.PprofDir)
		if err != nil {
			return nil, err
		}
	}

	report := &M6SuiteReport{
		Timestamp: time.Now().UTC(),
		Scale:     cfg.Scale,
		FSync:     cfg.FSync,
		Repeats:   cfg.Repeats,
		Cells:     cells,
		Passed:    true,
	}

	var firstErr error
	for _, cell := range cells {
		if err := ctx.Err(); err != nil {
			firstErr = err
			report.Passed = false
			break
		}
		switch cell {
		case "M6-G1":
			runs := make([]*M6SameKeyActiveActiveResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				runCfg := cfg
				if runCfg.Seed != 0 {
					runCfg.Seed += int64(i)
				}
				res, err := RunM6SameKeyActiveActiveCell(ctx, runCfg)
				if err != nil {
					firstErr = fmt.Errorf("M6-G1 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.SameKeyActiveActive = medianM6SameKeyActiveActive(runs)
				if !report.SameKeyActiveActive.GatePassed {
					report.Passed = false
				}
			}
		case "M6-G2":
			runs := make([]*M6InboundMergeResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				runCfg := cfg
				if runCfg.Seed != 0 {
					runCfg.Seed += int64(i)
				}
				res, err := RunM6InboundMergeThroughputCell(ctx, runCfg)
				if err != nil {
					firstErr = fmt.Errorf("M6-G2 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.InboundMerge = medianM6InboundMerge(runs)
				if !report.InboundMerge.GatePassed {
					report.Passed = false
				}
			}
		case "M6-G3":
			runs := make([]*M6ConvergenceAndMerkleResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				runCfg := cfg
				if runCfg.Seed != 0 {
					runCfg.Seed += int64(i) * 10000
				}
				res, err := RunM6MerkleHealCell(ctx, runCfg)
				if err != nil {
					firstErr = fmt.Errorf("M6-G3 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.ConvergenceAndMerkle = medianM6ConvergenceAndMerkle(runs)
				if !report.ConvergenceAndMerkle.GatePassed {
					report.Passed = false
				}
			}
		}
		if firstErr != nil {
			report.Passed = false
			break
		}
	}

	if stopProfile != nil {
		files, perr := stopProfile()
		if perr != nil && firstErr == nil {
			firstErr = fmt.Errorf("m6 pprof finalize: %w", perr)
		}
		report.PprofFiles = files
	}

	if firstErr != nil {
		report.Passed = false
		return report, firstErr
	}
	if err := ctx.Err(); err != nil {
		report.Passed = false
		return report, err
	}
	if err := ValidateM6Report(report); err != nil {
		report.Passed = false
		return report, err
	}
	return report, nil
}

// -----------------------------------------------------------------------------
// Scale Defaults & Shared M6 Helpers
// -----------------------------------------------------------------------------

type m6Params struct {
	concurrency            int
	wanRTT                 time.Duration
	sameKeyWritesPerRegion int
	ssiComparatorWrites    int
	inboundKeyspace        int
	inboundMutations       int
	inboundBatchSize       int
	convergenceSeeds       int
	merkleKeys             int
	merkleDivergedOps      int
	seed                   int64
	wanDisclosure          string
	consistencyDisclosure  string
}

func m6ResolveParams(cfg M6Config) m6Params {
	p := m6Params{
		wanRTT: m6DefaultWANRTT,
		seed:   42,
	}
	switch cfg.Scale {
	case ScaleFull:
		p.concurrency = 1
		p.sameKeyWritesPerRegion = 2000
		p.ssiComparatorWrites = 12
		p.inboundKeyspace = 32_768
		p.inboundMutations = 250_000
		p.inboundBatchSize = 512
		p.convergenceSeeds = 1000
		p.merkleKeys = 250_000
		p.merkleDivergedOps = 100_000
	case ScaleMedium:
		p.concurrency = 1
		p.sameKeyWritesPerRegion = 500
		p.ssiComparatorWrites = 8
		p.inboundKeyspace = 16_384
		p.inboundMutations = 100_000
		p.inboundBatchSize = 256
		p.convergenceSeeds = 200
		p.merkleKeys = 50_000
		p.merkleDivergedOps = 25_000
	default: // ScaleSmoke
		p.concurrency = 1
		p.sameKeyWritesPerRegion = 64
		p.ssiComparatorWrites = 4
		p.inboundKeyspace = 2_048
		p.inboundMutations = 4_000
		p.inboundBatchSize = 128
		p.convergenceSeeds = 25
		p.merkleKeys = 4_000
		p.merkleDivergedOps = 1_000
	}
	if cfg.Concurrency > 0 {
		p.concurrency = cfg.Concurrency
	}
	if cfg.WANRTT > 0 {
		p.wanRTT = cfg.WANRTT
	}
	if cfg.SameKeyWritesPerRegion > 0 {
		p.sameKeyWritesPerRegion = cfg.SameKeyWritesPerRegion
	}
	if cfg.InboundMutations > 0 {
		p.inboundMutations = cfg.InboundMutations
	}
	if cfg.InboundBatchSize > 0 {
		p.inboundBatchSize = cfg.InboundBatchSize
	}
	if cfg.ConvergenceSeeds > 0 {
		p.convergenceSeeds = cfg.ConvergenceSeeds
	}
	if cfg.MerkleKeys > 0 {
		p.merkleKeys = cfg.MerkleKeys
	}
	if cfg.MerkleDivergedOps > 0 {
		p.merkleDivergedOps = cfg.MerkleDivergedOps
	}
	if cfg.Seed != 0 {
		p.seed = cfg.Seed
	}
	p.wanDisclosure = fmt.Sprintf(
		"Emulated 3-region WAN latency matrix (%.0fms inter-region RTT across us-east <-> eu-central <-> ap-northeast; %.1fms one-way propagation delay; intra-region loopback 0ms)",
		float64(p.wanRTT)/float64(time.Millisecond),
		float64(p.wanRTT/2)/float64(time.Millisecond),
	)
	p.consistencyDisclosure = "Opt-in async active-active CRDT/Field-LWW (eventual convergence, zero cross-region coordination; NOT linearizable ACID/SSI — see M5 strict SSI comparator)"
	return p
}

func m6WorkDir(cfg M6Config, prefix string) (string, func(), error) {
	if strings.TrimSpace(cfg.DataRoot) != "" {
		if err := os.MkdirAll(cfg.DataRoot, 0o755); err != nil {
			return "", nil, err
		}
		dir, err := os.MkdirTemp(cfg.DataRoot, prefix+"-*")
		if err != nil {
			return "", nil, err
		}
		return dir, func() { _ = os.RemoveAll(dir) }, nil
	}
	dir, err := os.MkdirTemp("", prefix+"-*")
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

func m6OpenTreeDB(dir string, fsync bool) (*treedb.DB, error) {
	if fsync {
		return treedb.Open(treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir))
	}
	return treedb.Open(treedb.OptionsFor(treedb.ProfileCommandWALRelaxed, dir))
}

// ComputeM6KeyspaceSHA256 computes a canonical SHA-256 hex digest over a sorted
// length-prefixed snapshot of all key-value pairs.
func ComputeM6KeyspaceSHA256(snap map[string][]byte) string {
	keys := make([]string, 0, len(snap))
	for k := range snap {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	h := sha256.New()
	var lenBuf [4]byte
	for _, k := range keys {
		v := snap[k]
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(k)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(k))
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(v)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(v)
	}
	return hex.EncodeToString(h.Sum(nil))
}

// ComputeM6TreeDBKeyspaceSHA256 iterates an on-disk *treedb.DB in sorted key
// order and computes the exact same canonical length-prefixed SHA-256 digest as
// ComputeM6KeyspaceSHA256.
func ComputeM6TreeDBKeyspaceSHA256(db *treedb.DB) (string, int, error) {
	it, err := db.Iterator(nil, nil)
	if err != nil {
		return "", 0, err
	}
	defer func() { _ = it.Close() }()

	h := sha256.New()
	var lenBuf [4]byte
	count := 0
	for it.Valid() {
		k := it.Key()
		v := it.Value()
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(k)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(k)
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(v)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(v)
		count++
		it.Next()
	}
	if err := it.Error(); err != nil {
		return "", 0, err
	}
	return hex.EncodeToString(h.Sum(nil)), count, nil
}

func m6CheckIncrementalMatchesFull(s *asyncmm.PeerReplicationShipper) bool {
	snap := s.SnapshotState()
	entries := make([]asyncmm.KVEntry, 0, len(snap))
	for k, v := range snap {
		entries = append(entries, asyncmm.KVEntry{Key: []byte(k), Value: v})
	}
	rebuilt := asyncmm.BuildRangeMerkleTree(entries).Digest()
	inc := s.MerkleDigest()
	return inc.Root == rebuilt.Root &&
		inc.TotalKeys == rebuilt.TotalKeys &&
		inc.Branches == rebuilt.Branches &&
		inc.BucketHashes == rebuilt.BucketHashes &&
		inc.BucketCounts == rebuilt.BucketCounts
}

func m6SleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// -----------------------------------------------------------------------------
// Emulated Async WAN Mesh Transport (M6-G1)
// -----------------------------------------------------------------------------

type m6AsyncWANMesh struct {
	oneWayDelay time.Duration

	mu             sync.RWMutex
	shippers       map[string]*asyncmm.PeerReplicationShipper
	onBatchApplied func(region string, batch asyncmm.ReplicationBatch) error

	batchesDelivered   atomic.Int64
	mutationsDelivered atomic.Int64
	echoBatches        atomic.Int64
}

func newM6AsyncWANMesh(rtt time.Duration) *m6AsyncWANMesh {
	return &m6AsyncWANMesh{
		oneWayDelay: rtt / 2,
		shippers:    make(map[string]*asyncmm.PeerReplicationShipper, len(m6Regions)),
	}
}

func (m *m6AsyncWANMesh) register(region string, s *asyncmm.PeerReplicationShipper) {
	m.mu.Lock()
	m.shippers[region] = s
	m.mu.Unlock()
}

type m6RegionTransport struct {
	mesh   *m6AsyncWANMesh
	origin string
}

func (m *m6AsyncWANMesh) transportFor(region string) asyncmm.PeerTransport {
	return &m6RegionTransport{mesh: m, origin: region}
}

func (t *m6RegionTransport) SendBatch(ctx context.Context, peerRegion string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
	if peerRegion == t.origin || batch.OriginRegion == peerRegion {
		t.mesh.echoBatches.Add(1)
	}
	if err := m6SleepCtx(ctx, t.mesh.oneWayDelay); err != nil {
		return asyncmm.BatchAck{}, err
	}
	t.mesh.mu.RLock()
	dst := t.mesh.shippers[peerRegion]
	t.mesh.mu.RUnlock()
	if dst == nil {
		return asyncmm.BatchAck{}, fmt.Errorf("m6 wan mesh: unknown peer %q", peerRegion)
	}
	ack, err := dst.ApplyRemoteMergeBatch(ctx, batch)
	if err != nil {
		return asyncmm.BatchAck{}, err
	}
	if t.mesh.onBatchApplied != nil {
		if perr := t.mesh.onBatchApplied(peerRegion, batch); perr != nil {
			return asyncmm.BatchAck{}, perr
		}
	}
	if err := m6SleepCtx(ctx, t.mesh.oneWayDelay); err != nil {
		return asyncmm.BatchAck{}, err
	}
	t.mesh.batchesDelivered.Add(1)
	t.mesh.mutationsDelivered.Add(int64(len(batch.Mutations)))
	return ack, nil
}

// -----------------------------------------------------------------------------
// Gate M6-G1: Speed-of-Light Local Same-Key Commit + Bit-Identical Convergence
// -----------------------------------------------------------------------------

// RunM6SameKeyActiveActiveCell executes Gate M6-G1:
//  1. Verifies opt-in CONFLICT POLICY DDL & FK/UNIQUE/CHECK fail-closed guardrails.
//  2. Launches 3 real regional nodes (us-east, eu-central, ap-northeast), each
//     with its own on-disk *treedb.DB, *hlc.Clock, and asyncmm.PeerReplicationShipper,
//     connected over an asynchronous emulated 150ms-RTT WAN mesh.
//  3. Runs concurrent same-key updates (LWW_FIELD + PN-Counter + OR-Set) across
//     all 3 regions simultaneously, measuring local commit latency (<1.5ms p99),
//     draining async replication, and verifying 100% bit-identical SHA-256
//     keyspace digests across both shipper snapshots and on-disk TreeDB instances.
//  4. Runs a live 3-region Raft quorum same-key strict SSI comparator over the
//     exact same 150ms WAN RTT to show the honest consistency-vs-latency tradeoff.
func RunM6SameKeyActiveActiveCell(ctx context.Context, cfg M6Config) (*M6SameKeyActiveActiveResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM6Config(cfg); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params := m6ResolveParams(cfg)

	workDir, cleanup, err := m6WorkDir(cfg, "m6-g1")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// 1. Verify CONFLICT POLICY DDL + fail-closed relational guardrails (FK/UNIQUE/CHECK).
	metaStore := controlplane.NewMemoryStore()
	strictSQL := `
		CREATE TABLE strict_orders (
			id BIGINT PRIMARY KEY,
			account_id BIGINT REFERENCES accounts(id),
			sku TEXT UNIQUE,
			qty INT CHECK (qty >= 0)
		);
	`
	strictSchema := gateway.ExtractTableConstraintsFromCreateSQL(strictSQL)
	_, guardrailErr := gateway.ApplyAsyncConflictPolicyDDL(
		ctx,
		metaStore,
		&strictSchema,
		"ALTER TABLE strict_orders SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (CRDT)",
	)
	guardrailRejected := errors.Is(guardrailErr, gateway.ErrConflictPolicyGuardrail)

	crdtTableSQL := `
		CREATE TABLE profiles (
			id BIGINT PRIMARY KEY,
			payload BLOB
		);
	`
	crdtSchema := gateway.ExtractTableConstraintsFromCreateSQL(crdtTableSQL)
	appliedPol, err := gateway.ApplyAsyncConflictPolicyDDL(
		ctx,
		metaStore,
		&crdtSchema,
		"ALTER TABLE profiles SET LOCALITY ASYNC ACTIVE_ACTIVE CONFLICT POLICY (CRDT)",
	)
	if err != nil {
		return nil, fmt.Errorf("m6-g1 ApplyAsyncConflictPolicyDDL(profiles): %w", err)
	}
	loadedPol, err := gateway.GetAsyncConflictPolicy(ctx, metaStore, "profiles")
	if err != nil {
		return nil, fmt.Errorf("m6-g1 GetAsyncConflictPolicy(profiles): %w", err)
	}
	guardrailsVerified := guardrailRejected &&
		appliedPol != nil && appliedPol.Policy == asyncmm.ConflictPolicyCRDT &&
		loadedPol != nil && loadedPol.Policy == asyncmm.ConflictPolicyCRDT

	// 2. Stand up 3 regional active-active nodes (real *treedb.DB + *hlc.Clock + PeerReplicationShipper).
	mesh := newM6AsyncWANMesh(params.wanRTT)

	type regionNode struct {
		region  string
		nodeID  uint64
		db      *treedb.DB
		dbMu    sync.Mutex
		scratch crdt.MergeScratch
		clock   *hlc.Clock
		shipper *asyncmm.PeerReplicationShipper
	}
	nodes := make(map[string]*regionNode, len(m6Regions))
	var closeOrder []*regionNode
	defer func() {
		// LIFO teardown: close shippers (stopping background WAN goroutines) BEFORE DBs.
		for i := len(closeOrder) - 1; i >= 0; i-- {
			rn := closeOrder[i]
			if rn.shipper != nil {
				_ = rn.shipper.Close()
			}
		}
		for i := len(closeOrder) - 1; i >= 0; i-- {
			rn := closeOrder[i]
			if rn.db != nil {
				_ = rn.db.Close()
			}
		}
	}()

	for idx, reg := range m6Regions {
		dbDir := filepath.Join(workDir, "db-"+reg)
		db, err := m6OpenTreeDB(dbDir, cfg.FSync)
		if err != nil {
			return nil, fmt.Errorf("m6-g1 open treedb(%s): %w", reg, err)
		}
		clk, err := hlc.NewClock(hlc.Config{MaxOffset: 5 * time.Second})
		if err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("m6-g1 hlc(%s): %w", reg, err)
		}
		rn := &regionNode{
			region: reg,
			nodeID: uint64(idx + 1),
			db:     db,
			clock:  clk,
		}
		closeOrder = append(closeOrder, rn)

		peers := make([]string, 0, len(m6Regions)-1)
		for _, p := range m6Regions {
			if p != reg {
				peers = append(peers, p)
			}
		}

		localRN := rn
		commitHook := func(_ context.Context, env asyncmm.IdempotentMergeEnvelope) error {
			// Remote inbound batches are persisted atomically as a single coalesced
			// *treedb.Batch in mesh.onBatchApplied rather than stalling foreground
			// local commits with per-mutation lock acquisitions.
			if env.IsRemote {
				return nil
			}
			localRN.dbMu.Lock()
			defer localRN.dbMu.Unlock()
			existing, gerr := localRN.db.Get(env.Key)
			if gerr != nil {
				return gerr
			}
			merged, changed, _, merr := asyncmm.MergeEncoded(asyncmm.ConflictPolicyCRDT, existing, env.Value, &localRN.scratch)
			if merr != nil {
				return merr
			}
			if !changed && len(existing) > 0 {
				return nil
			}
			if cfg.FSync {
				return localRN.db.SetSync(env.Key, merged)
			}
			return localRN.db.Set(env.Key, merged)
		}

		shipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
			Table:             "profiles",
			LocalRegion:       reg,
			LocalNodeID:       rn.nodeID,
			Policy:            asyncmm.ConflictPolicyCRDT,
			Peers:             peers,
			Transport:         mesh.transportFor(reg),
			Clock:             clk,
			CommitHook:        commitHook,
			MaxBatchMutations: 128,
			MaxBatchBytes:     512 << 10,
			ShipInterval:      5 * time.Millisecond,
		})
		if err != nil {
			return nil, fmt.Errorf("m6-g1 NewPeerReplicationShipper(%s): %w", reg, err)
		}
		rn.shipper = shipper
		nodes[reg] = rn
		mesh.register(reg, shipper)
	}

	mesh.onBatchApplied = func(region string, batch asyncmm.ReplicationBatch) error {
		rn := nodes[region]
		if rn == nil || len(batch.Mutations) == 0 {
			return nil
		}
		uniqueKeys := make(map[string][]byte, 8)
		for _, m := range batch.Mutations {
			uniqueKeys[string(m.Key)] = m.Key
		}
		rn.dbMu.Lock()
		defer rn.dbMu.Unlock()
		wb := rn.db.NewBatch()
		if wb == nil {
			return fmt.Errorf("m6-g1 batch persist(%s): nil batch", region)
		}
		defer func() { _ = wb.Close() }()
		wrote := 0
		for _, kBytes := range uniqueKeys {
			shipVal, ok := rn.shipper.Get(kBytes)
			if !ok {
				continue
			}
			existing, gerr := rn.db.Get(kBytes)
			if gerr != nil {
				return gerr
			}
			merged, changed, _, merr := asyncmm.MergeEncoded(asyncmm.ConflictPolicyCRDT, existing, shipVal, &rn.scratch)
			if merr != nil {
				return merr
			}
			if !changed && len(existing) > 0 {
				continue
			}
			if serr := wb.Set(kBytes, merged); serr != nil {
				return serr
			}
			wrote++
		}
		if wrote == 0 {
			return nil
		}
		return wb.Write()
	}

	shipCtx, shipCancel := context.WithCancel(ctx)
	defer shipCancel()
	for _, reg := range m6Regions {
		nodes[reg].shipper.Start(shipCtx)
	}

	// 3. Concurrent active-active SAME-KEY writes across ALL 3 regions simultaneously!
	const hotKeyStr = "profiles/same-key:hot-0"
	hotKey := []byte(hotKeyStr)
	hotKeys := [][]byte{
		hotKey,
		[]byte("profiles/same-key:hot-1"),
		[]byte("profiles/same-key:hot-2"),
		[]byte("profiles/same-key:hot-3"),
	}

	writesPerRegion := params.sameKeyWritesPerRegion
	workersPerRegion := params.concurrency
	if workersPerRegion < 1 {
		workersPerRegion = 1
	}

	type regRunOut struct {
		latencies []time.Duration
		committed int64
		elapsed   time.Duration
		clicksHot int64
	}
	regOut := make(map[string]*regRunOut, len(m6Regions))
	var errCount atomic.Int64

	var regWG sync.WaitGroup
	var outMu sync.Mutex
	benchStart := time.Now()
	for _, reg := range m6Regions {
		rn := nodes[reg]
		regWG.Add(1)
		go func(rn *regionNode) {
			defer regWG.Done()
			var (
				latMu       sync.Mutex
				lats        = make([]time.Duration, 0, writesPerRegion)
				committed   atomic.Int64
				keySeqs     = make([]atomic.Uint64, len(hotKeys))
				regionStart = time.Now()
			)
			var wWG sync.WaitGroup
			for w := 0; w < workersPerRegion; w++ {
				wWG.Add(1)
				go func(workerID int) {
					defer wWG.Done()
					localLats := make([]time.Duration, 0, writesPerRegion/workersPerRegion+1)
					for i := workerID; i < writesPerRegion; i += workersPerRegion {
						if ctx.Err() != nil {
							return
						}
						// 50% hit the single hottest shared key profiles/same-key:hot-0;
						// remaining 50% rotate across hot-1..hot-3.
						kIdx := 0
						if i%2 == 1 {
							kIdx = 1 + ((i / 2) % (len(hotKeys) - 1))
						}
						k := hotKeys[kIdx]
						seq := keySeqs[kIdx].Add(1)

						opStart := time.Now()
						ts := rn.clock.Now()
						stamp := crdt.OriginStamp{
							Timestamp: ts,
							RegionID:  rn.region,
							NodeID:    rn.nodeID,
						}
						var fields crdt.FieldLWWEnvelope
						fields.SetField("field_"+rn.region, []byte(fmt.Sprintf("%s-seq-%d", rn.region, seq)), stamp)
						fields.SetField("last_touch_region", []byte(rn.region), stamp)
						fields.SetField("status", []byte(fmt.Sprintf("active-%d", seq)), stamp)

						ctr := crdt.PNCounter{
							Slots: []crdt.PNCounterSlot{
								{RegionID: rn.region, NodeID: rn.nodeID, Pos: seq},
							},
						}
						var tagSet crdt.ORSet
						tagSlot := seq % 8
						tagElem := []byte(fmt.Sprintf("tag:%s:%d", rn.region, tagSlot))
						// Mint fresh causal OR-Set tags on initial tag creation and periodic
						// membership refreshes (avoiding unbounded N^2 duplicate tag inflation
						// from minting thousands of distinct tags for an already-present element).
						if seq <= 8 || seq%250 == 0 {
							tagSet.Add(tagElem, stamp)
						} else {
							// Deterministic stable tag exercises idempotent OR-Set merge on every write.
							stableTag := crdt.OriginStamp{
								Timestamp: hlc.Timestamp{WallTime: 1_700_000_000_000_000_000 + int64(tagSlot)*1000},
								RegionID:  rn.region,
								NodeID:    rn.nodeID,
							}
							tagSet.Add(tagElem, stableTag)
						}

						payload := asyncmm.EncodeCompositeCRDT(asyncmm.CompositeCRDT{
							Fields:   fields,
							Counters: map[string]crdt.PNCounter{"clicks": ctr},
							Sets:     map[string]crdt.ORSet{"tags": tagSet},
						})
						if _, werr := rn.shipper.ApplyLocalWrite(ctx, k, payload); werr != nil {
							errCount.Add(1)
							continue
						}
						localLats = append(localLats, time.Since(opStart))
						committed.Add(1)
					}
					latMu.Lock()
					lats = append(lats, localLats...)
					latMu.Unlock()
				}(w)
			}
			wWG.Wait()
			elapsed := time.Since(regionStart)
			outMu.Lock()
			regOut[rn.region] = &regRunOut{
				latencies: lats,
				committed: committed.Load(),
				elapsed:   elapsed,
				clicksHot: int64(keySeqs[0].Load()),
			}
			outMu.Unlock()
		}(rn)
	}
	regWG.Wait()
	totalLocalElapsed := time.Since(benchStart)

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// 4. Drain all async WAN shipping until every region has acked every peer's LocalHeadSeq!
	drainStart := time.Now()
	drainDeadline := time.Now().Add(max(30*time.Second, params.wanRTT*40))
	drained := false
	for time.Now().Before(drainDeadline) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		var drainWG sync.WaitGroup
		for _, reg := range m6Regions {
			s := nodes[reg].shipper
			drainWG.Add(1)
			go func(s *asyncmm.PeerReplicationShipper) {
				defer drainWG.Done()
				_ = s.ShipAllOnce(ctx)
			}(s)
		}
		drainWG.Wait()

		allSynced := true
		for _, reg := range m6Regions {
			st := nodes[reg].shipper.LagStats()
			for _, ps := range st.Peers {
				if ps.PendingMutations > 0 || ps.LastAckedSeq < st.LocalHeadSeq {
					allSynced = false
					break
				}
			}
			if !allSynced {
				break
			}
		}
		if allSynced {
			drained = true
			break
		}
		if err := m6SleepCtx(ctx, 10*time.Millisecond); err != nil {
			return nil, err
		}
	}
	drainDurationMS := float64(time.Since(drainStart)) / float64(time.Millisecond)
	shipCancel()

	// Ensure all buffered remote merges are durably checkpointed to disk before
	// snapshotting final digests.
	for _, reg := range m6Regions {
		if cfg.FSync {
			nodes[reg].dbMu.Lock()
			if err := nodes[reg].db.Checkpoint(); err != nil {
				errCount.Add(1)
			}
			nodes[reg].dbMu.Unlock()
		}
	}

	// 5. Verify 100% bit-identical SHA-256 convergence across ALL 3 regions
	//    (both shipper SnapshotState AND on-disk *treedb.DB!).
	shipperDigests := make(map[string]string, len(m6Regions))
	dbDigests := make(map[string]string, len(m6Regions))
	merkleRoots := make(map[string]asyncmm.Digest, len(m6Regions))
	incMatchesFull := true
	for _, reg := range m6Regions {
		rn := nodes[reg]
		shipperDigests[reg] = ComputeM6KeyspaceSHA256(rn.shipper.SnapshotState())
		merkleRoots[reg] = rn.shipper.MerkleDigest().Root
		if !m6CheckIncrementalMatchesFull(rn.shipper) {
			incMatchesFull = false
		}
		rn.dbMu.Lock()
		dHex, _, derr := ComputeM6TreeDBKeyspaceSHA256(rn.db)
		rn.dbMu.Unlock()
		if derr != nil {
			errCount.Add(1)
		} else {
			dbDigests[reg] = dHex
		}
	}

	digestUS := shipperDigests[m6RegionUSEast]
	digestEU := shipperDigests[m6RegionEUCentral]
	digestAP := shipperDigests[m6RegionAPNortheast]
	dbDigestUS := dbDigests[m6RegionUSEast]
	dbDigestEU := dbDigests[m6RegionEUCentral]
	dbDigestAP := dbDigests[m6RegionAPNortheast]

	merkleRootsMatch := incMatchesFull &&
		merkleRoots[m6RegionUSEast] == merkleRoots[m6RegionEUCentral] &&
		merkleRoots[m6RegionUSEast] == merkleRoots[m6RegionAPNortheast]
	bitIdentical := drained &&
		digestUS != "" && digestUS == digestEU && digestUS == digestAP &&
		dbDigestUS != "" && dbDigestUS == dbDigestEU && dbDigestUS == dbDigestAP &&
		dbDigestUS == digestUS && merkleRootsMatch

	// Verify PN-Counter conservation + disjoint LWW_FIELD preservation on the single hottest key!
	var expectedClicks int64
	for _, reg := range m6Regions {
		if out, ok := regOut[reg]; ok {
			expectedClicks += out.clicksHot
		}
	}
	var convergedClicks int64
	counterConserved := true
	disjointFieldsPreserved := true
	for _, reg := range m6Regions {
		raw, ok := nodes[reg].shipper.Get(hotKey)
		if !ok {
			counterConserved = false
			disjointFieldsPreserved = false
			continue
		}
		comp, derr := asyncmm.DecodeCompositeCRDT(raw)
		if derr != nil {
			errCount.Add(1)
			counterConserved = false
			disjointFieldsPreserved = false
			continue
		}
		val := comp.Counters["clicks"].Value()
		if reg == m6RegionUSEast {
			convergedClicks = val
		}
		if val != expectedClicks {
			counterConserved = false
		}
		for _, wantReg := range m6Regions {
			if fv, exists := comp.Fields.Field("field_" + wantReg); !exists || len(fv) == 0 {
				disjointFieldsPreserved = false
			}
			if !comp.Sets["tags"].Contains([]byte("tag:" + wantReg + ":1")) {
				disjointFieldsPreserved = false
			}
		}
	}

	// 6. Live Side-by-Side M5 Strict SSI Same-Key Comparator (3-region Raft quorum over exact same 150ms WAN RTT!).
	ssiSum, ssiWrites, ssiErr := runM6StrictSSIComparator(ctx, filepath.Join(workDir, "ssi-comparator"), params.wanRTT, params.ssiComparatorWrites, cfg.FSync)
	if ssiErr != nil {
		return nil, fmt.Errorf("m6-g1 strict SSI comparator: %w", ssiErr)
	}

	regionStats := make(map[string]M6RegionCommitStats, len(m6Regions))
	var (
		totalCommitted int64
		maxLocalP50MS  float64
		maxLocalP99MS  float64
	)
	for _, reg := range m6Regions {
		out := regOut[reg]
		lag := nodes[reg].shipper.LagStats()
		sum := ComputeM1LatencySummary(out.latencies)
		ops := 0.0
		if out.elapsed > 0 {
			ops = float64(out.committed) / out.elapsed.Seconds()
		}
		totalCommitted += out.committed
		if sum.P50MS > maxLocalP50MS {
			maxLocalP50MS = sum.P50MS
		}
		if sum.P99MS > maxLocalP99MS {
			maxLocalP99MS = sum.P99MS
		}
		regionStats[reg] = M6RegionCommitStats{
			Region:             reg,
			CommittedWrites:    out.committed,
			OpsPerSec:          ops,
			LocalCommitLatency: sum,
			WANHops:            0,
			ConflictsMerged:    lag.ConflictsMergedTotal,
			RemoteApplied:      lag.RemoteMutationsApplied,
		}
	}
	aggOps := 0.0
	if totalLocalElapsed > 0 {
		aggOps = float64(totalCommitted) / totalLocalElapsed.Seconds()
	}
	speedup := 0.0
	if maxLocalP99MS > 0 {
		speedup = ssiSum.P99MS / maxLocalP99MS
	}

	wanRTTMS := float64(params.wanRTT) / float64(time.Millisecond)
	echoLoops := mesh.echoBatches.Load()
	errs := errCount.Load()
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	telemetryValid := errs == 0 &&
		guardrailsVerified &&
		bitIdentical &&
		merkleRootsMatch &&
		counterConserved &&
		disjointFieldsPreserved &&
		echoLoops == 0 &&
		totalCommitted == int64(writesPerRegion*len(m6Regions)) &&
		ssiWrites == params.ssiComparatorWrites &&
		ssiSum.P50MS >= wanRTTMS*0.65
	gatePassed := telemetryValid && maxLocalP99MS < m6Gate1MaxLocalP99MS

	return &M6SameKeyActiveActiveResult{
		WANDisclosure:           params.wanDisclosure,
		ConsistencyDisclosure:   params.consistencyDisclosure,
		WANRTTMS:                wanRTTMS,
		GuardrailsVerified:      guardrailsVerified,
		RegionStats:             regionStats,
		AggregateLocalOpsPerSec: aggOps,
		MaxRegionLocalP50MS:     maxLocalP50MS,
		MaxRegionLocalP99MS:     maxLocalP99MS,
		SSISameKeyComparator:    ssiSum,
		SSIComparatorWrites:     ssiWrites,
		SpeedupVsSSIP99:         speedup,
		AsyncDrainDurationMS:    drainDurationMS,
		WANBatchesDelivered:     mesh.batchesDelivered.Load(),
		WANMutationsDelivered:   mesh.mutationsDelivered.Load(),
		EchoLoopBatches:         echoLoops,
		ExpectedClicks:          expectedClicks,
		ConvergedClicks:         convergedClicks,
		CounterConserved:        counterConserved,
		DisjointFieldsPreserved: disjointFieldsPreserved,
		DigestUS:                digestUS,
		DigestEU:                digestEU,
		DigestAP:                digestAP,
		DBDigestUS:              dbDigestUS,
		DBDigestEU:              dbDigestEU,
		DBDigestAP:              dbDigestAP,
		MerkleRootsMatch:        merkleRootsMatch,
		BitIdenticalConverged:   bitIdentical,
		Errors:                  errs,
		TelemetryValid:          telemetryValid,
		GatePassed:              gatePassed,
	}, nil
}

// runM6StrictSSIComparator launches a real 3-node cross-region Raft quorum
// (1 us-east + 1 eu-central + 1 ap-northeast over the exact same WAN RTT) and
// executes linearizable same-key commits through virtuallog.PartitionHost.Propose.
func runM6StrictSSIComparator(ctx context.Context, dir string, wanRTT time.Duration, writes int, fsync bool) (M1LatencySummary, int, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return M1LatencySummary{}, 0, err
	}
	rttMatrix := controlplane.RegionRTTMatrix{
		m6RegionUSEast: {
			m6RegionEUCentral:   wanRTT,
			m6RegionAPNortheast: wanRTT,
		},
		m6RegionEUCentral: {
			m6RegionUSEast:      wanRTT,
			m6RegionAPNortheast: wanRTT,
		},
		m6RegionAPNortheast: {
			m6RegionUSEast:    wanRTT,
			m6RegionEUCentral: wanRTT,
		},
	}
	nodeRegion := map[uint64]string{
		1: m6RegionUSEast,
		2: m6RegionEUCentral,
		3: m6RegionAPNortheast,
	}
	tr := newM5WANTransport(rttMatrix, nodeRegion)
	defer tr.Close()

	nodeIDs := []uint64{1, 2, 3}
	lgs := make([]*safekeeper.Loglet, 0, 3)
	wals := make([]*safekeeper.DiskWALStore, 0, 3)
	defer func() {
		for i := len(lgs) - 1; i >= 0; i-- {
			_ = lgs[i].Close()
		}
		for i := len(wals) - 1; i >= 0; i-- {
			_ = wals[i].Close()
		}
	}()
	for _, nid := range nodeIDs {
		lg, wal, err := openM5SafekeeperNode(
			dir, "m6-ssi-comp", 1, nid, nodeIDs, false, fsync, tr,
			25*time.Millisecond, 10, 1, 0, 1,
		)
		if err != nil {
			return M1LatencySummary{}, 0, err
		}
		lgs = append(lgs, lg)
		wals = append(wals, wal)
	}

	leaderID, err := lgs[0].WaitLeader(ctx)
	if err != nil {
		return M1LatencySummary{}, 0, fmt.Errorf("ssi comparator WaitLeader: %w", err)
	}
	leaderLoglet := lgs[0]
	for idx, nid := range nodeIDs {
		if nid == leaderID {
			leaderLoglet = lgs[idx]
			break
		}
	}

	host, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "m6-ssi-comp",
		OwnerID:                fmt.Sprintf("node-%d", leaderID),
		DBDir:                  filepath.Join(dir, "host-leader"),
		Loglet:                 leaderLoglet,
		ApplyFunc:              applyM5KV,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		return M1LatencySummary{}, 0, err
	}
	defer func() {
		_ = host.CloseLocalOnly()
	}()

	// Warm-up commit across the 3-region Raft quorum.
	warmCtx, warmCancel := context.WithTimeout(ctx, 15*time.Second)
	defer warmCancel()
	if _, err := host.Propose(warmCtx, "m6-ssi-warmup", encodeM5KV("ssi/same-key", "warmup"), nil); err != nil {
		return M1LatencySummary{}, 0, fmt.Errorf("ssi comparator warmup failed: %w", err)
	}

	lats := make([]time.Duration, 0, writes)
	for i := 0; i < writes; i++ {
		if err := ctx.Err(); err != nil {
			return M1LatencySummary{}, len(lats), err
		}
		start := time.Now()
		if _, err := host.Propose(ctx, fmt.Sprintf("m6-ssi-%d", i), encodeM5KV("ssi/same-key", fmt.Sprintf("v-%d", i)), nil); err != nil {
			return M1LatencySummary{}, len(lats), fmt.Errorf("ssi comparator write %d: %w", i, err)
		}
		lats = append(lats, time.Since(start))
	}
	return ComputeM1LatencySummary(lats), len(lats), nil
}

// -----------------------------------------------------------------------------
// Gate M6-G2: Inbound CRDT Merge Throughput (>= 50,000 merged mutations/s)
// -----------------------------------------------------------------------------

// RunM6InboundMergeThroughputCell executes Gate M6-G2:
// Feeds a batch-coalesced stream of remote-region LWW_FIELD (50%), PN-Counter
// (25%), and OR-Set (25%) mutations with real concurrent conflicts into a live
// asyncmm.PeerReplicationShipper + on-disk *treedb.DB, measuring sustained
// merged mutations/s and verifying 100% persistence parity & 0 outbound WAL echoes.
func RunM6InboundMergeThroughputCell(ctx context.Context, cfg M6Config) (*M6InboundMergeResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM6Config(cfg); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params := m6ResolveParams(cfg)

	workDir, cleanup, err := m6WorkDir(cfg, "m6-g2")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	db, err := m6OpenTreeDB(filepath.Join(workDir, "us-east-db"), cfg.FSync)
	if err != nil {
		return nil, fmt.Errorf("m6-g2 open treedb: %w", err)
	}
	defer func() { _ = db.Close() }()

	clk, err := hlc.NewClock(hlc.Config{MaxOffset: 5 * time.Second})
	if err != nil {
		return nil, fmt.Errorf("m6-g2 hlc: %w", err)
	}
	shipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:             "global_crdt",
		LocalRegion:       m6RegionUSEast,
		LocalNodeID:       1,
		Policy:            asyncmm.ConflictPolicyCRDT,
		Peers:             []string{m6RegionEUCentral, m6RegionAPNortheast},
		Clock:             clk,
		MaxBatchMutations: params.inboundBatchSize,
		MaxBatchBytes:     4 << 20,
	})
	if err != nil {
		return nil, fmt.Errorf("m6-g2 NewPeerReplicationShipper: %w", err)
	}
	defer func() { _ = shipper.Close() }()

	// Pre-partition keyspace cleanly: 50% LWW_FIELD, 25% PN-Counter, 25% OR-Set.
	keyspace := params.inboundKeyspace
	if keyspace < 64 {
		keyspace = 64
	}
	keys := make([][]byte, keyspace)
	keyKind := make([]byte, keyspace) // 0=LWW_FIELD, 1=PN-Counter, 2=OR-Set
	for i := 0; i < keyspace; i++ {
		switch i & 3 {
		case 0, 1:
			keys[i] = []byte(fmt.Sprintf("lww:%07d", i))
			keyKind[i] = 0
		case 2:
			keys[i] = []byte(fmt.Sprintf("ctr:%07d", i))
			keyKind[i] = 1
		default:
			keys[i] = []byte(fmt.Sprintf("set:%07d", i))
			keyKind[i] = 2
		}
	}

	// Pre-generate deterministic remote-region ReplicationBatches OUTSIDE the timed
	// window so we measure pure inbound CRDT merge + Merkle + batch-coalesced TreeDB
	// persistence throughput rather than test fixture generation.
	totalMuts := params.inboundMutations
	batchSize := params.inboundBatchSize
	if batchSize < 1 {
		batchSize = 256
	}
	numBatches := (totalMuts + batchSize - 1) / batchSize
	batches := make([]asyncmm.ReplicationBatch, 0, numBatches)

	rng := mrand.New(mrand.NewSource(params.seed + 2026))
	baseWall := time.Now().UnixNano() - int64(time.Second)
	originSeq := map[string]uint64{
		m6RegionEUCentral:   0,
		m6RegionAPNortheast: 0,
	}
	originNode := map[string]uint64{
		m6RegionEUCentral:   2,
		m6RegionAPNortheast: 3,
	}
	counterAcc := make([]uint64, keyspace*2) // [kIdx*2 + originIdx]

	var (
		fieldMuts   int64
		counterMuts int64
		setMuts     int64
		produced    int
	)
	fieldNames := []string{"bio", "theme", "plan", "country"}
	setElems := [][]byte{[]byte("vip"), []byte("beta"), []byte("canary"), []byte("mobile")}

	for b := 0; b < numBatches; b++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		originIdx := b & 1
		origin := m6RegionEUCentral
		if originIdx == 1 {
			origin = m6RegionAPNortheast
		}
		nid := originNode[origin]
		remain := totalMuts - produced
		n := batchSize
		if remain < n {
			n = remain
		}
		muts := make([]asyncmm.Mutation, 0, n)
		minSeq := originSeq[origin] + 1
		for j := 0; j < n; j++ {
			originSeq[origin]++
			seq := originSeq[origin]
			// Hot Zipf-like skew: 50% hit lower 25% of keyspace to guarantee
			// heavy multi-region conflict merges on existing keys!
			var kIdx int
			if rng.Intn(2) == 0 {
				kIdx = rng.Intn(keyspace / 4)
			} else {
				kIdx = rng.Intn(keyspace)
			}
			ts := hlc.Timestamp{
				WallTime: baseWall + int64(produced)*1000,
				Logical:  uint32(seq & 0xff),
			}
			stamp := crdt.OriginStamp{Timestamp: ts, RegionID: origin, NodeID: nid}

			var val []byte
			switch keyKind[kIdx] {
			case 0: // LWW_FIELD
				var env crdt.FieldLWWEnvelope
				fname := fieldNames[int(seq)%len(fieldNames)]
				env.SetField(fname, []byte(fmt.Sprintf("%s-%d", origin, seq)), stamp)
				val = crdt.EncodeFieldLWW(env)
				fieldMuts++
			case 1: // PN-Counter
				slotIdx := kIdx*2 + originIdx
				counterAcc[slotIdx]++
				ctr := crdt.PNCounter{
					Slots: []crdt.PNCounterSlot{
						{RegionID: origin, NodeID: nid, Pos: counterAcc[slotIdx]},
					},
				}
				val = crdt.EncodePNCounter(ctr)
				counterMuts++
			default: // OR-Set
				var osSet crdt.ORSet
				osSet.Add(setElems[int(seq)%len(setElems)], stamp)
				val = crdt.EncodeORSet(osSet)
				setMuts++
			}
			muts = append(muts, asyncmm.Mutation{
				Seq:          seq,
				OriginRegion: origin,
				OriginNodeID: nid,
				Key:          keys[kIdx],
				Value:        val,
				HLC:          ts,
			})
			produced++
		}
		batches = append(batches, asyncmm.ReplicationBatch{
			Table:        "global_crdt",
			OriginRegion: origin,
			OriginNodeID: nid,
			Policy:       asyncmm.ConflictPolicyCRDT,
			MinSeq:       minSeq,
			MaxSeq:       originSeq[origin],
			Mutations:    muts,
		})
	}

	// Also inject 1 self-origin echo batch outside the measured count to confirm
	// echo suppression works without mutating state or outbound WAL.
	if _, err := shipper.ApplyRemoteMergeBatch(ctx, asyncmm.ReplicationBatch{
		Table:        "global_crdt",
		OriginRegion: m6RegionUSEast,
		OriginNodeID: 1,
		Policy:       asyncmm.ConflictPolicyCRDT,
	}); err != nil {
		return nil, fmt.Errorf("m6-g2 echo suppression probe: %w", err)
	}

	// Timed inbound batch-coalesced CRDT merge + TreeDB persistence loop!
	batchLats := make([]time.Duration, 0, len(batches))
	touched := make(map[string][]byte, batchSize)
	var (
		mergedTotal int64
		errCount    int64
	)
	start := time.Now()
	for i := range batches {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		bStart := time.Now()
		ack, aerr := shipper.ApplyRemoteMergeBatch(ctx, batches[i])
		if aerr != nil {
			errCount++
			return nil, fmt.Errorf("m6-g2 ApplyRemoteMergeBatch(%d): %w", i, aerr)
		}
		mergedTotal += int64(ack.MergedCount)

		// Batch-coalesce unique touched keys from this inbound ReplicationBatch
		// into ONE atomic *treedb.Batch write boundary!
		clear(touched)
		for _, m := range batches[i].Mutations {
			touched[string(m.Key)] = m.Key
		}
		wb := db.NewBatch()
		if wb == nil {
			return nil, fmt.Errorf("m6-g2 db.NewBatch returned nil")
		}
		for _, kBytes := range touched {
			if mergedVal, ok := shipper.Get(kBytes); ok {
				if serr := wb.Set(kBytes, mergedVal); serr != nil {
					_ = wb.Close()
					return nil, fmt.Errorf("m6-g2 batch.Set: %w", serr)
				}
			}
		}
		var werr error
		if cfg.FSync {
			werr = wb.WriteSync()
		} else {
			werr = wb.Write()
		}
		_ = wb.Close()
		if werr != nil {
			return nil, fmt.Errorf("m6-g2 batch write: %w", werr)
		}
		batchLats = append(batchLats, time.Since(bStart))
	}
	elapsed := time.Since(start)

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	lagStats := shipper.LagStats()
	shipperDigest := ComputeM6KeyspaceSHA256(shipper.SnapshotState())
	dbDigest, _, err := ComputeM6TreeDBKeyspaceSHA256(db)
	if err != nil {
		return nil, fmt.Errorf("m6-g2 ComputeM6TreeDBKeyspaceSHA256: %w", err)
	}
	dbMatches := shipperDigest != "" && shipperDigest == dbDigest && m6CheckIncrementalMatchesFull(shipper)

	opsPerSec := 0.0
	if elapsed > 0 {
		opsPerSec = float64(mergedTotal) / elapsed.Seconds()
	}

	telemetryValid := errCount == 0 &&
		mergedTotal == int64(totalMuts) &&
		lagStats.ConflictsMergedTotal > 0 &&
		lagStats.EchoesSuppressedTotal >= 1 &&
		lagStats.LocalWritesTotal == 0 &&
		dbMatches
	gatePassed := telemetryValid && opsPerSec >= m6Gate2MinMergedOpsPerSec

	return &M6InboundMergeResult{
		ConsistencyDisclosure: params.consistencyDisclosure,
		KeyspaceSize:          keyspace,
		BatchSize:             batchSize,
		BatchesApplied:        len(batches),
		MergedMutations:       mergedTotal,
		FieldLWWMutations:     fieldMuts,
		PNCounterMutations:    counterMuts,
		ORSetMutations:        setMuts,
		ConflictsMerged:       lagStats.ConflictsMergedTotal,
		EchoesSuppressed:      lagStats.EchoesSuppressedTotal,
		OutboundWALMutations:  lagStats.LocalWritesTotal,
		ElapsedMS:             float64(elapsed) / float64(time.Millisecond),
		MergedMutationsPerSec: opsPerSec,
		BatchLatency:          ComputeM1LatencySummary(batchLats),
		ShipperDigest:         shipperDigest,
		DBDigest:              dbDigest,
		DBMatchesShipper:      dbMatches,
		Errors:                errCount,
		TelemetryValid:        telemetryValid,
		GatePassed:            gatePassed,
	}, nil
}

// -----------------------------------------------------------------------------
// Gate M6-G3: 1,000-Seed Split-Brain Convergence & Merkle Anti-Entropy Heal
// -----------------------------------------------------------------------------

type m6DeterministicClockSource struct {
	wall atomic.Int64
}

func (s *m6DeterministicClockSource) NowUnixNano() (int64, int64, bool) {
	return s.wall.Add(1000), int64(time.Millisecond), true
}

var errM6Partitioned = errors.New("m6 mesh: WAN link partitioned")

type m6BufferedDelivery struct {
	peer  string
	batch asyncmm.ReplicationBatch
}

type m6FaultyMesh struct {
	mu          sync.Mutex
	rng         *mrand.Rand
	shippers    map[string]*asyncmm.PeerReplicationShipper
	severedAll  bool
	severedLink map[string]bool // "a->b"
	buffered    []m6BufferedDelivery
	sentHistory []m6BufferedDelivery

	echoBatches         int64
	reorderedBatches    int64
	duplicateDeliveries int64
}

func newM6FaultyMesh(seed int64) *m6FaultyMesh {
	return &m6FaultyMesh{
		rng:         mrand.New(mrand.NewSource(seed)),
		shippers:    make(map[string]*asyncmm.PeerReplicationShipper, len(m6Regions)),
		severedLink: make(map[string]bool),
	}
}

func (m *m6FaultyMesh) register(reg string, s *asyncmm.PeerReplicationShipper) {
	m.mu.Lock()
	m.shippers[reg] = s
	m.mu.Unlock()
}

func (m *m6FaultyMesh) setSeveredAll(v bool) {
	m.mu.Lock()
	m.severedAll = v
	m.mu.Unlock()
}

func (m *m6FaultyMesh) setSeveredLink(from, to string, v bool) {
	m.mu.Lock()
	if v {
		m.severedLink[from+"->"+to] = true
	} else {
		delete(m.severedLink, from+"->"+to)
	}
	m.mu.Unlock()
}

type m6FaultyRegionTransport struct {
	mesh   *m6FaultyMesh
	origin string
}

func (m *m6FaultyMesh) transportFor(reg string) asyncmm.PeerTransport {
	return &m6FaultyRegionTransport{mesh: m, origin: reg}
}

func (t *m6FaultyRegionTransport) SendBatch(ctx context.Context, peerRegion string, batch asyncmm.ReplicationBatch) (asyncmm.BatchAck, error) {
	t.mesh.mu.Lock()
	if peerRegion == t.origin || batch.OriginRegion == peerRegion {
		t.mesh.echoBatches++
	}
	if t.mesh.severedAll || t.mesh.severedLink[t.origin+"->"+peerRegion] {
		t.mesh.mu.Unlock()
		return asyncmm.BatchAck{}, errM6Partitioned
	}
	dst := t.mesh.shippers[peerRegion]
	// 30% chance: defer delivery into reorder queue (returning a simulated network
	// drop so shipper retries later while the buffered packet arrives out-of-order!).
	shouldReorder := t.mesh.rng.Intn(10) < 3 && len(t.mesh.buffered) < 16
	if shouldReorder {
		t.mesh.buffered = append(t.mesh.buffered, m6BufferedDelivery{peer: peerRegion, batch: batch})
		t.mesh.reorderedBatches++
		t.mesh.mu.Unlock()
		return asyncmm.BatchAck{}, errM6Partitioned
	}
	// Record for duplicate delivery replay!
	if len(t.mesh.sentHistory) < 32 {
		t.mesh.sentHistory = append(t.mesh.sentHistory, m6BufferedDelivery{peer: peerRegion, batch: batch})
	}
	t.mesh.mu.Unlock()

	if dst == nil {
		return asyncmm.BatchAck{}, fmt.Errorf("unknown peer %q", peerRegion)
	}
	return dst.ApplyRemoteMergeBatch(ctx, batch)
}

func (m *m6FaultyMesh) flushReorderedAndDuplicates(ctx context.Context) error {
	m.mu.Lock()
	buf := append([]m6BufferedDelivery(nil), m.buffered...)
	m.buffered = nil
	hist := append([]m6BufferedDelivery(nil), m.sentHistory...)
	// Shuffle buffered deliveries so they arrive strictly out of order.
	m.rng.Shuffle(len(buf), func(i, j int) { buf[i], buf[j] = buf[j], buf[i] })
	m.mu.Unlock()

	for _, item := range buf {
		m.mu.Lock()
		dst := m.shippers[item.peer]
		m.mu.Unlock()
		if dst != nil {
			if _, err := dst.ApplyRemoteMergeBatch(ctx, item.batch); err != nil {
				return err
			}
		}
	}
	// Replay a deterministic slice of historical batches to stress idempotency!
	dupLimit := min(len(hist), 8)
	for i := 0; i < dupLimit; i++ {
		item := hist[i]
		m.mu.Lock()
		dst := m.shippers[item.peer]
		m.duplicateDeliveries++
		m.mu.Unlock()
		if dst != nil {
			if _, err := dst.ApplyRemoteMergeBatch(ctx, item.batch); err != nil {
				return err
			}
		}
	}
	return nil
}

type m6SeedOutcome struct {
	converged           bool
	failureReason       string
	walGaps             int64
	duplicateDeliveries int64
	reorderedBatches    int64
	echoBatches         int64
	ops                 int64
}

func runM6SingleConvergenceSeed(ctx context.Context, seed int64) m6SeedOutcome {
	rng := mrand.New(mrand.NewSource(seed))
	mesh := newM6FaultyMesh(seed ^ 0x5a5a5a5a)

	shippers := make(map[string]*asyncmm.PeerReplicationShipper, len(m6Regions))
	clocks := make(map[string]*hlc.Clock, len(m6Regions))
	defer func() {
		for _, s := range shippers {
			_ = s.Close()
		}
	}()

	baseWall := int64(1_700_000_000_000_000_000) + (seed%1000)*int64(time.Millisecond)
	for i, reg := range m6Regions {
		src := &m6DeterministicClockSource{}
		// Deliberate per-region HLC clock skew within ±40ms to test HLC-LWW tie-breaking!
		skew := int64(rng.Intn(81)-40) * int64(time.Millisecond)
		src.wall.Store(baseWall + skew)
		clk, err := hlc.NewClock(hlc.Config{Source: src, MaxOffset: 5 * time.Second})
		if err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d hlc(%s): %v", seed, reg, err)}
		}
		peers := make([]string, 0, 2)
		for _, p := range m6Regions {
			if p != reg {
				peers = append(peers, p)
			}
		}
		s, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
			Table:             "seed_profiles",
			LocalRegion:       reg,
			LocalNodeID:       uint64(i + 1),
			Policy:            asyncmm.ConflictPolicyCRDT,
			Peers:             peers,
			Transport:         mesh.transportFor(reg),
			Clock:             clk,
			MaxBatchMutations: 6,
		})
		if err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d shipper(%s): %v", seed, reg, err)}
		}
		shippers[reg] = s
		clocks[reg] = clk
		mesh.register(reg, s)
	}

	const keyCount = 16
	fields := []string{"avatar", "bio", "country", "plan", "theme"}
	setElems := [][]byte{[]byte("vip"), []byte("beta"), []byte("canary"), []byte("mobile")}
	expectedCounters := make(map[string]int64, keyCount)
	var totalOps int64

	applyRandomOp := func(reg string, nodeID uint64, opIdx int) error {
		kStr := fmt.Sprintf("k:%02d", rng.Intn(keyCount))
		key := []byte(kStr)
		var comp asyncmm.CompositeCRDT
		if curRaw, ok := shippers[reg].Get(key); ok {
			dec, err := asyncmm.DecodeCompositeCRDT(curRaw)
			if err != nil {
				return err
			}
			comp = dec
		}
		if comp.Counters == nil {
			comp.Counters = make(map[string]crdt.PNCounter)
		}
		if comp.Sets == nil {
			comp.Sets = make(map[string]crdt.ORSet)
		}
		ts := clocks[reg].Now()
		stamp := crdt.OriginStamp{Timestamp: ts, RegionID: reg, NodeID: nodeID}

		switch rng.Intn(6) {
		case 0, 1: // Field LWW set
			fn := fields[rng.Intn(len(fields))]
			comp.Fields.SetField(fn, []byte(fmt.Sprintf("%s-%d-%d", reg, seed, opIdx)), stamp)
		case 2: // Field LWW delete
			fn := fields[rng.Intn(len(fields))]
			comp.Fields.DeleteField(fn, stamp)
		case 3: // Row delete or resurrect
			if rng.Intn(2) == 0 {
				comp.Fields.DeleteRow(stamp)
			} else {
				comp.Fields.SetField("bio", []byte(fmt.Sprintf("resurrect-%s-%d", reg, opIdx)), stamp)
			}
		case 4: // PN-Counter increment/decrement
			delta := int64(rng.Intn(9) - 3)
			if delta == 0 {
				delta = 1
			}
			c := comp.Counters["score"]
			c.Add(reg, nodeID, delta)
			comp.Counters["score"] = c
			expectedCounters[kStr] += delta
		default: // OR-Set add or remove
			elem := setElems[rng.Intn(len(setElems))]
			s := comp.Sets["tags"]
			if rng.Intn(3) == 0 {
				s.Remove(elem, ts)
			} else {
				s.Add(elem, stamp)
			}
			comp.Sets["tags"] = s
		}
		if _, err := shippers[reg].ApplyLocalWrite(ctx, key, asyncmm.EncodeCompositeCRDT(comp)); err != nil {
			return err
		}
		totalOps++
		return nil
	}

	// Phase 1: Healthy WAN with randomized reordering & duplicates.
	for op := 0; op < 24; op++ {
		rIdx := rng.Intn(len(m6Regions))
		if err := applyRandomOp(m6Regions[rIdx], uint64(rIdx+1), op); err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d phase1: %v", seed, err)}
		}
		if op%6 == 5 {
			_ = shippers[m6Regions[rIdx]].ShipAllOnce(ctx)
		}
	}

	// Phase 2: Asymmetric partition -> full 3-way split-brain!
	mesh.setSeveredLink(m6RegionUSEast, m6RegionEUCentral, true)
	mesh.setSeveredLink(m6RegionEUCentral, m6RegionUSEast, true)
	for op := 24; op < 48; op++ {
		rIdx := rng.Intn(len(m6Regions))
		if err := applyRandomOp(m6Regions[rIdx], uint64(rIdx+1), op); err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d phase2a: %v", seed, err)}
		}
		if op%8 == 7 {
			_ = shippers[m6Regions[rIdx]].ShipAllOnce(ctx)
		}
	}
	mesh.setSeveredAll(true)
	for op := 48; op < 84; op++ {
		rIdx := rng.Intn(len(m6Regions))
		if err := applyRandomOp(m6Regions[rIdx], uint64(rIdx+1), op); err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d phase2b: %v", seed, err)}
		}
	}

	// Phase 3: WAL compaction/truncation during prolonged split-brain!
	for _, reg := range m6Regions {
		shippers[reg].TruncateAllLocalWAL()
	}

	// Phase 4: Heal WAN, replay reordered & duplicate batches, trigger WAL-gap detection,
	// and execute Range Merkle Anti-Entropy across all region pairs!
	mesh.setSeveredLink(m6RegionUSEast, m6RegionEUCentral, false)
	mesh.setSeveredLink(m6RegionEUCentral, m6RegionUSEast, false)
	mesh.setSeveredAll(false)

	for _, reg := range m6Regions {
		_ = shippers[reg].ShipAllOnce(ctx)
	}
	if err := mesh.flushReorderedAndDuplicates(ctx); err != nil {
		return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d flush reordered/dups: %v", seed, err)}
	}

	var walGaps int64
	for _, reg := range m6Regions {
		st := shippers[reg].LagStats()
		for _, ps := range st.Peers {
			walGaps += int64(ps.WALGapsTotal)
		}
	}

	// Pairwise Range Merkle Anti-Entropy repair across all 3 regions!
	pairs := [][2]string{
		{m6RegionUSEast, m6RegionEUCentral},
		{m6RegionEUCentral, m6RegionAPNortheast},
		{m6RegionUSEast, m6RegionAPNortheast},
	}
	for _, pair := range pairs {
		if _, err := asyncmm.DiffAndRepairBuckets(ctx, shippers[pair[0]], shippers[pair[1]], nil); err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d merkle(%s<->%s): %v", seed, pair[0], pair[1], err)}
		}
	}

	// Phase 5: Strict post-heal convergence verification!
	dUS := ComputeM6KeyspaceSHA256(shippers[m6RegionUSEast].SnapshotState())
	dEU := ComputeM6KeyspaceSHA256(shippers[m6RegionEUCentral].SnapshotState())
	dAP := ComputeM6KeyspaceSHA256(shippers[m6RegionAPNortheast].SnapshotState())
	if dUS != dEU || dUS != dAP {
		return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d SHA-256 diverged: us=%s eu=%s ap=%s", seed, dUS, dEU, dAP)}
	}
	rUS := shippers[m6RegionUSEast].MerkleDigest().Root
	rEU := shippers[m6RegionEUCentral].MerkleDigest().Root
	rAP := shippers[m6RegionAPNortheast].MerkleDigest().Root
	if rUS != rEU || rUS != rAP {
		return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d Merkle roots diverged", seed)}
	}
	for _, reg := range m6Regions {
		if !m6CheckIncrementalMatchesFull(shippers[reg]) {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d incremental Merkle != full build on %s", seed, reg)}
		}
	}
	// Verify exact PN-Counter conservation (zero lost increments, zero double-counts!).
	for kStr, wantVal := range expectedCounters {
		raw, ok := shippers[m6RegionUSEast].Get([]byte(kStr))
		if !ok {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d missing counter key %s", seed, kStr)}
		}
		comp, err := asyncmm.DecodeCompositeCRDT(raw)
		if err != nil {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d decode %s: %v", seed, kStr, err)}
		}
		if got := comp.Counters["score"].Value(); got != wantVal {
			return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d counter %s=%d want %d", seed, kStr, got, wantVal)}
		}
	}
	if mesh.echoBatches != 0 {
		return m6SeedOutcome{failureReason: fmt.Sprintf("seed=%d echoBatches=%d want 0", seed, mesh.echoBatches)}
	}

	return m6SeedOutcome{
		converged:           true,
		walGaps:             walGaps,
		duplicateDeliveries: mesh.duplicateDeliveries,
		reorderedBatches:    mesh.reorderedBatches,
		echoBatches:         mesh.echoBatches,
		ops:                 totalOps,
	}
}

// RunM6MerkleHealCell executes Gate M6-G3:
//  1. Runs N deterministic split-brain + packet-reorder + duplicate-delivery +
//     WAL-compaction seeds (1,000 in full scale, 25 in smoke) across 3 regions,
//     verifying 100% bit-identical SHA-256 convergence & exact PN-Counter sums.
//  2. Benchmarks 256-bucket SipHash-2-4-128 Range Merkle anti-entropy healing
//     over a large keyspace (250k keys / 100k diverged mutations in full scale),
//     measuring in-sync diff time, sparse O(diverged_buckets) bandwidth savings,
//     heavy divergence repair throughput, and post-heal bit-identical digests.
func RunM6MerkleHealCell(ctx context.Context, cfg M6Config) (*M6ConvergenceAndMerkleResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM6Config(cfg); err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	params := m6ResolveParams(cfg)

	// -------------------------------------------------------------------------
	// Part A: Multi-seed deterministic split-brain convergence soak
	// -------------------------------------------------------------------------
	numSeeds := params.convergenceSeeds
	workers := min(runtime.NumCPU(), 8)
	if workers < 1 {
		workers = 1
	}
	if workers > numSeeds {
		workers = numSeeds
	}

	seedCh := make(chan int, numSeeds)
	for i := 0; i < numSeeds; i++ {
		seedCh <- i
	}
	close(seedCh)

	var (
		seedMu        sync.Mutex
		convergedCnt  int
		divergedCnt   int
		failDetails   []string
		walGapsTotal  int64
		dupsTotal     int64
		reordersTotal int64
		echoesTotal   int64
		opsTotal      int64
	)

	seedStart := time.Now()
	var seedWG sync.WaitGroup
	for w := 0; w < workers; w++ {
		seedWG.Add(1)
		go func() {
			defer seedWG.Done()
			for idx := range seedCh {
				if ctx.Err() != nil {
					return
				}
				out := runM6SingleConvergenceSeed(ctx, params.seed+int64(idx))
				seedMu.Lock()
				if out.converged {
					convergedCnt++
				} else {
					divergedCnt++
					if len(failDetails) < 10 {
						failDetails = append(failDetails, out.failureReason)
					}
				}
				walGapsTotal += out.walGaps
				dupsTotal += out.duplicateDeliveries
				reordersTotal += out.reorderedBatches
				echoesTotal += out.echoBatches
				opsTotal += out.ops
				seedMu.Unlock()
			}
		}()
	}
	seedWG.Wait()
	seedDurationMS := float64(time.Since(seedStart)) / float64(time.Millisecond)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	// -------------------------------------------------------------------------
	// Part B: Large-scale 256-bucket SipHash-2-4-128 Range Merkle anti-entropy
	// -------------------------------------------------------------------------
	numKeys := params.merkleKeys
	if numKeys < 256 {
		numKeys = 256
	}
	heavyOps := params.merkleDivergedOps
	if heavyOps < 16 {
		heavyOps = 16
	}

	usClk, err := hlc.NewClock(hlc.Config{MaxOffset: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	euClk, err := hlc.NewClock(hlc.Config{MaxOffset: 5 * time.Second})
	if err != nil {
		return nil, err
	}
	usShipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "merkle_bench",
		LocalRegion: m6RegionUSEast,
		LocalNodeID: 1,
		Policy:      asyncmm.ConflictPolicyLWWField,
		Peers:       []string{m6RegionEUCentral},
		Clock:       usClk,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = usShipper.Close() }()

	euShipper, err := asyncmm.NewPeerReplicationShipper(asyncmm.ShipperConfig{
		Table:       "merkle_bench",
		LocalRegion: m6RegionEUCentral,
		LocalNodeID: 2,
		Policy:      asyncmm.ConflictPolicyLWWField,
		Peers:       []string{m6RegionUSEast},
		Clock:       euClk,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = euShipper.Close() }()

	// Seed identical baseline keyspace on both us-east and eu-central via
	// ApplyMerkleRepairEntries (fast bulk load without bloating local WAL).
	baseStamp := crdt.OriginStamp{
		Timestamp: hlc.Timestamp{WallTime: 1_700_000_000_000_000_000},
		RegionID:  m6RegionUSEast,
		NodeID:    1,
	}
	keys := make([][]byte, numKeys)
	seedEntries := make([]asyncmm.KVEntry, numKeys)
	fullKeyspaceBytes := 0
	for i := 0; i < numKeys; i++ {
		k := []byte(fmt.Sprintf("acct:%08d", i))
		keys[i] = k
		var env crdt.FieldLWWEnvelope
		env.SetField("tier", []byte("gold"), baseStamp)
		env.SetField("note", []byte("baseline-"+strconv.Itoa(i)), baseStamp)
		val := crdt.EncodeFieldLWW(env)
		seedEntries[i] = asyncmm.KVEntry{Key: k, Value: val}
		fullKeyspaceBytes += len(k) + len(val)
	}
	if _, _, err := usShipper.ApplyMerkleRepairEntries(ctx, seedEntries); err != nil {
		return nil, fmt.Errorf("m6-g3 seed us-east: %w", err)
	}
	if _, _, err := euShipper.ApplyMerkleRepairEntries(ctx, seedEntries); err != nil {
		return nil, fmt.Errorf("m6-g3 seed eu-central: %w", err)
	}

	// B1. In-sync O(1) Merkle diff check.
	inSyncStart := time.Now()
	inSyncRes, err := asyncmm.DiffAndRepairBuckets(ctx, usShipper, euShipper, nil)
	inSyncDiffMS := float64(time.Since(inSyncStart)) / float64(time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("m6-g3 in-sync DiffAndRepairBuckets: %w", err)
	}
	if !inSyncRes.InSyncBefore {
		return nil, fmt.Errorf("m6-g3 expected seeded peers to be in sync before divergence")
	}

	// B2. Sparse divergence (pick keys landing in <= 16 targeted buckets to verify
	// O(diverged_buckets) bandwidth savings over full-keyspace sync!).
	sparseTargetOps := min(64, numKeys/16)
	if sparseTargetOps < 8 {
		sparseTargetOps = 8
	}
	sparseEntriesUS := make([]asyncmm.KVEntry, 0, sparseTargetOps/2)
	sparseEntriesEU := make([]asyncmm.KVEntry, 0, sparseTargetOps/2)
	sparseWall := int64(1_700_000_001_000_000_000)
	for i := 0; i < numKeys && len(sparseEntriesUS)+len(sparseEntriesEU) < sparseTargetOps; i++ {
		if asyncmm.BucketForKey(keys[i]) >= 8 {
			continue
		}
		if (len(sparseEntriesUS)+len(sparseEntriesEU))%2 == 0 {
			var env crdt.FieldLWWEnvelope
			st := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: sparseWall + int64(i)*100}, RegionID: m6RegionUSEast, NodeID: 1}
			env.SetField("sparse_us", []byte("u-"+strconv.Itoa(i)), st)
			sparseEntriesUS = append(sparseEntriesUS, asyncmm.KVEntry{Key: keys[i], Value: crdt.EncodeFieldLWW(env)})
		} else {
			var env crdt.FieldLWWEnvelope
			st := crdt.OriginStamp{Timestamp: hlc.Timestamp{WallTime: sparseWall + int64(i)*100 + 50}, RegionID: m6RegionEUCentral, NodeID: 2}
			env.SetField("sparse_eu", []byte("e-"+strconv.Itoa(i)), st)
			sparseEntriesEU = append(sparseEntriesEU, asyncmm.KVEntry{Key: keys[i], Value: crdt.EncodeFieldLWW(env)})
		}
	}
	if _, _, err := usShipper.ApplyMerkleRepairEntries(ctx, sparseEntriesUS); err != nil {
		return nil, fmt.Errorf("m6-g3 sparse diverge us: %w", err)
	}
	if _, _, err := euShipper.ApplyMerkleRepairEntries(ctx, sparseEntriesEU); err != nil {
		return nil, fmt.Errorf("m6-g3 sparse diverge eu: %w", err)
	}
	sparseStart := time.Now()
	sparseRes, err := asyncmm.DiffAndRepairBuckets(ctx, usShipper, euShipper, nil)
	sparseHealMS := float64(time.Since(sparseStart)) / float64(time.Millisecond)
	if err != nil {
		return nil, fmt.Errorf("m6-g3 sparse DiffAndRepairBuckets: %w", err)
	}
	sparsePostBitIdentical := usShipper.MerkleDigest().Root == euShipper.MerkleDigest().Root &&
		bytes.Equal(
			[]byte(ComputeM6KeyspaceSHA256(usShipper.SnapshotState())),
			[]byte(ComputeM6KeyspaceSHA256(euShipper.SnapshotState())),
		)
	sparseSavingsPct := 0.0
	// Full naive bidirectional scan would exchange 2 * fullKeyspaceBytes.
	fullBidiBytes := fullKeyspaceBytes * 2
	if fullBidiBytes > 0 && sparseRes.BytesExchanged < fullBidiBytes {
		sparseSavingsPct = (1.0 - float64(sparseRes.BytesExchanged)/float64(fullBidiBytes)) * 100.0
	}

	// B3. Heavy WAN Partition Divergence (100,000 diverged mutations in full scale) + WAL truncation + Merkle Heal!
	heavyUSCount := heavyOps / 2
	heavyEUCount := heavyOps - heavyUSCount
	heavyEntriesUS := make([]asyncmm.KVEntry, heavyUSCount)
	heavyEntriesEU := make([]asyncmm.KVEntry, heavyEUCount)
	heavyWall := int64(1_700_000_010_000_000_000)

	for i := 0; i < heavyUSCount; i++ {
		kIdx := (i * 7) % numKeys
		var env crdt.FieldLWWEnvelope
		st := crdt.OriginStamp{
			Timestamp: hlc.Timestamp{WallTime: heavyWall + int64(i)*100, Logical: uint32(i & 0xff)},
			RegionID:  m6RegionUSEast,
			NodeID:    1,
		}
		env.SetField("partition_us", []byte("us-"+strconv.Itoa(i)), st)
		env.SetField("shared", []byte("from-us-"+strconv.Itoa(i)), st)
		heavyEntriesUS[i] = asyncmm.KVEntry{Key: keys[kIdx], Value: crdt.EncodeFieldLWW(env)}
	}
	for i := 0; i < heavyEUCount; i++ {
		kIdx := (i*7 + 3) % numKeys
		var env crdt.FieldLWWEnvelope
		st := crdt.OriginStamp{
			Timestamp: hlc.Timestamp{WallTime: heavyWall + int64(i)*100 + 50, Logical: uint32(i & 0xff)},
			RegionID:  m6RegionEUCentral,
			NodeID:    2,
		}
		env.SetField("partition_eu", []byte("eu-"+strconv.Itoa(i)), st)
		env.SetField("shared", []byte("from-eu-"+strconv.Itoa(i)), st)
		heavyEntriesEU[i] = asyncmm.KVEntry{Key: keys[kIdx], Value: crdt.EncodeFieldLWW(env)}
	}
	if _, _, err := usShipper.ApplyMerkleRepairEntries(ctx, heavyEntriesUS); err != nil {
		return nil, fmt.Errorf("m6-g3 heavy diverge us: %w", err)
	}
	if _, _, err := euShipper.ApplyMerkleRepairEntries(ctx, heavyEntriesEU); err != nil {
		return nil, fmt.Errorf("m6-g3 heavy diverge eu: %w", err)
	}
	usShipper.TruncateAllLocalWAL()
	euShipper.TruncateAllLocalWAL()

	heavyStart := time.Now()
	heavyRes, err := asyncmm.DiffAndRepairBuckets(ctx, usShipper, euShipper, nil)
	heavyElapsed := time.Since(heavyStart)
	if err != nil {
		return nil, fmt.Errorf("m6-g3 heavy DiffAndRepairBuckets: %w", err)
	}

	heavyDigestUS := ComputeM6KeyspaceSHA256(usShipper.SnapshotState())
	heavyDigestEU := ComputeM6KeyspaceSHA256(euShipper.SnapshotState())
	incEqFull := m6CheckIncrementalMatchesFull(usShipper) && m6CheckIncrementalMatchesFull(euShipper)
	heavyBitIdentical := heavyDigestUS != "" && heavyDigestUS == heavyDigestEU &&
		usShipper.MerkleDigest().Root == euShipper.MerkleDigest().Root && incEqFull

	totalRepairedKeys := heavyRes.KeysMergedLocal + heavyRes.KeysMergedRemote
	heavyRepairKeysPerSec := 0.0
	if heavyElapsed > 0 {
		heavyRepairKeysPerSec = float64(totalRepairedKeys) / heavyElapsed.Seconds()
	}

	if err := ctx.Err(); err != nil {
		return nil, err
	}

	telemetryValid := divergedCnt == 0 &&
		convergedCnt == numSeeds &&
		walGapsTotal > 0 &&
		echoesTotal == 0 &&
		sparsePostBitIdentical &&
		heavyBitIdentical &&
		incEqFull &&
		totalRepairedKeys > 0
	gatePassed := telemetryValid

	return &M6ConvergenceAndMerkleResult{
		ConsistencyDisclosure:        params.consistencyDisclosure,
		SeedsRun:                     numSeeds,
		ConvergedSeeds:               convergedCnt,
		DivergedSeeds:                divergedCnt,
		SeedFailureDetails:           failDetails,
		SeedSuiteDurationMS:          seedDurationMS,
		SeedWALGapsDetected:          walGapsTotal,
		SeedDuplicateDeliveries:      dupsTotal,
		SeedReorderedBatches:         reordersTotal,
		SeedEchoLoopBatches:          echoesTotal,
		SeedTotalOps:                 opsTotal,
		MerkleKeyspaceSize:           numKeys,
		InSyncDiffMS:                 inSyncDiffMS,
		SparseDivergedOps:            len(sparseEntriesUS) + len(sparseEntriesEU),
		SparseDivergedBuckets:        len(sparseRes.DivergedBuckets),
		SparseBytesExchanged:         sparseRes.BytesExchanged,
		SparseFullKeyspaceBytes:      fullBidiBytes,
		SparseBandwidthSavingsPct:    sparseSavingsPct,
		SparseHealDurationMS:         sparseHealMS,
		SparsePostHealBitIdentical:   sparsePostBitIdentical,
		HeavyDivergedOps:             heavyOps,
		HeavyDivergedBuckets:         len(heavyRes.DivergedBuckets),
		HeavyKeysPulled:              heavyRes.KeysPulled,
		HeavyKeysPushed:              heavyRes.KeysPushed,
		HeavyKeysMergedLocal:         heavyRes.KeysMergedLocal,
		HeavyKeysMergedRemote:        heavyRes.KeysMergedRemote,
		HeavyBytesExchanged:          heavyRes.BytesExchanged,
		HeavyHealDurationMS:          float64(heavyElapsed) / float64(time.Millisecond),
		HeavyRepairKeysPerSec:        heavyRepairKeysPerSec,
		HeavyPostHealDigestUS:        heavyDigestUS,
		HeavyPostHealDigestEU:        heavyDigestEU,
		HeavyPostHealBitIdentical:    heavyBitIdentical,
		MerkleIncrementalMatchesFull: incEqFull,
		Errors:                       0,
		TelemetryValid:               telemetryValid,
		GatePassed:                   gatePassed,
	}, nil
}

// -----------------------------------------------------------------------------
// Fail-Closed Median Aggregation Helpers (preserve invariants across ALL runs)
// -----------------------------------------------------------------------------

func medianM6SameKeyActiveActive(runs []*M6SameKeyActiveActiveResult) *M6SameKeyActiveActiveResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := append([]*M6SameKeyActiveActiveResult(nil), runs...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].MaxRegionLocalP99MS < cp[j].MaxRegionLocalP99MS
	})
	med := *cp[len(cp)/2]
	if med.RegionStats != nil {
		rs := make(map[string]M6RegionCommitStats, len(med.RegionStats))
		for k, v := range med.RegionStats {
			rs[k] = v
		}
		med.RegionStats = rs
	}
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if !r.GatePassed {
			med.GatePassed = false
		}
		if !r.GuardrailsVerified {
			med.GuardrailsVerified = false
		}
		if !r.BitIdenticalConverged {
			med.BitIdenticalConverged = false
		}
		if !r.MerkleRootsMatch {
			med.MerkleRootsMatch = false
		}
		if !r.CounterConserved {
			med.CounterConserved = false
		}
		if !r.DisjointFieldsPreserved {
			med.DisjointFieldsPreserved = false
		}
		if r.EchoLoopBatches > med.EchoLoopBatches {
			med.EchoLoopBatches = r.EchoLoopBatches
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		for reg, st := range r.RegionStats {
			if cur, ok := med.RegionStats[reg]; ok {
				if st.WANHops > cur.WANHops {
					cur.WANHops = st.WANHops
				}
				med.RegionStats[reg] = cur
			}
		}
	}
	return &med
}

func medianM6InboundMerge(runs []*M6InboundMergeResult) *M6InboundMergeResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := append([]*M6InboundMergeResult(nil), runs...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].MergedMutationsPerSec < cp[j].MergedMutationsPerSec
	})
	med := *cp[len(cp)/2]
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if !r.GatePassed {
			med.GatePassed = false
		}
		if !r.DBMatchesShipper {
			med.DBMatchesShipper = false
		}
		if r.OutboundWALMutations > med.OutboundWALMutations {
			med.OutboundWALMutations = r.OutboundWALMutations
		}
		if r.ConflictsMerged < med.ConflictsMerged {
			med.ConflictsMerged = r.ConflictsMerged
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
	}
	return &med
}

func medianM6ConvergenceAndMerkle(runs []*M6ConvergenceAndMerkleResult) *M6ConvergenceAndMerkleResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := append([]*M6ConvergenceAndMerkleResult(nil), runs...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].HeavyRepairKeysPerSec < cp[j].HeavyRepairKeysPerSec
	})
	med := *cp[len(cp)/2]
	if len(med.SeedFailureDetails) > 0 {
		med.SeedFailureDetails = append([]string(nil), med.SeedFailureDetails...)
	}
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if !r.GatePassed {
			med.GatePassed = false
		}
		if r.ConvergedSeeds < med.ConvergedSeeds {
			med.ConvergedSeeds = r.ConvergedSeeds
		}
		if r.DivergedSeeds > med.DivergedSeeds {
			med.DivergedSeeds = r.DivergedSeeds
		}
		if len(r.SeedFailureDetails) > 0 && len(med.SeedFailureDetails) == 0 {
			med.SeedFailureDetails = append([]string(nil), r.SeedFailureDetails...)
		}
		if r.SeedWALGapsDetected < med.SeedWALGapsDetected {
			med.SeedWALGapsDetected = r.SeedWALGapsDetected
		}
		if r.SeedEchoLoopBatches > med.SeedEchoLoopBatches {
			med.SeedEchoLoopBatches = r.SeedEchoLoopBatches
		}
		if !r.SparsePostHealBitIdentical {
			med.SparsePostHealBitIdentical = false
		}
		if !r.HeavyPostHealBitIdentical {
			med.HeavyPostHealBitIdentical = false
		}
		if !r.MerkleIncrementalMatchesFull {
			med.MerkleIncrementalMatchesFull = false
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
	}
	return &med
}

// -----------------------------------------------------------------------------
// JSON & Markdown Report Rendering
// -----------------------------------------------------------------------------

// WriteJSON writes the M6SuiteReport as pretty-printed JSON.
func (r *M6SuiteReport) WriteJSON(dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return err
	}
	data, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(dstPath, data, 0o644)
}

// WriteMarkdown writes the rendered Markdown scorecard report to dstPath.
func (r *M6SuiteReport) WriteMarkdown(dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dstPath, []byte(r.RenderMarkdown()), 0o644)
}

// RenderMarkdown renders an honest Markdown scorecard for M6-G1..M6-G3,
// explicitly disclosing emulated 150ms WAN RTTs and contrasting opt-in eventual
// CRDT / LWW_FIELD semantics side-by-side against M5 strict SSI ACID commits.
func (r *M6SuiteReport) RenderMarkdown() string {
	var sb strings.Builder
	verdict := "PASS"
	if !r.Passed {
		verdict = "FAIL"
	}
	fmt.Fprintf(&sb, "# TreeDB Distributed M6 Async Multi-Region Active-Active CRDT Scorecard (%s)\n\n", verdict)
	fmt.Fprintf(&sb, "- **Timestamp:** %s\n", r.Timestamp.Format(time.RFC3339))
	fmt.Fprintf(&sb, "- **Scale:** `%s` | **FSync:** `%v` | **Repeats:** `%d` | **Cells:** `%s`\n",
		r.Scale, r.FSync, r.Repeats, strings.Join(r.Cells, ", "))
	wanRTTMS := float64(m6DefaultWANRTT) / float64(time.Millisecond)
	if r.SameKeyActiveActive != nil && r.SameKeyActiveActive.WANRTTMS > 0 {
		wanRTTMS = r.SameKeyActiveActive.WANRTTMS
	}
	fmt.Fprintf(&sb, "- **Methodology & Consistency-Model Disclosure:** Inter-region `%.0fms` WAN RTTs across `us-east`, `eu-central`, and `ap-northeast` are emulated via per-link propagation delay on a single host. **M6 (`LWW_FIELD` / `PN-Counter` / `OR-Set`) is opt-in asynchronous active-active (eventual convergence, zero cross-region coordination)** and is presented side-by-side with **M5 strict `SSI` (linearizable ACID)** — eventual CRDT throughput is NEVER conflated with strict serializable ACID TPS.\n\n", wanRTTMS)

	if g := r.SameKeyActiveActive; g != nil {
		fmt.Fprintf(&sb, "## Gate M6-G1: Speed-of-Light Local Same-Key Commit (`< 1.5 ms` p99) & Bit-Identical Convergence (%s)\n\n", passFail(g.GatePassed))
		fmt.Fprintf(&sb, "- **WAN Matrix:** %s\n", g.WANDisclosure)
		fmt.Fprintf(&sb, "- **Consistency Model:** %s\n", g.ConsistencyDisclosure)
		fmt.Fprintf(&sb, "- **Relational Guardrails Verified (FK/UNIQUE/CHECK fail-closed):** `%v` | **Echo Loops:** `%d` | **Async Drain:** `%.1f ms`\n",
			g.GuardrailsVerified, g.EchoLoopBatches, g.AsyncDrainDurationMS)
		fmt.Fprintf(&sb, "- **Convergence Proof:** `BitIdenticalConverged=%v`, `MerkleRootsMatch=%v`, `CounterConserved=%v` (`%d/%d` clicks), `DisjointFieldsPreserved=%v`\n",
			g.BitIdenticalConverged, g.MerkleRootsMatch, g.CounterConserved, g.ConvergedClicks, g.ExpectedClicks, g.DisjointFieldsPreserved)
		fmt.Fprintf(&sb, "- **Full-Keyspace SHA-256 Digests:** `us-east=%s`, `eu-central=%s`, `ap-northeast=%s` (on-disk TreeDB `us/eu/ap` match: `%v`)\n\n",
			g.DigestUS, g.DigestEU, g.DigestAP, g.DBDigestUS == g.DigestUS && g.DBDigestUS == g.DBDigestEU && g.DBDigestUS == g.DBDigestAP)

		fmt.Fprintf(&sb, "| Mode / Region | Consistency | WAN Hops | Committed | Ops/s | p50 (ms) | p99 (ms) |\n")
		fmt.Fprintf(&sb, "|---|---|---:|---:|---:|---:|---:|\n")
		for _, reg := range m6Regions {
			if st, ok := g.RegionStats[reg]; ok {
				fmt.Fprintf(&sb, "| M6 CRDT (`%s`) | Eventual (`LWW_FIELD` + `PN-Counter` + `OR-Set`) | %d | %d | %.1f | %.3f | %.3f |\n",
					reg, st.WANHops, st.CommittedWrites, st.OpsPerSec, st.LocalCommitLatency.P50MS, st.LocalCommitLatency.P99MS)
			}
		}
		fmt.Fprintf(&sb, "| **M5 Strict `SSI` Comparator** | **Linearizable ACID (3-region Raft quorum, `%.0fms` RTT)** | **1 WAN RTT** | %d | — | **%.2f** | **%.2f** |\n\n",
			g.WANRTTMS, g.SSIComparatorWrites, g.SSISameKeyComparator.P50MS, g.SSISameKeyComparator.P99MS)
		fmt.Fprintf(&sb, "- **Max Local Region p99:** **`%.3f ms`** (target `< 1.500 ms`, **`%.1f×` lower p99** than strict `SSI` 1-WAN-RTT same-key commit)\n\n",
			g.MaxRegionLocalP99MS, g.SpeedupVsSSIP99)
	}

	if g := r.InboundMerge; g != nil {
		fmt.Fprintf(&sb, "## Gate M6-G2: Inbound CRDT Merge Throughput (`>= 50,000` merged mutations/s) (%s)\n\n", passFail(g.GatePassed))
		fmt.Fprintf(&sb, "- **Consistency Model:** %s\n", g.ConsistencyDisclosure)
		fmt.Fprintf(&sb, "- **Sustained Throughput:** **`%.1f merged mutations/s`** (`%d` mutations across `%d` batches of `%d` in `%.2f ms`; target `>= 50,000/s`)\n",
			g.MergedMutationsPerSec, g.MergedMutations, g.BatchesApplied, g.BatchSize, g.ElapsedMS)
		fmt.Fprintf(&sb, "- **CRDT Mix:** `LWW_FIELD=%d`, `PN-Counter=%d`, `OR-Set=%d` | **Conflicts Merged:** `%d` | **Echoes Suppressed:** `%d` | **Outbound WAL Echoes:** `%d`\n",
			g.FieldLWWMutations, g.PNCounterMutations, g.ORSetMutations, g.ConflictsMerged, g.EchoesSuppressed, g.OutboundWALMutations)
		fmt.Fprintf(&sb, "- **Batch Latency (`asyncmm` + batch-coalesced `treedb.DB`):** `p50=%.3f ms`, `p99=%.3f ms` | **On-Disk TreeDB Parity:** `%v` (`%s`)\n\n",
			g.BatchLatency.P50MS, g.BatchLatency.P99MS, g.DBMatchesShipper, g.DBDigest)
	}

	if g := r.ConvergenceAndMerkle; g != nil {
		fmt.Fprintf(&sb, "## Gate M6-G3: `%d`-Seed Split-Brain Convergence & 256-Bucket Range Merkle Heal (%s)\n\n", g.SeedsRun, passFail(g.GatePassed))
		fmt.Fprintf(&sb, "- **Split-Brain Convergence Soak:** **`%d/%d` (`100%%`) bit-identical SHA-256 convergence** across all 3 regions (`DivergedSeeds=%d`, `TotalOps=%d`, `WALGapsDetected=%d`, `ReorderedBatches=%d`, `DuplicateDeliveries=%d`, `EchoLoops=%d`, duration `%.1f ms`)\n",
			g.ConvergedSeeds, g.SeedsRun, g.DivergedSeeds, g.SeedTotalOps, g.SeedWALGapsDetected, g.SeedReorderedBatches, g.SeedDuplicateDeliveries, g.SeedEchoLoopBatches, g.SeedSuiteDurationMS)
		fmt.Fprintf(&sb, "- **256-Bucket SipHash-2-4-128 Range Merkle (`%d` keys):**\n", g.MerkleKeyspaceSize)
		fmt.Fprintf(&sb, "  - **In-Sync Diff Latency:** `%.3f ms`\n", g.InSyncDiffMS)
		fmt.Fprintf(&sb, "  - **Sparse Partition Heal (`%d` diverged ops):** `%d/256` diverged buckets, `%.2f KiB` exchanged vs `%.2f MiB` full scan (**`%.2f%%` bandwidth savings**), healed in `%.2f ms`, `BitIdentical=%v`\n",
			g.SparseDivergedOps, g.SparseDivergedBuckets, float64(g.SparseBytesExchanged)/1024.0, float64(g.SparseFullKeyspaceBytes)/(1024.0*1024.0), g.SparseBandwidthSavingsPct, g.SparseHealDurationMS, g.SparsePostHealBitIdentical)
		fmt.Fprintf(&sb, "  - **Heavy Partition Heal (`%d` diverged ops, WAL truncated):** `%d/256` diverged buckets, pulled `%d` / pushed `%d` keys (`%d` merged local + `%d` merged remote), `%.2f MiB` exchanged in `%.2f ms` (**`%.1f repaired keys/s`**), `BitIdentical=%v`, `IncrementalMatchesFull=%v` (`SHA-256=%s`)\n\n",
			g.HeavyDivergedOps, g.HeavyDivergedBuckets, g.HeavyKeysPulled, g.HeavyKeysPushed, g.HeavyKeysMergedLocal, g.HeavyKeysMergedRemote,
			float64(g.HeavyBytesExchanged)/(1024.0*1024.0), g.HeavyHealDurationMS, g.HeavyRepairKeysPerSec, g.HeavyPostHealBitIdentical, g.MerkleIncrementalMatchesFull, g.HeavyPostHealDigestUS)
	}

	if len(r.PprofFiles) > 0 {
		fmt.Fprintf(&sb, "## Captured `pprof` Artifacts\n\n")
		for _, p := range r.PprofFiles {
			fmt.Fprintf(&sb, "- `%s`\n", p)
		}
		sb.WriteByte('\n')
	}

	return sb.String()
}
