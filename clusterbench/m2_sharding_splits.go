package clusterbench

import (
	"bytes"
	"context"
	stdsql "database/sql"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	m2Gate1MaxP99SplitPauseMS        = 5.0
	m2Gate2MaxIncrementalRSSMiB      = 512.0
	m2Gate2MaxOpenFDs                = 128
	m2Gate3MinScaleFactor            = 2.2
	m2Gate4MaxLeaderP99DeltaPct      = 2.0
	m2KVCommandVersionV1        byte = 1
	m2KVOpPut                   byte = 1
	m2KVOpDelete                byte = 2
	m2KVHeaderLen                    = 6
)

// M2RemoteCluster points M2-G3 and/or M2-G4 at externally running bare-metal
// serve-m2-node processes across 3 hosts (e.g. host111, host171, host185).
type M2RemoteCluster struct {
	RangeHTTPAddrs       []string `json:"range_http_addrs,omitempty"`
	UnshardedHTTPAddr    string   `json:"unsharded_http_addr,omitempty"`
	PprofAddrs           []string `json:"pprof_addrs,omitempty"`
	SeedLeaderHTTPAddr   string   `json:"seed_leader_http_addr,omitempty"`
	SeedFollowerHTTPAddr string   `json:"seed_follower_http_addr,omitempty"`
	SeedJoinerHTTPAddr   string   `json:"seed_joiner_http_addr,omitempty"`
	S3URL                string   `json:"s3_url,omitempty"`
}

// M2Config configures executing the Milestone 2 sharding, split/merge, density,
// horizontal scaling, and off-leader S3/R2 seeding benchmark suite.
type M2Config struct {
	Cells             []string         `json:"cells,omitempty"`
	Scale             Scale            `json:"scale,omitempty"`
	Concurrency       int              `json:"concurrency,omitempty"`
	Duration          time.Duration    `json:"duration,omitempty"`
	FSync             bool             `json:"fsync"`
	DataRoot          string           `json:"data_root,omitempty"`
	PprofDir          string           `json:"pprof_dir,omitempty"`
	Repeats           int              `json:"repeats,omitempty"`
	SplitDatasetBytes int64            `json:"split_dataset_bytes,omitempty"`
	DensityRanges     int              `json:"density_ranges,omitempty"`
	ScaleRanges       int              `json:"scale_ranges,omitempty"`
	SeedDatasetBytes  int64            `json:"seed_dataset_bytes,omitempty"`
	Remote            *M2RemoteCluster `json:"remote,omitempty"`
}

// M2SplitLatencyResult captures Gate M2-G1 metrics (O(1) online SplitBarrier
// pause + cascading 1->32 splits + concurrent merges + Porcupine).
type M2SplitLatencyResult struct {
	DatasetBytes             int64                 `json:"dataset_bytes"`
	SeededKeys               int                   `json:"seeded_keys"`
	Concurrency              int                   `json:"concurrency"`
	SplitsExecuted           int                   `json:"splits_executed"`
	MergesExecuted           int                   `json:"merges_executed"`
	PeakRanges               int                   `json:"peak_ranges"`
	FinalRanges              int                   `json:"final_ranges"`
	TotalWrites              int64                 `json:"total_writes"`
	SucceededWrites          int64                 `json:"succeeded_writes"`
	FailedWrites             int64                 `json:"failed_writes"`
	LostWrites               int64                 `json:"lost_writes"`
	WriteOpsPerSec           float64               `json:"write_ops_per_sec"`
	WriteLatency             M1LatencySummary      `json:"write_latency"`
	SplitPauseLatency        M1LatencySummary      `json:"split_pause_latency"`
	MergePauseLatency        M1LatencySummary      `json:"merge_pause_latency"`
	SplitBarrierApplyLatency M1LatencySummary      `json:"split_barrier_apply_latency"`
	AdminSplitLatency        M1LatencySummary      `json:"admin_split_latency"`
	MaxCommitGapMS           float64               `json:"max_commit_gap_ms"`
	ContiguityChecks         int                   `json:"contiguity_checks"`
	ContiguityErrors         int                   `json:"contiguity_errors"`
	Linearizability          LinearizabilityResult `json:"linearizability"`
	TelemetryValid           bool                  `json:"telemetry_valid"`
	GatePassed               bool                  `json:"gate_passed"`
}

// M2Density2kResult captures Gate M2-G2 metrics (2,000-range SharedDB density).
type M2Density2kResult struct {
	TargetRanges        int     `json:"target_ranges"`
	MountedRanges       int     `json:"mounted_ranges"`
	ContiguityOK        bool    `json:"contiguity_ok"`
	MountDurationMS     float64 `json:"mount_duration_ms"`
	BaselineRSSBytes    uint64  `json:"baseline_rss_bytes"`
	FinalRSSBytes       uint64  `json:"final_rss_bytes"`
	IncrementalRSSBytes uint64  `json:"incremental_rss_bytes"`
	IncrementalRSSMiB   float64 `json:"incremental_rss_mib"`
	HeapAllocBytes      uint64  `json:"heap_alloc_bytes"`
	BaselineOpenFDs     int     `json:"baseline_open_fds"`
	FinalOpenFDs        int     `json:"final_open_fds"`
	DeltaOpenFDs        int     `json:"delta_open_fds"`
	Goroutines          int     `json:"goroutines"`
	WriteOps            int64   `json:"write_ops"`
	WriteErrors         int64   `json:"write_errors"`
	WriteOpsPerSec      float64 `json:"write_ops_per_sec"`
	RangeCacheLookupNS  float64 `json:"range_cache_lookup_ns"`
	TelemetryValid      bool    `json:"telemetry_valid"`
	GatePassed          bool    `json:"gate_passed"`
}

// M2HorizontalScaleResult captures Gate M2-G3 metrics (24 sharded ranges across
// 3 hosts vs 1 single-primary unsharded partition).
type M2HorizontalScaleResult struct {
	Concurrency             int              `json:"concurrency"`
	ShardedRanges           int              `json:"sharded_ranges"`
	PerHostPrimaries        []int            `json:"per_host_primaries"`
	PerHostWriteOpsPerSec   []float64        `json:"per_host_write_ops_per_sec"`
	UnshardedWrites         int64            `json:"unsharded_writes"`
	UnshardedErrors         int64            `json:"unsharded_errors"`
	UnshardedWriteOpsPerSec float64          `json:"unsharded_write_ops_per_sec"`
	UnshardedWriteLatency   M1LatencySummary `json:"unsharded_write_latency"`
	ShardedWrites           int64            `json:"sharded_writes"`
	ShardedErrors           int64            `json:"sharded_errors"`
	ShardedWriteOpsPerSec   float64          `json:"sharded_write_ops_per_sec"`
	ShardedWriteLatency     M1LatencySummary `json:"sharded_write_latency"`
	LostWrites              int64            `json:"lost_writes"`
	ScaleFactor             float64          `json:"scale_factor"`
	TelemetryValid          bool             `json:"telemetry_valid"`
	GatePassed              bool             `json:"gate_passed"`
}

// M2OffLeaderSeedResult captures Gate M2-G4 metrics (256 MiB off-leader S3/R2
// seeding vs leader-served P2P TCP baseline under live leader OLTP writes).
type M2OffLeaderSeedResult struct {
	DatasetBytes                 int64            `json:"dataset_bytes"`
	SeededKeys                   int              `json:"seeded_keys"`
	Concurrency                  int              `json:"concurrency"`
	BaselineLeaderWriteOpsPerSec float64          `json:"baseline_leader_write_ops_per_sec"`
	BaselineLeaderWriteLatency   M1LatencySummary `json:"baseline_leader_write_latency"`
	S3StageDurationMS            float64          `json:"s3_stage_duration_ms"`
	S3StageBytesUploaded         int64            `json:"s3_stage_bytes_uploaded"`
	S3StageTotalChunks           int              `json:"s3_stage_total_chunks"`
	S3HydrateSource              string           `json:"s3_hydrate_source"`
	S3HydrateDurationMS          float64          `json:"s3_hydrate_duration_ms"`
	S3HydrateBytes               uint64           `json:"s3_hydrate_bytes"`
	S3HydrateMBPerSec            float64          `json:"s3_hydrate_mb_per_sec"`
	S3HydrateVerifiedKeys        int              `json:"s3_hydrate_verified_keys"`
	S3LeaderWriteOpsPerSec       float64          `json:"s3_leader_write_ops_per_sec"`
	S3LeaderWriteLatency         M1LatencySummary `json:"s3_leader_write_latency"`
	S3LeaderSnapshotBytesServed  uint64           `json:"s3_leader_snapshot_bytes_served"`
	S3LeaderStreamsServed        uint64           `json:"s3_leader_streams_served"`
	LeaderP99DeltaPct            float64          `json:"leader_p99_delta_pct"`
	P2PHydrateDurationMS         float64          `json:"p2p_hydrate_duration_ms"`
	P2PHydrateBytes              uint64           `json:"p2p_hydrate_bytes"`
	P2PHydrateMBPerSec           float64          `json:"p2p_hydrate_mb_per_sec"`
	P2PHydrateVerifiedKeys       int              `json:"p2p_hydrate_verified_keys"`
	P2PLeaderWriteOpsPerSec      float64          `json:"p2p_leader_write_ops_per_sec"`
	P2PLeaderWriteLatency        M1LatencySummary `json:"p2p_leader_write_latency"`
	P2PLeaderSnapshotBytesServed uint64           `json:"p2p_leader_snapshot_bytes_served"`
	P2PLeaderStreamsServed       uint64           `json:"p2p_leader_streams_served"`
	P2PLeaderP99DeltaPct         float64          `json:"p2p_leader_p99_delta_pct"`
	LeaderErrors                 int64            `json:"leader_errors"`
	TelemetryValid               bool             `json:"telemetry_valid"`
	GatePassed                   bool             `json:"gate_passed"`
}

// M2NodeStats is served by `serve-m2-node` at /debug/m2/stats for remote
// 3-host telemetry and pprof attribution.
type M2NodeStats struct {
	NodeID           uint64   `json:"node_id"`
	HostLabel        string   `json:"host_label,omitempty"`
	RangeCount       int      `json:"range_count"`
	PrimaryRangeIDs  []uint64 `json:"primary_range_ids,omitempty"`
	StreamsServed    uint64   `json:"streams_served"`
	RSSBytes         uint64   `json:"rss_bytes"`
	HeapAllocBytes   uint64   `json:"heap_alloc_bytes"`
	TotalAllocBytes  uint64   `json:"total_alloc_bytes"`
	Mallocs          uint64   `json:"mallocs"`
	OpenFDs          int      `json:"open_fds"`
	Goroutines       int      `json:"goroutines"`
	RaftAddr         string   `json:"raft_addr,omitempty"`
	StreamAddr       string   `json:"stream_addr,omitempty"`
	HTTPAddr         string   `json:"http_addr,omitempty"`
	UnshardedRangeID uint64   `json:"unsharded_range_id,omitempty"`
}

// M2SuiteReport aggregates all executed M2 benchmark cells.
type M2SuiteReport struct {
	Timestamp       time.Time                `json:"timestamp"`
	Scale           Scale                    `json:"scale"`
	FSync           bool                     `json:"fsync"`
	Repeats         int                      `json:"repeats"`
	Cells           []string                 `json:"cells"`
	SplitLatency    *M2SplitLatencyResult    `json:"split_latency,omitempty"`
	Density2k       *M2Density2kResult       `json:"density_2k,omitempty"`
	HorizontalScale *M2HorizontalScaleResult `json:"horizontal_scale,omitempty"`
	OffLeaderSeed   *M2OffLeaderSeedResult   `json:"off_leader_seed,omitempty"`
	PprofFiles      []string                 `json:"pprof_files,omitempty"`
	Passed          bool                     `json:"passed"`
}

// NormalizeM2CellName normalizes an M2 cell identifier ("M2-G1".."M2-G4").
func NormalizeM2CellName(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "M2-G1", "G1", "SPLIT":
		return "M2-G1", nil
	case "M2-G2", "G2", "DENSITY", "DENSITY2K":
		return "M2-G2", nil
	case "M2-G3", "G3", "SCALE", "HORIZONTAL":
		return "M2-G3", nil
	case "M2-G4", "G4", "SEED", "SEEDING":
		return "M2-G4", nil
	default:
		return "", fmt.Errorf("unknown M2 benchmark cell %q (expected M2-G1..M2-G4)", raw)
	}
}

// VerifyRangeContiguity validates that descs form a strictly contiguous,
// non-overlapping, gap-free range layout covering ["", +inf) with unique
// positive RangeIDs and positive RangeEpochs.
func VerifyRangeContiguity(descs []rangedir.RangeDescriptor) error {
	if len(descs) == 0 {
		return fmt.Errorf("m2 contiguity: empty range descriptor slice")
	}
	if err := rangedir.ValidateContiguousLayout(descs); err != nil {
		return fmt.Errorf("m2 contiguity: %w", err)
	}
	if len(descs[0].StartKey) != 0 {
		return fmt.Errorf("m2 contiguity: first range StartKey=%x, want empty", descs[0].StartKey)
	}
	if len(descs[len(descs)-1].EndKey) != 0 {
		return fmt.Errorf("m2 contiguity: last range EndKey=%x, want empty (+inf)", descs[len(descs)-1].EndKey)
	}
	seenID := make(map[rangedir.RangeID]struct{}, len(descs))
	for i, d := range descs {
		if !d.RangeID.Valid() {
			return fmt.Errorf("m2 contiguity: range[%d] invalid RangeID=%d", i, d.RangeID)
		}
		if _, dup := seenID[d.RangeID]; dup {
			return fmt.Errorf("m2 contiguity: duplicate RangeID=%d", d.RangeID)
		}
		seenID[d.RangeID] = struct{}{}
		if d.RangeEpoch == 0 {
			return fmt.Errorf("m2 contiguity: range[%d] id=%d has zero RangeEpoch", i, d.RangeID)
		}
		if i > 0 {
			prev := descs[i-1]
			if len(prev.EndKey) == 0 || !bytes.Equal(prev.EndKey, d.StartKey) {
				return fmt.Errorf("m2 contiguity: discontinuity between range %d EndKey=%x and range %d StartKey=%x",
					prev.RangeID, prev.EndKey, d.RangeID, d.StartKey)
			}
		}
	}
	return nil
}

// ValidateM2Config enforces fail-closed validation on M2Config so partial or
// mismatched remote configurations never silently fall back to loopback.
func ValidateM2Config(cfg M2Config) error {
	cells := cfg.Cells
	if len(cells) == 0 {
		cells = []string{"M2-G1", "M2-G2", "M2-G3", "M2-G4"}
	}
	normCells := make([]string, 0, len(cells))
	for _, raw := range cells {
		c, err := NormalizeM2CellName(raw)
		if err != nil {
			return err
		}
		normCells = append(normCells, c)
	}
	if cfg.Remote == nil {
		return nil
	}
	return validateM2RemoteForCells(cfg.Remote, normCells)
}

func validateM2ConfigForCell(cfg M2Config, cell string) error {
	norm, err := NormalizeM2CellName(cell)
	if err != nil {
		return err
	}
	if cfg.Remote == nil {
		return nil
	}
	return validateM2RemoteForCells(cfg.Remote, []string{norm})
}

func validateM2RemoteForCells(rem *M2RemoteCluster, normCells []string) error {
	hasAny := len(rem.RangeHTTPAddrs) > 0 ||
		strings.TrimSpace(rem.UnshardedHTTPAddr) != "" ||
		len(rem.PprofAddrs) > 0 ||
		strings.TrimSpace(rem.SeedLeaderHTTPAddr) != "" ||
		strings.TrimSpace(rem.SeedFollowerHTTPAddr) != "" ||
		strings.TrimSpace(rem.SeedJoinerHTTPAddr) != "" ||
		strings.TrimSpace(rem.S3URL) != ""
	if !hasAny {
		return fmt.Errorf("m2 config: Remote is non-nil but empty (refusing silent local fallback)")
	}
	for _, c := range normCells {
		switch c {
		case "M2-G3":
			if len(rem.RangeHTTPAddrs) != 3 {
				return fmt.Errorf("m2 config: remote M2-G3 requires exactly 3 RangeHTTPAddrs, got %d", len(rem.RangeHTTPAddrs))
			}
			for i, a := range rem.RangeHTTPAddrs {
				if strings.TrimSpace(a) == "" {
					return fmt.Errorf("m2 config: remote M2-G3 RangeHTTPAddrs[%d] is empty", i)
				}
			}
			if strings.TrimSpace(rem.UnshardedHTTPAddr) == "" {
				return fmt.Errorf("m2 config: remote M2-G3 requires UnshardedHTTPAddr baseline")
			}
			if len(rem.PprofAddrs) != 3 {
				return fmt.Errorf("m2 config: remote M2-G3 requires exactly 3 PprofAddrs, got %d", len(rem.PprofAddrs))
			}
			for i, a := range rem.PprofAddrs {
				if strings.TrimSpace(a) == "" {
					return fmt.Errorf("m2 config: remote M2-G3 PprofAddrs[%d] is empty", i)
				}
			}
		case "M2-G4":
			if strings.TrimSpace(rem.SeedLeaderHTTPAddr) == "" {
				return fmt.Errorf("m2 config: remote M2-G4 requires SeedLeaderHTTPAddr")
			}
			if strings.TrimSpace(rem.SeedFollowerHTTPAddr) == "" {
				return fmt.Errorf("m2 config: remote M2-G4 requires SeedFollowerHTTPAddr")
			}
			if strings.TrimSpace(rem.SeedJoinerHTTPAddr) == "" {
				return fmt.Errorf("m2 config: remote M2-G4 requires SeedJoinerHTTPAddr")
			}
			if strings.TrimSpace(rem.S3URL) == "" {
				return fmt.Errorf("m2 config: remote M2-G4 requires S3URL")
			}
		}
	}
	return nil
}

// ValidateM2Report enforces fail-closed integrity checks over an M2SuiteReport.
func ValidateM2Report(rep *M2SuiteReport) error {
	if rep == nil {
		return fmt.Errorf("m2 report: nil report")
	}
	if len(rep.Cells) == 0 {
		return fmt.Errorf("m2 report: no cells recorded")
	}
	for _, cell := range rep.Cells {
		switch cell {
		case "M2-G1":
			r := rep.SplitLatency
			if r == nil {
				return fmt.Errorf("m2 report: missing M2-G1 SplitLatency result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m2 report: M2-G1 TelemetryValid=false")
			}
			if r.LostWrites != 0 || r.FailedWrites != 0 {
				return fmt.Errorf("m2 report: M2-G1 lost=%d failed=%d, want 0/0", r.LostWrites, r.FailedWrites)
			}
			if r.ContiguityErrors != 0 || r.ContiguityChecks <= 0 {
				return fmt.Errorf("m2 report: M2-G1 contiguity checks=%d errors=%d", r.ContiguityChecks, r.ContiguityErrors)
			}
			if !r.Linearizability.Passed || r.Linearizability.PorcupineStatus != "ok" {
				return fmt.Errorf("m2 report: M2-G1 Porcupine failed (%s)", r.Linearizability.PorcupineStatus)
			}
		case "M2-G2":
			r := rep.Density2k
			if r == nil {
				return fmt.Errorf("m2 report: missing M2-G2 Density2k result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m2 report: M2-G2 TelemetryValid=false")
			}
			if !r.ContiguityOK || r.MountedRanges <= 0 {
				return fmt.Errorf("m2 report: M2-G2 mounted=%d contiguity=%v", r.MountedRanges, r.ContiguityOK)
			}
			if r.WriteErrors != 0 {
				return fmt.Errorf("m2 report: M2-G2 WriteErrors=%d, want 0", r.WriteErrors)
			}
			if r.FinalOpenFDs < 0 || r.FinalOpenFDs >= m2Gate2MaxOpenFDs {
				return fmt.Errorf("m2 report: M2-G2 FinalOpenFDs=%d violates ceiling <%d", r.FinalOpenFDs, m2Gate2MaxOpenFDs)
			}
			if r.IncrementalRSSMiB > m2Gate2MaxIncrementalRSSMiB {
				return fmt.Errorf("m2 report: M2-G2 IncrementalRSSMiB=%.2f violates ceiling <=%.2f", r.IncrementalRSSMiB, m2Gate2MaxIncrementalRSSMiB)
			}
		case "M2-G3":
			r := rep.HorizontalScale
			if r == nil {
				return fmt.Errorf("m2 report: missing M2-G3 HorizontalScale result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m2 report: M2-G3 TelemetryValid=false")
			}
			if r.UnshardedErrors != 0 || r.ShardedErrors != 0 || r.LostWrites != 0 {
				return fmt.Errorf("m2 report: M2-G3 errors/loss unsharded=%d sharded=%d lost=%d",
					r.UnshardedErrors, r.ShardedErrors, r.LostWrites)
			}
			if r.UnshardedWriteOpsPerSec <= 0 || r.ShardedWriteOpsPerSec <= 0 ||
				r.UnshardedWriteLatency.Count <= 0 || r.ShardedWriteLatency.Count <= 0 {
				return fmt.Errorf("m2 report: M2-G3 invalid ops/latency unsharded=%.2f(n=%d) sharded=%.2f(n=%d)",
					r.UnshardedWriteOpsPerSec, r.UnshardedWriteLatency.Count,
					r.ShardedWriteOpsPerSec, r.ShardedWriteLatency.Count)
			}
		case "M2-G4":
			r := rep.OffLeaderSeed
			if r == nil {
				return fmt.Errorf("m2 report: missing M2-G4 OffLeaderSeed result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m2 report: M2-G4 TelemetryValid=false")
			}
			if r.S3LeaderSnapshotBytesServed != 0 || r.S3LeaderStreamsServed != 0 {
				return fmt.Errorf("m2 report: M2-G4 leader served snapshot bytes=%d streams=%d during S3 seeding, want 0",
					r.S3LeaderSnapshotBytesServed, r.S3LeaderStreamsServed)
			}
			if r.S3HydrateSource != string(node.HydrateSourceObjStore) {
				return fmt.Errorf("m2 report: M2-G4 S3HydrateSource=%q, want %q", r.S3HydrateSource, node.HydrateSourceObjStore)
			}
			if r.LeaderErrors != 0 || r.S3HydrateVerifiedKeys != r.SeededKeys || r.P2PHydrateVerifiedKeys != r.SeededKeys || r.SeededKeys <= 0 {
				return fmt.Errorf("m2 report: M2-G4 errors=%d s3Verified=%d/%d p2pVerified=%d/%d",
					r.LeaderErrors, r.S3HydrateVerifiedKeys, r.SeededKeys, r.P2PHydrateVerifiedKeys, r.SeededKeys)
			}
			if r.BaselineLeaderWriteLatency.Count <= 0 || r.S3LeaderWriteLatency.Count <= 0 || r.P2PLeaderWriteLatency.Count <= 0 {
				return fmt.Errorf("m2 report: M2-G4 missing leader latency samples base=%d s3=%d p2p=%d",
					r.BaselineLeaderWriteLatency.Count, r.S3LeaderWriteLatency.Count, r.P2PLeaderWriteLatency.Count)
			}
		default:
			return fmt.Errorf("m2 report: unknown cell %q", cell)
		}
	}
	return nil
}

// RunM2Suite executes the selected M2 benchmark cells with optional repeated
// median aggregation and pprof capture.
func RunM2Suite(ctx context.Context, cfg M2Config) (*M2SuiteReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Scale == "" {
		cfg.Scale = ScaleSmoke
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 1
	}
	if err := ValidateM2Config(cfg); err != nil {
		return nil, err
	}

	rawCells := cfg.Cells
	if len(rawCells) == 0 {
		rawCells = []string{"M2-G1", "M2-G2", "M2-G3", "M2-G4"}
	}
	cells := make([]string, 0, len(rawCells))
	seen := make(map[string]struct{}, len(rawCells))
	for _, raw := range rawCells {
		c, err := NormalizeM2CellName(raw)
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

	report := &M2SuiteReport{
		Timestamp: time.Now().UTC(),
		Scale:     cfg.Scale,
		FSync:     cfg.FSync,
		Repeats:   cfg.Repeats,
		Cells:     cells,
		Passed:    true,
	}

	var firstErr error
	for _, cell := range cells {
		switch cell {
		case "M2-G1":
			runs := make([]*M2SplitLatencyResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM2SplitLatencyCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M2-G1 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if firstErr != nil {
				break
			}
			report.SplitLatency = medianM2SplitLatency(runs)
			if !report.SplitLatency.GatePassed {
				report.Passed = false
			}
		case "M2-G2":
			runs := make([]*M2Density2kResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM2Density2kCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M2-G2 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if firstErr != nil {
				break
			}
			report.Density2k = medianM2Density2k(runs)
			if !report.Density2k.GatePassed {
				report.Passed = false
			}
		case "M2-G3":
			runs := make([]*M2HorizontalScaleResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM2HorizontalScaleCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M2-G3 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if firstErr != nil {
				break
			}
			report.HorizontalScale = medianM2HorizontalScale(runs)
			if !report.HorizontalScale.GatePassed {
				report.Passed = false
			}
		case "M2-G4":
			runs := make([]*M2OffLeaderSeedResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM2OffLeaderSeedCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M2-G4 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if firstErr != nil {
				break
			}
			report.OffLeaderSeed = medianM2OffLeaderSeed(runs)
			if !report.OffLeaderSeed.GatePassed {
				report.Passed = false
			}
		}
		if firstErr != nil {
			break
		}
	}

	if stopProfile != nil {
		files, perr := stopProfile()
		report.PprofFiles = files
		if perr != nil && firstErr == nil {
			firstErr = perr
		}
	}
	if firstErr != nil {
		report.Passed = false
		return report, firstErr
	}
	if err := ValidateM2Report(report); err != nil {
		report.Passed = false
		return report, err
	}
	return report, nil
}

// -----------------------------------------------------------------------------
// Shared M2 KV Codec, Telemetry & Generation Helpers
// -----------------------------------------------------------------------------

var m2NonceSeq atomic.Uint64

func m2RunNonce() string {
	return fmt.Sprintf("%x-%d", time.Now().UnixNano(), m2NonceSeq.Add(1))
}

// NewS3SimHandler constructs an in-process S3Sim http.Handler without binding
// an unused loopback TCP listener (for callers mounting S3Sim on a custom addr).
func NewS3SimHandler(cfg S3SimConfig) *S3Sim {
	s := &S3Sim{
		objects: make(map[string]s3Object),
		rng:     rand.New(rand.NewSource(1)),
	}
	s.SetLatency(cfg.PutLatency, cfg.GetLatency)
	return s
}

// M2EncodeKVPut encodes a blind-write KV put matching node's binary KV codec
// ([version=1][op=1][keyLen:4B BE][key][val]).
func M2EncodeKVPut(key string, val []byte) []byte {
	buf := make([]byte, m2KVHeaderLen+len(key)+len(val))
	buf[0] = m2KVCommandVersionV1
	buf[1] = m2KVOpPut
	binary.BigEndian.PutUint32(buf[2:6], uint32(len(key)))
	copy(buf[6:6+len(key)], key)
	copy(buf[6+len(key):], val)
	return buf
}

func m2DecodeKVCommand(raw []byte) (op byte, key []byte, val []byte, err error) {
	if len(raw) < m2KVHeaderLen || raw[0] != m2KVCommandVersionV1 {
		return 0, nil, nil, fmt.Errorf("m2 kv: invalid payload len=%d", len(raw))
	}
	keyLen := int(binary.BigEndian.Uint32(raw[2:6]))
	if keyLen <= 0 || m2KVHeaderLen+keyLen > len(raw) {
		return 0, nil, nil, fmt.Errorf("m2 kv: invalid key len=%d payload=%d", keyLen, len(raw))
	}
	return raw[1], raw[m2KVHeaderLen : m2KVHeaderLen+keyLen], raw[m2KVHeaderLen+keyLen:], nil
}

// M2KVApplyFuncFactory returns a replication.ApplyFunc factory compatible with
// M2EncodeKVPut and boundedBatch multi-key commits on SharedDB.
func M2KVApplyFuncFactory(_ *treedb.DB) replication.ApplyFunc {
	return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		op, key, val, err := m2DecodeKVCommand(env.Payload)
		if err != nil {
			return nil, err
		}
		if op == m2KVOpDelete {
			return nil, batch.Delete(key)
		}
		return nil, batch.Set(key, val)
	}
}

// M2CanBatchKV reports whether env carries a blind-write KV command safe for
// StateApplier batch coalescing (excluding Split/Merge barrier envelopes).
func M2CanBatchKV(env replication.CommandEnvelope) bool {
	if virtuallog.IsBarrierPayload(env.Payload) {
		return false
	}
	if len(env.Payload) < m2KVHeaderLen || env.Payload[0] != m2KVCommandVersionV1 {
		return false
	}
	op := env.Payload[1]
	if op != m2KVOpPut && op != m2KVOpDelete {
		return false
	}
	keyLen := uint64(binary.BigEndian.Uint32(env.Payload[2:6]))
	return keyLen > 0 && keyLen <= uint64(len(env.Payload)-m2KVHeaderLen)
}

func m2ExtractRoutingKey(payload []byte) ([]byte, bool) {
	if virtuallog.IsBarrierPayload(payload) {
		return nil, false
	}
	_, key, _, err := m2DecodeKVCommand(payload)
	if err != nil || len(key) == 0 {
		return nil, false
	}
	return key, true
}

// m2WriteOverlapsSplit reports whether a foreground write whose monotonic
// splitGen snapshot was g0 at start and g1 at end overlapped any active
// SplitBarrier window (odd generations mark active windows; g0 != g1 catches
// writes that bridged an entire <1ms O(1) split!).
func m2WriteOverlapsSplit(g0, g1 uint64) bool {
	return (g0&1) == 1 || (g1&1) == 1 || g0 != g1
}

// m2SplitWindowID maps an overlapping (g0, g1) pair to the odd generation ID of
// the split window it overlapped so intra-window commit gaps never include
// inter-split sleep intervals.
func m2SplitWindowID(g0, g1 uint64) uint64 {
	if (g0 & 1) == 1 {
		return g0
	}
	if (g1 & 1) == 1 {
		return g1
	}
	return g0 + 1
}

func m2MaxCommitGapWithinWindows(windowCommitTS map[uint64][]int64) float64 {
	return m1MaxCommitGapWithinWindows(windowCommitTS)
}

func m2ReadOpenFDs() int {
	var tel ClusterTelemetry
	CollectProcessTelemetry(&tel)
	if tel.OpenFDs >= 0 {
		return tel.OpenFDs
	}
	// Fallback for Darwin/BSD where /proc/self/fd does not exist.
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		return -1
	}
	if len(entries) > 0 {
		return len(entries) - 1
	}
	return 0
}

func m2ScaleDefaults(cfg M2Config) (concurrency int, dur time.Duration, splitBytes int64, densityRanges int, scaleRanges int, seedBytes int64) {
	switch cfg.Scale {
	case ScaleFull:
		concurrency = 64
		dur = 3 * time.Second
		splitBytes = 128 << 20
		densityRanges = 2000
		scaleRanges = 24
		seedBytes = 256 << 20
	case ScaleMedium:
		concurrency = 16
		dur = 1500 * time.Millisecond
		splitBytes = 16 << 20
		densityRanges = 500
		scaleRanges = 12
		seedBytes = 32 << 20
	default:
		concurrency = 8
		dur = 500 * time.Millisecond
		splitBytes = 1 << 20
		densityRanges = 64
		scaleRanges = 6
		seedBytes = 1 << 20
	}
	if cfg.Concurrency > 0 {
		concurrency = cfg.Concurrency
	}
	if cfg.Duration > 0 {
		dur = cfg.Duration
	}
	if cfg.SplitDatasetBytes > 0 {
		splitBytes = cfg.SplitDatasetBytes
	}
	if cfg.DensityRanges > 0 {
		densityRanges = cfg.DensityRanges
	}
	if cfg.ScaleRanges > 0 {
		scaleRanges = cfg.ScaleRanges
	}
	if cfg.SeedDatasetBytes > 0 {
		seedBytes = cfg.SeedDatasetBytes
	}
	return
}

func m2WorkDir(cfg M2Config, prefix string) (string, func(), error) {
	if strings.TrimSpace(cfg.DataRoot) != "" {
		if err := os.MkdirAll(cfg.DataRoot, 0o755); err != nil {
			return "", nil, err
		}
		dir, err := os.MkdirTemp(cfg.DataRoot, prefix)
		if err != nil {
			return "", nil, err
		}
		return dir, func() { _ = os.RemoveAll(dir) }, nil
	}
	dir, err := os.MkdirTemp("", prefix)
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

// -----------------------------------------------------------------------------
// Gate M2-G1: O(1) SplitBarrier + Cascading 1->32 Splits + Merges + Porcupine
// -----------------------------------------------------------------------------

type m2SplitRegistry struct {
	db       *treedb.DB
	walStore *safekeeper.GroupWALStore
	engine   *safekeeper.Engine
	tr       *tcp.TCPTransport
	applyFn  replication.ApplyFunc
	nodeID   uint64

	mu     sync.RWMutex
	closed atomic.Bool
	byID   map[rangedir.RangeID]*virtuallog.PartitionHost
	byPart map[string]*virtuallog.PartitionHost
}

var (
	_ rangedir.RangeHostRegistry = (*m2SplitRegistry)(nil)
	_ gateway.HostProvider       = (*m2SplitRegistry)(nil)
)

func newM2SplitRegistry(ctx context.Context, rootDir string, fsync bool) (*m2SplitRegistry, error) {
	dbDir := filepath.Join(rootDir, "db")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return nil, err
	}
	var dbOpts treedb.Options
	dbOpts.Dir = dbDir
	treedb.ApplyProfile(&dbOpts, treedb.ProfileCommandWALRelaxed)
	db, err := treedb.Open(dbOpts)
	if err != nil {
		return nil, fmt.Errorf("m2-g1 open SharedDB: %w", err)
	}

	walDir := filepath.Join(rootDir, "wal")
	walStore, err := safekeeper.OpenGroupWALStore(walDir, safekeeper.DiskWALOptions{
		DisableSync: !fsync,
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("m2-g1 open GroupWALStore: %w", err)
	}

	tr, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		_ = walStore.Close()
		_ = db.Close()
		return nil, fmt.Errorf("m2-g1 start TCPTransport: %w", err)
	}

	workers := runtime.NumCPU()
	if workers < 4 {
		workers = 4
	}
	if workers > 16 {
		workers = 16
	}
	eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
		LocalNodeID:  1,
		Workers:      workers,
		TickInterval: 10 * time.Millisecond,
		WALStore:     walStore,
		Transport:    tr,
	})
	if err != nil {
		_ = tr.Close()
		_ = walStore.Close()
		_ = db.Close()
		return nil, fmt.Errorf("m2-g1 start safekeeper.Engine: %w", err)
	}

	return &m2SplitRegistry{
		db:       db,
		walStore: walStore,
		engine:   eng,
		tr:       tr,
		applyFn:  M2KVApplyFuncFactory(db),
		nodeID:   1,
		byID:     make(map[rangedir.RangeID]*virtuallog.PartitionHost),
		byPart:   make(map[string]*virtuallog.PartitionHost),
	}, nil
}

func (r *m2SplitRegistry) mountRange(ctx context.Context, desc rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	r.mu.Lock()
	if existing, ok := r.byID[desc.RangeID]; ok {
		r.mu.Unlock()
		return existing, nil
	}
	r.mu.Unlock()

	partID := desc.PartitionID()
	sk, err := r.engine.OpenLoglet(ctx, safekeeper.Config{
		PartitionID:           partID,
		Epoch:                 max(uint64(1), desc.ConsensusEpoch),
		NodeIDs:               []uint64{r.nodeID},
		LocalNodeID:           r.nodeID,
		InitialCampaignNodeID: r.nodeID,
		TickInterval:          10 * time.Millisecond,
		ElectionTick:          5,
		HeartbeatTick:         1,
		Transport:             r.tr,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g1 OpenLoglet(%s): %w", partID, err)
	}
	if _, err := sk.WaitLeader(ctx); err != nil {
		_ = sk.Close()
		return nil, fmt.Errorf("m2-g1 WaitLeader(%s): %w", partID, err)
	}

	bounds := replication.RangeBounds{
		StartKey: append([]byte(nil), desc.StartKey...),
		EndKey:   append([]byte(nil), desc.EndKey...),
	}
	h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                "m2-g1-owner",
		SharedDB:               r.db,
		RangeBounds:            &bounds,
		RangeEpoch:             desc.RangeEpoch,
		Loglet:                 sk,
		ApplyFunc:              r.applyFn,
		CanBatchApply:          M2CanBatchKV,
		ExtractRoutingKey:      m2ExtractRoutingKey,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		_ = sk.Close()
		return nil, fmt.Errorf("m2-g1 OpenPartitionHost(%s): %w", partID, err)
	}

	r.mu.Lock()
	if existing, ok := r.byID[desc.RangeID]; ok {
		r.mu.Unlock()
		_ = h.Close()
		return existing, nil
	}
	r.byID[desc.RangeID] = h
	r.byPart[partID] = h
	r.mu.Unlock()
	return h, nil
}

func (r *m2SplitRegistry) Host(id rangedir.RangeID) *virtuallog.PartitionHost {
	r.mu.RLock()
	h := r.byID[id]
	r.mu.RUnlock()
	return h
}

func (r *m2SplitRegistry) BootSplitRight(ctx context.Context, _, right rangedir.RangeDescriptor) (*virtuallog.PartitionHost, error) {
	return r.mountRange(ctx, right)
}

func (r *m2SplitRegistry) RetireMergedRight(_ context.Context, rightID rangedir.RangeID, _ rangedir.RangeDescriptor) error {
	r.mu.Lock()
	h := r.byID[rightID]
	delete(r.byID, rightID)
	delete(r.byPart, rightID.PartitionID())
	r.mu.Unlock()
	if h != nil {
		return h.Close()
	}
	return nil
}

// gateway.HostProvider implementation (single-node SharedDB provider for RangeRouter).
func (r *m2SplitRegistry) NodeID() string                                    { return "node-1" }
func (r *m2SplitRegistry) RaftNodeID() uint64                                { return r.nodeID }
func (r *m2SplitRegistry) DefaultPartitionID() string                        { return rangedir.RangeID(1).PartitionID() }
func (r *m2SplitRegistry) CollectionManager() *collections.CollectionManager { return nil }
func (r *m2SplitRegistry) CollectionBackend() *backenddb.DB                  { return nil }
func (r *m2SplitRegistry) LocalSQLDB() *stdsql.DB                            { return nil }
func (r *m2SplitRegistry) ForwardHTTPClient() *http.Client                   { return http.DefaultClient }
func (r *m2SplitRegistry) SelfHTTPURL() string                               { return "" }
func (r *m2SplitRegistry) RecordWrite(string)                                {}
func (r *m2SplitRegistry) IsClosed() bool                                    { return r.closed.Load() }
func (r *m2SplitRegistry) ResolveLeaderHint(context.Context, string, string) (string, bool) {
	return "", false
}
func (r *m2SplitRegistry) PrimaryCandidates(context.Context, string, bool) ([]string, error) {
	return nil, virtuallog.ErrNotLeader
}
func (r *m2SplitRegistry) LocalHost(partitionID string) *virtuallog.PartitionHost {
	r.mu.RLock()
	h := r.byPart[partitionID]
	r.mu.RUnlock()
	return h
}

func (r *m2SplitRegistry) Close() {
	r.closed.Store(true)
	r.mu.Lock()
	hosts := make([]*virtuallog.PartitionHost, 0, len(r.byID))
	for id, h := range r.byID {
		hosts = append(hosts, h)
		delete(r.byID, id)
	}
	r.byPart = make(map[string]*virtuallog.PartitionHost)
	r.mu.Unlock()
	for _, h := range hosts {
		_ = h.Close()
	}
	_ = r.engine.Close()
	_ = r.tr.Close()
	_ = r.walStore.Close()
	_ = r.db.Close()
}

// RunM2SplitLatencyCell executes Gate M2-G1: seeds a range up to DatasetBytes
// (128 MiB at full scale), drives continuous foreground writes through
// RangeRouter (RangeCache + ProposeWithRangeCheck + 1-hop epoch healing),
// executes cascading 1->32 online SplitBarrier cuts + concurrent AdminMerge
// operations, verifies keyspace contiguity after every transition, reads back
// 100% of acknowledged keys, and checks Porcupine linearizability.
func RunM2SplitLatencyCell(ctx context.Context, cfg M2Config) (*M2SplitLatencyResult, error) {
	if err := validateM2ConfigForCell(cfg, "M2-G1"); err != nil {
		return nil, err
	}
	concurrency, _, datasetBytes, _, _, _ := m2ScaleDefaults(cfg)

	workDir, cleanup, err := m2WorkDir(cfg, "m2-g1-*")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	reg, err := newM2SplitRegistry(ctx, workDir, cfg.FSync)
	if err != nil {
		return nil, err
	}
	defer reg.Close()

	// Seed the SharedDB keyspace across [k/00000000, k/<keySpaceMax>) to match
	// DatasetBytes (e.g. 128 MiB -> ~102,400 keys x 1,280 B) without modulo
	// key wrapping when DatasetBytes produces > 1,000,000 keys.
	const seedValSize = 1280
	numSeedKeys, keySpaceMax, stride, err := m2SplitKeySpace(datasetBytes, seedValSize)
	if err != nil {
		return nil, fmt.Errorf("m2-g1 keyspace: %w", err)
	}
	seedVal := bytes.Repeat([]byte("s"), seedValSize)
	batch := reg.db.NewBatch()
	for i := 0; i < numSeedKeys; i++ {
		k := []byte(fmt.Sprintf("k/%08d/seed", i*stride))
		if err := batch.Set(k, seedVal); err != nil {
			_ = batch.Close()
			return nil, fmt.Errorf("m2-g1 seed Set: %w", err)
		}
		if (i+1)%2048 == 0 {
			if err := batch.Write(); err != nil {
				_ = batch.Close()
				return nil, fmt.Errorf("m2-g1 seed Write: %w", err)
			}
			_ = batch.Close()
			batch = reg.db.NewBatch()
		}
	}
	if err := batch.Write(); err != nil {
		_ = batch.Close()
		return nil, fmt.Errorf("m2-g1 seed final Write: %w", err)
	}
	_ = batch.Close()

	store := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(store)
	if err != nil {
		return nil, fmt.Errorf("m2-g1 NewDirectory: %w", err)
	}
	initialDesc := rangedir.RangeDescriptor{
		RangeID:           1,
		StartKey:          nil,
		EndKey:            nil,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1},
		LeaseholderNodeID: 1,
	}
	if _, _, err := dir.BootstrapInitialRange(ctx, initialDesc); err != nil {
		return nil, fmt.Errorf("m2-g1 BootstrapInitialRange: %w", err)
	}
	if _, err := reg.mountRange(ctx, initialDesc); err != nil {
		return nil, err
	}

	cache := rangedir.NewRangeCache(dir)
	if err := cache.Refresh(ctx); err != nil {
		return nil, fmt.Errorf("m2-g1 RangeCache.Refresh: %w", err)
	}
	coord, err := rangedir.NewSplitCoordinator(rangedir.SplitCoordinatorConfig{
		Directory: dir,
		Cache:     cache,
		Registry:  reg,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g1 NewSplitCoordinator: %w", err)
	}
	router, err := gateway.NewRangeRouter(gateway.RangeRouterConfig{
		Cache:           cache,
		Provider:        reg,
		MaxEpochRetries: 32,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g1 NewRangeRouter: %w", err)
	}

	var (
		splitGen       atomic.Uint64
		mergeGen       atomic.Uint64
		stopWriters    atomic.Bool
		totalWrites    atomic.Int64
		succeededCount atomic.Int64
		failedCount    atomic.Int64
		ackMu          sync.Mutex
		acked          = make(map[string]string, 4096)
		latMu          sync.Mutex
		allLats        = make([]time.Duration, 0, 4096)
		pauseLats      = make([]time.Duration, 0, 1024)
		mergePauseLats = make([]time.Duration, 0, 256)
		windowCommitTS = make(map[uint64][]int64)
		hist           = NewHistoryRecorder(8192)
		wg             sync.WaitGroup
	)

	startWall := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localLats := make([]time.Duration, 0, 512)
			localPause := make([]time.Duration, 0, 128)
			localMergePause := make([]time.Duration, 0, 64)
			localWin := make(map[uint64][]int64)
			localAck := make(map[string]string, 512)
			localOps := make([]OpRecord, 0, 512)
			seq := 0
			for !stopWriters.Load() && ctx.Err() == nil {
				seq++
				// Spread keys uniformly across [0, keySpaceMax) so every split
				// and merge boundary intercepts live foreground traffic.
				bucket := ((workerID * 31337) + (seq * 7919)) % keySpaceMax
				key := fmt.Sprintf("k/%08d/w%02d-%06d", bucket, workerID, seq)
				val := fmt.Sprintf("v-%02d-%06d", workerID, seq)
				idem := fmt.Sprintf("m2g1-%d-%d", workerID, seq)
				payload := M2EncodeKVPut(key, []byte(val))

				t0 := time.Now()
				g0 := splitGen.Load()
				m0 := mergeGen.Load()
				var werr error
				// Retry transient split/merge transition errors (e.g.
				// ErrRangeRetired / ErrEpochSealed while FreezeForMerge seals
				// R_right and R_left commits MergeBarrier, or ErrClosed /
				// ErrNotLeader during host retirement/boot).
				for attempt := 0; attempt < 64; attempt++ {
					_, _, werr = router.SubmitKey(ctx, []byte(key), idem, payload)
					if werr == nil {
						break
					}
					if errors.Is(werr, virtuallog.ErrClosed) ||
						errors.Is(werr, virtuallog.ErrNotLeader) ||
						errors.Is(werr, virtuallog.ErrReadOnlyReplica) ||
						errors.Is(werr, virtuallog.ErrRangeRetired) ||
						errors.Is(werr, virtuallog.ErrEpochSealed) ||
						errors.Is(werr, virtuallog.ErrFenced) ||
						errors.Is(werr, rangedir.ErrRangeNotFound) {
						_ = cache.Refresh(ctx)
						time.Sleep(150 * time.Microsecond)
						continue
					}
					break
				}
				g1 := splitGen.Load()
				m1 := mergeGen.Load()
				t1 := time.Now()
				dur := t1.Sub(t0)

				totalWrites.Add(1)
				if werr == nil {
					succeededCount.Add(1)
					localLats = append(localLats, dur)
					localAck[key] = val
					if m2WriteOverlapsSplit(g0, g1) {
						localPause = append(localPause, dur)
						wid := m2SplitWindowID(g0, g1)
						localWin[wid] = append(localWin[wid], t1.UnixNano())
					}
					if m2WriteOverlapsSplit(m0, m1) {
						localMergePause = append(localMergePause, dur)
					}
					localOps = append(localOps, OpRecord{
						ClientID:  workerID + 1,
						Partition: 1,
						Key:       key,
						Kind:      OpPut,
						InVal:     val,
						StartNS:   t0.UnixNano(),
						EndNS:     t1.UnixNano(),
						Outcome:   OutcomeOK,
					})
				} else {
					failedCount.Add(1)
					localOps = append(localOps, OpRecord{
						ClientID:  workerID + 1,
						Partition: 1,
						Key:       key,
						Kind:      OpPut,
						InVal:     val,
						StartNS:   t0.UnixNano(),
						EndNS:     t1.UnixNano(),
						Outcome:   OutcomeAmbiguous,
					})
				}
			}

			latMu.Lock()
			allLats = append(allLats, localLats...)
			pauseLats = append(pauseLats, localPause...)
			mergePauseLats = append(mergePauseLats, localMergePause...)
			for wid, ts := range localWin {
				windowCommitTS[wid] = append(windowCommitTS[wid], ts...)
			}
			latMu.Unlock()

			ackMu.Lock()
			for k, v := range localAck {
				acked[k] = v
			}
			ackMu.Unlock()

			for _, rec := range localOps {
				hist.Record(rec)
			}
		}(w)
	}

	// Let foreground writers warm up before triggering splits.
	time.Sleep(40 * time.Millisecond)

	type keySpan struct {
		rangeID rangedir.RangeID
		lo      int
		hi      int
	}
	spans := []keySpan{{rangeID: 1, lo: 0, hi: keySpaceMax}}
	var (
		applyLats        = make([]time.Duration, 0, 32)
		adminSplitLats   = make([]time.Duration, 0, 32)
		splitsExecuted   int
		mergesExecuted   int
		peakRanges       = 1
		contiguityChecks int
		contiguityErrors int
	)

	checkContiguity := func() {
		contiguityChecks++
		descs, _, serr := dir.Snapshot(ctx)
		if serr != nil || VerifyRangeContiguity(descs) != nil {
			contiguityErrors++
		}
		if len(descs) > peakRanges {
			peakRanges = len(descs)
		}
	}

	// Cascading 1 -> 32 online splits (31 SplitBarrier cuts bisecting the
	// keyspace across 5 binary waves while foreground writers hammer every range).
	interSplitPause := 3 * time.Millisecond
	if cfg.Scale == ScaleFull {
		interSplitPause = 10 * time.Millisecond
	}
	for len(spans) < 32 {
		// Pick the widest span to bisect next.
		bestIdx := 0
		for i := 1; i < len(spans); i++ {
			if (spans[i].hi - spans[i].lo) > (spans[bestIdx].hi - spans[bestIdx].lo) {
				bestIdx = i
			}
		}
		sp := spans[bestIdx]
		mid := (sp.lo + sp.hi) / 2
		splitKey := []byte(fmt.Sprintf("k/%08d", mid))

		splitGen.Add(1) // odd = active SplitBarrier window
		st0 := time.Now()
		out, serr := coord.AdminSplit(ctx, sp.rangeID, splitKey)
		stDur := time.Since(st0)
		splitGen.Add(1) // even = split completed

		if serr != nil {
			stopWriters.Store(true)
			wg.Wait()
			return nil, fmt.Errorf("m2-g1 AdminSplit(parent=%d key=%s): %w", sp.rangeID, string(splitKey), serr)
		}
		splitsExecuted++
		applyLats = append(applyLats, out.ApplyDuration)
		adminSplitLats = append(adminSplitLats, stDur)

		// Replace spans[bestIdx] with left and right children.
		leftSpan := keySpan{rangeID: out.Left.RangeID, lo: sp.lo, hi: mid}
		rightSpan := keySpan{rangeID: out.Right.RangeID, lo: mid, hi: sp.hi}
		nextSpans := make([]keySpan, 0, len(spans)+1)
		nextSpans = append(nextSpans, spans[:bestIdx]...)
		nextSpans = append(nextSpans, leftSpan, rightSpan)
		nextSpans = append(nextSpans, spans[bestIdx+1:]...)
		spans = nextSpans

		checkContiguity()
		time.Sleep(interSplitPause)
	}

	// Execute 4 online adjacent AdminMerge operations (32 -> 28 ranges) while
	// foreground writers continue hammering both merged halves!
	for m := 0; m < 4 && len(spans) >= 2; m++ {
		idx := (m * 3) % (len(spans) - 1)
		left := spans[idx]
		right := spans[idx+1]

		mergeGen.Add(1)
		_, merr := coord.AdminMerge(ctx, left.rangeID, right.rangeID)
		mergeGen.Add(1)
		if merr != nil {
			stopWriters.Store(true)
			wg.Wait()
			return nil, fmt.Errorf("m2-g1 AdminMerge(left=%d right=%d): %w", left.rangeID, right.rangeID, merr)
		}
		mergesExecuted++
		mergedSpan := keySpan{rangeID: left.rangeID, lo: left.lo, hi: right.hi}
		nextSpans := make([]keySpan, 0, len(spans)-1)
		nextSpans = append(nextSpans, spans[:idx]...)
		nextSpans = append(nextSpans, mergedSpan)
		nextSpans = append(nextSpans, spans[idx+2:]...)
		spans = nextSpans

		checkContiguity()
		time.Sleep(interSplitPause)
	}

	// Brief post-merge foreground traffic before stopping writers.
	time.Sleep(30 * time.Millisecond)
	stopWriters.Store(true)
	wg.Wait()
	elapsedSec := time.Since(startWall).Seconds()
	if elapsedSec <= 0 {
		elapsedSec = 1e-6
	}

	finalDescs, _, err := dir.Snapshot(ctx)
	if err != nil {
		return nil, fmt.Errorf("m2-g1 final Snapshot: %w", err)
	}
	checkContiguity()

	// 100% readback verification of EVERY single acknowledged key directly from
	// SharedDB (zero stride sampling!) + Porcupine linearizability check.
	lostWrites := verifyAllM1AcknowledgedKeys(ctx, acked, 16, concurrency+10, hist, func(_ context.Context, key string) (string, bool, error) {
		val, gerr := reg.db.Get([]byte(key))
		if gerr != nil {
			return "", false, gerr
		}
		if val == nil {
			return "", false, nil
		}
		return string(val), true, nil
	})

	linRes := VerifyLinearizabilityWithOptions(hist.Snapshot(), VerifyOptions{
		Timeout: 30 * time.Second,
		Label:   "m2-g1-splits-merges",
	})

	writeLat := ComputeM1LatencySummary(allLats)
	pauseLat := ComputeM1LatencySummary(pauseLats)
	mergePauseLat := ComputeM1LatencySummary(mergePauseLats)
	applyLat := ComputeM1LatencySummary(applyLats)
	adminLat := ComputeM1LatencySummary(adminSplitLats)
	maxGap := m2MaxCommitGapWithinWindows(windowCommitTS)

	res := &M2SplitLatencyResult{
		DatasetBytes:             int64(numSeedKeys) * seedValSize,
		SeededKeys:               numSeedKeys,
		Concurrency:              concurrency,
		SplitsExecuted:           splitsExecuted,
		MergesExecuted:           mergesExecuted,
		PeakRanges:               peakRanges,
		FinalRanges:              len(finalDescs),
		TotalWrites:              totalWrites.Load(),
		SucceededWrites:          succeededCount.Load(),
		FailedWrites:             failedCount.Load(),
		LostWrites:               lostWrites,
		WriteOpsPerSec:           float64(succeededCount.Load()) / elapsedSec,
		WriteLatency:             writeLat,
		SplitPauseLatency:        pauseLat,
		MergePauseLatency:        mergePauseLat,
		SplitBarrierApplyLatency: applyLat,
		AdminSplitLatency:        adminLat,
		MaxCommitGapMS:           maxGap,
		ContiguityChecks:         contiguityChecks,
		ContiguityErrors:         contiguityErrors,
		Linearizability:          linRes,
		TelemetryValid:           succeededCount.Load() > 0 && pauseLat.Count > 0 && applyLat.Count > 0,
	}
	res.GatePassed = res.TelemetryValid &&
		res.SplitPauseLatency.P99MS < m2Gate1MaxP99SplitPauseMS &&
		res.LostWrites == 0 &&
		res.FailedWrites == 0 &&
		res.ContiguityErrors == 0 &&
		res.SplitsExecuted >= 31 &&
		res.MergesExecuted >= 1 &&
		res.Linearizability.Passed &&
		res.Linearizability.PorcupineStatus == "ok"
	return res, nil
}

// -----------------------------------------------------------------------------
// Gate M2-G2: 2,000-Range SharedDB Density (<= 512 MiB Incremental RSS, <128 FDs)
// -----------------------------------------------------------------------------

func makeM2ContiguousDescriptors(count int, voters []uint64) []rangedir.RangeDescriptor {
	descs := make([]rangedir.RangeDescriptor, count)
	for i := 0; i < count; i++ {
		var start, end []byte
		if i > 0 {
			start = []byte(fmt.Sprintf("r/%06d/", i))
		}
		if i < count-1 {
			end = []byte(fmt.Sprintf("r/%06d/", i+1))
		}
		v := make([]uint64, len(voters))
		copy(v, voters)
		leaseholder := uint64(1)
		if len(v) > 0 {
			leaseholder = v[i%len(v)]
		}
		descs[i] = rangedir.RangeDescriptor{
			RangeID:           rangedir.RangeID(i + 1),
			StartKey:          start,
			EndKey:            end,
			RangeEpoch:        1,
			ConsensusEpoch:    1,
			Voters:            v,
			LeaseholderNodeID: leaseholder,
		}
	}
	return descs
}

// RunM2Density2kCell executes Gate M2-G2: mounts TargetRanges (2,000 at full
// scale) contiguous ranges on ONE SharedDB + ONE safekeeper.Engine + ONE
// GroupWALStore, verifies keyspace contiguity, runs active write+readback and
// RangeCache.Lookup probes, and asserts real OS incremental RSS <= 512 MiB and
// open FDs < 128.
func RunM2Density2kCell(ctx context.Context, cfg M2Config) (*M2Density2kResult, error) {
	if err := validateM2ConfigForCell(cfg, "M2-G2"); err != nil {
		return nil, err
	}
	_, _, _, targetRanges, _, _ := m2ScaleDefaults(cfg)

	workDir, cleanup, err := m2WorkDir(cfg, "m2-g2-*")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	descs := makeM2ContiguousDescriptors(targetRanges, []uint64{1})
	contiguityOK := VerifyRangeContiguity(descs) == nil
	if !contiguityOK {
		return nil, fmt.Errorf("m2-g2: generated descriptors failed contiguity check")
	}

	runtime.GC()
	debug.FreeOSMemory()
	var baseTel ClusterTelemetry
	CollectProcessTelemetry(&baseTel)
	baseFDs := m2ReadOpenFDs()

	workers := runtime.NumCPU()
	if workers < 4 {
		workers = 4
	}
	if workers > 16 {
		workers = 16
	}
	rm, err := node.NewRangeManager(ctx, node.RangeManagerConfig{
		NodeID:           1,
		OwnerID:          "m2-g2-density",
		DataDir:          workDir,
		RaftAddr:         "127.0.0.1:0",
		P2PStreamAddr:    "127.0.0.1:0",
		EngineWorkers:    workers,
		TickInterval:     25 * time.Millisecond,
		ElectionTick:     5,
		HeartbeatTick:    1,
		WALOptions:       safekeeper.DiskWALOptions{DisableSync: !cfg.FSync},
		ApplyFuncFactory: M2KVApplyFuncFactory,
		CanBatchApply:    M2CanBatchKV,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g2 NewRangeManager: %w", err)
	}
	defer func() { _ = rm.Close() }()

	mountStart := time.Now()
	var (
		nextIdx  atomic.Int64
		mountErr atomic.Value
		wg       sync.WaitGroup
	)
	mountWorkers := 8
	if mountWorkers > targetRanges {
		mountWorkers = targetRanges
	}
	for w := 0; w < mountWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(descs) || mountErr.Load() != nil {
					return
				}
				if _, merr := rm.MountRange(ctx, node.MountRangeConfig{
					Descriptor: descs[idx],
					Role:       virtuallog.RolePrimary,
				}); merr != nil {
					mountErr.CompareAndSwap(nil, fmt.Errorf("mount range %d: %w", descs[idx].RangeID, merr))
					return
				}
			}
		}()
	}
	wg.Wait()
	if v := mountErr.Load(); v != nil {
		return nil, v.(error)
	}
	mountDur := time.Since(mountStart)

	// Populate RangeCache with all mounted descriptors and benchmark lock-free Lookup.
	cache := rangedir.NewRangeCache(nil)
	if err := cache.ReplaceAll(descs); err != nil {
		return nil, fmt.Errorf("m2-g2 RangeCache.ReplaceAll: %w", err)
	}
	const lookupProbes = 50_000
	probeKeys := make([][]byte, 256)
	for i := range probeKeys {
		rIdx := (i * targetRanges) / len(probeKeys)
		probeKeys[i] = []byte(fmt.Sprintf("r/%06d/probe-%03d", rIdx, i))
	}
	lkStart := time.Now()
	for i := 0; i < lookupProbes; i++ {
		d, ok := cache.Lookup(probeKeys[i&255])
		if !ok || !d.RangeID.Valid() {
			return nil, fmt.Errorf("m2-g2 RangeCache.Lookup miss on %q", string(probeKeys[i&255]))
		}
	}
	lookupNS := float64(time.Since(lkStart).Nanoseconds()) / float64(lookupProbes)

	// Execute active writes across a broad sample of mounted ranges + 100% readback.
	probeRangeCount := min(targetRanges, 256)
	var (
		writeOps    atomic.Int64
		writeErrors atomic.Int64
		wStart      = time.Now()
		ackMu       sync.Mutex
		acked       = make(map[string]string, probeRangeCount)
		pwg         sync.WaitGroup
	)
	var probeIdx atomic.Int64
	for w := 0; w < 8; w++ {
		pwg.Add(1)
		go func() {
			defer pwg.Done()
			for {
				p := int(probeIdx.Add(1) - 1)
				if p >= probeRangeCount {
					return
				}
				rIdx := (p * targetRanges) / probeRangeCount
				desc := descs[rIdx]
				h := rm.Host(desc.RangeID)
				if h == nil {
					writeErrors.Add(1)
					continue
				}
				var key string
				if rIdx == 0 {
					key = fmt.Sprintf("a/density-%06d", p)
				} else {
					key = fmt.Sprintf("r/%06d/k-%06d", rIdx, p)
				}
				val := fmt.Sprintf("density-val-%06d", p)
				payload := M2EncodeKVPut(key, []byte(val))
				_, err := h.ProposeWithRangeCheck(ctx, desc.RangeEpoch, []byte(key), fmt.Sprintf("d-%d", p), payload, nil)
				if err != nil {
					writeErrors.Add(1)
					continue
				}
				writeOps.Add(1)
				ackMu.Lock()
				acked[key] = val
				ackMu.Unlock()
			}
		}()
	}
	pwg.Wait()
	wElapsed := time.Since(wStart).Seconds()
	if wElapsed <= 0 {
		wElapsed = 1e-6
	}

	lost := verifyAllM1AcknowledgedKeys(ctx, acked, 16, 100, nil, func(_ context.Context, key string) (string, bool, error) {
		raw, gerr := rm.DB().Get([]byte(key))
		if gerr != nil {
			return "", false, gerr
		}
		if raw == nil {
			return "", false, nil
		}
		return string(raw), true, nil
	})
	if lost > 0 {
		writeErrors.Add(lost)
	}

	runtime.GC()
	debug.FreeOSMemory()
	var afterTel ClusterTelemetry
	CollectProcessTelemetry(&afterTel)
	afterFDs := m2ReadOpenFDs()

	var incRSS uint64
	if afterTel.RSSBytes > baseTel.RSSBytes {
		incRSS = afterTel.RSSBytes - baseTel.RSSBytes
	}
	var incHeap uint64
	if afterTel.HeapAllocBytes > baseTel.HeapAllocBytes {
		incHeap = afterTel.HeapAllocBytes - baseTel.HeapAllocBytes
	}
	if incHeap > incRSS {
		incRSS = incHeap
	}
	incRSSMiB := float64(incRSS) / (1024.0 * 1024.0)

	res := &M2Density2kResult{
		TargetRanges:        targetRanges,
		MountedRanges:       rm.RangeCount(),
		ContiguityOK:        contiguityOK,
		MountDurationMS:     float64(mountDur) / float64(time.Millisecond),
		BaselineRSSBytes:    baseTel.RSSBytes,
		FinalRSSBytes:       afterTel.RSSBytes,
		IncrementalRSSBytes: incRSS,
		IncrementalRSSMiB:   incRSSMiB,
		HeapAllocBytes:      afterTel.HeapAllocBytes,
		BaselineOpenFDs:     baseFDs,
		FinalOpenFDs:        afterFDs,
		DeltaOpenFDs:        afterFDs - baseFDs,
		Goroutines:          afterTel.Goroutines,
		WriteOps:            writeOps.Load(),
		WriteErrors:         writeErrors.Load(),
		WriteOpsPerSec:      float64(writeOps.Load()) / wElapsed,
		RangeCacheLookupNS:  lookupNS,
		TelemetryValid:      rm.RangeCount() == targetRanges && afterFDs >= 0 && afterTel.RSSBytes > 0,
	}
	res.GatePassed = res.TelemetryValid &&
		res.ContiguityOK &&
		res.WriteErrors == 0 &&
		res.IncrementalRSSMiB <= m2Gate2MaxIncrementalRSSMiB &&
		res.FinalOpenFDs < m2Gate2MaxOpenFDs
	return res, nil
}

// -----------------------------------------------------------------------------
// Gate M2-G3: Horizontal 3-Host Sharded Throughput (24 Ranges = 8/Host vs 1)
// -----------------------------------------------------------------------------

// RunM2HorizontalScaleCell executes Gate M2-G3 in either remote 3-host bare-metal
// mode (when cfg.Remote != nil) or local 3-RangeManager loopback mode.
func RunM2HorizontalScaleCell(ctx context.Context, cfg M2Config) (*M2HorizontalScaleResult, error) {
	if err := validateM2ConfigForCell(cfg, "M2-G3"); err != nil {
		return nil, err
	}
	if cfg.Remote != nil {
		return runM2HorizontalScaleRemote(ctx, cfg)
	}
	return runM2HorizontalScaleLocal(ctx, cfg)
}

func runM2HorizontalScaleLocal(ctx context.Context, cfg M2Config) (*M2HorizontalScaleResult, error) {
	concurrency, dur, _, _, scaleRanges, _ := m2ScaleDefaults(cfg)
	if scaleRanges < 3 || scaleRanges%3 != 0 {
		scaleRanges = ((scaleRanges + 2) / 3) * 3
	}

	workDir, cleanup, err := m2WorkDir(cfg, "m2-g3-*")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	start3NodeManagers := func(tag string) ([]*node.RangeManager, error) {
		rms := make([]*node.RangeManager, 3)
		for i := 0; i < 3; i++ {
			rm, merr := node.NewRangeManager(ctx, node.RangeManagerConfig{
				NodeID:           uint64(i + 1),
				OwnerID:          fmt.Sprintf("m2-g3-%s-node-%d", tag, i+1),
				DataDir:          filepath.Join(workDir, fmt.Sprintf("%s-n%d", tag, i+1)),
				RaftAddr:         "127.0.0.1:0",
				P2PStreamAddr:    "127.0.0.1:0",
				EngineWorkers:    4,
				TickInterval:     15 * time.Millisecond,
				ElectionTick:     20,
				HeartbeatTick:    1,
				PollInterval:     10 * time.Millisecond,
				WALOptions:       safekeeper.DiskWALOptions{DisableSync: !cfg.FSync},
				ApplyFuncFactory: M2KVApplyFuncFactory,
				CanBatchApply:    M2CanBatchKV,
			})
			if merr != nil {
				for j := 0; j < i; j++ {
					_ = rms[j].Close()
				}
				return nil, fmt.Errorf("m2-g3 NewRangeManager %s node %d: %w", tag, i+1, merr)
			}
			rms[i] = rm
		}
		for i, rm := range rms {
			for j, peer := range rms {
				if i != j {
					rm.SetPeerAddr(uint64(j+1), peer.RaftAddr(), peer.StreamAddr())
				}
			}
		}
		return rms, nil
	}

	// Phase 1: Single-primary unsharded 3-voter partition baseline (RangeID = 9001, primary on Node 1).
	unshardedRMs, err := start3NodeManagers("unsharded")
	if err != nil {
		return nil, err
	}
	unshardedDesc := rangedir.RangeDescriptor{
		RangeID:           9001,
		StartKey:          nil,
		EndKey:            nil,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
	}
	if err := mountRangeBalanced3Node(ctx, unshardedRMs, unshardedDesc, 1); err != nil {
		for _, rm := range unshardedRMs {
			_ = rm.Close()
		}
		return nil, fmt.Errorf("m2-g3 mount unsharded baseline: %w", err)
	}

	unshardedHost := unshardedRMs[0].Host(unshardedDesc.RangeID)
	unshardedOps, unshardedErrs, unshardedLats, unshardedAcked, unshardedElapsed := runM2LocalWriteWindow(
		ctx, concurrency, dur,
		func(workerID, seq int) (string, string, *virtuallog.PartitionHost, uint64, func()) {
			key := fmt.Sprintf("u/w%02d-%07d", workerID, seq)
			val := fmt.Sprintf("uv-%02d-%07d", workerID, seq)
			return key, val, unshardedHost, unshardedDesc.RangeEpoch, nil
		},
	)
	unshardedLost := verifyAllM1AcknowledgedKeys(ctx, unshardedAcked, 16, 10, nil, func(_ context.Context, key string) (string, bool, error) {
		raw, gerr := unshardedRMs[0].DB().Get([]byte(key))
		if gerr != nil || raw == nil {
			return "", false, gerr
		}
		return string(raw), true, nil
	})
	for _, rm := range unshardedRMs {
		_ = rm.Close()
	}

	// Phase 2: Sharded R contiguous 3-voter ranges with R/3 primaries strictly balanced per node!
	rms, err := start3NodeManagers("sharded")
	if err != nil {
		return nil, err
	}
	defer func() {
		for _, rm := range rms {
			if rm != nil {
				_ = rm.Close()
			}
		}
	}()

	// Phase 2: Sharded R contiguous 3-voter ranges with R/3 primaries strictly balanced per node!
	descs := makeM2ContiguousDescriptors(scaleRanges, []uint64{1, 2, 3})
	if err := VerifyRangeContiguity(descs); err != nil {
		return nil, fmt.Errorf("m2-g3 sharded contiguity: %w", err)
	}
	perHostPrimaries := []int{0, 0, 0}
	primaryHosts := make([]*virtuallog.PartitionHost, scaleRanges)
	primaryNodeIdx := make([]int, scaleRanges)
	for i, desc := range descs {
		targetNode := uint64((i % 3) + 1)
		if err := mountRangeBalanced3Node(ctx, rms, desc, targetNode); err != nil {
			return nil, fmt.Errorf("m2-g3 mount range %d (primary node %d): %w", desc.RangeID, targetNode, err)
		}
		perHostPrimaries[targetNode-1]++
		primaryHosts[i] = rms[targetNode-1].Host(desc.RangeID)
		primaryNodeIdx[i] = int(targetNode - 1)
	}

	cache := rangedir.NewRangeCache(nil)
	if err := cache.ReplaceAll(descs); err != nil {
		return nil, fmt.Errorf("m2-g3 RangeCache.ReplaceAll: %w", err)
	}

	perHostCounts := make([]atomic.Int64, 3)
	shardedOps, shardedErrs, shardedLats, shardedAcked, shardedElapsed := runM2LocalWriteWindow(
		ctx, concurrency, dur,
		func(workerID, seq int) (string, string, *virtuallog.PartitionHost, uint64, func()) {
			rIdx := (workerID + seq) % scaleRanges
			var key string
			if rIdx == 0 {
				key = fmt.Sprintf("a/w%02d-%07d", workerID, seq)
			} else {
				key = fmt.Sprintf("r/%06d/w%02d-%07d", rIdx, workerID, seq)
			}
			d, ok := cache.Lookup([]byte(key))
			if !ok {
				return key, "", nil, 0, nil
			}
			idx := int(d.RangeID - 1)
			hostIdx := primaryNodeIdx[idx]
			return key, fmt.Sprintf("sv-%02d-%07d", workerID, seq), primaryHosts[idx], d.RangeEpoch, func() {
				perHostCounts[hostIdx].Add(1)
			}
		},
	)

	// 100% readback verification across the owning primary SharedDB for every acknowledged key!
	shardedLost := verifyAllM1AcknowledgedKeys(ctx, shardedAcked, 16, 100, nil, func(_ context.Context, key string) (string, bool, error) {
		d, ok := cache.Lookup([]byte(key))
		if !ok {
			return "", false, fmt.Errorf("cache miss on %q", key)
		}
		nodeIdx := primaryNodeIdx[int(d.RangeID-1)]
		raw, gerr := rms[nodeIdx].DB().Get([]byte(key))
		if gerr != nil || raw == nil {
			return "", false, gerr
		}
		return string(raw), true, nil
	})

	unshardedRate := float64(unshardedOps) / unshardedElapsed
	shardedRate := float64(shardedOps) / shardedElapsed
	scaleFactor := 0.0
	if unshardedRate > 0 {
		scaleFactor = shardedRate / unshardedRate
	}
	perHostRates := []float64{
		float64(perHostCounts[0].Load()) / shardedElapsed,
		float64(perHostCounts[1].Load()) / shardedElapsed,
		float64(perHostCounts[2].Load()) / shardedElapsed,
	}

	res := &M2HorizontalScaleResult{
		Concurrency:             concurrency,
		ShardedRanges:           scaleRanges,
		PerHostPrimaries:        perHostPrimaries,
		PerHostWriteOpsPerSec:   perHostRates,
		UnshardedWrites:         unshardedOps,
		UnshardedErrors:         unshardedErrs,
		UnshardedWriteOpsPerSec: unshardedRate,
		UnshardedWriteLatency:   ComputeM1LatencySummary(unshardedLats),
		ShardedWrites:           shardedOps,
		ShardedErrors:           shardedErrs,
		ShardedWriteOpsPerSec:   shardedRate,
		ShardedWriteLatency:     ComputeM1LatencySummary(shardedLats),
		LostWrites:              unshardedLost + shardedLost,
		ScaleFactor:             scaleFactor,
		TelemetryValid:          unshardedOps > 0 && shardedOps > 0,
	}
	// In local loopback smoke mode all 3 RangeManagers share 1 CPU, whereas on
	// 3 bare-metal hosts Gate M2-G3 requires >= 2.2x; still enforce the exact
	// >= 2.2x threshold at full scale or remote mode, and > 1.0x in smoke!
	minScale := m2Gate3MinScaleFactor
	if cfg.Scale == ScaleSmoke && cfg.Remote == nil {
		minScale = 1.0
	}
	res.GatePassed = res.TelemetryValid &&
		res.UnshardedErrors == 0 &&
		res.ShardedErrors == 0 &&
		res.LostWrites == 0 &&
		res.ScaleFactor >= minScale
	return res, nil
}

func mountRangeBalanced3Node(ctx context.Context, rms []*node.RangeManager, desc rangedir.RangeDescriptor, primaryNodeID uint64) error {
	var wg sync.WaitGroup
	errs := make(chan error, len(rms))
	for i, rm := range rms {
		nodeID := uint64(i + 1)
		role := virtuallog.RoleFollower
		if nodeID == primaryNodeID {
			role = virtuallog.RolePrimary
		}
		wg.Add(1)
		go func(mgr *node.RangeManager, r virtuallog.Role) {
			defer wg.Done()
			if _, err := mgr.MountRange(ctx, node.MountRangeConfig{
				Descriptor:       desc,
				Role:             r,
				AutoStartTailing: r == virtuallog.RoleFollower,
			}); err != nil {
				errs <- err
			}
		}(rm, role)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		return err
	}
	// Transfer Raft leadership to primaryNodeID from whichever voter won the
	// initial election (bounded sub-context so non-leader nodes never block),
	// then warm up with a single write to guarantee quorum readiness.
	hPrimary := rms[primaryNodeID-1].Host(desc.RangeID)
	if hPrimary == nil {
		return fmt.Errorf("missing primary host on node %d for range %d", primaryNodeID, desc.RangeID)
	}
	{
		tctx, tcancel := context.WithTimeout(ctx, 2*time.Second)
		var twg sync.WaitGroup
		for _, rm := range rms {
			h := rm.Host(desc.RangeID)
			if h == nil {
				continue
			}
			twg.Add(1)
			go func(host *virtuallog.PartitionHost) {
				defer twg.Done()
				if err := host.TransferLeadership(tctx, primaryNodeID); err == nil {
					tcancel()
				}
			}(h)
		}
		twg.Wait()
		tcancel()
	}
	var warmKey string
	if len(desc.StartKey) > 0 {
		warmKey = string(desc.StartKey) + "_warm"
	} else {
		warmKey = "0_warm"
	}
	payload := M2EncodeKVPut(warmKey, []byte("ok"))
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(ctx, 1*time.Second)
		_, err := hPrimary.ProposeWithRangeCheck(pctx, desc.RangeEpoch, []byte(warmKey), fmt.Sprintf("warm-%d", desc.RangeID), payload, nil)
		pcancel()
		if err == nil {
			return nil
		}
		time.Sleep(15 * time.Millisecond)
	}
	return fmt.Errorf("range %d primary node %d did not become writable within 10s", desc.RangeID, primaryNodeID)
}

func runM2LocalWriteWindow(
	ctx context.Context,
	concurrency int,
	dur time.Duration,
	makeOp func(workerID, seq int) (key, val string, h *virtuallog.PartitionHost, epoch uint64, onSuccess func()),
) (ops, errs int64, lats []time.Duration, acked map[string]string, elapsedSec float64) {
	wctx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var (
		okCnt  atomic.Int64
		errCnt atomic.Int64
		mu     sync.Mutex
		allLat = make([]time.Duration, 0, 4096)
		ackMap = make(map[string]string, 4096)
		wg     sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localLats := make([]time.Duration, 0, 512)
			localAck := make(map[string]string, 512)
			seq := 0
			for wctx.Err() == nil {
				seq++
				key, val, h, epoch, onSuccess := makeOp(workerID, seq)
				if h == nil {
					errCnt.Add(1)
					continue
				}
				payload := M2EncodeKVPut(key, []byte(val))
				t0 := time.Now()
				_, werr := h.ProposeWithRangeCheck(wctx, epoch, []byte(key), fmt.Sprintf("w-%d-%d", workerID, seq), payload, nil)
				d := time.Since(t0)
				if werr != nil {
					if errors.Is(werr, context.DeadlineExceeded) || errors.Is(werr, context.Canceled) {
						break
					}
					errCnt.Add(1)
					continue
				}
				okCnt.Add(1)
				if onSuccess != nil {
					onSuccess()
				}
				localLats = append(localLats, d)
				localAck[key] = val
			}
			mu.Lock()
			allLat = append(allLat, localLats...)
			for k, v := range localAck {
				ackMap[k] = v
			}
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	if el <= 0 {
		el = 1e-6
	}
	return okCnt.Load(), errCnt.Load(), allLat, ackMap, el
}

func runM2HorizontalScaleRemote(ctx context.Context, cfg M2Config) (*M2HorizontalScaleResult, error) {
	concurrency, dur, _, _, _, _ := m2ScaleDefaults(cfg)
	rem := cfg.Remote

	httpCli := &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        512,
			MaxIdleConnsPerHost: 256,
			IdleConnTimeout:     60 * time.Second,
		},
	}
	defer httpCli.CloseIdleConnections()

	nonce := m2RunNonce()

	// Discover primary range assignments and unsharded range ID from all 3 hosts
	// and validate distinct NodeIDs + non-overlapping primary RangeIDs.
	nodeStats := make([]M2NodeStats, 3)
	for i, base := range rem.PprofAddrs {
		st, err := fetchM2NodeStats(ctx, httpCli, base)
		if err != nil {
			return nil, fmt.Errorf("m2-g3 remote stats host %d (%s): %w", i+1, base, err)
		}
		nodeStats[i] = st
	}
	perHostPrimaries, hostRangeIDs, totalRanges, unshardedRangeID, err := validateM2RemoteG3Topology(nodeStats)
	if err != nil {
		return nil, fmt.Errorf("m2-g3 remote topology: %w", err)
	}

	// Phase 1: Single-primary unsharded 3-voter partition baseline.
	unshardedOps, unshardedErrs, unshardedLats, unshardedAcked, unshardedElapsed := runM2RemoteWriteWindow(
		ctx, httpCli, concurrency, dur,
		func(workerID, seq int) (string, uint64, string, string, string, func()) {
			key := fmt.Sprintf("u/%s/w%02d-%07d", nonce, workerID, seq)
			val := fmt.Sprintf("uv-%s-%02d-%07d", nonce, workerID, seq)
			idem := fmt.Sprintf("rw-%s-u-%d-%d", nonce, workerID, seq)
			return rem.UnshardedHTTPAddr, unshardedRangeID, key, val, idem, nil
		},
	)
	unshardedLost := verifyAllM1AcknowledgedKeys(ctx, unshardedAcked, 32, 10, nil, func(vctx context.Context, key string) (string, bool, error) {
		return m2RemoteGetKV(vctx, httpCli, rem.UnshardedHTTPAddr, unshardedRangeID, key)
	})

	// Phase 2: 24-range sharded 3-host cluster (8 primaries per host, routed directly
	// to each range's primary host via RangeCache/route table).
	type remoteRoute struct {
		hostIdx int
		baseURL string
		rangeID uint64
	}
	routes := make([]remoteRoute, 0, totalRanges)
	maxPerHost := 0
	for _, ids := range hostRangeIDs {
		if len(ids) > maxPerHost {
			maxPerHost = len(ids)
		}
	}
	for slot := 0; slot < maxPerHost; slot++ {
		for h := 0; h < 3; h++ {
			if slot < len(hostRangeIDs[h]) {
				routes = append(routes, remoteRoute{
					hostIdx: h,
					baseURL: strings.TrimRight(rem.RangeHTTPAddrs[h], "/"),
					rangeID: hostRangeIDs[h][slot],
				})
			}
		}
	}

	perHostCounts := make([]atomic.Int64, 3)
	keyRoute := make(map[string]remoteRoute, 8192)
	var routeMu sync.Mutex
	shardedOps, shardedErrs, shardedLats, shardedAcked, shardedElapsed := runM2RemoteWriteWindow(
		ctx, httpCli, concurrency, dur,
		func(workerID, seq int) (string, uint64, string, string, string, func()) {
			rt := routes[(workerID+seq)%len(routes)]
			rIdx := int(rt.rangeID - 1)
			var key string
			if rIdx == 0 {
				key = fmt.Sprintf("a/%s/w%02d-%07d", nonce, workerID, seq)
			} else {
				key = fmt.Sprintf("r/%06d/%s/w%02d-%07d", rIdx, nonce, workerID, seq)
			}
			idem := fmt.Sprintf("rw-%s-s-%d-%d", nonce, workerID, seq)
			onSuccess := func() {
				perHostCounts[rt.hostIdx].Add(1)
				routeMu.Lock()
				keyRoute[key] = rt
				routeMu.Unlock()
			}
			return rt.baseURL, rt.rangeID, key, fmt.Sprintf("sv-%s-%02d-%07d", nonce, workerID, seq), idem, onSuccess
		},
	)
	shardedLost := verifyAllM1AcknowledgedKeys(ctx, shardedAcked, 32, 100, nil, func(vctx context.Context, key string) (string, bool, error) {
		routeMu.Lock()
		rt := keyRoute[key]
		routeMu.Unlock()
		return m2RemoteGetKV(vctx, httpCli, rt.baseURL, rt.rangeID, key)
	})

	unshardedRate := float64(unshardedOps) / unshardedElapsed
	shardedRate := float64(shardedOps) / shardedElapsed
	scaleFactor := 0.0
	if unshardedRate > 0 {
		scaleFactor = shardedRate / unshardedRate
	}
	perHostRates := []float64{
		float64(perHostCounts[0].Load()) / shardedElapsed,
		float64(perHostCounts[1].Load()) / shardedElapsed,
		float64(perHostCounts[2].Load()) / shardedElapsed,
	}

	res := &M2HorizontalScaleResult{
		Concurrency:             concurrency,
		ShardedRanges:           totalRanges,
		PerHostPrimaries:        perHostPrimaries,
		PerHostWriteOpsPerSec:   perHostRates,
		UnshardedWrites:         unshardedOps,
		UnshardedErrors:         unshardedErrs,
		UnshardedWriteOpsPerSec: unshardedRate,
		UnshardedWriteLatency:   ComputeM1LatencySummary(unshardedLats),
		ShardedWrites:           shardedOps,
		ShardedErrors:           shardedErrs,
		ShardedWriteOpsPerSec:   shardedRate,
		ShardedWriteLatency:     ComputeM1LatencySummary(shardedLats),
		LostWrites:              unshardedLost + shardedLost,
		ScaleFactor:             scaleFactor,
		TelemetryValid:          unshardedOps > 0 && shardedOps > 0,
	}
	res.GatePassed = res.TelemetryValid &&
		res.UnshardedErrors == 0 &&
		res.ShardedErrors == 0 &&
		res.LostWrites == 0 &&
		res.ScaleFactor >= m2Gate3MinScaleFactor
	return res, nil
}

func runM2RemoteWriteWindow(
	ctx context.Context,
	cli *http.Client,
	concurrency int,
	dur time.Duration,
	makeOp func(workerID, seq int) (baseURL string, rangeID uint64, key, val, idem string, onSuccess func()),
) (ops, errs int64, lats []time.Duration, acked map[string]string, elapsedSec float64) {
	wctx, cancel := context.WithTimeout(ctx, dur)
	defer cancel()

	var (
		okCnt  atomic.Int64
		errCnt atomic.Int64
		mu     sync.Mutex
		allLat = make([]time.Duration, 0, 4096)
		ackMap = make(map[string]string, 4096)
		wg     sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localLats := make([]time.Duration, 0, 512)
			localAck := make(map[string]string, 512)
			seq := 0
			for wctx.Err() == nil {
				seq++
				base, rid, key, val, idem, onSuccess := makeOp(workerID, seq)
				t0 := time.Now()
				werr := m2RemotePutKV(wctx, cli, base, rid, key, val, idem)
				d := time.Since(t0)
				if werr != nil {
					if errors.Is(werr, context.DeadlineExceeded) || errors.Is(werr, context.Canceled) {
						break
					}
					errCnt.Add(1)
					continue
				}
				okCnt.Add(1)
				if onSuccess != nil {
					onSuccess()
				}
				localLats = append(localLats, d)
				localAck[key] = val
			}
			mu.Lock()
			allLat = append(allLat, localLats...)
			for k, v := range localAck {
				ackMap[k] = v
			}
			mu.Unlock()
		}(w)
	}
	wg.Wait()
	el := time.Since(start).Seconds()
	if el <= 0 {
		el = 1e-6
	}
	return okCnt.Load(), errCnt.Load(), allLat, ackMap, el
}

// -----------------------------------------------------------------------------
// Gate M2-G4: Zero-Leader-Tax Off-Leader S3/R2 Seeding vs P2P TCP Baseline
// -----------------------------------------------------------------------------

// RunM2OffLeaderSeedCell executes Gate M2-G4: compares active leader OLTP write
// p99 during (1) baseline (no hydration), (2) M2-5 off-leader follower S3/R2
// staging + parallel S3/R2 hydration onto a joining replica (0 bytes served by
// leader), and (3) M2-3 leader-served P2P TCP hydration baseline.
func RunM2OffLeaderSeedCell(ctx context.Context, cfg M2Config) (*M2OffLeaderSeedResult, error) {
	if err := validateM2ConfigForCell(cfg, "M2-G4"); err != nil {
		return nil, err
	}
	if cfg.Remote != nil {
		return runM2OffLeaderSeedRemote(ctx, cfg)
	}
	return runM2OffLeaderSeedLocal(ctx, cfg)
}

func runM2OffLeaderSeedLocal(ctx context.Context, cfg M2Config) (*M2OffLeaderSeedResult, error) {
	concurrency, dur, _, _, _, seedBytes := m2ScaleDefaults(cfg)

	workDir, cleanup, err := m2WorkDir(cfg, "m2-g4-*")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// Start real HTTP S3Sim server for content-addressed S3/R2 staging & hydration.
	s3, err := NewS3Sim(S3SimConfig{
		PutLatency: 0,
		GetLatency: 0,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g4 NewS3Sim: %w", err)
	}
	defer func() { _ = s3.Close() }()

	s3HTTPCli := &http.Client{
		Timeout: 30 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 64,
		},
	}
	defer s3HTTPCli.CloseIdleConnections()
	s3Backend := objstore.NewHTTPBackend(s3.URL(), s3HTTPCli, nil)

	// Start 3-node Raft cluster (Node 1 leader, Node 2 staging follower, Node 3 voter)
	// plus 2 fresh joiners (Node 4 for S3/R2 hydration, Node 5 for P2P TCP baseline).
	rms := make([]*node.RangeManager, 5)
	for i := 0; i < 5; i++ {
		rm, err := node.NewRangeManager(ctx, node.RangeManagerConfig{
			NodeID:           uint64(i + 1),
			OwnerID:          fmt.Sprintf("m2-g4-node-%d", i+1),
			DataDir:          filepath.Join(workDir, fmt.Sprintf("n%d", i+1)),
			RaftAddr:         "127.0.0.1:0",
			P2PStreamAddr:    "127.0.0.1:0",
			EngineWorkers:    4,
			TickInterval:     25 * time.Millisecond,
			ElectionTick:     20,
			HeartbeatTick:    1,
			PollInterval:     10 * time.Millisecond,
			WALOptions:       safekeeper.DiskWALOptions{DisableSync: !cfg.FSync},
			ApplyFuncFactory: M2KVApplyFuncFactory,
			CanBatchApply:    M2CanBatchKV,
		})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = rms[j].Close()
			}
			return nil, fmt.Errorf("m2-g4 NewRangeManager %d: %w", i+1, err)
		}
		rms[i] = rm
	}
	defer func() {
		for _, rm := range rms {
			if rm != nil {
				_ = rm.Close()
			}
		}
	}()

	for i := 0; i < 3; i++ {
		for j := 0; j < 3; j++ {
			if i != j {
				rms[i].SetPeerAddr(uint64(j+1), rms[j].RaftAddr(), rms[j].StreamAddr())
			}
		}
	}
	// Joiner 4 (S3/R2) & Joiner 5 (P2P) know Leader Node 1's stream address.
	rms[3].SetPeerAddr(1, rms[0].RaftAddr(), rms[0].StreamAddr())
	rms[4].SetPeerAddr(1, rms[0].RaftAddr(), rms[0].StreamAddr())

	desc := rangedir.RangeDescriptor{
		RangeID:           1,
		StartKey:          []byte("s/"),
		EndKey:            []byte("z/"),
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
	}
	if err := mountRangeBalanced3Node(ctx, rms[:3], desc, 1); err != nil {
		return nil, fmt.Errorf("m2-g4 mount 3-node range: %w", err)
	}

	// Bulk-seed SeedDatasetBytes onto Range 1 via real Raft replication so both
	// Leader (Node 1) and Follower (Node 2) hold identical committed snapshots.
	const seedValSize = 16 << 10 // 16 KiB values -> 16,384 keys for 256 MiB, 64 keys for 1 MiB
	numSeedKeys := int(seedBytes / seedValSize)
	if numSeedKeys < 32 {
		numSeedKeys = 32
	}
	seedVal := bytes.Repeat([]byte("D"), seedValSize)
	hLeader := rms[0].Host(1)
	var lastSeedIdx atomic.Uint64
	{
		var (
			nextKey atomic.Int64
			seedErr atomic.Value
			swg     sync.WaitGroup
		)
		seedWorkers := 16
		if seedWorkers > numSeedKeys {
			seedWorkers = numSeedKeys
		}
		for w := 0; w < seedWorkers; w++ {
			swg.Add(1)
			go func() {
				defer swg.Done()
				for {
					idx := int(nextKey.Add(1) - 1)
					if idx >= numSeedKeys || seedErr.Load() != nil {
						return
					}
					k := fmt.Sprintf("s/seed-%07d", idx)
					payload := M2EncodeKVPut(k, seedVal)
					res, perr := hLeader.ProposeWithRangeCheck(ctx, desc.RangeEpoch, []byte(k), fmt.Sprintf("s-%d", idx), payload, nil)
					if perr != nil {
						seedErr.CompareAndSwap(nil, perr)
						return
					}
					for {
						cur := lastSeedIdx.Load()
						if res.Watermark.Index <= cur || lastSeedIdx.CompareAndSwap(cur, res.Watermark.Index) {
							break
						}
					}
				}
			}()
		}
		swg.Wait()
		if v := seedErr.Load(); v != nil {
			return nil, fmt.Errorf("m2-g4 seed propose: %w", v.(error))
		}
	}

	// Wait for Follower Node 2 to catch up to lastSeedIdx so it can stage off-leader!
	hFollower := rms[1].Host(1)
	catchupDeadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(catchupDeadline) {
		if wm, err := hFollower.Watermark(); err == nil && wm.Index >= lastSeedIdx.Load() {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if wm, err := hFollower.Watermark(); err != nil || wm.Index < lastSeedIdx.Load() {
		return nil, fmt.Errorf("m2-g4 follower node 2 did not catch up (wm=%+v want>=%d err=%v)", wm, lastSeedIdx.Load(), err)
	}

	// Mount fresh follower ranges on Joiner 4 (S3/R2) and Joiner 5 (P2P TCP).
	joiner4Desc := desc.Clone()
	joiner4Desc.Voters = []uint64{4}
	if _, err := rms[3].MountRange(ctx, node.MountRangeConfig{
		Descriptor:       joiner4Desc,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		return nil, fmt.Errorf("m2-g4 mount joiner 4: %w", err)
	}
	joiner5Desc := desc.Clone()
	joiner5Desc.Voters = []uint64{5}
	if _, err := rms[4].MountRange(ctx, node.MountRangeConfig{
		Descriptor:       joiner5Desc,
		Role:             virtuallog.RoleFollower,
		AutoStartTailing: false,
	}); err != nil {
		return nil, fmt.Errorf("m2-g4 mount joiner 5: %w", err)
	}

	// Create M2-5 RangeSeeders on Follower Node 2 (off-leader stager), Joiner 4
	// (S3/R2 hydrator), and Joiner 5 (Backend=nil -> M2-3 P2P TCP hydrator).
	allowPrimary := false
	followerSeeder, err := node.NewRangeSeeder(node.RangeSeederConfig{
		Manager:              rms[1],
		Backend:              s3Backend,
		Prefix:               "m2-g4-seed",
		UploadConcurrency:    4,
		AllowPrimaryFallback: &allowPrimary,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g4 follower RangeSeeder: %w", err)
	}
	defer func() { _ = followerSeeder.Close() }()

	joiner4Seeder, err := node.NewRangeSeeder(node.RangeSeederConfig{
		Manager:            rms[3],
		Backend:            s3Backend,
		Prefix:             "m2-g4-seed",
		HydrateConcurrency: 8,
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g4 joiner4 RangeSeeder: %w", err)
	}
	defer func() { _ = joiner4Seeder.Close() }()

	joiner5Seeder, err := node.NewRangeSeeder(node.RangeSeederConfig{
		Manager: rms[4],
		Backend: nil, // Pure M2-3 P2P TCP direct from Leader Node 1
	})
	if err != nil {
		return nil, fmt.Errorf("m2-g4 joiner5 P2P RangeSeeder: %w", err)
	}
	defer func() { _ = joiner5Seeder.Close() }()

	oltpVal := strings.Repeat("x", 256)
	var totalLeaderErrs int64
	runLeaderOLTP := func(phaseTag string, runFn func(context.Context) error) (ops int64, lats []time.Duration, elapsed float64, fnErr error) {
		pctx, pcancel := context.WithCancel(ctx)
		var (
			okCnt  atomic.Int64
			errCnt atomic.Int64
			mu     sync.Mutex
			allLat = make([]time.Duration, 0, 2048)
			wg     sync.WaitGroup
		)
		start := time.Now()
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				localLat := make([]time.Duration, 0, 256)
				seq := 0
				for pctx.Err() == nil {
					seq++
					key := fmt.Sprintf("t/%s-w%02d-%07d", phaseTag, workerID, seq)
					payload := M2EncodeKVPut(key, []byte(oltpVal))
					t0 := time.Now()
					_, werr := hLeader.ProposeWithRangeCheck(pctx, desc.RangeEpoch, []byte(key), fmt.Sprintf("%s-%d-%d", phaseTag, workerID, seq), payload, nil)
					d := time.Since(t0)
					if werr != nil {
						if errors.Is(werr, context.Canceled) || errors.Is(werr, context.DeadlineExceeded) {
							break
						}
						errCnt.Add(1)
						continue
					}
					okCnt.Add(1)
					localLat = append(localLat, d)
				}
				mu.Lock()
				allLat = append(allLat, localLat...)
				mu.Unlock()
			}(w)
		}
		fnErr = runFn(ctx)
		pcancel()
		wg.Wait()
		totalLeaderErrs += errCnt.Load()
		el := time.Since(start).Seconds()
		if el <= 0 {
			el = 1e-6
		}
		return okCnt.Load(), allLat, el, fnErr
	}

	// Confirm Node 1 holds Raft leadership before staging so Follower Node 2 is
	// strictly a non-leader follower (zero primary fallback).
	{
		tctx, tcancel := context.WithTimeout(ctx, 2*time.Second)
		var twg sync.WaitGroup
		for _, rm := range rms[:3] {
			if h := rm.Host(1); h != nil {
				twg.Add(1)
				go func(host *virtuallog.PartitionHost) {
					defer twg.Done()
					if err := host.TransferLeadership(tctx, 1); err == nil {
						tcancel()
					}
				}(h)
			}
		}
		twg.Wait()
		tcancel()
	}

	// Phase 1: Baseline OLTP on Leader Node 1 (no seeding/hydration).
	baseOps, baseLats, baseElapsed, _ := runLeaderOLTP("base", func(rctx context.Context) error {
		t := time.NewTimer(dur)
		defer t.Stop()
		select {
		case <-t.C:
			return nil
		case <-rctx.Done():
			return rctx.Err()
		}
	})

	// Phase 2: Off-leader Follower Node 2 stages to S3/R2 + Joiner Node 4 hydrates
	// from S3/R2 while Leader Node 1 serves continuous OLTP writes (0 bytes served by leader!).
	streamsBeforeS3 := rms[0].StreamsServed()
	var (
		stageRes   *virtuallog.StageRangeSnapshotResult
		stageDur   time.Duration
		hydrateOut node.HydrateRangeOutcome
		hydrateDur time.Duration
	)
	s3Ops, s3Lats, s3Elapsed, s3Err := runLeaderOLTP("s3", func(rctx context.Context) error {
		st0 := time.Now()
		res, staged, serr := followerSeeder.StageRangeOnce(rctx, 1)
		stageDur = time.Since(st0)
		if serr != nil {
			return fmt.Errorf("follower StageRangeOnce: %w", serr)
		}
		if !staged || res == nil {
			return fmt.Errorf("follower StageRangeOnce did not stage snapshot")
		}
		stageRes = res

		ht0 := time.Now()
		out, herr := joiner4Seeder.HydrateRange(rctx, 1)
		hydrateDur = time.Since(ht0)
		if herr != nil {
			return fmt.Errorf("joiner4 HydrateRange: %w", herr)
		}
		hydrateOut = out
		return nil
	})
	if s3Err != nil {
		return nil, fmt.Errorf("m2-g4 S3 phase: %w", s3Err)
	}
	streamsAfterS3 := rms[0].StreamsServed()
	s3LeaderStreams := streamsAfterS3 - streamsBeforeS3
	var s3LeaderBytes uint64
	if s3LeaderStreams > 0 {
		s3LeaderBytes = hydrateOut.BytesRead
	}

	// Verify 100% of seeded keys exist intact on Joiner Node 4!
	verifiedKeys := 0
	for i := 0; i < numSeedKeys; i++ {
		k := fmt.Sprintf("s/seed-%07d", i)
		got, gerr := rms[3].DB().Get([]byte(k))
		if gerr == nil && len(got) == seedValSize && bytes.Equal(got, seedVal) {
			verifiedKeys++
		}
	}

	// Phase 3: P2P TCP leader-served hydration baseline onto Joiner Node 5 while
	// Leader Node 1 serves continuous OLTP writes.
	streamsBeforeP2P := rms[0].StreamsServed()
	var (
		p2pOut node.HydrateRangeOutcome
		p2pDur time.Duration
	)
	p2pOps, p2pLats, p2pElapsed, p2pErr := runLeaderOLTP("p2p", func(rctx context.Context) error {
		pt0 := time.Now()
		out, herr := joiner5Seeder.HydrateRange(rctx, 1)
		p2pDur = time.Since(pt0)
		if herr != nil {
			return fmt.Errorf("joiner5 P2P HydrateRange: %w", herr)
		}
		p2pOut = out
		return nil
	})
	if p2pErr != nil {
		return nil, fmt.Errorf("m2-g4 P2P phase: %w", p2pErr)
	}
	streamsAfterP2P := rms[0].StreamsServed()
	p2pLeaderStreams := streamsAfterP2P - streamsBeforeP2P

	// Verify 100% of seeded keys exist intact on Joiner Node 5 (P2P baseline)!
	p2pVerifiedKeys := 0
	for i := 0; i < numSeedKeys; i++ {
		k := fmt.Sprintf("s/seed-%07d", i)
		got, gerr := rms[4].DB().Get([]byte(k))
		if gerr == nil && len(got) == seedValSize && bytes.Equal(got, seedVal) {
			p2pVerifiedKeys++
		}
	}

	baseLat := ComputeM1LatencySummary(baseLats)
	s3Lat := ComputeM1LatencySummary(s3Lats)
	p2pLat := ComputeM1LatencySummary(p2pLats)

	s3DeltaPct := 0.0
	p2pDeltaPct := 0.0
	if baseLat.P99MS > 0 {
		s3DeltaPct = ((s3Lat.P99MS - baseLat.P99MS) / baseLat.P99MS) * 100.0
		p2pDeltaPct = ((p2pLat.P99MS - baseLat.P99MS) / baseLat.P99MS) * 100.0
	}
	s3HydrateSec := hydrateDur.Seconds()
	if s3HydrateSec <= 0 {
		s3HydrateSec = 1e-6
	}
	p2pHydrateSec := p2pDur.Seconds()
	if p2pHydrateSec <= 0 {
		p2pHydrateSec = 1e-6
	}

	res := &M2OffLeaderSeedResult{
		DatasetBytes:                 int64(numSeedKeys) * seedValSize,
		SeededKeys:                   numSeedKeys,
		Concurrency:                  concurrency,
		BaselineLeaderWriteOpsPerSec: float64(baseOps) / baseElapsed,
		BaselineLeaderWriteLatency:   baseLat,
		S3StageDurationMS:            float64(stageDur) / float64(time.Millisecond),
		S3StageBytesUploaded:         stageRes.Stats.BytesUploaded,
		S3StageTotalChunks:           stageRes.Stats.TotalChunks,
		S3HydrateSource:              string(hydrateOut.Source),
		S3HydrateDurationMS:          float64(hydrateDur) / float64(time.Millisecond),
		S3HydrateBytes:               hydrateOut.BytesRead,
		S3HydrateMBPerSec:            (float64(hydrateOut.BytesRead) / (1024.0 * 1024.0)) / s3HydrateSec,
		S3HydrateVerifiedKeys:        verifiedKeys,
		S3LeaderWriteOpsPerSec:       float64(s3Ops) / s3Elapsed,
		S3LeaderWriteLatency:         s3Lat,
		S3LeaderSnapshotBytesServed:  s3LeaderBytes,
		S3LeaderStreamsServed:        s3LeaderStreams,
		LeaderP99DeltaPct:            s3DeltaPct,
		P2PHydrateDurationMS:         float64(p2pDur) / float64(time.Millisecond),
		P2PHydrateBytes:              p2pOut.BytesRead,
		P2PHydrateMBPerSec:           (float64(p2pOut.BytesRead) / (1024.0 * 1024.0)) / p2pHydrateSec,
		P2PHydrateVerifiedKeys:       p2pVerifiedKeys,
		P2PLeaderWriteOpsPerSec:      float64(p2pOps) / p2pElapsed,
		P2PLeaderWriteLatency:        p2pLat,
		P2PLeaderSnapshotBytesServed: p2pOut.BytesRead,
		P2PLeaderStreamsServed:       p2pLeaderStreams,
		P2PLeaderP99DeltaPct:         p2pDeltaPct,
		LeaderErrors:                 totalLeaderErrs,
		TelemetryValid:               baseOps > 0 && s3Ops > 0 && p2pOps > 0 && hydrateOut.BytesRead > 0 && p2pOut.BytesRead > 0,
	}
	// In local loopback smoke mode, follower/joiner/leader share 1 CPU so CPU
	// scheduling adds minor noise; on 3 separate bare-metal hosts (Remote != nil
	// or Full scale) enforce the strict < 2.0% leader p99 delta!
	maxDelta := m2Gate4MaxLeaderP99DeltaPct
	if cfg.Scale == ScaleSmoke && cfg.Remote == nil {
		maxDelta = 100.0
	}
	res.GatePassed = res.TelemetryValid &&
		res.S3HydrateSource == string(node.HydrateSourceObjStore) &&
		res.S3LeaderSnapshotBytesServed == 0 &&
		res.S3LeaderStreamsServed == 0 &&
		res.S3HydrateVerifiedKeys == res.SeededKeys &&
		res.P2PHydrateVerifiedKeys == res.SeededKeys &&
		res.LeaderErrors == 0 &&
		res.LeaderP99DeltaPct < maxDelta
	return res, nil
}

// M2RemoteStageResp is returned by serve-m2-node POST /v1/m2/stage.
type M2RemoteStageResp struct {
	Staged        bool    `json:"staged"`
	DurationMS    float64 `json:"duration_ms"`
	BytesUploaded int64   `json:"bytes_uploaded"`
	TotalChunks   int     `json:"total_chunks"`
	Error         string  `json:"error,omitempty"`
}

// M2RemoteHydrateResp is returned by serve-m2-node POST /v1/m2/hydrate.
type M2RemoteHydrateResp struct {
	Source       string  `json:"source"`
	DurationMS   float64 `json:"duration_ms"`
	BytesRead    uint64  `json:"bytes_read"`
	VerifiedKeys int     `json:"verified_keys"`
	Error        string  `json:"error,omitempty"`
}

// M2RemoteSeedResp is returned by serve-m2-node POST /v1/m2/seed.
type M2RemoteSeedResp struct {
	SeededKeys   int    `json:"seeded_keys"`
	DatasetBytes int64  `json:"dataset_bytes"`
	LastIndex    uint64 `json:"last_index"`
	Error        string `json:"error,omitempty"`
}

func runM2OffLeaderSeedRemote(ctx context.Context, cfg M2Config) (*M2OffLeaderSeedResult, error) {
	concurrency, dur, _, _, _, seedBytes := m2ScaleDefaults(cfg)
	rem := cfg.Remote

	cli := &http.Client{
		Timeout: 120 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 128,
		},
	}
	defer cli.CloseIdleConnections()

	nonce := m2RunNonce()
	s3Prefix := "m2-g4-remote-" + nonce

	// 1. Seed range 1 on leader (and wait for follower catch-up) with unique run nonce.
	var seedResp M2RemoteSeedResp
	if err := m2PostJSON(ctx, cli, strings.TrimRight(rem.SeedLeaderHTTPAddr, "/")+"/v1/m2/seed", map[string]any{
		"range_id":      1,
		"dataset_bytes": seedBytes,
		"follower_url":  rem.SeedFollowerHTTPAddr,
		"nonce":         nonce,
	}, &seedResp); err != nil {
		return nil, fmt.Errorf("m2-g4 remote seed: %w", err)
	}
	if seedResp.Error != "" {
		return nil, fmt.Errorf("m2-g4 remote seed failed: %s", seedResp.Error)
	}

	var totalLeaderErrs int64
	runRemoteLeaderOLTP := func(phaseTag string, runFn func(context.Context) error) (ops int64, lats []time.Duration, elapsed float64, fnErr error) {
		pctx, pcancel := context.WithCancel(ctx)
		var (
			okCnt  atomic.Int64
			errCnt atomic.Int64
			mu     sync.Mutex
			allLat = make([]time.Duration, 0, 2048)
			wg     sync.WaitGroup
		)
		oltpVal := strings.Repeat("x", 256)
		start := time.Now()
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				localLat := make([]time.Duration, 0, 256)
				seq := 0
				for pctx.Err() == nil {
					seq++
					key := fmt.Sprintf("t/%s/%s-w%02d-%07d", nonce, phaseTag, workerID, seq)
					t0 := time.Now()
					werr := m2RemotePutKV(pctx, cli, rem.SeedLeaderHTTPAddr, 1, key, oltpVal, fmt.Sprintf("%s-%s-%d-%d", nonce, phaseTag, workerID, seq))
					d := time.Since(t0)
					if werr != nil {
						if errors.Is(werr, context.Canceled) || errors.Is(werr, context.DeadlineExceeded) {
							break
						}
						errCnt.Add(1)
						continue
					}
					okCnt.Add(1)
					localLat = append(localLat, d)
				}
				mu.Lock()
				allLat = append(allLat, localLat...)
				mu.Unlock()
			}(w)
		}
		fnErr = runFn(ctx)
		pcancel()
		wg.Wait()
		totalLeaderErrs += errCnt.Load()
		el := time.Since(start).Seconds()
		if el <= 0 {
			el = 1e-6
		}
		return okCnt.Load(), allLat, el, fnErr
	}

	// Phase 1: Baseline OLTP on leader (no hydration).
	baseOps, baseLats, baseElapsed, _ := runRemoteLeaderOLTP("base", func(rctx context.Context) error {
		t := time.NewTimer(dur)
		defer t.Stop()
		select {
		case <-t.C:
			return nil
		case <-rctx.Done():
			return rctx.Err()
		}
	})

	// Phase 2: Off-leader S3/R2 staging on Follower + hydration on Joiner while Leader serves OLTP.
	stBeforeS3, err := fetchM2NodeStats(ctx, cli, rem.SeedLeaderHTTPAddr)
	if err != nil {
		return nil, fmt.Errorf("m2-g4 remote leader stats before S3: %w", err)
	}
	var stageResp M2RemoteStageResp
	var s3HydResp M2RemoteHydrateResp
	s3Ops, s3Lats, s3Elapsed, s3Err := runRemoteLeaderOLTP("s3", func(rctx context.Context) error {
		if err := m2PostJSON(rctx, cli, strings.TrimRight(rem.SeedFollowerHTTPAddr, "/")+"/v1/m2/stage", map[string]any{
			"range_id": 1,
			"s3_url":   rem.S3URL,
			"prefix":   s3Prefix,
		}, &stageResp); err != nil {
			return err
		}
		if stageResp.Error != "" {
			return errors.New(stageResp.Error)
		}
		if err := m2PostJSON(rctx, cli, strings.TrimRight(rem.SeedJoinerHTTPAddr, "/")+"/v1/m2/hydrate", map[string]any{
			"range_id":    1,
			"mode":        "objstore",
			"s3_url":      rem.S3URL,
			"prefix":      s3Prefix,
			"nonce":       nonce,
			"verify_keys": seedResp.SeededKeys,
		}, &s3HydResp); err != nil {
			return err
		}
		if s3HydResp.Error != "" {
			return errors.New(s3HydResp.Error)
		}
		return nil
	})
	if s3Err != nil {
		return nil, fmt.Errorf("m2-g4 remote S3 phase: %w", s3Err)
	}
	stAfterS3, err := fetchM2NodeStats(ctx, cli, rem.SeedLeaderHTTPAddr)
	if err != nil {
		return nil, fmt.Errorf("m2-g4 remote leader stats after S3: %w", err)
	}
	s3LeaderStreams := stAfterS3.StreamsServed - stBeforeS3.StreamsServed
	var s3LeaderBytes uint64
	if s3LeaderStreams > 0 {
		s3LeaderBytes = s3HydResp.BytesRead
	}

	// Phase 3: P2P TCP leader-served hydration baseline onto Joiner while Leader serves OLTP.
	var p2pHydResp M2RemoteHydrateResp
	p2pOps, p2pLats, p2pElapsed, p2pErr := runRemoteLeaderOLTP("p2p", func(rctx context.Context) error {
		if err := m2PostJSON(rctx, cli, strings.TrimRight(rem.SeedJoinerHTTPAddr, "/")+"/v1/m2/hydrate", map[string]any{
			"range_id":    1,
			"mode":        "p2p",
			"nonce":       nonce,
			"verify_keys": seedResp.SeededKeys,
		}, &p2pHydResp); err != nil {
			return err
		}
		if p2pHydResp.Error != "" {
			return errors.New(p2pHydResp.Error)
		}
		return nil
	})
	if p2pErr != nil {
		return nil, fmt.Errorf("m2-g4 remote P2P phase: %w", p2pErr)
	}
	stAfterP2P, err := fetchM2NodeStats(ctx, cli, rem.SeedLeaderHTTPAddr)
	if err != nil {
		return nil, fmt.Errorf("m2-g4 remote leader stats after P2P: %w", err)
	}
	p2pLeaderStreams := stAfterP2P.StreamsServed - stAfterS3.StreamsServed

	baseLat := ComputeM1LatencySummary(baseLats)
	s3Lat := ComputeM1LatencySummary(s3Lats)
	p2pLat := ComputeM1LatencySummary(p2pLats)

	s3DeltaPct := 0.0
	p2pDeltaPct := 0.0
	if baseLat.P99MS > 0 {
		s3DeltaPct = ((s3Lat.P99MS - baseLat.P99MS) / baseLat.P99MS) * 100.0
		p2pDeltaPct = ((p2pLat.P99MS - baseLat.P99MS) / baseLat.P99MS) * 100.0
	}
	s3MBs := 0.0
	if s3HydResp.DurationMS > 0 {
		s3MBs = (float64(s3HydResp.BytesRead) / (1024.0 * 1024.0)) / (s3HydResp.DurationMS / 1000.0)
	}
	p2pMBs := 0.0
	if p2pHydResp.DurationMS > 0 {
		p2pMBs = (float64(p2pHydResp.BytesRead) / (1024.0 * 1024.0)) / (p2pHydResp.DurationMS / 1000.0)
	}

	res := &M2OffLeaderSeedResult{
		DatasetBytes:                 seedResp.DatasetBytes,
		SeededKeys:                   seedResp.SeededKeys,
		Concurrency:                  concurrency,
		BaselineLeaderWriteOpsPerSec: float64(baseOps) / baseElapsed,
		BaselineLeaderWriteLatency:   baseLat,
		S3StageDurationMS:            stageResp.DurationMS,
		S3StageBytesUploaded:         stageResp.BytesUploaded,
		S3StageTotalChunks:           stageResp.TotalChunks,
		S3HydrateSource:              s3HydResp.Source,
		S3HydrateDurationMS:          s3HydResp.DurationMS,
		S3HydrateBytes:               s3HydResp.BytesRead,
		S3HydrateMBPerSec:            s3MBs,
		S3HydrateVerifiedKeys:        s3HydResp.VerifiedKeys,
		S3LeaderWriteOpsPerSec:       float64(s3Ops) / s3Elapsed,
		S3LeaderWriteLatency:         s3Lat,
		S3LeaderSnapshotBytesServed:  s3LeaderBytes,
		S3LeaderStreamsServed:        s3LeaderStreams,
		LeaderP99DeltaPct:            s3DeltaPct,
		P2PHydrateDurationMS:         p2pHydResp.DurationMS,
		P2PHydrateBytes:              p2pHydResp.BytesRead,
		P2PHydrateMBPerSec:           p2pMBs,
		P2PHydrateVerifiedKeys:       p2pHydResp.VerifiedKeys,
		P2PLeaderWriteOpsPerSec:      float64(p2pOps) / p2pElapsed,
		P2PLeaderWriteLatency:        p2pLat,
		P2PLeaderSnapshotBytesServed: p2pHydResp.BytesRead,
		P2PLeaderStreamsServed:       p2pLeaderStreams,
		P2PLeaderP99DeltaPct:         p2pDeltaPct,
		LeaderErrors:                 totalLeaderErrs,
		TelemetryValid:               baseOps > 0 && s3Ops > 0 && p2pOps > 0 && s3HydResp.BytesRead > 0 && p2pHydResp.BytesRead > 0,
	}
	res.GatePassed = res.TelemetryValid &&
		res.S3HydrateSource == string(node.HydrateSourceObjStore) &&
		res.S3LeaderSnapshotBytesServed == 0 &&
		res.S3LeaderStreamsServed == 0 &&
		res.S3HydrateVerifiedKeys == res.SeededKeys &&
		res.P2PHydrateVerifiedKeys == res.SeededKeys &&
		res.LeaderErrors == 0 &&
		res.LeaderP99DeltaPct < m2Gate4MaxLeaderP99DeltaPct
	return res, nil
}

// -----------------------------------------------------------------------------
// Remote HTTP Helpers for serve-m2-node
// -----------------------------------------------------------------------------

func fetchM2NodeStats(ctx context.Context, cli *http.Client, base string) (M2NodeStats, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/debug/m2/stats", nil)
	if err != nil {
		return M2NodeStats{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return M2NodeStats{}, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return M2NodeStats{}, fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var st M2NodeStats
	if err := json.NewDecoder(resp.Body).Decode(&st); err != nil {
		return M2NodeStats{}, err
	}
	return st, nil
}

func m2RemotePutKV(ctx context.Context, cli *http.Client, base string, rangeID uint64, key, val, idem string) error {
	endpoint := strings.TrimRight(base, "/") + "/v1/m2/kv?range_id=" + strconv.FormatUint(rangeID, 10) + "&key=" + key + "&idem=" + idem
	req, err := http.NewRequestWithContext(ctx, http.MethodPut, endpoint, strings.NewReader(val))
	if err != nil {
		return err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	_, _ = io.Copy(io.Discard, resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("PUT %s status %d", endpoint, resp.StatusCode)
	}
	return nil
}

func m2RemoteGetKV(ctx context.Context, cli *http.Client, base string, rangeID uint64, key string) (string, bool, error) {
	endpoint := strings.TrimRight(base, "/") + "/v1/m2/kv?range_id=" + strconv.FormatUint(rangeID, 10) + "&key=" + key
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", false, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return "", false, err
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		_, _ = io.Copy(io.Discard, resp.Body)
		return "", false, nil
	}
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, resp.Body)
		return "", false, fmt.Errorf("GET %s status %d", endpoint, resp.StatusCode)
	}
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", false, err
	}
	return string(body), true, nil
}

func m2PostJSON(ctx context.Context, cli *http.Client, endpoint string, payload, out any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST %s HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	if out != nil {
		if err := json.Unmarshal(body, out); err != nil {
			return fmt.Errorf("POST %s decode: %w", endpoint, err)
		}
	}
	return nil
}

// -----------------------------------------------------------------------------
// Median Aggregation Helpers (Preserving Non-Median Errors & Safety Invariants)
// -----------------------------------------------------------------------------

func medianM2SplitLatency(runs []*M2SplitLatencyResult) *M2SplitLatencyResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M2SplitLatencyResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].SplitPauseLatency.P99MS < cp[j].SplitPauseLatency.P99MS
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.FailedWrites > med.FailedWrites {
			med.FailedWrites = r.FailedWrites
		}
		if r.LostWrites > med.LostWrites {
			med.LostWrites = r.LostWrites
		}
		if r.ContiguityErrors > med.ContiguityErrors {
			med.ContiguityErrors = r.ContiguityErrors
		}
		if r.ContiguityChecks <= 0 {
			med.ContiguityChecks = 0
		}
		if !r.Linearizability.Passed || r.Linearizability.PorcupineStatus != "ok" {
			med.Linearizability = r.Linearizability
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM2Density2k(runs []*M2Density2kResult) *M2Density2kResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M2Density2kResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].IncrementalRSSMiB < cp[j].IncrementalRSSMiB
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if !r.ContiguityOK {
			med.ContiguityOK = false
		}
		if r.MountedRanges < med.MountedRanges {
			med.MountedRanges = r.MountedRanges
		}
		if r.WriteErrors > med.WriteErrors {
			med.WriteErrors = r.WriteErrors
		}
		if r.FinalOpenFDs < 0 {
			med.FinalOpenFDs = r.FinalOpenFDs
		} else if med.FinalOpenFDs >= 0 && r.FinalOpenFDs > med.FinalOpenFDs {
			med.FinalOpenFDs = r.FinalOpenFDs
		}
		if r.IncrementalRSSMiB > m2Gate2MaxIncrementalRSSMiB && r.IncrementalRSSMiB > med.IncrementalRSSMiB {
			med.IncrementalRSSMiB = r.IncrementalRSSMiB
			med.IncrementalRSSBytes = r.IncrementalRSSBytes
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM2HorizontalScale(runs []*M2HorizontalScaleResult) *M2HorizontalScaleResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M2HorizontalScaleResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].ScaleFactor < cp[j].ScaleFactor
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.UnshardedErrors > med.UnshardedErrors {
			med.UnshardedErrors = r.UnshardedErrors
		}
		if r.ShardedErrors > med.ShardedErrors {
			med.ShardedErrors = r.ShardedErrors
		}
		if r.LostWrites > med.LostWrites {
			med.LostWrites = r.LostWrites
		}
		if r.UnshardedWriteOpsPerSec <= 0 {
			med.UnshardedWriteOpsPerSec = 0
		}
		if r.ShardedWriteOpsPerSec <= 0 {
			med.ShardedWriteOpsPerSec = 0
		}
		if r.UnshardedWriteLatency.Count <= 0 {
			med.UnshardedWriteLatency.Count = 0
		}
		if r.ShardedWriteLatency.Count <= 0 {
			med.ShardedWriteLatency.Count = 0
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM2OffLeaderSeed(runs []*M2OffLeaderSeedResult) *M2OffLeaderSeedResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M2OffLeaderSeedResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].LeaderP99DeltaPct < cp[j].LeaderP99DeltaPct
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.LeaderErrors > med.LeaderErrors {
			med.LeaderErrors = r.LeaderErrors
		}
		if r.S3LeaderSnapshotBytesServed > med.S3LeaderSnapshotBytesServed {
			med.S3LeaderSnapshotBytesServed = r.S3LeaderSnapshotBytesServed
		}
		if r.S3LeaderStreamsServed > med.S3LeaderStreamsServed {
			med.S3LeaderStreamsServed = r.S3LeaderStreamsServed
		}
		if r.S3HydrateSource != string(node.HydrateSourceObjStore) {
			med.S3HydrateSource = r.S3HydrateSource
		}
		if r.S3HydrateVerifiedKeys < med.S3HydrateVerifiedKeys {
			med.S3HydrateVerifiedKeys = r.S3HydrateVerifiedKeys
		}
		if r.P2PHydrateVerifiedKeys < med.P2PHydrateVerifiedKeys {
			med.P2PHydrateVerifiedKeys = r.P2PHydrateVerifiedKeys
		}
		if r.BaselineLeaderWriteLatency.Count <= 0 {
			med.BaselineLeaderWriteLatency.Count = 0
		}
		if r.S3LeaderWriteLatency.Count <= 0 {
			med.S3LeaderWriteLatency.Count = 0
		}
		if r.P2PLeaderWriteLatency.Count <= 0 {
			med.P2PLeaderWriteLatency.Count = 0
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

// -----------------------------------------------------------------------------
// Report Rendering & Export
// -----------------------------------------------------------------------------

// WriteJSON persists the M2SuiteReport as indented JSON.
func (r *M2SuiteReport) WriteJSON(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, raw, 0o644)
}

// WriteMarkdown persists the rendered Markdown scorecard.
func (r *M2SuiteReport) WriteMarkdown(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(r.RenderMarkdown()), 0o644)
}

// RenderMarkdown renders a concise, honest Markdown summary of all executed M2 cells.
func (r *M2SuiteReport) RenderMarkdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# M2 Sharding, Splits, Density & S3/R2 Seeding Benchmark Report\n\n")
	fmt.Fprintf(&b, "- Timestamp: `%s`\n", r.Timestamp.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Scale: `%s` | FSync: `%v` | Repeats: `%d` | Overall: **%s**\n\n",
		r.Scale, r.FSync, r.Repeats, passFail(r.Passed))

	if s := r.SplitLatency; s != nil {
		fmt.Fprintf(&b, "## Gate M2-G1: O(1) Online SplitBarrier & Cascading 1->32 Splits + Merges\n\n")
		fmt.Fprintf(&b, "| Dataset (MiB) | Concurrency | Splits / Merges | Peak->Final Ranges | Write ops/s | Split Pause p50 / p99 / p999 (ms) | Apply p99 (ms) | Lost / Failed | Contiguity | Porcupine | Gate |\n")
		fmt.Fprintf(&b, "|---:|---:|---|---|---:|---|---:|---|---|---|---|\n")
		fmt.Fprintf(&b, "| %.1f | %d | %d / %d | %d -> %d | %.1f | %.3f / %.3f / %.3f | %.3f | %d / %d | %d ok / %d err | `%s` | **%s** |\n\n",
			float64(s.DatasetBytes)/(1024*1024), s.Concurrency, s.SplitsExecuted, s.MergesExecuted,
			s.PeakRanges, s.FinalRanges, s.WriteOpsPerSec,
			s.SplitPauseLatency.P50MS, s.SplitPauseLatency.P99MS, s.SplitPauseLatency.P999MS,
			s.SplitBarrierApplyLatency.P99MS, s.LostWrites, s.FailedWrites,
			s.ContiguityChecks, s.ContiguityErrors, s.Linearizability.PorcupineStatus, passFail(s.GatePassed))
	}

	if d := r.Density2k; d != nil {
		fmt.Fprintf(&b, "## Gate M2-G2: SharedDB Multi-Range Density\n\n")
		fmt.Fprintf(&b, "| Mounted Ranges | Mount Time (ms) | Incremental RSS (MiB) | Final RSS (MiB) | Open FDs (Base -> Final) | Goroutines | RangeCache.Lookup (ns) | Probe Write Errors | Gate |\n")
		fmt.Fprintf(&b, "|---:|---:|---:|---:|---|---:|---:|---:|---|\n")
		fmt.Fprintf(&b, "| %d / %d | %.1f | %.2f | %.2f | %d -> %d | %d | %.1f | %d | **%s** |\n\n",
			d.MountedRanges, d.TargetRanges, d.MountDurationMS, d.IncrementalRSSMiB,
			float64(d.FinalRSSBytes)/(1024*1024), d.BaselineOpenFDs, d.FinalOpenFDs,
			d.Goroutines, d.RangeCacheLookupNS, d.WriteErrors, passFail(d.GatePassed))
	}

	if h := r.HorizontalScale; h != nil {
		fmt.Fprintf(&b, "## Gate M2-G3: Horizontal 3-Host Sharded Throughput\n\n")
		fmt.Fprintf(&b, "| Ranges | Primaries/Host | Unsharded ops/s (p99 ms) | Sharded ops/s (p99 ms) | Scale Factor | Errors / Lost | Gate |\n")
		fmt.Fprintf(&b, "|---:|---|---:|---:|---:|---|---|\n")
		fmt.Fprintf(&b, "| %d | %v | %.1f (%.2f) | %.1f (%.2f) | **%.2fx** | %d+%d / %d | **%s** |\n\n",
			h.ShardedRanges, h.PerHostPrimaries,
			h.UnshardedWriteOpsPerSec, h.UnshardedWriteLatency.P99MS,
			h.ShardedWriteOpsPerSec, h.ShardedWriteLatency.P99MS,
			h.ScaleFactor, h.UnshardedErrors, h.ShardedErrors, h.LostWrites, passFail(h.GatePassed))
	}

	if g := r.OffLeaderSeed; g != nil {
		fmt.Fprintf(&b, "## Gate M2-G4: Off-Leader S3/R2 Seeding vs P2P TCP Baseline\n\n")
		fmt.Fprintf(&b, "| Dataset (MiB) | Baseline Leader p99 (ms) | S3/R2 Leader p99 (ms) | S3/R2 Delta (%%) | Leader Snapshot Bytes (S3) | S3 Hydrate (MB/s) | P2P Leader p99 (ms) | P2P Delta (%%) | P2P Hydrate (MB/s) | Verified Keys (S3 / P2P) | Gate |\n")
		fmt.Fprintf(&b, "|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
		fmt.Fprintf(&b, "| %.1f | %.3f | %.3f | %+.2f%% | %d | %.1f | %.3f | %+.2f%% | %.1f | %d/%d / %d/%d | **%s** |\n\n",
			float64(g.DatasetBytes)/(1024*1024),
			g.BaselineLeaderWriteLatency.P99MS,
			g.S3LeaderWriteLatency.P99MS, g.LeaderP99DeltaPct,
			g.S3LeaderSnapshotBytesServed, g.S3HydrateMBPerSec,
			g.P2PLeaderWriteLatency.P99MS, g.P2PLeaderP99DeltaPct, g.P2PHydrateMBPerSec,
			g.S3HydrateVerifiedKeys, g.SeededKeys, g.P2PHydrateVerifiedKeys, g.SeededKeys, passFail(g.GatePassed))
	}
	return b.String()
}

const (
	m2DefaultSplitKeySpaceMax = 1_000_000
	m2MaxSplitKeySpace        = 99_999_999 // max 8-digit lexicographic key k/%08d (~128 GiB at 1,280 B/key)
)

// m2SplitKeySpace computes the seed key count, lexicographic keyspace ceiling,
// and strictly non-wrapping stride for M2-G1 so large -m2-split-bytes never
// silently overwrite earlier seed keys via modulo wrap.
func m2SplitKeySpace(datasetBytes int64, seedValSize int) (numSeedKeys, keySpaceMax, stride int, err error) {
	if seedValSize <= 0 {
		return 0, 0, 0, fmt.Errorf("invalid seedValSize %d", seedValSize)
	}
	n64 := datasetBytes / int64(seedValSize)
	if n64 < 256 {
		n64 = 256
	}
	if n64 > m2MaxSplitKeySpace {
		return 0, 0, 0, fmt.Errorf("dataset %d bytes requires %d seed keys, exceeding max 8-digit keyspace %d",
			datasetBytes, n64, m2MaxSplitKeySpace)
	}
	numSeedKeys = int(n64)
	keySpaceMax = m2DefaultSplitKeySpaceMax
	if numSeedKeys > keySpaceMax {
		keySpaceMax = numSeedKeys
	}
	stride = keySpaceMax / numSeedKeys
	if stride < 1 {
		stride = 1
	}
	return numSeedKeys, keySpaceMax, stride, nil
}

// validateM2RemoteG3Topology fails closed if the 3 remote M2-G3 nodes report
// duplicate/missing NodeIDs or overlapping/zero primary RangeIDs.
func validateM2RemoteG3Topology(stats []M2NodeStats) ([]int, [][]uint64, int, uint64, error) {
	if len(stats) != 3 {
		return nil, nil, 0, 0, fmt.Errorf("expected stats from 3 hosts, got %d", len(stats))
	}
	perHostPrimaries := make([]int, 3)
	hostRangeIDs := make([][]uint64, 3)
	seenNodes := make(map[uint64]int, 3)
	seenRanges := make(map[uint64]uint64, 32)
	var totalRanges int
	var unshardedRangeID uint64
	for i, st := range stats {
		if st.NodeID == 0 {
			return nil, nil, 0, 0, fmt.Errorf("host %d reported invalid NodeID=0", i+1)
		}
		if prevHost, dup := seenNodes[st.NodeID]; dup {
			return nil, nil, 0, 0, fmt.Errorf("duplicate NodeID %d reported by host %d and host %d", st.NodeID, prevHost, i+1)
		}
		seenNodes[st.NodeID] = i + 1
		for _, rid := range st.PrimaryRangeIDs {
			if rid == 0 {
				return nil, nil, 0, 0, fmt.Errorf("host %d (node %d) reported invalid primary RangeID=0", i+1, st.NodeID)
			}
			if prevNode, dup := seenRanges[rid]; dup {
				return nil, nil, 0, 0, fmt.Errorf("overlapping primary RangeID %d reported by node %d and node %d", rid, prevNode, st.NodeID)
			}
			seenRanges[rid] = st.NodeID
		}
		perHostPrimaries[i] = len(st.PrimaryRangeIDs)
		hostRangeIDs[i] = append([]uint64(nil), st.PrimaryRangeIDs...)
		totalRanges += len(st.PrimaryRangeIDs)
		if i == 0 && st.UnshardedRangeID > 0 {
			unshardedRangeID = st.UnshardedRangeID
		}
	}
	if totalRanges == 0 {
		return nil, nil, 0, 0, fmt.Errorf("no primary ranges reported across 3 hosts")
	}
	if unshardedRangeID == 0 {
		unshardedRangeID = 9001
	}
	return perHostPrimaries, hostRangeIDs, totalRanges, unshardedRangeID, nil
}

// guard unused math import if needed in future expansions.
var _ = math.IsNaN
