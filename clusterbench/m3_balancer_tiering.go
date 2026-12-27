package clusterbench

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"net/http"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	m3Gate1MinLatencyReduction         = 2.5
	m3Gate2MaxSkewPct                  = 10.0
	m3Gate3MaxMountFirstReadP99MS      = 75.0
	m3Gate4MinReclaimPct               = 85.0
	m3KVOpPutBatch                byte = 3
)

// M3Config configures executing the Milestone 3 two-speed auto-balancer and
// S3/R2 cold-tiering benchmark suite (Gates M3-G1..M3-G4).
type M3Config struct {
	Cells               []string      `json:"cells,omitempty"`
	Scale               Scale         `json:"scale,omitempty"`
	Concurrency         int           `json:"concurrency,omitempty"`
	Duration            time.Duration `json:"duration,omitempty"`
	FSync               bool          `json:"fsync"`
	DataRoot            string        `json:"data_root,omitempty"`
	PprofDir            string        `json:"pprof_dir,omitempty"`
	Repeats             int           `json:"repeats,omitempty"`
	FastLoopCadence     time.Duration `json:"fast_loop_cadence,omitempty"`
	SlowLoopCadence     time.Duration `json:"slow_loop_cadence,omitempty"`
	HotspotRanges       int           `json:"hotspot_ranges,omitempty"`
	ScaleOutRanges      int           `json:"scale_out_ranges,omitempty"`
	TieringRanges       int           `json:"tiering_ranges,omitempty"`
	ReclaimDatasetBytes int64         `json:"reclaim_dataset_bytes,omitempty"`
	SoakCycles          int           `json:"soak_cycles,omitempty"`
	S3PutLatency        time.Duration `json:"s3_put_latency,omitempty"`
	S3GetLatency        time.Duration `json:"s3_get_latency,omitempty"`
}

// M3MoveRecord records a single executed balancer lease transfer or replica
// migration for strict oscillation detection.
type M3MoveRecord struct {
	Cycle       int    `json:"cycle"`
	RangeID     string `json:"range_id"`
	Action      string `json:"action"` // "transfer_lease" | "move_replica"
	FromNodeID  string `json:"from_node_id"`
	ToNodeID    string `json:"to_node_id"`
	SteadyState bool   `json:"steady_state"`
}

// M3OscillationDetector catches any back-and-forth ping-ponging (A->B->A) or
// revisit cycle (A->B->C->A) on the same (RangeID, Action) pair across balancer
// cycles.
type M3OscillationDetector struct {
	mu                      sync.Mutex
	totalMoves              int
	oscillations            int
	steadyStateOscillations int
	reasons                 []string
	visited                 map[string]map[string]int
	lastEdge                map[string][2]string
}

// NewM3OscillationDetector creates a strict range-move oscillation detector.
func NewM3OscillationDetector() *M3OscillationDetector {
	return &M3OscillationDetector{
		visited:  make(map[string]map[string]int),
		lastEdge: make(map[string][2]string),
	}
}

// RecordMove inspects rec and returns (true, reason) if rec creates an
// immediate ping-pong reversal or revisits a previously evacuated node for the
// same (RangeID, Action).
func (d *M3OscillationDetector) RecordMove(rec M3MoveRecord) (bool, string) {
	d.mu.Lock()
	defer d.mu.Unlock()

	d.totalMoves++
	key := rec.RangeID + "|" + rec.Action
	vis, ok := d.visited[key]
	if !ok {
		vis = make(map[string]int)
		d.visited[key] = vis
	}

	var reason string
	if prev, hasPrev := d.lastEdge[key]; hasPrev && prev[0] == rec.ToNodeID && prev[1] == rec.FromNodeID {
		reason = fmt.Sprintf("cycle %d: immediate ping-pong %s %s %s->%s reversed previous %s->%s",
			rec.Cycle, rec.Action, rec.RangeID, rec.FromNodeID, rec.ToNodeID, prev[0], prev[1])
	} else if firstCycle, revisited := vis[rec.ToNodeID]; revisited {
		reason = fmt.Sprintf("cycle %d: revisit cycle %s %s %s->%s returned to node %s previously left at cycle %d",
			rec.Cycle, rec.Action, rec.RangeID, rec.FromNodeID, rec.ToNodeID, rec.ToNodeID, firstCycle)
	}

	if _, exists := vis[rec.FromNodeID]; !exists {
		vis[rec.FromNodeID] = rec.Cycle
	}
	d.lastEdge[key] = [2]string{rec.FromNodeID, rec.ToNodeID}

	if reason != "" {
		d.oscillations++
		if rec.SteadyState {
			d.steadyStateOscillations++
		}
		d.reasons = append(d.reasons, reason)
		return true, reason
	}
	return false, ""
}

// Oscillations returns the total number of detected oscillation moves.
func (d *M3OscillationDetector) Oscillations() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.oscillations
}

// SteadyStateOscillations returns oscillation moves detected after steady-state
// convergence began.
func (d *M3OscillationDetector) SteadyStateOscillations() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.steadyStateOscillations
}

// TotalMoves returns the total number of moves observed by the detector.
func (d *M3OscillationDetector) TotalMoves() int {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.totalMoves
}

// Reasons returns a copy of all recorded oscillation diagnostic strings.
func (d *M3OscillationDetector) Reasons() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, len(d.reasons))
	copy(out, d.reasons)
	return out
}

// M3ZipfHotspotResult captures Gate M3-G1 metrics (Fast Lease Loop Zipfian
// hotspot mitigation with 0 replica byte copies).
type M3ZipfHotspotResult struct {
	Ranges                 int              `json:"ranges"`
	Concurrency            int              `json:"concurrency"`
	FastLoopCadenceMS      int64            `json:"fast_loop_cadence_ms"`
	FastLoopCycles         int              `json:"fast_loop_cycles"`
	LeaseTransfers         int              `json:"lease_transfers"`
	ReplicaMoves           int              `json:"replica_moves"`
	ReplicaBytesCopied     uint64           `json:"replica_bytes_copied"`
	StreamsServed          uint64           `json:"streams_served"`
	OscillationMoves       int              `json:"oscillation_moves"`
	BeforePrimariesPerNode []int            `json:"before_primaries_per_node"`
	AfterPrimariesPerNode  []int            `json:"after_primaries_per_node"`
	BeforeQPSPerNode       []float64        `json:"before_qps_per_node"`
	AfterQPSPerNode        []float64        `json:"after_qps_per_node"`
	BeforeOpsPerSec        float64          `json:"before_ops_per_sec"`
	AfterOpsPerSec         float64          `json:"after_ops_per_sec"`
	BeforeLatency          M1LatencySummary `json:"before_latency"`
	AfterLatency           M1LatencySummary `json:"after_latency"`
	LatencyReductionFactor float64          `json:"latency_reduction_factor"`
	VerifiedWrites         int              `json:"verified_writes"`
	LostWrites             int64            `json:"lost_writes"`
	Errors                 int64            `json:"errors"`
	TelemetryValid         bool             `json:"telemetry_valid"`
	GatePassed             bool             `json:"gate_passed"`
}

// M3ScaleOutResult captures Gate M3-G2 metrics (3->5 online expansion, <10%
// byte & QPS skew convergence, 0 oscillation steady-state soak, and Porcupine
// linearizability across simultaneous Hot<->Cold tiering).
type M3ScaleOutResult struct {
	InitialNodes          int                   `json:"initial_nodes"`
	FinalNodes            int                   `json:"final_nodes"`
	Ranges                int                   `json:"ranges"`
	Concurrency           int                   `json:"concurrency"`
	ConvergenceCycles     int                   `json:"convergence_cycles"`
	SoakCycles            int                   `json:"soak_cycles"`
	SimulatedSoakSeconds  int                   `json:"simulated_soak_seconds"`
	SoakWallSeconds       float64               `json:"soak_wall_seconds"`
	SoakLiveQPSMaxSkewPct float64               `json:"soak_live_qps_max_skew_pct"`
	ReplicaMoves          int                   `json:"replica_moves"`
	LeaseTransfers        int                   `json:"lease_transfers"`
	StreamsServed         uint64                `json:"streams_served"`
	SteadyStateSoakMoves  int                   `json:"steady_state_soak_moves"`
	OscillationMoves      int                   `json:"oscillation_moves"`
	ConvergenceReversals  int                   `json:"convergence_reversals"`
	OscillationReasons    []string              `json:"oscillation_reasons,omitempty"`
	PreByteSkewPct        float64               `json:"pre_byte_skew_pct"`
	PostByteSkewPct       float64               `json:"post_byte_skew_pct"`
	PreQPSSkewPct         float64               `json:"pre_qps_skew_pct"`
	PostQPSSkewPct        float64               `json:"post_qps_skew_pct"`
	FinalReplicasPerNode  []int                 `json:"final_replicas_per_node"`
	FinalPrimariesPerNode []int                 `json:"final_primaries_per_node"`
	FinalBytesPerNode     []uint64              `json:"final_bytes_per_node"`
	FinalQPSPerNode       []float64             `json:"final_qps_per_node"`
	HotColdRoundTrips     int                   `json:"hot_cold_round_trips"`
	ColdPhaseReads        int64                 `json:"cold_phase_reads"`
	ColdPhaseWrites       int64                 `json:"cold_phase_writes"`
	ForegroundOps         int64                 `json:"foreground_ops"`
	ForegroundLatency     M1LatencySummary      `json:"foreground_latency"`
	VerifiedKeys          int                   `json:"verified_keys"`
	LostWrites            int64                 `json:"lost_writes"`
	Errors                int64                 `json:"errors"`
	Linearizability       LinearizabilityResult `json:"linearizability"`
	TelemetryValid        bool                  `json:"telemetry_valid"`
	GatePassed            bool                  `json:"gate_passed"`
}

// M3DiskUsagePoint records one stage on the NVMe reclamation curve.
type M3DiskUsagePoint struct {
	Stage          string  `json:"stage"`
	AllocatedBytes int64   `json:"allocated_bytes"`
	LogicalBytes   int64   `json:"logical_bytes"`
	FileCount      int     `json:"file_count"`
	ElapsedMS      float64 `json:"elapsed_ms"`
}

// M3ColdTieringReclaimResult captures Gates M3-G3 (Lazy Cold Mount +
// NodeColdCache warm hit rate/speedup) and M3-G4 (80% range demotion NVMe
// reclamation + concurrent cold Range-GET miss vs hot OLTP lock isolation).
type M3ColdTieringReclaimResult struct {
	TotalRanges                  int                `json:"total_ranges"`
	HotRanges                    int                `json:"hot_ranges"`
	DemotedRanges                int                `json:"demoted_ranges"`
	DemotedSharePct              float64            `json:"demoted_share_pct"`
	DatasetLogicalBytes          int64              `json:"dataset_logical_bytes"`
	DemotedLogicalBytes          int64              `json:"demoted_logical_bytes"`
	S3PutLatencyMS               float64            `json:"s3_put_latency_ms"`
	S3GetLatencyMS               float64            `json:"s3_get_latency_ms"`
	MountFullObjectGets          int64              `json:"mount_full_object_gets"`
	MountLatency                 M1LatencySummary   `json:"mount_latency"`
	MountFirstReadLatency        M1LatencySummary   `json:"mount_first_read_latency"`
	ColdMissRangeGets            int64              `json:"cold_miss_range_gets"`
	ColdMissLatency              M1LatencySummary   `json:"cold_miss_latency"`
	WarmRAMHits                  uint64             `json:"warm_ram_hits"`
	WarmDiskHits                 uint64             `json:"warm_disk_hits"`
	WarmCacheHits                uint64             `json:"warm_cache_hits"`
	WarmCacheMisses              uint64             `json:"warm_cache_misses"`
	WarmHitRatePct               float64            `json:"warm_hit_rate_pct"`
	WarmRAMHitLatency            M1LatencySummary   `json:"warm_ram_hit_latency"`
	WarmDiskHitLatency           M1LatencySummary   `json:"warm_disk_hit_latency"`
	WarmRAMSpeedup               float64            `json:"warm_ram_speedup"`
	WarmDiskSpeedup              float64            `json:"warm_disk_speedup"`
	BeforeDiskAllocatedBytes     int64              `json:"before_disk_allocated_bytes"`
	BeforeDiskLogicalBytes       int64              `json:"before_disk_logical_bytes"`
	AfterDiskAllocatedBytes      int64              `json:"after_disk_allocated_bytes"`
	AfterDiskLogicalBytes        int64              `json:"after_disk_logical_bytes"`
	ReclaimedDiskAllocatedBytes  int64              `json:"reclaimed_disk_allocated_bytes"`
	ReclaimedDiskLogicalBytes    int64              `json:"reclaimed_disk_logical_bytes"`
	ReclaimedPctOfDemoted        float64            `json:"reclaimed_pct_of_demoted"`
	ReclaimedLogicalPctOfDemoted float64            `json:"reclaimed_logical_pct_of_demoted"`
	ReclamationCurve             []M3DiskUsagePoint `json:"reclamation_curve,omitempty"`
	MaintenanceDurationMS        float64            `json:"maintenance_duration_ms"`
	RewritePasses                int                `json:"rewrite_passes"`
	ColdKeysRemainingInSharedDB  int                `json:"cold_keys_remaining_in_shared_db"`
	ExpectedHotKeys              int                `json:"expected_hot_keys"`
	VerifiedHotKeys              int                `json:"verified_hot_keys"`
	ExpectedColdKeys             int                `json:"expected_cold_keys"`
	VerifiedColdKeys             int                `json:"verified_cold_keys"`
	HotBaselineLatency           M1LatencySummary   `json:"hot_baseline_latency"`
	ConcurrentHotLatency         M1LatencySummary   `json:"concurrent_hot_latency"`
	ConcurrentColdLatency        M1LatencySummary   `json:"concurrent_cold_latency"`
	ConcurrentColdRangeGets      int64              `json:"concurrent_cold_range_gets"`
	MaintConcurrentHotLatency    M1LatencySummary   `json:"maint_concurrent_hot_latency"`
	ConcurrentHotP99DeltaPct     float64            `json:"concurrent_hot_p99_delta_pct"`
	ConcurrentHotErrors          int64              `json:"concurrent_hot_errors"`
	ConcurrentColdErrors         int64              `json:"concurrent_cold_errors"`
	TelemetryValid               bool               `json:"telemetry_valid"`
	GateM3G3Passed               bool               `json:"gate_m3_g3_passed"`
	GateM3G4Passed               bool               `json:"gate_m3_g4_passed"`
}

// M3SuiteReport aggregates all executed Milestone 3 benchmark cells.
type M3SuiteReport struct {
	Timestamp   time.Time                   `json:"timestamp"`
	Scale       Scale                       `json:"scale"`
	FSync       bool                        `json:"fsync"`
	Repeats     int                         `json:"repeats"`
	Cells       []string                    `json:"cells"`
	ZipfHotspot *M3ZipfHotspotResult        `json:"zipf_hotspot,omitempty"`
	ScaleOut    *M3ScaleOutResult           `json:"scale_out,omitempty"`
	ColdTiering *M3ColdTieringReclaimResult `json:"cold_tiering,omitempty"`
	PprofFiles  []string                    `json:"pprof_files,omitempty"`
	Passed      bool                        `json:"passed"`
}

// NormalizeM3CellName normalizes an M3 cell identifier ("M3-G1".."M3-G4").
func NormalizeM3CellName(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "M3-G1", "G1", "HOTSPOT", "ZIPF":
		return "M3-G1", nil
	case "M3-G2", "G2", "SCALEOUT", "SCALE-OUT":
		return "M3-G2", nil
	case "M3-G3", "G3", "COLDMOUNT", "LAZYMOUNT":
		return "M3-G3", nil
	case "M3-G4", "G4", "RECLAIM", "NVME":
		return "M3-G4", nil
	default:
		return "", fmt.Errorf("unknown M3 benchmark cell %q (expected M3-G1..M3-G4)", raw)
	}
}

// ValidateM3Config enforces fail-closed validation on M3Config.
func ValidateM3Config(cfg M3Config) error {
	cells := cfg.Cells
	if len(cells) == 0 {
		cells = []string{"M3-G1", "M3-G2", "M3-G3", "M3-G4"}
	}
	for _, raw := range cells {
		if _, err := NormalizeM3CellName(raw); err != nil {
			return err
		}
	}
	if cfg.Repeats < 0 {
		return fmt.Errorf("m3 config: Repeats must be >= 0, got %d", cfg.Repeats)
	}
	if cfg.Concurrency < 0 {
		return fmt.Errorf("m3 config: Concurrency must be >= 0, got %d", cfg.Concurrency)
	}
	if cfg.Duration < 0 {
		return fmt.Errorf("m3 config: Duration must be >= 0, got %v", cfg.Duration)
	}
	if cfg.FastLoopCadence < 0 {
		return fmt.Errorf("m3 config: FastLoopCadence must be >= 0, got %v", cfg.FastLoopCadence)
	}
	if cfg.SlowLoopCadence < 0 {
		return fmt.Errorf("m3 config: SlowLoopCadence must be >= 0, got %v", cfg.SlowLoopCadence)
	}
	if cfg.HotspotRanges < 0 {
		return fmt.Errorf("m3 config: HotspotRanges must be >= 0, got %d", cfg.HotspotRanges)
	}
	if cfg.HotspotRanges > 999 {
		return fmt.Errorf("m3 config: HotspotRanges must be <= 999 (r000/..r998/ prefix bound), got %d", cfg.HotspotRanges)
	}
	if cfg.ScaleOutRanges < 0 {
		return fmt.Errorf("m3 config: ScaleOutRanges must be >= 0, got %d", cfg.ScaleOutRanges)
	}
	if cfg.ScaleOutRanges > 990 {
		return fmt.Errorf("m3 config: ScaleOutRanges must be <= 990 (15-aligned + 1 tiering range within r000/..r999/ prefix bound), got %d", cfg.ScaleOutRanges)
	}
	if cfg.TieringRanges < 0 {
		return fmt.Errorf("m3 config: TieringRanges must be >= 0, got %d", cfg.TieringRanges)
	}
	if cfg.TieringRanges > 999 {
		return fmt.Errorf("m3 config: TieringRanges must be <= 999 (r000/..r998/ prefix bound), got %d", cfg.TieringRanges)
	}
	if cfg.ReclaimDatasetBytes < 0 {
		return fmt.Errorf("m3 config: ReclaimDatasetBytes must be >= 0, got %d", cfg.ReclaimDatasetBytes)
	}
	if cfg.SoakCycles < 0 {
		return fmt.Errorf("m3 config: SoakCycles must be >= 0, got %d", cfg.SoakCycles)
	}
	if cfg.S3PutLatency < 0 {
		return fmt.Errorf("m3 config: S3PutLatency must be >= 0, got %v", cfg.S3PutLatency)
	}
	if cfg.S3GetLatency < 0 {
		return fmt.Errorf("m3 config: S3GetLatency must be >= 0, got %v", cfg.S3GetLatency)
	}
	return nil
}

// ValidateM3Report enforces fail-closed integrity and safety checks over an
// M3SuiteReport (catching oscillations, replica byte copies during G1,
// Porcupine violations, full /objects/ GETs on cold mount, leftover cold keys,
// and un-reclaimed NVMe bytes).
func ValidateM3Report(rep *M3SuiteReport) error {
	if rep == nil {
		return fmt.Errorf("m3 report: nil report")
	}
	if len(rep.Cells) == 0 {
		return fmt.Errorf("m3 report: no cells recorded")
	}
	for _, cell := range rep.Cells {
		switch cell {
		case "M3-G1":
			r := rep.ZipfHotspot
			if r == nil {
				return fmt.Errorf("m3 report: missing M3-G1 ZipfHotspot result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m3 report: M3-G1 TelemetryValid=false")
			}
			if r.ReplicaBytesCopied != 0 || r.StreamsServed != 0 || r.ReplicaMoves != 0 {
				return fmt.Errorf("m3 report: M3-G1 must perform 0 replica byte copies (bytes=%d streams=%d replica_moves=%d)",
					r.ReplicaBytesCopied, r.StreamsServed, r.ReplicaMoves)
			}
			if r.OscillationMoves != 0 {
				return fmt.Errorf("m3 report: M3-G1 detected %d oscillation moves", r.OscillationMoves)
			}
			if r.Errors != 0 || r.LostWrites != 0 {
				return fmt.Errorf("m3 report: M3-G1 errors=%d lost=%d, want 0/0", r.Errors, r.LostWrites)
			}
			if r.BeforeLatency.Count <= 0 || r.AfterLatency.Count <= 0 || r.BeforeLatency.P99MS <= 0 || r.AfterLatency.P99MS <= 0 {
				return fmt.Errorf("m3 report: M3-G1 invalid latency samples before=%+v after=%+v", r.BeforeLatency, r.AfterLatency)
			}
		case "M3-G2":
			r := rep.ScaleOut
			if r == nil {
				return fmt.Errorf("m3 report: missing M3-G2 ScaleOut result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m3 report: M3-G2 TelemetryValid=false")
			}
			if r.InitialNodes != 3 || r.FinalNodes != 5 {
				return fmt.Errorf("m3 report: M3-G2 nodes %d->%d, want 3->5", r.InitialNodes, r.FinalNodes)
			}
			if r.OscillationMoves != 0 || r.SteadyStateSoakMoves != 0 {
				return fmt.Errorf("m3 report: M3-G2 oscillation=%d steady_soak_moves=%d, want 0/0",
					r.OscillationMoves, r.SteadyStateSoakMoves)
			}
			if r.Errors != 0 || r.LostWrites != 0 {
				return fmt.Errorf("m3 report: M3-G2 errors=%d lost=%d, want 0/0", r.Errors, r.LostWrites)
			}
			if r.ColdPhaseReads < 1 || r.ColdPhaseWrites < 1 {
				return fmt.Errorf("m3 report: M3-G2 cold-phase reads=%d writes=%d, want >= 1 each before promotion",
					r.ColdPhaseReads, r.ColdPhaseWrites)
			}
			if !r.Linearizability.Passed || r.Linearizability.PorcupineStatus != "ok" {
				return fmt.Errorf("m3 report: M3-G2 Porcupine failed (%s)", r.Linearizability.PorcupineStatus)
			}
		case "M3-G3":
			r := rep.ColdTiering
			if r == nil {
				return fmt.Errorf("m3 report: missing M3-G3 ColdTiering result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m3 report: M3-G3 TelemetryValid=false")
			}
			if r.MountFullObjectGets != 0 {
				return fmt.Errorf("m3 report: M3-G3 issued %d full /objects/ GETs during lazy cold mount, want 0", r.MountFullObjectGets)
			}
			if r.MountFirstReadLatency.Count <= 0 || r.ColdMissRangeGets <= 0 {
				return fmt.Errorf("m3 report: M3-G3 missing lazy mount or Range-GET telemetry (samples=%d range_gets=%d)",
					r.MountFirstReadLatency.Count, r.ColdMissRangeGets)
			}
		case "M3-G4":
			r := rep.ColdTiering
			if r == nil {
				return fmt.Errorf("m3 report: missing M3-G4 ColdTiering result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m3 report: M3-G4 TelemetryValid=false")
			}
			if r.BeforeDiskAllocatedBytes <= 0 || r.AfterDiskAllocatedBytes >= r.BeforeDiskAllocatedBytes || r.ReclaimedDiskAllocatedBytes <= 0 {
				return fmt.Errorf("m3 report: M3-G4 disk space not reclaimed (before=%d after=%d reclaimed=%d)",
					r.BeforeDiskAllocatedBytes, r.AfterDiskAllocatedBytes, r.ReclaimedDiskAllocatedBytes)
			}
			if r.ColdKeysRemainingInSharedDB != 0 {
				return fmt.Errorf("m3 report: M3-G4 %d demoted cold keys remain in SharedDB", r.ColdKeysRemainingInSharedDB)
			}
			if r.VerifiedHotKeys != r.ExpectedHotKeys || r.VerifiedColdKeys != r.ExpectedColdKeys || r.ExpectedColdKeys <= 0 {
				return fmt.Errorf("m3 report: M3-G4 key verification hot=%d/%d cold=%d/%d",
					r.VerifiedHotKeys, r.ExpectedHotKeys, r.VerifiedColdKeys, r.ExpectedColdKeys)
			}
			if r.ConcurrentHotErrors != 0 || r.ConcurrentColdErrors != 0 {
				return fmt.Errorf("m3 report: M3-G4 concurrent errors hot=%d cold=%d", r.ConcurrentHotErrors, r.ConcurrentColdErrors)
			}
		default:
			return fmt.Errorf("m3 report: unknown cell %q", cell)
		}
	}
	return nil
}

// RunM3Suite executes the selected M3 benchmark cells with optional repeated
// median aggregation and pprof capture.
func RunM3Suite(ctx context.Context, cfg M3Config) (*M3SuiteReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM3Config(cfg); err != nil {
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
		rawCells = []string{"M3-G1", "M3-G2", "M3-G3", "M3-G4"}
	}
	cells := make([]string, 0, len(rawCells))
	seen := make(map[string]struct{}, len(rawCells))
	for _, raw := range rawCells {
		c, err := NormalizeM3CellName(raw)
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

	report := &M3SuiteReport{
		Timestamp: time.Now().UTC(),
		Scale:     cfg.Scale,
		FSync:     cfg.FSync,
		Repeats:   cfg.Repeats,
		Cells:     cells,
		Passed:    true,
	}

	var firstErr error
	ranColdTiering := false
	for _, cell := range cells {
		switch cell {
		case "M3-G1":
			runs := make([]*M3ZipfHotspotResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM3ZipfHotspotCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M3-G1 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.ZipfHotspot = medianM3ZipfHotspot(runs)
				if !report.ZipfHotspot.GatePassed {
					report.Passed = false
				}
			}
		case "M3-G2":
			runs := make([]*M3ScaleOutResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM3ScaleOutCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M3-G2 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.ScaleOut = medianM3ScaleOut(runs)
				if !report.ScaleOut.GatePassed {
					report.Passed = false
				}
			}
		case "M3-G3", "M3-G4":
			if !ranColdTiering {
				ranColdTiering = true
				runs := make([]*M3ColdTieringReclaimResult, 0, cfg.Repeats)
				for i := 0; i < cfg.Repeats; i++ {
					res, err := RunM3ColdTieringReclaimCell(ctx, cfg)
					if err != nil {
						firstErr = fmt.Errorf("M3-G3/G4 run %d: %w", i+1, err)
						break
					}
					runs = append(runs, res)
				}
				if len(runs) > 0 {
					report.ColdTiering = medianM3ColdTieringReclaim(runs)
				}
			}
			if report.ColdTiering != nil {
				if cell == "M3-G3" && !report.ColdTiering.GateM3G3Passed {
					report.Passed = false
				}
				if cell == "M3-G4" && !report.ColdTiering.GateM3G4Passed {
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
			firstErr = fmt.Errorf("m3 pprof finalize: %w", perr)
		}
		report.PprofFiles = files
	}

	if firstErr != nil {
		report.Passed = false
		return report, firstErr
	}
	if err := ValidateM3Report(report); err != nil {
		report.Passed = false
		return report, err
	}
	return report, nil
}

// -----------------------------------------------------------------------------
// Shared M3 Helpers: Codec, Disk Usage, Counting S3 Backend, RangeNode Harness
// -----------------------------------------------------------------------------

func m3ScaleDefaults(cfg M3Config) (concurrency int, dur time.Duration, hotspotRanges, scaleOutRanges, tieringRanges int, reclaimBytes int64, soakCycles int, s3Put, s3Get time.Duration) {
	switch cfg.Scale {
	case ScaleFull:
		concurrency = 64
		dur = 6 * time.Second
		hotspotRanges = 18
		scaleOutRanges = 60
		tieringRanges = 20
		reclaimBytes = 4 << 30 // 4 GiB north-star dataset
		soakCycles = 30        // 30 x 10s = 5 minutes simulated fast-loop soak
	case ScaleMedium:
		concurrency = 48
		dur = 3 * time.Second
		hotspotRanges = 15
		scaleOutRanges = 60
		tieringRanges = 10
		reclaimBytes = 256 << 20 // 256 MiB
		soakCycles = 15
	default: // ScaleSmoke
		concurrency = 24
		dur = 800 * time.Millisecond
		hotspotRanges = 12
		scaleOutRanges = 60
		tieringRanges = 10
		reclaimBytes = 16 << 20 // 16 MiB
		soakCycles = 6
	}
	if cfg.Concurrency > 0 {
		concurrency = cfg.Concurrency
	}
	if cfg.Duration > 0 {
		dur = cfg.Duration
	}
	if cfg.HotspotRanges > 0 {
		hotspotRanges = cfg.HotspotRanges
	}
	if cfg.ScaleOutRanges > 0 {
		scaleOutRanges = cfg.ScaleOutRanges
	}
	if cfg.TieringRanges > 0 {
		tieringRanges = cfg.TieringRanges
	}
	if cfg.ReclaimDatasetBytes > 0 {
		reclaimBytes = cfg.ReclaimDatasetBytes
	}
	if cfg.SoakCycles > 0 {
		soakCycles = cfg.SoakCycles
	}
	s3Put = cfg.S3PutLatency
	if s3Put <= 0 {
		s3Put = 4 * time.Millisecond
	}
	s3Get = cfg.S3GetLatency
	if s3Get <= 0 {
		s3Get = 2 * time.Millisecond
	}
	return
}

func m3WorkDir(cfg M3Config, prefix string) (string, func(), error) {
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

type m3KVEntry struct {
	Key string
	Val []byte
}

// m3EncodeKVBatchPut encodes N key/value puts into one command payload so
// multi-GiB dataset seeding writes cleanly through PartitionHost.Propose
// without paying one Raft/WAL round-trip per key.
func m3EncodeKVBatchPut(entries []m3KVEntry) []byte {
	total := 6
	for _, e := range entries {
		total += 6 + len(e.Key) + len(e.Val)
	}
	buf := make([]byte, total)
	buf[0] = m2KVCommandVersionV1
	buf[1] = m3KVOpPutBatch
	binary.BigEndian.PutUint32(buf[2:6], uint32(len(entries)))
	off := 6
	for _, e := range entries {
		binary.BigEndian.PutUint16(buf[off:off+2], uint16(len(e.Key)))
		binary.BigEndian.PutUint32(buf[off+2:off+6], uint32(len(e.Val)))
		off += 6
		copy(buf[off:], e.Key)
		off += len(e.Key)
		copy(buf[off:], e.Val)
		off += len(e.Val)
	}
	return buf
}

func m3KVApplyFuncFactory(_ *treedb.DB) replication.ApplyFunc {
	return func(b treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
		if len(env.Payload) == 0 {
			return nil, nil
		}
		if len(env.Payload) >= 6 && env.Payload[0] == m2KVCommandVersionV1 && env.Payload[1] == m3KVOpPutBatch {
			count := int(binary.BigEndian.Uint32(env.Payload[2:6]))
			off := 6
			for i := 0; i < count; i++ {
				if off+6 > len(env.Payload) {
					return nil, fmt.Errorf("m3 kv batch: truncated header at item %d", i)
				}
				kLen := int(binary.BigEndian.Uint16(env.Payload[off : off+2]))
				vLen := int(binary.BigEndian.Uint32(env.Payload[off+2 : off+6]))
				off += 6
				if off+kLen+vLen > len(env.Payload) {
					return nil, fmt.Errorf("m3 kv batch: truncated entry %d", i)
				}
				k := env.Payload[off : off+kLen]
				off += kLen
				v := env.Payload[off : off+vLen]
				off += vLen
				if err := b.Set(k, v); err != nil {
					return nil, err
				}
			}
			return nil, nil
		}
		op, k, v, err := m2DecodeKVCommand(env.Payload)
		if err != nil {
			return nil, err
		}
		switch op {
		case m2KVOpPut:
			if err := b.Set(k, v); err != nil {
				return nil, err
			}
			// Return the original applied (Epoch, Index) so idempotent retries
			// that hit StateApplier's dedup cache still recover the true apply
			// position instead of the later no-op dedup Raft log index.
			var wmResp [16]byte
			binary.BigEndian.PutUint64(wmResp[0:8], env.Watermark.Epoch)
			binary.BigEndian.PutUint64(wmResp[8:16], env.Watermark.Index)
			return wmResp[:], nil
		case m2KVOpDelete:
			return nil, b.Delete(k)
		default:
			return nil, fmt.Errorf("m3 kv: unsupported op %d", op)
		}
	}
}

func m3AppliedWatermarkFromAppendResult(res virtuallog.AppendResult) (epoch, index uint64, ok bool) {
	if len(res.Response) == 16 {
		return binary.BigEndian.Uint64(res.Response[0:8]), binary.BigEndian.Uint64(res.Response[8:16]), true
	}
	if res.Duplicate {
		return 0, 0, false
	}
	return res.Watermark.Epoch, res.Watermark.Index, true
}

func m3CanBatchKV(env replication.CommandEnvelope) bool {
	if len(env.Payload) == 0 {
		return true
	}
	if len(env.Payload) >= 6 && env.Payload[0] == m2KVCommandVersionV1 && env.Payload[1] == m3KVOpPutBatch {
		return true
	}
	return M2CanBatchKV(env)
}

func m3RangeBounds(idx, total int) replication.RangeBounds {
	var start, end []byte
	if idx > 0 {
		start = []byte(fmt.Sprintf("r%03d/", idx))
	}
	if idx+1 < total {
		end = []byte(fmt.Sprintf("r%03d/", idx+1))
	}
	return replication.RangeBounds{StartKey: start, EndKey: end}
}

func m3RangeKeyPrefix(idx int) string {
	return fmt.Sprintf("r%03d/", idx)
}

type m3DiskUsage struct {
	AllocatedBytes int64
	LogicalBytes   int64
	FileCount      int
}

func measureM3DirDiskUsage(dir string) (m3DiskUsage, error) {
	var out m3DiskUsage
	err := filepath.WalkDir(dir, func(_ string, d fs.DirEntry, werr error) error {
		if werr != nil {
			if os.IsNotExist(werr) {
				return nil
			}
			return werr
		}
		if d.IsDir() {
			return nil
		}
		info, serr := d.Info()
		if serr != nil {
			if os.IsNotExist(serr) {
				return nil
			}
			return serr
		}
		out.FileCount++
		out.LogicalBytes += info.Size()
		if st, ok := info.Sys().(*syscall.Stat_t); ok && st != nil {
			out.AllocatedBytes += int64(st.Blocks) * 512
		} else {
			out.AllocatedBytes += info.Size()
		}
		return nil
	})
	return out, err
}

// m3CountingHTTPBackend embeds *objstore.HTTPBackend so all optional objstore
// interfaces (ConditionalBackend, GetWithETagBackend, VerifiedRangeBackend,
// DeleteBackend, StreamingPutBackend) are preserved while counting full-object
// vs HTTP Range GETs against /objects/.
type m3CountingHTTPBackend struct {
	*objstore.HTTPBackend
	fullObjectGets  atomic.Int64
	rangeObjectGets atomic.Int64
	metaGets        atomic.Int64
}

func newM3CountingHTTPBackend(baseURL string) *m3CountingHTTPBackend {
	tr := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     60 * time.Second,
	}
	cli := &http.Client{Transport: tr, Timeout: 60 * time.Second}
	return &m3CountingHTTPBackend{
		HTTPBackend: objstore.NewHTTPBackend(baseURL, cli, nil),
	}
}

func (b *m3CountingHTTPBackend) resetCounts() {
	b.fullObjectGets.Store(0)
	b.rangeObjectGets.Store(0)
	b.metaGets.Store(0)
}

func (b *m3CountingHTTPBackend) Get(ctx context.Context, key string) ([]byte, error) {
	if strings.Contains(key, "/objects/") {
		b.fullObjectGets.Add(1)
	} else {
		b.metaGets.Add(1)
	}
	return b.HTTPBackend.Get(ctx, key)
}

func (b *m3CountingHTTPBackend) GetWithETag(ctx context.Context, key string) ([]byte, string, error) {
	if strings.Contains(key, "/objects/") {
		b.fullObjectGets.Add(1)
	} else {
		b.metaGets.Add(1)
	}
	return b.HTTPBackend.GetWithETag(ctx, key)
}

func (b *m3CountingHTTPBackend) GetRange(ctx context.Context, key string, offset, length int64) ([]byte, error) {
	if strings.Contains(key, "/objects/") {
		b.rangeObjectGets.Add(1)
	}
	return b.HTTPBackend.GetRange(ctx, key, offset, length)
}

func (b *m3CountingHTTPBackend) GetRangeVerified(ctx context.Context, key string, offset, length, expectedSize int64, expectedETag string) (objstore.RangeResponse, error) {
	if strings.Contains(key, "/objects/") {
		b.rangeObjectGets.Add(1)
	}
	return b.HTTPBackend.GetRangeVerified(ctx, key, offset, length, expectedSize, expectedETag)
}

// m3HostedRange pairs one mounted range's Safekeeper Loglet and PartitionHost
// on an m3RangeNode so both lease transfers and live AddLearner/PromoteLearner/
// RemoveNode replica migrations can run directly.
type m3HostedRange struct {
	rangeID  rangedir.RangeID
	partID   string
	bounds   replication.RangeBounds
	skLoglet *safekeeper.Loglet
	host     *virtuallog.PartitionHost
	cold     bool
	coldDir  string
}

// m3RangeNode hosts one SharedDB + one GroupWALStore + one multiplexed
// TCPTransport + one safekeeper.Engine + one RangeMetricsCollector.
type m3RangeNode struct {
	nodeID    uint64
	name      string
	az        string
	dir       string
	db        *treedb.DB
	wal       *safekeeper.GroupWALStore
	transport *tcp.TCPTransport
	engine    *safekeeper.Engine
	metrics   *node.RangeMetricsCollector
	// reqSem optionally models per-node request concurrency capacity in M3-G1
	// when > 0 (nil = unbounded).
	reqSem chan struct{}

	mu      sync.RWMutex
	ranges  map[rangedir.RangeID]*m3HostedRange
	streams atomic.Uint64
}

func newM3RangeNode(nodeID uint64, az, dir string, fsync bool, engineWorkers int, reqConcurrency int) (*m3RangeNode, error) {
	dbDir := filepath.Join(dir, "db")
	walDir := filepath.Join(dir, "wal")
	if err := os.MkdirAll(dbDir, 0o755); err != nil {
		return nil, err
	}
	if err := os.MkdirAll(walDir, 0o755); err != nil {
		return nil, err
	}

	profile := treedb.ProfileFast
	if fsync {
		profile = treedb.ProfileDurable
	}
	dbOpts := treedb.OptionsFor(profile, dbDir)
	dbOpts.ValueLog.PointerThreshold = 64
	db, err := treedb.Open(dbOpts)
	if err != nil {
		return nil, fmt.Errorf("m3 node %d open db: %w", nodeID, err)
	}

	wal, err := safekeeper.OpenGroupWALStore(walDir, safekeeper.DiskWALOptions{
		DisableSync: !fsync,
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("m3 node %d open wal: %w", nodeID, err)
	}

	tr, err := tcp.NewTCPTransport(tcp.TCPConfig{
		ListenAddr: "127.0.0.1:0",
	})
	if err != nil {
		_ = wal.Close()
		_ = db.Close()
		return nil, fmt.Errorf("m3 node %d transport: %w", nodeID, err)
	}

	if engineWorkers <= 0 {
		engineWorkers = 4
	}
	eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
		LocalNodeID:  nodeID,
		Workers:      engineWorkers,
		TickInterval: 10 * time.Millisecond,
		WALStore:     wal,
		Transport:    tr,
	})
	if err != nil {
		_ = tr.Close()
		_ = wal.Close()
		_ = db.Close()
		return nil, fmt.Errorf("m3 node %d engine: %w", nodeID, err)
	}

	var sem chan struct{}
	if reqConcurrency > 0 {
		sem = make(chan struct{}, reqConcurrency)
	}

	return &m3RangeNode{
		nodeID:    nodeID,
		name:      fmt.Sprintf("n%d", nodeID),
		az:        az,
		dir:       dir,
		db:        db,
		wal:       wal,
		transport: tr,
		engine:    eng,
		metrics:   node.NewRangeMetricsCollector(node.RangeMetricsConfig{}),
		reqSem:    sem,
		ranges:    make(map[rangedir.RangeID]*m3HostedRange),
	}, nil
}

func (n *m3RangeNode) raftAddr() string {
	return n.transport.Addr()
}

func (n *m3RangeNode) openJoinLoglet(ctx context.Context, rangeID rangedir.RangeID, voterIDs []uint64) (*safekeeper.Loglet, error) {
	partID := rangeID.PartitionID()
	sk, err := n.engine.OpenLoglet(ctx, safekeeper.Config{
		PartitionID:   partID,
		Epoch:         1,
		LocalNodeID:   n.nodeID,
		NodeIDs:       voterIDs,
		Join:          true,
		Transport:     n.transport,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  50,
		HeartbeatTick: 2,
	})
	if err != nil {
		return nil, fmt.Errorf("node %d open join loglet %s: %w", n.nodeID, partID, err)
	}
	return sk, nil
}

func (n *m3RangeNode) attachJoinedHost(ctx context.Context, rangeID rangedir.RangeID, bounds replication.RangeBounds, sk *safekeeper.Loglet) (*m3HostedRange, error) {
	partID := rangeID.PartitionID()
	bCopy := bounds.Clone()
	h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                n.name,
		SharedDB:               n.db,
		RangeBounds:            &bCopy,
		RangeEpoch:             1,
		Loglet:                 sk,
		ApplyFuncFactory:       m3KVApplyFuncFactory,
		CanBatchApply:          m3CanBatchKV,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		_ = sk.Close()
		return nil, fmt.Errorf("node %d open joined host %s: %w", n.nodeID, partID, err)
	}
	hr := &m3HostedRange{
		rangeID:  rangeID,
		partID:   partID,
		bounds:   bCopy,
		skLoglet: sk,
		host:     h,
	}
	n.mu.Lock()
	n.ranges[rangeID] = hr
	n.mu.Unlock()
	return hr, nil
}

func (n *m3RangeNode) mountRange(ctx context.Context, rangeID rangedir.RangeID, bounds replication.RangeBounds, voterIDs []uint64, join bool) (*m3HostedRange, error) {
	partID := rangeID.PartitionID()
	skCfg := safekeeper.Config{
		PartitionID:   partID,
		Epoch:         1,
		LocalNodeID:   n.nodeID,
		NodeIDs:       voterIDs,
		Join:          join,
		Transport:     n.transport,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  50,
		HeartbeatTick: 2,
	}
	if !join && len(voterIDs) == 1 {
		skCfg.InitialCampaignNodeID = n.nodeID
	}
	sk, err := n.engine.OpenLoglet(ctx, skCfg)
	if err != nil {
		return nil, fmt.Errorf("node %d open loglet %s: %w", n.nodeID, partID, err)
	}
	if !join && len(voterIDs) == 1 {
		if _, err := sk.WaitLeader(ctx); err != nil {
			_ = sk.Close()
			return nil, fmt.Errorf("node %d wait leader %s: %w", n.nodeID, partID, err)
		}
	}
	bCopy := bounds.Clone()
	h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                n.name,
		SharedDB:               n.db,
		RangeBounds:            &bCopy,
		RangeEpoch:             1,
		Loglet:                 sk,
		ApplyFuncFactory:       m3KVApplyFuncFactory,
		CanBatchApply:          m3CanBatchKV,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		_ = sk.Close()
		return nil, fmt.Errorf("node %d open host %s: %w", n.nodeID, partID, err)
	}

	hr := &m3HostedRange{
		rangeID:  rangeID,
		partID:   partID,
		bounds:   bCopy,
		skLoglet: sk,
		host:     h,
	}
	n.mu.Lock()
	n.ranges[rangeID] = hr
	n.mu.Unlock()
	return hr, nil
}

func (n *m3RangeNode) getRange(rangeID rangedir.RangeID) *m3HostedRange {
	n.mu.RLock()
	hr := n.ranges[rangeID]
	n.mu.RUnlock()
	return hr
}

func (n *m3RangeNode) replaceRangeHost(rangeID rangedir.RangeID, h *virtuallog.PartitionHost, cold bool, coldDir string) {
	n.mu.Lock()
	if hr, ok := n.ranges[rangeID]; ok {
		hr.host = h
		hr.cold = cold
		hr.coldDir = coldDir
	}
	n.mu.Unlock()
}

func (n *m3RangeNode) replaceRangeHostAndLoglet(rangeID rangedir.RangeID, sk *safekeeper.Loglet, h *virtuallog.PartitionHost, cold bool, coldDir string) {
	n.mu.Lock()
	if hr, ok := n.ranges[rangeID]; ok {
		hr.skLoglet = sk
		hr.host = h
		hr.cold = cold
		hr.coldDir = coldDir
	}
	n.mu.Unlock()
}

func (n *m3RangeNode) removeRange(ctx context.Context, rangeID rangedir.RangeID, purge bool) error {
	n.mu.Lock()
	hr, ok := n.ranges[rangeID]
	if ok {
		delete(n.ranges, rangeID)
	}
	n.mu.Unlock()
	if !ok || hr == nil {
		return nil
	}
	if hr.host != nil {
		_ = hr.host.Close()
	}
	if hr.skLoglet != nil {
		_ = hr.skLoglet.Close()
	}
	if purge {
		_, err := replication.PurgeRangeKeys(ctx, n.db, hr.bounds, hr.partID, replication.RangeSnapshotCutOptions{
			Bounds:                  hr.bounds.Clone(),
			UseSystemRangeNamespace: true,
		})
		return err
	}
	return nil
}

func (n *m3RangeNode) close() {
	n.mu.Lock()
	items := make([]*m3HostedRange, 0, len(n.ranges))
	for _, hr := range n.ranges {
		items = append(items, hr)
	}
	n.ranges = make(map[rangedir.RangeID]*m3HostedRange)
	n.mu.Unlock()

	for _, hr := range items {
		if hr.host != nil {
			_ = hr.host.Close()
		}
		if hr.skLoglet != nil {
			_ = hr.skLoglet.Close()
		}
	}
	if n.engine != nil {
		_ = n.engine.Close()
	}
	if n.transport != nil {
		_ = n.transport.Close()
	}
	if n.wal != nil {
		_ = n.wal.Close()
	}
	if n.db != nil {
		_ = n.db.Close()
	}
}

func m3TransferLeadership(ctx context.Context, nodes []*m3RangeNode, voterIDs []uint64, rangeID rangedir.RangeID, targetID uint64) error {
	byID := make(map[uint64]*m3RangeNode, len(nodes))
	for _, n := range nodes {
		byID[n.nodeID] = n
	}
	deadline := time.Now().Add(8 * time.Second)
	for time.Now().Before(deadline) {
		tctx, cancel := context.WithTimeout(ctx, 1500*time.Millisecond)
		var wg sync.WaitGroup
		succeeded := atomic.Bool{}
		for _, vid := range voterIDs {
			nd := byID[vid]
			if nd == nil {
				continue
			}
			hr := nd.getRange(rangeID)
			if hr == nil || hr.host == nil {
				continue
			}
			wg.Add(1)
			go func(h *virtuallog.PartitionHost) {
				defer wg.Done()
				if err := h.TransferLeadership(tctx, targetID); err == nil {
					succeeded.Store(true)
					cancel()
				}
			}(hr.host)
		}
		wg.Wait()
		cancel()
		if succeeded.Load() {
			// Ensure target's SharedDB is linearly caught up to the committed Raft watermark.
			if dst := byID[targetID]; dst != nil {
				if hr := dst.getRange(rangeID); hr != nil && hr.host != nil {
					rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
					rerr := hr.host.Read(rctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(*treedb.DB) error { return nil })
					rcancel()
					if rerr == nil {
						return nil
					}
				}
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	return fmt.Errorf("m3 transfer leadership for range %d -> node %d timed out", rangeID, targetID)
}

func m3SkewPct(vals []float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	var sum float64
	for _, v := range vals {
		sum += v
	}
	mean := sum / float64(len(vals))
	if mean <= 0 {
		return 0
	}
	var maxDev float64
	for _, v := range vals {
		dev := math.Abs(v-mean) / mean * 100.0
		if dev > maxDev {
			maxDev = dev
		}
	}
	return maxDev
}

func m3ZipfCDF(n int, s float64) []float64 {
	cdf := make([]float64, n)
	var sum float64
	for i := 0; i < n; i++ {
		w := 1.0 / math.Pow(float64(i+1), s)
		sum += w
		cdf[i] = sum
	}
	for i := range cdf {
		cdf[i] /= sum
	}
	return cdf
}

func m3SampleZipf(rng *rand.Rand, cdf []float64) int {
	u := rng.Float64()
	idx := sort.SearchFloat64s(cdf, u)
	if idx >= len(cdf) {
		return len(cdf) - 1
	}
	return idx
}

func parseM3NodeID(name string) (uint64, error) {
	trimmed := strings.TrimPrefix(strings.TrimSpace(name), "n")
	var id uint64
	_, err := fmt.Sscanf(trimmed, "%d", &id)
	if err != nil || id == 0 {
		return 0, fmt.Errorf("invalid node name %q", name)
	}
	return id, nil
}

// -----------------------------------------------------------------------------
// Gate M3-G1: Fast Hotspot Mitigation (Fast Lease Loop, 0 Replica Byte Copies)
// -----------------------------------------------------------------------------

// RunM3ZipfHotspotCell boots a 3-node multi-range cluster with all R range
// leaseholders initially pinned to Node 1, runs skewed Zipfian multi-range
// OLTP traffic, runs controlplane.PlanFastLeaseBalance across Fast Lease Loop
// cycles (zero replica byte copies), and measures the resulting p99 latency
// reduction factor.
func RunM3ZipfHotspotCell(ctx context.Context, cfg M3Config) (*M3ZipfHotspotResult, error) {
	if err := ValidateM3Config(cfg); err != nil {
		return nil, err
	}
	concurrency, dur, numRanges, _, _, _, _, _, _ := m3ScaleDefaults(cfg)
	if numRanges < 6 {
		numRanges = 6
	}
	if numRanges%3 != 0 {
		numRanges = ((numRanges + 2) / 3) * 3
	}
	fastCadence := cfg.FastLoopCadence
	if fastCadence <= 0 {
		fastCadence = 10 * time.Second
	}

	rootDir, cleanup, err := m3WorkDir(cfg, "m3-g1-hotspot")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// Model 3 nodes with equal per-node Raft/request concurrency budgets so a
	// 1-node hotspot genuinely queues while 3-node balanced leaseholders unlock
	// 3x parallel cluster capacity (zero artificial sleeps).
	perNodeCap := 2
	nodes := make([]*m3RangeNode, 3)
	azs := []string{"az-1", "az-2", "az-3"}
	for i := 0; i < 3; i++ {
		nd, err := newM3RangeNode(uint64(i+1), azs[i], filepath.Join(rootDir, fmt.Sprintf("n%d", i+1)), cfg.FSync, 2, perNodeCap)
		if err != nil {
			for j := 0; j < i; j++ {
				nodes[j].close()
			}
			return nil, err
		}
		nodes[i] = nd
	}
	defer func() {
		for _, nd := range nodes {
			nd.close()
		}
	}()

	for _, nd := range nodes {
		for _, peer := range nodes {
			if peer.nodeID != nd.nodeID {
				nd.transport.AddPeer(peer.nodeID, peer.raftAddr())
			}
		}
	}

	nonce := m2RunNonce()
	bounds := make([]replication.RangeBounds, numRanges)
	primaries := make([]atomic.Uint64, numRanges) // 1..3
	allVoters := []uint64{1, 2, 3}
	const seedKeysPerRange = 16
	seedVal := bytes.Repeat([]byte("z"), 256)

	for rIdx := 0; rIdx < numRanges; rIdx++ {
		rid := rangedir.RangeID(rIdx + 1)
		b := m3RangeBounds(rIdx, numRanges)
		bounds[rIdx] = b
		var mwg sync.WaitGroup
		errs := make(chan error, 3)
		for _, nd := range nodes {
			mwg.Add(1)
			go func(n *m3RangeNode) {
				defer mwg.Done()
				if _, merr := n.mountRange(ctx, rid, b, allVoters, false); merr != nil {
					errs <- merr
				}
			}(nd)
		}
		mwg.Wait()
		close(errs)
		for merr := range errs {
			return nil, merr
		}
		// Pin ALL range leaders initially onto Node 1.
		if err := m3TransferLeadership(ctx, nodes, allVoters, rid, 1); err != nil {
			return nil, fmt.Errorf("m3-g1 initial pin range %d to n1: %w", rid, err)
		}
		primaries[rIdx].Store(1)

		// Seed initial keys on Node 1 so reads hit real persisted KV rows.
		entries := make([]m3KVEntry, seedKeysPerRange)
		for k := 0; k < seedKeysPerRange; k++ {
			entries[k] = m3KVEntry{
				Key: fmt.Sprintf("%s%s-seed-%03d", m3RangeKeyPrefix(rIdx), nonce, k),
				Val: seedVal,
			}
		}
		hr1 := nodes[0].getRange(rid)
		if _, err := hr1.host.Propose(ctx, fmt.Sprintf("seed-%s-%d", nonce, rid), m3EncodeKVBatchPut(entries), nil); err != nil {
			return nil, fmt.Errorf("m3-g1 seed range %d: %w", rid, err)
		}
		for _, nd := range nodes {
			nd.metrics.RegisterRange(uint64(rid), rid.PartitionID(), 1, uint64(seedKeysPerRange*len(seedVal)))
		}
	}

	zipfCDF := m3ZipfCDF(numRanges, 1.05)
	type committedEntry struct {
		epoch uint64
		index uint64
		val   []byte
	}
	var (
		committedMu sync.Mutex
		committed   = make(map[string]committedEntry, 2048)
		writeSeq    atomic.Uint64
		totalErrs   atomic.Int64
	)

	// Measure single-node saturated capacity (250ms warmup on n1) so Before
	// and After windows run the EXACT SAME coordinated-omission-free open-loop
	// Zipfian offered arrival rate (~98% of single-node capacity = ~33% of
	// balanced 3-node capacity!).
	runZipfWindow := func(label string, winDur time.Duration, offeredRateOps float64) (M1LatencySummary, float64, []float64, []float64, []float64) {
		perRangeReads := make([]atomic.Int64, numRanges)
		perRangeWrites := make([]atomic.Int64, numRanges)
		perNodeOps := make([]atomic.Int64, 3)

		var latMu sync.Mutex
		lats := make([]time.Duration, 0, 4096)

		type scheduledReq struct {
			scheduledAt time.Time
			rIdx        int
			isWrite     bool
			seedSlot    int
		}

		// Open-loop arrival channel when offeredRateOps > 0 (coordinated-omission-free);
		// closed-loop calibration when offeredRateOps <= 0.
		var reqCh chan scheduledReq
		stopCh := make(chan struct{})
		tStart := time.Now()
		var prodWG sync.WaitGroup
		if offeredRateOps > 0 {
			reqCh = make(chan scheduledReq, 4096)
			prodWG.Add(1)
			go func() {
				defer prodWG.Done()
				defer close(reqCh)
				rng := rand.New(rand.NewSource(tStart.UnixNano() ^ 0x51a7))
				intervalNS := float64(time.Second) / offeredRateOps
				if intervalNS < 1000 {
					intervalNS = 1000
				}
				deadline := tStart.Add(winDur)
				for i := 0; ; i++ {
					sched := tStart.Add(time.Duration(float64(i) * intervalNS))
					if sched.After(deadline) {
						return
					}
					if wait := time.Until(sched); wait > 0 {
						select {
						case <-time.After(wait):
						case <-ctx.Done():
							return
						}
					}
					req := scheduledReq{
						scheduledAt: sched,
						rIdx:        m3SampleZipf(rng, zipfCDF),
						isWrite:     rng.Intn(100) < 20,
						seedSlot:    rng.Intn(seedKeysPerRange),
					}
					select {
					case reqCh <- req:
					case <-ctx.Done():
						return
					}
				}
			}()
		}

		execReq := func(req scheduledReq, localLats *[]time.Duration) {
			rIdx := req.rIdx
			rid := rangedir.RangeID(rIdx + 1)
			nodeID := primaries[rIdx].Load()
			nd := nodes[nodeID-1]
			hr := nd.getRange(rid)
			if hr == nil || hr.host == nil {
				totalErrs.Add(1)
				return
			}

			// Acquire node's bounded request slot (real per-node concurrency queueing).
			if nd.reqSem != nil {
				select {
				case nd.reqSem <- struct{}{}:
				case <-ctx.Done():
					return
				}
			}

			svcStart := time.Now()
			var opErr error
			if req.isWrite {
				seq := writeSeq.Add(1)
				k := fmt.Sprintf("%s%s-%s-w-%d", m3RangeKeyPrefix(rIdx), nonce, label, seq)
				v := []byte(fmt.Sprintf("val-%s-%d", label, seq))
				wctx, wcancel := context.WithTimeout(ctx, 5*time.Second)
				propRes, perr := hr.host.ProposeWithRangeCheck(wctx, 1, []byte(k), fmt.Sprintf("id-%s-%d", nonce, seq), M2EncodeKVPut(k, v), nil)
				opErr = perr
				wcancel()
				if opErr == nil {
					perRangeWrites[rIdx].Add(1)
					nd.metrics.RecordWrite(uint64(rid), nd.az, uint64(len(k)+len(v)), uint64(time.Since(svcStart).Nanoseconds()))
					committedMu.Lock()
					cur, exists := committed[k]
					if !exists || propRes.Watermark.Epoch > cur.epoch || (propRes.Watermark.Epoch == cur.epoch && propRes.Watermark.Index > cur.index) {
						committed[k] = committedEntry{
							epoch: propRes.Watermark.Epoch,
							index: propRes.Watermark.Index,
							val:   v,
						}
					}
					committedMu.Unlock()
				}
			} else {
				k := fmt.Sprintf("%s%s-seed-%03d", m3RangeKeyPrefix(rIdx), nonce, req.seedSlot)
				rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
				opErr = hr.host.Read(rctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
					got, gerr := db.Get([]byte(k))
					if gerr != nil || len(got) == 0 {
						return fmt.Errorf("missing seed key %s: err=%v len=%d", k, gerr, len(got))
					}
					return nil
				})
				rcancel()
				if opErr == nil {
					perRangeReads[rIdx].Add(1)
					nd.metrics.RecordRead(uint64(rid), nd.az, uint64(time.Since(svcStart).Nanoseconds()))
				}
			}

			if nd.reqSem != nil {
				<-nd.reqSem
			}
			if opErr != nil {
				totalErrs.Add(1)
				return
			}
			perNodeOps[nodeID-1].Add(1)
			*localLats = append(*localLats, time.Since(req.scheduledAt))
		}

		var wg sync.WaitGroup
		for w := 0; w < concurrency; w++ {
			wg.Add(1)
			go func(wid int) {
				defer wg.Done()
				rng := rand.New(rand.NewSource(int64(wid+1)*7919 + tStart.UnixNano()))
				localLats := make([]time.Duration, 0, 256)
				if reqCh != nil {
					for req := range reqCh {
						execReq(req, &localLats)
					}
				} else {
					for {
						select {
						case <-stopCh:
							latMu.Lock()
							lats = append(lats, localLats...)
							latMu.Unlock()
							return
						default:
						}
						execReq(scheduledReq{
							scheduledAt: time.Now(),
							rIdx:        m3SampleZipf(rng, zipfCDF),
							isWrite:     rng.Intn(100) < 20,
							seedSlot:    rng.Intn(seedKeysPerRange),
						}, &localLats)
					}
				}
				latMu.Lock()
				lats = append(lats, localLats...)
				latMu.Unlock()
			}(w)
		}

		if reqCh != nil {
			prodWG.Wait()
			wg.Wait()
		} else {
			select {
			case <-time.After(winDur):
			case <-ctx.Done():
			}
			close(stopCh)
			wg.Wait()
		}
		elapsed := time.Since(tStart).Seconds()
		if elapsed <= 0 {
			elapsed = 1e-6
		}

		nodeQPS := make([]float64, 3)
		var totalOps int64
		for i := 0; i < 3; i++ {
			c := perNodeOps[i].Load()
			totalOps += c
			nodeQPS[i] = float64(c) / elapsed
		}
		rReadQPS := make([]float64, numRanges)
		rWriteQPS := make([]float64, numRanges)
		for i := 0; i < numRanges; i++ {
			rReadQPS[i] = float64(perRangeReads[i].Load()) / elapsed
			rWriteQPS[i] = float64(perRangeWrites[i].Load()) / elapsed
		}
		return ComputeM1LatencySummary(lats), float64(totalOps) / elapsed, nodeQPS, rReadQPS, rWriteQPS
	}

	// Calibrate single-node capacity briefly, then drive BOTH Before and After
	// windows at a matched open-loop offered Zipfian rate equal to 1.08x of
	// single-node capacity (~36% of 3-node capacity -> overloaded on 1 node,
	// comfortably uncongested across 3 balanced nodes!).
	_, calOps, _, _, _ := runZipfWindow("cal", 250*time.Millisecond, 0)
	offeredRate := calOps * 1.08
	if offeredRate < 200 {
		offeredRate = 200
	}

	// Phase 1: Baseline window with ALL R leaseholders pinned to Node 1.
	beforeLat, beforeOps, beforeNodeQPS, rReadQPS, rWriteQPS := runZipfWindow("before", dur, offeredRate)
	beforePrimaries := []int{numRanges, 0, 0}

	// Phase 2: Run REAL controlplane.PlanFastLeaseBalance across Fast Lease Loop
	// cycles using the measured per-range QPS telemetry from Phase 1.
	now := time.Now().UTC()
	st := controlplane.NewClusterState()
	const diskCap = uint64(100 << 30)
	for _, nd := range nodes {
		st.Nodes[nd.name] = &controlplane.NodeInfo{
			NodeID:             nd.name,
			AZ:                 nd.az,
			Addr:               nd.raftAddr(),
			SafekeeperAddr:     nd.raftAddr(),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 1000,
			DiskUsedBytes:      uint64(numRanges) * uint64(seedKeysPerRange*len(seedVal)),
			DiskCapacityBytes:  diskCap,
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}
	pastMove := now.Add(-10 * time.Minute)
	for rIdx := 0; rIdx < numRanges; rIdx++ {
		rid := rangedir.RangeID(rIdx + 1)
		pid := rid.PartitionID()
		st.Partitions[pid] = &controlplane.PartitionDescriptor{
			PartitionID:       pid,
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     "n1",
			ReplicaNodeIDs:    []string{"n2", "n3"},
			SafekeeperNodeIDs: []string{"n1", "n2", "n3"},
			State:             controlplane.PartitionActive,
			LastMovedAt:       pastMove,
			LastWriteAt:       now,
			WriteOpsPerSec:    rWriteQPS[rIdx],
			RangeLoad: &controlplane.RangeLoadStats{
				RangeID:            uint64(rid),
				PartitionID:        pid,
				RangeEpoch:         1,
				ApproxSizeBytes:    uint64(seedKeysPerRange * len(seedVal)),
				ReadQPS10s:         rReadQPS[rIdx],
				ReadQPS5m:          rReadQPS[rIdx],
				WriteQPS10s:        rWriteQPS[rIdx],
				WriteQPS5m:         rWriteQPS[rIdx],
				LastActiveUnixNano: now.UnixNano(),
			},
			Version: 1,
		}
	}

	abCfg := controlplane.DefaultAutoBalancerConfig()
	abCfg.FastLoopCadence = fastCadence

	det := NewM3OscillationDetector()
	var leaseTransfers, replicaMoves, fastCycles int
	var replicaBytesCopied uint64

	for cycle := 1; cycle <= 16; cycle++ {
		now = now.Add(abCfg.FastLoopCadence)
		actions := controlplane.PlanFastLeaseBalance(st, now, abCfg)
		if len(actions) == 0 {
			break
		}
		fastCycles++
		for _, act := range actions {
			if act.Type != controlplane.ActionTransferLease {
				replicaMoves++
				replicaBytesCopied += uint64(seedKeysPerRange * len(seedVal))
				continue
			}
			part := st.Partitions[act.PartitionID]
			if part == nil {
				return nil, fmt.Errorf("m3-g1: planner emitted unknown partition %q", act.PartitionID)
			}
			targetID, err := parseM3NodeID(act.NewNodeID)
			if err != nil {
				return nil, err
			}
			rid := rangedir.RangeID(part.RangeLoad.RangeID)
			rIdx := int(rid - 1)

			det.RecordMove(M3MoveRecord{
				Cycle:      cycle,
				RangeID:    act.PartitionID,
				Action:     string(act.Type),
				FromNodeID: part.PrimaryNodeID,
				ToNodeID:   act.NewNodeID,
			})

			// Execute REAL O(1) Raft leadership transfer with 0 replica byte copies!
			if err := m3TransferLeadership(ctx, nodes, allVoters, rid, targetID); err != nil {
				return nil, fmt.Errorf("m3-g1 transfer range %s -> %s: %w", act.PartitionID, act.NewNodeID, err)
			}
			primaries[rIdx].Store(targetID)
			leaseTransfers++

			// Reflect committed transfer in ClusterState.
			oldPrimary := part.PrimaryNodeID
			for i, rep := range part.ReplicaNodeIDs {
				if rep == act.NewNodeID {
					part.ReplicaNodeIDs[i] = oldPrimary
					break
				}
			}
			part.PrimaryNodeID = act.NewNodeID
			part.Epoch++
			part.LastMovedAt = now
			part.Version++
		}
	}

	// Phase 3: Re-measure exact same offered Zipfian workload after Fast Lease Loop.
	afterLat, afterOps, afterNodeQPS, _, _ := runZipfWindow("after", dur, offeredRate)

	afterPrimaries := make([]int, 3)
	for rIdx := 0; rIdx < numRanges; rIdx++ {
		p := primaries[rIdx].Load()
		if p >= 1 && p <= 3 {
			afterPrimaries[p-1]++
		}
	}

	var streamsServed uint64
	for _, nd := range nodes {
		streamsServed += nd.streams.Load()
	}

	// Phase 4: 100% readback verification of every committed write on current leaseholders.
	var lostWrites int64
	verifiedWrites := 0
	committedMu.Lock()
	for k, want := range committed {
		var rIdx int
		if _, serr := fmt.Sscanf(k, "r%03d/", &rIdx); serr != nil || rIdx < 0 || rIdx >= numRanges {
			lostWrites++
			continue
		}
		rid := rangedir.RangeID(rIdx + 1)
		pID := primaries[rIdx].Load()
		hr := nodes[pID-1].getRange(rid)
		if hr == nil || hr.host == nil {
			lostWrites++
			continue
		}
		rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
		rerr := hr.host.Read(rctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
			got, gerr := db.Get([]byte(k))
			if gerr != nil || !bytes.Equal(got, want.val) {
				return fmt.Errorf("mismatch key %s", k)
			}
			return nil
		})
		rcancel()
		if rerr != nil {
			lostWrites++
		} else {
			verifiedWrites++
		}
	}
	committedMu.Unlock()

	var reduction float64
	if afterLat.P99MS > 0 {
		reduction = beforeLat.P99MS / afterLat.P99MS
	}
	errs := totalErrs.Load()
	osc := det.Oscillations()
	telValid := beforeLat.Count > 0 && afterLat.Count > 0 && beforeLat.P99MS > 0 && afterLat.P99MS > 0 && leaseTransfers > 0
	gatePassed := telValid &&
		reduction >= m3Gate1MinLatencyReduction &&
		replicaMoves == 0 &&
		replicaBytesCopied == 0 &&
		streamsServed == 0 &&
		osc == 0 &&
		errs == 0 &&
		lostWrites == 0

	return &M3ZipfHotspotResult{
		Ranges:                 numRanges,
		Concurrency:            concurrency,
		FastLoopCadenceMS:      fastCadence.Milliseconds(),
		FastLoopCycles:         fastCycles,
		LeaseTransfers:         leaseTransfers,
		ReplicaMoves:           replicaMoves,
		ReplicaBytesCopied:     replicaBytesCopied,
		StreamsServed:          streamsServed,
		OscillationMoves:       osc,
		BeforePrimariesPerNode: beforePrimaries,
		AfterPrimariesPerNode:  afterPrimaries,
		BeforeQPSPerNode:       beforeNodeQPS,
		AfterQPSPerNode:        afterNodeQPS,
		BeforeOpsPerSec:        beforeOps,
		AfterOpsPerSec:         afterOps,
		BeforeLatency:          beforeLat,
		AfterLatency:           afterLat,
		LatencyReductionFactor: reduction,
		VerifiedWrites:         verifiedWrites,
		LostWrites:             lostWrites,
		Errors:                 errs,
		TelemetryValid:         telValid,
		GatePassed:             gatePassed,
	}, nil
}

// -----------------------------------------------------------------------------
// Gate M3-G2: 3->5 Online Scale-Out Convergence, Zero Thrash & Porcupine
//             Linearizability Across Simultaneous Hot<->Cold Tiering
// -----------------------------------------------------------------------------

// RunM3ScaleOutCell starts a live 3-node RF=3 cluster, dynamically expands it
// online to 5 nodes while foreground OLTP traffic runs continuously and a
// designated range undergoes simultaneous Hot->Cold->Hot tiering via S3Sim and
// NodeColdCache, converges byte & QPS skew to <10%, runs a steady-state soak
// asserting 0 oscillation moves, and verifies Porcupine linearizability over
// the entire recorded history.
func RunM3ScaleOutCell(ctx context.Context, cfg M3Config) (*M3ScaleOutResult, error) {
	if err := ValidateM3Config(cfg); err != nil {
		return nil, err
	}
	concurrency, _, _, numRanges, _, _, soakCycles, s3Put, s3Get := m3ScaleDefaults(cfg)
	if numRanges < 15 {
		numRanges = 15
	}
	if numRanges%15 != 0 {
		numRanges = ((numRanges + 14) / 15) * 15 // divisible by both 3 and 5
	}
	fastCadence := cfg.FastLoopCadence
	if fastCadence <= 0 {
		fastCadence = 10 * time.Second
	}
	slowCadence := cfg.SlowLoopCadence
	if slowCadence <= 0 {
		slowCadence = 60 * time.Second
	}
	fgWorkers := concurrency
	if fgWorkers > 16 {
		fgWorkers = 16 // keep Porcupine history check fast and crisp
	}
	if fgWorkers < 4 {
		fgWorkers = 4
	}

	rootDir, cleanup, err := m3WorkDir(cfg, "m3-g2-scaleout")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// Boot initial 3-node cluster across distinct failure domains so 3->5
	// scale-out preserves 3-domain anti-affinity AND allows full convergence.
	nodes := make([]*m3RangeNode, 5)
	azs := []string{"az-1", "az-2", "az-3", "az-4", "az-5"}
	for i := 0; i < 3; i++ {
		nd, err := newM3RangeNode(uint64(i+1), azs[i], filepath.Join(rootDir, fmt.Sprintf("n%d", i+1)), cfg.FSync, 4, 0)
		if err != nil {
			for j := 0; j < i; j++ {
				nodes[j].close()
			}
			return nil, err
		}
		nodes[i] = nd
	}
	defer func() {
		for _, nd := range nodes {
			if nd != nil {
				nd.close()
			}
		}
	}()

	initVoters := []uint64{1, 2, 3}
	for i := 0; i < 3; i++ {
		for j := 0; j < 3; j++ {
			if i != j {
				nodes[i].transport.AddPeer(nodes[j].nodeID, nodes[j].raftAddr())
			}
		}
	}

	// Start real TCP S3Sim + NodeColdCache for simultaneous Hot<->Cold tiering
	// during the 3->5 scale-out!
	s3sim, err := NewS3Sim(S3SimConfig{PutLatency: s3Put, GetLatency: s3Get})
	if err != nil {
		return nil, fmt.Errorf("m3-g2 start s3sim: %w", err)
	}
	defer func() { _ = s3sim.Close() }()
	countingS3 := newM3CountingHTTPBackend(s3sim.URL())

	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  8 << 20,
		DiskDir:         filepath.Join(rootDir, "cold-cache"),
		DiskBudgetBytes: 32 << 20,
		BlockSize:       64 << 10,
		PrefetchBlocks:  1,
	})
	if err != nil {
		return nil, fmt.Errorf("m3-g2 node cold cache: %w", err)
	}
	defer func() { _ = coldCache.Close() }()

	metaStore := virtuallog.NewMemoryRangeTierMetadataStore(nil)
	coldMountBase := filepath.Join(rootDir, "cold-mounts")
	tierPrefix := "m3-g2-tier-" + m2RunNonce()

	// Track per-range live routing + voter membership.
	type liveRange struct {
		mu        sync.RWMutex
		rangeID   rangedir.RangeID
		partID    string
		bounds    replication.RangeBounds
		primaryID uint64
		voters    []uint64
		sizeBytes uint64
		tiering   bool
		coldHost  *virtuallog.PartitionHost
		coldDir   string
		tierEpoch uint64
	}

	nonce := m2RunNonce()
	// Allocate numRanges RF=3 ranges for 3->5 AutoBalancer convergence PLUS 1
	// dedicated range (index numRanges) hosted on n1 that undergoes live
	// Hot->Cold->Hot tiering simultaneously under the same Porcupine history!
	totalRanges := numRanges + 1
	liveRanges := make([]*liveRange, totalRanges)
	const seedKeysPerRange = 12
	seedVal := bytes.Repeat([]byte("s"), 512)
	const approxRangeBytes = uint64(64 << 10) // 64 KiB nominal uniform range size

	tierRangeIdx := numRanges

	for rIdx := 0; rIdx < totalRanges; rIdx++ {
		rid := rangedir.RangeID(rIdx + 1)
		b := m3RangeBounds(rIdx, totalRanges)
		primaryID := uint64((rIdx % 3) + 1)
		if rIdx == tierRangeIdx {
			primaryID = 1
		}
		lr := &liveRange{
			rangeID:   rid,
			partID:    rid.PartitionID(),
			bounds:    b,
			primaryID: primaryID,
			voters:    []uint64{1, 2, 3},
			sizeBytes: approxRangeBytes,
			tiering:   rIdx == tierRangeIdx,
			tierEpoch: 1,
		}
		liveRanges[rIdx] = lr

		if lr.tiering {
			// Mount the tiering range as a single-node Hot host on n1 so
			// DemoteRangeToCold -> Cold reads/writes -> PromoteRangeToHot runs
			// cleanly alongside the 3->5 scale-out of all RF=3 ranges!
			if _, err := nodes[0].mountRange(ctx, rid, b, []uint64{1}, false); err != nil {
				return nil, fmt.Errorf("m3-g2 mount tiering range %d: %w", rid, err)
			}
			lr.voters = []uint64{1}
			if _, err := metaStore.CompareAndSwapRangeTier(ctx, lr.partID, "", virtuallog.RangeTierRecord{
				RangeID:     lr.partID,
				PartitionID: lr.partID,
				Tier:        virtuallog.TierHotSafekeeper,
				Epoch:       1,
				RangeEpoch:  1,
				UpdatedAt:   time.Now().UTC(),
			}); err != nil {
				return nil, fmt.Errorf("m3-g2 seed tier meta: %w", err)
			}
		} else {
			var mwg sync.WaitGroup
			errs := make(chan error, 3)
			for i := 0; i < 3; i++ {
				mwg.Add(1)
				go func(nd *m3RangeNode) {
					defer mwg.Done()
					if _, merr := nd.mountRange(ctx, rid, b, initVoters, false); merr != nil {
						errs <- merr
					}
				}(nodes[i])
			}
			mwg.Wait()
			close(errs)
			for merr := range errs {
				return nil, merr
			}
			if err := m3TransferLeadership(ctx, nodes[:3], lr.voters, rid, primaryID); err != nil {
				return nil, fmt.Errorf("m3-g2 initial leader range %d: %w", rid, err)
			}
		}

		entries := make([]m3KVEntry, seedKeysPerRange)
		for k := 0; k < seedKeysPerRange; k++ {
			entries[k] = m3KVEntry{
				Key: fmt.Sprintf("%s%s-init-%02d", m3RangeKeyPrefix(rIdx), nonce, k),
				Val: seedVal,
			}
		}
		hrP := nodes[primaryID-1].getRange(rid)
		if _, err := hrP.host.Propose(ctx, fmt.Sprintf("init-%s-%d", nonce, rid), m3EncodeKVBatchPut(entries), nil); err != nil {
			return nil, fmt.Errorf("m3-g2 seed range %d: %w", rid, err)
		}
	}

	// Build ClusterState reflecting the 3-node cluster BEFORE adding n4 & n5.
	now := time.Now().UTC()
	st := controlplane.NewClusterState()
	const diskCap = uint64(100 << 30)
	for i := 0; i < 3; i++ {
		st.Nodes[nodes[i].name] = &controlplane.NodeInfo{
			NodeID:             nodes[i].name,
			AZ:                 nodes[i].az,
			Addr:               nodes[i].raftAddr(),
			SafekeeperAddr:     nodes[i].raftAddr(),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 1000,
			DiskUsedBytes:      uint64(numRanges) * approxRangeBytes,
			DiskCapacityBytes:  diskCap,
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}
	pastMove := now.Add(-10 * time.Minute)
	const perRangeWriteQPS = 100.0
	const perRangeReadQPS = 200.0
	for rIdx := 0; rIdx < numRanges; rIdx++ {
		lr := liveRanges[rIdx]
		pName := fmt.Sprintf("n%d", lr.primaryID)
		var reps []string
		for _, v := range lr.voters {
			if v != lr.primaryID {
				reps = append(reps, fmt.Sprintf("n%d", v))
			}
		}
		sks := make([]string, 0, len(lr.voters))
		for _, v := range lr.voters {
			sks = append(sks, fmt.Sprintf("n%d", v))
		}
		st.Partitions[lr.partID] = &controlplane.PartitionDescriptor{
			PartitionID:       lr.partID,
			Tier:              controlplane.TierHot,
			Epoch:             1,
			PrimaryNodeID:     pName,
			ReplicaNodeIDs:    reps,
			SafekeeperNodeIDs: sks,
			State:             controlplane.PartitionActive,
			LastMovedAt:       pastMove,
			LastWriteAt:       now,
			WriteOpsPerSec:    perRangeWriteQPS,
			RangeLoad: &controlplane.RangeLoadStats{
				RangeID:            uint64(lr.rangeID),
				PartitionID:        lr.partID,
				RangeEpoch:         1,
				ApproxSizeBytes:    lr.sizeBytes,
				ReadQPS10s:         perRangeReadQPS,
				ReadQPS5m:          perRangeReadQPS,
				WriteQPS10s:        perRangeWriteQPS,
				WriteQPS5m:         perRangeWriteQPS,
				LastActiveUnixNano: now.UnixNano(),
			},
			Version: 1,
		}
	}

	// Bring nodes n4 and n5 online dynamically!
	for i := 3; i < 5; i++ {
		nd, err := newM3RangeNode(uint64(i+1), azs[i], filepath.Join(rootDir, fmt.Sprintf("n%d", i+1)), cfg.FSync, 4, 0)
		if err != nil {
			return nil, fmt.Errorf("m3-g2 boot node %d: %w", i+1, err)
		}
		nodes[i] = nd
	}
	// Wire full 5-node TCP peer mesh across all 5 live transports.
	for i := 0; i < 5; i++ {
		for j := 0; j < 5; j++ {
			if i != j {
				nodes[i].transport.AddPeer(nodes[j].nodeID, nodes[j].raftAddr())
			}
		}
	}
	for i := 3; i < 5; i++ {
		st.Nodes[nodes[i].name] = &controlplane.NodeInfo{
			NodeID:             nodes[i].name,
			AZ:                 nodes[i].az,
			Addr:               nodes[i].raftAddr(),
			SafekeeperAddr:     nodes[i].raftAddr(),
			Role:               controlplane.NodeRoleCombined,
			CapacityPartitions: 1000,
			DiskUsedBytes:      0,
			DiskCapacityBytes:  diskCap,
			LastHeartbeat:      now,
			Health:             controlplane.NodeHealthy,
		}
	}

	computeStateSkew := func(cur *controlplane.ClusterState) (byteSkew, qpsSkew float64, repCounts, priCounts []int, nodeBytes []uint64, nodeQPS []float64) {
		repCounts = make([]int, 5)
		priCounts = make([]int, 5)
		nodeBytes = make([]uint64, 5)
		nodeQPS = make([]float64, 5)
		bFloat := make([]float64, 5)
		for _, part := range cur.Partitions {
			if part == nil {
				continue
			}
			var sz uint64 = approxRangeBytes
			var qps float64 = perRangeWriteQPS + perRangeReadQPS
			if part.RangeLoad != nil {
				if part.RangeLoad.ApproxSizeBytes > 0 {
					sz = part.RangeLoad.ApproxSizeBytes
				}
				qps = part.RangeLoad.WriteQPS10s + part.RangeLoad.ReadQPS10s
			}
			if pid, err := parseM3NodeID(part.PrimaryNodeID); err == nil && pid >= 1 && pid <= 5 {
				priCounts[pid-1]++
				repCounts[pid-1]++
				nodeBytes[pid-1] += sz
				nodeQPS[pid-1] += qps
			}
			for _, rep := range part.ReplicaNodeIDs {
				if rid, err := parseM3NodeID(rep); err == nil && rid >= 1 && rid <= 5 {
					repCounts[rid-1]++
					nodeBytes[rid-1] += sz
				}
			}
		}
		for i := 0; i < 5; i++ {
			bFloat[i] = float64(nodeBytes[i])
		}
		return m3SkewPct(bFloat), m3SkewPct(nodeQPS), repCounts, priCounts, nodeBytes, nodeQPS
	}

	preByteSkew, preQPSSkew, _, _, _, _ := computeStateSkew(st)

	// Start continuous foreground OLTP workers recording EVERY operation into
	// Porcupine HistoryRecorder across BOTH the 3->5 scale-out AND the
	// simultaneous Hot<->Cold tiering range!
	history := NewHistoryRecorder(4096)
	type expectedKVEntry struct {
		epoch uint64
		index uint64
		val   string
	}
	rangeFGReads := make([]atomic.Int64, totalRanges)
	rangeFGWrites := make([]atomic.Int64, totalRanges)
	var (
		fgOps          atomic.Int64
		fgErrs         atomic.Int64
		coldHostReads  atomic.Int64
		coldHostWrites atomic.Int64
		opSeq          atomic.Uint64
		latMu          sync.Mutex
		fgLats         = make([]time.Duration, 0, 4096)
		expectedMu     sync.Mutex
		expectedKV     = make(map[string]expectedKVEntry, 1024)
		stopFG         = make(chan struct{})
		fgWG           sync.WaitGroup
		stopFGOnce     sync.Once
	)
	stopFGWorkers := func() {
		stopFGOnce.Do(func() {
			close(stopFG)
			fgWG.Wait()
		})
	}
	defer stopFGWorkers()
	const hotKeySlotsPerRange = 3 // bounded keyspace per range for crisp Porcupine verification

	for w := 0; w < fgWorkers; w++ {
		fgWG.Add(1)
		go func(wid int) {
			defer fgWG.Done()
			rng := rand.New(rand.NewSource(int64(wid+1)*104729 + time.Now().UnixNano()))
			localLats := make([]time.Duration, 0, 256)
			for {
				select {
				case <-stopFG:
					latMu.Lock()
					fgLats = append(fgLats, localLats...)
					latMu.Unlock()
					return
				default:
				}
				// Hit both balanced RF=3 ranges and the simultaneous Hot<->Cold tiering range!
				rIdx := rng.Intn(totalRanges)
				if wid == 0 {
					rIdx = tierRangeIdx // dedicate worker 0 to hammer the live Hot<->Cold tiering range!
				}
				lr := liveRanges[rIdx]
				keySlot := rng.Intn(hotKeySlotsPerRange)
				key := fmt.Sprintf("%s%s-fg-%d", m3RangeKeyPrefix(rIdx), nonce, keySlot)
				isPut := rng.Intn(100) < 55

				callNS := time.Now().UnixNano()
				opStart := time.Now()
				var (
					outcome    = OutcomeOK
					valStr     string
					gotStr     string
					found      bool
					lastErr    error
					attempted  bool
					succeeded  bool
					propRes    virtuallog.AppendResult
					opUsedCold bool
					idempKey   = fmt.Sprintf("m3g2-%s-%d", nonce, opSeq.Add(1))
				)
				if isPut {
					valStr = fmt.Sprintf("v-%d-%d", wid, opSeq.Add(1))
				}

				// Bound foreground retries by wall clock (10s) rather than a small
				// attempt count: fast-failing transient errors (ErrClosed / ErrNotLeader)
				// during simultaneous Hot<->Cold tiering or Raft leader handoff under
				// -race on 2-vCPU CI runners can burn 60x25ms in ~1.5s before the
				// transitioning range finishes mounting/electing. Derive each attempt
				// context from retryCtx so an active call never exceeds the 10s budget.
				retryCtx, retryCancel := context.WithTimeout(ctx, 10*time.Second)
				for retryCtx.Err() == nil {
					lr.mu.RLock()
					var targetHost *virtuallog.PartitionHost
					var usedCold bool
					if lr.coldHost != nil {
						targetHost = lr.coldHost
						usedCold = true
					} else if nd := nodes[lr.primaryID-1]; nd != nil {
						if hr := nd.getRange(lr.rangeID); hr != nil {
							targetHost = hr.host
						}
					}
					lr.mu.RUnlock()
					if targetHost == nil {
						select {
						case <-retryCtx.Done():
						case <-time.After(25 * time.Millisecond):
						}
						continue
					}

					opCtx, opCancel := context.WithTimeout(retryCtx, 4*time.Second)
					attempted = true
					if isPut {
						propRes, lastErr = targetHost.Propose(opCtx, idempKey, M2EncodeKVPut(key, []byte(valStr)), nil)
					} else {
						lastErr = targetHost.Read(opCtx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
							raw, gerr := db.Get([]byte(key))
							if gerr != nil {
								return gerr
							}
							if raw != nil {
								gotStr = string(raw)
								found = true
							} else {
								gotStr = ""
								found = false
							}
							return nil
						})
					}
					opCancel()
					if lastErr == nil {
						opUsedCold = usedCold
						succeeded = true
						break
					}
					select {
					case <-retryCtx.Done():
					case <-time.After(25 * time.Millisecond):
					}
				}
				retryCancel()

				retNS := time.Now().UnixNano()
				if !succeeded {
					if isPut && attempted {
						outcome = OutcomeAmbiguous
					} else {
						outcome = OutcomeErr
					}
					fgErrs.Add(1)
				} else {
					fgOps.Add(1)
					localLats = append(localLats, time.Since(opStart))
					if isPut {
						rangeFGWrites[rIdx].Add(1)
						if opUsedCold {
							coldHostWrites.Add(1)
						}
						appliedEpoch, appliedIndex, hasAppliedWM := m3AppliedWatermarkFromAppendResult(propRes)
						if hasAppliedWM {
							expectedMu.Lock()
							cur, exists := expectedKV[key]
							if !exists || appliedEpoch > cur.epoch || (appliedEpoch == cur.epoch && appliedIndex > cur.index) {
								expectedKV[key] = expectedKVEntry{
									epoch: appliedEpoch,
									index: appliedIndex,
									val:   valStr,
								}
							}
							expectedMu.Unlock()
						}
					} else {
						rangeFGReads[rIdx].Add(1)
						if opUsedCold {
							coldHostReads.Add(1)
						}
					}
				}
				rec := OpRecord{
					ClientID: wid,
					Key:      key,
					StartNS:  callNS,
					EndNS:    retNS,
					Outcome:  outcome,
				}
				if isPut {
					rec.Kind = OpPut
					rec.InVal = valStr
				} else {
					rec.Kind = OpGet
					rec.OutVal = gotStr
					rec.OutFound = found
				}
				history.Record(rec)
				time.Sleep(2 * time.Millisecond)
			}
		}(w)
	}

	// Launch simultaneous Hot -> Cold -> Hot tiering on tierRangeIdx in parallel
	// with the 3->5 AutoBalancer convergence!
	tierCtx, tierCancel := context.WithCancel(ctx)
	var (
		tierErrCh         = make(chan error, 1)
		hotColdRoundTrips atomic.Int32
		tierWaitOnce      sync.Once
		tierErr           error
	)
	waitTier := func(cancelFirst bool) error {
		if cancelFirst {
			tierCancel()
		}
		tierWaitOnce.Do(func() {
			tierErr = <-tierErrCh
			tierCancel()
		})
		return tierErr
	}
	go func() {
		lr := liveRanges[tierRangeIdx]
		rangePrefix, perr := virtuallog.RangeObjStorePrefix(tierPrefix, lr.partID)
		if perr != nil {
			tierErrCh <- perr
			return
		}
		stageOpts := treedb.OptionsFor(treedb.ProfileDurable, "")
		stageOpts.ValueLog.PointerThreshold = 64

		// Wait briefly for foreground ops to hit the hot range first.
		select {
		case <-time.After(40 * time.Millisecond):
		case <-tierCtx.Done():
			tierErrCh <- tierCtx.Err()
			return
		}

		lr.mu.Lock()
		hotHR := nodes[0].getRange(lr.rangeID)
		lr.mu.Unlock()

		// 1. Demote Hot -> Cold (Epoch 1 -> 2).
		demRes, derr := virtuallog.DemoteRangeToCold(tierCtx, virtuallog.DemoteRangeConfig{
			Enabled:          true,
			RangeID:          lr.partID,
			Host:             hotHR.host,
			Backend:          countingS3,
			Prefix:           tierPrefix,
			MetaStore:        metaStore,
			ColdCache:        coldCache,
			ColdMountBaseDir: coldMountBase,
			StageDBOptions:   &stageOpts,
			ColdDBOptions:    &stageOpts,
			PrefetchBlocks:   1,
			ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				return s3cas.Open(fctx, s3cas.Config{
					PartitionID:    lr.partID,
					Epoch:          nextEpoch,
					OwnerID:        nodes[0].name,
					Prefix:         rangePrefix,
					Backend:        countingS3,
					MaxWALSegments: 16,
				})
			},
		})
		if derr != nil {
			tierErrCh <- fmt.Errorf("m3-g2 simultaneous DemoteRangeToCold: %w", derr)
			return
		}
		lr.mu.Lock()
		lr.coldHost = demRes.ColdHost
		lr.coldDir = demRes.ColdMountDir
		lr.tierEpoch = demRes.MetaRecord.Epoch
		nodes[0].replaceRangeHost(lr.rangeID, demRes.ColdHost, true, demRes.ColdMountDir)
		lr.mu.Unlock()

		// Serve live foreground cold reads & cold s3cas writes for at least 80ms
		// and until >= 1 cold read AND >= 1 cold write succeed on demRes.ColdHost
		// (bounded 2s deadline) before promoting back to Hot!
		coldMinUntil := time.Now().Add(80 * time.Millisecond)
		coldDeadline := time.Now().Add(2 * time.Second)
		for {
			nowCheck := time.Now()
			if !nowCheck.Before(coldMinUntil) && coldHostReads.Load() >= 1 && coldHostWrites.Load() >= 1 {
				break
			}
			if nowCheck.After(coldDeadline) {
				tierErrCh <- fmt.Errorf("m3-g2 cold phase timed out before observing >=1 cold read and >=1 cold write (reads=%d writes=%d)",
					coldHostReads.Load(), coldHostWrites.Load())
				return
			}
			select {
			case <-time.After(10 * time.Millisecond):
			case <-tierCtx.Done():
				tierErrCh <- tierCtx.Err()
				return
			}
		}

		// 2. Promote Cold -> Hot (Epoch 2 -> 3) back onto SharedDB!
		var newSK *safekeeper.Loglet
		promRes, perr := virtuallog.PromoteRangeToHot(tierCtx, virtuallog.PromoteRangeConfig{
			Enabled:          true,
			RangeID:          lr.partID,
			ColdHost:         demRes.ColdHost,
			ColdMountDir:     demRes.ColdMountDir,
			SharedDB:         nodes[0].db,
			MetaStore:        metaStore,
			OwnerID:          nodes[0].name,
			ApplyFuncFactory: m3KVApplyFuncFactory,
			CanBatchApply:    m3CanBatchKV,
			ColdCache:        coldCache,
			HotLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				sk, serr := nodes[0].engine.OpenLoglet(fctx, safekeeper.Config{
					PartitionID:           lr.partID,
					Epoch:                 nextEpoch,
					LocalNodeID:           1,
					NodeIDs:               []uint64{1},
					InitialCampaignNodeID: 1,
					Transport:             nodes[0].transport,
					TickInterval:          10 * time.Millisecond,
					ElectionTick:          50,
					HeartbeatTick:         2,
				})
				if serr != nil {
					return nil, serr
				}
				newSK = sk
				return sk, nil
			},
		})
		if perr != nil {
			tierErrCh <- fmt.Errorf("m3-g2 simultaneous PromoteRangeToHot: %w", perr)
			return
		}
		lr.mu.Lock()
		lr.coldHost = nil
		lr.coldDir = ""
		lr.tierEpoch = promRes.MetaRecord.Epoch
		nodes[0].replaceRangeHostAndLoglet(lr.rangeID, newSK, promRes.HotHost, false, "")
		lr.mu.Unlock()
		hotColdRoundTrips.Add(1)
		tierErrCh <- nil
	}()
	defer func() {
		_ = waitTier(true)
	}()

	// Execute live 3->5 AutoBalancer convergence using REAL unmodified
	// controlplane.DefaultAutoBalancerConfig() with strict Priority 3A
	// (PlanFastLeaseBalance) before Priority 3B (PlanSlowReplicaRebalance)!
	abCfg := controlplane.DefaultAutoBalancerConfig()
	abCfg.FastLoopCadence = fastCadence
	abCfg.SlowLoopCadence = slowCadence

	det := NewM3OscillationDetector()
	var replicaMoves, leaseTransfers, convCycles int

	execMoveReplica := func(act controlplane.PlannedAction, cycle int) error {
		part := st.Partitions[act.PartitionID]
		if part == nil {
			return fmt.Errorf("unknown partition %q", act.PartitionID)
		}
		oldID, err := parseM3NodeID(act.OldNodeID)
		if err != nil {
			return err
		}
		newID, err := parseM3NodeID(act.NewNodeID)
		if err != nil {
			return err
		}
		rid := rangedir.RangeID(part.RangeLoad.RangeID)
		lr := liveRanges[rid-1]
		if lr.tiering {
			return nil
		}

		det.RecordMove(M3MoveRecord{
			Cycle:      cycle,
			RangeID:    act.PartitionID,
			Action:     string(act.Type),
			FromNodeID: act.OldNodeID,
			ToNodeID:   act.NewNodeID,
		})

		lr.mu.Lock()
		curPrimaryID := lr.primaryID
		curVoters := append([]uint64(nil), lr.voters...)
		lr.mu.Unlock()

		// 1. Export [StartKey, EndKey) snapshot from current primary and install
		//    into newNode's SharedDB!
		srcNode := nodes[curPrimaryID-1]
		dstNode := nodes[newID-1]
		srcHR := srcNode.getRange(rid)
		if srcHR == nil || srcHR.host == nil {
			return fmt.Errorf("move %s: missing source host on n%d", act.PartitionID, curPrimaryID)
		}
		var snapBuf bytes.Buffer
		if _, err := srcHR.host.ExportRangeToWriter(ctx, &snapBuf); err != nil {
			return fmt.Errorf("move %s export snapshot: %w", act.PartitionID, err)
		}
		srcNode.streams.Add(1)
		if _, err := replication.InstallRangeSnapshotCutStream(ctx, dstNode.db, bytes.NewReader(snapBuf.Bytes()), replication.RangeSnapshotCutOptions{
			Bounds:                  lr.bounds.Clone(),
			UseSystemRangeNamespace: true,
		}); err != nil {
			return fmt.Errorf("move %s install snapshot on n%d: %w", act.PartitionID, newID, err)
		}

		// 2. Open joining Safekeeper loglet on dstNode FIRST so its Raft
		//    transport handler is live, then AddLearner on the Raft leader so
		//    committed entries stream to dstNode BEFORE OpenPartitionHost!
		joinVoters := append(append([]uint64(nil), curVoters...), newID)
		dstSK, err := dstNode.openJoinLoglet(ctx, rid, joinVoters)
		if err != nil {
			return fmt.Errorf("move %s open join loglet n%d: %w", act.PartitionID, newID, err)
		}

		if err := srcHR.skLoglet.AddLearner(ctx, newID, dstNode.raftAddr()); err != nil {
			_ = dstSK.Close()
			_, _ = replication.PurgeRangeKeys(ctx, dstNode.db, lr.bounds, lr.partID, replication.RangeSnapshotCutOptions{
				Bounds:                  lr.bounds.Clone(),
				UseSystemRangeNamespace: true,
			})
			return fmt.Errorf("move %s AddLearner n%d: %w", act.PartitionID, newID, err)
		}

		dstHR, err := dstNode.attachJoinedHost(ctx, rid, lr.bounds, dstSK)
		if err != nil {
			return fmt.Errorf("move %s mount joiner n%d: %w", act.PartitionID, newID, err)
		}

		// 3. Catch up learner and promote to full voting member!
		cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
		_ = dstHR.host.Read(cctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(*treedb.DB) error { return nil })
		ccancel()

		if err := srcHR.skLoglet.PromoteLearner(ctx, newID, dstNode.raftAddr()); err != nil {
			return fmt.Errorf("move %s PromoteLearner n%d: %w", act.PartitionID, newID, err)
		}

		// 4. If oldID is current primary, transfer leadership to newID BEFORE
		//    removing oldID from the voter set!
		nextVoters := make([]uint64, 0, len(curVoters))
		for _, vid := range curVoters {
			if vid != oldID {
				nextVoters = append(nextVoters, vid)
			}
		}
		nextVoters = append(nextVoters, newID)
		allFour := append(append([]uint64(nil), curVoters...), newID)

		leaderAfter := curPrimaryID
		if curPrimaryID == oldID {
			if err := m3TransferLeadership(ctx, nodes, allFour, rid, newID); err != nil {
				return fmt.Errorf("move %s pre-remove transfer n%d->n%d: %w", act.PartitionID, oldID, newID, err)
			}
			leaderAfter = newID
			lr.mu.Lock()
			lr.primaryID = newID
			lr.mu.Unlock()
		}

		// 5. Remove oldID from Raft voters, close old host, and PurgeRangeKeys!
		leaderHR := nodes[leaderAfter-1].getRange(rid)
		if err := leaderHR.skLoglet.RemoveNode(ctx, oldID); err != nil {
			return fmt.Errorf("move %s RemoveNode n%d: %w", act.PartitionID, oldID, err)
		}
		if err := nodes[oldID-1].removeRange(ctx, rid, true); err != nil {
			return fmt.Errorf("move %s purge n%d: %w", act.PartitionID, oldID, err)
		}

		lr.mu.Lock()
		lr.voters = nextVoters
		lr.mu.Unlock()

		// Update ClusterState faithfully.
		if oldNode := st.Nodes[act.OldNodeID]; oldNode != nil {
			if oldNode.DiskUsedBytes >= lr.sizeBytes {
				oldNode.DiskUsedBytes -= lr.sizeBytes
			} else {
				oldNode.DiskUsedBytes = 0
			}
		}
		if newNode := st.Nodes[act.NewNodeID]; newNode != nil {
			newNode.DiskUsedBytes += lr.sizeBytes
		}
		if part.PrimaryNodeID == act.OldNodeID {
			part.PrimaryNodeID = act.NewNodeID
			part.Epoch++
		} else {
			for i, rep := range part.ReplicaNodeIDs {
				if rep == act.OldNodeID {
					part.ReplicaNodeIDs[i] = act.NewNodeID
					break
				}
			}
		}
		for i, sk := range part.SafekeeperNodeIDs {
			if sk == act.OldNodeID {
				part.SafekeeperNodeIDs[i] = act.NewNodeID
				break
			}
		}
		part.LastMovedAt = now
		part.Version++
		replicaMoves++
		return nil
	}

	execTransferLease := func(act controlplane.PlannedAction, cycle int, steady bool) error {
		part := st.Partitions[act.PartitionID]
		if part == nil {
			return fmt.Errorf("unknown partition %q", act.PartitionID)
		}
		newID, err := parseM3NodeID(act.NewNodeID)
		if err != nil {
			return err
		}
		rid := rangedir.RangeID(part.RangeLoad.RangeID)
		lr := liveRanges[rid-1]
		if lr.tiering {
			return nil
		}

		det.RecordMove(M3MoveRecord{
			Cycle:       cycle,
			RangeID:     act.PartitionID,
			Action:      string(act.Type),
			FromNodeID:  part.PrimaryNodeID,
			ToNodeID:    act.NewNodeID,
			SteadyState: steady,
		})

		lr.mu.RLock()
		voters := append([]uint64(nil), lr.voters...)
		lr.mu.RUnlock()
		if err := m3TransferLeadership(ctx, nodes, voters, rid, newID); err != nil {
			return fmt.Errorf("transfer %s -> %s: %w", act.PartitionID, act.NewNodeID, err)
		}
		lr.mu.Lock()
		lr.primaryID = newID
		lr.mu.Unlock()

		oldPrimary := part.PrimaryNodeID
		for i, rep := range part.ReplicaNodeIDs {
			if rep == act.NewNodeID {
				part.ReplicaNodeIDs[i] = oldPrimary
				break
			}
		}
		part.PrimaryNodeID = act.NewNodeID
		part.Epoch++
		part.LastMovedAt = now
		part.Version++
		leaseTransfers++
		return nil
	}

	// Convergence loop: advance slow + fast loops until both remain idle across
	// consecutive cycles exceeding MoveCooldown (so transient cooldown ticks do
	// not terminate convergence prematurely).
	consecutiveEmpty := 0
	for cycle := 1; cycle <= 40; cycle++ {
		now = now.Add(abCfg.SlowLoopCadence)
		for _, nd := range st.Nodes {
			nd.LastHeartbeat = now
		}
		fastActs := controlplane.PlanFastLeaseBalance(st, now, abCfg)
		for _, act := range fastActs {
			if act.Type == controlplane.ActionTransferLease {
				if err := execTransferLease(act, cycle, false); err != nil {
					return nil, err
				}
			}
		}
		slowActs := controlplane.PlanSlowReplicaRebalance(st, now, abCfg)
		for _, act := range slowActs {
			if act.Type == controlplane.ActionMoveReplica {
				if err := execMoveReplica(act, cycle); err != nil {
					return nil, err
				}
			}
		}
		if len(slowActs) == 0 && len(fastActs) == 0 {
			consecutiveEmpty++
			if consecutiveEmpty >= 3 {
				break
			}
		} else {
			consecutiveEmpty = 0
			convCycles = cycle
		}
	}

	// Wait for simultaneous Hot<->Cold tiering goroutine to finish.
	if terr := waitTier(false); terr != nil {
		return nil, terr
	}

	// Measure post-convergence skew across all 5 nodes!
	postByteSkew, postQPSSkew, finalReps, finalPris, finalBytes, finalQPS := computeStateSkew(st)

	// Steady-state simulated virtual-clock soak: run soakCycles fast-loop ticks
	// (10s virtual cadence each, e.g., 30 cycles = 300s simulated balancer ticks
	// plus 60s slow-loop ticks) while feeding LIVE per-range foreground read/write
	// QPS samples (EWMA-smoothed over each real wall-clock soak window) into
	// st.Partitions[...].RangeLoad so MinImprovementRatio hysteresis and
	// MoveCooldown are genuinely exercised against live traffic jitter!
	soakStepDur := 25 * time.Millisecond
	if cfg.Scale == ScaleMedium || cfg.Scale == ScaleFull {
		soakStepDur = 80 * time.Millisecond
	}
	prevSoakReads := make([]int64, numRanges)
	prevSoakWrites := make([]int64, numRanges)
	for rIdx := 0; rIdx < numRanges; rIdx++ {
		prevSoakReads[rIdx] = rangeFGReads[rIdx].Load()
		prevSoakWrites[rIdx] = rangeFGWrites[rIdx].Load()
	}
	soakStart := time.Now()
	soakPrevTime := soakStart
	const (
		soakEWMAAlpha10s = 0.03
		soakEWMAAlpha5m  = 0.005
	)
	steadyMoves := 0
	var soakMaxQPSSkew float64
	for sCycle := 1; sCycle <= soakCycles; sCycle++ {
		select {
		case <-time.After(soakStepDur):
		case <-ctx.Done():
			return nil, ctx.Err()
		}

		sampleNow := time.Now()
		dt := sampleNow.Sub(soakPrevTime).Seconds()
		if dt <= 0 {
			dt = 1e-6
		}
		soakPrevTime = sampleNow

		liveReadRates := make([]float64, numRanges)
		liveWriteRates := make([]float64, numRanges)
		var sumLiveRead, sumLiveWrite float64
		for rIdx := 0; rIdx < numRanges; rIdx++ {
			curR := rangeFGReads[rIdx].Load()
			curW := rangeFGWrites[rIdx].Load()
			dr := curR - prevSoakReads[rIdx]
			dw := curW - prevSoakWrites[rIdx]
			prevSoakReads[rIdx] = curR
			prevSoakWrites[rIdx] = curW
			if dr > 0 {
				liveReadRates[rIdx] = float64(dr) / dt
				sumLiveRead += liveReadRates[rIdx]
			}
			if dw > 0 {
				liveWriteRates[rIdx] = float64(dw) / dt
				sumLiveWrite += liveWriteRates[rIdx]
			}
		}

		now = now.Add(abCfg.FastLoopCadence)
		for _, nd := range st.Nodes {
			nd.LastHeartbeat = now
		}

		baseTotalRead := float64(numRanges) * perRangeReadQPS
		baseTotalWrite := float64(numRanges) * perRangeWriteQPS
		for rIdx := 0; rIdx < numRanges; rIdx++ {
			lr := liveRanges[rIdx]
			part := st.Partitions[lr.partID]
			if part == nil || part.RangeLoad == nil {
				continue
			}
			rl := part.RangeLoad
			if sumLiveRead > 0 {
				normRead := liveReadRates[rIdx] * (baseTotalRead / sumLiveRead)
				rl.ReadQPS10s = (1.0-soakEWMAAlpha10s)*rl.ReadQPS10s + soakEWMAAlpha10s*normRead
				rl.ReadQPS5m = (1.0-soakEWMAAlpha5m)*rl.ReadQPS5m + soakEWMAAlpha5m*normRead
			}
			if sumLiveWrite > 0 {
				normWrite := liveWriteRates[rIdx] * (baseTotalWrite / sumLiveWrite)
				rl.WriteQPS10s = (1.0-soakEWMAAlpha10s)*rl.WriteQPS10s + soakEWMAAlpha10s*normWrite
				rl.WriteQPS5m = (1.0-soakEWMAAlpha5m)*rl.WriteQPS5m + soakEWMAAlpha5m*normWrite
				part.WriteOpsPerSec = rl.WriteQPS10s
			}
			rl.LastActiveUnixNano = now.UnixNano()
			part.LastWriteAt = now
		}
		if _, liveSkew, _, _, _, _ := computeStateSkew(st); liveSkew > soakMaxQPSSkew {
			soakMaxQPSSkew = liveSkew
		}

		if acts := controlplane.PlanFastLeaseBalance(st, now, abCfg); len(acts) > 0 {
			for _, act := range acts {
				steadyMoves++
				det.RecordMove(M3MoveRecord{
					Cycle:       100 + sCycle,
					RangeID:     act.PartitionID,
					Action:      string(act.Type),
					FromNodeID:  act.OldNodeID,
					ToNodeID:    act.NewNodeID,
					SteadyState: true,
				})
			}
		}
		if sCycle%6 == 0 {
			if acts := controlplane.PlanSlowReplicaRebalance(st, now, abCfg); len(acts) > 0 {
				for _, act := range acts {
					steadyMoves++
					det.RecordMove(M3MoveRecord{
						Cycle:       100 + sCycle,
						RangeID:     act.PartitionID,
						Action:      string(act.Type),
						FromNodeID:  act.OldNodeID,
						ToNodeID:    act.NewNodeID,
						SteadyState: true,
					})
				}
			}
		}
	}
	soakWallSeconds := time.Since(soakStart).Seconds()

	stopFGWorkers()

	// Final 100% readback verification of every committed foreground key.
	// Retry transient leadership/ReadIndex errors across current voters (e.g.
	// after a spontaneous election on a loaded 2-vCPU -race runner), while
	// immediately counting any actual value/missing-key mismatch as a lost write.
	errReadbackMismatch := errors.New("m3-g2 final readback value mismatch")
	var lostWrites int64
	verifiedKeys := 0
	expectedMu.Lock()
	for k, want := range expectedKV {
		var rIdx int
		if _, serr := fmt.Sscanf(k, "r%03d/", &rIdx); serr != nil || rIdx < 0 || rIdx >= totalRanges {
			lostWrites++
			continue
		}
		lr := liveRanges[rIdx]
		lr.mu.RLock()
		primaryID := lr.primaryID
		voters := append([]uint64(nil), lr.voters...)
		lr.mu.RUnlock()

		candidates := make([]uint64, 0, len(voters)+1)
		if primaryID > 0 {
			candidates = append(candidates, primaryID)
		}
		for _, vid := range voters {
			if vid != primaryID {
				candidates = append(candidates, vid)
			}
		}

		if len(candidates) == 0 {
			lostWrites++
			continue
		}

		keyCtx, keyCancel := context.WithTimeout(ctx, 5*time.Second)
		verified := false
		for !verified && keyCtx.Err() == nil {
			mismatch := false
			for _, nid := range candidates {
				if keyCtx.Err() != nil {
					break
				}
				if int(nid) < 1 || int(nid) > len(nodes) || nodes[nid-1] == nil {
					continue
				}
				hr := nodes[nid-1].getRange(lr.rangeID)
				if hr == nil || hr.host == nil {
					continue
				}
				rctx, rcancel := context.WithTimeout(keyCtx, 2*time.Second)
				rerr := hr.host.Read(rctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(db *treedb.DB) error {
					got, gerr := db.Get([]byte(k))
					if gerr != nil || string(got) != want.val {
						return fmt.Errorf("%w: key %s got=%q want=%q err=%v", errReadbackMismatch, k, string(got), want.val, gerr)
					}
					return nil
				})
				rcancel()
				if rerr == nil {
					verified = true
					break
				}
				if errors.Is(rerr, errReadbackMismatch) {
					mismatch = true
					break
				}
			}
			if mismatch || verified {
				break
			}
			select {
			case <-keyCtx.Done():
			case <-time.After(25 * time.Millisecond):
			}
		}
		keyCancel()
		if !verified {
			lostWrites++
		} else {
			verifiedKeys++
		}
	}
	expectedMu.Unlock()

	// Verify Porcupine linearizability over the ENTIRE 3->5 scale-out +
	// simultaneous Hot<->Cold tiering + steady-state soak trace!
	linRes := VerifyLinearizability(history.Snapshot())

	latMu.Lock()
	fgLatSummary := ComputeM1LatencySummary(fgLats)
	latMu.Unlock()

	errs := fgErrs.Load()
	coldReads := coldHostReads.Load()
	coldWrites := coldHostWrites.Load()
	osc := det.SteadyStateOscillations()
	convRev := det.Oscillations() - osc
	telValid := fgOps.Load() > 0 && fgLatSummary.Count > 0 && replicaMoves > 0 && hotColdRoundTrips.Load() >= 1 && coldReads >= 1 && coldWrites >= 1
	gatePassed := telValid &&
		postByteSkew < m3Gate2MaxSkewPct &&
		postQPSSkew < m3Gate2MaxSkewPct &&
		osc == 0 &&
		steadyMoves == 0 &&
		errs == 0 &&
		lostWrites == 0 &&
		linRes.Passed &&
		linRes.PorcupineStatus == "ok"

	var streamsServed uint64
	for _, nd := range nodes {
		if nd != nil {
			streamsServed += nd.streams.Load()
		}
	}

	return &M3ScaleOutResult{
		InitialNodes:          3,
		FinalNodes:            5,
		Ranges:                numRanges,
		Concurrency:           fgWorkers,
		ConvergenceCycles:     convCycles,
		SoakCycles:            soakCycles,
		SimulatedSoakSeconds:  int(time.Duration(soakCycles) * fastCadence / time.Second),
		SoakWallSeconds:       soakWallSeconds,
		SoakLiveQPSMaxSkewPct: soakMaxQPSSkew,
		ReplicaMoves:          replicaMoves,
		LeaseTransfers:        leaseTransfers,
		StreamsServed:         streamsServed,
		SteadyStateSoakMoves:  steadyMoves,
		OscillationMoves:      osc,
		ConvergenceReversals:  convRev,
		OscillationReasons:    det.Reasons(),
		PreByteSkewPct:        preByteSkew,
		PostByteSkewPct:       postByteSkew,
		PreQPSSkewPct:         preQPSSkew,
		PostQPSSkewPct:        postQPSSkew,
		FinalReplicasPerNode:  finalReps,
		FinalPrimariesPerNode: finalPris,
		FinalBytesPerNode:     finalBytes,
		FinalQPSPerNode:       finalQPS,
		HotColdRoundTrips:     int(hotColdRoundTrips.Load()),
		ColdPhaseReads:        coldReads,
		ColdPhaseWrites:       coldWrites,
		ForegroundOps:         fgOps.Load(),
		ForegroundLatency:     fgLatSummary,
		VerifiedKeys:          verifiedKeys,
		LostWrites:            lostWrites,
		Errors:                errs,
		Linearizability:       linRes,
		TelemetryValid:        telValid,
		GatePassed:            gatePassed,
	}, nil
}

// -----------------------------------------------------------------------------
// Gates M3-G3 & M3-G4: Lazy Cold Mount, NodeColdCache & NVMe Reclamation
// -----------------------------------------------------------------------------

// RunM3ColdTieringReclaimCell seeds a substantial incompressible NVMe SharedDB
// dataset across R contiguous ranges, demotes 80% of ranges to TierCold via
// virtuallog.DemoteRangeToCold against S3Sim(4ms/2ms) + NodeColdCache, verifies
// 0 full /objects/ GETs on mount and <75ms p99 cold mount + first point read
// (Gate M3-G3), measures NodeColdCache RAM + DiskRangeBlockCache warm hit rate
// & speedup, runs non-blocking TreeDB maintenance concurrently with cold
// Range-GET misses and hot OLTP commits (for mutex/block pprof lock-isolation
// auditing), and verifies >=85% real on-disk NVMe reclamation (Gate M3-G4).
func RunM3ColdTieringReclaimCell(ctx context.Context, cfg M3Config) (*M3ColdTieringReclaimResult, error) {
	if err := ValidateM3Config(cfg); err != nil {
		return nil, err
	}
	concurrency, _, _, _, numRanges, datasetBytes, _, s3Put, s3Get := m3ScaleDefaults(cfg)
	if numRanges < 10 {
		numRanges = 10
	}
	hotCount := numRanges / 5 // keep 20% hot, demote 80% cold
	if hotCount < 1 {
		hotCount = 1
	}
	demoteCount := numRanges - hotCount
	if datasetBytes < 4<<20 {
		datasetBytes = 4 << 20
	}

	rootDir, cleanup, err := m3WorkDir(cfg, "m3-g34-tiering")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	sharedDir := filepath.Join(rootDir, "shared-db")
	walDir := filepath.Join(rootDir, "wal")
	coldMountBase := filepath.Join(rootDir, "cold-mounts")
	coldCacheDir := filepath.Join(rootDir, "cold-cache")
	for _, d := range []string{sharedDir, walDir, coldMountBase, coldCacheDir} {
		if err := os.MkdirAll(d, 0o755); err != nil {
			return nil, err
		}
	}

	profile := treedb.ProfileFast
	if cfg.FSync {
		profile = treedb.ProfileDurable
	}
	sharedOpts := treedb.OptionsFor(profile, sharedDir)
	sharedOpts.ValueLog.PointerThreshold = 64
	sharedDB, err := treedb.Open(sharedOpts)
	if err != nil {
		return nil, fmt.Errorf("m3-g34 open SharedDB: %w", err)
	}
	defer func() { _ = sharedDB.Close() }()

	// Single-node Safekeeper engine for real Hot PartitionHosts on SharedDB.
	wal, err := safekeeper.OpenGroupWALStore(walDir, safekeeper.DiskWALOptions{DisableSync: !cfg.FSync})
	if err != nil {
		return nil, fmt.Errorf("m3-g34 open GroupWAL: %w", err)
	}
	defer func() { _ = wal.Close() }()

	tr, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
	if err != nil {
		return nil, fmt.Errorf("m3-g34 transport: %w", err)
	}
	defer func() { _ = tr.Close() }()

	eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
		LocalNodeID:  1,
		Workers:      4,
		TickInterval: 10 * time.Millisecond,
		WALStore:     wal,
		Transport:    tr,
	})
	if err != nil {
		return nil, fmt.Errorf("m3-g34 engine: %w", err)
	}
	defer func() { _ = eng.Close() }()

	// Real TCP S3Sim configured with exact 4ms PUT / 2ms GET latency!
	s3sim, err := NewS3Sim(S3SimConfig{PutLatency: s3Put, GetLatency: s3Get})
	if err != nil {
		return nil, fmt.Errorf("m3-g34 s3sim: %w", err)
	}
	defer func() { _ = s3sim.Close() }()
	countingS3 := newM3CountingHTTPBackend(s3sim.URL())

	ramBudget := int64(32 << 20)
	diskBudget := int64(128 << 20)
	if datasetBytes >= 256<<20 {
		ramBudget = 64 << 20
		diskBudget = 512 << 20
	}
	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  ramBudget,
		DiskDir:         coldCacheDir,
		DiskBudgetBytes: diskBudget,
		BlockSize:       64 << 10,
		PrefetchBlocks:  1,
	})
	if err != nil {
		return nil, fmt.Errorf("m3-g34 NodeColdCache: %w", err)
	}
	defer func() { _ = coldCache.Close() }()

	metaStore := virtuallog.NewMemoryRangeTierMetadataStore(nil)
	nonce := m2RunNonce()
	clusterPrefix := "m3-tier-" + nonce

	// Choose value size so large datasets (up to 4 GiB) seed quickly with
	// incompressible payloads and clean value-log pointer distribution.
	valSize := 8 << 10 // 8 KiB for smoke/medium
	if datasetBytes >= 512<<20 {
		valSize = 32 << 10 // 32 KiB for 512 MiB..4 GiB
	}
	keysPerRange := int((datasetBytes / int64(numRanges)) / int64(valSize))
	if keysPerRange < 32 {
		keysPerRange = 32
	}
	const batchKeys = 32

	hosts := make([]*virtuallog.PartitionHost, numRanges)
	skLoglets := make([]*safekeeper.Loglet, numRanges)
	bounds := make([]replication.RangeBounds, numRanges)
	sampleKeys := make([][]m3KVEntry, numRanges) // deterministic checksummed verification samples per range
	defer func() {
		for _, h := range hosts {
			if h != nil {
				_ = h.Close()
			}
		}
		for _, sk := range skLoglets {
			if sk != nil {
				_ = sk.Close()
			}
		}
	}()

	var totalLogicalBytes, demotedLogicalBytes int64

	// 1. Mount all R ranges on SharedDB and seed incompressible payloads.
	for rIdx := 0; rIdx < numRanges; rIdx++ {
		rid := rangedir.RangeID(rIdx + 1)
		partID := rid.PartitionID()
		b := m3RangeBounds(rIdx, numRanges)
		bounds[rIdx] = b

		sk, err := eng.OpenLoglet(ctx, safekeeper.Config{
			PartitionID:           partID,
			Epoch:                 1,
			LocalNodeID:           1,
			NodeIDs:               []uint64{1},
			InitialCampaignNodeID: 1,
			Transport:             tr,
			TickInterval:          10 * time.Millisecond,
			ElectionTick:          10,
			HeartbeatTick:         2,
		})
		if err != nil {
			return nil, fmt.Errorf("m3-g34 open loglet %s: %w", partID, err)
		}
		if _, err := sk.WaitLeader(ctx); err != nil {
			_ = sk.Close()
			return nil, fmt.Errorf("m3-g34 wait leader %s: %w", partID, err)
		}
		skLoglets[rIdx] = sk

		h, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                "node-1",
			SharedDB:               sharedDB,
			RangeBounds:            &b,
			RangeEpoch:             1,
			Loglet:                 sk,
			ApplyFuncFactory:       m3KVApplyFuncFactory,
			CanBatchApply:          m3CanBatchKV,
			AllowNoSnapshotBackend: true,
		})
		if err != nil {
			return nil, fmt.Errorf("m3-g34 open host %s: %w", partID, err)
		}
		hosts[rIdx] = h

		if _, err := metaStore.CompareAndSwapRangeTier(ctx, partID, "", virtuallog.RangeTierRecord{
			RangeID:     partID,
			PartitionID: partID,
			Tier:        virtuallog.TierHotSafekeeper,
			Epoch:       1,
			RangeEpoch:  1,
			UpdatedAt:   time.Now().UTC(),
		}); err != nil {
			return nil, fmt.Errorf("m3-g34 seed meta %s: %w", partID, err)
		}

		// Deterministic incompressible payload generator per range so SharedDB
		// allocates genuine physical NVMe bytes proportional to DatasetLogicalBytes.
		rng := rand.New(rand.NewSource(int64(rIdx+1)*1_000_003 + 123))
		sampleStride := keysPerRange / 32
		if sampleStride < 1 {
			sampleStride = 1
		}
		for base := 0; base < keysPerRange; base += batchKeys {
			end := base + batchKeys
			if end > keysPerRange {
				end = keysPerRange
			}
			batch := make([]m3KVEntry, 0, end-base)
			for kIdx := base; kIdx < end; kIdx++ {
				k := fmt.Sprintf("%s%s-k-%06d", m3RangeKeyPrefix(rIdx), nonce, kIdx)
				v := make([]byte, valSize)
				for off := 0; off+8 <= len(v); off += 8 {
					binary.LittleEndian.PutUint64(v[off:off+8], rng.Uint64())
				}
				batch = append(batch, m3KVEntry{Key: k, Val: v})
				entryBytes := int64(len(k) + len(v))
				totalLogicalBytes += entryBytes
				if rIdx >= hotCount {
					demotedLogicalBytes += entryBytes
				}
				if kIdx%sampleStride == 0 && len(sampleKeys[rIdx]) < 32 {
					vCopy := append([]byte(nil), v...)
					sampleKeys[rIdx] = append(sampleKeys[rIdx], m3KVEntry{Key: k, Val: vCopy})
				}
			}
			if _, err := h.Propose(ctx, fmt.Sprintf("seed-%s-%d-%d", nonce, rIdx, base), m3EncodeKVBatchPut(batch), nil); err != nil {
				return nil, fmt.Errorf("m3-g34 seed range %s batch %d: %w", partID, base, err)
			}
		}
	}

	// Checkpoint + CompactStorage BEFORE demotion so BeforeDiskAllocatedBytes
	// measures the TRUE compacted steady-state NVMe footprint of 100% hot data
	// (never inflated by transient seeding WAL files).
	if err := sharedDB.Checkpoint(); err != nil {
		return nil, fmt.Errorf("m3-g34 pre-demote Checkpoint: %w", err)
	}
	if _, err := sharedDB.CompactStorage(ctx, treedb.CompactStorageOptions{
		Mode: treedb.CompactStorageFull,
	}); err != nil {
		return nil, fmt.Errorf("m3-g34 pre-demote CompactStorage: %w", err)
	}
	beforeDisk, err := measureM3DirDiskUsage(sharedDir)
	if err != nil {
		return nil, fmt.Errorf("m3-g34 measure before disk: %w", err)
	}

	curve := []M3DiskUsagePoint{{
		Stage:          "before_demote",
		AllocatedBytes: beforeDisk.AllocatedBytes,
		LogicalBytes:   beforeDisk.LogicalBytes,
		FileCount:      beforeDisk.FileCount,
	}}

	// 2. Demote 80% of ranges (hotCount .. numRanges-1) to TierCold against
	//    S3Sim(4ms/2ms) + NodeColdCache. Verify 0 full /objects/ GETs on mount
	//    and measure lazy cold mount + first point read latency (<75ms p99)!
	stageOpts := treedb.OptionsFor(treedb.ProfileFast, "")
	stageOpts.ValueLog.PointerThreshold = 64

	var (
		mountFullObjGets  int64
		mountLats         = make([]time.Duration, 0, demoteCount*2)
		mountFirstLats    = make([]time.Duration, 0, demoteCount*2)
		coldRangePrefixes = make([]string, numRanges)
	)

	demoteStart := time.Now()
	for rIdx := hotCount; rIdx < numRanges; rIdx++ {
		partID := rangedir.RangeID(rIdx + 1).PartitionID()
		rangePrefix, err := virtuallog.RangeObjStorePrefix(clusterPrefix, partID)
		if err != nil {
			return nil, err
		}
		coldRangePrefixes[rIdx] = rangePrefix
		countingS3.resetCounts()
		idx := rIdx
		demRes, err := virtuallog.DemoteRangeToCold(ctx, virtuallog.DemoteRangeConfig{
			Enabled:          true,
			RangeID:          partID,
			Host:             hosts[rIdx],
			Backend:          countingS3,
			Prefix:           clusterPrefix,
			MetaStore:        metaStore,
			ColdCache:        coldCache,
			ColdMountBaseDir: coldMountBase,
			StageDBOptions:   &stageOpts,
			ColdDBOptions:    &stageOpts,
			PrefetchBlocks:   1,
			ColdLogletFactory: func(fctx context.Context, nextEpoch uint64) (virtuallog.Loglet, error) {
				return s3cas.Open(fctx, s3cas.Config{
					PartitionID:    partID,
					Epoch:          nextEpoch,
					OwnerID:        "node-1",
					Prefix:         rangePrefix,
					Backend:        countingS3,
					MaxWALSegments: 32,
				})
			},
			PruneHotWAL: func(pctx context.Context, sealedWM replication.Watermark) error {
				if skLoglets[idx] != nil && sealedWM.Index > 0 {
					if cerr := skLoglets[idx].CompactBefore(pctx, sealedWM.Index); cerr != nil && !errors.Is(cerr, virtuallog.ErrClosed) {
						return cerr
					}
				}
				return nil
			},
		})
		if err != nil {
			return nil, fmt.Errorf("m3-g34 DemoteRangeToCold %s: %w", partID, err)
		}
		mountFullObjGets += countingS3.fullObjectGets.Load()
		mountLats = append(mountLats, demRes.MountLatency)
		hosts[rIdx] = demRes.ColdHost

		// Measure first uncached point read on this freshly lazy-mounted cold range!
		firstSample := sampleKeys[rIdx][0]
		tFirst := time.Now()
		if err := demRes.ColdHost.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
			got, gerr := db.Get([]byte(firstSample.Key))
			if gerr != nil || !bytes.Equal(got, firstSample.Val) {
				return fmt.Errorf("first cold read %s mismatch: err=%v", firstSample.Key, gerr)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("m3-g34 first cold read %s: %w", partID, err)
		}
		firstReadDur := time.Since(tFirst)
		mountFirstLats = append(mountFirstLats, demRes.MountLatency+firstReadDur)
	}

	// Run additional fresh cold-mount + first-read probes (using OpenHybridSnapshot
	// with a brand-new empty RAM+disk cache per probe) so M3-G3 has a rich >=16
	// sample p99 distribution against S3Sim(4ms/2ms)!
	for probe := 0; probe < 12; probe++ {
		rIdx := hotCount + (probe % demoteCount)
		probeDir := filepath.Join(rootDir, fmt.Sprintf("cold-probe-%d", probe))
		probeCache, cerr := node.NewNodeColdCache(node.NodeColdCacheConfig{
			RAMBudgetBytes:  8 << 20,
			DiskDir:         filepath.Join(probeDir, "cache"),
			DiskBudgetBytes: 32 << 20,
			BlockSize:       64 << 10,
			PrefetchBlocks:  1,
		})
		if cerr != nil {
			return nil, cerr
		}
		countingS3.resetCounts()
		tMount := time.Now()
		rh, herr := objstore.OpenHybridSnapshot(ctx, filepath.Join(probeDir, "db"), countingS3, coldRangePrefixes[rIdx], objstore.OpenOptions{
			BlockSize:      probeCache.BlockSize(),
			RAMCache:       probeCache.RAMCache(),
			DiskCache:      probeCache.DiskCache(),
			PrefetchBlocks: 1,
			DBOptions:      &stageOpts,
		})
		if herr != nil {
			_ = probeCache.Close()
			return nil, fmt.Errorf("m3-g3 cold probe OpenHybridSnapshot %d: %w", probe, herr)
		}
		mountDur := time.Since(tMount)
		mountFullObjGets += countingS3.fullObjectGets.Load()

		sample := sampleKeys[rIdx][(probe+1)%len(sampleKeys[rIdx])]
		got, gerr := rh.DB.Get([]byte(sample.Key))
		totalDur := time.Since(tMount)
		_ = rh.Close()
		_ = probeCache.Close()
		if gerr != nil || !bytes.Equal(got, sample.Val) {
			return nil, fmt.Errorf("m3-g3 cold probe %d read mismatch: err=%v", probe, gerr)
		}
		mountLats = append(mountLats, mountDur)
		mountFirstLats = append(mountFirstLats, totalDur)
	}

	afterPurgeDisk, err := measureM3DirDiskUsage(sharedDir)
	if err != nil {
		return nil, err
	}
	curve = append(curve, M3DiskUsagePoint{
		Stage:          "after_demote_purge",
		AllocatedBytes: afterPurgeDisk.AllocatedBytes,
		LogicalBytes:   afterPurgeDisk.LogicalBytes,
		FileCount:      afterPurgeDisk.FileCount,
		ElapsedMS:      float64(time.Since(demoteStart).Microseconds()) / 1000.0,
	})

	// 3. Measure NodeColdCache (SharedRangeBlockCache RAM + DiskRangeBlockCache NVMe)
	//    TRUE uncached Range-GET miss latency vs warm RAM hit vs warm NVMe disk hit!
	var (
		coldMissLats []time.Duration
		warmRAMLats  []time.Duration
		warmDiskLats []time.Duration
	)
	// Mount a dedicated cold probe range onto a fresh empty NodeColdCache so
	// every key read in Pass 1 is a guaranteed cold Range-GET miss against S3Sim,
	// Pass 2 hits the warm RAM cache (0 S3 GETs), and Pass 3 (fresh RAM, same
	// DiskDir) hits the warm NVMe DiskRangeBlockCache (0 S3 GETs)!
	missCacheDir := filepath.Join(rootDir, "miss-vs-warm-cache")
	missCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  ramBudget,
		DiskDir:         missCacheDir,
		DiskBudgetBytes: diskBudget,
		BlockSize:       64 << 10,
		PrefetchBlocks:  0, // disable prefetch so each distinct spaced key triggers a genuine Range-GET miss
	})
	if err != nil {
		return nil, err
	}
	defer func() {
		if missCache != nil {
			_ = missCache.Close()
		}
	}()

	type coldProbeTarget struct {
		rIdx  int
		rh    *objstore.RemoteHandle
		entry m3KVEntry
	}
	probeHandles := make(map[int]*objstore.RemoteHandle, demoteCount)
	closeProbeHandles := func() {
		for k, rh := range probeHandles {
			if rh != nil {
				_ = rh.Close()
			}
			delete(probeHandles, k)
		}
	}
	defer closeProbeHandles()
	warmTargets := make([]coldProbeTarget, 0, 32)
	for rIdx := hotCount; rIdx < numRanges; rIdx++ {
		rh, herr := objstore.OpenHybridSnapshot(ctx, filepath.Join(rootDir, fmt.Sprintf("warm-probe-r%d", rIdx)), countingS3, coldRangePrefixes[rIdx], objstore.OpenOptions{
			BlockSize:      missCache.BlockSize(),
			RAMCache:       missCache.RAMCache(),
			DiskCache:      missCache.DiskCache(),
			PrefetchBlocks: 0,
			DBOptions:      &stageOpts,
		})
		if herr != nil {
			return nil, fmt.Errorf("m3-g3 warm-probe open r%d: %w", rIdx, herr)
		}
		probeHandles[rIdx] = rh
		// Pick keys spaced across the range so each resides in a distinct 64 KiB block.
		for _, sIdx := range []int{0, len(sampleKeys[rIdx]) / 2, len(sampleKeys[rIdx]) - 1} {
			if sIdx >= 0 && sIdx < len(sampleKeys[rIdx]) {
				warmTargets = append(warmTargets, coldProbeTarget{rIdx: rIdx, rh: rh, entry: sampleKeys[rIdx][sIdx]})
			}
		}
	}

	countingS3.resetCounts()
	for _, tgt := range warmTargets {
		t0 := time.Now()
		got, gerr := tgt.rh.DB.Get([]byte(tgt.entry.Key))
		if gerr != nil || !bytes.Equal(got, tgt.entry.Val) {
			return nil, fmt.Errorf("cold miss read %s mismatch: err=%v", tgt.entry.Key, gerr)
		}
		coldMissLats = append(coldMissLats, time.Since(t0))
	}
	coldMissRangeGets := countingS3.rangeObjectGets.Load()

	// Warm RAM cache hits (re-read same working set 4x against warm NodeColdCache).
	countingS3.resetCounts()
	var warmRAMHits, warmRAMMisses uint64
	for pass := 0; pass < 4; pass++ {
		for _, tgt := range warmTargets {
			beforeGets := countingS3.rangeObjectGets.Load()
			t0 := time.Now()
			got, gerr := tgt.rh.DB.Get([]byte(tgt.entry.Key))
			if gerr != nil || !bytes.Equal(got, tgt.entry.Val) {
				return nil, fmt.Errorf("warm ram read %s mismatch: err=%v", tgt.entry.Key, gerr)
			}
			warmRAMLats = append(warmRAMLats, time.Since(t0))
			if countingS3.rangeObjectGets.Load() == beforeGets {
				warmRAMHits++
			} else {
				warmRAMMisses++
			}
		}
	}

	// Close RAM-probe handles and missCache explicitly before opening
	// diskOnlyCache on the same missCacheDir so no two NodeColdCache instances
	// share the same disk directory concurrently.
	closeProbeHandles()
	if err := missCache.Close(); err != nil {
		return nil, fmt.Errorf("m3-g3 close missCache before disk probe: %w", err)
	}
	missCache = nil

	// Warm NVMe DiskRangeBlockCache hits: mount fresh handles with a cold RAM
	// cache pointing at the SAME warm missCacheDir!
	var warmDiskHits, warmDiskMisses uint64
	diskOnlyCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  4 << 20, // empty RAM cache
		DiskDir:         missCacheDir,
		DiskBudgetBytes: diskBudget,
		BlockSize:       64 << 10,
		PrefetchBlocks:  0,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = diskOnlyCache.Close() }()

	diskProbeHandles := make(map[int]*objstore.RemoteHandle, demoteCount)
	for rIdx := hotCount; rIdx < numRanges; rIdx++ {
		rh, herr := objstore.OpenHybridSnapshot(ctx, filepath.Join(rootDir, fmt.Sprintf("disk-probe-r%d", rIdx)), countingS3, coldRangePrefixes[rIdx], objstore.OpenOptions{
			BlockSize:      diskOnlyCache.BlockSize(),
			RAMCache:       diskOnlyCache.RAMCache(),
			DiskCache:      diskOnlyCache.DiskCache(),
			PrefetchBlocks: 0,
			DBOptions:      &stageOpts,
		})
		if herr != nil {
			for _, h := range diskProbeHandles {
				_ = h.Close()
			}
			return nil, fmt.Errorf("m3-g3 disk-cache probe open r%d: %w", rIdx, herr)
		}
		diskProbeHandles[rIdx] = rh
	}
	countingS3.resetCounts()
	for _, tgt := range warmTargets {
		beforeGets := countingS3.rangeObjectGets.Load()
		t0 := time.Now()
		got, gerr := diskProbeHandles[tgt.rIdx].DB.Get([]byte(tgt.entry.Key))
		warmDiskLats = append(warmDiskLats, time.Since(t0))
		if gerr != nil || !bytes.Equal(got, tgt.entry.Val) {
			for _, h := range diskProbeHandles {
				_ = h.Close()
			}
			return nil, fmt.Errorf("m3-g3 disk-cache probe read mismatch: err=%v", gerr)
		}
		if countingS3.rangeObjectGets.Load() == beforeGets {
			warmDiskHits++
		} else {
			warmDiskMisses++
		}
	}
	for _, h := range diskProbeHandles {
		_ = h.Close()
	}

	// 4. Concurrent Cold Reads (initial Range-GET misses + warm NodeColdCache
	//    hits across the 32 sample keys/range) vs Hot OLTP Commits Lock-Isolation
	//    Audit (matched hotWorkers concurrency in both baseline & concurrent
	//    windows so NodeColdCache vs SharedDB isolation is measured apples-to-
	//    apples!), followed by Non-Blocking TreeDB Maintenance (Gate M3-G4)!
	var hotSeq atomic.Uint64
	hotWrittenMu := sync.Mutex{}
	hotWritten := make(map[string][]byte, 256)

	hotWorkers := concurrency / 4
	if hotWorkers < 2 {
		hotWorkers = 2
	}
	if hotWorkers > 8 {
		hotWorkers = 8
	}
	coldWorkers := hotWorkers

	runHotWindow := func(prefixLabel string, winDur time.Duration, withColdReaders bool) (M1LatencySummary, M1LatencySummary, int64, int64) {
		var (
			hErrs   atomic.Int64
			cErrs   atomic.Int64
			latMu   sync.Mutex
			hLats   = make([]time.Duration, 0, 512)
			cLats   = make([]time.Duration, 0, 512)
			stopWin = make(chan struct{})
			winWG   sync.WaitGroup
		)
		for w := 0; w < hotWorkers; w++ {
			winWG.Add(1)
			go func(wid int) {
				defer winWG.Done()
				local := make([]time.Duration, 0, 128)
				for {
					select {
					case <-stopWin:
						latMu.Lock()
						hLats = append(hLats, local...)
						latMu.Unlock()
						return
					default:
					}
					rIdx := wid % hotCount
					seq := hotSeq.Add(1)
					k := fmt.Sprintf("%s%s-hot-%s-%d", m3RangeKeyPrefix(rIdx), nonce, prefixLabel, seq)
					v := []byte(fmt.Sprintf("hot-%s-%d", prefixLabel, seq))
					t0 := time.Now()
					if _, perr := hosts[rIdx].Propose(ctx, fmt.Sprintf("h-%s-%s-%d", prefixLabel, nonce, seq), M2EncodeKVPut(k, v), nil); perr != nil {
						hErrs.Add(1)
						continue
					}
					local = append(local, time.Since(t0))
					hotWrittenMu.Lock()
					hotWritten[k] = v
					hotWrittenMu.Unlock()
					time.Sleep(1 * time.Millisecond)
				}
			}(w)
		}
		if withColdReaders {
			for w := 0; w < coldWorkers; w++ {
				winWG.Add(1)
				go func(wid int) {
					defer winWG.Done()
					rng := rand.New(rand.NewSource(int64(wid+1)*31337 + time.Now().UnixNano()))
					local := make([]time.Duration, 0, 128)
					for {
						select {
						case <-stopWin:
							latMu.Lock()
							cLats = append(cLats, local...)
							latMu.Unlock()
							return
						default:
						}
						rIdx := hotCount + rng.Intn(demoteCount)
						sample := sampleKeys[rIdx][rng.Intn(len(sampleKeys[rIdx]))]
						t0 := time.Now()
						if rerr := hosts[rIdx].Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
							got, gerr := db.Get([]byte(sample.Key))
							if gerr != nil || !bytes.Equal(got, sample.Val) {
								return fmt.Errorf("conc cold read mismatch: err=%v", gerr)
							}
							return nil
						}); rerr != nil {
							cErrs.Add(1)
							continue
						}
						local = append(local, time.Since(t0))
					}
				}(w)
			}
		}
		time.Sleep(winDur)
		close(stopWin)
		winWG.Wait()
		return ComputeM1LatencySummary(hLats), ComputeM1LatencySummary(cLats), hErrs.Load(), cErrs.Load()
	}

	hotBaseLat, _, hotBaseErrs, _ := runHotWindow("base", 350*time.Millisecond, false)
	concColdRangeGetsBefore := countingS3.rangeObjectGets.Load()
	concHotSummary, concColdSummary, concHotErrsVal, concColdErrsVal := runHotWindow("conc", 350*time.Millisecond, true)
	concColdRangeGets := countingS3.rangeObjectGets.Load() - concColdRangeGetsBefore

	// 5. Execute canonical non-blocking TreeDB maintenance on SharedDB
	//    CONCURRENTLY with live foreground hot OLTP commits to physically
	//    reclaim NVMe space freed by DemoteRangeToCold's
	//    replication.PurgeRangeKeys!
	var (
		maintHotErrs  atomic.Int64
		maintLatMu    sync.Mutex
		maintHotLats  = make([]time.Duration, 0, 512)
		stopMaintHot  = make(chan struct{})
		maintHotWG    sync.WaitGroup
		stopMaintOnce sync.Once
	)
	stopMaintHotWorkers := func() {
		stopMaintOnce.Do(func() {
			close(stopMaintHot)
			maintHotWG.Wait()
		})
	}
	for w := 0; w < hotWorkers; w++ {
		maintHotWG.Add(1)
		go func(wid int) {
			defer maintHotWG.Done()
			local := make([]time.Duration, 0, 128)
			for {
				select {
				case <-stopMaintHot:
					maintLatMu.Lock()
					maintHotLats = append(maintHotLats, local...)
					maintLatMu.Unlock()
					return
				default:
				}
				rIdx := wid % hotCount
				seq := hotSeq.Add(1)
				k := fmt.Sprintf("%s%s-hot-maint-%d", m3RangeKeyPrefix(rIdx), nonce, seq)
				v := []byte(fmt.Sprintf("hot-maint-%d", seq))
				t0 := time.Now()
				if _, perr := hosts[rIdx].Propose(ctx, fmt.Sprintf("h-maint-%s-%d", nonce, seq), M2EncodeKVPut(k, v), nil); perr != nil {
					maintHotErrs.Add(1)
					continue
				}
				local = append(local, time.Since(t0))
				hotWrittenMu.Lock()
				hotWritten[k] = v
				hotWrittenMu.Unlock()
				time.Sleep(1 * time.Millisecond)
			}
		}(w)
	}
	defer stopMaintHotWorkers()

	maintStart := time.Now()
	if err := sharedDB.Checkpoint(); err != nil {
		return nil, fmt.Errorf("m3-g4 maintenance Checkpoint 1: %w", err)
	}

	// Rotate & rewrite any partially-stale active value-log segments first so
	// even single-segment smoke datasets seal and become eligible for GC.
	rewritePasses := 0
	for pass := 0; pass < 8; pass++ {
		rwStats, rwErr := sharedDB.ValueLogRewriteOnline(ctx, treedb.ValueLogRewriteOnlineOptions{
			RotateActiveSegments: true,
			MinSegmentStaleRatio: 0.01,
			MaxSourceSegments:    64,
		})
		if rwErr != nil {
			return nil, fmt.Errorf("m3-g4 ValueLogRewriteOnline pass %d: %w", pass+1, rwErr)
		}
		rewritePasses++
		if rwStats.SourceSegmentsRequested == 0 || (rwStats.RecordsCopied == 0 && rwStats.SourceSegmentsUnreferenced == 0) {
			break
		}
	}
	afterRewriteDisk, err := measureM3DirDiskUsage(sharedDir)
	if err == nil {
		curve = append(curve, M3DiskUsagePoint{
			Stage:          "after_vlog_rewrite",
			AllocatedBytes: afterRewriteDisk.AllocatedBytes,
			LogicalBytes:   afterRewriteDisk.LogicalBytes,
			FileCount:      afterRewriteDisk.FileCount,
			ElapsedMS:      float64(time.Since(maintStart).Microseconds()) / 1000.0,
		})
	}

	prevAlloc := afterRewriteDisk.AllocatedBytes
	for pass := 0; pass < 4; pass++ {
		csStats, csErr := sharedDB.CompactStorage(ctx, treedb.CompactStorageOptions{
			Mode: treedb.CompactStorageFull,
		})
		if csErr != nil {
			return nil, fmt.Errorf("m3-g4 CompactStorage pass %d: %w", pass+1, csErr)
		}
		rewritePasses++
		curDisk, derr := measureM3DirDiskUsage(sharedDir)
		if derr == nil {
			curve = append(curve, M3DiskUsagePoint{
				Stage:          fmt.Sprintf("after_compact_storage_pass_%d", pass+1),
				AllocatedBytes: curDisk.AllocatedBytes,
				LogicalBytes:   curDisk.LogicalBytes,
				FileCount:      curDisk.FileCount,
				ElapsedMS:      float64(time.Since(maintStart).Microseconds()) / 1000.0,
			})
		}
		shrunk := derr == nil && curDisk.AllocatedBytes < prevAlloc
		if derr == nil {
			prevAlloc = curDisk.AllocatedBytes
		}
		if !shrunk && csStats.ValueLogRewrite.RecordsCopied == 0 && csStats.ValueLogGC.SegmentsDeleted == 0 {
			break
		}
	}
	maintDur := time.Since(maintStart)
	stopMaintHotWorkers()
	maintLatMu.Lock()
	maintHotSummary := ComputeM1LatencySummary(maintHotLats)
	maintLatMu.Unlock()

	afterDisk, err := measureM3DirDiskUsage(sharedDir)
	if err != nil {
		return nil, fmt.Errorf("m3-g4 measure after disk: %w", err)
	}

	// 5. Verify 0 cold keys remain in SharedDB AND 100% integrity of hot & cold keys!
	coldRemaining := 0
	for rIdx := hotCount; rIdx < numRanges; rIdx++ {
		b := bounds[rIdx]
		it, ierr := sharedDB.Iterator(b.StartKey, b.EndKey)
		if ierr != nil {
			return nil, fmt.Errorf("m3-g4 iterate cold bounds %d: %w", rIdx, ierr)
		}
		for ; it.Valid(); it.Next() {
			coldRemaining++
		}
		_ = it.Close()
	}

	expectedHotKeys, verifiedHotKeys := 0, 0
	for rIdx := 0; rIdx < hotCount; rIdx++ {
		for _, sample := range sampleKeys[rIdx] {
			expectedHotKeys++
			got, gerr := sharedDB.Get([]byte(sample.Key))
			if gerr == nil && bytes.Equal(got, sample.Val) {
				verifiedHotKeys++
			}
		}
	}
	hotWrittenMu.Lock()
	for k, wantVal := range hotWritten {
		expectedHotKeys++
		got, gerr := sharedDB.Get([]byte(k))
		if gerr == nil && bytes.Equal(got, wantVal) {
			verifiedHotKeys++
		}
	}
	hotWrittenMu.Unlock()

	expectedColdKeys, verifiedColdKeys := 0, 0
	for rIdx := hotCount; rIdx < numRanges; rIdx++ {
		for _, sample := range sampleKeys[rIdx] {
			expectedColdKeys++
			rerr := hosts[rIdx].Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
				got, gerr := db.Get([]byte(sample.Key))
				if gerr != nil || !bytes.Equal(got, sample.Val) {
					return fmt.Errorf("cold key %s mismatch", sample.Key)
				}
				return nil
			})
			if rerr == nil {
				verifiedColdKeys++
			}
		}
	}

	// Summarize latencies & NVMe reclamation percentages.
	mountSummary := ComputeM1LatencySummary(mountLats)
	mountFirstSummary := ComputeM1LatencySummary(mountFirstLats)
	coldMissSummary := ComputeM1LatencySummary(coldMissLats)
	warmRAMSummary := ComputeM1LatencySummary(warmRAMLats)
	warmDiskSummary := ComputeM1LatencySummary(warmDiskLats)

	warmHits := warmRAMHits + warmDiskHits
	warmMisses := warmRAMMisses + warmDiskMisses
	var warmHitRate float64
	if warmHits+warmMisses > 0 {
		warmHitRate = float64(warmHits) / float64(warmHits+warmMisses) * 100.0
	}
	var warmRAMSpeedup, warmDiskSpeedup float64
	if warmRAMSummary.P50MS > 0 {
		warmRAMSpeedup = coldMissSummary.P50MS / warmRAMSummary.P50MS
	}
	if warmDiskSummary.P50MS > 0 {
		warmDiskSpeedup = coldMissSummary.P50MS / warmDiskSummary.P50MS
	}

	var demotedShare float64
	if totalLogicalBytes > 0 {
		demotedShare = float64(demotedLogicalBytes) / float64(totalLogicalBytes)
	}
	reclaimedAlloc := beforeDisk.AllocatedBytes - afterDisk.AllocatedBytes
	reclaimedLogical := beforeDisk.LogicalBytes - afterDisk.LogicalBytes
	var reclaimedPct, reclaimedLogicalPct float64
	if expDemoted := float64(beforeDisk.AllocatedBytes) * demotedShare; expDemoted > 0 {
		reclaimedPct = float64(reclaimedAlloc) / expDemoted * 100.0
	}
	if expDemotedLog := float64(beforeDisk.LogicalBytes) * demotedShare; expDemotedLog > 0 {
		reclaimedLogicalPct = float64(reclaimedLogical) / expDemotedLog * 100.0
	}

	var hotP99DeltaPct float64
	if hotBaseLat.P99MS > 0 {
		hotP99DeltaPct = (concHotSummary.P99MS - hotBaseLat.P99MS) / hotBaseLat.P99MS * 100.0
	}

	totalHotErrs := hotBaseErrs + concHotErrsVal + maintHotErrs.Load()
	totalColdErrs := concColdErrsVal
	telValid := mountFirstSummary.Count > 0 && coldMissRangeGets > 0 && beforeDisk.AllocatedBytes > 0 && expectedColdKeys > 0 && maintHotSummary.Count > 0
	g3Passed := telValid &&
		mountFullObjGets == 0 &&
		mountFirstSummary.P99MS < m3Gate3MaxMountFirstReadP99MS &&
		warmHits > 0
	g4Passed := telValid &&
		reclaimedAlloc > 0 &&
		reclaimedPct >= m3Gate4MinReclaimPct &&
		coldRemaining == 0 &&
		verifiedHotKeys == expectedHotKeys &&
		verifiedColdKeys == expectedColdKeys &&
		totalHotErrs == 0 &&
		totalColdErrs == 0

	return &M3ColdTieringReclaimResult{
		TotalRanges:                  numRanges,
		HotRanges:                    hotCount,
		DemotedRanges:                demoteCount,
		DemotedSharePct:              demotedShare * 100.0,
		DatasetLogicalBytes:          totalLogicalBytes,
		DemotedLogicalBytes:          demotedLogicalBytes,
		S3PutLatencyMS:               float64(s3Put.Microseconds()) / 1000.0,
		S3GetLatencyMS:               float64(s3Get.Microseconds()) / 1000.0,
		MountFullObjectGets:          mountFullObjGets,
		MountLatency:                 mountSummary,
		MountFirstReadLatency:        mountFirstSummary,
		ColdMissRangeGets:            coldMissRangeGets,
		ColdMissLatency:              coldMissSummary,
		WarmRAMHits:                  warmRAMHits,
		WarmDiskHits:                 warmDiskHits,
		WarmCacheHits:                warmHits,
		WarmCacheMisses:              warmMisses,
		WarmHitRatePct:               warmHitRate,
		WarmRAMHitLatency:            warmRAMSummary,
		WarmDiskHitLatency:           warmDiskSummary,
		WarmRAMSpeedup:               warmRAMSpeedup,
		WarmDiskSpeedup:              warmDiskSpeedup,
		BeforeDiskAllocatedBytes:     beforeDisk.AllocatedBytes,
		BeforeDiskLogicalBytes:       beforeDisk.LogicalBytes,
		AfterDiskAllocatedBytes:      afterDisk.AllocatedBytes,
		AfterDiskLogicalBytes:        afterDisk.LogicalBytes,
		ReclaimedDiskAllocatedBytes:  reclaimedAlloc,
		ReclaimedDiskLogicalBytes:    reclaimedLogical,
		ReclaimedPctOfDemoted:        reclaimedPct,
		ReclaimedLogicalPctOfDemoted: reclaimedLogicalPct,
		ReclamationCurve:             curve,
		MaintenanceDurationMS:        float64(maintDur.Microseconds()) / 1000.0,
		RewritePasses:                rewritePasses,
		ColdKeysRemainingInSharedDB:  coldRemaining,
		ExpectedHotKeys:              expectedHotKeys,
		VerifiedHotKeys:              verifiedHotKeys,
		ExpectedColdKeys:             expectedColdKeys,
		VerifiedColdKeys:             verifiedColdKeys,
		HotBaselineLatency:           hotBaseLat,
		ConcurrentHotLatency:         concHotSummary,
		ConcurrentColdLatency:        concColdSummary,
		ConcurrentColdRangeGets:      concColdRangeGets,
		MaintConcurrentHotLatency:    maintHotSummary,
		ConcurrentHotP99DeltaPct:     hotP99DeltaPct,
		ConcurrentHotErrors:          totalHotErrs,
		ConcurrentColdErrors:         totalColdErrs,
		TelemetryValid:               telValid,
		GateM3G3Passed:               g3Passed,
		GateM3G4Passed:               g4Passed,
	}, nil
}

// -----------------------------------------------------------------------------
// Median Aggregation Helpers (Propagating Non-Median Failures & Invariants)
// -----------------------------------------------------------------------------

func medianM3ZipfHotspot(runs []*M3ZipfHotspotResult) *M3ZipfHotspotResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M3ZipfHotspotResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].LatencyReductionFactor < cp[j].LatencyReductionFactor
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.ReplicaMoves > med.ReplicaMoves {
			med.ReplicaMoves = r.ReplicaMoves
		}
		if r.ReplicaBytesCopied > med.ReplicaBytesCopied {
			med.ReplicaBytesCopied = r.ReplicaBytesCopied
		}
		if r.StreamsServed > med.StreamsServed {
			med.StreamsServed = r.StreamsServed
		}
		if r.OscillationMoves > med.OscillationMoves {
			med.OscillationMoves = r.OscillationMoves
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		if r.LostWrites > med.LostWrites {
			med.LostWrites = r.LostWrites
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM3ScaleOut(runs []*M3ScaleOutResult) *M3ScaleOutResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M3ScaleOutResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].PostByteSkewPct < cp[j].PostByteSkewPct
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.OscillationMoves > med.OscillationMoves {
			med.OscillationMoves = r.OscillationMoves
		}
		if r.SteadyStateSoakMoves > med.SteadyStateSoakMoves {
			med.SteadyStateSoakMoves = r.SteadyStateSoakMoves
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		if r.LostWrites > med.LostWrites {
			med.LostWrites = r.LostWrites
		}
		if r.ColdPhaseReads < 1 {
			med.ColdPhaseReads = r.ColdPhaseReads
		}
		if r.ColdPhaseWrites < 1 {
			med.ColdPhaseWrites = r.ColdPhaseWrites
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

func medianM3ColdTieringReclaim(runs []*M3ColdTieringReclaimResult) *M3ColdTieringReclaimResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M3ColdTieringReclaimResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].ReclaimedPctOfDemoted < cp[j].ReclaimedPctOfDemoted
	})
	med := *cp[len(cp)/2]
	allG3, allG4 := true, true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.MountFullObjectGets > med.MountFullObjectGets {
			med.MountFullObjectGets = r.MountFullObjectGets
		}
		if r.ColdKeysRemainingInSharedDB > med.ColdKeysRemainingInSharedDB {
			med.ColdKeysRemainingInSharedDB = r.ColdKeysRemainingInSharedDB
		}
		if r.ExpectedHotKeys <= 0 || r.VerifiedHotKeys < r.ExpectedHotKeys {
			med.ExpectedHotKeys = r.ExpectedHotKeys
			med.VerifiedHotKeys = r.VerifiedHotKeys
		}
		if r.ExpectedColdKeys <= 0 || r.VerifiedColdKeys < r.ExpectedColdKeys {
			med.ExpectedColdKeys = r.ExpectedColdKeys
			med.VerifiedColdKeys = r.VerifiedColdKeys
		}
		if r.ConcurrentHotErrors > med.ConcurrentHotErrors {
			med.ConcurrentHotErrors = r.ConcurrentHotErrors
		}
		if r.ConcurrentColdErrors > med.ConcurrentColdErrors {
			med.ConcurrentColdErrors = r.ConcurrentColdErrors
		}
		if r.ReclaimedDiskAllocatedBytes <= 0 {
			med.ReclaimedDiskAllocatedBytes = r.ReclaimedDiskAllocatedBytes
			med.AfterDiskAllocatedBytes = r.AfterDiskAllocatedBytes
			med.ReclaimedPctOfDemoted = r.ReclaimedPctOfDemoted
		}
		if !r.GateM3G3Passed {
			allG3 = false
		}
		if !r.GateM3G4Passed {
			allG4 = false
		}
	}
	med.GateM3G3Passed = allG3
	med.GateM3G4Passed = allG4
	return &med
}

// -----------------------------------------------------------------------------
// Report Rendering & Export
// -----------------------------------------------------------------------------

// WriteJSON persists the M3SuiteReport as indented JSON.
func (r *M3SuiteReport) WriteJSON(path string) error {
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
func (r *M3SuiteReport) WriteMarkdown(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(r.RenderMarkdown()), 0o644)
}

// RenderMarkdown renders a concise, honest Markdown summary of all executed M3 cells.
func (r *M3SuiteReport) RenderMarkdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# M3 Two-Speed Auto-Balancer & S3/R2 Cold-Tiering Benchmark Report\n\n")
	fmt.Fprintf(&b, "- Timestamp: `%s`\n", r.Timestamp.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Scale: `%s` | FSync: `%v` | Repeats: `%d` | Overall: **%s**\n\n",
		r.Scale, r.FSync, r.Repeats, passFail(r.Passed))

	if g1 := r.ZipfHotspot; g1 != nil {
		fmt.Fprintf(&b, "## Gate M3-G1: Fast Hotspot Mitigation (Fast Lease Loop, 0 Replica Byte Copies)\n\n")
		fmt.Fprintf(&b, "_Model disclosure: 3 co-located nodes on 1 host using per-node concurrency cap (`perNodeCap = 2`) with `1.08x` single-node open-loop overload calibration._\n\n")
		fmt.Fprintf(&b, "| Ranges | Concurrency | Lease Transfers | Replica Bytes Copied | Before p50 / p99 (ms) | After p50 / p99 (ms) | p99 Reduction | Before -> After ops/s | Oscillations | Errors / Lost | Gate |\n")
		fmt.Fprintf(&b, "|---:|---:|---:|---:|---|---|---:|---|---:|---|---|\n")
		fmt.Fprintf(&b, "| %d | %d | %d (%d cycles) | %d | %.2f / %.2f | %.2f / %.2f | **%.2fx** | %.1f -> %.1f | %d | %d / %d | **%s** |\n\n",
			g1.Ranges, g1.Concurrency, g1.LeaseTransfers, g1.FastLoopCycles, g1.ReplicaBytesCopied,
			g1.BeforeLatency.P50MS, g1.BeforeLatency.P99MS, g1.AfterLatency.P50MS, g1.AfterLatency.P99MS,
			g1.LatencyReductionFactor, g1.BeforeOpsPerSec, g1.AfterOpsPerSec,
			g1.OscillationMoves, g1.Errors, g1.LostWrites, passFail(g1.GatePassed))
	}

	if g2 := r.ScaleOut; g2 != nil {
		fmt.Fprintf(&b, "## Gate M3-G2: 3->5 Online Scale-Out Convergence, Zero Thrash & Porcupine\n\n")
		fmt.Fprintf(&b, "| Nodes | Ranges | Replica / Lease Moves | Pre -> Post Byte Skew | Pre -> Post QPS Skew | Soak Moves / Oscillations (Simulated / Wall) | Hot<->Cold Trips | Foreground Ops | Porcupine | Errors / Lost | Gate |\n")
		fmt.Fprintf(&b, "|---|---:|---|---|---|---:|---:|---:|---|---|---|\n")
		fmt.Fprintf(&b, "| %d -> %d | %d | %d / %d | %.1f%% -> **%.2f%%** | %.1f%% -> **%.2f%%** | %d / %d (%ds sim / %.2fs wall, live skew <= %.2f%%) | %d | %d | `%s` | %d / %d | **%s** |\n\n",
			g2.InitialNodes, g2.FinalNodes, g2.Ranges, g2.ReplicaMoves, g2.LeaseTransfers,
			g2.PreByteSkewPct, g2.PostByteSkewPct, g2.PreQPSSkewPct, g2.PostQPSSkewPct,
			g2.SteadyStateSoakMoves, g2.OscillationMoves, g2.SimulatedSoakSeconds, g2.SoakWallSeconds, g2.SoakLiveQPSMaxSkewPct,
			g2.HotColdRoundTrips, g2.ForegroundOps, g2.Linearizability.PorcupineStatus,
			g2.Errors, g2.LostWrites, passFail(g2.GatePassed))
	}

	if g34 := r.ColdTiering; g34 != nil {
		fmt.Fprintf(&b, "## Gate M3-G3: Lazy Cold Mount & NodeColdCache (S3Sim %.1fms PUT / %.1fms GET)\n\n",
			g34.S3PutLatencyMS, g34.S3GetLatencyMS)
		fmt.Fprintf(&b, "| Demoted Ranges | Mount `/objects/` Full GETs | Mount p50 / p99 (ms) | Mount + 1st Read p50 / p99 (ms) | Cold Miss p50 (ms) | Warm RAM p50 (ms, Speedup) | Warm Disk p50 (ms, Speedup) | Warm Hit Rate | Gate |\n")
		fmt.Fprintf(&b, "|---|---:|---|---|---:|---|---|---:|---|\n")
		fmt.Fprintf(&b, "| %d / %d (%.0f%%) | %d | %.2f / %.2f | %.2f / **%.2f** | %.2f | %.3f (**%.1fx**) | %.3f (**%.1fx**) | **%.1f%%** | **%s** |\n\n",
			g34.DemotedRanges, g34.TotalRanges, g34.DemotedSharePct, g34.MountFullObjectGets,
			g34.MountLatency.P50MS, g34.MountLatency.P99MS,
			g34.MountFirstReadLatency.P50MS, g34.MountFirstReadLatency.P99MS,
			g34.ColdMissLatency.P50MS,
			g34.WarmRAMHitLatency.P50MS, g34.WarmRAMSpeedup,
			g34.WarmDiskHitLatency.P50MS, g34.WarmDiskSpeedup,
			g34.WarmHitRatePct, passFail(g34.GateM3G3Passed))

		fmt.Fprintf(&b, "## Gate M3-G4: NVMe Reclamation & Concurrent Lock-Isolation Audit\n\n")
		fmt.Fprintf(&b, "| Dataset (MiB) | Before NVMe Alloc (MiB) | After NVMe Alloc (MiB) | Reclaimed of Demoted (%%) | Post-Demote Maint (ms) | Cold Keys Left | Hot / Cold Verified | Hot p99 Base -> Conc (ms) | Conc Cold Range GETs | Maint Hot Ops (p99 ms) | Errors | Gate |\n")
		fmt.Fprintf(&b, "|---:|---:|---:|---:|---:|---:|---|---|---:|---|---|---|\n")
		fmt.Fprintf(&b, "| %.1f | %.2f | %.2f | **%.2f%%** | %.1f (%d passes) | %d | %d/%d / %d/%d | %.2f -> %.2f (%+.1f%%) | %d | %d (%.2f) | %d / %d | **%s** |\n\n",
			float64(g34.DatasetLogicalBytes)/(1024*1024),
			float64(g34.BeforeDiskAllocatedBytes)/(1024*1024),
			float64(g34.AfterDiskAllocatedBytes)/(1024*1024),
			g34.ReclaimedPctOfDemoted,
			g34.MaintenanceDurationMS, g34.RewritePasses,
			g34.ColdKeysRemainingInSharedDB,
			g34.VerifiedHotKeys, g34.ExpectedHotKeys, g34.VerifiedColdKeys, g34.ExpectedColdKeys,
			g34.HotBaselineLatency.P99MS, g34.ConcurrentHotLatency.P99MS, g34.ConcurrentHotP99DeltaPct,
			g34.ConcurrentColdRangeGets,
			g34.MaintConcurrentHotLatency.Count, g34.MaintConcurrentHotLatency.P99MS,
			g34.ConcurrentHotErrors, g34.ConcurrentColdErrors, passFail(g34.GateM3G4Passed))
	}
	return b.String()
}
