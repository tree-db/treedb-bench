package clusterbench

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"go.mongodb.org/mongo-driver/v2/bson"
	"google.golang.org/protobuf/proto"

	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/protocol/mongo_gateway/wire"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	m1Gate1MaxP99PauseMS  = 25.0
	m1Gate2MaxP99ReadMS   = 1.0
	m1Gate3MaxOverheadPct = 8.0
)

// M1LatencySummary reports percentile latencies in milliseconds including p999.
type M1LatencySummary struct {
	Count  int     `json:"count"`
	MinMS  float64 `json:"min_ms"`
	P50MS  float64 `json:"p50_ms"`
	P95MS  float64 `json:"p95_ms"`
	P99MS  float64 `json:"p99_ms"`
	P999MS float64 `json:"p999_ms"`
	MaxMS  float64 `json:"max_ms"`
}

// ComputeM1LatencySummary computes min/p50/p95/p99/p999/max (in ms).
func ComputeM1LatencySummary(samples []time.Duration) M1LatencySummary {
	n := len(samples)
	if n == 0 {
		return M1LatencySummary{}
	}
	cp := make([]time.Duration, n)
	copy(cp, samples)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	toMS := func(d time.Duration) float64 {
		return float64(d) / float64(time.Millisecond)
	}
	pct := func(p float64) float64 {
		if n == 1 {
			return toMS(cp[0])
		}
		idx := int(math.Ceil(p*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return toMS(cp[idx])
	}
	return M1LatencySummary{
		Count:  n,
		MinMS:  toMS(cp[0]),
		P50MS:  pct(0.50),
		P95MS:  pct(0.95),
		P99MS:  pct(0.99),
		P999MS: pct(0.999),
		MaxMS:  toMS(cp[n-1]),
	}
}

// M1RemoteCluster points the M1 harness at an externally running 3-host cluster
// (e.g., host111 + host171 + host185) and optional 1-node bare control node.
type M1RemoteCluster struct {
	HTTPAddrs         []string `json:"http_addrs,omitempty"`
	NativeAddrs       []string `json:"native_addrs,omitempty"`
	PGAddrs           []string `json:"pg_addrs,omitempty"`
	MongoAddrs        []string `json:"mongo_addrs,omitempty"`
	PprofAddrs        []string `json:"pprof_addrs,omitempty"`
	ControlNativeAddr string   `json:"control_native_addr,omitempty"`
	ControlPGAddr     string   `json:"control_pg_addr,omitempty"`
	ControlMongoAddr  string   `json:"control_mongo_addr,omitempty"`
	ControlPprofAddr  string   `json:"control_pprof_addr,omitempty"`
	MTLSPlainSinkAddr string   `json:"mtls_plain_sink_addr,omitempty"`
	MTLSTLSSinkAddr   string   `json:"mtls_tls_sink_addr,omitempty"`
	MTLSListenAddr    string   `json:"mtls_listen_addr,omitempty"`
	TLSCAFile         string   `json:"tls_ca_file,omitempty"`
	TLSCertFile       string   `json:"tls_cert_file,omitempty"`
	TLSKeyFile        string   `json:"tls_key_file,omitempty"`
	PartitionID       string   `json:"partition_id,omitempty"`
	IncludeAdminDrain bool     `json:"include_admin_drain,omitempty"`
}

// M1Config configures executing the Milestone 1 HA & multi-protocol suite.
type M1Config struct {
	Cells       []string         `json:"cells,omitempty"`
	Scale       Scale            `json:"scale,omitempty"`
	Concurrency int              `json:"concurrency,omitempty"`
	Duration    time.Duration    `json:"duration,omitempty"`
	FSync       bool             `json:"fsync"`
	DataRoot    string           `json:"data_root,omitempty"`
	PprofDir    string           `json:"pprof_dir,omitempty"`
	Repeats     int              `json:"repeats,omitempty"`
	Remote      *M1RemoteCluster `json:"remote,omitempty"`
}

// M1TransferLeaderResult captures Gate M1-G1 metrics.
type M1TransferLeaderResult struct {
	Concurrency          int                   `json:"concurrency"`
	TransfersExecuted    int                   `json:"transfers_executed"`
	HandoffsExecuted     int                   `json:"handoffs_executed"`
	TotalWrites          int64                 `json:"total_writes"`
	SucceededWrites      int64                 `json:"succeeded_writes"`
	FailedWrites         int64                 `json:"failed_writes"`
	LostWrites           int64                 `json:"lost_writes"`
	WriteOpsPerSec       float64               `json:"write_ops_per_sec"`
	WriteLatency         M1LatencySummary      `json:"write_latency"`
	TransferPauseLatency M1LatencySummary      `json:"transfer_pause_latency"`
	TransferControlMS    float64               `json:"transfer_control_ms"`
	DrainControlMS       float64               `json:"drain_control_ms,omitempty"`
	MaxCommitGapMS       float64               `json:"max_commit_gap_ms"`
	Linearizability      LinearizabilityResult `json:"linearizability"`
	TelemetryValid       bool                  `json:"telemetry_valid"`
	GatePassed           bool                  `json:"gate_passed"`
}

// M1SafeTimeReadResult captures Gate M1-G2 metrics.
type M1SafeTimeReadResult struct {
	Concurrency         int                   `json:"concurrency"`
	MaxStalenessMS      float64               `json:"max_staleness_ms"`
	TotalReads          int64                 `json:"total_reads"`
	ReadOpsPerSec       float64               `json:"read_ops_per_sec"`
	ReadLatency         M1LatencySummary      `json:"read_latency"`
	LeaderReadIndexRPCs int64                 `json:"leader_read_index_rpcs"`
	StalenessViolations int64                 `json:"staleness_violations"`
	SafeTimeUnixNano    int64                 `json:"safe_time_unix_nano"`
	AppliedIndex        uint64                `json:"applied_index"`
	Linearizability     LinearizabilityResult `json:"linearizability"`
	TelemetryValid      bool                  `json:"telemetry_valid"`
	GatePassed          bool                  `json:"gate_passed"`
}

// M1MTLSOverheadResult captures Gate M1-G3 metrics.
type M1MTLSOverheadResult struct {
	PayloadBytes          int              `json:"payload_bytes"`
	BurstSize             int              `json:"burst_size"`
	PlaintextMessages     int64            `json:"plaintext_messages"`
	PlaintextOpsPerSec    float64          `json:"plaintext_ops_per_sec"`
	PlaintextLatency      M1LatencySummary `json:"plaintext_latency"`
	MTLSMessages          int64            `json:"mtls_messages"`
	MTLSOpsPerSec         float64          `json:"mtls_ops_per_sec"`
	MTLSLatency           M1LatencySummary `json:"mtls_latency"`
	ThroughputOverheadPct float64          `json:"throughput_overhead_pct"`
	Handshakes            int64            `json:"handshakes"`
	TelemetryValid        bool             `json:"telemetry_valid"`
	GatePassed            bool             `json:"gate_passed"`
}

// M1ProtocolEntry captures one (protocol, topology) row in Gate M1-G4.
type M1ProtocolEntry struct {
	Protocol          string           `json:"protocol"`
	Topology          string           `json:"topology"`
	Concurrency       int              `json:"concurrency"`
	WriteOps          int64            `json:"write_ops"`
	ReadOps           int64            `json:"read_ops"`
	WriteOpsPerSec    float64          `json:"write_ops_per_sec"`
	ReadOpsPerSec     float64          `json:"read_ops_per_sec"`
	CombinedOpsPerSec float64          `json:"combined_ops_per_sec"`
	WriteLatency      M1LatencySummary `json:"write_latency"`
	ReadLatency       M1LatencySummary `json:"read_latency"`
	BytesPerOp        float64          `json:"bytes_per_op"`
	AllocsPerOp       float64          `json:"allocs_per_op"`
	RSSMiB            float64          `json:"rss_mib"`
	Errors            int64            `json:"errors"`
}

// M1MultiProtocolResult captures Gate M1-G4 metrics and pprof paths.
type M1MultiProtocolResult struct {
	Entries        []M1ProtocolEntry `json:"entries"`
	PprofFiles     []string          `json:"pprof_files,omitempty"`
	TelemetryValid bool              `json:"telemetry_valid"`
	GatePassed     bool              `json:"gate_passed"`
}

// M1SuiteReport is the top-level JSON and Markdown artifact for `-suite m1`.
type M1SuiteReport struct {
	GeneratedAt    string                  `json:"generated_at"`
	Scale          string                  `json:"scale"`
	Repeats        int                     `json:"repeats"`
	Cells          []string                `json:"cells"`
	Passed         bool                    `json:"passed"`
	TransferLeader *M1TransferLeaderResult `json:"m1_g1_transfer_leader,omitempty"`
	SafeTimeRead   *M1SafeTimeReadResult   `json:"m1_g2_safetime_read,omitempty"`
	MTLSOverhead   *M1MTLSOverheadResult   `json:"m1_g3_mtls_overhead,omitempty"`
	MultiProtocol  *M1MultiProtocolResult  `json:"m1_g4_multi_protocol,omitempty"`
	PprofDir       string                  `json:"pprof_dir,omitempty"`
	Telemetry      ClusterTelemetry        `json:"telemetry"`
}

// M1NodeStats is served by `treedb_cluster_bench serve-m1-node` at `/debug/m1/stats`.
type M1NodeStats struct {
	NodeID           uint64 `json:"node_id"`
	PartitionID      string `json:"partition_id"`
	Role             string `json:"role"`
	LeaderHint       string `json:"leader_hint,omitempty"`
	SafeTimeUnixNano int64  `json:"safe_time_unix_nano"`
	AppliedIndex     uint64 `json:"applied_index"`
	AppliedEpoch     uint64 `json:"applied_epoch"`
	RSSBytes         uint64 `json:"rss_bytes"`
	HeapAllocBytes   uint64 `json:"heap_alloc_bytes"`
	TotalAllocBytes  uint64 `json:"total_alloc_bytes"`
	Mallocs          uint64 `json:"mallocs"`
	Goroutines       int    `json:"goroutines"`
	NativeAddr       string `json:"native_addr,omitempty"`
	PGAddr           string `json:"pg_addr,omitempty"`
	MongoAddr        string `json:"mongo_addr,omitempty"`
	HTTPURL          string `json:"http_url,omitempty"`
	RaftAddr         string `json:"raft_addr,omitempty"`
}

// NormalizeM1CellName canonicalizes M1 cell aliases.
func NormalizeM1CellName(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "m1-g1", "g1", "transfer", "transfer-leader", "transfer_leader":
		return "M1-G1", nil
	case "m1-g2", "g2", "safetime", "safe-time", "follower-read", "follower_read":
		return "M1-G2", nil
	case "m1-g3", "g3", "mtls", "tls", "mtls13":
		return "M1-G3", nil
	case "m1-g4", "g4", "protocols", "multi-protocol", "multiprotocol":
		return "M1-G4", nil
	default:
		return "", fmt.Errorf("clusterbench: unknown M1 cell %q (expected M1-G1..M1-G4)", raw)
	}
}

// ValidateM1Report performs fail-closed validation on an M1SuiteReport.
func ValidateM1Report(rep *M1SuiteReport) error {
	if rep == nil {
		return errors.New("m1: report is nil")
	}
	if len(rep.Cells) == 0 {
		return errors.New("m1: report has no cells")
	}
	for _, cell := range rep.Cells {
		switch cell {
		case "M1-G1":
			r := rep.TransferLeader
			if r == nil {
				return errors.New("m1: missing M1-G1 TransferLeader result")
			}
			if !r.TelemetryValid || r.SucceededWrites <= 0 || r.WriteLatency.Count <= 0 {
				return fmt.Errorf("m1: M1-G1 invalid telemetry (valid=%v writes=%d latCount=%d)",
					r.TelemetryValid, r.SucceededWrites, r.WriteLatency.Count)
			}
			if r.LostWrites != 0 {
				return fmt.Errorf("m1: M1-G1 LostWrites=%d, want 0", r.LostWrites)
			}
			if r.FailedWrites != 0 {
				return fmt.Errorf("m1: M1-G1 FailedWrites=%d, want 0", r.FailedWrites)
			}
			if !r.Linearizability.Passed || r.Linearizability.PorcupineStatus != "ok" {
				return fmt.Errorf("m1: M1-G1 Porcupine failed (status=%q passed=%v)",
					r.Linearizability.PorcupineStatus, r.Linearizability.Passed)
			}
		case "M1-G2":
			r := rep.SafeTimeRead
			if r == nil {
				return errors.New("m1: missing M1-G2 SafeTimeRead result")
			}
			if !r.TelemetryValid || r.TotalReads <= 0 || r.ReadLatency.Count <= 0 {
				return fmt.Errorf("m1: M1-G2 invalid telemetry (valid=%v reads=%d latCount=%d)",
					r.TelemetryValid, r.TotalReads, r.ReadLatency.Count)
			}
			if r.LeaderReadIndexRPCs != 0 {
				return fmt.Errorf("m1: M1-G2 LeaderReadIndexRPCs=%d, want 0", r.LeaderReadIndexRPCs)
			}
			if r.StalenessViolations != 0 {
				return fmt.Errorf("m1: M1-G2 StalenessViolations=%d, want 0", r.StalenessViolations)
			}
			if !r.Linearizability.Passed || r.Linearizability.PorcupineStatus != "ok" {
				return fmt.Errorf("m1: M1-G2 Porcupine failed (status=%q passed=%v)",
					r.Linearizability.PorcupineStatus, r.Linearizability.Passed)
			}
		case "M1-G3":
			r := rep.MTLSOverhead
			if r == nil {
				return errors.New("m1: missing M1-G3 MTLSOverhead result")
			}
			if !r.TelemetryValid || r.PlaintextOpsPerSec <= 0 || r.MTLSOpsPerSec <= 0 || r.Handshakes <= 0 {
				return fmt.Errorf("m1: M1-G3 invalid telemetry (valid=%v plain=%.2f mtls=%.2f handshakes=%d)",
					r.TelemetryValid, r.PlaintextOpsPerSec, r.MTLSOpsPerSec, r.Handshakes)
			}
		case "M1-G4":
			r := rep.MultiProtocol
			if r == nil {
				return errors.New("m1: missing M1-G4 MultiProtocol result")
			}
			if !r.TelemetryValid || len(r.Entries) == 0 {
				return fmt.Errorf("m1: M1-G4 invalid telemetry (valid=%v entries=%d)",
					r.TelemetryValid, len(r.Entries))
			}
			for _, e := range r.Entries {
				if e.Errors != 0 {
					return fmt.Errorf("m1: M1-G4 %s/%s had %d errors", e.Protocol, e.Topology, e.Errors)
				}
				if e.WriteOpsPerSec <= 0 || e.ReadOpsPerSec <= 0 {
					return fmt.Errorf("m1: M1-G4 %s/%s invalid throughput (w=%.2f r=%.2f)",
						e.Protocol, e.Topology, e.WriteOpsPerSec, e.ReadOpsPerSec)
				}
			}
		}
	}
	return nil
}

// ValidateM1Config validates M1Config fail-closed so partial or mismatched
// remote/TLS configurations never silently fall back to local loopback clusters.
func ValidateM1Config(cfg M1Config) error {
	cells := cfg.Cells
	if len(cells) == 0 {
		cells = []string{"M1-G1", "M1-G2", "M1-G3", "M1-G4"}
	}
	normCells := make([]string, 0, len(cells))
	for _, raw := range cells {
		c, err := NormalizeM1CellName(raw)
		if err != nil {
			return err
		}
		normCells = append(normCells, c)
	}
	if cfg.Remote == nil {
		return nil
	}
	for _, c := range normCells {
		if err := validateM1RemoteForCell(cfg.Remote, c); err != nil {
			return err
		}
	}
	return nil
}

func validateM1RemoteTLS(rem *M1RemoteCluster) error {
	if rem == nil {
		return nil
	}
	hasCert := strings.TrimSpace(rem.TLSCertFile) != ""
	hasKey := strings.TrimSpace(rem.TLSKeyFile) != ""
	hasCA := strings.TrimSpace(rem.TLSCAFile) != ""
	if hasCert != hasKey {
		return errors.New("m1: remote TLS config requires both tls_cert_file and tls_key_file")
	}
	if (hasCert || hasKey) && !hasCA {
		return errors.New("m1: remote TLS config requires tls_ca_file when cert/key are provided")
	}
	return nil
}

func validateM1RemoteForCell(rem *M1RemoteCluster, cell string) error {
	if rem == nil {
		return nil
	}
	if err := validateM1RemoteTLS(rem); err != nil {
		return err
	}
	hasAnyEndpoint := len(rem.HTTPAddrs) > 0 ||
		len(rem.NativeAddrs) > 0 ||
		len(rem.PGAddrs) > 0 ||
		len(rem.MongoAddrs) > 0 ||
		len(rem.PprofAddrs) > 0 ||
		strings.TrimSpace(rem.ControlNativeAddr) != "" ||
		strings.TrimSpace(rem.ControlPGAddr) != "" ||
		strings.TrimSpace(rem.ControlMongoAddr) != "" ||
		strings.TrimSpace(rem.ControlPprofAddr) != "" ||
		strings.TrimSpace(rem.MTLSPlainSinkAddr) != "" ||
		strings.TrimSpace(rem.MTLSTLSSinkAddr) != "" ||
		strings.TrimSpace(rem.MTLSListenAddr) != "" ||
		strings.TrimSpace(rem.TLSCAFile) != "" ||
		strings.TrimSpace(rem.TLSCertFile) != "" ||
		strings.TrimSpace(rem.TLSKeyFile) != "" ||
		rem.IncludeAdminDrain
	if !hasAnyEndpoint {
		return errors.New("m1: non-nil Remote cluster configuration has no endpoints or options set")
	}

	switch cell {
	case "M1-G1":
		if len(rem.HTTPAddrs) < 3 {
			return fmt.Errorf("m1-g1: remote mode requires >= 3 http_addrs, got %d", len(rem.HTTPAddrs))
		}
	case "M1-G2":
		if len(rem.HTTPAddrs) < 3 {
			return fmt.Errorf("m1-g2: remote mode requires >= 3 http_addrs, got %d", len(rem.HTTPAddrs))
		}
		if len(rem.NativeAddrs) < 3 {
			return fmt.Errorf("m1-g2: remote mode requires >= 3 native_addrs, got %d", len(rem.NativeAddrs))
		}
		if len(rem.NativeAddrs) != len(rem.HTTPAddrs) {
			return fmt.Errorf("m1-g2: remote native_addrs (%d) must match http_addrs (%d)", len(rem.NativeAddrs), len(rem.HTTPAddrs))
		}
		if len(rem.PprofAddrs) != len(rem.NativeAddrs) {
			return fmt.Errorf("m1-g2: remote mode requires pprof_addrs (%d) matching native_addrs (%d) for /debug/m1/stats telemetry", len(rem.PprofAddrs), len(rem.NativeAddrs))
		}
	case "M1-G3":
		hasPlain := strings.TrimSpace(rem.MTLSPlainSinkAddr) != ""
		hasTLS := strings.TrimSpace(rem.MTLSTLSSinkAddr) != ""
		hasListen := strings.TrimSpace(rem.MTLSListenAddr) != ""
		hasExtTLS := strings.TrimSpace(rem.TLSCAFile) != "" || strings.TrimSpace(rem.TLSCertFile) != "" || strings.TrimSpace(rem.TLSKeyFile) != ""
		if hasPlain != hasTLS {
			return errors.New("m1-g3: remote mode requires both mtls_plain_sink_addr and mtls_tls_sink_addr")
		}
		if hasListen && !hasPlain {
			return errors.New("m1-g3: mtls_listen_addr requires both mtls_plain_sink_addr and mtls_tls_sink_addr")
		}
		if hasExtTLS && !hasPlain {
			return errors.New("m1-g3: external TLS credentials require remote mtls_plain_sink_addr and mtls_tls_sink_addr")
		}
		if hasPlain && (strings.TrimSpace(rem.TLSCAFile) == "" || strings.TrimSpace(rem.TLSCertFile) == "" || strings.TrimSpace(rem.TLSKeyFile) == "") {
			return errors.New("m1-g3: remote mTLS sinks require tls_ca_file, tls_cert_file, and tls_key_file")
		}
		if !hasPlain {
			return errors.New("m1-g3: remote cluster config specified without mtls_plain_sink_addr and mtls_tls_sink_addr")
		}
	case "M1-G4":
		if len(rem.NativeAddrs) < 3 {
			return fmt.Errorf("m1-g4: remote mode requires >= 3 native_addrs, got %d", len(rem.NativeAddrs))
		}
		n := len(rem.NativeAddrs)
		if len(rem.HTTPAddrs) != n || len(rem.PGAddrs) != n || len(rem.MongoAddrs) != n || len(rem.PprofAddrs) != n {
			return fmt.Errorf("m1-g4: remote mode requires equal-length (>=3) lists: http=%d native=%d pg=%d mongo=%d pprof=%d",
				len(rem.HTTPAddrs), len(rem.NativeAddrs), len(rem.PGAddrs), len(rem.MongoAddrs), len(rem.PprofAddrs))
		}
		ctrlSet := 0
		for _, v := range []string{rem.ControlNativeAddr, rem.ControlPGAddr, rem.ControlMongoAddr, rem.ControlPprofAddr} {
			if strings.TrimSpace(v) != "" {
				ctrlSet++
			}
		}
		if ctrlSet != 0 && ctrlSet != 4 {
			return fmt.Errorf("m1-g4: partial 1-node control config (%d/4 fields set); must provide all 4 of control_native_addr, control_pg_addr, control_mongo_addr, control_pprof_addr", ctrlSet)
		}
	}
	return nil
}

// RunM1Suite executes all requested M1 cells (optionally repeated for median
// aggregation) and captures CPU/alloc/mutex/block pprof profiles when PprofDir is set.
func RunM1Suite(ctx context.Context, cfg M1Config) (*M1SuiteReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Scale == "" {
		cfg.Scale = ScaleSmoke
	}
	if len(cfg.Cells) == 0 {
		cfg.Cells = []string{"M1-G1", "M1-G2", "M1-G3", "M1-G4"}
	}
	normCells := make([]string, 0, len(cfg.Cells))
	for _, raw := range cfg.Cells {
		c, err := NormalizeM1CellName(raw)
		if err != nil {
			return nil, err
		}
		normCells = append(normCells, c)
	}
	cfg.Cells = normCells
	if err := ValidateM1Config(cfg); err != nil {
		return nil, err
	}
	if cfg.Repeats <= 0 {
		cfg.Repeats = 1
	}

	cleanupRoot := false
	dataRoot := cfg.DataRoot
	if dataRoot == "" {
		tmp, err := os.MkdirTemp("", "clusterbench-m1-*")
		if err != nil {
			return nil, err
		}
		dataRoot = tmp
		cleanupRoot = true
	}
	if cleanupRoot {
		defer func() { _ = os.RemoveAll(dataRoot) }()
	}
	cfg.DataRoot = dataRoot

	// Enable pprof capture across suite execution if requested.
	var pprofCleanup func() ([]string, error)
	if cfg.PprofDir != "" {
		var err error
		pprofCleanup, err = startM1Profiling(cfg.PprofDir)
		if err != nil {
			return nil, err
		}
	}

	var (
		g1Runs []*M1TransferLeaderResult
		g2Runs []*M1SafeTimeReadResult
		g3Runs []*M1MTLSOverheadResult
		g4Runs []*M1MultiProtocolResult
	)

	for repIdx := 0; repIdx < cfg.Repeats; repIdx++ {
		runCfg := cfg
		runCfg.DataRoot = filepath.Join(dataRoot, fmt.Sprintf("rep-%d", repIdx+1))
		if err := os.MkdirAll(runCfg.DataRoot, 0o755); err != nil {
			if pprofCleanup != nil {
				_, _ = pprofCleanup()
			}
			return nil, err
		}
		for _, cell := range cfg.Cells {
			if err := ctx.Err(); err != nil {
				if pprofCleanup != nil {
					_, _ = pprofCleanup()
				}
				return nil, err
			}
			switch cell {
			case "M1-G1":
				res, err := RunM1TransferLeaderCell(ctx, runCfg)
				if err != nil {
					if pprofCleanup != nil {
						_, _ = pprofCleanup()
					}
					return nil, fmt.Errorf("M1-G1 run %d: %w", repIdx+1, err)
				}
				g1Runs = append(g1Runs, res)
			case "M1-G2":
				res, err := RunM1SafeTimeReadCell(ctx, runCfg)
				if err != nil {
					if pprofCleanup != nil {
						_, _ = pprofCleanup()
					}
					return nil, fmt.Errorf("M1-G2 run %d: %w", repIdx+1, err)
				}
				g2Runs = append(g2Runs, res)
			case "M1-G3":
				res, err := RunM1MTLSOverheadCell(ctx, runCfg)
				if err != nil {
					if pprofCleanup != nil {
						_, _ = pprofCleanup()
					}
					return nil, fmt.Errorf("M1-G3 run %d: %w", repIdx+1, err)
				}
				g3Runs = append(g3Runs, res)
			case "M1-G4":
				res, err := RunM1MultiProtocolCell(ctx, runCfg)
				if err != nil {
					if pprofCleanup != nil {
						_, _ = pprofCleanup()
					}
					return nil, fmt.Errorf("M1-G4 run %d: %w", repIdx+1, err)
				}
				g4Runs = append(g4Runs, res)
			}
		}
		if cleanupRoot {
			_ = os.RemoveAll(runCfg.DataRoot)
		}
	}

	var pprofFiles []string
	if pprofCleanup != nil {
		var err error
		pprofFiles, err = pprofCleanup()
		if err != nil {
			return nil, err
		}
	}

	report := &M1SuiteReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Scale:       string(cfg.Scale),
		Repeats:     cfg.Repeats,
		Cells:       normCells,
		PprofDir:    cfg.PprofDir,
		Passed:      true,
	}
	CollectProcessTelemetry(&report.Telemetry)

	if len(g1Runs) > 0 {
		report.TransferLeader = medianM1TransferLeader(g1Runs)
		if !report.TransferLeader.GatePassed {
			report.Passed = false
		}
	}
	if len(g2Runs) > 0 {
		report.SafeTimeRead = medianM1SafeTimeRead(g2Runs)
		if !report.SafeTimeRead.GatePassed {
			report.Passed = false
		}
	}
	if len(g3Runs) > 0 {
		report.MTLSOverhead = medianM1MTLSOverhead(g3Runs)
		if !report.MTLSOverhead.GatePassed {
			report.Passed = false
		}
	}
	if len(g4Runs) > 0 {
		report.MultiProtocol = medianM1MultiProtocol(g4Runs)
		report.MultiProtocol.PprofFiles = append(report.MultiProtocol.PprofFiles, pprofFiles...)
		if !report.MultiProtocol.GatePassed {
			report.Passed = false
		}
	}

	if err := ValidateM1Report(report); err != nil {
		report.Passed = false
		return report, err
	}
	return report, nil
}

func startM1Profiling(dir string) (func() ([]string, error), error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, fmt.Errorf("m1: create pprof dir %q: %w", dir, err)
	}
	prevMutex := runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1)

	cpuPath := filepath.Join(dir, "cpu.pprof")
	cpuFile, err := os.Create(cpuPath)
	if err != nil {
		runtime.SetMutexProfileFraction(prevMutex)
		runtime.SetBlockProfileRate(0)
		return nil, fmt.Errorf("m1: create cpu profile %q: %w", cpuPath, err)
	}
	if err := pprof.StartCPUProfile(cpuFile); err != nil {
		_ = cpuFile.Close()
		runtime.SetMutexProfileFraction(prevMutex)
		runtime.SetBlockProfileRate(0)
		return nil, fmt.Errorf("m1: start cpu profile: %w", err)
	}

	var once sync.Once
	return func() ([]string, error) {
		var (
			files []string
			ret   error
		)
		once.Do(func() {
			pprof.StopCPUProfile()
			if cerr := cpuFile.Close(); cerr != nil && ret == nil {
				ret = cerr
			}
			files = append(files, cpuPath)

			runtime.GC()
			writeNamed := func(profileName, fileName string) {
				p := filepath.Join(dir, fileName)
				f, ferr := os.Create(p)
				if ferr != nil {
					if ret == nil {
						ret = ferr
					}
					return
				}
				var werr error
				if profileName == "heap" {
					werr = pprof.WriteHeapProfile(f)
				} else if prof := pprof.Lookup(profileName); prof != nil {
					werr = prof.WriteTo(f, 0)
				}
				cerr := f.Close()
				if werr != nil && ret == nil {
					ret = werr
				}
				if cerr != nil && ret == nil {
					ret = cerr
				}
				files = append(files, p)
			}
			// Go's heap pprof contains both alloc_space and alloc_objects sample
			// indices; write both canonical filenames so `go tool pprof -alloc_space`
			// and `-alloc_objects` find expected artifacts cleanly.
			writeNamed("heap", "alloc_space.pprof")
			writeNamed("heap", "alloc_objects.pprof")
			writeNamed("mutex", "mutex.pprof")
			writeNamed("block", "block.pprof")

			runtime.SetMutexProfileFraction(prevMutex)
			runtime.SetBlockProfileRate(0)
		})
		return files, ret
	}, nil
}

// -----------------------------------------------------------------------------
// Gate M1-G1: TransferLeader + Primary Handoff under Continuous Write Load
// -----------------------------------------------------------------------------

// m1WriteOverlapsTransfer reports whether a write whose transferGen snapshot
// was g0 at start and g1 at end overlapped any active transfer/drain window
// (odd generations mark active windows; g0 != g1 catches writes that bridged
// an entire fast handoff window).
func m1WriteOverlapsTransfer(g0, g1 uint64) bool {
	return (g0&1) == 1 || (g1&1) == 1 || g0 != g1
}

// m1TransferWindowID maps an overlapping (g0, g1) pair to the odd generation
// ID of the transfer window it overlapped so commit gaps are computed strictly
// within individual windows (never across inter-transfer sleeps).
func m1TransferWindowID(g0, g1 uint64) uint64 {
	if (g0 & 1) == 1 {
		return g0
	}
	if (g1 & 1) == 1 {
		return g1
	}
	return g0 + 1
}

func m1MaxCommitGapWithinWindows(windowCommitTS map[uint64][]int64) float64 {
	var maxGapMS float64
	for _, ts := range windowCommitTS {
		if len(ts) < 2 {
			continue
		}
		cp := make([]int64, len(ts))
		copy(cp, ts)
		sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
		for i := 1; i < len(cp); i++ {
			gap := float64(cp[i]-cp[i-1]) / float64(time.Millisecond)
			if gap > maxGapMS {
				maxGapMS = gap
			}
		}
	}
	return maxGapMS
}

// verifyAllM1AcknowledgedKeys reads back 100% of acknowledged keys using
// bounded concurrent GET workers and records every check into hist.
func verifyAllM1AcknowledgedKeys(
	ctx context.Context,
	acked map[string]string,
	workers int,
	baseClientID int,
	hist *HistoryRecorder,
	getFn func(ctx context.Context, key string) (string, bool, error),
) int64 {
	if len(acked) == 0 {
		return 0
	}
	keys := make([]string, 0, len(acked))
	for k := range acked {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	if workers <= 0 {
		workers = 16
	}
	if workers > len(keys) {
		workers = len(keys)
	}

	var (
		nextIdx    atomic.Int64
		lostWrites atomic.Int64
		wg         sync.WaitGroup
	)
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerIdx int) {
			defer wg.Done()
			clientID := baseClientID + workerIdx
			for {
				idx := int(nextIdx.Add(1) - 1)
				if idx >= len(keys) {
					return
				}
				k := keys[idx]
				want := acked[k]
				t0 := time.Now()
				got, found, gerr := getFn(ctx, k)
				t1 := time.Now()
				if gerr != nil || !found || got != want {
					lostWrites.Add(1)
					if hist != nil {
						outcome := OutcomeOK
						if gerr != nil {
							outcome = OutcomeAmbiguous
						}
						hist.Record(OpRecord{
							ClientID:  clientID,
							Partition: 1,
							Key:       k,
							Kind:      OpGet,
							OutFound:  found,
							OutVal:    got,
							StartNS:   t0.UnixNano(),
							EndNS:     t1.UnixNano(),
							Outcome:   outcome,
						})
					}
					continue
				}
				if hist != nil {
					hist.Record(OpRecord{
						ClientID:  clientID,
						Partition: 1,
						Key:       k,
						Kind:      OpGet,
						OutFound:  true,
						OutVal:    got,
						StartNS:   t0.UnixNano(),
						EndNS:     t1.UnixNano(),
						Outcome:   OutcomeOK,
					})
				}
			}
		}(w)
	}
	wg.Wait()
	return lostWrites.Load()
}

// RunM1TransferLeaderCell executes Gate M1-G1.
func RunM1TransferLeaderCell(ctx context.Context, cfg M1Config) (*M1TransferLeaderResult, error) {
	if err := validateM1RemoteForCell(cfg.Remote, "M1-G1"); err != nil {
		return nil, err
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		if cfg.Scale == ScaleSmoke {
			concurrency = 8
		} else {
			concurrency = 32
		}
	}
	dur := cfg.Duration
	if dur <= 0 {
		switch cfg.Scale {
		case ScaleSmoke:
			dur = 600 * time.Millisecond
		case ScaleMedium:
			dur = 3 * time.Second
		default:
			dur = 6 * time.Second
		}
	}

	var (
		httpAddrs []string
		partID    = "m1-g1"
		cleanup   func()
		httpCli   *http.Client
		err       error
	)

	if cfg.Remote != nil {
		httpAddrs = append([]string(nil), cfg.Remote.HTTPAddrs...)
		if cfg.Remote.PartitionID != "" {
			partID = cfg.Remote.PartitionID
		}
		httpCli, err = newM1HTTPClient(cfg.Remote)
		if err != nil {
			return nil, err
		}
		cleanup = func() {}
	} else {
		cluster, cerr := startLocalM1NodeCluster(ctx, cfg.DataRoot, partID, 3, !cfg.FSync, nil)
		if cerr != nil {
			return nil, cerr
		}
		cleanup = cluster.Close
		for _, n := range cluster.nodes {
			httpAddrs = append(httpAddrs, n.HTTPURL())
		}
		httpCli = &http.Client{
			Timeout: 5 * time.Second,
			Transport: &http.Transport{
				MaxIdleConns:        concurrency * 4,
				MaxIdleConnsPerHost: concurrency * 2,
				IdleConnTimeout:     30 * time.Second,
			},
		}
	}
	defer cleanup()

	primaryIdx, err := findPrimaryHTTPIndex(ctx, httpCli, httpAddrs)
	if err != nil {
		return nil, fmt.Errorf("find initial primary: %w", err)
	}
	var currentPrimary atomic.Value
	currentPrimary.Store(httpAddrs[primaryIdx])

	// Namespace keys & idempotency IDs per run so repeats against persistent
	// remote partitions never collide with cached idempotency entries.
	runNonce := fmt.Sprintf("%d", time.Now().UnixNano())

	// Seed 1 key to warm connections & ensure quorum is active.
	if err := m1PutKV(ctx, httpCli, &currentPrimary, httpAddrs, "m1g1-warmup-"+runNonce, "ok", "m1g1-warmup-"+runNonce); err != nil {
		return nil, fmt.Errorf("warmup PUT: %w", err)
	}

	hist := NewHistoryRecorder(4096)
	var (
		latMu          sync.Mutex
		allLats        []time.Duration
		pauseLats      []time.Duration
		commitTSMu     sync.Mutex
		windowCommitTS = make(map[uint64][]int64)
		ackMu          sync.Mutex
		acked          = make(map[string]string)

		seq          atomic.Uint64
		totalWrites  atomic.Int64
		okWrites     atomic.Int64
		failedWrites atomic.Int64
		transferGen  atomic.Uint64
		stopCh       = make(chan struct{})
		wg           sync.WaitGroup
	)

	startWall := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for {
				select {
				case <-stopCh:
					return
				case <-ctx.Done():
					return
				default:
				}
				n := seq.Add(1)
				k := fmt.Sprintf("k-%s-%d-%d", runNonce, workerID, n)
				v := fmt.Sprintf("v-%s-%d-%d", runNonce, workerID, n)
				idem := fmt.Sprintf("idem-g1-%s-%d-%d", runNonce, workerID, n)

				g0 := transferGen.Load()
				t0 := time.Now()
				err := m1PutKV(ctx, httpCli, &currentPrimary, httpAddrs, k, v, idem)
				t1 := time.Now()
				g1 := transferGen.Load()
				durOp := t1.Sub(t0)
				isTransfer := m1WriteOverlapsTransfer(g0, g1)
				totalWrites.Add(1)

				if err != nil {
					failedWrites.Add(1)
					hist.Record(OpRecord{
						ClientID:  workerID + 1,
						Partition: 1,
						Key:       k,
						Kind:      OpPut,
						InVal:     v,
						StartNS:   t0.UnixNano(),
						EndNS:     t1.UnixNano(),
						Outcome:   OutcomeAmbiguous,
					})
					continue
				}
				okWrites.Add(1)
				hist.Record(OpRecord{
					ClientID:  workerID + 1,
					Partition: 1,
					Key:       k,
					Kind:      OpPut,
					InVal:     v,
					StartNS:   t0.UnixNano(),
					EndNS:     t1.UnixNano(),
					Outcome:   OutcomeOK,
				})

				ackMu.Lock()
				acked[k] = v
				ackMu.Unlock()

				latMu.Lock()
				allLats = append(allLats, durOp)
				if isTransfer {
					pauseLats = append(pauseLats, durOp)
				}
				latMu.Unlock()

				if isTransfer {
					winID := m1TransferWindowID(g0, g1)
					commitTSMu.Lock()
					windowCommitTS[winID] = append(windowCommitTS[winID], t1.UnixNano())
					commitTSMu.Unlock()
				}
			}
		}(w)
	}

	// Steady-state lead-in before triggering leadership transfers.
	leadIn := dur / 3
	if leadIn < 100*time.Millisecond {
		leadIn = 100 * time.Millisecond
	}
	time.Sleep(leadIn)

	// Trigger TransferLeader across nodes (1 -> 2, and if non-smoke, 2 -> 3 -> 1).
	targets := []uint64{uint64((primaryIdx+1)%len(httpAddrs) + 1)}
	if cfg.Scale != ScaleSmoke {
		targets = append(targets,
			uint64((primaryIdx+2)%len(httpAddrs)+1),
			uint64(primaryIdx+1),
		)
	}

	var (
		transferDurTotal time.Duration
		transfersDone    int
		handoffsDone     int
		drainDur         time.Duration
	)
	for _, targetID := range targets {
		curURL := currentPrimary.Load().(string)
		transferGen.Add(1) // odd: enter transfer window
		tStart := time.Now()
		err := m1PostJSON(ctx, httpCli, curURL+"/admin/transfer-leader", node.AdminTransferLeaderRequest{
			PartitionID:  partID,
			TargetNodeID: targetID,
		}, nil)
		tElapsed := time.Since(tStart)
		transferGen.Add(1) // even: exit transfer window
		if err != nil {
			close(stopCh)
			wg.Wait()
			return nil, fmt.Errorf("POST /admin/transfer-leader (target=%d): %w", targetID, err)
		}
		transferDurTotal += tElapsed
		transfersDone++
		time.Sleep(50 * time.Millisecond)
	}

	// Optional graceful primary handoff (AdminDrain) when requested or in local mode.
	runDrain := cfg.Remote == nil || cfg.Remote.IncludeAdminDrain
	if runDrain {
		curURL := currentPrimary.Load().(string)
		curIdx := 0
		for i, u := range httpAddrs {
			if u == curURL {
				curIdx = i
				break
			}
		}
		nextIdx := (curIdx + 1) % len(httpAddrs)
		nextNodeID := uint64(nextIdx + 1)
		nextURL := httpAddrs[nextIdx]

		transferGen.Add(1) // odd: enter drain window
		dStart := time.Now()
		var drainResp node.AdminDrainResponse
		err := m1PostJSON(ctx, httpCli, curURL+"/admin/drain", node.AdminDrainRequest{
			TargetNodeID:   nextNodeID,
			TargetNodeAddr: nextURL,
			LeaderHint:     nextURL,
		}, &drainResp)
		drainDur = time.Since(dStart)
		transferGen.Add(1) // even: exit drain window
		if err != nil || !drainResp.OK || drainResp.RemainingPrimaries != 0 {
			close(stopCh)
			wg.Wait()
			return nil, fmt.Errorf("POST /admin/drain -> %s: err=%v resp=%+v", nextURL, err, drainResp)
		}
		currentPrimary.Store(nextURL)
		handoffsDone++
	}

	// Post-handoff steady-state tail.
	tailDur := dur / 3
	if tailDur < 100*time.Millisecond {
		tailDur = 100 * time.Millisecond
	}
	time.Sleep(tailDur)
	close(stopCh)
	wg.Wait()
	elapsedSec := time.Since(startWall).Seconds()

	// Verify 0 lost writes by reading back 100% of acknowledged keys linearly on
	// the active primary using bounded concurrent GET workers.
	verifyURL := currentPrimary.Load().(string)
	lostWrites := verifyAllM1AcknowledgedKeys(ctx, acked, 16, concurrency+1, hist, func(rctx context.Context, key string) (string, bool, error) {
		return m1GetKV(rctx, httpCli, verifyURL, key, "linearizable")
	})

	linRes := VerifyLinearizability(hist.Snapshot())
	maxGapMS := m1MaxCommitGapWithinWindows(windowCommitTS)

	writeLat := ComputeM1LatencySummary(allLats)
	pauseLat := ComputeM1LatencySummary(pauseLats)
	if pauseLat.Count == 0 {
		pauseLat = writeLat
	}
	avgTransferMS := 0.0
	if transfersDone > 0 {
		avgTransferMS = float64(transferDurTotal) / float64(transfersDone) / float64(time.Millisecond)
	}
	opsPerSec := 0.0
	if elapsedSec > 0 {
		opsPerSec = float64(okWrites.Load()) / elapsedSec
	}

	res := &M1TransferLeaderResult{
		Concurrency:          concurrency,
		TransfersExecuted:    transfersDone,
		HandoffsExecuted:     handoffsDone,
		TotalWrites:          totalWrites.Load(),
		SucceededWrites:      okWrites.Load(),
		FailedWrites:         failedWrites.Load(),
		LostWrites:           lostWrites,
		WriteOpsPerSec:       opsPerSec,
		WriteLatency:         writeLat,
		TransferPauseLatency: pauseLat,
		TransferControlMS:    avgTransferMS,
		DrainControlMS:       float64(drainDur) / float64(time.Millisecond),
		MaxCommitGapMS:       maxGapMS,
		Linearizability:      linRes,
		TelemetryValid:       okWrites.Load() > 0 && writeLat.Count > 0 && transfersDone > 0,
	}
	res.GatePassed = res.TelemetryValid &&
		res.LostWrites == 0 &&
		res.FailedWrites == 0 &&
		res.Linearizability.Passed &&
		res.TransferPauseLatency.P99MS < m1Gate1MaxP99PauseMS
	return res, nil
}

// -----------------------------------------------------------------------------
// Gate M1-G2: SafeTime Bounded-Staleness Follower Reads (<1ms, 0 ReadIndex RPCs)
// -----------------------------------------------------------------------------

type countingSafeTimeLoglet struct {
	*safekeeper.Loglet
	linearizableCalls atomic.Int64
	blockLinearizable atomic.Bool
}

func (c *countingSafeTimeLoglet) LinearizableWatermark(ctx context.Context) (replication.Watermark, error) {
	c.linearizableCalls.Add(1)
	if c.blockLinearizable.Load() {
		return replication.Watermark{}, errors.New("m1: ReadIndex RPC blocked to enforce zero-leader-RPC SafeTime invariant")
	}
	return c.Loglet.LinearizableWatermark(ctx)
}

func (c *countingSafeTimeLoglet) SafeTimeFrontier() virtuallog.SafeTimeFrontier {
	return c.Loglet.SafeTimeFrontier()
}

type m1KVPayload struct {
	Key string `json:"k"`
	Val string `json:"v"`
}

func m1KVApply(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
	var p m1KVPayload
	if err := json.Unmarshal(env.Payload, &p); err != nil {
		return nil, err
	}
	return []byte(p.Val), batch.Set([]byte(p.Key), []byte(p.Val))
}

// RunM1SafeTimeReadCell executes Gate M1-G2.
func RunM1SafeTimeReadCell(ctx context.Context, cfg M1Config) (*M1SafeTimeReadResult, error) {
	if err := validateM1RemoteForCell(cfg.Remote, "M1-G2"); err != nil {
		return nil, err
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		if cfg.Scale == ScaleSmoke {
			concurrency = 8
		} else {
			concurrency = 32
		}
	}
	dur := cfg.Duration
	if dur <= 0 {
		switch cfg.Scale {
		case ScaleSmoke:
			dur = 600 * time.Millisecond
		case ScaleMedium:
			dur = 3 * time.Second
		default:
			dur = 6 * time.Second
		}
	}
	const maxStaleness = 500 * time.Millisecond

	if cfg.Remote != nil {
		return runM1SafeTimeReadRemote(ctx, cfg, concurrency, dur, maxStaleness)
	}
	return runM1SafeTimeReadLocal(ctx, cfg, concurrency, dur, maxStaleness)
}

func runM1SafeTimeReadLocal(ctx context.Context, cfg M1Config, concurrency int, dur, maxStaleness time.Duration) (*M1SafeTimeReadResult, error) {
	dir := filepath.Join(cfg.DataRoot, "m1-g2")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	// Build 3 distinct real TCPTransport + Safekeeper Loglet nodes so followers
	// receive SafeTime closed-timestamps purely over TCP Raft heartbeats.
	transports := make([]*tcp.TCPTransport, 3)
	for i := 0; i < 3; i++ {
		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = transports[j].Close()
			}
			return nil, fmt.Errorf("m1-g2 NewTCPTransport(%d): %w", i+1, err)
		}
		transports[i] = tr
	}
	defer func() {
		for _, tr := range transports {
			_ = tr.Close()
		}
	}()
	for i := 0; i < 3; i++ {
		for j := 0; j < 3; j++ {
			if i != j {
				transports[i].AddPeer(uint64(j+1), transports[j].Addr())
			}
		}
	}

	loglets := make([]*safekeeper.Loglet, 3)
	for i := 0; i < 3; i++ {
		walDir := filepath.Join(dir, fmt.Sprintf("wal-%d", i+1))
		dw, err := safekeeper.OpenDiskWALStore(walDir, safekeeper.DiskWALOptions{DisableSync: !cfg.FSync})
		if err != nil {
			for j := 0; j < i; j++ {
				_ = loglets[j].Close()
			}
			return nil, err
		}
		sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
			PartitionID:         "m1-g2",
			Epoch:               1,
			NodeIDs:             []uint64{1, 2, 3},
			LocalNodeID:         uint64(i + 1),
			TickInterval:        10 * time.Millisecond,
			ElectionTick:        10,
			HeartbeatTick:       1,
			QuiesceIdleTicks:    -1,
			SafeTimeCloseWindow: 20 * time.Millisecond,
			Transport:           transports[i].ScopedTransport("m1-g2/e1"),
			WALFactory:          func(uint64) safekeeper.WALStore { return dw },
		})
		if err != nil {
			_ = dw.Close()
			for j := 0; j < i; j++ {
				_ = loglets[j].Close()
			}
			return nil, err
		}
		loglets[i] = sk
	}
	defer func() {
		for _, l := range loglets {
			_ = l.Close()
		}
	}()

	waitCtx, waitCancel := context.WithTimeout(ctx, 10*time.Second)
	leaderID, err := loglets[0].WaitLeader(waitCtx)
	waitCancel()
	if err != nil {
		return nil, fmt.Errorf("m1-g2 WaitLeader: %w", err)
	}
	primaryIdx := int(leaderID - 1)
	followerIdx := (primaryIdx + 1) % 3

	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "m1-g2",
		OwnerID:                fmt.Sprintf("node-%d", primaryIdx+1),
		DBDir:                  filepath.Join(dir, "primary-db"),
		Loglet:                 loglets[primaryIdx],
		ApplyFunc:              m1KVApply,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = primary.CloseLocalOnly() }()

	wrappedFollower := &countingSafeTimeLoglet{Loglet: loglets[followerIdx]}
	follower, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            "m1-g2",
		OwnerID:                fmt.Sprintf("node-%d", followerIdx+1),
		DBDir:                  filepath.Join(dir, "follower-db"),
		Loglet:                 wrappedFollower,
		ApplyFunc:              m1KVApply,
		AllowNoSnapshotBackend: true,
	}, virtuallog.ReplicaOptions{
		PollInterval:     5 * time.Millisecond,
		AutoStartTailing: true,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = follower.CloseLocalOnly() }()

	// Seed keys on primary and record them in Porcupine history.
	const numKeys = 64
	hist := NewHistoryRecorder(4096)
	expectedVals := make(map[string]string, numKeys)
	var lastWM replication.Watermark
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("st-k-%03d", i)
		v := fmt.Sprintf("st-v-%03d", i)
		raw, _ := json.Marshal(m1KVPayload{Key: k, Val: v})
		t0 := time.Now()
		res, perr := primary.Propose(ctx, fmt.Sprintf("seed-%d", i), raw, nil)
		t1 := time.Now()
		if perr != nil {
			return nil, fmt.Errorf("m1-g2 seed Propose(%s): %w", k, perr)
		}
		lastWM = res.Watermark
		expectedVals[k] = v
		hist.Record(OpRecord{
			ClientID:  1,
			Partition: 1,
			Key:       k,
			Kind:      OpPut,
			InVal:     v,
			StartNS:   t0.UnixNano(),
			EndNS:     t1.UnixNano(),
			Outcome:   OutcomeOK,
		})
	}

	// Wait until follower SafeTime advances and catches up to lastWM.Index.
	catchDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(catchDeadline) {
		if follower.SafeTimeUnixNano() > 0 && follower.AppliedIndex() >= lastWM.Index {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	if follower.SafeTimeUnixNano() <= 0 || follower.AppliedIndex() < lastWM.Index {
		return nil, fmt.Errorf("m1-g2 follower did not catch up (safeTime=%d applied=%d want>=%d)",
			follower.SafeTimeUnixNano(), follower.AppliedIndex(), lastWM.Index)
	}

	// Enforce zero leader ReadIndex RPCs during measurement!
	wrappedFollower.linearizableCalls.Store(0)
	wrappedFollower.blockLinearizable.Store(true)

	var (
		latMu      sync.Mutex
		lats       []time.Duration
		totalReads atomic.Int64
		violations atomic.Int64
		stopCh     = make(chan struct{})
		wg         sync.WaitGroup
	)

	startWall := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			localLats := make([]time.Duration, 0, 2048)
			i := workerID
			for {
				select {
				case <-stopCh:
					latMu.Lock()
					lats = append(lats, localLats...)
					latMu.Unlock()
					return
				case <-ctx.Done():
					latMu.Lock()
					lats = append(lats, localLats...)
					latMu.Unlock()
					return
				default:
				}
				k := fmt.Sprintf("st-k-%03d", i%numKeys)
				want := expectedVals[k]
				i++

				var gotVal string
				t0 := time.Now()
				rerr := follower.Read(ctx, virtuallog.ReadOptions{
					Consistency:  virtuallog.ReadBoundedStaleness,
					MaxStaleness: maxStaleness,
				}, func(db *treedb.DB) error {
					v, gerr := db.Get([]byte(k))
					if gerr != nil {
						return gerr
					}
					gotVal = string(v)
					return nil
				})
				t1 := time.Now()
				localLats = append(localLats, t1.Sub(t0))
				n := totalReads.Add(1)
				if rerr != nil || gotVal != want {
					violations.Add(1)
				}
				// Sample into Porcupine history (cap total ops for fast checking).
				if n <= 1024 && rerr == nil {
					hist.Record(OpRecord{
						ClientID:  workerID + 2,
						Partition: 1,
						Key:       k,
						Kind:      OpGet,
						OutFound:  true,
						OutVal:    gotVal,
						StartNS:   t0.UnixNano(),
						EndNS:     t1.UnixNano(),
						Outcome:   OutcomeOK,
					})
				}
			}
		}(w)
	}

	time.Sleep(dur)
	close(stopCh)
	wg.Wait()
	elapsedSec := time.Since(startWall).Seconds()

	linRes := VerifyLinearizability(hist.Snapshot())
	readLat := ComputeM1LatencySummary(lats)
	rpcCount := wrappedFollower.linearizableCalls.Load()
	safeTS := follower.SafeTimeUnixNano()
	appliedIdx := follower.AppliedIndex()
	opsPerSec := 0.0
	if elapsedSec > 0 {
		opsPerSec = float64(totalReads.Load()) / elapsedSec
	}

	res := &M1SafeTimeReadResult{
		Concurrency:         concurrency,
		MaxStalenessMS:      float64(maxStaleness) / float64(time.Millisecond),
		TotalReads:          totalReads.Load(),
		ReadOpsPerSec:       opsPerSec,
		ReadLatency:         readLat,
		LeaderReadIndexRPCs: rpcCount,
		StalenessViolations: violations.Load(),
		SafeTimeUnixNano:    safeTS,
		AppliedIndex:        appliedIdx,
		Linearizability:     linRes,
		TelemetryValid:      totalReads.Load() > 0 && readLat.Count > 0 && safeTS > 0 && appliedIdx >= lastWM.Index,
	}
	res.GatePassed = res.TelemetryValid &&
		res.LeaderReadIndexRPCs == 0 &&
		res.StalenessViolations == 0 &&
		res.Linearizability.Passed &&
		res.ReadLatency.P99MS < m1Gate2MaxP99ReadMS
	return res, nil
}

func runM1SafeTimeReadRemote(ctx context.Context, cfg M1Config, concurrency int, dur, maxStaleness time.Duration) (*M1SafeTimeReadResult, error) {
	httpCli, err := newM1HTTPClient(cfg.Remote)
	if err != nil {
		return nil, err
	}
	tlsCfg, err := newM1ClientTLSConfig(cfg.Remote)
	if err != nil {
		return nil, err
	}

	primaryIdx, err := findPrimaryHTTPIndex(ctx, httpCli, cfg.Remote.HTTPAddrs)
	if err != nil {
		return nil, fmt.Errorf("m1-g2 find primary HTTP index: %w", err)
	}
	followerIdx := (primaryIdx + 1) % len(cfg.Remote.NativeAddrs)
	primaryNative := cfg.Remote.NativeAddrs[primaryIdx]
	followerNative := cfg.Remote.NativeAddrs[followerIdx]
	followerPprof := cfg.Remote.PprofAddrs[followerIdx]

	setupCli, err := dialM1Native(ctx, primaryNative, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("m1-g2 dial primary nativewire %s: %w", primaryNative, err)
	}
	defer func() { _ = setupCli.Close() }()

	collName := fmt.Sprintf("m1_g2_st_%d", time.Now().UnixNano())
	if _, err := setupCli.CreateCollection(nativewire.WithIdempotencyKey(ctx, []byte("create-"+collName)), collections.CollectionMeta{
		Name:    collName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		return nil, fmt.Errorf("m1-g2 CreateCollection: %w", err)
	}

	const numKeys = 64
	hist := NewHistoryRecorder(4096)
	expectedVals := make(map[string]string, numKeys)
	for i := 0; i < numKeys; i++ {
		k := fmt.Sprintf("st-k-%03d", i)
		v := fmt.Sprintf(`{"v":"st-v-%03d"}`, i)
		t0 := time.Now()
		if _, err := setupCli.InsertBatch(
			nativewire.WithIdempotencyKey(ctx, []byte("ins-"+collName+"-"+k)),
			collName,
			collections.DocumentFormatJSON,
			[][]byte{[]byte(k)},
			[][]byte{[]byte(v)},
			nativewire.AckRaftCommitted,
		); err != nil {
			return nil, fmt.Errorf("m1-g2 seed InsertBatch(%s): %w", k, err)
		}
		t1 := time.Now()
		expectedVals[k] = v
		hist.Record(OpRecord{
			ClientID:  1,
			Partition: 1,
			Key:       k,
			Kind:      OpPut,
			InVal:     v,
			StartNS:   t0.UnixNano(),
			EndNS:     t1.UnixNano(),
			Outcome:   OutcomeOK,
		})
	}

	// Wait for follower SafeTime & replication catch-up and strictly require
	// real /debug/m1/stats telemetry (never fabricate safeTS or appliedIdx).
	var (
		safeTS     int64
		appliedIdx uint64
		caughtUp   bool
	)
	probeCli, err := dialM1Native(ctx, followerNative, tlsCfg)
	if err != nil {
		return nil, fmt.Errorf("m1-g2 dial follower nativewire %s: %w", followerNative, err)
	}
	defer func() { _ = probeCli.Close() }()

	catchDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(catchDeadline) {
		res, rerr := probeCli.GetManyWithOptions(ctx, collName, [][]byte{[]byte(fmt.Sprintf("st-k-%03d", numKeys-1))}, nativewire.ReadOptions{
			ConsistencyPolicy: nativewire.ConsistencyLeaseRead,
		})
		if rerr == nil && len(res.Present) == 1 && res.Present[0] &&
			res.ReadMeta.Valid && res.ReadMeta.ActualConsistency == nativewire.ConsistencyLeaseRead {
			st, serr := fetchM1NodeStats(ctx, httpCli, followerPprof)
			if serr != nil {
				return nil, fmt.Errorf("m1-g2 fetch follower /debug/m1/stats (%s): %w", followerPprof, serr)
			}
			if st.Role == string(virtuallog.RolePrimary) {
				return nil, fmt.Errorf("m1-g2 target %s is primary, expected follower", followerPprof)
			}
			if st.SafeTimeUnixNano > 0 && st.AppliedIndex >= numKeys {
				safeTS = st.SafeTimeUnixNano
				appliedIdx = st.AppliedIndex
				caughtUp = true
				break
			}
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !caughtUp {
		return nil, fmt.Errorf("m1-g2 follower %s (%s) did not catch up with valid SafeTime telemetry within 5s", followerNative, followerPprof)
	}

	var (
		latMu               sync.Mutex
		lats                []time.Duration
		totalReads          atomic.Int64
		violations          atomic.Int64
		leaderReadIndexRPCs atomic.Int64
		stopCh              = make(chan struct{})
		wg                  sync.WaitGroup
	)
	clients := make([]*nativewire.Client, concurrency)
	for i := 0; i < concurrency; i++ {
		c, cerr := dialM1Native(ctx, followerNative, tlsCfg)
		if cerr != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].Close()
			}
			return nil, fmt.Errorf("m1-g2 dial follower worker %d: %w", i, cerr)
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()

	startWall := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(workerID int, cli *nativewire.Client) {
			defer wg.Done()
			localLats := make([]time.Duration, 0, 4096)
			i := workerID
			for {
				select {
				case <-stopCh:
					latMu.Lock()
					lats = append(lats, localLats...)
					latMu.Unlock()
					return
				case <-ctx.Done():
					latMu.Lock()
					lats = append(lats, localLats...)
					latMu.Unlock()
					return
				default:
				}
				k := fmt.Sprintf("st-k-%03d", i%numKeys)
				want := expectedVals[k]
				i++

				t0 := time.Now()
				resp, rerr := cli.GetManyWithOptions(ctx, collName, [][]byte{[]byte(k)}, nativewire.ReadOptions{
					ConsistencyPolicy: nativewire.ConsistencyLeaseRead,
				})
				t1 := time.Now()
				localLats = append(localLats, t1.Sub(t0))
				n := totalReads.Add(1)
				if rerr == nil && resp.ReadMeta.Valid &&
					(resp.ReadMeta.ActualConsistency == nativewire.ConsistencyLinearizable ||
						resp.ReadMeta.ActualConsistency == nativewire.ConsistencyLeaderRead) {
					leaderReadIndexRPCs.Add(1)
				}
				if rerr != nil ||
					!resp.ReadMeta.Valid ||
					resp.ReadMeta.ActualConsistency != nativewire.ConsistencyLeaseRead ||
					len(resp.Present) != 1 || !resp.Present[0] || string(resp.Docs[0]) != want {
					violations.Add(1)
				} else if n <= 1024 {
					hist.Record(OpRecord{
						ClientID:  workerID + 2,
						Partition: 1,
						Key:       k,
						Kind:      OpGet,
						OutFound:  true,
						OutVal:    string(resp.Docs[0]),
						StartNS:   t0.UnixNano(),
						EndNS:     t1.UnixNano(),
						Outcome:   OutcomeOK,
					})
				}
			}
		}(w, clients[w])
	}

	time.Sleep(dur)
	close(stopCh)
	wg.Wait()
	elapsedSec := time.Since(startWall).Seconds()

	stAfter, serr := fetchM1NodeStats(ctx, httpCli, followerPprof)
	if serr != nil {
		return nil, fmt.Errorf("m1-g2 post-run fetch follower /debug/m1/stats (%s): %w", followerPprof, serr)
	}
	if stAfter.Role == string(virtuallog.RolePrimary) {
		return nil, fmt.Errorf("m1-g2 target %s became primary during follower-read benchmark", followerPprof)
	}
	safeTS = stAfter.SafeTimeUnixNano
	appliedIdx = stAfter.AppliedIndex

	linRes := VerifyLinearizability(hist.Snapshot())
	readLat := ComputeM1LatencySummary(lats)
	opsPerSec := 0.0
	if elapsedSec > 0 {
		opsPerSec = float64(totalReads.Load()) / elapsedSec
	}
	res := &M1SafeTimeReadResult{
		Concurrency:         concurrency,
		MaxStalenessMS:      float64(maxStaleness) / float64(time.Millisecond),
		TotalReads:          totalReads.Load(),
		ReadOpsPerSec:       opsPerSec,
		ReadLatency:         readLat,
		LeaderReadIndexRPCs: leaderReadIndexRPCs.Load(),
		StalenessViolations: violations.Load(),
		SafeTimeUnixNano:    safeTS,
		AppliedIndex:        appliedIdx,
		Linearizability:     linRes,
		TelemetryValid:      totalReads.Load() > 0 && readLat.Count > 0 && safeTS > 0 && appliedIdx >= numKeys,
	}
	res.GatePassed = res.TelemetryValid &&
		res.LeaderReadIndexRPCs == 0 &&
		res.StalenessViolations == 0 &&
		res.Linearizability.Passed &&
		res.ReadLatency.P99MS < m1Gate2MaxP99ReadMS
	return res, nil
}

// -----------------------------------------------------------------------------
// Gate M1-G3: Persistent-Connection mTLS 1.3 vs Plaintext Overhead
// -----------------------------------------------------------------------------

// M1TestPKI generates an ephemeral Ed25519 CA and TreeDB SAN-role leaf certs.
type M1TestPKI struct {
	CACert *x509.Certificate
	CAKey  ed25519.PrivateKey
	CAPEM  []byte
	serial atomic.Int64
}

// NewM1TestPKI creates an ephemeral Ed25519 CA for mTLS 1.3 benchmarking.
func NewM1TestPKI() (*M1TestPKI, error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, err
	}
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "treedb-m1-bench-ca"},
		NotBefore:             now,
		NotAfter:              now.Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, pub, priv)
	if err != nil {
		return nil, err
	}
	caCert, err := x509.ParseCertificate(der)
	if err != nil {
		return nil, err
	}
	p := &M1TestPKI{
		CACert: caCert,
		CAKey:  priv,
		CAPEM:  pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
	p.serial.Store(100)
	return p, nil
}

// Issue writes a leaf cert/key pair with TreeDB role URI SAN and optional extra IPs.
func (p *M1TestPKI) Issue(role tlsconfig.Role, id string, extraIPs []net.IP) (certPEM, keyPEM []byte, err error) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		return nil, nil, err
	}
	u, err := url.Parse(tlsconfig.FormatRoleURI(role, id))
	if err != nil {
		return nil, nil, err
	}
	ips := []net.IP{net.ParseIP("127.0.0.1")}
	ips = append(ips, extraIPs...)
	now := time.Now().Add(-time.Minute)
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(p.serial.Add(1)),
		Subject:      pkix.Name{CommonName: id},
		NotBefore:    now,
		NotAfter:     now.Add(12 * time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		IPAddresses:  ips,
		DNSNames:     []string{"localhost"},
		URIs:         []*url.URL{u},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, p.CACert, pub, p.CAKey)
	if err != nil {
		return nil, nil, err
	}
	keyDER, err := x509.MarshalPKCS8PrivateKey(priv)
	if err != nil {
		return nil, nil, err
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
		pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER}), nil
}

// RunM1MTLSOverheadCell executes Gate M1-G3.
func RunM1MTLSOverheadCell(ctx context.Context, cfg M1Config) (*M1MTLSOverheadResult, error) {
	if err := validateM1RemoteForCell(cfg.Remote, "M1-G3"); err != nil {
		return nil, err
	}
	dur := cfg.Duration
	if dur <= 0 {
		switch cfg.Scale {
		case ScaleSmoke:
			dur = 500 * time.Millisecond
		case ScaleMedium:
			dur = 3 * time.Second
		default:
			dur = 5 * time.Second
		}
	}
	const (
		payloadBytes = 1024
		burstSize    = 16
	)

	dir := filepath.Join(cfg.DataRoot, "m1-g3")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}

	var (
		srvBundle *tlsconfig.DynamicCertBundle
		cliBundle *tlsconfig.DynamicCertBundle
		err       error
	)
	if cfg.Remote != nil && cfg.Remote.TLSCAFile != "" && cfg.Remote.TLSCertFile != "" && cfg.Remote.TLSKeyFile != "" {
		cliBundle, err = tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
			CertFile:            cfg.Remote.TLSCertFile,
			KeyFile:             cfg.Remote.TLSKeyFile,
			CAFile:              cfg.Remote.TLSCAFile,
			RequireClientCert:   true,
			ReloadCheckInterval: -1,
		})
		if err != nil {
			return nil, fmt.Errorf("m1-g3 remote client bundle: %w", err)
		}
		defer func() { _ = cliBundle.Close() }()
	} else {
		pki, perr := NewM1TestPKI()
		if perr != nil {
			return nil, perr
		}
		caPath := filepath.Join(dir, "ca.pem")
		if err := os.WriteFile(caPath, pki.CAPEM, 0o600); err != nil {
			return nil, err
		}
		makeBundle := func(id string) (*tlsconfig.DynamicCertBundle, error) {
			cPEM, kPEM, ierr := pki.Issue(tlsconfig.RoleNode, id, nil)
			if ierr != nil {
				return nil, ierr
			}
			cp := filepath.Join(dir, id+".crt")
			kp := filepath.Join(dir, id+".key")
			if err := os.WriteFile(cp, cPEM, 0o600); err != nil {
				return nil, err
			}
			if err := os.WriteFile(kp, kPEM, 0o600); err != nil {
				return nil, err
			}
			return tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
				CertFile:            cp,
				KeyFile:             kp,
				CAFile:              caPath,
				RequireClientCert:   true,
				ReloadCheckInterval: -1,
			})
		}
		srvBundle, err = makeBundle("m1-g3-srv")
		if err != nil {
			return nil, err
		}
		defer func() { _ = srvBundle.Close() }()
		cliBundle, err = makeBundle("m1-g3-cli")
		if err != nil {
			return nil, err
		}
		defer func() { _ = cliBundle.Close() }()
	}

	payload := bytes.Repeat([]byte("m"), payloadBytes)
	msg := &raftpb.Message{
		Type:    raftpb.MsgApp.Enum(),
		From:    proto.Uint64(1),
		To:      proto.Uint64(2),
		Term:    proto.Uint64(1),
		Index:   proto.Uint64(1),
		Context: payload,
	}

	runMode := func(useMTLS bool) (msgs int64, opsPerSec float64, lat M1LatencySummary, handshakes int64, rerr error) {
		var (
			delivered  atomic.Int64
			wantTarget atomic.Int64
			hsCount    atomic.Int64
			burstDone  = make(chan struct{}, 1)
		)

		var dstAddr string
		var dst *tcp.TCPTransport
		if cfg.Remote != nil {
			// Remote sink mode: sink echoes MsgAppResp back to sender nodeID 1!
			// Actual TLS handshakes are observed via VerifyConnection below.
			if useMTLS {
				dstAddr = cfg.Remote.MTLSTLSSinkAddr
			} else {
				dstAddr = cfg.Remote.MTLSPlainSinkAddr
			}
		} else {
			dstCfg := tcp.TCPConfig{ListenAddr: "127.0.0.1:0"}
			if useMTLS {
				srvTLS := srvBundle.ServerTLSConfig(tlsconfig.ServerOptions{
					AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
				})
				origGetCfg := srvTLS.GetConfigForClient
				srvTLS.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
					hsCount.Add(1)
					return origGetCfg(hello)
				}
				dstCfg.TLSConfig = srvTLS
				dstCfg.PeerAuthorizer = tcp.RolePeerAuthorizer(tlsconfig.RoleNode)
			}
			var derr error
			dst, derr = tcp.NewTCPTransport(dstCfg)
			if derr != nil {
				return 0, 0, M1LatencySummary{}, 0, derr
			}
			defer func() { _ = dst.Close() }()
			dst.ScopedTransport("m1-g3").Register(2, func(_ context.Context, _ *raftpb.Message) error {
				if delivered.Add(1) == wantTarget.Load() {
					select {
					case burstDone <- struct{}{}:
					default:
					}
				}
				return nil
			})
			dstAddr = dst.Addr()
		}

		srcCfg := tcp.TCPConfig{ListenAddr: "0.0.0.0:0"}
		if cfg.Remote != nil && cfg.Remote.MTLSListenAddr != "" {
			srcCfg.ListenAddr = cfg.Remote.MTLSListenAddr
		}
		if dst != nil {
			srcCfg.ListenAddr = "127.0.0.1:0"
		}
		if useMTLS {
			srcCfg.TLSConfig = cliBundle.ServerTLSConfig(tlsconfig.ServerOptions{
				AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
			})
			srcCfg.PeerAuthorizer = tcp.RolePeerAuthorizer(tlsconfig.RoleNode)
			srcCfg.GetClientTLSConfig = func(addr string) (*tls.Config, error) {
				c, err := cliBundle.ClientTLSConfigForAddr(addr, tlsconfig.ClientOptions{
					AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
				})
				if err != nil {
					return nil, err
				}
				if dst == nil {
					// Observe real outbound TLS 1.3 handshakes in remote sink mode.
					origVerify := c.VerifyConnection
					c.VerifyConnection = func(cs tls.ConnectionState) error {
						if origVerify != nil {
							if err := origVerify(cs); err != nil {
								return err
							}
						}
						hsCount.Add(1)
						return nil
					}
				}
				return c, nil
			}
		}
		src, serr := tcp.NewTCPTransport(srcCfg)
		if serr != nil {
			return 0, 0, M1LatencySummary{}, 0, serr
		}
		defer func() { _ = src.Close() }()
		src.AddPeer(2, dstAddr)
		scoped := src.ScopedTransport("m1-g3")

		remoteEchoMode := dst == nil
		if remoteEchoMode {
			scoped.Register(1, func(_ context.Context, _ *raftpb.Message) error {
				if delivered.Add(1) == wantTarget.Load() {
					select {
					case burstDone <- struct{}{}:
					default:
					}
				}
				return nil
			})
		}

		// Warm up persistent connection before timing.
		wantTarget.Store(1)
		if err := scoped.Send(ctx, msg); err != nil {
			return 0, 0, M1LatencySummary{}, 0, fmt.Errorf("warmup Send (mtls=%v): %w", useMTLS, err)
		}
		select {
		case <-burstDone:
		case <-time.After(5 * time.Second):
			return 0, 0, M1LatencySummary{}, 0, fmt.Errorf("warmup timeout (mtls=%v)", useMTLS)
		case <-ctx.Done():
			return 0, 0, M1LatencySummary{}, 0, ctx.Err()
		}

		var lats []time.Duration
		start := time.Now()
		deadline := start.Add(dur)
		var totalSent int64
		for time.Now().Before(deadline) {
			if err := ctx.Err(); err != nil {
				return 0, 0, M1LatencySummary{}, 0, err
			}
			target := delivered.Load() + burstSize
			wantTarget.Store(target)
			t0 := time.Now()
			for i := 0; i < burstSize; i++ {
				if err := scoped.Send(ctx, msg); err != nil {
					return 0, 0, M1LatencySummary{}, 0, err
				}
			}
			select {
			case <-burstDone:
			case <-time.After(5 * time.Second):
				return 0, 0, M1LatencySummary{}, 0, fmt.Errorf("burst timeout (mtls=%v)", useMTLS)
			case <-ctx.Done():
				return 0, 0, M1LatencySummary{}, 0, ctx.Err()
			}
			lats = append(lats, time.Since(t0))
			totalSent += burstSize
		}
		elapsed := time.Since(start).Seconds()
		ops := 0.0
		if elapsed > 0 {
			ops = float64(totalSent) / elapsed
		}
		return totalSent, ops, ComputeM1LatencySummary(lats), hsCount.Load(), nil
	}

	plainMsgs, plainOps, plainLat, _, err := runMode(false)
	if err != nil {
		return nil, fmt.Errorf("m1-g3 plaintext: %w", err)
	}
	mtlsMsgs, mtlsOps, mtlsLat, hs, err := runMode(true)
	if err != nil {
		return nil, fmt.Errorf("m1-g3 mtls13: %w", err)
	}

	overheadPct := 0.0
	if plainOps > 0 {
		overheadPct = ((plainOps - mtlsOps) / plainOps) * 100.0
	}
	res := &M1MTLSOverheadResult{
		PayloadBytes:          payloadBytes,
		BurstSize:             burstSize,
		PlaintextMessages:     plainMsgs,
		PlaintextOpsPerSec:    plainOps,
		PlaintextLatency:      plainLat,
		MTLSMessages:          mtlsMsgs,
		MTLSOpsPerSec:         mtlsOps,
		MTLSLatency:           mtlsLat,
		ThroughputOverheadPct: overheadPct,
		Handshakes:            hs,
		TelemetryValid:        plainOps > 0 && mtlsOps > 0 && plainLat.Count > 0 && mtlsLat.Count > 0 && hs > 0,
	}
	res.GatePassed = res.TelemetryValid && res.ThroughputOverheadPct <= m1Gate3MaxOverheadPct
	return res, nil
}

// -----------------------------------------------------------------------------
// Gate M1-G4: Multi-Protocol (nativewire, pgwire, mongo_gateway) Decomposition
// -----------------------------------------------------------------------------

// RunM1MultiProtocolCell executes Gate M1-G4 (1-node bare control vs 3-node Raft).
func RunM1MultiProtocolCell(ctx context.Context, cfg M1Config) (*M1MultiProtocolResult, error) {
	if err := validateM1RemoteForCell(cfg.Remote, "M1-G4"); err != nil {
		return nil, err
	}
	concurrency := cfg.Concurrency
	if concurrency <= 0 {
		if cfg.Scale == ScaleSmoke {
			concurrency = 4
		} else {
			concurrency = 32
		}
	}
	dur := cfg.Duration
	if dur <= 0 {
		switch cfg.Scale {
		case ScaleSmoke:
			dur = 400 * time.Millisecond
		case ScaleMedium:
			dur = 3 * time.Second
		default:
			dur = 5 * time.Second
		}
	}

	var (
		controlNative, controlPG, controlMongo     string
		raftPrimNative, raftPrimPG, raftPrimMongo  string
		raftFollNative, raftFollPG, raftFollMongo  string
		controlPprof, raftPrimPprof, raftFollPprof string
		tlsCfg                                     *tls.Config
		httpCli                                    *http.Client
		cleanups                                   []func()
		requireRemoteStats                         bool
		err                                        error
	)
	defer func() {
		for i := len(cleanups) - 1; i >= 0; i-- {
			cleanups[i]()
		}
	}()

	if cfg.Remote != nil {
		requireRemoteStats = true
		httpCli, err = newM1HTTPClient(cfg.Remote)
		if err != nil {
			return nil, err
		}
		tlsCfg, err = newM1ClientTLSConfig(cfg.Remote)
		if err != nil {
			return nil, err
		}
		primIdx, ferr := findPrimaryHTTPIndex(ctx, httpCli, cfg.Remote.HTTPAddrs)
		if ferr != nil {
			return nil, fmt.Errorf("m1-g4 find primary HTTP index: %w", ferr)
		}
		follIdx := (primIdx + 1) % len(cfg.Remote.NativeAddrs)
		raftPrimNative = cfg.Remote.NativeAddrs[primIdx]
		raftPrimPG = cfg.Remote.PGAddrs[primIdx]
		raftPrimMongo = cfg.Remote.MongoAddrs[primIdx]
		raftFollNative = cfg.Remote.NativeAddrs[follIdx]
		raftFollPG = cfg.Remote.PGAddrs[follIdx]
		raftFollMongo = cfg.Remote.MongoAddrs[follIdx]
		raftPrimPprof = cfg.Remote.PprofAddrs[primIdx]
		raftFollPprof = cfg.Remote.PprofAddrs[follIdx]

		controlNative = cfg.Remote.ControlNativeAddr
		controlPG = cfg.Remote.ControlPGAddr
		controlMongo = cfg.Remote.ControlMongoAddr
		controlPprof = cfg.Remote.ControlPprofAddr
	} else {
		ctrlCluster, cerr := startLocalM1NodeCluster(ctx, filepath.Join(cfg.DataRoot, "m1-g4-ctrl"), "m1-g4-ctrl", 1, !cfg.FSync, nil)
		if cerr != nil {
			return nil, cerr
		}
		cleanups = append(cleanups, ctrlCluster.Close)
		controlNative = ctrlCluster.nodes[0].NativeAddr()
		controlPG = ctrlCluster.nodes[0].PGAddr()
		controlMongo = ctrlCluster.nodes[0].MongoAddr()

		raftCluster, rerr := startLocalM1NodeCluster(ctx, filepath.Join(cfg.DataRoot, "m1-g4-raft"), "m1-g4-raft", 3, !cfg.FSync, nil)
		if rerr != nil {
			return nil, rerr
		}
		cleanups = append(cleanups, raftCluster.Close)
		raftPrimNative = raftCluster.nodes[0].NativeAddr()
		raftPrimPG = raftCluster.nodes[0].PGAddr()
		raftPrimMongo = raftCluster.nodes[0].MongoAddr()
		raftFollNative = raftCluster.nodes[1].NativeAddr()
		raftFollPG = raftCluster.nodes[1].PGAddr()
		raftFollMongo = raftCluster.nodes[1].MongoAddr()
	}

	type targetSpec struct {
		topology  string
		native    string
		pg        string
		mongo     string
		pprofAddr string
	}
	var targets []targetSpec
	if controlNative != "" && controlPG != "" && controlMongo != "" {
		targets = append(targets, targetSpec{
			topology:  "control-1node",
			native:    controlNative,
			pg:        controlPG,
			mongo:     controlMongo,
			pprofAddr: controlPprof,
		})
	}
	targets = append(targets,
		targetSpec{
			topology:  "raft-3node-primary",
			native:    raftPrimNative,
			pg:        raftPrimPG,
			mongo:     raftPrimMongo,
			pprofAddr: raftPrimPprof,
		},
		targetSpec{
			topology:  "raft-3node-forwarded",
			native:    raftFollNative,
			pg:        raftFollPG,
			mongo:     raftFollMongo,
			pprofAddr: raftFollPprof,
		},
	)

	entries := make([]M1ProtocolEntry, 0, len(targets)*3)
	for _, tgt := range targets {
		nw, err := benchNativeWireProtocol(ctx, tgt.topology, tgt.native, tlsCfg, httpCli, tgt.pprofAddr, requireRemoteStats, concurrency, dur)
		if err != nil {
			return nil, fmt.Errorf("m1-g4 nativewire/%s: %w", tgt.topology, err)
		}
		entries = append(entries, nw)

		pg, err := benchPGWireProtocol(ctx, tgt.topology, tgt.pg, tlsCfg, httpCli, tgt.pprofAddr, requireRemoteStats, concurrency, dur)
		if err != nil {
			return nil, fmt.Errorf("m1-g4 pgwire/%s: %w", tgt.topology, err)
		}
		entries = append(entries, pg)

		mg, err := benchMongoProtocol(ctx, tgt.topology, tgt.mongo, tlsCfg, httpCli, tgt.pprofAddr, requireRemoteStats, concurrency, dur)
		if err != nil {
			return nil, fmt.Errorf("m1-g4 mongo_gateway/%s: %w", tgt.topology, err)
		}
		entries = append(entries, mg)
	}

	allOK := len(entries) > 0
	for _, e := range entries {
		if e.Errors != 0 || e.WriteOpsPerSec <= 0 || e.ReadOpsPerSec <= 0 {
			allOK = false
		}
	}
	return &M1MultiProtocolResult{
		Entries:        entries,
		TelemetryValid: len(entries) > 0,
		GatePassed:     allOK,
	}, nil
}

func snapshotAllocRSS(ctx context.Context, httpCli *http.Client, pprofAddr string, requireRemote bool) (totalAlloc, mallocs, rss uint64, err error) {
	if requireRemote || pprofAddr != "" {
		if pprofAddr == "" || httpCli == nil {
			return 0, 0, 0, errors.New("m1: remote server stats require non-empty pprofAddr and http client")
		}
		st, serr := fetchM1NodeStats(ctx, httpCli, pprofAddr)
		if serr != nil {
			return 0, 0, 0, fmt.Errorf("m1: fetch server /debug/m1/stats (%s): %w", pprofAddr, serr)
		}
		return st.TotalAllocBytes, st.Mallocs, st.RSSBytes, nil
	}
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	var tel ClusterTelemetry
	CollectProcessTelemetry(&tel)
	return ms.TotalAlloc, ms.Mallocs, tel.RSSBytes, nil
}

func benchNativeWireProtocol(ctx context.Context, topology, addr string, tlsCfg *tls.Config, httpCli *http.Client, pprofAddr string, requireRemoteStats bool, concurrency int, dur time.Duration) (M1ProtocolEntry, error) {
	setupCli, err := dialM1Native(ctx, addr, tlsCfg)
	if err != nil {
		return M1ProtocolEntry{}, err
	}
	collName := fmt.Sprintf("m1_nw_%d", time.Now().UnixNano())
	if _, err := setupCli.CreateCollection(nativewire.WithIdempotencyKey(ctx, []byte("create-"+collName)), collections.CollectionMeta{
		Name:    collName,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = setupCli.Close()
		return M1ProtocolEntry{}, fmt.Errorf("CreateCollection: %w", err)
	}
	_ = setupCli.Close()

	clients := make([]*nativewire.Client, concurrency)
	for i := 0; i < concurrency; i++ {
		c, cerr := dialM1Native(ctx, addr, tlsCfg)
		if cerr != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].Close()
			}
			return M1ProtocolEntry{}, cerr
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()

	payload := []byte(`{"k":"m1-bench","n":42,"pad":"0123456789abcdef0123456789abcdef"}`)
	alloc0, mallocs0, _, err := snapshotAllocRSS(ctx, httpCli, pprofAddr, requireRemoteStats)
	if err != nil {
		return M1ProtocolEntry{}, err
	}

	var (
		mu       sync.Mutex
		wLats    []time.Duration
		rLats    []time.Duration
		wOps     atomic.Int64
		rOps     atomic.Int64
		errCount atomic.Int64
		seq      atomic.Uint64
		stopCh   = make(chan struct{})
		wg       sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(cli *nativewire.Client) {
			defer wg.Done()
			lw := make([]time.Duration, 0, 1024)
			lr := make([]time.Duration, 0, 1024)
			for {
				select {
				case <-stopCh:
					mu.Lock()
					wLats = append(wLats, lw...)
					rLats = append(rLats, lr...)
					mu.Unlock()
					return
				case <-ctx.Done():
					mu.Lock()
					wLats = append(wLats, lw...)
					rLats = append(rLats, lr...)
					mu.Unlock()
					return
				default:
				}
				n := seq.Add(1)
				id := []byte(fmt.Sprintf("nw-%d", n))
				idem := []byte(fmt.Sprintf("idem-%s-%d", collName, n))

				t0 := time.Now()
				_, werr := cli.InsertBatch(nativewire.WithIdempotencyKey(ctx, idem), collName, collections.DocumentFormatJSON, [][]byte{id}, [][]byte{payload}, nativewire.AckRaftCommitted)
				lw = append(lw, time.Since(t0))
				if werr != nil {
					errCount.Add(1)
					continue
				}
				wOps.Add(1)

				t1 := time.Now()
				res, rerr := cli.GetManyWithOptions(ctx, collName, [][]byte{id}, nativewire.ReadOptions{
					ConsistencyPolicy: nativewire.ConsistencyLeaseRead,
				})
				lr = append(lr, time.Since(t1))
				if rerr != nil || len(res.Present) != 1 || !res.Present[0] {
					errCount.Add(1)
					continue
				}
				rOps.Add(1)
			}
		}(clients[w])
	}
	time.Sleep(dur)
	close(stopCh)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	alloc1, mallocs1, rss1, err := snapshotAllocRSS(ctx, httpCli, pprofAddr, requireRemoteStats)
	if err != nil {
		return M1ProtocolEntry{}, err
	}

	return buildProtocolEntry("nativewire", topology, concurrency, elapsed, wOps.Load(), rOps.Load(), errCount.Load(), wLats, rLats, alloc0, alloc1, mallocs0, mallocs1, rss1), nil
}

func benchPGWireProtocol(ctx context.Context, topology, addr string, tlsCfg *tls.Config, httpCli *http.Client, pprofAddr string, requireRemoteStats bool, concurrency int, dur time.Duration) (M1ProtocolEntry, error) {
	setupPG, err := dialM1PG(ctx, addr, tlsCfg)
	if err != nil {
		return M1ProtocolEntry{}, err
	}
	tableName := fmt.Sprintf("m1_pg_%d", time.Now().UnixNano())
	if res := setupPG.SimpleQuery(ctx, fmt.Sprintf(`CREATE TABLE %s (id TEXT PRIMARY KEY, val BIGINT)`, tableName)); res.err != nil {
		_ = setupPG.Close()
		return M1ProtocolEntry{}, fmt.Errorf("CREATE TABLE %s: %w", tableName, res.err)
	}
	_ = setupPG.Close()

	clients := make([]*m1PGClient, concurrency)
	for i := 0; i < concurrency; i++ {
		c, cerr := dialM1PG(ctx, addr, tlsCfg)
		if cerr != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].Close()
			}
			return M1ProtocolEntry{}, cerr
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()

	alloc0, mallocs0, _, err := snapshotAllocRSS(ctx, httpCli, pprofAddr, requireRemoteStats)
	if err != nil {
		return M1ProtocolEntry{}, err
	}
	var (
		mu       sync.Mutex
		wLats    []time.Duration
		rLats    []time.Duration
		wOps     atomic.Int64
		rOps     atomic.Int64
		errCount atomic.Int64
		seq      atomic.Uint64
		stopCh   = make(chan struct{})
		wg       sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(cli *m1PGClient) {
			defer wg.Done()
			lw := make([]time.Duration, 0, 1024)
			lr := make([]time.Duration, 0, 1024)
			for {
				select {
				case <-stopCh:
					mu.Lock()
					wLats = append(wLats, lw...)
					rLats = append(rLats, lr...)
					mu.Unlock()
					return
				case <-ctx.Done():
					mu.Lock()
					wLats = append(wLats, lw...)
					rLats = append(rLats, lr...)
					mu.Unlock()
					return
				default:
				}
				n := seq.Add(1)
				id := fmt.Sprintf("pg-%d", n)

				t0 := time.Now()
				wres := cli.SimpleQuery(ctx, fmt.Sprintf(`INSERT INTO %s (id, val) VALUES ('%s', %d)`, tableName, id, n))
				lw = append(lw, time.Since(t0))
				if wres.err != nil {
					errCount.Add(1)
					continue
				}
				wOps.Add(1)

				t1 := time.Now()
				rres := cli.SimpleQuery(ctx, fmt.Sprintf(`SELECT val FROM %s WHERE id = '%s'`, tableName, id))
				lr = append(lr, time.Since(t1))
				if rres.err != nil || len(rres.rows) != 1 {
					errCount.Add(1)
					continue
				}
				rOps.Add(1)
			}
		}(clients[w])
	}
	time.Sleep(dur)
	close(stopCh)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	alloc1, mallocs1, rss1, err := snapshotAllocRSS(ctx, httpCli, pprofAddr, requireRemoteStats)
	if err != nil {
		return M1ProtocolEntry{}, err
	}

	return buildProtocolEntry("pgwire", topology, concurrency, elapsed, wOps.Load(), rOps.Load(), errCount.Load(), wLats, rLats, alloc0, alloc1, mallocs0, mallocs1, rss1), nil
}

func benchMongoProtocol(ctx context.Context, topology, addr string, tlsCfg *tls.Config, httpCli *http.Client, pprofAddr string, requireRemoteStats bool, concurrency int, dur time.Duration) (M1ProtocolEntry, error) {
	setupMG, err := dialM1Mongo(ctx, addr, tlsCfg)
	if err != nil {
		return M1ProtocolEntry{}, err
	}
	collName := fmt.Sprintf("m1_mg_%d", time.Now().UnixNano())
	if resp, cerr := setupMG.RunCommand(ctx, bson.D{
		{Key: "create", Value: collName},
		{Key: "$db", Value: "app"},
	}); cerr != nil || !m1MongoRespOK(resp) {
		_ = setupMG.Close()
		return M1ProtocolEntry{}, fmt.Errorf("mongo create %s: err=%v resp=%s", collName, cerr, resp.String())
	}
	_ = setupMG.Close()

	clients := make([]*m1MongoClient, concurrency)
	for i := 0; i < concurrency; i++ {
		c, cerr := dialM1Mongo(ctx, addr, tlsCfg)
		if cerr != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].Close()
			}
			return M1ProtocolEntry{}, cerr
		}
		clients[i] = c
	}
	defer func() {
		for _, c := range clients {
			_ = c.Close()
		}
	}()

	alloc0, mallocs0, _, err := snapshotAllocRSS(ctx, httpCli, pprofAddr, requireRemoteStats)
	if err != nil {
		return M1ProtocolEntry{}, err
	}
	var (
		mu       sync.Mutex
		wLats    []time.Duration
		rLats    []time.Duration
		wOps     atomic.Int64
		rOps     atomic.Int64
		errCount atomic.Int64
		seq      atomic.Uint64
		stopCh   = make(chan struct{})
		wg       sync.WaitGroup
	)
	start := time.Now()
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func(cli *m1MongoClient) {
			defer wg.Done()
			lw := make([]time.Duration, 0, 1024)
			lr := make([]time.Duration, 0, 1024)
			for {
				select {
				case <-stopCh:
					mu.Lock()
					wLats = append(wLats, lw...)
					rLats = append(rLats, lr...)
					mu.Unlock()
					return
				case <-ctx.Done():
					mu.Lock()
					wLats = append(wLats, lw...)
					rLats = append(rLats, lr...)
					mu.Unlock()
					return
				default:
				}
				n := seq.Add(1)
				id := fmt.Sprintf("mg-%d", n)

				t0 := time.Now()
				wresp, werr := cli.RunCommand(ctx, bson.D{
					{Key: "insert", Value: collName},
					{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: id}, {Key: "val", Value: int64(n)}}}},
					{Key: "$db", Value: "app"},
				})
				lw = append(lw, time.Since(t0))
				if werr != nil || !m1MongoRespOK(wresp) {
					errCount.Add(1)
					continue
				}
				wOps.Add(1)

				t1 := time.Now()
				rresp, rerr := cli.RunCommand(ctx, bson.D{
					{Key: "find", Value: collName},
					{Key: "filter", Value: bson.D{{Key: "_id", Value: id}}},
					{Key: "$db", Value: "app"},
				})
				lr = append(lr, time.Since(t1))
				if rerr != nil || !m1MongoRespOK(rresp) {
					errCount.Add(1)
					continue
				}
				rOps.Add(1)
			}
		}(clients[w])
	}
	time.Sleep(dur)
	close(stopCh)
	wg.Wait()
	elapsed := time.Since(start).Seconds()
	alloc1, mallocs1, rss1, err := snapshotAllocRSS(ctx, httpCli, pprofAddr, requireRemoteStats)
	if err != nil {
		return M1ProtocolEntry{}, err
	}

	return buildProtocolEntry("mongo_gateway", topology, concurrency, elapsed, wOps.Load(), rOps.Load(), errCount.Load(), wLats, rLats, alloc0, alloc1, mallocs0, mallocs1, rss1), nil
}

func buildProtocolEntry(protocol, topology string, concurrency int, elapsed float64, wOps, rOps, errs int64, wLats, rLats []time.Duration, alloc0, alloc1, mallocs0, mallocs1, rss uint64) M1ProtocolEntry {
	totalOps := wOps + rOps
	wRate, rRate, cRate := 0.0, 0.0, 0.0
	if elapsed > 0 {
		wRate = float64(wOps) / elapsed
		rRate = float64(rOps) / elapsed
		cRate = float64(totalOps) / elapsed
	}
	bPerOp, aPerOp := 0.0, 0.0
	if totalOps > 0 {
		if alloc1 > alloc0 {
			bPerOp = float64(alloc1-alloc0) / float64(totalOps)
		}
		if mallocs1 > mallocs0 {
			aPerOp = float64(mallocs1-mallocs0) / float64(totalOps)
		}
	}
	return M1ProtocolEntry{
		Protocol:          protocol,
		Topology:          topology,
		Concurrency:       concurrency,
		WriteOps:          wOps,
		ReadOps:           rOps,
		WriteOpsPerSec:    wRate,
		ReadOpsPerSec:     rRate,
		CombinedOpsPerSec: cRate,
		WriteLatency:      ComputeM1LatencySummary(wLats),
		ReadLatency:       ComputeM1LatencySummary(rLats),
		BytesPerOp:        bPerOp,
		AllocsPerOp:       aPerOp,
		RSSMiB:            float64(rss) / (1024 * 1024),
		Errors:            errs,
	}
}

// -----------------------------------------------------------------------------
// Local Cluster Helper & Protocol Wire Clients
// -----------------------------------------------------------------------------

type localM1NodeCluster struct {
	nodes []*node.Node
}

func (c *localM1NodeCluster) Close() {
	if c == nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	for _, n := range c.nodes {
		if n != nil {
			_ = n.Close(ctx)
		}
	}
}

func reserveLocalTCPAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr, nil
}

func startLocalM1NodeCluster(ctx context.Context, rootDir, partID string, nodeCount int, disableWALSync bool, tlsCfgs []node.TLSConfig) (*localM1NodeCluster, error) {
	raftAddrs := make(map[uint64]string, nodeCount)
	for i := 0; i < nodeCount; i++ {
		addr, err := reserveLocalTCPAddr()
		if err != nil {
			return nil, err
		}
		raftAddrs[uint64(i+1)] = addr
	}

	nodes := make([]*node.Node, nodeCount)
	errs := make([]error, nodeCount)
	var wg sync.WaitGroup
	for i := 0; i < nodeCount; i++ {
		i := i
		nodeID := uint64(i + 1)
		role := virtuallog.RoleFollower
		if nodeID == 1 {
			role = virtuallog.RolePrimary
		}
		var tc node.TLSConfig
		if len(tlsCfgs) > i {
			tc = tlsCfgs[i]
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			nodes[i], errs[i] = node.NewNode(ctx, node.NodeConfig{
				Mode:               node.ModeSelfHosted,
				NodeID:             nodeID,
				OwnerID:            fmt.Sprintf("node-%d", nodeID),
				PartitionID:        partID,
				Epoch:              1,
				Role:               role,
				DataDir:            filepath.Join(rootDir, fmt.Sprintf("node-%d", nodeID)),
				HTTPAddr:           "127.0.0.1:0",
				RaftAddr:           raftAddrs[nodeID],
				DisableP2PSnapshot: true,
				Peers:              raftAddrs,
				NativeAddr:         "127.0.0.1:0",
				PGAddr:             "127.0.0.1:0",
				MongoAddr:          "127.0.0.1:0",
				PollInterval:       5 * time.Millisecond,
				TickInterval:       10 * time.Millisecond,
				ElectionTick:       10,
				HeartbeatTick:      1,
				DisableWALSync:     disableWALSync,
				TLS:                tc,
			})
		}()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			for _, nd := range nodes {
				if nd != nil {
					_ = nd.Close(context.Background())
				}
			}
			return nil, fmt.Errorf("NewNode(%d): %w", i+1, err)
		}
	}

	peerHTTP := make(map[uint64]string, nodeCount)
	for i, n := range nodes {
		peerHTTP[uint64(i+1)] = n.HTTPURL()
	}
	for _, n := range nodes {
		n.SetPeerHTTPAddrs(peerHTTP)
	}

	deadline := time.Now().Add(15 * time.Second)
	for time.Now().Before(deadline) {
		rctx, rcancel := context.WithTimeout(ctx, time.Second)
		err := nodes[0].Host().Read(rctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadLinearizable}, func(_ *treedb.DB) error {
			return nil
		})
		rcancel()
		if err == nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}

	return &localM1NodeCluster{nodes: nodes}, nil
}

func newM1ClientTLSConfig(rem *M1RemoteCluster) (*tls.Config, error) {
	if rem == nil || rem.TLSCAFile == "" {
		return nil, nil
	}
	caPEM, err := os.ReadFile(rem.TLSCAFile)
	if err != nil {
		return nil, err
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(caPEM) {
		return nil, fmt.Errorf("m1: invalid CA PEM %q", rem.TLSCAFile)
	}
	cfg := &tls.Config{
		MinVersion: tls.VersionTLS13,
		RootCAs:    pool,
	}
	if rem.TLSCertFile != "" && rem.TLSKeyFile != "" {
		pair, err := tls.LoadX509KeyPair(rem.TLSCertFile, rem.TLSKeyFile)
		if err != nil {
			return nil, err
		}
		cfg.Certificates = []tls.Certificate{pair}
	}
	return cfg, nil
}

func newM1HTTPClient(rem *M1RemoteCluster) (*http.Client, error) {
	tlsCfg, err := newM1ClientTLSConfig(rem)
	if err != nil {
		return nil, err
	}
	return &http.Client{
		Timeout: 10 * time.Second,
		Transport: &http.Transport{
			TLSClientConfig:     tlsCfg,
			MaxIdleConns:        256,
			MaxIdleConnsPerHost: 128,
			IdleConnTimeout:     30 * time.Second,
		},
	}, nil
}

func findPrimaryHTTPIndex(ctx context.Context, cli *http.Client, addrs []string) (int, error) {
	for i, base := range addrs {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(base, "/")+"/admin/status", nil)
		if err != nil {
			continue
		}
		resp, err := cli.Do(req)
		if err != nil {
			continue
		}
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			continue
		}
		var st node.NodeStatus
		if json.Unmarshal(raw, &st) == nil && st.Role == virtuallog.RolePrimary {
			return i, nil
		}
	}
	return 0, fmt.Errorf("no primary found among %v", addrs)
}

func matchKnownM1Addr(hint string, allAddrs []string) (string, bool) {
	norm := strings.TrimRight(strings.TrimSpace(hint), "/")
	if norm == "" {
		return "", false
	}
	for _, a := range allAddrs {
		if strings.TrimRight(strings.TrimSpace(a), "/") == norm {
			return a, true
		}
	}
	return "", false
}

func m1PutKV(ctx context.Context, cli *http.Client, curTarget *atomic.Value, allAddrs []string, key, val, idem string) error {
	for attempt := 0; attempt < 20; attempt++ {
		base := strings.TrimRight(curTarget.Load().(string), "/")
		req, err := http.NewRequestWithContext(ctx, http.MethodPut, base+"/kv/"+key, strings.NewReader(val))
		if err != nil {
			return err
		}
		if idem != "" {
			req.Header.Set("Idempotency-Key", idem)
		}
		resp, err := cli.Do(req)
		if err != nil {
			time.Sleep(2 * time.Millisecond)
			continue
		}
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		_ = resp.Body.Close()
		if resp.StatusCode == http.StatusOK {
			return nil
		}
		if hint := strings.TrimSpace(resp.Header.Get("X-TreeDB-Leader-Hint")); hint != "" {
			if matched, ok := matchKnownM1Addr(hint, allAddrs); ok {
				curTarget.Store(matched)
				continue
			}
			// Ignore untrusted/out-of-cluster redirect hints and probe known cluster nodes.
			if idx, ferr := findPrimaryHTTPIndex(ctx, cli, allAddrs); ferr == nil {
				curTarget.Store(allAddrs[idx])
			}
			time.Sleep(2 * time.Millisecond)
			continue
		}
		if resp.StatusCode == http.StatusConflict || resp.StatusCode == http.StatusServiceUnavailable {
			if idx, ferr := findPrimaryHTTPIndex(ctx, cli, allAddrs); ferr == nil {
				curTarget.Store(allAddrs[idx])
			}
			time.Sleep(2 * time.Millisecond)
			continue
		}
		return fmt.Errorf("PUT %s on %s: HTTP %d", key, base, resp.StatusCode)
	}
	return fmt.Errorf("PUT %s exhausted redirect retries", key)
}

func m1GetKV(ctx context.Context, cli *http.Client, base, key, consistency string) (string, bool, error) {
	u := strings.TrimRight(base, "/") + "/kv/" + key
	if consistency != "" {
		u += "?consistency=" + url.QueryEscape(consistency)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return "", false, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return "", false, err
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	_ = resp.Body.Close()
	if resp.StatusCode == http.StatusNotFound {
		return "", false, nil
	}
	if resp.StatusCode != http.StatusOK {
		return "", false, fmt.Errorf("GET %s: HTTP %d (%s)", u, resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	return string(raw), true, nil
}

func m1PostJSON(ctx context.Context, cli *http.Client, endpoint string, payload, out any) error {
	var body io.Reader
	if payload != nil {
		raw, err := json.Marshal(payload)
		if err != nil {
			return err
		}
		body = bytes.NewReader(raw)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := cli.Do(req)
	if err != nil {
		return err
	}
	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("POST %s: HTTP %d: %s", endpoint, resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}
	if out != nil {
		return json.Unmarshal(rawResp, out)
	}
	return nil
}

func fetchM1NodeStats(ctx context.Context, cli *http.Client, base string) (M1NodeStats, error) {
	u := strings.TrimRight(base, "/") + "/debug/m1/stats"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return M1NodeStats{}, err
	}
	resp, err := cli.Do(req)
	if err != nil {
		return M1NodeStats{}, err
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return M1NodeStats{}, fmt.Errorf("GET %s: HTTP %d", u, resp.StatusCode)
	}
	var st M1NodeStats
	if err := json.Unmarshal(raw, &st); err != nil {
		return M1NodeStats{}, err
	}
	return st, nil
}

func dialM1Native(ctx context.Context, addr string, tlsCfg *tls.Config) (*nativewire.Client, error) {
	var c *nativewire.Client
	if tlsCfg != nil {
		cloned := tlsCfg.Clone()
		if cloned.ServerName == "" {
			if host, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
				cloned.ServerName = host
			}
		}
		d := &tls.Dialer{NetDialer: &net.Dialer{Timeout: 5 * time.Second}, Config: cloned}
		conn, err := d.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
		c = nativewire.NewClient(conn)
	} else {
		var err error
		c, err = nativewire.DialContext(ctx, "tcp", addr)
		if err != nil {
			return nil, err
		}
	}
	if err := c.Hello(ctx); err != nil {
		_ = c.Close()
		return nil, err
	}
	return c, nil
}

type m1PGClient struct {
	conn net.Conn
	r    *bufio.Reader
	w    *bufio.Writer
}

type m1PGResult struct {
	rows [][]string
	err  error
}

func applyM1ConnDeadline(conn net.Conn, ctx context.Context, fallback time.Duration) {
	if conn == nil {
		return
	}
	if ctx != nil {
		if dl, ok := ctx.Deadline(); ok {
			_ = conn.SetDeadline(dl)
			return
		}
	}
	if fallback > 0 {
		_ = conn.SetDeadline(time.Now().Add(fallback))
	} else {
		_ = conn.SetDeadline(time.Time{})
	}
}

func dialM1PG(ctx context.Context, addr string, tlsCfg *tls.Config) (*m1PGClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	dialer := &net.Dialer{Timeout: 5 * time.Second}
	rawConn, err := dialer.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := rawConn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	applyM1ConnDeadline(rawConn, ctx, 5*time.Second)

	conn := rawConn
	if tlsCfg != nil {
		host, _, err := net.SplitHostPort(addr)
		if err != nil {
			_ = rawConn.Close()
			return nil, fmt.Errorf("pg dial split host/port %q: %w", addr, err)
		}
		var sslReq [8]byte
		binary.BigEndian.PutUint32(sslReq[0:4], 8)
		binary.BigEndian.PutUint32(sslReq[4:8], 80877103)
		if _, err := rawConn.Write(sslReq[:]); err != nil {
			_ = rawConn.Close()
			return nil, err
		}
		var ack [1]byte
		if _, err := io.ReadFull(rawConn, ack[:]); err != nil || ack[0] != 'S' {
			_ = rawConn.Close()
			return nil, fmt.Errorf("pg SSLRequest rejected: err=%v ack=%q", err, ack[0])
		}
		cloned := tlsCfg.Clone()
		if cloned.ServerName == "" {
			cloned.ServerName = host
		}
		tlsConn := tls.Client(rawConn, cloned)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = tlsConn.Close()
			return nil, err
		}
		conn = tlsConn
	}

	c := &m1PGClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
		w:    bufio.NewWriterSize(conn, 32<<10),
	}
	var payload bytes.Buffer
	_ = binary.Write(&payload, binary.BigEndian, uint32(196608))
	payload.WriteString("user\x00treedb\x00database\x00treedb\x00\x00")
	var hdr [4]byte
	binary.BigEndian.PutUint32(hdr[:], uint32(4+payload.Len()))
	if _, err := c.w.Write(hdr[:]); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if _, err := c.w.Write(payload.Bytes()); err != nil {
		_ = conn.Close()
		return nil, err
	}
	if err := c.w.Flush(); err != nil {
		_ = conn.Close()
		return nil, err
	}
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			_ = conn.Close()
			return nil, err
		}
		if msgType == 'E' {
			_ = conn.Close()
			return nil, fmt.Errorf("pg startup error: %s", string(body))
		}
		if msgType == 'Z' {
			break
		}
	}
	_ = conn.SetDeadline(time.Time{})
	return c, nil
}

func (c *m1PGClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	_ = c.conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
	_, _ = c.w.Write([]byte{'X', 0, 0, 0, 4})
	_ = c.w.Flush()
	return c.conn.Close()
}

func (c *m1PGClient) readMsg() (byte, []byte, error) {
	var hdr [5]byte
	if _, err := io.ReadFull(c.r, hdr[:]); err != nil {
		return 0, nil, err
	}
	length := int(binary.BigEndian.Uint32(hdr[1:5]))
	if length < 4 {
		return 0, nil, fmt.Errorf("invalid pg msg length %d", length)
	}
	body := make([]byte, length-4)
	if len(body) > 0 {
		if _, err := io.ReadFull(c.r, body); err != nil {
			return 0, nil, err
		}
	}
	return hdr[0], body, nil
}

func (c *m1PGClient) SimpleQuery(ctx context.Context, sql string) m1PGResult {
	var res m1PGResult
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			res.err = err
			return res
		}
	}
	applyM1ConnDeadline(c.conn, ctx, 0)
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	var hdr [5]byte
	hdr[0] = 'Q'
	binary.BigEndian.PutUint32(hdr[1:5], uint32(4+len(sql)+1))
	if _, err := c.w.Write(hdr[:]); err != nil {
		res.err = err
		return res
	}
	if _, err := c.w.WriteString(sql); err != nil {
		res.err = err
		return res
	}
	if err := c.w.WriteByte(0); err != nil {
		res.err = err
		return res
	}
	if err := c.w.Flush(); err != nil {
		res.err = err
		return res
	}
	for {
		msgType, body, err := c.readMsg()
		if err != nil {
			res.err = err
			return res
		}
		switch msgType {
		case 'D':
			if len(body) >= 2 {
				ncols := int(binary.BigEndian.Uint16(body[0:2]))
				off := 2
				row := make([]string, 0, ncols)
				for i := 0; i < ncols && off+4 <= len(body); i++ {
					clen := int(int32(binary.BigEndian.Uint32(body[off : off+4])))
					off += 4
					if clen < 0 {
						row = append(row, "")
					} else if off+clen <= len(body) {
						row = append(row, string(body[off:off+clen]))
						off += clen
					}
				}
				res.rows = append(res.rows, row)
			}
		case 'E':
			res.err = fmt.Errorf("pg error: %s", string(body))
		case 'Z':
			return res
		}
	}
}

type m1MongoClient struct {
	conn   net.Conn
	r      *bufio.Reader
	reqSeq int32
}

func dialM1Mongo(ctx context.Context, addr string, tlsCfg *tls.Config) (*m1MongoClient, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	var (
		conn net.Conn
		err  error
	)
	netDialer := &net.Dialer{Timeout: 5 * time.Second}
	if tlsCfg != nil {
		cloned := tlsCfg.Clone()
		if cloned.ServerName == "" {
			if host, _, splitErr := net.SplitHostPort(addr); splitErr == nil {
				cloned.ServerName = host
			}
		}
		d := &tls.Dialer{NetDialer: netDialer, Config: cloned}
		conn, err = d.DialContext(ctx, "tcp", addr)
	} else {
		conn, err = netDialer.DialContext(ctx, "tcp", addr)
	}
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	return &m1MongoClient{
		conn: conn,
		r:    bufio.NewReaderSize(conn, 32<<10),
	}, nil
}

func (c *m1MongoClient) Close() error {
	if c == nil || c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

func (c *m1MongoClient) RunCommand(ctx context.Context, cmd bson.D) (bson.Raw, error) {
	if ctx != nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
	}
	applyM1ConnDeadline(c.conn, ctx, 0)
	defer func() { _ = c.conn.SetDeadline(time.Time{}) }()

	rawDoc, err := bson.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	c.reqSeq++
	frame, err := wire.AppendMsgMessage(nil, c.reqSeq, 0, 0, rawDoc)
	if err != nil {
		return nil, err
	}
	if _, err := c.conn.Write(frame); err != nil {
		return nil, err
	}
	_, body, err := wire.ReadMessage(c.r, 0)
	if err != nil {
		return nil, err
	}
	msg, err := wire.ParseMsg(body)
	if err != nil {
		return nil, err
	}
	return bson.Raw(msg.Body), nil
}

func m1MongoRespOK(raw bson.Raw) bool {
	val := raw.Lookup("ok")
	if val.IsZero() {
		return false
	}
	switch val.Type {
	case bson.TypeDouble:
		return val.Double() == 1
	case bson.TypeInt32:
		return val.Int32() == 1
	case bson.TypeInt64:
		return val.Int64() == 1
	default:
		return false
	}
}

// -----------------------------------------------------------------------------
// Median Aggregation & Reporting
// -----------------------------------------------------------------------------

func medianM1TransferLeader(runs []*M1TransferLeaderResult) *M1TransferLeaderResult {
	cp := append([]*M1TransferLeaderResult(nil), runs...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].TransferPauseLatency.P99MS < cp[j].TransferPauseLatency.P99MS
	})
	med := *cp[len(cp)/2]
	for _, r := range runs {
		if r.LostWrites > med.LostWrites {
			med.LostWrites = r.LostWrites
		}
		if r.FailedWrites > med.FailedWrites {
			med.FailedWrites = r.FailedWrites
		}
		if !r.Linearizability.Passed {
			med.Linearizability = r.Linearizability
		}
	}
	med.GatePassed = med.TelemetryValid &&
		med.LostWrites == 0 &&
		med.FailedWrites == 0 &&
		med.Linearizability.Passed &&
		med.TransferPauseLatency.P99MS < m1Gate1MaxP99PauseMS
	return &med
}

func medianM1SafeTimeRead(runs []*M1SafeTimeReadResult) *M1SafeTimeReadResult {
	cp := append([]*M1SafeTimeReadResult(nil), runs...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].ReadLatency.P99MS < cp[j].ReadLatency.P99MS
	})
	med := *cp[len(cp)/2]
	for _, r := range runs {
		if r.LeaderReadIndexRPCs > med.LeaderReadIndexRPCs {
			med.LeaderReadIndexRPCs = r.LeaderReadIndexRPCs
		}
		if r.StalenessViolations > med.StalenessViolations {
			med.StalenessViolations = r.StalenessViolations
		}
		if !r.Linearizability.Passed {
			med.Linearizability = r.Linearizability
		}
	}
	med.GatePassed = med.TelemetryValid &&
		med.LeaderReadIndexRPCs == 0 &&
		med.StalenessViolations == 0 &&
		med.Linearizability.Passed &&
		med.ReadLatency.P99MS < m1Gate2MaxP99ReadMS
	return &med
}

func medianM1MTLSOverhead(runs []*M1MTLSOverheadResult) *M1MTLSOverheadResult {
	cp := append([]*M1MTLSOverheadResult(nil), runs...)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].ThroughputOverheadPct < cp[j].ThroughputOverheadPct
	})
	med := *cp[len(cp)/2]
	for _, r := range runs {
		if !r.TelemetryValid || r.Handshakes <= 0 {
			med.TelemetryValid = false
			if r.Handshakes <= 0 {
				med.Handshakes = 0
			}
		}
	}
	med.GatePassed = med.TelemetryValid && med.Handshakes > 0 && med.ThroughputOverheadPct <= m1Gate3MaxOverheadPct
	return &med
}

func medianM1MultiProtocol(runs []*M1MultiProtocolResult) *M1MultiProtocolResult {
	if len(runs) == 0 {
		return &M1MultiProtocolResult{}
	}
	n := len(runs[0].Entries)
	entries := make([]M1ProtocolEntry, 0, n)
	telemetryValid := n > 0
	allOK := n > 0
	for _, r := range runs {
		if !r.TelemetryValid || len(r.Entries) != n {
			telemetryValid = false
			allOK = false
		}
		if !r.GatePassed {
			allOK = false
		}
	}
	for i := 0; i < n; i++ {
		slot := make([]M1ProtocolEntry, 0, len(runs))
		var totalErrors int64
		anyZeroRate := false
		for _, r := range runs {
			if i < len(r.Entries) {
				e := r.Entries[i]
				slot = append(slot, e)
				totalErrors += e.Errors
				if e.WriteOpsPerSec <= 0 || e.ReadOpsPerSec <= 0 {
					anyZeroRate = true
				}
			}
		}
		sort.Slice(slot, func(a, b int) bool {
			return slot[a].CombinedOpsPerSec < slot[b].CombinedOpsPerSec
		})
		med := slot[len(slot)/2]
		// Preserve non-median repeat errors and zero-throughput failures so
		// failing repeats never vanish behind the median.
		med.Errors = totalErrors
		if med.Errors != 0 || anyZeroRate || med.WriteOpsPerSec <= 0 || med.ReadOpsPerSec <= 0 {
			allOK = false
		}
		entries = append(entries, med)
	}
	return &M1MultiProtocolResult{
		Entries:        entries,
		TelemetryValid: telemetryValid,
		GatePassed:     telemetryValid && allOK,
	}
}

// WriteJSON writes the M1SuiteReport as indented JSON.
func (r *M1SuiteReport) WriteJSON(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o644)
}

// WriteMarkdown writes the rendered Markdown M1 scorecard.
func (r *M1SuiteReport) WriteMarkdown(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(r.RenderMarkdown()), 0o644)
}

// RenderMarkdown renders a concise Markdown summary of all executed M1 gates.
func (r *M1SuiteReport) RenderMarkdown() string {
	var b strings.Builder
	verdict := "PASS"
	if !r.Passed {
		verdict = "FAIL"
	}
	fmt.Fprintf(&b, "# TreeDB M1 HA & Multi-Protocol Scorecard (%s)\n\n", verdict)
	fmt.Fprintf(&b, "- **Generated:** %s\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- **Scale:** `%s` (repeats=%d)\n", r.Scale, r.Repeats)
	fmt.Fprintf(&b, "- **Cells:** %s\n\n", strings.Join(r.Cells, ", "))

	if g1 := r.TransferLeader; g1 != nil {
		b.WriteString("## Gate M1-G1: TransferLeader & Primary Handoff\n\n")
		b.WriteString("| Concurrency | Writes OK / Fail / Lost | Write ops/s | Pause p50 (ms) | Pause p99 (ms) | Pause p999 (ms) | Transfer Control (ms) | Drain (ms) | Porcupine | Verdict |\n")
		b.WriteString("|---:|---|---:|---:|---:|---:|---:|---:|---|---|\n")
		fmt.Fprintf(&b, "| %d | %d / %d / %d | %.1f | %.3f | %.3f | %.3f | %.2f | %.2f | `%s` | **%s** |\n\n",
			g1.Concurrency, g1.SucceededWrites, g1.FailedWrites, g1.LostWrites, g1.WriteOpsPerSec,
			g1.TransferPauseLatency.P50MS, g1.TransferPauseLatency.P99MS, g1.TransferPauseLatency.P999MS,
			g1.TransferControlMS, g1.DrainControlMS, g1.Linearizability.PorcupineStatus, passFail(g1.GatePassed))
	}

	if g2 := r.SafeTimeRead; g2 != nil {
		b.WriteString("## Gate M1-G2: SafeTime Follower Reads\n\n")
		b.WriteString("| Concurrency | Reads | Read ops/s | p50 (ms) | p99 (ms) | p999 (ms) | Leader ReadIndex RPCs | Staleness Violations | Porcupine | Verdict |\n")
		b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---|---|\n")
		fmt.Fprintf(&b, "| %d | %d | %.1f | %.4f | %.4f | %.4f | %d | %d | `%s` | **%s** |\n\n",
			g2.Concurrency, g2.TotalReads, g2.ReadOpsPerSec,
			g2.ReadLatency.P50MS, g2.ReadLatency.P99MS, g2.ReadLatency.P999MS,
			g2.LeaderReadIndexRPCs, g2.StalenessViolations, g2.Linearizability.PorcupineStatus, passFail(g2.GatePassed))
	}

	if g3 := r.MTLSOverhead; g3 != nil {
		b.WriteString("## Gate M1-G3: Persistent-Connection mTLS 1.3 Overhead\n\n")
		b.WriteString("| Payload (B) | Burst | Plaintext msg/s | mTLS 1.3 msg/s | Overhead (%) | Plaintext p99 (ms) | mTLS p99 (ms) | Handshakes | Verdict |\n")
		b.WriteString("|---:|---:|---:|---:|---:|---:|---:|---:|---|\n")
		fmt.Fprintf(&b, "| %d | %d | %.1f | %.1f | %.2f%% | %.3f | %.3f | %d | **%s** |\n\n",
			g3.PayloadBytes, g3.BurstSize, g3.PlaintextOpsPerSec, g3.MTLSOpsPerSec, g3.ThroughputOverheadPct,
			g3.PlaintextLatency.P99MS, g3.MTLSLatency.P99MS, g3.Handshakes, passFail(g3.GatePassed))
	}

	if g4 := r.MultiProtocol; g4 != nil {
		b.WriteString("## Gate M1-G4: Multi-Protocol Decomposition (`nativewire` / `pgwire` / `mongo_gateway`)\n\n")
		b.WriteString("| Protocol | Topology | c | Write ops/s | Write p50/p99/p999 (ms) | Read ops/s | Read p50/p99/p999 (ms) | B/op | allocs/op | RSS (MiB) | Errors |\n")
		b.WriteString("|---|---|---:|---:|---|---:|---|---:|---:|---:|---:|\n")
		for _, e := range g4.Entries {
			fmt.Fprintf(&b, "| `%s` | `%s` | %d | %.1f | %.2f / %.2f / %.2f | %.1f | %.2f / %.2f / %.2f | %.0f | %.1f | %.1f | %d |\n",
				e.Protocol, e.Topology, e.Concurrency,
				e.WriteOpsPerSec, e.WriteLatency.P50MS, e.WriteLatency.P99MS, e.WriteLatency.P999MS,
				e.ReadOpsPerSec, e.ReadLatency.P50MS, e.ReadLatency.P99MS, e.ReadLatency.P999MS,
				e.BytesPerOp, e.AllocsPerOp, e.RSSMiB, e.Errors)
		}
		b.WriteString("\n")
	}

	return b.String()
}

func passFail(ok bool) string {
	if ok {
		return "PASS"
	}
	return "FAIL"
}
