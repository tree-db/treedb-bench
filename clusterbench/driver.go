// Package clusterbench provides a reusable consensus, multi-tenant cluster
// benchmark, fault-injection, and linearizability verification harness for
// TreeDB-backed cluster architectures.
package clusterbench

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"
)

// ReadConsistency controls the read isolation guarantee for Get operations.
type ReadConsistency uint8

const (
	// ReadLinearizable requires strict real-time linearizability (e.g. Raft
	// ReadIndex or object-store epoch fence verification).
	ReadLinearizable ReadConsistency = iota
	// ReadEventual allows serving reads from local state without a consensus
	// or object-store round-trip.
	ReadEventual
)

// String returns a human-readable name for the consistency mode.
func (c ReadConsistency) String() string {
	switch c {
	case ReadLinearizable:
		return "linearizable"
	case ReadEventual:
		return "eventual"
	default:
		return fmt.Sprintf("unknown(%d)", c)
	}
}

// ClusterConfig configures a ClusterDriver instance for a benchmark cell.
type ClusterConfig struct {
	// Nodes is the number of cluster nodes (default 3 when <= 0).
	Nodes int `json:"nodes"`
	// Partitions is the number of logical KV partitions/shards (default 1 when <= 0).
	Partitions int `json:"partitions"`
	// DataDir is the root directory for node data, WALs, and TreeDB storage.
	DataDir string `json:"data_dir"`
	// LinkDelay is the simulated round-trip network latency between distinct
	// nodes. Each one-way network hop incurs LinkDelay/2 ± LinkJitter/2.
	LinkDelay time.Duration `json:"link_delay"`
	// LinkJitter is the simulated round-trip jitter range around LinkDelay.
	LinkJitter time.Duration `json:"link_jitter"`
	// FSync enables real fsync durability on WAL/state commits.
	FSync bool `json:"fsync"`
	// ObjStoreURL is the base HTTP URL of an S3-compatible object store (e.g.
	// S3Sim.URL()). When empty, drivers that require object storage may start
	// an internal S3Sim instance using S3PutLatency and S3GetLatency.
	ObjStoreURL string `json:"objstore_url,omitempty"`
	// S3PutLatency is the simulated PUT/DELETE latency for internal S3Sim usage.
	S3PutLatency time.Duration `json:"s3_put_latency"`
	// S3GetLatency is the simulated GET/HEAD/Range latency for internal S3Sim usage.
	S3GetLatency time.Duration `json:"s3_get_latency"`
	// Extra carries optional driver- or cell-specific tuning parameters
	// (for example, "initial_leader": "1", "batch_window": "5ms").
	Extra map[string]string `json:"extra,omitempty"`
}

// Normalized returns a copy of cfg with sensible defaults applied.
func (cfg ClusterConfig) Normalized() ClusterConfig {
	out := cfg
	if out.Nodes <= 0 {
		out.Nodes = 3
	}
	if out.Partitions <= 0 {
		out.Partitions = 1
	}
	if cfg.Extra != nil {
		out.Extra = make(map[string]string, len(cfg.Extra))
		for k, v := range cfg.Extra {
			out.Extra[k] = v
		}
	}
	return out
}

// SnapshotRejoinResult reports metrics from TriggerSnapshotAndRejoin.
type SnapshotRejoinResult struct {
	Partition     uint64        `json:"partition"`
	LaggingNodeID int           `json:"lagging_node_id"`
	SnapshotID    string        `json:"snapshot_id,omitempty"`
	SnapshotBytes int64         `json:"snapshot_bytes"`
	WireBytes     int64         `json:"wire_bytes"`
	ReplayEntries uint64        `json:"replay_entries"`
	Duration      time.Duration `json:"duration"`
}

// ClusterTelemetry captures point-in-time process, transport, storage, and
// object-store counters for a running ClusterDriver.
type ClusterTelemetry struct {
	RSSBytes           uint64        `json:"rss_bytes"`
	HeapAllocBytes     uint64        `json:"heap_alloc_bytes"`
	Goroutines         int           `json:"goroutines"`
	OpenFDs            int           `json:"open_fds"`
	ProcessCPUTime     time.Duration `json:"process_cpu_time"`
	WireBytesSent      int64         `json:"wire_bytes_sent"`
	WireBytesRecv      int64         `json:"wire_bytes_recv"`
	FSyncCount         int64         `json:"fsync_count"`
	DiskBytes          int64         `json:"disk_bytes"`
	ActiveGroups       int           `json:"active_groups"`
	QuiescentGroups    int           `json:"quiescent_groups"`
	StorageLayout      string        `json:"storage_layout,omitempty"`
	S3PutCount         int64         `json:"s3_put_count"`
	S3GetCount         int64         `json:"s3_get_count"`
	S3RangeCount       int64         `json:"s3_range_count"`
	S3Conflict412Count int64         `json:"s3_conflict_412_count"`
	S3BytesWritten     int64         `json:"s3_bytes_written"`
	S3BytesRead        int64         `json:"s3_bytes_read"`
}

// CASDriver is an optional ClusterDriver extension executing atomic
// compare-and-swap inside the partition's replicated state machine.
type CASDriver interface {
	CAS(ctx context.Context, partition uint64, key []byte, expectedExists bool, expectedVal, newVal []byte) (swapped bool, actualVal []byte, actualExists bool, err error)
}

// TxnAppendOpKind selects read or append inside an atomic Elle list-append transaction.
type TxnAppendOpKind uint8

const (
	TxnOpRead TxnAppendOpKind = iota + 1
	TxnOpAppend
)

// TxnAppendOp represents a single read or append micro-op inside an Elle
// list-append transaction.
type TxnAppendOp struct {
	Kind   TxnAppendOpKind `json:"kind"`
	Key    string          `json:"key"`
	Value  int64           `json:"value,omitempty"`
	Result []int64         `json:"result,omitempty"`
}

// AppendTxnDriver is an optional ClusterDriver extension executing an atomic
// multi-key Elle list-append transaction inside a partition's replicated state
// machine.
type AppendTxnDriver interface {
	TxnAppend(ctx context.Context, partition uint64, ops []TxnAppendOp) ([]TxnAppendOp, error)
}

// ReplicaVerifyDriver is an optional ClusterDriver extension allowing tests and
// B5 snapshot-catchup verification to inspect state directly on a specific
// replica's local storage (e.g. confirming the lagging replica itself restored
// every burst key rather than relying solely on leader reads).
type ReplicaVerifyDriver interface {
	GetFromNode(ctx context.Context, nodeID int, partition uint64, key []byte) (val []byte, found bool, err error)
}

// Common sentinel errors returned by drivers.
var (
	ErrNotStarted        = errors.New("clusterbench: driver not started")
	ErrClosed            = errors.New("clusterbench: driver closed")
	ErrInvalidNode       = errors.New("clusterbench: invalid node id")
	ErrInvalidPartition  = errors.New("clusterbench: invalid partition id")
	ErrAmbiguousWrite    = errors.New("clusterbench: write outcome ambiguous")
	ErrPreconditionFail  = errors.New("clusterbench: precondition failed (HTTP 412)")
	ErrObjectNotFound    = errors.New("clusterbench: object not found")
	ErrDriverUnavailable = errors.New("clusterbench: driver unavailable")
)

// ClusterDriver is the pluggable interface implemented by every consensus and
// replication architecture evaluated in clusterbench. Future TreeDB cluster
// implementations (e.g. tree-db/treedb-distributed, VRR, Multi-Paxos Loglets)
// register via RegisterDriver with a single init() call.
type ClusterDriver interface {
	Name() string
	Start(ctx context.Context, cfg ClusterConfig) error
	Put(ctx context.Context, partition uint64, key, val []byte) error
	Get(ctx context.Context, partition uint64, key []byte, consistency ReadConsistency) (val []byte, found bool, err error)
	Delete(ctx context.Context, partition uint64, key []byte) error
	KillNode(ctx context.Context, nodeID int) error
	RestartNode(ctx context.Context, nodeID int) error
	PartitionNode(nodeID int) error
	HealNetwork() error
	SetLinkDelay(delay, jitter time.Duration)
	TriggerSnapshotAndRejoin(ctx context.Context, partition uint64, laggingNodeID int) (SnapshotRejoinResult, error)
	Telemetry(ctx context.Context) (ClusterTelemetry, error)
	Close() error
}

// DriverFactory constructs a fresh, unstarted ClusterDriver instance.
type DriverFactory func() ClusterDriver

var (
	registryMu sync.RWMutex
	registry   = make(map[string]DriverFactory)
)

// ValidateDriverName ensures a driver name is safe for registry lookup and
// filesystem path construction (no path separators, "..", whitespace, or
// control characters).
func ValidateDriverName(name string) error {
	if name == "" {
		return errors.New("clusterbench: empty driver name")
	}
	if name == "." || name == ".." {
		return fmt.Errorf("clusterbench: invalid driver name %q", name)
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		ok := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.'
		if !ok {
			return fmt.Errorf("clusterbench: invalid character %q in driver name %q", c, name)
		}
	}
	if filepath.Base(name) != name || name[0] == '.' {
		return fmt.Errorf("clusterbench: unsafe driver name %q", name)
	}
	return nil
}

// RegisterDriver registers a named ClusterDriver factory. Calling
// RegisterDriver again with the same name overwrites the previous registration.
func RegisterDriver(name string, factory DriverFactory) {
	if err := ValidateDriverName(name); err != nil {
		panic(err.Error())
	}
	if factory == nil {
		panic("clusterbench: RegisterDriver called with nil factory")
	}
	registryMu.Lock()
	defer registryMu.Unlock()
	registry[name] = factory
}

// HasDriver reports whether a driver with the given name is registered.
func HasDriver(name string) bool {
	if err := ValidateDriverName(name); err != nil {
		return false
	}
	registryMu.RLock()
	_, ok := registry[name]
	registryMu.RUnlock()
	return ok
}

// NewDriver instantiates a registered ClusterDriver by name.
func NewDriver(name string) (ClusterDriver, error) {
	if err := ValidateDriverName(name); err != nil {
		return nil, err
	}
	registryMu.RLock()
	factory, ok := registry[name]
	registryMu.RUnlock()
	if !ok {
		return nil, fmt.Errorf("clusterbench: unknown driver %q (registered: %v)", name, ListDrivers())
	}
	return factory(), nil
}

// ListDrivers returns the sorted names of all registered ClusterDrivers.
func ListDrivers() []string {
	registryMu.RLock()
	defer registryMu.RUnlock()
	names := make([]string, 0, len(registry))
	for name := range registry {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

// DirSizeBytes walks root and returns the total regular file size in bytes.
// Missing paths or transient deleted files are ignored so live directories can
// be measured safely.
func DirSizeBytes(root string) int64 {
	if root == "" {
		return 0
	}
	var total int64
	_ = filepath.WalkDir(root, func(path string, d os.DirEntry, err error) error {
		if err != nil {
			return nil
		}
		if d.IsDir() {
			return nil
		}
		info, statErr := d.Info()
		if statErr != nil {
			return nil
		}
		total += info.Size()
		return nil
	})
	return total
}

// CollectProcessTelemetry fills OS- and Go-runtime-level metrics (RSS, heap,
// goroutines, open FDs, and process CPU time) on t.
func CollectProcessTelemetry(t *ClusterTelemetry) {
	if t == nil {
		return
	}
	collectProcessTelemetry(t)
}
