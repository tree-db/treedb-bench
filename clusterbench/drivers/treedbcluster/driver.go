// Package treedbcluster integrates the production github.com/tree-db/treedb-distributed
// storage, replication, and consensus engine into clusterbench as three
// first-class ClusterDrivers:
//
//   - treedb-cluster-hot: Production loglet/safekeeper (shared per-node
//     GroupWALStore + shared Engine + framed TCPTransport wrapped with
//     FaultTCPMesh) + virtuallog.PartitionHost primary + warm standbys +
//     objstore.HTTPBackend (S3Sim) or MemoryBackend.
//   - treedb-cluster-cold: Production loglet/s3cas (with AutoCompactSegments) +
//     virtuallog.PartitionHost over objstore.HTTPBackend (S3Sim) +
//     s3cas.PruneWALBefore on snapshot rejoin.
//   - treedb-cluster-selfhosted: Production Mode A (zero S3!) with shared
//     per-node GroupWALStore + shared Engine + TCPTransport wrapped with
//     FaultTCPMesh + P2PSnapshotServer/Client + virtuallog.PartitionHost
//     primary + warm standbys.
//
// Dense clusters (Partitions > 4) automatically mount all partitions onto one
// shared *treedb.DB per node via PartitionHostConfig.SharedDB with disjoint
// per-partition ApplierOpts.KeyPrefix and shared.PartitionKey namespaces (O(1)
// DB FDs regardless of partition count), while small clusters (Partitions <= 4)
// keep dedicated per-partition DB directories for whole-DBDir snapshot cuts.
package treedbcluster

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/shared"
	"github.com/tree-db/treedb-distributed/loglet/s3cas"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	DriverNameHot        = "treedb-cluster-hot"
	DriverNameCold       = "treedb-cluster-cold"
	DriverNameSelfHosted = "treedb-cluster-selfhosted"

	defaultColdBatchWindow     = 2 * time.Millisecond
	defaultColdAutoCompactSegs = 16
	defaultColdMaxCompactBytes = 8 << 20 // 8 MiB
	sharedDBPartitionThreshold = 4
	safekeeperTickInterval     = 10 * time.Millisecond
	safekeeperElectionTick     = 15
	safekeeperHeartTick        = 2
	safekeeperQuiesceTicks     = 30
)

func init() {
	clusterbench.RegisterDriver(DriverNameHot, func() clusterbench.ClusterDriver {
		return NewHot()
	})
	clusterbench.RegisterDriver(DriverNameCold, func() clusterbench.ClusterDriver {
		return NewCold()
	})
	clusterbench.RegisterDriver(DriverNameSelfHosted, func() clusterbench.ClusterDriver {
		return NewSelfHosted()
	})
}

type driverMode uint8

const (
	modeHot driverMode = iota + 1
	modeCold
	modeSelfHosted
)

type p2pSnapshotRef struct {
	nodeID int
	prefix string
	wm     replication.Watermark
}

type partState struct {
	partition  uint64
	partID     string
	snapPrefix string

	// failoverSem serializes epoch transitions, failovers, and snapshot rejoins
	// per partition while remaining context-cancellable for callers.
	failoverSem chan struct{}

	// snapExportMu serializes ModeSelfHosted P2P ExportSnapshotCut against
	// concurrent Propose calls so persisted watermark matches ExportSnapshotCut.
	snapExportMu sync.RWMutex

	mu                sync.RWMutex
	epoch             uint64
	primaryNodeID     int
	activeLoglet      virtuallog.Loglet
	epochLoglets      map[uint64]virtuallog.Loglet
	coldClaimedEpoch  uint64
	coldClaimedLoglet *s3cas.Loglet
	hosts             map[int]*virtuallog.PartitionHost
	hostDirs          map[int]string
	hostEpochs        map[int]uint64
	needFailover      bool
	localSnapETag     string
	lastSnapEpoch     uint64
	p2pSnapshots      []p2pSnapshotRef
	dirAttemptSeq     uint64
	p2pSnapCounter    uint64
}

// Driver implements ClusterDriver, CASDriver, AppendTxnDriver,
// ReplicaVerifyDriver, LeaderAwareDriver, and PauseableDriver over production
// github.com/tree-db/treedb-distributed packages. Mode-specific extensions
// (LinkMatrixDriver, S3FaultDriver) are exposed via MeshDriver, ColdDriver,
// and HotDriver so unsupported fault domains are never advertised.
type Driver struct {
	mode driverMode
	name string

	mu          sync.RWMutex
	started     bool
	closed      bool
	cfg         clusterbench.ClusterConfig
	ownDataDir  string
	batchWindow time.Duration
	useSharedDB bool

	// Hot & SelfHosted shared per-node transport mesh, GroupWALStore, and Engine.
	mesh      *FaultTCPMesh
	groupWALs map[int]*safekeeper.GroupWALStore
	engines   map[uint64]*safekeeper.Engine

	// Shared per-node *treedb.DB instances when cfg.Partitions > sharedDBPartitionThreshold.
	sharedDBs map[int]*treedb.DB

	// Hot & Cold object store.
	ownS3      *clusterbench.S3Sim
	s3Client   *clusterbench.S3Client
	objBackend objstore.Backend

	// SelfHosted P2P HTTP snapshot servers & local FSBackends per node.
	p2pBackends  map[int]*objstore.FSBackend
	p2pServers   map[int]*tcp.P2PSnapshotServer
	p2pBytesSent atomic.Int64
	p2pBytesRecv atomic.Int64

	// Cold mode node fault state.
	coldMu       sync.RWMutex
	coldKilled   map[int]bool
	coldPaused   map[int]bool
	coldIsolated map[int]bool

	parts map[uint64]*partState

	baseCtx    context.Context
	baseCancel context.CancelFunc

	standbyMu          sync.Mutex
	standbyPending     map[uint64]struct{}
	standbyRetryTimers map[uint64]*time.Timer
	standbyWakeCh      chan struct{}
	syncWG             sync.WaitGroup

	opSeq            atomic.Uint64
	closedFsyncCount atomic.Int64
}

// MeshDriver wraps *Driver for Safekeeper TCP mesh modes (treedb-cluster-selfhosted
// and embedded by HotDriver) and additionally implements LinkMatrixDriver.
// treedb-cluster-selfhosted returns *MeshDriver without S3FaultDriver (Mode A has zero S3).
type MeshDriver struct {
	*Driver
}

// ColdDriver wraps *Driver for treedb-cluster-cold (Mode C) and implements
// S3FaultDriver without LinkMatrixDriver (matching Phase 0 s3cas).
type ColdDriver struct {
	*Driver
}

// HotDriver wraps *MeshDriver for treedb-cluster-hot (Mode B) and implements
// both LinkMatrixDriver and S3FaultDriver.
type HotDriver struct {
	*MeshDriver
}

var (
	_ clusterbench.ClusterDriver       = (*Driver)(nil)
	_ clusterbench.CASDriver           = (*Driver)(nil)
	_ clusterbench.AppendTxnDriver     = (*Driver)(nil)
	_ clusterbench.ReplicaVerifyDriver = (*Driver)(nil)
	_ clusterbench.LeaderAwareDriver   = (*Driver)(nil)
	_ clusterbench.PauseableDriver     = (*Driver)(nil)

	_ clusterbench.ClusterDriver       = (*MeshDriver)(nil)
	_ clusterbench.CASDriver           = (*MeshDriver)(nil)
	_ clusterbench.AppendTxnDriver     = (*MeshDriver)(nil)
	_ clusterbench.ReplicaVerifyDriver = (*MeshDriver)(nil)
	_ clusterbench.LeaderAwareDriver   = (*MeshDriver)(nil)
	_ clusterbench.LinkMatrixDriver    = (*MeshDriver)(nil)
	_ clusterbench.PauseableDriver     = (*MeshDriver)(nil)

	_ clusterbench.ClusterDriver       = (*ColdDriver)(nil)
	_ clusterbench.CASDriver           = (*ColdDriver)(nil)
	_ clusterbench.AppendTxnDriver     = (*ColdDriver)(nil)
	_ clusterbench.ReplicaVerifyDriver = (*ColdDriver)(nil)
	_ clusterbench.LeaderAwareDriver   = (*ColdDriver)(nil)
	_ clusterbench.PauseableDriver     = (*ColdDriver)(nil)
	_ clusterbench.S3FaultDriver       = (*ColdDriver)(nil)

	_ clusterbench.ClusterDriver       = (*HotDriver)(nil)
	_ clusterbench.CASDriver           = (*HotDriver)(nil)
	_ clusterbench.AppendTxnDriver     = (*HotDriver)(nil)
	_ clusterbench.ReplicaVerifyDriver = (*HotDriver)(nil)
	_ clusterbench.LeaderAwareDriver   = (*HotDriver)(nil)
	_ clusterbench.LinkMatrixDriver    = (*HotDriver)(nil)
	_ clusterbench.PauseableDriver     = (*HotDriver)(nil)
	_ clusterbench.S3FaultDriver       = (*HotDriver)(nil)
)

// NewHot constructs an unstarted treedb-cluster-hot driver.
func NewHot() *HotDriver {
	return &HotDriver{MeshDriver: &MeshDriver{Driver: &Driver{mode: modeHot, name: DriverNameHot}}}
}

// NewCold constructs an unstarted treedb-cluster-cold driver.
func NewCold() *ColdDriver {
	return &ColdDriver{Driver: &Driver{mode: modeCold, name: DriverNameCold}}
}

// NewSelfHosted constructs an unstarted treedb-cluster-selfhosted (Mode A, no S3) driver.
func NewSelfHosted() *MeshDriver {
	return &MeshDriver{Driver: &Driver{mode: modeSelfHosted, name: DriverNameSelfHosted}}
}

// Name returns the registered ClusterDriver name.
func (d *Driver) Name() string { return d.name }

// ForegroundObjectStore reports whether foreground writes depend directly on
// object-store availability (true for treedb-cluster-cold, false for hot/selfhosted).
func (d *Driver) ForegroundObjectStore() bool {
	return d.mode == modeCold
}

// Start initializes the cluster nodes, transports, object store / P2P snapshot
// servers, Loglets, and PartitionHosts for partitions 1..cfg.Partitions.
func (d *Driver) Start(ctx context.Context, cfg clusterbench.ClusterConfig) error {
	if ctx == nil {
		ctx = context.Background()
	}
	cfg = cfg.Normalized()
	ownDataDir := ""
	if cfg.DataDir == "" {
		tmp, err := os.MkdirTemp("", d.name+"-*")
		if err != nil {
			return err
		}
		cfg.DataDir = tmp
		ownDataDir = tmp
	} else if err := os.MkdirAll(cfg.DataDir, 0o755); err != nil {
		return err
	}

	batchWin := defaultColdBatchWindow
	if raw := cfg.Extra["batch_window"]; raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed >= 0 {
			batchWin = parsed
		}
	}

	initialLeader := 1
	if raw := cfg.Extra["initial_leader"]; raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 1 && v <= cfg.Nodes {
			initialLeader = v
		}
	}

	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		if ownDataDir != "" {
			_ = os.RemoveAll(ownDataDir)
		}
		return clusterbench.ErrClosed
	}
	if d.started {
		d.mu.Unlock()
		if ownDataDir != "" {
			_ = os.RemoveAll(ownDataDir)
		}
		return fmt.Errorf("%s: already started", d.name)
	}

	d.cfg = cfg
	d.ownDataDir = ownDataDir
	d.batchWindow = batchWin
	d.useSharedDB = cfg.Partitions > sharedDBPartitionThreshold
	d.baseCtx, d.baseCancel = context.WithCancel(context.Background())
	d.parts = make(map[uint64]*partState, cfg.Partitions)

	abortStart := func(err error) error {
		d.started = true
		d.mu.Unlock()
		_ = d.Close()
		return err
	}

	openSafekeeperNodeInfra := func() error {
		mesh, err := NewFaultTCPMesh(cfg.Nodes, cfg.LinkDelay, cfg.LinkJitter)
		if err != nil {
			return err
		}
		d.mesh = mesh
		d.groupWALs = make(map[int]*safekeeper.GroupWALStore, cfg.Nodes)
		d.engines = make(map[uint64]*safekeeper.Engine, cfg.Nodes)
		workers := safekeeperEngineWorkers(cfg.Partitions)
		for id := 1; id <= cfg.Nodes; id++ {
			walDir := filepath.Join(cfg.DataDir, fmt.Sprintf("n%d", id), "groupwal")
			gw, err := safekeeper.OpenGroupWALStore(walDir, safekeeper.DiskWALOptions{
				DisableSync: !cfg.FSync,
			})
			if err != nil {
				return fmt.Errorf("%s: open node %d group wal %q: %w", d.name, id, walDir, err)
			}
			d.groupWALs[id] = gw

			eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
				LocalNodeID:  uint64(id),
				Workers:      workers,
				TickInterval: safekeeperTickInterval,
				WALStore:     gw,
				Transport:    mesh.NodeTransport(id),
			})
			if err != nil {
				return fmt.Errorf("%s: start node %d safekeeper engine: %w", d.name, id, err)
			}
			d.engines[uint64(id)] = eng
		}
		return nil
	}

	switch d.mode {
	case modeHot:
		if err := openSafekeeperNodeInfra(); err != nil {
			return abortStart(err)
		}
		if cfg.ObjStoreURL != "" {
			d.s3Client = clusterbench.NewS3Client(cfg.ObjStoreURL)
			d.objBackend = objstore.NewHTTPBackend(cfg.ObjStoreURL, d.s3Client.HTTP, nil)
		} else {
			d.objBackend = objstore.NewMemoryBackend()
		}

	case modeCold:
		objURL := cfg.ObjStoreURL
		if objURL == "" {
			s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
				PutLatency: cfg.S3PutLatency,
				GetLatency: cfg.S3GetLatency,
			})
			if err != nil {
				return abortStart(err)
			}
			d.ownS3 = s3
			objURL = s3.URL()
		}
		d.s3Client = clusterbench.NewS3Client(objURL)
		d.objBackend = objstore.NewHTTPBackend(objURL, d.s3Client.HTTP, nil)
		d.coldKilled = make(map[int]bool)
		d.coldPaused = make(map[int]bool)
		d.coldIsolated = make(map[int]bool)

	case modeSelfHosted:
		if err := openSafekeeperNodeInfra(); err != nil {
			return abortStart(err)
		}
		if !d.useSharedDB {
			d.p2pBackends = make(map[int]*objstore.FSBackend, cfg.Nodes)
			d.p2pServers = make(map[int]*tcp.P2PSnapshotServer, cfg.Nodes)
			for id := 1; id <= cfg.Nodes; id++ {
				snapDir := filepath.Join(cfg.DataDir, fmt.Sprintf("n%d", id), "p2p_snaps")
				fsBackend, err := objstore.NewFSBackend(snapDir)
				if err != nil {
					return abortStart(fmt.Errorf("%s: open node %d p2p fsbackend: %w", d.name, id, err))
				}
				srv, err := tcp.NewP2PSnapshotServer(tcp.P2PSnapshotServerConfig{
					ListenAddr:  "127.0.0.1:0",
					Backend:     fsBackend,
					AllowWrites: false,
				})
				if err != nil {
					return abortStart(fmt.Errorf("%s: start node %d p2p snapshot server: %w", d.name, id, err))
				}
				d.p2pBackends[id] = fsBackend
				d.p2pServers[id] = srv
			}
		}
	}

	if d.useSharedDB {
		d.sharedDBs = make(map[int]*treedb.DB, cfg.Nodes)
		for id := 1; id <= cfg.Nodes; id++ {
			sharedDir := filepath.Join(cfg.DataDir, fmt.Sprintf("n%d", id), "shared_db")
			if err := os.MkdirAll(sharedDir, 0o755); err != nil {
				return abortStart(fmt.Errorf("%s: mkdir node %d shared_db: %w", d.name, id, err))
			}
			opts := *d.compactDBOptions()
			opts.Dir = sharedDir
			db, err := treedb.Open(opts)
			if err != nil {
				return abortStart(fmt.Errorf("%s: open node %d shared_db %q: %w", d.name, id, sharedDir, err))
			}
			d.sharedDBs[id] = db
		}
	}

	if d.mode == modeHot || d.mode == modeSelfHosted {
		d.standbyMu.Lock()
		d.standbyPending = make(map[uint64]struct{}, cfg.Partitions)
		d.standbyRetryTimers = make(map[uint64]*time.Timer, cfg.Partitions)
		d.standbyWakeCh = make(chan struct{}, 1)
		d.standbyMu.Unlock()
	}

	d.started = true
	d.mu.Unlock()

	// Initialize partitions 1..cfg.Partitions (bounded parallelism for dense clusters
	// so Raft elections and GroupWALStore bootstrap fsyncs coalesce cleanly).
	if cfg.Partitions <= sharedDBPartitionThreshold {
		for p := uint64(1); p <= uint64(cfg.Partitions); p++ {
			ps, err := d.initPartition(ctx, p, initialLeader)
			if err != nil {
				_ = d.Close()
				return err
			}
			d.mu.Lock()
			d.parts[p] = ps
			d.mu.Unlock()
		}
	} else {
		concurrency := 16
		if cfg.Partitions < concurrency {
			concurrency = cfg.Partitions
		}
		initCtx, initCancel := context.WithCancel(ctx)
		sem := make(chan struct{}, concurrency)
		var (
			initWG  sync.WaitGroup
			errOnce sync.Once
			initErr error
		)
	initLoop:
		for p := uint64(1); p <= uint64(cfg.Partitions); p++ {
			p := p
			select {
			case sem <- struct{}{}:
			case <-initCtx.Done():
				errOnce.Do(func() { initErr = initCtx.Err() })
				break initLoop
			}
			initWG.Add(1)
			go func() {
				defer func() {
					<-sem
					initWG.Done()
				}()
				ps, err := d.initPartition(initCtx, p, initialLeader)
				if err != nil {
					errOnce.Do(func() {
						initErr = err
						initCancel()
					})
					return
				}
				d.mu.Lock()
				d.parts[p] = ps
				d.mu.Unlock()
			}()
		}
		initWG.Wait()
		initCancel()
		if initErr != nil {
			_ = d.Close()
			return initErr
		}
	}

	if d.mode == modeHot || d.mode == modeSelfHosted {
		d.syncWG.Add(1)
		go d.runStandbySyncLoop()
	}

	return nil
}

func (d *Driver) initPartition(ctx context.Context, partition uint64, initialLeader int) (*partState, error) {
	partID := fmt.Sprintf("p%d", partition)
	snapPrefix := fmt.Sprintf("%s/p%d", d.name, partition)

	ps := &partState{
		partition:     partition,
		partID:        partID,
		snapPrefix:    snapPrefix,
		failoverSem:   make(chan struct{}, 1),
		epoch:         1,
		primaryNodeID: initialLeader,
		epochLoglets:  make(map[uint64]virtuallog.Loglet),
		hosts:         make(map[int]*virtuallog.PartitionHost, d.cfg.Nodes),
		hostDirs:      make(map[int]string, d.cfg.Nodes),
		hostEpochs:    make(map[int]uint64, d.cfg.Nodes),
	}

	switch d.mode {
	case modeHot, modeSelfHosted:
		sk, err := d.openSafekeeperLoglet(ctx, ps, 1, initialLeader)
		if err != nil {
			return nil, fmt.Errorf("%s: partition %d open safekeeper loglet: %w", d.name, partition, err)
		}
		ps.activeLoglet = sk
		ps.epochLoglets[1] = sk

		// Open primary PartitionHost on initialLeader.
		var pDir string
		if !d.useSharedDB {
			pDir = d.nextHostDBDir(ps, initialLeader, 1)
		}
		pHost, err := virtuallog.OpenPartitionHost(ctx, d.hostConfig(ps, initialLeader, pDir, sk))
		if err != nil {
			_ = sk.Close()
			return nil, fmt.Errorf("%s: partition %d open primary host on node %d: %w", d.name, partition, initialLeader, err)
		}
		ps.hosts[initialLeader] = pHost
		ps.hostDirs[initialLeader] = pDir
		ps.hostEpochs[initialLeader] = 1

		// Open warm standby PartitionHosts on all other nodes 1..N (event-driven
		// sync so idle partitions keep Raft 100% quiescent).
		for id := 1; id <= d.cfg.Nodes; id++ {
			if id == initialLeader {
				continue
			}
			var rDir string
			if !d.useSharedDB {
				rDir = d.nextHostDBDir(ps, id, 1)
			}
			rHost, err := virtuallog.OpenReplicaHost(ctx, d.hostConfig(ps, id, rDir, sk), virtuallog.ReplicaOptions{
				AutoStartTailing: false,
			})
			if err != nil {
				for _, h := range ps.hosts {
					_ = h.CloseLocalOnly()
				}
				_ = sk.Close()
				return nil, fmt.Errorf("%s: partition %d open standby host on node %d: %w", d.name, partition, id, err)
			}
			ps.hosts[id] = rHost
			ps.hostDirs[id] = rDir
			ps.hostEpochs[id] = 1
		}

	case modeCold:
		s3log, err := d.openS3CASLoglet(ctx, ps, 1, initialLeader, false)
		if err != nil {
			return nil, fmt.Errorf("%s: partition %d open s3cas loglet: %w", d.name, partition, err)
		}
		ps.activeLoglet = s3log
		ps.epochLoglets[1] = s3log

		var pDir string
		if !d.useSharedDB {
			pDir = d.nextHostDBDir(ps, initialLeader, 1)
		}
		pHost, err := virtuallog.OpenPartitionHost(ctx, d.hostConfig(ps, initialLeader, pDir, s3log))
		if err != nil {
			_ = s3log.Close()
			return nil, fmt.Errorf("%s: partition %d open cold primary host on node %d: %w", d.name, partition, initialLeader, err)
		}
		ps.hosts[initialLeader] = pHost
		ps.hostDirs[initialLeader] = pDir
		ps.hostEpochs[initialLeader] = 1
	}

	return ps, nil
}

func (d *Driver) nextHostDBDir(ps *partState, nodeID int, epoch uint64) string {
	ps.mu.Lock()
	ps.dirAttemptSeq++
	seq := ps.dirAttemptSeq
	ps.mu.Unlock()
	return filepath.Join(d.cfg.DataDir, fmt.Sprintf("n%d", nodeID), "db", fmt.Sprintf("p%d-e%d-%d", ps.partition, epoch, seq))
}

func (d *Driver) compactDBOptions() *treedb.Options {
	opts := treedb.OptionsForEmbedded(treedb.ProfileNoWALFast, "")
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 256
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundCheckpointInterval = -1
	return &opts
}

func safekeeperEngineWorkers(partitions int) int {
	maxW := runtime.GOMAXPROCS(0)
	if maxW < 2 {
		maxW = 2
	}
	if maxW > 8 {
		maxW = 8
	}
	if partitions > 0 && partitions < maxW {
		return partitions
	}
	return maxW
}

func sharedApplierKeyPrefix(partition uint64) string {
	return fmt.Sprintf("__p%06d/", partition)
}

func (d *Driver) hostConfig(ps *partState, nodeID int, dbDir string, loglet virtuallog.Loglet) virtuallog.PartitionHostConfig {
	cfg := virtuallog.PartitionHostConfig{
		PartitionID:      ps.partID,
		OwnerID:          fmt.Sprintf("node-%d", nodeID),
		Loglet:           loglet,
		ApplyFuncFactory: newKVApplyFuncFactory(),
	}
	if d.useSharedDB {
		d.mu.RLock()
		sharedDB := d.sharedDBs[nodeID]
		d.mu.RUnlock()
		cfg.SharedDB = sharedDB
		cfg.ApplierOpts.KeyPrefix = sharedApplierKeyPrefix(ps.partition)
		return cfg
	}
	cfg.DBDir = dbDir
	cfg.DBOptions = d.compactDBOptions()
	if d.mode == modeSelfHosted {
		cfg.AllowNoSnapshotBackend = true
	} else {
		cfg.Backend = d.objBackend
		cfg.Prefix = ps.snapPrefix
	}
	return cfg
}

func (d *Driver) openSafekeeperLoglet(ctx context.Context, ps *partState, epoch uint64, preferredLeader int) (*safekeeper.Loglet, error) {
	nodeIDs := make([]uint64, 0, d.cfg.Nodes)
	if preferredLeader >= 1 && preferredLeader <= d.cfg.Nodes {
		nodeIDs = append(nodeIDs, uint64(preferredLeader))
	}
	for id := 1; id <= d.cfg.Nodes; id++ {
		if id == preferredLeader {
			continue
		}
		nodeIDs = append(nodeIDs, uint64(id))
	}

	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil, clusterbench.ErrClosed
	}
	mesh := d.mesh
	engines := make(map[uint64]*safekeeper.Engine, len(d.engines))
	for id, eng := range d.engines {
		engines[id] = eng
	}
	d.mu.RUnlock()
	if mesh == nil || len(engines) == 0 {
		return nil, clusterbench.ErrClosed
	}

	sk, err := safekeeper.NewClusterLoglet(safekeeper.Config{
		PartitionID:      ps.partID,
		Epoch:            epoch,
		NodeIDs:          nodeIDs,
		TickInterval:     safekeeperTickInterval,
		ElectionTick:     safekeeperElectionTick,
		HeartbeatTick:    safekeeperHeartTick,
		QuiesceIdleTicks: safekeeperQuiesceTicks,
		Engines:          engines,
	})
	if err != nil {
		return nil, err
	}

	// Preserve current killed-node fault state on the newly created epoch Loglet.
	for id := 1; id <= d.cfg.Nodes; id++ {
		if mesh.IsNodeKilled(id) {
			_ = sk.KillNode(uint64(id))
		}
	}

	waitTimeout := 5 * time.Second
	if d.useSharedDB {
		waitTimeout = 10 * time.Second
	}
	waitCtx, cancel := context.WithTimeout(ctx, waitTimeout)
	_, err = sk.WaitLeader(waitCtx)
	cancel()
	if err != nil {
		_ = sk.Close()
		return nil, fmt.Errorf("wait leader on epoch %d: %w", epoch, err)
	}
	return sk, nil
}

func (d *Driver) openS3CASLoglet(ctx context.Context, ps *partState, epoch uint64, ownerNodeID int, readOnly bool) (*s3cas.Loglet, error) {
	return s3cas.Open(ctx, s3cas.Config{
		PartitionID:              ps.partID,
		Epoch:                    epoch,
		OwnerID:                  fmt.Sprintf("node-%d-e%d", ownerNodeID, epoch),
		Prefix:                   ps.snapPrefix,
		Backend:                  d.objBackend,
		ReadOnly:                 readOnly,
		BatchWindow:              d.batchWindow,
		AutoCompactSegments:      defaultColdAutoCompactSegs,
		MaxCompactedSegmentBytes: defaultColdMaxCompactBytes,
		MaxRetries:               4,
		RetryBackoff:             5 * time.Millisecond,
	})
}

// -----------------------------------------------------------------------------
// Deterministic State Machine ApplyFunc & Command Result Codec
// -----------------------------------------------------------------------------

func newKVApplyFuncFactory() func(db *treedb.DB) replication.ApplyFunc {
	return func(db *treedb.DB) replication.ApplyFunc {
		return func(batch treedb.Batch, env replication.CommandEnvelope) ([]byte, error) {
			cmd, err := shared.DecodeCommand(env.Payload)
			if err != nil {
				return nil, err
			}
			return applyCommandToBatch(db, batch, cmd)
		}
	}
}

func applyCommandToBatch(db *treedb.DB, batch treedb.Batch, cmd shared.Command) ([]byte, error) {
	switch cmd.Op {
	case shared.CmdPut:
		val := cmd.Val
		if val == nil {
			val = []byte{}
		}
		if err := batch.Set(shared.PartitionKey(cmd.Partition, cmd.Key), val); err != nil {
			return nil, err
		}
		return nil, nil

	case shared.CmdDelete:
		if err := batch.Delete(shared.PartitionKey(cmd.Partition, cmd.Key)); err != nil {
			return nil, err
		}
		return nil, nil

	case shared.CmdCAS:
		pk := shared.PartitionKey(cmd.Partition, cmd.Key)
		curVal, curExists, err := shared.TreeDBGet(db, pk)
		if err != nil {
			return nil, err
		}
		matches := curExists == cmd.ExpectedExists && (!cmd.ExpectedExists || bytes.Equal(curVal, cmd.ExpectedVal))
		if !matches {
			return encodeCASResult(false, curExists, curVal), nil
		}
		newVal := cmd.Val
		if newVal == nil {
			newVal = []byte{}
		}
		if err := batch.Set(pk, newVal); err != nil {
			return nil, err
		}
		return encodeCASResult(true, true, newVal), nil

	case shared.CmdTxnAppend:
		out := make([]clusterbench.TxnAppendOp, len(cmd.TxnOps))
		lists := make(map[string][]int64)
		dirtyKeys := make(map[string]struct{})
		loadList := func(k string) ([]int64, error) {
			if cached, ok := lists[k]; ok {
				return cached, nil
			}
			raw, found, err := shared.TreeDBGet(db, shared.PartitionKey(cmd.Partition, []byte(k)))
			if err != nil {
				return nil, err
			}
			var vals []int64
			if found && len(raw) > 0 {
				vals = shared.DecodeInt64List(raw)
			}
			lists[k] = vals
			return vals, nil
		}
		for i, op := range cmd.TxnOps {
			cur, err := loadList(op.Key)
			if err != nil {
				return nil, err
			}
			switch op.Kind {
			case clusterbench.TxnOpRead:
				cp := make([]int64, len(cur))
				copy(cp, cur)
				out[i] = clusterbench.TxnAppendOp{
					Kind:   clusterbench.TxnOpRead,
					Key:    op.Key,
					Result: cp,
				}
			case clusterbench.TxnOpAppend:
				next := append(append([]int64(nil), cur...), op.Value)
				lists[op.Key] = next
				dirtyKeys[op.Key] = struct{}{}
				out[i] = clusterbench.TxnAppendOp{
					Kind:  clusterbench.TxnOpAppend,
					Key:   op.Key,
					Value: op.Value,
				}
			default:
				return nil, fmt.Errorf("treedbcluster: unknown TxnAppendOpKind %d", op.Kind)
			}
		}
		for k := range dirtyKeys {
			if err := batch.Set(shared.PartitionKey(cmd.Partition, []byte(k)), shared.EncodeInt64List(lists[k])); err != nil {
				return nil, err
			}
		}
		raw, err := json.Marshal(out)
		if err != nil {
			return nil, err
		}
		return raw, nil

	default:
		return nil, fmt.Errorf("treedbcluster: unknown command op %d", cmd.Op)
	}
}

func encodeCASResult(swapped, exists bool, actualVal []byte) []byte {
	buf := make([]byte, 2+len(actualVal))
	if swapped {
		buf[0] = 1
	}
	if exists {
		buf[1] = 1
	}
	copy(buf[2:], actualVal)
	return buf
}

func decodeCASResult(raw []byte) (swapped bool, actualVal []byte, actualExists bool, ok bool) {
	if len(raw) < 2 {
		return false, nil, false, false
	}
	swapped = raw[0] != 0
	actualExists = raw[1] != 0
	if actualExists {
		actualVal = append([]byte(nil), raw[2:]...)
	}
	return swapped, actualVal, actualExists, true
}

// -----------------------------------------------------------------------------
// ClusterDriver, CASDriver, AppendTxnDriver & ReplicaVerifyDriver Operations
// -----------------------------------------------------------------------------

func (d *Driver) getPartState(partition uint64) (*partState, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.started {
		return nil, clusterbench.ErrNotStarted
	}
	if d.closed {
		return nil, clusterbench.ErrClosed
	}
	ps, ok := d.parts[partition]
	if !ok {
		return nil, clusterbench.ErrInvalidPartition
	}
	return ps, nil
}

func (d *Driver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	_, err := d.executeMutation(ctx, shared.Command{
		Op:        shared.CmdPut,
		Partition: partition,
		Key:       append([]byte(nil), key...),
		Val:       append([]byte(nil), val...),
	})
	return err
}

func (d *Driver) Delete(ctx context.Context, partition uint64, key []byte) error {
	_, err := d.executeMutation(ctx, shared.Command{
		Op:        shared.CmdDelete,
		Partition: partition,
		Key:       append([]byte(nil), key...),
	})
	return err
}

func (d *Driver) CAS(ctx context.Context, partition uint64, key []byte, expectedExists bool, expectedVal, newVal []byte) (bool, []byte, bool, error) {
	resp, err := d.executeMutation(ctx, shared.Command{
		Op:             shared.CmdCAS,
		Partition:      partition,
		Key:            append([]byte(nil), key...),
		ExpectedExists: expectedExists,
		ExpectedVal:    append([]byte(nil), expectedVal...),
		Val:            append([]byte(nil), newVal...),
	})
	if err != nil {
		return false, nil, false, err
	}
	swapped, actualVal, actualExists, ok := decodeCASResult(resp)
	if !ok {
		return false, nil, false, clusterbench.ErrAmbiguousWrite
	}
	return swapped, actualVal, actualExists, nil
}

func (d *Driver) TxnAppend(ctx context.Context, partition uint64, ops []clusterbench.TxnAppendOp) ([]clusterbench.TxnAppendOp, error) {
	if err := shared.ValidateTxnAppendOps(ops); err != nil {
		return nil, err
	}
	opsCopy := make([]clusterbench.TxnAppendOp, len(ops))
	for i, op := range ops {
		op.Result = nil
		opsCopy[i] = op
	}
	resp, err := d.executeMutation(ctx, shared.Command{
		Op:        shared.CmdTxnAppend,
		Partition: partition,
		TxnOps:    opsCopy,
	})
	if err != nil {
		return nil, err
	}
	if len(resp) == 0 {
		return nil, clusterbench.ErrAmbiguousWrite
	}
	var out []clusterbench.TxnAppendOp
	if err := json.Unmarshal(resp, &out); err != nil {
		return nil, clusterbench.ErrAmbiguousWrite
	}
	return out, nil
}

func (d *Driver) executeMutation(ctx context.Context, cmd shared.Command) ([]byte, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ps, err := d.getPartState(cmd.Partition)
	if err != nil {
		return nil, err
	}
	payload := shared.EncodeCommand(cmd)
	idemKey := fmt.Sprintf("op-%d", d.opSeq.Add(1))

	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return nil, clusterbench.ErrAmbiguousWrite
		}
		primary, err := d.ensureHealthyPrimary(ctx, ps)
		if err != nil {
			if errors.Is(err, clusterbench.ErrClosed) || errors.Is(err, clusterbench.ErrNotStarted) {
				return nil, err
			}
			return nil, clusterbench.ErrAmbiguousWrite
		}

		var res virtuallog.AppendResult
		if d.mode == modeSelfHosted {
			ps.snapExportMu.RLock()
			res, err = primary.Propose(ctx, idemKey, payload, nil)
			ps.snapExportMu.RUnlock()
		} else {
			res, err = primary.Propose(ctx, idemKey, payload, nil)
		}
		if err == nil {
			if d.mode == modeHot || d.mode == modeSelfHosted {
				d.nudgeStandbySync(cmd.Partition)
			}
			return res.Response, nil
		}

		// Classify failure strictly to avoid false negatives (Jepsen :fail when
		// write may have committed): an S3CAS 412 after a lost response/retry can
		// wrap objstore.ErrPreconditionFailed even when the mutation already
		// landed in the manifest, so treat it as ErrAmbiguousWrite (:info).
		if d.mode == modeCold && errors.Is(err, objstore.ErrPreconditionFailed) {
			d.markNeedFailover(ps)
			return nil, clusterbench.ErrAmbiguousWrite
		}
		if errors.Is(err, virtuallog.ErrEpochSealed) || errors.Is(err, virtuallog.ErrReadOnlyReplica) {
			// Rejected strictly before appending to the active epoch; safe to
			// rotate/re-acquire the active primary and retry with same idemKey.
			d.markNeedFailover(ps)
			continue
		}
		if errors.Is(err, virtuallog.ErrFenced) {
			d.markNeedFailover(ps)
			return nil, clusterbench.ErrAmbiguousWrite
		}
		if errors.Is(err, virtuallog.ErrClosed) {
			d.markNeedFailover(ps)
			return nil, clusterbench.ErrAmbiguousWrite
		}
		return nil, clusterbench.ErrAmbiguousWrite
	}

	return nil, clusterbench.ErrAmbiguousWrite
}

func (d *Driver) Get(ctx context.Context, partition uint64, key []byte, consistency clusterbench.ReadConsistency) ([]byte, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ps, err := d.getPartState(partition)
	if err != nil {
		return nil, false, err
	}

	vlCons := virtuallog.ReadLinearizable
	if consistency == clusterbench.ReadEventual {
		vlCons = virtuallog.ReadEventual
	}
	pk := shared.PartitionKey(partition, key)

	for attempt := 0; attempt < 3; attempt++ {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		primary, err := d.ensureHealthyPrimary(ctx, ps)
		if err != nil {
			return nil, false, err
		}

		var (
			val   []byte
			found bool
		)
		rerr := primary.Read(ctx, virtuallog.ReadOptions{Consistency: vlCons}, func(db *treedb.DB) error {
			var gerr error
			val, found, gerr = shared.TreeDBGet(db, pk)
			return gerr
		})
		if rerr == nil {
			return val, found, nil
		}
		if errors.Is(rerr, virtuallog.ErrEpochSealed) || errors.Is(rerr, virtuallog.ErrFenced) || errors.Is(rerr, virtuallog.ErrClosed) {
			d.markNeedFailover(ps)
			continue
		}
		return nil, false, rerr
	}
	return nil, false, fmt.Errorf("%s: partition %d read failed after retries", d.name, partition)
}

// GetFromNode implements clusterbench.ReplicaVerifyDriver by reading directly
// from nodeID's local TreeDB storage for partition (no leader proxy cheat).
func (d *Driver) GetFromNode(ctx context.Context, nodeID int, partition uint64, key []byte) ([]byte, bool, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, false, err
	}
	ps, err := d.getPartState(partition)
	if err != nil {
		return nil, false, err
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return nil, false, clusterbench.ErrInvalidNode
	}
	if d.isNodeKilledOrPaused(nodeID) {
		return nil, false, fmt.Errorf("%s: node %d is stopped or paused", d.name, nodeID)
	}

	ps.mu.RLock()
	host := ps.hosts[nodeID]
	ps.mu.RUnlock()
	if host == nil {
		if d.mode == modeCold {
			return nil, false, nil
		}
		return nil, false, fmt.Errorf("%s: node %d host unavailable for partition %d", d.name, nodeID, partition)
	}

	pk := shared.PartitionKey(partition, key)
	var (
		val   []byte
		found bool
	)
	rerr := host.Read(ctx, virtuallog.ReadOptions{Consistency: virtuallog.ReadEventual}, func(db *treedb.DB) error {
		var gerr error
		val, found, gerr = shared.TreeDBGet(db, pk)
		return gerr
	})
	if rerr != nil {
		return nil, false, rerr
	}
	return val, found, nil
}

// -----------------------------------------------------------------------------
// Primary Health Check & Automatic Epoch-Fenced Failover
// -----------------------------------------------------------------------------

func (d *Driver) markNeedFailover(ps *partState) {
	ps.mu.Lock()
	ps.needFailover = true
	ps.mu.Unlock()
}

func (d *Driver) getMesh() *FaultTCPMesh {
	d.mu.RLock()
	if d.closed {
		d.mu.RUnlock()
		return nil
	}
	mesh := d.mesh
	d.mu.RUnlock()
	return mesh
}

func (d *Driver) isNodeKilledOrPaused(nodeID int) bool {
	if d.mode == modeCold {
		d.coldMu.RLock()
		res := d.coldKilled[nodeID] || d.coldPaused[nodeID]
		d.coldMu.RUnlock()
		return res
	}
	mesh := d.getMesh()
	if mesh == nil {
		return true
	}
	return mesh.IsNodeKilled(nodeID) || mesh.IsNodePaused(nodeID)
}

func (d *Driver) isNodeHealthyCold(nodeID int) bool {
	d.coldMu.RLock()
	ok := !d.coldKilled[nodeID] && !d.coldPaused[nodeID] && !d.coldIsolated[nodeID]
	d.coldMu.RUnlock()
	return ok
}

func (d *Driver) reachesMajority(nodeID int) bool {
	mesh := d.getMesh()
	if mesh == nil || mesh.IsNodeKilled(nodeID) || mesh.IsNodePaused(nodeID) {
		return false
	}
	majority := d.cfg.Nodes/2 + 1
	reachable := 0
	for id := 1; id <= d.cfg.Nodes; id++ {
		if mesh.CanBidirectionalReach(nodeID, id) {
			reachable++
		}
	}
	return reachable >= majority
}

func (d *Driver) isPrimaryHealthy(ps *partState, nodeID int, activeLoglet virtuallog.Loglet) bool {
	if nodeID < 1 || nodeID > d.cfg.Nodes || activeLoglet == nil {
		return false
	}
	if d.mode == modeCold {
		if !d.isNodeHealthyCold(nodeID) {
			return false
		}
		if we, ok := activeLoglet.(virtuallog.WriteEligibleProvider); ok && !we.IsWriteEligible() {
			return false
		}
		return true
	}
	mesh := d.getMesh()
	if mesh == nil || mesh.IsNodeKilled(nodeID) || mesh.IsNodePaused(nodeID) {
		return false
	}
	if !d.reachesMajority(nodeID) {
		return false
	}
	if sk, ok := activeLoglet.(*safekeeper.Loglet); ok {
		if lid := int(sk.LeaderID()); lid > 0 && lid <= d.cfg.Nodes {
			if !mesh.CanBidirectionalReach(nodeID, lid) {
				return false
			}
		}
	}
	return true
}

func isCompactedWALError(err error) bool {
	return errors.Is(err, virtuallog.ErrWALPruned) || errors.Is(err, safekeeper.ErrCompacted)
}

func (d *Driver) pickFailoverTarget(ps *partState, activeLoglet virtuallog.Loglet) int {
	if d.mode == modeCold {
		for id := 1; id <= d.cfg.Nodes; id++ {
			if d.isNodeHealthyCold(id) {
				return id
			}
		}
		return 0
	}

	mesh := d.getMesh()
	if mesh == nil {
		return 0
	}

	var leaderID int
	if sk, ok := activeLoglet.(*safekeeper.Loglet); ok {
		leaderID = int(sk.LeaderID())
	}
	reachesLeader := func(id int) bool {
		if leaderID == 0 {
			return true
		}
		return mesh.CanBidirectionalReach(id, leaderID)
	}

	// Within a reachability tier, prefer an open RoleFollower warm standby on
	// ps.epoch with the highest applied watermark (breaking ties by lowest node ID).
	pickBest := func(match func(int) bool) int {
		bestID := 0
		bestReady := false
		var bestEpoch uint64
		var bestIndex uint64
		for id := 1; id <= d.cfg.Nodes; id++ {
			if !match(id) {
				continue
			}
			ready := false
			var wmEpoch, wmIndex uint64
			if h := ps.hosts[id]; h != nil && h.Role() == virtuallog.RoleFollower && ps.hostEpochs[id] == ps.epoch {
				if wm, err := h.Watermark(); err == nil {
					ready = true
					wmEpoch = wm.Epoch
					wmIndex = wm.Index
				}
			}
			if bestID == 0 ||
				(ready && !bestReady) ||
				(ready && bestReady && (wmEpoch > bestEpoch || (wmEpoch == bestEpoch && wmIndex > bestIndex))) {
				bestID = id
				bestReady = ready
				bestEpoch = wmEpoch
				bestIndex = wmIndex
			}
		}
		return bestID
	}

	// Prefer: (1) unpartitioned node reaching leader + majority,
	// (2) any live node reaching leader + majority (e.g. majorities-ring pivot),
	// (3) any live node reaching majority.
	if id := pickBest(func(id int) bool {
		return !mesh.IsNodePartitioned(id) && reachesLeader(id) && d.reachesMajority(id)
	}); id != 0 {
		return id
	}
	if id := pickBest(func(id int) bool {
		return reachesLeader(id) && d.reachesMajority(id)
	}); id != 0 {
		return id
	}
	return pickBest(func(id int) bool {
		return d.reachesMajority(id)
	})
}

func (d *Driver) acquireFailoverSem(ctx context.Context, ps *partState) bool {
	select {
	case ps.failoverSem <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	case <-d.baseCtx.Done():
		return false
	}
}

func (d *Driver) ensureHealthyPrimary(ctx context.Context, ps *partState) (*virtuallog.PartitionHost, error) {
	// Fast path without taking failoverSem.
	ps.mu.RLock()
	pNode := ps.primaryNodeID
	host := ps.hosts[pNode]
	needFO := ps.needFailover
	activeLog := ps.activeLoglet
	ps.mu.RUnlock()

	if !needFO && host != nil && host.Role() == virtuallog.RolePrimary && d.isPrimaryHealthy(ps, pNode, activeLog) {
		return host, nil
	}

	if !d.acquireFailoverSem(ctx, ps) {
		if d.baseCtx.Err() != nil {
			return nil, clusterbench.ErrClosed
		}
		return nil, ctx.Err()
	}

	// Re-check under failoverSem in case a peer goroutine already failed over.
	ps.mu.RLock()
	pNode = ps.primaryNodeID
	host = ps.hosts[pNode]
	needFO = ps.needFailover
	activeLog = ps.activeLoglet
	ps.mu.RUnlock()
	if !needFO && host != nil && host.Role() == virtuallog.RolePrimary && d.isPrimaryHealthy(ps, pNode, activeLog) {
		<-ps.failoverSem
		return host, nil
	}

	// Run failover with a driver-scoped bounded context so a short caller timeout
	// cannot leave an epoch transition half-completed, while still returning
	// immediately to the caller on ctx.Done(). The failover goroutine retains
	// ownership of ps.failoverSem until it completes.
	type foOutcome struct {
		host *virtuallog.PartitionHost
		err  error
	}
	foBudget := 10 * time.Second
	if d.mode == modeCold {
		foBudget = 30 * time.Second
	}
	if dl, ok := ctx.Deadline(); ok {
		if rem := time.Until(dl); rem > foBudget {
			foBudget = rem
		}
	}

	resCh := make(chan foOutcome, 1)
	go func() {
		defer func() { <-ps.failoverSem }()
		foCtx, foCancel := context.WithTimeout(d.baseCtx, foBudget)
		defer foCancel()
		var (
			h   *virtuallog.PartitionHost
			err error
		)
		if d.mode == modeCold {
			h, err = d.failoverColdLocked(foCtx, ps)
		} else {
			h, err = d.failoverSafekeeperLocked(foCtx, ps)
		}
		resCh <- foOutcome{host: h, err: err}
	}()

	select {
	case out := <-resCh:
		return out.host, out.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// failoverSafekeeperLocked promotes a healthy standby (or cold-rebuilds one)
// to RolePrimary on epoch+1 for modeHot / modeSelfHosted. Caller holds ps.failoverSem.
func (d *Driver) failoverSafekeeperLocked(ctx context.Context, ps *partState) (*virtuallog.PartitionHost, error) {
	ps.mu.RLock()
	curEpoch := ps.epoch
	oldPrimaryID := ps.primaryNodeID
	oldLoglet := ps.activeLoglet
	targetID := d.pickFailoverTarget(ps, oldLoglet)
	var targetHost *virtuallog.PartitionHost
	var targetEpoch uint64
	if targetID != 0 {
		targetHost = ps.hosts[targetID]
		targetEpoch = ps.hostEpochs[targetID]
	}
	ps.mu.RUnlock()

	if targetID == 0 {
		return nil, fmt.Errorf("%s: partition %d has no healthy quorum node", d.name, ps.partition)
	}
	if oldLoglet == nil {
		return nil, clusterbench.ErrClosed
	}

	nextEpoch := curEpoch + 1
	var (
		nextLoglet   *safekeeper.Loglet
		promotedHost *virtuallog.PartitionHost
		promotedDir  string
	)

	// Fast path: targetID already holds a live RoleFollower warm standby host!
	if targetHost != nil && targetHost.Role() == virtuallog.RoleFollower {
		// Step standby forward through any missed sealed epochs before curEpoch.
		if targetEpoch < curEpoch {
			for e := targetEpoch + 1; e <= curEpoch; e++ {
				ps.mu.RLock()
				eLog := ps.epochLoglets[e]
				ps.mu.RUnlock()
				if eLog == nil {
					stale := targetHost
					ps.mu.Lock()
					if ps.hosts[targetID] == stale {
						ps.hosts[targetID] = nil
					}
					ps.mu.Unlock()
					_ = stale.CloseLocalOnly()
					targetHost = nil
					break
				}
				if err := targetHost.FollowEpoch(ctx, eLog); err != nil {
					stale := targetHost
					ps.mu.Lock()
					if ps.hosts[targetID] == stale {
						ps.hosts[targetID] = nil
					}
					ps.mu.Unlock()
					_ = stale.CloseLocalOnly()
					targetHost = nil
					break
				}
				ps.mu.Lock()
				ps.hostEpochs[targetID] = e
				ps.mu.Unlock()
			}
		}
	} else {
		targetHost = nil
	}

	if targetHost != nil && targetHost.Role() == virtuallog.RoleFollower {
		var opened *safekeeper.Loglet
		err := targetHost.PromoteToPrimaryWithFactory(ctx, func(openCtx context.Context) (virtuallog.Loglet, error) {
			sk, oerr := d.openSafekeeperLoglet(openCtx, ps, nextEpoch, targetID)
			if oerr != nil {
				return nil, oerr
			}
			opened = sk
			return sk, nil
		})
		if err != nil {
			if opened != nil && targetHost.VirtualLog().ActiveLoglet() != opened {
				_ = opened.Close()
			}
			if isCompactedWALError(err) {
				// Standby fell behind compacted WAL; discard the stale host and
				// fall through to snapshot-backed rebuild below.
				stale := targetHost
				ps.mu.Lock()
				if ps.hosts[targetID] == stale {
					ps.hosts[targetID] = nil
				}
				ps.mu.Unlock()
				_ = stale.CloseLocalOnly()
				targetHost = nil
			} else {
				return nil, fmt.Errorf("%s: partition %d promote standby node %d to epoch %d: %w", d.name, ps.partition, targetID, nextEpoch, err)
			}
		} else {
			nextLoglet = opened
			promotedHost = targetHost
			ps.mu.RLock()
			promotedDir = ps.hostDirs[targetID]
			ps.mu.RUnlock()
		}
	}
	if promotedHost == nil {
		// Rebuild path: targetID had no live RoleFollower (e.g. restarted, fell
		// behind compacted WAL, or old primary re-promoting). Seal oldLoglet,
		// open nextEpoch, restore snapshot / replay from baseEpoch..curEpoch,
		// and promote onto nextLoglet.
		if _, err := oldLoglet.Seal(ctx); err != nil && !errors.Is(err, virtuallog.ErrEpochSealed) {
			return nil, fmt.Errorf("%s: partition %d seal epoch %d: %w", d.name, ps.partition, curEpoch, err)
		}
		sk, err := d.openSafekeeperLoglet(ctx, ps, nextEpoch, targetID)
		if err != nil {
			return nil, fmt.Errorf("%s: partition %d open epoch %d loglet: %w", d.name, ps.partition, nextEpoch, err)
		}
		nextLoglet = sk

		rebuiltHost, rebuiltDir, err := d.rebuildAndPromoteSafekeeperHost(ctx, ps, targetID, nextLoglet)
		if err != nil {
			_ = nextLoglet.Close()
			return nil, err
		}
		promotedHost = rebuiltHost
		promotedDir = rebuiltDir
	}

	// Publish new primary & epoch atomically.
	ps.mu.Lock()
	var oldPrimaryHost *virtuallog.PartitionHost
	if oldPrimaryID != targetID {
		oldPrimaryHost = ps.hosts[oldPrimaryID]
		ps.hosts[oldPrimaryID] = nil
	} else if old := ps.hosts[targetID]; old != nil && old != promotedHost {
		oldPrimaryHost = old
	}
	ps.epoch = nextEpoch
	ps.activeLoglet = nextLoglet
	ps.epochLoglets[nextEpoch] = nextLoglet
	ps.primaryNodeID = targetID
	ps.hosts[targetID] = promotedHost
	ps.hostDirs[targetID] = promotedDir
	ps.hostEpochs[targetID] = nextEpoch
	ps.needFailover = false
	var killedIDs []int
	if mesh := d.getMesh(); mesh != nil {
		for id := 1; id <= d.cfg.Nodes; id++ {
			if mesh.IsNodeKilled(id) {
				killedIDs = append(killedIDs, id)
			}
		}
	}
	ps.mu.Unlock()

	for _, id := range killedIDs {
		_ = nextLoglet.KillNode(uint64(id))
	}

	if oldPrimaryHost != nil {
		_ = oldPrimaryHost.CloseLocalOnly()
	}

	// Best-effort advance other healthy connected standbys to nextEpoch so
	// future failovers remain instant and retired sealed loglets can be closed.
	d.advanceHealthyStandbysLocked(ctx, ps, targetID, nextEpoch, nextLoglet)
	d.gcRetiredSafekeeperLogletsLocked(ps)

	return promotedHost, nil
}

func (d *Driver) rebuildAndPromoteSafekeeperHost(
	ctx context.Context,
	ps *partState,
	targetID int,
	nextLoglet *safekeeper.Loglet,
) (*virtuallog.PartitionHost, string, error) {
	nextEpoch := nextLoglet.Epoch()
	if d.useSharedDB {
		d.mu.RLock()
		sharedDB := d.sharedDBs[targetID]
		d.mu.RUnlock()
		baseEpoch := uint64(1)
		if localWM, ok := readSharedDBWatermark(sharedDB, ps.partID, sharedApplierKeyPrefix(ps.partition)); ok && localWM.Epoch >= 1 && localWM.Epoch < nextEpoch {
			baseEpoch = localWM.Epoch
		}
		if nextEpoch == 1 {
			h, err := virtuallog.OpenPartitionHost(ctx, d.hostConfig(ps, targetID, "", nextLoglet))
			if err != nil {
				return nil, "", fmt.Errorf("%s: partition %d open rebuilt shared primary on node %d: %w", d.name, ps.partition, targetID, err)
			}
			return h, "", nil
		}
		h, err := d.openAndReplaySafekeeperHost(ctx, ps, targetID, "", baseEpoch, nextEpoch-1)
		if err != nil {
			return nil, "", err
		}
		if err := h.PromoteToPrimary(ctx, nextLoglet); err != nil {
			_ = h.CloseLocalOnly()
			return nil, "", fmt.Errorf("%s: partition %d rebuild promote epoch %d: %w", d.name, ps.partition, nextEpoch, err)
		}
		return h, "", nil
	}
	if d.mode == modeSelfHosted {
		// 1. Prefer reusing targetID's valid on-disk DB directory if it is not
		//    currently open and its persisted watermark covers any compacted WAL floor.
		ps.mu.RLock()
		existingDir := ps.hostDirs[targetID]
		hostOpen := ps.hosts[targetID] != nil
		ps.mu.RUnlock()

		if !hostOpen && existingDir != "" {
			if localWM, ok := readLocalDBWatermark(existingDir, ps.partID); ok && localWM.Epoch >= 1 && localWM.Epoch < nextEpoch {
				if h, err := d.openAndReplaySafekeeperHost(ctx, ps, targetID, existingDir, localWM.Epoch, nextEpoch-1); err == nil {
					if perr := h.PromoteToPrimary(ctx, nextLoglet); perr == nil {
						return h, existingDir, nil
					}
					_ = h.CloseLocalOnly()
				}
			}
		}

		// 2. Otherwise install the latest reachable P2P snapshot (zero S3!) into a
		//    fresh directory before replaying the retained Safekeeper WAL tail.
		freshDir := d.nextHostDBDir(ps, targetID, nextEpoch)
		snapWM, installed, snapErr := d.installBestP2PSnapshotForNode(ctx, ps, targetID, freshDir)
		if snapErr != nil {
			return nil, "", fmt.Errorf("%s: partition %d install p2p snapshot for rebuild on node %d: %w", d.name, ps.partition, targetID, snapErr)
		}

		var baseEpoch uint64
		if installed && snapWM.Epoch > 0 {
			baseEpoch = snapWM.Epoch
		} else {
			baseEpoch = 1
		}
		if nextEpoch == 1 {
			h, err := virtuallog.OpenPartitionHost(ctx, d.hostConfig(ps, targetID, freshDir, nextLoglet))
			if err != nil {
				return nil, "", fmt.Errorf("%s: partition %d open rebuilt primary on node %d: %w", d.name, ps.partition, targetID, err)
			}
			return h, freshDir, nil
		}
		if baseEpoch >= nextEpoch {
			return nil, "", fmt.Errorf("%s: partition %d cannot rebuild selfhosted primary at epoch %d: invalid base epoch %d", d.name, ps.partition, nextEpoch, baseEpoch)
		}
		ps.mu.RLock()
		hasBase := ps.epochLoglets[baseEpoch] != nil
		ps.mu.RUnlock()
		if !hasBase {
			return nil, "", fmt.Errorf("%s: partition %d cannot rebuild selfhosted primary at epoch %d: missing base loglet for epoch %d (snapshot installed=%v)", d.name, ps.partition, nextEpoch, baseEpoch, installed)
		}

		h, err := d.openAndReplaySafekeeperHost(ctx, ps, targetID, freshDir, baseEpoch, nextEpoch-1)
		if err != nil {
			return nil, "", err
		}
		if err := h.PromoteToPrimary(ctx, nextLoglet); err != nil {
			_ = h.CloseLocalOnly()
			return nil, "", fmt.Errorf("%s: partition %d rebuild promote epoch %d: %w", d.name, ps.partition, nextEpoch, err)
		}
		return h, freshDir, nil
	}

	ps.mu.RLock()
	baseEpoch := ps.lastSnapEpoch
	if baseEpoch < 1 {
		baseEpoch = 1
	}
	baseLoglet := ps.epochLoglets[baseEpoch]
	ps.mu.RUnlock()

	freshDir := d.nextHostDBDir(ps, targetID, nextEpoch)
	if nextEpoch == 1 {
		h, err := virtuallog.OpenPartitionHost(ctx, d.hostConfig(ps, targetID, freshDir, nextLoglet))
		if err != nil {
			return nil, "", fmt.Errorf("%s: partition %d open rebuilt primary on node %d: %w", d.name, ps.partition, targetID, err)
		}
		return h, freshDir, nil
	}
	if baseEpoch >= nextEpoch || baseLoglet == nil {
		return nil, "", fmt.Errorf("%s: partition %d cannot rebuild hot primary at epoch %d: missing retained base loglet for epoch %d", d.name, ps.partition, nextEpoch, baseEpoch)
	}

	h, err := d.openAndReplaySafekeeperHost(ctx, ps, targetID, freshDir, baseEpoch, nextEpoch-1)
	if err != nil {
		return nil, "", err
	}
	if err := h.PromoteToPrimary(ctx, nextLoglet); err != nil {
		_ = h.CloseLocalOnly()
		return nil, "", fmt.Errorf("%s: partition %d rebuild promote epoch %d: %w", d.name, ps.partition, nextEpoch, err)
	}
	return h, freshDir, nil
}

func (d *Driver) openAndReplaySafekeeperHost(
	ctx context.Context,
	ps *partState,
	nodeID int,
	dbDir string,
	baseEpoch uint64,
	upToEpoch uint64,
) (*virtuallog.PartitionHost, error) {
	ps.mu.RLock()
	baseLoglet := ps.epochLoglets[baseEpoch]
	ps.mu.RUnlock()
	if baseLoglet == nil {
		return nil, fmt.Errorf("%s: partition %d missing retained loglet for base epoch %d", d.name, ps.partition, baseEpoch)
	}
	h, err := virtuallog.OpenReplicaHost(ctx, d.hostConfig(ps, nodeID, dbDir, baseLoglet), virtuallog.ReplicaOptions{
		AutoStartTailing: false,
	})
	if err != nil {
		return nil, fmt.Errorf("%s: partition %d open host base epoch %d on node %d: %w", d.name, ps.partition, baseEpoch, nodeID, err)
	}
	for e := baseEpoch + 1; e <= upToEpoch; e++ {
		ps.mu.RLock()
		eLog := ps.epochLoglets[e]
		ps.mu.RUnlock()
		if eLog == nil {
			_ = h.CloseLocalOnly()
			return nil, fmt.Errorf("%s: partition %d missing retained loglet for epoch %d", d.name, ps.partition, e)
		}
		if err := h.FollowEpoch(ctx, eLog); err != nil {
			_ = h.CloseLocalOnly()
			return nil, fmt.Errorf("%s: partition %d follow epoch %d on node %d: %w", d.name, ps.partition, e, nodeID, err)
		}
	}
	return h, nil
}

func readSharedDBWatermark(db *treedb.DB, partID, keyPrefix string) (replication.Watermark, bool) {
	if db == nil {
		return replication.Watermark{}, false
	}
	applier, err := replication.NewStateApplier(db, replication.Options{
		KeyPrefix: keyPrefix,
	})
	if err != nil {
		return replication.Watermark{}, false
	}
	wm, err := applier.AppliedWatermark(partID)
	if err != nil || wm.Epoch == 0 {
		return replication.Watermark{}, false
	}
	return wm, true
}

func readLocalDBWatermark(dir, partID string) (replication.Watermark, bool) {
	if dir == "" {
		return replication.Watermark{}, false
	}
	info, err := os.Stat(dir)
	if err != nil || !info.IsDir() {
		return replication.Watermark{}, false
	}
	roDB, err := treedb.Open(treedb.Options{
		Dir:      dir,
		ReadOnly: true,
	})
	if err != nil {
		return replication.Watermark{}, false
	}
	applier, err := replication.NewStateApplier(roDB, replication.Options{})
	if err != nil {
		_ = roDB.Close()
		return replication.Watermark{}, false
	}
	wm, wmErr := applier.AppliedWatermark(partID)
	_ = roDB.Close()
	if wmErr != nil || wm.Epoch == 0 {
		return replication.Watermark{}, false
	}
	return wm, true
}

// installBestP2PSnapshotForNode installs the highest-watermark durable P2P
// snapshot reachable by targetID into dstDir via transport/tcp.P2PSnapshotClient
// (zero S3). If all recorded snapshot holders are unreachable, it exports an
// on-demand P2P snapshot from any live reachable peer holding an open host.
func (d *Driver) installBestP2PSnapshotForNode(
	ctx context.Context,
	ps *partState,
	targetID int,
	dstDir string,
) (replication.Watermark, bool, error) {
	if d.mode != modeSelfHosted {
		return replication.Watermark{}, false, nil
	}

	d.mu.RLock()
	mesh := d.mesh
	p2pServers := make(map[int]*tcp.P2PSnapshotServer, len(d.p2pServers))
	for id, srv := range d.p2pServers {
		p2pServers[id] = srv
	}
	p2pBackends := make(map[int]*objstore.FSBackend, len(d.p2pBackends))
	for id, b := range d.p2pBackends {
		p2pBackends[id] = b
	}
	nodes := d.cfg.Nodes
	d.mu.RUnlock()
	if mesh == nil {
		return replication.Watermark{}, false, clusterbench.ErrClosed
	}

	canReach := func(peerID int) bool {
		if peerID == targetID {
			return !mesh.IsNodeKilled(peerID) && !mesh.IsNodePaused(peerID)
		}
		return mesh.CanBidirectionalReach(targetID, peerID)
	}

	ps.mu.RLock()
	snaps := append([]p2pSnapshotRef(nil), ps.p2pSnapshots...)
	ps.mu.RUnlock()

	var lastErr error
	// 1. Try existing durable P2P snapshots (newest / highest watermark first).
	for i := len(snaps) - 1; i >= 0; i-- {
		snap := snaps[i]
		if !canReach(snap.nodeID) {
			continue
		}
		srv := p2pServers[snap.nodeID]
		if srv == nil {
			continue
		}
		httpClient := newP2PCountingHTTPClient(&d.p2pBytesSent, &d.p2pBytesRecv)
		p2pClient, err := tcp.NewP2PSnapshotClient(srv.URL(), httpClient)
		if err != nil {
			lastErr = err
			continue
		}
		if _, _, _, err := replication.InstallSnapshotCutWithPrefix(ctx, p2pClient, snap.prefix, dstDir, ""); err != nil {
			lastErr = err
			_ = os.RemoveAll(dstDir)
			continue
		}
		return snap.wm, true, nil
	}

	// 2. On-demand P2P snapshot export from any live reachable peer with an open
	//    PartitionHost (handles rolling crashes where the original exporter died).
	for peerID := 1; peerID <= nodes; peerID++ {
		if peerID == targetID || !canReach(peerID) {
			continue
		}
		fsBackend := p2pBackends[peerID]
		srv := p2pServers[peerID]
		if fsBackend == nil || srv == nil {
			continue
		}
		ps.mu.RLock()
		peerHost := ps.hosts[peerID]
		peerDir := ps.hostDirs[peerID]
		ps.mu.RUnlock()
		if peerHost == nil || peerDir == "" {
			continue
		}

		ps.mu.Lock()
		ps.p2pSnapCounter++
		cutPrefix := fmt.Sprintf("p%d/cut-%d", ps.partition, ps.p2pSnapCounter)
		ps.mu.Unlock()

		ps.snapExportMu.Lock()
		wm, wmErr := peerHost.Watermark()
		if wmErr != nil || wm.Index == 0 {
			ps.snapExportMu.Unlock()
			continue
		}
		_, _, expErr := replication.ExportSnapshotCut(
			ctx,
			peerHost.DB(),
			peerDir,
			fsBackend,
			cutPrefix,
			wm,
			replication.SnapshotCutOptions{
				Applier: peerHost.Applier(),
			},
		)
		ps.snapExportMu.Unlock()
		if expErr != nil {
			lastErr = expErr
			continue
		}

		ps.mu.Lock()
		if wm.Epoch > ps.lastSnapEpoch {
			ps.lastSnapEpoch = wm.Epoch
		}
		ps.p2pSnapshots = append(ps.p2pSnapshots, p2pSnapshotRef{
			nodeID: peerID,
			prefix: cutPrefix,
			wm:     wm,
		})
		ps.mu.Unlock()

		httpClient := newP2PCountingHTTPClient(&d.p2pBytesSent, &d.p2pBytesRecv)
		p2pClient, err := tcp.NewP2PSnapshotClient(srv.URL(), httpClient)
		if err != nil {
			lastErr = err
			continue
		}
		if _, _, _, err := replication.InstallSnapshotCutWithPrefix(ctx, p2pClient, cutPrefix, dstDir, ""); err != nil {
			lastErr = err
			_ = os.RemoveAll(dstDir)
			continue
		}
		return wm, true, nil
	}

	if len(snaps) > 0 && lastErr != nil {
		return replication.Watermark{}, false, lastErr
	}
	return replication.Watermark{}, false, nil
}

// reopenReplicaHostLocked recreates ps.hosts[nodeID] as a caught-up RoleFollower
// warm standby on modeHot / modeSelfHosted after KillNode -> RestartNode (or
// partition recovery). Caller MUST hold ps.failoverSem.
func (d *Driver) reopenReplicaHostLocked(ctx context.Context, ps *partState, nodeID int) error {
	if d.mode == modeCold {
		return nil
	}
	d.mu.RLock()
	closed := d.closed
	mesh := d.mesh
	d.mu.RUnlock()
	if closed || mesh == nil {
		return clusterbench.ErrClosed
	}
	if mesh.IsNodeKilled(nodeID) {
		return nil
	}

	ps.mu.RLock()
	if ps.hosts[nodeID] != nil {
		ps.mu.RUnlock()
		return nil
	}
	curEpoch := ps.epoch
	activeLoglet := ps.activeLoglet
	existingDir := ps.hostDirs[nodeID]
	lastSnapEpoch := ps.lastSnapEpoch
	ps.mu.RUnlock()
	if activeLoglet == nil {
		return clusterbench.ErrClosed
	}

	var (
		newHost   *virtuallog.PartitionHost
		chosenDir string
		openErr   error
	)

	if d.useSharedDB {
		d.mu.RLock()
		sharedDB := d.sharedDBs[nodeID]
		d.mu.RUnlock()
		baseEpoch := uint64(1)
		if localWM, ok := readSharedDBWatermark(sharedDB, ps.partID, sharedApplierKeyPrefix(ps.partition)); ok && localWM.Epoch >= 1 && localWM.Epoch <= curEpoch {
			baseEpoch = localWM.Epoch
		}
		h, err := d.openAndReplaySafekeeperHost(ctx, ps, nodeID, "", baseEpoch, curEpoch)
		if err != nil {
			openErr = err
		} else {
			newHost = h
			chosenDir = ""
		}
	} else if d.mode == modeSelfHosted {
		// 1. Try reusing nodeID's persisted local DB directory first.
		if existingDir != "" {
			if localWM, ok := readLocalDBWatermark(existingDir, ps.partID); ok && localWM.Epoch >= 1 && localWM.Epoch <= curEpoch {
				if h, err := d.openAndReplaySafekeeperHost(ctx, ps, nodeID, existingDir, localWM.Epoch, curEpoch); err == nil {
					newHost = h
					chosenDir = existingDir
				}
			}
		}
		// 2. Fall back to P2P snapshot install (or uncompacted log replay) on a fresh dir.
		if newHost == nil {
			freshDir := d.nextHostDBDir(ps, nodeID, curEpoch)
			snapWM, installed, snapErr := d.installBestP2PSnapshotForNode(ctx, ps, nodeID, freshDir)
			if snapErr != nil {
				return snapErr
			}
			baseEpoch := uint64(1)
			if installed && snapWM.Epoch > 0 {
				baseEpoch = snapWM.Epoch
			}
			if baseEpoch > curEpoch {
				return fmt.Errorf("%s: partition %d cannot reopen selfhosted host on node %d: snapshot epoch %d > current epoch %d", d.name, ps.partition, nodeID, baseEpoch, curEpoch)
			}
			h, err := d.openAndReplaySafekeeperHost(ctx, ps, nodeID, freshDir, baseEpoch, curEpoch)
			if err != nil {
				openErr = err
			} else {
				newHost = h
				chosenDir = freshDir
			}
		}
	} else {
		// modeHot: OpenReplicaHost automatically installs the latest objstore
		// snapshot cut (when present) and replays from baseEpoch..curEpoch.
		freshDir := d.nextHostDBDir(ps, nodeID, curEpoch)
		baseEpoch := lastSnapEpoch
		if baseEpoch < 1 {
			baseEpoch = 1
		}
		if baseEpoch > curEpoch {
			return fmt.Errorf("%s: partition %d cannot reopen hot host on node %d: snapshot epoch %d > current epoch %d", d.name, ps.partition, nodeID, baseEpoch, curEpoch)
		}
		h, err := d.openAndReplaySafekeeperHost(ctx, ps, nodeID, freshDir, baseEpoch, curEpoch)
		if err != nil {
			openErr = err
		} else {
			newHost = h
			chosenDir = freshDir
		}
	}
	if openErr != nil {
		return openErr
	}
	if newHost == nil {
		return fmt.Errorf("%s: partition %d failed to reopen host on node %d", d.name, ps.partition, nodeID)
	}

	// Verify the reopened replica catches up to the current committed linearizable
	// watermark before publishing it (fail closed instead of publishing a stale host).
	if !mesh.IsNodePaused(nodeID) && !mesh.IsNodeIsolated(nodeID) {
		if _, catchErr := d.catchUpReplicaForRejoin(ctx, newHost, activeLoglet); catchErr != nil {
			_ = newHost.CloseLocalOnly()
			return catchErr
		}
	}

	d.mu.RLock()
	stillClosed := d.closed
	d.mu.RUnlock()

	ps.mu.Lock()
	if stillClosed || mesh.IsNodeKilled(nodeID) || ps.hosts[nodeID] != nil {
		ps.mu.Unlock()
		_ = newHost.CloseLocalOnly()
		return nil
	}
	ps.hosts[nodeID] = newHost
	ps.hostDirs[nodeID] = chosenDir
	ps.hostEpochs[nodeID] = curEpoch
	ps.mu.Unlock()
	return nil
}

func (d *Driver) advanceHealthyStandbysLocked(ctx context.Context, ps *partState, primaryID int, curEpoch uint64, curLoglet virtuallog.Loglet) {
	mesh := d.getMesh()
	if mesh == nil {
		return
	}
	for id := 1; id <= d.cfg.Nodes; id++ {
		if id == primaryID {
			continue
		}
		if mesh.IsNodeKilled(id) || mesh.IsNodePaused(id) || !mesh.CanBidirectionalReach(primaryID, id) {
			continue
		}
		ps.mu.RLock()
		h := ps.hosts[id]
		hEpoch := ps.hostEpochs[id]
		ps.mu.RUnlock()
		if h == nil || h.Role() != virtuallog.RoleFollower {
			continue
		}
		for e := hEpoch + 1; e <= curEpoch; e++ {
			ps.mu.RLock()
			eLog := ps.epochLoglets[e]
			ps.mu.RUnlock()
			if eLog == nil {
				break
			}
			stepCtx, cancel := context.WithTimeout(ctx, 1*time.Second)
			err := h.FollowEpoch(stepCtx, eLog)
			cancel()
			if err != nil {
				break
			}
			ps.mu.Lock()
			ps.hostEpochs[id] = e
			ps.mu.Unlock()
		}
	}
}

func (d *Driver) gcRetiredSafekeeperLogletsLocked(ps *partState) {
	ps.mu.Lock()
	var minEpoch uint64 = ps.epoch
	allNodesPresent := true
	for id := 1; id <= d.cfg.Nodes; id++ {
		if ps.hosts[id] == nil {
			allNodesPresent = false
			break
		}
		if e := ps.hostEpochs[id]; e < minEpoch {
			minEpoch = e
		}
	}
	var toClose []virtuallog.Loglet
	hasRecoverableSnap := ps.lastSnapEpoch > 1 && (d.mode != modeSelfHosted || len(ps.p2pSnapshots) > 0)
	if allNodesPresent && minEpoch > 1 && hasRecoverableSnap {
		for e, l := range ps.epochLoglets {
			// Retain all epochs >= ps.lastSnapEpoch so any future snapshot-based
			// rebuild can replay from ps.lastSnapEpoch through ps.epoch without gaps.
			if e < minEpoch && e < ps.epoch && e < ps.lastSnapEpoch {
				toClose = append(toClose, l)
				delete(ps.epochLoglets, e)
			}
		}
	}
	ps.mu.Unlock()

	for _, l := range toClose {
		_ = l.Close()
	}
}

// failoverColdLocked advances partition ps to a new S3CAS epoch on a healthy
// node, preserving 100% of writes across prior sealed epochs + latest snapshot.
// Caller holds ps.failoverSem.
func (d *Driver) failoverColdLocked(ctx context.Context, ps *partState) (*virtuallog.PartitionHost, error) {
	ps.mu.RLock()
	curEpoch := ps.epoch
	oldPrimaryID := ps.primaryNodeID
	oldLoglet := ps.activeLoglet
	claimedEpoch := ps.coldClaimedEpoch
	claimedLoglet := ps.coldClaimedLoglet
	targetID := d.pickFailoverTarget(ps, oldLoglet)
	ps.mu.RUnlock()

	if targetID == 0 {
		return nil, fmt.Errorf("%s: partition %d has no healthy node", d.name, ps.partition)
	}

	// Determine the authoritative remote epoch so we always claim strictly > remote,
	// and verify any embedded PrevSealed archive is actually materialized at
	// sealed_epoch_<E>.json before advancing (synthetic S3Sim 412 faults can
	// cause PutIfAbsent to return 412 even when the archive object does not exist).
	remoteEpoch := curEpoch
	if raw, err := d.objBackend.Get(ctx, s3cas.EpochManifestKey(ps.snapPrefix)); err == nil {
		var m s3cas.EpochManifest
		if json.Unmarshal(raw, &m) == nil {
			if m.Epoch > remoteEpoch {
				remoteEpoch = m.Epoch
			}
			if m.PrevSealed != nil && m.PrevSealed.Sealed && m.PrevSealed.Epoch > 0 {
				if err := d.ensureSealedManifestPersisted(ctx, ps.snapPrefix, *m.PrevSealed); err != nil {
					return nil, fmt.Errorf("%s: partition %d heal sealed epoch %d before failover: %w", d.name, ps.partition, m.PrevSealed.Epoch, err)
				}
			}
		}
	}

	// If a prior failover attempt already claimed an epoch on S3CAS before
	// failing during replay, resume that claimed epoch instead of claiming yet
	// another epoch and compounding replay depth.
	var (
		nextEpoch  uint64
		prevEpoch  uint64
		nextLoglet *s3cas.Loglet
	)
	if claimedLoglet != nil && claimedEpoch > curEpoch && claimedEpoch >= remoteEpoch && claimedLoglet.IsWriteEligible() {
		nextEpoch = claimedEpoch
		prevEpoch = claimedEpoch - 1
		nextLoglet = claimedLoglet
	} else {
		if claimedLoglet != nil {
			ps.mu.Lock()
			if ps.coldClaimedLoglet == claimedLoglet {
				ps.coldClaimedEpoch = 0
				ps.coldClaimedLoglet = nil
			}
			ps.mu.Unlock()
			_ = claimedLoglet.Close()
		}
		nextEpoch = remoteEpoch + 1
		prevEpoch = remoteEpoch

		// Open writable nextEpoch S3CAS Loglet. This atomically updates
		// epoch_manifest.json via PutIfMatch and archives the superseded epoch into
		// sealed_epoch_<prev>.json (fencing any previous owner immediately!).
		var err error
		nextLoglet, err = d.openS3CASLoglet(ctx, ps, nextEpoch, targetID, false)
		if err != nil {
			return nil, fmt.Errorf("%s: partition %d claim cold epoch %d: %w", d.name, ps.partition, nextEpoch, err)
		}
		ps.mu.Lock()
		ps.coldClaimedEpoch = nextEpoch
		ps.coldClaimedLoglet = nextLoglet
		ps.mu.Unlock()
	}

	// Verify sealed_epoch_<prevEpoch>.json actually landed (heal from
	// epoch_manifest.json's PrevSealed if a synthetic S3Sim 412 tricked PutIfAbsent).
	if prevEpoch > 0 {
		sealedKey := s3cas.SealedEpochManifestKey(ps.snapPrefix, prevEpoch)
		if _, statErr := d.objBackend.Stat(ctx, sealedKey); errors.Is(statErr, objstore.ErrNotFound) {
			if raw, gerr := d.objBackend.Get(ctx, s3cas.EpochManifestKey(ps.snapPrefix)); gerr == nil {
				var cur s3cas.EpochManifest
				if json.Unmarshal(raw, &cur) == nil && cur.PrevSealed != nil && cur.PrevSealed.Epoch == prevEpoch && cur.PrevSealed.Sealed {
					if herr := d.ensureSealedManifestPersisted(ctx, ps.snapPrefix, *cur.PrevSealed); herr != nil {
						return nil, fmt.Errorf("%s: partition %d persist sealed epoch %d: %w", d.name, ps.partition, prevEpoch, herr)
					}
				}
			}
		}
	}

	// Detect snapshot base epoch so we restore snapshot + replay all sealed epochs
	// from baseEpoch..nextEpoch-1 without losing any uncompacted writes.
	baseEpoch := uint64(1)
	if d.useSharedDB {
		d.mu.RLock()
		sharedDB := d.sharedDBs[targetID]
		d.mu.RUnlock()
		if localWM, ok := readSharedDBWatermark(sharedDB, ps.partID, sharedApplierKeyPrefix(ps.partition)); ok && localWM.Epoch >= 1 && localWM.Epoch < nextEpoch {
			baseEpoch = localWM.Epoch
		}
	} else {
		manifestKey := path.Join(ps.snapPrefix, objstore.DefaultManifestFileName)
		if raw, gerr := d.objBackend.Get(ctx, manifestKey); gerr == nil {
			var sm objstore.SnapshotManifest
			if json.Unmarshal(raw, &sm) == nil && sm.ConsensusEpoch > 0 {
				baseEpoch = sm.ConsensusEpoch
			}
		}
	}

	var freshDir string
	if !d.useSharedDB {
		freshDir = d.nextHostDBDir(ps, targetID, nextEpoch)
	}
	var newHost *virtuallog.PartitionHost
	if baseEpoch < nextEpoch {
		baseArch, aerr := openArchivedS3CASLoglet(ctx, d.objBackend, ps.snapPrefix, ps.partID, baseEpoch)
		if aerr != nil {
			return nil, fmt.Errorf("%s: partition %d open archived base epoch %d: %w", d.name, ps.partition, baseEpoch, aerr)
		}
		h, herr := virtuallog.OpenReplicaHost(ctx, d.hostConfig(ps, targetID, freshDir, baseArch), virtuallog.ReplicaOptions{
			AutoStartTailing: false,
		})
		if herr != nil {
			_ = baseArch.Close()
			return nil, fmt.Errorf("%s: partition %d open cold base host epoch %d: %w", d.name, ps.partition, baseEpoch, herr)
		}
		archClosers := []virtuallog.Loglet{baseArch}
		closeArches := func() {
			for _, a := range archClosers {
				_ = a.Close()
			}
		}
		for e := baseEpoch + 1; e < nextEpoch; e++ {
			arch, aerr := openArchivedS3CASLoglet(ctx, d.objBackend, ps.snapPrefix, ps.partID, e)
			if aerr != nil {
				_ = h.CloseLocalOnly()
				closeArches()
				return nil, fmt.Errorf("%s: partition %d open archived epoch %d: %w", d.name, ps.partition, e, aerr)
			}
			archClosers = append(archClosers, arch)
			if ferr := h.FollowEpoch(ctx, arch); ferr != nil {
				_ = h.CloseLocalOnly()
				closeArches()
				return nil, fmt.Errorf("%s: partition %d follow archived epoch %d: %w", d.name, ps.partition, e, ferr)
			}
		}
		if perr := h.PromoteToPrimary(ctx, nextLoglet); perr != nil {
			_ = h.CloseLocalOnly()
			closeArches()
			return nil, fmt.Errorf("%s: partition %d promote cold host to epoch %d: %w", d.name, ps.partition, nextEpoch, perr)
		}
		closeArches()
		newHost = h
	} else {
		h, herr := virtuallog.OpenPartitionHost(ctx, d.hostConfig(ps, targetID, freshDir, nextLoglet))
		if herr != nil {
			return nil, fmt.Errorf("%s: partition %d open cold primary epoch %d: %w", d.name, ps.partition, nextEpoch, herr)
		}
		newHost = h
	}

	ps.mu.Lock()
	oldHost := ps.hosts[oldPrimaryID]
	if oldPrimaryID != targetID {
		ps.hosts[oldPrimaryID] = nil
	}
	prevTargetHost := ps.hosts[targetID]
	ps.epoch = nextEpoch
	ps.activeLoglet = nextLoglet
	ps.epochLoglets[nextEpoch] = nextLoglet
	ps.coldClaimedEpoch = 0
	ps.coldClaimedLoglet = nil
	ps.primaryNodeID = targetID
	ps.hosts[targetID] = newHost
	ps.hostDirs[targetID] = freshDir
	ps.hostEpochs[targetID] = nextEpoch
	ps.needFailover = false
	ps.mu.Unlock()

	if oldHost != nil {
		_ = oldHost.CloseLocalOnly()
	}
	if prevTargetHost != nil && prevTargetHost != oldHost {
		_ = prevTargetHost.CloseLocalOnly()
	}
	if oldLoglet != nil && oldLoglet != nextLoglet {
		_ = oldLoglet.Close()
	}
	return newHost, nil
}

func (d *Driver) ensureSealedManifestPersisted(ctx context.Context, prefix string, archived s3cas.EpochManifest) error {
	sealedKey := s3cas.SealedEpochManifestKey(prefix, archived.Epoch)
	if _, err := d.objBackend.Stat(ctx, sealedKey); err == nil {
		return nil
	} else if !errors.Is(err, objstore.ErrNotFound) {
		return err
	}
	enc, err := json.Marshal(archived)
	if err != nil {
		return err
	}
	var lastErr error
	for attempt := 0; attempt < 6; attempt++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err := d.objBackend.Put(ctx, sealedKey, enc, "application/json"); err == nil {
			return nil
		} else {
			lastErr = err
		}
		if _, serr := d.objBackend.Stat(ctx, sealedKey); serr == nil {
			return nil
		}
		if err := clusterbench.SleepContext(ctx, 10*time.Millisecond); err != nil {
			return err
		}
	}
	return lastErr
}

// -----------------------------------------------------------------------------
// Event-Driven Standby Sync Worker (Zero Polling on Idle Partitions)
// -----------------------------------------------------------------------------

func (d *Driver) nudgeStandbySync(partition uint64) {
	d.standbyMu.Lock()
	if d.standbyPending == nil || d.standbyWakeCh == nil {
		d.standbyMu.Unlock()
		return
	}
	d.standbyPending[partition] = struct{}{}
	wakeCh := d.standbyWakeCh
	d.standbyMu.Unlock()

	select {
	case wakeCh <- struct{}{}:
	default:
	}
}

func (d *Driver) runStandbySyncLoop() {
	defer d.syncWG.Done()
	for {
		select {
		case <-d.baseCtx.Done():
			return
		case <-d.standbyWakeCh:
			for {
				if d.baseCtx.Err() != nil {
					return
				}
				d.standbyMu.Lock()
				if len(d.standbyPending) == 0 {
					d.standbyMu.Unlock()
					break
				}
				dirty := make([]uint64, 0, len(d.standbyPending))
				for p := range d.standbyPending {
					dirty = append(dirty, p)
					delete(d.standbyPending, p)
				}
				d.standbyMu.Unlock()

				for _, p := range dirty {
					if d.baseCtx.Err() != nil {
						return
					}
					d.syncHealthyStandbysForPartition(p)
				}
			}
		}
	}
}

func (d *Driver) scheduleStandbyRetry(partition uint64, delay time.Duration) {
	if d.baseCtx == nil || d.baseCtx.Err() != nil {
		return
	}
	d.standbyMu.Lock()
	if d.standbyPending == nil || d.standbyWakeCh == nil {
		d.standbyMu.Unlock()
		return
	}
	if d.standbyRetryTimers == nil {
		d.standbyRetryTimers = make(map[uint64]*time.Timer)
	}
	if _, exists := d.standbyRetryTimers[partition]; exists {
		d.standbyMu.Unlock()
		return
	}
	var t *time.Timer
	t = time.AfterFunc(delay, func() {
		d.standbyMu.Lock()
		if d.standbyRetryTimers[partition] == t {
			delete(d.standbyRetryTimers, partition)
		}
		d.standbyMu.Unlock()
		if d.baseCtx.Err() == nil {
			d.nudgeStandbySync(partition)
		}
	})
	d.standbyRetryTimers[partition] = t
	d.standbyMu.Unlock()
}

func (d *Driver) syncHealthyStandbysForPartition(partition uint64) {
	d.mu.RLock()
	if !d.started || d.closed || d.mesh == nil {
		d.mu.RUnlock()
		return
	}
	mesh := d.mesh
	ps := d.parts[partition]
	nodes := d.cfg.Nodes
	d.mu.RUnlock()
	if ps == nil {
		return
	}
	ps.mu.RLock()
	primaryID := ps.primaryNodeID
	curEpoch := ps.epoch
	type target struct {
		id   int
		host *virtuallog.PartitionHost
	}
	var targets []target
	var missingIDs []int
	var laggingEpochIDs []int
	for id := 1; id <= nodes; id++ {
		if id == primaryID {
			continue
		}
		h := ps.hosts[id]
		if h == nil {
			if !mesh.IsNodeKilled(id) && !mesh.IsNodePaused(id) && mesh.CanBidirectionalReach(primaryID, id) {
				missingIDs = append(missingIDs, id)
			}
			continue
		}
		if !mesh.CanBidirectionalReach(primaryID, id) {
			continue
		}
		if h.Role() == virtuallog.RoleFollower {
			if ps.hostEpochs[id] < curEpoch {
				laggingEpochIDs = append(laggingEpochIDs, id)
				continue
			}
			targets = append(targets, target{id: id, host: h})
		}
	}
	ps.mu.RUnlock()

	needRetry := false
	if len(missingIDs) > 0 || len(laggingEpochIDs) > 0 {
		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case ps.failoverSem <- struct{}{}:
			timer.Stop()
			for _, id := range missingIDs {
				if d.baseCtx.Err() != nil {
					break
				}
				rctx, rcancel := context.WithTimeout(d.baseCtx, 2*time.Second)
				if err := d.reopenReplicaHostLocked(rctx, ps, id); err != nil {
					needRetry = true
				}
				rcancel()
			}
			for _, id := range laggingEpochIDs {
				if d.baseCtx.Err() != nil {
					break
				}
				rctx, rcancel := context.WithTimeout(d.baseCtx, 2*time.Second)
				if err := d.catchUpStandbyEpochLocked(rctx, ps, id); err != nil {
					needRetry = true
				}
				rcancel()
			}
			<-ps.failoverSem
		case <-timer.C:
			// Failover/rejoin currently owns failoverSem; schedule a delayed retry
			// so recovered standbys advance once the transition finishes without spinning.
			needRetry = true
		case <-d.baseCtx.Done():
			timer.Stop()
			return
		}
	}

	var prunedTargets []target
	for _, t := range targets {
		if d.baseCtx.Err() != nil {
			return
		}
		if !mesh.CanBidirectionalReach(primaryID, t.id) {
			continue
		}
		sctx, cancel := context.WithTimeout(d.baseCtx, 500*time.Millisecond)
		_, serr := t.host.SyncOnce(sctx)
		cancel()
		if serr == nil {
			continue
		}
		if isCompactedWALError(serr) {
			prunedTargets = append(prunedTargets, t)
		} else if !errors.Is(serr, virtuallog.ErrClosed) && !errors.Is(serr, context.Canceled) && d.baseCtx.Err() == nil {
			needRetry = true
		}
	}

	if len(prunedTargets) > 0 && d.baseCtx.Err() == nil {
		timer := time.NewTimer(150 * time.Millisecond)
		select {
		case ps.failoverSem <- struct{}{}:
			timer.Stop()
			for _, pt := range prunedTargets {
				if d.baseCtx.Err() != nil {
					break
				}
				ps.mu.Lock()
				var stale *virtuallog.PartitionHost
				if ps.hosts[pt.id] == pt.host {
					stale = pt.host
					ps.hosts[pt.id] = nil
				}
				ps.mu.Unlock()
				if stale != nil {
					_ = stale.CloseLocalOnly()
				}
				rctx, rcancel := context.WithTimeout(d.baseCtx, 4*time.Second)
				if err := d.reopenReplicaHostLocked(rctx, ps, pt.id); err != nil {
					needRetry = true
				}
				rcancel()
			}
			<-ps.failoverSem
		case <-timer.C:
			needRetry = true
		case <-d.baseCtx.Done():
			timer.Stop()
			return
		}
	}

	if needRetry && d.baseCtx.Err() == nil {
		d.scheduleStandbyRetry(partition, 150*time.Millisecond)
	}
}

// catchUpStandbyEpochLocked advances an existing RoleFollower host whose
// hostEpochs[nodeID] < ps.epoch across all missed sealed epochs (falling back
// to reopenReplicaHostLocked if any intervening epoch was compacted/unavailable).
// Caller MUST hold ps.failoverSem.
func (d *Driver) catchUpStandbyEpochLocked(ctx context.Context, ps *partState, nodeID int) error {
	if d.mode == modeCold {
		return nil
	}
	d.mu.RLock()
	closed := d.closed
	mesh := d.mesh
	d.mu.RUnlock()
	if closed || mesh == nil || mesh.IsNodeKilled(nodeID) || mesh.IsNodePaused(nodeID) {
		return nil
	}

	ps.mu.RLock()
	h := ps.hosts[nodeID]
	hEpoch := ps.hostEpochs[nodeID]
	curEpoch := ps.epoch
	ps.mu.RUnlock()
	if h == nil {
		return d.reopenReplicaHostLocked(ctx, ps, nodeID)
	}
	if h.Role() != virtuallog.RoleFollower {
		return nil
	}

	reopen := false
	for e := hEpoch + 1; e <= curEpoch; e++ {
		ps.mu.RLock()
		eLog := ps.epochLoglets[e]
		ps.mu.RUnlock()
		if eLog == nil {
			reopen = true
			break
		}
		if err := h.FollowEpoch(ctx, eLog); err != nil {
			reopen = true
			break
		}
		ps.mu.Lock()
		if ps.hosts[nodeID] == h {
			ps.hostEpochs[nodeID] = e
		}
		ps.mu.Unlock()
	}
	if reopen {
		ps.mu.Lock()
		if ps.hosts[nodeID] == h {
			ps.hosts[nodeID] = nil
		}
		ps.mu.Unlock()
		_ = h.CloseLocalOnly()
		return d.reopenReplicaHostLocked(ctx, ps, nodeID)
	}
	_, err := h.SyncOnce(ctx)
	return err
}

// -----------------------------------------------------------------------------
// Fault Injection, Nemesis Extensions & Leader Discovery
// -----------------------------------------------------------------------------

func (d *Driver) KillNode(ctx context.Context, nodeID int) error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return clusterbench.ErrInvalidNode
	}
	parts := d.snapshotPartsLocked()
	mesh := d.mesh
	d.mu.RUnlock()

	if d.mode == modeCold {
		d.coldMu.Lock()
		d.coldKilled[nodeID] = true
		d.coldMu.Unlock()
		for _, ps := range parts {
			ps.mu.Lock()
			old := ps.hosts[nodeID]
			ps.hosts[nodeID] = nil
			if ps.primaryNodeID == nodeID {
				ps.needFailover = true
			}
			ps.mu.Unlock()
			if old != nil {
				_ = old.CloseLocalOnly()
			}
		}
		return nil
	}

	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.SeverNode(nodeID)
	for _, ps := range parts {
		ps.mu.Lock()
		old := ps.hosts[nodeID]
		ps.hosts[nodeID] = nil
		if ps.primaryNodeID == nodeID {
			ps.needFailover = true
		}
		loglets := make([]*safekeeper.Loglet, 0, len(ps.epochLoglets))
		for _, l := range ps.epochLoglets {
			if sk, ok := l.(*safekeeper.Loglet); ok {
				loglets = append(loglets, sk)
			}
		}
		activeSK, _ := ps.activeLoglet.(*safekeeper.Loglet)
		ps.mu.Unlock()

		for _, sk := range loglets {
			_ = sk.KillNode(uint64(nodeID))
		}
		if old != nil {
			_ = old.CloseLocalOnly()
		}
		if activeSK != nil {
			activeSK.WakeAll()
		}
	}
	return nil
}

func (d *Driver) RestartNode(ctx context.Context, nodeID int) error {
	if ctx == nil {
		ctx = context.Background()
	}
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return clusterbench.ErrInvalidNode
	}
	parts := d.snapshotPartsLocked()
	mesh := d.mesh
	d.mu.RUnlock()

	if d.mode == modeCold {
		d.coldMu.Lock()
		delete(d.coldKilled, nodeID)
		delete(d.coldPaused, nodeID)
		d.coldMu.Unlock()
		return nil
	}

	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.ReviveNode(nodeID)
	for _, ps := range parts {
		if !d.acquireFailoverSem(ctx, ps) {
			if d.baseCtx.Err() != nil {
				return clusterbench.ErrClosed
			}
			return ctx.Err()
		}
		d.restartSafekeeperMembersForPart(nodeID, ps)
		if d.reachesMajority(nodeID) {
			// Reopen nodeID (propagating recovery error when quorum is reachable)
			// and opportunistically catch up any previously deferred peers.
			var (
				reopenTarget bool
				otherPeers   []int
			)
			ps.mu.RLock()
			if ps.hosts[nodeID] == nil {
				reopenTarget = true
			}
			for id := 1; id <= d.cfg.Nodes; id++ {
				if id != nodeID && ps.hosts[id] == nil && !mesh.IsNodeKilled(id) && !mesh.IsNodePaused(id) && d.reachesMajority(id) {
					otherPeers = append(otherPeers, id)
				}
			}
			ps.mu.RUnlock()

			if reopenTarget {
				rctx, rcancel := context.WithTimeout(ctx, 4*time.Second)
				err := d.reopenReplicaHostLocked(rctx, ps, nodeID)
				rcancel()
				if err != nil {
					<-ps.failoverSem
					return fmt.Errorf("%s: partition %d restart recover node %d: %w", d.name, ps.partition, nodeID, err)
				}
			}
			for _, id := range otherPeers {
				rctx, rcancel := context.WithTimeout(ctx, 4*time.Second)
				if err := d.reopenReplicaHostLocked(rctx, ps, id); err != nil {
					d.scheduleStandbyRetry(ps.partition, 150*time.Millisecond)
				}
				rcancel()
			}
		}
		<-ps.failoverSem
	}
	return nil
}

func (d *Driver) restartSafekeeperMembersForPart(nodeID int, ps *partState) {
	ps.mu.RLock()
	loglets := make([]*safekeeper.Loglet, 0, len(ps.epochLoglets))
	for _, l := range ps.epochLoglets {
		if sk, ok := l.(*safekeeper.Loglet); ok {
			loglets = append(loglets, sk)
		}
	}
	ps.mu.RUnlock()
	for _, sk := range loglets {
		_ = sk.RestartNode(uint64(nodeID))
		sk.WakeAll()
	}
}

// reviveSafekeeperForRejoin revives nodeID's transport and Safekeeper members
// without acquiring ANY other partition's failoverSem (preventing cross-partition
// deadlocks under concurrent TriggerSnapshotAndRejoin calls). Any nil replica
// hosts on other partitions are reopened asynchronously by the standby worker.
func (d *Driver) reviveSafekeeperForRejoin(nodeID int, heldPS *partState) error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	parts := d.snapshotPartsLocked()
	mesh := d.mesh
	d.mu.RUnlock()

	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.ReviveNode(nodeID)
	d.restartSafekeeperMembersForPart(nodeID, heldPS)
	for _, ps := range parts {
		if ps == heldPS {
			continue
		}
		d.restartSafekeeperMembersForPart(nodeID, ps)
		d.nudgeStandbySync(ps.partition)
	}
	return nil
}

func (d *Driver) PartitionNode(nodeID int) error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return clusterbench.ErrInvalidNode
	}
	mesh := d.mesh
	d.mu.RUnlock()

	if d.mode == modeCold {
		d.coldMu.Lock()
		d.coldIsolated[nodeID] = true
		d.coldMu.Unlock()
		return nil
	}
	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.PartitionNode(nodeID)
	return nil
}

func (d *Driver) HealNetwork() error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	parts := d.snapshotPartsLocked()
	mesh := d.mesh
	d.mu.RUnlock()

	if d.mode == modeCold {
		d.coldMu.Lock()
		clear(d.coldIsolated)
		clear(d.coldPaused)
		d.coldMu.Unlock()
		return nil
	}

	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.HealAll()
	for _, ps := range parts {
		ps.mu.RLock()
		activeSK, _ := ps.activeLoglet.(*safekeeper.Loglet)
		ps.mu.RUnlock()
		if activeSK != nil {
			activeSK.WakeAll()
		}
		d.nudgeStandbySync(ps.partition)
	}
	return nil
}

func (d *Driver) SetLinkDelay(delay, jitter time.Duration) {
	if mesh := d.getMesh(); mesh != nil {
		mesh.SetLinkDelay(delay, jitter)
	}
}

func (m *MeshDriver) BlockLink(from, to int) error {
	m.mu.RLock()
	if !m.started || m.closed {
		m.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	mesh := m.mesh
	m.mu.RUnlock()
	if mesh != nil {
		mesh.BlockLink(from, to)
	}
	return nil
}

func (m *MeshDriver) SetPartitionGroups(groups [][]int) error {
	m.mu.RLock()
	if !m.started || m.closed {
		m.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	mesh := m.mesh
	m.mu.RUnlock()
	if mesh != nil {
		mesh.SetPartitionGroups(groups)
	}
	return nil
}

func (m *MeshDriver) SetMajoritiesRing() error {
	m.mu.RLock()
	if !m.started || m.closed {
		m.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	nodes := m.cfg.Nodes
	mesh := m.mesh
	m.mu.RUnlock()
	if mesh != nil {
		ids := make([]int, nodes)
		for i := 0; i < nodes; i++ {
			ids[i] = i + 1
		}
		mesh.SetMajoritiesRing(ids)
	}
	return nil
}

func (d *Driver) PauseNode(nodeID int) error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return clusterbench.ErrInvalidNode
	}
	mesh := d.mesh
	d.mu.RUnlock()

	if d.mode == modeCold {
		d.coldMu.Lock()
		d.coldPaused[nodeID] = true
		d.coldMu.Unlock()
		return nil
	}
	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.PauseNode(nodeID)
	return nil
}

func (d *Driver) ResumeNode(nodeID int) error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return clusterbench.ErrInvalidNode
	}
	parts := d.snapshotPartsLocked()
	mesh := d.mesh
	d.mu.RUnlock()

	if d.mode == modeCold {
		d.coldMu.Lock()
		delete(d.coldPaused, nodeID)
		d.coldMu.Unlock()
		return nil
	}
	if mesh == nil {
		return clusterbench.ErrClosed
	}
	mesh.ResumeNode(nodeID)
	for _, ps := range parts {
		ps.mu.RLock()
		activeSK, _ := ps.activeLoglet.(*safekeeper.Loglet)
		ps.mu.RUnlock()
		if activeSK != nil {
			activeSK.WakeAll()
		}
		d.nudgeStandbySync(ps.partition)
	}
	return nil
}

func (d *Driver) setS3Fault(cfg clusterbench.S3FaultConfig) error {
	d.mu.RLock()
	ownS3 := d.ownS3
	objURL := strings.TrimSpace(d.cfg.ObjStoreURL)
	d.mu.RUnlock()
	if d.mode == modeSelfHosted || (ownS3 == nil && objURL == "") {
		return fmt.Errorf("%w: driver %s has no S3 simulator configured", errors.ErrUnsupported, d.name)
	}
	if ownS3 != nil {
		ownS3.SetFaultInjection(cfg)
	}
	return nil
}

func (d *Driver) clearS3Fault() error {
	d.mu.RLock()
	ownS3 := d.ownS3
	d.mu.RUnlock()
	if ownS3 != nil {
		ownS3.ClearFaults()
	}
	return nil
}

func (c *ColdDriver) SetS3Fault(cfg clusterbench.S3FaultConfig) error {
	return c.Driver.setS3Fault(cfg)
}

func (c *ColdDriver) ClearS3Fault() error {
	return c.Driver.clearS3Fault()
}

func (h *HotDriver) SetS3Fault(cfg clusterbench.S3FaultConfig) error {
	return h.Driver.setS3Fault(cfg)
}

func (h *HotDriver) ClearS3Fault() error {
	return h.Driver.clearS3Fault()
}

func (d *Driver) LeaderNode(partition uint64) (int, bool) {
	ps, err := d.getPartState(partition)
	if err != nil {
		return 0, false
	}
	ps.mu.RLock()
	defer ps.mu.RUnlock()
	if d.mode == modeCold {
		if ps.primaryNodeID >= 1 && ps.primaryNodeID <= d.cfg.Nodes && d.isNodeHealthyCold(ps.primaryNodeID) {
			return ps.primaryNodeID, true
		}
		return 0, false
	}
	if sk, ok := ps.activeLoglet.(*safekeeper.Loglet); ok {
		if lid := int(sk.LeaderID()); lid >= 1 && lid <= d.cfg.Nodes {
			return lid, true
		}
	}
	return 0, false
}

// -----------------------------------------------------------------------------
// TriggerSnapshotAndRejoin (Object Store for Hot/Cold, P2P HTTP for SelfHosted)
// -----------------------------------------------------------------------------

func (d *Driver) TriggerSnapshotAndRejoin(ctx context.Context, partition uint64, laggingNodeID int) (clusterbench.SnapshotRejoinResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	ps, err := d.getPartState(partition)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	if laggingNodeID < 1 || laggingNodeID > d.cfg.Nodes {
		return clusterbench.SnapshotRejoinResult{}, clusterbench.ErrInvalidNode
	}
	if d.useSharedDB {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%w: %s: whole-DB snapshot rejoin requires dedicated per-partition DBs (partitions <= %d)",
			errors.ErrUnsupported, d.name, sharedDBPartitionThreshold)
	}

	// Ensure a healthy primary exists BEFORE acquiring failoverSem (avoid deadlock).
	primary, err := d.ensureHealthyPrimary(ctx, ps)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	if !d.acquireFailoverSem(ctx, ps) {
		if d.baseCtx.Err() != nil {
			return clusterbench.SnapshotRejoinResult{}, clusterbench.ErrClosed
		}
		return clusterbench.SnapshotRejoinResult{}, ctx.Err()
	}
	defer func() { <-ps.failoverSem }()

	// Re-read current primary & loglet under failoverSem.
	ps.mu.RLock()
	primaryID := ps.primaryNodeID
	if h := ps.hosts[primaryID]; h != nil && h.Role() == virtuallog.RolePrimary {
		primary = h
	}
	primaryDir := ps.hostDirs[primaryID]
	activeLoglet := ps.activeLoglet
	curEpoch := ps.epoch
	ps.mu.RUnlock()

	start := time.Now()
	wireStart := d.totalWireBytes()

	switch d.mode {
	case modeHot:
		return d.rejoinHotLocked(ctx, ps, primary, primaryID, activeLoglet, curEpoch, laggingNodeID, start, wireStart)
	case modeCold:
		return d.rejoinColdLocked(ctx, ps, primary, primaryID, activeLoglet, curEpoch, laggingNodeID, start, wireStart)
	case modeSelfHosted:
		return d.rejoinSelfHostedLocked(ctx, ps, primary, primaryID, primaryDir, activeLoglet, curEpoch, laggingNodeID, start, wireStart)
	default:
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: unsupported mode", d.name)
	}
}

func (d *Driver) rejoinHotLocked(
	ctx context.Context,
	ps *partState,
	primary *virtuallog.PartitionHost,
	primaryID int,
	activeLoglet virtuallog.Loglet,
	curEpoch uint64,
	laggingNodeID int,
	start time.Time,
	wireStart int64,
) (clusterbench.SnapshotRejoinResult, error) {
	wm, err := primary.Watermark()
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: read primary watermark: %w", d.name, err)
	}

	var (
		snapID    string
		snapBytes int64
		snapWM    replication.Watermark
	)
	if wm.Index > 0 {
		manifest, _, err := primary.CheckpointCut(ctx)
		if err != nil {
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: checkpoint cut: %w", d.name, err)
		}
		snapID = manifest.SnapshotID
		snapBytes = snapshotManifestBytes(manifest)
		snapWM = replication.Watermark{
			PartitionID: ps.partID,
			Epoch:       manifest.ConsensusEpoch,
			Term:        manifest.ConsensusTerm,
			Index:       manifest.ConsensusIndex,
		}
		ps.mu.Lock()
		ps.lastSnapEpoch = snapWM.Epoch
		ps.mu.Unlock()

		if sk, ok := activeLoglet.(*safekeeper.Loglet); ok && snapWM.Epoch == sk.Epoch() && snapWM.Index > 0 {
			_ = sk.CompactBefore(ctx, snapWM.Index)
		}
	}

	if err := d.HealNetwork(); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	if err := d.reviveSafekeeperForRejoin(laggingNodeID, ps); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	if sk, ok := activeLoglet.(*safekeeper.Loglet); ok {
		sk.WakeAll()
	}

	// Hydrate laggingNodeID from the S3 snapshot.
	freshDir := d.nextHostDBDir(ps, laggingNodeID, curEpoch)
	newReplica, err := openReplicaForRejoin(ctx, d.hostConfig(ps, laggingNodeID, freshDir, activeLoglet))
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: hydrate lagging node %d from snapshot: %w", d.name, laggingNodeID, err)
	}

	// Ensure lagging replica catches up to current linearizable committed watermark.
	postWM, err := d.catchUpReplicaForRejoin(ctx, newReplica, activeLoglet)
	if err != nil {
		_ = newReplica.CloseLocalOnly()
		return clusterbench.SnapshotRejoinResult{}, err
	}
	var replayEntries uint64
	if postWM.Epoch == snapWM.Epoch && postWM.Index > snapWM.Index {
		replayEntries = postWM.Index - snapWM.Index
	}

	if laggingNodeID != primaryID {
		ps.mu.Lock()
		oldHost := ps.hosts[laggingNodeID]
		ps.hosts[laggingNodeID] = newReplica
		ps.hostDirs[laggingNodeID] = freshDir
		ps.hostEpochs[laggingNodeID] = curEpoch
		ps.mu.Unlock()
		if oldHost != nil {
			_ = oldHost.CloseLocalOnly()
		}
	} else {
		_ = newReplica.CloseLocalOnly()
	}

	return clusterbench.SnapshotRejoinResult{
		Partition:     ps.partition,
		LaggingNodeID: laggingNodeID,
		SnapshotID:    snapID,
		SnapshotBytes: snapBytes,
		WireBytes:     d.totalWireBytes() - wireStart,
		ReplayEntries: replayEntries,
		Duration:      time.Since(start),
	}, nil
}

func (d *Driver) rejoinColdLocked(
	ctx context.Context,
	ps *partState,
	primary *virtuallog.PartitionHost,
	primaryID int,
	activeLoglet virtuallog.Loglet,
	curEpoch uint64,
	laggingNodeID int,
	start time.Time,
	wireStart int64,
) (clusterbench.SnapshotRejoinResult, error) {
	wm, err := primary.Watermark()
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: read primary watermark: %w", d.name, err)
	}

	var (
		snapID    string
		snapBytes int64
		snapWM    replication.Watermark
	)
	if wm.Index > 0 {
		manifest, _, err := primary.CheckpointCut(ctx)
		if err != nil {
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: checkpoint cut: %w", d.name, err)
		}
		snapID = manifest.SnapshotID
		snapBytes = snapshotManifestBytes(manifest)
		snapWM = replication.Watermark{
			PartitionID: ps.partID,
			Epoch:       manifest.ConsensusEpoch,
			Term:        manifest.ConsensusTerm,
			Index:       manifest.ConsensusIndex,
		}
		ps.mu.Lock()
		ps.lastSnapEpoch = snapWM.Epoch
		ps.mu.Unlock()

		// Prune S3CAS WAL segments durably covered by the snapshot cut!
		if _, perr := s3cas.PruneWALBefore(ctx, d.objBackend, ps.snapPrefix, snapWM); perr != nil {
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: prune s3cas wal: %w", d.name, perr)
		}
		if s3log, ok := activeLoglet.(*s3cas.Loglet); ok {
			s3log.NotifySnapshotCut(snapWM.Index)
			s3log.NotePrunedBefore(snapWM)
		}
	}

	if err := d.HealNetwork(); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	if err := d.RestartNode(ctx, laggingNodeID); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	// Cold-mount laggingNodeID from the published snapshot.
	freshDir := d.nextHostDBDir(ps, laggingNodeID, curEpoch)
	newReplica, err := openReplicaForRejoin(ctx, d.hostConfig(ps, laggingNodeID, freshDir, activeLoglet))
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: cold-mount lagging node %d: %w", d.name, laggingNodeID, err)
	}
	postWM, err := d.catchUpReplicaForRejoin(ctx, newReplica, activeLoglet)
	if err != nil {
		_ = newReplica.CloseLocalOnly()
		return clusterbench.SnapshotRejoinResult{}, err
	}
	var replayEntries uint64
	if postWM.Epoch == snapWM.Epoch && postWM.Index > snapWM.Index {
		replayEntries = postWM.Index - snapWM.Index
	}

	if laggingNodeID != primaryID {
		ps.mu.Lock()
		oldHost := ps.hosts[laggingNodeID]
		ps.hosts[laggingNodeID] = newReplica
		ps.hostDirs[laggingNodeID] = freshDir
		ps.hostEpochs[laggingNodeID] = curEpoch
		ps.mu.Unlock()
		if oldHost != nil {
			_ = oldHost.CloseLocalOnly()
		}
	} else {
		_ = newReplica.CloseLocalOnly()
	}

	return clusterbench.SnapshotRejoinResult{
		Partition:     ps.partition,
		LaggingNodeID: laggingNodeID,
		SnapshotID:    snapID,
		SnapshotBytes: snapBytes,
		WireBytes:     d.totalWireBytes() - wireStart,
		ReplayEntries: replayEntries,
		Duration:      time.Since(start),
	}, nil
}

// The mount wrappers embed the concrete loglets so the mounted replica keeps
// their optional capabilities, including linearizable watermarks.
type rejoinMountSafekeeper struct {
	*safekeeper.Loglet
	mounting *bool
}

func (l *rejoinMountSafekeeper) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if *l.mounting {
		return nil, ctx.Err()
	}
	return l.Loglet.ReadRange(ctx, fromIndex, limit)
}

type rejoinMountS3CAS struct {
	*s3cas.Loglet
	mounting *bool
}

func (l *rejoinMountS3CAS) ReadRange(ctx context.Context, fromIndex uint64, limit int) ([]virtuallog.Record, error) {
	if *l.mounting {
		return nil, ctx.Err()
	}
	return l.Loglet.ReadRange(ctx, fromIndex, limit)
}

// OpenReplicaHost normally drains the live tail during mount even with
// automatic tailing disabled. Rejoin mounts the snapshot first and then uses
// catchUpReplicaForRejoin to replay through one committed watermark.
func openReplicaForRejoin(ctx context.Context, cfg virtuallog.PartitionHostConfig) (*virtuallog.PartitionHost, error) {
	mounting := true
	switch loglet := cfg.Loglet.(type) {
	case *safekeeper.Loglet:
		cfg.Loglet = &rejoinMountSafekeeper{Loglet: loglet, mounting: &mounting}
	case *s3cas.Loglet:
		cfg.Loglet = &rejoinMountS3CAS{Loglet: loglet, mounting: &mounting}
	default:
		return nil, fmt.Errorf("rejoin replica: unsupported Loglet %T", loglet)
	}
	host, err := virtuallog.OpenReplicaHost(ctx, cfg, virtuallog.ReplicaOptions{AutoStartTailing: false})
	// The host is still private and has no background tailer. Restore live
	// reads before passing the host to the caller for bounded replay.
	mounting = false
	return host, err
}

func (d *Driver) rejoinSelfHostedLocked(
	ctx context.Context,
	ps *partState,
	primary *virtuallog.PartitionHost,
	primaryID int,
	primaryDir string,
	activeLoglet virtuallog.Loglet,
	curEpoch uint64,
	laggingNodeID int,
	start time.Time,
	wireStart int64,
) (clusterbench.SnapshotRejoinResult, error) {
	d.mu.RLock()
	fsBackend := d.p2pBackends[primaryID]
	p2pSrv := d.p2pServers[primaryID]
	d.mu.RUnlock()
	if fsBackend == nil || p2pSrv == nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: p2p snapshot server unavailable on node %d", d.name, primaryID)
	}

	ps.mu.Lock()
	ps.p2pSnapCounter++
	p2pSnapPrefix := fmt.Sprintf("p%d/cut-%d", ps.partition, ps.p2pSnapCounter)
	ps.mu.Unlock()

	// Export consensus-watermarked snapshot cut directly onto primary's local
	// FSBackend (zero S3!), serialized briefly against Propose via snapExportMu
	// so persisted watermark matches ExportSnapshotCut cleanly.
	var (
		manifest  *objstore.SnapshotManifest
		snapID    string
		snapBytes int64
		snapWM    replication.Watermark
	)
	ps.snapExportMu.Lock()
	wm, wmErr := primary.Watermark()
	if wmErr != nil {
		ps.snapExportMu.Unlock()
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: read primary watermark: %w", d.name, wmErr)
	}
	if wm.Index > 0 {
		var expErr error
		manifest, _, expErr = replication.ExportSnapshotCut(
			ctx,
			primary.DB(),
			primaryDir,
			fsBackend,
			p2pSnapPrefix,
			wm,
			replication.SnapshotCutOptions{
				Applier: primary.Applier(),
			},
		)
		ps.snapExportMu.Unlock()
		if expErr != nil {
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: p2p export snapshot cut: %w", d.name, expErr)
		}
		snapID = manifest.SnapshotID
		snapBytes = snapshotManifestBytes(manifest)
		snapWM = wm

		ps.mu.Lock()
		ps.lastSnapEpoch = snapWM.Epoch
		ps.p2pSnapshots = append(ps.p2pSnapshots, p2pSnapshotRef{
			nodeID: primaryID,
			prefix: p2pSnapPrefix,
			wm:     snapWM,
		})
		ps.mu.Unlock()

		if sk, ok := activeLoglet.(*safekeeper.Loglet); ok && snapWM.Epoch == sk.Epoch() && snapWM.Index > 0 {
			_ = sk.CompactBefore(ctx, snapWM.Index)
		}
	} else {
		ps.snapExportMu.Unlock()
	}

	if err := d.HealNetwork(); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	if err := d.reviveSafekeeperForRejoin(laggingNodeID, ps); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	if sk, ok := activeLoglet.(*safekeeper.Loglet); ok {
		sk.WakeAll()
	}

	freshDir := d.nextHostDBDir(ps, laggingNodeID, curEpoch)
	if wm.Index > 0 {
		httpClient := newP2PCountingHTTPClient(&d.p2pBytesSent, &d.p2pBytesRecv)
		p2pClient, err := tcp.NewP2PSnapshotClient(p2pSrv.URL(), httpClient)
		if err != nil {
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: create p2p snapshot client: %w", d.name, err)
		}
		if _, _, _, err := replication.InstallSnapshotCutWithPrefix(ctx, p2pClient, p2pSnapPrefix, freshDir, ""); err != nil {
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: p2p install snapshot cut on node %d: %w", d.name, laggingNodeID, err)
		}
	}

	newReplica, err := openReplicaForRejoin(ctx, d.hostConfig(ps, laggingNodeID, freshDir, activeLoglet))
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("%s: open p2p-restored replica on node %d: %w", d.name, laggingNodeID, err)
	}
	postWM, err := d.catchUpReplicaForRejoin(ctx, newReplica, activeLoglet)
	if err != nil {
		_ = newReplica.CloseLocalOnly()
		return clusterbench.SnapshotRejoinResult{}, err
	}
	var replayEntries uint64
	if postWM.Epoch == snapWM.Epoch && postWM.Index > snapWM.Index {
		replayEntries = postWM.Index - snapWM.Index
	}

	if laggingNodeID != primaryID {
		ps.mu.Lock()
		oldHost := ps.hosts[laggingNodeID]
		ps.hosts[laggingNodeID] = newReplica
		ps.hostDirs[laggingNodeID] = freshDir
		ps.hostEpochs[laggingNodeID] = curEpoch
		ps.mu.Unlock()
		if oldHost != nil {
			_ = oldHost.CloseLocalOnly()
		}
	} else {
		_ = newReplica.CloseLocalOnly()
	}

	return clusterbench.SnapshotRejoinResult{
		Partition:     ps.partition,
		LaggingNodeID: laggingNodeID,
		SnapshotID:    snapID,
		SnapshotBytes: snapBytes,
		WireBytes:     d.totalWireBytes() - wireStart,
		ReplayEntries: replayEntries,
		Duration:      time.Since(start),
	}, nil
}

func (d *Driver) catchUpReplicaForRejoin(
	ctx context.Context,
	replica *virtuallog.PartitionHost,
	activeLoglet virtuallog.Loglet,
) (replication.Watermark, error) {
	lwr, ok := activeLoglet.(virtuallog.LinearizableWatermarkReader)
	if !ok {
		return replication.Watermark{}, fmt.Errorf("%s: active loglet does not implement LinearizableWatermarkReader", d.name)
	}
	targetWM, err := lwr.LinearizableWatermark(ctx)
	if err != nil {
		return replication.Watermark{}, fmt.Errorf("%s: read committed watermark for rejoin catch-up: %w", d.name, err)
	}
	if targetWM.Index > 0 {
		if err := replica.Read(ctx, virtuallog.ReadOptions{
			Consistency: virtuallog.ReadSession,
			MinEpoch:    targetWM.Epoch,
			MinIndex:    targetWM.Index,
		}, func(*treedb.DB) error { return nil }); err != nil {
			return replication.Watermark{}, fmt.Errorf("%s: catch up replica to epoch %d index %d: %w", d.name, targetWM.Epoch, targetWM.Index, err)
		}
	}
	postWM, err := replica.Watermark()
	if err != nil {
		return replication.Watermark{}, fmt.Errorf("%s: read post-rejoin replica watermark: %w", d.name, err)
	}
	return postWM, nil
}

func snapshotManifestBytes(m *objstore.SnapshotManifest) int64 {
	if m == nil {
		return 0
	}
	total := m.MetaBytes
	for _, seg := range m.RemoteSegments {
		total += seg.Bytes
	}
	for _, col := range m.RemoteColumnAssets {
		total += col.Bytes
	}
	return total
}

func (d *Driver) totalWireBytes() int64 {
	d.mu.RLock()
	mesh := d.mesh
	ownS3 := d.ownS3
	s3Client := d.s3Client
	d.mu.RUnlock()

	var total int64
	if mesh != nil {
		total += mesh.WireBytesSent() + mesh.WireBytesRecv()
	}
	total += d.p2pBytesSent.Load() + d.p2pBytesRecv.Load()
	if ownS3 != nil {
		s := ownS3.Stats()
		total += s.BytesWritten + s.BytesRead
	} else if s3Client != nil {
		s := s3Client.Stats()
		total += s.BytesSent + s.BytesRecv
	}
	return total
}

// -----------------------------------------------------------------------------
// Telemetry & Lifecycle Cleanup
// -----------------------------------------------------------------------------

func (d *Driver) Telemetry(ctx context.Context) (clusterbench.ClusterTelemetry, error) {
	var t clusterbench.ClusterTelemetry
	clusterbench.CollectProcessTelemetry(&t)

	d.mu.RLock()
	dataDir := d.cfg.DataDir
	nodes := d.cfg.Nodes
	totalParts := d.cfg.Partitions
	useSharedDB := d.useSharedDB
	ownS3 := d.ownS3
	s3Client := d.s3Client
	mesh := d.mesh
	groupWALs := make([]*safekeeper.GroupWALStore, 0, len(d.groupWALs))
	for _, gw := range d.groupWALs {
		groupWALs = append(groupWALs, gw)
	}
	parts := d.snapshotPartsLocked()
	d.mu.RUnlock()

	t.DiskBytes = clusterbench.DirSizeBytes(dataDir)
	if len(groupWALs) > 0 {
		var totalFsyncs int64
		for _, gw := range groupWALs {
			if gw != nil {
				totalFsyncs += gw.FsyncCount()
			}
		}
		t.FSyncCount = totalFsyncs
	} else {
		t.FSyncCount = d.closedFsyncCount.Load()
	}

	switch d.mode {
	case modeHot:
		if useSharedDB {
			t.StorageLayout = "shared-prefixed-treedb+groupwal"
		} else {
			t.StorageLayout = "dedicated-per-partition-treedb+groupwal"
		}
		if mesh != nil {
			t.WireBytesSent = mesh.WireBytesSent()
			t.WireBytesRecv = mesh.WireBytesRecv()
		}
		if s3Client != nil {
			s := s3Client.Stats()
			t.S3PutCount = s.PutCount
			t.S3GetCount = s.GetCount
			t.S3RangeCount = s.RangeCount
			t.S3Conflict412Count = s.Conflict412Count
			t.S3BytesWritten = s.BytesSent
			t.S3BytesRead = s.BytesRecv
			t.WireBytesSent += s.BytesSent
			t.WireBytesRecv += s.BytesRecv
		}
		for _, ps := range parts {
			ps.mu.RLock()
			sk, _ := ps.activeLoglet.(*safekeeper.Loglet)
			ps.mu.RUnlock()
			if sk != nil {
				q := sk.QuiescentNodes()
				live := len(sk.LiveNodeIDs())
				t.QuiescentGroups += q
				if live > q {
					t.ActiveGroups += live - q
				}
			}
		}

	case modeSelfHosted:
		if useSharedDB {
			t.StorageLayout = "shared-prefixed-treedb+groupwal"
		} else {
			t.StorageLayout = "dedicated-per-partition-treedb+groupwal"
		}
		if mesh != nil {
			t.WireBytesSent = mesh.WireBytesSent()
			t.WireBytesRecv = mesh.WireBytesRecv()
		}
		t.WireBytesSent += d.p2pBytesSent.Load()
		t.WireBytesRecv += d.p2pBytesRecv.Load()
		for _, ps := range parts {
			ps.mu.RLock()
			sk, _ := ps.activeLoglet.(*safekeeper.Loglet)
			ps.mu.RUnlock()
			if sk != nil {
				q := sk.QuiescentNodes()
				live := len(sk.LiveNodeIDs())
				t.QuiescentGroups += q
				if live > q {
					t.ActiveGroups += live - q
				}
			}
		}

	case modeCold:
		if useSharedDB {
			t.StorageLayout = "shared-prefixed-treedb+s3cas"
		} else {
			t.StorageLayout = "dedicated-per-partition-treedb+s3cas"
		}
		active := 0
		for _, ps := range parts {
			ps.mu.RLock()
			if ps.hosts[ps.primaryNodeID] != nil {
				active++
			}
			ps.mu.RUnlock()
		}
		t.ActiveGroups = active
		if totalParts > active {
			t.QuiescentGroups = totalParts - active
		}
		if ownS3 != nil {
			s := ownS3.Stats()
			t.S3PutCount = s.PutCount
			t.S3GetCount = s.GetCount
			t.S3RangeCount = s.RangeCount
			t.S3Conflict412Count = s.Conflict412Count
			t.S3BytesWritten = s.BytesWritten
			t.S3BytesRead = s.BytesRead
			t.WireBytesSent = s.BytesWritten
			t.WireBytesRecv = s.BytesRead
		} else if s3Client != nil {
			s := s3Client.Stats()
			t.S3PutCount = s.PutCount
			t.S3GetCount = s.GetCount
			t.S3RangeCount = s.RangeCount
			t.S3Conflict412Count = s.Conflict412Count
			t.S3BytesWritten = s.BytesSent
			t.S3BytesRead = s.BytesRecv
			t.WireBytesSent = s.BytesSent
			t.WireBytesRecv = s.BytesRecv
		}
		_ = nodes
	}

	return t, nil
}

func (d *Driver) snapshotPartsLocked() []*partState {
	out := make([]*partState, 0, len(d.parts))
	for _, ps := range d.parts {
		out = append(out, ps)
	}
	return out
}

func (d *Driver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	cancel := d.baseCancel
	parts := d.snapshotPartsLocked()
	clear(d.parts)
	engines := make([]*safekeeper.Engine, 0, len(d.engines))
	for _, eng := range d.engines {
		if eng != nil {
			engines = append(engines, eng)
		}
	}
	clear(d.engines)
	groupWALs := make([]*safekeeper.GroupWALStore, 0, len(d.groupWALs))
	var preCloseFsyncs int64
	for _, gw := range d.groupWALs {
		if gw != nil {
			preCloseFsyncs += gw.FsyncCount()
			groupWALs = append(groupWALs, gw)
		}
	}
	d.closedFsyncCount.Store(preCloseFsyncs)
	clear(d.groupWALs)
	sharedDBs := make([]*treedb.DB, 0, len(d.sharedDBs))
	for _, sdb := range d.sharedDBs {
		if sdb != nil {
			sharedDBs = append(sharedDBs, sdb)
		}
	}
	clear(d.sharedDBs)
	ownS3 := d.ownS3
	d.ownS3 = nil
	p2pSrvs := make([]*tcp.P2PSnapshotServer, 0, len(d.p2pServers))
	for _, srv := range d.p2pServers {
		p2pSrvs = append(p2pSrvs, srv)
	}
	clear(d.p2pServers)
	ownDir := d.ownDataDir
	d.ownDataDir = ""
	d.mu.Unlock()

	if cancel != nil {
		cancel()
	}
	d.syncWG.Wait()

	// Drain any in-flight per-partition failover before closing hosts and loglets.
	for _, ps := range parts {
		ps.failoverSem <- struct{}{}
		ps.mu.Lock()
		hosts := make([]*virtuallog.PartitionHost, 0, len(ps.hosts))
		for id, h := range ps.hosts {
			if h != nil {
				hosts = append(hosts, h)
			}
			delete(ps.hosts, id)
		}
		loglets := make([]virtuallog.Loglet, 0, len(ps.epochLoglets)+1)
		for e, l := range ps.epochLoglets {
			if l != nil {
				loglets = append(loglets, l)
			}
			delete(ps.epochLoglets, e)
		}
		if ps.coldClaimedLoglet != nil {
			loglets = append(loglets, ps.coldClaimedLoglet)
			ps.coldClaimedLoglet = nil
			ps.coldClaimedEpoch = 0
		}
		ps.activeLoglet = nil
		ps.mu.Unlock()
		<-ps.failoverSem

		for _, h := range hosts {
			_ = h.CloseLocalOnly()
		}
		for _, l := range loglets {
			_ = l.Close()
		}
	}

	d.standbyMu.Lock()
	for p, t := range d.standbyRetryTimers {
		t.Stop()
		delete(d.standbyRetryTimers, p)
	}
	d.standbyMu.Unlock()

	for _, eng := range engines {
		_ = eng.Close()
	}
	var postCloseFsyncs int64
	for _, gw := range groupWALs {
		_ = gw.Close()
		postCloseFsyncs += gw.FsyncCount()
	}
	if len(groupWALs) > 0 {
		d.closedFsyncCount.Store(postCloseFsyncs)
	}
	for _, sdb := range sharedDBs {
		_ = sdb.Close()
	}

	d.mu.RLock()
	mesh := d.mesh
	d.mu.RUnlock()

	shutCtx, shutCancel := context.WithTimeout(context.Background(), 2*time.Second)
	for _, srv := range p2pSrvs {
		_ = srv.Close(shutCtx)
	}
	shutCancel()

	if mesh != nil {
		_ = mesh.Close()
	}
	d.mu.Lock()
	d.mesh = nil
	d.mu.Unlock()
	if ownS3 != nil {
		_ = ownS3.Close()
	}
	if ownDir != "" {
		_ = os.RemoveAll(ownDir)
	}
	return nil
}
