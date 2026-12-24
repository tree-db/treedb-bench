// Package safekeeper implements a Neon/Delos-style disaggregated consensus and
// storage driver:
//   - N Safekeeper log nodes run go.etcd.io/raft/v3 (raft.RawNode) over
//     FaultyNetwork + shared GroupWAL persisting ONLY compact WAL frames
//     (zero TreeDB indexing or compaction on Safekeeper log nodes!).
//   - 1 Active TreeDB Owner node indexes mutations locally and publishes
//     immutable treedb.dev/objstore snapshots to S3Sim.
//   - On owner failure (KillNode / partition), a Standby Owner promotes,
//     hydrates from the latest S3Sim objstore snapshot, and replays the exact
//     Safekeeper WAL tail for zero-loss linearizable failover.
package safekeeper

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	treedb "treedb.dev"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/shared"
)

const DriverName = "safekeeper"

func init() {
	clusterbench.RegisterDriver(DriverName, func() clusterbench.ClusterDriver {
		return New()
	})
}

var (
	errNotLeader   = errors.New("safekeeper: log node is not leader")
	errNodeStopped = errors.New("safekeeper: node stopped")
)

const (
	raftTickInterval     = 10 * time.Millisecond
	electionTick         = 20
	heartbeatTick        = 4
	followerQuiesceTicks = 25
	leaderQuiesceTicks   = 40
	maxWorkersPerNode    = 16
	tailReadPageBytes    = 16 << 20
	remoteTailChunkBytes = 2 << 20 // <= 2 MiB per FaultyNetwork WAL tail response chunk
	// Cap individual Raft proposals safely below FaultyNetwork's 64 MiB frame
	// limit (and shared.MaxWALRecordPayloadBytes) so a single replicated
	// MsgApp + WAL entry can never exceed transport or WAL framing limits.
	maxSKProposalPayloadBytes = 32 << 20
	// Split coalesced outbound peer message batches below FaultyNetwork's
	// 64 MiB transport frame ceiling with 1 MiB framing headroom.
	maxPeerBatchFrameBytes = clusterbench.MaxTransportFrameBytes - (1 << 20)

	// Multiplexed FaultyNetwork payload tag byte for Safekeeper nodes.
	skWireTypeRaftBatch byte = 1
	skWireTypeTailReq   byte = 2
	skWireTypeTailResp  byte = 3
)

// Driver implements clusterbench.ClusterDriver, CASDriver, and AppendTxnDriver
// using a disaggregated Safekeeper quorum log + single active TreeDB owner.
type Driver struct {
	mu          sync.RWMutex
	started     bool
	closed      bool
	cfg         clusterbench.ClusterConfig
	ownDataDir  string
	net         *clusterbench.FaultyNetwork
	ownS3       *clusterbench.S3Sim
	s3Client    *clusterbench.S3Client
	objStoreURL string
	logNodes    map[int]*skNode
	peers       []raft.Peer
	rejoinSem   []chan struct{}
	reqSeq      atomic.Uint64

	ownerMu     sync.Mutex
	ownerClosed bool
	owner       *ownerInstance

	// Optional test hooks for deterministic paginated remote tail testing.
	remoteTailMaxBytes uint32
	onRemoteTailPage   func(page int, nextAfterLSN uint64)
}

type ownerPartState struct {
	mu          sync.Mutex
	hydrating   atomic.Bool
	appliedLSN  uint64
	snapPrefix  string
	propResults map[uint64]shared.CommandResult
}

type ownerInstance struct {
	nodeID      int
	dir         string
	snapWorkDir string
	closeMu     sync.RWMutex
	closed      bool
	db          *treedb.DB
	parts       []*ownerPartState
}

func (o *ownerInstance) part(partition uint64) *ownerPartState {
	return o.parts[int(partition-1)]
}

func (o *ownerInstance) close() {
	o.closeMu.Lock()
	defer o.closeMu.Unlock()
	if o.closed {
		return
	}
	o.closed = true
	_ = o.db.Close()
}

// New constructs an unstarted safekeeper ClusterDriver.
func New() *Driver {
	return &Driver{}
}

func (d *Driver) Name() string { return DriverName }

func (d *Driver) Start(ctx context.Context, cfg clusterbench.ClusterConfig) error {
	cfg = cfg.Normalized()
	ownDataDir := ""
	if cfg.DataDir == "" {
		tmp, err := os.MkdirTemp("", "safekeeper-*")
		if err != nil {
			return err
		}
		cfg.DataDir = tmp
		ownDataDir = tmp
	}

	d.mu.Lock()
	if d.started {
		d.mu.Unlock()
		if ownDataDir != "" {
			_ = os.RemoveAll(ownDataDir)
		}
		return errors.New("safekeeper: already started")
	}

	objURL := cfg.ObjStoreURL
	if objURL == "" {
		s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
			PutLatency: cfg.S3PutLatency,
			GetLatency: cfg.S3GetLatency,
		})
		if err != nil {
			d.mu.Unlock()
			if ownDataDir != "" {
				_ = os.RemoveAll(ownDataDir)
			}
			return err
		}
		d.ownS3 = s3
		objURL = s3.URL()
	}

	d.cfg = cfg
	d.ownDataDir = ownDataDir
	d.objStoreURL = objURL
	d.s3Client = clusterbench.NewS3Client(objURL)
	d.net = clusterbench.NewFaultyNetwork(cfg.LinkDelay, cfg.LinkJitter)
	d.logNodes = make(map[int]*skNode, cfg.Nodes)
	d.peers = make([]raft.Peer, cfg.Nodes)
	for i := 0; i < cfg.Nodes; i++ {
		d.peers[i] = raft.Peer{ID: uint64(i + 1)}
	}
	d.rejoinSem = make([]chan struct{}, cfg.Partitions)
	for i := range d.rejoinSem {
		d.rejoinSem[i] = make(chan struct{}, 1)
	}
	d.started = true
	d.mu.Unlock()

	initialLeader := 1
	if raw := cfg.Extra["initial_leader"]; raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 1 && v <= cfg.Nodes {
			initialLeader = v
		}
	}

	// Start N WAL-only Safekeeper log nodes (ZERO TreeDB instances on log nodes).
	for id := 1; id <= cfg.Nodes; id++ {
		n, err := d.startLogNode(ctx, id, false)
		if err != nil {
			_ = d.Close()
			return err
		}
		d.mu.Lock()
		d.logNodes[id] = n
		d.mu.Unlock()
	}

	// Wait for every log node to persist & apply bootstrap ConfChanges so
	// hasUnappliedConfChanges is false across the quorum before campaigning.
	d.mu.RLock()
	startedNodes := make([]*skNode, 0, len(d.logNodes))
	for id := 1; id <= cfg.Nodes; id++ {
		if n := d.logNodes[id]; n != nil {
			startedNodes = append(startedNodes, n)
		}
	}
	initNode := d.logNodes[initialLeader]
	d.mu.RUnlock()

	for _, n := range startedNodes {
		if err := n.waitBootDone(ctx); err != nil {
			_ = d.Close()
			return err
		}
	}
	if initNode != nil {
		initNode.campaignBootstrapped()
	}
	for _, n := range startedNodes {
		n.startTicking()
	}

	// Start the single Active TreeDB Owner initially colocated with initialLeader.
	if err := d.promoteOwner(initialLeader); err != nil {
		_ = d.Close()
		return err
	}

	if err := d.waitForLogLeader(ctx, 1, 5*time.Second); err != nil && ctx.Err() != nil {
		return ctx.Err()
	}
	return nil
}

func (d *Driver) promoteOwner(nodeID int) error {
	d.ownerMu.Lock()
	defer d.ownerMu.Unlock()
	return d.promoteOwnerLocked(nodeID)
}

func (d *Driver) promoteOwnerLocked(nodeID int) error {
	if d.ownerClosed {
		return clusterbench.ErrClosed
	}
	if d.owner != nil {
		old := d.owner
		d.owner = nil
		old.close()
	}
	if err := os.MkdirAll(d.cfg.DataDir, 0o755); err != nil {
		return err
	}
	ownerDir, err := os.MkdirTemp(d.cfg.DataDir, fmt.Sprintf("owner-n%d-*", nodeID))
	if err != nil {
		return fmt.Errorf("safekeeper: create owner dir: %w", err)
	}
	dbDir := filepath.Join(ownerDir, "treedb")
	snapDir := filepath.Join(ownerDir, "snapwork")
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		_ = os.RemoveAll(ownerDir)
		return err
	}
	db, err := shared.OpenTreeDB(dbDir, false)
	if err != nil {
		_ = os.RemoveAll(ownerDir)
		return fmt.Errorf("safekeeper: open owner treedb: %w", err)
	}
	parts := make([]*ownerPartState, d.cfg.Partitions)
	for i := range parts {
		parts[i] = &ownerPartState{
			propResults: make(map[uint64]shared.CommandResult),
		}
	}
	d.owner = &ownerInstance{
		nodeID:      nodeID,
		dir:         ownerDir,
		snapWorkDir: snapDir,
		db:          db,
		parts:       parts,
	}
	return nil
}

func (d *Driver) canBidirectionalReach(a, b int) bool {
	if d.net == nil {
		return false
	}
	return d.net.CanDeliver(a, b) && d.net.CanDeliver(b, a)
}

// ensureLiveOwner returns the current Active Owner (checking general quorum
// connectivity). Prefer ensureLiveOwnerForPartition when a target partition is
// known so asymmetric partitions prefer an owner that reaches the active leader.
func (d *Driver) ensureLiveOwner() (*ownerInstance, error) {
	return d.ensureLiveOwnerForPartition(0)
}

// ensureLiveOwnerForPartition returns the current Active Owner, promoting a
// healthy Standby Owner automatically if the previous owner node crashed, was
// paused, or lost bidirectional connectivity to the Safekeeper quorum / active
// partition leader. Fails closed with ErrClosed after Close().
func (d *Driver) ensureLiveOwnerForPartition(partition uint64) (*ownerInstance, error) {
	d.ownerMu.Lock()
	defer d.ownerMu.Unlock()

	if d.ownerClosed {
		return nil, clusterbench.ErrClosed
	}
	if d.net == nil {
		return nil, clusterbench.ErrNotStarted
	}

	var leaderID int
	if partition > 0 {
		if leader := d.pickLogLeader(partition); leader != nil {
			leaderID = leader.id
		}
	}
	majority := d.cfg.Nodes/2 + 1
	reachesQuorum := func(nodeID int) bool {
		if d.net.IsNodeKilled(nodeID) || d.net.IsNodePaused(nodeID) {
			return false
		}
		reachable := 0
		for id := 1; id <= d.cfg.Nodes; id++ {
			if d.canBidirectionalReach(nodeID, id) {
				reachable++
			}
		}
		return reachable >= majority
	}
	reachesLeader := func(nodeID int) bool {
		if leaderID == 0 {
			return true
		}
		return d.canBidirectionalReach(nodeID, leaderID)
	}

	if d.owner != nil &&
		!d.net.IsNodeKilled(d.owner.nodeID) &&
		!d.net.IsNodePaused(d.owner.nodeID) &&
		reachesLeader(d.owner.nodeID) &&
		(!d.net.IsNodePartitioned(d.owner.nodeID) || reachesQuorum(d.owner.nodeID)) {
		return d.owner, nil
	}

	// Pick the best healthy standby node to host the promoted TreeDB owner:
	// 1) unpartitioned node reaching leader + majority
	// 2) any live node reaching leader + majority (e.g. majorities-ring pivot)
	// 3) any live node reaching leader or majority
	// 4) any non-killed, non-paused node
	target := 0
	for id := 1; id <= d.cfg.Nodes; id++ {
		if !d.net.IsNodePartitioned(id) && reachesLeader(id) && reachesQuorum(id) {
			target = id
			break
		}
	}
	if target == 0 {
		for id := 1; id <= d.cfg.Nodes; id++ {
			if reachesLeader(id) && reachesQuorum(id) {
				target = id
				break
			}
		}
	}
	if target == 0 {
		for id := 1; id <= d.cfg.Nodes; id++ {
			if !d.net.IsNodeKilled(id) && !d.net.IsNodePaused(id) && (reachesLeader(id) || reachesQuorum(id)) {
				target = id
				break
			}
		}
	}
	if target == 0 {
		for id := 1; id <= d.cfg.Nodes; id++ {
			if !d.net.IsNodeKilled(id) && !d.net.IsNodePaused(id) {
				target = id
				break
			}
		}
	}
	if target == 0 {
		return nil, errors.New("safekeeper: no live node available to host owner")
	}
	if d.owner != nil && d.owner.nodeID == target {
		return d.owner, nil
	}
	if err := d.promoteOwnerLocked(target); err != nil {
		return nil, err
	}
	return d.owner, nil
}

// catchUpOwnerPartition hydrates from the latest S3Sim objstore snapshot (if
// Safekeeper compacted past owner's appliedLSN) and replays all committed
// Safekeeper WAL frames up to targetLSN in exact log order.
// Caller must hold owner.part(partition).mu.
func (d *Driver) catchUpOwnerPartition(ctx context.Context, owner *ownerInstance, partition, targetLSN uint64) error {
	ps := owner.part(partition)
	curLSN := ps.appliedLSN
	dirtyHydrating := ps.hydrating.Load()
	if targetLSN <= curLSN && !dirtyHydrating {
		return nil
	}

	fetchFromLSN := curLSN
	if dirtyHydrating {
		fetchFromLSN = 0
	}
	snapMeta, firstIdx, frames, err := d.fetchCommittedTail(ctx, owner.nodeID, partition, fetchFromLSN, targetLSN, false)
	if err != nil {
		return err
	}

	// If Safekeeper compacted past curLSN (or a prior snapshot restore failed
	// mid-way leaving partial/cleared keys), hydrate base state from immutable
	// S3Sim objstore snapshot first! Mark partition hydrating BEFORE clearing
	// keys so concurrent ReadEventual callers never observe partial/empty state,
	// and clear ONLY after full restore (or verified full tail rebuild) succeeds.
	if snapMeta != nil && snapMeta.Prefix != "" && (dirtyHydrating || snapMeta.AppliedIndex > curLSN) {
		if ps.snapPrefix != snapMeta.Prefix || dirtyHydrating {
			ps.hydrating.Store(true)
			if _, err := shared.RestorePartitionSnapshotWithClient(ctx, owner.db, partition, d.objStoreURL, snapMeta.Prefix, owner.snapWorkDir, d.s3Client.HTTP); err != nil {
				return fmt.Errorf("safekeeper: hydrate snapshot %q: %w", snapMeta.Prefix, err)
			}
			ps.snapPrefix = snapMeta.Prefix
			ps.hydrating.Store(false)
			dirtyHydrating = false
		}
		curLSN = snapMeta.AppliedIndex
		ps.appliedLSN = curLSN
	} else if dirtyHydrating {
		// Previous snapshot hydration failed mid-way and no snapshot metadata is
		// available now: we can only recover cleanly by clearing the partition
		// and rebuilding from a complete log starting at index 1.
		if firstIdx > 1 {
			return fmt.Errorf("safekeeper: partition %d incomplete hydration cannot rebuild without snapshot (firstIdx=%d)", partition, firstIdx)
		}
		if err := shared.ClearPartitionRange(owner.db, partition); err != nil {
			return fmt.Errorf("safekeeper: clear partial owner partition %d: %w", partition, err)
		}
		curLSN = 0
		ps.appliedLSN = 0
		ps.snapPrefix = ""
	}
	if firstIdx > curLSN+1 {
		return fmt.Errorf("safekeeper: compaction gap on partition %d: owner appliedLSN=%d < first retained index %d-1", partition, curLSN, firstIdx)
	}

	for _, fr := range frames {
		if fr.lsn <= curLSN {
			continue
		}
		if fr.lsn > targetLSN {
			break
		}
		if len(fr.cmdBytes) > 0 {
			cmd, derr := shared.DecodeCommand(fr.cmdBytes)
			if derr != nil {
				return derr
			}
			res, aerr := shared.ApplyCommandWithResult(owner.db, cmd)
			if aerr != nil {
				return aerr
			}
			// Retain deterministic CAS/Txn results keyed by propID so concurrent
			// callers whose frame was already replayed by a peer goroutine get
			// their exact applied result rather than a zero value.
			if fr.propID != 0 && (cmd.Op == shared.CmdCAS || cmd.Op == shared.CmdTxnAppend) {
				ps.propResults[fr.propID] = res
				if len(ps.propResults) > 4096 {
					// Bound memory for unclaimed results from timed-out callers.
					for k := range ps.propResults {
						if k != fr.propID {
							delete(ps.propResults, k)
							if len(ps.propResults) <= 2048 {
								break
							}
						}
					}
				}
			}
		}
		curLSN = fr.lsn
		ps.appliedLSN = curLSN
	}
	if curLSN < targetLSN {
		ps.appliedLSN = targetLSN
	}
	if dirtyHydrating {
		ps.hydrating.Store(false)
	}
	return nil
}

// -----------------------------------------------------------------------------
// ClusterDriver, CASDriver, and AppendTxnDriver Operations
// -----------------------------------------------------------------------------

func (d *Driver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	_, err := d.executeMutation(ctx, shared.Command{
		Op:        shared.CmdPut,
		Partition: partition,
		Key:       key,
		Val:       val,
	})
	return err
}

func (d *Driver) Delete(ctx context.Context, partition uint64, key []byte) error {
	_, err := d.executeMutation(ctx, shared.Command{
		Op:        shared.CmdDelete,
		Partition: partition,
		Key:       key,
	})
	return err
}

func (d *Driver) CAS(ctx context.Context, partition uint64, key []byte, expectedExists bool, expectedVal, newVal []byte) (bool, []byte, bool, error) {
	res, err := d.executeMutation(ctx, shared.Command{
		Op:             shared.CmdCAS,
		Partition:      partition,
		Key:            key,
		ExpectedExists: expectedExists,
		ExpectedVal:    expectedVal,
		Val:            newVal,
	})
	if err != nil {
		return false, nil, false, err
	}
	return res.CASSwapped, res.ActualVal, res.ActualExists, nil
}

func (d *Driver) validPartition(partition uint64) bool {
	return partition >= 1 && d.cfg.Partitions > 0 && partition <= uint64(d.cfg.Partitions)
}

func (d *Driver) TxnAppend(ctx context.Context, partition uint64, ops []clusterbench.TxnAppendOp) ([]clusterbench.TxnAppendOp, error) {
	if err := shared.ValidateTxnAppendOps(ops); err != nil {
		return nil, err
	}
	res, err := d.executeMutation(ctx, shared.Command{
		Op:        shared.CmdTxnAppend,
		Partition: partition,
		TxnOps:    ops,
	})
	if err != nil {
		return nil, err
	}
	return res.TxnResults, nil
}

func (d *Driver) executeMutation(ctx context.Context, cmd shared.Command) (shared.CommandResult, error) {
	if !d.validPartition(cmd.Partition) {
		return shared.CommandResult{}, clusterbench.ErrInvalidPartition
	}
	propID := d.reqSeq.Add(1)
	cmdBytes := shared.EncodeCommand(cmd)
	payload := make([]byte, 8+len(cmdBytes))
	binary.BigEndian.PutUint64(payload[0:8], propID)
	copy(payload[8:], cmdBytes)
	if len(payload) > maxSKProposalPayloadBytes {
		return shared.CommandResult{}, fmt.Errorf("safekeeper: proposal payload size %d exceeds max %d bytes", len(payload), maxSKProposalPayloadBytes)
	}

	// 1. Append compact WAL frame to 3-node Safekeeper Quorum Log.
	lsn, err := d.appendToSafekeeper(ctx, cmd.Partition, propID, payload)
	if err != nil {
		return shared.CommandResult{}, err
	}

	// 2. Apply exact committed log prefix through lsn on the Active TreeDB Owner.
	owner, err := d.ensureLiveOwnerForPartition(cmd.Partition)
	if err != nil {
		// Frame IS committed in Safekeeper quorum, so return ambiguous rather
		// than claiming failure.
		return shared.CommandResult{}, fmt.Errorf("%w: ensure live owner: %v", clusterbench.ErrAmbiguousWrite, err)
	}
	owner.closeMu.RLock()
	defer owner.closeMu.RUnlock()
	if owner.closed {
		return shared.CommandResult{}, fmt.Errorf("%w: owner closed", clusterbench.ErrAmbiguousWrite)
	}
	ps := owner.part(cmd.Partition)
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if err := d.catchUpOwnerPartition(ctx, owner, cmd.Partition, lsn); err != nil {
		return shared.CommandResult{}, fmt.Errorf("%w: catch up owner partition %d to lsn %d: %v", clusterbench.ErrAmbiguousWrite, cmd.Partition, lsn, err)
	}
	if cmd.Op == shared.CmdCAS || cmd.Op == shared.CmdTxnAppend {
		res, ok := ps.propResults[propID]
		if !ok {
			// Owner changed / compacted past lsn before caller consumed result;
			// report ambiguous rather than fabricating a false result.
			return shared.CommandResult{}, fmt.Errorf("%w: missing proposal result for propID %d", clusterbench.ErrAmbiguousWrite, propID)
		}
		delete(ps.propResults, propID)
		return res, nil
	}
	return shared.CommandResult{}, nil
}

func (d *Driver) Get(ctx context.Context, partition uint64, key []byte, consistency clusterbench.ReadConsistency) ([]byte, bool, error) {
	if !d.validPartition(partition) {
		return nil, false, clusterbench.ErrInvalidPartition
	}
	owner, err := d.ensureLiveOwnerForPartition(partition)
	if err != nil {
		return nil, false, err
	}
	if consistency == clusterbench.ReadEventual {
		owner.closeMu.RLock()
		defer owner.closeMu.RUnlock()
		if owner.closed {
			return nil, false, errNodeStopped
		}
		ps := owner.part(partition)
		if ps.hydrating.Load() {
			return nil, false, fmt.Errorf("safekeeper: partition %d snapshot hydration in progress or incomplete", partition)
		}
		ps.mu.Lock()
		defer ps.mu.Unlock()
		if ps.hydrating.Load() {
			return nil, false, fmt.Errorf("safekeeper: partition %d snapshot hydration in progress or incomplete", partition)
		}
		return shared.TreeDBGet(owner.db, shared.PartitionKey(partition, key))
	}

	// ReadLinearizable: confirm committed LSN via Safekeeper Raft ReadIndex,
	// ensure Active Owner has replayed through that LSN, then read TreeDB!
	committedLSN, err := d.safekeeperReadIndex(ctx, partition)
	if err != nil {
		return nil, false, err
	}

	owner, err = d.ensureLiveOwnerForPartition(partition)
	if err != nil {
		return nil, false, err
	}
	owner.closeMu.RLock()
	defer owner.closeMu.RUnlock()
	if owner.closed {
		return nil, false, errNodeStopped
	}
	ps := owner.part(partition)
	ps.mu.Lock()
	defer ps.mu.Unlock()

	if err := d.catchUpOwnerPartition(ctx, owner, partition, committedLSN); err != nil {
		return nil, false, err
	}
	return shared.TreeDBGet(owner.db, shared.PartitionKey(partition, key))
}

func (d *Driver) KillNode(ctx context.Context, nodeID int) error {
	d.mu.Lock()
	if !d.started || d.closed {
		d.mu.Unlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.Unlock()
		return clusterbench.ErrInvalidNode
	}
	n := d.logNodes[nodeID]
	delete(d.logNodes, nodeID)
	d.mu.Unlock()

	d.net.SeverNode(nodeID)
	d.net.UnregisterNode(nodeID)
	if n != nil {
		n.stop()
	}

	// If the Active TreeDB Owner was hosted on nodeID, close it so a Standby
	// Owner promotes and rehydrates from S3Sim + Safekeeper WAL tail!
	d.ownerMu.Lock()
	var oldOwner *ownerInstance
	if d.owner != nil && d.owner.nodeID == nodeID {
		oldOwner = d.owner
		d.owner = nil
	}
	d.ownerMu.Unlock()
	if oldOwner != nil {
		oldOwner.close()
	}

	for p := uint64(1); p <= uint64(d.cfg.Partitions); p++ {
		d.wakePartition(p)
	}
	return nil
}

func (d *Driver) RestartNode(ctx context.Context, nodeID int) error {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return clusterbench.ErrNotStarted
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return clusterbench.ErrInvalidNode
	}
	existing := d.logNodes[nodeID]
	d.mu.RUnlock()
	if existing != nil {
		return nil
	}
	n, err := d.startLogNode(ctx, nodeID, true)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		n.stop()
		return clusterbench.ErrClosed
	}
	d.logNodes[nodeID] = n
	d.mu.Unlock()
	return nil
}

func (d *Driver) PartitionNode(nodeID int) error {
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return clusterbench.ErrInvalidNode
	}
	d.net.PartitionNode(nodeID)
	return nil
}

func (d *Driver) HealNetwork() error {
	d.net.HealAll()
	for p := uint64(1); p <= uint64(d.cfg.Partitions); p++ {
		d.wakePartition(p)
	}
	return nil
}

func (d *Driver) SetLinkDelay(delay, jitter time.Duration) {
	if d.net != nil {
		d.net.SetLinkDelay(delay, jitter)
	}
}

// Optional Jepsen Nemesis extensions.

func (d *Driver) BlockLink(from, to int) error {
	d.net.BlockLink(from, to)
	return nil
}

func (d *Driver) SetPartitionGroups(groups [][]int) error {
	d.net.SetPartitionGroups(groups)
	return nil
}

func (d *Driver) SetMajoritiesRing() error {
	ids := make([]int, d.cfg.Nodes)
	for i := 0; i < d.cfg.Nodes; i++ {
		ids[i] = i + 1
	}
	d.net.SetMajoritiesRing(ids)
	return nil
}

func (d *Driver) PauseNode(nodeID int) error {
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return clusterbench.ErrInvalidNode
	}
	d.net.PauseNode(nodeID)
	return nil
}

func (d *Driver) ResumeNode(nodeID int) error {
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return clusterbench.ErrInvalidNode
	}
	d.net.ResumeNode(nodeID)
	for p := uint64(1); p <= uint64(d.cfg.Partitions); p++ {
		d.wakePartition(p)
	}
	return nil
}

func (d *Driver) SetS3Fault(cfg clusterbench.S3FaultConfig) error {
	if d.ownS3 != nil {
		d.ownS3.SetFaultInjection(cfg)
	}
	return nil
}

func (d *Driver) ClearS3Fault() error {
	if d.ownS3 != nil {
		d.ownS3.ClearFaults()
	}
	return nil
}

func (d *Driver) LeaderNode(partition uint64) (int, bool) {
	if !d.validPartition(partition) {
		return 0, false
	}
	if n := d.pickLogLeader(partition); n != nil {
		return n.id, true
	}
	return 0, false
}

// TriggerSnapshotAndRejoin publishes an immutable treedb.dev/objstore snapshot
// from the Active Owner to S3Sim, compacts the Safekeeper quorum log up to
// appliedLSN, heals laggingNodeID so Safekeeper catches up via snapshot, and
// verifies standby hydration from S3Sim + WAL tail replay.
func (d *Driver) TriggerSnapshotAndRejoin(ctx context.Context, partition uint64, laggingNodeID int) (clusterbench.SnapshotRejoinResult, error) {
	if !d.validPartition(partition) {
		return clusterbench.SnapshotRejoinResult{}, clusterbench.ErrInvalidPartition
	}
	// Context-aware per-partition serialization so concurrent compactions
	// cannot advance Raft's FirstIndex past snapLSN while standby tail replay
	// is in flight, while still unblocking immediately on ctx.Done().
	sem := d.rejoinSem[int(partition-1)]
	select {
	case sem <- struct{}{}:
		defer func() { <-sem }()
	case <-ctx.Done():
		return clusterbench.SnapshotRejoinResult{}, ctx.Err()
	}

	start := time.Now()
	s3Start := d.s3Client.Stats()
	wireStart := d.net.WireBytesSent() + d.net.WireBytesRecv() + s3Start.BytesSent + s3Start.BytesRecv

	committedLSN, err := d.safekeeperReadIndex(ctx, partition)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	owner, err := d.ensureLiveOwnerForPartition(partition)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	owner.closeMu.RLock()
	if owner.closed {
		owner.closeMu.RUnlock()
		return clusterbench.SnapshotRejoinResult{}, errNodeStopped
	}
	ps := owner.part(partition)
	ps.mu.Lock()
	if err := d.catchUpOwnerPartition(ctx, owner, partition, committedLSN); err != nil {
		ps.mu.Unlock()
		owner.closeMu.RUnlock()
		return clusterbench.SnapshotRejoinResult{}, err
	}
	snapLSN := ps.appliedLSN
	prefix := fmt.Sprintf("safekeeper/p%d/snap-%d", partition, snapLSN)
	snapID := fmt.Sprintf("sk-p%d-lsn%d", partition, snapLSN)
	meta, err := shared.PublishPartitionSnapshotWithClient(ctx, owner.db, partition, snapLSN, d.objStoreURL, prefix, snapID, owner.snapWorkDir, d.s3Client.HTTP)
	ps.mu.Unlock()
	owner.closeMu.RUnlock()
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	metaBytes, _ := json.Marshal(meta)
	leader := d.pickLogLeader(partition)
	if leader == nil {
		if err := d.waitForLogLeader(ctx, partition, 5*time.Second); err != nil {
			return clusterbench.SnapshotRejoinResult{}, err
		}
		leader = d.pickLogLeader(partition)
	}
	if leader == nil {
		return clusterbench.SnapshotRejoinResult{}, errors.New("safekeeper: no log leader for compaction")
	}
	if err := leader.compactLog(ctx, partition, snapLSN, metaBytes); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	// Heal network and ensure lagging Safekeeper node is up and catches up.
	d.net.HealAll()
	if err := d.RestartNode(ctx, laggingNodeID); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	d.wakePartition(partition)

	deadline := time.Now().Add(30 * time.Second)
	var caughtUpLSN uint64
	for time.Now().Before(deadline) && ctx.Err() == nil {
		d.mu.RLock()
		lagNode := d.logNodes[laggingNodeID]
		d.mu.RUnlock()
		if lagNode != nil {
			if idx := lagNode.groupCommitIndex(ctx, partition); idx >= snapLSN {
				caughtUpLSN = idx
				break
			}
		}
		if err := clusterbench.SleepContext(ctx, 20*time.Millisecond); err != nil {
			return clusterbench.SnapshotRejoinResult{}, err
		}
		d.wakePartition(partition)
	}
	if caughtUpLSN < snapLSN {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: lagging node %d did not reach LSN %d", laggingNodeID, snapLSN)
	}

	// Hydrate a fresh Standby Owner from the published S3Sim snapshot + live
	// Safekeeper WAL tail replay, propagating every error and verifying the
	// reconstructed state before reporting success.
	standbyDir, err := os.MkdirTemp(d.cfg.DataDir, "standby-rejoin-*")
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: create standby tempdir: %w", err)
	}
	defer func() { _ = os.RemoveAll(standbyDir) }()

	stDB, err := shared.OpenTreeDB(filepath.Join(standbyDir, "treedb"), false)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: open standby treedb: %w", err)
	}
	restoredKeys, err := shared.RestorePartitionSnapshotWithClient(ctx, stDB, partition, d.objStoreURL, meta.Prefix, standbyDir, d.s3Client.HTTP)
	if err != nil {
		_ = stDB.Close()
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: restore standby snapshot %q: %w", meta.Prefix, err)
	}
	if restoredKeys != meta.KeyCount {
		_ = stDB.Close()
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: standby restored %d keys, want %d from snapshot %q", restoredKeys, meta.KeyCount, meta.SnapshotID)
	}

	tailLSN, err := d.safekeeperReadIndex(ctx, partition)
	if err != nil {
		_ = stDB.Close()
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: standby tail ReadIndex: %w", err)
	}

	var (
		tracker    standbyVerifyTracker
		replayed   uint64
		appliedLSN = snapLSN
	)
	if tailLSN > snapLSN {
		_, firstIdx, frames, err := d.fetchCommittedTail(ctx, laggingNodeID, partition, snapLSN, tailLSN, true)
		if err != nil {
			_ = stDB.Close()
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: fetch standby WAL tail (%d..%d]: %w", snapLSN, tailLSN, err)
		}
		if firstIdx > snapLSN+1 {
			_ = stDB.Close()
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: standby WAL tail gap on partition %d: first retained index %d > snapLSN+1 (%d)", partition, firstIdx, snapLSN+1)
		}
		for _, fr := range frames {
			if fr.lsn <= appliedLSN {
				continue
			}
			if fr.lsn > tailLSN {
				break
			}
			if len(fr.cmdBytes) > 0 {
				cmd, derr := shared.DecodeCommand(fr.cmdBytes)
				if derr != nil {
					_ = stDB.Close()
					return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: decode standby WAL tail frame lsn=%d: %w", fr.lsn, derr)
				}
				// Seed append-only tails from pre-apply standby state so the
				// first TxnOpAppend establishes an exact expected list sample.
				if !tracker.hasSample && cmd.Op == shared.CmdTxnAppend {
					for _, op := range cmd.TxnOps {
						if op.Kind == clusterbench.TxnOpAppend {
							preVal, preFound, gerr := shared.TreeDBGet(stDB, shared.PartitionKey(partition, []byte(op.Key)))
							if gerr != nil {
								_ = stDB.Close()
								return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: read standby pre-append state for key %q: %w", op.Key, gerr)
							}
							tracker.SeedSample([]byte(op.Key), preFound, preVal)
							break
						}
					}
				}
				res, aerr := shared.ApplyCommandWithResult(stDB, cmd)
				if aerr != nil {
					_ = stDB.Close()
					return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: apply standby WAL tail frame lsn=%d: %w", fr.lsn, aerr)
				}
				replayed++
				tracker.Observe(cmd, res)
			}
			appliedLSN = fr.lsn
		}
		if appliedLSN < tailLSN {
			appliedLSN = tailLSN
		}
	}

	// Verify reconstructed standby TreeDB contains the expected applied state.
	if tracker.hasSample {
		got, found, gerr := shared.TreeDBGet(stDB, shared.PartitionKey(partition, tracker.key))
		if gerr != nil || found != tracker.expectedExists || (tracker.expectedExists && !bytes.Equal(got, tracker.expectedVal)) {
			_ = stDB.Close()
			return clusterbench.SnapshotRejoinResult{}, fmt.Errorf(
				"safekeeper: standby verification mismatch for key %q: got found=%v want found=%v err=%v",
				string(tracker.key), found, tracker.expectedExists, gerr,
			)
		}
	}
	if err := stDB.Close(); err != nil {
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("safekeeper: close standby treedb: %w", err)
	}
	if appliedLSN > caughtUpLSN {
		caughtUpLSN = appliedLSN
	}

	s3End := d.s3Client.Stats()
	wireEnd := d.net.WireBytesSent() + d.net.WireBytesRecv() + s3End.BytesSent + s3End.BytesRecv
	return clusterbench.SnapshotRejoinResult{
		Partition:     partition,
		LaggingNodeID: laggingNodeID,
		SnapshotID:    meta.SnapshotID,
		SnapshotBytes: meta.SnapshotBytes,
		WireBytes:     wireEnd - wireStart,
		ReplayEntries: replayed,
		Duration:      time.Since(start),
	}, nil
}

func (d *Driver) Telemetry(ctx context.Context) (clusterbench.ClusterTelemetry, error) {
	var t clusterbench.ClusterTelemetry
	clusterbench.CollectProcessTelemetry(&t)
	if d.net != nil {
		t.WireBytesSent = d.net.WireBytesSent()
		t.WireBytesRecv = d.net.WireBytesRecv()
	}

	d.mu.RLock()
	for _, n := range d.logNodes {
		t.FSyncCount += n.wal.FSyncCount()
		t.ActiveGroups += int(n.activeGroups.Load())
		t.QuiescentGroups += int(n.quiescentGroups.Load())
	}
	dataDir := d.cfg.DataDir
	ownS3 := d.ownS3
	s3Client := d.s3Client
	d.mu.RUnlock()

	t.DiskBytes = clusterbench.DirSizeBytes(dataDir)
	t.StorageLayout = "disaggregated-1-owner-treedb+wal-only-safekeepers"
	if ownS3 != nil {
		s := ownS3.Stats()
		t.S3PutCount = s.PutCount
		t.S3GetCount = s.GetCount
		t.S3RangeCount = s.RangeCount
		t.S3Conflict412Count = s.Conflict412Count
		t.S3BytesWritten = s.BytesWritten
		t.S3BytesRead = s.BytesRead
	} else if s3Client != nil {
		s := s3Client.Stats()
		t.S3PutCount = s.PutCount
		t.S3GetCount = s.GetCount
		t.S3RangeCount = s.RangeCount
		t.S3Conflict412Count = s.Conflict412Count
		t.S3BytesWritten = s.BytesSent
		t.S3BytesRead = s.BytesRecv
	}
	return t, nil
}

func (d *Driver) Close() error {
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		return nil
	}
	d.closed = true
	nodes := make([]*skNode, 0, len(d.logNodes))
	for _, n := range d.logNodes {
		nodes = append(nodes, n)
	}
	clear(d.logNodes)
	net := d.net
	s3 := d.ownS3
	ownDir := d.ownDataDir
	d.ownDataDir = ""
	d.mu.Unlock()

	d.ownerMu.Lock()
	d.ownerClosed = true
	oldOwner := d.owner
	d.owner = nil
	d.ownerMu.Unlock()
	if oldOwner != nil {
		oldOwner.close()
	}

	if net != nil {
		_ = net.Close()
	}
	for _, n := range nodes {
		n.stop()
	}
	if s3 != nil {
		_ = s3.Close()
	}
	if ownDir != "" {
		_ = os.RemoveAll(ownDir)
	}
	return nil
}

// -----------------------------------------------------------------------------
// Safekeeper Quorum Log Client Helpers
// -----------------------------------------------------------------------------

func (d *Driver) appendToSafekeeper(ctx context.Context, partition, propID uint64, payload []byte) (uint64, error) {
	d.wakePartition(partition)
	for {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		leader := d.pickLogLeader(partition)
		if leader == nil {
			if err := clusterbench.SleepContext(ctx, 15*time.Millisecond); err != nil {
				return 0, err
			}
			d.wakePartition(partition)
			continue
		}
		lsn, err := leader.propose(ctx, partition, propID, payload)
		if err == nil {
			return lsn, nil
		}
		if errors.Is(err, errNotLeader) || errors.Is(err, errNodeStopped) {
			if serr := clusterbench.SleepContext(ctx, 15*time.Millisecond); serr != nil {
				return 0, serr
			}
			d.wakePartition(partition)
			continue
		}
		return 0, err
	}
}

func (d *Driver) safekeeperReadIndex(ctx context.Context, partition uint64) (uint64, error) {
	d.wakePartition(partition)
	for {
		if ctx.Err() != nil {
			return 0, ctx.Err()
		}
		leader := d.pickLogLeader(partition)
		if leader == nil {
			if err := clusterbench.SleepContext(ctx, 15*time.Millisecond); err != nil {
				return 0, err
			}
			d.wakePartition(partition)
			continue
		}
		lsn, err := leader.readIndex(ctx, partition)
		if err == nil {
			return lsn, nil
		}
		if errors.Is(err, errNotLeader) || errors.Is(err, errNodeStopped) {
			if serr := clusterbench.SleepContext(ctx, 15*time.Millisecond); serr != nil {
				return 0, serr
			}
			d.wakePartition(partition)
			continue
		}
		return 0, err
	}
}

type logFrame struct {
	lsn      uint64
	propID   uint64
	cmdBytes []byte
}

type standbyVerifyTracker struct {
	hasSample      bool
	key            []byte
	expectedExists bool
	expectedVal    []byte
}

func (t *standbyVerifyTracker) SeedSample(key []byte, exists bool, val []byte) {
	t.hasSample = true
	t.key = append([]byte(nil), key...)
	t.expectedExists = exists
	if exists {
		if val == nil {
			t.expectedVal = []byte{}
		} else {
			t.expectedVal = append([]byte(nil), val...)
		}
	} else {
		t.expectedVal = nil
	}
}

func (t *standbyVerifyTracker) Observe(cmd shared.Command, res shared.CommandResult) {
	switch cmd.Op {
	case shared.CmdPut:
		v := cmd.Val
		if v == nil {
			v = []byte{}
		}
		t.hasSample = true
		t.key = append([]byte(nil), cmd.Key...)
		t.expectedExists = true
		t.expectedVal = append([]byte(nil), v...)
	case shared.CmdDelete:
		if !t.hasSample || bytes.Equal(cmd.Key, t.key) {
			t.hasSample = true
			t.key = append([]byte(nil), cmd.Key...)
			t.expectedExists = false
			t.expectedVal = nil
		}
	case shared.CmdCAS:
		if res.CASSwapped {
			if !t.hasSample || bytes.Equal(cmd.Key, t.key) {
				v := res.ActualVal
				if v == nil {
					v = []byte{}
				}
				t.hasSample = true
				t.key = append([]byte(nil), cmd.Key...)
				t.expectedExists = true
				t.expectedVal = append([]byte(nil), v...)
			}
		}
	case shared.CmdTxnAppend:
		if t.hasSample {
			var appended []int64
			for _, op := range cmd.TxnOps {
				if op.Kind == clusterbench.TxnOpAppend && op.Key == string(t.key) {
					appended = append(appended, op.Value)
				}
			}
			if len(appended) > 0 {
				var cur []int64
				if t.expectedExists && len(t.expectedVal) > 0 {
					cur = shared.DecodeInt64List(t.expectedVal)
				}
				cur = append(cur, appended...)
				t.expectedExists = true
				t.expectedVal = shared.EncodeInt64List(cur)
			}
		}
	}
}

func (d *Driver) fetchCommittedTail(ctx context.Context, ownerNodeID int, partition, afterLSN, upToLSN uint64, requireContiguous bool) (*shared.PartitionSnapshotMeta, uint64, []logFrame, error) {
	var lastErr error
	var ownerNode *skNode
	if ownerNodeID > 0 {
		d.mu.RLock()
		ownerNode = d.logNodes[ownerNodeID]
		d.mu.RUnlock()
	}

	readFrom := func(target *skNode) (*shared.PartitionSnapshotMeta, uint64, []logFrame, error) {
		// Co-located owner on the same node as target Safekeeper: local zero-hop read.
		if ownerNodeID <= 0 || ownerNodeID == target.id {
			return target.readTail(ctx, partition, afterLSN, upToLSN, requireContiguous)
		}
		// Remote owner fetching WAL tail from another Safekeeper node: route
		// request + paginated response frames over FaultyNetwork so cross-AZ
		// latency, wire byte accounting, and link partitions are accurately modeled.
		if ownerNode == nil {
			return nil, 0, nil, errNodeStopped
		}
		if !d.canBidirectionalReach(ownerNodeID, target.id) {
			return nil, 0, nil, fmt.Errorf("safekeeper: owner node %d cannot bidirectionally reach log node %d", ownerNodeID, target.id)
		}
		return d.fetchTailRemote(ctx, ownerNode, target.id, partition, afterLSN, upToLSN, requireContiguous)
	}

	// Try leader first (if bidirectionally reachable from ownerNodeID), then
	// any live, bidirectionally reachable Safekeeper node with commitIndex >= upToLSN.
	triedLeaderID := 0
	if leader := d.pickLogLeader(partition); leader != nil {
		if ownerNodeID <= 0 || d.canBidirectionalReach(ownerNodeID, leader.id) {
			triedLeaderID = leader.id
			meta, firstIdx, frames, err := readFrom(leader)
			if err == nil {
				return meta, firstIdx, frames, nil
			}
			lastErr = err
		}
	}
	d.mu.RLock()
	nodes := make([]*skNode, 0, len(d.logNodes))
	for _, n := range d.logNodes {
		nodes = append(nodes, n)
	}
	d.mu.RUnlock()
	for _, n := range nodes {
		if n.id == triedLeaderID {
			continue
		}
		if d.net.IsNodeKilled(n.id) || d.net.IsNodePaused(n.id) {
			continue
		}
		if ownerNodeID > 0 && !d.canBidirectionalReach(ownerNodeID, n.id) {
			continue
		}
		meta, firstIdx, frames, err := readFrom(n)
		if err == nil {
			return meta, firstIdx, frames, nil
		}
		lastErr = err
	}
	if lastErr != nil {
		return nil, 0, nil, fmt.Errorf("safekeeper: unable to read WAL tail (%d..%d] for partition %d from owner %d: %w", afterLSN, upToLSN, partition, ownerNodeID, lastErr)
	}
	return nil, 0, nil, fmt.Errorf("safekeeper: unable to read WAL tail (%d..%d] for partition %d from owner %d (no reachable log node)", afterLSN, upToLSN, partition, ownerNodeID)
}

type skWireTailReq struct {
	reqID             uint64
	partition         uint64
	afterLSN          uint64
	upToLSN           uint64
	maxBytes          uint32
	requireContiguous bool
}

type skWireTailResp struct {
	reqID        uint64
	errMsg       string
	compacted    bool
	snapMeta     *shared.PartitionSnapshotMeta
	firstIdx     uint64
	nextAfterLSN uint64
	hasMore      bool
	frames       []logFrame
}

func encodeWireTailReq(req skWireTailReq) []byte {
	buf := make([]byte, 1+8+8+8+8+4+1)
	buf[0] = skWireTypeTailReq
	binary.BigEndian.PutUint64(buf[1:9], req.reqID)
	binary.BigEndian.PutUint64(buf[9:17], req.partition)
	binary.BigEndian.PutUint64(buf[17:25], req.afterLSN)
	binary.BigEndian.PutUint64(buf[25:33], req.upToLSN)
	binary.BigEndian.PutUint32(buf[33:37], req.maxBytes)
	if req.requireContiguous {
		buf[37] = 1
	}
	return buf
}

func decodeWireTailReq(raw []byte) (skWireTailReq, error) {
	if len(raw) < 38 || raw[0] != skWireTypeTailReq {
		return skWireTailReq{}, errors.New("safekeeper: malformed wire tail request")
	}
	return skWireTailReq{
		reqID:             binary.BigEndian.Uint64(raw[1:9]),
		partition:         binary.BigEndian.Uint64(raw[9:17]),
		afterLSN:          binary.BigEndian.Uint64(raw[17:25]),
		upToLSN:           binary.BigEndian.Uint64(raw[25:33]),
		maxBytes:          binary.BigEndian.Uint32(raw[33:37]),
		requireContiguous: raw[37] != 0,
	}, nil
}

func encodeWireTailResp(resp skWireTailResp) []byte {
	var flags byte
	if resp.errMsg != "" {
		flags |= 1 << 0
	}
	var snapRaw []byte
	if resp.errMsg == "" && resp.snapMeta != nil {
		snapRaw, _ = json.Marshal(resp.snapMeta)
		flags |= 1 << 1
	}
	if resp.hasMore {
		flags |= 1 << 2
	}
	if resp.compacted {
		flags |= 1 << 3
	}

	total := 1 + 8 + 1 + 8 + 8
	if resp.errMsg != "" {
		total += 4 + len(resp.errMsg)
	} else {
		if len(snapRaw) > 0 {
			total += 4 + len(snapRaw)
		}
		total += 4
		for _, fr := range resp.frames {
			total += 8 + 8 + 4 + len(fr.cmdBytes)
		}
	}

	buf := make([]byte, total)
	buf[0] = skWireTypeTailResp
	binary.BigEndian.PutUint64(buf[1:9], resp.reqID)
	buf[9] = flags
	binary.BigEndian.PutUint64(buf[10:18], resp.firstIdx)
	binary.BigEndian.PutUint64(buf[18:26], resp.nextAfterLSN)
	off := 26
	if resp.errMsg != "" {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(resp.errMsg)))
		off += 4
		copy(buf[off:], resp.errMsg)
		return buf
	}
	if len(snapRaw) > 0 {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(snapRaw)))
		off += 4
		copy(buf[off:off+len(snapRaw)], snapRaw)
		off += len(snapRaw)
	}
	binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(resp.frames)))
	off += 4
	for _, fr := range resp.frames {
		binary.BigEndian.PutUint64(buf[off:off+8], fr.lsn)
		binary.BigEndian.PutUint64(buf[off+8:off+16], fr.propID)
		binary.BigEndian.PutUint32(buf[off+16:off+20], uint32(len(fr.cmdBytes)))
		off += 20
		copy(buf[off:off+len(fr.cmdBytes)], fr.cmdBytes)
		off += len(fr.cmdBytes)
	}
	return buf
}

func decodeWireTailResp(raw []byte) (skWireTailResp, error) {
	if len(raw) < 26 || raw[0] != skWireTypeTailResp {
		return skWireTailResp{}, errors.New("safekeeper: malformed wire tail response")
	}
	resp := skWireTailResp{
		reqID:        binary.BigEndian.Uint64(raw[1:9]),
		firstIdx:     binary.BigEndian.Uint64(raw[10:18]),
		nextAfterLSN: binary.BigEndian.Uint64(raw[18:26]),
	}
	flags := raw[9]
	hasErr := flags&(1<<0) != 0
	hasSnap := flags&(1<<1) != 0
	resp.hasMore = flags&(1<<2) != 0
	resp.compacted = flags&(1<<3) != 0
	off := 26

	if hasErr {
		if off+4 > len(raw) {
			return skWireTailResp{}, errors.New("safekeeper: truncated wire tail error length")
		}
		elen := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+elen > len(raw) {
			return skWireTailResp{}, errors.New("safekeeper: truncated wire tail error body")
		}
		resp.errMsg = string(raw[off : off+elen])
		return resp, nil
	}
	if hasSnap {
		if off+4 > len(raw) {
			return skWireTailResp{}, errors.New("safekeeper: truncated wire tail snap meta length")
		}
		slen := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+slen > len(raw) {
			return skWireTailResp{}, errors.New("safekeeper: truncated wire tail snap meta body")
		}
		var meta shared.PartitionSnapshotMeta
		if err := json.Unmarshal(raw[off:off+slen], &meta); err != nil {
			return skWireTailResp{}, fmt.Errorf("safekeeper: decode wire tail snap meta: %w", err)
		}
		resp.snapMeta = &meta
		off += slen
	}
	if off+4 > len(raw) {
		return skWireTailResp{}, errors.New("safekeeper: truncated wire tail frame count")
	}
	count := int(binary.BigEndian.Uint32(raw[off : off+4]))
	off += 4
	resp.frames = make([]logFrame, 0, count)
	for i := 0; i < count; i++ {
		if off+20 > len(raw) {
			return skWireTailResp{}, errors.New("safekeeper: truncated wire tail frame header")
		}
		lsn := binary.BigEndian.Uint64(raw[off : off+8])
		propID := binary.BigEndian.Uint64(raw[off+8 : off+16])
		clen := int(binary.BigEndian.Uint32(raw[off+16 : off+20]))
		off += 20
		if off+clen > len(raw) {
			return skWireTailResp{}, errors.New("safekeeper: truncated wire tail frame payload")
		}
		var cmdCopy []byte
		if clen > 0 {
			cmdCopy = append([]byte(nil), raw[off:off+clen]...)
		}
		resp.frames = append(resp.frames, logFrame{
			lsn:      lsn,
			propID:   propID,
			cmdBytes: cmdCopy,
		})
		off += clen
	}
	return resp, nil
}

func (d *Driver) fetchTailRemote(ctx context.Context, ownerNode *skNode, sourceNodeID int, partition, afterLSN, upToLSN uint64, requireContiguous bool) (*shared.PartitionSnapshotMeta, uint64, []logFrame, error) {
	const maxCompactionRestarts = 3
	maxBytes := d.remoteTailMaxBytes
	if maxBytes == 0 {
		maxBytes = remoteTailChunkBytes
	}

	var (
		snapMeta  *shared.PartitionSnapshotMeta
		firstIdx  uint64
		allFrames []logFrame
		curAfter  = afterLSN
		curReqCon = requireContiguous
		restarts  = 0
	)
	for page := 0; page < 4096; page++ {
		reqID := d.reqSeq.Add(1)
		ch := make(chan skWireTailResp, 1)

		ownerNode.tailRPCMu.Lock()
		if ownerNode.tailRPCClosed {
			ownerNode.tailRPCMu.Unlock()
			return nil, 0, nil, errNodeStopped
		}
		ownerNode.tailRPCWaiters[reqID] = ch
		ownerNode.tailRPCMu.Unlock()

		reqPayload := encodeWireTailReq(skWireTailReq{
			reqID:             reqID,
			partition:         partition,
			afterLSN:          curAfter,
			upToLSN:           upToLSN,
			maxBytes:          maxBytes,
			requireContiguous: curReqCon,
		})
		accepted, sendErr := d.net.SendChecked(ownerNode.id, sourceNodeID, reqPayload)
		if sendErr != nil || !accepted {
			ownerNode.tailRPCMu.Lock()
			delete(ownerNode.tailRPCWaiters, reqID)
			ownerNode.tailRPCMu.Unlock()
			if sendErr != nil {
				return nil, 0, nil, fmt.Errorf("safekeeper: tail RPC send %d->%d: %w", ownerNode.id, sourceNodeID, sendErr)
			}
			return nil, 0, nil, fmt.Errorf("safekeeper: tail RPC %d->%d dropped by FaultyNetwork", ownerNode.id, sourceNodeID)
		}

		rpcTimer := time.NewTimer(5 * time.Second)
		var resp skWireTailResp
		var waitErr error
		select {
		case resp = <-ch:
		case <-ownerNode.ctx.Done():
			waitErr = errNodeStopped
		case <-ctx.Done():
			waitErr = ctx.Err()
		case <-rpcTimer.C:
			waitErr = fmt.Errorf("safekeeper: tail RPC %d->%d timed out", ownerNode.id, sourceNodeID)
		}
		if !rpcTimer.Stop() {
			select {
			case <-rpcTimer.C:
			default:
			}
		}

		ownerNode.tailRPCMu.Lock()
		delete(ownerNode.tailRPCWaiters, reqID)
		ownerNode.tailRPCMu.Unlock()

		if waitErr != nil {
			return nil, 0, nil, waitErr
		}

		// Detect compaction gaps on subsequent pages (or compacted errors).
		// On page > 0, curReqCon is ALWAYS true so a concurrent compaction can
		// never silently skip entries between pages.
		compactedGap := resp.compacted || (page > 0 && resp.firstIdx > curAfter+1)
		if compactedGap {
			if requireContiguous || page == 0 {
				if resp.errMsg != "" {
					return nil, 0, nil, fmt.Errorf("%w: %s", raft.ErrCompacted, resp.errMsg)
				}
				return nil, 0, nil, fmt.Errorf("%w: remote WAL tail compacted mid-pagination past LSN %d (firstIdx=%d)", raft.ErrCompacted, curAfter, resp.firstIdx)
			}
			restarts++
			if restarts > maxCompactionRestarts {
				return nil, 0, nil, fmt.Errorf("%w: remote WAL tail compacted repeatedly (%d restarts) for partition %d", raft.ErrCompacted, restarts, partition)
			}
			// Discard partial pages and restart cleanly from page 0 to fetch
			// the fresh snapshot metadata and contiguous tail!
			snapMeta = nil
			firstIdx = 0
			allFrames = nil
			curAfter = afterLSN
			curReqCon = false
			page = -1
			continue
		}
		if resp.errMsg != "" {
			return nil, 0, nil, errors.New(resp.errMsg)
		}
		if page > 0 && len(resp.frames) > 0 && resp.frames[0].lsn <= curAfter {
			return nil, 0, nil, fmt.Errorf("safekeeper: non-monotonic remote WAL tail page (got lsn=%d <= curAfter=%d)", resp.frames[0].lsn, curAfter)
		}
		if page == 0 {
			snapMeta = resp.snapMeta
			firstIdx = resp.firstIdx
		}
		allFrames = append(allFrames, resp.frames...)
		if !resp.hasMore {
			return snapMeta, firstIdx, allFrames, nil
		}
		if resp.nextAfterLSN <= curAfter {
			return nil, 0, nil, fmt.Errorf("safekeeper: tail RPC pagination stalled at LSN %d", curAfter)
		}
		if d.onRemoteTailPage != nil {
			d.onRemoteTailPage(page, resp.nextAfterLSN)
		}
		curAfter = resp.nextAfterLSN
		// Always require strict contiguity on page > 0 so concurrent log
		// compaction can never silently skip unapplied entries between pages!
		curReqCon = true
	}
	return nil, 0, nil, fmt.Errorf("safekeeper: tail RPC exceeded max pagination chunks for partition %d", partition)
}

func (d *Driver) pickLogLeader(partition uint64) *skNode {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var best *skNode
	var bestTerm uint64
	bestIsolated := true
	for _, n := range d.logNodes {
		if d.net.IsNodeKilled(n.id) || d.net.IsNodePaused(n.id) {
			continue
		}
		term, isLeader := n.leaderState(partition)
		if !isLeader {
			continue
		}
		iso := d.net.IsNodeIsolated(n.id)
		if best == nil || (!iso && bestIsolated) || (iso == bestIsolated && term > bestTerm) {
			best = n
			bestTerm = term
			bestIsolated = iso
		}
	}
	return best
}

func (d *Driver) wakePartition(partition uint64) {
	d.mu.RLock()
	nodes := make([]*skNode, 0, len(d.logNodes))
	for _, n := range d.logNodes {
		nodes = append(nodes, n)
	}
	d.mu.RUnlock()
	for _, n := range nodes {
		n.enqueueWake(partition)
	}
}

func (d *Driver) waitForLogLeader(ctx context.Context, partition uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.pickLogLeader(partition) != nil {
			return nil
		}
		d.wakePartition(partition)
		if err := clusterbench.SleepContext(ctx, 15*time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("safekeeper: timed out waiting for log leader on partition %d", partition)
}

// -----------------------------------------------------------------------------
// WAL-Only Safekeeper Raft Node Runtime (Zero TreeDB!)
// -----------------------------------------------------------------------------

type skNode struct {
	id  int
	drv *Driver
	wal *shared.GroupWAL

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	workers         []*skWorker
	activeGroups    atomic.Int64
	quiescentGroups atomic.Int64
	leaderCache     sync.Map

	tailRPCMu      sync.Mutex
	tailRPCClosed  bool
	tailRPCWaiters map[uint64]chan skWireTailResp
}

type skWorker struct {
	id           int
	node         *skNode
	allGroups    map[uint64]*skGroup
	activeGroups map[uint64]*skGroup
	inbox        chan skCmd
	bootDone     chan struct{}
	bootErr      error
	tickPending  atomic.Bool
}

type skGroup struct {
	partition           uint64
	rn                  *raft.RawNode
	storage             *raft.MemoryStorage
	confState           *raftpb.ConfState
	commitIndex         uint64
	appliedIndex        uint64
	leaderCommittedTerm uint64
	lastSnapMeta        *shared.PartitionSnapshotMeta
	walErr              error
	bootstrapped        bool
	active              bool
	idleTicks           int
	pendingProps        map[uint64]*skPropWaiter
	pendingReads        map[uint64]*skReadWaiter
}

type skPropReply struct {
	lsn uint64
	err error
}

type skPropWaiter struct {
	ch chan skPropReply
}

type skReadReply struct {
	lsn uint64
	err error
}

type skReadWaiter struct {
	id           uint64
	reqCtx       []byte
	readIndex    uint64
	hasReadIndex bool
	ticksSince   int
	ch           chan skReadReply
}

type skTailReply struct {
	snapMeta *shared.PartitionSnapshotMeta
	firstIdx uint64
	frames   []logFrame
	err      error
}

type skCmdKind uint8

const (
	skCmdTick skCmdKind = iota + 1
	skCmdWake
	skCmdStep
	skCmdPropose
	skCmdReadIndex
	skCmdReadTail
	skCmdCompact
	skCmdCommitIdx
	skCmdCampaignAll
)

type skCmd struct {
	kind              skCmdKind
	partition         uint64
	msg               *raftpb.Message
	propID            uint64
	payload           []byte
	afterLSN          uint64
	upToLSN           uint64
	requireContiguous bool
	propCh            chan skPropReply
	readCh            chan skReadReply
	tailCh            chan skTailReply
	errCh             chan error
	idxCh             chan uint64
}

func (d *Driver) startLogNode(ctx context.Context, nodeID int, startTick bool) (*skNode, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	walDir := filepath.Join(d.cfg.DataDir, fmt.Sprintf("sk-node-%d", nodeID), "wal")
	wal, recovered, err := shared.OpenGroupWAL(walDir, d.cfg.FSync)
	if err != nil {
		return nil, fmt.Errorf("safekeeper: open wal node %d: %w", nodeID, err)
	}

	recByGroup := make(map[uint64][]shared.WALRecord)
	for _, r := range recovered {
		recByGroup[r.GroupID] = append(recByGroup[r.GroupID], r)
	}

	numWorkers := maxWorkersPerNode
	if d.cfg.Partitions < numWorkers {
		numWorkers = d.cfg.Partitions
	}
	if numWorkers < 1 {
		numWorkers = 1
	}

	nodeCtx, cancel := context.WithCancel(context.Background())
	n := &skNode{
		id:             nodeID,
		drv:            d,
		wal:            wal,
		ctx:            nodeCtx,
		cancel:         cancel,
		workers:        make([]*skWorker, numWorkers),
		tailRPCWaiters: make(map[uint64]chan skWireTailResp),
	}

	for w := 0; w < numWorkers; w++ {
		n.workers[w] = &skWorker{
			id:           w,
			node:         n,
			allGroups:    make(map[uint64]*skGroup),
			activeGroups: make(map[uint64]*skGroup),
			inbox:        make(chan skCmd, 2048),
			bootDone:     make(chan struct{}),
		}
	}

	for p := uint64(1); p <= uint64(d.cfg.Partitions); p++ {
		g, err := n.initGroup(p, recByGroup[p])
		if err != nil {
			cancel()
			_ = wal.Close()
			return nil, err
		}
		w := n.workerFor(p)
		w.allGroups[p] = g
		w.activeGroups[p] = g
		n.activeGroups.Add(1)
	}

	wasKilled := d.net.IsNodeKilled(nodeID)
	d.net.ReviveNode(nodeID)
	if _, err := d.net.RegisterNode(nodeID, n.onWireBatch); err != nil {
		if wasKilled {
			d.net.SeverNode(nodeID)
		}
		cancel()
		_ = wal.Close()
		return nil, err
	}

	for _, w := range n.workers {
		n.wg.Add(1)
		go w.run()
	}
	if startTick {
		if err := n.waitBootDone(ctx); err != nil {
			d.net.UnregisterNode(nodeID)
			if wasKilled {
				d.net.SeverNode(nodeID)
			}
			n.stop()
			return nil, err
		}
		n.startTicking()
	}
	return n, nil
}

func (n *skNode) waitBootDone(ctx context.Context) error {
	for _, w := range n.workers {
		select {
		case <-w.bootDone:
			if w.bootErr != nil {
				return w.bootErr
			}
		case <-n.ctx.Done():
			return errNodeStopped
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (n *skNode) startTicking() {
	n.wg.Add(1)
	go n.tickLoop()
}

func (n *skNode) campaignBootstrapped() {
	for _, w := range n.workers {
		select {
		case w.inbox <- skCmd{kind: skCmdCampaignAll}:
		case <-n.ctx.Done():
			return
		}
	}
}

func (n *skNode) initGroup(partition uint64, walRecs []shared.WALRecord) (*skGroup, error) {
	storage := raft.NewMemoryStorage()
	var (
		lastHS       *raftpb.HardState
		snapIndex    uint64
		snapTerm     uint64
		lastSnapMeta *shared.PartitionSnapshotMeta
	)

	for _, rec := range walRecs {
		switch rec.Type {
		case shared.WALRecordSnapshot, shared.WALRecordLocalSnapshot:
			snap := &raftpb.Snapshot{}
			if err := proto.Unmarshal(rec.Payload, snap); err != nil {
				return nil, err
			}
			if !raft.IsEmptySnap(snap) {
				idx := snap.GetMetadata().GetIndex()
				var preservedTail []*raftpb.Entry
				if rec.Type == shared.WALRecordLocalSnapshot {
					lastIdx, _ := storage.LastIndex()
					firstIdx, _ := storage.FirstIndex()
					if lastIdx > idx && idx+1 >= firstIdx {
						tail, err := storage.Entries(idx+1, lastIdx+1, math.MaxUint64)
						if err != nil {
							return nil, fmt.Errorf("safekeeper: preserve wal suffix above local snapshot %d: %w", idx, err)
						}
						preservedTail = tail
					}
				}
				if err := storage.ApplySnapshot(snap); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
					return nil, err
				}
				if len(preservedTail) > 0 {
					if err := storage.Append(preservedTail); err != nil {
						return nil, fmt.Errorf("safekeeper: restore wal suffix above local snapshot %d: %w", idx, err)
					}
				}
				if idx > snapIndex {
					snapIndex = idx
					snapTerm = snap.GetMetadata().GetTerm()
					if len(snap.GetData()) > 0 {
						var meta shared.PartitionSnapshotMeta
						if err := json.Unmarshal(snap.GetData(), &meta); err == nil {
							lastSnapMeta = &meta
						}
					}
				}
			}
		case shared.WALRecordEntries:
			entries, err := decodeEntries(rec.Payload)
			if err != nil {
				return nil, err
			}
			firstIdx, _ := storage.FirstIndex()
			trimmed := entries[:0]
			for _, e := range entries {
				if e.GetIndex() >= firstIdx {
					trimmed = append(trimmed, e)
				}
			}
			if len(trimmed) > 0 {
				if err := storage.Append(trimmed); err != nil {
					return nil, err
				}
			}
		case shared.WALRecordHardState:
			hs := &raftpb.HardState{}
			if err := proto.Unmarshal(rec.Payload, hs); err != nil {
				return nil, err
			}
			lastHS = hs
		}
	}

	if lastHS != nil {
		if lastHS.GetCommit() < snapIndex {
			lastHS.Commit = proto.Uint64(snapIndex)
		}
		if lastHS.GetTerm() < snapTerm {
			lastHS.Term = proto.Uint64(snapTerm)
		}
		if err := storage.SetHardState(lastHS); err != nil {
			return nil, err
		}
	}

	lastIdx, _ := storage.LastIndex()
	needBootstrap := lastHS == nil && lastIdx == 0 && snapIndex == 0

	cfg := &raft.Config{
		ID:                        uint64(n.id),
		ElectionTick:              electionTick,
		HeartbeatTick:             heartbeatTick,
		Storage:                   storage,
		Applied:                   snapIndex,
		MaxSizePerMsg:             1 << 20,
		MaxInflightMsgs:           256,
		CheckQuorum:               true,
		PreVote:                   true,
		DisableProposalForwarding: true,
		Logger:                    discardLogger{},
	}
	rn, err := raft.NewRawNode(cfg)
	if err != nil {
		return nil, err
	}
	if needBootstrap {
		if err := rn.Bootstrap(n.drv.peers); err != nil {
			return nil, err
		}
	}

	g := &skGroup{
		partition:    partition,
		rn:           rn,
		storage:      storage,
		appliedIndex: snapIndex,
		commitIndex:  snapIndex,
		lastSnapMeta: lastSnapMeta,
		bootstrapped: needBootstrap,
		active:       true,
		pendingProps: make(map[uint64]*skPropWaiter),
		pendingReads: make(map[uint64]*skReadWaiter),
	}
	if lastHS != nil && lastHS.GetCommit() > g.commitIndex {
		g.commitIndex = lastHS.GetCommit()
	}
	if _, cs, err := storage.InitialState(); err == nil && cs != nil && len(cs.Voters) > 0 {
		g.confState = cs
	} else {
		voters := make([]uint64, len(n.drv.peers))
		for i, p := range n.drv.peers {
			voters[i] = p.ID
		}
		g.confState = &raftpb.ConfState{Voters: voters}
	}

	if !needBootstrap && rn.HasReady() {
		rd := rn.Ready()
		if len(rd.CommittedEntries) > 0 {
			applySKCommitted(g, rd.CommittedEntries)
		}
		rn.Advance(rd)
	}
	return g, nil
}

func (n *skNode) workerFor(partition uint64) *skWorker {
	return n.workers[int((partition-1)%uint64(len(n.workers)))]
}

type cachedSKLeader struct {
	isLeader bool
	term     uint64
}

func (n *skNode) leaderState(partition uint64) (uint64, bool) {
	v, ok := n.leaderCache.Load(partition)
	if !ok {
		return 0, false
	}
	info := v.(cachedSKLeader)
	return info.term, info.isLeader
}

func (n *skNode) stop() {
	n.tailRPCMu.Lock()
	n.tailRPCClosed = true
	for id, ch := range n.tailRPCWaiters {
		select {
		case ch <- skWireTailResp{reqID: id, errMsg: errNodeStopped.Error()}:
		default:
		}
		delete(n.tailRPCWaiters, id)
	}
	n.tailRPCMu.Unlock()

	n.cancel()
	n.wg.Wait()
	_ = n.wal.Close()
}

func (n *skNode) tickLoop() {
	defer n.wg.Done()
	t := time.NewTicker(raftTickInterval)
	defer t.Stop()
	for {
		select {
		case <-n.ctx.Done():
			return
		case <-t.C:
			if n.drv.net.IsNodePaused(n.id) {
				continue
			}
			for _, w := range n.workers {
				if !w.tickPending.CompareAndSwap(false, true) {
					continue
				}
				select {
				case w.inbox <- skCmd{kind: skCmdTick}:
				default:
					w.tickPending.Store(false)
				}
			}
		}
	}
}

func (n *skNode) enqueueWake(partition uint64) {
	w := n.workerFor(partition)
	select {
	case w.inbox <- skCmd{kind: skCmdWake, partition: partition}:
	case <-n.ctx.Done():
	default:
	}
}

func (n *skNode) propose(ctx context.Context, partition, propID uint64, payload []byte) (uint64, error) {
	ch := make(chan skPropReply, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- skCmd{kind: skCmdPropose, partition: partition, propID: propID, payload: payload, propCh: ch}:
	case <-n.ctx.Done():
		return 0, errNodeStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep.lsn, rep.err
	case <-n.ctx.Done():
		return 0, clusterbench.ErrAmbiguousWrite
	case <-ctx.Done():
		return 0, clusterbench.ErrAmbiguousWrite
	}
}

func (n *skNode) readIndex(ctx context.Context, partition uint64) (uint64, error) {
	ch := make(chan skReadReply, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- skCmd{kind: skCmdReadIndex, partition: partition, propID: n.drv.reqSeq.Add(1), readCh: ch}:
	case <-n.ctx.Done():
		return 0, errNodeStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep.lsn, rep.err
	case <-n.ctx.Done():
		return 0, errNodeStopped
	case <-ctx.Done():
		return 0, ctx.Err()
	}
}

func (n *skNode) readTail(ctx context.Context, partition, afterLSN, upToLSN uint64, requireContiguous bool) (*shared.PartitionSnapshotMeta, uint64, []logFrame, error) {
	ch := make(chan skTailReply, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- skCmd{kind: skCmdReadTail, partition: partition, afterLSN: afterLSN, upToLSN: upToLSN, requireContiguous: requireContiguous, tailCh: ch}:
	case <-n.ctx.Done():
		return nil, 0, nil, errNodeStopped
	case <-ctx.Done():
		return nil, 0, nil, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep.snapMeta, rep.firstIdx, rep.frames, rep.err
	case <-n.ctx.Done():
		return nil, 0, nil, errNodeStopped
	case <-ctx.Done():
		return nil, 0, nil, ctx.Err()
	}
}

func (n *skNode) compactLog(ctx context.Context, partition, lsn uint64, metaBytes []byte) error {
	ch := make(chan error, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- skCmd{kind: skCmdCompact, partition: partition, upToLSN: lsn, payload: metaBytes, errCh: ch}:
	case <-n.ctx.Done():
		return errNodeStopped
	case <-ctx.Done():
		return ctx.Err()
	}
	select {
	case err := <-ch:
		return err
	case <-n.ctx.Done():
		return errNodeStopped
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (n *skNode) groupCommitIndex(ctx context.Context, partition uint64) uint64 {
	ch := make(chan uint64, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- skCmd{kind: skCmdCommitIdx, partition: partition, idxCh: ch}:
	case <-n.ctx.Done():
		return 0
	case <-ctx.Done():
		return 0
	}
	select {
	case idx := <-ch:
		return idx
	case <-n.ctx.Done():
		return 0
	case <-ctx.Done():
		return 0
	}
}

func (n *skNode) onWireBatch(fromNode int, payload []byte) {
	if len(payload) < 1 {
		return
	}
	switch payload[0] {
	case skWireTypeRaftBatch:
		if len(payload) < 5 {
			return
		}
		count := int(binary.BigEndian.Uint32(payload[1:5]))
		off := 5
		for i := 0; i < count; i++ {
			if off+12 > len(payload) {
				return
			}
			part := binary.BigEndian.Uint64(payload[off : off+8])
			mlen := int(binary.BigEndian.Uint32(payload[off+8 : off+12]))
			off += 12
			if off+mlen > len(payload) {
				return
			}
			msg := &raftpb.Message{}
			if err := proto.Unmarshal(payload[off:off+mlen], msg); err == nil {
				if n.drv.validPartition(part) {
					w := n.workerFor(part)
					select {
					case w.inbox <- skCmd{kind: skCmdStep, partition: part, msg: msg}:
					case <-n.ctx.Done():
						return
					default:
					}
				}
			}
			off += mlen
		}

	case skWireTypeTailReq:
		req, err := decodeWireTailReq(payload)
		if err != nil {
			return
		}
		n.tailRPCMu.Lock()
		if n.tailRPCClosed {
			n.tailRPCMu.Unlock()
			return
		}
		n.wg.Add(1)
		n.tailRPCMu.Unlock()
		go n.handleRemoteTailReq(fromNode, req)

	case skWireTypeTailResp:
		resp, err := decodeWireTailResp(payload)
		if err != nil {
			return
		}
		n.tailRPCMu.Lock()
		ch, ok := n.tailRPCWaiters[resp.reqID]
		if ok {
			delete(n.tailRPCWaiters, resp.reqID)
		}
		n.tailRPCMu.Unlock()
		if ok {
			select {
			case ch <- resp:
			default:
			}
		}
	}
}

func (n *skNode) handleRemoteTailReq(fromNode int, req skWireTailReq) {
	defer n.wg.Done()
	rctx, cancel := context.WithTimeout(n.ctx, 5*time.Second)
	defer cancel()

	var resp skWireTailResp
	resp.reqID = req.reqID

	if !n.drv.validPartition(req.partition) {
		resp.errMsg = clusterbench.ErrInvalidPartition.Error()
		_, _ = n.drv.net.SendChecked(n.id, fromNode, encodeWireTailResp(resp))
		return
	}

	snapMeta, firstIdx, frames, err := n.readTail(rctx, req.partition, req.afterLSN, req.upToLSN, req.requireContiguous)
	if err != nil {
		resp.firstIdx = firstIdx
		resp.errMsg = err.Error()
		resp.compacted = errors.Is(err, raft.ErrCompacted)
		_, _ = n.drv.net.SendChecked(n.id, fromNode, encodeWireTailResp(resp))
		return
	}

	limit := int(req.maxBytes)
	if limit <= 0 || limit > maxPeerBatchFrameBytes-(1<<20) {
		limit = remoteTailChunkBytes
	}

	// Slice frames cleanly into <= limit chunks so large WAL tails paginate
	// well below FaultyNetwork's 64 MiB MaxTransportFrameBytes cap.
	chunkBytes := 128
	splitAt := len(frames)
	for i, fr := range frames {
		itemBytes := 20 + len(fr.cmdBytes)
		if i > 0 && chunkBytes+itemBytes > limit {
			splitAt = i
			break
		}
		chunkBytes += itemBytes
	}
	resp.snapMeta = snapMeta
	resp.firstIdx = firstIdx
	resp.frames = frames[:splitAt]
	if splitAt < len(frames) {
		resp.hasMore = true
		resp.nextAfterLSN = frames[splitAt-1].lsn
	}
	_, _ = n.drv.net.SendChecked(n.id, fromNode, encodeWireTailResp(resp))
}

func (w *skWorker) run() {
	defer w.node.wg.Done()
	defer w.failAllPending()

	dirty := make(map[uint64]*skGroup, len(w.allGroups))
	for part, g := range w.allGroups {
		dirty[part] = g
	}
	w.flushDirty(dirty)
	for _, g := range w.allGroups {
		if g.walErr != nil {
			w.bootErr = g.walErr
			break
		}
	}
	close(w.bootDone)

	for {
		select {
		case <-w.node.ctx.Done():
			return
		case cmd := <-w.inbox:
			w.handleCmd(cmd, dirty)
		drain:
			for i := 0; i < 128; i++ {
				select {
				case next := <-w.inbox:
					w.handleCmd(next, dirty)
				default:
					break drain
				}
			}
			w.flushDirty(dirty)
		}
	}
}

func (w *skWorker) failAllPending() {
	for _, g := range w.allGroups {
		w.node.leaderCache.Store(g.partition, cachedSKLeader{})
		for id, pw := range g.pendingProps {
			pw.ch <- skPropReply{err: clusterbench.ErrAmbiguousWrite}
			delete(g.pendingProps, id)
		}
		for id, rw := range g.pendingReads {
			rw.ch <- skReadReply{err: errNodeStopped}
			delete(g.pendingReads, id)
		}
	}
}

func (w *skWorker) wakeGroup(g *skGroup) {
	if g.active {
		g.idleTicks = 0
		return
	}
	g.active = true
	g.idleTicks = 0
	w.activeGroups[g.partition] = g
	w.node.activeGroups.Add(1)
	w.node.quiescentGroups.Add(-1)
}

func (w *skWorker) handleCmd(cmd skCmd, dirty map[uint64]*skGroup) {
	switch cmd.kind {
	case skCmdTick:
		w.tickPending.Store(false)
		for part, g := range w.activeGroups {
			if g.walErr != nil {
				continue
			}
			g.rn.Tick()
			dirty[part] = g

			st := g.rn.BasicStatus()
			if len(g.pendingReads) > 0 {
				if st.RaftState != raft.StateLeader {
					for id, rw := range g.pendingReads {
						rw.ch <- skReadReply{err: errNotLeader}
						delete(g.pendingReads, id)
					}
				} else if g.leaderCommittedTerm == st.GetTerm() {
					for _, rw := range g.pendingReads {
						if !rw.hasReadIndex {
							rw.ticksSince++
							if rw.ticksSince >= 2 {
								rw.ticksSince = 0
								g.rn.ReadIndex(rw.reqCtx)
							}
						}
					}
				}
			}

			if st.Lead != 0 && len(g.pendingProps) == 0 && len(g.pendingReads) == 0 &&
				g.walErr == nil && g.appliedIndex >= g.commitIndex && g.appliedIndex > 0 {
				g.idleTicks++
				threshold := followerQuiesceTicks
				if st.RaftState == raft.StateLeader {
					threshold = leaderQuiesceTicks
				}
				if g.idleTicks >= threshold {
					canQuiesce := true
					if st.RaftState == raft.StateLeader {
						for _, pr := range g.rn.Status().Progress {
							if pr.Match < g.commitIndex {
								canQuiesce = false
								break
							}
						}
					}
					if canQuiesce {
						g.active = false
						delete(w.activeGroups, part)
						w.node.activeGroups.Add(-1)
						w.node.quiescentGroups.Add(1)
					} else {
						g.idleTicks = 0
					}
				}
			} else {
				g.idleTicks = 0
			}
		}

	case skCmdWake:
		if g, ok := w.allGroups[cmd.partition]; ok && g.walErr == nil {
			w.wakeGroup(g)
			dirty[cmd.partition] = g
		}

	case skCmdStep:
		if g, ok := w.allGroups[cmd.partition]; ok && g.walErr == nil {
			mt := cmd.msg.GetType()
			isPureHeartbeat := mt == raftpb.MsgHeartbeat || mt == raftpb.MsgHeartbeatResp ||
				(mt == raftpb.MsgApp && len(cmd.msg.GetEntries()) == 0) || mt == raftpb.MsgAppResp
			if !isPureHeartbeat || cmd.msg.GetCommit() > g.commitIndex {
				w.wakeGroup(g)
			}
			_ = g.rn.Step(cmd.msg)
			dirty[cmd.partition] = g
		}

	case skCmdPropose:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.propCh <- skPropReply{err: clusterbench.ErrInvalidPartition}
			return
		}
		if len(cmd.payload) > maxSKProposalPayloadBytes {
			cmd.propCh <- skPropReply{err: fmt.Errorf("safekeeper: proposal payload size %d exceeds max %d bytes", len(cmd.payload), maxSKProposalPayloadBytes)}
			return
		}
		if g.walErr != nil {
			cmd.propCh <- skPropReply{err: g.walErr}
			return
		}
		w.wakeGroup(g)
		if g.rn.BasicStatus().RaftState != raft.StateLeader {
			w.node.leaderCache.Store(g.partition, cachedSKLeader{})
			cmd.propCh <- skPropReply{err: errNotLeader}
			return
		}
		if err := g.rn.Propose(cmd.payload); err != nil {
			cmd.propCh <- skPropReply{err: errNotLeader}
			return
		}
		g.pendingProps[cmd.propID] = &skPropWaiter{ch: cmd.propCh}
		dirty[cmd.partition] = g

	case skCmdReadIndex:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.readCh <- skReadReply{err: clusterbench.ErrInvalidPartition}
			return
		}
		if g.walErr != nil {
			cmd.readCh <- skReadReply{err: g.walErr}
			return
		}
		w.wakeGroup(g)
		st := g.rn.BasicStatus()
		if st.RaftState != raft.StateLeader {
			w.node.leaderCache.Store(g.partition, cachedSKLeader{})
			cmd.readCh <- skReadReply{err: errNotLeader}
			return
		}
		reqCtx := make([]byte, 8)
		binary.BigEndian.PutUint64(reqCtx, cmd.propID)
		g.pendingReads[cmd.propID] = &skReadWaiter{id: cmd.propID, reqCtx: reqCtx, ch: cmd.readCh}
		if g.leaderCommittedTerm == st.GetTerm() {
			g.rn.ReadIndex(reqCtx)
		}
		dirty[cmd.partition] = g

	case skCmdReadTail:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.tailCh <- skTailReply{err: clusterbench.ErrInvalidPartition}
			return
		}
		if g.walErr != nil {
			cmd.tailCh <- skTailReply{err: g.walErr}
			return
		}
		if g.commitIndex < cmd.upToLSN {
			cmd.tailCh <- skTailReply{err: fmt.Errorf("safekeeper: node %d commit %d < requested %d", w.node.id, g.commitIndex, cmd.upToLSN)}
			return
		}
		var snapMetaCopy *shared.PartitionSnapshotMeta
		if g.lastSnapMeta != nil {
			cp := *g.lastSnapMeta
			snapMetaCopy = &cp
		}
		firstIdx, err := g.storage.FirstIndex()
		if err != nil {
			cmd.tailCh <- skTailReply{err: err}
			return
		}
		lo := cmd.afterLSN + 1
		if lo < firstIdx {
			if cmd.requireContiguous {
				cmd.tailCh <- skTailReply{
					firstIdx: firstIdx,
					err:      fmt.Errorf("%w: safekeeper log compacted past LSN %d (first retained index %d > %d)", raft.ErrCompacted, cmd.afterLSN, firstIdx, cmd.afterLSN+1),
				}
				return
			}
			lo = firstIdx
		}
		var frames []logFrame
		if lo <= cmd.upToLSN {
			frames, err = readStorageTailEntries(g.storage, lo, cmd.upToLSN, tailReadPageBytes)
			if err != nil {
				cmd.tailCh <- skTailReply{firstIdx: firstIdx, err: err}
				return
			}
		}
		cmd.tailCh <- skTailReply{snapMeta: snapMetaCopy, firstIdx: firstIdx, frames: frames}

	case skCmdCompact:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.errCh <- clusterbench.ErrInvalidPartition
			return
		}
		if g.walErr != nil {
			cmd.errCh <- g.walErr
			return
		}
		w.wakeGroup(g)
		if cmd.upToLSN > 0 {
			snap, err := g.storage.CreateSnapshot(cmd.upToLSN, g.confState, cmd.payload)
			if err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
				cmd.errCh <- err
				return
			}
			if err == nil {
				rawSnap, merr := proto.Marshal(snap)
				if merr != nil {
					cmd.errCh <- merr
					return
				}
				if werr := w.node.wal.Append(w.node.ctx, []shared.WALRecord{{
					GroupID: g.partition,
					Type:    shared.WALRecordLocalSnapshot,
					Payload: rawSnap,
				}}); werr != nil {
					w.haltGroup(g, fmt.Errorf("safekeeper: partition %d persist local snapshot WAL: %w", g.partition, werr))
					cmd.errCh <- g.walErr
					return
				}
				var meta shared.PartitionSnapshotMeta
				if json.Unmarshal(cmd.payload, &meta) == nil {
					g.lastSnapMeta = &meta
				}
				_ = g.storage.Compact(cmd.upToLSN)
			}
		}
		dirty[cmd.partition] = g
		cmd.errCh <- nil

	case skCmdCommitIdx:
		if g, ok := w.allGroups[cmd.partition]; ok {
			cmd.idxCh <- g.commitIndex
		} else {
			cmd.idxCh <- 0
		}

	case skCmdCampaignAll:
		for part, g := range w.allGroups {
			if !g.bootstrapped || g.walErr != nil {
				continue
			}
			st := g.rn.BasicStatus()
			if st.Lead == 0 && st.RaftState != raft.StateLeader {
				w.wakeGroup(g)
				_ = g.rn.Campaign()
				dirty[part] = g
			}
		}
	}
}

func (w *skWorker) haltGroup(g *skGroup, err error) {
	if g.walErr == nil {
		g.walErr = err
	}
	w.node.leaderCache.Store(g.partition, cachedSKLeader{})
	ambErr := fmt.Errorf("%w: %v", clusterbench.ErrAmbiguousWrite, g.walErr)
	for id, pw := range g.pendingProps {
		pw.ch <- skPropReply{err: ambErr}
		delete(g.pendingProps, id)
	}
	for id, rw := range g.pendingReads {
		rw.ch <- skReadReply{err: g.walErr}
		delete(g.pendingReads, id)
	}
}

type peerWireMsg struct {
	part      uint64
	raw       []byte
	snapGroup *skGroup
}

type encodedPeerFrame struct {
	payload    []byte
	snapGroups []*skGroup
}

func (w *skWorker) flushDirty(dirty map[uint64]*skGroup) {
	if len(dirty) == 0 {
		return
	}
	type readyItem struct {
		g  *skGroup
		rd raft.Ready
	}
	items := make([]readyItem, 0, len(dirty))
	var walRecs []shared.WALRecord

	for part, g := range dirty {
		delete(dirty, part)
		if g.walErr != nil {
			w.haltGroup(g, g.walErr)
			continue
		}
		if !g.rn.HasReady() {
			w.updateLeaderCache(g)
			continue
		}
		rd := g.rn.Ready()
		var groupWAL []shared.WALRecord

		if !raft.IsEmptySnap(rd.Snapshot) {
			raw, err := proto.Marshal(rd.Snapshot)
			if err != nil {
				w.haltGroup(g, fmt.Errorf("safekeeper: partition %d marshal snapshot: %w", g.partition, err))
				continue
			}
			groupWAL = append(groupWAL, shared.WALRecord{
				GroupID: g.partition,
				Type:    shared.WALRecordSnapshot,
				Payload: raw,
			})
		}
		if len(rd.Entries) > 0 {
			chunks, err := encodeEntryChunks(rd.Entries, shared.MaxWALRecordPayloadBytes)
			if err != nil {
				w.haltGroup(g, fmt.Errorf("safekeeper: partition %d encode entries: %w", g.partition, err))
				continue
			}
			for _, chunk := range chunks {
				groupWAL = append(groupWAL, shared.WALRecord{
					GroupID: g.partition,
					Type:    shared.WALRecordEntries,
					Payload: chunk,
				})
			}
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			raw, err := proto.Marshal(rd.HardState)
			if err != nil {
				w.haltGroup(g, fmt.Errorf("safekeeper: partition %d marshal hardstate: %w", g.partition, err))
				continue
			}
			groupWAL = append(groupWAL, shared.WALRecord{
				GroupID: g.partition,
				Type:    shared.WALRecordHardState,
				Payload: raw,
			})
		}

		walRecs = append(walRecs, groupWAL...)
		items = append(items, readyItem{g: g, rd: rd})
	}

	if len(items) == 0 {
		return
	}
	if len(walRecs) > 0 {
		if err := w.node.wal.Append(w.node.ctx, walRecs); err != nil {
			// Never silently drop taken Ready batches on WAL append failure:
			// halt every affected group and settle all pending requests!
			for _, it := range items {
				w.haltGroup(it.g, fmt.Errorf("safekeeper: partition %d wal append failed: %w", it.g.partition, err))
			}
			return
		}
	}

	peerBatches := make(map[int][]peerWireMsg)
	for _, it := range items {
		g, rd := it.g, it.rd

		if !raft.IsEmptySnap(rd.Snapshot) {
			_ = g.storage.ApplySnapshot(rd.Snapshot)
			if cs := rd.Snapshot.GetMetadata().GetConfState(); cs != nil {
				g.confState = cs
			}
			if idx := rd.Snapshot.GetMetadata().GetIndex(); idx > g.appliedIndex {
				g.appliedIndex = idx
			}
			if idx := rd.Snapshot.GetMetadata().GetIndex(); idx > g.commitIndex {
				g.commitIndex = idx
			}
			if len(rd.Snapshot.GetData()) > 0 {
				var meta shared.PartitionSnapshotMeta
				if json.Unmarshal(rd.Snapshot.GetData(), &meta) == nil {
					g.lastSnapMeta = &meta
				}
			}
		}
		if len(rd.Entries) > 0 {
			_ = g.storage.Append(rd.Entries)
		}
		if !raft.IsEmptyHardState(rd.HardState) {
			_ = g.storage.SetHardState(rd.HardState)
			if c := rd.HardState.GetCommit(); c > g.commitIndex {
				g.commitIndex = c
			}
		}

		for _, m := range rd.Messages {
			to := m.GetTo()
			if to == 0 || int(to) == w.node.id {
				continue
			}
			if raw, err := proto.Marshal(m); err == nil {
				dst := int(to)
				var sg *skGroup
				if m.GetType() == raftpb.MsgSnap {
					sg = g
				}
				peerBatches[dst] = append(peerBatches[dst], peerWireMsg{part: g.partition, raw: raw, snapGroup: sg})
			} else if m.GetType() == raftpb.MsgSnap {
				g.rn.ReportSnapshot(to, raft.SnapshotFailure)
			}
		}

		if len(rd.CommittedEntries) > 0 {
			applySKCommitted(g, rd.CommittedEntries)
		}

		for _, rs := range rd.ReadStates {
			if len(rs.RequestCtx) == 8 {
				rid := binary.BigEndian.Uint64(rs.RequestCtx)
				if rw, ok := g.pendingReads[rid]; ok {
					rw.readIndex = rs.Index
					rw.hasReadIndex = true
				}
			}
		}
		for id, rw := range g.pendingReads {
			if rw.hasReadIndex && g.appliedIndex >= rw.readIndex {
				rw.ch <- skReadReply{lsn: rw.readIndex}
				delete(g.pendingReads, id)
			}
		}

		g.rn.Advance(rd)
		if !w.updateLeaderCache(g) {
			if len(g.pendingProps) > 0 {
				st := g.rn.BasicStatus()
				ambErr := fmt.Errorf("%w: leader lost (state=%v term=%d lead=%d)", clusterbench.ErrAmbiguousWrite, st.RaftState, st.GetTerm(), st.Lead)
				for id, pw := range g.pendingProps {
					pw.ch <- skPropReply{err: ambErr}
					delete(g.pendingProps, id)
				}
			}
			for id, rw := range g.pendingReads {
				rw.ch <- skReadReply{err: errNotLeader}
				delete(g.pendingReads, id)
			}
		}
	}

	for dst, msgs := range peerBatches {
		for _, frame := range encodePeerBatchFrames(msgs, maxPeerBatchFrameBytes) {
			accepted, err := w.node.drv.net.SendChecked(w.node.id, dst, frame.payload)
			if len(frame.snapGroups) > 0 {
				status := raft.SnapshotFinish
				if err != nil || !accepted {
					status = raft.SnapshotFailure
				}
				for _, sg := range frame.snapGroups {
					sg.rn.ReportSnapshot(uint64(dst), status)
				}
			}
		}
	}
}

func encodePeerBatchFrames(msgs []peerWireMsg, maxFrameBytes int) []encodedPeerFrame {
	if len(msgs) == 0 {
		return nil
	}
	if maxFrameBytes <= 17 {
		maxFrameBytes = maxPeerBatchFrameBytes
	}
	var frames []encodedPeerFrame
	start := 0
	for start < len(msgs) {
		total := 5 // 1B skWireTypeRaftBatch + 4B count
		end := start
		for end < len(msgs) {
			itemBytes := 12 + len(msgs[end].raw)
			if end > start && total+itemBytes > maxFrameBytes {
				break
			}
			total += itemBytes
			end++
		}
		buf := make([]byte, total)
		buf[0] = skWireTypeRaftBatch
		binary.BigEndian.PutUint32(buf[1:5], uint32(end-start))
		off := 5
		var snapGroups []*skGroup
		for i := start; i < end; i++ {
			m := msgs[i]
			binary.BigEndian.PutUint64(buf[off:off+8], m.part)
			binary.BigEndian.PutUint32(buf[off+8:off+12], uint32(len(m.raw)))
			off += 12
			copy(buf[off:off+len(m.raw)], m.raw)
			off += len(m.raw)
			if m.snapGroup != nil {
				snapGroups = append(snapGroups, m.snapGroup)
			}
		}
		frames = append(frames, encodedPeerFrame{payload: buf, snapGroups: snapGroups})
		start = end
	}
	return frames
}

func (w *skWorker) updateLeaderCache(g *skGroup) bool {
	if g.walErr != nil {
		w.node.leaderCache.Store(g.partition, cachedSKLeader{})
		return false
	}
	st := g.rn.BasicStatus()
	isLeader := st.RaftState == raft.StateLeader
	w.node.leaderCache.Store(g.partition, cachedSKLeader{isLeader: isLeader, term: st.GetTerm()})
	return isLeader
}

func applySKCommitted(g *skGroup, entries []*raftpb.Entry) {
	for _, e := range entries {
		idx := e.GetIndex()
		if idx <= g.appliedIndex {
			continue
		}
		switch e.GetType() {
		case raftpb.EntryConfChange:
			cc := &raftpb.ConfChange{}
			if proto.Unmarshal(e.GetData(), cc) == nil {
				if cs := g.rn.ApplyConfChange(cc); cs != nil {
					g.confState = cs
				}
			}
		case raftpb.EntryConfChangeV2:
			cc := &raftpb.ConfChangeV2{}
			if proto.Unmarshal(e.GetData(), cc) == nil {
				if cs := g.rn.ApplyConfChange(cc); cs != nil {
					g.confState = cs
				}
			}
		case raftpb.EntryNormal:
			data := e.GetData()
			if len(data) >= 8 {
				propID := binary.BigEndian.Uint64(data[0:8])
				if pw, ok := g.pendingProps[propID]; ok {
					pw.ch <- skPropReply{lsn: idx}
					delete(g.pendingProps, propID)
				}
			}
		}
		g.appliedIndex = idx
		if idx > g.commitIndex {
			g.commitIndex = idx
		}
		if term := e.GetTerm(); term > g.leaderCommittedTerm {
			g.leaderCommittedTerm = term
		}
	}
}

func encodeEntryChunks(entries []*raftpb.Entry, maxPayloadBytes int) ([][]byte, error) {
	if len(entries) == 0 {
		return nil, nil
	}
	if maxPayloadBytes <= 0 {
		maxPayloadBytes = shared.MaxWALRecordPayloadBytes
	}
	var (
		chunks   [][]byte
		curRaws  [][]byte
		curTotal = 4
	)
	flush := func() {
		if len(curRaws) == 0 {
			return
		}
		buf := make([]byte, curTotal)
		binary.BigEndian.PutUint32(buf[0:4], uint32(len(curRaws)))
		off := 4
		for _, b := range curRaws {
			binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(b)))
			off += 4
			copy(buf[off:off+len(b)], b)
			off += len(b)
		}
		chunks = append(chunks, buf)
		curRaws = curRaws[:0]
		curTotal = 4
	}
	for _, e := range entries {
		b, err := proto.Marshal(e)
		if err != nil {
			return nil, err
		}
		itemBytes := 4 + len(b)
		if 4+itemBytes > maxPayloadBytes {
			return nil, fmt.Errorf("single Raft entry (%d bytes) exceeds WAL max payload %d bytes", 4+itemBytes, maxPayloadBytes)
		}
		if len(curRaws) > 0 && curTotal+itemBytes > maxPayloadBytes {
			flush()
		}
		curRaws = append(curRaws, b)
		curTotal += itemBytes
	}
	flush()
	return chunks, nil
}

func readStorageTailEntries(storage *raft.MemoryStorage, lo, upToLSN, maxPageBytes uint64) ([]logFrame, error) {
	if maxPageBytes == 0 {
		maxPageBytes = tailReadPageBytes
	}
	firstAvail, err := storage.FirstIndex()
	if err != nil {
		return nil, err
	}
	if lo < firstAvail {
		return nil, fmt.Errorf("safekeeper: requested tail lo=%d < storage FirstIndex=%d: %w", lo, firstAvail, raft.ErrCompacted)
	}
	lastAvail, err := storage.LastIndex()
	if err != nil {
		return nil, err
	}
	if upToLSN > lastAvail {
		return nil, fmt.Errorf("safekeeper: requested tail upToLSN=%d > storage LastIndex=%d: %w", upToLSN, lastAvail, raft.ErrUnavailable)
	}
	var frames []logFrame
	cur := lo
	for cur <= upToLSN {
		entries, err := storage.Entries(cur, upToLSN+1, maxPageBytes)
		if err != nil {
			return nil, err
		}
		if len(entries) == 0 {
			return nil, fmt.Errorf("safekeeper: storage.Entries(%d, %d) stopped short of target LSN %d", cur, upToLSN+1, upToLSN)
		}
		var lastIdx uint64
		for _, e := range entries {
			idx := e.GetIndex()
			expected := cur
			if lastIdx != 0 {
				expected = lastIdx + 1
			}
			if idx != expected {
				return nil, fmt.Errorf("safekeeper: non-contiguous Raft entry index %d (expected %d)", idx, expected)
			}
			lastIdx = idx
			data := e.GetData()
			if e.GetType() == raftpb.EntryNormal && len(data) >= 8 {
				propID := binary.BigEndian.Uint64(data[0:8])
				cb := append([]byte(nil), data[8:]...)
				frames = append(frames, logFrame{lsn: idx, propID: propID, cmdBytes: cb})
			}
		}
		if lastIdx < cur {
			return nil, fmt.Errorf("safekeeper: storage.Entries(%d, %d) made no progress (lastIdx=%d)", cur, upToLSN+1, lastIdx)
		}
		cur = lastIdx + 1
	}
	return frames, nil
}

func decodeEntries(raw []byte) ([]*raftpb.Entry, error) {
	if len(raw) < 4 {
		return nil, errors.New("truncated entry batch")
	}
	n := int(binary.BigEndian.Uint32(raw[0:4]))
	out := make([]*raftpb.Entry, 0, n)
	off := 4
	for i := 0; i < n; i++ {
		if off+4 > len(raw) {
			return nil, errors.New("truncated entry len")
		}
		el := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+el > len(raw) {
			return nil, errors.New("truncated entry body")
		}
		e := &raftpb.Entry{}
		if err := proto.Unmarshal(raw[off:off+el], e); err != nil {
			return nil, err
		}
		out = append(out, e)
		off += el
	}
	return out, nil
}

type discardLogger struct{}

func (discardLogger) Debug(...interface{})            {}
func (discardLogger) Debugf(string, ...interface{})   {}
func (discardLogger) Error(...interface{})            {}
func (discardLogger) Errorf(string, ...interface{})   {}
func (discardLogger) Info(...interface{})             {}
func (discardLogger) Infof(string, ...interface{})    {}
func (discardLogger) Warning(...interface{})          {}
func (discardLogger) Warningf(string, ...interface{}) {}
func (discardLogger) Fatal(...interface{})            {}
func (discardLogger) Fatalf(string, ...interface{})   {}
func (discardLogger) Panic(...interface{})            {}
func (discardLogger) Panicf(string, ...interface{})   {}
