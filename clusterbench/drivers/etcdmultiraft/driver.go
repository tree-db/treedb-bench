// Package etcdmultiraft implements a genuine event-driven Multi-Raft driver
// backed by go.etcd.io/raft/v3 (raft.RawNode), a fixed sharded worker pool with
// zero goroutines per idle group, automatic group quiescence, coalesced
// per-peer message batching over clusterbench.FaultyNetwork, a shared
// group-commit WAL per node, TreeDB storage, ReadIndex linearizable reads, and
// treedb.dev/objstore immutable snapshot transfer via S3Sim.
package etcdmultiraft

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

const DriverName = "etcd-multiraft"

func init() {
	clusterbench.RegisterDriver(DriverName, func() clusterbench.ClusterDriver {
		return New()
	})
}

var (
	errNotLeader   = errors.New("etcdmultiraft: node is not leader")
	errNodeStopped = errors.New("etcdmultiraft: node stopped")
)

const (
	raftTickInterval     = 10 * time.Millisecond
	electionTick         = 20 // 200ms base election timeout (above real fsync p99)
	heartbeatTick        = 4  // 40ms heartbeat interval
	followerQuiesceTicks = 25 // 250ms idle -> followers quiesce first while leader still heartbeats
	leaderQuiesceTicks   = 40 // 400ms idle -> leader quiesces after followers have quiesced
	maxWorkersPerNode    = 16
	// Cap individual Raft proposals safely below FaultyNetwork's 64 MiB frame
	// limit (and shared.MaxWALRecordPayloadBytes) so a single replicated
	// MsgApp + WAL entry can never exceed transport or WAL framing limits.
	maxRaftProposalPayloadBytes = 32 << 20
	// Split coalesced outbound peer message batches below FaultyNetwork's
	// 64 MiB transport frame ceiling with 1 MiB framing headroom.
	maxPeerBatchFrameBytes = clusterbench.MaxTransportFrameBytes - (1 << 20)
)

// Driver implements clusterbench.ClusterDriver using go.etcd.io/raft/v3 RawNode.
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
	nodes       map[int]*raftNode
	peers       []raft.Peer
	reqSeq      atomic.Uint64
}

// New constructs an unstarted etcd-multiraft ClusterDriver.
func New() *Driver {
	return &Driver{}
}

func (d *Driver) Name() string { return DriverName }

func (d *Driver) Start(ctx context.Context, cfg clusterbench.ClusterConfig) error {
	cfg = cfg.Normalized()
	ownDataDir := ""
	if cfg.DataDir == "" {
		tmp, err := os.MkdirTemp("", "etcdmultiraft-*")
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
		return errors.New("etcdmultiraft: already started")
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
	d.nodes = make(map[int]*raftNode, cfg.Nodes)
	d.peers = make([]raft.Peer, cfg.Nodes)
	for i := 0; i < cfg.Nodes; i++ {
		d.peers[i] = raft.Peer{ID: uint64(i + 1)}
	}
	d.started = true
	d.mu.Unlock()

	initialLeader := 0
	if raw := cfg.Extra["initial_leader"]; raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 1 && v <= cfg.Nodes {
			initialLeader = v
		}
	}

	for id := 1; id <= cfg.Nodes; id++ {
		n, err := d.startNode(ctx, id, false)
		if err != nil {
			_ = d.Close()
			return err
		}
		d.mu.Lock()
		d.nodes[id] = n
		d.mu.Unlock()
	}

	// Wait for all nodes to persist & apply bootstrap ConfChange entries so
	// hasUnappliedConfChanges is false across the cluster before campaigning.
	d.mu.RLock()
	startedNodes := make([]*raftNode, 0, len(d.nodes))
	for id := 1; id <= cfg.Nodes; id++ {
		if n := d.nodes[id]; n != nil {
			startedNodes = append(startedNodes, n)
		}
	}
	initNode := d.nodes[initialLeader]
	d.mu.RUnlock()

	for _, n := range startedNodes {
		if err := n.waitBootDone(ctx); err != nil {
			_ = d.Close()
			return err
		}
	}
	// Campaign on the intended initial leader AFTER bootstrap ConfChanges are
	// applied and all peers are registered on FaultyNetwork.
	if initNode != nil {
		initNode.campaignBootstrapped()
	}
	for _, n := range startedNodes {
		n.startTicking()
	}

	// Wait briefly for initial leader election on partition 1 so fast callers
	// don't race against bootstrap startup.
	if err := d.waitForLeader(ctx, 1, 5*time.Second); err != nil {
		// Non-fatal if context cancelled; otherwise return cleanly.
		if ctx.Err() != nil {
			return ctx.Err()
		}
	}
	return nil
}

func (d *Driver) validPartition(partition uint64) bool {
	return partition >= 1 && d.cfg.Partitions > 0 && partition <= uint64(d.cfg.Partitions)
}

func (d *Driver) startNode(ctx context.Context, nodeID int, startTick bool) (*raftNode, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	nodeDir := filepath.Join(d.cfg.DataDir, fmt.Sprintf("node-%d", nodeID))
	dbDir := filepath.Join(nodeDir, "treedb")
	walDir := filepath.Join(nodeDir, "wal")
	snapDir := filepath.Join(nodeDir, "snapwork")
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		return nil, err
	}

	db, err := shared.OpenTreeDB(dbDir, false)
	if err != nil {
		return nil, fmt.Errorf("etcdmultiraft: open treedb node %d: %w", nodeID, err)
	}
	wal, recovered, err := shared.OpenGroupWAL(walDir, d.cfg.FSync)
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("etcdmultiraft: open wal node %d: %w", nodeID, err)
	}

	// Bucket recovered WAL records by partition ID.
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
	n := &raftNode{
		id:          nodeID,
		drv:         d,
		nodeDir:     nodeDir,
		snapWorkDir: snapDir,
		db:          db,
		wal:         wal,
		partHealth:  make([]partHealth, d.cfg.Partitions),
		ctx:         nodeCtx,
		cancel:      cancel,
		workers:     make([]*raftWorker, numWorkers),
	}

	for w := 0; w < numWorkers; w++ {
		n.workers[w] = &raftWorker{
			id:           w,
			node:         n,
			allGroups:    make(map[uint64]*raftGroup),
			activeGroups: make(map[uint64]*raftGroup),
			inbox:        make(chan workerCmd, 2048),
			bootDone:     make(chan struct{}),
		}
	}

	for p := uint64(1); p <= uint64(d.cfg.Partitions); p++ {
		g, err := n.initGroup(ctx, p, recByGroup[p])
		if err != nil {
			cancel()
			_ = wal.Close()
			_ = db.Close()
			return nil, fmt.Errorf("etcdmultiraft: init node %d part %d: %w", nodeID, p, err)
		}
		w := n.workerFor(p)
		w.allGroups[p] = g
		w.activeGroups[p] = g
		n.activeGroups.Add(1)
	}

	// Register TCP receiver on FaultyNetwork before starting workers.
	wasKilled := d.net.IsNodeKilled(nodeID)
	d.net.ReviveNode(nodeID)
	if _, err := d.net.RegisterNode(nodeID, n.onWireBatch); err != nil {
		if wasKilled {
			d.net.SeverNode(nodeID)
		}
		cancel()
		_ = wal.Close()
		_ = db.Close()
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

func (n *raftNode) waitBootDone(ctx context.Context) error {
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

func (n *raftNode) startTicking() {
	n.wg.Add(1)
	go n.tickLoop()
}

func (n *raftNode) campaignBootstrapped() {
	for _, w := range n.workers {
		select {
		case w.inbox <- workerCmd{kind: cmdCampaignAll}:
		case <-n.ctx.Done():
			return
		}
	}
}

func (n *raftNode) initGroup(ctx context.Context, partition uint64, walRecs []shared.WALRecord) (*raftGroup, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}
	storage := raft.NewMemoryStorage()
	var (
		lastHS       *raftpb.HardState
		snapIndex    uint64
		snapTerm     uint64
		lastSnapMeta *shared.PartitionSnapshotMeta
	)

	// Read persisted appliedIndex and restoring_snap intent marker from TreeDB.
	// If restoring_snap is present, a prior crash interrupted snapshot
	// restoration after clearing partition keys: ignore the stale applied_idx,
	// clear any partial partition data, and force full snapshot restore or full
	// WAL replay from index 1 (failing closed if neither is possible).
	appliedKey := shared.MetaKey("applied_idx", partition)
	restoringKey := shared.MetaKey("restoring_snap", partition)
	_, restoringDirty, err := shared.TreeDBGet(n.db, restoringKey)
	if err != nil {
		return nil, fmt.Errorf("read restoring_snap marker for partition %d: %w", partition, err)
	}
	var persistedApplied uint64
	if restoringDirty {
		n.setPartitionRestoring(partition, true)
		if err := shared.ClearPartitionRange(n.db, partition); err != nil {
			return nil, fmt.Errorf("clear interrupted snapshot partition %d: %w", partition, err)
		}
		if err := n.db.Delete(appliedKey); err != nil {
			return nil, fmt.Errorf("clear stale applied_idx for partition %d: %w", partition, err)
		}
	} else if rawIdx, found, err := shared.TreeDBGet(n.db, appliedKey); err != nil {
		return nil, fmt.Errorf("read persisted applied_idx for partition %d: %w", partition, err)
	} else if found {
		if idx, ok := shared.DecodeUint64(rawIdx); ok {
			persistedApplied = idx
		}
	}

	// Replay WAL records into MemoryStorage in exact write order.
	for _, rec := range walRecs {
		switch rec.Type {
		case shared.WALRecordSnapshot, shared.WALRecordLocalSnapshot:
			snap := &raftpb.Snapshot{}
			if err := proto.Unmarshal(rec.Payload, snap); err != nil {
				return nil, fmt.Errorf("unmarshal wal snapshot: %w", err)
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
							return nil, fmt.Errorf("preserve wal suffix above local snapshot %d: %w", idx, err)
						}
						preservedTail = tail
					}
				}
				if err := storage.ApplySnapshot(snap); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
					return nil, fmt.Errorf("apply wal snapshot: %w", err)
				}
				if len(preservedTail) > 0 {
					if err := storage.Append(preservedTail); err != nil {
						return nil, fmt.Errorf("restore wal suffix above local snapshot %d: %w", idx, err)
					}
				}
				if idx > snapIndex {
					snapIndex = idx
					snapTerm = snap.GetMetadata().GetTerm()
					if len(snap.GetData()) > 0 {
						var meta shared.PartitionSnapshotMeta
						if err := json.Unmarshal(snap.GetData(), &meta); err != nil {
							return nil, fmt.Errorf("decode wal snapshot meta for partition %d: %w", partition, err)
						}
						if meta.Prefix == "" {
							return nil, fmt.Errorf("wal snapshot meta for partition %d has empty prefix", partition)
						}
						lastSnapMeta = &meta
					}
				}
			}
		case shared.WALRecordEntries:
			entries, err := decodeEntries(rec.Payload)
			if err != nil {
				return nil, fmt.Errorf("decode wal entries: %w", err)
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
					return nil, fmt.Errorf("append wal entries: %w", err)
				}
			}
		case shared.WALRecordHardState:
			hs := &raftpb.HardState{}
			if err := proto.Unmarshal(rec.Payload, hs); err != nil {
				return nil, fmt.Errorf("unmarshal wal hardstate: %w", err)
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
			return nil, fmt.Errorf("set wal hardstate: %w", err)
		}
	}

	// If a persisted snapshot covers entries beyond TreeDB's persisted
	// applied_idx (or if a prior restore was interrupted mid-flight), restore it
	// before replaying the Raft WAL tail on both Start and RestartNode; fail
	// closed if restoration fails rather than starting with stale/missing state.
	if lastSnapMeta != nil && (restoringDirty || snapIndex > persistedApplied) {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		n.setPartitionRestoring(partition, true)
		if err := n.db.Set(restoringKey, shared.EncodeUint64(snapIndex)); err != nil {
			return nil, fmt.Errorf("persist restoring_snap marker for partition %d: %w", partition, err)
		}
		rctx, cancel := context.WithTimeout(ctx, 30*time.Second)
		_, restErr := shared.RestorePartitionSnapshotWithClient(rctx, n.db, partition, n.drv.objStoreURL, lastSnapMeta.Prefix, n.snapWorkDir, n.drv.s3Client.HTTP)
		cancel()
		if restErr != nil {
			return nil, fmt.Errorf("restore persisted snapshot %q: %w", lastSnapMeta.Prefix, restErr)
		}
		b := n.db.NewBatch()
		if err := b.Set(appliedKey, shared.EncodeUint64(snapIndex)); err != nil {
			_ = b.Close()
			return nil, fmt.Errorf("batch set restored snapshot applied_idx %d: %w", snapIndex, err)
		}
		if err := b.Delete(restoringKey); err != nil {
			_ = b.Close()
			return nil, fmt.Errorf("batch delete restoring_snap marker for partition %d: %w", partition, err)
		}
		werr := b.Write()
		_ = b.Close()
		if werr != nil {
			return nil, fmt.Errorf("persist restored snapshot applied_idx %d: %w", snapIndex, werr)
		}
		n.setPartitionRestoring(partition, false)
		restoringDirty = false
		persistedApplied = snapIndex
	} else if restoringDirty {
		// No persisted snapshot in WAL: we can only recover cleanly if the WAL
		// retains the complete log from index 1 (snapIndex == 0 && firstIdx == 1).
		firstIdx, _ := storage.FirstIndex()
		if snapIndex > 0 || firstIdx > 1 {
			return nil, fmt.Errorf("partition %d interrupted mid-snapshot restore with no recoverable snapshot (snapIndex=%d firstIdx=%d)", partition, snapIndex, firstIdx)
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
		return nil, fmt.Errorf("NewRawNode: %w", err)
	}
	if needBootstrap {
		if err := rn.Bootstrap(n.drv.peers); err != nil {
			return nil, fmt.Errorf("Bootstrap: %w", err)
		}
	}

	g := &raftGroup{
		partition:             partition,
		rn:                    rn,
		storage:               storage,
		appliedIndex:          snapIndex,
		persistedAppliedIndex: persistedApplied,
		bootstrapped:          needBootstrap,
		active:                true,
		pendingProps:          make(map[uint64]*propWaiter),
		pendingReads:          make(map[uint64]*readWaiter),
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

	// When reopening an existing WAL (via RestartNode or Start against an
	// existing DataDir), drain all initial committed Ready batches synchronously
	// so all previously committed ConfChange and KV entries from
	// (snapIndex .. hs.Commit] are applied to local TreeDB before workers begin
	// serving traffic.
	for !needBootstrap && rn.HasReady() {
		rd := rn.Ready()
		if len(rd.CommittedEntries) == 0 {
			rn.Advance(rd)
			break
		}
		if err := n.applyEntriesToGroup(g, rd.CommittedEntries); err != nil {
			return nil, fmt.Errorf("recovery replay: %w", err)
		}
		rn.Advance(rd)
	}
	if restoringDirty {
		if lastHS != nil && g.appliedIndex < lastHS.GetCommit() {
			return nil, fmt.Errorf("partition %d recovery replay stopped at %d before commit %d", partition, g.appliedIndex, lastHS.GetCommit())
		}
		if err := n.db.Delete(restoringKey); err != nil {
			return nil, fmt.Errorf("clear restoring_snap marker after WAL replay for partition %d: %w", partition, err)
		}
		n.setPartitionRestoring(partition, false)
	}

	return g, nil
}

// -----------------------------------------------------------------------------
// ClusterDriver Operations
// -----------------------------------------------------------------------------

func (d *Driver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	_, err := d.proposeCommand(ctx, shared.Command{
		Op:        shared.CmdPut,
		Partition: partition,
		Key:       key,
		Val:       val,
	})
	return err
}

func (d *Driver) Delete(ctx context.Context, partition uint64, key []byte) error {
	_, err := d.proposeCommand(ctx, shared.Command{
		Op:        shared.CmdDelete,
		Partition: partition,
		Key:       key,
	})
	return err
}

// CAS implements clusterbench.CASDriver atomically inside Raft apply.
func (d *Driver) CAS(ctx context.Context, partition uint64, key []byte, expectedExists bool, expectedVal, newVal []byte) (bool, []byte, bool, error) {
	res, err := d.proposeCommand(ctx, shared.Command{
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

// TxnAppend implements clusterbench.AppendTxnDriver atomically inside Raft apply.
func (d *Driver) TxnAppend(ctx context.Context, partition uint64, ops []clusterbench.TxnAppendOp) ([]clusterbench.TxnAppendOp, error) {
	if err := shared.ValidateTxnAppendOps(ops); err != nil {
		return nil, err
	}
	res, err := d.proposeCommand(ctx, shared.Command{
		Op:        shared.CmdTxnAppend,
		Partition: partition,
		TxnOps:    ops,
	})
	if err != nil {
		return nil, err
	}
	return res.TxnResults, nil
}

func (d *Driver) proposeCommand(ctx context.Context, cmd shared.Command) (shared.CommandResult, error) {
	if !d.validPartition(cmd.Partition) {
		return shared.CommandResult{}, clusterbench.ErrInvalidPartition
	}
	propID := d.reqSeq.Add(1)
	cmdBytes := shared.EncodeCommand(cmd)
	payload := make([]byte, 8+len(cmdBytes))
	binary.BigEndian.PutUint64(payload[0:8], propID)
	copy(payload[8:], cmdBytes)
	if len(payload) > maxRaftProposalPayloadBytes {
		return shared.CommandResult{}, fmt.Errorf("etcdmultiraft: proposal payload size %d exceeds max %d bytes", len(payload), maxRaftProposalPayloadBytes)
	}

	// Wake partition across live nodes in case it had quiesced.
	d.wakePartition(cmd.Partition)

	for {
		if ctx.Err() != nil {
			return shared.CommandResult{}, ctx.Err()
		}
		leader := d.pickLeaderNode(cmd.Partition)
		if leader == nil {
			if err := clusterbench.SleepContext(ctx, 15*time.Millisecond); err != nil {
				return shared.CommandResult{}, err
			}
			d.wakePartition(cmd.Partition)
			continue
		}

		res, err := leader.propose(ctx, cmd.Partition, propID, payload)
		if err == nil {
			return res, nil
		}
		if errors.Is(err, errNotLeader) || errors.Is(err, errNodeStopped) {
			// Safe to retry: proposal was never submitted to Raft!
			if serr := clusterbench.SleepContext(ctx, 15*time.Millisecond); serr != nil {
				return shared.CommandResult{}, serr
			}
			d.wakePartition(cmd.Partition)
			continue
		}
		// Proposal entered Raft before timeout/leadership change -> ambiguous!
		return shared.CommandResult{}, err
	}
}

func (d *Driver) Get(ctx context.Context, partition uint64, key []byte, consistency clusterbench.ReadConsistency) ([]byte, bool, error) {
	if !d.validPartition(partition) {
		return nil, false, clusterbench.ErrInvalidPartition
	}
	if consistency == clusterbench.ReadEventual {
		n := d.pickAnyLiveNode(partition)
		if n == nil {
			return nil, false, errors.New("etcdmultiraft: no live node")
		}
		return n.readLocal(partition, key)
	}

	// ReadLinearizable via Raft ReadIndex on leader.
	d.wakePartition(partition)
	for {
		if ctx.Err() != nil {
			return nil, false, ctx.Err()
		}
		leader := d.pickLeaderNode(partition)
		if leader == nil {
			if err := clusterbench.SleepContext(ctx, 15*time.Millisecond); err != nil {
				return nil, false, err
			}
			d.wakePartition(partition)
			continue
		}
		val, found, err := leader.linearizableRead(ctx, partition, key)
		if err == nil {
			return val, found, nil
		}
		if errors.Is(err, errNotLeader) || errors.Is(err, errNodeStopped) {
			if serr := clusterbench.SleepContext(ctx, 15*time.Millisecond); serr != nil {
				return nil, false, serr
			}
			d.wakePartition(partition)
			continue
		}
		return nil, false, err
	}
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
	n := d.nodes[nodeID]
	delete(d.nodes, nodeID)
	d.mu.Unlock()

	// Sever TCP connections immediately so surviving peers notice instantly.
	d.net.SeverNode(nodeID)
	d.net.UnregisterNode(nodeID)
	if n != nil {
		n.stop()
	}

	// Wake all partitions on surviving nodes so quiescent groups elect new leaders promptly.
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
	existing := d.nodes[nodeID]
	d.mu.RUnlock()
	if existing != nil {
		return nil
	}

	n, err := d.startNode(ctx, nodeID, true)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		n.stop()
		return clusterbench.ErrClosed
	}
	d.nodes[nodeID] = n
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

// Optional Jepsen Nemesis fault-control extensions.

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
	if n := d.pickLeaderNode(partition); n != nil {
		return n.id, true
	}
	return 0, false
}

// GetFromNode implements clusterbench.ReplicaVerifyDriver by reading directly
// from nodeID's local TreeDB for partition.
func (d *Driver) GetFromNode(ctx context.Context, nodeID int, partition uint64, key []byte) ([]byte, bool, error) {
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return nil, false, clusterbench.ErrNotStarted
	}
	if !d.validPartition(partition) {
		d.mu.RUnlock()
		return nil, false, clusterbench.ErrInvalidPartition
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return nil, false, clusterbench.ErrInvalidNode
	}
	n := d.nodes[nodeID]
	d.mu.RUnlock()
	if n == nil {
		return nil, false, errNodeStopped
	}
	return n.readLocal(partition, key)
}

// TriggerSnapshotAndRejoin publishes an immutable treedb.dev/objstore snapshot
// of partition to S3Sim, compacts the leader's Raft log to force MsgSnap
// delivery, heals network connectivity, and waits until laggingNodeID installs
// the snapshot and catches up.
func (d *Driver) TriggerSnapshotAndRejoin(ctx context.Context, partition uint64, laggingNodeID int) (clusterbench.SnapshotRejoinResult, error) {
	if !d.validPartition(partition) {
		return clusterbench.SnapshotRejoinResult{}, clusterbench.ErrInvalidPartition
	}
	start := time.Now()
	s3Start := d.s3Client.Stats()
	wireStart := d.net.WireBytesSent() + d.net.WireBytesRecv() + s3Start.BytesSent + s3Start.BytesRecv

	d.wakePartition(partition)
	leader := d.pickLeaderNode(partition)
	if leader == nil {
		if err := d.waitForLeader(ctx, partition, 5*time.Second); err != nil {
			return clusterbench.SnapshotRejoinResult{}, err
		}
		leader = d.pickLeaderNode(partition)
	}
	if leader == nil {
		return clusterbench.SnapshotRejoinResult{}, errors.New("etcdmultiraft: no leader for snapshot")
	}

	// Capture leader's current appliedIndex, sample partition keys at the exact
	// snapshot state, and publish immutable objstore snapshot.
	snapMeta, snapSample, err := leader.createAndCompactSnapshotWithSample(ctx, partition)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	// Heal network (and ensure lagging node is alive) so Raft delivers MsgSnap.
	d.net.HealAll()
	if err := d.RestartNode(ctx, laggingNodeID); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}
	d.wakePartition(partition)

	// Wait for laggingNodeID to install the snapshot and reach >= snapMeta.AppliedIndex.
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) && ctx.Err() == nil {
		d.mu.RLock()
		lagNode := d.nodes[laggingNodeID]
		d.mu.RUnlock()
		if lagNode != nil {
			if snapErr := lagNode.groupSnapshotError(ctx, partition); snapErr != nil {
				return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("etcdmultiraft: lagging node %d snapshot restore failed: %w", laggingNodeID, snapErr)
			}
			idx := lagNode.groupAppliedIndex(ctx, partition)
			if idx >= snapMeta.AppliedIndex {
				if verr := d.verifyLaggingReplicaKeys(ctx, lagNode, partition, snapSample); verr != nil {
					return clusterbench.SnapshotRejoinResult{}, verr
				}
				s3End := d.s3Client.Stats()
				wireEnd := d.net.WireBytesSent() + d.net.WireBytesRecv() + s3End.BytesSent + s3End.BytesRecv
				return clusterbench.SnapshotRejoinResult{
					Partition:     partition,
					LaggingNodeID: laggingNodeID,
					SnapshotID:    snapMeta.SnapshotID,
					SnapshotBytes: snapMeta.SnapshotBytes,
					WireBytes:     wireEnd - wireStart,
					ReplayEntries: idx - snapMeta.AppliedIndex,
					Duration:      time.Since(start),
				}, nil
			}
		}
		if err := clusterbench.SleepContext(ctx, 20*time.Millisecond); err != nil {
			return clusterbench.SnapshotRejoinResult{}, err
		}
		d.wakePartition(partition)
	}
	return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("etcdmultiraft: lagging node %d did not reach index %d", laggingNodeID, snapMeta.AppliedIndex)
}

type sampledKV struct {
	key []byte
	val []byte
}

func samplePartitionKeys(db *treedb.DB, partition uint64, maxKeys int) ([]sampledKV, error) {
	if maxKeys <= 0 {
		return nil, nil
	}
	start, end := shared.PartitionRange(partition)
	it, err := db.Iterator(start, end)
	if err != nil {
		return nil, fmt.Errorf("etcdmultiraft: sample partition %d keys: %w", partition, err)
	}
	defer func() { _ = it.Close() }()

	out := make([]sampledKV, 0, maxKeys)
	for it.Valid() && len(out) < maxKeys {
		rawKey := it.KeyCopy(nil)
		if len(rawKey) < 9 {
			it.Next()
			continue
		}
		userKey := append([]byte(nil), rawKey[9:]...)
		val := it.ValueCopy(nil)
		out = append(out, sampledKV{key: userKey, val: val})
		it.Next()
	}
	if err := it.Error(); err != nil {
		return nil, fmt.Errorf("etcdmultiraft: sample partition %d iterate: %w", partition, err)
	}
	return out, nil
}

func (d *Driver) verifyLaggingReplicaKeys(ctx context.Context, lagNode *raftNode, partition uint64, sample []sampledKV) error {
	for _, kv := range sample {
		got, found, err := lagNode.readLocal(partition, kv.key)
		if err != nil {
			return fmt.Errorf("etcdmultiraft: verify lagging node %d key %q: %w", lagNode.id, string(kv.key), err)
		}
		if found && bytes.Equal(got, kv.val) {
			continue
		}
		// If a concurrent foreground write updated or deleted kv.key after the
		// snapshot was captured, confirm lagNode matches the current linearizable
		// cluster value (retrying briefly for tail replication).
		matched := false
		var wantVal []byte
		var wantFound bool
		for attempt := 0; attempt < 20; attempt++ {
			curVal, curFound, gerr := d.Get(ctx, partition, kv.key, clusterbench.ReadLinearizable)
			if gerr != nil {
				return fmt.Errorf("etcdmultiraft: verify lagging node %d key %q linearizable lookup: %w", lagNode.id, string(kv.key), gerr)
			}
			wantVal, wantFound = curVal, curFound
			got, found, err = lagNode.readLocal(partition, kv.key)
			if err != nil {
				return fmt.Errorf("etcdmultiraft: verify lagging node %d key %q: %w", lagNode.id, string(kv.key), err)
			}
			if found == wantFound && (!wantFound || bytes.Equal(got, wantVal)) {
				matched = true
				break
			}
			// If the cluster still has the original snapshot value (no concurrent
			// overwrite) and lagNode already reached snapAppliedIndex, fail fast
			// after a brief retry window rather than masking missing restored data.
			if attempt >= 5 && wantFound && bytes.Equal(wantVal, kv.val) {
				break
			}
			if serr := clusterbench.SleepContext(ctx, 20*time.Millisecond); serr != nil {
				return serr
			}
		}
		if !matched {
			return fmt.Errorf("etcdmultiraft: lagging node %d missing or mismatched restored key %q (lagFound=%v lagLen=%d wantFound=%v wantLen=%d)",
				lagNode.id, string(kv.key), found, len(got), wantFound, len(wantVal))
		}
	}
	return nil
}

func (d *Driver) Telemetry(ctx context.Context) (clusterbench.ClusterTelemetry, error) {
	var t clusterbench.ClusterTelemetry
	clusterbench.CollectProcessTelemetry(&t)
	if d.net != nil {
		t.WireBytesSent = d.net.WireBytesSent()
		t.WireBytesRecv = d.net.WireBytesRecv()
	}

	d.mu.RLock()
	for _, n := range d.nodes {
		t.FSyncCount += n.wal.FSyncCount()
		t.ActiveGroups += int(n.activeGroups.Load())
		t.QuiescentGroups += int(n.quiescentGroups.Load())
	}
	dataDir := d.cfg.DataDir
	ownS3 := d.ownS3
	s3Client := d.s3Client
	d.mu.RUnlock()

	t.DiskBytes = clusterbench.DirSizeBytes(dataDir)
	t.StorageLayout = "shared-prefixed-treedb-per-node"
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
	nodes := make([]*raftNode, 0, len(d.nodes))
	for _, n := range d.nodes {
		nodes = append(nodes, n)
	}
	clear(d.nodes)
	net := d.net
	s3 := d.ownS3
	ownDir := d.ownDataDir
	d.ownDataDir = ""
	d.mu.Unlock()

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
// Leader Discovery & Partition Waking
// -----------------------------------------------------------------------------

func (d *Driver) pickLeaderNode(partition uint64) *raftNode {
	d.mu.RLock()
	defer d.mu.RUnlock()
	var best *raftNode
	var bestTerm uint64
	bestIsolated := true
	for _, n := range d.nodes {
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

func (d *Driver) pickAnyLiveNode(partition uint64) *raftNode {
	if l := d.pickLeaderNode(partition); l != nil {
		return l
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	for _, n := range d.nodes {
		if !d.net.IsNodeKilled(n.id) && !d.net.IsNodePaused(n.id) {
			return n
		}
	}
	return nil
}

func (d *Driver) wakePartition(partition uint64) {
	d.mu.RLock()
	nodes := make([]*raftNode, 0, len(d.nodes))
	for _, n := range d.nodes {
		nodes = append(nodes, n)
	}
	d.mu.RUnlock()
	for _, n := range nodes {
		n.enqueueWake(partition)
	}
}

func (d *Driver) waitForLeader(ctx context.Context, partition uint64, timeout time.Duration) error {
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if d.pickLeaderNode(partition) != nil {
			return nil
		}
		d.wakePartition(partition)
		if err := clusterbench.SleepContext(ctx, 15*time.Millisecond); err != nil {
			return err
		}
	}
	return fmt.Errorf("etcdmultiraft: timed out waiting for leader on partition %d", partition)
}

// -----------------------------------------------------------------------------
// Per-Node Sharded Event-Driven Multi-Raft Runtime
// -----------------------------------------------------------------------------

type partHealth struct {
	mu        sync.RWMutex
	restoring bool
	applyErr  error
}

type raftNode struct {
	id          int
	drv         *Driver
	nodeDir     string
	snapWorkDir string
	dbMu        sync.RWMutex
	dbClosed    bool
	db          *treedb.DB
	wal         *shared.GroupWAL
	partHealth  []partHealth

	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup

	workers         []*raftWorker
	activeGroups    atomic.Int64
	quiescentGroups atomic.Int64
	leaderCache     sync.Map // partition uint64 -> bool
}

type raftWorker struct {
	id           int
	node         *raftNode
	allGroups    map[uint64]*raftGroup
	activeGroups map[uint64]*raftGroup
	inbox        chan workerCmd
	bootDone     chan struct{}
	bootErr      error
	tickPending  atomic.Bool
}

type raftGroup struct {
	partition              uint64
	rn                     *raft.RawNode
	storage                *raft.MemoryStorage
	confState              *raftpb.ConfState
	appliedIndex           uint64
	persistedAppliedIndex  uint64
	commitIndex            uint64
	leaderCommittedTerm    uint64
	lastSnapErr            error
	pendingSnapReady       *raft.Ready
	pendingSnapRestoredIdx uint64
	applyErr               error
	bootstrapped           bool
	active                 bool
	idleTicks              int
	pendingProps           map[uint64]*propWaiter
	pendingReads           map[uint64]*readWaiter
}

type propReply struct {
	res shared.CommandResult
	err error
}

type propWaiter struct {
	ch chan propReply
}

type readWaiter struct {
	id           uint64
	key          []byte
	reqCtx       []byte
	readIndex    uint64
	hasReadIndex bool
	ticksSince   int
	ch           chan readReply
}

type readReply struct {
	val   []byte
	found bool
	err   error
}

type cmdKind uint8

const (
	cmdTick cmdKind = iota + 1
	cmdWake
	cmdStep
	cmdPropose
	cmdReadIndex
	cmdSnapshot
	cmdAppliedIdx
	cmdSnapErr
	cmdApplyErr
	cmdCampaignAll
)

type workerCmd struct {
	kind      cmdKind
	partition uint64
	msg       *raftpb.Message
	propID    uint64
	payload   []byte
	key       []byte
	propCh    chan propReply
	readCh    chan readReply
	snapCh    chan snapReply
	appliedCh chan uint64
	errCh     chan error
}

type snapReply struct {
	meta   shared.PartitionSnapshotMeta
	sample []sampledKV
	err    error
}

func (n *raftNode) workerFor(partition uint64) *raftWorker {
	return n.workers[int((partition-1)%uint64(len(n.workers)))]
}

type cachedLeaderInfo struct {
	isLeader bool
	term     uint64
}

func (n *raftNode) leaderState(partition uint64) (uint64, bool) {
	v, ok := n.leaderCache.Load(partition)
	if !ok {
		return 0, false
	}
	info := v.(cachedLeaderInfo)
	return info.term, info.isLeader
}

func (n *raftNode) health(partition uint64) *partHealth {
	if partition == 0 || partition > uint64(len(n.partHealth)) {
		return nil
	}
	return &n.partHealth[int(partition-1)]
}

func (n *raftNode) setPartitionRestoring(partition uint64, restoring bool) {
	if ph := n.health(partition); ph != nil {
		ph.mu.Lock()
		ph.restoring = restoring
		ph.mu.Unlock()
	}
}

func (n *raftNode) isPartitionRestoring(partition uint64) bool {
	ph := n.health(partition)
	if ph == nil {
		return false
	}
	ph.mu.RLock()
	r := ph.restoring
	ph.mu.RUnlock()
	return r
}

func (n *raftNode) setPartitionApplyErr(partition uint64, err error) {
	if ph := n.health(partition); ph != nil {
		ph.mu.Lock()
		ph.applyErr = err
		ph.mu.Unlock()
	}
}

func (n *raftNode) readLocal(partition uint64, key []byte) ([]byte, bool, error) {
	n.dbMu.RLock()
	defer n.dbMu.RUnlock()
	if n.dbClosed {
		return nil, false, errNodeStopped
	}
	if ph := n.health(partition); ph != nil {
		ph.mu.RLock()
		defer ph.mu.RUnlock()
		if ph.restoring {
			return nil, false, fmt.Errorf("etcdmultiraft: partition %d snapshot restore in progress or incomplete", partition)
		}
		if ph.applyErr != nil {
			return nil, false, fmt.Errorf("etcdmultiraft: partition %d state machine unhealthy: %w", partition, ph.applyErr)
		}
	}
	return shared.TreeDBGet(n.db, shared.PartitionKey(partition, key))
}

func (n *raftNode) stop() {
	n.cancel()
	n.wg.Wait()
	_ = n.wal.Close()
	n.dbMu.Lock()
	if !n.dbClosed {
		n.dbClosed = true
		_ = n.db.Close()
	}
	n.dbMu.Unlock()
}

func (n *raftNode) tickLoop() {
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
				case w.inbox <- workerCmd{kind: cmdTick}:
				default:
					w.tickPending.Store(false)
				}
			}
		}
	}
}

func (n *raftNode) enqueueWake(partition uint64) {
	w := n.workerFor(partition)
	select {
	case w.inbox <- workerCmd{kind: cmdWake, partition: partition}:
	case <-n.ctx.Done():
	default:
	}
}

func (n *raftNode) propose(ctx context.Context, partition, propID uint64, payload []byte) (shared.CommandResult, error) {
	ch := make(chan propReply, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- workerCmd{kind: cmdPropose, partition: partition, propID: propID, payload: payload, propCh: ch}:
	case <-n.ctx.Done():
		return shared.CommandResult{}, errNodeStopped
	case <-ctx.Done():
		return shared.CommandResult{}, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep.res, rep.err
	case <-n.ctx.Done():
		return shared.CommandResult{}, clusterbench.ErrAmbiguousWrite
	case <-ctx.Done():
		return shared.CommandResult{}, clusterbench.ErrAmbiguousWrite
	}
}

func (n *raftNode) linearizableRead(ctx context.Context, partition uint64, key []byte) ([]byte, bool, error) {
	ch := make(chan readReply, 1)
	w := n.workerFor(partition)
	cp := make([]byte, len(key))
	copy(cp, key)
	select {
	case w.inbox <- workerCmd{kind: cmdReadIndex, partition: partition, propID: n.drv.reqSeq.Add(1), key: cp, readCh: ch}:
	case <-n.ctx.Done():
		return nil, false, errNodeStopped
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep.val, rep.found, rep.err
	case <-n.ctx.Done():
		return nil, false, errNodeStopped
	case <-ctx.Done():
		return nil, false, ctx.Err()
	}
}

func (n *raftNode) createAndCompactSnapshot(ctx context.Context, partition uint64) (shared.PartitionSnapshotMeta, error) {
	meta, _, err := n.createAndCompactSnapshotWithSample(ctx, partition)
	return meta, err
}

func (n *raftNode) createAndCompactSnapshotWithSample(ctx context.Context, partition uint64) (shared.PartitionSnapshotMeta, []sampledKV, error) {
	ch := make(chan snapReply, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- workerCmd{kind: cmdSnapshot, partition: partition, snapCh: ch}:
	case <-n.ctx.Done():
		return shared.PartitionSnapshotMeta{}, nil, errNodeStopped
	case <-ctx.Done():
		return shared.PartitionSnapshotMeta{}, nil, ctx.Err()
	}
	select {
	case rep := <-ch:
		return rep.meta, rep.sample, rep.err
	case <-n.ctx.Done():
		return shared.PartitionSnapshotMeta{}, nil, errNodeStopped
	case <-ctx.Done():
		return shared.PartitionSnapshotMeta{}, nil, ctx.Err()
	}
}

func (n *raftNode) groupAppliedIndex(ctx context.Context, partition uint64) uint64 {
	ch := make(chan uint64, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- workerCmd{kind: cmdAppliedIdx, partition: partition, appliedCh: ch}:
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

func (n *raftNode) groupSnapshotError(ctx context.Context, partition uint64) error {
	ch := make(chan error, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- workerCmd{kind: cmdSnapErr, partition: partition, errCh: ch}:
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

func (n *raftNode) groupApplyError(ctx context.Context, partition uint64) error {
	ch := make(chan error, 1)
	w := n.workerFor(partition)
	select {
	case w.inbox <- workerCmd{kind: cmdApplyErr, partition: partition, errCh: ch}:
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

func (n *raftNode) onWireBatch(_ int, payload []byte) {
	if len(payload) < 4 {
		return
	}
	count := int(binary.BigEndian.Uint32(payload[0:4]))
	off := 4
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
				case w.inbox <- workerCmd{kind: cmdStep, partition: part, msg: msg}:
				case <-n.ctx.Done():
					return
				default:
				}
			}
		}
		off += mlen
	}
}

func (w *raftWorker) run() {
	defer w.node.wg.Done()
	defer w.failAllPending()

	dirty := make(map[uint64]*raftGroup, len(w.allGroups))
	// Initial Ready drain so bootstrap ConfChange entries persist and apply
	// immediately before Campaign() is issued or traffic is served.
	for part, g := range w.allGroups {
		dirty[part] = g
	}
	w.flushDirty(dirty)
	for _, g := range w.allGroups {
		if g.applyErr != nil {
			w.bootErr = g.applyErr
			break
		}
		if g.lastSnapErr != nil {
			w.bootErr = g.lastSnapErr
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
			// Drain already-queued commands in a bounded batch for high throughput
			// and coalesced per-peer wire messages + shared GroupWAL fsyncs.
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

func (w *raftWorker) failAllPending() {
	for _, g := range w.allGroups {
		w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
		for id, pw := range g.pendingProps {
			pw.ch <- propReply{err: clusterbench.ErrAmbiguousWrite}
			delete(g.pendingProps, id)
		}
		for id, rw := range g.pendingReads {
			rw.ch <- readReply{err: errNodeStopped}
			delete(g.pendingReads, id)
		}
	}
}

func (w *raftWorker) wakeGroup(g *raftGroup) {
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

func (w *raftWorker) handleCmd(cmd workerCmd, dirty map[uint64]*raftGroup) {
	switch cmd.kind {
	case cmdTick:
		w.tickPending.Store(false)
		for part, g := range w.activeGroups {
			if g.applyErr != nil {
				continue
			}
			g.rn.Tick()
			dirty[part] = g

			// Retry pending ReadIndex waiters that haven't received ReadStates
			// yet (e.g. arrived right after election before leader no-op committed).
			st := g.rn.BasicStatus()
			if len(g.pendingReads) > 0 {
				if st.RaftState != raft.StateLeader {
					for id, rw := range g.pendingReads {
						rw.ch <- readReply{err: errNotLeader}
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

			// Quiescence check: followers quiesce before the leader so a follower
			// never spuriously times out after the leader stops sending heartbeats,
			// and a leader never quiesces while any replica still lags commitIndex.
			if st.Lead != 0 && len(g.pendingProps) == 0 && len(g.pendingReads) == 0 &&
				g.pendingSnapReady == nil && g.lastSnapErr == nil && g.applyErr == nil &&
				g.appliedIndex >= g.commitIndex && g.appliedIndex > 0 {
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

	case cmdWake:
		if g, ok := w.allGroups[cmd.partition]; ok {
			w.wakeGroup(g)
			dirty[cmd.partition] = g
		}

	case cmdStep:
		if g, ok := w.allGroups[cmd.partition]; ok {
			mt := cmd.msg.GetType()
			// Do not wake an already-quiescent group on pure keepalive
			// heartbeats/empty appends that do not advance commitIndex; still
			// step & flush so CheckQuorum heartbeat responses succeed while
			// followers stay quiescent until the leader quiesces cleanly.
			isPureHeartbeat := mt == raftpb.MsgHeartbeat || mt == raftpb.MsgHeartbeatResp ||
				(mt == raftpb.MsgApp && len(cmd.msg.GetEntries()) == 0) || mt == raftpb.MsgAppResp
			if !isPureHeartbeat || cmd.msg.GetCommit() > g.commitIndex {
				w.wakeGroup(g)
			}
			_ = g.rn.Step(cmd.msg)
			dirty[cmd.partition] = g
		}

	case cmdPropose:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.propCh <- propReply{err: clusterbench.ErrInvalidPartition}
			return
		}
		if len(cmd.payload) > maxRaftProposalPayloadBytes {
			cmd.propCh <- propReply{err: fmt.Errorf("etcdmultiraft: proposal payload size %d exceeds max %d bytes", len(cmd.payload), maxRaftProposalPayloadBytes)}
			return
		}
		if g.applyErr != nil {
			cmd.propCh <- propReply{err: fmt.Errorf("etcdmultiraft: partition %d halted after apply error: %w", g.partition, g.applyErr)}
			return
		}
		w.wakeGroup(g)
		if g.rn.BasicStatus().RaftState != raft.StateLeader {
			w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
			cmd.propCh <- propReply{err: errNotLeader}
			return
		}
		if err := g.rn.Propose(cmd.payload); err != nil {
			cmd.propCh <- propReply{err: errNotLeader}
			return
		}
		g.pendingProps[cmd.propID] = &propWaiter{ch: cmd.propCh}
		dirty[cmd.partition] = g

	case cmdReadIndex:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.readCh <- readReply{err: clusterbench.ErrInvalidPartition}
			return
		}
		if g.applyErr != nil {
			cmd.readCh <- readReply{err: fmt.Errorf("etcdmultiraft: partition %d halted after apply error: %w", g.partition, g.applyErr)}
			return
		}
		if g.pendingSnapReady != nil || g.lastSnapErr != nil {
			cmd.readCh <- readReply{err: fmt.Errorf("etcdmultiraft: partition %d snapshot restore incomplete: %v", g.partition, g.lastSnapErr)}
			return
		}
		w.wakeGroup(g)
		st := g.rn.BasicStatus()
		if st.RaftState != raft.StateLeader {
			w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
			cmd.readCh <- readReply{err: errNotLeader}
			return
		}
		reqCtx := make([]byte, 8)
		binary.BigEndian.PutUint64(reqCtx, cmd.propID)
		rw := &readWaiter{
			id:     cmd.propID,
			key:    cmd.key,
			reqCtx: reqCtx,
			ch:     cmd.readCh,
		}
		g.pendingReads[cmd.propID] = rw
		if g.leaderCommittedTerm == st.GetTerm() {
			g.rn.ReadIndex(reqCtx)
		}
		dirty[cmd.partition] = g

	case cmdSnapshot:
		g, ok := w.allGroups[cmd.partition]
		if !ok {
			cmd.snapCh <- snapReply{err: clusterbench.ErrInvalidPartition}
			return
		}
		if g.applyErr != nil {
			cmd.snapCh <- snapReply{err: fmt.Errorf("etcdmultiraft: partition %d cannot snapshot after apply error: %w", g.partition, g.applyErr)}
			return
		}
		if g.pendingSnapReady != nil || g.lastSnapErr != nil {
			cmd.snapCh <- snapReply{err: fmt.Errorf("etcdmultiraft: partition %d snapshot restore incomplete: %v", g.partition, g.lastSnapErr)}
			return
		}
		w.wakeGroup(g)
		sample, serr := samplePartitionKeys(w.node.db, g.partition, 64)
		if serr != nil {
			cmd.snapCh <- snapReply{err: serr}
			return
		}
		prefix := fmt.Sprintf("etcdmultiraft/p%d/snap-%d", g.partition, g.appliedIndex)
		snapID := fmt.Sprintf("p%d-idx%d", g.partition, g.appliedIndex)
		meta, err := shared.PublishPartitionSnapshotWithClient(
			w.node.ctx, w.node.db, g.partition, g.appliedIndex,
			w.node.drv.objStoreURL, prefix, snapID, w.node.snapWorkDir,
			w.node.drv.s3Client.HTTP,
		)
		if err != nil {
			cmd.snapCh <- snapReply{err: err}
			return
		}
		metaBytes, _ := json.Marshal(meta)
		if g.appliedIndex > 0 {
			snap, err := g.storage.CreateSnapshot(g.appliedIndex, g.confState, metaBytes)
			if err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
				cmd.snapCh <- snapReply{err: err}
				return
			}
			if err == nil {
				rawSnap, merr := proto.Marshal(snap)
				if merr != nil {
					cmd.snapCh <- snapReply{err: merr}
					return
				}
				if werr := w.node.wal.Append(w.node.ctx, []shared.WALRecord{{
					GroupID: g.partition,
					Type:    shared.WALRecordLocalSnapshot,
					Payload: rawSnap,
				}}); werr != nil {
					cmd.snapCh <- snapReply{err: werr}
					return
				}
				_ = g.storage.Compact(g.appliedIndex)
			}
		}
		dirty[cmd.partition] = g
		cmd.snapCh <- snapReply{meta: meta, sample: sample}

	case cmdAppliedIdx:
		if g, ok := w.allGroups[cmd.partition]; ok {
			cmd.appliedCh <- g.appliedIndex
		} else {
			cmd.appliedCh <- 0
		}

	case cmdSnapErr:
		if g, ok := w.allGroups[cmd.partition]; ok {
			cmd.errCh <- g.lastSnapErr
		} else {
			cmd.errCh <- nil
		}

	case cmdApplyErr:
		if g, ok := w.allGroups[cmd.partition]; ok {
			cmd.errCh <- g.applyErr
		} else {
			cmd.errCh <- nil
		}

	case cmdCampaignAll:
		for part, g := range w.allGroups {
			if !g.bootstrapped || g.applyErr != nil {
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

type peerWireMsg struct {
	part      uint64
	raw       []byte
	snapGroup *raftGroup
}

type encodedPeerFrame struct {
	payload    []byte
	snapGroups []*raftGroup
}

func (w *raftWorker) flushDirty(dirty map[uint64]*raftGroup) {
	if len(dirty) == 0 {
		return
	}

	type readyItem struct {
		g       *raftGroup
		rd      raft.Ready
		hasSnap bool
		snapIdx uint64
	}
	items := make([]readyItem, 0, len(dirty))
	var walRecs []shared.WALRecord

	for part, g := range dirty {
		delete(dirty, part)
		if g.applyErr != nil {
			w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
			for id, pw := range g.pendingProps {
				pw.ch <- propReply{err: g.applyErr}
				delete(g.pendingProps, id)
			}
			for id, rw := range g.pendingReads {
				rw.ch <- readReply{err: g.applyErr}
				delete(g.pendingReads, id)
			}
			continue
		}
		var rd raft.Ready
		if g.pendingSnapReady != nil {
			rd = *g.pendingSnapReady
		} else {
			if !g.rn.HasReady() {
				w.updateLeaderCache(g)
				continue
			}
			rd = g.rn.Ready()
		}

		// If Ready contains a snapshot, retain g.pendingSnapReady and decode &
		// restore its objstore payload into TreeDB BEFORE persisting
		// WALRecordSnapshot, applying to MemoryStorage, advancing appliedIndex,
		// or calling rn.Advance(rd). Keep g.pendingSnapReady and g.lastSnapErr
		// intact until BOTH wal.Append AND storage.ApplySnapshot succeed!
		hasSnap := !raft.IsEmptySnap(rd.Snapshot)
		var snapIdx uint64
		var groupWAL []shared.WALRecord
		if hasSnap {
			snapIdx = rd.Snapshot.GetMetadata().GetIndex()
			rdCopy := rd
			g.pendingSnapReady = &rdCopy
			if g.pendingSnapRestoredIdx != snapIdx || w.node.isPartitionRestoring(g.partition) {
				if err := w.restoreReadySnapshot(g, rd.Snapshot); err != nil {
					g.lastSnapErr = err
					for id, pw := range g.pendingProps {
						pw.ch <- propReply{err: err}
						delete(g.pendingProps, id)
					}
					for id, rw := range g.pendingReads {
						rw.ch <- readReply{err: err}
						delete(g.pendingReads, id)
					}
					continue
				}
				g.pendingSnapRestoredIdx = snapIdx
				g.persistedAppliedIndex = snapIdx
			}
			rawSnap, err := proto.Marshal(rd.Snapshot)
			if err != nil {
				g.lastSnapErr = fmt.Errorf("etcdmultiraft: partition %d marshal snapshot: %w", g.partition, err)
				for id, pw := range g.pendingProps {
					pw.ch <- propReply{err: g.lastSnapErr}
					delete(g.pendingProps, id)
				}
				for id, rw := range g.pendingReads {
					rw.ch <- readReply{err: g.lastSnapErr}
					delete(g.pendingReads, id)
				}
				continue
			}
			groupWAL = append(groupWAL, shared.WALRecord{
				GroupID: g.partition,
				Type:    shared.WALRecordSnapshot,
				Payload: rawSnap,
			})
		}

		if len(rd.Entries) > 0 {
			chunks, err := encodeEntryChunks(rd.Entries, shared.MaxWALRecordPayloadBytes)
			if err != nil {
				eerr := fmt.Errorf("etcdmultiraft: partition %d encode entries: %w", g.partition, err)
				if hasSnap {
					g.lastSnapErr = eerr
				} else {
					g.applyErr = eerr
					w.node.setPartitionApplyErr(g.partition, eerr)
					w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
				}
				for id, pw := range g.pendingProps {
					pw.ch <- propReply{err: eerr}
					delete(g.pendingProps, id)
				}
				for id, rw := range g.pendingReads {
					rw.ch <- readReply{err: eerr}
					delete(g.pendingReads, id)
				}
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
			rawHS, err := proto.Marshal(rd.HardState)
			if err != nil {
				herr := fmt.Errorf("etcdmultiraft: partition %d marshal hardstate: %w", g.partition, err)
				if hasSnap {
					g.lastSnapErr = herr
				} else {
					g.applyErr = herr
					w.node.setPartitionApplyErr(g.partition, herr)
					w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
				}
				for id, pw := range g.pendingProps {
					pw.ch <- propReply{err: herr}
					delete(g.pendingProps, id)
				}
				for id, rw := range g.pendingReads {
					rw.ch <- readReply{err: herr}
					delete(g.pendingReads, id)
				}
				continue
			}
			groupWAL = append(groupWAL, shared.WALRecord{
				GroupID: g.partition,
				Type:    shared.WALRecordHardState,
				Payload: rawHS,
			})
		}

		walRecs = append(walRecs, groupWAL...)
		items = append(items, readyItem{g: g, rd: rd, hasSnap: hasSnap, snapIdx: snapIdx})
	}

	if len(items) == 0 {
		return
	}

	// 1. Group-commit ALL WAL records from all dirty groups in this worker
	//    together with other workers on this node into ONE shared fsync!
	if len(walRecs) > 0 {
		if err := w.node.wal.Append(w.node.ctx, walRecs); err != nil {
			for _, it := range items {
				g := it.g
				werr := fmt.Errorf("etcdmultiraft: partition %d wal append: %w", g.partition, err)
				if it.hasSnap {
					// Preserve g.pendingSnapReady and record WAL error in
					// g.lastSnapErr so snapshot Ready is not dropped.
					g.lastSnapErr = werr
				} else {
					g.applyErr = werr
					w.node.setPartitionApplyErr(g.partition, werr)
					w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
				}
				ambErr := fmt.Errorf("%w: %v", clusterbench.ErrAmbiguousWrite, werr)
				for id, pw := range g.pendingProps {
					pw.ch <- propReply{err: ambErr}
					delete(g.pendingProps, id)
				}
				for id, rw := range g.pendingReads {
					rw.ch <- readReply{err: werr}
					delete(g.pendingReads, id)
				}
			}
			return
		}
	}

	// 2. Update MemoryStorage, apply committed entries to TreeDB, collect
	//    coalesced outbound Raft messages per peer, and serve ReadStates.
	peerBatches := make(map[int][]peerWireMsg)

	for _, it := range items {
		g, rd := it.g, it.rd

		if it.hasSnap {
			if err := g.storage.ApplySnapshot(rd.Snapshot); err != nil && !errors.Is(err, raft.ErrSnapOutOfDate) {
				g.lastSnapErr = fmt.Errorf("etcdmultiraft: partition %d apply snapshot to storage: %w", g.partition, err)
				for id, pw := range g.pendingProps {
					pw.ch <- propReply{err: g.lastSnapErr}
					delete(g.pendingProps, id)
				}
				for id, rw := range g.pendingReads {
					rw.ch <- readReply{err: g.lastSnapErr}
					delete(g.pendingReads, id)
				}
				continue
			}
			// Snapshot restore, WAL persistence, and MemoryStorage.ApplySnapshot
			// all succeeded; clear pending snapshot state now.
			g.pendingSnapReady = nil
			g.pendingSnapRestoredIdx = 0
			g.lastSnapErr = nil
			if cs := rd.Snapshot.GetMetadata().GetConfState(); cs != nil {
				g.confState = cs
			}
			g.appliedIndex = it.snapIdx
			if g.appliedIndex > g.commitIndex {
				g.commitIndex = g.appliedIndex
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

		// Apply committed entries to TreeDB BEFORE serving reads or calling
		// rn.Advance(rd). On failure, halt the group without advancing past the
		// failed entry!
		if len(rd.CommittedEntries) > 0 {
			if err := w.node.applyEntriesToGroup(g, rd.CommittedEntries); err != nil {
				g.applyErr = fmt.Errorf("etcdmultiraft: partition %d apply committed entries: %w", g.partition, err)
				w.node.setPartitionApplyErr(g.partition, g.applyErr)
				w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
				ambErr := fmt.Errorf("%w: %v", clusterbench.ErrAmbiguousWrite, g.applyErr)
				for id, pw := range g.pendingProps {
					pw.ch <- propReply{err: ambErr}
					delete(g.pendingProps, id)
				}
				for id, rw := range g.pendingReads {
					rw.ch <- readReply{err: g.applyErr}
					delete(g.pendingReads, id)
				}
				continue
			}
		}

		// Coalesce outbound messages per destination node ID. ReportSnapshot is
		// deferred until SendChecked reports whether the transport accepted the
		// frame containing MsgSnap (SnapshotFinish vs SnapshotFailure).
		for _, m := range rd.Messages {
			to := m.GetTo()
			if to == 0 || int(to) == w.node.id {
				continue
			}
			if raw, err := proto.Marshal(m); err == nil {
				dst := int(to)
				var sg *raftGroup
				if m.GetType() == raftpb.MsgSnap {
					sg = g
				}
				peerBatches[dst] = append(peerBatches[dst], peerWireMsg{part: g.partition, raw: raw, snapGroup: sg})
			} else if m.GetType() == raftpb.MsgSnap {
				g.rn.ReportSnapshot(to, raft.SnapshotFailure)
			}
		}

		// Process ReadStates for linearizable ReadIndex reads.
		for _, rs := range rd.ReadStates {
			if len(rs.RequestCtx) == 8 {
				rid := binary.BigEndian.Uint64(rs.RequestCtx)
				if rw, ok := g.pendingReads[rid]; ok {
					rw.readIndex = rs.Index
					rw.hasReadIndex = true
				}
			}
		}
		w.serveReadyReads(g)

		// Advance RawNode and update leader cache; fail pending requests if
		// leadership was lost.
		g.rn.Advance(rd)
		isLeader := w.updateLeaderCache(g)
		if !isLeader {
			for id, pw := range g.pendingProps {
				pw.ch <- propReply{err: clusterbench.ErrAmbiguousWrite}
				delete(g.pendingProps, id)
			}
			for id, rw := range g.pendingReads {
				rw.ch <- readReply{err: errNotLeader}
				delete(g.pendingReads, id)
			}
		}
	}

	// 3. Transmit coalesced peer batches over FaultyNetwork, splitting batches
	//    into multiple frames whenever encoding would exceed maxPeerBatchFrameBytes.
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
	if maxFrameBytes <= 16 {
		maxFrameBytes = maxPeerBatchFrameBytes
	}
	var frames []encodedPeerFrame
	start := 0
	for start < len(msgs) {
		total := 4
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
		binary.BigEndian.PutUint32(buf[0:4], uint32(end-start))
		off := 4
		var snapGroups []*raftGroup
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

func (w *raftWorker) updateLeaderCache(g *raftGroup) bool {
	if g.applyErr != nil {
		w.node.leaderCache.Store(g.partition, cachedLeaderInfo{})
		return false
	}
	st := g.rn.BasicStatus()
	isLeader := st.RaftState == raft.StateLeader
	w.node.leaderCache.Store(g.partition, cachedLeaderInfo{isLeader: isLeader, term: st.GetTerm()})
	return isLeader
}

func (w *raftWorker) serveReadyReads(g *raftGroup) {
	if len(g.pendingReads) == 0 {
		return
	}
	if g.applyErr != nil {
		for id, rw := range g.pendingReads {
			rw.ch <- readReply{err: g.applyErr}
			delete(g.pendingReads, id)
		}
		return
	}
	for id, rw := range g.pendingReads {
		if rw.hasReadIndex && g.appliedIndex >= rw.readIndex {
			val, found, err := w.node.readLocal(g.partition, rw.key)
			rw.ch <- readReply{val: val, found: found, err: err}
			delete(g.pendingReads, id)
		}
	}
}

func (w *raftWorker) restoreReadySnapshot(g *raftGroup, snap *raftpb.Snapshot) error {
	data := snap.GetData()
	snapIdx := snap.GetMetadata().GetIndex()
	if len(data) == 0 {
		return fmt.Errorf("etcdmultiraft: partition %d snapshot at index %d missing metadata payload", g.partition, snapIdx)
	}
	var meta shared.PartitionSnapshotMeta
	if err := json.Unmarshal(data, &meta); err != nil {
		return fmt.Errorf("etcdmultiraft: partition %d decode snapshot metadata: %w", g.partition, err)
	}
	if meta.Prefix == "" {
		return fmt.Errorf("etcdmultiraft: partition %d snapshot metadata has empty prefix", g.partition)
	}
	// Mark partition restoring both in-memory AND durably in TreeDB BEFORE
	// clearing existing keys so:
	//  - concurrent ReadEventual reads never observe empty/partial state, and
	//  - a crash/kill mid-restore is detected on restart and never leaves stale
	//    applied_idx masking wiped keys!
	// Clear the marker atomically inside the SAME batch that writes applied_idx
	// after full restore succeeds.
	restoringKey := shared.MetaKey("restoring_snap", g.partition)
	w.node.setPartitionRestoring(g.partition, true)
	if err := w.node.db.Set(restoringKey, shared.EncodeUint64(snapIdx)); err != nil {
		return fmt.Errorf("etcdmultiraft: partition %d persist restoring_snap marker: %w", g.partition, err)
	}
	if _, err := shared.RestorePartitionSnapshotWithClient(
		w.node.ctx, w.node.db, g.partition,
		w.node.drv.objStoreURL, meta.Prefix, w.node.snapWorkDir,
		w.node.drv.s3Client.HTTP,
	); err != nil {
		return fmt.Errorf("etcdmultiraft: partition %d restore snapshot %q: %w", g.partition, meta.Prefix, err)
	}
	b := w.node.db.NewBatch()
	if err := b.Set(shared.MetaKey("applied_idx", g.partition), shared.EncodeUint64(snapIdx)); err != nil {
		_ = b.Close()
		return fmt.Errorf("etcdmultiraft: partition %d batch set snapshot applied_idx %d: %w", g.partition, snapIdx, err)
	}
	if err := b.Delete(restoringKey); err != nil {
		_ = b.Close()
		return fmt.Errorf("etcdmultiraft: partition %d batch delete restoring_snap marker: %w", g.partition, err)
	}
	werr := b.Write()
	_ = b.Close()
	if werr != nil {
		return fmt.Errorf("etcdmultiraft: partition %d persist snapshot applied_idx %d: %w", g.partition, snapIdx, werr)
	}
	w.node.setPartitionRestoring(g.partition, false)
	return nil
}

func (n *raftNode) applyEntriesToGroup(g *raftGroup, entries []*raftpb.Entry) error {
	metaKey := shared.MetaKey("applied_idx", g.partition)

	// Collect consecutive simple Put/Delete mutations above persistedAppliedIndex
	// into one atomic TreeDB batch (including applied_idx) while executing CAS
	// and TxnAppend individually with atomic applied_idx persistence so restart
	// replay can never duplicate non-idempotent mutations.
	type pendingSimple struct {
		idx    uint64
		propID uint64
		cmd    shared.Command
	}
	var simpleBuf []pendingSimple
	flushSimple := func() error {
		if len(simpleBuf) == 0 {
			return nil
		}
		lastIdx := simpleBuf[len(simpleBuf)-1].idx
		b := n.db.NewBatch()
		for _, item := range simpleBuf {
			pk := shared.PartitionKey(item.cmd.Partition, item.cmd.Key)
			if item.cmd.Op == shared.CmdPut {
				val := item.cmd.Val
				if val == nil {
					val = []byte{}
				}
				if err := b.Set(pk, val); err != nil {
					_ = b.Close()
					return err
				}
			} else {
				if err := b.Delete(pk); err != nil {
					_ = b.Close()
					return err
				}
			}
		}
		if err := b.Set(metaKey, shared.EncodeUint64(lastIdx)); err != nil {
			_ = b.Close()
			return err
		}
		err := b.Write()
		_ = b.Close()
		if err != nil {
			ambErr := fmt.Errorf("%w: %v", clusterbench.ErrAmbiguousWrite, err)
			for _, item := range simpleBuf {
				if pw, ok := g.pendingProps[item.propID]; ok {
					pw.ch <- propReply{err: ambErr}
					delete(g.pendingProps, item.propID)
				}
			}
			simpleBuf = simpleBuf[:0]
			return err
		}
		g.persistedAppliedIndex = lastIdx
		g.appliedIndex = lastIdx
		for _, item := range simpleBuf {
			if pw, ok := g.pendingProps[item.propID]; ok {
				pw.ch <- propReply{}
				delete(g.pendingProps, item.propID)
			}
		}
		simpleBuf = simpleBuf[:0]
		return nil
	}

	var lastUnflushedMeta uint64
	for _, e := range entries {
		idx := e.GetIndex()
		if idx <= g.appliedIndex {
			continue
		}
		switch e.GetType() {
		case raftpb.EntryConfChange:
			if err := flushSimple(); err != nil {
				return err
			}
			cc := &raftpb.ConfChange{}
			if err := proto.Unmarshal(e.GetData(), cc); err == nil {
				cs := g.rn.ApplyConfChange(cc)
				if cs != nil {
					g.confState = cs
				}
			}
			g.appliedIndex = idx
			if idx > g.persistedAppliedIndex {
				lastUnflushedMeta = idx
			}
		case raftpb.EntryConfChangeV2:
			if err := flushSimple(); err != nil {
				return err
			}
			cc := &raftpb.ConfChangeV2{}
			if err := proto.Unmarshal(e.GetData(), cc); err == nil {
				cs := g.rn.ApplyConfChange(cc)
				if cs != nil {
					g.confState = cs
				}
			}
			g.appliedIndex = idx
			if idx > g.persistedAppliedIndex {
				lastUnflushedMeta = idx
			}
		case raftpb.EntryNormal:
			data := e.GetData()
			if len(data) < 8 {
				// Blank leader no-op entry.
				if err := flushSimple(); err != nil {
					return err
				}
				g.appliedIndex = idx
				if idx > g.persistedAppliedIndex {
					lastUnflushedMeta = idx
				}
				break
			}
			propID := binary.BigEndian.Uint64(data[0:8])
			cmd, derr := shared.DecodeCommand(data[8:])
			if derr != nil {
				if err := flushSimple(); err != nil {
					return err
				}
				if pw, ok := g.pendingProps[propID]; ok {
					pw.ch <- propReply{err: derr}
					delete(g.pendingProps, propID)
				}
				g.appliedIndex = idx
				break
			}

			// Skip TreeDB application if already durably persisted before restart
			// so non-idempotent mutations (TxnAppend) are never double-applied!
			if idx <= g.persistedAppliedIndex {
				g.appliedIndex = idx
				break
			}

			if cmd.Op == shared.CmdPut || cmd.Op == shared.CmdDelete {
				simpleBuf = append(simpleBuf, pendingSimple{idx: idx, propID: propID, cmd: cmd})
			} else {
				if err := flushSimple(); err != nil {
					return err
				}
				res, aerr := shared.ApplyCommandWithMeta(n.db, cmd, metaKey, shared.EncodeUint64(idx))
				if pw, ok := g.pendingProps[propID]; ok {
					replyErr := aerr
					if aerr != nil {
						replyErr = fmt.Errorf("%w: %v", clusterbench.ErrAmbiguousWrite, aerr)
					}
					pw.ch <- propReply{res: res, err: replyErr}
					delete(g.pendingProps, propID)
				}
				if aerr != nil {
					return aerr
				}
				g.persistedAppliedIndex = idx
				g.appliedIndex = idx
				lastUnflushedMeta = 0
			}
		}
		if term := e.GetTerm(); term > g.leaderCommittedTerm {
			g.leaderCommittedTerm = term
		}
	}

	if err := flushSimple(); err != nil {
		return err
	}
	if lastUnflushedMeta > g.persistedAppliedIndex {
		if err := n.db.Set(metaKey, shared.EncodeUint64(lastUnflushedMeta)); err != nil {
			return err
		}
		g.persistedAppliedIndex = lastUnflushedMeta
	}
	return nil
}

// -----------------------------------------------------------------------------
// Entry Batch Serialization & Quiet Raft Logger
// -----------------------------------------------------------------------------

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
