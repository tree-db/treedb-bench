// Package s3cas implements a SlateDB/Turbopuffer-style zero-Raft,
// object-store-native CAS driver speaking directly to S3Sim over stdlib
// net/http (If-None-Match: * and If-Match: <etag>):
//   - Zero Raft consensus and zero inter-node replication wire traffic.
//   - Zero goroutines per idle partition (on-demand micro-batch flushers).
//   - Single-PUT-per-micro-batch immutable WAL segments (PUT If-None-Match: *).
//   - Atomic manifest epoch bumps (PUT If-Match: <etag>) + WAL fence segments
//     enforcing strict single-writer fencing (zombie writers receive HTTP 412).
//   - Local TreeDB NVMe cache per node + treedb.dev/objstore snapshot compaction
//   - instant cold-mount failover.
package s3cas

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/shared"
)

const DriverName = "s3cas"

func init() {
	clusterbench.RegisterDriver(DriverName, func() clusterbench.ClusterDriver {
		return New()
	})
}

const (
	walFrameData  byte = 1
	walFrameFence byte = 2

	defaultBatchWindow = 5 * time.Millisecond
	maxBatchOps        = 64
)

type partitionManifest struct {
	Epoch            uint64 `json:"epoch"`
	LastCompactedSeq uint64 `json:"last_compacted_seq"`
	SnapshotPrefix   string `json:"snapshot_prefix,omitempty"`
	SnapshotID       string `json:"snapshot_id,omitempty"`
}

type writeWaiter struct {
	cmd  shared.Command
	done chan writeReply
}

type writeReply struct {
	res shared.CommandResult
	err error
}

type s3Node struct {
	id          int
	gen         uint64
	dir         string
	snapWorkDir string
	closeMu     sync.RWMutex
	closed      bool
	db          *treedb.DB
}

func (n *s3Node) close() {
	n.closeMu.Lock()
	defer n.closeMu.Unlock()
	if n.closed {
		return
	}
	n.closed = true
	_ = n.db.Close()
}

type partState struct {
	partition uint64

	// ioMu serializes mounting, WAL flushing, snapshotting, and linearizable
	// fencing checks on this partition so local TreeDB cache stays exact.
	ioMu        sync.Mutex
	mounted     bool
	ownerNodeID int
	ownerGen    uint64
	epoch       uint64
	nextSeq     uint64
	manifest    partitionManifest
	manifestTag string

	// batchMu protects the micro-batching queue without holding ioMu so
	// concurrent writers coalesce cleanly while a previous S3 PUT is in flight.
	batchMu       sync.Mutex
	pending       []*writeWaiter
	flusherActive bool
}

// Driver implements clusterbench.ClusterDriver, CASDriver, and AppendTxnDriver
// using S3 conditional PUTs (If-None-Match / If-Match) + local TreeDB cache.
type Driver struct {
	mu          sync.RWMutex
	started     bool
	closed      bool
	cfg         clusterbench.ClusterConfig
	ownDataDir  string
	ownS3       *clusterbench.S3Sim
	objStoreURL string
	s3cli       *clusterbench.S3Client
	batchWindow time.Duration

	nodes       map[int]*s3Node
	killed      map[int]bool
	partitioned map[int]bool
	paused      map[int]bool
	parts       map[uint64]*partState

	activeMounts atomic.Int64
	reqSeq       atomic.Uint64
	nodeGenSeq   atomic.Uint64
	stopCh       chan struct{}
	flusherWG    sync.WaitGroup
}

// New constructs an unstarted s3cas ClusterDriver.
func New() *Driver {
	return &Driver{}
}

func (d *Driver) Name() string { return DriverName }

func (d *Driver) Start(ctx context.Context, cfg clusterbench.ClusterConfig) error {
	cfg = cfg.Normalized()
	ownDataDir := ""
	if cfg.DataDir == "" {
		tmp, err := os.MkdirTemp("", "s3cas-*")
		if err != nil {
			return err
		}
		cfg.DataDir = tmp
		ownDataDir = tmp
	}

	batchWin := defaultBatchWindow
	if raw := cfg.Extra["batch_window"]; raw != "" {
		if parsed, err := time.ParseDuration(raw); err == nil && parsed >= 0 {
			batchWin = parsed
		}
	}

	d.mu.Lock()
	if d.started {
		d.mu.Unlock()
		if ownDataDir != "" {
			_ = os.RemoveAll(ownDataDir)
		}
		return errors.New("s3cas: already started")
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
	d.s3cli = clusterbench.NewS3Client(objURL)
	d.batchWindow = batchWin
	d.nodes = make(map[int]*s3Node, cfg.Nodes)
	d.killed = make(map[int]bool)
	d.partitioned = make(map[int]bool)
	d.paused = make(map[int]bool)
	d.parts = make(map[uint64]*partState, cfg.Partitions)
	for p := uint64(1); p <= uint64(cfg.Partitions); p++ {
		d.parts[p] = &partState{partition: p}
	}
	d.started = true
	d.stopCh = make(chan struct{})
	d.mu.Unlock()

	for id := 1; id <= cfg.Nodes; id++ {
		n, err := d.openNode(id)
		if err != nil {
			_ = d.Close()
			return err
		}
		d.mu.Lock()
		d.nodes[id] = n
		d.mu.Unlock()
	}

	return nil
}

func (d *Driver) openNode(nodeID int) (*s3Node, error) {
	if err := os.MkdirAll(d.cfg.DataDir, 0o755); err != nil {
		return nil, err
	}
	nodeDir, err := os.MkdirTemp(d.cfg.DataDir, fmt.Sprintf("s3cas-n%d-*", nodeID))
	if err != nil {
		return nil, fmt.Errorf("s3cas: create node %d dir: %w", nodeID, err)
	}
	dbDir := filepath.Join(nodeDir, "treedb")
	snapDir := filepath.Join(nodeDir, "snapwork")
	if err := os.MkdirAll(snapDir, 0o755); err != nil {
		_ = os.RemoveAll(nodeDir)
		return nil, err
	}
	db, err := shared.OpenTreeDB(dbDir, false)
	if err != nil {
		_ = os.RemoveAll(nodeDir)
		return nil, fmt.Errorf("s3cas: open node %d treedb: %w", nodeID, err)
	}
	return &s3Node{
		id:          nodeID,
		gen:         d.nodeGenSeq.Add(1),
		dir:         nodeDir,
		snapWorkDir: snapDir,
		db:          db,
	}, nil
}

// -----------------------------------------------------------------------------
// ClusterDriver, CASDriver, and AppendTxnDriver Operations
// -----------------------------------------------------------------------------

func (d *Driver) Put(ctx context.Context, partition uint64, key, val []byte) error {
	_, err := d.submitWrite(ctx, shared.Command{
		Op:        shared.CmdPut,
		Partition: partition,
		Key:       append([]byte(nil), key...),
		Val:       append([]byte(nil), val...),
	})
	return err
}

func (d *Driver) Delete(ctx context.Context, partition uint64, key []byte) error {
	_, err := d.submitWrite(ctx, shared.Command{
		Op:        shared.CmdDelete,
		Partition: partition,
		Key:       append([]byte(nil), key...),
	})
	return err
}

func (d *Driver) CAS(ctx context.Context, partition uint64, key []byte, expectedExists bool, expectedVal, newVal []byte) (bool, []byte, bool, error) {
	res, err := d.submitWrite(ctx, shared.Command{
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
	return res.CASSwapped, res.ActualVal, res.ActualExists, nil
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
	res, err := d.submitWrite(ctx, shared.Command{
		Op:        shared.CmdTxnAppend,
		Partition: partition,
		TxnOps:    opsCopy,
	})
	if err != nil {
		return nil, err
	}
	return res.TxnResults, nil
}

func (d *Driver) submitWrite(ctx context.Context, cmd shared.Command) (shared.CommandResult, error) {
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return shared.CommandResult{}, clusterbench.ErrNotStarted
	}
	ps, ok := d.parts[cmd.Partition]
	if !ok {
		d.mu.RUnlock()
		return shared.CommandResult{}, clusterbench.ErrInvalidPartition
	}
	w := &writeWaiter{
		cmd:  cmd,
		done: make(chan writeReply, 1),
	}

	ps.batchMu.Lock()
	ps.pending = append(ps.pending, w)
	shouldSpawn := !ps.flusherActive
	if shouldSpawn {
		ps.flusherActive = true
		d.flusherWG.Add(1)
	}
	ps.batchMu.Unlock()
	d.mu.RUnlock()

	if shouldSpawn {
		go d.runPartitionFlusher(ps)
	}

	select {
	case rep := <-w.done:
		return rep.res, rep.err
	case <-ctx.Done():
		return shared.CommandResult{}, clusterbench.ErrAmbiguousWrite
	}
}

// runPartitionFlusher coalesces concurrent writes into micro-batches and exits
// as soon as pending drains (maintaining zero goroutines per idle partition!).
func (d *Driver) runPartitionFlusher(ps *partState) {
	defer d.flusherWG.Done()
	for {
		// Micro-batch coalescing window: wait up to batchWindow unless batch
		// is already large, driver is closing, or batchWindow == 0.
		if d.batchWindow > 0 {
			ps.batchMu.Lock()
			n := len(ps.pending)
			ps.batchMu.Unlock()
			if n < maxBatchOps {
				t := time.NewTimer(d.batchWindow)
				select {
				case <-d.stopCh:
					t.Stop()
				case <-t.C:
				}
			}
		}

		ps.batchMu.Lock()
		if len(ps.pending) == 0 {
			ps.flusherActive = false
			ps.batchMu.Unlock()
			return
		}
		take := len(ps.pending)
		if take > maxBatchOps {
			take = maxBatchOps
		}
		batch := make([]*writeWaiter, take)
		copy(batch, ps.pending[:take])
		ps.pending = ps.pending[take:]
		ps.batchMu.Unlock()

		select {
		case <-d.stopCh:
			for _, w := range batch {
				w.done <- writeReply{err: clusterbench.ErrClosed}
			}
			continue
		default:
		}
		d.flushBatch(ps, batch)
	}
}

func (d *Driver) flushBatch(ps *partState, batch []*writeWaiter) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	ps.ioMu.Lock()
	defer ps.ioMu.Unlock()

	node, _, err := d.ensureMountedLocked(ctx, ps, 0, false)
	if err != nil {
		for _, w := range batch {
			w.done <- writeReply{err: err}
		}
		return
	}

	cmds := make([]shared.Command, len(batch))
	for i, w := range batch {
		cmds[i] = w.cmd
	}
	frame := encodeDataWALFrame(ps.epoch, cmds)
	seq := ps.nextSeq
	wKey := walKey(ps.partition, seq)

	// Single atomic conditional PUT (If-None-Match: *) per micro-batch!
	_, putErr := d.s3cli.PutIfNoneMatch(ctx, wKey, frame)
	if putErr != nil {
		if errors.Is(putErr, clusterbench.ErrPreconditionFail) {
			// Fenced by a newer owner (HTTP 412)! Step down cleanly and return
			// definitive ErrPreconditionFail (:fail) so linearizability knows
			// this batch did NOT commit.
			ps.mounted = false
			d.activeMounts.Add(-1)
			for _, w := range batch {
				w.done <- writeReply{err: clusterbench.ErrPreconditionFail}
			}
			return
		}
		// Transient HTTP 503 or network error -> ambiguous outcome.
		for _, w := range batch {
			w.done <- writeReply{err: clusterbench.ErrAmbiguousWrite}
		}
		return
	}

	ps.nextSeq = seq + 1

	// WAL segment is now durably committed in S3! Apply atomically to local
	// TreeDB cache (protecting against concurrent KillNode via node.closeMu).
	node.closeMu.RLock()
	if node.closed {
		node.closeMu.RUnlock()
		ps.mounted = false
		d.activeMounts.Add(-1)
		for _, w := range batch {
			w.done <- writeReply{err: clusterbench.ErrAmbiguousWrite}
		}
		return
	}
	results, applyErr := shared.ApplyCommandsBatch(node.db, cmds)
	node.closeMu.RUnlock()

	if applyErr != nil {
		ps.mounted = false
		d.activeMounts.Add(-1)
		for _, w := range batch {
			w.done <- writeReply{err: clusterbench.ErrAmbiguousWrite}
		}
		return
	}

	for i, w := range batch {
		var res shared.CommandResult
		if i < len(results) {
			res = results[i]
		}
		w.done <- writeReply{res: res}
	}
}

func (d *Driver) Get(ctx context.Context, partition uint64, key []byte, consistency clusterbench.ReadConsistency) ([]byte, bool, error) {
	ps, err := d.getPartState(partition)
	if err != nil {
		return nil, false, err
	}

	ps.ioMu.Lock()
	defer ps.ioMu.Unlock()

	node, _, err := d.ensureMountedLocked(ctx, ps, 0, false)
	if err != nil {
		return nil, false, err
	}

	if consistency == clusterbench.ReadLinearizable {
		// Verify no newer owner has fenced nextSeq via a single S3 HEAD.
		// If HEAD returns 404 Not Found, this writer was still the exclusive
		// fenced owner at the HEAD timestamp -> local TreeDB read is strictly
		// linearizable!
		_, _, headErr := d.s3cli.Head(ctx, walKey(partition, ps.nextSeq))
		if headErr == nil {
			// nextSeq already exists -> we were fenced! Cold-mount fresh state.
			ps.mounted = false
			d.activeMounts.Add(-1)
			node, _, err = d.ensureMountedLocked(ctx, ps, 0, false)
			if err != nil {
				return nil, false, err
			}
		} else if !errors.Is(headErr, clusterbench.ErrObjectNotFound) {
			// Transient S3 503 or timeout -> cannot prove linearizability!
			return nil, false, headErr
		}
	}

	node.closeMu.RLock()
	defer node.closeMu.RUnlock()
	if node.closed {
		ps.mounted = false
		d.activeMounts.Add(-1)
		return nil, false, errors.New("s3cas: owner node closed")
	}
	return shared.TreeDBGet(node.db, shared.PartitionKey(partition, key))
}

// ensureMountedLocked ensures ps is actively mounted with an exclusive epoch
// fence on a healthy node (or preferredNodeID if > 0), returning the mounted
// node and the exact number of WAL data commands replayed during cold-mount
// hydration (excluding fencing records). Caller holds ps.ioMu.
func (d *Driver) ensureMountedLocked(ctx context.Context, ps *partState, preferredNodeID int, strictPreferred bool) (*s3Node, uint64, error) {
	if ps.mounted {
		node := d.healthyNode(ps.ownerNodeID)
		if node != nil && node.gen == ps.ownerGen && (preferredNodeID == 0 || preferredNodeID == ps.ownerNodeID) {
			return node, 0, nil
		}
		ps.mounted = false
		ps.ownerGen = 0
		d.activeMounts.Add(-1)
	}

	var targetNode *s3Node
	if strictPreferred {
		if preferredNodeID < 1 || preferredNodeID > d.cfg.Nodes {
			return nil, 0, clusterbench.ErrInvalidNode
		}
		targetNode = d.healthyNode(preferredNodeID)
		if targetNode == nil {
			return nil, 0, fmt.Errorf("s3cas: target node %d unavailable for mount", preferredNodeID)
		}
	} else {
		targetNode = d.pickMountNode(ps.partition, preferredNodeID)
	}
	if targetNode == nil {
		return nil, 0, errors.New("s3cas: no healthy node available to mount partition")
	}

	// 1. Atomically claim epoch+1 on p/<partition>/manifest.json using If-None-Match / If-Match.
	mKey := manifestKey(ps.partition)
	var (
		man  partitionManifest
		etag string
	)
	for attempt := 0; attempt < 16; attempt++ {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		raw, curETag, gerr := d.s3cli.Get(ctx, mKey)
		if errors.Is(gerr, clusterbench.ErrObjectNotFound) {
			man = partitionManifest{Epoch: 1}
			enc, _ := json.Marshal(man)
			newTag, perr := d.s3cli.PutIfNoneMatch(ctx, mKey, enc)
			if perr == nil {
				etag = newTag
				break
			}
			if errors.Is(perr, clusterbench.ErrPreconditionFail) {
				continue
			}
			return nil, 0, perr
		}
		if gerr != nil {
			return nil, 0, gerr
		}
		if err := json.Unmarshal(raw, &man); err != nil {
			return nil, 0, fmt.Errorf("s3cas: decode manifest: %w", err)
		}
		man.Epoch++
		enc, _ := json.Marshal(man)
		newTag, perr := d.s3cli.PutIfMatch(ctx, mKey, enc, curETag)
		if perr == nil {
			etag = newTag
			break
		}
		if errors.Is(perr, clusterbench.ErrPreconditionFail) {
			continue
		}
		return nil, 0, perr
	}
	if etag == "" {
		return nil, 0, errors.New("s3cas: manifest epoch CAS exhausted retries")
	}

	// 2. List WAL objects to discover max existing seq, then atomically place
	//    a Fence WAL segment at maxSeq+1 via PUT If-None-Match: *!
	prefix := walPrefix(ps.partition)
	objs, err := d.s3cli.List(ctx, prefix)
	if err != nil {
		return nil, 0, fmt.Errorf("s3cas: list wal: %w", err)
	}
	var existingSeqs []uint64
	maxSeq := man.LastCompactedSeq
	for _, o := range objs {
		if seq, ok := parseWALSeq(o.Key); ok {
			if seq > man.LastCompactedSeq {
				existingSeqs = append(existingSeqs, seq)
			}
			if seq > maxSeq {
				maxSeq = seq
			}
		}
	}
	sort.Slice(existingSeqs, func(i, j int) bool { return existingSeqs[i] < existingSeqs[j] })

	fenceSeq := maxSeq + 1
	fenceFrame := encodeFenceWALFrame(man.Epoch)
	fenced := false
	for attempt := 0; attempt < 32; attempt++ {
		if ctx.Err() != nil {
			return nil, 0, ctx.Err()
		}
		_, ferr := d.s3cli.PutIfNoneMatch(ctx, walKey(ps.partition, fenceSeq), fenceFrame)
		if ferr == nil {
			fenced = true
			break
		}
		if errors.Is(ferr, clusterbench.ErrPreconditionFail) {
			// A concurrent/zombie writer landed a segment at fenceSeq right
			// before our fence; include it in replay and fence fenceSeq+1!
			existingSeqs = append(existingSeqs, fenceSeq)
			fenceSeq++
			continue
		}
		return nil, 0, ferr
	}
	if !fenced {
		return nil, 0, errors.New("s3cas: WAL fence If-None-Match exhausted retries")
	}

	// 3. Hydrate local TreeDB cache: clear partition range -> restore immutable
	//    objstore snapshot (if any) -> replay WAL tail (LastCompactedSeq..fenceSeq-1].
	targetNode.closeMu.RLock()
	if targetNode.closed {
		targetNode.closeMu.RUnlock()
		return nil, 0, errors.New("s3cas: target node closed during mount")
	}
	if err := clearPartitionTreeDB(targetNode.db, ps.partition); err != nil {
		targetNode.closeMu.RUnlock()
		return nil, 0, err
	}
	if man.SnapshotPrefix != "" {
		if _, err := shared.RestorePartitionSnapshotWithClient(ctx, targetNode.db, ps.partition, d.objStoreURL, man.SnapshotPrefix, targetNode.snapWorkDir, d.s3cli.HTTP); err != nil {
			targetNode.closeMu.RUnlock()
			return nil, 0, fmt.Errorf("s3cas: restore snapshot %q: %w", man.SnapshotPrefix, err)
		}
	}
	sort.Slice(existingSeqs, func(i, j int) bool { return existingSeqs[i] < existingSeqs[j] })
	var (
		prevSeq      uint64
		replayedCmds uint64
	)
	for _, seq := range existingSeqs {
		if seq <= man.LastCompactedSeq || seq >= fenceSeq || seq == prevSeq {
			continue
		}
		prevSeq = seq
		raw, _, gerr := d.s3cli.Get(ctx, walKey(ps.partition, seq))
		if gerr != nil {
			targetNode.closeMu.RUnlock()
			return nil, 0, fmt.Errorf("s3cas: replay wal seq %d: %w", seq, gerr)
		}
		kind, cmds, derr := decodeWALFrame(raw)
		if derr != nil {
			targetNode.closeMu.RUnlock()
			return nil, 0, derr
		}
		if kind == walFrameData && len(cmds) > 0 {
			if _, aerr := shared.ApplyCommandsBatch(targetNode.db, cmds); aerr != nil {
				targetNode.closeMu.RUnlock()
				return nil, 0, aerr
			}
			replayedCmds += uint64(len(cmds))
		}
	}
	targetNode.closeMu.RUnlock()

	ps.mounted = true
	ps.ownerNodeID = targetNode.id
	ps.ownerGen = targetNode.gen
	ps.epoch = man.Epoch
	ps.nextSeq = fenceSeq + 1
	ps.manifest = man
	ps.manifestTag = etag
	d.activeMounts.Add(1)
	return targetNode, replayedCmds, nil
}

// -----------------------------------------------------------------------------
// Fault Injection, Snapshot Compaction, Telemetry & Lifecycle
// -----------------------------------------------------------------------------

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
	d.killed[nodeID] = true
	old := d.nodes[nodeID]
	delete(d.nodes, nodeID)
	d.mu.Unlock()

	if old != nil {
		old.close()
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
		d.mu.Lock()
		delete(d.killed, nodeID)
		delete(d.paused, nodeID)
		d.mu.Unlock()
		return nil
	}
	n, err := d.openNode(nodeID)
	if err != nil {
		return err
	}
	d.mu.Lock()
	if d.closed {
		d.mu.Unlock()
		n.close()
		return clusterbench.ErrClosed
	}
	delete(d.killed, nodeID)
	delete(d.paused, nodeID)
	d.nodes[nodeID] = n
	d.mu.Unlock()
	return nil
}

func (d *Driver) PartitionNode(nodeID int) error {
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return clusterbench.ErrInvalidNode
	}
	d.mu.Lock()
	d.partitioned[nodeID] = true
	d.mu.Unlock()
	return nil
}

func (d *Driver) HealNetwork() error {
	d.mu.Lock()
	clear(d.partitioned)
	clear(d.paused)
	d.mu.Unlock()
	return nil
}

func (d *Driver) SetLinkDelay(delay, jitter time.Duration) {
	// Zero-Raft S3CAS has no inter-node RPC links; object-store RTT governs latency.
}

func (d *Driver) PauseNode(nodeID int) error {
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return clusterbench.ErrInvalidNode
	}
	d.mu.Lock()
	d.paused[nodeID] = true
	d.mu.Unlock()
	return nil
}

func (d *Driver) ResumeNode(nodeID int) error {
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		return clusterbench.ErrInvalidNode
	}
	d.mu.Lock()
	delete(d.paused, nodeID)
	d.mu.Unlock()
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
	ps, err := d.getPartState(partition)
	if err != nil {
		return 0, false
	}
	ps.ioMu.Lock()
	defer ps.ioMu.Unlock()
	if ps.mounted {
		return ps.ownerNodeID, true
	}
	return 1, true
}

// GetFromNode implements clusterbench.ReplicaVerifyDriver by reading directly
// from nodeID's local TreeDB cache for partition.
func (d *Driver) GetFromNode(ctx context.Context, nodeID int, partition uint64, key []byte) ([]byte, bool, error) {
	if ctx.Err() != nil {
		return nil, false, ctx.Err()
	}
	d.mu.RLock()
	if !d.started || d.closed {
		d.mu.RUnlock()
		return nil, false, clusterbench.ErrNotStarted
	}
	if _, ok := d.parts[partition]; !ok {
		d.mu.RUnlock()
		return nil, false, clusterbench.ErrInvalidPartition
	}
	if nodeID < 1 || nodeID > d.cfg.Nodes {
		d.mu.RUnlock()
		return nil, false, clusterbench.ErrInvalidNode
	}
	node := d.nodes[nodeID]
	d.mu.RUnlock()
	if node == nil {
		return nil, false, errors.New("s3cas: node stopped")
	}
	node.closeMu.RLock()
	defer node.closeMu.RUnlock()
	if node.closed {
		return nil, false, errors.New("s3cas: node closed")
	}
	return shared.TreeDBGet(node.db, shared.PartitionKey(partition, key))
}

// TriggerSnapshotAndRejoin publishes an immutable treedb.dev/objstore snapshot
// of partition into S3Sim, atomically compacts manifest.json via If-Match CAS,
// heals/restarts laggingNodeID, and cold-mounts partition on laggingNodeID from
// the published snapshot + any concurrent foreground WAL tail.
func (d *Driver) TriggerSnapshotAndRejoin(ctx context.Context, partition uint64, laggingNodeID int) (clusterbench.SnapshotRejoinResult, error) {
	start := time.Now()
	s3Start := d.s3cli.Stats()
	wireStart := s3Start.BytesSent + s3Start.BytesRecv
	ps, err := d.getPartState(partition)
	if err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	ps.ioMu.Lock()
	node, _, err := d.ensureMountedLocked(ctx, ps, 0, false)
	if err != nil {
		ps.ioMu.Unlock()
		return clusterbench.SnapshotRejoinResult{}, err
	}
	snapSeq := uint64(0)
	if ps.nextSeq > 0 {
		snapSeq = ps.nextSeq - 1
	}
	prefix := fmt.Sprintf("s3cas/p%d/snap-%d", partition, snapSeq)
	snapID := fmt.Sprintf("s3cas-p%d-seq%d", partition, snapSeq)

	node.closeMu.RLock()
	if node.closed {
		node.closeMu.RUnlock()
		ps.ioMu.Unlock()
		return clusterbench.SnapshotRejoinResult{}, errors.New("s3cas: owner node closed")
	}
	meta, err := shared.PublishPartitionSnapshotWithClient(ctx, node.db, partition, snapSeq, d.objStoreURL, prefix, snapID, node.snapWorkDir, d.s3cli.HTTP)
	node.closeMu.RUnlock()
	if err != nil {
		ps.ioMu.Unlock()
		return clusterbench.SnapshotRejoinResult{}, err
	}

	// Atomically update manifest.json with If-Match CAS to point to snapshot!
	updatedMan := ps.manifest
	updatedMan.LastCompactedSeq = snapSeq
	updatedMan.SnapshotPrefix = meta.Prefix
	updatedMan.SnapshotID = meta.SnapshotID
	enc, _ := json.Marshal(updatedMan)
	newTag, err := d.s3cli.PutIfMatch(ctx, manifestKey(partition), enc, ps.manifestTag)
	if err != nil {
		ps.ioMu.Unlock()
		return clusterbench.SnapshotRejoinResult{}, fmt.Errorf("s3cas: manifest CAS update: %w", err)
	}
	ps.manifest = updatedMan
	ps.manifestTag = newTag
	ps.ioMu.Unlock()

	// Heal network and ensure laggingNodeID is healthy, then cold-mount on laggingNodeID!
	_ = d.HealNetwork()
	if err := d.RestartNode(ctx, laggingNodeID); err != nil {
		return clusterbench.SnapshotRejoinResult{}, err
	}

	ps.ioMu.Lock()
	_, replayEntries, mountErr := d.ensureMountedLocked(ctx, ps, laggingNodeID, true)
	ps.ioMu.Unlock()
	if mountErr != nil {
		return clusterbench.SnapshotRejoinResult{}, mountErr
	}

	s3End := d.s3cli.Stats()
	wireEnd := s3End.BytesSent + s3End.BytesRecv
	return clusterbench.SnapshotRejoinResult{
		Partition:     partition,
		LaggingNodeID: laggingNodeID,
		SnapshotID:    meta.SnapshotID,
		SnapshotBytes: meta.SnapshotBytes,
		WireBytes:     wireEnd - wireStart,
		ReplayEntries: replayEntries,
		Duration:      time.Since(start),
	}, nil
}

func (d *Driver) Telemetry(ctx context.Context) (clusterbench.ClusterTelemetry, error) {
	var t clusterbench.ClusterTelemetry
	clusterbench.CollectProcessTelemetry(&t)

	d.mu.RLock()
	dataDir := d.cfg.DataDir
	ownS3 := d.ownS3
	s3cli := d.s3cli
	totalParts := d.cfg.Partitions
	d.mu.RUnlock()

	active := int(d.activeMounts.Load())
	if active < 0 {
		active = 0
	}
	if active > totalParts {
		active = totalParts
	}
	t.ActiveGroups = active
	t.QuiescentGroups = totalParts - active
	t.DiskBytes = clusterbench.DirSizeBytes(dataDir)
	t.StorageLayout = "s3-cas-wal+local-treedb-nvme-cache"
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
	} else if s3cli != nil {
		s := s3cli.Stats()
		t.S3PutCount = s.PutCount
		t.S3GetCount = s.GetCount
		t.S3RangeCount = s.RangeCount
		t.S3Conflict412Count = s.Conflict412Count
		t.S3BytesWritten = s.BytesSent
		t.S3BytesRead = s.BytesRecv
		t.WireBytesSent = s.BytesSent
		t.WireBytesRecv = s.BytesRecv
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
	stopCh := d.stopCh
	nodes := make([]*s3Node, 0, len(d.nodes))
	for _, n := range d.nodes {
		nodes = append(nodes, n)
	}
	clear(d.nodes)
	s3 := d.ownS3
	ownDir := d.ownDataDir
	d.ownDataDir = ""
	d.mu.Unlock()

	if stopCh != nil {
		close(stopCh)
	}
	d.flusherWG.Wait()
	for _, n := range nodes {
		n.close()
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
// Internal Helpers
// -----------------------------------------------------------------------------

func (d *Driver) getPartState(partition uint64) (*partState, error) {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if !d.started || d.closed {
		return nil, clusterbench.ErrNotStarted
	}
	ps, ok := d.parts[partition]
	if !ok {
		return nil, clusterbench.ErrInvalidPartition
	}
	return ps, nil
}

func (d *Driver) healthyNode(nodeID int) *s3Node {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if d.killed[nodeID] || d.partitioned[nodeID] || d.paused[nodeID] {
		return nil
	}
	return d.nodes[nodeID]
}

func (d *Driver) pickMountNode(partition uint64, preferred int) *s3Node {
	d.mu.RLock()
	defer d.mu.RUnlock()
	if preferred >= 1 && preferred <= d.cfg.Nodes {
		if !d.killed[preferred] && !d.partitioned[preferred] && !d.paused[preferred] {
			if n := d.nodes[preferred]; n != nil {
				return n
			}
		}
	}
	// Prefer initial_leader if healthy; otherwise pick first healthy node.
	startID := 1
	if raw := d.cfg.Extra["initial_leader"]; raw != "" {
		if v, err := strconv.Atoi(raw); err == nil && v >= 1 && v <= d.cfg.Nodes {
			startID = v
		}
	}
	for off := 0; off < d.cfg.Nodes; off++ {
		id := ((startID - 1 + off) % d.cfg.Nodes) + 1
		if d.killed[id] || d.partitioned[id] || d.paused[id] {
			continue
		}
		if n := d.nodes[id]; n != nil {
			return n
		}
	}
	return nil
}

func manifestKey(partition uint64) string {
	return fmt.Sprintf("p/%d/manifest.json", partition)
}

func walPrefix(partition uint64) string {
	return fmt.Sprintf("p/%d/wal/", partition)
}

func walKey(partition, seq uint64) string {
	return fmt.Sprintf("p/%d/wal/%020d.wal", partition, seq)
}

func parseWALSeq(key string) (uint64, bool) {
	base := key
	if idx := strings.LastIndexByte(key, '/'); idx >= 0 {
		base = key[idx+1:]
	}
	if !strings.HasSuffix(base, ".wal") {
		return 0, false
	}
	numStr := strings.TrimSuffix(base, ".wal")
	v, err := strconv.ParseUint(numStr, 10, 64)
	return v, err == nil
}

func encodeDataWALFrame(epoch uint64, cmds []shared.Command) []byte {
	body := shared.EncodeCommandBatch(cmds)
	buf := make([]byte, 1+8+len(body))
	buf[0] = walFrameData
	binary.BigEndian.PutUint64(buf[1:9], epoch)
	copy(buf[9:], body)
	return buf
}

func encodeFenceWALFrame(epoch uint64) []byte {
	var buf [9]byte
	buf[0] = walFrameFence
	binary.BigEndian.PutUint64(buf[1:9], epoch)
	return buf[:]
}

func decodeWALFrame(raw []byte) (byte, []shared.Command, error) {
	if len(raw) < 9 {
		return 0, nil, errors.New("s3cas: truncated wal frame")
	}
	kind := raw[0]
	if kind == walFrameFence {
		return walFrameFence, nil, nil
	}
	if kind != walFrameData {
		return 0, nil, fmt.Errorf("s3cas: unknown wal frame kind %d", kind)
	}
	cmds, err := shared.DecodeCommandBatch(raw[9:])
	return walFrameData, cmds, err
}

func clearPartitionTreeDB(db *treedb.DB, partition uint64) error {
	start, end := shared.PartitionRange(partition)
	it, err := db.Iterator(start, end)
	if err != nil {
		return err
	}
	var keys [][]byte
	for it.Valid() {
		keys = append(keys, it.KeyCopy(nil))
		it.Next()
	}
	itErr := it.Error()
	_ = it.Close()
	if itErr != nil {
		return itErr
	}
	if len(keys) == 0 {
		return nil
	}
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, k := range keys {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return b.Write()
}
