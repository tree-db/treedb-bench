package etcdmultiraft

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/shared"
)

func TestEtcdMultiRaft_CRUDQuiescenceFailoverAndSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	drv := New()
	err = drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  8,
		DataDir:     t.TempDir(),
		FSync:       true,
		ObjStoreURL: s3.URL(),
		Extra:       map[string]string{"initial_leader": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// 1. Put / Linearizable Get / Eventual Get / Delete across partitions.
	for p := uint64(1); p <= 8; p++ {
		val := []byte(fmt.Sprintf("val-p%d", p))
		if err := drv.Put(ctx, p, []byte("k1"), val); err != nil {
			t.Fatalf("Put p%d: %v", p, err)
		}
		got, found, err := drv.Get(ctx, p, []byte("k1"), clusterbench.ReadLinearizable)
		if err != nil || !found || !bytes.Equal(got, val) {
			t.Fatalf("Linearizable Get p%d: got=%q found=%v err=%v", p, string(got), found, err)
		}
	}

	if err := drv.Delete(ctx, 1, []byte("k1")); err != nil {
		t.Fatalf("Delete: %v", err)
	}
	if _, found, err := drv.Get(ctx, 1, []byte("k1"), clusterbench.ReadLinearizable); err != nil || found {
		t.Fatalf("expected deleted key absent, found=%v err=%v", found, err)
	}

	// Atomic CAS + Elle TxnAppend inside Raft apply.
	swapped, actual, exists, err := drv.CAS(ctx, 1, []byte("cas-k"), false, nil, []byte("v1"))
	if err != nil || !swapped || !exists || string(actual) != "v1" {
		t.Fatalf("CAS create expected swap, got swapped=%v actual=%q exists=%v err=%v", swapped, string(actual), exists, err)
	}
	txnRes, err := drv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "list", Value: 1},
		{Kind: clusterbench.TxnOpAppend, Key: "list", Value: 2},
		{Kind: clusterbench.TxnOpRead, Key: "list"},
	})
	if err != nil || len(txnRes) != 3 || len(txnRes[2].Result) != 2 || txnRes[2].Result[0] != 1 || txnRes[2].Result[1] != 2 {
		t.Fatalf("TxnAppend mismatch: %+v err=%v", txnRes, err)
	}

	// 2. Verify idle groups enter quiescence (zero goroutines per idle group).
	time.Sleep(450 * time.Millisecond)
	tel, err := drv.Telemetry(ctx)
	if err != nil {
		t.Fatalf("Telemetry: %v", err)
	}
	if tel.QuiescentGroups == 0 {
		t.Fatalf("expected idle groups to quiesce, got active=%d quiescent=%d", tel.ActiveGroups, tel.QuiescentGroups)
	}
	if tel.FSyncCount == 0 {
		t.Fatalf("expected non-zero shared GroupWAL fsync count")
	}

	// 3. Kill node 1 -> surviving quorum serves all partitions without losing writes!
	if err := drv.KillNode(ctx, 1); err != nil {
		t.Fatalf("KillNode(1): %v", err)
	}
	for p := uint64(2); p <= 8; p++ {
		want := []byte(fmt.Sprintf("val-p%d", p))
		got, found, err := drv.Get(ctx, p, []byte("k1"), clusterbench.ReadLinearizable)
		if err != nil || !found || !bytes.Equal(got, want) {
			t.Fatalf("post-kill Get p%d: got=%q found=%v err=%v", p, string(got), found, err)
		}
	}
	if err := drv.RestartNode(ctx, 1); err != nil {
		t.Fatalf("RestartNode(1): %v", err)
	}

	// 4. Snapshot publish & lagging follower catch-up via S3Sim objstore.
	lagNode := 3
	if leaderID, ok := drv.LeaderNode(2); ok && leaderID == lagNode {
		lagNode = 2
	}
	if err := drv.PartitionNode(lagNode); err != nil {
		t.Fatalf("PartitionNode(%d): %v", lagNode, err)
	}
	for i := 0; i < 16; i++ {
		if err := drv.Put(ctx, 2, []byte(fmt.Sprintf("s%02d", i)), []byte("snap-payload")); err != nil {
			t.Fatalf("Put burst %d: %v", i, err)
		}
	}
	snapRes, err := drv.TriggerSnapshotAndRejoin(ctx, 2, lagNode)
	if err != nil {
		t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
	}
	if snapRes.SnapshotBytes <= 0 {
		t.Fatalf("expected SnapshotBytes > 0, got %+v", snapRes)
	}
	// Verify suite-owned external ObjStoreURL telemetry reports non-zero S3 ops & bytes!
	snapTel, err := drv.Telemetry(ctx)
	if err != nil {
		t.Fatalf("Telemetry after snapshot: %v", err)
	}
	if snapTel.S3PutCount == 0 || snapTel.S3GetCount == 0 || snapTel.S3BytesWritten == 0 || snapTel.S3BytesRead == 0 {
		t.Fatalf("expected non-zero S3 telemetry after snapshot publish/restore against external ObjStoreURL, got %+v", snapTel)
	}
}

func TestEtcdMultiRaft_RestartDoesNotDuplicateTxnAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	drv := New()
	err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:      3,
		Partitions: 1,
		DataDir:    t.TempDir(),
		FSync:      true,
		Extra:      map[string]string{"initial_leader": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	res, err := drv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "seq", Value: 10},
		{Kind: clusterbench.TxnOpAppend, Key: "seq", Value: 20},
		{Kind: clusterbench.TxnOpRead, Key: "seq"},
	})
	if err != nil {
		t.Fatalf("TxnAppend initial: %v", err)
	}
	want := []int64{10, 20}
	if !reflect.DeepEqual(res[2].Result, want) {
		t.Fatalf("initial list=%v want %v", res[2].Result, want)
	}

	// Restart every node sequentially; WAL replay must NOT duplicate TxnAppend!
	for _, id := range []int{1, 2, 3} {
		if err := drv.KillNode(ctx, id); err != nil {
			t.Fatalf("KillNode(%d): %v", id, err)
		}
		if err := drv.RestartNode(ctx, id); err != nil {
			t.Fatalf("RestartNode(%d): %v", id, err)
		}
		checkRes, err := drv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
			{Kind: clusterbench.TxnOpRead, Key: "seq"},
		})
		if err != nil {
			t.Fatalf("TxnAppend read after restarting node %d: %v", id, err)
		}
		if !reflect.DeepEqual(checkRes[0].Result, want) {
			t.Fatalf("after restarting node %d: got list=%v want %v (non-idempotent replay duplicated entries!)", id, checkRes[0].Result, want)
		}
	}

	// Verify subsequent append builds cleanly on exact state [10, 20] -> [10, 20, 30].
	res2, err := drv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "seq", Value: 30},
		{Kind: clusterbench.TxnOpRead, Key: "seq"},
	})
	if err != nil {
		t.Fatalf("TxnAppend +30: %v", err)
	}
	want2 := []int64{10, 20, 30}
	if !reflect.DeepEqual(res2[1].Result, want2) {
		t.Fatalf("final list=%v want %v", res2[1].Result, want2)
	}
}

func TestEtcdMultiRaft_SnapshotRestoreFailureDoesNotAdvanceAppliedIndex(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	dataDir := t.TempDir()
	drv := New()
	err = drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     dataDir,
		FSync:       true,
		ObjStoreURL: s3.URL(),
		Extra:       map[string]string{"initial_leader": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	if err := drv.Put(ctx, 1, []byte("seed"), []byte("v0")); err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	lagNode := 3
	if lid, ok := drv.LeaderNode(1); ok && lid == lagNode {
		lagNode = 2
	}
	if err := drv.PartitionNode(lagNode); err != nil {
		t.Fatalf("PartitionNode(%d): %v", lagNode, err)
	}
	for i := 0; i < 12; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%02d", i)), []byte("payload")); err != nil {
			t.Fatalf("burst Put %d: %v", i, err)
		}
	}

	drv.mu.RLock()
	lag := drv.nodes[lagNode]
	drv.mu.RUnlock()
	beforeIdx := lag.groupAppliedIndex(ctx, 1)

	leader := drv.pickLeaderNode(1)
	if leader == nil {
		t.Fatal("expected active leader")
	}
	snapMeta, err := leader.createAndCompactSnapshot(ctx, 1)
	if err != nil {
		t.Fatalf("createAndCompactSnapshot: %v", err)
	}
	if snapMeta.AppliedIndex <= beforeIdx {
		t.Fatalf("expected snapshot index %d > beforeIdx %d", snapMeta.AppliedIndex, beforeIdx)
	}

	// Inject S3 503 failure BEFORE healing network so lagging node receives
	// MsgSnap while remote snapshot fetch fails.
	s3.SetFaultInjection(clusterbench.S3FaultConfig{FailAll503: true})
	_ = drv.HealNetwork()

	deadline := time.Now().Add(5 * time.Second)
	var observedErr error
	for time.Now().Before(deadline) {
		observedErr = lag.groupSnapshotError(ctx, 1)
		if observedErr != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if observedErr == nil {
		t.Fatal("expected lagging node to record snapshot restoration error when S3 returns 503")
	}
	afterFailIdx := lag.groupAppliedIndex(ctx, 1)
	if afterFailIdx >= snapMeta.AppliedIndex {
		t.Fatalf("appliedIndex advanced despite failed snapshot restore: before=%d after=%d snap=%d",
			beforeIdx, afterFailIdx, snapMeta.AppliedIndex)
	}

	// Clear S3 fault: lagging node should now restore and catch up cleanly!
	s3.ClearFaults()
	drv.wakePartition(1)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if lag.groupAppliedIndex(ctx, 1) >= snapMeta.AppliedIndex && lag.groupSnapshotError(ctx, 1) == nil {
			break
		}
		drv.wakePartition(1)
		time.Sleep(25 * time.Millisecond)
	}
	gotIdx := lag.groupAppliedIndex(ctx, 1)
	gotSnapErr := lag.groupSnapshotError(ctx, 1)
	if gotIdx < snapMeta.AppliedIndex || gotSnapErr != nil {
		t.Fatalf("expected lagging node to recover after S3 healed: got idx=%d (want >=%d) snapErr=%v",
			gotIdx, snapMeta.AppliedIndex, gotSnapErr)
	}

	// Verify restart path ALSO fails closed if snapshot restore from S3 fails
	// when TreeDB needs to be rehydrated from a persisted WAL snapshot.
	if err := drv.KillNode(ctx, lagNode); err != nil {
		t.Fatalf("KillNode(%d): %v", lagNode, err)
	}
	// Remove lagNode's local TreeDB dir (leaving its WAL with WALRecordSnapshot
	// intact) so RestartNode must restore the snapshot from S3.
	if err := os.RemoveAll(filepath.Join(dataDir, fmt.Sprintf("node-%d", lagNode), "treedb")); err != nil {
		t.Fatalf("remove treedb dir: %v", err)
	}
	s3.SetFaultInjection(clusterbench.S3FaultConfig{FailAll503: true})
	if err := drv.RestartNode(ctx, lagNode); err == nil {
		t.Fatal("expected RestartNode to fail when restoring persisted WAL snapshot from S3 fails")
	}
	s3.ClearFaults()
	if err := drv.RestartNode(ctx, lagNode); err != nil {
		t.Fatalf("expected RestartNode to succeed once S3 healed, got: %v", err)
	}

	// Verify fresh Start() against an existing DataDir with a persisted WAL
	// snapshot (and cleared TreeDB) ALSO restores from S3 and fails closed on 503.
	if err := drv.Close(); err != nil {
		t.Fatalf("Close before cold Start: %v", err)
	}
	if err := os.RemoveAll(filepath.Join(dataDir, fmt.Sprintf("node-%d", lagNode), "treedb")); err != nil {
		t.Fatalf("remove treedb dir before cold Start: %v", err)
	}
	s3.SetFaultInjection(clusterbench.S3FaultConfig{FailAll503: true})
	drvFail := New()
	if err := drvFail.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     dataDir,
		FSync:       true,
		ObjStoreURL: s3.URL(),
	}); err == nil {
		_ = drvFail.Close()
		t.Fatal("expected Start() on existing DataDir to fail closed when persisted WAL snapshot restore fails")
	}
	s3.ClearFaults()
	drv2 := New()
	if err := drv2.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     dataDir,
		FSync:       true,
		ObjStoreURL: s3.URL(),
	}); err != nil {
		t.Fatalf("expected Start() on existing DataDir to restore persisted WAL snapshot once S3 healed: %v", err)
	}
	defer func() { _ = drv2.Close() }()
	drv2.mu.RLock()
	lag2 := drv2.nodes[lagNode]
	drv2.mu.RUnlock()
	val, found, err := lag2.readLocal(1, []byte("k00"))
	if err != nil || !found || string(val) != "payload" {
		t.Fatalf("expected cold-started node %d to have restored snapshot key k00, got val=%q found=%v err=%v", lagNode, string(val), found, err)
	}
}

func TestEtcdMultiRaft_SnapshotRestoreMidFailureRejectsLocalReads(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	// Proxy that allows manifest/metadata GETs (so OpenRemoteSnapshot succeeds
	// and RestorePartitionSnapshot runs clearRange on dstDB!) while failing
	// HTTP Range GETs (remote value-log segment reads) with 503 when enabled!
	var failRangeGets atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failRangeGets.Load() && r.Method == http.MethodGet && r.Header.Get("Range") != "" {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		req, err := http.NewRequestWithContext(r.Context(), r.Method, s3.URL()+r.URL.RequestURI(), r.Body)
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		req.Header = r.Header.Clone()
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			w.WriteHeader(http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		for k, vv := range resp.Header {
			for _, v := range vv {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	drv := New()
	err = drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     t.TempDir(),
		FSync:       false,
		ObjStoreURL: proxy.URL,
		Extra:       map[string]string{"initial_leader": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// Values > PointerThreshold (256B) are stored in remote value-log segments,
	// so streaming keys during RestorePartitionSnapshot issues HTTP Range GETs.
	largeVal := bytes.Repeat([]byte("V"), 1024)
	if err := drv.Put(ctx, 1, []byte("seed"), largeVal); err != nil {
		t.Fatalf("seed Put: %v", err)
	}

	lagNode := 3
	if lid, ok := drv.LeaderNode(1); ok && lid == lagNode {
		lagNode = 2
	}
	drv.mu.RLock()
	lag := drv.nodes[lagNode]
	drv.mu.RUnlock()

	// Wait until the follower has actually replicated and applied "seed" into
	// its local TreeDB BEFORE partitioning it, guaranteeing clearRange has a
	// real key to wipe during snapshot restoration!
	seedDeadline := time.Now().Add(5 * time.Second)
	seedReplicated := false
	for time.Now().Before(seedDeadline) {
		if val, found, rerr := lag.readLocal(1, []byte("seed")); rerr == nil && found && bytes.Equal(val, largeVal) {
			seedReplicated = true
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if !seedReplicated {
		t.Fatalf("follower node %d did not replicate seed key before partition", lagNode)
	}

	if err := drv.PartitionNode(lagNode); err != nil {
		t.Fatalf("PartitionNode: %v", err)
	}
	for i := 0; i < 12; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%02d", i)), largeVal); err != nil {
			t.Fatalf("burst Put %d: %v", i, err)
		}
	}

	leader := drv.pickLeaderNode(1)
	if leader == nil {
		t.Fatal("expected active leader")
	}
	snapMeta, err := leader.createAndCompactSnapshot(ctx, 1)
	if err != nil {
		t.Fatalf("createAndCompactSnapshot: %v", err)
	}

	failRangeGets.Store(true)
	_ = drv.HealNetwork()

	deadline := time.Now().Add(5 * time.Second)
	var snapErr error
	for time.Now().Before(deadline) {
		snapErr = lag.groupSnapshotError(ctx, 1)
		if snapErr != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if snapErr == nil {
		t.Fatal("expected mid-restore snapshot error when Range GETs return 503")
	}

	// Confirm clearRange actually wiped local seed key in TreeDB AND that
	// readLocal rejects reads instead of exposing empty/partial partition state!
	lag.dbMu.RLock()
	_, rawFound, rawErr := shared.TreeDBGet(lag.db, shared.PartitionKey(1, []byte("seed")))
	lag.dbMu.RUnlock()
	if rawErr != nil {
		t.Fatalf("raw TreeDBGet: %v", rawErr)
	}
	if rawFound {
		t.Fatal("expected clearRange to have cleared seed key before mid-restore Range GET failure")
	}
	if val, found, rerr := lag.readLocal(1, []byte("seed")); rerr == nil {
		t.Fatalf("expected readLocal to reject read while snapshot restore is incomplete, got val=%q found=%v err=nil", string(val), found)
	}

	// Clear Range GET fault -> lagging node finishes restore and readLocal recovers!
	failRangeGets.Store(false)
	drv.wakePartition(1)
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if lag.groupAppliedIndex(ctx, 1) >= snapMeta.AppliedIndex && lag.groupSnapshotError(ctx, 1) == nil {
			break
		}
		drv.wakePartition(1)
		time.Sleep(25 * time.Millisecond)
	}
	if lag.groupAppliedIndex(ctx, 1) < snapMeta.AppliedIndex || lag.groupSnapshotError(ctx, 1) != nil {
		t.Fatalf("expected lagging node recovery after Range fault cleared: idx=%d snap=%d err=%v",
			lag.groupAppliedIndex(ctx, 1), snapMeta.AppliedIndex, lag.groupSnapshotError(ctx, 1))
	}
	val, found, rerr := lag.readLocal(1, []byte("seed"))
	if rerr != nil || !found || !bytes.Equal(val, largeVal) {
		t.Fatalf("expected readLocal to succeed after restore completed: found=%v len=%d err=%v", found, len(val), rerr)
	}
}

func TestEtcdMultiRaft_ApplyErrorHaltsGroupWithoutAdvancing(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drv := New()
	err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:      3,
		Partitions: 1,
		DataDir:    t.TempDir(),
		FSync:      false,
		Extra:      map[string]string{"initial_leader": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	if err := drv.Put(ctx, 1, []byte("good"), []byte("val")); err != nil {
		t.Fatalf("Put good: %v", err)
	}
	leader := drv.pickLeaderNode(1)
	if leader == nil {
		t.Fatal("expected active leader")
	}
	// 1. Public TxnAppend admission MUST reject unsupported TxnAppendOpKind
	//    upfront BEFORE consensus without halting the partition!
	if _, err := drv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnAppendOpKind(99), Key: "bad"},
	}); err == nil || !strings.Contains(err.Error(), "unknown TxnAppendOpKind") {
		t.Fatalf("expected public TxnAppend admission to reject invalid op kind, got: %v", err)
	}
	if err := drv.Put(ctx, 1, []byte("still-healthy"), []byte("yes")); err != nil {
		t.Fatalf("partition must remain healthy after admission rejection: %v", err)
	}
	beforeIdx := leader.groupAppliedIndex(ctx, 1)

	// 2. Inject a malformed CmdTxnAppend entry BELOW public admission so Raft
	//    commits it and applyEntriesToGroup returns a real state-machine error.
	_, err = drv.proposeCommand(ctx, shared.Command{
		Op:        shared.CmdTxnAppend,
		Partition: 1,
		TxnOps: []clusterbench.TxnAppendOp{
			{Kind: clusterbench.TxnAppendOpKind(99), Key: "bad"},
		},
	})
	if err == nil {
		t.Fatal("expected malformed committed entry to fail apply")
	}

	deadline := time.Now().Add(3 * time.Second)
	var applyErr error
	for time.Now().Before(deadline) {
		applyErr = leader.groupApplyError(ctx, 1)
		if applyErr != nil {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if applyErr == nil || !strings.Contains(applyErr.Error(), "unknown TxnAppendOpKind") {
		t.Fatalf("expected groupApplyError to record state-machine failure, got: %v", applyErr)
	}
	if afterIdx := leader.groupAppliedIndex(ctx, 1); afterIdx != beforeIdx {
		t.Fatalf("appliedIndex advanced past failed entry: before=%d after=%d", beforeIdx, afterIdx)
	}
	if _, _, rerr := leader.readLocal(1, []byte("good")); rerr == nil {
		t.Fatal("expected ReadEventual (readLocal) to be rejected after apply error")
	}
	if _, _, lerr := leader.linearizableRead(ctx, 1, []byte("good")); lerr == nil {
		t.Fatal("expected linearizableRead to be rejected after apply error")
	}
	if _, serr := leader.createAndCompactSnapshot(ctx, 1); serr == nil {
		t.Fatal("expected snapshot creation to be rejected after apply error")
	}
	if _, perr := leader.propose(ctx, 1, 999999, []byte("blocked-write")); perr == nil {
		t.Fatal("expected subsequent proposal on halted partition to be rejected after apply error")
	}
}

func TestEtcdMultiRaft_EntryChunkingSplitsWithinLimit(t *testing.T) {
	entries := make([]*raftpb.Entry, 6)
	for i := range entries {
		et := raftpb.EntryNormal
		entries[i] = &raftpb.Entry{
			Index: proto.Uint64(uint64(i + 1)),
			Term:  proto.Uint64(1),
			Type:  &et,
			Data:  bytes.Repeat([]byte{byte('a' + i)}, 40),
		}
	}
	// Limit each chunk to 120 bytes so 6 entries (~52 bytes each) split cleanly
	// across multiple replayable WAL frames.
	chunks, err := encodeEntryChunks(entries, 120)
	if err != nil {
		t.Fatalf("encodeEntryChunks: %v", err)
	}
	if len(chunks) < 3 {
		t.Fatalf("expected multi-chunk split, got %d chunk(s)", len(chunks))
	}
	var decoded []*raftpb.Entry
	for i, ch := range chunks {
		if len(ch) > 120 {
			t.Fatalf("chunk[%d] exceeded limit: len=%d > 120", i, len(ch))
		}
		got, err := decodeEntries(ch)
		if err != nil {
			t.Fatalf("decodeEntries(chunk %d): %v", i, err)
		}
		decoded = append(decoded, got...)
	}
	if len(decoded) != len(entries) {
		t.Fatalf("decoded %d entries, want %d", len(decoded), len(entries))
	}
	for i := range entries {
		if decoded[i].GetIndex() != entries[i].GetIndex() || !bytes.Equal(decoded[i].GetData(), entries[i].GetData()) {
			t.Fatalf("entry[%d] mismatch after chunk round-trip", i)
		}
	}
	// Single entry larger than maxPayloadBytes must return an error.
	if _, err := encodeEntryChunks(entries[:1], 32); err == nil {
		t.Fatal("expected error when single entry exceeds maxPayloadBytes")
	}
}

func TestEtcdMultiRaft_InitialLeaderPlacesAllPartitionsOnNode1(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	const parts = 8
	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:      3,
		Partitions: parts,
		DataDir:    t.TempDir(),
		FSync:      false,
		Extra:      map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	for p := uint64(1); p <= parts; p++ {
		if err := drv.Put(ctx, p, []byte("k"), []byte("v")); err != nil {
			t.Fatalf("Put p%d: %v", p, err)
		}
	}
	for p := uint64(1); p <= parts; p++ {
		lid, ok := drv.LeaderNode(p)
		if !ok || lid != 1 {
			t.Fatalf("partition %d leader=%d (ok=%v), want node 1 (initial_leader=1)", p, lid, ok)
		}
	}
}

func TestEtcdMultiRaft_RestartAfterMidRestoreCrashRecoversCleanly(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	// Inject 503 on HTTP Range GETs so RestorePartitionSnapshot wipes local keys
	// via clearRange after persisting restoring_snap, then fails mid-restore.
	var failRangeGets atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet && r.Header.Get("Range") != "" && failRangeGets.Load() {
			http.Error(w, "injected range 503", http.StatusServiceUnavailable)
			return
		}
		targetURL := s3.URL() + r.URL.RequestURI()
		req, err := http.NewRequestWithContext(r.Context(), r.Method, targetURL, r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		for k, vals := range r.Header {
			for _, v := range vals {
				req.Header.Add(k, v)
			}
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadGateway)
			return
		}
		defer func() { _ = resp.Body.Close() }()
		for k, vals := range resp.Header {
			for _, v := range vals {
				w.Header().Add(k, v)
			}
		}
		w.WriteHeader(resp.StatusCode)
		_, _ = io.Copy(w, resp.Body)
	}))
	defer proxy.Close()

	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     t.TempDir(),
		FSync:       true,
		ObjStoreURL: proxy.URL,
		Extra:       map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	largeVal := bytes.Repeat([]byte("R"), 4096)
	if err := drv.Put(ctx, 1, []byte("seed"), largeVal); err != nil {
		t.Fatalf("Put seed: %v", err)
	}
	leaderID, ok := drv.LeaderNode(1)
	if !ok {
		t.Fatal("expected leader")
	}
	lagNodeID := 1
	if leaderID == 1 {
		lagNodeID = 3
	}
	drv.mu.RLock()
	lag := drv.nodes[lagNodeID]
	drv.mu.RUnlock()

	seedDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(seedDeadline) {
		if val, found, rerr := lag.readLocal(1, []byte("seed")); rerr == nil && found && bytes.Equal(val, largeVal) {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if val, found, rerr := lag.readLocal(1, []byte("seed")); rerr != nil || !found || !bytes.Equal(val, largeVal) {
		t.Fatalf("follower node %d did not replicate seed key before partition: found=%v err=%v", lagNodeID, found, rerr)
	}

	if err := drv.PartitionNode(lagNodeID); err != nil {
		t.Fatalf("PartitionNode: %v", err)
	}
	for i := 0; i < 10; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%02d", i)), largeVal); err != nil {
			t.Fatalf("burst Put %d: %v", i, err)
		}
	}
	leader := drv.pickLeaderNode(1)
	if leader == nil {
		t.Fatal("expected active leader")
	}
	snapMeta, err := leader.createAndCompactSnapshot(ctx, 1)
	if err != nil {
		t.Fatalf("createAndCompactSnapshot: %v", err)
	}

	failRangeGets.Store(true)
	_ = drv.HealNetwork()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if lag.groupSnapshotError(ctx, 1) != nil {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if lag.groupSnapshotError(ctx, 1) == nil {
		t.Fatal("expected mid-restore snapshot error")
	}

	// Verify seed was wiped AND restoring_snap marker is durably stored in TreeDB.
	lag.dbMu.RLock()
	_, seedFound, seedErr := shared.TreeDBGet(lag.db, shared.PartitionKey(1, []byte("seed")))
	_, markerFound, markerErr := shared.TreeDBGet(lag.db, shared.MetaKey("restoring_snap", 1))
	lag.dbMu.RUnlock()
	if seedErr != nil || seedFound {
		t.Fatalf("expected seed wiped mid-restore: found=%v err=%v", seedFound, seedErr)
	}
	if markerErr != nil || !markerFound {
		t.Fatalf("expected durable restoring_snap marker in TreeDB: found=%v err=%v", markerFound, markerErr)
	}

	// Partition lagNode BEFORE crash/restart so we can verify RestartNode itself
	// recovers "seed" solely from durable restoring_snap + WAL replay without
	// trusting the stale pre-clear applied_idx!
	if err := drv.PartitionNode(lagNodeID); err != nil {
		t.Fatalf("PartitionNode before kill: %v", err)
	}
	if err := drv.KillNode(ctx, lagNodeID); err != nil {
		t.Fatalf("KillNode(%d): %v", lagNodeID, err)
	}
	if err := drv.RestartNode(ctx, lagNodeID); err != nil {
		t.Fatalf("RestartNode(%d): %v", lagNodeID, err)
	}

	val, found, rerr := drv.GetFromNode(ctx, lagNodeID, 1, []byte("seed"))
	if rerr != nil || !found || !bytes.Equal(val, largeVal) {
		t.Fatalf("RestartNode failed to recover wiped seed via restoring_snap + WAL replay: found=%v len=%d err=%v", found, len(val), rerr)
	}

	// Clear S3 fault and heal -> lagging replica installs the full snapshot and catches up!
	failRangeGets.Store(false)
	_ = drv.HealNetwork()
	drv.mu.RLock()
	restartedLag := drv.nodes[lagNodeID]
	drv.mu.RUnlock()
	deadline = time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if restartedLag.groupAppliedIndex(ctx, 1) >= snapMeta.AppliedIndex && restartedLag.groupSnapshotError(ctx, 1) == nil {
			break
		}
		drv.wakePartition(1)
		time.Sleep(25 * time.Millisecond)
	}
	if restartedLag.groupAppliedIndex(ctx, 1) < snapMeta.AppliedIndex || restartedLag.groupSnapshotError(ctx, 1) != nil {
		t.Fatalf("restarted follower failed to catch up after heal: idx=%d snap=%d err=%v",
			restartedLag.groupAppliedIndex(ctx, 1), snapMeta.AppliedIndex, restartedLag.groupSnapshotError(ctx, 1))
	}
	for i := 0; i < 10; i++ {
		k := []byte(fmt.Sprintf("k%02d", i))
		got, ok, gerr := drv.GetFromNode(ctx, lagNodeID, 1, k)
		if gerr != nil || !ok || !bytes.Equal(got, largeVal) {
			t.Fatalf("lagging node missing %q after snapshot catchup: found=%v len=%d err=%v", string(k), ok, len(got), gerr)
		}
	}
}

func TestEtcdMultiRaft_PeerBatchFramesSplitWithinLimit(t *testing.T) {
	msgs := make([]peerWireMsg, 7)
	for i := range msgs {
		msgs[i] = peerWireMsg{
			part: uint64(i + 1),
			raw:  bytes.Repeat([]byte{byte('a' + i)}, 30),
		}
	}
	// Each message takes 12+30=42 bytes; with 4-byte count header, max 100 bytes
	// holds at most 2 messages (4 + 84 = 88 <= 100), splitting 7 msgs into 4 frames.
	frames := encodePeerBatchFrames(msgs, 100)
	if len(frames) != 4 {
		t.Fatalf("expected 4 split frames, got %d", len(frames))
	}
	var decoded []peerWireMsg
	for fi, frame := range frames {
		raw := frame.payload
		if len(raw) > 100 {
			t.Fatalf("frame[%d] exceeded limit: len=%d > 100", fi, len(raw))
		}
		count := int(binary.BigEndian.Uint32(raw[0:4]))
		off := 4
		for i := 0; i < count; i++ {
			part := binary.BigEndian.Uint64(raw[off : off+8])
			mlen := int(binary.BigEndian.Uint32(raw[off+8 : off+12]))
			off += 12
			decoded = append(decoded, peerWireMsg{
				part: part,
				raw:  append([]byte(nil), raw[off:off+mlen]...),
			})
			off += mlen
		}
		if off != len(raw) {
			t.Fatalf("frame[%d] trailing bytes: off=%d len=%d", fi, off, len(raw))
		}
	}
	if len(decoded) != len(msgs) {
		t.Fatalf("decoded %d msgs, want %d", len(decoded), len(msgs))
	}
	for i := range msgs {
		if decoded[i].part != msgs[i].part || !bytes.Equal(decoded[i].raw, msgs[i].raw) {
			t.Fatalf("decoded[%d] mismatch", i)
		}
	}
	if maxRaftProposalPayloadBytes >= clusterbench.MaxTransportFrameBytes {
		t.Fatalf("maxRaftProposalPayloadBytes=%d must stay below MaxTransportFrameBytes=%d",
			maxRaftProposalPayloadBytes, clusterbench.MaxTransportFrameBytes)
	}
	if maxPeerBatchFrameBytes >= clusterbench.MaxTransportFrameBytes {
		t.Fatalf("maxPeerBatchFrameBytes=%d must stay below MaxTransportFrameBytes=%d",
			maxPeerBatchFrameBytes, clusterbench.MaxTransportFrameBytes)
	}
}

func TestEtcdMultiRaft_VerifyLaggingReplicaDetectsMissingKey(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:      3,
		Partitions: 1,
		DataDir:    t.TempDir(),
		FSync:      false,
		Extra:      map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	for i := 0; i < 8; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%d", i)), []byte(fmt.Sprintf("val-%d", i))); err != nil {
			t.Fatalf("Put k%d: %v", i, err)
		}
	}
	leader := drv.pickLeaderNode(1)
	if leader == nil {
		t.Fatal("expected leader")
	}
	lagID := 3
	if leader.id == 3 {
		lagID = 2
	}
	drv.mu.RLock()
	lag := drv.nodes[lagID]
	drv.mu.RUnlock()

	leaderIdx := leader.groupAppliedIndex(ctx, 1)
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		if lag.groupAppliedIndex(ctx, 1) >= leaderIdx {
			break
		}
		time.Sleep(15 * time.Millisecond)
	}
	if lag.groupAppliedIndex(ctx, 1) < leaderIdx {
		t.Fatalf("follower did not reach leader appliedIndex %d", leaderIdx)
	}

	sample, err := samplePartitionKeys(leader.db, 1, 64)
	if err != nil {
		t.Fatalf("samplePartitionKeys: %v", err)
	}
	if len(sample) != 8 {
		t.Fatalf("expected 8 sampled keys, got %d", len(sample))
	}
	if err := drv.verifyLaggingReplicaKeys(ctx, lag, 1, sample); err != nil {
		t.Fatalf("expected healthy lagging replica verification to pass, got: %v", err)
	}

	// Negative control: delete k3 directly from lagNode's local TreeDB while
	// keeping lagNode.appliedIndex == leaderIdx unchanged!
	lag.dbMu.RLock()
	delErr := lag.db.Delete(shared.PartitionKey(1, []byte("k3")))
	lag.dbMu.RUnlock()
	if delErr != nil {
		t.Fatalf("direct delete k3 on lagNode: %v", delErr)
	}
	if _, found, err := drv.GetFromNode(ctx, lagID, 1, []byte("k3")); err != nil || found {
		t.Fatalf("expected GetFromNode to see deleted k3 as missing: found=%v err=%v", found, err)
	}
	verr := drv.verifyLaggingReplicaKeys(ctx, lag, 1, sample)
	if verr == nil || !strings.Contains(verr.Error(), `"k3"`) {
		t.Fatalf("expected verifyLaggingReplicaKeys to catch missing k3 even when appliedIndex matches, got: %v", verr)
	}
}

func TestEtcdMultiRaft_DroppedSnapshotUnderPartitionRetriesAfterHeal(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     t.TempDir(),
		FSync:       false,
		ObjStoreURL: s3.URL(),
		Extra:       map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	if err := drv.Put(ctx, 1, []byte("seed"), []byte("v0")); err != nil {
		t.Fatalf("Put seed: %v", err)
	}
	leader := drv.pickLeaderNode(1)
	if leader == nil {
		t.Fatal("expected active leader")
	}
	lagID := 3
	if leader.id == 3 {
		lagID = 2
	}

	// Partition follower lagID, write burst keys, and compact the leader's log
	// while lagID is STILL partitioned so the initial MsgSnap is dropped by
	// FaultyNetwork.SendChecked (triggering ReportSnapshot(SnapshotFailure)).
	if err := drv.PartitionNode(lagID); err != nil {
		t.Fatalf("PartitionNode(%d): %v", lagID, err)
	}
	for i := 0; i < 12; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("drop-%02d", i)), []byte("payload")); err != nil {
			t.Fatalf("Put drop-%02d: %v", i, err)
		}
	}
	snapMeta, err := leader.createAndCompactSnapshot(ctx, 1)
	if err != nil {
		t.Fatalf("createAndCompactSnapshot: %v", err)
	}
	// Trigger additional writes & ticks while lagID is partitioned so Raft
	// attempts (and drops) MsgSnap at least once before network heal.
	if err := drv.Put(ctx, 1, []byte("while-partitioned"), []byte("yes")); err != nil {
		t.Fatalf("Put while-partitioned: %v", err)
	}
	time.Sleep(250 * time.Millisecond)

	// Heal network WITHOUT restarting lagID -> Raft MUST retry MsgSnap cleanly
	// and catch lagID up to snapMeta.AppliedIndex with all burst keys intact!
	if err := drv.HealNetwork(); err != nil {
		t.Fatalf("HealNetwork: %v", err)
	}
	drv.mu.RLock()
	lag := drv.nodes[lagID]
	drv.mu.RUnlock()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		if lag.groupAppliedIndex(ctx, 1) >= snapMeta.AppliedIndex && lag.groupSnapshotError(ctx, 1) == nil {
			break
		}
		drv.wakePartition(1)
		time.Sleep(25 * time.Millisecond)
	}
	if lag.groupAppliedIndex(ctx, 1) < snapMeta.AppliedIndex {
		t.Fatalf("lagging node %d did not catch up after dropped MsgSnap + heal: idx=%d snap=%d err=%v",
			lagID, lag.groupAppliedIndex(ctx, 1), snapMeta.AppliedIndex, lag.groupSnapshotError(ctx, 1))
	}
	for i := 0; i < 12; i++ {
		k := []byte(fmt.Sprintf("drop-%02d", i))
		got, ok, gerr := drv.GetFromNode(ctx, lagID, 1, k)
		if gerr != nil || !ok || string(got) != "payload" {
			t.Fatalf("lagging node %d missing %q after retried snapshot: found=%v val=%q err=%v", lagID, string(k), ok, string(got), gerr)
		}
	}
}
