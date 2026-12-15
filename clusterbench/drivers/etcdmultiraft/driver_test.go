package etcdmultiraft

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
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
	if gotIdx := lag.groupAppliedIndex(ctx, 1); gotIdx < snapMeta.AppliedIndex {
		t.Fatalf("expected lagging node to recover after S3 healed: got idx=%d want >=%d", gotIdx, snapMeta.AppliedIndex)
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
}
