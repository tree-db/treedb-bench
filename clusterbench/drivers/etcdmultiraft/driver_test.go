package etcdmultiraft

import (
	"bytes"
	"context"
	"fmt"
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
