package s3cas

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
)

func TestS3CAS_MicroBatchFencingColdMountCASAndSnapshot(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
		PutLatency: 2 * time.Millisecond,
		GetLatency: 1 * time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	drv := New()
	err = drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  4,
		DataDir:     t.TempDir(),
		ObjStoreURL: s3.URL(),
		Extra: map[string]string{
			"initial_leader": "1",
			"batch_window":   "3ms",
		},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// 1. Concurrent micro-batched writes should coalesce into fewer S3 PUTs than writes.
	const nWrites = 20
	var wg sync.WaitGroup
	for i := 0; i < nWrites; i++ {
		idx := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%02d", idx)), []byte(fmt.Sprintf("v%02d", idx))); err != nil {
				t.Errorf("Put k%02d: %v", idx, err)
			}
		}()
	}
	wg.Wait()

	// 2. Atomic CAS + Elle TxnAppend.
	swapped, _, _, err := drv.CAS(ctx, 1, []byte("k00"), true, []byte("v00"), []byte("v00-cas"))
	if err != nil || !swapped {
		t.Fatalf("CAS expected swap, swapped=%v err=%v", swapped, err)
	}
	txnRes, err := drv.TxnAppend(ctx, 2, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "l1", Value: 7},
		{Kind: clusterbench.TxnOpRead, Key: "l1"},
	})
	if err != nil || len(txnRes[1].Result) != 1 || txnRes[1].Result[0] != 7 {
		t.Fatalf("TxnAppend mismatch: %+v err=%v", txnRes, err)
	}

	// 3. Explicit zombie-writer HTTP 412 fencing check:
	//    Simulate an external/competing owner fencing the current nextSeq in S3Sim,
	//    then verify the stale mounted writer gets HTTP 412 (ErrPreconditionFail)
	//    and the next operation cold-mounts cleanly!
	ps := drv.parts[1]
	ps.ioMu.Lock()
	fencedSeq := ps.nextSeq
	ps.ioMu.Unlock()
	cli := clusterbench.NewS3Client(s3.URL())
	if _, err := cli.PutIfNoneMatch(ctx, walKey(1, fencedSeq), encodeFenceWALFrame(999)); err != nil {
		t.Fatalf("inject external fence: %v", err)
	}
	if err := drv.Put(ctx, 1, []byte("zombie"), []byte("must-fail")); !errors.Is(err, clusterbench.ErrPreconditionFail) {
		t.Fatalf("expected zombie writer to be fenced with ErrPreconditionFail (HTTP 412), got %v", err)
	}
	if s3.Stats().Conflict412Count == 0 {
		t.Fatal("expected S3Sim Conflict412Count > 0 after zombie fencing")
	}

	// 4. Cold-mount failover on KillNode(1): all prior writes must survive,
	//    and the fenced zombie write must NOT exist!
	if err := drv.KillNode(ctx, 1); err != nil {
		t.Fatalf("KillNode(1): %v", err)
	}
	got, found, err := drv.Get(ctx, 1, []byte("k00"), clusterbench.ReadLinearizable)
	if err != nil || !found || !bytes.Equal(got, []byte("v00-cas")) {
		t.Fatalf("post-cold-mount Get k00: got=%q found=%v err=%v", string(got), found, err)
	}
	if _, found, err := drv.Get(ctx, 1, []byte("zombie"), clusterbench.ReadLinearizable); err != nil || found {
		t.Fatalf("expected fenced zombie key absent, found=%v err=%v", found, err)
	}

	// 5. Snapshot compaction + lagging node cold-mount rejoin.
	// With zero writes between snapshot publish and cold-mount rejoin,
	// ReplayEntries must be 0 (excluding the fencing segment itself!).
	snapRes, err := drv.TriggerSnapshotAndRejoin(ctx, 1, 3)
	if err != nil {
		t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
	}
	if snapRes.SnapshotBytes <= 0 {
		t.Fatalf("expected SnapshotBytes > 0, got %+v", snapRes)
	}
	if snapRes.ReplayEntries != 0 {
		t.Fatalf("expected ReplayEntries=0 when no data frames landed after snapshot (must exclude fence records), got %d", snapRes.ReplayEntries)
	}
	got, found, err = drv.Get(ctx, 1, []byte("k19"), clusterbench.ReadLinearizable)
	if err != nil || !found || !bytes.Equal(got, []byte("v19")) {
		t.Fatalf("post-snapshot Get k19: got=%q found=%v err=%v", string(got), found, err)
	}
}

func TestS3CAS_KillRestartWithoutInterveningOpsRehydrates(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
		PutLatency: time.Millisecond,
		GetLatency: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     t.TempDir(),
		ObjStoreURL: s3.URL(),
		Extra:       map[string]string{"batch_window": "1ms"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	if err := drv.Put(ctx, 1, []byte("persist-key"), []byte("persist-val")); err != nil {
		t.Fatalf("Put: %v", err)
	}
	ownerID, ok := drv.LeaderNode(1)
	if !ok {
		t.Fatal("expected mounted owner node for partition 1")
	}

	// Kill and immediately restart the owner node with ZERO intervening ops.
	// The restarted node has a fresh empty local TreeDB and a new generation, so
	// ensureMountedLocked MUST re-hydrate from S3 before serving reads!
	if err := drv.KillNode(ctx, ownerID); err != nil {
		t.Fatalf("KillNode(%d): %v", ownerID, err)
	}
	if err := drv.RestartNode(ctx, ownerID); err != nil {
		t.Fatalf("RestartNode(%d): %v", ownerID, err)
	}

	got, found, err := drv.Get(ctx, 1, []byte("persist-key"), clusterbench.ReadEventual)
	if err != nil || !found || string(got) != "persist-val" {
		t.Fatalf("ReadEventual after Kill+Restart with zero intervening ops: got=%q found=%v err=%v", string(got), found, err)
	}
	got, found, err = drv.Get(ctx, 1, []byte("persist-key"), clusterbench.ReadLinearizable)
	if err != nil || !found || string(got) != "persist-val" {
		t.Fatalf("ReadLinearizable after Kill+Restart with zero intervening ops: got=%q found=%v err=%v", string(got), found, err)
	}
}

func TestS3CAS_TelemetryReportsClientWireBytesAndS3CountsExternalObjStore(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
		PutLatency: time.Millisecond,
		GetLatency: time.Millisecond,
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     t.TempDir(),
		ObjStoreURL: s3.URL(), // External suite-owned object store (ownS3 == nil).
		Extra:       map[string]string{"batch_window": "1ms"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	payload := bytes.Repeat([]byte("W"), 4096)
	for i := 0; i < 4; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%d", i)), payload); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}
	if _, found, err := drv.Get(ctx, 1, []byte("k0"), clusterbench.ReadLinearizable); err != nil || !found {
		t.Fatalf("Get k0: found=%v err=%v", found, err)
	}

	tel, err := drv.Telemetry(ctx)
	if err != nil {
		t.Fatalf("Telemetry: %v", err)
	}
	if tel.WireBytesSent < int64(4*len(payload)) {
		t.Fatalf("expected WireBytesSent >= %d for external ObjStoreURL, got %d", 4*len(payload), tel.WireBytesSent)
	}
	if tel.S3PutCount == 0 {
		t.Fatalf("expected S3PutCount > 0 for external ObjStoreURL, got %d", tel.S3PutCount)
	}
	if tel.S3BytesWritten != tel.WireBytesSent {
		t.Fatalf("expected S3BytesWritten (%d) == WireBytesSent (%d)", tel.S3BytesWritten, tel.WireBytesSent)
	}
}
