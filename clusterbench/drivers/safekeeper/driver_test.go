package safekeeper

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
)

func TestSafekeeper_CRUDStandbyTakeoverCASAndSnapshot(t *testing.T) {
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
		Partitions:  4,
		DataDir:     t.TempDir(),
		FSync:       true,
		ObjStoreURL: s3.URL(),
		Extra:       map[string]string{"initial_leader": "1"},
	})
	if err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// 1. Put + Atomic CAS + Elle TxnAppend.
	for p := uint64(1); p <= 4; p++ {
		if err := drv.Put(ctx, p, []byte("k1"), []byte(fmt.Sprintf("v-%d", p))); err != nil {
			t.Fatalf("Put p%d: %v", p, err)
		}
	}
	swapped, actual, exists, err := drv.CAS(ctx, 1, []byte("k1"), true, []byte("v-1"), []byte("v-1-cas"))
	if err != nil || !swapped || !exists || string(actual) != "v-1-cas" {
		t.Fatalf("CAS expected swap, got swapped=%v actual=%q exists=%v err=%v", swapped, string(actual), exists, err)
	}
	txnRes, err := drv.TxnAppend(ctx, 2, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "list", Value: 10},
		{Kind: clusterbench.TxnOpAppend, Key: "list", Value: 20},
		{Kind: clusterbench.TxnOpRead, Key: "list"},
	})
	if err != nil || len(txnRes) != 3 || len(txnRes[2].Result) != 2 || txnRes[2].Result[0] != 10 || txnRes[2].Result[1] != 20 {
		t.Fatalf("TxnAppend mismatch: %+v err=%v", txnRes, err)
	}

	// 2. Kill node 1 (both SK1 and Active Owner!) -> Standby Owner promotes
	//    and replays Safekeeper WAL tail from SK2+SK3 with zero write loss!
	if err := drv.KillNode(ctx, 1); err != nil {
		t.Fatalf("KillNode(1): %v", err)
	}
	got, found, err := drv.Get(ctx, 1, []byte("k1"), clusterbench.ReadLinearizable)
	if err != nil || !found || !bytes.Equal(got, []byte("v-1-cas")) {
		t.Fatalf("post-takeover Get p1: got=%q found=%v err=%v", string(got), found, err)
	}
	if err := drv.Put(ctx, 1, []byte("after-kill"), []byte("durable")); err != nil {
		t.Fatalf("post-takeover Put: %v", err)
	}

	// 3. Restart node 1, partition a follower, publish snapshot, and rejoin it.
	if err := drv.RestartNode(ctx, 1); err != nil {
		t.Fatalf("RestartNode(1): %v", err)
	}
	lagNode := 3
	if leaderID, ok := drv.LeaderNode(1); ok && leaderID == lagNode {
		lagNode = 2
	}
	if err := drv.PartitionNode(lagNode); err != nil {
		t.Fatalf("PartitionNode(%d): %v", lagNode, err)
	}
	for i := 0; i < 12; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("snap-%d", i)), []byte("payload")); err != nil {
			t.Fatalf("burst Put %d: %v", i, err)
		}
	}
	snapRes, err := drv.TriggerSnapshotAndRejoin(ctx, 1, lagNode)
	if err != nil {
		t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
	}
	if snapRes.SnapshotBytes <= 0 {
		t.Fatalf("expected SnapshotBytes > 0, got %+v", snapRes)
	}
}

func TestSafekeeper_TriggerSnapshotAndRejoinPropagatesStandbyFailure(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	// Proxy in front of S3Sim that allows PUTs (so snapshot publish succeeds)
	// while failing GET/HEAD with HTTP 503 when blockReads is enabled (so
	// standby hydration fails and MUST propagate out of TriggerSnapshotAndRejoin).
	var blockReads atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if blockReads.Load() && (r.Method == http.MethodGet || r.Method == http.MethodHead) {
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

	for i := 0; i < 6; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%d", i)), []byte("val")); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	lagNode := 3
	if lid, ok := drv.LeaderNode(1); ok && lid == lagNode {
		lagNode = 2
	}
	if err := drv.PartitionNode(lagNode); err != nil {
		t.Fatalf("PartitionNode: %v", err)
	}
	for i := 6; i < 12; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("k%d", i)), []byte("val2")); err != nil {
			t.Fatalf("Put %d: %v", i, err)
		}
	}

	blockReads.Store(true)
	if _, err := drv.TriggerSnapshotAndRejoin(ctx, 1, lagNode); err == nil {
		t.Fatal("expected TriggerSnapshotAndRejoin to propagate standby snapshot restore failure, got nil")
	}
}
