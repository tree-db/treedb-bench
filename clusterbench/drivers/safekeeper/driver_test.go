package safekeeper

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"go.etcd.io/raft/v3"
	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/shared"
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

	// Proxy in front of S3Sim that allows HEAD/PUT (so objstore.PublishSnapshot
	// succeeds) while failing GET with HTTP 503 when blockReads is enabled (so
	// standby hydration fails and MUST propagate out of TriggerSnapshotAndRejoin).
	var blockReads atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if blockReads.Load() && r.Method == http.MethodGet {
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
	_, err = drv.TriggerSnapshotAndRejoin(ctx, 1, lagNode)
	if err == nil {
		t.Fatal("expected TriggerSnapshotAndRejoin to propagate standby snapshot restore failure, got nil")
	}
	if !strings.Contains(err.Error(), "restore standby snapshot") || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected error mentioning restore standby snapshot and 503, got: %v", err)
	}
}

func TestSafekeeper_ReadStorageTailEntriesPagingAndFailClosed(t *testing.T) {
	storage := raft.NewMemoryStorage()
	mkCmdEntry := func(idx, propID uint64, payload []byte) *raftpb.Entry {
		data := make([]byte, 8+len(payload))
		binary.BigEndian.PutUint64(data[0:8], propID)
		copy(data[8:], payload)
		t := raftpb.EntryNormal
		return &raftpb.Entry{Index: proto.Uint64(idx), Term: proto.Uint64(1), Type: &t, Data: data}
	}
	mkNoopEntry := func(idx uint64) *raftpb.Entry {
		t := raftpb.EntryNormal
		return &raftpb.Entry{Index: proto.Uint64(idx), Term: proto.Uint64(1), Type: &t}
	}
	mkConfEntry := func(idx uint64) *raftpb.Entry {
		t := raftpb.EntryConfChange
		return &raftpb.Entry{Index: proto.Uint64(idx), Term: proto.Uint64(1), Type: &t, Data: []byte("cc")}
	}

	// Interleave command entries and non-command entries (ConfChange / empty no-op)
	// so tiny maxPageBytes forces multiple pages landing directly on non-command entries!
	payload := bytes.Repeat([]byte("x"), 48)
	entries := []*raftpb.Entry{
		mkConfEntry(1),
		mkNoopEntry(2),
		mkCmdEntry(3, 103, payload),
		mkNoopEntry(4),
		mkCmdEntry(5, 105, payload),
		mkConfEntry(6),
		mkCmdEntry(7, 107, payload),
		mkNoopEntry(8),
	}
	if err := storage.Append(entries); err != nil {
		t.Fatalf("storage.Append: %v", err)
	}

	// Page with maxPageBytes=64 (smaller than 2 command entries) so Entries()
	// must loop across multiple pages advancing by Raft entry index!
	frames, err := readStorageTailEntries(storage, 1, 8, 64)
	if err != nil {
		t.Fatalf("readStorageTailEntries: %v", err)
	}
	if len(frames) != 3 {
		t.Fatalf("expected 3 command frames across paged range [1..8], got %d: %+v", len(frames), frames)
	}
	wantLSNs := []uint64{3, 5, 7}
	for i, want := range wantLSNs {
		if frames[i].lsn != want || frames[i].propID != 100+want || !bytes.Equal(frames[i].cmdBytes, payload) {
			t.Fatalf("frame[%d] mismatch: got lsn=%d propID=%d len=%d", i, frames[i].lsn, frames[i].propID, len(frames[i].cmdBytes))
		}
	}

	// Fail closed if requesting beyond LastIndex (unavailable) or below FirstIndex (compacted).
	if _, err := readStorageTailEntries(storage, 1, 9, 64); err == nil {
		t.Fatal("expected error when upToLSN exceeds available log entries")
	}
	if err := storage.Compact(4); err != nil {
		t.Fatalf("Compact(4): %v", err)
	}
	if _, err := readStorageTailEntries(storage, 2, 8, 64); err == nil {
		t.Fatal("expected error when lo was compacted")
	}
}

func TestSafekeeper_StandbyVerifyTrackerHandlesCASAndTxnAppend(t *testing.T) {
	db, err := shared.OpenTreeDB(t.TempDir(), false)
	if err != nil {
		t.Fatalf("OpenTreeDB: %v", err)
	}
	defer func() { _ = db.Close() }()

	var tracker standbyVerifyTracker
	applyAndObserve := func(cmd shared.Command) shared.CommandResult {
		t.Helper()
		res, aerr := shared.ApplyCommandWithResult(db, cmd)
		if aerr != nil {
			t.Fatalf("ApplyCommandWithResult(%+v): %v", cmd, aerr)
		}
		tracker.Observe(cmd, res)
		return res
	}

	// 1. Put sampled key.
	applyAndObserve(shared.Command{Op: shared.CmdPut, Partition: 1, Key: []byte("k1"), Val: []byte("v1")})
	// 2. Successful CAS swaps sampled key -> expectation updates to "v2".
	res := applyAndObserve(shared.Command{
		Op: shared.CmdCAS, Partition: 1, Key: []byte("k1"),
		ExpectedExists: true, ExpectedVal: []byte("v1"), Val: []byte("v2"),
	})
	if !res.CASSwapped {
		t.Fatal("expected CAS to swap v1 -> v2")
	}
	// 3. Failing CAS does NOT swap -> expectation stays "v2".
	res = applyAndObserve(shared.Command{
		Op: shared.CmdCAS, Partition: 1, Key: []byte("k1"),
		ExpectedExists: true, ExpectedVal: []byte("wrong"), Val: []byte("v3"),
	})
	if res.CASSwapped {
		t.Fatal("expected CAS with wrong expected val not to swap")
	}
	if !tracker.has || string(tracker.val) != "v2" {
		t.Fatalf("failed CAS corrupted tracker: has=%v val=%q", tracker.has, string(tracker.val))
	}
	// 4. TxnAppend modifies the sampled key "k1" -> expectation updates to encoded [10, 20].
	applyAndObserve(shared.Command{
		Op: shared.CmdTxnAppend, Partition: 1,
		TxnOps: []clusterbench.TxnAppendOp{
			{Kind: clusterbench.TxnOpAppend, Key: "k1", Value: 10},
			{Kind: clusterbench.TxnOpAppend, Key: "k1", Value: 20},
			{Kind: clusterbench.TxnOpAppend, Key: "other", Value: 99},
		},
	})
	// 5. Subsequent TxnAppend appends 30 -> expectation updates to encoded [10, 20, 30].
	applyAndObserve(shared.Command{
		Op: shared.CmdTxnAppend, Partition: 1,
		TxnOps: []clusterbench.TxnAppendOp{
			{Kind: clusterbench.TxnOpAppend, Key: "k1", Value: 30},
		},
	})

	got, found, err := shared.TreeDBGet(db, shared.PartitionKey(1, tracker.key))
	if err != nil || !found || !bytes.Equal(got, tracker.val) {
		t.Fatalf("standby verification mismatch: got=%x want=%x found=%v err=%v", got, tracker.val, found, err)
	}
	if gotList := shared.DecodeInt64List(got); len(gotList) != 3 || gotList[0] != 10 || gotList[1] != 20 || gotList[2] != 30 {
		t.Fatalf("unexpected decoded list: %v", gotList)
	}
}
