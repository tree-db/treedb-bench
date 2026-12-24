package safekeeper

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/http/httptest"
	"reflect"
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
	// Verify suite-owned external ObjStoreURL telemetry reports non-zero S3 ops & bytes!
	snapTel, err := drv.Telemetry(ctx)
	if err != nil {
		t.Fatalf("Telemetry after snapshot: %v", err)
	}
	if snapTel.S3PutCount == 0 || snapTel.S3GetCount == 0 || snapTel.S3BytesWritten == 0 || snapTel.S3BytesRead == 0 {
		t.Fatalf("expected non-zero S3 telemetry after snapshot publish/restore against external ObjStoreURL, got %+v", snapTel)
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
	if !tracker.hasSample || !tracker.expectedExists || string(tracker.expectedVal) != "v2" {
		t.Fatalf("failed CAS corrupted tracker: hasSample=%v exists=%v val=%q", tracker.hasSample, tracker.expectedExists, string(tracker.expectedVal))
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
	if err != nil || found != tracker.expectedExists || !bytes.Equal(got, tracker.expectedVal) {
		t.Fatalf("standby verification mismatch: got=%x want=%x found=%v err=%v", got, tracker.expectedVal, found, err)
	}
	if gotList := shared.DecodeInt64List(got); len(gotList) != 3 || gotList[0] != 10 || gotList[1] != 20 || gotList[2] != 30 {
		t.Fatalf("unexpected decoded list: %v", gotList)
	}

	// 6. Delete retains sampled key with expectedExists=false and verifies absence.
	applyAndObserve(shared.Command{Op: shared.CmdDelete, Partition: 1, Key: []byte("k1")})
	if !tracker.hasSample || tracker.expectedExists {
		t.Fatalf("expected Delete to retain sample with expectedExists=false, got %+v", tracker)
	}
	_, found, err = shared.TreeDBGet(db, shared.PartitionKey(1, tracker.key))
	if err != nil || found != tracker.expectedExists {
		t.Fatalf("expected deleted sampled key to be absent: found=%v err=%v", found, err)
	}

	// 7. Append-only tail seeded from pre-apply snapshot state.
	if err := db.Set(shared.PartitionKey(1, []byte("seq")), shared.EncodeInt64List([]int64{1, 2})); err != nil {
		t.Fatalf("seed seq: %v", err)
	}
	var appendOnly standbyVerifyTracker
	preVal, preFound, err := shared.TreeDBGet(db, shared.PartitionKey(1, []byte("seq")))
	if err != nil {
		t.Fatalf("TreeDBGet pre-append: %v", err)
	}
	appendOnly.SeedSample([]byte("seq"), preFound, preVal)
	appendCmd := shared.Command{
		Op: shared.CmdTxnAppend, Partition: 1,
		TxnOps: []clusterbench.TxnAppendOp{{Kind: clusterbench.TxnOpAppend, Key: "seq", Value: 3}},
	}
	res, err = shared.ApplyCommandWithResult(db, appendCmd)
	if err != nil {
		t.Fatalf("apply append-only cmd: %v", err)
	}
	appendOnly.Observe(appendCmd, res)
	got, found, err = shared.TreeDBGet(db, shared.PartitionKey(1, appendOnly.key))
	if err != nil || !found || !bytes.Equal(got, appendOnly.expectedVal) {
		t.Fatalf("append-only standby verification mismatch: found=%v got=%x want=%x err=%v", found, got, appendOnly.expectedVal, err)
	}
	if gotList := shared.DecodeInt64List(got); len(gotList) != 3 || gotList[0] != 1 || gotList[1] != 2 || gotList[2] != 3 {
		t.Fatalf("unexpected append-only list: %v", gotList)
	}
}

func TestSafekeeper_LocalSnapshotPreservesCommittedSuffixOnRestart(t *testing.T) {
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
		FSync:       true,
		ObjStoreURL: s3.URL(),
		Extra:       map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// putIdempotent retries transient ErrAmbiguousWrite outcomes on idempotent
	// Put calls. Under -race with FSync: true on busy CI runners, a slow fsync
	// or scheduling pause around PublishPartitionSnapshot can exceed the 200ms
	// electionTick, causing the stale leader to step down in flushDirty right
	// after accepting the proposal.
	putIdempotent := func(key, val []byte) error {
		const maxAttempts = 5
		var err error
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			err = drv.Put(ctx, 1, key, val)
			if err == nil {
				return nil
			}
			if !errors.Is(err, clusterbench.ErrAmbiguousWrite) || attempt == maxAttempts {
				return err
			}
			t.Logf("Put %q attempt %d/%d hit transient ambiguous write (retrying idempotent put): %v", key, attempt, maxAttempts, err)
			if serr := clusterbench.SleepContext(ctx, 25*time.Millisecond); serr != nil {
				return serr
			}
		}
		return err
	}

	// 1. Write pre-snapshot keys and publish snapshot at snapLSN.
	for i := 0; i < 4; i++ {
		if err := putIdempotent([]byte(fmt.Sprintf("pre-%d", i)), []byte("before")); err != nil {
			t.Fatalf("Put pre-%d: %v", i, err)
		}
	}
	owner, err := drv.ensureLiveOwner()
	if err != nil {
		t.Fatalf("ensureLiveOwner: %v", err)
	}
	owner.closeMu.RLock()
	ps := owner.part(1)
	ps.mu.Lock()
	snapLSN := ps.appliedLSN
	meta, err := shared.PublishPartitionSnapshot(ctx, owner.db, 1, snapLSN, s3.URL(),
		fmt.Sprintf("safekeeper/p1/snap-%d", snapLSN), fmt.Sprintf("sk-p1-lsn%d", snapLSN), owner.snapWorkDir)
	ps.mu.Unlock()
	owner.closeMu.RUnlock()
	if err != nil {
		t.Fatalf("PublishPartitionSnapshot: %v", err)
	}

	// 2. Write post-snapshot keys so WAL entries > snapLSN exist BEFORE compactLog!
	for i := 0; i < 4; i++ {
		if err := putIdempotent([]byte(fmt.Sprintf("post-%d", i)), []byte("after-snap")); err != nil {
			t.Fatalf("Put post-%d: %v", i, err)
		}
	}

	// 3. Compact log at older snapLSN on the leader (appends WALRecordLocalSnapshot
	//    AFTER the post-0..post-3 WALRecordEntries in the leader's WAL!).
	owner.closeMu.RLock()
	ps.mu.Lock()
	postLSN := ps.appliedLSN
	ps.mu.Unlock()
	owner.closeMu.RUnlock()
	if postLSN <= snapLSN {
		t.Fatalf("expected postLSN (%d) > snapLSN (%d)", postLSN, snapLSN)
	}

	leader := drv.pickLogLeader(1)
	if leader == nil {
		t.Fatal("expected log leader")
	}
	leaderID := leader.id
	metaBytes, _ := json.Marshal(meta)
	if err := leader.compactLog(ctx, 1, snapLSN, metaBytes); err != nil {
		t.Fatalf("compactLog(%d): %v", snapLSN, err)
	}

	// 4. Partition leaderID BEFORE restarting it so peers CANNOT repair its log,
	//    then inspect restarted leaderID's own storage compaction boundary and
	//    preserved post-snapshot suffix directly!
	if err := drv.PartitionNode(leaderID); err != nil {
		t.Fatalf("PartitionNode(%d): %v", leaderID, err)
	}
	if err := drv.KillNode(ctx, leaderID); err != nil {
		t.Fatalf("KillNode(%d): %v", leaderID, err)
	}
	if err := drv.RestartNode(ctx, leaderID); err != nil {
		t.Fatalf("RestartNode(%d): %v", leaderID, err)
	}
	drv.mu.RLock()
	restartedLeader := drv.logNodes[leaderID]
	drv.mu.RUnlock()
	if restartedLeader == nil {
		t.Fatalf("expected restarted log node %d", leaderID)
	}
	gotSnap, firstIdx, frames, err := restartedLeader.readTail(ctx, 1, snapLSN, postLSN, true)
	if err != nil {
		t.Fatalf("isolated restarted leader readTail(%d..%d): %v", snapLSN, postLSN, err)
	}
	if gotSnap == nil || gotSnap.AppliedIndex != snapLSN {
		t.Fatalf("restarted leader snapshot boundary = %+v, want AppliedIndex=%d", gotSnap, snapLSN)
	}
	if firstIdx != snapLSN+1 {
		t.Fatalf("restarted leader firstIdx = %d, want %d (WALRecordLocalSnapshot compaction boundary)", firstIdx, snapLSN+1)
	}
	seenPost := make(map[string]string)
	for _, fr := range frames {
		if len(fr.cmdBytes) == 0 {
			continue
		}
		cmd, derr := shared.DecodeCommand(fr.cmdBytes)
		if derr == nil && cmd.Op == shared.CmdPut {
			seenPost[string(cmd.Key)] = string(cmd.Val)
		}
	}
	for i := 0; i < 4; i++ {
		k := fmt.Sprintf("post-%d", i)
		if seenPost[k] != "after-snap" {
			t.Fatalf("isolated restarted leader missing suffix key %q after WALRecordLocalSnapshot replay (seen=%v)", k, seenPost)
		}
	}

	// 5. Heal and restart remaining Safekeeper nodes so full cluster + standby
	//    owner verify pre-0..pre-3 and post-0..post-3 linearizably!
	_ = drv.HealNetwork()
	for id := 1; id <= 3; id++ {
		if id == leaderID {
			continue
		}
		if err := drv.KillNode(ctx, id); err != nil {
			t.Fatalf("KillNode(%d): %v", id, err)
		}
		if err := drv.RestartNode(ctx, id); err != nil {
			t.Fatalf("RestartNode(%d): %v", id, err)
		}
	}
	// Verify leaderID specifically retained post-snapshot entries on restart!
	if err := drv.waitForLogLeader(ctx, 1, 5*time.Second); err != nil {
		t.Fatalf("waitForLogLeader after restarts: %v", err)
	}
	for i := 0; i < 4; i++ {
		got, found, err := drv.Get(ctx, 1, []byte(fmt.Sprintf("pre-%d", i)), clusterbench.ReadLinearizable)
		if err != nil || !found || string(got) != "before" {
			t.Fatalf("pre-%d after local snapshot restart (leader=%d): got=%q found=%v err=%v", i, leaderID, string(got), found, err)
		}
		got, found, err = drv.Get(ctx, 1, []byte(fmt.Sprintf("post-%d", i)), clusterbench.ReadLinearizable)
		if err != nil || !found || string(got) != "after-snap" {
			t.Fatalf("post-%d lost after local snapshot restart (leader=%d): got=%q found=%v err=%v", i, leaderID, string(got), found, err)
		}
	}
}

func TestSafekeeper_WALFailureHaltsGroupAndRejectsRequests(t *testing.T) {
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

	if err := drv.Put(ctx, 1, []byte("k"), []byte("v")); err != nil {
		t.Fatalf("initial Put: %v", err)
	}
	leader := drv.pickLogLeader(1)
	if leader == nil {
		t.Fatal("expected active log leader")
	}

	// Close the leader's GroupWAL to force wal.Append to fail inside flushDirty.
	if err := leader.wal.Close(); err != nil {
		t.Fatalf("close leader wal: %v", err)
	}
	payload := make([]byte, 16)
	binary.BigEndian.PutUint64(payload[0:8], 9999)
	if _, err := leader.propose(ctx, 1, 9999, payload); !errors.Is(err, clusterbench.ErrAmbiguousWrite) {
		t.Fatalf("expected in-flight propose on leader with failed WAL to wrap ErrAmbiguousWrite, got: %v", err)
	}
	// Subsequent propose, readIndex, and readTail on the halted group MUST fail promptly with plain halt error!
	if _, err := leader.propose(ctx, 1, 10000, payload); err == nil || !strings.Contains(err.Error(), "wal append failed") || errors.Is(err, clusterbench.ErrAmbiguousWrite) {
		t.Fatalf("expected subsequent propose to fail with plain halted WAL error, got: %v", err)
	}
	if _, err := leader.readIndex(ctx, 1); err == nil || !strings.Contains(err.Error(), "wal append failed") {
		t.Fatalf("expected readIndex on halted group to fail with halted WAL error, got: %v", err)
	}
	if _, _, _, err := leader.readTail(ctx, 1, 0, 1, true); err == nil || !strings.Contains(err.Error(), "wal append failed") {
		t.Fatalf("expected readTail on halted group to fail with halted WAL error, got: %v", err)
	}
}

func TestSafekeeper_PartitionBoundsOverflowAndRejoinCtxCancel(t *testing.T) {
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

	// High-bit uint64 partition IDs (which wrap negative if cast to int first!)
	// must cleanly return ErrInvalidPartition without panicking.
	overflowPart := uint64(math.MaxUint64)
	if err := drv.Put(ctx, overflowPart, []byte("k"), []byte("v")); !errors.Is(err, clusterbench.ErrInvalidPartition) {
		t.Fatalf("Put(MaxUint64) expected ErrInvalidPartition, got: %v", err)
	}
	if _, _, err := drv.Get(ctx, overflowPart, []byte("k"), clusterbench.ReadEventual); !errors.Is(err, clusterbench.ErrInvalidPartition) {
		t.Fatalf("Get(MaxUint64) expected ErrInvalidPartition, got: %v", err)
	}
	if _, err := drv.TriggerSnapshotAndRejoin(ctx, overflowPart, 2); !errors.Is(err, clusterbench.ErrInvalidPartition) {
		t.Fatalf("TriggerSnapshotAndRejoin(MaxUint64) expected ErrInvalidPartition, got: %v", err)
	}

	// Hold rejoinSem[0] and confirm a waiting TriggerSnapshotAndRejoin exits
	// immediately when its ctx is cancelled!
	drv.rejoinSem[0] <- struct{}{}
	defer func() { <-drv.rejoinSem[0] }()
	cctx, ccancel := context.WithTimeout(ctx, 40*time.Millisecond)
	defer ccancel()
	if _, err := drv.TriggerSnapshotAndRejoin(cctx, 1, 2); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected waiting TriggerSnapshotAndRejoin to abort on ctx.Done(), got: %v", err)
	}
}

func TestSafekeeper_OwnerHydratingRejectsReadEventualUntilRepaired(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{PutLatency: time.Millisecond, GetLatency: time.Millisecond})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = s3.Close() }()

	var blockGets atomic.Bool
	proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if blockGets.Load() && r.Method == http.MethodGet {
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
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:       3,
		Partitions:  1,
		DataDir:     t.TempDir(),
		FSync:       false,
		ObjStoreURL: proxy.URL,
		Extra:       map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// Use 1 KiB values (> PointerThreshold) so remote value-log segments exist.
	val := bytes.Repeat([]byte("H"), 1024)
	for i := 0; i < 4; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("hk-%d", i)), val); err != nil {
			t.Fatalf("Put hk-%d: %v", i, err)
		}
	}
	// Publish snapshot and compact log on leader (node 1) so newly promoted
	// owner MUST hydrate partition 1 from the S3 snapshot!
	if _, err := drv.TriggerSnapshotAndRejoin(ctx, 1, 3); err != nil {
		t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
	}

	// Promote a fresh Standby Owner on node 2 while compacted leader node 1
	// serves the snapshot metadata, and block S3 GETs so hydration fails and
	// leaves ps.hydrating=true.
	if err := drv.promoteOwner(2); err != nil {
		t.Fatalf("promoteOwner(2): %v", err)
	}
	blockGets.Store(true)
	if _, _, err := drv.Get(ctx, 1, []byte("hk-0"), clusterbench.ReadLinearizable); err == nil {
		t.Fatal("expected linearizable Get to fail while S3 GETs are blocked during owner hydration")
	}
	// ReadEventual MUST be rejected while partition hydration is incomplete!
	if got, found, err := drv.Get(ctx, 1, []byte("hk-0"), clusterbench.ReadEventual); err == nil {
		t.Fatalf("expected ReadEventual to be rejected while owner partition is hydrating, got len=%d found=%v err=nil", len(got), found)
	}

	// Clear S3 GET fault -> linearizable retry repairs hydration and unblocks ReadEventual!
	blockGets.Store(false)
	got, found, err := drv.Get(ctx, 1, []byte("hk-0"), clusterbench.ReadLinearizable)
	if err != nil || !found || !bytes.Equal(got, val) {
		t.Fatalf("expected repaired linearizable Get to succeed, len=%d found=%v err=%v", len(got), found, err)
	}
	got, found, err = drv.Get(ctx, 1, []byte("hk-0"), clusterbench.ReadEventual)
	if err != nil || !found || !bytes.Equal(got, val) {
		t.Fatalf("expected ReadEventual to succeed after hydration repaired, len=%d found=%v err=%v", len(got), found, err)
	}
}

func TestSafekeeper_InitialLeaderPlacesAllPartitionsOnNode1(t *testing.T) {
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

func TestSafekeeper_ReopenSameDataDirDoesNotDuplicateTxnAppend(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	defer cancel()

	dataDir := t.TempDir()
	cfg := clusterbench.ClusterConfig{
		Nodes:      3,
		Partitions: 1,
		DataDir:    dataDir,
		FSync:      true,
		Extra:      map[string]string{"initial_leader": "1"},
	}

	drv1 := New()
	if err := drv1.Start(ctx, cfg); err != nil {
		t.Fatalf("drv1.Start: %v", err)
	}
	res, err := drv1.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "acct", Value: 10},
		{Kind: clusterbench.TxnOpAppend, Key: "acct", Value: 20},
		{Kind: clusterbench.TxnOpRead, Key: "acct"},
	})
	if err != nil {
		_ = drv1.Close()
		t.Fatalf("drv1.TxnAppend: %v", err)
	}
	if !reflect.DeepEqual(res[2].Result, []int64{10, 20}) {
		_ = drv1.Close()
		t.Fatalf("drv1 initial list = %v, want [10 20]", res[2].Result)
	}
	if err := drv1.Close(); err != nil {
		t.Fatalf("drv1.Close: %v", err)
	}

	// Reopen a brand-new Driver instance against the EXACT same DataDir.
	// The freshly promoted owner MUST open a brand-new empty TreeDB directory
	// so replaying the Safekeeper WAL does NOT duplicate [10, 20]!
	drv2 := New()
	if err := drv2.Start(ctx, cfg); err != nil {
		t.Fatalf("drv2.Start: %v", err)
	}
	defer func() { _ = drv2.Close() }()

	res2, err := drv2.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpRead, Key: "acct"},
		{Kind: clusterbench.TxnOpAppend, Key: "acct", Value: 30},
		{Kind: clusterbench.TxnOpRead, Key: "acct"},
	})
	if err != nil {
		t.Fatalf("drv2.TxnAppend: %v", err)
	}
	if !reflect.DeepEqual(res2[0].Result, []int64{10, 20}) {
		t.Fatalf("reopened list before append = %v, want [10 20] (duplicated replay!)", res2[0].Result)
	}
	if !reflect.DeepEqual(res2[2].Result, []int64{10, 20, 30}) {
		t.Fatalf("reopened list after append = %v, want [10 20 30]", res2[2].Result)
	}
}

func TestSafekeeper_PeerBatchFramesSplitWithinLimit(t *testing.T) {
	msgs := make([]peerWireMsg, 7)
	for i := range msgs {
		msgs[i] = peerWireMsg{
			part: uint64(i + 1),
			raw:  bytes.Repeat([]byte{byte('x' + i%3)}, 30),
		}
	}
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
		if raw[0] != skWireTypeRaftBatch {
			t.Fatalf("frame[%d] unexpected wire type %d, want %d", fi, raw[0], skWireTypeRaftBatch)
		}
		count := int(binary.BigEndian.Uint32(raw[1:5]))
		off := 5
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
	if maxSKProposalPayloadBytes >= clusterbench.MaxTransportFrameBytes {
		t.Fatalf("maxSKProposalPayloadBytes=%d must stay below MaxTransportFrameBytes=%d",
			maxSKProposalPayloadBytes, clusterbench.MaxTransportFrameBytes)
	}
	if maxPeerBatchFrameBytes >= clusterbench.MaxTransportFrameBytes {
		t.Fatalf("maxPeerBatchFrameBytes=%d must stay below MaxTransportFrameBytes=%d",
			maxPeerBatchFrameBytes, clusterbench.MaxTransportFrameBytes)
	}
}

func TestSafekeeper_GetEventualAfterCloseDoesNotPromoteOwner(t *testing.T) {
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
	if err := drv.Put(ctx, 1, []byte("k"), []byte("v")); err != nil {
		_ = drv.Close()
		t.Fatalf("Put: %v", err)
	}
	if err := drv.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	if _, _, err := drv.Get(ctx, 1, []byte("k"), clusterbench.ReadEventual); !errors.Is(err, clusterbench.ErrClosed) {
		t.Fatalf("expected ErrClosed on ReadEventual after Close(), got: %v", err)
	}
	drv.ownerMu.Lock()
	ownerAfter := drv.owner
	drv.ownerMu.Unlock()
	if ownerAfter != nil {
		t.Fatalf("Get(..., ReadEventual) after Close() promoted a new owner instance: %+v", ownerAfter)
	}
}

func TestSafekeeper_OwnerPartitionEnforcesBidirectionalTailConnectivity(t *testing.T) {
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

	if err := drv.Put(ctx, 1, []byte("before-part"), []byte("v1")); err != nil {
		t.Fatalf("Put before-part: %v", err)
	}

	// Isolate node 1 symmetrically, wait for the surviving {2, 3} majority to
	// elect a new Safekeeper leader, and write new data on the majority.
	if err := drv.PartitionNode(1); err != nil {
		t.Fatalf("PartitionNode(1): %v", err)
	}
	leadDeadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(leadDeadline) {
		if lid, ok := drv.LeaderNode(1); ok && lid != 1 {
			break
		}
		drv.wakePartition(1)
		time.Sleep(20 * time.Millisecond)
	}
	if lid, ok := drv.LeaderNode(1); !ok || lid == 1 {
		t.Fatalf("expected surviving majority {2,3} to elect new leader after PartitionNode(1), got leader=%d ok=%v", lid, ok)
	}
	if err := drv.Put(ctx, 1, []byte("after-part"), []byte("v2")); err != nil {
		t.Fatalf("Put after-part on surviving majority: %v", err)
	}
	committedLSN, err := drv.safekeeperReadIndex(ctx, 1)
	if err != nil {
		t.Fatalf("safekeeperReadIndex: %v", err)
	}

	// Isolated node 1 MUST NOT be allowed to read WAL tail from nodes 2/3 across
	// the partition!
	if _, _, _, err := drv.fetchCommittedTail(ctx, 1, 1, 0, committedLSN, false); err == nil {
		t.Fatalf("expected isolated owner node 1 fetchCommittedTail through LSN %d to fail across partition", committedLSN)
	}

	// ensureLiveOwnerForPartition MUST choose an owner on {2, 3} that can
	// bidirectionally reach the active leader & quorum.
	owner, err := drv.ensureLiveOwnerForPartition(1)
	if err != nil {
		t.Fatalf("ensureLiveOwnerForPartition: %v", err)
	}
	if owner.nodeID == 1 {
		t.Fatalf("expected ensureLiveOwnerForPartition to move off isolated node 1, got node %d", owner.nodeID)
	}
}

func TestSafekeeper_RemoteOwnerWALFetchUsesFaultyNetwork(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	drv := New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:      3,
		Partitions: 1,
		DataDir:    t.TempDir(),
		LinkDelay:  20 * time.Millisecond, // 10ms one-way -> >=20ms RPC RTT
		FSync:      false,
		Extra:      map[string]string{"initial_leader": "1"},
	}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	// Write ~32 KiB of WAL frames while owner is co-located with leader node 1.
	payload := bytes.Repeat([]byte("T"), 4096)
	for i := 0; i < 8; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("rk-%d", i)), payload); err != nil {
			t.Fatalf("Put rk-%d: %v", i, err)
		}
	}
	leader := drv.pickLogLeader(1)
	if leader == nil {
		t.Fatal("expected active Safekeeper leader")
	}
	committedLSN, err := drv.safekeeperReadIndex(ctx, 1)
	if err != nil {
		t.Fatalf("safekeeperReadIndex: %v", err)
	}

	// Pick a remote owner node distinct from the Safekeeper leader!
	remoteOwnerID := 2
	if leader.id == 2 {
		remoteOwnerID = 3
	}
	if err := drv.promoteOwner(remoteOwnerID); err != nil {
		t.Fatalf("promoteOwner(%d): %v", remoteOwnerID, err)
	}

	sentBefore := drv.net.WireBytesSent()
	recvBefore := drv.net.WireBytesRecv()
	t0 := time.Now()
	_, _, frames, err := drv.fetchCommittedTail(ctx, remoteOwnerID, 1, 0, committedLSN, false)
	elapsed := time.Since(t0)
	if err != nil {
		t.Fatalf("remote fetchCommittedTail(%d -> %d): %v", remoteOwnerID, leader.id, err)
	}
	sentDelta := drv.net.WireBytesSent() - sentBefore
	recvDelta := drv.net.WireBytesRecv() - recvBefore

	if len(frames) < 8 {
		t.Fatalf("expected >= 8 WAL tail frames from remote Safekeeper, got %d", len(frames))
	}
	if elapsed < 15*time.Millisecond {
		t.Fatalf("expected remote owner WAL tail fetch to incur ~20ms FaultyNetwork RTT, took only %s", elapsed)
	}
	if sentDelta < int64(8*len(payload)) || recvDelta < int64(8*len(payload)) {
		t.Fatalf("expected remote owner WAL tail fetch to account >= %d wire bytes, got sent=%d recv=%d",
			8*len(payload), sentDelta, recvDelta)
	}

	// Partitioning remoteOwnerID MUST cause FaultyNetwork to reject the remote
	// WAL tail RPC to leader immediately AND prevent fetching newly committed
	// entries beyond remoteOwnerID's stale local commitIndex!
	if err := drv.PartitionNode(remoteOwnerID); err != nil {
		t.Fatalf("PartitionNode(%d): %v", remoteOwnerID, err)
	}
	drv.mu.RLock()
	remoteNode := drv.logNodes[remoteOwnerID]
	drv.mu.RUnlock()
	if _, _, _, err := drv.fetchTailRemote(ctx, remoteNode, leader.id, 1, 0, committedLSN, false); err == nil {
		t.Fatalf("expected partitioned remote owner %d -> leader %d fetchTailRemote to fail", remoteOwnerID, leader.id)
	}
	if err := drv.Put(ctx, 1, []byte("after-remote-part"), []byte("newer")); err != nil {
		t.Fatalf("Put after-remote-part on surviving majority: %v", err)
	}
	newerLSN, err := drv.safekeeperReadIndex(ctx, 1)
	if err != nil {
		t.Fatalf("safekeeperReadIndex newer: %v", err)
	}
	if _, _, _, err := drv.fetchCommittedTail(ctx, remoteOwnerID, 1, 0, newerLSN, false); err == nil {
		t.Fatalf("expected partitioned remote owner %d fetchCommittedTail through newer LSN %d to fail", remoteOwnerID, newerLSN)
	}
}

func TestSafekeeper_RemoteTailPaginationDetectsMidFetchCompaction(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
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

	// Write 10 keys of 2 KiB each (~20 KiB total), capturing an interior LSN
	// after key 5 to use as the mid-fetch compaction point!
	payload := bytes.Repeat([]byte("P"), 2048)
	var midLSN uint64
	for i := 0; i < 10; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("pg-%02d", i)), payload); err != nil {
			t.Fatalf("Put pg-%02d: %v", i, err)
		}
		if i == 5 {
			lsn, rerr := drv.safekeeperReadIndex(ctx, 1)
			if rerr != nil {
				t.Fatalf("safekeeperReadIndex mid: %v", rerr)
			}
			midLSN = lsn
		}
	}
	finalLSN, err := drv.safekeeperReadIndex(ctx, 1)
	if err != nil {
		t.Fatalf("safekeeperReadIndex final: %v", err)
	}
	leader := drv.pickLogLeader(1)
	if leader == nil {
		t.Fatal("expected active Safekeeper leader")
	}
	remoteOwnerID := 2
	if leader.id == 2 {
		remoteOwnerID = 3
	}
	drv.mu.RLock()
	remoteNode := drv.logNodes[remoteOwnerID]
	drv.mu.RUnlock()

	// Force small 4 KiB remote tail pages so fetching 10x2KiB keys spans >= 5 pages!
	drv.remoteTailMaxBytes = 4096

	// Subtest A: requireContiguous=true MUST fail closed with raft.ErrCompacted
	// when compaction advances FirstIndex past page 0's nextAfterLSN!
	compactedOnce := false
	midMeta := shared.PartitionSnapshotMeta{
		Partition:    1,
		Prefix:       "safekeeper/p1/mid-snap",
		SnapshotID:   "sk-mid",
		AppliedIndex: midLSN,
	}
	midMetaBytes, _ := json.Marshal(midMeta)
	drv.onRemoteTailPage = func(page int, nextAfterLSN uint64) {
		if page == 0 && !compactedOnce {
			compactedOnce = true
			if nextAfterLSN >= midLSN {
				t.Errorf("expected page 0 nextAfterLSN (%d) < midLSN (%d)", nextAfterLSN, midLSN)
				return
			}
			if cerr := leader.compactLog(ctx, 1, midLSN, midMetaBytes); cerr != nil {
				t.Errorf("mid-fetch compactLog(%d): %v", midLSN, cerr)
			}
		}
	}
	_, _, _, err = drv.fetchTailRemote(ctx, remoteNode, leader.id, 1, 0, finalLSN, true)
	if !errors.Is(err, raft.ErrCompacted) {
		t.Fatalf("expected requireContiguous=true mid-fetch compaction to fail closed with raft.ErrCompacted, got: %v", err)
	}
	if !compactedOnce {
		t.Fatal("expected mid-fetch compaction hook to have fired on page 0")
	}

	// Subtest B: requireContiguous=false MUST discard partial page 0 on
	// mid-fetch compaction, restart cleanly from page 0, and return the fresh
	// snapshot metadata + complete contiguous suffix > newSnapLSN!
	// Write 6 more keys and compact to snap2LSN right after page 0 of the new fetch!
	var snap2LSN uint64
	for i := 10; i < 16; i++ {
		if err := drv.Put(ctx, 1, []byte(fmt.Sprintf("pg-%02d", i)), payload); err != nil {
			t.Fatalf("Put pg-%02d: %v", i, err)
		}
		if i == 12 {
			lsn, rerr := drv.safekeeperReadIndex(ctx, 1)
			if rerr != nil {
				t.Fatalf("safekeeperReadIndex snap2: %v", rerr)
			}
			snap2LSN = lsn
		}
	}
	final2LSN, err := drv.safekeeperReadIndex(ctx, 1)
	if err != nil {
		t.Fatalf("safekeeperReadIndex final2: %v", err)
	}
	snap2Meta := shared.PartitionSnapshotMeta{
		Partition:    1,
		Prefix:       "safekeeper/p1/snap2",
		SnapshotID:   "sk-snap2",
		AppliedIndex: snap2LSN,
	}
	snap2MetaBytes, _ := json.Marshal(snap2Meta)
	compactedTwice := false
	drv.onRemoteTailPage = func(page int, nextAfterLSN uint64) {
		if page == 0 && !compactedTwice {
			compactedTwice = true
			if cerr := leader.compactLog(ctx, 1, snap2LSN, snap2MetaBytes); cerr != nil {
				t.Errorf("mid-fetch compactLog(%d): %v", snap2LSN, cerr)
			}
		}
	}
	gotMeta, gotFirstIdx, gotFrames, err := drv.fetchTailRemote(ctx, remoteNode, leader.id, 1, midLSN, final2LSN, false)
	if err != nil {
		t.Fatalf("expected requireContiguous=false mid-fetch compaction to restart cleanly, got err: %v", err)
	}
	if !compactedTwice {
		t.Fatal("expected second mid-fetch compaction hook to have fired")
	}
	if gotMeta == nil || gotMeta.AppliedIndex != snap2LSN || gotMeta.SnapshotID != "sk-snap2" {
		t.Fatalf("expected restarted fetch to return fresh snapshot meta (AppliedIndex=%d), got %+v", snap2LSN, gotMeta)
	}
	if gotFirstIdx != snap2LSN+1 {
		t.Fatalf("expected restarted fetch firstIdx=%d, got %d", snap2LSN+1, gotFirstIdx)
	}
	seenKeys := make(map[string]bool)
	for _, fr := range gotFrames {
		if fr.lsn <= snap2LSN {
			t.Fatalf("restarted fetch leaked stale pre-compaction frame lsn=%d <= snap2LSN=%d", fr.lsn, snap2LSN)
		}
		if len(fr.cmdBytes) > 0 {
			if cmd, derr := shared.DecodeCommand(fr.cmdBytes); derr == nil && cmd.Op == shared.CmdPut {
				seenKeys[string(cmd.Key)] = true
			}
		}
	}
	for i := 13; i < 16; i++ {
		k := fmt.Sprintf("pg-%02d", i)
		if !seenKeys[k] {
			t.Fatalf("restarted fetch missing post-compaction tail key %q (seen=%v)", k, seenKeys)
		}
	}
}
