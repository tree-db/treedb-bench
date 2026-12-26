package clusterbench

import (
	"context"
	"net"
	"net/http/httptest"
	"path/filepath"
	"testing"
	"time"

	"treedb.dev/objstore"

	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func TestLive3HostVerify_LoopbackSmoke(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	root := t.TempDir()

	// 1. Start HTTP S3Sim object-store server and seed Cells L2 + L3 fixtures.
	s3 := NewS3SimHandler(S3SimConfig{
		PutLatency: 1 * time.Millisecond,
		GetLatency: 1 * time.Millisecond,
	})
	s3Srv := httptest.NewServer(s3)
	defer s3Srv.Close()

	httpBackend := objstore.NewHTTPBackend(s3Srv.URL, s3Srv.Client(), nil)
	seedRes, err := SeedLive3HostObjStore(ctx, httpBackend, "live3host-smoke", 12)
	if err != nil {
		t.Fatalf("SeedLive3HostObjStore: %v", err)
	}

	// 2. Boot 3-node self-hosted cluster for Cell L1 (all protocols + TransferLeader + AdminDrain).
	l1Cluster, err := startLocalM1NodeCluster(ctx, filepath.Join(root, "l1"), "live-p0", 3, true, nil)
	if err != nil {
		t.Fatalf("startLocalM1NodeCluster: %v", err)
	}
	defer l1Cluster.Close()

	var l1URLs []string
	for _, n := range l1Cluster.nodes {
		l1URLs = append(l1URLs, n.HTTPURL())
	}

	// 3. Boot standalone -role=query-only node for Cell L2.
	qoNode, err := node.NewNode(ctx, node.NodeConfig{
		Mode:          node.ModeCloudCold,
		Role:          node.RoleQueryOnly,
		NodeID:        11,
		OwnerID:       "qo-smoke",
		PartitionID:   "qo-smoke",
		DataDir:       filepath.Join(root, "qo"),
		HTTPAddr:      "127.0.0.1:0",
		QueryDatabase: seedRes.DatabaseQuery,
		S3: node.S3Config{
			Endpoint: s3Srv.URL,
			Prefix:   seedRes.Prefix,
		},
	})
	if err != nil {
		t.Fatalf("NewNode(query-only): %v", err)
	}
	defer func() { _ = qoNode.Close(context.Background()) }()

	// 4. Boot standalone pgwire + opt-in S3 BranchManager node for Cell L3 CLONE DATABASE.
	cloneRaftAddr := mustFreeTCPAddr(t)
	cloneNode, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		Role:               virtuallog.RolePrimary,
		NodeID:             1,
		OwnerID:            "clone-smoke",
		PartitionID:        "clone-p0",
		Epoch:              1,
		DataDir:            filepath.Join(root, "clone"),
		HTTPAddr:           "127.0.0.1:0",
		PGAddr:             "127.0.0.1:0",
		RaftAddr:           cloneRaftAddr,
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		Peers:              map[uint64]string{1: cloneRaftAddr},
		S3: node.S3Config{
			Endpoint: s3Srv.URL,
			Prefix:   seedRes.Prefix,
		},
		PollInterval:  5 * time.Millisecond,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  10,
		HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("NewNode(clone): %v", err)
	}
	defer func() { _ = cloneNode.Close(context.Background()) }()

	// 5. Boot 2-region standalone async CRDT nodes for Cell L4.
	usRaft := mustFreeTCPAddr(t)
	euRaft := mustFreeTCPAddr(t)
	usHTTP := mustFreeTCPAddr(t)
	euHTTP := mustFreeTCPAddr(t)
	repInterval := 500 * time.Millisecond

	usNode, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		Role:               virtuallog.RolePrimary,
		NodeID:             1,
		OwnerID:            "async-us",
		PartitionID:        "async-us",
		Epoch:              1,
		DataDir:            filepath.Join(root, "async-us"),
		HTTPAddr:           usHTTP,
		RaftAddr:           usRaft,
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		Peers:              map[uint64]string{1: usRaft},
		AsyncCRDT: node.AsyncCRDTConfig{
			Region:         "us-east",
			Table:          "profiles",
			Policy:         "LWW_FIELD",
			Peers:          map[string]string{"eu-west": "http://" + euHTTP},
			RepairInterval: &repInterval,
		},
		PollInterval:  5 * time.Millisecond,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  10,
		HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("NewNode(async-us): %v", err)
	}
	defer func() { _ = usNode.Close(context.Background()) }()

	euNode, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		Role:               virtuallog.RolePrimary,
		NodeID:             2,
		OwnerID:            "async-eu",
		PartitionID:        "async-eu",
		Epoch:              1,
		DataDir:            filepath.Join(root, "async-eu"),
		HTTPAddr:           euHTTP,
		RaftAddr:           euRaft,
		DisableP2PSnapshot: true,
		DisableWALSync:     true,
		Peers:              map[uint64]string{2: euRaft},
		AsyncCRDT: node.AsyncCRDTConfig{
			Region:         "eu-west",
			Table:          "profiles",
			Policy:         "LWW_FIELD",
			Peers:          map[string]string{"us-east": "http://" + usHTTP},
			RepairInterval: &repInterval,
		},
		PollInterval:  5 * time.Millisecond,
		TickInterval:  10 * time.Millisecond,
		ElectionTick:  10,
		HeartbeatTick: 1,
	})
	if err != nil {
		t.Fatalf("NewNode(async-eu): %v", err)
	}
	defer func() { _ = euNode.Close(context.Background()) }()

	readTS := hlc.Timestamp{WallTime: seedRes.CommitTS.WallTime + int64(time.Second), Logical: 1}
	rep, err := RunLive3HostSuite(ctx, Live3HostConfig{
		Cells:           []string{"L1", "L2", "L3", "L4"},
		Nodes:           l1URLs,
		PartitionID:     "live-p0",
		PGAddr:          l1Cluster.nodes[0].PGAddr(),
		ClonePGAddr:     cloneNode.PGAddr(),
		MongoAddr:       l1Cluster.nodes[0].MongoAddr(),
		NativeAddr:      l1Cluster.nodes[0].NativeAddr(),
		QueryOnlyURL:    qoNode.HTTPURL(),
		AsyncURLs:       map[string]string{"us-east": usNode.HTTPURL(), "eu-west": euNode.HTTPURL()},
		ObjStoreURL:     s3Srv.URL,
		ObjStorePrefix:  seedRes.Prefix,
		ObjStoreLabel:   "loopback-s3sim-smoke",
		R2Status:        "INFRASTRUCTURE_UNAVAILABLE (unit-test loopback)",
		CloneSourceDB:   seedRes.DatabaseCloneSrc,
		CloneAsOf:       seedRes.CloneAsOfRFC3339,
		QueryReadTS:     &readTS,
		SeedDocs:        12,
		OpsPerProtocol:  5,
		TransferRepeats: 3,
		IncludeDrain:    true,
		DataRoot:        root,
	})
	if err != nil {
		t.Fatalf("RunLive3HostSuite error: %v", err)
	}
	if !rep.Passed {
		t.Fatalf("RunLive3HostSuite failed: errors=%v\n%s", rep.Errors, rep.RenderMarkdown())
	}
	if rep.L1 == nil || !rep.L1.Passed || !rep.L1.AdminDrainVerified || len(rep.L1.TransferLeaderMs) != 3 {
		t.Fatalf("L1 did not pass cleanly: %+v", rep.L1)
	}
	if rep.L2 == nil || !rep.L2.Passed || !rep.L2.WriteRejected409 || rep.L2.OLTPPrimaryRPCs != 0 {
		t.Fatalf("L2 did not pass cleanly: %+v", rep.L2)
	}
	if rep.L3 == nil || !rep.L3.Passed || !rep.L3.CloneDuplicate42P04 || !rep.L3.CloneZeroDataCopied || !rep.L3.DRSkipped {
		t.Fatalf("L3 did not pass cleanly: %+v", rep.L3)
	}
	if rep.L4 == nil || !rep.L4.Passed || !rep.L4.MerkleRootsMatch {
		t.Fatalf("L4 did not pass cleanly: %+v", rep.L4)
	}
}

func mustFreeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("mustFreeTCPAddr: %v", err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

type stubTruncatedListBackend struct {
	pages []objstore.ListPage
	idx   int
}

func (s *stubTruncatedListBackend) List(_ context.Context, _, _ string, _ int) (objstore.ListPage, error) {
	if s.idx >= len(s.pages) {
		return objstore.ListPage{}, nil
	}
	pg := s.pages[s.idx]
	s.idx++
	return pg, nil
}

func TestListBackendDataBlobs_RejectsIncompleteTruncatedPage(t *testing.T) {
	ctx := context.Background()
	// Truncated page with empty NextCursor must fail closed.
	_, err := listBackendDataBlobs(ctx, &stubTruncatedListBackend{
		pages: []objstore.ListPage{{Objects: []objstore.ObjectEntry{{Key: "p/objects/a"}}, Truncated: true, NextCursor: ""}},
	}, "p")
	if err == nil {
		t.Fatalf("expected error on truncated page with empty cursor")
	}
	// Truncated page with repeated cursor must fail closed.
	_, err = listBackendDataBlobs(ctx, &stubTruncatedListBackend{
		pages: []objstore.ListPage{
			{Objects: []objstore.ObjectEntry{{Key: "p/objects/a"}}, Truncated: true, NextCursor: "c1"},
			{Objects: []objstore.ObjectEntry{{Key: "p/objects/b"}}, Truncated: true, NextCursor: "c1"},
		},
	}, "p")
	if err == nil {
		t.Fatalf("expected error on truncated page with repeated cursor")
	}
	// Properly paginated listing returns distinct object keys.
	keys, err := listBackendDataBlobs(ctx, &stubTruncatedListBackend{
		pages: []objstore.ListPage{
			{Objects: []objstore.ObjectEntry{{Key: "p/objects/a"}}, Truncated: true, NextCursor: "c1"},
			{Objects: []objstore.ObjectEntry{{Key: "p/objects/b"}}, Truncated: false},
		},
	}, "p")
	if err != nil || len(keys) != 2 {
		t.Fatalf("paginated listing got (%d, %v), want (2, nil)", len(keys), err)
	}
}

func TestRunLive3HostL3_RequiresObjStoreBaselineListing(t *testing.T) {
	_, err := runLive3HostL3(context.Background(), Live3HostConfig{
		ClonePGAddr:   "127.0.0.1:1",
		CloneSourceDB: "prod",
		CloneTargetDB: "staging",
		ObjStoreURL:   "",
	}, nil)
	if err == nil {
		t.Fatalf("expected L3 to fail closed when ObjStoreURL is unset")
	}
}
