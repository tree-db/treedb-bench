package clusterbench

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	treedb "treedb.dev"
	"treedb.dev/collections"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"
	"treedb.dev/protocol/nativewire"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/dr"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/node"
)

// Live3HostConfig configures the live multi-host standalone binary verification
// and benchmark suite (Cells L1..L4).
type Live3HostConfig struct {
	Cells           []string
	Nodes           []string
	PartitionID     string
	PGAddr          string
	ClonePGAddr     string
	MongoAddr       string
	NativeAddr      string
	QueryOnlyURL    string
	AsyncURLs       map[string]string
	ObjStoreURL     string
	ObjStorePrefix  string
	ObjStoreLabel   string
	R2Status        string
	TLSCA           string
	TLSCert         string
	TLSKey          string
	DRConfigPath    string
	ControlPlaneBin string
	CloneSourceDB   string
	CloneTargetDB   string
	CloneAsOf       string
	QueryReadTS     *hlc.Timestamp
	SeedDocs        int
	OpsPerProtocol  int
	TransferRepeats int
	IncludeDrain    bool
	DataRoot        string
}

// Live3HostReport is the structured JSON/Markdown scorecard emitted by -suite live3host.
type Live3HostReport struct {
	GeneratedAt   string          `json:"generated_at"`
	ObjStoreLabel string          `json:"objstore_label"`
	R2Status      string          `json:"r2_status"`
	Passed        bool            `json:"passed"`
	L1            *Live3HostL1Res `json:"l1,omitempty"`
	L2            *Live3HostL2Res `json:"l2,omitempty"`
	L3            *Live3HostL3Res `json:"l3,omitempty"`
	L4            *Live3HostL4Res `json:"l4,omitempty"`
	Errors        []string        `json:"errors,omitempty"`
}

// LiveNodeHealthReceipt records /healthz + /v1/health verification for one live node.
type LiveNodeHealthReceipt struct {
	URL         string  `json:"url"`
	Locality    string  `json:"locality"`
	ClockSource string  `json:"clock_source"`
	ClockFenced bool    `json:"clock_fenced"`
	HealthRTTMs float64 `json:"health_rtt_ms"`
}

// LiveProtocolLatencyReceipt summarizes throughput & latency for one wire protocol.
type LiveProtocolLatencyReceipt struct {
	Protocol string           `json:"protocol"`
	Ops      int              `json:"ops"`
	Errors   int              `json:"errors"`
	OpsPerS  float64          `json:"ops_per_sec"`
	Latency  M1LatencySummary `json:"latency"`
}

// Live3HostL1Res captures Cell L1 (3-host mTLS HA, locality/clock, multi-protocol, TransferLeader, AdminDrain).
type Live3HostL1Res struct {
	Nodes                 []LiveNodeHealthReceipt      `json:"nodes"`
	Protocols             []LiveProtocolLatencyReceipt `json:"protocols"`
	TransferLeaderMs      []float64                    `json:"transfer_leader_ms,omitempty"`
	TransferLeaderMedMs   float64                      `json:"transfer_leader_median_ms"`
	AdminDrainMs          float64                      `json:"admin_drain_ms,omitempty"`
	AdminDrainVerified    bool                         `json:"admin_drain_verified"`
	PostFailoverWritePass bool                         `json:"post_failover_write_pass"`
	Passed                bool                         `json:"passed"`
}

// Live3HostL2Res captures Cell L2 (standalone -role=query-only HTTP /v1/query/plan & /v1/query/hybrid).
type Live3HostL2Res struct {
	PlanColdMs        float64          `json:"plan_cold_ms"`
	PlanWarm          M1LatencySummary `json:"plan_warm"`
	PlanRowsReturned  int              `json:"plan_rows_returned"`
	HybridColdMs      float64          `json:"hybrid_cold_ms"`
	HybridWarm        M1LatencySummary `json:"hybrid_warm"`
	HybridTop1ID      string           `json:"hybrid_top1_id"`
	HybridTop1IDB64OK bool             `json:"hybrid_top1_id_b64_ok"`
	WriteRejected409  bool             `json:"write_rejected_409"`
	OLTPPrimaryRPCs   uint64           `json:"oltp_primary_rpcs"`
	WALBytesWritten   uint64           `json:"wal_bytes_written"`
	RaftVotes         uint64           `json:"raft_votes"`
	Passed            bool             `json:"passed"`
}

// Live3HostL3Res captures Cell L3 (SQL CLONE DATABASE over pgwire + dr-recover -config 0600).
type Live3HostL3Res struct {
	CloneLatencyMs      float64 `json:"clone_latency_ms"`
	CloneDuplicate42P04 bool    `json:"clone_duplicate_42p04"`
	CloneZeroDataCopied bool    `json:"clone_zero_data_copied"`
	CloneNewDataBlobs   int     `json:"clone_new_data_blobs"`
	DRSkipped           bool    `json:"dr_skipped,omitempty"`
	DRDryRunOK          bool    `json:"dr_dry_run_ok"`
	DRDryRunRanges      int     `json:"dr_dry_run_ranges"`
	DRCutoverOK         bool    `json:"dr_cutover_ok"`
	DRCutoverRTOMs      float64 `json:"dr_cutover_rto_ms"`
	DRCutoverRanges     int     `json:"dr_cutover_ranges"`
	DRZeroSecretsInArgv bool    `json:"dr_zero_secrets_in_argv"`
	Passed              bool    `json:"passed"`
}

// Live3HostL4Res captures Cell L4 (cross-host standalone -async-crdt-* + Merkle anti-entropy).
type Live3HostL4Res struct {
	Regions             []string                    `json:"regions"`
	LocalWriteLatency   map[string]M1LatencySummary `json:"local_write_latency"`
	LocalWriteOps       map[string]int              `json:"local_write_ops"`
	ConvergenceMs       float64                     `json:"convergence_ms"`
	MerkleRootsMatch    bool                        `json:"merkle_roots_match"`
	EchoesSuppressedSum uint64                      `json:"echoes_suppressed_sum"`
	RepairErrorsSum     uint64                      `json:"repair_errors_sum"`
	Passed              bool                        `json:"passed"`
}

// SeedLive3HostResult describes the deterministic snapshot + PITR + DR seed
// published to the object store prior to Cells L2 & L3.
type SeedLive3HostResult struct {
	Prefix           string        `json:"prefix"`
	DRPrefix         string        `json:"dr_prefix"`
	DatabaseQuery    string        `json:"database_query"`
	DatabaseCloneSrc string        `json:"database_clone_src"`
	CommitTS         hlc.Timestamp `json:"commit_ts"`
	CloneAsOfRFC3339 string        `json:"clone_as_of_rfc3339"`
	DocsSeeded       int           `json:"docs_seeded"`
	DRKeysSeeded     int           `json:"dr_keys_seeded"`
}

type liveSeedDoc struct {
	ID       string    `json:"id"`
	Category string    `json:"category"`
	Region   string    `json:"region"`
	Amount   float64   `json:"amount"`
	Text     string    `json:"text"`
	Vector   []float32 `json:"vector"`
}

// DefaultLive3HostSeedDocs is the shared default analytical document count used
// by both SeedLive3HostObjStore / seed-live-objstore and Cell L2 verification.
const DefaultLive3HostSeedDocs = 48

// SeedLive3HostObjStore deterministically seeds an HTTP or FS object store with:
//  1. Branch "livebench" range-1 MVCC snapshot (for Cell L2 -role=query-only /v1/query/{plan,hybrid}).
//  2. PITRBranchManager catalog entry for database "prod" range "r1" (for Cell L3 SQL CLONE DATABASE).
//  3. DR mirror snapshot + WAL + epoch manifest under "<prefix>-dr" (for Cell L3 dr-recover -config).
func SeedLive3HostObjStore(ctx context.Context, backend objstore.Backend, prefix string, numDocs int) (*SeedLive3HostResult, error) {
	if backend == nil {
		return nil, errors.New("live3host seed: nil objstore backend")
	}
	prefix = strings.Trim(strings.TrimSpace(prefix), "/")
	if prefix == "" {
		prefix = "live3host"
	}
	if numDocs <= 0 {
		numDocs = DefaultLive3HostSeedDocs
	}

	tmpRoot, err := os.MkdirTemp("", "treedb-live3host-seed-*")
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.RemoveAll(tmpRoot) }()

	now := time.Now().UTC().Truncate(time.Second)
	commitTS := hlc.Timestamp{WallTime: now.Add(-2 * time.Second).UnixNano(), Logical: 1}
	commitMVCC, err := commitTS.ToMVCCUint64()
	if err != nil {
		return nil, err
	}

	// 1. Seed MVCC analytical + vector documents for Cell L2 (database "livebench").
	qoDir := filepath.Join(tmpRoot, "qo-src")
	qoDB, err := treedb.Open(treedb.Options{Dir: qoDir, MemtableMode: "cow_btree"})
	if err != nil {
		return nil, fmt.Errorf("seed open qoDB: %w", err)
	}
	ms := mvcc.New(qoDB)
	muts := make([]mvcc.Mutation, 0, numDocs)
	cats := []string{"compute", "storage", "network"}
	for i := 0; i < numDocs; i++ {
		text := fmt.Sprintf("standard record %d", i)
		vec := []float32{0.1, 0.9, 0.0}
		if i == 0 {
			text = "quantum consensus storage engine benchmark target"
			vec = []float32{1.0, 0.0, 0.0}
		}
		raw, _ := json.Marshal(liveSeedDoc{
			ID:       fmt.Sprintf("row/%03d", i),
			Category: cats[i%len(cats)],
			Region:   "us-east",
			Amount:   float64((i + 1) * 10),
			Text:     text,
			Vector:   vec,
		})
		muts = append(muts, mvcc.Mutation{
			Key:   []byte(fmt.Sprintf("row/%03d", i)),
			Value: raw,
		})
	}
	if err := ms.CommitAt(commitMVCC, muts, mvcc.CommitRelaxed); err != nil {
		_ = qoDB.Close()
		return nil, fmt.Errorf("seed CommitAt: %w", err)
	}
	if err := qoDB.Checkpoint(); err != nil {
		_ = qoDB.Close()
		return nil, fmt.Errorf("seed Checkpoint: %w", err)
	}
	qoManifest, err := objstore.StageIncrementalSnapshot(ctx, qoDB, qoDir, backend, prefix, nil, objstore.PublishOptions{
		PartitionID: "range-1",
	})
	_ = qoDB.Close()
	if err != nil {
		return nil, fmt.Errorf("seed StageIncrementalSnapshot(livebench): %w", err)
	}
	qoManifestRaw, err := json.Marshal(qoManifest)
	if err != nil {
		return nil, err
	}
	qoManifestKey := path.Join(prefix, "branches", "livebench", "ranges", "range-1", objstore.DefaultManifestFileName)
	if err := backend.Put(ctx, qoManifestKey, qoManifestRaw, "application/json"); err != nil {
		return nil, fmt.Errorf("seed put livebench manifest: %w", err)
	}

	// 2. Seed PITRBranchManager catalog for Cell L3 (database "prod", range "r1").
	bm, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  prefix,
	})
	if err != nil {
		return nil, fmt.Errorf("seed NewPITRBranchManager: %w", err)
	}
	prodDir := filepath.Join(tmpRoot, "prod-src")
	prodDB, err := treedb.Open(treedb.Options{Dir: prodDir, MemtableMode: "cow_btree"})
	if err != nil {
		return nil, fmt.Errorf("seed open prodDB: %w", err)
	}
	for i := 0; i < 16; i++ {
		if err := prodDB.Set([]byte(fmt.Sprintf("prod/key-%03d", i)), []byte(fmt.Sprintf("prod-val-%03d", i))); err != nil {
			_ = prodDB.Close()
			return nil, err
		}
	}
	if err := prodDB.Checkpoint(); err != nil {
		_ = prodDB.Close()
		return nil, err
	}
	if _, err := bm.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
		Database:    "prod",
		RangeID:     "r1",
		Epoch:       1,
		DB:          prodDB,
		LocalDir:    prodDir,
		SnapshotHLC: commitTS,
	}); err != nil {
		_ = prodDB.Close()
		return nil, fmt.Errorf("seed PublishRangeSnapshot(prod): %w", err)
	}
	_ = prodDB.Close()

	// 3. Seed DR mirror bucket prefix (<prefix>-dr) for Cell L3 dr-recover -config.
	drPrefix := prefix + "-dr"
	drShipper, err := dr.NewAsyncWALShipper(dr.ShipperConfig{
		DRBackend:      backend,
		Prefix:         drPrefix,
		ClusterID:      "live3host-cluster",
		Region:         "us-east",
		DRGeneration:   1,
		ConsensusEpoch: 1,
	})
	if err != nil {
		return nil, fmt.Errorf("seed NewAsyncWALShipper: %w", err)
	}
	const drKeys = 8
	if err := drShipper.RegisterRange(ctx, dr.RangeBounds{RangeID: "range-01"}, commitTS); err != nil {
		_ = drShipper.Close()
		return nil, fmt.Errorf("seed RegisterRange: %w", err)
	}
	for i := 0; i < drKeys; i++ {
		ts := hlc.Timestamp{WallTime: commitTS.WallTime + int64(i+1)*int64(time.Millisecond), Logical: 1}
		if err := drShipper.Enqueue("range-01", dr.WALEntry{
			Kind:     controlplane.WALEntryMVCCCommit,
			Index:    uint64(i + 1),
			RecordTS: ts,
			CommitTS: ts,
			Key:      []byte(fmt.Sprintf("dr/key-%03d", i)),
			Value:    []byte(fmt.Sprintf("dr-val-%03d", i)),
		}); err != nil {
			_ = drShipper.Close()
			return nil, fmt.Errorf("seed DR Enqueue %d: %w", i, err)
		}
	}
	closedTS := hlc.Timestamp{WallTime: now.Add(-500 * time.Millisecond).UnixNano(), Logical: 1}
	_ = drShipper.AdvanceClosedTimestamp("range-01", closedTS)
	if _, err := drShipper.FlushOnce(ctx); err != nil {
		_ = drShipper.Close()
		return nil, fmt.Errorf("seed DR FlushOnce: %w", err)
	}
	_ = drShipper.Close()

	return &SeedLive3HostResult{
		Prefix:           prefix,
		DRPrefix:         drPrefix,
		DatabaseQuery:    "livebench",
		DatabaseCloneSrc: "prod",
		CommitTS:         commitTS,
		CloneAsOfRFC3339: now.Format(time.RFC3339),
		DocsSeeded:       numDocs,
		DRKeysSeeded:     drKeys,
	}, nil
}

// RunLive3HostSuite executes the requested live multi-host verification cells (L1..L4).
func RunLive3HostSuite(ctx context.Context, cfg Live3HostConfig) (*Live3HostReport, error) {
	if len(cfg.Cells) == 0 {
		cfg.Cells = []string{"L1", "L2", "L3", "L4"}
	}
	if cfg.OpsPerProtocol <= 0 {
		cfg.OpsPerProtocol = 100
	}
	if cfg.TransferRepeats <= 0 {
		cfg.TransferRepeats = 3
	}
	if cfg.CloneSourceDB == "" {
		cfg.CloneSourceDB = "prod"
	}
	if cfg.CloneTargetDB == "" {
		cfg.CloneTargetDB = fmt.Sprintf("staging_%d", time.Now().UTC().UnixNano())
	}

	tlsCfg, httpCli, err := buildLive3HostClients(cfg)
	if err != nil {
		return nil, err
	}
	defer httpCli.CloseIdleConnections()

	rep := &Live3HostReport{
		GeneratedAt:   time.Now().UTC().Format(time.RFC3339),
		ObjStoreLabel: cfg.ObjStoreLabel,
		R2Status:      cfg.R2Status,
		Passed:        true,
	}

	for _, rawCell := range cfg.Cells {
		cell := strings.ToUpper(strings.TrimSpace(rawCell))
		switch cell {
		case "L1":
			res, err := runLive3HostL1(ctx, cfg, tlsCfg, httpCli)
			rep.L1 = res
			if err != nil {
				rep.Passed = false
				rep.Errors = append(rep.Errors, fmt.Sprintf("L1: %v", err))
			} else if !res.Passed {
				rep.Passed = false
			}
		case "L2":
			res, err := runLive3HostL2(ctx, cfg, httpCli)
			rep.L2 = res
			if err != nil {
				rep.Passed = false
				rep.Errors = append(rep.Errors, fmt.Sprintf("L2: %v", err))
			} else if !res.Passed {
				rep.Passed = false
			}
		case "L3":
			res, err := runLive3HostL3(ctx, cfg, tlsCfg)
			rep.L3 = res
			if err != nil {
				rep.Passed = false
				rep.Errors = append(rep.Errors, fmt.Sprintf("L3: %v", err))
			} else if !res.Passed {
				rep.Passed = false
			}
		case "L4":
			res, err := runLive3HostL4(ctx, cfg, httpCli)
			rep.L4 = res
			if err != nil {
				rep.Passed = false
				rep.Errors = append(rep.Errors, fmt.Sprintf("L4: %v", err))
			} else if !res.Passed {
				rep.Passed = false
			}
		default:
			return nil, fmt.Errorf("live3host: unknown cell %q (want L1, L2, L3, or L4)", rawCell)
		}
	}
	return rep, nil
}

func buildLive3HostClients(cfg Live3HostConfig) (*tls.Config, *http.Client, error) {
	hasCert := strings.TrimSpace(cfg.TLSCert) != ""
	hasKey := strings.TrimSpace(cfg.TLSKey) != ""
	if hasCert != hasKey {
		return nil, nil, errors.New("live3host: -live-tls-cert and -live-tls-key must either both be set or both be empty")
	}
	var tlsCfg *tls.Config
	if strings.TrimSpace(cfg.TLSCA) != "" || hasCert {
		tlsCfg = &tls.Config{MinVersion: tls.VersionTLS13}
		if strings.TrimSpace(cfg.TLSCA) != "" {
			caPEM, err := os.ReadFile(cfg.TLSCA)
			if err != nil {
				return nil, nil, fmt.Errorf("read -live-tls-ca: %w", err)
			}
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caPEM) {
				return nil, nil, errors.New("parse -live-tls-ca: no PEM certs found")
			}
			tlsCfg.RootCAs = pool
		}
		if hasCert {
			cert, err := tls.LoadX509KeyPair(cfg.TLSCert, cfg.TLSKey)
			if err != nil {
				return nil, nil, fmt.Errorf("load -live-tls-cert/-key: %w", err)
			}
			tlsCfg.Certificates = []tls.Certificate{cert}
		}
	}
	tr := &http.Transport{
		TLSClientConfig:     tlsCfg,
		MaxIdleConnsPerHost: 32,
	}
	return tlsCfg, &http.Client{Timeout: 15 * time.Second, Transport: tr}, nil
}

func liveHTTPGet(ctx context.Context, cli *http.Client, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	return cli.Do(req)
}

func runLive3HostL1(ctx context.Context, cfg Live3HostConfig, tlsCfg *tls.Config, httpCli *http.Client) (*Live3HostL1Res, error) {
	if len(cfg.Nodes) == 0 {
		return nil, errors.New("L1 requires at least 1 node URL in -live-nodes")
	}
	res := &Live3HostL1Res{}

	// 1. Verify /healthz + /admin/status across all nodes, collecting actual unique NodeIDs.
	nodeIDs := make([]uint64, len(cfg.Nodes))
	seenNodeIDs := make(map[uint64]struct{}, len(cfg.Nodes))
	discoveredPartID := strings.TrimSpace(cfg.PartitionID)
	for i, rawBase := range cfg.Nodes {
		base := strings.TrimRight(strings.TrimSpace(rawBase), "/")
		t0 := time.Now()
		resp, err := liveHTTPGet(ctx, httpCli, base+"/healthz")
		rtt := float64(time.Since(t0).Microseconds()) / 1000.0
		if err != nil {
			return res, fmt.Errorf("GET %s/healthz: %w", base, err)
		}
		rawBody, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return res, fmt.Errorf("GET %s/healthz status=%d body=%s", base, resp.StatusCode, string(rawBody))
		}
		var h struct {
			OK          bool   `json:"ok"`
			Locality    string `json:"locality"`
			ClockSource string `json:"clock_source"`
			ClockFenced bool   `json:"clock_fenced"`
			WallTimeNS  int64  `json:"wall_time_ns"`
		}
		if err := json.Unmarshal(rawBody, &h); err != nil {
			return res, fmt.Errorf("decode %s/healthz: %w", base, err)
		}
		if !h.OK || h.ClockFenced || h.ClockSource == "" || h.WallTimeNS == 0 {
			return res, fmt.Errorf("unexpected /healthz on %s: %+v", base, h)
		}
		stResp, err := liveHTTPGet(ctx, httpCli, base+"/admin/status")
		if err != nil {
			return res, fmt.Errorf("GET %s/admin/status: %w", base, err)
		}
		var st node.NodeStatus
		decErr := json.NewDecoder(stResp.Body).Decode(&st)
		_ = stResp.Body.Close()
		if stResp.StatusCode != http.StatusOK || decErr != nil || st.NodeID == 0 {
			return res, fmt.Errorf("GET %s/admin/status status=%d err=%v node_id=%d", base, stResp.StatusCode, decErr, st.NodeID)
		}
		if _, dup := seenNodeIDs[st.NodeID]; dup {
			return res, fmt.Errorf("duplicate node_id %d reported by %s", st.NodeID, base)
		}
		seenNodeIDs[st.NodeID] = struct{}{}
		nodeIDs[i] = st.NodeID
		if discoveredPartID == "" && st.PartitionID != "" {
			discoveredPartID = st.PartitionID
		}
		res.Nodes = append(res.Nodes, LiveNodeHealthReceipt{
			URL:         base,
			Locality:    h.Locality,
			ClockSource: h.ClockSource,
			ClockFenced: h.ClockFenced,
			HealthRTTMs: rtt,
		})
	}

	// 2. Measure HTTP KV PUT/GET via /kv/ on primary node.
	leaderIdx, err := findPrimaryHTTPIndex(ctx, httpCli, cfg.Nodes)
	if err != nil {
		leaderIdx = 0
	}
	leaderURL := strings.TrimRight(cfg.Nodes[leaderIdx], "/")
	kvLats := make([]time.Duration, 0, cfg.OpsPerProtocol)
	tStart := time.Now()
	for i := 0; i < cfg.OpsPerProtocol; i++ {
		k := fmt.Sprintf("live/kv/%05d", i)
		v := fmt.Sprintf("val-%05d", i)
		opT0 := time.Now()
		req, rerr := http.NewRequestWithContext(ctx, http.MethodPut, leaderURL+"/kv/"+k, strings.NewReader(v))
		if rerr != nil {
			return res, fmt.Errorf("build KV PUT %s: %w", k, rerr)
		}
		resp, err := httpCli.Do(req)
		if err != nil {
			return res, fmt.Errorf("KV PUT %s: %w", k, err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return res, fmt.Errorf("KV PUT %s status=%d", k, resp.StatusCode)
		}
		kvLats = append(kvLats, time.Since(opT0))
	}
	kvElapsed := time.Since(tStart).Seconds()
	// Spot-check read back.
	gResp, err := liveHTTPGet(ctx, httpCli, leaderURL+"/kv/live/kv/00000")
	if err != nil {
		return res, fmt.Errorf("KV GET verify: %w", err)
	}
	gBody, _ := io.ReadAll(gResp.Body)
	_ = gResp.Body.Close()
	if gResp.StatusCode != http.StatusOK || string(gBody) != "val-00000" {
		return res, fmt.Errorf("KV GET mismatch status=%d body=%q", gResp.StatusCode, string(gBody))
	}
	res.Protocols = append(res.Protocols, LiveProtocolLatencyReceipt{
		Protocol: "http_kv",
		Ops:      len(kvLats),
		OpsPerS:  float64(len(kvLats)) / kvElapsed,
		Latency:  ComputeM1LatencySummary(kvLats),
	})

	// 3. Measure nativewire if configured.
	if strings.TrimSpace(cfg.NativeAddr) != "" {
		ncli, err := dialM1Native(ctx, cfg.NativeAddr, tlsCfg)
		if err != nil {
			return res, fmt.Errorf("dial nativewire %s: %w", cfg.NativeAddr, err)
		}
		collName := fmt.Sprintf("live_nw_%d", time.Now().UnixNano())
		if _, err := ncli.CreateCollection(nativewire.WithIdempotencyKey(ctx, []byte("create-"+collName)), collections.CollectionMeta{
			Name:    collName,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
		}); err != nil {
			_ = ncli.Close()
			return res, fmt.Errorf("nativewire CreateCollection: %w", err)
		}
		lats := make([]time.Duration, 0, cfg.OpsPerProtocol)
		t0 := time.Now()
		for i := 0; i < cfg.OpsPerProtocol; i++ {
			id := []byte(fmt.Sprintf("nw-%05d", i))
			idem := []byte(fmt.Sprintf("idem-%s-%05d", collName, i))
			payload := []byte(fmt.Sprintf(`{"n":%d}`, i))
			opT0 := time.Now()
			if _, err := ncli.InsertBatch(nativewire.WithIdempotencyKey(ctx, idem), collName, collections.DocumentFormatJSON, [][]byte{id}, [][]byte{payload}, nativewire.AckRaftCommitted); err != nil {
				_ = ncli.Close()
				return res, fmt.Errorf("nativewire InsertBatch %d: %w", i, err)
			}
			lats = append(lats, time.Since(opT0))
		}
		el := time.Since(t0).Seconds()
		got, err := ncli.GetManyWithOptions(ctx, collName, [][]byte{[]byte("nw-00000")}, nativewire.ReadOptions{
			ConsistencyPolicy: nativewire.ConsistencyLeaseRead,
		})
		_ = ncli.Close()
		if err != nil || len(got.Present) != 1 || !got.Present[0] {
			return res, fmt.Errorf("nativewire GetMany verify present=%v err=%v", got, err)
		}
		res.Protocols = append(res.Protocols, LiveProtocolLatencyReceipt{
			Protocol: "nativewire",
			Ops:      len(lats),
			OpsPerS:  float64(len(lats)) / el,
			Latency:  ComputeM1LatencySummary(lats),
		})
	}

	// 4. Measure pgwire if configured.
	if strings.TrimSpace(cfg.PGAddr) != "" {
		pgc, err := dialM1PG(ctx, cfg.PGAddr, tlsCfg)
		if err != nil {
			return res, fmt.Errorf("dial pgwire %s: %w", cfg.PGAddr, err)
		}
		tableName := fmt.Sprintf("live_orders_%d", time.Now().UnixNano())
		if r := pgc.SimpleQuery(ctx, fmt.Sprintf(`CREATE TABLE %s (id TEXT PRIMARY KEY, qty BIGINT)`, tableName)); r.err != nil {
			_ = pgc.Close()
			return res, fmt.Errorf("pgwire CREATE TABLE %s: %w", tableName, r.err)
		}
		lats := make([]time.Duration, 0, cfg.OpsPerProtocol)
		t0 := time.Now()
		for i := 0; i < cfg.OpsPerProtocol; i++ {
			opT0 := time.Now()
			q := fmt.Sprintf(`INSERT INTO %s (id, qty) VALUES ('ord-%05d', %d)`, tableName, i, i+1)
			if r := pgc.SimpleQuery(ctx, q); r.err != nil {
				_ = pgc.Close()
				return res, fmt.Errorf("pgwire INSERT %d: %w", i, r.err)
			}
			lats = append(lats, time.Since(opT0))
		}
		el := time.Since(t0).Seconds()
		sel := pgc.SimpleQuery(ctx, fmt.Sprintf(`SELECT qty FROM %s WHERE id = 'ord-00000'`, tableName))
		_ = pgc.Close()
		if sel.err != nil || len(sel.rows) != 1 {
			return res, fmt.Errorf("pgwire SELECT verify rows=%v err=%v", sel.rows, sel.err)
		}
		res.Protocols = append(res.Protocols, LiveProtocolLatencyReceipt{
			Protocol: "pgwire",
			Ops:      len(lats),
			OpsPerS:  float64(len(lats)) / el,
			Latency:  ComputeM1LatencySummary(lats),
		})
	}

	// 5. Measure mongo_gateway if configured.
	if strings.TrimSpace(cfg.MongoAddr) != "" {
		mcli, err := dialM1Mongo(ctx, cfg.MongoAddr, tlsCfg)
		if err != nil {
			return res, fmt.Errorf("mongo dial %s: %w", cfg.MongoAddr, err)
		}
		collName := fmt.Sprintf("live_docs_%d", time.Now().UnixNano())
		if resp, cerr := mcli.RunCommand(ctx, bson.D{
			{Key: "create", Value: collName},
			{Key: "$db", Value: "app"},
		}); cerr != nil || !m1MongoRespOK(resp) {
			_ = mcli.Close()
			return res, fmt.Errorf("mongo create %s: err=%v resp=%s", collName, cerr, resp.String())
		}
		lats := make([]time.Duration, 0, cfg.OpsPerProtocol)
		t0 := time.Now()
		for i := 0; i < cfg.OpsPerProtocol; i++ {
			opT0 := time.Now()
			wresp, werr := mcli.RunCommand(ctx, bson.D{
				{Key: "insert", Value: collName},
				{Key: "documents", Value: bson.A{bson.D{{Key: "_id", Value: fmt.Sprintf("doc-%05d", i)}, {Key: "n", Value: int64(i)}}}},
				{Key: "$db", Value: "app"},
			})
			if werr != nil || !m1MongoRespOK(wresp) {
				_ = mcli.Close()
				return res, fmt.Errorf("mongo insert %d: err=%v resp=%s", i, werr, wresp.String())
			}
			var insRes struct {
				N           int32    `bson:"n"`
				WriteErrors []bson.M `bson:"writeErrors"`
			}
			if uerr := bson.Unmarshal(wresp, &insRes); uerr != nil || insRes.N != 1 || len(insRes.WriteErrors) > 0 {
				_ = mcli.Close()
				return res, fmt.Errorf("mongo insert %d result invalid: n=%d writeErrors=%v err=%v", i, insRes.N, insRes.WriteErrors, uerr)
			}
			lats = append(lats, time.Since(opT0))
		}
		el := time.Since(t0).Seconds()
		rresp, rerr := mcli.RunCommand(ctx, bson.D{
			{Key: "find", Value: collName},
			{Key: "filter", Value: bson.D{{Key: "_id", Value: "doc-00000"}}},
			{Key: "$db", Value: "app"},
		})
		_ = mcli.Close()
		if rerr != nil || !m1MongoRespOK(rresp) {
			return res, fmt.Errorf("mongo find verify: err=%v resp=%s", rerr, rresp.String())
		}
		var findRes struct {
			Cursor struct {
				FirstBatch []struct {
					ID string `bson:"_id"`
					N  int64  `bson:"n"`
				} `bson:"firstBatch"`
			} `bson:"cursor"`
		}
		if uerr := bson.Unmarshal(rresp, &findRes); uerr != nil || len(findRes.Cursor.FirstBatch) != 1 || findRes.Cursor.FirstBatch[0].ID != "doc-00000" || findRes.Cursor.FirstBatch[0].N != 0 {
			return res, fmt.Errorf("mongo find verify mismatch: err=%v batch=%+v", uerr, findRes.Cursor.FirstBatch)
		}
		res.Protocols = append(res.Protocols, LiveProtocolLatencyReceipt{
			Protocol: "mongo_gateway",
			Ops:      len(lats),
			OpsPerS:  float64(len(lats)) / el,
			Latency:  ComputeM1LatencySummary(lats),
		})
	}

	// 6. Live TransferLeader repeats (rotating distinct Raft leaders!) + optional AdminDrain.
	if len(cfg.Nodes) < 2 {
		if cfg.IncludeDrain {
			return res, errors.New("L1 -live-include-drain requires at least 2 nodes in -live-nodes")
		}
		res.Passed = true
		return res, nil
	}

	partID := discoveredPartID
	primIdx, err := findPrimaryHTTPIndex(ctx, httpCli, cfg.Nodes)
	if err != nil {
		return res, fmt.Errorf("find primary before transfer: %w", err)
	}
	// Pre-align Raft leadership onto nodeIDs[primIdx] via an un-timed warm-up RPC
	// so every timed repeat is guaranteed to transfer leadership to a distinct voter,
	// even if the cluster booted with a different node holding Raft leadership.
	var alignResp node.AdminTransferLeaderResponse
	if err := m1PostJSON(ctx, httpCli, strings.TrimRight(cfg.Nodes[primIdx], "/")+"/admin/transfer-leader", node.AdminTransferLeaderRequest{
		PartitionID:  partID,
		TargetNodeID: nodeIDs[primIdx],
	}, &alignResp); err != nil {
		return res, fmt.Errorf("pre-align Raft leader -> node %d: %w", nodeIDs[primIdx], err)
	}
	if !alignResp.OK || alignResp.LeaderID != nodeIDs[primIdx] {
		return res, fmt.Errorf("pre-align Raft leader -> node %d unexpected response: %+v", nodeIDs[primIdx], alignResp)
	}
	curRaftLeaderID := alignResp.LeaderID
	targetCursor := primIdx
	time.Sleep(50 * time.Millisecond)
	for rep := 0; rep < cfg.TransferRepeats; rep++ {
		// Advance to a strictly distinct nodeID so every repeat executes a real
		// cross-host Raft leadership transfer rather than an idempotent no-op.
		targetCursor = (targetCursor + 1) % len(cfg.Nodes)
		if nodeIDs[targetCursor] == curRaftLeaderID {
			targetCursor = (targetCursor + 1) % len(cfg.Nodes)
		}
		targetNodeID := nodeIDs[targetCursor]
		t0 := time.Now()
		var tlResp node.AdminTransferLeaderResponse
		if err := m1PostJSON(ctx, httpCli, strings.TrimRight(cfg.Nodes[primIdx], "/")+"/admin/transfer-leader", node.AdminTransferLeaderRequest{
			PartitionID:  partID,
			TargetNodeID: targetNodeID,
		}, &tlResp); err != nil {
			return res, fmt.Errorf("TransferLeader #%d -> node %d: %w", rep, targetNodeID, err)
		}
		if !tlResp.OK || tlResp.LeaderID != targetNodeID {
			return res, fmt.Errorf("TransferLeader #%d -> node %d unexpected response: %+v", rep, targetNodeID, tlResp)
		}
		curRaftLeaderID = tlResp.LeaderID
		res.TransferLeaderMs = append(res.TransferLeaderMs, float64(time.Since(t0).Microseconds())/1000.0)
		time.Sleep(50 * time.Millisecond)
	}
	sorted := append([]float64(nil), res.TransferLeaderMs...)
	sort.Float64s(sorted)
	res.TransferLeaderMedMs = sorted[len(sorted)/2]

	if cfg.IncludeDrain {
		curIdx, err := findPrimaryHTTPIndex(ctx, httpCli, cfg.Nodes)
		if err != nil {
			return res, fmt.Errorf("find primary before drain: %w", err)
		}
		nextIdx := (curIdx + 1) % len(cfg.Nodes)
		targetNodeID := nodeIDs[nextIdx]
		nextURL := strings.TrimRight(cfg.Nodes[nextIdx], "/")
		t0 := time.Now()
		var drainResp node.AdminDrainResponse
		if err := m1PostJSON(ctx, httpCli, strings.TrimRight(cfg.Nodes[curIdx], "/")+"/admin/drain", node.AdminDrainRequest{
			TargetNodeID:   targetNodeID,
			TargetNodeAddr: nextURL,
			LeaderHint:     nextURL,
		}, &drainResp); err != nil || !drainResp.OK || drainResp.RemainingPrimaries != 0 {
			return res, fmt.Errorf("AdminDrain -> node %d (%s): err=%v resp=%+v", targetNodeID, nextURL, err, drainResp)
		}
		res.AdminDrainMs = float64(time.Since(t0).Microseconds()) / 1000.0
		res.AdminDrainVerified = true

		// Verify the requested drain successor actually holds primary role before
		// issuing and recording the post-failover durable write.
		newIdx, err := findPrimaryHTTPIndex(ctx, httpCli, cfg.Nodes)
		if err != nil {
			return res, fmt.Errorf("find primary after drain: %w", err)
		}
		if newIdx != nextIdx {
			return res, fmt.Errorf("post-drain primary is node index %d (%s), want drained successor index %d (%s)", newIdx, cfg.Nodes[newIdx], nextIdx, nextURL)
		}
		pfReq, rerr := http.NewRequestWithContext(ctx, http.MethodPut, strings.TrimRight(cfg.Nodes[newIdx], "/")+"/kv/live/post-failover", strings.NewReader("ok"))
		if rerr != nil {
			return res, fmt.Errorf("build post-failover write: %w", rerr)
		}
		resp, err := httpCli.Do(pfReq)
		if err != nil {
			return res, fmt.Errorf("post-failover write: %w", err)
		}
		_, _ = io.Copy(io.Discard, resp.Body)
		_ = resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			return res, fmt.Errorf("post-failover write status=%d", resp.StatusCode)
		}
		res.PostFailoverWritePass = true
	}

	res.Passed = true
	return res, nil
}

func runLive3HostL2(ctx context.Context, cfg Live3HostConfig, httpCli *http.Client) (*Live3HostL2Res, error) {
	base := strings.TrimRight(strings.TrimSpace(cfg.QueryOnlyURL), "/")
	if base == "" {
		return nil, errors.New("L2 requires -live-query-only-url")
	}
	res := &Live3HostL2Res{}

	planReq := node.QueryPlanHTTPRequest{
		StartKey:   "row/",
		EndKey:     "row/~",
		ReadTS:     cfg.QueryReadTS,
		GroupBy:    []string{"category"},
		Aggregates: []node.QueryAggregateWire{{Op: "sum", Field: "amount", Alias: "total"}, {Op: "count", Alias: "cnt"}},
		OrderBy:    []node.QueryOrderByWire{{Field: "category"}},
	}

	// Cold plan call.
	t0 := time.Now()
	var coldPlanOut node.QueryPlanHTTPResponse
	if err := m1PostJSON(ctx, httpCli, base+"/v1/query/plan", planReq, &coldPlanOut); err != nil {
		return res, fmt.Errorf("cold POST /v1/query/plan: %w", err)
	}
	res.PlanColdMs = float64(time.Since(t0).Microseconds()) / 1000.0
	res.PlanRowsReturned = len(coldPlanOut.Rows)
	seedDocs := cfg.SeedDocs
	if seedDocs <= 0 {
		seedDocs = DefaultLive3HostSeedDocs
	}
	seedCats := []string{"compute", "storage", "network"}
	wantCount := make(map[string]float64, len(seedCats))
	wantTotal := make(map[string]float64, len(seedCats))
	for i := 0; i < seedDocs; i++ {
		c := seedCats[i%len(seedCats)]
		wantCount[c]++
		wantTotal[c] += float64((i + 1) * 10)
	}
	validatePlanRows := func(rows []map[string]any) error {
		if len(rows) != 3 {
			return fmt.Errorf("L2 plan returned %d category rows, want 3", len(rows))
		}
		wantCats := []string{"compute", "network", "storage"}
		for i, want := range wantCats {
			if got, _ := rows[i]["category"].(string); got != want {
				return fmt.Errorf("L2 plan row[%d].category = %q, want %q", i, got, want)
			}
			if cnt, ok := rows[i]["cnt"].(float64); !ok || cnt != wantCount[want] {
				return fmt.Errorf("L2 plan row[%d] (%s) cnt = %v, want %.0f (seed_docs=%d)", i, want, rows[i]["cnt"], wantCount[want], seedDocs)
			}
			if tot, ok := rows[i]["total"].(float64); !ok || tot != wantTotal[want] {
				return fmt.Errorf("L2 plan row[%d] (%s) total = %v, want %.0f (seed_docs=%d)", i, want, rows[i]["total"], wantTotal[want], seedDocs)
			}
		}
		return nil
	}
	if err := validatePlanRows(coldPlanOut.Rows); err != nil {
		return res, err
	}

	// Warm plan calls (10x).
	planWarmLats := make([]time.Duration, 0, 10)
	for i := 0; i < 10; i++ {
		w0 := time.Now()
		var out node.QueryPlanHTTPResponse
		if err := m1PostJSON(ctx, httpCli, base+"/v1/query/plan", planReq, &out); err != nil {
			return res, fmt.Errorf("warm POST /v1/query/plan #%d: %w", i, err)
		}
		planWarmLats = append(planWarmLats, time.Since(w0))
		if err := validatePlanRows(out.Rows); err != nil {
			return res, fmt.Errorf("warm plan #%d: %w", i, err)
		}
	}
	res.PlanWarm = ComputeM1LatencySummary(planWarmLats)

	// Hybrid search cold + warm (10x).
	hybReq := node.QueryHybridHTTPRequest{
		StartKey:     "row/",
		EndKey:       "row/~",
		ReadTS:       cfg.QueryReadTS,
		QueryText:    "quantum consensus storage",
		TextField:    "text",
		QueryVector:  []float32{1.0, 0.0, 0.0},
		VectorField:  "vector",
		VectorMetric: "cosine",
		TopK:         3,
	}
	type queryOnlyPresenceStats struct {
		OLTPPrimaryRPCs *uint64 `json:"oltp_primary_rpcs"`
		WALBytesWritten *uint64 `json:"wal_bytes_written"`
		RaftVotes       *uint64 `json:"raft_votes"`
	}
	type queryHybridPresenceResponse struct {
		Hits  []node.QueryHybridHitWire `json:"hits"`
		Stats *queryOnlyPresenceStats   `json:"stats"`
	}
	validateHybrid := func(out *queryHybridPresenceResponse) error {
		if len(out.Hits) != 3 || out.Hits[0].ID != "row/000" {
			return fmt.Errorf("L2 hybrid hits=%d top1=%+v, want 3 hits with top1=row/000", len(out.Hits), out.Hits)
		}
		dec, derr := base64.StdEncoding.DecodeString(out.Hits[0].IDB64)
		if derr != nil || string(dec) != "row/000" {
			return fmt.Errorf("L2 hybrid top1 id_b64=%q decoded=%q err=%v, want row/000", out.Hits[0].IDB64, string(dec), derr)
		}
		if out.Stats == nil || out.Stats.OLTPPrimaryRPCs == nil || out.Stats.WALBytesWritten == nil || out.Stats.RaftVotes == nil {
			return fmt.Errorf("L2 hybrid response omitted required isolation stats counters: %+v", out.Stats)
		}
		if *out.Stats.OLTPPrimaryRPCs != 0 || *out.Stats.WALBytesWritten != 0 || *out.Stats.RaftVotes != 0 {
			return fmt.Errorf("L2 non-zero OLTP/WAL/Raft counters: oltp=%d wal=%d raft=%d", *out.Stats.OLTPPrimaryRPCs, *out.Stats.WALBytesWritten, *out.Stats.RaftVotes)
		}
		return nil
	}
	t0 = time.Now()
	var coldHybOut queryHybridPresenceResponse
	if err := m1PostJSON(ctx, httpCli, base+"/v1/query/hybrid", hybReq, &coldHybOut); err != nil {
		return res, fmt.Errorf("cold POST /v1/query/hybrid: %w", err)
	}
	res.HybridColdMs = float64(time.Since(t0).Microseconds()) / 1000.0
	if err := validateHybrid(&coldHybOut); err != nil {
		return res, err
	}
	res.HybridTop1ID = coldHybOut.Hits[0].ID
	res.HybridTop1IDB64OK = true

	hybWarmLats := make([]time.Duration, 0, 10)
	var lastStats queryOnlyPresenceStats
	for i := 0; i < 10; i++ {
		w0 := time.Now()
		var out queryHybridPresenceResponse
		if err := m1PostJSON(ctx, httpCli, base+"/v1/query/hybrid", hybReq, &out); err != nil {
			return res, fmt.Errorf("warm POST /v1/query/hybrid #%d: %w", i, err)
		}
		hybWarmLats = append(hybWarmLats, time.Since(w0))
		if err := validateHybrid(&out); err != nil {
			return res, fmt.Errorf("warm hybrid #%d: %w", i, err)
		}
		lastStats = *out.Stats
	}
	res.HybridWarm = ComputeM1LatencySummary(hybWarmLats)
	res.OLTPPrimaryRPCs = *lastStats.OLTPPrimaryRPCs
	res.WALBytesWritten = *lastStats.WALBytesWritten
	res.RaftVotes = *lastStats.RaftVotes

	// Verify write rejection (409 Conflict).
	wReq, rerr := http.NewRequestWithContext(ctx, http.MethodPost, base+"/v1/kv/write", strings.NewReader(`{"partition_id":"p0","key":"k","value":"v"}`))
	if rerr != nil {
		return res, fmt.Errorf("build L2 write check: %w", rerr)
	}
	wReq.Header.Set("Content-Type", "application/json")
	wResp, err := httpCli.Do(wReq)
	if err != nil {
		return res, fmt.Errorf("L2 write rejection check: %w", err)
	}
	_, _ = io.Copy(io.Discard, wResp.Body)
	_ = wResp.Body.Close()
	res.WriteRejected409 = wResp.StatusCode == http.StatusConflict
	if !res.WriteRejected409 {
		return res, fmt.Errorf("L2 write endpoint status = %d, want 409 Conflict", wResp.StatusCode)
	}

	res.Passed = true
	return res, nil
}

func listObjstoreDataBlobs(ctx context.Context, endpoint, prefix string) (map[string]struct{}, error) {
	endpoint = strings.TrimSpace(endpoint)
	if endpoint == "" {
		return nil, errors.New("object-store endpoint is empty")
	}
	b := objstore.NewHTTPBackend(endpoint, &http.Client{Timeout: 10 * time.Second}, nil)
	lb, ok := any(b).(objstore.ListBackend)
	if !ok {
		return nil, errors.New("object-store backend does not implement ListBackend")
	}
	return listBackendDataBlobs(ctx, lb, prefix)
}

func listBackendDataBlobs(ctx context.Context, lb objstore.ListBackend, prefix string) (map[string]struct{}, error) {
	objPfx := path.Join(strings.Trim(strings.TrimSpace(prefix), "/"), "objects") + "/"
	keys := make(map[string]struct{})
	seenCursors := make(map[string]struct{})
	var cursor string
	for {
		pg, err := lb.List(ctx, objPfx, cursor, 0)
		if err != nil {
			return nil, fmt.Errorf("list %q (cursor=%q): %w", objPfx, cursor, err)
		}
		for _, entry := range pg.Objects {
			keys[entry.Key] = struct{}{}
		}
		if !pg.Truncated {
			return keys, nil
		}
		if pg.NextCursor == "" || pg.NextCursor == cursor {
			return nil, fmt.Errorf("incomplete object-store listing for %q: truncated page returned non-advancing cursor %q", objPfx, pg.NextCursor)
		}
		if _, dup := seenCursors[pg.NextCursor]; dup {
			return nil, fmt.Errorf("incomplete object-store listing for %q: cursor cycle %q", objPfx, pg.NextCursor)
		}
		seenCursors[pg.NextCursor] = struct{}{}
		cursor = pg.NextCursor
	}
}

func runLive3HostL3(ctx context.Context, cfg Live3HostConfig, tlsCfg *tls.Config) (*Live3HostL3Res, error) {
	pgAddr := strings.TrimSpace(cfg.ClonePGAddr)
	if pgAddr == "" {
		pgAddr = strings.TrimSpace(cfg.PGAddr)
	}
	if pgAddr == "" {
		return nil, errors.New("L3 requires -live-clone-pg-addr or -live-pg-addr")
	}
	hasCP := strings.TrimSpace(cfg.ControlPlaneBin) != ""
	hasDR := strings.TrimSpace(cfg.DRConfigPath) != ""
	if hasCP != hasDR {
		return nil, errors.New("L3: -live-controlplane-bin and -live-dr-config must either both be set or both be empty")
	}
	res := &Live3HostL3Res{}

	blobsBefore, err := listObjstoreDataBlobs(ctx, cfg.ObjStoreURL, cfg.ObjStorePrefix)
	if err != nil {
		return res, fmt.Errorf("L3 baseline zero-copy object-store listing failed: %w", err)
	}
	if len(blobsBefore) == 0 {
		return res, fmt.Errorf("L3 baseline object-store listing under prefix %q returned 0 source data blobs", cfg.ObjStorePrefix)
	}

	pgc, err := dialM1PG(ctx, pgAddr, tlsCfg)
	if err != nil {
		return res, fmt.Errorf("L3 dial pgwire %s: %w", pgAddr, err)
	}
	defer func() { _ = pgc.Close() }()

	ddl := fmt.Sprintf("CLONE DATABASE %s TO %s", cfg.CloneSourceDB, cfg.CloneTargetDB)
	if strings.TrimSpace(cfg.CloneAsOf) != "" {
		ddl += fmt.Sprintf(" AS OF SYSTEM TIME '%s'", cfg.CloneAsOf)
	}
	ddl += ";"

	t0 := time.Now()
	clRes := pgc.SimpleQuery(ctx, ddl)
	if clRes.err != nil {
		return res, fmt.Errorf("L3 %q failed: %w", ddl, clRes.err)
	}
	res.CloneLatencyMs = float64(time.Since(t0).Microseconds()) / 1000.0

	blobsAfter, err := listObjstoreDataBlobs(ctx, cfg.ObjStoreURL, cfg.ObjStorePrefix)
	if err != nil {
		return res, fmt.Errorf("L3 follow-up zero-copy object-store listing failed: %w", err)
	}
	var newBlobs int
	for k := range blobsAfter {
		if _, existed := blobsBefore[k]; !existed {
			newBlobs++
		}
	}
	res.CloneNewDataBlobs = newBlobs
	res.CloneZeroDataCopied = newBlobs == 0 && len(blobsAfter) == len(blobsBefore)
	if !res.CloneZeroDataCopied {
		return res, fmt.Errorf("L3 CLONE DATABASE changed data-blob set (before=%d after=%d new=%d; expected 0 new blobs and identical keys)", len(blobsBefore), len(blobsAfter), newBlobs)
	}

	// Duplicate target fails with SQLSTATE 42P04.
	dupRes := pgc.SimpleQuery(ctx, fmt.Sprintf("CLONE DATABASE %s TO %s;", cfg.CloneSourceDB, cfg.CloneTargetDB))
	if dupRes.err == nil || !strings.Contains(dupRes.err.Error(), "42P04") {
		return res, fmt.Errorf("L3 expected SQLSTATE 42P04 on duplicate clone, got %v", dupRes.err)
	}
	res.CloneDuplicate42P04 = true

	// Execute treedb-controlplane dr-recover -config <0600> --dry-run and cutover if configured.
	if hasCP && hasDR {
		if strings.TrimSpace(cfg.DataRoot) != "" {
			if err := os.MkdirAll(cfg.DataRoot, 0o755); err != nil {
				return res, fmt.Errorf("L3 mkdir data-dir %q: %w", cfg.DataRoot, err)
			}
		}
		res.DRZeroSecretsInArgv = true
		dryOut, err := exec.CommandContext(ctx, cfg.ControlPlaneBin, "dr-recover", "-config", cfg.DRConfigPath, "-dry-run").CombinedOutput()
		if err != nil {
			return res, fmt.Errorf("L3 dr-recover -dry-run failed: %v (%s)", err, string(dryOut))
		}
		var dryRec struct {
			RecoveredRanges int     `json:"recovered_ranges"`
			RTOMs           float64 `json:"rto_ms"`
		}
		if err := json.Unmarshal(dryOut, &dryRec); err != nil {
			return res, fmt.Errorf("L3 decode dr-recover -dry-run receipt: %w (%s)", err, string(dryOut))
		}
		if dryRec.RecoveredRanges < 1 {
			return res, fmt.Errorf("L3 dr-recover -dry-run recovered_ranges=%d, want >= 1", dryRec.RecoveredRanges)
		}
		res.DRDryRunOK = true
		res.DRDryRunRanges = dryRec.RecoveredRanges

		restoreDir, err := os.MkdirTemp(cfg.DataRoot, "live3host-dr-restore-*")
		if err != nil {
			return res, err
		}
		defer func() { _ = os.RemoveAll(restoreDir) }()

		cutOut, err := exec.CommandContext(ctx, cfg.ControlPlaneBin, "dr-recover", "-config", cfg.DRConfigPath, "-restore-dir", restoreDir, "-dry-run=false").CombinedOutput()
		if err != nil {
			return res, fmt.Errorf("L3 dr-recover cutover failed: %v (%s)", err, string(cutOut))
		}
		var cutRec struct {
			RecoveredRanges int     `json:"recovered_ranges"`
			RTOMs           float64 `json:"rto_ms"`
		}
		if err := json.Unmarshal(cutOut, &cutRec); err != nil {
			return res, fmt.Errorf("L3 decode dr-recover cutover receipt: %w (%s)", err, string(cutOut))
		}
		if cutRec.RecoveredRanges < 1 {
			return res, fmt.Errorf("L3 dr-recover cutover recovered_ranges=%d, want >= 1", cutRec.RecoveredRanges)
		}
		res.DRCutoverOK = true
		res.DRCutoverRanges = cutRec.RecoveredRanges
		res.DRCutoverRTOMs = cutRec.RTOMs
	} else {
		res.DRSkipped = true
	}

	res.Passed = true
	return res, nil
}

func runLive3HostL4(ctx context.Context, cfg Live3HostConfig, httpCli *http.Client) (*Live3HostL4Res, error) {
	if len(cfg.AsyncURLs) < 2 {
		return nil, errors.New("L4 requires at least 2 regional endpoints in -live-async-urls")
	}
	regions := make([]string, 0, len(cfg.AsyncURLs))
	for r := range cfg.AsyncURLs {
		regions = append(regions, r)
	}
	sort.Strings(regions)

	res := &Live3HostL4Res{
		Regions:           regions,
		LocalWriteLatency: make(map[string]M1LatencySummary, len(regions)),
		LocalWriteOps:     make(map[string]int, len(regions)),
	}

	// Write disjoint fields on shared keys from every region (0 WAN hops per local commit)
	// and track the highest returned sequence per region so convergence proves THIS run's writes landed.
	writesPerRegion := cfg.OpsPerProtocol
	if writesPerRegion > 50 {
		writesPerRegion = 50
	}
	maxSeqByRegion := make(map[string]uint64, len(regions))
	for _, reg := range regions {
		base := strings.TrimRight(cfg.AsyncURLs[reg], "/")
		lats := make([]time.Duration, 0, writesPerRegion)
		for i := 0; i < writesPerRegion; i++ {
			t0 := time.Now()
			var out node.AsyncCRDTWriteResponse
			err := m1PostJSON(ctx, httpCli, base+"/v1/async-crdt/write", node.AsyncCRDTWriteRequest{
				Key: fmt.Sprintf("profile/%03d", i),
				Fields: map[string]json.RawMessage{
					"field_" + reg: json.RawMessage(fmt.Sprintf("%q", fmt.Sprintf("%s-v%d", reg, i))),
				},
			}, &out)
			if err != nil {
				return res, fmt.Errorf("L4 write region=%s i=%d: %w", reg, i, err)
			}
			if out.Region != reg {
				return res, fmt.Errorf("L4 write region=%s i=%d returned mismatched receipt region %q", reg, i, out.Region)
			}
			if out.Seq == 0 || out.Seq <= maxSeqByRegion[reg] {
				return res, fmt.Errorf("L4 write region=%s i=%d returned non-advancing receipt seq=%d (prev=%d)", reg, i, out.Seq, maxSeqByRegion[reg])
			}
			maxSeqByRegion[reg] = out.Seq
			lats = append(lats, time.Since(t0))
		}
		res.LocalWriteLatency[reg] = ComputeM1LatencySummary(lats)
		res.LocalWriteOps[reg] = len(lats)
	}

	// Poll /v1/async-crdt/stats + /v1/async-crdt/merkle under one deadline-bound
	// context until EVERY expected peer has acknowledged maxSeqByRegion[reg] AND
	// non-empty Merkle roots match across ALL regions.
	convStart := time.Now()
	convCtx, convCancel := context.WithTimeout(ctx, 15*time.Second)
	defer convCancel()
	for convCtx.Err() == nil {
		allConverged := true
		roots := make([]string, 0, len(regions))
		var echoSum, errSum uint64
		for _, reg := range regions {
			base := strings.TrimRight(cfg.AsyncURLs[reg], "/")
			sResp, err := liveHTTPGet(convCtx, httpCli, base+"/v1/async-crdt/stats")
			if err != nil {
				allConverged = false
				break
			}
			var st node.AsyncCRDTStatsResponse
			decErr := json.NewDecoder(sResp.Body).Decode(&st)
			_ = sResp.Body.Close()
			if sResp.StatusCode != http.StatusOK || decErr != nil {
				allConverged = false
				break
			}
			echoSum += st.EchoesSuppressedTotal
			errSum += st.RepairErrorsTotal
			if len(st.Peers) < len(regions)-1 {
				allConverged = false
				break
			}
			wantSeq := maxSeqByRegion[reg]
			for _, otherReg := range regions {
				if otherReg == reg {
					continue
				}
				p, ok := st.Peers[otherReg]
				if !ok || p.PendingMutations > 0 || p.LastAckedSeq < wantSeq {
					allConverged = false
				}
			}

			var mResp node.AsyncCRDTMerkleResponse
			if err := m1PostJSON(convCtx, httpCli, base+"/v1/async-crdt/merkle", node.AsyncCRDTMerkleRequest{Op: "digest"}, &mResp); err != nil || mResp.Digest == nil || strings.TrimSpace(mResp.Digest.Root) == "" {
				allConverged = false
				break
			}
			roots = append(roots, mResp.Digest.Root)
		}
		if convCtx.Err() != nil {
			break
		}
		if allConverged && len(roots) == len(regions) {
			rootsMatch := true
			for i := 1; i < len(roots); i++ {
				if roots[i] != roots[0] {
					rootsMatch = false
				}
			}
			if rootsMatch && convCtx.Err() == nil {
				res.ConvergenceMs = float64(time.Since(convStart).Microseconds()) / 1000.0
				res.MerkleRootsMatch = true
				res.EchoesSuppressedSum = echoSum
				res.RepairErrorsSum = errSum
				res.Passed = true
				return res, nil
			}
		}
		select {
		case <-convCtx.Done():
		case <-time.After(50 * time.Millisecond):
		}
	}
	if ctx.Err() != nil {
		return res, fmt.Errorf("L4 convergence cancelled: %w", ctx.Err())
	}
	return res, errors.New("L4 timed out waiting for cross-region async CRDT convergence")
}

// WriteJSON persists rep as indented JSON.
func (rep *Live3HostReport) WriteJSON(path string) error {
	raw, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(raw, '\n'), 0o644)
}

// RenderMarkdown renders a concise Markdown summary of rep.
func (rep *Live3HostReport) RenderMarkdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Live 3-Host Verification Summary (%s)\n\n", rep.GeneratedAt)
	fmt.Fprintf(&b, "- **Passed:** `%v`\n", rep.Passed)
	if rep.ObjStoreLabel != "" {
		fmt.Fprintf(&b, "- **Object Store:** %s\n", rep.ObjStoreLabel)
	}
	if rep.R2Status != "" {
		fmt.Fprintf(&b, "- **Cloudflare R2 Status:** %s\n", rep.R2Status)
	}
	if rep.L1 != nil {
		fmt.Fprintf(&b, "\n## Cell L1 (HA, Locality/Clock, Multi-Protocol, Failover)\n")
		for _, p := range rep.L1.Protocols {
			fmt.Fprintf(&b, "- `%s`: %d ops, `%.1f ops/s`, p50=`%.2f ms`, p99=`%.2f ms`\n",
				p.Protocol, p.Ops, p.OpsPerS, p.Latency.P50MS, p.Latency.P99MS)
		}
		if len(rep.L1.TransferLeaderMs) > 0 {
			fmt.Fprintf(&b, "- `TransferLeader` median: `%.2f ms` (%v)\n", rep.L1.TransferLeaderMedMs, rep.L1.TransferLeaderMs)
		}
		if rep.L1.AdminDrainVerified {
			fmt.Fprintf(&b, "- `AdminDrain`: `%.2f ms`\n", rep.L1.AdminDrainMs)
		}
	}
	if rep.L2 != nil {
		fmt.Fprintf(&b, "\n## Cell L2 (Standalone -role=query-only)\n")
		fmt.Fprintf(&b, "- `/v1/query/plan`: cold=`%.2f ms`, warm p50=`%.2f ms` / p99=`%.2f ms`, rows=`%d`\n",
			rep.L2.PlanColdMs, rep.L2.PlanWarm.P50MS, rep.L2.PlanWarm.P99MS, rep.L2.PlanRowsReturned)
		fmt.Fprintf(&b, "- `/v1/query/hybrid`: cold=`%.2f ms`, warm p50=`%.2f ms` / p99=`%.2f ms`, top1=`%s`, `id_b64`=`%v`\n",
			rep.L2.HybridColdMs, rep.L2.HybridWarm.P50MS, rep.L2.HybridWarm.P99MS, rep.L2.HybridTop1ID, rep.L2.HybridTop1IDB64OK)
		fmt.Fprintf(&b, "- Isolation: `oltp_primary_rpcs=%d`, `wal_bytes_written=%d`, `raft_votes=%d`, `write_409=%v`\n",
			rep.L2.OLTPPrimaryRPCs, rep.L2.WALBytesWritten, rep.L2.RaftVotes, rep.L2.WriteRejected409)
	}
	if rep.L3 != nil {
		fmt.Fprintf(&b, "\n## Cell L3 (SQL CLONE DATABASE + dr-recover -config 0600)\n")
		fmt.Fprintf(&b, "- `CLONE DATABASE`: `%.2f ms`, dup_42P04=`%v`, zero_data_copied=`%v`\n",
			rep.L3.CloneLatencyMs, rep.L3.CloneDuplicate42P04, rep.L3.CloneZeroDataCopied)
		fmt.Fprintf(&b, "- `dr-recover`: dry_run=`%v` (%d ranges), cutover=`%v` (%d ranges, `%.2f ms` RTO)\n",
			rep.L3.DRDryRunOK, rep.L3.DRDryRunRanges, rep.L3.DRCutoverOK, rep.L3.DRCutoverRanges, rep.L3.DRCutoverRTOMs)
	}
	if rep.L4 != nil {
		fmt.Fprintf(&b, "\n## Cell L4 (Standalone Async Active-Active CRDTs)\n")
		for _, r := range rep.L4.Regions {
			lat := rep.L4.LocalWriteLatency[r]
			fmt.Fprintf(&b, "- `%s`: %d local writes, p50=`%.3f ms`, p99=`%.3f ms`\n", r, rep.L4.LocalWriteOps[r], lat.P50MS, lat.P99MS)
		}
		fmt.Fprintf(&b, "- Convergence: `%.2f ms`, merkle_roots_match=`%v`, echoes=`%d`, repair_errors=`%d`\n",
			rep.L4.ConvergenceMs, rep.L4.MerkleRootsMatch, rep.L4.EchoesSuppressedSum, rep.L4.RepairErrorsSum)
	}
	if len(rep.Errors) > 0 {
		fmt.Fprintf(&b, "\n## Errors\n")
		for _, e := range rep.Errors {
			fmt.Fprintf(&b, "- %s\n", e)
		}
	}
	return b.String()
}

// WriteMarkdown writes RenderMarkdown() to path.
func (rep *Live3HostReport) WriteMarkdown(path string) error {
	return os.WriteFile(path, []byte(rep.RenderMarkdown()), 0o644)
}
