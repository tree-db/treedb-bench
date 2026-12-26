// Command treedb-cluster-bench executes the reusable clusterbench consensus,
// multi-tenant density, failover, snapshot catch-up, Jepsen nemesis +
// Porcupine linearizability, and M1 HA & multi-protocol benchmark suites.
package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"net/http"
	netpprof "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"
	"treedb.dev/objstore"

	"github.com/tree-db/treedb-bench/clusterbench"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/all"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) > 0 {
		switch args[0] {
		case "serve-jepsen":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runServeJepsen(ctx, args[1:], nil)
		case "serve-m1-node":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runServeM1Node(ctx, args[1:])
		case "serve-m1-mtls-sink":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runServeM1MTLSSink(ctx, args[1:])
		case "gen-m1-pki":
			return runGenM1PKI(args[1:])
		case "serve-m2-node":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runServeM2Node(ctx, args[1:])
		case "serve-m2-s3":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runServeM2S3(ctx, args[1:])
		case "run-m4-queryonly-worker":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runM4QueryOnlyWorker(ctx, args[1:])
		case "seed-live-objstore":
			ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
			defer stop()
			return runSeedLiveObjStore(ctx, args[1:])
		}
	}

	fs := flag.NewFlagSet("treedb-cluster-bench", flag.ContinueOnError)
	var (
		suiteFlag          = fs.String("suite", "default", "Benchmark suite: default (B1..B6) | m1 (M1-G1..M1-G4) | m2 (M2-G1..M2-G4) | m3 (M3-G1..M3-G4 two-speed auto-balancer & S3/R2 cold-tiering) | m4 (M4-G1..M4-G5 distributed OLTP 1-RTT, qty=1 flash-sale & Elle, SI vs SSI, zero-copy CLONE DATABASE, query-only OLAP) | m5 (M5-G1..M5-G5 3-region WAN REGIONAL BY ROW, GLOBAL <1ms local reads, 2+2+1 zero-TreeDB witness & Elle, WAN mux isolation, <10s RPO=0 S3/R2 DR cutover) | m6 (M6-G1..M6-G3 opt-in async active-active CRDT/Field-LWW local same-key commit, inbound merge throughput, 1,000-seed convergence & Range Merkle heal) | live3host (L1..L4 live multi-host standalone binary verification & scorecard)")
		driversFlag        = fs.String("drivers", "all", "Comma-separated driver names (etcd-multiraft, safekeeper, s3cas, treedb-cluster-hot, treedb-cluster-cold, treedb-cluster-selfhosted) or 'all'")
		cellsFlag          = fs.String("cells", "", "Comma-separated benchmark cells (default: B1..B6 for default; M1-G1..M1-G4 for m1; M2-G1..M2-G4 for m2; M3-G1..M3-G4 for m3; M4-G1..M4-G5 for m4; M5-G1..M5-G5 for m5; M6-G1..M6-G3 for m6)")
		scaleFlag          = fs.String("scale", "smoke", "Benchmark scale: smoke | medium | full")
		partitions         = fs.Int("partitions", 0, "Override partition count for applicable cells (0 = scale default)")
		duration           = fs.Duration("duration", 0, "Override measurement duration for applicable cells (0 = scale default)")
		rtt                = fs.Duration("rtt", 0, "Simulated cross-AZ round-trip link delay (0 = cell default, 1.5ms for B2)")
		jitter             = fs.Duration("jitter", 0, "Simulated round-trip link jitter (0 = cell default)")
		fsync              = fs.Bool("fsync", true, "Enable real fsync durability on WAL commits")
		s3Latency          = fs.Duration("s3-latency", 0, "Override S3Sim PUT latency for B3 (0 = sweep 4ms S3 Express and 40ms S3 Standard)")
		s3GetLatency       = fs.Duration("s3-get-latency", 0, "Override S3Sim GET latency for B3 (0 = s3-latency/2)")
		dataRoot           = fs.String("data-dir", "", "Optional root directory for benchmark data (default: temp dir cleaned up automatically)")
		outJSON            = fs.String("out-json", "", "Write structured JSON scorecard report to this path")
		outMD              = fs.String("out-md", "", "Write Markdown scorecard report to this path")
		cpuProfile         = fs.String("cpuprofile", "", "Write CPU pprof profile to this path")
		memProfile         = fs.String("memprofile", "", "Write heap memory pprof profile to this path")
		pprofDir           = fs.String("pprof-dir", "", "Directory to write CPU, alloc_space, alloc_objects, mutex, and block pprof profiles")
		jepsenEDN          = fs.String("jepsen-edn", "", "Write Jepsen-conformant EDN history path or directory (auto-scoped per driver/cell)")
		jepsenViz          = fs.String("jepsen-viz", "", "Write Porcupine HTML timeline visualization path or directory (auto-scoped per driver/cell)")
		jepsenSeed         = fs.Int64("jepsen-seed", 42, "Deterministic PRNG seed for Jepsen nemesis schedules")
		listDrivers        = fs.Bool("list-drivers", false, "Print registered drivers and exit")
		m1Concurrency      = fs.Int("m1-concurrency", 0, "Override worker concurrency for -suite m1 (0 = scale default)")
		m1Repeats          = fs.Int("m1-repeats", 1, "Number of repeated runs for median aggregation in -suite m1")
		m1RemoteHTTP       = fs.String("m1-remote-http", "", "Comma-separated 3-node HTTP(S) base URLs for remote -suite m1")
		m1RemoteNative     = fs.String("m1-remote-native", "", "Comma-separated 3-node nativewire TCP addresses for remote -suite m1")
		m1RemotePG         = fs.String("m1-remote-pg", "", "Comma-separated 3-node pgwire TCP addresses for remote -suite m1")
		m1RemoteMongo      = fs.String("m1-remote-mongo", "", "Comma-separated 3-node mongo_gateway TCP addresses for remote -suite m1")
		m1RemotePprof      = fs.String("m1-remote-pprof", "", "Comma-separated 3-node pprof/stats HTTP base URLs for remote -suite m1")
		m1ControlNative    = fs.String("m1-control-native", "", "1-node bare control nativewire address for remote M1-G4")
		m1ControlPG        = fs.String("m1-control-pg", "", "1-node bare control pgwire address for remote M1-G4")
		m1ControlMongo     = fs.String("m1-control-mongo", "", "1-node bare control mongo_gateway address for remote M1-G4")
		m1ControlPprof     = fs.String("m1-control-pprof", "", "1-node bare control pprof/stats HTTP base URL for remote M1-G4")
		m1MTLSPlainSink    = fs.String("m1-mtls-plain-sink", "", "Remote plaintext TCPTransport sink address for cross-host M1-G3")
		m1MTLSTLSSink      = fs.String("m1-mtls-tls-sink", "", "Remote mTLS 1.3 TCPTransport sink address for cross-host M1-G3")
		m1MTLSListen       = fs.String("m1-mtls-listen", "", "Local TCPTransport listen address for cross-host M1-G3 echo")
		m1TLSCA            = fs.String("m1-tls-ca", "", "CA PEM file for mTLS remote -suite m1")
		m1TLSCert          = fs.String("m1-tls-cert", "", "Client cert PEM file for mTLS remote -suite m1")
		m1TLSKey           = fs.String("m1-tls-key", "", "Client key PEM file for mTLS remote -suite m1")
		m1Partition        = fs.String("m1-partition", "m1-bench", "Partition ID on remote cluster for -suite m1")
		m1IncludeDrain     = fs.Bool("m1-include-drain", false, "Also execute POST /admin/drain primary handoff during remote M1-G1")
		m2Concurrency      = fs.Int("m2-concurrency", 0, "Override worker concurrency for -suite m2 (0 = scale default)")
		m2Repeats          = fs.Int("m2-repeats", 1, "Number of repeated runs for median aggregation in -suite m2")
		m2SplitBytes       = fs.Int64("m2-split-bytes", 0, "Override M2-G1 pre-split range dataset size in bytes (0 = scale default)")
		m2DensityRanges    = fs.Int("m2-density-ranges", 0, "Override M2-G2 mounted range count on SharedDB (0 = scale default)")
		m2ScaleRanges      = fs.Int("m2-scale-ranges", 0, "Override M2-G3 sharded range count across 3 nodes (0 = scale default)")
		m2SeedBytes        = fs.Int64("m2-seed-bytes", 0, "Override M2-G4 seeding dataset size in bytes (0 = scale default)")
		m2RemoteHTTP       = fs.String("m2-remote-http", "", "Comma-separated 3-host HTTP KV base URLs for remote M2-G3")
		m2UnshardedHTTP    = fs.String("m2-unsharded-http", "", "Single-primary unsharded baseline HTTP URL for remote M2-G3")
		m2RemotePprof      = fs.String("m2-remote-pprof", "", "Comma-separated 3-host pprof/stats HTTP base URLs for remote M2-G3")
		m2SeedLeaderHTTP   = fs.String("m2-seed-leader", "", "Leader HTTP base URL for remote M2-G4")
		m2SeedFollowerHTTP = fs.String("m2-seed-follower", "", "Caught-up follower HTTP base URL for remote M2-G4")
		m2SeedJoinerHTTP   = fs.String("m2-seed-joiner", "", "Joining replica HTTP base URL for remote M2-G4")
		m2S3URL            = fs.String("m2-s3-url", "", "S3/R2 HTTP base URL for remote M2-G4")
		m3Concurrency      = fs.Int("m3-concurrency", 0, "Override worker concurrency for -suite m3 (0 = scale default)")
		m3Repeats          = fs.Int("m3-repeats", 1, "Number of repeated runs for median aggregation in -suite m3")
		m3FastCadence      = fs.Duration("m3-fast-cadence", 0, "Override Fast Lease Loop cadence in -suite m3 (0 = 10s default)")
		m3SlowCadence      = fs.Duration("m3-slow-cadence", 0, "Override Slow Replica Loop cadence in -suite m3 (0 = 60s default)")
		m3HotspotRanges    = fs.Int("m3-hotspot-ranges", 0, "Override M3-G1 range count (0 = scale default)")
		m3ScaleOutRanges   = fs.Int("m3-scaleout-ranges", 0, "Override M3-G2 RF=3 range count (0 = scale default)")
		m3TieringRanges    = fs.Int("m3-tiering-ranges", 0, "Override M3-G3/G4 range count (0 = scale default)")
		m3ReclaimBytes     = fs.Int64("m3-reclaim-bytes", 0, "Override M3-G4 NVMe dataset size in bytes (0 = scale default, 4GiB for full)")
		m3SoakCycles       = fs.Int("m3-soak-cycles", 0, "Override M3-G2 steady-state soak cycles (0 = scale default)")
		m4Concurrency      = fs.Int("m4-concurrency", 0, "Override worker concurrency for -suite m4 (0 = scale default)")
		m4Repeats          = fs.Int("m4-repeats", 1, "Number of repeated runs for median aggregation in -suite m4")
		m4InjectedRTT      = fs.Duration("m4-injected-rtt", 0, "Override injected inter-shard consensus RTT for M4-G1 (0 = scale default, 40ms for medium/full)")
		m4FlashTxns        = fs.Int("m4-flash-txns", 0, "Override M4-G2 contended cross-shard qty=1 flash-sale txn count (0 = scale default, 100000 for full)")
		m4ElleTxns         = fs.Int("m4-elle-txns", 0, "Override M4-G2 Jepsen Elle txn count (0 = scale default)")
		m4ElleEDN          = fs.String("m4-elle-edn", "", "Write M4-G2 Jepsen Elle EDN history to this path")
		m4CloneBytes       = fs.Int64("m4-clone-bytes", 0, "Override M4-G4 source dataset size in bytes (0 = scale default, 4GiB for full)")
		m4CloneRanges      = fs.Int("m4-clone-ranges", 0, "Override M4-G4 range count for zero-copy CLONE DATABASE (0 = scale default)")
		m4Seed             = fs.Int64("m4-seed", 42, "Deterministic PRNG seed for -suite m4")
		m4QueryOnlySubproc = fs.Bool("m4-queryonly-subprocess", true, "Run M4-G5 stateless --role=query-only worker in a separate OS subprocess (recommended for heap/GC isolation)")
		m5Concurrency      = fs.Int("m5-concurrency", 0, "Override worker concurrency for -suite m5 (0 = scale default)")
		m5Repeats          = fs.Int("m5-repeats", 1, "Number of repeated runs for median aggregation in -suite m5")
		m5RTTUSEU          = fs.Duration("m5-rtt-us-eu", 0, "Emulated us-east <-> eu-central WAN RTT for -suite m5 (0 = 80ms default)")
		m5RTTUSAP          = fs.Duration("m5-rtt-us-ap", 0, "Emulated us-east <-> ap-northeast WAN RTT for -suite m5 (0 = 150ms default)")
		m5RTTEUAP          = fs.Duration("m5-rtt-eu-ap", 0, "Emulated eu-central <-> ap-northeast WAN RTT for -suite m5 (0 = 170ms default)")
		m5RegionalWrites   = fs.Int("m5-regional-writes", 0, "Override M5-G1 local active-active writes per region (0 = scale default)")
		m5GlobalReads      = fs.Int("m5-global-reads", 0, "Override M5-G2 GLOBAL local learner reads per region (0 = scale default)")
		m5ElleTxns         = fs.Int("m5-elle-txns", 0, "Override M5-G3 3-region Jepsen Elle txn count (0 = scale default)")
		m5ElleEDN          = fs.String("m5-elle-edn", "", "Write M5-G3 Jepsen Elle EDN history to this path or directory")
		m5WANBulkBytes     = fs.Int64("m5-wan-bulk-bytes", 0, "Override M5-G4 ClassBulk snapshot flood bytes (0 = scale default, 256MiB for full)")
		m5WANLinkBps       = fs.Int64("m5-wan-link-bps", 0, "Override M5-G4 shared WAN pipe bandwidth in bytes/sec (0 = scale default)")
		m5WANMaxBulkBps    = fs.Int64("m5-wan-max-bulk-bps", 0, "Override M5-G4 BulkPacer cap in bytes/sec (0 = scale default)")
		m5DRRanges         = fs.Int("m5-dr-ranges", 0, "Override M5-G5 DR range count (0 = scale default, 64 for full, max 999)")
		m5Seed             = fs.Int64("m5-seed", 42, "Deterministic PRNG seed for -suite m5")
		m6Concurrency      = fs.Int("m6-concurrency", 0, "Override per-region writer concurrency for -suite m6 (0 = scale default)")
		m6Repeats          = fs.Int("m6-repeats", 1, "Number of repeated runs for median aggregation in -suite m6")
		m6WANRTT           = fs.Duration("m6-wan-rtt", 0, "Emulated inter-region WAN RTT for -suite m6 (0 = 150ms default)")
		m6SameKeyWrites    = fs.Int("m6-same-key-writes", 0, "Override M6-G1 same-key local writes per region (0 = scale default)")
		m6InboundMutations = fs.Int("m6-inbound-mutations", 0, "Override M6-G2 inbound CRDT mutations (0 = scale default, 250000 for full)")
		m6InboundBatchSize = fs.Int("m6-inbound-batch-size", 0, "Override M6-G2 inbound ReplicationBatch size (0 = scale default, 512 for full)")
		m6ConvergenceSeeds = fs.Int("m6-convergence-seeds", 0, "Override M6-G3 deterministic split-brain seed count (0 = scale default, 1000 for full)")
		m6MerkleKeys       = fs.Int("m6-merkle-keys", 0, "Override M6-G3 Range Merkle keyspace size (0 = scale default, 250000 for full)")
		m6MerkleDiverged   = fs.Int("m6-merkle-diverged", 0, "Override M6-G3 heavy partition diverged mutations (0 = scale default, 100000 for full)")
		m6Seed             = fs.Int64("m6-seed", 42, "Deterministic PRNG seed for -suite m6")
		liveNodes          = fs.String("live-nodes", "", "Comma-separated live node HTTP(S) base URLs for -suite live3host Cell L1")
		livePartition      = fs.String("live-partition", "", "Partition ID on live cluster for Cell L1 TransferLeader (auto-discovered if empty)")
		livePGAddr         = fs.String("live-pg-addr", "", "Live pgwire host:port for -suite live3host Cell L1 (and fallback for Cell L3)")
		liveClonePGAddr    = fs.String("live-clone-pg-addr", "", "Optional dedicated live pgwire host:port for -suite live3host Cell L3 CLONE DATABASE")
		liveMongoAddr      = fs.String("live-mongo-addr", "", "Live mongo_gateway host:port for -suite live3host Cell L1")
		liveNativeAddr     = fs.String("live-native-addr", "", "Live nativewire host:port for -suite live3host Cell L1")
		liveQueryOnlyURL   = fs.String("live-query-only-url", "", "Live standalone -role=query-only HTTP(S) base URL for Cell L2")
		liveAsyncURLs      = fs.String("live-async-urls", "", "Comma-separated region=url mappings for Cell L4 (e.g. us-east=http://...,eu-west=http://...)")
		liveObjStoreURL    = fs.String("live-objstore-url", "", "Live object store HTTP(S) endpoint for provenance reporting")
		liveObjStorePrefix = fs.String("live-objstore-prefix", "live3host", "Object-store prefix for -suite live3host")
		liveObjStoreLabel  = fs.String("live-objstore-label", "", "Human-readable object-store provenance label for scorecard")
		liveR2Status       = fs.String("live-r2-status", "", "Explicit R2 status or typed INFRASTRUCTURE_UNAVAILABLE reason")
		liveTLSCA          = fs.String("live-tls-ca", "", "CA PEM file for mTLS live3host clients")
		liveTLSCert        = fs.String("live-tls-cert", "", "Client cert PEM file for mTLS live3host clients")
		liveTLSKey         = fs.String("live-tls-key", "", "Client key PEM file for mTLS live3host clients")
		liveDRConfig       = fs.String("live-dr-config", "", "Path to 0600 dr.json config for Cell L3 dr-recover")
		liveControlPlane   = fs.String("live-controlplane-bin", "", "Path to compiled treedb-controlplane binary for Cell L3 dr-recover")
		liveCloneSource    = fs.String("live-clone-source", "prod", "Source database name for Cell L3 CLONE DATABASE")
		liveCloneTarget    = fs.String("live-clone-target", "", "Target database name for Cell L3 CLONE DATABASE (auto-generated if empty)")
		liveCloneAsOf      = fs.String("live-clone-asof", "", "Optional RFC3339 AS OF SYSTEM TIME for Cell L3 CLONE DATABASE")
		liveReadTSWall     = fs.Int64("live-read-ts-wall", 0, "Optional HLC wall_time for Cell L2 read_ts (0 = latest)")
		liveSeedDocs       = fs.Int("live-seed-docs", clusterbench.DefaultLive3HostSeedDocs, "Number of seeded analytical docs expected by Cell L2 exact aggregate verification")
		liveOps            = fs.Int("live-ops", 100, "Operations per wire protocol in Cell L1 (and capped to 50/region in L4)")
		liveTransferReps   = fs.Int("live-transfer-repeats", 3, "Number of live TransferLeader repeats in Cell L1")
		liveIncludeDrain   = fs.Bool("live-include-drain", false, "Also verify live POST /admin/drain primary handoff in Cell L1")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}

	if *listDrivers {
		for _, name := range clusterbench.ListDrivers() {
			drv, err := clusterbench.NewDriver(name)
			if err == nil {
				if u, ok := drv.(interface{ UnavailableReason() string }); ok && u.UnavailableReason() != "" {
					fmt.Printf("%s [unavailable: %s]\n", name, u.UnavailableReason())
					continue
				}
			}
			fmt.Println(name)
		}
		return 0
	}

	scale, err := parseScale(*scaleFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	suite := strings.ToLower(strings.TrimSpace(*suiteFlag))
	if (suite == "m1" || suite == "m2" || suite == "m3" || suite == "m4" || suite == "m5" || suite == "m6" || suite == "live3host") && (strings.TrimSpace(*cpuProfile) != "" || strings.TrimSpace(*memProfile) != "") {
		fmt.Fprintf(os.Stderr, "error: -cpuprofile and -memprofile are not supported with -suite=%s; use -pprof-dir instead to coordinate CPU/alloc/mutex/block profiling\n", suite)
		return 2
	}
	if suite == "m1" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "M1-G1,M1-G2,M1-G3,M1-G4"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one M1 cell (M1-G1..M1-G4)\n")
			return 2
		}
		var remote *clusterbench.M1RemoteCluster
		if *m1RemoteHTTP != "" || *m1RemoteNative != "" || *m1RemotePG != "" || *m1RemoteMongo != "" || *m1RemotePprof != "" ||
			*m1ControlNative != "" || *m1ControlPG != "" || *m1ControlMongo != "" || *m1ControlPprof != "" ||
			*m1MTLSPlainSink != "" || *m1MTLSTLSSink != "" || *m1MTLSListen != "" ||
			*m1TLSCA != "" || *m1TLSCert != "" || *m1TLSKey != "" || *m1IncludeDrain {
			httpList, _ := splitCSV(*m1RemoteHTTP)
			natList, _ := splitCSV(*m1RemoteNative)
			pgList, _ := splitCSV(*m1RemotePG)
			mgList, _ := splitCSV(*m1RemoteMongo)
			ppList, _ := splitCSV(*m1RemotePprof)
			remote = &clusterbench.M1RemoteCluster{
				HTTPAddrs:         httpList,
				NativeAddrs:       natList,
				PGAddrs:           pgList,
				MongoAddrs:        mgList,
				PprofAddrs:        ppList,
				ControlNativeAddr: strings.TrimSpace(*m1ControlNative),
				ControlPGAddr:     strings.TrimSpace(*m1ControlPG),
				ControlMongoAddr:  strings.TrimSpace(*m1ControlMongo),
				ControlPprofAddr:  strings.TrimSpace(*m1ControlPprof),
				MTLSPlainSinkAddr: strings.TrimSpace(*m1MTLSPlainSink),
				MTLSTLSSinkAddr:   strings.TrimSpace(*m1MTLSTLSSink),
				MTLSListenAddr:    strings.TrimSpace(*m1MTLSListen),
				TLSCAFile:         strings.TrimSpace(*m1TLSCA),
				TLSCertFile:       strings.TrimSpace(*m1TLSCert),
				TLSKeyFile:        strings.TrimSpace(*m1TLSKey),
				PartitionID:       strings.TrimSpace(*m1Partition),
				IncludeAdminDrain: *m1IncludeDrain,
			}
		}

		report, err := clusterbench.RunM1Suite(ctx, clusterbench.M1Config{
			Cells:       cells,
			Scale:       scale,
			Concurrency: *m1Concurrency,
			Duration:    *duration,
			FSync:       *fsync,
			DataRoot:    *dataRoot,
			PprofDir:    *pprofDir,
			Repeats:     *m1Repeats,
			Remote:      remote,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench m1 suite error: %v\n", err)
			if report != nil {
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite == "m2" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "M2-G1,M2-G2,M2-G3,M2-G4"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one M2 cell (M2-G1..M2-G4)\n")
			return 2
		}
		var remote *clusterbench.M2RemoteCluster
		if *m2RemoteHTTP != "" || *m2UnshardedHTTP != "" || *m2RemotePprof != "" ||
			*m2SeedLeaderHTTP != "" || *m2SeedFollowerHTTP != "" || *m2SeedJoinerHTTP != "" || *m2S3URL != "" {
			httpList, _ := splitCSV(*m2RemoteHTTP)
			ppList, _ := splitCSV(*m2RemotePprof)
			remote = &clusterbench.M2RemoteCluster{
				RangeHTTPAddrs:       httpList,
				UnshardedHTTPAddr:    strings.TrimSpace(*m2UnshardedHTTP),
				PprofAddrs:           ppList,
				SeedLeaderHTTPAddr:   strings.TrimSpace(*m2SeedLeaderHTTP),
				SeedFollowerHTTPAddr: strings.TrimSpace(*m2SeedFollowerHTTP),
				SeedJoinerHTTPAddr:   strings.TrimSpace(*m2SeedJoinerHTTP),
				S3URL:                strings.TrimSpace(*m2S3URL),
			}
		}
		report, err := clusterbench.RunM2Suite(ctx, clusterbench.M2Config{
			Cells:             cells,
			Scale:             scale,
			Concurrency:       *m2Concurrency,
			Duration:          *duration,
			FSync:             *fsync,
			DataRoot:          *dataRoot,
			PprofDir:          *pprofDir,
			Repeats:           *m2Repeats,
			SplitDatasetBytes: *m2SplitBytes,
			DensityRanges:     *m2DensityRanges,
			ScaleRanges:       *m2ScaleRanges,
			SeedDatasetBytes:  *m2SeedBytes,
			Remote:            remote,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench m2 suite error: %v\n", err)
			if report != nil {
				if *outJSON != "" {
					if werr := report.WriteJSON(*outJSON); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, werr)
					}
				}
				if *outMD != "" {
					if werr := report.WriteMarkdown(*outMD); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, werr)
					}
				}
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite == "m3" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "M3-G1,M3-G2,M3-G3,M3-G4"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one M3 cell (M3-G1..M3-G4)\n")
			return 2
		}
		report, err := clusterbench.RunM3Suite(ctx, clusterbench.M3Config{
			Cells:               cells,
			Scale:               scale,
			Concurrency:         *m3Concurrency,
			Duration:            *duration,
			FSync:               *fsync,
			DataRoot:            *dataRoot,
			PprofDir:            *pprofDir,
			Repeats:             *m3Repeats,
			FastLoopCadence:     *m3FastCadence,
			SlowLoopCadence:     *m3SlowCadence,
			HotspotRanges:       *m3HotspotRanges,
			ScaleOutRanges:      *m3ScaleOutRanges,
			TieringRanges:       *m3TieringRanges,
			ReclaimDatasetBytes: *m3ReclaimBytes,
			SoakCycles:          *m3SoakCycles,
			S3PutLatency:        *s3Latency,
			S3GetLatency:        *s3GetLatency,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench m3 suite error: %v\n", err)
			if report != nil {
				if *outJSON != "" {
					if werr := report.WriteJSON(*outJSON); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, werr)
					}
				}
				if *outMD != "" {
					if werr := report.WriteMarkdown(*outMD); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, werr)
					}
				}
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite == "m4" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "M4-G1,M4-G2,M4-G3,M4-G4,M4-G5"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one M4 cell (M4-G1..M4-G5)\n")
			return 2
		}
		elleEDNPath := strings.TrimSpace(*m4ElleEDN)
		if elleEDNPath == "" {
			elleEDNPath = strings.TrimSpace(*jepsenEDN)
		}
		elleEDNPath = clusterbench.ResolveM4ElleEDNPath(elleEDNPath)
		qoBin := ""
		if *m4QueryOnlySubproc {
			if exe, eerr := os.Executable(); eerr == nil {
				qoBin = exe
			}
		}
		report, err := clusterbench.RunM4Suite(ctx, clusterbench.M4Config{
			Cells:              cells,
			Scale:              scale,
			Concurrency:        *m4Concurrency,
			Duration:           *duration,
			FSync:              *fsync,
			DataRoot:           *dataRoot,
			PprofDir:           *pprofDir,
			Repeats:            *m4Repeats,
			InjectedRTT:        *m4InjectedRTT,
			FlashSaleTxns:      *m4FlashTxns,
			ElleTxns:           *m4ElleTxns,
			ElleEDNPath:        elleEDNPath,
			CloneDatasetBytes:  *m4CloneBytes,
			CloneRanges:        *m4CloneRanges,
			S3PutLatency:       *s3Latency,
			S3GetLatency:       *s3GetLatency,
			Seed:               *m4Seed,
			QueryOnlyWorkerBin: qoBin,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench m4 suite error: %v\n", err)
			if report != nil {
				if *outJSON != "" {
					if werr := report.WriteJSON(*outJSON); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, werr)
					}
				}
				if *outMD != "" {
					if werr := report.WriteMarkdown(*outMD); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, werr)
					}
				}
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite == "m5" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "M5-G1,M5-G2,M5-G3,M5-G4,M5-G5"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one M5 cell (M5-G1..M5-G5)\n")
			return 2
		}
		elleEDNPath := strings.TrimSpace(*m5ElleEDN)
		if elleEDNPath == "" {
			elleEDNPath = strings.TrimSpace(*jepsenEDN)
		}
		elleEDNPath = clusterbench.ResolveM5ElleEDNPath(elleEDNPath)
		report, err := clusterbench.RunM5Suite(ctx, clusterbench.M5Config{
			Cells:                   cells,
			Scale:                   scale,
			Concurrency:             *m5Concurrency,
			Duration:                *duration,
			FSync:                   *fsync,
			DataRoot:                *dataRoot,
			PprofDir:                *pprofDir,
			Repeats:                 *m5Repeats,
			RTTUSEastEUCentral:      *m5RTTUSEU,
			RTTUSEastAPNortheast:    *m5RTTUSAP,
			RTTEUCentralAPNortheast: *m5RTTEUAP,
			RegionalWritesPerRegion: *m5RegionalWrites,
			GlobalReadsPerRegion:    *m5GlobalReads,
			ElleTxns:                *m5ElleTxns,
			ElleEDNPath:             elleEDNPath,
			WANBulkFloodBytes:       *m5WANBulkBytes,
			WANLinkBandwidthBps:     *m5WANLinkBps,
			WANMaxBulkBps:           *m5WANMaxBulkBps,
			DRRanges:                *m5DRRanges,
			S3PutLatency:            *s3Latency,
			S3GetLatency:            *s3GetLatency,
			Seed:                    *m5Seed,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench m5 suite error: %v\n", err)
			if report != nil {
				if *outJSON != "" {
					if werr := report.WriteJSON(*outJSON); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, werr)
					}
				}
				if *outMD != "" {
					if werr := report.WriteMarkdown(*outMD); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, werr)
					}
				}
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite == "m6" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "M6-G1,M6-G2,M6-G3"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one M6 cell (M6-G1..M6-G3)\n")
			return 2
		}
		report, err := clusterbench.RunM6Suite(ctx, clusterbench.M6Config{
			Cells:                  cells,
			Scale:                  scale,
			Concurrency:            *m6Concurrency,
			Duration:               *duration,
			FSync:                  *fsync,
			DataRoot:               *dataRoot,
			PprofDir:               *pprofDir,
			Repeats:                *m6Repeats,
			WANRTT:                 *m6WANRTT,
			SameKeyWritesPerRegion: *m6SameKeyWrites,
			InboundMutations:       *m6InboundMutations,
			InboundBatchSize:       *m6InboundBatchSize,
			ConvergenceSeeds:       *m6ConvergenceSeeds,
			MerkleKeys:             *m6MerkleKeys,
			MerkleDivergedOps:      *m6MerkleDiverged,
			Seed:                   *m6Seed,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench m6 suite error: %v\n", err)
			if report != nil {
				if *outJSON != "" {
					if werr := report.WriteJSON(*outJSON); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, werr)
					}
				}
				if *outMD != "" {
					if werr := report.WriteMarkdown(*outMD); werr != nil {
						fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, werr)
					}
				}
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite == "live3host" {
		rawCells := strings.TrimSpace(*cellsFlag)
		if rawCells == "" {
			rawCells = "L1,L2,L3,L4"
		}
		cells, err := splitCSV(rawCells)
		if err != nil || len(cells) == 0 {
			fmt.Fprintf(os.Stderr, "error: -cells must specify at least one live3host cell (L1..L4)\n")
			return 2
		}
		var nodes []string
		if strings.TrimSpace(*liveNodes) != "" {
			nodes, err = splitCSV(*liveNodes)
			if err != nil {
				fmt.Fprintf(os.Stderr, "error parsing -live-nodes: %v\n", err)
				return 2
			}
		}
		asyncURLs, err := parseRegionURLMap(*liveAsyncURLs)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error parsing -live-async-urls: %v\n", err)
			return 2
		}
		var readTS *hlc.Timestamp
		if *liveReadTSWall > 0 {
			readTS = &hlc.Timestamp{WallTime: *liveReadTSWall, Logical: 1}
		}
		report, err := clusterbench.RunLive3HostSuite(ctx, clusterbench.Live3HostConfig{
			Cells:           cells,
			Nodes:           nodes,
			PartitionID:     strings.TrimSpace(*livePartition),
			PGAddr:          strings.TrimSpace(*livePGAddr),
			ClonePGAddr:     strings.TrimSpace(*liveClonePGAddr),
			MongoAddr:       strings.TrimSpace(*liveMongoAddr),
			NativeAddr:      strings.TrimSpace(*liveNativeAddr),
			QueryOnlyURL:    strings.TrimSpace(*liveQueryOnlyURL),
			AsyncURLs:       asyncURLs,
			ObjStoreURL:     strings.TrimSpace(*liveObjStoreURL),
			ObjStorePrefix:  strings.TrimSpace(*liveObjStorePrefix),
			ObjStoreLabel:   strings.TrimSpace(*liveObjStoreLabel),
			R2Status:        strings.TrimSpace(*liveR2Status),
			TLSCA:           strings.TrimSpace(*liveTLSCA),
			TLSCert:         strings.TrimSpace(*liveTLSCert),
			TLSKey:          strings.TrimSpace(*liveTLSKey),
			DRConfigPath:    strings.TrimSpace(*liveDRConfig),
			ControlPlaneBin: strings.TrimSpace(*liveControlPlane),
			CloneSourceDB:   strings.TrimSpace(*liveCloneSource),
			CloneTargetDB:   strings.TrimSpace(*liveCloneTarget),
			CloneAsOf:       strings.TrimSpace(*liveCloneAsOf),
			QueryReadTS:     readTS,
			SeedDocs:        *liveSeedDocs,
			OpsPerProtocol:  *liveOps,
			TransferRepeats: *liveTransferReps,
			IncludeDrain:    *liveIncludeDrain,
			DataRoot:        *dataRoot,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "clusterbench live3host suite error: %v\n", err)
			if report != nil {
				if *outJSON != "" {
					_ = report.WriteJSON(*outJSON)
				}
				if *outMD != "" {
					_ = report.WriteMarkdown(*outMD)
				}
				fmt.Print(report.RenderMarkdown())
			}
			return 1
		}
		if *outJSON != "" {
			if err := report.WriteJSON(*outJSON); err != nil {
				fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
				return 1
			}
		}
		if *outMD != "" {
			if err := report.WriteMarkdown(*outMD); err != nil {
				fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
				return 1
			}
		}
		fmt.Print(report.RenderMarkdown())
		if !report.Passed {
			return 1
		}
		return 0
	}
	if suite != "" && suite != "default" {
		fmt.Fprintf(os.Stderr, "error: invalid -suite %q (expected default, m1, m2, m3, m4, m5, m6, or live3host)\n", *suiteFlag)
		return 2
	}

	if *cpuProfile != "" {
		f, err := os.Create(*cpuProfile)
		if err != nil {
			fmt.Fprintf(os.Stderr, "error creating cpuprofile %q: %v\n", *cpuProfile, err)
			return 1
		}
		if err := pprof.StartCPUProfile(f); err != nil {
			_ = f.Close()
			fmt.Fprintf(os.Stderr, "error starting cpuprofile: %v\n", err)
			return 1
		}
		defer func() {
			pprof.StopCPUProfile()
			_ = f.Close()
		}()
	}

	if *memProfile != "" {
		defer func() {
			runtime.GC()
			f, err := os.Create(*memProfile)
			if err != nil {
				fmt.Fprintf(os.Stderr, "error creating memprofile %q: %v\n", *memProfile, err)
				return
			}
			_ = pprof.WriteHeapProfile(f)
			_ = f.Close()
		}()
	}

	drivers, err := resolveDrivers(*driversFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}
	rawCells := strings.TrimSpace(*cellsFlag)
	if rawCells == "" {
		rawCells = "B1,B2,B3,B4,B5,B6"
	}
	cells, err := splitCSV(rawCells)
	if err != nil || len(cells) == 0 {
		fmt.Fprintf(os.Stderr, "error: -cells must specify at least one cell (B1..B6)\n")
		return 2
	}

	report, err := clusterbench.RunSuite(ctx, clusterbench.SuiteConfig{
		Drivers:            drivers,
		Cells:              cells,
		Scale:              scale,
		PartitionsOverride: *partitions,
		DurationOverride:   *duration,
		LinkDelay:          *rtt,
		LinkJitter:         *jitter,
		FSync:              *fsync,
		S3PutLatency:       *s3Latency,
		S3GetLatency:       *s3GetLatency,
		DataRoot:           *dataRoot,
		JepsenEDNPath:      *jepsenEDN,
		JepsenVizPath:      *jepsenViz,
		JepsenSeed:         *jepsenSeed,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "clusterbench suite error: %v\n", err)
		return 1
	}

	if *outJSON != "" {
		if err := report.WriteJSON(*outJSON); err != nil {
			fmt.Fprintf(os.Stderr, "error writing JSON report %q: %v\n", *outJSON, err)
			return 1
		}
	}
	if *outMD != "" {
		if err := report.WriteMarkdown(*outMD); err != nil {
			fmt.Fprintf(os.Stderr, "error writing Markdown report %q: %v\n", *outMD, err)
			return 1
		}
	}

	fmt.Print(report.RenderMarkdown())
	if !report.Passed {
		return 1
	}
	return 0
}

func runServeM1Node(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("serve-m1-node", flag.ContinueOnError)
	var (
		nodeID           = fs.Uint64("node-id", 1, "Raft node ID (>= 1)")
		partition        = fs.String("partition", "m1-bench", "Partition ID")
		roleFlag         = fs.String("role", "primary", "Initial role: primary | follower")
		dataDir          = fs.String("data-dir", "", "Local data directory")
		httpAddr         = fs.String("http-addr", "0.0.0.0:18080", "HTTP/JSON KV & admin listen address")
		raftAddr         = fs.String("raft-addr", "0.0.0.0:17400", "Raft TCP listen address")
		peersFlag        = fs.String("peers", "", "Comma-separated Raft peers id=host:port,...")
		peerHTTPFlag     = fs.String("peer-http-addrs", "", "Comma-separated peer HTTP URLs id=http(s)://host:port,...")
		nativeAddr       = fs.String("native-addr", "", "NativeWire TCP listen address")
		pgAddr           = fs.String("pg-addr", "", "PGWire TCP listen address")
		mongoAddr        = fs.String("mongo-addr", "", "MongoDB wire TCP listen address")
		pprofAddr        = fs.String("pprof-addr", "0.0.0.0:16060", "HTTP listen address for /debug/pprof and /debug/m1/stats")
		disableWALSync   = fs.Bool("disable-wal-sync", false, "Disable WAL fsync")
		pollInterval     = fs.Duration("poll-interval", 5*time.Millisecond, "Follower tail poll interval")
		tickInterval     = fs.Duration("tick-interval", 10*time.Millisecond, "Raft tick interval")
		electionTick     = fs.Int("election-tick", 10, "Raft election tick")
		heartbeatTick    = fs.Int("heartbeat-tick", 1, "Raft heartbeat tick")
		tlsCert          = fs.String("tls-cert", "", "TLS cert PEM")
		tlsKey           = fs.String("tls-key", "", "TLS key PEM")
		tlsCA            = fs.String("tls-ca", "", "TLS CA PEM")
		tlsRequireClient = fs.Bool("tls-require-client-cert", false, "Require mTLS client cert")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *dataDir == "" {
		tmp, err := os.MkdirTemp("", "m1-node-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve-m1-node: %v\n", err)
			return 1
		}
		*dataDir = tmp
		defer func() { _ = os.RemoveAll(tmp) }()
	}
	role, err := node.ParseRole(*roleFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m1-node: %v\n", err)
		return 2
	}
	peers, err := parseUintMap(*peersFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m1-node -peers: %v\n", err)
		return 2
	}
	peerHTTP, err := parseUintMap(*peerHTTPFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m1-node -peer-http-addrs: %v\n", err)
		return 2
	}

	runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1)

	nd, err := node.NewNode(ctx, node.NodeConfig{
		Mode:               node.ModeSelfHosted,
		NodeID:             *nodeID,
		OwnerID:            fmt.Sprintf("node-%d", *nodeID),
		PartitionID:        *partition,
		Epoch:              1,
		Role:               role,
		DataDir:            *dataDir,
		HTTPAddr:           *httpAddr,
		RaftAddr:           *raftAddr,
		DisableP2PSnapshot: true,
		Peers:              peers,
		PeerHTTPAddrs:      peerHTTP,
		NativeAddr:         *nativeAddr,
		PGAddr:             *pgAddr,
		MongoAddr:          *mongoAddr,
		PollInterval:       *pollInterval,
		TickInterval:       *tickInterval,
		ElectionTick:       *electionTick,
		HeartbeatTick:      *heartbeatTick,
		DisableWALSync:     *disableWALSync,
		TLS: node.TLSConfig{
			CertFile:          *tlsCert,
			KeyFile:           *tlsKey,
			CAFile:            *tlsCA,
			RequireClientCert: *tlsRequireClient,
		},
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m1-node NewNode: %v\n", err)
		return 1
	}
	defer func() {
		cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = nd.Close(cctx)
	}()

	var pprofSrv *http.Server
	if strings.TrimSpace(*pprofAddr) != "" {
		mux := http.NewServeMux()
		mux.HandleFunc("/debug/pprof/", netpprof.Index)
		mux.HandleFunc("/debug/pprof/cmdline", netpprof.Cmdline)
		mux.HandleFunc("/debug/pprof/profile", netpprof.Profile)
		mux.HandleFunc("/debug/pprof/symbol", netpprof.Symbol)
		mux.HandleFunc("/debug/pprof/trace", netpprof.Trace)
		mux.HandleFunc("/debug/m1/stats", func(w http.ResponseWriter, _ *http.Request) {
			var ms runtime.MemStats
			runtime.ReadMemStats(&ms)
			var tel clusterbench.ClusterTelemetry
			clusterbench.CollectProcessTelemetry(&tel)
			host := nd.Host()
			var safeTS int64
			var appIdx, appEpoch uint64
			var roleStr, hint string
			if host != nil {
				safeTS = host.SafeTimeUnixNano()
				appIdx = host.AppliedIndex()
				appEpoch = host.AppliedEpoch()
				roleStr = string(host.Role())
				hint, _ = host.LeaderHint()
			}
			st := clusterbench.M1NodeStats{
				NodeID:           *nodeID,
				PartitionID:      *partition,
				Role:             roleStr,
				LeaderHint:       hint,
				SafeTimeUnixNano: safeTS,
				AppliedIndex:     appIdx,
				AppliedEpoch:     appEpoch,
				RSSBytes:         tel.RSSBytes,
				HeapAllocBytes:   ms.HeapAlloc,
				TotalAllocBytes:  ms.TotalAlloc,
				Mallocs:          ms.Mallocs,
				Goroutines:       runtime.NumGoroutine(),
				NativeAddr:       nd.NativeAddr(),
				PGAddr:           nd.PGAddr(),
				MongoAddr:        nd.MongoAddr(),
				HTTPURL:          nd.HTTPURL(),
				RaftAddr:         nd.RaftAddr(),
			}
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(st)
		})
		pprofSrv = &http.Server{Addr: *pprofAddr, Handler: mux}
		ln, err := net.Listen("tcp", *pprofAddr)
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve-m1-node listen pprof %s: %v\n", *pprofAddr, err)
			return 1
		}
		go func() { _ = pprofSrv.Serve(ln) }()
		defer func() {
			sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
			defer cancel()
			_ = pprofSrv.Shutdown(sctx)
		}()
	}

	fmt.Printf("READY node=%d http=%s raft=%s native=%s pg=%s mongo=%s pprof=%s\n",
		*nodeID, nd.HTTPURL(), nd.RaftAddr(), nd.NativeAddr(), nd.PGAddr(), nd.MongoAddr(), *pprofAddr)
	<-ctx.Done()
	return 0
}

func runServeM1MTLSSink(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("serve-m1-mtls-sink", flag.ContinueOnError)
	var (
		listenAddr = fs.String("listen", "0.0.0.0:19402", "TCPTransport listen address")
		replyAddr  = fs.String("reply-addr", "", "Peer node-1 TCPTransport address to echo MsgAppResp back to")
		tlsCert    = fs.String("tls-cert", "", "TLS cert PEM (enables mTLS 1.3 when set)")
		tlsKey     = fs.String("tls-key", "", "TLS key PEM")
		tlsCA      = fs.String("tls-ca", "", "TLS CA PEM")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*replyAddr) == "" {
		fmt.Fprintf(os.Stderr, "serve-m1-mtls-sink: -reply-addr is required\n")
		return 2
	}

	var hsCount atomic.Int64
	cfg := tcp.TCPConfig{ListenAddr: *listenAddr}
	if *tlsCert != "" {
		bundle, err := tlsconfig.NewDynamicCertBundle(tlsconfig.Config{
			CertFile:            *tlsCert,
			KeyFile:             *tlsKey,
			CAFile:              *tlsCA,
			RequireClientCert:   true,
			ReloadCheckInterval: -1,
		})
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve-m1-mtls-sink bundle: %v\n", err)
			return 1
		}
		defer func() { _ = bundle.Close() }()
		srvTLS := bundle.ServerTLSConfig(tlsconfig.ServerOptions{
			AllowedClientRoles: []tlsconfig.Role{tlsconfig.RoleNode},
		})
		orig := srvTLS.GetConfigForClient
		srvTLS.GetConfigForClient = func(h *tls.ClientHelloInfo) (*tls.Config, error) {
			hsCount.Add(1)
			return orig(h)
		}
		cfg.TLSConfig = srvTLS
		cfg.PeerAuthorizer = tcp.RolePeerAuthorizer(tlsconfig.RoleNode)
		cfg.GetClientTLSConfig = func(addr string) (*tls.Config, error) {
			return bundle.ClientTLSConfigForAddr(addr, tlsconfig.ClientOptions{
				AllowedServerRoles: []tlsconfig.Role{tlsconfig.RoleNode},
			})
		}
	}

	tr, err := tcp.NewTCPTransport(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m1-mtls-sink NewTCPTransport: %v\n", err)
		return 1
	}
	defer func() { _ = tr.Close() }()
	tr.AddPeer(1, *replyAddr)
	scoped := tr.ScopedTransport("m1-g3")
	ackMsg := &raftpb.Message{
		Type:  raftpb.MsgAppResp.Enum(),
		From:  proto.Uint64(2),
		To:    proto.Uint64(1),
		Term:  proto.Uint64(1),
		Index: proto.Uint64(1),
	}
	scoped.Register(2, func(mctx context.Context, _ *raftpb.Message) error {
		return scoped.Send(mctx, ackMsg)
	})

	fmt.Printf("READY mtls-sink listen=%s reply=%s mtls=%v\n", tr.Addr(), *replyAddr, *tlsCert != "")
	<-ctx.Done()
	fmt.Printf("STOPPED handshakes=%d\n", hsCount.Load())
	return 0
}

func runGenM1PKI(args []string) int {
	fs := flag.NewFlagSet("gen-m1-pki", flag.ContinueOnError)
	var (
		outDir = fs.String("out-dir", "", "Output directory for ca.pem and node/client certs")
		ipsStr = fs.String("ips", "127.0.0.1,192.168.0.111,192.168.0.171,192.168.0.185", "Comma-separated IP SANs")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*outDir) == "" {
		fmt.Fprintf(os.Stderr, "gen-m1-pki: -out-dir is required\n")
		return 2
	}
	if err := os.MkdirAll(*outDir, 0o700); err != nil {
		fmt.Fprintf(os.Stderr, "gen-m1-pki mkdir: %v\n", err)
		return 1
	}
	var ips []net.IP
	rawIPs, _ := splitCSV(*ipsStr)
	for _, s := range rawIPs {
		ip := net.ParseIP(s)
		if ip == nil {
			fmt.Fprintf(os.Stderr, "gen-m1-pki: invalid IP address in -ips: %q\n", s)
			return 2
		}
		ips = append(ips, ip)
	}
	pki, err := clusterbench.NewM1TestPKI()
	if err != nil {
		fmt.Fprintf(os.Stderr, "gen-m1-pki: %v\n", err)
		return 1
	}
	caPath := filepath.Join(*outDir, "ca.pem")
	if err := os.WriteFile(caPath, pki.CAPEM, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "gen-m1-pki write ca: %v\n", err)
		return 1
	}
	if err := os.Chmod(caPath, 0o600); err != nil {
		fmt.Fprintf(os.Stderr, "gen-m1-pki chmod ca: %v\n", err)
		return 1
	}
	for _, id := range []string{"node-1", "node-2", "node-3", "client"} {
		cPEM, kPEM, err := pki.Issue(tlsconfig.RoleNode, id, ips)
		if err != nil {
			fmt.Fprintf(os.Stderr, "gen-m1-pki issue %s: %v\n", id, err)
			return 1
		}
		certPath := filepath.Join(*outDir, id+".crt")
		keyPath := filepath.Join(*outDir, id+".key")
		if err := os.WriteFile(certPath, cPEM, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "gen-m1-pki write %s.crt: %v\n", id, err)
			return 1
		}
		if err := os.Chmod(certPath, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "gen-m1-pki chmod %s.crt: %v\n", id, err)
			return 1
		}
		if err := os.WriteFile(keyPath, kPEM, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "gen-m1-pki write %s.key: %v\n", id, err)
			return 1
		}
		if err := os.Chmod(keyPath, 0o600); err != nil {
			fmt.Fprintf(os.Stderr, "gen-m1-pki chmod %s.key: %v\n", id, err)
			return 1
		}
	}
	fmt.Printf("PKI written to %s\n", *outDir)
	return 0
}

func parseUintMap(raw string) (map[uint64]string, error) {
	out := make(map[uint64]string)
	if strings.TrimSpace(raw) == "" {
		return out, nil
	}
	parts, _ := splitCSV(raw)
	for _, p := range parts {
		k, v, ok := strings.Cut(p, "=")
		if !ok {
			return nil, fmt.Errorf("invalid map entry %q (want id=val)", p)
		}
		id, err := strconv.ParseUint(strings.TrimSpace(k), 10, 64)
		if err != nil || id == 0 {
			return nil, fmt.Errorf("invalid node id %q", k)
		}
		out[id] = strings.TrimSpace(v)
	}
	return out, nil
}

func resolveDrivers(raw string) ([]string, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" || strings.EqualFold(trimmed, "all") {
		all := clusterbench.ListDrivers()
		if len(all) == 0 {
			return nil, fmt.Errorf("no drivers registered")
		}
		// Skip drivers that report ErrDriverUnavailable on probe when selecting "all".
		usable := make([]string, 0, len(all))
		for _, name := range all {
			drv, err := clusterbench.NewDriver(name)
			if err != nil {
				continue
			}
			if u, ok := drv.(interface{ UnavailableReason() string }); ok && u.UnavailableReason() != "" {
				continue
			}
			usable = append(usable, name)
		}
		return usable, nil
	}
	return splitCSV(trimmed)
}

func splitCSV(raw string) ([]string, error) {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p != "" {
			out = append(out, p)
		}
	}
	return out, nil
}

func parseScale(raw string) (clusterbench.Scale, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "smoke":
		return clusterbench.ScaleSmoke, nil
	case "medium":
		return clusterbench.ScaleMedium, nil
	case "full":
		return clusterbench.ScaleFull, nil
	default:
		return "", fmt.Errorf("invalid -scale %q (expected smoke, medium, or full)", raw)
	}
}

func runServeM2Node(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("serve-m2-node", flag.ContinueOnError)
	var (
		nodeID         = fs.Uint64("node-id", 1, "Raft node ID (>= 1)")
		hostLabel      = fs.String("host-label", "", "Human-readable host label")
		mode           = fs.String("mode", "sharded", "Node mode: sharded | seed-leader | seed-follower | seed-joiner")
		rangesCount    = fs.Int("ranges", 24, "Number of contiguous 3-voter sharded ranges (for -mode=sharded)")
		dataDir        = fs.String("data-dir", "", "Local data directory")
		httpAddr       = fs.String("http-addr", "0.0.0.0:24080", "HTTP KV, admin, stats, and pprof listen address")
		raftAddr       = fs.String("raft-addr", "0.0.0.0:24400", "Raft TCP listen address")
		streamAddr     = fs.String("stream-addr", "0.0.0.0:24500", "P2P range stream TCP listen address")
		peersFlag      = fs.String("peers", "", "Comma-separated Raft peers id=host:port,...")
		peerStreamFlag = fs.String("peer-streams", "", "Comma-separated peer P2P stream addrs id=host:port,...")
		disableWALSync = fs.Bool("disable-wal-sync", false, "Disable GroupWALStore fsync")
		engineWorkers  = fs.Int("engine-workers", 8, "Safekeeper Engine worker count")
		tickInterval   = fs.Duration("tick-interval", 25*time.Millisecond, "Raft tick interval")
		electionTick   = fs.Int("election-tick", 20, "Raft election tick")
		heartbeatTick  = fs.Int("heartbeat-tick", 1, "Raft heartbeat tick")
		pollInterval   = fs.Duration("poll-interval", 10*time.Millisecond, "Follower tail poll interval")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if *dataDir == "" {
		tmp, err := os.MkdirTemp("", "m2-node-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve-m2-node: %v\n", err)
			return 1
		}
		*dataDir = tmp
		defer func() { _ = os.RemoveAll(tmp) }()
	}
	peers, err := parseUintMap(*peersFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m2-node -peers: %v\n", err)
		return 2
	}
	peerStreams, err := parseUintMap(*peerStreamFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m2-node -peer-streams: %v\n", err)
		return 2
	}

	runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1)

	rm, err := node.NewRangeManager(ctx, node.RangeManagerConfig{
		NodeID:           *nodeID,
		OwnerID:          fmt.Sprintf("m2-node-%d", *nodeID),
		DataDir:          *dataDir,
		RaftAddr:         *raftAddr,
		P2PStreamAddr:    *streamAddr,
		Peers:            peers,
		PeerStreamAddrs:  peerStreams,
		EngineWorkers:    *engineWorkers,
		TickInterval:     *tickInterval,
		ElectionTick:     *electionTick,
		HeartbeatTick:    *heartbeatTick,
		PollInterval:     *pollInterval,
		WALOptions:       safekeeper.DiskWALOptions{DisableSync: *disableWALSync},
		ApplyFuncFactory: clusterbench.M2KVApplyFuncFactory,
		CanBatchApply:    clusterbench.M2CanBatchKV,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m2-node NewRangeManager: %v\n", err)
		return 1
	}
	defer func() { _ = rm.Close() }()

	// nodeCtx & bgWG ensure all background TransferLeadership goroutines exit
	// cleanly BEFORE rm.Close() and os.RemoveAll(tmp) execute.
	nodeCtx, nodeCancel := context.WithCancel(ctx)
	var bgWG sync.WaitGroup
	defer func() {
		nodeCancel()
		bgWG.Wait()
	}()

	sharedHTTPCli := &http.Client{
		Timeout: 60 * time.Second,
		Transport: &http.Transport{
			MaxIdleConns:        128,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     60 * time.Second,
		},
	}
	defer sharedHTTPCli.CloseIdleConnections()

	var (
		primaryIDs       []uint64
		unshardedRangeID uint64
		seedDesc         = rangedir.RangeDescriptor{
			RangeID:           1,
			StartKey:          []byte("s/"),
			EndKey:            []byte("z/"),
			RangeEpoch:        1,
			ConsensusEpoch:    1,
			Voters:            []uint64{1, 2, 3},
			LeaseholderNodeID: 1,
		}
	)

	switch strings.ToLower(strings.TrimSpace(*mode)) {
	case "sharded":
		// Mount unsharded baseline range 9001 ([u/, v/), primary on node 1) +
		// N contiguous sharded ranges [a/..r/N) with N/3 primaries per host.
		unshardedRangeID = 9001
		uDesc := rangedir.RangeDescriptor{
			RangeID:           rangedir.RangeID(unshardedRangeID),
			StartKey:          []byte("u/"),
			EndKey:            []byte("v/"),
			RangeEpoch:        1,
			ConsensusEpoch:    1,
			Voters:            []uint64{1, 2, 3},
			LeaseholderNodeID: 1,
		}
		var mountWG sync.WaitGroup
		errCh := make(chan error, *rangesCount+1)
		mountOne := func(desc rangedir.RangeDescriptor, role virtuallog.Role) {
			mountWG.Add(1)
			go func() {
				defer mountWG.Done()
				if _, merr := rm.MountRange(ctx, node.MountRangeConfig{
					Descriptor:       desc,
					Role:             role,
					AutoStartTailing: role == virtuallog.RoleFollower,
				}); merr != nil {
					errCh <- fmt.Errorf("mount range %d: %w", desc.RangeID, merr)
				}
			}()
		}
		uRole := virtuallog.RoleFollower
		if *nodeID == 1 {
			uRole = virtuallog.RolePrimary
		}
		mountOne(uDesc, uRole)

		for i := 0; i < *rangesCount; i++ {
			var start, end []byte
			if i == 0 {
				start = []byte("a/")
			} else {
				start = []byte(fmt.Sprintf("r/%06d/", i))
			}
			end = []byte(fmt.Sprintf("r/%06d/", i+1))
			targetPrimary := uint64((i % 3) + 1)
			desc := rangedir.RangeDescriptor{
				RangeID:           rangedir.RangeID(i + 1),
				StartKey:          start,
				EndKey:            end,
				RangeEpoch:        1,
				ConsensusEpoch:    1,
				Voters:            []uint64{1, 2, 3},
				LeaseholderNodeID: targetPrimary,
			}
			role := virtuallog.RoleFollower
			if *nodeID == targetPrimary {
				role = virtuallog.RolePrimary
				primaryIDs = append(primaryIDs, uint64(desc.RangeID))
			}
			mountOne(desc, role)
		}
		mountWG.Wait()
		close(errCh)
		for merr := range errCh {
			fmt.Fprintf(os.Stderr, "serve-m2-node: %v\n", merr)
			return 1
		}
		sort.Slice(primaryIDs, func(i, j int) bool { return primaryIDs[i] < primaryIDs[j] })
		// Transfer leadership onto each locally-owned primary range once peers are up.
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			select {
			case <-nodeCtx.Done():
				return
			case <-time.After(300 * time.Millisecond):
			}
			toBalance := append([]uint64(nil), primaryIDs...)
			if *nodeID == 1 {
				toBalance = append(toBalance, unshardedRangeID)
			}
			for _, rid := range toBalance {
				if nodeCtx.Err() != nil {
					return
				}
				if h := rm.Host(rangedir.RangeID(rid)); h != nil {
					tctx, cancel := context.WithTimeout(nodeCtx, 5*time.Second)
					_ = h.TransferLeadership(tctx, *nodeID)
					cancel()
				}
			}
		}()
	case "seed-leader":
		primaryIDs = []uint64{1}
		if _, err := rm.MountRange(ctx, node.MountRangeConfig{
			Descriptor:       seedDesc,
			Role:             virtuallog.RolePrimary,
			AutoStartTailing: false,
		}); err != nil {
			fmt.Fprintf(os.Stderr, "serve-m2-node mount seed-leader: %v\n", err)
			return 1
		}
		bgWG.Add(1)
		go func() {
			defer bgWG.Done()
			select {
			case <-nodeCtx.Done():
				return
			case <-time.After(300 * time.Millisecond):
			}
			if h := rm.Host(1); h != nil {
				tctx, cancel := context.WithTimeout(nodeCtx, 5*time.Second)
				_ = h.TransferLeadership(tctx, *nodeID)
				cancel()
			}
		}()
	case "seed-follower":
		if _, err := rm.MountRange(ctx, node.MountRangeConfig{
			Descriptor:       seedDesc,
			Role:             virtuallog.RoleFollower,
			AutoStartTailing: true,
		}); err != nil {
			fmt.Fprintf(os.Stderr, "serve-m2-node mount seed-follower: %v\n", err)
			return 1
		}
	case "seed-joiner":
		joinerDesc := seedDesc.Clone()
		joinerDesc.Voters = []uint64{*nodeID}
		if _, err := rm.MountRange(ctx, node.MountRangeConfig{
			Descriptor:       joinerDesc,
			Role:             virtuallog.RoleFollower,
			AutoStartTailing: false,
		}); err != nil {
			fmt.Fprintf(os.Stderr, "serve-m2-node mount seed-joiner: %v\n", err)
			return 1
		}
	default:
		fmt.Fprintf(os.Stderr, "serve-m2-node: invalid -mode %q\n", *mode)
		return 2
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/debug/pprof/", netpprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", netpprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", netpprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", netpprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", netpprof.Trace)

	mux.HandleFunc("/debug/m2/stats", func(w http.ResponseWriter, _ *http.Request) {
		var ms runtime.MemStats
		runtime.ReadMemStats(&ms)
		var tel clusterbench.ClusterTelemetry
		clusterbench.CollectProcessTelemetry(&tel)
		st := clusterbench.M2NodeStats{
			NodeID:           *nodeID,
			HostLabel:        *hostLabel,
			RangeCount:       rm.RangeCount(),
			PrimaryRangeIDs:  primaryIDs,
			StreamsServed:    rm.StreamsServed(),
			RSSBytes:         tel.RSSBytes,
			HeapAllocBytes:   ms.HeapAlloc,
			TotalAllocBytes:  ms.TotalAlloc,
			Mallocs:          ms.Mallocs,
			OpenFDs:          tel.OpenFDs,
			Goroutines:       runtime.NumGoroutine(),
			RaftAddr:         rm.RaftAddr(),
			StreamAddr:       rm.StreamAddr(),
			HTTPAddr:         *httpAddr,
			UnshardedRangeID: unshardedRangeID,
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(st)
	})

	mux.HandleFunc("/v1/m2/watermark", func(w http.ResponseWriter, r *http.Request) {
		rid, _ := strconv.ParseUint(r.URL.Query().Get("range_id"), 10, 64)
		h := rm.Host(rangedir.RangeID(rid))
		if h == nil {
			http.Error(w, "range not found", http.StatusNotFound)
			return
		}
		wm, werr := h.Watermark()
		if werr != nil {
			http.Error(w, werr.Error(), http.StatusInternalServerError)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]uint64{"epoch": wm.Epoch, "index": wm.Index})
	})

	mux.HandleFunc("/v1/m2/kv", func(w http.ResponseWriter, r *http.Request) {
		rid, _ := strconv.ParseUint(r.URL.Query().Get("range_id"), 10, 64)
		key := r.URL.Query().Get("key")
		if rid == 0 || key == "" {
			http.Error(w, "range_id and key required", http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPut:
			h := rm.Host(rangedir.RangeID(rid))
			if h == nil {
				http.Error(w, "range not found", http.StatusNotFound)
				return
			}
			body, status, rerr := readLimitedM2KVBody(w, r, m2MaxKVBodyBytes)
			if rerr != nil {
				http.Error(w, rerr.Error(), status)
				return
			}
			idem := r.URL.Query().Get("idem")
			payload := clusterbench.M2EncodeKVPut(key, body)
			if _, perr := h.ProposeWithRangeCheck(r.Context(), h.RangeEpoch(), []byte(key), idem, payload, nil); perr != nil {
				http.Error(w, perr.Error(), http.StatusServiceUnavailable)
				return
			}
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			raw, gerr := rm.DB().Get([]byte(key))
			if gerr != nil {
				http.Error(w, gerr.Error(), http.StatusInternalServerError)
				return
			}
			if raw == nil {
				http.NotFound(w, r)
				return
			}
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(raw)
		default:
			http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		}
	})

	mux.HandleFunc("/v1/m2/seed", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RangeID      uint64 `json:"range_id"`
			DatasetBytes int64  `json:"dataset_bytes"`
			FollowerURL  string `json:"follower_url"`
			Nonce        string `json:"nonce"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		h := rm.Host(rangedir.RangeID(req.RangeID))
		if h == nil {
			http.Error(w, "range not found", http.StatusNotFound)
			return
		}
		const seedValSize = 16 << 10
		numKeys := int(req.DatasetBytes / seedValSize)
		if numKeys < 32 {
			numKeys = 32
		}
		seedVal := bytes.Repeat([]byte("D"), seedValSize)
		seedNonce := strings.TrimSpace(req.Nonce)
		var (
			nextKey atomic.Int64
			lastIdx atomic.Uint64
			seedErr atomic.Value
			swg     sync.WaitGroup
		)
		for i := 0; i < 16; i++ {
			swg.Add(1)
			go func() {
				defer swg.Done()
				for {
					idx := int(nextKey.Add(1) - 1)
					if idx >= numKeys || seedErr.Load() != nil {
						return
					}
					var k, idem string
					if seedNonce != "" {
						k = fmt.Sprintf("s/%s/seed-%07d", seedNonce, idx)
						idem = fmt.Sprintf("rs-%s-%d", seedNonce, idx)
					} else {
						k = fmt.Sprintf("s/seed-%07d", idx)
						idem = fmt.Sprintf("rs-%d", idx)
					}
					payload := clusterbench.M2EncodeKVPut(k, seedVal)
					res, perr := h.ProposeWithRangeCheck(r.Context(), h.RangeEpoch(), []byte(k), idem, payload, nil)
					if perr != nil {
						seedErr.CompareAndSwap(nil, perr)
						return
					}
					for {
						cur := lastIdx.Load()
						if res.Watermark.Index <= cur || lastIdx.CompareAndSwap(cur, res.Watermark.Index) {
							break
						}
					}
				}
			}()
		}
		swg.Wait()
		if v := seedErr.Load(); v != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteSeedResp{Error: v.(error).Error()})
			return
		}
		if strings.TrimSpace(req.FollowerURL) != "" {
			deadline := time.Now().Add(60 * time.Second)
			targetIdx := lastIdx.Load()
			var lastWM uint64
			caughtUp := false
			wmURL := strings.TrimRight(req.FollowerURL, "/") + "/v1/m2/watermark?range_id=" + strconv.FormatUint(req.RangeID, 10)
			for time.Now().Before(deadline) {
				if r.Context().Err() != nil {
					break
				}
				pctx, pcancel := context.WithTimeout(r.Context(), 5*time.Second)
				hreq, rerr := http.NewRequestWithContext(pctx, http.MethodGet, wmURL, nil)
				if rerr == nil {
					resp, gerr := sharedHTTPCli.Do(hreq)
					if gerr == nil {
						var wm struct {
							Index uint64 `json:"index"`
						}
						_ = json.NewDecoder(resp.Body).Decode(&wm)
						_, _ = io.Copy(io.Discard, resp.Body)
						_ = resp.Body.Close()
						lastWM = wm.Index
						if wm.Index >= targetIdx {
							caughtUp = true
							pcancel()
							break
						}
					}
				}
				pcancel()
				select {
				case <-r.Context().Done():
				case <-time.After(25 * time.Millisecond):
				}
			}
			if !caughtUp {
				http.Error(w, fmt.Sprintf("follower %s did not catch up to index %d (last=%d)", req.FollowerURL, targetIdx, lastWM), http.StatusGatewayTimeout)
				return
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteSeedResp{
			SeededKeys:   numKeys,
			DatasetBytes: int64(numKeys) * seedValSize,
			LastIndex:    lastIdx.Load(),
		})
	})

	mux.HandleFunc("/v1/m2/stage", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RangeID uint64 `json:"range_id"`
			S3URL   string `json:"s3_url"`
			Prefix  string `json:"prefix"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		backend := objstore.NewHTTPBackend(req.S3URL, sharedHTTPCli, nil)
		allowPrimary := false
		seeder, serr := node.NewRangeSeeder(node.RangeSeederConfig{
			Manager:              rm,
			Backend:              backend,
			Prefix:               req.Prefix,
			UploadConcurrency:    4,
			AllowPrimaryFallback: &allowPrimary,
		})
		if serr != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteStageResp{Error: serr.Error()})
			return
		}
		defer func() { _ = seeder.Close() }()
		t0 := time.Now()
		res, staged, serr := seeder.StageRangeOnce(r.Context(), rangedir.RangeID(req.RangeID))
		durMS := float64(time.Since(t0)) / float64(time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		if serr != nil || !staged || res == nil {
			msg := "stage skipped"
			if serr != nil {
				msg = serr.Error()
			}
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteStageResp{DurationMS: durMS, Error: msg})
			return
		}
		_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteStageResp{
			Staged:        true,
			DurationMS:    durMS,
			BytesUploaded: res.Stats.BytesUploaded,
			TotalChunks:   res.Stats.TotalChunks,
		})
	})

	mux.HandleFunc("/v1/m2/hydrate", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			RangeID    uint64 `json:"range_id"`
			Mode       string `json:"mode"`
			S3URL      string `json:"s3_url"`
			Prefix     string `json:"prefix"`
			Nonce      string `json:"nonce"`
			VerifyKeys int    `json:"verify_keys"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		rid := rangedir.RangeID(req.RangeID)
		// Reset joiner range to clean empty state before each hydration run.
		if rerr := rm.RemoveRange(r.Context(), rid); rerr != nil && !errors.Is(rerr, tcp.ErrRangeNotFound) {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteHydrateResp{Error: fmt.Sprintf("remove range %d: %v", rid, rerr)})
			return
		}
		joinerDesc := seedDesc.Clone()
		joinerDesc.RangeID = rid
		joinerDesc.Voters = []uint64{*nodeID}
		if _, merr := rm.MountRange(r.Context(), node.MountRangeConfig{
			Descriptor:       joinerDesc,
			Role:             virtuallog.RoleFollower,
			AutoStartTailing: false,
		}); merr != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteHydrateResp{Error: merr.Error()})
			return
		}

		var backend objstore.Backend
		if req.Mode == "objstore" {
			backend = objstore.NewHTTPBackend(req.S3URL, sharedHTTPCli, nil)
		}
		seeder, serr := node.NewRangeSeeder(node.RangeSeederConfig{
			Manager:            rm,
			Backend:            backend,
			Prefix:             req.Prefix,
			HydrateConcurrency: 8,
		})
		if serr != nil {
			w.Header().Set("Content-Type", "application/json")
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteHydrateResp{Error: serr.Error()})
			return
		}
		defer func() { _ = seeder.Close() }()

		t0 := time.Now()
		out, herr := seeder.HydrateRange(r.Context(), rid)
		durMS := float64(time.Since(t0)) / float64(time.Millisecond)
		w.Header().Set("Content-Type", "application/json")
		if herr != nil {
			_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteHydrateResp{DurationMS: durMS, Error: herr.Error()})
			return
		}

		verified := 0
		if req.VerifyKeys > 0 {
			const seedValSize = 16 << 10
			wantVal := bytes.Repeat([]byte("D"), seedValSize)
			seedNonce := strings.TrimSpace(req.Nonce)
			for i := 0; i < req.VerifyKeys; i++ {
				var k string
				if seedNonce != "" {
					k = fmt.Sprintf("s/%s/seed-%07d", seedNonce, i)
				} else {
					k = fmt.Sprintf("s/seed-%07d", i)
				}
				got, gerr := rm.DB().Get([]byte(k))
				if gerr == nil && len(got) == seedValSize && bytes.Equal(got, wantVal) {
					verified++
				}
			}
		}
		_ = json.NewEncoder(w).Encode(clusterbench.M2RemoteHydrateResp{
			Source:       string(out.Source),
			DurationMS:   durMS,
			BytesRead:    out.BytesRead,
			VerifiedKeys: verified,
		})
	})

	ln, err := net.Listen("tcp", *httpAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m2-node listen %s: %v\n", *httpAddr, err)
		return 1
	}
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	fmt.Printf("READY m2-node=%d mode=%s http=%s raft=%s stream=%s ranges=%d primaries=%d\n",
		*nodeID, *mode, ln.Addr().String(), rm.RaftAddr(), rm.StreamAddr(), rm.RangeCount(), len(primaryIDs))
	<-ctx.Done()
	return 0
}

func runServeM2S3(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("serve-m2-s3", flag.ContinueOnError)
	var (
		listenAddr = fs.String("listen", "0.0.0.0:24099", "S3Sim HTTP listen address")
		putLat     = fs.Duration("put-latency", 0, "Simulated S3 PUT latency")
		getLat     = fs.Duration("get-latency", 0, "Simulated S3 GET latency")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	s3 := clusterbench.NewS3SimHandler(clusterbench.S3SimConfig{
		PutLatency: *putLat,
		GetLatency: *getLat,
	})

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-m2-s3 listen %s: %v\n", *listenAddr, err)
		return 1
	}
	srv := &http.Server{Handler: s3, ReadHeaderTimeout: 10 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer func() {
		sctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_ = srv.Shutdown(sctx)
	}()

	fmt.Printf("READY m2-s3 listen=%s\n", ln.Addr().String())
	<-ctx.Done()
	return 0
}

const m2MaxKVBodyBytes int64 = 4 << 20

// readLimitedM2KVBody enforces a hard body ceiling via http.MaxBytesReader so
// oversized /v1/m2/kv PUT payloads fail closed with HTTP 413 instead of being
// silently truncated before proposing.
func readLimitedM2KVBody(w http.ResponseWriter, r *http.Request, maxBytes int64) ([]byte, int, error) {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	body, err := io.ReadAll(r.Body)
	if err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			return nil, http.StatusRequestEntityTooLarge, fmt.Errorf("request body exceeds %d bytes", maxBytes)
		}
		return nil, http.StatusBadRequest, err
	}
	return body, http.StatusOK, nil
}

func runM4QueryOnlyWorker(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("run-m4-queryonly-worker", flag.ContinueOnError)
	var (
		s3URL         = fs.String("s3-url", "", "S3Sim HTTP base URL")
		prefix        = fs.String("prefix", "m4-queryonly-olap", "Object-store prefix")
		totalRows     = fs.Int("total-rows", 1000, "Total analytical rows in dataset")
		snapTSWall    = fs.Int64("snap-ts-wall", 0, "Snapshot HLC wall time")
		snapTSLogical = fs.Int("snap-ts-logical", 0, "Snapshot HLC logical counter")
		workers       = fs.Int("workers", 2, "Concurrent OLAP GROUP BY worker goroutines")
		cacheDir      = fs.String("cache-dir", "", "Local cold-cache/mount directory")
		outJSON       = fs.String("out-json", "", "Path to write JSON worker summary")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if strings.TrimSpace(*s3URL) == "" || strings.TrimSpace(*outJSON) == "" {
		fmt.Fprintf(os.Stderr, "run-m4-queryonly-worker: -s3-url and -out-json are required\n")
		return 2
	}
	dir := strings.TrimSpace(*cacheDir)
	if dir == "" {
		tmp, err := os.MkdirTemp("", "m4-qo-subproc-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "run-m4-queryonly-worker: %v\n", err)
			return 1
		}
		dir = tmp
		defer func() { _ = os.RemoveAll(tmp) }()
	}
	if err := clusterbench.RunM4QueryOnlySubprocessWorker(ctx, clusterbench.M4QueryOnlyWorkerConfig{
		S3URL:         strings.TrimSpace(*s3URL),
		Prefix:        strings.TrimSpace(*prefix),
		TotalRows:     *totalRows,
		SnapTSWall:    *snapTSWall,
		SnapTSLogical: uint32(*snapTSLogical),
		Workers:       *workers,
		CacheDir:      dir,
		OutJSON:       strings.TrimSpace(*outJSON),
	}, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintf(os.Stderr, "run-m4-queryonly-worker: %v\n", err)
		return 1
	}
	return 0
}

func parseRegionURLMap(raw string) (map[string]string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	out := make(map[string]string)
	for _, part := range strings.Split(raw, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		k, v, ok := strings.Cut(part, "=")
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if !ok || k == "" || v == "" {
			return nil, fmt.Errorf("invalid region=url entry %q", part)
		}
		out[k] = v
	}
	return out, nil
}

func runSeedLiveObjStore(ctx context.Context, args []string) int {
	fs := flag.NewFlagSet("seed-live-objstore", flag.ContinueOnError)
	var (
		endpoint = fs.String("endpoint", "", "HTTP(S) object-store base URL (e.g. http://192.168.0.171:26099)")
		fsDir    = fs.String("fs-dir", "", "Local filesystem object-store directory (mutually exclusive with -endpoint)")
		prefix   = fs.String("prefix", "live3host", "Object-store prefix")
		numDocs  = fs.Int("num-docs", clusterbench.DefaultLive3HostSeedDocs, "Number of MVCC analytical/vector docs to seed for Cell L2")
		outJSON  = fs.String("out-json", "", "Optional path to write JSON seed metadata")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	var (
		backend objstore.Backend
		err     error
	)
	switch {
	case strings.TrimSpace(*endpoint) != "" && strings.TrimSpace(*fsDir) != "":
		fmt.Fprintf(os.Stderr, "seed-live-objstore: specify either -endpoint or -fs-dir, not both\n")
		return 2
	case strings.TrimSpace(*endpoint) != "":
		backend = objstore.NewHTTPBackend(strings.TrimSpace(*endpoint), &http.Client{Timeout: 30 * time.Second}, nil)
	case strings.TrimSpace(*fsDir) != "":
		backend, err = objstore.NewFSBackend(strings.TrimSpace(*fsDir))
		if err != nil {
			fmt.Fprintf(os.Stderr, "seed-live-objstore: open fs backend: %v\n", err)
			return 1
		}
	default:
		fmt.Fprintf(os.Stderr, "seed-live-objstore: -endpoint or -fs-dir is required\n")
		return 2
	}
	res, err := clusterbench.SeedLive3HostObjStore(ctx, backend, strings.TrimSpace(*prefix), *numDocs)
	if err != nil {
		fmt.Fprintf(os.Stderr, "seed-live-objstore: %v\n", err)
		return 1
	}
	raw, _ := json.MarshalIndent(res, "", "  ")
	if strings.TrimSpace(*outJSON) != "" {
		if err := os.WriteFile(strings.TrimSpace(*outJSON), append(raw, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "seed-live-objstore write -out-json: %v\n", err)
			return 1
		}
	}
	fmt.Println(string(raw))
	return 0
}
