// Command treedb-cluster-bench executes the reusable clusterbench consensus,
// multi-tenant density, failover, snapshot catch-up, Jepsen nemesis +
// Porcupine linearizability, and M1 HA & multi-protocol benchmark suites.
package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"flag"
	"fmt"
	"net"
	"net/http"
	netpprof "net/http/pprof"
	"os"
	"os/signal"
	"path/filepath"
	"runtime"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync/atomic"
	"syscall"
	"time"

	"go.etcd.io/raft/v3/raftpb"
	"google.golang.org/protobuf/proto"

	"github.com/tree-db/treedb-bench/clusterbench"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/all"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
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
		}
	}

	fs := flag.NewFlagSet("treedb-cluster-bench", flag.ContinueOnError)
	var (
		suiteFlag       = fs.String("suite", "default", "Benchmark suite: default (B1..B6) | m1 (M1-G1..M1-G4 HA & multi-protocol)")
		driversFlag     = fs.String("drivers", "all", "Comma-separated driver names (etcd-multiraft, safekeeper, s3cas, treedb-cluster-hot, treedb-cluster-cold, treedb-cluster-selfhosted) or 'all'")
		cellsFlag       = fs.String("cells", "", "Comma-separated benchmark cells (default: B1..B6 for -suite default; M1-G1..M1-G4 for -suite m1)")
		scaleFlag       = fs.String("scale", "smoke", "Benchmark scale: smoke | medium | full")
		partitions      = fs.Int("partitions", 0, "Override partition count for applicable cells (0 = scale default)")
		duration        = fs.Duration("duration", 0, "Override measurement duration for applicable cells (0 = scale default)")
		rtt             = fs.Duration("rtt", 0, "Simulated cross-AZ round-trip link delay (0 = cell default, 1.5ms for B2)")
		jitter          = fs.Duration("jitter", 0, "Simulated round-trip link jitter (0 = cell default)")
		fsync           = fs.Bool("fsync", true, "Enable real fsync durability on WAL commits")
		s3Latency       = fs.Duration("s3-latency", 0, "Override S3Sim PUT latency for B3 (0 = sweep 4ms S3 Express and 40ms S3 Standard)")
		s3GetLatency    = fs.Duration("s3-get-latency", 0, "Override S3Sim GET latency for B3 (0 = s3-latency/2)")
		dataRoot        = fs.String("data-dir", "", "Optional root directory for benchmark data (default: temp dir cleaned up automatically)")
		outJSON         = fs.String("out-json", "", "Write structured JSON scorecard report to this path")
		outMD           = fs.String("out-md", "", "Write Markdown scorecard report to this path")
		cpuProfile      = fs.String("cpuprofile", "", "Write CPU pprof profile to this path")
		memProfile      = fs.String("memprofile", "", "Write heap memory pprof profile to this path")
		pprofDir        = fs.String("pprof-dir", "", "Directory to write CPU, alloc_space, alloc_objects, mutex, and block pprof profiles")
		jepsenEDN       = fs.String("jepsen-edn", "", "Write Jepsen-conformant EDN history path or directory (auto-scoped per driver/cell)")
		jepsenViz       = fs.String("jepsen-viz", "", "Write Porcupine HTML timeline visualization path or directory (auto-scoped per driver/cell)")
		jepsenSeed      = fs.Int64("jepsen-seed", 42, "Deterministic PRNG seed for Jepsen nemesis schedules")
		listDrivers     = fs.Bool("list-drivers", false, "Print registered drivers and exit")
		m1Concurrency   = fs.Int("m1-concurrency", 0, "Override worker concurrency for -suite m1 (0 = scale default)")
		m1Repeats       = fs.Int("m1-repeats", 1, "Number of repeated runs for median aggregation in -suite m1")
		m1RemoteHTTP    = fs.String("m1-remote-http", "", "Comma-separated 3-node HTTP(S) base URLs for remote -suite m1")
		m1RemoteNative  = fs.String("m1-remote-native", "", "Comma-separated 3-node nativewire TCP addresses for remote -suite m1")
		m1RemotePG      = fs.String("m1-remote-pg", "", "Comma-separated 3-node pgwire TCP addresses for remote -suite m1")
		m1RemoteMongo   = fs.String("m1-remote-mongo", "", "Comma-separated 3-node mongo_gateway TCP addresses for remote -suite m1")
		m1RemotePprof   = fs.String("m1-remote-pprof", "", "Comma-separated 3-node pprof/stats HTTP base URLs for remote -suite m1")
		m1ControlNative = fs.String("m1-control-native", "", "1-node bare control nativewire address for remote M1-G4")
		m1ControlPG     = fs.String("m1-control-pg", "", "1-node bare control pgwire address for remote M1-G4")
		m1ControlMongo  = fs.String("m1-control-mongo", "", "1-node bare control mongo_gateway address for remote M1-G4")
		m1ControlPprof  = fs.String("m1-control-pprof", "", "1-node bare control pprof/stats HTTP base URL for remote M1-G4")
		m1MTLSPlainSink = fs.String("m1-mtls-plain-sink", "", "Remote plaintext TCPTransport sink address for cross-host M1-G3")
		m1MTLSTLSSink   = fs.String("m1-mtls-tls-sink", "", "Remote mTLS 1.3 TCPTransport sink address for cross-host M1-G3")
		m1MTLSListen    = fs.String("m1-mtls-listen", "", "Local TCPTransport listen address for cross-host M1-G3 echo")
		m1TLSCA         = fs.String("m1-tls-ca", "", "CA PEM file for mTLS remote -suite m1")
		m1TLSCert       = fs.String("m1-tls-cert", "", "Client cert PEM file for mTLS remote -suite m1")
		m1TLSKey        = fs.String("m1-tls-key", "", "Client key PEM file for mTLS remote -suite m1")
		m1Partition     = fs.String("m1-partition", "m1-bench", "Partition ID on remote cluster for -suite m1")
		m1IncludeDrain  = fs.Bool("m1-include-drain", false, "Also execute POST /admin/drain primary handoff during remote M1-G1")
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
	if suite != "" && suite != "default" {
		fmt.Fprintf(os.Stderr, "error: invalid -suite %q (expected default or m1)\n", *suiteFlag)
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
