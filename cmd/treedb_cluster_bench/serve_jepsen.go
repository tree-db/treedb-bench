package main

import (
	"context"
	"flag"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/jepsenhttp"
)

func runServeJepsen(ctx context.Context, args []string, onReady func(addr string)) int {
	fs := flag.NewFlagSet("treedb-cluster-bench serve-jepsen", flag.ContinueOnError)
	var (
		listenAddr     = fs.String("listen", "127.0.0.1:18080", "HTTP listen address (host:port; port 0 selects an ephemeral port)")
		driverName     = fs.String("driver", "etcd-multiraft", "ClusterDriver name (etcd-multiraft, safekeeper, s3cas, treedb-cluster-hot, treedb-cluster-cold, treedb-cluster-selfhosted)")
		nodes          = fs.Int("nodes", 3, "Number of cluster nodes (>= 1)")
		partitions     = fs.Int("partitions", 4, "Number of KV partitions (>= 1)")
		rtt            = fs.Duration("rtt", 1500*time.Microsecond, "Simulated cross-AZ round-trip link delay")
		jitter         = fs.Duration("jitter", 200*time.Microsecond, "Simulated round-trip link jitter")
		fsync          = fs.Bool("fsync", true, "Enable real fsync durability on WAL commits")
		dataDir        = fs.String("data-dir", "", "Optional cluster data directory (default: temporary directory cleaned on exit)")
		s3Latency      = fs.Duration("s3-latency", 4*time.Millisecond, "Simulated S3Sim PUT/DELETE latency")
		s3GetLatency   = fs.Duration("s3-get-latency", 0, "Simulated S3Sim GET/HEAD latency (0 = s3-latency/2)")
		requestTimeout = fs.Duration("request-timeout", 10*time.Second, "Default per-request timeout on HTTP endpoints")
		seed           = fs.Int64("seed", 42, "Default PRNG seed for nemesis target selection")
		readyFile      = fs.String("ready-file", "", "Optional path where http://<bound-addr> is written atomically once ready")
	)
	if err := fs.Parse(args); err != nil {
		return 2
	}
	if fs.NArg() > 0 {
		fmt.Fprintf(os.Stderr, "serve-jepsen: unexpected positional arguments: %v\n", fs.Args())
		return 2
	}
	if *nodes <= 0 {
		fmt.Fprintf(os.Stderr, "serve-jepsen: -nodes must be >= 1\n")
		return 2
	}
	if *partitions <= 0 {
		fmt.Fprintf(os.Stderr, "serve-jepsen: -partitions must be >= 1\n")
		return 2
	}
	if *s3Latency < 0 || *s3GetLatency < 0 {
		fmt.Fprintf(os.Stderr, "serve-jepsen: -s3-latency and -s3-get-latency must be >= 0\n")
		return 2
	}
	if *requestTimeout <= 0 {
		fmt.Fprintf(os.Stderr, "serve-jepsen: -request-timeout must be > 0\n")
		return 2
	}

	name := strings.TrimSpace(*driverName)
	drv, err := clusterbench.NewDriver(name)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-jepsen: %v\n", err)
		return 2
	}
	if u, ok := drv.(interface{ UnavailableReason() string }); ok && u.UnavailableReason() != "" {
		fmt.Fprintf(os.Stderr, "serve-jepsen: driver %q unavailable: %s\n", name, u.UnavailableReason())
		return 1
	}

	if ctx.Err() != nil {
		return 0
	}

	ownedDir := ""
	rootDir := strings.TrimSpace(*dataDir)
	if rootDir == "" {
		tmp, err := os.MkdirTemp("", "treedb-jepsen-bridge-*")
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve-jepsen: create temp data-dir: %v\n", err)
			return 1
		}
		rootDir = tmp
		ownedDir = tmp
	} else if err := os.MkdirAll(rootDir, 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "serve-jepsen: mkdir data-dir %q: %v\n", rootDir, err)
		return 1
	}
	if ownedDir != "" {
		defer func() { _ = os.RemoveAll(ownedDir) }()
	}

	getLat := *s3GetLatency
	if getLat == 0 {
		getLat = *s3Latency / 2
	}
	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
		PutLatency: *s3Latency,
		GetLatency: getLat,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-jepsen: start S3Sim: %v\n", err)
		return 1
	}
	defer func() { _ = s3.Close() }()

	startCtx, startCancel := context.WithTimeout(ctx, 30*time.Second)
	err = drv.Start(startCtx, clusterbench.ClusterConfig{
		Nodes:        *nodes,
		Partitions:   *partitions,
		DataDir:      rootDir,
		LinkDelay:    *rtt,
		LinkJitter:   *jitter,
		FSync:        *fsync,
		ObjStoreURL:  s3.URL(),
		S3PutLatency: *s3Latency,
		S3GetLatency: getLat,
	})
	startCancel()
	if err != nil {
		_ = drv.Close()
		if ctx.Err() != nil {
			return 0
		}
		fmt.Fprintf(os.Stderr, "serve-jepsen: start driver %q: %v\n", name, err)
		return 1
	}
	defer func() { _ = drv.Close() }()
	if ctx.Err() != nil {
		return 0
	}

	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:         drv,
		DriverName:     name,
		S3Sim:          s3,
		Nodes:          *nodes,
		Partitions:     *partitions,
		DefaultTimeout: *requestTimeout,
		Seed:           *seed,
	})
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-jepsen: init HTTP bridge: %v\n", err)
		return 1
	}

	ln, err := net.Listen("tcp", *listenAddr)
	if err != nil {
		fmt.Fprintf(os.Stderr, "serve-jepsen: listen %q: %v\n", *listenAddr, err)
		return 1
	}
	boundAddr := ln.Addr().String()
	baseURL := "http://" + boundAddr

	if rf := strings.TrimSpace(*readyFile); rf != "" {
		if err := writeReadyFileAtomic(rf, baseURL+"\n"); err != nil {
			_ = ln.Close()
			fmt.Fprintf(os.Stderr, "serve-jepsen: write ready-file %q: %v\n", rf, err)
			return 1
		}
	}

	caps := srv.Capabilities()
	fmt.Printf("treedb-cluster-bench serve-jepsen listening on %s (driver=%s nodes=%d partitions=%d fsync=%v cas=%v append_txn=%v link_matrix=%v s3=%s)\n",
		baseURL, name, *nodes, *partitions, *fsync, caps.CAS, caps.AppendTxn, caps.LinkMatrix, s3.URL())

	serveErrCh := make(chan error, 1)
	go func() {
		serveErrCh <- srv.Serve(ln)
	}()

	if onReady != nil {
		onReady(boundAddr)
	}

	select {
	case err := <-serveErrCh:
		if err != nil {
			fmt.Fprintf(os.Stderr, "serve-jepsen: server error: %v\n", err)
			return 1
		}
		return 0
	case <-ctx.Done():
		shutCtx, shutCancel := context.WithTimeout(context.Background(), 5*time.Second)
		shutErr := srv.Shutdown(shutCtx)
		shutCancel()
		serveErr := <-serveErrCh
		if shutErr != nil {
			fmt.Fprintf(os.Stderr, "serve-jepsen: shutdown error: %v\n", shutErr)
			return 1
		}
		if serveErr != nil {
			fmt.Fprintf(os.Stderr, "serve-jepsen: serve error during shutdown: %v\n", serveErr)
			return 1
		}
		return 0
	}
}

func writeReadyFileAtomic(path, content string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	tmp := path + ".tmp"
	if err := os.WriteFile(tmp, []byte(content), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp, path)
}
