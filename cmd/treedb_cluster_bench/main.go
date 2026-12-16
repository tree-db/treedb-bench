// Command treedb-cluster-bench executes the reusable clusterbench consensus,
// multi-tenant density, failover, snapshot catch-up, and Jepsen nemesis +
// Porcupine linearizability benchmark suite against registered ClusterDrivers.
package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"runtime/pprof"
	"strings"
	"syscall"

	"github.com/tree-db/treedb-bench/clusterbench"
	_ "github.com/tree-db/treedb-bench/clusterbench/drivers/all"
)

func main() {
	os.Exit(run(os.Args[1:]))
}

func run(args []string) int {
	if len(args) > 0 && args[0] == "serve-jepsen" {
		ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runServeJepsen(ctx, args[1:], nil)
	}

	fs := flag.NewFlagSet("treedb-cluster-bench", flag.ContinueOnError)
	var (
		driversFlag  = fs.String("drivers", "all", "Comma-separated driver names (etcd-multiraft, safekeeper, s3cas, treedb-cluster-hot, treedb-cluster-cold, treedb-cluster-selfhosted) or 'all'")
		cellsFlag    = fs.String("cells", "B1,B2,B3,B4,B5,B6", "Comma-separated benchmark cells (B1..B6)")
		scaleFlag    = fs.String("scale", "smoke", "Benchmark scale: smoke | medium | full")
		partitions   = fs.Int("partitions", 0, "Override partition count for applicable cells (0 = scale default)")
		duration     = fs.Duration("duration", 0, "Override measurement duration for applicable cells (0 = scale default)")
		rtt          = fs.Duration("rtt", 0, "Simulated cross-AZ round-trip link delay (0 = cell default, 1.5ms for B2)")
		jitter       = fs.Duration("jitter", 0, "Simulated round-trip link jitter (0 = cell default)")
		fsync        = fs.Bool("fsync", true, "Enable real fsync durability on WAL commits")
		s3Latency    = fs.Duration("s3-latency", 0, "Override S3Sim PUT latency for B3 (0 = sweep 4ms S3 Express and 40ms S3 Standard)")
		s3GetLatency = fs.Duration("s3-get-latency", 0, "Override S3Sim GET latency for B3 (0 = s3-latency/2)")
		dataRoot     = fs.String("data-dir", "", "Optional root directory for benchmark data (default: temp dir cleaned up automatically)")
		outJSON      = fs.String("out-json", "", "Write structured JSON scorecard report to this path")
		outMD        = fs.String("out-md", "", "Write Markdown scorecard report to this path")
		cpuProfile   = fs.String("cpuprofile", "", "Write CPU pprof profile to this path")
		memProfile   = fs.String("memprofile", "", "Write heap memory pprof profile to this path")
		jepsenEDN    = fs.String("jepsen-edn", "", "Write Jepsen-conformant EDN history path or directory (auto-scoped per driver/cell)")
		jepsenViz    = fs.String("jepsen-viz", "", "Write Porcupine HTML timeline visualization path or directory (auto-scoped per driver/cell)")
		jepsenSeed   = fs.Int64("jepsen-seed", 42, "Deterministic PRNG seed for Jepsen nemesis schedules")
		listDrivers  = fs.Bool("list-drivers", false, "Print registered drivers and exit")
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
	cells, err := splitCSV(*cellsFlag)
	if err != nil || len(cells) == 0 {
		fmt.Fprintf(os.Stderr, "error: -cells must specify at least one cell (B1..B6)\n")
		return 2
	}
	scale, err := parseScale(*scaleFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		return 2
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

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
