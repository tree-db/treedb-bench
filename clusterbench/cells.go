package clusterbench

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Scale selects benchmark sizing ("smoke", "medium", "full").
type Scale string

const (
	ScaleSmoke  Scale = "smoke"
	ScaleMedium Scale = "medium"
	ScaleFull   Scale = "full"
)

// SuiteConfig parameterizes executing cells across one or more drivers.
type SuiteConfig struct {
	Drivers            []string
	Cells              []string
	Scale              Scale
	PartitionsOverride int
	DurationOverride   time.Duration
	LinkDelay          time.Duration
	LinkJitter         time.Duration
	FSync              bool
	S3PutLatency       time.Duration // optional override for B3 single-tier or custom latency
	S3GetLatency       time.Duration
	DataRoot           string
	JepsenEDNPath      string
	JepsenVizPath      string
	JepsenSeed         int64
}

var (
	finalReadRetryTimeoutB4 = 5 * time.Second
	finalReadRetryTimeoutB6 = 8 * time.Second
	nemesisFaultDurSmokeB6  = 200 * time.Millisecond
	nemesisRecovDurSmokeB6  = 250 * time.Millisecond
)

// NormalizeCellName canonicalizes cell aliases (e.g. "b1", "idle-density" -> "B1").
func NormalizeCellName(raw string) (string, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "b1", "idle-density", "idle_density":
		return "B1", nil
	case "b2", "oltp-3az", "oltp_3az":
		return "B2", nil
	case "b3", "serverless-cas", "serverless_cas":
		return "B3", nil
	case "b4", "mass-failover", "mass_failover":
		return "B4", nil
	case "b5", "snapshot-catchup", "snapshot_catchup":
		return "B5", nil
	case "b6", "jepsen-nemesis", "jepsen_nemesis", "jepsen":
		return "B6", nil
	default:
		return "", fmt.Errorf("clusterbench: unknown cell %q (expected B1..B6)", raw)
	}
}

// RunSuite executes all requested cells against all requested drivers and
// returns a consolidated SuiteReport.
func RunSuite(ctx context.Context, cfg SuiteConfig) (*SuiteReport, error) {
	if cfg.Scale == "" {
		cfg.Scale = ScaleSmoke
	}
	if len(cfg.Drivers) == 0 {
		cfg.Drivers = ListDrivers()
	}
	// Validate every requested driver name against strict filesystem-safe rules
	// and the driver registry BEFORE creating or deleting any directories.
	for _, drvName := range cfg.Drivers {
		if err := ValidateDriverName(drvName); err != nil {
			return nil, err
		}
		if !HasDriver(drvName) {
			return nil, fmt.Errorf("clusterbench: unknown driver %q (registered: %v)", drvName, ListDrivers())
		}
	}
	if len(cfg.Cells) == 0 {
		cfg.Cells = []string{"B1", "B2", "B3", "B4", "B5", "B6"}
	}
	normCells := make([]string, 0, len(cfg.Cells))
	for _, raw := range cfg.Cells {
		c, err := NormalizeCellName(raw)
		if err != nil {
			return nil, err
		}
		normCells = append(normCells, c)
	}
	if cfg.JepsenSeed == 0 {
		cfg.JepsenSeed = 42
	}

	cleanupRoot := false
	dataRoot := cfg.DataRoot
	if dataRoot == "" {
		tmp, err := os.MkdirTemp("", "clusterbench-suite-*")
		if err != nil {
			return nil, err
		}
		dataRoot = tmp
		cleanupRoot = true
	}
	cleanDataRoot := filepath.Clean(dataRoot)
	if cleanupRoot {
		defer func() { _ = os.RemoveAll(cleanDataRoot) }()
	}

	autoDumpVizDir := resolveAutoDumpVizDir(cfg, cleanupRoot)

	report := &SuiteReport{
		GeneratedAt: time.Now().UTC().Format(time.RFC3339),
		Scale:       string(cfg.Scale),
		Drivers:     append([]string(nil), cfg.Drivers...),
		Cells:       normCells,
		Passed:      true,
	}

	multiRun := len(cfg.Drivers) > 1 || len(normCells) > 1
	for _, drvName := range cfg.Drivers {
		for _, cell := range normCells {
			if ctx.Err() != nil {
				return report, ctx.Err()
			}
			cellDir, err := safeCellDir(cleanDataRoot, drvName, cell)
			if err != nil {
				return nil, err
			}
			if err := os.MkdirAll(cellDir, 0o755); err != nil {
				return nil, fmt.Errorf("clusterbench: create cell dir %q: %w", cellDir, err)
			}
			// Always allocate a unique per-invocation run directory beneath cellDir
			// so repeated RunSuite invocations against a caller-supplied DataRoot
			// never reopen stale TreeDB/WAL state against a fresh S3Sim or history.
			runDir, err := os.MkdirTemp(cellDir, "run-*")
			if err != nil {
				return nil, fmt.Errorf("clusterbench: create cell run dir in %q: %w", cellDir, err)
			}
			res := runOneCell(ctx, drvName, cell, cfg, runDir, autoDumpVizDir, multiRun)
			if !res.Passed {
				report.Passed = false
			}
			report.Results = append(report.Results, res)
			// Reclaim temporary per-cell data promptly only when verified strictly
			// inside the suite-owned temporary dataRoot.
			if cleanupRoot && isStrictlyWithinDir(cleanDataRoot, cellDir) {
				_ = os.RemoveAll(cellDir)
			}
		}
	}

	return report, nil
}

func safeCellDir(cleanRoot, drvName, cell string) (string, error) {
	if err := ValidateDriverName(drvName); err != nil {
		return "", err
	}
	cellDir := filepath.Clean(filepath.Join(cleanRoot, fmt.Sprintf("%s-%s", drvName, cell)))
	if !isStrictlyWithinDir(cleanRoot, cellDir) {
		return "", fmt.Errorf("clusterbench: refusing unsafe cell directory %q outside %q", cellDir, cleanRoot)
	}
	return cellDir, nil
}

func isStrictlyWithinDir(parent, child string) bool {
	rel, err := filepath.Rel(filepath.Clean(parent), filepath.Clean(child))
	if err != nil {
		return false
	}
	if rel == "." || rel == ".." || filepath.IsAbs(rel) {
		return false
	}
	return !strings.HasPrefix(rel, ".."+string(filepath.Separator))
}

// resolveAutoDumpVizDir picks a persistent directory outside disposable cell
// scratch dirs so auto-dumped Porcupine Illegal HTML timelines survive cleanup.
func resolveAutoDumpVizDir(cfg SuiteConfig, cleanupRoot bool) string {
	if cfg.JepsenVizPath != "" {
		if strings.HasSuffix(cfg.JepsenVizPath, string(os.PathSeparator)) || strings.HasSuffix(cfg.JepsenVizPath, "/") {
			return cfg.JepsenVizPath
		}
		if info, err := os.Stat(cfg.JepsenVizPath); err == nil && info.IsDir() {
			return cfg.JepsenVizPath
		}
		return filepath.Dir(cfg.JepsenVizPath)
	}
	if !cleanupRoot && cfg.DataRoot != "" {
		return filepath.Join(filepath.Clean(cfg.DataRoot), "porcupine-failures")
	}
	return filepath.Join(os.TempDir(), "clusterbench-porcupine-failures")
}

func runOneCell(ctx context.Context, drvName, cell string, cfg SuiteConfig, cellDir, autoDumpVizDir string, multiDriver bool) CellResult {
	start := time.Now()
	res := CellResult{
		Driver: drvName,
		Cell:   cell,
		Scale:  string(cfg.Scale),
	}

	var err error
	switch cell {
	case "B1":
		res.B1, res.Telemetry, err = runB1IdleDensity(ctx, drvName, cfg, cellDir)
		res.Passed = err == nil
	case "B2":
		res.B2, res.Telemetry, err = runB2OLTP3AZ(ctx, drvName, cfg, cellDir)
		res.Passed = err == nil && res.B2 != nil &&
			res.B2.TotalWrites > 0 &&
			res.B2.LinearizableReadLat.Count > 0 &&
			res.B2.EventualReadLat.Count > 0 &&
			res.B2.LinearizableReadMismatches == 0
	case "B3":
		res.B3, res.Telemetry, err = runB3ServerlessCAS(ctx, drvName, cfg, cellDir)
		res.Passed = err == nil && res.B3 != nil && len(res.B3.Tiers) > 0
		if res.Passed {
			for _, t := range res.B3.Tiers {
				if t.WriteOps <= 0 {
					res.Passed = false
					err = fmt.Errorf("B3 tier %s timed workload recorded 0 successful writes", t.TierName)
					break
				}
				if t.ContentionWins != 1 || t.Contention412s != t.ContentionRacers-1 {
					res.Passed = false
					err = fmt.Errorf("B3 tier %s CAS contention mismatch: wins=%d 412s=%d", t.TierName, t.ContentionWins, t.Contention412s)
					break
				}
			}
		}
	case "B4":
		res.B4, res.Telemetry, err = runB4MassFailover(ctx, drvName, cfg, cellDir, autoDumpVizDir, multiDriver)
		res.Passed = err == nil && res.B4 != nil &&
			res.B4.FinalReadsFailed == 0 &&
			res.B4.Linearizability.Passed &&
			res.B4.Linearizability.CommittedWritesLost == 0 &&
			res.B4.PartitionsRecovered >= int(math.Ceil(0.99*float64(res.B4.Partitions)))
	case "B5":
		res.B5, res.Telemetry, err = runB5SnapshotCatchup(ctx, drvName, cfg, cellDir)
		res.Passed = err == nil && res.B5 != nil && res.B5.VerifiedKeys >= res.B5.BurstKeys
	case "B6":
		res.B6, res.Telemetry, err = runB6JepsenNemesis(ctx, drvName, cfg, cellDir, autoDumpVizDir, multiDriver)
		res.Passed = err == nil && res.B6 != nil &&
			res.B6.FinalReadsFailed == 0 &&
			res.B6.PostHealProgressOK &&
			len(res.B6.Nemesis.Errors) == 0 &&
			res.B6.Nemesis.StepsSucceeded == res.B6.Nemesis.StepsAttempted &&
			res.B6.Nemesis.StepsSucceeded > 0 &&
			res.B6.Linearizability.CommittedWrites > 0 &&
			res.B6.Linearizability.Passed &&
			res.B6.Linearizability.CommittedWritesLost == 0
		if err == nil && res.B6 != nil && len(res.B6.Nemesis.Errors) > 0 {
			err = fmt.Errorf("B6 nemesis campaign had %d failure(s): %s", len(res.B6.Nemesis.Errors), res.B6.Nemesis.Errors[0])
		}
	default:
		err = fmt.Errorf("unsupported cell %q", cell)
	}

	if err != nil {
		res.Error = err.Error()
		res.Passed = false
	}
	res.DurationMS = float64(time.Since(start)) / float64(time.Millisecond)
	return res
}

func scopedArtifactPath(base, driver, cell, defaultExt string, multiRun bool) string {
	if base == "" {
		return ""
	}
	cellLower := strings.ToLower(cell)
	if strings.HasSuffix(base, string(os.PathSeparator)) || strings.HasSuffix(base, "/") {
		return filepath.Join(base, fmt.Sprintf("%s.%s%s", driver, cellLower, defaultExt))
	}
	if info, err := os.Stat(base); err == nil && info.IsDir() {
		return filepath.Join(base, fmt.Sprintf("%s.%s%s", driver, cellLower, defaultExt))
	}
	if !multiRun {
		return base
	}
	ext := filepath.Ext(base)
	if ext == "" {
		ext = defaultExt
	}
	stem := strings.TrimSuffix(base, ext)
	return fmt.Sprintf("%s.%s.%s%s", stem, driver, cellLower, ext)
}

// -----------------------------------------------------------------------------
// B1: Idle Multi-Tenant Density (idle-density)
// -----------------------------------------------------------------------------

func runB1IdleDensity(ctx context.Context, drvName string, cfg SuiteConfig, cellDir string) (*B1Result, ClusterTelemetry, error) {
	var sweep []int
	var settleWait, measureWindow time.Duration
	switch cfg.Scale {
	case ScaleFull:
		sweep = []int{1, 100, 500, 2000}
		settleWait = 1200 * time.Millisecond
		measureWindow = 6 * time.Second
	case ScaleMedium:
		sweep = []int{1, 100, 500}
		settleWait = 800 * time.Millisecond
		measureWindow = 3 * time.Second
	default:
		sweep = []int{1, 16}
		settleWait = 450 * time.Millisecond
		measureWindow = 600 * time.Millisecond
	}
	if cfg.PartitionsOverride > 0 {
		sweep = []int{cfg.PartitionsOverride}
	}
	if cfg.DurationOverride > 0 {
		measureWindow = cfg.DurationOverride
	}

	out := &B1Result{Points: make([]B1Point, 0, len(sweep))}
	var lastTel ClusterTelemetry

	for _, parts := range sweep {
		if ctx.Err() != nil {
			return out, lastTel, ctx.Err()
		}
		drv, err := NewDriver(drvName)
		if err != nil {
			return nil, lastTel, err
		}
		s3, err := NewS3Sim(S3SimConfig{PutLatency: 2 * time.Millisecond, GetLatency: 1 * time.Millisecond})
		if err != nil {
			return nil, lastTel, err
		}

		if err := os.MkdirAll(cellDir, 0o755); err != nil {
			_ = s3.Close()
			return nil, lastTel, fmt.Errorf("B1 prepare cell dir: %w", err)
		}
		// Always allocate a fresh suite-owned temp subdir via os.MkdirTemp so
		// cleanup never deletes a pre-existing caller directory.
		subDir, err := os.MkdirTemp(cellDir, fmt.Sprintf("p%d-*", parts))
		if err != nil {
			_ = s3.Close()
			return nil, lastTel, fmt.Errorf("B1 create temp dir: %w", err)
		}
		ccfg := ClusterConfig{
			Nodes:        3,
			Partitions:   parts,
			DataDir:      subDir,
			LinkDelay:    cfg.LinkDelay,
			LinkJitter:   cfg.LinkJitter,
			FSync:        cfg.FSync,
			ObjStoreURL:  s3.URL(),
			S3PutLatency: 2 * time.Millisecond,
			S3GetLatency: 1 * time.Millisecond,
		}
		if err := drv.Start(ctx, ccfg); err != nil {
			_ = drv.Close()
			_ = s3.Close()
			_ = os.RemoveAll(subDir)
			return nil, lastTel, fmt.Errorf("B1 start(%d): %w", parts, err)
		}

		// Touch 5% active partitions (minimum 1) at ~10 ops/s while 95% remain idle.
		activeCount := parts / 20
		if activeCount < 1 {
			activeCount = 1
		}
		// Seed the 5% active slice once while leaving the 95% idle slice untouched.
		for p := 1; p <= activeCount; p++ {
			wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			err := drv.Put(wctx, uint64(p), []byte("seed"), []byte("v0"))
			cancel()
			if err != nil {
				_ = drv.Close()
				_ = s3.Close()
				_ = os.RemoveAll(subDir)
				return nil, lastTel, fmt.Errorf("B1 seed partition %d: %w", p, err)
			}
		}

		// Keep EVERY partition in [1..activeCount] continuously warm at ~10 ops/s
		// per active partition (below Raft's 250-400ms quiescence threshold) using
		// a bounded worker pool (<= 16 goroutines) during BOTH settleWait (while
		// the 95% idle slice quiesces) AND measureWindow!
		workers := activeCount
		if workers > 16 {
			workers = 16
		}
		var (
			activeAttempted atomic.Int64
			activeSucceeded atomic.Int64
			touchedCounts   = make([]atomic.Int64, activeCount)
		)
		runActiveWorkers := func(runCtx context.Context, record bool) {
			var wg sync.WaitGroup
			for w := 0; w < workers; w++ {
				wid := w
				wg.Add(1)
				go func() {
					defer wg.Done()
					var myParts []uint64
					for p := wid + 1; p <= activeCount; p += workers {
						myParts = append(myParts, uint64(p))
					}
					if len(myParts) == 0 {
						return
					}
					seq := 0
					doSweep := func() {
						for _, part := range myParts {
							if runCtx.Err() != nil {
								return
							}
							seq++
							if record {
								activeAttempted.Add(1)
							}
							wctx, cancel := context.WithTimeout(runCtx, 2*time.Second)
							perr := drv.Put(wctx, part, []byte(fmt.Sprintf("k%d", seq%8)), []byte("active-payload"))
							cancel()
							if perr == nil && record {
								activeSucceeded.Add(1)
								touchedCounts[part-1].Add(1)
							}
						}
					}
					// Perform an immediate sweep on window entry so every active
					// partition stays warm even under short DurationOverride windows.
					doSweep()
					tick := time.NewTicker(100 * time.Millisecond)
					defer tick.Stop()
					for {
						select {
						case <-runCtx.Done():
							return
						case <-tick.C:
							doSweep()
						}
					}
				}()
			}
			wg.Wait()
		}

		if settleWait > 0 {
			settleCtx, settleCancel := context.WithTimeout(ctx, settleWait)
			runActiveWorkers(settleCtx, false)
			settleCancel()
		}

		t0, err := drv.Telemetry(ctx)
		if err != nil {
			_ = drv.Close()
			_ = s3.Close()
			_ = os.RemoveAll(subDir)
			return nil, lastTel, err
		}
		wallStart := time.Now()

		measureCtx, measureCancel := context.WithTimeout(ctx, measureWindow)
		runActiveWorkers(measureCtx, true)
		measureCancel()

		wallElapsed := time.Since(wallStart)
		t1, err := drv.Telemetry(ctx)
		_ = drv.Close()
		_ = s3.Close()
		_ = os.RemoveAll(subDir)
		if err != nil {
			return nil, lastTel, err
		}
		lastTel = t1

		sec := wallElapsed.Seconds()
		if sec <= 0 {
			sec = 0.001
		}
		wireDelta := (t1.WireBytesSent - t0.WireBytesSent) + (t1.WireBytesRecv - t0.WireBytesRecv)
		if wireDelta < 0 {
			wireDelta = 0
		}
		cpuDelta := t1.ProcessCPUTime - t0.ProcessCPUTime
		cpuPct := 0.0
		if cpuDelta > 0 {
			cpuPct = 100.0 * cpuDelta.Seconds() / sec
		}

		touched := 0
		for i := range touchedCounts {
			if touchedCounts[i].Load() > 0 {
				touched++
			}
		}
		attempted := int(activeAttempted.Load())
		succeeded := int(activeSucceeded.Load())

		out.Points = append(out.Points, B1Point{
			Partitions:                parts,
			ActivePartitions:          activeCount,
			ActivePartitionsTouched:   touched,
			ActiveWritesAttempted:     attempted,
			ActiveWritesSucceeded:     succeeded,
			RSSMiB:                    float64(t1.RSSBytes) / (1024 * 1024),
			HeapMiB:                   float64(t1.HeapAllocBytes) / (1024 * 1024),
			Goroutines:                t1.Goroutines,
			OpenFDs:                   t1.OpenFDs,
			IdleCPUPct:                cpuPct,
			BackgroundWireBytesPerSec: float64(wireDelta) / sec,
			ActiveGroups:              t1.ActiveGroups,
			QuiescentGroups:           t1.QuiescentGroups,
			StorageLayout:             t1.StorageLayout,
			DiskMiB:                   float64(t1.DiskBytes) / (1024 * 1024),
		})
		if activeCount > 0 && succeeded == 0 {
			return out, lastTel, fmt.Errorf("B1 partitions=%d active slice (%d partitions) succeeded 0/%d measured writes", parts, activeCount, attempted)
		}
	}

	return out, lastTel, nil
}

// -----------------------------------------------------------------------------
// B2: Sustained 3-AZ OLTP (oltp-3az)
// -----------------------------------------------------------------------------

func runB2OLTP3AZ(ctx context.Context, drvName string, cfg SuiteConfig, cellDir string) (*B2Result, ClusterTelemetry, error) {
	parts, writers, readSamples := 4, 8, 40
	dur := 1500 * time.Millisecond
	switch cfg.Scale {
	case ScaleFull:
		parts, writers, readSamples = 32, 32, 500
		dur = 30 * time.Second
	case ScaleMedium:
		parts, writers, readSamples = 16, 16, 200
		dur = 10 * time.Second
	}
	if cfg.PartitionsOverride > 0 {
		parts = cfg.PartitionsOverride
	}
	if cfg.DurationOverride > 0 {
		dur = cfg.DurationOverride
	}
	rtt := cfg.LinkDelay
	if rtt == 0 {
		rtt = 1500 * time.Microsecond
	}
	jitter := cfg.LinkJitter
	if jitter == 0 {
		jitter = 200 * time.Microsecond
	}

	s3, err := NewS3Sim(S3SimConfig{PutLatency: 4 * time.Millisecond, GetLatency: 2 * time.Millisecond})
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = s3.Close() }()

	drv, err := NewDriver(drvName)
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = drv.Close() }()

	ccfg := ClusterConfig{
		Nodes:        3,
		Partitions:   parts,
		DataDir:      cellDir,
		LinkDelay:    rtt,
		LinkJitter:   jitter,
		FSync:        cfg.FSync,
		ObjStoreURL:  s3.URL(),
		S3PutLatency: 4 * time.Millisecond,
		S3GetLatency: 2 * time.Millisecond,
	}
	if err := drv.Start(ctx, ccfg); err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B2 start: %w", err)
	}

	const valBytes = 4096
	payload := bytes.Repeat([]byte("A"), valBytes)

	// Warmup all partitions so elections are settled before timing.
	for p := 1; p <= parts; p++ {
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := drv.Put(wctx, uint64(p), []byte("warm"), payload)
		cancel()
		if err != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B2 warmup partition %d: %w", p, err)
		}
	}

	t0, _ := drv.Telemetry(ctx)
	runCtx, cancelRun := context.WithTimeout(ctx, dur)
	defer cancelRun()

	var (
		mu          sync.Mutex
		writeLats   []time.Duration
		totalWrites atomic.Int64
		writtenKeys []struct {
			part uint64
			key  []byte
		}
		wg sync.WaitGroup
	)
	startTime := time.Now()
	for w := 0; w < writers; w++ {
		workerID := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			localLats := make([]time.Duration, 0, 256)
			var localKeys []struct {
				part uint64
				key  []byte
			}
			seq := 0
			for runCtx.Err() == nil {
				part := uint64(((workerID + seq) % parts) + 1)
				key := []byte(fmt.Sprintf("w%02d-k%06d", workerID, seq))
				seq++
				opCtx, opCancel := context.WithTimeout(runCtx, 5*time.Second)
				opStart := time.Now()
				werr := drv.Put(opCtx, part, key, payload)
				lat := time.Since(opStart)
				opCancel()
				if werr == nil {
					totalWrites.Add(1)
					localLats = append(localLats, lat)
					if len(localKeys) < 32 {
						localKeys = append(localKeys, struct {
							part uint64
							key  []byte
						}{part: part, key: key})
					}
				}
			}
			mu.Lock()
			writeLats = append(writeLats, localLats...)
			writtenKeys = append(writtenKeys, localKeys...)
			mu.Unlock()
		}()
	}
	wg.Wait()
	elapsed := time.Since(startTime)
	t1, _ := drv.Telemetry(ctx)

	if len(writtenKeys) == 0 {
		writtenKeys = append(writtenKeys, struct {
			part uint64
			key  []byte
		}{part: 1, key: []byte("warm")})
	}

	// Measure linearizable vs eventual read latency and verify returned payloads!
	linLats := make([]time.Duration, 0, readSamples)
	evLats := make([]time.Duration, 0, readSamples)
	var (
		linReadErrors     int
		linReadMismatches int
		evReadErrors      int
		evReadMissing     int
		evReadCorrupt     int
	)
	for i := 0; i < readSamples; i++ {
		if ctx.Err() != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B2 read measurement cancelled: %w", ctx.Err())
		}
		target := writtenKeys[i%len(writtenKeys)]
		rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
		rs := time.Now()
		got, found, rerr := drv.Get(rctx, target.part, target.key, ReadLinearizable)
		rlat := time.Since(rs)
		rcancel()
		if rerr != nil {
			linReadErrors++
		} else if !found || !bytes.Equal(got, payload) {
			linReadMismatches++
		} else {
			linLats = append(linLats, rlat)
		}

		ectx, ecancel := context.WithTimeout(ctx, 3*time.Second)
		es := time.Now()
		egot, efound, eerr := drv.Get(ectx, target.part, target.key, ReadEventual)
		elat := time.Since(es)
		ecancel()
		if eerr != nil {
			evReadErrors++
		} else if !efound {
			evReadMissing++
		} else if !bytes.Equal(egot, payload) {
			evReadCorrupt++
		} else {
			evLats = append(evLats, elat)
		}
	}

	sec := elapsed.Seconds()
	if sec <= 0 {
		sec = 0.001
	}
	writes := totalWrites.Load()
	wireSent := t1.WireBytesSent - t0.WireBytesSent
	wireRecv := t1.WireBytesRecv - t0.WireBytesRecv
	if wireSent < 0 {
		wireSent = 0
	}
	if wireRecv < 0 {
		wireRecv = 0
	}
	logicalMB := float64(writes*valBytes) / (1024 * 1024)
	wirePerLogicalMB := 0.0
	if logicalMB > 0 {
		wirePerLogicalMB = float64(wireSent) / logicalMB
	}
	fsyncs := t1.FSyncCount - t0.FSyncCount
	if fsyncs < 0 {
		fsyncs = 0
	}

	b2Res := &B2Result{
		Partitions:                 parts,
		ValueBytes:                 valBytes,
		LinkDelayMS:                float64(rtt) / float64(time.Millisecond),
		FSync:                      cfg.FSync,
		DurationSec:                sec,
		TotalWrites:                writes,
		WriteOpsPerSec:             float64(writes) / sec,
		WriteLatency:               ComputeLatencySummary(writeLats),
		LinearizableReadLat:        ComputeLatencySummary(linLats),
		EventualReadLat:            ComputeLatencySummary(evLats),
		LinearizableReadErrors:     linReadErrors,
		LinearizableReadMismatches: linReadMismatches,
		EventualReadErrors:         evReadErrors,
		EventualReadMismatches:     evReadMissing + evReadCorrupt,
		WireBytesSent:              wireSent,
		WireBytesRecv:              wireRecv,
		WireBytesPerLogicalMB:      wirePerLogicalMB,
		FSyncCount:                 fsyncs,
		FSyncsPerSec:               float64(fsyncs) / sec,
	}
	if linReadMismatches > 0 {
		return b2Res, t1, fmt.Errorf("B2 linearizable read payload mismatch/missing on %d/%d samples", linReadMismatches, readSamples)
	}
	if evReadCorrupt > 0 {
		return b2Res, t1, fmt.Errorf("B2 eventual read corrupt payload mismatch on %d/%d samples", evReadCorrupt, readSamples)
	}
	if len(linLats) == 0 {
		return b2Res, t1, fmt.Errorf("B2 collected 0 valid linearizable read samples (%d errors, %d mismatches)", linReadErrors, linReadMismatches)
	}
	if len(evLats) == 0 {
		return b2Res, t1, fmt.Errorf("B2 collected 0 valid eventual read samples (%d errors, %d missing, %d corrupt)", evReadErrors, evReadMissing, evReadCorrupt)
	}
	return b2Res, t1, nil
}

// -----------------------------------------------------------------------------
// B3: Serverless Object-Store CAS (serverless-cas)
// -----------------------------------------------------------------------------

func runB3ServerlessCAS(ctx context.Context, drvName string, cfg SuiteConfig, cellDir string) (*B3Result, ClusterTelemetry, error) {
	type tierSpec struct {
		name   string
		putLat time.Duration
		getLat time.Duration
	}
	tiers := []tierSpec{
		{name: "s3-express-4ms", putLat: 4 * time.Millisecond, getLat: 2 * time.Millisecond},
		{name: "s3-standard-40ms", putLat: 40 * time.Millisecond, getLat: 20 * time.Millisecond},
	}
	if cfg.S3PutLatency > 0 {
		getLat := cfg.S3GetLatency
		if getLat <= 0 {
			getLat = cfg.S3PutLatency / 2
		}
		tiers = []tierSpec{{
			name:   fmt.Sprintf("custom-%s", cfg.S3PutLatency),
			putLat: cfg.S3PutLatency,
			getLat: getLat,
		}}
	}

	dur := 900 * time.Millisecond
	writers := 8
	switch cfg.Scale {
	case ScaleFull:
		dur = 10 * time.Second
		writers = 32
	case ScaleMedium:
		dur = 3 * time.Second
		writers = 16
	}
	if cfg.DurationOverride > 0 {
		dur = cfg.DurationOverride
	}

	out := &B3Result{Tiers: make([]B3TierResult, 0, len(tiers))}
	var lastTel ClusterTelemetry

	for _, tier := range tiers {
		if ctx.Err() != nil {
			return out, lastTel, ctx.Err()
		}
		s3, err := NewS3Sim(S3SimConfig{
			PutLatency: tier.putLat,
			GetLatency: tier.getLat,
		})
		if err != nil {
			return nil, lastTel, err
		}
		drv, err := NewDriver(drvName)
		if err != nil {
			_ = s3.Close()
			return nil, lastTel, err
		}
		if err := os.MkdirAll(cellDir, 0o755); err != nil {
			_ = s3.Close()
			return nil, lastTel, fmt.Errorf("B3 prepare cell dir: %w", err)
		}
		// Always allocate a fresh suite-owned temp subdir via os.MkdirTemp so
		// cleanup never deletes a pre-existing caller directory.
		subDir, err := os.MkdirTemp(cellDir, fmt.Sprintf("%s-*", tier.name))
		if err != nil {
			_ = s3.Close()
			return nil, lastTel, fmt.Errorf("B3 create temp dir: %w", err)
		}
		ccfg := ClusterConfig{
			Nodes:        3,
			Partitions:   2,
			DataDir:      subDir,
			LinkDelay:    cfg.LinkDelay,
			LinkJitter:   cfg.LinkJitter,
			FSync:        cfg.FSync,
			ObjStoreURL:  s3.URL(),
			S3PutLatency: tier.putLat,
			S3GetLatency: tier.getLat,
			Extra: map[string]string{
				"initial_leader": "1",
				"batch_window":   "5ms",
			},
		}
		if err := drv.Start(ctx, ccfg); err != nil {
			_ = drv.Close()
			_ = s3.Close()
			_ = os.RemoveAll(subDir)
			return nil, lastTel, fmt.Errorf("B3 %s start: %w", tier.name, err)
		}

		// 1. Micro-batched concurrent writes.
		payload := bytes.Repeat([]byte("S"), 1024)
		runCtx, cancelRun := context.WithTimeout(ctx, dur)
		var (
			mu   sync.Mutex
			lats []time.Duration
			ops  atomic.Int64
			wg   sync.WaitGroup
		)
		startW := time.Now()
		for w := 0; w < writers; w++ {
			wid := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				var local []time.Duration
				seq := 0
				for runCtx.Err() == nil {
					k := []byte(fmt.Sprintf("b3-w%d-%d", wid, seq))
					seq++
					opCtx, opCancel := context.WithTimeout(runCtx, 5*time.Second)
					t0 := time.Now()
					werr := drv.Put(opCtx, 1, k, payload)
					d := time.Since(t0)
					opCancel()
					if werr == nil {
						ops.Add(1)
						local = append(local, d)
					}
				}
				mu.Lock()
				lats = append(lats, local...)
				mu.Unlock()
			}()
		}
		wg.Wait()
		cancelRun()
		wElapsed := time.Since(startW).Seconds()
		if wElapsed <= 0 {
			wElapsed = 0.001
		}

		// 2. Conditional CAS contention test (If-None-Match + If-Match -> 412).
		const racers = 8
		cli := NewS3Client(s3.URL())
		var wins, conflicts atomic.Int32
		raceKey := fmt.Sprintf("b3-cas-race/%s/epoch-lock.json", tier.name)
		var cwg sync.WaitGroup
		for i := 0; i < racers; i++ {
			id := i
			cwg.Add(1)
			go func() {
				defer cwg.Done()
				rctx, rcancel := context.WithTimeout(ctx, 5*time.Second)
				defer rcancel()
				_, cerr := cli.PutIfNoneMatch(rctx, raceKey, []byte(fmt.Sprintf(`{"owner":%d}`, id)))
				if cerr == nil {
					wins.Add(1)
				} else if errors.Is(cerr, ErrPreconditionFail) {
					conflicts.Add(1)
				}
			}()
		}
		cwg.Wait()

		// 3. Cold-mount partition handoff latency (KillNode(1) -> write+read on surviving node).
		handoffStart := time.Now()
		if err := drv.KillNode(ctx, 1); err != nil {
			_ = drv.Close()
			_ = s3.Close()
			_ = os.RemoveAll(subDir)
			return nil, lastTel, fmt.Errorf("B3 %s KillNode(1): %w", tier.name, err)
		}
		handoffKey := []byte("b3-handoff-verify")
		handoffVal := []byte("after-handoff")
		handoffDeadline := time.Now().Add(15 * time.Second)
		handoffOK := false
		for time.Now().Before(handoffDeadline) && ctx.Err() == nil {
			hctx, hcancel := context.WithTimeout(ctx, 3*time.Second)
			perr := drv.Put(hctx, 1, handoffKey, handoffVal)
			hcancel()
			if perr == nil {
				gctx, gcancel := context.WithTimeout(ctx, 3*time.Second)
				got, found, gerr := drv.Get(gctx, 1, handoffKey, ReadLinearizable)
				gcancel()
				if gerr == nil && found && bytes.Equal(got, handoffVal) {
					handoffOK = true
					break
				}
			}
			_ = SleepContext(ctx, 15*time.Millisecond)
		}
		handoffMS := float64(time.Since(handoffStart)) / float64(time.Millisecond)
		tel, _ := drv.Telemetry(ctx)
		s3Stats := s3.Stats()
		_ = drv.Close()
		_ = s3.Close()
		_ = os.RemoveAll(subDir)
		lastTel = tel
		if !handoffOK {
			return nil, lastTel, fmt.Errorf("B3 %s cold-mount handoff did not converge within 15s", tier.name)
		}

		tierWrites := ops.Load()
		out.Tiers = append(out.Tiers, B3TierResult{
			TierName:           tier.name,
			S3PutLatencyMS:     float64(tier.putLat) / float64(time.Millisecond),
			S3GetLatencyMS:     float64(tier.getLat) / float64(time.Millisecond),
			WriteOps:           tierWrites,
			WriteOpsPerSec:     float64(tierWrites) / wElapsed,
			WriteLatency:       ComputeLatencySummary(lats),
			ContentionRacers:   racers,
			ContentionWins:     int(wins.Load()),
			Contention412s:     int(conflicts.Load()),
			ColdMountHandoffMS: handoffMS,
			S3Stats:            s3Stats,
		})
		if tierWrites <= 0 {
			return out, lastTel, fmt.Errorf("B3 %s timed workload recorded 0 successful writes", tier.name)
		}
	}

	return out, lastTel, nil
}

// -----------------------------------------------------------------------------
// B4: Mass Leader Failover & Linearizability (mass-failover)
// -----------------------------------------------------------------------------

func runB4MassFailover(ctx context.Context, drvName string, cfg SuiteConfig, cellDir, autoDumpVizDir string, multiDriver bool) (*B4Result, ClusterTelemetry, error) {
	parts, writers := 16, 8
	preFaultDur := 450 * time.Millisecond
	switch cfg.Scale {
	case ScaleFull:
		parts, writers = 500, 32
		preFaultDur = 5 * time.Second
	case ScaleMedium:
		parts, writers = 100, 16
		preFaultDur = 2 * time.Second
	}
	if cfg.PartitionsOverride > 0 {
		parts = cfg.PartitionsOverride
	}
	if cfg.DurationOverride > 0 {
		preFaultDur = cfg.DurationOverride
	}

	s3, err := NewS3Sim(S3SimConfig{PutLatency: 3 * time.Millisecond, GetLatency: 1 * time.Millisecond})
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = s3.Close() }()

	drv, err := NewDriver(drvName)
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = drv.Close() }()

	ccfg := ClusterConfig{
		Nodes:        3,
		Partitions:   parts,
		DataDir:      cellDir,
		LinkDelay:    cfg.LinkDelay,
		LinkJitter:   cfg.LinkJitter,
		FSync:        cfg.FSync,
		ObjStoreURL:  s3.URL(),
		S3PutLatency: 3 * time.Millisecond,
		S3GetLatency: 1 * time.Millisecond,
		Extra: map[string]string{
			"initial_leader": "1",
		},
	}
	if err := drv.Start(ctx, ccfg); err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B4 start: %w", err)
	}

	history := NewHistoryRecorder(parts * 8)

	// Seed every partition once while node 1 is healthy so every partition has
	// committed state before failover.
	for p := 1; p <= parts; p++ {
		key := "seed"
		val := fmt.Sprintf("init-p%d", p)
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		sNS := time.Now().UnixNano()
		perr := drv.Put(wctx, uint64(p), []byte(key), []byte(val))
		eNS := time.Now().UnixNano()
		cancel()
		if perr != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B4 seed partition %d: %w", p, perr)
		}
		history.Record(OpRecord{
			ClientID:  0,
			Partition: uint64(p),
			Key:       key,
			Kind:      OpPut,
			InVal:     val,
			StartNS:   sNS,
			EndNS:     eNS,
			Outcome:   OutcomeOK,
		})
	}

	// Verify initial_leader=1 actually placed partition leaders on node 1
	// BEFORE killing node 1 so B4 genuinely exercises mass leader failover!
	if ld, ok := drv.(LeaderAwareDriver); ok {
		leadersOnNode1 := 0
		for p := 1; p <= parts; p++ {
			if lid, found := ld.LeaderNode(uint64(p)); found && lid == 1 {
				leadersOnNode1++
			}
		}
		if leadersOnNode1 < parts {
			return nil, ClusterTelemetry{}, fmt.Errorf("B4 initial_leader=1 check failed: only %d/%d partitions led by node 1 before KillNode(1)", leadersOnNode1, parts)
		}
	}

	// Start active writers across partitions while injecting KillNode(1).
	stopWriters := make(chan struct{})
	var (
		wg         sync.WaitGroup
		touchedMu  sync.Mutex
		touchedMap = make(map[partitionKey]struct{}, parts*2)
	)
	for p := 1; p <= parts; p++ {
		touchedMap[partitionKey{partition: uint64(p), key: "seed"}] = struct{}{}
	}

	for w := 0; w < writers; w++ {
		clientID := w + 1
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.JepsenSeed + int64(clientID)*17))
			seq := 0
			for {
				select {
				case <-stopWriters:
					return
				case <-ctx.Done():
					return
				default:
				}
				part := uint64(rng.Intn(parts) + 1)
				key := fmt.Sprintf("k%d", rng.Intn(4))
				val := fmt.Sprintf("c%d-s%d", clientID, seq)
				seq++

				touchedMu.Lock()
				touchedMap[partitionKey{partition: part, key: key}] = struct{}{}
				touchedMu.Unlock()

				opCtx, opCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
				sNS := time.Now().UnixNano()
				perr := drv.Put(opCtx, part, []byte(key), []byte(val))
				eNS := time.Now().UnixNano()
				opCancel()

				outcome := classifyWriteOutcome(perr)
				history.Record(OpRecord{
					ClientID:  clientID,
					Partition: part,
					Key:       key,
					Kind:      OpPut,
					InVal:     val,
					StartNS:   sNS,
					EndNS:     eNS,
					Outcome:   outcome,
				})
			}
		}()
	}

	_ = SleepContext(ctx, preFaultDur)

	// Kill node 1 (mass leader loss!) and measure time until every partition is writable again.
	history.RecordNemesis(NemesisEvent{
		TimeNS: time.Now().UnixNano(),
		Action: "kill-node",
		Phase:  "start",
		Detail: "node=1",
	})
	killTime := time.Now()
	if err := drv.KillNode(ctx, 1); err != nil {
		close(stopWriters)
		wg.Wait()
		return nil, ClusterTelemetry{}, fmt.Errorf("B4 KillNode(1): %w", err)
	}

	// Probe all partitions concurrently for post-failover writability to measure RTO99.
	rtoDurations := make([]time.Duration, parts)
	recovered := make([]bool, parts)
	var probeWG sync.WaitGroup
	sem := make(chan struct{}, 32)
	for p := 1; p <= parts; p++ {
		partID := uint64(p)
		idx := p - 1
		probeWG.Add(1)
		go func() {
			defer probeWG.Done()
			sem <- struct{}{}
			defer func() { <-sem }()
			probeKey := "failover-probe"
			probeVal := fmt.Sprintf("post-kill-p%d", partID)
			deadline := time.Now().Add(20 * time.Second)
			for time.Now().Before(deadline) && ctx.Err() == nil {
				pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
				sNS := time.Now().UnixNano()
				perr := drv.Put(pctx, partID, []byte(probeKey), []byte(probeVal))
				eNS := time.Now().UnixNano()
				pcancel()
				if perr == nil {
					rtoDurations[idx] = time.Since(killTime)
					recovered[idx] = true
					history.Record(OpRecord{
						ClientID:  1000 + int(partID),
						Partition: partID,
						Key:       probeKey,
						Kind:      OpPut,
						InVal:     probeVal,
						StartNS:   sNS,
						EndNS:     eNS,
						Outcome:   OutcomeOK,
					})
					touchedMu.Lock()
					touchedMap[partitionKey{partition: partID, key: probeKey}] = struct{}{}
					touchedMu.Unlock()
					return
				}
				history.Record(OpRecord{
					ClientID:  1000 + int(partID),
					Partition: partID,
					Key:       probeKey,
					Kind:      OpPut,
					InVal:     probeVal,
					StartNS:   sNS,
					EndNS:     eNS,
					Outcome:   classifyWriteOutcome(perr),
				})
				_ = SleepContext(ctx, 15*time.Millisecond)
			}
		}()
	}
	probeWG.Wait()

	close(stopWriters)
	wg.Wait()

	// Final linearizable verification sweep across every touched (partition, key)
	// strictly after all writers have stopped. Every touched key MUST succeed
	// with a linearizable observation; unreachable reads fail B4 rather than
	// being silently dropped as OutcomeAmbiguous.
	touchedKeys := make([]partitionKey, 0, len(touchedMap))
	for pk := range touchedMap {
		touchedKeys = append(touchedKeys, pk)
	}
	sort.Slice(touchedKeys, func(i, j int) bool {
		if touchedKeys[i].partition != touchedKeys[j].partition {
			return touchedKeys[i].partition < touchedKeys[j].partition
		}
		return touchedKeys[i].key < touchedKeys[j].key
	})
	var (
		finalReadFailures int
		firstReadErr      error
	)
	for _, pk := range touchedKeys {
		if ctx.Err() != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B4 final linearizable verification cancelled: %w", ctx.Err())
		}
		var (
			val   []byte
			found bool
			gerr  error
			sNS   int64
			eNS   int64
		)
		deadline := time.Now().Add(finalReadRetryTimeoutB4)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			gctx, gcancel := context.WithTimeout(ctx, 2*time.Second)
			sNS = time.Now().UnixNano()
			val, found, gerr = drv.Get(gctx, pk.partition, []byte(pk.key), ReadLinearizable)
			eNS = time.Now().UnixNano()
			gcancel()
			if gerr == nil {
				break
			}
			_ = SleepContext(ctx, 25*time.Millisecond)
		}
		if ctx.Err() != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B4 final linearizable verification cancelled: %w", ctx.Err())
		}
		if gerr != nil {
			finalReadFailures++
			if firstReadErr == nil {
				firstReadErr = fmt.Errorf("p%d/%s: %w", pk.partition, pk.key, gerr)
			}
			history.Record(OpRecord{
				ClientID:  9999,
				Partition: pk.partition,
				Key:       pk.key,
				Kind:      OpGet,
				StartNS:   sNS,
				EndNS:     eNS,
				Outcome:   OutcomeErr,
			})
			continue
		}
		history.Record(OpRecord{
			ClientID:  9999,
			Partition: pk.partition,
			Key:       pk.key,
			Kind:      OpGet,
			OutVal:    string(val),
			OutFound:  found,
			StartNS:   sNS,
			EndNS:     eNS,
			Outcome:   OutcomeOK,
		})
	}

	var okRTO []time.Duration
	for i, ok := range recovered {
		if ok {
			okRTO = append(okRTO, rtoDurations[i])
		}
	}
	rtoLat := ComputeLatencySummary(okRTO)
	tel, _ := drv.Telemetry(ctx)

	vizPath := scopedArtifactPath(cfg.JepsenVizPath, drvName, "B4", ".html", multiDriver)
	linRes := VerifyLinearizabilityWithOptions(history.Snapshot(), VerifyOptions{
		Timeout:        30 * time.Second,
		VizPath:        vizPath,
		AutoDumpVizDir: autoDumpVizDir,
		Label:          fmt.Sprintf("%s-b4", drvName),
	})

	if vizPath != "" && linRes.VizError != "" {
		return nil, tel, fmt.Errorf("B4 write Porcupine viz: %s", linRes.VizError)
	}

	ednPath := ""
	if cfg.JepsenEDNPath != "" {
		ednPath = scopedArtifactPath(cfg.JepsenEDNPath, drvName, "B4", ".edn", multiDriver)
		if err := WriteJepsenEDNFile(ednPath, history.Snapshot(), history.SnapshotNemesis()); err != nil {
			return nil, tel, fmt.Errorf("B4 write EDN %q: %w", ednPath, err)
		}
	}

	b4Res := &B4Result{
		Partitions:          parts,
		KilledNodeID:        1,
		PartitionsRecovered: len(okRTO),
		FailoverRTO50MS:     rtoLat.P50MS,
		FailoverRTO99MS:     rtoLat.P99MS,
		FailoverRTOMaxMS:    rtoLat.MaxMS,
		FinalReadsFailed:    finalReadFailures,
		Linearizability:     linRes,
		EDNPath:             ednPath,
		VizPath:             linRes.VizPath,
	}
	if finalReadFailures > 0 {
		return b4Res, tel, fmt.Errorf("B4 final linearizable verification failed on %d/%d keys (first: %v)", finalReadFailures, len(touchedKeys), firstReadErr)
	}
	return b4Res, tel, nil
}

// -----------------------------------------------------------------------------
// B5: Snapshot & Lagging Replica Catch-Up (snapshot-catchup)
// -----------------------------------------------------------------------------

func runB5SnapshotCatchup(ctx context.Context, drvName string, cfg SuiteConfig, cellDir string) (*B5Result, ClusterTelemetry, error) {
	burstKeys := 128
	switch cfg.Scale {
	case ScaleFull:
		burstKeys = 4096
	case ScaleMedium:
		burstKeys = 1024
	}

	s3, err := NewS3Sim(S3SimConfig{PutLatency: 3 * time.Millisecond, GetLatency: 1 * time.Millisecond})
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = s3.Close() }()

	drv, err := NewDriver(drvName)
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = drv.Close() }()

	ccfg := ClusterConfig{
		Nodes:        3,
		Partitions:   1,
		DataDir:      cellDir,
		LinkDelay:    cfg.LinkDelay,
		LinkJitter:   cfg.LinkJitter,
		FSync:        cfg.FSync,
		ObjStoreURL:  s3.URL(),
		S3PutLatency: 3 * time.Millisecond,
		S3GetLatency: 1 * time.Millisecond,
		Extra: map[string]string{
			"initial_leader": "1",
		},
	}
	if err := drv.Start(ctx, ccfg); err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B5 start: %w", err)
	}

	// Ensure initial leader is elected and healthy on node 1 before isolating node 3.
	if err := drv.Put(ctx, 1, []byte("b5-init"), []byte("ok")); err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B5 init put: %w", err)
	}

	// Isolate a lagging follower (prefer node 3, avoiding the active leader).
	laggingNode := 3
	if ld, ok := drv.(LeaderAwareDriver); ok {
		if leaderID, found := ld.LeaderNode(1); found && leaderID == laggingNode {
			laggingNode = 2
		}
	}
	if err := drv.PartitionNode(laggingNode); err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B5 PartitionNode(%d): %w", laggingNode, err)
	}

	// Write burst of 4 KiB values while node 3 is partitioned.
	valPayload := bytes.Repeat([]byte("B"), 4096)
	for i := 0; i < burstKeys; i++ {
		k := []byte(fmt.Sprintf("burst-%05d", i))
		wctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		err := drv.Put(wctx, 1, k, valPayload)
		cancel()
		if err != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B5 burst put %d: %w", i, err)
		}
	}

	// Start foreground writers concurrently during snapshot publish & replica catch-up.
	stopFG := make(chan struct{})
	var (
		fgMu    sync.Mutex
		fgLats  []time.Duration
		fgOps   atomic.Int64
		fgWG    sync.WaitGroup
		fgStart = time.Now()
	)
	for w := 0; w < 4; w++ {
		wid := w
		fgWG.Add(1)
		go func() {
			defer fgWG.Done()
			var local []time.Duration
			seq := 0
			for {
				select {
				case <-stopFG:
					fgMu.Lock()
					fgLats = append(fgLats, local...)
					fgMu.Unlock()
					return
				default:
				}
				k := []byte(fmt.Sprintf("fg-%d-%d", wid, seq))
				seq++
				opCtx, opCancel := context.WithTimeout(ctx, 3*time.Second)
				t0 := time.Now()
				werr := drv.Put(opCtx, 1, k, valPayload)
				d := time.Since(t0)
				opCancel()
				if werr == nil {
					fgOps.Add(1)
					local = append(local, d)
				}
			}
		}()
	}

	// Trigger snapshot publish + heal + lagging replica rejoin under concurrent writes.
	snapCtx, snapCancel := context.WithTimeout(ctx, 60*time.Second)
	snapStart := time.Now()
	snapRes, err := drv.TriggerSnapshotAndRejoin(snapCtx, 1, laggingNode)
	catchupWall := time.Since(snapStart)
	snapCancel()

	close(stopFG)
	fgWG.Wait()
	fgElapsed := time.Since(fgStart).Seconds()
	if fgElapsed <= 0 {
		fgElapsed = 0.001
	}
	if err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B5 TriggerSnapshotAndRejoin: %w", err)
	}

	// Verify burst keys remain readable and intact after snapshot & catch-up,
	// checking BOTH linearizable reads AND direct reads on the recovered lagging
	// replica itself when supported by the driver.
	rv, hasReplicaVerify := drv.(ReplicaVerifyDriver)
	verified := 0
	for i := 0; i < burstKeys; i++ {
		k := []byte(fmt.Sprintf("burst-%05d", i))
		gctx, gcancel := context.WithTimeout(ctx, 3*time.Second)
		got, found, gerr := drv.Get(gctx, 1, k, ReadLinearizable)
		gcancel()
		if gerr != nil || !found || !bytes.Equal(got, valPayload) {
			continue
		}
		if hasReplicaVerify {
			rctx, rcancel := context.WithTimeout(ctx, 3*time.Second)
			rgot, rfound, rerr := rv.GetFromNode(rctx, laggingNode, 1, k)
			rcancel()
			if rerr != nil || !rfound || !bytes.Equal(rgot, valPayload) {
				continue
			}
		}
		verified++
	}

	tel, _ := drv.Telemetry(ctx)
	return &B5Result{
		Partition:                1,
		LaggingNodeID:            laggingNode,
		BurstKeys:                burstKeys,
		CatchupWallMS:            float64(catchupWall) / float64(time.Millisecond),
		SnapshotBytes:            snapRes.SnapshotBytes,
		WireBytes:                snapRes.WireBytes,
		ReplayEntries:            snapRes.ReplayEntries,
		ForegroundWriteOps:       fgOps.Load(),
		ForegroundWriteOpsPerSec: float64(fgOps.Load()) / fgElapsed,
		ForegroundWriteLatency:   ComputeLatencySummary(fgLats),
		VerifiedKeys:             verified,
	}, tel, nil
}

// -----------------------------------------------------------------------------
// B6: Jepsen Nemesis Linearizability Campaign (jepsen-nemesis)
// -----------------------------------------------------------------------------

func runB6JepsenNemesis(ctx context.Context, drvName string, cfg SuiteConfig, cellDir, autoDumpVizDir string, multiDriver bool) (*B6Result, ClusterTelemetry, error) {
	nodes, parts, clients := 3, 4, 6
	nemCfg := NemesisConfig{
		Seed:           cfg.JepsenSeed,
		Nodes:          nodes,
		Partitions:     parts,
		FaultDuration:  nemesisFaultDurSmokeB6,
		RecoveryWindow: nemesisRecovDurSmokeB6,
		Steps:          5,
		Actions: []NemesisAction{
			NemesisPartitionOne,
			NemesisPartitionMajoritiesRing,
			NemesisKillLeader,
			NemesisPauseNode,
			NemesisS3Fault,
		},
	}
	switch cfg.Scale {
	case ScaleFull:
		nodes, parts, clients = 5, 16, 16
		nemCfg.Nodes = nodes
		nemCfg.Partitions = parts
		nemCfg.FaultDuration = 1000 * time.Millisecond
		nemCfg.RecoveryWindow = 1000 * time.Millisecond
		nemCfg.Steps = 16
		nemCfg.Actions = DefaultNemesisCatalog()
	case ScaleMedium:
		nodes, parts, clients = 3, 8, 10
		nemCfg.Nodes = nodes
		nemCfg.Partitions = parts
		nemCfg.FaultDuration = 400 * time.Millisecond
		nemCfg.RecoveryWindow = 400 * time.Millisecond
		nemCfg.Steps = 8
		nemCfg.Actions = DefaultNemesisCatalog()
	}
	if cfg.PartitionsOverride > 0 {
		parts = cfg.PartitionsOverride
		nemCfg.Partitions = parts
	}

	s3, err := NewS3Sim(S3SimConfig{PutLatency: 3 * time.Millisecond, GetLatency: 1 * time.Millisecond})
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = s3.Close() }()

	drv, err := NewDriver(drvName)
	if err != nil {
		return nil, ClusterTelemetry{}, err
	}
	defer func() { _ = drv.Close() }()

	ccfg := ClusterConfig{
		Nodes:        nodes,
		Partitions:   parts,
		DataDir:      cellDir,
		LinkDelay:    cfg.LinkDelay,
		LinkJitter:   cfg.LinkJitter,
		FSync:        cfg.FSync,
		ObjStoreURL:  s3.URL(),
		S3PutLatency: 3 * time.Millisecond,
		S3GetLatency: 1 * time.Millisecond,
	}
	if err := drv.Start(ctx, ccfg); err != nil {
		return nil, ClusterTelemetry{}, fmt.Errorf("B6 start: %w", err)
	}

	history := NewHistoryRecorder(2048)
	startTime := time.Now()

	stopClients := make(chan struct{})
	var (
		wg         sync.WaitGroup
		touchedMu  sync.Mutex
		touchedMap = make(map[partitionKey]struct{}, parts*4)
	)

	// Launch concurrent Jepsen client workers issuing Put / Delete / CAS / Linearizable Get.
	casDrv, hasCAS := drv.(CASDriver)
	for c := 0; c < clients; c++ {
		clientID := c
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := rand.New(rand.NewSource(cfg.JepsenSeed + int64(clientID+1)*97))
			seq := 0
			lastSeen := make(map[partitionKey]string)
			for {
				select {
				case <-stopClients:
					return
				case <-ctx.Done():
					return
				default:
				}
				part := uint64(rng.Intn(parts) + 1)
				key := fmt.Sprintf("jk%d", rng.Intn(4))
				pk := partitionKey{partition: part, key: key}
				roll := rng.Intn(100)

				touchedMu.Lock()
				touchedMap[pk] = struct{}{}
				touchedMu.Unlock()

				opCtx, opCancel := context.WithTimeout(ctx, 1200*time.Millisecond)
				sNS := time.Now().UnixNano()
				switch {
				case roll < 40:
					val := fmt.Sprintf("v-c%d-%d", clientID, seq)
					seq++
					perr := drv.Put(opCtx, part, []byte(key), []byte(val))
					eNS := time.Now().UnixNano()
					if perr == nil {
						lastSeen[pk] = val
					}
					history.Record(OpRecord{
						ClientID:  clientID,
						Partition: part,
						Key:       key,
						Kind:      OpPut,
						InVal:     val,
						StartNS:   sNS,
						EndNS:     eNS,
						Outcome:   classifyWriteOutcome(perr),
					})
				case hasCAS && roll < 58:
					expVal, expFound := lastSeen[pk]
					newVal := fmt.Sprintf("cas-c%d-%d", clientID, seq)
					seq++
					swapped, actualVal, actualFound, cerr := casDrv.CAS(opCtx, part, []byte(key), expFound, []byte(expVal), []byte(newVal))
					eNS := time.Now().UnixNano()
					var outVal string
					var outFound bool
					if cerr == nil {
						outVal = string(actualVal)
						outFound = actualFound
						if swapped {
							lastSeen[pk] = newVal
						} else if actualFound {
							lastSeen[pk] = string(actualVal)
						} else {
							delete(lastSeen, pk)
						}
					}
					history.Record(OpRecord{
						ClientID:      clientID,
						Partition:     part,
						Key:           key,
						Kind:          OpCAS,
						ExpectedFound: expFound,
						ExpectedVal:   expVal,
						InVal:         newVal,
						CASOK:         swapped,
						OutVal:        outVal,
						OutFound:      outFound,
						StartNS:       sNS,
						EndNS:         eNS,
						Outcome:       classifyWriteOutcome(cerr),
					})
				case roll < 68:
					derr := drv.Delete(opCtx, part, []byte(key))
					eNS := time.Now().UnixNano()
					if derr == nil {
						delete(lastSeen, pk)
					}
					history.Record(OpRecord{
						ClientID:  clientID,
						Partition: part,
						Key:       key,
						Kind:      OpDelete,
						StartNS:   sNS,
						EndNS:     eNS,
						Outcome:   classifyWriteOutcome(derr),
					})
				default:
					val, found, gerr := drv.Get(opCtx, part, []byte(key), ReadLinearizable)
					eNS := time.Now().UnixNano()
					outcome := OutcomeOK
					if gerr != nil {
						outcome = OutcomeAmbiguous
					} else if found {
						lastSeen[pk] = string(val)
					} else {
						delete(lastSeen, pk)
					}
					history.Record(OpRecord{
						ClientID:  clientID,
						Partition: part,
						Key:       key,
						Kind:      OpGet,
						OutVal:    string(val),
						OutFound:  found,
						StartNS:   sNS,
						EndNS:     eNS,
						Outcome:   outcome,
					})
				}
				opCancel()
				_ = SleepContext(ctx, 5*time.Millisecond)
			}
		}()
	}

	// Execute deterministic Jepsen nemesis schedule while clients run.
	nemSummary := RunNemesisSchedule(ctx, drv, s3, history, nemCfg)

	// Allow post-heal client operations briefly before quiescing clients.
	_ = SleepContext(ctx, 200*time.Millisecond)
	close(stopClients)
	wg.Wait()

	// Count committed mutations executed during the nemesis campaign itself so
	// a driver that rejects every mutation cannot pass vacuously.
	campaignCommittedWrites := 0
	for _, r := range history.Snapshot() {
		if r.Outcome == OutcomeOK && (r.Kind == OpPut || r.Kind == OpDelete || (r.Kind == OpCAS && r.CASOK)) {
			campaignCommittedWrites++
		}
	}

	// Final linearizable verification sweep across every touched key. Every
	// touched key MUST produce a valid linearizable read after heal; any
	// context cancellation or unreachable read fails B6.
	touchedKeys := make([]partitionKey, 0, len(touchedMap))
	for pk := range touchedMap {
		touchedKeys = append(touchedKeys, pk)
	}
	sort.Slice(touchedKeys, func(i, j int) bool {
		if touchedKeys[i].partition != touchedKeys[j].partition {
			return touchedKeys[i].partition < touchedKeys[j].partition
		}
		return touchedKeys[i].key < touchedKeys[j].key
	})
	var (
		finalReadFailures int
		firstReadErr      error
	)
	for _, pk := range touchedKeys {
		if ctx.Err() != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B6 final linearizable verification cancelled: %w", ctx.Err())
		}
		var (
			val   []byte
			found bool
			gerr  error
			sNS   int64
			eNS   int64
		)
		// Retry briefly after heal so Raft election / cold-mount recovery settles.
		deadline := time.Now().Add(finalReadRetryTimeoutB6)
		for time.Now().Before(deadline) && ctx.Err() == nil {
			gctx, gcancel := context.WithTimeout(ctx, 2*time.Second)
			sNS = time.Now().UnixNano()
			val, found, gerr = drv.Get(gctx, pk.partition, []byte(pk.key), ReadLinearizable)
			eNS = time.Now().UnixNano()
			gcancel()
			if gerr == nil {
				break
			}
			_ = SleepContext(ctx, 25*time.Millisecond)
		}
		if ctx.Err() != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B6 final linearizable verification cancelled: %w", ctx.Err())
		}
		if gerr != nil {
			finalReadFailures++
			if firstReadErr == nil {
				firstReadErr = fmt.Errorf("p%d/%s: %w", pk.partition, pk.key, gerr)
			}
			history.Record(OpRecord{
				ClientID:  clients + 1,
				Partition: pk.partition,
				Key:       pk.key,
				Kind:      OpGet,
				StartNS:   sNS,
				EndNS:     eNS,
				Outcome:   OutcomeErr,
			})
			continue
		}
		history.Record(OpRecord{
			ClientID:  clients + 1,
			Partition: pk.partition,
			Key:       pk.key,
			Kind:      OpGet,
			OutVal:    string(val),
			OutFound:  found,
			StartNS:   sNS,
			EndNS:     eNS,
			Outcome:   OutcomeOK,
		})
	}

	// Post-heal mutation progress check: verify the healed cluster accepts a
	// fresh Put and immediately serves it back via linearizable Get.
	postHealProgressOK := false
	var postHealErr error
	if finalReadFailures == 0 {
		probeKey := "b6-post-heal-progress"
		probeVal := fmt.Sprintf("healed-%d", cfg.JepsenSeed)
		probeDeadline := time.Now().Add(finalReadRetryTimeoutB6)
		for time.Now().Before(probeDeadline) && ctx.Err() == nil {
			pctx, pcancel := context.WithTimeout(ctx, 2*time.Second)
			psNS := time.Now().UnixNano()
			perr := drv.Put(pctx, 1, []byte(probeKey), []byte(probeVal))
			peNS := time.Now().UnixNano()
			pcancel()
			if perr != nil {
				postHealErr = fmt.Errorf("post-heal Put: %w", perr)
				history.Record(OpRecord{
					ClientID:  clients + 2,
					Partition: 1,
					Key:       probeKey,
					Kind:      OpPut,
					InVal:     probeVal,
					StartNS:   psNS,
					EndNS:     peNS,
					Outcome:   classifyWriteOutcome(perr),
				})
				_ = SleepContext(ctx, 25*time.Millisecond)
				continue
			}
			history.Record(OpRecord{
				ClientID:  clients + 2,
				Partition: 1,
				Key:       probeKey,
				Kind:      OpPut,
				InVal:     probeVal,
				StartNS:   psNS,
				EndNS:     peNS,
				Outcome:   OutcomeOK,
			})

			gctx, gcancel := context.WithTimeout(ctx, 2*time.Second)
			gsNS := time.Now().UnixNano()
			got, found, gerr := drv.Get(gctx, 1, []byte(probeKey), ReadLinearizable)
			geNS := time.Now().UnixNano()
			gcancel()
			if gerr != nil {
				postHealErr = fmt.Errorf("post-heal Get: %w", gerr)
				history.Record(OpRecord{
					ClientID:  clients + 2,
					Partition: 1,
					Key:       probeKey,
					Kind:      OpGet,
					StartNS:   gsNS,
					EndNS:     geNS,
					Outcome:   OutcomeErr,
				})
				_ = SleepContext(ctx, 25*time.Millisecond)
				continue
			}
			history.Record(OpRecord{
				ClientID:  clients + 2,
				Partition: 1,
				Key:       probeKey,
				Kind:      OpGet,
				OutVal:    string(got),
				OutFound:  found,
				StartNS:   gsNS,
				EndNS:     geNS,
				Outcome:   OutcomeOK,
			})
			if !found || string(got) != probeVal {
				postHealErr = fmt.Errorf("post-heal Get mismatch: got=(%v,%q) want=(true,%q)", found, string(got), probeVal)
				break
			}
			postHealProgressOK = true
			postHealErr = nil
			break
		}
		if ctx.Err() != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B6 post-heal mutation progress check cancelled: %w", ctx.Err())
		}
		if !postHealProgressOK && postHealErr == nil {
			postHealErr = errors.New("post-heal Put+Get timed out")
		}
	}

	vizPath := scopedArtifactPath(cfg.JepsenVizPath, drvName, "B6", ".html", multiDriver)
	linRes := VerifyLinearizabilityWithOptions(history.Snapshot(), VerifyOptions{
		Timeout:        30 * time.Second,
		VizPath:        vizPath,
		AutoDumpVizDir: autoDumpVizDir,
		Label:          fmt.Sprintf("%s-b6-seed%d", drvName, cfg.JepsenSeed),
	})

	if vizPath != "" && linRes.VizError != "" {
		return nil, ClusterTelemetry{}, fmt.Errorf("B6 write Porcupine viz: %s", linRes.VizError)
	}

	ednPath := ""
	if cfg.JepsenEDNPath != "" {
		ednPath = scopedArtifactPath(cfg.JepsenEDNPath, drvName, "B6", ".edn", multiDriver)
		if err := WriteJepsenEDNFile(ednPath, history.Snapshot(), history.SnapshotNemesis()); err != nil {
			return nil, ClusterTelemetry{}, fmt.Errorf("B6 write EDN %q: %w", ednPath, err)
		}
	}

	tel, _ := drv.Telemetry(ctx)
	b6Res := &B6Result{
		Nodes:              nodes,
		Partitions:         parts,
		Clients:            clients,
		FinalReadsFailed:   finalReadFailures,
		PostHealProgressOK: postHealProgressOK,
		Nemesis:            nemSummary,
		Linearizability:    linRes,
		EDNPath:            ednPath,
		VizPath:            linRes.VizPath,
		DurationSec:        time.Since(startTime).Seconds(),
	}
	if finalReadFailures > 0 {
		return b6Res, tel, fmt.Errorf("B6 final linearizable verification failed on %d/%d keys (first: %v)", finalReadFailures, len(touchedKeys), firstReadErr)
	}
	if campaignCommittedWrites == 0 {
		return b6Res, tel, errors.New("B6 campaign recorded 0 committed writes")
	}
	if !postHealProgressOK {
		return b6Res, tel, fmt.Errorf("B6 post-heal mutation progress check failed: %v", postHealErr)
	}
	return b6Res, tel, nil
}

func classifyWriteOutcome(err error) OpOutcome {
	if err == nil {
		return OutcomeOK
	}
	if errors.Is(err, ErrPreconditionFail) {
		return OutcomeErr
	}
	return OutcomeAmbiguous
}
