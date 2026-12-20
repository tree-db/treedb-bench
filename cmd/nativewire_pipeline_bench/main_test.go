package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestNativewirePipelineBenchSmoke(t *testing.T) {
	cfg := benchConfig{
		Datasets: []datasetSpec{
			{Name: "smoke_256", Docs: 256, PadBytes: 960},
		},
		Depths:    []int{1, 8},
		Conns:     []int{1, 4},
		BatchSize: 4,
		Warmup:    25 * time.Millisecond,
		Duration:  100 * time.Millisecond,
	}

	rep, err := runBenchmark(cfg)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	wantRows := len(cfg.Datasets) * len(cfg.Conns) * len(cfg.Depths)
	if len(rep.Rows) != wantRows {
		t.Fatalf("rows=%d want %d", len(rep.Rows), wantRows)
	}
	for _, r := range rep.Rows {
		if r.Errors != 0 {
			t.Fatalf("row %+v had %d errors", r, r.Errors)
		}
		if r.Requests == 0 || r.Docs != r.Requests*uint64(cfg.BatchSize) {
			t.Fatalf("row %+v invalid counts", r)
		}
		if r.ReqPerSec <= 0 || r.OpsPerSec <= 0 || r.DocsPerSec <= 0 {
			t.Fatalf("row %+v non-positive throughput", r)
		}
		if !(r.WaveP50Us > 0 && r.WaveP50Us <= r.WaveP95Us && r.WaveP95Us <= r.WaveP99Us) {
			t.Fatalf("row %+v invalid latency percentiles: p50=%.2f p95=%.2f p99=%.2f",
				r, r.WaveP50Us, r.WaveP95Us, r.WaveP99Us)
		}
	}

	rawJSON, err := json.MarshalIndent(rep, "", "  ")
	if err != nil {
		t.Fatalf("json.MarshalIndent: %v", err)
	}
	var decoded benchReport
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("json.Unmarshal: %v", err)
	}
	if len(decoded.Rows) != wantRows {
		t.Fatalf("decoded rows=%d want %d", len(decoded.Rows), wantRows)
	}

	md := renderMarkdown(rep)
	if !strings.Contains(md, "| Dataset |") || !strings.Contains(md, "smoke_256") {
		t.Fatalf("markdown missing expected table/dataset:\n%s", md)
	}
}

func TestReservoirSamplingRetainsEarlySamples(t *testing.T) {
	const (
		maxSamples = maxSamplesPerWorker
		totalObs   = 200_000
	)
	samples := make([]int64, 0, maxSamples)
	rng := uint64(0x9e3779b97f4a7c15)
	for i := uint64(1); i <= totalObs; i++ {
		samples = recordReservoirSample(samples, i, maxSamples, &rng, int64(i))
	}
	if len(samples) != maxSamples {
		t.Fatalf("len(samples)=%d want %d", len(samples), maxSamples)
	}
	var earlyQuarter int
	for _, v := range samples {
		if v <= totalObs/4 {
			earlyQuarter++
		}
	}
	// Expected ~25% (~2048); allow wide deterministic sanity band [15%, 35%].
	if earlyQuarter < maxSamples*15/100 || earlyQuarter > maxSamples*35/100 {
		t.Fatalf("earlyQuarter=%d/%d (%.1f%%), want uniform ~25%%",
			earlyQuarter, maxSamples, 100.0*float64(earlyQuarter)/float64(maxSamples))
	}
}

func TestWeightedLatencyPercentilesUnbiasedAcrossWorkers(t *testing.T) {
	fastSamples := make([]int64, maxSamplesPerWorker)
	for i := range fastSamples {
		fastSamples[i] = 10_000 // 10 µs
	}
	slowSamples := make([]int64, 1_000)
	for i := range slowSamples {
		slowSamples[i] = 5_000_000 // 5,000 µs
	}
	p50, p95, p99 := weightedLatencyPercentilesUs([]workerLatencyReservoir{
		{samples: fastSamples, waves: 99_000},
		{samples: slowSamples, waves: 1_000},
	})
	if p50 != 10.0 || p95 != 10.0 || p99 != 10.0 {
		t.Fatalf("weighted percentiles = (p50=%.1f, p95=%.1f, p99=%.1f) µs, want (10.0, 10.0, 10.0)", p50, p95, p99)
	}
}

func TestLargeWaveDrainsConcurrentlyWithoutDeadlock(t *testing.T) {
	// depth=32 * batch=128 produces >64 KiB request waves (> concurrentWaveWriteMinB),
	// exercising concurrent request writing and response draining on 1 connection.
	cfg := benchConfig{
		Datasets: []datasetSpec{
			{Name: "large_wave_256", Docs: 256, PadBytes: 994},
		},
		Depths:    []int{32},
		Conns:     []int{1},
		BatchSize: 128,
		Warmup:    0,
		Duration:  100 * time.Millisecond,
	}
	rep, err := runBenchmark(cfg)
	if err != nil {
		t.Fatalf("runBenchmark large wave: %v", err)
	}
	if len(rep.Rows) != 1 || rep.Rows[0].Errors != 0 || rep.Rows[0].Requests == 0 {
		t.Fatalf("unexpected large wave result: %+v", rep.Rows)
	}
}

func TestSameOutputPathSymlinksAndRelative(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("symlinks require elevated privileges on windows")
	}
	root := t.TempDir()
	workDir := filepath.Join(root, "work")
	nestedDir := filepath.Join(root, "real", "nested")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("mkdir work: %v", err)
	}
	if err := os.MkdirAll(nestedDir, 0o755); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}

	// (a) Dangling symlink report.md -> report.json must be detected as same output path.
	reportJSON := filepath.Join(workDir, "report.json")
	danglingLink := filepath.Join(workDir, "report.md")
	if err := os.Symlink("report.json", danglingLink); err != nil {
		t.Fatalf("symlink dangling: %v", err)
	}
	if !sameOutputPath(reportJSON, danglingLink) {
		t.Fatalf("expected dangling symlink %q -> %q to match", danglingLink, reportJSON)
	}

	// (b) work/link/../report.json resolves to real/report.json, NOT work/report.json.
	dirLink := filepath.Join(workDir, "link")
	if err := os.Symlink(nestedDir, dirLink); err != nil {
		t.Fatalf("symlink dir: %v", err)
	}
	viaLinkParent := filepath.Join(workDir, "link") + string(os.PathSeparator) + ".." + string(os.PathSeparator) + "report.json"
	if sameOutputPath(viaLinkParent, reportJSON) {
		t.Fatalf("expected %q (real/report.json) != %q (work/report.json)", viaLinkParent, reportJSON)
	}
	realReportJSON := filepath.Join(root, "real", "report.json")
	if !sameOutputPath(viaLinkParent, realReportJSON) {
		t.Fatalf("expected %q == %q", viaLinkParent, realReportJSON)
	}

	// (c) Relative vs absolute spelling of the same file.
	origWD, err := os.Getwd()
	if err != nil {
		t.Fatalf("getwd: %v", err)
	}
	if err := os.Chdir(workDir); err != nil {
		t.Fatalf("chdir: %v", err)
	}
	t.Cleanup(func() { _ = os.Chdir(origWD) })
	if !sameOutputPath("report.json", reportJSON) {
		t.Fatalf("expected relative report.json == %q", reportJSON)
	}
}

func TestWriteBenchmarkOutputsProtectsSameFile(t *testing.T) {
	dir := t.TempDir()
	jsonPath := filepath.Join(dir, "report.json")
	mdPath := filepath.Join(dir, "report.md")
	jsonData := []byte("{\"ok\":true}\n")
	mdData := []byte("# report\n")

	if err := writeBenchmarkOutputs(jsonPath, mdPath, jsonData, mdData); err != nil {
		t.Fatalf("distinct outputs failed: %v", err)
	}
	if got, err := os.ReadFile(jsonPath); err != nil || string(got) != string(jsonData) {
		t.Fatalf("json content=%q err=%v", got, err)
	}
	if got, err := os.ReadFile(mdPath); err != nil || string(got) != string(mdData) {
		t.Fatalf("md content=%q err=%v", got, err)
	}

	if err := writeBenchmarkOutputs(jsonPath, jsonPath, jsonData, mdData); err == nil {
		t.Fatal("expected identical paths to fail")
	}

	// Verify post-write os.SameFile check catches case-insensitive aliases without overwriting JSON.
	caseDir := t.TempDir()
	lower := filepath.Join(caseDir, "out.json")
	upper := filepath.Join(caseDir, "OUT.JSON")
	err := writeBenchmarkOutputs(lower, upper, jsonData, mdData)
	fiLower, errL := os.Stat(lower)
	fiUpper, errU := os.Stat(upper)
	if errL == nil && errU == nil && os.SameFile(fiLower, fiUpper) {
		if err == nil {
			t.Fatal("expected case-insensitive alias to be rejected")
		}
		if got, rerr := os.ReadFile(lower); rerr != nil || string(got) != string(jsonData) {
			t.Fatalf("json file was overwritten on case-insensitive alias: got=%q err=%v", got, rerr)
		}
	} else if err != nil {
		t.Fatalf("case-sensitive distinct files failed unexpectedly: %v", err)
	}
}
