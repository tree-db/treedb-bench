package main

import (
	"encoding/json"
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
