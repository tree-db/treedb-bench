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
