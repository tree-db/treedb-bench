package main

import (
	"bytes"
	"context"
	"go/parser"
	"go/token"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"treedb.dev/objstore"
)

func TestHTTPRangeStore_206PartialContentAndAlignment(t *testing.T) {
	const blockSize int64 = 128 << 10 // 128 KiB
	store := newHTTPRangeStore(blockSize)
	srv := httptest.NewServer(store)
	defer srv.Close()

	// Payload = 2 full 128 KiB blocks + 17 KiB partial tail block.
	payload := make([]byte, 2*blockSize+17*1024)
	for i := range payload {
		payload[i] = byte((i*31 + 7) & 0xff)
	}

	ctx := context.Background()
	backend := objstore.NewHTTPBackend(srv.URL, srv.Client(), nil)
	if err := backend.Put(ctx, "objects/seg-001.log", payload, "application/octet-stream"); err != nil {
		t.Fatalf("Put: %v", err)
	}
	meta, err := backend.Stat(ctx, "objects/seg-001.log")
	if err != nil {
		t.Fatalf("Stat: %v", err)
	}
	if meta.Size != int64(len(payload)) || meta.ETag == "" {
		t.Fatalf("Stat meta=%+v, want size=%d non-empty ETag", meta, len(payload))
	}

	store.ResetStats()

	// 1. Aligned full 128 KiB block fetch.
	resp, err := backend.GetRangeVerified(ctx, "objects/seg-001.log", 0, blockSize, meta.Size, meta.ETag)
	if err != nil {
		t.Fatalf("GetRangeVerified block 0: %v", err)
	}
	if !bytes.Equal(resp.Data, payload[:blockSize]) {
		t.Fatalf("block 0 payload mismatch")
	}

	// 2. Aligned partial EOF tail block (offset = 2*128 KiB, requested length = 128 KiB -> clamped to 17 KiB).
	respTail, err := backend.GetRangeVerified(ctx, "objects/seg-001.log", 2*blockSize, blockSize, meta.Size, meta.ETag)
	if err != nil {
		t.Fatalf("GetRangeVerified tail block: %v", err)
	}
	if !bytes.Equal(respTail.Data, payload[2*blockSize:]) {
		t.Fatalf("tail block payload mismatch")
	}

	st := store.Stats()
	if st.Range206Requests != 2 {
		t.Fatalf("Range206Requests=%d, want 2", st.Range206Requests)
	}
	if st.AlignedRangeRequests != 2 || st.UnalignedRangeRequests != 0 {
		t.Fatalf("alignment stats=%+v, want aligned=2 unaligned=0", st)
	}
	if wantBytes := blockSize + 17*1024; st.Range206Bytes != wantBytes {
		t.Fatalf("Range206Bytes=%d, want %d", st.Range206Bytes, wantBytes)
	}

	// 3. Unaligned request is detected and counted.
	if _, err := backend.GetRangeVerified(ctx, "objects/seg-001.log", 4096, 8192, meta.Size, meta.ETag); err != nil {
		t.Fatalf("GetRangeVerified unaligned: %v", err)
	}
	st = store.Stats()
	if st.UnalignedRangeRequests != 1 {
		t.Fatalf("UnalignedRangeRequests=%d, want 1", st.UnalignedRangeRequests)
	}

	// 4. Out-of-range returns HTTP 416.
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, srv.URL+"/objects/seg-001.log", nil)
	if err != nil {
		t.Fatalf("NewRequest: %v", err)
	}
	req.Header.Set("Range", "bytes=9999999-99999999")
	rawResp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("Do out-of-range: %v", err)
	}
	_, _ = io.Copy(io.Discard, rawResp.Body)
	_ = rawResp.Body.Close()
	if rawResp.StatusCode != http.StatusRequestedRangeNotSatisfiable {
		t.Fatalf("out-of-range status=%d, want 416", rawResp.StatusCode)
	}

	// 5. Synthetic RTT injection delays HTTP 206 responses and increments counter.
	store.ResetStats()
	store.SetSyntheticRTT(15 * time.Millisecond)
	start := time.Now()
	if _, err := backend.GetRangeVerified(ctx, "objects/seg-001.log", blockSize, blockSize, meta.Size, meta.ETag); err != nil {
		t.Fatalf("GetRangeVerified synthetic RTT: %v", err)
	}
	elapsed := time.Since(start)
	if elapsed < 12*time.Millisecond {
		t.Fatalf("synthetic RTT elapsed=%v, want >=12ms", elapsed)
	}
	st = store.Stats()
	if st.SyntheticRTTInjectedRequests != 1 {
		t.Fatalf("SyntheticRTTInjectedRequests=%d, want 1", st.SyntheticRTTInjectedRequests)
	}
}

func TestObjstoreHTTP206Bench_TierIsolationAndParity(t *testing.T) {
	cfg := defaultBenchConfig()
	cfg.BlockSize = 128 << 10
	cfg.ValueSize = 4096
	cfg.ProbeCount = 16
	cfg.NumKeys = cfg.ProbeCount * requiredProbeStride(cfg.BlockSize, cfg.ValueSize)
	cfg.SyntheticProbeCount = 4
	cfg.SyntheticRTT = 10 * time.Millisecond
	cfg.RAMCacheBytes = 32 << 20
	cfg.PrefetchBlocks = 0
	cfg.WorkDir = t.TempDir()

	report, err := runBenchmark(context.Background(), cfg)
	if err != nil {
		t.Fatalf("runBenchmark: %v", err)
	}
	if report.BlockSizeBytes != 128<<10 {
		t.Fatalf("BlockSizeBytes=%d, want %d", report.BlockSizeBytes, 128<<10)
	}
	if report.RemoteSegments == 0 {
		t.Fatalf("expected >=1 remote segment in published snapshot")
	}

	tiers := make(map[string]tierResult, len(report.Tiers))
	for _, tr := range report.Tiers {
		tiers[tr.Name] = tr
	}

	// Tier 1: Cold HTTP-206 loopback (100% of probes miss RAM & disk -> fetch 128 KiB over HTTP 206).
	// Note: a single TreeDB Get performs a value-log header ReadAt (HTTP-206 miss, populating RAMCache)
	// followed by a payload ReadAt within the same 128 KiB block (intra-Get RAMHit), so ProbesWithHTTPFetch==Ops
	// and ProbesWithRAMOnlyHit==0/ProbesWithDiskHit==0 proves zero cross-probe cache hits.
	cold, ok := tiers[tierColdHTTP206Loopback]
	if !ok {
		t.Fatalf("missing tier %q", tierColdHTTP206Loopback)
	}
	if cold.Ops != cfg.ProbeCount || cold.ParityFailures != 0 {
		t.Fatalf("cold ops=%d parityFailures=%d, want ops=%d parityFailures=0", cold.Ops, cold.ParityFailures, cfg.ProbeCount)
	}
	if cold.ProbesWithHTTPFetch != cfg.ProbeCount || cold.ProbesWithDiskHit != 0 || cold.ProbesWithRAMOnlyHit != 0 {
		t.Fatalf("cold probe isolation failed: http=%d disk=%d ramOnly=%d, want http=%d disk=0 ramOnly=0",
			cold.ProbesWithHTTPFetch, cold.ProbesWithDiskHit, cold.ProbesWithRAMOnlyHit, cfg.ProbeCount)
	}
	if cold.ReaderStats.DiskHits != 0 {
		t.Fatalf("cold tier must have 0 disk hits, got %+v", cold.ReaderStats)
	}
	if cold.HTTPStats.Range206Requests < int64(cfg.ProbeCount) {
		t.Fatalf("cold Range206Requests=%d, want >= %d", cold.HTTPStats.Range206Requests, cfg.ProbeCount)
	}
	if cold.HTTPStats.Range206Requests != cold.ReaderStats.RangeCalls {
		t.Fatalf("cold HTTP Range206Requests (%d) != ReaderStats.RangeCalls (%d)", cold.HTTPStats.Range206Requests, cold.ReaderStats.RangeCalls)
	}
	if cold.HTTPStats.Range206Bytes != cold.ReaderStats.OriginBytesRead {
		t.Fatalf("cold HTTP Range206Bytes (%d) != ReaderStats.OriginBytesRead (%d)", cold.HTTPStats.Range206Bytes, cold.ReaderStats.OriginBytesRead)
	}
	if cold.HTTPStats.UnalignedRangeRequests != 0 {
		t.Fatalf("cold UnalignedRangeRequests=%d, want 0 (all requests must be 128 KiB aligned)", cold.HTTPStats.UnalignedRangeRequests)
	}

	// Tier 2: Warm DiskRangeBlockCache (RAM flushed -> 0 HTTP requests, 100% of probes hit CRC32C DiskCache).
	disk, ok := tiers[tierWarmDiskCache]
	if !ok {
		t.Fatalf("missing tier %q", tierWarmDiskCache)
	}
	if disk.Ops != cfg.ProbeCount || disk.ParityFailures != 0 {
		t.Fatalf("disk ops=%d parityFailures=%d, want ops=%d parityFailures=0", disk.Ops, disk.ParityFailures, cfg.ProbeCount)
	}
	if disk.HTTPStats.Range206Requests != 0 || disk.ReaderStats.RangeCalls != 0 {
		t.Fatalf("warm disk tier must issue 0 HTTP range requests, got http=%+v reader=%+v", disk.HTTPStats, disk.ReaderStats)
	}
	if disk.ProbesWithDiskHit != cfg.ProbeCount || disk.ProbesWithHTTPFetch != 0 || disk.ProbesWithRAMOnlyHit != 0 {
		t.Fatalf("warm disk probe isolation failed: http=%d disk=%d ramOnly=%d, want http=0 disk=%d ramOnly=0",
			disk.ProbesWithHTTPFetch, disk.ProbesWithDiskHit, disk.ProbesWithRAMOnlyHit, cfg.ProbeCount)
	}
	if disk.ReaderStats.DiskHits < int64(cfg.ProbeCount) {
		t.Fatalf("warm disk tier DiskHits=%d, want >= %d", disk.ReaderStats.DiskHits, cfg.ProbeCount)
	}

	// Tier 3: Warm SharedRangeBlockCache (in-memory LRU -> 0 HTTP requests, 0 disk hits, 100% RAM-only hits).
	ram, ok := tiers[tierWarmRAMCache]
	if !ok {
		t.Fatalf("missing tier %q", tierWarmRAMCache)
	}
	if ram.Ops != cfg.ProbeCount || ram.ParityFailures != 0 {
		t.Fatalf("ram ops=%d parityFailures=%d, want ops=%d parityFailures=0", ram.Ops, ram.ParityFailures, cfg.ProbeCount)
	}
	if ram.HTTPStats.Range206Requests != 0 || ram.ReaderStats.RangeCalls != 0 {
		t.Fatalf("warm RAM tier must issue 0 HTTP range requests, got http=%+v reader=%+v", ram.HTTPStats, ram.ReaderStats)
	}
	if ram.ReaderStats.DiskHits != 0 {
		t.Fatalf("warm RAM tier must have 0 disk hits, got %+v", ram.ReaderStats)
	}
	if ram.ProbesWithRAMOnlyHit != cfg.ProbeCount || ram.ProbesWithHTTPFetch != 0 || ram.ProbesWithDiskHit != 0 {
		t.Fatalf("warm RAM probe isolation failed: http=%d disk=%d ramOnly=%d, want http=0 disk=0 ramOnly=%d",
			ram.ProbesWithHTTPFetch, ram.ProbesWithDiskHit, ram.ProbesWithRAMOnlyHit, cfg.ProbeCount)
	}
	if ram.ReaderStats.RAMHits < int64(cfg.ProbeCount) {
		t.Fatalf("warm RAM tier RAMHits=%d, want >= %d", ram.ReaderStats.RAMHits, cfg.ProbeCount)
	}

	// Tier 4: Cold HTTP-206 with emulated synthetic WAN RTT.
	wan, ok := tiers[tierColdHTTP206EmulatedWAN]
	if !ok {
		t.Fatalf("missing tier %q", tierColdHTTP206EmulatedWAN)
	}
	if wan.Ops != cfg.SyntheticProbeCount || wan.ParityFailures != 0 {
		t.Fatalf("wan ops=%d parityFailures=%d, want ops=%d parityFailures=0", wan.Ops, wan.ParityFailures, cfg.SyntheticProbeCount)
	}
	if wan.ProbesWithHTTPFetch != cfg.SyntheticProbeCount || wan.ProbesWithDiskHit != 0 || wan.ProbesWithRAMOnlyHit != 0 {
		t.Fatalf("wan probe isolation failed: http=%d disk=%d ramOnly=%d, want http=%d disk=0 ramOnly=0",
			wan.ProbesWithHTTPFetch, wan.ProbesWithDiskHit, wan.ProbesWithRAMOnlyHit, cfg.SyntheticProbeCount)
	}
	if wan.ReaderStats.DiskHits != 0 {
		t.Fatalf("wan tier must have 0 disk hits, got %+v", wan.ReaderStats)
	}
	if wan.HTTPStats.Range206Requests < int64(cfg.SyntheticProbeCount) {
		t.Fatalf("wan Range206Requests=%d, want >= %d", wan.HTTPStats.Range206Requests, cfg.SyntheticProbeCount)
	}
	if wan.HTTPStats.SyntheticRTTInjectedRequests != wan.HTTPStats.Range206Requests {
		t.Fatalf("wan SyntheticRTTInjectedRequests (%d) != Range206Requests (%d)", wan.HTTPStats.SyntheticRTTInjectedRequests, wan.HTTPStats.Range206Requests)
	}
	if wan.HTTPStats.UnalignedRangeRequests != 0 {
		t.Fatalf("wan UnalignedRangeRequests=%d, want 0", wan.HTTPStats.UnalignedRangeRequests)
	}
	if wan.LatencyUs.P50 < 9000 {
		t.Fatalf("wan p50=%.2fus, want >= 9000us for 10ms synthetic RTT", wan.LatencyUs.P50)
	}
}

func TestNoInternalTreeDBImports(t *testing.T) {
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("ReadDir: %v", err)
	}
	fset := token.NewFileSet()
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasSuffix(entry.Name(), ".go") {
			continue
		}
		file, err := parser.ParseFile(fset, filepath.Clean(entry.Name()), nil, parser.ImportsOnly)
		if err != nil {
			t.Fatalf("ParseFile(%s): %v", entry.Name(), err)
		}
		for _, imp := range file.Imports {
			path := strings.Trim(imp.Path.Value, `"`)
			if strings.HasPrefix(path, "treedb.dev/internal/") || path == "treedb.dev/internal" {
				t.Fatalf("forbidden internal import %q in %s", path, entry.Name())
			}
		}
	}
}

func TestPercentileDeterministic(t *testing.T) {
	samples := make([]time.Duration, 100)
	for i := range samples {
		samples[i] = time.Duration(i+1) * time.Microsecond
	}
	stats := computeLatencyStats(samples)
	if stats.Min != 1 || stats.P50 != 50 || stats.P95 != 95 || stats.P99 != 99 || stats.Max != 100 {
		t.Fatalf("unexpected latency stats: %+v", stats)
	}
}
