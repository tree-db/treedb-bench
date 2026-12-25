package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

const (
	tierColdHTTP206Loopback    = "cold_http206_loopback"
	tierWarmDiskCache          = "warm_disk_cache"
	tierWarmRAMCache           = "warm_ram_cache"
	tierColdHTTP206EmulatedWAN = "cold_http206_emulated_wan_rtt"
)

type benchConfig struct {
	BlockSize           int64
	NumKeys             int
	ValueSize           int
	ProbeCount          int
	SyntheticProbeCount int
	SyntheticRTT        time.Duration
	RAMCacheBytes       int64
	PrefetchBlocks      int
	Compression         string
	Seed                int64
	WorkDir             string
	KeepWorkDir         bool
	JSONOut             string
	MarkdownOut         string
}

func defaultBenchConfig() benchConfig {
	return benchConfig{
		BlockSize:           objstore.DefaultBlockSize, // 128 KiB
		NumKeys:             16384,                     // 64 MiB raw value-log at 4 KiB/val (>= 256 disjoint 128 KiB probes)
		ValueSize:           4096,
		ProbeCount:          256,
		SyntheticProbeCount: 64,
		SyntheticRTT:        25 * time.Millisecond,
		RAMCacheBytes:       128 << 20, // 128 MiB: holds all probed blocks without eviction
		PrefetchBlocks:      0,
		Compression:         "off",
		Seed:                42,
	}
}

func requiredProbeStride(blockSize int64, valueSize int) int {
	if blockSize <= 0 || valueSize <= 0 {
		return 1
	}
	// Separating probe keys by >= 2 * BlockSize guarantees that even if a record
	// straddles a BlockSize boundary, consecutive probes never touch the same block.
	stride := int((2*blockSize + int64(valueSize) - 1) / int64(valueSize))
	if stride < 2 {
		stride = 2
	}
	return stride
}

type httpServerStats struct {
	PutRequests                  int64 `json:"put_requests"`
	HeadRequests                 int64 `json:"head_requests"`
	FullGetRequests              int64 `json:"full_get_requests"`
	Range206Requests             int64 `json:"range_206_requests"`
	Range206Bytes                int64 `json:"range_206_bytes"`
	AlignedRangeRequests         int64 `json:"aligned_range_requests"`
	UnalignedRangeRequests       int64 `json:"unaligned_range_requests"`
	SyntheticRTTInjectedRequests int64 `json:"synthetic_rtt_injected_requests"`
}

type storedObject struct {
	data        []byte
	etag        string
	contentType string
}

type httpRangeStore struct {
	blockSize int64

	mu      sync.RWMutex
	objects map[string]storedObject

	syntheticRTTNs atomic.Int64

	putRequests                  atomic.Int64
	headRequests                 atomic.Int64
	fullGetRequests              atomic.Int64
	range206Requests             atomic.Int64
	range206Bytes                atomic.Int64
	alignedRangeRequests         atomic.Int64
	unalignedRangeRequests       atomic.Int64
	syntheticRTTInjectedRequests atomic.Int64
}

func newHTTPRangeStore(blockSize int64) *httpRangeStore {
	if blockSize <= 0 {
		blockSize = objstore.DefaultBlockSize
	}
	return &httpRangeStore{
		blockSize: blockSize,
		objects:   make(map[string]storedObject),
	}
}

func (s *httpRangeStore) SetSyntheticRTT(d time.Duration) {
	if d < 0 {
		d = 0
	}
	s.syntheticRTTNs.Store(d.Nanoseconds())
}

func (s *httpRangeStore) ResetStats() {
	s.putRequests.Store(0)
	s.headRequests.Store(0)
	s.fullGetRequests.Store(0)
	s.range206Requests.Store(0)
	s.range206Bytes.Store(0)
	s.alignedRangeRequests.Store(0)
	s.unalignedRangeRequests.Store(0)
	s.syntheticRTTInjectedRequests.Store(0)
}

func (s *httpRangeStore) Stats() httpServerStats {
	return httpServerStats{
		PutRequests:                  s.putRequests.Load(),
		HeadRequests:                 s.headRequests.Load(),
		FullGetRequests:              s.fullGetRequests.Load(),
		Range206Requests:             s.range206Requests.Load(),
		Range206Bytes:                s.range206Bytes.Load(),
		AlignedRangeRequests:         s.alignedRangeRequests.Load(),
		UnalignedRangeRequests:       s.unalignedRangeRequests.Load(),
		SyntheticRTTInjectedRequests: s.syntheticRTTInjectedRequests.Load(),
	}
}

func (s *httpRangeStore) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	key := strings.TrimPrefix(r.URL.Path, "/")
	if key == "" {
		http.Error(w, "empty object key", http.StatusBadRequest)
		return
	}

	switch r.Method {
	case http.MethodPut:
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		sum := sha256.Sum256(body)
		etag := fmt.Sprintf("%q", hex.EncodeToString(sum[:]))
		ct := r.Header.Get("Content-Type")
		if ct == "" {
			ct = "application/octet-stream"
		}
		s.mu.Lock()
		s.objects[key] = storedObject{
			data:        body,
			etag:        etag,
			contentType: ct,
		}
		s.mu.Unlock()
		s.putRequests.Add(1)
		w.Header().Set("ETag", etag)
		w.WriteHeader(http.StatusOK)

	case http.MethodHead:
		s.mu.RLock()
		obj, ok := s.objects[key]
		s.mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		s.headRequests.Add(1)
		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", obj.contentType)
		w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
		w.WriteHeader(http.StatusOK)

	case http.MethodGet:
		s.mu.RLock()
		obj, ok := s.objects[key]
		s.mu.RUnlock()
		if !ok {
			http.NotFound(w, r)
			return
		}
		rangeHdr := strings.TrimSpace(r.Header.Get("Range"))
		if rangeHdr == "" {
			s.fullGetRequests.Add(1)
			w.Header().Set("ETag", obj.etag)
			w.Header().Set("Accept-Ranges", "bytes")
			w.Header().Set("Content-Type", obj.contentType)
			w.Header().Set("Content-Length", strconv.Itoa(len(obj.data)))
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write(obj.data)
			return
		}

		total := int64(len(obj.data))
		start, end, ok := parseSingleByteRange(rangeHdr, total)
		if !ok {
			w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", total))
			http.Error(w, "range not satisfiable", http.StatusRequestedRangeNotSatisfiable)
			return
		}
		length := end - start + 1

		if rtt := time.Duration(s.syntheticRTTNs.Load()); rtt > 0 {
			timer := time.NewTimer(rtt)
			select {
			case <-timer.C:
				s.syntheticRTTInjectedRequests.Add(1)
			case <-r.Context().Done():
				timer.Stop()
				http.Error(w, "request canceled", http.StatusRequestTimeout)
				return
			}
		}

		if start%s.blockSize == 0 && (length == s.blockSize || end+1 == total) {
			s.alignedRangeRequests.Add(1)
		} else {
			s.unalignedRangeRequests.Add(1)
		}
		s.range206Requests.Add(1)
		s.range206Bytes.Add(length)

		w.Header().Set("ETag", obj.etag)
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", obj.contentType)
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, total))
		w.Header().Set("Content-Length", strconv.FormatInt(length, 10))
		w.WriteHeader(http.StatusPartialContent)
		_, _ = w.Write(obj.data[start : end+1])

	default:
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
	}
}

func parseSingleByteRange(hdr string, total int64) (start, end int64, ok bool) {
	if total <= 0 {
		return 0, 0, false
	}
	const prefix = "bytes="
	if !strings.HasPrefix(hdr, prefix) {
		return 0, 0, false
	}
	spec := strings.TrimSpace(strings.TrimPrefix(hdr, prefix))
	if strings.Contains(spec, ",") {
		return 0, 0, false
	}
	dash := strings.IndexByte(spec, '-')
	if dash < 0 {
		return 0, 0, false
	}
	startStr := strings.TrimSpace(spec[:dash])
	endStr := strings.TrimSpace(spec[dash+1:])
	if startStr == "" {
		return 0, 0, false
	}
	s, err := strconv.ParseInt(startStr, 10, 64)
	if err != nil || s < 0 || s >= total {
		return 0, 0, false
	}
	var e int64
	if endStr == "" {
		e = total - 1
	} else {
		e, err = strconv.ParseInt(endStr, 10, 64)
		if err != nil || e < s {
			return 0, 0, false
		}
		if e >= total {
			e = total - 1
		}
	}
	return s, e, true
}

type latencyStats struct {
	Min  float64 `json:"min_us"`
	P50  float64 `json:"p50_us"`
	P95  float64 `json:"p95_us"`
	P99  float64 `json:"p99_us"`
	Max  float64 `json:"max_us"`
	Mean float64 `json:"mean_us"`
}

func computeLatencyStats(samples []time.Duration) latencyStats {
	if len(samples) == 0 {
		return latencyStats{}
	}
	sorted := make([]time.Duration, len(samples))
	copy(sorted, samples)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })

	var sumNs float64
	for _, d := range sorted {
		sumNs += float64(d.Nanoseconds())
	}
	pct := func(p float64) float64 {
		idx := int(math.Ceil((p/100.0)*float64(len(sorted)))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= len(sorted) {
			idx = len(sorted) - 1
		}
		return float64(sorted[idx].Nanoseconds()) / 1000.0
	}
	return latencyStats{
		Min:  float64(sorted[0].Nanoseconds()) / 1000.0,
		P50:  pct(50),
		P95:  pct(95),
		P99:  pct(99),
		Max:  float64(sorted[len(sorted)-1].Nanoseconds()) / 1000.0,
		Mean: (sumNs / float64(len(sorted))) / 1000.0,
	}
}

type readerStatsReport struct {
	RangeCalls      int64 `json:"range_calls"`
	RAMHits         int64 `json:"ram_hits"`
	DiskHits        int64 `json:"disk_hits"`
	BytesRead       int64 `json:"bytes_read"`
	OriginBytesRead int64 `json:"origin_bytes_read"`
}

func toReaderStatsReport(st objstore.RangeReaderStats) readerStatsReport {
	return readerStatsReport{
		RangeCalls:      st.RangeCalls,
		RAMHits:         st.RAMHits,
		DiskHits:        st.DiskHits,
		BytesRead:       st.BytesRead,
		OriginBytesRead: st.OriginBytesRead,
	}
}

type tierResult struct {
	Name                 string            `json:"name"`
	Label                string            `json:"label"`
	SyntheticRTTMs       float64           `json:"synthetic_rtt_ms"`
	Ops                  int               `json:"ops"`
	ParityFailures       int               `json:"parity_failures"`
	ProbesWithHTTPFetch  int               `json:"probes_with_http_fetch"`
	ProbesWithDiskHit    int               `json:"probes_with_disk_hit"`
	ProbesWithRAMOnlyHit int               `json:"probes_with_ram_only_hit"`
	TotalElapsedSec      float64           `json:"total_elapsed_sec"`
	OpsPerSec            float64           `json:"ops_per_sec"`
	LatencyUs            latencyStats      `json:"latency_us"`
	ReaderStats          readerStatsReport `json:"reader_stats"`
	HTTPStats            httpServerStats   `json:"http_stats"`
}

type benchReport struct {
	Benchmark          string       `json:"benchmark"`
	TimestampUTC       string       `json:"timestamp_utc"`
	GOOS               string       `json:"goos"`
	GOARCH             string       `json:"goarch"`
	NumCPU             int          `json:"num_cpu"`
	GoVersion          string       `json:"go_version"`
	Transport          string       `json:"transport"`
	ClaimScopeNote     string       `json:"claim_scope_note"`
	BlockSizeBytes     int64        `json:"block_size_bytes"`
	NumKeys            int          `json:"num_keys"`
	ValueSizeBytes     int          `json:"value_size_bytes"`
	ProbeCount         int          `json:"probe_count"`
	ProbeStrideKeys    int          `json:"probe_stride_keys"`
	Compression        string       `json:"compression"`
	RAMCacheBytes      int64        `json:"ram_cache_bytes"`
	PrefetchBlocks     int          `json:"prefetch_blocks"`
	SnapshotID         string       `json:"snapshot_id"`
	MetaBytes          int64        `json:"meta_bytes"`
	RemoteSegments     int          `json:"remote_segments"`
	RemoteSegmentBytes int64        `json:"remote_segment_bytes"`
	DiskCacheFiles     int          `json:"disk_cache_files"`
	DiskCacheBytes     int64        `json:"disk_cache_bytes"`
	Tiers              []tierResult `json:"tiers"`
}

func keyForIndex(idx int) []byte {
	return []byte(fmt.Sprintf("k%015d", idx))
}

// expectedValue produces a deterministic, incompressible ValueSize-byte payload
// for keyIdx so every read can be byte-for-byte parity checked without storing
// the full dataset in memory.
func expectedValue(seed int64, keyIdx int, valueSize int) []byte {
	out := make([]byte, valueSize)
	state := uint64(seed)*0x9e3779b97f4a7c15 ^ uint64(keyIdx+1)*0xbf58476d1ce4e5b9
	for off := 0; off < valueSize; off += 8 {
		// SplitMix64 step.
		state += 0x9e3779b97f4a7c15
		z := state
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z = z ^ (z >> 31)
		if off+8 <= valueSize {
			binary.LittleEndian.PutUint64(out[off:off+8], z)
		} else {
			var tail [8]byte
			binary.LittleEndian.PutUint64(tail[:], z)
			copy(out[off:], tail[:valueSize-off])
		}
	}
	return out
}

func configureDBOptions(dir string, compression string) (treedb.Options, error) {
	opts := treedb.OptionsFor(treedb.ProfileCommandWALDurable, dir)
	opts.IndexOuterLeavesInValueLog = false
	opts.ValueLog.PointerThreshold = 64
	switch strings.ToLower(strings.TrimSpace(compression)) {
	case "", "off":
		opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	case "auto":
		opts.ValueLog.Compression = treedb.ValueLogCompressionAuto
	default:
		return treedb.Options{}, fmt.Errorf("invalid compression mode %q (want off or auto)", compression)
	}
	return opts, nil
}

func configureHybridReadOptions(dir string, compression string) (treedb.Options, error) {
	opts, err := configureDBOptions(dir, compression)
	if err != nil {
		return treedb.Options{}, err
	}
	// Disable internal decoded-frame and outer-leaf caches so every timed read
	// strictly exercises objstore's SharedRangeBlockCache -> DiskRangeBlockCache -> HTTP-206 hierarchy.
	opts.ValueLog.GroupedFrameCacheEntries = -1
	opts.ValueLog.GroupedFrameCacheMaxBytes = -1
	opts.LeafPageReadCacheEntries = -1
	return opts, nil
}

type probeOutcome struct {
	samples              []time.Duration
	totalElapsed         time.Duration
	parityFailures       int
	probesWithHTTPFetch  int
	probesWithDiskHit    int
	probesWithRAMOnlyHit int
}

func runProbes(h *objstore.RemoteHandle, probeIndices []int, seed int64, valueSize int, shuffleSeed int64) (probeOutcome, error) {
	order := make([]int, len(probeIndices))
	copy(order, probeIndices)
	rng := rand.New(rand.NewSource(shuffleSeed))
	rng.Shuffle(len(order), func(i, j int) { order[i], order[j] = order[j], order[i] })

	out := probeOutcome{
		samples: make([]time.Duration, 0, len(order)),
	}
	tAll := time.Now()
	for _, idx := range order {
		key := keyForIndex(idx)
		want := expectedValue(seed, idx, valueSize)
		before := h.Stats()
		t0 := time.Now()
		got, getErr := h.DB.Get(key)
		dt := time.Since(t0)
		after := h.Stats()
		if getErr != nil {
			return out, fmt.Errorf("Get(key=%d): %w", idx, getErr)
		}
		if !bytes.Equal(got, want) {
			out.parityFailures++
		}
		dRange := after.RangeCalls - before.RangeCalls
		dDisk := after.DiskHits - before.DiskHits
		dRAM := after.RAMHits - before.RAMHits
		switch {
		case dRange > 0:
			out.probesWithHTTPFetch++
		case dDisk > 0:
			out.probesWithDiskHit++
		case dRAM > 0:
			out.probesWithRAMOnlyHit++
		}
		out.samples = append(out.samples, dt)
	}
	out.totalElapsed = time.Since(tAll)
	return out, nil
}

func dirFileStats(root string) (files int, totalBytes int64) {
	_ = filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d == nil || d.IsDir() {
			return nil
		}
		if info, statErr := d.Info(); statErr == nil {
			files++
			totalBytes += info.Size()
		}
		return nil
	})
	return files, totalBytes
}

func runBenchmark(ctx context.Context, cfg benchConfig) (*benchReport, error) {
	if cfg.BlockSize <= 0 {
		return nil, fmt.Errorf("block size must be > 0 (got %d)", cfg.BlockSize)
	}
	if cfg.ValueSize <= 0 {
		return nil, fmt.Errorf("value size must be > 0 (got %d)", cfg.ValueSize)
	}
	if cfg.ProbeCount <= 0 {
		return nil, fmt.Errorf("probe count must be > 0 (got %d)", cfg.ProbeCount)
	}
	if cfg.RAMCacheBytes <= 0 {
		return nil, fmt.Errorf("ram cache bytes must be > 0 (got %d)", cfg.RAMCacheBytes)
	}
	stride := requiredProbeStride(cfg.BlockSize, cfg.ValueSize)
	minKeys := cfg.ProbeCount * stride
	if cfg.NumKeys < minKeys {
		return nil, fmt.Errorf("num-keys (%d) must be >= probe-count * stride (%d * %d = %d) for strictly disjoint %d-byte blocks",
			cfg.NumKeys, cfg.ProbeCount, stride, minKeys, cfg.BlockSize)
	}

	workDir := strings.TrimSpace(cfg.WorkDir)
	createdTemp := false
	if workDir == "" {
		var err error
		workDir, err = os.MkdirTemp("", "objstore_http206_*")
		if err != nil {
			return nil, fmt.Errorf("create temp workdir: %w", err)
		}
		createdTemp = true
	} else {
		if err := os.MkdirAll(workDir, 0o755); err != nil {
			return nil, fmt.Errorf("mkdir workdir: %w", err)
		}
	}
	if createdTemp && !cfg.KeepWorkDir {
		defer func() { _ = os.RemoveAll(workDir) }()
	}

	// Explicit public objstore.RangeReaderOptions configuration.
	readerOpts := objstore.RangeReaderOptions{
		BlockSize:      cfg.BlockSize,
		PrefetchBlocks: cfg.PrefetchBlocks,
	}

	store := newHTTPRangeStore(readerOpts.BlockSize)
	srv := httptest.NewServer(store)
	defer srv.Close()

	httpClient := &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
			DisableCompression:  true,
		},
	}
	backend := objstore.NewHTTPBackend(srv.URL, httpClient, nil)
	const prefix = "bench-snap"

	// 1. Build and publish standalone snapshot to the in-process HTTP/1.1 Range server.
	srcDir := filepath.Join(workDir, "src-db")
	srcOpts, err := configureDBOptions(srcDir, cfg.Compression)
	if err != nil {
		return nil, err
	}
	srcDB, err := treedb.Open(srcOpts)
	if err != nil {
		return nil, fmt.Errorf("open srcDB: %w", err)
	}
	const batchSize = 256
	for start := 0; start < cfg.NumKeys; start += batchSize {
		end := start + batchSize
		if end > cfg.NumKeys {
			end = cfg.NumKeys
		}
		b := srcDB.NewBatch()
		for i := start; i < end; i++ {
			if err := b.Set(keyForIndex(i), expectedValue(cfg.Seed, i, cfg.ValueSize)); err != nil {
				_ = b.Close()
				_ = srcDB.Close()
				return nil, fmt.Errorf("batch Set(%d): %w", i, err)
			}
		}
		if err := b.Write(); err != nil {
			_ = b.Close()
			_ = srcDB.Close()
			return nil, fmt.Errorf("batch Write(%d..%d): %w", start, end, err)
		}
		_ = b.Close()
	}
	if err := srcDB.Checkpoint(); err != nil {
		_ = srcDB.Close()
		return nil, fmt.Errorf("srcDB Checkpoint: %w", err)
	}
	manifest, err := objstore.PublishSnapshot(ctx, srcDB, srcDir, backend, prefix, objstore.PublishOptions{
		SnapshotID: "http206-bench-v1",
		BlockSize:  readerOpts.BlockSize,
	})
	if err != nil {
		_ = srcDB.Close()
		return nil, fmt.Errorf("PublishSnapshot: %w", err)
	}
	if err := srcDB.Close(); err != nil {
		return nil, fmt.Errorf("close srcDB: %w", err)
	}
	if len(manifest.RemoteSegments) == 0 {
		return nil, errors.New("published snapshot contains 0 remote segments")
	}
	var totalRemoteSegBytes int64
	for _, seg := range manifest.RemoteSegments {
		totalRemoteSegBytes += seg.Bytes
	}

	// Build disjoint probe indices shifted by stride/2 so neither Block 0 nor the
	// trailing EOF block of any segment collides with open-time metadata reads.
	probeIndices := make([]int, cfg.ProbeCount)
	halfStride := stride / 2
	for i := 0; i < cfg.ProbeCount; i++ {
		probeIndices[i] = i*stride + halfStride
	}

	report := &benchReport{
		Benchmark:          "objstore_http206_bench",
		TimestampUTC:       time.Now().UTC().Format(time.RFC3339),
		GOOS:               runtime.GOOS,
		GOARCH:             runtime.GOARCH,
		NumCPU:             runtime.NumCPU(),
		GoVersion:          runtime.Version(),
		Transport:          "in-process HTTP/1.1 127.0.0.1 loopback (net/http/httptest)",
		ClaimScopeNote:     "Loopback HTTP-206 measures local engine + HTTP/1.1 206 framing + block-cache overhead; emulated WAN-RTT arm injects synthetic handler delay and does NOT measure live public AWS S3 or Cloudflare R2 internet latency.",
		BlockSizeBytes:     readerOpts.BlockSize,
		NumKeys:            cfg.NumKeys,
		ValueSizeBytes:     cfg.ValueSize,
		ProbeCount:         cfg.ProbeCount,
		ProbeStrideKeys:    stride,
		Compression:        cfg.Compression,
		RAMCacheBytes:      cfg.RAMCacheBytes,
		PrefetchBlocks:     readerOpts.PrefetchBlocks,
		SnapshotID:         manifest.SnapshotID,
		MetaBytes:          manifest.MetaBytes,
		RemoteSegments:     len(manifest.RemoteSegments),
		RemoteSegmentBytes: totalRemoteSegBytes,
	}

	// Tier 1: Cold HTTP-206 loopback (0 RAM hits, 0 Disk hits; populates DiskRangeBlockCache).
	diskCacheDir := filepath.Join(workDir, "disk-cache")
	diskCache, err := objstore.NewDiskRangeBlockCache(diskCacheDir)
	if err != nil {
		return nil, fmt.Errorf("NewDiskRangeBlockCache: %w", err)
	}
	ramCache1 := objstore.NewSharedRangeBlockCache(cfg.RAMCacheBytes)
	hybridDir1 := filepath.Join(workDir, "hybrid-cold")
	dbOpts1, err := configureHybridReadOptions(hybridDir1, cfg.Compression)
	if err != nil {
		return nil, err
	}
	h1, err := objstore.OpenHybridSnapshot(ctx, hybridDir1, backend, prefix, objstore.OpenOptions{
		RAMCache:       ramCache1,
		DiskCache:      diskCache,
		BlockSize:      readerOpts.BlockSize,
		PrefetchBlocks: readerOpts.PrefetchBlocks,
		DBOptions:      &dbOpts1,
	})
	if err != nil {
		return nil, fmt.Errorf("OpenHybridSnapshot (cold): %w", err)
	}
	store.ResetStats()
	h1.ResetStats()
	out1, err := runProbes(h1, probeIndices, cfg.Seed, cfg.ValueSize, cfg.Seed+101)
	if err != nil {
		_ = h1.Close()
		return nil, fmt.Errorf("cold probes: %w", err)
	}
	rStats1 := h1.Stats()
	hStats1 := store.Stats()
	if err := h1.Close(); err != nil {
		return nil, fmt.Errorf("close h1: %w", err)
	}
	report.DiskCacheFiles, report.DiskCacheBytes = dirFileStats(diskCacheDir)
	report.Tiers = append(report.Tiers, tierResult{
		Name:                 tierColdHTTP206Loopback,
		Label:                "Cold HTTP-206 loopback (128 KiB block fetch, 0 prior RAM/disk hits)",
		SyntheticRTTMs:       0,
		Ops:                  len(out1.samples),
		ParityFailures:       out1.parityFailures,
		ProbesWithHTTPFetch:  out1.probesWithHTTPFetch,
		ProbesWithDiskHit:    out1.probesWithDiskHit,
		ProbesWithRAMOnlyHit: out1.probesWithRAMOnlyHit,
		TotalElapsedSec:      out1.totalElapsed.Seconds(),
		OpsPerSec:            float64(len(out1.samples)) / out1.totalElapsed.Seconds(),
		LatencyUs:            computeLatencyStats(out1.samples),
		ReaderStats:          toReaderStatsReport(rStats1),
		HTTPStats:            hStats1,
	})

	// Tier 2: Warm DiskRangeBlockCache (CRC32C-verified local NVMe cache, RAM cache flushed/empty).
	diskCache2, err := objstore.NewDiskRangeBlockCache(diskCacheDir)
	if err != nil {
		return nil, fmt.Errorf("reopen DiskRangeBlockCache: %w", err)
	}
	ramCache2 := objstore.NewSharedRangeBlockCache(cfg.RAMCacheBytes)
	hybridDir2 := filepath.Join(workDir, "hybrid-warm-disk")
	dbOpts2, err := configureHybridReadOptions(hybridDir2, cfg.Compression)
	if err != nil {
		return nil, err
	}
	h2, err := objstore.OpenHybridSnapshot(ctx, hybridDir2, backend, prefix, objstore.OpenOptions{
		RAMCache:       ramCache2,
		DiskCache:      diskCache2,
		BlockSize:      readerOpts.BlockSize,
		PrefetchBlocks: readerOpts.PrefetchBlocks,
		DBOptions:      &dbOpts2,
	})
	if err != nil {
		return nil, fmt.Errorf("OpenHybridSnapshot (warm disk): %w", err)
	}
	store.ResetStats()
	h2.ResetStats()
	out2, err := runProbes(h2, probeIndices, cfg.Seed, cfg.ValueSize, cfg.Seed+202)
	if err != nil {
		_ = h2.Close()
		return nil, fmt.Errorf("warm disk probes: %w", err)
	}
	rStats2 := h2.Stats()
	hStats2 := store.Stats()
	if err := h2.Close(); err != nil {
		return nil, fmt.Errorf("close h2: %w", err)
	}
	report.Tiers = append(report.Tiers, tierResult{
		Name:                 tierWarmDiskCache,
		Label:                "Warm DiskRangeBlockCache (CRC32C NVMe block cache, RAM flushed)",
		SyntheticRTTMs:       0,
		Ops:                  len(out2.samples),
		ParityFailures:       out2.parityFailures,
		ProbesWithHTTPFetch:  out2.probesWithHTTPFetch,
		ProbesWithDiskHit:    out2.probesWithDiskHit,
		ProbesWithRAMOnlyHit: out2.probesWithRAMOnlyHit,
		TotalElapsedSec:      out2.totalElapsed.Seconds(),
		OpsPerSec:            float64(len(out2.samples)) / out2.totalElapsed.Seconds(),
		LatencyUs:            computeLatencyStats(out2.samples),
		ReaderStats:          toReaderStatsReport(rStats2),
		HTTPStats:            hStats2,
	})

	// Tier 3: Warm SharedRangeBlockCache (in-memory LRU populated by Tier 2; DiskCache=nil).
	hybridDir3 := filepath.Join(workDir, "hybrid-warm-ram")
	dbOpts3, err := configureHybridReadOptions(hybridDir3, cfg.Compression)
	if err != nil {
		return nil, err
	}
	h3, err := objstore.OpenHybridSnapshot(ctx, hybridDir3, backend, prefix, objstore.OpenOptions{
		RAMCache:       ramCache2,
		DiskCache:      nil,
		BlockSize:      readerOpts.BlockSize,
		PrefetchBlocks: readerOpts.PrefetchBlocks,
		DBOptions:      &dbOpts3,
	})
	if err != nil {
		return nil, fmt.Errorf("OpenHybridSnapshot (warm RAM): %w", err)
	}
	store.ResetStats()
	h3.ResetStats()
	out3, err := runProbes(h3, probeIndices, cfg.Seed, cfg.ValueSize, cfg.Seed+303)
	if err != nil {
		_ = h3.Close()
		return nil, fmt.Errorf("warm RAM probes: %w", err)
	}
	rStats3 := h3.Stats()
	hStats3 := store.Stats()
	if err := h3.Close(); err != nil {
		return nil, fmt.Errorf("close h3: %w", err)
	}
	report.Tiers = append(report.Tiers, tierResult{
		Name:                 tierWarmRAMCache,
		Label:                "Warm SharedRangeBlockCache (in-memory LRU, DiskCache disabled)",
		SyntheticRTTMs:       0,
		Ops:                  len(out3.samples),
		ParityFailures:       out3.parityFailures,
		ProbesWithHTTPFetch:  out3.probesWithHTTPFetch,
		ProbesWithDiskHit:    out3.probesWithDiskHit,
		ProbesWithRAMOnlyHit: out3.probesWithRAMOnlyHit,
		TotalElapsedSec:      out3.totalElapsed.Seconds(),
		OpsPerSec:            float64(len(out3.samples)) / out3.totalElapsed.Seconds(),
		LatencyUs:            computeLatencyStats(out3.samples),
		ReaderStats:          toReaderStatsReport(rStats3),
		HTTPStats:            hStats3,
	})

	// Tier 4: Optional Cold HTTP-206 + synthetic emulated WAN RTT arm.
	if cfg.SyntheticRTT > 0 && cfg.SyntheticProbeCount > 0 {
		wanProbes := cfg.SyntheticProbeCount
		if wanProbes > len(probeIndices) {
			wanProbes = len(probeIndices)
		}
		store.SetSyntheticRTT(cfg.SyntheticRTT)
		defer store.SetSyntheticRTT(0)

		ramCache4 := objstore.NewSharedRangeBlockCache(cfg.RAMCacheBytes)
		hybridDir4 := filepath.Join(workDir, "hybrid-cold-wan")
		dbOpts4, err := configureHybridReadOptions(hybridDir4, cfg.Compression)
		if err != nil {
			return nil, err
		}
		h4, err := objstore.OpenHybridSnapshot(ctx, hybridDir4, backend, prefix, objstore.OpenOptions{
			RAMCache:       ramCache4,
			DiskCache:      nil,
			BlockSize:      readerOpts.BlockSize,
			PrefetchBlocks: readerOpts.PrefetchBlocks,
			DBOptions:      &dbOpts4,
		})
		if err != nil {
			return nil, fmt.Errorf("OpenHybridSnapshot (emulated WAN RTT): %w", err)
		}
		store.ResetStats()
		h4.ResetStats()
		out4, err := runProbes(h4, probeIndices[:wanProbes], cfg.Seed, cfg.ValueSize, cfg.Seed+404)
		if err != nil {
			_ = h4.Close()
			return nil, fmt.Errorf("emulated WAN probes: %w", err)
		}
		rStats4 := h4.Stats()
		hStats4 := store.Stats()
		if err := h4.Close(); err != nil {
			return nil, fmt.Errorf("close h4: %w", err)
		}
		report.Tiers = append(report.Tiers, tierResult{
			Name:                 tierColdHTTP206EmulatedWAN,
			Label:                fmt.Sprintf("Cold HTTP-206 + emulated %s synthetic WAN RTT (injected in handler)", cfg.SyntheticRTT),
			SyntheticRTTMs:       float64(cfg.SyntheticRTT.Microseconds()) / 1000.0,
			Ops:                  len(out4.samples),
			ParityFailures:       out4.parityFailures,
			ProbesWithHTTPFetch:  out4.probesWithHTTPFetch,
			ProbesWithDiskHit:    out4.probesWithDiskHit,
			ProbesWithRAMOnlyHit: out4.probesWithRAMOnlyHit,
			TotalElapsedSec:      out4.totalElapsed.Seconds(),
			OpsPerSec:            float64(len(out4.samples)) / out4.totalElapsed.Seconds(),
			LatencyUs:            computeLatencyStats(out4.samples),
			ReaderStats:          toReaderStatsReport(rStats4),
			HTTPStats:            hStats4,
		})
	}

	return report, nil
}

func formatMarkdownTable(r *benchReport) string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "| Tier | Ops | p50 (us) | p95 (us) | p99 (us) | Mean (us) | HTTP 206 Reqs | Aligned 128 KiB | HTTP 206 Bytes | RAM Hits | Disk Hits | Parity |\n")
	fmt.Fprintf(&sb, "|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, t := range r.Tiers {
		parityStr := fmt.Sprintf("%d/%d", t.Ops-t.ParityFailures, t.Ops)
		fmt.Fprintf(&sb, "| `%s` | %d | %.1f | %.1f | %.1f | %.1f | %d | %d/%d | %d | %d | %d | %s |\n",
			t.Name, t.Ops, t.LatencyUs.P50, t.LatencyUs.P95, t.LatencyUs.P99, t.LatencyUs.Mean,
			t.HTTPStats.Range206Requests, t.HTTPStats.AlignedRangeRequests, t.HTTPStats.Range206Requests,
			t.HTTPStats.Range206Bytes, t.ReaderStats.RAMHits, t.ReaderStats.DiskHits, parityStr)
	}
	return sb.String()
}

func main() {
	cfg := defaultBenchConfig()
	flag.Int64Var(&cfg.BlockSize, "block-size", cfg.BlockSize, "Range block alignment in bytes (default 128 KiB)")
	flag.IntVar(&cfg.NumKeys, "num-keys", cfg.NumKeys, "Total keys in published snapshot")
	flag.IntVar(&cfg.ValueSize, "value-size", cfg.ValueSize, "Value payload size in bytes")
	flag.IntVar(&cfg.ProbeCount, "probes", cfg.ProbeCount, "Point-read probes per tier (cold, warm disk, warm RAM)")
	flag.IntVar(&cfg.SyntheticProbeCount, "synthetic-probes", cfg.SyntheticProbeCount, "Point-read probes for synthetic WAN-RTT arm")
	flag.DurationVar(&cfg.SyntheticRTT, "synthetic-rtt", cfg.SyntheticRTT, "Injected synthetic WAN RTT in HTTP 206 handler (0 disables arm)")
	flag.Int64Var(&cfg.RAMCacheBytes, "ram-cache-bytes", cfg.RAMCacheBytes, "SharedRangeBlockCache capacity in bytes")
	flag.IntVar(&cfg.PrefetchBlocks, "prefetch-blocks", cfg.PrefetchBlocks, "RangeReaderOptions.PrefetchBlocks")
	flag.StringVar(&cfg.Compression, "compression", cfg.Compression, "Value-log compression mode: off or auto")
	flag.Int64Var(&cfg.Seed, "seed", cfg.Seed, "Deterministic PRNG seed")
	flag.StringVar(&cfg.WorkDir, "work-dir", "", "Optional working directory (default: auto-cleaned temp dir)")
	flag.BoolVar(&cfg.KeepWorkDir, "keep-work-dir", false, "Preserve auto-created temp work directory after exit")
	flag.StringVar(&cfg.JSONOut, "json-out", "", "Optional path to write JSON report")
	flag.StringVar(&cfg.MarkdownOut, "markdown-out", "", "Optional path to write Markdown summary table")
	flag.Parse()

	report, err := runBenchmark(context.Background(), cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "objstore_http206_bench error: %v\n", err)
		os.Exit(1)
	}

	rawJSON, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		fmt.Fprintf(os.Stderr, "marshal report: %v\n", err)
		os.Exit(1)
	}
	if cfg.JSONOut != "" {
		if err := os.WriteFile(cfg.JSONOut, append(rawJSON, '\n'), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write json-out: %v\n", err)
			os.Exit(1)
		}
	}
	md := formatMarkdownTable(report)
	if cfg.MarkdownOut != "" {
		if err := os.WriteFile(cfg.MarkdownOut, []byte(md), 0o644); err != nil {
			fmt.Fprintf(os.Stderr, "write markdown-out: %v\n", err)
			os.Exit(1)
		}
	}

	fmt.Printf("objstore_http206_bench (%s/%s, %s, block=%d KiB, keys=%d, val=%d B, probes=%d, remote_segs=%d, remote_bytes=%d)\n",
		report.GOOS, report.GOARCH, report.GoVersion, report.BlockSizeBytes>>10,
		report.NumKeys, report.ValueSizeBytes, report.ProbeCount,
		report.RemoteSegments, report.RemoteSegmentBytes)
	fmt.Printf("NOTE: %s\n\n", report.ClaimScopeNote)
	fmt.Print(md)
}
