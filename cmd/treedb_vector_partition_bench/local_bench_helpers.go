package main

import (
	"bytes"
	"container/heap"
	"context"
	"crypto/sha256"
	"debug/buildinfo"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"runtime/trace"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"treedb.dev/collections"
	public "treedb.dev/collections/vectorpartition"
)

// Pure local benchmark utilities retained after retiring the legacy
// HashiCorp Raft / fixed-peer M6/M8 distributed cluster runners.

const (
	m8RouterSemanticsV4        = "global_all_level_spherical_krt_hierarchical_C_v4"
	m8CanonicalTruthContractV1 = collections.VectorPartitionCanonicalScoreContractV1
)

type m8TruthCacheFileV1 struct {
	SchemaVersion   int                     `json:"schema_version"`
	Identity        string                  `json:"identity"`
	Contract        string                  `json:"contract"`
	DatasetChecksum string                  `json:"dataset_checksum"`
	Dimensions      int                     `json:"dimensions"`
	Metric          string                  `json:"metric"`
	TopK            int                     `json:"top_k"`
	TruthSHA256     string                  `json:"truth_sha256"`
	Truth           [][]m8CanonicalResultV1 `json:"truth"`
}

type m8PartitionPackDiagnosticsV1 struct {
	PartitionID            uint32                                                      `json:"partition_id"`
	Rows                   uint64                                                      `json:"rows"`
	ReachableRows          uint64                                                      `json:"reachable_rows"`
	TraversalRoots         uint64                                                      `json:"traversal_roots"`
	MaxLayer               int                                                         `json:"max_layer"`
	RowsByLayer            []uint64                                                    `json:"rows_by_layer"`
	EdgesByLayer           []uint64                                                    `json:"edges_by_layer"`
	Layer0DegreeLimit      uint64                                                      `json:"layer0_degree_limit"`
	Layer0SaturatedRows    uint64                                                      `json:"layer0_saturated_rows"`
	Layer0ZeroIndegreeRows uint64                                                      `json:"layer0_zero_indegree_rows"`
	Layer0DuplicateEdges   uint64                                                      `json:"layer0_duplicate_edges"`
	Layer0ReciprocalEdges  uint64                                                      `json:"layer0_reciprocal_edges"`
	Layer0ReciprocalRatio  float64                                                     `json:"layer0_reciprocal_ratio"`
	Layer0Distances        collections.VectorPartitionLocalGraphDistanceDistributionV1 `json:"layer0_distances"`
	AuxiliaryEdges         uint64                                                      `json:"auxiliary_edges"`
	AuxiliaryCSRBytes      uint64                                                      `json:"auxiliary_csr_bytes"`
	AuxiliaryMaxDegree     uint64                                                      `json:"auxiliary_max_degree"`
	AuxiliaryDistances     collections.VectorPartitionLocalGraphDistanceDistributionV1 `json:"auxiliary_distances"`
	CombinedReachableRows  uint64                                                      `json:"combined_reachable_rows"`
}

const (
	m8ProductionCandidateCoverageShortfallV1 = "candidate_coverage_shortfall"
	m8ProductionRouterScoreBudgetExhaustedV1 = "router_score_budget_exhausted"
	m8ProductionMixedRouterRefusalV1         = "mixed_router_refusal"
)

type m8ProductionProfileEvidenceV1 struct {
	Directory string                          `json:"directory,omitempty"`
	Captured  []string                        `json:"captured"`
	Artifacts []m8ProductionProfileArtifactV1 `json:"artifacts,omitempty"`
	Status    string                          `json:"status"`
	Scope     string                          `json:"scope"`
}

type m8ProductionProfileArtifactV1 struct {
	Path   string `json:"path"`
	Bytes  int64  `json:"bytes"`
	SHA256 string `json:"sha256"`
}

type m8ProductionHostEvidenceV1 struct {
	CPUModel      string `json:"cpu_model"`
	MemoryBytes   uint64 `json:"memory_bytes,omitempty"`
	NUMANodes     string `json:"numa_nodes,omitempty"`
	Kernel        string `json:"kernel,omitempty"`
	ArtifactMount string `json:"artifact_mount,omitempty"`
	DatasetMount  string `json:"dataset_mount,omitempty"`
	AssetMount    string `json:"persistent_asset_mount,omitempty"`
}

func m8ManifestGraphVariantV1(manifest collections.VectorPartitionManifestV1) string {
	variant := ""
	for _, asset := range manifest.Assets {
		// Section chunks intentionally carry no graph variant; the manifest
		// binds that identity to each domain's root search-pack asset.
		if asset.GraphVariant == "" {
			continue
		}
		if variant != "" && asset.GraphVariant != variant {
			return ""
		}
		variant = asset.GraphVariant
	}
	return variant
}

func m8ManifestUsesDomainGraphsV1(manifest collections.VectorPartitionManifestV1) bool {
	return manifest.DomainCount < manifest.PartitionCount &&
		m8ManifestGraphVariantV1(manifest) == string(collections.VectorPartitionLocalGraphVariantConnectivityPreservingVamanaR64L256Alpha1_2V1)
}

type m8ProfileCaptureV1 struct {
	dir            string
	cpu, traceFile *os.File
	oldMutex       int
	once           sync.Once
	paths          []string
	err            error
}

func startM8ProfileCaptureV1(dir string) (*m8ProfileCaptureV1, error) {
	if dir == "" {
		return nil, nil
	}
	canonicalDir, err := m8CanonicalPathV1(dir)
	if err != nil {
		return nil, fmt.Errorf("resolve M8 profiles directory: %w", err)
	}
	if err := os.MkdirAll(canonicalDir, 0o755); err != nil {
		return nil, fmt.Errorf("create M8 profiles directory: %w", err)
	}
	capture := &m8ProfileCaptureV1{dir: canonicalDir}
	baseline := filepath.Join(canonicalDir, "allocs_baseline.pprof")
	if err := writeM8RuntimeProfileExclusiveV1("allocs", baseline); err != nil {
		return nil, fmt.Errorf("write M8 allocation baseline: %w", err)
	}
	capture.paths = append(capture.paths, baseline)
	capture.traceFile, err = os.OpenFile(filepath.Join(canonicalDir, "trace.out"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return nil, errors.Join(fmt.Errorf("create M8 trace: %w", err), capture.Cleanup())
	}
	capture.paths = append(capture.paths, capture.traceFile.Name())
	if err = trace.Start(capture.traceFile); err != nil {
		_ = capture.traceFile.Close()
		return nil, errors.Join(fmt.Errorf("start M8 trace: %w", err), capture.Cleanup())
	}
	capture.cpu, err = os.OpenFile(filepath.Join(canonicalDir, "cpu.pprof"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		trace.Stop()
		_ = capture.traceFile.Close()
		return nil, errors.Join(fmt.Errorf("create M8 CPU profile: %w", err), capture.Cleanup())
	}
	capture.paths = append(capture.paths, capture.cpu.Name())
	if err = pprof.StartCPUProfile(capture.cpu); err != nil {
		trace.Stop()
		_ = capture.traceFile.Close()
		_ = capture.cpu.Close()
		return nil, errors.Join(fmt.Errorf("start M8 CPU profile: %w", err), capture.Cleanup())
	}
	capture.oldMutex = runtime.SetMutexProfileFraction(1)
	runtime.SetBlockProfileRate(1)
	return capture, nil
}

func (c *m8ProfileCaptureV1) Stop() ([]string, error) {
	if c == nil {
		return nil, nil
	}
	c.once.Do(func() {
		pprof.StopCPUProfile()
		trace.Stop()
		runtime.SetBlockProfileRate(0)
		runtime.SetMutexProfileFraction(c.oldMutex)
		c.err = errors.Join(c.cpu.Close(), c.traceFile.Close())
		for _, item := range []struct {
			name, file string
		}{{"heap", "heap.pprof"}, {"allocs", "allocs.pprof"}, {"block", "block.pprof"}, {"mutex", "mutex.pprof"}} {
			path := filepath.Join(c.dir, item.file)
			file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
			if err == nil {
				c.paths = append(c.paths, path)
				profile := pprof.Lookup(item.name)
				if profile == nil {
					err = fmt.Errorf("M8 runtime profile %s unavailable", item.name)
				} else {
					err = profile.WriteTo(file, 0)
				}
			}
			if file != nil {
				err = errors.Join(err, file.Close())
			}
			if err != nil {
				c.err = errors.Join(c.err, fmt.Errorf("write M8 %s profile: %w", item.name, err))
			}
		}
	})
	return append([]string(nil), c.paths...), c.err
}

// Cleanup removes only the O_EXCL artifacts this capture created. It never
// removes the caller-provided profile directory.
func (c *m8ProfileCaptureV1) Cleanup() (err error) {
	if c == nil {
		return nil
	}
	for _, path := range c.paths {
		if removeErr := os.Remove(path); removeErr != nil && !errors.Is(removeErr, os.ErrNotExist) {
			err = errors.Join(err, removeErr)
		}
	}
	return err
}

func writeM8RuntimeProfileExclusiveV1(name, path string) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	profile := pprof.Lookup(name)
	if profile == nil {
		err = fmt.Errorf("M8 runtime profile %s unavailable", name)
	} else {
		err = profile.WriteTo(file, 0)
	}
	err = errors.Join(err, file.Close())
	if err != nil {
		_ = os.Remove(path)
	}
	return err
}

var m8ProfileArtifactNamesV1 = [...]string{"allocs_baseline.pprof", "cpu.pprof", "trace.out", "heap.pprof", "allocs.pprof", "block.pprof", "mutex.pprof"}

const m8BenchmarkExecutableMaxBytesV1 = 512 << 20
const m8ProfileArtifactMaxBytesV1 = 512 << 20
const m8ProfileArtifactDecodeBaseTimeoutV1 = time.Minute
const m8ProfileArtifactDecodePerMiBTimeoutV1 = 500 * time.Millisecond

func m8BenchmarkExecutableSHA256V1(path string) (string, error) {
	canonical, err := m8CanonicalPathV1(path)
	if err != nil {
		return "", err
	}
	file, err := os.Open(canonical)
	if err != nil {
		return "", err
	}
	defer file.Close()
	info, err := file.Stat()
	if err != nil || !info.Mode().IsRegular() || info.Mode()&0o111 == 0 || info.Size() > m8BenchmarkExecutableMaxBytesV1 {
		return "", errors.New("invalid or oversized M8 benchmark executable")
	}
	hash := sha256.New()
	if _, err := io.Copy(hash, io.LimitReader(file, m8BenchmarkExecutableMaxBytesV1+1)); err != nil {
		return "", err
	}
	return hex.EncodeToString(hash.Sum(nil)), nil
}

func m8ProfileArtifactsV1(paths []string) ([]m8ProductionProfileArtifactV1, error) {
	if len(paths) != len(m8ProfileArtifactNamesV1) {
		return nil, errors.New("incomplete M8 profile artifact set")
	}
	artifacts := make([]m8ProductionProfileArtifactV1, 0, len(paths))
	expected, seen := make(map[string]bool, len(paths)), make(map[string]bool, len(paths))
	for _, name := range m8ProfileArtifactNamesV1 {
		expected[name] = true
	}
	for _, path := range paths {
		absolute, err := filepath.Abs(path)
		if err != nil {
			return nil, fmt.Errorf("resolve M8 profile path: %w", err)
		}
		resolved, err := filepath.EvalSymlinks(absolute)
		if err != nil {
			return nil, fmt.Errorf("resolve M8 profile %q: %w", path, err)
		}
		info, err := os.Stat(resolved)
		name := filepath.Base(resolved)
		if err != nil || !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > m8ProfileArtifactMaxBytesV1 || seen[resolved] || !expected[name] {
			return nil, fmt.Errorf("invalid M8 profile %q", path)
		}
		file, err := os.Open(resolved)
		if err != nil {
			return nil, fmt.Errorf("read M8 profile %q: %w", path, err)
		}
		hash := sha256.New()
		bytesRead, copyErr := io.Copy(hash, io.LimitReader(file, m8ProfileArtifactMaxBytesV1+1))
		closeErr := file.Close()
		if copyErr != nil || closeErr != nil {
			return nil, fmt.Errorf("hash M8 profile %q: %w", path, errors.Join(copyErr, closeErr))
		}
		if bytesRead > m8ProfileArtifactMaxBytesV1 {
			return nil, fmt.Errorf("oversized M8 profile %q", path)
		}
		if err := m8ValidateProfileArtifactV1(resolved, name, info.Size()); err != nil {
			return nil, err
		}
		artifacts = append(artifacts, m8ProductionProfileArtifactV1{Path: resolved, Bytes: info.Size(), SHA256: hex.EncodeToString(hash.Sum(nil))})
		seen[resolved] = true
		delete(expected, name)
	}
	if len(expected) != 0 {
		return nil, errors.New("incomplete M8 profile artifact set")
	}
	return artifacts, nil
}

func m8ProfileArtifactDecodeTimeoutV1(bytes int64) time.Duration {
	bytes = min(max(bytes, int64(0)), int64(m8ProfileArtifactMaxBytesV1))
	return m8ProfileArtifactDecodeBaseTimeoutV1 + time.Duration((bytes+(1<<20)-1)/(1<<20))*m8ProfileArtifactDecodePerMiBTimeoutV1
}

func m8ValidateProfileArtifactV1(path, name string, bytes int64) error {
	ctx, cancel := context.WithTimeout(context.Background(), m8ProfileArtifactDecodeTimeoutV1(bytes))
	defer cancel()
	args := []string{"tool"}
	if name == "trace.out" {
		args = append(args, "trace", "-d=wire", path)
	} else {
		args = append(args, "pprof", "-raw", path)
	}
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Stdout, cmd.Stderr = io.Discard, io.Discard
	if err := cmd.Run(); err != nil {
		if ctx.Err() != nil {
			return fmt.Errorf("decode M8 profile %q: %w", path, ctx.Err())
		}
		return fmt.Errorf("decode M8 profile %q: %w", path, err)
	}
	return nil
}

type m8CanonicalResultV1 struct {
	ID    string
	Score float32
}

type m8CanonicalRefResultV1 struct {
	ID    []byte
	Score float32
}

type m8CanonicalRefHeapEntryV1 struct {
	result m8CanonicalRefResultV1
	hash   uint64
	index  int
	next   *m8CanonicalRefHeapEntryV1
}

type m8CanonicalRefHeapV1 []*m8CanonicalRefHeapEntryV1

func (h m8CanonicalRefHeapV1) Len() int { return len(h) }
func (h m8CanonicalRefHeapV1) Less(i, j int) bool {
	return m8CanonicalRefBetterV1(h[j].result, h[i].result)
}
func (h m8CanonicalRefHeapV1) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}
func (h *m8CanonicalRefHeapV1) Push(value any) {
	entry := value.(*m8CanonicalRefHeapEntryV1)
	entry.index = len(*h)
	*h = append(*h, entry)
}
func (h *m8CanonicalRefHeapV1) Pop() any {
	old := *h
	entry := old[len(old)-1]
	old[len(old)-1] = nil
	entry.index = -1
	*h = old[:len(old)-1]
	return entry
}

type m8CanonicalRefTopKV1 struct {
	topK          int
	heap          m8CanonicalRefHeapV1
	byHash        map[uint64]*m8CanonicalRefHeapEntryV1
	idComparisons uint64
}

const m8CanonicalResultContractV1 = collections.VectorPartitionCanonicalScoreContractV1

func m8CanonicalResultsV1(in []m8CanonicalResultV1, topK int) []m8CanonicalResultV1 {
	if topK <= 0 {
		return nil
	}
	for _, result := range in {
		if result.ID == "" || math.IsNaN(float64(result.Score)) || math.IsInf(float64(result.Score), 0) {
			return nil
		}
	}
	ordered := append([]m8CanonicalResultV1(nil), in...)
	sort.Slice(ordered, func(i, j int) bool {
		return ordered[i].Score > ordered[j].Score || ordered[i].Score == ordered[j].Score && ordered[i].ID < ordered[j].ID
	})
	seen := make(map[string]struct{}, min(topK, len(ordered)))
	out := make([]m8CanonicalResultV1, 0, min(topK, len(ordered)))
	for _, result := range ordered {
		if _, ok := seen[result.ID]; ok {
			continue
		}
		seen[result.ID] = struct{}{}
		out = append(out, result)
		if len(out) == topK {
			break
		}
	}
	return out
}

func m8CanonicalRefResultsV1(results []m8CanonicalRefResultV1, topK int) []m8CanonicalRefResultV1 {
	slices.SortFunc(results, func(a, b m8CanonicalRefResultV1) int {
		if a.Score > b.Score {
			return -1
		}
		if a.Score < b.Score {
			return 1
		}
		return bytes.Compare(a.ID, b.ID)
	})
	if len(results) > topK {
		results = results[:topK]
	}
	return results
}

func m8CanonicalRefBetterV1(a, b m8CanonicalRefResultV1) bool {
	return a.Score > b.Score || a.Score == b.Score && bytes.Compare(a.ID, b.ID) < 0
}

func m8CanonicalRefIDHashV1(id []byte) uint64 {
	const (
		offset = uint64(14695981039346656037)
		prime  = uint64(1099511628211)
	)
	hash := offset
	for _, value := range id {
		hash ^= uint64(value)
		hash *= prime
	}
	return hash
}

func newM8CanonicalRefTopKV1(topK int) *m8CanonicalRefTopKV1 {
	return &m8CanonicalRefTopKV1{topK: topK, heap: make(m8CanonicalRefHeapV1, 0, max(0, topK)), byHash: make(map[uint64]*m8CanonicalRefHeapEntryV1, max(0, topK))}
}

func (top *m8CanonicalRefTopKV1) add(candidate m8CanonicalRefResultV1) bool {
	if top == nil || top.topK <= 0 || len(candidate.ID) == 0 || math.IsNaN(float64(candidate.Score)) || math.IsInf(float64(candidate.Score), 0) {
		return false
	}
	hash := m8CanonicalRefIDHashV1(candidate.ID)
	for entry := top.byHash[hash]; entry != nil; entry = entry.next {
		top.idComparisons++
		if bytes.Equal(entry.result.ID, candidate.ID) {
			if candidate.Score > entry.result.Score {
				entry.result.Score = candidate.Score
				heap.Fix(&top.heap, entry.index)
			}
			return true
		}
	}
	if len(top.heap) < top.topK {
		entry := &m8CanonicalRefHeapEntryV1{result: candidate, hash: hash, index: -1, next: top.byHash[hash]}
		top.byHash[hash] = entry
		heap.Push(&top.heap, entry)
		return true
	}
	worst := top.heap[0]
	if !m8CanonicalRefBetterV1(candidate, worst.result) {
		return true
	}
	chain := top.byHash[worst.hash]
	if chain == worst {
		if worst.next == nil {
			delete(top.byHash, worst.hash)
		} else {
			top.byHash[worst.hash] = worst.next
		}
	} else {
		for chain != nil && chain.next != worst {
			chain = chain.next
		}
		if chain == nil {
			return false
		}
		chain.next = worst.next
	}
	worst.result, worst.hash, worst.next = candidate, hash, top.byHash[hash]
	top.byHash[hash] = worst
	heap.Fix(&top.heap, worst.index)
	return true
}

func (top *m8CanonicalRefTopKV1) results() []m8CanonicalRefResultV1 {
	if top == nil || top.topK <= 0 {
		return nil
	}
	results := make([]m8CanonicalRefResultV1, len(top.heap))
	for i := range top.heap {
		results[i] = top.heap[i].result
	}
	return m8CanonicalRefResultsV1(results, top.topK)
}

func m8MaterializeCanonicalRefsV1(refs []m8CanonicalRefResultV1) []m8CanonicalResultV1 {
	out := make([]m8CanonicalResultV1, len(refs))
	for i := range refs {
		out[i] = m8CanonicalResultV1{ID: string(refs[i].ID), Score: refs[i].Score}
	}
	return out
}

func m8TruthCacheIdentityV1(fixture fixtureManifest, topK int) string {
	b, _ := json.Marshal(struct {
		Checksum         string
		Dimensions, TopK int
		Metric, Contract string
	}{fixture.Checksum, fixture.Dimensions, topK, fixture.Metric, collections.VectorPartitionCanonicalScoreContractV1})
	if fixture.Generator == externalFixtureGeneratorV1 {
		// Query-only consumers do not recompute the corpus/truth checksum. Bind
		// their verified file hashes and shape too, so changing bytes plus a file
		// hash cannot reuse a truth artifact carrying a stale fixture checksum.
		b, _ = json.Marshal(struct {
			Fixture  fixtureManifest
			TopK     int
			Contract string
		}{fixture, topK, collections.VectorPartitionCanonicalScoreContractV1})
	}
	s := sha256.Sum256(b)
	return hex.EncodeToString(s[:])
}

func m8TruthCacheArtifactPathV1(cacheDir, identity string) string {
	return filepath.Join(cacheDir, "m8_canonical_truth_"+identity+".json")
}

// m8PublishTruthCacheV1 exposes a complete cache only after it is closed and
// atomically linked into its final no-replace name.
func m8PublishTruthCacheV1(path, expectedDigest string, write func(io.Writer) error) (string, bool, error) {
	return m8PublishTruthCacheWithDirectorySyncV1(path, expectedDigest, write, m8SyncDirectoryV1)
}

func m8PublishTruthCacheWithDirectorySyncV1(path, expectedDigest string, write func(io.Writer) error, syncDirectory func(string) error) (string, bool, error) {
	file, err := os.CreateTemp(filepath.Dir(path), ".m8_canonical_truth_*.tmp")
	if err != nil {
		return "", false, err
	}
	tempPath := file.Name()
	defer os.Remove(tempPath)
	defer file.Close()
	hash := sha256.New()
	if err := write(io.MultiWriter(file, hash)); err != nil {
		return "", false, err
	}
	if err := file.Chmod(0o644); err != nil {
		return "", false, err
	}
	if err := file.Sync(); err != nil {
		return "", false, err
	}
	if err := file.Close(); err != nil {
		return "", false, err
	}
	artifactSHA256 := hex.EncodeToString(hash.Sum(nil))
	if expectedDigest != "" && artifactSHA256 != expectedDigest {
		return "", false, errors.New("computed canonical truth cache artifact does not match independently trusted digest")
	}
	if err := os.Link(tempPath, path); err != nil {
		return "", false, err
	}
	if err := syncDirectory(filepath.Dir(path)); err != nil {
		return artifactSHA256, true, fmt.Errorf("sync canonical truth-cache directory: %w", err)
	}
	return artifactSHA256, true, nil
}

// m8ReadTruthCacheV1 performs the bounded, streaming cache validation shared
// by live replay and retained qualification evidence.
func m8ReadTruthCacheV1(path string, fixture fixtureManifest, queryCount, topK int, sourceRows uint64, expectedDigest string) ([][]m8CanonicalResultV1, string, error) {
	maxBytes, err := m8TruthCacheMaxBytesV1(queryCount, topK, fixture.Vectors)
	if err != nil {
		return nil, "", err
	}
	fileHandle, err := os.Open(path)
	if err != nil {
		return nil, "", err
	}
	counter := &m8CountingReaderV1{Reader: io.LimitReader(fileHandle, maxBytes+1)}
	hasher := sha256.New()
	stream := io.TeeReader(counter, hasher)
	decoder := json.NewDecoder(stream)
	decoder.UseNumber()
	var file m8TruthCacheFileV1
	err = m8DecodeTruthCacheStreamV1(decoder, &file, queryCount, topK)
	if err == nil {
		if _, trailingErr := decoder.Token(); trailingErr != io.EOF {
			if trailingErr == nil {
				err = errors.New("canonical truth cache contains trailing JSON")
			} else {
				err = trailingErr
			}
		}
	}
	if _, copyErr := io.Copy(io.Discard, stream); err == nil && copyErr != nil {
		err = copyErr
	}
	closeErr := fileHandle.Close()
	if err == nil && closeErr != nil {
		err = closeErr
	}
	if counter.N > maxBytes {
		return nil, "", fmt.Errorf("canonical truth cache exceeds %d-byte bound before decode", maxBytes)
	}
	if err != nil {
		return nil, "", err
	}
	identity := m8TruthCacheIdentityV1(fixture, topK)
	if file.SchemaVersion != 1 || file.Identity != identity || file.Contract != collections.VectorPartitionCanonicalScoreContractV1 || file.DatasetChecksum != fixture.Checksum || file.Dimensions != fixture.Dimensions || file.Metric != fixture.Metric || file.TopK != topK || len(file.Truth) != queryCount {
		return nil, "", errors.New("canonical truth cache identity/schema mismatch")
	}
	if err := m8ValidateCachedTruthV1(file.Truth, file.TruthSHA256, topK, sourceRows, fixture.Vectors); err != nil {
		return nil, "", fmt.Errorf("canonical truth cache semantic mismatch: %w", err)
	}
	artifactSHA := hex.EncodeToString(hasher.Sum(nil))
	if expectedDigest == "" || artifactSHA != expectedDigest {
		return nil, "", errors.New("canonical truth cache artifact digest is absent or does not match independently trusted digest")
	}
	return file.Truth, artifactSHA, nil
}

func m8DecodeTruthCacheStreamV1(d *json.Decoder, file *m8TruthCacheFileV1, queryCount, topK int) error {
	token, err := d.Token()
	if err != nil {
		return err
	}
	if token != json.Delim('{') {
		return errors.New("canonical truth cache must be an object")
	}
	seen := map[string]bool{}
	for d.More() {
		keyToken, err := d.Token()
		if err != nil {
			return err
		}
		key, ok := keyToken.(string)
		if !ok || seen[key] {
			return errors.New("canonical truth cache has duplicate or invalid field")
		}
		seen[key] = true
		switch key {
		case "schema_version":
			file.SchemaVersion, err = m8DecodeIntTokenV1(d)
		case "identity":
			file.Identity, err = m8DecodeStringTokenV1(d)
		case "contract":
			file.Contract, err = m8DecodeStringTokenV1(d)
		case "dataset_checksum":
			file.DatasetChecksum, err = m8DecodeStringTokenV1(d)
		case "dimensions":
			file.Dimensions, err = m8DecodeIntTokenV1(d)
		case "metric":
			file.Metric, err = m8DecodeStringTokenV1(d)
		case "top_k":
			file.TopK, err = m8DecodeIntTokenV1(d)
		case "truth_sha256":
			file.TruthSHA256, err = m8DecodeStringTokenV1(d)
		case "truth":
			file.Truth, err = m8DecodeTruthRowsStreamV1(d, queryCount, topK)
		default:
			return fmt.Errorf("canonical truth cache has unknown field %q", key)
		}
		if err != nil {
			return err
		}
	}
	if _, err := d.Token(); err != nil {
		return err
	}
	if len(seen) != 9 {
		return errors.New("canonical truth cache missing required field")
	}
	return nil
}
func m8DecodeStringTokenV1(d *json.Decoder) (string, error) {
	token, err := d.Token()
	if err != nil {
		return "", err
	}
	value, ok := token.(string)
	if !ok {
		return "", errors.New("canonical truth cache field must be string")
	}
	return value, nil
}
func m8DecodeIntTokenV1(d *json.Decoder) (int, error) {
	token, err := d.Token()
	if err != nil {
		return 0, err
	}
	number, ok := token.(json.Number)
	if !ok {
		return 0, errors.New("canonical truth cache field must be integer")
	}
	value, err := strconv.Atoi(string(number))
	return value, err
}
func m8DecodeTruthRowsStreamV1(d *json.Decoder, queryCount, topK int) ([][]m8CanonicalResultV1, error) {
	token, err := d.Token()
	if err != nil {
		return nil, err
	}
	if token == nil {
		return nil, nil
	}
	if token != json.Delim('[') {
		return nil, errors.New("canonical truth cache truth must be array")
	}
	truth := make([][]m8CanonicalResultV1, 0, queryCount)
	for d.More() {
		if len(truth) >= queryCount {
			return nil, errors.New("canonical truth cache has too many query rows")
		}
		row, err := m8DecodeTruthRowStreamV1(d, topK)
		if err != nil {
			return nil, err
		}
		truth = append(truth, row)
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	return truth, nil
}
func m8DecodeTruthRowStreamV1(d *json.Decoder, topK int) ([]m8CanonicalResultV1, error) {
	token, err := d.Token()
	if err != nil || token != json.Delim('[') {
		return nil, errors.New("canonical truth cache row must be array")
	}
	row := make([]m8CanonicalResultV1, 0, topK)
	for d.More() {
		if len(row) >= topK {
			return nil, errors.New("canonical truth cache row exceeds top_k")
		}
		token, err := d.Token()
		if err != nil || token != json.Delim('{') {
			return nil, errors.New("canonical truth cache result must be object")
		}
		var result m8CanonicalResultV1
		fields := map[string]bool{}
		for d.More() {
			keyToken, err := d.Token()
			if err != nil {
				return nil, err
			}
			key, ok := keyToken.(string)
			if !ok || fields[key] {
				return nil, errors.New("canonical truth cache result has duplicate field")
			}
			fields[key] = true
			if key == "ID" {
				result.ID, err = m8DecodeStringTokenV1(d)
			} else if key == "Score" {
				var token any
				token, err = d.Token()
				number, ok := token.(json.Number)
				if err == nil && !ok {
					err = errors.New("canonical truth cache score must be number")
				}
				if err == nil {
					value, parseErr := strconv.ParseFloat(string(number), 32)
					if parseErr != nil {
						err = parseErr
					} else {
						result.Score = float32(value)
					}
				}
			} else {
				return nil, fmt.Errorf("canonical truth cache result unknown field %q", key)
			}
			if err != nil {
				return nil, err
			}
		}
		if _, err := d.Token(); err != nil {
			return nil, err
		}
		if len(fields) != 2 {
			return nil, errors.New("canonical truth cache result missing field")
		}
		row = append(row, result)
	}
	if _, err := d.Token(); err != nil {
		return nil, err
	}
	return row, nil
}

type m8CountingReaderV1 struct {
	io.Reader
	N int64
}

func (r *m8CountingReaderV1) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	r.N += int64(n)
	return n, err
}

// m8TruthCacheMaxBytesV1 tightly bounds canonical JSON from the declared
// deterministic ID domain; raw cache bytes are streamed, never retained.
func m8TruthCacheMaxBytesV1(queryCount, topK, fixtureVectors int) (int64, error) {
	if queryCount < 0 || topK < 1 || fixtureVectors < 1 {
		return 0, errors.New("invalid canonical truth cache shape")
	}
	perQuery := min(topK, fixtureVectors)
	results, err := memoryMul(int64(queryCount), int64(perQuery))
	if err != nil {
		return 0, err
	}
	idBytes := int64(len(fmt.Sprintf("doc-%06d", fixtureVectors-1)))
	// 64 covers JSON punctuation/key names plus a maximal float32 spelling.
	resultBytes, err := memoryMul(results, 64+idBytes)
	if err != nil {
		return 0, err
	}
	queryBytes, err := memoryMul(int64(queryCount), 4)
	if err != nil {
		return 0, err
	}
	return memoryAdd(4<<10, resultBytes, queryBytes)
}

func m8TruthContentSHA256V1(truth [][]m8CanonicalResultV1) (string, error) {
	h := sha256.New()
	if err := m8WriteTruthJSONV1(h, truth); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func m8WriteTruthJSONV1(w io.Writer, truth [][]m8CanonicalResultV1) error {
	if _, err := io.WriteString(w, "["); err != nil {
		return err
	}
	for i, row := range truth {
		if i > 0 {
			if _, err := io.WriteString(w, ","); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(w, "["); err != nil {
			return err
		}
		for j, result := range row {
			if j > 0 {
				if _, err := io.WriteString(w, ","); err != nil {
					return err
				}
			}
			raw, err := json.Marshal(result)
			if err != nil {
				return err
			}
			if _, err := w.Write(raw); err != nil {
				return err
			}
		}
		if _, err := io.WriteString(w, "]"); err != nil {
			return err
		}
	}
	_, err := io.WriteString(w, "]")
	return err
}
func m8WriteTruthCacheJSONV1(w io.Writer, file m8TruthCacheFileV1) error {
	quote := func(value any) error {
		raw, err := json.Marshal(value)
		if err != nil {
			return err
		}
		_, err = w.Write(raw)
		return err
	}
	if _, err := io.WriteString(w, `{"schema_version":`); err != nil {
		return err
	}
	if err := quote(file.SchemaVersion); err != nil {
		return err
	}
	for _, field := range []struct {
		name  string
		value any
	}{{"identity", file.Identity}, {"contract", file.Contract}, {"dataset_checksum", file.DatasetChecksum}, {"dimensions", file.Dimensions}, {"metric", file.Metric}, {"top_k", file.TopK}, {"truth_sha256", file.TruthSHA256}} {
		if _, err := io.WriteString(w, `,"`+field.name+`":`); err != nil {
			return err
		}
		if err := quote(field.value); err != nil {
			return err
		}
	}
	if _, err := io.WriteString(w, `,"truth":`); err != nil {
		return err
	}
	if err := m8WriteTruthJSONV1(w, file.Truth); err != nil {
		return err
	}
	_, err := io.WriteString(w, "}")
	return err
}

func m8ValidateCachedTruthV1(truth [][]m8CanonicalResultV1, wantSHA256 string, topK int, sourceRows uint64, fixtureVectors int) error {
	if wantSHA256 == "" {
		return errors.New("missing truth_sha256")
	}
	gotSHA256, err := m8TruthContentSHA256V1(truth)
	if err != nil {
		return err
	}
	if gotSHA256 != wantSHA256 {
		return errors.New("truth_sha256 mismatch")
	}
	expected := topK
	if sourceRows > 0 && uint64(expected) > sourceRows {
		expected = int(sourceRows)
	}
	for query, row := range truth {
		if len(row) == 0 || len(row) > topK || (sourceRows > 0 && len(row) != expected) {
			return fmt.Errorf("query=%d result count=%d", query, len(row))
		}
		seen := make(map[string]struct{}, len(row))
		for i, result := range row {
			if result.ID == "" || math.IsNaN(float64(result.Score)) || math.IsInf(float64(result.Score), 0) {
				return fmt.Errorf("query=%d result=%d invalid ID or score", query, i)
			}
			if _, duplicate := seen[result.ID]; duplicate {
				return fmt.Errorf("query=%d duplicate ID %q", query, result.ID)
			}
			if !m8FixtureDocumentIDValidV1(result.ID, fixtureVectors) {
				return fmt.Errorf("query=%d result=%d ID %q outside deterministic fixture domain", query, i, result.ID)
			}
			seen[result.ID] = struct{}{}
			if i > 0 && (row[i-1].Score < result.Score || (row[i-1].Score == result.Score && row[i-1].ID > result.ID)) {
				return fmt.Errorf("query=%d noncanonical result order", query)
			}
		}
	}
	return nil
}

func m8FixtureDocumentIDValidV1(id string, vectors int) bool {
	if vectors < 1 {
		return false
	}
	if !strings.HasPrefix(id, "doc-") {
		return false
	}
	ordinal, err := strconv.Atoi(strings.TrimPrefix(id, "doc-"))
	return err == nil && ordinal >= 0 && ordinal < vectors && id == fmt.Sprintf("doc-%06d", ordinal)
}

func m8ExactTruthV1(collection *collections.Collection, manifest collections.VectorPartitionManifestV1, queries [][]float64, topK int) ([][]m8CanonicalResultV1, error) {
	if topK < 1 {
		return nil, errors.New("M8 canonical source oracle requires positive top_k")
	}
	source, rows, err := collection.ReadVectorPartitionRouterSourceRowsV1(partitionHNSWIndex)
	if err != nil {
		return nil, fmt.Errorf("M8 canonical source oracle: %w", err)
	}
	if source.Generation != manifest.SourceGeneration || source.Checksum != manifest.SourceChecksum || source.SchemaHash != manifest.SourceSchemaHash || source.RowCount != manifest.SourceRowCount || len(rows) != int(source.RowCount) {
		return nil, errors.New("M8 canonical source oracle identity does not match the pinned partition generation")
	}
	return m8ExactTruthRowsV1(rows, queries, topK)
}

func m8ExactTruthFixtureV1(vectors, queries [][]float64, topK int) ([][]m8CanonicalResultV1, error) {
	rows := make([]collections.VectorPartitionRouterSourceRowV1, len(vectors))
	for i, vector := range vectors {
		values := make([]float32, len(vector))
		for j := range vector {
			values[j] = float32(vector[j])
		}
		rows[i] = collections.VectorPartitionRouterSourceRowV1{VectorOrdinal: uint64(i), DocumentID: []byte(fmt.Sprintf("doc-%06d", i)), Values: values}
	}
	return m8ExactTruthRowsV1(rows, queries, topK)
}

func m8ExactTruthRowsV1(rows []collections.VectorPartitionRouterSourceRowV1, queries [][]float64, topK int) ([][]m8CanonicalResultV1, error) {
	if topK < 1 || len(rows) == 0 {
		return nil, errors.New("M8 canonical source oracle requires positive rows and top_k")
	}
	truth := make([][]m8CanonicalResultV1, len(queries))
	for i, query64 := range queries {
		query := m8Query32V1(query64)
		scorer, scoreErr := collections.NewCanonicalVectorPartitionCosineScorerV1(query)
		if scoreErr != nil {
			return nil, fmt.Errorf("M8 canonical source oracle query=%d: %w", i, scoreErr)
		}
		refs := newM8CanonicalRefTopKV1(min(topK, len(rows)))
		for ordinal, row := range rows {
			score, scoreErr := scorer.ScoreV1(row.Values)
			if scoreErr != nil {
				return nil, fmt.Errorf("M8 canonical source oracle query=%d ordinal=%d: %w", i, ordinal, scoreErr)
			}
			if !refs.add(m8CanonicalRefResultV1{ID: row.DocumentID, Score: score}) {
				return nil, fmt.Errorf("M8 canonical source oracle query=%d ordinal=%d: retain canonical result", i, ordinal)
			}
		}
		truth[i] = m8MaterializeCanonicalRefsV1(refs.results())
		if len(truth[i]) != min(topK, len(rows)) {
			return nil, fmt.Errorf("M8 canonical source oracle query=%d results=%d", i, len(truth[i]))
		}
	}
	return truth, nil
}

func m8CanonicalIDsV1(results []m8CanonicalResultV1) []string {
	ids := make([]string, len(results))
	for i := range results {
		ids[i] = results[i].ID
	}
	return ids
}

func m8CanonicalParityV1(want, got []m8CanonicalResultV1) (idParity, scoreParity bool) {
	if len(want) != len(got) {
		return false, false
	}
	idParity, scoreParity = true, true
	for i := range want {
		if want[i].ID != got[i].ID {
			idParity = false
		}
		if math.Float32bits(want[i].Score) != math.Float32bits(got[i].Score) {
			scoreParity = false
		}
	}
	return idParity, scoreParity
}

func m8CanonicalRecallV1(want, got []m8CanonicalResultV1) float64 {
	return m8IDRecallV1(m8CanonicalIDsV1(want), m8CanonicalIDsV1(got))
}

type m8AttributionHarnessV1 struct {
	assets            *m8ProductionMultiGroupAssetsV1
	searchers         []*collections.VectorPartitionLocalSearcherV1
	servingPartitions []uint32
	domainGraphs      bool
}

func newM8AttributionHarnessV1(assets *m8ProductionMultiGroupAssetsV1) (_ *m8AttributionHarnessV1, resultErr error) {
	if assets == nil || assets.collection == nil || assets.router == nil || assets.manifest.PartitionCount == 0 || len(assets.manifest.Placements) != int(assets.manifest.PartitionCount) {
		return nil, errors.New("incomplete M8 attribution assets")
	}
	seen := make([]bool, assets.manifest.PartitionCount)
	for _, placement := range assets.manifest.Placements {
		if placement.PartitionID >= assets.manifest.PartitionCount || seen[placement.PartitionID] {
			return nil, errors.New("incomplete or duplicate M8 attribution placement")
		}
		seen[placement.PartitionID] = true
	}
	domainGraphs := m8ManifestUsesDomainGraphsV1(assets.manifest)
	servingPartitions, err := m8ServingPartitionsV1(assets.manifest, domainGraphs)
	if err != nil {
		return nil, err
	}
	h := &m8AttributionHarnessV1{assets: assets, searchers: make([]*collections.VectorPartitionLocalSearcherV1, assets.manifest.PartitionCount), servingPartitions: servingPartitions, domainGraphs: domainGraphs}
	defer func() {
		if resultErr != nil {
			resultErr = errors.Join(resultErr, h.Close())
		}
	}()
	for _, partition := range h.servingPartitions {
		searcher, err := m8OpenExactVariantPartitionV1(context.Background(), assets, partition)
		if err != nil {
			return nil, fmt.Errorf("open M8 attribution partition %d: %w", partition, err)
		}
		h.searchers[partition] = searcher
	}
	return h, nil
}

func m8OpenExactVariantPartitionV1(ctx context.Context, assets *m8ProductionMultiGroupAssetsV1, partition uint32) (*collections.VectorPartitionLocalSearcherV1, error) {
	if assets == nil || assets.collection == nil || assets.graphVariant == "" {
		return nil, errors.New("incomplete M8 exact-variant assets")
	}
	if assets.graphVariant == collections.VectorPartitionLocalGraphVariantConnectivityPreservingVamanaR64L256Alpha1_2V1 {
		return assets.collection.OpenVectorPartitionLocalSearcherForGenerationWithContextV1(ctx, partitionHNSWIndex, assets.manifest.Generation, partition)
	}
	for i := range assets.manifest.Assets {
		asset := assets.manifest.Assets[i]
		if asset.PartitionID == partition {
			return assets.collection.OpenVectorPartitionLocalSearcherForOfflineAssetVariantWithContextV1(ctx, partitionHNSWIndex, assets.manifest, asset, assets.graphVariant)
		}
	}
	return nil, fmt.Errorf("M8 exact-variant partition %d is missing", partition)
}

func (h *m8AttributionHarnessV1) Close() error {
	if h == nil {
		return nil
	}
	var err error
	for i, searcher := range h.searchers {
		if searcher != nil {
			err = errors.Join(err, searcher.Close())
			h.searchers[i] = nil
		}
	}
	return err
}

func (h *m8AttributionHarnessV1) route(ctx context.Context, query []float32, probes int, mode string, candidates int) ([]uint32, error) {
	result, err := h.assets.router.SearchWithContextV1(ctx, query, collections.VectorPartitionRouterSearchOptionsV3{Mode: mode, ScoreBudget: candidates, PartitionProbes: probes})
	if err != nil {
		return nil, err
	}
	if len(result.Partitions) != probes {
		return nil, fmt.Errorf("M8 attribution router selected %d domains, want %d", len(result.Partitions), probes)
	}
	domains := make([]uint32, len(result.Partitions))
	for i, partition := range result.Partitions {
		domains[i] = partition.PartitionID
	}
	return h.partitionsForDomains(domains)
}

func (h *m8AttributionHarnessV1) partitionsForDomains(domains []uint32) ([]uint32, error) {
	if h == nil || h.assets == nil {
		return nil, errors.New("incomplete M8 attribution harness")
	}
	if h.domainGraphs {
		return m8AttributionAnchorsForDomainsV1(h.assets.manifest, len(h.searchers), domains)
	}
	return m8AttributionPacksForDomainsV1(h.assets.manifest, len(h.searchers), domains)
}

func m8ServingPartitionsV1(manifest collections.VectorPartitionManifestV1, domainGraphs bool) ([]uint32, error) {
	if !domainGraphs {
		partitions := make([]uint32, manifest.PartitionCount)
		for i := range partitions {
			partitions[i] = uint32(i)
		}
		return partitions, nil
	}
	domains := make([]uint32, manifest.DomainCount)
	for i := range domains {
		domains[i] = uint32(i)
	}
	return m8AttributionAnchorsForDomainsV1(manifest, int(manifest.PartitionCount), domains)
}

func m8AttributionAnchorsForDomainsV1(manifest collections.VectorPartitionManifestV1, searcherCount int, domains []uint32) ([]uint32, error) {
	packs, err := m8AttributionPacksForDomainsV1(manifest, searcherCount, domains)
	if err != nil {
		return nil, err
	}
	anchors := make([]uint32, 0, len(domains))
	for _, domain := range domains {
		found := false
		for _, mapping := range manifest.DomainPacks {
			if mapping.DomainID == domain {
				anchors = append(anchors, mapping.PackID)
				found = true
				break
			}
		}
		if !found {
			return nil, errors.New("M8 attribution routed domain has no anchor")
		}
	}
	if len(packs) < len(anchors) {
		return nil, errors.New("M8 attribution domain-pack coverage is incomplete")
	}
	return anchors, nil
}

func m8AttributionPacksForDomainsV1(manifest collections.VectorPartitionManifestV1, searcherCount int, domains []uint32) ([]uint32, error) {
	if manifest.DomainCount == 0 || manifest.DomainCount > manifest.PartitionCount || len(manifest.DomainPacks) != int(manifest.PartitionCount) || searcherCount != int(manifest.PartitionCount) {
		return nil, errors.New("M8 attribution domain-pack coverage is incomplete")
	}
	packs := make([]uint32, 0, len(domains))
	seen := make(map[uint32]struct{}, len(domains))
	for _, domainID := range domains {
		if domainID >= manifest.DomainCount {
			return nil, errors.New("M8 attribution router returned out-of-range domain")
		}
		if _, ok := seen[domainID]; ok {
			return nil, errors.New("M8 attribution router returned duplicate domain")
		}
		seen[domainID] = struct{}{}
		start := len(packs)
		for _, mapping := range manifest.DomainPacks {
			if mapping.DomainID == domainID {
				if mapping.PackID >= uint32(searcherCount) {
					return nil, errors.New("M8 attribution domain mapped to out-of-range pack")
				}
				packs = append(packs, mapping.PackID)
			}
		}
		if len(packs) == start {
			return nil, errors.New("M8 attribution routed domain has no physical packs")
		}
	}
	return packs, nil
}

func (h *m8AttributionHarnessV1) search(ctx context.Context, query []float32, partitions []uint32, topK, efSearch int, exact bool) ([]m8CanonicalResultV1, error) {
	results, _, err := h.searchWithMetrics(ctx, query, partitions, topK, efSearch, exact)
	return results, err
}

func (h *m8AttributionHarnessV1) searchWithMetrics(ctx context.Context, query []float32, partitions []uint32, topK, efSearch int, exact bool) ([]m8CanonicalResultV1, collections.VectorPartitionSearchMetricsV1, error) {
	return h.searchWithMetricsAndBestsV1(ctx, query, partitions, topK, efSearch, exact, nil)
}

func (h *m8AttributionHarnessV1) searchWithMetricsAndBestsV1(ctx context.Context, query []float32, partitions []uint32, topK, efSearch int, exact bool, bests []m8ExactPackBestV1) ([]m8CanonicalResultV1, collections.VectorPartitionSearchMetricsV1, error) {
	if bests != nil && (!exact || len(bests) != len(h.searchers)) {
		return nil, collections.VectorPartitionSearchMetricsV1{}, errors.New("invalid exact pack-best destination")
	}
	merged := make([]m8CanonicalResultV1, 0, len(partitions)*topK)
	var metrics collections.VectorPartitionSearchMetricsV1
	for _, partition := range partitions {
		if partition >= uint32(len(h.searchers)) || h.searchers[partition] == nil {
			return nil, metrics, errors.New("M8 attribution partition coverage is incomplete")
		}
		opts := collections.VectorPartitionSearchOptionsV1{TopK: topK, EfSearch: efSearch}
		var results []collections.VectorPartitionSearchResultV1
		var err error
		var partitionMetrics collections.VectorPartitionSearchMetricsV1
		if exact {
			results, _, err = h.searchers[partition].SearchExactWithOptionsV1(ctx, query, opts)
		} else {
			results, partitionMetrics, err = h.searchers[partition].SearchWithOptionsV1(ctx, query, opts)
		}
		if err != nil {
			return nil, metrics, fmt.Errorf("M8 attribution partition %d: %w", partition, err)
		}
		if bests != nil && len(results) > 0 {
			bests[partition] = m8ExactPackBestV1{Present: true, ID: results[0].ID, Score: results[0].Score}
		}
		if !exact {
			metrics.Candidates += partitionMetrics.Candidates
			metrics.Edges += partitionMetrics.Edges
		}
		for _, result := range results {
			merged = append(merged, m8CanonicalResultV1{ID: result.ID, Score: result.Score})
		}
	}
	return m8CanonicalResultsV1(merged, topK), metrics, nil
}

func (h *m8AttributionHarnessV1) packDiagnostics() ([]m8PartitionPackDiagnosticsV1, error) {
	diagnostics := make([]m8PartitionPackDiagnosticsV1, 0, len(h.servingPartitions))
	for partition, searcher := range h.searchers {
		if searcher == nil {
			continue
		}
		pack, err := searcher.PackDiagnosticsV1()
		if err != nil {
			return nil, fmt.Errorf("M8 partition %d diagnostics: %w", partition, err)
		}
		diagnostics = append(diagnostics, m8PartitionPackDiagnosticsV1{
			PartitionID: uint32(partition), Rows: pack.Rows, ReachableRows: pack.ReachableRows,
			TraversalRoots: pack.TraversalRoots, MaxLayer: pack.MaxLayer,
			RowsByLayer: append([]uint64(nil), pack.RowsByLayer...), EdgesByLayer: append([]uint64(nil), pack.EdgesByLayer...),
			Layer0DegreeLimit: pack.Layer0DegreeLimit, Layer0SaturatedRows: pack.Layer0SaturatedRows,
			Layer0ZeroIndegreeRows: pack.Layer0ZeroIndegreeRows, Layer0DuplicateEdges: pack.Layer0DuplicateEdges,
			Layer0ReciprocalEdges: pack.Layer0ReciprocalEdges, Layer0ReciprocalRatio: pack.Layer0ReciprocalRatio,
			Layer0Distances: pack.Layer0Distances,
			AuxiliaryEdges:  pack.AuxiliaryEdges, AuxiliaryCSRBytes: pack.AuxiliaryCSRBytes,
			AuxiliaryMaxDegree: pack.AuxiliaryMaxDegree, AuxiliaryDistances: pack.AuxiliaryDistances,
			CombinedReachableRows: pack.CombinedReachableRows,
		})
	}
	if len(diagnostics) != len(h.servingPartitions) {
		return nil, errors.New("M8 serving partition diagnostics are incomplete")
	}
	return diagnostics, nil
}

func m8PartitionLoadsV1(manifest collections.VectorPartitionManifestV1) ([]uint64, error) {
	if manifest.PartitionCount == 0 {
		return nil, errors.New("M8 partition loads require a positive partition count")
	}
	loads := make([]uint64, manifest.PartitionCount)
	add := func(memberships []collections.VectorPartitionMembershipV1) error {
		for _, membership := range memberships {
			if membership.PartitionID >= manifest.PartitionCount {
				return errors.New("M8 membership partition is out of range")
			}
			loads[membership.PartitionID]++
		}
		return nil
	}
	if err := add(manifest.Memberships); err != nil {
		return nil, err
	}
	if err := add(manifest.OverlapMemberships); err != nil {
		return nil, err
	}
	return loads, nil
}

func validM8ReciprocalRatioV1(reciprocal, edges uint64, ratio float64) bool {
	want := float64(0)
	if edges != 0 {
		want = float64(reciprocal) / float64(edges)
	}
	return !math.IsNaN(ratio) && !math.IsInf(ratio, 0) && math.Abs(ratio-want) <= 1e-12
}

func validM8GraphDistanceDistributionV1(distribution collections.VectorPartitionLocalGraphDistanceDistributionV1) bool {
	values := [...]float64{distribution.Min, distribution.Mean, distribution.P50, distribution.P95, distribution.P99, distribution.Max}
	if distribution.Count == 0 {
		return values == [6]float64{}
	}
	for _, value := range values {
		if math.IsNaN(value) || math.IsInf(value, 0) || value < -1e-6 || value > 2.000001 {
			return false
		}
	}
	return distribution.Min <= distribution.Mean && distribution.Mean <= distribution.Max &&
		distribution.Min <= distribution.P50 && distribution.P50 <= distribution.P95 &&
		distribution.P95 <= distribution.P99 && distribution.P99 <= distribution.Max
}

func m8Query32V1(in []float64) []float32 {
	out := make([]float32, len(in))
	for i := range in {
		out[i] = float32(in[i])
	}
	return out
}

func m8IDRecallV1(want, got []string) float64 {
	if len(want) == 0 {
		return 0
	}
	return float64(m8IDHitCountV1(want, got)) / float64(len(want))
}

func m8IDHitCountV1(want, got []string) int {
	seen := make(map[string]bool, len(got))
	for _, id := range got {
		seen[id] = true
	}
	found := 0
	for _, id := range want {
		if seen[id] {
			found++
		}
	}
	return found
}

func m8PercentileV1(values []uint64, percentile int) uint64 {
	if len(values) == 0 {
		return 0
	}
	ordered := append([]uint64(nil), values...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	index, ok := m8NearestRankPercentileIndexV1(uint64(len(ordered)), uint64(percentile))
	if !ok {
		return 0
	}
	return ordered[index]
}

func m8NearestRankPercentileIndexV1(samples, percentile uint64) (uint64, bool) {
	if samples == 0 || percentile == 0 || percentile > 100 {
		return 0, false
	}
	high, low := bits.Mul64(samples, percentile)
	quotient, remainder := bits.Div64(high, low, 100)
	if remainder != 0 {
		quotient++
	}
	if quotient == 0 {
		return 0, false
	}
	return quotient - 1, true
}

func m8GitDirtyInV1(workDir string, ignoredPaths ...string) bool {
	rootCommand := exec.Command("git", "rev-parse", "--show-toplevel")
	rootCommand.Dir = workDir
	rootRaw, err := rootCommand.Output()
	if err != nil {
		return true
	}
	root, err := m8CanonicalPathV1(strings.TrimSpace(string(rootRaw)))
	if err != nil {
		return true
	}
	args := []string{"status", "--porcelain", "--untracked-files=normal", "--", "."}
	for _, path := range ignoredPaths {
		if path == "" {
			continue
		}
		if !filepath.IsAbs(path) && workDir != "" {
			path = filepath.Join(workDir, path)
		}
		absolute, err := m8CanonicalPathV1(path)
		if err != nil {
			return true
		}
		relative, err := filepath.Rel(root, absolute)
		if err != nil {
			return true
		}
		if relative == ".." || strings.HasPrefix(relative, ".."+string(filepath.Separator)) {
			continue
		}
		// An ignored subtree inside the repository can hide modified tracked
		// source or unrelated pre-existing untracked files. Evidence roots must
		// therefore live outside the source repository; external roots never
		// appear in this repository-scoped status command and need no pathspec.
		return true
	}
	command := exec.Command("git", args...)
	command.Dir = root
	raw, err := command.Output()
	return err != nil || strings.TrimSpace(string(raw)) != ""
}

func m8CanonicalPathV1(path string) (string, error) {
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	current := absolute
	var suffix []string
	for {
		resolved, resolveErr := filepath.EvalSymlinks(current)
		if resolveErr == nil {
			for i := len(suffix) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, suffix[i])
			}
			return filepath.Clean(resolved), nil
		}
		parent := filepath.Dir(current)
		if parent == current {
			return "", resolveErr
		}
		suffix = append(suffix, filepath.Base(current))
		current = parent
	}
}

func m8SHA256V1(value string) bool {
	if len(value) != 64 {
		return false
	}
	_, err := hex.DecodeString(value)
	return err == nil
}

// Present distinguishes an empty eligible pack from a real zero-score result.
type m8ExactPackBestV1 struct {
	Present bool
	ID      string
	Score   float32
}

func m8SyncDirectoryV1(path string) error {
	if runtime.GOOS == "windows" {
		return nil
	}
	dir, err := os.Open(path)
	if err != nil {
		return err
	}
	defer func() { _ = dir.Close() }()
	return dir.Sync()
}

// m8QualityPackOwnersV1 validates the complete relation before any query masks
// are prepared. A logical domain may own several packs, but a pack has one owner.
func m8QualityPackOwnersV1(manifest collections.VectorPartitionManifestV1) ([]uint32, []int64, error) {
	p, d := int(manifest.PartitionCount), int(manifest.DomainCount)
	if p < 1 || p > maxPartitions || d < 1 || d > p || len(manifest.DomainPacks) != p {
		return nil, nil, errors.New("quality attribution requires complete domain-pack layout")
	}
	owners := make([]uint32, p)
	seen := make([]bool, p)
	costs := make([]int64, d)
	for _, m := range manifest.DomainPacks {
		if int(m.PackID) >= p || int(m.DomainID) >= d || seen[m.PackID] {
			return nil, nil, errors.New("duplicate or invalid quality pack owner")
		}
		seen[m.PackID] = true
		owners[m.PackID] = m.DomainID
		costs[m.DomainID]++
	}
	for _, c := range costs {
		if c == 0 {
			return nil, nil, errors.New("quality domain has no pack")
		}
	}
	return owners, costs, nil
}

var m8QualificationFixturesV1 = [...]fixtureManifest{
	{SchemaVersion: 1, Fixture: "deterministic_100000", Generator: "treedb_vector_partition_embedding_mixture_v1", Arithmetic: "ieee754_binary64_explicit_fma_v1", Vectors: 100000, Queries: 1000, Dimensions: 128, Metric: "cosine", Seed: 4017, Checksum: "ecc2224f386932e580e4956f2cfa852140d3134625971c3511bc0d5feddf9b95"},
	{SchemaVersion: 1, Fixture: "qualification_embedding_mixture_250000", Generator: "treedb_vector_partition_embedding_mixture_v1", Arithmetic: "ieee754_binary64_explicit_fma_v1", Vectors: 250000, Queries: 1000, Dimensions: 128, Metric: "cosine", Seed: 4016, Checksum: "d0c7c82ba868853aae9a4280161003d72714ad1701d41ed3169c2fa94d470d69"},
}

func m8QualificationContainedPathV1(root, path, label string) (string, error) {
	resolved, err := m8CanonicalPathV1(path)
	if err != nil {
		return "", fmt.Errorf("resolve %s: %w", label, err)
	}
	rel, err := filepath.Rel(root, resolved)
	if err != nil || rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return "", fmt.Errorf("%s is outside qualification root", label)
	}
	return resolved, nil
}

func m8QualificationExactFlagV1(args []string, name, want string) bool {
	found := false
	for i := 0; i < len(args); i++ {
		arg := args[i]
		if arg != name && arg != "-"+name {
			value := ""
			switch {
			case strings.HasPrefix(arg, name+"="):
				value = strings.TrimPrefix(arg, name+"=")
			case strings.HasPrefix(arg, "-"+name+"="):
				value = strings.TrimPrefix(arg, "-"+name+"=")
			default:
				continue
			}
			if found || value != want {
				return false
			}
			found = true
			continue
		}
		if found || i+1 == len(args) || args[i+1] != want {
			return false
		}
		found = true
		i++
	}
	return found
}

func m8QualificationBenchmarkExecutableV1(root, command, headSHA, executableSHA256 string) bool {
	if _, err := m8QualificationContainedPathV1(root, command, "benchmark executable"); err != nil {
		return false
	}
	digest, err := m8BenchmarkExecutableSHA256V1(command)
	if err != nil || digest != executableSHA256 {
		return false
	}
	build, err := buildinfo.ReadFile(command)
	if err != nil || build.Path != "github.com/tree-db/treedb-bench/cmd/treedb_vector_partition_bench" {
		return false
	}
	settings := make(map[string]string, len(build.Settings))
	for _, setting := range build.Settings {
		settings[setting.Key] = setting.Value
	}
	return settings["vcs.revision"] == headSHA && settings["vcs.modified"] == "false"
}

const m8QualificationKaHIPPythonSHA256V1 = "7d51cd6b48b521277f5caa4610a82126e315fa2be4df069823a8b1eeb5bd4a86"

const (
	m8QualificationPersistentAssetCapBytesV1 uint64 = 2 << 30
	m8QualificationPeakRSSCapBytesV1         uint64 = 4 << 30
	m8QualificationIndexMaxBytesV1                  = 1 << 20
	m8QualificationMatrixMaxBytesV1                 = 16 << 20
	m8QualificationTranscriptMaxBytesV1             = 2 << 20
)

// readBoundedRegularFileV1 reads a regular file without trusting a
// pre-allocation read of a caller-controlled path.
func readBoundedRegularFileV1(path string, maxBytes int64) ([]byte, error) {
	if maxBytes <= 0 {
		return nil, errors.New("invalid bounded file byte cap")
	}
	before, err := os.Stat(path)
	if err != nil || !before.Mode().IsRegular() {
		return nil, errors.New("bounded input is not a regular file")
	}
	if before.Size() <= 0 || before.Size() > maxBytes {
		return nil, fmt.Errorf("bounded input has invalid byte length (cap %d)", maxBytes)
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	raw, readErr := io.ReadAll(io.LimitReader(file, maxBytes+1))
	closeErr := file.Close()
	if readErr != nil {
		return nil, readErr
	}
	if closeErr != nil {
		return nil, closeErr
	}
	if len(raw) == 0 || int64(len(raw)) > maxBytes || int64(len(raw)) != before.Size() {
		return nil, fmt.Errorf("bounded input changed or exceeds %d-byte cap", maxBytes)
	}
	after, err := os.Stat(path)
	if err != nil || !after.Mode().IsRegular() || !os.SameFile(before, after) || after.Size() != before.Size() || !after.ModTime().Equal(before.ModTime()) {
		return nil, errors.New("bounded input changed while reading")
	}
	return raw, nil
}

func m8QualificationGitSHAV1(value string) bool {
	return len(value) == 40 && value == strings.ToLower(value) && validSHA(value)
}

type vectorPartitionSystemBenchMetricsV1 struct {
	Queries          int     `json:"queries"`
	CompletedQueries int     `json:"completed_queries"`
	ResultCount      int     `json:"result_count"`
	Errors           int     `json:"errors"`
	Timeouts         int     `json:"timeouts"`
	RecallAt10       float64 `json:"recall_at_10"`
	QPS              float64 `json:"qps"`
	P50Nanos         uint64  `json:"p50_nanos"`
	P95Nanos         uint64  `json:"p95_nanos"`
	P99Nanos         uint64  `json:"p99_nanos"`
}

type vectorPartitionSystemBenchCellV1 struct {
	Status           string                              `json:"status"`
	Error            string                              `json:"error,omitempty"`
	Budget           map[string]int                      `json:"budget"`
	Concurrency      int                                 `json:"concurrency"`
	Generation       public.GenerationIDV1               `json:"generation"`
	Metrics          vectorPartitionSystemBenchMetricsV1 `json:"metrics"`
	Counters         map[string]uint64                   `json:"counters"`
	Timings          map[string]uint64                   `json:"timings"`
	CatalogReads     json.RawMessage                     `json:"catalog_reads,omitempty"`
	Runtime          json.RawMessage                     `json:"runtime,omitempty"`
	ElapsedNanos     uint64                              `json:"elapsed_nanos"`
	TotalNanos       []uint64                            `json:"total_nanos"`
	SearchMode       string                              `json:"search_mode"`
	FastEvidence     *public.FastSearchEvidenceV1        `json:"fast_evidence,omitempty"`
	MinIndexAgeNanos uint64                              `json:"min_index_age_nanos,omitempty"`
	MaxIndexAgeNanos uint64                              `json:"max_index_age_nanos,omitempty"`
}

type vectorPartitionSystemBenchResultV1 struct {
	SchemaVersion          int                                `json:"schema_version"`
	ResultKind             string                             `json:"result_kind"`
	Endpoint               string                             `json:"endpoint"`
	Topology               string                             `json:"topology"`
	TopologyIdentitySHA256 string                             `json:"topology_identity_sha256"`
	DatasetChecksum        string                             `json:"dataset_checksum"`
	TruthArtifactSHA256    string                             `json:"truth_artifact_sha256"`
	TopK                   int                                `json:"top_k"`
	EfSearch               int                                `json:"ef_search"`
	WarmupQueries          int                                `json:"warmup_queries"`
	SearchMode             string                             `json:"search_mode"`
	MaxIndexAgeNanos       uint64                             `json:"max_index_age_nanos,omitempty"`
	MaxSessionAgeNanos     uint64                             `json:"max_session_age_nanos,omitempty"`
	StartedAt              time.Time                          `json:"started_at"`
	CompletedAt            time.Time                          `json:"completed_at"`
	Cells                  []vectorPartitionSystemBenchCellV1 `json:"cells"`
}

func writeVectorPartitionSystemJSONExclusiveV1(path string, value any) error {
	raw, err := json.MarshalIndent(value, "", "  ")
	if err != nil {
		return err
	}
	return writeVectorPartitionSystemBytesExclusiveV1(path, append(raw, '\n'))
}

func writeVectorPartitionSystemBytesExclusiveV1(path string, raw []byte) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if err != nil {
		return err
	}
	_, writeErr := file.Write(raw)
	syncErr := file.Sync()
	closeErr := file.Close()
	if err := errors.Join(writeErr, syncErr, closeErr); err != nil {
		_ = os.Remove(path)
		return err
	}
	return nil
}

func vectorPartitionSystemBuildVCSIdentityV1() (string, bool) {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "", true
	}
	var revision string
	modified := true
	for _, setting := range info.Settings {
		switch setting.Key {
		case "vcs.revision":
			revision = setting.Value
		case "vcs.modified":
			modified = setting.Value != "false"
		}
	}
	return revision, modified
}

func m8AppendBoundedCanonicalV1(results []m8CanonicalResultV1, candidate m8CanonicalResultV1, topK int) []m8CanonicalResultV1 {
	if topK <= 0 || candidate.ID == "" || math.IsNaN(float64(candidate.Score)) || math.IsInf(float64(candidate.Score), 0) {
		return nil
	}
	for i := range results {
		if results[i].ID == candidate.ID {
			if candidate.Score > results[i].Score {
				results[i] = candidate
			}
			return m8CanonicalResultsV1(results, topK)
		}
	}
	if len(results) == topK {
		worst := results[len(results)-1]
		if candidate.Score < worst.Score || candidate.Score == worst.Score && candidate.ID >= worst.ID {
			return results
		}
		results[len(results)-1] = candidate
		return m8CanonicalResultsV1(results, topK)
	}
	return m8CanonicalResultsV1(append(results, candidate), topK)
}
