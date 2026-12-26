package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"math"
	"math/bits"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"runtime/pprof"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/cockroachdb/pebble"
	treedb "treedb.dev"
)

const (
	KeySize             = 24
	ValueSize           = 1024
	minCompactValueSize = 28
	DefaultTau          = 512
	DefaultPPtr         = 12
	DefaultPageBytes    = 4096

	zipfPrefixSize = 4096
	zipfBlockSize  = 16
)

func resolvedValSize(v int) int {
	if v <= 0 {
		return ValueSize
	}
	return v
}

func validateValSize(v int) (int, error) {
	sz := resolvedValSize(v)
	if sz < minCompactValueSize {
		return 0, fmt.Errorf("val-size %d must be >= %d", sz, minCompactValueSize)
	}
	return sz, nil
}

type datasetMeta struct {
	Engine    string `json:"engine"`
	Keys      uint64 `json:"keys"`
	ValueSize int    `json:"value_size"`
}

func datasetMetaPath(dbDir string) string {
	return filepath.Clean(dbDir) + ".dam_zipf_meta.json"
}

func writeDatasetMeta(dbDir string, meta datasetMeta) error {
	raw, err := json.MarshalIndent(meta, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(datasetMetaPath(dbDir), raw, 0o644)
}

func verifyDatasetValSize(dbDir string, valSize int) error {
	raw, err := os.ReadFile(datasetMetaPath(dbDir))
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return fmt.Errorf("read dataset metadata %s: %w", datasetMetaPath(dbDir), err)
	}
	var meta datasetMeta
	if err := json.Unmarshal(raw, &meta); err != nil {
		return fmt.Errorf("parse dataset metadata %s: %w", datasetMetaPath(dbDir), err)
	}
	if meta.ValueSize > 0 && meta.ValueSize != valSize {
		return fmt.Errorf("val-size mismatch for %s: requested %d, dataset was base-loaded with %d", dbDir, valSize, meta.ValueSize)
	}
	return nil
}

// RunMetadata captures distinct host, memory-limit, and engine configuration metadata
// emitted across benchmark phase JSON outputs for self-describing reproducibility.
type RunMetadata struct {
	Host                      string `json:"host,omitempty"`
	GoMemLimit                string `json:"go_mem_limit,omitempty"`
	TreeDBFlushThresholdBytes int64  `json:"treedb_flush_threshold_bytes"`
	TreeDBLeafCacheEntries    int    `json:"treedb_leaf_cache_entries"`
	PebbleCacheBytes          int64  `json:"pebble_cache_bytes"`
	PebbleMemTableBytes       int64  `json:"pebble_memtable_bytes"`
	ValueSize                 int    `json:"value_size"`
	DisableTwigLog            bool   `json:"disable_twig_log"`
	TwigDirtyHold             bool   `json:"twig_dirty_hold"`
	TreeDBVlogThreshold       int    `json:"treedb_vlog_threshold"`
}

func buildRunMetadata(cfg RunConfig) RunMetadata {
	host, _ := os.Hostname()
	goMemLimit := os.Getenv("GOMEMLIMIT")
	if goMemLimit == "" {
		if lim := debug.SetMemoryLimit(-1); lim > 0 && lim < math.MaxInt64 {
			goMemLimit = strconv.FormatInt(lim, 10)
		}
	}
	pebbleCache := cfg.PebbleCacheB
	if pebbleCache <= 0 {
		pebbleCache = 256 << 20
	}
	pebbleMem := cfg.PebbleMemTableB
	if pebbleMem <= 0 {
		pebbleMem = 64 << 20
	}
	return RunMetadata{
		Host:                      host,
		GoMemLimit:                goMemLimit,
		TreeDBFlushThresholdBytes: cfg.FlushThresholdB,
		TreeDBLeafCacheEntries:    cfg.LeafCacheEnts,
		PebbleCacheBytes:          pebbleCache,
		PebbleMemTableBytes:       pebbleMem,
		ValueSize:                 resolvedValSize(cfg.ValueSize),
		DisableTwigLog:            cfg.DisableTwigLog,
		TwigDirtyHold:             cfg.TwigDirtyHold,
		TreeDBVlogThreshold:       cfg.TreeDBVlogThreshold,
	}
}

// RunConfig defines the parameters for a single benchmark phase invocation.
type RunConfig struct {
	Mode                  string  `json:"mode"`
	Engine                string  `json:"engine"`
	WALMode               string  `json:"wal_mode"`
	Dir                   string  `json:"dir"`
	Keys                  uint64  `json:"keys"`
	WOps                  uint64  `json:"w_ops"`
	BatchSize             int     `json:"batch_size"`
	ValueSize             int     `json:"value_size"`
	ZipfS                 float64 `json:"zipf_s"`
	KeyMapping            string  `json:"key_mapping"`
	Seed                  uint64  `json:"seed"`
	FlushThresholdB       int64   `json:"flush_threshold_bytes"`
	LeafCacheEnts         int     `json:"leaf_cache_entries"`
	PebbleCacheB          int64   `json:"pebble_cache_bytes"`
	PebbleMemTableB       int64   `json:"pebble_memtable_bytes"`
	DisableTwigLog        bool    `json:"disable_twig_log"`
	TwigDirtyHold         bool    `json:"twig_dirty_hold"`
	TreeDBVlogThreshold   int     `json:"treedb_vlog_threshold"`
	BaseLoadCompactTreeDB bool    `json:"baseload_compact_treedb,omitempty"`
	ScanCount             int     `json:"scan_count"`
	ScanLen               int     `json:"scan_len"`
	PointReads            int     `json:"point_reads"`
	VerifyManifest        string  `json:"verify_manifest,omitempty"`
	FullCompact           bool    `json:"full_compact"`
	PprofTarget           string  `json:"pprof_target,omitempty"`
	CPUProfile            string  `json:"cpu_profile,omitempty"`
	MemProfile            string  `json:"mem_profile,omitempty"`
	MutexProfile          string  `json:"mutex_profile,omitempty"`
	MutexFraction         int     `json:"mutex_fraction,omitempty"`
	BlockProfile          string  `json:"block_profile,omitempty"`
	BlockRate             int     `json:"block_rate,omitempty"`
}

// ProcIO holds byte counters parsed from Linux /proc/self/io.
type ProcIO struct {
	RChar               uint64 `json:"rchar"`
	WChar               uint64 `json:"wchar"`
	SysCR               uint64 `json:"syscr"`
	SysCW               uint64 `json:"syscw"`
	ReadBytes           uint64 `json:"read_bytes"`
	WriteBytes          uint64 `json:"write_bytes"`
	CancelledWriteBytes uint64 `json:"cancelled_write_bytes"`
}

// Sub returns saturating counter deltas (a - b).
func (a ProcIO) Sub(b ProcIO) ProcIO {
	sat := func(x, y uint64) uint64 {
		if x >= y {
			return x - y
		}
		return 0
	}
	return ProcIO{
		RChar:               sat(a.RChar, b.RChar),
		WChar:               sat(a.WChar, b.WChar),
		SysCR:               sat(a.SysCR, b.SysCR),
		SysCW:               sat(a.SysCW, b.SysCW),
		ReadBytes:           sat(a.ReadBytes, b.ReadBytes),
		WriteBytes:          sat(a.WriteBytes, b.WriteBytes),
		CancelledWriteBytes: sat(a.CancelledWriteBytes, b.CancelledWriteBytes),
	}
}

// ParseProcIO parses /proc/self/io formatted lines.
func ParseProcIO(r io.Reader) (ProcIO, error) {
	var out ProcIO
	sc := bufio.NewScanner(r)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		parts := strings.SplitN(line, ":", 2)
		if len(parts) != 2 {
			return ProcIO{}, fmt.Errorf("malformed proc io line %q", line)
		}
		key := strings.TrimSpace(parts[0])
		valStr := strings.TrimSpace(parts[1])
		val, err := strconv.ParseUint(valStr, 10, 64)
		if err != nil {
			return ProcIO{}, fmt.Errorf("parse proc io %q: %w", key, err)
		}
		switch key {
		case "rchar":
			out.RChar = val
		case "wchar":
			out.WChar = val
		case "syscr":
			out.SysCR = val
		case "syscw":
			out.SysCW = val
		case "read_bytes":
			out.ReadBytes = val
		case "write_bytes":
			out.WriteBytes = val
		case "cancelled_write_bytes":
			out.CancelledWriteBytes = val
		}
	}
	if err := sc.Err(); err != nil {
		return ProcIO{}, err
	}
	return out, nil
}

// readSelfProcIOFn is a package-local hook for deterministic I/O accounting tests.
var readSelfProcIOFn = ReadSelfProcIO

// ReadSelfProcIO reads /proc/self/io on Linux, returning zero stats on non-Linux.
func ReadSelfProcIO() (ProcIO, bool, error) {
	if runtime.GOOS != "linux" {
		return ProcIO{}, false, nil
	}
	f, err := os.Open("/proc/self/io")
	if err != nil {
		return ProcIO{}, false, err
	}
	defer f.Close()
	ioStats, err := ParseProcIO(f)
	if err != nil {
		return ProcIO{}, false, err
	}
	return ioStats, true, nil
}

// DiscreteZipf implements an exact discrete power-law Zipf distribution
// P(X = k) = (k+1)^(-s) / H_{N,s} over k in [0, N) for all s >= 0.0.
type DiscreteZipf struct {
	n         uint64
	s         float64
	totalH    float64
	prefixCDF []float64
	blockCDF  []float64
}

// NewDiscreteZipf constructs an exact discrete Zipf sampler for n >= 1 and s >= 0.
func NewDiscreteZipf(n uint64, s float64) (*DiscreteZipf, error) {
	if n == 0 {
		return nil, errors.New("zipf cardinality n must be > 0")
	}
	if s < 0 || math.IsNaN(s) || math.IsInf(s, 0) {
		return nil, fmt.Errorf("zipf exponent s must be finite and >= 0, got %v", s)
	}
	z := &DiscreteZipf{n: n, s: s}
	if s == 0 {
		z.totalH = float64(n)
		return z, nil
	}

	pLen := int(min(n, uint64(zipfPrefixSize)))
	z.prefixCDF = make([]float64, pLen)
	numBlocks := (n + zipfBlockSize - 1) / zipfBlockSize
	z.blockCDF = make([]float64, numBlocks)

	var acc float64
	for i := uint64(1); i <= n; i++ {
		acc += math.Pow(float64(i), -s)
		if i <= uint64(pLen) {
			z.prefixCDF[i-1] = acc
		}
		if i%zipfBlockSize == 0 || i == n {
			b := (i - 1) / zipfBlockSize
			z.blockCDF[b] = acc
		}
	}
	z.totalH = acc
	return z, nil
}

// Sample returns a rank in [0, n) drawn exactly from P(X=k) = (k+1)^(-s) / H_{n,s}.
func (z *DiscreteZipf) Sample(rng *rand.Rand) uint64 {
	if z.n <= 1 {
		return 0
	}
	if z.s == 0 {
		return rng.Uint64N(z.n)
	}
	u := rng.Float64() * z.totalH
	if u <= z.prefixCDF[len(z.prefixCDF)-1] {
		idx := sort.SearchFloat64s(z.prefixCDF, u)
		if idx >= len(z.prefixCDF) {
			idx = len(z.prefixCDF) - 1
		}
		return uint64(idx)
	}
	b := sort.SearchFloat64s(z.blockCDF, u)
	if b >= len(z.blockCDF) {
		b = len(z.blockCDF) - 1
	}
	var acc float64
	if b > 0 {
		acc = z.blockCDF[b-1]
	}
	start := uint64(b)*zipfBlockSize + 1
	end := min(z.n, start+zipfBlockSize-1)
	for i := start; i <= end; i++ {
		acc += math.Pow(float64(i), -z.s)
		if acc >= u || i == end {
			return i - 1
		}
	}
	return end - 1
}

// TopKMass returns the exact probability mass of ranks [0, k).
func (z *DiscreteZipf) TopKMass(k uint64) float64 {
	if k == 0 || z.n == 0 {
		return 0
	}
	if k >= z.n {
		return 1.0
	}
	if z.s == 0 {
		return float64(k) / float64(z.n)
	}
	if k <= uint64(len(z.prefixCDF)) {
		return z.prefixCDF[k-1] / z.totalH
	}
	fullBlocks := k / zipfBlockSize
	var acc float64
	if fullBlocks > 0 {
		acc = z.blockCDF[fullBlocks-1]
	}
	for i := fullBlocks*zipfBlockSize + 1; i <= k; i++ {
		acc += math.Pow(float64(i), -z.s)
	}
	return acc / z.totalH
}

// PageProbabilities aggregates exact key probabilities onto P canonical leaves.
func (z *DiscreteZipf) PageProbabilities(numLeaves int, perm *KeyPermuter) []float64 {
	if numLeaves <= 0 {
		return nil
	}
	probs := make([]float64, numLeaves)
	if z.s == 0 {
		// Exact key count per leaf under uniform distribution.
		invN := 1.0 / float64(z.n)
		for r := uint64(0); r < z.n; r++ {
			id := r
			if perm != nil {
				id = perm.Permute(r)
			}
			leaf := int((id * uint64(numLeaves)) / z.n)
			if leaf >= numLeaves {
				leaf = numLeaves - 1
			}
			probs[leaf] += invN
		}
		return probs
	}
	invH := 1.0 / z.totalH
	for r := uint64(0); r < z.n; r++ {
		w := math.Pow(float64(r+1), -z.s) * invH
		id := r
		if perm != nil {
			id = perm.Permute(r)
		}
		leaf := int((id * uint64(numLeaves)) / z.n)
		if leaf >= numLeaves {
			leaf = numLeaves - 1
		}
		probs[leaf] += w
	}
	return probs
}

// KeyPermuter implements a deterministic bijective 4-round Feistel permutation
// with cycle-walking over [0, n).
type KeyPermuter struct {
	n     uint64
	lBits uint
	rBits uint
	lMask uint64
	rMask uint64
	keys  [4]uint64
}

// NewKeyPermuter returns a bijection over [0, n).
func NewKeyPermuter(n uint64, seed uint64) *KeyPermuter {
	p := &KeyPermuter{n: n}
	if n <= 1 {
		return p
	}
	totalBits := uint(bits.Len64(n - 1))
	if totalBits < 2 {
		totalBits = 2
	}
	p.lBits = totalBits / 2
	p.rBits = totalBits - p.lBits
	p.lMask = (uint64(1) << p.lBits) - 1
	p.rMask = (uint64(1) << p.rBits) - 1
	s := seed ^ 0x9e3779b97f4a7c15
	for i := range p.keys {
		s = splitMix64(s + uint64(i+1)*0xbf58476d1ce4e5b9)
		p.keys[i] = s
	}
	return p
}

func splitMix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

func (p *KeyPermuter) feistel(x uint64) uint64 {
	l := (x >> p.rBits) & p.lMask
	r := x & p.rMask
	for round := 0; round < 4; round++ {
		if round%2 == 0 {
			f := splitMix64(r ^ p.keys[round])
			l = (l ^ f) & p.lMask
		} else {
			f := splitMix64(l ^ p.keys[round])
			r = (r ^ f) & p.rMask
		}
	}
	return (l << p.rBits) | r
}

// Permute maps x in [0, n) bijectively to [0, n).
func (p *KeyPermuter) Permute(x uint64) uint64 {
	if p == nil || p.n <= 1 {
		return x
	}
	y := p.feistel(x)
	for y >= p.n {
		y = p.feistel(y)
	}
	return y
}

// Theorem2Inputs parameterizes whitepaper Theorem 2 Eqs. (1)-(6).
type Theorem2Inputs struct {
	N         uint64    `json:"n"`
	WOps      uint64    `json:"w_ops"`
	K         uint64    `json:"k"`
	EKey      float64   `json:"e_key"`
	V         float64   `json:"v"`
	Tau       float64   `json:"tau"`
	PPtr      float64   `json:"p_ptr"`
	BLeaf     float64   `json:"b_leaf"`
	BPage     float64   `json:"b_page"`
	P         int       `json:"p_leaves"`
	F         float64   `json:"fanout"`
	RhoLeaf   float64   `json:"rho_leaf"`
	RhoVal    float64   `json:"rho_val"`
	RhoSST    float64   `json:"rho_sst"`
	T         float64   `json:"lsm_t"`
	L         float64   `json:"lsm_l"`
	CComp     float64   `json:"lsm_c_comp"`
	PageProbs []float64 `json:"-"`
}

// Theorem2Result holds closed-form predictions from Theorem 2 Eqs. (1)-(6).
type Theorem2Result struct {
	Gamma                float64 `json:"gamma"`
	Height               int     `json:"height"`
	ExpectedDirtyLeaves  float64 `json:"expected_dirty_leaves"`
	UniformDirtyUpper    float64 `json:"uniform_dirty_upper"`
	SteinerInternalUpper float64 `json:"steiner_internal_upper"`
	SteinerInternalTight float64 `json:"steiner_internal_tight"`
	KeysPerDirtyLeaf     float64 `json:"keys_per_dirty_leaf"`
	WATreeDBFlush        float64 `json:"wa_treedb_flush"`
	WATreeDBFlushTight   float64 `json:"wa_treedb_flush_tight"`
	WALSMValueSep        float64 `json:"wa_lsm_value_sep"`
	WALSMInline          float64 `json:"wa_lsm_inline"`
	CrossoverRHSValueSep float64 `json:"crossover_rhs_value_sep"`
	CrossoverRHSInline   float64 `json:"crossover_rhs_inline"`
	TreeDBWinsValueSep   bool    `json:"treedb_wins_value_sep"`
	TreeDBWinsInline     bool    `json:"treedb_wins_inline"`
}

// Theorem2CrossoverRHS evaluates the right-hand side of Theorem 2 Equation (6).
func Theorem2CrossoverRHS(rhoLeaf, bLeaf, steinerPerDirtyLeaf, bPage, rhoSST, cComp, tRatio, levels, entryBytes float64) float64 {
	denom := rhoSST * cComp * tRatio * levels * entryBytes
	if denom <= 0 {
		return math.Inf(1)
	}
	return (rhoLeaf*bLeaf + steinerPerDirtyLeaf*bPage) / denom
}

// ComputeTheorem2 evaluates Theorem 2 Equations (1), (2), (3), (4), (5), and (6).
func ComputeTheorem2(in Theorem2Inputs) Theorem2Result {
	var out Theorem2Result
	if in.WOps == 0 || in.P <= 0 || (in.EKey+in.V) <= 0 {
		return out
	}
	gamma := float64(in.K) / float64(in.WOps)
	out.Gamma = gamma

	p := in.PageProbs
	if len(p) == 0 {
		p = make([]float64, in.P)
		u := 1.0 / float64(in.P)
		for i := range p {
			p[i] = u
		}
	}
	kF := float64(in.K)
	var expD float64
	for _, pj := range p {
		if pj <= 0 {
			continue
		}
		if pj >= 1 {
			expD += 1.0
			continue
		}
		// 1 - (1 - pj)^K computed accurately via -expm1(K * log1p(-pj)).
		expD += -math.Expm1(kF * math.Log1p(-pj))
	}
	out.ExpectedDirtyLeaves = expD
	out.UniformDirtyUpper = float64(in.P) * (-math.Expm1(kF * math.Log1p(-1.0/float64(in.P))))

	fanout := in.F
	if fanout < 2 {
		fanout = 100
	}
	height := 2
	if in.P > 1 {
		height = int(math.Ceil(math.Log(float64(in.P))/math.Log(fanout))) + 1
		if height < 2 {
			height = 2
		}
	}
	out.Height = height

	maxInternal := float64(max(0, in.P-1)) / (fanout - 1)
	out.SteinerInternalUpper = math.Min(expD*float64(height-1), maxInternal)
	out.SteinerInternalTight = math.Min(expD/(fanout-1)+float64(height-1), maxInternal)

	valSep := 0.0
	entryValSep := in.EKey + in.V
	if in.V > in.Tau {
		valSep = 1.0
		entryValSep = in.EKey + in.PPtr
	}

	logicalBytes := float64(in.WOps) * (in.EKey + in.V)
	valTerm := valSep * gamma * in.RhoVal * (in.V / (in.EKey + in.V))

	out.WATreeDBFlush = valTerm + (expD*in.RhoLeaf*in.BLeaf+out.SteinerInternalUpper*in.BPage)/logicalBytes
	out.WATreeDBFlushTight = valTerm + (expD*in.RhoLeaf*in.BLeaf+out.SteinerInternalTight*in.BPage)/logicalBytes

	// Eq. (5) for value-separated LSM vs inline-SSTable LSM (e.g. Pebble v1.1.5).
	out.WALSMValueSep = valTerm + gamma*in.RhoSST*(in.CComp*in.T*in.L*entryValSep)/(in.EKey+in.V)
	out.WALSMInline = gamma * in.RhoSST * in.CComp * in.T * in.L

	if expD > 0 {
		out.KeysPerDirtyLeaf = kF / expD
		steinerRatio := out.SteinerInternalTight / expD
		out.CrossoverRHSValueSep = Theorem2CrossoverRHS(in.RhoLeaf, in.BLeaf, steinerRatio, in.BPage, in.RhoSST, in.CComp, in.T, in.L, entryValSep)
		out.CrossoverRHSInline = Theorem2CrossoverRHS(in.RhoLeaf, in.BLeaf, steinerRatio, in.BPage, in.RhoSST, in.CComp, in.T, in.L, in.EKey+in.V)
		out.TreeDBWinsValueSep = out.WATreeDBFlushTight < out.WALSMValueSep
		out.TreeDBWinsInline = out.WATreeDBFlushTight < out.WALSMInline
	}
	return out
}

// FadviseResult reports the file count and byte volume advised via FADV_DONTNEED.
type FadviseResult struct {
	Files int    `json:"files"`
	Bytes uint64 `json:"bytes"`
}

// FadviseDontNeedDir applies rootless POSIX_FADV_DONTNEED to every regular file under dir.
func FadviseDontNeedDir(dir string) (FadviseResult, error) {
	info, err := os.Stat(dir)
	if err != nil {
		return FadviseResult{}, err
	}
	if !info.IsDir() {
		return FadviseResult{}, fmt.Errorf("%q is not a directory", dir)
	}
	var res FadviseResult
	err = filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || !d.Type().IsRegular() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		advErr := fadviseDontNeedFile(f)
		closeErr := f.Close()
		if advErr != nil {
			return fmt.Errorf("fadvise %s: %w", path, advErr)
		}
		if closeErr != nil {
			return closeErr
		}
		res.Files++
		if fi.Size() > 0 {
			res.Bytes += uint64(fi.Size())
		}
		return nil
	})
	return res, err
}

func formatPresentKey(dst []byte, id uint64) []byte {
	s := fmt.Sprintf("k/%021d0", id)
	copy(dst[:KeySize], s)
	return dst[:KeySize]
}

func formatAbsentKey(dst []byte, id uint64) []byte {
	s := fmt.Sprintf("k/%021d1", id)
	copy(dst[:KeySize], s)
	return dst[:KeySize]
}

const payloadHeaderPrefix = `{"schema":"dam_zipf_v1","table":"accounts_ledger","region":"us-east-1","status":"active","tier":"standard","meta":"treedb-dam-benchmark-structured-record-prefix-compressible-segment","shard_group":"sg-primary-00","policy":"default-retention-365d","key":"`

const compactPayloadPadPattern = "dam_zipf_twig_pad_0123456789_"

// fillPayload writes an exact valSize-byte deterministic semi-compressible record
// uniquely determined by (keyID, version). When valSize == 1024 (the default),
// it preserves the exact structured JSON-like metadata prefix + high-entropy hex
// suffix yielding ~0.55-0.65 compression. For other sizes (e.g., 128 or 64 bytes),
// it writes a compact deterministic key-ID-verifiable format ("k:%012d|v:%08d|" +
// half compressible repeat bytes + half deterministic hex bytes).
func fillPayload(dst []byte, keyID uint64, version uint32, valSize int) []byte {
	sz := resolvedValSize(valSize)
	if cap(dst) < sz {
		dst = make([]byte, sz)
	}
	buf := dst[:sz]
	const hexDigits = "0123456789abcdef"

	if sz == ValueSize {
		n := copy(buf, payloadHeaderPrefix)
		n += copy(buf[n:], fmt.Sprintf("%021d\",\"ver\":%010d,\"tags\":[\"oltp\",\"dam\",\"zipf\",\"v1\"],\"pad\":\"treedb-zipf-wa-crossover-benchmark-padding-alpha-beta-gamma-delta-epsilon-zeta-eta-theta-iota-kappa-lambda-mu-nu-xi-omicron-pi\",\"blob\":\"", keyID, version))
		state := splitMix64(keyID*0x9e3779b97f4a7c15 ^ uint64(version)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb)
		for n+2 < ValueSize {
			state = splitMix64(state)
			for shift := 0; shift < 64 && n+2 < ValueSize; shift += 4 {
				buf[n] = hexDigits[(state>>shift)&0xf]
				n++
			}
		}
		if n < ValueSize-1 {
			buf[n] = '"'
			n++
		}
		if n < ValueSize {
			buf[n] = '}'
			n++
		}
		for n < ValueSize {
			buf[n] = ' '
			n++
		}
		return buf
	}

	n := copy(buf, fmt.Sprintf("k:%012d|v:%08d|", keyID, version))
	rem := sz - n
	padEnd := n + rem/2
	for pIdx := 0; n < padEnd; n++ {
		buf[n] = compactPayloadPadPattern[pIdx%len(compactPayloadPadPattern)]
		pIdx++
	}
	state := splitMix64(keyID*0x9e3779b97f4a7c15 ^ uint64(version)*0xbf58476d1ce4e5b9 ^ 0x94d049bb133111eb ^ uint64(sz))
	for n < sz {
		state = splitMix64(state)
		for shift := 0; shift < 64 && n < sz; shift += 4 {
			buf[n] = hexDigits[(state>>shift)&0xf]
			n++
		}
	}
	return buf
}

func payloadContainsKeyID(val []byte, keyID uint64, valSize int) bool {
	sz := resolvedValSize(valSize)
	if len(val) != sz {
		return false
	}
	if sz == ValueSize {
		if !bytes.HasPrefix(val, []byte(payloadHeaderPrefix)) {
			return false
		}
		wantID := fmt.Sprintf("%021d", keyID)
		off := len(payloadHeaderPrefix)
		if off+len(wantID) > len(val) {
			return false
		}
		return string(val[off:off+len(wantID)]) == wantID
	}
	wantPrefix := fmt.Sprintf("k:%012d|v:", keyID)
	if !bytes.HasPrefix(val, []byte(wantPrefix)) {
		return false
	}
	rest := val[len(wantPrefix):]
	sep := bytes.IndexByte(rest, '|')
	if sep < 1 {
		return false
	}
	for _, b := range rest[:sep] {
		if b < '0' || b > '9' {
			return false
		}
	}
	return true
}

// VerifyEntry stores the expected final version of a sampled present key.
type VerifyEntry struct {
	KeyID   uint64
	Version uint32
}

func samplePointLookupKeyIDs(nKeys uint64, numPresent, numAbsent int, seed uint64) ([]uint64, []uint64) {
	rng := rand.New(rand.NewPCG(seed^0x51a7beef, 0x9988776655443322))
	present := make([]uint64, numPresent)
	for i := range present {
		present[i] = rng.Uint64N(nKeys)
	}
	absent := make([]uint64, numAbsent)
	for i := range absent {
		absent[i] = rng.Uint64N(nKeys)
	}
	return present, absent
}

func writeVerifyManifest(path string, entries []VerifyEntry) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	defer f.Close()
	bw := bufio.NewWriter(f)
	var hdr [8]byte
	binary.LittleEndian.PutUint64(hdr[:], uint64(len(entries)))
	if _, err := bw.Write(hdr[:]); err != nil {
		return err
	}
	var rec [12]byte
	for _, e := range entries {
		binary.LittleEndian.PutUint64(rec[0:8], e.KeyID)
		binary.LittleEndian.PutUint32(rec[8:12], e.Version)
		if _, err := bw.Write(rec[:]); err != nil {
			return err
		}
	}
	if err := bw.Flush(); err != nil {
		return err
	}
	return f.Sync()
}

func readVerifyManifest(path string) ([]VerifyEntry, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	br := bufio.NewReader(f)
	var hdr [8]byte
	if _, err := io.ReadFull(br, hdr[:]); err != nil {
		return nil, err
	}
	count := binary.LittleEndian.Uint64(hdr[:])
	entries := make([]VerifyEntry, count)
	var rec [12]byte
	for i := uint64(0); i < count; i++ {
		if _, err := io.ReadFull(br, rec[:]); err != nil {
			return nil, err
		}
		entries[i] = VerifyEntry{
			KeyID:   binary.LittleEndian.Uint64(rec[0:8]),
			Version: binary.LittleEndian.Uint32(rec[8:12]),
		}
	}
	return entries, nil
}

// DirBreakdown reports total and per-component disk bytes inside a DB directory.
type DirBreakdown struct {
	TotalBytes     int64            `json:"total_bytes"`
	SubdirBytes    map[string]int64 `json:"subdir_bytes"`
	IndexDBBytes   int64            `json:"index_db_bytes,omitempty"`
	LeafVlogBytes  int64            `json:"leaf_vlog_bytes,omitempty"`
	ValueVlogBytes int64            `json:"value_vlog_bytes,omitempty"`
	WALBytes       int64            `json:"wal_bytes,omitempty"`
	SSTBytes       int64            `json:"sst_bytes,omitempty"`
}

func measureDirBreakdown(dir string) (DirBreakdown, error) {
	bd := DirBreakdown{SubdirBytes: make(map[string]int64)}
	err := filepath.WalkDir(dir, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() {
			return nil
		}
		fi, err := d.Info()
		if err != nil {
			return err
		}
		sz := fi.Size()
		bd.TotalBytes += sz
		rel, err := filepath.Rel(dir, path)
		if err != nil {
			rel = filepath.Base(path)
		}
		top := strings.Split(rel, string(filepath.Separator))[0]
		bd.SubdirBytes[top] += sz

		base := filepath.Base(path)
		lowerRel := strings.ToLower(rel)
		switch {
		case base == "index.db" || strings.HasPrefix(base, "index.db."):
			bd.IndexDBBytes += sz
		case strings.Contains(lowerRel, "leaf_vlog"):
			bd.LeafVlogBytes += sz
		case strings.Contains(lowerRel, "value_vlog") || strings.HasPrefix(base, "value-"):
			bd.ValueVlogBytes += sz
		case strings.Contains(lowerRel, "wal") || strings.HasSuffix(base, ".log"):
			bd.WALBytes += sz
		case strings.HasSuffix(base, ".sst"):
			bd.SSTBytes += sz
		}
		return nil
	})
	return bd, err
}

const envDisableCheckpointAutoVacuum = "TREEDB_DISABLE_CHECKPOINT_AUTO_VACUUM"

type engineHandle struct {
	engine            string
	walMode           string
	tdb               *treedb.DB
	pdb               *pebble.DB
	pebbleCache       *pebble.Cache
	pebbleWO          *pebble.WriteOptions
	restoreAutoVacEnv bool
	prevAutoVacEnv    string
	hadPrevAutoVacEnv bool
}

func openEngine(cfg RunConfig) (*engineHandle, error) {
	if err := os.MkdirAll(cfg.Dir, 0o755); err != nil {
		return nil, err
	}
	switch cfg.Engine {
	case "treedb":
		var profile treedb.Profile
		switch cfg.WALMode {
		case "nowal":
			profile = treedb.ProfileNoWALFast
		case "wal_relaxed":
			profile = treedb.ProfileCommandWALRelaxed
		default:
			return nil, fmt.Errorf("unsupported wal_mode %q", cfg.WALMode)
		}
		opts := treedb.OptionsFor(profile, cfg.Dir)
		if cfg.FlushThresholdB > 0 {
			opts.FlushThreshold = cfg.FlushThresholdB
		}
		if cfg.LeafCacheEnts != 0 {
			opts.LeafPageReadCacheEntries = cfg.LeafCacheEnts
		}
		if cfg.DisableTwigLog {
			opts.DisableTwigLog = true
		}
		if cfg.TreeDBVlogThreshold > 0 {
			opts.ValueLog.PointerThreshold = cfg.TreeDBVlogThreshold
		}
		var (
			restoreAutoVacEnv bool
			prevAutoVacEnv    string
			hadPrevAutoVacEnv bool
		)
		if cfg.TwigDirtyHold {
			opts.BackgroundIndexVacuumInterval = -1
			opts.BackgroundStorageCompactionInterval = -1
			prevAutoVacEnv, hadPrevAutoVacEnv = os.LookupEnv(envDisableCheckpointAutoVacuum)
			if err := os.Setenv(envDisableCheckpointAutoVacuum, "1"); err != nil {
				return nil, fmt.Errorf("setenv %s: %w", envDisableCheckpointAutoVacuum, err)
			}
			restoreAutoVacEnv = true
		}
		db, err := treedb.Open(opts)
		if err != nil {
			if restoreAutoVacEnv {
				if hadPrevAutoVacEnv {
					_ = os.Setenv(envDisableCheckpointAutoVacuum, prevAutoVacEnv)
				} else {
					_ = os.Unsetenv(envDisableCheckpointAutoVacuum)
				}
			}
			return nil, fmt.Errorf("treedb.Open: %w", err)
		}
		return &engineHandle{
			engine:            "treedb",
			walMode:           cfg.WALMode,
			tdb:               db,
			restoreAutoVacEnv: restoreAutoVacEnv,
			prevAutoVacEnv:    prevAutoVacEnv,
			hadPrevAutoVacEnv: hadPrevAutoVacEnv,
		}, nil

	case "pebble":
		cacheBytes := cfg.PebbleCacheB
		if cacheBytes <= 0 {
			cacheBytes = 256 << 20
		}
		memBytes := cfg.PebbleMemTableB
		if memBytes <= 0 {
			memBytes = 64 << 20
		}
		disableWAL := false
		switch cfg.WALMode {
		case "nowal":
			disableWAL = true
		case "wal_relaxed":
			disableWAL = false
		default:
			return nil, fmt.Errorf("unsupported wal_mode %q", cfg.WALMode)
		}
		cache := pebble.NewCache(cacheBytes)
		opts := &pebble.Options{
			Cache:                       cache,
			MemTableSize:                uint64(memBytes),
			MemTableStopWritesThreshold: 2,
			DisableWAL:                  disableWAL,
		}
		db, err := pebble.Open(cfg.Dir, opts)
		if err != nil {
			cache.Unref()
			return nil, fmt.Errorf("pebble.Open: %w", err)
		}
		return &engineHandle{
			engine:      "pebble",
			walMode:     cfg.WALMode,
			pdb:         db,
			pebbleCache: cache,
			pebbleWO:    pebble.NoSync,
		}, nil
	default:
		return nil, fmt.Errorf("unsupported engine %q", cfg.Engine)
	}
}

func (h *engineHandle) close() error {
	if h == nil {
		return nil
	}
	defer func() {
		if !h.restoreAutoVacEnv {
			return
		}
		h.restoreAutoVacEnv = false
		if h.hadPrevAutoVacEnv {
			_ = os.Setenv(envDisableCheckpointAutoVacuum, h.prevAutoVacEnv)
		} else {
			_ = os.Unsetenv(envDisableCheckpointAutoVacuum)
		}
	}()
	if h.tdb != nil {
		err := h.tdb.Close()
		h.tdb = nil
		return err
	}
	if h.pdb != nil {
		err := h.pdb.Close()
		h.pdb = nil
		if h.pebbleCache != nil {
			h.pebbleCache.Unref()
			h.pebbleCache = nil
		}
		return err
	}
	return nil
}

func (h *engineHandle) waitPebbleCompactions(timeout time.Duration) error {
	if h == nil || h.pdb == nil {
		return nil
	}
	return waitForPebbleCompactionsIdle(timeout, 100*time.Millisecond, func() (int64, int64) {
		m := h.pdb.Metrics()
		return m.Flush.NumInProgress, m.Compact.NumInProgress
	})
}

func waitForPebbleCompactionsIdle(timeout, pollInterval time.Duration, sample func() (flushesInProgress, compactionsInProgress int64)) error {
	deadline := time.Now().Add(timeout)
	idleStreak := 0
	var lastFlushes, lastCompactions int64
	for {
		lastFlushes, lastCompactions = sample()
		if lastFlushes == 0 && lastCompactions == 0 {
			idleStreak++
			if idleStreak >= 2 {
				return nil
			}
		} else {
			idleStreak = 0
		}
		if !time.Now().Before(deadline) {
			return fmt.Errorf("pebble compaction wait timed out after %s with flushes_in_progress=%d compactions_in_progress=%d (idle_streak=%d)",
				timeout, lastFlushes, lastCompactions, idleStreak)
		}
		remaining := time.Until(deadline)
		sleepFor := pollInterval
		if remaining < sleepFor {
			sleepFor = remaining
		}
		if sleepFor > 0 {
			time.Sleep(sleepFor)
		}
	}
}

// EngineCompressionStats summarizes public compression & WAL metrics from db.Stats() or pebble.Metrics().
type EngineCompressionStats struct {
	RhoLeaf             float64           `json:"rho_leaf,omitempty"`
	RhoVal              float64           `json:"rho_val,omitempty"`
	RhoSST              float64           `json:"rho_sst,omitempty"`
	OuterLeafRawBytes   uint64            `json:"outer_leaf_raw_bytes,omitempty"`
	OuterLeafStoredB    uint64            `json:"outer_leaf_stored_bytes,omitempty"`
	SingleValRawBytes   uint64            `json:"single_val_raw_bytes,omitempty"`
	SingleValStoredB    uint64            `json:"single_val_stored_bytes,omitempty"`
	WALBytesWritten     uint64            `json:"wal_bytes_written,omitempty"`
	PebbleBytesFlushed  uint64            `json:"pebble_bytes_flushed,omitempty"`
	PebbleBytesCompact  uint64            `json:"pebble_bytes_compacted,omitempty"`
	PebbleTotalSSTBytes int64             `json:"pebble_total_sst_bytes,omitempty"`
	PebbleL0Sublevels   int32             `json:"pebble_l0_sublevels,omitempty"`
	PebbleActiveLevels  int               `json:"pebble_active_levels,omitempty"`
	PebbleEstimatedDebt uint64            `json:"pebble_estimated_debt,omitempty"`
	PebbleLevelSizes    []int64           `json:"pebble_level_sizes,omitempty"`
	TreeDBPagesTotal    uint64            `json:"treedb_pages_total,omitempty"`
	RawStats            map[string]string `json:"raw_stats,omitempty"`
}

func collectTreeDBStats(db *treedb.DB, prevRaw map[string]string) EngineCompressionStats {
	stats := db.Stats()
	out := EngineCompressionStats{RawStats: make(map[string]string)}
	parseU64 := func(m map[string]string, k string) uint64 {
		if m == nil {
			return 0
		}
		v, err := strconv.ParseUint(m[k], 10, 64)
		if err != nil {
			return 0
		}
		return v
	}
	deltaU64 := func(k string) uint64 {
		cur := parseU64(stats, k)
		old := parseU64(prevRaw, k)
		if cur >= old {
			return cur - old
		}
		return cur
	}

	// Capture relevant public stats for transparency.
	for k, v := range stats {
		if strings.HasPrefix(k, "treedb.cache.vlog_outer_leaf_codec.") ||
			strings.HasPrefix(k, "treedb.cache.vlog_payload_split.") ||
			strings.HasPrefix(k, "treedb.cache.vlog_payload_kind.") ||
			strings.HasPrefix(k, "treedb.cache.vlog_write_mode.raw_bytes.") ||
			strings.HasPrefix(k, "treedb.cache.vlog_write_mode.stored_bytes.") ||
			strings.HasPrefix(k, "treedb.cache.vlog_write_mode.stored_ratio.") ||
			strings.HasPrefix(k, "treedb.cache.vlog_block.ratio.") ||
			strings.HasPrefix(k, "treedb.cache.checkpoint.") ||
			strings.HasPrefix(k, "treedb.vacuum.") ||
			strings.HasPrefix(k, "treedb.vacuum_online.") ||
			strings.HasPrefix(k, "treedb.leaf_generation.") ||
			strings.HasPrefix(k, "treedb.command_wal.write.") ||
			k == "treedb.pages.total" {
			out.RawStats[k] = v
		}
	}

	out.TreeDBPagesTotal = parseU64(stats, "treedb.pages.total")
	out.WALBytesWritten = deltaU64("treedb.command_wal.write.bytes_total")

	// Outer-leaf compression ratio from vlog_outer_leaf_codec.* or vlog_payload_split.*.outer_leaf.
	var leafRaw, leafStored uint64
	for k := range stats {
		if strings.HasPrefix(k, "treedb.cache.vlog_outer_leaf_codec.raw_bytes.") {
			suffix := strings.TrimPrefix(k, "treedb.cache.vlog_outer_leaf_codec.raw_bytes.")
			leafRaw += deltaU64(k)
			leafStored += deltaU64("treedb.cache.vlog_outer_leaf_codec.stored_bytes." + suffix)
		}
	}
	if leafRaw == 0 {
		leafRaw = deltaU64("treedb.cache.vlog_payload_split.raw_bytes.outer_leaf")
		leafStored = deltaU64("treedb.cache.vlog_payload_split.stored_bytes.outer_leaf")
	}
	if leafRaw == 0 {
		leafRaw = deltaU64("treedb.cache.vlog_payload_kind.raw_bytes.outer_leaf")
		leafStored = deltaU64("treedb.cache.vlog_payload_kind.stored_bytes.outer_leaf")
	}
	out.OuterLeafRawBytes = leafRaw
	out.OuterLeafStoredB = leafStored
	if leafRaw > 0 {
		out.RhoLeaf = float64(leafStored) / float64(leafRaw)
	}

	// Single-value (value_vlog) compression ratio from vlog_payload_split.*.single_value or vlog_write_mode.*.
	valRaw := deltaU64("treedb.cache.vlog_payload_split.raw_bytes.single_value")
	valStored := deltaU64("treedb.cache.vlog_payload_split.stored_bytes.single_value")
	if valRaw == 0 {
		valRaw = deltaU64("treedb.cache.vlog_payload_kind.raw_bytes.single_value")
		valStored = deltaU64("treedb.cache.vlog_payload_kind.stored_bytes.single_value")
	}
	if valRaw == 0 {
		for _, suffix := range []string{"dict", "block", "off"} {
			valRaw += deltaU64("treedb.cache.vlog_write_mode.raw_bytes." + suffix)
			valStored += deltaU64("treedb.cache.vlog_write_mode.stored_bytes." + suffix)
		}
		if valRaw > leafRaw && valStored >= leafStored {
			valRaw -= leafRaw
			valStored -= leafStored
		}
	}
	out.SingleValRawBytes = valRaw
	out.SingleValStoredB = valStored
	if valRaw > 0 {
		out.RhoVal = float64(valStored) / float64(valRaw)
	}
	return out
}

func collectPebbleStats(db *pebble.DB, prev *pebble.Metrics, logicalLiveBytes uint64) EngineCompressionStats {
	m := db.Metrics()
	tot := m.Total()
	out := EngineCompressionStats{
		WALBytesWritten:     m.WAL.BytesWritten,
		PebbleBytesFlushed:  tot.BytesFlushed,
		PebbleBytesCompact:  tot.BytesCompacted,
		PebbleTotalSSTBytes: tot.Size,
		PebbleL0Sublevels:   m.Levels[0].Sublevels,
		PebbleEstimatedDebt: m.Compact.EstimatedDebt,
		PebbleLevelSizes:    make([]int64, len(m.Levels)),
	}
	if prev != nil {
		prevTot := prev.Total()
		if m.WAL.BytesWritten >= prev.WAL.BytesWritten {
			out.WALBytesWritten = m.WAL.BytesWritten - prev.WAL.BytesWritten
		}
		if tot.BytesFlushed >= prevTot.BytesFlushed {
			out.PebbleBytesFlushed = tot.BytesFlushed - prevTot.BytesFlushed
		}
		if tot.BytesCompacted >= prevTot.BytesCompacted {
			out.PebbleBytesCompact = tot.BytesCompacted - prevTot.BytesCompacted
		}
	}
	for i, lvl := range m.Levels {
		out.PebbleLevelSizes[i] = lvl.Size
		if lvl.Size > 0 || lvl.NumFiles > 0 {
			out.PebbleActiveLevels++
		}
	}
	if logicalLiveBytes > 0 && tot.Size > 0 {
		out.RhoSST = float64(tot.Size) / float64(logicalLiveBytes)
	}
	return out
}

// TreeDBCompactOutcome records whether TreeDB CompactStorage reached zero debt
// and captures any remaining debt summary reported by the engine.
type TreeDBCompactOutcome struct {
	CompactFullyCompacted       *bool                      `json:"compact_fully_compacted,omitempty"`
	CompactPolicyFullyCompacted *bool                      `json:"compact_policy_fully_compacted,omitempty"`
	CompactRemainingDebt        *treedb.CompactStorageDebt `json:"compact_remaining_debt,omitempty"`
}

func makeTreeDBCompactOutcome(stats treedb.CompactStorageStats) TreeDBCompactOutcome {
	fc := stats.FullyCompacted
	pfc := stats.PolicyFullyCompacted
	debt := stats.RemainingDebt
	return TreeDBCompactOutcome{
		CompactFullyCompacted:       &fc,
		CompactPolicyFullyCompacted: &pfc,
		CompactRemainingDebt:        &debt,
	}
}

// BaseLoadResult summarizes the base-load + settle phase.
type BaseLoadResult struct {
	RunMetadata
	TreeDBCompactOutcome
	Engine                string                 `json:"engine"`
	WALMode               string                 `json:"wal_mode"`
	BaseLoadCompactTreeDB bool                   `json:"baseload_compact_treedb,omitempty"`
	Keys                  uint64                 `json:"keys"`
	LogicalBytes          uint64                 `json:"logical_bytes"`
	ElapsedSec            float64                `json:"elapsed_sec"`
	OpsPerSec             float64                `json:"ops_per_sec"`
	ProcIO                ProcIO                 `json:"proc_io"`
	ProcIOValid           bool                   `json:"proc_io_valid"`
	DirBytes              int64                  `json:"dir_bytes"`
	Breakdown             DirBreakdown           `json:"dir_breakdown"`
	Stats                 EngineCompressionStats `json:"engine_stats"`
}

// RunBaseLoad bulk-loads cfg.Keys keys and settles the database cleanly.
// For Pebble, it runs Flush + full Compact so all skew arms start from an
// identical zero-debt bottommost-level layout. For TreeDB, it runs Checkpoint
// by default, and optionally runs CompactStorage(Full) when
// cfg.BaseLoadCompactTreeDB is enabled (reporting compact_fully_compacted and
// compact_remaining_debt in JSON so callers can verify zero-debt convergence).
func RunBaseLoad(cfg RunConfig) (BaseLoadResult, error) {
	valSize, err := validateValSize(cfg.ValueSize)
	if err != nil {
		return BaseLoadResult{}, err
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1000
	}
	ioStart, ioValid, err := ReadSelfProcIO()
	if err != nil {
		return BaseLoadResult{}, err
	}
	h, err := openEngine(cfg)
	if err != nil {
		return BaseLoadResult{}, err
	}
	defer h.close()

	t0 := time.Now()
	var keyBuf [KeySize]byte
	valBuf := make([]byte, valSize)

	for start := uint64(0); start < cfg.Keys; start += uint64(cfg.BatchSize) {
		end := min(cfg.Keys, start+uint64(cfg.BatchSize))
		if h.tdb != nil {
			b := h.tdb.NewBatch()
			for id := start; id < end; id++ {
				k := formatPresentKey(keyBuf[:], id)
				v := fillPayload(valBuf, id, 0, valSize)
				if err := b.Set(k, v); err != nil {
					_ = b.Close()
					return BaseLoadResult{}, err
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				return BaseLoadResult{}, err
			}
			if err := b.Close(); err != nil {
				return BaseLoadResult{}, err
			}
		} else {
			b := h.pdb.NewBatch()
			for id := start; id < end; id++ {
				k := formatPresentKey(keyBuf[:], id)
				v := fillPayload(valBuf, id, 0, valSize)
				if err := b.Set(k, v, nil); err != nil {
					_ = b.Close()
					return BaseLoadResult{}, err
				}
			}
			if err := b.Commit(h.pebbleWO); err != nil {
				_ = b.Close()
				return BaseLoadResult{}, err
			}
			if err := b.Close(); err != nil {
				return BaseLoadResult{}, err
			}
		}
	}

	// Settle cleanly so all skew arms start from identical steady-state layouts.
	var compactOutcome TreeDBCompactOutcome
	if h.tdb != nil {
		if err := h.tdb.Checkpoint(); err != nil {
			return BaseLoadResult{}, fmt.Errorf("treedb Checkpoint: %w", err)
		}
		if cfg.BaseLoadCompactTreeDB {
			cStats, err := h.tdb.CompactStorage(context.Background(), treedb.CompactStorageOptions{
				Mode: treedb.CompactStorageFull,
			})
			if err != nil {
				return BaseLoadResult{}, fmt.Errorf("treedb CompactStorage: %w", err)
			}
			compactOutcome = makeTreeDBCompactOutcome(cStats)
		}
	} else {
		if err := h.pdb.Flush(); err != nil {
			return BaseLoadResult{}, fmt.Errorf("pebble Flush: %w", err)
		}
		if err := h.waitPebbleCompactions(120 * time.Second); err != nil {
			return BaseLoadResult{}, fmt.Errorf("pebble settle wait: %w", err)
		}
		if err := h.pdb.Compact(nil, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, true); err != nil {
			return BaseLoadResult{}, fmt.Errorf("pebble full Compact: %w", err)
		}
		if err := h.waitPebbleCompactions(120 * time.Second); err != nil {
			return BaseLoadResult{}, fmt.Errorf("pebble full Compact wait: %w", err)
		}
	}
	elapsed := time.Since(t0).Seconds()

	logicalBytes := cfg.Keys * uint64(KeySize+valSize)
	var engStats EngineCompressionStats
	if h.tdb != nil {
		engStats = collectTreeDBStats(h.tdb, nil)
	} else {
		engStats = collectPebbleStats(h.pdb, nil, logicalBytes)
	}

	if err := h.close(); err != nil {
		return BaseLoadResult{}, fmt.Errorf("close: %w", err)
	}
	if err := writeDatasetMeta(cfg.Dir, datasetMeta{
		Engine:    cfg.Engine,
		Keys:      cfg.Keys,
		ValueSize: valSize,
	}); err != nil {
		return BaseLoadResult{}, fmt.Errorf("write dataset metadata: %w", err)
	}

	ioEnd, _, err := ReadSelfProcIO()
	if err != nil {
		return BaseLoadResult{}, err
	}
	bd, err := measureDirBreakdown(cfg.Dir)
	if err != nil {
		return BaseLoadResult{}, err
	}

	return BaseLoadResult{
		RunMetadata:           buildRunMetadata(cfg),
		TreeDBCompactOutcome:  compactOutcome,
		Engine:                cfg.Engine,
		WALMode:               cfg.WALMode,
		BaseLoadCompactTreeDB: cfg.BaseLoadCompactTreeDB,
		Keys:                  cfg.Keys,
		LogicalBytes:          logicalBytes,
		ElapsedSec:            elapsed,
		OpsPerSec:             float64(cfg.Keys) / math.Max(elapsed, 1e-9),
		ProcIO:                ioEnd.Sub(ioStart),
		ProcIOValid:           ioValid,
		DirBytes:              bd.TotalBytes,
		Breakdown:             bd,
		Stats:                 engStats,
	}, nil
}

// OverwriteResult summarizes one Zipfian overwrite arm.
type OverwriteResult struct {
	RunMetadata
	TreeDBCompactOutcome
	Engine              string                 `json:"engine"`
	WALMode             string                 `json:"wal_mode"`
	Keys                uint64                 `json:"keys"`
	WOps                uint64                 `json:"w_ops"`
	BatchSize           int                    `json:"batch_size"`
	ZipfS               float64                `json:"zipf_s"`
	KeyMapping          string                 `json:"key_mapping"`
	DistinctKeys        uint64                 `json:"distinct_keys"`
	Gamma               float64                `json:"gamma"`
	Top1PctObserved     float64                `json:"top_1pct_observed"`
	LogicalBytes        uint64                 `json:"logical_bytes"`
	WriteElapsedSec     float64                `json:"write_elapsed_sec"`
	SettleElapsedSec    float64                `json:"settle_elapsed_sec"`
	CompactElapsedSec   float64                `json:"compact_elapsed_sec,omitempty"`
	CloseElapsedSec     float64                `json:"close_elapsed_sec,omitempty"`
	WriteOnlyOpsPerSec  float64                `json:"write_only_ops_per_sec"`
	OpsPerSec           float64                `json:"ops_per_sec"`
	TotalOpsPerSec      float64                `json:"total_ops_per_sec"`
	ProcIOValid         bool                   `json:"proc_io_valid"`
	ProcIOPreCompact    ProcIO                 `json:"proc_io_pre_compact"`
	ProcIOPostCompact   ProcIO                 `json:"proc_io_post_compact"`
	WAPhysicalPre       float64                `json:"wa_physical_pre_compact"`
	WAPhysicalPreNoWAL  float64                `json:"wa_physical_pre_no_wal"`
	WAPhysicalPost      float64                `json:"wa_physical_post_compact"`
	WAPhysicalPostNoWAL float64                `json:"wa_physical_post_no_wal"`
	DirBytesBefore      int64                  `json:"dir_bytes_before"`
	DirBytesAfter       int64                  `json:"dir_bytes_after"`
	BreakdownBefore     DirBreakdown           `json:"dir_breakdown_before"`
	BreakdownAfter      DirBreakdown           `json:"dir_breakdown_after"`
	StatsPreCompact     EngineCompressionStats `json:"stats_pre_compact"`
	StatsPostCompact    EngineCompressionStats `json:"stats_post_compact"`
}

// RunOverwrite executes W_ops Zipfian overwrite mutations and records WA + telemetry.
func RunOverwrite(cfg RunConfig) (OverwriteResult, error) {
	valSize, err := validateValSize(cfg.ValueSize)
	if err != nil {
		return OverwriteResult{}, err
	}
	if err := verifyDatasetValSize(cfg.Dir, valSize); err != nil {
		return OverwriteResult{}, err
	}
	if cfg.BatchSize <= 0 {
		cfg.BatchSize = 1000
	}
	if cfg.KeyMapping == "" {
		cfg.KeyMapping = "scrambled"
	}
	bdBefore, err := measureDirBreakdown(cfg.Dir)
	if err != nil {
		return OverwriteResult{}, err
	}

	z, err := NewDiscreteZipf(cfg.Keys, cfg.ZipfS)
	if err != nil {
		return OverwriteResult{}, err
	}
	var perm *KeyPermuter
	if cfg.KeyMapping == "scrambled" {
		perm = NewKeyPermuter(cfg.Keys, cfg.Seed^0xa5a5a5a55a5a5a5a)
	} else if cfg.KeyMapping != "direct" {
		return OverwriteResult{}, fmt.Errorf("unsupported key_mapping %q", cfg.KeyMapping)
	}

	// Track expected final versions for the exact deterministic point-read sample set.
	var trackedVersions map[uint64]uint32
	var samplePresent []uint64
	if cfg.VerifyManifest != "" && cfg.PointReads > 0 {
		numPresent := cfg.PointReads / 2
		samplePresent, _ = samplePointLookupKeyIDs(cfg.Keys, numPresent, cfg.PointReads-numPresent, cfg.Seed)
		trackedVersions = make(map[uint64]uint32, len(samplePresent))
		for _, id := range samplePresent {
			trackedVersions[id] = 0
		}
	}

	// Track distinct keys touched across the run using a compact bitset (N/8 bytes = 750 KiB for 6M keys!).
	seenBits := make([]uint64, (cfg.Keys+63)/64)
	var distinctKeys uint64
	top1Threshold := max(uint64(1), cfg.Keys/100)
	var top1Hits uint64

	h, err := openEngine(cfg)
	if err != nil {
		return OverwriteResult{}, err
	}
	defer h.close()

	// Snapshot baseline stats and /proc/self/io right after Open, before overwrite writes.
	var prevTreeStats map[string]string
	var prevPebbleMetrics *pebble.Metrics
	if h.tdb != nil {
		prevTreeStats = h.tdb.Stats()
	} else {
		m := h.pdb.Metrics()
		prevPebbleMetrics = m
	}

	ioStart, ioValid, err := readSelfProcIOFn()
	if err != nil {
		return OverwriteResult{}, err
	}

	rng := rand.New(rand.NewPCG(cfg.Seed+1, cfg.Seed^0xfeedfacecafebeef))
	var keyBuf [KeySize]byte
	valBuf := make([]byte, valSize)
	tWriteStart := time.Now()
	var version uint32 = 1

	for op := uint64(0); op < cfg.WOps; op += uint64(cfg.BatchSize) {
		end := min(cfg.WOps, op+uint64(cfg.BatchSize))
		if h.tdb != nil {
			b := h.tdb.NewBatch()
			for i := op; i < end; i++ {
				rank := z.Sample(rng)
				if rank < top1Threshold {
					top1Hits++
				}
				id := rank
				if perm != nil {
					id = perm.Permute(rank)
				}
				word := id >> 6
				mask := uint64(1) << (id & 63)
				if seenBits[word]&mask == 0 {
					seenBits[word] |= mask
					distinctKeys++
				}
				if trackedVersions != nil {
					if _, ok := trackedVersions[id]; ok {
						trackedVersions[id] = version
					}
				}
				k := formatPresentKey(keyBuf[:], id)
				v := fillPayload(valBuf, id, version, valSize)
				if err := b.Set(k, v); err != nil {
					_ = b.Close()
					return OverwriteResult{}, err
				}
			}
			if err := b.Write(); err != nil {
				_ = b.Close()
				return OverwriteResult{}, err
			}
			if err := b.Close(); err != nil {
				return OverwriteResult{}, err
			}
		} else {
			b := h.pdb.NewBatch()
			for i := op; i < end; i++ {
				rank := z.Sample(rng)
				if rank < top1Threshold {
					top1Hits++
				}
				id := rank
				if perm != nil {
					id = perm.Permute(rank)
				}
				word := id >> 6
				mask := uint64(1) << (id & 63)
				if seenBits[word]&mask == 0 {
					seenBits[word] |= mask
					distinctKeys++
				}
				if trackedVersions != nil {
					if _, ok := trackedVersions[id]; ok {
						trackedVersions[id] = version
					}
				}
				k := formatPresentKey(keyBuf[:], id)
				v := fillPayload(valBuf, id, version, valSize)
				if err := b.Set(k, v, nil); err != nil {
					_ = b.Close()
					return OverwriteResult{}, err
				}
			}
			if err := b.Commit(h.pebbleWO); err != nil {
				_ = b.Close()
				return OverwriteResult{}, err
			}
			if err := b.Close(); err != nil {
				return OverwriteResult{}, err
			}
		}
		version++
	}
	writeElapsed := time.Since(tWriteStart).Seconds()

	// End-of-phase natural settlement.
	tSettleStart := time.Now()
	if h.tdb != nil {
		if err := h.tdb.Checkpoint(); err != nil {
			return OverwriteResult{}, fmt.Errorf("treedb Checkpoint: %w", err)
		}
	} else {
		if err := h.pdb.Flush(); err != nil {
			return OverwriteResult{}, fmt.Errorf("pebble Flush: %w", err)
		}
		if err := h.waitPebbleCompactions(120 * time.Second); err != nil {
			return OverwriteResult{}, fmt.Errorf("pebble settle wait: %w", err)
		}
	}
	settleElapsed := time.Since(tSettleStart).Seconds()

	logicalLive := cfg.Keys * uint64(KeySize+valSize)
	logicalWritten := cfg.WOps * uint64(KeySize+valSize)

	ioPre, _, err := readSelfProcIOFn()
	if err != nil {
		return OverwriteResult{}, err
	}
	ioPreDelta := ioPre.Sub(ioStart)

	var statsPre EngineCompressionStats
	if h.tdb != nil {
		statsPre = collectTreeDBStats(h.tdb, prevTreeStats)
	} else {
		statsPre = collectPebbleStats(h.pdb, prevPebbleMetrics, logicalLive)
	}

	// Optional full compaction / storage GC to expose deferred debt symmetrically across engines.
	ioPostDelta := ioPreDelta
	statsPost := statsPre
	var compactElapsed float64
	var compactOutcome TreeDBCompactOutcome
	if cfg.FullCompact {
		tCompactStart := time.Now()
		if h.tdb != nil {
			cStats, err := h.tdb.CompactStorage(context.Background(), treedb.CompactStorageOptions{
				Mode: treedb.CompactStorageFull,
			})
			if err != nil {
				return OverwriteResult{}, fmt.Errorf("treedb CompactStorage: %w", err)
			}
			compactOutcome = makeTreeDBCompactOutcome(cStats)
			compactElapsed = time.Since(tCompactStart).Seconds()
			ioPost, _, err := readSelfProcIOFn()
			if err != nil {
				return OverwriteResult{}, err
			}
			ioPostDelta = ioPost.Sub(ioStart)
			statsPost = collectTreeDBStats(h.tdb, prevTreeStats)
		} else if h.pdb != nil {
			if err := h.pdb.Compact(nil, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, true); err != nil {
				return OverwriteResult{}, fmt.Errorf("pebble full Compact: %w", err)
			}
			if err := h.waitPebbleCompactions(180 * time.Second); err != nil {
				return OverwriteResult{}, fmt.Errorf("pebble full Compact wait: %w", err)
			}
			compactElapsed = time.Since(tCompactStart).Seconds()
			ioPost, _, err := readSelfProcIOFn()
			if err != nil {
				return OverwriteResult{}, err
			}
			ioPostDelta = ioPost.Sub(ioStart)
			statsPost = collectPebbleStats(h.pdb, prevPebbleMetrics, logicalLive)
		}
	}

	tCloseStart := time.Now()
	if err := h.close(); err != nil {
		return OverwriteResult{}, fmt.Errorf("close: %w", err)
	}
	closeElapsed := time.Since(tCloseStart).Seconds()

	// Re-measure /proc/self/io after Close so any close-time flush/sync bytes are
	// accounted in ProcIOPostCompact while preserving ProcIOPreCompact as the
	// post-settlement, pre-compact/pre-close boundary in both FullCompact modes.
	ioFinal, _, err := readSelfProcIOFn()
	if err != nil {
		return OverwriteResult{}, err
	}
	ioPostDelta = ioFinal.Sub(ioStart)

	if cfg.VerifyManifest != "" && trackedVersions != nil {
		entries := make([]VerifyEntry, len(samplePresent))
		for i, id := range samplePresent {
			entries[i] = VerifyEntry{KeyID: id, Version: trackedVersions[id]}
		}
		if err := writeVerifyManifest(cfg.VerifyManifest, entries); err != nil {
			return OverwriteResult{}, fmt.Errorf("write verify manifest: %w", err)
		}
	}

	bdAfter, err := measureDirBreakdown(cfg.Dir)
	if err != nil {
		return OverwriteResult{}, err
	}

	calcWA := func(writeBytes uint64) float64 {
		if logicalWritten == 0 {
			return 0
		}
		return float64(writeBytes) / float64(logicalWritten)
	}
	subNoWAL := func(writeBytes, walBytes uint64) uint64 {
		if writeBytes >= walBytes {
			return writeBytes - walBytes
		}
		return 0
	}

	writeSettleElapsed := writeElapsed + settleElapsed
	totalElapsed := writeSettleElapsed + compactElapsed + closeElapsed
	return OverwriteResult{
		RunMetadata:          buildRunMetadata(cfg),
		TreeDBCompactOutcome: compactOutcome,
		Engine:               cfg.Engine,
		WALMode:              cfg.WALMode,
		Keys:                 cfg.Keys,
		WOps:                 cfg.WOps,
		BatchSize:            cfg.BatchSize,
		ZipfS:                cfg.ZipfS,
		KeyMapping:           cfg.KeyMapping,
		DistinctKeys:         distinctKeys,
		Gamma:                float64(distinctKeys) / float64(cfg.WOps),
		Top1PctObserved:      float64(top1Hits) / float64(cfg.WOps),
		LogicalBytes:         logicalWritten,
		WriteElapsedSec:      writeElapsed,
		SettleElapsedSec:     settleElapsed,
		CompactElapsedSec:    compactElapsed,
		CloseElapsedSec:      closeElapsed,
		WriteOnlyOpsPerSec:   float64(cfg.WOps) / math.Max(writeElapsed, 1e-9),
		OpsPerSec:            float64(cfg.WOps) / math.Max(writeSettleElapsed, 1e-9),
		TotalOpsPerSec:       float64(cfg.WOps) / math.Max(totalElapsed, 1e-9),
		ProcIOValid:          ioValid,
		ProcIOPreCompact:     ioPreDelta,
		ProcIOPostCompact:    ioPostDelta,
		WAPhysicalPre:        calcWA(ioPreDelta.WriteBytes),
		WAPhysicalPreNoWAL:   calcWA(subNoWAL(ioPreDelta.WriteBytes, statsPre.WALBytesWritten)),
		WAPhysicalPost:       calcWA(ioPostDelta.WriteBytes),
		WAPhysicalPostNoWAL:  calcWA(subNoWAL(ioPostDelta.WriteBytes, statsPost.WALBytesWritten)),
		DirBytesBefore:       bdBefore.TotalBytes,
		DirBytesAfter:        bdAfter.TotalBytes,
		BreakdownBefore:      bdBefore,
		BreakdownAfter:       bdAfter,
		StatsPreCompact:      statsPre,
		StatsPostCompact:     statsPost,
	}, nil
}

// CompactResult reports incremental full-compaction I/O and disk reclamation for a settled DB.
type CompactResult struct {
	RunMetadata
	TreeDBCompactOutcome
	Engine          string                 `json:"engine"`
	WALMode         string                 `json:"wal_mode,omitempty"`
	ElapsedSec      float64                `json:"elapsed_sec"`
	ProcIO          ProcIO                 `json:"proc_io"`
	ProcIOValid     bool                   `json:"proc_io_valid"`
	DirBytesBefore  int64                  `json:"dir_bytes_before"`
	DirBytes        int64                  `json:"dir_bytes"`
	BreakdownBefore DirBreakdown           `json:"dir_breakdown_before"`
	BreakdownAfter  DirBreakdown           `json:"dir_breakdown_after"`
	Stats           EngineCompressionStats `json:"engine_stats"`
}

// RunCompact executes a full storage compaction on an already-settled TreeDB or Pebble DB directory.
func RunCompact(cfg RunConfig) (CompactResult, error) {
	valSize, err := validateValSize(cfg.ValueSize)
	if err != nil {
		return CompactResult{}, err
	}
	if err := verifyDatasetValSize(cfg.Dir, valSize); err != nil {
		return CompactResult{}, err
	}
	if cfg.Engine != "treedb" && cfg.Engine != "pebble" {
		return CompactResult{}, fmt.Errorf("compact mode only supported for treedb or pebble, got %q", cfg.Engine)
	}
	bdBefore, err := measureDirBreakdown(cfg.Dir)
	if err != nil {
		return CompactResult{}, err
	}
	h, err := openEngine(cfg)
	if err != nil {
		return CompactResult{}, err
	}
	defer h.close()

	var prevTreeStats map[string]string
	var prevPebbleMetrics *pebble.Metrics
	if h.tdb != nil {
		prevTreeStats = h.tdb.Stats()
	} else {
		prevPebbleMetrics = h.pdb.Metrics()
	}

	ioStart, ioValid, err := ReadSelfProcIO()
	if err != nil {
		return CompactResult{}, err
	}
	t0 := time.Now()
	var compactOutcome TreeDBCompactOutcome
	if h.tdb != nil {
		cStats, err := h.tdb.CompactStorage(context.Background(), treedb.CompactStorageOptions{
			Mode: treedb.CompactStorageFull,
		})
		if err != nil {
			return CompactResult{}, fmt.Errorf("treedb CompactStorage: %w", err)
		}
		compactOutcome = makeTreeDBCompactOutcome(cStats)
	} else {
		if err := h.pdb.Compact(nil, []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff}, true); err != nil {
			return CompactResult{}, fmt.Errorf("pebble Compact: %w", err)
		}
		if err := h.waitPebbleCompactions(180 * time.Second); err != nil {
			return CompactResult{}, fmt.Errorf("pebble Compact wait: %w", err)
		}
	}
	elapsed := time.Since(t0).Seconds()

	var stats EngineCompressionStats
	if h.tdb != nil {
		stats = collectTreeDBStats(h.tdb, prevTreeStats)
	} else {
		stats = collectPebbleStats(h.pdb, prevPebbleMetrics, cfg.Keys*uint64(KeySize+valSize))
	}

	if err := h.close(); err != nil {
		return CompactResult{}, err
	}
	ioEnd, _, err := ReadSelfProcIO()
	if err != nil {
		return CompactResult{}, err
	}
	bdAfter, err := measureDirBreakdown(cfg.Dir)
	if err != nil {
		return CompactResult{}, err
	}
	return CompactResult{
		RunMetadata:          buildRunMetadata(cfg),
		TreeDBCompactOutcome: compactOutcome,
		Engine:               cfg.Engine,
		WALMode:              cfg.WALMode,
		ElapsedSec:           elapsed,
		ProcIO:               ioEnd.Sub(ioStart),
		ProcIOValid:          ioValid,
		DirBytesBefore:       bdBefore.TotalBytes,
		DirBytes:             bdAfter.TotalBytes,
		BreakdownBefore:      bdBefore,
		BreakdownAfter:       bdAfter,
		Stats:                stats,
	}, nil
}

func percentileUS(sortedNS []int64, p float64) float64 {
	if len(sortedNS) == 0 {
		return 0
	}
	idx := int(math.Ceil(p*float64(len(sortedNS)))) - 1
	if idx < 0 {
		idx = 0
	}
	if idx >= len(sortedNS) {
		idx = len(sortedNS) - 1
	}
	return float64(sortedNS[idx]) / 1000.0
}

// ColdReadResult summarizes cold SCAN 50 and/or cold point-lookup performance & verification.
type ColdReadResult struct {
	RunMetadata
	Mode                string                 `json:"mode,omitempty"`
	Engine              string                 `json:"engine"`
	WALMode             string                 `json:"wal_mode"`
	Keys                uint64                 `json:"keys"`
	OpenReadBytes       uint64                 `json:"open_read_bytes"`
	ScansCompleted      int                    `json:"scans_completed"`
	ScanLen             int                    `json:"scan_len"`
	ScanElapsedSec      float64                `json:"scan_elapsed_sec"`
	ScanOpsPerSec       float64                `json:"scan_ops_per_sec"`
	ScanP50US           float64                `json:"scan_p50_us"`
	ScanP99US           float64                `json:"scan_p99_us"`
	ScanReadBytes       uint64                 `json:"scan_read_bytes"`
	ScanReadBytesPerOp  float64                `json:"scan_read_bytes_per_scan"`
	PointReadsVerified  int                    `json:"point_reads_verified"`
	PresentVerified     int                    `json:"present_verified"`
	AbsentVerified      int                    `json:"absent_verified"`
	PointElapsedSec     float64                `json:"point_elapsed_sec"`
	PointOpsPerSec      float64                `json:"point_ops_per_sec"`
	PointP50US          float64                `json:"point_p50_us"`
	PointP99US          float64                `json:"point_p99_us"`
	PointPresentP50US   float64                `json:"point_present_p50_us"`
	PointPresentP99US   float64                `json:"point_present_p99_us"`
	PointAbsentP50US    float64                `json:"point_absent_p50_us"`
	PointAbsentP99US    float64                `json:"point_absent_p99_us"`
	PointReadBytes      uint64                 `json:"point_read_bytes"`
	PointReadBytesPerOp float64                `json:"point_read_bytes_per_op"`
	ProcIOValid         bool                   `json:"proc_io_valid"`
	Stats               EngineCompressionStats `json:"engine_stats"`
}

// RunColdRead executes cold SCAN 50 and/or cold 50/50 present/absent point lookups with 100% verification.
// When cfg.Mode == "coldscan", PointReads is forced to 0; when cfg.Mode == "coldpoint", ScanCount is forced to 0.
func RunColdRead(cfg RunConfig) (ColdReadResult, error) {
	valSize, err := validateValSize(cfg.ValueSize)
	if err != nil {
		return ColdReadResult{}, err
	}
	if err := verifyDatasetValSize(cfg.Dir, valSize); err != nil {
		return ColdReadResult{}, err
	}
	switch cfg.Mode {
	case "coldscan":
		cfg.PointReads = 0
	case "coldpoint":
		cfg.ScanCount = 0
	}
	if cfg.ScanLen <= 0 {
		cfg.ScanLen = 50
	}
	var manifest []VerifyEntry
	var absentIDs []uint64
	if cfg.PointReads > 0 {
		numPresent := cfg.PointReads / 2
		numAbsent := cfg.PointReads - numPresent
		var presentIDs []uint64
		presentIDs, absentIDs = samplePointLookupKeyIDs(cfg.Keys, numPresent, numAbsent, cfg.Seed)
		if cfg.VerifyManifest != "" {
			var err error
			manifest, err = readVerifyManifest(cfg.VerifyManifest)
			if err != nil {
				return ColdReadResult{}, fmt.Errorf("read verify manifest: %w", err)
			}
			if len(manifest) != numPresent {
				return ColdReadResult{}, fmt.Errorf("verify manifest len=%d want %d", len(manifest), numPresent)
			}
		} else {
			manifest = make([]VerifyEntry, len(presentIDs))
			for i, id := range presentIDs {
				manifest[i] = VerifyEntry{KeyID: id, Version: 0}
			}
		}
	}

	ioPreOpen, ioValidOpen, err := ReadSelfProcIO()
	if err != nil {
		return ColdReadResult{}, err
	}
	h, err := openEngine(cfg)
	if err != nil {
		return ColdReadResult{}, err
	}
	defer h.close()
	ioPostOpen, _, err := ReadSelfProcIO()
	if err != nil {
		return ColdReadResult{}, err
	}

	var out ColdReadResult
	out.RunMetadata = buildRunMetadata(cfg)
	out.Mode = cfg.Mode
	out.Engine = cfg.Engine
	out.WALMode = cfg.WALMode
	out.Keys = cfg.Keys
	out.ScanLen = cfg.ScanLen
	out.ProcIOValid = ioValidOpen
	out.OpenReadBytes = ioPostOpen.Sub(ioPreOpen).ReadBytes

	// 1. Cold SCAN 50 phase.
	if cfg.ScanCount > 0 {
		maxStart := uint64(1)
		if cfg.Keys > uint64(cfg.ScanLen) {
			maxStart = cfg.Keys - uint64(cfg.ScanLen)
		}
		scanRNG := rand.New(rand.NewPCG(cfg.Seed^0x1122334455667788, 0xabcdef0123456789))
		scanStarts := make([]uint64, cfg.ScanCount)
		for i := range scanStarts {
			scanStarts[i] = scanRNG.Uint64N(maxStart)
		}
		latNS := make([]int64, cfg.ScanCount)
		var startKey [KeySize]byte
		var wantKey [KeySize]byte

		ioBefore, ioValid, err := ReadSelfProcIO()
		if err != nil {
			return ColdReadResult{}, err
		}
		out.ProcIOValid = ioValid
		tPhase := time.Now()

		for i, startID := range scanStarts {
			kStart := formatPresentKey(startKey[:], startID)
			tOp := time.Now()
			count := 0
			if h.tdb != nil {
				it, err := h.tdb.Iterator(kStart, nil)
				if err != nil {
					return ColdReadResult{}, fmt.Errorf("treedb Iterator: %w", err)
				}
				for ; it.Valid() && count < cfg.ScanLen; it.Next() {
					want := formatPresentKey(wantKey[:], startID+uint64(count))
					gotK := it.Key()
					gotV := it.Value()
					if !bytes.Equal(gotK, want) {
						_ = it.Close()
						return ColdReadResult{}, fmt.Errorf("treedb scan %d step %d: key=%q want %q", i, count, gotK, want)
					}
					if !payloadContainsKeyID(gotV, startID+uint64(count), valSize) {
						_ = it.Close()
						return ColdReadResult{}, fmt.Errorf("treedb scan %d step %d: corrupt payload for key %d (len=%d)", i, count, startID+uint64(count), len(gotV))
					}
					count++
				}
				if err := it.Error(); err != nil {
					_ = it.Close()
					return ColdReadResult{}, fmt.Errorf("treedb iter err: %w", err)
				}
				if err := it.Close(); err != nil {
					return ColdReadResult{}, fmt.Errorf("treedb iter close: %w", err)
				}
			} else {
				it, err := h.pdb.NewIter(&pebble.IterOptions{LowerBound: kStart})
				if err != nil {
					return ColdReadResult{}, fmt.Errorf("pebble NewIter: %w", err)
				}
				for it.First(); it.Valid() && count < cfg.ScanLen; it.Next() {
					want := formatPresentKey(wantKey[:], startID+uint64(count))
					gotK := it.Key()
					gotV := it.Value()
					if !bytes.Equal(gotK, want) {
						_ = it.Close()
						return ColdReadResult{}, fmt.Errorf("pebble scan %d step %d: key=%q want %q", i, count, gotK, want)
					}
					if !payloadContainsKeyID(gotV, startID+uint64(count), valSize) {
						_ = it.Close()
						return ColdReadResult{}, fmt.Errorf("pebble scan %d step %d: corrupt payload for key %d (len=%d)", i, count, startID+uint64(count), len(gotV))
					}
					count++
				}
				if err := it.Error(); err != nil {
					_ = it.Close()
					return ColdReadResult{}, fmt.Errorf("pebble iter err: %w", err)
				}
				if err := it.Close(); err != nil {
					return ColdReadResult{}, fmt.Errorf("pebble iter close: %w", err)
				}
			}
			latNS[i] = time.Since(tOp).Nanoseconds()
			if count != cfg.ScanLen {
				return ColdReadResult{}, fmt.Errorf("scan %d start=%d returned %d keys want %d", i, startID, count, cfg.ScanLen)
			}
		}

		out.ScanElapsedSec = time.Since(tPhase).Seconds()
		ioAfter, _, err := ReadSelfProcIO()
		if err != nil {
			return ColdReadResult{}, err
		}
		ioDelta := ioAfter.Sub(ioBefore)
		out.ScansCompleted = cfg.ScanCount
		out.ScanOpsPerSec = float64(cfg.ScanCount) / math.Max(out.ScanElapsedSec, 1e-9)
		out.ScanReadBytes = ioDelta.ReadBytes
		out.ScanReadBytesPerOp = float64(ioDelta.ReadBytes) / float64(cfg.ScanCount)
		sort.Slice(latNS, func(i, j int) bool { return latNS[i] < latNS[j] })
		out.ScanP50US = percentileUS(latNS, 0.50)
		out.ScanP99US = percentileUS(latNS, 0.99)
	}

	// 2. Cold Point Lookups phase (50% present / 50% absent interleaved).
	if cfg.PointReads > 0 {
		allLat := make([]int64, 0, cfg.PointReads)
		presentLat := make([]int64, 0, len(manifest))
		absentLat := make([]int64, 0, len(absentIDs))
		var keyBuf [KeySize]byte
		expectedVal := make([]byte, valSize)

		ioBefore, ioValid, err := ReadSelfProcIO()
		if err != nil {
			return ColdReadResult{}, err
		}
		out.ProcIOValid = ioValid
		tPhase := time.Now()

		pIdx, aIdx := 0, 0
		for step := 0; step < cfg.PointReads; step++ {
			doPresent := (step%2 == 0 && pIdx < len(manifest)) || aIdx >= len(absentIDs)
			if doPresent {
				ent := manifest[pIdx]
				pIdx++
				k := formatPresentKey(keyBuf[:], ent.KeyID)
				want := fillPayload(expectedVal, ent.KeyID, ent.Version, valSize)
				tOp := time.Now()
				var got []byte
				if h.tdb != nil {
					got, err = h.tdb.Get(k)
					if err != nil {
						return ColdReadResult{}, fmt.Errorf("treedb Get(%d): %w", ent.KeyID, err)
					}
					if got == nil {
						return ColdReadResult{}, fmt.Errorf("treedb Get(%d): unexpected missing key", ent.KeyID)
					}
				} else {
					val, closer, gErr := h.pdb.Get(k)
					if gErr != nil {
						return ColdReadResult{}, fmt.Errorf("pebble Get(%d): %w", ent.KeyID, gErr)
					}
					got = append(got[:0], val...)
					if err := closer.Close(); err != nil {
						return ColdReadResult{}, err
					}
				}
				dt := time.Since(tOp).Nanoseconds()
				if !bytes.Equal(got, want) {
					return ColdReadResult{}, fmt.Errorf("%s point read mismatch for key=%d expected_ver=%d (got len=%d)",
						cfg.Engine, ent.KeyID, ent.Version, len(got))
				}
				allLat = append(allLat, dt)
				presentLat = append(presentLat, dt)
				out.PresentVerified++
			} else {
				aid := absentIDs[aIdx]
				aIdx++
				k := formatAbsentKey(keyBuf[:], aid)
				tOp := time.Now()
				if h.tdb != nil {
					got, err := h.tdb.Get(k)
					if err != nil && !errors.Is(err, treedb.ErrKeyNotFound) {
						return ColdReadResult{}, fmt.Errorf("treedb Get absent(%d): %w", aid, err)
					}
					if got != nil {
						return ColdReadResult{}, fmt.Errorf("treedb Get absent(%d): unexpectedly found %d bytes", aid, len(got))
					}
				} else {
					val, closer, gErr := h.pdb.Get(k)
					if !errors.Is(gErr, pebble.ErrNotFound) {
						if closer != nil {
							_ = closer.Close()
						}
						return ColdReadResult{}, fmt.Errorf("pebble Get absent(%d): got err=%v len=%d", aid, gErr, len(val))
					}
				}
				dt := time.Since(tOp).Nanoseconds()
				allLat = append(allLat, dt)
				absentLat = append(absentLat, dt)
				out.AbsentVerified++
			}
			out.PointReadsVerified++
		}

		out.PointElapsedSec = time.Since(tPhase).Seconds()
		ioAfter, _, err := ReadSelfProcIO()
		if err != nil {
			return ColdReadResult{}, err
		}
		ioDelta := ioAfter.Sub(ioBefore)
		out.PointOpsPerSec = float64(out.PointReadsVerified) / math.Max(out.PointElapsedSec, 1e-9)
		out.PointReadBytes = ioDelta.ReadBytes
		out.PointReadBytesPerOp = float64(ioDelta.ReadBytes) / float64(out.PointReadsVerified)

		sort.Slice(allLat, func(i, j int) bool { return allLat[i] < allLat[j] })
		sort.Slice(presentLat, func(i, j int) bool { return presentLat[i] < presentLat[j] })
		sort.Slice(absentLat, func(i, j int) bool { return absentLat[i] < absentLat[j] })
		out.PointP50US = percentileUS(allLat, 0.50)
		out.PointP99US = percentileUS(allLat, 0.99)
		out.PointPresentP50US = percentileUS(presentLat, 0.50)
		out.PointPresentP99US = percentileUS(presentLat, 0.99)
		out.PointAbsentP50US = percentileUS(absentLat, 0.50)
		out.PointAbsentP99US = percentileUS(absentLat, 0.99)
	}

	logicalLive := cfg.Keys * uint64(KeySize+valSize)
	if h.tdb != nil {
		out.Stats = collectTreeDBStats(h.tdb, nil)
	} else {
		out.Stats = collectPebbleStats(h.pdb, nil, logicalLive)
	}

	if err := h.close(); err != nil {
		return ColdReadResult{}, err
	}
	return out, nil
}

func writeNamedProfile(path, name string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	var writeErr error
	if p := pprof.Lookup(name); p != nil {
		writeErr = p.WriteTo(f, 0)
	}
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

// RunPprof executes a dedicated CPU + heap/alloc + optional mutex/block profile outside timed benchmark cells.
func RunPprof(cfg RunConfig) error {
	if cfg.MutexProfile != "" {
		frac := cfg.MutexFraction
		if frac <= 0 {
			frac = 5
		}
		prevMutex := runtime.SetMutexProfileFraction(frac)
		defer runtime.SetMutexProfileFraction(prevMutex)
	}
	if cfg.BlockProfile != "" {
		rate := cfg.BlockRate
		if rate <= 0 {
			rate = 1
		}
		runtime.SetBlockProfileRate(rate)
		defer runtime.SetBlockProfileRate(0)
	}

	if cfg.CPUProfile != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.CPUProfile), 0o755); err != nil {
			return err
		}
		f, err := os.Create(cfg.CPUProfile)
		if err != nil {
			return err
		}
		defer f.Close()
		if err := pprof.StartCPUProfile(f); err != nil {
			return err
		}
		defer pprof.StopCPUProfile()
	}

	switch cfg.PprofTarget {
	case "overwrite":
		if _, err := RunOverwrite(cfg); err != nil {
			return err
		}
	case "coldscan":
		scanCfg := cfg
		scanCfg.Mode = "coldscan"
		scanCfg.PointReads = 0
		if _, err := RunColdRead(scanCfg); err != nil {
			return err
		}
	case "coldpoint":
		pointCfg := cfg
		pointCfg.Mode = "coldpoint"
		pointCfg.ScanCount = 0
		if _, err := RunColdRead(pointCfg); err != nil {
			return err
		}
	default:
		return fmt.Errorf("unsupported pprof-target %q (want overwrite|coldscan|coldpoint)", cfg.PprofTarget)
	}

	if cfg.MemProfile != "" {
		if err := os.MkdirAll(filepath.Dir(cfg.MemProfile), 0o755); err != nil {
			return err
		}
		runtime.GC()
		f, err := os.Create(cfg.MemProfile)
		if err != nil {
			return err
		}
		wErr := pprof.WriteHeapProfile(f)
		cErr := f.Close()
		if wErr != nil {
			return wErr
		}
		if cErr != nil {
			return cErr
		}
	}
	if cfg.MutexProfile != "" {
		if err := writeNamedProfile(cfg.MutexProfile, "mutex"); err != nil {
			return err
		}
	}
	if cfg.BlockProfile != "" {
		if err := writeNamedProfile(cfg.BlockProfile, "block"); err != nil {
			return err
		}
	}
	return nil
}

func main() {
	var cfg RunConfig
	flag.StringVar(&cfg.Mode, "mode", "overwrite", "phase mode: baseload|overwrite|compact|fadvise|coldread|coldscan|coldpoint|pprof|theory")
	flag.StringVar(&cfg.Engine, "engine", "treedb", "engine: treedb|pebble")
	flag.StringVar(&cfg.WALMode, "wal-mode", "nowal", "wal mode: nowal|wal_relaxed")
	flag.StringVar(&cfg.Dir, "dir", "", "database directory path")
	flag.Uint64Var(&cfg.Keys, "keys", 6_000_000, "live dataset cardinality N")
	flag.Uint64Var(&cfg.WOps, "w-ops", 2_000_000, "overwrite mutation count W_ops")
	flag.IntVar(&cfg.BatchSize, "batch-size", 1000, "keys per batch")
	flag.IntVar(&cfg.ValueSize, "val-size", ValueSize, "value payload size in bytes (1024 preserves legacy JSON payload; smaller sizes e.g. 128/64 use compact verifiable format)")
	flag.Float64Var(&cfg.ZipfS, "s", 0.99, "discrete Zipfian exponent s >= 0")
	flag.StringVar(&cfg.KeyMapping, "key-mapping", "scrambled", "rank-to-key mapping: scrambled|direct")
	flag.Uint64Var(&cfg.Seed, "seed", 42, "deterministic PRNG seed")
	flag.Int64Var(&cfg.FlushThresholdB, "treedb-flush-threshold", 64<<20, "TreeDB FlushThreshold in bytes")
	flag.IntVar(&cfg.LeafCacheEnts, "treedb-leaf-cache-entries", 8192, "TreeDB LeafPageReadCacheEntries")
	flag.Int64Var(&cfg.PebbleCacheB, "pebble-cache-bytes", 256<<20, "Pebble Cache size in bytes")
	flag.Int64Var(&cfg.PebbleMemTableB, "pebble-memtable-bytes", 64<<20, "Pebble MemTableSize in bytes")
	flag.BoolVar(&cfg.DisableTwigLog, "disable-twig-log", false, "TreeDB: set opts.DisableTwigLog = true")
	flag.BoolVar(&cfg.TwigDirtyHold, "twig-dirty-hold", false, "TreeDB diagnostic: disable background index vacuum (-1), background storage compaction (-1), and checkpoint auto-vacuum (TREEDB_DISABLE_CHECKPOINT_AUTO_VACUUM=1)")
	flag.IntVar(&cfg.TreeDBVlogThreshold, "treedb-vlog-threshold", 0, "TreeDB: opts.ValueLog.PointerThreshold in bytes (0 = engine default)")
	flag.BoolVar(&cfg.BaseLoadCompactTreeDB, "baseload-compact-treedb", false, "TreeDB: run CompactStorage(Full) at the end of baseload and emit compact_fully_compacted/compact_remaining_debt")
	flag.IntVar(&cfg.ScanCount, "scan-count", 10_000, "number of cold SCAN operations")
	flag.IntVar(&cfg.ScanLen, "scan-len", 50, "keys per SCAN operation")
	flag.IntVar(&cfg.PointReads, "point-reads", 20_000, "number of cold point lookups (50% present / 50% absent)")
	flag.StringVar(&cfg.VerifyManifest, "verify-manifest", "", "path to binary expected-version manifest for cold point reads")
	flag.BoolVar(&cfg.FullCompact, "full-compact", false, "run full storage compaction after natural settle inside overwrite mode (both treedb and pebble)")
	flag.StringVar(&cfg.PprofTarget, "pprof-target", "overwrite", "pprof target: overwrite|coldscan|coldpoint")
	flag.StringVar(&cfg.CPUProfile, "cpuprofile", "", "write CPU pprof to path")
	flag.StringVar(&cfg.MemProfile, "memprofile", "", "write heap/alloc pprof to path")
	flag.StringVar(&cfg.MutexProfile, "mutexprofile", "", "write mutex contention pprof to path")
	flag.IntVar(&cfg.MutexFraction, "mutex-fraction", 0, "runtime.SetMutexProfileFraction value (defaults to 5 when -mutexprofile is set)")
	flag.StringVar(&cfg.BlockProfile, "blockprofile", "", "write goroutine block pprof to path")
	flag.IntVar(&cfg.BlockRate, "block-rate", 0, "runtime.SetBlockProfileRate value in ns (defaults to 1 when -blockprofile is set)")

	// Analytical Theorem 2 flags for -mode=theory.
	var thK uint64
	var thP int
	var thRhoLeaf, thRhoVal, thRhoSST, thT, thL, thCComp, thFanout float64
	flag.Uint64Var(&thK, "theory-k", 0, "distinct surviving keys K for -mode=theory")
	flag.IntVar(&thP, "theory-p", 75000, "canonical leaf count P for -mode=theory")
	flag.Float64Var(&thRhoLeaf, "theory-rho-leaf", 0.50, "empirical rho_leaf for -mode=theory")
	flag.Float64Var(&thRhoVal, "theory-rho-val", 0.55, "empirical rho_val for -mode=theory")
	flag.Float64Var(&thRhoSST, "theory-rho-sst", 0.55, "empirical rho_sst for -mode=theory")
	flag.Float64Var(&thT, "theory-t", 10.0, "LSM size ratio T for -mode=theory")
	flag.Float64Var(&thL, "theory-l", 3.0, "LSM levels L for -mode=theory")
	flag.Float64Var(&thCComp, "theory-c-comp", 0.6, "LSM overlap factor c_comp for -mode=theory")
	flag.Float64Var(&thFanout, "theory-fanout", 100.0, "TreeDB internal fanout F for -mode=theory")
	flag.Parse()

	emitJSON := func(v any) {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		if err := enc.Encode(v); err != nil {
			fmt.Fprintf(os.Stderr, "encode json: %v\n", err)
			os.Exit(1)
		}
	}

	switch cfg.Mode {
	case "baseload":
		res, err := RunBaseLoad(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "baseload error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "overwrite":
		res, err := RunOverwrite(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "overwrite error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "compact":
		res, err := RunCompact(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "compact error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "fadvise":
		res, err := FadviseDontNeedDir(cfg.Dir)
		if err != nil {
			fmt.Fprintf(os.Stderr, "fadvise error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "coldread":
		res, err := RunColdRead(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "coldread error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "coldscan":
		scanCfg := cfg
		scanCfg.PointReads = 0
		res, err := RunColdRead(scanCfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "coldscan error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "coldpoint":
		pointCfg := cfg
		pointCfg.ScanCount = 0
		res, err := RunColdRead(pointCfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "coldpoint error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(res)
	case "pprof":
		if err := RunPprof(cfg); err != nil {
			fmt.Fprintf(os.Stderr, "pprof error: %v\n", err)
			os.Exit(1)
		}
		emitJSON(map[string]any{
			"status":        "ok",
			"target":        cfg.PprofTarget,
			"cpu_profile":   cfg.CPUProfile,
			"mem_profile":   cfg.MemProfile,
			"mutex_profile": cfg.MutexProfile,
			"block_profile": cfg.BlockProfile,
		})
	case "theory":
		valSize, err := validateValSize(cfg.ValueSize)
		if err != nil {
			fmt.Fprintf(os.Stderr, "theory val-size error: %v\n", err)
			os.Exit(1)
		}
		z, err := NewDiscreteZipf(cfg.Keys, cfg.ZipfS)
		if err != nil {
			fmt.Fprintf(os.Stderr, "theory zipf error: %v\n", err)
			os.Exit(1)
		}
		var perm *KeyPermuter
		if cfg.KeyMapping == "scrambled" {
			perm = NewKeyPermuter(cfg.Keys, cfg.Seed^0xa5a5a5a55a5a5a5a)
		}
		probs := z.PageProbabilities(thP, perm)
		kVal := thK
		if kVal == 0 {
			kVal = cfg.WOps
		}
		tau := float64(DefaultTau)
		if cfg.TreeDBVlogThreshold > 0 {
			tau = float64(cfg.TreeDBVlogThreshold)
		}
		res := ComputeTheorem2(Theorem2Inputs{
			N:         cfg.Keys,
			WOps:      cfg.WOps,
			K:         kVal,
			EKey:      KeySize,
			V:         float64(valSize),
			Tau:       tau,
			PPtr:      DefaultPPtr,
			BLeaf:     DefaultPageBytes,
			BPage:     DefaultPageBytes,
			P:         thP,
			F:         thFanout,
			RhoLeaf:   thRhoLeaf,
			RhoVal:    thRhoVal,
			RhoSST:    thRhoSST,
			T:         thT,
			L:         thL,
			CComp:     thCComp,
			PageProbs: probs,
		})
		emitJSON(res)
	default:
		fmt.Fprintf(os.Stderr, "unknown mode %q\n", cfg.Mode)
		os.Exit(2)
	}
}
