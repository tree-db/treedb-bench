package main

import (
	"bytes"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"
)

func TestDiscreteZipfSamplerAllSkewsMonotonic(t *testing.T) {
	const (
		n     = 10_000
		draws = 60_000
		top1N = n / 100 // 100 hottest keys
		seed  = uint64(42)
	)
	skews := []float64{0.0, 0.5, 0.8, 0.99, 1.2}
	prevTop1 := -1.0

	for _, s := range skews {
		z, err := NewDiscreteZipf(n, s)
		if err != nil {
			t.Fatalf("NewDiscreteZipf(n=%d, s=%.2f): %v", n, s, err)
		}
		rng1 := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))
		rng2 := rand.New(rand.NewPCG(seed, seed^0x9e3779b97f4a7c15))

		top1Hits := 0
		for i := 0; i < draws; i++ {
			k1 := z.Sample(rng1)
			k2 := z.Sample(rng2)
			if k1 != k2 {
				t.Fatalf("s=%.2f draw %d not deterministic: %d != %d", s, i, k1, k2)
			}
			if k1 >= n {
				t.Fatalf("s=%.2f draw %d out of range: %d >= %d", s, i, k1, n)
			}
			if k1 < top1N {
				top1Hits++
			}
		}

		top1Frac := float64(top1Hits) / float64(draws)
		t.Logf("s=%.2f top-1%% key concentration = %.4f (theoretical=%.4f)", s, top1Frac, z.TopKMass(top1N))
		if top1Frac <= prevTop1 {
			t.Fatalf("top-1%% concentration not strictly monotonic at s=%.2f: got %.4f <= prev %.4f", s, top1Frac, prevTop1)
		}
		if math.Abs(top1Frac-z.TopKMass(top1N)) > 0.02 {
			t.Fatalf("s=%.2f empirical top-1%% %.4f diverged from analytical %.4f", s, top1Frac, z.TopKMass(top1N))
		}
		prevTop1 = top1Frac
	}
}

func TestFeistelBijectionPreservesCardinality(t *testing.T) {
	for _, n := range []uint64{1, 2, 7, 100, 1024, 5000} {
		perm := NewKeyPermuter(n, 0x123456789abcdef0)
		seen := make([]bool, n)
		for i := uint64(0); i < n; i++ {
			mapped := perm.Permute(i)
			if mapped >= n {
				t.Fatalf("n=%d Permute(%d)=%d out of range", n, i, mapped)
			}
			if seen[mapped] {
				t.Fatalf("n=%d collision at mapped=%d (from %d)", n, mapped, i)
			}
			seen[mapped] = true
		}
	}
}

func TestParseProcIO(t *testing.T) {
	sample := strings.Join([]string{
		"rchar: 123456789",
		"wchar: 987654321",
		"syscr: 4096",
		"syscw: 8192",
		"read_bytes: 65536000",
		"write_bytes: 131072000",
		"cancelled_write_bytes: 4096",
	}, "\n")

	ioStats, err := ParseProcIO(strings.NewReader(sample))
	if err != nil {
		t.Fatalf("ParseProcIO: %v", err)
	}
	if ioStats.RChar != 123456789 || ioStats.WChar != 987654321 {
		t.Fatalf("unexpected rchar/wchar: %+v", ioStats)
	}
	if ioStats.ReadBytes != 65536000 || ioStats.WriteBytes != 131072000 || ioStats.CancelledWriteBytes != 4096 {
		t.Fatalf("unexpected byte counters: %+v", ioStats)
	}

	if _, err := ParseProcIO(strings.NewReader("write_bytes: not-a-number\n")); err == nil {
		t.Fatalf("expected error on malformed /proc/self/io line")
	}
}

func TestTheorem2ClosedFormAndSchurConcavity(t *testing.T) {
	// 1. Validate against whitepaper Section 2.2 worked example:
	// B_leaf = B_page = 4096, E = 40, T = 10, L = 4, c_comp = 0.6,
	// rho_leaf = rho_sst = 1.0, Steiner overhead = 0.15 * B_page per dirty leaf.
	// Crossover RHS = (4096 + 0.15*4096) / (0.6 * 10 * 4 * 40) = 4710.4 / 960 = 4.906667.
	rhs := Theorem2CrossoverRHS(1.0, 4096, 0.15, 4096, 1.0, 0.6, 10, 4, 40)
	if math.Abs(rhs-4.9066667) > 0.01 {
		t.Fatalf("Theorem2CrossoverRHS worked example = %.4f, want ~4.9067", rhs)
	}

	// 2. Validate strict Schur-concavity of E[D(p)] = sum_j (1 - (1 - p_j)^K).
	const P = 100
	const K = 200
	uniform := make([]float64, P)
	skewed := make([]float64, P)
	var sumSkew float64
	for j := 0; j < P; j++ {
		uniform[j] = 1.0 / float64(P)
		w := math.Pow(float64(j+1), -1.1)
		skewed[j] = w
		sumSkew += w
	}
	for j := range skewed {
		skewed[j] /= sumSkew
	}

	inUnif := Theorem2Inputs{
		N:         100_000,
		WOps:      1000,
		K:         K,
		EKey:      24,
		V:         1024,
		Tau:       512,
		PPtr:      12,
		BLeaf:     4096,
		BPage:     4096,
		P:         P,
		F:         100,
		RhoLeaf:   0.50,
		RhoVal:    0.55,
		RhoSST:    0.55,
		T:         10,
		L:         4,
		CComp:     0.6,
		PageProbs: uniform,
	}
	inSkew := inUnif
	inSkew.PageProbs = skewed

	resUnif := ComputeTheorem2(inUnif)
	resSkew := ComputeTheorem2(inSkew)
	if !(resSkew.ExpectedDirtyLeaves < resUnif.ExpectedDirtyLeaves) {
		t.Fatalf("Schur concavity violated: skewed E[D]=%.4f >= uniform E[D]=%.4f",
			resSkew.ExpectedDirtyLeaves, resUnif.ExpectedDirtyLeaves)
	}
	if !(resSkew.WATreeDBFlush < resUnif.WATreeDBFlush) {
		t.Fatalf("skewed WA_TreeDB %.4f >= uniform WA_TreeDB %.4f",
			resSkew.WATreeDBFlush, resUnif.WATreeDBFlush)
	}
	if !(resUnif.WALSMInline > resUnif.WALSMValueSep) {
		t.Fatalf("expected inline LSM WA (%.4f) > value-separated LSM WA (%.4f) for V=1024 > tau=512",
			resUnif.WALSMInline, resUnif.WALSMValueSep)
	}
}

func TestFadviseDontNeedDir(t *testing.T) {
	dir := t.TempDir()
	sub := filepath.Join(dir, "nested")
	if err := os.MkdirAll(sub, 0o755); err != nil {
		t.Fatalf("mkdir: %v", err)
	}
	p1 := filepath.Join(dir, "a.dat")
	p2 := filepath.Join(sub, "b.dat")
	if err := os.WriteFile(p1, bytes.Repeat([]byte("A"), 8192), 0o644); err != nil {
		t.Fatalf("write p1: %v", err)
	}
	if err := os.WriteFile(p2, bytes.Repeat([]byte("B"), 4096), 0o644); err != nil {
		t.Fatalf("write p2: %v", err)
	}

	res, err := FadviseDontNeedDir(dir)
	if err != nil {
		t.Fatalf("FadviseDontNeedDir: %v", err)
	}
	if res.Files != 2 || res.Bytes != 12288 {
		t.Fatalf("unexpected fadvise result: %+v (want files=2, bytes=12288)", res)
	}

	if _, err := FadviseDontNeedDir(filepath.Join(dir, "does-not-exist")); err == nil {
		t.Fatalf("expected error for nonexistent directory")
	}
}

func TestSmokeTreeDBAndPebbleWAAndColdReadCorrectness(t *testing.T) {
	const (
		nKeys      = 2000
		wOps       = 1000
		batchSize  = 100
		scanCount  = 50
		scanLen    = 50
		pointReads = 100
		zipfS      = 0.99
		seed       = uint64(7)
	)

	cases := []struct {
		name    string
		engine  string
		walMode string
	}{
		{name: "treedb_nowal", engine: "treedb", walMode: "nowal"},
		{name: "treedb_wal_relaxed", engine: "treedb", walMode: "wal_relaxed"},
		{name: "pebble_nowal", engine: "pebble", walMode: "nowal"},
		{name: "pebble_wal_relaxed", engine: "pebble", walMode: "wal_relaxed"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			manifestPath := filepath.Join(t.TempDir(), "verify.bin")

			baseCfg := RunConfig{
				Engine:          tc.engine,
				WALMode:         tc.walMode,
				Dir:             dir,
				Keys:            nKeys,
				BatchSize:       batchSize,
				Seed:            seed,
				FlushThresholdB: 4 << 20,
				LeafCacheEnts:   1024,
				PebbleCacheB:    16 << 20,
				PebbleMemTableB: 4 << 20,
			}
			baseRes, err := RunBaseLoad(baseCfg)
			if err != nil {
				t.Fatalf("RunBaseLoad: %v", err)
			}
			if baseRes.DirBytes <= 0 {
				t.Fatalf("expected positive base DirBytes, got %d", baseRes.DirBytes)
			}

			owCfg := baseCfg
			owCfg.WOps = wOps
			owCfg.ZipfS = zipfS
			owCfg.KeyMapping = "scrambled"
			owCfg.PointReads = pointReads
			owCfg.VerifyManifest = manifestPath
			owCfg.FullCompact = true

			owRes, err := RunOverwrite(owCfg)
			if err != nil {
				t.Fatalf("RunOverwrite: %v", err)
			}
			if owRes.DistinctKeys == 0 || owRes.DistinctKeys > wOps {
				t.Fatalf("unexpected DistinctKeys=%d for wOps=%d", owRes.DistinctKeys, wOps)
			}
			if owRes.Gamma <= 0 || owRes.Gamma > 1 {
				t.Fatalf("unexpected Gamma=%.4f", owRes.Gamma)
			}
			wantLogical := uint64(wOps) * uint64(KeySize+resolvedValSize(owCfg.ValueSize))
			if owRes.LogicalBytes != wantLogical {
				t.Fatalf("unexpected LogicalBytes=%d want %d", owRes.LogicalBytes, wantLogical)
			}
			if owRes.WriteOnlyOpsPerSec <= 0 || owRes.OpsPerSec <= 0 || owRes.TotalOpsPerSec <= 0 {
				t.Fatalf("expected positive ops/s metrics: write_only=%.2f ops=%.2f total=%.2f",
					owRes.WriteOnlyOpsPerSec, owRes.OpsPerSec, owRes.TotalOpsPerSec)
			}
			if owRes.ValueSize != ValueSize {
				t.Fatalf("expected ValueSize=%d, got %d", ValueSize, owRes.ValueSize)
			}
			if owRes.ProcIOValid && owRes.ProcIOPostCompact.WriteBytes < owRes.ProcIOPreCompact.WriteBytes {
				t.Fatalf("post-compact write_bytes (%d) < pre-compact write_bytes (%d)",
					owRes.ProcIOPostCompact.WriteBytes, owRes.ProcIOPreCompact.WriteBytes)
			}

			if _, err := FadviseDontNeedDir(dir); err != nil {
				t.Fatalf("FadviseDontNeedDir: %v", err)
			}

			crCfg := baseCfg
			crCfg.ScanCount = scanCount
			crCfg.ScanLen = scanLen
			crCfg.PointReads = pointReads
			crCfg.VerifyManifest = manifestPath

			crRes, err := RunColdRead(crCfg)
			if err != nil {
				t.Fatalf("RunColdRead: %v", err)
			}
			if crRes.ScansCompleted != scanCount {
				t.Fatalf("ScansCompleted=%d want %d", crRes.ScansCompleted, scanCount)
			}
			if crRes.PointReadsVerified != pointReads {
				t.Fatalf("PointReadsVerified=%d want %d", crRes.PointReadsVerified, pointReads)
			}
			if crRes.PresentVerified != pointReads/2 || crRes.AbsentVerified != pointReads/2 {
				t.Fatalf("unexpected present/absent verified counts: %d/%d", crRes.PresentVerified, crRes.AbsentVerified)
			}
		})
	}
}

func TestPayloadFormatRoundTripAllSizes(t *testing.T) {
	if got := resolvedValSize(0); got != ValueSize {
		t.Fatalf("resolvedValSize(0)=%d want %d", got, ValueSize)
	}
	if got := resolvedValSize(-10); got != ValueSize {
		t.Fatalf("resolvedValSize(-10)=%d want %d", got, ValueSize)
	}

	for _, sz := range []int{64, 128, 1024} {
		t.Run(fmt.Sprintf("val_size_%d", sz), func(t *testing.T) {
			buf1 := make([]byte, sz)
			buf2 := make([]byte, sz)
			v1 := fillPayload(buf1, 123456, 7, sz)
			v2 := fillPayload(buf2, 123456, 7, sz)
			if len(v1) != sz {
				t.Fatalf("len(v1)=%d want %d", len(v1), sz)
			}
			if !bytes.Equal(v1, v2) {
				t.Fatalf("fillPayload not deterministic for size %d", sz)
			}
			if !payloadContainsKeyID(v1, 123456, sz) {
				t.Fatalf("payloadContainsKeyID failed for matching keyID at size %d", sz)
			}
			if payloadContainsKeyID(v1, 123457, sz) {
				t.Fatalf("payloadContainsKeyID matched wrong keyID at size %d", sz)
			}
			if payloadContainsKeyID(v1, 123456, sz+1) {
				t.Fatalf("payloadContainsKeyID matched wrong valSize")
			}

			vDiff := fillPayload(make([]byte, sz), 123456, 8, sz)
			if bytes.Equal(v1, vDiff) {
				t.Fatalf("different version produced identical payload at size %d", sz)
			}
			if sz == ValueSize {
				if !bytes.HasPrefix(v1, []byte(payloadHeaderPrefix)) {
					t.Fatalf("1024 B payload lost legacy JSON prefix")
				}
			} else {
				wantHdr := fmt.Sprintf("k:%012d|v:%08d|", 123456, 7)
				if !bytes.HasPrefix(v1, []byte(wantHdr)) {
					t.Fatalf("compact payload prefix=%q want prefix %q", string(v1[:len(wantHdr)]), wantHdr)
				}
			}
		})
	}

	// Verify compact payload verification across 8-digit and >8-digit uint32 versions (up to math.MaxUint32).
	versions := []uint32{0, 42, 99999999, 100000000, math.MaxUint32}
	for _, sz := range []int{64, 128} {
		for _, ver := range versions {
			v := fillPayload(make([]byte, sz), 987654321, ver, sz)
			if len(v) != sz {
				t.Fatalf("sz=%d ver=%d: len=%d want %d", sz, ver, len(v), sz)
			}
			if !payloadContainsKeyID(v, 987654321, sz) {
				t.Fatalf("sz=%d ver=%d: payloadContainsKeyID returned false for valid payload %q", sz, ver, string(v))
			}
			if payloadContainsKeyID(v, 987654322, sz) {
				t.Fatalf("sz=%d ver=%d: payloadContainsKeyID matched wrong keyID", sz, ver)
			}
		}

		// Reject non-digit version bytes and missing version terminator.
		badNonDigit := append([]byte(nil), fillPayload(make([]byte, sz), 123, 42, sz)...)
		badNonDigit[18] = 'x'
		if payloadContainsKeyID(badNonDigit, 123, sz) {
			t.Fatalf("sz=%d: payloadContainsKeyID accepted non-digit version byte", sz)
		}
		badNoPipe := append([]byte(nil), fillPayload(make([]byte, sz), 123, 42, sz)...)
		for i := len(fmt.Sprintf("k:%012d|v:", 123)); i < len(badNoPipe); i++ {
			if badNoPipe[i] == '|' {
				badNoPipe[i] = '_'
			}
		}
		if payloadContainsKeyID(badNoPipe, 123, sz) {
			t.Fatalf("sz=%d: payloadContainsKeyID accepted payload missing version terminator '|'", sz)
		}
	}
}

func TestColdScanAndColdPointSeparation(t *testing.T) {
	const (
		nKeys      = 1000
		wOps       = 500
		batchSize  = 100
		scanCount  = 20
		scanLen    = 25
		pointReads = 40
		seed       = uint64(13)
	)

	cases := []struct {
		name    string
		engine  string
		valSize int
	}{
		{name: "treedb_128", engine: "treedb", valSize: 128},
		{name: "pebble_128", engine: "pebble", valSize: 128},
		{name: "treedb_64", engine: "treedb", valSize: 64},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dir := filepath.Join(t.TempDir(), "db")
			manifestPath := filepath.Join(t.TempDir(), "verify.bin")

			baseCfg := RunConfig{
				Engine:          tc.engine,
				WALMode:         "nowal",
				Dir:             dir,
				Keys:            nKeys,
				BatchSize:       batchSize,
				ValueSize:       tc.valSize,
				Seed:            seed,
				FlushThresholdB: 4 << 20,
				LeafCacheEnts:   1024,
				PebbleCacheB:    16 << 20,
				PebbleMemTableB: 4 << 20,
			}
			baseRes, err := RunBaseLoad(baseCfg)
			if err != nil {
				t.Fatalf("RunBaseLoad: %v", err)
			}
			if baseRes.ValueSize != tc.valSize {
				t.Fatalf("base ValueSize=%d want %d", baseRes.ValueSize, tc.valSize)
			}
			if baseRes.LogicalBytes != uint64(nKeys)*uint64(KeySize+tc.valSize) {
				t.Fatalf("base LogicalBytes=%d want %d", baseRes.LogicalBytes, uint64(nKeys)*uint64(KeySize+tc.valSize))
			}

			owCfg := baseCfg
			owCfg.WOps = wOps
			owCfg.ZipfS = 0.99
			owCfg.KeyMapping = "scrambled"
			owCfg.PointReads = pointReads
			owCfg.VerifyManifest = manifestPath
			if _, err := RunOverwrite(owCfg); err != nil {
				t.Fatalf("RunOverwrite: %v", err)
			}

			if _, err := FadviseDontNeedDir(dir); err != nil {
				t.Fatalf("FadviseDontNeedDir: %v", err)
			}

			scanCfg := baseCfg
			scanCfg.Mode = "coldscan"
			scanCfg.ScanCount = scanCount
			scanCfg.ScanLen = scanLen
			scanCfg.PointReads = pointReads // must be forced to 0 by coldscan
			scanCfg.VerifyManifest = manifestPath
			scanRes, err := RunColdRead(scanCfg)
			if err != nil {
				t.Fatalf("RunColdRead(coldscan): %v", err)
			}
			if scanRes.ScansCompleted != scanCount {
				t.Fatalf("coldscan ScansCompleted=%d want %d", scanRes.ScansCompleted, scanCount)
			}
			if scanRes.PointReadsVerified != 0 || scanRes.PresentVerified != 0 || scanRes.AbsentVerified != 0 {
				t.Fatalf("coldscan must skip point reads, got verified=%d present=%d absent=%d",
					scanRes.PointReadsVerified, scanRes.PresentVerified, scanRes.AbsentVerified)
			}
			if scanRes.ValueSize != tc.valSize {
				t.Fatalf("coldscan ValueSize=%d want %d", scanRes.ValueSize, tc.valSize)
			}

			if _, err := FadviseDontNeedDir(dir); err != nil {
				t.Fatalf("FadviseDontNeedDir(2): %v", err)
			}

			pointCfg := baseCfg
			pointCfg.Mode = "coldpoint"
			pointCfg.ScanCount = scanCount // must be forced to 0 by coldpoint
			pointCfg.ScanLen = scanLen
			pointCfg.PointReads = pointReads
			pointCfg.VerifyManifest = manifestPath
			pointRes, err := RunColdRead(pointCfg)
			if err != nil {
				t.Fatalf("RunColdRead(coldpoint): %v", err)
			}
			if pointRes.ScansCompleted != 0 {
				t.Fatalf("coldpoint must skip scans, got ScansCompleted=%d", pointRes.ScansCompleted)
			}
			if pointRes.PointReadsVerified != pointReads || pointRes.PresentVerified != pointReads/2 || pointRes.AbsentVerified != pointReads/2 {
				t.Fatalf("coldpoint verification counts mismatch: total=%d present=%d absent=%d",
					pointRes.PointReadsVerified, pointRes.PresentVerified, pointRes.AbsentVerified)
			}
			if pointRes.ValueSize != tc.valSize {
				t.Fatalf("coldpoint ValueSize=%d want %d", pointRes.ValueSize, tc.valSize)
			}
			if tc.engine == "treedb" && len(pointRes.Stats.RawStats) == 0 {
				t.Fatalf("expected treedb RawStats to be populated in ColdReadResult")
			}
			if tc.engine == "pebble" && pointRes.Stats.PebbleTotalSSTBytes <= 0 {
				t.Fatalf("expected pebble SST bytes > 0 in ColdReadResult, got %d", pointRes.Stats.PebbleTotalSSTBytes)
			}
		})
	}
}

func TestRunOverwritePreVsPostCompactPreservationTreeDB(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	manifestPath := filepath.Join(t.TempDir(), "verify.bin")

	// Ensure TREEDB_DISABLE_CHECKPOINT_AUTO_VACUUM env state is cleanly restored after TwigDirtyHold.
	origVal, hadOrig := os.LookupEnv(envDisableCheckpointAutoVacuum)
	defer func() {
		if hadOrig {
			_ = os.Setenv(envDisableCheckpointAutoVacuum, origVal)
		} else {
			_ = os.Unsetenv(envDisableCheckpointAutoVacuum)
		}
	}()
	_ = os.Unsetenv(envDisableCheckpointAutoVacuum)

	baseCfg := RunConfig{
		Engine:                "treedb",
		WALMode:               "nowal",
		Dir:                   dir,
		Keys:                  3000,
		BatchSize:             200,
		ValueSize:             128,
		Seed:                  19,
		FlushThresholdB:       1 << 20,
		LeafCacheEnts:         1024,
		TwigDirtyHold:         true,
		BaseLoadCompactTreeDB: true,
	}
	baseRes, err := RunBaseLoad(baseCfg)
	if err != nil {
		t.Fatalf("RunBaseLoad: %v", err)
	}
	if !baseRes.BaseLoadCompactTreeDB || !baseRes.TwigDirtyHold {
		t.Fatalf("expected metadata flags recorded: %+v", baseRes)
	}
	if baseRes.CompactFullyCompacted == nil || baseRes.CompactPolicyFullyCompacted == nil || baseRes.CompactRemainingDebt == nil {
		t.Fatalf("expected TreeDB baseload CompactStorage outcome recorded in BaseLoadResult")
	}
	if _, stillSet := os.LookupEnv(envDisableCheckpointAutoVacuum); stillSet {
		t.Fatalf("%s leaked after RunBaseLoad", envDisableCheckpointAutoVacuum)
	}

	owCfg := baseCfg
	owCfg.WOps = 3000
	owCfg.ZipfS = 0.8
	owCfg.KeyMapping = "scrambled"
	owCfg.PointReads = 40
	owCfg.VerifyManifest = manifestPath
	owCfg.FullCompact = true

	// Stub readSelfProcIOFn with distinct monotonic ProcIO snapshots across:
	// [0] ioStart (post-Open), [1] ioPre (post-Checkpoint, pre-CompactStorage),
	// [2] ioPost (post-CompactStorage), [3] ioFinal (post-Close).
	// This strictly proves ProcIOPreCompact retains [1]-[0] and is never overwritten by [3]-[0].
	origReadProcIO := readSelfProcIOFn
	t.Cleanup(func() { readSelfProcIOFn = origReadProcIO })
	samples := []ProcIO{
		{WriteBytes: 1000, SysCW: 10},
		{WriteBytes: 5000, SysCW: 50},
		{WriteBytes: 12000, SysCW: 120},
		{WriteBytes: 15000, SysCW: 150},
	}
	sampleIdx := 0
	readSelfProcIOFn = func() (ProcIO, bool, error) {
		if sampleIdx >= len(samples) {
			return ProcIO{}, false, fmt.Errorf("unexpected ReadSelfProcIO call #%d", sampleIdx+1)
		}
		s := samples[sampleIdx]
		sampleIdx++
		return s, true, nil
	}

	owRes, err := RunOverwrite(owCfg)
	if err != nil {
		t.Fatalf("RunOverwrite: %v", err)
	}
	if sampleIdx != len(samples) {
		t.Fatalf("readSelfProcIOFn called %d times, want %d", sampleIdx, len(samples))
	}
	if _, stillSet := os.LookupEnv(envDisableCheckpointAutoVacuum); stillSet {
		t.Fatalf("%s leaked after RunOverwrite", envDisableCheckpointAutoVacuum)
	}
	if owRes.CompactElapsedSec <= 0 {
		t.Fatalf("expected positive CompactElapsedSec for treedb FullCompact, got %v", owRes.CompactElapsedSec)
	}
	if owRes.CompactFullyCompacted == nil || owRes.CompactPolicyFullyCompacted == nil || owRes.CompactRemainingDebt == nil {
		t.Fatalf("expected TreeDB overwrite CompactStorage outcome recorded in OverwriteResult")
	}
	if owRes.WriteOnlyOpsPerSec <= 0 || owRes.OpsPerSec <= 0 || owRes.TotalOpsPerSec <= 0 {
		t.Fatalf("expected positive throughput metrics: write_only=%.2f ops=%.2f total=%.2f",
			owRes.WriteOnlyOpsPerSec, owRes.OpsPerSec, owRes.TotalOpsPerSec)
	}
	if owRes.TotalOpsPerSec > owRes.OpsPerSec+1e-6 {
		t.Fatalf("expected TotalOpsPerSec (%.2f) <= OpsPerSec (%.2f)", owRes.TotalOpsPerSec, owRes.OpsPerSec)
	}
	wantTotalOps := float64(owCfg.WOps) / math.Max(owRes.WriteElapsedSec+owRes.SettleElapsedSec+owRes.CompactElapsedSec+owRes.CloseElapsedSec, 1e-9)
	if math.Abs(owRes.TotalOpsPerSec-wantTotalOps) > 1e-6*math.Max(1, wantTotalOps) {
		t.Fatalf("TotalOpsPerSec=%.6f want %.6f (must include CloseElapsedSec=%.6f)",
			owRes.TotalOpsPerSec, wantTotalOps, owRes.CloseElapsedSec)
	}
	if !owRes.ProcIOValid {
		t.Fatalf("expected ProcIOValid=true with stubbed proc IO")
	}
	const wantPreWrite uint64 = 4000
	const wantPreSysCW uint64 = 40
	const wantPostWrite uint64 = 14000
	const wantPostSysCW uint64 = 140
	if owRes.ProcIOPreCompact.WriteBytes != wantPreWrite || owRes.ProcIOPreCompact.SysCW != wantPreSysCW {
		t.Fatalf("ProcIOPreCompact=(write=%d, syscw=%d), want (write=%d, syscw=%d) — pre-compact sample must not be overwritten by post-compact/close I/O",
			owRes.ProcIOPreCompact.WriteBytes, owRes.ProcIOPreCompact.SysCW, wantPreWrite, wantPreSysCW)
	}
	if owRes.ProcIOPostCompact.WriteBytes != wantPostWrite || owRes.ProcIOPostCompact.SysCW != wantPostSysCW {
		t.Fatalf("ProcIOPostCompact=(write=%d, syscw=%d), want (write=%d, syscw=%d)",
			owRes.ProcIOPostCompact.WriteBytes, owRes.ProcIOPostCompact.SysCW, wantPostWrite, wantPostSysCW)
	}
	wantWAPre := float64(wantPreWrite) / float64(owRes.LogicalBytes)
	wantWAPost := float64(wantPostWrite) / float64(owRes.LogicalBytes)
	if math.Abs(owRes.WAPhysicalPre-wantWAPre) > 1e-12 {
		t.Fatalf("WAPhysicalPre=%.12f want %.12f", owRes.WAPhysicalPre, wantWAPre)
	}
	if math.Abs(owRes.WAPhysicalPost-wantWAPost) > 1e-12 {
		t.Fatalf("WAPhysicalPost=%.12f want %.12f", owRes.WAPhysicalPost, wantWAPost)
	}
	if !(owRes.WAPhysicalPost > owRes.WAPhysicalPre) {
		t.Fatalf("expected WAPhysicalPost (%.6f) > WAPhysicalPre (%.6f)", owRes.WAPhysicalPost, owRes.WAPhysicalPre)
	}
	// Verify no nonexistent treedb.twig.* or treedb.checkpoint.* keys are invented, and checkpoint stats are captured.
	sawCacheCheckpoint := false
	for k := range owRes.StatsPostCompact.RawStats {
		if strings.HasPrefix(k, "treedb.twig.") || strings.HasPrefix(k, "treedb.checkpoint.") {
			t.Fatalf("unexpected nonexistent stat prefix captured: %s", k)
		}
		if strings.HasPrefix(k, "treedb.cache.checkpoint.") {
			sawCacheCheckpoint = true
		}
	}
	if !sawCacheCheckpoint {
		t.Fatalf("expected treedb.cache.checkpoint.* keys in RawStats, got keys=%d", len(owRes.StatsPostCompact.RawStats))
	}

	// Verify 100% read integrity after TreeDB FullCompact.
	ptCfg := baseCfg
	ptCfg.Mode = "coldpoint"
	ptCfg.PointReads = 40
	ptCfg.VerifyManifest = manifestPath
	ptRes, err := RunColdRead(ptCfg)
	if err != nil {
		t.Fatalf("RunColdRead(coldpoint) after treedb FullCompact: %v", err)
	}
	if ptRes.PointReadsVerified != 40 {
		t.Fatalf("PointReadsVerified=%d want 40", ptRes.PointReadsVerified)
	}

	// Verify FullCompact=false ALSO preserves post-settlement ProcIOPreCompact
	// independently of post-Close ProcIOPostCompact.
	noCompactSamples := []ProcIO{
		{WriteBytes: 2000, SysCW: 20},
		{WriteBytes: 7000, SysCW: 70},
		{WriteBytes: 9500, SysCW: 95},
	}
	noCompactIdx := 0
	readSelfProcIOFn = func() (ProcIO, bool, error) {
		if noCompactIdx >= len(noCompactSamples) {
			return ProcIO{}, false, fmt.Errorf("unexpected ReadSelfProcIO call #%d in FullCompact=false", noCompactIdx+1)
		}
		s := noCompactSamples[noCompactIdx]
		noCompactIdx++
		return s, true, nil
	}
	owNoCompactCfg := baseCfg
	owNoCompactCfg.WOps = 500
	owNoCompactCfg.ZipfS = 0.8
	owNoCompactCfg.KeyMapping = "scrambled"
	owNoCompactCfg.FullCompact = false
	owNoCompactRes, err := RunOverwrite(owNoCompactCfg)
	if err != nil {
		t.Fatalf("RunOverwrite(FullCompact=false): %v", err)
	}
	if noCompactIdx != len(noCompactSamples) {
		t.Fatalf("readSelfProcIOFn called %d times for FullCompact=false, want %d", noCompactIdx, len(noCompactSamples))
	}
	if owNoCompactRes.ProcIOPreCompact.WriteBytes != 5000 || owNoCompactRes.ProcIOPreCompact.SysCW != 50 {
		t.Fatalf("FullCompact=false ProcIOPreCompact=(write=%d, syscw=%d), want (5000, 50)",
			owNoCompactRes.ProcIOPreCompact.WriteBytes, owNoCompactRes.ProcIOPreCompact.SysCW)
	}
	if owNoCompactRes.ProcIOPostCompact.WriteBytes != 7500 || owNoCompactRes.ProcIOPostCompact.SysCW != 75 {
		t.Fatalf("FullCompact=false ProcIOPostCompact=(write=%d, syscw=%d), want (7500, 75)",
			owNoCompactRes.ProcIOPostCompact.WriteBytes, owNoCompactRes.ProcIOPostCompact.SysCW)
	}
}

func TestWaitPebbleCompactionsIdleTimeoutAndSuccess(t *testing.T) {
	seq := [][2]int64{{1, 0}, {0, 1}, {0, 0}, {0, 1}, {0, 0}, {0, 0}}
	i := 0
	if err := waitForPebbleCompactionsIdle(time.Second, time.Millisecond, func() (int64, int64) {
		cur := seq[i]
		if i < len(seq)-1 {
			i++
		}
		return cur[0], cur[1]
	}); err != nil {
		t.Fatalf("expected idle convergence, got err: %v", err)
	}
	if i != len(seq)-1 {
		t.Fatalf("stopped early at sample %d, want %d", i, len(seq)-1)
	}

	err := waitForPebbleCompactionsIdle(15*time.Millisecond, 2*time.Millisecond, func() (int64, int64) {
		return 0, 3
	})
	if err == nil || !strings.Contains(err.Error(), "timed out") || !strings.Contains(err.Error(), "compactions_in_progress=3") {
		t.Fatalf("expected descriptive timeout error, got: %v", err)
	}
}

func TestRejectValSizeMismatchAcrossPhases(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	baseCfg := RunConfig{
		Engine:          "treedb",
		WALMode:         "nowal",
		Dir:             dir,
		Keys:            200,
		BatchSize:       50,
		ValueSize:       128,
		Seed:            41,
		FlushThresholdB: 1 << 20,
		LeafCacheEnts:   256,
	}
	if _, err := RunBaseLoad(baseCfg); err != nil {
		t.Fatalf("RunBaseLoad(128): %v", err)
	}

	wrongOw := baseCfg
	wrongOw.WOps = 50
	wrongOw.ZipfS = 0.99
	wrongOw.ValueSize = 1024
	if _, err := RunOverwrite(wrongOw); err == nil || !strings.Contains(err.Error(), "val-size mismatch") {
		t.Fatalf("expected val-size mismatch error from RunOverwrite, got: %v", err)
	}

	wrongCompact := baseCfg
	wrongCompact.ValueSize = 64
	if _, err := RunCompact(wrongCompact); err == nil || !strings.Contains(err.Error(), "val-size mismatch") {
		t.Fatalf("expected val-size mismatch error from RunCompact, got: %v", err)
	}

	wrongRead := baseCfg
	wrongRead.Mode = "coldpoint"
	wrongRead.PointReads = 10
	wrongRead.ValueSize = 1024
	if _, err := RunColdRead(wrongRead); err == nil || !strings.Contains(err.Error(), "val-size mismatch") {
		t.Fatalf("expected val-size mismatch error from RunColdRead, got: %v", err)
	}

	// Matching val-size must still succeed cleanly (confirming prior rejected calls did not corrupt DB).
	goodRead := baseCfg
	goodRead.Mode = "coldpoint"
	goodRead.PointReads = 10
	res, err := RunColdRead(goodRead)
	if err != nil {
		t.Fatalf("RunColdRead(128) after rejected mismatches: %v", err)
	}
	if res.PointReadsVerified != 10 {
		t.Fatalf("PointReadsVerified=%d want 10", res.PointReadsVerified)
	}
}

func TestRunCompactTreeDBSmoke(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	manifestPath := filepath.Join(t.TempDir(), "verify.bin")

	baseCfg := RunConfig{
		Engine:          "treedb",
		WALMode:         "nowal",
		Dir:             dir,
		Keys:            2000,
		BatchSize:       200,
		ValueSize:       128,
		Seed:            29,
		FlushThresholdB: 1 << 20,
		LeafCacheEnts:   1024,
	}
	if _, err := RunBaseLoad(baseCfg); err != nil {
		t.Fatalf("RunBaseLoad: %v", err)
	}

	owCfg := baseCfg
	owCfg.WOps = 2000
	owCfg.ZipfS = 0.99
	owCfg.KeyMapping = "scrambled"
	owCfg.PointReads = 40
	owCfg.VerifyManifest = manifestPath
	owCfg.FullCompact = false
	if _, err := RunOverwrite(owCfg); err != nil {
		t.Fatalf("RunOverwrite: %v", err)
	}

	compactRes, err := RunCompact(baseCfg)
	if err != nil {
		t.Fatalf("RunCompact(treedb): %v", err)
	}
	if compactRes.Engine != "treedb" {
		t.Fatalf("Engine=%q want treedb", compactRes.Engine)
	}
	if compactRes.ElapsedSec <= 0 {
		t.Fatalf("expected ElapsedSec > 0, got %v", compactRes.ElapsedSec)
	}
	if compactRes.CompactFullyCompacted == nil || compactRes.CompactPolicyFullyCompacted == nil || compactRes.CompactRemainingDebt == nil {
		t.Fatalf("expected TreeDB CompactStorage outcome recorded in CompactResult")
	}
	if compactRes.DirBytesBefore <= 0 || compactRes.DirBytes <= 0 {
		t.Fatalf("expected positive DirBytesBefore (%d) and DirBytes (%d)", compactRes.DirBytesBefore, compactRes.DirBytes)
	}
	if compactRes.BreakdownBefore.TotalBytes != compactRes.DirBytesBefore {
		t.Fatalf("BreakdownBefore.TotalBytes (%d) != DirBytesBefore (%d)", compactRes.BreakdownBefore.TotalBytes, compactRes.DirBytesBefore)
	}
	if compactRes.BreakdownAfter.TotalBytes != compactRes.DirBytes {
		t.Fatalf("BreakdownAfter.TotalBytes (%d) != DirBytes (%d)", compactRes.BreakdownAfter.TotalBytes, compactRes.DirBytes)
	}

	ptCfg := baseCfg
	ptCfg.Mode = "coldpoint"
	ptCfg.PointReads = 40
	ptCfg.VerifyManifest = manifestPath
	ptRes, err := RunColdRead(ptCfg)
	if err != nil {
		t.Fatalf("RunColdRead after RunCompact(treedb): %v", err)
	}
	if ptRes.PointReadsVerified != 40 {
		t.Fatalf("PointReadsVerified=%d want 40", ptRes.PointReadsVerified)
	}
}

func TestRunPprofColdPointAndMutexBlock(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "db")
	profDir := t.TempDir()
	manifestPath := filepath.Join(t.TempDir(), "verify.bin")

	baseCfg := RunConfig{
		Engine:          "treedb",
		WALMode:         "nowal",
		Dir:             dir,
		Keys:            500,
		BatchSize:       100,
		ValueSize:       128,
		Seed:            31,
		FlushThresholdB: 1 << 20,
		LeafCacheEnts:   512,
	}
	if _, err := RunBaseLoad(baseCfg); err != nil {
		t.Fatalf("RunBaseLoad: %v", err)
	}
	owCfg := baseCfg
	owCfg.WOps = 300
	owCfg.ZipfS = 0.99
	owCfg.PointReads = 20
	owCfg.VerifyManifest = manifestPath
	if _, err := RunOverwrite(owCfg); err != nil {
		t.Fatalf("RunOverwrite: %v", err)
	}

	prevMutex := runtime.SetMutexProfileFraction(-1)
	pprofCfg := baseCfg
	pprofCfg.PprofTarget = "coldpoint"
	pprofCfg.ScanCount = 10 // must be zeroed by coldpoint pprof target
	pprofCfg.PointReads = 20
	pprofCfg.VerifyManifest = manifestPath
	pprofCfg.MutexProfile = filepath.Join(profDir, "mutex.pprof")
	pprofCfg.BlockProfile = filepath.Join(profDir, "block.pprof")
	if err := RunPprof(pprofCfg); err != nil {
		t.Fatalf("RunPprof(coldpoint): %v", err)
	}
	if got := runtime.SetMutexProfileFraction(-1); got != prevMutex {
		t.Fatalf("mutex profile fraction not restored: got %d want %d", got, prevMutex)
	}
	for _, p := range []string{pprofCfg.MutexProfile, pprofCfg.BlockProfile} {
		if fi, err := os.Stat(p); err != nil || fi.Size() == 0 {
			t.Fatalf("expected non-empty profile %s: fi=%v err=%v", p, fi, err)
		}
	}
}
