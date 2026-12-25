package main

import (
	"bytes"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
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
			owCfg.FullCompact = tc.engine == "pebble"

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
			if owRes.LogicalBytes != uint64(wOps)*(KeySize+ValueSize) {
				t.Fatalf("unexpected LogicalBytes=%d", owRes.LogicalBytes)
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
