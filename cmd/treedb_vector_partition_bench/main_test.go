package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"treedb.dev/collections"
	"treedb.dev/collections/vectorpartition"
	backenddb "treedb.dev/engine/db"
)

func fixturePath(t *testing.T) string {
	t.Helper()
	return filepath.Join("..", "..", "testdata", "vector_partition_10k")
}

func TestGenerateTruthCacheBoundedRoundTripV1(t *testing.T) {
	dataset, cache := t.TempDir(), t.TempDir()
	if err := run([]string{"generate-fixture", "-out", dataset, "-vectors", "3", "-queries", "2", "-dimensions", "2", "-seed", "7"}, io.Discard); err != nil {
		t.Fatal(err)
	}
	args := []string{"generate-truth-cache", "-dataset", dataset, "-out", cache, "-top-k", "2", "-seed", "7", "-max-vectors", "3", "-max-fixture-bytes", strconv.FormatInt(maxFixtureBytes, 10), "-max-exact-truth-visits", "6"}
	if err := run(append([]string(nil), args[:len(args)-1]...), io.Discard); err == nil {
		t.Fatal("accepted insufficient exact-truth visit cap")
	}
	var out strings.Builder
	if err := run(args, &out); err != nil {
		t.Fatal(err)
	}
	fixture, err := loadFixture(dataset)
	if err != nil {
		t.Fatal(err)
	}
	identity := m8TruthCacheIdentityV1(fixture, 2)
	path := m8TruthCacheArtifactPathV1(cache, identity)
	fields := strings.Fields(out.String())
	if len(fields) < 5 || !strings.Contains(out.String(), "visits=6") {
		t.Fatalf("generator output=%q", out.String())
	}
	digest := strings.TrimPrefix(fields[1], "artifact_sha256=")
	truth, got, err := m8ReadTruthCacheV1(path, fixture, fixture.Queries, 2, uint64(fixture.Vectors), digest)
	if err != nil || got != digest || len(truth) != fixture.Queries {
		t.Fatalf("truth round trip got=%q err=%v rows=%d", got, err, len(truth))
	}
	t.Run("explicit_zero_seed", func(t *testing.T) {
		zeroDataset, zeroCache := t.TempDir(), t.TempDir()
		if err := run([]string{"generate-fixture", "-out", zeroDataset, "-vectors", "3", "-queries", "2", "-dimensions", "2", "-seed", "0"}, io.Discard); err != nil {
			t.Fatal(err)
		}
		zeroArgs := []string{"generate-truth-cache", "-dataset", zeroDataset, "-out", zeroCache, "-top-k", "2", "-seed", "0", "-max-vectors", "3", "-max-fixture-bytes", strconv.FormatInt(maxFixtureBytes, 10), "-max-exact-truth-visits", "6"}
		if err := run(zeroArgs, io.Discard); err != nil {
			t.Fatalf("generate seed-zero truth cache: %v", err)
		}
		withoutSeed := append([]string(nil), zeroArgs[:7]...)
		withoutSeed = append(withoutSeed, zeroArgs[9:]...)
		if err := run(withoutSeed, io.Discard); err == nil {
			t.Fatal("accepted truth-cache generation without explicit seed")
		}
	})
}

func artifactBasenameForFixture(t *testing.T, dataset string, result runResult) string {
	t.Helper()
	fixture, err := loadFixture(dataset)
	if err != nil {
		t.Fatal(err)
	}
	result.Dataset = fixture
	if len(result.Stages) == 0 {
		result.Stages = stageResultsForSet("all")
	}
	return artifactBasename(result)
}

func stageResultsForSet(raw string) []stageResult {
	selected := stageSet(raw)
	stages := make([]stageResult, 0, len(selected))
	for _, name := range knownStages {
		if selected[name] {
			stages = append(stages, stageResult{Name: name})
		}
	}
	return stages
}

func runWithHermeticProvenance(t *testing.T, args []string, stdout io.Writer) error {
	t.Helper()
	t.Setenv("BASE_SHA", strings.Repeat("a", 40))
	t.Setenv("GITHUB_SHA", strings.Repeat("b", 40))
	t.Setenv("GITHUB_EVENT_PATH", "")
	return run(args, stdout)
}

func writeFixtureForTest(t *testing.T, vectors, queries, dims int) string {
	t.Helper()
	m, _, _ := smallFixtureForTest(vectors, queries, dims)
	m.Checksum = fixtureChecksum(vectors, queries, dims, m.Seed)
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "fixture_manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func smallFixtureForTest(vectors, queries, dims int) (fixtureManifest, [][]float64, [][]float64) {
	m := fixtureManifest{
		SchemaVersion: schemaVersion,
		Fixture:       "small",
		Generator:     fixtureGenerator,
		Arithmetic:    fixtureArithmetic,
		Vectors:       vectors,
		Queries:       queries,
		Dimensions:    dims,
		Metric:        "cosine",
		Seed:          1,
		Checksum:      strings.Repeat("0", 64),
	}
	v, q := deterministicFixture(m)
	return m, v, q
}

func TestFixtureArithmeticUsesExplicitFMA(t *testing.T) {
	a := 1 + math.Ldexp(1, -27)
	b := 1 - math.Ldexp(1, -27)
	if got, want := math.FMA(a, b, -1), -math.Ldexp(1, -54); got != want {
		t.Fatalf("%s result=%x want %x", fixtureArithmetic, math.Float64bits(got), math.Float64bits(want))
	}
	if fixtureGenerator != "treedb_vector_partition_fixture_v2" || fixtureArithmetic != "ieee754_binary64_explicit_fma_v1" {
		t.Fatalf("unexpected fixture contract generator=%q arithmetic=%q", fixtureGenerator, fixtureArithmetic)
	}
	m, vectors, queries := smallFixtureForTest(10, 2, 4)
	m.Checksum = fixtureChecksumFromData(vectors, queries)
	if err := validateFixture(m); err != nil {
		t.Fatalf("explicit arithmetic fixture rejected: %v", err)
	}
	m.Arithmetic = "implicit_multiply_add"
	if err := validateFixture(m); err == nil {
		t.Fatal("fixture with unspecified contraction behavior accepted")
	}
}

func TestQualificationFixtureGeneratorsHaveIndependentHeldoutQueriesV1(t *testing.T) {
	for _, generator := range []string{qualificationSyntheticGeneratorV1, qualificationEmbeddingGeneratorV1} {
		m := fixtureManifest{SchemaVersion: schemaVersion, Fixture: "qualification", Generator: generator, Arithmetic: fixtureArithmetic, Vectors: 128, Queries: 64, Dimensions: 32, Metric: "cosine", Seed: 17}
		vectors, queries := fixtureData(m)
		if len(vectors) != m.Vectors || len(queries) != m.Queries || !supportedFixtureGeneratorV1(generator) {
			t.Fatalf("generator=%s generated malformed shape", generator)
		}
		for qi, query := range queries {
			for vi, vector := range vectors {
				if slices.Equal(query, vector) {
					t.Fatalf("generator=%s heldout query %d copied corpus vector %d", generator, qi, vi)
				}
			}
		}
		m.Checksum = fixtureChecksumFromData(vectors, queries)
		if err := validateM3FixtureWithCaps(m, maxVectors, maxFixtureBytes); err != nil {
			t.Fatalf("generator=%s fixture rejected: %v", generator, err)
		}
		vectorsAgain, queriesAgain := fixtureData(m)
		if fixtureChecksumFromData(vectorsAgain, queriesAgain) != m.Checksum {
			t.Fatalf("generator=%s not reproducible", generator)
		}
	}
}

func TestCommittedHighEntropyQualificationIdentityV1(t *testing.T) {
	m, err := loadFixture(filepath.Join("..", "..", "testdata", "vector_partition_qualification_high_entropy_1m"))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateM3FixtureWithCaps(m, maxVectors, maxFixtureBytes); err != nil {
		t.Fatal(err)
	}
	if m.Generator != qualificationSyntheticGeneratorV1 || m.Vectors != 1_000_000 || m.Queries < 1_000 || m.Dimensions != 128 || m.Seed != 4015 {
		t.Fatalf("unexpected qualification identity: %+v", m)
	}
}

func TestCommittedEmbeddingQualificationIdentityV1(t *testing.T) {
	m, err := loadFixture(filepath.Join("..", "..", "testdata", "vector_partition_qualification_embedding_mixture_250k"))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateM3FixtureWithCaps(m, maxVectors, maxFixtureBytes); err != nil {
		t.Fatal(err)
	}
	if m.Generator != qualificationEmbeddingGeneratorV1 || m.Vectors != 250_000 || m.Queries < 1_000 || m.Dimensions != 128 || m.Seed != 4016 {
		t.Fatalf("unexpected qualification identity: %+v", m)
	}
}

func TestCommittedM3QualificationShapesRequireExplicitVisitOverrideV1(t *testing.T) {
	for _, name := range []string{"vector_partition_qualification_high_entropy_1m", "vector_partition_qualification_embedding_mixture_250k"} {
		m, err := loadFixture(filepath.Join("..", "..", "testdata", name))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := validateM3BenchmarkWork(config{partitions: 16, overlaps: []float64{0}, topK: 10, partition: vectorpartition.Config{Degree: 16}}, m, maxBenchmarkWorkUnits); err == nil {
			t.Fatalf("%s accepted without explicit M3 visit override", name)
		}
		if _, err := validateM3BenchmarkWork(config{partitions: 16, overlaps: []float64{0}, topK: 10, partition: vectorpartition.Config{Degree: 16}}, m, 3_113_430_000); err != nil {
			t.Fatalf("%s explicit M3 visit override: %v", name, err)
		}
	}
}

func TestPartitionTruthOracleForArtifactV1(t *testing.T) {
	vectors := [][]float64{{1, 0}, {.99, .01}, {0, 1}, {-.9, .1}}
	graph := [][]int{{1, 2}, {0}, {0, 3}, {2}}
	oracle, err := partitionTruthOracleForArtifactV1(vectors, [][]float64{{1, 0}}, []int{0, 0, 1, 1}, graph, 2, 3)
	if err != nil {
		t.Fatal(err)
	}
	if oracle.ProbeBudget != 1 || oracle.BestProbeCoverageAtK != 2.0/3.0 || oracle.TruthPrimaryHomePairColocate != 1.0/3.0 || len(oracle.Probes) != 2 || oracle.Probes[0].BestPrimaryHomeCoverageAtK != 2.0/3.0 || oracle.Graph.DirectedEdges != 6 || oracle.Graph.DirectedCutEdges != 2 || oracle.Graph.SymmetricEdges != 3 || oracle.Graph.SymmetricCutEdges != 1 || oracle.Graph.ApproximateGraphTruthNeighborEdges != 2 || oracle.Graph.RetainedApproximateGraphTruthNeighborEdges != 1 || !slices.Equal(oracle.Graph.PartitionLoads, []int{2, 2}) {
		t.Fatalf("oracle=%+v", oracle)
	}
	wide, err := partitionTruthOracleForArtifactV1(vectors, [][]float64{{1, 0}}, []int{0, 0, 1, 1}, graph, 12, 3)
	if err != nil {
		t.Fatal(err)
	}
	if wide.ProbeBudget != 3 || len(wide.Probes) != 6 || wide.Probes[2].ProbeBudget != 3 || wide.BestProbeCoverageAtK != 1 {
		t.Fatalf("derived quarter probe oracle=%+v", wide)
	}
	if _, err := partitionTruthOracleForArtifactV1(vectors, [][]float64{{1, 0}}, []int{0, 0, 1, 1}, graph, 2, len(vectors)+1); err == nil {
		t.Fatal("truth oracle accepted top-k above corpus size")
	}
	if _, err := partitionTruthOracleForArtifactV1(vectors, [][]float64{{1, 0}}, []int{0, 0, 1, 1}, [][]int{{2, 1}, {0}, {0, 3}, {2}}, 2, 3); err == nil || !strings.Contains(err.Error(), "invalid approximate graph edge") {
		t.Fatalf("truth oracle accepted unsorted graph adjacency: %v", err)
	}
}

func TestDuplicateAwareGraphBeatsStableHashTruthCoverageAtQuarterProbeBudget(t *testing.T) {
	const (
		partitions = 16
		classSize  = 16
		topK       = 10
	)
	vectors := make([][]float64, partitions*classSize)
	input := make([]vectorpartition.Vector, len(vectors))
	queries := make([][]float64, partitions)
	candidateID := 0
	for class := 0; class < partitions; class++ {
		values := make([]float64, partitions)
		values[class] = 1
		queries[class] = values
		for targetHashPartition := 0; targetHashPartition < classSize; targetHashPartition++ {
			ordinal := class*classSize + targetHashPartition
			var id string
			for {
				id = fmt.Sprintf("doc-%06d", candidateID)
				candidateID++
				sum := sha256.Sum256([]byte(id))
				if int(binary.BigEndian.Uint64(sum[:8])%uint64(partitions)) == targetHashPartition {
					break
				}
			}
			vectors[ordinal] = values
			input[ordinal] = vectorpartition.Vector{ID: id, Values: values}
		}
	}
	cfg := vectorpartition.DefaultConfig()
	cfg.Partitions, cfg.Repetitions, cfg.Pivots = partitions, 1, 4
	cfg.MaxLeafBucket, cfg.Degree = 8, 4
	cfg.MaxVectors, cfg.MaxEdges = len(vectors), len(vectors)*cfg.Degree
	graph, err := vectorpartition.Build(input, cfg)
	if err != nil {
		t.Fatal(err)
	}
	hash, err := vectorpartition.BuildStableIDHashBaseline(graph)
	if err != nil {
		t.Fatal(err)
	}
	graphOracle, err := partitionTruthOracleForArtifactV1(vectors, queries, graph.Assignment, graph.Graph.Neighbors, partitions, topK)
	if err != nil {
		t.Fatal(err)
	}
	hashOracle, err := partitionTruthOracleForArtifactV1(vectors, queries, hash.Assignment, hash.Graph.Neighbors, partitions, topK)
	if err != nil {
		t.Fatal(err)
	}
	if graphOracle.ProbeBudget != 4 || graphOracle.BestProbeCoverageAtK < .90 || graphOracle.BestProbeCoverageAtK <= hashOracle.BestProbeCoverageAtK+.20 {
		t.Fatalf("quarter-probe coverage graph=%+v stable_hash=%+v", graphOracle, hashOracle)
	}
}

func TestGenerateFixtureWritesValidatedDeterministicManifestV1(t *testing.T) {
	out := filepath.Join(t.TempDir(), "fixture")
	var stdout bytes.Buffer
	if err := run([]string{
		"generate-fixture",
		"-out", out,
		"-vectors", "32",
		"-queries", "2",
		"-dimensions", "8",
		"-seed", "7",
	}, &stdout); err != nil {
		t.Fatal(err)
	}
	manifest, err := loadFixture(out)
	if err != nil {
		t.Fatal(err)
	}
	if manifest.Vectors != 32 || manifest.Queries != 2 || manifest.Dimensions != 8 || manifest.Seed != 7 {
		t.Fatalf("manifest=%+v", manifest)
	}
	vectors, queries := deterministicFixture(manifest)
	if got := fixtureChecksumFromData(vectors, queries); got != manifest.Checksum {
		t.Fatalf("checksum=%s want %s", manifest.Checksum, got)
	}
	if err := validateM3FixtureWithCaps(manifest, maxVectors, maxFixtureBytes); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(stdout.String(), filepath.Join(out, "fixture_manifest.json")) {
		t.Fatalf("stdout=%q", stdout.String())
	}
	if err := run([]string{"generate-fixture", "-out", out, "-vectors", "32"}, io.Discard); err == nil {
		t.Fatal("fixture generator overwrote an existing manifest")
	}
}

func TestGenerateFixtureRejectsChecksumWorkBeforeWritingV1(t *testing.T) {
	out := filepath.Join(t.TempDir(), "refused")
	err := run([]string{"generate-fixture", "-out", out, "-vectors", "32", "-queries", "2", "-dimensions", "8", "-max-checksum-visits", "1"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "checksum exact work") {
		t.Fatalf("generation cap err=%v", err)
	}
	if _, statErr := os.Stat(out); !os.IsNotExist(statErr) {
		t.Fatalf("refused generation created output: %v", statErr)
	}
}

func TestM3FixtureAllowsMillionVectorsPlusBoundedQueriesV1(t *testing.T) {
	manifest := fixtureManifest{
		SchemaVersion: schemaVersion,
		Fixture:       "million",
		Generator:     fixtureGenerator,
		Arithmetic:    fixtureArithmetic,
		Vectors:       1_000_000,
		Queries:       1,
		Dimensions:    16,
		Metric:        "cosine",
		Seed:          1,
		Checksum:      strings.Repeat("0", 64),
	}
	if err := validateM3FixtureWithCaps(manifest, maxVectors, maxFixtureBytes); err != nil {
		t.Fatalf("declared 1M M3 fixture rejected: %v", err)
	}
	if err := validateFixtureWithCaps(manifest, maxVectors, maxFixtureBytes); err == nil {
		t.Fatal("simulation combined-count cap unexpectedly accepted 1M plus a query")
	}
}

func TestM3SourceLoadRowCapRetainsLargeBatchesV1(t *testing.T) {
	// Small documents still need only 123 publications; high-dimensional
	// JSON may reach the byte cap first and correctly require more batches.
	const acceptanceRows = 1_000_000
	publications := (acceptanceRows + vectorPartitionInsertBatchRows - 1) / vectorPartitionInsertBatchRows
	if publications != 123 {
		t.Fatalf("1M-row M3 source publications=%d want 123", publications)
	}
}

func TestPartitionStageWritesValidatedDeterministicArtifact(t *testing.T) {
	dataset := writeFixtureForTest(t, 16, 2, 4)
	args := []string{"-dataset", dataset, "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-stage", "partition", "-partition-repetitions", "1", "-partition-pivots", "2", "-partition-max-leaf-bucket", "4", "-partition-degree", "2"}
	var first bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &first); err != nil {
		t.Fatal(err)
	}
	var report partitionRun
	if err := json.Unmarshal(first.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.ResultKind != "offline_partition_builder" || report.Metrics.MaxPartitionSize > report.Metrics.Cap || report.ArtifactBytes <= 0 || report.ReportBytes <= 0 || report.FinalBytes != report.ArtifactBytes+report.ReportBytes {
		t.Fatalf("report=%+v", report)
	}
	raw, err := os.ReadFile(report.ArtifactPath)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := vectorpartition.DecodeArtifact(raw, len(raw))
	if err != nil || artifact.Source != report.Source || artifact.Metrics != report.Metrics {
		t.Fatalf("artifact does not match compact report: artifact=%+v err=%v", artifact, err)
	}
	if bytes.Contains(first.Bytes(), []byte("\"assignment\"")) || bytes.Contains(first.Bytes(), []byte("\"neighbors\"")) {
		t.Fatalf("stdout contains duplicate artifact payload: %s", first.Bytes())
	}
	if _, err := os.Stat(report.ArtifactPath); err != nil {
		t.Fatal(err)
	}
	var second bytes.Buffer
	args[3] = t.TempDir()
	if err := runWithHermeticProvenance(t, args, &second); err != nil {
		t.Fatal(err)
	}
	var again partitionRun
	if err := json.Unmarshal(second.Bytes(), &again); err != nil {
		t.Fatal(err)
	}
	if report.ArtifactSHA256 != again.ArtifactSHA256 {
		t.Fatalf("digest changed: %s %s", report.ArtifactSHA256, again.ArtifactSHA256)
	}
}

func TestRouterStageUsesPersistedExactAndNativeHNSWPaths(t *testing.T) {
	if !collections.VectorPartitionNamespacePersistenceSupportedV1() {
		t.Skip("durable M1 lifecycle publication is unsupported; router codec and model coverage remain platform-neutral")
	}
	dataset := writeFixtureForTest(t, 32, 4, 8)
	if err := runWithHermeticProvenance(t, []string{
		"-dataset", dataset,
		"-out", t.TempDir(),
		"-partitions", "4",
		"-probes", "2",
		"-stage", "router",
		"-router-global-budget", "12",
		"-router-leaf-size", "1",
		"-router-max-bytes", "1",
	}, io.Discard); err == nil || !strings.Contains(err.Error(), "estimated bytes") {
		t.Fatalf("persisted router byte cap error=%v", err)
	}
	out := t.TempDir()
	var stdout bytes.Buffer
	args := []string{
		"-dataset", dataset,
		"-out", out,
		"-partitions", "4",
		"-probes", "2",
		"-stage", "router",
		"-router-global-budget", "12",
		"-router-leaf-size", "1",
		"-router-score-budget", "128",
	}
	if err := runWithHermeticProvenance(t, args, &stdout); err != nil {
		t.Fatal(err)
	}
	var result runResult
	if err := json.Unmarshal(stdout.Bytes(), &result); err != nil {
		t.Fatal(err)
	}
	if err := validateResult(result); err != nil {
		t.Fatal(err)
	}
	if result.ResultKind != "router_local_path_evidence" ||
		result.ProductionEvidence ||
		result.Metrics.MeasurementStatus != "router_local_production_path_no_raft" ||
		result.Metrics.SourceHNSWDegree != partitionHNSWDegree ||
		result.Metrics.RepresentativeCount != 12 ||
		result.Metrics.MinRepresentatives != 3 ||
		result.Metrics.MaxRepresentatives != 3 ||
		result.Metrics.RouterBytes <= 0 ||
		result.Metrics.MappedBytes+result.Metrics.HeapCopyBytes <= 0 {
		t.Fatalf("router result=%+v", result)
	}
	var exact, approximate stageResult
	for _, stage := range result.Stages {
		switch stage.Name {
		case "exact_representative_routing":
			exact = stage
		case "approximate_representative_routing":
			approximate = stage
		}
	}
	if exact.Searches != 4 || approximate.Searches != 4 ||
		exact.CandidateBudget != 12 || approximate.CandidateBudget != 128 ||
		exact.Candidates != 48 || approximate.Candidates != 48 ||
		exact.RecallAtK != approximate.RecallAtK ||
		!result.Metrics.CoarseningMeasured ||
		!result.Metrics.ApproximateMeasured ||
		!result.Metrics.HNSWLossMeasured ||
		result.Metrics.HNSWRecallLoss != 0 ||
		exact.P50Nanos == 0 || approximate.P50Nanos == 0 ||
		exact.AllocsPerOp == 0 || approximate.AllocsPerOp == 0 {
		t.Fatalf("exact=%+v approximate=%+v metrics=%+v", exact, approximate, result.Metrics)
	}
	var exactOnlyOut bytes.Buffer
	exactOnlyArgs := append(append([]string(nil), args...), "-stages", "exact_representative_routing")
	exactOnlyArgs[3] = t.TempDir()
	if err := runWithHermeticProvenance(t, exactOnlyArgs, &exactOnlyOut); err != nil {
		t.Fatal(err)
	}
	var exactOnly runResult
	if err := json.Unmarshal(exactOnlyOut.Bytes(), &exactOnly); err != nil {
		t.Fatal(err)
	}
	if !exactOnly.Metrics.CoarseningMeasured ||
		exactOnly.Metrics.ApproximateMeasured ||
		exactOnly.Metrics.HNSWLossMeasured ||
		exactOnly.Metrics.ApproximateRouterRecall != 0 ||
		exactOnly.Metrics.HNSWRecallLoss != 0 {
		t.Fatalf("exact-only metrics=%+v", exactOnly.Metrics)
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 {
		t.Fatalf("router artifacts=%d want 2", len(entries))
	}
	var markdownPath string
	for _, entry := range entries {
		if strings.HasSuffix(entry.Name(), ".md") {
			markdownPath = filepath.Join(out, entry.Name())
		}
	}
	markdown, err := os.ReadFile(markdownPath)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(markdown, []byte("M4 local router evidence")) ||
		!bytes.Contains(markdown, []byte("not production Raft or M8 acceptance evidence")) {
		t.Fatalf("router Markdown has incorrect evidence boundary:\n%s", markdown)
	}
}

func TestRouterStageFailsBeforePartialEvidenceWithoutNamespacePersistence(t *testing.T) {
	out := filepath.Join(t.TempDir(), "evidence")
	args := []string{
		"-dataset", "must-not-be-read",
		"-out", out,
		"-partitions", "4",
		"-probes", "1",
		"-stage", "router",
	}
	var stdout bytes.Buffer
	err := runWithRuntimeCapabilities(args, &stdout, benchmarkRuntimeCapabilities{})
	if !errors.Is(err, collections.ErrVectorPartitionNamespacePersistenceUnsupportedV1) {
		t.Fatalf("unsupported M4 router stage err=%v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("unsupported M4 router stage emitted stdout: %q", stdout.String())
	}
	if _, statErr := os.Stat(out); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("unsupported M4 router stage created partial evidence directory: %v", statErr)
	}
}

func TestM3OverlapPartitionIndexBuildsReopensAndSearchesNativePacks(t *testing.T) {
	if !collections.VectorPartitionNamespacePersistenceSupportedV1() {
		t.Skip("durable M1 lifecycle publication is unsupported; native pack codec coverage remains platform-neutral in TreeDB/collections")
	}
	dataset := writeFixtureForTest(t, 64, 8, 8)
	out := t.TempDir()
	t.Cleanup(func() {
		if !t.Failed() {
			return
		}
		matches, err := filepath.Glob(filepath.Join(out, "vector_partition_m3_*.json"))
		if err != nil {
			t.Logf("locate M3 failure report: %v", err)
			return
		}
		for _, path := range matches {
			raw, err := os.ReadFile(path)
			t.Logf("M3 failure report %s (read error=%v):\n%s", path, err, raw)
		}
	})

	args := []string{
		"-dataset", dataset,
		"-out", out,
		"-partitions", "4",
		"-probes", "1",
		"-overlap", "0,0.20",
		"-top-k", "4",
		"-stage", "overlap,partition_index",
		"-partition-repetitions", "1",
		"-partition-pivots", "2",
		"-partition-max-leaf-bucket", "8",
		"-partition-degree", "4",
		"-partition-hnsw-m", "32",
		"-partition-hnsw-ef-construction", "256",
		"-router-max-scalar-work", "50000000000",
		"-shard-plan", "byte_bounded",
		"-shard-plan-target-hot-bytes", strconv.FormatUint(uint64(vectorpartition.PackFixedOverheadBytesV1+8*(alignedRowBytesForTest(8)+vectorpartition.GraphIdentityOverheadPerRowV1)), 10),
	}
	var stdout bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &stdout); err != nil {
		t.Fatal(err)
	}
	var report m3PartitionIndexReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.ResultKind != "m3_native_partition_hnsw_evidence" || report.LogicalDomains != 4 || report.Partitions != 12 || len(report.Rows) != 2 || !strings.HasPrefix(report.ReplicationGate, "passed:") {
		t.Fatalf("report=%+v", report)
	}

	// Force the historical arithmetic fingerprint against an otherwise valid
	// report, preserving the unchanged physical-footprint gate.
	t.Run("forced physical footprint failure", func(t *testing.T) {
		candidate := report
		candidate.Rows = append([]m3PartitionIndexRow(nil), report.Rows...)
		candidate.Rows[1].FinalDerivedPhysicalBytes = 52444 + 4199424
		candidate.Rows[0].FinalDerivedPhysicalBytes = 48568
		candidate.Rows[1].PeakDerivedTemporaryBytes = candidate.Rows[1].FinalDerivedPhysicalBytes
		candidate.ReplicationGate = m3ReplicationGate(candidate.Rows)
		if err := validateM3PartitionIndexReport(candidate); err == nil || err.Error() != "failed: 87.544638x exceeds 1.35x" {
			t.Fatalf("forced footprint failure=%v", err)
		}
		t.Run("report write failure retains original gate and diagnostics", func(t *testing.T) {
			retained := t.TempDir()
			t.Setenv(m3DiagnosticsDirEnv, retained)
			const diagnosticFailure = "injected boundary diagnostic failure"
			candidate.Rows[1].FinalFootprintDiagnostic.Error = diagnosticFailure
			raw, err := json.MarshalIndent(candidate, "", "  ")
			if err != nil {
				t.Fatal(err)
			}
			// A directory at the report filename deterministically rejects WriteFile
			// even when the test process can bypass ordinary permission bits.
			blockedReport := t.TempDir()
			err = m3WriteAndRetainPartitionIndexReport(blockedReport, candidate, raw)
			var writeError *os.PathError
			if !errors.As(err, &writeError) || writeError.Op != "open" || writeError.Path != blockedReport ||
				!strings.Contains(err.Error(), "failed: 87.544638x exceeds 1.35x") || !strings.Contains(err.Error(), diagnosticFailure) {
				t.Fatalf("lost report write/gate/diagnostic error: %v", err)
			}
			files, err := filepath.Glob(filepath.Join(retained, "m3-report-*.json"))
			if err != nil || len(files) != 1 {
				t.Fatalf("retained reports=%v error=%v", files, err)
			}
			stored, err := os.ReadFile(files[0])
			if err != nil || !bytes.Equal(stored, append(raw, '\n')) {
				t.Fatalf("lost complete report: error=%v bytes=%s", err, stored)
			}
		})
	})
	for name, mutate := range map[string]func(*m3PartitionIndexRow){
		"negative":       func(row *m3PartitionIndexRow) { row.PartitionLoads[0] = -1 },
		"over capacity":  func(row *m3PartitionIndexRow) { row.PartitionLoads[0] = row.Capacity + 1 },
		"total mismatch": func(row *m3PartitionIndexRow) { row.PartitionLoads[0]-- },
	} {
		t.Run("invalid loads "+name, func(t *testing.T) {
			candidate := report
			candidate.Rows = append([]m3PartitionIndexRow(nil), report.Rows...)
			candidate.Rows[0].PartitionLoads = append([]int(nil), report.Rows[0].PartitionLoads...)
			mutate(&candidate.Rows[0])
			if err := validateM3PartitionIndexReport(candidate); err == nil {
				t.Fatalf("accepted malformed loads %v", candidate.Rows[0].PartitionLoads)
			}
		})
	}
	for _, row := range report.Rows {
		if row.SourceFootprintDiagnostic.TotalBytes != row.SourcePhysicalBytes || row.FinalFootprintDiagnostic.TotalBytes != row.SourcePhysicalBytes+row.FinalDerivedPhysicalBytes || len(row.SourceFootprintDiagnostic.Files) == 0 || len(row.FinalFootprintDiagnostic.WAL.Segments) == 0 {
			t.Fatalf("missing boundary inventories: %+v", row)
		}

		wantUnused := row.DomainCapacity*report.LogicalDomains - int(row.SourceRows) - row.OverlapRealized
		if row.DomainCapacity != 19 || row.Capacity != 7 || row.OverlapUnusedCapacity != wantUnused ||
			row.SourcePhysicalBytes <= 0 || row.PeakDerivedTemporaryBytes < row.FinalDerivedPhysicalBytes || row.FinalDerivedPhysicalBytes < int64(row.PackBytes) || row.PackBytes == 0 || row.PartitionHNSWM != partitionLocalHNSWDefaultM || row.LocalSearches != row.Queries*report.LogicalDomains || row.SearchRoute != collections.VectorPartitionSearchRouteHNSWSearchPackV1 || row.MissingAssets != 0 || row.CorruptAssets != 0 || row.StaleAssets != 0 || row.ExactLocalRecallAtK <= 0 || row.EdgesPerOp <= 0 || len(row.OverlapReplicas) != row.OverlapRealized || len(row.OverlapDestinationDiversity) != report.LogicalDomains {
			t.Fatalf("M3 row=%+v", row)
		}
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 3 {
		t.Fatalf("M3 artifacts=%d want M2 artifact, M2 report, M3 report", len(entries))
	}
}

func TestM3ConfiguredPartitionLocalHNSWBuildsCanonicalPacks(t *testing.T) {
	if !collections.VectorPartitionNamespacePersistenceSupportedV1() {
		t.Skip("durable M1 lifecycle publication is unsupported; native pack codec coverage remains platform-neutral in TreeDB/collections")
	}
	var defaultDigest string
	for _, epoch := range []uint64{0, 1} {
		t.Run(fmt.Sprintf("epoch-%d", epoch), func(t *testing.T) {
			dataset := writeFixtureForTest(t, 64, 8, 8)
			persist := filepath.Join(t.TempDir(), "canonical")
			args := []string{
				"-dataset", dataset,
				"-out", t.TempDir(),
				"-m3-persist-db", persist,
				"-partitions", "16",
				"-probes", "1",
				"-overlap", "0",
				"-top-k", "4",
				"-stage", "overlap,partition_index",
				"-partition-repetitions", "1",
				"-partition-pivots", "2",
				"-partition-max-leaf-bucket", "8",
				"-partition-degree", "4",
				"-router-max-scalar-work", "50000000000",
			}
			if epoch != 0 {
				args = append(args, "-m3-index-epoch", strconv.FormatUint(epoch, 10))
			}
			var output bytes.Buffer
			if err := runWithHermeticProvenance(t, args, &output); err != nil {
				t.Fatal(err)
			}
			db, err := backenddb.Open(backenddb.Options{Dir: persist, DisableBackgroundPrune: true})
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			col, err := collections.NewCollectionManager(db).OpenCollection(m3BenchmarkCollection)
			if err != nil {
				t.Fatal(err)
			}
			meta := col.Meta()
			if len(meta.VectorIndexes) != 1 || meta.VectorIndexes[0].M != partitionHNSWDegree || meta.VectorIndexes[0].EfConstruction != partitionHNSWDefaultEfC {
				t.Fatalf("source index definition=%+v", meta.VectorIndexes)
			}
			if meta.VectorIndexes[0].SchemaGeneration != epoch {
				t.Fatalf("source index epoch=%d want %d", meta.VectorIndexes[0].SchemaGeneration, epoch)
			}
			digest := collections.VectorIndexDefinitionDigestV1(meta.VectorIndexes[0])
			if epoch == 0 {
				defaultDigest = digest
			} else if digest == defaultDigest {
				t.Fatal("epoch one retained the historical definition digest")
			}
			descriptor, err := m3ReadVariantDescriptorV1(persist)
			if err != nil || descriptor.PartitionHNSWM != 32 || m3DescriptorPartitionHNSWEfCV1(descriptor) != 256 {
				t.Fatalf("canonical descriptor=%+v err=%v", descriptor, err)
			}
			router, _, err := col.OpenVectorPartitionRouterV1(partitionHNSWIndex)
			if err != nil {
				t.Fatal(err)
			}
			manifest := router.Status().Manifest
			if err := router.Close(); err != nil {
				t.Fatal(err)
			}
			var report m3PartitionIndexReport
			if err := json.Unmarshal(output.Bytes(), &report); err != nil {
				t.Fatal(err)
			}
			if descriptor.IndexDefinitionDigest != digest || manifest.IndexDefinitionDigest != digest ||
				len(report.Rows) != 1 || report.Rows[0].IndexEpoch != epoch || report.Rows[0].IndexDefinitionDigest != digest {
				t.Fatalf("epoch/digest binding: descriptor=%s manifest=%s report=%+v want %d/%s", descriptor.IndexDefinitionDigest, manifest.IndexDefinitionDigest, report.Rows, epoch, digest)
			}
			candidate := report
			candidate.Rows = []m3PartitionIndexRow{report.Rows[0], report.Rows[0]}
			if err := validateM3PartitionIndexReport(candidate); err != nil {
				t.Fatalf("consistent multirow index binding rejected: %v", err)
			}
			otherDigest := fmt.Sprintf("%x", sha256.Sum256([]byte("another index definition")))
			for name, mutate := range map[string]func(*m3PartitionIndexRow){
				"empty digest":     func(row *m3PartitionIndexRow) { row.IndexDefinitionDigest = "" },
				"short digest":     func(row *m3PartitionIndexRow) { row.IndexDefinitionDigest = "abcd" },
				"nonhex digest":    func(row *m3PartitionIndexRow) { row.IndexDefinitionDigest = strings.Repeat("z", 64) },
				"different digest": func(row *m3PartitionIndexRow) { row.IndexDefinitionDigest = otherDigest },
				"different epoch":  func(row *m3PartitionIndexRow) { row.IndexEpoch++ },
			} {
				candidate := report
				candidate.Rows = []m3PartitionIndexRow{report.Rows[0], report.Rows[0]}
				mutate(&candidate.Rows[1])
				if err := validateM3PartitionIndexReport(candidate); err == nil {
					t.Fatalf("accepted %s in epoch/digest report binding", name)
				}
			}
			for _, asset := range manifest.Assets {
				if asset.GraphVariant != string(collections.VectorPartitionLocalGraphVariantConnectivityPreservingVamanaR64L256Alpha1_2V1) {
					t.Fatalf("partition %d graph variant=%q", asset.PartitionID, asset.GraphVariant)
				}
				searcher, err := col.OpenVectorPartitionLocalSearcherForGenerationV1(partitionHNSWIndex, manifest.Generation, asset.PartitionID)
				if err != nil {
					t.Fatalf("production-open canonical pack partition %d: %v", asset.PartitionID, err)
				}
				if err := searcher.Close(); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
}

func TestM3IndexEpochConfigV1(t *testing.T) {
	args := []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-stage", "overlap,partition_index"}
	for _, epoch := range []uint64{0, 1, math.MaxUint64} {
		cfg, err := parseConfig(append(slices.Clone(args), "-m3-index-epoch", strconv.FormatUint(epoch, 10)))
		if err != nil || cfg.m3IndexEpoch != epoch {
			t.Fatalf("epoch %d config=%+v err=%v", epoch, cfg, err)
		}
	}
	if cfg, err := parseConfig(args); err != nil || cfg.m3IndexEpoch != 0 {
		t.Fatalf("historical default epoch=%d err=%v", cfg.m3IndexEpoch, err)
	}
	for _, invalid := range [][]string{
		{"-m3-index-epoch", "-1"},
		{"-m3-index-epoch", "18446744073709551616"},
		{"-m3-index-epoch", "1", "-stage", "simulation"},
	} {
		if _, err := parseConfig(append(slices.Clone(args), invalid...)); err == nil {
			t.Fatalf("invalid M3 epoch arguments accepted: %v", invalid)
		}
	}
}

func TestM3FinalOfflineGraphBuildsRetainedControlPacks(t *testing.T) {
	if !collections.VectorPartitionNamespacePersistenceSupportedV1() {
		t.Skip("durable M1 lifecycle publication is unsupported; native pack codec coverage remains platform-neutral in TreeDB/collections")
	}
	persist := filepath.Join(t.TempDir(), "offline-control")
	fixtureDir := writeFixtureForTest(t, 64, 8, 8)
	args := []string{
		"-dataset", fixtureDir, "-out", t.TempDir(), "-m3-persist-db", persist,
		"-partitions", "4", "-probes", "1", "-overlap", "0", "-top-k", "4", "-stage", "overlap,partition_index",
		"-partition-repetitions", "1", "-partition-pivots", "2", "-partition-max-leaf-bucket", "8", "-partition-degree", "4",
		"-partition-hnsw-m", "16", "-partition-hnsw-ef-construction", "128", "-m3-final-offline-graph",
		"-router-max-scalar-work", "50000000000",
		"-shard-plan", "byte_bounded",
		"-shard-plan-target-hot-bytes", strconv.FormatUint(uint64(vectorpartition.PackFixedOverheadBytesV1+8*(alignedRowBytesForTest(8)+vectorpartition.GraphIdentityOverheadPerRowV1)), 10),
	}
	var stdout bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &stdout); err != nil {
		t.Fatal(err)
	}
	var report m3PartitionIndexReport
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	descriptor, err := m3ReadVariantDescriptorV1(persist)
	if err != nil || !report.OfflineGraphControl || report.LogicalDomains != 4 || report.Partitions <= report.LogicalDomains || len(report.Rows) != 1 || report.Rows[0].StaleAssets != uint64(report.Partitions) || descriptor.ShardPlan.PacksPerDomain <= 1 || descriptor.PartitionHNSWM != 16 || m3DescriptorPartitionHNSWEfCV1(descriptor) != 128 {
		t.Fatalf("offline report=%+v descriptor=%+v err=%v", report, descriptor, err)
	}
}

func TestM3PartitionIndexFailsBeforePartialEvidenceWithoutNamespacePersistence(t *testing.T) {
	out := filepath.Join(t.TempDir(), "evidence")
	args := []string{
		"-dataset", "must-not-be-read",
		"-out", out,
		"-partitions", "4",
		"-probes", "1",
		"-overlap", "0,0.20",
		"-top-k", "4",
		"-stage", "overlap,partition_index",
	}
	var stdout bytes.Buffer
	err := runWithRuntimeCapabilities(args, &stdout, benchmarkRuntimeCapabilities{})
	if !errors.Is(err, collections.ErrVectorPartitionNamespacePersistenceUnsupportedV1) {
		t.Fatalf("unsupported M3 stage err=%v", err)
	}
	if stdout.Len() != 0 {
		t.Fatalf("unsupported M3 stage emitted stdout: %q", stdout.String())
	}
	if _, statErr := os.Stat(out); !errors.Is(statErr, os.ErrNotExist) {
		t.Fatalf("unsupported M3 stage created partial evidence directory: %v", statErr)
	}
}

func TestM3PartitionAssetFileIDBounds(t *testing.T) {
	if got, err := m3PartitionAssetFileID(1); err != nil || got != 40_001 {
		t.Fatalf("first M3 file ID=%d err=%v", got, err)
	}
	maxGeneration := uint64(^uint32(0)) - m3PartitionAssetFileIDBase
	if got, err := m3PartitionAssetFileID(maxGeneration); err != nil || got != ^uint32(0) {
		t.Fatalf("last M3 file ID=%d err=%v", got, err)
	}
	if _, err := m3PartitionAssetFileID(0); err == nil {
		t.Fatal("zero generation accepted")
	}
	if _, err := m3PartitionAssetFileID(maxGeneration + 1); err == nil {
		t.Fatal("overflowing generation accepted")
	}
}

func TestM3RouterAssetFileIDBounds(t *testing.T) {
	if got, err := m3RouterAssetFileID(1); err != nil || got != 50_001 {
		t.Fatalf("first M3 router file ID=%d err=%v", got, err)
	}
	maxGeneration := uint64(^uint32(0)) - m3RouterAssetFileIDBase
	if got, err := m3RouterAssetFileID(maxGeneration); err != nil || got != ^uint32(0) {
		t.Fatalf("last M3 router file ID=%d err=%v", got, err)
	}
	if _, err := m3RouterAssetFileID(0); err == nil {
		t.Fatal("zero router generation accepted")
	}
	if _, err := m3RouterAssetFileID(maxGeneration + 1); err == nil {
		t.Fatal("overflowing router generation accepted")
	}
}

func TestM3RouterPartitionsBindArtifactToNativeOrdinalsV1(t *testing.T) {
	artifact := vectorpartition.Artifact{
		Config:     vectorpartition.Config{Partitions: 2},
		Assignment: []int{1, 0, 1},
	}
	overlap := vectorpartition.OverlapResult{Memberships: []vectorpartition.Membership{
		{VectorOrdinal: 0, Partition: 1, Home: true}, {VectorOrdinal: 1, Partition: 0, Home: true}, {VectorOrdinal: 1, Partition: 1}, {VectorOrdinal: 2, Partition: 1, Home: true},
	}}
	partitions, err := m3RouterPartitions(
		vectorpartition.ShardPlanV1{},
		artifact,
		overlap,
		[]int{2, 0, 1},
		[][]float64{{1, 2}, {3, 4}, {5, 6}},
	)
	if err != nil {
		t.Fatal(err)
	}
	if len(partitions) != 2 || partitions[0].PartitionID != 0 || partitions[1].PartitionID != 1 ||
		len(partitions[0].Vectors) != 1 || len(partitions[1].Vectors) != 3 {
		t.Fatalf("router partitions=%+v", partitions)
	}
	if got := partitions[0].Vectors[0]; got.Ordinal != 0 || len(got.Values) != 2 || got.Values[0] != 3 || got.Values[1] != 4 {
		t.Fatalf("partition 0 vector=%+v", got)
	}
	if got := partitions[1].Vectors[0]; got.Ordinal != 2 || got.Values[0] != 1 || got.Values[1] != 2 {
		t.Fatalf("partition 1 first vector=%+v", got)
	}
	if got := partitions[1].Vectors[1]; got.Ordinal != 0 || got.Values[0] != 3 || got.Values[1] != 4 || got.MembershipKind != string(collections.VectorPartitionMembershipOverlapV1) {
		t.Fatalf("partition 1 overlap vector=%+v", got)
	}
	if got := partitions[1].Vectors[2]; got.Ordinal != 1 || got.Values[0] != 5 || got.Values[1] != 6 {
		t.Fatalf("partition 1 third vector=%+v", got)
	}
}

func TestM3PartitionIndexPersistentDirectoryIsExplicitAndEmptyV1(t *testing.T) {
	root := t.TempDir()
	persist := filepath.Join(root, "persistent")
	got, cleanup, err := m3PartitionIndexDirectory(persist)
	if err != nil {
		t.Fatal(err)
	}
	if cleanup || got != persist {
		t.Fatalf("persistent directory=%q cleanup=%t", got, cleanup)
	}
	if err := os.WriteFile(filepath.Join(persist, "occupied"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, _, err := m3PartitionIndexDirectory(persist); err == nil {
		t.Fatal("non-empty persistent directory accepted")
	}
	if _, err := parseConfig([]string{
		"-dataset", fixturePath(t),
		"-out", t.TempDir(),
		"-partitions", "4",
		"-probes", "1",
		"-overlap", "0,0.2",
		"-stage", "overlap,partition_index",
		"-m3-persist-db", filepath.Join(root, "invalid-multiple"),
	}); err == nil {
		t.Fatal("persistent M3 DB accepted multiple overlap rows")
	}
}

func TestOpenM3PartitionSearchersClosesPartialSuccess(t *testing.T) {
	openFailure := errors.New("injected partition open failure")
	var first *collections.VectorPartitionLocalSearcherV1
	searchers, err := openM3PartitionSearchers(2, func(partition uint32) (*collections.VectorPartitionLocalSearcherV1, error) {
		if partition == 1 {
			return nil, openFailure
		}
		searcher, openErr := collections.OpenVectorPartitionLocalSearcherV1(collections.VectorPartitionSearchAssetV1{
			ManifestChecksum: strings.Repeat("c", 64),
			Generation:       1,
			PartitionID:      partition,
			Dimensions:       1,
			IDs:              []string{"row-0"},
			Vectors:          [][]float32{{1}},
			Kinds:            []collections.VectorPartitionMembershipKindV1{collections.VectorPartitionMembershipHomeV1},
		})
		first = searcher
		return searcher, openErr
	})
	if !errors.Is(err, openFailure) {
		t.Fatalf("partial open err=%v", err)
	}
	if searchers != nil {
		t.Fatalf("partial open returned searchers=%v", searchers)
	}
	if first == nil || !first.Status().Retired {
		t.Fatalf("first searcher not closed after partial failure: %+v", first)
	}
}

func TestPartitionStageEdgeClampPreservesRepetitionCapacity(t *testing.T) {
	cfg, err := parseConfig([]string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "16", "-probes", "1", "-stage", "partition", "-partition-repetitions", "4", "-partition-degree", "16"})
	if err != nil {
		t.Fatal(err)
	}
	if got, want := cfg.partition.MaxEdges, 64_000_000; got != want {
		t.Fatalf("MaxEdges=%d want %d; repetition capacity was lost", got, want)
	}
	capacity := cfg.partition.MaxEdges / cfg.partition.Repetitions / cfg.partition.Degree
	if capacity < 250_001 {
		t.Fatalf("large valid partition shape capacity=%d want at least 250001", capacity)
	}
	if int64(maxVectors+1)*int64(cfg.partition.Degree) <= int64(cfg.partition.MaxEdges)/int64(cfg.partition.Repetitions) {
		t.Fatalf("true over-cap shape accepted by edge budget: capacity=%d", capacity)
	}
}

func TestPartitionProvenanceSuffixPreservesFilenameAndRejectsShortInputs(t *testing.T) {
	digest := strings.Repeat("d", 64)
	base := strings.Repeat("a", 40)
	head := strings.Repeat("b", 40)
	got, err := provenanceSuffix(digest, base, head)
	if err != nil {
		t.Fatal(err)
	}
	if want := strings.Repeat("d", 12) + "_" + strings.Repeat("a", 12) + "_" + strings.Repeat("b", 12); got != want {
		t.Fatalf("suffix=%q want %q", got, want)
	}
	if _, err := provenanceSuffix("short", base, head); err == nil {
		t.Fatal("short digest accepted")
	}
}
func TestCheckedIn10kFixtureGraphCutBeatsStableHash(t *testing.T) {
	args := []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "16", "-probes", "1", "-stage", "partition", "-partition-repetitions", "4", "-partition-pivots", "8", "-partition-max-leaf-bucket", "128", "-partition-degree", "16"}
	var stdout bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &stdout); err != nil {
		t.Fatal(err)
	}
	var report partitionRun
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	// Required exact-duplicate links intentionally change the frozen graph
	// artifact while retaining the graph-vs-hash cut advantage.
	// The artifact digest changes because MaxDistanceWork is now serialized as
	// deliberate construction provenance; graph quality metrics do not change.
	if report.Dataset.Checksum != "2413ef7c2f65a4b5ce8ecc3846f473fd85d337a87511538f962af7cdf6aec291" || report.Source.Checksum != "6515025f540b955d453de99cf13f1efc002fd91135b2745b722c19e8d736e386" || report.ArtifactSHA256 != "17ddb6cda87306b148ae4aceee91a2ed99671fb78cbc1905eb2050f8ec73f8aa" || report.Metrics.EdgeCut != 4928 || report.Metrics.StableIDHashEdgeCut != 149873 {
		t.Fatalf("frozen 10k regression changed: report=%+v", report)
	}
}
func TestPartitionStageSkipsSimulationOnlyValidation(t *testing.T) {
	args := []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "16", "-probes", "16", "-overlap", "1", "-top-k", "10001", "-stages", "treedb_partition_local_hnsw", "-stage", "partition", "-partition-repetitions", "1", "-partition-pivots", "2", "-partition-max-leaf-bucket", "64", "-partition-degree", "4"}
	var stdout bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &stdout); err != nil {
		t.Fatal(err)
	}
	var report partitionRun
	if err := json.Unmarshal(stdout.Bytes(), &report); err != nil || report.ArtifactPath == "" {
		t.Fatalf("partition artifact missing: report=%+v err=%v", report, err)
	}
}

func TestPartitionStageIgnoresLargeSimulationOnlyQueryStream(t *testing.T) {
	const vectors = 20_000
	m := fixtureManifest{
		SchemaVersion: schemaVersion,
		Fixture:       "partition-only-large-query-stream",
		Generator:     fixtureGenerator,
		Arithmetic:    fixtureArithmetic,
		Vectors:       vectors,
		Queries:       maxVectors - vectors,
		Dimensions:    1,
		Metric:        "cosine",
		Seed:          1,
		Checksum:      strings.Repeat("0", 64),
	}
	dataset := t.TempDir()
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataset, "fixture_manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	args := []string{"-dataset", dataset, "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-stage", "partition", "-partition-repetitions", "1", "-partition-pivots", "2", "-partition-max-leaf-bucket", "2", "-partition-degree", "1"}
	var first bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &first); err != nil {
		t.Fatalf("partition stage charged simulation-only queries: %v", err)
	}
	var report partitionRun
	if err := json.Unmarshal(first.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	artifactRaw, err := os.ReadFile(report.ArtifactPath)
	if err != nil {
		t.Fatal(err)
	}
	artifact, err := vectorpartition.DecodeArtifact(artifactRaw, len(artifactRaw))
	if err != nil {
		t.Fatal(err)
	}
	if artifact.Source != report.Source || artifact.Source.Vectors != vectors || artifact.Source.Dimensions != 1 {
		t.Fatalf("partition artifact lost vector-corpus identity: %+v", artifact.Source)
	}
	args[3] = t.TempDir()
	var second bytes.Buffer
	if err := runWithHermeticProvenance(t, args, &second); err != nil {
		t.Fatal(err)
	}
	var again partitionRun
	if err := json.Unmarshal(second.Bytes(), &again); err != nil {
		t.Fatal(err)
	}
	if report.ArtifactSHA256 != again.ArtifactSHA256 || report.Source != again.Source {
		t.Fatalf("partition-only output changed with irrelevant query stream: first=%+v second=%+v", report, again)
	}
}

func TestPartitionFixtureValidationUsesVectorOnlyCaps(t *testing.T) {
	base := fixtureManifest{
		SchemaVersion: schemaVersion,
		Fixture:       "partition-vector-boundary",
		Generator:     fixtureGenerator,
		Arithmetic:    fixtureArithmetic,
		Vectors:       maxVectors,
		Queries:       1,
		Dimensions:    1,
		Metric:        "cosine",
		Checksum:      strings.Repeat("0", 64),
	}
	if err := validatePartitionFixtureWithCaps(base, maxVectors, maxFixtureBytes); err != nil {
		t.Fatalf("max vector corpus plus required query rejected in partition mode: %v", err)
	}
	queryHeavy := base
	queryHeavy.Queries = maxVectors * 4
	if err := validatePartitionFixtureWithCaps(queryHeavy, maxVectors, maxFixtureBytes); err != nil {
		t.Fatalf("irrelevant query count affected partition mode: %v", err)
	}
	if err := validateFixtureWithCaps(queryHeavy, maxVectors, maxFixtureBytes); err == nil {
		t.Fatal("simulation accepted query-heavy fixture")
	}
	overCount := base
	overCount.Vectors++
	if err := validatePartitionFixtureWithCaps(overCount, maxVectors, maxFixtureBytes); err == nil {
		t.Fatal("partition mode accepted over-count vector corpus")
	}
	overBytes := base
	overBytes.Vectors = 2
	overBytes.Dimensions = 2
	if err := validatePartitionFixtureWithCaps(overBytes, maxVectors, 8); err == nil {
		t.Fatal("partition mode accepted over-byte vector corpus")
	}
}

func TestPartitionTruthOraclePreflightsQueriesBytesAndExactWork(t *testing.T) {
	manifest := fixtureManifest{
		SchemaVersion: schemaVersion, Fixture: "partition-truth-preflight",
		Generator: fixtureGenerator, Arithmetic: fixtureArithmetic,
		Vectors: 50, Queries: 3, Dimensions: 2, Metric: "cosine",
		Checksum: strings.Repeat("0", 64),
	}
	if err := validatePartitionTruthOracleWithCaps(manifest, 16, 10, 16, 100, 7090, 53*2*8); err != nil {
		t.Fatalf("valid truth-oracle plan rejected: %v", err)
	}
	queryHeavy := manifest
	queryHeavy.Queries = 101
	if err := validatePartitionTruthOracleWithCaps(queryHeavy, 16, 10, 16, 100, math.MaxInt64, math.MaxInt64); err == nil {
		t.Fatal("partition truth oracle accepted query count above the pre-allocation cap")
	}
	if err := validatePartitionTruthOracleWithCaps(manifest, 16, 10, 16, 100, math.MaxInt64, 53*2*8-1); err == nil {
		t.Fatal("partition truth oracle accepted query matrix above the byte cap")
	}
	if err := validatePartitionTruthOracleWithCaps(manifest, 16, 10, 16, 100, 7089, math.MaxInt64); err == nil || !strings.Contains(err.Error(), "partition_ranking_work=1155") {
		t.Fatalf("partition truth oracle accepted excessive aggregate work: %v", err)
	}
	if err := validatePartitionTruthOracleWithCaps(fixtureManifest{SchemaVersion: schemaVersion, Fixture: "large-top-k", Generator: fixtureGenerator, Arithmetic: fixtureArithmetic, Vectors: 1000, Queries: 200000, Dimensions: 1, Metric: "cosine", Checksum: strings.Repeat("0", 64)}, 16, 1000, 500, 200000, maxBenchmarkWorkUnits, math.MaxInt64); err == nil || !strings.Contains(err.Error(), "adjacency_comparisons=") {
		t.Fatalf("partition truth oracle accepted unbounded adjacency scans: %v", err)
	}
	if err := validatePartitionTruthOracleWithCaps(fixtureManifest{SchemaVersion: schemaVersion, Fixture: "partition-sort-heavy", Generator: fixtureGenerator, Arithmetic: fixtureArithmetic, Vectors: 10000, Queries: 18000, Dimensions: 1, Metric: "cosine", Checksum: strings.Repeat("0", 64)}, 10000, 1000, 1, 20000, maxBenchmarkWorkUnits, math.MaxInt64); err == nil || !strings.Contains(err.Error(), "partition_ranking_work=") {
		t.Fatalf("partition truth oracle accepted unbounded partition ranking: %v", err)
	}
}

func TestFixtureTruthDeterministicAndChecksumStable(t *testing.T) {
	m, err := loadFixture(fixturePath(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateFixture(m); err != nil {
		t.Fatal(err)
	}
	a, aq := deterministicFixture(m)
	if got := fixtureChecksumFromData(a, aq); got != m.Checksum {
		t.Fatalf("checksum=%s want %s", got, m.Checksum)
	}
	b, bq := deterministicFixture(m)
	if len(a) != len(b) || len(aq) != len(bq) || a[0][0] != b[0][0] || aq[0][0] != bq[0][0] {
		t.Fatal("fixture is not deterministic")
	}
}

func TestFixtureChecksumSupportsFewerThanTenVectors(t *testing.T) {
	for vectors := 1; vectors < 10; vectors++ {
		first := fixtureChecksum(vectors, 3, 4, 1)
		second := fixtureChecksum(vectors, 3, 4, 1)
		if first != second || len(first) != 64 {
			t.Fatalf("vectors=%d checksum first=%q second=%q", vectors, first, second)
		}
	}
}

func TestTruthOracleTieOrderingAndAllPartitionParity(t *testing.T) {
	m, err := loadFixture(fixturePath(t))
	if err != nil {
		t.Fatal(err)
	}
	vectors, queries := deterministicFixture(m)
	got := exactTopK([][]float64{{1, 0}, {1, 0}, {0, 1}}, []float64{1, 0}, 2)
	if got[0].ID != "doc-000000" || got[1].ID != "doc-000001" {
		t.Fatalf("ties not ordered by stable ID: %#v", got[:2])
	}
	cfg := config{partitions: 4, topK: 10, recallTarget: .9, seed: 1, stages: stageSet("exact_global_top_k,partition_oracle")}
	r, err := simulate(cfg, m, vectors, queries, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if r.Stages[1].RecallAtK != 1 {
		t.Fatalf("all partition oracle recall=%f", r.Stages[1].RecallAtK)
	}
	if r.Stages[0].RecallAtK != r.Stages[1].RecallAtK {
		t.Fatal("oracle parity differs")
	}
	for i, query := range queries {
		want := exactTopK(vectors, query, cfg.topK)
		got := partitionTopK(vectors, query, cfg.topK, cfg.partitions, cfg.partitions)
		if !orderedEqual(want, got) {
			t.Fatalf("query %d all-partition ordered ID+distance mismatch:\nwant=%+v\ngot=%+v", i, want, got)
		}
	}
}

func TestEveryLossStageIndependentlyLabeled(t *testing.T) {
	m, vectors, queries := smallFixtureForTest(32, 4, 8)
	hnsw, err := newTreeDBPartitionHNSW(vectors, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hnsw.Close() }()
	for _, name := range knownStages {
		cfg := config{partitions: 4, topK: 4, recallTarget: .9, seed: 1, stages: stageSet(name)}
		if name == "treedb_partition_local_hnsw" {
			cfg.hnsw = hnsw
		}
		r, err := simulate(cfg, m, vectors, queries, 1, .2)
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if len(r.Stages) != 1 || r.Stages[0].Name != name || !r.Stages[0].Enabled || !r.Stages[0].Available {
			t.Fatalf("%s independently reported stages=%+v", name, r.Stages)
		}
		if r.ResultKind != "simulation_only" || r.ProductionEvidence {
			t.Fatalf("%s simulation label=%+v", name, r)
		}
	}
}

func TestSingleEnabledStageIsTheOnlyReportedStage(t *testing.T) {
	m, _ := loadFixture(fixturePath(t))
	v, q := deterministicFixture(m)
	r, err := simulate(config{partitions: 4, topK: 10, recallTarget: .9, seed: 1, stages: stageSet("partition_oracle")}, m, v, q, 1, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Stages) != 1 || r.Stages[0].Name != "partition_oracle" {
		t.Fatalf("stages=%+v", r.Stages)
	}
}

func TestTreeDBHNSWStageUsesExactSearchPackAndMatchesHighEFLocalTruth(t *testing.T) {
	m, vectors, queries := smallFixtureForTest(48, 6, 8)
	hnsw, err := newTreeDBPartitionHNSW(vectors, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = hnsw.Close() }()

	allPartitions := []int{0, 1, 2, 3}
	for queryIndex, query := range queries {
		got, err := hnsw.search(queryIndex, query, allPartitions, 6)
		if err != nil {
			t.Fatalf("query %d: %v", queryIndex, err)
		}
		want := exactTopK(vectors, query, 6)
		if len(got.Neighbors) != len(want) {
			t.Fatalf("query %d neighbors=%d want %d", queryIndex, len(got.Neighbors), len(want))
		}
		for i := range want {
			if got.Neighbors[i].ID != want[i].ID || math.Abs(got.Neighbors[i].Distance-want[i].Distance) > 1e-5 {
				t.Fatalf("query %d rank %d HNSW=%+v exact=%+v", queryIndex, i, got.Neighbors[i], want[i])
			}
		}
		if got.Evidence.SearchRouteHNSWSearchPack != 4 || got.Evidence.HNSWSearchPackActive != 4 || got.Evidence.HNSWSearchPackFallbacks != 0 {
			t.Fatalf("query %d route evidence=%+v", queryIndex, got.Evidence)
		}
	}

	cfg := config{
		partitions:   4,
		topK:         6,
		recallTarget: .9,
		seed:         1,
		stages:       stageSet("treedb_partition_local_hnsw"),
		hnsw:         hnsw,
	}
	first, err := simulate(cfg, m, vectors, queries, 2, 0)
	if err != nil {
		t.Fatal(err)
	}
	physicalAfterFirst := hnsw.physicalSearches
	second, err := simulate(cfg, m, vectors, queries, 2, .2)
	if err != nil {
		t.Fatal(err)
	}
	if hnsw.physicalSearches != physicalAfterFirst {
		t.Fatalf("overlap-only row repeated HNSW work: before=%d after=%d", physicalAfterFirst, hnsw.physicalSearches)
	}
	if first.Stages[0].ExecutedSearches == 0 || first.Stages[0].CachedSearches != 0 {
		t.Fatalf("first HNSW row evidence=%+v", first.Stages[0])
	}
	if second.Stages[0].ExecutedSearches != 0 || second.Stages[0].CachedSearches != second.Stages[0].Searches {
		t.Fatalf("cached HNSW row evidence=%+v", second.Stages[0])
	}

	beforeDifferentSet := hnsw.physicalSearches
	if _, err := hnsw.search(0, queries[0], []int{0}, 6); err != nil {
		t.Fatal(err)
	}
	afterFirstSet := hnsw.physicalSearches
	if _, err := hnsw.search(0, queries[0], []int{1}, 6); err != nil {
		t.Fatal(err)
	}
	if afterFirstSet <= beforeDifferentSet || hnsw.physicalSearches <= afterFirstSet {
		t.Fatal("same-sized selected partition sets aliased in HNSW cache")
	}
	dir := hnsw.dir
	if err := hnsw.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(dir); !os.IsNotExist(err) {
		t.Fatalf("temporary HNSW DB was not removed: stat error=%v", err)
	}
}

func TestPartitionLocalHNSWStageIsRecallQualifiedNotExact(t *testing.T) {
	m, vectors, queries := smallFixtureForTest(32, 4, 8)
	hnsw, err := newTreeDBPartitionHNSW(vectors, 4)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := hnsw.Close(); err != nil {
			t.Errorf("close partition-local HNSW: %v", err)
		}
	})
	r, err := simulate(config{
		partitions:   4,
		topK:         4,
		recallTarget: .9,
		seed:         1,
		stages:       stageSet("treedb_partition_local_hnsw"),
		hnsw:         hnsw,
	}, m, vectors, queries, 4, 0)
	if err != nil {
		t.Fatal(err)
	}
	if len(r.Stages) != 1 {
		t.Fatalf("stages=%+v", r.Stages)
	}
	stage := r.Stages[0]
	if !stage.Lossy || stage.Method != "treedb_column_graph_hnsw_recall_qualified_v1" {
		t.Fatalf("partition-local HNSW must remain recall-qualified, got %+v", stage)
	}
}

func TestMalformedCapAndFiniteInputsRejectBeforeSimulation(t *testing.T) {
	for _, raw := range [][]string{{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "0", "-probes", "1"}, {"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "5"}, {"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-overlap", "NaN"}, {"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-recall-target", "NaN"}, {"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-stages", "unknown"}} {
		if _, err := parseConfig(raw); err == nil {
			t.Fatalf("accepted malformed config %#v", raw)
		}
	}
	bad := fixtureManifest{SchemaVersion: 1, Fixture: "bad", Generator: fixtureGenerator, Arithmetic: fixtureArithmetic, Vectors: maxVectors + 1, Queries: 1, Dimensions: 1, Metric: "cosine", Checksum: strings.Repeat("0", 64)}
	if err := validateFixture(bad); err == nil {
		t.Fatal("accepted capped fixture")
	}
	bad.Vectors = 1
	bad.Dimensions = 1
	bad.Checksum = "bad"
	if err := validateFixture(bad); err == nil {
		t.Fatal("accepted malformed checksum")
	}
}

func TestPartitionAssignmentParsesOnlyMaterializationStagesV1(t *testing.T) {
	base := []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0", "-partition-assignment", partitionAssignmentStableIDHashV1}
	cfg, err := parseConfig(base)
	if err != nil || cfg.partitionAssignment != partitionAssignmentStableIDHashV1 {
		t.Fatalf("stable assignment config=%+v err=%v", cfg, err)
	}
	for _, args := range [][]string{
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0.2", "-partition-assignment", partitionAssignmentStableIDHashV1},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "simulation", "-probes", "1", "-partition-assignment", partitionAssignmentStableIDHashV1},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "partition", "-partition-assignment", "unknown"},
	} {
		if _, err := parseConfig(args); err == nil {
			t.Fatalf("accepted malformed assignment config %#v", args)
		}
	}
}

func TestKaHIPOfflineSelectorIsLimitedToGraphMaterializationV1(t *testing.T) {
	python := filepath.Join(t.TempDir(), "kahip-python")
	if err := os.WriteFile(python, []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	adapterSource, err := filepath.Abs(filepath.Join("..", "..", "scripts", "treedb_kahip_partition.py"))
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := os.ReadFile(adapterSource)
	if err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(t.TempDir(), "kahip.py")
	if err := os.WriteFile(script, adapter, 0o600); err != nil {
		t.Fatal(err)
	}
	base := []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-partition-kahip-python", python, "-partition-kahip-script", script}
	if runtime.GOOS != "windows" && os.Geteuid() != 0 {
		t.Run("unreadable_script", func(t *testing.T) {
			unreadable := filepath.Join(t.TempDir(), "unreadable.py")
			if err := os.WriteFile(unreadable, adapter, 0o600); err != nil {
				t.Fatal(err)
			}
			args := append([]string(nil), base...)
			args[len(args)-1] = unreadable
			args = append(args, "-stage", "partition")
			if _, err := parseConfig(args); err != nil {
				t.Fatalf("readable KaHIP adapter rejected: %v", err)
			}
			if err := os.Chmod(unreadable, 0); err != nil {
				t.Fatal(err)
			}
			file, err := os.Open(unreadable)
			if err == nil {
				_ = file.Close()
				t.Skip("current credentials can read a mode-000 regular file")
			}
			if _, err := parseConfig(args); err == nil {
				t.Fatal("accepted unreadable KaHIP adapter")
			}
		})
	}
	for _, stage := range []string{"partition", "overlap,partition_index"} {
		cfg, err := parseConfig(append(append([]string(nil), base...), "-stage", stage))
		wantPythonSHA, hashErr := m8BenchmarkExecutableSHA256V1(python)
		if err != nil || hashErr != nil || cfg.kahipPython != python || cfg.kahipPythonSHA256 != wantPythonSHA || cfg.kahipScript != script || cfg.kahipSource != string(adapter) || cfg.kahipAdapterSHA256 != kahipHomePackingAdapterSHA256 || cfg.kahipTimeout != kahipDefaultTimeout {
			t.Fatalf("stage=%s cfg=%+v err=%v", stage, cfg, err)
		}
		if command := kahipAdapterCommand(cfg); len(command) != 3 || command[0] != python || command[1] != "-c" || command[2] != string(adapter) {
			t.Fatalf("KaHIP command=%q", command)
		}
	}
	for _, args := range [][]string{
		append(append([]string(nil), base...), "-stage", "simulation"),
		append(append([]string(nil), base...), "-stage", "partition", "-partition-assignment", partitionAssignmentStableIDHashV1),
		append(append([]string(nil), base...), "-stage", "partition", "-imbalance", "0.04"),
		append(append([]string(nil), base...), "-stage", "partition", "-partition-kahip-python", filepath.Join(t.TempDir(), "missing-python")),
		append(append([]string(nil), base...), "-stage", "partition", "-partition-kahip-script", t.TempDir()),
		append(append([]string(nil), base...), "-stage", "partition", "-partition-kahip-timeout", "0s"),
		append(append([]string(nil), base...), "-stage", "partition", "-seed", "2147483648"),
	} {
		if _, err := parseConfig(args); err == nil {
			t.Fatalf("accepted KaHIP outside graph materialization: %#v", args)
		}
	}
	configured, err := parseConfig(append(append([]string(nil), base...), "-stage", "partition", "-partition-kahip-timeout", "45m"))
	if err != nil || configured.kahipTimeout != 45*time.Minute {
		t.Fatalf("KaHIP timeout config=%+v err=%v", configured, err)
	}
	tampered := filepath.Join(t.TempDir(), "kahip-tampered.py")
	if err := os.WriteFile(tampered, append(adapter, '\n'), 0o600); err != nil {
		t.Fatal(err)
	}
	args := append([]string(nil), base...)
	args[len(args)-1] = tampered
	args = append(args, "-stage", "partition")
	if _, err := parseConfig(args); err == nil {
		t.Fatal("accepted modified KaHIP adapter")
	}
}

func TestKaHIPHomePackingAdapterSelectionV1(t *testing.T) {
	for _, tc := range []struct {
		digest string
		homes  bool
		valid  bool
	}{
		{kahipAdapterSHA256, false, true},
		{kahipHomePackingAdapterSHA256, true, true},
		{"", false, false},
		{strings.Repeat("a", 64), false, false},
	} {
		homes, err := kahipAdapterHomePackingV1(tc.digest)
		if homes != tc.homes || (err == nil) != tc.valid {
			t.Fatalf("adapter %q: homes=%t err=%v", tc.digest, homes, err)
		}
	}
}

func TestKaHIPOutputCapAllowsCanonicalLabelGrowthV1(t *testing.T) {
	a := vectorpartition.Artifact{IDs: make([]string, 1_000_000)}
	if got, want := kahipOutputCap(make([]byte, 10), a), 5_001_034; got != want {
		t.Fatalf("cap=%d want=%d", got, want)
	}
}

func TestKaHIPFinalGraphEnvelopePreflightsBeforeBuildV1(t *testing.T) {
	manifest := fixtureManifest{
		SchemaVersion: schemaVersion, Fixture: "kahip-envelope", Generator: fixtureGenerator,
		Arithmetic: fixtureArithmetic, Vectors: 250_001, Queries: 1, Dimensions: 1,
		Metric: "cosine", Seed: 1, Checksum: strings.Repeat("0", 64),
	}
	raw, err := json.Marshal(manifest)
	if err != nil {
		t.Fatal(err)
	}
	dataset := t.TempDir()
	if err := os.WriteFile(filepath.Join(dataset, "fixture_manifest.json"), raw, 0o600); err != nil {
		t.Fatal(err)
	}
	python := filepath.Join(t.TempDir(), "kahip-python")
	if err := os.WriteFile(python, []byte("#!/bin/sh\n"), 0o700); err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs(filepath.Join("..", "..", "scripts", "treedb_kahip_partition.py"))
	if err != nil {
		t.Fatal(err)
	}
	err = runWithHermeticProvenance(t, []string{
		"-dataset", dataset, "-out", t.TempDir(), "-stage", "partition", "-partitions", "1",
		"-partition-degree", "64", "-partition-repetitions", "1",
		"-partition-kahip-python", python, "-partition-kahip-script", script,
	}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "KaHIP final directed-edge envelope") {
		t.Fatalf("over-envelope KaHIP fixture reached build: %v", err)
	}
	if err := validateKaHIPFinalGraphEnvelopeV1(250_000, 64); err != nil {
		t.Fatalf("16M degree-64 KaHIP shape rejected: %v", err)
	}
}

func TestKaHIPAdapterRoundTripV1(t *testing.T) {
	python := os.Getenv("TREEDB_KAHIP_PYTHON")
	if python == "" {
		t.Skip("set TREEDB_KAHIP_PYTHON to run the pinned offline KaHIP adapter")
	}
	cfg := vectorpartition.DefaultConfig()
	cfg.Partitions, cfg.Pivots, cfg.MaxLeafBucket, cfg.Degree, cfg.Repetitions, cfg.MaxVectors, cfg.MaxEdges = 2, 2, 2, 2, 1, 16, 32
	v := []vectorpartition.Vector{{ID: "a", Values: []float64{1, 0}}, {ID: "b", Values: []float64{.99, .01}}, {ID: "c", Values: []float64{0, 1}}, {ID: "d", Values: []float64{.01, .99}}}
	request, err := vectorpartition.Build(v, cfg)
	if err != nil {
		t.Fatal(err)
	}
	raw, err := vectorpartition.CanonicalJSON(request)
	if err != nil {
		t.Fatal(err)
	}
	script, err := filepath.Abs(filepath.Join("..", "..", "scripts", "treedb_kahip_partition.py"))
	if err != nil {
		t.Fatal(err)
	}
	adapter, err := os.ReadFile(script)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	got, err := vectorpartition.RunExternalJSONForRequestWithLimits(ctx, []string{python, "-c", string(adapter)}, raw, vectorpartition.ExternalJSONLimits{MaxInput: len(raw), MaxOutput: len(raw) + 1024}, request)
	if err != nil {
		t.Fatal(err)
	}
	if got.Backend != "kahip_python_3.25_eco_symmetrized_v1_seed_1" || got.Metrics.MaxPartitionSize > got.Metrics.Cap {
		t.Fatalf("invalid KaHIP artifact: %+v", got)
	}
	wrongRecord := strings.Replace(string(adapter), "RECORD_SHA256 = \"7ff011253147286fcebc9185573662bf31dbcfbab1944f9b4940032f49ea5217\"", "RECORD_SHA256 = \"0000000000000000000000000000000000000000000000000000000000000000\"", 1)
	if wrongRecord == string(adapter) {
		t.Fatal("test did not replace pinned KaHIP distribution identity")
	}
	badScript := filepath.Join(t.TempDir(), "kahip_wrong_record.py")
	if err := os.WriteFile(badScript, []byte(wrongRecord), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = vectorpartition.RunExternalJSONForRequestWithLimits(ctx, []string{python, badScript}, raw, vectorpartition.ExternalJSONLimits{MaxInput: len(raw), MaxOutput: len(raw) + 1024}, request)
	if err == nil || !strings.Contains(err.Error(), "pinned kahip") {
		t.Fatalf("same-version wrong distribution identity accepted: %v", err)
	}
	badPayload := strings.Replace(string(adapter), "payload = distribution.locate_file(path).read_bytes()", "payload = distribution.locate_file(path).read_bytes() + b\"x\"", 1)
	if badPayload == string(adapter) {
		t.Fatal("test did not replace KaHIP payload integrity check")
	}
	badScript = filepath.Join(t.TempDir(), "kahip_wrong_payload.py")
	if err := os.WriteFile(badScript, []byte(badPayload), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = vectorpartition.RunExternalJSONForRequestWithLimits(ctx, []string{python, badScript}, raw, vectorpartition.ExternalJSONLimits{MaxInput: len(raw), MaxOutput: len(raw) + 1024}, request)
	if err == nil || !strings.Contains(err.Error(), "payload integrity") {
		t.Fatalf("tampered installed payload accepted: %v", err)
	}
	for _, forgedCase := range []struct {
		name, want string
		partitions int
	}{
		{"partition_cap", "configuration mismatch", 16_385},
		{"more_partitions_than_nodes", "invalid graph", len(request.IDs) + 1},
	} {
		var forged map[string]any
		if err := json.Unmarshal(raw, &forged); err != nil {
			t.Fatal(err)
		}
		forged["config"].(map[string]any)["partitions"] = forgedCase.partitions
		forgedRaw, err := json.Marshal(forged)
		if err != nil {
			t.Fatal(err)
		}
		input := filepath.Join(t.TempDir(), forgedCase.name+".json")
		if err := os.WriteFile(input, forgedRaw, 0o600); err != nil {
			t.Fatal(err)
		}
		output, err := exec.CommandContext(ctx, python, script, input, filepath.Join(t.TempDir(), "out.json")).CombinedOutput()
		if err == nil || !bytes.Contains(output, []byte(forgedCase.want)) {
			t.Fatalf("forged %s request reached KaHIP: err=%v output=%s", forgedCase.name, err, output)
		}
	}
	var forgedSeed map[string]any
	if err := json.Unmarshal(raw, &forgedSeed); err != nil {
		t.Fatal(err)
	}
	forgedSeed["config"].(map[string]any)["seed"] = int64(2_147_483_648)
	forgedRaw, err := json.Marshal(forgedSeed)
	if err != nil {
		t.Fatal(err)
	}
	input := filepath.Join(t.TempDir(), "seed_out_of_range.json")
	if err := os.WriteFile(input, forgedRaw, 0o600); err != nil {
		t.Fatal(err)
	}
	output, err := exec.CommandContext(ctx, python, script, input, filepath.Join(t.TempDir(), "out.json")).CombinedOutput()
	if err == nil || !bytes.Contains(output, []byte("configuration mismatch")) {
		t.Fatalf("out-of-range KaHIP seed reached native call: err=%v output=%s", err, output)
	}
	shadowDir := t.TempDir()
	shadowMarker := filepath.Join(shadowDir, "loaded")
	if err := os.WriteFile(filepath.Join(shadowDir, "kahip.py"), []byte("open(__import__('os').environ['KAHIP_SHADOW_MARKER'], 'w').write('loaded')\nraise RuntimeError('shadow imported')\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PYTHONPATH", shadowDir)
	t.Setenv("KAHIP_SHADOW_MARKER", shadowMarker)
	got, err = vectorpartition.RunExternalJSONForRequestWithLimits(ctx, []string{python, script}, raw, vectorpartition.ExternalJSONLimits{MaxInput: len(raw), MaxOutput: len(raw) + 1024}, request)
	if err != nil || got.Backend != "kahip_python_3.25_eco_symmetrized_v1_seed_1" {
		t.Fatalf("verified KaHIP adapter failed with shadow module: artifact=%+v err=%v", got, err)
	}
	if _, err := os.Stat(shadowMarker); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("shadow kahip module was imported: %v", err)
	}
}

func TestPartitionLocalHNSWConfigIsIndependentAndM3OnlyV1(t *testing.T) {
	base := []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0", "-partition-degree", "4", "-partition-hnsw-m", "18", "-partition-hnsw-ef-construction", "256"}
	cfg, err := parseConfig(base)
	if err != nil || cfg.partition.Degree != 4 || cfg.partitionHNSWM != 18 || cfg.partitionHNSWEfC != 256 {
		t.Fatalf("partition config=%+v err=%v", cfg, err)
	}
	if m, efConstruction, err := m3PartitionLocalHNSWConfigV1(cfg); err != nil || m != 18 || efConstruction != 256 {
		t.Fatalf("configured local HNSW M/eFC=%d/%d err=%v", m, efConstruction, err)
	}
	defaultCfg, err := parseConfig([]string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0"})
	if err != nil {
		t.Fatal(err)
	}
	if m, efConstruction, err := m3PartitionLocalHNSWConfigV1(defaultCfg); err != nil || m != partitionLocalHNSWDefaultM || efConstruction != partitionLocalHNSWDefaultEfC {
		t.Fatalf("default local HNSW M/eFC=%d/%d err=%v", m, efConstruction, err)
	}
	if variant, err := m3PartitionLocalGraphVariantV1(32, 256); err != nil || variant != collections.VectorPartitionLocalGraphVariantConnectivityPreservingVamanaR64L256Alpha1_2V1 {
		t.Fatalf("R64/L256 local variant=%q err=%v", variant, err)
	}
	if _, err := m3PartitionLocalGraphVariantV1(18, 256); err == nil {
		t.Fatal("accepted retained HNSW M18/eFC256 as a production local construction variant")
	}
	if _, err := m3PartitionLocalGraphVariantV1(20, 256); err == nil {
		t.Fatal("accepted offline M20/eFC256 as a production local construction variant")
	}
	if _, err := m3PartitionLocalGraphVariantV1(16, 128); err == nil {
		t.Fatal("accepted historical M16/eFC128 as a production local construction variant")
	}
	router := m3RouterBuildOptionsV1(cfg.routerConfig, 1, 2)
	if router.M != partitionHNSWDegree || router.EfConstruction != partitionHNSWDefaultEfC || router.EfSearch != 128 {
		t.Fatalf("router HNSW M/eFC/search=%d/%d/%d", router.M, router.EfConstruction, router.EfSearch)
	}
	for _, args := range [][]string{
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "partition", "-partition-hnsw-m", "16"},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0", "-partition-hnsw-m", "1"},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0", "-partition-hnsw-m", "33"},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0", "-partition-hnsw-m", "18", "-partition-hnsw-ef-construction", "17"},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "overlap,partition_index", "-overlap", "0", "-partition-hnsw-ef-construction", "4097"},
		{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-stage", "partition", "-partition-hnsw-ef-construction", "256"},
	} {
		if _, err := parseConfig(args); err == nil {
			t.Fatalf("accepted malformed local HNSW config %#v", args)
		}
	}
}

func TestCanonicalExactNeighborsContractTiePrecisionAndDedupeV1(t *testing.T) {
	got := canonicalExactNeighborsV1([]neighbor{
		{ID: "duplicate", Distance: 0.2}, {ID: "z", Distance: 0.1}, {ID: "a", Distance: 0.1},
		{ID: "duplicate", Distance: 0.05}, {ID: "near", Distance: 0.100000001},
	}, 4)
	want := []string{"duplicate", "a", "near", "z"}
	if len(got) != len(want) {
		t.Fatalf("got=%+v", got)
	}
	for i := range want {
		if got[i].ID != want[i] {
			t.Fatalf("rank %d got=%+v want=%s", i, got, want[i])
		}
	}
	if got[0].Distance != float64(float32(0.05)) {
		t.Fatalf("duplicate retained wrong score: %+v", got[0])
	}
}

func TestM8CanonicalFP32ScoreContractTiePrecisionAndDedupeV1(t *testing.T) {
	near := math.Float32frombits(math.Float32bits(0.9))
	got := m8CanonicalResultsV1([]m8CanonicalResultV1{
		{ID: "duplicate", Score: 0.1},
		{ID: "z", Score: near},
		{ID: "a", Score: near},
		{ID: "duplicate", Score: 0.95},
		{ID: "lower", Score: math.Float32frombits(math.Float32bits(near) - 1)},
	}, 4)
	want := []string{"duplicate", "a", "z", "lower"}
	if len(got) != len(want) {
		t.Fatalf("got=%+v", got)
	}
	for i := range want {
		if got[i].ID != want[i] {
			t.Fatalf("rank %d got=%+v want=%s", i, got, want[i])
		}
	}
	if got[0].Score != float32(0.95) {
		t.Fatalf("duplicate retained wrong score: %+v", got[0])
	}
}

func TestM8CanonicalRefPathMatchesOwnedTieDedupeAndLifetimeV1(t *testing.T) {
	candidates := []m8CanonicalResultV1{
		{ID: "duplicate", Score: 0.1},
		{ID: "z", Score: 0.9},
		{ID: "a", Score: 0.9},
		{ID: "duplicate", Score: 0.95},
		{ID: "lower", Score: math.Float32frombits(math.Float32bits(0.9) - 1)},
	}
	var owned []m8CanonicalResultV1
	refs := newM8CanonicalRefTopKV1(4)
	refIDs := make([][]byte, len(candidates))
	for i, candidate := range candidates {
		owned = m8AppendBoundedCanonicalV1(owned, candidate, 4)
		refIDs[i] = []byte(candidate.ID)
		if !refs.add(m8CanonicalRefResultV1{ID: refIDs[i], Score: candidate.Score}) {
			t.Fatalf("rejected ref candidate %+v", candidate)
		}
	}
	got := m8MaterializeCanonicalRefsV1(refs.results())
	if len(got) != len(owned) {
		t.Fatalf("ref results=%+v owned=%+v", got, owned)
	}
	for i := range owned {
		if got[i] != owned[i] {
			t.Fatalf("rank=%d ref=%+v owned=%+v", i, got, owned)
		}
	}
	for i := range refIDs {
		for j := range refIDs[i] {
			refIDs[i][j] = 'x'
		}
	}
	for i := range owned {
		if got[i] != owned[i] {
			t.Fatalf("materialized result changed after source mutation rank=%d ref=%+v owned=%+v", i, got, owned)
		}
	}
}

func TestM8CanonicalRefTopKUsesKeyedBoundedHeapV1(t *testing.T) {
	const candidates = 10_000
	top := newM8CanonicalRefTopKV1(256)
	for i := 0; i < candidates; i++ {
		id := []byte(fmt.Sprintf("doc-%06d", i))
		if !top.add(m8CanonicalRefResultV1{ID: id, Score: float32(i)}) {
			t.Fatalf("rejected candidate %d", i)
		}
	}
	if len(top.heap) != 256 || len(top.results()) != 256 {
		t.Fatalf("unbounded or short ref heap len=%d results=%d", len(top.heap), len(top.results()))
	}
	if top.idComparisons >= candidates {
		t.Fatalf("ref duplicate comparisons=%d candidates=%d", top.idComparisons, candidates)
	}
}

func TestM8CanonicalRefTopKMatchesCanonicalOrderWithDuplicatesV1(t *testing.T) {
	const (
		candidates = 10_000
		topK       = 256
	)
	var want []m8CanonicalResultV1
	top := newM8CanonicalRefTopKV1(topK)
	for i := 0; i < candidates; i++ {
		candidate := m8CanonicalResultV1{
			ID:    fmt.Sprintf("doc-%06d", (i*37)%777),
			Score: float32((i * 41) % 997),
		}
		want = m8AppendBoundedCanonicalV1(want, candidate, topK)
		if !top.add(m8CanonicalRefResultV1{ID: []byte(candidate.ID), Score: candidate.Score}) {
			t.Fatalf("rejected candidate %d", i)
		}
	}
	got := m8MaterializeCanonicalRefsV1(top.results())
	if !slices.Equal(got, want) {
		t.Fatalf("ref top-k differs from canonical order\ngot=%+v\nwant=%+v", got, want)
	}
}

func TestM8CanonicalContractRejectsInvalidBoundsAndScoresV1(t *testing.T) {
	if got := m8CanonicalResultsV1([]m8CanonicalResultV1{{ID: "a", Score: 1}}, -1); got != nil {
		t.Fatalf("negative top-k result=%+v", got)
	}
	if got := m8CanonicalResultsV1([]m8CanonicalResultV1{{ID: "a", Score: float32(math.NaN())}}, 1); got != nil {
		t.Fatalf("nonfinite result=%+v", got)
	}
	oversized := make([]m8CanonicalResultV1, 256*256)
	for i := range oversized {
		oversized[i] = m8CanonicalResultV1{ID: fmt.Sprintf("doc-%06d", i), Score: float32(i)}
	}
	if got := m8CanonicalResultsV1(oversized, 256); len(got) != 256 || cap(got) != 256 {
		t.Fatalf("canonical top-k retained oversized merge backing len=%d cap=%d", len(got), cap(got))
	}
}

func TestM8ProfileCaptureDoesNotReplaceExistingArtifactV1(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "allocs_baseline.pprof")
	const sentinel = "retain"
	if err := os.WriteFile(path, []byte(sentinel), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := startM8ProfileCaptureV1(dir); err == nil {
		t.Fatal("profile capture replaced existing artifact")
	}
	if raw, err := os.ReadFile(path); err != nil || string(raw) != sentinel {
		t.Fatalf("profile sentinel=%q err=%v", raw, err)
	}
}

func TestM8ProfileCaptureCleansPartialSetupV1(t *testing.T) {
	dir := t.TempDir()
	sentinel := filepath.Join(dir, "cpu.pprof")
	if err := os.WriteFile(sentinel, []byte("retain"), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := startM8ProfileCaptureV1(dir); err == nil {
		t.Fatal("profile capture accepted a CPU profile collision")
	}
	for _, name := range []string{"allocs_baseline.pprof", "trace.out"} {
		if _, err := os.Stat(filepath.Join(dir, name)); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("partial profile %s remains: %v", name, err)
		}
	}
	if raw, err := os.ReadFile(sentinel); err != nil || string(raw) != "retain" {
		t.Fatalf("CPU sentinel=%q err=%v", raw, err)
	}
}

func TestM8ProfileArtifactDecodeTimeoutIsBoundedBySizeV1(t *testing.T) {
	for _, test := range []struct {
		name  string
		bytes int64
		want  time.Duration
	}{
		{name: "tiny", bytes: 1, want: time.Minute + 500*time.Millisecond},
		{name: "one MiB", bytes: 1 << 20, want: time.Minute + 500*time.Millisecond},
		{name: "twenty eight MiB", bytes: 28 << 20, want: time.Minute + 14*time.Second},
		{name: "maximum", bytes: m8ProfileArtifactMaxBytesV1, want: 5*time.Minute + 16*time.Second},
		{name: "clamped", bytes: m8ProfileArtifactMaxBytesV1 + 1, want: 5*time.Minute + 16*time.Second},
	} {
		t.Run(test.name, func(t *testing.T) {
			if got := m8ProfileArtifactDecodeTimeoutV1(test.bytes); got != test.want {
				t.Fatalf("timeout=%s want=%s", got, test.want)
			}
		})
	}
}

func TestM8ProfileArtifactsRejectMalformedRuntimeArtifactsV1(t *testing.T) {
	for _, test := range []struct {
		name, artifact string
		contents       []byte
	}{
		{name: "garbage pprof", artifact: "cpu.pprof", contents: []byte("not a pprof")},
		{name: "truncated pprof", artifact: "cpu.pprof", contents: []byte{0}},
		{name: "garbage trace", artifact: "trace.out", contents: []byte("not a trace")},
		{name: "truncated trace", artifact: "trace.out", contents: []byte{0}},
	} {
		t.Run(test.name, func(t *testing.T) {
			capture, err := startM8ProfileCaptureV1(t.TempDir())
			if err != nil {
				t.Fatal(err)
			}
			runtime.Gosched()
			paths, err := capture.Stop()
			if err != nil {
				t.Fatal(err)
			}
			for _, path := range paths {
				if filepath.Base(path) == test.artifact {
					if err := os.WriteFile(path, test.contents, 0o644); err != nil {
						t.Fatal(err)
					}
					break
				}
			}
			if _, err := m8ProfileArtifactsV1(paths); err == nil {
				t.Fatalf("accepted %s", test.name)
			}
		})
	}
}

func TestM8PartitionLoadsIncludeOverlapMembershipsV1(t *testing.T) {
	manifest := collections.VectorPartitionManifestV1{
		PartitionCount: 2,
		Memberships: []collections.VectorPartitionMembershipV1{
			{VectorOrdinal: 0, PartitionID: 0},
			{VectorOrdinal: 1, PartitionID: 1},
		},
		OverlapMemberships: []collections.VectorPartitionMembershipV1{
			{VectorOrdinal: 0, PartitionID: 1},
		},
	}
	loads, err := m8PartitionLoadsV1(manifest)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(loads, []uint64{1, 2}) {
		t.Fatalf("partition loads=%v want [1 2]", loads)
	}
}

func TestM3DefaultPartitionHNSWMIsIndependentOfGraphDegreeV1(t *testing.T) {
	args := []string{"-stage", "overlap,partition_index", "-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-overlap", "0", "-partition-degree", "33", "-m3-persist-db", t.TempDir()}
	cfg, err := parseConfig(args)
	if err != nil {
		t.Fatal(err)
	}
	if m, efConstruction, err := m3PartitionLocalHNSWConfigV1(cfg); err != nil || m != partitionLocalHNSWDefaultM || efConstruction != partitionLocalHNSWDefaultEfC {
		t.Fatalf("default local M/eFC=%d/%d err=%v", m, efConstruction, err)
	}
}

func TestSourceHNSWDegreeIsExplicitlyBoundedWithLegacyDefaultV1(t *testing.T) {
	base := []string{
		"-dataset", fixturePath(t),
		"-out", t.TempDir(),
		"-partitions", "4",
		"-probes", "1",
		"-stage", "router",
	}
	cfg, err := parseConfig(base)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.sourceHNSWDegree != partitionHNSWDegree {
		t.Fatalf("default source HNSW degree=%d want %d", cfg.sourceHNSWDegree, partitionHNSWDegree)
	}
	selected, err := parseConfig(append(append([]string(nil), base...), "-source-hnsw-degree", "4"))
	if err != nil {
		t.Fatal(err)
	}
	if selected.sourceHNSWDegree != 4 {
		t.Fatalf("selected source HNSW degree=%d want 4", selected.sourceHNSWDegree)
	}
	for _, degree := range []string{"0", strconv.Itoa(maxSourceHNSWDegree + 1)} {
		args := append(append([]string(nil), base...), "-source-hnsw-degree", degree)
		if _, err := parseConfig(args); err == nil {
			t.Fatalf("accepted out-of-bounds source HNSW degree %s", degree)
		}
	}
}

func TestRunRejectsTopKAboveFixtureBeforeOracleAllocation(t *testing.T) {
	err := runWithHermeticProvenance(t, []string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-top-k", "10001"}, io.Discard)
	if err == nil {
		t.Fatal("accepted top-k above fixture")
	}
}

func TestConfigurableFixtureCapsRejectBeforeAllocation(t *testing.T) {
	cfg, err := parseConfig([]string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-max-vectors", "9999"})
	if err != nil {
		t.Fatal(err)
	}
	m, err := loadFixture(fixturePath(t))
	if err != nil {
		t.Fatal(err)
	}
	if err := validateFixtureWithCaps(m, cfg.maxVectors, cfg.maxBytes); err == nil {
		t.Fatal("accepted fixture beyond configured count cap")
	}
	if _, err := parseConfig([]string{"-dataset", fixturePath(t), "-out", t.TempDir(), "-partitions", "4", "-probes", "1", "-max-fixture-bytes", "7"}); err == nil {
		t.Fatal("accepted unsafe byte cap")
	}
	m.Vectors = 6
	m.Queries = 5
	m.Dimensions = 1
	if err := validateFixtureWithCaps(m, 10, 1024); err == nil || !strings.Contains(err.Error(), "combined") {
		t.Fatalf("combined vector/query count cap error=%v", err)
	}
}

func TestModeledPeakMemoryBudgetEnforcedBeforeGeneration(t *testing.T) {
	const (
		vectors = 32
		queries = 4
		dims    = 8
	)
	dataset := writeFixtureForTest(t, vectors, queries, dims)
	m, err := loadFixture(dataset)
	if err != nil {
		t.Fatal(err)
	}
	cfg := config{
		partitions: 4,
		probes:     []int{1, 4},
		topK:       4,
		stages:     stageSet("all"),
	}
	plan, err := planBenchmarkMemory(cfg, m)
	if err != nil {
		t.Fatal(err)
	}
	rawFixtureBytes := int64(vectors+queries) * dims * 8
	if plan.FixtureResidentBytes <= rawFixtureBytes || plan.HNSWInsertWorkBytes == 0 || plan.HNSWCacheBytes == 0 || plan.ModeledPeakBytes <= plan.FixtureResidentBytes {
		t.Fatalf("incomplete memory plan: %+v raw_fixture=%d", plan, rawFixtureBytes)
	}
	rejectedOut := t.TempDir()
	err = runWithHermeticProvenance(t, []string{
		"-dataset", dataset,
		"-out", rejectedOut,
		"-partitions", "4",
		"-probes", "1,4",
		"-top-k", "4",
		"-max-fixture-bytes", strconv.FormatInt(plan.ModeledPeakBytes-1, 10),
	}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "modeled peak") {
		t.Fatalf("below-peak cap error=%v plan=%+v", err, plan)
	}
	entries, readErr := os.ReadDir(rejectedOut)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("rejected memory budget emitted evidence: %+v", entries)
	}

	acceptedOut := t.TempDir()
	if err := runWithHermeticProvenance(t, []string{
		"-dataset", dataset,
		"-out", acceptedOut,
		"-partitions", "4",
		"-probes", "1,4",
		"-top-k", "4",
		"-max-fixture-bytes", strconv.FormatInt(plan.ModeledPeakBytes, 10),
	}, io.Discard); err != nil {
		t.Fatalf("exact modeled peak cap rejected: %v", err)
	}
	raw, err := os.ReadFile(filepath.Join(acceptedOut, artifactBasenameForFixture(t, dataset, runResult{Seed: 1, Partitions: 4, Probes: 4, TopK: 4})+".json"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := decodeResult(raw)
	if err != nil {
		t.Fatal(err)
	}
	if result.MemoryBudgetBytes != plan.ModeledPeakBytes || result.ModeledPeakBytes != plan.ModeledPeakBytes || result.MemoryBudgetScope != memoryBudgetScope {
		t.Fatalf("memory evidence=%+v plan=%+v", result, plan)
	}
}

func TestBenchmarkWorkBudgetBoundaryAndCanonicalShape(t *testing.T) {
	boundary := fixtureManifest{Vectors: 10, Queries: 10}
	cfg := config{
		probes:   []int{1},
		overlaps: []float64{0},
		stages:   stageSet("exact_global_top_k"),
	}
	plan, err := validateBenchmarkWork(cfg, boundary, 200)
	if err != nil {
		t.Fatalf("exact work-budget boundary rejected: %v", err)
	}
	if plan.VectorQueryPairs != 100 || plan.CorpusPasses != 2 || plan.VectorQueryVisits != 200 {
		t.Fatalf("boundary work plan=%+v", plan)
	}
	cfg.overlaps = []float64{0, .2}
	if _, err := validateBenchmarkWork(cfg, boundary, 200); err == nil {
		t.Fatal("accepted work plan above exact boundary")
	}

	canonical, err := loadFixture(fixturePath(t))
	if err != nil {
		t.Fatal(err)
	}
	canonicalPlan, err := validateBenchmarkWork(config{
		probes:   []int{1, 2, 4},
		overlaps: []float64{0, .2},
		stages:   stageSet("all"),
	}, canonical, maxBenchmarkWorkUnits)
	if err != nil {
		t.Fatalf("canonical work plan rejected: %v", err)
	}
	if canonicalPlan.CorpusPasses != 67 || canonicalPlan.VectorQueryVisits != 85_760_000 {
		t.Fatalf("canonical work plan=%+v", canonicalPlan)
	}
}

func TestM3BenchmarkWorkBudgetBoundary(t *testing.T) {
	fixture := fixtureManifest{Vectors: 10, Queries: 10}
	cfg := config{partitions: 4, overlaps: []float64{0, .2}, topK: 10, partition: vectorpartition.Config{Degree: 16}}
	plan, err := validateM3BenchmarkWork(cfg, fixture, 2770)
	if err != nil {
		t.Fatalf("exact M3 work-budget boundary rejected: %v", err)
	}
	if plan.ChecksumVectorQueryVisits != 100 || plan.MembershipVectorQueryVisits != 440 || plan.TruthAdjacencyComparisons != 450 || plan.GraphDiagnosticWorkUnits != 1130 || plan.TruthPartitionRankingWork != 650 || plan.VectorQueryVisits != 2770 {
		t.Fatalf("M3 boundary work plan=%+v", plan)
	}
	if _, err := validateM3BenchmarkWork(cfg, fixture, 2769); err == nil {
		t.Fatal("accepted M3 work plan above exact boundary")
	}
	canonical, err := loadFixture(fixturePath(t))
	if err != nil {
		t.Fatal(err)
	}
	canonicalPlan, err := validateM3BenchmarkWork(cfg, canonical, maxBenchmarkWorkUnits)
	if err != nil {
		t.Fatalf("canonical M3 work plan rejected: %v", err)
	}
	if canonicalPlan.VectorQueryVisits != 8_056_080 {
		t.Fatalf("canonical M3 work plan=%+v", canonicalPlan)
	}
}

func TestExplicitPartitionCapacityOverridesV1(t *testing.T) {
	base := []string{
		"-dataset", fixturePath(t),
		"-out", t.TempDir(),
		"-partitions", "4",
		"-probes", "1",
		"-stage", "partition",
	}
	args := func(extra ...string) []string {
		return append(append([]string(nil), base...), extra...)
	}
	for _, flag := range []string{"-partition-max-distance-work", "-partition-max-partition-work", "-m3-max-benchmark-visits"} {
		if _, err := parseConfig(args(flag, "0")); err == nil || !strings.Contains(err.Error(), "must be positive") {
			t.Fatalf("%s=0 error=%v; want positive-limit rejection", flag, err)
		}
	}
	if _, err := parseConfig(args("-router-max-scalar-work", "0")); err == nil || !strings.Contains(err.Error(), "router max scalar work") {
		t.Fatalf("router scalar zero-cap error=%v", err)
	}
	cfg, err := parseConfig(args(
		"-partition-max-distance-work", "134000000000",
		"-partition-max-partition-work", "400000000",
		"-router-max-scalar-work", "50000000000",
		"-m3-max-benchmark-visits", "3000000000",
	))
	if err != nil {
		t.Fatalf("explicit capacity overrides rejected: %v", err)
	}
	if got, want := cfg.partition.MaxDistanceWork, int64(134_000_000_000); got != want {
		t.Fatalf("MaxDistanceWork=%d want %d", got, want)
	}
	if got, want := cfg.partition.MaxPartitionWork, int64(400_000_000); got != want {
		t.Fatalf("MaxPartitionWork=%d want %d", got, want)
	}
	if got, want := cfg.routerConfig.MaxScalarWork, int64(50_000_000_000); got != want {
		t.Fatalf("Router MaxScalarWork=%d want %d", got, want)
	}
	extended, err := parseConfig(args("-router-max-scalar-work", "100000000000"))
	if err != nil || extended.routerConfig.MaxScalarWork != 100_000_000_000 {
		t.Fatalf("explicit extended router cap cfg=%+v err=%v", extended.routerConfig, err)
	}
	if got, want := cfg.routerConfig.MaxVectors, cfg.maxVectors; got != want {
		t.Fatalf("Router MaxVectors=%d want inherited %d", got, want)
	}
	routerCfg, err := parseConfig(args("-router-max-vectors", "120000"))
	if err != nil || routerCfg.routerConfig.MaxVectors != 120000 {
		t.Fatalf("explicit router membership cap cfg=%+v err=%v", routerCfg.routerConfig, err)
	}
	for _, value := range []string{"0", "-1", "1200001"} {
		if _, err := parseConfig(args("-router-max-vectors", value)); err == nil || !strings.Contains(err.Error(), "router max vectors") {
			t.Fatalf("router membership cap %s error=%v", value, err)
		}
	}
	if _, err := parseConfig(args("-router-max-scalar-work", "100000000001")); err == nil || !strings.Contains(err.Error(), "router max scalar work") {
		t.Fatalf("router scalar hard-cap error=%v", err)
	}
	if got, want := cfg.m3MaxBenchmarkVisits, int64(3_000_000_000); got != want {
		t.Fatalf("m3MaxBenchmarkVisits=%d want %d", got, want)
	}
}

func TestPathologicalBenchmarkWorkRejectsBeforeGenerationOrEvidence(t *testing.T) {
	dataset := t.TempDir()
	fixture := fixtureManifest{
		SchemaVersion: schemaVersion,
		Fixture:       "pathological-work",
		Generator:     fixtureGenerator,
		Arithmetic:    fixtureArithmetic,
		Vectors:       500_000,
		Queries:       500_000,
		Dimensions:    1,
		Metric:        "cosine",
		Seed:          1,
		Checksum:      strings.Repeat("0", 64),
	}
	raw, err := json.Marshal(fixture)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dataset, "fixture_manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	err = runWithHermeticProvenance(t, []string{
		"-dataset", dataset,
		"-out", out,
		"-partitions", "1",
		"-probes", "1",
		"-overlap", "0",
		"-top-k", "1",
		"-stages", "exact_global_top_k",
	}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "modeled benchmark work") {
		t.Fatalf("pathological work error=%v", err)
	}
	entries, readErr := os.ReadDir(out)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("rejected work budget emitted evidence: %+v", entries)
	}

	m3Out := t.TempDir()
	err = runWithRuntimeCapabilities([]string{
		"-dataset", dataset,
		"-out", m3Out,
		"-partitions", "1",
		"-probes", "1",
		"-overlap", "0",
		"-top-k", "1",
		"-stage", "overlap,partition_index",
	}, io.Discard, benchmarkRuntimeCapabilities{vectorPartitionNamespacePersistence: true})
	if err == nil || !strings.Contains(err.Error(), "modeled M3 benchmark work") {
		t.Fatalf("pathological M3 work error=%v", err)
	}
	entries, readErr = os.ReadDir(m3Out)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("rejected M3 work budget emitted evidence: %+v", entries)
	}
}

func TestRunRejectsSeedThatDoesNotMatchFixtureBeforeEvidence(t *testing.T) {
	out := t.TempDir()
	err := runWithHermeticProvenance(t, []string{
		"-dataset", fixturePath(t),
		"-out", out,
		"-partitions", "4",
		"-probes", "1",
		"-top-k", "10",
		"-seed", "2",
	}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "does not match fixture seed") {
		t.Fatalf("seed mismatch error=%v", err)
	}
	entries, readErr := os.ReadDir(out)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("seed mismatch emitted evidence: %+v", entries)
	}
}

func TestManifestRejectsTrailingJSON(t *testing.T) {
	d := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(fixturePath(t), "fixture_manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, "fixture_manifest.json"), append(raw, []byte("{}")...), 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadFixture(d); err == nil {
		t.Fatal("accepted trailing JSON")
	}
}

func TestManifestReadCapRejectsOversizedFile(t *testing.T) {
	d := t.TempDir()
	raw := bytes.Repeat([]byte(" "), int(maxManifestBytes)+1)
	if err := os.WriteFile(filepath.Join(d, "fixture_manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	if _, err := loadFixture(d); err == nil || !strings.Contains(err.Error(), "cap") {
		t.Fatalf("oversized manifest error=%v", err)
	}
}

func TestFixtureChecksumMismatchFailsBeforeEvidence(t *testing.T) {
	d := t.TempDir()
	raw, err := os.ReadFile(filepath.Join(fixturePath(t), "fixture_manifest.json"))
	if err != nil {
		t.Fatal(err)
	}
	var m fixtureManifest
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	m.Checksum = strings.Repeat("0", 64)
	raw, err = json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(d, "fixture_manifest.json"), raw, 0644); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	err = runWithHermeticProvenance(t, []string{"-dataset", d, "-out", out, "-partitions", "4", "-probes", "1", "-stages", "treedb_partition_local_hnsw"}, io.Discard)
	if err == nil || !strings.Contains(err.Error(), "checksum") {
		t.Fatalf("checksum mismatch error=%v", err)
	}
	entries, readErr := os.ReadDir(out)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if len(entries) != 0 {
		t.Fatalf("checksum mismatch emitted evidence: %+v", entries)
	}
}

func TestProvenanceAutomaticEnvironmentAndInvalidSHA(t *testing.T) {
	t.Run("automatic", func(t *testing.T) {
		t.Setenv("BASE_SHA", "")
		t.Setenv("GITHUB_SHA", "")
		t.Setenv("GITHUB_EVENT_PATH", "")
		wantHead, err := exec.Command("git", "rev-parse", "HEAD").Output()
		if err != nil {
			t.Skip("local git provenance unavailable")
		}
		if _, err := exec.Command("git", "merge-base", "HEAD", "origin/main").Output(); err != nil {
			t.Skip("origin/main merge-base unavailable")
		}
		base, head, err := provenance()
		if err != nil {
			t.Fatal(err)
		}
		if head != strings.TrimSpace(string(wantHead)) || len(base) != 40 {
			t.Fatalf("automatic provenance base=%q head=%q want_head=%q", base, head, strings.TrimSpace(string(wantHead)))
		}
	})
	t.Run("environment", func(t *testing.T) {
		base := strings.Repeat("a", 40)
		head := strings.Repeat("b", 40)
		t.Setenv("BASE_SHA", base)
		t.Setenv("GITHUB_SHA", head)
		t.Setenv("GITHUB_EVENT_PATH", "")
		gotBase, gotHead, err := provenance()
		if err != nil {
			t.Fatal(err)
		}
		if gotBase != base || gotHead != head {
			t.Fatalf("environment provenance base=%q head=%q", gotBase, gotHead)
		}
	})
	t.Run("explicit_overrides_ambient", func(t *testing.T) {
		base, head := strings.Repeat("c", 40), strings.Repeat("d", 40)
		t.Setenv("BASE_SHA", strings.Repeat("a", 40))
		t.Setenv("GITHUB_SHA", strings.Repeat("b", 40))
		t.Setenv("GITHUB_EVENT_PATH", "")
		gotBase, gotHead, err := provenanceWithExplicitV1(base, head)
		if err != nil || gotBase != base || gotHead != head {
			t.Fatalf("explicit provenance=%q/%q err=%v", gotBase, gotHead, err)
		}
	})
	for _, args := range [][]string{
		{"-base-sha", strings.Repeat("a", 40)},
		{"-base-sha", strings.Repeat("a", 40), "-head-sha", "BAD"},
	} {
		if _, err := parseConfig(args); err == nil || !strings.Contains(err.Error(), "base-sha") {
			t.Fatalf("accepted malformed explicit provenance args=%q err=%v", args, err)
		}
	}
	t.Run("pull_request_event", func(t *testing.T) {
		base := strings.Repeat("c", 40)
		head := strings.Repeat("e", 40)
		path := filepath.Join(t.TempDir(), "event.json")
		raw := `{"pull_request":{"base":{"sha":"` + base + `"},"head":{"sha":"` + head + `"}},"ignored_by_typed_projection":true}`
		if err := os.WriteFile(path, []byte(raw), 0644); err != nil {
			t.Fatal(err)
		}
		t.Setenv("BASE_SHA", strings.Repeat("a", 40))
		t.Setenv("GITHUB_SHA", strings.Repeat("d", 40))
		t.Setenv("GITHUB_EVENT_PATH", path)
		gotBase, gotHead, err := provenance()
		if err != nil {
			t.Fatal(err)
		}
		if gotBase != base || gotHead != head {
			t.Fatalf("event base/head=%q/%q want %q/%q", gotBase, gotHead, base, head)
		}
	})
	for _, tc := range []struct {
		name string
		base string
		head string
	}{
		{name: "base", base: "invalid", head: strings.Repeat("e", 40)},
		{name: "head", base: strings.Repeat("c", 40), head: "invalid"},
	} {
		t.Run("event_invalid_"+tc.name+"_sha", func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "event.json")
			raw := `{"pull_request":{"base":{"sha":"` + tc.base + `"},"head":{"sha":"` + tc.head + `"}}}`
			if err := os.WriteFile(path, []byte(raw), 0644); err != nil {
				t.Fatal(err)
			}
			t.Setenv("BASE_SHA", "")
			t.Setenv("GITHUB_SHA", strings.Repeat("d", 40))
			t.Setenv("GITHUB_EVENT_PATH", path)
			if _, _, err := provenance(); err == nil {
				t.Fatalf("accepted invalid event %s SHA", tc.name)
			}
		})
	}
	for _, tc := range []struct {
		name string
		base string
		head string
	}{
		{name: "base", base: "not-a-sha", head: strings.Repeat("b", 40)},
		{name: "head", base: strings.Repeat("a", 40), head: strings.Repeat("g", 40)},
	} {
		t.Run("invalid_"+tc.name, func(t *testing.T) {
			t.Setenv("BASE_SHA", tc.base)
			t.Setenv("GITHUB_SHA", tc.head)
			t.Setenv("GITHUB_EVENT_PATH", "")
			if _, _, err := provenance(); err == nil {
				t.Fatal("accepted invalid SHA provenance")
			}
		})
	}
	t.Run("non_pull_request_event_preserves_explicit_pair", func(t *testing.T) {
		base := strings.Repeat("a", 40)
		head := strings.Repeat("b", 40)
		path := filepath.Join(t.TempDir(), "event.json")
		if err := os.WriteFile(path, []byte(`{"event":"workflow_dispatch"}`), 0644); err != nil {
			t.Fatal(err)
		}
		t.Setenv("BASE_SHA", base)
		t.Setenv("GITHUB_SHA", head)
		t.Setenv("GITHUB_EVENT_PATH", path)
		gotBase, gotHead, err := provenance()
		if err != nil {
			t.Fatal(err)
		}
		if gotBase != base || gotHead != head {
			t.Fatalf("non-PR event changed explicit provenance base=%q head=%q", gotBase, gotHead)
		}
	})
}

func TestCommandWithProvenanceV1(t *testing.T) {
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	source, err := m8CanonicalPathV1(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	command := commandWithProvenanceAndSourceCheckoutV1("bench", []string{"-base-sha", strings.Repeat("c", 40), "--head-sha=" + strings.Repeat("d", 40), "-source-checkout", "old", "--source-checkout=older", "-dataset", "fixture"}, base, head, source)
	if !m8QualificationExactFlagV1(command[1:], "-base-sha", base) || !m8QualificationExactFlagV1(command[1:], "-head-sha", head) || !m8QualificationExactFlagV1(command[1:], "-source-checkout", source) {
		t.Fatalf("command did not retain exactly one canonical provenance pair: %q", command)
	}
}

func TestGitHubEventPayloadIsBoundedAndSingleValue(t *testing.T) {
	oversized := filepath.Join(t.TempDir(), "oversized.json")
	if err := os.WriteFile(oversized, bytes.Repeat([]byte(" "), int(maxGitHubEventBytes)+1), 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := pullRequestSHAsFromEvent(oversized); err == nil || !strings.Contains(err.Error(), "cap") {
		t.Fatalf("oversized event error=%v", err)
	}
	trailing := filepath.Join(t.TempDir(), "trailing.json")
	if err := os.WriteFile(trailing, []byte(`{} {}`), 0644); err != nil {
		t.Fatal(err)
	}
	if _, _, _, err := pullRequestSHAsFromEvent(trailing); err == nil || !strings.Contains(err.Error(), "trailing") {
		t.Fatalf("trailing event error=%v", err)
	}
}

func TestCloseOverlapValuesHaveCollisionFreeArtifacts(t *testing.T) {
	a := 0.2
	b := math.Nextafter(a, 1)
	base := runResult{
		Dataset:    fixtureManifest{Checksum: strings.Repeat("1", 64)},
		Seed:       1,
		Partitions: 4,
		Probes:     1,
		Overlap:    a,
		TopK:       10,
		Stages:     stageResultsForSet("all"),
	}
	adjacentOverlap := base
	adjacentOverlap.Overlap = b
	if artifactBasename(base) == artifactBasename(adjacentOverlap) {
		t.Fatal("adjacent float64 overlap values collide")
	}
	differentSeed := base
	differentSeed.Seed = 2
	if artifactBasename(base) == artifactBasename(differentSeed) {
		t.Fatal("different fixture seeds collide")
	}
	out := t.TempDir()
	if err := runWithHermeticProvenance(t, []string{
		"-dataset", fixturePath(t),
		"-partitions", "4",
		"-probes", "1",
		"-overlap", "0.2," + strconv.FormatFloat(b, 'g', -1, 64),
		"-top-k", "10",
		"-stages", "exact_global_top_k",
		"-format", "json",
		"-out", out,
	}, io.Discard); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 {
		t.Fatalf("close overlap artifacts=%d want 4", len(entries))
	}
}

func TestArtifactBasenamePreventsDatasetAndPartitionOverwrite(t *testing.T) {
	firstDataset := writeFixtureForTest(t, 8, 2, 4)
	secondDataset := writeFixtureForTest(t, 9, 2, 4)
	out := t.TempDir()
	for _, testRun := range []struct {
		dataset    string
		partitions int
	}{
		{dataset: firstDataset, partitions: 4},
		{dataset: secondDataset, partitions: 4},
		{dataset: firstDataset, partitions: 8},
	} {
		if err := runWithHermeticProvenance(t, []string{
			"-dataset", testRun.dataset,
			"-partitions", strconv.Itoa(testRun.partitions),
			"-probes", "1",
			"-overlap", "0",
			"-top-k", "2",
			"-stages", "exact_global_top_k",
			"-format", "json",
			"-out", out,
		}, io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 6 {
		t.Fatalf("dataset/partition identity artifacts=%d want 6 without overwrite", len(entries))
	}
	first4 := artifactBasenameForFixture(t, firstDataset, runResult{Seed: 1, Partitions: 4, Probes: 1, TopK: 2})
	second4 := artifactBasenameForFixture(t, secondDataset, runResult{Seed: 1, Partitions: 4, Probes: 1, TopK: 2})
	first8 := artifactBasenameForFixture(t, firstDataset, runResult{Seed: 1, Partitions: 8, Probes: 1, TopK: 2})
	if first4 == second4 || first4 == first8 || second4 == first8 {
		t.Fatalf("artifact identities collide first4=%q second4=%q first8=%q", first4, second4, first8)
	}
}

func TestArtifactBasenamePreventsStageSetOverwrite(t *testing.T) {
	if got, want := artifactStageSetChecksum([]stageResult{{Name: "partition_oracle"}, {Name: "exact_global_top_k"}}), artifactStageSetChecksum([]stageResult{{Name: "exact_global_top_k"}, {Name: "partition_oracle"}}); got != want {
		t.Fatalf("stage-set checksum depends on input order: got=%s want=%s", got, want)
	}
	dataset := writeFixtureForTest(t, 8, 2, 4)
	out := t.TempDir()
	stageSets := []string{"exact_global_top_k", "partition_oracle"}
	for _, stages := range stageSets {
		if err := runWithHermeticProvenance(t, []string{
			"-dataset", dataset,
			"-partitions", "4",
			"-probes", "1",
			"-overlap", "0",
			"-top-k", "2",
			"-stages", stages,
			"-format", "json",
			"-out", out,
		}, io.Discard); err != nil {
			t.Fatal(err)
		}
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 4 {
		t.Fatalf("stage-set identity artifacts=%d want 4 without overwrite", len(entries))
	}
	first := artifactBasenameForFixture(t, dataset, runResult{
		Seed:       1,
		Partitions: 4,
		Probes:     1,
		TopK:       2,
		Stages:     stageResultsForSet(stageSets[0]),
	})
	second := artifactBasenameForFixture(t, dataset, runResult{
		Seed:       1,
		Partitions: 4,
		Probes:     1,
		TopK:       2,
		Stages:     stageResultsForSet(stageSets[1]),
	})
	if first == second {
		t.Fatalf("stage-set identities collide: %q", first)
	}
	for _, base := range []string{first, second} {
		for _, ext := range []string{".json", ".md"} {
			if _, err := os.Stat(filepath.Join(out, base+ext)); err != nil {
				t.Fatalf("missing stage-set artifact %s%s: %v", base, ext, err)
			}
		}
	}
}

func TestRunWithExplicitProvenanceOutsideGitCheckout(t *testing.T) {
	dataset := writeFixtureForTest(t, 9, 3, 4)
	out := t.TempDir()
	t.Chdir(t.TempDir())
	if err := runWithHermeticProvenance(t, []string{
		"-dataset", dataset,
		"-partitions", "3",
		"-probes", "3",
		"-overlap", "0",
		"-top-k", "9",
		"-stages", "exact_global_top_k",
		"-format", "json",
		"-out", out,
	}, io.Discard); err != nil {
		t.Fatal(err)
	}
	raw, err := os.ReadFile(filepath.Join(out, artifactBasenameForFixture(t, dataset, runResult{Seed: 1, Partitions: 3, Probes: 3, TopK: 9, Stages: stageResultsForSet("exact_global_top_k")})+".json"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := decodeResult(raw)
	if err != nil {
		t.Fatal(err)
	}
	if result.BaseSHA != strings.Repeat("a", 40) || result.HeadSHA != strings.Repeat("b", 40) {
		t.Fatalf("explicit provenance not preserved: base=%q head=%q", result.BaseSHA, result.HeadSHA)
	}
}

func TestCanonicalRunWritesJSONAndMarkdown(t *testing.T) {
	out := t.TempDir()
	var stdout bytes.Buffer
	if err := runWithHermeticProvenance(t, []string{"-dataset", fixturePath(t), "-partitions", "4", "-probes", "1,2,4", "-overlap", "0,0.20", "-top-k", "10", "-recall-target", "0.90", "-seed", "1", "-format", "json", "-out", out}, &stdout); err != nil {
		t.Fatal(err)
	}
	entries, err := os.ReadDir(out)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 12 {
		t.Fatalf("artifacts=%d want 12", len(entries))
	}
	raw, err := os.ReadFile(filepath.Join(out, artifactBasenameForFixture(t, fixturePath(t), runResult{Seed: 1, Partitions: 4, Probes: 4, Overlap: .2, TopK: 10})+".json"))
	if err != nil {
		t.Fatal(err)
	}
	result, err := decodeResult(raw)
	if err != nil {
		t.Fatal(err)
	}
	if result.Command[0] != "treedb_vector_partition_bench" || result.Metrics.MeasurementStatus != "simulation_not_measured" || result.Metrics.SelectedPartitions != 4 {
		t.Fatalf("artifact metadata=%+v", result)
	}
	var hnsw stageResult
	for _, stage := range result.Stages {
		if stage.Name == "treedb_partition_local_hnsw" {
			hnsw = stage
		}
	}
	if !hnsw.Available || hnsw.RouteKind != string(collections.VectorIndexSearchRouteExactHNSWSearchPackV1) || hnsw.SearchRouteHNSWSearchPack == 0 || hnsw.HNSWSearchPackFallbacks != 0 {
		t.Fatalf("HNSW stage evidence=%+v", hnsw)
	}
	for _, field := range []string{`"executed_searches": 0`, `"hnsw_search_pack_fallbacks": 0`} {
		if !bytes.Contains(raw, []byte(field)) {
			t.Fatalf("artifact omits explicit zero HNSW evidence field %s", field)
		}
	}
	md, err := os.ReadFile(filepath.Join(out, artifactBasenameForFixture(t, fixturePath(t), runResult{Seed: 1, Partitions: 4, Probes: 4, Overlap: .2, TopK: 10})+".md"))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(md), "Simulation only; not production Raft evidence.") {
		t.Fatal("missing simulation disclaimer")
	}
	if !strings.Contains(string(md), "exact_hnsw_search_pack_v1") || !strings.Contains(string(md), "cached=") {
		t.Fatal("missing separately attributed HNSW route/cache evidence")
	}
}

func TestResultDecoderRejectsUnknownVersionAndTrailingValue(t *testing.T) {
	r := runResult{SchemaVersion: 99, ResultKind: "simulation_only", Stages: []stageResult{{Method: "x"}}, Metrics: metricsV1{MeasurementStatus: "simulation_not_measured"}}
	b, err := json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeResult(b); err == nil {
		t.Fatal("accepted unknown schema")
	}
	r.SchemaVersion = 1
	b, err = json.Marshal(r)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeResult(append(b, []byte("{}")...)); err == nil {
		t.Fatal("accepted trailing result")
	}
}

func TestValidateResultRejectsNonFiniteMetrics(t *testing.T) {
	r := runResult{SchemaVersion: 1, ResultKind: "simulation_only", Stages: []stageResult{{RecallAtK: math.NaN()}}}
	if err := validateResult(r); err == nil {
		t.Fatal("accepted nonfinite metric")
	}
}

func TestHNSWEvidenceJSONIncludesExplicitZeroCounters(t *testing.T) {
	raw, err := json.Marshal(stageResult{
		Name:      "treedb_partition_local_hnsw",
		Method:    "test",
		Enabled:   true,
		Available: true,
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, field := range []string{
		`"searches":0`,
		`"executed_searches":0`,
		`"cached_searches":0`,
		`"search_route_hnsw_search_pack":0`,
		`"hnsw_search_pack_active":0`,
		`"hnsw_search_pack_fallbacks":0`,
	} {
		if !bytes.Contains(raw, []byte(field)) {
			t.Fatalf("explicit zero field %s absent from %s", field, raw)
		}
	}
}

func TestValidateResultRequiresExactSHASeedAndMemoryEvidence(t *testing.T) {
	r := runResult{
		SchemaVersion:      schemaVersion,
		ResultKind:         "simulation_only",
		BaseSHA:            strings.Repeat("a", 40),
		HeadSHA:            strings.Repeat("b", 40),
		Dataset:            fixtureManifest{Seed: 1, Checksum: strings.Repeat("c", 64)},
		Seed:               1,
		MemoryBudgetBytes:  1024,
		ModeledPeakBytes:   512,
		MemoryBudgetScope:  memoryBudgetScope,
		GOMAXPROCS:         1,
		GoMemoryLimitBytes: 1,
		Stages:             []stageResult{{Name: "exact_global_top_k", Method: "test", Enabled: true, Available: true}},
		Metrics:            metricsV1{MeasurementStatus: "simulation_not_measured"},
	}
	if err := validateResult(r); err != nil {
		t.Fatalf("valid result rejected: %v", err)
	}
	for _, mutate := range []func(*runResult){
		func(result *runResult) { result.BaseSHA = "abcdef0" },
		func(result *runResult) { result.HeadSHA = strings.Repeat("g", 40) },
		func(result *runResult) { result.Dataset.Checksum = "not-a-checksum" },
		func(result *runResult) { result.Seed++ },
		func(result *runResult) { result.ModeledPeakBytes = result.MemoryBudgetBytes + 1 },
		func(result *runResult) { result.GOMAXPROCS = 0 },
		func(result *runResult) { result.GoMemoryLimitBytes = 0 },
	} {
		bad := r
		mutate(&bad)
		if err := validateResult(bad); err == nil {
			t.Fatalf("accepted invalid result: %+v", bad)
		}
	}
}
