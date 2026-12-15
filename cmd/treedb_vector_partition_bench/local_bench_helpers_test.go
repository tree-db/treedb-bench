package main

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"treedb.dev/collections"
	"treedb.dev/collections/vectorpartition"
	backenddb "treedb.dev/engine/db"
)

func testM8QualificationGitCheckoutV1(t *testing.T, root string) (string, string) {
	t.Helper()
	root, err := m8CanonicalPathV1(root)
	if err != nil {
		t.Fatal(err)
	}
	source := filepath.Join(root, "source")
	if err := os.MkdirAll(source, 0o755); err != nil {
		t.Fatal(err)
	}
	runGit := func(args ...string) {
		t.Helper()
		command := exec.Command("git", args...)
		command.Dir = source
		if output, err := command.CombinedOutput(); err != nil {
			t.Fatalf("git %v: %v: %s", args, err, output)
		}
	}
	runGit("init", "-q")
	runGit("config", "user.name", "M8 Test")
	runGit("config", "user.email", "m8@example.invalid")
	if err := os.WriteFile(filepath.Join(source, "tracked.txt"), []byte("clean\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	runGit("add", "tracked.txt")
	runGit("commit", "-qm", "initial")
	headRaw, err := exec.Command("git", "-C", source, "rev-parse", "HEAD").Output()
	if err != nil {
		t.Fatal(err)
	}
	return source, strings.TrimSpace(string(headRaw))
}

func testM8QualificationRetainedDescriptorV1(t *testing.T, dir, head string, fixture fixtureManifest, variantID, assignment string, ratio float64, sourceID ...func(int) string) m3VariantDescriptorV1 {
	return testM8QualificationRetainedDescriptorWithShardPlanV1(t, dir, head, fixture, variantID, assignment, ratio, vectorpartition.ShardPlanV1{}, sourceID...)
}

// testM8QualificationRetainedDescriptorWithShardPlanV1 is the plan-aware form
// of the retained-asset fixture. A byte-bounded record is created before the
// build identity and manifest policy, so all three bindings are published as a
// single self-consistent retained source.
func testM8QualificationRetainedDescriptorWithShardPlanV1(t *testing.T, dir, head string, fixture fixtureManifest, variantID, assignment string, ratio float64, shardPlan vectorpartition.ShardPlanV1, sourceID ...func(int) string) m3VariantDescriptorV1 {
	return testM8QualificationRetainedDescriptorWithShardPlanAndPartitionerV1(t, dir, head, fixture, variantID, assignment, ratio, shardPlan, vectorpartition.ReferencePartitioner{}, false, sourceID...)
}

func testM8QualificationRetainedDescriptorWithShardPlanAndPartitionerV1(t *testing.T, dir, head string, fixture fixtureManifest, variantID, assignment string, ratio float64, shardPlan vectorpartition.ShardPlanV1, partitioner vectorpartition.Partitioner, graphHomes bool, sourceID ...func(int) string) m3VariantDescriptorV1 {
	t.Helper()
	const partitions = 16
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	vectors := fixtureVectors(fixture)
	input := make([]vectorpartition.Vector, len(vectors))
	valuesByID := make(map[string][]float64, len(vectors))
	for i := range vectors {
		id := fmt.Sprintf("doc-%06d", i)
		if len(sourceID) != 0 {
			id = sourceID[0](i)
		}
		input[i] = vectorpartition.Vector{ID: id, Values: vectors[i]}
		valuesByID[id] = vectors[i]
	}
	partition := vectorpartition.DefaultConfig()
	partition.Partitions, partition.Seed, partition.MaxDistanceWork = partitions, fixture.Seed, 20_000_000_000
	artifact, err := vectorpartition.BuildWithPartitioner(input, partition, vectorpartition.Source{SourceID: "qualification-test:" + fixture.Checksum}, partitioner)
	if err != nil {
		t.Fatal(err)
	}
	graphArtifact := artifact
	if assignment == partitionAssignmentStableIDHashV1 {
		artifact, err = vectorpartition.BuildStableIDHashBaseline(artifact)
		if err != nil {
			t.Fatal(err)
		}
	}
	capacity, err := m3OverlapCapacityForPlanV1(shardPlan, artifact, ratio)
	if err != nil {
		t.Fatal(err)
	}
	overlap, err := vectorpartition.BuildOverlap(artifact, vectorpartition.OverlapConfig{Ratio: ratio, Capacity: capacity, RequireExact: true})
	if err != nil {
		t.Fatal(err)
	}
	if shardPlan != (vectorpartition.ShardPlanV1{}) {
		overlap, err = vectorpartition.PackDomainMembershipsV1(shardPlan, overlap)
		if err != nil {
			t.Fatal(err)
		}
	}
	if assignment == partitionAssignmentStableIDHashV1 {
		artifact.Backend = "stable_id_hash_baseline_v1"
	} else {
		artifact.Backend = fmt.Sprintf("kahip_python_3.25_eco_symmetrized_v1_seed_%d", fixture.Seed)
	}
	var packing *vectorpartition.HomePackingReceiptV1
	if graphHomes {
		// Persistence protocol fixture, not native KaHIP evidence: rotate every
		// pack label so an accidental return to ordinal striping is observable.
		for i := range overlap.Memberships {
			m := &overlap.Memberships[i]
			m.Partition = m.Partition/shardPlan.PacksPerDomain*shardPlan.PacksPerDomain + (m.Partition+1)%shardPlan.PacksPerDomain
		}
		sort.Slice(overlap.Memberships, func(i, j int) bool {
			left, right := overlap.Memberships[i], overlap.Memberships[j]
			return left.VectorOrdinal < right.VectorOrdinal || left.VectorOrdinal == right.VectorOrdinal && left.Partition < right.Partition
		})
		overlap.Loads = make([]int, shardPlan.Partitions)
		homes := make([]int, shardPlan.Vectors)
		for _, m := range overlap.Memberships {
			overlap.Loads[m.Partition]++
			if m.Home {
				homes[m.VectorOrdinal] = m.Partition
			}
		}
		parentSHA, err := vectorpartition.Digest(artifact)
		if err != nil {
			t.Fatal(err)
		}
		request, err := json.Marshal(struct {
			Kind   string                      `json:"kind"`
			Parent vectorpartition.Artifact    `json:"parent"`
			Plan   vectorpartition.ShardPlanV1 `json:"plan"`
		}{vectorpartition.HomePackingPolicyV1, artifact, shardPlan})
		if err != nil {
			t.Fatal(err)
		}
		homeBytes, err := json.Marshal(homes)
		if err != nil {
			t.Fatal(err)
		}
		packing = &vectorpartition.HomePackingReceiptV1{Policy: vectorpartition.HomePackingPolicyV1, ParentSHA256: parentSHA, RequestSHA256: m0SHA256V1(request), HomesSHA256: m0SHA256V1(homeBytes)}
		if err := vectorpartition.ValidateHomePackingV1(shardPlan, artifact, homes, *packing); err != nil {
			t.Fatal(err)
		}
	}
	shardGenerationRaw, shardGenerationDigest, err := m3ShardGenerationRecordV1(shardPlan, ratio, overlap, packing)
	if err != nil {
		t.Fatal(err)
	}
	artifactDigest, err := vectorpartition.Digest(artifact)
	if err != nil {
		t.Fatal(err)
	}
	graphDigest, err := vectorpartition.Digest(graphArtifact)
	if err != nil {
		t.Fatal(err)
	}
	if assignment == partitionAssignmentGraphV1 {
		graphDigest = artifactDigest
	}
	graphBuildDigest, err := m3GraphBuildSHA256V1(graphArtifact)
	if err != nil {
		t.Fatal(err)
	}
	if err := backenddb.SaveFormatConfig(dir, backenddb.FormatConfig{RequiredFeatures: []string{backenddb.RequiredFeatureCommandWALV1}}); err != nil {
		t.Fatal(err)
	}
	db, err := backenddb.Open(backenddb.Options{Dir: dir, DisableBackgroundPrune: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	meta := partitionCollectionMeta(m3BenchmarkCollection, fixture.Dimensions)
	manager := collections.NewCollectionManager(db)
	if _, err := manager.CreateCollection(meta); err != nil {
		t.Fatal(err)
	}
	col, err := manager.OpenCollection(m3BenchmarkCollection)
	if err != nil {
		t.Fatal(err)
	}
	if len(sourceID) == 0 {
		if err := insertM3SourceRows(col, vectors); err != nil {
			t.Fatal(err)
		}
	} else {
		ids := make([][]byte, len(vectors))
		documents := make([][]byte, len(vectors))
		for i := range vectors {
			raw, err := json.Marshal(struct {
				TimeUS    int64     `json:"time_us"`
				Embedding []float32 `json:"embedding"`
			}{TimeUS: int64(i + 1), Embedding: m3Float32Vector(vectors[i])})
			if err != nil {
				t.Fatal(err)
			}
			ids[i], documents[i] = []byte(sourceID[0](i)), raw
		}
		if _, err := col.InsertBatch(ids, documents); err != nil {
			t.Fatal(err)
		}
	}
	if err := col.Flush(); err != nil {
		t.Fatal(err)
	}
	if status, err := col.RebuildVectorIndex(partitionHNSWIndex); err != nil || !status.Loaded {
		t.Fatalf("rebuild source index: status=%+v err=%v", status, err)
	}
	source, sourceRows, err := col.VectorPartitionSourceOrdinalsV1(partitionHNSWIndex)
	if err != nil {
		t.Fatal(err)
	}
	sourceOrdinalDigest, err := m3SourceOrdinalDigestV1(sourceRows)
	if err != nil {
		t.Fatal(err)
	}
	sourceOrdinals, err := m3SourceOrdinalsByArtifactID(artifact, sourceRows)
	if err != nil {
		t.Fatal(err)
	}
	routerConfig := vectorpartition.DefaultRouterConfigV1()
	routerConfig.Seed = fixture.Seed
	partitionConfig := partition
	descriptor := m3VariantDescriptorV1{SchemaVersion: 6, ResultKind: "m3_persistent_variant_descriptor_v6", FixtureChecksum: fixture.Checksum, ExecutableSHA256: strings.Repeat("e", 64), BaseSHA: head, HeadSHA: head, VariantID: variantID, AssignmentBasis: assignment, OverlapRatio: ratio, ArtifactSHA256: artifactDigest, GraphArtifactSHA256: graphDigest, GraphBuildSHA256: graphBuildDigest, ArtifactBackend: artifact.Backend, Source: artifact.Source, DatabaseDirectory: dir, IndexDefinitionDigest: collections.VectorIndexDefinitionDigestV1(meta.VectorIndexes[0]), PartitionHNSWM: partitionLocalHNSWDefaultM, PartitionHNSWEfC: partitionLocalHNSWDefaultEfC, PartitionConfig: partitionConfig, PartitionMaxDistanceWork: partitionConfig.MaxDistanceWork, RouterMaxScalarWork: 20_000_000_000, RouterConfig: routerConfig, M3MaxBenchmarkVisits: 400_000_000, Capacity: overlap.Capacity, OverlapRequested: overlap.Budget, OverlapUseful: overlap.Useful, OverlapFiller: overlap.Filler, EdgeCutBefore: overlap.EdgeCutBefore, EdgeCutAfter: overlap.EdgeCutAfter, ShardPlan: shardPlan, ShardGenerationDigest: shardGenerationDigest, ShardGenerationBytes: uint64(len(shardGenerationRaw))}
	if assignment == partitionAssignmentGraphV1 && strings.HasPrefix(artifact.Backend, "kahip_python_") {
		descriptor.KaHIPPythonSHA256 = m8QualificationKaHIPPythonSHA256V1
		descriptor.KaHIPAdapterSHA256 = kahipAdapterSHA256
		if packing != nil {
			descriptor.KaHIPAdapterSHA256 = kahipHomePackingAdapterSHA256
		}
	}
	descriptor.SourceOrdinalDigest = sourceOrdinalDigest
	descriptor.BuildIdentityDigest, err = m3VariantBuildIdentityDigestV1(descriptor)
	if err != nil {
		t.Fatal(err)
	}
	generation := source.Generation + 1
	manifest, _, err := m3BuildingManifest(*meta, source, artifact, overlap, sourceOrdinals, generation, descriptor.BuildIdentityDigest)
	if err != nil {
		t.Fatal(err)
	}
	routerVectors := make([][]float64, len(artifact.IDs))
	for ordinal, id := range artifact.IDs {
		routerVectors[ordinal] = valuesByID[id]
	}
	routerPartitions, err := m3RouterPartitions(shardPlan, artifact, overlap, sourceOrdinals, routerVectors)
	if err != nil {
		t.Fatal(err)
	}
	fileID, err := m3PartitionAssetFileID(generation)
	if err != nil {
		t.Fatal(err)
	}
	inputs := make([]collections.VectorPartitionSearchAssetV1, len(overlap.Loads))
	for partition := range inputs {
		inputs[partition] = collections.VectorPartitionSearchAssetV1{Source: source, Generation: generation, PartitionID: uint32(partition), Dimensions: fixture.Dimensions}
	}
	assets, resources, err := col.MaterializeVectorPartitionLocalSearchAssetsV1(partitionHNSWIndex, manifest, fileID, inputs)
	if err != nil {
		t.Fatal(err)
	}
	if resources != nil {
		resources.Release()
	}
	manifest.Assets = assets
	manifest.Canonicalize()
	if err := col.PublishVectorPartitionManifestV1(manifest, nil); err != nil {
		t.Fatal(err)
	}
	routerFileID, err := m3RouterAssetFileID(generation)
	if err != nil {
		t.Fatal(err)
	}
	routerBuild, err := col.BuildAndPublishVectorPartitionRouterV1(context.Background(), manifest, routerPartitions, collections.VectorPartitionRouterBuildOptionsV1{Config: routerConfig, AssetFileID: routerFileID, AssetPartID: uint64(len(overlap.Loads)) + 1, M: partitionHNSWDegree, EfConstruction: 128, EfSearch: 128})
	if err != nil {
		t.Fatal(err)
	}
	if routerBuild.Generation != generation {
		t.Fatalf("router generation=%d want %d", routerBuild.Generation, generation)
	}
	router, _, err := col.OpenVectorPartitionRouterV1(partitionHNSWIndex)
	if err != nil {
		t.Fatal(err)
	}
	routerStatus := router.Status()
	if err := router.Close(); err != nil {
		t.Fatal(err)
	}
	var persistent uint64
	for _, asset := range routerStatus.Manifest.Assets {
		persistent += asset.Bytes
	}
	persistent += routerStatus.Manifest.RouterAsset.Bytes
	descriptor.ManifestIntegrity, descriptor.ReadySetDigest = routerStatus.Manifest.IntegrityDigest, routerStatus.Manifest.ReadySetDigest
	descriptor.RouterAssetChecksum, descriptor.RouterModelDigest = routerStatus.Manifest.RouterAsset.Checksum, routerStatus.ModelDigest
	descriptor.SourceGeneration, descriptor.SourceChecksum, descriptor.SourceSchemaHash, descriptor.SourceRows = routerStatus.Manifest.SourceGeneration, routerStatus.Manifest.SourceChecksum, routerStatus.Manifest.SourceSchemaHash, routerStatus.Manifest.SourceRowCount
	descriptor.PartitionGeneration, descriptor.RouterGeneration, descriptor.Partitions = routerStatus.Manifest.Generation, routerStatus.Manifest.RouterGeneration, routerStatus.Manifest.PartitionCount
	descriptor.OverlapPolicy, descriptor.OverlapRealized, descriptor.OverlapRejected = routerStatus.Manifest.BalancePolicy, overlap.Used, overlap.Unspent
	totalCapacity, err := m3TotalMembershipCapacityV1(descriptor.Capacity, int(descriptor.Partitions), descriptor.ShardPlan)
	if err != nil {
		t.Fatal(err)
	}
	descriptor.OverlapUnusedCapacity = int(totalCapacity) - int(descriptor.SourceRows) - descriptor.OverlapRealized
	descriptor.PartitionLoads = append([]int(nil), overlap.Loads...)
	descriptor.OverlapMemberships, descriptor.RouterRepresentatives, descriptor.PersistentAssetBytes = len(routerStatus.Manifest.OverlapMemberships), uint64(len(routerStatus.Manifest.Representatives)), persistent
	if err := validateM3VariantDescriptorV1(descriptor); err != nil {
		t.Fatalf("descriptor: %v: %+v", err, descriptor)
	}
	if err := m3DescriptorMatchesManifestV1(descriptor, fixture, routerStatus.Manifest, routerStatus.ModelDigest, routerStatus.Config); err != nil {
		t.Fatal(err)
	}
	if err := m3WriteShardGenerationRecordV1(dir, shardGenerationRaw, shardGenerationDigest); err != nil {
		t.Fatal(err)
	}
	if err := m3WriteVariantDescriptorV1(dir, descriptor); err != nil {
		t.Fatal(err)
	}
	return descriptor
}
