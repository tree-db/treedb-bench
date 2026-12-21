package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"math"
	"math/rand"
	"os"
	"path/filepath"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"time"

	treedb "treedb.dev"
)

const SchemaVersion = "auto_compression/v1"

type ActivationLabel string

const (
	ActivationLegacyControl   ActivationLabel = "legacy_control"
	ActivationStagedCandidate ActivationLabel = "staged_candidate"
	ActivationEnabledDefault  ActivationLabel = "enabled_default"
)

type WorkloadKind string

const (
	WorkloadShortRepeatedText WorkloadKind = "short_repeated_text"
	WorkloadLargeRepeatedText WorkloadKind = "large_repeated_text"
	WorkloadFloatVectors      WorkloadKind = "float_vectors"
	WorkloadSeededRandom      WorkloadKind = "seeded_random"
	WorkloadMixed             WorkloadKind = "mixed"
	WorkloadPhaseChanging     WorkloadKind = "phase_changing"
	WorkloadManifestRecords   WorkloadKind = "manifest_records"
	WorkloadManifestRestore   WorkloadKind = "manifest_restore"
)

type WorkloadRecord struct {
	Key   []byte `json:"key"`
	Value []byte `json:"value"`
}

type ManifestWorkload struct {
	ID              string       `json:"id"`
	Kind            WorkloadKind `json:"kind"`
	InputLabel      string       `json:"input_label"`
	RecordsFile     string       `json:"records_file,omitempty"`
	RestoreIdentity string       `json:"restore_identity,omitempty"`
	SourcePath      string       `json:"source_path,omitempty"`  // relocation-only; excluded from identity digest
	RestoredDir     string       `json:"restored_dir,omitempty"` // relocation-only; excluded from identity digest
	ExpectedDigest  string       `json:"expected_digest,omitempty"`
	RecordCount     int          `json:"record_count,omitempty"`
	Seed            int64        `json:"seed,omitempty"`
	TrainCount      int          `json:"train_count,omitempty"`
	HoldoutCount    int          `json:"holdout_count,omitempty"`
	Partition       string       `json:"partition,omitempty"`
}

type InputManifest struct {
	SchemaVersion string             `json:"schema_version"`
	Name          string             `json:"name"`
	Profile       string             `json:"profile,omitempty"`
	DurabilityACK string             `json:"durability_ack,omitempty"`
	Seed          int64              `json:"seed,omitempty"`
	Workloads     []ManifestWorkload `json:"workloads"`
}

// NormalizeInputIdentity computes a relocation-independent SHA-256 identity
// digest for a workload entry (ignoring SourcePath and RestoredDir).
func NormalizeInputIdentity(w ManifestWorkload) string {
	type canonical struct {
		ID              string       `json:"id"`
		Kind            WorkloadKind `json:"kind"`
		InputLabel      string       `json:"input_label"`
		RestoreIdentity string       `json:"restore_identity"`
		ExpectedDigest  string       `json:"expected_digest"`
		RecordCount     int          `json:"record_count"`
		Seed            int64        `json:"seed"`
		TrainCount      int          `json:"train_count"`
		HoldoutCount    int          `json:"holdout_count"`
		Partition       string       `json:"partition"`
	}
	b, _ := json.Marshal(canonical{
		ID:              w.ID,
		Kind:            w.Kind,
		InputLabel:      w.InputLabel,
		RestoreIdentity: w.RestoreIdentity,
		ExpectedDigest:  w.ExpectedDigest,
		RecordCount:     w.RecordCount,
		Seed:            w.Seed,
		TrainCount:      w.TrainCount,
		HoldoutCount:    w.HoldoutCount,
		Partition:       w.Partition,
	})
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

type CodecControlSpec struct {
	ID                  string          `json:"id"`
	ActivationLabel     ActivationLabel `json:"activation_label"`
	Geometry            string          `json:"geometry"` // "fixed" or "best_eligible"
	Compression         string          `json:"compression"`
	BlockCodec          string          `json:"block_codec"`
	DictTrainBytes      int             `json:"dict_train_bytes"`
	Profile             string          `json:"profile"`
	DurabilityACK       string          `json:"durability_ack"`
	IsFixedFrameReceipt bool            `json:"is_fixed_frame_receipt,omitempty"`
}

// ObservedPathway captures the 5 shared bounded counters from #662/#663/#666/#667
// plus observed physical tags, evidence provenance, and fallback status.
type ObservedPathway struct {
	EvidenceSource   string `json:"evidence_source,omitempty"` // "stats", "synthetic", or "unavailable"
	PathwayLabel     string `json:"pathway_label,omitempty"`
	DominantCodec    string `json:"dominant_codec,omitempty"`
	PhysicalTag      string `json:"physical_tag,omitempty"`
	FallbackDetected bool   `json:"fallback_detected"`
	AutoDecisions    uint64 `json:"auto_decisions"`
	CodecSwitches    uint64 `json:"codec_switches"`
	DictRotations    uint64 `json:"dict_rotations"`
	HoldEntries      uint64 `json:"hold_entries"`
	ProbeAttempts    uint64 `json:"probe_attempts"`
}

type CellReceipt struct {
	SchemaVersion        string            `json:"schema_version"`
	CellID               string            `json:"cell_id"`
	WorkloadID           string            `json:"workload_id"`
	ControlID            string            `json:"control_id"`
	ActivationLabel      ActivationLabel   `json:"activation_label"`
	Synthetic            bool              `json:"synthetic,omitempty"`
	IsFixedFrameReceipt  bool              `json:"is_fixed_frame_receipt,omitempty"`
	BenchCommit          string            `json:"bench_commit"`
	EngineCommit         string            `json:"engine_commit"`
	EngineModuleVersion  string            `json:"engine_module_version"`
	GoVersion            string            `json:"go_version"`
	CPUs                 int               `json:"cpus"`
	Concurrency          int               `json:"concurrency"`
	Seed                 int64             `json:"seed"`
	RecordOrder          string            `json:"record_order"`
	Profile              string            `json:"profile"`
	DurabilityACK        string            `json:"durability_ack"`
	Flags                []string          `json:"flags,omitempty"`
	EffectiveOptions     map[string]string `json:"effective_options"`
	RequestedCodec       string            `json:"requested_codec,omitempty"`
	InputLabel           string            `json:"input_label"`
	InputManifestDigest  string            `json:"input_manifest_digest"`
	LogicalSourceDigest  string            `json:"logical_source_digest"`
	RestoreIdentity      string            `json:"restore_identity,omitempty"`
	TrainBoundary        int               `json:"train_boundary"`
	HoldoutBoundary      int               `json:"holdout_boundary"`
	OutputDirRel         string            `json:"output_dir_rel"`
	LogicalOutputDigest  string            `json:"logical_output_digest"`
	PhysicalBytes        int64             `json:"physical_bytes"`
	VlogAuditBytes       int64             `json:"vlog_audit_bytes"`
	VlogAuditPresent     bool              `json:"vlog_audit_present"`
	RecordCount          int               `json:"record_count"`
	WriteWallMS          float64           `json:"write_wall_ms"`
	CloseWallMS          float64           `json:"close_wall_ms"`
	ReadWallMS           float64           `json:"read_wall_ms"`
	ReopenWallMS         float64           `json:"reopen_wall_ms"`
	AllocBytes           uint64            `json:"alloc_bytes"`
	RuntimeSysBytes      uint64            `json:"runtime_sys_bytes"`
	ExpectedSourceDigest string            `json:"expected_source_digest,omitempty"`
	CloseErr             string            `json:"close_err,omitempty"`
	ReadMismatch         bool              `json:"read_mismatch,omitempty"`
	StaleResult          bool              `json:"stale_result,omitempty"`
	ObservedPathway      ObservedPathway   `json:"observed_pathway"`
	Valid                bool              `json:"valid"`
	InvalidReasons       []string          `json:"invalid_reasons,omitempty"`
}

type Plan struct {
	SchemaVersion string             `json:"schema_version"`
	Suite         string             `json:"suite"`
	Seed          int64              `json:"seed"`
	BenchCommit   string             `json:"bench_commit"`
	EngineVersion string             `json:"engine_version"`
	Workloads     []ManifestWorkload `json:"workloads"`
	Controls      []CodecControlSpec `json:"controls"`
}

type WorkloadSummary struct {
	WorkloadID            string        `json:"workload_id"`
	InputLabel            string        `json:"input_label"`
	Comparable            bool          `json:"comparable"`
	RankingSuppressed     bool          `json:"ranking_suppressed"`
	SuppressReason        string        `json:"suppress_reason,omitempty"`
	TotalCells            int           `json:"total_cells"`
	ValidPublicCells      int           `json:"valid_public_cells"`
	FixedFrameReceipts    int           `json:"fixed_frame_receipts"`
	InvalidCells          int           `json:"invalid_cells"`
	InvalidCellIDs        []string      `json:"invalid_cell_ids,omitempty"`
	BestPublicControlID   string        `json:"best_public_control_id,omitempty"`
	BestPublicPhysBytes   int64         `json:"best_public_physical_bytes,omitempty"`
	RankedPublicControlID []string      `json:"ranked_public_control_ids,omitempty"`
	Cells                 []CellReceipt `json:"cells"`
}

type ComparisonSummary struct {
	SchemaVersion     string            `json:"schema_version"`
	Suite             string            `json:"suite"`
	GeneratedAtUTC    string            `json:"generated_at_utc"`
	Valid             bool              `json:"valid"`
	RankingSuppressed bool              `json:"ranking_suppressed"`
	InvalidCellCount  int               `json:"invalid_cell_count"`
	Workloads         []WorkloadSummary `json:"workloads"`
	Errors            []string          `json:"errors,omitempty"`
}

func DefaultControls(profile, ack string) []CodecControlSpec {
	if profile == "" {
		profile = "durable"
	}
	if ack == "" {
		ack = "sync"
	}
	return []CodecControlSpec{
		{ID: "default_auto", ActivationLabel: ActivationEnabledDefault, Geometry: "best_eligible", Compression: "auto", BlockCodec: "auto", DictTrainBytes: 0, Profile: profile, DurabilityACK: ack},
		{ID: "legacy_control", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "block", BlockCodec: "snappy", DictTrainBytes: -1, Profile: profile, DurabilityACK: ack},
		{ID: "explicit_off", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "off", BlockCodec: "auto", DictTrainBytes: -1, Profile: profile, DurabilityACK: ack},
		{ID: "block_snappy", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "block", BlockCodec: "snappy", DictTrainBytes: -1, Profile: profile, DurabilityACK: ack},
		{ID: "block_lz4", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "block", BlockCodec: "lz4", DictTrainBytes: -1, Profile: profile, DurabilityACK: ack},
		{ID: "block_minlz", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "block", BlockCodec: "minlz", DictTrainBytes: -1, Profile: profile, DurabilityACK: ack},
		{ID: "block_zstd", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "block", BlockCodec: "zstd", DictTrainBytes: -1, Profile: profile, DurabilityACK: ack},
		{ID: "dict_zstd", ActivationLabel: ActivationLegacyControl, Geometry: "fixed", Compression: "dict", BlockCodec: "zstd", DictTrainBytes: 1 << 20, Profile: profile, DurabilityACK: ack},
	}
}

func DefaultSmokeWorkloads(seed int64, records int) []ManifestWorkload {
	if records <= 0 {
		records = 64
	}
	train := records / 2
	holdout := records - train
	return []ManifestWorkload{
		{ID: "short_repeated_text", Kind: WorkloadShortRepeatedText, InputLabel: "short_repeated_text", RecordCount: records, Seed: seed, TrainCount: train, HoldoutCount: holdout, Partition: "smoke"},
		{ID: "large_repeated_text", Kind: WorkloadLargeRepeatedText, InputLabel: "large_repeated_text", RecordCount: records, Seed: seed + 1, TrainCount: train, HoldoutCount: holdout, Partition: "smoke"},
		{ID: "float_vectors", Kind: WorkloadFloatVectors, InputLabel: "float_vectors", RecordCount: records, Seed: seed + 2, TrainCount: train, HoldoutCount: holdout, Partition: "smoke"},
		{ID: "seeded_random", Kind: WorkloadSeededRandom, InputLabel: "seeded_random", RecordCount: records, Seed: seed + 3, TrainCount: train, HoldoutCount: holdout, Partition: "smoke"},
		{ID: "mixed", Kind: WorkloadMixed, InputLabel: "mixed", RecordCount: records, Seed: seed + 4, TrainCount: train, HoldoutCount: holdout, Partition: "smoke"},
		{ID: "phase_changing", Kind: WorkloadPhaseChanging, InputLabel: "phase_changing", RecordCount: records, Seed: seed + 5, TrainCount: train, HoldoutCount: holdout, Partition: "smoke"},
	}
}

func BuildPlan(suite string, seed int64, records int, profile, ack string, manifest *InputManifest) Plan {
	var workloads []ManifestWorkload
	if manifest != nil && len(manifest.Workloads) > 0 {
		workloads = append(workloads, manifest.Workloads...)
		if profile == "" {
			profile = manifest.Profile
		}
		if ack == "" {
			ack = manifest.DurabilityACK
		}
		if seed == 0 && manifest.Seed != 0 {
			seed = manifest.Seed
		}
	} else {
		workloads = DefaultSmokeWorkloads(seed, records)
	}
	return Plan{
		SchemaVersion: SchemaVersion,
		Suite:         suite,
		Seed:          seed,
		BenchCommit:   buildVCSRevision(),
		EngineVersion: buildModuleVersion("treedb.dev"),
		Workloads:     workloads,
		Controls:      DefaultControls(profile, ack),
	}
}

func GenerateWorkload(w ManifestWorkload) []WorkloadRecord {
	n := w.RecordCount
	if n <= 0 {
		n = 64
	}
	rng := rand.New(rand.NewSource(w.Seed))
	recs := make([]WorkloadRecord, 0, n)
	for i := 0; i < n; i++ {
		key := []byte(fmt.Sprintf("%s/%06d", w.ID, i))
		var val []byte
		switch w.Kind {
		case WorkloadShortRepeatedText:
			val = bytes.Repeat([]byte(fmt.Sprintf("short-text-%02d ", i%4)), 8)
		case WorkloadLargeRepeatedText:
			val = bytes.Repeat([]byte(fmt.Sprintf("large-structured-log-entry-%03d alpha=1 beta=2 gamma=3\n", i%8)), 64)
		case WorkloadFloatVectors:
			buf := make([]byte, 32*4)
			for j := 0; j < 32; j++ {
				bits := math.Float32bits(float32(rng.NormFloat64()))
				buf[j*4+0] = byte(bits)
				buf[j*4+1] = byte(bits >> 8)
				buf[j*4+2] = byte(bits >> 16)
				buf[j*4+3] = byte(bits >> 24)
			}
			val = buf
		case WorkloadSeededRandom:
			buf := make([]byte, 512)
			_, _ = rng.Read(buf)
			val = buf
		case WorkloadPhaseChanging:
			if i < n/2 {
				val = bytes.Repeat([]byte(fmt.Sprintf("phase-a-repeated-%02d ", i%4)), 32)
			} else {
				buf := make([]byte, 512)
				_, _ = rng.Read(buf)
				val = buf
			}
		default: // WorkloadMixed
			switch i % 3 {
			case 0:
				val = bytes.Repeat([]byte(fmt.Sprintf("mixed-text-%02d ", i%5)), 16)
			case 1:
				buf := make([]byte, 256)
				_, _ = rng.Read(buf)
				val = buf
			default:
				val = bytes.Repeat([]byte{byte(i % 16), 0x00, 0xaa, 0x55}, 64)
			}
		}
		recs = append(recs, WorkloadRecord{Key: key, Value: val})
	}
	return recs
}

func DigestRecords(recs []WorkloadRecord) string {
	sorted := make([]WorkloadRecord, len(recs))
	copy(sorted, recs)
	sort.Slice(sorted, func(i, j int) bool {
		return bytes.Compare(sorted[i].Key, sorted[j].Key) < 0
	})
	h := sha256.New()
	for _, r := range sorted {
		var lenBuf [8]byte
		kl := uint64(len(r.Key))
		vl := uint64(len(r.Value))
		for b := 0; b < 8; b++ {
			lenBuf[b] = byte(kl >> (b * 8))
		}
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(r.Key)
		for b := 0; b < 8; b++ {
			lenBuf[b] = byte(vl >> (b * 8))
		}
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write(r.Value)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func DigestRecordOrder(recs []WorkloadRecord) string {
	h := sha256.New()
	for _, r := range recs {
		_, _ = h.Write(r.Key)
		_, _ = h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))
}

func LoadRecordsFile(path string) ([]WorkloadRecord, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var recs []WorkloadRecord
	if err := json.Unmarshal(b, &recs); err != nil {
		return nil, fmt.Errorf("parse records %s: %w", path, err)
	}
	return recs, nil
}

// ResolveWorkloadRecords loads frozen records from w.RecordsFile when provided,
// rejects unsupported manifest_restore entries lacking records_file, or generates
// deterministic built-in workload records.
func ResolveWorkloadRecords(w ManifestWorkload, manifestBase string) ([]WorkloadRecord, error) {
	if w.RecordsFile != "" {
		path := w.RecordsFile
		if !filepath.IsAbs(path) && manifestBase != "" {
			path = filepath.Join(manifestBase, path)
		}
		return LoadRecordsFile(path)
	}
	if w.Kind == WorkloadManifestRestore {
		return nil, fmt.Errorf("workload %s: manifest_restore requires records_file (direct DB restore loading is not implemented)", w.ID)
	}
	if w.Kind == WorkloadManifestRecords {
		return nil, fmt.Errorf("workload %s: manifest_records requires records_file", w.ID)
	}
	switch w.Kind {
	case WorkloadShortRepeatedText, WorkloadLargeRepeatedText, WorkloadFloatVectors,
		WorkloadSeededRandom, WorkloadMixed, WorkloadPhaseChanging:
		return GenerateWorkload(w), nil
	default:
		return nil, fmt.Errorf("workload %s: unsupported kind %q", w.ID, w.Kind)
	}
}

func LoadManifest(path string) (*InputManifest, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var m InputManifest
	if err := json.Unmarshal(b, &m); err != nil {
		return nil, fmt.Errorf("parse manifest %s: %w", path, err)
	}
	if len(m.Workloads) == 0 {
		return nil, errors.New("manifest has no workloads")
	}
	seen := make(map[string]struct{}, len(m.Workloads))
	for i, w := range m.Workloads {
		if strings.TrimSpace(w.ID) == "" {
			return nil, fmt.Errorf("manifest workload[%d] has empty id", i)
		}
		if w.ID == "." || w.ID == ".." || strings.ContainsAny(w.ID, "/\\\x00") || strings.TrimSpace(w.ID) != w.ID {
			return nil, fmt.Errorf("manifest workload[%d] id %q must be a single safe path segment", i, w.ID)
		}
		if _, dup := seen[w.ID]; dup {
			return nil, fmt.Errorf("manifest contains duplicate workload id %q", w.ID)
		}
		seen[w.ID] = struct{}{}
	}
	return &m, nil
}

// ValidateCell checks all single-cell invariants and returns updated copy.
func ValidateCell(c CellReceipt) CellReceipt {
	var reasons []string
	if c.CloseErr != "" {
		reasons = append(reasons, "close_failed: "+c.CloseErr)
	}
	if c.ReadMismatch {
		reasons = append(reasons, "read_mismatch")
	}
	if c.StaleResult {
		reasons = append(reasons, "stale_result")
	}
	if c.InputManifestDigest == "" {
		reasons = append(reasons, "missing_input_manifest_digest")
	}
	if c.LogicalSourceDigest == "" {
		reasons = append(reasons, "missing_logical_source_digest")
	}
	if c.ExpectedSourceDigest != "" && c.LogicalSourceDigest != "" {
		want := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(c.ExpectedSourceDigest)), "sha256:")
		got := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(c.LogicalSourceDigest)), "sha256:")
		if got != want {
			reasons = append(reasons, fmt.Sprintf("expected_source_digest_mismatch: want=%s got=%s", want, got))
		}
	}
	if c.LogicalOutputDigest == "" {
		reasons = append(reasons, "missing_logical_output_digest")
	}
	if c.ObservedPathway.FallbackDetected {
		reasons = append(reasons, "unexpected_fallback")
	}
	// Forced codec check: e.g. fallback posing as forced LZ4.
	if c.RequestedCodec != "" && c.RequestedCodec != "auto" && c.RequestedCodec != "off" {
		if c.ObservedPathway.DominantCodec != "" && !strings.EqualFold(c.ObservedPathway.DominantCodec, c.RequestedCodec) {
			reasons = append(reasons, fmt.Sprintf("forced_codec_mismatch: requested=%s observed=%s", c.RequestedCodec, c.ObservedPathway.DominantCodec))
		}
	}
	// Staged/enabled synthetic candidate routed through legacy path must be rejected
	// even if its output tag matches.
	if (c.ActivationLabel == ActivationStagedCandidate || c.ActivationLabel == ActivationEnabledDefault) &&
		c.ObservedPathway.PathwayLabel == string(ActivationLegacyControl) {
		reasons = append(reasons, "missed_activation: candidate routed through legacy_control pathway")
	}
	if !c.VlogAuditPresent {
		reasons = append(reasons, "missing_vlog_audit_bytes")
	}
	c.InvalidReasons = reasons
	c.Valid = len(reasons) == 0
	return c
}

// EvaluateSummary validates individual cells AND cross-cell comparability
// (input digest, restore identity, record order, durability, logical output digest).
// If any cell in a workload group is invalid, ranking is suppressed for that group.
func EvaluateSummary(suite string, cells []CellReceipt) ComparisonSummary {
	summary := ComparisonSummary{
		SchemaVersion:  SchemaVersion,
		Suite:          suite,
		GeneratedAtUTC: time.Now().UTC().Format(time.RFC3339),
		Valid:          true,
	}

	byWorkload := make(map[string][]CellReceipt)
	byInputLabel := make(map[string][]CellReceipt)
	for _, raw := range cells {
		c := ValidateCell(raw)
		byWorkload[c.WorkloadID] = append(byWorkload[c.WorkloadID], c)
		if c.InputLabel != "" {
			byInputLabel[c.InputLabel] = append(byInputLabel[c.InputLabel], c)
		}
	}

	// Cross-cell input label consistency check (same label must share identical source digest/order).
	mismatchedLabels := make(map[string]string)
	for label, group := range byInputLabel {
		if len(group) < 2 {
			continue
		}
		ref := group[0]
		for _, c := range group[1:] {
			if c.LogicalSourceDigest != ref.LogicalSourceDigest {
				mismatchedLabels[label] = "input_label_source_digest_mismatch"
				break
			}
			if c.InputManifestDigest != ref.InputManifestDigest {
				mismatchedLabels[label] = "input_label_manifest_digest_mismatch"
				break
			}
			if c.RestoreIdentity != ref.RestoreIdentity {
				mismatchedLabels[label] = "input_label_restore_identity_mismatch"
				break
			}
			if c.RecordOrder != ref.RecordOrder {
				mismatchedLabels[label] = "input_label_record_order_mismatch"
				break
			}
		}
	}

	workloadIDs := make([]string, 0, len(byWorkload))
	for id := range byWorkload {
		workloadIDs = append(workloadIDs, id)
	}
	sort.Strings(workloadIDs)

	for _, wid := range workloadIDs {
		group := byWorkload[wid]
		sort.Slice(group, func(i, j int) bool { return group[i].CellID < group[j].CellID })
		ws := WorkloadSummary{
			WorkloadID: wid,
			InputLabel: group[0].InputLabel,
			Comparable: true,
			TotalCells: len(group),
		}

		// Apply cross-cell label mismatch.
		if reason, bad := mismatchedLabels[ws.InputLabel]; bad {
			for i := range group {
				group[i].Valid = false
				group[i].InvalidReasons = append(group[i].InvalidReasons, reason)
			}
			ws.Comparable = false
			ws.SuppressReason = reason
		}

		// Cross-cell durability and logical output digest checks within workload.
		ref := group[0]
		for i := 1; i < len(group); i++ {
			if group[i].Profile != ref.Profile || group[i].DurabilityACK != ref.DurabilityACK {
				group[i].Valid = false
				group[i].InvalidReasons = append(group[i].InvalidReasons, "incomparable_durability")
				ws.Comparable = false
			}
			if group[i].LogicalOutputDigest != "" && ref.LogicalOutputDigest != "" &&
				group[i].LogicalOutputDigest != ref.LogicalOutputDigest {
				group[i].Valid = false
				group[i].InvalidReasons = append(group[i].InvalidReasons, "logical_output_digest_mismatch")
				ws.Comparable = false
			}
		}

		var publicValid []CellReceipt
		for _, c := range group {
			if !c.Valid {
				ws.InvalidCells++
				ws.InvalidCellIDs = append(ws.InvalidCellIDs, c.CellID)
				summary.InvalidCellCount++
				summary.Valid = false
				summary.Errors = append(summary.Errors, fmt.Sprintf("%s/%s: %s", wid, c.CellID, strings.Join(c.InvalidReasons, "; ")))
			} else if c.IsFixedFrameReceipt {
				// Fixed-frame receipts are retained separately and excluded from public-path denominators.
				ws.FixedFrameReceipts++
			} else {
				ws.ValidPublicCells++
				publicValid = append(publicValid, c)
			}
		}

		if ws.InvalidCells > 0 || !ws.Comparable {
			ws.RankingSuppressed = true
			if ws.SuppressReason == "" {
				ws.SuppressReason = "invalid_or_incomparable_cells"
			}
			summary.RankingSuppressed = true
		} else if len(publicValid) > 0 {
			sort.Slice(publicValid, func(i, j int) bool {
				if publicValid[i].PhysicalBytes != publicValid[j].PhysicalBytes {
					return publicValid[i].PhysicalBytes < publicValid[j].PhysicalBytes
				}
				return publicValid[i].WriteWallMS < publicValid[j].WriteWallMS
			})
			ws.BestPublicControlID = publicValid[0].ControlID
			ws.BestPublicPhysBytes = publicValid[0].PhysicalBytes
			for _, pv := range publicValid {
				ws.RankedPublicControlID = append(ws.RankedPublicControlID, pv.ControlID)
			}
		}
		ws.Cells = group
		summary.Workloads = append(summary.Workloads, ws)
	}
	return summary
}

type FailureInjection struct {
	DiscardClose bool
	ReadMismatch bool
	StaleResult  bool
}

func RunCell(outRoot string, w ManifestWorkload, recs []WorkloadRecord, ctrl CodecControlSpec, fi FailureInjection) CellReceipt {
	cellID := fmt.Sprintf("%s__%s", w.ID, ctrl.ID)
	relDir := filepath.Join("cells", cellID, "db")
	absDir := filepath.Join(outRoot, relDir)
	_ = os.RemoveAll(absDir)
	_ = os.MkdirAll(absDir, 0o755)

	sourceDigest := DigestRecords(recs)
	orderDigest := DigestRecordOrder(recs)
	manifestDigest := NormalizeInputIdentity(w)

	receipt := CellReceipt{
		SchemaVersion:        SchemaVersion,
		CellID:               cellID,
		WorkloadID:           w.ID,
		ControlID:            ctrl.ID,
		ActivationLabel:      ctrl.ActivationLabel,
		IsFixedFrameReceipt:  ctrl.IsFixedFrameReceipt,
		BenchCommit:          buildVCSRevision(),
		EngineCommit:         buildModuleCommit("treedb.dev"),
		EngineModuleVersion:  buildModuleVersion("treedb.dev"),
		GoVersion:            runtime.Version(),
		CPUs:                 runtime.NumCPU(),
		Concurrency:          1,
		Seed:                 w.Seed,
		RecordOrder:          orderDigest,
		Profile:              ctrl.Profile,
		DurabilityACK:        ctrl.DurabilityACK,
		RequestedCodec:       ctrl.BlockCodec,
		InputLabel:           w.InputLabel,
		InputManifestDigest:  manifestDigest,
		LogicalSourceDigest:  sourceDigest,
		ExpectedSourceDigest: w.ExpectedDigest,
		RestoreIdentity:      w.RestoreIdentity,
		TrainBoundary:        w.TrainCount,
		HoldoutBoundary:      w.HoldoutCount,
		OutputDirRel:         filepath.ToSlash(relDir),
		RecordCount:          len(recs),
		StaleResult:          fi.StaleResult,
		EffectiveOptions: map[string]string{
			"compression":      ctrl.Compression,
			"block_codec":      ctrl.BlockCodec,
			"dict_train_bytes": fmt.Sprintf("%d", ctrl.DictTrainBytes),
			"geometry":         ctrl.Geometry,
			"profile":          ctrl.Profile,
		},
		ObservedPathway: ObservedPathway{
			EvidenceSource: "unavailable",
		},
	}

	opts := buildOptionsForControl(absDir, ctrl)
	var msBefore, msAfter runtime.MemStats
	runtime.ReadMemStats(&msBefore)

	tWriteStart := time.Now()
	db, err := treedb.Open(opts)
	if err != nil {
		receipt.CloseErr = fmt.Sprintf("open: %v", err)
		return ValidateCell(receipt)
	}
	for _, r := range recs {
		if err := db.Set(r.Key, r.Value); err != nil {
			_ = db.Close()
			receipt.CloseErr = fmt.Sprintf("set: %v", err)
			return ValidateCell(receipt)
		}
	}
	receipt.WriteWallMS = float64(time.Since(tWriteStart).Microseconds()) / 1000.0
	if stats := db.Stats(); len(stats) > 0 {
		receipt.ObservedPathway = observePathwayFromStats(stats)
	}

	tCloseStart := time.Now()
	closeErr := db.Close()
	receipt.CloseWallMS = float64(time.Since(tCloseStart).Microseconds()) / 1000.0
	if fi.DiscardClose {
		receipt.CloseErr = "injected_discarded_close"
	} else if closeErr != nil {
		receipt.CloseErr = closeErr.Error()
	}

	// Measure physical directory size and value-log bytes separately.
	physBytes, _ := dirSizeBytes(absDir)
	receipt.PhysicalBytes = physBytes
	vlogBytes, hasVlog, _ := vlogDirSizeBytes(absDir)
	receipt.VlogAuditBytes = vlogBytes
	receipt.VlogAuditPresent = hasVlog

	// Reopen and verify complete logical output digest.
	tReopenStart := time.Now()
	db2, err := treedb.Open(opts)
	receipt.ReopenWallMS = float64(time.Since(tReopenStart).Microseconds()) / 1000.0
	if err != nil {
		if receipt.CloseErr == "" {
			receipt.CloseErr = fmt.Sprintf("reopen: %v", err)
		}
		return ValidateCell(receipt)
	}
	tReadStart := time.Now()
	gotRecs := make([]WorkloadRecord, 0, len(recs))
	for i, r := range recs {
		val, gerr := db2.Get(r.Key)
		if gerr != nil {
			receipt.ReadMismatch = true
			break
		}
		if fi.ReadMismatch && i == 0 {
			val = append([]byte{}, val...)
			if len(val) > 0 {
				val[0] ^= 0xff
			} else {
				val = []byte{0xff}
			}
		}
		if !bytes.Equal(val, r.Value) {
			receipt.ReadMismatch = true
		}
		gotRecs = append(gotRecs, WorkloadRecord{Key: r.Key, Value: val})
	}
	receipt.ReadWallMS = float64(time.Since(tReadStart).Microseconds()) / 1000.0
	if err := db2.Close(); err != nil && receipt.CloseErr == "" {
		receipt.CloseErr = fmt.Sprintf("reopen_close: %v", err)
	}
	receipt.LogicalOutputDigest = DigestRecords(gotRecs)

	runtime.ReadMemStats(&msAfter)
	if msAfter.TotalAlloc >= msBefore.TotalAlloc {
		receipt.AllocBytes = msAfter.TotalAlloc - msBefore.TotalAlloc
	}
	receipt.RuntimeSysBytes = msAfter.Sys

	return ValidateCell(receipt)
}

func observePathwayFromStats(stats map[string]string) ObservedPathway {
	p := ObservedPathway{EvidenceSource: "unavailable"}
	parseU64 := func(keys ...string) (uint64, bool) {
		for _, k := range keys {
			if raw, ok := stats[k]; ok && raw != "" {
				var v uint64
				if _, err := fmt.Sscanf(raw, "%d", &v); err == nil {
					return v, true
				}
			}
		}
		return 0, false
	}
	var sawAny bool
	if v, ok := parseU64("treedb.cache.vlog_auto.decisions", "treedb.cache.vlog_auto.probe_attempts"); ok {
		p.AutoDecisions = v
		sawAny = true
	}
	if v, ok := parseU64("treedb.cache.vlog_auto.codec_switches"); ok {
		p.CodecSwitches = v
		sawAny = true
	}
	if v, ok := parseU64("treedb.cache.vlog_auto.dict_rotations"); ok {
		p.DictRotations = v
		sawAny = true
	}
	if v, ok := parseU64("treedb.cache.vlog_auto.hold_enters"); ok {
		p.HoldEntries = v
		sawAny = true
	}
	if v, ok := parseU64("treedb.cache.vlog_auto.probe_attempts"); ok {
		p.ProbeAttempts = v
		sawAny = true
	}
	if sawAny {
		p.EvidenceSource = "stats"
	}
	return p
}

func buildOptionsForControl(dir string, ctrl CodecControlSpec) treedb.Options {
	profile := treedb.ProfileDurable
	if strings.EqualFold(ctrl.Profile, "fast") {
		profile = treedb.ProfileFast
	}
	opts := treedb.OptionsFor(profile, dir)
	switch strings.ToLower(ctrl.Compression) {
	case "off":
		opts.ValueLog.Compression = treedb.ValueLogCompressionOff
	case "block":
		opts.ValueLog.Compression = treedb.ValueLogCompressionBlock
	case "dict":
		opts.ValueLog.Compression = treedb.ValueLogCompressionDict
	default:
		opts.ValueLog.Compression = treedb.ValueLogCompressionAuto
	}
	switch strings.ToLower(ctrl.BlockCodec) {
	case "snappy":
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockSnappy
	case "lz4":
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockLZ4
	case "minlz":
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockMinLZ
	case "zstd":
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockZSTD
	default:
		opts.ValueLog.BlockCodec = treedb.ValueLogBlockAuto
	}
	if ctrl.DictTrainBytes != 0 {
		opts.ValueLog.DictTrain.TrainBytes = ctrl.DictTrainBytes
	}
	return opts
}

func dirSizeBytes(root string) (int64, error) {
	var total int64
	err := filepath.WalkDir(root, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		total += info.Size()
		return nil
	})
	return total, err
}

func buildVCSRevision() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, s := range info.Settings {
		if s.Key == "vcs.revision" && s.Value != "" {
			return s.Value
		}
	}
	return "unknown"
}

func vlogDirSizeBytes(root string) (int64, bool, error) {
	var total int64
	var found bool
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, rerr := filepath.Rel(root, path)
		if rerr != nil {
			return nil
		}
		parts := strings.Split(filepath.ToSlash(strings.ToLower(rel)), "/")
		inWAL := false
		inVlog := false
		for _, p := range parts[:len(parts)-1] {
			if p == "wal" || p == "journal" {
				inWAL = true
			}
			if p == "value_log" || p == "value_vlog" || p == "leaf_vlog" || p == "vlog" {
				inVlog = true
			}
		}
		if inWAL || !inVlog {
			return nil
		}
		info, ierr := d.Info()
		if ierr != nil {
			return nil
		}
		total += info.Size()
		found = true
		return nil
	})
	return total, found, err
}

func buildModuleCommit(mod string) string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, d := range info.Deps {
		if d.Path != mod {
			continue
		}
		ver := d.Version
		if d.Replace != nil {
			ver = d.Replace.Version
		}
		// Pseudo-versions end with "-<14-digit-timestamp>-<12-char-commit>".
		if idx := strings.LastIndexByte(ver, '-'); idx >= 0 && len(ver)-idx-1 >= 7 {
			cand := ver[idx+1:]
			isHex := true
			for i := 0; i < len(cand); i++ {
				ch := cand[i]
				if !((ch >= '0' && ch <= '9') || (ch >= 'a' && ch <= 'f')) {
					isHex = false
					break
				}
			}
			if isHex {
				return cand
			}
		}
		return "unknown"
	}
	return "unknown"
}

func buildModuleVersion(mod string) string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return "unknown"
	}
	for _, d := range info.Deps {
		if d.Path == mod {
			if d.Replace != nil {
				return d.Replace.Version + " (replaced)"
			}
			return d.Version
		}
	}
	return "unknown"
}
