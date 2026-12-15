package clusterbench

import (
	"encoding/json"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"
)

// LatencySummary reports percentile latencies in milliseconds.
type LatencySummary struct {
	Count int     `json:"count"`
	MinMS float64 `json:"min_ms"`
	P50MS float64 `json:"p50_ms"`
	P95MS float64 `json:"p95_ms"`
	P99MS float64 `json:"p99_ms"`
	MaxMS float64 `json:"max_ms"`
}

// ComputeLatencySummary computes min/p50/p95/p99/max (in ms) from durations.
func ComputeLatencySummary(samples []time.Duration) LatencySummary {
	n := len(samples)
	if n == 0 {
		return LatencySummary{}
	}
	cp := make([]time.Duration, n)
	copy(cp, samples)
	sort.Slice(cp, func(i, j int) bool { return cp[i] < cp[j] })
	toMS := func(d time.Duration) float64 {
		return float64(d) / float64(time.Millisecond)
	}
	pct := func(p float64) float64 {
		if n == 1 {
			return toMS(cp[0])
		}
		idx := int(math.Ceil(p*float64(n))) - 1
		if idx < 0 {
			idx = 0
		}
		if idx >= n {
			idx = n - 1
		}
		return toMS(cp[idx])
	}
	return LatencySummary{
		Count: n,
		MinMS: toMS(cp[0]),
		P50MS: pct(0.50),
		P95MS: pct(0.95),
		P99MS: pct(0.99),
		MaxMS: toMS(cp[n-1]),
	}
}

// B1Point captures a single partition-count point in B1 (idle-density).
type B1Point struct {
	Partitions                int     `json:"partitions"`
	ActivePartitions          int     `json:"active_partitions"`
	ActivePartitionsTouched   int     `json:"active_partitions_touched,omitempty"`
	ActiveWritesAttempted     int     `json:"active_writes_attempted,omitempty"`
	ActiveWritesSucceeded     int     `json:"active_writes_succeeded,omitempty"`
	RSSMiB                    float64 `json:"rss_mib"`
	HeapMiB                   float64 `json:"heap_mib"`
	Goroutines                int     `json:"goroutines"`
	OpenFDs                   int     `json:"open_fds"`
	IdleCPUPct                float64 `json:"idle_cpu_pct"`
	BackgroundWireBytesPerSec float64 `json:"background_wire_bytes_per_sec"`
	ActiveGroups              int     `json:"active_groups"`
	QuiescentGroups           int     `json:"quiescent_groups"`
	StorageLayout             string  `json:"storage_layout,omitempty"`
	DiskMiB                   float64 `json:"disk_mib"`
}

// B1Result holds the full B1 (idle-density) sweep.
type B1Result struct {
	Points []B1Point `json:"points"`
}

// B2Result holds B2 (oltp-3az) metrics.
type B2Result struct {
	Partitions                 int            `json:"partitions"`
	ValueBytes                 int            `json:"value_bytes"`
	LinkDelayMS                float64        `json:"link_delay_ms"`
	FSync                      bool           `json:"fsync"`
	DurationSec                float64        `json:"duration_sec"`
	TotalWrites                int64          `json:"total_writes"`
	WriteOpsPerSec             float64        `json:"write_ops_per_sec"`
	WriteLatency               LatencySummary `json:"write_latency"`
	LinearizableReadLat        LatencySummary `json:"linearizable_read_latency"`
	EventualReadLat            LatencySummary `json:"eventual_read_latency"`
	LinearizableReadErrors     int            `json:"linearizable_read_errors,omitempty"`
	LinearizableReadMismatches int            `json:"linearizable_read_mismatches,omitempty"`
	EventualReadErrors         int            `json:"eventual_read_errors,omitempty"`
	EventualReadMismatches     int            `json:"eventual_read_mismatches,omitempty"`
	WireBytesSent              int64          `json:"wire_bytes_sent"`
	WireBytesRecv              int64          `json:"wire_bytes_recv"`
	WireBytesPerLogicalMB      float64        `json:"wire_bytes_per_logical_mb"`
	FSyncCount                 int64          `json:"fsync_count"`
	FSyncsPerSec               float64        `json:"fsyncs_per_sec"`
}

// B3TierResult holds metrics for a single S3 latency tier in B3 (serverless-cas).
type B3TierResult struct {
	TierName           string         `json:"tier_name"`
	S3PutLatencyMS     float64        `json:"s3_put_latency_ms"`
	S3GetLatencyMS     float64        `json:"s3_get_latency_ms"`
	WriteOps           int64          `json:"write_ops"`
	WriteOpsPerSec     float64        `json:"write_ops_per_sec"`
	WriteLatency       LatencySummary `json:"write_latency"`
	ContentionRacers   int            `json:"contention_racers"`
	ContentionWins     int            `json:"contention_wins"`
	Contention412s     int            `json:"contention_412s"`
	ColdMountHandoffMS float64        `json:"cold_mount_handoff_ms"`
	S3Stats            S3SimStats     `json:"s3_stats"`
}

// B3Result holds B3 (serverless-cas) metrics across S3 tiers.
type B3Result struct {
	Tiers []B3TierResult `json:"tiers"`
}

// B4Result holds B4 (mass-failover) metrics and linearizability verdict.
type B4Result struct {
	Partitions          int                   `json:"partitions"`
	KilledNodeID        int                   `json:"killed_node_id"`
	PartitionsRecovered int                   `json:"partitions_recovered"`
	FailoverRTO50MS     float64               `json:"failover_rto_50_ms"`
	FailoverRTO99MS     float64               `json:"failover_rto_99_ms"`
	FailoverRTOMaxMS    float64               `json:"failover_rto_max_ms"`
	FinalReadsFailed    int                   `json:"final_reads_failed,omitempty"`
	Linearizability     LinearizabilityResult `json:"linearizability"`
	EDNPath             string                `json:"edn_path,omitempty"`
	VizPath             string                `json:"viz_path,omitempty"`
}

// B5Result holds B5 (snapshot-catchup) metrics.
type B5Result struct {
	Partition                uint64         `json:"partition"`
	LaggingNodeID            int            `json:"lagging_node_id"`
	BurstKeys                int            `json:"burst_keys"`
	CatchupWallMS            float64        `json:"catchup_wall_ms"`
	SnapshotBytes            int64          `json:"snapshot_bytes"`
	WireBytes                int64          `json:"wire_bytes"`
	ReplayEntries            uint64         `json:"replay_entries"`
	ForegroundWriteOps       int64          `json:"foreground_write_ops"`
	ForegroundWriteOpsPerSec float64        `json:"foreground_write_ops_per_sec"`
	ForegroundWriteLatency   LatencySummary `json:"foreground_write_latency"`
	VerifiedKeys             int            `json:"verified_keys"`
}

// B6Result holds B6 (jepsen-nemesis) campaign metrics, Porcupine result, and
// Jepsen EDN / HTML visualization artifact paths.
type B6Result struct {
	Nodes              int                   `json:"nodes"`
	Partitions         int                   `json:"partitions"`
	Clients            int                   `json:"clients"`
	FinalReadsFailed   int                   `json:"final_reads_failed,omitempty"`
	PostHealProgressOK bool                  `json:"post_heal_progress_ok"`
	Nemesis            NemesisSummary        `json:"nemesis"`
	Linearizability    LinearizabilityResult `json:"linearizability"`
	EDNPath            string                `json:"edn_path,omitempty"`
	VizPath            string                `json:"viz_path,omitempty"`
	DurationSec        float64               `json:"duration_sec"`
}

// CellResult wraps the output of executing one benchmark cell on one driver.
type CellResult struct {
	Driver     string           `json:"driver"`
	Cell       string           `json:"cell"`
	Scale      string           `json:"scale"`
	Passed     bool             `json:"passed"`
	Error      string           `json:"error,omitempty"`
	DurationMS float64          `json:"duration_ms"`
	Telemetry  ClusterTelemetry `json:"telemetry"`
	B1         *B1Result        `json:"b1,omitempty"`
	B2         *B2Result        `json:"b2,omitempty"`
	B3         *B3Result        `json:"b3,omitempty"`
	B4         *B4Result        `json:"b4,omitempty"`
	B5         *B5Result        `json:"b5,omitempty"`
	B6         *B6Result        `json:"b6,omitempty"`
}

// SuiteReport is the top-level JSON and Markdown benchmark scorecard artifact.
type SuiteReport struct {
	GeneratedAt string       `json:"generated_at"`
	Scale       string       `json:"scale"`
	Drivers     []string     `json:"drivers"`
	Cells       []string     `json:"cells"`
	Passed      bool         `json:"passed"`
	Results     []CellResult `json:"results"`
}

// WriteJSON writes the SuiteReport as indented JSON to path.
func (r *SuiteReport) WriteJSON(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	return os.WriteFile(path, raw, 0o644)
}

// WriteMarkdown writes the Markdown scorecard to path.
func (r *SuiteReport) WriteMarkdown(path string) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, []byte(r.RenderMarkdown()), 0o644)
}

// RenderMarkdown renders a crisp, human-readable Markdown scorecard across all
// executed cells and drivers.
func (r *SuiteReport) RenderMarkdown() string {
	var b strings.Builder
	verdict := "PASS"
	if !r.Passed {
		verdict = "FAIL"
	}
	fmt.Fprintf(&b, "# TreeDB ClusterBench Scorecard (%s)\n\n", verdict)
	fmt.Fprintf(&b, "- **Generated:** %s\n", r.GeneratedAt)
	fmt.Fprintf(&b, "- **Scale:** `%s`\n", r.Scale)
	fmt.Fprintf(&b, "- **Drivers:** %s\n", strings.Join(r.Drivers, ", "))
	fmt.Fprintf(&b, "- **Cells:** %s\n\n", strings.Join(r.Cells, ", "))

	// Summary table
	b.WriteString("## Summary\n\n")
	b.WriteString("| Driver | Cell | Status | Duration (ms) | Key Metric |\n")
	b.WriteString("|---|---|---|---:|---|\n")
	for _, res := range r.Results {
		st := "PASS"
		if !res.Passed {
			st = "FAIL"
		}
		fmt.Fprintf(&b, "| `%s` | `%s` | **%s** | %.1f | %s |\n",
			res.Driver, res.Cell, st, res.DurationMS, summarizeCellMetric(res))
	}
	b.WriteString("\n")

	// Per-cell detailed tables
	b.WriteString(renderB1Section(r.Results))
	b.WriteString(renderB2Section(r.Results))
	b.WriteString(renderB3Section(r.Results))
	b.WriteString(renderB4Section(r.Results))
	b.WriteString(renderB5Section(r.Results))
	b.WriteString(renderB6Section(r.Results))

	return b.String()
}

func summarizeCellMetric(res CellResult) string {
	if res.Error != "" {
		return "error: " + res.Error
	}
	switch {
	case res.B1 != nil && len(res.B1.Points) > 0:
		last := res.B1.Points[len(res.B1.Points)-1]
		return fmt.Sprintf("%d parts: %.1f MiB RSS, %d goroutines, %d FDs, %.0f B/s wire, %d/%d quiescent",
			last.Partitions, last.RSSMiB, last.Goroutines, last.OpenFDs, last.BackgroundWireBytesPerSec,
			last.QuiescentGroups, last.ActiveGroups+last.QuiescentGroups)
	case res.B2 != nil:
		return fmt.Sprintf("%.0f writes/s (p50=%.2fms p99=%.2fms), linRead p99=%.2fms, evRead p99=%.2fms",
			res.B2.WriteOpsPerSec, res.B2.WriteLatency.P50MS, res.B2.WriteLatency.P99MS,
			res.B2.LinearizableReadLat.P99MS, res.B2.EventualReadLat.P99MS)
	case res.B3 != nil && len(res.B3.Tiers) > 0:
		var parts []string
		for _, t := range res.B3.Tiers {
			parts = append(parts, fmt.Sprintf("%s: %.0f ops/s handoff=%.1fms 412s=%d",
				t.TierName, t.WriteOpsPerSec, t.ColdMountHandoffMS, t.Contention412s))
		}
		return strings.Join(parts, "; ")
	case res.B4 != nil:
		return fmt.Sprintf("RTO99=%.1fms (%d/%d parts), porcupine=%s, lost=%d",
			res.B4.FailoverRTO99MS, res.B4.PartitionsRecovered, res.B4.Partitions,
			res.B4.Linearizability.PorcupineStatus, res.B4.Linearizability.CommittedWritesLost)
	case res.B5 != nil:
		return fmt.Sprintf("catchup=%.1fms, snap=%.1f KiB, fgWrite p99=%.2fms",
			res.B5.CatchupWallMS, float64(res.B5.SnapshotBytes)/1024.0, res.B5.ForegroundWriteLatency.P99MS)
	case res.B6 != nil:
		return fmt.Sprintf("seed=%d steps=%d/%d porcupine=%s lost=%d ops=%d",
			res.B6.Nemesis.Seed, res.B6.Nemesis.StepsSucceeded, res.B6.Nemesis.StepsAttempted,
			res.B6.Linearizability.PorcupineStatus, res.B6.Linearizability.CommittedWritesLost,
			res.B6.Linearizability.TotalOps)
	default:
		return "-"
	}
}

func renderB1Section(results []CellResult) string {
	var rows []string
	for _, r := range results {
		if r.B1 == nil {
			continue
		}
		for _, pt := range r.B1.Points {
			rows = append(rows, fmt.Sprintf("| `%s` | %d | %.2f | %d | %d | %.2f%% | %.0f | %d / %d | `%s` | %.2f |",
				r.Driver, pt.Partitions, pt.RSSMiB, pt.Goroutines, pt.OpenFDs,
				pt.IdleCPUPct, pt.BackgroundWireBytesPerSec, pt.ActiveGroups, pt.QuiescentGroups, pt.StorageLayout, pt.DiskMiB))
		}
	}
	if len(rows) == 0 {
		return ""
	}
	return "## B1: Idle Multi-Tenant Density (`idle-density`)\n\n" +
		"| Driver | Partitions | RSS (MiB) | Goroutines | Open FDs | Idle CPU | Bg Wire (B/s) | Active / Quiescent | Storage Layout | Disk (MiB) |\n" +
		"|---|---:|---:|---:|---:|---:|---:|---:|---|---:|\n" +
		strings.Join(rows, "\n") + "\n\n"
}

func renderB2Section(results []CellResult) string {
	var rows []string
	for _, r := range results {
		if r.B2 == nil {
			continue
		}
		b2 := r.B2
		rows = append(rows, fmt.Sprintf("| `%s` | %.1f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.2f | %.0f |",
			r.Driver, b2.WriteOpsPerSec, b2.WriteLatency.P50MS, b2.WriteLatency.P95MS, b2.WriteLatency.P99MS,
			b2.LinearizableReadLat.P50MS, b2.LinearizableReadLat.P99MS,
			b2.EventualReadLat.P50MS, b2.EventualReadLat.P99MS, b2.WireBytesPerLogicalMB))
	}
	if len(rows) == 0 {
		return ""
	}
	return "## B2: Sustained 3-AZ OLTP (`oltp-3az`)\n\n" +
		"| Driver | Write ops/s | Write p50 (ms) | Write p95 (ms) | Write p99 (ms) | LinRead p50 (ms) | LinRead p99 (ms) | EvRead p50 (ms) | EvRead p99 (ms) | Wire B / Logical MB |\n" +
		"|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n" +
		strings.Join(rows, "\n") + "\n\n"
}

func renderB3Section(results []CellResult) string {
	var rows []string
	for _, r := range results {
		if r.B3 == nil {
			continue
		}
		for _, t := range r.B3.Tiers {
			rows = append(rows, fmt.Sprintf("| `%s` | %s | %.1f / %.1f | %.1f | %.2f | %.2f | %d / %d | %.1f | %d / %d |",
				r.Driver, t.TierName, t.S3PutLatencyMS, t.S3GetLatencyMS,
				t.WriteOpsPerSec, t.WriteLatency.P50MS, t.WriteLatency.P99MS,
				t.ContentionWins, t.Contention412s, t.ColdMountHandoffMS,
				t.S3Stats.PutCount, t.S3Stats.Conflict412Count))
		}
	}
	if len(rows) == 0 {
		return ""
	}
	return "## B3: Serverless Object-Store CAS (`serverless-cas`)\n\n" +
		"| Driver | S3 Tier | Put/Get Lat (ms) | Write ops/s | Write p50 (ms) | Write p99 (ms) | CAS Wins/412s | Cold-Mount Handoff (ms) | Total S3 PUTs / 412s |\n" +
		"|---|---|---:|---:|---:|---:|---:|---:|---:|\n" +
		strings.Join(rows, "\n") + "\n\n"
}

func renderB4Section(results []CellResult) string {
	var rows []string
	for _, r := range results {
		if r.B4 == nil {
			continue
		}
		b4 := r.B4
		rows = append(rows, fmt.Sprintf("| `%s` | %d | %d | %.1f | %.1f | %.1f | `%s` | %d / %d |",
			r.Driver, b4.Partitions, b4.PartitionsRecovered,
			b4.FailoverRTO50MS, b4.FailoverRTO99MS, b4.FailoverRTOMaxMS,
			b4.Linearizability.PorcupineStatus, b4.Linearizability.CommittedWritesLost, b4.Linearizability.CommittedWrites))
	}
	if len(rows) == 0 {
		return ""
	}
	return "## B4: Mass Leader Failover & Linearizability (`mass-failover`)\n\n" +
		"| Driver | Partitions | Recovered | RTO p50 (ms) | RTO p99 (ms) | RTO max (ms) | Porcupine | Lost / Committed Writes |\n" +
		"|---|---:|---:|---:|---:|---:|---|---:|\n" +
		strings.Join(rows, "\n") + "\n\n"
}

func renderB5Section(results []CellResult) string {
	var rows []string
	for _, r := range results {
		if r.B5 == nil {
			continue
		}
		b5 := r.B5
		rows = append(rows, fmt.Sprintf("| `%s` | %d | %.1f | %.1f | %.1f | %.1f | %.2f | %.2f | %d |",
			r.Driver, b5.BurstKeys, b5.CatchupWallMS, float64(b5.SnapshotBytes)/1024.0,
			float64(b5.WireBytes)/1024.0, b5.ForegroundWriteOpsPerSec,
			b5.ForegroundWriteLatency.P50MS, b5.ForegroundWriteLatency.P99MS, b5.VerifiedKeys))
	}
	if len(rows) == 0 {
		return ""
	}
	return "## B5: Snapshot & Lagging Replica Catch-Up (`snapshot-catchup`)\n\n" +
		"| Driver | Burst Keys | Catch-up Wall (ms) | Snapshot (KiB) | Wire (KiB) | Fg Write ops/s | Fg p50 (ms) | Fg p99 (ms) | Verified Keys |\n" +
		"|---|---:|---:|---:|---:|---:|---:|---:|---:|\n" +
		strings.Join(rows, "\n") + "\n\n"
}

func renderB6Section(results []CellResult) string {
	var rows []string
	for _, r := range results {
		if r.B6 == nil {
			continue
		}
		b6 := r.B6
		artifacts := "-"
		if b6.EDNPath != "" || b6.VizPath != "" {
			var parts []string
			if b6.EDNPath != "" {
				parts = append(parts, "edn=`"+b6.EDNPath+"`")
			}
			if b6.VizPath != "" {
				parts = append(parts, "viz=`"+b6.VizPath+"`")
			}
			artifacts = strings.Join(parts, ", ")
		}
		rows = append(rows, fmt.Sprintf("| `%s` | %d | %d | %d | %d/%d | `%s` | %d / %d | %d | %s |",
			r.Driver, b6.Nodes, b6.Partitions, b6.Nemesis.Seed, b6.Nemesis.StepsSucceeded, b6.Nemesis.StepsAttempted,
			b6.Linearizability.PorcupineStatus, b6.Linearizability.CommittedWritesLost,
			b6.Linearizability.CommittedWrites, b6.Linearizability.TotalOps, artifacts))
	}
	if len(rows) == 0 {
		return ""
	}
	return "## B6: Jepsen Nemesis Linearizability Campaign (`jepsen-nemesis`)\n\n" +
		"| Driver | Nodes | Partitions | Seed | Fault Steps (OK/Att) | Porcupine | Lost / Committed Writes | Recorded Ops | Artifacts |\n" +
		"|---|---:|---:|---:|---:|---|---:|---:|---|\n" +
		strings.Join(rows, "\n") + "\n\n"
}
