package treedbadapter

import (
	"slices"
	"strings"
	"testing"

	treedb "treedb.dev"
)

func TestCompactStorageReportFromStats(t *testing.T) {
	stats := treedb.CompactStorageStats{
		FullyCompacted:       false,
		PolicyFullyCompacted: false,
		Phases: []treedb.CompactStoragePhaseStats{
			{
				Name:       "value-log-rewrite",
				Status:     treedb.CompactStoragePhaseStatusSucceeded,
				Skipped:    false,
				SkipReason: "",
			},
			{
				Name:       "leaf-generation-gc",
				Status:     treedb.CompactStoragePhaseStatusNotRequired,
				Skipped:    true,
				SkipReason: "no leaf gc debt",
			},
			{
				Name:       "leaf-generation-pack-0",
				Status:     treedb.CompactStoragePhaseStatusDeferred,
				Skipped:    true,
				SkipReason: "policy budget",
			},
			{
				Name:       "index-vacuum",
				Status:     treedb.CompactStoragePhaseStatusUnsupported,
				Required:   true,
				Reason:     "unsupported on windows",
				Skipped:    true,
				SkipReason: "unsupported on windows",
			},
		},
		RemainingDebt: treedb.CompactStorageDebt{
			ValueLogRewriteSegments: 2,
			ValueLogRewriteBytes:    4096,
			IndexVacuumRequired:     true,
			IndexVacuumReason:       "freelist_reclaimable",
		},
	}

	got := compactStorageReportFromStats(stats)
	if got.FullyCompacted || got.PolicyFullyCompacted {
		t.Fatalf("expected uncompacted flags false, got %+v", got)
	}
	wantUnsupported := []string{"index-vacuum (unsupported on windows)"}
	if !slices.Equal(got.UnsupportedPhases, wantUnsupported) {
		t.Fatalf("UnsupportedPhases = %v, want %v", got.UnsupportedPhases, wantUnsupported)
	}
	wantSkipped := []string{"leaf-generation-pack-0 (policy budget)"}
	if !slices.Equal(got.SkippedPhases, wantSkipped) {
		t.Fatalf("SkippedPhases = %v, want %v", got.SkippedPhases, wantSkipped)
	}
	for _, want := range []string{"vlog_rewrite=2 segs (4096 B)", "index_vacuum=freelist_reclaimable"} {
		if !strings.Contains(got.RemainingDebtSummary, want) {
			t.Fatalf("RemainingDebtSummary = %q, missing %q", got.RemainingDebtSummary, want)
		}
	}

	clean := compactStorageReportFromStats(treedb.CompactStorageStats{
		FullyCompacted:       true,
		PolicyFullyCompacted: true,
		Phases: []treedb.CompactStoragePhaseStats{
			{Name: "index-vacuum", Status: treedb.CompactStoragePhaseStatusNotRequired, Skipped: true, SkipReason: "no debt"},
		},
	})
	if !clean.FullyCompacted || !clean.PolicyFullyCompacted {
		t.Fatalf("expected clean flags true, got %+v", clean)
	}
	if len(clean.UnsupportedPhases) != 0 || len(clean.SkippedPhases) != 0 || clean.RemainingDebtSummary != "" {
		t.Fatalf("expected empty debt/phases on clean report, got %+v", clean)
	}
}
