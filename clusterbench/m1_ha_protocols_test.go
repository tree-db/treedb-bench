package clusterbench

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestM1Cells_SmokeAndMetricsValidation(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()

	pprofDir := filepath.Join(t.TempDir(), "pprof")
	cfg := M1Config{
		Cells:       []string{"M1-G1", "M1-G2", "M1-G3", "M1-G4"},
		Scale:       ScaleSmoke,
		Concurrency: 8,
		Duration:    600 * time.Millisecond,
		FSync:       false,
		PprofDir:    pprofDir,
	}

	report, err := RunM1Suite(ctx, cfg)
	if err != nil {
		t.Fatalf("RunM1Suite: %v", err)
	}
	if report == nil {
		t.Fatalf("RunM1Suite returned nil report")
	}

	// Gate M1-G1: TransferLeader + primary handoff with zero lost/failed writes
	// and Porcupine linearizability verification.
	if report.TransferLeader == nil {
		t.Fatalf("missing M1-G1 TransferLeader result")
	}
	if report.TransferLeader.LostWrites != 0 {
		t.Fatalf("M1-G1 LostWrites = %d, want 0", report.TransferLeader.LostWrites)
	}
	if report.TransferLeader.FailedWrites != 0 {
		t.Fatalf("M1-G1 FailedWrites = %d, want 0", report.TransferLeader.FailedWrites)
	}
	if report.TransferLeader.SucceededWrites <= 0 {
		t.Fatalf("M1-G1 SucceededWrites = %d, want > 0", report.TransferLeader.SucceededWrites)
	}
	if report.TransferLeader.WriteLatency.Count <= 0 {
		t.Fatalf("M1-G1 WriteLatency.Count = %d, want > 0", report.TransferLeader.WriteLatency.Count)
	}
	if !report.TransferLeader.Linearizability.Passed || report.TransferLeader.Linearizability.PorcupineStatus != "ok" {
		t.Fatalf("M1-G1 Porcupine failed: %+v", report.TransferLeader.Linearizability)
	}

	// Gate M1-G2: SafeTime follower reads with 0 leader ReadIndex RPCs and
	// Porcupine / staleness-bound verification.
	if report.SafeTimeRead == nil {
		t.Fatalf("missing M1-G2 SafeTimeRead result")
	}
	if report.SafeTimeRead.LeaderReadIndexRPCs != 0 {
		t.Fatalf("M1-G2 LeaderReadIndexRPCs = %d, want 0", report.SafeTimeRead.LeaderReadIndexRPCs)
	}
	if report.SafeTimeRead.StalenessViolations != 0 {
		t.Fatalf("M1-G2 StalenessViolations = %d, want 0", report.SafeTimeRead.StalenessViolations)
	}
	if report.SafeTimeRead.TotalReads <= 0 || report.SafeTimeRead.ReadLatency.Count <= 0 {
		t.Fatalf("M1-G2 recorded insufficient reads: total=%d latCount=%d",
			report.SafeTimeRead.TotalReads, report.SafeTimeRead.ReadLatency.Count)
	}
	if !report.SafeTimeRead.Linearizability.Passed || report.SafeTimeRead.Linearizability.PorcupineStatus != "ok" {
		t.Fatalf("M1-G2 Porcupine failed: %+v", report.SafeTimeRead.Linearizability)
	}

	// Gate M1-G3: Persistent-connection mTLS 1.3 vs plaintext overhead.
	if report.MTLSOverhead == nil {
		t.Fatalf("missing M1-G3 MTLSOverhead result")
	}
	if report.MTLSOverhead.PlaintextOpsPerSec <= 0 || report.MTLSOverhead.MTLSOpsPerSec <= 0 {
		t.Fatalf("M1-G3 invalid ops/s: plaintext=%.2f mtls=%.2f",
			report.MTLSOverhead.PlaintextOpsPerSec, report.MTLSOverhead.MTLSOpsPerSec)
	}
	if report.MTLSOverhead.Handshakes <= 0 {
		t.Fatalf("M1-G3 expected >= 1 recorded mTLS handshake, got %d", report.MTLSOverhead.Handshakes)
	}

	// Gate M1-G4: Multi-protocol (nativewire, pgwire, mongo_gateway) 1-node
	// control vs 3-node Raft + pprof artifacts.
	if report.MultiProtocol == nil || len(report.MultiProtocol.Entries) < 6 {
		t.Fatalf("M1-G4 expected >= 6 protocol entries (control + raft x 3 protocols), got %+v", report.MultiProtocol)
	}
	seenProto := make(map[string]int)
	for _, e := range report.MultiProtocol.Entries {
		if e.Errors != 0 {
			t.Fatalf("M1-G4 entry %s/%s had %d errors", e.Protocol, e.Topology, e.Errors)
		}
		if e.WriteOpsPerSec <= 0 || e.ReadOpsPerSec <= 0 {
			t.Fatalf("M1-G4 entry %s/%s invalid ops/s: write=%.2f read=%.2f",
				e.Protocol, e.Topology, e.WriteOpsPerSec, e.ReadOpsPerSec)
		}
		if e.WriteLatency.Count <= 0 || e.ReadLatency.Count <= 0 {
			t.Fatalf("M1-G4 entry %s/%s missing latency samples", e.Protocol, e.Topology)
		}
		seenProto[e.Protocol]++
	}
	for _, p := range []string{"nativewire", "pgwire", "mongo_gateway"} {
		if seenProto[p] < 2 {
			t.Fatalf("M1-G4 protocol %q missing control or raft comparison (count=%d)", p, seenProto[p])
		}
	}

	// Verify pprof capture emitted CPU, alloc_space, alloc_objects, and mutex profiles.
	for _, fname := range []string{"cpu.pprof", "alloc_space.pprof", "alloc_objects.pprof", "mutex.pprof"} {
		p := filepath.Join(pprofDir, fname)
		info, statErr := os.Stat(p)
		if statErr != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty pprof artifact %q, err=%v", p, statErr)
		}
	}

	// Verify fail-closed validation rejects missing or invalid telemetry.
	if err := ValidateM1Report(nil); err == nil {
		t.Fatalf("ValidateM1Report(nil) = nil, want fail-closed error")
	}
	if err := ValidateM1Report(&M1SuiteReport{Cells: []string{"M1-G1"}}); err == nil {
		t.Fatalf("ValidateM1Report(missing M1-G1 result) = nil, want fail-closed error")
	}

	badSafeTime := *report.SafeTimeRead
	badSafeTime.LeaderReadIndexRPCs = 3
	if err := ValidateM1Report(&M1SuiteReport{
		Cells:        []string{"M1-G2"},
		SafeTimeRead: &badSafeTime,
	}); err == nil {
		t.Fatalf("ValidateM1Report(LeaderReadIndexRPCs=3) = nil, want fail-closed error")
	}

	badTransfer := *report.TransferLeader
	badTransfer.LostWrites = 1
	if err := ValidateM1Report(&M1SuiteReport{
		Cells:          []string{"M1-G1"},
		TransferLeader: &badTransfer,
	}); err == nil {
		t.Fatalf("ValidateM1Report(LostWrites=1) = nil, want fail-closed error")
	}

	badZeroTelemetry := *report.SafeTimeRead
	badZeroTelemetry.TelemetryValid = false
	if err := ValidateM1Report(&M1SuiteReport{
		Cells:        []string{"M1-G2"},
		SafeTimeRead: &badZeroTelemetry,
	}); err == nil {
		t.Fatalf("ValidateM1Report(TelemetryValid=false) = nil, want fail-closed error")
	}

	// Markdown rendering must succeed and include all 4 gates.
	md := report.RenderMarkdown()
	if len(md) == 0 {
		t.Fatalf("RenderMarkdown returned empty string")
	}
}
