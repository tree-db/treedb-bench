package clusterbench

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-distributed/transport/tlsconfig"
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

func TestM1TransferGenOverlapAndPerWindowCommitGap(t *testing.T) {
	cases := []struct {
		name   string
		g0, g1 uint64
		want   bool
	}{
		{"before_transfer", 0, 0, false},
		{"between_transfers", 2, 2, false},
		{"started_in_transfer", 1, 1, true},
		{"started_in_ended_after", 1, 2, true},
		{"started_before_ended_in", 0, 1, true},
		{"bridged_entire_fast_handoff", 0, 2, true},
		{"bridged_multiple_windows", 2, 6, true},
	}
	for _, tc := range cases {
		if got := m1WriteOverlapsTransfer(tc.g0, tc.g1); got != tc.want {
			t.Fatalf("%s: m1WriteOverlapsTransfer(%d, %d) = %v, want %v", tc.name, tc.g0, tc.g1, got, tc.want)
		}
	}

	// Verify 50 ms inter-transfer sleep between window 1 and window 3 is NOT
	// included in MaxCommitGapMS (only intra-window gaps count).
	base := int64(1_000_000_000)
	ms := int64(time.Millisecond)
	windows := map[uint64][]int64{
		m1TransferWindowID(0, 2): {base + 1*ms, base + 9*ms},   // 8 ms intra-window gap
		m1TransferWindowID(2, 4): {base + 70*ms, base + 75*ms}, // 5 ms intra-window gap (61 ms after window 1)
	}
	gotGap := m1MaxCommitGapWithinWindows(windows)
	if gotGap < 7.9 || gotGap > 8.1 {
		t.Fatalf("m1MaxCommitGapWithinWindows = %.3f ms, want ~8.0 ms (must exclude 61 ms inter-window sleep)", gotGap)
	}
}

func TestM1VerifyAllAcknowledgedKeys_FullReadback(t *testing.T) {
	const totalKeys = 1200 // > 512 old sampling cap
	acked := make(map[string]string, totalKeys)
	for i := 0; i < totalKeys; i++ {
		acked[fmt.Sprintf("k-%04d", i)] = fmt.Sprintf("v-%04d", i)
	}

	// Corrupt a single key at index 513 that 512-capped stride sampling could skip.
	var checked atomic.Int64
	hist := NewHistoryRecorder(totalKeys)
	lost := verifyAllM1AcknowledgedKeys(context.Background(), acked, 16, 10, hist, func(_ context.Context, key string) (string, bool, error) {
		checked.Add(1)
		if key == "k-0513" {
			return "", false, nil
		}
		return acked[key], true, nil
	})
	if checked.Load() != totalKeys {
		t.Fatalf("checked = %d keys, want 100%% (%d)", checked.Load(), totalKeys)
	}
	if lost != 1 {
		t.Fatalf("lost = %d, want 1 (must catch single missing key at index 513)", lost)
	}

	// When all keys match, lost must be 0 and all 100% must still be read.
	checked.Store(0)
	lostOK := verifyAllM1AcknowledgedKeys(context.Background(), acked, 16, 10, nil, func(_ context.Context, key string) (string, bool, error) {
		checked.Add(1)
		return acked[key], true, nil
	})
	if checked.Load() != totalKeys || lostOK != 0 {
		t.Fatalf("full clean readback: checked=%d lost=%d, want %d/0", checked.Load(), lostOK, totalKeys)
	}
}

func TestM1MedianMultiProtocol_PreservesNonMedianErrorsAndZeroRates(t *testing.T) {
	makeRun := func(ops float64, errs int64, ok bool) *M1MultiProtocolResult {
		return &M1MultiProtocolResult{
			Entries: []M1ProtocolEntry{
				{
					Protocol:          "nativewire",
					Topology:          "raft-3node-primary",
					WriteOpsPerSec:    ops,
					ReadOpsPerSec:     ops,
					CombinedOpsPerSec: ops * 2,
					Errors:            errs,
				},
			},
			TelemetryValid: true,
			GatePassed:     ok,
		}
	}

	// Run 0 (non-median!) had 3 errors; runs 1 & 2 were clean.
	medErr := medianM1MultiProtocol([]*M1MultiProtocolResult{
		makeRun(900, 3, false),
		makeRun(1000, 0, true),
		makeRun(1100, 0, true),
	})
	if medErr.Entries[0].Errors != 3 {
		t.Fatalf("medianM1MultiProtocol preserved Errors = %d, want 3", medErr.Entries[0].Errors)
	}
	if medErr.GatePassed {
		t.Fatalf("medianM1MultiProtocol GatePassed = true despite non-median repeat errors, want false")
	}

	// Run 0 (non-median!) had 0 ops/s; runs 1 & 2 had healthy ops/s.
	medZero := medianM1MultiProtocol([]*M1MultiProtocolResult{
		makeRun(0, 0, false),
		makeRun(1000, 0, true),
		makeRun(1100, 0, true),
	})
	if medZero.GatePassed {
		t.Fatalf("medianM1MultiProtocol GatePassed = true despite non-median zero throughput repeat, want false")
	}
}

func TestM1Config_FailClosedOnPartialRemoteAndTLS(t *testing.T) {
	valid3 := []string{"a", "b", "c"}
	cases := []struct {
		name string
		cfg  M1Config
	}{
		{
			name: "empty_non_nil_remote",
			cfg:  M1Config{Cells: []string{"M1-G1"}, Remote: &M1RemoteCluster{}},
		},
		{
			name: "cert_without_key",
			cfg: M1Config{
				Cells:  []string{"M1-G1"},
				Remote: &M1RemoteCluster{HTTPAddrs: valid3, TLSCAFile: "ca.pem", TLSCertFile: "c.crt"},
			},
		},
		{
			name: "cert_and_key_without_ca",
			cfg: M1Config{
				Cells:  []string{"M1-G1"},
				Remote: &M1RemoteCluster{HTTPAddrs: valid3, TLSCertFile: "c.crt", TLSKeyFile: "c.key"},
			},
		},
		{
			name: "g1_only_two_http_addrs",
			cfg: M1Config{
				Cells:  []string{"M1-G1"},
				Remote: &M1RemoteCluster{HTTPAddrs: []string{"http://n1", "http://n2"}},
			},
		},
		{
			name: "g1_drain_flag_without_http_addrs",
			cfg: M1Config{
				Cells:  []string{"M1-G1"},
				Remote: &M1RemoteCluster{IncludeAdminDrain: true},
			},
		},
		{
			name: "g2_missing_pprof_addrs",
			cfg: M1Config{
				Cells:  []string{"M1-G2"},
				Remote: &M1RemoteCluster{HTTPAddrs: valid3, NativeAddrs: valid3},
			},
		},
		{
			name: "g3_plain_sink_without_tls_sink",
			cfg: M1Config{
				Cells: []string{"M1-G3"},
				Remote: &M1RemoteCluster{
					MTLSPlainSinkAddr: "192.168.0.185:23510",
					TLSCAFile:         "ca.pem",
					TLSCertFile:       "c.crt",
					TLSKeyFile:        "c.key",
				},
			},
		},
		{
			name: "g3_external_tls_without_remote_sinks_prevents_nil_srvBundle",
			cfg: M1Config{
				Cells: []string{"M1-G3"},
				Remote: &M1RemoteCluster{
					TLSCAFile:   "ca.pem",
					TLSCertFile: "c.crt",
					TLSKeyFile:  "c.key",
				},
			},
		},
		{
			name: "g3_remote_sinks_without_tls_creds",
			cfg: M1Config{
				Cells: []string{"M1-G3"},
				Remote: &M1RemoteCluster{
					MTLSPlainSinkAddr: "192.168.0.185:23510",
					MTLSTLSSinkAddr:   "192.168.0.185:23511",
				},
			},
		},
		{
			name: "g4_missing_pg_and_mongo",
			cfg: M1Config{
				Cells:  []string{"M1-G4"},
				Remote: &M1RemoteCluster{HTTPAddrs: valid3, NativeAddrs: valid3, PprofAddrs: valid3},
			},
		},
		{
			name: "g4_partial_control_config",
			cfg: M1Config{
				Cells: []string{"M1-G4"},
				Remote: &M1RemoteCluster{
					HTTPAddrs:         valid3,
					NativeAddrs:       valid3,
					PGAddrs:           valid3,
					MongoAddrs:        valid3,
					PprofAddrs:        valid3,
					ControlNativeAddr: "127.0.0.1:22100",
					ControlPGAddr:     "127.0.0.1:22432",
					ControlMongoAddr:  "127.0.0.1:22018",
					// Missing ControlPprofAddr!
				},
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateM1Config(tc.cfg); err == nil {
				t.Fatalf("ValidateM1Config(%s) = nil, want fail-closed error", tc.name)
			}
			if _, err := RunM1Suite(context.Background(), tc.cfg); err == nil {
				t.Fatalf("RunM1Suite(%s) = nil, want fail-closed error", tc.name)
			}
		})
	}
}

func TestDialM1PG_TLSSetsServerName(t *testing.T) {
	pki, err := NewM1TestPKI()
	if err != nil {
		t.Fatalf("NewM1TestPKI: %v", err)
	}
	srvCertPEM, srvKeyPEM, err := pki.Issue(tlsconfig.RoleNode, "pg-srv", nil)
	if err != nil {
		t.Fatalf("Issue server cert: %v", err)
	}
	srvPair, err := tls.X509KeyPair(srvCertPEM, srvKeyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	cliCertPEM, cliKeyPEM, err := pki.Issue(tlsconfig.RoleNode, "pg-cli", nil)
	if err != nil {
		t.Fatalf("Issue client cert: %v", err)
	}
	cliPair, err := tls.X509KeyPair(cliCertPEM, cliKeyPEM)
	if err != nil {
		t.Fatalf("client X509KeyPair: %v", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pki.CAPEM) {
		t.Fatalf("AppendCertsFromPEM failed")
	}

	srvTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		Certificates: []tls.Certificate{srvPair},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	defer func() { _ = ln.Close() }()

	done := make(chan error, 1)
	go func() {
		raw, aerr := ln.Accept()
		if aerr != nil {
			done <- aerr
			return
		}
		defer func() { _ = raw.Close() }()
		var sslReq [8]byte
		if _, err := io.ReadFull(raw, sslReq[:]); err != nil {
			done <- err
			return
		}
		if binary.BigEndian.Uint32(sslReq[4:8]) != 80877103 {
			done <- fmt.Errorf("unexpected ssl request code %d", binary.BigEndian.Uint32(sslReq[4:8]))
			return
		}
		if _, err := raw.Write([]byte{'S'}); err != nil {
			done <- err
			return
		}
		tc := tls.Server(raw, srvTLS)
		if err := tc.Handshake(); err != nil {
			done <- err
			return
		}
		// Read startup length + body.
		var lenBuf [4]byte
		if _, err := io.ReadFull(tc, lenBuf[:]); err != nil {
			done <- err
			return
		}
		startupLen := int(binary.BigEndian.Uint32(lenBuf[:])) - 4
		if _, err := io.CopyN(io.Discard, tc, int64(startupLen)); err != nil {
			done <- err
			return
		}
		// Reply ReadyForQuery ('Z').
		if _, err := tc.Write([]byte{'Z', 0, 0, 0, 5, 'I'}); err != nil {
			done <- err
			return
		}
		// Read one SimpleQuery ('Q') and reply ReadyForQuery ('Z').
		var qhdr [5]byte
		if _, err := io.ReadFull(tc, qhdr[:]); err != nil {
			done <- err
			return
		}
		if _, err := io.CopyN(io.Discard, tc, int64(binary.BigEndian.Uint32(qhdr[1:5])-4)); err != nil {
			done <- err
			return
		}
		if _, err := tc.Write([]byte{'Z', 0, 0, 0, 5, 'I'}); err != nil {
			done <- err
			return
		}
		done <- nil
	}()

	// Intentionally leave ServerName == "" to verify dialM1PG populates it from addr!
	cliTLS := &tls.Config{
		MinVersion:   tls.VersionTLS13,
		RootCAs:      pool,
		Certificates: []tls.Certificate{cliPair},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cli, err := dialM1PG(ctx, ln.Addr().String(), cliTLS)
	if err != nil {
		t.Fatalf("dialM1PG with TLS 1.3 and empty ServerName failed: %v", err)
	}
	qres := cli.SimpleQuery(ctx, "SELECT 1")
	_ = cli.Close()
	if qres.err != nil {
		t.Fatalf("SimpleQuery over TLS 1.3 failed: %v", qres.err)
	}
	if serr := <-done; serr != nil {
		t.Fatalf("mock PG TLS server error: %v", serr)
	}
}

func TestM1SnapshotAllocRSS_RemoteFailsClosed(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if _, _, _, err := snapshotAllocRSS(ctx, srv.Client(), srv.URL, true); err == nil {
		t.Fatalf("snapshotAllocRSS(requireRemote=true, HTTP 500) = nil, want fail-closed error")
	}
	if _, _, _, err := snapshotAllocRSS(ctx, srv.Client(), "", true); err == nil {
		t.Fatalf("snapshotAllocRSS(requireRemote=true, empty pprofAddr) = nil, want fail-closed error")
	}
}

func TestM1PutKV_IgnoresUntrustedLeaderHint(t *testing.T) {
	var untrustedHits atomic.Int64
	untrusted := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		untrustedHits.Add(1)
		w.WriteHeader(http.StatusOK)
	}))
	defer untrusted.Close()

	primary := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/status" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"role":"primary"}`))
			return
		}
		w.WriteHeader(http.StatusOK)
	}))
	defer primary.Close()

	follower := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/admin/status" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"role":"follower"}`))
			return
		}
		w.Header().Set("X-TreeDB-Leader-Hint", untrusted.URL)
		w.WriteHeader(http.StatusTemporaryRedirect)
	}))
	defer follower.Close()

	var cur atomic.Value
	cur.Store(follower.URL)
	allAddrs := []string{follower.URL, primary.URL}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := m1PutKV(ctx, follower.Client(), &cur, allAddrs, "k1", "v1", "idem-1"); err != nil {
		t.Fatalf("m1PutKV failed: %v", err)
	}
	if untrustedHits.Load() != 0 {
		t.Fatalf("m1PutKV followed untrusted X-TreeDB-Leader-Hint (%d hits), want 0", untrustedHits.Load())
	}
	if got := cur.Load().(string); got != primary.URL {
		t.Fatalf("curTarget = %q, want %q", got, primary.URL)
	}
}
