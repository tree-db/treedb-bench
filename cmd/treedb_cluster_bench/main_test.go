package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/jepsenhttp"
)

func TestCLI_SmokeAllDriversB6EDNAndJSONOutput(t *testing.T) {
	tmp := t.TempDir()
	outJSON := filepath.Join(tmp, "report.json")
	outMD := filepath.Join(tmp, "report.md")
	ednDir := filepath.Join(tmp, "edn")
	vizDir := filepath.Join(tmp, "viz")

	code := run([]string{
		"-drivers=all",
		"-cells=B6",
		"-scale=smoke",
		"-fsync=false",
		"-out-json=" + outJSON,
		"-out-md=" + outMD,
		"-jepsen-edn=" + ednDir + "/",
		"-jepsen-viz=" + vizDir + "/",
		"-jepsen-seed=7",
	})
	if code != 0 {
		t.Fatalf("expected exit code 0, got %d", code)
	}

	for _, p := range []string{
		outJSON,
		outMD,
		filepath.Join(ednDir, "etcd-multiraft.b6.edn"),
		filepath.Join(ednDir, "safekeeper.b6.edn"),
		filepath.Join(ednDir, "s3cas.b6.edn"),
		filepath.Join(ednDir, "treedb-cluster-hot.b6.edn"),
		filepath.Join(ednDir, "treedb-cluster-cold.b6.edn"),
		filepath.Join(ednDir, "treedb-cluster-selfhosted.b6.edn"),
		filepath.Join(vizDir, "etcd-multiraft.b6.html"),
		filepath.Join(vizDir, "safekeeper.b6.html"),
		filepath.Join(vizDir, "s3cas.b6.html"),
		filepath.Join(vizDir, "treedb-cluster-hot.b6.html"),
		filepath.Join(vizDir, "treedb-cluster-cold.b6.html"),
		filepath.Join(vizDir, "treedb-cluster-selfhosted.b6.html"),
	} {
		info, err := os.Stat(p)
		if err != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty artifact %q, err=%v", p, err)
		}
	}
}

func TestCLI_SmokeAllDriversB5ReportsNonZeroS3Telemetry(t *testing.T) {
	tmp := t.TempDir()
	outJSON := filepath.Join(tmp, "b5.json")
	code := run([]string{
		"-drivers=all",
		"-cells=B5",
		"-scale=smoke",
		"-fsync=false",
		"-out-json=" + outJSON,
	})
	if code != 0 {
		t.Fatalf("expected B5 smoke exit code 0, got %d", code)
	}
	raw, err := os.ReadFile(outJSON)
	if err != nil {
		t.Fatalf("read %s: %v", outJSON, err)
	}
	var rep clusterbench.SuiteReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal B5 report: %v", err)
	}
	if !rep.Passed || len(rep.Results) != 6 {
		t.Fatalf("expected 6 passing B5 results, got passed=%v len=%d", rep.Passed, len(rep.Results))
	}
	for _, r := range rep.Results {
		if !r.Passed {
			t.Fatalf("driver %s B5 failed: %s", r.Driver, r.Error)
		}
		tel := r.Telemetry
		if r.Driver == "treedb-cluster-selfhosted" {
			if tel.S3PutCount != 0 || tel.S3GetCount != 0 || tel.S3BytesWritten != 0 || tel.S3BytesRead != 0 {
				t.Fatalf("driver %s B5 must not touch S3 in Mode A selfhosted: %+v", r.Driver, tel)
			}
		} else {
			if tel.S3PutCount == 0 || tel.S3GetCount == 0 || tel.S3BytesWritten == 0 || tel.S3BytesRead == 0 {
				t.Fatalf("driver %s B5 reported zero S3 telemetry against suite-owned ObjStoreURL: %+v", r.Driver, tel)
			}
		}
		if r.B5 == nil || r.B5.SnapshotBytes <= 0 || r.B5.WireBytes < r.B5.SnapshotBytes {
			t.Fatalf("driver %s B5 WireBytes must include snapshot transfer (>= SnapshotBytes): b5=%+v", r.Driver, r.B5)
		}
	}
}

func TestCLI_DurableB5RejoinsUnderForegroundWrites(t *testing.T) {
	outJSON := filepath.Join(t.TempDir(), "b5.json")
	if code := run([]string{
		"-drivers=treedb-cluster-hot,treedb-cluster-cold,treedb-cluster-selfhosted",
		"-cells=B5",
		"-scale=smoke",
		"-fsync=true",
		"-out-json=" + outJSON,
	}); code != 0 {
		t.Fatalf("durable B5 exited with %d", code)
	}

	raw, err := os.ReadFile(outJSON)
	if err != nil {
		t.Fatal(err)
	}
	var report clusterbench.SuiteReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if !report.Passed || len(report.Results) != 3 {
		t.Fatalf("expected three passing B5 results, got %+v", report)
	}
	for _, result := range report.Results {
		b5 := result.B5
		if !result.Passed || b5 == nil || b5.BurstKeys != 128 || b5.VerifiedKeys != 128 ||
			b5.SnapshotBytes == 0 || b5.ForegroundWriteOps == 0 {
			t.Fatalf("%s: expected a snapshot rejoin with 128 verified keys and foreground writes, got %+v", result.Driver, b5)
		}
	}
}

func TestCLI_ServeJepsenLifecycleAndEndpoints(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tmp := t.TempDir()
	readyFile := filepath.Join(tmp, "ready.url")
	readyCh := make(chan string, 1)
	exitCh := make(chan int, 1)

	go func() {
		code := runServeJepsen(ctx, []string{
			"-listen=127.0.0.1:0",
			"-driver=etcd-multiraft",
			"-nodes=3",
			"-partitions=2",
			"-rtt=500us",
			"-jitter=100us",
			"-fsync=false",
			"-s3-latency=1ms",
			"-data-dir=" + filepath.Join(tmp, "data"),
			"-ready-file=" + readyFile,
		}, func(addr string) {
			readyCh <- addr
		})
		exitCh <- code
	}()

	var addr string
	select {
	case addr = <-readyCh:
	case code := <-exitCh:
		t.Fatalf("serve-jepsen exited early with code %d before ready", code)
	case <-time.After(20 * time.Second):
		cancel()
		t.Fatalf("timed out waiting for serve-jepsen readiness")
	}

	baseURL := "http://" + addr
	rawReady, err := os.ReadFile(readyFile)
	if err != nil {
		t.Fatalf("read ready-file: %v", err)
	}
	if strings.TrimSpace(string(rawReady)) != baseURL {
		t.Fatalf("ready-file=%q, want %q", strings.TrimSpace(string(rawReady)), baseURL)
	}

	post := func(path, body string) (*http.Response, []byte) {
		t.Helper()
		resp, err := http.Post(baseURL+path, "application/json", strings.NewReader(body))
		if err != nil {
			t.Fatalf("POST %s: %v", path, err)
		}
		raw, err := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if err != nil {
			t.Fatalf("ReadAll %s: %v", path, err)
		}
		return resp, raw
	}

	// 1. /v1/health
	resp, err := http.Get(baseURL + "/v1/health")
	if err != nil {
		t.Fatalf("GET /v1/health: %v", err)
	}
	raw, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d body=%s", resp.StatusCode, raw)
	}
	var health jepsenhttp.HealthResponse
	if err := json.Unmarshal(raw, &health); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	if !health.OK || health.Driver != "etcd-multiraft" || !health.Capabilities.CAS || !health.Capabilities.AppendTxn || !health.Capabilities.LinkMatrix {
		t.Fatalf("unexpected health response: %+v", health)
	}

	// 2. Write -> Read -> CAS
	resp, raw = post("/v1/kv/write", `{"partition":1,"key":"k","value":"v1"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = post("/v1/kv/read", `{"partition":1,"key":"k","consistency":"linearizable"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("read status=%d body=%s", resp.StatusCode, raw)
	}
	var rr jepsenhttp.ReadResponse
	if err := json.Unmarshal(raw, &rr); err != nil || !rr.Found || rr.Value != "v1" {
		t.Fatalf("unexpected read response: %s err=%v", raw, err)
	}
	resp, raw = post("/v1/kv/cas", `{"partition":1,"key":"k","expected_exists":true,"expected_value":"v1","new_value":"v2"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cas status=%d body=%s", resp.StatusCode, raw)
	}
	var cr jepsenhttp.CASResponse
	if err := json.Unmarshal(raw, &cr); err != nil || !cr.Swapped || cr.ActualValue != "v2" {
		t.Fatalf("unexpected cas response: %s err=%v", raw, err)
	}

	// 3. /v1/txn/append
	resp, raw = post("/v1/txn/append", `{"partition":1,"ops":[{"type":"append","key":"a","value":11},{"type":"r","key":"a"}]}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("txn/append status=%d body=%s", resp.StatusCode, raw)
	}
	var tr jepsenhttp.TxnAppendResponse
	if err := json.Unmarshal(raw, &tr); err != nil || len(tr.Ops) != 2 || tr.Ops[1].Result == nil || len(*tr.Ops[1].Result) != 1 || (*tr.Ops[1].Result)[0] != 11 {
		t.Fatalf("unexpected txn/append response: %s err=%v", raw, err)
	}

	// 4. /v1/admin/nemesis
	resp, raw = post("/v1/admin/nemesis", `{"action":"partition-majorities-ring"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("nemesis partition-majorities-ring status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = post("/v1/admin/nemesis", `{"action":"heal"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("nemesis heal status=%d body=%s", resp.StatusCode, raw)
	}

	// 5. Clean shutdown on context cancellation (equivalent to SIGINT/SIGTERM).
	cancel()
	select {
	case code := <-exitCh:
		if code != 0 {
			t.Fatalf("expected clean exit code 0 after cancel, got %d", code)
		}
	case <-time.After(15 * time.Second):
		t.Fatalf("serve-jepsen did not shut down within 15s")
	}
}

func TestCLI_ServeJepsenAlreadyCancelledContext(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	exitCh := make(chan int, 1)
	go func() {
		exitCh <- runServeJepsen(ctx, []string{
			"-listen=127.0.0.1:0",
			"-driver=etcd-multiraft",
			"-nodes=3",
			"-partitions=1",
			"-fsync=false",
		}, nil)
	}()

	select {
	case code := <-exitCh:
		if code != 0 {
			t.Fatalf("expected exit code 0 for already-cancelled context, got %d", code)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("serve-jepsen hung on already-cancelled context")
	}
}

func TestCLI_SuiteM1AndM2RejectLegacyProfileFlags(t *testing.T) {
	cases := []struct {
		name string
		args []string
	}{
		{"m1_cpuprofile", []string{"-suite=m1", "-cpuprofile=/tmp/test-m1.cpu"}},
		{"m1_memprofile", []string{"-suite=m1", "-memprofile=/tmp/test-m1.mem"}},
		{"m2_cpuprofile", []string{"-suite=m2", "-cpuprofile=/tmp/test-m2.cpu"}},
		{"m2_memprofile", []string{"-suite=m2", "-memprofile=/tmp/test-m2.mem"}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if code := run(tc.args); code != 2 {
				t.Fatalf("run(%v) = %d, want exit code 2", tc.args, code)
			}
		})
	}
}

func TestReadLimitedM2KVBody_RejectsOversizedPayloadWith413(t *testing.T) {
	// Within limit succeeds with full body preserved.
	okReq := httptest.NewRequest(http.MethodPut, "/v1/m2/kv?range_id=1&key=k", bytes.NewReader([]byte("hello")))
	okRec := httptest.NewRecorder()
	body, status, err := readLimitedM2KVBody(okRec, okReq, 16)
	if err != nil || status != http.StatusOK || string(body) != "hello" {
		t.Fatalf("within-limit body=%q status=%d err=%v, want hello/200/nil", string(body), status, err)
	}

	// Exceeding limit fails closed with HTTP 413 Request Entity Too Large.
	bigReq := httptest.NewRequest(http.MethodPut, "/v1/m2/kv?range_id=1&key=k", bytes.NewReader(bytes.Repeat([]byte("x"), 17)))
	bigRec := httptest.NewRecorder()
	_, status, err = readLimitedM2KVBody(bigRec, bigReq, 16)
	if err == nil || status != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized payload status=%d err=%v, want 413 + non-nil error", status, err)
	}
}
