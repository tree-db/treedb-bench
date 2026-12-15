package jepsenhttp_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/etcdmultiraft"
	"github.com/tree-db/treedb-bench/clusterbench/jepsenhttp"
)

// minimalMockDriver implements ONLY clusterbench.ClusterDriver (and NONE of
// CASDriver, AppendTxnDriver, LinkMatrixDriver, PauseableDriver, S3FaultDriver,
// or LeaderAwareDriver) to verify strict fail-closed HTTP 501 behavior.
type minimalMockDriver struct {
	mu           sync.Mutex
	kv           map[string][]byte
	getCalls     atomic.Int64
	putCalls     atomic.Int64
	putErr       error
	getErr       error
	partitioned  []int
	killed       []int
	restarted    []int
	healedCount  int
	snapRequests []uint64
}

func newMinimalMockDriver() *minimalMockDriver {
	return &minimalMockDriver{
		kv: make(map[string][]byte),
	}
}

func (m *minimalMockDriver) Name() string { return "minimal-mock" }

func (m *minimalMockDriver) Start(context.Context, clusterbench.ClusterConfig) error { return nil }

func (m *minimalMockDriver) Put(_ context.Context, partition uint64, key, val []byte) error {
	m.putCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.putErr != nil {
		return m.putErr
	}
	m.kv[string(key)] = append([]byte(nil), val...)
	return nil
}

func (m *minimalMockDriver) Get(_ context.Context, partition uint64, key []byte, _ clusterbench.ReadConsistency) ([]byte, bool, error) {
	m.getCalls.Add(1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.getErr != nil {
		return nil, false, m.getErr
	}
	v, ok := m.kv[string(key)]
	if !ok {
		return nil, false, nil
	}
	return append([]byte(nil), v...), true, nil
}

func (m *minimalMockDriver) Delete(_ context.Context, _ uint64, key []byte) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.kv, string(key))
	return nil
}

func (m *minimalMockDriver) KillNode(_ context.Context, nodeID int) error {
	m.mu.Lock()
	m.killed = append(m.killed, nodeID)
	m.mu.Unlock()
	return nil
}

func (m *minimalMockDriver) RestartNode(_ context.Context, nodeID int) error {
	m.mu.Lock()
	m.restarted = append(m.restarted, nodeID)
	m.mu.Unlock()
	return nil
}

func (m *minimalMockDriver) PartitionNode(nodeID int) error {
	m.mu.Lock()
	m.partitioned = append(m.partitioned, nodeID)
	m.mu.Unlock()
	return nil
}

func (m *minimalMockDriver) HealNetwork() error {
	m.mu.Lock()
	m.healedCount++
	m.mu.Unlock()
	return nil
}

func (m *minimalMockDriver) SetLinkDelay(time.Duration, time.Duration) {}

func (m *minimalMockDriver) TriggerSnapshotAndRejoin(_ context.Context, partition uint64, laggingNodeID int) (clusterbench.SnapshotRejoinResult, error) {
	m.mu.Lock()
	m.snapRequests = append(m.snapRequests, partition)
	m.mu.Unlock()
	return clusterbench.SnapshotRejoinResult{
		Partition:     partition,
		LaggingNodeID: laggingNodeID,
		SnapshotID:    "mock-snap-1",
		SnapshotBytes: 1024,
		WireBytes:     1024,
		ReplayEntries: 2,
		Duration:      5 * time.Millisecond,
	}, nil
}

func (m *minimalMockDriver) Telemetry(context.Context) (clusterbench.ClusterTelemetry, error) {
	return clusterbench.ClusterTelemetry{StorageLayout: "mock"}, nil
}

func (m *minimalMockDriver) Close() error { return nil }

func doJSON(t *testing.T, method, url, body string) (*http.Response, []byte) {
	t.Helper()
	var r io.Reader
	if body != "" {
		r = strings.NewReader(body)
	}
	req, err := http.NewRequest(method, url, r)
	if err != nil {
		t.Fatalf("NewRequest(%s %s): %v", method, url, err)
	}
	if body != "" {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("Do(%s %s): %v", method, url, err)
	}
	raw, err := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	if err != nil {
		t.Fatalf("ReadAll(%s %s): %v", method, url, err)
	}
	return resp, raw
}

func TestServer_FailClosed501WhenOptionalInterfacesMissing(t *testing.T) {
	mock := newMinimalMockDriver()
	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock,
		Nodes:      3,
		Partitions: 2,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Health must honestly advertise all optional capabilities as false.
	resp, raw := doJSON(t, http.MethodGet, ts.URL+"/v1/health", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d body=%s", resp.StatusCode, raw)
	}
	var health jepsenhttp.HealthResponse
	if err := json.Unmarshal(raw, &health); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	if health.Capabilities.CAS || health.Capabilities.AppendTxn || health.Capabilities.LinkMatrix ||
		health.Capabilities.PauseNode || health.Capabilities.S3Fault || health.Capabilities.LeaderAware {
		t.Fatalf("expected all optional capabilities false for minimal mock, got %+v", health.Capabilities)
	}

	// /v1/kv/cas must strictly fail closed with HTTP 501 and NEVER call Get/Put.
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/cas",
		`{"partition":1,"key":"k1","expected_exists":false,"new_value":"v1"}`)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("expected 501 for /v1/kv/cas without CASDriver, got %d body=%s", resp.StatusCode, raw)
	}
	var errResp jepsenhttp.ErrorResponse
	if err := json.Unmarshal(raw, &errResp); err != nil {
		t.Fatalf("unmarshal cas 501: %v", err)
	}
	if errResp.Code != "not_implemented" || errResp.Ambiguous {
		t.Fatalf("unexpected cas 501 payload: %+v", errResp)
	}

	// /v1/txn/append must strictly fail closed with HTTP 501 and NEVER call Get/Put.
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/txn/append",
		`{"partition":1,"ops":[{"type":"r","key":"k1"},{"type":"append","key":"k1","value":1}]}`)
	if resp.StatusCode != http.StatusNotImplemented {
		t.Fatalf("expected 501 for /v1/txn/append without AppendTxnDriver, got %d body=%s", resp.StatusCode, raw)
	}
	if mock.getCalls.Load() != 0 || mock.putCalls.Load() != 0 {
		t.Fatalf("server must never emulate CAS/TxnAppend via Get/Put (got get=%d put=%d)",
			mock.getCalls.Load(), mock.putCalls.Load())
	}

	// Unsupported nemesis actions must return HTTP 501 rather than silently faking them.
	for _, action := range []string{
		"partition-majorities-ring",
		"partition-halves",
		"pause-node",
		"resume-node",
		"s3-fault",
		"kill-leader",
	} {
		resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis",
			`{"action":"`+action+`","node":1}`)
		if resp.StatusCode != http.StatusNotImplemented {
			t.Fatalf("action %q: expected 501 on minimal mock, got %d body=%s", action, resp.StatusCode, raw)
		}
	}

	// Core ClusterDriver nemesis actions (partition-one, kill-node, restart-node, heal) still succeed.
	for _, payload := range []string{
		`{"action":"partition-one","node":2}`,
		`{"action":"kill-node","node":3}`,
		`{"action":"restart-node","node":3}`,
		`{"action":"heal"}`,
	} {
		resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis", payload)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("payload %s: expected 200, got %d body=%s", payload, resp.StatusCode, raw)
		}
	}
}

func TestServer_ValidationAndErrorClassification(t *testing.T) {
	mock := newMinimalMockDriver()
	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:       mock,
		Nodes:        3,
		Partitions:   2,
		MaxBodyBytes: 256,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// Wrong HTTP method -> 405.
	resp, _ := doJSON(t, http.MethodPost, ts.URL+"/v1/health", `{}`)
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on POST /v1/health, got %d", resp.StatusCode)
	}
	resp, _ = doJSON(t, http.MethodGet, ts.URL+"/v1/kv/read", "")
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 on GET /v1/kv/read, got %d", resp.StatusCode)
	}

	// Invalid partition -> 400.
	resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/kv/read", `{"partition":0,"key":"k1"}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for partition=0, got %d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/read", `{"partition":3,"key":"k1"}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for partition=3, got %d body=%s", resp.StatusCode, raw)
	}

	// Invalid consistency -> 400.
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/read", `{"partition":1,"key":"k1","consistency":"stale"}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid consistency, got %d body=%s", resp.StatusCode, raw)
	}

	// Trailing JSON token -> 400.
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/write", `{"partition":1,"key":"k1","value":"v1"}{"extra":1}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for trailing JSON, got %d body=%s", resp.StatusCode, raw)
	}

	// Oversized request body -> 413.
	bigVal := strings.Repeat("x", 512)
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/write", `{"partition":1,"key":"k1","value":"`+bigVal+`"}`)
	if resp.StatusCode != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d body=%s", resp.StatusCode, raw)
	}

	// Deterministic ErrPreconditionFail -> 412 with ambiguous=false.
	mock.mu.Lock()
	mock.putErr = clusterbench.ErrPreconditionFail
	mock.mu.Unlock()
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/write", `{"partition":1,"key":"k1","value":"v1"}`)
	if resp.StatusCode != http.StatusPreconditionFailed {
		t.Fatalf("expected 412 for ErrPreconditionFail, got %d body=%s", resp.StatusCode, raw)
	}
	var errResp jepsenhttp.ErrorResponse
	if err := json.Unmarshal(raw, &errResp); err != nil {
		t.Fatalf("unmarshal 412: %v", err)
	}
	if errResp.Ambiguous || errResp.Code != "precondition_failed" {
		t.Fatalf("unexpected 412 payload: %+v", errResp)
	}

	// Ambiguous write timeout -> 504 with ambiguous=true.
	mock.mu.Lock()
	mock.putErr = clusterbench.ErrAmbiguousWrite
	mock.mu.Unlock()
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/write", `{"partition":1,"key":"k1","value":"v1"}`)
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 for ErrAmbiguousWrite, got %d body=%s", resp.StatusCode, raw)
	}
	errResp = jepsenhttp.ErrorResponse{}
	if err := json.Unmarshal(raw, &errResp); err != nil {
		t.Fatalf("unmarshal 504: %v", err)
	}
	if !errResp.Ambiguous || errResp.Code != "ambiguous_write" {
		t.Fatalf("unexpected 504 payload: %+v", errResp)
	}

	// Read timeout -> 504 with ambiguous=false (reads are side-effect-free).
	mock.mu.Lock()
	mock.putErr = nil
	mock.getErr = context.DeadlineExceeded
	mock.mu.Unlock()
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/kv/read", `{"partition":1,"key":"k1"}`)
	if resp.StatusCode != http.StatusGatewayTimeout {
		t.Fatalf("expected 504 for read timeout, got %d body=%s", resp.StatusCode, raw)
	}
	errResp = jepsenhttp.ErrorResponse{}
	if err := json.Unmarshal(raw, &errResp); err != nil {
		t.Fatalf("unmarshal read 504: %v", err)
	}
	if errResp.Ambiguous || errResp.Code != "timeout" {
		t.Fatalf("unexpected read 504 payload: %+v", errResp)
	}
}

func TestServer_RoundTripEtcdMultiRaftAndNemesis(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
		PutLatency: 1 * time.Millisecond,
		GetLatency: 500 * time.Microsecond,
	})
	if err != nil {
		t.Fatalf("NewS3Sim: %v", err)
	}
	defer func() { _ = s3.Close() }()

	drv := etcdmultiraft.New()
	if err := drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:        3,
		Partitions:   2,
		DataDir:      t.TempDir(),
		LinkDelay:    500 * time.Microsecond,
		LinkJitter:   100 * time.Microsecond,
		FSync:        false,
		ObjStoreURL:  s3.URL(),
		S3PutLatency: 1 * time.Millisecond,
		S3GetLatency: 500 * time.Microsecond,
	}); err != nil {
		t.Fatalf("etcdmultiraft.Start: %v", err)
	}
	defer func() { _ = drv.Close() }()

	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     drv,
		S3Sim:      s3,
		Nodes:      3,
		Partitions: 2,
		Seed:       42,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}

	// Verify Serve + graceful Shutdown over a real TCP listener.
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	baseURL := "http://" + ln.Addr().String()
	serveDone := make(chan error, 1)
	go func() {
		serveDone <- srv.Serve(ln)
	}()
	defer func() {
		sctx, scancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer scancel()
		if err := srv.Shutdown(sctx); err != nil {
			t.Errorf("Shutdown: %v", err)
		}
		if err := <-serveDone; err != nil {
			t.Errorf("Serve returned error: %v", err)
		}
	}()

	// 1. GET /v1/health
	resp, raw := doJSON(t, http.MethodGet, baseURL+"/v1/health", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d body=%s", resp.StatusCode, raw)
	}
	var health jepsenhttp.HealthResponse
	if err := json.Unmarshal(raw, &health); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	if !health.OK || health.Driver != "etcd-multiraft" || health.Nodes != 3 || health.Partitions != 2 {
		t.Fatalf("unexpected health header: %+v", health)
	}
	if !health.Capabilities.CAS || !health.Capabilities.AppendTxn || !health.Capabilities.LinkMatrix ||
		!health.Capabilities.PauseNode || !health.Capabilities.S3Fault || !health.Capabilities.LeaderAware {
		t.Fatalf("expected all capabilities true for etcd-multiraft, got %+v", health.Capabilities)
	}

	// 2. Read missing key -> found=false.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/read",
		`{"partition":1,"key":"reg-1","consistency":"linearizable"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("read missing status=%d body=%s", resp.StatusCode, raw)
	}
	var rr jepsenhttp.ReadResponse
	if err := json.Unmarshal(raw, &rr); err != nil {
		t.Fatalf("unmarshal read: %v", err)
	}
	if rr.Found {
		t.Fatalf("expected found=false for missing key, got %+v", rr)
	}

	// 3. Write -> linearizable & eventual read -> exact value.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/write",
		`{"partition":1,"key":"reg-1","value":"hello"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("write status=%d body=%s", resp.StatusCode, raw)
	}
	for _, cons := range []string{"linearizable", "eventual"} {
		resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/read",
			`{"partition":1,"key":"reg-1","consistency":"`+cons+`"}`)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("read(%s) status=%d body=%s", cons, resp.StatusCode, raw)
		}
		rr = jepsenhttp.ReadResponse{}
		if err := json.Unmarshal(raw, &rr); err != nil {
			t.Fatalf("unmarshal read(%s): %v", cons, err)
		}
		if !rr.Found || rr.Value != "hello" {
			t.Fatalf("read(%s) got %+v, want found=true value=hello", cons, rr)
		}
	}

	// 4. CAS: mismatch returns swapped=false, match returns swapped=true.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/cas",
		`{"partition":1,"key":"reg-1","expected_exists":true,"expected_value":"wrong","new_value":"v2"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cas mismatch status=%d body=%s", resp.StatusCode, raw)
	}
	var cr jepsenhttp.CASResponse
	if err := json.Unmarshal(raw, &cr); err != nil {
		t.Fatalf("unmarshal cas mismatch: %v", err)
	}
	if cr.Swapped || !cr.ActualExists || cr.ActualValue != "hello" {
		t.Fatalf("unexpected cas mismatch result: %+v", cr)
	}

	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/cas",
		`{"partition":1,"key":"reg-1","expected_exists":true,"expected_value":"hello","new_value":"v2"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cas match status=%d body=%s", resp.StatusCode, raw)
	}
	cr = jepsenhttp.CASResponse{}
	if err := json.Unmarshal(raw, &cr); err != nil {
		t.Fatalf("unmarshal cas match: %v", err)
	}
	if !cr.Swapped || !cr.ActualExists || cr.ActualValue != "v2" {
		t.Fatalf("unexpected cas match result: %+v", cr)
	}

	// CAS create-if-absent on new key.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/cas",
		`{"partition":1,"key":"reg-new","expected_exists":false,"new_value":"init"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("cas create status=%d body=%s", resp.StatusCode, raw)
	}
	cr = jepsenhttp.CASResponse{}
	if err := json.Unmarshal(raw, &cr); err != nil {
		t.Fatalf("unmarshal cas create: %v", err)
	}
	if !cr.Swapped || !cr.ActualExists || cr.ActualValue != "init" {
		t.Fatalf("unexpected cas create result: %+v", cr)
	}

	// Delete + verify missing.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/delete",
		`{"partition":1,"key":"reg-new"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("delete status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/read",
		`{"partition":1,"key":"reg-new"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("read deleted status=%d body=%s", resp.StatusCode, raw)
	}
	rr = jepsenhttp.ReadResponse{}
	_ = json.Unmarshal(raw, &rr)
	if rr.Found {
		t.Fatalf("expected deleted key found=false, got %+v", rr)
	}

	// 5. /v1/txn/append: multi-key Elle list-append with empty list [] and value 0 preserved!
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/txn/append",
		`{"partition":1,"ops":[{"type":"r","key":"l1"},{"type":"append","key":"l1","value":0},{"type":"append","key":"l1","value":42},{"type":"r","key":"l1"},{"type":"append","key":"l2","value":7}]}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("txn/append status=%d body=%s", resp.StatusCode, raw)
	}
	if !bytes.Contains(raw, []byte(`"result":[]`)) {
		t.Fatalf("expected explicit empty JSON array \"result\":[] for unwritten list read, got %s", raw)
	}
	if !bytes.Contains(raw, []byte(`"value":0`)) {
		t.Fatalf("expected explicit \"value\":0 preserved in JSON response, got %s", raw)
	}
	var tr jepsenhttp.TxnAppendResponse
	if err := json.Unmarshal(raw, &tr); err != nil {
		t.Fatalf("unmarshal txn/append: %v", err)
	}
	if len(tr.Ops) != 5 || tr.Ops[3].Result == nil || len(*tr.Ops[3].Result) != 2 || (*tr.Ops[3].Result)[0] != 0 || (*tr.Ops[3].Result)[1] != 42 {
		t.Fatalf("unexpected txn/append result: %+v raw=%s", tr, raw)
	}

	// Bad append op (missing value) -> 400.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/txn/append",
		`{"partition":1,"ops":[{"type":"append","key":"l1"}]}`)
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("expected 400 for append missing value, got %d body=%s", resp.StatusCode, raw)
	}

	// 6. /v1/admin/nemesis full catalog round-trip.
	nemesisSteps := []struct {
		payload string
		action  string
	}{
		{`{"action":"partition-one","partition":1,"seed":7}`, "partition-one"},
		{`{"action":"heal"}`, "heal"},
		{`{"action":"partition-halves","seed":11}`, "partition-halves"},
		{`{"action":"heal"}`, "heal"},
		{`{"action":"partition-majorities-ring","duration_ms":60}`, "partition-majorities-ring"},
		{`{"action":"pause-node","node":2}`, "pause-node"},
		{`{"action":"resume-node","node":2}`, "resume-node"},
		{`{"action":"s3-fault","s3_fault":{"extra_put_latency_ms":5,"error_503_rate":0.25},"seed":99}`, "s3-fault"},
		{`{"action":"heal"}`, "heal"},
		{`{"action":"kill-leader","partition":1}`, "kill-leader"},
		{`{"action":"heal"}`, "heal"},
	}
	for _, step := range nemesisSteps {
		resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/admin/nemesis", step.payload)
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("nemesis %s status=%d body=%s", step.payload, resp.StatusCode, raw)
		}
		var nr jepsenhttp.NemesisResponse
		if err := json.Unmarshal(raw, &nr); err != nil {
			t.Fatalf("unmarshal nemesis %s: %v", step.payload, err)
		}
		if !nr.OK || nr.Action != step.action {
			t.Fatalf("unexpected nemesis response for %s: %+v", step.payload, nr)
		}
	}

	// Confirm cluster serves linearizable read after full nemesis sequence.
	var postHealOK bool
	for attempt := 0; attempt < 30; attempt++ {
		resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/kv/read",
			`{"partition":1,"key":"reg-1","consistency":"linearizable"}`)
		if resp.StatusCode == http.StatusOK {
			rr = jepsenhttp.ReadResponse{}
			if json.Unmarshal(raw, &rr) == nil && rr.Found && rr.Value == "v2" {
				postHealOK = true
				break
			}
		}
		time.Sleep(50 * time.Millisecond)
	}
	if !postHealOK {
		t.Fatalf("cluster did not serve linearizable post-heal read of reg-1=v2")
	}

	// 7. /v1/admin/snapshot round-trip.
	resp, raw = doJSON(t, http.MethodPost, baseURL+"/v1/admin/snapshot", `{"partition":1}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("snapshot status=%d body=%s", resp.StatusCode, raw)
	}
	var sr jepsenhttp.SnapshotResponse
	if err := json.Unmarshal(raw, &sr); err != nil {
		t.Fatalf("unmarshal snapshot: %v", err)
	}
	if !sr.OK || sr.Partition != 1 || sr.SnapshotID == "" || sr.SnapshotBytes <= 0 || sr.WireBytes < sr.SnapshotBytes {
		t.Fatalf("unexpected snapshot response: %+v", sr)
	}

	// 8. Concurrent traffic + nemesis under -race.
	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		workerID := i
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 10; j++ {
				_, _ = doJSON(t, http.MethodPost, baseURL+"/v1/kv/write",
					`{"partition":2,"key":"race-k","value":"w"}`)
				_, _ = doJSON(t, http.MethodPost, baseURL+"/v1/kv/read",
					`{"partition":2,"key":"race-k","consistency":"linearizable"}`)
				if workerID == 0 && j == 3 {
					_, _ = doJSON(t, http.MethodPost, baseURL+"/v1/admin/nemesis",
						`{"action":"partition-majorities-ring","duration_ms":40}`)
				}
			}
		}()
	}
	wg.Wait()
}

// Compile-time check that NewServer rejects nil Driver cleanly.
func TestNewServer_NilDriverRejected(t *testing.T) {
	if _, err := jepsenhttp.NewServer(jepsenhttp.Config{}); err == nil {
		t.Fatalf("expected error for nil Driver")
	}
	// Verify errors.Is sentinel sanity used in tests.
	if !errors.Is(clusterbench.ErrAmbiguousWrite, clusterbench.ErrAmbiguousWrite) {
		t.Fatalf("sentinel mismatch")
	}
}

func TestServer_ShutdownBeforeServeNeverBlocks(t *testing.T) {
	// 1. Deterministic ordering: Shutdown called strictly before Serve.
	mock := newMinimalMockDriver()
	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock,
		Nodes:      3,
		Partitions: 1,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("net.Listen: %v", err)
	}
	if err := srv.Shutdown(context.Background()); err != nil {
		t.Fatalf("Shutdown before Serve: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- srv.Serve(ln)
	}()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Serve after Shutdown returned unexpected error: %v", err)
		}
	case <-time.After(3 * time.Second):
		_ = ln.Close()
		t.Fatalf("Serve blocked after Shutdown was already called")
	}

	// 2. Concurrent race stress: Serve and Shutdown raced across 20 fresh servers.
	for i := 0; i < 20; i++ {
		s, err := jepsenhttp.NewServer(jepsenhttp.Config{
			Driver:     mock,
			Nodes:      3,
			Partitions: 1,
		})
		if err != nil {
			t.Fatalf("iter %d NewServer: %v", i, err)
		}
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("iter %d Listen: %v", i, err)
		}
		serveCh := make(chan error, 1)
		shutCh := make(chan error, 1)
		go func() {
			serveCh <- s.Serve(l)
		}()
		go func() {
			sctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			shutCh <- s.Shutdown(sctx)
		}()
		select {
		case serr := <-serveCh:
			if serr != nil {
				t.Fatalf("iter %d Serve error: %v", i, serr)
			}
		case <-time.After(3 * time.Second):
			_ = l.Close()
			t.Fatalf("iter %d Serve deadlocked racing with Shutdown", i)
		}
		select {
		case herr := <-shutCh:
			if herr != nil {
				t.Fatalf("iter %d Shutdown error: %v", i, herr)
			}
		case <-time.After(3 * time.Second):
			t.Fatalf("iter %d Shutdown timed out", i)
		}
	}
}

type linkMatrixMockDriver struct {
	*minimalMockDriver
	ringCalls atomic.Int64
}

func (m *linkMatrixMockDriver) BlockLink(int, int) error         { return nil }
func (m *linkMatrixMockDriver) SetPartitionGroups([][]int) error { return nil }
func (m *linkMatrixMockDriver) SetMajoritiesRing() error {
	m.ringCalls.Add(1)
	return nil
}

func TestServer_PartitionMajoritiesRingRejectsFewerThanThreeNodes(t *testing.T) {
	for _, nodes := range []int{1, 2} {
		mock := &linkMatrixMockDriver{minimalMockDriver: newMinimalMockDriver()}
		srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
			Driver:     mock,
			Nodes:      nodes,
			Partitions: 1,
		})
		if err != nil {
			t.Fatalf("nodes=%d NewServer: %v", nodes, err)
		}
		ts := httptest.NewServer(srv.Handler())
		resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis", `{"action":"partition-majorities-ring"}`)
		ts.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Fatalf("nodes=%d expected 400 for partition-majorities-ring, got %d body=%s", nodes, resp.StatusCode, raw)
		}
		var errResp jepsenhttp.ErrorResponse
		if err := json.Unmarshal(raw, &errResp); err != nil {
			t.Fatalf("nodes=%d unmarshal error: %v", nodes, err)
		}
		if errResp.Code != "invalid_cluster_size" || errResp.Ambiguous {
			t.Fatalf("nodes=%d unexpected error payload: %+v", nodes, errResp)
		}
		if mock.ringCalls.Load() != 0 {
			t.Fatalf("nodes=%d SetMajoritiesRing must not be called for < 3 nodes", nodes)
		}
	}

	// 3-node cluster succeeds and delegates to SetMajoritiesRing.
	mock3 := &linkMatrixMockDriver{minimalMockDriver: newMinimalMockDriver()}
	srv3, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock3,
		Nodes:      3,
		Partitions: 1,
	})
	if err != nil {
		t.Fatalf("nodes=3 NewServer: %v", err)
	}
	ts3 := httptest.NewServer(srv3.Handler())
	defer ts3.Close()
	resp, raw := doJSON(t, http.MethodPost, ts3.URL+"/v1/admin/nemesis", `{"action":"partition-majorities-ring"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("nodes=3 expected 200 for partition-majorities-ring, got %d body=%s", resp.StatusCode, raw)
	}
	if mock3.ringCalls.Load() != 1 {
		t.Fatalf("nodes=3 expected 1 SetMajoritiesRing call, got %d", mock3.ringCalls.Load())
	}
}

func TestServer_S3FaultReportsObservedRequestsAndInjectedFaults(t *testing.T) {
	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
		PutLatency: 0,
		GetLatency: 0,
	})
	if err != nil {
		t.Fatalf("NewS3Sim: %v", err)
	}
	defer func() { _ = s3.Close() }()

	// 1. Non-s3cas driver reports s3_fault=true but s3_fault_foreground=false,
	//    and heal after an unexercised s3-fault explicitly reports 0/0.
	mock := newMinimalMockDriver()
	srvNoFG, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock,
		DriverName: "etcd-multiraft",
		S3Sim:      s3,
		Nodes:      3,
		Partitions: 1,
	})
	if err != nil {
		t.Fatalf("NewServer(etcd-multiraft): %v", err)
	}
	tsNoFG := httptest.NewServer(srvNoFG.Handler())
	defer tsNoFG.Close()

	resp, raw := doJSON(t, http.MethodGet, tsNoFG.URL+"/v1/health", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("health status=%d body=%s", resp.StatusCode, raw)
	}
	var hNoFG jepsenhttp.HealthResponse
	if err := json.Unmarshal(raw, &hNoFG); err != nil {
		t.Fatalf("unmarshal health: %v", err)
	}
	if !hNoFG.Capabilities.S3Fault || hNoFG.Capabilities.S3FaultForeground {
		t.Fatalf("expected s3_fault=true s3_fault_foreground=false for etcd-multiraft, got %+v", hNoFG.Capabilities)
	}

	resp, raw = doJSON(t, http.MethodPost, tsNoFG.URL+"/v1/admin/nemesis",
		`{"action":"s3-fault","s3_fault":{"fail_all_503":true}}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("s3-fault start status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doJSON(t, http.MethodPost, tsNoFG.URL+"/v1/admin/nemesis", `{"action":"heal"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("heal status=%d body=%s", resp.StatusCode, raw)
	}
	var healZero jepsenhttp.NemesisResponse
	if err := json.Unmarshal(raw, &healZero); err != nil {
		t.Fatalf("unmarshal healZero: %v", err)
	}
	if healZero.S3RequestsDuringFault == nil || healZero.S3FaultsInjected == nil ||
		*healZero.S3RequestsDuringFault != 0 || *healZero.S3FaultsInjected != 0 {
		t.Fatalf("expected explicit 0/0 s3 fault counters when no S3 traffic occurred, got %+v raw=%s", healZero, raw)
	}

	// 2. s3cas driver advertises s3_fault_foreground=true and heal reports
	//    non-zero s3_requests_during_fault and s3_faults_injected when S3 traffic hits the fault.
	srvFG, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock,
		DriverName: "s3cas",
		S3Sim:      s3,
		Nodes:      3,
		Partitions: 1,
	})
	if err != nil {
		t.Fatalf("NewServer(s3cas): %v", err)
	}
	tsFG := httptest.NewServer(srvFG.Handler())
	defer tsFG.Close()

	resp, raw = doJSON(t, http.MethodGet, tsFG.URL+"/v1/health", "")
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("s3cas health status=%d body=%s", resp.StatusCode, raw)
	}
	var hFG jepsenhttp.HealthResponse
	if err := json.Unmarshal(raw, &hFG); err != nil {
		t.Fatalf("unmarshal s3cas health: %v", err)
	}
	if !hFG.Capabilities.S3Fault || !hFG.Capabilities.S3FaultForeground {
		t.Fatalf("expected s3_fault=true s3_fault_foreground=true for s3cas, got %+v", hFG.Capabilities)
	}

	resp, raw = doJSON(t, http.MethodPost, tsFG.URL+"/v1/admin/nemesis",
		`{"action":"s3-fault","s3_fault":{"fail_all_503":true}}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("s3cas s3-fault start status=%d body=%s", resp.StatusCode, raw)
	}
	s3cli := clusterbench.NewS3Client(s3.URL())
	for i := 0; i < 3; i++ {
		_, _ = s3cli.Put(context.Background(), "probe-key", []byte("val"))
	}
	resp, raw = doJSON(t, http.MethodPost, tsFG.URL+"/v1/admin/nemesis", `{"action":"heal"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("s3cas heal status=%d body=%s", resp.StatusCode, raw)
	}
	var healHit jepsenhttp.NemesisResponse
	if err := json.Unmarshal(raw, &healHit); err != nil {
		t.Fatalf("unmarshal healHit: %v", err)
	}
	if healHit.S3RequestsDuringFault == nil || healHit.S3FaultsInjected == nil ||
		*healHit.S3RequestsDuringFault != 3 || *healHit.S3FaultsInjected != 3 {
		t.Fatalf("expected 3/3 s3 fault counters during fail_all_503 window, got %+v raw=%s", healHit, raw)
	}
}

func TestServer_ConcurrentNemesisOpsSerializedBookkeeping(t *testing.T) {
	mock := newMinimalMockDriver()
	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock,
		DriverName: "mock-race",
		Nodes:      3,
		Partitions: 1,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	var wg sync.WaitGroup
	errCh := make(chan error, 64)
	actions := []string{
		`{"action":"kill-node","node":1}`,
		`{"action":"restart-node","node":1}`,
		`{"action":"restart-node"}`,
		`{"action":"heal"}`,
	}
	for g := 0; g < 8; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			cli := &http.Client{Timeout: 5 * time.Second}
			for i := 0; i < 12; i++ {
				body := actions[(id+i)%len(actions)]
				req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/admin/nemesis", strings.NewReader(body))
				if err != nil {
					errCh <- err
					return
				}
				req.Header.Set("Content-Type", "application/json")
				resp, err := cli.Do(req)
				if err != nil {
					errCh <- err
					return
				}
				_, _ = io.ReadAll(resp.Body)
				_ = resp.Body.Close()
				if resp.StatusCode != http.StatusOK {
					errCh <- errors.New("unexpected non-200 status during concurrent nemesis")
					return
				}
			}
		}(g)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent nemesis error: %v", err)
	}

	// Final heal succeeds and leaves no unrecovered killed nodes.
	resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis", `{"action":"heal"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("final heal status=%d body=%s", resp.StatusCode, raw)
	}
}

type pauseableMockDriver struct {
	*minimalMockDriver
	pmu         sync.Mutex
	pausedState map[int]bool
	resumeCount map[int]int
}

func newPauseableMockDriver() *pauseableMockDriver {
	return &pauseableMockDriver{
		minimalMockDriver: newMinimalMockDriver(),
		pausedState:       make(map[int]bool),
		resumeCount:       make(map[int]int),
	}
}

func (p *pauseableMockDriver) PauseNode(nodeID int) error {
	p.pmu.Lock()
	defer p.pmu.Unlock()
	p.pausedState[nodeID] = true
	return nil
}

func (p *pauseableMockDriver) ResumeNode(nodeID int) error {
	p.pmu.Lock()
	defer p.pmu.Unlock()
	p.pausedState[nodeID] = false
	p.resumeCount[nodeID]++
	return nil
}

func (p *pauseableMockDriver) isPaused(nodeID int) bool {
	p.pmu.Lock()
	defer p.pmu.Unlock()
	return p.pausedState[nodeID]
}

func (p *pauseableMockDriver) resumes(nodeID int) int {
	p.pmu.Lock()
	defer p.pmu.Unlock()
	return p.resumeCount[nodeID]
}

func TestServer_TimedFaultGenerationPreventsUndoingNewerInjection(t *testing.T) {
	s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{})
	if err != nil {
		t.Fatalf("NewS3Sim: %v", err)
	}
	defer func() { _ = s3.Close() }()

	mock := newPauseableMockDriver()
	srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
		Driver:     mock,
		DriverName: "s3cas",
		S3Sim:      s3,
		Nodes:      3,
		Partitions: 1,
	})
	if err != nil {
		t.Fatalf("NewServer: %v", err)
	}
	ts := httptest.NewServer(srv.Handler())
	defer ts.Close()

	// 1. Timed pause-node superseded by resume-node + new untimed pause-node must NOT undo the newer pause.
	type callRes struct {
		status int
		body   jepsenhttp.NemesisResponse
		raw    []byte
		err    error
	}
	pauseDone := make(chan callRes, 1)
	go func() {
		cli := &http.Client{Timeout: 5 * time.Second}
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/admin/nemesis",
			strings.NewReader(`{"action":"pause-node","node":1,"duration_ms":180}`))
		if err != nil {
			pauseDone <- callRes{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			pauseDone <- callRes{err: err}
			return
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		var nr jepsenhttp.NemesisResponse
		_ = json.Unmarshal(raw, &nr)
		pauseDone <- callRes{status: resp.StatusCode, body: nr, raw: raw}
	}()

	// Wait until initial pause has taken effect.
	deadline := time.Now().Add(2 * time.Second)
	for !mock.isPaused(1) && time.Now().Before(deadline) {
		time.Sleep(5 * time.Millisecond)
	}
	if !mock.isPaused(1) {
		t.Fatal("expected node 1 to be paused by initial timed pause-node")
	}

	// Explicitly resume and immediately inject a newer untimed pause on node 1.
	resp, raw := doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis", `{"action":"resume-node","node":1}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("resume-node status=%d body=%s", resp.StatusCode, raw)
	}
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis", `{"action":"pause-node","node":1}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second pause-node status=%d body=%s", resp.StatusCode, raw)
	}

	// Wait for the original 180ms timer to expire.
	pr := <-pauseDone
	if pr.err != nil {
		t.Fatalf("initial timed pause-node error: %v", pr.err)
	}
	if pr.status != http.StatusOK {
		t.Fatalf("initial timed pause-node status=%d raw=%s", pr.status, pr.raw)
	}
	if pr.body.Healed {
		t.Fatalf("superseded timed pause-node must report healed=false, got %+v", pr.body)
	}
	if !mock.isPaused(1) {
		t.Fatal("expired timed pause-node illegally resumed node 1 after newer pause-node")
	}
	if got := mock.resumes(1); got != 1 {
		t.Fatalf("expected exactly 1 resume call on node 1, got %d", got)
	}

	// 2. Timed s3-fault superseded by a newer untimed s3-fault must NOT clear faults or double-report stats.
	s3Done := make(chan callRes, 1)
	go func() {
		cli := &http.Client{Timeout: 5 * time.Second}
		req, err := http.NewRequest(http.MethodPost, ts.URL+"/v1/admin/nemesis",
			strings.NewReader(`{"action":"s3-fault","duration_ms":180,"s3_fault":{"fail_all_503":true}}`))
		if err != nil {
			s3Done <- callRes{err: err}
			return
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := cli.Do(req)
		if err != nil {
			s3Done <- callRes{err: err}
			return
		}
		raw, _ := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		var nr jepsenhttp.NemesisResponse
		_ = json.Unmarshal(raw, &nr)
		s3Done <- callRes{status: resp.StatusCode, body: nr, raw: raw}
	}()

	time.Sleep(40 * time.Millisecond)
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis",
		`{"action":"s3-fault","s3_fault":{"fail_all_503":true}}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("second s3-fault status=%d body=%s", resp.StatusCode, raw)
	}

	sr := <-s3Done
	if sr.err != nil {
		t.Fatalf("initial timed s3-fault error: %v", sr.err)
	}
	if sr.status != http.StatusOK {
		t.Fatalf("initial timed s3-fault status=%d raw=%s", sr.status, sr.raw)
	}
	if sr.body.Healed || sr.body.S3RequestsDuringFault != nil || sr.body.S3FaultsInjected != nil {
		t.Fatalf("superseded timed s3-fault must not clear or report stats, got %+v", sr.body)
	}

	// Verify S3 fault from second untimed injection is STILL active after first timer expired.
	s3cli := clusterbench.NewS3Client(s3.URL())
	if _, err := s3cli.Put(context.Background(), "gen-check", []byte("v")); err == nil {
		t.Fatal("expected S3 fail_all_503 fault to remain active after superseded timed s3-fault expired")
	}

	// Heal clears both paused node 1 and active S3 fault and reports the single S3 fault window once.
	resp, raw = doJSON(t, http.MethodPost, ts.URL+"/v1/admin/nemesis", `{"action":"heal"}`)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("final heal status=%d body=%s", resp.StatusCode, raw)
	}
	var healResp jepsenhttp.NemesisResponse
	if err := json.Unmarshal(raw, &healResp); err != nil {
		t.Fatalf("unmarshal healResp: %v", err)
	}
	if healResp.S3RequestsDuringFault == nil || *healResp.S3RequestsDuringFault < 1 ||
		healResp.S3FaultsInjected == nil || *healResp.S3FaultsInjected < 1 {
		t.Fatalf("expected heal to report active S3 fault window counters, got %+v raw=%s", healResp, raw)
	}
	if mock.isPaused(1) {
		t.Fatal("expected final heal to resume node 1")
	}
	if _, err := s3cli.Put(context.Background(), "gen-check-ok", []byte("v")); err != nil {
		t.Fatalf("expected S3 put to succeed after heal: %v", err)
	}
}
