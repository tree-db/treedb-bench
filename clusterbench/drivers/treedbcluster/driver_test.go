package treedbcluster_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
	"github.com/tree-db/treedb-bench/clusterbench/drivers/treedbcluster"
	"github.com/tree-db/treedb-bench/clusterbench/jepsenhttp"
)

var allProductionDrivers = []string{
	treedbcluster.DriverNameHot,
	treedbcluster.DriverNameCold,
	treedbcluster.DriverNameSelfHosted,
}

func startTestCluster(
	t *testing.T,
	drvName string,
	nodes, partitions int,
	withS3 bool,
) (clusterbench.ClusterDriver, *clusterbench.S3Sim) {
	t.Helper()
	var s3 *clusterbench.S3Sim
	var objURL string
	if withS3 {
		var err error
		s3, err = clusterbench.NewS3Sim(clusterbench.S3SimConfig{
			PutLatency: 1 * time.Millisecond,
			GetLatency: 500 * time.Microsecond,
		})
		if err != nil {
			t.Fatalf("NewS3Sim: %v", err)
		}
		t.Cleanup(func() { _ = s3.Close() })
		objURL = s3.URL()
	}

	drv, err := clusterbench.NewDriver(drvName)
	if err != nil {
		t.Fatalf("NewDriver(%q): %v", drvName, err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	err = drv.Start(ctx, clusterbench.ClusterConfig{
		Nodes:        nodes,
		Partitions:   partitions,
		DataDir:      t.TempDir(),
		LinkDelay:    500 * time.Microsecond,
		LinkJitter:   100 * time.Microsecond,
		FSync:        false,
		ObjStoreURL:  objURL,
		S3PutLatency: 1 * time.Millisecond,
		S3GetLatency: 500 * time.Microsecond,
		Extra: map[string]string{
			"initial_leader": "1",
			"batch_window":   "1ms",
		},
	})
	if err != nil {
		t.Fatalf("Start(%q): %v", drvName, err)
	}
	t.Cleanup(func() { _ = drv.Close() })
	return drv, s3
}

func TestDrivers_CoreCRUDCASTxnAppendAndTelemetry(t *testing.T) {
	for _, drvName := range allProductionDrivers {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, _ := startTestCluster(t, drvName, 3, 2, true)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			// Put + Linearizable Get + Eventual Get + Delete across partitions 1..2.
			for p := uint64(1); p <= 2; p++ {
				key := []byte(fmt.Sprintf("k-p%d", p))
				val := []byte(fmt.Sprintf("v-p%d", p))
				if err := drv.Put(ctx, p, key, val); err != nil {
					t.Fatalf("Put p%d: %v", p, err)
				}
				got, found, err := drv.Get(ctx, p, key, clusterbench.ReadLinearizable)
				if err != nil || !found || !bytes.Equal(got, val) {
					t.Fatalf("Linearizable Get p%d: got=(%q,%v,%v) want=(%q,true,nil)", p, got, found, err, val)
				}
				gotEv, foundEv, err := drv.Get(ctx, p, key, clusterbench.ReadEventual)
				if err != nil || !foundEv || !bytes.Equal(gotEv, val) {
					t.Fatalf("Eventual Get p%d: got=(%q,%v,%v) want=(%q,true,nil)", p, gotEv, foundEv, err, val)
				}

				// LeaderAwareDriver & ReplicaVerifyDriver.
				ld := drv.(clusterbench.LeaderAwareDriver)
				leaderID, ok := ld.LeaderNode(p)
				if !ok || leaderID < 1 || leaderID > 3 {
					t.Fatalf("LeaderNode(p%d) = (%d,%v)", p, leaderID, ok)
				}
				rv := drv.(clusterbench.ReplicaVerifyDriver)
				rvVal, rvFound, err := rv.GetFromNode(ctx, leaderID, p, key)
				if err != nil || !rvFound || !bytes.Equal(rvVal, val) {
					t.Fatalf("GetFromNode(node=%d, p%d) = (%q,%v,%v)", leaderID, p, rvVal, rvFound, err)
				}

				if err := drv.Delete(ctx, p, key); err != nil {
					t.Fatalf("Delete p%d: %v", p, err)
				}
				_, found, err = drv.Get(ctx, p, key, clusterbench.ReadLinearizable)
				if err != nil || found {
					t.Fatalf("Get after Delete p%d: found=%v err=%v", p, found, err)
				}
			}

			// Atomic CASDriver tests.
			casDrv := drv.(clusterbench.CASDriver)
			swapped, actualVal, actualExists, err := casDrv.CAS(ctx, 1, []byte("reg"), false, nil, []byte("v1"))
			if err != nil || !swapped || !actualExists || string(actualVal) != "v1" {
				t.Fatalf("CAS create: swapped=%v exists=%v val=%q err=%v", swapped, actualExists, actualVal, err)
			}
			swapped, actualVal, actualExists, err = casDrv.CAS(ctx, 1, []byte("reg"), true, []byte("wrong"), []byte("v2"))
			if err != nil || swapped || !actualExists || string(actualVal) != "v1" {
				t.Fatalf("CAS mismatch: swapped=%v exists=%v val=%q err=%v", swapped, actualExists, actualVal, err)
			}
			swapped, actualVal, actualExists, err = casDrv.CAS(ctx, 1, []byte("reg"), true, []byte("v1"), []byte("v2"))
			if err != nil || !swapped || !actualExists || string(actualVal) != "v2" {
				t.Fatalf("CAS swap: swapped=%v exists=%v val=%q err=%v", swapped, actualExists, actualVal, err)
			}

			// Atomic Elle AppendTxnDriver tests (read-your-own-writes + multi-key).
			txnDrv := drv.(clusterbench.AppendTxnDriver)
			res1, err := txnDrv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
				{Kind: clusterbench.TxnOpRead, Key: "a"},
				{Kind: clusterbench.TxnOpAppend, Key: "a", Value: 1},
				{Kind: clusterbench.TxnOpAppend, Key: "b", Value: 10},
				{Kind: clusterbench.TxnOpRead, Key: "a"},
			})
			if err != nil {
				t.Fatalf("TxnAppend 1: %v", err)
			}
			if len(res1) != 4 || len(res1[0].Result) != 0 || len(res1[3].Result) != 1 || res1[3].Result[0] != 1 {
				t.Fatalf("unexpected TxnAppend 1 result: %+v", res1)
			}
			res2, err := txnDrv.TxnAppend(ctx, 1, []clusterbench.TxnAppendOp{
				{Kind: clusterbench.TxnOpAppend, Key: "a", Value: 2},
				{Kind: clusterbench.TxnOpRead, Key: "a"},
				{Kind: clusterbench.TxnOpRead, Key: "b"},
			})
			if err != nil {
				t.Fatalf("TxnAppend 2: %v", err)
			}
			if len(res2) != 3 || len(res2[1].Result) != 2 || res2[1].Result[0] != 1 || res2[1].Result[1] != 2 || len(res2[2].Result) != 1 || res2[2].Result[0] != 10 {
				t.Fatalf("unexpected TxnAppend 2 result: %+v", res2)
			}

			// Telemetry checks.
			tel, err := drv.Telemetry(ctx)
			if err != nil {
				t.Fatalf("Telemetry: %v", err)
			}
			if tel.DiskBytes <= 0 || tel.StorageLayout == "" {
				t.Fatalf("expected non-empty telemetry DiskBytes and StorageLayout: %+v", tel)
			}
			switch drvName {
			case treedbcluster.DriverNameSelfHosted:
				if tel.S3PutCount != 0 || tel.S3GetCount != 0 || tel.S3BytesWritten != 0 || tel.S3BytesRead != 0 {
					t.Fatalf("selfhosted must have zero S3 calls: %+v", tel)
				}
				if tel.WireBytesSent <= 0 || tel.WireBytesRecv <= 0 {
					t.Fatalf("selfhosted expected non-zero TCP Raft wire bytes: %+v", tel)
				}
			case treedbcluster.DriverNameHot:
				if tel.WireBytesSent <= 0 || tel.WireBytesRecv <= 0 {
					t.Fatalf("hot expected non-zero TCP Raft wire bytes: %+v", tel)
				}
			case treedbcluster.DriverNameCold:
				if tel.S3PutCount <= 0 || tel.S3BytesWritten <= 0 {
					t.Fatalf("cold expected non-zero S3 PUT telemetry: %+v", tel)
				}
			}
		})
	}
}

func TestDrivers_SnapshotAndRejoin(t *testing.T) {
	for _, drvName := range allProductionDrivers {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, s3 := startTestCluster(t, drvName, 3, 1, true)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			if err := drv.Put(ctx, 1, []byte("init"), []byte("ok")); err != nil {
				t.Fatalf("init Put: %v", err)
			}

			laggingNode := 3
			if ld, ok := drv.(clusterbench.LeaderAwareDriver); ok {
				if lid, found := ld.LeaderNode(1); found && lid == laggingNode {
					laggingNode = 2
				}
			}
			if err := drv.PartitionNode(laggingNode); err != nil {
				t.Fatalf("PartitionNode(%d): %v", laggingNode, err)
			}

			const burstKeys = 64
			payload := bytes.Repeat([]byte("Z"), 2048)
			for i := 0; i < burstKeys; i++ {
				k := []byte(fmt.Sprintf("burst-%04d", i))
				if err := drv.Put(ctx, 1, k, payload); err != nil {
					t.Fatalf("burst Put %d: %v", i, err)
				}
			}

			snapRes, err := drv.TriggerSnapshotAndRejoin(ctx, 1, laggingNode)
			if err != nil {
				t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
			}
			if snapRes.SnapshotBytes <= 0 {
				t.Fatalf("expected SnapshotBytes > 0, got %+v", snapRes)
			}
			if snapRes.WireBytes < snapRes.SnapshotBytes {
				t.Fatalf("expected WireBytes (%d) >= SnapshotBytes (%d)", snapRes.WireBytes, snapRes.SnapshotBytes)
			}

			rv := drv.(clusterbench.ReplicaVerifyDriver)
			for i := 0; i < burstKeys; i++ {
				k := []byte(fmt.Sprintf("burst-%04d", i))
				got, found, err := rv.GetFromNode(ctx, laggingNode, 1, k)
				if err != nil || !found || !bytes.Equal(got, payload) {
					t.Fatalf("GetFromNode(node=%d, key=%q) failed: found=%v len=%d err=%v", laggingNode, k, found, len(got), err)
				}
			}

			if drvName == treedbcluster.DriverNameSelfHosted {
				st := s3.Stats()
				if st.PutCount != 0 || st.GetCount != 0 || st.BytesWritten != 0 || st.BytesRead != 0 {
					t.Fatalf("selfhosted must not touch S3 during P2P snapshot rejoin, got S3 stats=%+v", st)
				}
			} else {
				tel, err := drv.Telemetry(ctx)
				if err != nil {
					t.Fatalf("Telemetry: %v", err)
				}
				if tel.S3PutCount == 0 || tel.S3GetCount == 0 {
					t.Fatalf("expected non-zero S3 Put/Get counts for %s, got %+v", drvName, tel)
				}
			}
		})
	}
}

func TestDrivers_PorcupineLinearizabilityUnderNemesisAndS3Faults(t *testing.T) {
	for _, drvName := range allProductionDrivers {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, s3 := startTestCluster(t, drvName, 3, 2, true)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			// Verify S3 412 fault injection explicitly on cold mode too by running a
			// dedicated 412 burst + recovery before the full nemesis schedule.
			if drvName == treedbcluster.DriverNameCold {
				if err := drv.Put(ctx, 1, []byte("pre412"), []byte("v0")); err != nil {
					t.Fatalf("pre412 Put: %v", err)
				}
				s3.SetFaultInjection(clusterbench.S3FaultConfig{
					Error412Rate: 0.45,
					Error503Rate: 0.2,
					Seed:         99,
				})
				sawAmbiguous := false
				for i := 0; i < 15; i++ {
					wctx, wcancel := context.WithTimeout(ctx, 2*time.Second)
					perr := drv.Put(wctx, 1, []byte("k412"), []byte(fmt.Sprintf("v-%d", i)))
					wcancel()
					if errors.Is(perr, clusterbench.ErrPreconditionFail) {
						t.Fatalf("cold 412 burst must not return definite ErrPreconditionFail (risk of false :fail): %v", perr)
					}
					if errors.Is(perr, clusterbench.ErrAmbiguousWrite) {
						sawAmbiguous = true
					}
				}
				s3.ClearFaults()
				if !sawAmbiguous {
					t.Logf("note: 412 burst did not surface ErrAmbiguousWrite directly (412 count=%d)", s3.Stats().Conflict412Count)
				}
				// Verify immediate post-412 recovery and zero lost writes!
				var recErr error
				for attempt := 0; attempt < 10; attempt++ {
					wctx, wcancel := context.WithTimeout(ctx, 3*time.Second)
					recErr = drv.Put(wctx, 1, []byte("post412"), []byte("recovered"))
					wcancel()
					if recErr == nil {
						break
					}
					time.Sleep(50 * time.Millisecond)
				}
				if recErr != nil {
					t.Fatalf("cold driver failed to recover after S3 412 burst: %v", recErr)
				}
				got, found, err := drv.Get(ctx, 1, []byte("pre412"), clusterbench.ReadLinearizable)
				if err != nil || !found || string(got) != "v0" {
					t.Fatalf("cold driver lost pre412 key after 412 failover: got=(%q,%v,%v)", got, found, err)
				}
			}

			history := clusterbench.NewHistoryRecorder(512)
			casDrv := drv.(clusterbench.CASDriver)

			type pKey struct {
				part uint64
				key  string
			}
			var (
				touchedMu sync.Mutex
				touched   = make(map[pKey]struct{})
				stopCh    = make(chan struct{})
				wg        sync.WaitGroup
			)

			classifyWrite := func(err error) clusterbench.OpOutcome {
				if err == nil {
					return clusterbench.OutcomeOK
				}
				if errors.Is(err, clusterbench.ErrPreconditionFail) {
					return clusterbench.OutcomeErr
				}
				return clusterbench.OutcomeAmbiguous
			}

			// 4 concurrent clients issuing Put, CAS, Linearizable Get under faults.
			for c := 0; c < 4; c++ {
				cid := c
				wg.Add(1)
				go func() {
					defer wg.Done()
					rng := rand.New(rand.NewSource(int64(101 + cid*31)))
					seq := 0
					lastSeen := make(map[pKey]string)
					for {
						select {
						case <-stopCh:
							return
						case <-ctx.Done():
							return
						default:
						}
						part := uint64(rng.Intn(2) + 1)
						key := fmt.Sprintf("rk%d", rng.Intn(3))
						pk := pKey{part: part, key: key}
						touchedMu.Lock()
						touched[pk] = struct{}{}
						touchedMu.Unlock()

						opCtx, opCancel := context.WithTimeout(ctx, 1500*time.Millisecond)
						switch rng.Intn(3) {
						case 0:
							val := fmt.Sprintf("c%d-v%d", cid, seq)
							seq++
							sNS := time.Now().UnixNano()
							err := drv.Put(opCtx, part, []byte(key), []byte(val))
							eNS := time.Now().UnixNano()
							if err == nil {
								lastSeen[pk] = val
							}
							history.Record(clusterbench.OpRecord{
								ClientID:  cid,
								Partition: part,
								Key:       key,
								Kind:      clusterbench.OpPut,
								InVal:     val,
								StartNS:   sNS,
								EndNS:     eNS,
								Outcome:   classifyWrite(err),
							})
						case 1:
							expVal, expFound := lastSeen[pk]
							newVal := fmt.Sprintf("c%d-cas%d", cid, seq)
							seq++
							sNS := time.Now().UnixNano()
							swapped, actVal, actFound, err := casDrv.CAS(opCtx, part, []byte(key), expFound, []byte(expVal), []byte(newVal))
							eNS := time.Now().UnixNano()
							if err == nil {
								if actFound {
									lastSeen[pk] = string(actVal)
								} else {
									delete(lastSeen, pk)
								}
							}
							history.Record(clusterbench.OpRecord{
								ClientID:      cid,
								Partition:     part,
								Key:           key,
								Kind:          clusterbench.OpCAS,
								InVal:         newVal,
								ExpectedFound: expFound,
								ExpectedVal:   expVal,
								CASOK:         swapped,
								OutVal:        string(actVal),
								OutFound:      actFound,
								StartNS:       sNS,
								EndNS:         eNS,
								Outcome:       classifyWrite(err),
							})
						default:
							sNS := time.Now().UnixNano()
							val, found, err := drv.Get(opCtx, part, []byte(key), clusterbench.ReadLinearizable)
							eNS := time.Now().UnixNano()
							outcome := clusterbench.OutcomeErr
							if err == nil {
								outcome = clusterbench.OutcomeOK
								if found {
									lastSeen[pk] = string(val)
								} else {
									delete(lastSeen, pk)
								}
							}
							history.Record(clusterbench.OpRecord{
								ClientID:  cid,
								Partition: part,
								Key:       key,
								Kind:      clusterbench.OpGet,
								OutVal:    string(val),
								OutFound:  found,
								StartNS:   sNS,
								EndNS:     eNS,
								Outcome:   outcome,
							})
						}
						opCancel()
					}
				}()
			}

			actions := []clusterbench.NemesisAction{
				clusterbench.NemesisPartitionOne,
				clusterbench.NemesisPartitionMajoritiesRing,
				clusterbench.NemesisKillLeader,
				clusterbench.NemesisPauseNode,
			}
			if drvName != treedbcluster.DriverNameSelfHosted {
				actions = append(actions, clusterbench.NemesisS3Fault)
			}
			nemSummary := clusterbench.RunNemesisSchedule(ctx, drv, s3, history, clusterbench.NemesisConfig{
				Seed:           42,
				Nodes:          3,
				Partitions:     2,
				FaultDuration:  200 * time.Millisecond,
				RecoveryWindow: 250 * time.Millisecond,
				Steps:          5,
				Actions:        actions,
			})
			close(stopCh)
			wg.Wait()

			if len(nemSummary.Errors) > 0 {
				t.Fatalf("nemesis errors: %v", nemSummary.Errors)
			}

			// Final linearizable read sweep on every touched key.
			touchedMu.Lock()
			keys := make([]pKey, 0, len(touched))
			for pk := range touched {
				keys = append(keys, pk)
			}
			touchedMu.Unlock()

			for _, pk := range keys {
				var (
					val   []byte
					found bool
					gerr  error
					sNS   int64
					eNS   int64
				)
				deadline := time.Now().Add(10 * time.Second)
				for time.Now().Before(deadline) {
					gctx, gcancel := context.WithTimeout(ctx, 2*time.Second)
					sNS = time.Now().UnixNano()
					val, found, gerr = drv.Get(gctx, pk.part, []byte(pk.key), clusterbench.ReadLinearizable)
					eNS = time.Now().UnixNano()
					gcancel()
					if gerr == nil {
						break
					}
					time.Sleep(30 * time.Millisecond)
				}
				if gerr != nil {
					t.Fatalf("final linearizable read p%d/%s failed: %v", pk.part, pk.key, gerr)
				}
				history.Record(clusterbench.OpRecord{
					ClientID:  99,
					Partition: pk.part,
					Key:       pk.key,
					Kind:      clusterbench.OpGet,
					OutVal:    string(val),
					OutFound:  found,
					StartNS:   sNS,
					EndNS:     eNS,
					Outcome:   clusterbench.OutcomeOK,
				})
			}

			linRes := clusterbench.VerifyLinearizabilityWithOptions(history.Snapshot(), clusterbench.VerifyOptions{
				Timeout: 20 * time.Second,
				Label:   drvName,
			})
			if !linRes.Passed || linRes.PorcupineStatus != "ok" || linRes.CommittedWritesLost != 0 {
				t.Fatalf("%s failed Porcupine linearizability check: %+v", drvName, linRes)
			}
			if linRes.CommittedWrites == 0 {
				t.Fatalf("%s expected > 0 committed writes in history, got %+v", drvName, linRes)
			}
		})
	}
}

func TestDrivers_JepsenHTTPServerEndToEnd(t *testing.T) {
	for _, drvName := range allProductionDrivers {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, s3 := startTestCluster(t, drvName, 3, 2, true)
			srv, err := jepsenhttp.NewServer(jepsenhttp.Config{
				Driver:         drv,
				DriverName:     drvName,
				S3Sim:          s3,
				Nodes:          3,
				Partitions:     2,
				DefaultTimeout: 5 * time.Second,
				Seed:           7,
			})
			if err != nil {
				t.Fatalf("jepsenhttp.NewServer: %v", err)
			}
			ts := httptest.NewServer(srv.Handler())
			defer ts.Close()

			post := func(path, body string) (*http.Response, []byte) {
				t.Helper()
				resp, err := http.Post(ts.URL+path, "application/json", strings.NewReader(body))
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

			// 1. /v1/health capabilities verification.
			resp, err := http.Get(ts.URL + "/v1/health")
			if err != nil {
				t.Fatalf("GET /v1/health: %v", err)
			}
			raw, _ := io.ReadAll(resp.Body)
			_ = resp.Body.Close()
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("/v1/health status=%d body=%s", resp.StatusCode, raw)
			}
			var health jepsenhttp.HealthResponse
			if err := json.Unmarshal(raw, &health); err != nil {
				t.Fatalf("unmarshal health: %v", err)
			}
			wantS3Foreground := drvName == treedbcluster.DriverNameCold
			wantLinkMatrix := drvName != treedbcluster.DriverNameCold
			if !health.OK ||
				health.Driver != drvName ||
				!health.Capabilities.CAS ||
				!health.Capabilities.AppendTxn ||
				health.Capabilities.LinkMatrix != wantLinkMatrix ||
				!health.Capabilities.PauseNode ||
				!health.Capabilities.LeaderAware ||
				health.Capabilities.S3FaultForeground != wantS3Foreground {
				t.Fatalf("unexpected health capabilities for %s: %+v (want LinkMatrix=%v S3FaultForeground=%v)",
					drvName, health.Capabilities, wantLinkMatrix, wantS3Foreground)
			}

			// 2. /v1/kv/cas
			resp, raw = post("/v1/kv/cas", `{"partition":1,"key":"x","expected_exists":false,"new_value":"init"}`)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("/v1/kv/cas create status=%d body=%s", resp.StatusCode, raw)
			}
			var cr jepsenhttp.CASResponse
			if err := json.Unmarshal(raw, &cr); err != nil || !cr.Swapped || !cr.ActualExists || cr.ActualValue != "init" {
				t.Fatalf("unexpected /v1/kv/cas create response: %s err=%v", raw, err)
			}
			resp, raw = post("/v1/kv/cas", `{"partition":1,"key":"x","expected_exists":true,"expected_value":"init","new_value":"next"}`)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("/v1/kv/cas swap status=%d body=%s", resp.StatusCode, raw)
			}
			if err := json.Unmarshal(raw, &cr); err != nil || !cr.Swapped || cr.ActualValue != "next" {
				t.Fatalf("unexpected /v1/kv/cas swap response: %s err=%v", raw, err)
			}

			// 3. /v1/txn/append
			resp, raw = post("/v1/txn/append", `{"partition":2,"ops":[{"type":"append","key":"list1","value":7},{"type":"append","key":"list1","value":9},{"type":"r","key":"list1"}]}`)
			if resp.StatusCode != http.StatusOK {
				t.Fatalf("/v1/txn/append status=%d body=%s", resp.StatusCode, raw)
			}
			var tr jepsenhttp.TxnAppendResponse
			if err := json.Unmarshal(raw, &tr); err != nil || len(tr.Ops) != 3 || tr.Ops[2].Result == nil || len(*tr.Ops[2].Result) != 2 || (*tr.Ops[2].Result)[0] != 7 || (*tr.Ops[2].Result)[1] != 9 {
				t.Fatalf("unexpected /v1/txn/append response: %s err=%v", raw, err)
			}

			// 4. /v1/admin/nemesis: link-matrix returns 200 on mesh drivers and 501 on cold.
			resp, raw = post("/v1/admin/nemesis", `{"action":"partition-majorities-ring"}`)
			wantRingStatus := http.StatusOK
			if !wantLinkMatrix {
				wantRingStatus = http.StatusNotImplemented
			}
			if resp.StatusCode != wantRingStatus {
				t.Fatalf("/v1/admin/nemesis partition-majorities-ring status=%d want=%d body=%s", resp.StatusCode, wantRingStatus, raw)
			}
			for _, body := range []string{
				`{"action":"partition-one","node":3}`,
				`{"action":"heal"}`,
				`{"action":"pause-node","node":3}`,
				`{"action":"heal"}`,
				`{"action":"kill-leader"}`,
				`{"action":"heal"}`,
			} {
				resp, raw = post("/v1/admin/nemesis", body)
				if resp.StatusCode != http.StatusOK {
					t.Fatalf("/v1/admin/nemesis %s status=%d body=%s", body, resp.StatusCode, raw)
				}
			}
		})
	}
}

func TestSelfHosted_CompactedWALRollingPrimaryCrashesAndRebuild(t *testing.T) {
	drv, s3 := startTestCluster(t, treedbcluster.DriverNameSelfHosted, 3, 1, true)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	expected := make(map[string]string)
	putKey := func(k, v string) {
		t.Helper()
		var lastErr error
		for attempt := 0; attempt < 20; attempt++ {
			wctx, wcancel := context.WithTimeout(ctx, 3*time.Second)
			err := drv.Put(wctx, 1, []byte(k), []byte(v))
			wcancel()
			if err == nil {
				expected[k] = v
				return
			}
			lastErr = err
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("Put(%q) failed after retries: %v", k, lastErr)
	}

	// 1. Write pre-compaction keys while all 3 nodes are healthy.
	for i := 0; i < 24; i++ {
		putKey(fmt.Sprintf("pre-%02d", i), fmt.Sprintf("pre-val-%02d", i))
	}

	// 2. Kill node 2 BEFORE burst writes + snapshot compaction so node 2's local
	//    DB directory falls strictly behind the compacted Safekeeper WAL floor.
	if err := drv.KillNode(ctx, 2); err != nil {
		t.Fatalf("KillNode(2): %v", err)
	}

	// 3. Write burst keys and run TriggerSnapshotAndRejoin(1, 3), exporting a P2P
	//    snapshot on node 1 and compacting Safekeeper WAL below the snapshot index.
	for i := 0; i < 32; i++ {
		putKey(fmt.Sprintf("burst-%02d", i), fmt.Sprintf("burst-val-%02d", i))
	}
	snapRes, err := drv.TriggerSnapshotAndRejoin(ctx, 1, 3)
	if err != nil {
		t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
	}
	if snapRes.SnapshotBytes <= 0 {
		t.Fatalf("expected SnapshotBytes > 0, got %+v", snapRes)
	}

	// 4. Write post-compaction keys.
	for i := 0; i < 16; i++ {
		putKey(fmt.Sprintf("post-%02d", i), fmt.Sprintf("post-val-%02d", i))
	}

	// 5. Restart node 2 (its old local dir is behind compacted WAL, forcing P2P
	//    snapshot restore + WAL tail replay), then run rolling primary crashes
	//    across ALL 3 nodes so every node takes over primary after compaction.
	if err := drv.RestartNode(ctx, 2); err != nil {
		t.Fatalf("RestartNode(2): %v", err)
	}

	for round, crashNode := range []int{1, 2, 3, 1} {
		if err := drv.KillNode(ctx, crashNode); err != nil {
			t.Fatalf("round %d KillNode(%d): %v", round, crashNode, err)
		}
		putKey(fmt.Sprintf("roll-%d-n%d", round, crashNode), fmt.Sprintf("ok-%d", round))
		if err := drv.RestartNode(ctx, crashNode); err != nil {
			t.Fatalf("round %d RestartNode(%d): %v", round, crashNode, err)
		}
	}

	// 6. Verify 100% of pre-, burst-, post-, and rolling-crash keys via
	//    linearizable Get AND direct GetFromNode on every node (1..3).
	rv := drv.(clusterbench.ReplicaVerifyDriver)
	for k, want := range expected {
		got, found, err := drv.Get(ctx, 1, []byte(k), clusterbench.ReadLinearizable)
		if err != nil || !found || string(got) != want {
			t.Fatalf("Linearizable Get(%q) = (%q,%v,%v), want (%q,true,nil)", k, got, found, err, want)
		}
		for nodeID := 1; nodeID <= 3; nodeID++ {
			deadline := time.Now().Add(5 * time.Second)
			var (
				rgot   []byte
				rfound bool
				rerr   error
			)
			for time.Now().Before(deadline) {
				rgot, rfound, rerr = rv.GetFromNode(ctx, nodeID, 1, []byte(k))
				if rerr == nil && rfound && string(rgot) == want {
					break
				}
				time.Sleep(25 * time.Millisecond)
			}
			if rerr != nil || !rfound || string(rgot) != want {
				t.Fatalf("GetFromNode(node=%d, key=%q) = (%q,%v,%v), want (%q,true,nil)", nodeID, k, rgot, rfound, rerr, want)
			}
		}
	}

	// 7. Verify Mode A selfhosted never touched S3.
	st := s3.Stats()
	if st.PutCount != 0 || st.GetCount != 0 || st.BytesWritten != 0 || st.BytesRead != 0 {
		t.Fatalf("selfhosted touched S3 during compacted rebuild: %+v", st)
	}
}

func TestDrivers_FollowerKillRestartReopensHostAndCatchesUp(t *testing.T) {
	for _, drvName := range []string{
		treedbcluster.DriverNameHot,
		treedbcluster.DriverNameSelfHosted,
	} {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, _ := startTestCluster(t, drvName, 3, 2, true)
			ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
			defer cancel()

			ld := drv.(clusterbench.LeaderAwareDriver)
			rv := drv.(clusterbench.ReplicaVerifyDriver)

			// Seed keys across both partitions.
			for p := uint64(1); p <= 2; p++ {
				if err := drv.Put(ctx, p, []byte("seed"), []byte(fmt.Sprintf("v0-p%d", p))); err != nil {
					t.Fatalf("Put seed p%d: %v", p, err)
				}
			}

			leader1, ok := ld.LeaderNode(1)
			if !ok {
				t.Fatalf("LeaderNode(1) not found")
			}
			followerID := 3
			if followerID == leader1 {
				followerID = 2
			}

			// Run two full kill -> write -> restart -> verify cycles on followerID.
			for cycle := 1; cycle <= 2; cycle++ {
				if err := drv.KillNode(ctx, followerID); err != nil {
					t.Fatalf("cycle %d KillNode(%d): %v", cycle, followerID, err)
				}
				if _, _, err := rv.GetFromNode(ctx, followerID, 1, []byte("seed")); err == nil {
					t.Fatalf("cycle %d expected GetFromNode to fail while node %d is killed", cycle, followerID)
				}

				k := fmt.Sprintf("while-down-%d", cycle)
				v := fmt.Sprintf("val-%d", cycle)
				for p := uint64(1); p <= 2; p++ {
					if err := drv.Put(ctx, p, []byte(k), []byte(v)); err != nil {
						t.Fatalf("cycle %d Put p%d/%s: %v", cycle, p, k, err)
					}
				}

				if err := drv.RestartNode(ctx, followerID); err != nil {
					t.Fatalf("cycle %d RestartNode(%d): %v", cycle, followerID, err)
				}

				// Host MUST be reopened and caught up immediately after RestartNode.
				for p := uint64(1); p <= 2; p++ {
					got, found, err := rv.GetFromNode(ctx, followerID, p, []byte(k))
					if err != nil || !found || string(got) != v {
						t.Fatalf("cycle %d GetFromNode(node=%d, p%d, %q) = (%q,%v,%v), want (%q,true,nil)",
							cycle, followerID, p, k, got, found, err, v)
					}
				}

				// Subsequent writes must continue replicating to the reopened standby.
				afterKey := fmt.Sprintf("after-restart-%d", cycle)
				afterVal := fmt.Sprintf("after-val-%d", cycle)
				if err := drv.Put(ctx, 1, []byte(afterKey), []byte(afterVal)); err != nil {
					t.Fatalf("cycle %d Put %s: %v", cycle, afterKey, err)
				}
				deadline := time.Now().Add(5 * time.Second)
				var (
					ag   []byte
					af   bool
					aerr error
				)
				for time.Now().Before(deadline) {
					ag, af, aerr = rv.GetFromNode(ctx, followerID, 1, []byte(afterKey))
					if aerr == nil && af && string(ag) == afterVal {
						break
					}
					time.Sleep(25 * time.Millisecond)
				}
				if aerr != nil || !af || string(ag) != afterVal {
					t.Fatalf("cycle %d reopened standby node %d missed post-restart write %q: (%q,%v,%v)",
						cycle, followerID, afterKey, ag, af, aerr)
				}
			}
		})
	}
}

func TestDrivers_LinkMatrixInterfaceContract(t *testing.T) {
	cases := []struct {
		name           string
		wantLinkMatrix bool
	}{
		{name: treedbcluster.DriverNameHot, wantLinkMatrix: true},
		{name: treedbcluster.DriverNameCold, wantLinkMatrix: false},
		{name: treedbcluster.DriverNameSelfHosted, wantLinkMatrix: true},
	}
	for _, tc := range cases {
		drv, err := clusterbench.NewDriver(tc.name)
		if err != nil {
			t.Fatalf("NewDriver(%s): %v", tc.name, err)
		}
		_, isLinkMatrix := drv.(clusterbench.LinkMatrixDriver)
		if isLinkMatrix != tc.wantLinkMatrix {
			t.Fatalf("%s implements LinkMatrixDriver=%v, want %v", tc.name, isLinkMatrix, tc.wantLinkMatrix)
		}
		if _, ok := drv.(clusterbench.CASDriver); !ok {
			t.Fatalf("%s must implement CASDriver", tc.name)
		}
		if _, ok := drv.(clusterbench.AppendTxnDriver); !ok {
			t.Fatalf("%s must implement AppendTxnDriver", tc.name)
		}
		if _, ok := drv.(clusterbench.ReplicaVerifyDriver); !ok {
			t.Fatalf("%s must implement ReplicaVerifyDriver", tc.name)
		}
		if _, ok := drv.(clusterbench.LeaderAwareDriver); !ok {
			t.Fatalf("%s must implement LeaderAwareDriver", tc.name)
		}
		if _, ok := drv.(clusterbench.PauseableDriver); !ok {
			t.Fatalf("%s must implement PauseableDriver", tc.name)
		}
		wantS3Fault := tc.name != treedbcluster.DriverNameSelfHosted
		if _, ok := drv.(clusterbench.S3FaultDriver); ok != wantS3Fault {
			t.Fatalf("%s implements S3FaultDriver=%v, want %v", tc.name, ok, wantS3Fault)
		}
	}
}

func TestDrivers_RecoveredStandbyAdvancesThroughMissedEpochs(t *testing.T) {
	for _, drvName := range []string{
		treedbcluster.DriverNameHot,
		treedbcluster.DriverNameSelfHosted,
	} {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			// Use a 5-node cluster so a follower (node 5) can remain paused or
			// partitioned while primary crashes force multiple epoch failovers
			// with an active 3/5 quorum.
			drv, _ := startTestCluster(t, drvName, 5, 1, true)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			pd := drv.(clusterbench.PauseableDriver)
			rv := drv.(clusterbench.ReplicaVerifyDriver)

			putRetry := func(k, v string) {
				t.Helper()
				var lastErr error
				for attempt := 0; attempt < 25; attempt++ {
					wctx, wcancel := context.WithTimeout(ctx, 3*time.Second)
					err := drv.Put(wctx, 1, []byte(k), []byte(v))
					wcancel()
					if err == nil {
						return
					}
					lastErr = err
					time.Sleep(50 * time.Millisecond)
				}
				t.Fatalf("Put(%q) failed after retries: %v", k, lastErr)
			}

			waitNodeKey := func(nodeID int, k, want string) {
				t.Helper()
				deadline := time.Now().Add(8 * time.Second)
				var (
					got   []byte
					found bool
					err   error
				)
				for time.Now().Before(deadline) {
					rctx, rcancel := context.WithTimeout(ctx, 1*time.Second)
					got, found, err = rv.GetFromNode(rctx, nodeID, 1, []byte(k))
					rcancel()
					if err == nil && found && string(got) == want {
						return
					}
					time.Sleep(30 * time.Millisecond)
				}
				t.Fatalf("GetFromNode(node=%d, key=%q) = (%q,%v,%v), want (%q,true,nil)", nodeID, k, got, found, err, want)
			}

			// Epoch 1 baseline write.
			putRetry("e1", "v1")
			waitNodeKey(5, "e1", "v1")

			// 1. Pause follower node 5 across TWO failovers (epoch 1 -> 2 -> 3).
			if err := pd.PauseNode(5); err != nil {
				t.Fatalf("PauseNode(5): %v", err)
			}
			if err := drv.KillNode(ctx, 1); err != nil {
				t.Fatalf("KillNode(1): %v", err)
			}
			putRetry("e2", "v2")
			if err := drv.RestartNode(ctx, 1); err != nil {
				t.Fatalf("RestartNode(1): %v", err)
			}
			if err := drv.KillNode(ctx, 2); err != nil {
				t.Fatalf("KillNode(2): %v", err)
			}
			putRetry("e3", "v3")
			if err := drv.RestartNode(ctx, 2); err != nil {
				t.Fatalf("RestartNode(2): %v", err)
			}

			// Resume node 5 with NO subsequent writes: standby worker must
			// advance node 5 across missed epochs 2 and 3 and sync to v3.
			if err := pd.ResumeNode(5); err != nil {
				t.Fatalf("ResumeNode(5): %v", err)
			}
			waitNodeKey(5, "e2", "v2")
			waitNodeKey(5, "e3", "v3")

			// 2. Partition follower node 5 during another failover (primary is back on
			//    node 1 after step 1), then HealNetwork with NO subsequent writes and
			//    verify node 5 advances across the missed epoch and catches up.
			if err := drv.PartitionNode(5); err != nil {
				t.Fatalf("PartitionNode(5): %v", err)
			}
			if err := drv.KillNode(ctx, 1); err != nil {
				t.Fatalf("KillNode(1): %v", err)
			}
			putRetry("e4", "v4")
			if err := drv.RestartNode(ctx, 1); err != nil {
				t.Fatalf("RestartNode(1): %v", err)
			}
			if err := drv.HealNetwork(); err != nil {
				t.Fatalf("HealNetwork: %v", err)
			}
			waitNodeKey(5, "e4", "v4")
		})
	}
}

func TestDrivers_ConcurrentMultiPartitionSnapshotRejoin(t *testing.T) {
	for _, drvName := range []string{
		treedbcluster.DriverNameHot,
		treedbcluster.DriverNameSelfHosted,
	} {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, _ := startTestCluster(t, drvName, 3, 2, true)
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			rv := drv.(clusterbench.ReplicaVerifyDriver)

			for p := uint64(1); p <= 2; p++ {
				for i := 0; i < 12; i++ {
					if err := drv.Put(ctx, p, []byte(fmt.Sprintf("pre-%02d", i)), []byte(fmt.Sprintf("p%d-pre-%02d", p, i))); err != nil {
						t.Fatalf("Put p%d pre-%02d: %v", p, i, err)
					}
				}
			}

			// Kill node 3 so both partitions need to revive Safekeeper members
			// during concurrent TriggerSnapshotAndRejoin calls.
			if err := drv.KillNode(ctx, 3); err != nil {
				t.Fatalf("KillNode(3): %v", err)
			}
			for p := uint64(1); p <= 2; p++ {
				for i := 0; i < 16; i++ {
					if err := drv.Put(ctx, p, []byte(fmt.Sprintf("burst-%02d", i)), []byte(fmt.Sprintf("p%d-burst-%02d", p, i))); err != nil {
						t.Fatalf("Put p%d burst-%02d: %v", p, i, err)
					}
				}
			}

			var wg sync.WaitGroup
			errs := make([]error, 2)
			results := make([]clusterbench.SnapshotRejoinResult, 2)
			for idx, p := range []uint64{1, 2} {
				wg.Add(1)
				go func(i int, part uint64) {
					defer wg.Done()
					results[i], errs[i] = drv.TriggerSnapshotAndRejoin(ctx, part, 3)
				}(idx, p)
			}
			wg.Wait()

			for idx, p := range []uint64{1, 2} {
				if errs[idx] != nil {
					t.Fatalf("concurrent TriggerSnapshotAndRejoin(p%d, node=3): %v", p, errs[idx])
				}
				if results[idx].SnapshotBytes <= 0 {
					t.Fatalf("concurrent TriggerSnapshotAndRejoin(p%d) expected SnapshotBytes > 0, got %+v", p, results[idx])
				}
			}

			for p := uint64(1); p <= 2; p++ {
				for i := 0; i < 16; i++ {
					k := fmt.Sprintf("burst-%02d", i)
					want := fmt.Sprintf("p%d-burst-%02d", p, i)
					got, found, err := rv.GetFromNode(ctx, 3, p, []byte(k))
					if err != nil || !found || string(got) != want {
						t.Fatalf("GetFromNode(node=3, p%d, %q) = (%q,%v,%v), want (%q,true,nil)", p, k, got, found, err, want)
					}
				}
			}
		})
	}
}

func TestDrivers_ConcurrentCloseWithReadsAndFaults(t *testing.T) {
	for _, drvName := range []string{
		treedbcluster.DriverNameHot,
		treedbcluster.DriverNameSelfHosted,
	} {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, _ := startTestCluster(t, drvName, 3, 1, false)
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			if err := drv.Put(ctx, 1, []byte("k"), []byte("v")); err != nil {
				t.Fatalf("Put: %v", err)
			}

			rv := drv.(clusterbench.ReplicaVerifyDriver)
			pd := drv.(clusterbench.PauseableDriver)
			lm := drv.(clusterbench.LinkMatrixDriver)

			stopCh := make(chan struct{})
			var wg sync.WaitGroup

			// Concurrent GetFromNode readers across all nodes.
			for nodeID := 1; nodeID <= 3; nodeID++ {
				nodeID := nodeID
				wg.Add(1)
				go func() {
					defer wg.Done()
					for {
						select {
						case <-stopCh:
							return
						default:
							rctx, rcancel := context.WithTimeout(ctx, 200*time.Millisecond)
							_, _, _ = rv.GetFromNode(rctx, nodeID, 1, []byte("k"))
							rcancel()
						}
					}
				}()
			}

			// Concurrent fault handlers overlapping with Close().
			wg.Add(1)
			go func() {
				defer wg.Done()
				for i := 0; ; i++ {
					select {
					case <-stopCh:
						return
					default:
						switch i % 6 {
						case 0:
							_ = drv.PartitionNode(3)
						case 1:
							_ = drv.HealNetwork()
						case 2:
							_ = pd.PauseNode(3)
						case 3:
							_ = pd.ResumeNode(3)
						case 4:
							_ = lm.BlockLink(1, 3)
						case 5:
							drv.SetLinkDelay(time.Millisecond, 0)
							_, _ = drv.Telemetry(context.Background())
						}
					}
				}
			}()

			time.Sleep(40 * time.Millisecond)
			if err := drv.Close(); err != nil {
				close(stopCh)
				wg.Wait()
				t.Fatalf("Close: %v", err)
			}
			time.Sleep(25 * time.Millisecond)
			close(stopCh)
			wg.Wait()
		})
	}
}

func TestDrivers_StartAfterCloseReturnsErrClosed(t *testing.T) {
	for _, drvName := range allProductionDrivers {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			// 1. Close before Start, then attempt Start.
			drv1, err := clusterbench.NewDriver(drvName)
			if err != nil {
				t.Fatalf("NewDriver(%s): %v", drvName, err)
			}
			if err := drv1.Close(); err != nil {
				t.Fatalf("Close before Start: %v", err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if err := drv1.Start(ctx, clusterbench.ClusterConfig{
				Nodes:      3,
				Partitions: 1,
				DataDir:    t.TempDir(),
			}); !errors.Is(err, clusterbench.ErrClosed) {
				t.Fatalf("Start after pre-Start Close = %v, want ErrClosed", err)
			}

			// 2. Start -> Close -> Start must return ErrClosed.
			drv2, _ := startTestCluster(t, drvName, 3, 1, false)
			if err := drv2.Close(); err != nil {
				t.Fatalf("Close after Start: %v", err)
			}
			if err := drv2.Start(ctx, clusterbench.ClusterConfig{
				Nodes:      3,
				Partitions: 1,
				DataDir:    t.TempDir(),
			}); !errors.Is(err, clusterbench.ErrClosed) {
				t.Fatalf("Start after Start+Close = %v, want ErrClosed", err)
			}
		})
	}
}

func TestDrivers_SetS3FaultUnsupportedWithoutSimulator(t *testing.T) {
	// SelfHosted (Mode A, zero S3) must not advertise S3FaultDriver at all.
	t.Run("selfhosted-no-s3fault-interface", func(t *testing.T) {
		drv, _ := startTestCluster(t, treedbcluster.DriverNameSelfHosted, 3, 1, false)
		if _, ok := drv.(clusterbench.S3FaultDriver); ok {
			t.Fatalf("expected %s not to implement clusterbench.S3FaultDriver", treedbcluster.DriverNameSelfHosted)
		}
		drvWithURL, _ := startTestCluster(t, treedbcluster.DriverNameSelfHosted, 3, 1, true)
		if _, ok := drvWithURL.(clusterbench.S3FaultDriver); ok {
			t.Fatalf("expected %s (with ObjStoreURL) not to implement clusterbench.S3FaultDriver", treedbcluster.DriverNameSelfHosted)
		}
	})

	// Hot without an S3 simulator / ObjStoreURL rejects SetS3Fault with
	// ErrUnsupported while keeping ClearS3Fault idempotent for heal/cleanup.
	t.Run("hot-without-s3sim", func(t *testing.T) {
		drv, _ := startTestCluster(t, treedbcluster.DriverNameHot, 3, 1, false)
		s3d, ok := drv.(clusterbench.S3FaultDriver)
		if !ok {
			t.Fatalf("expected %s to implement clusterbench.S3FaultDriver", treedbcluster.DriverNameHot)
		}
		if err := s3d.SetS3Fault(clusterbench.S3FaultConfig{Error503Rate: 0.5}); !errors.Is(err, errors.ErrUnsupported) {
			t.Fatalf("hot SetS3Fault without S3Sim = %v, want ErrUnsupported", err)
		}
		if err := s3d.ClearS3Fault(); err != nil {
			t.Fatalf("hot ClearS3Fault without S3Sim = %v, want nil (idempotent heal)", err)
		}
	})

	// Cold with internal S3Sim supports SetS3Fault/ClearS3Fault cleanly.
	t.Run("cold-internal-s3sim", func(t *testing.T) {
		drv, _ := startTestCluster(t, treedbcluster.DriverNameCold, 3, 1, false)
		s3d, ok := drv.(clusterbench.S3FaultDriver)
		if !ok {
			t.Fatalf("expected %s to implement clusterbench.S3FaultDriver", treedbcluster.DriverNameCold)
		}
		if err := s3d.SetS3Fault(clusterbench.S3FaultConfig{Error503Rate: 0.25}); err != nil {
			t.Fatalf("cold SetS3Fault: %v", err)
		}
		if err := s3d.ClearS3Fault(); err != nil {
			t.Fatalf("cold ClearS3Fault: %v", err)
		}
	})
}

func TestSelfHosted_FailoverWithStandbyBehindCompactedWAL(t *testing.T) {
	drv, _ := startTestCluster(t, treedbcluster.DriverNameSelfHosted, 3, 1, false)
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()

	pd := drv.(clusterbench.PauseableDriver)
	rv := drv.(clusterbench.ReplicaVerifyDriver)

	expected := make(map[string]string)
	putRetry := func(k, v string) {
		t.Helper()
		var lastErr error
		for attempt := 0; attempt < 25; attempt++ {
			wctx, wcancel := context.WithTimeout(ctx, 3*time.Second)
			err := drv.Put(wctx, 1, []byte(k), []byte(v))
			wcancel()
			if err == nil {
				expected[k] = v
				return
			}
			lastErr = err
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("Put(%q) failed after retries: %v", k, lastErr)
	}

	// 1. Seed pre-compaction keys across all 3 nodes.
	for i := 0; i < 12; i++ {
		putRetry(fmt.Sprintf("pre-%02d", i), fmt.Sprintf("pre-v-%02d", i))
	}

	// 2. Pause follower node 2 so its open RoleFollower host stays strictly behind
	//    the upcoming P2P snapshot + Safekeeper WAL compaction boundary.
	if err := pd.PauseNode(2); err != nil {
		t.Fatalf("PauseNode(2): %v", err)
	}
	for i := 0; i < 24; i++ {
		putRetry(fmt.Sprintf("burst-%02d", i), fmt.Sprintf("burst-v-%02d", i))
	}

	// 3. Export P2P snapshot and compact Safekeeper WAL below the snapshot index.
	//    Node 2's open standby is now behind the compacted WAL floor.
	snapRes, err := drv.TriggerSnapshotAndRejoin(ctx, 1, 3)
	if err != nil {
		t.Fatalf("TriggerSnapshotAndRejoin: %v", err)
	}
	if snapRes.SnapshotBytes <= 0 {
		t.Fatalf("expected SnapshotBytes > 0, got %+v", snapRes)
	}

	// 4. Immediately crash primary node 1 to force failover while node 2's standby
	//    was behind compacted WAL, then crash node 3 after restarting node 1 so
	//    every node (including node 2) must recover cleanly via P2P snapshot + tail.
	if err := drv.KillNode(ctx, 1); err != nil {
		t.Fatalf("KillNode(1): %v", err)
	}
	putRetry("post-1", "ok-1")
	if err := drv.RestartNode(ctx, 1); err != nil {
		t.Fatalf("RestartNode(1): %v", err)
	}
	if err := drv.KillNode(ctx, 3); err != nil {
		t.Fatalf("KillNode(3): %v", err)
	}
	putRetry("post-2", "ok-2")
	if err := drv.RestartNode(ctx, 3); err != nil {
		t.Fatalf("RestartNode(3): %v", err)
	}

	// 5. Verify 100% of pre-, burst-, and post-compaction keys via linearizable
	//    Get and direct GetFromNode on node 2 (the standby that fell behind WAL).
	for k, want := range expected {
		got, found, err := drv.Get(ctx, 1, []byte(k), clusterbench.ReadLinearizable)
		if err != nil || !found || string(got) != want {
			t.Fatalf("Linearizable Get(%q) = (%q,%v,%v), want (%q,true,nil)", k, got, found, err, want)
		}
		deadline := time.Now().Add(8 * time.Second)
		var (
			rgot   []byte
			rfound bool
			rerr   error
		)
		for time.Now().Before(deadline) {
			rgot, rfound, rerr = rv.GetFromNode(ctx, 2, 1, []byte(k))
			if rerr == nil && rfound && string(rgot) == want {
				break
			}
			time.Sleep(30 * time.Millisecond)
		}
		if rerr != nil || !rfound || string(rgot) != want {
			t.Fatalf("GetFromNode(node=2, %q) = (%q,%v,%v), want (%q,true,nil)", k, rgot, rfound, rerr, want)
		}
	}
}

func TestDrivers_Dense64PartitionsSharedDBAndGroupWAL(t *testing.T) {
	const (
		numNodes      = 3
		numPartitions = 64
	)

	drivers := []struct {
		name       string
		wantLayout string
	}{
		{name: treedbcluster.DriverNameSelfHosted, wantLayout: "shared-prefixed-treedb+groupwal"},
		{name: treedbcluster.DriverNameHot, wantLayout: "shared-prefixed-treedb+groupwal"},
		{name: treedbcluster.DriverNameCold, wantLayout: "shared-prefixed-treedb+s3cas"},
	}

	for _, tc := range drivers {
		tc := tc
		t.Run(tc.name, func(t *testing.T) {
			var objURL string
			if tc.name == treedbcluster.DriverNameCold {
				s3, err := clusterbench.NewS3Sim(clusterbench.S3SimConfig{
					PutLatency: 200 * time.Microsecond,
					GetLatency: 100 * time.Microsecond,
				})
				if err != nil {
					t.Fatalf("NewS3Sim: %v", err)
				}
				defer func() { _ = s3.Close() }()
				objURL = s3.URL()
			}

			drv, err := clusterbench.NewDriver(tc.name)
			if err != nil {
				t.Fatalf("NewDriver(%q): %v", tc.name, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
			defer cancel()

			if err := drv.Start(ctx, clusterbench.ClusterConfig{
				Nodes:        numNodes,
				Partitions:   numPartitions,
				DataDir:      t.TempDir(),
				FSync:        false,
				ObjStoreURL:  objURL,
				S3PutLatency: 200 * time.Microsecond,
				S3GetLatency: 100 * time.Microsecond,
				Extra: map[string]string{
					"initial_leader": "1",
					"batch_window":   "1ms",
				},
			}); err != nil {
				t.Fatalf("Start(%q, 64 partitions): %v", tc.name, err)
			}

			// Write distinct values for the EXACT SAME user key "shared-key" across all
			// 64 partitions concurrently to verify SharedDB key isolation under -race.
			const sharedKey = "shared-key"
			var wg sync.WaitGroup
			errCh := make(chan error, numPartitions)
			for p := uint64(1); p <= numPartitions; p++ {
				p := p
				wg.Add(1)
				go func() {
					defer wg.Done()
					val := fmt.Sprintf("part-%03d-isolated-value", p)
					if err := drv.Put(ctx, p, []byte(sharedKey), []byte(val)); err != nil {
						errCh <- fmt.Errorf("Put(p%d): %w", p, err)
					}
				}()
			}
			wg.Wait()
			close(errCh)
			for err := range errCh {
				t.Fatalf("%s: %v", tc.name, err)
			}

			// Verify 100% partition key isolation via linearizable Get AND GetFromNode.
			ld := drv.(clusterbench.LeaderAwareDriver)
			rv := drv.(clusterbench.ReplicaVerifyDriver)
			for p := uint64(1); p <= numPartitions; p++ {
				want := fmt.Sprintf("part-%03d-isolated-value", p)
				got, found, err := drv.Get(ctx, p, []byte(sharedKey), clusterbench.ReadLinearizable)
				if err != nil || !found || string(got) != want {
					t.Fatalf("%s: Linearizable Get(p%d, %q) = (%q,%v,%v), want (%q,true,nil)",
						tc.name, p, sharedKey, got, found, err, want)
				}
				// GetFromNode performs an eventual local DB read (no ReadIndex/apply
				// barrier), so under 2-vCPU -race scheduling jitter a newly elected
				// leader or follower apply loop can briefly trail the linearizable Get.
				// Poll up to a bounded deadline while re-querying LeaderNode(p).
				var (
					leaderID int
					ok       bool
					rgot     []byte
					rfound   bool
					rerr     error
				)
				applyDeadline := time.Now().Add(5 * time.Second)
				for {
					leaderID, ok = ld.LeaderNode(p)
					if ok && leaderID >= 1 && leaderID <= numNodes {
						rgot, rfound, rerr = rv.GetFromNode(ctx, leaderID, p, []byte(sharedKey))
						if rerr == nil && rfound && string(rgot) == want {
							break
						}
					}
					if ctx.Err() != nil || time.Now().After(applyDeadline) {
						if !ok || leaderID < 1 || leaderID > numNodes {
							t.Fatalf("%s: LeaderNode(p%d) = (%d,%v) (ctxErr=%v)", tc.name, p, leaderID, ok, ctx.Err())
						}
						t.Fatalf("%s: GetFromNode(node=%d, p%d, %q) = (%q,%v,%v), want (%q,true,nil) (ctxErr=%v)",
							tc.name, leaderID, p, sharedKey, rgot, rfound, rerr, want, ctx.Err())
					}
					time.Sleep(15 * time.Millisecond)
				}
			}

			// Verify O(1) FD & bounded goroutine ceilings plus accurate StorageLayout.
			tel, err := drv.Telemetry(ctx)
			if err != nil {
				t.Fatalf("%s: Telemetry: %v", tc.name, err)
			}
			t.Logf("%s (64 partitions): layout=%s open_fds=%d goroutines=%d disk_bytes=%d",
				tc.name, tel.StorageLayout, tel.OpenFDs, tel.Goroutines, tel.DiskBytes)
			if tel.StorageLayout != tc.wantLayout {
				t.Fatalf("%s: StorageLayout = %q, want %q", tc.name, tel.StorageLayout, tc.wantLayout)
			}
			if tel.OpenFDs <= 0 || tel.OpenFDs >= 250 {
				t.Fatalf("%s: OpenFDs = %d, want in (0, 250) across 64 partitions", tc.name, tel.OpenFDs)
			}
			if tel.Goroutines <= 0 || tel.Goroutines >= 400 {
				t.Fatalf("%s: Goroutines = %d, want in (0, 400) across 64 partitions", tc.name, tel.Goroutines)
			}

			// Whole-DB snapshot rejoin must fail closed with ErrUnsupported in SharedDB mode.
			if _, err := drv.TriggerSnapshotAndRejoin(ctx, 1, 3); !errors.Is(err, errors.ErrUnsupported) {
				t.Fatalf("%s: TriggerSnapshotAndRejoin in SharedDB mode = %v, want ErrUnsupported", tc.name, err)
			}

			if err := drv.Close(); err != nil {
				t.Fatalf("%s: Close: %v", tc.name, err)
			}
		})
	}
}

func TestDrivers_GroupWALFsyncCountTelemetry(t *testing.T) {
	for _, drvName := range []string{
		treedbcluster.DriverNameSelfHosted,
		treedbcluster.DriverNameHot,
	} {
		drvName := drvName
		t.Run(drvName, func(t *testing.T) {
			drv, err := clusterbench.NewDriver(drvName)
			if err != nil {
				t.Fatalf("NewDriver(%q): %v", drvName, err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
			defer cancel()

			if err := drv.Start(ctx, clusterbench.ClusterConfig{
				Nodes:      3,
				Partitions: 2,
				DataDir:    t.TempDir(),
				FSync:      true,
				Extra:      map[string]string{"initial_leader": "1"},
			}); err != nil {
				t.Fatalf("Start: %v", err)
			}
			defer func() { _ = drv.Close() }()

			for i := 0; i < 4; i++ {
				if err := drv.Put(ctx, uint64(i%2+1), []byte(fmt.Sprintf("k-%d", i)), []byte("v")); err != nil {
					t.Fatalf("Put %d: %v", i, err)
				}
			}

			tel, err := drv.Telemetry(ctx)
			if err != nil {
				t.Fatalf("Telemetry: %v", err)
			}
			if tel.FSyncCount <= 0 {
				t.Fatalf("%s: expected FSyncCount > 0 with FSync=true, got %d", drvName, tel.FSyncCount)
			}
			if tel.StorageLayout != "dedicated-per-partition-treedb+groupwal" {
				t.Fatalf("%s: StorageLayout = %q, want dedicated-per-partition-treedb+groupwal", drvName, tel.StorageLayout)
			}
		})
	}
}
