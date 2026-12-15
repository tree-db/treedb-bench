// Package jepsenhttp exposes a thin HTTP/JSON external-client and nemesis
// control bridge wrapping any clusterbench.ClusterDriver.
//
// The wire protocol is designed to be reused verbatim across Phase 0 in-process
// clusterbench drivers (via `treedb-cluster-bench serve-jepsen`) and Phase 1
// standalone treedb-cluster daemons so official jepsen-io/jepsen Knossos and
// Elle suites can verify both without client changes.
package jepsenhttp

import "github.com/tree-db/treedb-bench/clusterbench"

// ErrorResponse is returned on all non-2xx responses with a machine-readable
// error code and an explicit Ambiguous flag so Jepsen clients can map
// deterministic rejections to :fail and indeterminate outcomes to :info.
type ErrorResponse struct {
	Error     string `json:"error"`
	Code      string `json:"code"`
	Ambiguous bool   `json:"ambiguous"`
}

// Capabilities advertises which optional clusterbench interfaces the wrapped
// ClusterDriver (and optional S3Sim) supports.
type Capabilities struct {
	CAS               bool `json:"cas"`
	AppendTxn         bool `json:"append_txn"`
	LinkMatrix        bool `json:"link_matrix"`
	PauseNode         bool `json:"pause_node"`
	S3Fault           bool `json:"s3_fault"`
	S3FaultForeground bool `json:"s3_fault_foreground"`
	LeaderAware       bool `json:"leader_aware"`
}

// HealthResponse is returned by GET /v1/health.
type HealthResponse struct {
	OK           bool                          `json:"ok"`
	Driver       string                        `json:"driver"`
	Nodes        int                           `json:"nodes"`
	Partitions   int                           `json:"partitions"`
	Capabilities Capabilities                  `json:"capabilities"`
	Leaders      map[string]int                `json:"leaders,omitempty"`
	Telemetry    clusterbench.ClusterTelemetry `json:"telemetry"`
}

// ReadRequest is the JSON request body for POST /v1/kv/read.
type ReadRequest struct {
	Partition   uint64 `json:"partition"`
	Key         string `json:"key"`
	Consistency string `json:"consistency,omitempty"` // "linearizable" (default) or "eventual"
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
}

// ReadResponse is returned by POST /v1/kv/read on HTTP 200.
type ReadResponse struct {
	Found bool   `json:"found"`
	Value string `json:"value"`
}

// WriteRequest is the JSON request body for POST /v1/kv/write.
type WriteRequest struct {
	Partition uint64 `json:"partition"`
	Key       string `json:"key"`
	Value     string `json:"value"`
	TimeoutMS int    `json:"timeout_ms,omitempty"`
}

// WriteResponse is returned by POST /v1/kv/write and POST /v1/kv/delete on HTTP 200.
type WriteResponse struct {
	OK bool `json:"ok"`
}

// DeleteRequest is the JSON request body for POST /v1/kv/delete.
type DeleteRequest struct {
	Partition uint64 `json:"partition"`
	Key       string `json:"key"`
	TimeoutMS int    `json:"timeout_ms,omitempty"`
}

// CASRequest is the JSON request body for POST /v1/kv/cas.
type CASRequest struct {
	Partition      uint64 `json:"partition"`
	Key            string `json:"key"`
	ExpectedExists bool   `json:"expected_exists"`
	ExpectedValue  string `json:"expected_value,omitempty"`
	NewValue       string `json:"new_value"`
	TimeoutMS      int    `json:"timeout_ms,omitempty"`
}

// CASResponse is returned by POST /v1/kv/cas on HTTP 200.
type CASResponse struct {
	Swapped      bool   `json:"swapped"`
	ActualExists bool   `json:"actual_exists"`
	ActualValue  string `json:"actual_value"`
}

// TxnAppendOpRequest represents one micro-op in POST /v1/txn/append.
type TxnAppendOpRequest struct {
	Type  string `json:"type"` // "r" or "append"
	Key   string `json:"key"`
	Value *int64 `json:"value,omitempty"` // required when Type == "append"
}

// TxnAppendRequest is the JSON request body for POST /v1/txn/append.
type TxnAppendRequest struct {
	Partition uint64               `json:"partition"`
	Ops       []TxnAppendOpRequest `json:"ops"`
	TimeoutMS int                  `json:"timeout_ms,omitempty"`
}

// TxnAppendOpResponse represents one executed micro-op returned by POST /v1/txn/append.
type TxnAppendOpResponse struct {
	Type   string   `json:"type"`
	Key    string   `json:"key"`
	Value  *int64   `json:"value,omitempty"`
	Result *[]int64 `json:"result,omitempty"`
}

// TxnAppendResponse is returned by POST /v1/txn/append on HTTP 200.
type TxnAppendResponse struct {
	Ops []TxnAppendOpResponse `json:"ops"`
}

// S3FaultRequest optionally customizes s3-fault injection parameters for
// POST /v1/admin/nemesis.
type S3FaultRequest struct {
	ExtraPutLatencyMS int     `json:"extra_put_latency_ms,omitempty"`
	ExtraGetLatencyMS int     `json:"extra_get_latency_ms,omitempty"`
	Error503Rate      float64 `json:"error_503_rate,omitempty"`
	Error412Rate      float64 `json:"error_412_rate,omitempty"`
	FailAll503        bool    `json:"fail_all_503,omitempty"`
}

// NemesisRequest is the JSON request body for POST /v1/admin/nemesis.
type NemesisRequest struct {
	Action     string          `json:"action"`
	Node       int             `json:"node,omitempty"`
	Partition  uint64          `json:"partition,omitempty"`
	DurationMS int             `json:"duration_ms,omitempty"`
	Seed       int64           `json:"seed,omitempty"`
	S3Fault    *S3FaultRequest `json:"s3_fault,omitempty"`
	TimeoutMS  int             `json:"timeout_ms,omitempty"`
}

// NemesisResponse is returned by POST /v1/admin/nemesis on HTTP 200.
type NemesisResponse struct {
	OK                    bool   `json:"ok"`
	Action                string `json:"action"`
	ExecutedAction        string `json:"executed_action"`
	TargetNodes           []int  `json:"target_nodes,omitempty"`
	Detail                string `json:"detail,omitempty"`
	Healed                bool   `json:"healed,omitempty"`
	S3RequestsDuringFault *int64 `json:"s3_requests_during_fault,omitempty"`
	S3FaultsInjected      *int64 `json:"s3_faults_injected,omitempty"`
}

// SnapshotRequest is the JSON request body for POST /v1/admin/snapshot.
type SnapshotRequest struct {
	Partition   uint64 `json:"partition"`
	LaggingNode int    `json:"lagging_node,omitempty"`
	TimeoutMS   int    `json:"timeout_ms,omitempty"`
}

// SnapshotResponse is returned by POST /v1/admin/snapshot on HTTP 200.
type SnapshotResponse struct {
	OK            bool    `json:"ok"`
	Partition     uint64  `json:"partition"`
	LaggingNodeID int     `json:"lagging_node_id"`
	SnapshotID    string  `json:"snapshot_id,omitempty"`
	SnapshotBytes int64   `json:"snapshot_bytes"`
	WireBytes     int64   `json:"wire_bytes"`
	ReplayEntries uint64  `json:"replay_entries"`
	DurationMS    float64 `json:"duration_ms"`
}
