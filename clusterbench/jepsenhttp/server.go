package jepsenhttp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/tree-db/treedb-bench/clusterbench"
)

const (
	defaultMaxBodyBytes    int64         = 4 << 20 // 4 MiB
	defaultRequestTimeout  time.Duration = 10 * time.Second
	defaultSnapshotTimeout time.Duration = 60 * time.Second
	maxRequestTimeoutMS                  = 120000
	maxNemesisDurationMS                 = 120000
	maxHealthLeaderProbes                = 64
)

// Config configures a jepsenhttp.Server wrapping a started ClusterDriver.
type Config struct {
	Driver          clusterbench.ClusterDriver
	DriverName      string
	S3Sim           *clusterbench.S3Sim
	Nodes           int
	Partitions      int
	MaxBodyBytes    int64
	DefaultTimeout  time.Duration
	SnapshotTimeout time.Duration
	Seed            int64
}

// Server exposes a ClusterDriver over HTTP/JSON for external Jepsen clients
// and nemesis controllers.
type Server struct {
	drv             clusterbench.ClusterDriver
	driverName      string
	s3sim           *clusterbench.S3Sim
	nodes           int
	partitions      int
	maxBodyBytes    int64
	defaultTimeout  time.Duration
	snapshotTimeout time.Duration

	mux *http.ServeMux

	srvMu   sync.Mutex
	closed  bool
	httpSrv *http.Server

	// nemesisOpMu serializes driver nemesis mutations with their corresponding
	// killedNodes/pausedNodes/s3FaultActive state transitions and monotonic
	// per-domain generation tokens. Always acquire nemesisOpMu before nemMu
	// to avoid deadlocks; release nemesisOpMu while sleeping during timed
	// (duration_ms > 0) fault windows.
	nemesisOpMu sync.Mutex
	partGen     uint64
	s3Gen       uint64
	killGen     map[int]uint64
	pauseGen    map[int]uint64

	nemMu         sync.Mutex
	rng           *rand.Rand
	killedNodes   map[int]bool
	pausedNodes   map[int]bool
	s3FaultActive bool
	s3FaultStart  clusterbench.S3SimStats
	s3FaultCfg    clusterbench.S3FaultConfig
}

// NewServer constructs a Server wrapping cfg.Driver. The caller retains
// ownership of cfg.Driver and cfg.S3Sim lifecycles.
func NewServer(cfg Config) (*Server, error) {
	if cfg.Driver == nil {
		return nil, errors.New("jepsenhttp: Driver must not be nil")
	}
	nodes := cfg.Nodes
	if nodes <= 0 {
		nodes = 3
	}
	parts := cfg.Partitions
	if parts <= 0 {
		parts = 1
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = defaultMaxBodyBytes
	}
	defTimeout := cfg.DefaultTimeout
	if defTimeout <= 0 {
		defTimeout = defaultRequestTimeout
	}
	snapTimeout := cfg.SnapshotTimeout
	if snapTimeout <= 0 {
		snapTimeout = defaultSnapshotTimeout
	}
	drvName := strings.TrimSpace(cfg.DriverName)
	if drvName == "" {
		drvName = cfg.Driver.Name()
	}
	seed := cfg.Seed
	if seed == 0 {
		seed = 1
	}

	s := &Server{
		drv:             cfg.Driver,
		driverName:      drvName,
		s3sim:           cfg.S3Sim,
		nodes:           nodes,
		partitions:      parts,
		maxBodyBytes:    maxBody,
		defaultTimeout:  defTimeout,
		snapshotTimeout: snapTimeout,
		rng:             rand.New(rand.NewSource(seed)),
		killGen:         make(map[int]uint64),
		pauseGen:        make(map[int]uint64),
		killedNodes:     make(map[int]bool),
		pausedNodes:     make(map[int]bool),
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/v1/health", s.handleHealth)
	mux.HandleFunc("/v1/kv/read", s.handleRead)
	mux.HandleFunc("/v1/kv/write", s.handleWrite)
	mux.HandleFunc("/v1/kv/delete", s.handleDelete)
	mux.HandleFunc("/v1/kv/cas", s.handleCAS)
	mux.HandleFunc("/v1/txn/append", s.handleTxnAppend)
	mux.HandleFunc("/v1/admin/nemesis", s.handleNemesis)
	mux.HandleFunc("/v1/admin/snapshot", s.handleSnapshot)
	s.mux = mux
	s.httpSrv = &http.Server{
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	return s, nil
}

// Handler returns the http.Handler implementing all /v1/* endpoints.
func (s *Server) Handler() http.Handler {
	return s.mux
}

// Capabilities reports the optional interfaces supported by the wrapped driver.
func (s *Server) Capabilities() Capabilities {
	_, hasCAS := s.drv.(clusterbench.CASDriver)
	_, hasTxn := s.drv.(clusterbench.AppendTxnDriver)
	_, hasLM := s.drv.(clusterbench.LinkMatrixDriver)
	_, hasPause := s.drv.(clusterbench.PauseableDriver)
	_, hasS3Drv := s.drv.(clusterbench.S3FaultDriver)
	_, hasLeader := s.drv.(clusterbench.LeaderAwareDriver)
	hasS3Fault := hasS3Drv || s.s3sim != nil
	s3Foreground := false
	if hasS3Fault {
		if strings.EqualFold(s.driverName, "s3cas") {
			s3Foreground = true
		} else if fg, ok := s.drv.(interface{ ForegroundObjectStore() bool }); ok && fg.ForegroundObjectStore() {
			s3Foreground = true
		}
	}
	return Capabilities{
		CAS:               hasCAS,
		AppendTxn:         hasTxn,
		LinkMatrix:        hasLM,
		PauseNode:         hasPause,
		S3Fault:           hasS3Fault,
		S3FaultForeground: s3Foreground,
		LeaderAware:       hasLeader,
	}
}

// Serve serves HTTP requests on ln until Shutdown is called. If Shutdown has
// already been invoked before Serve starts, Serve closes ln and returns nil
// immediately without blocking.
func (s *Server) Serve(ln net.Listener) error {
	s.srvMu.Lock()
	if s.closed {
		s.srvMu.Unlock()
		_ = ln.Close()
		return nil
	}
	hs := s.httpSrv
	s.srvMu.Unlock()

	err := hs.Serve(ln)
	if errors.Is(err, http.ErrServerClosed) {
		return nil
	}
	return err
}

// ListenAndServe binds addr and serves HTTP requests until Shutdown is called.
func (s *Server) ListenAndServe(addr string) error {
	s.srvMu.Lock()
	closed := s.closed
	s.srvMu.Unlock()
	if closed {
		return nil
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return err
	}
	return s.Serve(ln)
}

// Shutdown gracefully drains active HTTP requests using ctx and prevents any
// subsequent Serve call from blocking.
func (s *Server) Shutdown(ctx context.Context) error {
	s.srvMu.Lock()
	s.closed = true
	hs := s.httpSrv
	s.srvMu.Unlock()
	if hs == nil {
		return nil
	}
	return hs.Shutdown(ctx)
}

// -----------------------------------------------------------------------------
// HTTP Handlers
// -----------------------------------------------------------------------------

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "GET required", false)
		return
	}
	ctx, cancel := context.WithTimeout(r.Context(), s.defaultTimeout)
	defer cancel()

	tel, err := s.drv.Telemetry(ctx)
	if err != nil {
		s.writeDriverError(w, err, false)
		return
	}

	var leaders map[string]int
	if ld, ok := s.drv.(clusterbench.LeaderAwareDriver); ok {
		limit := s.partitions
		if limit > maxHealthLeaderProbes {
			limit = maxHealthLeaderProbes
		}
		leaders = make(map[string]int, limit)
		for p := uint64(1); p <= uint64(limit); p++ {
			if id, found := ld.LeaderNode(p); found && id > 0 {
				leaders[strconv.FormatUint(p, 10)] = id
			}
		}
	}

	writeJSON(w, http.StatusOK, HealthResponse{
		OK:           true,
		Driver:       s.driverName,
		Nodes:        s.nodes,
		Partitions:   s.partitions,
		Capabilities: s.Capabilities(),
		Leaders:      leaders,
		Telemetry:    tel,
	})
}

func (s *Server) handleRead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req ReadRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	cons, err := parseConsistency(req.Consistency)
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid_consistency", err.Error(), false)
		return
	}
	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, s.defaultTimeout)
	if !ok {
		return
	}
	defer cancel()

	val, found, err := s.drv.Get(ctx, req.Partition, []byte(req.Key), cons)
	if err != nil {
		s.writeDriverError(w, err, false)
		return
	}
	resp := ReadResponse{Found: found}
	if found {
		resp.Value = string(val)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleWrite(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req WriteRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, s.defaultTimeout)
	if !ok {
		return
	}
	defer cancel()

	if err := s.drv.Put(ctx, req.Partition, []byte(req.Key), []byte(req.Value)); err != nil {
		s.writeDriverError(w, err, true)
		return
	}
	writeJSON(w, http.StatusOK, WriteResponse{OK: true})
}

func (s *Server) handleDelete(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req DeleteRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, s.defaultTimeout)
	if !ok {
		return
	}
	defer cancel()

	if err := s.drv.Delete(ctx, req.Partition, []byte(req.Key)); err != nil {
		s.writeDriverError(w, err, true)
		return
	}
	writeJSON(w, http.StatusOK, WriteResponse{OK: true})
}

func (s *Server) handleCAS(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	casDrv, ok := s.drv.(clusterbench.CASDriver)
	if !ok {
		writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement atomic CASDriver", s.driverName), false)
		return
	}

	var req CASRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}
	if req.Key == "" {
		writeError(w, http.StatusBadRequest, "invalid_key", "key must be non-empty", false)
		return
	}
	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, s.defaultTimeout)
	if !ok {
		return
	}
	defer cancel()

	var expVal []byte
	if req.ExpectedExists {
		expVal = []byte(req.ExpectedValue)
	}
	swapped, actualVal, actualExists, err := casDrv.CAS(
		ctx,
		req.Partition,
		[]byte(req.Key),
		req.ExpectedExists,
		expVal,
		[]byte(req.NewValue),
	)
	if err != nil {
		s.writeDriverError(w, err, true)
		return
	}
	resp := CASResponse{
		Swapped:      swapped,
		ActualExists: actualExists,
	}
	if actualExists {
		resp.ActualValue = string(actualVal)
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) handleTxnAppend(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	txnDrv, ok := s.drv.(clusterbench.AppendTxnDriver)
	if !ok {
		writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement atomic AppendTxnDriver", s.driverName), false)
		return
	}

	var req TxnAppendRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}
	if len(req.Ops) == 0 {
		writeError(w, http.StatusBadRequest, "invalid_ops", "ops must contain at least one micro-operation", false)
		return
	}

	cbOps := make([]clusterbench.TxnAppendOp, len(req.Ops))
	for i, op := range req.Ops {
		if op.Key == "" || !utf8.ValidString(op.Key) {
			writeError(w, http.StatusBadRequest, "invalid_ops", fmt.Sprintf("op[%d]: key must be non-empty valid UTF-8", i), false)
			return
		}
		switch strings.ToLower(strings.TrimSpace(op.Type)) {
		case "r", "read":
			cbOps[i] = clusterbench.TxnAppendOp{
				Kind: clusterbench.TxnOpRead,
				Key:  op.Key,
			}
		case "append":
			if op.Value == nil {
				writeError(w, http.StatusBadRequest, "invalid_ops", fmt.Sprintf("op[%d]: append requires integer value", i), false)
				return
			}
			cbOps[i] = clusterbench.TxnAppendOp{
				Kind:  clusterbench.TxnOpAppend,
				Key:   op.Key,
				Value: *op.Value,
			}
		default:
			writeError(w, http.StatusBadRequest, "invalid_ops", fmt.Sprintf("op[%d]: unsupported type %q (expected \"r\" or \"append\")", i, op.Type), false)
			return
		}
	}

	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, s.defaultTimeout)
	if !ok {
		return
	}
	defer cancel()

	resOps, err := txnDrv.TxnAppend(ctx, req.Partition, cbOps)
	if err != nil {
		s.writeDriverError(w, err, true)
		return
	}

	out := make([]TxnAppendOpResponse, len(resOps))
	for i, op := range resOps {
		switch op.Kind {
		case clusterbench.TxnOpRead:
			vals := op.Result
			if vals == nil {
				vals = []int64{}
			}
			out[i] = TxnAppendOpResponse{
				Type:   "r",
				Key:    op.Key,
				Result: &vals,
			}
		case clusterbench.TxnOpAppend:
			v := op.Value
			out[i] = TxnAppendOpResponse{
				Type:  "append",
				Key:   op.Key,
				Value: &v,
			}
		default:
			writeError(w, http.StatusInternalServerError, "internal_error", fmt.Sprintf("unexpected TxnAppendOpKind %d from driver", op.Kind), true)
			return
		}
	}
	writeJSON(w, http.StatusOK, TxnAppendResponse{Ops: out})
}

func (s *Server) handleNemesis(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req NemesisRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if req.DurationMS < 0 || req.DurationMS > maxNemesisDurationMS {
		writeError(w, http.StatusBadRequest, "invalid_duration", fmt.Sprintf("duration_ms %d out of range [0..%d]", req.DurationMS, maxNemesisDurationMS), false)
		return
	}
	if req.Node < 0 || req.Node > s.nodes {
		writeError(w, http.StatusBadRequest, "invalid_node", fmt.Sprintf("node %d out of range [1..%d]", req.Node, s.nodes), false)
		return
	}
	if req.Partition != 0 && !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}

	action := strings.ToLower(strings.TrimSpace(req.Action))
	if action == "" {
		writeError(w, http.StatusBadRequest, "invalid_action", "action must be non-empty", false)
		return
	}

	fallbackTimeout := s.defaultTimeout
	if req.DurationMS > 0 {
		fallbackTimeout += time.Duration(req.DurationMS) * time.Millisecond
	}
	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, fallbackTimeout)
	if !ok {
		return
	}
	defer cancel()

	dur := time.Duration(req.DurationMS) * time.Millisecond

	switch action {
	case "partition-one":
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		target := req.Node
		if target == 0 {
			target, _ = s.pickLeaderOrRandom(ctx, req.Partition, req.Seed, false)
		}
		err := s.drv.PartitionNode(target)
		var myGen uint64
		if err == nil {
			s.partGen++
			myGen = s.partGen
		}
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		healed := false
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			s.nemesisOpMu.Lock()
			var healErr error
			if s.partGen == myGen {
				healErr = s.drv.HealNetwork()
				if healErr == nil {
					s.partGen++
					healed = true
				}
			}
			s.nemesisOpMu.Unlock()
			if healErr != nil {
				s.writeDriverError(w, fmt.Errorf("partition-one heal: %w", healErr), false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    []int{target},
			Detail:         fmt.Sprintf("node=%d", target),
			Healed:         healed,
		})

	case "partition-halves":
		lm, ok := s.drv.(clusterbench.LinkMatrixDriver)
		if !ok {
			writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement LinkMatrixDriver for partition-halves", s.driverName), false)
			return
		}
		if s.nodes < 2 {
			writeError(w, http.StatusBadRequest, "invalid_cluster_size", "partition-halves requires at least 2 nodes", false)
			return
		}
		perm := s.randomPerm(s.nodes, req.Seed)
		mid := s.nodes / 2
		left := make([]int, 0, mid)
		right := make([]int, 0, s.nodes-mid)
		for i, p := range perm {
			if i < mid {
				left = append(left, p+1)
			} else {
				right = append(right, p+1)
			}
		}
		sort.Ints(left)
		sort.Ints(right)
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		err := lm.SetPartitionGroups([][]int{left, right})
		var myGen uint64
		if err == nil {
			s.partGen++
			myGen = s.partGen
		}
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		healed := false
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			s.nemesisOpMu.Lock()
			var healErr error
			if s.partGen == myGen {
				healErr = s.drv.HealNetwork()
				if healErr == nil {
					s.partGen++
					healed = true
				}
			}
			s.nemesisOpMu.Unlock()
			if healErr != nil {
				s.writeDriverError(w, fmt.Errorf("partition-halves heal: %w", healErr), false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    append(append([]int(nil), left...), right...),
			Detail:         fmt.Sprintf("left=%v right=%v", left, right),
			Healed:         healed,
		})

	case "partition-majorities-ring":
		lm, ok := s.drv.(clusterbench.LinkMatrixDriver)
		if !ok {
			writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement LinkMatrixDriver for partition-majorities-ring", s.driverName), false)
			return
		}
		if s.nodes < 3 {
			writeError(w, http.StatusBadRequest, "invalid_cluster_size", "partition-majorities-ring requires at least 3 nodes", false)
			return
		}
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		err := lm.SetMajoritiesRing()
		var myGen uint64
		if err == nil {
			s.partGen++
			myGen = s.partGen
		}
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		healed := false
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			s.nemesisOpMu.Lock()
			var healErr error
			if s.partGen == myGen {
				healErr = s.drv.HealNetwork()
				if healErr == nil {
					s.partGen++
					healed = true
				}
			}
			s.nemesisOpMu.Unlock()
			if healErr != nil {
				s.writeDriverError(w, fmt.Errorf("partition-majorities-ring heal: %w", healErr), false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		allNodes := make([]int, s.nodes)
		for i := range allNodes {
			allNodes[i] = i + 1
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    allNodes,
			Detail:         fmt.Sprintf("nodes=%d", s.nodes),
			Healed:         healed,
		})

	case "kill-leader":
		if _, ok := s.drv.(clusterbench.LeaderAwareDriver); !ok {
			writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement LeaderAwareDriver for kill-leader", s.driverName), false)
			return
		}
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		target, foundLeader := s.pickLeaderOrRandom(ctx, req.Partition, req.Seed, true)
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		executed := action
		detail := fmt.Sprintf("node=%d", target)
		if !foundLeader {
			executed = string(clusterbench.NemesisKillNodeFallback)
			detail = fmt.Sprintf("node=%d (no active leader detected)", target)
		}
		err := s.drv.KillNode(ctx, target)
		var myGen uint64
		if err == nil {
			s.markKilled(target, true)
			s.killGen[target]++
			myGen = s.killGen[target]
		}
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		healed := false
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
			s.nemesisOpMu.Lock()
			var rerr error
			if s.killGen[target] == myGen {
				rerr = s.drv.RestartNode(rctx, target)
				if rerr == nil {
					s.markKilled(target, false)
					s.killGen[target]++
					healed = true
				}
			}
			s.nemesisOpMu.Unlock()
			rcancel()
			if rerr != nil {
				s.writeDriverError(w, fmt.Errorf("kill-leader restart node %d: %w", target, rerr), false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: executed,
			TargetNodes:    []int{target},
			Detail:         detail,
			Healed:         healed,
		})

	case "kill-node":
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		target := req.Node
		if target == 0 {
			target = 1 + s.randomIntn(s.nodes, req.Seed)
		}
		err := s.drv.KillNode(ctx, target)
		var myGen uint64
		if err == nil {
			s.markKilled(target, true)
			s.killGen[target]++
			myGen = s.killGen[target]
		}
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		healed := false
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			rctx, rcancel := context.WithTimeout(context.Background(), 10*time.Second)
			s.nemesisOpMu.Lock()
			var rerr error
			if s.killGen[target] == myGen {
				rerr = s.drv.RestartNode(rctx, target)
				if rerr == nil {
					s.markKilled(target, false)
					s.killGen[target]++
					healed = true
				}
			}
			s.nemesisOpMu.Unlock()
			rcancel()
			if rerr != nil {
				s.writeDriverError(w, fmt.Errorf("kill-node restart node %d: %w", target, rerr), false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    []int{target},
			Detail:         fmt.Sprintf("node=%d", target),
			Healed:         healed,
		})

	case "restart-node":
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		var targets []int
		if req.Node > 0 {
			targets = []int{req.Node}
		} else {
			targets = s.snapshotKilled()
		}
		var restartErr error
		for _, id := range targets {
			if err := s.drv.RestartNode(ctx, id); err != nil {
				restartErr = fmt.Errorf("restart node %d: %w", id, err)
				break
			}
			s.markKilled(id, false)
			s.killGen[id]++
		}
		s.nemesisOpMu.Unlock()
		if restartErr != nil {
			s.writeDriverError(w, restartErr, false)
			return
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    targets,
			Detail:         fmt.Sprintf("restarted=%v", targets),
			Healed:         len(targets) > 0,
		})

	case "pause-node":
		pd, ok := s.drv.(clusterbench.PauseableDriver)
		if !ok {
			writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement PauseableDriver", s.driverName), false)
			return
		}
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		target := req.Node
		if target == 0 {
			target, _ = s.pickLeaderOrRandom(ctx, req.Partition, req.Seed, false)
		}
		err := pd.PauseNode(target)
		var myGen uint64
		if err == nil {
			s.markPaused(target, true)
			s.pauseGen[target]++
			myGen = s.pauseGen[target]
		}
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		healed := false
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			s.nemesisOpMu.Lock()
			var rerr error
			if s.pauseGen[target] == myGen {
				rerr = pd.ResumeNode(target)
				if rerr == nil {
					s.markPaused(target, false)
					s.pauseGen[target]++
					healed = true
				}
			}
			s.nemesisOpMu.Unlock()
			if rerr != nil {
				s.writeDriverError(w, fmt.Errorf("pause-node resume node %d: %w", target, rerr), false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    []int{target},
			Detail:         fmt.Sprintf("node=%d", target),
			Healed:         healed,
		})

	case "resume-node":
		pd, ok := s.drv.(clusterbench.PauseableDriver)
		if !ok {
			writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q does not implement PauseableDriver", s.driverName), false)
			return
		}
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		var targets []int
		if req.Node > 0 {
			targets = []int{req.Node}
		} else {
			targets = s.snapshotPaused()
		}
		var resumeErr error
		for _, id := range targets {
			if err := pd.ResumeNode(id); err != nil {
				resumeErr = fmt.Errorf("resume node %d: %w", id, err)
				break
			}
			s.markPaused(id, false)
			s.pauseGen[id]++
		}
		s.nemesisOpMu.Unlock()
		if resumeErr != nil {
			s.writeDriverError(w, resumeErr, false)
			return
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			TargetNodes:    targets,
			Detail:         fmt.Sprintf("resumed=%v", targets),
			Healed:         len(targets) > 0,
		})

	case "s3-fault":
		s3d, hasS3Drv := s.drv.(clusterbench.S3FaultDriver)
		if s.s3sim == nil && !hasS3Drv {
			writeError(w, http.StatusNotImplemented, "not_implemented", fmt.Sprintf("driver %q has neither S3Sim nor S3FaultDriver for s3-fault", s.driverName), false)
			return
		}
		fcfg := clusterbench.S3FaultConfig{
			ExtraPutLatency: 15 * time.Millisecond,
			ExtraGetLatency: 10 * time.Millisecond,
			Error503Rate:    0.35,
			Seed:            req.Seed,
		}
		if req.S3Fault != nil {
			if req.S3Fault.ExtraPutLatencyMS < 0 || req.S3Fault.ExtraGetLatencyMS < 0 ||
				req.S3Fault.Error503Rate < 0 || req.S3Fault.Error503Rate > 1 ||
				req.S3Fault.Error412Rate < 0 || req.S3Fault.Error412Rate > 1 {
				writeError(w, http.StatusBadRequest, "invalid_s3_fault", "s3_fault rates must be in [0,1] and latencies >= 0", false)
				return
			}
			fcfg.ExtraPutLatency = time.Duration(req.S3Fault.ExtraPutLatencyMS) * time.Millisecond
			fcfg.ExtraGetLatency = time.Duration(req.S3Fault.ExtraGetLatencyMS) * time.Millisecond
			fcfg.Error503Rate = req.S3Fault.Error503Rate
			fcfg.Error412Rate = req.S3Fault.Error412Rate
			fcfg.FailAll503 = req.S3Fault.FailAll503
		}
		var startStats clusterbench.S3SimStats
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		if s.s3sim != nil {
			startStats = s.s3sim.Stats()
			s.s3sim.SetFaultInjection(fcfg)
		}
		var s3SetErr error
		if hasS3Drv {
			if err := s3d.SetS3Fault(fcfg); err != nil {
				if s.s3sim != nil {
					s.s3sim.ClearFaults()
				}
				s3SetErr = err
			}
		}
		var myGen uint64
		if s3SetErr == nil {
			s.s3Gen++
			myGen = s.s3Gen
			s.nemMu.Lock()
			s.s3FaultActive = true
			s.s3FaultStart = startStats
			s.s3FaultCfg = fcfg
			s.nemMu.Unlock()
		}
		s.nemesisOpMu.Unlock()
		if s3SetErr != nil {
			s.writeDriverError(w, s3SetErr, false)
			return
		}
		healed := false
		var s3ReqsPtr, s3InjPtr *int64
		if dur > 0 {
			sleepErr := clusterbench.SleepContext(ctx, dur)
			s.nemesisOpMu.Lock()
			var clearErr error
			if s.s3Gen == myGen {
				if s.s3sim != nil {
					s.s3sim.ClearFaults()
				}
				if hasS3Drv {
					if cerr := s3d.ClearS3Fault(); cerr != nil {
						clearErr = fmt.Errorf("s3-fault clear: %w", cerr)
					}
				}
				if clearErr == nil {
					s.s3Gen++
					s.nemMu.Lock()
					s.s3FaultActive = false
					s.nemMu.Unlock()
					healed = true
					if s.s3sim != nil {
						reqs, inj := computeS3FaultDelta(startStats, s.s3sim.Stats(), fcfg)
						s3ReqsPtr = &reqs
						s3InjPtr = &inj
					}
				}
			}
			s.nemesisOpMu.Unlock()
			if clearErr != nil {
				s.writeDriverError(w, clearErr, false)
				return
			}
			if sleepErr != nil {
				s.writeDriverError(w, sleepErr, false)
				return
			}
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:             true,
			Action:         action,
			ExecutedAction: action,
			Detail: fmt.Sprintf("503_rate=%.2f 412_rate=%.2f fail_all_503=%v extra_put=%s extra_get=%s",
				fcfg.Error503Rate, fcfg.Error412Rate, fcfg.FailAll503, fcfg.ExtraPutLatency, fcfg.ExtraGetLatency),
			Healed:                healed,
			S3RequestsDuringFault: s3ReqsPtr,
			S3FaultsInjected:      s3InjPtr,
		})

	case "heal":
		s.nemesisOpMu.Lock()
		if err := ctx.Err(); err != nil {
			s.nemesisOpMu.Unlock()
			s.writeDriverError(w, err, false)
			return
		}
		healedNodes, s3ReqsPtr, s3InjPtr, err := s.healAll(ctx)
		s.nemesisOpMu.Unlock()
		if err != nil {
			s.writeDriverError(w, err, false)
			return
		}
		detail := "network healed, S3 faults cleared, paused/killed nodes restored"
		if s3ReqsPtr != nil && s3InjPtr != nil {
			detail = fmt.Sprintf("%s (s3_requests_during_fault=%d s3_faults_injected=%d)", detail, *s3ReqsPtr, *s3InjPtr)
		}
		writeJSON(w, http.StatusOK, NemesisResponse{
			OK:                    true,
			Action:                action,
			ExecutedAction:        action,
			TargetNodes:           healedNodes,
			Detail:                detail,
			Healed:                true,
			S3RequestsDuringFault: s3ReqsPtr,
			S3FaultsInjected:      s3InjPtr,
		})

	default:
		writeError(w, http.StatusBadRequest, "invalid_action", fmt.Sprintf("unsupported nemesis action %q", req.Action), false)
	}
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST required", false)
		return
	}
	var req SnapshotRequest
	if !s.decodeJSON(w, r, &req) {
		return
	}
	if !s.validPartition(req.Partition) {
		writeError(w, http.StatusBadRequest, "invalid_partition", fmt.Sprintf("partition %d out of range [1..%d]", req.Partition, s.partitions), false)
		return
	}
	laggingNode := req.LaggingNode
	if laggingNode < 0 || laggingNode > s.nodes {
		writeError(w, http.StatusBadRequest, "invalid_node", fmt.Sprintf("lagging_node %d out of range [1..%d]", laggingNode, s.nodes), false)
		return
	}
	if laggingNode == 0 {
		laggingNode = s.pickLaggingNode(req.Partition)
	}

	ctx, cancel, ok := s.requestContext(w, r.Context(), req.TimeoutMS, s.snapshotTimeout)
	if !ok {
		return
	}
	defer cancel()

	s.nemesisOpMu.Lock()
	if err := ctx.Err(); err != nil {
		s.nemesisOpMu.Unlock()
		s.writeDriverError(w, err, false)
		return
	}
	res, err := s.drv.TriggerSnapshotAndRejoin(ctx, req.Partition, laggingNode)
	if err == nil {
		s.markKilled(laggingNode, false)
		s.killGen[laggingNode]++
		s.markPaused(laggingNode, false)
		s.pauseGen[laggingNode]++
	}
	s.nemesisOpMu.Unlock()
	if err != nil {
		s.writeDriverError(w, err, false)
		return
	}

	writeJSON(w, http.StatusOK, SnapshotResponse{
		OK:            true,
		Partition:     res.Partition,
		LaggingNodeID: res.LaggingNodeID,
		SnapshotID:    res.SnapshotID,
		SnapshotBytes: res.SnapshotBytes,
		WireBytes:     res.WireBytes,
		ReplayEntries: res.ReplayEntries,
		DurationMS:    float64(res.Duration) / float64(time.Millisecond),
	})
}

// -----------------------------------------------------------------------------
// Internal Helpers
// -----------------------------------------------------------------------------

func computeS3FaultDelta(start, end clusterbench.S3SimStats, cfg clusterbench.S3FaultConfig) (reqs, injected int64) {
	reqs = (end.PutCount - start.PutCount) +
		(end.GetCount - start.GetCount) +
		(end.RangeCount - start.RangeCount) +
		(end.ListCount - start.ListCount) +
		(end.DeleteCount - start.DeleteCount) +
		(end.Conflict412Count - start.Conflict412Count) +
		(end.Fault503Count - start.Fault503Count)
	injected = end.Fault503Count - start.Fault503Count
	if cfg.Error412Rate > 0 {
		injected += end.Conflict412Count - start.Conflict412Count
	}
	return reqs, injected
}

func (s *Server) healAll(ctx context.Context) ([]int, *int64, *int64, error) {
	var errs []string
	if err := s.drv.HealNetwork(); err != nil {
		errs = append(errs, fmt.Sprintf("heal network: %v", err))
	} else {
		s.partGen++
	}

	s.nemMu.Lock()
	wasS3Fault := s.s3FaultActive
	s3Start := s.s3FaultStart
	s3Cfg := s.s3FaultCfg
	s.s3FaultActive = false
	s.nemMu.Unlock()

	if s.s3sim != nil {
		s.s3sim.ClearFaults()
	}
	s3ClearOK := true
	if s3d, ok := s.drv.(clusterbench.S3FaultDriver); ok {
		if err := s3d.ClearS3Fault(); err != nil {
			s3ClearOK = false
			errs = append(errs, fmt.Sprintf("clear s3 fault: %v", err))
		}
	}
	if s3ClearOK {
		s.s3Gen++
	}

	var s3ReqsPtr, s3InjPtr *int64
	if wasS3Fault && s.s3sim != nil {
		reqs, inj := computeS3FaultDelta(s3Start, s.s3sim.Stats(), s3Cfg)
		s3ReqsPtr = &reqs
		s3InjPtr = &inj
	}

	restoredSet := make(map[int]struct{})
	paused := s.snapshotPaused()
	if pd, ok := s.drv.(clusterbench.PauseableDriver); ok {
		for _, id := range paused {
			if err := pd.ResumeNode(id); err != nil {
				errs = append(errs, fmt.Sprintf("resume node %d: %v", id, err))
			} else {
				s.markPaused(id, false)
				s.pauseGen[id]++
				restoredSet[id] = struct{}{}
			}
		}
	} else {
		for _, id := range paused {
			s.markPaused(id, false)
			s.pauseGen[id]++
		}
	}

	killed := s.snapshotKilled()
	for _, id := range killed {
		if err := s.drv.RestartNode(ctx, id); err != nil {
			errs = append(errs, fmt.Sprintf("restart node %d: %v", id, err))
		} else {
			s.markKilled(id, false)
			s.killGen[id]++
			restoredSet[id] = struct{}{}
		}
	}

	restored := make([]int, 0, len(restoredSet))
	for id := range restoredSet {
		restored = append(restored, id)
	}
	sort.Ints(restored)
	if len(errs) > 0 {
		return restored, s3ReqsPtr, s3InjPtr, errors.New(strings.Join(errs, "; "))
	}
	return restored, s3ReqsPtr, s3InjPtr, nil
}

func (s *Server) pickLeaderOrRandom(ctx context.Context, partition uint64, seed int64, retry bool) (int, bool) {
	part := partition
	if part == 0 {
		part = uint64(1 + s.randomIntn(s.partitions, seed))
	}
	if ld, ok := s.drv.(clusterbench.LeaderAwareDriver); ok {
		attempts := 1
		if retry {
			attempts = 10 // up to ~200ms to ride out brief elections
		}
		for attempt := 0; attempt < attempts; attempt++ {
			if id, found := ld.LeaderNode(part); found && id >= 1 && id <= s.nodes {
				return id, true
			}
			if partition == 0 {
				for p := uint64(1); p <= uint64(s.partitions); p++ {
					if id, found := ld.LeaderNode(p); found && id >= 1 && id <= s.nodes {
						return id, true
					}
				}
			}
			if attempt+1 < attempts {
				if err := clusterbench.SleepContext(ctx, 20*time.Millisecond); err != nil {
					break
				}
			}
		}
	}
	return 1 + s.randomIntn(s.nodes, seed), false
}

func (s *Server) pickLaggingNode(partition uint64) int {
	lagging := s.nodes
	if lagging < 1 {
		return 1
	}
	if ld, ok := s.drv.(clusterbench.LeaderAwareDriver); ok && s.nodes > 1 {
		if leaderID, found := ld.LeaderNode(partition); found && leaderID == lagging {
			if lagging > 1 {
				lagging--
			} else {
				lagging = 2
			}
		}
	}
	return lagging
}

func (s *Server) randomIntn(n int, seed int64) int {
	if n <= 1 {
		return 0
	}
	if seed != 0 {
		return rand.New(rand.NewSource(seed)).Intn(n)
	}
	s.nemMu.Lock()
	v := s.rng.Intn(n)
	s.nemMu.Unlock()
	return v
}

func (s *Server) randomPerm(n int, seed int64) []int {
	if seed != 0 {
		return rand.New(rand.NewSource(seed)).Perm(n)
	}
	s.nemMu.Lock()
	p := s.rng.Perm(n)
	s.nemMu.Unlock()
	return p
}

func (s *Server) markKilled(nodeID int, killed bool) {
	s.nemMu.Lock()
	if killed {
		s.killedNodes[nodeID] = true
	} else {
		delete(s.killedNodes, nodeID)
	}
	s.nemMu.Unlock()
}

func (s *Server) snapshotKilled() []int {
	s.nemMu.Lock()
	out := make([]int, 0, len(s.killedNodes))
	for id := range s.killedNodes {
		out = append(out, id)
	}
	s.nemMu.Unlock()
	sort.Ints(out)
	return out
}

func (s *Server) markPaused(nodeID int, paused bool) {
	s.nemMu.Lock()
	if paused {
		s.pausedNodes[nodeID] = true
	} else {
		delete(s.pausedNodes, nodeID)
	}
	s.nemMu.Unlock()
}

func (s *Server) snapshotPaused() []int {
	s.nemMu.Lock()
	out := make([]int, 0, len(s.pausedNodes))
	for id := range s.pausedNodes {
		out = append(out, id)
	}
	s.nemMu.Unlock()
	sort.Ints(out)
	return out
}

func (s *Server) validPartition(p uint64) bool {
	return p >= 1 && p <= uint64(s.partitions)
}

func (s *Server) requestContext(w http.ResponseWriter, parent context.Context, timeoutMS int, fallback time.Duration) (context.Context, context.CancelFunc, bool) {
	if timeoutMS < 0 || timeoutMS > maxRequestTimeoutMS {
		writeError(w, http.StatusBadRequest, "invalid_timeout", fmt.Sprintf("timeout_ms %d out of range [0..%d]", timeoutMS, maxRequestTimeoutMS), false)
		return nil, nil, false
	}
	d := fallback
	if timeoutMS > 0 {
		d = time.Duration(timeoutMS) * time.Millisecond
	}
	ctx, cancel := context.WithTimeout(parent, d)
	return ctx, cancel, true
}

func (s *Server) decodeJSON(w http.ResponseWriter, r *http.Request, dst any) bool {
	r.Body = http.MaxBytesReader(w, r.Body, s.maxBodyBytes)
	dec := json.NewDecoder(r.Body)
	if err := dec.Decode(dst); err != nil {
		var maxErr *http.MaxBytesError
		if errors.As(err, &maxErr) {
			writeError(w, http.StatusRequestEntityTooLarge, "body_too_large", fmt.Sprintf("request body exceeds %d bytes", s.maxBodyBytes), false)
			return false
		}
		writeError(w, http.StatusBadRequest, "invalid_json", fmt.Sprintf("invalid JSON body: %v", err), false)
		return false
	}
	var extra any
	if err := dec.Decode(&extra); err != io.EOF {
		writeError(w, http.StatusBadRequest, "invalid_json", "request body must contain a single JSON object", false)
		return false
	}
	return true
}

func (s *Server) writeDriverError(w http.ResponseWriter, err error, isMutation bool) {
	switch {
	case errors.Is(err, clusterbench.ErrInvalidPartition):
		writeError(w, http.StatusBadRequest, "invalid_partition", err.Error(), false)
	case errors.Is(err, clusterbench.ErrInvalidNode):
		writeError(w, http.StatusBadRequest, "invalid_node", err.Error(), false)
	case errors.Is(err, clusterbench.ErrPreconditionFail):
		writeError(w, http.StatusPreconditionFailed, "precondition_failed", err.Error(), false)
	case errors.Is(err, clusterbench.ErrDriverUnavailable):
		writeError(w, http.StatusNotImplemented, "driver_unavailable", err.Error(), false)
	case errors.Is(err, clusterbench.ErrAmbiguousWrite):
		writeError(w, http.StatusGatewayTimeout, "ambiguous_write", err.Error(), true)
	case errors.Is(err, context.DeadlineExceeded), errors.Is(err, context.Canceled):
		writeError(w, http.StatusGatewayTimeout, "timeout", err.Error(), isMutation)
	case errors.Is(err, clusterbench.ErrNotStarted), errors.Is(err, clusterbench.ErrClosed):
		writeError(w, http.StatusServiceUnavailable, "unavailable", err.Error(), isMutation)
	default:
		writeError(w, http.StatusServiceUnavailable, "unavailable", err.Error(), isMutation)
	}
}

func parseConsistency(raw string) (clusterbench.ReadConsistency, error) {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "", "linearizable":
		return clusterbench.ReadLinearizable, nil
	case "eventual":
		return clusterbench.ReadEventual, nil
	default:
		return 0, fmt.Errorf("unsupported consistency %q (expected \"linearizable\" or \"eventual\")", raw)
	}
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	raw, err := json.Marshal(payload)
	if err != nil {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, `{"error":"json marshal failed","code":"internal_error","ambiguous":true}`)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(raw)
}

func writeError(w http.ResponseWriter, status int, code, msg string, ambiguous bool) {
	writeJSON(w, status, ErrorResponse{
		Error:     msg,
		Code:      code,
		Ambiguous: ambiguous,
	})
}
