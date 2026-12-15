package clusterbench

import (
	"fmt"
	"math"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/anishathalye/porcupine"
)

// OpKind identifies the operation type recorded in a linearizability history.
type OpKind uint8

const (
	OpPut OpKind = iota + 1
	OpGet
	OpDelete
	OpCAS
)

// String returns the human-readable operation kind.
func (k OpKind) String() string {
	switch k {
	case OpPut:
		return "Put"
	case OpGet:
		return "Get"
	case OpDelete:
		return "Delete"
	case OpCAS:
		return "CAS"
	default:
		return fmt.Sprintf("OpKind(%d)", k)
	}
}

// OpOutcome classifies the client-observed result of an operation (matching
// Jepsen's :ok, :fail, and :info semantics).
type OpOutcome uint8

const (
	// OutcomeOK (:ok) means the server explicitly acknowledged completion.
	OutcomeOK OpOutcome = iota + 1
	// OutcomeErr (:fail) means the operation definitively did NOT take effect
	// (e.g. rejected before replication or HTTP 412 precondition failed).
	OutcomeErr
	// OutcomeAmbiguous (:info) means the client lost contact or timed out while
	// the operation was in flight, so a write/delete MAY or MAY NOT have taken
	// effect at or after StartNS.
	OutcomeAmbiguous
)

// String returns the human-readable outcome name.
func (o OpOutcome) String() string {
	switch o {
	case OutcomeOK:
		return "OK"
	case OutcomeErr:
		return "Err"
	case OutcomeAmbiguous:
		return "Ambiguous"
	default:
		return fmt.Sprintf("OpOutcome(%d)", o)
	}
}

// OpRecord captures a single client invocation and response interval.
type OpRecord struct {
	ClientID      int       `json:"client_id"`
	Partition     uint64    `json:"partition"`
	Key           string    `json:"key"`
	Kind          OpKind    `json:"kind"`
	InVal         string    `json:"in_val,omitempty"`
	ExpectedFound bool      `json:"expected_found,omitempty"`
	ExpectedVal   string    `json:"expected_val,omitempty"`
	CASOK         bool      `json:"cas_ok,omitempty"`
	OutVal        string    `json:"out_val,omitempty"`
	OutFound      bool      `json:"out_found,omitempty"`
	StartNS       int64     `json:"start_ns"`
	EndNS         int64     `json:"end_ns"`
	Outcome       OpOutcome `json:"outcome"`
}

// NemesisEvent captures a fault-injection lifecycle event (:process :nemesis)
// logged into the same history timeline for Jepsen EDN export.
type NemesisEvent struct {
	TimeNS int64  `json:"time_ns"`
	Action string `json:"action"` // e.g. "partition-majorities-ring", "kill-node", "heal"
	Phase  string `json:"phase"`  // e.g. "start", "stop", or free-form keyword
	Detail string `json:"detail,omitempty"`
}

// HistoryRecorder is a concurrency-safe append-only recorder for client
// operations and nemesis lifecycle events.
type HistoryRecorder struct {
	mu      sync.Mutex
	records []OpRecord
	nemesis []NemesisEvent
}

// NewHistoryRecorder returns an empty HistoryRecorder with optional initial capacity.
func NewHistoryRecorder(capHint int) *HistoryRecorder {
	if capHint < 0 {
		capHint = 0
	}
	return &HistoryRecorder{
		records: make([]OpRecord, 0, capHint),
	}
}

// Record appends rec to the client operation history.
func (h *HistoryRecorder) Record(rec OpRecord) {
	if rec.EndNS < rec.StartNS {
		rec.EndNS = rec.StartNS
	}
	h.mu.Lock()
	h.records = append(h.records, rec)
	h.mu.Unlock()
}

// RecordNemesis appends a nemesis lifecycle event to the history timeline.
func (h *HistoryRecorder) RecordNemesis(ev NemesisEvent) {
	if ev.TimeNS == 0 {
		ev.TimeNS = time.Now().UnixNano()
	}
	h.mu.Lock()
	h.nemesis = append(h.nemesis, ev)
	h.mu.Unlock()
}

// Snapshot returns a copy of all recorded client operations.
func (h *HistoryRecorder) Snapshot() []OpRecord {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]OpRecord, len(h.records))
	copy(out, h.records)
	return out
}

// SnapshotNemesis returns a copy of all recorded nemesis events.
func (h *HistoryRecorder) SnapshotNemesis() []NemesisEvent {
	h.mu.Lock()
	defer h.mu.Unlock()
	out := make([]NemesisEvent, len(h.nemesis))
	copy(out, h.nemesis)
	return out
}

// Len returns the number of recorded client operations.
func (h *HistoryRecorder) Len() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return len(h.records)
}

// VerifyOptions controls Porcupine linearizability verification and optional
// HTML timeline visualization output.
type VerifyOptions struct {
	// Timeout bounds Porcupine's search duration (default 30s when <= 0).
	Timeout time.Duration
	// VizPath writes an interactive Porcupine HTML visualization to this path
	// when non-empty (regardless of pass/fail).
	VizPath string
	// AutoDumpVizDir is used to automatically dump a Porcupine HTML timeline
	// whenever Porcupine detects porcupine.Illegal and VizPath is empty.
	// Defaults to os.TempDir() when empty.
	AutoDumpVizDir string
	// Label is embedded in auto-dumped visualization filenames.
	Label string
}

// LinearizabilityViolation describes a concrete violation detected on a key.
type LinearizabilityViolation struct {
	Partition uint64 `json:"partition"`
	Key       string `json:"key"`
	Reason    string `json:"reason"`
}

// LinearizabilityResult summarizes Porcupine verification and committed-write
// durability checks across all keys in a history.
type LinearizabilityResult struct {
	Passed              bool                       `json:"passed"`
	PorcupineStatus     string                     `json:"porcupine_status"`
	TotalOps            int                        `json:"total_ops"`
	KeysChecked         int                        `json:"keys_checked"`
	CommittedWrites     int                        `json:"committed_writes"`
	CommittedWritesLost int                        `json:"committed_writes_lost"`
	VizPath             string                     `json:"viz_path,omitempty"`
	VizError            string                     `json:"viz_error,omitempty"`
	Violations          []LinearizabilityViolation `json:"violations,omitempty"`
}

type partitionKey struct {
	partition uint64
	key       string
}

type kvState struct {
	found bool
	val   string
}

type kvInput struct {
	partition     uint64
	key           string
	kind          OpKind
	val           string
	expectedFound bool
	expectedVal   string
	ambiguous     bool
}

type kvOutput struct {
	found bool
	val   string
	casOK bool
}

// kvPorcupineModel defines the sequential register specification partitioned
// independently by (Partition, Key) for O(ops) linearizability checking via
// github.com/anishathalye/porcupine.
func kvPorcupineModel() porcupine.Model {
	return porcupine.Model{
		Partition: func(history []porcupine.Operation) [][]porcupine.Operation {
			byKey := make(map[partitionKey][]porcupine.Operation)
			for _, op := range history {
				in := op.Input.(kvInput)
				pk := partitionKey{partition: in.partition, key: in.key}
				byKey[pk] = append(byKey[pk], op)
			}
			keys := make([]partitionKey, 0, len(byKey))
			for pk := range byKey {
				keys = append(keys, pk)
			}
			sort.Slice(keys, func(i, j int) bool {
				if keys[i].partition != keys[j].partition {
					return keys[i].partition < keys[j].partition
				}
				return keys[i].key < keys[j].key
			})
			parts := make([][]porcupine.Operation, 0, len(keys))
			for _, pk := range keys {
				parts = append(parts, byKey[pk])
			}
			return parts
		},
		Init: func() interface{} {
			return kvState{found: false, val: ""}
		},
		Step: func(state, input, output interface{}) (bool, interface{}) {
			st := state.(kvState)
			in := input.(kvInput)
			out := output.(kvOutput)
			switch in.kind {
			case OpPut:
				return true, kvState{found: true, val: in.val}
			case OpDelete:
				return true, kvState{found: false, val: ""}
			case OpGet:
				if out.found != st.found {
					return false, st
				}
				if st.found && out.val != st.val {
					return false, st
				}
				return true, st
			case OpCAS:
				matches := st.found == in.expectedFound && (!in.expectedFound || st.val == in.expectedVal)
				if in.ambiguous {
					// Indeterminate (:info) CAS: if state matches expected, it
					// may transition to newVal; if state does not match, it is
					// a legal no-op. Open-ended Return lets Porcupine place an
					// uncommitted CAS after all completed observations.
					if matches {
						return true, kvState{found: true, val: in.val}
					}
					return true, st
				}
				if out.casOK {
					if !matches {
						return false, st
					}
					if !out.found || out.val != in.val {
						return false, st
					}
					return true, kvState{found: true, val: in.val}
				}
				if matches {
					return false, st
				}
				if out.found != st.found {
					return false, st
				}
				if st.found && out.val != st.val {
					return false, st
				}
				return true, st
			default:
				return false, st
			}
		},
		Equal: func(state1, state2 interface{}) bool {
			return state1.(kvState) == state2.(kvState)
		},
		DescribeOperation: func(input, output interface{}) string {
			in := input.(kvInput)
			out := output.(kvOutput)
			suffix := ""
			if in.ambiguous {
				suffix = " [:info]"
			}
			switch in.kind {
			case OpPut:
				return fmt.Sprintf("Put(p%d/%s, %q)%s", in.partition, in.key, in.val, suffix)
			case OpDelete:
				return fmt.Sprintf("Delete(p%d/%s)%s", in.partition, in.key, suffix)
			case OpCAS:
				exp := "<missing>"
				if in.expectedFound {
					exp = fmt.Sprintf("%q", in.expectedVal)
				}
				if in.ambiguous {
					return fmt.Sprintf("CAS(p%d/%s, %s -> %q)%s", in.partition, in.key, exp, in.val, suffix)
				}
				if out.casOK {
					return fmt.Sprintf("CAS(p%d/%s, %s -> %q) -> true", in.partition, in.key, exp, in.val)
				}
				act := "<missing>"
				if out.found {
					act = fmt.Sprintf("%q", out.val)
				}
				return fmt.Sprintf("CAS(p%d/%s, %s -> %q) -> false (actual=%s)", in.partition, in.key, exp, in.val, act)
			case OpGet:
				if out.found {
					return fmt.Sprintf("Get(p%d/%s) -> %q", in.partition, in.key, out.val)
				}
				return fmt.Sprintf("Get(p%d/%s) -> <missing>", in.partition, in.key)
			default:
				return fmt.Sprintf("Op(%d)", in.kind)
			}
		},
		DescribeState: func(state interface{}) string {
			st := state.(kvState)
			if !st.found {
				return "<missing>"
			}
			return fmt.Sprintf("%q", st.val)
		},
	}
}

// VerifyLinearizability runs Porcupine linearizability verification and the
// zero-committed-write-loss check with default options.
func VerifyLinearizability(records []OpRecord) LinearizabilityResult {
	return VerifyLinearizabilityWithOptions(records, VerifyOptions{})
}

// VerifyLinearizabilityWithOptions runs github.com/anishathalye/porcupine
// (CheckOperationsVerbose, partitioned per key) plus an explicit
// zero-committed-write-loss check.
//
// Jepsen semantics:
//   - OutcomeOK (:ok) Put/Delete/Get MUST linearize within [StartNS, EndNS].
//   - OutcomeErr (:fail) operations definitively did not take effect and are
//     omitted from Porcupine state transitions (so any read observing a failed
//     value triggers porcupine.Illegal).
//   - OutcomeAmbiguous (:info) Put/Delete operations receive an open-ended
//     Return timestamp (maxEndNS + 1), allowing Porcupine to linearize them
//     once at any point >= StartNS if observed, or after all completed ops if
//     they never committed (while still catching rollbacks after observation!).
//   - OutcomeAmbiguous (:info) Get operations return no observed value and are
//     omitted.
func VerifyLinearizabilityWithOptions(records []OpRecord, opts VerifyOptions) LinearizabilityResult {
	res := LinearizabilityResult{
		Passed:          true,
		PorcupineStatus: "ok",
		TotalOps:        len(records),
	}
	if len(records) == 0 {
		return res
	}

	timeout := opts.Timeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}

	byKey := make(map[partitionKey][]OpRecord)
	maxEndNS := int64(0)
	for _, r := range records {
		if r.EndNS > maxEndNS {
			maxEndNS = r.EndNS
		}
		if r.StartNS > maxEndNS {
			maxEndNS = r.StartNS
		}
		if r.Outcome == OutcomeOK && (r.Kind == OpPut || r.Kind == OpDelete || (r.Kind == OpCAS && r.CASOK)) {
			res.CommittedWrites++
		}
		pk := partitionKey{partition: r.Partition, key: r.Key}
		byKey[pk] = append(byKey[pk], r)
	}
	openEndNS := maxEndNS + 1

	keys := make([]partitionKey, 0, len(byKey))
	for pk := range byKey {
		keys = append(keys, pk)
	}
	sort.Slice(keys, func(i, j int) bool {
		if keys[i].partition != keys[j].partition {
			return keys[i].partition < keys[j].partition
		}
		return keys[i].key < keys[j].key
	})
	res.KeysChecked = len(keys)

	// 1. Explicit committed-write-loss check for crystal-clear diagnostics.
	for _, pk := range keys {
		if lost, lostReason := checkCommittedWriteLoss(byKey[pk]); lost {
			res.Passed = false
			res.CommittedWritesLost++
			res.Violations = append(res.Violations, LinearizabilityViolation{
				Partition: pk.partition,
				Key:       pk.key,
				Reason:    lostReason,
			})
		}
	}

	// 2. Build Porcupine operation history across all keys.
	ops := buildPorcupineOps(records, openEndNS)

	if len(ops) == 0 {
		return res
	}

	model := kvPorcupineModel()
	checkRes, info := porcupine.CheckOperationsVerbose(model, ops, timeout)
	switch checkRes {
	case porcupine.Ok:
		res.PorcupineStatus = "ok"
	case porcupine.Illegal:
		res.PorcupineStatus = "illegal"
		res.Passed = false
		// Identify offending keys cleanly so Violations lists exact keys even
		// when checkCommittedWriteLoss didn't already flag them (e.g. rollback
		// after concurrent/ambiguous read).
		recordedKeys := make(map[partitionKey]struct{}, len(res.Violations))
		for _, v := range res.Violations {
			recordedKeys[partitionKey{partition: v.Partition, key: v.Key}] = struct{}{}
		}
		for _, pk := range keys {
			if _, exists := recordedKeys[pk]; exists {
				continue
			}
			keyOps := buildPorcupineOps(byKey[pk], openEndNS)
			if len(keyOps) == 0 {
				continue
			}
			kr := porcupine.CheckOperationsTimeout(model, keyOps, 5*time.Second)
			if kr == porcupine.Illegal {
				res.Violations = append(res.Violations, LinearizabilityViolation{
					Partition: pk.partition,
					Key:       pk.key,
					Reason:    "porcupine detected non-linearizable history",
				})
			}
		}
	case porcupine.Unknown:
		res.PorcupineStatus = "unknown"
		res.Passed = false
		res.Violations = append(res.Violations, LinearizabilityViolation{
			Reason: fmt.Sprintf("porcupine timed out after %s", timeout),
		})
	}

	// Emit HTML visualization if explicitly requested or auto-dump on Illegal.
	vizPath := opts.VizPath
	if vizPath == "" && checkRes == porcupine.Illegal {
		dir := opts.AutoDumpVizDir
		if dir == "" {
			dir = os.TempDir()
		}
		label := opts.Label
		if label == "" {
			label = "clusterbench"
		}
		vizPath = filepath.Join(dir, fmt.Sprintf("porcupine-illegal-%s-%d.html", label, time.Now().UnixNano()))
	}
	if vizPath != "" {
		if err := os.MkdirAll(filepath.Dir(vizPath), 0o755); err != nil {
			res.VizError = fmt.Sprintf("create viz dir for %q: %v", vizPath, err)
		} else if err := porcupine.VisualizePath(model, info, vizPath); err != nil {
			res.VizError = fmt.Sprintf("write porcupine viz %q: %v", vizPath, err)
		} else {
			res.VizPath = vizPath
		}
	}

	return res
}

func buildPorcupineOps(records []OpRecord, openEndNS int64) []porcupine.Operation {
	ops := make([]porcupine.Operation, 0, len(records))
	for _, r := range records {
		switch r.Outcome {
		case OutcomeOK:
			ops = append(ops, porcupine.Operation{
				ClientId: r.ClientID,
				Input: kvInput{
					partition:     r.Partition,
					key:           r.Key,
					kind:          r.Kind,
					val:           r.InVal,
					expectedFound: r.ExpectedFound,
					expectedVal:   r.ExpectedVal,
				},
				Call: r.StartNS,
				Output: kvOutput{
					found: r.OutFound,
					val:   r.OutVal,
					casOK: r.CASOK,
				},
				Return: r.EndNS,
			})
		case OutcomeAmbiguous:
			// Omit :info reads (no state side effect); give :info writes/deletes/CAS
			// open-ended Return timestamp (maxEndNS + 1).
			if r.Kind == OpPut || r.Kind == OpDelete || r.Kind == OpCAS {
				ops = append(ops, porcupine.Operation{
					ClientId: r.ClientID,
					Input: kvInput{
						partition:     r.Partition,
						key:           r.Key,
						kind:          r.Kind,
						val:           r.InVal,
						expectedFound: r.ExpectedFound,
						expectedVal:   r.ExpectedVal,
						ambiguous:     true,
					},
					Call:   r.StartNS,
					Output: kvOutput{},
					Return: openEndNS,
				})
			}
		case OutcomeErr:
			// :fail operations definitively did not take effect.
		}
	}
	return ops
}

// checkCommittedWriteLoss checks the strict necessary condition for zero
// committed-write loss: for any OK Get starting strictly after an OK Put
// completed, if no Delete could have linearized in between, observing not-found
// is guaranteed committed-write loss; and if no concurrent/later write could
// overwrite the latest strictly-preceding OK write, observing a different value
// is guaranteed write loss or rollback.
func checkCommittedWriteLoss(ops []OpRecord) (bool, string) {
	var okWrites []OpRecord
	var allWrites []OpRecord
	var okGets []OpRecord

	for _, op := range ops {
		switch op.Kind {
		case OpPut, OpDelete:
			if op.Outcome == OutcomeOK {
				okWrites = append(okWrites, op)
				allWrites = append(allWrites, op)
			} else if op.Outcome == OutcomeAmbiguous {
				allWrites = append(allWrites, op)
			}
		case OpCAS:
			if op.Outcome == OutcomeOK && op.CASOK {
				// A succeeded CAS acts identically to an OK Put for write-loss tracking.
				asPut := op
				asPut.Kind = OpPut
				okWrites = append(okWrites, asPut)
				allWrites = append(allWrites, asPut)
			} else if op.Outcome == OutcomeAmbiguous {
				asPut := op
				asPut.Kind = OpPut
				allWrites = append(allWrites, asPut)
			}
		case OpGet:
			if op.Outcome == OutcomeOK {
				okGets = append(okGets, op)
			}
		}
	}

	if len(okWrites) == 0 || len(okGets) == 0 {
		return false, ""
	}

	for _, g := range okGets {
		var latestPreceding *OpRecord
		hasPrecedingPut := false
		for i := range okWrites {
			w := &okWrites[i]
			if w.EndNS < g.StartNS {
				if w.Kind == OpPut {
					hasPrecedingPut = true
				}
				if latestPreceding == nil || w.StartNS > latestPreceding.StartNS ||
					(w.StartNS == latestPreceding.StartNS && w.EndNS > latestPreceding.EndNS) {
					latestPreceding = w
				}
			}
		}
		if latestPreceding == nil {
			continue
		}

		if !g.OutFound && hasPrecedingPut {
			latestPutStart := int64(math.MinInt64)
			for _, w := range okWrites {
				if w.Kind == OpPut && w.EndNS < g.StartNS && w.StartNS > latestPutStart {
					latestPutStart = w.StartNS
				}
			}
			hasPossibleDelete := false
			for _, w := range allWrites {
				if w.Kind != OpDelete {
					continue
				}
				if w.Outcome == OutcomeAmbiguous {
					if w.StartNS <= g.EndNS {
						hasPossibleDelete = true
						break
					}
				} else if w.EndNS >= latestPutStart && w.StartNS <= g.EndNS {
					hasPossibleDelete = true
					break
				}
			}
			if !hasPossibleDelete {
				return true, fmt.Sprintf("committed write lost: Get at [%d,%d] observed not-found after committed Put(val=%q) completed at %d with no intervening Delete",
					g.StartNS, g.EndNS, latestPreceding.InVal, latestPreceding.EndNS)
			}
		}

		soleLatest := true
		for i := range allWrites {
			w := &allWrites[i]
			if w.StartNS == latestPreceding.StartNS && w.EndNS == latestPreceding.EndNS &&
				w.Kind == latestPreceding.Kind && w.InVal == latestPreceding.InVal &&
				w.ClientID == latestPreceding.ClientID && w.Outcome == latestPreceding.Outcome {
				continue
			}
			if w.Outcome == OutcomeAmbiguous {
				if w.StartNS <= g.EndNS {
					soleLatest = false
					break
				}
			} else if w.EndNS >= latestPreceding.StartNS && w.StartNS <= g.EndNS {
				soleLatest = false
				break
			}
		}

		if soleLatest {
			wantFound := latestPreceding.Kind == OpPut
			wantVal := ""
			if wantFound {
				wantVal = latestPreceding.InVal
			}
			if g.OutFound != wantFound || (wantFound && g.OutVal != wantVal) {
				return true, fmt.Sprintf("committed write lost or rolled back: Get at [%d,%d] observed (found=%v, val=%q), expected (found=%v, val=%q) from committed %s at [%d,%d]",
					g.StartNS, g.EndNS, g.OutFound, g.OutVal, wantFound, wantVal, latestPreceding.Kind, latestPreceding.StartNS, latestPreceding.EndNS)
			}
		}
	}

	return false, ""
}
