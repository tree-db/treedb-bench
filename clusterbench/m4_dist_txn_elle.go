package clusterbench

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	mrand "math/rand"
	"net/http"
	"os"
	"os/exec"
	"path"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/engine/mvcc"
	"treedb.dev/objstore"
	"treedb.dev/replication"

	"github.com/tree-db/treedb-distributed/controlplane"
	"github.com/tree-db/treedb-distributed/distexec"
	"github.com/tree-db/treedb-distributed/gateway"
	"github.com/tree-db/treedb-distributed/hlc"
	"github.com/tree-db/treedb-distributed/loglet/safekeeper"
	"github.com/tree-db/treedb-distributed/node"
	"github.com/tree-db/treedb-distributed/rangedir"
	"github.com/tree-db/treedb-distributed/transport/tcp"
	"github.com/tree-db/treedb-distributed/txn"
	"github.com/tree-db/treedb-distributed/virtuallog"
)

const (
	m4Gate1MaxParallelToSingleRatio = 1.15
	m4Gate3MinSIThroughputRatio     = 1.20
	m4Gate4MaxCloneWallMS           = 1000.0
	m4Gate5MaxOLTPP99DeltaPct       = 2.0
)

// M4Config configures executing the Milestone 4 distributed OLTP, Jepsen Elle,
// SI vs SSI, zero-copy CLONE DATABASE, and stateless --role=query-only OLAP
// isolation benchmark suite (Gates M4-G1..M4-G5).
type M4Config struct {
	Cells             []string      `json:"cells,omitempty"`
	Scale             Scale         `json:"scale,omitempty"`
	Concurrency       int           `json:"concurrency,omitempty"`
	Duration          time.Duration `json:"duration,omitempty"`
	FSync             bool          `json:"fsync"`
	DataRoot          string        `json:"data_root,omitempty"`
	PprofDir          string        `json:"pprof_dir,omitempty"`
	Repeats           int           `json:"repeats,omitempty"`
	InjectedRTT       time.Duration `json:"injected_rtt,omitempty"`
	FlashSaleTxns     int           `json:"flash_sale_txns,omitempty"`
	ElleTxns          int           `json:"elle_txns,omitempty"`
	ElleEDNPath       string        `json:"elle_edn_path,omitempty"`
	CloneDatasetBytes int64         `json:"clone_dataset_bytes,omitempty"`
	CloneRanges       int           `json:"clone_ranges,omitempty"`
	S3PutLatency      time.Duration `json:"s3_put_latency,omitempty"`
	S3GetLatency      time.Duration `json:"s3_get_latency,omitempty"`
	Seed              int64         `json:"seed,omitempty"`
	// QueryOnlyWorkerBin optionally points to the treedb-cluster-bench binary
	// so M4-G5 spawns a real separate stateless --role=query-only OS process
	// (eliminating artificial in-process Go heap/GC sharing with the OLTP primary).
	QueryOnlyWorkerBin string `json:"query_only_worker_bin,omitempty"`
}

// M4FlashSaleConservation holds exact inventory and monetary balances for
// fail-closed flash-sale conservation checking.
type M4FlashSaleConservation struct {
	InitialStock        int64 `json:"initial_stock"`
	RestockedStock      int64 `json:"restocked_stock"`
	SoldCount           int64 `json:"sold_count"`
	FinalRemainingStock int64 `json:"final_remaining_stock"`
	MinSKUQty           int64 `json:"min_sku_qty"`
	MaxSKUQty           int64 `json:"max_sku_qty"`
	ItemPrice           int64 `json:"item_price"`
	InitialTotalMoney   int64 `json:"initial_total_money"`
	FinalBuyerWallets   int64 `json:"final_buyer_wallets"`
	FinalSellerRevenue  int64 `json:"final_seller_revenue"`
}

// ValidateM4FlashSaleConservation enforces strict inventory and wallet
// conservation invariants (0 double-sells, 0 negative inventory, 0 balance leaks).
func ValidateM4FlashSaleConservation(c M4FlashSaleConservation) error {
	if c.MinSKUQty < 0 {
		return fmt.Errorf("m4 flash-sale: negative SKU inventory min_qty=%d", c.MinSKUQty)
	}
	if c.MaxSKUQty > 1 {
		return fmt.Errorf("m4 flash-sale: qty=1 SKU exceeded cap max_qty=%d", c.MaxSKUQty)
	}
	expectedSold := c.InitialStock + c.RestockedStock - c.FinalRemainingStock
	if c.SoldCount != expectedSold {
		return fmt.Errorf("m4 flash-sale: inventory mismatch sold=%d expected=%d (initial=%d restocked=%d remaining=%d)",
			c.SoldCount, expectedSold, c.InitialStock, c.RestockedStock, c.FinalRemainingStock)
	}
	if c.FinalBuyerWallets+c.FinalSellerRevenue != c.InitialTotalMoney {
		return fmt.Errorf("m4 flash-sale: balance leak buyers=%d seller=%d sum=%d initial=%d",
			c.FinalBuyerWallets, c.FinalSellerRevenue, c.FinalBuyerWallets+c.FinalSellerRevenue, c.InitialTotalMoney)
	}
	expectedRevenue := c.SoldCount * c.ItemPrice
	if c.FinalSellerRevenue != expectedRevenue {
		return fmt.Errorf("m4 flash-sale: seller revenue mismatch revenue=%d expected=%d (sold=%d price=%d)",
			c.FinalSellerRevenue, expectedRevenue, c.SoldCount, c.ItemPrice)
	}
	return nil
}

// M4ElleOpKind identifies an Elle transactional operation.
type M4ElleOpKind uint8

const (
	M4ElleReadList M4ElleOpKind = iota
	M4ElleAppend
	M4ElleReadReg
	M4ElleWriteReg
)

// M4ElleOp records a single micro-operation inside an Elle transaction.
type M4ElleOp struct {
	Kind           M4ElleOpKind `json:"kind"`
	Key            string       `json:"key"`
	Val            int          `json:"val,omitempty"`
	ObservedList   []int        `json:"observed_list,omitempty"`
	HasObservedReg bool         `json:"has_observed_reg,omitempty"`
	ObservedReg    int          `json:"observed_reg,omitempty"`
}

// M4ElleTxn records one transactional invocation/completion for Elle checking
// and Jepsen Elle EDN export.
type M4ElleTxn struct {
	TxnID      int64      `json:"txn_id"`
	ClientID   int        `json:"client_id"`
	StartNS    int64      `json:"start_ns"`
	EndNS      int64      `json:"end_ns"`
	Committed  bool       `json:"committed"`
	Ambiguous  bool       `json:"ambiguous,omitempty"`   // emits :info and retires :process
	FinalAudit bool       `json:"final_audit,omitempty"` // explicit end-of-run read-all audit for lost-append completeness
	Ops        []M4ElleOp `json:"ops"`
}

// M4ElleAnomaly reports a detected transactional isolation or strict
// serializability violation.
type M4ElleAnomaly struct {
	Kind   string `json:"kind"` // G0, G1a, G1b, G1c, G-single, G2, strict-1SR, internal
	Detail string `json:"detail"`
}

type m4ElleEdgeKind uint8

const (
	m4EdgeWW m4ElleEdgeKind = 1 << iota
	m4EdgeWR
	m4EdgeRW
	m4EdgeRT
)

// CheckM4ElleHistory verifies Adya isolation anomalies (G0, G1a, G1b, G1c,
// G-single, internal read-your-writes consistency, lost committed appends
// against FinalAudit observations) and—when strictSSI is true—G2 write-skew
// cycles and strict-1SR real-time order violations across combined rw-register
// and list-append transactional histories.
func CheckM4ElleHistory(txns []M4ElleTxn, strictSSI bool) []M4ElleAnomaly {
	type writeMeta struct {
		txnIdx   int
		key      string
		isFinal  bool
		isAppend bool
	}
	type txnKey struct {
		txnIdx int
		key    string
	}

	var anomalies []M4ElleAnomaly
	writers := make(map[int]writeMeta, len(txns)*2)
	finalAppendVal := make(map[txnKey]int, len(txns))
	effectiveCommitted := make([]bool, len(txns))

	for i, tx := range txns {
		if tx.Committed {
			effectiveCommitted[i] = true
		}
		lastWritePos := make(map[string]int)
		for oi, op := range tx.Ops {
			if op.Kind == M4ElleAppend || op.Kind == M4ElleWriteReg {
				lastWritePos[op.Key] = oi
			}
		}
		for oi, op := range tx.Ops {
			if op.Kind == M4ElleAppend || op.Kind == M4ElleWriteReg {
				isFin := lastWritePos[op.Key] == oi
				writers[op.Val] = writeMeta{
					txnIdx:   i,
					key:      op.Key,
					isFinal:  isFin,
					isAppend: op.Kind == M4ElleAppend,
				}
				if op.Kind == M4ElleAppend && isFin {
					finalAppendVal[txnKey{txnIdx: i, key: op.Key}] = op.Val
				}
			}
		}
	}

	// Promote ambiguous (:info) transactions whose writes were observed by an
	// effectively committed transaction, iterating to a fixed point so chains
	// (ambiguous A -> ambiguous B -> committed reader) are fully promoted.
	// Validate both key and op kind so mismatched writes never promote an
	// unrelated ambiguous transaction.
	for changed := true; changed; {
		changed = false
		for i, tx := range txns {
			if !effectiveCommitted[i] {
				continue
			}
			for _, op := range tx.Ops {
				switch op.Kind {
				case M4ElleReadList:
					for _, v := range op.ObservedList {
						if wm, ok := writers[v]; ok && wm.key == op.Key && wm.isAppend && txns[wm.txnIdx].Ambiguous && !effectiveCommitted[wm.txnIdx] {
							effectiveCommitted[wm.txnIdx] = true
							changed = true
						}
					}
				case M4ElleReadReg:
					if op.HasObservedReg {
						if wm, ok := writers[op.ObservedReg]; ok && wm.key == op.Key && !wm.isAppend && txns[wm.txnIdx].Ambiguous && !effectiveCommitted[wm.txnIdx] {
							effectiveCommitted[wm.txnIdx] = true
							changed = true
						}
					}
				}
			}
		}
	}

	adj := make(map[int]map[int]m4ElleEdgeKind)
	addEdge := func(from, to int, kind m4ElleEdgeKind) {
		if from == to || !effectiveCommitted[from] || !effectiveCommitted[to] {
			return
		}
		if adj[from] == nil {
			adj[from] = make(map[int]m4ElleEdgeKind)
		}
		adj[from][to] |= kind
	}

	keyObservedLists := make(map[string][][]int)
	regWritersByKey := make(map[string][]int)
	regWriterSeen := make(map[txnKey]bool)
	regWW := make(map[string]map[int]map[int]struct{})
	addRegWW := func(key string, from, to int) {
		if from == to || !effectiveCommitted[from] || !effectiveCommitted[to] {
			return
		}
		addEdge(from, to, m4EdgeWW)
		if regWW[key] == nil {
			regWW[key] = make(map[int]map[int]struct{})
		}
		if regWW[key][from] == nil {
			regWW[key][from] = make(map[int]struct{})
		}
		regWW[key][from][to] = struct{}{}
	}

	for i, tx := range txns {
		if !effectiveCommitted[i] {
			continue
		}
		lastReadReg := make(map[string]int)
		hasLastReadReg := make(map[string]bool)
		ownRegVal := make(map[string]int)
		hasOwnReg := make(map[string]bool)
		ownAppends := make(map[string][]int)
		ownAppendSet := make(map[string]map[int]bool)

		for _, op := range tx.Ops {
			switch op.Kind {
			case M4ElleAppend:
				ownAppends[op.Key] = append(ownAppends[op.Key], op.Val)
				if ownAppendSet[op.Key] == nil {
					ownAppendSet[op.Key] = make(map[int]bool)
				}
				ownAppendSet[op.Key][op.Val] = true
			case M4ElleWriteReg:
				if tk := (txnKey{txnIdx: i, key: op.Key}); !regWriterSeen[tk] {
					regWriterSeen[tk] = true
					regWritersByKey[op.Key] = append(regWritersByKey[op.Key], i)
				}
				if hasLastReadReg[op.Key] {
					prevVal := lastReadReg[op.Key]
					if wm, ok := writers[prevVal]; ok && wm.key == op.Key && !wm.isAppend && wm.txnIdx != i {
						addRegWW(op.Key, wm.txnIdx, i)
					}
				}
				ownRegVal[op.Key] = op.Val
				hasOwnReg[op.Key] = true
			case M4ElleReadList:
				obsSet := make(map[int]bool, len(op.ObservedList))
				for _, v := range op.ObservedList {
					obsSet[v] = true
				}
				// Transaction-internal consistency: any prior appends by this txn
				// to op.Key must appear as the suffix of op.ObservedList in order.
				if own := ownAppends[op.Key]; len(own) > 0 {
					consistent := len(op.ObservedList) >= len(own)
					if consistent {
						base := len(op.ObservedList) - len(own)
						for k, v := range own {
							if op.ObservedList[base+k] != v {
								consistent = false
								break
							}
						}
					}
					if !consistent {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "internal",
							Detail: fmt.Sprintf("txn %d list read %v on %s contradicts own prior appends %v", i, op.ObservedList, op.Key, own),
						})
					}
				}
				for idx, v := range op.ObservedList {
					wm, ok := writers[v]
					if !ok {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "G1a",
							Detail: fmt.Sprintf("txn %d read unknown list value %d on %s", i, v, op.Key),
						})
						continue
					}
					if wm.key != op.Key || !wm.isAppend {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "G1a",
							Detail: fmt.Sprintf("txn %d read mismatched list value %d (written as append=%v on %s by txn %d) on %s", i, v, wm.isAppend, wm.key, wm.txnIdx, op.Key),
						})
						continue
					}
					if !effectiveCommitted[wm.txnIdx] {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "G1a",
							Detail: fmt.Sprintf("txn %d read aborted list value %d from txn %d on %s", i, v, wm.txnIdx, op.Key),
						})
					}
					if wm.txnIdx == i && !ownAppendSet[op.Key][v] {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "internal",
							Detail: fmt.Sprintf("txn %d read its own future list append %d on %s before appending it", i, v, op.Key),
						})
					}
					if wm.txnIdx != i && !wm.isFinal {
						if finVal, ok := finalAppendVal[txnKey{txnIdx: wm.txnIdx, key: op.Key}]; ok && !obsSet[finVal] {
							anomalies = append(anomalies, M4ElleAnomaly{
								Kind:   "G1b",
								Detail: fmt.Sprintf("txn %d read intermediate append %d (missing final %d) from txn %d on %s", i, v, finVal, wm.txnIdx, op.Key),
							})
						}
					}
					addEdge(wm.txnIdx, i, m4EdgeWR)
					if idx > 0 {
						if prevWM, pok := writers[op.ObservedList[idx-1]]; pok && prevWM.key == op.Key && prevWM.isAppend {
							addEdge(prevWM.txnIdx, wm.txnIdx, m4EdgeWW)
						}
					}
				}
				if len(op.ObservedList) > 0 {
					keyObservedLists[op.Key] = append(keyObservedLists[op.Key], append([]int(nil), op.ObservedList...))
				}
			case M4ElleReadReg:
				// Transaction-internal consistency: reading after an earlier write
				// to the same register in the same txn must observe that value.
				if hasOwnReg[op.Key] {
					want := ownRegVal[op.Key]
					if !op.HasObservedReg || op.ObservedReg != want {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "internal",
							Detail: fmt.Sprintf("txn %d register read (present=%v val=%d) on %s contradicts own prior write %d", i, op.HasObservedReg, op.ObservedReg, op.Key, want),
						})
					}
				}
				if op.HasObservedReg {
					lastReadReg[op.Key] = op.ObservedReg
					hasLastReadReg[op.Key] = true
					wm, ok := writers[op.ObservedReg]
					if !ok {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "G1a",
							Detail: fmt.Sprintf("txn %d read unknown register value %d on %s", i, op.ObservedReg, op.Key),
						})
					} else if wm.key != op.Key || wm.isAppend {
						anomalies = append(anomalies, M4ElleAnomaly{
							Kind:   "G1a",
							Detail: fmt.Sprintf("txn %d read mismatched register value %d (written as append=%v on %s by txn %d) on %s", i, op.ObservedReg, wm.isAppend, wm.key, wm.txnIdx, op.Key),
						})
					} else {
						if !effectiveCommitted[wm.txnIdx] {
							anomalies = append(anomalies, M4ElleAnomaly{
								Kind:   "G1a",
								Detail: fmt.Sprintf("txn %d read aborted register value %d from txn %d on %s", i, op.ObservedReg, wm.txnIdx, op.Key),
							})
						}
						if wm.txnIdx == i && (!hasOwnReg[op.Key] || ownRegVal[op.Key] != op.ObservedReg) {
							anomalies = append(anomalies, M4ElleAnomaly{
								Kind:   "internal",
								Detail: fmt.Sprintf("txn %d read its own future register write %d on %s before writing it", i, op.ObservedReg, op.Key),
							})
						}
						if wm.txnIdx != i && !wm.isFinal {
							anomalies = append(anomalies, M4ElleAnomaly{
								Kind:   "G1b",
								Detail: fmt.Sprintf("txn %d read intermediate register value %d from txn %d on %s", i, op.ObservedReg, wm.txnIdx, op.Key),
							})
						}
						addEdge(wm.txnIdx, i, m4EdgeWR)
					}
				} else {
					hasLastReadReg[op.Key] = false
				}
			}
		}
	}

	// In strict mode, derive real-time WW version edges between non-overlapping
	// register writers on the same key BEFORE deriving register RW edges so
	// blind register writes (write r/0=1 [10,20]; write r/0=2 [30,40]; read r/0=1 [50,60])
	// are caught as strict-1SR violations. Never use an ambiguous writer's EndNS
	// as a commit-effect upper bound, and leave overlapping writers unordered.
	if strictSSI {
		for key, wList := range regWritersByKey {
			if len(wList) < 2 {
				continue
			}
			sortedW := append([]int(nil), wList...)
			sort.Slice(sortedW, func(i, j int) bool {
				return txns[sortedW[i]].StartNS < txns[sortedW[j]].StartNS
			})
			for _, a := range sortedW {
				if txns[a].Ambiguous || txns[a].StartNS <= 0 || txns[a].EndNS < txns[a].StartNS {
					continue
				}
				aEnd := txns[a].EndNS
				// Scan minimal non-overlapping successors b (b.StartNS > aEnd) in
				// ascending StartNS order; once b.StartNS exceeds the earliest
				// non-ambiguous successor's EndNS, b is transitively reachable via
				// that intermediate writer's own WW edges.
				pos := sort.Search(len(sortedW), func(k int) bool {
					return txns[sortedW[k]].StartNS > aEnd
				})
				var minNonAmbigEnd int64 = math.MaxInt64
				for k := pos; k < len(sortedW); k++ {
					b := sortedW[k]
					if b == a || txns[b].StartNS <= 0 {
						continue
					}
					if !txns[b].Ambiguous && txns[b].EndNS < txns[b].StartNS {
						continue
					}
					if txns[b].StartNS > minNonAmbigEnd {
						break
					}
					addRegWW(key, a, b)
					if !txns[b].Ambiguous && txns[b].EndNS < minNonAmbigEnd {
						minNonAmbigEnd = txns[b].EndNS
					}
				}
			}
		}
	}

	// Register rw anti-dependency edges:
	//  - If committed txn i observed register key absent, i --rw--> every committed writer w on key.
	//  - If committed txn i read value v written by w1 and w1 --ww--> w2 on key, then i --rw--> w2.
	for i, tx := range txns {
		if !effectiveCommitted[i] {
			continue
		}
		for _, op := range tx.Ops {
			if op.Kind != M4ElleReadReg {
				continue
			}
			if !op.HasObservedReg {
				for _, wIdx := range regWritersByKey[op.Key] {
					addEdge(i, wIdx, m4EdgeRW)
				}
			} else if wm, ok := writers[op.ObservedReg]; ok && wm.key == op.Key && !wm.isAppend {
				for wNext := range regWW[op.Key][wm.txnIdx] {
					addEdge(i, wNext, m4EdgeRW)
				}
			}
		}
	}

	// List prefix-compatibility and list rw anti-dependency edges.
	longestByKey := make(map[string][]int, len(keyObservedLists))
	for key, lists := range keyObservedLists {
		var longest []int
		for _, l := range lists {
			if len(l) > len(longest) {
				longest = l
			}
		}
		longestByKey[key] = longest
		for _, l := range lists {
			for idx := 0; idx < len(l); idx++ {
				if l[idx] != longest[idx] {
					anomalies = append(anomalies, M4ElleAnomaly{
						Kind:   "G0",
						Detail: fmt.Sprintf("incompatible list prefix on %s: %v vs %v", key, l, longest),
					})
					break
				}
			}
		}
	}

	// Also build list rw edges when a reader observed an empty list (len 0)
	// while a committed writer appended to that list!
	listWritersByKey := make(map[string][]int)
	for i, tx := range txns {
		if !effectiveCommitted[i] {
			continue
		}
		for _, op := range tx.Ops {
			if op.Kind == M4ElleAppend {
				listWritersByKey[op.Key] = append(listWritersByKey[op.Key], i)
			}
		}
	}

	for i, tx := range txns {
		if !effectiveCommitted[i] {
			continue
		}
		for _, op := range tx.Ops {
			if op.Kind != M4ElleReadList {
				continue
			}
			longest := longestByKey[op.Key]
			if len(op.ObservedList) < len(longest) {
				nextVal := longest[len(op.ObservedList)]
				if wNext, ok := writers[nextVal]; ok && wNext.key == op.Key && wNext.isAppend {
					addEdge(i, wNext.txnIdx, m4EdgeRW)
				}
			} else if len(op.ObservedList) == 0 && len(longest) == 0 {
				for _, wIdx := range listWritersByKey[op.Key] {
					addEdge(i, wIdx, m4EdgeRW)
				}
			}
		}
	}

	// Lost-update completeness: every committed append MUST appear in any
	// explicitly marked FinalAudit observation of its key (not arbitrary
	// intermediate reads, so valid serial histories like append 1; read [1];
	// append 2 without a final audit are not falsely flagged).
	finalListByKey := make(map[string][]int)
	finalListSets := make(map[string]map[int]bool)
	for i, tx := range txns {
		if !effectiveCommitted[i] || !tx.FinalAudit {
			continue
		}
		for _, op := range tx.Ops {
			if op.Kind != M4ElleReadList {
				continue
			}
			if prev, ok := finalListByKey[op.Key]; !ok || len(op.ObservedList) >= len(prev) {
				finalListByKey[op.Key] = op.ObservedList
				s := make(map[int]bool, len(op.ObservedList))
				for _, v := range op.ObservedList {
					s[v] = true
				}
				finalListSets[op.Key] = s
			}
		}
	}
	for i, tx := range txns {
		if !effectiveCommitted[i] {
			continue
		}
		for _, op := range tx.Ops {
			if op.Kind == M4ElleAppend {
				if lset, hasFinal := finalListSets[op.Key]; hasFinal && !lset[op.Val] {
					anomalies = append(anomalies, M4ElleAnomaly{
						Kind:   "G-single",
						Detail: fmt.Sprintf("lost committed append %d from txn %d on %s (missing from final audit list %v)", op.Val, i, op.Key, finalListByKey[op.Key]),
					})
				}
			}
		}
	}

	hasCycle := func(mask m4ElleEdgeKind) bool {
		color := make([]uint8, len(txns))
		var dfs func(u int) bool
		dfs = func(u int) bool {
			color[u] = 1
			for v, ek := range adj[u] {
				if ek&mask == 0 {
					continue
				}
				if color[v] == 1 {
					return true
				}
				if color[v] == 0 && dfs(v) {
					return true
				}
			}
			color[u] = 2
			return false
		}
		for u := range txns {
			if effectiveCommitted[u] && color[u] == 0 && dfs(u) {
				return true
			}
		}
		return false
	}

	if hasCycle(m4EdgeWW) {
		anomalies = append(anomalies, M4ElleAnomaly{Kind: "G0", Detail: "dirty write cycle (ww)"})
	}
	if hasCycle(m4EdgeWW | m4EdgeWR) {
		anomalies = append(anomalies, M4ElleAnomaly{Kind: "G1c", Detail: "circular information flow cycle (ww|wr)"})
	}

	// G-single: any rw edge (u -> v) where v reaches u via (ww|wr)* only.
	reachableWWWR := func(start, target int) bool {
		vis := make([]bool, len(txns))
		stack := []int{start}
		vis[start] = true
		for len(stack) > 0 {
			cur := stack[len(stack)-1]
			stack = stack[:len(stack)-1]
			for nxt, ek := range adj[cur] {
				if ek&(m4EdgeWW|m4EdgeWR) == 0 {
					continue
				}
				if nxt == target {
					return true
				}
				if !vis[nxt] {
					vis[nxt] = true
					stack = append(stack, nxt)
				}
			}
		}
		return false
	}
	foundGSingle := false
	for u, outs := range adj {
		for v, ek := range outs {
			if ek&m4EdgeRW != 0 && reachableWWWR(v, u) {
				anomalies = append(anomalies, M4ElleAnomaly{
					Kind:   "G-single",
					Detail: fmt.Sprintf("single anti-dependency cycle %d -rw-> %d -(ww|wr)*-> %d", u, v, u),
				})
				foundGSingle = true
				break
			}
		}
		if foundGSingle {
			break
		}
	}

	if strictSSI {
		if hasCycle(m4EdgeWW | m4EdgeWR | m4EdgeRW) {
			anomalies = append(anomalies, M4ElleAnomaly{
				Kind:   "G2",
				Detail: "anti-dependency serialization cycle (ww|wr|rw)",
			})
		}

		// Strict-1SR real-time precedence check without O(N^2) dense edge blowup:
		// Never treat an ambiguous (:info) transaction's EndNS as a real-time
		// commit-effect upper bound (only its StartNS is a valid lower bound).
		committedOrder := make([]int, 0, len(txns))
		completedPreds := make([]int, 0, len(txns))
		for i := range txns {
			if !effectiveCommitted[i] || txns[i].StartNS <= 0 {
				continue
			}
			if txns[i].Ambiguous {
				committedOrder = append(committedOrder, i)
			} else if txns[i].EndNS >= txns[i].StartNS {
				committedOrder = append(committedOrder, i)
				completedPreds = append(completedPreds, i)
			}
		}
		directRTViolation := false
		for u, outs := range adj {
			for v, ek := range outs {
				if ek&(m4EdgeWW|m4EdgeWR|m4EdgeRW) == 0 {
					continue
				}
				if !txns[v].Ambiguous && txns[v].StartNS > 0 && txns[v].EndNS >= txns[v].StartNS && txns[u].StartNS > 0 && txns[v].EndNS < txns[u].StartNS {
					anomalies = append(anomalies, M4ElleAnomaly{
						Kind:   "strict-1SR",
						Detail: fmt.Sprintf("real-time violation: txn %d ended (%d) before txn %d started (%d) yet %d -> %d", v, txns[v].EndNS, u, txns[u].StartNS, u, v),
					})
					directRTViolation = true
					break
				}
			}
			if directRTViolation {
				break
			}
		}
		if !directRTViolation && len(completedPreds) > 0 && len(committedOrder) > 1 {
			// Exact real-time precedence on intervals: add edges from every
			// non-ambiguous completed txn a to every effectively committed txn b
			// when a.EndNS < b.StartNS using interval-DAG nodes (one synthetic
			// node per unique EndNS bucket) so the full RT graph has O(N) edges
			// and detects ALL multi-hop RT cycles!
			type endBucket struct {
				endNS int64
				txns  []int
			}
			byEnd := append([]int(nil), completedPreds...)
			sort.Slice(byEnd, func(i, j int) bool {
				return txns[byEnd[i]].EndNS < txns[byEnd[j]].EndNS
			})
			var buckets []endBucket
			for _, idx := range byEnd {
				e := txns[idx].EndNS
				if len(buckets) == 0 || buckets[len(buckets)-1].endNS != e {
					buckets = append(buckets, endBucket{endNS: e, txns: []int{idx}})
				} else {
					buckets[len(buckets)-1].txns = append(buckets[len(buckets)-1].txns, idx)
				}
			}
			baseOffset := len(txns)
			totalNodes := baseOffset + len(buckets)
			rtAdj := make([][]int, totalNodes)
			for u, outs := range adj {
				for v, ek := range outs {
					if ek&(m4EdgeWW|m4EdgeWR|m4EdgeRW) != 0 {
						rtAdj[u] = append(rtAdj[u], v)
					}
				}
			}
			for bi, b := range buckets {
				bNode := baseOffset + bi
				for _, u := range b.txns {
					rtAdj[u] = append(rtAdj[u], bNode)
				}
				if bi+1 < len(buckets) {
					rtAdj[bNode] = append(rtAdj[bNode], baseOffset+bi+1)
				}
			}
			for _, v := range committedOrder {
				s := txns[v].StartNS
				// Find largest non-ambiguous bucket with endNS < s.
				pos := sort.Search(len(buckets), func(i int) bool {
					return buckets[i].endNS >= s
				}) - 1
				if pos >= 0 {
					rtAdj[baseOffset+pos] = append(rtAdj[baseOffset+pos], v)
				}
			}
			color := make([]uint8, totalNodes)
			var dfsRT func(u int) bool
			dfsRT = func(u int) bool {
				color[u] = 1
				for _, v := range rtAdj[u] {
					if color[v] == 1 {
						return true
					}
					if color[v] == 0 && dfsRT(v) {
						return true
					}
				}
				color[u] = 2
				return false
			}
			for u := 0; u < totalNodes; u++ {
				if color[u] == 0 && dfsRT(u) {
					anomalies = append(anomalies, M4ElleAnomaly{
						Kind:   "strict-1SR",
						Detail: "real-time precedence cycle (ww|wr|rw|rt)",
					})
					break
				}
			}
		}
	}

	return anomalies
}

// ResolveM4ElleEDNPath resolves an Elle EDN output path, preserving explicit
// file paths while expanding existing directories (or paths ending in a path
// separator) to <dir>/m4_elle_history.edn.
func ResolveM4ElleEDNPath(raw string) string {
	p := strings.TrimSpace(raw)
	if p == "" {
		return ""
	}
	if strings.HasSuffix(p, string(os.PathSeparator)) || strings.HasSuffix(p, "/") {
		return filepath.Join(p, "m4_elle_history.edn")
	}
	if info, err := os.Stat(p); err == nil && info.IsDir() {
		return filepath.Join(p, "m4_elle_history.edn")
	}
	return p
}

// WriteM4ElleEDN writes a valid Jepsen Elle EDN history (one EDN map per line
// with strictly monotonic :index, :f :txn, :value [[:r k v] [:append k v] [:w k v]],
// process-ID retirement on :info, and :nemesis events).
func WriteM4ElleEDN(w io.Writer, txns []M4ElleTxn, nemesis []NemesisEvent) error {
	sorted := make([]M4ElleTxn, len(txns))
	copy(sorted, txns)
	sort.SliceStable(sorted, func(i, j int) bool {
		if sorted[i].StartNS != sorted[j].StartNS {
			return sorted[i].StartNS < sorted[j].StartNS
		}
		return sorted[i].EndNS < sorted[j].EndNS
	})

	maxClientID := -1
	for _, tx := range sorted {
		if tx.ClientID > maxClientID {
			maxClientID = tx.ClientID
		}
	}
	activeProc := make(map[int]int)
	nextProcID := maxClientID + 1
	if nextProcID < 0 {
		nextProcID = 0
	}

	type procTimeKey struct {
		proc   string
		timeNS int64
	}
	priorCompletes := make(map[procTimeKey]int)
	events := make([]ednEvent, 0, len(sorted)*2+len(nemesis))
	seq := 0

	for _, tx := range sorted {
		procID, ok := activeProc[tx.ClientID]
		if !ok {
			procID = tx.ClientID
			if procID < 0 {
				procID = nextProcID
				nextProcID++
			}
			activeProc[tx.ClientID] = procID
		}
		proc := strconv.Itoa(procID)

		invokeRank := 2 * priorCompletes[procTimeKey{proc: proc, timeNS: tx.StartNS}]
		events = append(events, ednEvent{
			timeNS:   tx.StartNS,
			tieRank:  invokeRank,
			seq:      seq,
			evType:   ":invoke",
			process:  proc,
			f:        ":txn",
			valueEDN: formatM4ElleOpsEDN(tx.Ops, false),
		})
		seq++

		endNS := tx.EndNS
		if endNS < tx.StartNS {
			endNS = tx.StartNS
		}
		endKey := procTimeKey{proc: proc, timeNS: endNS}
		cCount := priorCompletes[endKey]
		priorCompletes[endKey] = cCount + 1

		evType := ":fail"
		if tx.Committed {
			evType = ":ok"
		} else if tx.Ambiguous {
			evType = ":info"
			// Retire :process ID permanently on :info per Jepsen/Elle contract.
			activeProc[tx.ClientID] = nextProcID
			nextProcID++
		}
		events = append(events, ednEvent{
			timeNS:   endNS,
			tieRank:  2*cCount + 1,
			seq:      seq,
			evType:   evType,
			process:  proc,
			f:        ":txn",
			valueEDN: formatM4ElleOpsEDN(tx.Ops, tx.Committed),
		})
		seq++
	}

	for _, ne := range nemesis {
		act := strings.TrimSpace(ne.Action)
		if act == "" {
			act = "nemesis"
		}
		phase := strings.TrimSpace(ne.Phase)
		if phase == "" {
			phase = "info"
		}
		val := ":" + sanitizeEDNKeyword(phase)
		if ne.Detail != "" {
			val = fmt.Sprintf("[%s %s]", val, quoteEDNString(ne.Detail))
		}
		events = append(events, ednEvent{
			timeNS:   ne.TimeNS,
			tieRank:  1,
			seq:      seq,
			evType:   ":info",
			process:  ":nemesis",
			f:        ":" + sanitizeEDNKeyword(act),
			valueEDN: val,
		})
		seq++
	}

	sort.SliceStable(events, func(i, j int) bool {
		if events[i].timeNS != events[j].timeNS {
			return events[i].timeNS < events[j].timeNS
		}
		if events[i].tieRank != events[j].tieRank {
			return events[i].tieRank < events[j].tieRank
		}
		return events[i].seq < events[j].seq
	})

	bw := bufio.NewWriterSize(w, 64*1024)
	for idx, ev := range events {
		if _, err := fmt.Fprintf(bw, "{:index %d, :time %d, :type %s, :process %s, :f %s, :value %s}\n",
			idx, ev.timeNS, ev.evType, ev.process, ev.f, ev.valueEDN); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// WriteM4ElleEDNFile writes a Jepsen Elle EDN history file to dstPath.
func WriteM4ElleEDNFile(dstPath string, txns []M4ElleTxn, nemesis []NemesisEvent) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return err
	}
	f, err := os.Create(dstPath)
	if err != nil {
		return err
	}
	werr := WriteM4ElleEDN(f, txns, nemesis)
	cerr := f.Close()
	if werr != nil {
		return werr
	}
	return cerr
}

// FormatM4ElleEDN returns the Jepsen Elle EDN history as a string.
func FormatM4ElleEDN(txns []M4ElleTxn, nemesis []NemesisEvent) string {
	var sb strings.Builder
	_ = WriteM4ElleEDN(&sb, txns, nemesis)
	return sb.String()
}

func formatM4ElleOpsEDN(ops []M4ElleOp, completed bool) string {
	var b strings.Builder
	b.WriteByte('[')
	for i, op := range ops {
		if i > 0 {
			b.WriteByte(' ')
		}
		qk := quoteEDNString(op.Key)
		switch op.Kind {
		case M4ElleReadList:
			if !completed {
				fmt.Fprintf(&b, "[:r %s nil]", qk)
			} else {
				b.WriteString("[:r ")
				b.WriteString(qk)
				b.WriteString(" [")
				for j, v := range op.ObservedList {
					if j > 0 {
						b.WriteByte(' ')
					}
					b.WriteString(strconv.Itoa(v))
				}
				b.WriteString("]]")
			}
		case M4ElleAppend:
			fmt.Fprintf(&b, "[:append %s %d]", qk, op.Val)
		case M4ElleReadReg:
			if !completed || !op.HasObservedReg {
				fmt.Fprintf(&b, "[:r %s nil]", qk)
			} else {
				fmt.Fprintf(&b, "[:r %s %d]", qk, op.ObservedReg)
			}
		case M4ElleWriteReg:
			fmt.Fprintf(&b, "[:w %s %d]", qk, op.Val)
		}
	}
	b.WriteByte(']')
	return b.String()
}

func quoteEDNString(s string) string {
	var b strings.Builder
	b.WriteByte('"')
	for _, r := range s {
		switch r {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			b.WriteRune(r)
		}
	}
	b.WriteByte('"')
	return b.String()
}

func sanitizeEDNKeyword(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	if b.Len() == 0 {
		return "event"
	}
	return b.String()
}

// ValidateM4ElleEDN validates structural conformance of an exported Jepsen Elle
// EDN history: non-empty, balanced braces/brackets, strictly monotonic :index
// 0..N-1, valid :type, and retired process IDs never reused after :info.
func ValidateM4ElleEDN(raw string) error {
	lines := strings.Split(strings.TrimSpace(raw), "\n")
	if len(lines) == 0 || (len(lines) == 1 && strings.TrimSpace(lines[0]) == "") {
		return fmt.Errorf("elle edn: empty history")
	}
	retired := make(map[string]bool)
	for wantIdx, line := range lines {
		line = strings.TrimSpace(line)
		if !strings.HasPrefix(line, "{") || !strings.HasSuffix(line, "}") {
			return fmt.Errorf("elle edn line %d: missing enclosing braces: %q", wantIdx, line)
		}
		wantPrefix := fmt.Sprintf("{:index %d, :time ", wantIdx)
		if !strings.HasPrefix(line, wantPrefix) {
			return fmt.Errorf("elle edn line %d: expected prefix %q, got %q", wantIdx, wantPrefix, line)
		}
		if !strings.Contains(line, ":type ") || !strings.Contains(line, ":process ") || !strings.Contains(line, ":f ") || !strings.Contains(line, ":value ") {
			return fmt.Errorf("elle edn line %d: missing required Jepsen map keys", wantIdx)
		}
		// Check balanced brackets outside quoted strings.
		depth := 0
		inStr := false
		escaped := false
		for _, ch := range line {
			if inStr {
				if escaped {
					escaped = false
					continue
				}
				if ch == '\\' {
					escaped = true
					continue
				}
				if ch == '"' {
					inStr = false
				}
				continue
			}
			switch ch {
			case '"':
				inStr = true
			case '[':
				depth++
			case ']':
				depth--
				if depth < 0 {
					return fmt.Errorf("elle edn line %d: unmatched ']'", wantIdx)
				}
			}
		}
		if inStr || depth != 0 {
			return fmt.Errorf("elle edn line %d: unbalanced string/brackets (inStr=%v depth=%d)", wantIdx, inStr, depth)
		}

		// Verify retired client process IDs are never reused after :info.
		procStart := strings.Index(line, ":process ")
		if procStart >= 0 {
			rest := line[procStart+len(":process "):]
			comma := strings.IndexByte(rest, ',')
			if comma > 0 {
				proc := strings.TrimSpace(rest[:comma])
				if proc != ":nemesis" {
					if retired[proc] {
						return fmt.Errorf("elle edn line %d: retired process %s reused after :info", wantIdx, proc)
					}
					if strings.Contains(line, ":type :info,") {
						retired[proc] = true
					}
				}
			}
		}
	}
	return nil
}

// -----------------------------------------------------------------------------
// Result & Report Types
// -----------------------------------------------------------------------------

// M4ParallelCommitResult captures Gate M4-G1 (1-RTT Parallel Commit latency
// under injected inter-shard consensus RTT vs 1-shard Raft fast path and
// sequential 2-RTT 2PC baseline, plus PGWire & NativeWire multi-shard smoke).
type M4ParallelCommitResult struct {
	InjectedRTTMS             float64          `json:"injected_rtt_ms"`
	RTTMechanismDisclosure    string           `json:"rtt_mechanism_disclosure"`
	Shards                    int              `json:"shards"`
	Concurrency               int              `json:"concurrency"`
	SingleShardLatency        M1LatencySummary `json:"single_shard_latency"`
	ThreeShardParallelLatency M1LatencySummary `json:"three_shard_parallel_latency"`
	ThreeShardTwoPCLatency    M1LatencySummary `json:"three_shard_twopc_latency"`
	ParallelToSingleRatio     float64          `json:"parallel_to_single_ratio"`
	TwoPCToSingleRatio        float64          `json:"twopc_to_single_ratio"`
	SingleRangeFastPath       int64            `json:"single_range_fast_path"`
	ParallelCommits           int64            `json:"parallel_commits"`
	AsyncResolved             int64            `json:"async_resolved"`
	VerifiedKeys              int              `json:"verified_keys"`
	GatewaySmokePassed        bool             `json:"gateway_smoke_passed"`
	Errors                    int64            `json:"errors"`
	TelemetryValid            bool             `json:"telemetry_valid"`
	GatePassed                bool             `json:"gate_passed"`
}

// M4FlashSaleElleResult captures Gate M4-G2 (high-contention cross-shard qty=1
// flash-sale inventory & wallet conservation + Jepsen Elle rw-register &
// list-append strict serializability under range splits, shard fault, and HLC skew).
type M4FlashSaleElleResult struct {
	Shards                    int                     `json:"shards"`
	SKUs                      int                     `json:"skus"`
	Users                     int                     `json:"users"`
	Concurrency               int                     `json:"concurrency"`
	AttemptedTxns             int64                   `json:"attempted_txns"`
	SoldCount                 int64                   `json:"sold_count"`
	RestockedCount            int64                   `json:"restocked_count"`
	OutOfStockCount           int64                   `json:"out_of_stock_count"`
	ConflictAborts            int64                   `json:"conflict_aborts"`
	Deadlocks                 int64                   `json:"deadlocks"`
	FatalErrors               int64                   `json:"fatal_errors"`
	DoubleSells               int64                   `json:"double_sells"`
	BalanceLeaks              int64                   `json:"balance_leaks"`
	FlashSaleOpsPerSec        float64                 `json:"flash_sale_ops_per_sec"`
	FlashSaleLatency          M1LatencySummary        `json:"flash_sale_latency"`
	Conservation              M4FlashSaleConservation `json:"conservation"`
	ConservationPassed        bool                    `json:"conservation_passed"`
	ElleAttemptedTxns         int                     `json:"elle_attempted_txns"`
	ElleCommittedTxns         int                     `json:"elle_committed_txns"`
	ElleAmbiguousTxns         int                     `json:"elle_ambiguous_txns"`
	ElleNemesisEvents         int                     `json:"elle_nemesis_events"`
	ElleNemesisDuringWorkload int                     `json:"elle_nemesis_during_workload"`
	ElleSplitsExecuted        int                     `json:"elle_splits_executed"`
	ElleClockSkews            int                     `json:"elle_clock_skews"`
	ElleAnomalies             int                     `json:"elle_anomalies"`
	ElleAnomalyDetails        []string                `json:"elle_anomaly_details,omitempty"`
	ElleEDNPath               string                  `json:"elle_edn_path,omitempty"`
	EllePassed                bool                    `json:"elle_passed"`
	ParallelCommits           int64                   `json:"parallel_commits"`
	SingleRangeFastPath       int64                   `json:"single_range_fast_path"`
	AsyncResolved             int64                   `json:"async_resolved"`
	TelemetryValid            bool                    `json:"telemetry_valid"`
	GatePassed                bool                    `json:"gate_passed"`
}

// M4SIVsSSIResult captures Gate M4-G3 (read-heavy 8R+2W across 4 shards under
// pushed commit timestamps: SI eliminates read-refresh RPCs and unlocks >=1.20x throughput).
type M4SIVsSSIResult struct {
	Shards                 int              `json:"shards"`
	ReadsPerTxn            int              `json:"reads_per_txn"`
	WritesPerTxn           int              `json:"writes_per_txn"`
	Concurrency            int              `json:"concurrency"`
	InjectedIntraAZRTTMS   float64          `json:"injected_intra_az_rtt_ms"`
	SSICommittedTxns       int64            `json:"ssi_committed_txns"`
	SICommittedTxns        int64            `json:"si_committed_txns"`
	SSIOpsPerSec           float64          `json:"ssi_ops_per_sec"`
	SIOpsPerSec            float64          `json:"si_ops_per_sec"`
	SIThroughputRatio      float64          `json:"si_throughput_ratio"`
	SSIRefreshRPCs         int64            `json:"ssi_refresh_rpcs"`
	SIRefreshRPCs          int64            `json:"si_refresh_rpcs"`
	SSISerializationAborts int64            `json:"ssi_serialization_aborts"`
	SISerializationAborts  int64            `json:"si_serialization_aborts"`
	SSILatency             M1LatencySummary `json:"ssi_latency"`
	SILatency              M1LatencySummary `json:"si_latency"`
	Errors                 int64            `json:"errors"`
	TelemetryValid         bool             `json:"telemetry_valid"`
	GatePassed             bool             `json:"gate_passed"`
}

// M4ZeroCopyCloneResult captures Gate M4-G4 (<1.0s zero-copy CLONE DATABASE
// on local S3Sim dataset with 0 data-blob bytes duplicated + source/clone
// read/write isolation + MultiRootGC verification).
type M4ZeroCopyCloneResult struct {
	StorageDisclosure         string  `json:"storage_disclosure"`
	RangesCloned              int     `json:"ranges_cloned"`
	SourceDatasetBytes        int64   `json:"source_dataset_bytes"`
	SourceObjectsUploaded     int64   `json:"source_objects_uploaded"`
	S3PutLatencyMS            float64 `json:"s3_put_latency_ms"`
	S3GetLatencyMS            float64 `json:"s3_get_latency_ms"`
	CloneWallMS               float64 `json:"clone_wall_ms"`
	DataBlobBytesUploaded     int64   `json:"data_blob_bytes_uploaded"`
	ManifestBytesUploaded     int64   `json:"manifest_bytes_uploaded"`
	BackendObjectPutCount     int64   `json:"backend_object_put_count"`
	BackendObjectPutBytes     int64   `json:"backend_object_put_bytes"`
	BackendManifestPutCount   int64   `json:"backend_manifest_put_count"`
	SourceCloneIsolated       bool    `json:"source_clone_isolated"`
	MultiRootGCOrphansDeleted int     `json:"multi_root_gc_orphans_deleted"`
	MultiRootGCWALPreserved   bool    `json:"multi_root_gc_wal_preserved"`
	Errors                    int64   `json:"errors"`
	TelemetryValid            bool    `json:"telemetry_valid"`
	GatePassed                bool    `json:"gate_passed"`
}

// M4QueryOnlyIsolationResult captures Gate M4-G5 (live OLTP primary writes
// alongside continuous stateless --role=query-only distexec GROUP BY scans
// directly off S3Sim snapshots).
type M4QueryOnlyIsolationResult struct {
	TopologyDisclosure       string           `json:"topology_disclosure"`
	OLTPRanges               int              `json:"oltp_ranges"`
	OLAPRanges               int              `json:"olap_ranges"`
	OLTPWorkers              int              `json:"oltp_workers"`
	OLAPWorkers              int              `json:"olap_workers"`
	AlternatingPairs         int              `json:"alternating_pairs"`
	BaselineOLTPOpsPerSec    float64          `json:"baseline_oltp_ops_per_sec"`
	ConcurrentOLTPOpsPerSec  float64          `json:"concurrent_oltp_ops_per_sec"`
	BaselineOLTPWriteLatency M1LatencySummary `json:"baseline_oltp_write_latency"`
	ConcurrentOLTPLatency    M1LatencySummary `json:"concurrent_oltp_write_latency"`
	OLTPWriteP99DeltaPct     float64          `json:"oltp_write_p99_delta_pct"`
	OLAPQueriesCompleted     int64            `json:"olap_queries_completed"`
	OLAPRowsScanned          uint64           `json:"olap_rows_scanned"`
	OLAPLatency              M1LatencySummary `json:"olap_query_latency"`
	OLAPResultsVerified      bool             `json:"olap_results_verified"`
	OLTPPrimaryRPCs          uint64           `json:"oltp_primary_rpcs"`
	RaftVotes                uint64           `json:"raft_votes"`
	WALBytesWritten          uint64           `json:"wal_bytes_written"`
	WriteRedirectRejected    bool             `json:"write_redirect_rejected"`
	Errors                   int64            `json:"errors"`
	TelemetryValid           bool             `json:"telemetry_valid"`
	GatePassed               bool             `json:"gate_passed"`
}

// M4SuiteReport aggregates all executed Milestone 4 benchmark cells.
type M4SuiteReport struct {
	Timestamp          time.Time                   `json:"timestamp"`
	Scale              Scale                       `json:"scale"`
	FSync              bool                        `json:"fsync"`
	Repeats            int                         `json:"repeats"`
	Cells              []string                    `json:"cells"`
	ParallelCommit     *M4ParallelCommitResult     `json:"parallel_commit,omitempty"`
	FlashSaleElle      *M4FlashSaleElleResult      `json:"flash_sale_elle,omitempty"`
	SIVsSSI            *M4SIVsSSIResult            `json:"si_vs_ssi,omitempty"`
	ZeroCopyClone      *M4ZeroCopyCloneResult      `json:"zero_copy_clone,omitempty"`
	QueryOnlyIsolation *M4QueryOnlyIsolationResult `json:"query_only_isolation,omitempty"`
	PprofFiles         []string                    `json:"pprof_files,omitempty"`
	Passed             bool                        `json:"passed"`
}

// NormalizeM4CellName normalizes an M4 cell identifier ("M4-G1".."M4-G5").
func NormalizeM4CellName(raw string) (string, error) {
	switch strings.ToUpper(strings.TrimSpace(raw)) {
	case "M4-G1", "G1", "1RTT", "PARALLEL-COMMIT":
		return "M4-G1", nil
	case "M4-G2", "G2", "FLASHSALE", "ELLE":
		return "M4-G2", nil
	case "M4-G3", "G3", "SI-SSI", "SI":
		return "M4-G3", nil
	case "M4-G4", "G4", "CLONE", "BRANCH":
		return "M4-G4", nil
	case "M4-G5", "G5", "QUERY-ONLY", "OLAP":
		return "M4-G5", nil
	default:
		return "", fmt.Errorf("unknown M4 benchmark cell %q (expected M4-G1..M4-G5)", raw)
	}
}

// ValidateM4Config enforces fail-closed validation on M4Config before defaults
// are applied.
func ValidateM4Config(cfg M4Config) error {
	cells := cfg.Cells
	if len(cells) == 0 {
		cells = []string{"M4-G1", "M4-G2", "M4-G3", "M4-G4", "M4-G5"}
	}
	for _, raw := range cells {
		if _, err := NormalizeM4CellName(raw); err != nil {
			return err
		}
	}
	if cfg.Repeats < 0 {
		return fmt.Errorf("m4 config: Repeats must be >= 0, got %d", cfg.Repeats)
	}
	if cfg.Concurrency < 0 {
		return fmt.Errorf("m4 config: Concurrency must be >= 0, got %d", cfg.Concurrency)
	}
	if cfg.Duration < 0 {
		return fmt.Errorf("m4 config: Duration must be >= 0, got %v", cfg.Duration)
	}
	if cfg.InjectedRTT < 0 {
		return fmt.Errorf("m4 config: InjectedRTT must be >= 0, got %v", cfg.InjectedRTT)
	}
	if cfg.FlashSaleTxns < 0 {
		return fmt.Errorf("m4 config: FlashSaleTxns must be >= 0, got %d", cfg.FlashSaleTxns)
	}
	if cfg.ElleTxns < 0 {
		return fmt.Errorf("m4 config: ElleTxns must be >= 0, got %d", cfg.ElleTxns)
	}
	if cfg.CloneDatasetBytes < 0 {
		return fmt.Errorf("m4 config: CloneDatasetBytes must be >= 0, got %d", cfg.CloneDatasetBytes)
	}
	if cfg.CloneRanges < 0 {
		return fmt.Errorf("m4 config: CloneRanges must be >= 0, got %d", cfg.CloneRanges)
	}
	if cfg.CloneRanges > 999 {
		return fmt.Errorf("m4 config: CloneRanges must be <= 999, got %d", cfg.CloneRanges)
	}
	if cfg.S3PutLatency < 0 {
		return fmt.Errorf("m4 config: S3PutLatency must be >= 0, got %v", cfg.S3PutLatency)
	}
	if cfg.S3GetLatency < 0 {
		return fmt.Errorf("m4 config: S3GetLatency must be >= 0, got %v", cfg.S3GetLatency)
	}
	return nil
}

// ValidateM4Report enforces fail-closed integrity and safety checks over an
// M4SuiteReport.
func ValidateM4Report(rep *M4SuiteReport) error {
	if rep == nil {
		return fmt.Errorf("m4 report: nil report")
	}
	if len(rep.Cells) == 0 {
		return fmt.Errorf("m4 report: no cells recorded")
	}
	for _, cell := range rep.Cells {
		switch cell {
		case "M4-G1":
			r := rep.ParallelCommit
			if r == nil {
				return fmt.Errorf("m4 report: missing M4-G1 ParallelCommit result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m4 report: M4-G1 TelemetryValid=false")
			}
			if r.Errors != 0 {
				return fmt.Errorf("m4 report: M4-G1 errors=%d, want 0", r.Errors)
			}
			if r.SingleRangeFastPath <= 0 || r.ParallelCommits <= 0 {
				return fmt.Errorf("m4 report: M4-G1 missing fast-path/parallel commit counters (single=%d parallel=%d)",
					r.SingleRangeFastPath, r.ParallelCommits)
			}
			if !r.GatewaySmokePassed {
				return fmt.Errorf("m4 report: M4-G1 gateway smoke failed")
			}
		case "M4-G2":
			r := rep.FlashSaleElle
			if r == nil {
				return fmt.Errorf("m4 report: missing M4-G2 FlashSaleElle result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m4 report: M4-G2 TelemetryValid=false (attempted=%d sold=%d elle_committed=%d nemesis=%d nemesis_during_workload=%d)",
					r.AttemptedTxns, r.SoldCount, r.ElleCommittedTxns, r.ElleNemesisEvents, r.ElleNemesisDuringWorkload)
			}
			if r.DoubleSells != 0 || r.BalanceLeaks != 0 || r.Deadlocks != 0 || r.FatalErrors != 0 || !r.ConservationPassed {
				return fmt.Errorf("m4 report: M4-G2 flash-sale safety violation (double_sells=%d balance_leaks=%d deadlocks=%d fatal=%d passed=%v)",
					r.DoubleSells, r.BalanceLeaks, r.Deadlocks, r.FatalErrors, r.ConservationPassed)
			}
			if r.ElleAnomalies != 0 || !r.EllePassed || r.ElleCommittedTxns <= 0 {
				return fmt.Errorf("m4 report: M4-G2 Elle violation (committed=%d anomalies=%d passed=%v)",
					r.ElleCommittedTxns, r.ElleAnomalies, r.EllePassed)
			}
		case "M4-G3":
			r := rep.SIVsSSI
			if r == nil {
				return fmt.Errorf("m4 report: missing M4-G3 SIVsSSI result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m4 report: M4-G3 TelemetryValid=false (ssi_committed=%d si_committed=%d ssi_refresh=%d si_refresh=%d errors=%d)",
					r.SSICommittedTxns, r.SICommittedTxns, r.SSIRefreshRPCs, r.SIRefreshRPCs, r.Errors)
			}
			if r.Errors != 0 {
				return fmt.Errorf("m4 report: M4-G3 errors=%d, want 0", r.Errors)
			}
			if r.SIRefreshRPCs != 0 {
				return fmt.Errorf("m4 report: M4-G3 SI issued %d read-refresh RPCs, want 0", r.SIRefreshRPCs)
			}
			if r.SSIRefreshRPCs <= 0 {
				return fmt.Errorf("m4 report: M4-G3 SSI issued 0 read-refresh RPCs (pushed timestamp path not activated)")
			}
		case "M4-G4":
			r := rep.ZeroCopyClone
			if r == nil {
				return fmt.Errorf("m4 report: missing M4-G4 ZeroCopyClone result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m4 report: M4-G4 TelemetryValid=false")
			}
			if r.Errors != 0 {
				return fmt.Errorf("m4 report: M4-G4 errors=%d, want 0", r.Errors)
			}
			if r.DataBlobBytesUploaded != 0 || r.BackendObjectPutCount != 0 || r.BackendObjectPutBytes != 0 {
				return fmt.Errorf("m4 report: M4-G4 clone uploaded data blobs (res=%d puts=%d bytes=%d)",
					r.DataBlobBytesUploaded, r.BackendObjectPutCount, r.BackendObjectPutBytes)
			}
			if !r.SourceCloneIsolated || !r.MultiRootGCWALPreserved || r.MultiRootGCOrphansDeleted < 1 {
				return fmt.Errorf("m4 report: M4-G4 isolation/GC invariant failed (isolated=%v wal=%v orphans=%d)",
					r.SourceCloneIsolated, r.MultiRootGCWALPreserved, r.MultiRootGCOrphansDeleted)
			}
		case "M4-G5":
			r := rep.QueryOnlyIsolation
			if r == nil {
				return fmt.Errorf("m4 report: missing M4-G5 QueryOnlyIsolation result")
			}
			if !r.TelemetryValid {
				return fmt.Errorf("m4 report: M4-G5 TelemetryValid=false")
			}
			if r.Errors != 0 {
				return fmt.Errorf("m4 report: M4-G5 errors=%d, want 0", r.Errors)
			}
			if r.OLTPPrimaryRPCs != 0 || r.RaftVotes != 0 || r.WALBytesWritten != 0 {
				return fmt.Errorf("m4 report: M4-G5 query-only touched OLTP plane (rpcs=%d votes=%d wal=%d)",
					r.OLTPPrimaryRPCs, r.RaftVotes, r.WALBytesWritten)
			}
			if !r.OLAPResultsVerified || !r.WriteRedirectRejected || r.OLAPQueriesCompleted <= 0 {
				return fmt.Errorf("m4 report: M4-G5 OLAP verification failed (queries=%d verified=%v redirect=%v)",
					r.OLAPQueriesCompleted, r.OLAPResultsVerified, r.WriteRedirectRejected)
			}
		default:
			return fmt.Errorf("m4 report: unknown cell %q", cell)
		}
	}
	return nil
}

// RunM4Suite executes the selected M4 benchmark cells with optional repeated
// median aggregation and pprof capture.
func RunM4Suite(ctx context.Context, cfg M4Config) (*M4SuiteReport, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM4Config(cfg); err != nil {
		return nil, err
	}
	if cfg.Scale == "" {
		cfg.Scale = ScaleSmoke
	}
	if cfg.Repeats == 0 {
		cfg.Repeats = 1
	}

	rawCells := cfg.Cells
	if len(rawCells) == 0 {
		rawCells = []string{"M4-G1", "M4-G2", "M4-G3", "M4-G4", "M4-G5"}
	}
	cells := make([]string, 0, len(rawCells))
	seen := make(map[string]struct{}, len(rawCells))
	for _, raw := range rawCells {
		c, err := NormalizeM4CellName(raw)
		if err != nil {
			return nil, err
		}
		if _, dup := seen[c]; dup {
			continue
		}
		seen[c] = struct{}{}
		cells = append(cells, c)
	}

	var stopProfile func() ([]string, error)
	if strings.TrimSpace(cfg.PprofDir) != "" {
		var err error
		stopProfile, err = startM1Profiling(cfg.PprofDir)
		if err != nil {
			return nil, err
		}
	}

	report := &M4SuiteReport{
		Timestamp: time.Now().UTC(),
		Scale:     cfg.Scale,
		FSync:     cfg.FSync,
		Repeats:   cfg.Repeats,
		Cells:     cells,
		Passed:    true,
	}

	var firstErr error
	for _, cell := range cells {
		switch cell {
		case "M4-G1":
			runs := make([]*M4ParallelCommitResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM4ParallelCommitCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M4-G1 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.ParallelCommit = medianM4ParallelCommit(runs)
				if !report.ParallelCommit.GatePassed {
					report.Passed = false
				}
			}
		case "M4-G2":
			runs := make([]*M4FlashSaleElleResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				runCfg := cfg
				if runCfg.Seed != 0 {
					runCfg.Seed += int64(i)
				}
				res, err := RunM4FlashSaleElleCell(ctx, runCfg)
				if err != nil {
					firstErr = fmt.Errorf("M4-G2 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.FlashSaleElle = medianM4FlashSaleElle(runs)
				if !report.FlashSaleElle.GatePassed {
					report.Passed = false
				}
			}
		case "M4-G3":
			runs := make([]*M4SIVsSSIResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM4SIVsSSICell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M4-G3 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.SIVsSSI = medianM4SIVsSSI(runs)
				if !report.SIVsSSI.GatePassed {
					report.Passed = false
				}
			}
		case "M4-G4":
			runs := make([]*M4ZeroCopyCloneResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM4ZeroCopyCloneCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M4-G4 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.ZeroCopyClone = medianM4ZeroCopyClone(runs)
				if !report.ZeroCopyClone.GatePassed {
					report.Passed = false
				}
			}
		case "M4-G5":
			runs := make([]*M4QueryOnlyIsolationResult, 0, cfg.Repeats)
			for i := 0; i < cfg.Repeats; i++ {
				res, err := RunM4QueryOnlyIsolationCell(ctx, cfg)
				if err != nil {
					firstErr = fmt.Errorf("M4-G5 run %d: %w", i+1, err)
					break
				}
				runs = append(runs, res)
			}
			if len(runs) > 0 {
				report.QueryOnlyIsolation = medianM4QueryOnlyIsolation(runs)
				if !report.QueryOnlyIsolation.GatePassed {
					report.Passed = false
				}
			}
		}
		if firstErr != nil {
			report.Passed = false
			break
		}
	}

	if stopProfile != nil {
		files, perr := stopProfile()
		if perr != nil && firstErr == nil {
			firstErr = fmt.Errorf("m4 pprof finalize: %w", perr)
		}
		report.PprofFiles = files
	}

	if firstErr != nil {
		report.Passed = false
		return report, firstErr
	}
	if err := ValidateM4Report(report); err != nil {
		report.Passed = false
		return report, err
	}
	return report, nil
}

// -----------------------------------------------------------------------------
// Shared M4 Helpers
// -----------------------------------------------------------------------------

func m4ScaleDefaults(cfg M4Config) (concurrency int, dur time.Duration, injectedRTT time.Duration, flashSaleTxns, elleTxns int, cloneBytes int64, cloneRanges int, s3Put, s3Get time.Duration, seed int64) {
	switch cfg.Scale {
	case ScaleFull:
		concurrency = 64
		dur = 6 * time.Second
		injectedRTT = 40 * time.Millisecond
		flashSaleTxns = 100_000
		elleTxns = 2_000
		cloneBytes = 4 << 30 // 4 GiB north-star dataset
		cloneRanges = 16
	case ScaleMedium:
		concurrency = 32
		dur = 3 * time.Second
		injectedRTT = 40 * time.Millisecond
		flashSaleTxns = 10_000
		elleTxns = 600
		cloneBytes = 256 << 20 // 256 MiB
		cloneRanges = 8
	default: // ScaleSmoke
		concurrency = 16
		dur = 800 * time.Millisecond
		injectedRTT = 25 * time.Millisecond
		flashSaleTxns = 400
		elleTxns = 120
		cloneBytes = 8 << 20 // 8 MiB
		cloneRanges = 4
	}
	if cfg.Concurrency > 0 {
		concurrency = cfg.Concurrency
	}
	if cfg.Duration > 0 {
		dur = cfg.Duration
	}
	if cfg.InjectedRTT > 0 {
		injectedRTT = cfg.InjectedRTT
	}
	if cfg.FlashSaleTxns > 0 {
		flashSaleTxns = cfg.FlashSaleTxns
	}
	if cfg.ElleTxns > 0 {
		elleTxns = cfg.ElleTxns
	}
	if cfg.CloneDatasetBytes > 0 {
		cloneBytes = cfg.CloneDatasetBytes
	}
	if cfg.CloneRanges > 0 {
		cloneRanges = cfg.CloneRanges
	}
	s3Put = cfg.S3PutLatency
	if s3Put <= 0 {
		s3Put = 4 * time.Millisecond
	}
	s3Get = cfg.S3GetLatency
	if s3Get <= 0 {
		s3Get = 2 * time.Millisecond
	}
	seed = cfg.Seed
	if seed == 0 {
		seed = 42
	}
	return
}

func m4WorkDir(cfg M4Config, prefix string) (string, func(), error) {
	if strings.TrimSpace(cfg.DataRoot) != "" {
		if err := os.MkdirAll(cfg.DataRoot, 0o755); err != nil {
			return "", nil, err
		}
		dir, err := os.MkdirTemp(cfg.DataRoot, prefix+"-*")
		if err != nil {
			return "", nil, err
		}
		return dir, func() { _ = os.RemoveAll(dir) }, nil
	}
	dir, err := os.MkdirTemp("", prefix+"-*")
	if err != nil {
		return "", nil, err
	}
	return dir, func() { _ = os.RemoveAll(dir) }, nil
}

// m4LatencyShardRPC wraps txn.LocalShardRouter and injects a transparent,
// configurable inter-shard network/consensus RTT on every RPC call.
type m4LatencyShardRPC struct {
	base    *txn.LocalShardRouter
	rttNS   atomic.Int64
	faultMu sync.Mutex
	dropErr error
	dropSID string
}

func newM4LatencyShardRPC(base *txn.LocalShardRouter, rtt time.Duration) *m4LatencyShardRPC {
	r := &m4LatencyShardRPC{base: base}
	r.rttNS.Store(rtt.Nanoseconds())
	return r
}

func (r *m4LatencyShardRPC) setRTT(d time.Duration) {
	r.rttNS.Store(d.Nanoseconds())
}

func (r *m4LatencyShardRPC) setFault(shardID string, err error) {
	r.faultMu.Lock()
	r.dropSID = shardID
	r.dropErr = err
	r.faultMu.Unlock()
}

func (r *m4LatencyShardRPC) checkFault(shardID string) error {
	r.faultMu.Lock()
	sid, err := r.dropSID, r.dropErr
	r.faultMu.Unlock()
	if err != nil && (sid == "" || sid == shardID) {
		return err
	}
	return nil
}

func (r *m4LatencyShardRPC) sleepRTT(ctx context.Context) error {
	d := time.Duration(r.rttNS.Load())
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (r *m4LatencyShardRPC) RouteKey(key []byte) (string, error) {
	return r.base.RouteKey(key)
}

func (r *m4LatencyShardRPC) RouteSpan(start, end []byte) ([]txn.ShardRoute, error) {
	return r.base.RouteSpan(start, end)
}

func (r *m4LatencyShardRPC) ReadKey(ctx context.Context, shardID string, rec *txn.TxnRecord, key []byte) ([]byte, bool, hlc.Timestamp, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	if err := r.checkFault(shardID); err != nil {
		return nil, false, hlc.Timestamp{}, err
	}
	return r.base.ReadKey(ctx, shardID, rec, key)
}

func (r *m4LatencyShardRPC) ScanSpan(ctx context.Context, shardID string, rec *txn.TxnRecord, start, end []byte) ([]txn.KVEntry, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return nil, err
	}
	if err := r.checkFault(shardID); err != nil {
		return nil, err
	}
	return r.base.ScanSpan(ctx, shardID, rec, start, end)
}

func (r *m4LatencyShardRPC) RefreshReadSpans(ctx context.Context, shardID string, txnID txn.TxnID, readTS, commitTS hlc.Timestamp, keys [][]byte, spans []txn.KeySpan) error {
	if err := r.sleepRTT(ctx); err != nil {
		return err
	}
	if err := r.checkFault(shardID); err != nil {
		return err
	}
	return r.base.RefreshReadSpans(ctx, shardID, txnID, readTS, commitTS, keys, spans)
}

func (r *m4LatencyShardRPC) StageIntentBatch(ctx context.Context, shardID string, rec *txn.TxnRecord, intents []txn.WriteIntent, stageAnchor bool) (hlc.Timestamp, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return hlc.Timestamp{}, err
	}
	if err := r.checkFault(shardID); err != nil {
		return hlc.Timestamp{}, err
	}
	return r.base.StageIntentBatch(ctx, shardID, rec, intents, stageAnchor)
}

func (r *m4LatencyShardRPC) CommitSingleRange(ctx context.Context, shardID string, rec *txn.TxnRecord, writes []txn.WriteIntent, readKeys [][]byte, readSpans []txn.KeySpan) (hlc.Timestamp, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return hlc.Timestamp{}, err
	}
	if err := r.checkFault(shardID); err != nil {
		return hlc.Timestamp{}, err
	}
	return r.base.CommitSingleRange(ctx, shardID, rec, writes, readKeys, readSpans)
}

func (r *m4LatencyShardRPC) ResolveIntentBatch(ctx context.Context, shardID string, txnID txn.TxnID, state txn.TxnState, commitTS hlc.Timestamp, keys [][]byte) error {
	if err := r.sleepRTT(ctx); err != nil {
		return err
	}
	return r.base.ResolveIntentBatch(ctx, shardID, txnID, state, commitTS, keys)
}

func (r *m4LatencyShardRPC) ProbeOrPreventIntent(ctx context.Context, shardID string, txnID txn.TxnID, key []byte, commitTS hlc.Timestamp) (txn.ProbeIntentStatus, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return txn.ProbeIntentPrevented, err
	}
	return r.base.ProbeOrPreventIntent(ctx, shardID, txnID, key, commitTS)
}

func (r *m4LatencyShardRPC) FinalizeStagingRecord(ctx context.Context, shardID string, anchorKey []byte, txnID txn.TxnID, state txn.TxnState, commitTS hlc.Timestamp, expectedEpoch uint32) (txn.TxnRecord, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return txn.TxnRecord{}, err
	}
	return r.base.FinalizeStagingRecord(ctx, shardID, anchorKey, txnID, state, commitTS, expectedEpoch)
}

func (r *m4LatencyShardRPC) PushTxnRecord(ctx context.Context, shardID string, pusher *txn.TxnRecord, anchorKey []byte, txnID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
	if err := r.sleepRTT(ctx); err != nil {
		return txn.TxnRecord{}, err
	}
	return r.base.PushTxnRecord(ctx, shardID, pusher, anchorKey, txnID, now, ttl)
}

type m4ShardEnv struct {
	dbs    []*treedb.DB
	mvccs  []*mvcc.Store
	stores []*txn.IntentStore
	router *txn.LocalShardRouter
	rpc    *m4LatencyShardRPC
	coord  *txn.TxnCoordinator
	clk    *hlc.Clock
}

func (e *m4ShardEnv) close() {
	if e == nil {
		return
	}
	if e.coord != nil {
		e.coord.Close()
	}
	seen := make(map[*treedb.DB]bool)
	for _, db := range e.dbs {
		if db != nil && !seen[db] {
			seen[db] = true
			_ = db.Close()
		}
	}
}

func buildM4MultiShardEnv(baseDir string, boundaries [][]byte, durable bool, rtt time.Duration, clk *hlc.Clock) (*m4ShardEnv, error) {
	if clk == nil {
		var err error
		clk, err = hlc.NewClock(hlc.Config{})
		if err != nil {
			return nil, err
		}
	}
	router := txn.NewLocalShardRouter(nil)
	rpc := newM4LatencyShardRPC(router, rtt)
	env := &m4ShardEnv{
		router: router,
		rpc:    rpc,
		clk:    clk,
	}
	numShards := len(boundaries) + 1
	specs := make([]txn.LocalRangeSpec, 0, numShards)

	for i := 0; i < numShards; i++ {
		var start, end []byte
		if i > 0 {
			start = boundaries[i-1]
		}
		if i < len(boundaries) {
			end = boundaries[i]
		}
		sid := fmt.Sprintf("shard-%d", i)
		sdir := filepath.Join(baseDir, sid)
		prof := treedb.ProfileFast
		if durable {
			// Use ProfileCommandWALRelaxed so IntentStore{Durable: true} owns the
			// explicit WriteSync() durability barriers on the ordered Command WAL
			// without ProfileCommandWALDurable forcing redundant per-call fdatasyncs
			// on post-finalize intent cleanup.
			prof = treedb.ProfileCommandWALRelaxed
		}
		db, err := treedb.Open(treedb.OptionsFor(prof, sdir))
		if err != nil {
			env.close()
			return nil, fmt.Errorf("open %s: %w", sid, err)
		}
		ms := mvcc.New(db)
		st, err := txn.NewIntentStore(txn.IntentStoreConfig{
			DB:      db,
			MVCC:    ms,
			Clock:   clk,
			Durable: durable,
			PushTxnFunc: func(ctx context.Context, pusher *txn.TxnRecord, targetAnchor []byte, targetID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
				tsid, rerr := router.RouteKey(targetAnchor)
				if rerr != nil {
					return txn.TxnRecord{}, rerr
				}
				return rpc.PushTxnRecord(ctx, tsid, pusher, targetAnchor, targetID, now, ttl)
			},
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				tsid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && tsid == sid
			},
		})
		if err != nil {
			_ = db.Close()
			env.close()
			return nil, fmt.Errorf("NewIntentStore(%s): %w", sid, err)
		}
		env.dbs = append(env.dbs, db)
		env.mvccs = append(env.mvccs, ms)
		env.stores = append(env.stores, st)
		specs = append(specs, txn.LocalRangeSpec{ID: sid, Start: start, End: end, Store: st})
	}
	if err := router.SetRanges(specs); err != nil {
		env.close()
		return nil, err
	}
	coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{
		RPC:   rpc,
		Clock: clk,
	})
	if err != nil {
		env.close()
		return nil, err
	}
	env.coord = coord
	return env, nil
}

// m4SkewClockSource implements hlc.ClockSource with deterministic skew injection
// within MaxOffset for Jepsen Elle nemesis runs.
type m4SkewClockSource struct {
	skewNS atomic.Int64
}

func (s *m4SkewClockSource) NowUnixNano() (int64, int64, bool) {
	return time.Now().UnixNano() + s.skewNS.Load(), int64(25 * time.Millisecond), true
}

// m4CountingHTTPBackend embeds *objstore.HTTPBackend to preserve all optional
// objstore interfaces while tracking /objects/ vs manifest PUT counts & bytes.
type m4CountingHTTPBackend struct {
	*objstore.HTTPBackend
	objectPutCount   atomic.Int64
	objectPutBytes   atomic.Int64
	manifestPutCount atomic.Int64
	manifestPutBytes atomic.Int64
}

func newM4CountingHTTPBackend(baseURL string) *m4CountingHTTPBackend {
	tr := &http.Transport{
		MaxIdleConns:        128,
		MaxIdleConnsPerHost: 128,
		IdleConnTimeout:     60 * time.Second,
	}
	cli := &http.Client{Transport: tr, Timeout: 60 * time.Second}
	return &m4CountingHTTPBackend{
		HTTPBackend: objstore.NewHTTPBackend(baseURL, cli, nil),
	}
}

func (b *m4CountingHTTPBackend) resetPutCounters() {
	b.objectPutCount.Store(0)
	b.objectPutBytes.Store(0)
	b.manifestPutCount.Store(0)
	b.manifestPutBytes.Store(0)
}

func (b *m4CountingHTTPBackend) trackPut(key string, dataLen int64) {
	if strings.Contains(key, "/objects/") || strings.HasPrefix(key, "objects/") {
		b.objectPutCount.Add(1)
		b.objectPutBytes.Add(dataLen)
	} else if strings.HasSuffix(key, "manifest.json") {
		b.manifestPutCount.Add(1)
		b.manifestPutBytes.Add(dataLen)
	}
}

func (b *m4CountingHTTPBackend) Put(ctx context.Context, key string, data []byte, contentType string) error {
	err := b.HTTPBackend.Put(ctx, key, data, contentType)
	if err == nil {
		b.trackPut(key, int64(len(data)))
	}
	return err
}

func (b *m4CountingHTTPBackend) PutReader(ctx context.Context, key string, r io.Reader, size int64, contentType string) (string, error) {
	etag, err := b.HTTPBackend.PutReader(ctx, key, r, size, contentType)
	if err == nil {
		b.trackPut(key, size)
	}
	return etag, err
}

func (b *m4CountingHTTPBackend) PutIfAbsent(ctx context.Context, key string, data []byte, contentType string) (string, error) {
	etag, err := b.HTTPBackend.PutIfAbsent(ctx, key, data, contentType)
	if err == nil {
		b.trackPut(key, int64(len(data)))
	}
	return etag, err
}

func (b *m4CountingHTTPBackend) PutIfMatch(ctx context.Context, key string, data []byte, contentType string, expectedETag string) (string, error) {
	etag, err := b.HTTPBackend.PutIfMatch(ctx, key, data, contentType, expectedETag)
	if err == nil {
		b.trackPut(key, int64(len(data)))
	}
	return etag, err
}

// -----------------------------------------------------------------------------
// Gate M4-G1: 1-RTT Parallel Commit Latency & Multi-Protocol Gateway Smoke
// -----------------------------------------------------------------------------

// RunM4ParallelCommitCell benchmarks 1-shard Raft/consensus fast path vs
// 3-shard 1-RTT Parallel Commit vs sequential 2-RTT 2PC baseline under an
// injected inter-shard consensus RTT (default 40ms), plus a real PGWire &
// NativeWire multi-shard transaction smoke check.
func RunM4ParallelCommitCell(ctx context.Context, cfg M4Config) (*M4ParallelCommitResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM4Config(cfg); err != nil {
		return nil, err
	}
	concurrency, _, injectedRTT, _, _, _, _, _, _, _ := m4ScaleDefaults(cfg)

	workDir, cleanup, err := m4WorkDir(cfg, "m4-g1")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	boundaries := [][]byte{[]byte("s1/"), []byte("s2/")}
	env, err := buildM4MultiShardEnv(workDir, boundaries, cfg.FSync, injectedRTT, nil)
	if err != nil {
		return nil, err
	}
	defer env.close()

	sampleCount := 32
	if cfg.Scale == ScaleMedium {
		sampleCount = 64
	} else if cfg.Scale == ScaleFull {
		sampleCount = 128
	}
	workers := concurrency
	if workers > 16 {
		workers = 16
	}
	if workers > sampleCount {
		workers = sampleCount
	}

	var errCount atomic.Int64

	// 1. Measure 1-Shard 1-Phase Fast-Path Write Latency (1 RTT).
	singleLats := make([]time.Duration, sampleCount)
	{
		var seq atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(seq.Add(1) - 1)
					if idx >= sampleCount {
						return
					}
					key := []byte(fmt.Sprintf("s0/single-%06d", idx))
					val := []byte(fmt.Sprintf("val-single-%06d", idx))
					t0 := time.Now()
					tx := env.coord.Begin(txn.IsolationSerializable)
					if perr := tx.Put(key, val); perr != nil {
						errCount.Add(1)
						_ = tx.Abort(ctx)
						continue
					}
					if cerr := tx.Commit(ctx); cerr != nil {
						errCount.Add(1)
						continue
					}
					singleLats[idx] = time.Since(t0)
				}
			}()
		}
		wg.Wait()
	}

	// 2. Measure 3-Shard 1-RTT Parallel Commit Latency (STAGING + 3 participant
	//    intents staged in parallel in 1 RTT, returning COMMIT OK immediately).
	parallelLats := make([]time.Duration, sampleCount)
	{
		var seq atomic.Int64
		var wg sync.WaitGroup
		for w := 0; w < workers; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(seq.Add(1) - 1)
					if idx >= sampleCount {
						return
					}
					k0 := []byte(fmt.Sprintf("s0/par-%06d", idx))
					k1 := []byte(fmt.Sprintf("s1/par-%06d", idx))
					k2 := []byte(fmt.Sprintf("s2/par-%06d", idx))
					val := []byte(fmt.Sprintf("val-par-%06d", idx))
					t0 := time.Now()
					tx := env.coord.Begin(txn.IsolationSerializable)
					if perr := tx.Put(k0, val); perr != nil {
						errCount.Add(1)
						_ = tx.Abort(ctx)
						continue
					}
					if perr := tx.Put(k1, val); perr != nil {
						errCount.Add(1)
						_ = tx.Abort(ctx)
						continue
					}
					if perr := tx.Put(k2, val); perr != nil {
						errCount.Add(1)
						_ = tx.Abort(ctx)
						continue
					}
					if cerr := tx.Commit(ctx); cerr != nil {
						errCount.Add(1)
						continue
					}
					parallelLats[idx] = time.Since(t0)
				}
			}()
		}
		wg.Wait()
	}

	// 3. Measure 3-Shard Sequential 2-RTT 2PC Comparator (Phase 1 parallel
	//    StageIntentBatch [1 RTT] followed by Phase 2 synchronous
	//    FinalizeStagingRecord on anchor [2nd RTT]).
	twoPCCount := sampleCount / 2
	if twoPCCount < 12 {
		twoPCCount = 12
	}
	twoPCLats := make([]time.Duration, twoPCCount)
	{
		var seq atomic.Int64
		var wg sync.WaitGroup
		w2 := workers
		if w2 > twoPCCount {
			w2 = twoPCCount
		}
		for w := 0; w < w2; w++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(seq.Add(1) - 1)
					if idx >= twoPCCount {
						return
					}
					k0 := []byte(fmt.Sprintf("s0/twopc-%06d", idx))
					k1 := []byte(fmt.Sprintf("s1/twopc-%06d", idx))
					k2 := []byte(fmt.Sprintf("s2/twopc-%06d", idx))
					val := []byte(fmt.Sprintf("val-2pc-%06d", idx))
					var tid txn.TxnID
					binary.BigEndian.PutUint64(tid[0:8], 0x2bc2bc2bc2bc2bc)
					binary.BigEndian.PutUint64(tid[8:16], uint64(idx+1))
					ts := env.clk.Now()
					rec := txn.TxnRecord{
						ID:            tid,
						AnchorKey:     k0,
						State:         txn.TxnStaging,
						Isolation:     txn.IsolationSerializable,
						Epoch:         1,
						Priority:      100,
						ReadTS:        ts,
						CommitTS:      ts,
						LastHeartbeat: ts,
						Participants:  [][]byte{k0, k1, k2},
					}
					t0 := time.Now()
					var pwg sync.WaitGroup
					perrs := make([]error, 3)
					keys := [][]byte{k0, k1, k2}
					sids := []string{"shard-0", "shard-1", "shard-2"}
					for si := 0; si < 3; si++ {
						si := si
						pwg.Add(1)
						go func() {
							defer pwg.Done()
							rc := rec
							_, perrs[si] = env.rpc.StageIntentBatch(ctx, sids[si], &rc, []txn.WriteIntent{{
								TxnID:         tid,
								AnchorKey:     k0,
								Epoch:         1,
								Priority:      100,
								ProvisionalTS: ts,
								Op:            txn.IntentPut,
								Key:           keys[si],
								Value:         val,
							}}, si == 0)
						}()
					}
					pwg.Wait()
					if perrs[0] != nil || perrs[1] != nil || perrs[2] != nil {
						errCount.Add(1)
						continue
					}
					// Phase 2 (2nd RTT): synchronous commit record finalization.
					if _, ferr := env.rpc.FinalizeStagingRecord(ctx, "shard-0", k0, tid, txn.TxnCommitted, ts, 1); ferr != nil {
						errCount.Add(1)
						continue
					}
					twoPCLats[idx] = time.Since(t0)
					// Clean up intents asynchronously off the timed window.
					for si := 0; si < 3; si++ {
						_ = env.router.ResolveIntentBatch(ctx, sids[si], tid, txn.TxnCommitted, ts, [][]byte{keys[si]})
					}
				}
			}()
		}
		wg.Wait()
	}

	// Drain async intent resolver cleanly before reading final stats & verifying keys.
	env.rpc.setRTT(0)
	env.coord.Close()
	stats := env.coord.Stats()

	// Verify all single-shard and 3-shard parallel-committed keys are durably
	// visible across all 3 shards after async intent resolution.
	verifiedKeys := 0
	readTS := env.clk.Now()
	readMVCC, err := readTS.ToMVCCUint64()
	if err != nil {
		return nil, err
	}
	for idx := 0; idx < sampleCount; idx++ {
		wantPar := []byte(fmt.Sprintf("val-par-%06d", idx))
		for si, pref := range []string{"s0", "s1", "s2"} {
			k := []byte(fmt.Sprintf("%s/par-%06d", pref, idx))
			got, gerr := env.mvccs[si].GetAt(k, readMVCC)
			if gerr != nil || got.State != mvcc.Present || !bytes.Equal(got.Value, wantPar) {
				errCount.Add(1)
			} else {
				verifiedKeys++
			}
		}
	}

	// 4. Multi-Protocol Gateway Smoke Check (real gateway.NewDistributedPGServer
	//    + gateway.NewNativeTxnHandler multi-shard commits).
	gwOK, gwErr := runM4GatewayTxnSmoke(ctx, filepath.Join(workDir, "gw-smoke"))
	if gwErr != nil {
		errCount.Add(1)
	}

	singleSum := ComputeM1LatencySummary(singleLats)
	parallelSum := ComputeM1LatencySummary(parallelLats)
	twoPCSum := ComputeM1LatencySummary(twoPCLats)

	parRatio := 0.0
	twoPCRatio := 0.0
	if singleSum.P50MS > 0 {
		parRatio = parallelSum.P50MS / singleSum.P50MS
		twoPCRatio = twoPCSum.P50MS / singleSum.P50MS
	}

	telemetryValid := singleSum.Count == sampleCount &&
		parallelSum.Count == sampleCount &&
		twoPCSum.Count == twoPCCount &&
		stats.SingleRangeFastPath >= int64(sampleCount) &&
		stats.ParallelCommits >= int64(sampleCount) &&
		stats.AsyncResolved > 0

	gatePassed := telemetryValid &&
		errCount.Load() == 0 &&
		gwOK &&
		verifiedKeys == sampleCount*3 &&
		parRatio <= m4Gate1MaxParallelToSingleRatio &&
		twoPCRatio >= 1.75

	return &M4ParallelCommitResult{
		InjectedRTTMS:             float64(injectedRTT) / float64(time.Millisecond),
		RTTMechanismDisclosure:    "Injected inter-shard consensus RTT via m4LatencyShardRPC wrapper over 3 live treedb.DB + mvcc.Store + txn.IntentStore + txn.TxnCoordinator shards",
		Shards:                    3,
		Concurrency:               workers,
		SingleShardLatency:        singleSum,
		ThreeShardParallelLatency: parallelSum,
		ThreeShardTwoPCLatency:    twoPCSum,
		ParallelToSingleRatio:     parRatio,
		TwoPCToSingleRatio:        twoPCRatio,
		SingleRangeFastPath:       stats.SingleRangeFastPath,
		ParallelCommits:           stats.ParallelCommits,
		AsyncResolved:             stats.AsyncResolved,
		VerifiedKeys:              verifiedKeys,
		GatewaySmokePassed:        gwOK,
		Errors:                    errCount.Load(),
		TelemetryValid:            telemetryValid,
		GatePassed:                gatePassed,
	}, nil
}

func runM4GatewayTxnSmoke(ctx context.Context, dir string) (bool, error) {
	gwEnv, err := buildM4MultiShardEnv(dir, [][]byte{
		[]byte("native/s1/"),
		[]byte("native/s2/"),
		[]byte("sql/accounts/b"),
	}, false, 0, nil)
	if err != nil {
		return false, err
	}
	defer gwEnv.close()

	// NativeWire multi-shard ExecuteBatch across 3 shards (shard-0: native/s0/,
	// shard-1: native/s1/, shard-2: native/s2/).
	nh, err := gateway.NewNativeTxnHandler(gwEnv.coord, map[string]string{
		"orders":  "s0",
		"wallets": "s1",
		"audit":   "s2",
	})
	if err != nil {
		return false, err
	}
	if _, err := nh.ExecuteBatch(ctx, txn.IsolationSerializable, []gateway.NativeTxnOp{
		{Collection: "orders", Key: []byte("ord-1"), Value: []byte(`{"qty":1}`)},
		{Collection: "wallets", Key: []byte("u-1"), Value: []byte(`{"bal":90}`)},
		{Collection: "audit", Key: []byte("log-1"), Value: []byte(`{"ok":true}`)},
	}); err != nil {
		return false, fmt.Errorf("nativewire multi-shard ExecuteBatch: %w", err)
	}

	// PGWire DistributedSQLConnector cross-shard BEGIN -> INSERT -> COMMIT
	// spanning 2 shards (shard-2: sql/accounts/a1, shard-3: sql/accounts/c1).
	pgSrv, sqlDB, err := gateway.NewDistributedPGServer(gwEnv.coord)
	if err != nil {
		return false, err
	}
	defer func() {
		_ = pgSrv.Close()
		_ = sqlDB.Close()
	}()
	if _, err := sqlDB.ExecContext(ctx, `CREATE TABLE accounts (id TEXT PRIMARY KEY, bal INT)`); err != nil {
		return false, fmt.Errorf("pg create table: %w", err)
	}
	sqlTx, err := sqlDB.BeginTx(ctx, nil)
	if err != nil {
		return false, fmt.Errorf("pg begin: %w", err)
	}
	if _, err := sqlTx.ExecContext(ctx, `INSERT INTO accounts (id, bal) VALUES ('a1', 100)`); err != nil {
		_ = sqlTx.Rollback()
		return false, fmt.Errorf("pg insert a1: %w", err)
	}
	if _, err := sqlTx.ExecContext(ctx, `INSERT INTO accounts (id, bal) VALUES ('c1', 200)`); err != nil {
		_ = sqlTx.Rollback()
		return false, fmt.Errorf("pg insert c1: %w", err)
	}
	if err := sqlTx.Commit(); err != nil {
		return false, fmt.Errorf("pg commit: %w", err)
	}
	return true, nil
}

// -----------------------------------------------------------------------------
// Gate M4-G2: High-Contention qty=1 Flash-Sale + Jepsen Elle (rw-reg + append)
// -----------------------------------------------------------------------------

// RunM4FlashSaleElleCell runs (A) high-contention cross-shard qty=1 flash-sale
// transactions (restocked in waves + buyer wallet debits + seller credits)
// verifying 0 double-sells, 0 balance leaks, and 0 deadlocks, followed by (B) a
// Jepsen Elle rw-register + list-append transactional workload injecting live
// range splits, transient shard faults, and HLC clock skew.
func RunM4FlashSaleElleCell(ctx context.Context, cfg M4Config) (*M4FlashSaleElleResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM4Config(cfg); err != nil {
		return nil, err
	}
	concurrency, _, _, targetFlashTxns, targetElleTxns, _, _, _, _, seed := m4ScaleDefaults(cfg)

	workDir, cleanup, err := m4WorkDir(cfg, "m4-g2")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// --- Part A: Cross-Shard qty=1 Flash-Sale ---
	const (
		itemPrice      int64 = 10
		initialBalance int64 = 1_000_000
	)
	numSKUs := 16
	numUsers := 256
	if cfg.Scale == ScaleSmoke {
		numSKUs = 6
		numUsers = 64
	} else if cfg.Scale == ScaleMedium {
		numSKUs = 12
		numUsers = 128
	}

	fsBoundaries := [][]byte{
		[]byte("seller/"),
		[]byte("wallet/a/"),
		[]byte("wallet/b/"),
	}
	fsEnv, err := buildM4MultiShardEnv(filepath.Join(workDir, "flashsale"), fsBoundaries, cfg.FSync, 0, nil)
	if err != nil {
		return nil, err
	}
	defer fsEnv.close()

	skuKey := func(i int) []byte { return []byte(fmt.Sprintf("inv/sku-%03d", i)) }
	sellerKey := func(i int) []byte { return []byte(fmt.Sprintf("seller/s-%03d", i)) }
	walletKey := func(u int) []byte {
		if u%2 == 0 {
			return []byte(fmt.Sprintf("wallet/a/u-%04d", u))
		}
		return []byte(fmt.Sprintf("wallet/b/u-%04d", u))
	}
	encodeI64 := func(v int64) []byte {
		var buf [8]byte
		binary.BigEndian.PutUint64(buf[:], uint64(v))
		return buf[:]
	}
	decodeI64 := func(b []byte) (int64, error) {
		if len(b) != 8 {
			return 0, fmt.Errorf("invalid int64 len=%d", len(b))
		}
		return int64(binary.BigEndian.Uint64(b)), nil
	}

	// Seed initial stock (qty=1 per SKU), zero seller buckets, and buyer wallets.
	seedTS := fsEnv.clk.Now()
	seedMVCC, err := seedTS.ToMVCCUint64()
	if err != nil {
		return nil, err
	}
	commitMode := mvcc.CommitRelaxed
	if cfg.FSync {
		commitMode = mvcc.CommitDurable
	}
	{
		invMuts := make([]mvcc.Mutation, 0, numSKUs)
		sellerMuts := make([]mvcc.Mutation, 0, numSKUs)
		for i := 0; i < numSKUs; i++ {
			invMuts = append(invMuts, mvcc.Mutation{Key: skuKey(i), Value: encodeI64(1)})
			sellerMuts = append(sellerMuts, mvcc.Mutation{Key: sellerKey(i), Value: encodeI64(0)})
		}
		walletAMuts := make([]mvcc.Mutation, 0, numUsers/2+1)
		walletBMuts := make([]mvcc.Mutation, 0, numUsers/2+1)
		for u := 0; u < numUsers; u++ {
			m := mvcc.Mutation{Key: walletKey(u), Value: encodeI64(initialBalance)}
			if u%2 == 0 {
				walletAMuts = append(walletAMuts, m)
			} else {
				walletBMuts = append(walletBMuts, m)
			}
		}
		if err := fsEnv.mvccs[0].CommitAt(seedMVCC, invMuts, commitMode); err != nil {
			return nil, fmt.Errorf("seed inv: %w", err)
		}
		if err := fsEnv.mvccs[1].CommitAt(seedMVCC, sellerMuts, commitMode); err != nil {
			return nil, fmt.Errorf("seed seller: %w", err)
		}
		if err := fsEnv.mvccs[2].CommitAt(seedMVCC, walletAMuts, commitMode); err != nil {
			return nil, fmt.Errorf("seed wallet/a: %w", err)
		}
		if err := fsEnv.mvccs[3].CommitAt(seedMVCC, walletBMuts, commitMode); err != nil {
			return nil, fmt.Errorf("seed wallet/b: %w", err)
		}
	}

	var (
		attemptedTxns   atomic.Int64
		soldCount       atomic.Int64
		restockedCount  atomic.Int64
		outOfStockCount atomic.Int64
		conflictAborts  atomic.Int64
		deadlocks       atomic.Int64
		fatalErrors     atomic.Int64
	)

	// Cap retained latency samples so 100k txns don't allocate huge slices while
	// preserving full statistical fidelity via deterministic stride sampling.
	latStride := int64(1)
	if targetFlashTxns > 20_000 {
		latStride = int64(targetFlashTxns / 20_000)
	}
	perWorkerLats := make([][]time.Duration, concurrency)

	fsStart := time.Now()
	{
		var wg sync.WaitGroup
		for w := 0; w < concurrency; w++ {
			w := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				rng := mrand.New(mrand.NewSource(seed + int64(w)*7919))
				localLats := make([]time.Duration, 0, 512)
				for {
					if ctx.Err() != nil {
						return
					}
					seq := attemptedTxns.Add(1)
					if seq > int64(targetFlashTxns) {
						attemptedTxns.Add(-1)
						break
					}

					sIdx := rng.Intn(numSKUs)
					uIdx := rng.Intn(numUsers)
					kInv := skuKey(sIdx)
					kWal := walletKey(uIdx)
					kSel := sellerKey(sIdx)

					t0 := time.Now()
					opCtx, opCancel := context.WithTimeout(ctx, 5*time.Second)
					tx := fsEnv.coord.Begin(txn.IsolationSerializable)
					rawQty, ok, gerr := tx.GetForUpdate(opCtx, kInv)
					if gerr != nil {
						_ = tx.Abort(opCtx)
						opCancel()
						if errors.Is(gerr, context.DeadlineExceeded) && ctx.Err() == nil {
							deadlocks.Add(1)
						} else if txn.IsRetryableConflict(gerr) {
							conflictAborts.Add(1)
						} else if ctx.Err() == nil {
							fatalErrors.Add(1)
						}
						continue
					}
					if !ok {
						_ = tx.Abort(opCtx)
						opCancel()
						fatalErrors.Add(1)
						continue
					}
					qty, derr := decodeI64(rawQty)
					if derr != nil {
						_ = tx.Abort(opCtx)
						opCancel()
						fatalErrors.Add(1)
						continue
					}

					if qty <= 0 {
						// Out of stock: abort purchase cleanly, then attempt transactional
						// restock wave setting qty = 1 iff still 0.
						_ = tx.Abort(opCtx)
						outOfStockCount.Add(1)

						rtx := fsEnv.coord.Begin(txn.IsolationSerializable)
						rq, rok, rerr := rtx.GetForUpdate(opCtx, kInv)
						if rerr == nil && rok {
							curQ, cderr := decodeI64(rq)
							if cderr == nil && curQ == 0 {
								if perr := rtx.Put(kInv, encodeI64(1)); perr == nil {
									if cerr := rtx.Commit(opCtx); cerr == nil {
										restockedCount.Add(1)
									} else if errors.Is(cerr, context.DeadlineExceeded) && ctx.Err() == nil {
										deadlocks.Add(1)
									} else if txn.IsRetryableConflict(cerr) {
										conflictAborts.Add(1)
									} else if ctx.Err() == nil {
										fatalErrors.Add(1)
									}
								} else {
									_ = rtx.Abort(opCtx)
								}
							} else {
								_ = rtx.Abort(opCtx)
							}
						} else {
							_ = rtx.Abort(opCtx)
							if rerr != nil {
								if errors.Is(rerr, context.DeadlineExceeded) && ctx.Err() == nil {
									deadlocks.Add(1)
								} else if txn.IsRetryableConflict(rerr) {
									conflictAborts.Add(1)
								} else if ctx.Err() == nil {
									fatalErrors.Add(1)
								}
							} else if !rok && ctx.Err() == nil {
								fatalErrors.Add(1)
							}
						}
						opCancel()
						if seq%latStride == 0 {
							localLats = append(localLats, time.Since(t0))
						}
						continue
					}

					rawBal, wok, werr := tx.Get(opCtx, kWal)
					if werr != nil || !wok {
						_ = tx.Abort(opCtx)
						opCancel()
						if errors.Is(werr, context.DeadlineExceeded) && ctx.Err() == nil {
							deadlocks.Add(1)
						} else if werr != nil && txn.IsRetryableConflict(werr) {
							conflictAborts.Add(1)
						} else if ctx.Err() == nil {
							fatalErrors.Add(1)
						}
						continue
					}
					rawRev, sok, serr := tx.Get(opCtx, kSel)
					if serr != nil || !sok {
						_ = tx.Abort(opCtx)
						opCancel()
						if errors.Is(serr, context.DeadlineExceeded) && ctx.Err() == nil {
							deadlocks.Add(1)
						} else if serr != nil && txn.IsRetryableConflict(serr) {
							conflictAborts.Add(1)
						} else if ctx.Err() == nil {
							fatalErrors.Add(1)
						}
						continue
					}
					bal, bderr := decodeI64(rawBal)
					rev, rderr := decodeI64(rawRev)
					if bderr != nil || rderr != nil || bal < itemPrice {
						_ = tx.Abort(opCtx)
						opCancel()
						if bderr != nil || rderr != nil {
							fatalErrors.Add(1)
						}
						continue
					}
					if err := tx.Put(kInv, encodeI64(qty-1)); err != nil {
						_ = tx.Abort(opCtx)
						opCancel()
						fatalErrors.Add(1)
						continue
					}
					if err := tx.Put(kWal, encodeI64(bal-itemPrice)); err != nil {
						_ = tx.Abort(opCtx)
						opCancel()
						fatalErrors.Add(1)
						continue
					}
					if err := tx.Put(kSel, encodeI64(rev+itemPrice)); err != nil {
						_ = tx.Abort(opCtx)
						opCancel()
						fatalErrors.Add(1)
						continue
					}
					if cerr := tx.Commit(opCtx); cerr != nil {
						opCancel()
						if errors.Is(cerr, context.DeadlineExceeded) && ctx.Err() == nil {
							deadlocks.Add(1)
						} else if txn.IsRetryableConflict(cerr) {
							conflictAborts.Add(1)
						} else if ctx.Err() == nil {
							fatalErrors.Add(1)
						}
						continue
					}
					opCancel()
					soldCount.Add(1)
					if seq%latStride == 0 {
						localLats = append(localLats, time.Since(t0))
					}
				}
				perWorkerLats[w] = localLats
			}()
		}
		wg.Wait()
	}
	fsElapsed := time.Since(fsStart)

	// Drain async resolver cleanly before final authoritative conservation audit.
	fsEnv.coord.Close()
	fsStats := fsEnv.coord.Stats()

	allLats := make([]time.Duration, 0, 2048)
	for _, s := range perWorkerLats {
		allLats = append(allLats, s...)
	}

	// Read every SKU, wallet, and seller bucket from authoritative MVCC state.
	verifyTS := fsEnv.clk.Now()
	verifyMVCC, err := verifyTS.ToMVCCUint64()
	if err != nil {
		return nil, err
	}
	var (
		remainingStock int64
		minQty         int64 = math.MaxInt64
		maxQty         int64 = math.MinInt64
		totalSellerRev int64
		totalBuyerBal  int64
	)
	for i := 0; i < numSKUs; i++ {
		got, gerr := fsEnv.mvccs[0].GetAt(skuKey(i), verifyMVCC)
		if gerr != nil || got.State != mvcc.Present {
			return nil, fmt.Errorf("verify sku-%03d: state=%v err=%v", i, got.State, gerr)
		}
		q, derr := decodeI64(got.Value)
		if derr != nil {
			return nil, derr
		}
		remainingStock += q
		if q < minQty {
			minQty = q
		}
		if q > maxQty {
			maxQty = q
		}

		sgot, sgerr := fsEnv.mvccs[1].GetAt(sellerKey(i), verifyMVCC)
		if sgerr != nil || sgot.State != mvcc.Present {
			return nil, fmt.Errorf("verify seller-%03d: state=%v err=%v", i, sgot.State, sgerr)
		}
		r, rderr := decodeI64(sgot.Value)
		if rderr != nil {
			return nil, rderr
		}
		totalSellerRev += r
	}
	for u := 0; u < numUsers; u++ {
		shardIdx := 2
		if u%2 != 0 {
			shardIdx = 3
		}
		got, gerr := fsEnv.mvccs[shardIdx].GetAt(walletKey(u), verifyMVCC)
		if gerr != nil || got.State != mvcc.Present {
			return nil, fmt.Errorf("verify wallet-%04d: state=%v err=%v", u, got.State, gerr)
		}
		b, bderr := decodeI64(got.Value)
		if bderr != nil {
			return nil, bderr
		}
		totalBuyerBal += b
	}

	initialStock := int64(numSKUs)
	initialMoney := int64(numUsers) * initialBalance
	conservation := M4FlashSaleConservation{
		InitialStock:        initialStock,
		RestockedStock:      restockedCount.Load(),
		SoldCount:           soldCount.Load(),
		FinalRemainingStock: remainingStock,
		MinSKUQty:           minQty,
		MaxSKUQty:           maxQty,
		ItemPrice:           itemPrice,
		InitialTotalMoney:   initialMoney,
		FinalBuyerWallets:   totalBuyerBal,
		FinalSellerRevenue:  totalSellerRev,
	}
	conservationErr := ValidateM4FlashSaleConservation(conservation)
	conservationPassed := conservationErr == nil

	expectedSold := initialStock + restockedCount.Load() - remainingStock
	doubleSells := soldCount.Load() - expectedSold
	if doubleSells < 0 {
		doubleSells = -doubleSells
	}
	if minQty < 0 && doubleSells == 0 {
		doubleSells = -minQty
	}
	balanceLeaks := initialMoney - (totalBuyerBal + totalSellerRev)
	if balanceLeaks < 0 {
		balanceLeaks = -balanceLeaks
	}

	// --- Part B: Jepsen Elle (rw-register + list-append) with Nemesis ---
	elleRes, err := runM4ElleNemesisWorkload(ctx, filepath.Join(workDir, "elle"), cfg, targetElleTxns, seed)
	if err != nil {
		return nil, fmt.Errorf("m4 elle workload: %w", err)
	}

	opsPerSec := 0.0
	if fsElapsed > 0 {
		opsPerSec = float64(attemptedTxns.Load()) / fsElapsed.Seconds()
	}

	telemetryValid := attemptedTxns.Load() >= int64(targetFlashTxns) &&
		soldCount.Load() > 0 &&
		elleRes.committedTxns > 0 &&
		elleRes.nemesisEvents > 0 &&
		elleRes.nemesisDuringWorkload > 0

	gatePassed := telemetryValid &&
		conservationPassed &&
		doubleSells == 0 &&
		balanceLeaks == 0 &&
		deadlocks.Load() == 0 &&
		fatalErrors.Load() == 0 &&
		len(elleRes.anomalies) == 0

	details := make([]string, 0, len(elleRes.anomalies))
	for _, a := range elleRes.anomalies {
		details = append(details, fmt.Sprintf("%s: %s", a.Kind, a.Detail))
	}

	return &M4FlashSaleElleResult{
		Shards:                    4,
		SKUs:                      numSKUs,
		Users:                     numUsers,
		Concurrency:               concurrency,
		AttemptedTxns:             attemptedTxns.Load(),
		SoldCount:                 soldCount.Load(),
		RestockedCount:            restockedCount.Load(),
		OutOfStockCount:           outOfStockCount.Load(),
		ConflictAborts:            conflictAborts.Load(),
		Deadlocks:                 deadlocks.Load(),
		FatalErrors:               fatalErrors.Load(),
		DoubleSells:               doubleSells,
		BalanceLeaks:              balanceLeaks,
		FlashSaleOpsPerSec:        opsPerSec,
		FlashSaleLatency:          ComputeM1LatencySummary(allLats),
		Conservation:              conservation,
		ConservationPassed:        conservationPassed,
		ElleAttemptedTxns:         elleRes.attemptedTxns,
		ElleCommittedTxns:         elleRes.committedTxns,
		ElleAmbiguousTxns:         elleRes.ambiguousTxns,
		ElleNemesisEvents:         elleRes.nemesisEvents,
		ElleNemesisDuringWorkload: elleRes.nemesisDuringWorkload,
		ElleSplitsExecuted:        elleRes.splitsExecuted,
		ElleClockSkews:            elleRes.clockSkews,
		ElleAnomalies:             len(elleRes.anomalies),
		ElleAnomalyDetails:        details,
		ElleEDNPath:               elleRes.ednPath,
		EllePassed:                len(elleRes.anomalies) == 0,
		ParallelCommits:           fsStats.ParallelCommits,
		SingleRangeFastPath:       fsStats.SingleRangeFastPath,
		AsyncResolved:             fsStats.AsyncResolved,
		TelemetryValid:            telemetryValid,
		GatePassed:                gatePassed,
	}, nil
}

type m4ElleRunSummary struct {
	attemptedTxns         int
	committedTxns         int
	ambiguousTxns         int
	nemesisEvents         int
	nemesisDuringWorkload int
	splitsExecuted        int
	clockSkews            int
	anomalies             []M4ElleAnomaly
	ednPath               string
}

func runM4ElleNemesisWorkload(ctx context.Context, dir string, cfg M4Config, targetTxns int, seed int64) (*m4ElleRunSummary, error) {
	prof := treedb.ProfileFast
	if cfg.FSync {
		prof = treedb.ProfileDurable
	}
	db, err := treedb.Open(treedb.OptionsFor(prof, filepath.Join(dir, "db")))
	if err != nil {
		return nil, err
	}
	defer func() { _ = db.Close() }()

	mvccStore := mvcc.New(db)
	skewSrc := &m4SkewClockSource{}
	clk, err := hlc.NewClock(hlc.Config{
		Source:    skewSrc,
		MaxOffset: 250 * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}

	router := txn.NewLocalShardRouter(nil)
	rpc := newM4LatencyShardRPC(router, 0)
	newStore := func(sid string) (*txn.IntentStore, error) {
		return txn.NewIntentStore(txn.IntentStoreConfig{
			DB:      db,
			MVCC:    mvccStore,
			Clock:   clk,
			Durable: cfg.FSync,
			PushTxnFunc: func(ctx context.Context, pusher *txn.TxnRecord, targetAnchor []byte, targetID txn.TxnID, now hlc.Timestamp, ttl time.Duration) (txn.TxnRecord, error) {
				tsid, rerr := router.RouteKey(targetAnchor)
				if rerr != nil {
					return txn.TxnRecord{}, rerr
				}
				return rpc.PushTxnRecord(ctx, tsid, pusher, targetAnchor, targetID, now, ttl)
			},
			OwnsAnchorFunc: func(anchorKey []byte) bool {
				tsid, rerr := router.RouteKey(anchorKey)
				return rerr == nil && tsid == sid
			},
		})
	}

	boundaries := [][]byte{[]byte("l/2"), []byte("r/0"), []byte("r/2")}
	specs := make([]txn.LocalRangeSpec, 0, len(boundaries)+1)
	for i := 0; i <= len(boundaries); i++ {
		var start, end []byte
		if i > 0 {
			start = boundaries[i-1]
		}
		if i < len(boundaries) {
			end = boundaries[i]
		}
		sid := fmt.Sprintf("elle-%d", i)
		st, err := newStore(sid)
		if err != nil {
			return nil, err
		}
		specs = append(specs, txn.LocalRangeSpec{ID: sid, Start: start, End: end, Store: st})
	}
	if err := router.SetRanges(specs); err != nil {
		return nil, err
	}

	coord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{
		RPC:            rpc,
		Clock:          clk,
		MaxClockOffset: 250 * time.Millisecond,
	})
	if err != nil {
		return nil, err
	}
	defer coord.Close()

	listKeys := []string{"l/0", "l/1", "l/2", "l/3"}
	regKeys := []string{"r/0", "r/1", "r/2", "r/3"}

	encodeList := func(vals []int) []byte {
		buf := make([]byte, len(vals)*4)
		for i, v := range vals {
			binary.BigEndian.PutUint32(buf[i*4:], uint32(v))
		}
		return buf
	}
	decodeList := func(b []byte) []int {
		n := len(b) / 4
		out := make([]int, n)
		for i := 0; i < n; i++ {
			out[i] = int(binary.BigEndian.Uint32(b[i*4:]))
		}
		return out
	}
	encodeReg := func(v int) []byte {
		var buf [4]byte
		binary.BigEndian.PutUint32(buf[:], uint32(v))
		return buf[:]
	}
	decodeReg := func(b []byte) int {
		if len(b) < 4 {
			return 0
		}
		return int(binary.BigEndian.Uint32(b[:4]))
	}

	workers := 8
	if cfg.Scale == ScaleFull {
		workers = 16
	}
	var (
		nextVal           atomic.Int64
		attempted         atomic.Int64
		completed         atomic.Int64
		txnSeq            atomic.Int64
		histMu            sync.Mutex
		history           = make([]M4ElleTxn, 0, targetTxns+16)
		nemEvents         = make([]NemesisEvent, 0, 16)
		nemDuringWorkload atomic.Int64
		splits            atomic.Int64
		skews             atomic.Int64
	)

	// Stage gates synchronize nemesis actions with active workload slots so
	// splits, HLC skew, and transient shard faults genuinely overlap running
	// transactions without ever deadlocking even on small smoke runs:
	//   slots 1..s1      : free -> satisfy completed >= s1 -> triggers Stage 1 & 2
	//   slots s1+1..s2   : wait stage1Started -> satisfy completed >= s2 -> triggers Stage 3
	//   slots s2+1..s3   : wait stage2Done    -> run under +40ms HLC skew -> satisfy completed >= s3 -> triggers Stage 4
	//   slots s3+1..s4   : wait stage3Started -> run during/after elle-2 fault
	//   slots s4+1..N    : wait stage4Started -> run during/after elle-2 split & recovery
	var s1, s2, s3, s4 int64
	if targetTxns >= 5 {
		s1 = int64(targetTxns) / 5
		s2 = int64(targetTxns) * 2 / 5
		s3 = int64(targetTxns) * 3 / 5
		s4 = int64(targetTxns) * 4 / 5
	}
	stage1Started := make(chan struct{})
	stage2Done := make(chan struct{})
	stage3Started := make(chan struct{})
	stage4Started := make(chan struct{})
	progressCh := make(chan struct{}, 1)
	notifyProgress := func() {
		select {
		case progressCh <- struct{}{}:
		default:
		}
	}
	var closeS1, closeS2, closeS3, closeS4 sync.Once
	releaseS1 := func() { closeS1.Do(func() { close(stage1Started) }) }
	releaseS2 := func() { closeS2.Do(func() { close(stage2Done) }) }
	releaseS3 := func() { closeS3.Do(func() { close(stage3Started) }) }
	releaseS4 := func() { closeS4.Do(func() { close(stage4Started) }) }

	nemCtx, nemCancel := context.WithCancel(ctx)
	var nemWG sync.WaitGroup
	nemWG.Add(1)
	go func() {
		defer nemWG.Done()
		defer releaseS1()
		defer releaseS2()
		defer releaseS3()
		defer releaseS4()

		recordNem := func(action, phase, detail string) {
			if attempted.Load() > 0 && completed.Load() < int64(targetTxns) {
				nemDuringWorkload.Add(1)
			}
			histMu.Lock()
			nemEvents = append(nemEvents, NemesisEvent{
				TimeNS: time.Now().UnixNano(),
				Action: action,
				Phase:  phase,
				Detail: detail,
			})
			histMu.Unlock()
		}
		waitCompleted := func(target int64) bool {
			if target <= 0 {
				return true
			}
			for completed.Load() < target {
				t := time.NewTimer(2 * time.Millisecond)
				select {
				case <-progressCh:
					t.Stop()
				case <-t.C:
				case <-nemCtx.Done():
					t.Stop()
					return false
				}
			}
			return true
		}

		// 1. Live Range Split mid-txn on elle-0 at "l/1" (at ~20% completed).
		if !waitCompleted(s1) {
			return
		}
		recordNem("range-split", "start", "split elle-0 at l/1")
		releaseS1()
		if ls, err := newStore("elle-0L"); err == nil {
			if rs, err := newStore("elle-0R"); err == nil {
				if router.SplitRange("elle-0", []byte("l/1"), "elle-0L", ls, "elle-0R", rs) {
					splits.Add(1)
				}
			}
		}
		recordNem("range-split", "stop", "split elle-0 complete")

		// 2. HLC Clock Skew forward (+40ms within 250ms MaxOffset) active across slots s2+1..s3.
		recordNem("clock-skew", "start", "+40ms HLC offset")
		skewSrc.skewNS.Store(int64(40 * time.Millisecond))
		skews.Add(1)
		releaseS2()

		// 3. Brief transient leader-transfer / range-split routing fault at ~40% completed.
		if !waitCompleted(s2) {
			skewSrc.skewNS.Store(0)
			return
		}
		recordNem("leader-transfer", "start", "transient ErrRangeSplit on elle-2")
		rpc.setFault("elle-2", txn.ErrRangeSplit)
		releaseS3()
		tFault := time.NewTimer(5 * time.Millisecond)
		select {
		case <-tFault.C:
		case <-nemCtx.Done():
			tFault.Stop()
			rpc.setFault("", nil)
			skewSrc.skewNS.Store(0)
			return
		}
		rpc.setFault("", nil)
		recordNem("leader-transfer", "stop", "elle-2 recovered")

		// 4. Second live Range Split on elle-2 at "r/1" + clock skew settle at ~60% completed.
		if !waitCompleted(s3) {
			skewSrc.skewNS.Store(0)
			return
		}
		recordNem("range-split", "start", "split elle-2 at r/1")
		releaseS4()
		if ls, err := newStore("elle-2L"); err == nil {
			if rs, err := newStore("elle-2R"); err == nil {
				if router.SplitRange("elle-2", []byte("r/1"), "elle-2L", ls, "elle-2R", rs) {
					splits.Add(1)
				}
			}
		}
		recordNem("range-split", "stop", "split elle-2 complete")
		skewSrc.skewNS.Store(0)
		recordNem("clock-skew", "stop", "clock skew reset")
	}()

	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		w := w
		wg.Add(1)
		go func() {
			defer wg.Done()
			rng := mrand.New(mrand.NewSource(seed + 10007 + int64(w)*997))
			waitGate := func(ch <-chan struct{}) bool {
				select {
				case <-ch:
					return true
				case <-ctx.Done():
					return false
				}
			}
			for {
				if ctx.Err() != nil {
					return
				}
				slot := attempted.Add(1)
				if slot > int64(targetTxns) {
					attempted.Add(-1)
					return
				}
				if s4 > 0 {
					switch {
					case slot > s4:
						if !waitGate(stage4Started) {
							return
						}
					case slot > s3:
						if !waitGate(stage3Started) {
							return
						}
					case slot > s2:
						if !waitGate(stage2Done) {
							return
						}
					case slot > s1:
						if !waitGate(stage1Started) {
							return
						}
					}
				}

				startNS := time.Now().UnixNano()
				tx := coord.Begin(txn.IsolationSerializable)
				ops := make([]M4ElleOp, 0, 4)
				aborted := false
				ambiguous := false

				// Execute 2..4 mixed list-append & rw-register ops across multiple keys/shards.
				nOps := 2 + rng.Intn(3)
				opCtx, opCancel := context.WithTimeout(ctx, 5*time.Second)
				for oi := 0; oi < nOps; oi++ {
					choice := rng.Intn(4)
					switch choice {
					case 0: // read list
						k := listKeys[rng.Intn(len(listKeys))]
						raw, found, gerr := tx.Get(opCtx, []byte(k))
						if gerr != nil {
							aborted = true
							break
						}
						var obs []int
						if found {
							obs = decodeList(raw)
						}
						ops = append(ops, M4ElleOp{Kind: M4ElleReadList, Key: k, ObservedList: obs})
					case 1: // append list (read-modify-write inside SSI txn)
						k := listKeys[rng.Intn(len(listKeys))]
						raw, found, gerr := tx.GetForUpdate(opCtx, []byte(k))
						if gerr != nil {
							aborted = true
							break
						}
						var cur []int
						if found {
							cur = decodeList(raw)
						}
						v := int(nextVal.Add(1))
						cur = append(cur, v)
						if perr := tx.Put([]byte(k), encodeList(cur)); perr != nil {
							aborted = true
							break
						}
						ops = append(ops, M4ElleOp{Kind: M4ElleAppend, Key: k, Val: v})
					case 2: // read register
						k := regKeys[rng.Intn(len(regKeys))]
						raw, found, gerr := tx.Get(opCtx, []byte(k))
						if gerr != nil {
							aborted = true
							break
						}
						op := M4ElleOp{Kind: M4ElleReadReg, Key: k}
						if found && len(raw) >= 4 {
							op.HasObservedReg = true
							op.ObservedReg = decodeReg(raw)
						}
						ops = append(ops, op)
					case 3: // write register
						k := regKeys[rng.Intn(len(regKeys))]
						v := int(nextVal.Add(1))
						if perr := tx.Put([]byte(k), encodeReg(v)); perr != nil {
							aborted = true
							break
						}
						ops = append(ops, M4ElleOp{Kind: M4ElleWriteReg, Key: k, Val: v})
					}
					if aborted {
						break
					}
				}

				committed := false
				if aborted {
					_ = tx.Abort(opCtx)
				} else {
					cerr := tx.Commit(opCtx)
					if cerr == nil {
						committed = true
					} else if !txn.IsRetryableConflict(cerr) && !errors.Is(cerr, txn.ErrTxnAborted) && !errors.Is(cerr, txn.ErrRangeSplit) {
						ambiguous = true
					}
				}
				opCancel()
				endNS := time.Now().UnixNano()
				if endNS < startNS {
					endNS = startNS
				}

				if len(ops) > 0 {
					rec := M4ElleTxn{
						TxnID:     txnSeq.Add(1),
						ClientID:  w,
						StartNS:   startNS,
						EndNS:     endNS,
						Committed: committed,
						Ambiguous: ambiguous,
						Ops:       ops,
					}
					histMu.Lock()
					history = append(history, rec)
					histMu.Unlock()
				}
				completed.Add(1)
				notifyProgress()
			}
		}()
	}
	wg.Wait()
	nemCancel()
	nemWG.Wait()
	rpc.setFault("", nil)
	skewSrc.skewNS.Store(0)

	// Count committed/ambiguous workload transactions BEFORE appending the
	// final read-only audit txn so 0 workload commits can never pass Gate M4-G2.
	workloadAttempted := len(history)
	committedCnt, ambigCnt := 0, 0
	for _, tx := range history {
		if tx.Committed {
			committedCnt++
		} else if tx.Ambiguous {
			ambigCnt++
		}
	}

	// Final authoritative read-all transaction so CheckM4ElleHistory always sees
	// the complete final list for every list key (verifying 0 lost appends!).
	finalStart := time.Now().UnixNano()
	finalTx := coord.BeginReadOnly(txn.IsolationSerializable)
	finalOps := make([]M4ElleOp, 0, len(listKeys)+len(regKeys))
	for _, k := range listKeys {
		raw, found, gerr := finalTx.Get(ctx, []byte(k))
		if gerr != nil {
			_ = finalTx.Abort(ctx)
			return nil, fmt.Errorf("elle final read %s: %w", k, gerr)
		}
		var obs []int
		if found {
			obs = decodeList(raw)
		}
		finalOps = append(finalOps, M4ElleOp{Kind: M4ElleReadList, Key: k, ObservedList: obs})
	}
	for _, k := range regKeys {
		raw, found, gerr := finalTx.Get(ctx, []byte(k))
		if gerr != nil {
			_ = finalTx.Abort(ctx)
			return nil, fmt.Errorf("elle final read %s: %w", k, gerr)
		}
		op := M4ElleOp{Kind: M4ElleReadReg, Key: k}
		if found && len(raw) >= 4 {
			op.HasObservedReg = true
			op.ObservedReg = decodeReg(raw)
		}
		finalOps = append(finalOps, op)
	}
	if err := finalTx.Commit(ctx); err != nil {
		return nil, fmt.Errorf("elle final commit: %w", err)
	}
	finalEnd := time.Now().UnixNano()
	history = append(history, M4ElleTxn{
		TxnID:      txnSeq.Add(1),
		ClientID:   workers,
		StartNS:    finalStart,
		EndNS:      finalEnd,
		Committed:  true,
		FinalAudit: true,
		Ops:        finalOps,
	})

	anomalies := CheckM4ElleHistory(history, true)

	ednPath := ResolveM4ElleEDNPath(cfg.ElleEDNPath)
	if ednPath != "" {
		if err := WriteM4ElleEDNFile(ednPath, history, nemEvents); err != nil {
			return nil, fmt.Errorf("write elle edn %q: %w", ednPath, err)
		}
	}

	return &m4ElleRunSummary{
		attemptedTxns:         workloadAttempted,
		committedTxns:         committedCnt,
		ambiguousTxns:         ambigCnt,
		nemesisEvents:         len(nemEvents),
		nemesisDuringWorkload: int(nemDuringWorkload.Load()),
		splitsExecuted:        int(splits.Load()),
		clockSkews:            int(skews.Load()),
		anomalies:             anomalies,
		ednPath:               ednPath,
	}, nil
}

// -----------------------------------------------------------------------------
// Gate M4-G3: SI vs SSI Throughput & Read-Refresh Unlock
// -----------------------------------------------------------------------------

// RunM4SIVsSSICell executes matched read-heavy (8 reads + 2 writes across 4
// shards) workloads with concurrent ReadTSCache-pushing readers under both
// IsolationSerializable (SSI) and IsolationSnapshot (SI), verifying that SI
// executes 0 read-refresh RPCs and achieves >= 1.20x higher throughput.
func RunM4SIVsSSICell(ctx context.Context, cfg M4Config) (*M4SIVsSSIResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM4Config(cfg); err != nil {
		return nil, err
	}
	concurrency, dur, _, _, _, _, _, _, _, seed := m4ScaleDefaults(cfg)

	workDir, cleanup, err := m4WorkDir(cfg, "m4-g3")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	const (
		numShards    = 4
		readsPerTxn  = 8
		writesPerTxn = 2
		keysPerShard = 48
		intraAZRTT   = 2 * time.Millisecond
	)

	wCount := concurrency
	if wCount > 32 {
		wCount = 32
	}
	bgReadersPerShard := 8
	if wCount <= 16 {
		bgReadersPerShard = 4
	}
	if bgReadersPerShard > wCount {
		bgReadersPerShard = wCount
	}

	runArm := func(name string, iso txn.IsolationLevel) (committed int64, opsPerSec float64, refreshRPCs, serAborts, errs int64, lat M1LatencySummary, err error) {
		armDir := filepath.Join(workDir, name)
		boundaries := [][]byte{[]byte("s1/"), []byte("s2/"), []byte("s3/")}
		env, err := buildM4MultiShardEnv(armDir, boundaries, cfg.FSync, intraAZRTT, nil)
		if err != nil {
			return 0, 0, 0, 0, 0, M1LatencySummary{}, err
		}
		defer env.close()

		// Seed keysPerShard read keys + wCount write-target keys per shard.
		seedTS := env.clk.Now()
		seedMVCC, err := seedTS.ToMVCCUint64()
		if err != nil {
			return 0, 0, 0, 0, 0, M1LatencySummary{}, err
		}
		for s := 0; s < numShards; s++ {
			muts := make([]mvcc.Mutation, 0, keysPerShard+wCount)
			for k := 0; k < keysPerShard; k++ {
				muts = append(muts, mvcc.Mutation{
					Key:   []byte(fmt.Sprintf("s%d/r-%03d", s, k)),
					Value: []byte("read-init"),
				})
			}
			for k := 0; k < wCount; k++ {
				muts = append(muts, mvcc.Mutation{
					Key:   []byte(fmt.Sprintf("s%d/w-%03d", s, k)),
					Value: []byte("write-init"),
				})
			}
			if err := env.mvccs[s].CommitAt(seedMVCC, muts, mvcc.CommitRelaxed); err != nil {
				return 0, 0, 0, 0, 0, M1LatencySummary{}, err
			}
		}

		// Separate TxnCoordinator for background traffic (sharing the exact same
		// shards/RPC/clock) so env.coord.Stats() isolates foreground RefreshRPCs
		// and SerializationAborts cleanly.
		bgCoord, err := txn.NewTxnCoordinator(txn.CoordinatorConfig{
			RPC:   env.rpc,
			Clock: env.clk,
		})
		if err != nil {
			return 0, 0, 0, 0, 0, M1LatencySummary{}, err
		}
		defer bgCoord.Close()

		bgCtx, bgCancel := context.WithCancel(ctx)
		var bgWG sync.WaitGroup
		var bgReadyReaders atomic.Int64
		bgReadyTarget := int64(numShards * bgReadersPerShard)
		// Point-read hot write keys across each shard (covering disjoint slices
		// of wCount) so each write key's ReadTSCache advances faster than a
		// foreground 8R+2W txn, reliably exercising pushed commit timestamps via
		// AcquirePoint without LatchManager.AcquireSpan convoys.
		for s := 0; s < numShards; s++ {
			for r := 0; r < bgReadersPerShard; r++ {
				s, r := s, r
				bgWG.Add(1)
				go func() {
					defer bgWG.Done()
					firstCycle := true
					for bgCtx.Err() == nil {
						rtx := bgCoord.BeginReadOnly(txn.IsolationSerializable)
						for w := r; w < wCount && bgCtx.Err() == nil; w += bgReadersPerShard {
							wk := []byte(fmt.Sprintf("s%d/w-%03d", s, w))
							_, _, _ = rtx.Get(bgCtx, wk)
						}
						_ = rtx.Commit(bgCtx)
						if firstCycle {
							firstCycle = false
							bgReadyReaders.Add(1)
						}
					}
				}()
			}
		}
		for s := 0; s < numShards; s++ {
			s := s
			bgWG.Add(1)
			go func() {
				defer bgWG.Done()
				rng := mrand.New(mrand.NewSource(seed + 700 + int64(s)))
				val := []byte("bg-upd")
				for bgCtx.Err() == nil {
					wtx := bgCoord.Begin(txn.IsolationSnapshot)
					rk := []byte(fmt.Sprintf("s%d/r-%03d", s, rng.Intn(keysPerShard)))
					_ = wtx.Put(rk, val)
					_ = wtx.Commit(bgCtx)
					t := time.NewTimer(1 * time.Millisecond)
					select {
					case <-t.C:
					case <-bgCtx.Done():
						t.Stop()
						return
					}
				}
			}()
		}

		// Deterministically wait for every background reader shard slice to
		// complete at least 1 ReadTSCache population cycle before tick 0 so
		// slow/2-vCPU -race runners never measure a cold ReadTSCache.
		warmDeadline := time.Now().Add(2 * time.Second)
		for bgReadyReaders.Load() < bgReadyTarget && time.Now().Before(warmDeadline) {
			t := time.NewTimer(5 * time.Millisecond)
			select {
			case <-t.C:
			case <-ctx.Done():
				t.Stop()
				bgCancel()
				bgWG.Wait()
				return 0, 0, 0, 0, 0, M1LatencySummary{}, ctx.Err()
			}
		}

		var (
			okCnt  atomic.Int64
			errCnt atomic.Int64
		)
		perWorkerLats := make([][]time.Duration, wCount)

		winCtx, winCancel := context.WithCancel(ctx)
		go func() {
			t := time.NewTimer(dur)
			select {
			case <-t.C:
			case <-winCtx.Done():
				t.Stop()
				return
			}
			// Bounded grace extension on slow/2-vCPU -race runners if the arm
			// hasn't yet recorded a committed txn (or an SSI read-refresh RPC).
			graceMax := 2 * time.Second
			if dur < graceMax && cfg.Scale != ScaleSmoke {
				graceMax = dur
			}
			graceEnd := time.Now().Add(graceMax)
			for time.Now().Before(graceEnd) && winCtx.Err() == nil {
				haveOK := okCnt.Load() > 0
				haveRef := iso != txn.IsolationSerializable || env.coord.Stats().RefreshRPCs > 0
				if haveOK && haveRef {
					break
				}
				gt := time.NewTimer(20 * time.Millisecond)
				select {
				case <-gt.C:
				case <-winCtx.Done():
					gt.Stop()
					return
				}
			}
			winCancel()
		}()

		tStart := time.Now()
		var wg sync.WaitGroup
		for w := 0; w < wCount; w++ {
			w := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				rng := mrand.New(mrand.NewSource(seed + 9001 + int64(w)*313))
				lats := make([]time.Duration, 0, 256)
				valBuf := []byte(fmt.Sprintf("v-w%02d", w))
				for winCtx.Err() == nil {
					t0 := time.Now()
					tx := env.coord.Begin(iso)
					// 8 reads across all 4 shards (2 reads/shard).
					readFailed := false
					for s := 0; s < numShards && !readFailed; s++ {
						for j := 0; j < 2; j++ {
							rk := []byte(fmt.Sprintf("s%d/r-%03d", s, rng.Intn(keysPerShard)))
							if _, _, gerr := tx.Get(winCtx, rk); gerr != nil {
								if winCtx.Err() == nil && !txn.IsRetryableConflict(gerr) {
									errCnt.Add(1)
								}
								readFailed = true
								break
							}
						}
					}
					if readFailed {
						_ = tx.Abort(winCtx)
						continue
					}
					// 2 writes on per-worker keys across 2 shards.
					ws0 := w % numShards
					ws1 := (w + 1) % numShards
					wk0 := []byte(fmt.Sprintf("s%d/w-%03d", ws0, w))
					wk1 := []byte(fmt.Sprintf("s%d/w-%03d", ws1, w))
					if perr := tx.Put(wk0, valBuf); perr != nil {
						_ = tx.Abort(winCtx)
						errCnt.Add(1)
						continue
					}
					if perr := tx.Put(wk1, valBuf); perr != nil {
						_ = tx.Abort(winCtx)
						errCnt.Add(1)
						continue
					}
					if cerr := tx.Commit(winCtx); cerr != nil {
						if winCtx.Err() == nil && !txn.IsRetryableConflict(cerr) {
							errCnt.Add(1)
						}
						continue
					}
					okCnt.Add(1)
					lats = append(lats, time.Since(t0))
				}
				perWorkerLats[w] = lats
			}()
		}
		wg.Wait()
		elapsed := time.Since(tStart)
		winCancel()
		bgCancel()
		bgWG.Wait()

		stats := env.coord.Stats()
		allLats := make([]time.Duration, 0, 1024)
		for _, s := range perWorkerLats {
			allLats = append(allLats, s...)
		}
		ops := 0.0
		if elapsed > 0 {
			ops = float64(okCnt.Load()) / elapsed.Seconds()
		}
		return okCnt.Load(), ops, stats.RefreshRPCs, stats.SerializationAborts, errCnt.Load(), ComputeM1LatencySummary(allLats), nil
	}

	ssiCommitted, ssiOps, ssiRefresh, ssiAborts, ssiErrs, ssiLat, err := runArm("ssi", txn.IsolationSerializable)
	if err != nil {
		return nil, fmt.Errorf("M4-G3 SSI arm: %w", err)
	}
	siCommitted, siOps, siRefresh, siAborts, siErrs, siLat, err := runArm("si", txn.IsolationSnapshot)
	if err != nil {
		return nil, fmt.Errorf("M4-G3 SI arm: %w", err)
	}

	ratio := 0.0
	if ssiOps > 0 {
		ratio = siOps / ssiOps
	}
	totalErrs := ssiErrs + siErrs
	telemetryValid := ssiCommitted > 0 && siCommitted > 0 && ssiRefresh > 0
	gatePassed := telemetryValid &&
		totalErrs == 0 &&
		siRefresh == 0 &&
		ratio >= m4Gate3MinSIThroughputRatio

	return &M4SIVsSSIResult{
		Shards:                 numShards,
		ReadsPerTxn:            readsPerTxn,
		WritesPerTxn:           writesPerTxn,
		Concurrency:            wCount,
		InjectedIntraAZRTTMS:   float64(intraAZRTT) / float64(time.Millisecond),
		SSICommittedTxns:       ssiCommitted,
		SICommittedTxns:        siCommitted,
		SSIOpsPerSec:           ssiOps,
		SIOpsPerSec:            siOps,
		SIThroughputRatio:      ratio,
		SSIRefreshRPCs:         ssiRefresh,
		SIRefreshRPCs:          siRefresh,
		SSISerializationAborts: ssiAborts,
		SISerializationAborts:  siAborts,
		SSILatency:             ssiLat,
		SILatency:              siLat,
		Errors:                 totalErrs,
		TelemetryValid:         telemetryValid,
		GatePassed:             gatePassed,
	}, nil
}

// -----------------------------------------------------------------------------
// Gate M4-G4: <1.0s Zero-Copy CLONE DATABASE on Local S3Sim
// -----------------------------------------------------------------------------

// RunM4ZeroCopyCloneCell builds a multi-range dataset on local S3Sim (4.0 GiB
// in full scale), executes controlplane.PITRBranchManager.CloneDatabaseZeroCopy,
// asserts < 1.0s wall latency and 0 data-blob bytes duplicated, and verifies
// source/clone read/write isolation and MultiRootGC safety.
func RunM4ZeroCopyCloneCell(ctx context.Context, cfg M4Config) (*M4ZeroCopyCloneResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM4Config(cfg); err != nil {
		return nil, err
	}
	_, _, _, _, _, targetBytes, numRanges, s3Put, s3Get, _ := m4ScaleDefaults(cfg)

	workDir, cleanup, err := m4WorkDir(cfg, "m4-g4")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	s3sim, err := NewS3Sim(S3SimConfig{
		PutLatency: s3Put,
		GetLatency: s3Get,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = s3sim.Close() }()

	backend := newM4CountingHTTPBackend(s3sim.URL())
	const rootPrefix = "m4-clone-bench"

	mgr, err := controlplane.NewPITRBranchManager(controlplane.PITRBranchConfig{
		Backend: backend,
		Prefix:  rootPrefix,
	})
	if err != nil {
		return nil, err
	}
	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		return nil, err
	}

	// Stage dataset 1 range at a time (immediately closing & removing local DB
	// after PublishRangeSnapshot so local NVMe footprint stays bounded even at 4 GiB!).
	bytesPerRange := targetBytes / int64(numRanges)
	if bytesPerRange < 64<<10 {
		bytesPerRange = 64 << 10
	}
	const valSize = 64 << 10 // 64 KiB incompressible blobs for crisp throughput
	randBuf := make([]byte, valSize)
	if _, err := rand.Read(randBuf); err != nil {
		return nil, err
	}

	t1 := clk.Now()
	t1MVCC, err := t1.ToMVCCUint64()
	if err != nil {
		return nil, err
	}

	rangeBounds := make([][2][]byte, numRanges)
	for r := 0; r < numRanges; r++ {
		if r > 0 {
			rangeBounds[r][0] = []byte(fmt.Sprintf("k/%03d/", r))
		}
		if r+1 < numRanges {
			rangeBounds[r][1] = []byte(fmt.Sprintf("k/%03d/", r+1))
		}
	}

	for r := 0; r < numRanges; r++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		rDir := filepath.Join(workDir, fmt.Sprintf("prod-r%03d", r))
		opts := treedb.OptionsFor(treedb.ProfileFast, rDir)
		opts.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opts)
		if err != nil {
			return nil, fmt.Errorf("open prod range %d: %w", r, err)
		}
		ms := mvcc.New(db)

		// Write sentinel key plus incompressible payload keys up to bytesPerRange.
		sentinel := []byte(fmt.Sprintf(`{"range":%d,"origin":"prod"}`, r))
		if err := ms.CommitAt(t1MVCC, []mvcc.Mutation{
			{Key: []byte(fmt.Sprintf("k/%03d/sentinel", r)), Value: sentinel},
		}, mvcc.CommitRelaxed); err != nil {
			_ = db.Close()
			return nil, err
		}

		keysNeeded := int((bytesPerRange + valSize - 1) / valSize)
		const batchSize = 64
		for start := 0; start < keysNeeded; start += batchSize {
			end := start + batchSize
			if end > keysNeeded {
				end = keysNeeded
			}
			muts := make([]mvcc.Mutation, 0, end-start)
			for j := start; j < end; j++ {
				// Perturb first 8 bytes so each 64 KiB block is uniquely incompressible.
				val := make([]byte, valSize)
				copy(val, randBuf)
				binary.BigEndian.PutUint32(val[0:4], uint32(r))
				binary.BigEndian.PutUint32(val[4:8], uint32(j))
				muts = append(muts, mvcc.Mutation{
					Key:   []byte(fmt.Sprintf("k/%03d/blob-%06d", r, j)),
					Value: val,
				})
			}
			if err := ms.CommitAt(t1MVCC, muts, mvcc.CommitRelaxed); err != nil {
				_ = db.Close()
				return nil, fmt.Errorf("commit prod range %d batch %d: %w", r, start, err)
			}
		}

		if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:    "prod",
			RangeID:     fmt.Sprintf("range-%03d", r+1),
			StartKey:    rangeBounds[r][0],
			EndKey:      rangeBounds[r][1],
			DB:          db,
			LocalDir:    rDir,
			SnapshotHLC: t1,
			Epoch:       1,
		}); err != nil {
			_ = db.Close()
			return nil, fmt.Errorf("PublishRangeSnapshot range-%03d: %w", r+1, err)
		}
		if err := db.Close(); err != nil {
			return nil, err
		}
		_ = os.RemoveAll(rDir)
	}

	sourceDatasetBytes := backend.objectPutBytes.Load()
	sourceObjectsUploaded := backend.objectPutCount.Load()

	// Also archive 1 WAL segment under <prefix>/wal/... to prove MultiRootGC
	// preserves WAL objects strictly untouched.
	walSeg, err := mgr.ArchiveWALSegment(ctx, controlplane.ArchiveWALSegmentRequest{
		Database:   "prod",
		RangeID:    "range-001",
		Epoch:      1,
		FirstIndex: 1,
		LastIndex:  1,
		Entries: []controlplane.PITRWALEntry{{
			Kind:     controlplane.WALEntryTxnRecord,
			Index:    1,
			RecordTS: t1,
			TxnRecord: &txn.TxnRecord{
				ID:        txn.TxnID{1},
				AnchorKey: []byte("k/000/sentinel"),
				State:     txn.TxnCommitted,
				ReadTS:    t1,
				CommitTS:  t1,
			},
		}},
	})
	if err != nil {
		return nil, fmt.Errorf("ArchiveWALSegment: %w", err)
	}

	// Execute timed <1.0s Zero-Copy CLONE DATABASE prod TO clone_bench!
	backend.resetPutCounters()
	cloneStart := time.Now()
	cloneRes, err := mgr.CloneDatabaseZeroCopy(ctx, controlplane.CloneDatabaseRequest{
		SourceDB: "prod",
		TargetDB: "clone_bench",
	})
	cloneWall := time.Since(cloneStart)
	if err != nil {
		return nil, fmt.Errorf("CloneDatabaseZeroCopy: %w", err)
	}

	cloneWallMS := float64(cloneWall) / float64(time.Millisecond)
	cloneObjPuts := backend.objectPutCount.Load()
	cloneObjBytes := backend.objectPutBytes.Load()
	cloneManifestPuts := backend.manifestPutCount.Load()

	// Verify independent read/write isolation on clone vs source!
	isolated := false
	{
		cloneMountDir := filepath.Join(workDir, "clone-mount-r1")
		cloneManifestRel := path.Join("branches", "clone_bench", "ranges", "range-001", objstore.DefaultManifestFileName)
		ch, err := objstore.OpenHybridSnapshot(ctx, cloneMountDir, backend, rootPrefix, objstore.OpenOptions{
			ManifestKey: cloneManifestRel,
		})
		if err != nil {
			return nil, fmt.Errorf("OpenHybridSnapshot(clone): %w", err)
		}
		cms := mvcc.New(ch.DB)
		gotOrig, err := cms.GetAt([]byte("k/000/sentinel"), t1MVCC)
		if err != nil || gotOrig.State != mvcc.Present {
			_ = ch.Close()
			return nil, fmt.Errorf("clone missing prod sentinel: state=%v err=%v", gotOrig.State, err)
		}

		// Write clone-only mutation & publish new clone manifest.
		t2 := clk.Now()
		t2MVCC, _ := t2.ToMVCCUint64()
		if err := cms.CommitAt(t2MVCC, []mvcc.Mutation{
			{Key: []byte("k/000/clone-only"), Value: []byte(`{"origin":"clone_bench"}`)},
		}, mvcc.CommitRelaxed); err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("clone write: %w", err)
		}
		if _, err := mgr.PublishRangeSnapshot(ctx, controlplane.PublishRangeSnapshotRequest{
			Database:     "clone_bench",
			RangeID:      "range-001",
			StartKey:     rangeBounds[0][0],
			EndKey:       rangeBounds[0][1],
			DB:           ch.DB,
			LocalDir:     cloneMountDir,
			PrevManifest: ch.Manifest,
			SnapshotHLC:  t2,
			Epoch:        2,
		}); err != nil {
			_ = ch.Close()
			return nil, fmt.Errorf("publish clone mutation: %w", err)
		}
		_ = ch.Close()
		_ = os.RemoveAll(cloneMountDir)

		// Mount prod range-001 and verify prod is completely untouched!
		prodMountDir := filepath.Join(workDir, "prod-mount-r1")
		prodManifestRel := path.Join("branches", "prod", "ranges", "range-001", objstore.DefaultManifestFileName)
		ph, err := objstore.OpenHybridSnapshot(ctx, prodMountDir, backend, rootPrefix, objstore.OpenOptions{
			ManifestKey: prodManifestRel,
		})
		if err != nil {
			return nil, fmt.Errorf("OpenHybridSnapshot(prod): %w", err)
		}
		pms := mvcc.New(ph.DB)
		gotProdOrig, err := pms.GetAt([]byte("k/000/sentinel"), t2MVCC)
		gotProdLeak, err2 := pms.GetAt([]byte("k/000/clone-only"), t2MVCC)
		_ = ph.Close()
		_ = os.RemoveAll(prodMountDir)
		if err == nil && err2 == nil && gotProdOrig.State == mvcc.Present && gotProdLeak.State != mvcc.Present {
			isolated = true
		}
	}

	// Inject 1 orphan blob under <prefix>/objects/... and verify MultiRootGC
	// deletes the orphan while preserving <prefix>/wal/... and both branches!
	orphanKey := path.Join(rootPrefix, "objects", "deadbeef00000000000000000000000000000000000000000000000000000000")
	if err := backend.Put(ctx, orphanKey, []byte("orphan-payload"), "application/octet-stream"); err != nil {
		return nil, fmt.Errorf("put orphan: %w", err)
	}
	gcStats, err := mgr.MultiRootGC(ctx, controlplane.MultiRootGCOptions{
		KeepRecentSnapshots: 4,
	})
	if err != nil {
		return nil, fmt.Errorf("MultiRootGC: %w", err)
	}
	walPreserved := false
	if rawWAL, werr := backend.Get(ctx, walSeg.ObjectKey); werr == nil && len(rawWAL) > 0 {
		walPreserved = true
	}

	telemetryValid := sourceDatasetBytes > 0 &&
		cloneRes.RangesCloned == numRanges &&
		cloneManifestPuts >= int64(numRanges)

	gatePassed := telemetryValid &&
		cloneWallMS < m4Gate4MaxCloneWallMS &&
		cloneRes.DataBlobBytesUploaded == 0 &&
		cloneObjPuts == 0 &&
		cloneObjBytes == 0 &&
		isolated &&
		walPreserved &&
		gcStats.UnreferencedObjectsDeleted >= 1

	return &M4ZeroCopyCloneResult{
		StorageDisclosure:         "Local in-memory TCP S3Sim HTTP/1.1 server (explicitly NOT live AWS S3 / Cloudflare R2)",
		RangesCloned:              cloneRes.RangesCloned,
		SourceDatasetBytes:        sourceDatasetBytes,
		SourceObjectsUploaded:     sourceObjectsUploaded,
		S3PutLatencyMS:            float64(s3Put) / float64(time.Millisecond),
		S3GetLatencyMS:            float64(s3Get) / float64(time.Millisecond),
		CloneWallMS:               cloneWallMS,
		DataBlobBytesUploaded:     cloneRes.DataBlobBytesUploaded,
		ManifestBytesUploaded:     cloneRes.ManifestBytesUploaded,
		BackendObjectPutCount:     cloneObjPuts,
		BackendObjectPutBytes:     cloneObjBytes,
		BackendManifestPutCount:   cloneManifestPuts,
		SourceCloneIsolated:       isolated,
		MultiRootGCOrphansDeleted: gcStats.UnreferencedObjectsDeleted,
		MultiRootGCWALPreserved:   walPreserved,
		Errors:                    0,
		TelemetryValid:            telemetryValid,
		GatePassed:                gatePassed,
	}, nil
}

// -----------------------------------------------------------------------------
// Gate M4-G5: Stateless --role=query-only OLAP Isolation
// -----------------------------------------------------------------------------

type m4OLAPDoc struct {
	ID       string  `json:"id"`
	Category string  `json:"category"`
	Region   string  `json:"region"`
	Amount   float64 `json:"amount"`
}

// M4QueryOnlyWorkerConfig configures the standalone stateless --role=query-only
// worker subprocess invoked by M4-G5 for true OS-process heap/GC isolation.
type M4QueryOnlyWorkerConfig struct {
	S3URL         string
	Prefix        string
	TotalRows     int
	SnapTSWall    int64
	SnapTSLogical uint32
	Workers       int
	CacheDir      string
	OutJSON       string
}

// M4QueryOnlyWorkerOutput is written by RunM4QueryOnlySubprocessWorker before exit.
type M4QueryOnlyWorkerOutput struct {
	QueriesCompleted      int64            `json:"queries_completed"`
	RowsScanned           uint64           `json:"rows_scanned"`
	OLTPPrimaryRPCs       uint64           `json:"oltp_primary_rpcs"`
	RaftVotes             uint64           `json:"raft_votes"`
	WALBytesWritten       uint64           `json:"wal_bytes_written"`
	ResultsVerified       bool             `json:"results_verified"`
	WriteRedirectRejected bool             `json:"write_redirect_rejected"`
	Errors                int64            `json:"errors"`
	Latency               M1LatencySummary `json:"latency"`
	LatencySamplesNS      []int64          `json:"latency_samples_ns,omitempty"`
}

func buildM4OLAPRangeCache(ctx context.Context) (*rangedir.RangeCache, []rangedir.RangeDescriptor, error) {
	meta := controlplane.NewMemoryStore()
	dir, err := rangedir.NewDirectory(meta)
	if err != nil {
		return nil, nil, err
	}
	firstDesc := rangedir.RangeDescriptor{
		RangeID:           1,
		RangeEpoch:        1,
		ConsensusEpoch:    1,
		Voters:            []uint64{1, 2, 3},
		LeaseholderNodeID: 1,
		Tier:              virtuallog.TierHotSafekeeper,
	}
	if _, _, err := dir.BootstrapInitialRange(ctx, firstDesc); err != nil {
		return nil, nil, err
	}
	cur := firstDesc
	olapBoundaries := [][]byte{[]byte("row/0250"), []byte("row/0500"), []byte("row/0750")}
	for i, sk := range olapBoundaries {
		_, right, _, err := dir.CommitSplitDescriptors(ctx, cur.RangeID, cur.RangeEpoch, sk, rangedir.RangeID(i+2))
		if err != nil {
			return nil, nil, err
		}
		cur = right
	}
	rc := rangedir.NewRangeCache(dir)
	if err := rc.Refresh(ctx); err != nil {
		return nil, nil, err
	}
	descs, _, err := dir.Snapshot(ctx)
	if err != nil {
		return nil, nil, err
	}
	return rc, descs, nil
}

func expectedM4OLAPAggregates(totalRows int) (map[string]int64, map[string]float64) {
	categories := []string{"alpha", "beta", "gamma", "delta"}
	regions := []string{"us-east", "eu-west"}
	expCount := make(map[string]int64)
	expSum := make(map[string]float64)
	for i := 0; i < totalRows; i++ {
		if regions[i%len(regions)] == "us-east" {
			cat := categories[i%len(categories)]
			expCount[cat]++
			expSum[cat] += float64((i + 1) * 10)
		}
	}
	return expCount, expSum
}

func verifyM4OLAPPlanResult(res distexec.PlanResult, expCount map[string]int64, expSum map[string]float64) bool {
	if len(res.Rows) != len(expCount) {
		return false
	}
	seen := make(map[string]bool, len(expCount))
	for _, row := range res.Rows {
		cat, ok := row["category"].(string)
		if !ok || seen[cat] {
			return false
		}
		seen[cat] = true
		gotCnt, _ := row["cnt"].(int64)
		gotSum, _ := row["total_amount"].(float64)
		gotAvg, _ := row["avg_amount"].(float64)
		wantCnt := expCount[cat]
		wantSum := expSum[cat]
		if wantCnt == 0 {
			return false
		}
		wantAvg := wantSum / float64(wantCnt)
		if gotCnt != wantCnt || math.Abs(gotSum-wantSum) > 1e-6 || math.Abs(gotAvg-wantAvg) > 1e-6 {
			return false
		}
	}
	return len(seen) == len(expCount)
}

// RunM4QueryOnlySubprocessWorker runs a real standalone stateless
// --role=query-only worker process against S3URL until stopR reaches EOF (or
// ctx cancels), writing READY to readyW once mounted & warmed up, then writing
// M4QueryOnlyWorkerOutput JSON to cfg.OutJSON.
func RunM4QueryOnlySubprocessWorker(ctx context.Context, cfg M4QueryOnlyWorkerConfig, stopR io.Reader, readyW io.Writer) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if cfg.Workers <= 0 {
		cfg.Workers = 2
	}
	backend := newM4CountingHTTPBackend(cfg.S3URL)
	rangeCache, _, err := buildM4OLAPRangeCache(ctx)
	if err != nil {
		return err
	}
	coldCache, err := node.NewNodeColdCache(node.NodeColdCacheConfig{
		RAMBudgetBytes:  32 << 20,
		DiskDir:         filepath.Join(cfg.CacheDir, "disk-cache"),
		DiskBudgetBytes: 128 << 20,
	})
	if err != nil {
		return err
	}
	defer func() { _ = coldCache.Close() }()

	qo, err := node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
		NodeID:        "qo-worker-subproc",
		Backend:       backend,
		Prefix:        cfg.Prefix,
		ColdCache:     coldCache,
		RangeCache:    rangeCache,
		LocalCacheDir: filepath.Join(cfg.CacheDir, "mounts"),
		PrimaryAddrResolver: func(nodeID uint64) string {
			return fmt.Sprintf("http://oltp-primary-%d:8080", nodeID)
		},
	})
	if err != nil {
		return err
	}
	defer func() { _ = qo.Close() }()

	writeRejected := false
	if werr := qo.RouteWrite(ctx, []byte("row/0001"), []byte("forbidden")); errors.Is(werr, node.ErrQueryOnlyReadOnly) {
		writeRejected = true
	}

	snapTS := hlc.Timestamp{WallTime: cfg.SnapTSWall, Logical: cfg.SnapTSLogical}
	plan := &distexec.DistributedPlan{
		StartKey:       []byte("row/"),
		EndKey:         []byte("row/\xff"),
		ReadTS:         snapTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		Where:          distexec.Eq("region", "us-east"),
		GroupBy:        []string{"category"},
		Aggregates: []distexec.AggregateSpec{
			{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
			{Op: distexec.AggSum, Field: "amount", Alias: "total_amount"},
			{Op: distexec.AggAvg, Field: "amount", Alias: "avg_amount"},
		},
		OrderBy: []distexec.OrderBySpec{{Field: "category"}},
	}
	expCount, expSum := expectedM4OLAPAggregates(cfg.TotalRows)

	// Warmup mount & verify first query before signaling READY.
	if res, err := qo.ExecutePlan(ctx, plan); err != nil || !verifyM4OLAPPlanResult(res, expCount, expSum) {
		return fmt.Errorf("subproc warmup ExecutePlan failed: err=%v rows=%d", err, len(res.Rows))
	}

	runCtx, runCancel := context.WithCancel(ctx)
	defer runCancel()
	if stopR != nil {
		go func() {
			_, _ = io.Copy(io.Discard, stopR)
			runCancel()
		}()
	}

	var (
		queries  atomic.Int64
		errCnt   atomic.Int64
		verified atomic.Bool
		latMu    sync.Mutex
		allLats  []time.Duration
	)
	verified.Store(true)

	var wg sync.WaitGroup
	for w := 0; w < cfg.Workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			local := make([]time.Duration, 0, 128)
			for runCtx.Err() == nil {
				t0 := time.Now()
				res, qerr := qo.ExecutePlan(runCtx, plan)
				if qerr != nil {
					if runCtx.Err() == nil {
						errCnt.Add(1)
					}
					break
				}
				if !verifyM4OLAPPlanResult(res, expCount, expSum) {
					verified.Store(false)
					errCnt.Add(1)
				}
				queries.Add(1)
				local = append(local, time.Since(t0))
			}
			latMu.Lock()
			allLats = append(allLats, local...)
			latMu.Unlock()
		}()
	}

	if readyW != nil {
		_, _ = io.WriteString(readyW, "READY\n")
	}
	wg.Wait()

	st := qo.Stats()
	samplesNS := make([]int64, len(allLats))
	for i, d := range allLats {
		samplesNS[i] = d.Nanoseconds()
	}
	out := M4QueryOnlyWorkerOutput{
		QueriesCompleted:      queries.Load(),
		RowsScanned:           st.RowsScanned,
		OLTPPrimaryRPCs:       st.OLTPPrimaryRPCs,
		RaftVotes:             st.RaftVotes,
		WALBytesWritten:       st.WALBytesWritten,
		ResultsVerified:       verified.Load(),
		WriteRedirectRejected: writeRejected,
		Errors:                errCnt.Load(),
		Latency:               ComputeM1LatencySummary(allLats),
		LatencySamplesNS:      samplesNS,
	}
	raw, err := json.MarshalIndent(out, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(cfg.OutJSON, raw, 0o644)
}

// RunM4QueryOnlyIsolationCell runs a live 3-node OLTP Raft cluster (safekeeper
// + PartitionHost) alongside a real stateless --role=query-only worker
// (node.QueryOnlyHostManager) continuously executing distexec scatter-gather
// GROUP BY scans directly off S3Sim snapshots, measuring alternating A/B
// baseline vs concurrent OLTP primary write p99 delta and proving 0 OLTP RPCs /
// 0 Raft votes / 0 WAL bytes written from the query-only worker.
func RunM4QueryOnlyIsolationCell(ctx context.Context, cfg M4Config) (*M4QueryOnlyIsolationResult, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ValidateM4Config(cfg); err != nil {
		return nil, err
	}
	_, dur, _, _, _, _, _, s3Put, s3Get, _ := m4ScaleDefaults(cfg)

	workDir, cleanup, err := m4WorkDir(cfg, "m4-g5")
	if err != nil {
		return nil, err
	}
	defer cleanup()

	// 1. Start local S3Sim and publish a 4-range analytical MVCC dataset for the
	//    stateless --role=query-only worker to scan directly off S3/R2!
	s3sim, err := NewS3Sim(S3SimConfig{
		PutLatency: s3Put,
		GetLatency: s3Get,
	})
	if err != nil {
		return nil, err
	}
	defer func() { _ = s3sim.Close() }()

	backend := newM4CountingHTTPBackend(s3sim.URL())
	const rootPrefix = "m4-queryonly-olap"

	rangeCache, descs, err := buildM4OLAPRangeCache(ctx)
	if err != nil {
		return nil, err
	}

	clk, err := hlc.NewClock(hlc.Config{})
	if err != nil {
		return nil, err
	}
	snapTS := clk.Now()
	snapMVCC, err := snapTS.ToMVCCUint64()
	if err != nil {
		return nil, err
	}

	categories := []string{"alpha", "beta", "gamma", "delta"}
	regions := []string{"us-east", "eu-west"}
	totalRows := 1000
	if cfg.Scale == ScaleSmoke {
		totalRows = 400
	}
	expectedCount, expectedSum := expectedM4OLAPAggregates(totalRows)

	for _, d := range descs {
		rDir := filepath.Join(workDir, "olap-seed-"+d.PartitionID())
		opts := treedb.OptionsFor(treedb.ProfileFast, rDir)
		opts.ValueLog.PointerThreshold = 64
		db, err := treedb.Open(opts)
		if err != nil {
			return nil, err
		}
		ms := mvcc.New(db)
		var muts []mvcc.Mutation
		for i := 0; i < totalRows; i++ {
			key := []byte(fmt.Sprintf("row/%04d", i))
			if !d.ContainsKey(key) {
				continue
			}
			cat := categories[i%len(categories)]
			reg := regions[i%len(regions)]
			amt := float64((i + 1) * 10)
			raw, _ := json.Marshal(m4OLAPDoc{ID: string(key), Category: cat, Region: reg, Amount: amt})
			muts = append(muts, mvcc.Mutation{Key: key, Value: raw})
		}
		if err := ms.CommitAt(snapMVCC, muts, mvcc.CommitRelaxed); err != nil {
			_ = db.Close()
			return nil, err
		}
		manifest, err := objstore.StageIncrementalSnapshot(ctx, db, rDir, backend, rootPrefix, nil, objstore.PublishOptions{
			PartitionID:    d.PartitionID(),
			ConsensusEpoch: d.ConsensusEpoch,
			ConsensusTerm:  1,
			ConsensusIndex: 10,
		})
		if err != nil {
			_ = db.Close()
			return nil, err
		}
		mKey := path.Join("ranges", d.PartitionID(), objstore.DefaultManifestFileName)
		mRaw, _ := json.Marshal(manifest)
		if err := backend.Put(ctx, path.Join(rootPrefix, mKey), mRaw, "application/json"); err != nil {
			_ = db.Close()
			return nil, err
		}
		_ = db.Close()
		_ = os.RemoveAll(rDir)
	}

	useSubproc := strings.TrimSpace(cfg.QueryOnlyWorkerBin) != ""

	var (
		coldCache *node.NodeColdCache
		qo        *node.QueryOnlyHostManager
	)
	writeRejected := false
	if !useSubproc {
		// 2. Start in-process stateless QueryOnlyHostManager backed by S3Sim + NodeColdCache.
		coldCache, err = node.NewNodeColdCache(node.NodeColdCacheConfig{
			RAMBudgetBytes:  32 << 20,
			DiskDir:         filepath.Join(workDir, "qo-disk-cache"),
			DiskBudgetBytes: 128 << 20,
		})
		if err != nil {
			return nil, err
		}
		defer func() { _ = coldCache.Close() }()

		qo, err = node.NewQueryOnlyHostManager(ctx, node.QueryOnlyConfig{
			NodeID:        "qo-worker-m4",
			Backend:       backend,
			Prefix:        rootPrefix,
			ColdCache:     coldCache,
			RangeCache:    rangeCache,
			LocalCacheDir: filepath.Join(workDir, "qo-mounts"),
			PrimaryAddrResolver: func(nodeID uint64) string {
				return fmt.Sprintf("http://oltp-primary-%d:8080", nodeID)
			},
		})
		if err != nil {
			return nil, err
		}
		defer func() { _ = qo.Close() }()

		if werr := qo.RouteWrite(ctx, []byte("row/0001"), []byte("forbidden")); errors.Is(werr, node.ErrQueryOnlyReadOnly) {
			writeRejected = true
		}
	}

	// 3. Spin up a real 3-node OLTP Raft + PartitionHost cluster (TCPTransport +
	//    GroupWALStore + safekeeper + PartitionHost).
	oltpCluster, err := startM4OLTPCluster(ctx, filepath.Join(workDir, "oltp"), cfg.FSync)
	if err != nil {
		return nil, fmt.Errorf("start OLTP cluster: %w", err)
	}
	defer oltpCluster.close()

	olapPlan := &distexec.DistributedPlan{
		StartKey:       []byte("row/"),
		EndKey:         []byte("row/\xff"),
		ReadTS:         snapTS,
		Isolation:      txn.IsolationSnapshot,
		AsOfSystemTime: true,
		Where:          distexec.Eq("region", "us-east"),
		GroupBy:        []string{"category"},
		Aggregates: []distexec.AggregateSpec{
			{Op: distexec.AggCount, Field: "*", Alias: "cnt"},
			{Op: distexec.AggSum, Field: "amount", Alias: "total_amount"},
			{Op: distexec.AggAvg, Field: "amount", Alias: "avg_amount"},
		},
		OrderBy: []distexec.OrderBySpec{{Field: "category"}},
	}

	// Warmup OLTP primary (and in-process QueryOnly if not using subprocess) before timed pairs.
	{
		if !useSubproc {
			if res, err := qo.ExecutePlan(ctx, olapPlan); err != nil || !verifyM4OLAPPlanResult(res, expectedCount, expectedSum) {
				return nil, fmt.Errorf("warmup ExecutePlan failed: err=%v rows=%d", err, len(res.Rows))
			}
		}
		for i := 0; i < 64; i++ {
			if err := oltpCluster.put(ctx, fmt.Sprintf("oltp/warm-%04d", i), []byte("warm-val")); err != nil {
				return nil, fmt.Errorf("warmup OLTP put: %w", err)
			}
		}
	}

	// 4. Alternating A/B/A/B measurement windows eliminate monotonic NVMe/GC drift.
	const (
		oltpWorkers = 8
		olapWorkers = 2
		numPairs    = 3
	)
	subDur := dur / time.Duration(numPairs*2)
	if subDur < 250*time.Millisecond {
		subDur = 250 * time.Millisecond
	}

	var (
		baseLats        []time.Duration
		concLats        []time.Duration
		olapLats        []time.Duration
		subprocSum      M1LatencySummary
		baseDurTotal    time.Duration
		concDurTotal    time.Duration
		olapQueries     atomic.Int64
		olapRowsTotal   atomic.Uint64
		subprocOLTPRPCs atomic.Uint64
		subprocVotes    atomic.Uint64
		subprocWAL      atomic.Uint64
		olapVerified    atomic.Bool
		errCount        atomic.Int64
		oltpSeq         atomic.Int64
		subprocRunIdx   atomic.Int64
	)
	olapVerified.Store(true)
	if useSubproc {
		writeRejected = true
	}

	runOLTPWindow := func(withOLAP bool) ([]time.Duration, time.Duration) {
		var (
			subCmd     *exec.Cmd
			subStdin   io.WriteCloser
			subOutFile string
		)
		if withOLAP && useSubproc {
			runID := subprocRunIdx.Add(1)
			subCacheDir := filepath.Join(workDir, fmt.Sprintf("subproc-cache-%d", runID))
			subOutFile = filepath.Join(workDir, fmt.Sprintf("subproc-out-%d.json", runID))
			subCmd = exec.CommandContext(ctx, cfg.QueryOnlyWorkerBin,
				"run-m4-queryonly-worker",
				"-s3-url", s3sim.URL(),
				"-prefix", rootPrefix,
				"-total-rows", strconv.Itoa(totalRows),
				"-snap-ts-wall", strconv.FormatInt(snapTS.WallTime, 10),
				"-snap-ts-logical", strconv.FormatInt(int64(snapTS.Logical), 10),
				"-workers", strconv.Itoa(olapWorkers),
				"-cache-dir", subCacheDir,
				"-out-json", subOutFile,
			)
			var pipeErr error
			subStdin, pipeErr = subCmd.StdinPipe()
			if pipeErr != nil {
				errCount.Add(1)
				return nil, 0
			}
			subStdout, pipeErr := subCmd.StdoutPipe()
			if pipeErr != nil {
				_ = subStdin.Close()
				errCount.Add(1)
				return nil, 0
			}
			if serr := subCmd.Start(); serr != nil {
				_ = subStdin.Close()
				errCount.Add(1)
				return nil, 0
			}
			// Wait for subprocess READY (all S3 snapshots mounted & warmup verified)
			// BEFORE starting the timed OLTP write window!
			rd := bufio.NewReader(subStdout)
			line, rerr := rd.ReadString('\n')
			if rerr != nil || strings.TrimSpace(line) != "READY" {
				_ = subStdin.Close()
				_ = subCmd.Wait()
				errCount.Add(1)
				return nil, 0
			}
		}

		winCtx, winCancel := context.WithTimeout(ctx, subDur)
		defer winCancel()

		var olapWG sync.WaitGroup
		var olapMu sync.Mutex
		if withOLAP && !useSubproc {
			for ow := 0; ow < olapWorkers; ow++ {
				olapWG.Add(1)
				go func() {
					defer olapWG.Done()
					local := make([]time.Duration, 0, 64)
					for winCtx.Err() == nil {
						qt0 := time.Now()
						res, qerr := qo.ExecutePlan(winCtx, olapPlan)
						if qerr != nil {
							if winCtx.Err() == nil {
								errCount.Add(1)
							}
							break
						}
						if !verifyM4OLAPPlanResult(res, expectedCount, expectedSum) {
							olapVerified.Store(false)
							errCount.Add(1)
						}
						olapQueries.Add(1)
						local = append(local, time.Since(qt0))
					}
					olapMu.Lock()
					olapLats = append(olapLats, local...)
					olapMu.Unlock()
				}()
			}
		}

		perW := make([][]time.Duration, oltpWorkers)
		t0 := time.Now()
		var wg sync.WaitGroup
		for w := 0; w < oltpWorkers; w++ {
			w := w
			wg.Add(1)
			go func() {
				defer wg.Done()
				local := make([]time.Duration, 0, 256)
				val := bytes.Repeat([]byte("O"), 128)
				for winCtx.Err() == nil {
					id := oltpSeq.Add(1)
					k := fmt.Sprintf("oltp/k-%08d", id)
					wt0 := time.Now()
					if werr := oltpCluster.put(winCtx, k, val); werr != nil {
						if winCtx.Err() == nil {
							errCount.Add(1)
						}
						break
					}
					local = append(local, time.Since(wt0))
				}
				perW[w] = local
			}()
		}
		wg.Wait()
		elapsed := time.Since(t0)
		winCancel()
		olapWG.Wait()

		if subCmd != nil {
			_ = subStdin.Close()
			if werr := subCmd.Wait(); werr != nil {
				errCount.Add(1)
			} else if raw, rerr := os.ReadFile(subOutFile); rerr != nil {
				errCount.Add(1)
			} else {
				var out M4QueryOnlyWorkerOutput
				if uerr := json.Unmarshal(raw, &out); uerr != nil {
					errCount.Add(1)
				} else {
					olapQueries.Add(out.QueriesCompleted)
					olapRowsTotal.Add(out.RowsScanned)
					subprocOLTPRPCs.Add(out.OLTPPrimaryRPCs)
					subprocVotes.Add(out.RaftVotes)
					subprocWAL.Add(out.WALBytesWritten)
					errCount.Add(out.Errors)
					if !out.ResultsVerified {
						olapVerified.Store(false)
					}
					if !out.WriteRedirectRejected {
						writeRejected = false
					}
					for _, ns := range out.LatencySamplesNS {
						olapLats = append(olapLats, time.Duration(ns))
					}
					if len(out.LatencySamplesNS) == 0 && out.Latency.Count > 0 {
						subprocSum = out.Latency
					}
				}
			}
		}

		out := make([]time.Duration, 0, 1024)
		for _, s := range perW {
			out = append(out, s...)
		}
		return out, elapsed
	}

	for p := 0; p < numPairs; p++ {
		if p%2 == 0 {
			bl, bd := runOLTPWindow(false)
			baseLats = append(baseLats, bl...)
			baseDurTotal += bd
			cl, cd := runOLTPWindow(true)
			concLats = append(concLats, cl...)
			concDurTotal += cd
		} else {
			cl, cd := runOLTPWindow(true)
			concLats = append(concLats, cl...)
			concDurTotal += cd
			bl, bd := runOLTPWindow(false)
			baseLats = append(baseLats, bl...)
			baseDurTotal += bd
		}
	}

	var (
		rowsScanned     uint64
		oltpPrimaryRPCs uint64
		raftVotes       uint64
		walBytesWritten uint64
		olapSum         M1LatencySummary
		topoDisclosure  string
	)
	if useSubproc {
		rowsScanned = olapRowsTotal.Load()
		oltpPrimaryRPCs = subprocOLTPRPCs.Load()
		raftVotes = subprocVotes.Load()
		walBytesWritten = subprocWAL.Load()
		if len(olapLats) > 0 {
			olapSum = ComputeM1LatencySummary(olapLats)
		} else {
			olapSum = subprocSum
		}
		topoDisclosure = "Multi-process OS-isolated stateless --role=query-only worker subprocess reading local S3Sim snapshots alongside 3-node OLTP Safekeeper Raft cluster across 3 alternating A/B pairs"
	} else {
		qoStats := qo.Stats()
		rowsScanned = qoStats.RowsScanned
		oltpPrimaryRPCs = qoStats.OLTPPrimaryRPCs
		raftVotes = qoStats.RaftVotes
		walBytesWritten = qoStats.WALBytesWritten
		olapSum = ComputeM1LatencySummary(olapLats)
		topoDisclosure = "Single-process co-located 3-node OLTP Safekeeper Raft cluster + stateless QueryOnlyHostManager reading local S3Sim snapshots across 3 alternating A/B pairs"
	}

	baseSum := ComputeM1LatencySummary(baseLats)
	concSum := ComputeM1LatencySummary(concLats)

	baseOps := 0.0
	if baseDurTotal > 0 {
		baseOps = float64(len(baseLats)) / baseDurTotal.Seconds()
	}
	concOps := 0.0
	if concDurTotal > 0 {
		concOps = float64(len(concLats)) / concDurTotal.Seconds()
	}
	p99DeltaPct := 0.0
	if baseSum.P99MS > 0 {
		p99DeltaPct = ((concSum.P99MS - baseSum.P99MS) / baseSum.P99MS) * 100.0
	}

	telemetryValid := baseSum.Count > 0 && concSum.Count > 0 && olapQueries.Load() > 0 && rowsScanned > 0
	gatePassed := telemetryValid &&
		errCount.Load() == 0 &&
		oltpPrimaryRPCs == 0 &&
		raftVotes == 0 &&
		walBytesWritten == 0 &&
		olapVerified.Load() &&
		writeRejected &&
		p99DeltaPct <= m4Gate5MaxOLTPP99DeltaPct

	return &M4QueryOnlyIsolationResult{
		TopologyDisclosure:       topoDisclosure,
		OLTPRanges:               1,
		OLAPRanges:               len(descs),
		OLTPWorkers:              oltpWorkers,
		OLAPWorkers:              olapWorkers,
		AlternatingPairs:         numPairs,
		BaselineOLTPOpsPerSec:    baseOps,
		ConcurrentOLTPOpsPerSec:  concOps,
		BaselineOLTPWriteLatency: baseSum,
		ConcurrentOLTPLatency:    concSum,
		OLTPWriteP99DeltaPct:     p99DeltaPct,
		OLAPQueriesCompleted:     olapQueries.Load(),
		OLAPRowsScanned:          rowsScanned,
		OLAPLatency:              olapSum,
		OLAPResultsVerified:      olapVerified.Load(),
		OLTPPrimaryRPCs:          oltpPrimaryRPCs,
		RaftVotes:                raftVotes,
		WALBytesWritten:          walBytesWritten,
		WriteRedirectRejected:    writeRejected,
		Errors:                   errCount.Load(),
		TelemetryValid:           telemetryValid,
		GatePassed:               gatePassed,
	}, nil
}

type m4OLTPCluster struct {
	dbs        []*treedb.DB
	transports []*tcp.TCPTransport
	wals       []*safekeeper.GroupWALStore
	engines    []*safekeeper.Engine
	loglets    []*safekeeper.Loglet
	primary    *virtuallog.PartitionHost
	followers  []*virtuallog.PartitionHost
}

func startM4OLTPCluster(ctx context.Context, baseDir string, fsync bool) (*m4OLTPCluster, error) {
	c := &m4OLTPCluster{}
	cleanupOnErr := func() { c.close() }

	const (
		partID = "m4-g5-oltp"
		epoch  = uint64(1)
	)
	nodeIDs := []uint64{1, 2, 3}
	addrs := make(map[uint64]string, 3)

	for _, id := range nodeIDs {
		tr, err := tcp.NewTCPTransport(tcp.TCPConfig{ListenAddr: "127.0.0.1:0"})
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		c.transports = append(c.transports, tr)
		addrs[id] = tr.Addr()
	}
	for _, tr := range c.transports {
		for id, addr := range addrs {
			tr.AddPeer(id, addr)
		}
	}

	prof := treedb.ProfileFast
	if fsync {
		prof = treedb.ProfileDurable
	}

	for idx, id := range nodeIDs {
		dbDir := filepath.Join(baseDir, fmt.Sprintf("db-%d", id))
		walDir := filepath.Join(baseDir, fmt.Sprintf("wal-%d", id))
		if err := os.MkdirAll(dbDir, 0o755); err != nil {
			cleanupOnErr()
			return nil, err
		}
		if err := os.MkdirAll(walDir, 0o755); err != nil {
			cleanupOnErr()
			return nil, err
		}
		db, err := treedb.Open(treedb.OptionsFor(prof, dbDir))
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		c.dbs = append(c.dbs, db)

		wal, err := safekeeper.OpenGroupWALStore(walDir, safekeeper.DiskWALOptions{
			DisableSync: !fsync,
		})
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		c.wals = append(c.wals, wal)

		eng, err := safekeeper.NewEngine(safekeeper.EngineConfig{
			LocalNodeID:  id,
			Workers:      2,
			TickInterval: 10 * time.Millisecond,
			WALStore:     wal,
			Transport:    c.transports[idx],
		})
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		c.engines = append(c.engines, eng)

		l, err := eng.OpenLoglet(ctx, safekeeper.Config{
			PartitionID:           partID,
			Epoch:                 epoch,
			LocalNodeID:           id,
			NodeIDs:               nodeIDs,
			InitialCampaignNodeID: 1,
			Transport:             c.transports[idx],
			TickInterval:          10 * time.Millisecond,
			ElectionTick:          10,
			HeartbeatTick:         1,
		})
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		c.loglets = append(c.loglets, l)
	}

	leaderID, err := c.loglets[0].WaitLeader(ctx)
	if err != nil {
		cleanupOnErr()
		return nil, fmt.Errorf("m4 oltp cluster WaitLeader: %w", err)
	}
	leaderIdx := 0
	for i, id := range nodeIDs {
		if id == leaderID {
			leaderIdx = i
			break
		}
	}

	bounds := replication.RangeBounds{StartKey: []byte("oltp/"), EndKey: []byte("oltp/\xff")}
	bPrimary := bounds.Clone()
	primary, err := virtuallog.OpenPartitionHost(ctx, virtuallog.PartitionHostConfig{
		PartitionID:            partID,
		OwnerID:                fmt.Sprintf("oltp-node-%d", nodeIDs[leaderIdx]),
		SharedDB:               c.dbs[leaderIdx],
		RangeBounds:            &bPrimary,
		RangeEpoch:             1,
		Loglet:                 c.loglets[leaderIdx],
		ApplyFuncFactory:       m3KVApplyFuncFactory,
		CanBatchApply:          m3CanBatchKV,
		AllowNoSnapshotBackend: true,
	})
	if err != nil {
		cleanupOnErr()
		return nil, err
	}
	c.primary = primary

	for i := range c.loglets {
		if i == leaderIdx {
			continue
		}
		bRep := bounds.Clone()
		fHost, err := virtuallog.OpenReplicaHost(ctx, virtuallog.PartitionHostConfig{
			PartitionID:            partID,
			OwnerID:                fmt.Sprintf("oltp-node-%d", nodeIDs[i]),
			SharedDB:               c.dbs[i],
			RangeBounds:            &bRep,
			RangeEpoch:             1,
			Loglet:                 c.loglets[i],
			ApplyFuncFactory:       m3KVApplyFuncFactory,
			CanBatchApply:          m3CanBatchKV,
			AllowNoSnapshotBackend: true,
		}, virtuallog.ReplicaOptions{
			AutoStartTailing: true,
			PollInterval:     10 * time.Millisecond,
		})
		if err != nil {
			cleanupOnErr()
			return nil, err
		}
		c.followers = append(c.followers, fHost)
	}
	return c, nil
}

func (c *m4OLTPCluster) put(ctx context.Context, key string, val []byte) error {
	payload := m3EncodeKVBatchPut([]m3KVEntry{{Key: key, Val: val}})
	_, err := c.primary.Propose(ctx, "", payload, nil)
	return err
}

func (c *m4OLTPCluster) close() {
	if c == nil {
		return
	}
	for _, f := range c.followers {
		if f != nil {
			_ = f.CloseLocalOnly()
		}
	}
	if c.primary != nil {
		_ = c.primary.CloseLocalOnly()
	}
	for _, l := range c.loglets {
		if l != nil {
			_ = l.Close()
		}
	}
	for _, eng := range c.engines {
		if eng != nil {
			_ = eng.Close()
		}
	}
	for _, w := range c.wals {
		if w != nil {
			_ = w.Close()
		}
	}
	for _, tr := range c.transports {
		if tr != nil {
			_ = tr.Close()
		}
	}
	for _, db := range c.dbs {
		if db != nil {
			_ = db.Close()
		}
	}
}

// -----------------------------------------------------------------------------
// Multi-Run Median Aggregation (Preserving Non-Median Safety Invariants)
// -----------------------------------------------------------------------------

func medianM4ParallelCommit(runs []*M4ParallelCommitResult) *M4ParallelCommitResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M4ParallelCommitResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].ParallelToSingleRatio < cp[j].ParallelToSingleRatio
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		if !r.GatewaySmokePassed {
			med.GatewaySmokePassed = false
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM4FlashSaleElle(runs []*M4FlashSaleElleResult) *M4FlashSaleElleResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M4FlashSaleElleResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].FlashSaleOpsPerSec < cp[j].FlashSaleOpsPerSec
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.DoubleSells > med.DoubleSells {
			med.DoubleSells = r.DoubleSells
		}
		if r.BalanceLeaks > med.BalanceLeaks {
			med.BalanceLeaks = r.BalanceLeaks
		}
		if r.Deadlocks > med.Deadlocks {
			med.Deadlocks = r.Deadlocks
		}
		if r.FatalErrors > med.FatalErrors {
			med.FatalErrors = r.FatalErrors
		}
		if !r.ConservationPassed {
			med.ConservationPassed = false
		}
		if r.ElleAnomalies > med.ElleAnomalies {
			med.ElleAnomalies = r.ElleAnomalies
			med.ElleAnomalyDetails = append([]string(nil), r.ElleAnomalyDetails...)
		}
		if !r.EllePassed {
			med.EllePassed = false
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM4SIVsSSI(runs []*M4SIVsSSIResult) *M4SIVsSSIResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M4SIVsSSIResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].SIThroughputRatio < cp[j].SIThroughputRatio
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		if r.SIRefreshRPCs > med.SIRefreshRPCs {
			med.SIRefreshRPCs = r.SIRefreshRPCs
		}
		if r.SSIRefreshRPCs < med.SSIRefreshRPCs {
			med.SSIRefreshRPCs = r.SSIRefreshRPCs
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM4ZeroCopyClone(runs []*M4ZeroCopyCloneResult) *M4ZeroCopyCloneResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M4ZeroCopyCloneResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].CloneWallMS < cp[j].CloneWallMS
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		if r.DataBlobBytesUploaded > med.DataBlobBytesUploaded {
			med.DataBlobBytesUploaded = r.DataBlobBytesUploaded
		}
		if r.BackendObjectPutCount > med.BackendObjectPutCount {
			med.BackendObjectPutCount = r.BackendObjectPutCount
		}
		if r.BackendObjectPutBytes > med.BackendObjectPutBytes {
			med.BackendObjectPutBytes = r.BackendObjectPutBytes
		}
		if !r.SourceCloneIsolated {
			med.SourceCloneIsolated = false
		}
		if !r.MultiRootGCWALPreserved {
			med.MultiRootGCWALPreserved = false
		}
		if r.MultiRootGCOrphansDeleted < med.MultiRootGCOrphansDeleted {
			med.MultiRootGCOrphansDeleted = r.MultiRootGCOrphansDeleted
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

func medianM4QueryOnlyIsolation(runs []*M4QueryOnlyIsolationResult) *M4QueryOnlyIsolationResult {
	if len(runs) == 1 {
		return runs[0]
	}
	cp := make([]*M4QueryOnlyIsolationResult, len(runs))
	copy(cp, runs)
	sort.Slice(cp, func(i, j int) bool {
		return cp[i].OLTPWriteP99DeltaPct < cp[j].OLTPWriteP99DeltaPct
	})
	med := *cp[len(cp)/2]
	allPassed := true
	for _, r := range runs {
		if !r.TelemetryValid {
			med.TelemetryValid = false
		}
		if r.Errors > med.Errors {
			med.Errors = r.Errors
		}
		if r.OLTPPrimaryRPCs > med.OLTPPrimaryRPCs {
			med.OLTPPrimaryRPCs = r.OLTPPrimaryRPCs
		}
		if r.RaftVotes > med.RaftVotes {
			med.RaftVotes = r.RaftVotes
		}
		if r.WALBytesWritten > med.WALBytesWritten {
			med.WALBytesWritten = r.WALBytesWritten
		}
		if !r.OLAPResultsVerified {
			med.OLAPResultsVerified = false
		}
		if !r.WriteRedirectRejected {
			med.WriteRedirectRejected = false
		}
		if !r.GatePassed {
			allPassed = false
		}
	}
	med.GatePassed = allPassed
	return &med
}

// -----------------------------------------------------------------------------
// Report Rendering & Export
// -----------------------------------------------------------------------------

// WriteJSON persists the M4SuiteReport as indented JSON.
func (r *M4SuiteReport) WriteJSON(dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(dstPath, raw, 0o644)
}

// WriteMarkdown persists the rendered Markdown scorecard.
func (r *M4SuiteReport) WriteMarkdown(dstPath string) error {
	if err := os.MkdirAll(filepath.Dir(dstPath), 0o755); err != nil {
		return err
	}
	return os.WriteFile(dstPath, []byte(r.RenderMarkdown()), 0o644)
}

// RenderMarkdown renders a concise, honest Markdown summary of all executed M4 cells.
func (r *M4SuiteReport) RenderMarkdown() string {
	var b strings.Builder
	fmt.Fprintf(&b, "# M4 Distributed OLTP, Jepsen Elle, Zero-Copy Branching & Query-Only OLAP Benchmark Report\n\n")
	fmt.Fprintf(&b, "- Timestamp: `%s`\n", r.Timestamp.Format(time.RFC3339))
	fmt.Fprintf(&b, "- Scale: `%s` | FSync: `%v` | Repeats: `%d` | Overall: **%s**\n\n",
		r.Scale, r.FSync, r.Repeats, passFail(r.Passed))

	if g1 := r.ParallelCommit; g1 != nil {
		fmt.Fprintf(&b, "## Gate M4-G1: 1-RTT Parallel Commit Latency (Injected %.1f ms Inter-Shard RTT)\n\n", g1.InjectedRTTMS)
		fmt.Fprintf(&b, "_Disclosure: %s._\n\n", g1.RTTMechanismDisclosure)
		fmt.Fprintf(&b, "| Shards | 1-Shard p50 / p99 (ms) | 3-Shard 1-RTT p50 / p99 (ms) | 3-Shard 2-RTT 2PC p50 / p99 (ms) | 1-RTT / 1-Shard Ratio | 2PC / 1-Shard Ratio | FastPath / Parallel / Async | Gateway Smoke | Errors | Gate |\n")
		fmt.Fprintf(&b, "|---:|---|---|---|---:|---:|---|---|---:|---|\n")
		fmt.Fprintf(&b, "| %d | %.2f / %.2f | **%.2f** / %.2f | %.2f / %.2f | **%.3fx** | %.3fx | %d / %d / %d | %v | %d | **%s** |\n\n",
			g1.Shards,
			g1.SingleShardLatency.P50MS, g1.SingleShardLatency.P99MS,
			g1.ThreeShardParallelLatency.P50MS, g1.ThreeShardParallelLatency.P99MS,
			g1.ThreeShardTwoPCLatency.P50MS, g1.ThreeShardTwoPCLatency.P99MS,
			g1.ParallelToSingleRatio, g1.TwoPCToSingleRatio,
			g1.SingleRangeFastPath, g1.ParallelCommits, g1.AsyncResolved,
			g1.GatewaySmokePassed, g1.Errors, passFail(g1.GatePassed))
	}

	if g2 := r.FlashSaleElle; g2 != nil {
		fmt.Fprintf(&b, "## Gate M4-G2: High-Contention `qty=1` Flash-Sale & Jepsen `Elle` Strict Serializability\n\n")
		fmt.Fprintf(&b, "| Attempted Txns | Sold / Restocked / OOS | Conflict Aborts | Double-Sells / Balance Leaks / Deadlocks | Flash-Sale ops/s (p50 / p99 ms) | Elle Committed / Nemesis / Splits | Elle Anomalies | Gate |\n")
		fmt.Fprintf(&b, "|---:|---|---:|---|---|---|---:|---|\n")
		fmt.Fprintf(&b, "| %d | %d / %d / %d | %d | **%d / %d / %d** | %.1f (%.2f / %.2f) | %d / %d / %d | **%d** | **%s** |\n\n",
			g2.AttemptedTxns, g2.SoldCount, g2.RestockedCount, g2.OutOfStockCount,
			g2.ConflictAborts, g2.DoubleSells, g2.BalanceLeaks, g2.Deadlocks,
			g2.FlashSaleOpsPerSec, g2.FlashSaleLatency.P50MS, g2.FlashSaleLatency.P99MS,
			g2.ElleCommittedTxns, g2.ElleNemesisEvents, g2.ElleSplitsExecuted,
			g2.ElleAnomalies, passFail(g2.GatePassed))
	}

	if g3 := r.SIVsSSI; g3 != nil {
		fmt.Fprintf(&b, "## Gate M4-G3: `SI` vs `SSI` Read-Heavy Multi-Shard Unlock (`%dR + %dW` across `%d` shards)\n\n",
			g3.ReadsPerTxn, g3.WritesPerTxn, g3.Shards)
		fmt.Fprintf(&b, "| SSI ops/s (p50 / p99 ms) | SI ops/s (p50 / p99 ms) | SI / SSI Speedup | SSI Refresh RPCs | SI Refresh RPCs | SSI / SI Aborts | Errors | Gate |\n")
		fmt.Fprintf(&b, "|---|---|---:|---:|---:|---|---:|---|\n")
		fmt.Fprintf(&b, "| %.1f (%.2f / %.2f) | **%.1f** (%.2f / %.2f) | **%.2fx** | %d | **%d** | %d / %d | %d | **%s** |\n\n",
			g3.SSIOpsPerSec, g3.SSILatency.P50MS, g3.SSILatency.P99MS,
			g3.SIOpsPerSec, g3.SILatency.P50MS, g3.SILatency.P99MS,
			g3.SIThroughputRatio, g3.SSIRefreshRPCs, g3.SIRefreshRPCs,
			g3.SSISerializationAborts, g3.SISerializationAborts, g3.Errors, passFail(g3.GatePassed))
	}

	if g4 := r.ZeroCopyClone; g4 != nil {
		fmt.Fprintf(&b, "## Gate M4-G4: `< 1.0 s` Zero-Copy `CLONE DATABASE` (Local `S3Sim` %.1fms PUT / %.1fms GET)\n\n",
			g4.S3PutLatencyMS, g4.S3GetLatencyMS)
		fmt.Fprintf(&b, "_Disclosure: %s._\n\n", g4.StorageDisclosure)
		fmt.Fprintf(&b, "| Source Dataset (MiB) | Ranges Cloned | Clone Wall (ms) | Data Blob PUTs / Bytes | Manifest PUTs / Bytes | Isolated | MultiRootGC Orphans / WAL Safe | Gate |\n")
		fmt.Fprintf(&b, "|---:|---:|---:|---|---|---|---|---|\n")
		fmt.Fprintf(&b, "| %.2f | %d | **%.2f** | **%d / %d** | %d / %d | %v | %d / %v | **%s** |\n\n",
			float64(g4.SourceDatasetBytes)/(1024*1024), g4.RangesCloned, g4.CloneWallMS,
			g4.BackendObjectPutCount, g4.BackendObjectPutBytes,
			g4.BackendManifestPutCount, g4.ManifestBytesUploaded,
			g4.SourceCloneIsolated, g4.MultiRootGCOrphansDeleted, g4.MultiRootGCWALPreserved,
			passFail(g4.GatePassed))
	}

	if g5 := r.QueryOnlyIsolation; g5 != nil {
		fmt.Fprintf(&b, "## Gate M4-G5: Stateless `--role=query-only` OLAP Isolation\n\n")
		fmt.Fprintf(&b, "_Disclosure: %s._\n\n", g5.TopologyDisclosure)
		fmt.Fprintf(&b, "| Baseline OLTP p50 / p99 (ms) | Concurrent OLTP p50 / p99 (ms) | OLTP p99 Delta (%%) | OLAP GROUP BY Queries (Rows Scanned) | OLTP RPCs / Votes / WAL | Write Redirect | Errors | Gate |\n")
		fmt.Fprintf(&b, "|---|---|---:|---|---|---|---:|---|\n")
		fmt.Fprintf(&b, "| %.2f / %.2f | %.2f / %.2f | **%+.2f%%** | %d (%d) | **%d / %d / %d** | %v | %d | **%s** |\n\n",
			g5.BaselineOLTPWriteLatency.P50MS, g5.BaselineOLTPWriteLatency.P99MS,
			g5.ConcurrentOLTPLatency.P50MS, g5.ConcurrentOLTPLatency.P99MS,
			g5.OLTPWriteP99DeltaPct, g5.OLAPQueriesCompleted, g5.OLAPRowsScanned,
			g5.OLTPPrimaryRPCs, g5.RaftVotes, g5.WALBytesWritten,
			g5.WriteRedirectRejected, g5.Errors, passFail(g5.GatePassed))
	}

	return b.String()
}
