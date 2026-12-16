package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"math/bits"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/lib/pq"
)

const verificationBatch = 128

var errUnsupported = errors.New("unsupported operation")

type client interface {
	insert(context.Context, []record) error
	update(context.Context, record) error
	read(context.Context, int64) (record, error)
	scan(context.Context, int64, int64) ([]record, error)
	count(context.Context) (int64, error)
	close() error
}

type backend struct {
	admin       client
	connect     func(context.Context) (client, error)
	cleanup     func(context.Context) error
	ackEvidence string
}

type loadReport struct {
	Seconds           float64 `json:"seconds"`
	BatchSize         int     `json:"batch_size"`
	AttemptedRows     int     `json:"attempted_rows"`
	AcknowledgedRows  int     `json:"acknowledged_rows"`
	AttemptedBatches  int     `json:"attempted_batches"`
	AcknowledgedBatch int     `json:"acknowledged_batches"`
	Errors            int     `json:"errors"`
}

type histogram [64]uint64

type latency struct {
	P50  uint64    `json:"p50"`
	P95  uint64    `json:"p95"`
	P99  uint64    `json:"p99"`
	Bins histogram `json:"log2_histogram"`
}

type phaseReport struct {
	Seconds         float64        `json:"seconds"`
	OpsPerSecond    float64        `json:"ops_per_second"`
	Planned         int            `json:"planned"`
	Attempted       int            `json:"attempted"`
	Completed       int            `json:"completed"`
	Errors          int            `json:"errors"`
	Timeouts        int            `json:"timeouts"`
	Conflicts       int            `json:"conflicts"`
	Counts          map[string]int `json:"counts"`
	AttemptedCounts map[string]int `json:"attempted_counts"`
	Reads           int            `json:"reads"`
	Writes          int            `json:"writes"`
	Scans           int            `json:"scans"`
	ScanRows        int            `json:"scan_rows"`
	TraceChecksum   string         `json:"trace_checksum"`
	Latency         latency        `json:"latency_ns"`
}

type verification struct {
	Passed           bool   `json:"passed"`
	ExpectedRows     int64  `json:"expected_rows"`
	ActualRows       int64  `json:"actual_rows"`
	CheckedRows      int64  `json:"checked_rows"`
	ExpectedChecksum string `json:"expected_checksum,omitempty"`
	ActualChecksum   string `json:"actual_checksum,omitempty"`
	Error            string `json:"error,omitempty"`
	cause            error
}

func runCell(ctx context.Context, cfg config, open func(context.Context, config) (backend, error)) (r result) {
	r = result{
		SchemaVersion: 1,
		Status:        "failed",
		Arm:           cfg.Arm,
		Workload:      cfg.Workload,
		EngineSHA:     cfg.EngineSHA,
		Durability:    "durable",
		Config:        cfg,
		ActualTarget:  cfg.Target,
		Warmup:        phaseReport{Planned: cfg.WarmupOps},
		Measurement:   phaseReport{Planned: cfg.Ops},
	}
	if cfg.Arm != embeddedSQL && !cfg.Precreated {
		// Leave room for the index name suffix within PostgreSQL's 63-byte
		// identifier limit. The generated name belongs to one cell.
		suffix := "_" + strings.ToLower(rand.Text())
		prefix := cfg.Target[:min(len(cfg.Target), 63-len("_id_idx")-len(suffix))]
		cfg.Target = prefix + suffix
		r.ActualTarget = cfg.Target
	}
	ctx, cancel := context.WithTimeout(ctx, cfg.Timeout)
	defer cancel()
	setupCtx, setupCancel := context.WithTimeout(ctx, cfg.OpTimeout)
	target, err := open(setupCtx, cfg)
	err = finishOperation(setupCtx, setupCancel, err)
	r.AckEvidence = target.ackEvidence
	var clients []client
	defer func() {
		cleanupCtx, done := context.WithTimeout(context.WithoutCancel(ctx), cfg.OpTimeout)
		var cleanupErr error
		for _, c := range clients {
			cleanupErr = errors.Join(cleanupErr, c.close())
		}
		if target.cleanup != nil {
			cleanupErr = errors.Join(cleanupErr, target.cleanup(cleanupCtx))
		}
		cleanupErr = finishOperation(cleanupCtx, done, cleanupErr)
		if cleanupErr != nil {
			r.Status = "failed"
			r.CleanupError = cleanupErr.Error()
		}
	}()
	if err != nil {
		r.Reason = fmt.Sprintf("setup: %v", err)
		if errors.Is(err, errUnsupported) {
			r.Status = "unsupported"
		}
		return r
	}
	emptyCtx, emptyDone := context.WithTimeout(ctx, cfg.OpTimeout)
	initialRows, err := target.admin.count(emptyCtx)
	err = finishOperation(emptyCtx, emptyDone, err)
	if err != nil || initialRows != 0 {
		r.Reason = fmt.Sprintf("expected an empty target, got %d rows (error: %v)", initialRows, err)
		if errors.Is(err, errUnsupported) {
			r.Status = "unsupported"
		}
		return r
	}

	r.Load, err = loadRecords(ctx, cfg, target.admin)
	if err != nil {
		r.Reason = fmt.Sprintf("load: %v", err)
		if errors.Is(err, errUnsupported) {
			r.Status = "unsupported"
		}
		return r
	}

	workers := make([]workerState, cfg.Clients)
	for i := range workers {
		connectCtx, done := context.WithTimeout(ctx, cfg.OpTimeout)
		c, err := target.connect(connectCtx)
		if c != nil {
			clients = append(clients, c)
		}
		err = finishOperation(connectCtx, done, err)
		if err != nil {
			r.Reason = fmt.Sprintf("connect worker %d: %v", i, err)
			if errors.Is(err, errUnsupported) {
				r.Status = "unsupported"
			}
			return r
		}
		workers[i].versions = make(map[int64]uint64)
	}

	r.Warmup, err = runPhase(ctx, cfg, false, workers, clients)
	if err == nil {
		r.Measurement, err = runPhase(ctx, cfg, true, workers, clients)
		if err != nil {
			r.Reason = fmt.Sprintf("measurement: %v", err)
		}
	} else {
		r.Reason = fmt.Sprintf("warmup: %v", err)
	}
	if errors.Is(err, errUnsupported) {
		r.Status = "unsupported"
	}
	r.Verification = verify(ctx, cfg, target.admin, workers)
	if err == nil {
		switch {
		case errors.Is(r.Verification.cause, errUnsupported):
			r.Status = "unsupported"
			r.Reason = fmt.Sprintf("verification: %s", r.Verification.Error)
		case ctx.Err() != nil:
			r.Verification.Passed = false
			r.Reason = fmt.Sprintf("cell: %v", ctx.Err())
		case r.Verification.Passed:
			if cfg.MeasureDir != "" {
				size, err := measureDirBytes(ctx, cfg.MeasureDir)
				if err != nil {
					r.Reason = fmt.Sprintf("disk measurement: %v", err)
					return r
				}
				r.DiskBytesBeforeCleanup = &size
			}
			r.Status = "passed"
		default:
			r.Reason = fmt.Sprintf("verification: %s", r.Verification.Error)
		}
	}
	return r
}

func measureDirBytes(ctx context.Context, path string) (int64, error) {
	timer := time.NewTimer(250 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-timer.C:
	}

	path = filepath.Clean(path)
	root, err := os.Lstat(path)
	if err != nil {
		return 0, err
	}
	if !root.IsDir() {
		return 0, fmt.Errorf("%q must be a directory", path)
	}
	var size int64
	err = filepath.WalkDir(path, func(_ string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		if entry.Type().IsRegular() {
			info, err := entry.Info()
			if err != nil {
				return err
			}
			if info.Mode().IsRegular() {
				size += info.Size()
			}
		}
		return nil
	})
	if err == nil {
		err = ctx.Err()
	}
	return size, err
}

func finishOperation(ctx context.Context, cancel context.CancelFunc, err error) error {
	if err == nil {
		err = ctx.Err()
	}
	cancel()
	return err
}

func loadRecords(ctx context.Context, cfg config, c client) (r loadReport, err error) {
	start := time.Now()
	defer func() { r.Seconds = time.Since(start).Seconds() }()
	r.BatchSize = cfg.LoadBatch
	batch := make([]record, cfg.LoadBatch)
	for first := 0; first < cfg.Records; first += cfg.LoadBatch {
		rows := batch[:min(cfg.LoadBatch, cfg.Records-first)]
		for offset := range rows {
			rows[offset] = makeRecord(cfg, int64(first+offset), 0)
		}
		r.AttemptedRows += len(rows)
		r.AttemptedBatches++
		opCtx, cancel := context.WithTimeout(ctx, cfg.OpTimeout)
		insertErr := c.insert(opCtx, rows)
		if insertErr == nil {
			r.AcknowledgedRows += len(rows)
			r.AcknowledgedBatch++
		}
		err := finishOperation(opCtx, cancel, insertErr)
		if err != nil {
			r.Errors++
			return r, fmt.Errorf("batch starting at %d: %w", first, err)
		}
	}
	return r, nil
}

type workerReport struct {
	attempts, completed            [operationCount]int
	reads, writes, scans, scanRows int
	errors, timeouts, conflicts    int
	trace                          [sha256.Size]byte
	histogram                      histogram
	err                            error
}

func runPhase(ctx context.Context, cfg config, measured bool, state []workerState, clients []client) (phaseReport, error) {
	total, phase := cfg.WarmupOps, uint64(0)
	if measured {
		total, phase = cfg.Ops, 1
	}
	workerResults := make([]workerReport, len(clients))
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var wg sync.WaitGroup
	start := make(chan struct{})
	for i, c := range clients {
		n := total / len(clients)
		if i < total%len(clients) {
			n++
		}
		wg.Go(func() {
			g := newGenerator(cfg, i, phase)
			trace := sha256.New()
			<-start
			for ordinal := 0; ordinal < n && ctx.Err() == nil; ordinal++ {
				req := g.next(state[i].inserts)
				stats := &workerResults[i]
				stats.attempts[req.kind]++
				traceOperation(trace, req)
				opCtx, opCancel := context.WithTimeout(ctx, cfg.OpTimeout)
				begin := time.Now()
				err := execute(opCtx, cfg, c, req, &state[i], phaseRevision(measured, ordinal), stats)
				d := time.Since(begin)
				ctxErr := opCtx.Err()
				opCancel()
				if err == nil {
					err = ctxErr
				}
				if err != nil {
					stats.errors++
					if isTimeout(err) || errors.Is(ctxErr, context.DeadlineExceeded) {
						stats.timeouts++
					}
					var pqErr *pq.Error
					if errors.As(err, &pqErr) && (pqErr.Code.Class() == "40" || pqErr.Code == "23505") {
						stats.conflicts++
					}
					stats.err = fmt.Errorf("worker %d %s id=%d: %w", i, operationNames[req.kind], req.id, err)
					cancel()
					break
				}
				stats.completed[req.kind]++
				stats.histogram[bits.Len64(uint64(d))]++
			}
			copy(workerResults[i].trace[:], trace.Sum(nil))
		})
	}
	begin := time.Now()
	close(start)
	wg.Wait()
	r := summarizePhase(total, time.Since(begin), workerResults)
	for _, w := range workerResults {
		if w.err != nil && !errors.Is(w.err, context.Canceled) {
			return r, w.err
		}
	}
	if r.Completed != r.Planned || r.Errors != 0 {
		return r, fmt.Errorf("completed %d of %d operations with %d errors", r.Completed, r.Planned, r.Errors)
	}
	return r, nil
}

func isTimeout(err error) bool {
	var opErr net.Error
	return errors.Is(err, context.DeadlineExceeded) || errors.As(err, &opErr) && opErr.Timeout()
}

func execute(ctx context.Context, cfg config, c client, req request, w *workerState, revision uint64, stats *workerReport) error {
	switch req.kind {
	case read, readModifyWrite:
		row, err := c.read(ctx, req.id)
		if err != nil {
			return err
		}
		stats.reads++
		if err := checkRecord(makeRecord(cfg, req.id, w.versions[req.id]), row); err != nil || req.kind == read {
			return err
		}
	case scan:
		rows, err := c.scan(ctx, req.id, req.id+int64(cfg.ScanLength)-1)
		if err != nil {
			return err
		}
		stats.scans++
		stats.scanRows += len(rows)
		if len(rows) != cfg.ScanLength {
			return fmt.Errorf("scan returned %d rows, expected %d", len(rows), cfg.ScanLength)
		}
		for i, row := range rows {
			if err := checkRecord(makeRecord(cfg, req.id+int64(i), 0), row); err != nil {
				return err
			}
		}
		return nil
	}
	row := makeRecord(cfg, req.id, revision)
	if req.kind == insert {
		if err := c.insert(ctx, []record{row}); err != nil {
			return err
		}
		w.inserts++
	} else if err := c.update(ctx, row); err != nil {
		return err
	}
	stats.writes++
	w.versions[req.id] = revision
	return nil
}

func checkRecord(want, got record) error {
	if got.ID != want.ID || got.Bucket != want.Bucket || !bytes.Equal(got.Payload, want.Payload) {
		return fmt.Errorf("record mismatch for id=%d: returned id=%d bucket=%d payload_bytes=%d", want.ID, got.ID, got.Bucket, len(got.Payload))
	}
	return nil
}

func traceOperation(trace hash.Hash, req request) {
	var buf [9]byte
	buf[0] = byte(req.kind)
	binary.LittleEndian.PutUint64(buf[1:], uint64(req.id))
	_, _ = trace.Write(buf[:])
}

func summarizePhase(total int, elapsed time.Duration, workers []workerReport) phaseReport {
	trace := sha256.New()
	r := phaseReport{
		Seconds:         elapsed.Seconds(),
		Planned:         total,
		Counts:          make(map[string]int),
		AttemptedCounts: make(map[string]int),
	}
	for _, name := range operationNames {
		r.Counts[name] = 0
		r.AttemptedCounts[name] = 0
	}
	for _, w := range workers {
		r.Errors += w.errors
		r.Timeouts += w.timeouts
		r.Conflicts += w.conflicts
		r.Reads += w.reads
		r.Writes += w.writes
		r.Scans += w.scans
		r.ScanRows += w.scanRows
		for kind, name := range operationNames {
			r.Counts[name] += w.completed[kind]
			r.AttemptedCounts[name] += w.attempts[kind]
			r.Completed += w.completed[kind]
			r.Attempted += w.attempts[kind]
		}
		for i, count := range w.histogram {
			r.Latency.Bins[i] += count
		}
		_, _ = trace.Write(w.trace[:])
	}
	r.TraceChecksum = fmt.Sprintf("%x", trace.Sum(nil))
	if r.Completed != 0 && elapsed > 0 {
		r.OpsPerSecond = float64(r.Completed) / r.Seconds
	}
	r.Latency.P50 = percentile(r.Latency.Bins, r.Completed, 50)
	r.Latency.P95 = percentile(r.Latency.Bins, r.Completed, 95)
	r.Latency.P99 = percentile(r.Latency.Bins, r.Completed, 99)
	return r
}

func percentile(h histogram, total, percentile int) uint64 {
	if total == 0 {
		return 0
	}
	target := uint64((int64(total)*int64(percentile) + 99) / 100)
	var count uint64
	for i, n := range h {
		count += n
		if count >= target {
			return (uint64(1) << i) - 1
		}
	}
	return 0
}

func readOne(ctx context.Context, c client, id int64) (record, error) {
	row, err := c.read(ctx, id)
	if errors.Is(err, sql.ErrNoRows) {
		return record{}, fmt.Errorf("missing id=%d: %w", id, err)
	}
	return row, err
}

func verify(ctx context.Context, cfg config, c client, workers []workerState) (r verification) {
	r.ExpectedRows = int64(cfg.Records)
	for _, w := range workers {
		r.ExpectedRows += w.inserts
	}
	opCtx, cancel := context.WithTimeout(ctx, cfg.OpTimeout)
	actual, err := c.count(opCtx)
	err = finishOperation(opCtx, cancel, err)
	r.ActualRows = actual
	if err != nil {
		r.cause = err
		r.Error = err.Error()
		return r
	}
	if r.ActualRows != r.ExpectedRows {
		r.Error = fmt.Sprintf("cardinality %d, expected %d", r.ActualRows, r.ExpectedRows)
		return r
	}
	wantHash, gotHash := sha256.New(), sha256.New()
	defer func() {
		r.ExpectedChecksum = fmt.Sprintf("%x", wantHash.Sum(nil))
		r.ActualChecksum = fmt.Sprintf("%x", gotHash.Sum(nil))
	}()
	check := func(id int64, w workerState, got record) bool {
		want := makeRecord(cfg, id, w.versions[id])
		hashRecord(wantHash, want)
		hashRecord(gotHash, got)
		r.CheckedRows++
		if err := checkRecord(want, got); err != nil {
			r.Error = err.Error()
			return false
		}
		return true
	}
	for start := 0; start < cfg.Records; start += verificationBatch {
		end := min(cfg.Records, start+verificationBatch)
		opCtx, cancel := context.WithTimeout(ctx, cfg.OpTimeout)
		rows, err := c.scan(opCtx, int64(start), int64(end-1))
		err = finishOperation(opCtx, cancel, err)
		if err != nil {
			r.cause = err
			r.Error = fmt.Sprintf("verify initial range starting at %d: %v", start, err)
			return r
		}
		if len(rows) != end-start {
			r.Error = fmt.Sprintf("verify initial range starting at %d found %d rows, expected %d", start, len(rows), end-start)
			return r
		}
		for i, got := range rows {
			id := start + i
			if !check(int64(id), workers[id%len(workers)], got) {
				return r
			}
		}
	}
	for i, w := range workers {
		g := generator{cfg: cfg, worker: int64(i)}
		for ordinal := int64(0); ordinal < w.inserts; ordinal++ {
			id := g.insertID(ordinal)
			opCtx, cancel := context.WithTimeout(ctx, cfg.OpTimeout)
			row, err := readOne(opCtx, c, id)
			err = finishOperation(opCtx, cancel, err)
			if err != nil {
				r.cause = err
				r.Error = err.Error()
				return r
			}
			if !check(id, w, row) {
				return r
			}
		}
	}
	r.Passed = r.CheckedRows == r.ExpectedRows
	return r
}

func hashRecord(h hash.Hash, row record) {
	var buf [24]byte
	binary.LittleEndian.PutUint64(buf[:8], uint64(row.ID))
	binary.LittleEndian.PutUint64(buf[8:16], uint64(row.Bucket))
	binary.LittleEndian.PutUint64(buf[16:], uint64(len(row.Payload)))
	_, _ = h.Write(buf[:])
	_, _ = h.Write(row.Payload)
}
