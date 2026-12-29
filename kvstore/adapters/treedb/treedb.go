package treedbadapter

import (
	"context"
	"errors"
	"fmt"
	"math"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/treedb-bench/kvstore"
	treedb "treedb.dev"
)

const defaultTreeDBAdapterCloseWait = 5 * time.Second

// DB adapts TreeDB's public API to kvstore interfaces.
type DB struct {
	DB               *treedb.DB
	NameStr          string
	readWorkers      atomic.Int32
	readBatchGetMany func(db *treedb.DB, keys [][]byte) ([][]byte, error)

	closeMu                sync.Mutex
	closing                bool
	underlyingCloseStarted bool
	closeDoneCh            chan struct{}
	finalCloseErr          error
	timedOutCloseErr       error
	inFlightCheckpoints    int
	checkpointsDoneCh      chan struct{}
	CloseWaitTimeout       time.Duration
	CheckpointHook         func(*treedb.DB) error
	CloseHook              func(*treedb.DB) error
	StatsHook              func(*treedb.DB) map[string]string
	QueuePendingHook       func(*treedb.DB) (bool, error)
	nowFn                  func() time.Time
}

func (d *DB) now() time.Time {
	if d != nil && d.nowFn != nil {
		return d.nowFn()
	}
	return time.Now()
}

const (
	readBatchGetManyMinKeys      = 32
	readBatchDupHeavyMinKeyCount = 8
)

func Wrap(db *treedb.DB) *DB {
	return wrapNamedWithReadWorkers(db, "TreeDB", runtime.GOMAXPROCS(0))
}

func WrapNamed(db *treedb.DB, name string) *DB {
	return wrapNamedWithReadWorkers(db, name, runtime.GOMAXPROCS(0))
}

func wrapNamedWithReadWorkers(db *treedb.DB, name string, workers int) *DB {
	out := &DB{
		DB:      db,
		NameStr: name,
		readBatchGetMany: func(innerDB *treedb.DB, keys [][]byte) ([][]byte, error) {
			return innerDB.GetMany(keys)
		},
	}
	out.setReadWorkers(workers)
	return out
}

func normalizeReadWorkers(workers int) int {
	if workers < 1 {
		return 1
	}
	if workers > math.MaxInt32 {
		return math.MaxInt32
	}
	return workers
}

func dedupeReadBatchKeys(keys [][]byte) [][]byte {
	if len(keys) < 2 {
		return keys
	}
	seen := make(map[string]struct{}, len(keys))
	unique := make([][]byte, 0, len(keys))
	for _, key := range keys {
		keyID := string(key)
		if _, ok := seen[keyID]; ok {
			continue
		}
		seen[keyID] = struct{}{}
		unique = append(unique, key)
	}
	return unique
}

func shouldReadBatchUseGetMany(db *treedb.DB, totalKeys, uniqueKeys, workers int) bool {
	if db == nil || workers <= 1 || uniqueKeys <= 1 {
		return false
	}
	plannedWorkers, willParallelize := db.GetManyParallelPlan(uniqueKeys)
	if willParallelize && plannedWorkers > workers {
		return false
	}
	if uniqueKeys >= readBatchGetManyMinKeys {
		return true
	}
	return totalKeys >= readBatchDupHeavyMinKeyCount && uniqueKeys*2 <= totalKeys
}

func (d *DB) setReadWorkers(workers int) {
	if d == nil {
		return
	}
	d.readWorkers.Store(int32(normalizeReadWorkers(workers)))
}

// SetReadWorkers configures the adapter's internal batch-read worker count.
func (d *DB) SetReadWorkers(workers int) {
	d.setReadWorkers(workers)
}

func (d *DB) Name() string {
	if d.NameStr != "" {
		return d.NameStr
	}
	return "TreeDB"
}

func (d *DB) buildUnderlyingCloseRunnerLocked() func() {
	inner := d.DB
	closeHook := d.CloseHook
	doneCh := d.closeDoneCh
	return func() {
		var err error
		if closeHook != nil {
			err = closeHook(inner)
		} else if inner != nil {
			err = inner.Close()
		}
		d.closeMu.Lock()
		d.finalCloseErr = err
		close(doneCh)
		d.closeMu.Unlock()
	}
}

func (d *DB) startCloseOnce() chan struct{} {
	var runClose func()
	d.closeMu.Lock()
	if d.closing {
		doneCh := d.closeDoneCh
		d.closeMu.Unlock()
		return doneCh
	}
	d.closing = true
	doneCh := make(chan struct{})
	d.closeDoneCh = doneCh
	if d.inFlightCheckpoints == 0 && !d.underlyingCloseStarted {
		d.underlyingCloseStarted = true
		runClose = d.buildUnderlyingCloseRunnerLocked()
	}
	d.closeMu.Unlock()

	if runClose != nil {
		go runClose()
	}
	return doneCh
}

// Close synchronously waits for any in-flight Checkpoint calls to finish and
// closes the underlying TreeDB handle once. Concurrent callers wait for the
// shared shutdown outcome rather than returning nil while shutdown is pending.
func (d *DB) Close() error {
	if d == nil {
		return nil
	}
	doneCh := d.startCloseOnce()
	<-doneCh
	d.closeMu.Lock()
	err := d.finalCloseErr
	d.closeMu.Unlock()
	return err
}

// WaitCloseOutcome waits for an already-initiated Close or CloseWithTimeout to
// finish and returns the underlying close result without starting a new close.
func (d *DB) WaitCloseOutcome() error {
	if d == nil {
		return nil
	}
	d.closeMu.Lock()
	doneCh := d.closeDoneCh
	d.closeMu.Unlock()
	if doneCh == nil {
		return errors.New("treedb adapter: close not started")
	}
	<-doneCh
	d.closeMu.Lock()
	err := d.finalCloseErr
	d.closeMu.Unlock()
	return err
}

// CloseWithTimeout initiates shutdown and waits up to timeout (or
// CloseWaitTimeout when configured) for in-flight Checkpoint calls and the
// underlying Close to complete. When the deadline expires first, it returns a
// timeout error without racing an active Checkpoint; the underlying handle
// closes asynchronously once in-flight checkpoints drain.
func (d *DB) CloseWithTimeout(timeout time.Duration) error {
	if d == nil {
		return nil
	}
	d.closeMu.Lock()
	if d.timedOutCloseErr != nil {
		err := d.timedOutCloseErr
		d.closeMu.Unlock()
		return err
	}
	waitBudget := timeout
	if d.CloseWaitTimeout > 0 {
		waitBudget = d.CloseWaitTimeout
	}
	if waitBudget <= 0 {
		waitBudget = defaultTreeDBAdapterCloseWait
	}
	d.closeMu.Unlock()

	doneCh := d.startCloseOnce()
	timer := time.NewTimer(waitBudget)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	select {
	case <-doneCh:
		d.closeMu.Lock()
		if d.timedOutCloseErr != nil {
			err := d.timedOutCloseErr
			d.closeMu.Unlock()
			return err
		}
		err := d.finalCloseErr
		d.closeMu.Unlock()
		return err
	case <-timer.C:
		timeoutErr := fmt.Errorf("treedb close timed out after %s", waitBudget)
		d.closeMu.Lock()
		if d.timedOutCloseErr == nil {
			d.timedOutCloseErr = timeoutErr
		} else {
			timeoutErr = d.timedOutCloseErr
		}
		d.closeMu.Unlock()
		return timeoutErr
	}
}

func (d *DB) beginTrackedOp(hasHook bool) (*treedb.DB, error) {
	d.closeMu.Lock()
	if d.closing || (d.DB == nil && !hasHook) {
		d.closeMu.Unlock()
		return nil, treedb.ErrClosed
	}
	if d.inFlightCheckpoints == 0 {
		d.checkpointsDoneCh = make(chan struct{})
	}
	d.inFlightCheckpoints++
	inner := d.DB
	d.closeMu.Unlock()
	return inner, nil
}

func (d *DB) endTrackedOp() {
	var lateCloseFn func()
	d.closeMu.Lock()
	d.inFlightCheckpoints--
	if d.inFlightCheckpoints == 0 {
		if d.checkpointsDoneCh != nil {
			close(d.checkpointsDoneCh)
			d.checkpointsDoneCh = nil
		}
		if d.closing && !d.underlyingCloseStarted {
			d.underlyingCloseStarted = true
			lateCloseFn = d.buildUnderlyingCloseRunnerLocked()
		}
	}
	d.closeMu.Unlock()
	if lateCloseFn != nil {
		// Run deferred shutdown asynchronously so the finishing tracked
		// operation can return its own result without waiting for inner.Close().
		go lateCloseFn()
	}
}

func (d *DB) runTrackedCheckpoint() error {
	d.closeMu.Lock()
	hook := d.CheckpointHook
	d.closeMu.Unlock()

	inner, err := d.beginTrackedOp(hook != nil)
	if err != nil {
		return err
	}
	defer d.endTrackedOp()

	if hook != nil {
		return hook(inner)
	}
	return inner.Checkpoint()
}

func (d *DB) Get(key []byte) ([]byte, error) {
	val, err := d.DB.Get(key)
	if errors.Is(err, treedb.ErrClosed) {
		return nil, nil
	}
	return val, err
}

func (d *DB) GetMany(keys [][]byte) ([][]byte, error) {
	vals, err := d.DB.GetMany(keys)
	if errors.Is(err, treedb.ErrClosed) {
		return make([][]byte, len(keys)), nil
	}
	return vals, err
}

func (d *DB) GetManyView(keys [][]byte, fn kvstore.MultiGetViewFunc) error {
	if d == nil || d.DB == nil {
		return kvstore.ErrUnsupported
	}
	if fn == nil {
		return errors.New("treedb adapter: GetManyView nil callback")
	}
	err := d.DB.GetManyView(keys, func(index int, key []byte, value []byte, found bool) error {
		return fn(index, key, value, found)
	})
	if errors.Is(err, treedb.ErrClosed) {
		return nil
	}
	return err
}

func (d *DB) ReadBatch(keys [][]byte) (retErr error) {
	if len(keys) == 0 {
		return nil
	}
	if d == nil || d.DB == nil {
		return kvstore.ErrUnsupported
	}
	workers := int(d.readWorkers.Load())
	if workers < 1 {
		workers = 1
	}
	batchKeys := keys
	if workers > 1 && len(keys) >= readBatchDupHeavyMinKeyCount {
		batchKeys = dedupeReadBatchKeys(keys)
		if shouldReadBatchUseGetMany(d.DB, len(keys), len(batchKeys), workers) {
			// Keep historical post-close behavior for ReadBatch: if no snapshot can
			// be acquired up front, report unsupported instead of ErrClosed.
			probe := d.DB.AcquireSnapshot()
			if probe == nil {
				return kvstore.ErrUnsupported
			}
			if closeErr := probe.Close(); closeErr != nil {
				return closeErr
			}
			getManyFn := d.readBatchGetMany
			if getManyFn == nil {
				getManyFn = func(innerDB *treedb.DB, keys [][]byte) ([][]byte, error) {
					return innerDB.GetMany(keys)
				}
			}
			_, err := getManyFn(d.DB, batchKeys)
			if err == nil || errors.Is(err, treedb.ErrClosed) {
				return nil
			}
			return err
		}
	}
	if len(batchKeys) == 1 || workers <= 1 {
		snap := d.DB.AcquireSnapshot()
		if snap == nil {
			return kvstore.ErrUnsupported
		}
		defer func() {
			if closeErr := snap.Close(); retErr == nil && closeErr != nil {
				retErr = closeErr
			}
		}()
		for _, key := range batchKeys {
			_, err := snap.Has(key)
			if err == nil || errors.Is(err, treedb.ErrClosed) {
				continue
			}
			return err
		}
		return nil
	}
	if workers > len(batchKeys) {
		workers = len(batchKeys)
	}
	// Snapshots are immutable point-in-time readers in TreeDB, so concurrent
	// Has calls are issued against one snapshot for improved read-bandwidth.
	snap := d.DB.AcquireSnapshot()
	if snap == nil {
		return kvstore.ErrUnsupported
	}
	defer func() {
		if closeErr := snap.Close(); retErr == nil && closeErr != nil {
			retErr = closeErr
		}
	}()

	chunk := (len(batchKeys) + workers - 1) / workers
	if chunk < 1 {
		chunk = 1
	}
	var (
		wg       sync.WaitGroup
		errMu    sync.Mutex
		firstErr error
	)
	for w := 0; w < workers; w++ {
		start := w * chunk
		if start >= len(batchKeys) {
			break
		}
		end := start + chunk
		if end > len(batchKeys) {
			end = len(batchKeys)
		}
		wg.Add(1)
		go func(lo, hi int) {
			defer wg.Done()
			for i := lo; i < hi; i++ {
				_, readErr := snap.Has(batchKeys[i])
				if readErr == nil || errors.Is(readErr, treedb.ErrClosed) {
					continue
				}
				errMu.Lock()
				if firstErr == nil {
					firstErr = readErr
				}
				errMu.Unlock()
				return
			}
		}(start, end)
	}
	wg.Wait()
	return firstErr
}

func (d *DB) AcquireReadSnapshot() (kvstore.ReadSnapshot, error) {
	if d == nil || d.DB == nil {
		return nil, kvstore.ErrUnsupported
	}
	snap := d.DB.AcquireSnapshot()
	if snap == nil {
		return nil, kvstore.ErrUnsupported
	}
	return snap, nil
}

func (d *DB) GetUnsafe(key []byte) ([]byte, error) {
	val, err := d.DB.GetUnsafe(key)
	if errors.Is(err, treedb.ErrClosed) {
		return nil, nil
	}
	return val, err
}

func (d *DB) GetAppend(key, dst []byte) ([]byte, error) {
	val, err := d.DB.GetAppend(key, dst)
	if errors.Is(err, treedb.ErrClosed) {
		return dst, nil
	}
	return val, err
}

func ignoreClosedWrite(err error) error {
	if errors.Is(err, treedb.ErrClosed) {
		return nil
	}
	return err
}

func (d *DB) Set(key, value []byte) error {
	return ignoreClosedWrite(d.DB.Set(key, value))
}

func (d *DB) Delete(key []byte) error {
	return ignoreClosedWrite(d.DB.Delete(key))
}

func (d *DB) RangeDeleteMode() string {
	return kvstore.RangeDeleteModeNative
}

func (d *DB) Has(key []byte) (bool, error) {
	ok, err := d.DB.Has(key)
	if errors.Is(err, treedb.ErrClosed) {
		return false, nil
	}
	return ok, err
}

func (d *DB) SetSync(key, value []byte) error {
	return ignoreClosedWrite(d.DB.SetSync(key, value))
}

func (d *DB) DeleteSync(key []byte) error {
	return ignoreClosedWrite(d.DB.DeleteSync(key))
}

// Stats is safe to call after Close. The unified-bench harness uses that
// post-close snapshot to capture TreeDB stats after final checkpoint/cleanup
// work has run.
func (d *DB) Stats() map[string]string { return d.DB.Stats() }

// ErrStatsCanceledBeforeStart indicates that a StatsWithTimeout call expired
// before admitting/starting an underlying Stats snapshot.
var ErrStatsCanceledBeforeStart = errors.New("treedb stats canceled before start")

// ErrStatsCompletedAfterDeadline indicates that a StatsWithTimeout call's
// underlying Stats snapshot finished and released its tracked slot, but only
// at or after the requested deadline.
var ErrStatsCompletedAfterDeadline = errors.New("treedb stats completed after deadline")

// StatsWithTimeout collects diagnostic stats within timeout while keeping the
// worker tracked against Close/CloseWithTimeout until the underlying call exits.
// Workers that have not started before timeout expires are canceled before
// acquiring a tracked operation slot.
func (d *DB) StatsWithTimeout(timeout time.Duration) (map[string]string, error) {
	if d == nil {
		return nil, nil
	}
	timeoutErr := fmt.Errorf("treedb stats timed out after %s", timeout)
	notStartedErr := fmt.Errorf("%w: treedb stats timed out after %s", ErrStatsCanceledBeforeStart, timeout)
	completedLateErr := fmt.Errorf("%w: treedb stats timed out after %s", ErrStatsCompletedAfterDeadline, timeout)
	if timeout <= 0 {
		return nil, notStartedErr
	}
	deadline := d.now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	type statsResult struct {
		stats      map[string]string
		finishedAt time.Time
		err        error
	}
	var runState atomic.Int32 // 0 = pending, 1 = started, 2 = canceled before start
	resCh := make(chan statsResult, 1)
	go func() {
		if runState.Load() != 0 || !d.now().Before(deadline) {
			runState.CompareAndSwap(0, 2)
			return
		}
		d.closeMu.Lock()
		if runState.Load() != 0 || !d.now().Before(deadline) {
			runState.CompareAndSwap(0, 2)
			d.closeMu.Unlock()
			return
		}
		hook := d.StatsHook
		if d.DB == nil && hook == nil {
			won := runState.CompareAndSwap(0, 1)
			d.closeMu.Unlock()
			if won {
				resCh <- statsResult{finishedAt: d.now(), err: treedb.ErrClosed}
			}
			return
		}
		if d.closing {
			closedClean := false
			if d.closeDoneCh != nil && d.timedOutCloseErr == nil {
				select {
				case <-d.closeDoneCh:
					closedClean = true
				default:
				}
			}
			if !closedClean {
				won := runState.CompareAndSwap(0, 1)
				d.closeMu.Unlock()
				if won {
					resCh <- statsResult{finishedAt: d.now(), err: treedb.ErrClosed}
				}
				return
			}
			if !runState.CompareAndSwap(0, 1) {
				d.closeMu.Unlock()
				return
			}
			inner := d.DB
			d.closeMu.Unlock()
			var st map[string]string
			if hook != nil {
				st = hook(inner)
			} else {
				st = inner.Stats()
			}
			resCh <- statsResult{stats: st, finishedAt: d.now()}
			return
		}
		if !runState.CompareAndSwap(0, 1) {
			d.closeMu.Unlock()
			return
		}
		if d.inFlightCheckpoints == 0 {
			d.checkpointsDoneCh = make(chan struct{})
		}
		d.inFlightCheckpoints++
		inner := d.DB
		d.closeMu.Unlock()
		released := false
		defer func() {
			if !released {
				d.endTrackedOp()
			}
		}()

		var st map[string]string
		if hook != nil {
			st = hook(inner)
		} else {
			st = inner.Stats()
		}
		finishedAt := d.now()
		released = true
		d.endTrackedOp()
		resCh <- statsResult{stats: st, finishedAt: finishedAt}
	}()

	unwrapStatsRes := func(res statsResult) (map[string]string, error) {
		if errors.Is(res.err, treedb.ErrClosed) {
			return nil, nil
		}
		if res.err != nil {
			return nil, res.err
		}
		if !res.finishedAt.Before(deadline) {
			return nil, completedLateErr
		}
		return res.stats, nil
	}

	select {
	case res := <-resCh:
		return unwrapStatsRes(res)
	case <-timer.C:
		if runState.CompareAndSwap(0, 2) || runState.Load() == 2 {
			return nil, notStartedErr
		}
		select {
		case res := <-resCh:
			return unwrapStatsRes(res)
		default:
		}
		return nil, timeoutErr
	}
}

type lightweightCacheQueuePendingEngine interface {
	CacheQueuePending() bool
}

func treeDBQueuePendingFromStatsMap(stats map[string]string) bool {
	if len(stats) == 0 {
		return false
	}
	for _, key := range []string{
		"treedb.cache.queue_len",
		"treedb.cache.queue_backlog_bytes",
		"treedb.cache.flush_apply.coordinator.active",
		"treedb.cache.flush_apply.coordinator.active_workers",
		"treedb.cache.flush_apply.coordinator.in_flight_bytes",
	} {
		raw, ok := stats[key]
		if !ok {
			continue
		}
		if v, err := parseQueueStatInt64(raw); err == nil && v > 0 {
			return true
		}
	}
	return false
}

func parseQueueStatInt64(raw string) (int64, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return 0, errors.New("empty stat")
	}
	var neg bool
	if s[0] == '-' {
		neg = true
		s = s[1:]
	} else if s[0] == '+' {
		s = s[1:]
	}
	if s == "" {
		return 0, errors.New("invalid stat")
	}
	var val int64
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c < '0' || c > '9' {
			return 0, errors.New("non-digit stat")
		}
		digit := int64(c - '0')
		if val > (math.MaxInt64-digit)/10 {
			return 0, errors.New("stat overflow")
		}
		val = val*10 + digit
	}
	if neg {
		return -val, nil
	}
	return val, nil
}

// TreeDBQueuePendingWithTimeout checks whether cached TreeDB write/flush queues
// have pending work within timeout, preferring a lightweight queue probe when
// supported and keeping any sampling worker tracked against Close. Workers that
// have not started before timeout expires are canceled without starting work.
func (d *DB) TreeDBQueuePendingWithTimeout(timeout time.Duration) (bool, error) {
	if d == nil {
		return false, nil
	}
	timeoutErr := fmt.Errorf("treedb queue sample timed out after %s", timeout)
	if timeout <= 0 {
		return false, timeoutErr
	}
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	type queueRes struct {
		pending    bool
		finishedAt time.Time
		err        error
	}
	var runState atomic.Int32 // 0 = pending, 1 = started, 2 = canceled before start
	resCh := make(chan queueRes, 1)
	go func() {
		if runState.Load() != 0 || !time.Now().Before(deadline) {
			runState.CompareAndSwap(0, 2)
			return
		}
		d.closeMu.Lock()
		if runState.Load() != 0 || !time.Now().Before(deadline) {
			runState.CompareAndSwap(0, 2)
			d.closeMu.Unlock()
			return
		}
		queueHook := d.QueuePendingHook
		statsHook := d.StatsHook
		inner := d.DB
		hasHook := queueHook != nil || statsHook != nil
		if d.closing || (inner == nil && !hasHook) {
			won := runState.CompareAndSwap(0, 1)
			d.closeMu.Unlock()
			if won {
				resCh <- queueRes{pending: false, finishedAt: time.Now(), err: nil}
			}
			return
		}
		if !runState.CompareAndSwap(0, 1) {
			d.closeMu.Unlock()
			return
		}
		if d.inFlightCheckpoints == 0 {
			d.checkpointsDoneCh = make(chan struct{})
		}
		d.inFlightCheckpoints++
		d.closeMu.Unlock()
		defer d.endTrackedOp()

		if queueHook != nil {
			p, qErr := queueHook(inner)
			if errors.Is(qErr, treedb.ErrClosed) {
				resCh <- queueRes{pending: false, finishedAt: time.Now(), err: nil}
				return
			}
			resCh <- queueRes{pending: p, finishedAt: time.Now(), err: qErr}
			return
		}
		if statsHook == nil && inner != nil {
			if lw, ok := any(inner).(lightweightCacheQueuePendingEngine); ok {
				p := lw.CacheQueuePending()
				resCh <- queueRes{pending: p, finishedAt: time.Now()}
				return
			}
		}
		var stats map[string]string
		if statsHook != nil {
			stats = statsHook(inner)
		} else {
			stats = inner.Stats()
		}
		resCh <- queueRes{pending: treeDBQueuePendingFromStatsMap(stats), finishedAt: time.Now()}
	}()

	unwrapQueueRes := func(res queueRes) (bool, error) {
		if res.err != nil {
			return false, res.err
		}
		if !res.finishedAt.Before(deadline) {
			return false, timeoutErr
		}
		return res.pending, nil
	}

	select {
	case res := <-resCh:
		return unwrapQueueRes(res)
	case <-timer.C:
		if !runState.CompareAndSwap(0, 2) {
			select {
			case res := <-resCh:
				return unwrapQueueRes(res)
			default:
			}
		}
		return false, timeoutErr
	}
}

func (d *DB) Print() error { return d.DB.Print() }

func (d *DB) Checkpoint() error {
	if d == nil {
		return nil
	}
	return d.runTrackedCheckpoint()
}

func (d *DB) CheckpointWithTimeout(timeout time.Duration) error {
	if d == nil {
		return nil
	}
	timeoutErr := fmt.Errorf("treedb checkpoint timed out after %s", timeout)
	if timeout <= 0 {
		return timeoutErr
	}
	deadline := time.Now().Add(timeout)
	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()

	type ckptRes struct {
		finishedAt time.Time
		err        error
	}
	var runState atomic.Int32 // 0 = pending, 1 = started, 2 = canceled before start
	resCh := make(chan ckptRes, 1)
	go func() {
		if runState.Load() != 0 || !time.Now().Before(deadline) {
			runState.CompareAndSwap(0, 2)
			return
		}
		d.closeMu.Lock()
		if runState.Load() != 0 || !time.Now().Before(deadline) {
			runState.CompareAndSwap(0, 2)
			d.closeMu.Unlock()
			return
		}
		hook := d.CheckpointHook
		if d.closing || (d.DB == nil && hook == nil) {
			won := runState.CompareAndSwap(0, 1)
			d.closeMu.Unlock()
			if won {
				resCh <- ckptRes{finishedAt: time.Now(), err: treedb.ErrClosed}
			}
			return
		}
		if !runState.CompareAndSwap(0, 1) {
			d.closeMu.Unlock()
			return
		}
		if d.inFlightCheckpoints == 0 {
			d.checkpointsDoneCh = make(chan struct{})
		}
		d.inFlightCheckpoints++
		inner := d.DB
		d.closeMu.Unlock()
		defer d.endTrackedOp()

		var cErr error
		if hook != nil {
			cErr = hook(inner)
		} else {
			cErr = inner.Checkpoint()
		}
		resCh <- ckptRes{finishedAt: time.Now(), err: cErr}
	}()

	unwrapCkptRes := func(res ckptRes) error {
		if res.err != nil {
			return res.err
		}
		if !res.finishedAt.Before(deadline) {
			return timeoutErr
		}
		return nil
	}

	select {
	case res := <-resCh:
		return unwrapCkptRes(res)
	case <-timer.C:
		if !runState.CompareAndSwap(0, 2) {
			select {
			case res := <-resCh:
				return unwrapCkptRes(res)
			default:
			}
		}
		return timeoutErr
	}
}

func (d *DB) VacuumIndexOnline(ctx context.Context) error {
	if d == nil {
		return kvstore.ErrUnsupported
	}
	inner, err := d.beginTrackedOp(false)
	if err != nil {
		return kvstore.ErrUnsupported
	}
	defer d.endTrackedOp()
	if ctx == nil {
		ctx = context.Background()
	}
	return inner.VacuumIndexOnline(ctx)
}

func (d *DB) CompactIndex() error {
	if d == nil {
		return kvstore.ErrUnsupported
	}
	inner, err := d.beginTrackedOp(false)
	if err != nil {
		return kvstore.ErrUnsupported
	}
	defer d.endTrackedOp()
	return inner.CompactIndex()
}

func (d *DB) FragmentationReport() (map[string]string, error) {
	if d == nil {
		return nil, kvstore.ErrUnsupported
	}
	inner, err := d.beginTrackedOp(false)
	if err != nil {
		return nil, kvstore.ErrUnsupported
	}
	defer d.endTrackedOp()
	return inner.FragmentationReport()
}

type vacuumIndexOnlineIfNeededEngine interface {
	VacuumIndexOnlineIfNeeded(ctx context.Context) (treedb.VacuumOnlineStats, error)
}

func (d *DB) VacuumIndexOnlineIfNeeded(ctx context.Context) error {
	if d == nil {
		return kvstore.ErrUnsupported
	}
	inner, err := d.beginTrackedOp(false)
	if err != nil {
		return kvstore.ErrUnsupported
	}
	defer d.endTrackedOp()
	if ctx == nil {
		ctx = context.Background()
	}
	if v, ok := any(inner).(vacuumIndexOnlineIfNeededEngine); ok {
		_, err := v.VacuumIndexOnlineIfNeeded(ctx)
		return err
	}
	return inner.VacuumIndexOnline(ctx)
}

func (d *DB) CompactStorage(ctx context.Context) error {
	_, err := d.CompactStorageWithReport(ctx)
	return err
}

func (d *DB) CompactStorageWithReport(ctx context.Context) (kvstore.CompactStorageReport, error) {
	if d == nil {
		return kvstore.CompactStorageReport{}, kvstore.ErrUnsupported
	}
	inner, err := d.beginTrackedOp(false)
	if err != nil {
		return kvstore.CompactStorageReport{}, kvstore.ErrUnsupported
	}
	defer d.endTrackedOp()
	if ctx == nil {
		ctx = context.Background()
	}
	stats, err := inner.CompactStorage(ctx, treedb.CompactStorageOptions{
		Mode: treedb.CompactStorageFull,
	})
	if err != nil {
		return kvstore.CompactStorageReport{}, err
	}
	return compactStorageReportFromStats(stats), nil
}

func formatCompactPhaseLabel(phase treedb.CompactStoragePhaseStats) string {
	name := strings.TrimSpace(phase.Name)
	reason := strings.TrimSpace(phase.Reason)
	if reason == "" {
		reason = strings.TrimSpace(phase.SkipReason)
	}
	if reason == "" {
		return name
	}
	return fmt.Sprintf("%s (%s)", name, reason)
}

func summarizeCompactStorageDebt(debt treedb.CompactStorageDebt) string {
	var parts []string
	if debt.ValueLogRewriteSegments > 0 || debt.ValueLogRewriteBytes > 0 {
		parts = append(parts, fmt.Sprintf("vlog_rewrite=%d segs (%d B)", debt.ValueLogRewriteSegments, debt.ValueLogRewriteBytes))
	}
	if debt.ValueLogGCSegments > 0 || debt.ValueLogGCBytes > 0 {
		parts = append(parts, fmt.Sprintf("vlog_gc=%d segs (%d B)", debt.ValueLogGCSegments, debt.ValueLogGCBytes))
	}
	if debt.LeafPackGenerations > 0 || debt.LeafPackBytes > 0 {
		parts = append(parts, fmt.Sprintf("leaf_pack=%d gens (%d B)", debt.LeafPackGenerations, debt.LeafPackBytes))
	}
	if debt.LeafGCGenerations > 0 || debt.LeafGCBytes > 0 {
		parts = append(parts, fmt.Sprintf("leaf_gc=%d gens (%d B)", debt.LeafGCGenerations, debt.LeafGCBytes))
	}
	if debt.ZeroByteValueLogFiles > 0 {
		parts = append(parts, fmt.Sprintf("zero_byte_vlog=%d files", debt.ZeroByteValueLogFiles))
	}
	if debt.RemoteImmutableSkippedSegments > 0 || debt.RemoteImmutableSkippedBytes > 0 {
		parts = append(parts, fmt.Sprintf("remote_immutable_skipped=%d segs (%d B)", debt.RemoteImmutableSkippedSegments, debt.RemoteImmutableSkippedBytes))
	}
	if debt.IndexVacuumRequired {
		reason := strings.TrimSpace(debt.IndexVacuumReason)
		if reason != "" {
			parts = append(parts, fmt.Sprintf("index_vacuum=%s", reason))
		} else {
			parts = append(parts, "index_vacuum=required")
		}
	}
	return strings.Join(parts, ", ")
}

func compactStorageReportFromStats(stats treedb.CompactStorageStats) kvstore.CompactStorageReport {
	rep := kvstore.CompactStorageReport{
		FullyCompacted:       stats.FullyCompacted,
		PolicyFullyCompacted: stats.PolicyFullyCompacted,
		RemainingDebtSummary: summarizeCompactStorageDebt(stats.RemainingDebt),
	}
	for _, phase := range stats.Phases {
		switch phase.Status {
		case treedb.CompactStoragePhaseStatusUnsupported:
			rep.UnsupportedPhases = append(rep.UnsupportedPhases, formatCompactPhaseLabel(phase))
		case treedb.CompactStoragePhaseStatusDeferred:
			rep.SkippedPhases = append(rep.SkippedPhases, formatCompactPhaseLabel(phase))
		case treedb.CompactStoragePhaseStatusNotRequired:
			// Benign: phase was not required by policy.
		default:
			if phase.Skipped {
				rep.SkippedPhases = append(rep.SkippedPhases, formatCompactPhaseLabel(phase))
			}
		}
	}
	return rep
}

var (
	_ kvstore.Compactor         = (*DB)(nil)
	_ kvstore.DetailedCompactor = (*DB)(nil)
)

func (d *DB) Iterator(start, end []byte) (kvstore.Iterator, error) {
	it, err := d.DB.Iterator(start, end)
	if err != nil {
		return nil, err
	}
	return wrapIterator(it), nil
}

func (d *DB) ReverseIterator(start, end []byte) (kvstore.Iterator, error) {
	it, err := d.DB.ReverseIterator(start, end)
	if err != nil {
		return nil, err
	}
	return wrapIterator(it), nil
}

func (d *DB) NewBatch() (kvstore.Batch, error) {
	b := d.DB.NewBatch()
	if b == nil {
		return nil, kvstore.ErrUnsupported
	}
	wrapped := &batch{b: b}
	if sv, ok := b.(batchSetViewer); ok {
		wrapped.setView = sv
	}
	if dv, ok := b.(batchDeleteViewer); ok {
		wrapped.deleteView = dv
	}
	return wrapped, nil
}

func (d *DB) NewBatchWithSize(size int) (kvstore.Batch, error) {
	b := d.DB.NewBatchWithSize(size)
	if b == nil {
		return nil, kvstore.ErrUnsupported
	}
	wrapped := &batch{b: b}
	if sv, ok := b.(batchSetViewer); ok {
		wrapped.setView = sv
	}
	if dv, ok := b.(batchDeleteViewer); ok {
		wrapped.deleteView = dv
	}
	return wrapped, nil
}

type batchSetViewer interface {
	SetView(key, value []byte) error
}

type batchDeleteViewer interface {
	DeleteView(key []byte) error
}

type batch struct {
	b          treedb.Batch
	setView    batchSetViewer
	deleteView batchDeleteViewer
}

func (b *batch) Set(key, value []byte) error {
	return b.b.Set(key, value)
}

func (b *batch) Delete(key []byte) error {
	return b.b.Delete(key)
}

func (b *batch) DeleteRange(start, end []byte) error {
	return b.b.DeleteRange(start, end)
}

// SetView records a Put without copying key/value bytes if supported by the
// underlying TreeDB batch. Callers must treat key/value as immutable until
// Commit/CommitSync/Close.
func (b *batch) SetView(key, value []byte) error {
	if b.setView != nil {
		return b.setView.SetView(key, value)
	}
	return b.b.Set(key, value)
}

// DeleteView records a Delete without copying key bytes if supported by the
// underlying TreeDB batch.
func (b *batch) DeleteView(key []byte) error {
	if b.deleteView != nil {
		return b.deleteView.DeleteView(key)
	}
	return b.b.Delete(key)
}

func (b *batch) Commit() error {
	return ignoreClosedWrite(b.b.Write())
}

func (b *batch) CommitSync() error {
	return ignoreClosedWrite(b.b.WriteSync())
}

func (b *batch) Close() error { return b.b.Close() }

// Reset is an optional fast-path used by higher-level adapters to recycle batch
// buffers without reallocation. If the underlying TreeDB batch doesn't support
// it, Reset is a no-op and callers can fall back to Close/NewBatch.
func (b *batch) Reset() {
	if b == nil || b.b == nil {
		return
	}
	if r, ok := b.b.(interface{ Reset() }); ok {
		r.Reset()
	}
}

type unsafeKVIterator interface {
	UnsafeKey() []byte
	UnsafeValue() []byte
}

type adapterIterator struct {
	inner  kvstore.Iterator
	unsafe unsafeKVIterator
}

func wrapIterator(inner kvstore.Iterator) kvstore.Iterator {
	if inner == nil {
		return nil
	}
	u, ok := inner.(unsafeKVIterator)
	if !ok {
		// Preserve any optional iterator interfaces when there is no unsafe
		// fast-path to expose.
		return inner
	}
	return &adapterIterator{inner: inner, unsafe: u}
}

func (it *adapterIterator) Valid() bool {
	return it.inner.Valid()
}

func (it *adapterIterator) Next() {
	it.inner.Next()
}

func (it *adapterIterator) Key() []byte {
	if it.unsafe != nil {
		return it.unsafe.UnsafeKey()
	}
	return it.inner.Key()
}

func (it *adapterIterator) Value() []byte {
	if it.unsafe != nil {
		return it.unsafe.UnsafeValue()
	}
	return it.inner.Value()
}

func (it *adapterIterator) KeyCopy(dst []byte) []byte {
	if it.unsafe != nil {
		key := it.unsafe.UnsafeKey()
		if key == nil {
			return nil
		}
		return append(dst[:0], key...)
	}
	return it.inner.KeyCopy(dst)
}

func (it *adapterIterator) ValueCopy(dst []byte) []byte {
	if it.unsafe != nil {
		value := it.unsafe.UnsafeValue()
		if value == nil {
			return nil
		}
		return append(dst[:0], value...)
	}
	return it.inner.ValueCopy(dst)
}

func (it *adapterIterator) DebugStats() (queueLen int, sourcesUsed int) {
	if ds, ok := it.inner.(interface {
		DebugStats() (queueLen int, sourcesUsed int)
	}); ok {
		return ds.DebugStats()
	}
	return 0, 0
}

func (it *adapterIterator) Error() error {
	return it.inner.Error()
}

func (it *adapterIterator) Close() error {
	return it.inner.Close()
}
