package main

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/tree-db/treedb-bench/kvstore"
)

// Private diagnostic opt-in. It adds no benchmark/gate schema or CLI option.
const processUsageEnv = "GOMAP_DIAGNOSTIC_STEADY_RUSAGE"

// RUSAGE_SELF covers this process's threads, not its children or pprof samples.
type processUsageCounters struct {
	UserCPUNS                  int64 `json:"user_cpu_ns"`
	SystemCPUNS                int64 `json:"system_cpu_ns"`
	MinorFaults                int64 `json:"minor_faults"`
	MajorFaults                int64 `json:"major_faults"`
	VoluntaryContextSwitches   int64 `json:"voluntary_context_switches"`
	InvoluntaryContextSwitches int64 `json:"involuntary_context_switches"`
}

type processUsageSample struct {
	ReadStartedUnixNS  int64                 `json:"read_started_unix_ns"`
	ReadFinishedUnixNS int64                 `json:"read_finished_unix_ns"`
	ReadWallNS         int64                 `json:"read_wall_ns"`
	ReadFailed         bool                  `json:"read_failed"`
	Counters           *processUsageCounters `json:"counters"`
}

type processUsageReceipt struct {
	Schema              int                    `json:"schema"`
	Scope               string                 `json:"scope"`
	Completed           bool                   `json:"completed"`
	Status              string                 `json:"status"`
	Attempts            int                    `json:"read_attempts"`
	Samples             [2]*processUsageSample `json:"samples"`
	Delta               *processUsageCounters  `json:"delta"`
	IntervalWallLowerNS *int64                 `json:"interval_wall_lower_ns"`
	IntervalWallUpperNS *int64                 `json:"interval_wall_upper_ns"`
}

type steadyProcessUsage struct {
	path string
	read func() (processUsageCounters, error)

	receipt         processUsageReceipt
	failure         error
	firstReadStart  time.Time
	firstReadFinish time.Time
}

func selectedProcessUsage(cfg BenchConfig, dbs, tests []string, supported bool, read func() (processUsageCounters, error)) (*steadyProcessUsage, error) {
	path := os.Getenv(processUsageEnv)
	if path == "" {
		return nil, nil
	}
	if !supported {
		return nil, errors.New("process usage diagnostic is supported only on Linux")
	}
	if !filepath.IsAbs(path) || len(dbs) != 1 || len(tests) != 1 || tests[0] != "batch_write_steady" || !shouldCPUProfile(cfg, "batch_write_steady") {
		return nil, errors.New("process usage diagnostic requires an absolute new receipt path, one DB, only batch_write_steady, and its CPU profile")
	}
	if _, err := os.Lstat(path); err == nil || !errors.Is(err, os.ErrNotExist) {
		return nil, errors.New("process usage receipt must not already exist and its path must be accessible")
	}
	if err := validateProcessUsageOutputPath(path, cfg, dbs[0]); err != nil {
		return nil, err
	}
	if read == nil {
		return nil, errors.New("process usage reader unavailable")
	}
	return &steadyProcessUsage{
		path:    path,
		read:    read,
		receipt: processUsageReceipt{Schema: 1, Scope: "WORK_INTERVAL", Status: "INCOMPLETE"},
	}, nil
}

func (c processUsageCounters) valid() bool {
	return c.UserCPUNS >= 0 && c.SystemCPUNS >= 0 && c.MinorFaults >= 0 && c.MajorFaults >= 0 && c.VoluntaryContextSwitches >= 0 && c.InvoluntaryContextSwitches >= 0
}

func processUsageDelta(a, b processUsageCounters) (processUsageCounters, error) {
	if !a.valid() || !b.valid() || b.UserCPUNS < a.UserCPUNS || b.SystemCPUNS < a.SystemCPUNS || b.MinorFaults < a.MinorFaults || b.MajorFaults < a.MajorFaults || b.VoluntaryContextSwitches < a.VoluntaryContextSwitches || b.InvoluntaryContextSwitches < a.InvoluntaryContextSwitches {
		return processUsageCounters{}, errors.New("invalid or regressing process usage counters")
	}
	return processUsageCounters{
		UserCPUNS:                  b.UserCPUNS - a.UserCPUNS,
		SystemCPUNS:                b.SystemCPUNS - a.SystemCPUNS,
		MinorFaults:                b.MinorFaults - a.MinorFaults,
		MajorFaults:                b.MajorFaults - a.MajorFaults,
		VoluntaryContextSwitches:   b.VoluntaryContextSwitches - a.VoluntaryContextSwitches,
		InvoluntaryContextSwitches: b.InvoluntaryContextSwitches - a.InvoluntaryContextSwitches,
	}, nil
}

func (u *steadyProcessUsage) sample() error {
	if u.failure != nil {
		return u.failure
	}
	if u.receipt.Attempts >= len(u.receipt.Samples) {
		u.failure = errors.New("process usage diagnostic permits at most two reads")
		return u.failure
	}
	i := u.receipt.Attempts
	u.receipt.Attempts++
	before := time.Now()
	counters, err := u.read()
	after := time.Now()
	s := &processUsageSample{ReadStartedUnixNS: before.UnixNano(), ReadFinishedUnixNS: after.UnixNano(), ReadWallNS: after.Sub(before).Nanoseconds()}
	u.receipt.Samples[i] = s
	if i == 0 {
		u.firstReadStart, u.firstReadFinish = before, after
	}
	if err != nil {
		s.ReadFailed = true
		u.failure = fmt.Errorf("process usage read %d: %w", i+1, err)
		return u.failure
	}
	s.Counters = &counters
	if !counters.valid() || s.ReadWallNS < 0 || s.ReadFinishedUnixNS < s.ReadStartedUnixNS || (i == 1 && s.ReadStartedUnixNS < u.receipt.Samples[0].ReadFinishedUnixNS) {
		u.failure = errors.New("invalid process usage counters or wall bounds")
		return u.failure
	}
	if i == 1 {
		lower := before.Sub(u.firstReadFinish).Nanoseconds()
		upper := after.Sub(u.firstReadStart).Nanoseconds()
		if lower < 0 || upper < lower {
			u.failure = errors.New("invalid process usage interval wall bounds")
			return u.failure
		}
		u.receipt.IntervalWallLowerNS, u.receipt.IntervalWallUpperNS = &lower, &upper
		delta, deltaErr := processUsageDelta(*u.receipt.Samples[0].Counters, counters)
		if deltaErr != nil {
			u.failure = deltaErr
			return u.failure
		}
		u.receipt.Delta = &delta
	}
	return nil
}

// Called after finishCPUProfile. The original operation/checkpoint error wins.
func (u *steadyProcessUsage) finish(workErr error) error {
	u.receipt.Completed = false
	u.receipt.Status = "INCOMPLETE"
	if workErr != nil {
		u.receipt.Status = "ORIGINAL_WORK_OR_DIAGNOSTIC_FAILED"
		u.receipt.Delta = nil
		return workErr
	}
	if u.failure != nil {
		u.receipt.Delta = nil
		return u.failure
	}
	if u.receipt.Attempts != 2 || u.receipt.Samples[0] == nil || u.receipt.Samples[1] == nil || u.receipt.Delta == nil {
		return errors.New("incomplete process usage diagnostic")
	}
	u.receipt.Completed = true
	u.receipt.Status = "COMPLETE_WORK_INTERVAL_DIAGNOSTIC_ONLY"
	return nil
}

func writeProcessUsageReceipt(path string, receipt *processUsageReceipt) error {
	data, err := json.Marshal(receipt)
	if err != nil {
		return err
	}
	if len(data) > 4096 {
		return errors.New("process usage receipt exceeds fixed 4096-byte bound")
	}
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		return err
	}
	_, writeErr := f.Write(data)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		return errors.Join(writeErr, closeErr, os.Remove(path))
	}
	return nil
}

// Resolve existing parent aliases without creating any output. Later profile
// directories may not exist yet, so resolve their nearest existing ancestor.
func processUsageCanonicalPath(path string) (string, error) {
	return processUsageCanonicalPathDepth(path, 0)
}

func processUsageCanonicalPathDepth(path string, depth int) (string, error) {
	if depth > 40 {
		return "", errors.New("too many process usage path symlinks")
	}
	for _, component := range strings.Split(filepath.ToSlash(path), "/") {
		if component == ".." {
			return "", errors.New("process usage paths must not contain parent components")
		}
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	var tail []string
	for current := filepath.Clean(absolute); ; current = filepath.Dir(current) {
		resolved, err := filepath.EvalSymlinks(current)
		if err == nil {
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return resolved, nil
		}
		if !errors.Is(err, os.ErrNotExist) || filepath.Dir(current) == current {
			return "", err
		}
		info, statErr := os.Lstat(current)
		if statErr == nil && info.Mode()&os.ModeSymlink != 0 {
			target, readErr := os.Readlink(current)
			if readErr != nil {
				return "", readErr
			}
			for _, component := range strings.Split(filepath.ToSlash(target), "/") {
				if component == ".." {
					return "", errors.New("process usage symlink target contains parent components")
				}
			}
			if !filepath.IsAbs(target) {
				target = filepath.Join(filepath.Dir(current), target)
			}
			resolved, resolveErr := processUsageCanonicalPathDepth(target, depth+1)
			if resolveErr != nil {
				return "", resolveErr
			}
			for i := len(tail) - 1; i >= 0; i-- {
				resolved = filepath.Join(resolved, tail[i])
			}
			return resolved, nil
		}
		if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
			return "", statErr
		}
		tail = append(tail, filepath.Base(current))
	}
}

// Reject existing symlinks in the checkpoint namespace without guessing the
// wrapper name. The caller has resolved the parent and retained the literal prefix.
func rejectCheckpointProfileSymlinks(parent, prefix string) error {
	dir, err := os.Open(parent)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var scanErr error
	for scanErr == nil {
		entries, readErr := dir.ReadDir(128)
		for _, entry := range entries {
			if !strings.HasPrefix(entry.Name(), prefix+"_checkpoint_") || !strings.HasSuffix(entry.Name(), ".pprof") {
				continue
			}
			info, err := entry.Info()
			if err != nil {
				scanErr = err
				break
			}
			if info.Mode()&os.ModeSymlink != 0 {
				scanErr = errors.New("checkpoint profile namespace contains a symlink")
				break
			}
		}
		if readErr != nil {
			if !errors.Is(readErr, io.EOF) {
				scanErr = errors.Join(scanErr, readErr)
			}
			break
		}
	}
	return errors.Join(scanErr, dir.Close())
}

func validateProcessUsageOutputPath(path string, cfg BenchConfig, dbName string) error {
	for _, raw := range []string{path, cfg.CPUProfile, cfg.AllocsProfile, cfg.CheckpointCPUProfile, cfg.BlockProfile, cfg.MutexProfile, cfg.TraceProfile, *profileDir} {
		for _, component := range strings.Split(filepath.ToSlash(strings.TrimSpace(raw)), "/") {
			if component == ".." {
				return errors.New("process usage paths must not contain parent components")
			}
		}
	}
	parent, err := os.Stat(filepath.Dir(path))
	if err != nil || !parent.IsDir() {
		return errors.New("process usage receipt requires an existing parent directory")
	}
	receipt, err := processUsageCanonicalPath(path)
	if err != nil {
		return fmt.Errorf("process usage receipt path: %w", err)
	}
	const testName = "batch_write_steady"
	paths := []string{strings.TrimSpace(cfg.BlockProfile), strings.TrimSpace(cfg.MutexProfile), strings.TrimSpace(cfg.TraceProfile)}
	if shouldCPUProfile(cfg, testName) {
		paths = append(paths, strings.TrimSpace(cfg.CPUProfile)+"_"+testName+"_"+dbName+".pprof")
	}
	if shouldAllocsProfile(cfg, testName) {
		paths = append(paths, strings.TrimSpace(cfg.AllocsProfile)+"_"+testName+"_"+dbName+".pprof")
	}
	for _, pair := range [][2]string{{cfg.BlockProfile, "block"}, {cfg.MutexProfile, "mutex"}} {
		if strings.TrimSpace(pair[0]) != "" {
			paths = append(paths, contentionProfilePath(strings.TrimSpace(pair[0]), pair[1], testName, dbName))
		}
	}
	// Checkpoint profiles use the wrapper's runtime Name. Reserve the configured
	// checkpoint namespace before opening it; do not guess that Name from dbName.
	if prefix := strings.TrimSpace(cfg.CheckpointCPUProfile); prefix != "" {
		prefixDir, prefixBase := filepath.Split(prefix)
		if prefixDir == "" {
			prefixDir = "."
		}
		parent, err := processUsageCanonicalPath(prefixDir)
		if err != nil {
			return err
		}
		if err := rejectCheckpointProfileSymlinks(parent, prefixBase); err != nil {
			return fmt.Errorf("checkpoint profile namespace: %w", err)
		}
		namespace := filepath.Join(parent, prefixBase+"_checkpoint_")
		if (strings.HasPrefix(receipt, namespace) && strings.HasSuffix(receipt, ".pprof")) || strings.HasPrefix(namespace, receipt+string(filepath.Separator)) {
			return errors.New("process usage receipt collides with checkpoint profile namespace")
		}
	}
	if dir := strings.TrimSpace(*profileDir); dir != "" {
		for _, name := range []string{"benchprof_results.json", "benchprof_results.md", "insights.json", "insights.md", "insights.html"} {
			paths = append(paths, filepath.Join(dir, name))
		}
	}
	for _, output := range paths {
		if strings.TrimSpace(output) == "" {
			continue
		}
		canonical, err := processUsageCanonicalPath(output)
		if err != nil {
			return fmt.Errorf("process usage output path: %w", err)
		}
		if receipt == canonical || strings.HasPrefix(canonical, receipt+string(filepath.Separator)) {
			return fmt.Errorf("process usage receipt collides with benchmark output %s", output)
		}
	}
	return nil
}

// Selected-mode ownership only. A failed original Close is never retried and
// its directory is retained because release of the DB's resources is unproved.
type processUsageDBOwner struct {
	mu                sync.Mutex
	instance          *DBInstance
	guard             *benchGuard
	closeAttempted    bool
	closeOK           bool
	closeTerminalFail bool
	removeAttempted   bool
	removeCompleted   bool
	pendingDropDir    bool
	asyncRemoveErr    error
	dropResolvedCh    chan struct{}
	removeDirFn       func(string) error
	afterAsyncDropDir func()
}

type boundedCloser interface {
	CloseWithTimeout(timeout time.Duration) error
}

type eventualCloseObserver interface {
	WaitCloseOutcome() error
}

const (
	defaultOwnerBoundedCloseTimeout = 5 * time.Second
	defaultExpiredOwnerCloseGrace   = 750 * time.Millisecond
	defaultCLIDeferredCleanupGrace  = 5 * time.Second
)

var (
	ownerBoundedCloseTimeoutNs atomic.Int64
	cliDeferredCleanupGraceNs  atomic.Int64

	pendingDeferredDirMu     sync.Mutex
	pendingDeferredDirOwners []*processUsageDBOwner
)

func init() {
	ownerBoundedCloseTimeoutNs.Store(int64(defaultOwnerBoundedCloseTimeout))
	cliDeferredCleanupGraceNs.Store(int64(defaultCLIDeferredCleanupGrace))
}

func cliDeferredCleanupGrace() time.Duration {
	d := time.Duration(cliDeferredCleanupGraceNs.Load())
	if d < 0 {
		return 0
	}
	return d
}

func registerPendingDeferredDirOwner(o *processUsageDBOwner) {
	if o == nil {
		return
	}
	pendingDeferredDirMu.Lock()
	defer pendingDeferredDirMu.Unlock()
	for _, existing := range pendingDeferredDirOwners {
		if existing == o {
			return
		}
	}
	pendingDeferredDirOwners = append(pendingDeferredDirOwners, o)
}

func unregisterPendingDeferredDirOwner(o *processUsageDBOwner) {
	if o == nil {
		return
	}
	pendingDeferredDirMu.Lock()
	defer pendingDeferredDirMu.Unlock()
	out := pendingDeferredDirOwners[:0]
	for _, existing := range pendingDeferredDirOwners {
		if existing != o {
			out = append(out, existing)
		}
	}
	for i := len(out); i < len(pendingDeferredDirOwners); i++ {
		pendingDeferredDirOwners[i] = nil
	}
	pendingDeferredDirOwners = out
}

func resetPendingDeferredDirCleanupsForTest() {
	pendingDeferredDirMu.Lock()
	for i := range pendingDeferredDirOwners {
		pendingDeferredDirOwners[i] = nil
	}
	pendingDeferredDirOwners = nil
	pendingDeferredDirMu.Unlock()
}

// drainPendingDeferredDirCleanups gives deferred directory removals (queued
// when a guarded open or close outlived its benchmark deadline without
// -keep-dir) a bounded grace period at the CLI boundary. Directories are only
// removed after a confirmed safe close; any directory whose cleanup remains
// pending or unconfirmed at exit is retained and reported to report.
func drainPendingDeferredDirCleanups(grace time.Duration, report io.Writer) {
	pendingDeferredDirMu.Lock()
	if len(pendingDeferredDirOwners) == 0 {
		pendingDeferredDirMu.Unlock()
		return
	}
	owners := append([]*processUsageDBOwner(nil), pendingDeferredDirOwners...)
	pendingDeferredDirMu.Unlock()

	var deadline time.Time
	if grace > 0 {
		deadline = time.Now().Add(grace)
	}

	for _, o := range owners {
		if o == nil {
			continue
		}
		o.mu.Lock()
		var waitCh chan struct{}
		// Wait whenever deferred deletion was requested and has neither
		// completed nor hit a terminal close failure—including when an async
		// callback has already claimed removeAttempted and is mid-deletion.
		if o.pendingDropDir && !o.removeCompleted && !o.closeTerminalFail && grace > 0 {
			if !o.closeOK || o.removeAttempted {
				waitCh = o.ensureDropResolvedChLocked()
			}
		}
		o.mu.Unlock()

		if waitCh != nil {
			if rem := time.Until(deadline); rem > 0 {
				timer := time.NewTimer(rem)
				select {
				case <-waitCh:
				case <-timer.C:
				}
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
			}
		}

		// If safe close was confirmed before/during grace without an async
		// callback claiming removeAttempted yet, complete removal synchronously.
		o.mu.Lock()
		var syncRemoveDir string
		var afterDrop func()
		if o.pendingDropDir && o.closeOK && !o.removeAttempted && o.instance != nil && o.instance.Dir != "" {
			o.removeAttempted = true
			syncRemoveDir = o.instance.Dir
			afterDrop = o.afterAsyncDropDir
		}
		o.mu.Unlock()
		if syncRemoveDir != "" {
			rmErr := o.removeDirFilesystem(syncRemoveDir)
			if afterDrop != nil {
				afterDrop()
			}
			o.mu.Lock()
			o.asyncRemoveErr = rmErr
			o.removeCompleted = true
			o.notifyDropResolvedLocked()
			o.mu.Unlock()
		}

		o.mu.Lock()
		name := "db"
		dir := ""
		if o.instance != nil {
			if o.instance.Name != "" {
				name = o.instance.Name
			}
			dir = o.instance.Dir
		}
		pending := o.pendingDropDir
		claimed := o.removeAttempted
		completed := o.removeCompleted
		rmErr := o.asyncRemoveErr
		terminalFail := o.closeTerminalFail
		closedOK := o.closeOK
		o.mu.Unlock()

		unregisterPendingDeferredDirOwner(o)
		if !pending || dir == "" || report == nil {
			continue
		}
		if completed && rmErr == nil {
			continue
		}
		if completed || (!claimed && (terminalFail || !closedOK)) {
			if _, statErr := os.Stat(dir); errors.Is(statErr, os.ErrNotExist) {
				continue
			}
		}
		switch {
		case completed && rmErr != nil:
			fmt.Fprintf(report, "Note: retaining %s directory %s (remove after close failed: %v)\n", name, dir, rmErr)
		case claimed && !completed:
			fmt.Fprintf(report, "Note: retaining %s directory %s (directory deletion still in progress at exit)\n", name, dir)
		case terminalFail:
			fmt.Fprintf(report, "Note: retaining %s directory %s (safe close not confirmed before exit)\n", name, dir)
		case !closedOK:
			fmt.Fprintf(report, "Note: retaining %s directory %s (cleanup still pending at exit)\n", name, dir)
		}
	}
}

func expiredOwnerCloseBudget() time.Duration {
	maxCleanup := time.Duration(ownerBoundedCloseTimeoutNs.Load())
	if maxCleanup <= 0 {
		maxCleanup = defaultOwnerBoundedCloseTimeout
	}
	if maxCleanup < defaultExpiredOwnerCloseGrace {
		return maxCleanup
	}
	return defaultExpiredOwnerCloseGrace
}

func closeCloserBoundedAndObserve(label string, closer io.Closer, timeout time.Duration, onEventuallyClosedOK func()) error {
	return closeCloserBoundedAndObserveWithFailure(label, closer, timeout, onEventuallyClosedOK, nil)
}

func closeCloserBoundedAndObserveWithFailure(
	label string,
	closer io.Closer,
	timeout time.Duration,
	onEventuallyClosedOK func(),
	onEventuallyCloseFailed func(),
) error {
	if closer == nil {
		if onEventuallyClosedOK != nil {
			onEventuallyClosedOK()
		}
		return nil
	}
	if timeout <= 0 {
		timeout = time.Nanosecond
	}
	if bc, ok := closer.(boundedCloser); ok {
		err := bc.CloseWithTimeout(timeout)
		if err == nil {
			if onEventuallyClosedOK != nil {
				onEventuallyClosedOK()
			}
			return nil
		}
		if obs, ok := closer.(eventualCloseObserver); ok {
			if onEventuallyClosedOK != nil || onEventuallyCloseFailed != nil {
				go func() {
					if obs.WaitCloseOutcome() == nil {
						if onEventuallyClosedOK != nil {
							onEventuallyClosedOK()
						}
					} else if onEventuallyCloseFailed != nil {
						onEventuallyCloseFailed()
					}
				}()
			}
		} else if onEventuallyCloseFailed != nil {
			onEventuallyCloseFailed()
		}
		return err
	}
	doneCh := make(chan error, 1)
	go func() {
		doneCh <- closer.Close()
	}()
	timer := time.NewTimer(timeout)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	select {
	case err := <-doneCh:
		if err == nil {
			if onEventuallyClosedOK != nil {
				onEventuallyClosedOK()
			}
		} else if onEventuallyCloseFailed != nil {
			onEventuallyCloseFailed()
		}
		return err
	case <-timer.C:
		if onEventuallyClosedOK != nil || onEventuallyCloseFailed != nil {
			go func() {
				if <-doneCh == nil {
					if onEventuallyClosedOK != nil {
						onEventuallyClosedOK()
					}
				} else if onEventuallyCloseFailed != nil {
					onEventuallyCloseFailed()
				}
			}()
		}
		return fmt.Errorf("%s close timed out after %s", label, timeout)
	}
}

func closeDBWrapperBoundedAndObserve(label string, wrapper kvstore.DB, timeout time.Duration, onEventuallyClosedOK func()) error {
	return closeDBWrapperBoundedAndObserveWithFailure(label, wrapper, timeout, onEventuallyClosedOK, nil)
}

func closeDBWrapperBoundedAndObserveWithFailure(
	label string,
	wrapper kvstore.DB,
	timeout time.Duration,
	onEventuallyClosedOK func(),
	onEventuallyCloseFailed func(),
) error {
	if wrapper == nil {
		if onEventuallyClosedOK != nil {
			onEventuallyClosedOK()
		}
		return nil
	}
	return closeCloserBoundedAndObserveWithFailure(label, wrapper, timeout, onEventuallyClosedOK, onEventuallyCloseFailed)
}

func closeDBWrapperBounded(label string, wrapper kvstore.DB, timeout time.Duration) error {
	return closeDBWrapperBoundedAndObserve(label, wrapper, timeout, nil)
}

func (o *processUsageDBOwner) close() error {
	return o.closeWithGuard(nil)
}

func (o *processUsageDBOwner) isCloseAttempted() bool {
	if o == nil {
		return true
	}
	o.mu.Lock()
	attempted := o.closeAttempted
	o.mu.Unlock()
	return attempted
}

func (o *processUsageDBOwner) closeWithGuard(guard *benchGuard) error {
	if o.isCloseAttempted() {
		return nil
	}
	if guard == nil || (guard.deadline.IsZero() && guard.maxRSSBytes == 0) {
		return o.closeWithMode(false, 0, time.Time{}, nil)
	}
	if guard.deadline.IsZero() {
		if err := guard.Checkpoint(); err != nil {
			return errors.Join(err, o.closeBoundedForCleanupWithGuard(guard))
		}
		err := o.closeWithMode(false, 0, time.Time{}, nil)
		return errors.Join(err, guard.Checkpoint())
	}
	if err := guard.Checkpoint(); err != nil {
		return errors.Join(err, o.closeBoundedForCleanupWithGuard(guard))
	}
	rem := guard.deadline.Sub(guard.now())
	if rem <= 0 {
		return errors.Join(guard.Checkpoint(), o.closeBoundedForCleanupWithGuard(guard))
	}
	err := o.closeWithMode(true, rem, guard.deadline, guardNowFn(guard))
	if err != nil {
		return errors.Join(err, guard.Checkpoint())
	}
	return guard.Checkpoint()
}

func (o *processUsageDBOwner) closeBoundedForCleanup() error {
	if o == nil {
		return nil
	}
	return o.closeBoundedForCleanupWithGuard(o.guard)
}

func (o *processUsageDBOwner) closeBoundedForCleanupWithGuard(guard *benchGuard) error {
	if o == nil {
		return nil
	}
	if guard == nil {
		guard = o.guard
	}
	var budget time.Duration
	var deadline time.Time
	var nowFn func() time.Time
	if guard != nil && !guard.deadline.IsZero() {
		nowFn = guardNowFn(guard)
		rem := guard.deadline.Sub(nowFn())
		if rem <= 0 {
			budget = expiredOwnerCloseBudget()
		} else {
			maxCleanup := time.Duration(ownerBoundedCloseTimeoutNs.Load())
			if maxCleanup <= 0 {
				maxCleanup = defaultOwnerBoundedCloseTimeout
			}
			if rem < maxCleanup {
				budget = rem
				deadline = guard.deadline
			} else {
				budget = maxCleanup
			}
		}
	}
	return o.closeWithMode(true, budget, deadline, nowFn)
}

func (o *processUsageDBOwner) closeWithMode(bounded bool, explicitBudget time.Duration, deadline time.Time, nowFn func() time.Time) error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	if o.closeAttempted {
		o.mu.Unlock()
		return nil
	}
	o.closeAttempted = true
	inst := o.instance
	if inst == nil {
		o.closeOK = true
		o.mu.Unlock()
		return nil
	}
	wrapper := inst.Wrapper
	fallbackBudget := inst.fallbackCloseWaitBudget
	instName := inst.Name
	o.mu.Unlock()

	if wrapper == nil {
		_, _ = inst.waitFallbackWorkersForClose(0, false)
		o.mu.Lock()
		o.closeOK = true
		o.mu.Unlock()
		return nil
	}
	var err error
	if bounded {
		if nowFn == nil {
			nowFn = time.Now
		}
		waitBudget := time.Duration(ownerBoundedCloseTimeoutNs.Load())
		if waitBudget <= 0 {
			waitBudget = defaultOwnerBoundedCloseTimeout
		}
		if explicitBudget > 0 && (explicitBudget < waitBudget || !deadline.IsZero()) {
			waitBudget = explicitBudget
		}
		if fallbackBudget > 0 {
			waitBudget = fallbackBudget
		}
		waitStart := nowFn()
		waited, waitErr := inst.waitFallbackWorkersForClose(waitBudget, true)
		if waitErr != nil {
			go func() {
				_, _ = inst.waitFallbackWorkersForClose(0, false)
				if wrapper.Close() == nil {
					o.endSecondaryHandleClosedOK()
				} else {
					o.endSecondaryHandleCloseFailed()
				}
			}()
			return fmt.Errorf("close %s: %w", instName, waitErr)
		}
		rem := waitBudget
		if !deadline.IsZero() {
			rem = deadline.Sub(nowFn())
			if rem <= 0 {
				rem = time.Nanosecond
			}
		} else if waited {
			rem = waitBudget - nowFn().Sub(waitStart)
			if rem <= 0 {
				rem = time.Nanosecond
			}
		}
		err = closeDBWrapperBoundedAndObserveWithFailure(instName, wrapper, rem, o.endSecondaryHandleClosedOK, o.endSecondaryHandleCloseFailed)
		if err != nil {
			return fmt.Errorf("close %s: %w", instName, err)
		}
		return nil
	} else {
		_, _ = inst.waitFallbackWorkersForClose(0, false)
		err = wrapper.Close()
	}
	if err != nil {
		o.endSecondaryHandleCloseFailed()
		return fmt.Errorf("close %s: %w", instName, err)
	}
	o.mu.Lock()
	o.closeOK = true
	o.closeTerminalFail = false
	o.notifyDropResolvedLocked()
	o.mu.Unlock()
	return nil
}

func (o *processUsageDBOwner) ensureDropResolvedChLocked() chan struct{} {
	if o.dropResolvedCh == nil {
		o.dropResolvedCh = make(chan struct{})
	}
	return o.dropResolvedCh
}

func (o *processUsageDBOwner) notifyDropResolvedLocked() {
	if o.dropResolvedCh != nil {
		select {
		case <-o.dropResolvedCh:
		default:
			close(o.dropResolvedCh)
		}
	}
}

func (o *processUsageDBOwner) closeForReopen() error {
	return o.closeForReopenWithGuard(nil)
}

func (o *processUsageDBOwner) closeForReopenWithGuard(guard *benchGuard) error {
	if err := o.closeWithGuard(guard); err != nil {
		return err
	}
	if o != nil {
		o.mu.Lock()
		if o.instance != nil {
			o.instance.Wrapper = nil
		}
		o.mu.Unlock()
	}
	return nil
}

func (o *processUsageDBOwner) beginPendingOpen() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.closeAttempted = true
	o.closeOK = false
	o.closeTerminalFail = false
	o.dropResolvedCh = nil
	o.mu.Unlock()
}

func (o *processUsageDBOwner) removeDirFilesystem(dir string) error {
	if o != nil && o.removeDirFn != nil {
		return o.removeDirFn(dir)
	}
	return os.RemoveAll(dir)
}

func (o *processUsageDBOwner) adoptReopened(wrapper kvstore.DB) {
	if o == nil {
		return
	}
	o.mu.Lock()
	if o.instance != nil {
		o.instance.Wrapper = wrapper
		o.instance.resetFallbackWorkersAfterReopen()
	}
	o.closeAttempted = false
	o.closeOK = false
	o.closeTerminalFail = false
	o.removeAttempted = false
	o.removeCompleted = false
	o.pendingDropDir = false
	o.asyncRemoveErr = nil
	o.dropResolvedCh = nil
	o.mu.Unlock()
}

func (o *processUsageDBOwner) beginSecondaryHandle() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.closeAttempted = true
	o.closeOK = false
	o.closeTerminalFail = false
	o.dropResolvedCh = nil
	o.mu.Unlock()
}

func (o *processUsageDBOwner) endSecondaryHandleClosedOK() {
	if o == nil {
		return
	}
	o.mu.Lock()
	o.closeOK = true
	o.closeTerminalFail = false
	var dir string
	var afterDrop func()
	shouldDrop := o.pendingDropDir && !o.removeAttempted && o.instance != nil && o.instance.Dir != ""
	if shouldDrop {
		o.removeAttempted = true
		dir = o.instance.Dir
		afterDrop = o.afterAsyncDropDir
	}
	o.mu.Unlock()
	if shouldDrop {
		rmErr := o.removeDirFilesystem(dir)
		if afterDrop != nil {
			afterDrop()
		}
		o.mu.Lock()
		o.asyncRemoveErr = rmErr
		o.removeCompleted = true
		o.notifyDropResolvedLocked()
		o.mu.Unlock()
		if rmErr == nil {
			unregisterPendingDeferredDirOwner(o)
		}
		return
	}
	o.mu.Lock()
	if !o.removeAttempted {
		o.notifyDropResolvedLocked()
	}
	o.mu.Unlock()
}

func (o *processUsageDBOwner) endSecondaryHandleCloseFailed() {
	if o == nil {
		return
	}
	o.mu.Lock()
	if !o.closeOK {
		o.closeTerminalFail = true
	}
	o.notifyDropResolvedLocked()
	o.mu.Unlock()
}

func (o *processUsageDBOwner) removeDir() error {
	if o == nil {
		return nil
	}
	o.mu.Lock()
	if o.instance == nil || o.instance.Dir == "" || o.removeAttempted {
		o.mu.Unlock()
		return nil
	}
	if !o.closeOK {
		o.pendingDropDir = true
		_ = o.ensureDropResolvedChLocked()
		if o.closeTerminalFail {
			o.notifyDropResolvedLocked()
		}
		o.mu.Unlock()
		registerPendingDeferredDirOwner(o)
		return nil
	}
	o.removeAttempted = true
	name := o.instance.Name
	dir := o.instance.Dir
	o.mu.Unlock()
	err := o.removeDirFilesystem(dir)
	o.mu.Lock()
	o.asyncRemoveErr = err
	o.removeCompleted = true
	o.notifyDropResolvedLocked()
	o.mu.Unlock()
	if err != nil {
		return fmt.Errorf("remove %s directory: %w", name, err)
	}
	return nil
}

func (o *processUsageDBOwner) cleanup(keepDir bool) error {
	closeErr := o.closeBoundedForCleanup()
	if keepDir {
		return closeErr
	}
	return errors.Join(closeErr, o.removeDir())
}
