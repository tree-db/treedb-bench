package main

import (
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

var (
	errBoundedOpCanceledBeforeStart    = errors.New("bounded operation canceled before start")
	errBoundedOpCompletedAfterDeadline = errors.New("bounded operation completed after deadline")
)

const (
	adapterGateClosingBit   = uint64(1) << 63
	defaultAdapterCloseWait = 5 * time.Second
)

// adapterCloseGate coordinates active operations (including bounded
// CheckpointWithTimeout workers, iterators, snapshots, and batches) against
// synchronous Close and bounded CloseWithTimeout so underlying database handles
// are never closed—and benchmark directories are never removed—while an
// operation remains in flight.
type adapterCloseGate struct {
	opState                atomic.Uint64
	closeMu                sync.Mutex
	closeFn                func() error
	closeDoneCh            chan struct{}
	inlineWaitCh           chan struct{}
	underlyingRan          bool
	finalCloseErr          error
	timedOutCloseErr       error
	closeWaitTimeout       time.Duration
	nowFn                  func() time.Time
	beforeBoundedStartHook func()
	afterBoundedExitHook   func()
}

func (g *adapterCloseGate) now() time.Time {
	if g != nil && g.nowFn != nil {
		return g.nowFn()
	}
	return time.Now()
}

func (g *adapterCloseGate) isClosing() bool {
	return g == nil || g.opState.Load()&adapterGateClosingBit != 0
}

func (g *adapterCloseGate) enter(closedErr error) error {
	for {
		cur := g.opState.Load()
		if cur&adapterGateClosingBit != 0 {
			return closedErr
		}
		if g.opState.CompareAndSwap(cur, cur+1) {
			return nil
		}
	}
}

func (g *adapterCloseGate) leave() {
	if g.opState.Add(^uint64(0)) == adapterGateClosingBit {
		g.tryStartUnderlyingClose()
	}
}

func (g *adapterCloseGate) tryStartUnderlyingClose() {
	var run func()
	g.closeMu.Lock()
	if g.inlineWaitCh != nil {
		waitCh := g.inlineWaitCh
		g.inlineWaitCh = nil
		g.closeMu.Unlock()
		close(waitCh)
		return
	}
	if !g.underlyingRan && g.closeDoneCh != nil {
		g.underlyingRan = true
		doneCh := g.closeDoneCh
		closeFn := g.closeFn
		run = func() {
			var err error
			if closeFn != nil {
				err = closeFn()
			}
			g.closeMu.Lock()
			g.finalCloseErr = err
			close(doneCh)
			g.closeMu.Unlock()
		}
	}
	g.closeMu.Unlock()
	if run != nil {
		go run()
	}
}

func (g *adapterCloseGate) seal() {
	for {
		cur := g.opState.Load()
		if cur&adapterGateClosingBit != 0 {
			return
		}
		if g.opState.CompareAndSwap(cur, cur|adapterGateClosingBit) {
			return
		}
	}
}

func (g *adapterCloseGate) startCloseOnce(closeUnderlying func() error) chan struct{} {
	g.closeMu.Lock()
	if g.closeDoneCh != nil {
		doneCh := g.closeDoneCh
		g.closeMu.Unlock()
		return doneCh
	}
	doneCh := make(chan struct{})
	g.closeFn = closeUnderlying
	g.closeDoneCh = doneCh
	g.closeMu.Unlock()

	for {
		cur := g.opState.Load()
		if cur&adapterGateClosingBit != 0 {
			if cur == adapterGateClosingBit {
				g.tryStartUnderlyingClose()
			}
			break
		}
		if g.opState.CompareAndSwap(cur, cur|adapterGateClosingBit) {
			if cur == 0 {
				g.tryStartUnderlyingClose()
			}
			break
		}
	}
	return doneCh
}

func (g *adapterCloseGate) closeSync(closeUnderlying func() error) error {
	doneCh := g.startCloseOnce(closeUnderlying)
	<-doneCh
	g.closeMu.Lock()
	err := g.finalCloseErr
	g.closeMu.Unlock()
	return err
}

func (g *adapterCloseGate) waitCloseOutcome() error {
	if g == nil {
		return nil
	}
	g.closeMu.Lock()
	doneCh := g.closeDoneCh
	g.closeMu.Unlock()
	if doneCh == nil {
		return errors.New("adapter close gate: close not started")
	}
	<-doneCh
	g.closeMu.Lock()
	err := g.finalCloseErr
	g.closeMu.Unlock()
	return err
}

var closedAdapterGateCh = func() chan struct{} {
	ch := make(chan struct{})
	close(ch)
	return ch
}()

// beginCloseSyncInline seals the gate for synchronous inline teardown without
// allocating a closure, channel, or goroutine when no operations are active.
// When runNow is true, the caller MUST run its teardown inline and then call
// finishCloseSyncInline(err, fastLocked). Do not combine with closeWithTimeout
// on the same gate.
func (g *adapterCloseGate) beginCloseSyncInline() (runNow bool, fastLocked bool, prevErr error) {
	g.closeMu.Lock()
	if g.closeDoneCh != nil {
		doneCh := g.closeDoneCh
		g.closeMu.Unlock()
		<-doneCh
		g.closeMu.Lock()
		err := g.finalCloseErr
		g.closeMu.Unlock()
		return false, false, err
	}

	drained := false
	for {
		cur := g.opState.Load()
		if cur&adapterGateClosingBit != 0 {
			drained = (cur == adapterGateClosingBit)
			break
		}
		if g.opState.CompareAndSwap(cur, cur|adapterGateClosingBit) {
			drained = (cur == 0)
			break
		}
	}

	g.underlyingRan = true
	if drained {
		return true, true, nil
	}

	doneCh := make(chan struct{})
	waitCh := make(chan struct{})
	g.closeDoneCh = doneCh
	g.inlineWaitCh = waitCh
	if g.opState.Load() == adapterGateClosingBit {
		g.inlineWaitCh = nil
		close(waitCh)
	}
	g.closeMu.Unlock()
	<-waitCh
	return true, false, nil
}

func (g *adapterCloseGate) finishCloseSyncInline(err error, fastLocked bool) {
	if fastLocked {
		g.finalCloseErr = err
		g.closeDoneCh = closedAdapterGateCh
		g.closeMu.Unlock()
		return
	}
	g.closeMu.Lock()
	g.finalCloseErr = err
	doneCh := g.closeDoneCh
	g.closeMu.Unlock()
	if doneCh != nil {
		close(doneCh)
	}
}

func (g *adapterCloseGate) closeWithTimeout(label string, timeout time.Duration, closeUnderlying func() error) error {
	g.closeMu.Lock()
	if g.timedOutCloseErr != nil {
		err := g.timedOutCloseErr
		g.closeMu.Unlock()
		return err
	}
	waitBudget := timeout
	if g.closeWaitTimeout > 0 {
		waitBudget = g.closeWaitTimeout
	}
	if waitBudget <= 0 {
		waitBudget = defaultAdapterCloseWait
	}
	g.closeMu.Unlock()

	doneCh := g.startCloseOnce(closeUnderlying)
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
		g.closeMu.Lock()
		if g.timedOutCloseErr != nil {
			err := g.timedOutCloseErr
			g.closeMu.Unlock()
			return err
		}
		err := g.finalCloseErr
		g.closeMu.Unlock()
		return err
	case <-timer.C:
		timeoutErr := fmt.Errorf("%s close timed out after %s", label, waitBudget)
		g.closeMu.Lock()
		if g.timedOutCloseErr == nil {
			g.timedOutCloseErr = timeoutErr
		} else {
			timeoutErr = g.timedOutCloseErr
		}
		g.closeMu.Unlock()
		return timeoutErr
	}
}

func (g *adapterCloseGate) runBounded(
	label, opName string,
	timeout time.Duration,
	closedErr error,
	fn func() error,
) error {
	timeoutErr := fmt.Errorf("%s %s timed out after %s", label, opName, timeout)
	notStartedErr := fmt.Errorf("%w: %s %s timed out after %s", errBoundedOpCanceledBeforeStart, label, opName, timeout)
	completedLateErr := fmt.Errorf("%w: %s %s timed out after %s", errBoundedOpCompletedAfterDeadline, label, opName, timeout)
	if timeout <= 0 {
		return notStartedErr
	}
	start := g.now()
	deadline := start.Add(timeout)
	if err := g.enter(closedErr); err != nil {
		return err
	}
	rem := deadline.Sub(g.now())
	if rem <= 0 {
		g.leave()
		return notStartedErr
	}
	timer := time.NewTimer(rem)
	defer func() {
		if !timer.Stop() {
			select {
			case <-timer.C:
			default:
			}
		}
	}()
	type boundedOpResult struct {
		finishedAt time.Time
		err        error
	}
	beforeStart := g.beforeBoundedStartHook
	afterExit := g.afterBoundedExitHook
	var claimMu sync.Mutex
	runState := int32(0) // 0 = pending, 1 = started, 2 = canceled before start
	resCh := make(chan boundedOpResult, 1)
	go func() {
		if afterExit != nil {
			defer afterExit()
		}
		if beforeStart != nil {
			beforeStart()
		}
		claimMu.Lock()
		if runState != 0 {
			// Timer already canceled this unstarted operation and released its gate slot.
			claimMu.Unlock()
			return
		}
		if !g.now().Before(deadline) {
			runState = 2
			claimMu.Unlock()
			g.leave()
			resCh <- boundedOpResult{finishedAt: g.now(), err: notStartedErr}
			return
		}
		runState = 1
		claimMu.Unlock()

		released := false
		defer func() {
			if !released {
				g.leave()
			}
		}()
		err := fn()
		finishedAt := g.now()
		released = true
		g.leave()
		resCh <- boundedOpResult{finishedAt: finishedAt, err: err}
	}()
	select {
	case res := <-resCh:
		if res.err != nil {
			return res.err
		}
		if !res.finishedAt.Before(deadline) {
			return completedLateErr
		}
		return nil
	case <-timer.C:
		claimMu.Lock()
		if runState == 0 {
			runState = 2
			claimMu.Unlock()
			g.leave()
			return notStartedErr
		}
		canceled := runState == 2
		claimMu.Unlock()
		if canceled {
			return notStartedErr
		}
		select {
		case res := <-resCh:
			if res.err != nil {
				return res.err
			}
			if !res.finishedAt.Before(deadline) {
				return completedLateErr
			}
			return nil
		default:
		}
		return timeoutErr
	}
}
