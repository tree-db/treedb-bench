package main

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

const (
	rocksDBIdlePollInterval       = 5 * time.Millisecond
	rocksDBIdleConfirmRecheckWait = 2 * time.Millisecond
)

var rocksDBPendingWorkProperties = [...]string{
	"rocksdb.num-running-flushes",
	"rocksdb.mem-table-flush-pending",
	"rocksdb.num-running-compactions",
	"rocksdb.compaction-pending",
	"rocksdb.num-immutable-mem-table",
}

func sampleRocksDBPendingWork(readProp func(string) (string, bool)) (uint64, error) {
	if readProp == nil {
		return 0, fmt.Errorf("rocksdb property reader unavailable")
	}
	var pending uint64
	var missing []string
	for _, key := range rocksDBPendingWorkProperties {
		raw, ok := readProp(key)
		if !ok {
			missing = append(missing, key)
			continue
		}
		v, err := strconv.ParseUint(strings.TrimSpace(raw), 10, 64)
		if err != nil {
			return 0, fmt.Errorf("rocksdb property %s=%q: %w", key, raw, err)
		}
		pending += v
	}
	if len(missing) > 0 {
		return 0, fmt.Errorf("rocksdb background-work properties unavailable: %s", strings.Join(missing, ", "))
	}
	return pending, nil
}

func waitForRocksDBIdleUntilDeadline(
	deadline time.Time,
	timeout time.Duration,
	cancelCh <-chan struct{},
	readProp func(string) (string, bool),
	nowFn func() time.Time,
) error {
	if nowFn == nil {
		nowFn = time.Now
	}
	idleStreak := 0
	var lastPending uint64
	for {
		select {
		case <-cancelCh:
			return fmt.Errorf("rocksdb settle timed out after %s (pending=%d)", timeout, lastPending)
		default:
		}
		if !nowFn().Before(deadline) {
			return fmt.Errorf("rocksdb settle timed out after %s (pending=%d)", timeout, lastPending)
		}
		pending, err := sampleRocksDBPendingWork(readProp)
		if err != nil {
			return err
		}
		if !nowFn().Before(deadline) {
			return fmt.Errorf("rocksdb settle timed out after %s (pending=%d)", timeout, pending)
		}
		if pending == 0 {
			idleStreak++
			if idleStreak >= 2 {
				return nil
			}
		} else {
			idleStreak = 0
			lastPending = pending
		}

		wait := rocksDBIdlePollInterval
		if idleStreak > 0 {
			wait = rocksDBIdleConfirmRecheckWait
		}
		rem := deadline.Sub(nowFn())
		if rem <= 0 {
			return fmt.Errorf("rocksdb settle timed out after %s (pending=%d)", timeout, pending)
		}
		if wait > rem {
			wait = rem
		}
		timer := time.NewTimer(wait)
		select {
		case <-cancelCh:
			if !timer.Stop() {
				select {
				case <-timer.C:
				default:
				}
			}
			return fmt.Errorf("rocksdb settle timed out after %s (pending=%d)", timeout, pending)
		case <-timer.C:
		}
	}
}
