//go:build linux

package clusterbench

import (
	"bufio"
	"os"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func collectProcessTelemetry(t *ClusterTelemetry) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.HeapAllocBytes = ms.HeapAlloc
	t.Goroutines = runtime.NumGoroutine()

	if rss, ok := readLinuxVmRSS(); ok {
		t.RSSBytes = rss
	} else {
		t.RSSBytes = ms.Sys
	}

	t.OpenFDs = countLinuxOpenFDs()
	t.ProcessCPUTime = readProcessCPUTime()
}

func readLinuxVmRSS() (uint64, bool) {
	f, err := os.Open("/proc/self/status")
	if err != nil {
		return 0, false
	}
	defer func() { _ = f.Close() }()

	sc := bufio.NewScanner(f)
	for sc.Scan() {
		line := sc.Text()
		if !strings.HasPrefix(line, "VmRSS:") {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 2 {
			return 0, false
		}
		kb, err := strconv.ParseUint(fields[1], 10, 64)
		if err != nil {
			return 0, false
		}
		return kb * 1024, true
	}
	return 0, false
}

func countLinuxOpenFDs() int {
	entries, err := os.ReadDir("/proc/self/fd")
	if err != nil {
		return -1
	}
	// Subtract 1 for the directory handle opened by os.ReadDir itself.
	if len(entries) > 0 {
		return len(entries) - 1
	}
	return 0
}

func readProcessCPUTime() time.Duration {
	var ru syscall.Rusage
	if err := syscall.Getrusage(syscall.RUSAGE_SELF, &ru); err != nil {
		return 0
	}
	user := time.Duration(ru.Utime.Sec)*time.Second + time.Duration(ru.Utime.Usec)*time.Microsecond
	sys := time.Duration(ru.Stime.Sec)*time.Second + time.Duration(ru.Stime.Usec)*time.Microsecond
	return user + sys
}
