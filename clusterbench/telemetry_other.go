//go:build !linux

package clusterbench

import (
	"os"
	"runtime"
	"syscall"
	"time"
)

func collectProcessTelemetry(t *ClusterTelemetry) {
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.HeapAllocBytes = ms.HeapAlloc
	t.RSSBytes = ms.Sys
	t.Goroutines = runtime.NumGoroutine()
	t.OpenFDs = countDevOpenFDs()
	t.ProcessCPUTime = readProcessCPUTime()
}

func countDevOpenFDs() int {
	entries, err := os.ReadDir("/dev/fd")
	if err != nil {
		return -1
	}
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
