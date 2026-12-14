//go:build sqlite_bench && cgo

package collections_test

import (
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

const (
	defaultCollectionBenchBatchSize      = 8000
	collectionBenchSeedDocs              = 4096
	collectionBenchCities                = 64
	collectionBenchIndexedPad            = "01234567890123456789"
	defaultCollectionMixedWriteBatchSize = 128
)

func benchmarkBatchSize(b *testing.B) int {
	b.Helper()

	raw := strings.TrimSpace(os.Getenv("TREEDB_COLLECTION_BENCH_BATCH_SIZE"))
	if raw == "" {
		return defaultCollectionBenchBatchSize
	}
	n, err := strconv.Atoi(raw)
	if err != nil || n <= 0 {
		b.Fatalf("unsupported TREEDB_COLLECTION_BENCH_BATCH_SIZE=%q", raw)
	}
	return n
}

func benchmarkBoolEnv(tb testing.TB, name string, def bool) bool {
	tb.Helper()

	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		tb.Fatalf("unsupported %s=%q", name, raw)
	}
	return v
}

func benchmarkIntEnv(tb testing.TB, name string, def int) int {
	tb.Helper()

	raw := strings.TrimSpace(os.Getenv(name))
	if raw == "" {
		return def
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < 0 {
		tb.Fatalf("unsupported %s=%q", name, raw)
	}
	return v
}

func benchmarkReportCheckpointSplit(b *testing.B, docs int, insertElapsed, syncElapsed time.Duration) {
	b.Helper()

	if docs <= 0 {
		return
	}
	b.ReportMetric(float64(insertElapsed.Nanoseconds())/float64(docs), "insert_ns/doc")
	b.ReportMetric(float64(syncElapsed.Nanoseconds())/float64(docs), "sync_ns/doc")
}

func benchmarkReportDiskUsage(b *testing.B, docs int, totalBytes uint64) {
	b.Helper()

	if docs <= 0 {
		return
	}
	b.ReportMetric(float64(docs), "stored_docs")
	b.ReportMetric(float64(totalBytes), "disk_total_bytes")
	b.ReportMetric(float64(totalBytes)/float64(docs), "disk_bytes/doc")
}

func appendZeroPaddedInt(dst []byte, n, width int) []byte {
	var scratch [20]byte
	pos := len(scratch)
	if n == 0 {
		pos--
		scratch[pos] = '0'
	} else {
		for n > 0 {
			pos--
			scratch[pos] = byte('0' + n%10)
			n /= 10
		}
	}
	for pad := width - (len(scratch) - pos); pad > 0; pad-- {
		dst = append(dst, '0')
	}
	return append(dst, scratch[pos:]...)
}

func benchmarkDocumentID(n int) []byte {
	out := make([]byte, 0, len("u-")+9)
	out = append(out, "u-"...)
	return appendZeroPaddedInt(out, n, 9)
}

func benchmarkIndexedDocument(n int) []byte {
	out := make([]byte, 0, 112)
	out = append(out, `{"name":"user-`...)
	out = appendZeroPaddedInt(out, n, 9)
	out = append(out, `","email":"user-`...)
	out = appendZeroPaddedInt(out, n, 9)
	out = append(out, `@example.com","city":"city-`...)
	out = appendZeroPaddedInt(out, n%collectionBenchCities, 2)
	out = append(out, `","pad":"`...)
	out = append(out, collectionBenchIndexedPad...)
	out = append(out, `"}`...)
	return out
}
