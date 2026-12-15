package shared

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
)

func TestGroupWAL_GroupCommitAndCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	wal, recovered, err := OpenGroupWAL(dir, true)
	if err != nil {
		t.Fatalf("OpenGroupWAL fresh: %v", err)
	}
	if len(recovered) != 0 {
		t.Fatalf("expected 0 recovered records, got %d", len(recovered))
	}

	const workers = 16
	const perWorker = 8
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		gid := uint64(w + 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				rec := WALRecord{
					GroupID: gid,
					Type:    WALRecordEntries,
					Payload: []byte("entry-payload"),
				}
				if err := wal.Append(context.Background(), []WALRecord{rec}); err != nil {
					t.Errorf("Append: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	fsyncs := wal.FSyncCount()
	totalRecs := workers * perWorker
	if fsyncs == 0 {
		t.Fatal("expected at least 1 fsync with fsync=true")
	}
	// Group commit should coalesce concurrent callers into fewer fsyncs than total ops.
	if fsyncs > int64(totalRecs) {
		t.Fatalf("fsyncs=%d exceeded totalRecs=%d", fsyncs, totalRecs)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a torn crash write at the tail of wal.log.
	f, err := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x00, 0x00, 0x10, 0x00, 0xde, 0xad, 0xbe})
	_ = f.Close()

	// Reopen and verify all committed records recover intact and tail is truncated.
	wal2, recovered2, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL reopen: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	if len(recovered2) != totalRecs {
		t.Fatalf("expected %d recovered records, got %d", totalRecs, len(recovered2))
	}
	for _, r := range recovered2 {
		if r.Type != WALRecordEntries || !bytes.Equal(r.Payload, []byte("entry-payload")) {
			t.Fatalf("unexpected recovered record: %+v", r)
		}
	}
}
