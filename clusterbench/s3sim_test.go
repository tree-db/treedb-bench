package clusterbench

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestS3Sim_ConditionalCASRangeListAndFaults(t *testing.T) {
	s3, err := NewS3Sim(S3SimConfig{
		PutLatency: 2 * time.Millisecond,
		GetLatency: 1 * time.Millisecond,
	})
	if err != nil {
		t.Fatalf("NewS3Sim: %v", err)
	}
	defer func() { _ = s3.Close() }()

	ctx := context.Background()
	cli := NewS3Client(s3.URL())

	// 1. Atomic create-if-absent (If-None-Match: *).
	etag1, err := cli.PutIfNoneMatch(ctx, "p1/manifest.json", []byte(`{"epoch":1}`))
	if err != nil || etag1 == "" {
		t.Fatalf("PutIfNoneMatch #1: etag=%q err=%v", etag1, err)
	}
	if _, err := cli.PutIfNoneMatch(ctx, "p1/manifest.json", []byte(`{"epoch":2}`)); !errors.Is(err, ErrPreconditionFail) {
		t.Fatalf("expected ErrPreconditionFail on duplicate If-None-Match, got %v", err)
	}

	// 2. Concurrent race on If-None-Match: exactly 1 winner, N-1 HTTP 412s!
	const racers = 8
	var wins, conflicts atomic.Int32
	var wg sync.WaitGroup
	for i := 0; i < racers; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, rerr := cli.PutIfNoneMatch(ctx, "p1/wal/000001.wal", []byte("race-frame"))
			if rerr == nil {
				wins.Add(1)
			} else if errors.Is(rerr, ErrPreconditionFail) {
				conflicts.Add(1)
			}
		}()
	}
	wg.Wait()
	if wins.Load() != 1 || conflicts.Load() != racers-1 {
		t.Fatalf("expected 1 winner and %d conflicts, got wins=%d conflicts=%d", racers-1, wins.Load(), conflicts.Load())
	}

	// 3. Atomic CAS (If-Match: <etag>).
	if _, err := cli.PutIfMatch(ctx, "p1/manifest.json", []byte(`{"epoch":99}`), `"wrong-etag"`); !errors.Is(err, ErrPreconditionFail) {
		t.Fatalf("expected ErrPreconditionFail on mismatched If-Match, got %v", err)
	}
	etag2, err := cli.PutIfMatch(ctx, "p1/manifest.json", []byte(`{"epoch":2}`), etag1)
	if err != nil || etag2 == "" || etag2 == etag1 {
		t.Fatalf("PutIfMatch expected new etag, got %q err=%v", etag2, err)
	}

	// 4. GET, HEAD, HTTP 206 Range.
	got, gotETag, err := cli.Get(ctx, "p1/manifest.json")
	if err != nil || string(got) != `{"epoch":2}` || gotETag != etag2 {
		t.Fatalf("Get mismatch: got=%q etag=%q err=%v", string(got), gotETag, err)
	}
	size, headETag, err := cli.Head(ctx, "p1/manifest.json")
	if err != nil || size != int64(len(got)) || headETag != etag2 {
		t.Fatalf("Head mismatch: size=%d etag=%q err=%v", size, headETag, err)
	}
	rng, _, err := cli.GetRange(ctx, "p1/manifest.json", 2, 5)
	if err != nil || string(rng) != "epoch" {
		t.Fatalf("GetRange mismatch: got=%q err=%v", string(rng), err)
	}

	// 5. ListObjectsV2.
	_, _ = cli.Put(ctx, "p1/wal/000002.wal", []byte("w2"))
	_, _ = cli.Put(ctx, "p2/wal/000001.wal", []byte("other"))
	items, err := cli.List(ctx, "p1/wal/")
	if err != nil || len(items) != 2 {
		t.Fatalf("List expected 2 items under p1/wal/, got %+v err=%v", items, err)
	}
	if items[0].Key != "p1/wal/000001.wal" || items[1].Key != "p1/wal/000002.wal" {
		t.Fatalf("unexpected sorted list keys: %+v", items)
	}

	// 6. Jepsen s3-fault injection (FailAll503).
	s3.SetFaultInjection(S3FaultConfig{FailAll503: true})
	if _, _, err := cli.Get(ctx, "p1/manifest.json"); err == nil {
		t.Fatal("expected HTTP 503 error during FailAll503 fault")
	}
	s3.ClearFaults()
	if _, _, err := cli.Get(ctx, "p1/manifest.json"); err != nil {
		t.Fatalf("expected recovery after ClearFaults, got %v", err)
	}

	stats := s3.Stats()
	if stats.PutCount < 5 || stats.Conflict412Count < int64(racers+1) || stats.RangeCount != 1 || stats.Fault503Count == 0 {
		t.Fatalf("unexpected S3Sim stats: %+v", stats)
	}
}
