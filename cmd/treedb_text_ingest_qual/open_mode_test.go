package main

import (
	"testing"

	"treedb.dev/collections"
)

func TestOpenIngestQualDBUsesSemanticCOWProfile(t *testing.T) {
	dir := t.TempDir()
	q, err := openIngestQualDB(dir, "")
	if err != nil {
		t.Fatalf("openIngestQualDB: %v", err)
	}
	if q.profile != "command_wal_durable" {
		_ = q.Close()
		t.Fatalf("profile = %q, want command_wal_durable", q.profile)
	}
	if q.memMode != "cow_btree" {
		_ = q.Close()
		t.Fatalf("memMode = %q, want cow_btree", q.memMode)
	}
	if _, err := q.mgr.CreateCollection(&collections.CollectionMeta{Name: "docs"}); err != nil {
		_ = q.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := q.mgr.OpenCollection("docs")
	if err != nil {
		_ = q.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("q1")}, [][]byte{[]byte(`{"title":"qual","body":"doc"}`)}); err != nil {
		_ = q.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := q.Checkpoint(); err != nil {
		_ = q.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := q.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := openIngestQualDB(dir, "")
	if err != nil {
		t.Fatalf("reopen openIngestQualDB: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopen Close: %v", err)
		}
	}()
	col2, err := reopened.mgr.OpenCollection("docs")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	if doc, err := col2.Get([]byte("q1")); err != nil || len(doc) == 0 {
		t.Fatalf("reopen Get(q1): doc=%q err=%v", doc, err)
	}
}

func TestProduceModeSourceChunkAndReopen(t *testing.T) {
	dir := t.TempDir()
	r, err := produceMode(dir, "source_chunk", 8, 1)
	if err != nil {
		t.Fatalf("produceMode(source_chunk): %v", err)
	}
	if r.Profile != "raw-backend" || r.MemtableMode != "raw-backend" {
		t.Fatalf("source_chunk storage path = (%q, %q), want (raw-backend, raw-backend)", r.Profile, r.MemtableMode)
	}
	if !r.ParentsTextIndexed || r.GeneratedChunks <= 0 {
		t.Fatalf("unexpected source_chunk result: parents=%t chunks=%d", r.ParentsTextIndexed, r.GeneratedChunks)
	}
	if !r.ReopenOK {
		t.Fatalf("source_chunk reopen validation failed: probe=%+v reopen=%+v", r.Probe, r.Reopen)
	}
}

func TestProduceModeScale10kSemantic(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 10k qualification test in -short mode")
	}
	for _, mode := range []string{"indexed_insert", "maintenance", "post_load_backfill"} {
		t.Run(mode, func(t *testing.T) {
			r, err := produceMode(t.TempDir(), mode, 10_000, 1)
			if err != nil {
				t.Fatalf("produceMode(%s, 10000): %v", mode, err)
			}
			if r.Profile != "command_wal_durable" || r.MemtableMode != "cow_btree" {
				t.Fatalf("%s storage path = (%q, %q), want (command_wal_durable, cow_btree)", mode, r.Profile, r.MemtableMode)
			}
			if !r.ReopenOK {
				t.Fatalf("%s reopen validation failed", mode)
			}
			if err := validateRow(r); err != nil {
				t.Fatalf("%s validateRow: %v", mode, err)
			}
			key := mode + "/10000"
			expected, ok := expectedQualificationProbes[key]
			if !ok {
				t.Fatalf("missing expectedQualificationProbes[%q]", key)
			}
			if r.Probe.Results != expected.results || r.Probe.ResultsSHA256 != expected.sha256 {
				t.Fatalf("%s probe=(%d,%s) want (%d,%s)", key, r.Probe.Results, r.Probe.ResultsSHA256, expected.results, expected.sha256)
			}
		})
	}
}
