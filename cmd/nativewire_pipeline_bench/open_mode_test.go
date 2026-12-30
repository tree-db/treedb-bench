package main

import (
	"testing"

	"treedb.dev/collections"
)

func TestOpenNativewireBenchDBUsesSemanticCOWProfile(t *testing.T) {
	dir := t.TempDir()
	nb, err := openNativewireBenchDB(dir, false)
	if err != nil {
		t.Fatalf("openNativewireBenchDB: %v", err)
	}
	if nb.profile != "command_wal_durable" {
		_ = nb.Close()
		t.Fatalf("profile = %q, want command_wal_durable", nb.profile)
	}
	if nb.memMode != "cow_btree" {
		_ = nb.Close()
		t.Fatalf("memMode = %q, want cow_btree", nb.memMode)
	}
	if _, err := nb.mgr.CreateCollection(&collections.CollectionMeta{
		Name:    "pipe_bench",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}); err != nil {
		_ = nb.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := nb.mgr.OpenCollection("pipe_bench")
	if err != nil {
		_ = nb.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("n1")}, [][]byte{[]byte(`{"email":"n1@example.com"}`)}); err != nil {
		_ = nb.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := nb.Checkpoint(); err != nil {
		_ = nb.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := nb.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := openNativewireBenchDB(dir, false)
	if err != nil {
		t.Fatalf("reopen openNativewireBenchDB: %v", err)
	}
	defer func() {
		if err := reopened.Close(); err != nil {
			t.Fatalf("reopen Close: %v", err)
		}
	}()
	col2, err := reopened.mgr.OpenCollection("pipe_bench")
	if err != nil {
		t.Fatalf("reopen OpenCollection: %v", err)
	}
	if doc, err := col2.Get([]byte("n1")); err != nil || len(doc) == 0 {
		t.Fatalf("reopen Get(n1): doc=%q err=%v", doc, err)
	}
}
