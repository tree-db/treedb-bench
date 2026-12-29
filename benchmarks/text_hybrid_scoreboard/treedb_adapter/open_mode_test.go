package main

import (
	"testing"

	"treedb.dev/collections"
)

func TestOpenScoreboardDBUsesSemanticCOWProfile(t *testing.T) {
	dir := t.TempDir()
	s, err := openScoreboardDB(dir, "")
	if err != nil {
		t.Fatalf("openScoreboardDB: %v", err)
	}
	if s.profile != "command_wal_durable" {
		_ = s.Close()
		t.Fatalf("profile = %q, want command_wal_durable", s.profile)
	}
	if s.memMode != "cow_btree" {
		_ = s.Close()
		t.Fatalf("memMode = %q, want cow_btree", s.memMode)
	}
	meta := collections.CollectionMeta{
		Name:    "docs",
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatJSON},
	}
	if _, err := s.mgr.CreateCollection(&meta); err != nil {
		_ = s.Close()
		t.Fatalf("CreateCollection: %v", err)
	}
	col, err := s.mgr.OpenCollection("docs")
	if err != nil {
		_ = s.Close()
		t.Fatalf("OpenCollection: %v", err)
	}
	if _, err := col.InsertBatch([][]byte{[]byte("d1")}, [][]byte{[]byte(`{"title":"hello","body":"world"}`)}); err != nil {
		_ = s.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if err := s.Checkpoint(); err != nil {
		_ = s.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	if err := s.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	reopened, err := openScoreboardDB(dir, "")
	if err != nil {
		t.Fatalf("reopen openScoreboardDB: %v", err)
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
	if doc, err := col2.Get([]byte("d1")); err != nil || len(doc) == 0 {
		t.Fatalf("reopen Get(d1): doc=%q err=%v", doc, err)
	}
}
