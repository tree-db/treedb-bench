package main

import (
	"os"
	"path/filepath"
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
		Indexes: []collections.IndexDefinition{{Name: "tenant", Field: "tenant", ValueType: collections.IndexValueString}},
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
	if _, err := col.InsertBatch(
		[][]byte{[]byte("d1"), []byte("d2")},
		[][]byte{
			[]byte(`{"tenant":"t1","title":"alpha search","body":"lexical match"}`),
			[]byte(`{"tenant":"t2","title":"alpha search","body":"other tenant"}`),
		},
	); err != nil {
		_ = s.Close()
		t.Fatalf("InsertBatch: %v", err)
	}
	if _, _, err := col.CreateTextIndex(collections.TextIndexDefinition{
		Name: "lexical", Version: collections.TextIndexVersionV2, StorePositions: true,
		Fields: []collections.TextIndexField{{Field: "title", Weight: 3}, {Field: "body", Weight: 1}},
	}); err != nil {
		_ = s.Close()
		t.Fatalf("CreateTextIndex: %v", err)
	}
	if err := col.Flush(); err != nil {
		_ = s.Close()
		t.Fatalf("Flush: %v", err)
	}
	if err := s.Checkpoint(); err != nil {
		_ = s.Close()
		t.Fatalf("Checkpoint: %v", err)
	}
	searchTenant := func(c *collections.Collection) []string {
		resp, err := c.SearchHybrid(collections.HybridSearchOptions{
			TopK:         10,
			Text:         &collections.HybridTextQuery{IndexName: "lexical", Query: "alpha", CandidateLimit: 10},
			ScalarFilter: &collections.HybridScalarFilter{IndexName: "tenant", Value: "t1"},
			ResultMode:   collections.HybridResultModeScoreOnly,
		})
		if err != nil {
			t.Fatalf("SearchHybrid: %v", err)
		}
		var ids []string
		for _, res := range resp.Results {
			ids = append(ids, string(res.ID))
		}
		return ids
	}
	if got := searchTenant(col); len(got) != 1 || got[0] != "d1" {
		_ = s.Close()
		t.Fatalf("pre-reopen tenant lexical results = %v, want [d1]", got)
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
	if got := searchTenant(col2); len(got) != 1 || got[0] != "d1" {
		t.Fatalf("post-reopen tenant lexical results = %v, want [d1]", got)
	}
}

func TestStorageBytesCountsBothWALLayouts(t *testing.T) {
	dir := t.TempDir()
	for rel, size := range map[string]int{
		"wal/seg1.log":        11,
		"maindb/wal/seg2.log": 23,
		"maindb/index.db":     37,
		"maindb/foo.lock":     5,
	} {
		p := filepath.Join(dir, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatalf("MkdirAll(%s): %v", p, err)
		}
		if err := os.WriteFile(p, make([]byte, size), 0o600); err != nil {
			t.Fatalf("WriteFile(%s): %v", p, err)
		}
	}
	durable, wal, transient := storageBytes(dir)
	if wal != 34 || durable != 37 || transient != 5 {
		t.Fatalf("storageBytes=(durable=%d, wal=%d, transient=%d), want (37, 34, 5)", durable, wal, transient)
	}
}
