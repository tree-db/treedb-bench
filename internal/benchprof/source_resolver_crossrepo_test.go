package benchprof

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveTreeDBSourceRoot_EnvAndSibling(t *testing.T) {
	base := t.TempDir()
	benchDir := filepath.Join(base, "treedb-bench")
	treedbDir := filepath.Join(base, "treedb")
	if err := os.MkdirAll(benchDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(treedbDir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(treedbDir, "go.mod"), []byte("module treedb.dev\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TREEDB_SRC", "")
	if got := resolveTreeDBSourceRoot(benchDir); got != treedbDir {
		t.Fatalf("sibling resolve=%q want %q", got, treedbDir)
	}
	envDir := filepath.Join(base, "custom-treedb")
	if err := os.MkdirAll(envDir, 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("TREEDB_SRC", envDir)
	if got := resolveTreeDBSourceRoot(benchDir); got != envDir {
		t.Fatalf("env resolve=%q want %q", got, envDir)
	}
}
