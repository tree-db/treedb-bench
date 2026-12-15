package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestCLI_SmokeAllDriversB6EDNAndJSONOutput(t *testing.T) {
	tmp := t.TempDir()
	outJSON := filepath.Join(tmp, "report.json")
	outMD := filepath.Join(tmp, "report.md")
	ednDir := filepath.Join(tmp, "edn")
	vizDir := filepath.Join(tmp, "viz")

	code := run([]string{
		"-drivers=all",
		"-cells=B6",
		"-scale=smoke",
		"-fsync=false",
		"-out-json=" + outJSON,
		"-out-md=" + outMD,
		"-jepsen-edn=" + ednDir + "/",
		"-jepsen-viz=" + vizDir + "/",
		"-jepsen-seed=7",
	})
	if code != 0 {
		t.Fatalf("expected exit code 0, got %d", code)
	}

	for _, p := range []string{
		outJSON,
		outMD,
		filepath.Join(ednDir, "etcd-multiraft.b6.edn"),
		filepath.Join(ednDir, "safekeeper.b6.edn"),
		filepath.Join(ednDir, "s3cas.b6.edn"),
		filepath.Join(vizDir, "etcd-multiraft.b6.html"),
		filepath.Join(vizDir, "safekeeper.b6.html"),
		filepath.Join(vizDir, "s3cas.b6.html"),
	} {
		info, err := os.Stat(p)
		if err != nil || info.Size() == 0 {
			t.Fatalf("expected non-empty artifact %q, err=%v", p, err)
		}
	}
}
