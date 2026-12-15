package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"

	"github.com/tree-db/treedb-bench/clusterbench"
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

func TestCLI_SmokeAllDriversB5ReportsNonZeroS3Telemetry(t *testing.T) {
	tmp := t.TempDir()
	outJSON := filepath.Join(tmp, "b5.json")
	code := run([]string{
		"-drivers=all",
		"-cells=B5",
		"-scale=smoke",
		"-fsync=false",
		"-out-json=" + outJSON,
	})
	if code != 0 {
		t.Fatalf("expected B5 smoke exit code 0, got %d", code)
	}
	raw, err := os.ReadFile(outJSON)
	if err != nil {
		t.Fatalf("read %s: %v", outJSON, err)
	}
	var rep clusterbench.SuiteReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		t.Fatalf("unmarshal B5 report: %v", err)
	}
	if !rep.Passed || len(rep.Results) != 3 {
		t.Fatalf("expected 3 passing B5 results, got passed=%v len=%d", rep.Passed, len(rep.Results))
	}
	for _, r := range rep.Results {
		if !r.Passed {
			t.Fatalf("driver %s B5 failed: %s", r.Driver, r.Error)
		}
		tel := r.Telemetry
		if tel.S3PutCount == 0 || tel.S3GetCount == 0 || tel.S3BytesWritten == 0 || tel.S3BytesRead == 0 {
			t.Fatalf("driver %s B5 reported zero S3 telemetry against suite-owned ObjStoreURL: %+v", r.Driver, tel)
		}
		if r.B5 == nil || r.B5.SnapshotBytes <= 0 || r.B5.WireBytes < r.B5.SnapshotBytes {
			t.Fatalf("driver %s B5 WireBytes must include object-store transfer (>= SnapshotBytes): b5=%+v", r.Driver, r.B5)
		}
	}
}
