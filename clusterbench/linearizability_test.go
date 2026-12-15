package clusterbench

import (
	"os"
	"path/filepath"
	"testing"
)

func TestVerifyLinearizability_SequentialValid(t *testing.T) {
	rec := NewHistoryRecorder(8)
	rec.Record(OpRecord{ClientID: 1, Partition: 1, Key: "k1", Kind: OpGet, OutFound: false, StartNS: 10, EndNS: 20, Outcome: OutcomeOK})
	rec.Record(OpRecord{ClientID: 1, Partition: 1, Key: "k1", Kind: OpPut, InVal: "v1", StartNS: 30, EndNS: 40, Outcome: OutcomeOK})
	rec.Record(OpRecord{ClientID: 2, Partition: 1, Key: "k1", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 50, EndNS: 60, Outcome: OutcomeOK})
	rec.Record(OpRecord{ClientID: 1, Partition: 1, Key: "k1", Kind: OpDelete, StartNS: 70, EndNS: 80, Outcome: OutcomeOK})
	rec.Record(OpRecord{ClientID: 2, Partition: 1, Key: "k1", Kind: OpGet, OutFound: false, StartNS: 90, EndNS: 100, Outcome: OutcomeOK})

	res := VerifyLinearizability(rec.Snapshot())
	if !res.Passed || res.PorcupineStatus != "ok" {
		t.Fatalf("expected valid sequential history to pass, got: %+v", res)
	}
	if res.CommittedWrites != 2 || res.CommittedWritesLost != 0 {
		t.Fatalf("unexpected write counts: %+v", res)
	}
}

func TestVerifyLinearizability_ConcurrentOverlappingValid(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 50, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 20, EndNS: 60, Outcome: OutcomeOK},
		{ClientID: 3, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 25, EndNS: 35, Outcome: OutcomeOK},
		{ClientID: 4, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 40, EndNS: 55, Outcome: OutcomeOK},
		{ClientID: 5, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 70, EndNS: 80, Outcome: OutcomeOK},
	}
	res := VerifyLinearizability(ops)
	if !res.Passed || res.PorcupineStatus != "ok" {
		t.Fatalf("expected concurrent history (v2 -> v1) to pass, got: %+v", res)
	}
}

func TestVerifyLinearizability_StaleReadFailsAndDumpsViz(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	vizDir := t.TempDir()
	res := VerifyLinearizabilityWithOptions(ops, VerifyOptions{
		AutoDumpVizDir: vizDir,
		Label:          "stale-read-test",
	})
	if res.Passed || res.PorcupineStatus != "illegal" {
		t.Fatalf("expected stale read to fail Porcupine linearizability, got: %+v", res)
	}
	if res.CommittedWritesLost == 0 {
		t.Fatalf("expected CommittedWritesLost > 0, got %+v", res)
	}
	if res.VizPath == "" {
		t.Fatalf("expected auto-dumped Porcupine visualization path on Illegal result")
	}
	if info, err := os.Stat(res.VizPath); err != nil || info.Size() == 0 {
		t.Fatalf("expected non-empty Porcupine HTML file at %q, err=%v", res.VizPath, err)
	}
}

func TestVerifyLinearizability_RollbackAfterConcurrentReadFails(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 25, EndNS: 100, Outcome: OutcomeOK},
		{ClientID: 3, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
		{ClientID: 4, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	res := VerifyLinearizabilityWithOptions(ops, VerifyOptions{AutoDumpVizDir: t.TempDir()})
	if res.Passed || res.PorcupineStatus != "illegal" {
		t.Fatalf("expected rollback from v2 back to v1 to fail linearizability, got: %+v", res)
	}
}

func TestVerifyLinearizability_LostCommittedWriteFails(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 1, Partition: 2, Key: "lost", Kind: OpPut, InVal: "important", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 2, Key: "lost", Kind: OpGet, OutFound: false, StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	res := VerifyLinearizabilityWithOptions(ops, VerifyOptions{AutoDumpVizDir: t.TempDir()})
	if res.Passed || res.PorcupineStatus != "illegal" {
		t.Fatalf("expected lost committed write to fail, got %+v", res)
	}
	if res.CommittedWritesLost != 1 {
		t.Fatalf("expected CommittedWritesLost=1, got %d", res.CommittedWritesLost)
	}
}

func TestVerifyLinearizability_AmbiguousWrite(t *testing.T) {
	// Case A: Ambiguous (:info) write actually committed.
	opsCommitted := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeAmbiguous},
		{ClientID: 3, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	if res := VerifyLinearizability(opsCommitted); !res.Passed {
		t.Fatalf("expected committed ambiguous write to pass, got %+v", res)
	}

	// Case B: Ambiguous (:info) write did NOT commit.
	opsDropped := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeAmbiguous},
		{ClientID: 3, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	if res := VerifyLinearizability(opsDropped); !res.Passed {
		t.Fatalf("expected uncommitted ambiguous write to pass, got %+v", res)
	}

	// Case C: Ambiguous (:info) write observed once, then rolled back -> MUST FAIL.
	opsRollback := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeAmbiguous},
		{ClientID: 3, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
		{ClientID: 4, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 70, EndNS: 80, Outcome: OutcomeOK},
	}
	if res := VerifyLinearizabilityWithOptions(opsRollback, VerifyOptions{AutoDumpVizDir: t.TempDir()}); res.Passed {
		t.Fatalf("expected ambiguous write rollback to fail linearizability")
	}
}

func TestVerifyLinearizability_DefinitiveErrIgnoredAndExplicitVizPath(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpPut, InVal: "fenced", StartNS: 30, EndNS: 40, Outcome: OutcomeErr},
		{ClientID: 3, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "fenced", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	vizFile := filepath.Join(t.TempDir(), "custom.html")
	res := VerifyLinearizabilityWithOptions(ops, VerifyOptions{VizPath: vizFile})
	if res.Passed {
		t.Fatalf("expected observing a definitively-failed write to fail linearizability")
	}
	if res.VizPath != vizFile {
		t.Fatalf("expected VizPath=%q, got %q", vizFile, res.VizPath)
	}
	if info, err := os.Stat(vizFile); err != nil || info.Size() == 0 {
		t.Fatalf("expected explicit Porcupine HTML file at %q, err=%v", vizFile, err)
	}
}

func TestVerifyLinearizability_CASAndInfoCAS(t *testing.T) {
	// Valid CAS sequence including an indeterminate (:info) CAS that succeeded.
	validOps := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: false, InVal: "v1", CASOK: true, OutFound: true, OutVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "wrong", InVal: "v9", CASOK: false, OutFound: true, OutVal: "v1", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
		{ClientID: 3, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "v1", InVal: "v2", StartNS: 50, EndNS: 60, Outcome: OutcomeAmbiguous},
		{ClientID: 4, Partition: 1, Key: "c", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 70, EndNS: 80, Outcome: OutcomeOK},
	}
	if res := VerifyLinearizability(validOps); !res.Passed {
		t.Fatalf("expected valid CAS + :info CAS history to pass, got %+v", res)
	}

	// Illegal CAS: precondition never held, yet read observes new value -> Illegal!
	illegalOps := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "c", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "never", InVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeAmbiguous},
		{ClientID: 3, Partition: 1, Key: "c", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
	}
	if res := VerifyLinearizabilityWithOptions(illegalOps, VerifyOptions{AutoDumpVizDir: t.TempDir()}); res.Passed {
		t.Fatalf("expected impossible :info CAS transition to fail Porcupine linearizability")
	}
}

func TestVerifyLinearizability_CASMismatchWrongActualValueFails(t *testing.T) {
	// Buggy driver returns swapped=false with wrong ActualValue ("bogus" instead of "v1").
	wrongValOps := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "c", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "wrong", InVal: "v2", CASOK: false, OutFound: true, OutVal: "bogus", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
	}
	res := VerifyLinearizabilityWithOptions(wrongValOps, VerifyOptions{AutoDumpVizDir: t.TempDir()})
	if res.Passed || res.PorcupineStatus != "illegal" {
		t.Fatalf("expected Porcupine Illegal when failed CAS returns wrong ActualValue, got %+v", res)
	}

	// Buggy driver returns swapped=false with wrong ActualFound (false when key exists with "v1").
	wrongFoundOps := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "c", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "wrong", InVal: "v2", CASOK: false, OutFound: false, OutVal: "", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
	}
	res2 := VerifyLinearizabilityWithOptions(wrongFoundOps, VerifyOptions{AutoDumpVizDir: t.TempDir()})
	if res2.Passed || res2.PorcupineStatus != "illegal" {
		t.Fatalf("expected Porcupine Illegal when failed CAS returns wrong ActualFound, got %+v", res2)
	}
}

func TestVerifyLinearizability_CASSuccessWrongReturnValuesFail(t *testing.T) {
	// Buggy driver returns swapped=true with OutFound=false.
	wrongFoundOps := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "c", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "v1", InVal: "v2", CASOK: true, OutFound: false, OutVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
	}
	res := VerifyLinearizabilityWithOptions(wrongFoundOps, VerifyOptions{AutoDumpVizDir: t.TempDir()})
	if res.Passed || res.PorcupineStatus != "illegal" {
		t.Fatalf("expected Porcupine Illegal when successful CAS returns OutFound=false, got %+v", res)
	}

	// Buggy driver returns swapped=true with wrong ActualValue ("stale" instead of "v2").
	wrongValOps := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "c", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "c", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "v1", InVal: "v2", CASOK: true, OutFound: true, OutVal: "stale", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
	}
	res2 := VerifyLinearizabilityWithOptions(wrongValOps, VerifyOptions{AutoDumpVizDir: t.TempDir()})
	if res2.Passed || res2.PorcupineStatus != "illegal" {
		t.Fatalf("expected Porcupine Illegal when successful CAS returns wrong OutVal, got %+v", res2)
	}
}

func TestVerifyLinearizability_ReportsExplicitVizWriteError(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 2, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 30, EndNS: 40, Outcome: OutcomeOK},
	}
	blockerFile := filepath.Join(t.TempDir(), "not-a-dir")
	if err := os.WriteFile(blockerFile, []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	badViz := filepath.Join(blockerFile, "viz.html")

	res := VerifyLinearizabilityWithOptions(ops, VerifyOptions{VizPath: badViz})
	// Linearizability verdict itself stays separate from viz export failure.
	if !res.Passed || res.PorcupineStatus != "ok" {
		t.Fatalf("expected linearizability verdict to remain ok, got %+v", res)
	}
	if res.VizPath != "" {
		t.Fatalf("expected empty VizPath on write failure, got %q", res.VizPath)
	}
	if res.VizError == "" {
		t.Fatal("expected non-empty VizError when explicit VizPath cannot be written")
	}
}
