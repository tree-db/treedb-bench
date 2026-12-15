package clusterbench

import (
	"fmt"
	"strings"
	"testing"
)

func TestJepsenEDN_FormattingEscapingAndOrdering(t *testing.T) {
	rec := NewHistoryRecorder(8)
	rec.Record(OpRecord{
		ClientID:  0,
		Partition: 1,
		Key:       `k1`,
		Kind:      OpPut,
		InVal:     "v1\n\"quoted\"\\slash",
		StartNS:   1000,
		EndNS:     2000,
		Outcome:   OutcomeOK,
	})
	rec.RecordNemesis(NemesisEvent{
		TimeNS: 2500,
		Action: "partition-majorities-ring",
		Phase:  "start",
	})
	rec.Record(OpRecord{
		ClientID:  1,
		Partition: 1,
		Key:       "k1",
		Kind:      OpGet,
		OutFound:  true,
		OutVal:    "v1\n\"quoted\"\\slash",
		StartNS:   3000,
		EndNS:     4000,
		Outcome:   OutcomeOK,
	})
	rec.Record(OpRecord{
		ClientID:  2,
		Partition: 1,
		Key:       "k1",
		Kind:      OpPut,
		InVal:     "v2",
		StartNS:   4100,
		EndNS:     4500,
		Outcome:   OutcomeErr,
	})
	rec.Record(OpRecord{
		ClientID:  3,
		Partition: 1,
		Key:       "k1",
		Kind:      OpDelete,
		StartNS:   4600,
		EndNS:     5000,
		Outcome:   OutcomeAmbiguous,
	})
	rec.RecordNemesis(NemesisEvent{
		TimeNS: 5500,
		Action: "partition-majorities-ring",
		Phase:  "stop",
		Detail: "healed 3 nodes",
	})

	edn := FormatJepsenEDN(rec.Snapshot(), rec.SnapshotNemesis())
	lines := strings.Split(strings.TrimSpace(edn), "\n")
	// 4 ops * 2 events + 2 nemesis events = 10 lines
	if len(lines) != 10 {
		t.Fatalf("expected 10 EDN lines, got %d:\n%s", len(lines), edn)
	}

	// Verify monotonic :index 0..9 and well-formed map delimiters.
	for i, line := range lines {
		wantPrefix := fmt.Sprintf("{:index %d, :time ", i)
		if !strings.HasPrefix(line, wantPrefix) {
			t.Fatalf("line %d missing prefix %q: %s", i, wantPrefix, line)
		}
		if !strings.HasSuffix(line, "}") {
			t.Fatalf("line %d missing closing brace: %s", i, line)
		}
	}

	// Verify escaping of quotes, newlines, and backslashes.
	if !strings.Contains(lines[0], `:type :invoke, :process 0, :f :write, :value ["k1" "v1\n\"quoted\"\\slash"]`) {
		t.Fatalf("unexpected invoke write line: %s", lines[0])
	}
	if !strings.Contains(lines[1], `:type :ok, :process 0, :f :write, :value ["k1" "v1\n\"quoted\"\\slash"]`) {
		t.Fatalf("unexpected ok write line: %s", lines[1])
	}
	// Verify nemesis start event.
	if !strings.Contains(lines[2], `:type :info, :process :nemesis, :f :partition-majorities-ring, :value :start`) {
		t.Fatalf("unexpected nemesis start line: %s", lines[2])
	}
	// Verify :fail and :info outcomes.
	if !strings.Contains(lines[6], `:type :fail, :process 2, :f :write`) {
		t.Fatalf("expected :fail write at line 6: %s", lines[6])
	}
	if !strings.Contains(lines[8], `:type :info, :process 3, :f :delete, :value ["k1" nil]`) {
		t.Fatalf("expected :info delete at line 8: %s", lines[8])
	}
	// Verify nemesis stop event with detail.
	if !strings.Contains(lines[9], `:type :info, :process :nemesis, :f :partition-majorities-ring, :value [:stop "healed 3 nodes"]`) {
		t.Fatalf("unexpected nemesis stop line: %s", lines[9])
	}
}

func TestJepsenEDN_MultiPartitionNamespacing(t *testing.T) {
	ops := []OpRecord{
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "a", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 1, Partition: 2, Key: "k", Kind: OpPut, InVal: "b", StartNS: 15, EndNS: 25, Outcome: OutcomeOK},
	}
	edn := FormatJepsenEDN(ops, nil)
	if !strings.Contains(edn, `["p1/k" "a"]`) || !strings.Contains(edn, `["p2/k" "b"]`) {
		t.Fatalf("expected multi-partition keys to be namespaced to avoid Knossos/Elle collision:\n%s", edn)
	}
}

func TestJepsenEDN_RetiresProcessIDOnInfo(t *testing.T) {
	// Same logical ClientID (0) emits an :info write and then continues issuing
	// subsequent ops. Knossos requires that :process 0 is retired immediately
	// upon :info and subsequent ops allocate fresh process IDs.
	ops := []OpRecord{
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 30, EndNS: 40, Outcome: OutcomeAmbiguous},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v2", StartNS: 50, EndNS: 60, Outcome: OutcomeOK},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpCAS, ExpectedFound: true, ExpectedVal: "v2", InVal: "v3", StartNS: 70, EndNS: 80, Outcome: OutcomeAmbiguous},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v3", StartNS: 90, EndNS: 100, Outcome: OutcomeOK},
	}
	edn := FormatJepsenEDN(ops, nil)
	lines := strings.Split(strings.TrimSpace(edn), "\n")
	if len(lines) != 10 {
		t.Fatalf("expected 10 EDN lines, got %d:\n%s", len(lines), edn)
	}

	retired := make(map[string]bool)
	for i, line := range lines {
		// Extract ":process <tok>,"
		pIdx := strings.Index(line, ":process ")
		if pIdx < 0 {
			t.Fatalf("line %d missing :process: %s", i, line)
		}
		rest := line[pIdx+len(":process "):]
		comma := strings.IndexByte(rest, ',')
		proc := rest[:comma]
		if retired[proc] {
			t.Fatalf("Knossos violation: retired process %s was reused at line %d:\n%s", proc, i, edn)
		}
		if strings.Contains(line, ":type :info,") && proc != ":nemesis" {
			retired[proc] = true
		}
	}
	if len(retired) != 2 {
		t.Fatalf("expected 2 retired process IDs, got %d (%v)\n%s", len(retired), retired, edn)
	}
}

func TestJepsenEDN_PreservesSameProcessOrderOnTimestampTie(t *testing.T) {
	// Adjacent sequential operations on process 0 sharing exact boundary
	// timestamps (A.EndNS == B.StartNS == 200) plus a zero-duration op C
	// ([200, 200]) and subsequent op D ([200, 300]).
	ops := []OpRecord{
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 100, EndNS: 200, Outcome: OutcomeOK},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpGet, OutFound: true, OutVal: "v1", StartNS: 200, EndNS: 200, Outcome: OutcomeOK},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 200, EndNS: 300, Outcome: OutcomeOK},
	}
	edn := FormatJepsenEDN(ops, nil)
	lines := strings.Split(strings.TrimSpace(edn), "\n")
	if len(lines) != 6 {
		t.Fatalf("expected 6 EDN lines, got %d:\n%s", len(lines), edn)
	}
	// Verify strict invoke/complete alternation on process 0!
	wantPatterns := []string{
		`:type :invoke, :process 0, :f :write, :value ["k" "v1"]`,
		`:type :ok, :process 0, :f :write, :value ["k" "v1"]`,
		`:type :invoke, :process 0, :f :read, :value ["k" nil]`,
		`:type :ok, :process 0, :f :read, :value ["k" "v1"]`,
		`:type :invoke, :process 0, :f :write, :value ["k" "v2"]`,
		`:type :ok, :process 0, :f :write, :value ["k" "v2"]`,
	}
	for i, want := range wantPatterns {
		if !strings.Contains(lines[i], want) {
			t.Fatalf("line %d mismatch:\n got: %s\nwant substring: %s\nfull EDN:\n%s", i, lines[i], want, edn)
		}
	}
}

func TestJepsenEDN_PreservesCrossClientOverlapOnTimestampTie(t *testing.T) {
	// Client 0 writes [10, 20] and Client 1 reads [20, 30]. At timestamp 20,
	// Client 1's :invoke MUST precede Client 0's :ok so Knossos/Elle preserves
	// their boundary concurrency (matching Porcupine's inclusive interval check),
	// while Client 0's own next op [20, 40] MUST follow Client 0's :ok!
	ops := []OpRecord{
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "v1", StartNS: 10, EndNS: 20, Outcome: OutcomeOK},
		{ClientID: 1, Partition: 1, Key: "k", Kind: OpGet, OutFound: false, StartNS: 20, EndNS: 30, Outcome: OutcomeOK},
		{ClientID: 0, Partition: 1, Key: "k", Kind: OpPut, InVal: "v2", StartNS: 20, EndNS: 40, Outcome: OutcomeOK},
	}
	edn := FormatJepsenEDN(ops, nil)
	lines := strings.Split(strings.TrimSpace(edn), "\n")
	if len(lines) != 6 {
		t.Fatalf("expected 6 EDN lines, got %d:\n%s", len(lines), edn)
	}
	wantPatterns := []string{
		`:time 10, :type :invoke, :process 0, :f :write, :value ["k" "v1"]`,
		`:time 20, :type :invoke, :process 1, :f :read, :value ["k" nil]`,
		`:time 20, :type :ok, :process 0, :f :write, :value ["k" "v1"]`,
		`:time 20, :type :invoke, :process 0, :f :write, :value ["k" "v2"]`,
		`:time 30, :type :ok, :process 1, :f :read, :value ["k" nil]`,
		`:time 40, :type :ok, :process 0, :f :write, :value ["k" "v2"]`,
	}
	for i, want := range wantPatterns {
		if !strings.Contains(lines[i], want) {
			t.Fatalf("line %d mismatch:\n got: %s\nwant substring: %s\nfull EDN:\n%s", i, lines[i], want, edn)
		}
	}
}
