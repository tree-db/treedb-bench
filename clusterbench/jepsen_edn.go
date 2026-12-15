package clusterbench

import (
	"bufio"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

type ednEvent struct {
	timeNS   int64
	tieRank  int
	seq      int
	evType   string // ":invoke", ":ok", ":fail", ":info"
	process  string // integer string or ":nemesis"
	f        string // ":write", ":read", ":delete", ":cas", or ":<nemesis-action>"
	valueEDN string // e.g. `["k1" "v1"]` or `:start`
}

// WriteJepsenEDN exports client operations and nemesis lifecycle events as a
// conformant jepsen-io/jepsen EDN history (one map per line with strictly
// monotonic :index) suitable for offline analysis with Knossos or Elle.
//
// Process-ID retirement invariant (required by Jepsen/Knossos):
// Whenever a client process emits :info (OutcomeAmbiguous), that :process ID is
// permanently retired and a fresh :process integer is allocated for subsequent
// operations from that ClientID.
func WriteJepsenEDN(w io.Writer, ops []OpRecord, nemesis []NemesisEvent) error {
	events := buildEDNEvents(ops, nemesis)
	bw := bufio.NewWriterSize(w, 64*1024)
	for idx, ev := range events {
		if _, err := fmt.Fprintf(bw, "{:index %d, :time %d, :type %s, :process %s, :f %s, :value %s}\n",
			idx, ev.timeNS, ev.evType, ev.process, ev.f, ev.valueEDN); err != nil {
			return err
		}
	}
	return bw.Flush()
}

// WriteJepsenEDNFile writes a Jepsen EDN history file to path, creating parent
// directories as needed.
func WriteJepsenEDNFile(path string, ops []OpRecord, nemesis []NemesisEvent) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	f, err := os.Create(path)
	if err != nil {
		return err
	}
	writeErr := WriteJepsenEDN(f, ops, nemesis)
	closeErr := f.Close()
	if writeErr != nil {
		return writeErr
	}
	return closeErr
}

// FormatJepsenEDN returns the Jepsen EDN history as a string.
func FormatJepsenEDN(ops []OpRecord, nemesis []NemesisEvent) string {
	var sb strings.Builder
	_ = WriteJepsenEDN(&sb, ops, nemesis)
	return sb.String()
}

func buildEDNEvents(ops []OpRecord, nemesis []NemesisEvent) []ednEvent {
	multiPartition := false
	var firstPart uint64
	maxClientID := -1
	for i, op := range ops {
		if op.ClientID > maxClientID {
			maxClientID = op.ClientID
		}
		if i == 0 {
			firstPart = op.Partition
			continue
		}
		if op.Partition != firstPart {
			multiPartition = true
		}
	}

	// Sort a copy of ops chronologically per client so process-ID retirement on
	// :info runs strictly in invocation order.
	sortedOps := make([]OpRecord, len(ops))
	copy(sortedOps, ops)
	sort.SliceStable(sortedOps, func(i, j int) bool {
		if sortedOps[i].StartNS != sortedOps[j].StartNS {
			return sortedOps[i].StartNS < sortedOps[j].StartNS
		}
		return sortedOps[i].EndNS < sortedOps[j].EndNS
	})

	activeProc := make(map[int]int)
	nextProcID := maxClientID + 1
	if nextProcID < 0 {
		nextProcID = 0
	}

	type procTimeKey struct {
		proc   string
		timeNS int64
	}
	priorCompletes := make(map[procTimeKey]int)

	events := make([]ednEvent, 0, len(sortedOps)*2+len(nemesis))
	seq := 0
	for _, op := range sortedOps {
		procID, ok := activeProc[op.ClientID]
		if !ok {
			procID = op.ClientID
			if procID < 0 {
				procID = nextProcID
				nextProcID++
			}
			activeProc[op.ClientID] = procID
		}

		keyStr := op.Key
		if multiPartition {
			keyStr = fmt.Sprintf("p%d/%s", op.Partition, op.Key)
		}
		proc := fmt.Sprintf("%d", procID)
		fName := ednOpFunction(op.Kind)

		invokeRank := 2 * priorCompletes[procTimeKey{proc: proc, timeNS: op.StartNS}]
		events = append(events, ednEvent{
			timeNS:   op.StartNS,
			tieRank:  invokeRank,
			seq:      seq,
			evType:   ":invoke",
			process:  proc,
			f:        fName,
			valueEDN: ednInvokeValue(op, keyStr),
		})
		seq++

		endNS := op.EndNS
		if endNS < op.StartNS {
			endNS = op.StartNS
		}
		endKey := procTimeKey{proc: proc, timeNS: endNS}
		completeCount := priorCompletes[endKey]
		completeRank := 2*completeCount + 1
		priorCompletes[endKey] = completeCount + 1

		evType := ednOutcomeType(op)
		events = append(events, ednEvent{
			timeNS:   endNS,
			tieRank:  completeRank,
			seq:      seq,
			evType:   evType,
			process:  proc,
			f:        fName,
			valueEDN: ednCompleteValue(op, keyStr),
		})
		seq++

		// Retire this process ID permanently upon :info (Jepsen/Knossos contract).
		if evType == ":info" {
			activeProc[op.ClientID] = nextProcID
			nextProcID++
		}
	}

	for _, nev := range nemesis {
		val := ednKeyword(nev.Phase)
		if nev.Detail != "" {
			val = fmt.Sprintf("[%s %s]", ednKeyword(nev.Phase), ednString(nev.Detail))
		}
		events = append(events, ednEvent{
			timeNS:   nev.TimeNS,
			tieRank:  0,
			seq:      seq,
			evType:   ":info",
			process:  ":nemesis",
			f:        ednKeyword(nev.Action),
			valueEDN: val,
		})
		seq++
	}

	// Sort strictly by (timeNS, tieRank, seq):
	//  - Cross-client timestamp ties place another client's :invoke (rank 0)
	//    BEFORE a completing client's :ok/:fail/:info (rank 1), preserving
	//    true concurrency overlap at boundary timestamps (e.g. [10,20] vs [20,30]).
	//  - Same-process sequential ties increment priorCompletes so complete(A)
	//    (rank 2c+1) ALWAYS precedes invoke(B) (rank 2(c+1)) AND invoke(Z)
	//    (rank 2c) precedes complete(Z) (rank 2c+1) for zero-duration ops!
	sort.Slice(events, func(i, j int) bool {
		if events[i].timeNS != events[j].timeNS {
			return events[i].timeNS < events[j].timeNS
		}
		if events[i].tieRank != events[j].tieRank {
			return events[i].tieRank < events[j].tieRank
		}
		return events[i].seq < events[j].seq
	})

	return events
}

func ednOpFunction(kind OpKind) string {
	switch kind {
	case OpPut:
		return ":write"
	case OpGet:
		return ":read"
	case OpDelete:
		return ":delete"
	case OpCAS:
		return ":cas"
	default:
		return ":unknown"
	}
}

func ednOutcomeType(op OpRecord) string {
	switch op.Outcome {
	case OutcomeOK:
		if op.Kind == OpCAS && !op.CASOK {
			return ":fail"
		}
		return ":ok"
	case OutcomeErr:
		return ":fail"
	case OutcomeAmbiguous:
		return ":info"
	default:
		return ":info"
	}
}

func ednInvokeValue(op OpRecord, key string) string {
	switch op.Kind {
	case OpPut:
		return fmt.Sprintf("[%s %s]", ednString(key), ednString(op.InVal))
	case OpCAS:
		exp := "nil"
		if op.ExpectedFound {
			exp = ednString(op.ExpectedVal)
		}
		return fmt.Sprintf("[%s [%s %s]]", ednString(key), exp, ednString(op.InVal))
	case OpGet, OpDelete:
		return fmt.Sprintf("[%s nil]", ednString(key))
	default:
		return "nil"
	}
}

func ednCompleteValue(op OpRecord, key string) string {
	switch op.Kind {
	case OpPut:
		return fmt.Sprintf("[%s %s]", ednString(key), ednString(op.InVal))
	case OpCAS:
		return ednInvokeValue(op, key)
	case OpGet:
		if op.Outcome == OutcomeOK && op.OutFound {
			return fmt.Sprintf("[%s %s]", ednString(key), ednString(op.OutVal))
		}
		return fmt.Sprintf("[%s nil]", ednString(key))
	case OpDelete:
		return fmt.Sprintf("[%s nil]", ednString(key))
	default:
		return "nil"
	}
}

// ednString encodes s as a valid EDN double-quoted string literal.
func ednString(s string) string {
	var b strings.Builder
	b.Grow(len(s) + 2)
	b.WriteByte('"')
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch c {
		case '\\':
			b.WriteString(`\\`)
		case '"':
			b.WriteString(`\"`)
		case '\n':
			b.WriteString(`\n`)
		case '\r':
			b.WriteString(`\r`)
		case '\t':
			b.WriteString(`\t`)
		default:
			if c < 0x20 || c == 0x7f {
				fmt.Fprintf(&b, `\u%04x`, c)
			} else {
				b.WriteByte(c)
			}
		}
	}
	b.WriteByte('"')
	return b.String()
}

// ednKeyword sanitizes s into a valid EDN keyword (e.g. ":partition-one").
func ednKeyword(s string) string {
	s = strings.TrimSpace(s)
	s = strings.TrimPrefix(s, ":")
	if s == "" {
		return ":unknown"
	}
	var b strings.Builder
	b.Grow(len(s) + 1)
	b.WriteByte(':')
	for i := 0; i < len(s); i++ {
		c := s[i]
		isValid := (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
			(c >= '0' && c <= '9') || c == '-' || c == '_' || c == '.' || c == '/'
		if isValid {
			b.WriteByte(c)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}
