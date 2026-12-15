package shared

import (
	"strings"
	"testing"

	"github.com/tree-db/treedb-bench/clusterbench"
)

func TestValidateTxnAppendOps_RejectsInvalidUTF8Keys(t *testing.T) {
	if err := ValidateTxnAppendOps([]clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "valid-key-utf8-✓", Value: 1},
		{Kind: clusterbench.TxnOpRead, Key: "valid-key-utf8-✓"},
	}); err != nil {
		t.Fatalf("expected valid UTF-8 keys to pass, got: %v", err)
	}

	if err := ValidateTxnAppendOps([]clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpAppend, Key: "\xff", Value: 1},
	}); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("expected invalid UTF-8 append key to be rejected, got: %v", err)
	}

	if err := ValidateTxnAppendOps([]clusterbench.TxnAppendOp{
		{Kind: clusterbench.TxnOpRead, Key: "prefix-\xff-suffix"},
	}); err == nil || !strings.Contains(err.Error(), "UTF-8") {
		t.Fatalf("expected invalid UTF-8 read key to be rejected, got: %v", err)
	}
}
