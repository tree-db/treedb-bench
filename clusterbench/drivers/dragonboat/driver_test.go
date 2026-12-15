package dragonboat

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/tree-db/treedb-bench/clusterbench"
)

func TestDragonboat_UnavailableStatusReportedHonesty(t *testing.T) {
	drv, err := clusterbench.NewDriver(DriverName)
	if err != nil {
		t.Fatalf("NewDriver(%q): %v", DriverName, err)
	}
	u, ok := drv.(interface{ UnavailableReason() string })
	if !ok || !strings.Contains(u.UnavailableReason(), "pebble v1.1.5") {
		t.Fatalf("expected UnavailableReason citing pebble v1.1.5 blocker, got %v", ok)
	}
	err = drv.Start(context.Background(), clusterbench.ClusterConfig{})
	if !errors.Is(err, clusterbench.ErrDriverUnavailable) {
		t.Fatalf("expected ErrDriverUnavailable, got %v", err)
	}
}
