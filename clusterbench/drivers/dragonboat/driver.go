// Package dragonboat registers the "dragonboat" driver slot in clusterbench and
// reports its verified upstream build incompatibility against treedb-bench's
// pinned github.com/cockroachdb/pebble v1.1.5 dependency on Go 1.26.0.
//
// See docs/clusterbench.md for the exact compiler errors from both
// github.com/lni/dragonboat/v4@v4.0.0-20250723143628-076c7f6497dc (latest
// master) and github.com/lni/dragonboat/v3@v3.3.8, and for instructions on
// running Dragonboat in an isolated Go submodule without downgrading pebble.
package dragonboat

import (
	"context"
	"fmt"
	"time"

	"github.com/tree-db/treedb-bench/clusterbench"
)

const (
	DriverName = "dragonboat"

	// BlockerReason records the empirically verified Go 1.26 / pebble v1.1.5
	// compiler failure in upstream dragonboat v4 (master) and v3 (v3.3.8).
	BlockerReason = "upstream github.com/lni/dragonboat/v4@v4.0.0-20250723143628-076c7f6497dc (and v3@v3.3.8) fails to compile against treedb-bench's required github.com/cockroachdb/pebble v1.1.5 on Go 1.26.0: internal/vfs.PebbleFS does not implement pebble/vfs.FS (missing OpenReadWrite) and github.com/lni/vfs.File does not implement pebble/vfs.File (missing Fd); see docs/clusterbench.md"
)

func init() {
	clusterbench.RegisterDriver(DriverName, func() clusterbench.ClusterDriver {
		return New()
	})
}

// Driver is an honest unavailable-status stub for Dragonboat in the main
// treedb-bench module so pebble v1.1.5 is never downgraded and default builds
// and tests remain green.
type Driver struct{}

// New constructs a Dragonboat unavailable driver stub.
func New() *Driver { return &Driver{} }

func (d *Driver) Name() string { return DriverName }

// UnavailableReason explains why this driver cannot be instantiated inside the
// main treedb-bench module.
func (d *Driver) UnavailableReason() string { return BlockerReason }

func (d *Driver) unavailableErr() error {
	return fmt.Errorf("%w: %s", clusterbench.ErrDriverUnavailable, BlockerReason)
}

func (d *Driver) Start(context.Context, clusterbench.ClusterConfig) error {
	return d.unavailableErr()
}

func (d *Driver) Put(context.Context, uint64, []byte, []byte) error {
	return d.unavailableErr()
}

func (d *Driver) Get(context.Context, uint64, []byte, clusterbench.ReadConsistency) ([]byte, bool, error) {
	return nil, false, d.unavailableErr()
}

func (d *Driver) Delete(context.Context, uint64, []byte) error {
	return d.unavailableErr()
}

func (d *Driver) KillNode(context.Context, int) error {
	return d.unavailableErr()
}

func (d *Driver) RestartNode(context.Context, int) error {
	return d.unavailableErr()
}

func (d *Driver) PartitionNode(int) error {
	return d.unavailableErr()
}

func (d *Driver) HealNetwork() error {
	return d.unavailableErr()
}

func (d *Driver) SetLinkDelay(time.Duration, time.Duration) {}

func (d *Driver) TriggerSnapshotAndRejoin(context.Context, uint64, int) (clusterbench.SnapshotRejoinResult, error) {
	return clusterbench.SnapshotRejoinResult{}, d.unavailableErr()
}

func (d *Driver) Telemetry(context.Context) (clusterbench.ClusterTelemetry, error) {
	return clusterbench.ClusterTelemetry{}, d.unavailableErr()
}

func (d *Driver) Close() error { return nil }
