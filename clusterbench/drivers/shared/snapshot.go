package shared

import (
	"context"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"time"

	treedb "treedb.dev"
	"treedb.dev/objstore"
)

// PartitionSnapshotMeta describes an immutable treedb.dev/objstore snapshot
// published to S3Sim / HTTP object storage.
type PartitionSnapshotMeta struct {
	Partition     uint64 `json:"partition"`
	Prefix        string `json:"prefix"`
	SnapshotID    string `json:"snapshot_id"`
	AppliedIndex  uint64 `json:"applied_index"`
	SnapshotBytes int64  `json:"snapshot_bytes"`
	KeyCount      int    `json:"key_count"`
}

func newObjStoreHTTPClient() *http.Client {
	return &http.Client{
		Transport: &http.Transport{
			MaxIdleConns:        64,
			MaxIdleConnsPerHost: 64,
			IdleConnTimeout:     30 * time.Second,
		},
	}
}

// PublishPartitionSnapshot exports partition's key range from srcDB into a
// clean temporary TreeDB and publishes an immutable SnapshotManifest + segments
// to objStoreURL using treedb.dev/objstore.PublishSnapshot.
func PublishPartitionSnapshot(
	ctx context.Context,
	srcDB *treedb.DB,
	partition uint64,
	appliedIndex uint64,
	objStoreURL string,
	prefix string,
	snapID string,
	workRoot string,
) (PartitionSnapshotMeta, error) {
	return PublishPartitionSnapshotWithClient(ctx, srcDB, partition, appliedIndex, objStoreURL, prefix, snapID, workRoot, nil)
}

// PublishPartitionSnapshotWithClient behaves like PublishPartitionSnapshot but
// uses httpClient (when non-nil) for objstore HTTP requests so callers can
// collect exact client-side S3 API and payload byte telemetry.
func PublishPartitionSnapshotWithClient(
	ctx context.Context,
	srcDB *treedb.DB,
	partition uint64,
	appliedIndex uint64,
	objStoreURL string,
	prefix string,
	snapID string,
	workRoot string,
	httpClient *http.Client,
) (PartitionSnapshotMeta, error) {
	if objStoreURL == "" {
		return PartitionSnapshotMeta{}, fmt.Errorf("shared snapshot: empty objStoreURL")
	}
	if snapID == "" {
		snapID = fmt.Sprintf("p%d-idx%d-%d", partition, appliedIndex, time.Now().UnixNano())
	}

	tmpDir, err := os.MkdirTemp(workRoot, fmt.Sprintf("snap-pub-p%d-*", partition))
	if err != nil {
		return PartitionSnapshotMeta{}, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	partDB, err := OpenTreeDB(tmpDir, false)
	if err != nil {
		return PartitionSnapshotMeta{}, fmt.Errorf("shared snapshot: open staging treedb: %w", err)
	}

	start, end := PartitionRange(partition)
	it, err := srcDB.Iterator(start, end)
	if err != nil {
		_ = partDB.Close()
		return PartitionSnapshotMeta{}, fmt.Errorf("shared snapshot: iterate partition %d: %w", partition, err)
	}

	keyCount := 0
	b := partDB.NewBatch()
	for it.Valid() {
		k := it.KeyCopy(nil)
		v := it.ValueCopy(nil)
		if err := b.Set(k, v); err != nil {
			_ = b.Close()
			_ = it.Close()
			_ = partDB.Close()
			return PartitionSnapshotMeta{}, err
		}
		keyCount++
		if keyCount%512 == 0 {
			if err := b.Write(); err != nil {
				_ = b.Close()
				_ = it.Close()
				_ = partDB.Close()
				return PartitionSnapshotMeta{}, err
			}
			_ = b.Close()
			b = partDB.NewBatch()
		}
		it.Next()
	}
	itErr := it.Error()
	_ = it.Close()
	if itErr != nil {
		_ = b.Close()
		_ = partDB.Close()
		return PartitionSnapshotMeta{}, itErr
	}
	// Ensure staging DB always has at least one checkpointed entry so
	// PublishSnapshot produces a non-empty manifest even for an empty partition.
	if err := b.Set(MetaKey("snap_applied", partition), encodeUint64(appliedIndex)); err != nil {
		_ = b.Close()
		_ = partDB.Close()
		return PartitionSnapshotMeta{}, err
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		_ = partDB.Close()
		return PartitionSnapshotMeta{}, err
	}
	_ = b.Close()
	if err := partDB.Checkpoint(); err != nil {
		_ = partDB.Close()
		return PartitionSnapshotMeta{}, fmt.Errorf("shared snapshot: checkpoint staging treedb: %w", err)
	}

	if httpClient == nil {
		httpClient = newObjStoreHTTPClient()
	}
	backend := objstore.NewHTTPBackend(objStoreURL, httpClient, nil)
	manifest, err := objstore.PublishSnapshot(ctx, partDB, tmpDir, backend, prefix, objstore.PublishOptions{
		SnapshotID: snapID,
	})
	closeErr := partDB.Close()
	if err != nil {
		return PartitionSnapshotMeta{}, fmt.Errorf("shared snapshot: objstore.PublishSnapshot: %w", err)
	}
	if closeErr != nil {
		return PartitionSnapshotMeta{}, closeErr
	}

	totalBytes := manifest.MetaBytes
	for _, seg := range manifest.RemoteSegments {
		totalBytes += seg.Bytes
	}
	for _, asset := range manifest.RemoteColumnAssets {
		totalBytes += asset.Bytes
	}

	return PartitionSnapshotMeta{
		Partition:     partition,
		Prefix:        prefix,
		SnapshotID:    manifest.SnapshotID,
		AppliedIndex:  appliedIndex,
		SnapshotBytes: totalBytes,
		KeyCount:      keyCount,
	}, nil
}

// RestorePartitionSnapshot mounts an immutable treedb.dev/objstore snapshot
// from objStoreURL at prefix, clears partition's existing range in dstDB, and
// streams all snapshot keys for partition into dstDB.
func RestorePartitionSnapshot(
	ctx context.Context,
	dstDB *treedb.DB,
	partition uint64,
	objStoreURL string,
	prefix string,
	workRoot string,
) (int, error) {
	return RestorePartitionSnapshotWithClient(ctx, dstDB, partition, objStoreURL, prefix, workRoot, nil)
}

// RestorePartitionSnapshotWithClient behaves like RestorePartitionSnapshot but
// uses httpClient (when non-nil) for objstore HTTP requests so callers can
// collect exact client-side S3 API and payload byte telemetry.
func RestorePartitionSnapshotWithClient(
	ctx context.Context,
	dstDB *treedb.DB,
	partition uint64,
	objStoreURL string,
	prefix string,
	workRoot string,
	httpClient *http.Client,
) (int, error) {
	if objStoreURL == "" {
		return 0, fmt.Errorf("shared snapshot: empty objStoreURL")
	}
	tmpDir, err := os.MkdirTemp(workRoot, fmt.Sprintf("snap-rest-p%d-*", partition))
	if err != nil {
		return 0, err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()

	localIdxDir := filepath.Join(tmpDir, "remote-mount")
	if httpClient == nil {
		httpClient = newObjStoreHTTPClient()
	}
	backend := objstore.NewHTTPBackend(objStoreURL, httpClient, nil)
	rh, err := objstore.OpenRemoteSnapshot(ctx, localIdxDir, backend, prefix, objstore.OpenOptions{
		DisableDataCache: true,
	})
	if err != nil {
		return 0, fmt.Errorf("shared snapshot: objstore.OpenRemoteSnapshot(%q): %w", prefix, err)
	}
	defer func() { _ = rh.Close() }()

	// Clear stale keys for this partition on dstDB first.
	start, end := PartitionRange(partition)
	if err := clearRange(dstDB, start, end); err != nil {
		return 0, fmt.Errorf("shared snapshot: clear dst partition %d: %w", partition, err)
	}

	it, err := rh.DB.Iterator(start, end)
	if err != nil {
		return 0, fmt.Errorf("shared snapshot: iterate remote snapshot: %w", err)
	}
	restored := 0
	b := dstDB.NewBatch()
	for it.Valid() {
		k := it.KeyCopy(nil)
		v := it.ValueCopy(nil)
		if err := b.Set(k, v); err != nil {
			_ = b.Close()
			_ = it.Close()
			return restored, err
		}
		restored++
		if restored%512 == 0 {
			if err := b.Write(); err != nil {
				_ = b.Close()
				_ = it.Close()
				return restored, err
			}
			_ = b.Close()
			b = dstDB.NewBatch()
		}
		it.Next()
	}
	itErr := it.Error()
	_ = it.Close()
	if itErr != nil {
		_ = b.Close()
		return restored, itErr
	}
	if err := b.Write(); err != nil {
		_ = b.Close()
		return restored, err
	}
	_ = b.Close()
	return restored, nil
}

// ClearPartitionRange deletes all user data keys belonging to partition in db.
func ClearPartitionRange(db *treedb.DB, partition uint64) error {
	start, end := PartitionRange(partition)
	return clearRange(db, start, end)
}

func clearRange(db *treedb.DB, start, end []byte) error {
	it, err := db.Iterator(start, end)
	if err != nil {
		return err
	}
	var keys [][]byte
	for it.Valid() {
		keys = append(keys, it.KeyCopy(nil))
		it.Next()
	}
	itErr := it.Error()
	_ = it.Close()
	if itErr != nil {
		return itErr
	}
	if len(keys) == 0 {
		return nil
	}
	b := db.NewBatch()
	defer func() { _ = b.Close() }()
	for _, k := range keys {
		if err := b.Delete(k); err != nil {
			return err
		}
	}
	return b.Write()
}

func encodeUint64(v uint64) []byte {
	var b [8]byte
	b[0] = byte(v >> 56)
	b[1] = byte(v >> 48)
	b[2] = byte(v >> 40)
	b[3] = byte(v >> 32)
	b[4] = byte(v >> 24)
	b[5] = byte(v >> 16)
	b[6] = byte(v >> 8)
	b[7] = byte(v)
	return b[:]
}
