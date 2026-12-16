package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/binary"
	"errors"
	"fmt"
	"net"

	"go.mongodb.org/mongo-driver/v2/bson"
	"treedb.dev/collections"
	"treedb.dev/protocol/nativewire"
)

const nativeIDIndex = "ycsb_id"

// ErrUnsupportedFeature is code 3 in the pinned NativeWire protocol. The
// engine's declaration is internal, but WireError exposes the decoded code.
const nativeUnsupportedFeatureCode = 3

func classifyNativeError(err error) error {
	var remote *nativewire.WireError
	if errors.As(err, &remote) && remote.Code == nativeUnsupportedFeatureCode {
		return errors.Join(errUnsupported, err)
	}
	return err
}

type nativeClient struct {
	wire   *nativewire.Client
	handle nativewire.CollectionHandle
}

func openNativeBackend(ctx context.Context, cfg config) (backend, error) {
	b := backend{ackEvidence: "NativeWire AckSynced on every insert batch and update"}
	admin, err := nativewire.DialContext(ctx, "tcp", cfg.NativeAddr)
	if err != nil {
		return b, classifyNativeError(err)
	}
	var createAttempted, createAcknowledged bool
	b.cleanup = func(ctx context.Context) error {
		err := closeNativeClient(admin)
		if !createAttempted {
			return err
		}
		// Use a fresh client in case the benchmark connection timed out.
		drop, dropErr := nativewire.DialContext(ctx, "tcp", cfg.NativeAddr)
		if dropErr != nil {
			return errors.Join(err, classifyNativeError(dropErr))
		}
		dropped, dropErr := drop.DropCollection(nativeMetadataContext(ctx), cfg.Target)
		if dropErr == nil && !dropped && !createAcknowledged {
			dropErr = fmt.Errorf("NativeWire collection %q may still be created after teardown; reconcile the target", cfg.Target)
		}
		return errors.Join(err, classifyNativeError(dropErr), closeNativeClient(drop))
	}

	index := collections.IndexDefinition{
		Name: nativeIDIndex, Field: "id", ValueType: collections.IndexValueInt64, Unique: true,
	}
	if cfg.Precreated {
		list, err := admin.ListCollections(ctx)
		if err != nil {
			return b, classifyNativeError(err)
		}
		var existing *collections.CollectionMeta
		for i := range list {
			if list[i].Name == cfg.Target {
				existing = &list[i]
				break
			}
		}
		if existing == nil {
			return b, fmt.Errorf("precreated NativeWire collection %q is absent", cfg.Target)
		}
		if existing.Options.DocumentFormat != collections.DocumentFormatBSON || collections.InferCollectionEngine(*existing) != collections.EngineDocument {
			return b, fmt.Errorf("require a BSON document collection, got %q", existing.Name)
		}
		indexFound := false
		for _, got := range existing.Indexes {
			// A native int64 index has one ascending component by definition.
			if got.Name == index.Name && got.Field == index.Field && got.ValueType == index.ValueType &&
				got.Unique && !got.MultiKey && !got.Sparse && got.PartialFilter == nil {
				indexFound = true
				break
			}
		}
		if !indexFound {
			return b, fmt.Errorf("%w: precreated collection requires an unfiltered unique ascending int64 id index named %s", errUnsupported, nativeIDIndex)
		}
	} else {
		createAttempted = true
		_, err := admin.CreateCollection(nativeMetadataContext(ctx), collections.CollectionMeta{
			Name:    cfg.Target,
			Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
			Indexes: []collections.IndexDefinition{index},
		})
		if err != nil {
			err = classifyNativeError(err)
			if errors.Is(err, errUnsupported) {
				createAttempted = false
			}
			return b, err
		}
		createAcknowledged = true
	}
	handle, err := admin.OpenCollection(ctx, cfg.Target)
	if err != nil {
		return b, classifyNativeError(err)
	}
	b.admin = &nativeClient{admin, handle}
	b.connect = func(ctx context.Context) (client, error) {
		wire, err := nativewire.DialContext(ctx, "tcp", cfg.NativeAddr)
		if err != nil {
			return nil, classifyNativeError(err)
		}
		handle, err := wire.OpenCollection(ctx, cfg.Target)
		if err != nil {
			return nil, errors.Join(classifyNativeError(err), closeNativeClient(wire))
		}
		return &nativeClient{wire, handle}, nil
	}
	return b, nil
}

func closeNativeClient(wire *nativewire.Client) error {
	err := wire.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}

// Supply separate keys for separate DDL operations, including when a new
// client recreates a target used by an earlier cell on the same server.
func nativeMetadataContext(ctx context.Context) context.Context {
	var key [16]byte
	rand.Read(key[:])
	return nativewire.WithIdempotencyKey(ctx, key[:])
}

func nativeID(id int64) []byte {
	return binary.BigEndian.AppendUint64(nil, uint64(id))
}

func (c *nativeClient) insert(ctx context.Context, rows []record) error {
	ids, docs := make([][]byte, len(rows)), make([][]byte, len(rows))
	for i, row := range rows {
		ids[i] = nativeID(row.ID)
		doc, err := bson.Marshal(row)
		if err != nil {
			return err
		}
		docs[i] = doc
	}
	got, err := c.wire.InsertBatchHandle(ctx, c.handle, collections.DocumentFormatBSON, ids, docs, nativewire.AckSynced)
	if err != nil {
		return classifyNativeError(err)
	}
	if len(got) != len(rows) {
		return fmt.Errorf("insert returned %d IDs, expected %d", len(got), len(rows))
	}
	for i := range got {
		if !bytes.Equal(got[i], ids[i]) {
			return fmt.Errorf("insert response ID mismatch at item %d", i)
		}
	}
	return nil
}

func (c *nativeClient) update(ctx context.Context, row record) error {
	typ, value, err := bson.MarshalValue(row.Payload)
	if err != nil {
		return err
	}
	fields := []collections.BSONSetField{{Key: "payload", Value: bson.RawValue{Type: typ, Value: value}}}
	matched, modified, err := c.wire.UpdateBSONSetHandle(ctx, c.handle, nativeID(row.ID), fields, nativewire.AckSynced)
	if err != nil {
		return classifyNativeError(err)
	}
	if matched != 1 || modified != 1 {
		return fmt.Errorf("update matched %d and modified %d rows, expected 1 each", matched, modified)
	}
	return nil
}

func (c *nativeClient) read(ctx context.Context, id int64) (record, error) {
	docs, present, err := c.wire.GetManyHandle(ctx, c.handle, [][]byte{nativeID(id)})
	if err != nil {
		return record{}, classifyNativeError(err)
	}
	if len(docs) != 1 || len(present) != 1 {
		return record{}, errors.New("point read returned invalid batch shape")
	}
	if !present[0] {
		return record{}, sql.ErrNoRows
	}
	return decodeNative(docs[0])
}

func (c *nativeClient) scan(ctx context.Context, first, last int64) ([]record, error) {
	ref := nativewire.CollectionHandleRef(c.handle)
	result, err := c.wire.IndexRangeDocuments(ctx, ref, nativeIDIndex, nativewire.IndexRange{
		Lower:          nativewire.Scalar{Type: collections.IndexValueInt64, Value: first},
		LowerInclusive: true,
		Upper:          nativewire.Scalar{Type: collections.IndexValueInt64, Value: last},
		UpperInclusive: true,
		Limit:          int(last-first) + 2,
	})
	if err != nil {
		return nil, classifyNativeError(err)
	}
	if result.Truncated || len(result.IDs) != len(result.Docs) {
		return nil, errors.New("ordered NativeWire range returned truncated or invalid results")
	}
	out := make([]record, 0, len(result.Docs))
	for i, doc := range result.Docs {
		row, err := decodeNative(doc)
		if err != nil {
			return nil, err
		}
		if !bytes.Equal(result.IDs[i], nativeID(row.ID)) {
			return nil, fmt.Errorf("NativeWire document key does not match id=%d", row.ID)
		}
		out = append(out, row)
	}
	return out, nil
}

func decodeNative(doc []byte) (record, error) {
	raw := bson.Raw(doc)
	id, idOK := raw.Lookup("id").Int64OK()
	bucket, bucketOK := raw.Lookup("bucket").Int64OK()
	subtype, payload, payloadOK := raw.Lookup("payload").BinaryOK()
	if !idOK || !bucketOK || !payloadOK || subtype != 0 {
		return record{}, errors.New("invalid BSON id, bucket, or binary payload field")
	}
	// NativeWire borrows its response buffer until the next round trip.
	return record{ID: id, Bucket: bucket, Payload: bytes.Clone(payload)}, nil
}

func (c *nativeClient) count(ctx context.Context) (int64, error) {
	result, err := c.wire.CountDocuments(ctx, nativewire.CollectionHandleRef(c.handle), collections.DocumentFilter{}, collections.CountOptions{})
	return result.Count, classifyNativeError(err)
}

func (c *nativeClient) close() error {
	return closeNativeClient(c.wire)
}
