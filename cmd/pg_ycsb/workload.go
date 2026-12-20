package main

import (
	"encoding/binary"
	"math/rand/v2"
)

type operation uint8

const (
	read operation = iota
	update
	insert
	scan
	readModifyWrite
	operationCount
)

var operationNames = [operationCount]string{"read", "update", "insert", "scan", "read_modify_write"}

type request struct {
	kind operation
	id   int64
}

type workerState struct {
	// Each worker owns a disjoint set of initial update keys and insert keys.
	// Only that worker accesses its state until all workers have joined.
	versions map[int64]uint64
	inserts  int64
}

type generator struct {
	cfg    config
	worker int64
	random *rand.Rand
	keys   *rand.Zipf
	scans  *rand.Zipf
}

func newGenerator(cfg config, worker int, phase uint64) *generator {
	random := rand.New(rand.NewPCG(cfg.Seed, uint64(worker)*2+phase))
	keyCount := (cfg.Records-1-worker)/cfg.Clients + 1
	g := &generator{
		cfg:    cfg,
		worker: int64(worker),
		random: random,
		keys:   rand.NewZipf(random, 1.1, 1, uint64(keyCount-1)),
	}
	if cfg.Workload == "E" {
		g.scans = rand.NewZipf(random, 1.1, 1, uint64(cfg.Records-cfg.ScanLength))
	}
	return g
}

func (g *generator) next(insertCount int64) request {
	choice := g.random.IntN(100)
	kind := read
	switch g.cfg.Workload {
	case "A":
		if choice >= 50 {
			kind = update
		}
	case "B":
		if choice >= 95 {
			kind = update
		}
	case "D":
		if choice >= 95 {
			kind = insert
		} else {
			rank := int64(g.keys.Uint64())
			if rank < insertCount {
				return request{read, g.insertID(insertCount - rank - 1)}
			}
			newest := int64(g.cfg.Records-1) - (int64(g.cfg.Records-1)-g.worker)%int64(g.cfg.Clients)
			return request{read, newest - (rank-insertCount)*int64(g.cfg.Clients)}
		}
	case "E":
		if choice >= 95 {
			kind = insert
		} else {
			return request{scan, int64(g.scans.Uint64())}
		}
	case "F":
		if choice >= 50 {
			kind = readModifyWrite
		}
	}
	if kind == insert {
		return request{kind, g.insertID(insertCount)}
	}
	return request{kind, g.worker + int64(g.keys.Uint64())*int64(g.cfg.Clients)}
}

func (g *generator) insertID(ordinal int64) int64 {
	return int64(g.cfg.Records) + g.worker + ordinal*int64(g.cfg.Clients)
}

type record struct {
	ID      int64  `bson:"id"`
	Bucket  int64  `bson:"bucket"`
	Payload []byte `bson:"payload"`
}

func makeRecord(cfg config, id int64, revision uint64) record {
	payload := make([]byte, cfg.PayloadBytes)
	// Leave a lossless per-key revision marker so two writes cannot verify as
	// the same value. Fill the remainder with deterministic binary data.
	binary.LittleEndian.PutUint64(payload, revision)
	random := rand.NewPCG(cfg.Seed^uint64(id), revision)
	for offset := 8; offset < len(payload); offset += 8 {
		var block [8]byte
		binary.LittleEndian.PutUint64(block[:], random.Uint64())
		copy(payload[offset:], block[:])
	}
	return record{ID: id, Bucket: id % 128, Payload: payload}
}

func phaseRevision(measurement bool, ordinal int) uint64 {
	revision := uint64(ordinal + 1)
	if measurement {
		revision |= 1 << 63
	}
	return revision
}
