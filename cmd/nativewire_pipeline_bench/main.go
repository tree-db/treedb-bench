package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
)

type nativewireBenchDB struct {
	owner   *treedb.DB
	backend *backenddb.DB
	mgr     *collections.CollectionManager
	profile string
	memMode string
}

func (n *nativewireBenchDB) Checkpoint() error {
	if n.owner != nil {
		return n.owner.Checkpoint()
	}
	return n.backend.Checkpoint()
}

func (n *nativewireBenchDB) Close() error {
	var err error
	if n.mgr != nil {
		err = errors.Join(err, n.mgr.Close())
	}
	if n.owner != nil {
		err = errors.Join(err, n.owner.Close())
	} else if n.backend != nil {
		err = errors.Join(err, n.backend.Close())
	}
	return err
}

func openNativewireBenchDB(dir string, rawBackend bool) (*nativewireBenchDB, error) {
	if rawBackend {
		raw, err := backenddb.Open(backenddb.Options{Dir: dir})
		if err != nil {
			return nil, err
		}
		return &nativewireBenchDB{
			backend: raw,
			mgr:     collections.NewCollectionManager(raw),
			profile: "raw-backend",
			memMode: "raw-backend",
		}, nil
	}
	opts := treedb.OptionsForSemantic(treedb.ProfileCommandWALDurable, dir)
	owner, err := treedb.Open(opts)
	if err != nil {
		return nil, err
	}
	backend, err := owner.NativeSemanticBackend()
	if err != nil {
		_ = owner.Close()
		return nil, err
	}
	stats := owner.Stats()
	return &nativewireBenchDB{
		owner:   owner,
		backend: backend,
		mgr:     collections.NewCollectionManager(backend),
		profile: stats["treedb.profile.resolved"],
		memMode: stats["treedb.cache.memtable_mode"],
	}, nil
}

// Nativewire V1 framing constants matching treedb.dev/internal/nativewire.
const (
	wireMagic            = "TDB1"
	wireProtocolMajorV1  = uint16(1)
	wireProtocolMinorV1  = uint16(1)
	wireFrameHeaderLenV1 = 40

	wireFrameHello    uint16 = 1
	wireFrameHelloOK  uint16 = 2
	wireFrameRequest  uint16 = 3
	wireFrameResponse uint16 = 4
	wireFrameError    uint16 = 6

	wireSectionCommandHeader    uint64 = 1
	wireSectionCollectionRef    uint64 = 100
	wireSectionDocumentIDs      uint64 = 102
	wireSectionDocuments        uint64 = 103
	wireSectionCollectionHandle uint64 = 110
	wireSectionPresenceBitmap   uint64 = 116

	wireCommandOpenCollection uint64 = 15
	wireCommandGetMany        uint64 = 50

	wireCollectionRefTagName   byte = 1
	wireCollectionRefTagHandle byte = 2

	wireMaxFrameBodyLen     = 64 << 20
	maxSamplesPerWorker     = 8192
	concurrentWaveWriteMinB = 32 << 10
	maxSymlinkHops          = 40
)

type datasetSpec struct {
	Name     string `json:"name"`
	Docs     int    `json:"docs"`
	PadBytes int    `json:"pad_bytes"`
}

type benchConfig struct {
	Datasets    []datasetSpec
	Depths      []int
	Conns       []int
	BatchSize   int
	Duration    time.Duration
	Warmup      time.Duration
	JSONOut     string
	MarkdownOut string
}

type benchResultRow struct {
	Dataset     string  `json:"dataset"`
	DatasetDocs int     `json:"dataset_docs"`
	DocBytes    int     `json:"doc_bytes"`
	Connections int     `json:"connections"`
	Depth       int     `json:"depth"`
	BatchSize   int     `json:"batch_size"`
	DurationSec float64 `json:"duration_sec"`
	Requests    uint64  `json:"requests"`
	Docs        uint64  `json:"docs"`
	Errors      uint64  `json:"errors"`
	ReqPerSec   float64 `json:"req_per_sec"`
	OpsPerSec   float64 `json:"ops_per_sec"`
	DocsPerSec  float64 `json:"docs_per_sec"`
	WaveP50Us   float64 `json:"wave_p50_us"`
	WaveP95Us   float64 `json:"wave_p95_us"`
	WaveP99Us   float64 `json:"wave_p99_us"`
}

type benchReport struct {
	Benchmark    string           `json:"benchmark"`
	Timestamp    string           `json:"timestamp"`
	GOOS         string           `json:"goos"`
	GOARCH       string           `json:"goarch"`
	NumCPU       int              `json:"num_cpu"`
	Profile      string           `json:"profile,omitempty"`
	MemtableMode string           `json:"memtable_mode,omitempty"`
	BatchSize    int              `json:"batch_size"`
	DurationSec  float64          `json:"duration_sec"`
	WarmupSec    float64          `json:"warmup_sec"`
	Rows         []benchResultRow `json:"rows"`
}

type pipeConn struct {
	conn                net.Conn
	reader              *bufio.Reader
	handle              uint64
	reqBuf              []byte
	body                []byte
	resp                []byte
	hdrBuf              [wireFrameHeaderLenV1]byte
	reqID               uint64
	nextDeadlineRefresh time.Time
}

type wireHeader struct {
	Type      uint16
	Flags     uint32
	StreamID  uint64
	RequestID uint64
	BodyLen   uint64
}

func appendWireHeader(dst []byte, h wireHeader) []byte {
	var buf [wireFrameHeaderLenV1]byte
	copy(buf[0:4], wireMagic)
	binary.LittleEndian.PutUint16(buf[4:6], wireFrameHeaderLenV1)
	binary.LittleEndian.PutUint16(buf[6:8], wireProtocolMajorV1)
	binary.LittleEndian.PutUint16(buf[8:10], wireProtocolMinorV1)
	binary.LittleEndian.PutUint16(buf[10:12], h.Type)
	binary.LittleEndian.PutUint32(buf[12:16], h.Flags)
	binary.LittleEndian.PutUint64(buf[16:24], h.StreamID)
	binary.LittleEndian.PutUint64(buf[24:32], h.RequestID)
	binary.LittleEndian.PutUint64(buf[32:40], h.BodyLen)
	return append(dst, buf[:]...)
}

func decodeWireHeader(src []byte) (wireHeader, error) {
	if len(src) < wireFrameHeaderLenV1 {
		return wireHeader{}, fmt.Errorf("short frame header: %d", len(src))
	}
	if string(src[0:4]) != wireMagic {
		return wireHeader{}, fmt.Errorf("bad frame magic: %q", src[0:4])
	}
	hdrLen := binary.LittleEndian.Uint16(src[4:6])
	if hdrLen != wireFrameHeaderLenV1 {
		return wireHeader{}, fmt.Errorf("unsupported frame header len: %d", hdrLen)
	}
	h := wireHeader{
		Type:      binary.LittleEndian.Uint16(src[10:12]),
		Flags:     binary.LittleEndian.Uint32(src[12:16]),
		StreamID:  binary.LittleEndian.Uint64(src[16:24]),
		RequestID: binary.LittleEndian.Uint64(src[24:32]),
		BodyLen:   binary.LittleEndian.Uint64(src[32:40]),
	}
	if h.BodyLen > wireMaxFrameBodyLen {
		return wireHeader{}, fmt.Errorf("frame body too large: %d", h.BodyLen)
	}
	return h, nil
}

func appendWireSection(dst []byte, sectionID uint64, payload []byte) []byte {
	dst = binary.AppendUvarint(dst, sectionID)
	dst = binary.AppendUvarint(dst, 0) // flags
	dst = binary.AppendUvarint(dst, uint64(len(payload)))
	return append(dst, payload...)
}

func appendCommandHeader(dst []byte, cmdID uint64) []byte {
	dst = binary.AppendUvarint(dst, cmdID)
	dst = binary.AppendUvarint(dst, 1) // version
	dst = binary.AppendUvarint(dst, 0) // flags
	return dst
}

func appendByteVector(dst []byte, items [][]byte) []byte {
	dst = binary.AppendUvarint(dst, uint64(len(items)))
	for _, item := range items {
		dst = binary.AppendUvarint(dst, uint64(len(item)))
	}
	for _, item := range items {
		dst = append(dst, item...)
	}
	return dst
}

func byteVectorEncodedLen(items [][]byte) int {
	n := uvarintLen(uint64(len(items)))
	for _, item := range items {
		n += uvarintLen(uint64(len(item))) + len(item)
	}
	return n
}

func uvarintLen(v uint64) int {
	n := 1
	for v >= 0x80 {
		v >>= 7
		n++
	}
	return n
}

func appendGetManyBody(dst []byte, handle uint64, ids [][]byte) []byte {
	var cmdBuf [16]byte
	cmdPayload := appendCommandHeader(cmdBuf[:0], wireCommandGetMany)
	dst = appendWireSection(dst, wireSectionCommandHeader, cmdPayload)

	var refBuf [1 + binary.MaxVarintLen64]byte
	refBuf[0] = wireCollectionRefTagHandle
	refPayload := binary.AppendUvarint(refBuf[:1], handle)
	dst = appendWireSection(dst, wireSectionCollectionRef, refPayload)

	idsLen := byteVectorEncodedLen(ids)
	dst = binary.AppendUvarint(dst, wireSectionDocumentIDs)
	dst = binary.AppendUvarint(dst, 0)
	dst = binary.AppendUvarint(dst, uint64(idsLen))
	dst = appendByteVector(dst, ids)
	return dst
}

func writeAll(w io.Writer, p []byte) error {
	for len(p) > 0 {
		n, err := w.Write(p)
		if err != nil {
			return err
		}
		if n <= 0 {
			return io.ErrShortWrite
		}
		p = p[n:]
	}
	return nil
}

func readFrameInto(r io.Reader, hdrBuf *[wireFrameHeaderLenV1]byte, dst []byte) (wireHeader, []byte, error) {
	if _, err := io.ReadFull(r, hdrBuf[:]); err != nil {
		return wireHeader{}, nil, err
	}
	h, err := decodeWireHeader(hdrBuf[:])
	if err != nil {
		return wireHeader{}, nil, err
	}
	if h.BodyLen == 0 {
		return h, dst[:0], nil
	}
	n := int(h.BodyLen)
	var body []byte
	if n <= cap(dst) {
		body = dst[:n]
	} else {
		body = make([]byte, n)
	}
	if _, err := io.ReadFull(r, body); err != nil {
		return wireHeader{}, nil, err
	}
	return h, body, nil
}

func verifyGetManyResponse(body []byte, wantCount int) error {
	var sawDocs, sawPresence bool
	off := 0
	for off < len(body) {
		secID, n := binary.Uvarint(body[off:])
		if n <= 0 {
			return errors.New("malformed section id")
		}
		off += n
		_, n = binary.Uvarint(body[off:])
		if n <= 0 {
			return errors.New("malformed section flags")
		}
		off += n
		secLen, n := binary.Uvarint(body[off:])
		if n <= 0 {
			return errors.New("malformed section length")
		}
		off += n
		if secLen > uint64(len(body)-off) {
			return fmt.Errorf("section %d truncated: need %d have %d", secID, secLen, len(body)-off)
		}
		payload := body[off : off+int(secLen)]
		off += int(secLen)

		switch secID {
		case wireSectionDocuments:
			count, cn := binary.Uvarint(payload)
			if cn <= 0 {
				return errors.New("malformed documents byte-vector count")
			}
			if int(count) != wantCount {
				return fmt.Errorf("documents count=%d want %d", count, wantCount)
			}
			pos := cn
			var payloadTotal uint64
			for i := 0; i < wantCount; i++ {
				itemLen, ln := binary.Uvarint(payload[pos:])
				if ln <= 0 {
					return fmt.Errorf("malformed document length at index %d", i)
				}
				pos += ln
				if itemLen == 0 {
					return fmt.Errorf("empty document payload at index %d", i)
				}
				remaining := uint64(len(payload) - pos)
				if payloadTotal > remaining || itemLen > remaining-payloadTotal {
					return fmt.Errorf("truncated documents payload at index %d", i)
				}
				payloadTotal += itemLen
			}
			if uint64(len(payload)-pos) != payloadTotal {
				return fmt.Errorf("documents payload len=%d want %d", len(payload)-pos, payloadTotal)
			}
			sawDocs = true
		case wireSectionPresenceBitmap:
			wantBytes := (wantCount + 7) / 8
			if len(payload) != wantBytes {
				return fmt.Errorf("presence bitmap len=%d want %d", len(payload), wantBytes)
			}
			for i := 0; i < wantCount; i++ {
				if payload[i/8]&(1<<uint(i%8)) == 0 {
					return fmt.Errorf("missing expected document at batch index %d", i)
				}
			}
			sawPresence = true
		}
	}
	if !sawDocs {
		return errors.New("get_many response missing documents section")
	}
	if !sawPresence {
		return errors.New("get_many response missing presence bitmap section")
	}
	return nil
}

func dialPipeConn(addr, collectionName string) (*pipeConn, error) {
	c, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		return nil, fmt.Errorf("dial: %w", err)
	}
	if tc, ok := c.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	now := time.Now()
	if err := c.SetDeadline(now.Add(15 * time.Second)); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("set handshake deadline: %w", err)
	}
	pc := &pipeConn{
		conn:                c,
		reader:              bufio.NewReaderSize(c, 64<<10),
		reqBuf:              make([]byte, 0, 16<<10),
		body:                make([]byte, 0, 512),
		resp:                make([]byte, 0, 64<<10),
		reqID:               1,
		nextDeadlineRefresh: now.Add(5 * time.Second),
	}

	helloFrame := appendWireHeader(nil, wireHeader{
		Type:      wireFrameHello,
		StreamID:  1,
		RequestID: pc.reqID,
		BodyLen:   0,
	})
	if err := writeAll(c, helloFrame); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("hello write: %w", err)
	}
	hdr, _, err := readFrameInto(pc.reader, &pc.hdrBuf, pc.resp)
	if err != nil || hdr.Type != wireFrameHelloOK {
		_ = c.Close()
		return nil, fmt.Errorf("hello_ok: hdr=%+v err=%v", hdr, err)
	}

	pc.reqID++
	var openBody []byte
	openBody = appendWireSection(openBody, wireSectionCommandHeader, appendCommandHeader(nil, wireCommandOpenCollection))
	refPayload := make([]byte, 1+len(collectionName))
	refPayload[0] = wireCollectionRefTagName
	copy(refPayload[1:], collectionName)
	openBody = appendWireSection(openBody, wireSectionCollectionRef, refPayload)
	openFrame := appendWireHeader(nil, wireHeader{
		Type:      wireFrameRequest,
		StreamID:  1,
		RequestID: pc.reqID,
		BodyLen:   uint64(len(openBody)),
	})
	openFrame = append(openFrame, openBody...)
	if err := writeAll(c, openFrame); err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("open_collection write: %w", err)
	}
	hdr, respBody, err := readFrameInto(pc.reader, &pc.hdrBuf, pc.resp)
	if err != nil || hdr.Type != wireFrameResponse {
		_ = c.Close()
		return nil, fmt.Errorf("open_collection resp: hdr=%+v err=%v", hdr, err)
	}
	handle, err := extractCollectionHandle(respBody)
	if err != nil {
		_ = c.Close()
		return nil, fmt.Errorf("open_collection handle: %w", err)
	}
	pc.handle = handle
	pc.resp = respBody[:0]
	return pc, nil
}

func extractCollectionHandle(body []byte) (uint64, error) {
	off := 0
	for off < len(body) {
		secID, n := binary.Uvarint(body[off:])
		if n <= 0 {
			return 0, errors.New("malformed section id")
		}
		off += n
		_, n = binary.Uvarint(body[off:])
		if n <= 0 {
			return 0, errors.New("malformed section flags")
		}
		off += n
		secLen, n := binary.Uvarint(body[off:])
		if n <= 0 {
			return 0, errors.New("malformed section length")
		}
		off += n
		if secLen > uint64(len(body)-off) {
			return 0, errors.New("truncated section payload")
		}
		payload := body[off : off+int(secLen)]
		off += int(secLen)
		if secID == wireSectionCollectionHandle {
			handle, hn := binary.Uvarint(payload)
			if hn <= 0 || hn != len(payload) {
				return 0, errors.New("malformed collection handle")
			}
			return handle, nil
		}
	}
	return 0, errors.New("missing collection_handle section")
}

func (pc *pipeConn) runWave(now time.Time, depth int, batchSize int, baseSeq uint64, allIDs [][]byte, reqIDs [][]byte) error {
	if now.IsZero() {
		now = time.Now()
	}
	if !now.Before(pc.nextDeadlineRefresh) {
		if err := pc.conn.SetDeadline(now.Add(15 * time.Second)); err != nil {
			return err
		}
		pc.nextDeadlineRefresh = now.Add(5 * time.Second)
	}

	pc.reqBuf = pc.reqBuf[:0]
	firstReqID := pc.reqID + 1
	numDocs := uint64(len(allIDs))
	mask := numDocs - 1
	isPow2 := numDocs > 0 && (numDocs&mask) == 0

	for d := 0; d < depth; d++ {
		pc.reqID++
		seq := baseSeq + uint64(d)*uint64(batchSize)
		for j := 0; j < batchSize; j++ {
			h := (seq + uint64(j)) * 2654435761
			var idx int
			if isPow2 {
				idx = int(h & mask)
			} else {
				idx = int(h % numDocs)
			}
			reqIDs[j] = allIDs[idx]
		}
		pc.body = appendGetManyBody(pc.body[:0], pc.handle, reqIDs)
		pc.reqBuf = appendWireHeader(pc.reqBuf, wireHeader{
			Type:      wireFrameRequest,
			StreamID:  1,
			RequestID: pc.reqID,
			BodyLen:   uint64(len(pc.body)),
		})
		pc.reqBuf = append(pc.reqBuf, pc.body...)
	}
	var writeErrCh chan error
	if len(pc.reqBuf) > concurrentWaveWriteMinB {
		writeErrCh = make(chan error, 1)
		buf := pc.reqBuf
		go func() {
			writeErrCh <- writeAll(pc.conn, buf)
		}()
	} else if err := writeAll(pc.conn, pc.reqBuf); err != nil {
		return err
	}
	var readErr error
	for d := 0; d < depth; d++ {
		hdr, respBody, err := readFrameInto(pc.reader, &pc.hdrBuf, pc.resp)
		if err != nil {
			readErr = err
			break
		}
		if hdr.Type == wireFrameError {
			readErr = fmt.Errorf("server returned error frame for req %d", hdr.RequestID)
			break
		}
		if hdr.Type != wireFrameResponse {
			readErr = fmt.Errorf("unexpected response frame type %d", hdr.Type)
			break
		}
		wantReqID := firstReqID + uint64(d)
		if hdr.RequestID != wantReqID {
			readErr = fmt.Errorf("response req_id=%d want %d", hdr.RequestID, wantReqID)
			break
		}
		if err := verifyGetManyResponse(respBody, batchSize); err != nil {
			readErr = err
			break
		}
		pc.resp = respBody[:0]
	}
	if writeErrCh != nil {
		if readErr != nil {
			_ = pc.conn.SetWriteDeadline(time.Now())
			pc.nextDeadlineRefresh = time.Time{}
		}
		writeErr := <-writeErrCh
		if readErr != nil {
			return readErr
		}
		if writeErr != nil {
			return writeErr
		}
	} else if readErr != nil {
		return readErr
	}
	return nil
}

func runBenchmark(cfg benchConfig) (benchReport, error) {
	if cfg.BatchSize <= 0 {
		return benchReport{}, fmt.Errorf("invalid batch-size %d", cfg.BatchSize)
	}
	if cfg.Duration <= 0 {
		return benchReport{}, fmt.Errorf("invalid duration %v", cfg.Duration)
	}
	report := benchReport{
		Benchmark:   "nativewire_pipeline_getmany",
		Timestamp:   time.Now().UTC().Format(time.RFC3339),
		GOOS:        runtime.GOOS,
		GOARCH:      runtime.GOARCH,
		NumCPU:      runtime.NumCPU(),
		BatchSize:   cfg.BatchSize,
		DurationSec: cfg.Duration.Seconds(),
		WarmupSec:   cfg.Warmup.Seconds(),
	}

	for _, ds := range cfg.Datasets {
		rows, profile, memMode, err := runDataset(ds, cfg)
		if err != nil {
			return benchReport{}, fmt.Errorf("dataset %s: %w", ds.Name, err)
		}
		if report.Profile == "" {
			report.Profile = profile
		}
		if report.MemtableMode == "" {
			report.MemtableMode = memMode
		}
		report.Rows = append(report.Rows, rows...)
	}
	return report, nil
}

func runDataset(ds datasetSpec, cfg benchConfig) (rows []benchResultRow, profile, memMode string, retErr error) {
	tmpDir, err := os.MkdirTemp("", "treedb-nativewire-pipe-*")
	if err != nil {
		return nil, "", "", err
	}
	defer func() { _ = os.RemoveAll(tmpDir) }()
	if runtime.GOOS != "windows" {
		_ = os.Chmod(tmpDir, 0o700)
	}

	nb, err := openNativewireBenchDB(tmpDir, false)
	if err != nil {
		return nil, "", "", fmt.Errorf("open db: %w", err)
	}
	profile = nb.profile
	memMode = nb.memMode
	defer func() {
		if closeErr := nb.Close(); closeErr != nil {
			retErr = errors.Join(retErr, fmt.Errorf("close db: %w", closeErr))
		}
	}()
	db := nb.backend
	mgr := nb.mgr

	const colName = "pipe_bench"
	if _, err := mgr.CreateCollection(&collections.CollectionMeta{
		Name: colName,
		Options: collections.CollectionOptions{
			DocumentFormat: collections.DocumentFormatJSON,
		},
	}); err != nil {
		return nil, "", "", fmt.Errorf("create collection: %w", err)
	}
	col, err := mgr.OpenCollection(colName)
	if err != nil {
		return nil, "", "", fmt.Errorf("open collection: %w", err)
	}

	pad := ""
	if ds.PadBytes > 0 {
		pad = string(bytes.Repeat([]byte("p"), ds.PadBytes))
	}
	const seedBatch = 1024
	allIDs := make([][]byte, ds.Docs)
	seedIDs := make([][]byte, seedBatch)
	seedDocs := make([][]byte, seedBatch)
	var docBytes int
	for base := 0; base < ds.Docs; base += seedBatch {
		n := min(seedBatch, ds.Docs-base)
		for i := 0; i < n; i++ {
			id := []byte(fmt.Sprintf("doc-%08d", base+i))
			allIDs[base+i] = id
			seedIDs[i] = id
			if pad != "" {
				seedDocs[i] = []byte(fmt.Sprintf(`{"id":"%s","pad":"%s"}`, id, pad))
			} else {
				seedDocs[i] = []byte(fmt.Sprintf(`{"email":"%s@example.com","city":"hnl","age":%d}`, id, 18+((base+i)%67)))
			}
			if docBytes == 0 {
				docBytes = len(seedDocs[i])
			}
		}
		if _, err := col.InsertBatch(seedIDs[:n], seedDocs[:n]); err != nil {
			return nil, profile, memMode, fmt.Errorf("seed InsertBatch: %w", err)
		}
	}
	if err := nb.Checkpoint(); err != nil {
		return nil, profile, memMode, fmt.Errorf("checkpoint: %w", err)
	}

	srv := nativewire.NewServer(nativewire.ServerOptions{Collections: mgr, Backend: db})
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		_ = srv.Close()
		return nil, profile, memMode, fmt.Errorf("listen tcp: %w", err)
	}
	serveCtx, serveCancel := context.WithCancel(context.Background())
	serveDone := make(chan struct{})
	go func() {
		defer close(serveDone)
		_ = srv.Serve(serveCtx, ln)
	}()
	defer func() {
		serveCancel()
		_ = ln.Close()
		_ = srv.Close()
		<-serveDone
	}()
	addr := ln.Addr().String()

	rows = make([]benchResultRow, 0, len(cfg.Conns)*len(cfg.Depths))
	for _, numConns := range cfg.Conns {
		for _, depth := range cfg.Depths {
			row, err := runCase(ds, docBytes, addr, colName, allIDs, numConns, depth, cfg.BatchSize, cfg.Warmup, cfg.Duration)
			if err != nil {
				return nil, profile, memMode, fmt.Errorf("conns=%d depth=%d: %w", numConns, depth, err)
			}
			rows = append(rows, row)
		}
	}
	return rows, profile, memMode, nil
}

func runCase(
	ds datasetSpec,
	docBytes int,
	addr string,
	colName string,
	allIDs [][]byte,
	numConns int,
	depth int,
	batchSize int,
	warmup time.Duration,
	duration time.Duration,
) (benchResultRow, error) {
	clients := make([]*pipeConn, numConns)
	for i := 0; i < numConns; i++ {
		pc, err := dialPipeConn(addr, colName)
		if err != nil {
			for j := 0; j < i; j++ {
				_ = clients[j].conn.Close()
			}
			return benchResultRow{}, err
		}
		clients[i] = pc
	}
	defer func() {
		for _, pc := range clients {
			_ = pc.conn.Close()
		}
	}()

	// Warmup phase.
	if warmup > 0 {
		warmDeadline := time.Now().Add(warmup)
		var wg sync.WaitGroup
		var firstErrOnce sync.Once
		var firstErr error
		for i := 0; i < numConns; i++ {
			wg.Add(1)
			go func(workerID int) {
				defer wg.Done()
				pc := clients[workerID]
				reqIDs := make([][]byte, batchSize)
				seq := uint64(workerID+1) * 1000003
				for {
					now := time.Now()
					if !now.Before(warmDeadline) {
						return
					}
					if err := pc.runWave(now, depth, batchSize, seq, allIDs, reqIDs); err != nil {
						firstErrOnce.Do(func() { firstErr = err })
						return
					}
					seq += uint64(depth * batchSize)
				}
			}(i)
		}
		wg.Wait()
		if firstErr != nil {
			return benchResultRow{}, fmt.Errorf("warmup: %w", firstErr)
		}
	} else {
		// Always execute at least 1 priming wave per connection.
		reqIDs := make([][]byte, batchSize)
		for i := 0; i < numConns; i++ {
			if err := clients[i].runWave(time.Now(), depth, batchSize, uint64(i+1), allIDs, reqIDs); err != nil {
				return benchResultRow{}, fmt.Errorf("priming wave: %w", err)
			}
		}
	}

	// Ensure each connection refreshes its deadline at measurement start.
	for _, pc := range clients {
		pc.nextDeadlineRefresh = time.Time{}
	}

	// Timed measurement phase.
	var totalReqs atomic.Uint64
	var totalErrs atomic.Uint64
	var firstErrOnce sync.Once
	var firstErr error
	workerReservoirs := make([]workerLatencyReservoir, numConns)
	start := time.Now()
	deadline := start.Add(duration)

	var wg sync.WaitGroup
	for i := 0; i < numConns; i++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			pc := clients[workerID]
			reqIDs := make([][]byte, batchSize)
			samples := make([]int64, 0, min(maxSamplesPerWorker, 1024))
			seq := uint64(workerID+1) * 2654435761
			rng := uint64(workerID+1) * 0x9e3779b97f4a7c15
			var waves uint64
			for {
				t0 := time.Now()
				if !t0.Before(deadline) {
					break
				}
				if err := pc.runWave(t0, depth, batchSize, seq, allIDs, reqIDs); err != nil {
					totalErrs.Add(1)
					firstErrOnce.Do(func() { firstErr = err })
					return
				}
				dt := time.Since(t0).Nanoseconds()
				if dt <= 0 {
					dt = 1
				}
				waves++
				samples = recordReservoirSample(samples, waves, maxSamplesPerWorker, &rng, dt)
				totalReqs.Add(uint64(depth))
				seq += uint64(depth * batchSize)
			}
			workerReservoirs[workerID] = workerLatencyReservoir{
				samples: samples,
				waves:   waves,
			}
		}(i)
	}
	wg.Wait()
	elapsed := time.Since(start)
	if firstErr != nil {
		return benchResultRow{}, firstErr
	}

	p50, p95, p99 := weightedLatencyPercentilesUs(workerReservoirs)
	reqs := totalReqs.Load()
	if reqs == 0 {
		return benchResultRow{}, errors.New("measurement phase completed 0 requests")
	}
	docs := reqs * uint64(batchSize)
	secs := elapsed.Seconds()
	reqPerSec := float64(reqs) / secs
	docsPerSec := float64(docs) / secs

	return benchResultRow{
		Dataset:     ds.Name,
		DatasetDocs: ds.Docs,
		DocBytes:    docBytes,
		Connections: numConns,
		Depth:       depth,
		BatchSize:   batchSize,
		DurationSec: secs,
		Requests:    reqs,
		Docs:        docs,
		Errors:      totalErrs.Load(),
		ReqPerSec:   reqPerSec,
		OpsPerSec:   reqPerSec,
		DocsPerSec:  docsPerSec,
		WaveP50Us:   p50,
		WaveP95Us:   p95,
		WaveP99Us:   p99,
	}, nil
}

func splitMix64(state *uint64) uint64 {
	*state += 0x9e3779b97f4a7c15
	z := *state
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	return z ^ (z >> 31)
}

// recordReservoirSample implements Algorithm R reservoir sampling for the
// 1-indexed seen-th observation using a deterministic SplitMix64 PRNG so
// bounded memory retains a uniform sample across the entire measurement window.
func recordReservoirSample(samples []int64, seen uint64, maxSamples int, rng *uint64, val int64) []int64 {
	if len(samples) < maxSamples {
		return append(samples, val)
	}
	if j := splitMix64(rng) % seen; j < uint64(maxSamples) {
		samples[j] = val
	}
	return samples
}

type workerLatencyReservoir struct {
	samples []int64
	waves   uint64
}

type weightedLatencySample struct {
	durNs  int64
	weight float64
}

// weightedLatencyPercentilesUs merges per-worker reservoirs by weighting each
// retained sample by worker.waves / len(worker.samples), avoiding slow-worker
// bias when workers complete different numbers of waves.
func weightedLatencyPercentilesUs(reservoirs []workerLatencyReservoir) (p50, p95, p99 float64) {
	totalSamples := 0
	for _, r := range reservoirs {
		if r.waves > 0 && len(r.samples) > 0 {
			totalSamples += len(r.samples)
		}
	}
	if totalSamples == 0 {
		return 0, 0, 0
	}
	weighted := make([]weightedLatencySample, 0, totalSamples)
	var totalWeight float64
	for _, r := range reservoirs {
		if r.waves == 0 || len(r.samples) == 0 {
			continue
		}
		w := float64(r.waves) / float64(len(r.samples))
		totalWeight += float64(r.waves)
		for _, s := range r.samples {
			weighted = append(weighted, weightedLatencySample{durNs: s, weight: w})
		}
	}
	sort.Slice(weighted, func(i, j int) bool { return weighted[i].durNs < weighted[j].durNs })
	pct := func(q float64) float64 {
		target := q * totalWeight
		var acc float64
		for _, ws := range weighted {
			acc += ws.weight
			if acc >= target {
				return float64(ws.durNs) / 1000.0
			}
		}
		return float64(weighted[len(weighted)-1].durNs) / 1000.0
	}
	return pct(0.50), pct(0.95), pct(0.99)
}

func renderMarkdown(rep benchReport) string {
	var b strings.Builder
	fmt.Fprintf(&b, "# Nativewire Pipelined GetMany TCP Benchmark\n\n")
	fmt.Fprintf(&b, "- Timestamp: `%s`\n", rep.Timestamp)
	fmt.Fprintf(&b, "- Host: `%s/%s` (`%d` logical CPUs)\n", rep.GOOS, rep.GOARCH, rep.NumCPU)
	if rep.Profile != "" || rep.MemtableMode != "" {
		fmt.Fprintf(&b, "- Storage: profile=`%s` memtable_mode=`%s`\n", rep.Profile, rep.MemtableMode)
	}
	fmt.Fprintf(&b, "- Batch size: `%d` docs/req | Warmup: `%.2fs` | Duration: `%.2fs`\n\n", rep.BatchSize, rep.WarmupSec, rep.DurationSec)
	b.WriteString("| Dataset | Docs | Doc B | Conns | Depth | Batch | req/s (ops/s) | docs/s | Wave p50 (µs) | Wave p95 (µs) | Wave p99 (µs) | Errors |\n")
	b.WriteString("|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|\n")
	for _, r := range rep.Rows {
		fmt.Fprintf(&b, "| %s | %d | %d | %d | %d | %d | %.0f | %.0f | %.1f | %.1f | %.1f | %d |\n",
			r.Dataset, r.DatasetDocs, r.DocBytes, r.Connections, r.Depth, r.BatchSize,
			r.ReqPerSec, r.DocsPerSec, r.WaveP50Us, r.WaveP95Us, r.WaveP99Us, r.Errors)
	}
	return b.String()
}

func parseIntCSV(raw string) ([]int, error) {
	parts := strings.Split(raw, ",")
	out := make([]int, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err != nil || v <= 0 {
			return nil, fmt.Errorf("invalid positive integer %q", p)
		}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, errors.New("empty integer list")
	}
	return out, nil
}

func parseDatasets(raw string, padBytes int) ([]datasetSpec, error) {
	parts := strings.Split(raw, ",")
	out := make([]datasetSpec, 0, len(parts))
	for _, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		switch p {
		case "warm_16k":
			out = append(out, datasetSpec{Name: "warm_16k", Docs: 16384, PadBytes: padBytes})
		case "large_64k":
			out = append(out, datasetSpec{Name: "large_64k", Docs: 65536, PadBytes: padBytes})
		default:
			return nil, fmt.Errorf("unknown dataset %q (supported: warm_16k, large_64k)", p)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("empty dataset list")
	}
	return out, nil
}

func splitRawPathComponents(p string) []string {
	vol := filepath.VolumeName(p)
	rest := p[len(vol):]
	parts := strings.FieldsFunc(rest, func(r rune) bool {
		return r == '/' || r == os.PathSeparator
	})
	return parts
}

// canonicalizeOutputPath resolves symlinks component-by-component left-to-right
// before collapsing "..", including dangling final symlinks, so paths like
// "link/../report.json" and dangling symlinks compare accurately.
func canonicalizeOutputPath(p string) (string, error) {
	raw := p
	if !filepath.IsAbs(raw) {
		wd, err := os.Getwd()
		if err != nil {
			return "", err
		}
		if vol := filepath.VolumeName(raw); vol != "" {
			if strings.EqualFold(vol, filepath.VolumeName(wd)) {
				raw = wd + string(os.PathSeparator) + raw[len(vol):]
			} else {
				raw = vol + string(os.PathSeparator) + raw[len(vol):]
			}
		} else if os.PathSeparator == '\\' && len(raw) > 0 && (raw[0] == '\\' || raw[0] == '/') {
			raw = filepath.VolumeName(wd) + raw
		} else {
			raw = wd + string(os.PathSeparator) + raw
		}
	}
	cur := filepath.VolumeName(raw) + string(os.PathSeparator)
	queue := splitRawPathComponents(raw)
	hops := 0
	for len(queue) > 0 {
		comp := queue[0]
		queue = queue[1:]
		if comp == "" || comp == "." {
			continue
		}
		if comp == ".." {
			cur = filepath.Dir(cur)
			continue
		}
		next := filepath.Join(cur, comp)
		if fi, err := os.Lstat(next); err == nil && fi.Mode()&os.ModeSymlink != 0 {
			hops++
			if hops > maxSymlinkHops {
				return "", fmt.Errorf("too many symlinks resolving %q", p)
			}
			target, err := os.Readlink(next)
			if err != nil {
				return "", err
			}
			targetParts := splitRawPathComponents(target)
			if filepath.IsAbs(target) {
				cur = filepath.VolumeName(target) + string(os.PathSeparator)
			}
			queue = append(targetParts, queue...)
			continue
		}
		cur = next
	}
	return filepath.Clean(cur), nil
}

func sameOutputPath(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if fiA, errA := os.Stat(a); errA == nil {
		if fiB, errB := os.Stat(b); errB == nil && os.SameFile(fiA, fiB) {
			return true
		}
	}
	canonA, errA := canonicalizeOutputPath(a)
	canonB, errB := canonicalizeOutputPath(b)
	if errA != nil || errB != nil {
		return filepath.Clean(a) == filepath.Clean(b)
	}
	return canonA == canonB
}

func writeBenchmarkOutputs(jsonPath, mdPath string, jsonBytes, mdBytes []byte) error {
	if sameOutputPath(jsonPath, mdPath) {
		return fmt.Errorf("-json-out and -md-out must not target the same path (%q vs %q)", jsonPath, mdPath)
	}
	if jsonPath != "" {
		if err := writeOutputFile(jsonPath, jsonBytes); err != nil {
			return fmt.Errorf("write json-out: %w", err)
		}
	}
	if mdPath != "" {
		if jsonPath != "" {
			// Re-check at the OS inode level after creating jsonPath to catch
			// case-insensitive filesystem aliases (e.g. macOS APFS) and links.
			if fiJSON, errJ := os.Stat(jsonPath); errJ == nil {
				if fiMD, errM := os.Stat(mdPath); errM == nil && os.SameFile(fiJSON, fiMD) {
					return fmt.Errorf("-json-out and -md-out resolve to the same file (%q vs %q)", jsonPath, mdPath)
				}
			}
		}
		if err := writeOutputFile(mdPath, mdBytes); err != nil {
			return fmt.Errorf("write md-out: %w", err)
		}
	}
	return nil
}

func writeOutputFile(path string, data []byte) error {
	if path == "" {
		return nil
	}
	if dir := filepath.Dir(path); dir != "" && dir != "." {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
	}
	return os.WriteFile(path, data, 0o644)
}

func main() {
	datasetsFlag := flag.String("datasets", "warm_16k,large_64k", "Comma-separated datasets (warm_16k,large_64k)")
	depthsFlag := flag.String("depths", "1,8,16,32", "Comma-separated client pipeline depths")
	connsFlag := flag.String("conns", "1,16", "Comma-separated TCP connection counts")
	batchSizeFlag := flag.Int("batch-size", 1, "Document IDs per CommandGetMany request (default 1 matches PR #198)")
	docPadFlag := flag.Int("doc-pad-bytes", 994, "Padding bytes per document (1,024 B total JSON doc at 994)")
	durationFlag := flag.Duration("duration", 3*time.Second, "Measurement duration per (dataset, conns, depth) case")
	warmupFlag := flag.Duration("warmup", 500*time.Millisecond, "Warmup duration per case")
	jsonOutFlag := flag.String("json-out", "", "Optional path to write structured JSON report")
	mdOutFlag := flag.String("md-out", "", "Optional path to write Markdown report")
	flag.Parse()

	datasets, err := parseDatasets(*datasetsFlag, *docPadFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid -datasets: %v\n", err)
		os.Exit(2)
	}
	depths, err := parseIntCSV(*depthsFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid -depths: %v\n", err)
		os.Exit(2)
	}
	conns, err := parseIntCSV(*connsFlag)
	if err != nil {
		fmt.Fprintf(os.Stderr, "invalid -conns: %v\n", err)
		os.Exit(2)
	}

	if sameOutputPath(*jsonOutFlag, *mdOutFlag) {
		fmt.Fprintf(os.Stderr, "invalid output flags: -json-out and -md-out must not target the same path (%q vs %q)\n", *jsonOutFlag, *mdOutFlag)
		os.Exit(2)
	}

	cfg := benchConfig{
		Datasets:    datasets,
		Depths:      depths,
		Conns:       conns,
		BatchSize:   *batchSizeFlag,
		Duration:    *durationFlag,
		Warmup:      *warmupFlag,
		JSONOut:     *jsonOutFlag,
		MarkdownOut: *mdOutFlag,
	}
	rep, err := runBenchmark(cfg)
	if err != nil {
		fmt.Fprintf(os.Stderr, "benchmark failed: %v\n", err)
		os.Exit(1)
	}

	md := renderMarkdown(rep)
	if _, err := fmt.Print(md); err != nil {
		fmt.Fprintf(os.Stderr, "write stdout: %v\n", err)
		os.Exit(1)
	}

	var rawJSON []byte
	if cfg.JSONOut != "" {
		var err error
		rawJSON, err = json.MarshalIndent(rep, "", "  ")
		if err != nil {
			fmt.Fprintf(os.Stderr, "marshal json: %v\n", err)
			os.Exit(1)
		}
		rawJSON = append(rawJSON, '\n')
	}
	if err := writeBenchmarkOutputs(cfg.JSONOut, cfg.MarkdownOut, rawJSON, []byte(md)); err != nil {
		fmt.Fprintf(os.Stderr, "%v\n", err)
		os.Exit(1)
	}
}
