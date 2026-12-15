package shared

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
)

// WALRecordType distinguishes Raft/Safekeeper record payloads in GroupWAL.
type WALRecordType uint8

const (
	WALRecordHardState     WALRecordType = 1
	WALRecordEntries       WALRecordType = 2
	WALRecordSnapshot      WALRecordType = 3
	WALRecordFrame         WALRecordType = 4
	WALRecordLocalSnapshot WALRecordType = 5
)

// WALRecord is a single durability record belonging to GroupID.
type WALRecord struct {
	GroupID uint64
	Type    WALRecordType
	Payload []byte
}

type walBatchReq struct {
	framed []byte
	done   chan error
}

// GroupWAL is a crash-safe, CRC32-checksummed, shared group-commit WAL per node.
// Multiple concurrent Raft groups submit WAL appends that are coalesced by a
// single writer goroutine into one write + one fsync per batch.
type GroupWAL struct {
	path            string
	fsync           bool
	maxPayloadBytes int

	mu       sync.Mutex
	file     *os.File
	writeFn  func([]byte) (int, error)
	syncFn   func() error
	closed   bool
	writeErr error
	queue    []*walBatchReq
	notify   chan struct{}
	stopCh   chan struct{}
	wg       sync.WaitGroup

	fsyncCount   atomic.Int64
	bytesWritten atomic.Int64
	batches      atomic.Int64
}

const (
	walFrameHeaderSize = 4 + 4 + 8 + 1 // totalLen + crc32 + groupID + recType
	// MaxWALRecordPayloadBytes is the maximum payload size accepted by both
	// GroupWAL.Append and WAL crash recovery replay (128 MiB, inclusive).
	MaxWALRecordPayloadBytes = 128 << 20
)

// OpenGroupWAL opens (or creates) wal.log inside dir, validates & replays all
// intact CRC32-checked records, truncates any torn tail, and starts the single
// group-commit writer goroutine.
func OpenGroupWAL(dir string, fsync bool) (*GroupWAL, []WALRecord, error) {
	return openGroupWAL(dir, fsync, replayWALFile)
}

func openGroupWAL(dir string, fsync bool, replayFn func(*os.File) ([]WALRecord, int64, error)) (*GroupWAL, []WALRecord, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, nil, err
	}
	walPath := filepath.Join(dir, "wal.log")
	f, err := os.OpenFile(walPath, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, nil, fmt.Errorf("shared wal: open %q: %w", walPath, err)
	}

	recovered, validOffset, err := replayFn(f)
	if err != nil {
		_ = f.Close()
		return nil, nil, err
	}
	if err := f.Truncate(validOffset); err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("shared wal: truncate tail to %d: %w", validOffset, err)
	}
	if _, err := f.Seek(validOffset, io.SeekStart); err != nil {
		_ = f.Close()
		return nil, nil, fmt.Errorf("shared wal: seek to %d: %w", validOffset, err)
	}

	w := &GroupWAL{
		path:            walPath,
		fsync:           fsync,
		maxPayloadBytes: MaxWALRecordPayloadBytes,
		file:            f,
		writeFn:         f.Write,
		syncFn:          f.Sync,
		notify:          make(chan struct{}, 1),
		stopCh:          make(chan struct{}),
	}
	w.wg.Add(1)
	go w.writerLoop()
	return w, recovered, nil
}

func replayWALFile(f *os.File) ([]WALRecord, int64, error) {
	if _, err := f.Seek(0, io.SeekStart); err != nil {
		return nil, 0, err
	}
	return replayWALReader(f)
}

func replayWALReader(r io.Reader) ([]WALRecord, int64, error) {
	return replayWALReaderWithLimit(r, MaxWALRecordPayloadBytes)
}

func replayWALReaderWithLimit(r io.Reader, maxPayloadBytes int) ([]WALRecord, int64, error) {
	if maxPayloadBytes <= 0 {
		maxPayloadBytes = MaxWALRecordPayloadBytes
	}
	var (
		records []WALRecord
		offset  int64
		hdr     [walFrameHeaderSize]byte
	)
	for {
		n, err := io.ReadFull(r, hdr[:])
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			// Clean EOF or torn tail header from crash: stop at last valid offset.
			break
		}
		if err != nil {
			return nil, offset, fmt.Errorf("shared wal: read header at %d: %w", offset, err)
		}
		if n != walFrameHeaderSize {
			break
		}

		payloadLen := binary.BigEndian.Uint32(hdr[0:4])
		wantCRC := binary.BigEndian.Uint32(hdr[4:8])
		groupID := binary.BigEndian.Uint64(hdr[8:16])
		recType := WALRecordType(hdr[16])
		if int64(payloadLen) > int64(maxPayloadBytes) {
			return nil, offset, fmt.Errorf("shared wal: corrupt frame length %d at offset %d (max %d)", payloadLen, offset, maxPayloadBytes)
		}
		payload := make([]byte, payloadLen)
		if payloadLen > 0 {
			if _, err := io.ReadFull(r, payload); err != nil {
				if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
					// Torn tail payload from crash: stop at last valid offset.
					break
				}
				return nil, offset, fmt.Errorf("shared wal: read payload at %d: %w", offset, err)
			}
		}
		h := crc32.NewIEEE()
		_, _ = h.Write(hdr[8:17])
		_, _ = h.Write(payload)
		if gotCRC := h.Sum32(); gotCRC != wantCRC {
			return nil, offset, fmt.Errorf("shared wal: crc mismatch at offset %d (got 0x%08x want 0x%08x)", offset, gotCRC, wantCRC)
		}
		records = append(records, WALRecord{
			GroupID: groupID,
			Type:    recType,
			Payload: payload,
		})
		offset += int64(walFrameHeaderSize) + int64(payloadLen)
	}
	return records, offset, nil
}

// Append validates record sizes, synchronously encodes immutable framed bytes,
// submits them to the group-commit writer, and blocks until they are durably
// written (and fsynced if enabled) or ctx is cancelled.
func (w *GroupWAL) Append(ctx context.Context, records []WALRecord) error {
	if len(records) == 0 {
		return nil
	}
	limit := w.maxPayloadBytes
	if limit <= 0 {
		limit = MaxWALRecordPayloadBytes
	}
	total := 0
	for i, rec := range records {
		if len(rec.Payload) > limit {
			return fmt.Errorf("shared wal: record %d payload length %d exceeds max %d bytes", i, len(rec.Payload), limit)
		}
		total += walFrameHeaderSize + len(rec.Payload)
	}

	// Synchronously encode immutable framed bytes BEFORE enqueueing so caller
	// reuse of records/Payload after ctx cancellation can never race with the
	// background writer goroutine.
	framed := make([]byte, total)
	off := 0
	for _, rec := range records {
		need := walFrameHeaderSize + len(rec.Payload)
		frame := framed[off : off+need]
		binary.BigEndian.PutUint32(frame[0:4], uint32(len(rec.Payload)))
		binary.BigEndian.PutUint64(frame[8:16], rec.GroupID)
		frame[16] = byte(rec.Type)
		copy(frame[17:], rec.Payload)
		crc := crc32.ChecksumIEEE(frame[8:])
		binary.BigEndian.PutUint32(frame[4:8], crc)
		off += need
	}

	req := &walBatchReq{
		framed: framed,
		done:   make(chan error, 1),
	}

	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return errors.New("shared wal: closed")
	}
	if w.writeErr != nil {
		err := w.writeErr
		w.mu.Unlock()
		return err
	}
	w.queue = append(w.queue, req)
	w.mu.Unlock()

	select {
	case w.notify <- struct{}{}:
	default:
	}

	select {
	case err := <-req.done:
		return err
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (w *GroupWAL) writerLoop() {
	defer w.wg.Done()
	var buf []byte
	for {
		select {
		case <-w.stopCh:
			w.flushPending(&buf, errors.New("shared wal: closed"))
			return
		case <-w.notify:
			w.flushPending(&buf, nil)
		}
	}
}

func (w *GroupWAL) flushPending(buf *[]byte, abortErr error) {
	for {
		w.mu.Lock()
		if len(w.queue) == 0 {
			w.mu.Unlock()
			return
		}
		batch := w.queue
		w.queue = nil
		latchedErr := w.writeErr
		writeFn := w.writeFn
		syncFn := w.syncFn
		w.mu.Unlock()

		if latchedErr != nil {
			for _, req := range batch {
				req.done <- latchedErr
			}
			return
		}
		if abortErr != nil {
			for _, req := range batch {
				req.done <- abortErr
			}
			return
		}

		// Coalesce pre-encoded immutable frames into a single contiguous write buffer.
		*buf = (*buf)[:0]
		for _, req := range batch {
			*buf = append(*buf, req.framed...)
		}

		var err error
		if len(*buf) > 0 {
			if _, werr := writeFn(*buf); werr != nil {
				err = werr
			} else {
				w.bytesWritten.Add(int64(len(*buf)))
				if w.fsync {
					if serr := syncFn(); serr != nil {
						err = serr
					} else {
						w.fsyncCount.Add(1)
					}
				}
			}
			w.batches.Add(1)
		}
		if err != nil {
			// Latch the WAL I/O failure so no subsequent Append can ever land
			// behind a torn/partial write on disk!
			w.mu.Lock()
			if w.writeErr == nil {
				w.writeErr = err
			}
			latched := w.writeErr
			extra := w.queue
			w.queue = nil
			w.mu.Unlock()
			for _, req := range batch {
				req.done <- latched
			}
			for _, req := range extra {
				req.done <- latched
			}
			return
		}
		for _, req := range batch {
			req.done <- nil
		}
	}
}

// FSyncCount returns the total number of fsync syscalls executed by this WAL.
func (w *GroupWAL) FSyncCount() int64 { return w.fsyncCount.Load() }

// BytesWritten returns the total framed bytes appended to this WAL.
func (w *GroupWAL) BytesWritten() int64 { return w.bytesWritten.Load() }

// BatchCount returns the total number of group-commit batches flushed.
func (w *GroupWAL) BatchCount() int64 { return w.batches.Load() }

// Close stops the writer goroutine, aborts any queued writes, and closes the file.
func (w *GroupWAL) Close() error {
	w.mu.Lock()
	if w.closed {
		w.mu.Unlock()
		return nil
	}
	w.closed = true
	close(w.stopCh)
	w.mu.Unlock()

	w.wg.Wait()
	return w.file.Close()
}
