package shared

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

func TestGroupWAL_GroupCommitAndCrashRecovery(t *testing.T) {
	dir := t.TempDir()
	wal, recovered, err := OpenGroupWAL(dir, true)
	if err != nil {
		t.Fatalf("OpenGroupWAL fresh: %v", err)
	}
	if len(recovered) != 0 {
		t.Fatalf("expected 0 recovered records, got %d", len(recovered))
	}

	const workers = 16
	const perWorker = 8
	var wg sync.WaitGroup
	for w := 0; w < workers; w++ {
		gid := uint64(w + 1)
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				rec := WALRecord{
					GroupID: gid,
					Type:    WALRecordEntries,
					Payload: []byte("entry-payload"),
				}
				if err := wal.Append(context.Background(), []WALRecord{rec}); err != nil {
					t.Errorf("Append: %v", err)
					return
				}
			}
		}()
	}
	wg.Wait()

	fsyncs := wal.FSyncCount()
	totalRecs := workers * perWorker
	if fsyncs == 0 {
		t.Fatal("expected at least 1 fsync with fsync=true")
	}
	// Group commit should coalesce concurrent callers into fewer fsyncs than total ops.
	if fsyncs > int64(totalRecs) {
		t.Fatalf("fsyncs=%d exceeded totalRecs=%d", fsyncs, totalRecs)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Simulate a torn crash write at the tail of wal.log.
	f, err := os.OpenFile(filepath.Join(dir, "wal.log"), os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = f.Write([]byte{0x00, 0x00, 0x10, 0x00, 0xde, 0xad, 0xbe})
	_ = f.Close()

	// Reopen and verify all committed records recover intact and tail is truncated.
	wal2, recovered2, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL reopen: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	if len(recovered2) != totalRecs {
		t.Fatalf("expected %d recovered records, got %d", totalRecs, len(recovered2))
	}
	for _, r := range recovered2 {
		if r.Type != WALRecordEntries || !bytes.Equal(r.Payload, []byte("entry-payload")) {
			t.Fatalf("unexpected recovered record: %+v", r)
		}
	}
}

type failAfterNReader struct {
	data    []byte
	pos     int
	failAt  int
	failErr error
}

func (r *failAfterNReader) Read(p []byte) (int, error) {
	if r.pos >= r.failAt {
		return 0, r.failErr
	}
	avail := r.failAt - r.pos
	if len(p) > avail {
		p = p[:avail]
	}
	if r.pos >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.pos:])
	r.pos += n
	return n, nil
}

func TestGroupWAL_NonEOFPayloadReadErrorPreservesWAL(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL: %v", err)
	}
	if err := wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("first-record-payload")},
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("second-record-payload-longer")},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	walPath := filepath.Join(dir, "wal.log")
	origBytes, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	firstFrameLen := walFrameHeaderSize + len("first-record-payload") + walFrameTrailerSize
	// Fail mid-way through the second frame's payload with a non-EOF I/O error.
	failAt := firstFrameLen + walFrameHeaderSize + 5
	eio := errors.New("simulated EIO")

	_, _, err = openGroupWAL(dir, false, func(f *os.File) ([]WALRecord, int64, error) {
		raw, rerr := io.ReadAll(f)
		if rerr != nil {
			return nil, 0, rerr
		}
		return replayWALReader(&failAfterNReader{data: raw, failAt: failAt, failErr: eio})
	})
	if !errors.Is(err, eio) {
		t.Fatalf("expected non-EOF payload read error %v to propagate, got %v", eio, err)
	}

	// Verify wal.log was NOT truncated on disk!
	afterBytes, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile after failed replay: %v", err)
	}
	if !bytes.Equal(origBytes, afterBytes) {
		t.Fatalf("WAL file was modified/truncated on non-EOF error: orig=%d after=%d", len(origBytes), len(afterBytes))
	}

	// Reopening cleanly recovers both intact records.
	wal2, recs, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL clean reopen: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	if len(recs) != 2 {
		t.Fatalf("expected 2 intact WAL records preserved, got %d", len(recs))
	}
}

func TestGroupWAL_AppendRejectsOversizedPayload(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL: %v", err)
	}
	wal.maxPayloadBytes = 64

	// Exact boundary (len == limit) must succeed.
	atLimit := bytes.Repeat([]byte("a"), 64)
	if err := wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: atLimit},
	}); err != nil {
		t.Fatalf("expected payload at exact limit (64 bytes) to succeed, got: %v", err)
	}
	writtenBefore := wal.BytesWritten()
	batchesBefore := wal.BatchCount()

	// Exceeding limit (len == limit + 1) must be rejected before enqueueing/writing.
	overLimit := bytes.Repeat([]byte("b"), 65)
	err = wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: overLimit},
	})
	if err == nil || !strings.Contains(err.Error(), "exceeds max") {
		t.Fatalf("expected oversized payload error, got: %v", err)
	}
	if wal.BytesWritten() != writtenBefore || wal.BatchCount() != batchesBefore {
		t.Fatalf("oversized Append mutated WAL stats: bytes %d->%d batches %d->%d",
			writtenBefore, wal.BytesWritten(), batchesBefore, wal.BatchCount())
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Verify replay with the same limit recovers the 64-byte record cleanly.
	raw, err := os.ReadFile(filepath.Join(dir, "wal.log"))
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	recs, validOff, err := replayWALReaderWithLimit(bytes.NewReader(raw), 64)
	if err != nil {
		t.Fatalf("replayWALReaderWithLimit: %v", err)
	}
	if len(recs) != 1 || !bytes.Equal(recs[0].Payload, atLimit) || validOff != int64(len(raw)) {
		t.Fatalf("unexpected replay result: recs=%d validOff=%d fileLen=%d", len(recs), validOff, len(raw))
	}
}

func TestGroupWAL_InteriorCorruptionReturnsErrorWithoutTruncating(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL: %v", err)
	}
	if err := wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("rec-1-valid")},
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("rec-2-middle")},
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("rec-3-valid-tail")},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	walPath := filepath.Join(dir, "wal.log")
	origBytes, err := os.ReadFile(walPath)
	if err != nil {
		t.Fatalf("ReadFile: %v", err)
	}
	rec1Len := walFrameHeaderSize + len("rec-1-valid") + walFrameTrailerSize

	// 1. Corrupt a payload byte in record #2 (CRC mismatch) followed by valid record #3.
	crcCorrupt := append([]byte(nil), origBytes...)
	crcCorrupt[rec1Len+walFrameHeaderSize+2] ^= 0xff
	if err := os.WriteFile(walPath, crcCorrupt, 0o644); err != nil {
		t.Fatalf("WriteFile crcCorrupt: %v", err)
	}
	_, _, err = OpenGroupWAL(dir, false)
	if err == nil || !strings.Contains(err.Error(), "crc mismatch") {
		t.Fatalf("expected CRC mismatch hard error on interior corruption, got: %v", err)
	}
	afterCRC, err := os.ReadFile(walPath)
	if err != nil || !bytes.Equal(afterCRC, crcCorrupt) {
		t.Fatalf("WAL file was truncated/modified on CRC mismatch: err=%v len=%d want=%d", err, len(afterCRC), len(crcCorrupt))
	}

	// 2. Corrupt record #2's length header to exceed MaxWALRecordPayloadBytes.
	lenCorrupt := append([]byte(nil), origBytes...)
	binary.BigEndian.PutUint32(lenCorrupt[rec1Len:rec1Len+4], uint32(MaxWALRecordPayloadBytes+1))
	if err := os.WriteFile(walPath, lenCorrupt, 0o644); err != nil {
		t.Fatalf("WriteFile lenCorrupt: %v", err)
	}
	_, _, err = OpenGroupWAL(dir, false)
	if err == nil || !strings.Contains(err.Error(), "corrupt frame length") {
		t.Fatalf("expected corrupt frame length hard error, got: %v", err)
	}
	afterLen, err := os.ReadFile(walPath)
	if err != nil || !bytes.Equal(afterLen, lenCorrupt) {
		t.Fatalf("WAL file was truncated/modified on corrupt frame length: err=%v len=%d want=%d", err, len(afterLen), len(lenCorrupt))
	}

	// 3. Corrupt record #2's length header to exceed remaining file size while
	//    staying < MaxWALRecordPayloadBytes: header CRC32C MUST catch it
	//    immediately and fail closed WITHOUT triggering torn-tail truncation!
	lenPastEOF := append([]byte(nil), origBytes...)
	binary.BigEndian.PutUint32(lenPastEOF[rec1Len:rec1Len+4], uint32(len(origBytes)+1024))
	if err := os.WriteFile(walPath, lenPastEOF, 0o644); err != nil {
		t.Fatalf("WriteFile lenPastEOF: %v", err)
	}
	_, _, err = OpenGroupWAL(dir, false)
	if err == nil || !strings.Contains(err.Error(), "header crc mismatch") {
		t.Fatalf("expected header crc mismatch on interior length corruption past EOF, got: %v", err)
	}
	afterPastEOF, err := os.ReadFile(walPath)
	if err != nil || !bytes.Equal(afterPastEOF, lenPastEOF) {
		t.Fatalf("WAL file was truncated/modified on interior length corruption: err=%v len=%d want=%d", err, len(afterPastEOF), len(lenPastEOF))
	}
}

func TestGroupWAL_AppendEncodesBeforeEnqueueNoRaceOnCancel(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL: %v", err)
	}
	payload := []byte("immutable-payload-contents")
	cctx, cancel := context.WithCancel(context.Background())
	cancel()
	// Append may return context.Canceled immediately while the background writer
	// flushes the enqueued frame; mutating payload immediately must not race or
	// corrupt the CRC/contents written to disk!
	_ = wal.Append(cctx, []WALRecord{{GroupID: 1, Type: WALRecordEntries, Payload: payload}})
	for i := range payload {
		payload[i] = 'Z'
	}
	// Follow with a synchronous append so the writer drains completely before Close.
	if err := wal.Append(context.Background(), []WALRecord{{GroupID: 1, Type: WALRecordEntries, Payload: []byte("sync-tail")}}); err != nil {
		t.Fatalf("sync Append: %v", err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	wal2, recs, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL reopen (corrupt frame if payload mutated during write!): %v", err)
	}
	defer func() { _ = wal2.Close() }()
	if len(recs) != 2 || string(recs[0].Payload) != "immutable-payload-contents" || string(recs[1].Payload) != "sync-tail" {
		t.Fatalf("unexpected recovered records after caller mutated slice: %+v", recs)
	}
}

func TestGroupWAL_WriteErrorLatchesAndBlocksSubsequentAppends(t *testing.T) {
	dir := t.TempDir()
	wal, _, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL: %v", err)
	}
	if err := wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("committed-before-io-err")},
	}); err != nil {
		t.Fatalf("Append 1: %v", err)
	}

	// Simulate a partial/torn write followed by an OS write error.
	simErr := errors.New("simulated ENOSPC after partial write")
	wal.mu.Lock()
	realWrite := wal.file.Write
	wal.writeFn = func(p []byte) (int, error) {
		// Write only 6 bytes (torn frame prefix) then return I/O error!
		n, _ := realWrite(p[:6])
		return n, simErr
	}
	wal.mu.Unlock()

	err = wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("partial-failed-record")},
	})
	if !errors.Is(err, simErr) {
		t.Fatalf("expected simulated write error %v, got %v", simErr, err)
	}

	// Restore underlying writeFn to healthy file.Write: the latched writeErr
	// MUST STILL reject any subsequent Append so no frame lands behind the torn write!
	wal.mu.Lock()
	wal.writeFn = realWrite
	wal.mu.Unlock()

	err = wal.Append(context.Background(), []WALRecord{
		{GroupID: 1, Type: WALRecordEntries, Payload: []byte("must-not-append-after-partial")},
	})
	if !errors.Is(err, simErr) {
		t.Fatalf("expected latched write error %v on subsequent Append, got %v", simErr, err)
	}
	if err := wal.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	// Reopen: the 6-byte torn tail truncates cleanly and record #1 recovers intact
	// (would have failed with interior corruption if record #3 had landed after it!).
	wal2, recs, err := OpenGroupWAL(dir, false)
	if err != nil {
		t.Fatalf("OpenGroupWAL after latched write error: %v", err)
	}
	defer func() { _ = wal2.Close() }()
	if len(recs) != 1 || string(recs[0].Payload) != "committed-before-io-err" {
		t.Fatalf("unexpected recovered records: %+v", recs)
	}
}
