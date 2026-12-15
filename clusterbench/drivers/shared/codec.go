// Package shared provides common KV codecs, partition-prefixed TreeDB helpers,
// a shared group-commit WAL, and treedb.dev/objstore snapshot helpers reused
// across clusterbench drivers.
package shared

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"unicode/utf8"

	treedb "treedb.dev"

	"github.com/tree-db/treedb-bench/clusterbench"
)

// CmdOp identifies a replicated KV mutation executed atomically inside a
// partition's state machine.
type CmdOp uint8

const (
	CmdPut       CmdOp = 1
	CmdDelete    CmdOp = 2
	CmdCAS       CmdOp = 3
	CmdTxnAppend CmdOp = 4
)

// Command represents a single partition-scoped KV mutation.
//   - CmdPut: Key, Val
//   - CmdDelete: Key
//   - CmdCAS: Key, ExpectedExists, ExpectedVal, Val (newVal)
//   - CmdTxnAppend: TxnOps (Elle list-append micro-ops)
type Command struct {
	Op             CmdOp
	Partition      uint64
	Key            []byte
	Val            []byte
	ExpectedExists bool
	ExpectedVal    []byte
	TxnOps         []clusterbench.TxnAppendOp
}

// CommandResult carries the atomic execution result of CmdCAS or CmdTxnAppend.
type CommandResult struct {
	CASSwapped   bool
	ActualVal    []byte
	ActualExists bool
	TxnResults   []clusterbench.TxnAppendOp
}

// EncodeCommand encodes a single KV Command into a compact binary frame.
func EncodeCommand(cmd Command) []byte {
	switch cmd.Op {
	case CmdPut, CmdDelete:
		buf := make([]byte, 1+8+4+4+len(cmd.Key)+len(cmd.Val))
		buf[0] = byte(cmd.Op)
		binary.BigEndian.PutUint64(buf[1:9], cmd.Partition)
		binary.BigEndian.PutUint32(buf[9:13], uint32(len(cmd.Key)))
		binary.BigEndian.PutUint32(buf[13:17], uint32(len(cmd.Val)))
		copy(buf[17:17+len(cmd.Key)], cmd.Key)
		copy(buf[17+len(cmd.Key):], cmd.Val)
		return buf
	case CmdCAS:
		buf := make([]byte, 1+8+1+4+4+4+len(cmd.Key)+len(cmd.ExpectedVal)+len(cmd.Val))
		buf[0] = byte(CmdCAS)
		binary.BigEndian.PutUint64(buf[1:9], cmd.Partition)
		if cmd.ExpectedExists {
			buf[9] = 1
		}
		binary.BigEndian.PutUint32(buf[10:14], uint32(len(cmd.Key)))
		binary.BigEndian.PutUint32(buf[14:18], uint32(len(cmd.ExpectedVal)))
		binary.BigEndian.PutUint32(buf[18:22], uint32(len(cmd.Val)))
		off := 22
		copy(buf[off:off+len(cmd.Key)], cmd.Key)
		off += len(cmd.Key)
		copy(buf[off:off+len(cmd.ExpectedVal)], cmd.ExpectedVal)
		off += len(cmd.ExpectedVal)
		copy(buf[off:], cmd.Val)
		return buf
	case CmdTxnAppend:
		rawOps, _ := json.Marshal(cmd.TxnOps)
		buf := make([]byte, 1+8+4+len(rawOps))
		buf[0] = byte(CmdTxnAppend)
		binary.BigEndian.PutUint64(buf[1:9], cmd.Partition)
		binary.BigEndian.PutUint32(buf[9:13], uint32(len(rawOps)))
		copy(buf[13:], rawOps)
		return buf
	default:
		return nil
	}
}

// DecodeCommand decodes a binary Command frame created by EncodeCommand.
func DecodeCommand(raw []byte) (Command, error) {
	if len(raw) < 9 {
		return Command{}, errors.New("shared: truncated command frame")
	}
	op := CmdOp(raw[0])
	part := binary.BigEndian.Uint64(raw[1:9])
	switch op {
	case CmdPut, CmdDelete:
		if len(raw) < 17 {
			return Command{}, errors.New("shared: truncated put/delete command")
		}
		klen := binary.BigEndian.Uint32(raw[9:13])
		vlen := binary.BigEndian.Uint32(raw[13:17])
		if int64(len(raw)) != 17+int64(klen)+int64(vlen) {
			return Command{}, fmt.Errorf("shared: corrupt command length: got %d want %d", len(raw), 17+int64(klen)+int64(vlen))
		}
		k := make([]byte, klen)
		copy(k, raw[17:17+klen])
		var v []byte
		if vlen > 0 {
			v = make([]byte, vlen)
			copy(v, raw[17+klen:17+klen+vlen])
		}
		return Command{Op: op, Partition: part, Key: k, Val: v}, nil

	case CmdCAS:
		if len(raw) < 22 {
			return Command{}, errors.New("shared: truncated CAS command")
		}
		expExists := raw[9] != 0
		klen := binary.BigEndian.Uint32(raw[10:14])
		elen := binary.BigEndian.Uint32(raw[14:18])
		vlen := binary.BigEndian.Uint32(raw[18:22])
		if int64(len(raw)) != 22+int64(klen)+int64(elen)+int64(vlen) {
			return Command{}, errors.New("shared: corrupt CAS command length")
		}
		off := 22
		k := append([]byte(nil), raw[off:off+int(klen)]...)
		off += int(klen)
		var ev []byte
		if elen > 0 {
			ev = append([]byte(nil), raw[off:off+int(elen)]...)
		}
		off += int(elen)
		var v []byte
		if vlen > 0 {
			v = append([]byte(nil), raw[off:off+int(vlen)]...)
		}
		return Command{
			Op:             CmdCAS,
			Partition:      part,
			Key:            k,
			ExpectedExists: expExists,
			ExpectedVal:    ev,
			Val:            v,
		}, nil

	case CmdTxnAppend:
		if len(raw) < 13 {
			return Command{}, errors.New("shared: truncated TxnAppend command")
		}
		n := binary.BigEndian.Uint32(raw[9:13])
		if int64(len(raw)) != 13+int64(n) {
			return Command{}, errors.New("shared: corrupt TxnAppend length")
		}
		var ops []clusterbench.TxnAppendOp
		if err := json.Unmarshal(raw[13:], &ops); err != nil {
			return Command{}, fmt.Errorf("shared: decode TxnAppend: %w", err)
		}
		return Command{Op: CmdTxnAppend, Partition: part, TxnOps: ops}, nil

	default:
		return Command{}, fmt.Errorf("shared: unknown command op %d", op)
	}
}

// EncodeCommandBatch encodes multiple commands into a single length-prefixed payload.
func EncodeCommandBatch(cmds []Command) []byte {
	enc := make([][]byte, len(cmds))
	total := 4
	for i, c := range cmds {
		b := EncodeCommand(c)
		enc[i] = b
		total += 4 + len(b)
	}
	buf := make([]byte, total)
	binary.BigEndian.PutUint32(buf[0:4], uint32(len(cmds)))
	off := 4
	for _, b := range enc {
		binary.BigEndian.PutUint32(buf[off:off+4], uint32(len(b)))
		off += 4
		copy(buf[off:off+len(b)], b)
		off += len(b)
	}
	return buf
}

// DecodeCommandBatch decodes a batch encoded by EncodeCommandBatch.
func DecodeCommandBatch(raw []byte) ([]Command, error) {
	if len(raw) < 4 {
		return nil, errors.New("shared: truncated command batch")
	}
	count := int(binary.BigEndian.Uint32(raw[0:4]))
	cmds := make([]Command, 0, count)
	off := 4
	for i := 0; i < count; i++ {
		if off+4 > len(raw) {
			return nil, errors.New("shared: truncated batch item length")
		}
		n := int(binary.BigEndian.Uint32(raw[off : off+4]))
		off += 4
		if off+n > len(raw) {
			return nil, errors.New("shared: truncated batch item body")
		}
		c, err := DecodeCommand(raw[off : off+n])
		if err != nil {
			return nil, err
		}
		cmds = append(cmds, c)
		off += n
	}
	return cmds, nil
}

const (
	dataNamespaceByte byte = 'd'
	metaNamespaceByte byte = 'm'
)

// PartitionKey prefixes userKey with the 9-byte partition namespace:
// ['d'][8B big-endian partition][userKey].
func PartitionKey(partition uint64, userKey []byte) []byte {
	out := make([]byte, 9+len(userKey))
	out[0] = dataNamespaceByte
	binary.BigEndian.PutUint64(out[1:9], partition)
	copy(out[9:], userKey)
	return out
}

// PartitionRange returns the half-open [start, end) key bounds covering all
// data keys belonging to partition.
func PartitionRange(partition uint64) (start, end []byte) {
	start = make([]byte, 9)
	start[0] = dataNamespaceByte
	binary.BigEndian.PutUint64(start[1:9], partition)

	end = make([]byte, 9)
	if partition == ^uint64(0) {
		end[0] = dataNamespaceByte + 1
	} else {
		end[0] = dataNamespaceByte
		binary.BigEndian.PutUint64(end[1:9], partition+1)
	}
	return start, end
}

// MetaKey returns a metadata key scoped under the 'm' namespace so it never
// collides with user partition data.
func MetaKey(name string, partition uint64) []byte {
	out := make([]byte, 1+len(name)+1+8)
	out[0] = metaNamespaceByte
	copy(out[1:], name)
	out[1+len(name)] = '/'
	binary.BigEndian.PutUint64(out[2+len(name):], partition)
	return out
}

// OpenTreeDB opens a compact embedded TreeDB instance suitable for replicated
// node storage where consensus/WAL already handles durability (ProfileNoWALFast).
// Set durable=true when the TreeDB instance itself should run command-WAL durability.
func OpenTreeDB(dir string, durable bool) (*treedb.DB, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return nil, err
	}
	profile := treedb.ProfileNoWALFast
	if durable {
		profile = treedb.ProfileCommandWALDurable
	}
	opts := treedb.OptionsForEmbedded(profile, dir)
	opts.IndexOuterLeavesInValueLog = true
	opts.ValueLog.PointerThreshold = 256
	opts.BackgroundIndexVacuumInterval = -1
	opts.BackgroundCheckpointInterval = -1
	return treedb.Open(opts)
}

// TreeDBGet looks up key in db against a single point-in-time snapshot and
// distinguishes missing keys from present empty values accurately without
// racing against concurrent insertions.
func TreeDBGet(db *treedb.DB, key []byte) ([]byte, bool, error) {
	if db == nil {
		return nil, false, fmt.Errorf("%w: %w", clusterbench.ErrClosed, treedb.ErrClosed)
	}
	snap := db.AcquireSnapshot()
	if snap == nil {
		return nil, false, fmt.Errorf("%w: %w", clusterbench.ErrClosed, treedb.ErrClosed)
	}
	defer func() { _ = snap.Close() }()

	val, err := snap.Get(key)
	if err != nil {
		if errors.Is(err, treedb.ErrKeyNotFound) {
			return nil, false, nil
		}
		return nil, false, err
	}
	if val != nil {
		return val, true, nil
	}
	// Defensive fallback in case a snapshot implementation returns (nil, nil)
	// for either a missing key or a present empty value: query existence against
	// the exact same snapshot so concurrent writes cannot interleave.
	has, err := snap.Has(key)
	if err != nil {
		return nil, false, err
	}
	if !has {
		return nil, false, nil
	}
	return []byte{}, true, nil
}

// ApplyCommandWithResult executes cmd atomically against db (must be called on
// the serialized state-machine apply path) and returns the CAS/Txn result.
func ApplyCommandWithResult(db *treedb.DB, cmd Command) (CommandResult, error) {
	return ApplyCommandWithMeta(db, cmd, nil, nil)
}

// ApplyCommandWithMeta executes cmd against db and, when metaKey is non-empty,
// writes metaKey=metaVal in the exact same atomic treedb.Batch so persisted
// applied indices stay crash-consistent with non-idempotent mutations such as
// TxnAppend.
func ApplyCommandWithMeta(db *treedb.DB, cmd Command, metaKey, metaVal []byte) (CommandResult, error) {
	switch cmd.Op {
	case CmdPut:
		val := cmd.Val
		if val == nil {
			val = []byte{}
		}
		if len(metaKey) == 0 {
			return CommandResult{}, db.Set(PartitionKey(cmd.Partition, cmd.Key), val)
		}
		b := db.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Set(PartitionKey(cmd.Partition, cmd.Key), val); err != nil {
			return CommandResult{}, err
		}
		if err := b.Set(metaKey, metaVal); err != nil {
			return CommandResult{}, err
		}
		return CommandResult{}, b.Write()

	case CmdDelete:
		if len(metaKey) == 0 {
			return CommandResult{}, db.Delete(PartitionKey(cmd.Partition, cmd.Key))
		}
		b := db.NewBatch()
		defer func() { _ = b.Close() }()
		if err := b.Delete(PartitionKey(cmd.Partition, cmd.Key)); err != nil {
			return CommandResult{}, err
		}
		if err := b.Set(metaKey, metaVal); err != nil {
			return CommandResult{}, err
		}
		return CommandResult{}, b.Write()

	case CmdCAS:
		pk := PartitionKey(cmd.Partition, cmd.Key)
		curVal, curExists, err := TreeDBGet(db, pk)
		if err != nil {
			return CommandResult{}, err
		}
		matches := curExists == cmd.ExpectedExists && (!cmd.ExpectedExists || bytes.Equal(curVal, cmd.ExpectedVal))
		if !matches {
			if len(metaKey) > 0 {
				if err := db.Set(metaKey, metaVal); err != nil {
					return CommandResult{}, err
				}
			}
			return CommandResult{
				CASSwapped:   false,
				ActualVal:    curVal,
				ActualExists: curExists,
			}, nil
		}
		newVal := cmd.Val
		if newVal == nil {
			newVal = []byte{}
		}
		if len(metaKey) == 0 {
			if err := db.Set(pk, newVal); err != nil {
				return CommandResult{}, err
			}
		} else {
			b := db.NewBatch()
			if err := b.Set(pk, newVal); err != nil {
				_ = b.Close()
				return CommandResult{}, err
			}
			if err := b.Set(metaKey, metaVal); err != nil {
				_ = b.Close()
				return CommandResult{}, err
			}
			err := b.Write()
			_ = b.Close()
			if err != nil {
				return CommandResult{}, err
			}
		}
		return CommandResult{
			CASSwapped:   true,
			ActualVal:    newVal,
			ActualExists: true,
		}, nil

	case CmdTxnAppend:
		out := make([]clusterbench.TxnAppendOp, len(cmd.TxnOps))
		// Cache list state within the transaction so read-your-own-writes and
		// multiple appends to the same key remain strictly serializable.
		lists := make(map[string][]int64)
		dirtyKeys := make(map[string]struct{})
		loadList := func(k string) ([]int64, error) {
			if cached, ok := lists[k]; ok {
				return cached, nil
			}
			raw, found, err := TreeDBGet(db, PartitionKey(cmd.Partition, []byte(k)))
			if err != nil {
				return nil, err
			}
			var vals []int64
			if found && len(raw) > 0 {
				vals = DecodeInt64List(raw)
			}
			lists[k] = vals
			return vals, nil
		}
		for i, op := range cmd.TxnOps {
			cur, err := loadList(op.Key)
			if err != nil {
				return CommandResult{}, err
			}
			switch op.Kind {
			case clusterbench.TxnOpRead:
				cp := make([]int64, len(cur))
				copy(cp, cur)
				out[i] = clusterbench.TxnAppendOp{
					Kind:   clusterbench.TxnOpRead,
					Key:    op.Key,
					Result: cp,
				}
			case clusterbench.TxnOpAppend:
				next := append(append([]int64(nil), cur...), op.Value)
				lists[op.Key] = next
				dirtyKeys[op.Key] = struct{}{}
				out[i] = clusterbench.TxnAppendOp{
					Kind:  clusterbench.TxnOpAppend,
					Key:   op.Key,
					Value: op.Value,
				}
			default:
				return CommandResult{}, fmt.Errorf("shared: unknown TxnAppendOpKind %d", op.Kind)
			}
		}
		if len(dirtyKeys) > 0 || len(metaKey) > 0 {
			b := db.NewBatch()
			for k := range dirtyKeys {
				if err := b.Set(PartitionKey(cmd.Partition, []byte(k)), EncodeInt64List(lists[k])); err != nil {
					_ = b.Close()
					return CommandResult{}, err
				}
			}
			if len(metaKey) > 0 {
				if err := b.Set(metaKey, metaVal); err != nil {
					_ = b.Close()
					return CommandResult{}, err
				}
			}
			err := b.Write()
			_ = b.Close()
			if err != nil {
				return CommandResult{}, err
			}
		}
		return CommandResult{TxnResults: out}, nil

	default:
		return CommandResult{}, fmt.Errorf("shared: unknown cmd op %d", cmd.Op)
	}
}

// ValidateTxnAppendOps validates every micro-operation kind and UTF-8 key in
// ops upfront at public driver admission so malformed ops are rejected before
// consensus and JSON WAL encoding can never alter keys via U+FFFD replacement.
func ValidateTxnAppendOps(ops []clusterbench.TxnAppendOp) error {
	for i, op := range ops {
		switch op.Kind {
		case clusterbench.TxnOpRead, clusterbench.TxnOpAppend:
		default:
			return fmt.Errorf("shared: unknown TxnAppendOpKind %d at index %d", op.Kind, i)
		}
		if !utf8.ValidString(op.Key) {
			return fmt.Errorf("shared: TxnAppendOp key at index %d is not valid UTF-8", i)
		}
	}
	return nil
}

// EncodeUint64 encodes v in 8-byte big-endian form.
func EncodeUint64(v uint64) []byte {
	var b [8]byte
	binary.BigEndian.PutUint64(b[:], v)
	return b[:]
}

// DecodeUint64 decodes an 8-byte big-endian uint64.
func DecodeUint64(raw []byte) (uint64, bool) {
	if len(raw) != 8 {
		return 0, false
	}
	return binary.BigEndian.Uint64(raw), true
}

// ApplyCommand applies a single Command to db.
func ApplyCommand(db *treedb.DB, cmd Command) error {
	_, err := ApplyCommandWithResult(db, cmd)
	return err
}

// ApplyCommandsBatch applies cmds sequentially (using a TreeDB batch fast path
// when all commands are Put/Delete and returning per-command results).
func ApplyCommandsBatch(db *treedb.DB, cmds []Command) ([]CommandResult, error) {
	if len(cmds) == 0 {
		return nil, nil
	}
	results := make([]CommandResult, len(cmds))
	allSimple := true
	for _, c := range cmds {
		if c.Op != CmdPut && c.Op != CmdDelete {
			allSimple = false
			break
		}
	}
	if allSimple && len(cmds) > 1 {
		b := db.NewBatch()
		defer func() { _ = b.Close() }()
		for _, cmd := range cmds {
			pk := PartitionKey(cmd.Partition, cmd.Key)
			if cmd.Op == CmdPut {
				val := cmd.Val
				if val == nil {
					val = []byte{}
				}
				if err := b.Set(pk, val); err != nil {
					return nil, err
				}
			} else {
				if err := b.Delete(pk); err != nil {
					return nil, err
				}
			}
		}
		return results, b.Write()
	}
	for i, cmd := range cmds {
		res, err := ApplyCommandWithResult(db, cmd)
		if err != nil {
			return results, err
		}
		results[i] = res
	}
	return results, nil
}

// EncodeInt64List encodes vals as packed 8-byte big-endian integers.
func EncodeInt64List(vals []int64) []byte {
	buf := make([]byte, len(vals)*8)
	for i, v := range vals {
		binary.BigEndian.PutUint64(buf[i*8:(i+1)*8], uint64(v))
	}
	return buf
}

// DecodeInt64List decodes a packed 8-byte big-endian int64 slice.
func DecodeInt64List(raw []byte) []int64 {
	n := len(raw) / 8
	out := make([]int64, n)
	for i := 0; i < n; i++ {
		out[i] = int64(binary.BigEndian.Uint64(raw[i*8 : (i+1)*8]))
	}
	return out
}
