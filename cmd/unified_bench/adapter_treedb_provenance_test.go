package main

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"strings"
	"testing"

	treedb "treedb.dev"
)

func TestAutoBenchOptionProvenance(t *testing.T) {
	t.Run("parse_codec_explicit_and_reject_misspelling", func(t *testing.T) {
		for _, tc := range []struct {
			name         string
			raw          string
			want         treedb.ValueLogBlockCodec
			wantExplicit bool
		}{
			{name: "absent", raw: "", want: treedb.ValueLogBlockAuto, wantExplicit: false},
			{name: "default", raw: "default", want: treedb.ValueLogBlockAuto, wantExplicit: false},
			{name: "unset", raw: "unset", want: treedb.ValueLogBlockAuto, wantExplicit: false},
			{name: "auto", raw: "auto", want: treedb.ValueLogBlockAuto, wantExplicit: true},
			{name: "snappy", raw: "snappy", want: treedb.ValueLogBlockSnappy, wantExplicit: true},
			{name: "lz4", raw: "lz4", want: treedb.ValueLogBlockLZ4, wantExplicit: true},
			{name: "zstd", raw: "zstd", want: treedb.ValueLogBlockZSTD, wantExplicit: true},
			{name: "minlz", raw: "minlz", want: treedb.ValueLogBlockMinLZ, wantExplicit: true},
		} {
			t.Run(tc.name, func(t *testing.T) {
				got, explicit, err := parseTreeDBVlogBlockCodecExplicit(tc.raw)
				if err != nil {
					t.Fatalf("parseTreeDBVlogBlockCodecExplicit(%q): %v", tc.raw, err)
				}
				if got != tc.want || explicit != tc.wantExplicit {
					t.Fatalf("parseTreeDBVlogBlockCodecExplicit(%q)=(%v,%t) want (%v,%t)", tc.raw, got, explicit, tc.want, tc.wantExplicit)
				}
			})
		}
		if _, _, err := parseTreeDBVlogBlockCodecExplicit("bogus_codec"); err == nil {
			t.Fatal("expected error for misspelled codec")
		}
	})

	t.Run("provenance_report_and_dict_opt_out", func(t *testing.T) {
		saved := saveTreeDBFlagState()
		defer restoreTreeDBFlagState(saved)

		*treedbVlogCompression = "default"
		*treedbVlogBlockCodec = ""
		*treedbVlogDictTrainBytes = -1

		opts, rep, err := buildTreeDBOptions("")
		if err != nil {
			t.Fatalf("buildTreeDBOptions(default): %v", err)
		}
		if opts.ValueLog.BlockCodec != treedb.ValueLogBlockAuto {
			t.Fatalf("default BlockCodec=%v want ValueLogBlockAuto (0)", opts.ValueLog.BlockCodec)
		}
		if opts.ValueLog.DictTrain.TrainBytes != -1 {
			t.Fatalf("intentional dict opt-out lost: TrainBytes=%d", opts.ValueLog.DictTrain.TrainBytes)
		}
		text := rep.formatText("")
		for _, wantSub := range []string{
			"vlog.compression=auto",
			"vlog.compression_requested=default (explicit=false)",
			"vlog.block_codec=auto",
			"vlog.block_codec_requested=unset (explicit=false)",
			"vlog.compression_goal=",
			"vlog.dict_train_bytes_requested=-1",
			"vlog.dict_train_bytes=-1",
		} {
			if !strings.Contains(text, wantSub) {
				t.Fatalf("report missing %q:\n%s", wantSub, text)
			}
		}

		// Explicit Block + Snappy labels itself as an explicit Block control.
		*treedbVlogCompression = "block"
		*treedbVlogBlockCodec = "snappy"
		optsS, repS, err := buildTreeDBOptions("")
		if err != nil {
			t.Fatalf("buildTreeDBOptions(block/snappy): %v", err)
		}
		if optsS.ValueLog.BlockCodec != treedb.ValueLogBlockSnappy || optsS.ValueLog.Compression != treedb.ValueLogCompressionBlock {
			t.Fatalf("block/snappy mismatch: %+v", optsS.ValueLog)
		}
		if got := repS.formatText(""); !strings.Contains(got, "vlog.control_label=explicit Block/snappy") {
			t.Fatalf("missing explicit Block/snappy label:\n%s", got)
		}

		// Explicit MinLZ accepted cleanly.
		*treedbVlogBlockCodec = "minlz"
		optsM, repM, err := buildTreeDBOptions("")
		if err != nil {
			t.Fatalf("buildTreeDBOptions(block/minlz): %v", err)
		}
		if optsM.ValueLog.BlockCodec != treedb.ValueLogBlockMinLZ {
			t.Fatalf("expected ValueLogBlockMinLZ, got %v", optsM.ValueLog.BlockCodec)
		}
		if got := repM.formatText(""); !strings.Contains(got, "vlog.block_codec=minlz") {
			t.Fatalf("missing minlz codec in report:\n%s", got)
		}

		// Invalid codec rejected before setup.
		*treedbVlogBlockCodec = "not_a_codec"
		if _, _, err := buildTreeDBOptions(""); err == nil {
			t.Fatal("expected error for invalid codec before setup")
		}
	})

	t.Run("explicit_flag_provenance_and_auto_mode_accounting", func(t *testing.T) {
		saved := saveTreeDBFlagState()
		savedExplicit := explicitFlags
		defer func() {
			explicitFlags = savedExplicit
			restoreTreeDBFlagState(saved)
		}()

		// Seeded (non-explicit) flag values must report explicit=false.
		explicitFlags = map[string]bool{}
		*treedbVlogCompression = "block"
		*treedbVlogBlockCodec = "lz4"
		_, repSeeded, err := buildTreeDBOptions("")
		if err != nil {
			t.Fatalf("buildTreeDBOptions(seeded): %v", err)
		}
		if repSeeded.requestedCompressionExplicit || repSeeded.requestedBlockCodecExplicit {
			t.Fatalf("seeded values must report explicit=false, got comp=%t codec=%t",
				repSeeded.requestedCompressionExplicit, repSeeded.requestedBlockCodecExplicit)
		}
		if mode, ok := selectedTreeDBVlogCompressionMode("treedb_vlog_auto"); !ok || mode != treedb.ValueLogCompressionAuto {
			t.Fatalf("selectedTreeDBVlogCompressionMode(auto, seeded)=(%v,%t) want (auto,true)", mode, ok)
		}

		// Explicit -treedb-vlog-compression overrides mode accounting for treedb_vlog_auto.
		explicitFlags = map[string]bool{
			"treedb-vlog-compression": true,
			"treedb-vlog-block-codec": true,
		}
		*treedbVlogCompression = "off"
		*treedbVlogBlockCodec = "lz4"
		_, repExp, err := buildTreeDBOptions("")
		if err != nil {
			t.Fatalf("buildTreeDBOptions(explicit): %v", err)
		}
		if !repExp.requestedCompressionExplicit || !repExp.requestedBlockCodecExplicit {
			t.Fatalf("explicit flags must report explicit=true, got comp=%t codec=%t",
				repExp.requestedCompressionExplicit, repExp.requestedBlockCodecExplicit)
		}
		if mode, ok := selectedTreeDBVlogCompressionMode("treedb_vlog_auto"); !ok || mode != treedb.ValueLogCompressionOff {
			t.Fatalf("selectedTreeDBVlogCompressionMode(auto, explicit=off)=(%v,%t) want (off,true)", mode, ok)
		}
		*treedbVlogCompression = "block"
		if mode, ok := selectedTreeDBVlogCompressionMode("treedb_vlog_auto"); !ok || mode != treedb.ValueLogCompressionBlock {
			t.Fatalf("selectedTreeDBVlogCompressionMode(auto, explicit=block)=(%v,%t) want (block,true)", mode, ok)
		}
		*treedbVlogCompression = "dict"
		if mode, ok := selectedTreeDBVlogCompressionMode("treedb_vlog_auto"); !ok || mode != treedb.ValueLogCompressionDict {
			t.Fatalf("selectedTreeDBVlogCompressionMode(auto, explicit=dict)=(%v,%t) want (dict,true)", mode, ok)
		}

		// Explicit -treedb-vlog-compression-autotune=off must remain off in buildTreeDBOptions.
		explicitFlags = map[string]bool{"treedb-vlog-compression-autotune": true}
		*treedbVlogCompression = "auto"
		*treedbVlogCompressionAutotune = "off"
		optsOff, _, err := buildTreeDBOptions("")
		if err != nil {
			t.Fatalf("buildTreeDBOptions(autotune=off): %v", err)
		}
		if optsOff.ValueLog.CompressionAutotune.Mode != treedb.AutotuneOff {
			t.Fatalf("explicit autotune=off got %v want AutotuneOff", optsOff.ValueLog.CompressionAutotune.Mode)
		}
	})

	t.Run("minlz_codec_scan_accounting", func(t *testing.T) {
		const k = 2
		const rawLen = 64
		prefixLen := treeDBVlogScanFrameHeaderSize + (k * 8) + ((k + 1) * 4)
		body := make([]byte, prefixLen+32)
		body[0] = treeDBVlogScanFrameVersion
		body[1] = treeDBVlogScanFrameFlagCompressed
		body[2] = k
		body[3] = treeDBVlogScanBlockCodecMinLZ
		// dictID = 0 (block frame)
		offsetStart := treeDBVlogScanFrameHeaderSize + (k * 8)
		binary.LittleEndian.PutUint32(body[offsetStart:], 0)
		binary.LittleEndian.PutUint32(body[offsetStart+4:], rawLen/2)
		binary.LittleEndian.PutUint32(body[offsetStart+8:], rawLen)

		stats := newTreeDBVlogCodecScanStats()
		if err := stats.observeValueLogFrame(body, true); err != nil {
			t.Fatalf("observeValueLogFrame(minlz): %v", err)
		}
		if stats.BlockCodecs["minlz"].Frames != 1 {
			t.Fatalf("BlockCodecs[minlz].Frames=%d want 1", stats.BlockCodecs["minlz"].Frames)
		}
		if stats.AutoCandidates["block_minlz"].Frames != 1 {
			t.Fatalf("AutoCandidates[block_minlz].Frames=%d want 1", stats.AutoCandidates["block_minlz"].Frames)
		}
		if stats.BlockKCount["minlz"] != 1 || stats.BlockKSum["minlz"] != k || stats.BlockKMax["minlz"] != k {
			t.Fatalf("unexpected BlockK stats for minlz: count=%d sum=%d max=%d",
				stats.BlockKCount["minlz"], stats.BlockKSum["minlz"], stats.BlockKMax["minlz"])
		}
		m := stats.treeDBStats()
		for _, wantKey := range []string{
			"treedb.cache.vlog_auto.frames.block_minlz",
			"treedb.cache.vlog_auto.bytes.block_minlz",
			"treedb.cache.vlog_auto.frames_frac.block_minlz",
			"treedb.cache.vlog_block.k.count.minlz",
			"treedb.cache.vlog_block.ratio.minlz",
		} {
			if m[wantKey] == "" {
				t.Fatalf("missing stat %q in %v", wantKey, m)
			}
		}
		var sb strings.Builder
		appendTreeDBLeafScanVlogSummaryLines(&sb, map[string]string{
			"treedb.cache.vlog_leaf_scan.auto.frames.block_minlz": "1",
			"treedb.cache.vlog_leaf_scan.block.k.count.minlz":     "1",
		})
		if !strings.Contains(sb.String(), "block_minlz=1") || !strings.Contains(sb.String(), "vlog_leaf_scan.block.k.minlz") {
			t.Fatalf("summary missing minlz entries:\n%s", sb.String())
		}
	})

	t.Run("roundtrip_auto_and_explicit_snappy_adapters", func(t *testing.T) {
		saved := saveTreeDBFlagState()
		defer restoreTreeDBFlagState(saved)
		*treedbVlogCompression = "default"
		*treedbVlogBlockCodec = ""
		*treedbVlogDictTrainBytes = -1

		const numKeys = 32
		expected := make(map[string][]byte, numKeys)
		for i := 0; i < numKeys; i++ {
			expected[fmt.Sprintf("k-%04d", i)] = bytes.Repeat([]byte(fmt.Sprintf("bench_prov_%02d_", i%8)), 8)
		}

		for _, tc := range []struct {
			name string
			open func(dir string) (interface {
				Set(k, v []byte) error
				Get(k []byte) ([]byte, error)
				Close() error
			}, error)
		}{
			{
				name: "auto",
				open: func(dir string) (interface {
					Set(k, v []byte) error
					Get(k []byte) ([]byte, error)
					Close() error
				}, error) {
					return NewTreeDBVlogAuto(dir)
				},
			},
			{
				name: "explicit_block_snappy",
				open: func(dir string) (interface {
					Set(k, v []byte) error
					Get(k []byte) ([]byte, error)
					Close() error
				}, error) {
					return NewTreeDBVlogBlockSnappy(dir)
				},
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				dir := t.TempDir()
				db, err := tc.open(dir)
				if err != nil {
					t.Fatalf("open(1): %v", err)
				}
				for k, v := range expected {
					if err := db.Set([]byte(k), v); err != nil {
						_ = db.Close()
						t.Fatalf("Set(%s): %v", k, err)
					}
				}
				if err := db.Close(); err != nil {
					t.Fatalf("Close(1): %v", err)
				}
				db2, err := tc.open(dir)
				if err != nil {
					t.Fatalf("open(2): %v", err)
				}
				defer func() { _ = db2.Close() }()
				for k, want := range expected {
					got, err := db2.Get([]byte(k))
					if err != nil || !bytes.Equal(got, want) {
						t.Fatalf("Get(%s): err=%v got=%q want=%q", k, err, got, want)
					}
				}
			})
		}
	})
}
