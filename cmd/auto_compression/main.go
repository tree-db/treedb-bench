package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"path/filepath"
)

func main() {
	suite := flag.String("suite", "smoke", "Suite to run (smoke|full)")
	planOnly := flag.Bool("plan", false, "Print deterministic JSON plan without running")
	manifestPath := flag.String("manifest", "", "Path to input manifest JSON (required for -suite full)")
	outDir := flag.String("out", "", "Output directory for plan, cell receipts, and summary JSON")
	seed := flag.Int64("seed", 20261221, "Deterministic workload generation seed")
	records := flag.Int("records", 64, "Records per built-in smoke workload")
	profile := flag.String("profile", "durable", "TreeDB durability profile (durable|fast)")
	ack := flag.String("ack", "sync", "Durability ACK label recorded in receipts")
	flag.Parse()

	var manifest *InputManifest
	if *manifestPath != "" {
		m, err := LoadManifest(*manifestPath)
		if err != nil {
			fmt.Fprintf(os.Stderr, "auto_compression: %v\n", err)
			os.Exit(1)
		}
		manifest = m
	} else if *suite == "full" && !*planOnly {
		fmt.Fprintf(os.Stderr, "auto_compression: -manifest is required for -suite full\n")
		os.Exit(1)
	}

	plan := BuildPlan(*suite, *seed, *records, *profile, *ack, manifest)
	if *planOnly {
		enc := json.NewEncoder(os.Stdout)
		enc.SetIndent("", "  ")
		_ = enc.Encode(plan)
		return
	}

	if *outDir == "" {
		fmt.Fprintf(os.Stderr, "auto_compression: -out is required\n")
		os.Exit(1)
	}
	if err := os.MkdirAll(filepath.Join(*outDir, "cells"), 0o755); err != nil {
		fmt.Fprintf(os.Stderr, "auto_compression: mkdir out: %v\n", err)
		os.Exit(1)
	}
	if err := writeJSON(filepath.Join(*outDir, "plan.json"), plan); err != nil {
		fmt.Fprintf(os.Stderr, "auto_compression: write plan: %v\n", err)
		os.Exit(1)
	}

	manifestBase := ""
	if *manifestPath != "" {
		manifestBase = filepath.Dir(*manifestPath)
	}

	var cells []CellReceipt
	for _, w := range plan.Workloads {
		var recs []WorkloadRecord
		var err error
		if w.RecordsFile != "" {
			path := w.RecordsFile
			if !filepath.IsAbs(path) && manifestBase != "" {
				path = filepath.Join(manifestBase, path)
			}
			recs, err = LoadRecordsFile(path)
			if err != nil {
				fmt.Fprintf(os.Stderr, "auto_compression: workload %s: %v\n", w.ID, err)
				os.Exit(1)
			}
		} else {
			recs = GenerateWorkload(w)
		}

		for _, ctrl := range plan.Controls {
			c := RunCell(*outDir, w, recs, ctrl, FailureInjection{})
			if err := writeJSON(filepath.Join(*outDir, "cells", c.CellID+".json"), c); err != nil {
				fmt.Fprintf(os.Stderr, "auto_compression: write cell %s: %v\n", c.CellID, err)
				os.Exit(1)
			}
			cells = append(cells, c)
		}
	}

	summary := EvaluateSummary(*suite, cells)
	if err := writeJSON(filepath.Join(*outDir, "summary.json"), summary); err != nil {
		fmt.Fprintf(os.Stderr, "auto_compression: write summary: %v\n", err)
		os.Exit(1)
	}
	if !summary.Valid {
		fmt.Fprintf(os.Stderr, "auto_compression: %d invalid cells; ranking suppressed\n", summary.InvalidCellCount)
		os.Exit(1)
	}
}

func writeJSON(path string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(b, '\n'), 0o644)
}
