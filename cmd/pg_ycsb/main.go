package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"syscall"
	"time"
)

var engineBuildSHA string

const (
	embeddedSQL = "embedded-sql"
	nativeWire  = "nativewire"
	pgwireRow   = "pgwire-row"
	pgwireDoc   = "pgwire-document"
	postgres    = "postgres"
	postgresFDW = "postgres-fdw"
)

var (
	targetPattern = regexp.MustCompile("^[a-z][a-z0-9_]{0,47}$")
	shaPattern    = regexp.MustCompile("^[a-f0-9]{40}$")
)

type config struct {
	Arm              string        `json:"-"`
	Workload         string        `json:"-"`
	ServerDurability string        `json:"server_durability,omitempty"`
	EngineSHA        string        `json:"-"`
	DSN              string        `json:"-"`
	NativeAddr       string        `json:"-"`
	Dir              string        `json:"-"`
	MeasureDir       string        `json:"-"`
	Target           string        `json:"target"`
	Precreated       bool          `json:"precreated"`
	Records          int           `json:"records"`
	WarmupOps        int           `json:"warmup_ops"`
	Ops              int           `json:"ops"`
	Clients          int           `json:"clients"`
	Seed             uint64        `json:"seed"`
	PayloadBytes     int           `json:"payload_bytes"`
	ScanLength       int           `json:"scan_length"`
	LoadBatch        int           `json:"load_batch"`
	Timeout          time.Duration `json:"timeout_ns"`
	OpTimeout        time.Duration `json:"op_timeout_ns"`
}

type result struct {
	SchemaVersion          int          `json:"schema_version"`
	Status                 string       `json:"status"`
	Reason                 string       `json:"reason,omitempty"`
	Arm                    string       `json:"arm"`
	Workload               string       `json:"workload"`
	EngineSHA              string       `json:"engine_sha"`
	Durability             string       `json:"durability"`
	AckEvidence            string       `json:"ack_evidence"`
	Config                 config       `json:"config"`
	ActualTarget           string       `json:"actual_target"`
	Load                   loadReport   `json:"load"`
	Warmup                 phaseReport  `json:"warmup"`
	Measurement            phaseReport  `json:"measurement"`
	Verification           verification `json:"verification"`
	DiskBytesBeforeCleanup *int64       `json:"disk_bytes_before_cleanup,omitempty"`
	CleanupError           string       `json:"cleanup_error,omitempty"`
}

func parseFlags(args []string, stderr io.Writer) (config, error) {
	var cfg config
	flags := flag.NewFlagSet("pg_ycsb", flag.ContinueOnError)
	flags.SetOutput(stderr)
	flags.StringVar(&cfg.Arm, "arm", "", "embedded-sql, nativewire, pgwire-row, pgwire-document, postgres, or postgres-fdw")
	flags.StringVar(&cfg.Workload, "workload", "A", "YCSB workload A through F")
	flags.StringVar(&cfg.EngineSHA, "engine-sha", engineBuildSHA, "clean TreeDB commit selected by the build workspace")
	flags.StringVar(&cfg.ServerDurability, "server-durability", "", "launcher-verified durable or command-wal-durable profile for a TreeDB SQL server or FDW owner")
	flags.StringVar(&cfg.DSN, "dsn", "", "PostgreSQL or TreeDB pgwire connection string (or PG_YCSB_DSN)")
	flags.StringVar(&cfg.NativeAddr, "native-addr", "", "standalone TreeDB NativeWire TCP address")
	flags.StringVar(&cfg.Dir, "dir", "", "new directory for the embedded SQL database (optional)")
	flags.StringVar(&cfg.MeasureDir, "measure-dir", "", "directory to measure after successful verification and before cleanup (optional)")
	flags.StringVar(&cfg.Target, "target", "ycsb", "precreated table or collection name, or prefix for a runner-owned target")
	flags.BoolVar(&cfg.Precreated, "precreated", false, "use a dedicated empty target owned by the caller")
	flags.IntVar(&cfg.Records, "records", 1000, "initial record count")
	flags.IntVar(&cfg.WarmupOps, "warmup-ops", 100, "total warmup operations")
	flags.IntVar(&cfg.Ops, "ops", 1000, "total measured operations")
	flags.IntVar(&cfg.Clients, "clients", 4, "concurrent clients")
	flags.Uint64Var(&cfg.Seed, "seed", 1, "deterministic workload seed")
	flags.IntVar(&cfg.PayloadBytes, "payload-bytes", 128, "bytes in each binary payload")
	flags.IntVar(&cfg.ScanLength, "scan-length", 8, "number of rows in each ordered scan")
	flags.IntVar(&cfg.LoadBatch, "load-batch", 2000, "maximum records per load acknowledgment")
	flags.DurationVar(&cfg.Timeout, "timeout", 10*time.Minute, "whole cell timeout before cleanup")
	flags.DurationVar(&cfg.OpTimeout, "op-timeout", 30*time.Second, "individual operation timeout")
	if err := flags.Parse(args); err != nil {
		return cfg, err
	}
	if flags.NArg() != 0 {
		return cfg, errors.New("unexpected positional arguments")
	}
	cfg.Workload = strings.ToUpper(cfg.Workload)
	if cfg.DSN == "" && isExternalSQL(cfg.Arm) {
		cfg.DSN = os.Getenv("PG_YCSB_DSN")
	}
	return cfg, cfg.validate()
}

func (cfg config) validate() error {
	if !shaPattern.MatchString(cfg.EngineSHA) || cfg.EngineSHA != engineBuildSHA {
		return errors.New("-engine-sha must match the full clean TreeDB SHA stamped into the binary")
	}
	if len(cfg.Workload) != 1 || cfg.Workload[0] < 'A' || cfg.Workload[0] > 'F' {
		return errors.New("-workload must be A, B, C, D, E, or F")
	}
	if cfg.Clients < 1 || cfg.Clients > 128 || cfg.Records < cfg.Clients || cfg.Records > 10_000_000 {
		return errors.New("require 1..128 clients and clients..10000000 records")
	}
	if cfg.Ops < cfg.Clients || cfg.Ops > 100_000_000 || cfg.WarmupOps < 0 || cfg.WarmupOps > 100_000_000 {
		return errors.New("require clients..100000000 measured ops and 0..100000000 warmup ops")
	}
	if cfg.PayloadBytes < 16 || cfg.PayloadBytes > 4096 || cfg.LoadBatch < 1 || cfg.LoadBatch > 2000 {
		return errors.New("require 16..4096 payload bytes and 1..2000 rows per load batch")
	}
	if cfg.ScanLength < 1 || cfg.ScanLength > 1024 || cfg.Workload == "E" && cfg.ScanLength > cfg.Records {
		return errors.New("require 1..1024 scan length and at least that many records for workload E")
	}
	if cfg.Timeout <= 0 || cfg.OpTimeout <= 0 {
		return errors.New("timeouts must be positive")
	}
	if !targetPattern.MatchString(cfg.Target) {
		return errors.New("target must start with a lowercase letter and contain up to 48 lowercase letters, digits or underscores")
	}
	externalOwner := cfg.Arm == pgwireRow || cfg.Arm == pgwireDoc || cfg.Arm == postgresFDW
	if externalOwner && cfg.ServerDurability != "durable" && cfg.ServerDurability != "command-wal-durable" {
		return errors.New("pgwire and postgres-fdw require -server-durability for the isolated TreeDB owner")
	}
	if !externalOwner && cfg.ServerDurability != "" {
		return errors.New("-server-durability applies only to pgwire and postgres-fdw")
	}
	switch cfg.Arm {
	case embeddedSQL:
		if cfg.DSN != "" || cfg.NativeAddr != "" || cfg.Precreated {
			return errors.New("embedded-sql owns its database and accepts only -dir as a connection option")
		}
	case nativeWire:
		if cfg.NativeAddr == "" || cfg.DSN != "" || cfg.Dir != "" {
			return errors.New("nativewire requires -native-addr as its only connection option")
		}
	case pgwireRow, pgwireDoc, postgres, postgresFDW:
		if cfg.DSN == "" || cfg.NativeAddr != "" || cfg.Dir != "" {
			return errors.New("SQL wire arms require -dsn or PG_YCSB_DSN as their only connection option")
		}
		if cfg.Arm == postgresFDW && !cfg.Precreated {
			return errors.New("postgres-fdw requires a precreated isolated foreign table")
		}
	default:
		return errors.New("choose a supported -arm")
	}
	return nil
}

func isExternalSQL(arm string) bool {
	return arm == pgwireRow || arm == pgwireDoc || arm == postgres || arm == postgresFDW
}

func cli(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cfg, err := parseFlags(args, stderr)
	if errors.Is(err, flag.ErrHelp) {
		return 0
	}
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 2
	}
	r := runCell(ctx, cfg, openBackend)
	if err := json.NewEncoder(stdout).Encode(r); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	switch r.Status {
	case "passed":
		return 0
	case "unsupported":
		return 2
	default:
		return 1
	}
}

func main() {
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := cli(ctx, os.Args[1:], os.Stdout, os.Stderr)
	cancel()
	os.Exit(code)
}
