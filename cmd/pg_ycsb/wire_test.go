package main

import (
	"context"
	"database/sql"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"strings"
	"testing"
	"time"

	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/protocol/pgwire"
)

func TestWireSmoke(t *testing.T) {
	for _, arm := range []string{nativeWire, pgwireRow, pgwireDoc} {
		t.Run(arm, func(t *testing.T) {
			cfg := testConfig()
			cfg.Arm = arm
			cfg.Records = 257
			cfg.LoadBatch = 2000
			if arm == nativeWire {
				cfg.NativeAddr = startNativeSmoke(t)
			} else {
				cfg.DSN = startPGWireSmoke(t)
				cfg.ServerDurability = "durable"
			}
			var previous string
			for _, mix := range []string{"E", "F"} {
				t.Run(mix, func(t *testing.T) {
					cfg.Workload = mix
					control := runCell(t.Context(), cfg, controlBackend(""))
					requirePass(t, control)
					r := runCell(t.Context(), cfg, openBackend)
					requirePass(t, r)
					if !strings.HasPrefix(r.ActualTarget, cfg.Target+"_") || r.ActualTarget == previous {
						t.Fatalf("expected a unique owned target, got %q after %q", r.ActualTarget, previous)
					}
					previous = r.ActualTarget
					if r.Measurement.TraceChecksum != control.Measurement.TraceChecksum ||
						r.Verification.ActualChecksum != control.Verification.ActualChecksum {
						t.Fatal("wire results differ from control for identical client trace")
					}
					printEvidence(t, r)
				})
			}
		})
	}
}

func TestPrecreatedPGWire(t *testing.T) {
	cfg := testConfig()
	cfg.Arm = pgwireRow
	cfg.DSN = startPGWireSmoke(t)
	cfg.ServerDurability = "durable"
	cfg.Precreated = true
	db, err := sql.Open("postgres", cfg.DSN)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, stmt := range []string{
		"CREATE TABLE ycsb (id BIGINT PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL) ENGINE = row",
		"CREATE TABLE ycsb_doc (id BIGINT, bucket BIGINT, payload BYTEA) ENGINE = document WITH (document_format = 'bson')",
		"CREATE UNIQUE INDEX ycsb_doc_id_idx ON ycsb_doc (id ASC) WITH (value_type='int64')",
	} {
		if _, err := db.ExecContext(t.Context(), stmt); err != nil {
			t.Fatal(err)
		}
	}
	requirePass(t, runCell(t.Context(), cfg, openBackend))

	cfg.Arm, cfg.Target = pgwireDoc, "ycsb_doc"
	r := runCell(t.Context(), cfg, openBackend)
	if r.Status != "unsupported" || !strings.Contains(r.Reason, "cannot verify a precreated document table's id index") {
		t.Fatalf("expected an unverifiable precreated document target to be unsupported: %s %s", r.Status, r.Reason)
	}
	var rows int
	if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM ycsb_doc").Scan(&rows); err != nil || rows != 0 {
		t.Fatalf("precreated document table changed: rows=%d, err=%v", rows, err)
	}
}

func TestSQLWireDeadline(t *testing.T) {
	for _, stage := range []string{"startup", "query"} {
		t.Run(stage, func(t *testing.T) {
			testSQLWireDeadline(t, stage)
		})
	}
}

func testSQLWireDeadline(t *testing.T, stage string) {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	release := make(chan struct{})
	defer close(release)
	request := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			request <- err
			return
		}
		defer conn.Close()
		if stage == "query" {
			_ = conn.SetDeadline(time.Now().Add(2 * time.Second))
			var length [4]byte
			if _, err := io.ReadFull(conn, length[:]); err != nil {
				request <- err
				return
			}
			if _, err := io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint32(length[:]))-4); err != nil {
				request <- err
				return
			}
			// Finish startup, read the first query message type, and then stall.
			if _, err := conn.Write([]byte{'R', 0, 0, 0, 8, 0, 0, 0, 0, 'Z', 0, 0, 0, 5, 'I'}); err != nil {
				request <- err
				return
			}
			if _, err := io.ReadFull(conn, length[:1]); err != nil {
				request <- err
				return
			}
		}
		request <- nil
		<-release
	}()

	cfg := testConfig()
	cfg.Arm = postgres
	cfg.DSN = (&url.URL{Scheme: "postgres", User: url.User("benchmark"), Host: listener.Addr().String(), Path: "/benchmark", RawQuery: "sslmode=disable"}).String()
	ctx, cancel := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() {
		b, openErr := openBackend(ctx, cfg)
		if b.cleanup != nil {
			openErr = errors.Join(openErr, b.cleanup(context.Background()))
		}
		result <- openErr
	}()

	select {
	case err := <-result:
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("wire %s error = %v, want context deadline exceeded", stage, err)
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("wire %s was still blocked after the operation deadline", stage)
	}
	select {
	case err := <-request:
		if err != nil {
			t.Fatal(err)
		}
	default:
		t.Fatalf("wire %s did not reach the accepting listener", stage)
	}
}

func startNativeSmoke(t *testing.T) string {
	t.Helper()
	engine, err := backenddb.Open(treedb.Options{Dir: t.TempDir(), Durability: treedb.DurabilityDurable})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	manager := collections.NewCollectionManager(engine)
	server := nativewire.NewServer(nativewire.ServerOptions{Collections: manager, Backend: engine})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(t.Context(), listener) }()
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil && !errors.Is(err, context.Canceled) {
			t.Error(err)
		}
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
	})
	return listener.Addr().String()
}

func startPGWireSmoke(t *testing.T) string {
	t.Helper()
	engine, err := backenddb.Open(treedb.Options{Dir: t.TempDir(), Durability: treedb.DurabilityDurable})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := engine.Close(); err != nil {
			t.Error(err)
		}
	})
	manager := collections.NewCollectionManager(engine)
	server := pgwire.New(manager, pgwire.Config{DefaultEngine: string(collections.EngineRow)})
	listener, err := server.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	go func() { done <- server.Serve(listener) }()
	t.Cleanup(func() {
		if err := server.Close(); err != nil {
			t.Error(err)
		}
		if err := <-done; err != nil {
			t.Error(err)
		}
		if err := manager.Close(); err != nil {
			t.Error(err)
		}
	})
	return (&url.URL{Scheme: "postgres", User: url.User("benchmark"), Host: listener.Addr().String(), Path: "/benchmark", RawQuery: "sslmode=disable"}).String()
}
