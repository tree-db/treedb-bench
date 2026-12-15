package main

import (
	"context"
	"errors"
	"net"
	"net/url"
	"testing"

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
			for _, mix := range []string{"E", "F"} {
				t.Run(mix, func(t *testing.T) {
					cfg.Workload = mix
					control := runCell(t.Context(), cfg, controlBackend(""))
					requirePass(t, control)
					r := runCell(t.Context(), cfg, openBackend)
					requirePass(t, r)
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
