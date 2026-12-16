package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/lib/pq"
	treedb "treedb.dev"
	"treedb.dev/collections"
	backenddb "treedb.dev/engine/db"
	"treedb.dev/protocol/nativewire"
	"treedb.dev/protocol/pgwire"
)

func TestInvalidSQLDSNArtifact(t *testing.T) {
	previousSHA := engineBuildSHA
	engineBuildSHA = strings.Repeat("a", 40)
	t.Cleanup(func() { engineBuildSHA = previousSHA })
	var stdout, stderr bytes.Buffer
	const secret = "synthetic-test-password"
	code := cli(t.Context(), []string{"-arm", "postgres", "-dsn", "postgres://benchmark:" + secret + "@127.0.0.1/db%xx"}, &stdout, &stderr)
	if code != 1 || !strings.Contains(stdout.String(), `"reason":"setup: invalid SQL DSN"`) ||
		strings.Contains(stdout.String(), secret) || strings.Contains(stderr.String(), secret) {
		t.Fatal("malformed DSN must fail with a credential-free JSON result")
	}
}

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

func TestPrecreatedTargetSchema(t *testing.T) {
	pgwireDSN := startPGWireSmoke(t)
	nativeAddr := startNativeSmoke(t)
	pgDSN := os.Getenv("PG_YCSB_TEST_PG17_DSN")
	fdwServer := os.Getenv("PG_YCSB_TEST_FDW_SERVER")

	const (
		heapColumns    = "id BIGINT PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL"
		foreignColumns = "id BIGINT NOT NULL, bucket BIGINT NOT NULL, payload BYTEA NOT NULL"
		document       = "CREATE TABLE @target (id BIGINT, bucket BIGINT, payload BYTEA) ENGINE = document WITH (document_format = 'bson')"
		heap           = "CREATE TABLE @target (" + heapColumns + ") USING heap"
		foreign        = "CREATE FOREIGN TABLE @target (" + foreignColumns + ") SERVER @server OPTIONS (store 'bench')"
		heapKey        = "usable B-tree primary key"
		heapFields     = "require bigint id, bigint bucket, and bytea payload"
		foreignFields  = "require exactly three FDW columns in order"
	)
	normalIndex := collections.IndexDefinition{Name: nativeIDIndex, Field: "id", ValueType: collections.IndexValueInt64, Unique: true}
	wrongField := normalIndex
	wrongField.Field = "bucket"
	wrongCodec := normalIndex
	wrongCodec.ValueType = collections.IndexValueBSONOrderedV2
	sparseIndex := normalIndex
	sparseIndex.Sparse = true

	for _, test := range []struct {
		name, arm, want, reason string
		ddl                     []string
		index                   *collections.IndexDefinition
		format                  collections.DocumentFormat
		initialRows             int
	}{
		{name: "native canonical", arm: nativeWire, want: "passed", index: &normalIndex},
		{name: "native JSON collection", arm: nativeWire, want: "failed", reason: "require a BSON document collection", index: &normalIndex, format: collections.DocumentFormatJSON},
		{name: "native wrong field", arm: nativeWire, want: "unsupported", reason: "requires an unfiltered unique ascending int64 id index", index: &wrongField},
		{name: "native wrong codec", arm: nativeWire, want: "unsupported", reason: "requires an unfiltered unique ascending int64 id index", index: &wrongCodec},
		{name: "native sparse", arm: nativeWire, want: "unsupported", reason: "requires an unfiltered unique ascending int64 id index", index: &sparseIndex},
		{name: "row canonical", arm: pgwireRow, want: "unsupported", reason: "cannot verify a precreated row", ddl: []string{"CREATE TABLE @target (" + heapColumns + ") ENGINE = row"}},
		{name: "row wrong key", arm: pgwireRow, want: "unsupported", reason: "cannot verify a precreated row", ddl: []string{"CREATE TABLE @target (id BIGINT, bucket BIGINT PRIMARY KEY, payload BYTEA) ENGINE = row"}},
		{name: "document canonical", arm: pgwireDoc, want: "unsupported", reason: "cannot verify a precreated document", ddl: []string{
			document,
			"CREATE UNIQUE INDEX @index ON @target (id ASC) WITH (value_type='int64')",
		}},
		{name: "document wrong key", arm: pgwireDoc, want: "unsupported", reason: "cannot verify a precreated document", ddl: []string{
			document,
			"CREATE UNIQUE INDEX @index ON @target (bucket ASC) WITH (value_type='int64')",
		}},
		{name: "heap canonical", arm: postgres, want: "passed", ddl: []string{heap}},
		{name: "heap missing key", arm: postgres, want: "failed", reason: heapKey, ddl: []string{"CREATE TABLE @target (" + foreignColumns + ")", "CREATE UNIQUE INDEX @index ON @target (id) WHERE id > 0"}},
		{name: "heap wrong key", arm: postgres, want: "failed", reason: heapKey, ddl: []string{"CREATE TABLE @target (id BIGINT, bucket BIGINT PRIMARY KEY, payload BYTEA)"}},
		{name: "heap wrong id type", arm: postgres, want: "failed", reason: heapKey, ddl: []string{"CREATE TABLE @target (id INT PRIMARY KEY, bucket BIGINT, payload BYTEA)"}},
		{name: "heap wrong bucket type", arm: postgres, want: "failed", reason: heapFields, ddl: []string{"CREATE TABLE @target (id BIGINT PRIMARY KEY, bucket INT, payload BYTEA)"}},
		{name: "heap wrong payload type", arm: postgres, want: "failed", reason: heapFields, ddl: []string{"CREATE TABLE @target (id BIGINT PRIMARY KEY, bucket BIGINT, payload TEXT)"}},
		{name: "heap unlogged", arm: postgres, want: "failed", reason: "require a logged PostgreSQL heap table", ddl: []string{"CREATE UNLOGGED TABLE @target (" + heapColumns + ")"}},
		{name: "heap nonempty", arm: postgres, want: "failed", reason: "expected an empty target", ddl: []string{heap, "INSERT INTO @target VALUES (1, 5, decode('1234', 'hex'))"}, initialRows: 1},
		{name: "FDW canonical", arm: postgresFDW, want: "passed", ddl: []string{foreign}},
		{name: "FDW echo", arm: postgresFDW, want: "failed", reason: "require a persistent treedb_ipc foreign table", ddl: []string{
			"CREATE FOREIGN TABLE @target (" + foreignColumns + ") SERVER @server OPTIONS (store 'echo')",
		}},
		{name: "FDW wrong id type", arm: postgresFDW, want: "failed", reason: foreignFields, ddl: []string{
			"CREATE FOREIGN TABLE @target (id INT, bucket BIGINT, payload BYTEA) SERVER @server OPTIONS (store 'bench')",
		}},
		{name: "FDW wrong bucket type", arm: postgresFDW, want: "failed", reason: foreignFields, ddl: []string{
			"CREATE FOREIGN TABLE @target (id BIGINT, bucket INT, payload BYTEA) SERVER @server OPTIONS (store 'bench')",
		}},
		{name: "FDW wrong payload type", arm: postgresFDW, want: "failed", reason: foreignFields, ddl: []string{
			"CREATE FOREIGN TABLE @target (id BIGINT, bucket BIGINT, payload TEXT) SERVER @server OPTIONS (store 'bench')",
		}},
		{name: "FDW wrong order", arm: postgresFDW, want: "failed", reason: foreignFields, ddl: []string{
			"CREATE FOREIGN TABLE @target (bucket BIGINT, id BIGINT, payload BYTEA) SERVER @server OPTIONS (store 'bench')",
		}},
		{name: "FDW extra column", arm: postgresFDW, want: "failed", reason: foreignFields, ddl: []string{
			"CREATE FOREIGN TABLE @target (id BIGINT, bucket BIGINT, payload BYTEA, extra TEXT) SERVER @server OPTIONS (store 'bench')",
		}},
	} {
		t.Run(test.name, func(t *testing.T) {
			cfg := testConfig()
			cfg.Arm, cfg.Precreated = test.arm, true
			cfg.Workload, cfg.Records, cfg.Clients, cfg.WarmupOps, cfg.Ops, cfg.LoadBatch = "C", 16, 1, 0, 16, 16
			cfg.Target = "schema_" + strings.ToLower(rand.Text())
			if test.arm == nativeWire {
				cfg.NativeAddr = nativeAddr
				wire, err := nativewire.DialContext(t.Context(), "tcp", nativeAddr)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() { _ = wire.Close() })
				format := test.format
				if format == "" {
					format = collections.DocumentFormatBSON
				}
				meta := collections.CollectionMeta{
					Name:    cfg.Target,
					Options: collections.CollectionOptions{DocumentFormat: format},
					Indexes: []collections.IndexDefinition{*test.index},
				}
				if _, err := wire.CreateCollection(nativeMetadataContext(t.Context()), meta); err != nil {
					t.Fatal(err)
				}
				checkPrecreatedResult(t, runCell(t.Context(), cfg, openBackend), test.want, test.reason, cfg.Records)
				if _, err := wire.OpenCollection(t.Context(), cfg.Target); err != nil {
					t.Fatalf("precreated collection became inaccessible: %v", err)
				}
				return
			}

			cfg.DSN = pgwireDSN
			cfg.ServerDurability = "durable"
			if test.arm == postgres || test.arm == postgresFDW {
				if pgDSN == "" || (test.arm == postgresFDW && fdwServer == "") {
					t.Skip("requires an isolated PostgreSQL 17 test cluster and, for FDW cases, a private durable TreeDB owner")
				}
				cfg.DSN = pgDSN
				cfg.ServerDurability = ""
				if test.arm == postgresFDW {
					cfg.ServerDurability = "command-wal-durable"
				}
			}
			db, err := sql.Open("postgres", cfg.DSN)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			target := pq.QuoteIdentifier(cfg.Target)
			expand := strings.NewReplacer("@target", target, "@index", pq.QuoteIdentifier(cfg.Target+"_idx"), "@server", pq.QuoteIdentifier(fdwServer))
			for i, statement := range test.ddl {
				if _, err := db.ExecContext(t.Context(), expand.Replace(statement)); err != nil {
					t.Fatal(err)
				}
				if i == 0 && (test.arm == postgres || test.arm == postgresFDW) {
					t.Cleanup(func() {
						ctx, cancel := context.WithTimeout(context.WithoutCancel(t.Context()), cfg.OpTimeout)
						defer cancel()
						drop := "DROP TABLE "
						if test.arm == postgresFDW {
							drop = "DROP FOREIGN TABLE "
						}
						if _, err := db.ExecContext(ctx, drop+target); err != nil {
							t.Error(err)
						}
					})
				}
			}
			checkPrecreatedResult(t, runCell(t.Context(), cfg, openBackend), test.want, test.reason, cfg.Records)
			if test.arm == postgresFDW && test.want != "passed" {
				// The FDW itself refuses DML on these fixture layouts.
				return
			}
			expectedRows := test.initialRows
			if test.want == "passed" {
				expectedRows = cfg.Records
			}
			var rows int
			if err := db.QueryRowContext(t.Context(), "SELECT COUNT(*) FROM "+target).Scan(&rows); err != nil || rows != expectedRows {
				t.Fatalf("precreated table has %d rows and error %v, want %d rows", rows, err, expectedRows)
			}
		})
	}
}

func checkPrecreatedResult(t *testing.T, r result, status, reason string, records int) {
	t.Helper()
	if r.Status != status || !strings.Contains(r.Reason, reason) || r.CleanupError != "" {
		t.Fatalf("precreated target got %s, reason %q, cleanup %q", r.Status, r.Reason, r.CleanupError)
	}
	if status == "passed" {
		requirePass(t, r)
		if r.Load.AcknowledgedRows != records {
			t.Fatalf("load acknowledged %d rows, want %d", r.Load.AcknowledgedRows, records)
		}
	} else if r.Load.AttemptedRows != 0 {
		t.Fatalf("precreated target rejected after attempting to load %d rows", r.Load.AttemptedRows)
	}
}

func TestSQLPointReadRejectsDuplicates(t *testing.T) {
	db, err := sql.Open("postgres", startPGWireSmoke(t))
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	conn, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	if _, err := conn.ExecContext(ctx, "CREATE TABLE ycsb_duplicates (id BIGINT, bucket BIGINT PRIMARY KEY, payload BYTEA) ENGINE = row"); err != nil {
		t.Fatal(err)
	}
	if _, err := conn.ExecContext(ctx, "INSERT INTO ycsb_duplicates VALUES ($1,$2,$3),($1,$4,$3),($5,$6,$3)", int64(1), int64(11), []byte{0x12}, int64(12), int64(2), int64(13)); err != nil {
		t.Fatal(err)
	}
	c := sqlClient{conn: conn, table: "ycsb_duplicates"}
	if _, err := c.read(ctx, 1); err == nil || err.Error() != "point read returned more than one record" {
		t.Fatalf("expected duplicate-match error, got %v", err)
	}
	got, err := c.read(ctx, 2)
	if err != nil || got.ID != 2 || got.Bucket != 13 || len(got.Payload) != 1 || got.Payload[0] != 0x12 {
		t.Fatalf("expected one record after duplicate-match error, got %+v and error %v", got, err)
	}
	if _, err := c.read(ctx, 3); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("expected sql.ErrNoRows, got %v", err)
	}
}

func TestSQLWireDeadline(t *testing.T) {
	for _, stage := range []string{"startup", "query"} {
		t.Run(stage, func(t *testing.T) {
			testSQLWireDeadline(t, stage)
		})
	}
}

type lateExecDriver struct {
	driver.Conn
	cancel context.CancelFunc
}

func (d lateExecDriver) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	d.cancel()
	return driver.RowsAffected(2), nil
}

func TestSQLWireRetainsLateAcknowledgment(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	wire, peer := net.Pipe()
	defer wire.Close()
	defer peer.Close()
	conn := pqDeadlineConn{Conn: lateExecDriver{cancel: cancel}, wire: wire}
	res, err := conn.ExecContext(ctx, "INSERT", nil)
	if err := checkAffected(res, err, 2); err != nil {
		t.Fatalf("expected acknowledged insert: %v", err)
	}
	if err := finishOperation(ctx, cancel, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected canceled operation: %v", err)
	}
	if !conn.canceled {
		t.Fatal("canceled connection remained reusable")
	}
}

func TestSQLCreateRejectionCertainty(t *testing.T) {
	for _, tc := range []struct {
		name     string
		err      error
		rejected bool
	}{
		{"TreeDB commit ambiguity", &pq.Error{Severity: "ERROR", Code: "XX000", Message: "commit outcome ambiguous: journal write failed"}, false},
		{"ordinary internal failure", &pq.Error{Severity: "ERROR", Code: "XX000", Message: "invalid catalog entry"}, true},
		{"statement completion unknown", &pq.Error{Severity: "ERROR", Code: "40003"}, false},
		{"duplicate table", &pq.Error{Severity: "ERROR", Code: "42P07"}, true},
		{"connection failed", &pq.Error{Severity: "FATAL", Code: "08006"}, false},
		{"no server response", context.DeadlineExceeded, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := sqlCreateRejected(tc.err); got != tc.rejected {
				t.Errorf("sqlCreateRejected(%v) = %t, want %t", tc.err, got, tc.rejected)
			}
		})
	}
}

func TestPostgresOwnedTargetCreate(t *testing.T) {
	dsn := os.Getenv("PG_YCSB_TEST_PG17_DSN")
	if dsn == "" {
		t.Skip("requires an isolated PostgreSQL 17 test cluster")
	}
	db, err := sql.Open("postgres", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	ctx := t.Context()
	exec := func(query string, args ...any) {
		t.Helper()
		if _, err := db.ExecContext(ctx, query, args...); err != nil {
			t.Fatal(err)
		}
	}

	cfg := testConfig()
	cfg.Arm, cfg.DSN = postgres, dsn
	cfg.Target = "owned_" + strings.ToLower(rand.Text())
	first, err := openBackend(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := first.cleanup(ctx); err != nil {
			t.Error(err)
		}
	}()
	table := pq.QuoteIdentifier(cfg.Target)
	exec("INSERT INTO " + table + " VALUES (1, 2, decode('a1', 'hex'))")
	duplicate, err := openBackend(ctx, cfg)
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) || pgErr.Code != "42P07" {
		t.Fatalf("duplicate create error: %v", err)
	}
	if err := duplicate.cleanup(ctx); err != nil {
		t.Fatalf("definitely rejected CREATE needs no reconciliation: %v", err)
	}
	var bucket int
	if err := db.QueryRowContext(ctx, "SELECT bucket FROM "+table+" WHERE id=1").Scan(&bucket); err != nil || bucket != 2 {
		t.Fatalf("duplicate create affected existing table: bucket=%d err=%v", bucket, err)
	}

	// Hold an advisory lock at the end of CREATE, before its transaction
	// commits. The runner's CREATE times out without knowing its outcome.
	exec(`CREATE FUNCTION ycsb_delayed_create() RETURNS event_trigger AS $$
		BEGIN PERFORM pg_advisory_xact_lock(2486274); END; $$ LANGUAGE plpgsql`)
	defer exec("DROP FUNCTION ycsb_delayed_create()")
	exec(`CREATE EVENT TRIGGER ycsb_delayed_create ON ddl_command_end
		WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION ycsb_delayed_create()`)
	defer exec("DROP EVENT TRIGGER ycsb_delayed_create")
	guard, err := db.Conn(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer guard.Close()
	if _, err := guard.ExecContext(ctx, "SELECT pg_advisory_lock(2486274)"); err != nil {
		t.Fatal(err)
	}
	defer func() { _, _ = guard.ExecContext(ctx, "SELECT pg_advisory_unlock_all()") }()
	cfg.Target = "delayed_" + strings.ToLower(rand.Text())
	cfg.OpTimeout = 250 * time.Millisecond
	r := runCell(ctx, cfg, openBackend)
	if r.Status != "failed" || !strings.Contains(r.Reason, "deadline exceeded") ||
		!strings.Contains(r.CleanupError, "CREATE outcome unknown") || !strings.Contains(r.CleanupError, r.ActualTarget) {
		t.Fatalf("unacknowledged CREATE must report the target for reconciliation: %+v", r)
	}
	var blockedCreate bool
	if err := db.QueryRowContext(ctx, `SELECT EXISTS (
		SELECT 1 FROM pg_stat_activity WHERE wait_event = 'advisory'
		AND query LIKE '%' || $1 || '%')`, r.ActualTarget).Scan(&blockedCreate); err != nil || !blockedCreate {
		t.Fatalf("expected an in-flight CREATE after disconnect: blocked=%v err=%v", blockedCreate, err)
	}
	if _, err := guard.ExecContext(ctx, "SELECT pg_advisory_unlock(2486274)"); err != nil {
		t.Fatal(err)
	}
	finishCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if _, err := guard.ExecContext(finishCtx, "SELECT pg_advisory_lock(2486274)"); err != nil {
		t.Fatalf("timed-out CREATE did not finish: %v", err)
	}
	defer exec("DROP TABLE IF EXISTS " + pq.QuoteIdentifier(r.ActualTarget))
	var present bool
	if err := db.QueryRowContext(ctx, "SELECT to_regclass($1) IS NOT NULL", r.ActualTarget).Scan(&present); err != nil || !present {
		t.Fatalf("the CREATE was expected to commit during reconciliation: present=%v err=%v", present, err)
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
	case <-time.After(2 * time.Second):
		t.Fatalf("wire %s did not reach the accepting listener", stage)
	}
}

type noNativeSmokeMutations struct{}

func (noNativeSmokeMutations) SubmitCommandEntryV1(context.Context, []byte, nativewire.ClusterRequestMetadata) (nativewire.ClusterSubmitResult, error) {
	return nativewire.ClusterSubmitResult{}, errors.New("unexpected mutation submission")
}

func TestNativeUnsupportedCount(t *testing.T) {
	addr, manager := startNativeSmokeWithSubmitter(t, noNativeSmokeMutations{})
	const target = "unsupported_count"
	_, err := manager.CreateCollection(&collections.CollectionMeta{
		Name:    target,
		Options: collections.CollectionOptions{DocumentFormat: collections.DocumentFormatBSON},
		Indexes: []collections.IndexDefinition{{Name: nativeIDIndex, Field: "id", ValueType: collections.IndexValueInt64, Unique: true}},
	})
	if err != nil {
		t.Fatal(err)
	}
	cfg := testConfig()
	cfg.Arm, cfg.NativeAddr, cfg.Target, cfg.Precreated = nativeWire, addr, target, true
	b, err := openNativeBackend(t.Context(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := b.cleanup(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	_, err = b.admin.count(t.Context())
	var remote *nativewire.WireError
	if !errors.Is(err, errUnsupported) || !errors.As(err, &remote) || !strings.Contains(remote.Message, "local-only command") {
		t.Fatalf("count error = %v, want unsupported status with the remote error", err)
	}
	previousSHA := engineBuildSHA
	engineBuildSHA = strings.Repeat("a", 40)
	t.Cleanup(func() { engineBuildSHA = previousSHA })
	var stdout, stderr bytes.Buffer
	code := cli(t.Context(), []string{"-arm", nativeWire, "-native-addr", addr, "-target", target, "-precreated"}, &stdout, &stderr)
	if code != 2 || !strings.Contains(stdout.String(), `"status":"unsupported"`) ||
		!strings.Contains(stdout.String(), "local-only command") || stderr.Len() != 0 {
		t.Fatalf("CLI status = %d, stdout = %s, stderr = %s", code, stdout.String(), stderr.String())
	}
}

func startNativeSmoke(t *testing.T) string {
	t.Helper()
	addr, _ := startNativeSmokeWithSubmitter(t, nil)
	return addr
}

func startNativeSmokeWithSubmitter(t *testing.T, submitter nativewire.ClusterSubmitter) (string, *collections.CollectionManager) {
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
	server := nativewire.NewServer(nativewire.ServerOptions{Collections: manager, Backend: engine, ClusterSubmitter: submitter})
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
	return listener.Addr().String(), manager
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
