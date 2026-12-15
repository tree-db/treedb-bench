package main

import (
	"context"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	"github.com/lib/pq"
	_ "treedb.dev/sql"
)

type sqlClient struct {
	conn     *sql.Conn
	table    string
	inserts  map[int]string
	document bool
}

func openBackend(ctx context.Context, cfg config) (backend, error) {
	if cfg.Arm == nativeWire {
		return openNativeBackend(ctx, cfg)
	}
	return openSQLBackend(ctx, cfg)
}

func openSQLBackend(ctx context.Context, cfg config) (b backend, err error) {
	var db *sql.DB
	if cfg.Arm == embeddedSQL {
		dir, err := makeDatabaseDir(cfg.Dir)
		if err != nil {
			return b, err
		}
		b.cleanup = func(context.Context) error { return os.RemoveAll(dir) }
		dsn := (&url.URL{Scheme: "file", Path: dir}).String()
		db, err = sql.Open("treedb", dsn)
		if err != nil {
			return b, err
		}
		b.ackEvidence = "embedded SQL driver command-wal-durable"
	} else {
		connector, err := pq.NewConnector(cfg.DSN)
		if err != nil {
			return b, err
		}
		db = sql.OpenDB(pqDeadlineConnector{Connector: connector, timeout: cfg.OpTimeout})
	}
	db.SetMaxOpenConns(cfg.Clients + 1)
	db.SetMaxIdleConns(cfg.Clients + 1)
	table := pq.QuoteIdentifier(cfg.Target)
	var admin *sqlClient
	var createAttempted bool
	cleanDir := b.cleanup
	b.cleanup = func(ctx context.Context) error {
		var err error
		if admin != nil {
			if createAttempted && cfg.Arm != embeddedSQL {
				// The original connection may have been canceled. Return it
				// before requesting a connection to remove the owned table.
				err = admin.close()
				_, dropErr := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table)
				err = errors.Join(err, dropErr)
			} else {
				err = admin.close()
			}
		}
		err = errors.Join(err, db.Close())
		if cleanDir != nil {
			err = errors.Join(err, cleanDir(ctx))
		}
		return err
	}

	b.connect = func(ctx context.Context) (client, error) {
		conn, err := db.Conn(ctx)
		if err != nil {
			return nil, err
		}
		if cfg.Arm == postgres || cfg.Arm == postgresFDW {
			if err := verifyPostgresSettings(ctx, conn); err != nil {
				return nil, errors.Join(err, conn.Close())
			}
		}
		return &sqlClient{conn: conn, table: table, inserts: make(map[int]string), document: cfg.Arm == pgwireDoc}, nil
	}

	var base client
	base, err = b.connect(ctx)
	if err != nil {
		return b, err
	}
	admin = base.(*sqlClient)
	b.admin = admin
	if isExternalSQL(cfg.Arm) {
		var version string
		if err := admin.conn.QueryRowContext(ctx, "SELECT version()").Scan(&version); err != nil {
			return b, err
		}
		pgwire := cfg.Arm == pgwireRow || cfg.Arm == pgwireDoc
		if strings.Contains(version, "(TreeDB)") != pgwire {
			return b, fmt.Errorf("server version %q is inconsistent with arm %q", version, cfg.Arm)
		}
		switch cfg.Arm {
		case pgwireRow, pgwireDoc:
			b.ackEvidence = "TreeDB pgwire autocommit with launcher-verified " + cfg.ServerDurability + " server"
		case postgres:
			b.ackEvidence = "PostgreSQL fsync=on and synchronous_commit=on"
		case postgresFDW:
			b.ackEvidence = "PostgreSQL fsync=on and synchronous_commit=on with launcher-verified " + cfg.ServerDurability + " FDW owner"
		}
	}
	if cfg.Precreated {
		return b, validateSQLTarget(ctx, cfg, admin)
	}

	ddl := "CREATE TABLE " + table + " (id BIGINT PRIMARY KEY, bucket BIGINT NOT NULL, payload BYTEA NOT NULL)"
	switch cfg.Arm {
	case embeddedSQL, pgwireRow:
		ddl += " ENGINE = row"
	case postgres:
		ddl += " USING heap"
	case pgwireDoc:
		ddl = "CREATE TABLE " + table + " (id BIGINT, bucket BIGINT, payload BYTEA) ENGINE = document WITH (document_format = 'bson')"
	}
	createAttempted = true
	if _, err := admin.conn.ExecContext(ctx, ddl); err != nil {
		return b, classifySQL(err)
	}
	if cfg.Arm == pgwireDoc {
		index := pq.QuoteIdentifier(cfg.Target + "_id_idx")
		_, err = admin.conn.ExecContext(ctx, "CREATE UNIQUE INDEX "+index+" ON "+table+" (id ASC) WITH (value_type='int64')")
	}
	return b, classifySQL(err)
}

func makeDatabaseDir(path string) (string, error) {
	if path == "" {
		return os.MkdirTemp("", "pg-ycsb-")
	}
	absolute, err := filepath.Abs(path)
	if err != nil {
		return "", err
	}
	return absolute, os.Mkdir(absolute, 0700)
}

func verifyPostgresSettings(ctx context.Context, conn *sql.Conn) error {
	for _, parameter := range []string{"fsync", "synchronous_commit"} {
		var value string
		if err := conn.QueryRowContext(ctx, "SHOW "+parameter).Scan(&value); err != nil {
			return fmt.Errorf("verify PostgreSQL %s: %w", parameter, err)
		}
		if value != "on" {
			return fmt.Errorf("require PostgreSQL %s=on, got %q", parameter, value)
		}
	}
	return nil
}

func validateSQLTarget(ctx context.Context, cfg config, c *sqlClient) error {
	switch cfg.Arm {
	case postgresFDW:
		const query = `SELECT d.fdwname, COALESCE(
			(SELECT option_value FROM pg_options_to_table(t.ftoptions) WHERE option_name = 'store'), '')
			FROM pg_foreign_table t
			JOIN pg_foreign_server s ON s.oid = t.ftserver
			JOIN pg_foreign_data_wrapper d ON d.oid = s.srvfdw
			WHERE t.ftrelid = to_regclass($1)`
		var wrapper, store string
		err := c.conn.QueryRowContext(ctx, query, c.table).Scan(&wrapper, &store)
		if err != nil {
			return fmt.Errorf("identify PostgreSQL foreign table: %w", err)
		}
		if wrapper != "treedb_ipc" || store == "" || store == "echo" {
			return fmt.Errorf("require a persistent treedb_ipc foreign table, got wrapper=%q store=%q", wrapper, store)
		}
	case postgres:
		var kind, persistence, method string
		var indexedID bool
		const query = `SELECT c.relkind, c.relpersistence, COALESCE(a.amname, ''), EXISTS (
			SELECT 1 FROM pg_index i
			JOIN pg_class idx ON idx.oid = i.indexrelid
			JOIN pg_am iam ON iam.oid = idx.relam
			JOIN pg_attribute id ON id.attrelid = c.oid AND id.attnum = i.indkey[0]
			WHERE i.indrelid = c.oid AND id.attname = 'id' AND id.atttypid = 'bigint'::regtype
				AND iam.amname = 'btree' AND i.indnkeyatts = 1 AND i.indisprimary
				AND i.indisvalid AND i.indisready AND i.indislive AND i.indimmediate
				AND i.indpred IS NULL)
			FROM pg_class c LEFT JOIN pg_am a ON a.oid = c.relam
			WHERE c.oid = to_regclass($1)`
		err := c.conn.QueryRowContext(ctx, query, c.table).Scan(&kind, &persistence, &method, &indexedID)
		if err != nil {
			return fmt.Errorf("identify PostgreSQL table: %w", err)
		}
		if kind != "r" || persistence != "p" || method != "heap" {
			return fmt.Errorf("require a logged PostgreSQL heap table, got relkind=%q relpersistence=%q access_method=%q", kind, persistence, method)
		}
		if !indexedID {
			return errors.New("require a usable B-tree primary key on the PostgreSQL heap table's bigint id column")
		}
	case pgwireRow, pgwireDoc:
		return validatePGWireTable(ctx, cfg, c.conn)
	}
	return nil
}

func validatePGWireTable(ctx context.Context, cfg config, conn *sql.Conn) error {
	rows, err := conn.QueryContext(ctx, "SHOW TABLES")
	if err != nil {
		return fmt.Errorf("identify TreeDB pgwire table: %w", err)
	}
	defer rows.Close()
	wantEngine := "row"
	if cfg.Arm == pgwireDoc {
		wantEngine = "document"
	}
	for rows.Next() {
		var name, engine, layout, format string
		var sidecars bool
		var indexes int
		if err := rows.Scan(&name, &engine, &layout, &format, &sidecars, &indexes); err != nil {
			return fmt.Errorf("identify TreeDB pgwire table: %w", err)
		}
		if name != cfg.Target {
			continue
		}
		if engine != wantEngine {
			return fmt.Errorf("require TreeDB engine %s, got %q", wantEngine, engine)
		}
		if cfg.Arm == pgwireDoc && format != "bson" {
			return fmt.Errorf("require TreeDB document_format=bson, got %q", format)
		}
		if cfg.Arm != pgwireDoc {
			return nil
		}
		if err := rows.Close(); err != nil {
			return err
		}
		return validatePGWireDocumentIndex(ctx, cfg.Target, conn)
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("identify TreeDB pgwire table: %w", err)
	}
	return fmt.Errorf("TreeDB pgwire table %q does not exist", cfg.Target)
}

func validatePGWireDocumentIndex(ctx context.Context, table string, conn *sql.Conn) error {
	// The TreeDB virtual catalog exposes uniqueness, arity, and the index
	// name. The launcher supplies the id field and int64 index definition.
	const query = `SELECT i.indnatts, i.indisunique, i.indisvalid
		FROM pg_catalog.pg_index i
		JOIN pg_catalog.pg_class t ON t.oid = i.indrelid
		JOIN pg_catalog.pg_class ix ON ix.oid = i.indexrelid
		WHERE t.relname = $1 AND ix.relname = $2 AND t.relnamespace = 2200`
	var columns int
	var unique, valid bool
	err := conn.QueryRowContext(ctx, query, table, table+"_id_idx").Scan(&columns, &unique, &valid)
	if err != nil && !errors.Is(err, sql.ErrNoRows) {
		return fmt.Errorf("identify TreeDB document id index: %w", err)
	}
	if columns != 1 || !unique || !valid {
		return fmt.Errorf("require a valid, single-column unique TreeDB document index named %q", table+"_id_idx")
	}
	return nil
}

func (c *sqlClient) insert(ctx context.Context, rows []record) error {
	query := c.inserts[len(rows)]
	if query == "" {
		var b strings.Builder
		b.WriteString("INSERT INTO " + c.table + " (id, bucket, payload) VALUES ")
		parameters := "($%d,$%d,$%d)"
		if c.document {
			// The document table lacks a row schema for pgwire bind type inference.
			parameters = "($%d::bigint,$%d::bigint,$%d::bytea)"
		}
		for i := range rows {
			if i > 0 {
				b.WriteString(",")
			}
			fmt.Fprintf(&b, parameters, 3*i+1, 3*i+2, 3*i+3)
		}
		query = b.String()
		c.inserts[len(rows)] = query
	}
	args := make([]any, 0, 3*len(rows))
	for _, row := range rows {
		args = append(args, row.ID, row.Bucket, c.payloadParameter(row.Payload))
	}
	result, err := c.conn.ExecContext(ctx, query, args...)
	return checkAffected(result, err, len(rows))
}

func (c *sqlClient) update(ctx context.Context, row record) error {
	update := "UPDATE " + c.table + " SET payload=$2 WHERE id=$1"
	if c.document {
		update = "UPDATE " + c.table + " SET payload=$2::bytea WHERE id=$1::bigint"
	}
	result, err := c.conn.ExecContext(ctx, update, row.ID, c.payloadParameter(row.Payload))
	return checkAffected(result, err, 1)
}

// pgwire document parameters can be described as text even when the
// expression casts to bytea. Supply the PostgreSQL hex representation so
// the result is the same regardless of parameter type inference.
func (c *sqlClient) payloadParameter(payload []byte) any {
	if c.document {
		return `\x` + hex.EncodeToString(payload)
	}
	return payload
}

func checkAffected(result sql.Result, err error, want int) error {
	if err != nil {
		return classifySQL(err)
	}
	n, err := result.RowsAffected()
	if err != nil {
		return err
	}
	if n != int64(want) {
		return fmt.Errorf("affected %d rows, expected %d", n, want)
	}
	return nil
}

func (c *sqlClient) read(ctx context.Context, id int64) (record, error) {
	var row record
	query := "SELECT id,bucket,payload FROM " + c.table + " WHERE id=$1"
	if c.document {
		query += "::bigint"
	}
	err := c.conn.QueryRowContext(ctx, query, id).Scan(&row.ID, &row.Bucket, &row.Payload)
	return row, classifySQL(err)
}

func (c *sqlClient) scan(ctx context.Context, first, last int64) ([]record, error) {
	bounds := " WHERE id >= $1 AND id <= $2"
	if c.document {
		bounds = " WHERE id >= $1::bigint AND id <= $2::bigint"
	}
	rows, err := c.conn.QueryContext(ctx, "SELECT id,bucket,payload FROM "+c.table+bounds+" ORDER BY id", first, last)
	if err != nil {
		return nil, classifySQL(err)
	}
	defer rows.Close()
	out := make([]record, 0, last-first+1)
	for rows.Next() {
		var row record
		if err := rows.Scan(&row.ID, &row.Bucket, &row.Payload); err != nil {
			return nil, classifySQL(err)
		}
		out = append(out, row)
		if len(out) > int(last-first+1) {
			return nil, errors.New("range returned too many records")
		}
	}
	return out, classifySQL(rows.Err())
}

func (c *sqlClient) count(ctx context.Context) (n int64, err error) {
	err = c.conn.QueryRowContext(ctx, "SELECT count(*) FROM "+c.table).Scan(&n)
	return n, classifySQL(err)
}

func (c *sqlClient) close() error {
	return c.conn.Close()
}

func classifySQL(err error) error {
	var pgerr *pq.Error
	if errors.As(err, &pgerr) && pgerr.Code == "0A000" {
		return errors.Join(errUnsupported, err)
	}
	return err
}
