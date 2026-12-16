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
	if cfg.Precreated {
		switch cfg.Arm {
		case pgwireRow:
			return b, fmt.Errorf("%w: TreeDB pgwire cannot verify a precreated row table's bigint id primary key; omit -precreated", errUnsupported)
		case pgwireDoc:
			return b, fmt.Errorf("%w: TreeDB pgwire cannot verify a precreated document table's id index field and value type; omit -precreated", errUnsupported)
		}
	}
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
			return b, errors.New("invalid SQL DSN")
		}
		db = sql.OpenDB(pqDeadlineConnector{Connector: connector, timeout: cfg.OpTimeout})
	}
	db.SetMaxOpenConns(cfg.Clients + 1)
	db.SetMaxIdleConns(cfg.Clients + 1)
	table := pq.QuoteIdentifier(cfg.Target)
	var admin *sqlClient
	var created, createUncertain bool
	cleanDir := b.cleanup
	b.cleanup = func(ctx context.Context) error {
		var err error
		if admin != nil {
			err = admin.close()
			switch {
			case created && cfg.Arm != embeddedSQL:
				_, dropErr := db.ExecContext(ctx, "DROP TABLE IF EXISTS "+table)
				err = errors.Join(err, dropErr)
			case createUncertain && cfg.Arm != embeddedSQL:
				err = errors.Join(err, fmt.Errorf("CREATE outcome unknown for %q; reconcile the target after the server finishes", cfg.Target))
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
	if _, err := admin.conn.ExecContext(ctx, ddl); err != nil {
		createUncertain = !sqlCreateRejected(err)
		return b, classifySQL(err)
	}
	created = true
	if cfg.Arm == pgwireDoc {
		index := pq.QuoteIdentifier(cfg.Target + "_id_idx")
		_, err = admin.conn.ExecContext(ctx, "CREATE UNIQUE INDEX "+index+" ON "+table+" (id ASC) WITH (value_type='int64')")
	}
	return b, classifySQL(err)
}

func sqlCreateRejected(err error) bool {
	var pgErr *pq.Error
	if !errors.As(err, &pgErr) || pgErr.Severity != "ERROR" {
		return false
	}
	// The pinned TreeDB server reports ErrCommitAmbiguous as XX000.
	if pgErr.Code == "XX000" && strings.HasPrefix(pgErr.Message, "commit outcome ambiguous:") {
		return false
	}
	return pgErr.Code != "40003" && pgErr.Code.Class() != "08"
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
	default:
		return nil
	}
	return validatePostgresFields(ctx, c, cfg.Arm == postgresFDW)
}

func validatePostgresFields(ctx context.Context, c *sqlClient, foreign bool) error {
	// The FDW replay ABI reads exactly three columns in physical order.
	const query = `SELECT COUNT(*) FILTER (WHERE NOT attisdropped AND (
			(attname = 'id' AND atttypid = 'bigint'::regtype AND (NOT $2::bool OR attnum = 1))
			OR (attname = 'bucket' AND atttypid = 'bigint'::regtype AND (NOT $2::bool OR attnum = 2))
			OR (attname = 'payload' AND atttypid = 'bytea'::regtype AND (NOT $2::bool OR attnum = 3)))) = 3
			AND (NOT $2::bool OR COUNT(*) = 3)
		FROM pg_attribute WHERE attrelid = to_regclass($1) AND attnum > 0`
	var matches bool
	if err := c.conn.QueryRowContext(ctx, query, c.table, foreign).Scan(&matches); err != nil {
		return fmt.Errorf("identify benchmark columns: %w", err)
	}
	if !matches {
		if foreign {
			return errors.New("require exactly three FDW columns in order: bigint id, bigint bucket, bytea payload")
		}
		return errors.New("require bigint id, bigint bucket, and bytea payload columns on the PostgreSQL target")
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

func (c *sqlClient) read(ctx context.Context, id int64) (row record, err error) {
	query := "SELECT id,bucket,payload FROM " + c.table + " WHERE id=$1"
	if c.document {
		query += "::bigint"
	}
	rows, err := c.conn.QueryContext(ctx, query, id)
	if err != nil {
		return row, classifySQL(err)
	}
	defer func() {
		if closeErr := rows.Close(); closeErr != nil {
			err = errors.Join(err, classifySQL(closeErr))
		}
	}()
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return row, classifySQL(err)
		}
		return row, sql.ErrNoRows
	}
	if err := rows.Scan(&row.ID, &row.Bucket, &row.Payload); err != nil {
		return row, classifySQL(err)
	}
	if rows.Next() {
		return row, errors.New("point read returned more than one record")
	}
	return row, classifySQL(rows.Err())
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
