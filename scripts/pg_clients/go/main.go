// Command probe executes one fixture on a dedicated pgx or GORM session.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"gorm.io/driver/postgres"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
)

type fixture struct {
	ID    int32  `gorm:"primaryKey;autoIncrement:false"`
	Label string `gorm:"not null"`
}

var stage = "connect"

func main() {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	err := run(ctx, os.Args[1], os.Getenv("PROBE_DSN"), os.Getenv("PROBE_TABLE"))
	cancel()
	if err != nil {
		var pgErr *pgconn.PgError
		var state string
		if errors.As(err, &pgErr) {
			state = pgErr.Code
		}
		_ = json.NewEncoder(os.Stdout).Encode(map[string]string{"status": "failed", "stage": stage, "sqlstate": state})
		os.Exit(1)
	}
	_ = json.NewEncoder(os.Stdout).Encode(map[string]string{"status": "passed", "stage": stage, "value": "committed"})
}

type execute func(string, ...any) error
type query func(string, ...any) (string, error)

func run(ctx context.Context, client, dsn, table string) error {
	if client == "gorm" {
		db, err := gorm.Open(postgres.Open(dsn), &gorm.Config{Logger: logger.Discard, PrepareStmt: true})
		if err != nil {
			return err
		}
		pool, err := db.DB()
		if err != nil {
			return err
		}
		defer pool.Close()
		return db.WithContext(ctx).Connection(func(c *gorm.DB) error {
			stage = "migrate"
			if err := c.Table(table).Migrator().CreateTable(&fixture{}); err != nil {
				return err
			}
			exec := func(q string, args ...any) error { return c.Exec(q, args...).Error }
			get := func(q string, args ...any) (string, error) {
				var val string
				err := c.Raw(strings.ReplaceAll(q, "$1", "?"), args...).Row().Scan(&val)
				return val, err
			}
			return check(table, exec, get)
		})
	}
	c, err := pgx.Connect(ctx, dsn)
	if err != nil {
		return err
	}
	defer c.Close(ctx)
	exec := func(q string, args ...any) error { _, err := c.Exec(ctx, q, args...); return err }
	get := func(q string, args ...any) (string, error) {
		var val string
		err := c.QueryRow(ctx, q, args...).Scan(&val)
		return val, err
	}
	stage = "migrate"
	if err := exec("CREATE TABLE " + table + " (id integer PRIMARY KEY, label text NOT NULL)"); err != nil {
		return err
	}
	return check(table, exec, get)
}

func check(table string, exec execute, get query) error {
	read := "SELECT label FROM " + table + " WHERE id=1"
	for _, op := range []struct {
		name, q, want string
		args          []any
	}{
		{"introspect", "SELECT column_name FROM information_schema.columns WHERE table_name='" + table + "' AND ordinal_position=2", "label", nil},
		{"insert", "INSERT INTO " + table + " VALUES (1,'initial')", "", nil},
		{"upsert", "INSERT INTO " + table + " VALUES (1,$1) ON CONFLICT (id) DO UPDATE SET label=excluded.label RETURNING label", "committed", []any{"committed"}},
		{"begin", "BEGIN", "", nil},
		{"savepoint", "SAVEPOINT s", "", nil},
		{"update", "UPDATE " + table + " SET label='temporary' WHERE id=1 RETURNING label", "temporary", nil},
		{"before_restore", read, "temporary", nil},
		{"restore", "ROLLBACK TO SAVEPOINT s", "", nil},
		{"check", read, "committed", nil},
		{"update", "UPDATE " + table + " SET label='uncommitted' WHERE id=1 RETURNING label", "uncommitted", nil},
		{"before_rollback", read, "uncommitted", nil},
		{"rollback", "ROLLBACK", "", nil},
		{"readback", read, "committed", nil},
	} {
		stage = op.name
		if op.want == "" {
			if err := exec(op.q); err != nil {
				return err
			}
		} else {
			got, err := get(op.q, op.args...)
			if err != nil {
				return err
			}
			if got != op.want {
				return fmt.Errorf("wrong %s value", stage)
			}
		}
	}
	return nil
}
