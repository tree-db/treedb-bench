package main

import (
	"context"
	"database/sql/driver"
	"errors"
	"net"
	"time"

	"github.com/lib/pq"
)

type pqDeadlineConnector struct {
	*pq.Connector
	timeout time.Duration
}

func (c pqDeadlineConnector) Connect(ctx context.Context) (driver.Conn, error) {
	// pq dials with a context but can block while exchanging startup and TLS
	// messages. Close the startup socket when the caller's context expires.
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	dialer := &pqDeadlineDialer{startup: ctx}
	connector := *c.Connector
	connector.Dialer(dialer)
	conn, err := connector.Connect(ctx)
	if dialer.stop != nil {
		dialer.stop()
	}
	if ctx.Err() != nil {
		if dialer.wire != nil {
			_ = dialer.wire.Close()
		}
		return nil, ctx.Err()
	}
	if err != nil {
		if dialer.wire != nil {
			_ = dialer.wire.Close()
		}
		return nil, err
	}
	wire := dialer.wire
	dialer.startup, dialer.wire, dialer.stop = nil, nil, nil
	return &pqDeadlineConn{Conn: conn, wire: wire, timeout: c.timeout}, nil
}

type pqDeadlineDialer struct {
	net.Dialer
	startup context.Context
	wire    net.Conn
	stop    func() bool
}

func (d *pqDeadlineDialer) DialTimeout(network, address string, timeout time.Duration) (net.Conn, error) {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return d.DialContext(ctx, network, address)
}

func (d *pqDeadlineDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.Dialer.DialContext(ctx, network, address)
	if err == nil && d.startup != nil {
		d.wire = conn
		d.stop = context.AfterFunc(d.startup, func() { _ = conn.Close() })
	}
	return conn, err
}

type pqDeadlineConn struct {
	driver.Conn
	wire     net.Conn
	timeout  time.Duration
	canceled bool
}

func (c *pqDeadlineConn) watch(ctx context.Context) func() {
	stop := context.AfterFunc(ctx, func() { _ = c.wire.Close() })
	return func() {
		if !stop() || ctx.Err() != nil {
			c.canceled = true
			_ = c.wire.Close()
		}
	}
}

func (c *pqDeadlineConn) ExecContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Result, error) {
	stop := c.watch(ctx)
	defer stop()
	// Interrupt original wire I/O directly. pq's separate cancel request can
	// itself stall and does not guarantee that the original read unblocks.
	r, err := c.Conn.(driver.ExecerContext).ExecContext(context.WithoutCancel(ctx), query, args)
	// A successful result carries the affected count. The caller records
	// the acknowledgment before rejecting an expired operation.
	if err != nil && ctx.Err() != nil {
		return nil, errors.Join(err, ctx.Err())
	}
	return r, err
}

func (c *pqDeadlineConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	stop := c.watch(ctx)
	rows, err := c.Conn.(driver.QueryerContext).QueryContext(context.WithoutCancel(ctx), query, args)
	if err != nil || ctx.Err() != nil {
		if rows != nil {
			_ = rows.Close()
		}
		stop()
		if ctx.Err() != nil {
			return nil, errors.Join(err, ctx.Err())
		}
		return nil, err
	}
	return &pqDeadlineRows{Rows: rows, ctx: ctx, stop: stop}, nil
}

func (c *pqDeadlineConn) IsValid() bool {
	return !c.canceled && c.Conn.(driver.Validator).IsValid()
}

func (c *pqDeadlineConn) ResetSession(ctx context.Context) error {
	return c.Conn.(driver.SessionResetter).ResetSession(ctx)
}

func (c *pqDeadlineConn) Close() error {
	if c.canceled {
		// The watcher already closed the socket and it cannot send Terminate.
		_ = c.wire.Close()
		return nil
	}
	_ = c.wire.SetWriteDeadline(time.Now().Add(c.timeout))
	return c.Conn.Close()
}

type pqDeadlineRows struct {
	driver.Rows
	ctx  context.Context
	stop func()
}

func (r *pqDeadlineRows) Next(dest []driver.Value) error {
	err := r.Rows.Next(dest)
	if r.ctx.Err() != nil {
		return errors.Join(err, r.ctx.Err())
	}
	return err
}

func (r *pqDeadlineRows) Close() error {
	defer r.stop()
	return errors.Join(r.Rows.Close(), r.ctx.Err())
}
