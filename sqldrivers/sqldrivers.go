// Package sqldrivers opens MySQL/PostgreSQL database/sql pools for go-store.
// Drivers are isolated so SQLite-only hosts do not inherit their dependencies.
// No connection is lazily substituted: OpenWithDB pings and returns errors.
package sqldrivers

import (
	"context"
	"database/sql"
	"fmt"
	"time"

	gostore "github.com/coenddt/go-store"
	_ "github.com/go-sql-driver/mysql"
	_ "github.com/lib/pq"
)

// Options controls pool establishment. DSN is backend-specific and never logged.
type Options struct {
	Backend      string
	DSN          string
	PingTimeout  time.Duration
	MaxOpenConns int
	MaxIdleConns int
}

// Open connects, pings and wraps the pool in a core-backed Store.
func Open(ctx context.Context, opts Options) (*gostore.Store, error) {
	driver := ""
	switch opts.Backend {
	case "mysql":
		driver = "mysql"
	case "postgres", "postgresql":
		opts.Backend = "postgres"
		driver = "postgres"
	default:
		return nil, fmt.Errorf("sqldrivers: 仅支持 mysql/postgres，收到 %q", opts.Backend)
	}
	if opts.DSN == "" {
		return nil, fmt.Errorf("sqldrivers: DSN 必填")
	}
	db, err := sql.Open(driver, opts.DSN)
	if err != nil {
		return nil, err
	}
	if opts.MaxOpenConns > 0 {
		db.SetMaxOpenConns(opts.MaxOpenConns)
	}
	if opts.MaxIdleConns > 0 {
		db.SetMaxIdleConns(opts.MaxIdleConns)
	}
	timeout := opts.PingTimeout
	if timeout == 0 {
		timeout = 10 * time.Second
	}
	pingCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	if err := db.PingContext(pingCtx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("sqldrivers: %s 连接失败: %w", opts.Backend, err)
	}
	store, err := gostore.OpenWithDB(opts.Backend, db)
	if err != nil {
		_ = db.Close()
		return nil, err
	}
	store.IntrospectFunc = func(ctx context.Context, database, schema string) (*gostore.IntrospectRows, error) {
		rows, _, err := Introspect(ctx, store, db, opts.Backend, database, schema)
		return rows, err
	}
	return store, nil
}

// NewSource adapts an existing MySQL/PostgreSQL pool as a named go-store
// source and installs the matching information_schema introspector.
func NewSource(store *gostore.Store, backend string, db *sql.DB) (*gostore.SQLSource, error) {
	switch backend {
	case "postgres", "postgresql":
		backend = "postgres"
	case "mysql":
	default:
		return nil, fmt.Errorf("sqldrivers.NewSource 仅支持 mysql/postgres，收到 %q", backend)
	}
	source, err := gostore.NewSQLSource(store, backend, db)
	if err != nil {
		return nil, err
	}
	source.SetIntrospectFunc(func(ctx context.Context, conn gostore.MetadataQuerier, database, schema string) (*gostore.IntrospectRows, error) {
		rows, err := introspectSQLDialect(ctx, conn, backend, database, schema)
		return rows, err
	})
	return source, nil
}
