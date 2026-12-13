package gostore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
)

// SQLSource adapts a named MySQL/Postgres/SQLite database to CommandSource.
// Its row shaping and atomic command behavior are shared with the default SQL
// path; only the connection and dialect differ.
type SQLSource struct {
	store      *Store
	db         *sql.DB
	backend    string
	introspect func(context.Context, MetadataQuerier, string, string) (*IntrospectRows, error)
}

func NewSQLSource(store *Store, backend string, db *sql.DB) (*SQLSource, error) {
	if store == nil || db == nil || backend == "" {
		return nil, fmt.Errorf("NewSQLSource 需要非 nil store/db 和非空 backend")
	}
	switch backend {
	case "mysql", "postgres", "sqlite":
	default:
		return nil, fmt.Errorf("不支持的 SQL source backend %q", backend)
	}
	return &SQLSource{store: store, db: db, backend: backend}, nil
}

func (s *SQLSource) Kind() string { return s.backend }

// SetIntrospectFunc installs the backend metadata reader. sqldrivers uses it
// for MySQL/PostgreSQL without making the core module import their drivers.
func (s *SQLSource) SetIntrospectFunc(fn func(context.Context, MetadataQuerier, string, string) (*IntrospectRows, error)) {
	s.introspect = fn
}

// Introspect reads this source, including an active source transaction when
// present. SQLite metadata uses the same connection as DDL and DML.
func (s *SQLSource) Introspect(ctx context.Context, database, schema string) (*IntrospectRows, error) {
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	if s.introspect != nil {
		return s.introspect(ctx, conn, database, schema)
	}
	if s.backend != "sqlite" {
		return nil, fmt.Errorf("SQL_INTROSPECT_UNAVAILABLE: %s source 未注册 introspector", s.backend)
	}
	return introspectSQLite(ctx, conn, database)
}

type sqlSourceTx struct {
	tx      *sql.Tx
	backend string
	done    bool
}

func (t *sqlSourceTx) Commit(ctx context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	return t.tx.Commit()
}

func (t *sqlSourceTx) Rollback(ctx context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	return t.tx.Rollback()
}

func (t *sqlSourceTx) Release() {}

func (t *sqlSourceTx) Savepoint(ctx context.Context, name string) error {
	_, err := t.tx.ExecContext(ctx, "SAVEPOINT "+t.quote(name))
	return err
}

func (t *sqlSourceTx) RollbackTo(ctx context.Context, name string) error {
	_, err := t.tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+t.quote(name))
	return err
}

func (t *sqlSourceTx) ReleaseSavepoint(ctx context.Context, name string) error {
	_, err := t.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+t.quote(name))
	return err
}

func (t *sqlSourceTx) quote(name string) string {
	if t.backend == "mysql" {
		return "`" + strings.ReplaceAll(name, "`", "``") + "`"
	}
	return `"` + strings.ReplaceAll(name, `"`, `""`) + `"`
}

type sqlTxSessionKey struct{}

// BindTransaction binds the active *sql.Tx to this source's execution context.
func (s *SQLSource) BindTransaction(ctx context.Context, tx SourceTransaction) context.Context {
	if active, ok := tx.(*sqlSourceTx); ok {
		return context.WithValue(ctx, sqlTxSessionKey{}, active.tx)
	}
	return ctx
}

func (s *SQLSource) BeginTransaction(ctx context.Context, _ string) (SourceTransaction, error) {
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	return &sqlSourceTx{tx: tx, backend: s.backend}, nil
}

func (s *SQLSource) executor(ctx context.Context) (sqlExecutor, func(), error) {
	if tx, ok := ctx.Value(sqlTxSessionKey{}).(*sql.Tx); ok && tx != nil {
		return tx, func() {}, nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, nil, err
	}
	return conn, func() { _ = conn.Close() }, nil
}

// ExecuteCommand executes a command using this source's dialect and database.
func (s *SQLSource) ExecuteCommand(ctx context.Context, raw json.RawMessage) (*SourceResult, error) {
	kind, err := commandKind(raw)
	if err != nil {
		return nil, err
	}
	t, err := s.store.translateCommandFor(s.backend, raw)
	if err != nil {
		return nil, err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	var outcome *execOutcome
	if (kind == "claim" || kind == "compareAndSet") && len(t.Stmts) > 1 && strings.Contains(t.Stmts[1].Text, "___claimed_ids___") {
		outcome, err = s.execAtomic(ctx, conn, t)
	} else {
		outcome, err = s.store.execTranslated(ctx, conn, t)
	}
	if err != nil {
		return nil, err
	}
	matched := outcome.Changes
	if outcome.HasMatched {
		matched = outcome.Matched
	}
	result := &SourceResult{Docs: outcome.Docs, MatchedCount: matched}
	switch kind {
	case "insertMany":
		result.InsertedCount = outcome.Changes
	case "updateMany", "findOneAndUpdate", "claim", "compareAndSet":
		result.ModifiedCount = outcome.Changes
	case "deleteMany":
		result.DeletedCount = outcome.Changes
	}
	return result, nil
}

// ExecuteRaw executes native SQL on this named source with its own dialect.
func (s *SQLSource) ExecuteRaw(ctx context.Context, statement string, params any, isWrite *bool) (*RawResult, error) {
	compiled, err := compileRawStatement(s.backend, statement, params, isWrite)
	if err != nil {
		return nil, err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return executeRawCompiled(ctx, conn, compiled)
}

func (s *SQLSource) execAtomic(ctx context.Context, conn sqlExecutor, t *translated) (*execOutcome, error) {
	if len(t.Stmts) != 2 {
		return nil, fmt.Errorf("两步并发原语应有 2 条 SQL，实际 %d", len(t.Stmts))
	}
	ids, err := s.store.execIDLockSelect(ctx, conn, &t.Stmts[0])
	if err != nil {
		return nil, err
	}
	first := &execOutcome{Changes: int64(len(ids)), Matched: int64(len(ids)), HasMatched: true}
	if len(ids) == 0 {
		return first, nil
	}
	second := t.Stmts[1]
	placeholder := "?"
	if s.backend == "postgres" {
		start := len(second.Params) + 1
		marks := make([]string, len(ids))
		for i := range ids {
			marks[i] = fmt.Sprintf("$%d", start+i)
		}
		placeholder = strings.Join(marks, ",")
	} else {
		placeholder = strings.TrimSuffix(strings.Repeat("?,", len(ids)), ",")
	}
	second.Text = strings.Replace(second.Text, "___claimed_ids___", placeholder, 1)
	for _, id := range ids {
		second.Params = append(second.Params, id)
	}
	outcome, err := s.store.execTranslated(ctx, conn, &translated{Stmts: []translatedStmt{second}})
	if err != nil {
		return nil, err
	}
	first.Docs = outcome.Docs
	first.Changes += outcome.Changes
	return first, nil
}
