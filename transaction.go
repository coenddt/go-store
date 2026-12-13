package gostore

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

type txContextKey struct{}
type txStateKey struct{}

type txState struct {
	tx    *sql.Tx
	depth int
}

// TransactionEvent reports savepoint degradation/failure. It has the same
// stable codes as Node datasource feedback.
type TransactionEvent struct {
	Code       string `json:"code"`
	Type       string `json:"type"`
	Layer      string `json:"layer"`
	Message    string `json:"message"`
	Hint       string `json:"hint"`
	Source     string `json:"source,omitempty"`
	Deployment string `json:"deployment,omitempty"`
}

// sqlExecutor is implemented by both *sql.Conn and *sql.Tx.
type sqlExecutor interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// executor returns the ambient transaction when present, otherwise a dedicated
// connection. The returned release function must be called exactly once.
func (s *Store) executor(ctx context.Context) (sqlExecutor, func(), error) {
	routeSource := ""
	if route, present := routeFrom(ctx); present && route.Source != nil {
		routeSource = *route.Source
	}
	if routeSource != "" && routeSource != DefaultSource {
		name := routeSource
		if state := sourceTxFrom(ctx); state != nil && state.source != name {
			return nil, nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: 事务已绑定 %q，原生 SQL 却路由到 %q", state.source, name)
		}
		registered, ok := s.source(name)
		if !ok {
			return nil, nil, fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未注册", name)
		}
		sqlSource, ok := registered.(*SQLSource)
		if !ok {
			return nil, nil, fmt.Errorf("RAW_SQL_SOURCE_UNSUPPORTED: 数据源 %q 不是 SQL source", name)
		}
		return sqlSource.executor(ctx)
	}
	if state := sourceTxFrom(ctx); state != nil && state.source != DefaultSource {
		return nil, nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: 事务已绑定 %q，默认 SQL 未显式路由到该源", state.source)
	}
	if registered, ok := s.source(DefaultSource); ok {
		if sqlSource, ok := registered.(*SQLSource); ok {
			return sqlSource.executor(ctx)
		}
		return nil, nil, fmt.Errorf("RAW_SQL_SOURCE_UNSUPPORTED: 默认数据源不是 SQL source")
	}
	if tx, ok := ctx.Value(sqlTxSessionKey{}).(*sql.Tx); ok && tx != nil {
		return tx, func() {}, nil
	}
	if s.db == nil {
		return nil, nil, fmt.Errorf("SQL_UNAVAILABLE: 当前 Store 仅配置外部命令源，未注入 SQL 连接")
	}
	if state := transactionFrom(ctx); state != nil {
		return state.tx, func() {}, nil
	}
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, nil, fmt.Errorf("获取连接失败: %w", err)
	}
	return conn, func() { _ = conn.Close() }, nil
}

func transactionFrom(ctx context.Context) *txState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(txStateKey{}).(*txState)
	return state
}

// RunAtomic runs fn in one database/sql transaction. Nested calls create
// sp_<depth> savepoints, roll back only their own work on error and release on
// success. A recovered panic also rolls back the innermost savepoint/outer tx.
func (s *Store) RunAtomic(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return fmt.Errorf("RunAtomic 需要非 nil 回调")
	}
	if session := sessionFrom(ctx); session != nil && transactionFrom(ctx) == nil {
		return s.runNestedSession(ctx, session, fn)
	}
	if _, registered := s.source(DefaultSource); registered && sourceTxFrom(ctx) == nil {
		return s.RunAtomicSource(ctx, DefaultSource, fn)
	}
	if state := transactionFrom(ctx); state != nil {
		return s.runSavepoint(ctx, state, fn)
	}
	tx, err := s.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("开启事务失败: %w", err)
	}
	state := &txState{tx: tx}
	txCtx := context.WithValue(ctx, txStateKey{}, state)
	completed := false
	defer func() {
		if recovered := recover(); recovered != nil {
			_ = tx.Rollback()
			panic(recovered)
		}
		if !completed {
			_ = tx.Rollback()
		}
	}()
	if err := fn(txCtx); err != nil {
		if rollbackErr := tx.Rollback(); rollbackErr != nil && !errors.Is(rollbackErr, sql.ErrTxDone) {
			return errors.Join(err, fmt.Errorf("事务回滚失败: %w", rollbackErr))
		}
		completed = true
		return err
	}
	if err := tx.Commit(); err != nil {
		completed = true
		return fmt.Errorf("事务提交失败: %w", err)
	}
	completed = true
	return nil
}

func (s *Store) runSavepoint(ctx context.Context, state *txState, fn func(context.Context) error) error {
	state.depth++
	name := fmt.Sprintf("sp_%d", state.depth)
	quoted := quoteIdentSQLite(name)
	if _, err := state.tx.ExecContext(ctx, "SAVEPOINT "+quoted); err != nil {
		state.depth--
		return fmt.Errorf("创建保存点 %s 失败: %w", name, err)
	}
	spCtx := context.WithValue(ctx, txStateKey{}, state)
	defer func() {
		state.depth--
		if recovered := recover(); recovered != nil {
			_, rbErr := state.tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+quoted)
			_, releaseErr := state.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+quoted)
			if join := errors.Join(rbErr, releaseErr); join != nil {
				s.savepointFailed(name, join)
			}
			panic(recovered)
		}
	}()
	if err := fn(spCtx); err != nil {
		_, rbErr := state.tx.ExecContext(ctx, "ROLLBACK TO SAVEPOINT "+quoted)
		_, releaseErr := state.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+quoted)
		if join := errors.Join(rbErr, releaseErr); join != nil {
			s.savepointFailed(name, join)
			return errors.Join(err, fmt.Errorf("保存点 %s 回滚/释放失败: %w", name, join))
		}
		return err
	}
	if _, err := state.tx.ExecContext(ctx, "RELEASE SAVEPOINT "+quoted); err != nil {
		s.savepointFailed(name, err)
		return fmt.Errorf("释放保存点 %s 失败: %w", name, err)
	}
	return nil
}

func (s *Store) savepointFailed(name string, err error) {
	s.emitTransaction(TransactionEvent{
		Code: "savepointFailed", Type: "savepoint_failed", Layer: "datasource",
		Message: fmt.Sprintf("保存点回滚/释放失败（%s）：%v", name, err),
		Hint:    "检查数据源连接与事务状态；该嵌套作用域可能未能独立回滚",
	})
}

func (s *Store) emitTransaction(event TransactionEvent) {
	s.emitStructured(context.Background(), event)
	if s.TransactionFeedback != nil {
		s.TransactionFeedback(event)
	}
}
