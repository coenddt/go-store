package gostore

import (
	"context"
	"errors"
	"fmt"
)

// RunAtomicSource runs fn inside one transaction of the named external source.
// Nested scopes reuse that transaction. Mongo has no savepoint primitive, so a
// nested failure marks the whole transaction for rollback and emits feedback.
func (s *Store) RunAtomicSource(ctx context.Context, name string, fn func(context.Context) error) (err error) {
	if fn == nil {
		return fmt.Errorf("RunAtomicSource 需要非 nil 回调")
	}
	source, ok := s.source(name)
	if !ok {
		return fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未注册", name)
	}
	if session := sessionFrom(ctx); session != nil && sourceTxFrom(ctx) == nil {
		return s.runNestedSession(ctx, session, fn)
	}
	if state := sourceTxFrom(ctx); state != nil {
		if state.source != name {
			return fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: 已绑定 %q，不能开启 %q", state.source, name)
		}
		if savepoints, ok := state.tx.(SavepointTransaction); ok {
			return runSourceSavepoint(s, ctx, state, savepoints, fn)
		}
		if !state.warned {
			state.warned = true
			s.emitTransaction(TransactionEvent{
				Code: "nestedSavepointUnsupported", Type: "nested_savepoint_unsupported", Layer: "datasource",
				Message: fmt.Sprintf("数据源 %s 无保存点原语：嵌套作用域并入外层，该层失败将回滚整个外层事务", name),
				Hint:    "内层错误后不要继续提交外层成功结果；整个原子作用域应回滚",
			})
		}
		if err = fn(ctx); err != nil {
			state.failed = true
		}
		return err
	}
	if capability := s.probeTransaction(ctx, name, source); capability != TransactionSupported {
		return fn(ctx)
	}
	tx, err := source.BeginTransaction(ctx, name)
	if err != nil {
		return err
	}
	if tx == nil {
		return fmt.Errorf("数据源 %q BeginTransaction 返回 nil 事务", name)
	}
	state := &sourceTxState{source: name, tx: tx}
	txCtx := withSourceTx(ctx, state)
	if binder, ok := source.(interface {
		BindTransaction(context.Context, SourceTransaction) context.Context
	}); ok {
		txCtx = binder.BindTransaction(txCtx, tx)
	}
	completed := false
	defer func() {
		tx.Release()
		if recovered := recover(); recovered != nil {
			_ = tx.Rollback(context.Background())
			panic(recovered)
		}
		if !completed {
			_ = tx.Rollback(context.Background())
		}
	}()
	if err = fn(txCtx); err != nil || state.failed {
		if err == nil {
			err = fmt.Errorf("数据源 %q 的嵌套原子作用域失败，整个事务必须回滚", name)
		}
		if rbErr := tx.Rollback(context.Background()); rbErr != nil {
			err = errors.Join(err, fmt.Errorf("数据源 %q 事务回滚失败: %w", name, rbErr))
		}
		completed = true
		return err
	}
	if err = tx.Commit(ctx); err != nil {
		completed = true
		return fmt.Errorf("数据源 %q 事务提交失败: %w", name, err)
	}
	completed = true
	return nil
}

func runSourceSavepoint(s *Store, ctx context.Context, state *sourceTxState, tx SavepointTransaction, fn func(context.Context) error) error {
	state.depth++
	name := fmt.Sprintf("sp_%d", state.depth)
	if err := tx.Savepoint(ctx, name); err != nil {
		state.depth--
		return fmt.Errorf("创建保存点 %s 失败: %w", name, err)
	}
	rollback := func(cause error) error {
		rbErr := tx.RollbackTo(ctx, name)
		releaseErr := tx.ReleaseSavepoint(ctx, name)
		return errors.Join(cause, rbErr, releaseErr)
	}
	var err error
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				if rbErr := tx.RollbackTo(context.Background(), name); rbErr != nil {
					s.TransactionFeedback(TransactionEvent{Code: "savepointFailed", Type: "savepoint_failed", Layer: "datasource", Message: rbErr.Error()})
				}
				_ = tx.ReleaseSavepoint(context.Background(), name)
				panic(recovered)
			}
		}()
		err = fn(ctx)
	}()
	state.depth--
	if err != nil {
		return rollback(err)
	}
	if releaseErr := tx.ReleaseSavepoint(ctx, name); releaseErr != nil {
		return fmt.Errorf("释放保存点 %s 失败: %w", name, releaseErr)
	}
	return nil
}
