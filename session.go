package gostore

import (
	"context"
	"errors"
	"fmt"
	"sync"
)

// Session is a callback unit of work. SQL transactions are opened lazily on
// the first write. More than one written source is rejected at exit and all
// opened transactions are rolled back; no distributed transaction is claimed.
type Session struct {
	store     *Store
	mu        sync.Mutex
	txs       map[string]SourceTransaction
	order     []string
	wrote     map[string]bool
	nonAtomic map[string]bool

	scopes []*sessionScope
	spSeq  int
	warned map[string]bool
}

type sessionScope struct {
	order      []string
	savepoints map[string]sessionSavepoint
}

type sessionSavepoint struct {
	name string
	tx   SavepointTransaction
}

type sessionContextKey struct{}

func (s *Store) defaultSessionSource() (CommandSource, error) {
	if registered, ok := s.source(DefaultSource); ok {
		return registered, nil
	}
	return NewSQLSource(s, s.backend, s.db)
}

func sessionFrom(ctx context.Context) *Session {
	session, _ := ctx.Value(sessionContextKey{}).(*Session)
	return session
}

// Session runs fn inside a new unit of work. Nested calls reuse the outer
// transaction and create a savepoint on the first write in that nested scope.
func (s *Store) Session(ctx context.Context, fn func(context.Context) error) error {
	if fn == nil {
		return fmt.Errorf("Store.Session 需要非 nil 回调")
	}
	if outer := sessionFrom(ctx); outer != nil {
		return s.runNestedSession(ctx, outer, fn)
	}
	session := &Session{
		store: s, txs: map[string]SourceTransaction{}, wrote: map[string]bool{},
		nonAtomic: map[string]bool{}, warned: map[string]bool{},
	}
	sessionCtx := context.WithValue(ctx, sessionContextKey{}, session)
	var runErr error
	func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				_ = session.rollbackAll(context.Background())
				panic(recovered)
			}
		}()
		runErr = fn(sessionCtx)
	}()
	if runErr != nil {
		return errors.Join(runErr, session.rollbackAll(context.Background()))
	}
	session.mu.Lock()
	sources := make([]string, 0, len(session.wrote))
	for name := range session.wrote {
		sources = append(sources, name)
	}
	nonAtomic := len(session.nonAtomic) > 0
	session.mu.Unlock()
	if len(sources) > 1 {
		rbErr := session.rollbackAll(context.Background())
		return errors.Join(fmt.Errorf("ERR_NON_ATOMIC_WRITE: session 写入了多个数据源 %v，已回滚可事务化连接；不支持事务的源已按反馈非原子执行，不能宣称其写入已撤销", sources), rbErr)
	}
	if nonAtomic {
		return nil // no opened transaction for this source; writes already executed
	}
	return session.commitAll(ctx)
}

func (s *Store) runNestedSession(ctx context.Context, outer *Session, fn func(context.Context) error) (err error) {
	scope := outer.pushScope()
	defer func() {
		if recovered := recover(); recovered != nil {
			_ = outer.popScope(context.Background(), scope, true, s)
			panic(recovered)
		}
		if err != nil {
			err = errors.Join(err, outer.popScope(context.Background(), scope, true, s))
			return
		}
		err = outer.popScope(ctx, scope, false, s)
	}()
	return fn(ctx)
}

func (session *Session) markWrite(name string) {
	session.mu.Lock()
	session.wrote[name] = true
	session.mu.Unlock()
}

func (session *Session) markNonAtomic(name string) {
	session.mu.Lock()
	session.nonAtomic[name] = true
	session.mu.Unlock()
}

func (session *Session) pushScope() *sessionScope {
	scope := &sessionScope{savepoints: map[string]sessionSavepoint{}}
	session.mu.Lock()
	session.scopes = append(session.scopes, scope)
	session.mu.Unlock()
	return scope
}

func (session *Session) popScope(ctx context.Context, scope *sessionScope, rollback bool, store *Store) error {
	session.mu.Lock()
	for i, current := range session.scopes {
		if current == scope {
			session.scopes = append(session.scopes[:i], session.scopes[i+1:]...)
			break
		}
	}
	session.mu.Unlock()
	var errs []error
	for i := len(scope.order) - 1; i >= 0; i-- {
		name := scope.order[i]
		sp := scope.savepoints[name]
		if sp.name == "" {
			continue // source reported no savepoint primitive; warning was emitted at first write
		}
		if rollback {
			if err := sp.tx.RollbackTo(ctx, sp.name); err != nil {
				errs = append(errs, fmt.Errorf("数据源 %s 回滚保存点 %s 失败: %w", name, sp.name, err))
			}
		}
		if err := sp.tx.ReleaseSavepoint(ctx, sp.name); err != nil {
			errs = append(errs, fmt.Errorf("数据源 %s 释放保存点 %s 失败: %w", name, sp.name, err))
		}
	}
	if err := errors.Join(errs...); err != nil {
		store.emitTransaction(TransactionEvent{
			Code: "savepointFailed", Type: "savepoint_failed", Layer: "datasource",
			Message: err.Error(), Hint: "内层作用域可能未能独立回滚；外层会话退出时应整体回滚",
		})
		return err
	}
	return nil
}

// beforeWrite lazily creates one savepoint per active nested scope. Sources
// without savepoint support are marked once and reported; no false isolation
// is claimed by the host.
func (session *Session) beforeWrite(ctx context.Context, name string, tx SourceTransaction, store *Store) error {
	session.mu.Lock()
	defer session.mu.Unlock()
	if len(session.scopes) == 0 {
		return nil
	}
	saver, supports := tx.(SavepointTransaction)
	for _, scope := range session.scopes {
		if _, exists := scope.savepoints[name]; exists {
			continue
		}
		if !supports {
			scope.savepoints[name] = sessionSavepoint{}
			if !session.warned[name] {
				session.warned[name] = true
				store.emitTransaction(TransactionEvent{
					Code: "nestedSavepointUnsupported", Type: "nested_savepoint_unsupported", Layer: "datasource",
					Message: fmt.Sprintf("数据源 %s 的会话事务无保存点原语，嵌套作用域无法独立回滚", name),
					Hint:    "避免在内层捕获错误后继续提交外层；需要隔离时改用支持 SAVEPOINT 的 SQL 源",
				})
			}
			continue
		}
		session.spSeq++
		spName := fmt.Sprintf("sp_%d", session.spSeq)
		if err := saver.Savepoint(ctx, spName); err != nil {
			return fmt.Errorf("数据源 %s 创建保存点 %s 失败: %w", name, spName, err)
		}
		scope.savepoints[name] = sessionSavepoint{name: spName, tx: saver}
		scope.order = append(scope.order, name)
	}
	return nil
}

func (session *Session) transaction(ctx context.Context, name string) (SourceTransaction, error) {
	if name != DefaultSource {
		if source, _ := session.store.source(name); source != nil {
			if capability := session.store.probeTransaction(ctx, name, source); capability != TransactionSupported {
				return nil, nil
			}
		}
	}
	session.mu.Lock()
	if tx := session.txs[name]; tx != nil {
		session.mu.Unlock()
		return tx, nil
	}
	session.mu.Unlock()
	var source CommandSource
	var err error
	if name == DefaultSource {
		source, err = session.store.defaultSessionSource()
	} else {
		source, _ = session.store.source(name)
	}
	if err != nil {
		return nil, err
	}
	if source == nil {
		return nil, fmt.Errorf("session 数据源 %q 未注册", name)
	}
	tx, err := source.BeginTransaction(ctx, name)
	if err != nil {
		return nil, err
	}
	if tx == nil {
		return nil, fmt.Errorf("数据源 %q 返回 nil 事务", name)
	}
	session.mu.Lock()
	if existing := session.txs[name]; existing != nil {
		session.mu.Unlock()
		tx.Release()
		return existing, nil
	}
	session.txs[name] = tx
	session.order = append(session.order, name)
	session.mu.Unlock()
	return tx, nil
}

func (session *Session) snapshotOrder() []string {
	session.mu.Lock()
	defer session.mu.Unlock()
	return append([]string{}, session.order...)
}

func (session *Session) commitAll(ctx context.Context) error {
	order := session.snapshotOrder()
	var errs []error
	for _, name := range order {
		tx := session.txs[name]
		if err := tx.Commit(ctx); err != nil {
			errs = append(errs, fmt.Errorf("数据源 %s 提交失败: %w", name, err))
			errs = append(errs, session.rollbackOthers(order, name)...)
			break
		}
	}
	for _, name := range order {
		session.txs[name].Release()
	}
	return errors.Join(errs...)
}

func (session *Session) rollbackOthers(order []string, committed string) []error {
	var errs []error
	for _, name := range order {
		if name == committed {
			continue
		}
		if err := session.txs[name].Rollback(context.Background()); err != nil {
			errs = append(errs, fmt.Errorf("数据源 %s 回滚失败: %w", name, err))
		}
	}
	return errs
}

func (session *Session) rollbackAll(ctx context.Context) error {
	order := session.snapshotOrder()
	var errs []error
	for i := len(order) - 1; i >= 0; i-- {
		name := order[i]
		if err := session.txs[name].Rollback(ctx); err != nil {
			errs = append(errs, fmt.Errorf("数据源 %s 回滚失败: %w", name, err))
		}
	}
	for _, name := range order {
		session.txs[name].Release()
	}
	return errors.Join(errs...)
}
