package gostore

import (
	"context"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
)

// DefaultSource is the core source name used by schemas without an explicit
// datasource. The existing SQL connection remains the default host connection.
const DefaultSource = "default"

// NewCoreStore constructs a Store for an external command source such as
// MongoDB. SQL-only methods return an explicit unavailable error when no *sql.DB
// was injected; command planning and source registration remain available.
func NewCoreStore(backend string) (*Store, error) {
	if backend != "mongodb" {
		return nil, fmt.Errorf("NewCoreStore 仅支持 mongodb，收到 %q", backend)
	}
	return OpenWithDB(backend, nil)
}

// SourceTransaction is an active source-local transaction. Commit and Rollback
// must be idempotent; Release is always called by RunAtomic.
type SourceTransaction interface {
	Commit(context.Context) error
	Rollback(context.Context) error
	Release()
}

// SavepointTransaction is implemented by SQL sources with real SAVEPOINTs.
type SavepointTransaction interface {
	Savepoint(context.Context, string) error
	RollbackTo(context.Context, string) error
	ReleaseSavepoint(context.Context, string) error
}

// CommandSource is implemented by non-SQL datasource adapters. Execute receives
// the logical command after source routing; adapters must not rerun core plans.
type CommandSource interface {
	ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error)
	BeginTransaction(context.Context, string) (SourceTransaction, error)
}

// KindedSource exposes the core datasource kind used by federation planning.
type KindedSource interface {
	Kind() string
}

// NativeMongoSource executes a raw MongoDB pipeline without GQL planning or
// logical-to-physical field rewriting.
type NativeMongoSource interface {
	ExecuteNative(context.Context, string, []any, map[string]any) (*SourceResult, error)
}

// SourceResult is the driver-neutral Mongo command result. Docs are logical
// documents for find/aggregate/findOneAndUpdate; Scalar is countDocuments.
type SourceResult struct {
	Docs          []map[string]any
	Scalar        any
	InsertedCount int64
	MatchedCount  int64
	ModifiedCount int64
	DeletedCount  int64
}

type sourceTxState struct {
	source string
	tx     SourceTransaction
	depth  int
	warned bool
	failed bool
}

type sourceTxKey struct{}

// RegisterSource adds or replaces a named command source. Names come from the
// schema's datasource location, never from a collection-name heuristic.
func (s *Store) RegisterSource(name string, source CommandSource) error {
	if name == "" || source == nil {
		return fmt.Errorf("RegisterSource 需要非空 name 和非 nil source")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sources == nil {
		s.sources = map[string]CommandSource{}
	}
	s.sources[name] = source
	return nil
}

func (s *Store) source(name string) (CommandSource, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	source, ok := s.sources[name]
	return source, ok
}

// ExecuteCommand routes one already-planned command by its source. It is also
// useful for native command bridges that need the same host result shaping.
func commandSource(raw json.RawMessage) (string, error) {
	var location struct {
		Source string `json:"source"`
	}
	if err := json.Unmarshal(raw, &location); err != nil {
		return "", fmt.Errorf("命令 source 解析失败: %w", err)
	}
	if location.Source == "" {
		return DefaultSource, nil
	}
	return location.Source, nil
}

func commandKind(raw json.RawMessage) (string, error) {
	var cmd struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return "", fmt.Errorf("命令 kind 解析失败: %w", err)
	}
	return cmd.Kind, nil
}

func isWriteKind(kind string) bool {
	switch kind {
	case "insertOne", "insertMany", "updateMany", "findOneAndUpdate", "deleteMany", "claim", "compareAndSet":
		return true
	default:
		return false
	}
}

func (s *Store) routedRawCommand(ctx context.Context, raw json.RawMessage) (json.RawMessage, error) {
	if _, present := routeFrom(ctx); !present {
		return raw, nil
	}
	return s.applyRouteOverride(ctx, raw)
}

func (s *Store) executeRawCommand(ctx context.Context, raw json.RawMessage) (*execOutcome, error) {
	raw, err := s.routedRawCommand(ctx, raw)
	if err != nil {
		return nil, err
	}
	name, err := commandSource(raw)
	if err != nil {
		return nil, err
	}
	kind, err := commandKind(raw)
	if err != nil {
		return nil, err
	}
	writing := isWriteKind(kind)
	if state := sourceTxFrom(ctx); state != nil && writing && state.source != name {
		return nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: 事务已绑定 %q，禁止写入数据源 %q", state.source, name)
	}
	if transactionFrom(ctx) != nil && writing && name != DefaultSource {
		return nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: default SQL 事务中不能写入数据源 %q", name)
	}
	if session := sessionFrom(ctx); session != nil && writing {
		tx, err := session.transaction(ctx, name)
		if err != nil {
			return nil, err
		}
		if tx == nil {
			session.markWrite(name)
			session.markNonAtomic(name)
			return s.ExecuteCommand(ctx, raw)
		}
		if err := session.beforeWrite(ctx, name, tx, s); err != nil {
			return nil, err
		}
		session.markWrite(name)
		if name == DefaultSource {
			if sqlTx, ok := tx.(*sqlSourceTx); ok {
				ctx = context.WithValue(ctx, txStateKey{}, &txState{tx: sqlTx.tx})
			}
		} else {
			registered, _ := s.source(name)
			if binder, ok := registered.(interface {
				BindTransaction(context.Context, SourceTransaction) context.Context
			}); ok {
				ctx = binder.BindTransaction(ctx, tx)
			}
		}
	}
	if name == DefaultSource {
		if _, registered := s.source(name); registered {
			return s.ExecuteCommand(ctx, raw)
		}
		if state := sourceTxFrom(ctx); state != nil {
			return nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: Mongo 事务 %q 中不能执行 default SQL 命令", state.source)
		}
		t, err := s.translateCommand(raw)
		if err != nil {
			return nil, err
		}
		conn, release, err := s.executor(ctx)
		if err != nil {
			return nil, err
		}
		defer release()
		return s.execTranslated(ctx, conn, t)
	}
	return s.ExecuteCommand(ctx, raw)
}

func (s *Store) ExecuteCommand(ctx context.Context, raw json.RawMessage) (*execOutcome, error) {
	name, err := commandSource(raw)
	if err != nil {
		return nil, err
	}
	source, ok := s.source(name)
	if !ok {
		if name != DefaultSource {
			return nil, fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未在 Go 宿主注册；拒绝回落到默认 SQL", name)
		}
		return nil, fmt.Errorf("default 数据源没有外部 CommandSource；SQL 命令请使用 Store 查询/写入 API")
	}
	kind, err := commandKind(raw)
	if err != nil {
		return nil, err
	}
	if state := sourceTxFrom(ctx); state != nil && isWriteKind(kind) && state.source != name {
		return nil, fmt.Errorf("ERR_CROSS_SOURCE_ATOMIC_WRITE: 当前原子作用域已绑定数据源 %q，写命令却路由到 %q；Go 宿主不伪造跨源事务", state.source, name)
	}
	if state := sourceTxFrom(ctx); state != nil && state.source == name {
		if binder, ok := source.(interface {
			BindTransaction(context.Context, SourceTransaction) context.Context
		}); ok {
			ctx = binder.BindTransaction(ctx, state.tx)
		}
	}
	result, err := source.ExecuteCommand(ctx, raw)
	if err != nil {
		if state := sourceTxFrom(ctx); state != nil {
			state.failed = true
		}
		return nil, err
	}
	return shapeSourceResult(raw, result)
}

type atomicPlanStep struct {
	Command json.RawMessage `json:"command"`
}

type atomicPlanShape struct {
	NeedsProbe    json.RawMessage  `json:"needsProbe"`
	Command       json.RawMessage  `json:"command"`
	FindCommand   json.RawMessage  `json:"findCommand"`
	DeleteCommand json.RawMessage  `json:"deleteCommand"`
	Triggers      []map[string]any `json:"triggers"`
	Steps         []atomicPlanStep `json:"steps"`
}

func planRawField(plan map[string]any, key string) (json.RawMessage, error) {
	value, ok := plan[key]
	if !ok || value == nil {
		return nil, nil
	}
	return json.Marshal(value)
}

func (s *Store) commandSourcesOf(ctx context.Context, plan atomicPlanShape) ([]string, error) {
	set := map[string]struct{}{}
	for _, raw := range []json.RawMessage{plan.NeedsProbe, plan.Command, plan.FindCommand, plan.DeleteCommand} {
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		routed, err := s.routedRawCommand(ctx, raw)
		if err != nil {
			return nil, err
		}
		name, err := commandSource(routed)
		if err != nil {
			return nil, err
		}
		set[name] = struct{}{}
	}
	for _, trigger := range plan.Triggers {
		raw, err := json.Marshal(trigger["command"])
		if err != nil {
			return nil, err
		}
		if len(raw) == 0 || string(raw) == "null" {
			continue
		}
		routed, err := s.routedRawCommand(ctx, raw)
		if err != nil {
			return nil, err
		}
		name, err := commandSource(routed)
		if err != nil {
			return nil, err
		}
		set[name] = struct{}{}
	}
	for _, step := range plan.Steps {
		if len(step.Command) == 0 || string(step.Command) == "null" {
			continue
		}
		routed, err := s.routedRawCommand(ctx, step.Command)
		if err != nil {
			return nil, err
		}
		name, err := commandSource(routed)
		if err != nil {
			return nil, err
		}
		set[name] = struct{}{}
	}
	if len(set) == 0 {
		set[DefaultSource] = struct{}{}
	}
	names := make([]string, 0, len(set))
	for name := range set {
		names = append(names, name)
	}
	sort.Strings(names)
	return names, nil
}

// RunAtomicSources mirrors Node runAtomic(sources, fn): one known source owns
// the transaction; multiple sources run sequentially with explicit non-atomic
// feedback unless an explicit Session rejects their writes.
func (s *Store) RunAtomicSources(ctx context.Context, sources []string, fn func(context.Context) error) error {
	return s.runAtomicSources(ctx, sources, fn)
}

func (s *Store) runAtomicSources(ctx context.Context, sources []string, fn func(context.Context) error) error {
	if sessionFrom(ctx) != nil {
		return fn(ctx)
	}
	unique := map[string]struct{}{}
	for _, name := range sources {
		if name == "" {
			name = DefaultSource
		}
		unique[name] = struct{}{}
	}
	if len(unique) > 1 {
		s.warnNonAtomicSources(ctx, unique)
		return fn(ctx)
	}
	name := DefaultSource
	for candidate := range unique {
		name = candidate
	}
	if _, registered := s.source(name); name != DefaultSource || registered {
		return s.RunAtomicSource(ctx, name, fn)
	}
	return s.RunAtomic(ctx, fn)
}

// ensureSingleAtomicSource enforces claim/CAS's single-source contract before
// opening a transaction or executing the first command.
func (s *Store) ensureSingleAtomicSource(ctx context.Context, commands []json.RawMessage) (string, error) {
	plan := atomicPlanShape{Steps: make([]atomicPlanStep, 0, len(commands))}
	for _, raw := range commands {
		plan.Steps = append(plan.Steps, atomicPlanStep{Command: raw})
	}
	sources, err := s.commandSourcesOf(ctx, plan)
	if err != nil {
		return "", err
	}
	if len(sources) != 1 {
		return "", fmt.Errorf("PushdownUnsupportedError: SQL 下推不支持（claim）: concurrencyPrimitivesSingleSource；claim/compareAndSet 仅支持单一数据源（同事务语义）；实际涉及: %s", strings.Join(sources, ", "))
	}
	return sources[0], nil
}

func (s *Store) warnNonAtomicSources(ctx context.Context, unique map[string]struct{}) {
	names := make([]string, 0, len(unique))
	for name := range unique {
		if name == "" {
			name = DefaultSource
		}
		names = append(names, name)
	}
	sort.Strings(names)
	s.EmitFeedback(ctx, map[string]any{
		"type": "non_atomic_write", "code": "nonAtomic", "layer": "crud", "sources": names,
		"message": fmt.Sprintf("本次写调用跨 %d 个数据源（%s）：无法原子，按顺序执行（非原子）", len(names), strings.Join(names, ", ")),
		"hint":    "把写操作收敛到单源；或在 Store.Session 内执行以便跨源写被拒（fail-closed）",
	})
}

// declareTriggerSources mirrors Node's update/remove second-planning warning.
// It does not expand an already-bound transaction or permit a later cross-
// source write: executeRawCommand remains the final fail-closed guard.
func (s *Store) declareTriggerSources(ctx context.Context, base []string, triggers []map[string]any) error {
	if sessionFrom(ctx) != nil || len(triggers) == 0 {
		return nil
	}
	plan := atomicPlanShape{Triggers: triggers}
	triggerSources, err := s.commandSourcesOf(ctx, plan)
	if err != nil {
		return err
	}
	unique := map[string]struct{}{}
	for _, name := range append(base, triggerSources...) {
		if name == "" {
			name = DefaultSource
		}
		unique[name] = struct{}{}
	}
	if len(unique) > 1 {
		s.warnNonAtomicSources(ctx, unique)
	}
	return nil
}

func (s *Store) runAtomicForCommand(ctx context.Context, raw json.RawMessage, fn func(context.Context) error) error {
	raw, err := s.routedRawCommand(ctx, raw)
	if err != nil {
		return err
	}
	name, err := commandSource(raw)
	if err != nil {
		return err
	}
	if _, registered := s.source(name); name != DefaultSource || registered {
		return s.RunAtomicSource(ctx, name, fn)
	}
	return s.RunAtomic(ctx, fn)
}

func sourceTxFrom(ctx context.Context) *sourceTxState {
	if ctx == nil {
		return nil
	}
	state, _ := ctx.Value(sourceTxKey{}).(*sourceTxState)
	return state
}

func withSourceTx(ctx context.Context, state *sourceTxState) context.Context {
	return context.WithValue(ctx, sourceTxKey{}, state)
}
