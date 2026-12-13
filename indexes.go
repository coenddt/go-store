package gostore

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// IndexEvent is emitted for auxiliary index fallback/failure paths.
type IndexEvent struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Layer   string `json:"layer"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
	Schema  string `json:"schema,omitempty"`
	Source  string `json:"source,omitempty"`
}

// IndexSource is implemented by non-SQL adapters that can inspect and create
// indexes. ExistingNames returns driver-native index names.
type IndexSource interface {
	ListIndexNames(ctx context.Context, collection, database string) ([]string, error)
	CreateIndex(ctx context.Context, collection, database string, keys []IndexKey, options map[string]any) error
}

// IndexKey preserves declaration order for compound Mongo indexes.
type IndexKey struct {
	Field string
	Value any
}

// IndexNamespaceNotFound lets Mongo adapters classify a missing first
// collection without swallowing connection/program errors.
type IndexNamespaceNotFound interface {
	IndexNamespaceNotFound() bool
}

func (s *Store) emitIndex(event IndexEvent) {
	s.emitStructured(context.Background(), event)
	if s.IndexFeedback != nil {
		s.IndexFeedback(event)
	}
}

func definitionIndexes(defn map[string]any) []map[string]any {
	raw, ok := defn["indexes"].([]any)
	if !ok {
		if direct, ok := defn["indexes"].([]map[string]any); ok {
			return direct
		}
		return nil
	}
	out := make([]map[string]any, 0, len(raw))
	for _, item := range raw {
		if index, ok := item.(map[string]any); ok {
			out = append(out, index)
		}
	}
	return out
}

func definitionSource(defn map[string]any) string {
	if source, ok := defn["datasource"].(string); ok && source != "" {
		return source
	}
	return DefaultSource
}

// CreateIndexes executes explicit SQL DDL on the definition's own source and
// dialect. Mongo definitions must use EnsureIndexes instead of SQL statements.
func (s *Store) CreateIndexes(ctx context.Context, defn map[string]any, indexes []map[string]any) error {
	ctx = withDefinitionSource(ctx, defn)
	name := definitionSource(defn)
	if route, present := routeFrom(ctx); present && route.Source != nil && *route.Source != "" {
		name = *route.Source
	}
	backend := s.backend
	if source, ok := s.source(name); ok {
		kinded, ok := source.(KindedSource)
		if !ok {
			return fmt.Errorf("INDEX_DIALECT_UNKNOWN: 数据源 %q 未声明 Kind()", name)
		}
		if kinded.Kind() == "mongodb" {
			return fmt.Errorf("INDEX_BACKEND_UNSUPPORTED: Mongo 数据源请使用 EnsureIndexes")
		}
		sqlSource, ok := source.(*SQLSource)
		if !ok {
			return fmt.Errorf("INDEX_EXECUTOR_UNSUPPORTED: 数据源 %q 类型 %T 不支持 SQL DDL", name, source)
		}
		backend = sqlSource.backend
	} else if name != DefaultSource {
		return fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未在 Go 宿主注册；拒绝回落默认 SQL", name)
	}
	stmts, err := indexStatementsWithEvents(backend, defn, indexes, s.emitDDL)
	if err != nil {
		return err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return err
	}
	defer release()
	return execIndexStatements(ctx, conn, stmts)
}

func execIndexStatements(ctx context.Context, conn sqlExecutor, stmts []string) error {
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("DDL 创建索引失败: %w\n语句: %s", err, stmt)
		}
	}
	return nil
}

// EnsureIndexes mirrors Node createIndexesIfNeeded: missing connections and
// SQL sources are skipped; list/configuration errors fail fast; a single
// index creation failure is reported and the next index continues.
func (s *Store) EnsureIndexes(ctx context.Context) error {
	s.mu.RLock()
	names := make([]string, 0, len(s.definitions))
	for name := range s.definitions {
		if !strings.HasSuffix(name, "Deleted") {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	defs := make([]map[string]any, 0, len(names))
	for _, name := range names {
		defs = append(defs, s.definitions[name])
	}
	s.mu.RUnlock()
	for _, defn := range defs {
		if err := s.ensureDefinitionIndexes(ctx, defn); err != nil {
			if _, creation := err.(indexCreationError); creation {
				name, _ := defn["name"].(string)
				s.emitIndex(IndexEvent{
					Type: "index_create_failed", Code: "indexCreateFailed", Layer: "host",
					Message: fmt.Sprintf("创建索引失败 %s: %v", name, err),
					Hint:    "检查该集合的索引定义与连接权限；索引缺失不影响读写，相关查询将退化为全表扫描",
					Schema:  name, Source: definitionSource(defn),
				})
				continue
			}
			return err
		}
	}
	return nil
}

type indexCreationError struct{ err error }

func (e indexCreationError) Error() string { return e.err.Error() }
func (e indexCreationError) Unwrap() error { return e.err }

func (s *Store) ensureDefinitionIndexes(ctx context.Context, defn map[string]any) error {
	indexes := definitionIndexes(defn)
	if len(indexes) == 0 {
		return nil
	}
	sourceName := definitionSource(defn)
	source, ok := s.source(sourceName)
	if !ok {
		if sourceName == DefaultSource {
			return nil // default SQL indexes are managed by migration/DDL, not this Mongo path
		}
		return nil // same soft skip as Node when this source is absent from init connections
	}
	indexSource, ok := source.(IndexSource)
	if !ok {
		kind := ""
		if kinded, ok := source.(KindedSource); ok {
			kind = kinded.Kind()
		}
		switch kind {
		case "sqlite", "mysql", "postgresql", "postgres":
			return nil // SQL indexes are migration/explicit-DDL metadata
		}
		s.emitIndex(IndexEvent{
			Type: "local_indexes_ignored", Code: "localIndexesIgnored", Layer: kind,
			Message: fmt.Sprintf("schema %s 声明了 indexes，但数据源 %s(%s) 不支持自动索引", defn["name"], sourceName, kind),
			Hint:    "为该数据源实现 IndexSource；SQL 索引由 migrate/CreateIndexes 管理",
			Schema:  fmt.Sprint(defn["name"]), Source: sourceName,
		})
		return nil
	}
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection, _ = defn["name"].(string)
	}
	database, _ := defn["database"].(string)
	existing, err := indexSource.ListIndexNames(ctx, collection, database)
	if err != nil {
		if missing, ok := err.(IndexNamespaceNotFound); ok && missing.IndexNamespaceNotFound() {
			existing = nil
		} else {
			return err
		}
	}
	known := map[string]bool{}
	for _, name := range existing {
		known[name] = true
	}
	for _, index := range indexes {
		keys, err := mongoIndexKeys(index)
		if err != nil {
			return indexCreationError{err}
		}
		if len(keys) == 0 {
			continue
		}
		options := mongoIndexOptions(index)
		// Node parity: only the driver-default key-pattern name is used for
		// idempotency, regardless of a custom options.name.
		if known[mongoIndexName(keys)] {
			continue
		}
		if err := indexSource.CreateIndex(ctx, collection, database, keys, options); err != nil {
			return indexCreationError{err}
		}
		known[mongoIndexName(keys)] = true
	}
	return nil
}
