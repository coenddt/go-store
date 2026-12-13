// ddl.go —— 简版 SQLite 建表器（schema def → CREATE TABLE 文本；不连库、不回写）。
//
// 对齐 nodejs-store/src/ddl.js 与 py-store/src/py_store/ddl.py 的 SQLite 分支语义：
//   - 物理列名 = core::naming 的 snake_case（经 FFI，宿主不自研转换）；
//     执行期 SQL 由 core dialect 生成，两侧必须同源，否则 `no column named created_at`；
//   - 标量字段按声明类型建列；object/array → TEXT（JSON 文本列，读侧由 core row 还原）；
//   - 每表必建 __present 哨兵列（存「显式存在字段集合」，core dialect 物理契约）；
//   - timestamps !== false → 追加 created_at / updated_at（INTEGER 毫秒）；
//   - creator 权限（read/write 含 creator）→ 补归属键列（ownerKey，缺省 createdBy，
//     与 core registry::add_owner_field 同规则）；
//   - 归档表 <collection>_deleted 同结构 + deleted_at。
//
// v0 范围诚实声明：覆盖标量列、时间戳与归属键；schema.indexes 索引 DDL、autoincrement 主键、
// MySQL/PG 方言属后续阶段（与 rust-store/host v0 同策略，建表可由调用方脚本替代）。

package gostore

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"sync"
)

// 内建列逻辑名（与 core schema/registry.rs 同源）
const (
	defaultOwnerKey = "createdBy"
	deletedAtKey    = "deletedAt"
)

// pname 逻辑名 → SQLite 物理标识符。家族唯一算法在 core::naming（经 FFI），
// 宿主不得自研 snake_case 转换；`_id` 与 `__` 前缀保留原名（core dialect::physical_of）。
// core::naming 是纯函数（同输入恒同输出），翻译结果进程级缓存，消除建表
// 反复执行时的逐字段 FFI 往返。
var pnameCache sync.Map // logical string → physical string

func pname(logical string) (string, error) {
	if logical == "" || logical == "_id" || strings.HasPrefix(logical, "__") {
		return logical, nil
	}
	if v, ok := pnameCache.Load(logical); ok {
		return v.(string), nil
	}
	if err := load(); err != nil {
		return "", err
	}
	lp, err := rawCFor(logical)
	if err != nil {
		return "", err
	}
	defer freeCArg(lp)
	bp, err := rawCFor("sqlite")
	if err != nil {
		return "", err
	}
	defer freeCArg(bp)
	var out string
	if err := callFFIInto(rcoreTranslateName(lp, bp), &out); err != nil {
		return "", fmt.Errorf("逻辑名 %q 的物理名翻译失败: %w", logical, err)
	}
	pnameCache.Store(logical, out)
	return out, nil
}

// hasCreatorRole defn.read / defn.write 是否含 creator（accept []any / []string）
func hasCreatorRole(v any) bool {
	switch list := v.(type) {
	case []any:
		for _, r := range list {
			if s, ok := r.(string); ok && s == "creator" {
				return true
			}
		}
	case []string:
		for _, r := range list {
			if r == "creator" {
				return true
			}
		}
	}
	return false
}

// ownerColumn creator 权限隐含的归属键；返回 (逻辑名, 是否需要补列)。
func ownerColumn(defn map[string]any) (string, bool) {
	if !hasCreatorRole(defn["read"]) && !hasCreatorRole(defn["write"]) {
		return "", false
	}
	if k, ok := defn["ownerKey"].(string); ok && k != "" {
		return k, true
	}
	return defaultOwnerKey, true
}

// sqliteTypes schema 声明类型 → SQLite 列类型（对齐 ddl.js TYPES 的 sqlite 分支）
var sqliteTypes = map[string]string{
	"string":   "TEXT",
	"int":      "INTEGER",
	"long":     "INTEGER",
	"number":   "INTEGER",
	"float":    "REAL",
	"double":   "REAL",
	"bool":     "INTEGER",
	"boolean":  "INTEGER",
	"datetime": "INTEGER",
	"date":     "INTEGER",
	"object":   "TEXT",
	"array":    "TEXT",
	"vector":   "TEXT",
}

func quoteIdentSQLite(ident string) string {
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// EnsureTables 为 schema 建主表与归档表（IF NOT EXISTS，幂等）。
func (s *Store) EnsureTables(defn map[string]any) error {
	return s.EnsureTablesContext(context.Background(), defn)
}

// EnsureTablesContext executes CREATE TABLE on the ambient transaction when present.
func (s *Store) EnsureTablesContext(ctx context.Context, defn map[string]any) error {
	ctx = withDefinitionSource(ctx, defn)
	backend := s.backend
	sourceName := definitionSource(defn)
	if route, present := routeFrom(ctx); present && route.Source != nil && *route.Source != "" {
		sourceName = *route.Source
	}
	if registered, ok := s.source(sourceName); ok {
		sqlSource, ok := registered.(*SQLSource)
		if !ok {
			return fmt.Errorf("DDL_SOURCE_UNSUPPORTED: 数据源 %q 不是 SQL source", sourceName)
		}
		backend = sqlSource.backend
	} else if sourceName != DefaultSource {
		return fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未注册，拒绝生成默认方言 DDL", sourceName)
	}
	var stmts []string
	var err error
	if backend == "sqlite" {
		stmts, err = CreateTableStatements(defn)
	} else {
		stmts, err = CreateTableStatementsForBackend(backend, defn, true)
	}
	if err != nil {
		return err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return err
	}
	defer release()
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("DDL 执行失败: %w\n语句: %s", err, stmt)
		}
	}
	return nil
}

// AddMissingColumns adds declared columns absent from oldDefn to both the main
// and archive tables. It does not widen types, delete fields or create indexes.
// The caller supplies the authoritative old definition and ambient transaction.
func (s *Store) AddMissingColumns(ctx context.Context, defn, oldDefn map[string]any) error {
	oldFields, _ := oldDefn["fields"].(map[string]any)
	stmts, err := AddColumnStatements(defn, oldFields)
	if err != nil {
		return err
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return err
	}
	defer release()
	for _, stmt := range stmts {
		if _, err := conn.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("DDL 加列失败: %w\n语句: %s", err, stmt)
		}
	}
	return nil
}

// AddColumnStatements returns SQLite ALTER TABLE statements for newly declared
// fields. DEFAULT is rejected for object/array/vector, matching Node migration.
func AddColumnStatements(defn map[string]any, oldFields map[string]any) ([]string, error) {
	fields, _ := defn["fields"].(map[string]any)
	names := make([]string, 0, len(fields))
	for name := range fields {
		if _, exists := oldFields[name]; !exists && name != "_id" {
			names = append(names, name)
		}
	}
	sort.Strings(names)
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection, _ = defn["name"].(string)
	}
	table, err := pname(collection)
	if err != nil {
		return nil, err
	}
	deletedTable, err := pname(collection + "_deleted")
	if err != nil {
		return nil, err
	}
	database, _ := defn["database"].(string)
	schema, _ := defn["schema"].(string)
	table = QualifiedTable("sqlite", database, schema, table)
	deletedTable = QualifiedTable("sqlite", database, schema, deletedTable)
	stmts := []string{}
	for _, name := range names {
		field, _ := fields[name].(map[string]any)
		if field == nil {
			field = map[string]any{"type": fields[name]}
		}
		typ := "TEXT"
		if declared, _ := field["type"].(string); declared != "" {
			var ok bool
			typ, ok = sqliteTypes[declared]
			if !ok {
				return nil, fmt.Errorf("新列 %s 类型 %s 未知", name, declared)
			}
		}
		if field["default"] != nil {
			switch field["type"] {
			case "object", "array", "vector":
				return nil, fmt.Errorf("MIGRATION_UNSUPPORTED: 新列 %q（%s 列）不支持 DEFAULT", name, field["type"])
			}
		}
		column, err := pname(name)
		if err != nil {
			return nil, err
		}
		sqlType := quoteIdentSQLite(column) + " " + typ
		for _, target := range []string{table, deletedTable} {
			stmts = append(stmts, "ALTER TABLE "+target+" ADD COLUMN "+sqlType)
		}
	}
	return stmts, nil
}

// CreateIndexStatements emits SQLite index DDL with Node-compatible vector
// index feedback. Callers with a Store use CreateIndexes to receive events.
func CreateIndexStatements(defn map[string]any, indexes []map[string]any) ([]string, error) {
	return IndexStatementsForBackend("sqlite", defn, indexes)
}

// IndexStatementsForBackend emits ordinary and pgvector index DDL. Auxiliary
// skips use the default logger; Store.CreateIndexes passes its feedback hook.
func IndexStatementsForBackend(backend string, defn map[string]any, indexes []map[string]any) ([]string, error) {
	return indexStatementsWithEvents(backend, defn, indexes, defaultDDLFeedback)
}

// buildTableColumns 生成主表列定义段：内置 _id 主键 + 声明字段列 + timestamps/owner
// 归属键（已声明则沿用声明列，不重复；归属键与 py implicit_columns 同序）。
func buildTableColumns(defn map[string]any, fields map[string]any, timestamps bool) ([]string, error) {
	// 列定义（按字段名排序保证输出确定）
	names := make([]string, 0, len(fields))
	for f := range fields {
		names = append(names, f)
	}
	sort.Strings(names)

	cols := []string{`"_id" TEXT PRIMARY KEY`}
	declared := map[string]bool{"_id": true}
	for _, f := range names {
		if f == "_id" {
			continue // 主键已内置（autoincrement 属后续阶段，见文件头声明）
		}
		spec, _ := fields[f].(map[string]any)
		typ := "TEXT"
		if spec != nil {
			if t, ok := spec["type"].(string); ok {
				if ct, ok := sqliteTypes[t]; ok {
					typ = ct
				} else {
					return nil, fmt.Errorf("字段 %s 类型 %s 不在 SQLite v0 类型表内", f, t)
				}
			}
		}
		col, err := pname(f)
		if err != nil {
			return nil, err
		}
		declared[col] = true
		cols = append(cols, quoteIdentSQLite(col)+" "+typ)
	}
	// 内建列：timestamps → 归属键（与 py implicit_columns 同序；已声明则沿用声明列，不重复）
	if timestamps {
		for _, logical := range []string{"createdAt", "updatedAt"} {
			col, err := pname(logical)
			if err != nil {
				return nil, err
			}
			if !declared[col] {
				declared[col] = true
				cols = append(cols, quoteIdentSQLite(col)+" INTEGER")
			}
		}
	}
	if owner, ok := ownerColumn(defn); ok {
		col, err := pname(owner)
		if err != nil {
			return nil, err
		}
		if !declared[col] {
			declared[col] = true
			cols = append(cols, quoteIdentSQLite(col)+" TEXT")
		}
	}
	return cols, nil
}

// CreateTableStatements 生成主表 + 归档表的 CREATE TABLE 语句。
func CreateTableStatements(defn map[string]any) ([]string, error) {
	name, _ := defn["name"].(string)
	if name == "" {
		return nil, fmt.Errorf("schema 缺少 name")
	}
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection = name
	}
	timestamps := true
	if v, ok := defn["timestamps"].(bool); ok {
		timestamps = v
	}

	fields, _ := defn["fields"].(map[string]any)
	if fields == nil {
		fields = map[string]any{}
	}

	cols, err := buildTableColumns(defn, fields, timestamps)
	if err != nil {
		return nil, err
	}
	cols = append(cols, `"__present" TEXT`)

	deletedCol, err := pname(deletedAtKey)
	if err != nil {
		return nil, err
	}
	colsDeleted := append([]string{}, cols...)
	colsDeleted = append(colsDeleted, quoteIdentSQLite(deletedCol)+" INTEGER")

	mainTable, err := pname(collection)
	if err != nil {
		return nil, err
	}
	deletedTable, err := pname(collection + "_deleted")
	if err != nil {
		return nil, err
	}
	database, _ := defn["database"].(string)
	schema, _ := defn["schema"].(string)
	main := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)",
		QualifiedTable("sqlite", database, schema, mainTable), strings.Join(cols, ", "))
	deleted := fmt.Sprintf("CREATE TABLE IF NOT EXISTS %s (%s)",
		QualifiedTable("sqlite", database, schema, deletedTable), strings.Join(colsDeleted, ", "))
	return []string{main, deleted}, nil
}
