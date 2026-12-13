package gostore

import (
	"context"
	"database/sql"
	"fmt"
)

// IntrospectRows is the normalized physical schema contract consumed by core.
type IntrospectRows struct {
	Tables  []map[string]any `json:"tables"`
	Columns []map[string]any `json:"columns"`
	FKs     []map[string]any `json:"fks"`
	Indexes []map[string]any `json:"indexes"`
}

// MetadataQuerier is satisfied by both *sql.DB, *sql.Conn and *sql.Tx.
type MetadataQuerier interface {
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
}

// Introspect reads physical metadata only; it never issues DDL. SQLite PRAGMA
// table names come from sqlite_master and are quoted. database/schema filters
// follow Node's introspect modules. MySQL/PG live in their driver modules so
// core remains SQLite-only by default.
func (s *Store) Introspect(ctx context.Context, database, schema string) (*IntrospectRows, error) {
	sourceName := DefaultSource
	if route, present := routeFrom(ctx); present && route.Source != nil && *route.Source != "" {
		sourceName = *route.Source
	}
	if source, ok := s.source(sourceName); ok {
		introspector, ok := source.(interface {
			Introspect(context.Context, string, string) (*IntrospectRows, error)
		})
		if !ok {
			return nil, fmt.Errorf("SQL_INTROSPECT_SOURCE_UNSUPPORTED: 数据源 %q 不支持物理结构读取", sourceName)
		}
		return introspector.Introspect(ctx, database, schema)
	}
	if sourceName != DefaultSource {
		return nil, fmt.Errorf("ERR_DATASOURCE_NOT_REGISTERED: 数据源 %q 未注册，拒绝 introspect 回落默认库", sourceName)
	}
	if s.IntrospectFunc != nil {
		return s.IntrospectFunc(ctx, database, schema)
	}
	if s.backend != "sqlite" {
		return nil, fmt.Errorf("core.Introspect 仅内建 sqlite；%s 请使用 sqldrivers.Introspect", s.backend)
	}
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return introspectSQLite(ctx, conn, database)
}

func introspectSQL(ctx context.Context, db *sql.DB, database string) (*IntrospectRows, error) {
	if db == nil {
		return nil, fmt.Errorf("introspectSQL: db 为 nil")
	}
	conn, err := db.Conn(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = conn.Close() }()
	return introspectSQLite(ctx, conn, database)
}

func introspectSQLite(ctx context.Context, conn sqlExecutor, database string) (*IntrospectRows, error) {
	master := "sqlite_master"
	if database != "" {
		known, err := queryMetadataRows(ctx, conn, "PRAGMA database_list")
		if err != nil {
			return nil, err
		}
		found := false
		for _, row := range known {
			if fmt.Sprint(row["name"]) == database {
				found = true
			}
		}
		if !found {
			return nil, fmt.Errorf("SQLite attached db 不存在: %s", database)
		}
		master = quoteIdentSQLite(database) + ".sqlite_master"
	}
	tableRows, err := queryMetadataRows(ctx, conn,
		"SELECT name FROM "+master+" WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name")
	if err != nil {
		return nil, err
	}
	out := &IntrospectRows{Tables: []map[string]any{}, Columns: []map[string]any{}, FKs: []map[string]any{}, Indexes: []map[string]any{}}
	for _, row := range tableRows {
		name := fmt.Sprint(row["name"])
		table := map[string]any{"name": name}
		if database != "" {
			table["database"] = database
		}
		out.Tables = append(out.Tables, table)
		quoted := quoteIdentSQLite(name)
		pragmaSchema := ""
		if database != "" {
			pragmaSchema = quoteIdentSQLite(database) + "."
		}
		columns, err := queryMetadataRows(ctx, conn, "PRAGMA "+pragmaSchema+"table_info("+quoted+")")
		if err != nil {
			return nil, err
		}
		for _, c := range columns {
			out.Columns = append(out.Columns, map[string]any{
				"table": name, "name": c["name"], "type": c["type"],
				"notnull": metadataFlag(c["notnull"]), "pk": metadataFlag(c["pk"]),
			})
		}
		fks, err := queryMetadataRows(ctx, conn, "PRAGMA "+pragmaSchema+"foreign_key_list("+quoted+")")
		if err != nil {
			return nil, err
		}
		for _, f := range fks {
			refColumn, _ := f["to"].(string)
			if refColumn == "" {
				refColumn = "_id"
			}
			out.FKs = append(out.FKs, map[string]any{
				"table": name, "column": f["from"], "refTable": f["table"], "refColumn": refColumn,
			})
		}
		indexes, err := queryMetadataRows(ctx, conn, "PRAGMA "+pragmaSchema+"index_list("+quoted+")")
		if err != nil {
			return nil, err
		}
		for _, idx := range indexes {
			if fmt.Sprint(idx["origin"]) == "pk" {
				continue
			}
			indexName := fmt.Sprint(idx["name"])
			info, err := queryMetadataRows(ctx, conn, "PRAGMA "+pragmaSchema+"index_xinfo("+quoteIdentSQLite(indexName)+")")
			if err != nil {
				return nil, err
			}
			columns := []any{}
			directions := []any{}
			for _, item := range info {
				if metadataFlag(item["key"]) == 0 || item["name"] == nil {
					continue
				}
				columns = append(columns, item["name"])
				direction := int64(1)
				if metadataFlag(item["desc"]) != 0 {
					direction = -1
				}
				directions = append(directions, direction)
			}
			out.Indexes = append(out.Indexes, map[string]any{
				"table": name, "name": indexName, "columns": columns,
				"directions": directions, "unique": metadataFlag(idx["unique"]),
			})
		}
	}
	return out, nil
}

// SchemaFromRows invokes core's canonical physical-row mapping. It does not
// invent field types in Go.
func SchemaFromRows(rows *IntrospectRows) ([]map[string]any, error) {
	raw, err := cArgFor(rows)
	if err != nil {
		return nil, err
	}
	defer freeCArg(raw)
	ret := rcoreSchemaFromRows(raw)
	var defs []map[string]any
	if err := callFFIInto(ret, &defs); err != nil {
		return nil, err
	}
	return defs, nil
}

func queryMetadataRows(ctx context.Context, conn sqlExecutor, query string, args ...any) ([]map[string]any, error) {
	rows, err := conn.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("introspect 查询失败: %w\n语句: %s", err, query)
	}
	values, err := rowsToValues(rows)
	_ = rows.Close()
	return values, err
}

func metadataFlag(v any) int {
	switch n := v.(type) {
	case int64:
		if n != 0 {
			return 1
		}
	case float64:
		if n != 0 {
			return 1
		}
	case bool:
		if n {
			return 1
		}
	}
	return 0
}
