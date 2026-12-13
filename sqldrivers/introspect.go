package sqldrivers

import (
	"context"
	"database/sql"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

// Introspect reads normalized MySQL/PostgreSQL metadata and maps it through
// core. These queries are read-only; no migration DDL is issued here.
// Real MySQL/PG instances remain an external verification item.
func Introspect(ctx context.Context, store *gostore.Store, db *sql.DB, backend, database, schema string) (*gostore.IntrospectRows, []map[string]any, error) {
	if store == nil || db == nil {
		return nil, nil, fmt.Errorf("sqldrivers.Introspect: store/db 必填")
	}
	rows, err := introspectSQLDialect(ctx, db, backend, database, schema)
	if err != nil {
		return nil, nil, err
	}
	defs, err := gostore.SchemaFromRows(rows)
	return rows, defs, err
}

func introspectSQLDialect(ctx context.Context, db gostore.MetadataQuerier, backend, database, schema string) (*gostore.IntrospectRows, error) {
	switch backend {
	case "mysql":
		return introspectMySQL(ctx, db, database)
	case "postgres", "postgresql":
		return introspectPostgres(ctx, db, schema)
	default:
		return nil, fmt.Errorf("sqldrivers 不支持 introspect %q", backend)
	}
}

func introspectMySQL(ctx context.Context, db gostore.MetadataQuerier, database string) (*gostore.IntrospectRows, error) {
	filter := "table_schema = DATABASE()"
	args := []any{}
	if database != "" {
		filter = "table_schema = ?"
		args = append(args, database)
	}
	out := emptyRows()
	tableSQL := `SELECT table_name AS name FROM information_schema.tables WHERE ` + filter + ` AND table_type = 'BASE TABLE' ORDER BY table_name`
	if err := queryInto(ctx, db, tableSQL, args, func(row map[string]any) {
		if database != "" {
			row["database"] = database
		}
		out.Tables = append(out.Tables, row)
	}); err != nil {
		return nil, err
	}
	columnSQL := `SELECT table_name AS "table", column_name AS name, column_type AS type,
		is_nullable AS nullable, column_key AS columnKey FROM information_schema.columns
		WHERE ` + filter + ` ORDER BY table_name, ordinal_position`
	if err := queryInto(ctx, db, columnSQL, args, func(row map[string]any) {
		out.Columns = append(out.Columns, map[string]any{
			"table": row["table"], "name": row["name"], "type": row["type"],
			"notnull": yesFlag(fmt.Sprint(row["nullable"]) == "NO"),
			"pk":      yesFlag(fmt.Sprint(row["columnKey"]) == "PRI"),
		})
	}); err != nil {
		return nil, err
	}
	fkSQL := `SELECT table_name AS "table", column_name AS "column",
		referenced_table_name AS "refTable", referenced_column_name AS "refColumn"
		FROM information_schema.key_column_usage WHERE ` + filter + `
		AND referenced_table_name IS NOT NULL ORDER BY table_name, ordinal_position`
	if err := queryInto(ctx, db, fkSQL, args, func(row map[string]any) { out.FKs = append(out.FKs, row) }); err != nil {
		return nil, err
	}
	indexSQL := `SELECT table_name AS "table", index_name AS name, non_unique AS nonUnique,
		seq_in_index AS seq, column_name AS "column", collation AS direction FROM information_schema.statistics
		WHERE ` + filter + ` ORDER BY table_name, index_name, seq_in_index`
	indexRows := []map[string]any{}
	if err := queryInto(ctx, db, indexSQL, args, func(row map[string]any) { indexRows = append(indexRows, row) }); err != nil {
		return nil, err
	}
	out.Indexes = groupIndexes(indexRows, "nonUnique", true)
	return out, nil
}

func introspectPostgres(ctx context.Context, db gostore.MetadataQuerier, schema string) (*gostore.IntrospectRows, error) {
	if schema == "" {
		schema = "public"
	}
	out := emptyRows()
	if err := queryInto(ctx, db, `SELECT table_name AS name FROM information_schema.tables
		WHERE table_schema = $1 AND table_type = 'BASE TABLE' ORDER BY table_name`, []any{schema}, func(row map[string]any) {
		row["schema"] = schema
		out.Tables = append(out.Tables, row)
	}); err != nil {
		return nil, err
	}
	if err := queryInto(ctx, db, `SELECT c.table_name AS "table", c.column_name AS name,
		c.data_type AS type, c.is_nullable AS nullable,
		CASE WHEN pk.column_name IS NULL THEN 0 ELSE 1 END AS pk
		FROM information_schema.columns c LEFT JOIN (
			SELECT kcu.table_schema, kcu.table_name, kcu.column_name
			FROM information_schema.table_constraints tc
			JOIN information_schema.key_column_usage kcu
			  ON kcu.constraint_name = tc.constraint_name AND kcu.table_schema = tc.table_schema
			WHERE tc.constraint_type = 'PRIMARY KEY' AND tc.table_schema = $1
		) pk ON pk.table_schema = c.table_schema AND pk.table_name = c.table_name
			AND pk.column_name = c.column_name
		WHERE c.table_schema = $1 ORDER BY c.table_name, c.ordinal_position`, []any{schema}, func(row map[string]any) {
		out.Columns = append(out.Columns, map[string]any{
			"table": row["table"], "name": row["name"], "type": row["type"],
			"notnull": yesFlag(fmt.Sprint(row["nullable"]) == "NO"), "pk": metadataInt(row["pk"]),
		})
	}); err != nil {
		return nil, err
	}
	if err := queryInto(ctx, db, `SELECT src.relname AS "table", sa.attname AS "column",
		ref.relname AS "refTable", ra.attname AS "refColumn"
		FROM pg_constraint con JOIN pg_class src ON src.oid = con.conrelid
		JOIN pg_class ref ON ref.oid = con.confrelid
		JOIN pg_namespace ns ON ns.oid = src.relnamespace
		JOIN LATERAL unnest(con.conkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN LATERAL unnest(con.confkey) WITH ORDINALITY AS f(attnum, ord) ON f.ord = k.ord
		JOIN pg_attribute sa ON sa.attrelid = con.conrelid AND sa.attnum = k.attnum
		JOIN pg_attribute ra ON ra.attrelid = con.confrelid AND ra.attnum = f.attnum
		WHERE con.contype = 'f' AND ns.nspname = $1 ORDER BY src.relname, k.ord`, []any{schema}, func(row map[string]any) {
		out.FKs = append(out.FKs, row)
	}); err != nil {
		return nil, err
	}
	indexRows := []map[string]any{}
	if err := queryInto(ctx, db, `SELECT t.relname AS "table", i.relname AS name,
		CASE WHEN ix.indisunique THEN 1 ELSE 0 END AS unique,
		a.attname AS "column", opts.option AS direction
		FROM pg_index ix JOIN pg_class t ON t.oid = ix.indrelid
		JOIN pg_class i ON i.oid = ix.indexrelid
		JOIN pg_namespace ns ON ns.oid = t.relnamespace
		JOIN LATERAL unnest(ix.indkey) WITH ORDINALITY AS k(attnum, ord) ON true
		JOIN LATERAL unnest(ix.indoption) WITH ORDINALITY AS opts(option, ord) ON opts.ord = k.ord
		LEFT JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = k.attnum
		WHERE ns.nspname = $1 AND NOT ix.indisprimary
		ORDER BY t.relname, i.relname, k.ord`, []any{schema}, func(row map[string]any) {
		indexRows = append(indexRows, row)
	}); err != nil {
		return nil, err
	}
	out.Indexes = groupIndexes(indexRows, "unique", false)
	return out, nil
}

func emptyRows() *gostore.IntrospectRows {
	return &gostore.IntrospectRows{Tables: []map[string]any{}, Columns: []map[string]any{}, FKs: []map[string]any{}, Indexes: []map[string]any{}}
}

func yesFlag(v bool) int {
	if v {
		return 1
	}
	return 0
}

func metadataInt(v any) int {
	switch n := v.(type) {
	case int64:
		return int(n)
	case float64:
		return int(n)
	default:
		return 0
	}
}
