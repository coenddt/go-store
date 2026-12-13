package gostore

import (
	"context"
	"fmt"
	"strings"
)

// CreateTableStatementsForBackend emits main+archive DDL for MySQL/PG/SQLite.
// Unlike EnsureTablesContext's SQLite IF NOT EXISTS helper, migration addTable
// uses plain CREATE TABLE because the table was proven absent by introspection
// or explicit old definition.
func CreateTableStatementsForBackend(backend string, defn map[string]any, ifNotExists bool) ([]string, error) {
	main, err := createOneTable(backend, defn, ifNotExists)
	if err != nil {
		return nil, err
	}
	out := []string{main}
	if defn["archive"] != false {
		archive, err := createOneTable(backend, archiveDefinition(defn), ifNotExists)
		if err != nil {
			return nil, err
		}
		out = append(out, archive)
	}
	return out, nil
}

func createOneTable(backend string, defn map[string]any, ifNotExists bool) (string, error) {
	if _, err := typeIndex(backend); err != nil {
		return "", err
	}
	table, err := PhysicalCollection(backend, defn)
	if err != nil {
		return "", err
	}
	sourceFields, _ := defn["fields"].(map[string]any)
	fields := make(map[string]any, len(sourceFields)+2)
	for name, field := range sourceFields {
		fields[name] = field
	}
	if _, ok := fields["_id"]; !ok {
		// Core supplies the implicit _id field at registration. Keep DDL usable
		// for raw user definitions without mutating the host cache.
		fields["_id"] = "string"
	}
	if _, ok := fields[deletedAtKey]; !ok && defn["archive"] != false && defn["_isArchive"] == true {
		fields[deletedAtKey] = map[string]any{"type": "number"}
	}
	columns := []tableColumn{}
	for _, name := range SortedFieldNames(fields) {
		field := fields[name]
		spec, _ := field.(map[string]any)
		typ, err := ColumnSQL(backend, field)
		if err != nil && name == "_id" {
			typ = [3]string{"VARCHAR(64)", "TEXT", "TEXT"}[backendIndex(backend)]
			err = nil
		}
		if err != nil {
			return "", err
		}
		physical, err := PhysicalName(backend, name)
		if err != nil {
			return "", err
		}
		pk := name == "_id"
		auto := pk && spec != nil && spec["strategy"] == "autoincrement"
		if pk && auto {
			switch backend {
			case "mysql":
				typ = "INT AUTO_INCREMENT"
			case "postgres":
				typ = "SERIAL"
			case "sqlite":
				typ = "INTEGER"
			}
		}
		columns = append(columns, tableColumn{name: physical, typ: typ, pk: pk, auto: auto})
	}
	declared := map[string]bool{}
	for _, column := range columns {
		declared[column.name] = true
	}
	addImplicit := func(logical, typ string) error {
		physical, err := PhysicalName(backend, logical)
		if err != nil {
			return err
		}
		if !declared[physical] {
			declared[physical] = true
			columns = append(columns, tableColumn{name: physical, typ: typ})
		}
		return nil
	}
	idx := backendIndex(backend)
	if defn["timestamps"] != false {
		for _, name := range []string{"createdAt", "updatedAt"} {
			if err := addImplicit(name, dialectTypes["number"][idx]); err != nil {
				return "", err
			}
		}
	}
	if owner, ok := ownerColumn(defn); ok {
		if err := addImplicit(owner, dialectTypes["string"][idx]); err != nil {
			return "", err
		}
	}
	columns = append(columns, tableColumn{name: "__present", typ: [3]string{"VARCHAR(255)", "TEXT", "TEXT"}[idx]})
	lines := make([]string, 0, len(columns)+1)
	for _, column := range columns {
		q := QuoteIdent(backend, column.name)
		switch {
		case column.pk && column.auto && backend == "sqlite":
			lines = append(lines, q+" "+column.typ+" PRIMARY KEY AUTOINCREMENT")
		case column.pk && backend == "mysql":
			lines = append(lines, q+" "+column.typ+" NOT NULL")
		case column.pk:
			lines = append(lines, q+" "+column.typ+" PRIMARY KEY")
		default:
			lines = append(lines, q+" "+column.typ)
		}
	}
	if backend == "mysql" {
		lines = append(lines, "PRIMARY KEY ("+QuoteIdent(backend, "_id")+")")
	}
	exists := ""
	if ifNotExists {
		exists = "IF NOT EXISTS "
	}
	database, _ := defn["database"].(string)
	schema, _ := defn["schema"].(string)
	return "CREATE TABLE " + exists + QualifiedTable(backend, database, schema, table) + " (\n  " +
		strings.Join(lines, ",\n  ") + "\n)", nil
}

type tableColumn struct {
	name string
	typ  string
	pk   bool
	auto bool
}

func backendIndex(backend string) int {
	idx, _ := typeIndex(backend)
	return idx
}

// ExecStatements executes DDL on the ambient transaction/connection.
func (s *Store) ExecStatements(ctx context.Context, statements []string) error {
	conn, release, err := s.executor(ctx)
	if err != nil {
		return err
	}
	defer release()
	for _, statement := range statements {
		if _, err := conn.ExecContext(ctx, statement); err != nil {
			return fmt.Errorf("DDL 执行失败: %w\n语句: %s", err, statement)
		}
	}
	return nil
}

// RawQuery executes a read-only raw SQL statement and returns named rows.
// It is intended for migration probes and ops diagnostics, not GQL queries.
func (s *Store) RawQuery(ctx context.Context, statement string, args ...any) ([]map[string]any, error) {
	conn, release, err := s.executor(ctx)
	if err != nil {
		return nil, err
	}
	defer release()
	return queryMetadataRows(ctx, conn, statement, args...)
}
