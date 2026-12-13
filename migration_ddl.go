package gostore

import (
	"fmt"
	"strings"
)

// AddColumnStatementsForBackend generates main+archive ADD COLUMN statements.
// DEFAULT for object/array/vector is rejected as in Node's migrate.js.
func AddColumnStatementsForBackend(backend string, defn map[string]any, oldFields map[string]any, archiveState ...map[string]bool) ([]string, error) {
	table, err := QualifiedCollection(backend, defn)
	if err != nil {
		return nil, err
	}
	archive := archiveDefinition(defn)
	archiveTable, err := QualifiedCollection(backend, archive)
	if err != nil {
		return nil, err
	}
	archiveExisting := map[string]bool{}
	if len(archiveState) > 0 && archiveState[0] != nil {
		archiveExisting = archiveState[0]
	}
	fields, _ := defn["fields"].(map[string]any)
	out := []string{}
	for _, name := range SortedFieldNames(fields) {
		if _, exists := oldFields[name]; exists || name == "_id" {
			continue
		}
		field := fields[name]
		spec, _ := field.(map[string]any)
		if spec == nil {
			spec = map[string]any{"type": field}
		}
		if spec["default"] != nil {
			switch declaredFieldType(field) {
			case "object", "array", "vector":
				return nil, fmt.Errorf("MIGRATION_UNSUPPORTED: 新列 %q（%s 列）不支持 DEFAULT", name, declaredFieldType(field))
			}
		}
		typ, err := ColumnSQL(backend, field)
		if err != nil {
			return nil, err
		}
		column, err := PhysicalName(backend, name)
		if err != nil {
			return nil, err
		}
		fragment := QuoteIdent(backend, column) + " " + typ
		if spec["default"] != nil {
			literal, err := SQLDefaultLiteral(spec["default"])
			if err != nil {
				return nil, err
			}
			fragment += " DEFAULT " + literal
		}
		out = append(out, "ALTER TABLE "+table+" ADD COLUMN "+fragment)
		if defn["archive"] != false && !archiveExisting[name] {
			out = append(out, "ALTER TABLE "+archiveTable+" ADD COLUMN "+fragment)
		}
	}
	return out, nil
}

// WidenColumnStatement returns MySQL MODIFY / PG ALTER TYPE SQL. SQLite refuses
// the operation rather than pretending an ALTER works.
func WidenColumnStatement(backend string, defn map[string]any, name string) (string, error) {
	if backend == "sqlite" {
		return "", fmt.Errorf("MIGRATION_UNSUPPORTED: SQLite 不支持类型变更（需重建表）")
	}
	table, err := QualifiedCollection(backend, defn)
	if err != nil {
		return "", err
	}
	fields, _ := defn["fields"].(map[string]any)
	typ, err := ColumnSQL(backend, fields[name])
	if err != nil {
		return "", err
	}
	column, err := PhysicalName(backend, name)
	if err != nil {
		return "", err
	}
	q := QuoteIdent(backend, column)
	if backend == "mysql" {
		return "ALTER TABLE " + table + " MODIFY COLUMN " + q + " " + typ, nil
	}
	return "ALTER TABLE " + table + " ALTER COLUMN " + q +
		" TYPE " + typ + " USING " + q + "::" + typ, nil
}

// ImplicitColumnStatements repairs __present/timestamps/owner columns on an
// existing table. existing contains physical column names.
func ImplicitColumnStatements(backend string, defn map[string]any, existing map[string]bool) ([]string, []string, error) {
	table, err := QualifiedCollection(backend, defn)
	if err != nil {
		return nil, nil, err
	}
	idx, _ := typeIndex(backend)
	present := [3]string{"VARCHAR(255)", "TEXT", "TEXT"}[idx]
	out := []string{}
	missing := []string{}
	add := func(logical, typ string) error {
		physical, err := PhysicalName(backend, logical)
		if err != nil {
			return err
		}
		if existing[physical] {
			return nil
		}
		missing = append(missing, physical)
		out = append(out, "ALTER TABLE "+table+" ADD COLUMN "+
			QuoteIdent(backend, physical)+" "+typ)
		return nil
	}
	if !existing["__present"] {
		if err := add("__present", present); err != nil {
			return nil, nil, err
		}
	}
	if defn["timestamps"] != false {
		for _, name := range []string{"createdAt", "updatedAt"} {
			if err := add(name, dialectTypes["number"][idx]); err != nil {
				return nil, nil, err
			}
		}
	}
	if owner, ok := ownerColumn(defn); ok {
		if err := add(owner, dialectTypes["string"][idx]); err != nil {
			return nil, nil, err
		}
	}
	return out, missing, nil
}

// SQLDefaultLiteral accepts only JSON scalar constants, matching Node.
func SQLDefaultLiteral(v any) (string, error) {
	switch value := v.(type) {
	case bool:
		if value {
			return "TRUE", nil
		}
		return "FALSE", nil
	case float64:
		return fmt.Sprint(value), nil
	case int:
		return fmt.Sprint(value), nil
	case int64:
		return fmt.Sprint(value), nil
	case string:
		return "'" + strings.ReplaceAll(value, "'", "''") + "'", nil
	default:
		return "", fmt.Errorf("迁移生成：default 仅支持 JSON 标量字面量，收到 %T", v)
	}
}

func archiveDefinition(defn map[string]any) map[string]any {
	archive := map[string]any{}
	for key, value := range defn {
		archive[key] = value
	}
	collection, _ := defn["collection"].(string)
	if collection == "" {
		collection, _ = defn["name"].(string)
	}
	archive["collection"] = collection + "_deleted"
	if name, ok := defn["name"].(string); ok {
		archive["name"] = name + "Deleted"
	}
	fields := map[string]any{}
	if original, ok := defn["fields"].(map[string]any); ok {
		for key, value := range original {
			fields[key] = value
		}
	}
	hasDeleted := false
	for key := range fields {
		if key == "deletedAt" || key == "deleted_at" {
			hasDeleted = true
		}
	}
	if !hasDeleted {
		fields[deletedAtKey] = map[string]any{"type": "number"}
	}
	archive["fields"] = fields
	archive["_isArchive"] = true
	return archive
}

// BuiltinFieldNames returns physical and logical implicit fields not explicitly
// declared, for stripping introspected old definitions before diff.
func BuiltinFieldNames(backend string, defn map[string]any) ([]string, error) {
	declared, _ := defn["fields"].(map[string]any)
	declaredPhys := map[string]bool{}
	for key := range declared {
		physical, err := PhysicalName(backend, key)
		if err != nil {
			return nil, err
		}
		declaredPhys[physical] = true
	}
	names := []string{"__present"}
	add := func(logical string) error {
		if _, explicit := declared[logical]; explicit {
			return nil
		}
		physical, err := PhysicalName(backend, logical)
		if err != nil {
			return err
		}
		if !declaredPhys[physical] {
			names = append(names, physical)
			if physical != logical {
				names = append(names, logical)
			}
		}
		return nil
	}
	if defn["timestamps"] != false {
		if err := add("createdAt"); err != nil {
			return nil, err
		}
		if err := add("updatedAt"); err != nil {
			return nil, err
		}
	}
	if owner, ok := ownerColumn(defn); ok {
		if err := add(owner); err != nil {
			return nil, err
		}
	}
	return uniqueStrings(names), nil
}

func uniqueStrings(values []string) []string {
	seen := map[string]bool{}
	out := []string{}
	for _, value := range values {
		if !seen[value] {
			seen[value] = true
			out = append(out, value)
		}
	}
	return out
}
