package gostore

import (
	"fmt"
	"sort"
	"strings"
)

// QuoteIdent quotes one physical identifier for the selected SQL dialect.
func QuoteIdent(backend, ident string) string {
	if backend == "mysql" {
		return "`" + strings.ReplaceAll(ident, "`", "``") + "`"
	}
	return `"` + strings.ReplaceAll(ident, `"`, `""`) + `"`
}

// PhysicalName translates a logical field/table name through core's single
// naming implementation. Callers must pass the target backend.
func PhysicalName(backend, logical string) (string, error) {
	if logical == "" || logical == "_id" || strings.HasPrefix(logical, "__") || strings.HasPrefix(logical, "^__") {
		return logical, nil
	}
	if err := load(); err != nil {
		return "", err
	}
	lp, err := rawCFor(logical)
	if err != nil {
		return "", err
	}
	defer freeCArg(lp)
	bp, err := rawCFor(backend)
	if err != nil {
		return "", err
	}
	defer freeCArg(bp)
	var out string
	if err := callFFIInto(rcoreTranslateName(lp, bp), &out); err != nil {
		return "", err
	}
	return out, nil
}

var dialectTypes = map[string][3]string{
	"string":   {"VARCHAR(255)", "TEXT", "TEXT"},
	"text":     {"MEDIUMTEXT", "TEXT", "TEXT"},
	"int":      {"INT", "INTEGER", "INTEGER"},
	"long":     {"BIGINT", "BIGINT", "INTEGER"},
	"number":   {"BIGINT", "BIGINT", "INTEGER"},
	"float":    {"DOUBLE", "DOUBLE PRECISION", "REAL"},
	"double":   {"DOUBLE", "DOUBLE PRECISION", "REAL"},
	"bool":     {"TINYINT(1)", "BOOLEAN", "INTEGER"},
	"boolean":  {"TINYINT(1)", "BOOLEAN", "INTEGER"},
	"datetime": {"BIGINT", "BIGINT", "INTEGER"},
	"date":     {"BIGINT", "BIGINT", "INTEGER"},
	"object":   {"JSON", "jsonb", "TEXT"},
	"array":    {"JSON", "jsonb", "TEXT"},
}

func typeIndex(backend string) (int, error) {
	switch backend {
	case "mysql":
		return 0, nil
	case "postgres":
		return 1, nil
	case "sqlite":
		return 2, nil
	default:
		return 0, fmt.Errorf("DDL 后端仅支持 mysql/postgres/sqlite，收到 %q", backend)
	}
}

// ColumnSQL returns the declared column type, including vector dim validation.
func ColumnSQL(backend string, field any) (string, error) {
	idx, err := typeIndex(backend)
	if err != nil {
		return "", err
	}
	typ := declaredFieldType(field)
	if typ == "vector" {
		spec, _ := field.(map[string]any)
		dim := int(numberValue(spec["dim"]))
		if dim <= 0 {
			return "", fmt.Errorf("DDL 生成：vector 字段必须声明正整数 dim")
		}
		if backend == "postgres" {
			return fmt.Sprintf("vector(%d)", dim), nil
		}
		if backend == "mysql" {
			return "JSON", nil
		}
		return "TEXT", nil
	}
	types, ok := dialectTypes[typ]
	if !ok {
		return "", fmt.Errorf("DDL 生成：字段类型 %q 未知", typ)
	}
	return types[idx], nil
}

func declaredFieldType(field any) string {
	switch value := field.(type) {
	case string:
		return value
	case map[string]any:
		typ, _ := value["type"].(string)
		return typ
	default:
		return ""
	}
}

func numberValue(v any) float64 {
	switch n := v.(type) {
	case int:
		return float64(n)
	case int64:
		return float64(n)
	case float64:
		return n
	default:
		return 0
	}
}

// PhysicalCollection returns the translated table name for a definition.
func PhysicalCollection(backend string, defn map[string]any) (string, error) {
	name, _ := defn["collection"].(string)
	if name == "" {
		name, _ = defn["name"].(string)
	}
	return PhysicalName(backend, name)
}

// QualifiedTable applies the core dialect rule: PostgreSQL uses schema;
// MySQL and SQLite use database. Empty namespace keeps the original SQL shape.
func QualifiedTable(backend, database, schema, table string) string {
	namespace := database
	if backend == "postgres" {
		namespace = schema
	}
	if namespace == "" {
		return QuoteIdent(backend, table)
	}
	return QuoteIdent(backend, namespace) + "." + QuoteIdent(backend, table)
}

// QualifiedCollection returns a quoted, possibly namespace-qualified table.
func QualifiedCollection(backend string, defn map[string]any) (string, error) {
	table, err := PhysicalCollection(backend, defn)
	if err != nil {
		return "", err
	}
	database, _ := defn["database"].(string)
	schema, _ := defn["schema"].(string)
	return QualifiedTable(backend, database, schema, table), nil
}

// SortedFieldNames makes DDL deterministic and matches Node's Object.entries
// order only at the semantic level (Go chooses sorted output consistently).
func SortedFieldNames(fields map[string]any) []string {
	names := make([]string, 0, len(fields))
	for name := range fields {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}
