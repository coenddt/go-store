package gostore

import (
	"fmt"
	"log"
	"strings"
)

const pgVectorIndexMaxDim = 2000

var vectorMetricOps = map[string]string{
	"cosine": "vector_cosine_ops",
	"l2":     "vector_l2_ops",
	"ip":     "vector_ip_ops",
}

type ddlFeedbackFunc func(DDLEvent)

func defaultDDLFeedback(event DDLEvent) {
	log.Printf("ddl feedback code=%s type=%s schema=%s message=%s", event.Code, event.Type, event.Schema, event.Message)
}

// indexStatementsWithEvents mirrors nodejs-store/src/ddl/table.js indexStmts.
func indexStatementsWithEvents(backend string, defn map[string]any, indexes []map[string]any, feedback ddlFeedbackFunc) ([]string, error) {
	if _, err := typeIndex(backend); err != nil {
		return nil, err
	}
	physicalTable, err := PhysicalCollection(backend, defn)
	if err != nil {
		return nil, err
	}
	table, err := QualifiedCollection(backend, defn)
	if err != nil {
		return nil, err
	}
	indexPrefix := ""
	indexTarget := table
	if backend == "sqlite" {
		indexTarget = QuoteIdent(backend, physicalTable)
		if database, _ := defn["database"].(string); database != "" {
			indexPrefix = QuoteIdent(backend, database) + "."
		}
	}
	out := []string{}
	for _, index := range indexes {
		keys, _ := index["keys"].(map[string]any)
		if len(keys) == 0 {
			continue
		}
		vectorField := ""
		for field, direction := range keys {
			if direction == "vector" {
				vectorField = field
				break
			}
		}
		if vectorField != "" {
			if len(keys) != 1 {
				return nil, fmt.Errorf("DDL 生成：向量索引必须是单字段（keys 仅一个 \"字段\": \"vector\"）")
			}
			statements, err := vectorIndexStatements(backend, defn, physicalTable, indexTarget, vectorField, index, feedback)
			if err != nil {
				return nil, err
			}
			out = append(out, statements...)
			continue
		}
		statement, err := plainIndexStatement(backend, physicalTable, indexTarget, indexPrefix, index, keys)
		if err != nil {
			return nil, err
		}
		out = append(out, statement)
	}
	return out, nil
}

// PlainIndexSignature returns generated name and ordered physical columns.
func PlainIndexSignature(backend, table string, index map[string]any) (name string, columns, directions []string, unique bool, err error) {
	keys, _ := index["keys"].(map[string]any)
	order := indexKeyOrder(index, keys)
	physical := make([]string, 0, len(order))
	for _, logical := range order {
		phys, translateErr := PhysicalName(backend, logical)
		if translateErr != nil {
			return "", nil, nil, false, translateErr
		}
		physical = append(physical, phys)
		direction := "1"
		if number, ok := indexInt64(keys[logical]); ok && number == -1 {
			direction = "-1"
		}
		directions = append(directions, direction)
	}
	unique = plainIndexUnique(index)
	name = "idx_" + table + "_" + strings.Join(physical, "_")
	return name, physical, directions, unique, nil
}

func plainIndexUnique(index map[string]any) bool {
	unique := false
	if value, ok := index["unique"].(bool); ok {
		unique = value
	}
	if options, ok := index["options"].(map[string]any); ok {
		if value, ok := options["unique"].(bool); ok {
			unique = value
		}
	}
	return unique
}

func plainIndexStatement(backend, table, qualifiedTable, indexPrefix string, index map[string]any, keys map[string]any) (string, error) {
	name, _, _, _, err := PlainIndexSignature(backend, table, index)
	if err != nil {
		return "", err
	}
	order := indexKeyOrder(index, keys)
	columns := make([]string, 0, len(order))
	for _, logical := range order {
		phys, err := PhysicalName(backend, logical)
		if err != nil {
			return "", err
		}
		direction := "ASC"
		if number, ok := indexInt64(keys[logical]); ok && number == -1 {
			direction = "DESC"
		}
		columns = append(columns, QuoteIdent(backend, phys)+" "+direction)
	}
	unique := plainIndexUnique(index)
	uniqueSQL := ""
	if unique {
		uniqueSQL = "UNIQUE "
	}
	return "CREATE " + uniqueSQL + "INDEX " + indexPrefix + QuoteIdent(backend, name) +
		" ON " + qualifiedTable + " (" + strings.Join(columns, ", ") + ")", nil
}

func vectorIndexStatements(backend string, defn map[string]any, table, qualifiedTable, field string, index map[string]any, feedback ddlFeedbackFunc) ([]string, error) {
	name, _ := defn["name"].(string)
	if backend != "postgres" {
		feedback(DDLEvent{
			Type: "ddl_vector_index_unsupported", Code: "vectorIndexUnsupported", Layer: "host",
			Backend: backend, Schema: name,
			Message: fmt.Sprintf("表 %s 的向量索引（字段 %s）在 %s 无原生实现，已跳过", table, field, backend),
			Hint:    "该后端按应用层精确检索执行；检索结果将标记 degraded=true",
		})
		return nil, nil
	}
	fields, _ := defn["fields"].(map[string]any)
	rawField := fields[field]
	spec, _ := rawField.(map[string]any)
	dim := int64(0)
	if spec != nil {
		dim, _ = indexInt64(spec["dim"])
	}
	if dim <= 0 {
		return nil, fmt.Errorf("DDL 生成：向量索引字段 %s 缺少正整数 dim", field)
	}
	options, _ := index["options"].(map[string]any)
	method := "hnsw"
	if value, ok := options["method"].(string); ok && value != "" {
		method = value
	}
	if method != "hnsw" && method != "ivfflat" && method != "flat" {
		return nil, fmt.Errorf("DDL 生成：向量索引 method 仅支持 hnsw/ivfflat/flat，实际 %q", method)
	}
	if method == "flat" {
		feedback(DDLEvent{
			Type: "ddl_vector_index_flat", Code: "vectorIndexFlatNoIndex", Layer: "host",
			Backend: backend, Schema: name,
			Message: fmt.Sprintf("表 %s 的向量索引（字段 %s）声明 method=flat，未创建近似索引", table, field),
			Hint:    "flat 表示精确扫描；查询仍可用，native=false",
		})
		return nil, nil
	}
	if dim > pgVectorIndexMaxDim {
		return nil, fmt.Errorf("DDL 生成：向量索引字段 %s 的 dim=%d 超过 pgvector 索引上限 %d（改用 method='flat' 走精确扫描）", field, dim, pgVectorIndexMaxDim)
	}
	metric := "cosine"
	if value, ok := options["metric"].(string); ok && value != "" {
		metric = value
	} else if spec != nil {
		if value, ok := spec["metric"].(string); ok && value != "" {
			metric = value
		}
	}
	opclass, ok := vectorMetricOps[metric]
	if !ok {
		return nil, fmt.Errorf("DDL 生成：向量索引 metric 仅支持 cosine/l2/ip，实际 %q", metric)
	}
	col, err := PhysicalName(backend, field)
	if err != nil {
		return nil, err
	}
	indexName := "idx_" + table + "_" + col + "_vec"
	with := ""
	if method == "hnsw" {
		with = fmt.Sprintf(" WITH (m = %d, ef_construction = %d)", intOption(options, "m", 16), intOption(options, "efConstruction", 64))
	} else {
		with = fmt.Sprintf(" WITH (lists = %d)", intOption(options, "lists", 100))
	}
	statement := "CREATE INDEX " + QuoteIdent(backend, indexName) + " ON " + qualifiedTable +
		" USING " + method + " (" + QuoteIdent(backend, col) + " " + opclass + ")" + with
	return []string{statement}, nil
}

func intOption(options map[string]any, key string, fallback int64) int64 {
	if value, ok := indexInt64(options[key]); ok && value != 0 {
		return value
	}
	return fallback
}
