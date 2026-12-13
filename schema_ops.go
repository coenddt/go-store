package gostore

import (
	"context"
	"fmt"
	"sort"
	"strings"
)

// Get returns the host-side schema mirror. Replica link definitions exist in
// core (Has=true) but, like Node's registerBatch, are not mirrored here.
func (s *Store) Get(name string) (map[string]any, error) {
	s.mu.RLock()
	defn := s.definitions[name]
	s.mu.RUnlock()
	if defn == nil {
		return nil, fmt.Errorf("Schema 未注册: %s", name)
	}
	return defn, nil
}

// Has asks core, including derived archive definitions and replica links.
func (s *Store) Has(name string) (bool, error) {
	names, err := s.ListSchemas()
	if err != nil {
		return false, err
	}
	for _, candidate := range names {
		if candidate == name {
			return true, nil
		}
	}
	return false, nil
}

// GenerateDDL emits one CREATE TABLE plus indexes for every selected core
// schema. Names default to ListSchemas(), which already includes archive and
// excludes nothing. Duplicate physical tables are reported and skipped.
func (s *Store) GenerateDDL(backend string, names []string) (string, error) {
	if _, err := typeIndex(backend); err != nil {
		return "", err
	}
	targets := names
	if len(targets) == 0 {
		var err error
		targets, err = s.ListSchemas()
		if err != nil {
			return "", err
		}
	}
	blocks := []string{}
	seen := map[string]bool{}
	duplicates := map[string]bool{}
	for _, name := range targets {
		defn, err := s.Get(name)
		if err != nil {
			return "", err
		}
		table, _ := defn["collection"].(string)
		if table == "" {
			table = name
		}
		if seen[table] {
			duplicates[table] = true
			continue
		}
		seen[table] = true
		stmt, err := createOneTable(backend, defn, false)
		if err != nil {
			return "", err
		}
		blocks = append(blocks, stmt+";")
		indexes := definitionIndexes(defn)
		indexSQL, err := indexStatementsWithEvents(backend, defn, indexes, s.emitDDL)
		if err != nil {
			return "", err
		}
		blocks = append(blocks, indexSQL...)
	}
	if len(duplicates) > 0 {
		names := make([]string, 0, len(duplicates))
		for table := range duplicates {
			names = append(names, table)
		}
		sort.Strings(names)
		s.emitDDL(DDLEvent{
			Type: "ddl_duplicate_table", Code: "ddlDuplicateTable", Layer: "host", Backend: backend,
			Message: fmt.Sprintf("DDL 生成：表 %v 重复注册，已去重", names),
			Hint:    "schema 注册表出现重复名（见 schemaDuplicateName 告警）；修复注册侧根因",
		})
	}
	return strings.Join(blocks, "\n\n"), nil
}

// DDLEvent reports auxiliary DDL decisions such as vector-index skips.
type DDLEvent struct {
	Type    string `json:"type"`
	Code    string `json:"code"`
	Layer   string `json:"layer"`
	Backend string `json:"backend,omitempty"`
	Schema  string `json:"schema,omitempty"`
	Message string `json:"message"`
	Hint    string `json:"hint"`
}

func (s *Store) emitDDL(event DDLEvent) {
	s.emitStructured(context.Background(), event)
	if s.DDLFeedback != nil {
		s.DDLFeedback(event)
	}
}
