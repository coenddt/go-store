package gostore

import (
	"context"
	"encoding/json"
	"fmt"
	"unsafe"
)

// InsertMany inserts through core's batch plan. Empty input returns [] without
// FFI. Autoincrement schemas must supply explicit IDs, matching Node's guard.
func (s *Store) InsertMany(ctx context.Context, schema string, docs []map[string]any, actx *Context) ([]map[string]any, error) {
	if len(docs) == 0 {
		return []map[string]any{}, nil
	}
	defn, err := s.SchemaDefinition(schema)
	if err != nil {
		return nil, err
	}
	fields, _ := defn["fields"].(map[string]any)
	idField, _ := fields["_id"].(map[string]any)
	if idField["strategy"] == "autoincrement" {
		for _, doc := range docs {
			if doc["_id"] == nil || doc["_id"] == "" {
				return nil, fmt.Errorf("AUTOINCREMENT_NOT_SUPPORTED: insertMany 不支持未显式提供 _id 的 autoincrement 文档；请逐条 Insert")
			}
		}
	}
	schemaP, err := rawCFor(schema)
	if err != nil {
		return nil, err
	}
	defer freeCArg(schemaP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	docsP, err := cArgFor(docs)
	if err != nil {
		return nil, err
	}
	defer freeCArg(docsP)
	ids := make([]string, len(docs))
	prefix := s.idPrefix(schema)
	for i := range ids {
		ids[i] = s.rng.generateID(prefix)
	}
	idsP, err := cArgFor(ids)
	if err != nil {
		return nil, err
	}
	defer freeCArg(idsP)
	var plan struct {
		Command json.RawMessage  `json:"command"`
		Returns []map[string]any `json:"returns"`
	}
	if err := callFFIInto(rcorePlanInsertMany(s.currentHandle(), schemaP, ctxP, docsP, s.nowFor(schema), idsP), &plan); err != nil {
		return nil, err
	}
	if len(plan.Command) > 0 && string(plan.Command) != "null" {
		if _, err := s.executeWriteCommand(ctx, plan.Command); err != nil {
			return nil, err
		}
	}
	return plan.Returns, nil
}

// UpdateMany updates all documents matching a non-blank condition. Relation
// preCommand is executed and its IDs substituted before the main update.
func (s *Store) UpdateMany(ctx context.Context, schema string, condition, data map[string]any, actx *Context) (map[string]any, error) {
	schemaP, err := rawCFor(schema)
	if err != nil {
		return nil, err
	}
	defer freeCArg(schemaP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	condP, err := cArgFor(orEmpty(condition))
	if err != nil {
		return nil, err
	}
	defer freeCArg(condP)
	dataP, err := cArgFor(data)
	if err != nil {
		return nil, err
	}
	defer freeCArg(dataP)
	var plan struct {
		Command json.RawMessage `json:"command"`
	}
	if err := callFFIInto(rcorePlanUpdateMany(s.currentHandle(), schemaP, ctxP, condP, dataP, s.nowFor(schema)), &plan); err != nil {
		return nil, err
	}
	outcome, err := s.executeWriteWithPre(ctx, plan.Command)
	if err != nil {
		return nil, err
	}
	return map[string]any{"modifiedCount": outcome.Changes}, nil
}

// Count returns readable rows matching filter through core's count planner.
func (s *Store) Count(ctx context.Context, schema string, filter map[string]any, actx *Context) (int64, error) {
	command, err := s.planSimpleRead(rcorePlanCount, schema, filter, actx)
	if err != nil {
		return 0, err
	}
	outcome, err := s.executeRawCommand(ctx, mustJSON(command))
	if err != nil {
		return 0, err
	}
	return countFromRows(outcome.Docs)
}

// Exists reports whether at least one readable row matches condition.
func (s *Store) Exists(ctx context.Context, schema string, condition map[string]any, actx *Context) (bool, error) {
	command, err := s.planSimpleRead(rcorePlanExists, schema, condition, actx)
	if err != nil {
		return false, err
	}
	rows, err := s.executeLogicalAggregate(ctx, command)
	if err != nil {
		return false, err
	}
	return len(rows) > 0, nil
}

func (s *Store) planSimpleRead(fn func(uint64, unsafe.Pointer, unsafe.Pointer, unsafe.Pointer) unsafe.Pointer, schema string, condition map[string]any, actx *Context) (map[string]any, error) {
	schemaP, err := rawCFor(schema)
	if err != nil {
		return nil, err
	}
	defer freeCArg(schemaP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	condP, err := cArgFor(orEmpty(condition))
	if err != nil {
		return nil, err
	}
	defer freeCArg(condP)
	var plan struct {
		Command map[string]any `json:"command"`
	}
	if err := callFFIInto(fn(s.currentHandle(), schemaP, ctxP, condP), &plan); err != nil {
		return nil, err
	}
	if plan.Command == nil {
		return nil, fmt.Errorf("简单读计划缺少 command")
	}
	return plan.Command, nil
}

func mustJSON(value any) json.RawMessage {
	raw, _ := json.Marshal(value)
	return raw
}

func countFromRows(rows []map[string]any) (int64, error) {
	if len(rows) == 0 {
		return 0, nil
	}
	for _, key := range []string{"count", "n", "_count", "COUNT(*)", "count(*)"} {
		if value, ok := rows[0][key]; ok {
			switch number := value.(type) {
			case int:
				return int64(number), nil
			case int64:
				return number, nil
			case float64:
				return int64(number), nil
			case string:
				var parsed int64
				if _, err := fmt.Sscan(number, &parsed); err == nil {
					return parsed, nil
				}
			}
		}
	}
	return 0, fmt.Errorf("COUNT_RESULT_INVALID: %+v", rows[0])
}
