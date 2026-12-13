package gostore

import (
	"context"
	"encoding/json"
	"fmt"
)

// Upsert executes core's explicit condition upsert. options supports returnNew;
// nil options keeps Node's default of returning the new document.
func (s *Store) Upsert(ctx context.Context, schema string, condition, data map[string]any, options map[string]any, actx *Context) (map[string]any, error) {
	if condition == nil {
		condition = map[string]any{}
	}
	if options == nil {
		options = map[string]any{}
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
	condP, err := cArgFor(condition)
	if err != nil {
		return nil, err
	}
	defer freeCArg(condP)
	dataP, err := cArgFor(data)
	if err != nil {
		return nil, err
	}
	defer freeCArg(dataP)
	optsP, err := cArgFor(options)
	if err != nil {
		return nil, err
	}
	defer freeCArg(optsP)
	newID := ""
	if prefix := s.idPrefix(schema); prefix != "" {
		newID = s.rng.generateID(prefix)
	}
	idP, err := rawCFor(newID)
	if err != nil {
		return nil, err
	}
	defer freeCArg(idP)
	ret := rcorePlanUpsert(s.currentHandle(), schemaP, ctxP, condP, dataP, optsP, s.nowFor(schema), idP)
	var plan struct {
		Command map[string]any `json:"command"`
	}
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}
	command, err := marshalCommand(plan.Command)
	if err != nil {
		return nil, err
	}
	outcome, err := s.executeRawCommand(ctx, command)
	if err != nil {
		return nil, err
	}
	result := firstDoc(outcome.Docs)
	if result == nil {
		return nil, nil
	}
	result, err = s.ApplyWriteComputes(schema, result)
	if err != nil {
		return nil, err
	}
	return result, nil
}

func marshalCommand(command map[string]any) (json.RawMessage, error) {
	if len(command) == 0 {
		return nil, fmt.Errorf("plan 缺少 command")
	}
	return json.Marshal(command)
}
