package gostore

import (
	"context"
	"encoding/json"
	"fmt"
	"unsafe"
)

// ClaimOptions controls atomic claim. Zero Limit defaults to 1 like Node;
// negative limits are rejected by core rather than silently changed.
type ClaimOptions struct {
	Limit int64
	Sort  any
}

// Claim atomically marks up to Limit rows and returns their post-update documents.
func (s *Store) Claim(ctx context.Context, schema string, filter, update map[string]any, opts ClaimOptions, actx *Context) ([]map[string]any, error) {
	if opts.Limit == 0 {
		opts.Limit = 1
	}
	plan, err := s.atomicPlan(ctx, schema, filter, update, opts.Sort, opts.Limit, true, actx)
	if err != nil {
		return nil, err
	}
	if len(plan.Commands) == 0 {
		return nil, fmt.Errorf("claim 计划缺少命令")
	}
	source, err := s.ensureSingleAtomicSource(ctx, plan.Commands)
	if err != nil {
		return nil, err
	}
	var docs []map[string]any
	err = s.runAtomicSources(ctx, []string{source}, func(txCtx context.Context) error {
		if len(plan.Commands) != 2 {
			return fmt.Errorf("claim 计划应有 2 条命令，实际 %d", len(plan.Commands))
		}
		first, err := s.executeAtomicCommand(txCtx, plan.Commands[0])
		if err != nil {
			return err
		}
		// SQLite UPDATE ... RETURNING already contains full restored docs.
		if first.Docs != nil && len(first.Docs) > 0 {
			docs = first.Docs
			return nil
		}
		ids := claimedIDs(first.Docs)
		if len(ids) == 0 {
			docs = []map[string]any{}
			return nil
		}
		second := substituteClaimedIDs(plan.Commands[1], ids)
		outcome, err := s.executeWriteWithPre(txCtx, second)
		if err != nil {
			return err
		}
		docs = outcome.Docs
		return nil
	})
	return docs, err
}

// CompareAndSet returns matched WHERE hits and modified rows. Node defines
// modified=matched for this primitive's single UPDATE contract.
func (s *Store) CompareAndSet(ctx context.Context, schema string, filter, update map[string]any, actx *Context) (map[string]any, error) {
	plan, err := s.atomicPlan(ctx, schema, filter, update, nil, 0, false, actx)
	if err != nil {
		return nil, err
	}
	source, err := s.ensureSingleAtomicSource(ctx, plan.Commands)
	if err != nil {
		return nil, err
	}
	var matched int64
	err = s.runAtomicSources(ctx, []string{source}, func(txCtx context.Context) error {
		first, err := s.executeAtomicCommand(txCtx, plan.Commands[0])
		if err != nil {
			return err
		}
		matched = first.Changes
		if first.HasMatched {
			matched = first.Matched
		}
		if len(first.Docs) > 0 {
			matched = int64(len(first.Docs))
		}
		if len(plan.Commands) != 1 {
			return fmt.Errorf("compareAndSet 计划应有 1 条命令，实际 %d", len(plan.Commands))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return map[string]any{"matched": matched, "modified": matched}, nil
}

// RenewLease is compareAndSet with caller-owned filter and lease fields.
func (s *Store) RenewLease(ctx context.Context, schema string, filter, leaseFields map[string]any, actx *Context) (map[string]any, error) {
	return s.CompareAndSet(ctx, schema, filter, leaseFields, actx)
}

type atomicPlan struct {
	Mode     string            `json:"mode"`
	Schema   string            `json:"schema"`
	Commands []json.RawMessage `json:"commands"`
}

func (s *Store) atomicPlan(ctx context.Context, schema string, filter, update map[string]any, sort any, limit int64, claim bool, actx *Context) (*atomicPlan, error) {
	if filter == nil {
		filter = map[string]any{}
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
	filterP, err := cArgFor(filter)
	if err != nil {
		return nil, err
	}
	defer freeCArg(filterP)
	updateP, err := cArgFor(update)
	if err != nil {
		return nil, err
	}
	defer freeCArg(updateP)
	var ret unsafe.Pointer
	if claim {
		sortP, err := cArgFor(sort)
		if err != nil {
			return nil, err
		}
		defer freeCArg(sortP)
		ret = rcorePlanClaim(s.currentHandle(), schemaP, ctxP, filterP, updateP, sortP, limit, s.nowFor(schema))
	} else {
		ret = rcorePlanCompareAndSet(s.currentHandle(), schemaP, ctxP, filterP, updateP, s.nowFor(schema))
	}
	var plan atomicPlan
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}
	if plan.Mode != "atomic_commands" || len(plan.Commands) == 0 {
		return nil, fmt.Errorf("并发原语计划非法 mode=%q commands=%d", plan.Mode, len(plan.Commands))
	}
	if _, present := routeFrom(ctx); present {
		for i, raw := range plan.Commands {
			routed, err := s.applyRouteOverride(ctx, raw)
			if err != nil {
				return nil, err
			}
			plan.Commands[i] = routed
		}
	}
	return &plan, nil
}

func (s *Store) executeAtomicCommand(ctx context.Context, raw json.RawMessage) (*execOutcome, error) {
	return s.execAtomicCommand(ctx, raw)
}

func claimedIDs(docs []map[string]any) []any {
	ids := []any{}
	for _, doc := range docs {
		if id, ok := doc["_id"]; ok {
			ids = append(ids, id)
		}
	}
	return ids
}

func substituteClaimedIDs(raw json.RawMessage, ids []any) json.RawMessage {
	var value any
	if err := json.Unmarshal(raw, &value); err != nil {
		return raw
	}
	return jsonRaw(substituteStepToken(value, "___claimed_ids___", ids))
}

func substituteStepToken(value any, token string, replacement any) any {
	switch v := value.(type) {
	case string:
		if v == token {
			return replacement
		}
		return v
	case []any:
		for i := range v {
			v[i] = substituteStepToken(v[i], token, replacement)
		}
		return v
	case map[string]any:
		for key, item := range v {
			v[key] = substituteStepToken(item, token, replacement)
		}
		return v
	default:
		return value
	}
}

func jsonRaw(v any) json.RawMessage {
	raw, _ := json.Marshal(v)
	return raw
}
