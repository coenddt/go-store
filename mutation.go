// mutation.go —— 智能持久化与显式 upsert（core 规划，宿主供给 ID/事务/占位符）。

package gostore

import (
	"context"
	"encoding/json"
	"fmt"
)

// Mutation inserts/upserts one document and its declared relation tree.
// Data may be []map[string]any; a single map returns a single document and an
// array returns an array. Empty arrays return an empty slice without planning.
func (s *Store) Mutation(ctx context.Context, schema string, data any, actx *Context) (any, error) {
	switch items := data.(type) {
	case []map[string]any:
		out := make([]map[string]any, 0, len(items))
		now := s.nowFor(schema)
		for _, item := range items {
			doc, err := s.mutationOne(ctx, schema, item, now, actx)
			if err != nil {
				return nil, err
			}
			out = append(out, doc)
		}
		return out, nil
	case map[string]any:
		return s.mutationOne(ctx, schema, items, s.nowFor(schema), actx)
	case []any:
		out := make([]map[string]any, 0, len(items))
		now := s.nowFor(schema)
		for _, raw := range items {
			item, ok := raw.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("mutation 数组项必须是对象，实际 %T", raw)
			}
			doc, err := s.mutationOne(ctx, schema, item, now, actx)
			if err != nil {
				return nil, err
			}
			out = append(out, doc)
		}
		return out, nil
	default:
		return nil, fmt.Errorf("mutation data 必须是对象或对象数组，实际 %T", data)
	}
}

type mutationPlan struct {
	Steps    []map[string]any `json:"steps"`
	Degraded []map[string]any `json:"degraded"`
}

func (s *Store) planMutation(schema string, data map[string]any, now int64, actx *Context) (*mutationPlan, error) {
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
	dataP, err := cArgFor(data)
	if err != nil {
		return nil, err
	}
	defer freeCArg(dataP)
	ids, err := s.mutationIDPool(schema, data)
	if err != nil {
		return nil, err
	}
	idsP, err := cArgFor(ids)
	if err != nil {
		return nil, err
	}
	defer freeCArg(idsP)
	ret := rcorePlanMutation(s.currentHandle(), schemaP, ctxP, dataP, now, idsP)
	var plan mutationPlan
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}
	return &plan, nil
}

// PlanMutationSources performs the pure mutation planning pass used by
// workflow-level atomicity prescan. It does not execute any command.
func (s *Store) PlanMutationSources(ctx context.Context, schema string, data map[string]any, actx *Context) ([]string, error) {
	plan, err := s.planMutation(schema, data, s.nowFor(schema), actx)
	if err != nil {
		return nil, err
	}
	steps := make([]atomicPlanStep, 0, len(plan.Steps))
	for i, step := range plan.Steps {
		raw, ok := step["command"]
		if !ok {
			return nil, fmt.Errorf("mutation step %d 缺少 command", i)
		}
		encoded, err := json.Marshal(raw)
		if err != nil {
			return nil, err
		}
		steps = append(steps, atomicPlanStep{Command: encoded})
	}
	return s.commandSourcesOf(ctx, atomicPlanShape{Steps: steps})
}

func (s *Store) mutationOne(ctx context.Context, schema string, data map[string]any, now int64, actx *Context) (map[string]any, error) {
	plan, err := s.planMutation(schema, data, now, actx)
	if err != nil {
		return nil, err
	}
	for _, event := range plan.Degraded {
		// Core plan degradation must never disappear silently. The optional hook
		// bridges to request-scoped sinks without adding a nested Go module to
		// every downstream consumer; default is visible stderr logging.
		event["type"] = "mutation_degraded"
		s.EmitFeedback(ctx, event)
		if s.MutationFeedback != nil {
			s.MutationFeedback(ctx, event)
		}
	}
	if len(plan.Steps) == 0 {
		return nil, fmt.Errorf("mutation 未产出 steps（禁止静默空成功）")
	}
	steps := make([]atomicPlanStep, 0, len(plan.Steps))
	for i, step := range plan.Steps {
		raw, ok := step["command"]
		if !ok {
			return nil, fmt.Errorf("mutation step %d 缺少 command", i)
		}
		encoded, err := json.Marshal(raw)
		if err != nil {
			return nil, err
		}
		steps = append(steps, atomicPlanStep{Command: encoded})
	}
	sources, err := s.commandSourcesOf(ctx, atomicPlanShape{Steps: steps})
	if err != nil {
		return nil, err
	}
	var root map[string]any
	err = s.runAtomicSources(ctx, sources, func(txCtx context.Context) error {
		resolvedIDs := make([]any, 0, len(plan.Steps))
		for i, step := range plan.Steps {
			raw, ok := step["command"]
			if !ok {
				return fmt.Errorf("mutation step %d 缺少 command", i)
			}
			command, err := resolveMutationStep(raw, resolvedIDs)
			if err != nil {
				return err
			}
			result, err := s.executeMutationCommand(txCtx, command)
			if err != nil {
				return err
			}
			resolvedIDs = append(resolvedIDs, result["_id"])
			if i == 0 {
				root = result
			}
		}
		if root == nil {
			return nil
		}
		root, err = s.ApplyWriteComputes(schema, root)
		return err
	})
	if err != nil {
		return nil, err
	}
	return root, nil
}

// executeMutationCommand mirrors executors.shapeResult for insertOne: core's
// insert command contains the complete planned document, while SQL RETURNING
// may be absent. Upsert/findOneAndUpdate must use the restored RETURNING row.
func (s *Store) executeMutationCommand(ctx context.Context, raw json.RawMessage) (map[string]any, error) {
	var command map[string]any
	if err := json.Unmarshal(raw, &command); err != nil {
		return nil, err
	}
	outcome, err := s.executeWriteWithPre(ctx, raw)
	if err != nil {
		return nil, err
	}
	if kind, _ := command["kind"].(string); kind == "insertOne" {
		doc, _ := command["doc"].(map[string]any)
		if doc == nil {
			doc = map[string]any{}
		}
		if len(outcome.Docs) > 0 {
			for key, value := range outcome.Docs[0] {
				doc[key] = value
			}
		}
		return doc, nil
	}
	return firstDoc(outcome.Docs), nil
}

func resolveMutationStep(raw any, ids []any) (json.RawMessage, error) {
	return json.Marshal(substituteStepIDs(raw, ids))
}

func substituteStepIDs(value any, ids []any) any {
	switch v := value.(type) {
	case string:
		for i, id := range ids {
			if v == fmt.Sprintf("{{step.%d._id}}", i) {
				return id
			}
		}
		return v
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = substituteStepIDs(v[i], ids)
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for key, item := range v {
			out[key] = substituteStepIDs(item, ids)
		}
		return out
	default:
		return value
	}
}
