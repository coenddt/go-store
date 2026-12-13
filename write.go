// write.go —— 写路径编排（Insert / Update 探针重入 / Remove 归档删除）
// 与探针命令执行（probeArg / runProbe）。

package gostore

import (
	"context"
	"encoding/json"
	"fmt"
	"unsafe"
)

// Insert 插入一条，返回 core 产出的 returns 文档（autoincrement 主键回读后补入）。
func (s *Store) Insert(ctx context.Context, schema string, data map[string]any, actx *Context) (map[string]any, error) {
	now := s.nowFor(schema)
	newID := s.rng.generateID(s.idPrefix(schema))
	schemaP, err := rawCFor(schema) // 裸字符串通道（Rust cstr 裸读）
	if err != nil {
		return nil, err
	}
	defer freeCArg(schemaP)
	dataP, err := cArgFor(data)
	if err != nil {
		return nil, err
	}
	defer freeCArg(dataP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	idP, err := rawCFor(newID) // 裸字符串通道
	if err != nil {
		return nil, err
	}
	defer freeCArg(idP)

	ret := rcorePlanInsert(s.currentHandle(), schemaP, ctxP, dataP, now, idP)
	var plan struct {
		Command  json.RawMessage  `json:"command"`
		Returns  map[string]any   `json:"returns"`
		Triggers []map[string]any `json:"triggers"`
	}
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}

	if len(plan.Triggers) > 0 {
		var result map[string]any
		sources, sourceErr := s.commandSourcesOf(ctx, atomicPlanShape{Command: plan.Command, Triggers: plan.Triggers})
		if sourceErr != nil {
			return nil, sourceErr
		}
		err = s.runAtomicSources(ctx, sources, func(txCtx context.Context) error {
			outcome, err := s.executeWriteCommand(txCtx, plan.Command)
			if err != nil {
				return err
			}
			result = firstDoc(outcome.Docs)
			if result == nil {
				result = map[string]any{}
			}
			for key, value := range plan.Returns {
				if _, exists := result[key]; !exists {
					result[key] = value
				}
			}
			if len(outcome.Docs) == 1 {
				if newPK, ok := outcome.Docs[0]["_id"]; ok {
					plan.Returns["_id"] = newPK
					result["_id"] = newPK
				}
			}
			return s.runWriteTriggers(txCtx, plan.Triggers, TriggerScope{Root: result, NowMS: now, Actx: actx})
		})
		return plan.Returns, err
	}
	outcome, err := s.executeWriteCommand(ctx, plan.Command)
	if err != nil {
		return nil, err
	}
	if len(outcome.Docs) == 1 {
		if newPK, ok := outcome.Docs[0]["_id"]; ok {
			plan.Returns["_id"] = newPK
		}
	}
	return plan.Returns, nil
}

// Update 更新（探针重入编排；条件命中返回更新后文档，未命中返回 nil）。
func (s *Store) Update(ctx context.Context, schema string, condition, data map[string]any, actx *Context) (map[string]any, error) {
	now := s.nowFor(schema)
	schemaP, err := rawCFor(schema) // 裸字符串通道
	if err != nil {
		return nil, err
	}
	defer freeCArg(schemaP)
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
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)
	notProbedP, err := cArgFor("not_probed")
	if err != nil {
		return nil, err
	}
	defer freeCArg(notProbedP)

	// ① 第一次规划（NotProbed）
	ret := rcorePlanUpdate(s.currentHandle(), schemaP, ctxP, condP, dataP, now, notProbedP)
	var first struct {
		Command    json.RawMessage  `json:"command"`
		NeedsProbe json.RawMessage  `json:"needsProbe"`
		Triggers   []map[string]any `json:"triggers"`
	}
	if err := callFFIInto(ret, &first); err != nil {
		return nil, err
	}

	var updated map[string]any
	// Probe, relation pre-query, main update, triggers and write computes share
	// one atomic scope. Trigger root is the stored document before computes;
	// computes run last and only shape the returned value (Node write.js).
	sources, err := s.commandSourcesOf(ctx, atomicPlanShape{
		NeedsProbe: first.NeedsProbe, Command: first.Command, Triggers: first.Triggers,
	})
	if err != nil {
		return nil, err
	}
	run := func(txCtx context.Context) error {
		command := first.Command
		triggers := first.Triggers
		var before map[string]any
		if len(first.NeedsProbe) > 0 && string(first.NeedsProbe) != "null" {
			found, err := s.runProbe(txCtx, first.NeedsProbe)
			if err != nil {
				return err
			}
			before = found
			probeP, err := cArgFor(probeArg(found))
			if err != nil {
				return err
			}
			defer freeCArg(probeP)
			ret2 := rcorePlanUpdate(s.currentHandle(), schemaP, ctxP, condP, dataP, now, probeP)
			var second struct {
				Command  json.RawMessage  `json:"command"`
				Triggers []map[string]any `json:"triggers"`
			}
			if err := callFFIInto(ret2, &second); err != nil {
				return err
			}
			command = second.Command
			triggers = second.Triggers
			if err := s.declareTriggerSources(ctx, sources, triggers); err != nil {
				return err
			}
		}
		if len(command) == 0 || string(command) == "null" {
			return fmt.Errorf("plan_update 未产出命令")
		}
		outcome, err := s.executeWriteWithPre(txCtx, command)
		if err != nil {
			return err
		}
		if len(outcome.Docs) == 0 {
			return nil
		}
		stored := outcome.Docs[0]
		if len(triggers) > 0 {
			if err := s.runWriteTriggers(txCtx, triggers, TriggerScope{Root: stored, Before: before, NowMS: now, Actx: actx}); err != nil {
				return err
			}
		}
		updated, err = s.ApplyWriteComputes(schema, stored)
		return err
	}
	if err := s.runAtomicSources(ctx, sources, run); err != nil || updated == nil {
		return nil, err
	}
	return updated, nil
}

func (s *Store) executeWriteWithPre(ctx context.Context, raw json.RawMessage) (*execOutcome, error) {
	var command map[string]any
	if err := json.Unmarshal(raw, &command); err != nil {
		return nil, err
	}
	pre, ok := command["preCommand"].(map[string]any)
	if !ok || pre == nil {
		return s.executeWriteCommand(ctx, raw)
	}
	preOutcome, err := s.executeLogicalAggregate(ctx, pre)
	if err != nil {
		return nil, err
	}
	ids := make([]any, 0, len(preOutcome))
	for _, doc := range preOutcome {
		if id, exists := doc["_id"]; exists {
			ids = append(ids, id)
		}
	}
	delete(command, "preCommand")
	fillPreIDs(command, ids)
	mainRaw, err := json.Marshal(command)
	if err != nil {
		return nil, err
	}
	return s.executeWriteCommand(ctx, mainRaw)
}

func fillPreIDs(node any, ids []any) {
	switch value := node.(type) {
	case map[string]any:
		for _, raw := range value {
			if object, ok := raw.(map[string]any); ok {
				if marker, ok := object["$in"].(string); ok && marker == "__REL_PRED_IDS__" {
					object["$in"] = ids
					continue
				}
			}
			fillPreIDs(raw, ids)
		}
	case []any:
		for _, raw := range value {
			fillPreIDs(raw, ids)
		}
	}
}

func (s *Store) executeWriteCommand(ctx context.Context, raw json.RawMessage) (*execOutcome, error) {
	return s.executeRawCommand(ctx, raw)
}

func (s *Store) runWriteTriggers(ctx context.Context, steps []map[string]any, scope TriggerScope) error {
	if len(steps) == 0 {
		return nil
	}
	if s.TriggerRunner == nil {
		return fmt.Errorf("ERR_TRIGGER_FN_MISSING:写计划包含触发器，但 Store.TriggerRunner 未装配；主写已回滚")
	}
	return s.TriggerRunner.RunTriggers(ctx, steps, scope)
}

func firstDoc(docs []map[string]any) map[string]any {
	if len(docs) == 0 {
		return nil
	}
	return docs[0]
}

func triggerSteps(raw any) []map[string]any {
	values, _ := raw.([]any)
	out := make([]map[string]any, 0, len(values))
	for _, value := range values {
		if step, ok := value.(map[string]any); ok {
			out = append(out, step)
		}
	}
	return out
}

// Remove 删除（归档编排：探针 → 关系谓词 preCommand → find 源文档 → 归档 → 删除）。
// 返回 {deletedCount, archivedCount}。各阶段拆分见 removePlan/removePreCommand/
// removeArchive/removeDelete。
// RemoveOptions controls one deletion call. Archive=false skips only the
// archive side effect; deletion and delete triggers still execute.
type RemoveOptions struct {
	Archive *bool
}

// Remove uses schema/default archive behaviour.
func (s *Store) Remove(ctx context.Context, schema string, condition map[string]any, actx *Context) (map[string]any, error) {
	return s.RemoveWithOptions(ctx, schema, condition, actx, RemoveOptions{})
}

func (s *Store) RemoveWithOptions(ctx context.Context, schema string, condition map[string]any, actx *Context, opts RemoveOptions) (map[string]any, error) {
	schemaP, err := rawCFor(schema) // 裸字符串通道
	if err != nil {
		return nil, err
	}
	defer freeCArg(schemaP)
	condP, err := cArgFor(orEmpty(condition))
	if err != nil {
		return nil, err
	}
	defer freeCArg(condP)
	ctxP, err := cArgFor(actx)
	if err != nil {
		return nil, err
	}
	defer freeCArg(ctxP)

	plan, err := s.removePlan(ctx, schemaP, condP, ctxP)
	if err != nil {
		return nil, err
	}
	deleteCommand, ok := plan["deleteCommand"].(map[string]any)
	if !ok {
		return nil, fmt.Errorf("plan_remove 缺少 deleteCommand")
	}
	triggers := triggerSteps(plan["triggers"])
	var deletedCount, archivedCount int64
	var archivedDocs []map[string]any
	execute := func(txCtx context.Context) error {
		ids, hasPre, err := s.removePreCommand(txCtx, deleteCommand)
		if err != nil {
			return err
		}
		doArchive := opts.Archive == nil || *opts.Archive
		if doArchive {
			archivedDocs, archivedCount, err = s.removeArchive(txCtx, schemaP, plan, ids, hasPre, s.nowFor(schema))
			if err != nil {
				return err
			}
		}
		deletedCount, err = s.removeDelete(txCtx, deleteCommand)
		if err != nil {
			return err
		}
		if len(triggers) > 0 && len(archivedDocs) > 0 {
			return s.runWriteTriggers(txCtx, triggers, TriggerScope{Before: archivedDocs[0], NowMS: s.nowFor(schema), Actx: actx})
		}
		return nil
	}
	// Probe, relation lookup, archive, delete and callbacks contribute their
	// declared sources; one source owns the transaction, multiple sources are
	// explicitly non-atomic unless a Session rejects the cross-source write.
	deleteRaw, err := json.Marshal(deleteCommand)
	if err != nil {
		return nil, err
	}
	needsProbe, err := planRawField(plan, "needsProbe")
	if err != nil {
		return nil, err
	}
	findCommand, err := planRawField(plan, "findCommand")
	if err != nil {
		return nil, err
	}
	sources, err := s.commandSourcesOf(ctx, atomicPlanShape{
		NeedsProbe: needsProbe, FindCommand: findCommand, DeleteCommand: deleteRaw, Triggers: triggers,
	})
	if err != nil {
		return nil, err
	}
	if err := s.runAtomicSources(ctx, sources, execute); err != nil {
		return nil, err
	}
	return map[string]any{
		"deletedCount": deletedCount, "archivedCount": archivedCount,
	}, nil
}

// removePlan 归档删除的两段规划（NotProbed 首规划 → 探针重入二次规划）。
func (s *Store) removePlan(ctx context.Context, schemaP, condP, ctxArgP unsafe.Pointer) (map[string]any, error) {
	notProbedP, err := cArgFor("not_probed")
	if err != nil {
		return nil, err
	}
	defer freeCArg(notProbedP)
	ret := rcorePlanRemove(s.currentHandle(), schemaP, ctxArgP, condP, notProbedP)
	var plan map[string]any
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}

	// ① 探针重入
	if needs, ok := plan["needsProbe"]; ok && needs != nil {
		found, err := s.runProbeRaw(ctx, needs)
		if err != nil {
			return nil, err
		}
		probeP, err := cArgFor(probeArg(found))
		if err != nil {
			return nil, err
		}
		defer freeCArg(probeP)
		ret2 := rcorePlanRemove(s.currentHandle(), schemaP, ctxArgP, condP, probeP)
		plan = nil
		if err := callFFIInto(ret2, &plan); err != nil {
			return nil, err
		}
	}
	return plan, nil
}

// removeDelete 执行删除命令，返回删除行数。
func (s *Store) removeDelete(ctx context.Context, deleteCommand map[string]any) (int64, error) {
	deleteB, err := json.Marshal(deleteCommand)
	if err != nil {
		return 0, err
	}
	outcome, err := s.executeRawCommand(ctx, deleteB)
	if err != nil {
		return 0, err
	}
	return outcome.Changes, nil
}

// probeArg 把探针结果编码为 core Probe 契约（"no_result" / {"found":{...}}）。
func probeArg(found map[string]any) any {
	if found == nil {
		return "no_result"
	}
	return map[string]any{"found": found}
}

// runProbe 执行探针命令（cmd_find_one）取条件命中文档。
func (s *Store) runProbe(ctx context.Context, probeCmd json.RawMessage) (map[string]any, error) {
	return s.runProbeRaw(ctx, json.RawMessage(probeCmd))
}

func (s *Store) runProbeRaw(ctx context.Context, probeCmd any) (map[string]any, error) {
	b, err := json.Marshal(probeCmd)
	if err != nil {
		return nil, err
	}
	outcome, err := s.executeRawCommand(ctx, b)
	if err != nil {
		return nil, err
	}
	if len(outcome.Docs) == 0 {
		return nil, nil
	}
	return outcome.Docs[0], nil
}

func orEmpty(m map[string]any) map[string]any {
	if m == nil {
		return map[string]any{}
	}
	return m
}
