// write.go —— 写路径编排（Insert / Update 探针重入 / Remove 归档删除）
// 与探针命令执行（probeArg / runProbe）。

package gostore

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"unsafe"
)

// Insert 插入一条，返回 core 产出的 returns 文档（autoincrement 主键回读后补入）。
func (s *Store) Insert(ctx context.Context, schema string, data map[string]any, actx *Context) (map[string]any, error) {
	now := nowMS()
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
		Command json.RawMessage `json:"command"`
		Returns map[string]any  `json:"returns"`
	}
	if err := callFFIInto(ret, &plan); err != nil {
		return nil, err
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("获取连接失败: %w", err)
	}
	defer func() { _ = conn.Close() }()
	t, err := s.translateCommand(plan.Command)
	if err != nil {
		return nil, err
	}
	outcome, err := s.execTranslated(ctx, conn, t)
	if err != nil {
		return nil, err
	}

	// autoincrement：INSERT ... RETURNING _id → 回读补入 returns（对齐 host insert）
	if len(outcome.Docs) == 1 {
		if newPK, ok := outcome.Docs[0]["_id"]; ok {
			plan.Returns["_id"] = newPK
		}
	}
	return plan.Returns, nil
}

// Update 更新（探针重入编排；条件命中返回更新后文档，未命中返回 nil）。
func (s *Store) Update(ctx context.Context, schema string, condition, data map[string]any, actx *Context) (map[string]any, error) {
	now := nowMS()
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
		Command    json.RawMessage `json:"command"`
		NeedsProbe json.RawMessage `json:"needsProbe"`
	}
	if err := callFFIInto(ret, &first); err != nil {
		return nil, err
	}

	// ② 探针重入
	var command json.RawMessage
	if len(first.NeedsProbe) > 0 && string(first.NeedsProbe) != "null" {
		found, err := s.runProbe(ctx, first.NeedsProbe)
		if err != nil {
			return nil, err
		}
		probeP, err := cArgFor(probeArg(found))
		if err != nil {
			return nil, err
		}
		defer freeCArg(probeP)
		ret2 := rcorePlanUpdate(s.currentHandle(), schemaP, ctxP, condP, dataP, now, probeP)
		var second struct {
			Command json.RawMessage `json:"command"`
		}
		if err := callFFIInto(ret2, &second); err != nil {
			return nil, err
		}
		command = second.Command
	} else {
		command = first.Command
	}
	if len(command) == 0 || string(command) == "null" {
		return nil, fmt.Errorf("plan_update 未产出命令")
	}

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("获取连接失败: %w", err)
	}
	defer func() { _ = conn.Close() }()
	t, err := s.translateCommand(command)
	if err != nil {
		return nil, err
	}
	outcome, err := s.execTranslated(ctx, conn, t)
	if err != nil {
		return nil, err
	}
	if len(outcome.Docs) == 0 {
		return nil, nil
	}
	return outcome.Docs[0], nil
}

// Remove 删除（归档编排：探针 → 关系谓词 preCommand → find 源文档 → 归档 → 删除）。
// 返回 {deletedCount, archivedCount}。各阶段拆分见 removePlan/removePreCommand/
// removeArchive/removeDelete。
func (s *Store) Remove(ctx context.Context, schema string, condition map[string]any, actx *Context) (map[string]any, error) {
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

	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("获取连接失败: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if err := s.removePreCommand(ctx, conn, deleteCommand); err != nil {
		return nil, err
	}
	archivedCount, err := s.removeArchive(ctx, conn, schemaP, plan)
	if err != nil {
		return nil, err
	}
	deletedCount, err := s.removeDelete(ctx, conn, deleteCommand)
	if err != nil {
		return nil, err
	}
	return map[string]any{
		"deletedCount":  deletedCount,
		"archivedCount": archivedCount,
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

// removePreCommand 关系谓词段：preCommand（aggregate 取 _id）→ 替换 filter 中的
// __REL_PRED_IDS__（原地改写 deleteCommand["filter"]）。
func (s *Store) removePreCommand(ctx context.Context, conn *sql.Conn, deleteCommand map[string]any) error {
	pre, ok := deleteCommand["preCommand"]
	if !ok || pre == nil {
		return nil
	}
	preB, err := json.Marshal(pre)
	if err != nil {
		return err
	}
	t, err := s.translateCommand(preB)
	if err != nil {
		return err
	}
	outcome, err := s.execTranslated(ctx, conn, t)
	if err != nil {
		return err
	}
	if filter, ok := deleteCommand["filter"]; ok {
		deleteCommand["filter"] = substituteIDs(filter, relPredIDsPlaceholder, outcome.Docs)
	}
	return nil
}

// removeArchive 归档段：findCommand 取源文档 → plan_archive_docs → 执行，返回归档行数。
func (s *Store) removeArchive(ctx context.Context, conn *sql.Conn, schemaP unsafe.Pointer, plan map[string]any) (int64, error) {
	find, ok := plan["findCommand"]
	if !ok || find == nil {
		return 0, nil
	}
	findB, err := json.Marshal(find)
	if err != nil {
		return 0, err
	}
	t, err := s.translateCommand(findB)
	if err != nil {
		return 0, err
	}
	outcome, err := s.execTranslated(ctx, conn, t)
	if err != nil {
		return 0, err
	}
	if len(outcome.Docs) == 0 {
		return 0, nil
	}
	archP, err := cArgFor(outcome.Docs)
	if err != nil {
		return 0, err
	}
	defer freeCArg(archP)
	ret := rcorePlanArchiveDocs(s.currentHandle(), schemaP, archP, nowMS())
	var archivePlan map[string]any
	if err := callFFIInto(ret, &archivePlan); err != nil {
		return 0, err
	}
	cmd, ok := archivePlan["command"]
	if !ok || cmd == nil {
		return 0, nil
	}
	archB, err := json.Marshal(cmd)
	if err != nil {
		return 0, err
	}
	t, err = s.translateCommand(archB)
	if err != nil {
		return 0, err
	}
	arch, err := s.execTranslated(ctx, conn, t)
	if err != nil {
		return 0, err
	}
	return arch.Changes, nil
}

// removeDelete 执行删除命令，返回删除行数。
func (s *Store) removeDelete(ctx context.Context, conn *sql.Conn, deleteCommand map[string]any) (int64, error) {
	deleteB, err := json.Marshal(deleteCommand)
	if err != nil {
		return 0, err
	}
	t, err := s.translateCommand(deleteB)
	if err != nil {
		return 0, err
	}
	outcome, err := s.execTranslated(ctx, conn, t)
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
	conn, err := s.db.Conn(ctx)
	if err != nil {
		return nil, fmt.Errorf("获取连接失败: %w", err)
	}
	defer func() { _ = conn.Close() }()
	t, err := s.translateCommand(b)
	if err != nil {
		return nil, err
	}
	outcome, err := s.execTranslated(ctx, conn, t)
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
