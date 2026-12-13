// remove_archive.go —— Remove 关系谓词预处理与归档命令执行。

package gostore

import (
	"context"
	"encoding/json"
	"unsafe"
)

// removePreCommand 关系谓词段：preCommand（aggregate 取 _id）→ 替换 filter 中的
// __REL_PRED_IDS__（原地改写 deleteCommand["filter"]）。
func (s *Store) removePreCommand(ctx context.Context, deleteCommand map[string]any) ([]map[string]any, bool, error) {
	pre, ok := deleteCommand["preCommand"]
	if !ok || pre == nil {
		return nil, false, nil
	}
	preB, err := json.Marshal(pre)
	if err != nil {
		return nil, true, err
	}
	outcome, err := s.executeRawCommand(ctx, preB)
	if err != nil {
		return nil, true, err
	}
	delete(deleteCommand, "preCommand")
	if filter, ok := deleteCommand["filter"]; ok {
		deleteCommand["filter"] = substituteIDs(filter, relPredIDsPlaceholder, outcome.Docs)
	}
	return outcome.Docs, true, nil
}

// removeArchive 归档段：findCommand 取源文档 → plan_archive_docs → 执行，返回归档行数。
func (s *Store) removeArchive(ctx context.Context, schemaP unsafe.Pointer, plan map[string]any, ids []map[string]any, hasPre bool, now int64) ([]map[string]any, int64, error) {
	find, ok := plan["findCommand"]
	if !ok || find == nil {
		return nil, 0, nil
	}
	if hasPre {
		find = substituteIDs(find, relPredIDsPlaceholder, ids)
	}
	findB, err := json.Marshal(find)
	if err != nil {
		return nil, 0, err
	}
	outcome, err := s.executeRawCommand(ctx, findB)
	if err != nil {
		return nil, 0, err
	}
	if len(outcome.Docs) == 0 {
		return nil, 0, nil
	}
	archP, err := cArgFor(outcome.Docs)
	if err != nil {
		return nil, 0, err
	}
	defer freeCArg(archP)
	ret := rcorePlanArchiveDocs(s.currentHandle(), schemaP, archP, now)
	var archivePlan map[string]any
	if err := callFFIInto(ret, &archivePlan); err != nil {
		return nil, 0, err
	}
	cmd, ok := archivePlan["command"]
	if !ok || cmd == nil {
		return outcome.Docs, int64(len(outcome.Docs)), nil
	}
	archB, err := json.Marshal(cmd)
	if err != nil {
		return nil, 0, err
	}
	arch, err := s.executeRawCommand(ctx, archB)
	if err != nil {
		return nil, 0, err
	}
	return outcome.Docs, arch.Changes, nil
}
