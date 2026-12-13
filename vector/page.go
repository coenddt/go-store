package vector

import (
	"context"
	"fmt"
)

func pageCondition(filter map[string]any, anchor any) map[string]any {
	if anchor == nil {
		if filter == nil {
			return map[string]any{}
		}
		return filter
	}
	anchorCondition := map[string]any{"_id": map[string]any{"$gt": anchor}}
	if len(filter) == 0 {
		return anchorCondition
	}
	return map[string]any{"$and": []any{filter, anchorCondition}}
}

func splitTodo(opts Options, rows []map[string]any, result *Result) []map[string]any {
	todo := make([]map[string]any, 0, len(rows))
	for _, row := range rows {
		if !opts.Force && row[opts.HashField] == HashText(opts.SourceFields, row) {
			result.Skipped++
		} else {
			todo = append(todo, row)
		}
	}
	result.Pending += len(todo)
	return todo
}

func advanceAnchor(rows []map[string]any, pageSize int) (any, error) {
	if len(rows) < pageSize {
		return nil, nil
	}
	anchor := rows[len(rows)-1]["_id"]
	if anchor == nil {
		return nil, fmt.Errorf("ERR_REINDEX_ANCHOR:分页锚点缺失（投影须含 _id）")
	}
	return anchor, nil
}

func embedAndWrite(ctx context.Context, store QueryUpdater, schema string, opts Options, todo []map[string]any, dim int) (int, error) {
	texts := make([]string, len(todo))
	for i, row := range todo {
		texts[i] = sourceText(opts.SourceFields, row)
	}
	vectors, err := opts.Embed(ctx, texts)
	if err != nil {
		return 0, err
	}
	if len(vectors) != len(texts) {
		return 0, fmt.Errorf("ERR_REINDEX_EMBED:embed 返回 %d 条，期望 %d 条", len(vectors), len(texts))
	}
	for i, values := range vectors {
		if len(values) != dim {
			return 0, fmt.Errorf("ERR_REINDEX_EMBED:第 %d 条维度 %d，期望 %d", i, len(values), dim)
		}
		id := todo[i]["_id"]
		if id == nil {
			return 0, fmt.Errorf("ERR_REINDEX_ANCHOR:待写入行缺少 _id")
		}
		_, err := store.Update(ctx, schema, map[string]any{"_id": id}, map[string]any{
			opts.Field: values, opts.HashField: HashText(opts.SourceFields, todo[i]),
		}, opts.Context)
		if err != nil {
			return i, err
		}
	}
	return len(todo), nil
}
