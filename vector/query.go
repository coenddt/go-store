package vector

import (
	"context"
	"encoding/json"
	"fmt"

	gostore "github.com/coenddt/go-store"
)

// MaxScanRows is the shared application-side exact scan guard.
const MaxScanRows = 100000

// ScanOverflow reports candidates above MaxScanRows without truncating.
type ScanOverflow struct {
	CandidateRows int
	MaxRows       int
}

func (e *ScanOverflow) Error() string {
	return fmt.Sprintf("vectorScanOverflow：候选行数 %d 超过上限 %d（禁止静默截断，请先缩小过滤条件）", e.CandidateRows, e.MaxRows)
}

// CandidateExecutor executes a normal aggregate candidate command.
type CandidateExecutor func(ctx context.Context, command map[string]any) ([]map[string]any, error)

// LocalEvaluator is core's in-memory aggregate evaluator.
type LocalEvaluator func(collections map[string]any, command map[string]any) (map[string]any, error)

// Scan performs the Node vector-scan degradation: strip vectorSearch/score,
// fetch all filtered candidates, then replay the original pipeline in core.
func Scan(ctx context.Context, command map[string]any, exec CandidateExecutor, eval LocalEvaluator, maxRows int) ([]map[string]any, error) {
	if exec == nil || eval == nil {
		return nil, fmt.Errorf("vector: Scan 需要 exec 与 core localEval")
	}
	if maxRows == 0 {
		maxRows = MaxScanRows
	}
	spec, rest, err := splitVectorCommand(command)
	if err != nil {
		return nil, err
	}
	candidate := candidatePipeline(spec, rest)
	candidateCmd := cloneMap(command)
	candidateCmd["pipeline"] = candidate
	rows, err := exec(ctx, candidateCmd)
	if err != nil {
		return nil, err
	}
	if len(rows) > maxRows {
		return nil, &ScanOverflow{CandidateRows: len(rows), MaxRows: maxRows}
	}
	collection, _ := command["collection"].(string)
	result, err := eval(map[string]any{collection: rows}, cloneMap(command))
	if err != nil {
		return nil, err
	}
	out, ok := result["result"].([]any)
	if !ok {
		if docs, ok := result["result"].([]map[string]any); ok {
			return docs, nil
		}
		return nil, fmt.Errorf("vector: localEval result 非数组（%T）", result["result"])
	}
	docs := make([]map[string]any, 0, len(out))
	for _, raw := range out {
		doc, ok := raw.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("vector: localEval 结果含非对象 %T", raw)
		}
		docs = append(docs, doc)
	}
	return docs, nil
}

func splitVectorCommand(command map[string]any) (map[string]any, []any, error) {
	if command["kind"] != "aggregate" {
		return nil, nil, fmt.Errorf("vector: 只接受 aggregate 命令")
	}
	pipeline, ok := command["pipeline"].([]any)
	if !ok || len(pipeline) == 0 {
		return nil, nil, fmt.Errorf("vector: 缺少 pipeline")
	}
	first, _ := pipeline[0].(map[string]any)
	spec, _ := first["$vectorSearch"].(map[string]any)
	if spec == nil {
		return nil, nil, fmt.Errorf("vector: 首阶段不是 $vectorSearch")
	}
	path, _ := spec["path"].(string)
	if path == "" {
		return nil, nil, fmt.Errorf("vector-scan.scan: $vectorSearch 缺少 path（向量字段名）")
	}
	rest := append([]any(nil), pipeline[1:]...)
	if len(rest) > 0 && isScoreStage(rest[0]) {
		rest = rest[1:]
	}
	return spec, rest, nil
}

func isScoreStage(raw any) bool {
	stage, _ := raw.(map[string]any)
	add, _ := stage["$addFields"].(map[string]any)
	if len(add) != 1 {
		return false
	}
	score, _ := add["_score"].(map[string]any)
	meta, _ := score["$meta"].(string)
	return meta == "vectorSearchScore"
}

func candidatePipeline(spec map[string]any, rest []any) []any {
	out := []any{}
	if filter := stripScore(spec["filter"]); filter != nil {
		if object, ok := filter.(map[string]any); ok && len(object) > 0 {
			out = append(out, map[string]any{"$match": object})
		}
	}
	for _, raw := range rest {
		stage, _ := raw.(map[string]any)
		match, ok := stage["$match"]
		if !ok || len(stage) != 1 {
			continue
		}
		filter := stripScore(match)
		if object, ok := filter.(map[string]any); ok && len(object) > 0 {
			out = append(out, map[string]any{"$match": object})
		}
	}
	return out
}

// LocalEval binds the new pure core FFI through gostore's exported helper.
func LocalEval(collections map[string]any, command map[string]any) (map[string]any, error) {
	return gostore.LocalEval(collections, command)
}

func stripScore(value any) any {
	switch node := value.(type) {
	case map[string]any:
		out := map[string]any{}
		for key, raw := range node {
			if key == "_score" {
				continue
			}
			if stripped := stripScore(raw); stripped != nil {
				out[key] = stripped
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	case []any:
		out := []any{}
		for _, raw := range node {
			if stripped := stripScore(raw); stripped != nil {
				out = append(out, stripped)
			}
		}
		if len(out) == 0 {
			return nil
		}
		return out
	default:
		return value
	}
}

func cloneMap(value map[string]any) map[string]any {
	raw, _ := json.Marshal(value)
	var out map[string]any
	_ = json.Unmarshal(raw, &out)
	return out
}
