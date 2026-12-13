package gostore

import (
	"encoding/json"
	"fmt"
)

func countNumber(value any) (float64, bool) {
	switch number := value.(type) {
	case int:
		return float64(number), true
	case int32:
		return float64(number), true
	case int64:
		return float64(number), true
	case uint:
		return float64(number), true
	case uint32:
		return float64(number), true
	case uint64:
		return float64(number), true
	case float32:
		return float64(number), true
	case float64:
		return number, true
	case json.Number:
		f, err := number.Float64()
		return f, err == nil
	case string:
		var f float64
		_, err := fmt.Sscan(number, &f)
		return f, err == nil
	default:
		return 0, false
	}
}

func shapeSourceResult(raw json.RawMessage, result *SourceResult) (*execOutcome, error) {
	if result == nil {
		return nil, fmt.Errorf("数据源返回 nil SourceResult")
	}
	var cmd struct {
		Kind string         `json:"kind"`
		Doc  map[string]any `json:"doc"`
	}
	if err := json.Unmarshal(raw, &cmd); err != nil {
		return nil, err
	}
	docs := result.Docs
	if docs == nil {
		docs = []map[string]any{}
	}
	out := &execOutcome{
		Docs: docs, Changes: result.ModifiedCount + result.DeletedCount,
		Matched: result.ModifiedCount, HasMatched: true,
	}
	switch cmd.Kind {
	case "find", "aggregate", "findOne", "findOneAndUpdate":
		return out, nil
	case "countDocuments":
		number, ok := countNumber(result.Scalar)
		if !ok {
			return nil, fmt.Errorf("countDocuments 结果非数值: %T", result.Scalar)
		}
		out.Docs = []map[string]any{{"count": number}}
		return out, nil
	case "insertOne":
		doc := cmd.Doc
		if len(result.Docs) == 1 {
			doc = result.Docs[0]
		}
		if doc == nil {
			doc = map[string]any{}
		}
		out.Docs = []map[string]any{doc}
		return out, nil
	case "insertMany":
		out.Changes = result.InsertedCount
		return out, nil
	case "updateMany":
		out.Changes = result.ModifiedCount
		return out, nil
	case "claim", "compareAndSet":
		out.Changes = result.ModifiedCount
		out.Matched = result.MatchedCount
		out.HasMatched = true
		return out, nil
	case "deleteMany":
		out.Changes = result.DeletedCount
		return out, nil
	default:
		return nil, fmt.Errorf("数据源不支持的命令 kind %q", cmd.Kind)
	}
}
