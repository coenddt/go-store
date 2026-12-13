package mongodrivers

import "testing"

func TestExplicitNullsOnlyRewriteEqualityPredicates(t *testing.T) {
	cmd := map[string]any{
		"filter": map[string]any{
			"deletedAt": nil,
			"$or":       []any{map[string]any{"owner": nil}},
			"score":     map[string]any{"$ne": nil},
		},
		"update": map[string]any{"$set": map[string]any{"deletedAt": nil}},
		"pipeline": []any{map[string]any{
			"$match": map[string]any{"title": nil},
		}},
	}
	out := explicitNulls(cmd)
	filter := out["filter"].(map[string]any)
	equal, ok := filter["deletedAt"].(map[string]any)
	if !ok || equal["$eq"] != nil || equal["$exists"] != true {
		t.Fatalf("普通 null 等值未改写: %+v", filter["deletedAt"])
	}
	or := filter["$or"].([]any)[0].(map[string]any)
	if _, ok := or["owner"].(map[string]any); !ok {
		t.Fatalf("$or 内 null 未改写: %+v", or)
	}
	score := filter["score"].(map[string]any)
	if _, exists := score["$exists"]; exists {
		t.Fatalf("$ne:nil 不应改写: %+v", score)
	}
	update := out["update"].(map[string]any)["$set"].(map[string]any)
	if update["deletedAt"] != nil {
		t.Fatalf("update 中的 null 被误改: %+v", update)
	}
	match := out["pipeline"].([]any)[0].(map[string]any)["$match"].(map[string]any)
	if _, ok := match["title"].(map[string]any); !ok {
		t.Fatalf("pipeline $match null 未改写: %+v", match)
	}
}

func TestAutoIncrementAndClaimErrorsAreExplicit(t *testing.T) {
	if autoIncrementUnsupported() == nil {
		t.Fatal("autoincrement 必须显式报错")
	}
}
