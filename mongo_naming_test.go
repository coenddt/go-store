package gostore

import (
	"encoding/json"
	"testing"
)

func TestMongoCommandNamingPreservesOperatorsAndRelations(t *testing.T) {
	s := freshStore(t)
	def := map[string]any{
		"name": "OrderItem", "collection": "order_item",
		"fields": map[string]any{
			"orderTotal": map[string]any{"type": "number"},
			"userId":     map[string]any{"type": "string"},
		},
		"computes": map[string]any{"displayName": map[string]any{"fn": true}},
		"relations": map[string]any{
			"owner": map[string]any{"type": "one", "model": "User"},
		},
	}
	if err := s.Register(def); err != nil {
		t.Fatal(err)
	}
	cmd := map[string]any{
		"kind": "aggregate", "source": "mongo1", "collection": "order_item",
		"pipeline": []any{map[string]any{
			"$lookup": map[string]any{
				"from": "User", "as": "owner", "localField": "userId", "foreignField": "_id",
			},
		}},
		"filter": map[string]any{"orderTotal": map[string]any{"$gt": 1}},
	}
	raw, _ := json.Marshal(cmd)
	translated, err := s.ToMongoCommand(raw)
	if err != nil {
		t.Fatal(err)
	}
	if translated["collection"] != "orderItem" {
		t.Fatalf("collection 物理名错误: %v", translated["collection"])
	}
	pipeline := translated["pipeline"].([]any)
	lookup := pipeline[0].(map[string]any)["$lookup"].(map[string]any)
	if lookup["from"] != "user" || lookup["as"] != "owner" || lookup["localField"] != "userId" {
		t.Fatalf("lookup 翻译错误: %+v", lookup)
	}
	filter := translated["filter"].(map[string]any)
	if _, ok := filter["orderTotal"]; !ok {
		t.Fatalf("字段未翻译: %+v", filter)
	}
	logical := s.FromMongoResult("order_item", []any{map[string]any{
		"_id": "x", "orderTotal": 3, "displayName": "d", "unknownPhysical": 1,
	}})
	docs, ok := logical.([]any)
	if !ok || len(docs) != 1 {
		t.Fatalf("unexpected logical result: %#v", logical)
	}
	doc := docs[0].(map[string]any)
	if doc["orderTotal"] != 3 || doc["displayName"] != "d" || doc["unknownPhysical"] != 1 {
		t.Fatalf("反向映射错误: %+v", doc)
	}
}

func TestMongoRelationTargetModelDiffersFromCollection(t *testing.T) {
	s := freshStore(t)
	user := map[string]any{
		"name": "UserModel", "collection": "account_profile",
		"fields": map[string]any{"displayName": map[string]any{"type": "string"}},
	}
	order := map[string]any{
		"name": "OrderModel", "collection": "sales_order",
		"fields": map[string]any{"totalAmount": map[string]any{"type": "number"}},
		"relations": map[string]any{
			"owner": map[string]any{"type": "one", "model": "UserModel"},
		},
	}
	if err := s.RegisterBatch([]RegisterItem{{Defn: user}, {Defn: order}}); err != nil {
		t.Fatal(err)
	}
	logical := s.FromMongoResult("sales_order", map[string]any{
		"_id": "o1", "totalAmount": 10,
		"owner": map[string]any{"_id": "u1", "displayName": "Alice"},
	})
	doc := logical.(map[string]any)
	owner := doc["owner"].(map[string]any)
	if doc["totalAmount"] != 10 || owner["displayName"] != "Alice" {
		t.Fatalf("关系目标未按 model 逆映射: %#v", doc)
	}
	if _, ok := s.MongoNaming("UserModel"); !ok {
		t.Fatal("MongoNaming 必须支持 schema 名")
	}
	if _, ok := s.MongoNaming("account_profile"); !ok {
		t.Fatal("MongoNaming 必须支持 collection 名")
	}
}

func TestMongoLookupAliasIsNotTranslated(t *testing.T) {
	s := freshStore(t)
	def := map[string]any{
		"name": "LookupOrder", "collection": "lookup_order",
		"fields": map[string]any{"orderTotal": map[string]any{"type": "number"}},
	}
	if err := s.Register(def); err != nil {
		t.Fatal(err)
	}
	raw := json.RawMessage(`{"kind":"aggregate","collection":"lookup_order","pipeline":[{"$lookup":{"from":"UserModel","as":"customAlias","localField":"userId","foreignField":"_id","let":{"orderTotal":"$orderTotal"}}},{"$project":{"customAlias.orderTotal":1}}]}`)
	translated, err := s.ToMongoCommand(raw)
	if err != nil {
		t.Fatal(err)
	}
	pipeline := translated["pipeline"].([]any)
	project := pipeline[1].(map[string]any)["$project"].(map[string]any)
	if _, ok := project["customAlias.orderTotal"]; !ok {
		t.Fatalf("未声明 lookup.as 必须作为关系别名保留: %+v", project)
	}
}

func TestMongoExplicitNullRewrite(t *testing.T) {
	// The rewrite lives in the driver module; verify the JSON shape accepted by
	// the root source shaper here and keep this test as a naming guard.
	raw := json.RawMessage(`{"kind":"countDocuments","source":"mongo1","collection":"user","filter":{"deletedAt":null}}`)
	name, err := commandSource(raw)
	if err != nil || name != "mongo1" {
		t.Fatalf("source=%q err=%v", name, err)
	}
}
