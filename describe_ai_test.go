package gostore

import (
	"encoding/json"
	"reflect"
	"testing"
)

func TestDescribeForAIWithoutIdentityIsNameAndFieldsOnly(t *testing.T) {
	s := freshStore(t)
	if err := s.Register(map[string]any{
		"name": "userDeleted", "collection": "user_deleted",
		"fields": map[string]any{"name": "string"},
	}); err != nil {
		t.Fatal(err)
	}
	schemas, err := s.DescribeForAI(nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(schemas) != 1 || schemas[0].Name != "user" {
		t.Fatalf("schemas = %+v", schemas)
	}
	fields, ok := schemas[0].Fields.([]string)
	if !ok || !reflect.DeepEqual(fields, []string{"age", "name"}) {
		t.Fatalf("fields = %#v", schemas[0].Fields)
	}
	encoded, err := json.Marshal(schemas[0])
	if err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	if err := json.Unmarshal(encoded, &raw); err != nil {
		t.Fatal(err)
	}
	if _, exists := raw["relations"]; exists {
		t.Fatalf("nil identity must not expose relation details: %s", encoded)
	}
}

func TestDescribeForAIAppliesCoreReadDecisions(t *testing.T) {
	s := freshStore(t)
	defn := map[string]any{
		"name": "article", "collection": "article",
		"fields": map[string]any{
			"title":  map[string]any{"type": "string"},
			"secret": map[string]any{"type": "string", "read": []any{"admin"}},
		},
		"relations": map[string]any{
			"author": map[string]any{
				"model": "user", "type": "one", "read": []any{"admin"},
			},
		},
		"computes": map[string]any{
			"titleUpper": map[string]any{
				"type": "string", "read": []any{"admin"},
			},
		},
	}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	ctx := &Context{UserID: "u1", Roles: []string{"viewer"}}
	schemas, err := s.DescribeForAI(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var article *AISchema
	for i := range schemas {
		if schemas[i].Name == "article" {
			article = &schemas[i]
		}
	}
	if article == nil {
		t.Fatalf("article missing: %+v", schemas)
	}
	fields := article.Fields.(map[string]any)
	if _, ok := fields["title"]; !ok {
		t.Fatalf("title missing: %+v", fields)
	}
	if _, ok := fields["secret"]; ok {
		t.Fatalf("secret leaked: %+v", fields)
	}
	if _, ok := article.Relations["author"]; ok {
		t.Fatalf("author relation leaked: %+v", article.Relations)
	}
	if _, ok := article.Computes["titleUpper"]; ok {
		t.Fatalf("restricted compute leaked: %+v", article.Computes)
	}
}

func TestDescribeForAIExcludesModelDeniedByRbac(t *testing.T) {
	s := freshStore(t)
	if err := s.SetRbac(map[string]any{
		"mode":  "enforce",
		"roles": map[string]any{"viewer": map[string]any{}},
		"grants": []any{
			map[string]any{
				"role": "viewer", "model": "user", "actions": []any{"read"},
			},
		},
	}); err != nil {
		t.Fatal(err)
	}
	schemas, err := s.DescribeForAI(&Context{Roles: []string{"viewer"}})
	if err != nil {
		t.Fatal(err)
	}
	if len(schemas) != 1 || schemas[0].Name != "user" {
		t.Fatalf("denied post-like models must be omitted: %+v", schemas)
	}
}

func TestDescribeForAIRejectsUnknownModelDuringDefinitionRead(t *testing.T) {
	s := freshStore(t)
	if _, err := s.DescribeForAI(nil); err != nil {
		t.Fatalf("registered model should be readable: %v", err)
	}
	if _, err := s.SchemaDefinition("missing"); err == nil {
		t.Fatal("expected core definition lookup failure for unknown model")
	}
}
