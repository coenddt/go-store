package gostore

import (
	"context"
	"strings"
	"testing"
)

func stringPointer(value string) *string { return &value }

func TestRegisterBatchCachesOnlyAfterCoreSuccess(t *testing.T) {
	s := freshStore(t)
	good := sourceSchema("BatchGood", "default")
	bad := map[string]any{"fields": "not-an-object"}
	err := s.RegisterBatch([]RegisterItem{{Defn: good}, {Defn: bad}})
	if err == nil {
		t.Fatal("非法定义必须使整批失败")
	}
	if _, ok := s.definitions["BatchGood"]; ok {
		t.Fatal("core 批量失败后宿主缓存不得写入")
	}
	if _, err := s.SchemaDefinition("BatchGood"); err == nil {
		t.Fatal("core 不得留下 batch 第一项")
	}
	if err := s.RegisterBatch([]RegisterItem{{Defn: good}}); err != nil {
		t.Fatal(err)
	}
	if _, ok := s.definitions["BatchGood"]; !ok {
		t.Fatal("成功后应更新缓存")
	}
}

func TestBuildPipelineReturnsTokensASTAndStages(t *testing.T) {
	s := freshStore(t)
	out, err := s.BuildPipeline("user { _id name }", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(out.Tokens) == 0 || out.AST["model"] != "user" || len(out.Pipeline) == 0 {
		t.Fatalf("incomplete pipeline debug: %+v", out)
	}
}

func TestRouteOverrideRequiresRegisteredSource(t *testing.T) {
	s := freshStore(t)
	ctx := WithRouteOverride(context.Background(), RouteOverride{Source: stringPointer("missing")})
	_, err := s.Query(ctx, "user { _id }", nil, nil)
	if err == nil || !strings.Contains(err.Error(), "未在 Go 宿主注册") {
		t.Fatalf("route to unregistered source must fail closed, got %v", err)
	}
}

func TestRouteOverrideChangesCommandLocation(t *testing.T) {
	s := freshStore(t)
	remote := &fakeSource{}
	if err := s.RegisterSource("tenant_a", remote); err != nil {
		t.Fatal(err)
	}
	ctx := WithRouteOverride(context.Background(), RouteOverride{
		Source: stringPointer("tenant_a"), Database: stringPointer("db_a"), Schema: stringPointer("schema_a"),
	})
	if _, err := s.Query(ctx, "user { _id name }", nil, nil); err != nil {
		t.Fatal(err)
	}
	remote.mu.Lock()
	defer remote.mu.Unlock()
	if len(remote.commands) == 0 {
		t.Fatal("no routed command")
	}
	cmd := remote.commands[0]
	if cmd["source"] != "tenant_a" || cmd["database"] != "db_a" || cmd["schema"] != "schema_a" {
		t.Fatalf("override not applied: %+v", cmd)
	}
}

func TestText2QueryRejectsRouteOverride(t *testing.T) {
	s := freshStore(t)
	if err := s.SetProfile("text2query"); err != nil {
		t.Fatal(err)
	}
	ctx := WithRouteOverride(context.Background(), RouteOverride{Source: stringPointer("tenant_a")})
	_, err := s.Query(ctx, "user { _id }", nil, &Context{Internal: true})
	if err == nil || !strings.Contains(err.Error(), "route_override") {
		t.Fatalf("text2query must reject route override, got %v", err)
	}
}
