package gostore

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
)

func TestMetaPolicyRegistrationContextAndCacheRollback(t *testing.T) {
	s := freshStore(t)
	if err := s.SetMetaPolicy(true, []string{"meta_admin"}); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{"name": "Locked", "fields": map[string]any{"name": "string"}}
	err := s.Register(defn)
	if err == nil || !strings.Contains(err.Error(), "ERR_PERMISSION") {
		t.Fatalf("无 ctx 注册必须被 core 拒绝: %v", err)
	}
	if _, ok := s.definitions["Locked"]; ok {
		t.Fatal("拒绝后不得写宿主缓存")
	}
	err = s.RegisterContext(defn, &Context{Roles: []string{"guest"}})
	if err == nil {
		t.Fatal("非白名单角色必须拒绝")
	}
	if err := s.RegisterContext(defn, &Context{Roles: []string{"meta_admin"}}); err != nil {
		t.Fatalf("白名单角色应允许: %v", err)
	}
	if _, ok := s.definitions["Locked"]; !ok {
		t.Fatal("成功注册后应更新缓存")
	}
	other := map[string]any{"name": "LockedTwo", "fields": map[string]any{}}
	if err := s.RegisterContext(other, &Context{Internal: true}); err != nil {
		t.Fatalf("internal 应允许: %v", err)
	}
}

func TestSecureModeAndRelaxMode(t *testing.T) {
	s := freshStore(t)
	result, err := s.SecureMode(SecureOptions{AdminRoles: []string{"admin"}})
	if err != nil || !result.Secure || !s.IsSecure() {
		t.Fatalf("secure: %+v err=%v", result, err)
	}
	if _, err := s.Query(context.Background(), "user{_id}", nil, nil); err == nil {
		t.Fatal("secureMode 后无 ctx 查询必须拒绝")
	}
	if _, err := s.Query(context.Background(), "user{_id}", nil, &Context{Internal: true}); err != nil {
		t.Fatalf("internal 查询应通过上下文门禁: %v", err)
	}
	if err := s.Register(map[string]any{"name": "Denied", "fields": map[string]any{}}); err == nil {
		t.Fatal("secureMode 后无 ctx 定义注册必须拒绝")
	}
	relaxed, err := s.RelaxMode()
	if err != nil || relaxed.Secure || s.IsSecure() {
		t.Fatalf("relax: %+v err=%v", relaxed, err)
	}
}

func TestAggregateOptInAndSchemaResolution(t *testing.T) {
	s := freshStore(t)
	source := &nativeAggregateSource{}
	if err := s.RegisterSource("mongo", source); err != nil {
		t.Fatal(err)
	}
	defn := map[string]any{"name": "AggUser", "datasource": "mongo", "collection": "agg_user", "fields": map[string]any{}}
	if err := s.Register(defn); err != nil {
		t.Fatal(err)
	}
	pipeline := []any{map[string]any{"$match": map[string]any{}}}
	_, err := s.Aggregate(context.Background(), "AggUser", pipeline, nil)
	if err == nil || !strings.Contains(err.Error(), "ERR_NATIVE_AGGREGATE_DISABLED") || source.calls != 0 {
		t.Fatalf("默认必须关闭且不得执行: %v calls=%d", err, source.calls)
	}
	s.SetAllowNativeAggregate(true)
	if _, err := s.Aggregate(context.Background(), "Missing", nil, nil); err == nil || !strings.Contains(err.Error(), "ERR_AGGREGATE_SCHEMA") {
		t.Fatalf("未知 schema 错误: %v", err)
	}
	rows, err := s.Aggregate(context.Background(), "AggUser", pipeline, map[string]any{"allowDiskUse": true})
	if err != nil || len(rows.Rows) != 1 || rows.Rows[0]["_id"] != "native" {
		t.Fatalf("aggregate result=%v err=%v", rows, err)
	}
	if source.calls != 1 || source.collection != "aggUser" {
		t.Fatalf("应使用 schema 物理 collection: calls=%d collection=%q", source.calls, source.collection)
	}
}

type nativeAggregateSource struct {
	calls      int
	collection string
}

func (s *nativeAggregateSource) Kind() string { return "mongodb" }
func (s *nativeAggregateSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	return &SourceResult{}, nil
}
func (s *nativeAggregateSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	return nil, nil
}
func (s *nativeAggregateSource) ExecuteNative(_ context.Context, collection string, _ []any, _ map[string]any) (*SourceResult, error) {
	s.calls++
	s.collection = collection
	return &SourceResult{Docs: []map[string]any{{"_id": "native"}}}, nil
}
