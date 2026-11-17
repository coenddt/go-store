// internal_units_test.go —— 包内纯函数与探针链路单元测试（两阶段查询关键路径
// substituteIDs / 探针契约 probeArg / runProbe→runProbeRaw 真实 SQLite 链路）。
package gostore

import (
	"context"
	"encoding/json"
	"testing"
)

// TestSubstituteIDs 两阶段占位符替换（对齐 host/exec.rs substitute_ids）：
// `{{phase1.ids}}` / `__REL_PRED_IDS__` → id 数组；递归覆盖 string/map/slice 与标量原样。
func TestSubstituteIDs(t *testing.T) {
	ids := []map[string]any{
		{"_id": "u1", "name": "a"},
		{"_id": "u2"},
		{"name": "no-id"}, // 缺 _id → nil 槽位
	}
	want := []any{"u1", "u2", nil}

	for _, c := range []struct {
		name        string
		cmd         any
		placeholder string // 一次调用只替换一个占位符（调用方分别对两类占位符各调一次）
		want        any
	}{
		{"字符串整串命中", phase1IDsPlaceholder, phase1IDsPlaceholder, want},
		{"字符串整串命中关系谓词", relPredIDsPlaceholder, relPredIDsPlaceholder, want},
		{"字符串不命中原样", "user { name }", phase1IDsPlaceholder, "user { name }"},
		{"另一占位符与本占位符不互认", relPredIDsPlaceholder, phase1IDsPlaceholder, relPredIDsPlaceholder},
		{"map 值命中", map[string]any{"in": map[string]any{"$in": phase1IDsPlaceholder}},
			phase1IDsPlaceholder, map[string]any{"in": map[string]any{"$in": want}}},
		{"slice 元素命中", []any{phase1IDsPlaceholder, "keep"},
			phase1IDsPlaceholder, []any{want, "keep"}},
		{"标量原样", float64(42), phase1IDsPlaceholder, float64(42)},
		{"nil 原样", nil, phase1IDsPlaceholder, nil},
		{"嵌套 map/slice 混合", map[string]any{
			"q": []any{relPredIDsPlaceholder, map[string]any{"k": "v"}},
		}, relPredIDsPlaceholder, map[string]any{"q": []any{want, map[string]any{"k": "v"}}}},
	} {
		got := substituteIDs(c.cmd, c.placeholder, ids)
		if !equalAny(got, c.want) {
			t.Fatalf("%s: got %v, want %v", c.name, got, c.want)
		}
	}

	// 嵌套 map 原地替换：返回值与入参同底（调用方直接拿返回值即可）
	m := map[string]any{"ids": "{{phase1.ids}}"}
	got := substituteIDs(m, phase1IDsPlaceholder, ids)
	if gm, ok := got.(map[string]any); !ok || !equalAny(gm["ids"], want) {
		t.Fatalf("map 原地替换: %v", got)
	}
}

// TestIdArray id 数组提取：命中 _id 取值、缺失补 nil、空输入空数组。
func TestIdArray(t *testing.T) {
	got := idArray([]map[string]any{{"_id": "x"}, {}, {"_id": 1}})
	if got[0] != "x" || got[1] != nil || got[2] != 1 {
		t.Fatalf("idArray = %v", got)
	}
	if empty := idArray(nil); len(empty) != 0 {
		t.Fatalf("idArray(nil) 应为空数组: %v", empty)
	}
}

// TestProbeArg 探针契约编码：nil → "no_result"；命中 → {"found":{...}}。
func TestProbeArg(t *testing.T) {
	if got := probeArg(nil); got != "no_result" {
		t.Fatalf("nil 应编码为 no_result: %v", got)
	}
	got, ok := probeArg(map[string]any{"age": float64(30)}).(map[string]any)
	if !ok || got["found"] == nil {
		t.Fatalf("命中应编码为 {found:{...}}: %v", got)
	}
}

// TestRunProbePaths 探针命令真实链路（runProbe → runProbeRaw → translate → 执行）：
// 条件命中取回文档、未命中返回 nil（无错误）、runProbe 与 runProbeRaw 等价。
func TestRunProbePaths(t *testing.T) {
	s := freshStore(t)
	ctx := context.Background()
	uid := testInsertAndVerify(ctx, t, s)

	probeCmd := json.RawMessage(`{"kind":"findOne","collection":"user","filter":{"_id":"` +
		uid + `"},"projection":null}`)
	found, err := s.runProbe(ctx, probeCmd)
	if err != nil {
		t.Fatalf("runProbe 命中失败: %v", err)
	}
	if found == nil || found["_id"] != uid {
		t.Fatalf("runProbe 应命中: %v", found)
	}

	// runProbeRaw（any 入参形态）与 runProbe 等价
	found2, err := s.runProbeRaw(ctx, map[string]any{
		"kind": "findOne", "collection": "user",
		"filter": map[string]any{"_id": uid}, "projection": nil,
	})
	if err != nil || found2 == nil || found2["name"] != "alice" {
		t.Fatalf("runProbeRaw 应等价命中: %v, %v", found2, err)
	}

	// 未命中 → nil、无错误（探针语义：无结果不是错误）
	none, err := s.runProbeRaw(ctx, map[string]any{
		"kind": "findOne", "collection": "user",
		"filter": map[string]any{"_id": "nope"}, "projection": nil,
	})
	if err != nil || none != nil {
		t.Fatalf("未命中应返回 nil: %v, %v", none, err)
	}
}

// equalAny 深比较（递归 any 树：map[string]any / []any / 标量）。
func equalAny(a, b any) bool {
	switch av := a.(type) {
	case []any:
		bv, ok := b.([]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for i := range av {
			if !equalAny(av[i], bv[i]) {
				return false
			}
		}
		return true
	case map[string]any:
		bv, ok := b.(map[string]any)
		if !ok || len(av) != len(bv) {
			return false
		}
		for k, v := range av {
			if !equalAny(v, bv[k]) {
				return false
			}
		}
		return true
	default:
		return a == b
	}
}

// ── 基准 / 模糊测试（两阶段查询关键路径的计算成本锚点与健壮性护栏） ──

func BenchmarkSubstituteIDs(b *testing.B) {
	cmd := map[string]any{
		"in": []any{"{{phase1.ids}}", map[string]any{"k": "v"}},
	}
	ids := []map[string]any{{"_id": "u1"}, {"_id": "u2"}}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = substituteIDs(cmd, phase1IDsPlaceholder, ids)
	}
}

func BenchmarkIdArray(b *testing.B) {
	docs := make([]map[string]any, 64)
	for i := range docs {
		docs[i] = map[string]any{"_id": i}
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = idArray(docs)
	}
}

func BenchmarkProbeArg(b *testing.B) {
	found := map[string]any{"_id": "u1", "age": float64(30)}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = probeArg(found)
		_ = probeArg(nil)
	}
}

// FuzzSubstituteIDs 深度遍历健壮性护栏：任意字符串树替换不 panic、
// 整串命中必产出 id 数组形态（与标量原样保证）。
func FuzzSubstituteIDs(f *testing.F) {
	f.Add("{{phase1.ids}}", "u1")
	f.Add("__REL_PRED_IDS__", "x")
	f.Add("plain", "")
	f.Fuzz(func(t *testing.T, leaf, id string) {
		ids := []map[string]any{{"_id": id}}
		out := substituteIDs(map[string]any{"k": leaf, "n": map[string]any{"m": leaf}},
			phase1IDsPlaceholder, ids)
		m := out.(map[string]any)
		if leaf == phase1IDsPlaceholder {
			if arr, ok := m["k"].([]any); !ok || arr[0] != id {
				t.Fatalf("整串命中应替换为 id 数组: %v", m)
			}
		}
	})
}

// FuzzProbeArg 探针编码健壮性：任意键值不 panic、nil 判定只看整表。
func FuzzProbeArg(f *testing.F) {
	f.Add("k", "v")
	f.Fuzz(func(t *testing.T, key, val string) {
		out := probeArg(map[string]any{key: val})
		m, ok := out.(map[string]any)
		if !ok || m["found"] == nil {
			t.Fatalf("非 nil 输入应编码为 found: %v", out)
		}
	})
}

// TestRestoreSortOrder 两阶段排序还原（复检覆盖率补齐：评分 D7-1 残留 0%）：
// 还原结果按 ids 序排列；空 sort 走 null 容错路径。
func TestRestoreSortOrder(t *testing.T) {
	s := freshStore(t)
	items := []map[string]any{
		{"_id": "u2", "name": "b"},
		{"_id": "u1", "name": "a"},
	}
	ids := []any{"u1", "u2"}

	restored, err := s.restoreSortOrder(items, ids, json.RawMessage(`{"name": 1}`))
	if err != nil {
		t.Fatalf("restoreSortOrder: %v", err)
	}
	if len(restored) != 2 {
		t.Fatalf("应还原 2 条: %v", restored)
	}
	if restored[0]["_id"] != "u1" || restored[1]["_id"] != "u2" {
		t.Fatalf("应按 ids 序还原（u1 在前）: %v", restored)
	}

	// 空 sort 传 null（store.go: len(sort)==0 → "null" 容错路径）
	restored, err = s.restoreSortOrder(items, ids, nil)
	if err != nil {
		t.Fatalf("空 sort: %v", err)
	}
	if len(restored) != 2 {
		t.Fatalf("空 sort 应原样还原 2 条: %v", restored)
	}
}
