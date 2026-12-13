package gostore

import (
	"strings"
	"testing"
)

func TestAssertFnsCovered(t *testing.T) {
	s := freshStore(t)
	def := map[string]any{
		"name": "FnCovered", "collection": "fn_covered", "idPrefix": "f",
		"fields": map[string]any{"title": map[string]any{"type": "string"}},
		"computes": map[string]any{
			"upper": map[string]any{"type": "string", "fn": true, "fnRef": "upperRef"},
			"async": map[string]any{"type": "string", "asyncFn": true},
			"plain": map[string]any{"type": "number"},
		},
	}
	if err := s.Register(def); err != nil {
		t.Fatal(err)
	}
	err := s.AssertFnsCovered()
	if err == nil || !strings.Contains(err.Error(), "upperRef") || !strings.Contains(err.Error(), "FnCovered.async") {
		t.Fatalf("missing report err=%v", err)
	}
	s.RegisterSyncCompute("upperRef", func(*Context, map[string]any) (any, error) { return "x", nil })
	s.RegisterCompute("FnCovered.async", func(*Context, []map[string]any) error { return nil })
	if err := s.AssertFnsCovered(); err != nil {
		t.Fatal(err)
	}
}
