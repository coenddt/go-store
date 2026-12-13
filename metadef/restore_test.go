package metadef

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestRestoreLatestActiveAndApplyDedup(t *testing.T) {
	store := nativeStore(t)
	var registered []string
	svc, err := NewService(store, KindSchema, func(defn map[string]any) error {
		registered = append(registered, defn["name"].(string))
		return store.Register(defn)
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	opts := testOptions()
	if _, err := svc.Persist(ctx, userDefn("a"), opts); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Persist(ctx, userDefn("b"), opts); err != nil {
		t.Fatal(err)
	}
	registered = nil
	first, err := svc.Restore(ctx, ListQuery{Tenant: "t1", Env: "test"})
	if err != nil {
		t.Fatalf("restore v2: %v", err)
	}
	if first.Total != 1 || first.Applied != 1 || len(registered) != 1 || registered[0] != "User" {
		t.Fatalf("first restore result=%+v registered=%v", first, registered)
	}
	second, err := svc.Restore(ctx, ListQuery{Tenant: "t1", Env: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if second.Total != 1 || second.Applied != 0 {
		t.Fatalf("same version must be skipped: %+v", second)
	}
	if _, err := svc.Persist(ctx, userDefn("c"), opts); err != nil {
		t.Fatal(err)
	}
	third, err := svc.Restore(ctx, ListQuery{Tenant: "t1", Env: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if third.Applied != 1 {
		t.Fatalf("new version should apply: %+v", third)
	}
	defn, err := store.SchemaDefinition("User")
	if err != nil {
		t.Fatal(err)
	}
	title := defn["fields"].(map[string]any)["title"].(map[string]any)
	if title["default"] != "c" {
		t.Fatalf("restored definition = %+v", title)
	}
}

func TestLoadFiltersStatusBeforeVersionSelection(t *testing.T) {
	store := nativeStore(t)
	svc, err := NewService(store, KindSchema, store.Register)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	opts := testOptions()
	if _, err := svc.Persist(ctx, userDefn("active-v1"), opts); err != nil {
		t.Fatal(err)
	}
	if _, err := svc.Persist(ctx, userDefn("active-v2"), opts); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Update(ctx, SchemaTable,
		map[string]any{"tenant": "t1", "env": "test", "name": "User", "version": 2},
		map[string]any{"status": "archived"}, &gostore.Context{Internal: true}); err != nil {
		t.Fatal(err)
	}
	rows, err := svc.Load(ctx, ListQuery{Tenant: "t1", Env: "test"})
	if err != nil {
		t.Fatal(err)
	}
	if len(rows) != 1 || rows[0].Version != 1 || rows[0].Defn["fields"].(map[string]any)["title"].(map[string]any)["default"] != "active-v1" {
		t.Fatalf("load must select latest active v1, rows=%+v", rows)
	}
}

func TestConcurrentRestoreAppliesSameVersionOnce(t *testing.T) {
	store := nativeStore(t)
	var calls atomic.Int32
	svc, err := NewService(store, KindSchema, func(defn map[string]any) error {
		calls.Add(1)
		return store.Register(defn)
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if _, err := svc.Persist(ctx, userDefn("once"), testOptions()); err != nil {
		t.Fatal(err)
	}
	var wg sync.WaitGroup
	errs := make(chan error, 8)
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			result, err := svc.Restore(ctx, ListQuery{Tenant: "t1", Env: "test"})
			if err == nil && result.Applied > 1 {
				err = errors.New("same restore applied more than once")
			}
			errs <- err
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("registrar calls=%d want 1", got)
	}
}

func TestWorkflowRestoreWithoutRegistrarFailsClosed(t *testing.T) {
	store := nativeStore(t)
	svc, err := NewWorkflowService(store, nil)
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.PersistWorkflowDef(context.Background(), map[string]any{
		"name": "wf1", "steps": []any{},
	}, testOptions())
	if err != nil {
		t.Fatal(err)
	}
	_, err = svc.Restore(context.Background(), ListQuery{Tenant: "t1", Env: "test"})
	if err == nil {
		t.Fatal("workflow restore without registrar must fail")
	}
}

func TestUnknownKindAndInvalidVersionAreExplicit(t *testing.T) {
	if _, err := DefinitionModel(Kind("other")); err == nil {
		t.Fatal("unknown kind must fail")
	}
	if _, err := jsonInt("1.5"); err == nil {
		t.Fatal("string version must not be silently converted")
	}
	if got, err := jsonInt(float64(2)); err != nil || got != 2 {
		t.Fatalf("integral float64 version = %d, %v", got, err)
	}
	var metaErr *MetaDefError
	if !errors.As(metaErrorf("x"), &metaErr) {
		t.Fatal("MetaDefError must support errors.As")
	}
}
