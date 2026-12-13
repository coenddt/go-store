package resource

import (
	"context"
	"os"
	"path/filepath"
	"testing"

	gostore "github.com/coenddt/go-store"
	resourcebootstrap "github.com/coenddt/store-resource-bootstrap-go"
)

func newNativeService(t *testing.T) (*Service, *gostore.Store, string) {
	t.Helper()
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] go-store FFI/SQLite 不可用: %v", err)
	}
	t.Cleanup(func() { _ = store.Close() })
	for _, defn := range resourcebootstrap.Schemas() {
		if err := store.Register(defn); err != nil {
			t.Fatalf("register %s: %v", defn["name"], err)
		}
		if err := store.EnsureTables(defn); err != nil {
			t.Fatalf("ensure %s: %v", defn["name"], err)
		}
	}
	root := t.TempDir()
	svc, err := New(store, Config{Providers: []ProviderSpec{{Kind: "local", Options: map[string]any{"baseDir": root}}}}, nil)
	if err != nil {
		t.Fatal(err)
	}
	return svc, store, root
}

func TestActxForPrefersRequestIdentity(t *testing.T) {
	svc, _, _ := newNativeService(t)
	svc = svc.WithContext(&gostore.Context{UserID: "global"})
	requestCtx := gostore.WithContext(context.Background(), &gostore.Context{UserID: "request"})
	if got := svc.actxFor(requestCtx); got == nil || got.UserID != "request" {
		t.Fatalf("root request identity = %+v", got)
	}
	explicitCtx := WithIdentity(requestCtx, &gostore.Context{UserID: "resource-explicit"})
	if got := svc.actxFor(explicitCtx); got == nil || got.UserID != "resource-explicit" {
		t.Fatalf("resource explicit identity = %+v", got)
	}
	if got := svc.actxFor(context.Background()); got == nil || got.UserID != "global" {
		t.Fatalf("service fallback identity = %+v", got)
	}
	anonymousCtx := gostore.WithContext(gostore.WithContext(context.Background(), &gostore.Context{UserID: "outer"}), nil)
	if _, ok := gostore.ContextFromContext(anonymousCtx); ok {
		t.Fatal("nil 身份必须遮蔽并清除外层请求身份")
	}
}

func TestPutOpenIdempotentAndBinding(t *testing.T) {
	svc, store, root := newNativeService(t)
	ctx := context.Background()
	result, err := svc.Put(ctx, PutInput{
		Bytes: []byte("hello resource"), FileName: "a.txt", MIME: "text/plain",
		Bind: &Binding{BusinessTable: "Biz", BusinessID: 42, UserID: "u1"},
	})
	if err != nil {
		t.Fatalf("put: %v", err)
	}
	if result.ResourceID != result.SHA1 || len(result.ResourceID) != 40 || result.Locations[0].Status != "ok" {
		t.Fatalf("put result = %+v", result)
	}
	path := filepath.Join(root, "objects", result.SHA1[:2], result.SHA1)
	if data, err := os.ReadFile(path); err != nil || string(data) != "hello resource" {
		t.Fatalf("stored bytes = %q, %v", data, err)
	}
	second, err := svc.Put(ctx, PutInput{Bytes: []byte("hello resource"), FileName: "a.txt"})
	if err != nil || second.ResourceID != result.ResourceID {
		t.Fatalf("content-addressed repeat = %+v, %v", second, err)
	}
	locations, err := store.Query(ctx, "ResourceLocation($condition:@c0){_id,backend,status}",
		map[string]any{"c0": map[string]any{"resourceId": result.ResourceID}}, &gostore.Context{Internal: true})
	if err != nil || len(locations) != 1 {
		t.Fatalf("location dedupe rows=%d err=%v", len(locations), err)
	}
	bindings, err := store.Query(ctx, "ResourceBinding($condition:@c0){businessId,userId}",
		map[string]any{"c0": map[string]any{"resourceId": result.ResourceID}}, &gostore.Context{Internal: true})
	if err != nil || len(bindings) != 1 || bindings[0]["businessId"] != "42" {
		t.Fatalf("bindings = %+v, %v", bindings, err)
	}
	opened, err := svc.Open(ctx, result.ResourceID, OpenOptions{})
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if string(opened.Bytes) != "hello resource" || opened.FileName != "a.txt" || opened.MIME != "text/plain" {
		t.Fatalf("opened = %+v", opened)
	}
	removed, err := svc.Remove(ctx, result.ResourceID, RemoveOptions{})
	if err != nil || len(removed.Removed) != 1 {
		t.Fatalf("remove = %+v, %v", removed, err)
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatalf("object should be removed: %v", err)
	}
	if _, err := svc.Open(ctx, result.ResourceID, OpenOptions{}); err == nil {
		t.Fatal("open after remove must fail")
	}
}

func TestLocalProviderRejectsTraversalAndUnsupportedKind(t *testing.T) {
	provider, err := NewLocalProvider(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := provider.Put(context.Background(), "../escape", []byte("x"), ""); err == nil {
		t.Fatal("path traversal must be rejected")
	}
	if _, err := NewProviderFromSpec(ProviderSpec{Kind: "s3"}); err == nil {
		t.Fatal("s3 without host implementation must fail explicitly")
	}
}

func TestURLUsesCoreCompositionAndSigner(t *testing.T) {
	svc, _, _ := newNativeService(t)
	svc.cfg.URL = map[string]any{"base": "https://cdn.example.com", "prefix": "/files"}
	svc.cfg.Sign = func(_ context.Context, _ string, _ URLOptions) (map[string]any, error) {
		return map[string]any{"token": "abc"}, nil
	}
	got, err := svc.URL(context.Background(), "objects/ab/abc", URLOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got == "" || !contains(got, "token=abc") {
		t.Fatalf("signed URL = %q", got)
	}
}

func contains(value, fragment string) bool {
	return len(value) >= len(fragment) && (func() bool {
		for i := 0; i+len(fragment) <= len(value); i++ {
			if value[i:i+len(fragment)] == fragment {
				return true
			}
		}
		return false
	})()
}
