package scope

import (
	"context"
	"sync"
	"testing"
)

func TestScopeIsRequestLocalAndNested(t *testing.T) {
	base := context.Background()
	if _, ok := FromContext(base); ok {
		t.Fatal("empty context has scope")
	}
	first := WithScope(base, Scope{Meta: Meta{Tenant: "t1", Env: "test"}, Secure: true})
	second := WithScope(first, Scope{Meta: Meta{Tenant: "t2", Env: "prod"}})
	if got, _ := FromContext(first); got.Meta.Tenant != "t1" || !got.Secure {
		t.Fatalf("first=%+v", got)
	}
	if got, _ := FromContext(second); got.Meta.Tenant != "t2" || got.Secure {
		t.Fatalf("second=%+v", got)
	}
	if ViewFrom(first) != nil {
		t.Fatal("unexpected view")
	}
}

func TestConcurrentScopesDoNotLeak(t *testing.T) {
	var wg sync.WaitGroup
	for i := 0; i < 32; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			ctx := WithScope(context.Background(), Scope{Meta: Meta{Tenant: string(rune('a' + i%26))}})
			got, ok := FromContext(ctx)
			if !ok || got.Meta.Tenant != string(rune('a'+i%26)) {
				t.Errorf("scope leaked: %+v", got)
			}
		}(i)
	}
	wg.Wait()
}
