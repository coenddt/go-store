package ask

import (
	"context"
	"testing"

	gostore "github.com/coenddt/go-store"
)

func TestAskRealText2QueryExecutesReadOnlyQuery(t *testing.T) {
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI/SQLite unavailable: %v", err)
	}
	defer store.Close()
	defn := map[string]any{"name": "User", "idPrefix": "u", "fields": map[string]any{"name": "string"}}
	if err := store.Register(defn); err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureTables(defn); err != nil {
		t.Fatal(err)
	}
	if _, err := store.Insert(context.Background(), "User", map[string]any{"name": "alice"}, &gostore.Context{Internal: true}); err != nil {
		t.Fatal(err)
	}
	client := func(context.Context, []Message) (string, error) {
		return `{"gql":"User{_id,name}","params":{}}`, nil
	}
	opts := Options{
		Client: client, Describer: StoreDescriber{Store: store}, Views: GoStoreViews(store), MaxRetries: intPtr(0),
	}
	result, err := Ask(context.Background(), "list users", &gostore.Context{UserID: "u1", Roles: []string{"viewer"}}, opts)
	if err != nil {
		t.Fatalf("real text2query: %v", err)
	}
	if len(result.Data) != 1 || result.Data[0]["name"] != "alice" || len(result.Attempts) != 1 {
		t.Fatalf("result=%+v", result)
	}
	if result.Attempts[0].Error != nil {
		t.Fatalf("successful attempt must not carry error: %+v", result.Attempts[0])
	}
}

func TestAskRejectsNilContextBeforeLLM(t *testing.T) {
	called := false
	_, err := Ask(context.Background(), "q", nil, Options{
		Client:    func(context.Context, []Message) (string, error) { called = true; return "{}", nil },
		Describer: fakeDescriber{}, Views: func() (Querier, func() error, error) {
			return &fakeQuerier{}, func() error { return nil }, nil
		},
	})
	if err == nil || called {
		t.Fatalf("err=%v llmCalled=%v", err, called)
	}
}
