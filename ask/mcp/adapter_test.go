package mcp

import (
	"context"
	"encoding/json"
	"testing"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/ask"
	storemcp "github.com/coenddt/store-mcp-go"
)

func TestMCPAskToolUsesTrustedContextAndReturnsAttempts(t *testing.T) {
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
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
	client := func(context.Context, []ask.Message) (string, error) {
		return `{"gql":"User{name}","params":{}}`, nil
	}
	asker := Asker{Options: ask.Options{
		Client: client, Describer: ask.StoreDescriber{Store: store},
		Views: ask.GoStoreViews(store), MaxRetries: ask.Int(1),
	}}
	server, err := storemcp.NewServer(store, storemcp.Options{
		Resources: []string{"User"}, EnableAsk: true, Asker: asker,
		AskContext: &gostore.Context{UserID: "trusted", Roles: []string{"viewer"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	request, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/call", "params": map[string]any{
		"name": "ask", "arguments": map[string]any{"question": "list users", "userId": "attacker"},
	}})
	raw, err := server.HandleMessage(context.Background(), request)
	if err != nil {
		t.Fatal(err)
	}
	var response storemcp.RPCResponse
	if err := json.Unmarshal(raw, &response); err != nil {
		t.Fatal(err)
	}
	if response.Error != nil {
		t.Fatalf("RPC error: %+v", response.Error)
	}
	encoded, _ := json.Marshal(response.Result)
	var call storemcp.CallResult
	if err := json.Unmarshal(encoded, &call); err != nil {
		t.Fatal(err)
	}
	if call.IsError || len(call.Content) != 1 {
		t.Fatalf("call=%+v", call)
	}
	var payload map[string]any
	if err := json.Unmarshal([]byte(call.Content[0].Text), &payload); err != nil {
		t.Fatal(err)
	}
	data, _ := payload["data"].([]any)
	if len(data) != 1 || payload["attempts"] == nil {
		t.Fatalf("payload=%s", call.Content[0].Text)
	}
}
