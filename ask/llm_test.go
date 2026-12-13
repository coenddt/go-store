package ask

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func TestKnowledgeMatchesNodeBaselineAfterHeader(t *testing.T) {
	raw, err := os.ReadFile("../../nodejs-store/src/ask_knowledge.md")
	if err != nil {
		t.Skipf("[环境依赖] Node knowledge baseline unavailable: %v", err)
	}
	normalize := func(value string) string {
		value = strings.ReplaceAll(value, "\r\n", "\n")
		if strings.HasPrefix(value, "<!--") {
			if end := strings.Index(value, "-->"); end >= 0 {
				value = strings.TrimPrefix(value[end+3:], "\n")
			}
		}
		return value
	}
	if normalize(defaultKnowledge) != normalize(string(raw)) {
		t.Fatal("Go ask knowledge drifted from Node baseline")
	}
}

func TestOpenAICompatSuccessHTTPAndNetworkErrors(t *testing.T) {
	var requestBody map[string]any
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/v1/chat/completions" || r.Header.Get("User-Agent") != "go-store-ask/0.1" {
			t.Errorf("request path=%s ua=%s", r.URL.Path, r.UserAgent())
		}
		_ = json.NewDecoder(r.Body).Decode(&requestBody)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":"{\"gql\":\"M{_id}\",\"params\":{}}"}}]}`))
	}))
	defer server.Close()
	client, err := OpenAICompat(LLMConfig{BaseURL: server.URL + "/v1", Model: "m"})
	if err != nil {
		t.Fatal(err)
	}
	raw, err := client(context.Background(), []Message{{Role: "user", Content: "输出 json"}})
	if err != nil || !strings.Contains(raw, "gql") || requestBody["model"] != "m" || requestBody["max_tokens"] != float64(4096) {
		t.Fatalf("raw=%s err=%v body=%+v", raw, err, requestBody)
	}
	noJSON, _ := OpenAICompat(LLMConfig{BaseURL: server.URL, Model: "m"})
	_, err = noJSON(context.Background(), []Message{{Role: "user", Content: "weather"}})
	var llmErr *LLMError
	if !errors.As(err, &llmErr) || llmErr.Code != "llmJsonPromptMissing" {
		t.Fatalf("err=%v", err)
	}
}

func TestOpenAICompatHTTPErrorAndEmptyContent(t *testing.T) {
	status := http.StatusInternalServerError
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte("boom-body"))
	}))
	defer server.Close()
	client, _ := OpenAICompat(LLMConfig{BaseURL: server.URL, Model: "m"})
	_, err := client(context.Background(), []Message{{Role: "user", Content: "json"}})
	var llmErr *LLMError
	if !errors.As(err, &llmErr) || llmErr.Code != "llmHttpError" || llmErr.Detail["status"] != http.StatusInternalServerError {
		t.Fatalf("err=%+v", err)
	}
	emptyServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte(`{"choices":[{"message":{"content":""},"finish_reason":"length"}],"usage":{"completion_tokens_details":{"reasoning_tokens":440}}}`))
	}))
	defer emptyServer.Close()
	emptyClient, _ := OpenAICompat(LLMConfig{BaseURL: emptyServer.URL, Model: "m"})
	_, err = emptyClient(context.Background(), []Message{{Role: "user", Content: "json"}})
	if !errors.As(err, &llmErr) || llmErr.Code != "llmEmptyContent" || llmErr.Detail["finish_reason"] != "length" || llmErr.Detail["reasoning_tokens"] != float64(440) {
		t.Fatalf("err=%+v", err)
	}
}
