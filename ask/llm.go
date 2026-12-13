package ask

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// LLMConfig configures an OpenAI-compatible chat-completions client.
type LLMConfig struct {
	BaseURL    string
	Model      string
	APIKey     string
	HTTPClient *http.Client
	JSONMode   *bool
	Effort     *string
	MaxTokens  int
}

// LLMError preserves stable host error codes and structured provider details.
type LLMError struct {
	Code   string
	Detail map[string]any
}

func (e *LLMError) Error() string {
	return e.Code + ": " + jsonText(e.Detail)
}

// OpenAICompat creates a Client. It validates the JSON prompt precondition
// before network IO and classifies network/HTTP/empty-content failures.
func OpenAICompat(cfg LLMConfig) (Client, error) {
	if strings.TrimRight(cfg.BaseURL, "/") == "" || cfg.Model == "" {
		return nil, fmt.Errorf("ask LLM 需要 BaseURL 和 Model")
	}
	client := cfg.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 120 * time.Second}
	}
	maxTokens := cfg.MaxTokens
	if maxTokens == 0 {
		maxTokens = 4096
	}
	jsonMode := true
	if cfg.JSONMode != nil {
		jsonMode = *cfg.JSONMode
	}
	effort := "low"
	if cfg.Effort != nil {
		effort = *cfg.Effort
	}
	return func(ctx context.Context, messages []Message) (string, error) {
		if jsonMode {
			hasJSON := false
			for _, message := range messages {
				if strings.Contains(strings.ToLower(message.Content), "json") {
					hasJSON = true
					break
				}
			}
			if !hasJSON {
				return "", &LLMError{Code: "llmJsonPromptMissing", Detail: map[string]any{
					"reason": "json_mode=true 但所有消息均未包含 json 字样，拒绝发出请求",
				}}
			}
		}
		body := map[string]any{
			"model": cfg.Model, "messages": messages, "max_tokens": maxTokens,
		}
		if jsonMode {
			body["response_format"] = map[string]any{"type": "json_object"}
		}
		if effort != "" {
			body["reasoning_effort"] = effort
		}
		encoded, err := json.Marshal(body)
		if err != nil {
			return "", err
		}
		url := strings.TrimRight(cfg.BaseURL, "/") + "/chat/completions"
		request, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(encoded))
		if err != nil {
			return "", err
		}
		request.Header.Set("Content-Type", "application/json")
		request.Header.Set("User-Agent", "go-store-ask/0.1")
		if cfg.APIKey != "" {
			request.Header.Set("Authorization", "Bearer "+cfg.APIKey)
		}
		response, err := client.Do(request)
		if err != nil {
			return "", &LLMError{Code: "llmNetworkError", Detail: map[string]any{"detail": err.Error()}}
		}
		defer response.Body.Close()
		raw, err := io.ReadAll(io.LimitReader(response.Body, 2<<20))
		if err != nil {
			return "", &LLMError{Code: "llmNetworkError", Detail: map[string]any{"detail": err.Error()}}
		}
		if response.StatusCode < 200 || response.StatusCode >= 300 {
			return "", &LLMError{Code: "llmHttpError", Detail: map[string]any{
				"status": response.StatusCode, "body": string(raw),
			}}
		}
		var payload struct {
			Choices []struct {
				Message struct {
					Content string `json:"content"`
				} `json:"message"`
				FinishReason any `json:"finish_reason"`
			} `json:"choices"`
			Usage struct {
				CompletionTokensDetails struct {
					ReasoningTokens any `json:"reasoning_tokens"`
				} `json:"completion_tokens_details"`
			} `json:"usage"`
		}
		if err := json.Unmarshal(raw, &payload); err != nil {
			return "", &LLMError{Code: "llmInvalidResponse", Detail: map[string]any{"detail": err.Error(), "body": string(raw)}}
		}
		if len(payload.Choices) == 0 {
			return "", &LLMError{Code: "llmEmptyContent", Detail: map[string]any{"reason": "choices 为空"}}
		}
		choice := payload.Choices[0]
		if choice.Message.Content == "" {
			return "", &LLMError{Code: "llmEmptyContent", Detail: map[string]any{
				"finish_reason":    choice.FinishReason,
				"reasoning_tokens": payload.Usage.CompletionTokensDetails.ReasoningTokens,
			}}
		}
		return choice.Message.Content, nil
	}, nil
}
