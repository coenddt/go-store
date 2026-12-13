package ask

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	gostore "github.com/coenddt/go-store"
)

//go:embed knowledge.md
var defaultKnowledge string

// Ask validates trusted inputs, builds a schema prompt, then performs at most
// 1+MaxRetries LLM/query rounds. A nil actx is rejected before any LLM call.
func Ask(ctx context.Context, question string, actx *gostore.Context, opts Options) (*Result, error) {
	if strings.TrimSpace(question) == "" {
		return nil, fmt.Errorf("ask(question) 需要非空自然语言问题字符串")
	}
	if actx == nil {
		return nil, fmt.Errorf("ask() 需要服务端构造的用户上下文 ctx；ctx 不进入 LLM 消息")
	}
	if opts.Client == nil {
		return nil, fmt.Errorf("ask() 需要 LLM Client")
	}
	maxRetries := 3
	if opts.MaxRetries != nil {
		maxRetries = *opts.MaxRetries
	}
	if maxRetries < 0 {
		return nil, fmt.Errorf("maxRetries 必须为非负整数，实际: %d", maxRetries)
	}
	if opts.Describer == nil {
		return nil, fmt.Errorf("ask() 需要 Describer")
	}
	if opts.Views == nil {
		return nil, fmt.Errorf("ask() 需要 text2query ViewFactory")
	}
	summary, err := opts.Describer.DescribeForAI(actx)
	if err != nil {
		return nil, err
	}
	knowledge := opts.Knowledge
	if knowledge == "" {
		knowledge = defaultKnowledge
	}
	messages := []Message{
		{Role: "system", Content: buildPrompt(summary, knowledge)},
		{Role: "user", Content: question},
	}
	querier, closeView, err := opts.Views()
	if err != nil {
		return nil, err
	}
	if closeView != nil {
		defer func() { _ = closeView() }()
	}
	attempts := []Attempt{}
	collector := &roundEventCollector{}
	ctx = gostore.WithFeedbackSink(ctx, collector.collect)
	for round := 0; round <= maxRetries; round++ {
		collector.resetRound()
		raw, err := opts.Client(ctx, messages)
		if err != nil {
			return nil, err // LLM transport failures are not query-quality errors.
		}
		attempt := Attempt{LLMRaw: raw}
		gql, params, detail, parseErr := parseOutput(raw)
		if parseErr != nil {
			attempt.Error = detail
			attempts = append(attempts, attempt)
			feedbacks := appendRetry(messages, raw, detail)
			messages = feedbacks
			continue
		}
		attempt.GQL, attempt.Params = gql, params
		data, queryErr := querier.Query(ctx, gql, params, actx)
		if queryErr == nil {
			attempt.Rows = len(data)
			attempts = append(attempts, attempt)
			return &Result{Data: data, Attempts: attempts, Events: collector.snapshotAll()}, nil
		}
		errorDetail := errorFromException(queryErr, collector.roundEvents())
		attempt.Error = errorDetail
		attempts = append(attempts, attempt)
		messages = appendRetry(messages, raw, errorDetail)
	}
	last := attempts[len(attempts)-1].Error
	return nil, &Exhausted{Attempts: attempts, Events: collector.snapshotAll(), Last: last}
}

// roundEventCollector separates the full ask trail from the current query
// round. Parse failures reset the round exactly like Node; LLM callbacks that
// emit feedback before returning also belong to that round until it resets.
type roundEventCollector struct {
	mu    sync.Mutex
	all   []map[string]any
	round []map[string]any
}

func (c *roundEventCollector) collect(_ context.Context, event map[string]any) {
	copied := gostore.CloneFeedbackEvent(event)
	c.mu.Lock()
	c.all = append(c.all, copied)
	c.round = append(c.round, copied)
	c.mu.Unlock()
}

func (c *roundEventCollector) resetRound() {
	c.mu.Lock()
	c.round = nil
	c.mu.Unlock()
}

func (c *roundEventCollector) currentRound() []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]map[string]any, len(c.round))
	if len(c.round) == 0 {
		return []map[string]any{}
	}
	for i, event := range c.round {
		out[i] = gostore.CloneFeedbackEvent(event)
	}
	return out
}

func (c *roundEventCollector) snapshotAll() []map[string]any {
	c.mu.Lock()
	defer c.mu.Unlock()
	out := make([]map[string]any, len(c.all))
	for i, event := range c.all {
		out[i] = gostore.CloneFeedbackEvent(event)
	}
	return out
}

// round is kept separate from currentRound only at call sites where the name
// mirrors Node's roundEvents; it returns detached events.
func (c *roundEventCollector) roundEvents() []map[string]any { return c.currentRound() }

func errorFromException(err error, roundEvents []map[string]any) map[string]any {
	for _, event := range roundEvents {
		if event["type"] == "profile_blocked" {
			return gostore.CloneFeedbackEvent(event)
		}
	}
	var named interface{ ErrorName() string }
	if errors.As(err, &named) && named.ErrorName() == "PermissionError" {
		return map[string]any{"code": "permissionDenied", "message": err.Error()}
	}
	var violation *gostore.ProfileViolation
	if errors.As(err, &violation) {
		return map[string]any{"code": "profileBlocked", "message": err.Error()}
	}
	if errors.As(err, &named) && named.ErrorName() == "ProfileViolation" {
		return map[string]any{"code": "profileBlocked", "message": err.Error()}
	}
	return map[string]any{"code": "planError", "message": err.Error()}
}

func buildPrompt(summary any, knowledge string) string {
	return knowledge + "\n\n## 可用模型摘要（当前用户可见）\n" + jsonText(summary) +
		"\n\n## 输出契约\n只输出一个 JSON 对象：{\"gql\":\"<GQL>\",\"params\":{<参数对象>}}。" +
		"条件值一律使用 @key 参数；禁止解释、Markdown 围栏、额外键和 routeOverride。"
}

func appendRetry(messages []Message, raw string, detail map[string]any) []Message {
	encoded, _ := json.Marshal(map[string]any{"error": detail})
	return append(messages,
		Message{Role: "assistant", Content: raw},
		Message{Role: "user", Content: string(encoded)},
	)
}

// GoStoreViews returns a factory that creates a fresh text2query registry
// snapshot for each attempt. Fresh views observe the latest restored catalog.
func GoStoreViews(store *gostore.Store) ViewFactory {
	return func() (Querier, func() error, error) {
		view, err := store.WithPolicy(map[string]any{"profile": "text2query"})
		if err != nil {
			return nil, nil, err
		}
		return view, view.Close, nil
	}
}
