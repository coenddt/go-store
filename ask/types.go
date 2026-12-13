// Package ask implements natural-language to GQL orchestration. LLM access is
// injected; every generated query runs in an independent text2query core view.
package ask

import (
	"context"

	gostore "github.com/coenddt/go-store"
)

// Message is one chat message. Identity and credentials never enter messages.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// Client is an injected LLM completion function. Transport failures return a
// Go error and are not retried as invalid query output.
type Client func(ctx context.Context, messages []Message) (string, error)

// Describer produces the permission-filtered prompt schema.
type Describer interface {
	DescribeForAI(actx *gostore.Context) (any, error)
}

// Querier is implemented by *gostore.PolicyView.
type Querier interface {
	Query(ctx context.Context, gql string, params map[string]any, actx *gostore.Context) ([]map[string]any, error)
}

// ViewFactory creates an isolated query-profile view and returns its close.
type ViewFactory func() (Querier, func() error, error)

// Options configures Ask.
type Options struct {
	Client    Client
	Describer Describer
	Views     ViewFactory
	// MaxRetries is the number of retries after the first attempt. nil uses
	// the Node/Python default of 3; a pointer to 0 disables retries.
	MaxRetries *int
	Knowledge  string
}

// Int returns a pointer suitable for Options.MaxRetries.
func Int(value int) *int { return &value }

// Attempt records one LLM/query round. Successful rounds never carry Error.
type Attempt struct {
	LLMRaw string         `json:"llmRaw"`
	GQL    string         `json:"gql,omitempty"`
	Params map[string]any `json:"params,omitempty"`
	Rows   int            `json:"rows,omitempty"`
	Error  map[string]any `json:"error,omitempty"`
}

// Result is the successful query and audit trail.
type Result struct {
	Data     []map[string]any `json:"data"`
	Attempts []Attempt        `json:"attempts"`
	Events   []map[string]any `json:"events"`
}

// Exhausted is returned after all query-quality retries fail.
type Exhausted struct {
	Attempts []Attempt
	Events   []map[string]any
	Last     map[string]any
}

func (e *Exhausted) Error() string {
	return "ask() 重试耗尽，不降级、不返回空结果；最后一轮错误: " + jsonText(e.Last)
}
