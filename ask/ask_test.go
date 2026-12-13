package ask

import (
	"context"
	"errors"
	"strings"
	"testing"

	gostore "github.com/coenddt/go-store"
)

type fakeDescriber struct{}

func (fakeDescriber) DescribeForAI(*gostore.Context) (any, error) {
	return []map[string]any{{"name": "User", "fields": []string{"name"}}}, nil
}

type fakeQuerier struct {
	calls   int
	errs    []error
	onQuery func(ctx context.Context, call int)
	lastCtx context.Context
}

func (q *fakeQuerier) Query(ctx context.Context, _ string, _ map[string]any, _ *gostore.Context) ([]map[string]any, error) {
	index := q.calls
	q.calls++
	q.lastCtx = ctx
	if q.onQuery != nil {
		q.onQuery(ctx, index)
	}
	if index < len(q.errs) && q.errs[index] != nil {
		return nil, q.errs[index]
	}
	return []map[string]any{{"name": "alice"}}, nil
}

func intPtr(value int) *int { return &value }

func testOptions(client Client, querier *fakeQuerier) Options {
	return Options{
		Client: client, Describer: fakeDescriber{}, MaxRetries: intPtr(2),
		Views: func() (Querier, func() error, error) {
			return querier, func() error { return nil }, nil
		},
	}
}

func TestAskRetriesBadJSONThenSucceeds(t *testing.T) {
	round := 0
	var sawIdentity bool
	client := func(_ context.Context, messages []Message) (string, error) {
		round++
		if len(messages) > 2 && strings.Contains(messages[0].Content, "userId") {
			sawIdentity = true
		}
		if round == 1 {
			return "```json\n{\"gql\":\"User{_id}\"}\n```", nil
		}
		return `{"gql":"User($condition:@c0){_id,name}","params":{"c0":{"name":"alice"}}}`, nil
	}
	querier := &fakeQuerier{}
	result, err := Ask(context.Background(), "谁是 alice", &gostore.Context{UserID: "u1"}, testOptions(client, querier))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Data) != 1 || len(result.Attempts) != 2 || result.Attempts[0].Error == nil || result.Attempts[1].Error != nil {
		t.Fatalf("result=%+v", result)
	}
	if sawIdentity {
		t.Fatal("userId leaked into LLM prompt")
	}
}

func TestAskExhaustedKeepsAllAttempts(t *testing.T) {
	client := func(context.Context, []Message) (string, error) { return `{"gql":"","params":{}}`, nil }
	_, err := Ask(context.Background(), "q", &gostore.Context{}, testOptions(client, &fakeQuerier{}))
	var exhausted *Exhausted
	if !errors.As(err, &exhausted) || len(exhausted.Attempts) != 3 {
		t.Fatalf("err=%v", err)
	}
}

func TestAskCollectsScopedFeedbackAcrossRounds(t *testing.T) {
	client := func(context.Context, []Message) (string, error) {
		return `{"gql":"User{_id}","params":{}}`, nil
	}
	querier := &fakeQuerier{errs: []error{errors.New("blocked"), nil}}
	querier.onQuery = func(ctx context.Context, call int) {
		if call != 0 {
			return
		}
		store, err := gostore.Open("sqlite::memory:")
		if err != nil {
			t.Fatal(err)
		}
		defer store.Close()
		store.EmitFeedback(ctx, map[string]any{
			"type": "profile_blocked", "code": "profileBlocked", "message": "blocked by test",
		})
	}
	result, err := Ask(context.Background(), "q", &gostore.Context{}, testOptions(client, querier))
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Events) != 1 || result.Events[0]["type"] != "profile_blocked" {
		t.Fatalf("events=%+v", result.Events)
	}
	if result.Attempts[0].Error["message"] != "blocked by test" {
		t.Fatalf("first error must preserve original event: %+v", result.Attempts[0].Error)
	}
	if result.Attempts[1].Error != nil {
		t.Fatalf("successful attempt carried error: %+v", result.Attempts[1])
	}
}

func TestAskExhaustedEventsAndEmptySuccessEvents(t *testing.T) {
	client := func(context.Context, []Message) (string, error) {
		return `{"gql":"User{_id}","params":{}}`, nil
	}
	querier := &fakeQuerier{errs: []error{errors.New("denied")}}
	opts := testOptions(client, querier)
	opts.MaxRetries = intPtr(0)
	_, err := Ask(context.Background(), "q", &gostore.Context{}, opts)
	var exhausted *Exhausted
	if !errors.As(err, &exhausted) || len(exhausted.Events) != 0 || exhausted.Last["code"] != "planError" {
		t.Fatalf("err=%#v", err)
	}
	if exhausted.Events == nil {
		t.Fatal("events must serialize as [] not null")
	}
}

func TestAskLLMTransportErrorNotRetried(t *testing.T) {
	calls := 0
	client := func(context.Context, []Message) (string, error) {
		calls++
		return "", errors.New("network down")
	}
	_, err := Ask(context.Background(), "q", &gostore.Context{}, testOptions(client, &fakeQuerier{}))
	if err == nil || err.Error() != "network down" || calls != 1 {
		t.Fatalf("err=%v calls=%d", err, calls)
	}
}

func TestAskFailsClosedBeforeLLMAndValidatesRetries(t *testing.T) {
	called := false
	client := func(context.Context, []Message) (string, error) { called = true; return "{}", nil }
	if _, err := Ask(context.Background(), "q", nil, testOptions(client, &fakeQuerier{})); err == nil {
		t.Fatal("nil context must be rejected")
	}
	if called {
		t.Fatal("LLM must not be called for nil context")
	}
	opts := testOptions(client, &fakeQuerier{})
	opts.MaxRetries = intPtr(-1)
	if _, err := Ask(context.Background(), "q", &gostore.Context{}, opts); err == nil {
		t.Fatal("negative retries must fail")
	}
}
