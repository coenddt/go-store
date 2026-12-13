package endpoint

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/workflow"
	storeendpoint "github.com/coenddt/store-endpoint-go"
)

func TestWorkflowHTTPRunSuccessAndFailure(t *testing.T) {
	store, err := gostore.Open("sqlite::memory:")
	if err != nil {
		t.Skipf("[环境依赖] FFI unavailable: %v", err)
	}
	defer store.Close()
	runner, err := workflow.NewRunner(store, workflow.Options{})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"ok", "bad"} {
		message := "done"
		if name == "bad" {
			message = "boom"
		}
		if err := runner.Register(map[string]any{"name": name, "steps": []any{
			map[string]any{"op": "fail", "message": message, "when": map[string]any{"eq": "{{input.fail}}", "than": true}},
		}}); err != nil {
			t.Fatal(err)
		}
	}
	mux := http.NewServeMux()
	err = storeendpoint.Mount(mux, storeendpoint.Options{
		Store: store, Workflows: Runner{Inner: runner},
		Endpoints: []storeendpoint.Definition{
			{Name: "ok", Method: "POST", Path: "/-/ok", Run: "ok"},
			{Name: "bad", Method: "POST", Path: "/-/bad", Run: "bad"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	rec := serve(mux, "/-/ok", `{"fail":false}`)
	if rec.Code != 200 || rec.Header().Get("x-workflow-run") == "" {
		t.Fatalf("success status=%d headers=%v body=%s", rec.Code, rec.Header(), rec.Body.String())
	}
	rec = serve(mux, "/-/bad", `{"fail":true}`)
	if rec.Code != 422 || !strings.Contains(rec.Body.String(), "WORKFLOW_FAILED") {
		t.Fatalf("failure status=%d body=%s", rec.Code, rec.Body.String())
	}
}

func serve(handler http.Handler, path, body string) *httptest.ResponseRecorder {
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("content-type", "application/json")
	rec := httptest.NewRecorder()
	handler.ServeHTTP(rec, req)
	return rec
}
