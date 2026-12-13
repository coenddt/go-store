package endpoint

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coenddt/go-store/cachestatus"
	storeendpoint "github.com/coenddt/store-endpoint-go"
)

func TestEndpointCacheAnnotationTruthfulFallback(t *testing.T) {
	cachestatus.Feedback = func(cachestatus.Event) {}
	defs := []storeendpoint.Definition{{Name: "ok", Method: http.MethodGet, Path: "/-/ok", Handler: func(*http.Request, *storeendpoint.Environment) (any, error) {
		return map[string]any{"ok": true}, nil
	}}}
	var mode string
	mux := http.NewServeMux()
	err := storeendpoint.Mount(mux, storeendpoint.Options{Store: struct{}{}, Endpoints: defs, Cache: Provider{Provider: func(context.Context) (cachestatus.Status, error) {
		switch mode {
		case "hit":
			return cachestatus.HIT, nil
		case "error":
			return "", errors.New("boom")
		default:
			return "INVALID", nil
		}
	}}})
	if err != nil {
		t.Fatal(err)
	}
	handler := mux
	for _, tc := range []struct{ mode, want string }{{"hit", "HIT"}, {"error", "BYPASS"}, {"invalid", "BYPASS"}} {
		mode = tc.mode
		request := httptest.NewRequest(http.MethodGet, "/-/ok", nil)
		response := httptest.NewRecorder()
		handler.ServeHTTP(response, request)
		if response.Header().Get("x-cache") != tc.want {
			t.Fatalf("%s: got %q want %q", tc.mode, response.Header().Get("x-cache"), tc.want)
		}
	}
}
