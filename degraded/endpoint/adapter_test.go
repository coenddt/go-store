package endpoint

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/coenddt/go-store/degraded"
	storeendpoint "github.com/coenddt/store-endpoint-go"
)

func TestDegradedHeaderIsRequestScopedAndSetBeforeWrite(t *testing.T) {
	oldSink := degraded.Sink
	degraded.Sink = func(degraded.Event) {}
	defer func() { degraded.Sink = oldSink }()
	handler := func(r *http.Request, _ *storeendpoint.Environment) (any, error) {
		if r.URL.Query().Get("fallback") == "1" {
			degraded.Record(r.Context(), degraded.Event{"code": "testFallback", "message": "injected"})
		}
		return map[string]any{"ok": true}, nil
	}
	mux := http.NewServeMux()
	err := storeendpoint.Mount(mux, storeendpoint.Options{
		Store: struct{}{}, Degraded: Scope{},
		Endpoints: []storeendpoint.Definition{{Name: "x", Method: "GET", Path: "/-/x", Handler: handler}},
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct{ query, want string }{{"fallback=1", "true"}, {"fallback=0", "false"}} {
		req := httptest.NewRequest(http.MethodGet, "/-/x?"+tc.query, nil)
		rec := httptest.NewRecorder()
		mux.ServeHTTP(rec, req)
		if rec.Code != 200 || rec.Header().Get("x-store-degraded") != tc.want {
			t.Fatalf("%s status=%d degraded=%q body=%s", tc.query, rec.Code, rec.Header().Get("x-store-degraded"), rec.Body.String())
		}
	}
}

func TestConcurrentRequestsDoNotShareDegradation(t *testing.T) {
	oldSink := degraded.Sink
	degraded.Sink = func(degraded.Event) {}
	defer func() { degraded.Sink = oldSink }()
	statuses := make(chan bool, 2)
	for i := 0; i < 2; i++ {
		go func(degrade bool) {
			status, _ := degraded.WithRequest(context.Background(), func(ctx context.Context) error {
				if degrade {
					degraded.Record(ctx, degraded.Event{"code": "x"})
				}
				statuses <- degraded.StatusOf(ctx).Degraded
				return nil
			})
			statuses <- status.Degraded
		}(i == 0)
	}
	for i := 0; i < 4; i++ {
		<-statuses
	}
}
