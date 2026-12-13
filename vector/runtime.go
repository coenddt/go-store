package vector

import (
	"context"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/degraded"
)

// Scanner implements gostore.VectorScanner for SQL backends that use exact
// application-side scan. PostgreSQL with a filter follows the same conservative
// path; filterless pgvector remains native and never reaches this hook.
type Scanner struct {
	Backend string
	Events  bool
	Store   *gostore.Store
}

// WithStore binds degradation feedback to the querying Store.
func (s Scanner) WithStore(st *gostore.Store) gostore.VectorScanner {
	s.Store = st
	return s
}

// ScanVector implements gostore.VectorScanner.
func (s Scanner) ScanVector(ctx context.Context, command map[string]any, execCandidate func(context.Context, map[string]any) ([]map[string]any, error)) ([]map[string]any, error) {
	if s.Events {
		event := map[string]any{
			"type": "vector_degraded", "code": "vectorDegraded", "layer": "datasource",
			"backend": s.Backend, "field": vectorPath(command),
			"message": "数据源 " + s.Backend + " 本次按应用层精确检索（结果已按 _score 降序）",
			"hint":    "需要原生 TopK 与更低延迟请改用 postgres(pgvector) 或 MongoDB Atlas（索引声明 options.indexName）",
		}
		if s.Store != nil {
			s.Store.MarkDegraded(ctx, event)
		} else {
			degraded.Record(ctx, degraded.Event(event))
		}
	}
	return Scan(ctx, command, execCandidate, LocalEval, MaxScanRows)
}

func vectorPath(command map[string]any) string {
	pipeline, _ := command["pipeline"].([]any)
	if len(pipeline) == 0 {
		return ""
	}
	stage, _ := pipeline[0].(map[string]any)
	spec, _ := stage["$vectorSearch"].(map[string]any)
	path, _ := spec["path"].(string)
	return path
}

func init() {
	gostore.RegisterVectorScannerFactory(func(backend string) gostore.VectorScanner {
		switch backend {
		case "sqlite", "mysql", "postgres":
			return Scanner{Backend: backend, Events: true}
		default:
			return nil
		}
	})
}
