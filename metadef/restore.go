package metadef

import (
	"context"
	"fmt"
)

// RestoreResult reports total latest-active rows and newly applied versions.
type RestoreResult struct {
	Total   int `json:"total"`
	Applied int `json:"applied"`
}

// Restore loads latest active rows and registers versions not yet applied by
// this Service instance. core.Register replaces an existing same-name schema,
// so a new persisted version is allowed to overwrite the runtime definition.
func (s *Service) Restore(ctx context.Context, query ListQuery) (RestoreResult, error) {
	rows, err := s.Load(ctx, query)
	if err != nil {
		return RestoreResult{}, err
	}
	// Serialize registrar execution and applied-map updates for direct callers;
	// gateway reload has its own outer lock but that is not sufficient here.
	s.mu.Lock()
	defer s.mu.Unlock()
	result := RestoreResult{Total: len(rows)}
	for _, row := range rows {
		key := DefID(query.Tenant, query.Env, row.Name, row.Version)
		if _, applied := s.applied[key]; applied {
			continue
		}
		if err := s.apply(row.Defn); err != nil {
			return result, fmt.Errorf("metadef: restore %s@%d: %w", row.Name, row.Version, err)
		}
		s.applied[key] = struct{}{}
		result.Applied++
	}
	return result, nil
}

// RestoreDefs implements store-gateway's RestoreDefs(tenant, env) error port.
func (s *Service) RestoreDefs(tenant, env string) error {
	_, err := s.Restore(context.Background(), ListQuery{Tenant: tenant, Env: env})
	return err
}

func (s *Service) apply(defn map[string]any) error {
	if s.registrar == nil {
		_, table, _ := tableInfo(s.kind)
		return fmt.Errorf("metadef: %s 未配置 registrar，拒绝声称恢复成功", table)
	}
	return s.registrar(defn)
}

// WorkflowService persists workflow definitions and requires an explicit
// workflow registry function. The function is supplied by the workflow package.
type WorkflowService struct{ *Service }

// NewWorkflowService creates a workflow definition service.
func NewWorkflowService(host Host, registrar Registrar) (*WorkflowService, error) {
	svc, err := NewService(host, KindWorkflow, registrar)
	if err != nil {
		return nil, err
	}
	return &WorkflowService{Service: svc}, nil
}

// PersistWorkflowDef is the workflow-family persistence method.
func (w *WorkflowService) PersistWorkflowDef(ctx context.Context, defn map[string]any, opts Options) (*Row, error) {
	return w.Persist(ctx, defn, opts)
}

// ListWorkflowDefs is the workflow-family listing method.
func (w *WorkflowService) ListWorkflowDefs(ctx context.Context, query ListQuery) ([]Row, error) {
	return w.List(ctx, query)
}

// RollbackWorkflowTo is the workflow-family append-only rollback method.
func (w *WorkflowService) RollbackWorkflowTo(ctx context.Context, query RollbackQuery) (*Row, error) {
	return w.Rollback(ctx, query)
}
