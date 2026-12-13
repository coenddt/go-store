// Package metadef wires versioned workflow definitions into the runner and
// gateway reload without making gateway depend on the workflow engine.
package metadef

import (
	"context"
	"fmt"

	"github.com/coenddt/go-store/metadef"
	"github.com/coenddt/go-store/workflow"
)

// NewService creates the workflow definition service with runner.Replace as
// its registrar. Replacement accepts a new version of the same workflow name.
func NewService(host metadef.Host, runner *workflow.Runner) (*metadef.WorkflowService, error) {
	if runner == nil {
		return nil, fmt.Errorf("workflow/metadef: runner 必填")
	}
	return metadef.NewWorkflowService(host, runner.Replace)
}

// RestoreLatest loads and applies all latest active workflows.
func RestoreLatest(ctx context.Context, svc *metadef.WorkflowService, tenant, env string) error {
	if svc == nil {
		return fmt.Errorf("workflow/metadef: service 必填")
	}
	_, err := svc.Restore(ctx, metadef.ListQuery{Tenant: tenant, Env: env})
	return err
}
