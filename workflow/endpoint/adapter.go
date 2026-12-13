// Package endpoint adapts workflow.Runner to store-endpoint's WorkflowRunner.
package endpoint

import (
	"context"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/workflow"
	storeendpoint "github.com/coenddt/store-endpoint-go"
)

// Runner wraps a workflow runner and exposes the HTTP port.
type Runner struct{ Inner *workflow.Runner }

// RunWorkflow implements storeendpoint.WorkflowRunner.
func (r Runner) RunWorkflow(ctx context.Context, name string, input any, actx *gostore.Context) (*storeendpoint.WorkflowDoc, error) {
	doc, err := r.Inner.Run(ctx, name, input, workflow.RunOptions{}, actx)
	if err != nil {
		return nil, err
	}
	return &storeendpoint.WorkflowDoc{ID: doc.ID, Status: doc.Status, Error: doc.Error, Raw: doc.Raw}, nil
}

var _ storeendpoint.WorkflowRunner = Runner{}
