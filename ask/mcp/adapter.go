// Package mcp adapts ask.Ask to store-mcp's Asker port.
package mcp

import (
	"context"

	gostore "github.com/coenddt/go-store"
	"github.com/coenddt/go-store/ask"
	storemcp "github.com/coenddt/store-mcp-go"
)

// Asker executes ask with fixed options. Identity is supplied by MCP's trusted
// AskContext and is never read from tool arguments.
type Asker struct{ Options ask.Options }

// Ask implements storemcp.Asker.
func (a Asker) Ask(ctx context.Context, question string, actx *gostore.Context) (storemcp.AskResult, error) {
	result, err := ask.Ask(ctx, question, actx, a.Options)
	if err != nil {
		return storemcp.AskResult{}, err
	}
	return storemcp.AskResult{Data: result.Data, Attempts: result.Attempts, Events: result.Events}, nil
}

var _ storemcp.Asker = Asker{}
