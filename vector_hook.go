package gostore

import (
	"context"
	"encoding/json"
	"fmt"
)

// VectorScanner is installed by go-store/vector. It receives the original
// aggregate command and a callback that executes the stripped candidate.
type VectorScanner interface {
	ScanVector(ctx context.Context, command map[string]any, execCandidate func(context.Context, map[string]any) ([]map[string]any, error)) ([]map[string]any, error)
}

// VectorScannerFactory is bound to one Store and backend.
type VectorScannerFactory func(backend string) VectorScanner

type storeAwareVectorScanner interface {
	WithStore(*Store) VectorScanner
}

var vectorScannerFactories []VectorScannerFactory

// RegisterVectorScannerFactory installs the optional vector degradation hook.
// It is safe to call from package init; duplicates are avoided by factory identity
// only when the caller uses a stable package-level function.
func RegisterVectorScannerFactory(factory VectorScannerFactory) {
	if factory == nil {
		return
	}
	vectorScannerFactories = append(vectorScannerFactories, factory)
}

func (s *Store) vectorScanner() VectorScanner {
	for i := len(vectorScannerFactories) - 1; i >= 0; i-- {
		if scanner := vectorScannerFactories[i](s.backend); scanner != nil {
			return scanner
		}
	}
	return nil
}

// executeAggregateCommand executes one logical command through the normal
// translate/exec path, with optional vector degradation before translation.
func (s *Store) executeAggregateCommand(ctx context.Context, cmd map[string]any) ([]map[string]any, error) {
	if isVectorAggregate(cmd) {
		scanner := s.vectorScanner()
		if scanner == nil {
			return nil, fmt.Errorf("VECTOR_SCANNER_UNAVAILABLE: backend %s 的 $vectorSearch 需要导入并装配 go-store/vector；拒绝执行不完整 SQL", s.backend)
		}
		if aware, ok := scanner.(storeAwareVectorScanner); ok {
			scanner = aware.WithStore(s)
		}
		return scanner.ScanVector(ctx, cmd, s.executeLogicalAggregate)
	}
	return s.executeLogicalAggregate(ctx, cmd)
}

func (s *Store) executeLogicalAggregate(ctx context.Context, cmd map[string]any) ([]map[string]any, error) {
	raw, err := json.Marshal(cmd)
	if err != nil {
		return nil, err
	}
	outcome, err := s.executeRawCommand(ctx, raw)
	if err != nil {
		return nil, err
	}
	return outcome.Docs, nil
}

func isVectorAggregate(cmd map[string]any) bool {
	if cmd["kind"] != "aggregate" {
		return false
	}
	pipeline, ok := cmd["pipeline"].([]any)
	if !ok || len(pipeline) == 0 {
		return false
	}
	stage, ok := pipeline[0].(map[string]any)
	_, ok = stage["$vectorSearch"]
	return ok
}
