package gostore

import "context"

// TriggerScope carries write-time facts to the host trigger executor.
type TriggerScope struct {
	Root   map[string]any
	Before map[string]any
	NowMS  int64
	Actx   *Context
}

// TriggerRunner is implemented by go-store/trigger. The write path calls it
// inside the same transaction as the main write.
type TriggerRunner interface {
	RunTriggers(ctx context.Context, steps []map[string]any, scope TriggerScope) error
}
