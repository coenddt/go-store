package gostore

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type probeSource struct {
	capability TransactionCapability
	probeErr   error
	begins     int
	executes   int
}

func (p *probeSource) Kind() string { return "mongodb" }
func (p *probeSource) ProbeTransactions(context.Context) (TransactionCapability, error) {
	return p.capability, p.probeErr
}
func (p *probeSource) BeginTransaction(context.Context, string) (SourceTransaction, error) {
	p.begins++
	return nil, errors.New("must not begin for non-atomic capability")
}
func (p *probeSource) ExecuteCommand(context.Context, json.RawMessage) (*SourceResult, error) {
	p.executes++
	return &SourceResult{Docs: []map[string]any{}}, nil
}

func TestRunAtomicSourceMongoUnsupportedIsExplicitNonAtomic(t *testing.T) {
	s := freshStore(t)
	source := &probeSource{capability: TransactionUnsupported}
	if err := s.RegisterSource("mongo", source); err != nil {
		t.Fatal(err)
	}
	var events []TransactionEvent
	s.TransactionFeedback = func(event TransactionEvent) { events = append(events, event) }
	called := false
	err := s.RunAtomicSource(context.Background(), "mongo", func(ctx context.Context) error {
		called = true
		return nil
	})
	if err != nil || !called || source.begins != 0 {
		t.Fatalf("unsupported 应反馈后原样执行: err=%v called=%v begins=%d", err, called, source.begins)
	}
	if len(events) != 1 || events[0].Code != "mongoTransactionUnsupported" || events[0].Deployment != "standalone" {
		t.Fatalf("反馈契约错误: %+v", events)
	}
}

func TestSessionMongoUnsupportedExecutesCommandOnce(t *testing.T) {
	s := freshStore(t)
	source := &probeSource{capability: TransactionUnsupported}
	_ = s.RegisterSource("mongo", source)
	err := s.Session(context.Background(), func(ctx context.Context) error {
		out, err := s.executeRawCommand(ctx, json.RawMessage(`{"kind":"updateMany","source":"mongo","collection":"user","filter":{},"update":{}}`))
		if err != nil {
			return err
		}
		if out == nil {
			t.Fatal("nil outcome")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if source.executes != 1 || source.begins != 0 {
		t.Fatalf("降级写必须只路由一次且不开事务: executes=%d begins=%d", source.executes, source.begins)
	}
}

func TestRunAtomicSourceMongoUnknownEmitsProbeFailureAndUnsupported(t *testing.T) {
	s := freshStore(t)
	source := &probeSource{capability: TransactionUnknown, probeErr: errors.New("hello denied")}
	_ = s.RegisterSource("mongo", source)
	var events []TransactionEvent
	s.TransactionFeedback = func(event TransactionEvent) { events = append(events, event) }
	if err := s.RunAtomicSource(context.Background(), "mongo", func(context.Context) error { return nil }); err != nil {
		t.Fatal(err)
	}
	if len(events) != 2 || events[0].Code != "mongoTransactionProbeFailed" || events[1].Code != "mongoTransactionUnsupported" {
		t.Fatalf("unknown 必须同时留痕探测失败与非原子降级: %+v", events)
	}
}
