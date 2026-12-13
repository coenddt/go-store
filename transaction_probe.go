package gostore

import (
	"context"
	"fmt"
)

// TransactionCapability is the three-state deployment probe used by Mongo.
// Unknown means the probe failed or the adapter cannot determine capability;
// it must never be reported as supported.
type TransactionCapability int

const (
	TransactionUnknown TransactionCapability = iota
	TransactionSupported
	TransactionUnsupported
)

// TransactionProber is implemented by adapters that can inspect deployment
// transaction support. Returning Unknown is paired with explicit feedback.
type TransactionProber interface {
	ProbeTransactions(ctx context.Context) (TransactionCapability, error)
}

func (s *Store) probeTransaction(ctx context.Context, name string, source CommandSource) TransactionCapability {
	prober, ok := source.(TransactionProber)
	if !ok {
		return TransactionSupported // no probe contract: preserve explicit BeginTransaction path
	}
	capability, probeErr := prober.ProbeTransactions(ctx)
	if capability == TransactionSupported {
		return capability
	}
	deployment := "unknown"
	code := "mongoTransactionProbeFailed"
	eventType := "mongo_transaction_probe_failed"
	message := fmt.Sprintf("数据源 %s 的事务能力探测失败（按 unknown 处理）", name)
	if capability == TransactionUnsupported {
		deployment = "standalone"
		code = "mongoTransactionUnsupported"
		eventType = "mongo_transaction_unsupported"
		message = fmt.Sprintf("数据源 %s 不支持多文档事务（standalone）：本次作用域按原样执行（非原子）", name)
	} else {
		s.emitTransaction(TransactionEvent{
			Code: code, Type: eventType, Layer: "datasource", Source: name, Deployment: deployment,
			Message: fmt.Sprintf("%s；探测错误：%v", message, probeErr), Hint: "检查 admin hello 命令可达性；探测成功前不得宣称事务原子性",
		})
		// Node emits both probe_failed and unsupported for unknown capability.
		code = "mongoTransactionUnsupported"
		eventType = "mongo_transaction_unsupported"
	}
	s.emitTransaction(TransactionEvent{
		Code: code, Type: eventType, Layer: "datasource", Source: name, Deployment: deployment,
		Message: message, Hint: "将 MongoDB 部署为 replica set 或 sharded cluster；当前作用域不具备多文档原子性",
	})
	return capability
}
