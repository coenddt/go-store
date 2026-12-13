package mongodrivers

import (
	"context"
	"sync"

	gostore "github.com/coenddt/go-store"
	"go.mongodb.org/mongo-driver/v2/bson"
)

type transactionCapabilityCache struct {
	mu    sync.Mutex
	value gostore.TransactionCapability
}

var mongoTransactionCapabilities sync.Map // *mongo.Client -> *transactionCapabilityCache

// ProbeTransactions executes admin.hello and caches only definitive
// supported/unsupported results. Unknown results remain retryable.
func (s *Source) ProbeTransactions(ctx context.Context) (gostore.TransactionCapability, error) {
	cacheAny, _ := mongoTransactionCapabilities.LoadOrStore(s.client, &transactionCapabilityCache{})
	cache := cacheAny.(*transactionCapabilityCache)
	cache.mu.Lock()
	defer cache.mu.Unlock()
	if cache.value == gostore.TransactionSupported || cache.value == gostore.TransactionUnsupported {
		return cache.value, nil
	}
	var hello bson.M
	err := s.client.Database("admin").RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello)
	if err != nil {
		return gostore.TransactionUnknown, err
	}
	setName, _ := hello["setName"].(string)
	msg, _ := hello["msg"].(string)
	if setName != "" || msg == "isdbgrid" {
		cache.value = gostore.TransactionSupported
	} else {
		cache.value = gostore.TransactionUnsupported
	}
	return cache.value, nil
}
