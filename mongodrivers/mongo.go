// Package mongodrivers implements go-store's MongoDB command source using the
// official mongo-driver v2. The root module never imports this package.
package mongodrivers

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Source executes core-planned commands against MongoDB. Store is used only
// for schema naming and result mapping; it never plans a second time.
type Source struct {
	client   *mongo.Client
	database string
	store    *gostore.Store
	feedback func(gostore.TransactionEvent)
}

// New creates a source from an already connected client and default database.
func New(store *gostore.Store, client *mongo.Client, database string) (*Source, error) {
	if store == nil || client == nil || database == "" {
		return nil, fmt.Errorf("mongodrivers.New 需要非 nil store/client 和非空 database")
	}
	return &Source{store: store, client: client, database: database}, nil
}

// Connect opens a client and verifies connectivity with Ping.
func Connect(ctx context.Context, store *gostore.Store, uri, database string) (*Source, error) {
	if uri == "" {
		return nil, fmt.Errorf("MONGO_URI_REQUIRED: 未配置 MongoDB URI；禁止尝试隐式本机连接")
	}
	client, err := mongo.Connect(options.Client().ApplyURI(uri))
	if err != nil {
		return nil, fmt.Errorf("MongoDB 连接失败: %w", err)
	}
	if err := client.Ping(ctx, nil); err != nil {
		_ = client.Disconnect(context.Background())
		return nil, fmt.Errorf("MongoDB Ping 失败: %w", err)
	}
	return New(store, client, database)
}

// Close disconnects the underlying client.
func (s *Source) Close(ctx context.Context) error {
	return s.client.Disconnect(ctx)
}

func (s *Source) Kind() string { return "mongodb" }

type sessionKey struct{}

// BindTransaction attaches the active session to one command execution context.
func (s *Source) BindTransaction(ctx context.Context, tx gostore.SourceTransaction) context.Context {
	mongoTx, ok := tx.(*Transaction)
	if !ok {
		return ctx
	}
	return context.WithValue(ctx, sessionKey{}, mongoTx.session)
}

// BeginTransaction starts a session and transaction. Deployment capability is
// verified by the server; errors are surfaced instead of silently running
// non-atomically. Standalone deployments must use an explicit non-atomic path.
func (s *Source) BeginTransaction(ctx context.Context, _ string) (gostore.SourceTransaction, error) {
	session, err := s.client.StartSession()
	if err != nil {
		return nil, fmt.Errorf("Mongo StartSession 失败: %w", err)
	}
	if err := session.StartTransaction(); err != nil {
		session.EndSession(context.Background())
		return nil, fmt.Errorf("Mongo StartTransaction 失败: %w", err)
	}
	return &Transaction{session: session}, nil
}

// Transaction wraps a Mongo session transaction.
type Transaction struct {
	session *mongo.Session
	done    bool
}

func (t *Transaction) Commit(ctx context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	return t.session.CommitTransaction(ctx)
}

func (t *Transaction) Rollback(ctx context.Context) error {
	if t.done {
		return nil
	}
	t.done = true
	return t.session.AbortTransaction(ctx)
}

func (t *Transaction) Release() {
	t.session.EndSession(context.Background())
}

func (s *Source) collection(cmd map[string]any) (*mongo.Collection, error) {
	if schemaName, _ := cmd["schema"].(string); schemaName != "" {
		return nil, fmt.Errorf("MONGO_SCHEMA_UNSUPPORTED: MongoDB 不支持 PostgreSQL schema 落点 %q", schemaName)
	}
	database := s.database
	if value, ok := cmd["database"].(string); ok && value != "" {
		database = value
	}
	physical, _ := cmd["collection"].(string)
	return s.client.Database(database).Collection(physical), nil
}

func sessionFrom(ctx context.Context) *mongo.Session {
	session, _ := ctx.Value(sessionKey{}).(*mongo.Session)
	return session
}

func decodeDocuments(ctx context.Context, cursor *mongo.Cursor) ([]map[string]any, error) {
	var docs []map[string]any
	if err := cursor.All(ctx, &docs); err != nil {
		return nil, err
	}
	return docs, nil
}

func toMap(value any) (map[string]any, error) {
	if value == nil {
		return nil, nil
	}
	raw, err := bson.Marshal(value)
	if err != nil {
		return nil, err
	}
	var out map[string]any
	if err := bson.Unmarshal(raw, &out); err != nil {
		return nil, err
	}
	return out, nil
}
