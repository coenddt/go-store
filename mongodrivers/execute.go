package mongodrivers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"

	gostore "github.com/coenddt/go-store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// ExecuteCommand translates and executes one core-planned command.
func (s *Source) ExecuteCommand(ctx context.Context, raw json.RawMessage) (*gostore.SourceResult, error) {
	logical, err := decodeCommand(raw)
	if err != nil {
		return nil, err
	}
	logicalCollection, _ := logical["collection"].(string)
	translated, err := s.store.ToMongoCommand(raw)
	if err != nil {
		return nil, err
	}
	cmd := explicitNulls(translated)
	collection, err := s.collection(cmd)
	if err != nil {
		return nil, err
	}
	if session := sessionFrom(ctx); session != nil {
		ctx = mongo.NewSessionContext(ctx, session)
	}
	result, err := s.dispatch(ctx, collection, cmd)
	if err != nil {
		return nil, err
	}
	if result != nil {
		for i, doc := range result.Docs {
			mapped := s.store.FromMongoResult(logicalCollection, doc)
			if object, ok := mapped.(map[string]any); ok {
				result.Docs[i] = object
			}
		}
	}
	return result, nil
}

func decodeCommand(raw json.RawMessage) (map[string]any, error) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var cmd map[string]any
	if err := decoder.Decode(&cmd); err != nil {
		return nil, fmt.Errorf("Mongo 命令解析失败: %w", err)
	}
	return cmd, nil
}

func (s *Source) dispatch(ctx context.Context, coll *mongo.Collection, cmd map[string]any) (*gostore.SourceResult, error) {
	kind, _ := cmd["kind"].(string)
	switch kind {
	case "find":
		filter := asDocument(cmd["filter"])
		opts := options.Find()
		if projection := asDocument(cmd["projection"]); projection != nil {
			opts.SetProjection(projection)
		}
		cursor, err := coll.Find(ctx, filter, opts)
		if err != nil {
			return nil, err
		}
		docs, err := decodeDocuments(ctx, cursor)
		return &gostore.SourceResult{Docs: docs}, err
	case "aggregate":
		pipeline := asPipeline(cmd["pipeline"])
		opts := options.Aggregate()
		cursor, err := coll.Aggregate(ctx, pipeline, opts)
		if err != nil {
			return nil, err
		}
		docs, err := decodeDocuments(ctx, cursor)
		return &gostore.SourceResult{Docs: docs}, err
	case "countDocuments":
		opts := options.Count()
		count, err := coll.CountDocuments(ctx, asDocument(cmd["filter"]), opts)
		return &gostore.SourceResult{Scalar: count}, err
	case "findOne":
		opts := options.FindOne()
		if projection := asDocument(cmd["projection"]); projection != nil {
			opts.SetProjection(projection)
		}
		var rawDoc bson.Raw
		err := coll.FindOne(ctx, asDocument(cmd["filter"]), opts).Decode(&rawDoc)
		if err == mongo.ErrNoDocuments {
			return &gostore.SourceResult{}, nil
		}
		if err != nil {
			return nil, err
		}
		doc, err := rawToMap(rawDoc)
		return &gostore.SourceResult{Docs: []map[string]any{doc}}, err
	case "insertOne":
		doc := asDocument(cmd["doc"])
		if doc == nil || doc["_id"] == nil {
			return nil, autoIncrementUnsupported()
		}
		opts := options.InsertOne()
		if _, err := coll.InsertOne(ctx, doc, opts); err != nil {
			return nil, err
		}
		return &gostore.SourceResult{Docs: []map[string]any{doc}}, nil
	case "insertMany":
		return s.insertMany(ctx, coll, cmd)
	case "findOneAndUpdate":
		return s.findOneAndUpdate(ctx, coll, cmd)
	case "updateMany":
		opts := options.UpdateMany()
		out, err := coll.UpdateMany(ctx, asDocument(cmd["filter"]), asDocument(cmd["update"]), opts)
		if err != nil {
			return nil, err
		}
		return &gostore.SourceResult{ModifiedCount: out.ModifiedCount}, nil
	case "deleteMany":
		opts := options.DeleteMany()
		out, err := coll.DeleteMany(ctx, asDocument(cmd["filter"]), opts)
		if err != nil {
			return nil, err
		}
		return &gostore.SourceResult{DeletedCount: out.DeletedCount}, nil
	case "claim", "compareAndSet":
		return nil, fmt.Errorf("PushdownUnsupported: claim/compareAndSet 仅 SQL 源支持（MongoDB 无行锁等价物）；请使用 SQL 源")
	default:
		return nil, fmt.Errorf("未支持的 Mongo 命令: %q", kind)
	}
}

// ExecuteNative runs a raw pipeline. Unlike ExecuteCommand it does not rename
// fields or map returned documents back to the logical schema.
func (s *Source) ExecuteNative(ctx context.Context, collection string, pipeline []any, nativeOptions map[string]any) (*gostore.SourceResult, error) {
	if collection == "" {
		return nil, fmt.Errorf("ExecuteNative 需要非空 collection")
	}
	if session := sessionFrom(ctx); session != nil {
		ctx = mongo.NewSessionContext(ctx, session)
	}
	coll, err := s.collection(map[string]any{"collection": collection})
	if err != nil {
		return nil, err
	}
	opts := options.Aggregate()
	for key, value := range nativeOptions {
		switch key {
		case "allowDiskUse":
			allowed, ok := value.(bool)
			if !ok {
				return nil, fmt.Errorf("native option allowDiskUse 必须是 bool")
			}
			opts.SetAllowDiskUse(allowed)
		case "batchSize":
			size, ok := integerOption(value)
			if !ok || size < 0 {
				return nil, fmt.Errorf("native option batchSize 必须是非负整数")
			}
			opts.SetBatchSize(int32(size))
		default:
			return nil, fmt.Errorf("NATIVE_OPTION_UNSUPPORTED: Go Mongo 适配器尚未映射选项 %q；拒绝静默忽略", key)
		}
	}
	cursor, err := coll.Aggregate(ctx, asPipeline(pipeline), opts)
	if err != nil {
		return nil, err
	}
	docs, err := decodeDocuments(ctx, cursor)
	return &gostore.SourceResult{Docs: docs}, err
}

func integerOption(value any) (int64, bool) {
	switch number := value.(type) {
	case int:
		return int64(number), true
	case int32:
		return int64(number), true
	case int64:
		return number, true
	case float64:
		return int64(number), float64(int64(number)) == number
	case json.Number:
		i, err := number.Int64()
		return i, err == nil
	default:
		return 0, false
	}
}

func autoIncrementUnsupported() error {
	return fmt.Errorf("AUTOINCREMENT_NOT_SUPPORTED: MongoDB 后端无自增语义（禁止 ObjectId 顶替）；请显式提供 _id 或使用 SQL 数据源")
}
