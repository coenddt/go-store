package mongodrivers

import (
	"context"
	"fmt"

	gostore "github.com/coenddt/go-store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Source) insertMany(ctx context.Context, coll *mongo.Collection, cmd map[string]any) (*gostore.SourceResult, error) {
	rawDocs, _ := cmd["docs"].([]any)
	docs := make([]any, 0, len(rawDocs))
	for _, raw := range rawDocs {
		doc := asDocument(raw)
		if doc == nil || doc["_id"] == nil {
			return nil, autoIncrementUnsupported()
		}
		docs = append(docs, doc)
	}
	if upsertByID, _ := cmd["upsertById"].(bool); upsertByID {
		for _, raw := range docs {
			doc := raw.(bson.M)
			opts := options.Replace().SetUpsert(true)
			if _, err := coll.ReplaceOne(ctx, bson.M{"_id": doc["_id"]}, doc, opts); err != nil {
				return nil, err
			}
		}
		return &gostore.SourceResult{InsertedCount: int64(len(docs))}, nil
	}
	if len(docs) == 0 {
		return &gostore.SourceResult{}, nil
	}
	opts := options.InsertMany()
	if _, err := coll.InsertMany(ctx, docs, opts); err != nil {
		return nil, err
	}
	return &gostore.SourceResult{InsertedCount: int64(len(docs))}, nil
}

func (s *Source) findOneAndUpdate(ctx context.Context, coll *mongo.Collection, cmd map[string]any) (*gostore.SourceResult, error) {
	opts := options.FindOneAndUpdate()
	if native, ok := cmd["options"].(map[string]any); ok {
		if upsert, ok := native["upsert"].(bool); ok {
			opts.SetUpsert(upsert)
		}
		if returnDocument, _ := native["returnDocument"].(string); returnDocument == "before" {
			opts.SetReturnDocument(options.Before)
		} else {
			opts.SetReturnDocument(options.After)
		}
		if projection := asDocument(native["projection"]); projection != nil {
			opts.SetProjection(projection)
		}
	}
	var raw bson.Raw
	err := coll.FindOneAndUpdate(ctx, asDocument(cmd["filter"]), asDocument(cmd["update"]), opts).Decode(&raw)
	if err == mongo.ErrNoDocuments {
		return &gostore.SourceResult{}, nil
	}
	if err != nil {
		return nil, err
	}
	doc, err := rawToMap(raw)
	if err != nil {
		return nil, err
	}
	return &gostore.SourceResult{Docs: []map[string]any{doc}}, nil
}

func asDocument(value any) bson.M {
	switch doc := value.(type) {
	case map[string]any:
		return bson.M(doc)
	case bson.M:
		return doc
	default:
		return nil
	}
}

func asPipeline(value any) mongo.Pipeline {
	items, _ := value.([]any)
	pipeline := make(mongo.Pipeline, 0, len(items))
	for _, item := range items {
		if doc := asDocument(item); doc != nil {
			stage := make(bson.D, 0, len(doc))
			for key, child := range doc {
				stage = append(stage, bson.E{Key: key, Value: normalizeBSON(child)})
			}
			pipeline = append(pipeline, stage)
		}
	}
	return pipeline
}

func normalizeBSON(value any) any {
	switch node := value.(type) {
	case map[string]any:
		doc := bson.M{}
		for key, child := range node {
			doc[key] = normalizeBSON(child)
		}
		return doc
	case []any:
		out := make([]any, len(node))
		for i, child := range node {
			out[i] = normalizeBSON(child)
		}
		return out
	default:
		return value
	}
}

func rawToMap(raw bson.Raw) (map[string]any, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	var doc map[string]any
	if err := bson.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("Mongo 文档解码失败: %w", err)
	}
	return doc, nil
}
