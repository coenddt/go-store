package mongodrivers

import (
	"context"
	"errors"
	"fmt"

	"github.com/coenddt/go-store"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

func (s *Source) ListIndexNames(ctx context.Context, collection, database string) ([]string, error) {
	db := s.client.Database(s.database)
	if database != "" {
		db = s.client.Database(database)
	}
	cursor, err := db.Collection(collection).Indexes().List(ctx)
	if err != nil {
		if isNamespaceNotFound(err) {
			return nil, nil
		}
		return nil, err
	}
	var indexes []bson.M
	if err := cursor.All(ctx, &indexes); err != nil {
		return nil, err
	}
	names := make([]string, 0, len(indexes))
	for _, index := range indexes {
		if name, ok := index["name"].(string); ok {
			names = append(names, name)
		}
	}
	return names, nil
}

func (s *Source) CreateIndex(ctx context.Context, collection, database string, keys []gostore.IndexKey, raw map[string]any) error {
	db := s.client.Database(s.database)
	if database != "" {
		db = s.client.Database(database)
	}
	document := bson.D{}
	for _, key := range keys {
		direction, ok := indexDirection(key.Value)
		if !ok {
			return fmt.Errorf("MONGO_INDEX_KEY_UNSUPPORTED: 字段 %s 的方向 %#v 不受支持", key.Field, key.Value)
		}
		document = append(document, bson.E{Key: key.Field, Value: direction})
	}
	opts, err := indexOptions(raw)
	if err != nil {
		return err
	}
	model := mongo.IndexModel{Keys: document, Options: opts}
	_, err = db.Collection(collection).Indexes().CreateOne(ctx, model)
	return err
}

func isNamespaceNotFound(err error) bool {
	var serverErr mongo.ServerError
	return errors.As(err, &serverErr) && serverErr.HasErrorCode(26)
}

func indexOptions(raw map[string]any) (*options.IndexOptionsBuilder, error) {
	opts := options.Index()
	for key, value := range raw {
		var err error
		switch key {
		case "name":
			if text, ok := value.(string); !ok {
				err = fmt.Errorf("name 必须是 string")
			} else {
				opts = opts.SetName(text)
			}
		case "unique":
			if v, ok := value.(bool); ok {
				opts = opts.SetUnique(v)
			} else {
				err = fmt.Errorf("unique 必须是 bool")
			}
		case "sparse":
			if v, ok := value.(bool); ok {
				opts = opts.SetSparse(v)
			} else {
				err = fmt.Errorf("sparse 必须是 bool")
			}
		case "expireAfterSeconds":
			if v, ok := indexInt32(value); ok {
				opts = opts.SetExpireAfterSeconds(v)
			} else {
				err = fmt.Errorf("expireAfterSeconds 必须是 int32")
			}
		case "min":
			if v, ok := indexNumber(value); ok {
				opts = opts.SetMin(v)
			} else {
				err = fmt.Errorf("min 必须是 number")
			}
		case "max":
			if v, ok := indexNumber(value); ok {
				opts = opts.SetMax(v)
			} else {
				err = fmt.Errorf("max 必须是 number")
			}
		case "bucketSize":
			if v, ok := indexInt32(value); ok {
				opts = opts.SetBucketSize(v)
			} else {
				err = fmt.Errorf("bucketSize 必须是 int32")
			}
		case "defaultLanguage":
			if v, ok := value.(string); ok {
				opts = opts.SetDefaultLanguage(v)
			} else {
				err = fmt.Errorf("defaultLanguage 必须是 string")
			}
		case "languageOverride":
			if v, ok := value.(string); ok {
				opts = opts.SetLanguageOverride(v)
			} else {
				err = fmt.Errorf("languageOverride 必须是 string")
			}
		case "wildcardProjection", "partialFilterExpression":
			doc, convertErr := toBson(value)
			if convertErr != nil {
				err = convertErr
			} else if key == "wildcardProjection" {
				opts = opts.SetWildcardProjection(doc)
			} else {
				opts = opts.SetPartialFilterExpression(doc)
			}
		case "collation":
			collation, convertErr := parseCollation(value)
			if convertErr != nil {
				err = convertErr
			} else {
				opts = opts.SetCollation(collation)
			}
		case "weights":
			doc, convertErr := toBson(value)
			if convertErr != nil {
				err = convertErr
			} else {
				opts = opts.SetWeights(doc)
			}
		case "textIndexVersion":
			if v, ok := indexInt32(value); ok {
				opts = opts.SetTextVersion(v)
			} else {
				err = fmt.Errorf("textIndexVersion 必须是 int32")
			}
		case "2dsphereIndexVersion":
			if v, ok := indexInt32(value); ok {
				opts = opts.SetSphereVersion(v)
			} else {
				err = fmt.Errorf("2dsphereIndexVersion 必须是 int32")
			}
		case "bits":
			if v, ok := indexInt32(value); ok {
				opts = opts.SetBits(v)
			} else {
				err = fmt.Errorf("bits 必须是 int32")
			}
		case "storageEngine":
			doc, convertErr := toBson(value)
			if convertErr != nil {
				err = convertErr
			} else {
				opts = opts.SetStorageEngine(doc)
			}
		default:
			err = fmt.Errorf("MONGO_INDEX_OPTION_UNSUPPORTED: %s", key)
		}
		if err != nil {
			return nil, err
		}
	}
	return opts, nil
}

func toBson(value any) (bson.D, error) {
	data, err := bson.Marshal(value)
	if err != nil {
		return nil, err
	}
	var doc bson.D
	if err := bson.Unmarshal(data, &doc); err != nil {
		return nil, err
	}
	return doc, nil
}

func parseCollation(value any) (*options.Collation, error) {
	doc, err := toBson(value)
	if err != nil {
		return nil, err
	}
	raw, err := bson.Marshal(doc)
	if err != nil {
		return nil, err
	}
	var collation options.Collation
	if err := bson.Unmarshal(raw, &collation); err != nil {
		return nil, err
	}
	return &collation, nil
}
