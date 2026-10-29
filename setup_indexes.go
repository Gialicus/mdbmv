package mdbmv

import (
	"context"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

type requiredIndex struct {
	name   string
	keys   bson.D
	unique bool
}

func requiredIndexes(name string) []requiredIndex {
	indexes := []requiredIndex{{"_id_", bson.D{{Key: "_id", Value: 1}}, true}}
	switch name {
	case resumesCollection:
		indexes = append(indexes, requiredIndex{"_mv_resume_view_coll_unique", bson.D{{Key: "viewName", Value: 1}, {Key: "collection", Value: 1}}, true})
	case deadLettersCollection:
		indexes = append(indexes,
			requiredIndex{"_mv_deadletter_unique", bson.D{{Key: "viewName", Value: 1}, {Key: "collection", Value: 1}, {Key: "failureEpisode", Value: 1}}, true},
			requiredIndex{"_mv_deadletter_unresolved", bson.D{{Key: "viewName", Value: 1}, {Key: "resolved", Value: 1}}, false})
	}
	return indexes
}

func matchingKeys(raw bson.Raw, keys bson.D) bool {
	elems, err := raw.Elements()
	if err != nil || len(elems) != len(keys) {
		return false
	}
	for i, e := range elems {
		if e.Key() != keys[i].Key {
			return false
		}
		n, ok := e.Value().AsInt64OK()
		if !ok || n != 1 {
			return false
		}
	}
	return true
}

func simpleCollation(raw bson.RawValue) bool {
	if raw.Type == 0 {
		return true
	}
	doc, ok := raw.DocumentOK()
	if !ok {
		return false
	}
	locale, ok := doc.Lookup("locale").StringValueOK()
	return ok && locale == "simple"
}

func (s *setupDatabase) checkIndexes(ctx context.Context, name string) (map[string]bool, error) {
	found := map[string]bool{}
	err := s.operation(ctx, func(ctx context.Context) error {
		cursor, err := s.db.Collection(name).Indexes().List(ctx, options.ListIndexes().SetBatchSize(1))
		if err != nil {
			return err
		}
		defer s.closeCursor(cursor)
		for cursor.Next(ctx) {
			r := cursor.Current
			indexName, ok := r.Lookup("name").StringValueOK()
			if !ok {
				return setupError(IndexConflict, "malformed index metadata", nil)
			}
			keys, ok := r.Lookup("key").DocumentOK()
			if !ok {
				return setupError(IndexConflict, "malformed index keys", nil)
			}
			unique, _ := r.Lookup("unique").BooleanOK()
			sparse, _ := r.Lookup("sparse").BooleanOK()
			invalidOptions := sparse || r.Lookup("partialFilterExpression").Type != 0 || r.Lookup("expireAfterSeconds").Type != 0 || !simpleCollation(r.Lookup("collation"))
			matched := false
			for _, required := range requiredIndexes(name) {
				sameKeys := matchingKeys(keys, required.keys)
				sameOptions := !invalidOptions && (indexName == "_id_" || unique == required.unique)
				if indexName == required.name || (sameKeys && sameOptions) {
					if indexName != required.name || !sameKeys || !sameOptions {
						return setupError(IndexConflict, "required index conflicts: "+name+"/"+indexName, nil)
					}
					found[required.name] = true
					matched = true
					break
				}
			}
			if !matched && (unique || r.Lookup("expireAfterSeconds").Type != 0) {
				return setupError(UnsupportedDeployment, "unsupported unique or TTL index: "+name+"/"+indexName, nil)
			}
		}
		if err = cursor.Err(); err != nil {
			return err
		}
		if !found["_id_"] {
			return setupError(IndexConflict, "automatic _id_ index is missing: "+name, nil)
		}
		return nil
	})
	if err != nil {
		return nil, preserveSetupError(err, "cannot inspect indexes")
	}
	return found, nil
}

func preserveSetupError(err error, message string) error {
	if _, ok := err.(*Error); ok {
		return err
	}
	return setupError(SetupFailed, message, err)
}

func (s *setupDatabase) createStructures(ctx context.Context, names []string) error {
	for _, name := range names {
		err := s.operation(ctx, func(ctx context.Context) error {
			return s.db.CreateCollection(ctx, name, options.CreateCollection().SetCollation(&options.Collation{Locale: "simple"}))
		})
		if err != nil {
			command, ok := err.(mongo.CommandError)
			if !ok || command.Code != 48 {
				return setupError(SetupFailed, "cannot create collection", err)
			}
		}
		if _, err = s.collection(ctx, name, true, true); err != nil {
			return err
		}
		found, err := s.checkIndexes(ctx, name)
		if err != nil {
			return err
		}
		for _, index := range requiredIndexes(name) {
			if found[index.name] {
				continue
			}
			err = s.operation(ctx, func(ctx context.Context) error {
				_, e := s.db.Collection(name).Indexes().CreateOne(ctx, mongo.IndexModel{Keys: index.keys, Options: options.Index().SetName(index.name).SetUnique(index.unique).SetCollation(&options.Collation{Locale: "simple"})})
				return e
			})
			if err != nil {
				if server, ok := err.(mongo.ServerError); ok && (server.HasErrorCode(85) || server.HasErrorCode(86)) {
					return setupError(IndexConflict, "required index creation conflicts", err)
				}
				return setupError(SetupFailed, "cannot create index", err)
			}
		}
		if _, err = s.checkIndexes(ctx, name); err != nil {
			return err
		}
	}
	return nil
}
