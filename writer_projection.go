package mdbmv

import (
	"context"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
)

// Only missing is replaced with null. $ifNull would also destroy BSON undefined.
func selectedFields(fields []string, mapping map[string]string) bson.D {
	out := bson.D{}
	for _, path := range fields {
		value := "$" + path
		missing := bson.D{{Key: "$eq", Value: bson.A{bson.D{{Key: "$type", Value: value}}, "missing"}}}
		out = append(out, bson.E{Key: mappedOutputName(path, mapping), Value: bson.D{{Key: "$cond", Value: bson.A{missing, nil, value}}}})
	}
	return out
}

func (w *Writer) aggregateOne(ctx context.Context, pipeline mongo.Pipeline) (bson.Raw, error) {
	cursor, err := w.store.db.Collection(w.config.Source.Collection).Aggregate(ctx, pipeline, options.Aggregate().SetCollation(binaryCollation()).SetBatchSize(1))
	if err != nil {
		return nil, classifySourceError(err)
	}
	defer func() {
		if w.current != nil && w.current.runtime != nil {
			cleanup, cancel := w.current.cleanupContext()
			defer cancel()
			w.current.cleanupError(cursor.Close(cleanup))
		} else {
			w.store.closeCursor(cursor)
		}
	}()
	if !cursor.Next(ctx) {
		return nil, classifySourceError(cursor.Err())
	}
	return append(bson.Raw(nil), cursor.Current...), nil
}

func (w *Writer) materialize(ctx context.Context, id bson.RawValue, resolved *int64) error {
	// Explicit equality keeps embedded BSON IDs opaque to query syntax.
	match := bson.D{{Key: "$match", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$eq", Value: id}}}}}}
	fields := append(bson.D{{Key: "_id", Value: 1}}, selectedFields(w.config.Source.Fields, w.config.Source.FieldMapping)...)
	source, err := w.aggregateOne(ctx, mongo.Pipeline{match, bson.D{{Key: "$project", Value: fields}}})
	if err != nil {
		return err
	}
	var projection bson.D
	if source != nil {
		// Copy raw selected values instead of decoding through host numeric types.
		projection = nil
		elements, err := source.Elements()
		if err != nil {
			return err
		}
		for _, e := range elements {
			projection = append(projection, bson.E{Key: e.Key(), Value: e.Value()})
		}
		for _, lookup := range w.config.Lookups {
			foreignProjection := append(bson.D{{Key: "_id", Value: 0}}, selectedFields(lookup.Fields, lookup.FieldMapping)...)
			foreign := mongo.Pipeline{
				bson.D{{Key: "$match", Value: bson.D{{Key: "_id", Value: bson.D{{Key: "$ne", Value: nil}}}}}},
				bson.D{{Key: "$sort", Value: bson.D{{Key: "_id", Value: 1}}}},
				bson.D{{Key: "$limit", Value: 1}},
				bson.D{{Key: "$project", Value: foreignProjection}},
			}
			// Evaluate each relation independently in the same snapshot. Projecting
			// only its local path before joining avoids retaining large source fields,
			// and no previous alias can overwrite another relation's input path.
			localProjection := bson.D{{Key: lookup.LocalField, Value: 1}}
			if lookup.LocalField != "_id" && !strings.HasPrefix(lookup.LocalField, "_id.") {
				localProjection = append(localProjection, bson.E{Key: "_id", Value: 0})
			}
			joined, err := w.aggregateOne(ctx, mongo.Pipeline{match,
				bson.D{{Key: "$project", Value: localProjection}},
				bson.D{{Key: "$lookup", Value: bson.D{{Key: "from", Value: lookup.Collection}, {Key: "localField", Value: lookup.LocalField}, {Key: "foreignField", Value: "_id"}, {Key: "pipeline", Value: foreign}, {Key: "as", Value: "_mv_join"}}}},
				bson.D{{Key: "$project", Value: bson.D{{Key: "_id", Value: 0}, {Key: "result", Value: bson.D{{Key: "$arrayElemAt", Value: bson.A{"$_mv_join", 0}}}}}}},
			})
			if err != nil {
				return err
			}
			result, ok := joined.Lookup("result").DocumentOK()
			if !ok {
				nulls := bson.D{}
				for _, field := range lookup.Fields {
					nulls = append(nulls, bson.E{Key: mappedOutputName(field, lookup.FieldMapping), Value: nil})
				}
				projection = append(projection, bson.E{Key: lookup.As, Value: nulls})
			} else {
				projection = append(projection, bson.E{Key: lookup.As, Value: result})
			}
		}
	}
	// Check the final document before any output mutation. This attributes size
	// failure to the projection, rather than to an internal command envelope.
	if source != nil {
		raw, marshalErr := bson.Marshal(projection)
		if marshalErr != nil {
			return setupError(StateMismatch, "driver could not preserve projected BSON", marshalErr)
		}
		if len(raw) > 16<<20 {
			return &documentFailure{class: "ProjectionTooLarge"}
		}
	}
	output := w.store.db.Collection(w.config.ViewName)
	// Delete + insert also handles a database-equivalent old numeric _id whose
	// raw representation differs from the current source's immutable _id.
	if _, err = output.DeleteOne(ctx, bson.D{{Key: "_id", Value: bson.D{{Key: "$eq", Value: id}}}}, options.DeleteOne().SetCollation(binaryCollation())); err != nil {
		return classifyInternalError(err)
	}
	if source != nil {
		if _, err = output.InsertOne(ctx, projection); err != nil {
			return classifyInternalError(err)
		}
	}
	result, err := w.store.db.Collection(deadLettersCollection).UpdateMany(ctx, bson.D{{Key: "viewName", Value: w.config.ViewName}, {Key: "sourceId", Value: bson.D{{Key: "$eq", Value: id}}}, {Key: "resolved", Value: false}}, mongo.Pipeline{bson.D{{Key: "$set", Value: bson.D{{Key: "resolved", Value: true}, {Key: "resolvedAt", Value: "$$NOW"}}}}}, options.UpdateMany().SetCollation(binaryCollation()))
	if err == nil {
		*resolved += result.ModifiedCount
	}
	return classifyInternalError(err)
}
