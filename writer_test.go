package mdbmv_test

import (
	"bytes"
	"context"
	"errors"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"strings"
	"sync"
	"testing"

	"mdbmv"
)

func TestWriterContendersAcquireOnlyOneTenure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			writers := make([]*mdbmv.Writer, 2)
			for i := range writers {
				var err error
				writers[i], err = mdbmv.NewWriter(db, orderConfig()[0])
				if err != nil {
					t.Fatal(err)
				}
			}
			tenures := make([]*mdbmv.Tenure, 2)
			errs := make([]error, 2)
			var wg sync.WaitGroup
			for i := range writers {
				wg.Go(func() { tenures[i], errs[i] = writers[i].Acquire(ctx, []string{"first", "second"}[i]) })
			}
			wg.Wait()
			wins := 0
			for i, tenure := range tenures {
				if errs[i] == nil {
					wins++
					if tenure.Fence() != 1 {
						t.Fatalf("first fence = %d", tenure.Fence())
					}
				} else {
					requireCode(t, errs[i], mdbmv.NotLeader)
				}
			}
			if wins != 1 {
				t.Fatalf("got %d leaders, errors %v", wins, errs)
			}
		})
	}
}

func newTestWriter(t *testing.T, db *mongo.Database, config mdbmv.Config) *mdbmv.Writer {
	t.Helper()
	w, err := mdbmv.NewWriter(db, config)
	if err != nil {
		t.Fatal(err)
	}
	return w
}
func acquireTestTenure(t *testing.T, ctx context.Context, w *mdbmv.Writer, holder string) *mdbmv.Tenure {
	t.Helper()
	tenure, err := w.Acquire(ctx, holder)
	if err != nil {
		t.Fatal(err)
	}
	return tenure
}
func readLease(t *testing.T, ctx context.Context, db *mongo.Database) bson.Raw {
	t.Helper()
	var raw bson.Raw
	if err := db.Collection("_mv_leases").FindOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}
func expireLease(t *testing.T, ctx context.Context, db *mongo.Database) {
	t.Helper()
	_, err := db.Collection("_mv_leases").UpdateOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "expiresAt", Value: bson.DateTime(0)}}}})
	if err != nil {
		t.Fatal(err)
	}
}
func TestWriterRenewReleaseAndStaleTenure(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			w := newTestWriter(t, db, orderConfig()[0])
			old := acquireTestTenure(t, ctx, w, "$literal-holder")
			before := readLease(t, ctx, db)
			if err := old.Renew(ctx, mdbmv.LeaseSummary{Ready: true, WorkPending: true, ProgressExpected: true}); err != nil {
				t.Fatal(err)
			}
			renewed := readLease(t, ctx, db)
			if renewed.Lookup("holder").StringValue() != "$literal-holder" || !renewed.Lookup("holderReady").Boolean() || !renewed.Lookup("workPending").Boolean() || !renewed.Lookup("progressExpected").Boolean() {
				t.Fatal("renewal did not persist literal holder and summary", renewed)
			}
			if renewed.Lookup("lastProgressAt").DateTime() != before.Lookup("lastProgressAt").DateTime() {
				t.Fatal("heartbeat invented progress")
			}
			expireLease(t, ctx, db)
			next := acquireTestTenure(t, ctx, w, "$literal-holder")
			if next.Fence() != old.Fence()+1 {
				t.Fatal("fence did not increase")
			}
			requireCode(t, old.Renew(ctx, mdbmv.LeaseSummary{}), mdbmv.LeaseLost)
			requireCode(t, old.Release(ctx), mdbmv.LeaseLost)
			lease := readLease(t, ctx, db)
			if lease.Lookup("fence").Int64() != next.Fence() || lease.Lookup("holder").StringValue() != "$literal-holder" {
				t.Fatal("stale operation changed new tenure")
			}
			if err := next.Release(ctx); err != nil {
				t.Fatal(err)
			}
			released := readLease(t, ctx, db)
			if released.Lookup("holder").Type != bson.TypeNull || released.Lookup("expiresAt").DateTime() != 0 || released.Lookup("holderReady").Boolean() {
				t.Fatal("release did not clear authority", released)
			}
			if !released.Lookup("needsRefresh").Boolean() {
				t.Fatal("release discarded recovery state")
			}
		})
	}
}

func rawID(t *testing.T, value any) bson.RawValue {
	t.Helper()
	if value == nil {
		return bson.RawValue{Type: bson.TypeNull}
	}
	kind, data, err := bson.MarshalValue(value)
	if err != nil {
		t.Fatal(err)
	}
	return bson.RawValue{Type: kind, Value: data}
}
func readOutput(t *testing.T, ctx context.Context, db *mongo.Database, id any) bson.Raw {
	t.Helper()
	var raw bson.Raw
	if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: id}}).Decode(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}
func assertBSON(t *testing.T, got bson.RawValue, want any) {
	t.Helper()
	expected := rawID(t, want)
	if got.Type != expected.Type || !bytes.Equal(got.Value, expected.Value) {
		t.Fatalf("got %v, want %v", got, expected)
	}
}
func TestWriterProjectsBaselineAndDeletesAbsentSource(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			config := mdbmv.Config{ViewName: "orders_mv", Source: mdbmv.Source{Collection: "orders", Fields: []string{"status", "customerId", "total"}}, Lookups: []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name", "email"}}}}
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(1)}, {Key: "status", Value: "new"}, {Key: "customerId", Value: int32(7)}, {Key: "unselected", Value: "hidden"}}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(7)}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "baseline")
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int64(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			out := readOutput(t, ctx, db, int32(1))
			assertBSON(t, out.Lookup("_id"), int32(1))
			assertBSON(t, out.Lookup("status"), "new")
			assertBSON(t, out.Lookup("customerId"), int32(7))
			assertBSON(t, out.Lookup("total"), nil)
			assertBSON(t, out.Lookup("customer", "name"), "Ada")
			assertBSON(t, out.Lookup("customer", "email"), nil)
			fields, _ := out.Elements()
			if len(fields) != 5 {
				t.Fatal("unconfigured fields in output", out)
			}
			if _, err := db.Collection("orders").DeleteOne(ctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
				t.Fatal(err)
			}
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, float64(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			if err := db.Collection("orders_mv").FindOne(ctx, bson.D{{Key: "_id", Value: 1}}).Err(); !errors.Is(err, mongo.ErrNoDocuments) {
				t.Fatalf("deleted source remains: %v", err)
			}
		})
	}
}

func TestWriterUsesNativeLookupSemanticsAndOriginalPaths(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			oid := bson.NewObjectID()
			for _, doc := range []bson.D{
				{{Key: "_id", Value: nil}, {Key: "name", Value: "Excluded"}},
				{{Key: "_id", Value: int32(7)}, {Key: "name", Value: "Second"}},
				{{Key: "_id", Value: int32(3)}, {Key: "name", Value: "First"}},
				{{Key: "_id", Value: oid}, {Key: "name", Value: "Object"}},
				{{Key: "_id", Value: oid.Hex()}, {Key: "name", Value: "String"}},
			} {
				if _, err := db.Collection("customers").InsertOne(ctx, doc); err != nil {
					t.Fatal(err)
				}
			}
			config := mdbmv.Config{ViewName: "orders_mv", Source: mdbmv.Source{Collection: "orders", Fields: []string{"a.b"}, FieldMapping: map[string]string{"a.b": "values"}}, Lookups: []mdbmv.Lookup{
				{Collection: "customers", LocalField: "a.b", As: "relation", Fields: []string{"name", "absent"}},
				{Collection: "customers", LocalField: "relation", As: "second", Fields: []string{"name"}},
			}}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "native")
			cases := []struct {
				name     string
				value    any
				present  bool
				expected any
				match    any
			}{
				{"scalar", int32(7), true, int32(7), "Second"},
				{"null", nil, true, nil, nil},
				{"missing", nil, false, nil, nil},
				{"empty array", bson.A{}, true, bson.A{}, nil},
				{"mixed array", bson.A{nil, int32(7), int32(3)}, true, bson.A{nil, int32(7), int32(3)}, "First"},
				{"dotted array", []bson.D{{{Key: "b", Value: int32(7)}}, {{Key: "b", Value: int32(3)}}}, true, bson.A{int32(7), int32(3)}, "First"},
				{"ObjectID", oid, true, oid, "Object"},
				{"same-looking string", oid.Hex(), true, oid.Hex(), "String"},
			}
			for i, c := range cases {
				t.Run(c.name, func(t *testing.T) {
					doc := bson.D{{Key: "_id", Value: int32(i)}, {Key: "relation", Value: int32(7)}}
					if c.present {
						if c.name == "dotted array" {
							doc = append(doc, bson.E{Key: "a", Value: c.value})
						} else {
							doc = append(doc, bson.E{Key: "a", Value: bson.D{{Key: "b", Value: c.value}}})
						}
					}
					if _, err := db.Collection("orders").InsertOne(ctx, doc); err != nil {
						t.Fatal(err)
					}
					if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int32(i))}, bson.Timestamp{}); err != nil {
						t.Fatal(err)
					}
					out := readOutput(t, ctx, db, int32(i))
					assertBSON(t, out.Lookup("values"), c.expected)
					assertBSON(t, out.Lookup("relation", "name"), c.match)
					assertBSON(t, out.Lookup("relation", "absent"), nil)
					assertBSON(t, out.Lookup("second", "name"), "Second")
				})
			}
			// Reversing insertion order cannot affect the minimum-ID choice.
			if _, err := db.Collection("customers").DeleteOne(ctx, bson.D{{Key: "_id", Value: 3}}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: int32(3)}, {Key: "name", Value: "First"}}); err != nil {
				t.Fatal(err)
			}
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int32(4))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			assertBSON(t, readOutput(t, ctx, db, int32(4)).Lookup("relation", "name"), "First")
		})
	}
}

func TestWriterPreservesBSONValuesAndCurrentIDRepresentation(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			decimal, err := bson.ParseDecimal128("123.4500")
			if err != nil {
				t.Fatal(err)
			}
			oid := bson.NewObjectID()
			embedded := bson.D{{Key: "z", Value: int32(1)}, {Key: "a", Value: "two"}}
			values := bson.D{{Key: "binary", Value: bson.Binary{Subtype: 0x80, Data: []byte{0, 1, 255}}}, {Key: "decimal", Value: decimal}, {Key: "date", Value: bson.DateTime(1234567)}, {Key: "undefined", Value: bson.Undefined{}}, {Key: "embedded", Value: embedded}}
			config := mdbmv.Config{ViewName: "orders_mv", Source: mdbmv.Source{Collection: "orders", Fields: []string{"value", "undefined"}}}
			for _, id := range []any{nil, embedded, oid, oid.Hex(), int32(1)} {
				if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "value", Value: values}, {Key: "undefined", Value: bson.Undefined{}}}); err != nil {
					t.Fatal(err)
				}
			}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "bson")
			ids := []bson.RawValue{rawID(t, nil), rawID(t, embedded), rawID(t, oid), rawID(t, oid.Hex()), rawID(t, int64(1)), rawID(t, float64(1)), rawID(t, int32(1))}
			if err := tenure.Apply(ctx, ids, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			for _, id := range []any{nil, embedded, oid, oid.Hex(), int32(1)} {
				out := readOutput(t, ctx, db, id)
				assertBSON(t, out.Lookup("_id"), id)
				assertBSON(t, out.Lookup("value"), values)
				assertBSON(t, out.Lookup("undefined"), bson.Undefined{})
			}
			if count, err := db.Collection("orders_mv").CountDocuments(ctx, bson.D{}); err != nil || count != 5 {
				t.Fatalf("identity collision: count=%d, err=%v", count, err)
			}
			// Recreate the database-equivalent source with a different raw numeric type.
			if _, err := db.Collection("orders").DeleteOne(ctx, bson.D{{Key: "_id", Value: 1}}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: int64(1)}, {Key: "value", Value: "recreated"}}); err != nil {
				t.Fatal(err)
			}
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int32(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			out := readOutput(t, ctx, db, 1)
			assertBSON(t, out.Lookup("_id"), int64(1))
			assertBSON(t, out.Lookup("value"), "recreated")
		})
	}
}

func TestWriterAvoidsIntermediateDocumentAmplification(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			padding := strings.Repeat("x", 9*1024*1024)
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "small"}, {Key: "customerId", Value: 7}, {Key: "unused", Value: padding}}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}, {Key: "unused", Value: padding}}); err != nil {
				t.Fatal(err)
			}
			config := orderConfig()[0]
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "large-input")
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, 1)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			out := readOutput(t, ctx, db, 1)
			assertBSON(t, out.Lookup("status"), "small")
			assertBSON(t, out.Lookup("customer", "name"), "Ada")
			if len(out) > 128 {
				t.Fatal("large unselected fields leaked into projection")
			}
		})
	}
}

func TestWriterProjectsShardedSourceAndLookupThroughMongos(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			var hello bson.Raw
			if err := db.RunCommand(ctx, bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
				t.Fatal(err)
			}
			if message, _ := hello.Lookup("msg").StringValueOK(); message != "isdbgrid" {
				t.Skip("sharded inputs require mongos")
			}
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			admin := db.Client().Database("admin")
			for _, name := range []string{"orders", "customers"} {
				if err := admin.RunCommand(ctx, bson.D{{Key: "shardCollection", Value: db.Name() + "." + name}, {Key: "key", Value: bson.D{{Key: "_id", Value: 1}}}}).Err(); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: 1}, {Key: "status", Value: "sharded"}, {Key: "customerId", Value: 7}}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			config := orderConfig()[0]
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}}}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "sharded")
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, int64(1))}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			out := readOutput(t, ctx, db, 1)
			assertBSON(t, out.Lookup("status"), "sharded")
			assertBSON(t, out.Lookup("customer", "name"), "Ada")
		})
	}
}

func TestWriterJoinsThroughEmbeddedSourceID(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			id := bson.D{{Key: "customer", Value: int32(7)}, {Key: "order", Value: int32(1)}}
			if _, err := db.Collection("orders").InsertOne(ctx, bson.D{{Key: "_id", Value: id}, {Key: "status", Value: "embedded"}}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("customers").InsertOne(ctx, bson.D{{Key: "_id", Value: 7}, {Key: "name", Value: "Ada"}}); err != nil {
				t.Fatal(err)
			}
			config := orderConfig()[0]
			config.Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: "_id.customer", As: "customer", Fields: []string{"name"}}}
			if err := mdbmv.Setup(ctx, db, []mdbmv.Config{config}); err != nil {
				t.Fatal(err)
			}
			tenure := acquireTestTenure(t, ctx, newTestWriter(t, db, config), "embedded")
			if err := tenure.Apply(ctx, []bson.RawValue{rawID(t, id)}, bson.Timestamp{}); err != nil {
				t.Fatal(err)
			}
			out := readOutput(t, ctx, db, id)
			assertBSON(t, out.Lookup("_id"), id)
			assertBSON(t, out.Lookup("customer", "name"), "Ada")
		})
	}
}
