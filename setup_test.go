package mdbmv_test

import (
	"context"
	"errors"
	"fmt"
	"os"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"mdbmv"
)

func requireCode(t *testing.T, err error, code mdbmv.ErrorCode) {
	t.Helper()
	var e *mdbmv.Error
	if !errors.As(err, &e) || e.Code != code {
		t.Fatalf("want %s, got %v", code, err)
	}
}

func setupFixture(t *testing.T, uri string, monitor *event.CommandMonitor) (*mongo.Database, context.Context) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 45*time.Second)
	t.Cleanup(cancel)
	client, err := mongo.Connect(options.Client().ApplyURI(uri).SetMonitor(monitor))
	if err != nil {
		t.Fatal(err)
	}
	if err = client.Ping(ctx, nil); err != nil {
		t.Fatal(err)
	}
	db := client.Database("mdbmv_test_" + bson.NewObjectID().Hex())
	t.Cleanup(func() {
		cleanup, done := context.WithTimeout(context.Background(), 10*time.Second)
		defer done()
		if err := db.Drop(cleanup); err != nil {
			t.Error(err)
		}
		if err := client.Disconnect(cleanup); err != nil {
			t.Error(err)
		}
	})
	if err := db.CreateCollection(ctx, "orders"); err != nil {
		t.Fatal(err)
	}
	return db, ctx
}

func integrationURIs(t *testing.T) []string {
	t.Helper()
	value := os.Getenv("MDBMV_TEST_URIS")
	if value == "" {
		t.Skip("set MDBMV_TEST_URIS to real MongoDB fixtures")
	}
	return strings.Split(value, ",")
}

func orderConfig() []mdbmv.Config {
	return []mdbmv.Config{{ViewName: "orders_mv", Source: mdbmv.Source{Collection: "orders", Fields: []string{"status"}}}}
}

func TestSetupRejectsIncompatibleLastViewWithoutWrites(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var commands []string
			db, ctx := setupFixture(t, uri, &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) { commands = append(commands, e.CommandName) }})
			if err := db.CreateCollection(ctx, "bad", options.CreateCollection().SetCollation(&options.Collation{Locale: "en"})); err != nil {
				t.Fatal(err)
			}
			configs := append(orderConfig(), mdbmv.Config{ViewName: "bad_mv", Source: mdbmv.Source{Collection: "bad", Fields: []string{"status"}}})
			commands = nil
			err := mdbmv.Setup(ctx, db, configs)
			requireCode(t, err, mdbmv.UnsupportedDeployment)
			for _, name := range commands {
				switch name {
				case "create", "createIndexes", "insert", "update", "delete", "findAndModify", "aggregate":
					t.Fatalf("unexpected command before preflight finished: %s", name)
				}
			}
		})
	}
}

func TestSetupCreatesCompleteInitialStateAndRequiredIndexes(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "customers"); err != nil {
				t.Fatal(err)
			}
			configs := orderConfig()
			configs[0].Lookups = []mdbmv.Lookup{
				{Collection: "customers", LocalField: "customerId", As: "customer", Fields: []string{"name"}},
				{Collection: "customers", LocalField: "agentId", As: "agent", Fields: []string{"name"}},
			}
			if err := mdbmv.Setup(ctx, db, configs); err != nil {
				t.Fatal(err)
			}
			var lease bson.Raw
			if err := db.Collection("_mv_leases").FindOne(ctx, bson.D{{Key: "_id", Value: "orders_mv"}}).Decode(&lease); err != nil {
				t.Fatal(err)
			}
			if lease.Lookup("schemaVersion").Int32() != 2 || lease.Lookup("fence").Int64() != 0 || lease.Lookup("holder").Type != bson.TypeNull || !lease.Lookup("needsRefresh").Boolean() || lease.Lookup("updatedAt").DateTime() <= 0 {
				t.Fatalf("invalid initial lease: %s", lease)
			}
			ids, err := lease.Lookup("inputIdentities").Array().Values()
			if err != nil || len(ids) != 2 {
				t.Fatalf("distinct input identities: %v, %v", ids, err)
			}
			for i, name := range []string{"orders", "customers"} {
				if ids[i].Document().Lookup("collection").StringValue() != name {
					t.Fatalf("identity order: %v", ids)
				}
			}
			count, err := db.Collection("_mv_resume_tokens").CountDocuments(ctx, bson.D{})
			if err != nil || count != 2 {
				t.Fatalf("resume count=%d, %v", count, err)
			}
			var resume bson.Raw
			if err := db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{{Key: "collection", Value: "orders"}}).Decode(&resume); err != nil {
				t.Fatal(err)
			}
			if resume.Lookup("resumeGeneration").Int64() != 0 || resume.Lookup("revision").Int64() != 0 || resume.Lookup("position").Document().Lookup("kind").StringValue() != "uninitialized" {
				t.Fatalf("invalid initial resume: %s", resume)
			}
			expectedIndexes := map[string]struct {
				keys   bson.D
				unique bool
			}{
				"_id_":                        {bson.D{{Key: "_id", Value: int32(1)}}, true},
				"_mv_resume_view_coll_unique": {bson.D{{Key: "viewName", Value: int32(1)}, {Key: "collection", Value: int32(1)}}, true},
				"_mv_deadletter_unique":       {bson.D{{Key: "viewName", Value: int32(1)}, {Key: "collection", Value: int32(1)}, {Key: "failureEpisode", Value: int32(1)}}, true},
				"_mv_deadletter_unresolved":   {bson.D{{Key: "viewName", Value: int32(1)}, {Key: "resolved", Value: int32(1)}}, false},
			}
			for name, want := range map[string]int{"orders_mv": 1, "_mv_leases": 1, "_mv_resume_tokens": 2, "_mv_dead_letters": 3} {
				indexes, err := db.Collection(name).Indexes().ListSpecifications(ctx)
				if err != nil || len(indexes) != want {
					t.Fatalf("%s indexes=%v, %v", name, indexes, err)
				}
				for _, index := range indexes {
					expected, ok := expectedIndexes[index.Name]
					if !ok {
						t.Fatalf("unexpected index: %s", index.Name)
					}
					var keys bson.D
					if err := bson.Unmarshal(index.KeysDocument, &keys); err != nil {
						t.Fatal(err)
					}
					unique := index.Name == "_id_" || (index.Unique != nil && *index.Unique)
					if !reflect.DeepEqual(keys, expected.keys) || unique != expected.unique || index.ExpireAfterSeconds != nil || (index.Sparse != nil && *index.Sparse) {
						t.Fatalf("incorrect required index: %+v", index)
					}
				}
			}
			// A compatible restart must preserve opaque positions and counters.
			_, err = db.Collection("_mv_resume_tokens").UpdateOne(ctx, bson.D{{Key: "collection", Value: "orders"}}, bson.D{{Key: "$set", Value: bson.D{{Key: "position", Value: bson.D{{Key: "kind", Value: "resumeAfter"}, {Key: "value", Value: bson.D{{Key: "opaque", Value: bson.Binary{Subtype: 0, Data: []byte{1, 2, 3}}}}}}}, {Key: "revision", Value: int64(9)}, {Key: "lastCommitId", Value: "previous-commit"}}}})
			if err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, configs); err != nil {
				t.Fatal(err)
			}
			if err := db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{{Key: "collection", Value: "orders"}}).Decode(&resume); err != nil {
				t.Fatal(err)
			}
			if resume.Lookup("revision").Int64() != 9 {
				t.Fatal("restart overwrote durable progress")
			}
			if err := db.Client().Ping(ctx, nil); err != nil {
				t.Fatalf("borrowed client closed: %v", err)
			}
		})
	}
}

func TestSetupRejectsUnsupportedCollectionProfiles(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, profile := range []string{"capped-source", "view-source", "timeseries-source", "validator-output", "ttl-output", "unique-output", "long-namespace", "missing-source"} {
				t.Run(profile, func(t *testing.T) {
					db, ctx := setupFixture(t, uri, nil)
					configs := orderConfig()
					var err error
					switch profile {
					case "capped-source":
						err = db.CreateCollection(ctx, "bad", options.CreateCollection().SetCapped(true).SetSizeInBytes(4096))
						configs[0].Source.Collection = "bad"
					case "view-source":
						err = db.CreateView(ctx, "bad", "orders", bson.A{})
						configs[0].Source.Collection = "bad"
					case "timeseries-source":
						err = db.CreateCollection(ctx, "bad", options.CreateCollection().SetTimeSeriesOptions(options.TimeSeries().SetTimeField("at")))
						configs[0].Source.Collection = "bad"
					case "validator-output":
						err = db.CreateCollection(ctx, "orders_mv", options.CreateCollection().SetValidator(bson.D{{Key: "status", Value: bson.D{{Key: "$type", Value: "string"}}}}))
					case "ttl-output", "unique-output":
						indexOptions := options.Index().SetUnique(profile == "unique-output")
						if profile == "ttl-output" {
							indexOptions.SetExpireAfterSeconds(1)
						}
						_, err = db.Collection("orders_mv").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "status", Value: 1}}, Options: indexOptions})
					case "long-namespace":
						configs[0].ViewName = strings.Repeat("é", 130)
					case "missing-source":
						configs[0].Source.Collection = "missing"
					}
					if err != nil {
						t.Fatal(err)
					}
					requireCode(t, mdbmv.Setup(ctx, db, configs), mdbmv.UnsupportedDeployment)
					count, err := db.Collection("_mv_leases").CountDocuments(ctx, bson.D{})
					if err != nil || count != 0 {
						t.Fatalf("preflight wrote lease state: %d, %v", count, err)
					}
				})
			}
		})
	}
}

func TestSetupRejectsUnsupportedServersBeforeWrites(t *testing.T) {
	value := os.Getenv("MDBMV_NEGATIVE_TEST_URIS")
	if value == "" {
		t.Skip("set MDBMV_NEGATIVE_TEST_URIS for standalone and MongoDB 7 fixtures")
	}
	for _, uri := range strings.Split(value, ",") {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			var build struct{ Version string }
			if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "buildInfo", Value: 1}}).Decode(&build); err != nil {
				t.Fatal(err)
			}
			err := mdbmv.Setup(ctx, db, orderConfig())
			if !strings.HasPrefix(build.Version, "8.0.") {
				requireCode(t, err, mdbmv.UnsupportedMongoDBVersion)
			} else {
				requireCode(t, err, mdbmv.UnsupportedDeployment)
			}
			count, e := db.Collection("_mv_leases").CountDocuments(ctx, bson.D{})
			if e != nil || count != 0 {
				t.Fatalf("preflight wrote state: %d, %v", count, e)
			}
		})
	}
}

func TestSetupConcurrentInitializersAdoptOnlyCompatibleState(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, compatible := range []bool{true, false} {
				t.Run(fmt.Sprint("compatible=", compatible), func(t *testing.T) {
					db, ctx := setupFixture(t, uri, nil)
					configs := orderConfig()
					other := orderConfig()
					if !compatible {
						other[0].Source.Fields = []string{"total"}
					}
					const workers = 8
					start := make(chan struct{})
					results := make(chan error, workers)
					var wg sync.WaitGroup
					for i := 0; i < workers; i++ {
						wg.Add(1)
						go func() {
							defer wg.Done()
							<-start
							if i%2 == 0 {
								results <- mdbmv.Setup(ctx, db, configs)
							} else {
								results <- mdbmv.Setup(ctx, db, other)
							}
						}()
					}
					close(start)
					wg.Wait()
					close(results)
					success, conflict := 0, 0
					for err := range results {
						if err == nil {
							success++
						} else {
							requireCode(t, err, mdbmv.ConfigMismatch)
							conflict++
						}
					}
					if compatible && success != workers {
						t.Fatalf("compatible: successes=%d conflicts=%d", success, conflict)
					}
					if !compatible && (success != workers/2 || conflict != workers/2) {
						t.Fatalf("incompatible: successes=%d conflicts=%d", success, conflict)
					}
					for name := range map[string]bool{"_mv_leases": true, "_mv_resume_tokens": true} {
						count, err := db.Collection(name).CountDocuments(ctx, bson.D{})
						if err != nil || count != 1 {
							t.Fatalf("%s count=%d, %v", name, count, err)
						}
					}
				})
			}
		})
	}
}

func writeMonitor() (*event.CommandMonitor, *atomic.Int64) {
	count := new(atomic.Int64)
	return &event.CommandMonitor{Started: func(_ context.Context, e *event.CommandStartedEvent) {
		switch e.CommandName {
		case "create", "createIndexes", "insert", "update", "delete", "findAndModify":
			count.Add(1)
		}
	}}, count
}

func TestSetupRejectsIndexConflictsWithoutRepair(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, kind := range []string{"name", "unique", "equivalent-name", "sparse", "partial", "ttl", "collation"} {
				t.Run(kind, func(t *testing.T) {
					monitor, writes := writeMonitor()
					db, ctx := setupFixture(t, uri, monitor)
					keys := bson.D{{Key: "viewName", Value: 1}, {Key: "collection", Value: 1}}
					opts := options.Index().SetName("_mv_resume_view_coll_unique").SetUnique(true)
					switch kind {
					case "name":
						keys = bson.D{{Key: "wrong", Value: 1}}
					case "unique":
						opts.SetUnique(false)
					case "equivalent-name":
						opts.SetName("other")
					case "sparse":
						opts.SetSparse(true)
					case "partial":
						opts.SetPartialFilterExpression(bson.D{{Key: "viewName", Value: bson.D{{Key: "$exists", Value: true}}}})
					case "ttl":
						keys = bson.D{{Key: "updatedAt", Value: 1}}
						opts.SetExpireAfterSeconds(3600)
					case "collation":
						opts.SetCollation(&options.Collation{Locale: "en"})
					}
					if _, err := db.Collection("_mv_resume_tokens").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: keys, Options: opts}); err != nil {
						t.Fatal(err)
					}
					writes.Store(0)
					requireCode(t, mdbmv.Setup(ctx, db, orderConfig()), mdbmv.IndexConflict)
					if writes.Load() != 0 {
						t.Fatalf("conflict caused %d writes", writes.Load())
					}
				})
			}
		})
	}
}

func TestSetupRejectsCorruptStateBeforeAnyWrites(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, kind := range []string{"fingerprint", "schema", "missing-resume", "orphan-resume", "extra-resume", "position", "counter-type", "input-uuid", "uninitialized-without-refresh", "uninitialized-revision", "uninitialized-commit", "preparing-boundary", "dead-letter-schema"} {
				t.Run(kind, func(t *testing.T) {
					monitor, writes := writeMonitor()
					db, ctx := setupFixture(t, uri, monitor)
					if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
						t.Fatal(err)
					}
					var err error
					setLease := func(key string, value any) {
						_, err = db.Collection("_mv_leases").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: key, Value: value}}}})
					}
					switch kind {
					case "fingerprint":
						setLease("configFingerprint", strings.Repeat("0", 64))
					case "schema":
						setLease("schemaVersion", int32(1))
					case "missing-resume":
						_, err = db.Collection("_mv_resume_tokens").DeleteMany(ctx, bson.D{})
					case "orphan-resume":
						_, err = db.Collection("_mv_leases").DeleteMany(ctx, bson.D{})
					case "extra-resume":
						var r bson.M
						err = db.Collection("_mv_resume_tokens").FindOne(ctx, bson.D{}).Decode(&r)
						if err == nil {
							r["_id"] = bson.NewObjectID()
							r["collection"] = "unexpected"
							_, err = db.Collection("_mv_resume_tokens").InsertOne(ctx, r)
						}
					case "position":
						_, err = db.Collection("_mv_resume_tokens").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "position", Value: bson.D{{Key: "kind", Value: "operationTime"}, {Key: "value", Value: "wrong"}}}}}})
					case "counter-type":
						setLease("fence", int32(1))
					case "input-uuid":
						err = db.Collection("orders").Drop(ctx)
						if err == nil {
							err = db.CreateCollection(ctx, "orders")
						}
					case "uninitialized-without-refresh":
						setLease("needsRefresh", false)
					case "uninitialized-revision":
						_, err = db.Collection("_mv_resume_tokens").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "revision", Value: int64(1)}}}})
					case "uninitialized-commit":
						_, err = db.Collection("_mv_resume_tokens").UpdateOne(ctx, bson.D{}, bson.D{{Key: "$set", Value: bson.D{{Key: "lastCommitId", Value: "impossible"}}}})
					case "preparing-boundary":
						setLease("refresh", bson.D{{Key: "phase", Value: "preparing"}, {Key: "boundary", Value: bson.Timestamp{T: 1, I: 1}}})
					case "dead-letter-schema":
						_, err = db.Collection("_mv_dead_letters").InsertOne(ctx, bson.D{{Key: "viewName", Value: "orders_mv"}, {Key: "schemaVersion", Value: int32(1)}})
					}
					if err != nil {
						t.Fatal(err)
					}
					writes.Store(0)
					code := mdbmv.StateMismatch
					if kind == "fingerprint" {
						code = mdbmv.ConfigMismatch
					}
					requireCode(t, mdbmv.Setup(ctx, db, orderConfig()), code)
					if writes.Load() != 0 {
						t.Fatalf("corrupt state caused %d writes", writes.Load())
					}
				})
			}
		})
	}
}

func TestSetupChecksPermissionsBeforeCreatingAnything(t *testing.T) {
	uri := os.Getenv("MDBMV_AUTH_TEST_URI")
	if uri == "" {
		t.Skip("set MDBMV_AUTH_TEST_URI for authenticated replica set")
	}
	db, ctx := setupFixture(t, uri, nil)
	for _, writable := range []bool{false, true} {
		t.Run(fmt.Sprint("writable=", writable), func(t *testing.T) {
			name := "fixture_" + bson.NewObjectID().Hex()
			actions := bson.A{"find", "changeStream", "listCollections", "listIndexes"}
			if writable {
				actions = append(actions, "insert", "update", "remove", "createCollection", "createIndex")
			}
			privileges := bson.A{
				bson.D{{Key: "resource", Value: bson.D{{Key: "db", Value: db.Name()}, {Key: "collection", Value: ""}}}, {Key: "actions", Value: actions}},
				bson.D{{Key: "resource", Value: bson.D{{Key: "cluster", Value: true}}}, {Key: "actions", Value: bson.A{"getCmdLineOpts", "getParameter"}}},
			}
			if err := db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "createRole", Value: name}, {Key: "privileges", Value: privileges}, {Key: "roles", Value: bson.A{}}}).Err(); err != nil {
				t.Fatal(err)
			}
			if err := db.RunCommand(ctx, bson.D{{Key: "createUser", Value: name}, {Key: "pwd", Value: "fixture"}, {Key: "roles", Value: bson.A{bson.D{{Key: "role", Value: name}, {Key: "db", Value: "admin"}}}}}).Err(); err != nil {
				t.Fatal(err)
			}
			defer db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "dropRole", Value: name}})
			defer db.RunCommand(ctx, bson.D{{Key: "dropUser", Value: name}})
			monitor, writes := writeMonitor()
			client, err := mongo.Connect(options.Client().ApplyURI(uri).SetAuth(options.Credential{AuthSource: db.Name(), Username: name, Password: "fixture"}).SetMonitor(monitor))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Disconnect(ctx)
			err = mdbmv.Setup(ctx, client.Database(db.Name()), orderConfig())
			if writable {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				requireCode(t, err, mdbmv.SetupFailed)
				if writes.Load() != 0 {
					t.Fatalf("permission failure wrote %d commands", writes.Load())
				}
			}
		})
	}
}

func TestSetupEnforcesShardKeysAndAcceptsRangedID(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			client, err := mongo.Connect(options.Client().ApplyURI(uri))
			if err != nil {
				t.Fatal(err)
			}
			defer client.Disconnect(context.Background())
			var hello bson.M
			if err = client.Database("admin").RunCommand(context.Background(), bson.D{{Key: "hello", Value: 1}}).Decode(&hello); err != nil {
				t.Fatal(err)
			}
			if hello["msg"] != "isdbgrid" {
				t.Skip("mongos only")
			}
			for _, kind := range []string{"ranged-id", "hashed-id", "other-key", "compound-key", "sharded-output"} {
				t.Run(kind, func(t *testing.T) {
					monitor, writes := writeMonitor()
					db, ctx := setupFixture(t, uri, monitor)
					name := "orders"
					key := bson.D{{Key: "_id", Value: 1}}
					switch kind {
					case "hashed-id":
						key = bson.D{{Key: "_id", Value: "hashed"}}
					case "other-key":
						key = bson.D{{Key: "customerId", Value: 1}}
					case "compound-key":
						key = append(key, bson.E{Key: "customerId", Value: 1})
					case "sharded-output":
						name = "orders_mv"
						if err = db.CreateCollection(ctx, name); err != nil {
							t.Fatal(err)
						}
					}
					if err = db.Client().Database("admin").RunCommand(ctx, bson.D{{Key: "shardCollection", Value: db.Name() + "." + name}, {Key: "key", Value: key}}).Err(); err != nil {
						t.Fatal(err)
					}
					writes.Store(0)
					err = mdbmv.Setup(ctx, db, orderConfig())
					if kind == "ranged-id" {
						if err != nil {
							t.Fatal(err)
						}
					} else {
						requireCode(t, err, mdbmv.UnsupportedDeployment)
						if writes.Load() != 0 {
							t.Fatalf("shard-key failure caused %d writes", writes.Load())
						}
					}
				})
			}
		})
	}
}

func TestSetupFailureRollsBackAllInitialRecords(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var failedUpdates atomic.Int64
			db, ctx := setupFixture(t, uri, &event.CommandMonitor{Failed: func(_ context.Context, e *event.CommandFailedEvent) {
				if e.CommandName == "update" {
					failedUpdates.Add(1)
				}
			}})
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			for _, name := range []string{"_mv_leases", "_mv_resume_tokens"} {
				if _, err := db.Collection(name).DeleteMany(ctx, bson.D{}); err != nil {
					t.Fatal(err)
				}
			}
			admin := db.Client().Database("admin")
			if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"update"}}, {Key: "errorCode", Value: 2}}}}).Err(); err != nil {
				t.Fatal(err)
			}
			defer admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}})
			configs := orderConfig()
			one := int64(1)
			configs[0].Options = &mdbmv.Options{FlushAttemptLimit: &one}
			requireCode(t, mdbmv.Setup(ctx, db, configs), mdbmv.SetupFailed)
			if failedUpdates.Load() != 1 {
				t.Fatalf("did not reach the injected failure after inserts: %d", failedUpdates.Load())
			}
			for _, name := range []string{"_mv_leases", "_mv_resume_tokens"} {
				n, err := db.Collection(name).CountDocuments(ctx, bson.D{})
				if err != nil || n != 0 {
					t.Fatalf("partial initialization: %s count=%d %v", name, n, err)
				}
			}
			if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}}).Err(); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatalf("restart after failed initialization: %v (cause: %v)", err, errors.Unwrap(err))
			}
		})
	}
}

func TestSetupRetriesInfrastructureFailureAndHonorsCancellation(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			admin := db.Client().Database("admin")
			if err := admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: bson.D{{Key: "times", Value: 1}}}, {Key: "data", Value: bson.D{{Key: "failCommands", Value: bson.A{"buildInfo"}}, {Key: "errorCode", Value: 91}}}}).Err(); err != nil {
				t.Fatal(err)
			}
			defer admin.RunCommand(ctx, bson.D{{Key: "configureFailPoint", Value: "failCommand"}, {Key: "mode", Value: "off"}})
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatalf("did not retry transient metadata failure: %v", err)
			}
			canceled, cancel := context.WithCancel(ctx)
			cancel()
			requireCode(t, mdbmv.Setup(canceled, db, orderConfig()), mdbmv.SetupFailed)
		})
	}
}

func TestSetupUsesFiniteOperationsAndTransactionConcerns(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			var armed atomic.Bool
			var mu sync.Mutex
			var failures []string
			starts, commits := 0, 0
			monitor := &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
				if !armed.Load() {
					return
				}
				mu.Lock()
				defer mu.Unlock()
				if _, ok := ctx.Deadline(); !ok {
					failures = append(failures, "operation without deadline: "+e.CommandName)
				}
				if start, _ := e.Command.Lookup("startTransaction").BooleanOK(); start {
					starts++
					level, _ := e.Command.Lookup("readConcern", "level").StringValueOK()
					if level != "snapshot" {
						failures = append(failures, "transaction without snapshot concern")
					}
				}
				if e.CommandName == "commitTransaction" {
					commits++
					w, _ := e.Command.Lookup("writeConcern", "w").StringValueOK()
					if w != "majority" {
						failures = append(failures, "commit without majority concern")
					}
				}
				if e.CommandName == "find" {
					locale, _ := e.Command.Lookup("collation", "locale").StringValueOK()
					if locale != "simple" {
						failures = append(failures, "find without explicit simple collation")
					}
				}
				if e.CommandName == "update" {
					updates, _ := e.Command.Lookup("updates").Array().Values()
					for _, update := range updates {
						locale, _ := update.Document().Lookup("collation", "locale").StringValueOK()
						if locale != "simple" {
							failures = append(failures, "update without explicit simple collation")
						}
					}
				}
				if e.CommandName == "insert" || e.CommandName == "update" {
					if e.Command.Lookup("writeConcern").Type != 0 {
						failures = append(failures, "per-command transaction write concern")
					}
				}
			}}
			db, ctx := setupFixture(t, uri, monitor)
			armed.Store(true)
			err := mdbmv.Setup(ctx, db, orderConfig())
			armed.Store(false)
			if err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			defer mu.Unlock()
			if starts < 2 || commits < 2 || len(failures) != 0 {
				t.Fatalf("transaction starts=%d commits=%d failures=%v", starts, commits, failures)
			}
		})
	}
}

func TestSetupAcceptsCompatibleExistingOptionsAndNonUniqueIndex(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			db, ctx := setupFixture(t, uri, nil)
			if err := db.CreateCollection(ctx, "orders_mv", options.CreateCollection().SetValidationLevel("strict").SetValidationAction("error")); err != nil {
				t.Fatal(err)
			}
			if _, err := db.Collection("_mv_resume_tokens").Indexes().CreateOne(ctx, mongo.IndexModel{Keys: bson.D{{Key: "viewName", Value: 1}, {Key: "collection", Value: 1}}, Options: options.Index().SetName("existing_non_unique")}); err != nil {
				t.Fatal(err)
			}
			if err := mdbmv.Setup(ctx, db, orderConfig()); err != nil {
				t.Fatal(err)
			}
			indexes, err := db.Collection("_mv_resume_tokens").Indexes().ListSpecifications(ctx)
			if err != nil || len(indexes) != 3 {
				t.Fatalf("existing index not preserved alongside required index: %v %v", indexes, err)
			}
		})
	}
}

func TestSetupRejectsEncryptedJoinPathsAndAcceptsOtherEncryptedFields(t *testing.T) {
	for _, uri := range integrationURIs(t) {
		t.Run(uri, func(t *testing.T) {
			for _, path := range []string{"secret", "customerId", "customer"} {
				t.Run(path, func(t *testing.T) {
					db, ctx := setupFixture(t, uri, nil)
					if err := db.CreateCollection(ctx, "customers"); err != nil {
						t.Fatal(err)
					}
					err := db.RunCommand(ctx, bson.D{{Key: "create", Value: "encrypted"}, {Key: "encryptedFields", Value: bson.D{{Key: "fields", Value: bson.A{bson.D{{Key: "path", Value: path}, {Key: "bsonType", Value: "string"}, {Key: "keyId", Value: bson.Binary{Subtype: 4, Data: make([]byte, 16)}}}}}}}}).Err()
					if err != nil {
						t.Fatal(err)
					}
					configs := orderConfig()
					configs[0].Source.Collection = "encrypted"
					local := "customerId"
					if path == "customer" {
						local = "customer.id"
					}
					configs[0].Lookups = []mdbmv.Lookup{{Collection: "customers", LocalField: local, As: "customer", Fields: []string{"name"}}}
					err = mdbmv.Setup(ctx, db, configs)
					if path == "secret" {
						if err != nil {
							t.Fatal(err)
						}
					} else {
						requireCode(t, err, mdbmv.UnsupportedDeployment)
					}
				})
			}
		})
	}
}

func TestSetupValidatesEveryConfigBeforeUsingDatabase(t *testing.T) {
	err := mdbmv.Setup(context.Background(), nil, []mdbmv.Config{
		{ViewName: "orders_mv", Source: mdbmv.Source{Collection: "orders", Fields: []string{"status"}}},
		{ViewName: "invalid", Source: mdbmv.Source{Collection: "orders", Fields: []string{"_id"}}},
	})
	requireCode(t, err, mdbmv.InvalidConfig)
}
