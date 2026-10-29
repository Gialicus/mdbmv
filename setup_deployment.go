package mdbmv

import (
	"bytes"
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"strings"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
)

//go:embed docs/supported-releases.json
var supportManifest []byte

func supportedRelease(version string) bool {
	var manifest struct {
		Allowlist []string `json:"runtimeReleaseAllowlist"`
	}
	if json.Unmarshal(supportManifest, &manifest) != nil {
		return false
	}
	parts := strings.Split(version, ".")
	if len(parts) != 3 {
		return false
	}
	for _, part := range parts {
		if part == "" {
			return false
		}
		for _, c := range part {
			if c < '0' || c > '9' {
				return false
			}
		}
	}
	for _, family := range manifest.Allowlist {
		if family == parts[0]+"."+parts[1] {
			return true
		}
	}
	return false
}

func (s *setupDatabase) command(ctx context.Context, cmd bson.D) (bson.Raw, error) {
	var result bson.Raw
	err := s.operation(ctx, func(ctx context.Context) error {
		return s.db.Client().Database("admin").RunCommand(ctx, cmd, options.RunCmd().SetReadPreference(readpref.Primary())).Decode(&result)
	})
	if err != nil {
		return nil, setupError(SetupFailed, "cannot establish deployment capabilities", err)
	}
	return result, nil
}

func (s *setupDatabase) deployment(ctx context.Context, configs []NormalizedConfig) error {
	build, err := s.command(ctx, bson.D{{Key: "buildInfo", Value: 1}})
	if err != nil {
		return err
	}
	version, ok := build.Lookup("version").StringValueOK()
	if !ok || !supportedRelease(version) {
		return setupError(UnsupportedMongoDBVersion, "server release family is outside the tested setup allowlist", nil)
	}
	hello, err := s.command(ctx, bson.D{{Key: "hello", Value: 1}})
	if err != nil {
		return err
	}
	msg, _ := hello.Lookup("msg").StringValueOK()
	s.sharded = msg == "isdbgrid"
	setName, _ := hello.Lookup("setName").StringValueOK()
	_, sessions := hello.Lookup("logicalSessionTimeoutMinutes").AsInt64OK()
	wire, wireOK := hello.Lookup("maxWireVersion").AsInt64OK()
	if (!s.sharded && setName == "") || !sessions || !wireOK || wire < 25 {
		return setupError(UnsupportedDeployment, "replica set or mongos with sessions and MongoDB 8.0 capabilities required", nil)
	}
	cmdline, err := s.command(ctx, bson.D{{Key: "getCmdLineOpts", Value: 1}})
	if err != nil {
		return err
	}
	parsed, ok := cmdline.Lookup("parsed").DocumentOK()
	if !ok {
		return setupError(UnsupportedDeployment, "server options unavailable", nil)
	}
	role, _ := parsed.Lookup("sharding", "clusterRole").StringValueOK()
	if !s.sharded && role != "" {
		return setupError(UnsupportedDeployment, "direct connections to shards/config servers are unsupported", nil)
	}
	fcv, err := s.command(ctx, bson.D{{Key: "getParameter", Value: 1}, {Key: "featureCompatibilityVersion", Value: 1}})
	if err != nil {
		return err
	}
	family, ok := fcv.Lookup("featureCompatibilityVersion", "version").StringValueOK()
	if !ok || family != "8.0" || fcv.Lookup("featureCompatibilityVersion", "targetVersion").Type != 0 {
		return setupError(UnsupportedDeployment, "stable featureCompatibilityVersion 8.0 required", nil)
	}
	security, hasSecurity := parsed.Lookup("security").DocumentOK()
	authorization, _ := security.Lookup("authorization").StringValueOK()
	// Absence of users alone is not evidence that authorization is disabled.
	// getCmdLineOpts is a privileged read, even on authenticated deployments.
	authDisabled := !hasSecurity || (authorization != "enabled" && security.Lookup("keyFile").Type == 0 && security.Lookup("clusterAuthMode").Type == 0)
	return s.permissions(ctx, configs, authDisabled)
}

type grantedPrivilege struct {
	Resource struct {
		AnyResource bool   `bson:"anyResource"`
		Cluster     bool   `bson:"cluster"`
		DB          string `bson:"db"`
		Collection  string `bson:"collection"`
	} `bson:"resource"`
	Actions []string `bson:"actions"`
}

func (s *setupDatabase) permissions(ctx context.Context, configs []NormalizedConfig, authDisabled bool) error {
	status, err := s.command(ctx, bson.D{{Key: "connectionStatus", Value: 1}, {Key: "showPrivileges", Value: true}})
	if err != nil {
		return err
	}
	if authDisabled {
		return nil
	}
	var auth struct {
		AuthInfo struct {
			Privileges []grantedPrivilege `bson:"authenticatedUserPrivileges"`
		} `bson:"authInfo"`
	}
	if err = bson.Unmarshal(status, &auth); err != nil {
		return setupError(SetupFailed, "cannot decode privileges", err)
	}
	has := func(db, collection, action string, cluster bool) bool {
		for _, grant := range auth.AuthInfo.Privileges {
			resource := grant.Resource
			matches := resource.AnyResource || (cluster && resource.Cluster) || (!cluster && !resource.Cluster && (resource.DB == "" || resource.DB == db) && (resource.Collection == "" || resource.Collection == collection))
			if !matches {
				continue
			}
			for _, allowed := range grant.Actions {
				if allowed == action || allowed == "anyAction" {
					return true
				}
			}
		}
		return false
	}
	require := func(db, name string, actions ...string) error {
		for _, action := range actions {
			if !has(db, name, action, false) {
				return setupError(SetupFailed, "missing required privilege: "+action+" on "+db+"."+name, nil)
			}
		}
		return nil
	}
	if err = require(s.db.Name(), "", "listCollections"); err != nil {
		return err
	}
	owned := []string{leasesCollection, resumesCollection, deadLettersCollection}
	for _, c := range configs {
		for _, name := range observedCollections(c) {
			if err = require(s.db.Name(), name, "find", "changeStream"); err != nil {
				return err
			}
		}
		owned = append(owned, c.ViewName)
	}
	for _, name := range owned {
		if err = require(s.db.Name(), name, "find", "insert", "update", "remove", "createCollection", "createIndex", "listIndexes"); err != nil {
			return err
		}
	}
	if s.sharded {
		return require("config", "collections", "find")
	}
	return nil
}

func (s *setupDatabase) checkSharding(ctx context.Context, name string, owned bool, uuid bson.Binary) error {
	if !s.sharded {
		return nil
	}
	var metadata bson.Raw
	err := s.operation(ctx, func(ctx context.Context) error {
		db := s.db.Client().Database("config", options.Database().SetReadConcern(readconcern.Majority()).SetReadPreference(readpref.Primary()))
		return db.Collection("collections").FindOne(ctx, bson.D{{Key: "_id", Value: s.db.Name() + "." + name}}, options.FindOne().SetCollation(&options.Collation{Locale: "simple"})).Decode(&metadata)
	})
	if errors.Is(err, mongo.ErrNoDocuments) {
		return nil
	}
	if err != nil {
		return setupError(SetupFailed, "cannot inspect sharding metadata", err)
	}
	subtype, data, ok := metadata.Lookup("uuid").BinaryOK()
	if !ok || subtype != 4 || !bytes.Equal(data, uuid.Data) {
		return setupError(UnsupportedDeployment, "sharding metadata UUID is missing or inconsistent", nil)
	}
	unsplittable, validFlag := metadata.Lookup("unsplittable").BooleanOK()
	if metadata.Lookup("unsplittable").Type != 0 && !validFlag {
		return setupError(UnsupportedDeployment, "malformed sharding metadata", nil)
	}
	if unsplittable {
		return nil
	}
	key, ok := metadata.Lookup("key").DocumentOK()
	if !ok || owned || !matchingKeys(key, bson.D{{Key: "_id", Value: 1}}) {
		return setupError(UnsupportedDeployment, "unsupported shard key or sharded engine-owned collection: "+name, nil)
	}
	if len(s.db.Name())+1+len(name) > 235 {
		return setupError(UnsupportedDeployment, "sharded namespace exceeds 235 bytes", nil)
	}
	return nil
}
