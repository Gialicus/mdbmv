package mdbmv

import (
	"context"
	"errors"
	"math/rand/v2"
	"strings"
	"time"

	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
)

// Setup validates and initializes durable database structures without launching
// processing. The database and its client remain owned by the caller.
func Setup(ctx context.Context, database *mongo.Database, configs []Config) error {
	normalized, err := NormalizeConfigs(configs)
	if err != nil {
		return err
	}
	if database == nil {
		return invalid("database is required")
	}
	timeout := normalized[0].Options.OperationTimeoutMs
	for _, c := range normalized {
		timeout = min(timeout, c.Options.OperationTimeoutMs)
	}
	s := setupDatabase{
		db:         database.Client().Database(database.Name(), options.Database().SetReadConcern(readconcern.Majority()).SetWriteConcern(writeconcern.Majority()).SetReadPreference(readpref.Primary())),
		timeout:    time.Duration(timeout) * time.Millisecond,
		joinFields: joinFields(normalized),
	}
	retry := normalized[0].Options
	for _, c := range normalized {
		retry.FlushAttemptLimit = min(retry.FlushAttemptLimit, c.Options.FlushAttemptLimit)
		retry.RetryMinMs = min(retry.RetryMinMs, c.Options.RetryMinMs)
		retry.RetryMaxMs = min(retry.RetryMaxMs, c.Options.RetryMaxMs)
	}
	for attempt := int64(0); attempt < retry.FlushAttemptLimit; attempt++ {
		err = s.prepare(ctx, normalized)
		if err == nil {
			return nil
		}
		if ctx.Err() != nil || !retryableSetupFailure(err) || attempt+1 == retry.FlushAttemptLimit {
			return err
		}
		ceiling := retry.RetryMinMs
		for n := int64(0); n < attempt && ceiling < retry.RetryMaxMs; n++ {
			ceiling = min(retry.RetryMaxMs, ceiling*2)
		}
		timer := time.NewTimer(time.Duration(rand.Int64N(min(ceiling, retry.RetryMaxMs)+1)) * time.Millisecond)
		select {
		case <-ctx.Done():
			timer.Stop()
			return setupError(SetupFailed, "setup canceled", ctx.Err())
		case <-timer.C:
		}
	}
	return err
}

func retryableSetupFailure(err error) bool {
	var public *Error
	if errors.As(err, &public) && public.Code != SetupFailed {
		return false
	}
	if mongo.IsNetworkError(err) || mongo.IsTimeout(err) || mongo.IsDuplicateKeyError(err) {
		return true
	}
	var server mongo.ServerError
	if errors.As(err, &server) {
		if server.HasErrorLabel("TransientTransactionError") || server.HasErrorLabel("UnknownTransactionCommitResult") {
			return true
		}
		for _, code := range []int{6, 7, 24, 50, 89, 91, 112, 189, 244, 251, 262, 10107, 11600, 11602, 13435} {
			if server.HasErrorCode(code) {
				return true
			}
		}
	}
	return false
}

func (s *setupDatabase) prepare(ctx context.Context, normalized []NormalizedConfig) error {
	if err := s.deployment(ctx, normalized); err != nil {
		return err
	}
	namespaceLimit := 255
	views := make([]setupView, 0, len(normalized))
	owned := ownedCollections(normalized)
	for _, c := range normalized {
		v := setupView{config: c}
		for _, name := range observedCollections(c) {
			if len(s.db.Name())+1+len(name) > namespaceLimit {
				return setupError(UnsupportedDeployment, "namespace exceeds server byte limit", nil)
			}
			metadata, err := s.collection(ctx, name, true, false)
			if err != nil {
				return err
			}
			v.identities = append(v.identities, inputIdentity{Collection: name, UUID: *metadata.UUID})
		}
		views = append(views, v)
	}
	for _, name := range owned {
		if len(s.db.Name())+1+len(name) > namespaceLimit {
			return setupError(UnsupportedDeployment, "namespace exceeds server byte limit", nil)
		}
		metadata, err := s.collection(ctx, name, false, true)
		if err != nil {
			return err
		}
		if metadata != nil {
			if _, err = s.checkIndexes(ctx, name); err != nil {
				return err
			}
		}
	}
	for _, v := range views {
		if _, err := s.inspectState(ctx, v); err != nil {
			return preserveSetupError(err, "cannot inspect durable state")
		}
	}
	if err := s.createStructures(ctx, owned); err != nil {
		return err
	}
	for _, v := range views {
		if err := s.initialize(ctx, v); err != nil {
			return err
		}
	}
	return nil
}

type setupDatabase struct {
	closeContext  func() (context.Context, context.CancelFunc)
	recordCleanup func(error)
	db            *mongo.Database
	timeout       time.Duration
	sharded       bool
	joinFields    map[string][]string
}

func joinFields(configs []NormalizedConfig) map[string][]string {
	fields := map[string][]string{}
	for _, c := range configs {
		fields[c.Source.Collection] = append(fields[c.Source.Collection], "_id")
		for _, l := range c.Lookups {
			fields[c.Source.Collection] = append(fields[c.Source.Collection], l.LocalField)
			fields[l.Collection] = append(fields[l.Collection], "_id")
		}
	}
	return fields
}

func ownedCollections(configs []NormalizedConfig) []string {
	names := []string{leasesCollection, resumesCollection, deadLettersCollection}
	for _, c := range configs {
		names = append(names, c.ViewName)
	}
	return names
}

func observedCollections(c NormalizedConfig) []string {
	names := []string{c.Source.Collection}
	seen := map[string]bool{c.Source.Collection: true}
	for _, l := range c.Lookups {
		if !seen[l.Collection] {
			names = append(names, l.Collection)
			seen[l.Collection] = true
		}
	}
	return names
}

func setupError(code ErrorCode, message string, cause error) error {
	return &Error{Code: code, Message: message, Cause: cause}
}

func (s *setupDatabase) collection(ctx context.Context, name string, required, owned bool) (*mongo.CollectionSpecification, error) {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	specs, err := s.db.ListCollectionSpecifications(ctx, bson.D{{Key: "name", Value: name}})
	if err != nil {
		return nil, setupError(SetupFailed, "cannot read collection metadata", err)
	}
	if len(specs) == 0 {
		if required {
			return nil, setupError(UnsupportedDeployment, "observed collection is missing: "+name, nil)
		}
		return nil, nil
	}
	c := specs[0]
	if c.Type != "collection" || c.ReadOnly || c.UUID == nil || c.UUID.Subtype != 4 || len(c.UUID.Data) != 16 {
		return nil, setupError(UnsupportedDeployment, "ordinary collection with UUID required: "+name, nil)
	}
	if !simpleCollation(c.Options.Lookup("collation")) {
		return nil, setupError(UnsupportedDeployment, "simple default collation required: "+name, nil)
	}
	if capped, _ := c.Options.Lookup("capped").BooleanOK(); capped || c.Options.Lookup("timeseries").Type != 0 {
		return nil, setupError(UnsupportedDeployment, "unsupported collection options: "+name, nil)
	}
	if encrypted := c.Options.Lookup("encryptedFields"); encrypted.Type != 0 {
		if owned || encryptedJoinField(encrypted, s.joinFields[name]) {
			return nil, setupError(UnsupportedDeployment, "encrypted join fields or engine-owned encryption are unsupported: "+name, nil)
		}
	}
	if owned {
		if validator, ok := c.Options.Lookup("validator").DocumentOK(); ok && len(validator) > 5 {
			return nil, setupError(UnsupportedDeployment, "validators on engine-owned collections are unsupported: "+name, nil)
		}
		for _, key := range []string{"clusteredIndex"} {
			if c.Options.Lookup(key).Type != 0 {
				return nil, setupError(UnsupportedDeployment, "incompatible collection option: "+key, nil)
			}
		}
	}
	if strings.HasPrefix(name, "system.") {
		return nil, setupError(UnsupportedDeployment, "system namespace is unsupported", nil)
	}
	if err := s.checkSharding(ctx, name, owned, *c.UUID); err != nil {
		return nil, err
	}
	return &c, nil
}

// Encryption of an ancestor also encrypts every descendant traversal. Metadata
// is inspected without reading/decrypting documents or interpreting ciphertext.
func encryptedJoinField(metadata bson.RawValue, joins []string) bool {
	doc, ok := metadata.DocumentOK()
	if !ok {
		return true
	}
	fields, ok := doc.Lookup("fields").ArrayOK()
	if !ok {
		return true
	}
	values, err := fields.Values()
	if err != nil {
		return true
	}
	for _, value := range values {
		field, ok := value.DocumentOK()
		if !ok {
			return true
		}
		path, ok := field.Lookup("path").StringValueOK()
		if !ok || path == "" {
			return true
		}
		for _, join := range joins {
			if join == path || strings.HasPrefix(join, path+".") || strings.HasPrefix(path, join+".") {
				return true
			}
		}
	}
	return false
}
