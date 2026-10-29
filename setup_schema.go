package mdbmv

import (
	"bytes"
	"go.mongodb.org/mongo-driver/v2/bson"
)

func validateFingerprint(r bson.Raw, fp string) error {
	value, ok := r.Lookup("configFingerprint").StringValueOK()
	if !ok {
		return setupError(StateMismatch, "missing or malformed fingerprint", nil)
	}
	if value != fp {
		return setupError(ConfigMismatch, "persisted configuration differs", nil)
	}
	version, ok := r.Lookup("schemaVersion").Int32OK()
	if !ok || version != 2 {
		return setupError(StateMismatch, "unsupported persistence schema", nil)
	}
	return nil
}

func validateLease(r bson.Raw, v setupView) error {
	if err := validateFingerprint(r, v.config.Fingerprint()); err != nil {
		return err
	}
	bad := func() error { return setupError(StateMismatch, "malformed lease record", nil) }
	for _, name := range []string{"fence", "guardSeq", "refreshGeneration"} {
		n, ok := r.Lookup(name).Int64OK()
		if !ok || n < 0 {
			return bad()
		}
	}
	for _, name := range []string{"broken", "needsRefresh", "holderReady", "workPending", "progressExpected"} {
		if _, ok := r.Lookup(name).BooleanOK(); !ok {
			return bad()
		}
	}
	for _, name := range []string{"holder", "brokenReason"} {
		if value := r.Lookup(name); value.Type != bson.TypeNull && value.Type != bson.TypeString {
			return bad()
		}
	}
	for _, name := range []string{"expiresAt", "updatedAt"} {
		if r.Lookup(name).Type != bson.TypeDateTime {
			return bad()
		}
	}
	for _, name := range []string{"lastHeartbeatAt", "lastProgressAt"} {
		if value := r.Lookup(name); value.Type != bson.TypeNull && value.Type != bson.TypeDateTime {
			return bad()
		}
	}
	refresh, ok := r.Lookup("refresh").DocumentOK()
	if !ok {
		return bad()
	}
	phase, ok := refresh.Lookup("phase").StringValueOK()
	if !ok {
		return bad()
	}
	switch phase {
	case "none", "preparing", "scanning", "reconciling", "catchingUp":
	default:
		return bad()
	}
	boundary := refresh.Lookup("boundary")
	if boundary.Type != bson.TypeNull && boundary.Type != bson.TypeTimestamp {
		return bad()
	}
	if phase == "preparing" && boundary.Type != bson.TypeNull {
		return bad()
	}
	// A completed refresh preserves its boundary for diagnostics (§11.2).
	if (phase == "scanning" || phase == "reconciling" || phase == "catchingUp") && boundary.Type != bson.TypeTimestamp {
		return bad()
	}
	arr, ok := r.Lookup("inputIdentities").ArrayOK()
	if !ok {
		return bad()
	}
	values, err := arr.Values()
	if err != nil || len(values) != len(v.identities) {
		return bad()
	}
	for i, value := range values {
		doc, ok := value.DocumentOK()
		if !ok {
			return bad()
		}
		name, ok := doc.Lookup("collection").StringValueOK()
		if !ok || name != v.identities[i].Collection {
			return bad()
		}
		subtype, data, ok := doc.Lookup("uuid").BinaryOK()
		if !ok || subtype != 4 || !bytes.Equal(data, v.identities[i].UUID.Data) {
			return setupError(StateMismatch, "observed collection identity changed", nil)
		}
	}
	return nil
}

func validateResume(r bson.Raw, fp string) error {
	if err := validateFingerprint(r, fp); err != nil {
		return err
	}
	bad := func() error { return setupError(StateMismatch, "malformed resume record", nil) }
	if r.Lookup("_id").Type != bson.TypeObjectID || r.Lookup("viewName").Type != bson.TypeString || r.Lookup("collection").Type != bson.TypeString || r.Lookup("updatedAt").Type != bson.TypeDateTime {
		return bad()
	}
	for _, name := range []string{"resumeGeneration", "revision"} {
		n, ok := r.Lookup(name).Int64OK()
		if !ok || n < 0 {
			return bad()
		}
	}
	if value := r.Lookup("lastCommitId"); value.Type != bson.TypeNull && value.Type != bson.TypeString {
		return bad()
	}
	position, ok := r.Lookup("position").DocumentOK()
	if !ok {
		return bad()
	}
	kind, ok := position.Lookup("kind").StringValueOK()
	if !ok {
		return bad()
	}
	elems, err := position.Elements()
	if err != nil {
		return bad()
	}
	switch kind {
	case "uninitialized":
		if len(elems) != 1 || r.Lookup("revision").Int64() != 0 || r.Lookup("lastCommitId").Type != bson.TypeNull {
			return bad()
		}
	case "operationTime":
		if len(elems) != 2 || position.Lookup("value").Type != bson.TypeTimestamp {
			return bad()
		}
	case "resumeAfter":
		if len(elems) != 2 || position.Lookup("value").Type != bson.TypeEmbeddedDocument {
			return bad()
		}
	default:
		return bad()
	}
	return nil
}
