package secretfields

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
)

// Configuration is the part of a c1.config.v1.Configuration (the protojson
// in config_schema.json) that the rule reads.
type Configuration struct {
	Fields []Field
}

// Field is one config field. Kind is a TypeLabel value. UnknownStringType
// holds a string field type that this version does not know. Such a field
// gets KindString, so the name test still applies.
type Field struct {
	Name              string
	IsSecret          bool
	IsOps             bool
	Kind              string
	UnknownStringType string
}

// Type labels. An allowlist entry records one of these in its type field.
const (
	KindString               = "string"
	KindStringMultiline      = "string:multiline"
	KindStringRandom         = "string:random"
	KindStringOAuth2         = "string:oauth2"
	KindStringFileUpload     = "string:file_upload"
	KindStringDerivedOptions = "string:connector_derived_options"
	KindStringSlice          = "string_slice"
	KindStringMap            = "string_map"
	KindBool                 = "bool"
	KindInt                  = "int"
	KindOther                = "other"
)

// allowKinds are the type labels that an allowlist entry can record: the
// kinds that can give UnmarkedCredential.
var allowKinds = map[string]struct{}{
	KindString: {}, KindStringMultiline: {}, KindStringRandom: {},
	KindStringDerivedOptions: {}, KindStringMap: {},
}

// SecretFlagHasEffect reports whether C1 stores a field of this kind
// differently when it is secret. C1 ignores the flag on string slices and
// OAuth2 fields, and bool, int and other fields cannot hold a credential.
func SecretFlagHasEffect(kind string) bool {
	switch kind {
	case KindString, KindStringMultiline, KindStringRandom, KindStringDerivedOptions,
		KindStringFileUpload, KindStringMap:
		return true
	}
	return false
}

var stringTypeKinds = map[string]string{
	"":                                            KindString,
	"STRING_FIELD_TYPE_TEXT_UNSPECIFIED":          KindString,
	"STRING_FIELD_TYPE_MULTILINE":                 KindStringMultiline,
	"STRING_FIELD_TYPE_RANDOM":                    KindStringRandom,
	"STRING_FIELD_TYPE_OAUTH2":                    KindStringOAuth2,
	"STRING_FIELD_TYPE_FILE_UPLOAD":               KindStringFileUpload,
	"STRING_FIELD_TYPE_CONNECTOR_DERIVED_OPTIONS": KindStringDerivedOptions,
}

// ErrEmptySchema is returned for an empty or whitespace-only schema.
var ErrEmptySchema = errors.New("config schema is empty")

// ParseConfiguration reads config_schema.json. It accepts camelCase and
// snake_case keys, because protojson accepts both.
func ParseConfiguration(data []byte) (*Configuration, error) {
	if len(bytes.TrimSpace(data)) == 0 {
		return nil, ErrEmptySchema
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		return nil, fmt.Errorf("config schema is not a JSON object: %w", err)
	}
	rawFields, ok := top["fields"]
	if !ok {
		return nil, errors.New(`config schema has no "fields" array`)
	}
	var raws []map[string]json.RawMessage
	if err := json.Unmarshal(rawFields, &raws); err != nil {
		return nil, fmt.Errorf(`config schema "fields" is not an array of objects: %w`, err)
	}
	cfg := &Configuration{Fields: make([]Field, 0, len(raws))}
	for i, raw := range raws {
		f, err := parseField(raw)
		if err != nil {
			return nil, fmt.Errorf("field %d: %w", i, err)
		}
		cfg.Fields = append(cfg.Fields, f)
	}
	return cfg, nil
}

func parseField(raw map[string]json.RawMessage) (Field, error) {
	var f Field
	if err := decodeKey(raw, &f.Name, "name"); err != nil {
		return f, err
	}
	if f.Name == "" {
		return f, errors.New("field has no name")
	}
	if err := decodeKey(raw, &f.IsSecret, "isSecret", "is_secret"); err != nil {
		return f, err
	}
	if err := decodeKey(raw, &f.IsOps, "isOps", "is_ops"); err != nil {
		return f, err
	}
	f.Kind = KindOther
	switch {
	case has(raw, "stringField", "string_field"):
		var sf struct {
			Type string `json:"type"`
		}
		if err := decodeKey(raw, &sf, "stringField", "string_field"); err != nil {
			return f, err
		}
		kind, ok := stringTypeKinds[sf.Type]
		if !ok {
			kind = KindString
			f.UnknownStringType = sf.Type
		}
		f.Kind = kind
	case has(raw, "stringSliceField", "string_slice_field"):
		f.Kind = KindStringSlice
	case has(raw, "stringMapField", "string_map_field"):
		f.Kind = KindStringMap
	case has(raw, "boolField", "bool_field"):
		f.Kind = KindBool
	case has(raw, "intField", "int_field"):
		f.Kind = KindInt
	}
	return f, nil
}

func has(raw map[string]json.RawMessage, keys ...string) bool {
	for _, k := range keys {
		if _, ok := raw[k]; ok {
			return true
		}
	}
	return false
}

func decodeKey(raw map[string]json.RawMessage, dst any, keys ...string) error {
	for _, k := range keys {
		if v, ok := raw[k]; ok {
			if err := json.Unmarshal(v, dst); err != nil {
				return fmt.Errorf("key %q: %w", k, err)
			}
			return nil
		}
	}
	return nil
}
