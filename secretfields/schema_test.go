package secretfields

import (
	"errors"
	"testing"
)

func TestParseConfiguration(t *testing.T) {
	c, err := ParseConfiguration([]byte(`{"fields":[
		{"name":"log-level","isOps":true,"stringField":{"defaultValue":"info"}},
		{"name":"api-token","isSecret":true,"stringField":{}},
		{"name":"cert","stringField":{"type":"STRING_FIELD_TYPE_FILE_UPLOAD"}},
		{"name":"groups","string_slice_field":{}},
		{"name":"headers","stringMapField":{}},
		{"name":"dry-run","boolField":{}},
		{"name":"page-size","intField":{}},
		{"name":"resource","resourceField":{}}
	]}`))
	if err != nil {
		t.Fatal(err)
	}
	want := []Field{
		{Name: "log-level", IsOps: true, Kind: KindString},
		{Name: "api-token", IsSecret: true, Kind: KindString},
		{Name: "cert", Kind: KindStringFileUpload},
		{Name: "groups", Kind: KindStringSlice},
		{Name: "headers", Kind: KindStringMap},
		{Name: "dry-run", Kind: KindBool},
		{Name: "page-size", Kind: KindInt},
		{Name: "resource", Kind: KindOther},
	}
	if len(c.Fields) != len(want) {
		t.Fatalf("got %d fields", len(c.Fields))
	}
	for i := range want {
		if c.Fields[i] != want[i] {
			t.Errorf("field %d = %+v, want %+v", i, c.Fields[i], want[i])
		}
	}
}

func TestParseConfigurationErrors(t *testing.T) {
	if _, err := ParseConfiguration([]byte(" \n")); !errors.Is(err, ErrEmptySchema) {
		t.Errorf("empty: %v", err)
	}
	for name, in := range map[string]string{ //nolint:gosec // schema fixtures, not credentials
		"invalid json":   `{"fields":`,
		"not an object":  `[]`,
		"no fields":      `{"displayName":"x"}`,
		"fields wrong":   `{"fields":{}}`,
		"no name":        `{"fields":[{"stringField":{}}]}`,
		"unknown type":   `{"fields":[{"name":"a","stringField":{"type":"STRING_FIELD_TYPE_NEW"}}]}`,
		"secret is text": `{"fields":[{"name":"a","isSecret":"yes","stringField":{}}]}`,
	} {
		if _, err := ParseConfiguration([]byte(in)); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}
