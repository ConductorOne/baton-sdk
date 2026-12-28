package secretfields

import (
	"testing"
	"time"
)

var now = time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)

func date(s string) *Date {
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		panic(err)
	}
	return &Date{t}
}

func cfg(fields ...Field) *Configuration { return &Configuration{Fields: fields} }

func TestAllowSuppressesOnlyUnmarkedCredential(t *testing.T) {
	c := cfg(
		Field{Name: "customer-api-key", Kind: KindString},
		Field{Name: "key-file", Kind: KindStringFileUpload},
		Field{Name: "api-token", Kind: KindStringSlice},
	)
	allow := []AllowEntry{
		{Field: "customer-api-key", Type: KindString, Reason: "tenant identifier header"},
		{Field: "key-file", Type: KindStringFileUpload, Reason: "x"},
		{Field: "api-token", Type: KindStringSlice, Reason: "x"},
	}
	r := Check(c, allow, now)
	if len(r.Allowlisted) != 1 || r.Allowlisted[0].Field != "customer-api-key" {
		t.Fatalf("Allowlisted = %+v", r.Allowlisted)
	}
	if len(r.Violations) != 2 {
		t.Fatalf("Violations = %+v, want the file upload and the slice", r.Violations)
	}
	if len(r.Stale) != 2 || r.Stale[0].Reason != StaleNotSuppressible || r.Stale[1].Reason != StaleNotSuppressible {
		t.Fatalf("Stale = %+v", r.Stale)
	}
}

func TestAllowTypeChangeStopsSuppressing(t *testing.T) {
	c := cfg(Field{Name: "api-key", Kind: KindStringMultiline})
	r := Check(c, []AllowEntry{{Field: "api-key", Type: KindString, Reason: "public half"}}, now)
	if len(r.Allowlisted) != 0 || len(r.Violations) != 1 {
		t.Fatalf("type change must not suppress: %+v", r)
	}
	if len(r.Stale) != 1 || r.Stale[0].Reason != StaleTypeChanged || r.Stale[0].FieldKind != KindStringMultiline {
		t.Fatalf("Stale = %+v", r.Stale)
	}
}

func TestAllowStaleReasons(t *testing.T) {
	c := cfg(
		Field{Name: "now-secret-token", Kind: KindString, IsSecret: true},
		Field{Name: "display-name", Kind: KindString},
	)
	allow := []AllowEntry{
		{Field: "gone-token", Type: KindString, Reason: "x"},
		{Field: "now-secret-token", Type: KindString, Reason: "x"},
		{Field: "display-name", Type: KindString, Reason: "x"},
	}
	r := Check(c, allow, now)
	want := map[string]StaleReason{"gone-token": StaleFieldMissing, "now-secret-token": StaleNowSecret, "display-name": StaleNotNeeded}
	if len(r.Stale) != len(want) {
		t.Fatalf("Stale = %+v", r.Stale)
	}
	for _, s := range r.Stale {
		if want[s.Entry.Field] != s.Reason {
			t.Errorf("%s: reason %s, want %s", s.Entry.Field, s.Reason, want[s.Entry.Field])
		}
	}
}

func TestAllowExpiry(t *testing.T) {
	c := cfg(Field{Name: "a-token", Kind: KindString}, Field{Name: "b-token", Kind: KindString}, Field{Name: "c-token", Kind: KindString})
	allow := []AllowEntry{
		{Field: "a-token", Type: KindString, Reason: "x", Temporary: true, Expires: date("2027-01-09")},
		{Field: "b-token", Type: KindString, Reason: "x", Temporary: true, Expires: date("2027-01-10")},
		{Field: "c-token", Type: KindString, Reason: "x", Temporary: true, Expires: date("2027-03-01")},
	}
	r := Check(c, allow, now)
	if len(r.Expired) != 1 || r.Expired[0].Field != "a-token" {
		t.Fatalf("Expired = %+v", r.Expired)
	}
	if len(r.ExpiringSoon) != 1 || r.ExpiringSoon[0].Field != "b-token" {
		t.Fatalf("ExpiringSoon = %+v (an entry is valid through its expires day)", r.ExpiringSoon)
	}
	if len(r.Violations) != 1 || r.Violations[0].Field != "a-token" {
		t.Fatalf("Violations = %+v", r.Violations)
	}
	if len(r.Allowlisted) != 2 || !r.Allowlisted[0].Temporary {
		t.Fatalf("Allowlisted = %+v", r.Allowlisted)
	}
}

func TestParseAllowlist(t *testing.T) {
	got, err := ParseAllowlist(`[{"field":"api-key","type":"string","reason":"public half","temporary":true,"expires":"2027-03-31"}]`)
	if err != nil || len(got) != 1 || got[0].Expires.Format(time.DateOnly) != "2027-03-31" {
		t.Fatalf("got %+v, %v", got, err)
	}
	if got, err := ParseAllowlist("  "); err != nil || got != nil {
		t.Fatalf("empty: %+v, %v", got, err)
	}
	for name, in := range map[string]string{
		"not json":           `{`,
		"no field":           `[{"type":"string","reason":"x"}]`,
		"duplicate":          `[{"field":"a","type":"string","reason":"x"},{"field":"a","type":"string","reason":"y"}]`,
		"temporary no date":  `[{"field":"a","type":"string","reason":"x","temporary":true}]`,
		"bad date":           `[{"field":"a","type":"string","reason":"x","expires":"31/03/2027"}]`,
		"no type":            `[{"field":"a","reason":"x"}]`,
		"unknown type":       `[{"field":"a","type":"String","reason":"x"}]`,
		"type not coverable": `[{"field":"a","type":"string:file_upload","reason":"x"}]`,
		"no reason":          `[{"field":"a","type":"string"}]`,
		"blank reason":       `[{"field":"a","type":"string","reason":"  "}]`,
		"unknown key":        `[{"field":"a","type":"string","reason":"x","expire":"2027-03-31"}]`,
		"trailing data":      `[{"field":"a","type":"string","reason":"x"}] []`,
	} {
		if _, err := ParseAllowlist(in); err == nil {
			t.Errorf("%s: want error", name)
		}
	}
}

func TestAllowlistHashIsStable(t *testing.T) {
	a := []AllowEntry{{Field: "x", Reason: "y"}}
	if AllowlistHash(a) != AllowlistHash([]AllowEntry{{Field: "x", Reason: "y"}}) {
		t.Fatal("hash is not stable")
	}
	if AllowlistHash(nil) != AllowlistHash([]AllowEntry{}) {
		t.Fatal("nil and empty must hash the same")
	}
	if AllowlistHash(a) == AllowlistHash(nil) {
		t.Fatal("hash does not change with content")
	}
}
