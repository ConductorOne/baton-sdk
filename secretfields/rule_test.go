package secretfields

import (
	"fmt"
	"testing"
	"time"
)

func TestCases(t *testing.T) {
	cases, err := Cases()
	if err != nil {
		t.Fatal(err)
	}
	if len(cases) == 0 {
		t.Fatal("empty test table")
	}
	for i, c := range cases {
		t.Run(fmt.Sprintf("%d_%s_%s", i, c.Name, c.Kind), func(t *testing.T) {
			got, _ := evaluate(c.Field())
			if got != c.Want {
				t.Fatalf("evaluate(%+v) = %q, want %q (%s)", c.Field(), got, c.Want, c.Note)
			}
			r := Check(&Configuration{Fields: []Field{c.Field()}}, nil, time.Now())
			if (len(r.Violations) == 1) != (c.Want != "") {
				t.Fatalf("Check violations = %v, want kind %q", r.Violations, c.Want)
			}
		})
	}
}

func TestSplitName(t *testing.T) {
	for in, want := range map[string]string{ //nolint:gosec // field names, not credentials
		"client-secret":     "client secret",
		"APIKey":            "api key",
		"APIKEY":            "apikey",
		"connectionString":  "connection string",
		"OAuthToken":        "o auth token",
		"a.b c_d-e":         "a b c d e",
		"oracle_JWT_issuer": "oracle jwt issuer",
	} {
		got := fmt.Sprint(SplitName(in))
		if got != "["+want+"]" {
			t.Errorf("SplitName(%q) = %s, want [%s]", in, got, want)
		}
	}
}
