package secretfields

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestCompareReleased(t *testing.T) {
	released := []*Configuration{
		cfg(Field{Name: "api-token", Kind: KindString, IsSecret: true}, Field{Name: "client-key", Kind: KindString}),
		cfg(Field{Name: "ops-token", Kind: KindString, IsOps: true, IsSecret: true}),
	}
	current := cfg(
		Field{Name: "api-token", Kind: KindString},
		Field{Name: "client-key", Kind: KindString, IsSecret: true},
		Field{Name: "ops-token", Kind: KindString, IsOps: true},
		Field{Name: "new-secret", Kind: KindString},
	)
	got := CompareReleased(released, current)
	want := []Finding{{Field: "api-token", Kind: SecretRemoved}, {Field: "client-key", Kind: BecameSecret}}
	if len(got) != len(want) || got[0] != want[0] || got[1] != want[1] {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

// catalogServer serves the catalog in two pages and records the query.
func catalogServer(t *testing.T, entries map[string]catalogEntry) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("org") != "ConductorOne" {
			t.Errorf("org query = %q", r.URL.Query().Get("org"))
		}
		var p catalogPage
		if r.URL.Query().Get("page_token") == "" {
			p = catalogPage{Connectors: map[string]catalogEntry{"x": {Name: "baton-other", Org: "ConductorOne"}}, NextPageToken: "p2"}
		} else {
			p = catalogPage{Connectors: entries}
		}
		_ = json.NewEncoder(w).Encode(p)
	}))
}

func b64(s string) string { return base64.StdEncoding.EncodeToString([]byte(s)) }

func TestFetchReleasedPagesAndDecodes(t *testing.T) {
	srv := catalogServer(t, map[string]catalogEntry{"id1": {
		Name: "baton-demo", Org: "ConductorOne",
		Channels: map[string]catalogChannel{
			"stable": {Version: "v1.0.0", ConfigSchema: b64(`{"fields":[{"name":"api-token","isSecret":true,"stringField":{}}]}`)},
			"latest": {Version: "v1.1.0", ConfigSchema: b64(`{"fields":[{"name":"api-token","stringField":{}}]}`)},
			"empty":  {Version: "v0.0.1"},
		},
	}})
	defer srv.Close()
	got, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Channel != "latest" || got[1].Channel != "stable" || !got[1].Config.Fields[0].IsSecret {
		t.Fatalf("got %+v", got)
	}
}

func TestFetchReleasedNotFound(t *testing.T) {
	srv := catalogServer(t, map[string]catalogEntry{})
	defer srv.Close()
	_, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if !errors.Is(err, ErrNotReleased) {
		t.Fatalf("err = %v", err)
	}
}

func TestFetchReleasedErrors(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	if _, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo"); err == nil || errors.Is(err, ErrNotReleased) {
		t.Fatalf("err = %v", err)
	}
	bad := catalogServer(t, map[string]catalogEntry{"id": {Name: "baton-demo", Org: "ConductorOne",
		Channels: map[string]catalogChannel{"stable": {ConfigSchema: "!!"}}}})
	defer bad.Close()
	if _, err := FetchReleased(context.Background(), bad.Client(), bad.URL, "ConductorOne", "baton-demo"); err == nil {
		t.Fatal("want a base64 error")
	}
}
