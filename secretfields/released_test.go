package secretfields

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestMain(m *testing.M) {
	retryBase = time.Millisecond
	os.Exit(m.Run())
}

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

func TestCompareReleasedSkipsKindsWhereSecretHasNoEffect(t *testing.T) {
	released := []*Configuration{cfg(
		Field{Name: "api-tokens", Kind: KindStringSlice, IsSecret: true},
		Field{Name: "oauth", Kind: KindStringOAuth2, IsSecret: true},
		Field{Name: "legacy-token", Kind: KindStringSlice, IsSecret: true},
		Field{Name: "client-secret", Kind: KindStringOAuth2},
	)}
	current := cfg(
		Field{Name: "api-tokens", Kind: KindStringSlice},
		Field{Name: "oauth", Kind: KindStringOAuth2},
		Field{Name: "legacy-token", Kind: KindString},
		Field{Name: "client-secret", Kind: KindString, IsSecret: true},
	)
	if got := CompareReleased(released, current); len(got) != 0 {
		t.Fatalf("got %+v, want no finding", got)
	}
}

// registryServer serves the connector and version routes of the registry
// API. A path that is not in routes gets HTTP 404.
func registryServer(t *testing.T, routes map[string]any) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, ok := routes[r.URL.Path]
		if !ok {
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":5,"message":"not found"}`))
			return
		}
		if status, isStatus := body.(int); isStatus {
			w.WriteHeader(status)
			return
		}
		_ = json.NewEncoder(w).Encode(body)
	}))
}

func connector(stable, preview, latest string) map[string]any {
	return map[string]any{"connector": map[string]any{"name": "baton-demo", "stable": stable, "preview": preview, "latest": latest}}
}

func release(schema string) map[string]any {
	return map[string]any{"release": map[string]any{"configSchema": schema}}
}

const demo = "/connectors/ConductorOne/baton-demo"

func TestFetchReleasedVersions(t *testing.T) {
	srv := registryServer(t, map[string]any{
		demo:                      connector("v1.0.0", "v1.0.0", "v1.1.0"),
		demo + "/versions/v1.0.0": release(`{"fields":[{"name":"api-token","isSecret":true,"stringField":{}}]}`),
		demo + "/versions/v1.1.0": release(`{"fields":[{"name":"api-token","stringField":{}}]}`),
	})
	defer srv.Close()
	got, err := FetchReleased(context.Background(), srv.Client(), srv.URL+"/", "ConductorOne", "baton-demo")
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 2 || got[0].Version != "v1.0.0" || len(got[0].Channels) != 2 || got[0].Channels[1] != "preview" ||
		got[1].Version != "v1.1.0" || got[1].Channels[0] != "latest" || !got[0].Config.Fields[0].IsSecret {
		t.Fatalf("got %+v", got)
	}
}

func TestFetchReleasedSkipsVersionWithoutSchema(t *testing.T) {
	srv := registryServer(t, map[string]any{
		demo:                      connector("v1.0.0", "", "v1.1.0"),
		demo + "/versions/v1.0.0": release(""),
		demo + "/versions/v1.1.0": release(`{"fields":[]}`),
	})
	defer srv.Close()
	got, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if err != nil || len(got) != 1 || got[0].Version != "v1.1.0" {
		t.Fatalf("got %+v, err %v", got, err)
	}
}

func TestFetchReleasedNotReleased(t *testing.T) {
	for name, routes := range map[string]map[string]any{
		"unknown connector": {},
		"no channel":        {demo: connector("", "", "")},
	} {
		srv := registryServer(t, routes)
		_, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
		srv.Close()
		if !errors.Is(err, ErrNotReleased) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestFetchReleasedNoSchema(t *testing.T) {
	srv := registryServer(t, map[string]any{
		demo:                      connector("v1.0.0", "v1.0.0", "v1.0.0"),
		demo + "/versions/v1.0.0": release(""),
	})
	defer srv.Close()
	_, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if !errors.Is(err, ErrNoReleasedSchema) {
		t.Fatalf("err = %v", err)
	}
}

func TestFetchReleasedErrors(t *testing.T) {
	for name, routes := range map[string]map[string]any{
		"rate limited":  {demo: http.StatusTooManyRequests},
		"version error": {demo: connector("v1.0.0", "", ""), demo + "/versions/v1.0.0": http.StatusInternalServerError},
	} {
		srv := registryServer(t, routes)
		_, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
		srv.Close()
		if err == nil || errors.Is(err, ErrNotReleased) || errors.Is(err, ErrNoReleasedSchema) {
			t.Errorf("%s: err = %v", name, err)
		}
	}
}

func TestFetchReleasedRetries(t *testing.T) {
	var calls atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == demo && calls.Add(1) <= 2 {
			w.WriteHeader(http.StatusTooManyRequests)
			return
		}
		switch r.URL.Path {
		case demo:
			_ = json.NewEncoder(w).Encode(connector("v1.0.0", "", ""))
		default:
			_ = json.NewEncoder(w).Encode(release(`{"fields":[]}`))
		}
	}))
	defer srv.Close()
	got, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if err != nil || len(got) != 1 || calls.Load() != 3 {
		t.Fatalf("got %+v, err %v, calls %d", got, err, calls.Load())
	}
}

func TestFetchReleasedRetryLimits(t *testing.T) {
	for name, tc := range map[string]struct {
		status int
		calls  int32
	}{
		"rate limit tried 3 times":   {http.StatusTooManyRequests, 3},
		"server error tried 3 times": {http.StatusBadGateway, 3},
		"client error tried once":    {http.StatusForbidden, 1},
	} {
		var calls atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			calls.Add(1)
			w.WriteHeader(tc.status)
		}))
		_, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
		srv.Close()
		if err == nil || calls.Load() != tc.calls {
			t.Errorf("%s: err %v, calls %d", name, err, calls.Load())
		}
		if tc.calls == 3 && !strings.Contains(err.Error(), "after 3 tries") {
			t.Errorf("%s: err %v", name, err)
		}
	}
}

func TestFetchReleasedStopsWhenContextEnds(t *testing.T) {
	old := retryBase
	retryBase = time.Hour
	defer func() { retryBase = old }()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusTooManyRequests)
	}))
	defer srv.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := FetchReleased(ctx, srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if !errors.Is(err, context.DeadlineExceeded) || time.Since(start) > 2*time.Second {
		t.Fatalf("err %v after %s", err, time.Since(start))
	}
}

func TestParseRetryAfter(t *testing.T) {
	for in, want := range map[string]time.Duration{
		"3": 3 * time.Second, " 1 ": time.Second, "0": 0, "-2": 0, "": 0,
		"Wed, 21 Oct 2026 07:28:00 GMT": 0,
	} {
		if got := parseRetryAfter(in); got != want {
			t.Errorf("parseRetryAfter(%q) = %s, want %s", in, got, want)
		}
	}
}

func TestFetchReleasedKeepsVersionsThatParse(t *testing.T) {
	srv := registryServer(t, map[string]any{
		demo:                      connector("v1.0.0", "", "v1.1.0"),
		demo + "/versions/v1.0.0": release(`{"fields":[{"name":"api-token","isSecret":true,"stringField":{}}]}`),
		demo + "/versions/v1.1.0": release(`{"fields":"x"}`),
	})
	defer srv.Close()
	got, err := FetchReleased(context.Background(), srv.Client(), srv.URL, "ConductorOne", "baton-demo")
	if err != nil || len(got) != 2 {
		t.Fatalf("got %+v, err %v", got, err)
	}
	if got[0].Err != nil || got[0].Config == nil || got[1].Err == nil || got[1].Config != nil || got[1].Version != "v1.1.0" {
		t.Fatalf("got %+v", got)
	}
}

func TestFetchReleasedOther404IsAnError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not found"}`))
	}))
	defer srv.Close()
	_, err := FetchReleased(context.Background(), srv.Client(), srv.URL+"/api/v1/catalog/lambda", "ConductorOne", "baton-demo")
	if err == nil || errors.Is(err, ErrNotReleased) || !strings.Contains(err.Error(), "check the registry URL") {
		t.Fatalf("err = %v", err)
	}
}

func TestIsRegistryNotFound(t *testing.T) {
	for body, want := range map[string]bool{
		`{"code":5,"message":"connector ConductorOne/x not found"}`: true,
		`{"code":3,"message":"bad"}`:                                false,
		`{"error":"not found"}`:                                     false,
		`not json`:                                                  false,
		``:                                                          false,
	} {
		if got := isRegistryNotFound(strings.NewReader(body)); got != want {
			t.Errorf("isRegistryNotFound(%q) = %v", body, got)
		}
	}
}
