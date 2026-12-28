package main

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

var now = time.Date(2027, 1, 10, 12, 0, 0, 0, time.UTC)

func writeSchema(t *testing.T, body string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "config_schema.json")
	if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

func lint(t *testing.T, env map[string]string, client *http.Client, args ...string) (int, string) {
	t.Helper()
	var out, errOut bytes.Buffer
	code := run(args, func(k string) string { return env[k] }, &out, &errOut, client, now)
	return code, out.String() + errOut.String()
}

const violating = `{"fields":[{"name":"client-secret","stringField":{}},{"name":"customer-api-key","stringField":{}}]}`

func TestSchemaErrorsExitTwoInBothModes(t *testing.T) {
	for name, body := range map[string]string{"empty": "", "invalid": "{", "no fields": `{"displayName":"x"}`} {
		for _, mode := range []string{"warn", "fail"} {
			code, out := lint(t, nil, nil, "--schema", writeSchema(t, body), "--mode", mode)
			if code != exitUsage || !strings.Contains(out, "No check took place") {
				t.Errorf("%s/%s: code %d, out %q", name, mode, code, out)
			}
		}
	}
	if code, _ := lint(t, nil, nil, "--schema", filepath.Join(t.TempDir(), "missing.json")); code != exitUsage {
		t.Errorf("missing file: code %d", code)
	}
}

func TestModes(t *testing.T) {
	p := writeSchema(t, violating)
	code, out := lint(t, nil, nil, "--schema", p, "--mode", "warn")
	if code != exitOK || !strings.Contains(out, `error: Field "client-secret" looks like a credential`) {
		t.Fatalf("warn: code %d out %q", code, out)
	}
	if code, _ := lint(t, nil, nil, "--schema", p, "--mode", "fail"); code != exitFindings {
		t.Fatalf("fail: code %d", code)
	}
	clean := writeSchema(t, `{"fields":[{"name":"client-secret","isSecret":true,"stringField":{}}]}`)
	if code, _ := lint(t, nil, nil, "--schema", clean, "--mode", "fail"); code != exitOK {
		t.Fatalf("clean fail: code %d", code)
	}
}

func TestAllowlistFromEnvAndGitHubFormat(t *testing.T) {
	env := map[string]string{
		"GITHUB_ACTIONS": "true",
		"ALLOW":          `[{"field":"customer-api-key","type":"string","reason":"tenant identifier header; not a credential"}]`,
	}
	code, out := lint(t, env, nil, "--schema", writeSchema(t, violating), "--mode", "fail", "--allowlist-env", "ALLOW")
	if code != exitFindings {
		t.Fatalf("code %d", code)
	}
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if !strings.HasPrefix(lines[0], `::error file=config_schema.json::Field "client-secret"`) || !strings.Contains(lines[0], "%0A  Fix 1:") {
		t.Fatalf("first line %q", lines[0])
	}
	if !strings.Contains(out, "::notice::Allowlisted: customer-api-key (tenant identifier header; not a credential)") {
		t.Fatalf("no allowlisted notice in %q", out)
	}
	last := lines[len(lines)-1]
	if !strings.HasPrefix(last, "::notice::secret-field-lint ") || !strings.Contains(last, "mode fail, allowlist sha256:") {
		t.Fatalf("last line %q", last)
	}
}

func TestBadAllowlistExitsTwo(t *testing.T) {
	env := map[string]string{"ALLOW": `{`}
	if code, _ := lint(t, env, nil, "--schema", writeSchema(t, violating), "--allowlist-env", "ALLOW"); code != exitUsage {
		t.Fatalf("code %d", code)
	}
}

func TestUsageErrors(t *testing.T) {
	p := writeSchema(t, violating)
	for name, args := range map[string][]string{
		"no schema":        {},
		"bad mode":         {"--schema", p, "--mode", "strict"},
		"registry no name": {"--schema", p, "--registry", "http://x"},
		"two allowlists":   {"--schema", p, "--allowlist-env", "A", "--allowlist-file", "f"},
	} {
		if code, _ := lint(t, nil, nil, args...); code != exitUsage {
			t.Errorf("%s: code %d", name, code)
		}
	}
}

// registry serves the registry API for baton-demo with one stable release.
// status other than 200 is returned for every request.
func registry(t *testing.T, status int, schema string) *httptest.Server {
	t.Helper()
	return registryVersions(t, status, map[string]string{"v1.0.0": schema}, "v1.0.0", "v1.0.0")
}

// registryVersions serves baton-demo with stable and latest at the given
// versions and a config schema for each version in schemas. An unknown path
// gets the registry's not-found body.
func registryVersions(t *testing.T, status int, schemas map[string]string, stable, latest string) *httptest.Server {
	t.Helper()
	const base = "/connectors/ConductorOne/baton-demo"
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		v := strings.TrimPrefix(r.URL.Path, base+"/versions/")
		schema, isVersion := schemas[v]
		switch {
		case status != http.StatusOK:
			w.WriteHeader(status)
		case r.URL.Path == base:
			_ = json.NewEncoder(w).Encode(map[string]any{"connector": map[string]any{"stable": stable, "latest": latest}})
		case isVersion && v != r.URL.Path:
			_ = json.NewEncoder(w).Encode(map[string]any{"release": map[string]any{"configSchema": schema}})
		default:
			w.WriteHeader(http.StatusNotFound)
			_, _ = w.Write([]byte(`{"code":5,"message":"not found"}`))
		}
	}))
}

func TestReleasedComparison(t *testing.T) {
	// region does not match the name test, so only SecretRemoved can fail the run.
	srv := registry(t, http.StatusOK, `{"fields":[{"name":"region","isSecret":true,"stringField":{}},{"name":"api-token","stringField":{}}]}`)
	defer srv.Close()
	p := writeSchema(t, `{"fields":[{"name":"region","stringField":{}},{"name":"api-token","isSecret":true,"stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", p, "--mode", "warn", "--registry", srv.URL, "--connector", "baton-demo")
	if code != exitOK {
		t.Fatalf("warn code %d", code)
	}
	for _, want := range []string{
		`Field "region" is secret in the released version`,
		`warning: Field "api-token" is plain text in the released version`,
		"Compared with released versions: v1.0.0 (stable, latest).",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in %q", want, out)
		}
	}
	code, _ = lint(t, nil, srv.Client(), "--schema", p, "--mode", "fail", "--registry", srv.URL, "--connector", "baton-demo")
	if code != exitFindings {
		t.Fatalf("fail code %d", code)
	}
}

func TestRegistryFailureStillRunsRules(t *testing.T) {
	srv := registry(t, http.StatusForbidden, "")
	defer srv.Close()
	code, out := lint(t, nil, srv.Client(), "--schema", writeSchema(t, violating), "--mode", "fail", "--registry", srv.URL, "--connector", "baton-demo")
	if code != exitFindings || !strings.Contains(out, "comparison with the released version is skipped") {
		t.Fatalf("code %d out %q", code, out)
	}
}

func TestNotReleased(t *testing.T) {
	srv := registry(t, http.StatusOK, `{"fields":[]}`)
	defer srv.Close()
	clean := writeSchema(t, `{"fields":[{"name":"region","stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", clean, "--mode", "fail", "--registry", srv.URL, "--connector", "baton-new")
	if code != exitOK || !strings.Contains(out, "ConductorOne/baton-new has no release in the registry") {
		t.Fatalf("code %d out %q", code, out)
	}
}

func TestNoReleasedSchema(t *testing.T) {
	srv := registry(t, http.StatusOK, "")
	defer srv.Close()
	clean := writeSchema(t, `{"fields":[{"name":"region","stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", clean, "--mode", "fail", "--registry", srv.URL, "--connector", "baton-demo")
	if code != exitOK || !strings.Contains(out, "none of its channel versions has a config schema") {
		t.Fatalf("code %d out %q", code, out)
	}
}

func TestWrongRegistryURLWarns(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`{"error":"not found"}`))
	}))
	defer srv.Close()
	clean := writeSchema(t, `{"fields":[{"name":"region","stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", clean, "--mode", "fail", "--registry", srv.URL+"/api/v1/catalog/lambda", "--connector", "baton-demo")
	if code != exitOK || !strings.Contains(out, "warning: Cannot read the released schema") || !strings.Contains(out, "check the registry URL") {
		t.Fatalf("code %d out %q", code, out)
	}
}

func TestUnreadableReleaseKeepsOtherVersions(t *testing.T) {
	srv := registryVersions(t, http.StatusOK, map[string]string{
		"v1.0.0": `{"fields":[{"name":"region","isSecret":true,"stringField":{}}]}`,
		"v1.1.0": `{"fields":"x"}`,
	}, "v1.0.0", "v1.1.0")
	defer srv.Close()
	p := writeSchema(t, `{"fields":[{"name":"region","stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", p, "--mode", "fail", "--registry", srv.URL, "--connector", "baton-demo")
	if code != exitFindings {
		t.Fatalf("code %d out %q", code, out)
	}
	for _, want := range []string{
		"Cannot read the config schema of released version v1.1.0 (latest)",
		"Compared with released versions: v1.0.0 (stable).",
		`Field "region" is secret in the released version`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("missing %q in %q", want, out)
		}
	}
}

func TestNoReadableReleaseWarns(t *testing.T) {
	srv := registry(t, http.StatusOK, `{"fields":"x"}`)
	defer srv.Close()
	clean := writeSchema(t, `{"fields":[{"name":"region","stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", clean, "--mode", "fail", "--registry", srv.URL, "--connector", "baton-demo")
	if code != exitOK || !strings.Contains(out, "No released config schema could be read") {
		t.Fatalf("code %d out %q", code, out)
	}
}

func TestUnknownStringTypeWarnsAndChecks(t *testing.T) {
	p := writeSchema(t, `{"fields":[{"name":"client-secret","stringField":{"type":"STRING_FIELD_TYPE_NEW"}}]}`)
	code, out := lint(t, nil, nil, "--schema", p, "--mode", "fail")
	if code != exitFindings || !strings.Contains(out, `"STRING_FIELD_TYPE_NEW", which this lint version does not know`) ||
		!strings.Contains(out, `Field "client-secret" looks like a credential`) {
		t.Fatalf("code %d out %q", code, out)
	}
}
