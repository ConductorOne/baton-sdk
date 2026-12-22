package main

import (
	"bytes"
	"encoding/base64"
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
		"no schema":       {},
		"bad mode":        {"--schema", p, "--mode", "strict"},
		"catalog no name": {"--schema", p, "--released-catalog", "http://x"},
		"two allowlists":  {"--schema", p, "--allowlist-env", "A", "--allowlist-file", "f"},
	} {
		if code, _ := lint(t, nil, nil, args...); code != exitUsage {
			t.Errorf("%s: code %d", name, code)
		}
	}
}

func catalog(t *testing.T, status int, schema string) *httptest.Server {
	t.Helper()
	return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if status != http.StatusOK {
			w.WriteHeader(status)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"connectors": map[string]any{"id": map[string]any{
			"name": "baton-demo", "org": "ConductorOne",
			"channels": map[string]any{"stable": map[string]any{"version": "v1.0.0", "configSchema": base64.StdEncoding.EncodeToString([]byte(schema))}},
		}}})
	}))
}

func TestReleasedComparison(t *testing.T) {
	srv := catalog(t, http.StatusOK, `{"fields":[{"name":"db-host-token","isSecret":true,"stringField":{}},{"name":"api-token","stringField":{}}]}`)
	defer srv.Close()
	p := writeSchema(t, `{"fields":[{"name":"db-host-token","stringField":{}},{"name":"api-token","isSecret":true,"stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", p, "--mode", "warn", "--released-catalog", srv.URL, "--connector", "baton-demo")
	if code != exitOK {
		t.Fatalf("warn code %d", code)
	}
	if !strings.Contains(out, `Field "db-host-token" is secret in the released version`) || !strings.Contains(out, `warning: Field "api-token" is plain text in the released version`) {
		t.Fatalf("out %q", out)
	}
	code, _ = lint(t, nil, srv.Client(), "--schema", p, "--mode", "fail", "--released-catalog", srv.URL, "--connector", "baton-demo")
	if code != exitFindings {
		t.Fatalf("fail code %d", code)
	}
}

func TestCatalogFailureStillRunsRules(t *testing.T) {
	srv := catalog(t, http.StatusBadGateway, "")
	defer srv.Close()
	code, out := lint(t, nil, srv.Client(), "--schema", writeSchema(t, violating), "--mode", "fail", "--released-catalog", srv.URL, "--connector", "baton-demo")
	if code != exitFindings || !strings.Contains(out, "comparison with the released version is skipped") {
		t.Fatalf("code %d out %q", code, out)
	}
}

func TestNotInCatalog(t *testing.T) {
	srv := catalog(t, http.StatusOK, `{"fields":[]}`)
	defer srv.Close()
	clean := writeSchema(t, `{"fields":[{"name":"region","stringField":{}}]}`)
	code, out := lint(t, nil, srv.Client(), "--schema", clean, "--mode", "fail", "--released-catalog", srv.URL, "--connector", "baton-new")
	if code != exitOK || !strings.Contains(out, "baton-new is not in the catalog") {
		t.Fatalf("code %d out %q", code, out)
	}
}
