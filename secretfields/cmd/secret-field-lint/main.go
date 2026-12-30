// Command secret-field-lint checks a connector config_schema.json for
// credential-like fields that are not marked secret.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"runtime/debug"
	"strings"
	"time"

	"github.com/conductorone/baton-sdk/secretfields"
)

const readmeURL = "https://github.com/conductorone/baton-sdk/blob/main/secretfields/README.md"

const (
	exitOK       = 0
	exitFindings = 1
	exitUsage    = 2
)

func main() {
	os.Exit(run(os.Args[1:], os.Getenv, os.Stdout, os.Stderr, http.DefaultClient, time.Now()))
}

type options struct {
	schema        string
	allowlistEnv  string
	allowlistFile string
	mode          string
	registryURL   string
	connector     string
	org           string
	format        string
}

func run(args []string, getenv func(string) string, stdout, stderr io.Writer, client *http.Client, now time.Time) int {
	fs := flag.NewFlagSet("secret-field-lint", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var o options
	fs.StringVar(&o.schema, "schema", "", "path to config_schema.json (required)")
	fs.StringVar(&o.allowlistEnv, "allowlist-env", "", "name of the environment variable that holds the allowlist JSON")
	fs.StringVar(&o.allowlistFile, "allowlist-file", "", "path to a file that holds the allowlist JSON")
	fs.StringVar(&o.mode, "mode", "warn", "warn or fail")
	fs.StringVar(&o.registryURL, "registry", "", "registry API URL for the released-schema comparison, for example "+secretfields.DefaultRegistryURL)
	fs.StringVar(&o.connector, "connector", "", "connector repo name in the registry (required with --registry)")
	fs.StringVar(&o.org, "org", "ConductorOne", "connector org in the registry")
	fs.StringVar(&o.format, "format", "", "github or text (default github when GITHUB_ACTIONS=true)")
	if err := fs.Parse(args); err != nil {
		return exitUsage
	}
	if o.format == "" {
		o.format = "text"
		if getenv("GITHUB_ACTIONS") == "true" {
			o.format = "github"
		}
	}
	out := &printer{w: stdout, github: o.format == "github", file: "config_schema.json"}

	if err := o.validate(); err != nil {
		out.error(err.Error())
		return exitUsage
	}

	data, err := os.ReadFile(o.schema)
	if err != nil {
		out.error(fmt.Sprintf("Cannot read the config schema: %v. No check took place.", err))
		return exitUsage
	}
	cfg, err := secretfields.ParseConfiguration(data)
	if err != nil {
		out.error(fmt.Sprintf("The config schema is not valid: %v. No check took place.", err))
		return exitUsage
	}
	for _, f := range cfg.Fields {
		if f.UnknownStringType != "" {
			out.warning(fmt.Sprintf("Field %q has the string field type %q, which this lint version does not know. "+
				"The lint checks it as a plain string field. Update the lint version.", f.Name, f.UnknownStringType))
		}
	}

	allowJSON, err := o.allowlistJSON(getenv)
	if err != nil {
		out.error(err.Error())
		return exitUsage
	}
	allow, err := secretfields.ParseAllowlist(allowJSON)
	if err != nil {
		out.error(err.Error())
		return exitUsage
	}

	report := secretfields.Check(cfg, allow, now)
	failed := len(report.Violations) > 0
	for _, f := range report.Violations {
		out.error(violationMessage(f))
	}

	if o.registryURL != "" {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		released, err := secretfields.FetchReleased(ctx, client, o.registryURL, o.org, o.connector)
		cancel()
		switch {
		case errors.Is(err, secretfields.ErrNotReleased):
			out.notice(fmt.Sprintf("%s/%s has no release in the registry. No released schema to compare with. "+
				"If the connector is released, check --org and --connector.", o.org, o.connector))
		case errors.Is(err, secretfields.ErrNoReleasedSchema):
			out.warning(fmt.Sprintf("%s has releases, but none of its channel versions has a config schema in the registry. "+
				"The comparison with the released version is skipped. The other rules ran.", o.connector))
		case err != nil:
			out.warning(fmt.Sprintf("Cannot read the released schema: %v. The comparison with the released version is skipped. The other rules ran.", err))
		default:
			cfgs := make([]*secretfields.Configuration, 0, len(released))
			versions := make([]string, 0, len(released))
			for _, r := range released {
				label := fmt.Sprintf("%s (%s)", r.Version, strings.Join(r.Channels, ", "))
				if r.Err != nil {
					out.warning(fmt.Sprintf("Cannot read the config schema of released version %s: %v. This version is left out of the comparison.", label, r.Err))
					continue
				}
				cfgs = append(cfgs, r.Config)
				versions = append(versions, label)
			}
			if len(cfgs) == 0 {
				out.warning("No released config schema could be read. The comparison with the released version is skipped. The other rules ran.")
				break
			}
			out.notice("Compared with released versions: " + strings.Join(versions, "; ") + ".")
			for _, f := range secretfields.CompareReleased(cfgs, cfg) {
				if f.Kind == secretfields.SecretRemoved {
					failed = true
					out.error(violationMessage(f))
				} else {
					out.warning(becameSecretMessage(f.Field))
				}
			}
		}
	}

	for _, a := range report.Allowlisted {
		if a.Temporary {
			out.warning(fmt.Sprintf("Temporary allowlist entry: %s (%s) Mark the field secret before the entry expires.", a.Field, a.Reason))
		} else {
			out.notice(fmt.Sprintf("Allowlisted: %s (%s)", a.Field, a.Reason))
		}
	}
	for _, s := range report.Stale {
		out.warning(staleMessage(s))
	}
	for _, e := range report.Expired {
		out.warning(fmt.Sprintf("Allowlist entry for %q expired on %s and is ignored. Remove it from baton-admin.", e.Field, e.Expires.Format(time.DateOnly)))
	}
	for _, e := range report.ExpiringSoon {
		out.warning(fmt.Sprintf("Allowlist entry for %q expires on %s.", e.Field, e.Expires.Format(time.DateOnly)))
	}

	out.notice(fmt.Sprintf("secret-field-lint %s, mode %s, allowlist sha256:%s", version(), o.mode, secretfields.AllowlistHash(allow)[:12]))

	if failed && o.mode == "fail" {
		return exitFindings
	}
	return exitOK
}

func (o options) validate() error {
	if o.schema == "" {
		return errors.New("--schema is required")
	}
	if o.mode != "warn" && o.mode != "fail" {
		return fmt.Errorf("--mode must be warn or fail, not %q", o.mode)
	}
	if o.format != "github" && o.format != "text" {
		return fmt.Errorf("--format must be github or text, not %q", o.format)
	}
	if o.allowlistEnv != "" && o.allowlistFile != "" {
		return errors.New("use --allowlist-env or --allowlist-file, not both")
	}
	if o.registryURL != "" && o.connector == "" {
		return errors.New("--connector is required with --registry")
	}
	return nil
}

func (o options) allowlistJSON(getenv func(string) string) (string, error) {
	switch {
	case o.allowlistEnv != "":
		return getenv(o.allowlistEnv), nil
	case o.allowlistFile != "":
		b, err := os.ReadFile(o.allowlistFile)
		if err != nil {
			return "", fmt.Errorf("cannot read the allowlist: %w", err)
		}
		return string(b), nil
	}
	return "", nil
}

func violationMessage(f secretfields.Finding) string {
	switch f.Kind {
	case secretfields.UnmarkedCredential:
		return fmt.Sprintf("Field %q looks like a credential but is not marked secret.\n"+
			"  Fix 1: add field.WithIsSecret(true) (Go) or secret: true (axiomatic config.yaml).\n"+
			"  Fix 2: if it is not a credential, add an entry with a reason to\n"+
			"         baton-admin/secret-field-allowlist.yaml (needs Connector Engine approval).\n"+
			"  Rules and examples: %s", f.Field, readmeURL)
	case secretfields.UnmarkedFileUpload:
		return fmt.Sprintf("Field %q is a file upload and is not marked secret. File uploads hold keys and must be secret.\n"+
			"  Fix: add field.WithIsSecret(true). An allowlist entry cannot cover this rule.\n"+
			"  Rules and examples: %s", f.Field, readmeURL)
	case secretfields.SecretSlice:
		return fmt.Sprintf("Field %q is a string slice and is marked secret. C1 stores slices as plain text, so the flag has no effect.\n"+
			"  Fix: use a secret string field. An allowlist entry cannot cover this rule.\n"+
			"  Rules and examples: %s", f.Field, readmeURL)
	case secretfields.CredentialSlice:
		return fmt.Sprintf("Field %q is a string slice and its name looks like a credential. C1 cannot store a slice as a secret.\n"+
			"  Fix: use a secret string field. An allowlist entry cannot cover this rule.\n"+
			"  Rules and examples: %s", f.Field, readmeURL)
	case secretfields.BecameSecret:
		return becameSecretMessage(f.Field)
	case secretfields.SecretRemoved:
		return fmt.Sprintf("Field %q is secret in the released version and not secret in this PR.\n"+
			"  Fix: mark it secret again. An allowlist entry cannot cover this rule.\n"+
			"  Rules and examples: %s", f.Field, readmeURL)
	}
	return fmt.Sprintf("Field %q: %s", f.Field, f.Kind)
}

func becameSecretMessage(field string) string {
	return fmt.Sprintf("Field %q is plain text in the released version and secret in this PR. Tenants with a saved\n"+
		"  plain-text value fail at sync until support enters it again (CXE-1486). Plan the support step before the\n"+
		"  release, or keep the field plain text with a temporary allowlist entry until the support step is ready.", field)
}

func staleMessage(s secretfields.StaleEntry) string {
	e := s.Entry
	switch s.Reason {
	case secretfields.StaleFieldMissing:
		return fmt.Sprintf("Allowlist entry for %q: the field is not in the schema. Remove the entry from baton-admin.", e.Field)
	case secretfields.StaleNowSecret:
		return fmt.Sprintf("Allowlist entry for %q: the field is now secret. Remove the entry from baton-admin.", e.Field)
	case secretfields.StaleTypeChanged:
		return fmt.Sprintf("Allowlist entry for %q was approved for type %s, and the field is now type %s. "+
			"The entry no longer applies. Check the field again, and update or remove the entry in baton-admin.", e.Field, e.Type, s.FieldKind)
	case secretfields.StaleNotSuppressible:
		return fmt.Sprintf("Allowlist entry for %q: the field has a finding that an entry cannot cover. Remove the entry and fix the field.", e.Field)
	case secretfields.StaleNotNeeded:
		return fmt.Sprintf("Allowlist entry for %q: the field no longer needs an entry. Remove the entry from baton-admin.", e.Field)
	}
	return fmt.Sprintf("Allowlist entry for %q is stale (%s).", e.Field, s.Reason)
}

func version() string {
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" {
		return bi.Main.Version
	}
	return "(unknown)"
}

type printer struct {
	w      io.Writer
	github bool
	file   string
}

func (p *printer) error(msg string)   { p.print("error", msg) }
func (p *printer) warning(msg string) { p.print("warning", msg) }
func (p *printer) notice(msg string)  { p.print("notice", msg) }

func (p *printer) print(level, msg string) {
	if !p.github {
		fmt.Fprintf(p.w, "%s: %s\n", level, msg)
		return
	}
	loc := ""
	if level == "error" {
		loc = " file=" + p.file
	}
	fmt.Fprintf(p.w, "::%s%s::%s\n", level, loc, escapeAnnotation(msg))
}

// escapeAnnotation applies the GitHub workflow-command data encoding.
func escapeAnnotation(s string) string {
	return strings.NewReplacer("%", "%25", "\r", "%0D", "\n", "%0A").Replace(s)
}
