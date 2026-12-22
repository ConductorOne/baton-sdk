package secretfields

import (
	"sort"
	"time"
)

// FindingKind names one rule result.
type FindingKind string

const (
	// UnmarkedCredential is a field whose name looks like a credential and
	// that is not secret. It is the only kind an allowlist entry can suppress.
	UnmarkedCredential FindingKind = "UnmarkedCredential"
	// UnmarkedFileUpload is a FILE_UPLOAD string field that is not secret.
	UnmarkedFileUpload FindingKind = "UnmarkedFileUpload"
	// SecretSlice is a string slice field marked secret. C1 stores slices as
	// plain text and drops the flag.
	SecretSlice FindingKind = "SecretSlice"
	// CredentialSlice is a string slice field whose name looks like a
	// credential.
	CredentialSlice FindingKind = "CredentialSlice"
	// SecretRemoved is a field that is secret in a released schema and plain
	// text in the current schema.
	SecretRemoved FindingKind = "SecretRemoved"
	// BecameSecret is a field that is plain text in a released schema and
	// secret in the current schema. It is a warning: saved plain-text values
	// fail at sync until support enters them again.
	BecameSecret FindingKind = "BecameSecret"
)

// Finding is one rule result for one field.
type Finding struct {
	Field string
	Kind  FindingKind
}

// AllowedField is a field that an allowlist entry suppressed.
type AllowedField struct {
	Field     string
	Reason    string
	Temporary bool
}

// Report is the result of Check.
type Report struct {
	Violations   []Finding
	Allowlisted  []AllowedField
	Stale        []StaleEntry
	Expired      []AllowEntry
	ExpiringSoon []AllowEntry
}

// Check runs the type rules and the name test on cfg, and applies the
// allowlist. now decides which entries have expired.
func Check(cfg *Configuration, allow []AllowEntry, now time.Time) Report {
	var r Report
	active := activeEntries(allow, now, &r)
	used := map[string]bool{}
	fields := map[string]Field{}

	for _, f := range cfg.Fields {
		fields[f.Name] = f
		kind, ok := evaluate(f)
		if !ok {
			continue
		}
		entry, hasEntry := active[f.Name]
		if kind != UnmarkedCredential || !hasEntry {
			r.Violations = append(r.Violations, Finding{Field: f.Name, Kind: kind})
			continue
		}
		used[f.Name] = true
		if entry.Type != "" && entry.Type != f.Kind {
			r.Stale = append(r.Stale, StaleEntry{Entry: entry, Reason: StaleTypeChanged, FieldKind: f.Kind})
			r.Violations = append(r.Violations, Finding{Field: f.Name, Kind: kind})
			continue
		}
		r.Allowlisted = append(r.Allowlisted, AllowedField{Field: f.Name, Reason: entry.Reason, Temporary: entry.Temporary})
	}

	for name, entry := range active {
		if used[name] {
			continue
		}
		f, ok := fields[name]
		switch {
		case !ok:
			r.Stale = append(r.Stale, StaleEntry{Entry: entry, Reason: StaleFieldMissing})
		case f.IsSecret:
			r.Stale = append(r.Stale, StaleEntry{Entry: entry, Reason: StaleNowSecret, FieldKind: f.Kind})
		default:
			if kind, bad := evaluate(f); bad && kind != UnmarkedCredential {
				r.Stale = append(r.Stale, StaleEntry{Entry: entry, Reason: StaleNotSuppressible, FieldKind: f.Kind})
			} else {
				r.Stale = append(r.Stale, StaleEntry{Entry: entry, Reason: StaleNotNeeded, FieldKind: f.Kind})
			}
		}
	}
	sort.Slice(r.Stale, func(i, j int) bool { return r.Stale[i].Entry.Field < r.Stale[j].Entry.Field })
	return r
}

// evaluate applies the type rules to one field. It returns false when the
// field has no finding.
func evaluate(f Field) (FindingKind, bool) {
	if f.IsOps {
		return "", false
	}
	switch f.Kind {
	case KindString, KindStringMultiline, KindStringRandom, KindStringDerivedOptions, KindStringMap:
		if !f.IsSecret && IsCredentialName(f.Name) {
			return UnmarkedCredential, true
		}
	case KindStringFileUpload:
		if !f.IsSecret {
			return UnmarkedFileUpload, true
		}
	case KindStringSlice:
		if f.IsSecret {
			return SecretSlice, true
		}
		if IsCredentialName(f.Name) {
			return CredentialSlice, true
		}
	}
	return "", false
}
