package secretfields

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// ExpiringSoonWindow is how long before expires the lint starts to warn.
const ExpiringSoonWindow = 14 * 24 * time.Hour

// AllowEntry is one allowlist entry for one connector, as baton-admin renders
// it into the verify caller.
type AllowEntry struct {
	Field     string `json:"field"`
	Type      string `json:"type,omitempty"`
	Reason    string `json:"reason"`
	Temporary bool   `json:"temporary,omitempty"`
	Expires   *Date  `json:"expires,omitempty"`
}

// Date is a calendar date in YYYY-MM-DD form. An entry is valid through the
// whole day, in UTC.
type Date struct{ time.Time }

func (d *Date) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	t, err := time.Parse(time.DateOnly, s)
	if err != nil {
		return fmt.Errorf("expires %q: want YYYY-MM-DD", s)
	}
	d.Time = t
	return nil
}

func (d Date) MarshalJSON() ([]byte, error) {
	return json.Marshal(d.Format(time.DateOnly))
}

// StaleReason says why an entry no longer applies.
type StaleReason string

const (
	StaleFieldMissing    StaleReason = "field_missing"
	StaleNowSecret       StaleReason = "now_secret"
	StaleTypeChanged     StaleReason = "type_changed"
	StaleNotNeeded       StaleReason = "not_needed"
	StaleNotSuppressible StaleReason = "not_suppressible"
)

// StaleEntry is an entry that does not match the schema. A type_changed entry
// does not suppress its field.
type StaleEntry struct {
	Entry     AllowEntry
	Reason    StaleReason
	FieldKind string
}

// ParseAllowlist reads the JSON array of entries. Empty input is an empty
// list.
func ParseAllowlist(data string) ([]AllowEntry, error) {
	if strings.TrimSpace(data) == "" {
		return nil, nil
	}
	var entries []AllowEntry
	if err := json.Unmarshal([]byte(data), &entries); err != nil {
		return nil, fmt.Errorf("allowlist is not a JSON array of entries: %w", err)
	}
	seen := map[string]bool{}
	for i, e := range entries {
		if e.Field == "" {
			return nil, fmt.Errorf("allowlist entry %d has no field", i)
		}
		if seen[e.Field] {
			return nil, fmt.Errorf("allowlist has two entries for field %q", e.Field)
		}
		seen[e.Field] = true
		if e.Temporary && e.Expires == nil {
			return nil, fmt.Errorf("allowlist entry %q is temporary and has no expires date", e.Field)
		}
	}
	return entries, nil
}

// AllowlistHash is the sha256 of the canonical JSON of the entries. The lint
// prints it so a run shows which allowlist it used.
func AllowlistHash(entries []AllowEntry) string {
	if entries == nil {
		entries = []AllowEntry{}
	}
	b, _ := json.Marshal(entries)
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func activeEntries(allow []AllowEntry, now time.Time, r *Report) map[string]AllowEntry {
	active := make(map[string]AllowEntry, len(allow))
	for _, e := range allow {
		if e.Expires != nil {
			end := e.Expires.AddDate(0, 0, 1)
			if !now.Before(end) {
				r.Expired = append(r.Expired, e)
				continue
			}
			if end.Sub(now) <= ExpiringSoonWindow {
				r.ExpiringSoon = append(r.ExpiringSoon, e)
			}
		}
		active[e.Field] = e
	}
	return active
}
