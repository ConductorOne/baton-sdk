package secretfields

import (
	"strings"
	"unicode"
)

// The name lists extend the authored-connector check in c1
// (pkg/connector_authoring/recorder/admission.go) with the D-04 additions.
var credentialNameSegments = map[string]struct{}{
	"password": {}, "passwd": {}, "secret": {}, "secrets": {},
	"token": {}, "apikey": {}, "passphrase": {},
	"credential": {}, "credentials": {},
	"pat": {}, "jwt": {}, "dsn": {},
}

// credentialSegmentPairs match two adjacent segments, for example
// connection-string or connectionString.
var credentialSegmentPairs = [][2]string{
	{"connection", "string"},
}

// credentialKeyQualifiers make a "key" segment count: api_key, private_key.
var credentialKeyQualifiers = map[string]struct{}{
	"api": {}, "private": {}, "access": {}, "signing": {}, "session": {},
}

// nonCredentialSuffixes exempt names that point at a credential instead of
// holding one, for example token_url or api_key_id.
var nonCredentialSuffixes = map[string]struct{}{
	"url": {}, "uri": {}, "endpoint": {}, "id": {}, "type": {}, "method": {},
	"name": {}, "kind": {}, "mode": {}, "path": {}, "file": {}, "prefix": {},
	"subject": {}, "issuer": {}, "audience": {},
}

// IsCredentialName reports whether a field name looks like it holds a
// credential.
func IsCredentialName(name string) bool {
	segs := SplitName(name)
	if len(segs) == 0 {
		return false
	}
	if _, exempt := nonCredentialSuffixes[segs[len(segs)-1]]; exempt {
		return false
	}
	hasKey, hasQualifier := false, false
	for i, s := range segs {
		if _, ok := credentialNameSegments[s]; ok {
			return true
		}
		if i > 0 {
			for _, p := range credentialSegmentPairs {
				if segs[i-1] == p[0] && s == p[1] {
					return true
				}
			}
		}
		if s == "key" {
			hasKey = true
		}
		if _, ok := credentialKeyQualifiers[s]; ok {
			hasQualifier = true
		}
	}
	return hasKey && hasQualifier
}

// SplitName lowercases and splits a field name on '_', '-', '.', ' ', and
// camelCase boundaries. An uppercase run stays one segment, and splits before
// its last rune when lowercase follows: APIKey gives api, key; APIKEY gives
// apikey.
func SplitName(name string) []string {
	runes := []rune(name)
	var segs []string
	var cur strings.Builder
	flush := func() {
		if cur.Len() > 0 {
			segs = append(segs, strings.ToLower(cur.String()))
			cur.Reset()
		}
	}
	for i, r := range runes {
		switch {
		case r == '_' || r == '-' || r == '.' || r == ' ':
			flush()
		case unicode.IsUpper(r):
			prevUpper := i > 0 && unicode.IsUpper(runes[i-1])
			nextLower := i+1 < len(runes) && unicode.IsLower(runes[i+1])
			if !prevUpper || nextLower {
				flush()
			}
			cur.WriteRune(r)
		default:
			cur.WriteRune(r)
		}
	}
	flush()
	return segs
}
