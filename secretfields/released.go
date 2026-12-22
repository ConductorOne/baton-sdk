package secretfields

import "sort"

// CompareReleased compares the current schema with the released schemas of
// the same connector. A field that is secret in any release and plain text
// now gives SecretRemoved. A field that is plain text in any release and
// secret now gives BecameSecret. Ops fields and fields that no release has
// are not compared.
func CompareReleased(released []*Configuration, current *Configuration) []Finding {
	releasedSecret := map[string]bool{}
	releasedPlain := map[string]bool{}
	for _, cfg := range released {
		for _, f := range cfg.Fields {
			if f.IsOps {
				continue
			}
			if f.IsSecret {
				releasedSecret[f.Name] = true
			} else {
				releasedPlain[f.Name] = true
			}
		}
	}
	var out []Finding
	for _, f := range current.Fields {
		if f.IsOps {
			continue
		}
		switch {
		case !f.IsSecret && releasedSecret[f.Name]:
			out = append(out, Finding{Field: f.Name, Kind: SecretRemoved})
		case f.IsSecret && releasedPlain[f.Name]:
			out = append(out, Finding{Field: f.Name, Kind: BecameSecret})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Field < out[j].Field })
	return out
}
