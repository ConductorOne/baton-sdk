package secretfields

import (
	_ "embed"
	"encoding/json"
)

//go:embed testdata/cases.json
var casesJSON []byte

// Case is one row of the shared test table. Want is empty when the field has
// no finding. The baton-admin fleet scan runs the same table through Cases.
type Case struct {
	Name     string      `json:"name"`
	Kind     string      `json:"kind"`
	IsSecret bool        `json:"isSecret,omitempty"`
	IsOps    bool        `json:"isOps,omitempty"`
	Want     FindingKind `json:"want"`
	Note     string      `json:"note,omitempty"`
}

// Field returns the field that the case describes.
func (c Case) Field() Field {
	return Field{Name: c.Name, Kind: c.Kind, IsSecret: c.IsSecret, IsOps: c.IsOps}
}

// Cases returns the shared test table.
func Cases() ([]Case, error) {
	var cs []Case
	err := json.Unmarshal(casesJSON, &cs)
	return cs, err
}
