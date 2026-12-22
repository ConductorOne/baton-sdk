package secretfields

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
)

// DefaultCatalogURL is the public C1 connector catalog. It needs no token.
const DefaultCatalogURL = "https://dist.conductorone.com/api/v1/catalog/lambda"

// maxCatalogPages stops a catalog that keeps returning a page token.
const maxCatalogPages = 50

// ErrNotReleased is returned when the catalog has no entry for the connector.
var ErrNotReleased = errors.New("connector is not in the catalog")

// ReleasedSchema is the config schema of one catalog channel.
type ReleasedSchema struct {
	Channel string
	Version string
	Config  *Configuration
}

type catalogPage struct {
	Connectors    map[string]catalogEntry `json:"connectors"`
	NextPageToken string                  `json:"nextPageToken"`
}

type catalogEntry struct {
	Name     string                    `json:"name"`
	Org      string                    `json:"org"`
	Channels map[string]catalogChannel `json:"channels"`
}

type catalogChannel struct {
	Version      string `json:"version"`
	ConfigSchema string `json:"configSchema"`
}

// FetchReleased reads the catalog and returns the config schema of each
// channel of the connector named name in org. Channels are sorted by name.
func FetchReleased(ctx context.Context, client *http.Client, catalogURL, org, name string) ([]ReleasedSchema, error) {
	if client == nil {
		client = http.DefaultClient
	}
	token := ""
	for page := 0; page < maxCatalogPages; page++ {
		p, err := fetchCatalogPage(ctx, client, catalogURL, org, token)
		if err != nil {
			return nil, err
		}
		for _, e := range p.Connectors {
			if e.Org == org && e.Name == name {
				return decodeChannels(e)
			}
		}
		if p.NextPageToken == "" {
			return nil, ErrNotReleased
		}
		token = p.NextPageToken
	}
	return nil, fmt.Errorf("catalog returned more than %d pages", maxCatalogPages)
}

func fetchCatalogPage(ctx context.Context, client *http.Client, catalogURL, org, token string) (*catalogPage, error) {
	u, err := url.Parse(catalogURL)
	if err != nil {
		return nil, fmt.Errorf("catalog URL: %w", err)
	}
	q := u.Query()
	if org != "" {
		q.Set("org", org)
	}
	if token != "" {
		q.Set("page_token", token)
	}
	u.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return nil, err
	}
	resp, err := client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("catalog request: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("catalog returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
	if err != nil {
		return nil, fmt.Errorf("catalog read: %w", err)
	}
	var p catalogPage
	if err := json.Unmarshal(body, &p); err != nil {
		return nil, fmt.Errorf("catalog response: %w", err)
	}
	return &p, nil
}

func decodeChannels(e catalogEntry) ([]ReleasedSchema, error) {
	out := make([]ReleasedSchema, 0, len(e.Channels))
	for name, ch := range e.Channels {
		if ch.ConfigSchema == "" {
			continue
		}
		raw, err := base64.StdEncoding.DecodeString(ch.ConfigSchema)
		if err != nil {
			return nil, fmt.Errorf("catalog channel %s: config schema is not base64: %w", name, err)
		}
		cfg, err := ParseConfiguration(raw)
		if err != nil {
			return nil, fmt.Errorf("catalog channel %s: %w", name, err)
		}
		out = append(out, ReleasedSchema{Channel: name, Version: ch.Version, Config: cfg})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Channel < out[j].Channel })
	return out, nil
}
