package secretfields

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// DefaultRegistryURL is the public C1 connector registry API. It lists every
// released connector, not only the ones that C1 runs as lambdas, and it needs
// no token.
const DefaultRegistryURL = "https://dist.conductorone.com/api/v1"

// maxResponseBytes bounds one registry response. A release config schema is
// at most 100,000 characters in the registry.
const maxResponseBytes = 4 << 20

// registryAttempts is the number of tries for one registry request. A rate
// limit (HTTP 429), a server error (HTTP 5xx) or a network error is tried
// again.
const registryAttempts = 3

// maxRetryWait caps the wait between two tries, also when the registry sends
// a longer Retry-After.
const maxRetryWait = 5 * time.Second

// retryBase is the wait before the second try when the registry sends no
// Retry-After. The wait doubles for each later try. Tests set it lower.
var retryBase = time.Second

// ErrNotReleased is returned when the registry has no released version of
// the connector.
var ErrNotReleased = errors.New("connector has no release in the registry")

// ErrNoReleasedSchema is returned when the connector has releases, but none
// of the channel versions has a config schema in the registry.
var ErrNoReleasedSchema = errors.New("no released version has a config schema in the registry")

// channelOrder is the order of the channels in the result.
var channelOrder = []string{"stable", "preview", "latest"}

// ReleasedSchema is the config schema of one released version, with the
// channels that point at it.
type ReleasedSchema struct {
	Channels []string
	Version  string
	Config   *Configuration
}

type registryConnector struct {
	Connector struct {
		Stable  string `json:"stable"`
		Preview string `json:"preview"`
		Latest  string `json:"latest"`
	} `json:"connector"`
}

type registryRelease struct {
	Release struct {
		ConfigSchema string `json:"configSchema"`
	} `json:"release"`
}

// FetchReleased reads the connector named name in org from the registry at
// registryURL. It returns the config schema of each distinct version that a
// channel (stable, preview, latest) points at. A version without a config
// schema in the registry is left out.
func FetchReleased(ctx context.Context, client *http.Client, registryURL, org, name string) ([]ReleasedSchema, error) {
	if client == nil {
		client = http.DefaultClient
	}
	base := strings.TrimRight(registryURL, "/") + "/connectors/" + url.PathEscape(org) + "/" + url.PathEscape(name)

	var c registryConnector
	found, err := getJSON(ctx, client, base, &c)
	if err != nil {
		return nil, err
	}
	if !found {
		return nil, ErrNotReleased
	}
	versions := map[string]string{
		"stable":  c.Connector.Stable,
		"preview": c.Connector.Preview,
		"latest":  c.Connector.Latest,
	}

	var out []ReleasedSchema
	index := map[string]int{}
	released := false
	for _, ch := range channelOrder {
		v := versions[ch]
		if v == "" {
			continue
		}
		released = true
		if i, ok := index[v]; ok {
			if i >= 0 {
				out[i].Channels = append(out[i].Channels, ch)
			}
			continue
		}
		var r registryRelease
		found, err := getJSON(ctx, client, base+"/versions/"+url.PathEscape(v), &r)
		if err != nil {
			return nil, err
		}
		if !found || r.Release.ConfigSchema == "" {
			index[v] = -1
			continue
		}
		cfg, err := ParseConfiguration([]byte(r.Release.ConfigSchema))
		if err != nil {
			return nil, fmt.Errorf("released version %s: %w", v, err)
		}
		index[v] = len(out)
		out = append(out, ReleasedSchema{Channels: []string{ch}, Version: v, Config: cfg})
	}
	switch {
	case !released:
		return nil, ErrNotReleased
	case len(out) == 0:
		return nil, ErrNoReleasedSchema
	}
	return out, nil
}

// getJSON decodes the response of a GET into v. It returns false, and no
// error, for HTTP 404. It tries a request again after a rate limit, a server
// error or a network error, until registryAttempts or the context ends.
func getJSON(ctx context.Context, client *http.Client, u string, v any) (bool, error) {
	var lastErr error
	for attempt := 0; attempt < registryAttempts; attempt++ {
		found, retryAfter, err := getJSONOnce(ctx, client, u, v)
		if err == nil || retryAfter < 0 {
			return found, err
		}
		lastErr = err
		if attempt == registryAttempts-1 {
			break
		}
		wait := retryBase << attempt
		if retryAfter > 0 {
			wait = retryAfter
		}
		wait = min(wait, maxRetryWait)
		select {
		case <-ctx.Done():
			return false, fmt.Errorf("%w (%w)", lastErr, ctx.Err())
		case <-time.After(wait):
		}
	}
	return false, fmt.Errorf("%w, after %d tries", lastErr, registryAttempts)
}

// getJSONOnce sends one GET. It returns whether the resource exists, the
// retry wait, and the error. The retry wait is zero or the wait that the
// registry asked for when the error can be tried again, and -1 otherwise.
func getJSONOnce(ctx context.Context, client *http.Client, u string, v any) (bool, time.Duration, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
	if err != nil {
		return false, -1, fmt.Errorf("registry URL: %w", err)
	}
	resp, err := client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return false, -1, fmt.Errorf("registry request: %w", err)
		}
		return false, 0, fmt.Errorf("registry request: %w", err)
	}
	defer resp.Body.Close()
	switch {
	case resp.StatusCode == http.StatusNotFound:
		return false, -1, nil
	case resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= http.StatusInternalServerError:
		return false, parseRetryAfter(resp.Header.Get("Retry-After")), fmt.Errorf("registry returned HTTP %d for %s", resp.StatusCode, req.URL.Path)
	case resp.StatusCode != http.StatusOK:
		return false, -1, fmt.Errorf("registry returned HTTP %d for %s", resp.StatusCode, req.URL.Path)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, maxResponseBytes))
	if err != nil {
		return false, 0, fmt.Errorf("registry read: %w", err)
	}
	if err := json.Unmarshal(body, v); err != nil {
		return false, -1, fmt.Errorf("registry response for %s: %w", req.URL.Path, err)
	}
	return true, -1, nil
}

// parseRetryAfter reads a Retry-After value in seconds. An HTTP date or an
// invalid value gives zero, so the caller uses its own wait.
func parseRetryAfter(h string) time.Duration {
	secs, err := strconv.Atoi(strings.TrimSpace(h))
	if err != nil || secs <= 0 {
		return 0
	}
	return time.Duration(secs) * time.Second
}
