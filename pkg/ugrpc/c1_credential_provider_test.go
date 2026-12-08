package ugrpc

import (
	"crypto/ed25519"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/go-jose/go-jose/v4"
	"github.com/stretchr/testify/require"
	"golang.org/x/oauth2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type staticTokenError struct {
	err error
}

func (s staticTokenError) Token() (*oauth2.Token, error) {
	return nil, s.err
}

func TestGetRequestMetadataKeepsRestrictedCodesOffTheControlPlane(t *testing.T) {
	t.Parallel()

	cases := []struct {
		name string
		err  error
		want codes.Code
	}{
		{
			name: "certificate failure",
			err:  status.Error(codes.FailedPrecondition, "tls certificate verification failed: example.com/auth/v1/token"),
			want: codes.Unauthenticated,
		},
		{
			name: "nxdomain",
			err:  status.Error(codes.InvalidArgument, "dns lookup failed: NXDOMAIN: example.com/auth/v1/token"),
			want: codes.Unavailable,
		},
		{
			name: "connection refused",
			err:  status.Error(codes.Unavailable, "connection refused: example.com/auth/v1/token"),
			want: codes.Unavailable,
		},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			p := &c1CredentialProvider{tokenSource: staticTokenError{err: tt.err}}
			_, err := p.GetRequestMetadata(t.Context(), "https://example.com")
			require.Equal(t, tt.want, status.Code(err))
			require.Contains(t, status.Convert(err).Message(), status.Convert(tt.err).Message())
		})
	}
}

func TestTokenHTTPStatus(t *testing.T) {
	cases := []struct {
		name   string
		status int
		want   codes.Code
	}{
		{name: "400", status: http.StatusBadRequest, want: codes.Unauthenticated},
		{name: "401", status: http.StatusUnauthorized, want: codes.Unauthenticated},
		{name: "403", status: http.StatusForbidden, want: codes.PermissionDenied},
		{name: "404", status: http.StatusNotFound, want: codes.Unauthenticated},
		{name: "408", status: http.StatusRequestTimeout, want: codes.DeadlineExceeded},
		{name: "429", status: http.StatusTooManyRequests, want: codes.Unavailable},
		{name: "500", status: http.StatusInternalServerError, want: codes.Unavailable},
		{name: "503", status: http.StatusServiceUnavailable, want: codes.Unavailable},
	}

	for _, tt := range cases {
		t.Run(tt.name, func(t *testing.T) {
			srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(tt.status)
			}))
			t.Cleanup(srv.Close)

			_, err := tokenSourceFor(t, srv).Token()
			require.Equal(t, tt.want, status.Code(err), "%v", err)
			require.Contains(t, status.Convert(err).Message(), http.StatusText(tt.status))
		})
	}
}

func TestTokenEmptyAccessToken(t *testing.T) {
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(srv.Close)

	_, err := tokenSourceFor(t, srv).Token()
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func TestTokenTransportError(t *testing.T) {
	t.Run("unclassified dial failure is unavailable", func(t *testing.T) {
		src := signingTokenSource(t)
		src.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, errors.New("dial tcp: connection reset by peer")
		})}

		_, err := src.Token()
		require.Equal(t, codes.Unavailable, status.Code(err))
	})

	t.Run("classified status is kept", func(t *testing.T) {
		src := signingTokenSource(t)
		src.httpClient = &http.Client{Transport: roundTripFunc(func(*http.Request) (*http.Response, error) {
			return nil, status.Error(codes.InvalidArgument, "dns lookup failed: NXDOMAIN")
		})}

		_, err := src.Token()
		require.Equal(t, codes.InvalidArgument, status.Code(err))
		require.Contains(t, status.Convert(err).Message(), "NXDOMAIN")
	})
}

func TestTokenSignerFailure(t *testing.T) {
	src := signingTokenSource(t)
	src.clientSecret = &jose.JSONWebKey{Key: []byte("not a signing key")}

	_, err := src.Token()
	require.Equal(t, codes.Unauthenticated, status.Code(err))
}

func tokenSourceFor(t *testing.T, srv *httptest.Server) *c1TokenSource {
	t.Helper()
	src := signingTokenSource(t)
	t.Setenv("BATON_C1_API_HOST", srv.Listener.Addr().String())
	src.httpClient = srv.Client()
	return src
}

func signingTokenSource(t *testing.T) *c1TokenSource {
	t.Helper()
	t.Setenv("BATON_C1_API_HOST", "example.com")
	_, priv, err := ed25519.GenerateKey(rand.Reader)
	require.NoError(t, err)
	return &c1TokenSource{
		clientID:     "client@example.com/name",
		clientSecret: &jose.JSONWebKey{Key: priv, KeyID: "test-key", Algorithm: string(jose.EdDSA)},
		tokenHost:    "example.com",
		httpClient:   http.DefaultClient,
	}
}

type roundTripFunc func(*http.Request) (*http.Response, error)

func (f roundTripFunc) RoundTrip(r *http.Request) (*http.Response, error) {
	return f(r)
}
