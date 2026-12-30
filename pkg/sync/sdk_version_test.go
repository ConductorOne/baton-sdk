package sync

import (
	"testing"

	"github.com/conductorone/baton-sdk/pkg/sdk"
	"github.com/stretchr/testify/require"
)

func TestSupportsActiveSyncID(t *testing.T) {
	for _, tc := range []struct {
		version string
		want    bool
		wantErr bool
	}{
		{version: "v0.4.2"},
		{version: "v0.4.3-rc.1"},
		{version: "v0.4.3", want: true},
		{version: "v0.51.1", want: true},
		{version: "v0.51.1+build", want: true},
		{version: "v0.4.3-0.20260101120000-0123456789ab"},
		{version: "v0.4.4-0.20260101120000-0123456789ab", want: true},
		{version: "v0.51.2-0.20261230120000-0123456789ab", want: true},
		{version: "v0.0.0-dev", want: true},
		{version: "(devel)", wantErr: true},
		{version: "", wantErr: true},
		{version: "invalid", wantErr: true},
	} {
		t.Run(tc.version, func(t *testing.T) {
			got, err := supportsActiveSyncID(tc.version)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			require.Equal(t, tc.want, got)
		})
	}
}

func TestCurrentSDKSupportsActiveSyncID(t *testing.T) {
	supported, err := supportsActiveSyncID(sdk.Version)
	require.NoError(t, err)
	require.True(t, supported)
}
