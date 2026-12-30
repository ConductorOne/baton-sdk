package sync

import "github.com/Masterminds/semver/v3"

var activeSyncIDVersion = semver.MustParse("0.4.3")

func supportsActiveSyncID(version string) (bool, error) {
	// Unversioned builds of this SDK implement sync-ID annotations.
	if version == "v0.0.0-dev" {
		return true, nil
	}
	sdkVersion, err := semver.NewVersion(version)
	if err != nil {
		return false, err
	}
	return !sdkVersion.LessThan(activeSyncIDVersion), nil
}
