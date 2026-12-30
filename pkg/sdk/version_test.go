package sdk

import (
	"runtime/debug"
	"testing"
)

func TestVersionFromBuildInfo(t *testing.T) {
	for _, tc := range []struct {
		name string
		info *debug.BuildInfo
	}{
		{name: "no build info"},
		{name: "no SDK entry", info: &debug.BuildInfo{}},
		{name: "SDK main module", info: &debug.BuildInfo{Main: debug.Module{Path: sdkModulePath, Version: "(devel)"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := versionFromBuildInfo(tc.info); got != devVersion {
				t.Fatalf("versionFromBuildInfo() = %q, want %q", got, devVersion)
			}
		})
	}
}

func TestVersionFromDependency(t *testing.T) {
	for _, tc := range []struct {
		name   string
		module debug.Module
		want   string
	}{
		{name: "unrelated", module: debug.Module{Path: "example.com/other", Version: "v1.2.3"}, want: devVersion},
		{name: "release", module: debug.Module{Path: sdkModulePath, Version: "v0.51.1"}, want: "v0.51.1"},
		{
			name:   "pseudo version",
			module: debug.Module{Path: sdkModulePath, Version: "v0.51.2-0.20261230120000-0123456789ab"},
			want:   "v0.51.2-0.20261230120000-0123456789ab",
		},
		{name: "empty version", module: debug.Module{Path: sdkModulePath}, want: devVersion},
		{name: "devel version", module: debug.Module{Path: sdkModulePath, Version: "(devel)"}, want: devVersion},
		{
			name:   "same path replacement",
			module: debug.Module{Path: sdkModulePath, Version: "v0.50.0", Replace: &debug.Module{Path: sdkModulePath, Version: "v0.51.1"}},
			want:   "v0.51.1",
		},
		{
			name:   "fork replacement",
			module: debug.Module{Path: sdkModulePath, Version: "v0.50.0", Replace: &debug.Module{Path: "example.com/fork", Version: "v0.51.1"}},
			want:   devVersion,
		},
		{
			name:   "local replacement",
			module: debug.Module{Path: sdkModulePath, Version: "v0.50.0", Replace: &debug.Module{Path: "../baton-sdk"}},
			want:   devVersion,
		},
		{
			name:   "unversioned same path replacement",
			module: debug.Module{Path: sdkModulePath, Version: "v0.50.0", Replace: &debug.Module{Path: sdkModulePath}},
			want:   devVersion,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := &debug.BuildInfo{Deps: []*debug.Module{{Path: "example.com/unrelated", Version: "v1.0.0"}, &tc.module}}
			if got := versionFromBuildInfo(info); got != tc.want {
				t.Fatalf("versionFromBuildInfo() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestVersionInSDKTests(t *testing.T) {
	if Version != devVersion {
		t.Fatalf("Version = %q, want %q in SDK tests", Version, devVersion)
	}
}
