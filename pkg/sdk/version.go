package sdk

import "runtime/debug"

const (
	sdkModulePath = "github.com/conductorone/baton-sdk"
	devVersion    = "v0.0.0-dev"
)

// Version is the SDK dependency's module version, or v0.0.0-dev when unavailable.
var Version = readVersion()

func readVersion() string {
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return devVersion
	}
	return versionFromBuildInfo(info)
}

func versionFromBuildInfo(info *debug.BuildInfo) string {
	if info != nil {
		for _, module := range info.Deps {
			if module.Path != sdkModulePath {
				continue
			}
			if module.Replace != nil {
				module = module.Replace
			}
			if module.Path == sdkModulePath && module.Version != "" && module.Version != "(devel)" {
				return module.Version
			}
			return devVersion
		}
	}
	return devVersion
}
