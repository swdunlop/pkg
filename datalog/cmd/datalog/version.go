package main

import "runtime/debug"

// version can be overridden at link time via -ldflags "-X main.version=v1.0.0".
var version = ""

// appVersion returns the build version for --version and MCP/ACP server info.
func appVersion() string {
	if version != "" {
		return version
	}
	if bi, ok := debug.ReadBuildInfo(); ok && bi.Main.Version != "" && bi.Main.Version != "(devel)" {
		return bi.Main.Version
	}
	return "1.0.0-dev"
}
