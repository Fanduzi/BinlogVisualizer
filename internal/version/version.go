// Package version holds the binlogviz version injected at build time.
package version

// Version is the binlogviz version. It is injected at build time via ldflags.
// When built without ldflags, it defaults to "dev".
var Version = "dev"
