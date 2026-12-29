// Package buildinfo holds facts that the Makefile stamps into the binary with -ldflags -X.
package buildinfo

// CC is the C compiler that built the core ("gcc (Ubuntu 11.4.0-1ubuntu1~22.04.3) 11.4.0"); CoreFlags are the flags it
// was run with. Both are "unknown" in a build that did not go through the Makefile.
var (
	CC        = "unknown"
	CoreFlags = "unknown"
)
