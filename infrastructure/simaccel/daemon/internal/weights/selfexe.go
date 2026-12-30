package weights

import "os"

// selfExe is the program that is running, opened when the process starts (nil if /proc has none). The helper process of the
// check of the weights is this program run again (Verifier, VerifyMain). Found by its path when a check begins, it would be
// whatever is at that path by then: a daemon whose binary was rebuilt, replaced or deleted while it runs could start no helper
// (every load from a weights directory would fail), or would start another program. The descriptor still names the file the
// daemon is running from. It is close-on-exec: the helper gets it as an inherited file (Verifier.Run), no other process does.
var selfExe *os.File

func init() {
	if f, err := os.Open("/proc/self/exe"); err == nil {
		selfExe = f
	}
}
