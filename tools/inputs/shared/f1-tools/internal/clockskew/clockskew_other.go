//go:build !(linux && amd64)

package clockskew

// Apply is unavailable off linux/amd64.
func Apply(pid int, offsetNs int64) (Report, error) { return Report{PID: pid}, ErrUnsupported }

// Probe is unavailable off linux/amd64.
func Probe(pid int) (Report, error) { return Report{PID: pid}, ErrUnsupported }
