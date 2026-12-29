// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package metrics

import (
	"strings"
	"testing"
)

func TestRender(t *testing.T) {
	r := New()
	r.Gauge("wren_worker_up", "Worker liveness.", "worker")
	r.Counter("wren_samples_total", "Samples.", "src")
	r.Set("wren_worker_up", 1, "data-1")
	r.Set("wren_worker_up", 0, "data-0")
	r.Add("wren_samples_total", 3, `we"b`)
	r.Add("wren_samples_total", 2, `we"b`)
	text := r.Render()
	for _, want := range []string{
		"# TYPE wren_worker_up gauge\n",
		"wren_worker_up{worker=\"data-0\"} 0\nwren_worker_up{worker=\"data-1\"} 1\n",
		`wren_samples_total{src="we\"b"} 5`,
	} {
		if !strings.Contains(text, want) {
			t.Fatalf("missing %q in\n%s", want, text)
		}
	}
}
