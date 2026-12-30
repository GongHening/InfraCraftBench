// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"reflect"
	"slices"
	"testing"

	"infracraftbench.local/harborstone/internal/device"
)

func fiveNodes() *Server {
	s := &Server{}
	for _, id := range []string{"d1", "d2", "d3", "d4", "d5"} {
		s.Config.Nodes = append(s.Config.Nodes, Node{ID: id, Role: "data"})
	}
	return s
}

// quick returns a window in which all disks are fast.
func quick() map[string]latency {
	window := map[string]latency{}
	for _, n := range fiveNodes().Config.Nodes {
		window[n.ID] = latency{0.0001, 0.0001, 0.001}
	}
	return window
}

// slow returns a window in which one disk is slow in one kind of operation.
func slow(id string, kind int) map[string]latency {
	window := quick()
	l := window[id]
	l[kind] = 0.3
	window[id] = l
	return window
}

func TestOneSlowKindIsEnough(t *testing.T) {
	for kind, name := range operations {
		if found := outliers(slow("d3", kind)); len(found) != 1 || found["d3"] != 0.3 {
			t.Error(name, found)
		}
	}
}

func TestCommonSlowdownHasNoOutlier(t *testing.T) {
	window := map[string]latency{}
	for id := range quick() {
		window[id] = latency{0.1, 0.1, 0.3}
	}
	if found := outliers(window); len(found) != 0 {
		t.Error(found)
	}
}

func TestIsolationStartsAndEndsWithDelay(t *testing.T) {
	d := diagnosis{Missed: map[string]int{}, Slow: map[string]int{}}
	nodes := fiveNodes().Config.Nodes
	advance := func(window map[string]latency) *change {
		return d.advance(nodes, func(string) bool { return true }, window)
	}
	quiet := func(windows int) {
		for i := 0; i < windows; i++ {
			if event := advance(quick()); event != nil {
				t.Fatal("too early", i, *event)
			}
		}
	}
	for i := 1; i < slowWindows; i++ {
		if event := advance(slow("d3", 2)); event != nil {
			t.Fatal("too early", i, *event)
		}
	}
	if event := advance(slow("d3", 2)); event == nil || *event != (change{"d3", "firing", 0.3}) {
		t.Fatal(event)
	}
	quiet(quietWindows - 1)
	advance(slow("d3", 0)) // the disk is slow again, now for reads
	quiet(quietWindows - 1)
	if event := advance(map[string]latency{}); event != nil {
		t.Fatal("a window without calls has ended the isolation")
	}
	if event := advance(quick()); event == nil || *event != (change{"d3", "resolved", 0.001}) {
		t.Fatal(event)
	}
}

func TestPercentileCountsTheCallsBetweenTwoSamples(t *testing.T) {
	var old device.Sample
	old.Count, old.Detail[20] = 50, 50
	now := old
	now.Count += 100
	now.Detail[3] += 98
	now.Detail[18] += 2
	if got := p99(old, now); got != 0.262144 {
		t.Error(got)
	}
	if got := p99(now, old); got != 0 {
		t.Error("after a restart:", got)
	}
}

func TestLeadersMoveOnceAndStay(t *testing.T) {
	d := diagnosis{Missed: map[string]int{}, Slow: map[string]int{}}
	view := fiveNodes().firstView()
	d.apply(&view)
	first := slices.Clone(view.Routes)
	d.Isolated = "d2"
	d.apply(&view)
	for i, route := range view.Routes {
		epoch := "1"
		if first[i].Leader == "d2" {
			epoch = "2"
		}
		if route.Leader == "d2" || route.Epoch != epoch {
			t.Error(route)
		}
	}
	moved := slices.Clone(view.Routes)
	d.Isolated = ""
	d.apply(&view)
	if !reflect.DeepEqual(moved, view.Routes) {
		t.Error("the leaders went back to the node that has recovered")
	}
}
