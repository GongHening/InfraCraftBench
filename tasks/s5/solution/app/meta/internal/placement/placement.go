// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package placement chooses chunk nodes for replicas and fragments.
package placement

import (
	"errors"
	"sort"

	"tidewater/meta/internal/config"
)

// ErrNoCapacity is returned when not enough suitable nodes are up.
var ErrNoCapacity = errors.New("not enough eligible chunk nodes")

// Candidate is a chunk node with its reported usage.
type Candidate struct {
	ID   string
	Rack string
	Used uint64
}

// FromInventory lists up chunk nodes, least used first.
func FromInventory(inv *config.Inventory, up func(string) bool, used func(string) uint64) []Candidate {
	var out []Candidate
	for _, n := range inv.ByRole("chunk") {
		if up(n.ID) {
			out = append(out, Candidate{ID: n.ID, Rack: n.Rack, Used: used(n.ID)})
		}
	}
	sortByUse(out)
	return out
}

func sortByUse(list []Candidate) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].Used != list[j].Used {
			return list[i].Used < list[j].Used
		}
		return list[i].ID < list[j].ID
	})
}

// Replicas picks three nodes on three different racks, least used first.
func Replicas(cands []Candidate, exclude map[string]bool) ([]string, error) {
	byRack := map[string][]Candidate{}
	for _, c := range cands {
		if !exclude[c.ID] {
			byRack[c.Rack] = append(byRack[c.Rack], c)
		}
	}
	racks := make([]string, 0, len(byRack))
	for r, list := range byRack {
		sortByUse(list)
		byRack[r] = list
		racks = append(racks, r)
	}
	if len(racks) < 3 {
		return nil, ErrNoCapacity
	}
	sort.Slice(racks, func(i, j int) bool {
		a, b := byRack[racks[i]][0], byRack[racks[j]][0]
		if a.Used != b.Used {
			return a.Used < b.Used
		}
		return racks[i] < racks[j]
	})
	out := make([]string, 0, 3)
	for _, r := range racks[:3] {
		out = append(out, byRack[r][0].ID)
	}
	return out, nil
}

// ReplicasForUpload allows two racks only when a third is unavailable.
func ReplicasForUpload(cands []Candidate) ([]string, error) {
	if preferred, err := Replicas(cands, nil); err == nil {
		return preferred, nil
	}
	list := append([]Candidate(nil), cands...)
	sortByUse(list)
	seen := map[string]int{}
	var result []string
	for _, node := range list {
		if seen[node.Rack] == 2 {
			continue
		}
		seen[node.Rack]++
		result = append(result, node.ID)
		if len(result) == 3 {
			return result, nil
		}
	}
	return nil, ErrNoCapacity
}

// Fragments returns count distinct nodes for one stripe, least used first.
func Fragments(cands []Candidate, count int) ([]string, error) {
	list := append([]Candidate(nil), cands...)
	sortByUse(list)
	rackCounts := map[string]int{}
	out := make([]string, 0, count)
	for _, node := range list {
		if rackCounts[node.Rack] >= 3 {
			continue
		}
		out = append(out, node.ID)
		rackCounts[node.Rack]++
		if len(out) == count {
			return out, nil
		}
	}
	return nil, ErrNoCapacity
}
