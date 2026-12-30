// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"slices"
	"strconv"
)

type Route struct {
	Shard    int      `json:"shard"`
	Leader   string   `json:"leader"`
	Replicas []string `json:"replicas"`
	Epoch    string   `json:"epoch"`
}

type NodeState struct {
	ID        string `json:"id"`
	Health    string `json:"health"` // ok or isolated
	Reachable bool   `json:"reachable"`
	Leaders   []int  `json:"leaders"`
}

// View is what the controllers agree on.
type View struct {
	Cluster string      `json:"cluster_id"`
	Nodes   []NodeState `json:"nodes"`
	Routes  []Route     `json:"routes"`
}

// sighting is a view and its place in the history of the controllers.
type sighting struct {
	Origin string `json:"origin"` // a name for the time since all controllers started together
	Term   uint64 `json:"term"`   // counts the leaders
	Seq    uint64 `json:"seq"`    // counts the changes
	View   View   `json:"view"`
}

func (s sighting) newer(other sighting) bool {
	return s.Term > other.Term || s.Term == other.Term && s.Seq > other.Seq
}

// firstView is the view before any data node has answered.
func (s *Server) firstView() View {
	v := View{Cluster: s.Config.ClusterID, Routes: s.routes()}
	for _, n := range s.members("data") {
		v.Nodes = append(v.Nodes, NodeState{ID: n.ID, Health: "ok"})
	}
	v.assign()
	return v
}

// usable reports whether a data node answers and has a healthy disk.
func (v View) usable(id string) bool {
	return slices.ContainsFunc(v.Nodes, func(n NodeState) bool {
		return n.ID == id && n.Reachable && n.Health == "ok"
	})
}

func (v View) reachable(id string) bool {
	return slices.ContainsFunc(v.Nodes, func(n NodeState) bool { return n.ID == id && n.Reachable })
}

// healthy returns the usable replicas of a key, in the order of the placement.
func (v View) healthy(key string) []string {
	var ids []string
	for _, id := range v.Routes[shard(key)].Replicas {
		if v.usable(id) {
			ids = append(ids, id)
		}
	}
	return ids
}

// covers reports whether a set of data nodes contains two replicas of every shard.
func (v View) covers(member func(id string) bool) bool {
	for _, route := range v.Routes {
		count := 0
		for _, id := range route.Replicas {
			if member(id) {
				count++
			}
		}
		if count < 2 {
			return false
		}
	}
	return true
}

// assign gives every shard a usable leader and raises the epoch of each shard whose leader
// changes. A shard keeps a usable leader, also when another replica recovers.
func (v *View) assign() {
	load := map[string]int{}
	for _, route := range v.Routes {
		load[route.Leader]++
	}
	for i := range v.Routes {
		route := &v.Routes[i]
		if v.usable(route.Leader) {
			continue
		}
		leader := ""
		for _, id := range route.Replicas {
			if v.usable(id) && (leader == "" || load[id] < load[leader]) {
				leader = id
			}
		}
		if leader == "" {
			continue // nobody can take over
		}
		load[leader]++
		epoch, _ := strconv.ParseUint(route.Epoch, 10, 64)
		route.Leader, route.Epoch = leader, strconv.FormatUint(epoch+1, 10)
	}
	for i := range v.Nodes {
		v.Nodes[i].Leaders = []int{}
		for _, route := range v.Routes {
			if route.Leader == v.Nodes[i].ID {
				v.Nodes[i].Leaders = append(v.Nodes[i].Leaders, route.Shard)
			}
		}
	}
}
