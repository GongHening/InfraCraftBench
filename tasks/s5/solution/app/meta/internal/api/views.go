// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"strconv"
	"time"

	"tidewater/meta/internal/state"
)

// NodeRef is a node id with its client-facing URL.
type NodeRef struct {
	Node string `json:"node"`
	URL  string `json:"url"`
}

// ChunkView is one chunk in an object view.
type ChunkView struct {
	Index    uint32    `json:"index"`
	Length   uint64    `json:"length,string"`
	CRC32C   string    `json:"crc32c"`
	Replicas []NodeRef `json:"replicas"`
}

// FragmentView is one fragment position of a stripe.
type FragmentView struct {
	PeerURL   string `json:"peer_url"`
	FragIndex int    `json:"frag_index"`
	Node      string `json:"node"`
	URL       string `json:"url"`
}

// StripeView is a stripe in an object view.
type StripeView struct {
	DataCount    int            `json:"data_count"`
	ParityLength uint64         `json:"parity_length,string"`
	Index        uint32         `json:"index"`
	Generation   uint32         `json:"generation"`
	Fragments    []FragmentView `json:"fragments"`
}

// ObjectView is the object view of meta-api.md section 3.
type ObjectView struct {
	Key         string       `json:"key"`
	Version     uint64       `json:"version,string"`
	ObjectID    uint64       `json:"object_id,string"`
	Size        uint64       `json:"size,string"`
	ChunkSize   uint64       `json:"chunk_size,string"`
	Live        bool         `json:"live"`
	State       string       `json:"state"`
	LayoutEpoch uint64       `json:"layout_epoch,string"`
	Codec       *string      `json:"codec"`
	Chunks      []ChunkView  `json:"chunks"`
	Stripes     []StripeView `json:"stripes"`
}

// AdminView adds operator fields.
type AdminView struct {
	ObjectView
	ReplicaCycle   uint32       `json:"replica_cycle"`
	PendingStripes []StripeView `json:"pending_stripes"`
	Reads60s       int          `json:"reads_60s"`
}

const codecName = "rs-6-3-cauchy-11d"

func (h *Handler) ref(node string) NodeRef {
	n, _ := h.core.Inv.Node(node)
	return NodeRef{Node: node, URL: n.URL}
}

func (h *Handler) view(obj *state.Object) ObjectView {
	v := ObjectView{Key: obj.Key, Version: obj.Version, ObjectID: obj.ID, Size: obj.Size, ChunkSize: state.ChunkSize,
		Live: obj.Live, State: obj.State, LayoutEpoch: obj.LayoutEpoch, Chunks: []ChunkView{}, Stripes: []StripeView{}}
	for _, ch := range obj.Chunks {
		cv := ChunkView{Index: ch.Index, Length: ch.Length, CRC32C: ch.CRC32C, Replicas: []NodeRef{}}
		for _, r := range ch.Replicas {
			cv.Replicas = append(cv.Replicas, h.ref(r))
		}
		v.Chunks = append(v.Chunks, cv)
	}
	if obj.State != state.Encoding {
		v.Stripes = h.stripes(obj)
		if len(v.Stripes) != 0 {
			codec := codecName
			v.Codec = &codec
		}
	}
	return v
}

func (h *Handler) stripes(obj *state.Object) []StripeView {
	stripes := []StripeView{}
	for _, st := range obj.Stripes {
		first := 6 * int(st.Index)
		d := min(6, len(obj.Chunks)-first)
		if d <= 0 {
			continue
		}
		sv := StripeView{Index: st.Index, Generation: st.Generation, DataCount: d,
			ParityLength: obj.Chunks[first].Length, Fragments: []FragmentView{}}
		for pos, node := range st.Nodes {
			if node == "" {
				continue
			}
			n, _ := h.core.Inv.Node(node)
			sv.Fragments = append(sv.Fragments, FragmentView{FragIndex: pos, Node: node, URL: n.URL, PeerURL: n.PeerURL})
		}
		stripes = append(stripes, sv)
	}
	return stripes
}

func (h *Handler) adminView(obj *state.Object) AdminView {
	v := AdminView{ObjectView: h.view(obj), ReplicaCycle: obj.ReplicaCycle, PendingStripes: []StripeView{}, Reads60s: h.core.RecentReads(obj.ID, time.Time{})}
	if obj.State == state.Encoding {
		v.PendingStripes = h.stripes(obj)
	}
	return v
}

func u64(v uint64) string { return strconv.FormatUint(v, 10) }
