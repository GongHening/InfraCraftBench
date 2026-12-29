// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package api

import (
	"strconv"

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
	Length   uint64    `json:"length"`
	CRC32C   string    `json:"crc32c"`
	Replicas []NodeRef `json:"replicas"`
}

// FragmentView is one fragment position of a stripe.
type FragmentView struct {
	FragIndex int    `json:"frag_index"`
	Node      string `json:"node"`
	URL       string `json:"url"`
}

// StripeView is a stripe in an object view.
type StripeView struct {
	Index      uint32         `json:"index"`
	Generation uint32         `json:"generation"`
	Fragments  []FragmentView `json:"fragments"`
}

// ObjectView is the object view of meta-api.md section 3.
type ObjectView struct {
	Key         string       `json:"key"`
	Version     uint64       `json:"version,string"`
	ObjectID    uint64       `json:"object_id,string"`
	Size        uint64       `json:"size"`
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
	PendingStripes []StripeView `json:"pending_stripes"`
	Reads60s       int          `json:"reads_60s"`
}

const prototypeCodec = "rs-6-3"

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
	for _, st := range obj.Stripes {
		sv := StripeView{Index: st.Index, Generation: st.Generation, Fragments: []FragmentView{}}
		for pos, node := range st.Nodes {
			ref := h.ref(node)
			sv.Fragments = append(sv.Fragments, FragmentView{FragIndex: pos, Node: node, URL: ref.URL})
		}
		v.Stripes = append(v.Stripes, sv)
	}
	if len(v.Stripes) > 0 {
		codec := prototypeCodec
		v.Codec = &codec
	}
	return v
}

func (h *Handler) adminView(obj *state.Object) AdminView {
	return AdminView{ObjectView: h.view(obj), PendingStripes: []StripeView{}}
}

func u64(v uint64) string { return strconv.FormatUint(v, 10) }
