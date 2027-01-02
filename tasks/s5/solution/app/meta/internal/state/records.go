// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package state

// WAL record types. Tidewater 1.4 knows types 1 to 6. Numbers are part of the replication
// protocol and must never be reused.
const (
	RecUploadBegin  uint32 = 1
	RecCommit       uint32 = 2
	RecDelete       uint32 = 3
	RecNodeState    uint32 = 4
	RecLayoutSet    uint32 = 5
	RecEpoch        uint32 = 6
	RecMigration    uint32 = 7
	RecAccessBatch  uint32 = 8
	RecUploadExpire uint32 = 9
	RecRiskEpisode  uint32 = 10
	RecChunkStored  uint32 = 11
)

// Known reports whether this version can apply a record type. An unknown type stops a
// standby: skipping it would leave a member that looks complete and is not.
func Known(typ uint32) bool { return typ >= RecUploadBegin && typ <= RecChunkStored }

// KnownTo14 reports whether a 1.4 member may receive a record type. It would apply a
// LAYOUT_SET with the semantics of the prototype and skip every later type.
func KnownTo14(typ uint32) bool { return typ <= RecNodeState || typ == RecEpoch }

// ChunkPlan is the replica placement chosen when an upload begins.
type ChunkPlan struct {
	Index     uint32   `json:"index"`
	Length    uint64   `json:"length"`
	Replicas  []string `json:"replicas"`
	StoredCRC string   `json:"-"` // set by RecChunkStored after durable fan-out
}

// ChunkStored records the upload coordinator's confirmation of all three writes.
type ChunkStored struct {
	UploadID uint64   `json:"upload_id,string"`
	ObjectID uint64   `json:"object_id,string"`
	Size     uint64   `json:"size,string"`
	Index    uint32   `json:"index"`
	CRC32C   string   `json:"crc32c"`
	Nodes    []string `json:"nodes"`
}

// UploadBegin reserves an upload id and an object id for a client token.
type UploadBegin struct {
	UploadID uint64      `json:"upload_id,string"`
	ObjectID uint64      `json:"object_id,string"`
	Key      string      `json:"key"`
	Size     uint64      `json:"size,string"`
	Token    string      `json:"token"`
	Chunks   []ChunkPlan `json:"chunks"`
	AtMS     int64       `json:"at_ms"`
}

// ChunkSum carries the client-computed CRC32C of a chunk (8 lowercase hex digits).
type ChunkSum struct {
	Index  uint32 `json:"index"`
	CRC32C string `json:"crc32c"`
}

// Commit makes an upload the current object of its key.
type Commit struct {
	UploadID uint64     `json:"upload_id,string"`
	ObjectID uint64     `json:"object_id,string"`
	Key      string     `json:"key"`
	Version  uint64     `json:"version,string"`
	Chunks   []ChunkSum `json:"chunks"`
	AtMS     int64      `json:"at_ms"`
}

// UploadExpire ends an upload that was never committed. Its object id is not reused.
type UploadExpire struct {
	UploadID uint64 `json:"upload_id,string"`
}

// Delete writes a tombstone version for a key.
type Delete struct {
	Key     string `json:"key"`
	Version uint64 `json:"version,string"`
	Token   string `json:"token,omitempty"`
	AtMS    int64  `json:"at_ms"`
}

// NodeState records liveness decisions so a new primary starts from the same view.
type NodeState struct {
	Node  string `json:"node"`
	State string `json:"state"`
	AtMS  int64  `json:"at_ms"`
}

// StripeSet is one stripe plan: position i of Nodes holds fragment i.
type StripeSet struct {
	Index      uint32   `json:"index"`
	Generation uint32   `json:"generation"`
	Nodes      []string `json:"nodes"`
}

// ReplicaMove stages a copy to an absent rack. The old slot stays readable
// until a second WAL record publishes the verified copy and retires that slot.
type ReplicaMove struct {
	Index    uint32 `json:"index"`
	Position int    `json:"position"`
	Target   string `json:"target"`
}

// LayoutSet changes an object's state and, when the fields are non-null, its stripe
// list or per-chunk replica lists. State "GONE" drops the object after its containers
// are deleted.
type LayoutSet struct {
	ObjectID           uint64       `json:"object_id,string"`
	State              string       `json:"state"`
	Stripes            []StripeSet  `json:"stripes"`
	Replicas           [][]string   `json:"replicas"`
	AtMS               int64        `json:"at_ms"`
	FragmentsReclaimed bool         `json:"fragments_reclaimed,omitempty"`
	HoldForRollback    bool         `json:"hold_for_rollback,omitempty"`
	RestoreReplicas    [][]string   `json:"restore_replicas,omitempty"`
	ReclaimComplete    bool         `json:"reclaim_complete,omitempty"`
	PendingMove        *ReplicaMove `json:"pending_move,omitempty"`
	FinishMove         bool         `json:"finish_move,omitempty"`
}

// Epoch is written by a member when it becomes primary.
type Epoch struct {
	Epoch  uint64 `json:"epoch,string"`
	Holder string `json:"holder"`
}

// AccessBatch preserves read timestamps used by the coldness and hot-read policies.
type AccessBatch map[uint64][]int64

// RiskEpisode keeps the identity and delivery state of a durability alert across promotions.
type RiskEpisode struct {
	SinceNS  int64    `json:"since_ns"`
	EventID  string   `json:"event_id"`
	Chunks   uint64   `json:"chunks,string"`
	Nodes    []string `json:"nodes"`
	Pending  string   `json:"pending"`
	Attempts int      `json:"attempts"`
}
