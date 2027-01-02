// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raft

import (
	"encoding/binary"
	"errors"
	"slices"
)

// None is the empty node name: no leader, no vote.
const None = ""

// EntryType tells the state machine what an entry carries.
type EntryType uint8

const (
	EntryNormal EntryType = iota // a state machine command (opaque to the core)
	EntryNoop                    // appended by every new leader to commit its log
	EntryConfig                  // Data: the new voter set (EncodeConfig)
)

// Entry is one log entry.
type Entry struct {
	Index uint64
	Term  uint64
	Type  EntryType
	Data  []byte // immutable once created
}

func (e *Entry) size() int { return len(e.Data) + 32 }

// MsgType is the kind of a message between nodes.
type MsgType uint8

const (
	MsgApp           MsgType = iota + 1 // Index, LogTerm: the entry before Entries; Commit
	MsgAppResp                          // Index: durable match; Hint: received through; Reject: Hint, LogTerm say where to retry
	MsgHeartbeat                        // Index: configuration; Commit; Context: ReadIndex round; Reject: removed, Entries: voter list
	MsgHeartbeatResp                    // Context: round echoed; Hint 1: the sender believes it is a voter
	MsgPreVote                          // Term: the term the sender would campaign in; Index, LogTerm: its last entry
	MsgPreVoteResp
	MsgVote // Context ctxTransfer: leader transfer (voters skip the lease check)
	MsgVoteResp
	MsgTimeoutNow    // leader transfer: campaign at once
	MsgReadIndex     // follower -> leader: confirm leadership for a read; Context: request id
	MsgReadIndexResp // leader -> follower: Index: read index; Context: request id; Reject: refused
)

var msgNames = [...]string{"", "MsgApp", "MsgAppResp", "MsgHeartbeat", "MsgHeartbeatResp", "MsgPreVote",
	"MsgPreVoteResp", "MsgVote", "MsgVoteResp", "MsgTimeoutNow", "MsgReadIndex", "MsgReadIndexResp"}

func (t MsgType) String() string {
	if int(t) < len(msgNames) {
		return msgNames[t]
	}
	return "Msg?"
}

const ctxTransfer = 1

// Message is the unit of communication between nodes. Fields not listed for
// a type are zero.
type Message struct {
	Type    MsgType
	From    string
	To      string
	Term    uint64
	LogTerm uint64
	Index   uint64
	Commit  uint64
	Hint    uint64
	Context uint64
	Reject  bool
	Full    bool // the sender cannot persist new entries (its data volume is full)
	Entries []Entry
}

// HardState is what must be durable before a message that depends on it is sent.
type HardState struct {
	Term uint64
	Vote string
}

// Role is a node's place in the cluster as the admin API reports it.
type Role uint8

const (
	RoleSpare Role = iota // not a voter in its configuration
	RoleFollower
	RoleCandidate
	RoleLeader
)

// SoftState is the volatile view a node reports.
type SoftState struct {
	Lead  string
	Role  Role
	Term  uint64
	Voter bool
}

// ReadState answers a ReadIndex request: once the applied index reaches
// Index, a read that observes the state machine is linearizable.
type ReadState struct {
	Ctx   uint64
	Index uint64
	OK    bool
}

// Fetch asks the owner to read entries [Lo, Hi) from the durable log (up to
// MaxBytes, at least one entry) and send them to To as a MsgApp with the
// given header fields; entries are no longer in the core's cache.
type Fetch struct {
	To           string
	Term, Commit uint64
	PrevIndex    uint64
	PrevTerm     uint64
	Lo, Hi       uint64
	MaxBytes     int
}

// Ready is the work the core produced since the previous call.
type Ready struct {
	HardState  *HardState // persist durably before sending Messages
	Reset      *SnapMeta  // a snapshot was installed: the durable log restarts after it (before Entries)
	Entries    []Entry    // append to the durable log; Entries[0] may overwrite a suffix
	Commit     uint64     // current commit index (a recovery hint for the durable log)
	Messages   []Message
	Snapshots  []string // send the latest snapshot to these nodes
	Fetches    []Fetch
	ReadStates []ReadState
}

// SnapMeta identifies a snapshot: the last entry it covers and the
// configuration at that entry.
type SnapMeta struct {
	Index  uint64
	Term   uint64
	Voters []string
}

var (
	ErrNotLeader    = errors.New("not the leader")
	ErrTransferring = errors.New("leadership transfer in progress")
	ErrBusy         = errors.New("another configuration change is in progress")
	ErrNotMember    = errors.New("not a member")
	ErrInvalid      = errors.New("invalid configuration change")
)

// EncodeConfig encodes a voter set (sorted, deduplicated) as entry data.
func EncodeConfig(voters []string) []byte {
	v := normalize(voters)
	b := binary.BigEndian.AppendUint32(nil, uint32(len(v)))
	for _, n := range v {
		b = binary.BigEndian.AppendUint16(b, uint16(len(n)))
		b = append(b, n...)
	}
	return b
}

// DecodeConfig decodes EncodeConfig's output.
func DecodeConfig(b []byte) ([]string, error) {
	bad := errors.New("malformed configuration")
	if len(b) < 4 {
		return nil, bad
	}
	n := binary.BigEndian.Uint32(b)
	b = b[4:]
	if n > 1024 {
		return nil, bad
	}
	out := make([]string, 0, n)
	for i := uint32(0); i < n; i++ {
		if len(b) < 2 {
			return nil, bad
		}
		l := int(binary.BigEndian.Uint16(b))
		if len(b) < 2+l {
			return nil, bad
		}
		out = append(out, string(b[2:2+l]))
		b = b[2+l:]
	}
	if len(b) != 0 {
		return nil, bad
	}
	return normalize(out), nil
}

func normalize(v []string) []string {
	out := slices.Clone(v)
	slices.Sort(out)
	return slices.Compact(out)
}
