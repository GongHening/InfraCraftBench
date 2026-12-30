// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

// Package ns implements the Lattice namespace on top of the sharded KV.
//
// Key layout. Values are JSON, except that a receipt is an LMP value. A key that starts with a random ID is stored
// on shard fnv(ID)%4, everything about a session on the shard of the session.
//
//	i/<ino:016x>                       inode, on shard ino%4
//	w/<ino:016x>                       write lease, with the inode
//	retained/<ino:016x>                marks a file without a name that a handle keeps, with the inode
//	d/<parent:016x>/<name>             directory entry, on shard parent%4
//	s/<session>                        client session
//	h/<session>/<handle:016x>          open handle
//	intent/<session>/<handle>/<chunk>  chunk that a handle has allocated and not committed
//	staged/<session>/<stage>           stage that the session owns
//	stage/<stage>                      stage, later the record of its publication, on shard 0
//	shares/<chunk>                     additional inode references to a shared chunk
//	g/<chunk>                          tombstone: chunks without an owner, named after the first
//	receipt/<request>                  outcome of a mutation
//	a/next                             per-shard inode counter
//	system/...                         transaction state of package kv
package ns

import (
	"encoding/json"
	"fmt"
	"hash/fnv"
)

// Status is the LMP/1 status code. It is not an errno; liblattice maps it.
type Status uint16

const (
	StOK          Status = 0
	StNoEnt       Status = 1
	StExists      Status = 2
	StNotDir      Status = 3
	StIsDir       Status = 4
	StInval       Status = 5
	StNotEmpty    Status = 6
	StBusy        Status = 7
	StStale       Status = 8
	StIO          Status = 9
	StRetry       Status = 10
	StConflict    Status = 11
	StNameTooLong Status = 12
	StPerm        Status = 13
	StLoop        Status = 14
	StInternal    Status = 15
	StNoSession   Status = 16
	StNoSpace     Status = 17
)

var statusNames = map[Status]string{
	StOK: "OK", StNoEnt: "NOENT", StExists: "EXISTS", StNotDir: "NOTDIR", StIsDir: "ISDIR",
	StInval: "INVAL", StNotEmpty: "NOTEMPTY", StBusy: "BUSY", StStale: "STALE", StIO: "IO",
	StRetry: "RETRY", StConflict: "CONFLICT", StNameTooLong: "NAMETOOLONG", StPerm: "PERM",
	StLoop: "LOOP", StInternal: "INTERNAL", StNoSession: "NOSESSION", StNoSpace: "NOSPACE",
}

func (s Status) Error() string {
	if n, ok := statusNames[s]; ok {
		return n
	}
	return fmt.Sprintf("STATUS_%d", uint16(s))
}

// Name returns the metric label for a status.
func (s Status) Name() string { return s.Error() }

// LMP operation codes.
const (
	OpSessionOpen  uint16 = 1
	OpSessionRenew uint16 = 2
	OpSessionClose uint16 = 3
	OpLookup       uint16 = 10
	OpReadDir      uint16 = 12
	OpCreate       uint16 = 13
	OpMkdir        uint16 = 14
	OpUnlink       uint16 = 15
	OpRmdir        uint16 = 16
	OpRename       uint16 = 17
	OpLink         uint16 = 18
	OpOpen         uint16 = 20
	OpClose        uint16 = 21
	OpCommit       uint16 = 22
	OpAlloc        uint16 = 23
	OpLayout       uint16 = 25
	OpStatFS       uint16 = 30
	OpPath         uint16 = 31
	OpStage        uint16 = 32
	OpPublish      uint16 = 33
	OpClone        uint16 = 34
)

var opNames = map[uint16]string{
	OpSessionOpen: "session_open", OpSessionRenew: "session_renew", OpSessionClose: "session_close",
	OpLookup: "lookup", OpReadDir: "readdir", OpCreate: "create",
	OpMkdir: "mkdir", OpUnlink: "unlink", OpRmdir: "rmdir", OpRename: "rename", OpLink: "link",
	OpOpen: "open", OpClose: "close", OpCommit: "commit", OpAlloc: "alloc",
	OpLayout: "getattr", OpStatFS: "statfs", OpStage: "stage", OpPublish: "publish", OpClone: "clone",
}

// OpName returns the metric label of an operation.
func OpName(op uint16) string {
	if n, ok := opNames[op]; ok {
		return n
	}
	return "unknown"
}

const (
	// RootIno is the inode number of "/".
	RootIno uint64 = 1
	// NumShards is the number of metadata shards.
	NumShards = 4
	// MaxName is the longest component name in bytes.
	MaxName = 255
	// DefaultChunkKiB is the chunk size recorded in new inodes (4 MiB).
	DefaultChunkKiB uint32 = 4096
	// Open flags as sent by liblattice.
	OpenWrite  uint64 = 0x1
	OpenRDWR   uint64 = 0x2
	OpenCreate uint64 = 0x40
	OpenTrunc  uint64 = 0x200
)

// ChunkRef is one chunk of a regular file. Len is the number of valid bytes.
type ChunkRef struct {
	Shared bool     `json:"shared,omitempty"` // may have other owners, see clone.go
	Index  uint64   `json:"idx"`
	ID     string   `json:"id"`
	Len    uint32   `json:"len"`
	CRC    uint32   `json:"crc"`
	Chain  []string `json:"chain"`
}

// Inode is the stored inode record.
type Inode struct {
	OpenCount uint64     `json:"open_count,omitempty"`
	Ino       uint64     `json:"ino"`
	Type      string     `json:"type"`
	Mode      uint32     `json:"mode"`
	Nlink     uint64     `json:"nlink"`
	Size      uint64     `json:"size"`
	MtimeNs   int64      `json:"mtime_ns"`
	CtimeNs   int64      `json:"ctime_ns"`
	Parent    uint64     `json:"parent,omitempty"`
	ChunkKiB  uint32     `json:"chunk_kib"`
	Chunks    []ChunkRef `json:"chunks,omitempty"`
	Gen       uint64     `json:"gen"`
}

// IsDir reports whether the inode is a directory.
func (i *Inode) IsDir() bool { return i.Type == "d" }

// Dentry is the stored directory entry.
type Dentry struct {
	Ino  uint64 `json:"ino"`
	Type string `json:"type"`
}

// Session is a client session record.
type Session struct {
	ID            string `json:"id"`
	Client        string `json:"client"`
	LeaseMs       int64  `json:"lease_ms"`
	RenewedUnixMs int64  `json:"renewed_unix_ms"`
	Meta          string `json:"meta"`
}

// WriteLease records the only session that has a file open for writing, and the number of its write handles.
type WriteLease struct {
	Count   uint64 `json:"count"`
	Session string `json:"session"`
}

// Tombstone lists chunks without an owner for the garbage collector.
type Tombstone struct {
	Chunks []ChunkRef `json:"chunks"`
}

func shardOf(ino uint64) int { return int(ino % NumShards) }

func inodeKey(ino uint64) string { return fmt.Sprintf("i/%016x", ino) }

func dentryPrefix(parent uint64) string { return fmt.Sprintf("d/%016x/", parent) }

func dentryKey(parent uint64, name string) string { return dentryPrefix(parent) + name }

func leaseKey(ino uint64) string { return fmt.Sprintf("w/%016x", ino) }

func retainedKey(ino uint64) string { return fmt.Sprintf("retained/%016x", ino) }

func sessionKey(id string) string { return "s/" + id }

func handleKey(sess string, id uint64) string { return fmt.Sprintf("h/%s/%016x", sess, id) }

func stageKey(id string) string { return "stage/" + id }

func stageOwnerKey(owner, id string) string { return "staged/" + owner + "/" + id }

func sharesKey(chunk string) string { return "shares/" + chunk }

func tombstoneKey(chunk string) string { return "g/" + chunk }

const allocKey = "a/next"

func fnv32(s string) uint32 {
	h := fnv.New32a()
	h.Write([]byte(s))
	return h.Sum32()
}

func hashShard(id string) int { return int(fnv32(id) % NumShards) }

func mustJSON(v interface{}) []byte {
	b, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return b
}

// ValidName checks one path component.
func ValidName(name string) error {
	if len(name) > MaxName {
		return StNameTooLong
	}
	if name == "" || name == "." || name == ".." {
		return StInval
	}
	for i := 0; i < len(name); i++ {
		if name[i] == '/' || name[i] == 0 {
			return StInval
		}
	}
	return nil
}

// AttrList encodes an inode for LMP replies:
// [ino, type(1 file, 2 dir), mode, nlink, size, mtime_ns, ctime_ns, chunk_kib, gen].
func AttrList(i *Inode) []interface{} {
	t := uint64(1)
	if i.IsDir() {
		t = 2
	}
	return []interface{}{i.Ino, t, uint64(i.Mode), i.Nlink, i.Size, i.MtimeNs, i.CtimeNs, uint64(i.ChunkKiB), i.Gen}
}
