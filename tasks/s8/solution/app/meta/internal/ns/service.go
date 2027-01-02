// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"

	"lattice.local/meta/internal/inventory"
	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

// scanPage is the number of records that one KV scan returns at most.
const scanPage = 1024

type allocator struct {
	mu   sync.Mutex
	next uint64
	end  uint64
}

// Service is one stateless metadata server. Every durable fact lives in the KV.
//
// Each request works on its own copy whose kv is the view of one transaction: a committed snapshot plus the writes of
// the request itself. A request is evaluated again when another decision touched anything it has read. The namespace
// operations therefore check and change records in the order of the interface, without regard to shards or to other
// clients.
type Service struct {
	*serviceState
	kv kv.Store

	// Answers of the chunk servers, collected before the transaction starts.
	healthy []inventory.Process
	usage   *volumeUsage
}

type serviceState struct {
	ID         string
	base       *kv.Cluster
	inv        *inventory.Inventory
	chunks     []inventory.Process
	leaseMs    int64
	alloc      [NumShards]allocator
	mu         sync.Mutex
	nextHandle uint64
	ready      atomic.Bool
	Metrics    *Metrics
}

// NewService creates a metadata server for the given inventory.
func NewService(id string, inv *inventory.Inventory, cluster *kv.Cluster) *Service {
	cluster.SetCoordinator(id)
	return &Service{kv: cluster, serviceState: &serviceState{
		ID:         id,
		base:       cluster,
		inv:        inv,
		chunks:     inv.Role("chunk"),
		leaseMs:    inv.Params.LeaseMs,
		nextHandle: uint64(time.Now().UnixNano()) & 0xffffffff << 16,
		Metrics:    NewMetrics(),
	}}
}

// ChunkServers lists the chunk servers of the inventory.
func (s *Service) ChunkServers() []inventory.Process { return s.chunks }

// Ready reports whether the root inode is known to exist.
func (s *Service) Ready() bool { return s.ready.Load() }

// Bootstrap creates the root directory if needed and marks the server ready.
func (s *Service) Bootstrap() {
	for {
		now := nowNs()
		root := Inode{Ino: RootIno, Type: "d", Mode: 0o755, Nlink: 2, MtimeNs: now, CtimeNs: now, ChunkKiB: DefaultChunkKiB, Gen: 1}
		err := s.base.Atomic(func(view kv.Store) error {
			_, err := view.Txn(shardOf(RootIno), []kv.Cond{{Key: inodeKey(RootIno), Expect: kv.ExpectAbsent}},
				[]kv.Mutation{put(inodeKey(RootIno), root)})
			return err
		})
		if err == nil || kv.IsConditionFailed(err) {
			s.ready.Store(true)
			go s.monitorSessions()
			log.Printf("ns: %s ready", s.ID)
			return
		}
		log.Printf("ns: bootstrap: %v", err)
		time.Sleep(500 * time.Millisecond)
	}
}

// Handle implements lmp.Handler.
func (s *Service) Handle(op uint16, args lmp.Args) (uint16, []lmp.Value) {
	start := time.Now()
	if len(args) < 2 {
		return uint16(StInval), nil
	}
	request, reqErr := args.Str(len(args) - 2)
	remaining, deadlineErr := args.Uint(len(args) - 1)
	if reqErr != nil || deadlineErr != nil || len(request) == 0 || len(request) > 96 || remaining == 0 || remaining > 1200 {
		return uint16(StInval), nil
	}
	attemptBudget := time.Duration(remaining) * time.Millisecond
	args = args[:len(args)-2]
	metricOp := op
	write := op != OpLayout && op != OpStatFS
	if op == OpPath {
		code, _ := args.Uint(0)
		metricOp = uint16(code)
		write = code != uint64(OpLookup) && code != uint64(OpReadDir)
	}
	// A transaction body must not wait for other servers: its whole batch would wait with it, on every evaluation.
	prepared := Service{serviceState: s.serviceState}
	switch op {
	case OpAlloc:
		prepared.healthy = s.healthyChunks()
	case OpStatFS:
		prepared.usage = s.volumes()
	}
	var result []lmp.Value
	var st Status
	err := s.base.AtomicObserved(start.Add(attemptBudget), func(view kv.Transaction) error {
		local := prepared
		local.kv = view
		var e error
		if write {
			result, st, e = mutateOnce(view, request, func() ([]lmp.Value, error) {
				return local.dispatch(op, args)
			})
		} else {
			result, e = local.dispatch(op, args)
		}
		return e
	}, s.Metrics.observeTxn)
	var moved *kv.CoordinatorMoved
	if errors.As(err, &moved) {
		if peer, ok := s.inv.Find(moved.ID); ok && peer.Role == "meta" {
			return uint16(StRetry), []lmp.Value{peer.Addr()}
		}
		return uint16(StRetry), nil
	}
	if err != nil {
		st = toStatus(err)
	}
	if st == StRetry || st == StConflict {
		return uint16(st), nil // the client sends the request again, so it does not count as finished
	}
	s.Metrics.observe(OpName(metricOp), st, time.Since(start))
	if st != StOK {
		return uint16(st), nil
	}
	return uint16(StOK), result
}

// mutateOnce runs a mutation at most once per request ID. The outcome is recorded in the decision that commits the
// effects, so any server gives a repeated request the original answer. A success is stored as the reply list and a
// definite rejection as its status: a delayed duplicate must not succeed because a writer closed its file or a name
// disappeared in the meantime.
func mutateOnce(view kv.Transaction, request string, mutate func() ([]lmp.Value, error)) ([]lmp.Value, Status, error) {
	key, shard := "receipt/"+request, hashShard(request)
	item, err := view.Get(shard, key)
	if err == nil {
		value, rest, err := lmp.Decode(item.Value, 0)
		if err != nil || len(rest) != 0 {
			return nil, StOK, StIO
		}
		switch replay := value.(type) {
		case []lmp.Value:
			return replay, StOK, nil
		case uint64:
			return nil, Status(replay), nil
		default:
			return nil, StOK, StIO
		}
	}
	if !errors.Is(err, kv.ErrNotFound) {
		return nil, StOK, err
	}
	result, err := mutate()
	st := toStatus(err)
	var receipt lmp.Value = result
	if st != StOK {
		if st == StRetry || st == StConflict {
			return nil, StOK, err
		}
		view.DiscardWrites()
		receipt = uint64(st)
	}
	_, err = view.Txn(shard, nil, []kv.Mutation{{Key: key, Value: lmp.Append(nil, receipt)}})
	return result, st, err
}

func toStatus(err error) Status {
	if err == nil {
		return StOK
	}
	var st Status
	if errors.As(err, &st) {
		return st
	}
	if errors.Is(err, kv.ErrUnavailable) {
		return StRetry
	}
	if kv.IsConditionFailed(err) {
		return StConflict
	}
	if errors.Is(err, lmp.ErrDecode) {
		return StInval
	}
	log.Printf("ns: internal error: %v", err)
	return StInternal
}

func firstErr(errs ...error) error {
	for _, e := range errs {
		if e != nil {
			return e
		}
	}
	return nil
}

func (s *Service) dispatch(op uint16, a lmp.Args) ([]lmp.Value, error) {
	switch op {
	case OpPath:
		return s.pathCall(a)
	case OpSessionOpen:
		client, err := a.Str(0)
		if err != nil {
			return nil, err
		}
		return s.sessionOpen(client)
	case OpSessionRenew:
		id, err := a.Str(0)
		if err != nil {
			return nil, err
		}
		return s.sessionRenew(id)
	case OpSessionClose:
		id, err := a.Str(0)
		if err != nil {
			return nil, err
		}
		return s.sessionClose(id)
	case OpClose:
		sess, err1 := a.Str(0)
		h, err2 := a.Uint(1)
		if err := firstErr(err1, err2); err != nil {
			return nil, err
		}
		return s.closeHandle(sess, h)
	case OpCommit:
		sess, err1 := a.Str(0)
		h, err2 := a.Uint(1)
		ino, err3 := a.Uint(2)
		size, err4 := a.Uint(3)
		raw, err5 := a.List(4)
		keep, err6 := a.Uint(5)
		generation, err7 := a.Uint(6)
		if err := firstErr(err1, err2, err3, err4, err5, err6, err7); err != nil {
			return nil, err
		}
		chunks, err := parseChunkList(raw)
		if err != nil {
			return nil, err
		}
		return s.commit(sess, h, ino, size, chunks, keep, generation)
	case OpAlloc:
		sess, err1 := a.Str(0)
		h, err2 := a.Uint(1)
		raw, err3 := a.List(2)
		if err := firstErr(err1, err2, err3); err != nil {
			return nil, err
		}
		if len(raw) == 0 || len(raw) > 64 {
			return nil, StInval
		}
		indexes := make([]uint64, 0, len(raw))
		for _, val := range raw {
			index, ok := val.(uint64)
			if !ok {
				return nil, StInval
			}
			indexes = append(indexes, index)
		}
		return s.allocChunks(sess, h, indexes)
	case OpLayout:
		sess, e1 := a.Str(0)
		id, e2 := a.Uint(1)
		if err := firstErr(e1, e2); err != nil {
			return nil, err
		}
		_, node, err := s.handleInode(sess, id)
		if err != nil {
			return nil, err
		}
		return []lmp.Value{AttrList(node), chunkList(node.Chunks)}, nil
	case OpStatFS:
		return s.statfs()
	}
	return nil, StInval
}

func put(key string, v interface{}) kv.Mutation { return kv.Mutation{Key: key, Value: mustJSON(v)} }

func del(key string) kv.Mutation { return kv.Mutation{Key: key, Delete: true} }

func nowNs() int64 { return time.Now().UnixNano() }

func randomID(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		panic(err)
	}
	return hex.EncodeToString(b)
}

// ---- records ----

// load decodes the record of a key into out. A missing record is StNoEnt.
func (s *Service) load(shard int, key string, out interface{}) error {
	item, err := s.kv.Get(shard, key)
	if errors.Is(err, kv.ErrNotFound) {
		return StNoEnt
	}
	if err != nil {
		return err
	}
	return json.Unmarshal(item.Value, out)
}

// write adds changes to the transaction of the request.
func (s *Service) write(shard int, changes ...kv.Mutation) error {
	_, err := s.kv.Txn(shard, nil, changes)
	return err
}

// scanAll reads every record below a prefix in key order.
func (s *Service) scanAll(shard int, prefix string) ([]kv.Item, error) {
	var all []kv.Item
	cursor := ""
	for {
		items, more, err := s.kv.Scan(shard, prefix, cursor, scanPage)
		if err != nil {
			return nil, err
		}
		all = append(all, items...)
		if !more {
			return all, nil
		}
		cursor = items[len(items)-1].Key
	}
}

func (s *Service) getInode(ino uint64) (*Inode, error) {
	var node Inode
	if err := s.load(shardOf(ino), inodeKey(ino), &node); err != nil {
		return nil, err
	}
	return &node, nil
}

func (s *Service) getDir(ino uint64) (*Inode, error) {
	node, err := s.getInode(ino)
	if err != nil {
		return nil, err
	}
	if !node.IsDir() {
		return nil, StNotDir
	}
	return node, nil
}

func (s *Service) getDentry(parent uint64, name string) (*Dentry, error) {
	var entry Dentry
	if err := s.load(shardOf(parent), dentryKey(parent, name), &entry); err != nil {
		return nil, err
	}
	return &entry, nil
}

// vacant returns StExists when the directory already has an entry of this name.
func (s *Service) vacant(parent uint64, name string) error {
	_, err := s.getDentry(parent, name)
	if errors.Is(err, StNoEnt) {
		return nil
	}
	return firstErr(err, StExists)
}

func (s *Service) isEmpty(dir uint64) (bool, error) {
	items, _, err := s.kv.Scan(shardOf(dir), dentryPrefix(dir), "", 1)
	if err != nil {
		return false, err
	}
	return len(items) == 0, nil
}

// allocIno takes numbers from the shard's counter in blocks. It works outside the transaction of the request, so an
// evaluation that is thrown away loses a number but never hands one out twice.
func (s *Service) allocIno(shard int) (uint64, error) {
	a := &s.alloc[shard]
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.next < a.end {
		k := a.next
		a.next++
		return k*NumShards + uint64(shard), nil
	}
	for attempt := 0; attempt < 8; attempt++ {
		cur := uint64(1)
		cond := kv.Cond{Key: allocKey, Expect: kv.ExpectAbsent}
		item, err := s.base.Get(shard, allocKey)
		if err != nil && !errors.Is(err, kv.ErrNotFound) {
			return 0, err
		}
		if err == nil {
			if err := json.Unmarshal(item.Value, &cur); err != nil {
				return 0, err
			}
			cond.Expect = item.Version
		}
		next := cur + 1024
		_, err = s.base.Txn(shard, []kv.Cond{cond}, []kv.Mutation{put(allocKey, next)})
		if kv.IsConditionFailed(err) {
			continue
		}
		if err != nil {
			return 0, err
		}
		a.next, a.end = cur+1, next
		return cur*NumShards + uint64(shard), nil
	}
	return 0, StRetry
}

// ---- namespace ----
//
// The callers have validated the names and resolved the parents to directories (see paths.go).

func (s *Service) readDir(ino uint64) ([]lmp.Value, error) {
	prefix := dentryPrefix(ino)
	rows, err := s.scanAll(shardOf(ino), prefix)
	if err != nil {
		return nil, err
	}
	entries := make([]lmp.Value, 0, len(rows))
	for _, row := range rows {
		var entry Dentry
		if err := json.Unmarshal(row.Value, &entry); err != nil {
			return nil, err
		}
		t := uint64(1)
		if entry.Type == "d" {
			t = 2
		}
		entries = append(entries, []lmp.Value{row.Key[len(prefix):], entry.Ino, t})
	}
	return entries, nil
}

func (s *Service) create(parent uint64, name string, mode uint32) ([]lmp.Value, error) {
	if err := s.vacant(parent, name); err != nil {
		return nil, err
	}
	// A new file shares the shard of its directory, so that creating it changes one shard only.
	ino, err := s.allocIno(shardOf(parent))
	if err != nil {
		return nil, err
	}
	now := nowNs()
	node := &Inode{Ino: ino, Type: "f", Mode: mode, Nlink: 1, MtimeNs: now, CtimeNs: now, ChunkKiB: DefaultChunkKiB, Gen: 1}
	err = s.write(shardOf(parent), put(dentryKey(parent, name), Dentry{Ino: ino, Type: "f"}), put(inodeKey(ino), node))
	if err != nil {
		return nil, err
	}
	return AttrList(node), nil
}

func (s *Service) mkdir(parent uint64, name string, mode uint32) ([]lmp.Value, error) {
	if err := s.vacant(parent, name); err != nil {
		return nil, err
	}
	above, err := s.getDir(parent)
	if err != nil {
		return nil, err
	}
	now := nowNs()
	// Directories are spread over all shards to keep hot trees from pinning one shard.
	ino, err := s.allocIno(hashShard(fmt.Sprintf("%d/%s/%d", parent, name, now)))
	if err != nil {
		return nil, err
	}
	node := &Inode{Ino: ino, Type: "d", Mode: mode, Nlink: 2, MtimeNs: now, CtimeNs: now, Parent: parent, ChunkKiB: DefaultChunkKiB, Gen: 1}
	if err = s.write(shardOf(ino), put(inodeKey(ino), node)); err != nil {
		return nil, err
	}
	above.Nlink++
	above.MtimeNs = now
	err = s.write(shardOf(parent), put(dentryKey(parent, name), Dentry{Ino: ino, Type: "d"}), put(inodeKey(parent), above))
	if err != nil {
		return nil, err
	}
	return AttrList(node), nil
}

func (s *Service) link(ino, parent uint64, name string) ([]lmp.Value, error) {
	if err := s.vacant(parent, name); err != nil {
		return nil, err
	}
	node, err := s.getInode(ino)
	if err != nil {
		return nil, err
	}
	node.Nlink++
	node.CtimeNs = nowNs()
	if err = s.write(shardOf(ino), put(inodeKey(ino), node)); err != nil {
		return nil, err
	}
	if err = s.write(shardOf(parent), put(dentryKey(parent, name), Dentry{Ino: ino, Type: "f"})); err != nil {
		return nil, err
	}
	return AttrList(node), nil
}

func (s *Service) unlink(parent uint64, name string) ([]lmp.Value, error) {
	entry, err := s.getDentry(parent, name)
	if err != nil {
		return nil, err
	}
	if entry.Type == "d" {
		return nil, StIsDir
	}
	if err = s.write(shardOf(parent), del(dentryKey(parent, name))); err != nil {
		return nil, err
	}
	return nil, s.dropLink(entry.Ino)
}

func (s *Service) rmdir(parent uint64, name string) ([]lmp.Value, error) {
	entry, err := s.getDentry(parent, name)
	if err != nil {
		return nil, err
	}
	if entry.Type != "d" {
		return nil, StNotDir
	}
	empty, err := s.isEmpty(entry.Ino)
	if err != nil {
		return nil, err
	}
	if !empty {
		return nil, StNotEmpty
	}
	above, err := s.getDir(parent)
	if err != nil {
		return nil, err
	}
	above.Nlink--
	above.MtimeNs = nowNs()
	if err = s.write(shardOf(entry.Ino), del(inodeKey(entry.Ino))); err != nil {
		return nil, err
	}
	return nil, s.write(shardOf(parent), del(dentryKey(parent, name)), put(inodeKey(parent), above))
}

// dropLink takes one name away from a file.
func (s *Service) dropLink(ino uint64) error {
	node, err := s.getInode(ino)
	if err != nil {
		return err
	}
	node.Nlink--
	node.CtimeNs = nowNs()
	return s.settle(node)
}

// settle stores a file that has lost a name or a handle. A file without any name keeps its data while a handle is
// open; the collector counts these files by their "retained/" rows. A file with neither is gone and gives up its
// chunks.
func (s *Service) settle(node *Inode) error {
	shard := shardOf(node.Ino)
	if node.Nlink > 0 {
		return s.write(shard, put(inodeKey(node.Ino), node))
	}
	if node.OpenCount > 0 {
		return s.write(shard, put(inodeKey(node.Ino), node), put(retainedKey(node.Ino), node.Ino))
	}
	if err := s.retireChunks(node.Chunks, nil); err != nil {
		return err
	}
	return s.write(shard, del(inodeKey(node.Ino)), del(retainedKey(node.Ino)))
}
