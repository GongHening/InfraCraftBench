// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"lattice.local/meta/internal/inventory"
	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

type allocator struct {
	mu   sync.Mutex
	next uint64
	end  uint64
}

type handle struct {
	Ino     uint64 `json:"ino"`
	Session string `json:"session"`
	Write   bool   `json:"write"`
}

// Service is one stateless metadata server. Every durable fact lives in the KV.
type Service struct {
	*serviceState
	kv kv.Store
}

type serviceState struct {
	ID         string
	base       *kv.Cluster
	inv        *inventory.Inventory
	chunks     []inventory.Process
	leaseMs    int64
	chunkHTTP  *http.Client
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
		chunkHTTP:  &http.Client{Timeout: 500 * time.Millisecond},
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
	write := op != OpLookup && op != OpGetAttr && op != OpReadDir && op != OpLayout && op != OpStatFS
	if op == OpPath {
		code, _ := args.Uint(0)
		metricOp = uint16(code)
		write = code != uint64(OpLookup) && code != uint64(OpReadDir)
	}
	var result []lmp.Value
	var st Status
	err := s.base.AtomicObserved(start.Add(attemptBudget), func(view kv.Transaction) error {
		local := Service{serviceState: s.serviceState, kv: view}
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
		s.Metrics.observe(OpName(metricOp), StRetry, time.Since(start))
		if peer, ok := s.inv.Find(moved.ID); ok && peer.Role == "meta" {
			return uint16(StRetry), []lmp.Value{peer.Addr()}
		}
		return uint16(StRetry), nil
	}
	if err != nil {
		st = toStatus(err)
	}
	s.Metrics.observe(OpName(metricOp), st, time.Since(start))
	if st != StOK {
		return uint16(st), nil
	}
	return uint16(StOK), result
}

// Success receipts retain their original list encoding. A scalar receipt
// records a definite rejection: a delayed duplicate must not become a
// successful clone when a conflicting writer closes or a name disappears.
func mutateOnce(view kv.Transaction, request string, mutate func() ([]lmp.Value, error)) ([]lmp.Value, Status, error) {
	key := "receipt/" + request
	shard := 0 // Legacy request IDs keep their original receipt shard.
	if strings.HasPrefix(request, "v2-") {
		shard = sessionShard(request)
	}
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
	case OpLookup:
		parent, err1 := a.Uint(0)
		name, err2 := a.Str(1)
		if err := firstErr(err1, err2); err != nil {
			return nil, err
		}
		return s.lookup(parent, name)
	case OpGetAttr:
		ino, err := a.Uint(0)
		if err != nil {
			return nil, err
		}
		node, _, err := s.getInode(ino)
		if err != nil {
			return nil, err
		}
		return AttrList(node), nil
	case OpReadDir:
		ino, err1 := a.Uint(0)
		cursor, err2 := a.Str(1)
		limit, err3 := a.Uint(2)
		if err := firstErr(err1, err2, err3); err != nil {
			return nil, err
		}
		return s.readDir(ino, cursor, limit)
	case OpCreate, OpMkdir:
		sess, err1 := a.Str(0)
		parent, err2 := a.Uint(1)
		name, err3 := a.Str(2)
		mode, err4 := a.Uint(3)
		if err := firstErr(err1, err2, err3, err4); err != nil {
			return nil, err
		}
		if op == OpCreate {
			return s.create(sess, parent, name, uint32(mode))
		}
		return s.mkdir(sess, parent, name, uint32(mode))
	case OpUnlink, OpRmdir:
		sess, err1 := a.Str(0)
		parent, err2 := a.Uint(1)
		name, err3 := a.Str(2)
		if err := firstErr(err1, err2, err3); err != nil {
			return nil, err
		}
		if op == OpUnlink {
			return s.unlink(sess, parent, name)
		}
		return s.rmdir(sess, parent, name)
	case OpRename:
		sess, err1 := a.Str(0)
		sp, err2 := a.Uint(1)
		sn, err3 := a.Str(2)
		dp, err4 := a.Uint(3)
		dn, err5 := a.Str(4)
		if err := firstErr(err1, err2, err3, err4, err5); err != nil {
			return nil, err
		}
		return s.rename(sess, sp, sn, dp, dn)
	case OpLink:
		sess, err1 := a.Str(0)
		ino, err2 := a.Uint(1)
		dp, err3 := a.Uint(2)
		dn, err4 := a.Str(3)
		if err := firstErr(err1, err2, err3, err4); err != nil {
			return nil, err
		}
		return s.link(sess, ino, dp, dn)
	case OpOpen:
		sess, err1 := a.Str(0)
		ino, err2 := a.Uint(1)
		flags, err3 := a.Uint(2)
		if err := firstErr(err1, err2, err3); err != nil {
			return nil, err
		}
		return s.open(sess, ino, flags)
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
		mtime, err6 := a.Int(5)
		if err := firstErr(err1, err2, err3, err4, err5, err6); err != nil {
			return nil, err
		}
		chunks, err := parseChunkList(raw)
		if err != nil {
			return nil, err
		}
		return s.commit(sess, h, ino, size, chunks, mtime)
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
	case OpTruncate:
		sess, err1 := a.Str(0)
		ino, err2 := a.Uint(1)
		size, err3 := a.Uint(2)
		if err := firstErr(err1, err2, err3); err != nil {
			return nil, err
		}
		h, e := a.Uint(3)
		if e != nil {
			return nil, e
		}
		return s.commit(sess, h, ino, size, nil, 0)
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

func (s *Service) getInode(ino uint64) (*Inode, uint64, error) {
	item, err := s.kv.Get(shardOf(ino), inodeKey(ino))
	if errors.Is(err, kv.ErrNotFound) {
		return nil, 0, StNoEnt
	}
	if err != nil {
		return nil, 0, err
	}
	var node Inode
	if err := json.Unmarshal(item.Value, &node); err != nil {
		return nil, 0, err
	}
	return &node, item.Version, nil
}

func (s *Service) getDir(ino uint64) (*Inode, uint64, error) {
	node, ver, err := s.getInode(ino)
	if err != nil {
		return nil, 0, err
	}
	if !node.IsDir() {
		return nil, 0, StNotDir
	}
	return node, ver, nil
}

func (s *Service) getDentry(parent uint64, name string) (*Dentry, uint64, error) {
	item, err := s.kv.Get(shardOf(parent), dentryKey(parent, name))
	if errors.Is(err, kv.ErrNotFound) {
		return nil, 0, StNoEnt
	}
	if err != nil {
		return nil, 0, err
	}
	var d Dentry
	if err := json.Unmarshal(item.Value, &d); err != nil {
		return nil, 0, err
	}
	return &d, item.Version, nil
}

func (s *Service) isEmpty(dir uint64) (bool, error) {
	items, _, err := s.kv.Scan(shardOf(dir), dentryPrefix(dir), "", 1)
	if err != nil {
		return false, err
	}
	return len(items) == 0, nil
}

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

// ---- sessions ----

func (s *Service) sessionOpen(client string) ([]lmp.Value, error) {
	id := randomID(12)
	rec := Session{ID: id, Client: client, LeaseMs: s.leaseMs, RenewedUnixMs: time.Now().UnixMilli(), Meta: s.ID}
	_, err := s.kv.Txn(sessionShard(id), []kv.Cond{{Key: sessionKey(id), Expect: kv.ExpectAbsent}},
		[]kv.Mutation{put(sessionKey(id), rec)})
	if err != nil {
		return nil, err
	}
	return []lmp.Value{id, uint64(s.leaseMs)}, nil
}

func (s *Service) sessionRenew(id string) ([]lmp.Value, error) {
	item, err := s.kv.Get(sessionShard(id), sessionKey(id))
	if errors.Is(err, kv.ErrNotFound) {
		return nil, StNoSession
	}
	if err != nil {
		return nil, err
	}
	var rec Session
	if err := json.Unmarshal(item.Value, &rec); err != nil {
		return nil, err
	}
	rec.RenewedUnixMs = time.Now().UnixMilli()
	rec.Meta = s.ID
	if _, err := s.kv.Txn(sessionShard(id), nil, []kv.Mutation{put(sessionKey(id), rec)}); err != nil {
		return nil, err
	}
	return []lmp.Value{uint64(s.leaseMs)}, nil
}

// ---- reads ----

func (s *Service) lookup(parent uint64, name string) ([]lmp.Value, error) {
	if err := ValidName(name); err != nil {
		return nil, err
	}
	d, _, err := s.getDentry(parent, name)
	if err != nil {
		if errors.Is(err, StNoEnt) {
			if _, _, perr := s.getDir(parent); perr != nil {
				return nil, perr
			}
		}
		return nil, err
	}
	node, _, err := s.getInode(d.Ino)
	if err != nil {
		return nil, err
	}
	return AttrList(node), nil
}

func (s *Service) readDir(ino uint64, cursor string, limit uint64) ([]lmp.Value, error) {
	if _, _, err := s.getDir(ino); err != nil {
		return nil, err
	}
	if limit == 0 || limit > 1024 {
		limit = 512
	}
	prefix := dentryPrefix(ino)
	items, more, err := s.kv.Scan(shardOf(ino), prefix, cursor, int(limit))
	if err != nil {
		return nil, err
	}
	entries := make([]lmp.Value, 0, len(items))
	next := ""
	for _, it := range items {
		var d Dentry
		if err := json.Unmarshal(it.Value, &d); err != nil {
			return nil, err
		}
		t := uint64(1)
		if d.Type == "d" {
			t = 2
		}
		entries = append(entries, []lmp.Value{it.Key[len(prefix):], d.Ino, t})
		next = it.Key
	}
	if !more {
		next = ""
	}
	return []lmp.Value{entries, next}, nil
}

// ---- namespace mutations ----

func (s *Service) create(sess string, parent uint64, name string, mode uint32) ([]lmp.Value, error) {
	if err := ValidName(name); err != nil {
		return nil, err
	}
	if _, _, err := s.getDir(parent); err != nil {
		return nil, err
	}
	// Files live on their parent's shard so that create is a single transaction.
	ino, err := s.allocIno(shardOf(parent))
	if err != nil {
		return nil, err
	}
	now := nowNs()
	node := &Inode{Ino: ino, Type: "f", Mode: mode, Nlink: 1, MtimeNs: now, CtimeNs: now, ChunkKiB: DefaultChunkKiB, Gen: 1}
	_, err = s.kv.Txn(shardOf(parent),
		[]kv.Cond{{Key: dentryKey(parent, name), Expect: kv.ExpectAbsent}},
		[]kv.Mutation{put(dentryKey(parent, name), Dentry{Ino: ino, Type: "f"}), put(inodeKey(ino), node)})
	if kv.IsConditionFailed(err) {
		return nil, StExists
	}
	if err != nil {
		return nil, err
	}
	return AttrList(node), nil
}

func (s *Service) mkdir(sess string, parent uint64, name string, mode uint32) ([]lmp.Value, error) {
	if err := ValidName(name); err != nil {
		return nil, err
	}
	if _, _, err := s.getDir(parent); err != nil {
		return nil, err
	}
	// Directories are spread over all shards to keep hot trees from pinning one shard.
	target := int(fnv32(fmt.Sprintf("%d/%s/%d", parent, name, nowNs())) % NumShards)
	ino, err := s.allocIno(target)
	if err != nil {
		return nil, err
	}
	now := nowNs()
	child := &Inode{Ino: ino, Type: "d", Mode: mode, Nlink: 2, MtimeNs: now, CtimeNs: now, Parent: parent, ChunkKiB: DefaultChunkKiB, Gen: 1}
	if target != shardOf(parent) {
		if _, err := s.kv.Txn(target, []kv.Cond{{Key: inodeKey(ino), Expect: kv.ExpectAbsent}},
			[]kv.Mutation{put(inodeKey(ino), child)}); err != nil {
			return nil, err
		}
	}
	for attempt := 0; attempt < 4; attempt++ {
		pnode, pver, err := s.getDir(parent)
		if err != nil {
			s.discard(ino)
			return nil, err
		}
		pnode.Nlink++
		pnode.MtimeNs = now
		conds := []kv.Cond{{Key: dentryKey(parent, name), Expect: kv.ExpectAbsent}, {Key: inodeKey(parent), Expect: pver}}
		muts := []kv.Mutation{put(dentryKey(parent, name), Dentry{Ino: ino, Type: "d"}), put(inodeKey(parent), pnode)}
		if target == shardOf(parent) {
			muts = append(muts, put(inodeKey(ino), child))
		}
		_, err = s.kv.Txn(shardOf(parent), conds, muts)
		var cf *kv.ConditionFailed
		if errors.As(err, &cf) {
			if cf.Index == 0 {
				s.discard(ino)
				return nil, StExists
			}
			continue
		}
		if err != nil {
			s.discard(ino)
			return nil, err
		}
		return AttrList(child), nil
	}
	s.discard(ino)
	return nil, StRetry
}

// discard removes an inode that never became reachable.
func (s *Service) discard(ino uint64) {
	if _, err := s.kv.Txn(shardOf(ino), nil, []kv.Mutation{del(inodeKey(ino))}); err != nil {
		log.Printf("ns: discard inode %d: %v", ino, err)
	}
}

// Remove a name. Handles and hard links pin the same inode, so only the
// removal of the inode itself can release any of its chunk references.
func (s *Service) dropLinkMutations(node *Inode) ([]kv.Mutation, error) {
	if node.Nlink > 1 || node.OpenCount > 0 {
		updated := *node
		updated.Nlink--
		updated.CtimeNs = nowNs()
		return []kv.Mutation{put(inodeKey(node.Ino), &updated)}, nil
	}
	tomb := Tombstone{Ino: node.Ino, UnlinkedUnixMs: time.Now().UnixMilli()}
	for _, ref := range node.Chunks {
		last, err := s.changeOwners(ref, false)
		if err != nil {
			return nil, err
		}
		if last {
			tomb.Chunks = append(tomb.Chunks, ref)
		}
	}
	muts := []kv.Mutation{del(inodeKey(node.Ino)), del(leaseKey(node.Ino))}
	if len(tomb.Chunks) != 0 {
		muts = append(muts, put(tombstoneKey(node.Ino), tomb))
	}
	return muts, nil
}

func (s *Service) dropLink(ino uint64) error {
	node, ver, err := s.getInode(ino)
	if err != nil {
		return err
	}
	muts, err := s.dropLinkMutations(node)
	if err != nil {
		return err
	}
	_, err = s.kv.Txn(shardOf(ino), []kv.Cond{{Key: inodeKey(ino), Expect: ver}}, muts)
	return err
}

func (s *Service) unlink(sess string, parent uint64, name string) ([]lmp.Value, error) {
	if err := ValidName(name); err != nil {
		return nil, err
	}
	if _, _, err := s.getDir(parent); err != nil {
		return nil, err
	}
	d, dver, err := s.getDentry(parent, name)
	if err != nil {
		return nil, err
	}
	if d.Type == "d" {
		return nil, StIsDir
	}
	if shardOf(d.Ino) == shardOf(parent) {
		node, iver, err := s.getInode(d.Ino)
		if err != nil {
			return nil, err
		}
		muts, err := s.dropLinkMutations(node)
		if err != nil {
			return nil, err
		}
		muts = append(muts, del(dentryKey(parent, name)))
		_, err = s.kv.Txn(shardOf(parent),
			[]kv.Cond{{Key: dentryKey(parent, name), Expect: dver}, {Key: inodeKey(d.Ino), Expect: iver}}, muts)
		if kv.IsConditionFailed(err) {
			return nil, StConflict
		}
		return nil, err
	}
	// The entry and the inode live on different shards (the file was renamed
	// here from another directory). Remove the name first so it disappears at
	// once, then release the link on the inode's shard.
	_, err = s.kv.Txn(shardOf(parent), []kv.Cond{{Key: dentryKey(parent, name), Expect: dver}},
		[]kv.Mutation{del(dentryKey(parent, name))})
	if kv.IsConditionFailed(err) {
		return nil, StNoEnt
	}
	if err != nil {
		return nil, err
	}
	return nil, s.dropLink(d.Ino)
}

func (s *Service) rmdir(sess string, parent uint64, name string) ([]lmp.Value, error) {
	if err := ValidName(name); err != nil {
		return nil, err
	}
	if _, _, err := s.getDir(parent); err != nil {
		return nil, err
	}
	d, dver, err := s.getDentry(parent, name)
	if err != nil {
		return nil, err
	}
	if d.Type != "d" {
		return nil, StNotDir
	}
	empty, err := s.isEmpty(d.Ino)
	if err != nil {
		return nil, err
	}
	if !empty {
		return nil, StNotEmpty
	}
	_, iver, err := s.getInode(d.Ino)
	if err != nil {
		return nil, err
	}
	sameShard := shardOf(d.Ino) == shardOf(parent)
	if !sameShard {
		_, err := s.kv.Txn(shardOf(d.Ino), []kv.Cond{{Key: inodeKey(d.Ino), Expect: iver}}, []kv.Mutation{del(inodeKey(d.Ino))})
		if kv.IsConditionFailed(err) {
			return nil, StConflict
		}
		if err != nil {
			return nil, err
		}
	}
	for attempt := 0; attempt < 4; attempt++ {
		pnode, pver, err := s.getDir(parent)
		if err != nil {
			return nil, err
		}
		if pnode.Nlink > 2 {
			pnode.Nlink--
		}
		pnode.MtimeNs = nowNs()
		conds := []kv.Cond{{Key: dentryKey(parent, name), Expect: dver}, {Key: inodeKey(parent), Expect: pver}}
		muts := []kv.Mutation{del(dentryKey(parent, name)), put(inodeKey(parent), pnode)}
		if sameShard {
			conds = append(conds, kv.Cond{Key: inodeKey(d.Ino), Expect: iver})
			muts = append(muts, del(inodeKey(d.Ino)))
		}
		_, err = s.kv.Txn(shardOf(parent), conds, muts)
		var cf *kv.ConditionFailed
		if errors.As(err, &cf) {
			if cf.Index == 1 {
				continue
			}
			return nil, StConflict
		}
		return nil, err
	}
	return nil, StRetry
}

func (s *Service) link(sess string, ino uint64, dparent uint64, dname string) ([]lmp.Value, error) {
	if err := ValidName(dname); err != nil {
		return nil, err
	}
	node, iver, err := s.getInode(ino)
	if err != nil {
		return nil, err
	}
	if node.IsDir() {
		return nil, StPerm
	}
	if _, _, err := s.getDir(dparent); err != nil {
		return nil, err
	}
	entry := Dentry{Ino: ino, Type: "f"}
	if shardOf(ino) == shardOf(dparent) {
		node.Nlink++
		node.CtimeNs = nowNs()
		_, err := s.kv.Txn(shardOf(ino),
			[]kv.Cond{{Key: dentryKey(dparent, dname), Expect: kv.ExpectAbsent}, {Key: inodeKey(ino), Expect: iver}},
			[]kv.Mutation{put(dentryKey(dparent, dname), entry), put(inodeKey(ino), node)})
		var cf *kv.ConditionFailed
		if errors.As(err, &cf) {
			if cf.Index == 0 {
				return nil, StExists
			}
			return nil, StConflict
		}
		if err != nil {
			return nil, err
		}
		return AttrList(node), nil
	}
	_, err = s.kv.Txn(shardOf(dparent), []kv.Cond{{Key: dentryKey(dparent, dname), Expect: kv.ExpectAbsent}},
		[]kv.Mutation{put(dentryKey(dparent, dname), entry)})
	if kv.IsConditionFailed(err) {
		return nil, StExists
	}
	if err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 4; attempt++ {
		cur, ver, err := s.getInode(ino)
		if err != nil {
			return nil, err
		}
		cur.Nlink++
		cur.CtimeNs = nowNs()
		_, err = s.kv.Txn(shardOf(ino), []kv.Cond{{Key: inodeKey(ino), Expect: ver}}, []kv.Mutation{put(inodeKey(ino), cur)})
		if kv.IsConditionFailed(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return AttrList(cur), nil
	}
	return nil, StRetry
}

// ---- file handles and data layout ----

func chunkList(chunks []ChunkRef) []lmp.Value {
	out := make([]lmp.Value, 0, len(chunks))
	for _, c := range chunks {
		chain := make([]lmp.Value, 0, len(c.Chain))
		for _, n := range c.Chain {
			chain = append(chain, n)
		}
		out = append(out, []lmp.Value{c.Index, c.ID, uint64(c.Len), uint64(c.CRC), chain})
	}
	return out
}

func parseChunkList(raw []lmp.Value) ([]ChunkRef, error) {
	out := make([]ChunkRef, 0, len(raw))
	for _, item := range raw {
		row, ok := item.([]lmp.Value)
		if !ok || len(row) != 5 {
			return nil, StInval
		}
		a := lmp.Args(row)
		idx, err1 := a.Uint(0)
		id, err2 := a.Str(1)
		n, err3 := a.Uint(2)
		crc, err4 := a.Uint(3)
		chain, err5 := a.List(4)
		if firstErr(err1, err2, err3, err4, err5) != nil || len(id) != 32 || n > 4<<20 {
			return nil, StInval
		}
		ref := ChunkRef{Index: idx, ID: id, Len: uint32(n), CRC: uint32(crc)}
		for _, c := range chain {
			b, ok := c.([]byte)
			if !ok {
				return nil, StInval
			}
			ref.Chain = append(ref.Chain, string(b))
		}
		out = append(out, ref)
	}
	return out, nil
}

// mergeChunks replaces chunks by index and trims chunks past the end of file.
func mergeChunks(old, updates []ChunkRef, size uint64, chunkKiB uint32) []ChunkRef {
	chunkBytes := uint64(chunkKiB) * 1024
	byIndex := make(map[uint64]ChunkRef, len(old)+len(updates))
	for _, c := range old {
		byIndex[c.Index] = c
	}
	for _, c := range updates {
		byIndex[c.Index] = c
	}
	out := make([]ChunkRef, 0, len(byIndex))
	for _, c := range byIndex {
		start := c.Index * chunkBytes
		if start >= size {
			continue
		}
		if start+uint64(c.Len) > size {
			c.Len = uint32(size - start)
		}
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Index < out[j].Index })
	return out
}

func (s *Service) commit(sess string, h uint64, ino uint64, size uint64, chunks []ChunkRef, mtime int64) ([]lmp.Value, error) {
	held, _, err := s.handleInode(sess, h)
	if err != nil {
		return nil, err
	}
	if !held.Write || held.Ino != ino {
		return nil, StStale
	}
	if err = s.consumeIntents(sess, h, chunks); err != nil {
		return nil, err
	}
	for attempt := 0; attempt < 4; attempt++ {
		node, ver, err := s.getInode(ino)
		if err != nil {
			return nil, err
		}
		if node.IsDir() {
			return nil, StIsDir
		}
		updated := mergeChunks(node.Chunks, chunks, size, node.ChunkKiB)
		if err = s.retireChunks(node.Chunks, updated); err != nil {
			return nil, err
		}
		node.Chunks = updated
		node.Size = size
		if mtime > 0 {
			node.MtimeNs = mtime
		} else {
			node.MtimeNs = nowNs()
		}
		node.Gen++
		_, err = s.kv.Txn(shardOf(ino), []kv.Cond{{Key: inodeKey(ino), Expect: ver}}, []kv.Mutation{put(inodeKey(ino), node)})
		if kv.IsConditionFailed(err) {
			continue
		}
		if err != nil {
			return nil, err
		}
		return AttrList(node), nil
	}
	return nil, StRetry
}

func (s *Service) healthyChunks() []inventory.Process {
	available := make([]bool, len(s.chunks))
	var pending sync.WaitGroup
	for i, chunk := range s.chunks {
		pending.Add(1)
		go func(i int, chunk inventory.Process) {
			defer pending.Done()
			response, err := s.chunkHTTP.Get("http://" + chunk.HTTPAddr() + "/healthz")
			if err == nil {
				response.Body.Close()
				available[i] = response.StatusCode == http.StatusOK
			}
		}(i, chunk)
	}
	pending.Wait()
	chunks := make([]inventory.Process, 0, len(s.chunks))
	for i, ready := range available {
		if ready {
			chunks = append(chunks, s.chunks[i])
		}
	}
	return chunks
}

func (s *Service) allocChunks(sess string, h uint64, indexes []uint64) ([]lmp.Value, error) {
	held, _, err := s.handleInode(sess, h)
	if err != nil {
		return nil, err
	}
	if !held.Write {
		return nil, StStale
	}
	if len(s.chunks) < 2 {
		return nil, StNoSpace
	}
	available := s.healthyChunks()
	if len(available) < 2 {
		return nil, StIO
	}
	width := min(len(available), s.inv.Params.Replication)
	if width < 2 {
		return nil, StNoSpace
	}
	keys := make([]kv.Cond, 0, len(indexes))
	intents := make([]kv.Mutation, 0, len(indexes))
	results := make([]lmp.Value, 0, len(indexes))
	prefix := intentPrefix(handleKey(sess, h))
	for _, idx := range indexes {
		id := randomID(16)
		start := int(fnv32(id) % uint32(len(available)))
		nodes := make([]lmp.Value, 0, width)
		ref := ChunkRef{ID: id, Index: idx}
		for k := 0; k < width; k++ {
			p := available[(start+k)%len(available)]
			nodes = append(nodes, []lmp.Value{p.ID, p.Addr()})
			ref.Chain = append(ref.Chain, p.ID)
		}
		key := prefix + id
		keys = append(keys, kv.Cond{Key: key, Expect: kv.ExpectAbsent})
		intents = append(intents, put(key, ref))
		results = append(results, []lmp.Value{id, nodes})
	}
	_, err = s.kv.Txn(sessionShard(sess), keys, intents)
	return results, err
}
