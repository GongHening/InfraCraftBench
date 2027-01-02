// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"encoding/json"
	"maps"
	"math/rand"
	"slices"
	"strconv"
	"strings"
	"testing"

	"lattice.local/meta/internal/inventory"
	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

// memory is a kv.Store for one caller at a time.
type memory [NumShards]map[string]kv.Item

func (m *memory) Get(shard int, key string) (kv.Item, error) {
	item, ok := m[shard][key]
	if !ok {
		return kv.Item{}, kv.ErrNotFound
	}
	return item, nil
}

func (m *memory) Scan(shard int, prefix, after string, limit int) ([]kv.Item, bool, error) {
	var keys []string
	for key := range m[shard] {
		if strings.HasPrefix(key, prefix) && key > after {
			keys = append(keys, key)
		}
	}
	slices.Sort(keys)
	more := len(keys) > limit
	if more {
		keys = keys[:limit]
	}
	items := make([]kv.Item, 0, len(keys))
	for _, key := range keys {
		items = append(items, m[shard][key])
	}
	return items, more, nil
}

func (m *memory) Txn(shard int, _ []kv.Cond, changes []kv.Mutation) (uint64, error) {
	for _, change := range changes {
		if change.Delete {
			delete(m[shard], change.Key)
		} else {
			m[shard][change.Key] = kv.Item{Key: change.Key, Value: change.Value}
		}
	}
	return 1, nil
}

type fixture struct {
	*testing.T
	store   *memory
	service *Service
}

func newFixture(t *testing.T) *fixture {
	state := &serviceState{inv: &inventory.Inventory{Params: inventory.Params{Replication: 3}}}
	for shard := range state.alloc {
		state.alloc[shard].next, state.alloc[shard].end = 1, 1<<40
	}
	store := &memory{}
	for shard := range store {
		store[shard] = map[string]kv.Item{}
	}
	service := &Service{serviceState: state, kv: store}
	for _, id := range []string{"chunk-1", "chunk-2", "chunk-3", "chunk-4"} {
		service.healthy = append(service.healthy, inventory.Process{ID: id})
	}
	root := Inode{Ino: RootIno, Type: "d", Nlink: 2, ChunkKiB: DefaultChunkKiB}
	if err := service.write(shardOf(RootIno), put(inodeKey(RootIno), root)); err != nil {
		t.Fatal(err)
	}
	return &fixture{T: t, store: store, service: service}
}

// call evaluates one request with its arguments as they arrive. A rejected request leaves no writes behind, as in
// mutateOnce.
func (f *fixture) call(op uint16, args ...lmp.Value) ([]lmp.Value, Status) {
	f.Helper()
	decoded, _, err := lmp.Decode(lmp.Append(nil, args), 0)
	if err != nil {
		f.Fatal(err)
	}
	var before memory
	for shard, rows := range f.store {
		before[shard] = maps.Clone(rows)
	}
	result, err := f.service.dispatch(op, decoded.([]lmp.Value))
	if err != nil {
		*f.store = before
	}
	st := toStatus(err)
	if st == StIO || st == StInternal {
		f.Fatalf("%s: %v", OpName(op), err)
	}
	f.verify()
	return result, st
}

func (f *fixture) path(session string, op uint16, path string, extra ...lmp.Value) ([]lmp.Value, Status) {
	f.Helper()
	return f.call(OpPath, append([]lmp.Value{uint64(op), session, path}, extra...)...)
}

func (f *fixture) openSession() string {
	f.Helper()
	result, st := f.call(OpSessionOpen, "test")
	if st != StOK {
		f.Fatal(st)
	}
	return result[0].(string)
}

// manifest describes the files of a stage as they are.
func (f *fixture) manifest(stagePath string) string {
	files := []map[string]any{}
	stage, err := f.service.getStage(strings.TrimPrefix(stagePath, stagePrefix))
	if err == nil {
		err = f.service.stageTree(stage.Ino, "", func(path string, node *Inode) error {
			if !node.IsDir() {
				files = append(files, map[string]any{"path": path, "size": node.Size})
			}
			return nil
		})
	}
	if err != nil && err != StNoEnt {
		f.Fatal(err)
	}
	return string(mustJSON(map[string]any{"schema": "lattice-publish-manifest-v1", "files": files}))
}

func decode[T any](f *fixture, item kv.Item) T {
	var value T
	if err := json.Unmarshal(item.Value, &value); err != nil {
		f.Fatalf("%s: %v", item.Key, err)
	}
	return value
}

// verify computes the derived records from the directory entries, handles and layouts and compares them with the
// stored ones. It returns the chunks in tombstones.
func (f *fixture) verify() map[string]bool {
	f.Helper()
	inodes := map[uint64]Inode{}
	names, subdirectories := map[uint64]uint64{}, map[uint64]uint64{}
	parents := map[uint64]uint64{}
	handles, writers, leases := map[uint64]uint64{}, map[uint64]uint64{}, map[uint64]uint64{}
	retained := map[uint64]bool{}
	owners, extra := map[string]uint64{}, map[string]uint64{}
	retired := map[string]bool{}
	for shard := range f.store {
		for key, item := range f.store[shard] {
			kind, rest, _ := strings.Cut(key, "/")
			switch kind {
			case "i":
				node := decode[Inode](f, item)
				inodes[node.Ino] = node
				for _, ref := range node.Chunks {
					owners[ref.ID]++
				}
			case "d":
				entry := decode[Dentry](f, item)
				names[entry.Ino]++
				if entry.Type == "d" {
					parent, err := strconv.ParseUint(rest[:16], 16, 64)
					if err != nil {
						f.Fatal(err)
					}
					parents[entry.Ino] = parent
					subdirectories[parent]++
				}
			case "h":
				held := decode[handle](f, item)
				handles[held.Ino]++
				if held.Write {
					writers[held.Ino]++
				}
			case "w":
				ino, err := strconv.ParseUint(rest, 16, 64)
				if err != nil {
					f.Fatal(err)
				}
				leases[ino] = decode[WriteLease](f, item).Count
			case "retained":
				retained[decode[uint64](f, item)] = true
			case "shares":
				extra[rest] = decode[uint64](f, item)
			case "g":
				for _, ref := range decode[Tombstone](f, item).Chunks {
					if retired[ref.ID] {
						f.Fatalf("chunk %s was given up twice", ref.ID)
					}
					retired[ref.ID] = true
				}
			}
		}
	}
	for ino, node := range inodes {
		if node.IsDir() {
			if node.Nlink != 2+subdirectories[ino] || node.Parent != parents[ino] {
				f.Fatalf("directory %d: %+v, parent %d, %d subdirectories", ino, node, parents[ino], subdirectories[ino])
			}
			continue
		}
		if node.Nlink != names[ino] || node.OpenCount != handles[ino] || leases[ino] != writers[ino] {
			f.Fatalf("file %d: %+v, %d names, %d handles, %d writers, lease count %d",
				ino, node, names[ino], handles[ino], writers[ino], leases[ino])
		}
		if node.Nlink == 0 && node.OpenCount == 0 || retained[ino] != (node.Nlink == 0) {
			f.Fatalf("file %d: %+v, retained %v", ino, node, retained[ino])
		}
	}
	for ino := range names {
		if _, ok := inodes[ino]; !ok {
			f.Fatalf("an entry names the missing inode %d", ino)
		}
	}
	for ino := range retained {
		if _, ok := inodes[ino]; !ok {
			f.Fatalf("the missing inode %d is retained", ino)
		}
	}
	for id, count := range owners {
		if extra[id] != count-1 || retired[id] {
			f.Fatalf("chunk %s: %d owners, %d extra, retired %v", id, count, extra[id], retired[id])
		}
	}
	for id := range extra {
		if owners[id] == 0 {
			f.Fatalf("chunk %s has a share count and no owner", id)
		}
	}
	return retired
}

func TestRandomRequestsKeepDerivedRecords(t *testing.T) {
	type openFile struct {
		session string
		id, ino uint64
	}
	f := newFixture(t)
	random := rand.New(rand.NewSource(1))
	sessions := []string{f.openSession(), f.openSession()}
	bases := []string{"", "", "", ""} // the last two are replaced by stages
	var handles []openFile
	allocated := map[string]bool{}
	name := func() string { return string("abc"[random.Intn(3)]) }
	path := func() string {
		path := bases[random.Intn(len(bases))]
		for depth := 1 + random.Intn(3); depth > 0; depth-- {
			path += "/" + name()
		}
		return path
	}
	for step := 0; step < 2000; step++ {
		session := sessions[random.Intn(len(sessions))]
		stage := 2 + random.Intn(2)
		switch random.Intn(16) {
		case 0, 1:
			f.path(session, OpMkdir, path(), uint64(0o755))
		case 2:
			f.path(session, OpCreate, path(), uint64(0o644))
		case 3:
			f.path(session, OpUnlink, path())
		case 4:
			f.path(session, OpRmdir, path())
		case 5:
			f.path(session, OpLink, path(), path())
		case 6, 7:
			f.path(session, OpRename, path(), path())
		case 8, 9:
			flags := []uint64{0, OpenWrite | OpenCreate, OpenRDWR, OpenRDWR | OpenTrunc}[random.Intn(4)]
			if result, st := f.path(session, OpOpen, path(), flags, uint64(0o644)); st == StOK {
				ino := result[0].([]lmp.Value)[0].(uint64)
				handles = append(handles, openFile{session: session, id: result[1].(uint64), ino: ino})
			}
		case 10, 11:
			if len(handles) == 0 {
				continue
			}
			h := handles[random.Intn(len(handles))]
			index := uint64(random.Intn(3))
			placements, st := f.call(OpAlloc, h.session, h.id, []lmp.Value{index})
			if st != StOK {
				continue
			}
			placement := placements[0].([]lmp.Value)
			id := placement[0].(string)
			allocated[id] = true
			if random.Intn(4) == 0 {
				continue // the upload failed
			}
			var chain []lmp.Value
			for _, member := range placement[1].([]lmp.Value) {
				chain = append(chain, member.([]lmp.Value)[0])
			}
			row := []lmp.Value{index, id, uint64(4 << 20), uint64(0), chain}
			size := uint64(random.Intn(12 << 20))
			node, err := f.service.getInode(h.ino)
			if err != nil {
				t.Fatal(err)
			}
			if _, st := f.call(OpCommit, h.session, h.id, h.ino, size, []lmp.Value{row}, ^uint64(0), node.Gen); st != StOK {
				t.Fatal(st)
			}
		case 12:
			if len(handles) == 0 {
				continue
			}
			k := random.Intn(len(handles))
			f.call(OpClose, handles[k].session, handles[k].id)
			handles = slices.Delete(handles, k, k+1)
		case 13:
			f.path(session, OpClone, path(), bases[stage]+"/"+name())
		case 14:
			if result, st := f.path(session, OpStage, "/", name()); st == StOK {
				bases[stage] = result[0].(string)
			}
		case 15:
			if random.Intn(4) == 0 {
				k := slices.Index(sessions, session)
				f.call(OpSessionClose, session)
				handles = slices.DeleteFunc(handles, func(h openFile) bool { return h.session == session })
				sessions[k] = f.openSession()
			} else if bases[stage] != "" {
				f.path(session, OpPublish, bases[stage], f.manifest(bases[stage]), "token")
			}
		}
	}

	for _, session := range sessions {
		f.call(OpSessionClose, session)
	}
	if err := f.service.pruneStage(RootIno); err != nil {
		t.Fatal(err)
	}
	retired := f.verify()
	for id := range allocated {
		if !retired[id] {
			t.Errorf("chunk %s has no owner and no tombstone", id)
		}
	}
}

func TestConcurrentCommitsRequireFreshGeneration(t *testing.T) {
	f := newFixture(t)
	session := f.openSession()
	opener := func() []lmp.Value {
		reply, status := f.path(session, OpOpen, "/file", uint64(OpenRDWR|OpenCreate), uint64(0o644))
		if status != StOK {
			t.Fatal(status)
		}
		return reply
	}
	first, second := opener(), opener()
	before := first[0].([]lmp.Value)
	commit := func(handle, generation, size lmp.Value) []lmp.Value {
		reply, status := f.call(OpCommit, session, handle, before[0], size, []lmp.Value{}, ^uint64(0), generation)
		if status != StOK {
			t.Fatal(status)
		}
		return reply
	}
	updated := commit(second[1], before[8], uint64(77))
	if len(commit(first[1], before[8], uint64(42))) != 0 {
		t.Fatal("stale commit was accepted")
	}
	layout, status := f.call(OpLayout, session, first[1])
	if status != StOK || layout[0].([]lmp.Value)[4] != uint64(77) {
		t.Fatal("stale commit changed the file")
	}
	if refreshed := commit(first[1], updated[8], uint64(99)); refreshed[4] != uint64(99) {
		t.Fatal("commit against the fresh layout failed")
	}
}
