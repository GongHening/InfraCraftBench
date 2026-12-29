package ns

import (
	"encoding/json"
	"errors"
	"strings"

	"lattice.local/meta/internal/kv"
	"lattice.local/meta/internal/lmp"
)

const stagePrefix = "/.lattice/stage/"

type stageRecord struct {
	Ino, Parent uint64
	Name, Owner string
	Token       string
	PublishedNs int64
}

func stageKey(id string) string             { return "stage/" + id }
func stageOwnerKey(owner, id string) string { return "staged/" + owner + "/" + id }

func validToken(s string) bool {
	if len(s) == 0 || len(s) > 64 {
		return false
	}
	for _, c := range s {
		if !(c >= 'A' && c <= 'Z' || c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func stageID(parts []string) string {
	if len(parts) >= 3 && parts[0] == ".lattice" && parts[1] == "stage" && validToken(parts[2]) {
		return parts[2]
	}
	return ""
}

func (s *Service) getStage(id string) (stageRecord, error) {
	var stage stageRecord
	row, err := s.kv.Get(0, stageKey(id))
	if errors.Is(err, kv.ErrNotFound) {
		return stage, StNoEnt
	}
	if err != nil {
		return stage, err
	}
	err = json.Unmarshal(row.Value, &stage)
	return stage, err
}

func (s *Service) stage(owner string, parentParts []string, name string) ([]lmp.Value, error) {
	if err := ValidName(name); err != nil {
		return nil, err
	}
	if len(parentParts) > 0 && parentParts[0] == ".lattice" {
		return nil, StPerm
	}
	parent, err := s.resolve(parentParts)
	if err != nil {
		return nil, err
	}
	if !parent.IsDir() {
		return nil, StNotDir
	}
	if parent.Ino == RootIno && name == ".lattice" {
		return nil, StPerm
	}
	id := randomID(16)
	shard := int(fnv32(id) % NumShards)
	ino, err := s.allocIno(shard)
	if err != nil {
		return nil, err
	}
	now := nowNs()
	node := Inode{Ino: ino, Type: "d", Nlink: 2, Mode: 0o755, MtimeNs: now, CtimeNs: now, ChunkKiB: DefaultChunkKiB, Gen: 1}
	_, err = s.kv.Txn(shard, nil, []kv.Mutation{put(inodeKey(ino), node)})
	if err != nil {
		return nil, err
	}
	_, err = s.kv.Txn(0, []kv.Cond{{Key: stageKey(id), Expect: kv.ExpectAbsent}},
		[]kv.Mutation{put(stageKey(id), stageRecord{Ino: ino, Parent: parent.Ino, Name: name, Owner: owner})})
	if err != nil {
		return nil, err
	}
	_, err = s.kv.Txn(sessionShard(owner), nil, []kv.Mutation{put(stageOwnerKey(owner, id), id)})
	return []lmp.Value{stagePrefix + id}, err
}

func parseManifest(raw string) (map[string]uint64, bool, error) {
	var fields map[string]json.RawMessage
	if json.Unmarshal([]byte(raw), &fields) != nil {
		return nil, false, StInval
	}
	var schema string
	var extra *bool
	var files []map[string]json.RawMessage
	if json.Unmarshal(fields["schema"], &schema) != nil || schema != "lattice-publish-manifest-v1" ||
		json.Unmarshal(fields["files"], &files) != nil || len(files) < 1 || len(files) > 4096 {
		return nil, false, StInval
	}
	if rawExtra, ok := fields["allow_extra"]; ok {
		if len(fields) != 3 || json.Unmarshal(rawExtra, &extra) != nil || extra == nil {
			return nil, false, StInval
		}
	} else if len(fields) != 2 {
		return nil, false, StInval
	}
	manifest := make(map[string]uint64, len(files))
	for _, record := range files {
		var path string
		var size *uint64
		if len(record) != 2 || json.Unmarshal(record["path"], &path) != nil ||
			json.Unmarshal(record["size"], &size) != nil || size == nil || len(path) == 0 || len(path) > 4096 {
			return nil, false, StInval
		}
		if _, err := components("/" + path); err != nil {
			return nil, false, StInval
		}
		if _, exists := manifest[path]; exists {
			return nil, false, StInval
		}
		manifest[path] = *size
	}
	return manifest, extra != nil && *extra, nil
}

func (s *Service) stageTree(parent uint64, prefix string, visit func(string, *Inode) error) error {
	rows, err := s.scanAll(shardOf(parent), dentryPrefix(parent))
	if err != nil {
		return err
	}
	for _, row := range rows {
		var entry Dentry
		if err = json.Unmarshal(row.Value, &entry); err != nil {
			return err
		}
		path := prefix + strings.TrimPrefix(row.Key, dentryPrefix(parent))
		node, _, err := s.getInode(entry.Ino)
		if err != nil {
			return err
		}
		if node.IsDir() {
			if err = s.stageTree(node.Ino, path+"/", visit); err != nil {
				return err
			}
		}
		if err = visit(path, node); err != nil {
			return err
		}
	}
	return nil
}

func (s *Service) publish(id, raw, token string) ([]lmp.Value, error) {
	stage, err := s.getStage(id)
	if err != nil {
		return nil, err
	}
	now := nowNs()
	if stage.Token != "" {
		// The completed record is durable. Comparing wall clocks across
		// coordinators could end the promised 600 s retry window early.
		if stage.Token == token {
			return nil, nil
		}
		return nil, StNoEnt
	}
	manifest, allowExtra, err := parseManifest(raw)
	if err != nil {
		return nil, err
	}
	if !validToken(token) {
		return nil, StInval
	}
	parent, _, err := s.getDir(stage.Parent)
	if err != nil {
		return nil, err
	}
	if _, _, err = s.getDentry(stage.Parent, stage.Name); !errors.Is(err, StNoEnt) {
		if err == nil {
			return nil, StExists
		}
		return nil, err
	}
	root, _, err := s.getDir(stage.Ino)
	if err != nil {
		return nil, err
	}
	total := 0
	invalid := false
	err = s.stageTree(root.Ino, "", func(path string, node *Inode) error {
		if node.IsDir() {
			return nil
		}
		_, err := s.kv.Get(shardOf(node.Ino), leaseKey(node.Ino))
		if err == nil {
			return StBusy
		}
		if !errors.Is(err, kv.ErrNotFound) {
			return err
		}
		if expected, ok := manifest[path]; ok {
			total++
			invalid = invalid || expected != node.Size
		} else {
			invalid = invalid || !allowExtra
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if invalid || total != len(manifest) {
		return nil, StInval
	}
	root.Parent, root.CtimeNs = parent.Ino, now
	parent.Nlink++
	parent.MtimeNs = now
	_, err = s.kv.Txn(shardOf(parent.Ino), nil, []kv.Mutation{
		put(inodeKey(parent.Ino), parent), put(dentryKey(parent.Ino, stage.Name), Dentry{Ino: root.Ino, Type: "d"}),
	})
	if err != nil {
		return nil, err
	}
	_, err = s.kv.Txn(shardOf(root.Ino), nil, []kv.Mutation{put(inodeKey(root.Ino), root)})
	if err != nil {
		return nil, err
	}
	stage.Token, stage.PublishedNs = token, now
	_, err = s.kv.Txn(0, nil, []kv.Mutation{put(stageKey(id), stage)})
	if err != nil {
		return nil, err
	}
	_, err = s.kv.Txn(sessionShard(stage.Owner), nil, []kv.Mutation{del(stageOwnerKey(stage.Owner, id))})
	return nil, err
}

func (s *Service) removeStage(id string, recursively bool) error {
	stage, err := s.getStage(id)
	if err != nil {
		return err
	}
	if stage.Token != "" {
		return StNoEnt
	}
	empty, err := s.isEmpty(stage.Ino)
	if err != nil {
		return err
	}
	if !empty && !recursively {
		return StNotEmpty
	}
	err = s.pruneStage(stage.Ino)
	if err != nil {
		return err
	}
	_, err = s.kv.Txn(0, nil, []kv.Mutation{del(stageKey(id))})
	if err != nil {
		return err
	}
	_, err = s.kv.Txn(sessionShard(stage.Owner), nil, []kv.Mutation{del(stageOwnerKey(stage.Owner, id))})
	return err
}

func (s *Service) pruneStage(ino uint64) error {
	prefix := dentryPrefix(ino)
	shard := shardOf(ino)
	rows, err := s.scanAll(shard, prefix)
	if err != nil {
		return err
	}
	deletions := []kv.Mutation{del(inodeKey(ino))}
	for _, row := range rows {
		var entry Dentry
		if err = json.Unmarshal(row.Value, &entry); err != nil {
			return err
		}
		if entry.Type == "d" {
			err = s.pruneStage(entry.Ino)
		} else {
			err = s.dropLink(entry.Ino)
		}
		if err != nil {
			return err
		}
		deletions = append(deletions, del(row.Key))
	}
	_, err = s.kv.Txn(shard, nil, deletions)
	return err
}
