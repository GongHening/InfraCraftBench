// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"encoding/json"

	"lattice.local/meta/internal/lmp"
)

func (s *Service) statfs() ([]lmp.Value, error) {
	if s.usage == nil {
		return nil, StIO
	}
	var logical, reclaimable, files uint64
	for shard := 0; shard < NumShards; shard++ {
		rows, err := s.scanAll(shard, "i/")
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var node Inode
			if err = json.Unmarshal(row.Value, &node); err != nil {
				return nil, err
			}
			if !node.IsDir() {
				logical += node.Size
				files++
			}
		}
		rows, err = s.scanAll(shard, "g/")
		if err != nil {
			return nil, err
		}
		for _, row := range rows {
			var tomb Tombstone
			if err = json.Unmarshal(row.Value, &tomb); err != nil {
				return nil, err
			}
			for _, ref := range tomb.Chunks {
				reclaimable += uint64(ref.Len) * uint64(len(ref.Chain))
			}
		}
	}
	return []lmp.Value{s.usage.Capacity, s.usage.Physical, logical, reclaimable, files}, nil
}
