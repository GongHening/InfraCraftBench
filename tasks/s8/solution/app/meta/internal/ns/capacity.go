package ns

import (
	"encoding/json"
	"net/http"

	"lattice.local/meta/internal/lmp"
)

type volumeCapacity struct {
	Capacity uint64 `json:"capacity_bytes"`
	Physical uint64 `json:"physical_used_bytes"`
}

func (s *Service) statfs() ([]lmp.Value, error) {
	var capacity, physical, logical, reclaimable, files uint64
	for _, chunk := range s.chunks {
		response, err := s.chunkHTTP.Get("http://" + chunk.HTTPAddr() + "/capacity")
		if err != nil {
			return nil, StIO
		}
		var volume volumeCapacity
		err = json.NewDecoder(response.Body).Decode(&volume)
		response.Body.Close()
		if err != nil || response.StatusCode != http.StatusOK {
			return nil, StIO
		}
		capacity += volume.Capacity
		physical += volume.Physical
	}
	for shard := 0; shard < NumShards; shard++ {
		items, err := s.scanAll(shard, "i/")
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			var node Inode
			if err = json.Unmarshal(item.Value, &node); err != nil {
				return nil, err
			}
			if !node.IsDir() && (node.Nlink > 0 || node.OpenCount > 0) {
				logical += node.Size
				files++
			}
		}
		items, err = s.scanAll(shard, "g/")
		if err != nil {
			return nil, err
		}
		for _, item := range items {
			var tomb Tombstone
			if err = json.Unmarshal(item.Value, &tomb); err != nil {
				return nil, err
			}
			for _, ref := range tomb.Chunks {
				reclaimable += uint64(ref.Len) * uint64(len(ref.Chain))
			}
		}
	}
	return []lmp.Value{capacity, physical, logical, reclaimable, files}, nil
}
