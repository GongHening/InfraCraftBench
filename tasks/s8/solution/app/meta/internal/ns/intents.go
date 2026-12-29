package ns

import (
	"encoding/json"
	"errors"
	"slices"

	"lattice.local/meta/internal/kv"
)

func intentPrefix(handle string) string { return "intent/" + handle[2:] + "/" }

func (s *Service) consumeIntents(session string, handle uint64, refs []ChunkRef) error {
	if len(refs) == 0 {
		return nil
	}
	shard := sessionShard(session)
	prefix := intentPrefix(handleKey(session, handle))
	deletes := make([]kv.Mutation, 0, len(refs))
	for _, ref := range refs {
		key := prefix + ref.ID
		item, err := s.kv.Get(shard, key)
		if errors.Is(err, kv.ErrNotFound) {
			return StStale
		}
		if err != nil {
			return err
		}
		var expected ChunkRef
		if err = json.Unmarshal(item.Value, &expected); err != nil {
			return err
		}
		if ref.Index != expected.Index || !slices.Equal(ref.Chain, expected.Chain) {
			return StInval
		}
		deletes = append(deletes, del(key))
	}
	_, err := s.kv.Txn(shard, nil, deletes)
	return err
}

func (s *Service) retireIntents(session, handle string) error {
	shard := sessionShard(session)
	items, err := s.scanAll(shard, intentPrefix(handle))
	if err != nil {
		return err
	}
	for _, item := range items {
		var ref ChunkRef
		if err = json.Unmarshal(item.Value, &ref); err != nil {
			return err
		}
		if err = s.retireChunks([]ChunkRef{ref}, nil); err != nil {
			return err
		}
		if _, err = s.kv.Txn(shard, nil, []kv.Mutation{del(item.Key)}); err != nil {
			return err
		}
	}
	return nil
}
