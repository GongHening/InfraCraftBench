// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package ns

import (
	"encoding/json"
	"errors"
	"slices"

	"lattice.local/meta/internal/kv"
)

func intentPrefix(handle string) string { return "intent/" + handle[len("h/"):] + "/" }

// consumeIntents checks that the handle has allocated the chunks of a commit and hands them over to the layout.
func (s *Service) consumeIntents(session string, handle uint64, refs []ChunkRef) error {
	shard := hashShard(session)
	prefix := intentPrefix(handleKey(session, handle))
	consumed := make([]kv.Mutation, 0, len(refs))
	for _, ref := range refs {
		var expected ChunkRef
		err := s.load(shard, prefix+ref.ID, &expected)
		if errors.Is(err, StNoEnt) {
			return StStale
		}
		if err != nil {
			return err
		}
		if ref.Index != expected.Index || !slices.Equal(ref.Chain, expected.Chain) {
			return StInval
		}
		consumed = append(consumed, del(prefix+ref.ID))
	}
	return s.write(shard, consumed...)
}

// retireIntents reclaims the chunks that a handle has allocated and not committed. Their replicas may exist on any
// member of the chain.
func (s *Service) retireIntents(session, handle string) error {
	shard := hashShard(session)
	rows, err := s.scanAll(shard, intentPrefix(handle))
	if err != nil {
		return err
	}
	refs := make([]ChunkRef, len(rows))
	retired := make([]kv.Mutation, len(rows))
	for i, row := range rows {
		if err = json.Unmarshal(row.Value, &refs[i]); err != nil {
			return err
		}
		retired[i] = del(row.Key)
	}
	if err = s.retireChunks(refs, nil); err != nil {
		return err
	}
	return s.write(shard, retired...)
}
