// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"time"
)

// BlockTokens is the number of tokens of a KV block. Only full blocks have a hash.
const BlockTokens = 16

// Hash names a block together with everything before it.
type Hash = [32]byte

// ChainHashes returns the hyk/2 hashes of the first maxBlocks blocks (cache-keys.md Section 2). domain is release,
// adapter, template, tokenizer and scope.
func ChainHashes(tokens []uint32, maxBlocks int, domain ...string) []Hash {
	count := min(len(tokens)/BlockTokens, maxBlocks)
	hashes := make([]Hash, 0, count)
	parent := sha256.Sum256([]byte("hyk/2\x00" + strings.Join(domain, "\x00")))
	var input [sha256.Size + 4*BlockTokens]byte
	for block := 0; block < count; block++ {
		copy(input[:], parent[:])
		for i, token := range tokens[block*BlockTokens : (block+1)*BlockTokens] {
			binary.LittleEndian.PutUint32(input[sha256.Size+4*i:], token)
		}
		parent = sha256.Sum256(input[:])
		hashes = append(hashes, parent)
	}
	return hashes
}

// Choose returns the replica that holds the longest prefix of the prompt among those that serve the release and are
// not in tried, or nil. A tie goes to the highest rendezvous score, so a prompt that no replica knows keeps its place
// when other replicas come and go.
func (p *Pool) Choose(release string, hashes []Hash, index *DigestIndex, tried map[*Replica]bool) *Replica {
	var best, avoided *Replica
	var bestMatch int
	var bestScore uint64
	now := time.Now().UnixNano()
	for _, r := range p.serving(release) {
		if tried[r] {
			continue
		}
		if until := r.avoidedUntil.Load(); now < until {
			// If all replicas are to be avoided, the one whose time ends first has to do.
			if avoided == nil || until < avoided.avoidedUntil.Load() {
				avoided = r
			}
			continue
		}
		match, score := index.Match(r.Name, hashes), rendezvous(r.Name, hashes)
		if best == nil || match > bestMatch || (match == bestMatch && score > bestScore) {
			best, bestMatch, bestScore = r, match, score
		}
	}
	if best == nil {
		return avoided
	}
	return best
}

// rendezvous scores a replica for the prompts that start with the same block.
func rendezvous(replica string, hashes []Hash) uint64 {
	key := []byte(replica)
	if len(hashes) > 0 {
		key = append(key, hashes[0][:]...)
	}
	digest := sha256.Sum256(key)
	return binary.LittleEndian.Uint64(digest[:8])
}
