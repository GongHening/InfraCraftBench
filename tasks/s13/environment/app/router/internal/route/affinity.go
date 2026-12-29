// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package route

// Cache-affinity placement, key schema hyk/1: a 64-bit FNV-1a chain over the little-endian bytes
// of the prompt token ids, one hash per full 16-token block. The engine computes the same chain
// for the blocks it caches and publishes the hashes through its digest feed.

const (
	// BlockTokens is the SimAccel KV block size in tokens.
	BlockTokens = 16
	fnvOffset   = 14695981039346656037
	fnvPrime    = 1099511628211
	// spillInflight moves a request off its affinity replica when that replica is this busy.
	spillInflight = 48
)

// ChainHashes returns the hyk/1 hash of every full block, up to maxBlocks blocks.
func ChainHashes(tokens []uint32, maxBlocks int) []uint64 {
	n := len(tokens) / BlockTokens
	if maxBlocks > 0 && n > maxBlocks {
		n = maxBlocks
	}
	out := make([]uint64, 0, n)
	h := uint64(fnvOffset)
	for b := 0; b < n; b++ {
		for _, t := range tokens[b*BlockTokens : (b+1)*BlockTokens] {
			for shift := 0; shift < 32; shift += 8 {
				h ^= uint64(byte(t >> uint(shift)))
				h *= fnvPrime
			}
		}
		out = append(out, h)
	}
	return out
}

// Choose picks the replica of a release for a request with the given chain hashes. It prefers the
// longest cached prefix; without any cached prefix it spreads requests by their first block.
func (p *Pool) Choose(release string, hashes []uint64, index *DigestIndex) (*Replica, int) {
	eligible := p.Eligible(release)
	if len(eligible) == 0 {
		return nil, 0
	}
	var best *Replica
	bestLen := 0
	for _, r := range eligible {
		matched := index.Match(r.Name, hashes)
		if best == nil || matched > bestLen || (matched == bestLen && r.Inflight() < best.Inflight()) {
			best, bestLen = r, matched
		}
	}
	if bestLen == 0 && len(hashes) > 0 {
		best = eligible[hashes[0]%uint64(len(eligible))]
	}
	if best.Inflight() >= spillInflight {
		least := eligible[0]
		for _, r := range eligible[1:] {
			if r.Inflight() < least.Inflight() {
				least = r
			}
		}
		return least, 0
	}
	return best, bestLen
}
