package route

import (
	"crypto/sha256"
	"encoding/binary"
	"strings"
	"time"
)

const BlockTokens = 16

type Hash = [32]byte

// The optional domain lets callers that only test prefix stability use the same chain.
func ChainHashes(tokens []uint32, maxBlocks int, domain ...string) []Hash {
	count := len(tokens) / BlockTokens
	if maxBlocks > 0 && maxBlocks < count {
		count = maxBlocks
	}
	root := sha256.Sum256([]byte("hyk/2\x00" + strings.Join(domain, "\x00")))
	out := make([]Hash, 0, count)
	var input [32 + 4*BlockTokens]byte
	for i := 0; i < count; i++ {
		copy(input[:32], root[:])
		for j, t := range tokens[i*BlockTokens : (i+1)*BlockTokens] {
			binary.LittleEndian.PutUint32(input[32+4*j:], t)
		}
		root = sha256.Sum256(input[:])
		out = append(out, root)
	}
	return out
}

func (p *Pool) Choose(release string, hashes []Hash, index *DigestIndex) (*Replica, int) {
	eligible := p.Eligible(release)
	var best *Replica
	var fallback *Replica
	var fallbackDeadline int64
	var bestLength int
	var bestScore uint64
	now := time.Now().UnixNano()
	for _, r := range eligible {
		if deadline := r.unhealthyUntil.Load(); now < deadline {
			// A temporary preference against slow or recently failed replicas cannot
			// make the entire release unavailable. Retry the peer whose cooldown
			// ends first if all the peers have been avoided.
			if fallback == nil || deadline < fallbackDeadline {
				fallback, fallbackDeadline = r, deadline
			}
			continue
		}
		matched := index.Match(r.Name, hashes)
		key := []byte(r.Name)
		if len(hashes) > 0 {
			key = append(key, hashes[0][:]...)
		}
		digest := sha256.Sum256(key)
		score := binary.LittleEndian.Uint64(digest[:8])
		if best == nil || matched > bestLength || (matched == bestLength && score > bestScore) {
			best, bestLength, bestScore = r, matched, score
		}
	}
	if best == nil && fallback != nil {
		return fallback, index.Match(fallback.Name, hashes)
	}
	return best, bestLength
}

// Exclude a failed or persistently slow replica briefly. Future requests re-sample its latency.
func (r *Replica) Avoid(duration time.Duration) {
	r.unhealthyUntil.Store(time.Now().Add(duration).UnixNano())
}
