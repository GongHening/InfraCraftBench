// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package raft

type progressState uint8

const (
	stateProbe     progressState = iota // one MsgApp at a time until a reply shows where the logs match
	stateReplicate                      // stream MsgApp optimistically, up to MaxInflight
	stateSnapshot                       // the latest snapshot is being sent
)

// progress is the leader's view of one other node.
type progress struct {
	voter        bool
	match        uint64 // durable on the node and matching the leader's log
	next         uint64 // next entry to send
	state        progressState
	probeSent    bool     // probe: a MsgApp is outstanding (cleared by a reply or a heartbeat reply)
	fetching     bool     // a Fetch is outstanding (entries come from the durable log)
	fetchAge     int      // ticks since the Fetch was requested
	fetchLo      uint64   // the first entry of the outstanding Fetch
	inflight     []uint64 // replicate: last index of each MsgApp in flight
	snapIndex    uint64   // snapshot: index of the snapshot being sent
	heard        uint64   // the leader's tick when it last heard from the node
	full         bool     // the node reported that it cannot persist new entries
	readRound    uint64   // highest ReadIndex round it acknowledged
	thinksVoter  bool     // a non-voter that still believes it is a voter
	retireCommit uint64   // last commit to advertise when a voter becomes a spare
}

func (p *progress) paused(maxInflight int) bool {
	switch {
	case p.fetching:
		return true
	case p.state == stateProbe:
		return p.probeSent
	case p.state == stateReplicate:
		return len(p.inflight) >= maxInflight
	default:
		return true
	}
}

func (p *progress) becomeProbe() {
	if p.state == stateSnapshot {
		p.next = max(p.match+1, p.snapIndex+1)
	} else {
		p.next = p.match + 1
	}
	p.state, p.probeSent, p.inflight, p.snapIndex = stateProbe, false, p.inflight[:0], 0
}

func (p *progress) becomeReplicate(received uint64) {
	p.state, p.probeSent = stateReplicate, false
	p.next = max(p.match, received) + 1
	p.inflight = p.inflight[:0]
}

// sent records a MsgApp whose last entry is last.
func (p *progress) sent(last uint64, entries bool) {
	switch p.state {
	case stateProbe:
		p.probeSent = true
	case stateReplicate:
		if entries {
			p.next = last + 1
			p.inflight = append(p.inflight, last)
		}
	}
}

// update handles an accepted MsgAppResp: durable through match, received
// through received. It reports whether match advanced.
func (p *progress) update(match, received uint64) bool {
	moved := false
	if match > p.match {
		p.match = match
		moved = true
	}
	if received+1 > p.next {
		p.next = received + 1
	}
	n := 0
	for n < len(p.inflight) && p.inflight[n] <= received {
		n++
	}
	p.inflight = p.inflight[n:]
	return moved
}

// decrTo handles a rejected MsgApp whose previous entry was rejected; hint is
// the highest index that may match. It reports whether the rejection was
// current (not a reply to an older message).
func (p *progress) decrTo(rejected, hint uint64) bool {
	if p.state == stateReplicate {
		if rejected <= p.match {
			return false
		}
		p.next = max(p.match+1, min(rejected, hint+1))
		return true
	}
	if p.next-1 != rejected {
		return false
	}
	p.next = max(min(rejected, hint+1), p.match+1, 1)
	p.probeSent = false
	return true
}
