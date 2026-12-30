package replica

// CommittedIndex reads this replica's committed index on its Raft goroutine.
func (n *Node) CommittedIndex() (uint64, bool) {
	var index uint64
	if !n.query(func() { index = n.r.Committed() }, opDeadline) {
		return 0, false
	}
	return index, true
}
