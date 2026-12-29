package replica

// CommittedIndex reads this replica's committed index on its Raft goroutine.
func (n *Node) CommittedIndex() (index uint64, ok bool) {
	ok = n.query(func() { index = n.r.Committed() }, opDeadline)
	return index, ok
}
