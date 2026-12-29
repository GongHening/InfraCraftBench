package server

// AdjustConnections counts connections served by the sharded wire listener.
func (m *Metrics) AdjustConnections(delta int64) {
	m.connections.Add(delta)
}
