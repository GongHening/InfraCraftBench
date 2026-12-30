// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444

package service

import (
	"context"
	"sync"
)

// names is a set of locks, one for each name in use. The zero value is ready.
type names struct {
	mu    sync.Mutex
	locks map[string]*nameLock
}

type nameLock struct {
	held  chan struct{} // full while the name is locked
	users int           // holders and waiters
}

// lock waits for a name until ctx ends. A lock is never granted after that.
func (n *names) lock(ctx context.Context, name string) (unlock func(), err error) {
	n.mu.Lock()
	l := n.locks[name]
	if l == nil {
		if n.locks == nil {
			n.locks = map[string]*nameLock{}
		}
		l = &nameLock{held: make(chan struct{}, 1)}
		n.locks[name] = l
	}
	l.users++
	n.mu.Unlock()
	select {
	case l.held <- struct{}{}:
		if ctx.Err() == nil {
			return func() { <-l.held; n.leave(name, l) }, nil
		}
		<-l.held
	case <-ctx.Done():
	}
	n.leave(name, l)
	return nil, ctx.Err()
}

func (n *names) leave(name string, l *nameLock) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if l.users--; l.users == 0 {
		delete(n.locks, name)
	}
}
