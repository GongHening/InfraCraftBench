// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
package main

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

const (
	minDeliveryPause = 100 * time.Millisecond
	maxDeliveryPause = time.Second
)

// Outbox keeps usage events on disk until billing has stored them. An event is durable before the client can see
// that its result is complete, so neither an outage of billing nor the end of this process loses a charge. Events
// may reach billing more than once.
type Outbox struct {
	directory *os.File
	store     func(event []byte) error
	metrics   *Metrics

	mu      sync.Mutex
	added   *sync.Cond
	pending []string // the file names in the order of delivery
}

// OpenOutbox takes over the events that an earlier process left in the directory.
func OpenOutbox(path string, store func(event []byte) error, metrics *Metrics) (*Outbox, error) {
	if err := os.MkdirAll(path, 0o700); err != nil {
		return nil, err
	}
	// A new directory is durable only once its parent is.
	parent, err := os.Open(filepath.Dir(path))
	if err != nil {
		return nil, err
	}
	defer parent.Close()
	if err := parent.Sync(); err != nil {
		return nil, err
	}
	directory, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	pending, err := directory.Readdirnames(-1)
	if err != nil {
		return nil, err
	}
	o := &Outbox{directory: directory, store: store, metrics: metrics, pending: pending}
	o.added = sync.NewCond(&o.mu)
	return o, nil
}

func (o *Outbox) path(name string) string {
	return filepath.Join(o.directory.Name(), name)
}

// Add makes an event durable and queues it for delivery.
func (o *Outbox) Add(name string, event []byte) error {
	if err := o.write(name, event); err != nil {
		// The request fails, so it must not be charged after a restart.
		_ = os.Remove(o.path(name))
		return err
	}
	o.mu.Lock()
	defer o.mu.Unlock()
	o.pending = append(o.pending, name)
	o.added.Signal()
	return nil
}

func (o *Outbox) write(name string, event []byte) error {
	file, err := os.OpenFile(o.path(name), os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	defer file.Close()
	if _, err := file.Write(event); err != nil {
		return err
	}
	if err := file.Sync(); err != nil {
		return err
	}
	return o.directory.Sync()
}

// Pending counts the events that billing has not confirmed.
func (o *Outbox) Pending() int {
	o.mu.Lock()
	defer o.mu.Unlock()
	return len(o.pending)
}

// Deliver reports one event after the other to billing and never returns. An event that fails moves to the end of
// the queue, so that none can hold up the others.
func (o *Outbox) Deliver() {
	pause := minDeliveryPause
	for {
		name := o.next()
		err := o.deliver(name)
		o.settle(err)
		if err == nil {
			pause = minDeliveryPause
			continue
		}
		log.Printf("usage: event %s stays in the outbox: %v", name, err)
		o.metrics.UsageFailure()
		time.Sleep(pause)
		pause = min(2*pause, maxDeliveryPause)
	}
}

// next waits for the first event of the queue.
func (o *Outbox) next() string {
	o.mu.Lock()
	defer o.mu.Unlock()
	for len(o.pending) == 0 {
		o.added.Wait()
	}
	return o.pending[0]
}

// settle takes the first event off the queue and appends it again after a failure.
func (o *Outbox) settle(failure error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	first := o.pending[0]
	o.pending = o.pending[1:]
	if failure != nil {
		o.pending = append(o.pending, first)
	}
}

func (o *Outbox) deliver(name string) error {
	event, err := os.ReadFile(o.path(name))
	if err != nil {
		return err
	}
	// Add did not return for an incomplete file, so the client never saw a complete result.
	if json.Valid(event) {
		if err := o.store(event); err != nil {
			return err
		}
	}
	return os.Remove(o.path(name))
}
