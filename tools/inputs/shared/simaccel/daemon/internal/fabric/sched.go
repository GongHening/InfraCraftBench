package fabric

// The order of the transfers on the links (docs/simaccel.md 3.9). Every device has an egress and an ingress direction that
// each carry one transfer at a time; a transfer uses the egress of the exporting device and the ingress of the importing one.
// The transfers that use a direction run in the order in which they were reserved, and a transfer starts when both of its
// directions are free: start = max(time of the reservation, end of the last transfer reserved before it on its egress, end of
// the last one reserved before it on its ingress). A transfer that is taken out before it ran to the end gives its time back:
// the transfers behind it are planned again, but none of them starts before the moment of the change.

type item struct {
	id         uint64
	from, to   string // the exporting and the importing device
	reservedNs int64
	dur        int64
	start, end int64
}

// scheduler holds the transfers that occupy links, in the order of their reservations. It is not safe for concurrent use.
type scheduler struct {
	items []*item
}

// tails returns, per device, when its egress and its ingress are free after the transfers of the list.
func (sc *scheduler) tails() (egr, ing map[string]int64) {
	egr, ing = map[string]int64{}, map[string]int64{}
	for _, it := range sc.items {
		if it.end > egr[it.from] {
			egr[it.from] = it.end
		}
		if it.end > ing[it.to] {
			ing[it.to] = it.end
		}
	}
	return
}

// add reserves a transfer of dur nanoseconds at time now and returns it.
func (sc *scheduler) add(id uint64, now int64, from, to string, dur int64) *item {
	egr, ing := sc.tails()
	start := now
	if t := egr[from]; t > start {
		start = t
	}
	if t := ing[to]; t > start {
		start = t
	}
	it := &item{id: id, from: from, to: to, reservedNs: now, dur: dur, start: start, end: start + dur}
	sc.items = append(sc.items, it)
	return it
}

// find returns the transfer with this id.
func (sc *scheduler) find(id uint64) *item {
	for _, it := range sc.items {
		if it.id == id {
			return it
		}
	}
	return nil
}

// drop takes the transfer out at time now (it ended, was cancelled or was cut) and plans the transfers behind it again. It
// returns the transfers whose start or end changed, which are all later transfers; the one dropped is not among them.
func (sc *scheduler) drop(id uint64, now int64) (changed []*item) {
	idx := -1
	for i, it := range sc.items {
		if it.id == id {
			idx = i
			break
		}
	}
	if idx < 0 {
		return nil
	}
	sc.items = append(sc.items[:idx], sc.items[idx+1:]...)
	return sc.replan(now)
}

// dropWhere takes out every transfer for which match is true and plans the rest again once; it returns the transfers dropped
// and those that changed.
func (sc *scheduler) dropWhere(now int64, match func(*item) bool) (dropped, changed []*item) {
	kept := sc.items[:0:0]
	for _, it := range sc.items {
		if match(it) {
			dropped = append(dropped, it)
		} else {
			kept = append(kept, it)
		}
	}
	if len(dropped) == 0 {
		return nil, nil
	}
	sc.items = kept
	return dropped, sc.replan(now)
}

// replan walks the transfers in the order of their reservations. A transfer that has started (its start is not after now)
// keeps its times; one that has not is moved to the earliest time the rules allow, which is never before now.
func (sc *scheduler) replan(now int64) (changed []*item) {
	egr, ing := map[string]int64{}, map[string]int64{}
	for _, it := range sc.items {
		if it.start > now {
			start := it.reservedNs
			if now > start {
				start = now
			}
			if t := egr[it.from]; t > start {
				start = t
			}
			if t := ing[it.to]; t > start {
				start = t
			}
			if start != it.start {
				it.start, it.end = start, start+it.dur
				changed = append(changed, it)
			}
		}
		if it.end > egr[it.from] {
			egr[it.from] = it.end
		}
		if it.end > ing[it.to] {
			ing[it.to] = it.end
		}
	}
	return changed
}

// busyUntil returns when the egress and the ingress of a device are free.
func (sc *scheduler) busyUntil(uid string) (egress, ingress int64) {
	egr, ing := sc.tails()
	return egr[uid], ing[uid]
}
