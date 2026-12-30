// INFRACRAFTBENCH-CANARY ade47ada-1df6-4764-ad18-f1a7a737c444
//! Requests that wait for the scheduler. Tenants take turns, so the queue of one tenant delays the request of
//! another by one admission per round, and when there is no room, the tenant with the most requests loses one.

use std::collections::VecDeque;

pub struct FairQueue<T> {
    /// The tenants with waiting requests in the order of their turns. Each has its requests in the order of arrival.
    turns: VecDeque<(u64, VecDeque<T>)>,
}

impl<T> FairQueue<T> {
    pub fn new() -> Self {
        FairQueue { turns: VecDeque::new() }
    }

    pub fn len(&self) -> usize {
        self.turns.iter().map(|(_, waiting)| waiting.len()).sum()
    }

    pub fn is_empty(&self) -> bool {
        self.turns.is_empty()
    }

    /// Append a request. Returns the request that has to leave if the queue would exceed its capacity: the newest one
    /// of the tenant with the most requests, which is the sender's own if no other tenant has more.
    pub fn push(&mut self, tenant: u64, request: T, capacity: usize) -> Option<T> {
        match self.turns.iter_mut().find(|(owner, _)| *owner == tenant) {
            Some((_, waiting)) => waiting.push_back(request),
            None => self.turns.push_back((tenant, VecDeque::from([request]))),
        }
        if self.len() <= capacity {
            return None;
        }
        let (_, waiting) = self.turns.iter_mut().max_by_key(|(owner, waiting)| (waiting.len(), *owner == tenant))?;
        let displaced = waiting.pop_back();
        self.drop_idle();
        displaced
    }

    /// The oldest request of the tenant whose turn it is.
    pub fn pop(&mut self) -> Option<T> {
        let (tenant, mut waiting) = self.turns.pop_front()?;
        let request = waiting.pop_front();
        if !waiting.is_empty() {
            self.turns.push_back((tenant, waiting));
        }
        request
    }

    /// Return a request that `pop` gave out. It is the next one again.
    pub fn put_back(&mut self, tenant: u64, request: T) {
        let place = self.turns.iter().position(|(owner, _)| *owner == tenant);
        let turn = place.and_then(|index| self.turns.remove(index));
        let mut waiting = turn.map(|(_, waiting)| waiting).unwrap_or_default();
        waiting.push_front(request);
        self.turns.push_front((tenant, waiting));
    }

    /// Remove the requests that have waited too long. No request waits longer than an older one of its tenant.
    pub fn expire(&mut self, expired: impl Fn(&T) -> bool) -> Vec<T> {
        let mut removed = Vec::new();
        for (_, waiting) in &mut self.turns {
            while waiting.front().is_some_and(&expired) {
                removed.extend(waiting.pop_front());
            }
        }
        self.drop_idle();
        removed
    }

    fn drop_idle(&mut self) {
        self.turns.retain(|(_, waiting)| !waiting.is_empty());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn queue(requests: &[(u64, u32)]) -> FairQueue<u32> {
        let mut queue = FairQueue::new();
        for (tenant, request) in requests {
            assert_eq!(queue.push(*tenant, *request, 100), None);
        }
        queue
    }

    fn drain(queue: &mut FairQueue<u32>) -> Vec<u32> {
        std::iter::from_fn(|| queue.pop()).collect()
    }

    #[test]
    fn tenants_take_turns() {
        let mut queue = queue(&[(1, 10), (1, 11), (1, 12), (2, 20), (3, 30), (3, 31)]);
        assert_eq!(queue.len(), 6);
        assert_eq!(drain(&mut queue), vec![10, 20, 30, 11, 31, 12]);
        assert!(queue.is_empty());
    }

    #[test]
    fn a_late_tenant_waits_for_one_round() {
        let mut queue = queue(&[(1, 10), (1, 11), (1, 12)]);
        assert_eq!(queue.pop(), Some(10));
        assert_eq!(queue.push(2, 20, 100), None);
        assert_eq!(drain(&mut queue), vec![11, 20, 12]);
    }

    #[test]
    fn a_full_queue_takes_the_place_from_its_longest_user() {
        let mut queue = queue(&[(1, 10), (1, 11), (1, 12)]);
        assert_eq!(queue.push(2, 20, 3), Some(12));
        assert_eq!(queue.push(1, 13, 3), Some(13));
        assert_eq!(queue.push(3, 30, 3), Some(11));
        assert_eq!(queue.push(4, 40, 3), Some(40));
        assert_eq!(drain(&mut queue), vec![10, 20, 30]);
    }

    #[test]
    fn a_returned_request_keeps_its_turn() {
        let mut queue = queue(&[(1, 10), (1, 11), (2, 20)]);
        for _ in 0..2 {
            assert_eq!(queue.pop(), Some(10));
            queue.put_back(1, 10);
        }
        assert_eq!(drain(&mut queue), vec![10, 20, 11]);
        queue.put_back(3, 30);
        assert_eq!(drain(&mut queue), vec![30]);
    }

    #[test]
    fn old_requests_leave_wherever_they_wait() {
        let mut queue = queue(&[(1, 3), (2, 1), (1, 8), (3, 9)]);
        let mut expired = queue.expire(|request| *request < 5);
        expired.sort_unstable();
        assert_eq!(expired, vec![1, 3]);
        assert_eq!(drain(&mut queue), vec![8, 9]);
    }
}
